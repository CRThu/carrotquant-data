"""
cq/data/living/server.py

CarrotQuant Realtime Protocol v1 纯 WebSocket 实时网关实现。
基于原生 ``websockets`` 异步服务端提供：
- 握手阶段路径校验与可选 Token 鉴权（Authorization: Bearer <token> 或 ?token=<token>）
- 多表订阅广播（subscribe / unsubscribe / snapshot / health / ping）
- 慢消费者有界队列保护（默认 1024 批，满载按 1008 主动断开重连），防止内存堆积
"""

from __future__ import annotations

import asyncio
import hmac
import json
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import parse_qs, urlsplit

from cq.data.logger import LogSubscription, get_logger, log_broadcaster

logger = get_logger(__name__, tag="ws")
from websockets.asyncio.server import Request, Server, ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Response

from cq.data.living.cache import now_ms
from cq.data.config.living import ServerConfig
from cq.data.living.runtime import LivingRuntime, StatusEvent

DEFAULT_MAX_CLIENT_QUEUE = 1024


@dataclass
class _SubscriptionSpec:
    """单个客户端在单张表上的订阅过滤参数。"""

    table: str
    symbols: Optional[List[str]]
    symbol_set: Optional[frozenset[str]] = None

    def __post_init__(self) -> None:
        self.symbol_set = frozenset(self.symbols) if self.symbols else None


@dataclass
class _ClientSession:
    """单个活跃 WebSocket 客户端会话状态。"""

    client_id: int
    websocket: ServerConnection
    queue: asyncio.Queue[str]
    subscriptions: Dict[str, _SubscriptionSpec] = field(default_factory=dict)
    closing: bool = False
    close_task: Optional[asyncio.Task[None]] = None
    log_subscription: Optional[LogSubscription] = None
    log_relay_task: Optional[asyncio.Task] = None


def _encode_json(data: Dict[str, Any]) -> str:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"))


def _extract_bearer_token(auth_header: Optional[str]) -> Optional[str]:
    if not auth_header:
        return None
    parts = auth_header.strip().split(None, 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None


def _error_ack(req_id: Optional[str], op: Optional[str], error: str) -> Dict[str, Any]:
    return {
        "type": "ack",
        "req_id": req_id,
        "op": op,
        "ok": False,
        "error": error,
        "ts": now_ms(),
    }


class LivingWSServer:
    """
    Living 纯 WebSocket 协议网关服务端。
    负责客户端连接鉴权、多表订阅推送、按需点查/健康探针与运行时生命周期托管。
    """

    def __init__(
        self,
        runtime: LivingRuntime,
        config: Optional[ServerConfig] = None,
        *,
        max_client_queue: int = DEFAULT_MAX_CLIENT_QUEUE,
        manage_runtime: bool = True,
    ) -> None:
        if max_client_queue < 1:
            raise ValueError("max_client_queue 必须大于等于 1")
        self.runtime = runtime
        self.config = config or runtime.config.server
        self._max_client_queue = max_client_queue
        self._manage_runtime = manage_runtime

        self._clients: Dict[int, _ClientSession] = {}
        self._next_client_id: int = 1
        self._server: Optional[Server] = None
        self._bound_port: Optional[int] = None

        self.runtime.add_snapshot_listener(self._on_runtime_snapshot)
        self.runtime.add_status_listener(self._on_runtime_status)

    @property
    def client_count(self) -> int:
        """当前已连接认证的 WebSocket 客户端数量。"""
        return len(self._clients)

    @property
    def bound_port(self) -> int:
        """实际绑定的监听端口（支持测试场景 port=0 随机分配）。"""
        return self._bound_port if self._bound_port is not None else self.config.port

    @property
    def ws_url(self) -> str:
        """实际对外可连接的 WebSocket URI。"""
        return f"ws://{self.config.host}:{self.bound_port}{self.config.ws_path}"

    def _is_token_valid(self, request: Request) -> bool:
        expected = self.config.token
        if not expected:
            return True

        provided = _extract_bearer_token(request.headers.get("Authorization"))
        if not provided:
            query = parse_qs(urlsplit(request.path).query)
            token_vals = query.get("token")
            if token_vals:
                provided = token_vals[0]

        if not provided:
            return False
        return hmac.compare_digest(provided, expected)

    def _process_request(self, connection: ServerConnection, request: Request) -> Optional[Response]:
        """在 HTTP->WS 握手前强制执行路径匹配与 Token 鉴权，拒绝未授权连接升级。"""
        parsed = urlsplit(request.path)
        if parsed.path != self.config.ws_path:
            return connection.respond(HTTPStatus.NOT_FOUND, f"WebSocket endpoint is {self.config.ws_path}\n")

        if not self._is_token_valid(request):
            logger.warning(f"[Living:WS] 拒绝未授权连接: path={parsed.path}, remote={connection.remote_address}")
            return connection.respond(HTTPStatus.UNAUTHORIZED, "Unauthorized\n")

        return None

    @staticmethod
    def _on_close_done(task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None and not isinstance(exc, ConnectionClosed):
            logger.warning(f"[Living:WS] 慢消费者主动关闭连接异常: {exc}")

    def _enqueue_text(self, session: _ClientSession, payload_text: str) -> None:
        """非阻塞入队；若慢消费者队列满载，主动以 1008 断开连接交由客户端重连拉基线。"""
        if session.closing:
            return
        try:
            session.queue.put_nowait(payload_text)
        except asyncio.QueueFull:
            session.closing = True
            logger.warning(
                f"[Living:WS] 客户端 #{session.client_id} 发送队列满载 ({session.queue.maxsize})，按 1008 断开重连"
            )
            task = asyncio.create_task(
                session.websocket.close(code=1008, reason="slow consumer"),
                name=f"living-ws-close-{session.client_id}",
            )
            task.add_done_callback(self._on_close_done)
            session.close_task = task

    def _enqueue_json(self, session: _ClientSession, payload: Dict[str, Any]) -> None:
        self._enqueue_text(session, _encode_json(payload))

    def _push_table_snapshot(
        self,
        session: _ClientSession,
        spec: _SubscriptionSpec,
        *,
        changed_symbols: Optional[Sequence[str]] = None,
        preencoded_all_market: Optional[str] = None,
    ) -> bool:
        """按客户端订阅过滤截取并入队单表快照（增量更新时仅推变更标的，空结果不发送）。"""
        row_count, _, _ = self.runtime.cache.get_table_meta(spec.table)
        if row_count == 0:
            return False

        if changed_symbols is None:
            target_symbols: Optional[Sequence[str]] = spec.symbols
        elif spec.symbol_set is not None:
            target_symbols = [s for s in changed_symbols if s in spec.symbol_set]
            if not target_symbols:
                return False
        else:
            if preencoded_all_market is not None:
                self._enqueue_text(session, preencoded_all_market)
                return True
            target_symbols = changed_symbols

        payload = self.runtime.cache.format_snapshot_payload(
            spec.table,
            symbols=target_symbols,
            envelope_type="snapshot",
        )
        if payload["count"] == 0:
            return False
        self._enqueue_json(session, payload)
        return True

    async def _on_runtime_snapshot(
        self,
        table: str,
        ts: int,
        symbols: Optional[Sequence[str]] = None,
    ) -> None:
        """实时流更新缓冲后的增量广播钩子（仅推本批变更标的；定时表仅走 status 通知）。"""
        if not self.runtime.cache.has_table(table):
            return
        changed_symbols = symbols
        if changed_symbols is not None and not changed_symbols:
            return
        preencoded_all_market: Optional[str] = None
        if changed_symbols is not None:
            has_all_market = any(
                (spec := s.subscriptions.get(table)) is not None and spec.symbol_set is None
                for s in self._clients.values()
            )
            if has_all_market:
                payload = self.runtime.cache.format_snapshot_payload(
                    table,
                    symbols=changed_symbols,
                    envelope_type="snapshot",
                )
                if payload["count"] > 0:
                    preencoded_all_market = _encode_json(payload)

        for session in list(self._clients.values()):
            spec = session.subscriptions.get(table)
            if spec is not None:
                self._push_table_snapshot(
                    session,
                    spec,
                    changed_symbols=changed_symbols,
                    preencoded_all_market=preencoded_all_market,
                )

    async def _on_runtime_status(self, event: StatusEvent) -> None:
        """将主备源切换/恢复/断连事件主动推流至订阅了对应表的客户端。"""
        payload = event.to_ws_dict()
        for session in list(self._clients.values()):
            if event.table in session.subscriptions:
                self._enqueue_json(session, payload)

    def _resolve_tables(
        self,
        raw_tables: Any,
        *,
        include_scheduled: bool = True,
    ) -> Tuple[Optional[List[str]], Optional[str]]:
        if not isinstance(raw_tables, list) or not raw_tables:
            return None, "'tables' 必须是非空表名列表"

        stream_tables = self.runtime.cache.list_tables()
        known = (
            list(dict.fromkeys([*stream_tables, *self.runtime.scheduled_runners.keys()]))
            if include_scheduled
            else stream_tables
        )
        known_set = set(known)
        if raw_tables == ["*"] or "*" in raw_tables:
            return known, None

        resolved: List[str] = []
        for item in raw_tables:
            table_id = str(item)
            if table_id not in known_set:
                if not include_scheduled and table_id in self.runtime.scheduled_runners:
                    return None, f"定时表 '{table_id}' 仅持久化至磁盘 Parquet，请通过 DataReader 读取"
                return None, f"未知的数据表: {table_id}"
            if table_id not in resolved:
                resolved.append(table_id)
        return resolved, None

    @staticmethod
    def _parse_symbols(raw_symbols: Any) -> Optional[List[str]]:
        if not raw_symbols:
            return None
        if not isinstance(raw_symbols, list):
            raise ValueError("'symbols' 必须是字符串列表")
        cleaned = [str(s) for s in raw_symbols if str(s).strip()]
        return list(dict.fromkeys(cleaned)) if cleaned else None

    def _handle_subscribe(self, session: _ClientSession, msg: Dict[str, Any], req_id: Optional[str]) -> None:
        resolved_tables, err = self._resolve_tables(msg.get("tables"))
        if err is not None or resolved_tables is None:
            self._enqueue_json(session, _error_ack(req_id, "subscribe", err or "invalid tables"))
            return

        try:
            symbols = self._parse_symbols(msg.get("symbols"))
        except ValueError as exc:
            self._enqueue_json(session, _error_ack(req_id, "subscribe", str(exc)))
            return

        self._enqueue_json(
            session,
            {
                "type": "ack",
                "req_id": req_id,
                "op": "subscribe",
                "ok": True,
                "tables": resolved_tables,
                "ts": now_ms(),
            },
        )

        for table in resolved_tables:
            spec = _SubscriptionSpec(
                table=table,
                symbols=symbols,
            )
            session.subscriptions[table] = spec
            # 仅实时流在订阅后回送内存快照基线；定时表只通过 status 推送更新通知
            if self.runtime.cache.has_table(table):
                self._push_table_snapshot(session, spec)

    def _handle_unsubscribe(self, session: _ClientSession, msg: Dict[str, Any], req_id: Optional[str]) -> None:
        raw_tables = msg.get("tables")
        if not raw_tables or raw_tables == ["*"] or "*" in raw_tables:
            removed = list(session.subscriptions.keys())
            session.subscriptions.clear()
        elif isinstance(raw_tables, list):
            removed = [str(t) for t in raw_tables if str(t) in session.subscriptions]
            for table in removed:
                session.subscriptions.pop(table, None)
        else:
            self._enqueue_json(session, _error_ack(req_id, "unsubscribe", "'tables' 必须是列表"))
            return

        self._enqueue_json(
            session,
            {
                "type": "ack",
                "req_id": req_id,
                "op": "unsubscribe",
                "ok": True,
                "tables": removed,
                "ts": now_ms(),
            },
        )

    def _handle_snapshot(self, session: _ClientSession, msg: Dict[str, Any], req_id: Optional[str]) -> None:
        """处理按需单次截面点查（WS ``snapshot`` 操作）。"""
        try:
            symbols = self._parse_symbols(msg.get("symbols"))
        except ValueError as exc:
            self._enqueue_json(session, _error_ack(req_id, "snapshot", str(exc)))
            return

        table = msg.get("table")
        tables = msg.get("tables")
        if table is None and not tables:
            self._enqueue_json(session, _error_ack(req_id, "snapshot", "必须指定 'table' 或 'tables'"))
            return

        if tables is not None:
            resolved_tables, err = self._resolve_tables(tables, include_scheduled=False)
            if err is not None or resolved_tables is None:
                self._enqueue_json(session, _error_ack(req_id, "snapshot", err or "invalid tables"))
                return
            multi = self.runtime.cache.format_multi_snapshot_payload(resolved_tables, symbols=symbols)
            self._enqueue_json(
                session,
                {
                    "type": "snapshot",
                    "req_id": req_id,
                    **multi,
                },
            )
            return

        table_id = str(table)
        if not self.runtime.cache.has_table(table_id):
            if table_id in self.runtime.scheduled_runners:
                self._enqueue_json(
                    session,
                    _error_ack(
                        req_id,
                        "snapshot",
                        f"定时表 '{table_id}' 仅持久化至磁盘 Parquet，请通过 DataReader 读取",
                    ),
                )
            else:
                self._enqueue_json(session, _error_ack(req_id, "snapshot", f"未知的数据表: {table_id}"))
            return

        payload = self.runtime.cache.format_snapshot_payload(
            table_id,
            symbols=symbols,
            envelope_type="snapshot",
        )
        if req_id is not None:
            payload["req_id"] = req_id
        self._enqueue_json(session, payload)

    def _handle_health(self, session: _ClientSession, req_id: Optional[str]) -> None:
        health = self.runtime.get_health(ws_clients=self.client_count)
        self._enqueue_json(
            session,
            {
                "type": "health",
                "req_id": req_id,
                "ts": now_ms(),
                **health,
            },
        )

    def _stop_log_subscription(self, session: _ClientSession) -> None:
        if session.log_relay_task is not None and not session.log_relay_task.done():
            session.log_relay_task.cancel()
        session.log_relay_task = None
        if session.log_subscription is not None:
            log_broadcaster.unsubscribe(session.log_subscription)
            session.log_subscription = None

    async def _log_relay_loop(self, session: _ClientSession, sub: LogSubscription, min_exclusive_id: int = 0) -> None:
        try:
            while True:
                entry = await sub.queue.get()
                if int(entry.get("id", 0)) <= min_exclusive_id:
                    continue
                self._enqueue_json(session, {"type": "log", "data": entry})
        except asyncio.CancelledError:
            pass

    def _handle_logs(self, session: _ClientSession, msg: Dict[str, Any], req_id: Optional[str]) -> None:
        raw_limit = msg.get("limit", 100)
        try:
            limit = max(1, min(int(raw_limit), 200))
        except (TypeError, ValueError):
            limit = 100
        items, total, has_more = log_broadcaster.get_history(
            limit=limit,
            level=msg.get("level"),
            service=msg.get("service"),
            tag=msg.get("tag"),
            keyword=msg.get("keyword"),
        )
        self._enqueue_json(
            session,
            {
                "type": "logs",
                "req_id": req_id,
                "items": items,
                "total": total,
                "has_more": has_more,
            },
        )

    def _handle_subscribe_logs(self, session: _ClientSession, msg: Dict[str, Any], req_id: Optional[str]) -> None:
        self._stop_log_subscription(session)
        level = msg.get("level")
        service = msg.get("service")
        tag = msg.get("tag")
        keyword = msg.get("keyword")
        raw_history = msg.get("history", 50)
        try:
            history = max(0, min(int(raw_history), 200))
        except (TypeError, ValueError):
            history = 50

        sub = log_broadcaster.subscribe(level=level, service=service, tag=tag, keyword=keyword)
        session.log_subscription = sub
        self._enqueue_json(session, {"type": "ack", "req_id": req_id, "op": "subscribe_logs"})
        last_hist_id = 0
        if history > 0:
            items, _, has_more = log_broadcaster.get_history(
                limit=history,
                level=level,
                service=service,
                tag=tag,
                keyword=keyword,
            )
            if items:
                last_hist_id = max(int(item.get("id", 0)) for item in items)
            self._enqueue_json(
                session,
                {"type": "logs_history", "req_id": req_id, "items": items, "has_more": has_more},
            )
        session.log_relay_task = asyncio.create_task(
            self._log_relay_loop(session, sub, min_exclusive_id=last_hist_id),
            name=f"living-ws-logs-{session.client_id}",
        )

    def _handle_unsubscribe_logs(self, session: _ClientSession, req_id: Optional[str]) -> None:
        self._stop_log_subscription(session)
        self._enqueue_json(session, {"type": "ack", "req_id": req_id, "op": "unsubscribe_logs"})

    def _handle_client_message(self, session: _ClientSession, raw_text: str) -> None:
        try:
            msg = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            self._enqueue_json(session, _error_ack(None, None, f"无效 JSON: {exc}"))
            return

        if not isinstance(msg, dict):
            self._enqueue_json(session, _error_ack(None, None, "消息体必须是 JSON 对象"))
            return

        op = msg.get("op")
        req_id = msg.get("req_id")
        if op == "ping":
            self._enqueue_json(session, {"type": "pong", "req_id": req_id, "ts": now_ms()})
        elif op == "subscribe":
            self._handle_subscribe(session, msg, req_id)
        elif op == "unsubscribe":
            self._handle_unsubscribe(session, msg, req_id)
        elif op == "snapshot":
            self._handle_snapshot(session, msg, req_id)
        elif op == "health":
            self._handle_health(session, req_id)
        elif op == "logs":
            self._handle_logs(session, msg, req_id)
        elif op == "subscribe_logs":
            self._handle_subscribe_logs(session, msg, req_id)
        elif op == "unsubscribe_logs":
            self._handle_unsubscribe_logs(session, req_id)
        else:
            self._enqueue_json(session, _error_ack(req_id, op, f"不支持的操作类型: {op}"))

    async def _sender_loop(self, session: _ClientSession) -> None:
        while True:
            payload_text = await session.queue.get()
            await session.websocket.send(payload_text)

    async def _handle_connection(self, websocket: ServerConnection) -> None:
        client_id = self._next_client_id
        self._next_client_id += 1
        session = _ClientSession(
            client_id=client_id,
            websocket=websocket,
            queue=asyncio.Queue(maxsize=self._max_client_queue),
        )
        self._clients[client_id] = session
        logger.info(f"[Living:WS] 客户端 #{client_id} 已连接: remote={websocket.remote_address}")

        sender_task = asyncio.create_task(self._sender_loop(session), name=f"living-ws-send-{client_id}")

        try:
            async for raw in websocket:
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", errors="replace")
                self._handle_client_message(session, raw)
        except ConnectionClosed:
            pass
        finally:
            self._stop_log_subscription(session)
            self._clients.pop(client_id, None)
            if not sender_task.done():
                sender_task.cancel()
            pending_tasks: List[asyncio.Task[Any]] = [sender_task]
            if session.close_task is not None:
                pending_tasks.append(session.close_task)
            await asyncio.gather(*pending_tasks, return_exceptions=True)
            logger.info(f"[Living:WS] 客户端 #{client_id} 已断开")

    async def start(self) -> None:
        """启动运行时（若由本服务端托管）并监听 WebSocket 端口。"""
        if self._server is not None:
            return
        if self._manage_runtime:
            await self.runtime.start()

        self._server = await serve(
            self._handle_connection,
            host=self.config.host,
            port=self.config.port,
            process_request=self._process_request,
        )
        # 解析实际绑定端口（支持 port=0 测试场景）
        sockets = self._server.sockets or ()
        if sockets:
            self._bound_port = sockets[0].getsockname()[1]
        logger.info(f"[Living:WS] 实时网关已就绪: {self.ws_url}")

    async def stop(self) -> None:
        """关闭 WebSocket 服务与运行时任务。"""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        if self._manage_runtime:
            await self.runtime.stop()
        logger.info("[Living:WS] 实时网关已停止")

    async def serve_forever(self, stop_event: Optional[asyncio.Event] = None) -> None:
        """前台持续运行网关直至收到取消信号或 ``stop_event``。"""
        wait_event = stop_event or asyncio.Event()
        try:
            await self.start()
            await wait_event.wait()
        except (KeyboardInterrupt, asyncio.CancelledError):
            pass
        finally:
            await self.stop()

    async def __aenter__(self) -> "LivingWSServer":
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.stop()
