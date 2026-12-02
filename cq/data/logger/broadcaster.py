"""
cq/data/logger/broadcaster.py

进程级日志广播器、订阅句柄、大文件尾部逆向分页读取与过滤/截断工具。
与传输协议无关，同时服务于 REST 历史查询、SSE 实时流与 WebSocket 订阅。
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple, Union

MAX_LOG_MESSAGE_CHARS = 8192
DEFAULT_HISTORY_SIZE = 2000
MAX_QUERY_LIMIT = 500
DEFAULT_FILE_SCAN_BYTES = 4 * 1024 * 1024  # 4 MB 尾部扫描窗口，防止大日志文件 OOM

LEVEL_PRIORITY: Dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "WARN": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}

_SAFE_SERVICE_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+$")

_FILE_LINE_PATTERN = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})\s*\|\s*"
    r"(?P<level>[A-Z]+)\s*\|\s*(?P<service_tag>[^\s|]+)\s*\|\s*"
    r"(?P<logger>.+?:\d+)\s+-\s+(?P<message>.*)$"
)


def normalize_level_name(level: Optional[str], default: str = "INFO") -> str:
    """规范化日志级别字符串。"""
    if not level:
        return default
    cleaned = str(level).strip().upper()
    if cleaned == "WARN":
        return "WARNING"
    return cleaned if cleaned in LEVEL_PRIORITY else default


def level_to_int(level: Optional[str], default: int = logging.INFO) -> int:
    """将日志级别字符串转换为标准 logging 整型级别。"""
    if not level:
        return default
    return LEVEL_PRIORITY.get(str(level).strip().upper(), default)


def truncate_message(text: str, max_chars: Optional[int] = MAX_LOG_MESSAGE_CHARS) -> str:
    """对超长日志消息进行安全截断，防止 SSE / WS / 内存缓冲传输膨胀；max_chars <= 0 或 None 表示不截断。"""
    if max_chars is None or max_chars <= 0 or len(text) <= max_chars:
        return text
    omitted = len(text) - max_chars
    return f"{text[:max_chars]}... [truncated {omitted} chars]"


def _split_service_tag(service_tag: str) -> Tuple[str, Optional[str]]:
    if ":" in service_tag:
        svc, tag = service_tag.split(":", 1)
        return svc, tag or None
    return service_tag, None


def _matches_filter(
    entry: Dict[str, Any],
    *,
    min_level: Optional[int] = None,
    service: Optional[str] = None,
    tag: Optional[str] = None,
    keyword_lower: Optional[str] = None,
) -> bool:
    if min_level is not None:
        entry_lvl = LEVEL_PRIORITY.get(str(entry.get("level", "")).upper(), logging.INFO)
        if entry_lvl < min_level:
            return False
    if service and entry.get("service") != service:
        return False
    if tag and entry.get("tag") != tag:
        return False
    if keyword_lower:
        msg = str(entry.get("message", "")).lower()
        lgr = str(entry.get("logger", "")).lower()
        entry_tag = str(entry.get("tag") or "").lower()
        if keyword_lower not in msg and keyword_lower not in lgr and keyword_lower not in entry_tag:
            return False
    return True


@dataclass(frozen=True)
class _FilterSpec:
    """不可变过滤条件快照，支持无锁原子替换。"""

    min_level: Optional[int] = None
    service: Optional[str] = None
    tag: Optional[str] = None
    keyword_lower: Optional[str] = None


@dataclass
class LogSubscription:
    """单个实时日志订阅会话句柄（支持无锁原子修改过滤条件）。"""

    queue: asyncio.Queue
    loop: Optional[asyncio.AbstractEventLoop]
    _filter: _FilterSpec = field(default_factory=_FilterSpec)
    _sync_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def update_filter(
        self,
        *,
        level: Optional[str] = None,
        service: Optional[str] = None,
        tag: Optional[str] = None,
        keyword: Optional[str] = None,
    ) -> None:
        self._filter = _FilterSpec(
            min_level=level_to_int(level) if level else None,
            service=service.strip() if service else None,
            tag=tag.strip() if tag else None,
            keyword_lower=keyword.strip().lower() if keyword else None,
        )

    def matches(self, entry: Dict[str, Any]) -> bool:
        f = self._filter
        return _matches_filter(
            entry,
            min_level=f.min_level,
            service=f.service,
            tag=f.tag,
            keyword_lower=f.keyword_lower,
        )


class LogBroadcaster:
    """
    进程级日志广播与历史缓冲单例（线程安全，支持跨线程投递至 asyncio 事件循环）。
    与传输协议无关，同时服务于 REST 历史查询、SSE 实时流与 WebSocket 订阅。
    """

    _instance: Optional["LogBroadcaster"] = None
    _lock = threading.Lock()

    def __new__(cls, max_history: Optional[int] = DEFAULT_HISTORY_SIZE) -> "LogBroadcaster":
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._init_state(max_history)
            return cls._instance

    def _init_state(self, max_history: Optional[int]) -> None:
        self.history: Deque[Dict[str, Any]] = deque(maxlen=max_history)
        self._subscribers: Dict[int, LogSubscription] = {}
        self._sub_lock = threading.Lock()
        self._seq_id: int = 0

    def next_id(self) -> int:
        with self._sub_lock:
            self._seq_id += 1
            return self._seq_id

    def publish(self, entry: Dict[str, Any]) -> None:
        """发布一条结构化日志到历史缓冲并异步推送给匹配订阅者（慢消费者自动丢弃最旧帧）。"""
        if "id" not in entry:
            entry["id"] = self.next_id()

        with self._sub_lock:
            self.history.append(entry)
            subs = list(self._subscribers.values())

        for sub in subs:
            if not sub.matches(entry):
                continue
            self._push_to_subscriber(sub, entry)

    @staticmethod
    def _push_to_subscriber(sub: LogSubscription, entry: Dict[str, Any]) -> None:
        def _enqueue() -> None:
            if sub.queue.full():
                try:
                    sub.queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                sub.queue.put_nowait(entry)
            except asyncio.QueueFull:
                pass

        if sub.loop is not None:
            if not sub.loop.is_closed():
                try:
                    sub.loop.call_soon_threadsafe(_enqueue)
                except RuntimeError:
                    pass
        else:
            with sub._sync_lock:
                _enqueue()

    def subscribe(
        self,
        *,
        level: Optional[str] = None,
        service: Optional[str] = None,
        tag: Optional[str] = None,
        keyword: Optional[str] = None,
        max_queue: int = 500,
    ) -> LogSubscription:
        """注册异步实时日志订阅者，返回可用于读取与动态过滤的 LogSubscription。"""
        try:
            loop: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        sub = LogSubscription(
            queue=asyncio.Queue(maxsize=max(16, max_queue)),
            loop=loop,
            _filter=_FilterSpec(
                min_level=level_to_int(level) if level else None,
                service=service.strip() if service else None,
                tag=tag.strip() if tag else None,
                keyword_lower=keyword.strip().lower() if keyword else None,
            ),
        )
        with self._sub_lock:
            self._subscribers[id(sub)] = sub
        return sub

    def unsubscribe(self, sub_or_queue: Union[LogSubscription, asyncio.Queue]) -> None:
        """注销订阅者。"""
        with self._sub_lock:
            if isinstance(sub_or_queue, LogSubscription):
                self._subscribers.pop(id(sub_or_queue), None)
            else:
                target_id = next(
                    (sid for sid, sub in self._subscribers.items() if sub.queue is sub_or_queue),
                    None,
                )
                if target_id is not None:
                    self._subscribers.pop(target_id, None)

    def get_history(
        self,
        *,
        limit: int = 100,
        level: Optional[str] = None,
        service: Optional[str] = None,
        tag: Optional[str] = None,
        keyword: Optional[str] = None,
        before_id: Optional[int] = None,
    ) -> Tuple[List[Dict[str, Any]], int, bool]:
        """
        查询内存缓冲中的历史日志，返回 (items, total_matching, has_more)。
        items 按时间正序返回（最新在末尾）。
        """
        bounded_limit = max(1, min(limit, MAX_QUERY_LIMIT))
        min_level = level_to_int(level) if level else None
        svc = service.strip() if service else None
        cleaned_tag = tag.strip() if tag else None
        kw = keyword.strip().lower() if keyword else None

        with self._sub_lock:
            snapshot = list(self.history)

        matched = [
            item for item in snapshot
            if _matches_filter(item, min_level=min_level, service=svc, tag=cleaned_tag, keyword_lower=kw)
            and (before_id is None or int(item.get("id", 0)) < before_id)
        ]
        total = len(matched)
        has_more = total > bounded_limit
        items = matched[-bounded_limit:] if total > bounded_limit else matched
        return items, total, has_more

    def clear_history(self) -> None:
        with self._sub_lock:
            self.history.clear()


log_broadcaster = LogBroadcaster()


def read_log_file(
    log_dir: Union[str, Path],
    *,
    service: str = "server",
    limit: int = 100,
    offset: int = 0,
    level: Optional[str] = None,
    tag: Optional[str] = None,
    keyword: Optional[str] = None,
    max_scan_bytes: int = DEFAULT_FILE_SCAN_BYTES,
    max_message_chars: Optional[int] = MAX_LOG_MESSAGE_CHARS,
) -> Tuple[List[Dict[str, Any]], bool, bool]:
    """
    安全读取大日志文件的尾部记录（从 EOF 逆向分块读取，严禁整文件读入内存）。
    返回 (items, has_more, truncated)。
    """
    bounded_limit = max(1, min(limit, MAX_QUERY_LIMIT))
    bounded_offset = max(0, offset)
    min_level = level_to_int(level) if level else None
    cleaned_tag = tag.strip() if tag else None
    kw = keyword.strip().lower() if keyword else None

    cleaned_service = (service or "").strip()
    if not cleaned_service or ".." in cleaned_service or not _SAFE_SERVICE_PATTERN.match(cleaned_service):
        raise ValueError(f"非法日志服务名: {service!r}")

    base_dir = Path(log_dir).resolve()
    target_file = (base_dir / f"{cleaned_service}.log").resolve()
    if target_file.parent != base_dir:
        raise ValueError(f"非法日志路径越界: {service!r}")
    if not target_file.is_file():
        return [], False, False

    file_size = target_file.stat().st_size
    if file_size == 0:
        return [], False, False

    scan_start = max(0, file_size - max_scan_bytes)
    truncated = scan_start > 0

    with open(target_file, "rb") as f:
        f.seek(scan_start)
        raw_bytes = f.read(file_size - scan_start)

    text = raw_bytes.decode("utf-8", errors="replace")
    lines = text.splitlines()
    if scan_start > 0 and lines:
        lines = lines[1:]

    raw_entries: List[Dict[str, Any]] = []
    for line in lines:
        m = _FILE_LINE_PATTERN.match(line)
        if m:
            parsed_svc, parsed_tag = _split_service_tag(m.group("service_tag").strip())
            raw_entries.append(
                {
                    "timestamp": m.group("timestamp"),
                    "level": m.group("level"),
                    "logger": m.group("logger").strip(),
                    "service": parsed_svc,
                    "tag": parsed_tag,
                    "_msg_lines": [m.group("message")],
                    "_raw_lines": [line],
                }
            )
        elif raw_entries:
            raw_entries[-1]["_msg_lines"].append(line)
            raw_entries[-1]["_raw_lines"].append(line)

    entries: List[Dict[str, Any]] = []
    for item in raw_entries:
        full_msg = "\n".join(item.pop("_msg_lines"))
        full_raw = "\n".join(item.pop("_raw_lines"))
        item["message"] = truncate_message(full_msg, max_message_chars)
        item["raw_text"] = truncate_message(full_raw, max_message_chars)
        entries.append(item)

    matched = [
        item for item in entries
        if _matches_filter(item, min_level=min_level, service=cleaned_service, tag=cleaned_tag, keyword_lower=kw)
    ]
    end_idx = len(matched) - bounded_offset
    if end_idx <= 0:
        return [], False, truncated
    start_idx = max(0, end_idx - bounded_limit)
    has_more = start_idx > 0
    return matched[start_idx:end_idx], has_more, truncated
