"""
cq/data/living/stream_runner.py

Living 单条实时行情流采集执行器（StreamRunner），与 ScheduledTableRunner 对称：
- 统一编排 poll（定时轮询）与 push（事件驱动）双采集模式；
- 非交易时段依据 TradeCalendarService 精确计算休眠时长，故障时经 FailoverChain 无感切换；
- 盘中按 flush.chunk 异步微批暂存至 .staging，休市或退出时收敛落盘缓冲。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from cq.data.config.living import ProviderConfig, StreamConfig, parse_duration
from cq.data.config.models import ProxyConfig
from cq.data.living.cache import SnapshotCache, now_ms
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.context import SnapshotListener, StatusEvent, StatusListener
from cq.data.living.failover import FailoverChain
from cq.data.living.limiter import LimiterManager
from cq.data.living.provider.base import BaseQuoteProvider
from cq.data.living.provider.registry import LivingProviderRegistry
from cq.data.living.storage import StreamStorage
from cq.data.living.symbols import SymbolPoolService
from cq.data.logger import get_logger

logger = get_logger(__name__)

ProviderFactory = Callable[[ProviderConfig, str], BaseQuoteProvider]


class StreamRunner:
    """
    单条实时行情流采集执行器，统一编排 poll（定时轮询）与 push（事件驱动）双采集模式：
    - poll 模式按 stream.interval 周期拉取全量快照；
    - push 模式忽略 stream.interval，经可选微批合并窗口等待上游增量推送并原样入缓存/落盘；
    - 非交易时段依据 TradeCalendarService 精确计算休眠时长，故障时经 FailoverChain 无感切换。
    """

    def __init__(
        self,
        stream: StreamConfig,
        calendar: TradeCalendarService,
        cache: SnapshotCache,
        *,
        symbol_pool: Optional[SymbolPoolService] = None,
        provider_factory: Optional[ProviderFactory] = None,
        max_idle_sleep_seconds: float = 60.0,
        initial_symbols: Optional[Sequence[str]] = None,
        on_snapshot: Optional[SnapshotListener] = None,
        on_status: Optional[StatusListener] = None,
        storage: Optional[StreamStorage] = None,
        limiters: Optional[LimiterManager] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ) -> None:
        self.stream = stream
        self.table = stream.table
        self.name = f"stream-{stream.table}"
        self.calendar = calendar
        self.cache = cache
        self._symbol_pool = symbol_pool
        self._provider_factory = provider_factory or self._default_provider_factory
        self._max_idle_sleep_seconds = max(0.05, float(max_idle_sleep_seconds))
        self._symbols: List[str] = list(dict.fromkeys(initial_symbols)) if initial_symbols else []
        self._on_snapshot = on_snapshot
        self._on_status = on_status
        self._storage = storage
        self._limiters = limiters
        self._proxy_config = proxy_config

        self._chain: Optional[FailoverChain[BaseQuoteProvider]] = None
        self._opened: bool = False
        self._last_in_session: Optional[bool] = None
        self._last_flush_mono: float = time.monotonic()
        self._flush_task: Optional[asyncio.Task[int]] = None
        self._last_push_activity_mono: float = time.monotonic()
        self._push_backoff_seconds: float = 0.0

        self.cache.register_table(self.table)

    def _default_provider_factory(self, cfg: ProviderConfig, table: str) -> BaseQuoteProvider:
        create_kwargs: Dict[str, Any] = {"table": table, "limiters": self._limiters}
        if self._proxy_config is not None:
            create_kwargs["proxy_config"] = self._proxy_config
        return LivingProviderRegistry.create(cfg, **create_kwargs)

    @property
    def active_provider_name(self) -> Optional[str]:
        return self._chain.active_name if self._chain is not None else None

    @property
    def is_connected(self) -> bool:
        return self._chain.is_connected if self._chain is not None else False

    @property
    def active_delivery_mode(self) -> str:
        if self._chain is not None and self._chain.is_connected and self._chain.active_slot is not None:
            return self._chain.active_slot.item.delivery_mode
        return "poll"

    def is_in_session(self) -> bool:
        """当前流是否处于可采集交易时段窗口。"""
        return self.calendar.is_in_session()

    async def open(self) -> None:
        """初始化并打开所有配置的驱动连接；全部不可用时显式抛错。"""
        if self._opened:
            return

        slots: List[tuple[str, BaseQuoteProvider]] = []
        open_errors: List[str] = []

        for pcfg in sorted(self.stream.sources, key=lambda s: s.priority):
            try:
                provider = self._provider_factory(pcfg, self.table)
                await provider.open()
                slots.append((pcfg.name, provider))
            except Exception as exc:
                err_msg = f"{pcfg.name}: {exc}"
                open_errors.append(err_msg)
                logger.warning(f"[Living:{self.table}] 驱动初始化失败 ({err_msg})")

        if not slots:
            joined = "; ".join(open_errors) or "未配置可用驱动"
            raise RuntimeError(f"流 {self.table} 所有驱动均初始化失败: {joined}")

        self._chain = FailoverChain(
            f"Living:{self.table}",
            slots,
            max_failures=self.stream.fallback.max_failures,
            health_check_seconds=self.stream.fallback.health_check_seconds,
        )
        self._opened = True

    async def _await_pending_flush(self) -> None:
        """等待当前后台微批刷盘任务完成；异常已在 _on_flush_done 统一记录。"""
        task = self._flush_task
        if task is None:
            return
        self._flush_task = None
        if not task.done():
            try:
                await task
            except Exception:
                # _on_flush_done 回调会记录异常并推进冷却时间戳
                pass

    def _on_flush_done(self, task: asyncio.Task[int]) -> None:
        if self._flush_task is task:
            self._flush_task = None
        # 无论成功或失败都推进刷盘时间戳，避免磁盘/I/O 异常时每轮 3s 高频重试
        self._last_flush_mono = time.monotonic()
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error(f"[Living:{self.table}] 微批刷盘失败: {exc}")

    async def close(self) -> None:
        """优雅关闭所有驱动会话，并强制刷出内存残留微批缓冲。"""
        if self._storage is not None:
            try:
                await self._await_pending_flush()
            except Exception as exc:
                logger.error(f"[Living:{self.table}] 等待后台刷盘失败: {exc}")
            try:
                await self._storage.flush_chunk()
            except Exception as exc:
                logger.error(f"[Living:{self.table}] 退出刷盘失败: {exc}")

        if self._chain is not None:
            for slot in self._chain.slots:
                try:
                    await slot.item.close()
                except Exception as exc:
                    logger.warning(f"[Living:{self.table}] 关闭驱动 {slot.name} 异常: {exc}")
        self._opened = False

    async def _emit_status(self, *, connected: bool, active_provider: Optional[str], reason: str) -> None:
        if self._on_status is None:
            return
        await self._on_status(
            StatusEvent(
                table=self.table,
                connected=connected,
                active_provider=active_provider,
                reason=reason,
            )
        )

    async def _resolve_symbols(self) -> List[str]:
        """从显式覆盖列表或共享 SymbolPoolService 获取标的池。"""
        if self._symbols:
            return self._symbols
        if self._symbol_pool is not None:
            if not self._symbol_pool.symbols:
                await self._symbol_pool.ensure_ready(save=True)
            return self._symbol_pool.symbols
        raise RuntimeError(f"流 {self.table} 未配置标的池 (symbols)，无法为按标的查询的驱动提供代码列表")

    @staticmethod
    async def _probe_provider(provider: BaseQuoteProvider) -> tuple[bool, Optional[str]]:
        res = await provider.probe()
        return res.ok, res.error

    async def _resolve_symbols_for_provider(self, provider: BaseQuoteProvider) -> Optional[List[str]]:
        if not (provider.requires_symbols or not provider.supports_full_market):
            return None
        return await self._resolve_symbols()

    async def _commit_frames(self, slot_name: str, frames: Sequence[Any]) -> int:
        if not frames:
            return 0
        update_ts = now_ms()
        count = self.cache.update(self.table, frames, source=slot_name, ts=update_ts)
        if self._storage is not None:
            self._storage.append(frames)
        if count > 0 and self._on_snapshot is not None:
            changed_symbols = list(dict.fromkeys(f.symbol for f in frames))
            await self._on_snapshot(self.table, update_ts, changed_symbols)
        return count

    async def _ensure_chain_ready(self) -> bool:
        if not self._opened:
            await self.open()
        assert self._chain is not None

        recovered = await self._chain.try_recover(self._probe_provider)
        if recovered is not None:
            connected, active_name, reason = recovered
            await self._emit_status(connected=connected, active_provider=active_name, reason=reason)

        return self._chain.is_connected

    async def _poll_attempt(self, *, exclude_indices: Optional[set[int]] = None) -> int:
        assert self._chain is not None
        tried_indices: set[int] = set(exclude_indices) if exclude_indices else set()
        while True:
            attempt = self._chain.next_attempt_slot(tried_indices)
            if attempt is None:
                return 0
            slot_idx, slot = attempt
            tried_indices.add(slot_idx)

            # 整轮冷却中的驱动直接跳过并尝试下一备源，避免 sleep 阻塞探活恢复、休市刷盘与停机信号
            if slot.item.cooldown_remaining() > 0:
                continue

            try:
                symbols_arg = await self._resolve_symbols_for_provider(slot.item)
            except Exception as exc:
                logger.warning(f"[Living:{self.table}] 标的池解析失败 (不计入源故障): {exc}")
                return 0

            try:
                frames = await slot.item.fetch_quotes(symbols_arg)
                self._chain.record_success(slot)
                count = await self._commit_frames(slot.name, frames)
                if slot.item.delivery_mode == "push" and self._chain.active_slot is slot:
                    self._last_push_activity_mono = time.monotonic()
                return count
            except Exception as exc:
                _switched, status_change = self._chain.record_failure(slot, str(exc))
                if status_change is not None:
                    connected, active_name, reason = status_change
                    await self._emit_status(connected=connected, active_provider=active_name, reason=reason)

    async def poll_once(self) -> int:
        """
        执行单次 poll 采样周期：高优先级探活恢复、必要时获取标的池、行情拉取与缓冲区更新。
        返回本轮写入缓冲区的记录条数。
        """
        if not await self._ensure_chain_ready():
            return 0
        return await self._poll_attempt()

    def _push_error_backoff(self) -> float:
        """计算 push 异常/瞬断退避时长（带 50ms 下界保护，避免 interval=0s 退化为 CPU 空转）。"""
        return max(0.05, min(self.stream.interval_seconds, 1.0))

    async def push_once(self, *, timeout: Optional[float] = None) -> int:
        """
        执行单次 push 事件等待周期：阻塞等待上游推送（首帧基线由驱动内部原子闭环）并原样入缓冲。
        若当前激活源不是 push 模式或触发故障切换，立即跳过已失败槽位转由备源兜底。
        """
        self._push_backoff_seconds = 0.0
        if not await self._ensure_chain_ready():
            self._push_backoff_seconds = self._push_error_backoff()
            return 0
        assert self._chain is not None

        slot = self._chain.active_slot
        if (
            slot is None
            or slot.is_tripped
            or slot.item.delivery_mode != "push"
            or slot.item.cooldown_remaining() > 0
        ):
            cooldown = slot.item.cooldown_remaining() if slot is not None else 0.0
            count = await self._poll_attempt()
            # 主源冷却或无可用备源兜底时施加退避，既防止 run() 忙等，也避免冷却期零间隔高频请求 poll 备源
            if self.active_delivery_mode == "push":
                if cooldown > 0:
                    self._push_backoff_seconds = max(0.05, min(cooldown, self.stream.interval_seconds or 1.0))
                elif count == 0:
                    self._push_backoff_seconds = self._push_error_backoff()
            elif count > 0:
                self._push_backoff_seconds = self.stream.interval_seconds
            return count

        try:
            symbols_arg = await self._resolve_symbols_for_provider(slot.item)
        except Exception as exc:
            logger.warning(f"[Living:{self.table}] 标的池解析失败 (不计入源故障): {exc}")
            self._push_backoff_seconds = self._push_error_backoff()
            return 0

        try:
            frames = await slot.item.wait_push_quotes(
                symbols_arg,
                timeout=timeout,
                coalesce_seconds=self.stream.push_window_seconds,
            )
            if frames:
                self._chain.record_success(slot)
                self._last_push_activity_mono = time.monotonic()
                return await self._commit_frames(slot.name, frames)

            # 静默超时时若超出心跳周期仍无任何推送，主动 probe() 防止半开死链假健康
            stale_limit = self.stream.fallback.health_check_seconds
            if stale_limit > 0 and (time.monotonic() - self._last_push_activity_mono) >= stale_limit:
                ok, err = await self._probe_provider(slot.item)
                if ok:
                    self._last_push_activity_mono = time.monotonic()
                else:
                    raise RuntimeError(err or "Push provider silent health probe failed")
            return 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed_idx = next((i for i, s in enumerate(self._chain.slots) if s is slot), None)
            _switched, status_change = self._chain.record_failure(slot, str(exc))
            if status_change is not None:
                connected, active_name, reason = status_change
                await self._emit_status(connected=connected, active_provider=active_name, reason=reason)
            # 跳过刚失败的同一 push 槽位，避免 max_failures=2 下单轮双倍计数或读取陈旧缓存误清零计数
            exclude = {failed_idx} if failed_idx is not None else None
            count = await self._poll_attempt(exclude_indices=exclude)
            if self._chain.active_slot is slot and not slot.is_tripped:
                # 尚未熔断（如 max_failures=2 第 1 次瞬断）：给后台 WS 重连留出退避窗口，防止 1ms 内连撞 2 次直接熔断
                self._push_backoff_seconds = self._push_error_backoff()
            elif count > 0 and self.active_delivery_mode != "push":
                # 已熔断切换至 poll 备源且本轮兜底已拉取成功：按 interval 正常节拍继续，避免切源瞬间双倍拉取
                self._push_backoff_seconds = self.stream.interval_seconds
            elif count == 0:
                # 切源后备源本轮兜底亦失败：施加退避，避免 max_failures>1 的备源 1ms 内连撞熔断
                self._push_backoff_seconds = self._push_error_backoff()
            return count

    async def flush_chunk_if_due(self) -> None:
        """按 flush.chunk 周期在后台异步将内存缓冲微批刷入 .staging，不阻塞主采集循环。"""
        if self._storage is None:
            return
        if self._flush_task is not None and not self._flush_task.done():
            return
        now_mono = time.monotonic()
        chunk_s = max(1.0, parse_duration(self.stream.flush.chunk))
        if self._storage.pending_count() > 0 and (now_mono - self._last_flush_mono) >= chunk_s:
            task = asyncio.create_task(self._storage.flush_chunk())
            self._flush_task = task
            task.add_done_callback(self._on_flush_done)

    async def _handle_session_close(self, stop_event: asyncio.Event) -> bool:
        """
        交易时段结束 (True -> False) 收尾处理：
        1. 若配置 close_delay > 0，等待延迟后补采 1 次最后一帧（覆盖收盘集合竞价延迟推送）；
        2. 等待后台刷盘完成并将残留缓冲刷入 .staging。
        返回 True 表示收到 stop_event 需退出采集循环。
        """
        delay_s = self.stream.close_delay_seconds
        if delay_s > 0:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=delay_s)
                return True
            except asyncio.TimeoutError:
                pass
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"[Living:{self.table}] 收盘补采最后一帧异常: {exc}")

        if self._storage is not None:
            try:
                await self._await_pending_flush()
                if await self._storage.flush_chunk() > 0:
                    self._last_flush_mono = time.monotonic()
            except Exception as exc:
                logger.error(f"[Living:{self.table}] 休市刷盘失败: {exc}")
        return False

    async def _run_cancellable_push(self, stop_event: asyncio.Event, *, timeout: float) -> bool:
        """在等待 push 推送期间响应 stop_event，停机时毫秒级打断等待。返回 True 表示收到停机信号。"""
        push_task = asyncio.create_task(self.push_once(timeout=timeout))
        stop_task = asyncio.create_task(stop_event.wait())
        try:
            done, pending = await asyncio.wait(
                {push_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            for t in (push_task, stop_task):
                t.cancel()
                try:
                    await t
                except BaseException:
                    pass
            raise

        for t in pending:
            t.cancel()
            try:
                await t
            except BaseException:
                pass

        if stop_event.is_set():
            if push_task in done and not push_task.cancelled():
                push_task.exception()
            return True

        if push_task in done:
            push_task.result()
        return False

    async def run(self, stop_event: asyncio.Event) -> None:
        """持续运行盘中采集循环直至收到 stop_event（自动按激活源适配 push / poll 模式）。"""
        await self.open()
        interval_s = self.stream.interval_seconds
        push_wait_s = min(5.0, max(0.5, parse_duration(self.stream.flush.chunk)))
        self._last_flush_mono = time.monotonic()

        while not stop_event.is_set():
            in_session = self.is_in_session()
            if in_session != self._last_in_session:
                prev_session = self._last_in_session
                self._last_in_session = in_session
                state_desc = "进入交易时段，开始采集" if in_session else "非交易时段，进入休眠"
                logger.info(f"[Living:{self.table}] {state_desc}")
                if prev_session is True and not in_session:
                    if await self._handle_session_close(stop_event):
                        break
                    in_session = self.is_in_session()
                    self._last_in_session = in_session

            if not in_session:
                wait_s = self.calendar.seconds_until_next_session(
                    max_sleep=self._max_idle_sleep_seconds
                )
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
                    break
                except asyncio.TimeoutError:
                    continue

            if self.active_delivery_mode == "push":
                try:
                    stopped = await self._run_cancellable_push(stop_event, timeout=push_wait_s)
                    if stopped:
                        break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.exception(f"[Living:{self.table}] Push 采集发生未预期异常: {exc}")
                    self._push_backoff_seconds = self._push_error_backoff()
                await self.flush_chunk_if_due()
                if self._push_backoff_seconds > 0:
                    backoff_s = self._push_backoff_seconds
                    self._push_backoff_seconds = 0.0
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=backoff_s)
                        break
                    except asyncio.TimeoutError:
                        pass
                continue

            tick_start = time.monotonic()
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"[Living:{self.table}] 轮询发生未预期异常: {exc}")

            await self.flush_chunk_if_due()

            # 若本轮 poll_once() 刚探测恢复至 push 主源，直接进入 push 事件循环，不空睡 interval_s
            if self.active_delivery_mode == "push":
                continue

            elapsed = time.monotonic() - tick_start
            wait_s = max(0.0, interval_s - elapsed)
            if wait_s > 0:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
                    break
                except asyncio.TimeoutError:
                    continue

    def get_status(self) -> Dict[str, Any]:
        """返回用于 ``health`` 操作的当前流健康与统计摘要。"""
        row_count, source, last_ts = self.cache.get_table_meta(self.table)
        return {
            "connected": self.is_connected,
            "active_provider": self.active_provider_name or source,
            "delivery_mode": self.active_delivery_mode,
            "symbols": row_count if row_count > 0 else len(self._symbols),
            "in_session": self.is_in_session(),
            "last_update_ts": last_ts,
            "consecutive_failures": self._chain.consecutive_failures if self._chain else 0,
            "last_error": self._chain.last_error if self._chain else None,
        }
