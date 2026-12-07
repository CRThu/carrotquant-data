"""
cq/data/living/runtime.py

Living 异步流式采集与总运行时编排：
- StreamRunner: 单条实时行情流的盘中采集与微批暂存执行器（基于 FailoverChain 熔断恢复）；
- LivingRuntime: 极简装配容器与生命周期管理，将所有流、定时表、日历、标的池与归档任务统一交由 Scheduler 调度。
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data import __version__
from cq.data.config import settings
from cq.data.living.cache import SnapshotCache, now_ms
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import (
    CalendarConfig,
    LivingConfig,
    ProviderConfig,
    StreamConfig,
    SymbolsConfig,
    parse_duration,
)
from cq.data.living.context import LivingContext, SnapshotListener, StatusEvent, StatusListener
from cq.data.living.events import EventSourceRegistry
from cq.data.living.failover import FailoverChain
from cq.data.living.fields import FieldSourceRegistry
from cq.data.living.limiter import LimiterManager
from cq.data.living.provider.base import BaseQuoteProvider
from cq.data.living.provider.registry import LivingProviderRegistry
from cq.data.living.scheduled_runner import ScheduledTableRunner
from cq.data.living.table_source import TableSourceFactory
from cq.data.living.scheduler import DailyRunner, Scheduler
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.symbols import SymbolPoolService
from cq.data.living.timeseries import TimeseriesSourceRegistry
from cq.data.utils.time_utils import ts_to_iso

ProviderFactory = Callable[[ProviderConfig, str], BaseQuoteProvider]
CalendarFactory = Callable[[CalendarConfig, str], TradeCalendarService]
SymbolPoolFactory = Callable[[SymbolsConfig, str], SymbolPoolService]


class StreamRunner:
    """
    单条实时行情流采集执行器。
    职责严格收敛为：盘中按 interval 采集 → 更新 SnapshotCache → 微批写入 .staging；
    非交易时段依据 TradeCalendarService 精确计算休眠时长，不再兼管日历刷新与盘后归档。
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

        self._chain: Optional[FailoverChain[BaseQuoteProvider]] = None
        self._opened: bool = False
        self._last_in_session: Optional[bool] = None
        self._last_flush_mono: float = time.monotonic()
        self._flush_task: Optional[asyncio.Task[int]] = None

        self.cache.register_table(self.table)

    def _default_provider_factory(self, cfg: ProviderConfig, table: str) -> BaseQuoteProvider:
        return LivingProviderRegistry.create(cfg, table=table, limiters=self._limiters)

    @property
    def active_provider_name(self) -> Optional[str]:
        return self._chain.active_name if self._chain is not None else None

    @property
    def is_connected(self) -> bool:
        return self._chain.is_connected if self._chain is not None else False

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

    async def poll_once(self) -> int:
        """
        执行单次采样周期：高优先级探活恢复、必要时获取标的池、行情拉取与缓冲区更新。
        返回本轮写入缓冲区的记录条数。
        """
        if not self._opened:
            await self.open()
        assert self._chain is not None

        recovered = await self._chain.try_recover(self._probe_provider)
        if recovered is not None:
            connected, active_name, reason = recovered
            await self._emit_status(connected=connected, active_provider=active_name, reason=reason)

        if not self._chain.is_connected:
            return 0

        max_attempts = len(self._chain.slots)
        for _ in range(max_attempts):
            slot = self._chain.active_slot
            if slot is None or not self._chain.is_connected:
                return 0

            # 整轮冷却中的驱动直接跳过本轮采集，避免 sleep 阻塞探活恢复、休市刷盘与停机信号
            if slot.item.cooldown_remaining() > 0:
                return 0

            symbols_arg: Optional[List[str]] = None
            if slot.item.requires_symbols or not slot.item.supports_full_market:
                try:
                    symbols_arg = await self._resolve_symbols()
                except Exception as exc:
                    logger.warning(f"[Living:{self.table}] 标的池解析失败 (不计入源故障): {exc}")
                    return 0

            try:
                frames = await slot.item.fetch_quotes(symbols_arg)
                self._chain.record_success(slot)

                update_ts = now_ms()
                count = self.cache.update(self.table, frames, source=slot.name, ts=update_ts)
                if self._storage is not None and frames:
                    self._storage.append(frames)
                if count > 0 and self._on_snapshot is not None:
                    await self._on_snapshot(self.table, update_ts)
                return count
            except Exception as exc:
                switched, status_change = self._chain.record_failure(slot, str(exc))
                if status_change is not None:
                    connected, active_name, reason = status_change
                    await self._emit_status(connected=connected, active_provider=active_name, reason=reason)
                if not switched:
                    return 0

        return 0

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

    async def run(self, stop_event: asyncio.Event) -> None:
        """持续运行盘中采集循环直至收到 stop_event。"""
        await self.open()
        interval_s = self.stream.interval_seconds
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

            tick_start = time.monotonic()
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"[Living:{self.table}] 轮询发生未预期异常: {exc}")

            await self.flush_chunk_if_due()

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
            "symbols": row_count if row_count > 0 else len(self._symbols),
            "in_session": self.is_in_session(),
            "last_update_ts": last_ts,
            "consecutive_failures": self._chain.consecutive_failures if self._chain else 0,
            "last_error": self._chain.last_error if self._chain else None,
        }


class LivingRuntime:
    """
    Living 服务总装配与生命周期容器。
    负责构建 LivingContext、注册所有流与每日定时任务至 Scheduler，并聚合全局健康状态。
    """

    def __init__(
        self,
        config: LivingConfig,
        *,
        cache: Optional[SnapshotCache] = None,
        provider_factory: Optional[ProviderFactory] = None,
        calendar_factory: Optional[CalendarFactory] = None,
        symbol_pool_factory: Optional[SymbolPoolFactory] = None,
        event_source_factory: Optional[TableSourceFactory] = None,
        field_source_factory: Optional[TableSourceFactory] = None,
        timeseries_source_factory: Optional[TableSourceFactory] = None,
        max_idle_sleep_seconds: float = 60.0,
        stream_filter: Optional[str] = None,
        symbols_override: Optional[Dict[str, Sequence[str]]] = None,
        storage_dir: Optional[str] = None,
        storage_enabled: Optional[bool] = None,
    ) -> None:
        self.config = config
        resolved_storage_enabled = config.storage.enabled if storage_enabled is None else storage_enabled
        resolved_storage_dir = storage_dir or config.storage.dir or settings.data_dir

        self.context = LivingContext(
            config,
            cache=cache,
            storage_dir=resolved_storage_dir,
            storage_enabled=resolved_storage_enabled,
        )
        self.cache = self.context.cache

        self._provider_factory = provider_factory
        self._calendar_factory = calendar_factory or self._default_calendar_factory
        self._symbol_pool_factory = symbol_pool_factory or self._default_symbol_pool_factory
        self._event_source_factory = event_source_factory or EventSourceRegistry.create
        self._field_source_factory = field_source_factory or FieldSourceRegistry.create
        self._timeseries_source_factory = timeseries_source_factory or TimeseriesSourceRegistry.create
        self._max_idle_sleep_seconds = max(0.05, float(max_idle_sleep_seconds))
        self._symbols_override = symbols_override or {}

        self._calendars = self.context.calendars
        self._symbol_pools = self.context.symbol_pools
        self._stream_storages: Dict[str, StreamStorage] = {}
        self._archive_runners: Dict[str, DailyRunner] = {}

        def _merge_attrs(registry_cls: Any, table: str, override: Optional[Dict[str, Any]]) -> Dict[str, Any]:
            merged = registry_cls.get_scope_attrs(table)
            if override:
                merged.update(override)
            return merged

        scheduled_attrs: Dict[str, Dict[str, Any]] = {}
        for registry_cls, items in (
            (EventSourceRegistry, config.events),
            (FieldSourceRegistry, config.fields),
            (TimeseriesSourceRegistry, config.timeseries),
        ):
            for cfg in items:
                merged = _merge_attrs(registry_cls, cfg.table, cfg.attrs)
                if merged:
                    scheduled_attrs[cfg.table] = merged
        self._scheduled_storage: Optional[ScheduledStorage] = (
            ScheduledStorage(resolved_storage_dir, table_attrs=scheduled_attrs or None)
            if resolved_storage_enabled
            else None
        )
        self.runners: Dict[str, StreamRunner] = {}
        self.scheduled_runners: Dict[str, ScheduledTableRunner] = {}
        self.scheduler = Scheduler()
        self._started_at: Optional[float] = None

        selected_streams = [
            s for s in config.streams
            if stream_filter is None or s.table == stream_filter or s.name == stream_filter
        ]
        selected_events = [
            e for e in config.events
            if stream_filter is None or e.table == stream_filter or e.name == stream_filter
        ]
        selected_fields = [
            f for f in config.fields
            if stream_filter is None or f.table == stream_filter or f.name == stream_filter
        ]
        selected_timeseries = [
            t for t in config.timeseries
            if stream_filter is None or t.table == stream_filter or t.name == stream_filter
        ]
        if stream_filter is not None and not (
            selected_streams or selected_events or selected_fields or selected_timeseries
        ):
            raise ValueError(f"未在配置中找到匹配的流或每日表: {stream_filter}")

        for stream in selected_streams:
            cal_service = self._get_or_create_calendar(stream.calendar)
            symbol_pool = self._get_or_create_symbol_pool(stream.symbols) if stream.symbols else None
            stream_storage: Optional[StreamStorage] = None
            if resolved_storage_enabled:
                cal_cfg = self.config.get_calendar(stream.calendar)
                if cal_cfg is None:
                    raise ValueError(f"流 '{stream.table}' 引用的交易日历 '{stream.calendar}' 未在配置中定义")
                tz_name = cal_cfg.timezone
                stream_attrs = _merge_attrs(LivingProviderRegistry, stream.table, stream.attrs)
                stream_storage = StreamStorage(
                    stream.table,
                    resolved_storage_dir,
                    timezone=tz_name,
                    attrs=stream_attrs or None,
                )
                self._stream_storages[stream.table] = stream_storage

            runner = StreamRunner(
                stream=stream,
                calendar=cal_service,
                cache=self.cache,
                symbol_pool=symbol_pool,
                provider_factory=self._provider_factory,
                max_idle_sleep_seconds=self._max_idle_sleep_seconds,
                initial_symbols=self._symbols_override.get(stream.table),
                on_snapshot=self.context.emit_snapshot,
                on_status=self.context.emit_status,
                storage=stream_storage,
                limiters=self.context.limiters,
            )
            self.runners[stream.table] = runner
            self.scheduler.add_job(runner)

            if stream_storage is not None:
                archive_job = self._create_archive_job(stream, cal_service, stream_storage, tz_name)
                self._archive_runners[stream.table] = archive_job
                self.scheduler.add_job(archive_job)

        for kind, items, src_factory in (
            ("events", selected_events, self._event_source_factory),
            ("fields", selected_fields, self._field_source_factory),
            ("timeseries", selected_timeseries, self._timeseries_source_factory),
        ):
            for cfg in items:
                cal_service = self._get_or_create_calendar(cfg.calendar)
                cal_cfg = self.config.get_calendar(cfg.calendar)
                if cal_cfg is None:
                    raise ValueError(f"表 '{cfg.table}' 引用的交易日历 '{cfg.calendar}' 未在配置中定义")
                tz_name = cal_cfg.timezone
                symbol_pool = self._get_or_create_symbol_pool(cfg.symbols) if cfg.symbols else None
                scheduled_runner = ScheduledTableRunner(
                    config=cfg,
                    kind=kind,
                    calendar=cal_service,
                    cache=self.cache,
                    source_factory=src_factory,
                    context=self.context,
                    on_snapshot=self.context.emit_snapshot,
                    on_status=self._dispatch_scheduled_status,
                    storage=self._scheduled_storage,
                    symbol_pool=symbol_pool,
                    tz_name=tz_name,
                )
                self.scheduled_runners[cfg.table] = scheduled_runner
                self.scheduler.add_job(
                    DailyRunner(
                        name=f"{kind}-{cfg.table}",
                        calendar=cal_service,
                        update_at=cfg.update_at,
                        retry_interval_seconds=cfg.retry_interval_seconds,
                        fn=scheduled_runner.poll_once,
                        get_updated_at=lambda r=scheduled_runner: r.updated_at,
                        needs_refresh_fn=lambda _dt, r=scheduled_runner: r.has_pending_save,
                        trading_days_only=True,
                        require_cutoff_when_empty=scheduled_runner.invalidate_on_new_day,
                        on_new_day=scheduled_runner.invalidate_if_new_day,
                        startup_fn=scheduled_runner.seed_prev_day if kind == "events" else None,
                        max_sleep_seconds=self._max_idle_sleep_seconds,
                        tz_name=tz_name,
                    )
                )

        # 系统基础任务：日历与标的池统一注册到 Scheduler，消除流内并发竞态
        for cal_name, cal_service in self._calendars.items():
            cal_cfg = self.config.get_calendar(cal_name)
            if cal_cfg is None or cal_cfg.update_at is None:
                continue
            self.scheduler.add_job(
                DailyRunner(
                    name=f"calendar-{cal_name}",
                    calendar=cal_service,
                    update_at=cal_cfg.update_at,
                    retry_interval_seconds=cal_cfg.retry_interval_seconds,
                    fn=lambda svc=cal_service: svc.ensure_ready(save=True, respect_cooldown=False),
                    get_updated_at=lambda svc=cal_service: getattr(svc, "_updated_at", None),
                    needs_refresh_fn=lambda dt, svc=cal_service: svc.needs_refresh(now=dt),
                    trading_days_only=False,
                    require_cutoff_when_empty=False,
                    max_sleep_seconds=self._max_idle_sleep_seconds,
                    tz_name=cal_cfg.timezone,
                )
            )

        for pool_name, pool_service in self._symbol_pools.items():
            sym_cfg = self.config.get_symbols(pool_name)
            if sym_cfg is None or sym_cfg.update_at is None:
                continue
            pool_cal = self._get_or_create_calendar(sym_cfg.calendar)
            cal_cfg = self.config.get_calendar(sym_cfg.calendar)
            tz_name = sym_cfg.timezone or (cal_cfg.timezone if cal_cfg is not None else None)
            self.scheduler.add_job(
                DailyRunner(
                    name=f"symbols-{pool_name}",
                    calendar=pool_cal,
                    update_at=sym_cfg.update_at,
                    retry_interval_seconds=sym_cfg.retry_interval_seconds,
                    fn=lambda svc=pool_service: svc.ensure_ready(save=True, respect_cooldown=False),
                    get_updated_at=lambda svc=pool_service: getattr(svc, "_updated_at", None),
                    trading_days_only=True,
                    require_cutoff_when_empty=False,
                    max_sleep_seconds=self._max_idle_sleep_seconds,
                    tz_name=tz_name,
                )
            )

    def _create_archive_job(
        self,
        stream: StreamConfig,
        cal_service: TradeCalendarService,
        stream_storage: StreamStorage,
        tz_name: str,
    ) -> DailyRunner:
        async def _run_archive() -> bool:
            await stream_storage.archive(target_date=None)
            return True

        return DailyRunner(
            name=f"archive-{stream.table}",
            calendar=cal_service,
            update_at=stream.flush.archive,
            retry_interval_seconds=60.0,
            fn=_run_archive,
            trading_days_only=True,
            require_cutoff_when_empty=True,
            max_sleep_seconds=self._max_idle_sleep_seconds,
            tz_name=tz_name,
        )

    @staticmethod
    def _default_calendar_factory(cal_cfg: CalendarConfig, market: str) -> TradeCalendarService:
        return TradeCalendarService(config=cal_cfg, market=market)

    @staticmethod
    def _default_symbol_pool_factory(sym_cfg: SymbolsConfig, pool_name: str) -> SymbolPoolService:
        return SymbolPoolService(config=sym_cfg, pool_name=pool_name)

    def _get_or_create_calendar(self, name: str) -> TradeCalendarService:
        if name not in self._calendars:
            cal_cfg = self.config.get_calendar(name)
            if cal_cfg is None:
                raise ValueError(f"未在 calendars 配置中找到日历定义: {name}")
            self._calendars[name] = self._calendar_factory(cal_cfg, name)
        return self._calendars[name]

    def _get_or_create_symbol_pool(self, name: str) -> SymbolPoolService:
        if name not in self._symbol_pools:
            sym_cfg = self.config.get_symbols(name)
            if sym_cfg is None:
                raise ValueError(f"未在 symbols 配置中找到标的池定义: {name}")
            if self._symbol_pool_factory is self._default_symbol_pool_factory:
                self._symbol_pools[name] = SymbolPoolService(
                    config=sym_cfg,
                    pool_name=name,
                    limiters=self.context.limiters,
                )
            else:
                self._symbol_pools[name] = self._symbol_pool_factory(sym_cfg, name)
        return self._symbol_pools[name]

    def add_snapshot_listener(self, listener: SnapshotListener) -> None:
        """注册快照更新异步回调（由 WS 广播管理器订阅）。"""
        self.context.add_snapshot_listener(listener)

    def add_status_listener(self, listener: StatusListener) -> None:
        """注册驱动状态变更异步回调（由 WS 广播管理器订阅）。"""
        self.context.add_status_listener(listener)

    async def _dispatch_scheduled_status(
        self,
        table: str,
        connected: bool,
        active_provider: Optional[str],
        reason: str,
    ) -> None:
        await self.context.emit_status(
            StatusEvent(
                table=table,
                connected=connected,
                active_provider=active_provider,
                reason=reason,
            )
        )

    async def prepare(self) -> None:
        """加载所有关联交易日历、标的池及定时表本地缓存；必要时触发启动同步与异常自愈。"""
        for name, cal_service in self._calendars.items():
            if await cal_service.ensure_ready(save=True):
                logger.info(f"[Living] 交易日历 {name} 已完成顺位同步")

        for name, pool_service in self._symbol_pools.items():
            if await pool_service.ensure_ready(save=True):
                logger.info(f"[Living] 标的池 {name} 已完成顺位同步")

        if self.context.storage_enabled:
            for stream_storage in self._stream_storages.values():
                await stream_storage.heal_pending()
            if self._scheduled_storage is not None:
                for table, scheduled_runner in self.scheduled_runners.items():
                    await self._scheduled_storage.heal_pending(
                        table,
                        kind=scheduled_runner.kind,
                        tz_name=scheduled_runner.timezone,
                    )

        for runner in self.scheduled_runners.values():
            runner.restore()

    async def start(self) -> None:
        """启动所有激活数据流、定时表及系统基础任务的异步调度。"""
        if self.scheduler.is_running:
            return
        await self.prepare()
        stop_event = self.context.reset_stop_event()
        self._started_at = time.monotonic()

        try:
            for runner in self.runners.values():
                await runner.open()
            for scheduled_runner in self.scheduled_runners.values():
                scheduled_runner.open()
        except Exception:
            await self._close_runners()
            raise

        self.scheduler.start(stop_event)
        logger.info(
            f"[Living] 运行时已启动 {len(self.runners)} 条实时流、"
            f"{len(self.scheduled_runners)} 个定时表"
        )

    async def _close_runners(self) -> None:
        for runner in self.runners.values():
            await runner.close()
        for scheduled_runner in self.scheduled_runners.values():
            await scheduled_runner.close()

    async def stop(self) -> None:
        """发送停机信号并先等待调度任务自然收尾，超时后再强制取消。"""
        self.context.request_stop()
        await self.scheduler.stop(timeout=5.0)
        await self._close_runners()
        logger.info("[Living] 运行时已优雅停止")

    @property
    def uptime_seconds(self) -> float:
        if self._started_at is None:
            return 0.0
        return round(max(0.0, time.monotonic() - self._started_at), 2)

    def get_health(self, *, ws_clients: int = 0) -> Dict[str, Any]:
        """构造符合 CarrotQuant Realtime Protocol v1 的 ``health`` 响应载荷。"""
        streams_status: Dict[str, Any] = {}
        events_status: Dict[str, Any] = {}
        fields_status: Dict[str, Any] = {}
        timeseries_status: Dict[str, Any] = {}
        calendars_status: Dict[str, Any] = {}
        symbols_status: Dict[str, Any] = {}
        overall_status = "ok"

        for table, runner in self.runners.items():
            st = runner.get_status()
            archive_runner = self._archive_runners.get(table)
            if archive_runner is not None and archive_runner.last_error:
                st["archive_error"] = archive_runner.last_error
                overall_status = "degraded"
            streams_status[table] = st
            if not st["connected"] and st["last_error"]:
                overall_status = "degraded"

        for table, scheduled_runner in self.scheduled_runners.items():
            st = scheduled_runner.get_status()
            if scheduled_runner.kind == "events":
                events_status[table] = st
            elif scheduled_runner.kind == "fields":
                fields_status[table] = st
            else:
                timeseries_status[table] = st
            if st["last_error"]:
                overall_status = "degraded"

        for cal_name, cal_svc in self._calendars.items():
            st = cal_svc.get_status()
            calendars_status[cal_name] = st
            if not st.get("valid", True) and st.get("last_error"):
                overall_status = "degraded"

        for pool_name, pool_svc in self._symbol_pools.items():
            st = pool_svc.get_status()
            symbols_status[pool_name] = st
            if not st.get("valid", True) and (st.get("stale") or st.get("last_error")):
                overall_status = "degraded"

        return {
            "status": overall_status,
            "service": "carrotquant-living",
            "version": __version__,
            "ws_clients": ws_clients,
            "uptime_s": self.uptime_seconds,
            "streams": streams_status,
            "events": events_status,
            "fields": fields_status,
            "timeseries": timeseries_status,
            "calendars": calendars_status,
            "symbols": symbols_status,
        }
