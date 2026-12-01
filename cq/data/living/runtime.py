"""
cq/data/living/runtime.py

Living 异步流式调度运行时：
- 基于 TradeCalendarService 进行交易时段门控（盘中采集、非盘中零请求休眠）
- 自动发现支持全市场代码的源为纯点查源补齐标的池
- 基于 FallbackConfig 执行主备源熔断降级、周期探针恢复与 StatusEvent 状态广播
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

from loguru import logger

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
from cq.data.living.events import EventSourceRegistry
from cq.data.living.fields import FieldSourceRegistry
from cq.data.living.scheduled import ScheduledTableRunner, TableSourceFactory
from cq.data.living.timeseries import TimeseriesSourceRegistry
from cq.data.living.limiter import RateLimiterRegistry
from cq.data.living.provider.base import BaseQuoteProvider
from cq.data.living.provider.registry import LivingProviderRegistry
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.symbols import SymbolPoolService

ProviderFactory = Callable[[ProviderConfig, str], BaseQuoteProvider]
CalendarFactory = Callable[[CalendarConfig, str], TradeCalendarService]
SymbolPoolFactory = Callable[[SymbolsConfig, str], SymbolPoolService]
SnapshotListener = Callable[[str, int], Awaitable[None]]
StatusListener = Callable[["StatusEvent"], Awaitable[None]]


@dataclass(slots=True)
class StatusEvent:
    """主备源故障切换、恢复或全量断连时发出的运行状态事件。"""

    table: str
    connected: bool
    active_provider: Optional[str]
    reason: str
    ts: int = field(default_factory=now_ms)
    source: str = "cqdata"

    def to_ws_dict(self) -> Dict[str, Any]:
        """转换为 CarrotQuant Realtime Protocol v1 下行 ``status`` 帧。"""
        return {
            "type": "status",
            "source": self.source,
            "table": self.table,
            "connected": self.connected,
            "active_provider": self.active_provider,
            "reason": self.reason,
            "ts": self.ts,
        }


@dataclass
class _ProviderSlot:
    """单个数据流内按优先级排列的驱动槽位状态。"""

    config: ProviderConfig
    provider: BaseQuoteProvider
    consecutive_failures: int = 0
    tripped_at: Optional[float] = None
    last_probe_at: float = 0.0
    last_error: Optional[str] = None

    @property
    def name(self) -> str:
        return self.config.name

    @property
    def is_tripped(self) -> bool:
        return self.tripped_at is not None


class StreamRunner:
    """
    单条实时行情流调度器。
    管理驱动链优先级顺位、标的池发现、周期采样与故障熔断/探活恢复。
    """

    def __init__(
        self,
        stream: StreamConfig,
        calendar: TradeCalendarService,
        cache: SnapshotCache,
        *,
        symbol_pool: Optional[SymbolPoolService] = None,
        provider_factory: Optional[ProviderFactory] = None,
        idle_sleep_seconds: float = 5.0,
        initial_symbols: Optional[Sequence[str]] = None,
        on_snapshot: Optional[SnapshotListener] = None,
        on_status: Optional[StatusListener] = None,
        storage: Optional[StreamStorage] = None,
    ) -> None:
        self.stream = stream
        self.table = stream.table
        self.calendar = calendar
        self.cache = cache
        self._symbol_pool = symbol_pool
        self._provider_factory = provider_factory or self._default_provider_factory
        self._idle_sleep_seconds = max(0.05, idle_sleep_seconds)
        self._symbols: List[str] = list(dict.fromkeys(initial_symbols)) if initial_symbols else []
        self._on_snapshot = on_snapshot
        self._on_status = on_status
        self._storage = storage

        self._slots: List[_ProviderSlot] = []
        self._active_idx: int = 0
        self._connected: bool = False
        self._opened: bool = False
        self._last_error: Optional[str] = None
        self._last_in_session: Optional[bool] = None
        self._last_flush_mono: float = time.monotonic()
        self._archived_date: Optional[str] = None
        cal_cfg = getattr(calendar, "config", None)
        self._tz = ZoneInfo(getattr(cal_cfg, "timezone", "Asia/Shanghai"))

        self.cache.register_table(self.table)

    @staticmethod
    def _default_provider_factory(cfg: ProviderConfig, table: str) -> BaseQuoteProvider:
        return LivingProviderRegistry.create(cfg, table=table)

    @property
    def active_slot(self) -> Optional[_ProviderSlot]:
        if not self._slots or self._active_idx < 0 or self._active_idx >= len(self._slots):
            return None
        return self._slots[self._active_idx]

    @property
    def active_provider_name(self) -> Optional[str]:
        slot = self.active_slot
        return slot.name if (self._connected and slot is not None) else None

    @property
    def is_connected(self) -> bool:
        return self._connected

    def is_in_session(self) -> bool:
        """当前流是否处于可采集交易时段窗口。"""
        return self.calendar.is_in_session()

    async def open(self) -> None:
        """初始化并打开所有配置的驱动连接；全部不可用时显式抛错。"""
        if self._opened:
            return

        slots: List[_ProviderSlot] = []
        open_errors: List[str] = []
        now = time.monotonic()

        for pcfg in self.stream.providers:
            try:
                provider = self._provider_factory(pcfg, self.table)
                await provider.open()
                slots.append(_ProviderSlot(config=pcfg, provider=provider))
            except Exception as exc:
                err_msg = f"{pcfg.name}: {exc}"
                open_errors.append(err_msg)
                logger.warning(f"[Living:{self.table}] 驱动初始化失败 ({err_msg})")

        if not slots:
            joined = "; ".join(open_errors) or "未配置可用驱动"
            raise RuntimeError(f"流 {self.table} 所有驱动均初始化失败: {joined}")

        self._slots = slots
        self._active_idx = 0
        self._slots[0].last_probe_at = now
        self._connected = True
        self._opened = True

    async def close(self) -> None:
        """优雅关闭所有驱动会话，并强制刷出内存残留微批缓冲。"""
        if self._storage is not None:
            try:
                await self._storage.flush_chunk()
            except Exception as exc:
                logger.error(f"[Living:{self.table}] 退出刷盘失败: {exc}")

        for slot in self._slots:
            try:
                await slot.provider.close()
            except Exception as exc:
                logger.warning(f"[Living:{self.table}] 关闭驱动 {slot.name} 异常: {exc}")
        self._connected = False
        self._opened = False

    async def _emit_status(self, *, connected: bool, active_provider: Optional[str], reason: str) -> None:
        if self._on_status is None:
            return
        event = StatusEvent(
            table=self.table,
            connected=connected,
            active_provider=active_provider,
            reason=reason,
        )
        await self._on_status(event)

    async def _resolve_symbols(self) -> List[str]:
        """从显式覆盖列表或独立 SymbolPoolService 获取标的池，必要时执行每日刷新。"""
        if self._symbols:
            return self._symbols
        if self._symbol_pool is not None:
            await self._symbol_pool.ensure_ready(save=True)
            return self._symbol_pool.symbols
        raise RuntimeError(f"流 {self.table} 未配置标的池 (symbols)，无法为按标的查询的驱动提供代码列表")

    async def _probe_slot(self, idx: int, now: float) -> bool:
        slot = self._slots[idx]
        slot.last_probe_at = now
        try:
            res = await slot.provider.probe()
        except Exception as exc:
            slot.last_error = str(exc)
            return False

        if res.ok:
            slot.consecutive_failures = 0
            slot.tripped_at = None
            slot.last_error = None
            return True

        slot.last_error = res.error or "probe returned ok=False"
        return False

    async def _try_recover_higher_priority(self, now: float) -> None:
        """
        当处于降级备源或全断连状态时，按 health_check 间隔探测高优先级熔断源；
        一旦最高顺位健康恢复，立即切回并触发 status 事件。
        """
        health_check_s = self.stream.fallback.health_check_seconds
        upper_bound = len(self._slots) if not self._connected else self._active_idx

        for idx in range(upper_bound):
            slot = self._slots[idx]
            if (now - slot.last_probe_at) < health_check_s:
                continue
            if await self._probe_slot(idx, now):
                prev_name = self.active_slot.name if (self._connected and self.active_slot) else None
                self._active_idx = idx
                self._connected = True
                self._last_error = None
                reason = (
                    f"recovered primary provider {slot.name}"
                    if prev_name is None
                    else f"failback from {prev_name} to {slot.name}"
                )
                logger.info(f"[Living:{self.table}] {reason}")
                await self._emit_status(
                    connected=True,
                    active_provider=slot.name,
                    reason=reason,
                )
                return

    async def _handle_slot_failure(self, slot: _ProviderSlot, error_msg: str, now: float) -> bool:
        """
        累计失败次数并在达到 ``max_failures`` 时熔断切换至下一可用备源。
        返回值表示是否成功切换到了另一个备用源（可用于同轮补采）。
        """
        slot.consecutive_failures += 1
        slot.last_error = error_msg
        self._last_error = error_msg
        max_failures = self.stream.fallback.max_failures

        logger.warning(
            f"[Living:{self.table}] 源 {slot.name} 采集失败 "
            f"({slot.consecutive_failures}/{max_failures}): {error_msg}"
        )

        if slot.consecutive_failures < max_failures:
            return False

        slot.tripped_at = now
        slot.last_probe_at = now

        # 按配置顺位寻找下一个尚未熔断的驱动
        for candidate_idx in range(len(self._slots)):
            if candidate_idx == self._active_idx:
                continue
            candidate = self._slots[candidate_idx]
            if not candidate.is_tripped:
                self._active_idx = candidate_idx
                self._connected = True
                reason = f"failover from {slot.name}: {error_msg}"
                logger.warning(f"[Living:{self.table}] {reason} -> active={candidate.name}")
                await self._emit_status(
                    connected=True,
                    active_provider=candidate.name,
                    reason=reason,
                )
                return True

        # 所有源均已被熔断
        self._connected = False
        reason = f"all providers tripped; last failure on {slot.name}: {error_msg}"
        logger.error(f"[Living:{self.table}] {reason}")
        await self._emit_status(
            connected=False,
            active_provider=None,
            reason=reason,
        )
        return False

    async def poll_once(self) -> int:
        """
        执行单次采样周期：包含高优先级探活恢复、必要时的标的发现、行情拉取与缓冲区更新。
        返回本轮写入缓冲区的记录条数。
        """
        if not self._opened:
            await self.open()

        now = time.monotonic()
        await self._try_recover_higher_priority(now)
        if not self._connected:
            return 0

        # 允许在同一次轮询中完成单步降级补采，避免切换瞬间留空一帧
        max_attempts = len(self._slots)
        for _ in range(max_attempts):
            slot = self.active_slot
            if slot is None or not self._connected:
                return 0

            try:
                symbols_arg: Optional[List[str]] = None
                if slot.provider.requires_symbols or not slot.provider.supports_full_market:
                    symbols_arg = await self._resolve_symbols()

                frames = await slot.provider.fetch_quotes(symbols_arg)
                slot.consecutive_failures = 0
                slot.last_error = None
                self._last_error = None
                self._connected = True

                update_ts = now_ms()
                count = self.cache.update(self.table, frames, source=slot.name, ts=update_ts)
                if self._storage is not None and frames:
                    self._storage.append(frames)
                if count > 0 and self._on_snapshot is not None:
                    await self._on_snapshot(self.table, update_ts)
                return count
            except Exception as exc:
                switched = await self._handle_slot_failure(slot, str(exc), time.monotonic())
                if not switched:
                    return 0

        return 0

    async def maybe_persist(self, *, now: Optional[datetime] = None) -> None:
        """执行周期性微批刷盘与盘后定时原子归档检查。"""
        if self._storage is None:
            return

        now_mono = time.monotonic()
        chunk_s = max(1.0, parse_duration(self.stream.flush.chunk))
        if self._storage.pending_count() > 0 and (now_mono - self._last_flush_mono) >= chunk_s:
            try:
                await self._storage.flush_chunk()
                self._last_flush_mono = now_mono
            except Exception as exc:
                logger.error(f"[Living:{self.table}] 微批刷盘失败: {exc}")

        now_local = now or datetime.now(self._tz)
        if now_local.tzinfo is None:
            now_local = now_local.replace(tzinfo=self._tz)
        else:
            now_local = now_local.astimezone(self._tz)

        today_str = now_local.strftime("%Y-%m-%d")
        archive_hhmm = self.stream.flush.archive
        archive_cutoff = f"{archive_hhmm}:00" if len(archive_hhmm) == 5 else archive_hhmm
        if (
            self._archived_date != today_str
            and self.calendar.is_trading_day(now_local)
            and now_local.strftime("%H:%M:%S") >= archive_cutoff
        ):
            # 盘后统一归档当日及停牌股遗留的历史日 .staging 分片
            if self._storage.pending_count() > 0 or self._storage.has_staged_data():
                try:
                    if await self._storage.archive(target_date=None):
                        self._archived_date = today_str
                        self._last_flush_mono = now_mono
                except Exception as exc:
                    logger.error(f"[Living:{self.table}] 盘后归档失败: {exc}")
            else:
                self._archived_date = today_str

    async def run(self, stop_event: asyncio.Event) -> None:
        """
        持续运行调度主循环直至收到 ``stop_event``。
        非交易时段保持静默休眠，不发高频公网行情请求。
        """
        await self.open()
        interval_s = self.stream.interval_seconds
        self._last_flush_mono = time.monotonic()

        await self.calendar.ensure_ready(save=True)
        if self._symbol_pool is not None:
            await self._symbol_pool.ensure_ready(save=True)

        while not stop_event.is_set():
            await self.calendar.ensure_ready(save=True)
            in_session = self.is_in_session()
            if in_session != self._last_in_session:
                prev_session = self._last_in_session
                self._last_in_session = in_session
                state_desc = "进入交易时段，开始采集" if in_session else "非交易时段，进入休眠"
                logger.info(f"[Living:{self.table}] {state_desc}")
                # 退出交易时段（午休或收盘）时立即将内存残余帧刷盘至 .staging
                if prev_session is True and not in_session and self._storage is not None:
                    try:
                        if await self._storage.flush_chunk() > 0:
                            self._last_flush_mono = time.monotonic()
                    except Exception as exc:
                        logger.error(f"[Living:{self.table}] 休市刷盘失败: {exc}")

            await self.maybe_persist()

            if not in_session:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self._idle_sleep_seconds)
                except asyncio.TimeoutError:
                    continue
                break

            tick_start = time.monotonic()
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # 防止单次意外异常导致后台流任务静默死亡
                self._last_error = str(exc)
                logger.exception(f"[Living:{self.table}] 轮询发生未预期异常: {exc}")

            await self.maybe_persist()

            elapsed = time.monotonic() - tick_start
            wait_s = max(0.0, interval_s - elapsed)
            if wait_s > 0:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
                except asyncio.TimeoutError:
                    continue
                break

    def get_status(self) -> Dict[str, Any]:
        """返回用于 ``health`` 操作的当前流健康与统计摘要。"""
        row_count, source, last_ts = self.cache.get_table_meta(self.table)
        slot = self.active_slot
        return {
            "connected": self._connected,
            "active_provider": self.active_provider_name or source,
            "symbols": row_count if row_count > 0 else len(self._symbols),
            "in_session": self.is_in_session(),
            "last_update_ts": last_ts,
            "consecutive_failures": slot.consecutive_failures if slot else 0,
            "last_error": self._last_error,
        }


class LivingRuntime:
    """
    Living 服务总调度协调器。
    统一装配日历服务、快照缓冲与各流调度器生命周期，并对外广播快照与状态事件。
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
        idle_sleep_seconds: float = 5.0,
        stream_filter: Optional[str] = None,
        symbols_override: Optional[Dict[str, Sequence[str]]] = None,
        storage_dir: Optional[str] = None,
        storage_enabled: Optional[bool] = None,
    ) -> None:
        self.config = config
        for limiter_name, limiter_cfg in config.limiters.items():
            RateLimiterRegistry.configure(
                limiter_name,
                concurrency=limiter_cfg.concurrency,
                min_interval=limiter_cfg.min_interval,
                jitter_range=limiter_cfg.jitter,
                rpm=limiter_cfg.rpm,
            )
        self.cache = cache or SnapshotCache()
        self._provider_factory = provider_factory
        self._calendar_factory = calendar_factory or self._default_calendar_factory
        self._symbol_pool_factory = symbol_pool_factory or self._default_symbol_pool_factory
        self._event_source_factory = event_source_factory or EventSourceRegistry.create
        self._field_source_factory = field_source_factory or FieldSourceRegistry.create
        self._timeseries_source_factory = timeseries_source_factory or TimeseriesSourceRegistry.create
        self._idle_sleep_seconds = idle_sleep_seconds
        self._symbols_override = symbols_override or {}
        self._storage_enabled = config.storage.enabled if storage_enabled is None else storage_enabled
        self._storage_dir = storage_dir or config.storage.dir or settings.data_dir

        self._snapshot_listeners: List[SnapshotListener] = []
        self._status_listeners: List[StatusListener] = []

        self._calendars: Dict[str, TradeCalendarService] = {}
        self._symbol_pools: Dict[str, SymbolPoolService] = {}
        self._stream_storages: Dict[str, StreamStorage] = {}
        scheduled_attrs = {
            cfg.table: dict(cfg.attrs)
            for cfg in (*config.events, *config.fields, *config.timeseries)
            if cfg.attrs
        }
        self._scheduled_storage: Optional[ScheduledStorage] = (
            ScheduledStorage(self._storage_dir, table_attrs=scheduled_attrs or None)
            if self._storage_enabled
            else None
        )
        self.runners: Dict[str, StreamRunner] = {}
        self.scheduled_runners: Dict[str, ScheduledTableRunner] = {}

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
            if self._storage_enabled:
                cal_cfg = self.config.get_calendar(stream.calendar)
                tz_name = cal_cfg.timezone if cal_cfg is not None else "Asia/Shanghai"
                stream_storage = StreamStorage(
                    stream.table,
                    self._storage_dir,
                    timezone=tz_name,
                    attrs=dict(stream.attrs) if stream.attrs else None,
                )
                self._stream_storages[stream.table] = stream_storage
            runner = StreamRunner(
                stream=stream,
                calendar=cal_service,
                cache=self.cache,
                symbol_pool=symbol_pool,
                provider_factory=self._provider_factory,
                idle_sleep_seconds=self._idle_sleep_seconds,
                initial_symbols=self._symbols_override.get(stream.table),
                on_snapshot=self._dispatch_snapshot,
                on_status=self._dispatch_status,
                storage=stream_storage,
            )
            self.runners[stream.table] = runner

        for kind, items, src_factory in (
            ("events", selected_events, self._event_source_factory),
            ("fields", selected_fields, self._field_source_factory),
            ("timeseries", selected_timeseries, self._timeseries_source_factory),
        ):
            for cfg in items:
                cal_service = self._get_or_create_calendar(cfg.calendar)
                symbol_pool = self._get_or_create_symbol_pool(cfg.symbols) if cfg.symbols else None
                scheduled_runner = ScheduledTableRunner(
                    config=cfg,
                    kind=kind,
                    calendar=cal_service,
                    cache=self.cache,
                    source_factory=src_factory,
                    on_snapshot=self._dispatch_snapshot,
                    on_status=self._dispatch_scheduled_status,
                    storage=self._scheduled_storage,
                    symbol_pool=symbol_pool,
                    idle_sleep_seconds=max(self._idle_sleep_seconds, 1.0),
                )
                self.scheduled_runners[cfg.table] = scheduled_runner

        self._stop_event: Optional[asyncio.Event] = None
        self._tasks: List[asyncio.Task[None]] = []
        self._started_at: Optional[float] = None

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
            self._symbol_pools[name] = self._symbol_pool_factory(sym_cfg, name)
        return self._symbol_pools[name]

    def add_snapshot_listener(self, listener: SnapshotListener) -> None:
        """注册快照更新异步回调（由 WS 广播管理器订阅）。"""
        self._snapshot_listeners.append(listener)

    def add_status_listener(self, listener: StatusListener) -> None:
        """注册驱动状态变更异步回调（由 WS 广播管理器订阅）。"""
        self._status_listeners.append(listener)

    async def _dispatch_snapshot(self, table: str, ts: int) -> None:
        for listener in list(self._snapshot_listeners):
            await listener(table, ts)

    async def _dispatch_status(self, event: StatusEvent) -> None:
        for listener in list(self._status_listeners):
            await listener(event)

    async def _dispatch_scheduled_status(
        self,
        table: str,
        connected: bool,
        active_provider: Optional[str],
        reason: str,
    ) -> None:
        await self._dispatch_status(
            StatusEvent(
                table=table,
                connected=connected,
                active_provider=active_provider,
                reason=reason,
            )
        )

    async def prepare(self) -> None:
        """加载所有关联交易日历、标的池及定时表本地缓存；缓存缺失或到达 update_at 时触发每日全量刷新。"""
        for name, cal_service in self._calendars.items():
            if await cal_service.ensure_ready(save=True):
                logger.info(f"[Living] 交易日历 {name} 已完成顺位同步")

        for name, pool_service in self._symbol_pools.items():
            if await pool_service.ensure_ready(save=True):
                logger.info(f"[Living] 标的池 {name} 已完成顺位同步")

        for runner in self.scheduled_runners.values():
            runner.restore()

        if self._storage_enabled:
            for stream_storage in self._stream_storages.values():
                await stream_storage.heal_pending()
            if self._scheduled_storage is not None:
                for table, scheduled_runner in self.scheduled_runners.items():
                    await self._scheduled_storage.heal_pending(
                        table,
                        kind=scheduled_runner.kind,
                        tz_name=scheduled_runner.timezone,
                    )

    async def start(self) -> None:
        """启动所有激活数据流及定时表的异步调度任务。"""
        if self._tasks:
            return
        await self.prepare()
        self._stop_event = asyncio.Event()
        self._started_at = time.monotonic()

        # 先行打开驱动，便于在进入循环或非交易时段前尽早暴露配置/初始化错误
        for runner in self.runners.values():
            await runner.open()
        for scheduled_runner in self.scheduled_runners.values():
            scheduled_runner.open()

        for table, runner in self.runners.items():
            task = asyncio.create_task(
                runner.run(self._stop_event),
                name=f"living-stream-{table}",
            )
            self._tasks.append(task)

        for table, scheduled_runner in self.scheduled_runners.items():
            task = asyncio.create_task(
                scheduled_runner.run(self._stop_event),
                name=f"living-{scheduled_runner.kind}-{table}",
            )
            self._tasks.append(task)

        logger.info(
            f"[Living] 运行时已启动 {len(self.runners)} 条实时流、"
            f"{len(self.scheduled_runners)} 个定时表"
        )

    async def stop(self) -> None:
        """发送停机信号并先等待调度任务自然收尾，超时后再强制取消。"""
        if self._stop_event is not None:
            self._stop_event.set()

        if self._tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._tasks, return_exceptions=True),
                    timeout=5.0,
                )
            except asyncio.TimeoutError:
                for task in self._tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

        for runner in self.runners.values():
            await runner.close()
        for scheduled_runner in self.scheduled_runners.values():
            await scheduled_runner.close()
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
        calendars_status: Dict[str, Any] = {}
        symbols_status: Dict[str, Any] = {}
        overall_status = "ok"

        for table, runner in self.runners.items():
            st = runner.get_status()
            streams_status[table] = st
            if not st["connected"] and st["last_error"]:
                overall_status = "degraded"

        for table, scheduled_runner in self.scheduled_runners.items():
            st = scheduled_runner.get_status()
            if scheduled_runner.kind == "events":
                events_status[table] = st
            else:
                fields_status[table] = st
            if st["last_error"]:
                overall_status = "degraded"

        for cal_name, cal_svc in self._calendars.items():
            if hasattr(cal_svc, "get_status"):
                st = cal_svc.get_status()
            else:
                st = {
                    "is_trading_day": cal_svc.is_trading_day(),
                    "in_session": cal_svc.is_in_session(),
                    "valid": True,
                    "last_error": None,
                }
            calendars_status[cal_name] = st
            if not st.get("valid", True) and st.get("last_error"):
                overall_status = "degraded"

        for pool_name, pool_svc in self._symbol_pools.items():
            if hasattr(pool_svc, "get_status"):
                st = pool_svc.get_status()
            else:
                st = {
                    "count": len(pool_svc.symbols),
                    "valid": True,
                    "stale": False,
                    "last_error": None,
                }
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
            "calendars": calendars_status,
            "symbols": symbols_status,
        }
