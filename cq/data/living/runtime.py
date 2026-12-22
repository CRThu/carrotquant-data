"""
cq/data/living/runtime.py

Living 总运行时编排容器 (LivingRuntime)：
极简装配并托管所有实时流 (StreamRunner)、定时表 (ScheduledTableRunner)、日历、标的池与归档任务，
统一交由 Scheduler 调度，并聚合全局健康状态。
"""

from __future__ import annotations

import time
from typing import Any, Callable, Dict, Optional, Sequence, Union

from cq.data import __version__
from cq.data.config import settings
from cq.data.config.app import AppConfig
from cq.data.config.living import (
    CalendarConfig,
    LivingConfig,
    StreamConfig,
    SymbolsConfig,
)
from cq.data.config.models import ProxyConfig
from cq.data.living.cache import SnapshotCache
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.context import (
    LivingContext,
    SnapshotListener,
    StatusEvent,
    StatusListener,
)
from cq.data.living.events import EventSourceRegistry
from cq.data.living.fields import FieldSourceRegistry
from cq.data.living.provider.registry import LivingProviderRegistry
from cq.data.living.scheduled_runner import ScheduledTableRunner
from cq.data.living.scheduler import DailyRunner, Scheduler
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.stream_runner import ProviderFactory, StreamRunner
from cq.data.living.symbols import SymbolPoolService
from cq.data.living.table_source import TableSourceFactory
from cq.data.living.timeseries import TimeseriesSourceRegistry
from cq.data.logger import get_logger

logger = get_logger(__name__)

CalendarFactory = Callable[[CalendarConfig, str], TradeCalendarService]
SymbolPoolFactory = Callable[[SymbolsConfig, str], SymbolPoolService]


class LivingRuntime:
    """
    Living 服务总装配与生命周期容器。
    负责构建 LivingContext、注册所有流与每日定时任务至 Scheduler，并聚合全局健康状态。
    """

    def __init__(
        self,
        config: Union[AppConfig, LivingConfig],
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
        proxy_config: Optional[ProxyConfig] = None,
    ) -> None:
        if isinstance(config, AppConfig):
            living_cfg = config.living
            resolved_proxy = config.proxy if proxy_config is None else proxy_config
            fallback_storage_dir = config.offline.storage.dir
            resolved_storage_dir = storage_dir or living_cfg.storage.dir or fallback_storage_dir
        elif isinstance(config, LivingConfig):
            resolved_proxy = proxy_config
            fallback_storage_dir = settings.offline.storage.dir
            resolved_storage_dir = storage_dir or config.storage.dir or fallback_storage_dir
            # 独立构造 LivingConfig 未经过 AppConfig.finalize_config，需按目标存储目录解析纯文件名状态路径
            living_cfg = config.model_copy(deep=True)
            living_cfg._resolve_file_paths(".", fallback_storage_dir=resolved_storage_dir)
        else:
            raise TypeError(f"Unsupported config type for LivingRuntime: {type(config)!r}")

        config = living_cfg
        self.config = living_cfg
        self._proxy_config = resolved_proxy
        resolved_storage_enabled = living_cfg.storage.enabled if storage_enabled is None else storage_enabled

        self.context = LivingContext(
            living_cfg,
            cache=cache,
            storage_dir=resolved_storage_dir,
            storage_enabled=resolved_storage_enabled,
            proxy=resolved_proxy,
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

        self._scheduled_storage: Optional[ScheduledStorage] = self._build_scheduled_storage(
            living_cfg, resolved_storage_dir, resolved_storage_enabled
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

        self._register_streams(selected_streams, resolved_storage_dir, resolved_storage_enabled)
        self._register_scheduled_tables(selected_events, selected_fields, selected_timeseries)
        self._register_system_jobs()

    @staticmethod
    def _merge_scope_attrs(
        registry_cls: Any,
        table: str,
        override: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        merged = registry_cls.get_scope_attrs(table)
        if override:
            merged.update(override)
        return merged

    def _build_scheduled_storage(
        self,
        config: LivingConfig,
        storage_dir: str,
        enabled: bool,
    ) -> Optional[ScheduledStorage]:
        if not enabled:
            return None
        scheduled_attrs: Dict[str, Dict[str, Any]] = {}
        for registry_cls, items in (
            (EventSourceRegistry, config.events),
            (FieldSourceRegistry, config.fields),
            (TimeseriesSourceRegistry, config.timeseries),
        ):
            for cfg in items:
                merged = self._merge_scope_attrs(registry_cls, cfg.table, cfg.attrs)
                if merged:
                    scheduled_attrs[cfg.table] = merged
        return ScheduledStorage(storage_dir, table_attrs=scheduled_attrs or None)

    def _register_streams(
        self,
        streams: Sequence[StreamConfig],
        storage_dir: str,
        storage_enabled: bool,
    ) -> None:
        for stream in streams:
            cal_service = self._get_or_create_calendar(stream.calendar)
            symbol_pool = self._get_or_create_symbol_pool(stream.symbols) if stream.symbols else None
            stream_storage: Optional[StreamStorage] = None
            tz_name = ""
            if storage_enabled:
                cal_cfg = self.config.get_calendar(stream.calendar)
                if cal_cfg is None:
                    raise ValueError(f"流 '{stream.table}' 引用的交易日历 '{stream.calendar}' 未在配置中定义")
                tz_name = cal_cfg.timezone
                stream_attrs = self._merge_scope_attrs(LivingProviderRegistry, stream.table, stream.attrs)
                stream_storage = StreamStorage(
                    stream.table,
                    storage_dir,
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
                proxy_config=self._proxy_config,
            )
            self.runners[stream.table] = runner
            self.scheduler.add_job(runner)

            if stream_storage is not None:
                archive_job = self._create_archive_job(stream, cal_service, stream_storage, tz_name)
                self._archive_runners[stream.table] = archive_job
                self.scheduler.add_job(archive_job)

    def _register_scheduled_tables(
        self,
        events: Sequence[Any],
        fields: Sequence[Any],
        timeseries: Sequence[Any],
    ) -> None:
        for kind, items, src_factory in (
            ("events", events, self._event_source_factory),
            ("fields", fields, self._field_source_factory),
            ("timeseries", timeseries, self._timeseries_source_factory),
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
                    source_factory=src_factory,
                    context=self.context,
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
                        needs_refresh_fn=lambda dt, r=scheduled_runner: r.needs_refresh(now=dt),
                        trading_days_only=True,
                        on_new_day=scheduled_runner.on_new_day,
                        max_sleep_seconds=self._max_idle_sleep_seconds,
                        tz_name=tz_name,
                    )
                )

    def _register_system_jobs(self) -> None:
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
                    needs_refresh_fn=lambda dt, svc=cal_service: svc.needs_refresh(now=dt),
                    trading_days_only=False,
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
                    needs_refresh_fn=lambda dt, svc=pool_service: svc.needs_refresh(now=dt),
                    trading_days_only=True,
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
            max_sleep_seconds=self._max_idle_sleep_seconds,
            tz_name=tz_name,
        )

    def _default_calendar_factory(self, cal_cfg: CalendarConfig, market: str) -> TradeCalendarService:
        return TradeCalendarService(config=cal_cfg, market=market, proxy_config=self._proxy_config)

    def _default_symbol_pool_factory(self, sym_cfg: SymbolsConfig, pool_name: str) -> SymbolPoolService:
        return SymbolPoolService(
            config=sym_cfg,
            pool_name=pool_name,
            limiters=self.context.limiters,
            proxy_config=self._proxy_config,
        )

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
        trade_date: Optional[str] = None,
        row_count: Optional[int] = None,
    ) -> None:
        await self.context.emit_status(
            StatusEvent(
                table=table,
                connected=connected,
                active_provider=active_provider,
                reason=reason,
                trade_date=trade_date,
                row_count=row_count,
            )
        )

    async def prepare(self) -> None:
        """加载所有关联交易日历、标的池及定时表水位元数据；必要时触发启动同步与 .staging 自愈。"""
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
            runner.load_watermark()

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
