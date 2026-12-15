"""Living 定时表执行器（统一驱动 events、fields 与 timeseries）。

由 Scheduler 中的 DailyRunner 统一调度，负责跨日清空失效、内存缓存更新、
失败补偿落盘与状态上报。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import TYPE_CHECKING, Any, Awaitable, Callable, List, Optional
from zoneinfo import ZoneInfo

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.living.cache import SnapshotCache, now_ms
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import EventConfig, FieldConfig, TimeseriesConfig
from cq.data.living.model import TableFetchResult
from cq.data.living.storage import SCHEDULED_CATEGORIES
from cq.data.living.table_source import BaseTableSource, TableSourceFactory
from cq.data.living.utils import is_cache_expired, should_refresh_daily_cache
from cq.data.utils.time_utils import ts_to_iso

if TYPE_CHECKING:
    from cq.data.living.context import LivingContext

ScheduledTableConfig = EventConfig | FieldConfig | TimeseriesConfig
ScheduledSnapshotListener = Callable[[str, int], Awaitable[None]]
ScheduledStatusListener = Callable[[str, bool, Optional[str], str], Awaitable[None]]


class ScheduledTableRunner:
    """
    定时表（events / fields / timeseries）单表执行器。
    由 DailyRunner 调度调用 poll_once()，不再维护独立轮询循环。
    """

    def __init__(
        self,
        config: ScheduledTableConfig,
        *,
        kind: str,
        calendar: TradeCalendarService,
        cache: SnapshotCache,
        source_factory: TableSourceFactory,
        context: Optional["LivingContext"] = None,
        on_snapshot: Optional[ScheduledSnapshotListener] = None,
        on_status: Optional[ScheduledStatusListener] = None,
        storage: Optional[Any] = None,
        symbol_pool: Optional[Any] = None,
        tz_name: Optional[str] = None,
    ) -> None:
        if kind not in SCHEDULED_CATEGORIES:
            raise ValueError(
                f"ScheduledTableRunner.kind 必须是 'events'、'fields' 或 'timeseries'，收到: {kind!r}"
            )

        self.config = config
        self.kind = kind
        self.table = config.table
        self.invalidate_on_new_day = kind in ("events", "timeseries")
        self.calendar = calendar
        self.cache = cache
        resolved_tz = tz_name if tz_name is not None else calendar.config.timezone
        if not resolved_tz:
            raise ValueError(f"ScheduledTableRunner({config.table}) 的交易日历缺失 timezone 配置")
        self._tz_name = resolved_tz
        self._tz = ZoneInfo(self._tz_name)
        self._source_factory = source_factory
        self._context = context
        self._on_snapshot = on_snapshot
        self._on_status = on_status
        self._storage = storage
        self._symbol_pool = symbol_pool

        self._sources: List[BaseTableSource] = []
        self._active_source: Optional[str] = None
        self._updated_at: Optional[str] = None
        self._last_error: Optional[str] = None
        self._ready: bool = False
        self._fetching: bool = False
        self._fetching_started_at: Optional[str] = None
        self._pending_save: Optional[TableFetchResult] = None
        self._prev_day_seeded: bool = False

        self.cache.register_table(self.table, mode=self.kind)

    @property
    def timezone(self) -> str:
        """返回该定时表绑定的市场时区名称。"""
        return self._tz_name

    @property
    def updated_at(self) -> Optional[str]:
        return self._updated_at

    @property
    def has_pending_save(self) -> bool:
        return self._pending_save is not None

    def _today_str(self, now: Optional[datetime] = None) -> str:
        dt = now or datetime.now(self._tz)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=self._tz)
        else:
            dt = dt.astimezone(self._tz)
        return dt.strftime("%Y-%m-%d")

    def open(self) -> None:
        """初始化所有配置的数据源实例并注入上下文（配置非法时在此阶段暴露）。"""
        if self._sources:
            return
        if not self.config.sources:
            raise ValueError(f"定时表 '{self.table}' 未配置任何数据源 (sources)")
        ordered = sorted(self.config.sources, key=lambda s: s.priority)
        sources: List[BaseTableSource] = []
        for src_cfg in ordered:
            src = self._source_factory(
                src_cfg,
                self.table,
                context=self._context,
                symbol_pool=self._symbol_pool,
            )
            src.set_timezone(self._tz_name)
            sources.append(src)
        self._sources = sources

    def restore(self, *, now: Optional[datetime] = None) -> bool:
        """
        从持久化存储恢复最新截面（当前仅缓变 fields 表从 data.parquet + metadata.json 恢复）：
        - 未超过 max_stale_days 时载入有效截面至内存 SnapshotCache。
        """
        if self.kind != "fields" or self._storage is None:
            return False

        loaded = self._storage.load_fields_snapshot(self.table)
        if loaded is None:
            return False

        columns, rows, updated_at, source = loaded
        if not rows:
            return False

        max_stale = self.config.max_stale_days if isinstance(self.config, FieldConfig) else 7
        if is_cache_expired(
            updated_at,
            max_stale,
            self._tz_name,
            now=now,
        ):
            logger.info(f"[Living:{self.kind}] {self.table} 持久化截面已超过 max_stale_days，等待刷新")
            return False

        ts = int(now.timestamp() * 1000) if now is not None else now_ms()
        if updated_at:
            try:
                ts = int(datetime.fromisoformat(updated_at).timestamp() * 1000)
            except ValueError:
                pass

        self.cache.replace_rows(
            self.table,
            columns=columns,
            rows=rows,
            source=source,
            ts=ts,
            mode=self.kind,
        )
        self._active_source = source
        self._updated_at = updated_at
        self._ready = True
        return True

    async def close(self) -> None:
        """退出前尝试补偿落盘，并关闭所有已初始化的数据源。"""
        await self.flush_pending_save()
        for src in self._sources:
            try:
                await src.close()
            except Exception as exc:
                logger.warning(f"[Living:{self.kind}] 关闭数据源 {src.name} 失败: {exc}")

    async def _emit_status(self, connected: bool, source: Optional[str], reason: str) -> None:
        if self._on_status is not None:
            await self._on_status(self.table, connected, source, reason)

    def invalidate_if_new_day(self, today_str: str) -> None:
        """强时效事件/时序表在跨日时立即清空旧数据与昨日错误状态，防止隔夜状态残留。"""
        if not self.invalidate_on_new_day:
            return
        if not self._updated_at:
            self._last_error = None
            return
        try:
            updated_day = datetime.fromisoformat(self._updated_at).astimezone(self._tz).strftime("%Y-%m-%d")
        except ValueError:
            updated_day = self._updated_at[:10]
        if updated_day != today_str:
            self.cache.clear_table(self.table)
            self._updated_at = None
            self._last_error = None
            self._ready = False
            logger.info(f"[Living:{self.kind}] {self.table} 已跨日 ({today_str})，清空昨日事件快照")

    async def flush_pending_save(self) -> None:
        """若上次落盘失败存在待补偿数据，立即重试写入。"""
        if self._pending_save is None or self._storage is None:
            return
        try:
            await self._storage.save_result(
                self.table,
                self._pending_save,
                kind=self.kind,
                tz_name=self._tz_name,
            )
            self._pending_save = None
            self._last_error = None
        except Exception as exc:
            self._last_error = str(exc)
            logger.error(f"[Living:{self.kind}] {self.table} 补偿写入 Parquet 失败: {exc}")

    async def poll_once(self, *, now: Optional[datetime] = None) -> bool:
        """
        执行一次单表数据拉取、缓存发布与落盘（不主动抛出异常）。
        返回本次是否成功刷新并发布了有效结果。
        """
        today_str = self._today_str(now)
        self.invalidate_if_new_day(today_str)
        had_pending = self._pending_save is not None
        await self.flush_pending_save()
        if had_pending and self._pending_save is None:
            if not should_refresh_daily_cache(
                self._updated_at,
                self.config.update_at,
                self._tz_name,
                now=now,
                require_cutoff_when_empty=self.invalidate_on_new_day,
            ):
                # 昨日补偿已落盘且今日尚未到触发窗口（或今日已完成），不提前请求外部源
                if not self._updated_at:
                    return False
                try:
                    updated_local = datetime.fromisoformat(self._updated_at).astimezone(self._tz).strftime("%Y-%m-%d")
                    return updated_local == today_str
                except ValueError:
                    return self._updated_at[:10] == today_str

        if not self._sources:
            self.open()

        start_ts = int(now.timestamp() * 1000) if now is not None else now_ms()
        self._fetching = True
        self._fetching_started_at = ts_to_iso(start_ts, display_tz=self._tz_name)
        try:
            return await self._execute_fetch_round(today_str, now=now)
        finally:
            self._fetching = False
            self._fetching_started_at = None
            for src in self._sources:
                src.clear_progress()

    async def _execute_fetch_round(self, today_str: str, *, now: Optional[datetime] = None) -> bool:
        """执行单轮多源顺序拉取、缓存发布与落盘。"""
        errors: List[str] = []
        empty_sources: List[str] = []
        for src in self._sources:
            try:
                result = await src.fetch(self.table, today_str)
            except InterruptedError:
                logger.info(f"[Living:{self.kind}] {self.table} 收到停机信号，中止本轮采集")
                return False
            except Exception as exc:
                errors.append(f"{src.name}: {exc}")
                logger.warning(f"[Living:{self.kind}] {self.table} 源 [{src.name}] 拉取异常: {exc}")
                continue

            if not result.rows:
                if result.empty_is_valid:
                    ts = int(now.timestamp() * 1000) if now is not None else now_ms()
                    updated_at_str = ts_to_iso(ts, display_tz=self._tz_name)
                    effective_trade_date = result.trade_date or today_str
                    self.cache.replace_rows(
                        self.table,
                        columns=result.columns,
                        rows=[],
                        source=result.source,
                        ts=ts,
                        mode=self.kind,
                        trade_date=effective_trade_date,
                    )
                    self._active_source = result.source
                    self._updated_at = updated_at_str
                    self._last_error = None
                    self._ready = True
                    if self.kind == "events" and self._storage is not None:
                        await asyncio.to_thread(
                            self._storage.mark_events_synced, self.table, effective_trade_date
                        )
                    logger.info(
                        f"[Living:{self.kind}] {self.table} 今日 ({today_str}) 确认无事件数据 (source={result.source})"
                    )
                    await self._emit_status(True, result.source, "empty_confirmed")
                    return True

                empty_sources.append(src.name)
                logger.info(
                    f"[Living:{self.kind}] {self.table} 源 [{src.name}] 今日 ({today_str}) 暂无数据，尝试下一顺位源"
                )
                continue

            ts = int(now.timestamp() * 1000) if now is not None else now_ms()
            updated_at_str = ts_to_iso(ts, display_tz=self._tz_name)
            effective_trade_date = result.trade_date or today_str
            self.cache.replace_rows(
                self.table,
                columns=result.columns,
                rows=result.rows,
                source=result.source,
                ts=ts,
                mode=self.kind,
                trade_date=effective_trade_date,
            )
            self._active_source = result.source
            self._updated_at = updated_at_str
            self._last_error = None
            self._ready = True

            if self._storage is not None:
                try:
                    await self._storage.save_result(
                        self.table,
                        result,
                        kind=self.kind,
                        tz_name=self._tz_name,
                    )
                    self._pending_save = None
                except Exception as exc:
                    self._pending_save = result
                    self._last_error = str(exc)
                    logger.error(f"[Living:{self.kind}] {self.table} 写入 Parquet 失败: {exc}")

            logger.info(
                f"[Living:{self.kind}] {self.table} 已刷新 ({len(result.rows)} rows, source={result.source})"
            )
            if self._on_snapshot is not None:
                await self._on_snapshot(self.table, ts)
            await self._emit_status(True, result.source, "refreshed")
            return True

        if errors and not empty_sources:
            self._last_error = "; ".join(errors)
            logger.error(f"[Living:{self.kind}] {self.table} 本轮全部源失败 (不阻断服务): {self._last_error}")
            await self._emit_status(False, None, self._last_error)
        elif empty_sources:
            if errors:
                self._last_error = "; ".join(errors)
                logger.warning(
                    f"[Living:{self.kind}] {self.table} 部分源异常 ({self._last_error}) 且其余源暂无数据 (empty={empty_sources})"
                )
            else:
                logger.info(
                    f"[Living:{self.kind}] {self.table} 今日 ({today_str}) 暂无数据 "
                    f"(empty={empty_sources})，将在 {self.config.retry_interval} 后重试"
                )
        return False

    async def seed_prev_day(self, *, now: Optional[datetime] = None) -> bool:
        """
        冷启动上一交易日磁盘基线预热（仅对 events 生效）：
        - 动态通过交易日历计算上一个已收盘交易日（零硬编码）；
        - 若本地 Parquet 已存在该交易日记录或已尝试过，则幂等跳过；
        - 仅落盘 Parquet，不写入今日内存 SnapshotCache 也不触发 WS 广播。
        """
        if self.kind != "events" or self._storage is None or self._prev_day_seeded:
            return False

        # 若当前已处于今日触发窗口且是交易日（紧接着的 tick_once 就会执行全量拉取），
        # 直接跳过冷启动预热以避免连续两次全市场扫描。
        ref_now = now or datetime.now(self._tz)
        if self.calendar.is_trading_day(ref_now) and should_refresh_daily_cache(
            self._updated_at,
            self.config.update_at,
            self._tz_name,
            now=ref_now,
            require_cutoff_when_empty=self.invalidate_on_new_day,
        ):
            logger.debug(
                f"[Living:{self.kind}] {self.table} 今日触发窗口已到，跳过冷启动预热交由主调度执行"
            )
            return False

        today_str = self._today_str(now)
        prev_day = self.calendar.get_prev_trading_day(today_str)
        if not prev_day:
            return False

        already_exists = await asyncio.to_thread(
            self._storage.has_events_trade_date, self.table, prev_day
        )
        if already_exists:
            self._prev_day_seeded = True
            logger.debug(
                f"[Living:{self.kind}] {self.table} 上一交易日 ({prev_day}) 已存在本地归档，跳过冷启动预热"
            )
            return False

        if not self._sources:
            self.open()

        start_ts = int(now.timestamp() * 1000) if now is not None else now_ms()
        self._fetching = True
        self._fetching_started_at = ts_to_iso(start_ts, display_tz=self._tz_name)
        try:
            for src in self._sources:
                try:
                    result = await src.fetch(self.table, prev_day)
                except InterruptedError:
                    logger.info(f"[Living:{self.kind}] {self.table} 冷启动预热收到停机信号，中止")
                    return False
                except Exception as exc:
                    logger.warning(
                        f"[Living:{self.kind}] {self.table} 冷启动预热 {prev_day} 源 [{src.name}] 异常: {exc}"
                    )
                    continue

                if not result.rows:
                    if result.empty_is_valid:
                        self._prev_day_seeded = True
                        await asyncio.to_thread(
                            self._storage.mark_events_synced, self.table, prev_day
                        )
                        logger.info(
                            f"[Living:{self.kind}] {self.table} 上一交易日 ({prev_day}) 确认无事件数据 "
                            f"(source={result.source})，跳过落盘"
                        )
                        return True
                    continue

                try:
                    await self._storage.save_result(
                        self.table,
                        result,
                        kind=self.kind,
                        tz_name=self._tz_name,
                    )
                except Exception as exc:
                    logger.error(
                        f"[Living:{self.kind}] {self.table} 冷启动预热 {prev_day} 写入 Parquet 失败: {exc}"
                    )
                    return False

                self._prev_day_seeded = True
                logger.info(
                    f"[Living:{self.kind}] {self.table} 冷启动已预热上一交易日 ({prev_day}) 磁盘基线 "
                    f"({len(result.rows)} rows, source={result.source})"
                )
                return True

            logger.info(
                f"[Living:{self.kind}] {self.table} 冷启动预热上一交易日 ({prev_day}) 暂无可用数据"
            )
            return False
        finally:
            self._fetching = False
            self._fetching_started_at = None
            for src in self._sources:
                src.clear_progress()

    def get_status(self) -> Dict[str, Any]:
        """返回当前表运行状态快照，供 health 端点聚合。"""
        row_count, source, ts = self.cache.get_table_meta(self.table)
        active_progress = (
            next((p for p in (src.get_progress() for src in self._sources) if p is not None), None)
            if self._fetching
            else None
        )
        return {
            "kind": self.kind,
            "ready": self._ready,
            "fetching": self._fetching,
            "fetching_started_at": self._fetching_started_at,
            "progress": active_progress,
            "active_source": source or self._active_source,
            "row_count": row_count,
            "updated_at": self._updated_at,
            "last_update_ts": ts,
            "last_error": self._last_error,
        }
