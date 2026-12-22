"""Living 定时表纯采集执行器（统一驱动 events、fields 与 timeseries）。

设计原则（单一事实来源）：
- 定时表不常驻 SnapshotCache 内存副本，拉取后直接原子落盘至 data/living Parquet，
  并发送轻量 StatusEvent 通知下游按需重读磁盘；
- 全部定时表（events / fields / timeseries）调度统一以磁盘已确认同步日期 ``_synced_date``
  与当日 ``update_at`` 为单一判据，``_updated_at`` 仅作墙钟审计时间；
- ``ready`` 语义区分：events / timeseries 要求当日就绪，fields 缓变维度非空即可跨日沿用。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

from cq.data.config.living import EventConfig, FieldConfig, TimeseriesConfig
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.model import TableFetchResult
from cq.data.living.storage import SCHEDULED_CATEGORIES
from cq.data.living.table_source import BaseTableSource, TableSourceFactory
from cq.data.living.utils import should_refresh_daily_cache
from cq.data.logger import get_logger
from cq.data.utils.time_utils import ts_to_iso

if TYPE_CHECKING:
    from cq.data.living.context import LivingContext

logger = get_logger(__name__)

ScheduledTableConfig = EventConfig | FieldConfig | TimeseriesConfig
ScheduledStatusListener = Callable[
    [str, bool, Optional[str], str, Optional[str], Optional[int]],
    Awaitable[None],
]


class ScheduledTableRunner:
    """定时表（events / fields / timeseries）纯采集执行器，由 DailyRunner 统一调度。"""

    def __init__(
        self,
        config: ScheduledTableConfig,
        *,
        kind: str,
        calendar: TradeCalendarService,
        source_factory: TableSourceFactory,
        context: Optional["LivingContext"] = None,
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
        self.is_dated_table = kind in ("events", "timeseries")
        self.calendar = calendar
        resolved_tz = tz_name if tz_name is not None else calendar.config.timezone
        if not resolved_tz:
            raise ValueError(f"ScheduledTableRunner({config.table}) 的交易日历缺失 timezone 配置")
        self._tz_name = resolved_tz
        self._tz = ZoneInfo(self._tz_name)
        self._source_factory = source_factory
        self._context = context
        self._on_status = on_status
        self._storage = storage
        self._symbol_pool = symbol_pool

        self._sources: List[BaseTableSource] = []
        self._active_source: Optional[str] = None
        self._updated_at: Optional[str] = None
        self._last_update_ts: int = 0
        self._synced_date: Optional[str] = None
        self._row_count: int = 0
        self._last_error: Optional[str] = None
        self._fetching: bool = False
        self._fetching_started_at: Optional[str] = None
        self._pending_save: Optional[TableFetchResult] = None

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

    def _local_now(self, now: Optional[datetime] = None) -> datetime:
        dt = now or datetime.now(self._tz)
        return dt.replace(tzinfo=self._tz) if dt.tzinfo is None else dt.astimezone(self._tz)

    def _today_str(self, now: Optional[datetime] = None) -> str:
        return self._local_now(now).strftime("%Y-%m-%d")

    @staticmethod
    def _iso_to_ms(iso_str: Optional[str]) -> int:
        if not iso_str:
            return 0
        try:
            return int(datetime.fromisoformat(iso_str).timestamp() * 1000)
        except ValueError:
            return 0

    def _is_ready(self, today_str: str) -> bool:
        if not self.is_dated_table:
            return self._row_count > 0
        return bool(self._synced_date is not None and self._synced_date >= today_str)

    def _is_stale(self, today_str: str) -> bool:
        return bool(self.is_dated_table and self._synced_date is not None and self._synced_date < today_str)

    def needs_refresh(self, now: Optional[datetime] = None) -> bool:
        """单一触发判据：待补偿落盘优先，全部定时表统一仅看 synced_date 与 update_at。"""
        if self._pending_save is not None:
            return True
        if not self.config.update_at:
            return False
        ref_now = self._local_now(now)
        today_str = ref_now.strftime("%Y-%m-%d")
        if self._synced_date is not None and self._synced_date >= today_str:
            return False
        return should_refresh_daily_cache(
            None,
            self.config.update_at,
            self._tz_name,
            now=ref_now,
            require_cutoff_when_empty=True,
        )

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

    def load_watermark(self, *, now: Optional[datetime] = None) -> bool:
        """仅从 metadata.json 加载水位摘要，不读取 Parquet 数据进内存。"""
        if self._storage is None:
            return False

        synced_date, updated_at, total_rows, source = self._storage.read_watermark(self.table)
        if not self.is_dated_table:
            if total_rows <= 0 and not synced_date:
                return False
        elif not synced_date:
            return False

        self._synced_date = synced_date
        self._updated_at = updated_at
        self._last_update_ts = self._iso_to_ms(updated_at)
        self._row_count = total_rows
        self._active_source = source
        today_str = self._today_str(now)
        logger.info(
            f"[Living:{self.kind}] {self.table} 已加载水位 "
            f"(synced_date={self._synced_date}, rows={self._row_count}, ready={self._is_ready(today_str)})"
        )
        return True

    async def close(self) -> None:
        """退出前尝试补偿落盘，并关闭所有已初始化的数据源。"""
        await self.flush_pending_save()
        for src in self._sources:
            try:
                await src.close()
            except Exception as exc:
                logger.warning(f"[Living:{self.kind}] 关闭数据源 {src.name} 失败: {exc}")

    async def _emit_status(
        self,
        connected: bool,
        source: Optional[str],
        reason: str,
        *,
        trade_date: Optional[str] = None,
        row_count: Optional[int] = None,
    ) -> None:
        if self._on_status is not None:
            await self._on_status(self.table, connected, source, reason, trade_date, row_count)

    def on_new_day(self, today_str: str) -> None:
        """跨自然日仅清除隔夜错误；刷新触发与 dated 表 ready/stale 由 _synced_date 自动派生翻转。"""
        self._last_error = None
        if self._synced_date is not None and self._synced_date < today_str:
            logger.info(
                f"[Living:{self.kind}] {self.table} 已跨日 ({today_str})，"
                f"当前磁盘水位 synced_date={self._synced_date}"
            )

    def _record_commit(
        self,
        *,
        source: str,
        ts: int,
        row_count: int,
        effective_date: str,
        update_audit: bool = True,
    ) -> None:
        if not self.is_dated_table or self._synced_date is None or effective_date >= self._synced_date:
            self._row_count = row_count
            self._active_source = source
        if self._synced_date is None or effective_date > self._synced_date:
            self._synced_date = effective_date
        if update_audit:
            self._updated_at = ts_to_iso(ts, display_tz=self._tz_name)
            self._last_update_ts = ts
        self._last_error = None

    async def flush_pending_save(self, *, now: Optional[datetime] = None) -> None:
        """若上次落盘失败存在待补偿数据，立即重试写入并单调推进 _synced_date 与状态通知。"""
        if self._pending_save is None or self._storage is None:
            return
        pending = self._pending_save
        try:
            ref_now = self._local_now(now)
            ts = int(ref_now.timestamp() * 1000)
            today_str = ref_now.strftime("%Y-%m-%d")
            # 无论是否 dated 表，只要待补偿批次自带 trade_date 都必须沿用，避免跨日补写旧快照伪造今日水位
            td = pending.trade_date.strip()[:10] if pending.trade_date else today_str
            await self._storage.save_result(
                self.table,
                pending,
                kind=self.kind,
                tz_name=self._tz_name,
                synced_date=td,
            )
            self._pending_save = None
            self._record_commit(
                source=pending.source,
                ts=ts,
                row_count=len(pending.rows),
                effective_date=td,
                update_audit=td >= today_str,
            )
            await self._emit_status(
                True,
                pending.source,
                "refreshed",
                trade_date=td if self.is_dated_table else None,
                row_count=len(pending.rows),
            )
        except Exception as exc:
            self._last_error = str(exc)
            logger.error(f"[Living:{self.kind}] {self.table} 补偿写入 Parquet 失败: {exc}")

    async def _fetch_and_commit(
        self,
        target_date: str,
        *,
        now: Optional[datetime] = None,
    ) -> bool:
        """多源顺序拉取并原子落盘至 Parquet，成功后仅发送轻量状态更新通知。"""
        if not self._sources:
            self.open()

        ref_now = self._local_now(now)
        start_ts = int(ref_now.timestamp() * 1000)
        errors: List[str] = []
        empty_sources: List[str] = []

        self._fetching = True
        self._fetching_started_at = ts_to_iso(start_ts, display_tz=self._tz_name)
        try:
            for src in self._sources:
                try:
                    result = await src.fetch(self.table, target_date)
                except InterruptedError:
                    logger.info(f"[Living:{self.kind}] {self.table} 采集收到停机信号，中止")
                    return False
                except Exception as exc:
                    errors.append(f"{src.name}: {exc}")
                    logger.warning(f"[Living:{self.kind}] {self.table} 采集 {target_date} 源 [{src.name}] 异常: {exc}")
                    continue

                # 完成时间取实际抓取结束时刻（测试显式注入 now 时保持确定性）
                ts = int(self._local_now(now).timestamp() * 1000)
                if not result.rows:
                    if result.empty_is_valid:
                        effective_date = (result.trade_date or target_date)[:10]
                        is_target_met = effective_date >= target_date
                        updated_at_str = None if not is_target_met else ts_to_iso(ts, display_tz=self._tz_name)
                        if self._storage is not None:
                            try:
                                await asyncio.to_thread(
                                    self._storage.mark_synced,
                                    self.table,
                                    effective_date,
                                    kind=self.kind,
                                    tz_name=self._tz_name,
                                    confirmed_at=updated_at_str,
                                )
                            except Exception as exc:
                                self._last_error = str(exc)
                                logger.error(f"[Living:{self.kind}] {self.table} 写入空日水位失败: {exc}")
                                await self._emit_status(False, result.source, str(exc))
                                return False
                        if not is_target_met:
                            # 滞后空日仅单调推进水位，不得覆写既有非空 row_count/active_source 或审计时间 updated_at
                            if self._synced_date is None or effective_date > self._synced_date:
                                self._synced_date = effective_date
                            logger.info(
                                f"[Living:{self.kind}] {self.table} 源 [{src.name}] 仅确认滞后交易日 "
                                f"({effective_date} < {target_date})，等待重试"
                            )
                            return False
                        # 空日确认不写入磁盘空表，统一保留既有 _row_count（与磁盘 total_rows 一致）避免重启后分叉
                        if self._synced_date is None or effective_date > self._synced_date:
                            self._synced_date = effective_date
                        self._updated_at = updated_at_str
                        self._last_update_ts = ts
                        self._last_error = None
                        await self._emit_status(
                            True,
                            result.source,
                            "empty_confirmed",
                            trade_date=effective_date if self.is_dated_table else None,
                            row_count=0 if self.is_dated_table else self._row_count,
                        )
                        logger.info(
                            f"[Living:{self.kind}] {self.table} 采集 ({target_date}) 确认无数据 "
                            f"(source={result.source})"
                        )
                        return True

                    empty_sources.append(src.name)
                    logger.info(
                        f"[Living:{self.kind}] {self.table} 源 [{src.name}] 今日 ({target_date}) 暂无数据，尝试下一顺位源"
                    )
                    continue

                effective_date = (result.trade_date or target_date)[:10]
                is_target_met = effective_date >= target_date

                # 滞后非空源若返回的是已确认同步过的交易日，直接按水位跳过重复落盘与通知噪声
                if (
                    self.is_dated_table
                    and not is_target_met
                    and self._synced_date is not None
                    and effective_date <= self._synced_date
                ):
                    logger.info(
                        f"[Living:{self.kind}] {self.table} 源 [{src.name}] 仍返回已落盘滞后日 "
                        f"({effective_date} < {target_date})，等待重试"
                    )
                    return False

                if self._storage is not None:
                    try:
                        await self._storage.save_result(
                            self.table,
                            result,
                            kind=self.kind,
                            tz_name=self._tz_name,
                            synced_date=effective_date,
                        )
                        self._pending_save = None
                    except Exception as exc:
                        self._pending_save = result
                        self._last_error = str(exc)
                        logger.error(f"[Living:{self.kind}] {self.table} 写入 Parquet 失败: {exc}")
                        return False

                self._record_commit(
                    source=result.source,
                    ts=ts,
                    row_count=len(result.rows),
                    effective_date=effective_date,
                )
                logger.info(
                    f"[Living:{self.kind}] {self.table} 采集 ({target_date}) 完成 "
                    f"({len(result.rows)} rows, source={result.source})"
                )
                await self._emit_status(
                    True,
                    result.source,
                    "refreshed",
                    trade_date=effective_date if self.is_dated_table else None,
                    row_count=len(result.rows),
                )
                return is_target_met if self.is_dated_table else True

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
                        f"[Living:{self.kind}] {self.table} 今日 ({target_date}) 暂无数据 "
                        f"(empty={empty_sources})，将在 {self.config.retry_interval} 后重试"
                    )
            return False
        finally:
            self._fetching = False
            self._fetching_started_at = None
            for src in self._sources:
                src.clear_progress()

    async def poll_once(self, *, now: Optional[datetime] = None) -> bool:
        """执行一次单表数据拉取、原子落盘与状态通知（不主动抛出异常）。"""
        today_str = self._today_str(now)
        self.on_new_day(today_str)
        had_pending = self._pending_save is not None
        await self.flush_pending_save(now=now)
        if had_pending and self._pending_save is None and not self.needs_refresh(now):
            return bool(self._synced_date is not None and self._synced_date >= today_str)

        # 增量表（events / timeseries）待补偿批次尚未落盘前停止外部重拉，
        # 避免磁盘持续故障时无效全量扫描，以及跨日后新结果覆写昨日 _pending_save 造成漏采。
        if self.is_dated_table and self._pending_save is not None:
            return False

        # 磁盘水位已覆盖今日且无待补偿落盘，跳过重复外部拉取
        if not had_pending and self._synced_date is not None and self._synced_date >= today_str:
            return False

        return await self._fetch_and_commit(today_str, now=now)

    def get_status(self, *, now: Optional[datetime] = None) -> Dict[str, Any]:
        """返回当前表运行状态快照，供 health 端点聚合。"""
        active_progress = (
            next((p for p in (src.get_progress() for src in self._sources) if p is not None), None)
            if self._fetching
            else None
        )
        today_str = self._today_str(now)
        return {
            "kind": self.kind,
            "ready": self._is_ready(today_str),
            "stale": self._is_stale(today_str),
            "trade_date": self._synced_date if self.is_dated_table else None,
            "fetching": self._fetching,
            "fetching_started_at": self._fetching_started_at,
            "progress": active_progress,
            "active_source": self._active_source,
            "row_count": self._row_count,
            "updated_at": self._updated_at,
            "last_update_ts": self._last_update_ts,
            "last_error": self._last_error,
        }
