"""Living 定时表数据源抽象契约与东财公共基类。"""

from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol, Tuple

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.living.cache import SnapshotCache
from cq.data.living.config.models import SourceItemConfig
from cq.data.living.limiter import RateLimiterRegistry
from cq.data.living.model import TableFetchResult
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.em_utils import em_proxy_context
from cq.data.storage.metadata import parse_polars_schema

if TYPE_CHECKING:
    from cq.data.living.context import LivingContext


class TableSourceFactory(Protocol):
    """定时数据源构造工厂契约（支持构造时注入 context 与 symbol_pool）。"""

    def __call__(
        self,
        config: SourceItemConfig,
        table: str,
        *,
        context: Optional["LivingContext"] = None,
        symbol_pool: Optional[Any] = None,
    ) -> "BaseTableSource": ...


class BaseTableSource(ABC):
    """定时表（events / fields / timeseries）采集数据源基类。"""

    name: str = ""
    default_timezone: Optional[str] = None
    close_shift_hours: int = 15

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        context: Optional["LivingContext"] = None,
        symbol_pool: Optional[Any] = None,
    ) -> None:
        self.config = config
        self._context: Optional["LivingContext"] = context
        self._symbol_pool: Optional[Any] = symbol_pool
        self._timezone: Optional[str] = None
        self._progress: Optional[Dict[str, Any]] = None
        self._last_progress_log_mono: float = 0.0

    @property
    def timezone(self) -> str:
        """返回关联市场日历或数据源声明的 IANA 时区；缺失时显式抛错，禁止隐式回退 UTC。"""
        tz = self._timezone or self.default_timezone
        if not tz:
            raise ValueError(
                f"{type(self).__name__} 缺失 timezone：请通过 set_timezone() 注入日历时区或声明 default_timezone"
            )
        return tz

    def set_timezone(self, tz_name: str) -> None:
        """由调度器注入所属市场日历的 IANA 时区。"""
        if tz_name:
            self._timezone = tz_name

    @property
    def cache(self) -> Optional[SnapshotCache]:
        return self._context.cache if self._context is not None else None

    def should_stop(self) -> bool:
        return self._context is not None and self._context.should_stop()

    def report_progress(
        self,
        done: int,
        total: int,
        detail: str = "",
        *,
        log_label: Optional[str] = None,
    ) -> None:
        """更新当前源的细粒度采集进度，并按 10s 节流输出阶段日志。"""
        percent = round(done / total * 100.0, 1) if total > 0 else 0.0
        self._progress = {
            "done": done,
            "total": total,
            "percent": percent,
            "detail": detail,
        }
        now_mono = time.monotonic()
        if done >= total or (now_mono - self._last_progress_log_mono) >= 10.0:
            self._last_progress_log_mono = now_mono
            label = log_label or self.name or type(self).__name__
            suffix = f" ({detail})" if detail else ""
            logger.info(f"[Living:progress] {label}: {done}/{total} ({percent}%){suffix}")

    def get_progress(self) -> Optional[Dict[str, Any]]:
        """返回当前采集进度快照，未在拉取或无进度上报时返回 None。"""
        return dict(self._progress) if self._progress is not None else None

    def clear_progress(self) -> None:
        """清空本轮采集进度状态。"""
        self._progress = None
        self._last_progress_log_mono = 0.0

    def _standardize_event_rows(
        self,
        columns: List[str],
        rows: List[Dict[str, Any]],
        schema: Optional[Dict[str, str]],
        *,
        fallback_trade_date: str,
    ) -> Tuple[List[str], List[Dict[str, Any]], Dict[str, str]]:
        """
        将采集源产出的原始事件行（含 trade_date）统一经由 DataCleaner 清洗为标准双时间轴。
        输出严格移除 trade_date，置顶 [symbol, datetime, timestamp]，并按 close_shift_hours 对齐收盘时刻。
        """
        tz_name = self.timezone
        schema_overrides = parse_polars_schema(schema) if schema else None
        if not rows:
            out_cols = [c for c in columns if c != "trade_date"]
            for col in ("timestamp", "datetime", "symbol"):
                if col in out_cols:
                    out_cols.remove(col)
                if col in ("timestamp", "datetime") or col in columns:
                    out_cols.insert(0, col)
            out_schema: Dict[str, str] = {}
            for col in out_cols:
                if col == "timestamp":
                    out_schema[col] = "Int64"
                elif col == "datetime":
                    out_schema[col] = "String"
                elif schema and col in schema:
                    out_schema[col] = schema[col]
            return out_cols, [], out_schema

        fb_td = (fallback_trade_date or "").strip()[:10]
        df = pl.DataFrame(rows, schema_overrides=schema_overrides, infer_schema_length=None)
        if "trade_date" not in df.columns:
            df = df.with_columns(pl.lit(fb_td, dtype=pl.String).alias("trade_date"))
        else:
            cleaned_td = pl.col("trade_date").cast(pl.String).str.strip_chars()
            df = df.with_columns(
                pl.when(cleaned_td == "")
                .then(None)
                .otherwise(cleaned_td)
                .fill_null(fb_td)
                .str.slice(0, 10)
                .alias("trade_date")
            )
        try:
            df = DataCleaner.standardize(
                df,
                "trade_date",
                time_fmt="%Y-%m-%d",
                source_tz=tz_name,
                display_tz=tz_name,
                time_shift_hours=self.close_shift_hours,
            )
        except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError) as exc:
            raise ValueError(f"Invalid trade_date in source '{self.name}': {exc}") from exc

        out_cols = list(df.columns)
        out_schema = {col: str(dtype) for col, dtype in df.schema.items()}
        return out_cols, df.to_dicts(), out_schema

    @abstractmethod
    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        """拉取指定表在 ``trade_date``（YYYY-MM-DD）的数据。"""

    async def close(self) -> None:
        """释放数据源持有的底层网络/连接资源（子类按需覆写）。"""
        return None


class EastMoneyScheduledBase(BaseTableSource):
    """东财定时表异步采集公共基类（统一限流 + 线程池调度）。"""

    name = "eastmoney"
    _table_schema: Optional[Dict[str, str]] = None
    _empty_is_valid: bool = False
    _standardize_trade_date: bool = False

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        raise NotImplementedError

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        limiter_key = (self.config.get("limiter") if self.config is not None else None) or self.name
        limiter = (
            self._context.limiters.get(limiter_key)
            if self._context is not None
            else RateLimiterRegistry.get(limiter_key)
        )
        proxy_flag = self.config.get("proxy", False) if self.config is not None else False
        global_proxy = self._context.config.proxy if self._context is not None else None
        async with limiter.slot():
            with em_proxy_context(proxy_flag, global_proxy):
                cols, rows = await asyncio.to_thread(self._fetch_sync, trade_date)
        schema = dict(self._table_schema) if self._table_schema else None
        if self._standardize_trade_date:
            cols, rows, schema = self._standardize_event_rows(
                cols, rows, schema, fallback_trade_date=trade_date
            )
        return TableFetchResult(
            columns=cols,
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=schema,
            empty_is_valid=self._empty_is_valid,
        )
