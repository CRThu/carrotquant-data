"""Baostock 复权因子 (ashare.adj_factor) 定时事件采集实现。"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import baostock as bs
from loguru import logger

from cq.data.living.events.registry import register_event_source
from cq.data.living.model import TableFetchResult
from cq.data.living.table_source import BaseTableSource
from cq.data.provider.bs_primitives import bs_session, parse_positive_float
from cq.data.utils.logger_utils import SuppressOutput

ADJ_FACTOR_COLUMNS = ["symbol", "trade_date", "back_adj_factor"]
ADJ_FACTOR_SCHEMA: Dict[str, str] = {
    "symbol": "String",
    "trade_date": "String",
    "back_adj_factor": "Float64",
}


@register_event_source("baostock", "ashare.adj_factor")
class BaostockAdjFactorSource(BaseTableSource):
    """
    Baostock 当日后复权因子采集源（零跨源硬依赖）。
    当数据源参数显式配置 ``xdxr``（如 ``xdxr: ashare.xdxr``）时，优先从运行时 SnapshotCache
    读取当日除权标的进行定向拉取；设为 ``null`` 或未配置时直接执行 Baostock 全市场扫描。
    """

    name = "baostock"

    def __init__(self, config: Any = None, *, bs_module: Any = None, **kwargs: Any) -> None:
        super().__init__(config, **kwargs)
        self._bs = bs_module

    def _resolve_target_symbols(self, trade_date: str) -> Tuple[Optional[List[str]], bool]:
        """返回 ``(symbols, from_xdxr_cache)``；``symbols is None`` 表示需回退全市场。"""
        xdxr_table: Optional[str] = None
        if self.config is not None:
            explicit = self.config.get("symbols")
            if isinstance(explicit, (list, tuple)) and explicit:
                return [str(s).strip() for s in explicit if s], False
            raw_xdxr = self.config.get("xdxr")
            if raw_xdxr is not None and str(raw_xdxr).strip():
                xdxr_table = str(raw_xdxr).strip()

        if xdxr_table and self.cache is not None and self.cache.has_table(xdxr_table):
            _, rows, source, ts = self.cache.get_snapshot_rows(xdxr_table)
            cached_td = self.cache.get_table_trade_date(xdxr_table)
            is_today_hit = False
            if source is not None:
                if cached_td is not None:
                    is_today_hit = cached_td == trade_date
                elif ts > 0:
                    ts_date = datetime.fromtimestamp(ts / 1000.0, tz=ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d")
                    is_today_hit = ts_date == trade_date

            if is_today_hit:
                symbols = [str(r["symbol"]).strip() for r in rows if r.get("symbol")]
                return list(dict.fromkeys(symbols)), True

            logger.warning(
                f"[Living:events] ashare.adj_factor 未命中当日 {xdxr_table} 缓存 (trade_date={trade_date})，"
                "回退至 Baostock 全市场扫描"
            )
        return None, False

    def _fetch_sync(self, trade_date: str) -> Tuple[List[Dict[str, Any]], bool]:
        target_symbols, from_xdxr = self._resolve_target_symbols(trade_date)
        if from_xdxr and target_symbols == []:
            # 当日除权缓存已确认 0 只股票除权，无需登录 Baostock 轮询
            return [], True

        rows: List[Dict[str, Any]] = []
        with bs_session(self._bs or bs) as bs_mod:
            if target_symbols is None:
                with SuppressOutput():
                    rs_stocks = bs_mod.query_all_stock(day=trade_date)
                if rs_stocks.error_code != "0":
                    raise RuntimeError(
                        f"Baostock query_all_stock failed: {rs_stocks.error_msg} (code={rs_stocks.error_code})"
                    )
                target_symbols = []
                while rs_stocks.error_code == "0" and rs_stocks.next():
                    rec = rs_stocks.get_row_data()
                    if rec and str(rec[0]).startswith(("sh.6", "sz.0", "sz.3", "bj.")):
                        target_symbols.append(str(rec[0]))

            for sym in target_symbols:
                if self.should_stop():
                    raise InterruptedError("Aborted Baostock adj_factor fetch due to stop signal")
                with SuppressOutput():
                    rs = bs_mod.query_adjust_factor(code=sym, start_date=trade_date, end_date=trade_date)
                if rs.error_code != "0":
                    raise RuntimeError(
                        f"Baostock query_adjust_factor({sym}) failed: {rs.error_msg} (code={rs.error_code})"
                    )
                while rs.error_code == "0" and rs.next():
                    rec = rs.get_row_data()
                    # fields: code, dividOperateDate, foreAdjustFactor, backAdjustFactor, adjustFactor
                    if len(rec) < 4:
                        continue
                    val = parse_positive_float(rec[3])
                    if val is None:
                        continue
                    rows.append(
                        {
                            "symbol": str(rec[0]),
                            "trade_date": str(rec[1])[:10],
                            "back_adj_factor": val,
                        }
                    )

        return rows, False

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        rows, empty_is_valid = await asyncio.to_thread(self._fetch_sync, trade_date)
        return TableFetchResult(
            columns=list(ADJ_FACTOR_COLUMNS),
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=dict(ADJ_FACTOR_SCHEMA),
            empty_is_valid=empty_is_valid,
        )
