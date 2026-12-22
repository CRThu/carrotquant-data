"""Baostock 复权因子 (ashare.adj_factor.baostock.living) 定时事件采集实现。"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional, Tuple

import baostock as bs
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.living.events.registry import register_event_source
from cq.data.living.model import TableFetchResult
from cq.data.living.table_source import BaseTableSource
from cq.data.provider.bs_primitives import bs_fetch_rows_with_relogin, bs_session, parse_positive_float

ADJ_FACTOR_COLUMNS = ["symbol", "trade_date", "back_adj_factor"]
ADJ_FACTOR_SCHEMA: Dict[str, str] = {
    "symbol": "String",
    "trade_date": "String",
    "back_adj_factor": "Float64",
}


@register_event_source("baostock", "ashare.adj_factor.baostock.living", market="ashare", domain="adj_factor")
class BaostockAdjFactorSource(BaseTableSource):
    """
    Baostock 后复权因子采集源（全市场独立扫描，零跨源依赖）。
    每次拉取 1990-01-01 至今的全历史累计序列并覆盖写入平铺 data.parquet，不依赖旧盘面状态。
    """

    name = "baostock"
    default_timezone = "Asia/Shanghai"

    def __init__(self, config: Any = None, *, bs_module: Any = None, **kwargs: Any) -> None:
        super().__init__(config, **kwargs)
        self._bs = bs_module

    def _resolve_target_symbols(self) -> Optional[List[str]]:
        """返回显式配置的 ``symbols`` 列表；未配置时返回 ``None`` 表示执行全市场扫描。"""
        if self.config is not None:
            explicit = self.config.get("symbols")
            if isinstance(explicit, (list, tuple)) and explicit:
                return [str(s).strip() for s in explicit if s]
        return None

    def _fetch_sync(self, table: str, trade_date: str) -> Tuple[List[Dict[str, Any]], bool]:
        target_symbols = self._resolve_target_symbols()
        effective_start = "1990-01-01"

        dedup_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
        with bs_session(self._bs or bs) as bs_mod:
            if target_symbols is None:
                stock_rows = bs_fetch_rows_with_relogin(
                    bs_mod.query_all_stock,
                    day=trade_date,
                    bs_module=bs_mod,
                    should_stop=self.should_stop,
                    label=f"query_all_stock({trade_date})",
                )
                target_symbols = [
                    str(rec[0])
                    for rec in stock_rows
                    if rec and str(rec[0]).startswith(("sh.6", "sz.0", "sz.3", "bj."))
                ]

            total_symbols = len(target_symbols)
            for idx, sym in enumerate(target_symbols, start=1):
                if self.should_stop():
                    raise InterruptedError("Aborted Baostock adj_factor fetch due to stop signal")
                factor_rows = bs_fetch_rows_with_relogin(
                    bs_mod.query_adjust_factor,
                    code=sym,
                    start_date=effective_start,
                    end_date=trade_date,
                    bs_module=bs_mod,
                    should_stop=self.should_stop,
                    label=f"query_adjust_factor({sym})",
                )
                for rec in factor_rows:
                    # fields: code, dividOperateDate, foreAdjustFactor, backAdjustFactor, adjustFactor
                    if len(rec) < 4:
                        continue
                    val = parse_positive_float(rec[3])
                    if val is None:
                        continue
                    row = {
                        "symbol": str(rec[0]),
                        "trade_date": str(rec[1])[:10],
                        "back_adj_factor": val,
                    }
                    dedup_map[(row["symbol"], row["trade_date"])] = row
                self.report_progress(idx, total_symbols, sym, log_label="ashare.adj_factor.baostock.living")

        rows = list(dedup_map.values())
        return rows, False

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        rows, empty_is_valid = await asyncio.to_thread(self._fetch_sync, table, trade_date)
        cols, std_rows, std_schema = self._standardize_event_rows(
            list(ADJ_FACTOR_COLUMNS),
            rows,
            dict(ADJ_FACTOR_SCHEMA),
            fallback_trade_date=trade_date,
        )
        return TableFetchResult(
            columns=cols,
            rows=std_rows,
            source=self.name,
            trade_date=trade_date,
            schema=std_schema,
            empty_is_valid=empty_is_valid,
            overwrite=True,
        )
