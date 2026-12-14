"""QMT 独立复权因子 (ashare.adj_factor.qmt) 与除权明细 (ashare.xdxr.qmt) 定时事件源。

物理隔离设计：
- 与 Baostock `ashare.adj_factor`、东财 `ashare.xdxr` 独立建表，杜绝不同复权锚点混写导致价格阶跃；
- 基于 QMT `get_divid_factors`（全市场 ~25s，支持盘前刷新），每次全量覆盖写入平铺 `data.parquet` (`overwrite=True`)。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.events.registry import register_event_source
from cq.data.living.model import TableFetchResult
from cq.data.living.provider.qmt import build_qmt_rest_client
from cq.data.living.table_source import BaseTableSource
from cq.data.provider.qmt_client import (
    QMT_ADJ_FACTOR_COLUMNS,
    QMT_ADJ_FACTOR_SCHEMA,
    QMT_ASHARE_UNIVERSE_SECTOR,
    QMT_XDXR_COLUMNS,
    QMT_XDXR_SCHEMA,
    AsyncQmtRestClient,
    compute_qmt_divid_rows,
)


class _QmtDividEventBaseSource(BaseTableSource):
    """QMT 除权除息/复权因子定时事件源公共内核。"""

    name = "qmt"
    default_timezone = "Asia/Shanghai"
    _output_kind: str = ""  # "adj_factor" | "xdxr"

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        rest_client: Optional[AsyncQmtRestClient] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(config=config, **kwargs)
        self._client, self._owns_client, _, _, _ = build_qmt_rest_client(
            config,
            rest_client=rest_client,
        )

    async def _resolve_symbols(self) -> List[str]:
        if self.config is not None:
            explicit = self.config.get("symbols")
            if isinstance(explicit, (list, tuple)) and explicit:
                return [str(s).strip() for s in explicit if str(s).strip()]

        if self._symbol_pool is not None:
            await self._symbol_pool.ensure_ready()
            pool_syms = list(self._symbol_pool.symbols)
            if pool_syms:
                return pool_syms

        return sorted(set(await self._client.get_stock_list_in_sector(QMT_ASHARE_UNIVERSE_SECTOR)))

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        tz = self.timezone
        symbols = await self._resolve_symbols()
        total = len(symbols)
        rows: List[Dict[str, Any]] = []

        for idx, sym in enumerate(symbols, start=1):
            if self.should_stop():
                raise InterruptedError(f"{self.__class__.__name__} aborted by stop signal")
            factors = await self._client.get_divid_factors(sym)
            adj_rows, xdxr_rows = compute_qmt_divid_rows(sym, factors, tz=tz)
            rows.extend(adj_rows if self._output_kind == "adj_factor" else xdxr_rows)
            self.report_progress(idx, total, sym, log_label=table)

        if self._output_kind == "adj_factor":
            cols = list(QMT_ADJ_FACTOR_COLUMNS)
            schema = dict(QMT_ADJ_FACTOR_SCHEMA)
        else:
            cols = list(QMT_XDXR_COLUMNS)
            schema = dict(QMT_XDXR_SCHEMA)

        return TableFetchResult(
            columns=cols,
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=schema,
            empty_is_valid=False,
            overwrite=True,
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.close()


@register_event_source("qmt", "ashare.adj_factor.qmt", market="ashare", domain="adj_factor")
class QmtAdjFactorEventSource(_QmtDividEventBaseSource):
    """QMT 独立后复权因子定时事件源（标准 4 列，overwrite=True 全量覆盖平铺存储）。"""

    _output_kind = "adj_factor"


@register_event_source("qmt", "ashare.xdxr.qmt", market="ashare", domain="xdxr")
class QmtXdxrEventSource(_QmtDividEventBaseSource):
    """QMT 独立除权除息原始明细定时事件源（10 列，overwrite=True 全量覆盖平铺存储）。"""

    _output_kind = "xdxr"
