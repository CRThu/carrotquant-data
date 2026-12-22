"""东财维度映射表 (fields) 采集实现。"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from cq.data.living.fields.registry import register_field_source
from cq.data.living.table_source import EastMoneyScheduledBase
from cq.data.provider.em_primitives import BOARD_CONS_SCHEMA, fetch_all_board_cons_rows


@register_field_source("eastmoney", "ashare.concept.eastmoney.living", market="ashare", domain="concept")
class EastMoneyConceptSource(EastMoneyScheduledBase):
    """东财概念板块成分股采集源。"""

    _table_schema = BOARD_CONS_SCHEMA

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        return fetch_all_board_cons_rows(
            "concept",
            should_stop=self.should_stop,
            on_progress=lambda done, total, detail: self.report_progress(
                done, total, detail, log_label="ashare.concept.eastmoney.living"
            ),
        )


@register_field_source("eastmoney", "ashare.industry.eastmoney.living", market="ashare", domain="industry")
class EastMoneyIndustrySource(EastMoneyScheduledBase):
    """东财行业板块成分股采集源。"""

    _table_schema = BOARD_CONS_SCHEMA

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        return fetch_all_board_cons_rows(
            "industry",
            should_stop=self.should_stop,
            on_progress=lambda done, total, detail: self.report_progress(
                done, total, detail, log_label="ashare.industry.eastmoney.living"
            ),
        )
