"""东财强时效事件表 (events) 采集实现。"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from cq.data.living.events.registry import register_event_source
from cq.data.living.table_source import EastMoneyScheduledBase
from cq.data.provider.em_primitives import (
    EM_POST_CLOSE_SHIFT_HOURS,
    INST_SCHEMA,
    LHB_SCHEMA,
    XDXR_SCHEMA,
    fetch_inst_trade_rows,
    fetch_lhb_rows,
    fetch_xdxr_rows,
)


class _EastMoneyEventBase(EastMoneyScheduledBase):
    """东财 A 股事件表基类：默认 Asia/Shanghai 时区并在出口统一清洗 trade_date 为双时间轴。"""

    default_timezone = "Asia/Shanghai"
    _standardize_trade_date = True


@register_event_source("eastmoney", "ashare.dragon_tiger.eastmoney.living", market="ashare", domain="dragon_tiger")
class EastMoneyDragonTigerSource(_EastMoneyEventBase):
    """东财龙虎榜每日明细采集源（盘后保守对齐至 18:00:00+08:00，与离线表一致）。"""

    close_shift_hours = EM_POST_CLOSE_SHIFT_HOURS
    _table_schema = LHB_SCHEMA

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        return fetch_lhb_rows(trade_date, trade_date)


@register_event_source("eastmoney", "ashare.inst_trade.eastmoney.living", market="ashare", domain="inst_trade")
class EastMoneyInstTradeSource(_EastMoneyEventBase):
    """东财机构买卖每日统计采集源（盘后保守对齐至 18:00:00+08:00，与离线表一致）。"""

    close_shift_hours = EM_POST_CLOSE_SHIFT_HOURS
    _table_schema = INST_SCHEMA

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        return fetch_inst_trade_rows(trade_date, trade_date)


@register_event_source("eastmoney", "ashare.xdxr.eastmoney.living", market="ashare", domain="xdxr")
class EastMoneyXdxrSource(_EastMoneyEventBase):
    """东财分红送转/除权除息每日明细采集源（RPT_SHAREBONUS_DET）。"""

    _table_schema = XDXR_SCHEMA
    _empty_is_valid = True

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        return fetch_xdxr_rows(trade_date, trade_date)
