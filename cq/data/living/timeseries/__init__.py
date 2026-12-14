"""Living 盘后定时时序表 (timeseries) 模块。"""

from cq.data.living.timeseries.eastmoney import EastMoneyDailyKlineSource
from cq.data.living.timeseries.qmt import QmtDailyKlineSource
from cq.data.living.timeseries.registry import (
    TimeseriesSourceKey,
    TimeseriesSourceRegistry,
    register_timeseries_source,
)
from cq.data.living.timeseries.sina import SinaDailyKlineSource

__all__ = [
    "EastMoneyDailyKlineSource",
    "QmtDailyKlineSource",
    "SinaDailyKlineSource",
    "TimeseriesSourceKey",
    "TimeseriesSourceRegistry",
    "register_timeseries_source",
]
