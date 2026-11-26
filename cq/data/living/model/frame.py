"""
cq/data/living/model/frame.py

Living 模块核心内存数据帧结构定义。
包含 A 股个股实时快照 (ashare.snapshot) 与指数实时快照 (aindex.snapshot) 强类型物理模型。
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple


@dataclass(slots=True)
class AShareSnapshotFrame:
    """
    A 股个股实时快照帧。
    物理对应存储表 ashare.snapshot，包含基础量价、五档盘口深度与涨跌停限制。
    """
    symbol: str
    timestamp: int            # UTC-0 毫秒时间戳
    datetime: str             # 对应市场时区挂钟时间字符串 (YYYY-MM-DD HH:MM:SS)
    date: str                 # 挂钟日期 (YYYY-MM-DD)
    time: str                 # 挂钟时间 (HH:MM:SS)
    price: float              # 当前最新成交价 / Close
    open: float               # 今日开盘价
    high: float               # 今日最高价
    low: float                # 今日最低价
    close: float              # 当前最新价 (与 price 一致)
    pre_close: float          # 昨收盘价
    volume: float             # 今日累计成交量 (手)
    amount: float             # 今日累计成交额 (元)
    bids: List[Tuple[float, float]] = field(default_factory=list)  # 买一至买五 [(price, volume), ...]
    asks: List[Tuple[float, float]] = field(default_factory=list)  # 卖一至卖五 [(price, volume), ...]
    high_limit: float = 0.0                                        # 今日涨停价
    low_limit: float = 0.0                                         # 今日跌停价

    def to_dict(self) -> Dict[str, Any]:
        """单次分配直接构造，1:1 对齐 ashare.snapshot 存储 Schema"""
        b = self.bids
        a = self.asks
        return {
            "symbol": self.symbol,
            "datetime": self.datetime,
            "timestamp": self.timestamp,
            "date": self.date,
            "time": self.time,
            "price": self.price,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "pre_close": self.pre_close,
            "volume": self.volume,
            "amount": self.amount,
            "bid1": b[0][0] if len(b) > 0 else 0.0,
            "bid_vol1": b[0][1] if len(b) > 0 else 0.0,
            "bid2": b[1][0] if len(b) > 1 else 0.0,
            "bid_vol2": b[1][1] if len(b) > 1 else 0.0,
            "bid3": b[2][0] if len(b) > 2 else 0.0,
            "bid_vol3": b[2][1] if len(b) > 2 else 0.0,
            "bid4": b[3][0] if len(b) > 3 else 0.0,
            "bid_vol4": b[3][1] if len(b) > 3 else 0.0,
            "bid5": b[4][0] if len(b) > 4 else 0.0,
            "bid_vol5": b[4][1] if len(b) > 4 else 0.0,
            "ask1": a[0][0] if len(a) > 0 else 0.0,
            "ask_vol1": a[0][1] if len(a) > 0 else 0.0,
            "ask2": a[1][0] if len(a) > 1 else 0.0,
            "ask_vol2": a[1][1] if len(a) > 1 else 0.0,
            "ask3": a[2][0] if len(a) > 2 else 0.0,
            "ask_vol3": a[2][1] if len(a) > 2 else 0.0,
            "ask4": a[3][0] if len(a) > 3 else 0.0,
            "ask_vol4": a[3][1] if len(a) > 3 else 0.0,
            "ask5": a[4][0] if len(a) > 4 else 0.0,
            "ask_vol5": a[4][1] if len(a) > 4 else 0.0,
            "high_limit": self.high_limit,
            "low_limit": self.low_limit,
        }


@dataclass(slots=True)
class AIndexSnapshotFrame:
    """
    A 股大盘与行业指数实时快照帧。
    物理对应存储表 aindex.snapshot，仅包含点位与市场总成交量额，无订单簿盘口与涨跌停限制。
    """
    symbol: str
    timestamp: int            # UTC-0 毫秒时间戳
    datetime: str             # 对应市场时区挂钟时间字符串 (YYYY-MM-DD HH:MM:SS)
    date: str                 # 挂钟日期 (YYYY-MM-DD)
    time: str                 # 挂钟时间 (HH:MM:SS)
    price: float              # 当前最新点位 / Close
    open: float               # 今日开盘点位
    high: float               # 今日最高点位
    low: float                # 今日最低点位
    close: float              # 当前最新点位 (与 price 一致)
    pre_close: float          # 昨收盘点位
    volume: float             # 今日累计成交量 (手)
    amount: float             # 今日累计成交额 (元)

    def to_dict(self) -> Dict[str, Any]:
        """单次分配直接构造，1:1 对齐 aindex.snapshot 存储 Schema"""
        return {
            "symbol": self.symbol,
            "datetime": self.datetime,
            "timestamp": self.timestamp,
            "date": self.date,
            "time": self.time,
            "price": self.price,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "pre_close": self.pre_close,
            "volume": self.volume,
            "amount": self.amount,
        }
