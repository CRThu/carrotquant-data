"""国金大 QMT (qmt-gateway) 离线数据源驱动实现。

经由 qmt-gateway REST API（只读 QUOTE_KEY）拉取多周期历史 K 线、L1 Tick 快照 (tick)、
复权因子、除权明细与板块成分映射。

实机验证物理约束与有效回溯边界（国金证券大 QMT 2.1.19.0，截至 2026-12-15）：
  - 1d   : 全历史（上市首日至今，例如 sh.600000 1999-11-10 ~ 至今），单股下载 ~180ms
  - 1m   : 滚动近 1 年（例如 2025-12-12 ~ 2026-12-14），每日 241 根 (09:30~15:00)，单股下载 ~1.0s
  - tick : 滚动近 1 个自然月（约 30 天），含集合竞价 (09:15:01~15:30:27) 原样落盘；
           强制按自然日（1 天）切片拉取并显式限定 fields，防止单次多日大包阻塞大 QMT 主线程
  - 除权 : 全历史，单股 get_divid_factors ~1-6ms，全市场 ~25s；无需重启 QMT 客户端即可接收当日新增除权因子。
           盘前更新窗口（2026-12-15 实测）：08:30~08:45 完成盘前切日（get_trading_dates 与 PreClose 同步切换）；
           切日前调用 download_history_data 无效，切日后对单只哨兵股（默认 sh.600000）执行一次
           download_history_data(period="1d")（~15ms）即可触发沪/深/北全市场除权缓存即时同步落盘。
           按 timestamp 升序累乘 dr 得到的 back_adj_factor 6 位小数精确对齐 QMT back_ratio/none
  - 板块 : 无需 download_history_data，直接查询即可（全量 2,784 个展平板块）

量纲与时间戳契约：
  - QMT get_market_data 返回的个股与指数 volume（含 tick 五档 bidVol/askVol）单位均为「手」，
    本驱动清洗层统一 × 100 转为「股」；
  - QMT 1d 与除权事件时间统一对齐至当日收盘 15:00:00+08:00；
  - 读取强制传 fill_data=False，严禁将本地未下载日期静默填充为假停牌行；
  - 前收盘价列名严格对齐全仓 SSOT 为 `preclose`（确保 DataAdjuster 动态后复权同步生效）。

支持的 table_id：
  - ashare.kline.1d.raw.qmt  (TS) A股个股日线 (不复权)
  - ashare.kline.1m.raw.qmt  (TS) A股个股1分钟线 (不复权)
  - ashare.tick.raw.qmt      (TS) A股个股 Tick 快照 (按交易日切片、按日分区，含五档 + 成交笔数/状态码/trade_phase 交易阶段码)
  - aindex.kline.1d.raw.qmt  (TS) 指数日线 (不复权)
  - aindex.kline.1m.raw.qmt  (TS) 指数1分钟线 (不复权)
  - aindex.tick.raw.qmt      (TS) 指数 Tick 快照 (按日切片、按日分区，无五档，含成交笔数/状态码)
  - ashare.adj_factor.qmt    (EV) QMT 累计后复权因子（标准 4 列，可直接驱动 DataAdjuster）
  - ashare.xdxr.qmt          (EV) QMT 原始除权除息明细（10 列，含单次 dr）
  - ashare.sector.qmt        (FL) QMT 独立板块成分股映射（与东财 industry/concept 隔离）
  - ashare.basic.qmt         (FL) QMT A股标的基础信息（跨源基准 6 列 + QMT 静态/缓变合约属性）
  - aindex.basic.qmt         (FL) QMT 指数标的基础信息（跨源基准 6 列 + QMT 静态/缓变合约属性）
"""

from __future__ import annotations

import math
import threading
import time
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

import polars as pl

from cq.data.logger import get_logger
from cq.data.provider.base import BaseProvider
from cq.data.provider.provider_manager import ProviderManager, register_provider, register_table
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_DIVID_REFRESH_TTL_SECONDS,
    DEFAULT_QMT_DIVID_SENTINEL_SYMBOL,
    DEFAULT_QMT_GATEWAY_URL,
    DEFAULT_QMT_MAX_RETRIES,
    DEFAULT_QMT_TIMEOUT_SECONDS,
    QMT_AINDEX_UNIVERSE_SECTORS,
    QMT_ASHARE_UNIVERSE_SECTOR,
    QmtChannelUnavailableError,
    QmtGatewayError,
    QmtRestClient,
    compute_qmt_divid_rows,
    filter_public_sectors,
    format_qmt_compact_date,
)
from cq.data.utils.time_utils import align_to_day_end, parse_date_to_ts, ts_to_iso

logger = get_logger(__name__)

_SHANGHAI_TZ = "Asia/Shanghai"
_CLOSE_SHIFT_MS = 15 * 3600 * 1000
_VOLUME_HAND_TO_SHARE = 100.0

_KLINE_REQUEST_FIELDS = (
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "preClose",
    "suspendFlag",
)

_ASHARE_TICK_REQUEST_FIELDS = (
    "time",
    "lastPrice",
    "open",
    "high",
    "low",
    "lastClose",
    "volume",
    "amount",
    "bidPrice",
    "bidVol",
    "askPrice",
    "askVol",
    "transactionNum",
    "stockStatus",
    "openInt",
)

_AINDEX_TICK_REQUEST_FIELDS = (
    "time",
    "lastPrice",
    "open",
    "high",
    "low",
    "lastClose",
    "volume",
    "amount",
    "transactionNum",
    "stockStatus",
)

_EMPTY_KLINE_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
    "preclose": pl.Float64,
    "suspend_flag": pl.Int64,
}

_EMPTY_ASHARE_TICK_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "price": pl.Float64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "preclose": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
    "bid1": pl.Float64,
    "bid_vol1": pl.Float64,
    "bid2": pl.Float64,
    "bid_vol2": pl.Float64,
    "bid3": pl.Float64,
    "bid_vol3": pl.Float64,
    "bid4": pl.Float64,
    "bid_vol4": pl.Float64,
    "bid5": pl.Float64,
    "bid_vol5": pl.Float64,
    "ask1": pl.Float64,
    "ask_vol1": pl.Float64,
    "ask2": pl.Float64,
    "ask_vol2": pl.Float64,
    "ask3": pl.Float64,
    "ask_vol3": pl.Float64,
    "ask4": pl.Float64,
    "ask_vol4": pl.Float64,
    "ask5": pl.Float64,
    "ask_vol5": pl.Float64,
    "transaction_num": pl.Int64,
    "stock_status": pl.Int64,
    "trade_phase": pl.Int64,
}

_EMPTY_AINDEX_TICK_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "price": pl.Float64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "preclose": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
    "transaction_num": pl.Int64,
    "stock_status": pl.Int64,
}

_EMPTY_ADJ_FACTOR_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "back_adj_factor": pl.Float64,
}

_EMPTY_XDXR_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "interest": pl.Float64,
    "stock_bonus": pl.Float64,
    "stock_gift": pl.Float64,
    "allot_num": pl.Float64,
    "allot_price": pl.Float64,
    "gugai": pl.Float64,
    "dr": pl.Float64,
}

_EMPTY_SECTOR_SCHEMA: Dict[str, Any] = {
    "sector_path": pl.String,
    "sector_name": pl.String,
    "symbol": pl.String,
}

# QMT 标的基础信息表：跨源基准 6 列 + QMT 实机有效静态/缓变属性（剔除全空期货字段与日频涨跌停/昨收）
_EMPTY_BASIC_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "name": pl.String,
    "exchange": pl.String,
    "list_date": pl.String,
    "delist_date": pl.String,
    "status": pl.String,
    "price_tick": pl.Float64,
    "total_share": pl.Float64,
    "float_share": pl.Float64,
    "instrument_status": pl.Int64,
}


def _empty_kline_df() -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)


def _empty_tick_df(*, is_index: bool) -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_AINDEX_TICK_SCHEMA if is_index else _EMPTY_ASHARE_TICK_SCHEMA)


def _empty_adj_factor_df() -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_ADJ_FACTOR_SCHEMA)


def _empty_xdxr_df() -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_XDXR_SCHEMA)


def _empty_sector_df() -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_SECTOR_SCHEMA)


def _empty_basic_df() -> pl.DataFrame:
    return pl.DataFrame(schema=_EMPTY_BASIC_SCHEMA)


def _opt_str(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    return cleaned if cleaned else None


def _opt_float(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _opt_int(raw: Any) -> Optional[int]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        fval = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fval):
        return None
    return int(fval)


def _normalize_qmt_basic_date(raw: Any) -> Optional[str]:
    """
    将 QMT 合约日期字段（OpenDate / ExpireDate，如 19991110 / 0 / 99999999）归一化为 YYYY-MM-DD 或 None。
    统一过滤 < 19900101 与 >= 99990101 的无效哨兵值：
      - OpenDate 官方发行占位枚举：19700101(新股)/19700102(老股东增发)/19700103(新债)/19700104(可转债)/19700105(配股)/19700106(配号) 及 0；
      - ExpireDate 无到期/未退市哨兵：0、99999999 及国金大 QMT 科创板实测哨兵值 10011011。
    """
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        if not math.isfinite(float(raw)) or int(raw) <= 0:
            return None
        s = str(int(raw))
    else:
        s = str(raw).strip()
    if not s or set(s) == {"0"}:
        return None
    compact = s.replace("-", "")
    if len(compact) != 8 or not compact.isdigit():
        return None
    num = int(compact)
    if num < 19900101 or num >= 99990101:
        return None
    try:
        parsed = date(int(compact[:4]), int(compact[4:6]), int(compact[6:8]))
    except ValueError:
        return None
    return parsed.isoformat()


def _date_to_qmt_bound(date_str: str, *, is_end: bool, is_intraday: bool) -> str:
    """将 YYYY-MM-DD 转为 QMT 入参格式；日内周期的 end_time 补全 235959 以覆盖当日全天。"""
    compact = format_qmt_compact_date(date_str)
    if is_intraday and is_end:
        return f"{compact}235959"
    return compact


def _iter_calendar_days(start_date: str, end_date: str) -> List[str]:
    """按自然日逐日展开 [start_date, end_date]（闭区间），供 tick 单日切片拉取使用。"""
    d_start = date.fromisoformat(start_date)
    d_end = date.fromisoformat(end_date)
    if d_end < d_start:
        return []
    days: List[str] = []
    cur = d_start
    while cur <= d_end:
        days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _extract_depth_columns(
    raw_prices: Any,
    raw_vols: Any,
    n: int,
    *,
    prefix: str,
    symbol: str,
) -> Dict[str, List[float]]:
    """将 QMT tick 的五档嵌套列表展开为平铺列，并将盘口量由手换算为股。"""
    if raw_prices is not None and (not isinstance(raw_prices, list) or len(raw_prices) != n):
        raise ValueError(
            f"[QMT] Malformed tick payload for {symbol}: '{prefix}Price' length mismatch (expected {n})."
        )
    if raw_vols is not None and (not isinstance(raw_vols, list) or len(raw_vols) != n):
        raise ValueError(
            f"[QMT] Malformed tick payload for {symbol}: '{prefix}Vol' length mismatch (expected {n})."
        )

    cols: Dict[str, List[float]] = {}
    for lvl in range(1, 6):
        cols[f"{prefix}{lvl}"] = [0.0] * n
        cols[f"{prefix}_vol{lvl}"] = [0.0] * n

    if raw_prices is None or raw_vols is None:
        return cols

    for idx in range(n):
        p_row = raw_prices[idx]
        v_row = raw_vols[idx]
        if p_row is None or v_row is None:
            continue
        if not isinstance(p_row, (list, tuple)) or not isinstance(v_row, (list, tuple)):
            raise ValueError(
                f"[QMT] Malformed tick depth at index {idx} for {symbol}: "
                f"expected list/tuple, got ({type(p_row).__name__}, {type(v_row).__name__})."
            )
        for lvl_idx in range(min(5, len(p_row), len(v_row))):
            px = p_row[lvl_idx]
            vol = v_row[lvl_idx]
            cols[f"{prefix}{lvl_idx + 1}"][idx] = float(px) if px is not None else 0.0
            cols[f"{prefix}_vol{lvl_idx + 1}"][idx] = (
                float(vol) * _VOLUME_HAND_TO_SHARE if vol is not None else 0.0
            )
    return cols


@register_provider(
    "qmt",
    name="QMT (qmt-gateway)",
    timezone=_SHANGHAI_TZ,
    description="国金大 QMT REST 网关多周期历史 K 线、L1 Tick 快照、复权因子与独立板块数据源",
)
@register_table(
    "ashare.kline.1d.raw",
    category="timeseries",
    market="ashare",
    domain="kline",
    freq="1d",
    adj="raw",
    name="A股日线 (QMT 不复权)",
    description="QMT 历史日线数据（上市至今，volume 已换算为股）",
)
@register_table(
    "ashare.kline.1m.raw",
    category="timeseries",
    market="ashare",
    domain="kline",
    freq="1m",
    adj="raw",
    name="A股1分钟 (QMT 不复权)",
    description="QMT 1 分钟线数据（滚动近 1 年，每日 241 根，volume 已换算为股）",
)
@register_table(
    "ashare.tick.raw",
    category="timeseries",
    market="ashare",
    domain="tick",
    freq="tick",
    adj="raw",
    name="A股 Tick 快照 (QMT)",
    description="QMT 历史 L1 Tick 快照（滚动近 1 月，按交易日切片与按日分区，含五档与成交笔数/状态码/trade_phase 交易阶段码，volume 已换算为股）",
)
@register_table(
    "aindex.kline.1d.raw",
    category="timeseries",
    market="aindex",
    domain="kline",
    freq="1d",
    adj="raw",
    name="指数日线 (QMT 不复权)",
    description="QMT 指数历史日线数据（上市至今，volume 已换算为股）",
)
@register_table(
    "aindex.kline.1m.raw",
    category="timeseries",
    market="aindex",
    domain="kline",
    freq="1m",
    adj="raw",
    name="指数1分钟 (QMT 不复权)",
    description="QMT 指数 1 分钟线数据（滚动近 1 年，volume 已换算为股）",
)
@register_table(
    "aindex.tick.raw",
    category="timeseries",
    market="aindex",
    domain="tick",
    freq="tick",
    adj="raw",
    name="指数 Tick 快照 (QMT)",
    description="QMT 指数历史 L1 Tick 快照（滚动近 1 月，按日切片与按日分区，无五档，volume 已换算为股）",
)
@register_table(
    "ashare.adj_factor",
    category="events",
    sort_keys=("timestamp",),
    market="ashare",
    domain="adj_factor",
    name="A股后复权因子 (QMT)",
    description="基于 QMT get_divid_factors 沿时间轴累乘 dr 生成的标准 4 列累计后复权因子",
)
@register_table(
    "ashare.xdxr",
    category="events",
    sort_keys=("timestamp",),
    market="ashare",
    domain="xdxr",
    name="A股除权除息明细 (QMT)",
    description="QMT 原始除权除息事件明细（10 列，含分红/送转/配股/股改与单次 dr）",
)
@register_table(
    "ashare.sector",
    category="fields",
    sort_keys=("sector_path", "sector_name", "symbol"),
    market="ashare",
    domain="sector",
    name="QMT 板块成分",
    description="QMT 独立板块路径与成分股映射（与东财 industry/concept 物理隔离）",
)
@register_table(
    "ashare.basic",
    category="fields",
    sort_keys=("symbol",),
    market="ashare",
    domain="basic",
    name="A股标的基础信息 (QMT)",
    description="QMT 沪深京 A 股个股静态/缓变基础属性（名称、上市/退市日、股本与交易参数）",
)
@register_table(
    "aindex.basic",
    category="fields",
    sort_keys=("symbol",),
    market="aindex",
    domain="basic",
    name="指数标的基础信息 (QMT)",
    description="QMT 沪深京指数静态/缓变基础属性（名称、基日/上市日与交易参数）",
)
class QmtProvider(BaseProvider):
    """国金大 QMT 离线数据源驱动，经由 qmt-gateway REST API 拉取数据。"""

    def __init__(
        self,
        url: str = DEFAULT_QMT_GATEWAY_URL,
        token: str = "",
        timeout: float = DEFAULT_QMT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_QMT_MAX_RETRIES,
        download_before_read: bool = True,
        *,
        divid_refresh_ttl: float = DEFAULT_QMT_DIVID_REFRESH_TTL_SECONDS,
        client: Optional[QmtRestClient] = None,
    ) -> None:
        self._download_before_read = bool(download_before_read)
        self._divid_refresh_ttl = max(0.0, float(divid_refresh_ttl))
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else QmtRestClient(
                url=url,
                token=token,
                timeout=timeout,
                max_retries=max_retries,
            )
        )
        self._sector_lock = threading.Lock()
        self._sector_cache: Optional[Dict[str, str]] = None
        self._trading_dates_lock = threading.Lock()
        self._trading_dates_cache: Dict[Tuple[str, str], List[str]] = {}
        self._divid_refresh_lock = threading.Lock()
        self._divid_refreshed_at: Dict[str, float] = {}
        # 网关返回 503（未配置 QMT_GATEWAY_DATADIR）时在当前实例内跳过后续清理，避免重复无效请求与刷屏告警
        self._cache_clear_disabled = False

    def close(self) -> None:
        """释放内部自建的 QmtRestClient。"""
        if self._owns_client:
            self._client.close()

    def on_batch_written(self, table_id: str, symbols: Sequence[str]) -> None:
        """每批处理结束后最佳努力清理大 QMT 本地对应周期缓存，失败仅告警绝不阻断同步主流程。"""
        if not self._download_before_read or not symbols or self._cache_clear_disabled:
            return

        attrs = ProviderManager.get_table_attrs(table_id)
        domain = attrs.get("domain", "")
        if domain == "tick":
            period = "tick"
        elif domain == "kline":
            freq = attrs.get("freq", "")
            if freq not in ("1d", "1m", "5m"):
                return
            period = freq
        else:
            return

        try:
            res = self._client.clear_cache(symbols, period=period)
        except QmtChannelUnavailableError as exc:
            self._cache_clear_disabled = True
            logger.warning(
                f"[QMT] 网关未启用本地缓存清理（后续批次自动跳过，不影响同步）({table_id}, period={period}): {exc}"
            )
            return
        except QmtGatewayError as exc:
            logger.warning(
                f"[QMT] 本批缓存清理失败，已跳过继续同步 ({table_id}, period={period}, symbols={len(symbols)}): {exc}"
            )
            return

        locked = res.get("locked_symbols") or []
        deleted_files = res.get("deleted_files", 0)
        logger.debug(
            f"[QMT] Cleared local cache for {table_id} (period={period}, "
            f"symbols={len(symbols)}, deleted_files={deleted_files}, locked={len(locked)})"
        )
        if locked:
            logger.warning(
                f"[QMT] 部分标的缓存文件被进程占用未删除 ({table_id}, period={period}, locked={len(locked)}): "
                f"{locked[:5]}"
            )

    def _load_public_sectors(self, *, refresh: bool = False) -> Dict[str, str]:
        """拉取并缓存排除个人/杂项根节点后的 QMT 公共板块字典 {sector_path: sector_name}。"""
        with self._sector_lock:
            if self._sector_cache is not None and not refresh:
                return dict(self._sector_cache)
            raw_sectors = self._client.get_sector_list()
            filtered = dict(filter_public_sectors(raw_sectors))
            self._sector_cache = filtered
            return dict(filtered)

    def get_all_symbols(self, table_id: str) -> List[str]:
        """发现全量代码：证券表返回标准证券代码列表，ashare.sector.qmt 返回公共板块路径列表。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by QmtProvider.")

        attrs = ProviderManager.get_table_attrs(table_id)
        domain = attrs.get("domain", "")
        market = attrs.get("market", "")

        if domain == "sector":
            sectors = self._load_public_sectors(refresh=True)
            paths = sorted(sectors.keys())
            logger.info(f"[QMT] Discovered {len(paths)} public sectors for {table_id}")
            return paths

        if market == "ashare":
            symbols = sorted(set(self._client.get_stock_list_in_sector(QMT_ASHARE_UNIVERSE_SECTOR)))
            logger.info(f"[QMT] Discovered {len(symbols)} ashare symbols for {table_id}")
            return symbols

        if market == "aindex":
            merged: set[str] = set()
            for sec_name in QMT_AINDEX_UNIVERSE_SECTORS:
                merged.update(self._client.get_stock_list_in_sector(sec_name))
            symbols = sorted(merged)
            logger.info(f"[QMT] Discovered {len(symbols)} aindex symbols for {table_id}")
            return symbols

        raise ValueError(f"Unsupported market '{market}' for table '{table_id}' in QmtProvider.")

    def fetch(
        self,
        table_id: str,
        symbol: str,
        start_date: Any,
        end_date: Any,
        **kwargs: Any,
    ) -> pl.DataFrame:
        """按表规格路由至 K 线、Tick 快照、复权/除权或板块成分拉取。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by QmtProvider.")

        attrs = ProviderManager.get_table_attrs(table_id)
        domain = attrs.get("domain", "")
        market = attrs.get("market", "")

        if domain == "sector":
            return self._fetch_sector(symbol)

        if domain == "basic":
            return self._fetch_basic(symbol)

        start_str, end_str = self._normalize_fetch_dates(table_id, start_date, end_date)
        download_override = kwargs.get("download_before_read")
        should_download = (
            self._download_before_read
            if download_override is None
            else bool(download_override)
        )

        if domain == "kline":
            freq = attrs.get("freq", "")
            if freq not in ("1d", "1m"):
                raise ValueError(f"Unsupported kline freq '{freq}' for table '{table_id}'.")
            return self._fetch_kline(
                table_id=table_id,
                symbol=symbol,
                freq=freq,
                start_date=start_str,
                end_date=end_str,
                download_before_read=should_download,
            )

        if domain == "tick":
            return self._fetch_tick(
                table_id=table_id,
                symbol=symbol,
                is_index=(market == "aindex"),
                start_date=start_str,
                end_date=end_str,
                download_before_read=should_download,
            )

        if domain in ("adj_factor", "xdxr"):
            return self._fetch_divid(
                table_id=table_id,
                symbol=symbol,
                domain=domain,
                start_date=start_str,
                end_date=end_str,
                download_before_read=should_download,
            )

        raise ValueError(f"Unsupported domain '{domain}' for table '{table_id}' in QmtProvider.")

    def _fetch_sector(self, sector_path: str) -> pl.DataFrame:
        """按板块路径拉取成分股映射，返回 (sector_path, sector_name, symbol)。"""
        sectors = self._load_public_sectors(refresh=False)
        sector_name = sectors.get(sector_path)
        if sector_name is None:
            sectors = self._load_public_sectors(refresh=True)
            sector_name = sectors.get(sector_path)
        if sector_name is None:
            raise ValueError(f"Unknown QMT sector_path: '{sector_path}'")

        symbols = sorted(set(self._client.get_stock_list_in_sector(sector_name)))
        if not symbols:
            return _empty_sector_df()

        return pl.DataFrame(
            {
                "sector_path": [sector_path] * len(symbols),
                "sector_name": [sector_name] * len(symbols),
                "symbol": symbols,
            },
            schema=_EMPTY_SECTOR_SCHEMA,
        )

    def _fetch_basic(self, symbol: str) -> pl.DataFrame:
        """拉取单标的 QMT 合约静态/缓变基础信息，归一化为跨源基准列 + QMT 静态扩展列。"""
        detail = self._client.get_instrument_detail(symbol)
        if not detail:
            return _empty_basic_df()

        norm_symbol = str(symbol).strip().lower()
        prefix_exchange = (norm_symbol.split(".", 1)[0].strip().upper() or None) if "." in norm_symbol else None
        exchange = _opt_str(detail.get("ExchangeID"))
        exchange = exchange.upper() if exchange else prefix_exchange

        list_date = _normalize_qmt_basic_date(detail.get("OpenDate"))
        delist_date = _normalize_qmt_basic_date(detail.get("ExpireDate"))
        status = "0" if delist_date is not None else "1"

        return pl.DataFrame(
            {
                "symbol": [norm_symbol],
                "name": [_opt_str(detail.get("InstrumentName"))],
                "exchange": [exchange],
                "list_date": [list_date],
                "delist_date": [delist_date],
                "status": [status],
                "price_tick": [_opt_float(detail.get("PriceTick"))],
                "total_share": [_opt_float(detail.get("TotalVolume"))],
                "float_share": [_opt_float(detail.get("FloatVolume"))],
                "instrument_status": [_opt_int(detail.get("InstrumentStatus"))],
            },
            schema=_EMPTY_BASIC_SCHEMA,
        )

    def _ensure_divid_cache_fresh(self, *, end_date: str) -> None:
        """在 TTL 窗口内按目标截止日仅执行 1 次单股哨兵 1d 下载（~15ms），触发 QMT 全市场除权缓存同步落盘。"""
        compact_end = _date_to_qmt_bound(end_date, is_end=False, is_intraday=False)
        with self._divid_refresh_lock:
            now_mono = time.monotonic()
            last_ts = self._divid_refreshed_at.get(compact_end)
            if last_ts is not None and (now_mono - last_ts) < self._divid_refresh_ttl:
                return
            self._client.download_history_data(
                DEFAULT_QMT_DIVID_SENTINEL_SYMBOL,
                period="1d",
                start_time=compact_end,
                end_time=compact_end,
            )
            self._divid_refreshed_at[compact_end] = time.monotonic()

    def _fetch_divid(
        self,
        *,
        table_id: str,
        symbol: str,
        domain: str,
        start_date: str,
        end_date: str,
        download_before_read: bool,
    ) -> pl.DataFrame:
        """拉取全历史除权因子并先累乘计算 back_adj_factor，再按目标时间窗口裁剪。"""
        tz = self.get_table_timezone(table_id)
        if download_before_read:
            self._ensure_divid_cache_fresh(end_date=end_date)
        factors = self._client.get_divid_factors(symbol)
        adj_rows, xdxr_rows = compute_qmt_divid_rows(symbol, factors, tz=tz)

        if domain == "adj_factor":
            if not adj_rows:
                return _empty_adj_factor_df()
            df = pl.DataFrame(adj_rows, schema=_EMPTY_ADJ_FACTOR_SCHEMA, strict=False)
        else:
            if not xdxr_rows:
                return _empty_xdxr_df()
            df = pl.DataFrame(xdxr_rows, schema=_EMPTY_XDXR_SCHEMA, strict=False)

        start_ms = parse_date_to_ts(start_date, source_tz=tz)
        end_ms = align_to_day_end(parse_date_to_ts(end_date, source_tz=tz), display_tz=tz)
        return df.filter((pl.col("timestamp") >= start_ms) & (pl.col("timestamp") <= end_ms)).sort("timestamp")

    def _fetch_kline(
        self,
        *,
        table_id: str,
        symbol: str,
        freq: str,
        start_date: str,
        end_date: str,
        download_before_read: bool,
    ) -> pl.DataFrame:
        """下载（可选）并读取单标的 K 线，完成时间戳对齐、手→股换算与区间裁剪。"""
        is_intraday = freq == "1m"
        qmt_start = _date_to_qmt_bound(start_date, is_end=False, is_intraday=is_intraday)
        qmt_end = _date_to_qmt_bound(end_date, is_end=True, is_intraday=is_intraday)

        if download_before_read:
            self._client.download_history_data(
                symbol,
                period=freq,
                start_time=qmt_start,
                end_time=qmt_end,
            )

        resp = self._client.get_market_data(
            [symbol],
            period=freq,
            fields=_KLINE_REQUEST_FIELDS,
            start_time=qmt_start,
            end_time=qmt_end,
            count=-1,
            dividend_type="none",
            fill_data=False,
        )
        raw_sym = self._extract_symbol_payload(resp, symbol, freq)
        if raw_sym is None:
            return _empty_kline_df()

        times = raw_sym.get("time")
        if times is None:
            return _empty_kline_df()
        if not isinstance(times, list):
            raise ValueError(
                f"[QMT] Malformed kline payload for {symbol} ({freq}): "
                f"'time' must be list, got {type(times).__name__}."
            )
        if not times:
            return _empty_kline_df()

        n = len(times)
        for col_key in ("open", "high", "low", "close", "volume", "amount"):
            col_vals = raw_sym.get(col_key)
            if not isinstance(col_vals, list) or len(col_vals) != n:
                raise ValueError(
                    f"[QMT] Malformed kline payload for {symbol} ({freq}): "
                    f"column '{col_key}' length mismatch (expected {n})."
                )

        pre_close_vals = self._extract_optional_list(raw_sym, "preClose", n, symbol=symbol, label=freq)
        suspend_vals = self._extract_optional_list(raw_sym, "suspendFlag", n, symbol=symbol, label=freq)

        tz = self.get_table_timezone(table_id)
        shift_ms = _CLOSE_SHIFT_MS if freq == "1d" else 0
        timestamps, datetimes = self._parse_timestamps(times, shift_ms=shift_ms, tz=tz, symbol=symbol, label=freq)

        df = pl.DataFrame(
            {
                "symbol": [symbol] * n,
                "datetime": datetimes,
                "timestamp": timestamps,
                "open": raw_sym["open"],
                "high": raw_sym["high"],
                "low": raw_sym["low"],
                "close": raw_sym["close"],
                "volume": raw_sym["volume"],
                "amount": raw_sym["amount"],
                "preclose": pre_close_vals,
                "suspend_flag": suspend_vals,
            },
            schema=_EMPTY_KLINE_SCHEMA,
            strict=False,
        )

        start_ms = parse_date_to_ts(start_date, source_tz=tz)
        end_ms = align_to_day_end(parse_date_to_ts(end_date, source_tz=tz), display_tz=tz)
        return (
            df.with_columns(
                (pl.col("volume") * _VOLUME_HAND_TO_SHARE).alias("volume"),
            )
            .filter((pl.col("timestamp") >= start_ms) & (pl.col("timestamp") <= end_ms))
            .sort("timestamp")
        )

    def _resolve_tick_days(self, start_date: str, end_date: str) -> List[str]:
        """解析 tick 单日切片日期列表：单日直查，多日通过官方交易日历过滤非交易日（区间级缓存复用）。"""
        cal_days = _iter_calendar_days(start_date, end_date)
        if len(cal_days) <= 1:
            return cal_days

        start_compact = start_date.replace("-", "").strip()
        end_compact = end_date.replace("-", "").strip()
        cache_key = (start_compact, end_compact)
        with self._trading_dates_lock:
            cached = self._trading_dates_cache.get(cache_key)
            if cached is not None:
                return list(cached)

        raw_dates = self._client.get_trading_dates(
            market="SH",
            start_date=start_compact,
            end_date=end_compact,
        )
        trading_days = sorted(
            f"{d[:4]}-{d[4:6]}-{d[6:8]}"
            for d in raw_dates
            if len(d) == 8 and d.isdigit()
        )
        with self._trading_dates_lock:
            self._trading_dates_cache[cache_key] = trading_days
        return list(trading_days)

    def _fetch_tick(
        self,
        *,
        table_id: str,
        symbol: str,
        is_index: bool,
        start_date: str,
        end_date: str,
        download_before_read: bool,
    ) -> pl.DataFrame:
        """按交易日（单日）切片下载并读取历史 tick，避免单次多日大包或非交易日无效往返阻塞大 QMT 主线程。"""
        days = self._resolve_tick_days(start_date, end_date)
        if not days:
            return _empty_tick_df(is_index=is_index)

        tz = self.get_table_timezone(table_id)
        req_fields = _AINDEX_TICK_REQUEST_FIELDS if is_index else _ASHARE_TICK_REQUEST_FIELDS
        daily_frames: List[pl.DataFrame] = []

        for day_iso in days:
            qmt_start = _date_to_qmt_bound(day_iso, is_end=False, is_intraday=True)
            qmt_end = _date_to_qmt_bound(day_iso, is_end=True, is_intraday=True)
            if download_before_read:
                self._client.download_history_data(
                    symbol,
                    period="tick",
                    start_time=qmt_start,
                    end_time=qmt_end,
                )
            resp = self._client.get_market_data(
                [symbol],
                period="tick",
                fields=req_fields,
                start_time=qmt_start,
                end_time=qmt_end,
                count=-1,
                dividend_type="none",
                fill_data=False,
            )
            day_df = self._parse_tick_day_payload(resp, symbol=symbol, is_index=is_index, tz=tz)
            if not day_df.is_empty():
                daily_frames.append(day_df)

        if not daily_frames:
            return _empty_tick_df(is_index=is_index)

        combined = pl.concat(daily_frames, how="vertical") if len(daily_frames) > 1 else daily_frames[0]
        start_ms = parse_date_to_ts(start_date, source_tz=tz)
        end_ms = align_to_day_end(parse_date_to_ts(end_date, source_tz=tz), display_tz=tz)
        return (
            combined.filter((pl.col("timestamp") >= start_ms) & (pl.col("timestamp") <= end_ms))
            .unique(subset=["timestamp"], keep="last")
            .sort("timestamp")
        )

    def _parse_tick_day_payload(
        self,
        resp: Dict[str, Any],
        *,
        symbol: str,
        is_index: bool,
        tz: str,
    ) -> pl.DataFrame:
        raw_sym = self._extract_symbol_payload(resp, symbol, "tick")
        if raw_sym is None:
            return _empty_tick_df(is_index=is_index)

        times = raw_sym.get("time")
        if times is None:
            return _empty_tick_df(is_index=is_index)
        if not isinstance(times, list):
            raise ValueError(
                f"[QMT] Malformed tick payload for {symbol}: 'time' must be list, got {type(times).__name__}."
            )
        if not times:
            return _empty_tick_df(is_index=is_index)

        n = len(times)
        for col_key in ("lastPrice", "open", "high", "low", "volume", "amount"):
            col_vals = raw_sym.get(col_key)
            if not isinstance(col_vals, list) or len(col_vals) != n:
                raise ValueError(
                    f"[QMT] Malformed tick payload for {symbol}: column '{col_key}' length mismatch (expected {n})."
                )

        pre_close_vals = self._extract_optional_list(raw_sym, "lastClose", n, symbol=symbol, label="tick")
        tx_num_vals = self._extract_optional_list(raw_sym, "transactionNum", n, symbol=symbol, label="tick")
        status_vals = self._extract_optional_list(raw_sym, "stockStatus", n, symbol=symbol, label="tick")

        timestamps, datetimes = self._parse_timestamps(times, shift_ms=0, tz=tz, symbol=symbol, label="tick")
        price_vals = raw_sym["lastPrice"]

        data_dict: Dict[str, Any] = {
            "symbol": [symbol] * n,
            "datetime": datetimes,
            "timestamp": timestamps,
            "price": price_vals,
            "open": raw_sym["open"],
            "high": raw_sym["high"],
            "low": raw_sym["low"],
            "close": price_vals,
            "preclose": pre_close_vals,
            "volume": raw_sym["volume"],
            "amount": raw_sym["amount"],
        }

        if not is_index:
            data_dict.update(
                _extract_depth_columns(
                    raw_sym.get("bidPrice"),
                    raw_sym.get("bidVol"),
                    n,
                    prefix="bid",
                    symbol=symbol,
                )
            )
            data_dict.update(
                _extract_depth_columns(
                    raw_sym.get("askPrice"),
                    raw_sym.get("askVol"),
                    n,
                    prefix="ask",
                    symbol=symbol,
                )
            )

        data_dict["transaction_num"] = tx_num_vals
        data_dict["stock_status"] = status_vals
        if not is_index:
            # 大 QMT 历史个股 tick 将交易阶段状态码复存在 openInt（如 12 集合竞价 / 13 连续竞价 / 15 闭市），统一落盘为 trade_phase
            data_dict["trade_phase"] = self._extract_optional_list(
                raw_sym, "openInt", n, symbol=symbol, label="tick"
            )

        schema = _EMPTY_AINDEX_TICK_SCHEMA if is_index else _EMPTY_ASHARE_TICK_SCHEMA
        df = pl.DataFrame(data_dict, schema=schema, strict=False)
        return df.with_columns((pl.col("volume") * _VOLUME_HAND_TO_SHARE).alias("volume"))

    @staticmethod
    def _extract_symbol_payload(resp: Dict[str, Any], symbol: str, label: str) -> Optional[Dict[str, Any]]:
        data_map = resp.get("data")
        if not isinstance(data_map, dict):
            raise QmtGatewayError(
                f"[QMT] Invalid market-data payload for {symbol} ({label}): "
                f"'data' field must be dict, got {type(data_map).__name__}."
            )
        raw_sym = data_map.get(symbol)
        if raw_sym is None:
            return None
        if not isinstance(raw_sym, dict):
            raise QmtGatewayError(
                f"[QMT] Invalid symbol payload for {symbol} ({label}): "
                f"expected dict, got {type(raw_sym).__name__}."
            )
        return raw_sym

    @staticmethod
    def _extract_optional_list(
        raw_sym: Dict[str, Any],
        col_key: str,
        n: int,
        *,
        symbol: str,
        label: str,
    ) -> List[Any]:
        raw_vals = raw_sym.get(col_key)
        if raw_vals is None:
            return [None] * n
        if not isinstance(raw_vals, list) or len(raw_vals) != n:
            raise ValueError(
                f"[QMT] Malformed {label} payload for {symbol}: "
                f"optional column '{col_key}' length mismatch (expected {n})."
            )
        return raw_vals

    @staticmethod
    def _parse_timestamps(
        times: List[Any],
        *,
        shift_ms: int,
        tz: str,
        symbol: str,
        label: str,
    ) -> Tuple[List[int], List[str]]:
        timestamps: List[int] = []
        for idx, t in enumerate(times):
            if t is None or isinstance(t, bool):
                raise ValueError(f"[QMT] Invalid timestamp at index {idx} for {symbol} ({label}): {t!r}")
            try:
                timestamps.append(int(t) + shift_ms)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"[QMT] Invalid timestamp at index {idx} for {symbol} ({label}): {t!r}"
                ) from exc
        datetimes = [ts_to_iso(ts, display_tz=tz) for ts in timestamps]
        return timestamps, datetimes
