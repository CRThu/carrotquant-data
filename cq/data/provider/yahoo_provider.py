"""Yahoo Finance 离线数据源驱动实现。

对接接口:
  - Chart API: https://query2.finance.yahoo.com/v8/finance/chart/{yahoo_symbol}

设计约束与防坑契约:
  - 严禁使用 range=max 参数（Yahoo 会将超长日线静默降采样为月/季线），统一采用显式
    period1 / period2 (Unix 秒) + interval=1d 拉取完整逐日 K 线；
  - Yahoo period2 为右开区间，请求时自动向后延伸 1 个自然日，拉取后严格按美东交易日
    [start_date, end_date] 闭区间过滤；
  - 统一通过 DataCleaner.standardize 将美东交易日对齐至当日 17:00:00 (America/New_York)，
    保守覆盖美股指数 (16:00 ET)、VIX (16:15 ET) 与 DXY (17:00 ET) 常规收盘且避免同表多时刻产生人为 NaN，
    由 zoneinfo 自动处理夏令时 (-04:00) 与冬令时 (-05:00) 切换；
  - 底层复用共享 CurlHttpClient（默认 proxy=False 强制直连，显式 proxy=True 消费顶层 proxy 节点）。

支持的 table_id:
  - usindex.kline.1d.raw.yahoo  (TS) 美股核心指数、VIX 与美元指数日线 (9 列基准 Schema)
  - usindex.basic.yahoo         (FL) 美股核心指数元数据清单
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

import polars as pl

from cq.data.provider.base import BaseProvider
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.http_client import (
    CurlHttpClient,
    DEFAULT_HTTP_MAX_RETRIES,
    DEFAULT_HTTP_TIMEOUT_SECONDS,
    HttpClientError,
    normalize_ymd,
)
from cq.data.provider.provider_manager import ProviderManager, register_provider, register_table

_US_EASTERN_TZ = "America/New_York"
_US_EASTERN_ZONE = ZoneInfo(_US_EASTERN_TZ)
_UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_YAHOO_CHART_URL = "https://query2.finance.yahoo.com/v8/finance/chart/{symbol}"

DEFAULT_YAHOO_TIMEOUT_SECONDS = DEFAULT_HTTP_TIMEOUT_SECONDS
DEFAULT_YAHOO_MAX_RETRIES = DEFAULT_HTTP_MAX_RETRIES
DEFAULT_YAHOO_MIN_INTERVAL_SECONDS = 0.2


class YahooFinanceError(RuntimeError):
    """Yahoo Finance 数据源协议或业务异常。"""


@dataclass(frozen=True)
class YahooIndexSpec:
    """美股核心指数静态定义 (SSOT)。"""

    symbol: str
    yahoo_symbol: str
    name: str
    cn_name: str
    asset_type: str


# 标准代码采用全球市场通用大写简写，避免 ^ 等特殊字符污染 CSV 文件名与 URL
YAHOO_USINDEX_SPECS: Tuple[YahooIndexSpec, ...] = (
    YahooIndexSpec("DJI", "^DJI", "Dow Jones Industrial Average", "道琼斯工业平均指数", "equity_index"),
    YahooIndexSpec("IXIC", "^IXIC", "NASDAQ Composite", "纳斯达克综合指数", "equity_index"),
    YahooIndexSpec("SPX", "^GSPC", "S&P 500", "标普500指数", "equity_index"),
    YahooIndexSpec("NDX", "^NDX", "NASDAQ-100", "纳斯达克100指数", "equity_index"),
    YahooIndexSpec("RUT", "^RUT", "Russell 2000", "罗素2000指数", "equity_index"),
    YahooIndexSpec("SOX", "^SOX", "PHLX Semiconductor", "费城半导体指数", "sector_index"),
    YahooIndexSpec("VIX", "^VIX", "CBOE Volatility Index", "CBOE恐慌指数(VIX)", "volatility"),
    YahooIndexSpec("DXY", "DX-Y.NYB", "ICE US Dollar Index", "美元指数(DXY)", "fx_index"),
)

_DEFAULT_SYMBOL_SPECS: Dict[str, YahooIndexSpec] = {
    spec.symbol: spec for spec in YAHOO_USINDEX_SPECS
}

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
}

_BASIC_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "yahoo_symbol": pl.String,
    "name": pl.String,
    "cn_name": pl.String,
    "asset_type": pl.String,
    "timezone": pl.String,
}


def _to_finite_float(value: Any, *, default: Optional[float] = None) -> Optional[float]:
    """将上游数值转为有限 float；None / NaN / Inf 返回 default。"""
    if value is None:
        return default
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(parsed):
        return default
    return parsed


def _date_to_eastern_epoch_seconds(date_str: str, *, add_days: int = 0) -> int:
    """将 YYYY-MM-DD 转为美东时区当日 00:00:00 的 Unix 秒时间戳。"""
    d = date.fromisoformat(date_str[:10]) + timedelta(days=add_days)
    dt_obj = datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=_US_EASTERN_ZONE)
    return int(dt_obj.timestamp())


@register_provider(
    "yahoo",
    name="Yahoo Finance",
    description="Yahoo Finance 美股核心指数、VIX 恐慌指数与美元指数日线数据源",
    timezone=_US_EASTERN_TZ,
)
@register_table(
    "usindex.kline.1d.raw",
    category="timeseries",
    timezone=_US_EASTERN_TZ,
    market="usindex",
    domain="kline",
    freq="1d",
    adj="raw",
    name="美股核心指数日线",
    description="道琼斯、纳斯达克、标普500、纳指100、罗素2000、费城半导体、VIX 与美元指数日线",
)
@register_table(
    "usindex.basic",
    category="fields",
    sort_keys=["symbol"],
    timezone=_US_EASTERN_TZ,
    market="usindex",
    domain="basic",
    name="美股核心指数清单",
    description="美股核心指数标准代码、Yahoo 原始代码与资产分类元数据",
)
class YahooProvider(BaseProvider):
    """Yahoo Finance 离线数据源驱动（美股核心指数、VIX 与美元指数）。"""

    def __init__(
        self,
        *,
        proxy: bool = False,
        timeout: float = DEFAULT_YAHOO_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_YAHOO_MAX_RETRIES,
        min_interval: float = DEFAULT_YAHOO_MIN_INTERVAL_SECONDS,
    ) -> None:
        self._http = CurlHttpClient(
            proxy=proxy,
            timeout=timeout,
            max_retries=max_retries,
            min_interval=min_interval,
        )
        self._specs: Dict[str, YahooIndexSpec] = dict(_DEFAULT_SYMBOL_SPECS)
        self._symbols: List[str] = list(self._specs.keys())

    def close(self) -> None:
        """关闭底层 HTTP 会话并释放句柄。"""
        self._http.close()

    def _request_chart_json(self, yahoo_symbol: str, period1: int, period2: int) -> Dict[str, Any]:
        """请求 Yahoo v8/finance/chart 接口并校验协议响应。"""
        url = _YAHOO_CHART_URL.format(symbol=quote(yahoo_symbol, safe=""))
        params = {
            "period1": period1,
            "period2": period2,
            "interval": "1d",
            "includePrePost": "false",
        }
        try:
            resp = self._http.get(url, params=params)
        except HttpClientError as exc:
            raise YahooFinanceError(f"Yahoo request failed for '{yahoo_symbol}': {exc}") from exc

        if resp.status_code != 200:
            raise YahooFinanceError(
                f"Yahoo HTTP {resp.status_code} for '{yahoo_symbol}': {resp.text[:200]}"
            )

        try:
            payload = resp.json()
        except Exception as exc:
            raise YahooFinanceError(
                f"Invalid JSON payload from Yahoo for '{yahoo_symbol}': {exc}"
            ) from exc

        chart = payload.get("chart")
        if not isinstance(chart, dict):
            raise YahooFinanceError(
                f"Unexpected Yahoo response structure for '{yahoo_symbol}'"
            )
        if chart.get("error"):
            raise YahooFinanceError(
                f"Yahoo API error for '{yahoo_symbol}': {chart['error']}"
            )
        return chart

    def get_all_symbols(self, table_id: str) -> List[str]:
        """返回目标表支持的标准代码清单；basic 静态表返回 ['_ALL_']。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by YahooProvider.")

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "basic":
            return ["_ALL_"]
        if domain == "kline":
            return list(self._symbols)
        raise NotImplementedError(f"Table '{table_id}' not implemented in YahooProvider.")

    def fetch(
        self,
        table_id: str,
        symbol: str,
        start_date: Any,
        end_date: Any,
        **kwargs: Any,
    ) -> pl.DataFrame:
        """按表域路由抓取美股核心指数日线或基础元数据清单。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by YahooProvider.")

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "basic":
            return self._fetch_basic(symbol)

        if domain != "kline":
            raise NotImplementedError(f"Table '{table_id}' not implemented in YahooProvider.")

        std_symbol = str(symbol).strip().upper()
        spec = self._specs.get(std_symbol)
        if spec is None:
            raise ValueError(
                f"Unsupported Yahoo symbol '{symbol}'. Supported: {sorted(self._specs.keys())}"
            )

        raw_start, raw_end = self._normalize_fetch_dates(
            table_id, start_date, end_date, default_start="1970-01-01"
        )
        start_str = normalize_ymd(raw_start)
        end_str = normalize_ymd(raw_end)
        if start_str > end_str:
            return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)

        # Yahoo period2 为右开区间，向后延 1 天确保包含 end_date 当日 K 线
        period1 = _date_to_eastern_epoch_seconds(start_str, add_days=0)
        period2 = _date_to_eastern_epoch_seconds(end_str, add_days=1)

        chart = self._request_chart_json(spec.yahoo_symbol, period1, period2)
        return self._parse_chart_to_df(
            chart=chart,
            std_symbol=std_symbol,
            start_str=start_str,
            end_str=end_str,
            tz=self.get_table_timezone(table_id),
        )

    def _fetch_basic(self, symbol: str) -> pl.DataFrame:
        """构造美股核心指数静态元数据表。"""
        cleaned = str(symbol).strip()
        if cleaned == "_ALL_":
            target_keys = self._symbols
        else:
            key = cleaned.upper()
            if key not in self._specs:
                raise ValueError(
                    f"Unsupported Yahoo symbol '{symbol}'. Supported: {sorted(self._specs.keys())}"
                )
            target_keys = [key]

        rows = [
            {
                "symbol": self._specs[k].symbol,
                "yahoo_symbol": self._specs[k].yahoo_symbol,
                "name": self._specs[k].name,
                "cn_name": self._specs[k].cn_name,
                "asset_type": self._specs[k].asset_type,
                "timezone": _US_EASTERN_TZ,
            }
            for k in target_keys
        ]
        return pl.DataFrame(rows, schema=_BASIC_SCHEMA)

    @staticmethod
    def _parse_chart_to_df(
        *,
        chart: Dict[str, Any],
        std_symbol: str,
        start_str: str,
        end_str: str,
        tz: str,
    ) -> pl.DataFrame:
        """将 Yahoo chart JSON 解析为全仓标准 9 列日线 DataFrame。"""
        results = chart.get("result") or []
        if not results:
            return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)

        result = results[0]
        timestamps = result.get("timestamp") or []
        if not timestamps:
            return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)

        quotes = (result.get("indicators") or {}).get("quote") or []
        if not quotes:
            return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)

        q = quotes[0]
        opens = q.get("open") or []
        highs = q.get("high") or []
        lows = q.get("low") or []
        closes = q.get("close") or []
        volumes = q.get("volume") or []

        tz_zone = ZoneInfo(tz)
        rows_by_date: Dict[str, Dict[str, Any]] = {}

        for idx, raw_ts in enumerate(timestamps):
            if raw_ts is None:
                continue
            close_val = _to_finite_float(closes[idx] if idx < len(closes) else None)
            if close_val is None:
                # 剔除 Yahoo 偶发返回的盘前/休市占位空行
                continue

            # 使用 UTC epoch + timedelta 替代 datetime.fromtimestamp，兼容 Windows 1970 年前负时间戳
            trade_date = (
                (_UTC_EPOCH + timedelta(seconds=int(raw_ts)))
                .astimezone(tz_zone)
                .strftime("%Y-%m-%d")
            )
            if trade_date < start_str or trade_date > end_str:
                continue

            open_raw = _to_finite_float(opens[idx] if idx < len(opens) else None, default=close_val)
            open_val = close_val if open_raw is None else open_raw
            high_val = _to_finite_float(
                highs[idx] if idx < len(highs) else None,
                default=max(open_val, close_val),
            )
            low_val = _to_finite_float(
                lows[idx] if idx < len(lows) else None,
                default=min(open_val, close_val),
            )
            vol_val = _to_finite_float(volumes[idx] if idx < len(volumes) else None, default=0.0)

            rows_by_date[trade_date] = {
                "symbol": std_symbol,
                "trade_date": trade_date,
                "open": open_val,
                "high": high_val,
                "low": low_val,
                "close": close_val,
                "volume": vol_val,
                "amount": 0.0,
            }

        if not rows_by_date:
            return pl.DataFrame(schema=_EMPTY_KLINE_SCHEMA)

        df = pl.DataFrame(
            list(rows_by_date.values()),
            schema={
                "symbol": pl.String,
                "trade_date": pl.String,
                "open": pl.Float64,
                "high": pl.Float64,
                "low": pl.Float64,
                "close": pl.Float64,
                "volume": pl.Float64,
                "amount": pl.Float64,
            },
        )
        # 统一锚定美东 17:00（覆盖股指 16:00 / VIX 16:15 / DXY 17:00 常规收口），避免跨市场泄露及同表多时刻 NaN
        df = DataCleaner.standardize(
            df,
            "trade_date",
            time_fmt="%Y-%m-%d",
            source_tz=tz,
            display_tz=tz,
            time_shift_hours=17,
        )
        return df.select(list(_EMPTY_KLINE_SCHEMA.keys()))
