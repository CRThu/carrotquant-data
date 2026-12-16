"""FRED (圣路易斯联储) 美国利率离线数据源驱动实现。

对接接口:
  - 免 Key 公开 CSV: https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start}&coed={end}

设计约束与防坑契约:
  - 底层复用共享 CurlHttpClient（默认 proxy=False 强制直连，显式 proxy=True 消费顶层 proxy 节点）；
  - 通过 cosd / coed 查询参数执行服务端日期区间裁剪，避免增量同步重复拉取数万行全量历史；
  - FRED 使用 '.' 占位美国节假日缺失值，清洗层严格剔除 '.' / 空值 / 非有限数值，绝不伪造前值填充；
  - 统一通过 DataCleaner.standardize 将美东观测日对齐至当日 00:00:00 (America/New_York)，
    由 zoneinfo 自动处理夏令时 (-04:00) 与冬令时 (-05:00) 切换。

支持的 table_id:
  - usrate.1d.fred      (TS) 美国全期限利率日线 (美债名义 1M~30Y + TIPS 实际 5Y~30Y + 美联储政策/隔夜利率, 单位 %)
  - usrate.basic.fred   (FL) FRED 利率序列元数据清单
"""

from __future__ import annotations

import csv
import io
import math
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple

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
_FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"

DEFAULT_FRED_TIMEOUT_SECONDS = DEFAULT_HTTP_TIMEOUT_SECONDS
DEFAULT_FRED_MAX_RETRIES = DEFAULT_HTTP_MAX_RETRIES
DEFAULT_FRED_MIN_INTERVAL_SECONDS = 0.2


class FredDataError(RuntimeError):
    """FRED 数据源协议或业务异常。"""


@dataclass(frozen=True)
class FredRateSpec:
    """FRED 利率序列静态定义 (SSOT)。"""

    symbol: str
    series_id: str
    group: str
    maturity: str
    name: str
    cn_name: str
    unit: str = "percent"


# 美债名义收益率曲线 (Constant Maturity Treasury, 11 个标准日频期限)
FRED_YIELD_CURVE_SPECS: Tuple[FredRateSpec, ...] = (
    FredRateSpec("US1M", "DGS1MO", "yield_curve", "1M", "1-Month Treasury Constant Maturity", "1个月美债名义收益率"),
    FredRateSpec("US3M", "DGS3MO", "yield_curve", "3M", "3-Month Treasury Constant Maturity", "3个月美债名义收益率"),
    FredRateSpec("US6M", "DGS6MO", "yield_curve", "6M", "6-Month Treasury Constant Maturity", "6个月美债名义收益率"),
    FredRateSpec("US1Y", "DGS1", "yield_curve", "1Y", "1-Year Treasury Constant Maturity", "1年期美债名义收益率"),
    FredRateSpec("US2Y", "DGS2", "yield_curve", "2Y", "2-Year Treasury Constant Maturity", "2年期美债名义收益率"),
    FredRateSpec("US3Y", "DGS3", "yield_curve", "3Y", "3-Year Treasury Constant Maturity", "3年期美债名义收益率"),
    FredRateSpec("US5Y", "DGS5", "yield_curve", "5Y", "5-Year Treasury Constant Maturity", "5年期美债名义收益率"),
    FredRateSpec("US7Y", "DGS7", "yield_curve", "7Y", "7-Year Treasury Constant Maturity", "7年期美债名义收益率"),
    FredRateSpec("US10Y", "DGS10", "yield_curve", "10Y", "10-Year Treasury Constant Maturity", "10年期美债名义收益率"),
    FredRateSpec("US20Y", "DGS20", "yield_curve", "20Y", "20-Year Treasury Constant Maturity", "20年期美债名义收益率"),
    FredRateSpec("US30Y", "DGS30", "yield_curve", "30Y", "30-Year Treasury Constant Maturity", "30年期美债名义收益率"),
)

# 美债 TIPS 实际收益率曲线 (Inflation-Indexed, 5 个标准日频期限)
FRED_REAL_YIELD_SPECS: Tuple[FredRateSpec, ...] = (
    FredRateSpec("TIPS5Y", "DFII5", "real_yield", "5Y", "5-Year TIPS Real Yield", "5年期美债TIPS实际收益率"),
    FredRateSpec("TIPS7Y", "DFII7", "real_yield", "7Y", "7-Year TIPS Real Yield", "7年期美债TIPS实际收益率"),
    FredRateSpec("TIPS10Y", "DFII10", "real_yield", "10Y", "10-Year TIPS Real Yield", "10年期美债TIPS实际收益率"),
    FredRateSpec("TIPS20Y", "DFII20", "real_yield", "20Y", "20-Year TIPS Real Yield", "20年期美债TIPS实际收益率"),
    FredRateSpec("TIPS30Y", "DFII30", "real_yield", "30Y", "30-Year TIPS Real Yield", "30年期美债TIPS实际收益率"),
)

# 美联储政策利率与美元隔夜基准利率 (保留 FRED 官方专业代码)
FRED_POLICY_RATE_SPECS: Tuple[FredRateSpec, ...] = (
    FredRateSpec("DFEDTARU", "DFEDTARU", "policy", "overnight", "Federal Funds Target Range - Upper Limit", "美联储联邦基金目标利率上限(2008+)"),
    FredRateSpec("DFEDTARL", "DFEDTARL", "policy", "overnight", "Federal Funds Target Range - Lower Limit", "美联储联邦基金目标利率下限(2008+)"),
    FredRateSpec("DFEDTAR", "DFEDTAR", "policy", "overnight", "Federal Funds Target Rate (1982-2008)", "美联储联邦基金单值目标利率(1982-2008)"),
    FredRateSpec("DFF", "DFF", "policy", "overnight", "Effective Federal Funds Rate (EFFR)", "有效联邦基金利率(EFFR, 1954+)"),
    FredRateSpec("SOFR", "SOFR", "policy", "overnight", "Secured Overnight Financing Rate", "担保隔夜融资利率(SOFR, 2018+)"),
)

FRED_ALL_RATE_SPECS: Tuple[FredRateSpec, ...] = (
    FRED_YIELD_CURVE_SPECS + FRED_REAL_YIELD_SPECS + FRED_POLICY_RATE_SPECS
)

_ALL_SPECS_MAP: Dict[str, FredRateSpec] = {s.symbol: s for s in FRED_ALL_RATE_SPECS}

_EMPTY_RATE_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "datetime": pl.String,
    "timestamp": pl.Int64,
    "value": pl.Float64,
}

_BASIC_SCHEMA: Dict[str, Any] = {
    "symbol": pl.String,
    "series_id": pl.String,
    "group": pl.String,
    "maturity": pl.String,
    "name": pl.String,
    "cn_name": pl.String,
    "unit": pl.String,
    "timezone": pl.String,
}


@register_provider(
    "fred",
    name="FRED (圣路易斯联储)",
    description="圣路易斯联储免 Key 美债名义/实际收益率曲线与美联储政策利率数据源",
    timezone=_US_EASTERN_TZ,
)
@register_table(
    "usrate.1d",
    category="timeseries",
    timezone=_US_EASTERN_TZ,
    market="usrate",
    domain="rate",
    freq="1d",
    name="美国利率全期限日线",
    description="美债名义收益率 (US1M~US30Y)、TIPS 实际收益率 (TIPS5Y~TIPS30Y) 与美联储政策/隔夜利率 (DFEDTARU/DFEDTARL/DFEDTAR/DFF/SOFR, 单位 %)",
)
@register_table(
    "usrate.basic",
    category="fields",
    sort_keys=["symbol"],
    timezone=_US_EASTERN_TZ,
    market="usrate",
    domain="basic",
    name="美国利率序列清单",
    description="FRED 利率代码、Series ID、分组、期限与单位元信息",
)
class FredProvider(BaseProvider):
    """FRED 圣路易斯联储离线数据源驱动（美债名义/实际收益率与美联储政策利率）。"""

    def __init__(
        self,
        *,
        proxy: bool = False,
        timeout: float = DEFAULT_FRED_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_FRED_MAX_RETRIES,
        min_interval: float = DEFAULT_FRED_MIN_INTERVAL_SECONDS,
    ) -> None:
        self._http = CurlHttpClient(
            proxy=proxy,
            timeout=timeout,
            max_retries=max_retries,
            min_interval=min_interval,
        )

    def close(self) -> None:
        """关闭底层 HTTP 会话并释放句柄。"""
        self._http.close()

    def _request_csv_text(self, series_id: str, start_date: str, end_date: str) -> str:
        """从 FRED 公开端点拉取指定日期区间的 CSV 文本并校验响应。"""
        params = {
            "id": series_id,
            "cosd": start_date,
            "coed": end_date,
        }
        try:
            resp = self._http.get(_FRED_CSV_URL, params=params)
        except HttpClientError as exc:
            raise FredDataError(f"FRED request failed for '{series_id}': {exc}") from exc

        if resp.status_code != 200:
            raise FredDataError(
                f"FRED HTTP {resp.status_code} for '{series_id}': {resp.text[:200]}"
            )

        text = resp.text
        stripped = text.lstrip()
        if not stripped or stripped.startswith("<"):
            raise FredDataError(
                f"FRED returned non-CSV response for '{series_id}': {stripped[:160]}"
            )
        return text

    def get_all_symbols(self, table_id: str) -> List[str]:
        """返回目标表支持的标准利率代码清单；basic 静态表返回 ['_ALL_']。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by FredProvider.")

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "basic":
            return ["_ALL_"]
        if domain == "rate":
            return list(_ALL_SPECS_MAP.keys())
        raise NotImplementedError(f"Table '{table_id}' not implemented in FredProvider.")

    def fetch(
        self,
        table_id: str,
        symbol: str,
        start_date: Any,
        end_date: Any,
        **kwargs: Any,
    ) -> pl.DataFrame:
        """按表域路由抓取 FRED 利率时序数据或静态元数据表。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by FredProvider.")

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "basic":
            return self._fetch_basic(symbol)

        if domain != "rate":
            raise NotImplementedError(f"Table '{table_id}' not implemented in FredProvider.")

        std_symbol = str(symbol).strip().upper()
        spec = _ALL_SPECS_MAP.get(std_symbol)
        if spec is None:
            raise ValueError(
                f"Unsupported FRED symbol '{symbol}' for table '{table_id}'. "
                f"Supported: {sorted(_ALL_SPECS_MAP.keys())}"
            )

        raw_start, raw_end = self._normalize_fetch_dates(
            table_id, start_date, end_date, default_start="1954-01-01"
        )
        start_str = normalize_ymd(raw_start)
        end_str = normalize_ymd(raw_end)
        if start_str > end_str:
            return pl.DataFrame(schema=_EMPTY_RATE_SCHEMA)

        csv_text = self._request_csv_text(spec.series_id, start_str, end_str)
        return self._parse_csv_to_df(
            csv_text=csv_text,
            std_symbol=std_symbol,
            expected_series_id=spec.series_id,
            start_str=start_str,
            end_str=end_str,
            tz=self.get_table_timezone(table_id),
        )

    @staticmethod
    def _fetch_basic(symbol: str) -> pl.DataFrame:
        """构造 FRED 利率序列静态元数据表。"""
        cleaned = str(symbol).strip()
        if cleaned == "_ALL_":
            specs = list(FRED_ALL_RATE_SPECS)
        else:
            key = cleaned.upper()
            spec = _ALL_SPECS_MAP.get(key)
            if spec is None:
                raise ValueError(
                    f"Unsupported FRED symbol '{symbol}'. Supported: {sorted(_ALL_SPECS_MAP.keys())}"
                )
            specs = [spec]

        rows = [
            {
                "symbol": s.symbol,
                "series_id": s.series_id,
                "group": s.group,
                "maturity": s.maturity,
                "name": s.name,
                "cn_name": s.cn_name,
                "unit": s.unit,
                "timezone": _US_EASTERN_TZ,
            }
            for s in specs
        ]
        return pl.DataFrame(rows, schema=_BASIC_SCHEMA)

    @staticmethod
    def _parse_csv_to_df(
        *,
        csv_text: str,
        std_symbol: str,
        expected_series_id: str,
        start_str: str,
        end_str: str,
        tz: str,
    ) -> pl.DataFrame:
        """将 FRED CSV 解析为标准 4 列利率 DataFrame ([symbol, datetime, timestamp, value])。"""
        reader = csv.reader(io.StringIO(csv_text))
        header = next(reader, None)
        if not header or len(header) < 2:
            raise FredDataError(
                f"Malformed FRED CSV header for '{expected_series_id}': {header!r}"
            )

        date_header = header[0].lstrip("\ufeff").strip().lower()
        if date_header not in ("observation_date", "date"):
            raise FredDataError(
                f"Unexpected FRED CSV date column '{header[0]}' for '{expected_series_id}'"
            )
        series_header = header[1].strip().upper()
        if series_header != expected_series_id.upper():
            raise FredDataError(
                f"FRED CSV series column mismatch: expected '{expected_series_id}', got '{header[1]}'"
            )

        rows_by_date: Dict[str, Dict[str, Any]] = {}
        for row in reader:
            if len(row) < 2:
                continue
            obs_date = row[0].strip()
            raw_val = row[1].strip()
            if not obs_date or not raw_val or raw_val == ".":
                # FRED 以 '.' 标记节假日或无报价日，严格跳过
                continue
            if obs_date < start_str or obs_date > end_str:
                continue
            try:
                val = float(raw_val)
            except ValueError:
                continue
            if not math.isfinite(val):
                continue

            rows_by_date[obs_date] = {
                "symbol": std_symbol,
                "observation_date": obs_date,
                "value": val,
            }

        if not rows_by_date:
            return pl.DataFrame(schema=_EMPTY_RATE_SCHEMA)

        df = pl.DataFrame(
            list(rows_by_date.values()),
            schema={
                "symbol": pl.String,
                "observation_date": pl.String,
                "value": pl.Float64,
            },
        )
        df = DataCleaner.standardize(
            df,
            "observation_date",
            time_fmt="%Y-%m-%d",
            source_tz=tz,
            display_tz=tz,
        )
        return df.select(list(_EMPTY_RATE_SCHEMA.keys()))
