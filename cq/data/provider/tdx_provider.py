"""通达信数据源驱动实现。

两种数据获取模式:
  1. local:  读取本地 vipdoc 目录 (由 cqdata tdx download 命令下载解压)
  2. online: 通过 tdxpy TCP 在线获取

支持的 table_id:
  - ashare.kline.1d.raw.tdx   (TS) A股个股日线
  - ashare.kline.5m.raw.tdx   (TS) A股个股5分钟线
  - ashare.kline.1m.raw.tdx   (TS) A股个股1分钟线
  - aindex.kline.1d.raw.tdx   (TS) 指数日线
  - aindex.kline.5m.raw.tdx   (TS) 指数5分钟线
  - aindex.kline.1m.raw.tdx   (TS) 指数1分钟线

仅支持 raw (不复权) 数据，复权需求请使用 Baostock。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.provider.base import BaseProvider
from cq.data.provider.provider_manager import ProviderManager, register_provider, register_table
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.tdx_utils import (
    discover_tdx_symbols_from_local,
    read_tdx_file_from_local,
    tdx_code_to_standard,
    standard_to_tdx_code,
    fetch_bars_online,
    fetch_stock_list_online,
    _empty_kline_df,
)


@register_provider(
    "tdx",
    name="通达信",
    timezone="Asia/Shanghai",
    description="通达信本地 vipdoc 与在线 TCP 多周期行情数据源",
)
@register_table("ashare.kline.1d.raw", category="timeseries", market="ashare", domain="kline", freq="1d", adj="raw", name="A股日线 (不复权)", description="本地 vipdoc 或在线日线数据")
@register_table("ashare.kline.5m.raw", category="timeseries", market="ashare", domain="kline", freq="5m", adj="raw", name="A股5分钟 (不复权)", description="本地 vipdoc 或在线 5 分钟线数据")
@register_table("ashare.kline.1m.raw", category="timeseries", market="ashare", domain="kline", freq="1m", adj="raw", name="A股1分钟 (不复权)", description="本地 vipdoc 或在线 1 分钟超高频数据")
@register_table("aindex.kline.1d.raw", category="timeseries", market="aindex", domain="kline", freq="1d", adj="raw", name="指数日线 (不复权)", description="大盘与主要指数日线数据")
@register_table("aindex.kline.5m.raw", category="timeseries", market="aindex", domain="kline", freq="5m", adj="raw", name="指数5分钟 (不复权)", description="大盘与主要指数 5 分钟线数据")
@register_table("aindex.kline.1m.raw", category="timeseries", market="aindex", domain="kline", freq="1m", adj="raw", name="指数1分钟 (不复权)", description="大盘与主要指数 1 分钟线数据")
class TDXProvider(BaseProvider):
    """通达信数据源驱动，支持 local (vipdoc) 和 online (tdxpy TCP) 两种模式。"""

    def __init__(
        self,
        mode: str = "online",
        vipdoc_dir: str = r"C:\new_tdx\vipdoc",
    ):
        """初始化 TDX Provider。

        Args:
            mode: 数据获取模式 ("local" / "online")
            vipdoc_dir: vipdoc 目录路径 (local 模式使用)
        """
        self._mode = mode
        self._vipdoc_dir = Path(vipdoc_dir)

    def get_all_symbols(self, table_id: str) -> list[str]:
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by TDXProvider.")
        prefix = ProviderManager.get_table_attrs(table_id).get("market", "")

        if self._mode == "online":
            return self._get_all_symbols_online(prefix)
        return self._get_all_symbols_local(prefix)

    def _get_all_symbols_local(self, prefix: str) -> list[str]:
        raw = discover_tdx_symbols_from_local(self._vipdoc_dir)

        if prefix == "aindex":
            # 指数: 上交所00/深交所39/北交所89开头 (如 sh.000001, sz.395001, bj.899050)
            return sorted([
                tdx_code_to_standard(c) for c in raw
                if (c.startswith('sh') and c[2:].startswith('00'))
                or (c.startswith('sz') and c[2:].startswith('39'))
                or (c.startswith('bj') and c[2:].startswith('89'))
            ])
        if prefix == "ashare":
            # 个股白名单: 上交所60/68, 深交所00/30 (剔除39指数), 北交所920/83/87/43
            sh_symbols = [c for c in raw if c[:2] == 'sh' and c[2:].startswith(('60', '68'))]
            sz_symbols = [c for c in raw if c[:2] == 'sz' and c[2:].startswith(('00', '30'))]
            bj_symbols = [tdx_code_to_standard(c) for c in raw if c[2:].startswith(('920', '83', '87', '43'))]
            symbols = sorted([tdx_code_to_standard(c) for c in sh_symbols + sz_symbols] + bj_symbols)
            logger.info(f"Discovered {len(symbols)} symbols (local)")
            return symbols
        raise ValueError(f"Unsupported Universe prefix: '{prefix}'. Only 'ashare' and 'aindex' are supported.")

    def _get_bj_symbols_online(self, prefix: str = "ashare") -> list[str]:
        """在线获取北交所代码列表。优先使用 fetch_stock_list_online，若为空或失败则回退 BaostockProvider；两者均失败时显式抛错禁止静默丢弃 BJ 市场。"""
        tdx_exc: Optional[Exception] = None
        try:
            bj = fetch_stock_list_online(market="bj")
            if bj:
                return [tdx_code_to_standard(c) for c in bj]
        except Exception as exc:
            tdx_exc = exc
            logger.warning(f"[TDX] 在线拉取北交所代码列表失败，尝试回退 Baostock 基础库: {exc}")

        try:
            from cq.data.provider.baostock_provider import BaostockProvider
            bp = BaostockProvider()
            bs_table_id = ProviderManager.resolve_table_id(
                source="baostock", market=prefix, domain="kline", freq="1d", adj="raw"
            )
            if not bs_table_id:
                raise RuntimeError(f"未找到用于北交所 {prefix} 代码发现的 Baostock 表规格。")
            bs_symbols = bp.get_all_symbols(bs_table_id)
            bj_symbols = [s for s in bs_symbols if s.startswith("bj.")]
            if not bj_symbols and prefix == "ashare":
                raise RuntimeError("Baostock 返回的 ashare 代码列表中不包含任何 bj.* 标的。")
            return bj_symbols
        except Exception as exc:
            detail = f"TDX={tdx_exc!r}, Baostock={exc!r}" if tdx_exc is not None else f"Baostock={exc!r}"
            raise RuntimeError(
                f"[TDX] 无法拉取北交所 {prefix} 代码列表（禁止静默丢弃 BJ 市场）: {detail}"
            ) from exc

    def _get_all_symbols_online(self, prefix: str) -> list[str]:
        if prefix == "aindex":
            sh = fetch_stock_list_online(market="sh")
            sz = fetch_stock_list_online(market="sz")
            bj_indices = self._get_bj_symbols_online(prefix="aindex")
            sh_indices = [tdx_code_to_standard(c) for c in sh if c[2:].startswith('00')]
            sz_indices = [tdx_code_to_standard(c) for c in sz if c[2:].startswith('39')]
            bj_filtered = [c if '.' in c else tdx_code_to_standard(c) for c in bj_indices if (c[3:] if '.' in c else c[2:]).startswith('89')]
            if "bj.899050" not in bj_filtered:
                bj_filtered.append("bj.899050")
            symbols = sorted(set(sh_indices + sz_indices + bj_filtered))
            logger.info(f"Discovered {len(symbols)} symbols for Universe 'aindex' (online)")
            return symbols
        if prefix == "ashare":
            sh = fetch_stock_list_online(market="sh")
            sz = fetch_stock_list_online(market="sz")
            bj_stocks = self._get_bj_symbols_online(prefix="ashare")
            sh_symbols = [c for c in sh if c[2:].startswith(('60', '68'))]
            sz_symbols = [c for c in sz if c[2:].startswith(('00', '30'))]
            bj_filtered = [c if '.' in c else tdx_code_to_standard(c) for c in bj_stocks if (c[3:] if '.' in c else c[2:]).startswith(('920', '83', '87', '43'))]
            symbols = sorted([tdx_code_to_standard(c) for c in sh_symbols + sz_symbols] + bj_filtered)
            logger.info(f"Discovered {len(symbols)} symbols for Universe 'ashare' (online)")
            return symbols
        raise ValueError(f"Unsupported Universe prefix: '{prefix}'. Only 'ashare' and 'aindex' are supported.")

    def fetch(
        self, table_id: str, symbol: str, start_date: Any, end_date: Any, **kwargs
    ) -> pl.DataFrame:
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by TDXProvider.")

        start_date, end_date = self._normalize_fetch_dates(table_id, start_date, end_date)

        attrs = ProviderManager.get_table_attrs(table_id)
        freq = attrs.get("freq", "1d")

        if self._mode == "online":
            is_index = attrs.get("market") == "aindex"
            return self._fetch_online(table_id, symbol, freq, start_date, end_date, is_index=is_index)
        return self._fetch_local(table_id, symbol, freq, start_date, end_date)

    def _fetch_online(
        self,
        table_id: str,
        symbol: str,
        freq: str,
        start_date: str,
        end_date: str,
        is_index: Optional[bool] = None,
    ) -> pl.DataFrame:
        df = fetch_bars_online(
            symbol, freq=freq, start_date=start_date, end_date=end_date,
            table_id=table_id, is_index=is_index,
        )
        if df.is_empty():
            return _empty_kline_df()
        tz = self.get_table_timezone(table_id)
        is_minute = freq in ("5m", "1m")
        if is_minute:
            if "date" in df.columns:
                df = df.drop("date")
            result = DataCleaner.standardize(
                df, "datetime", time_fmt="%Y-%m-%d %H:%M",
                source_tz=tz, display_tz=tz,
            )
        else:
            result = DataCleaner.standardize(
                df, "date", time_fmt="%Y-%m-%d",
                source_tz=tz, display_tz=tz,
                time_shift_hours=15,
            )
        if "volume" in result.columns and result.schema["volume"] == pl.Int64:
            result = result.with_columns(pl.col("volume").cast(pl.Float64))
        return result

    def _fetch_local(
        self, table_id: str, symbol: str, freq: str,
        start_date: str, end_date: str
    ) -> pl.DataFrame:
        tdx_code = standard_to_tdx_code(symbol)
        records = read_tdx_file_from_local(self._vipdoc_dir, tdx_code, freq=freq)

        if not records:
            return _empty_kline_df()

        tz = self.get_table_timezone(table_id)
        if freq == '1d':
            df = pl.DataFrame(records, schema={
                "date": pl.String,
                "open": pl.Float64, "high": pl.Float64,
                "low": pl.Float64, "close": pl.Float64,
                "volume": pl.Float64, "amount": pl.Float64,
            })
            df = df.with_columns(pl.lit(symbol).alias("symbol"))
            df = df.filter(
                (pl.col("date") >= start_date) & (pl.col("date") <= end_date)
            )
            return DataCleaner.standardize(
                df, "date", time_fmt="%Y-%m-%d",
                source_tz=tz, display_tz=tz,
                time_shift_hours=15,
            )
        else:
            df = pl.DataFrame(records, schema={
                "datetime": pl.String, "date": pl.String, "time": pl.String,
                "open": pl.Float64, "high": pl.Float64,
                "low": pl.Float64, "close": pl.Float64,
                "volume": pl.Float64, "amount": pl.Float64,
            })
            df = df.with_columns(pl.lit(symbol).alias("symbol"))
            df = df.filter(
                (pl.col("date") >= start_date) & (pl.col("date") <= end_date)
            ).drop(["date", "time"])
            return DataCleaner.standardize(
                df, "datetime", time_fmt="%Y-%m-%d %H:%M:%S",
                source_tz=tz, display_tz=tz,
            )
