import socket

import baostock as bs
import polars as pl
from typing import Any
from cq.data.logger import get_logger

logger = get_logger(__name__)
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)
from cq.data.provider.base import BaseProvider
from cq.data.provider.bs_primitives import BS_LOCK, bs_login, bs_relogin
from cq.data.provider.provider_manager import ProviderManager, register_provider, register_table
from cq.data.provider.data_cleaner import DataCleaner

from cq.data.config import settings
from cq.data.logger import SuppressOutput


class BaostockCallError(RuntimeError):
    """Baostock API 调用返回非零错误码 (如网络接收错误/未登录) 时抛出的异常。"""
    pass


# Baostock 标的基础信息表：跨源基准 6 列 + Baostock 原始 type 字段
_EMPTY_BASIC_SCHEMA: dict[str, Any] = {
    "symbol": pl.String,
    "name": pl.String,
    "exchange": pl.String,
    "list_date": pl.String,
    "delist_date": pl.String,
    "status": pl.String,
    "type": pl.String,
}


@register_provider(
    "baostock",
    name="Baostock",
    description="开源 A 股历史日线、5 分钟线与后复权因子数据源",
    timezone="Asia/Shanghai",
)
@register_table("ashare.kline.1d.adj", category="timeseries", market="ashare", domain="kline", freq="1d", adj="adj", name="A股日线 (后复权)", description="个股后复权 K 线数据")
@register_table("ashare.kline.1d.raw", category="timeseries", market="ashare", domain="kline", freq="1d", adj="raw", name="A股日线 (不复权)", description="个股日线 OHLCV 数据")
@register_table("ashare.kline.5m.adj", category="timeseries", market="ashare", domain="kline", freq="5m", adj="adj", name="A股5分钟 (后复权)", description="个股高频 5 分钟后复权 K 线数据")
@register_table("ashare.kline.5m.raw", category="timeseries", market="ashare", domain="kline", freq="5m", adj="raw", name="A股5分钟 (不复权)", description="个股高频 5 分钟 K 线数据")
@register_table("aindex.kline.1d.raw", category="timeseries", market="aindex", domain="kline", freq="1d", adj="raw", name="指数日线 (不复权)", description="大盘与主要指数日线 OHLCV 数据")
@register_table("ashare.adj_factor", category="events", market="ashare", domain="adj_factor", name="A股后复权因子", description="个股历史除权除息与后复权因子")
@register_table("ashare.basic", category="fields", sort_keys=("symbol",), market="ashare", domain="basic", name="A股标的基础信息 (Baostock)", description="全市场个股基础资料（含历史已退市股票、上市/退市日与状态）")
@register_table("aindex.basic", category="fields", sort_keys=("symbol",), market="aindex", domain="basic", name="指数标的基础信息 (Baostock)", description="全市场指数基础资料（名称、上市/退市日与状态）")
class BaostockProvider(BaseProvider):
    """
    Baostock 数据源驱动实现
    """

    # 引用全局 Baostock 可重入线程锁，确保离线与实时模块共用同一把串行锁
    _lock = BS_LOCK

    def __init__(self):
        """
        初始化 Baostock 驱动实例 (采用惰性连接设计，__init__ 零网络 I/O，杜绝本地切片与测试被远程阻塞)。
        """
        self._logged_in = False
        self.lg = None

    def __del__(self):
        """
        析构时若已登录则退出 Baostock 会话。
        """
        try:
            with self._lock:
                if self._logged_in:
                    with SuppressOutput():
                        bs.logout()
                    self._logged_in = False
                    logger.info("Baostock logout success")
        except Exception as e:
            logger.warning(f"Baostock logout error: {e}")

    def _ensure_login(self, timeout: float = 10.0) -> None:
        """
        惰性确保已成功建立 Baostock 登录会话，具备严密的全局 Socket 超时防御与即时熔断。
        """
        with self._lock:
            if self._logged_in:
                return

            try:
                self.lg = bs_login(bs, timeout=timeout, action="login")
            except RuntimeError as e:
                logger.error(str(e))
                raise BaostockCallError(str(e)) from e

            self._logged_in = True
            logger.info("Baostock login success")

    def _relogin(self, timeout: float = 10.0) -> None:
        """重新登录 Baostock (连接断开或发生网络异常时调用)。"""
        with self._lock:
            self._logged_in = False
            try:
                self.lg = bs_relogin(bs, timeout=timeout)
            except RuntimeError as e:
                logger.error(f"Baostock re-login failed: {e}")
                raise BaostockCallError(str(e)) from e
            self._logged_in = True
            logger.info("Baostock re-login success")

    def _safe_bs_call(self, func, *args, **kwargs):
        """Baostock 调用封装：网络异常及 API 返回错误码时 re-login 重试 (tenacity 指数退避)。"""
        self._ensure_login()

        max_retries = int(settings.get_provider_config("baostock").get("max_retries", 3))

        @retry(
            stop=stop_after_attempt(max_retries),
            wait=wait_exponential(multiplier=1, min=0.5, max=5),
            retry=retry_if_exception_type((socket.error, ConnectionError, OSError, BaostockCallError)),
            reraise=True,
        )
        def _call():
            with self._lock:
                try:
                    res = func(*args, **kwargs)
                except (socket.error, ConnectionError, OSError) as e:
                    logger.warning(f"Baostock socket exception: {e}, performing re-login and retry...")
                    self._relogin()
                    raise

                # 关键检查：Baostock 不抛出 Exception，而是返回 rs.error_code != '0' (如 '网络接收错误。' / '-1')
                if hasattr(res, "error_code") and res.error_code != "0":
                    logger.warning(
                        f"Baostock call returned error_code={res.error_code} ({res.error_msg}), performing re-login and retry..."
                    )
                    self._relogin()
                    raise BaostockCallError(f"Baostock API Error: {res.error_msg} (code={res.error_code})")
                return res
        return _call()

    def _safe_bs_fetch_rows(self, func, *args, **kwargs) -> list[list[str]]:
        """
        Baostock 查询 + 完整翻页封装：将首包与 rs.next() 翻页置于同一重试闭环内，
        并在翻页结束后强校验 error_code == '0'，防止中途断流导致静默截断落盘。
        """
        self._ensure_login()

        max_retries = int(settings.get_provider_config("baostock").get("max_retries", 3))

        @retry(
            stop=stop_after_attempt(max_retries),
            wait=wait_exponential(multiplier=1, min=0.5, max=5),
            retry=retry_if_exception_type((socket.error, ConnectionError, OSError, BaostockCallError)),
            reraise=True,
        )
        def _fetch():
            with self._lock, SuppressOutput():
                rows: list[list[str]] = []
                try:
                    res = func(*args, **kwargs)
                    if res is not None and getattr(res, "error_code", None) == "0":
                        while res.error_code == "0" and res.next():
                            rows.append(res.get_row_data())
                except (socket.error, ConnectionError, OSError) as e:
                    logger.warning(f"Baostock socket exception during fetch: {e}, performing re-login and retry...")
                    self._relogin()
                    raise

                err_code = getattr(res, "error_code", None) if res is not None else "None"
                err_msg = getattr(res, "error_msg", "") if res is not None else "empty response"
                if err_code != "0":
                    logger.warning(
                        f"Baostock fetch returned error_code={err_code} ({err_msg}), performing re-login and retry..."
                    )
                    self._relogin()
                    raise BaostockCallError(f"Baostock API Error: {err_msg} (code={err_code})")
                return rows

        return _fetch()

    def get_all_symbols(self, table_id: str) -> list[str]:
        """
        全量证券列表发现逻辑（基础信息库）。使用 query_stock_basic 获取全市场（含退市）的所有证券代码。
        
        解析 table_id 获取第一个分段 prefix:
        - 若 prefix == "ashare"：过滤 type == "1"（个股），确保包含退市股。
        - 若 prefix == "aindex"：过滤 type == "2"（指数）。
        - 其他：抛出 ValueError。
        """
        # 1. 预校验支持库
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by BaostockProvider.")

        # 2. 从注册表结构化属性获取市场标识 (market) 与领域 (domain)
        attrs = ProviderManager.get_table_attrs(table_id)
        if attrs.get("domain") == "basic":
            # query_stock_basic 单次即可返回全市场基础信息，走宽表占位符避免逐股重复请求
            return ["_ALL_"]

        prefix = attrs.get("market", "")
        
        data_list = self._safe_bs_fetch_rows(bs.query_stock_basic)
            
        if not data_list:
            raise ValueError(f"Baostock discovery (basic) returned empty list for table: {table_id}")
            
        # 根据返回列 ['code', 'code_name', 'ipoDate', 'outDate', 'type', 'status']
        # 提取 code (row[0])，根据 prefix 过滤 type (row[4])
        if prefix == "ashare":
            symbols = [row[0] for row in data_list if row[4] == "1"]
            logger.info(f"Discovered {len(symbols)} symbols for Universe 'ashare' (Stocks) from Baostock")
        elif prefix == "aindex":
            symbols = [row[0] for row in data_list if row[4] == "2"]
            logger.info(f"Discovered {len(symbols)} symbols for Universe 'aindex' (Indices) from Baostock")
        else:
            raise ValueError(f"Unsupported Universe prefix: {prefix}. Only 'ashare' and 'aindex' are supported.")
        
        return symbols

    def fetch(self, table_id: str, symbol: str, start_date: Any, end_date: Any, **kwargs) -> pl.DataFrame:
        """
        根据 table_id 路由至具体的下载逻辑。支持传入毫秒戳或日期字符串。
        """
        # 0. 预校验支持库
        supported = self.get_supported_tables()
        if table_id not in supported:
            raise ValueError(f"Table '{table_id}' is not supported by BaostockProvider.")

        # 1. 路由逻辑：基础信息表为非时变 fields 宽表，无需日期边界解析
        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "basic":
            return self._fetch_basic(table_id, symbol)

        # 2. 参数标准化与默认时间边界
        start_date, end_date = self._normalize_fetch_dates(table_id, start_date, end_date)

        # 3. 路由逻辑：基于结构化属性 domain 分发
        if domain == "kline":
            return self._fetch_kline(table_id, symbol, start_date, end_date, **kwargs)
        elif domain == "adj_factor":
            return self._fetch_adj_factor(table_id, symbol, start_date, end_date, **kwargs)
        else:
            raise NotImplementedError(f"Table category not supported by Baostock: {table_id}")

    def _fetch_basic(self, table_id: str, symbol: str) -> pl.DataFrame:
        """
        私有方法：下载标的基础信息表 (Fields)

        调用 bs.query_stock_basic 获取 ['code', 'code_name', 'ipoDate', 'outDate', 'type', 'status']，
        保留全量原始字段并归一化为跨源基准 6 列 + type。
        """
        market = ProviderManager.get_table_attrs(table_id).get("market", "")
        if market == "ashare":
            target_type = "1"
        elif market == "aindex":
            target_type = "2"
        else:
            raise ValueError(f"Unsupported Universe market '{market}' for table '{table_id}'.")

        cleaned_symbol = str(symbol or "").strip()
        if cleaned_symbol == "_ALL_" or not cleaned_symbol:
            data_list = self._safe_bs_fetch_rows(bs.query_stock_basic)
        else:
            data_list = self._safe_bs_fetch_rows(bs.query_stock_basic, code=cleaned_symbol)

        symbols: list[str] = []
        names: list[str | None] = []
        exchanges: list[str | None] = []
        list_dates: list[str | None] = []
        delist_dates: list[str | None] = []
        statuses: list[str | None] = []
        types: list[str | None] = []

        def _opt_str(val: Any) -> str | None:
            if val is None:
                return None
            cleaned = str(val).strip()
            return cleaned if cleaned else None

        for row in data_list:
            if len(row) < 6:
                continue
            row_type = _opt_str(row[4])
            if row_type != target_type:
                continue
            sym = _opt_str(row[0])
            if not sym:
                continue
            sym = sym.lower()
            symbols.append(sym)
            names.append(_opt_str(row[1]))
            exchanges.append((sym.split(".", 1)[0].strip().upper() or None) if "." in sym else None)
            list_dates.append(_opt_str(row[2]))
            delist_dates.append(_opt_str(row[3]))
            statuses.append(_opt_str(row[5]))
            types.append(row_type)

        if not symbols:
            return pl.DataFrame(schema=_EMPTY_BASIC_SCHEMA)

        return pl.DataFrame(
            {
                "symbol": symbols,
                "name": names,
                "exchange": exchanges,
                "list_date": list_dates,
                "delist_date": delist_dates,
                "status": statuses,
                "type": types,
            },
            schema=_EMPTY_BASIC_SCHEMA,
        ).sort("symbol")

    def _fetch_kline(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
        """
        私有方法：下载 K 线数据
        """
        attrs = ProviderManager.get_table_attrs(table_id)
        market = attrs.get("market", "")
        is_index = market == "aindex"

        freq_raw = attrs.get("freq", "1d")
        adj_raw = attrs.get("adj", "raw")
        
        # 映射频率
        freq_map = {'1d': 'd', '5m': '5'}
        freq = freq_map.get(freq_raw, 'd')
        is_day = (freq == 'd')
        
        # 映射复权
        adj_map = {'raw': '3', 'adj': '1'}
        adj = adj_map.get(adj_raw, '3')
        
        # Baostock K 线字段定义
        if is_index:
            # 指数 K 线字段 (日线) - 剔除返回 0 的无用字段
            #day_fields = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg"
            day_fields = "date,code,open,high,low,close,preclose,volume,amount,turn,pctChg"
            fields = day_fields
        else:
            # 个股 K 线字段 (日线, 五分钟)
            day_fields = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,pctChg,peTTM,pbMRQ,psTTM,pcfNcfTTM,isST"
            min_fields = "date,time,code,open,high,low,close,volume,amount,adjustflag"
            fields = day_fields if is_day else min_fields
        
        # 指数数据通常没有复权，强制使用不复权 (raw)
        if is_index:
            # 1. 校验复权：指数仅支持 raw，显式拦截其他请求
            if adj_raw != 'raw':
                raise ValueError(f"Baostock indices only support 'raw' (unadjusted) data, but '{adj_raw}' was requested for {symbol}.")
            
            # 2. 校验频率：指数仅支持日线，分钟数据极其不完整且不受官方正式支持，统一拦截
            if freq != 'd':
                raise ValueError(f"Baostock doesn't support reliable minute kline for indices: {symbol}.")
            
            adj = "3"
        
        logger.debug(f"Fetching {symbol} ({market}) kline from Baostock: {start_date} to {end_date} (freq={freq}, adj={adj})")
        
        data_list = self._safe_bs_fetch_rows(
            bs.query_history_k_data_plus,
            symbol, fields,
            start_date=start_date, end_date=end_date,
            frequency=freq, adjustflag=adj,
        )
            
        df = pl.DataFrame(data_list, schema={f: pl.String for f in fields.split(',')}, orient="row")
        
        # 字段清洗与重命名（无论是空数据还是有数据都需要重命名）
        rename_map = {
            "code": "symbol",
            "pctChg": "change_pct",
            "turn": "turnover_rate",
            "tradestatus": "trade_status",
            "isST": "is_st",
            "peTTM": "pe_ttm",
            "pbMRQ": "pb_mrq",
            "psTTM": "ps_ttm",
            "pcfNcfTTM": "pcf_ncf_ttm"
        }
        # 只重命名存在的列
        actual_rename = {k: v for k, v in rename_map.items() if k in df.columns}
        df = df.rename(actual_rename)
        
        
        # 处理 adjustflag 映射 (1:adj, 2:qfq, 3:raw)
        if "adjustflag" in df.columns:
            # 强制拦截前复权
            if (df["adjustflag"] == "2").any():
                raise ValueError("Detect Forward Adjustment (qfq) data, which is FORBIDDEN in this system.")
            
            df = df.with_columns(
                pl.col("adjustflag").replace_strict(
                    {"1": "adj", "3": "raw"}, default="unknown"
                ).alias("adjust_flag")
            ).drop("adjustflag")

        # 转换为数值类型（Baostock 返回的全是字符串）
        numeric_cols = [
            "open", "high", "low", "close", "preclose", "volume", "amount", 
            "change_pct", "turnover_rate", "pe_ttm", "pb_mrq", "ps_ttm", "pcf_ncf_ttm"
        ]
        for col in numeric_cols:
            if col in df.columns:
                df = df.with_columns(pl.col(col).cast(pl.Float64, strict=False))

        # 转换 is_st 为布尔类型 (Baostock "1" -> True, "0" -> False)
        if "is_st" in df.columns:
            df = df.with_columns(
                pl.when(pl.col("is_st") == "1").then(True).otherwise(False).cast(pl.Boolean).alias("is_st")
            )

        # 数据清洗与标准化
        # 强制将日线日期对齐至收盘时间 15:00:00，以确保分区边界安全
        tz = self.get_table_timezone(table_id)
        if is_day:
            return DataCleaner.standardize(df, "date", time_fmt="%Y-%m-%d",
                                         source_tz=tz, display_tz=tz, time_shift_hours=15)
        else:
            # Baostock 分钟线 time 格式: YYYYMMDDHHMMSSsss (无小数点)
            # 此时 date 列是多余的，一并删除
            if "date" in df.columns:
                df = df.drop("date")
            return DataCleaner.standardize(df, "time", time_fmt="%Y%m%d%H%M%S%3f",
                                         source_tz=tz, display_tz=tz)

    def _fetch_adj_factor(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
        """
        私有方法：下载复权因子数据 (Event)
        
        调用 bs.query_adjust_factor 接口获取指定股票的复权因子。
        按照清洗规范：
        1. 时间轴锚定：选用 dividOperateDate 作为时间主轴
        2. 字段物理剔除：删除 foreAdjustFactor 和 adjustFactor
        3. 字段保留与重命名：保留 backAdjustFactor 重命名为 back_adj_factor
        4. 类型强制转换：转换为 Float64
        5. 标准化清洗：通过 DataCleaner.standardize 补齐双时间轴字段
        """
        # Baostock 返回字段: code, dividOperateDate, foreAdjustFactor, backAdjustFactor, adjustFactor
        # 先获取所有字段，然后选择需要的字段
        all_fields = "code,dividOperateDate,foreAdjustFactor,backAdjustFactor,adjustFactor"
        
        logger.debug(f"Fetching {symbol} adj_factor from Baostock: {start_date} to {end_date}")
        
        # 调用 Baostock 复权因子查询接口并完整翻页校验
        data_list = self._safe_bs_fetch_rows(
            bs.query_adjust_factor,
            code=symbol, start_date=start_date, end_date=end_date,
        )
        
        # 使用所有字段创建 DataFrame
        df = pl.DataFrame(data_list, schema={f: pl.String for f in all_fields.split(',')}, orient="row")
        
        # 按照要求，只保留需要的字段并重命名
        # 1. 选择需要的列
        df = df.select(["code", "dividOperateDate", "backAdjustFactor"])
        
        # 2. 重命名字段
        rename_map = {
            "code": "symbol",
            "dividOperateDate": "date",
            "backAdjustFactor": "back_adj_factor"
        }
        df = df.rename(rename_map)
        
        # 转换为数值类型（复权因子必须是浮点数）
        # 处理可能的空值
        if "back_adj_factor" in df.columns:
            df = df.with_columns(
                pl.col("back_adj_factor")
                .cast(pl.Float64, strict=False)
            )
        
        # 数据清洗与标准化
        tz = self.get_table_timezone(table_id)
        return DataCleaner.standardize(df, "date", time_fmt="%Y-%m-%d",
                                       source_tz=tz, display_tz=tz, time_shift_hours=15)

