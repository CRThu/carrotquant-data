"""东财数据源驱动实现。

对接接口:
  - push2:       https://push2.eastmoney.com (板块列表/成分股)
  - datacenter:  https://datacenter-web.eastmoney.com/api/data/v1/get (龙虎榜/机构交易)

支持以下 table_id:
  - ashare.concept.eastmoney       (EV) 概念板块成分股
  - ashare.industry.eastmoney      (EV) 行业板块成分股
  - ashare.dragon_tiger.eastmoney  (EV) 龙虎榜
  - ashare.inst_trade.eastmoney    (EV) 机构买卖每日统计

akshare 同款接口:
  - 板块列表: stock_board_concept_name_em / stock_board_industry_name_em
  - 板块成分股: stock_board_concept_cons_em / stock_board_industry_cons_em
  - 龙虎榜: stock_lhb_detail_em
  - 机构交易: stock_jgdy_tj_em

目标地址:
  - 板块: https://quote.eastmoney.com/center/boardlist.html#concept_board
  - 龙虎榜: https://data.eastmoney.com/stock/lhb.html
  - 机构交易: https://data.eastmoney.com/stock/jgmy.html

浏览器测试:
  - push2: https://push2.eastmoney.com/webguest/api/qt/clist/get?np=1&fltt=1&invt=2&fs=m:90+t:3+f:!50&fields=f12,f13,f14&fid=f3&pn=1&pz=5&po=1&dect=1&ut=fa5fd1943c7b386f172d6893dbfba10b
  - datacenter: https://datacenter-web.eastmoney.com/api/data/v1/get?sortColumns=SECURITY_CODE,TRADE_DATE&sortTypes=1,-1&pageSize=50&pageNumber=1&reportName=RPT_DAILYBILLBOARD_DETAILSNEW&columns=SECURITY_CODE,SECUCODE,SECURITY_NAME_ABBR,TRADE_DATE,EXPLAIN,CLOSE_PRICE,CHANGE_RATE,BILLBOARD_NET_AMT,BILLBOARD_BUY_AMT,BILLBOARD_SELL_AMT,BILLBOARD_DEAL_AMT,ACCUM_AMOUNT,DEAL_NET_RATIO,DEAL_AMOUNT_RATIO,TURNOVERRATE,FREE_MARKET_CAP,EXPLANATION,D1_CLOSE_ADJCHRATE,D2_CLOSE_ADJCHRATE,D5_CLOSE_ADJCHRATE,D10_CLOSE_ADJCHRATE,SECURITY_TYPE_CODE&source=WEB&client=WEB&filter=(TRADE_DATE<='2026-06-18')(TRADE_DATE>='2026-01-01')
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.provider.base import BaseProvider
from cq.data.provider.provider_manager import ProviderManager, register_provider, register_table
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.em_primitives import (
    BOARD_CONS_COLUMNS,
    BOARD_FIELDS,
    BOARD_FIELD_MAP,
    CONS_FIELDS,
    CONS_FIELD_MAP,
    EM_POST_CLOSE_SHIFT_HOURS,
    INST_COLUMNS,
    INST_FIELD_MAP,
    INST_NUM_COLS,
    LHB_COLUMNS,
    LHB_FIELD_MAP,
    LHB_NUM_COLS,
    board_fs,
    clean_code,
    fetch_board_cons,
    fetch_board_list,
    fetch_datacenter_all_pages,
    fetch_datacenter_paginated,
    to_standard_symbol,
)
from cq.data.provider.em_utils import em_push2, em_datacenter
from zoneinfo import ZoneInfo


@register_provider(
    "eastmoney",
    name="东方财富",
    description="东方财富概念/行业板块成分股、龙虎榜与机构交易数据源",
    timezone="Asia/Shanghai",
)
@register_table("ashare.concept", category="fields", sort_keys=["board_code", "board_name", "symbol"], market="ashare", domain="concept", name="概念板块成分", description="概念板块代码与成分股映射")
@register_table("ashare.industry", category="fields", sort_keys=["board_code", "board_name", "symbol"], market="ashare", domain="industry", name="行业板块成分", description="行业板块成分股映射")
@register_table("ashare.dragon_tiger", category="events", market="ashare", domain="dragon_tiger", name="龙虎榜每日明细", description="机构与营业部每日上榜明细")
@register_table("ashare.inst_trade", category="events", market="ashare", domain="inst_trade", name="机构交易明细", description="机构席位买卖交易明细")
class EastMoneyProvider(BaseProvider):
    """东财数据源驱动，对接 push2 / datacenter-web 接口。"""

    _BOARD_FIELDS = BOARD_FIELDS
    _BOARD_FIELD_MAP = BOARD_FIELD_MAP

    # 板块列表缓存: {board_type: {"board_code": "board_name"}}
    _board_name_cache: dict[str, dict[str, str]] = {}

    _CONS_FIELDS = CONS_FIELDS
    _CONS_FIELD_MAP = CONS_FIELD_MAP

    _LHB_FIELD_MAP = LHB_FIELD_MAP
    _INST_FIELD_MAP = INST_FIELD_MAP
    _LHB_COLUMNS = LHB_COLUMNS
    _INST_COLUMNS = INST_COLUMNS

    def get_all_symbols(self, table_id: str) -> list[str]:
        """发现全量代码。市场宽表返回 ['_ALL_']，板块成分股表返回板块代码列表。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by EastMoneyProvider.")

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain in ("dragon_tiger", "inst_trade"):
            return ["_ALL_"]

        # 板块成分股表：逐板块拉取，返回板块代码列表
        board_type = self._detect_board_type(table_id)
        name_map = self._fetch_board_list(board_type)
        symbols = sorted(name_map.keys())
        logger.info(f"Discovered {len(symbols)} boards for {table_id}")
        return symbols

    def fetch(
        self, table_id: str, symbol: str, start_date: Any, end_date: Any, **kwargs
    ) -> pl.DataFrame:
        """根据结构化属性 domain 路由至具体的下载逻辑。"""
        if table_id not in self.get_supported_tables():
            raise ValueError(f"Table '{table_id}' is not supported by EastMoneyProvider.")

        # 参数标准化：按表级市场时区转换毫秒戳与默认起止边界
        start_date, end_date = self._normalize_fetch_dates(table_id, start_date, end_date)
        tz = self.get_table_timezone(table_id)

        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain == "concept":
            return self._fetch_board_cons_df("concept", symbol)
        elif domain == "industry":
            return self._fetch_board_cons_df("industry", symbol)
        elif domain == "dragon_tiger":
            return self._fetch_dragon_tiger(start_date, end_date, tz=tz, **kwargs)
        elif domain == "inst_trade":
            return self._fetch_inst_trade(start_date, end_date, tz=tz, **kwargs)
        else:
            raise NotImplementedError(f"Table '{table_id}' not implemented.")

    # -----------------------------------------------------------------------
    # 板块相关
    # -----------------------------------------------------------------------

    def _detect_board_type(self, table_id: str) -> str:
        """从结构化属性 domain 获取板块类型 (concept / industry)。"""
        domain = ProviderManager.get_table_attrs(table_id).get("domain")
        if domain in ("concept", "industry"):
            return str(domain)
        raise ValueError(f"Cannot detect board type from {table_id}")

    def _board_fs(self, board_type: str) -> str:
        """板块列表的 fs 参数。"""
        return board_fs(board_type)

    def _fetch_board_list(self, board_type: str) -> dict[str, str]:
        """从 push2 接口拉取板块列表，返回 {"board_code": "board_name"}。"""
        if board_type in self._board_name_cache:
            return self._board_name_cache[board_type]

        result = fetch_board_list(board_type, push2_fn=em_push2)
        if result:
            self._board_name_cache[board_type] = result
        return result

    def _fetch_board_cons(self, board_type: str, board_code: str) -> list[dict]:
        """从 push2 接口拉取指定板块的成分股。"""
        return fetch_board_cons(board_type, board_code, push2_fn=em_push2)

    def _fetch_board_cons_df(self, board_type: str, board_code: str) -> pl.DataFrame:
        """拉取板块成分股，返回标准化 Polars DataFrame。

        当 board_code 为 '_ALL_' 时，自动遍历全量板块并合并。
        板块成分股为静态列表数据，无事件时间属性，不生成 timestamp/datetime 列。
        主键: [board_code, symbol]，列顺序: [board_code, board_name, symbol, stock_name]
        """
        # 支持全量板块遍历 ('_ALL_')
        if board_code == "_ALL_":
            name_map = self._fetch_board_list(board_type)
            dfs = []
            for b_code in name_map.keys():
                sub_df = self._fetch_board_cons_df(board_type, b_code)
                if not sub_df.is_empty():
                    dfs.append(sub_df)
            if not dfs:
                return pl.DataFrame(schema={
                    "board_code": pl.String, "board_name": pl.String,
                    "symbol": pl.String, "stock_name": pl.String,
                })
            return pl.concat(dfs)

        cons = self._fetch_board_cons(board_type, board_code)
        # 创建 DataFrame，指定 schema（空数据时也保持列结构）
        cons_cols = list(self._CONS_FIELD_MAP.values())
        df = pl.DataFrame(cons, schema={c: pl.String for c in cons_cols})
        # 从缓存查 board_name
        name_map = self._fetch_board_list(board_type)
        board_name = name_map.get(board_code, "")
        # 添加 board_code 和 board_name 列
        df = df.with_columns([
            pl.lit(board_code).alias("board_code"),
            pl.lit(board_name).alias("board_name"),
        ])
        # symbol 标准化
        df = df.with_columns(
            pl.col("symbol").map_elements(self._to_standard_symbol, return_dtype=pl.String).alias("symbol")
        )
        # 主键列置前: [board_code, board_name, symbol, stock_name]
        return df.select(BOARD_CONS_COLUMNS)

    # -----------------------------------------------------------------------
    # 龙虎榜
    # -----------------------------------------------------------------------

    def _fetch_dragon_tiger(
        self, start_date: str, end_date: str, **kwargs
    ) -> pl.DataFrame:
        """批量拉取龙虎榜数据，返回标准化 Polars DataFrame。"""
        code = kwargs.get("code")
        tz = kwargs.get("tz", "Asia/Shanghai")

        if not end_date:
            end_date = datetime.now(ZoneInfo(tz)).strftime("%Y-%m-%d")
        if not start_date:
            start_date = "1970-01-01"

        code_filter = ""
        if code:
            code_filter = f'(SECURITY_CODE="{self._clean_code(code)}")'

        all_rows = self._fetch_datacenter_paginated(
            "RPT_DAILYBILLBOARD_DETAILSNEW",
            self._LHB_COLUMNS,
            start_date, end_date, code_filter,
            sort_columns="SECURITY_CODE,TRADE_DATE",
            sort_types="1,-1",
        )

        # 创建 DataFrame，指定 schema（空数据时也保持列结构）
        lhb_cols = [c.strip() for c in self._LHB_COLUMNS.split(",")]
        df = pl.DataFrame(all_rows, schema={c: pl.String for c in lhb_cols})

        # 日期格式化
        if "TRADE_DATE" in df.columns:
            df = df.with_columns(
                pl.col("TRADE_DATE").str.slice(0, 10).alias("TRADE_DATE")
            )

        # 数值类型转换
        for col in LHB_NUM_COLS:
            if col in df.columns:
                df = df.with_columns(pl.col(col).cast(pl.Float64, strict=False))

        # 重命名
        actual_rename = {k: v for k, v in self._LHB_FIELD_MAP.items() if k in df.columns}
        df = df.rename(actual_rename)

        # symbol 标准化
        if "symbol" in df.columns:
            df = df.with_columns(
                pl.col("symbol").map_elements(self._to_standard_symbol, return_dtype=pl.String)
            )

        # 标准化时间轴：盘后常规发布（保守取 18:00 CST，日线 open 撮合配 align_by="day"，分钟线配 "asof"）
        if "trade_date" in df.columns:
            df = DataCleaner.standardize(
                df, "trade_date", time_fmt="%Y-%m-%d",
                source_tz=tz, display_tz=tz,
                time_shift_hours=EM_POST_CLOSE_SHIFT_HOURS,
            )

        return df

    # -----------------------------------------------------------------------
    # 机构交易
    # -----------------------------------------------------------------------

    def _fetch_inst_trade(
        self, start_date: str, end_date: str, **kwargs
    ) -> pl.DataFrame:
        """批量拉取机构买卖每日统计，返回标准化 Polars DataFrame。"""
        code = kwargs.get("code")
        tz = kwargs.get("tz", "Asia/Shanghai")

        if not end_date:
            end_date = datetime.now(ZoneInfo(tz)).strftime("%Y-%m-%d")
        if not start_date:
            start_date = "1970-01-01"

        code_filter = ""
        if code:
            code_filter = f'(SECURITY_CODE="{self._clean_code(code)}")'

        all_rows = self._fetch_datacenter_paginated(
            "RPT_ORGANIZATION_TRADE_DETAILSNEW",
            self._INST_COLUMNS,
            start_date, end_date, code_filter,
            sort_columns="TRADE_DATE,SECURITY_CODE",
            sort_types="1,1",
        )

        # 创建 DataFrame，指定 schema（空数据时也保持列结构）
        inst_cols = [c.strip() for c in self._INST_COLUMNS.split(",")]
        df = pl.DataFrame(all_rows, schema={c: pl.String for c in inst_cols})

        # 日期格式化
        if "TRADE_DATE" in df.columns:
            df = df.with_columns(
                pl.col("TRADE_DATE").str.slice(0, 10).alias("TRADE_DATE")
            )

        # 数值类型转换
        for col in INST_NUM_COLS:
            if col in df.columns:
                df = df.with_columns(pl.col(col).cast(pl.Float64, strict=False))

        # 重命名
        actual_rename = {k: v for k, v in self._INST_FIELD_MAP.items() if k in df.columns}
        df = df.rename(actual_rename)

        # symbol 标准化
        if "symbol" in df.columns:
            df = df.with_columns(
                pl.col("symbol").map_elements(self._to_standard_symbol, return_dtype=pl.String)
            )

        # 标准化时间轴：盘后常规发布（保守取 18:00 CST，日线 open 撮合配 align_by="day"，分钟线配 "asof"）
        if "trade_date" in df.columns:
            df = DataCleaner.standardize(
                df, "trade_date", time_fmt="%Y-%m-%d",
                source_tz=tz, display_tz=tz,
                time_shift_hours=EM_POST_CLOSE_SHIFT_HOURS,
            )

        return df

    # -----------------------------------------------------------------------
    # datacenter 通用分页拉取
    # -----------------------------------------------------------------------

    def _fetch_datacenter_paginated(
        self,
        report_name: str,
        columns: str,
        start_date: str,
        end_date: str,
        code_filter: str,
        sort_columns: str,
        sort_types: str = "1,-1",
        page_size: int = 500,
    ) -> list[dict]:
        """按月分批 + 自动分页拉取 datacenter 数据。"""
        return fetch_datacenter_paginated(
            report_name,
            columns,
            start_date,
            end_date,
            code_filter,
            sort_columns,
            sort_types,
            page_size,
            datacenter_fn=em_datacenter,
        )

    def _fetch_datacenter_all_pages(
        self,
        report_name: str,
        columns: str,
        filter_str: str,
        sort_columns: str,
        sort_types: str,
        page_size: int,
    ) -> list[dict]:
        """自动分页拉取，直到拿完所有数据。"""
        return fetch_datacenter_all_pages(
            report_name,
            columns,
            filter_str,
            sort_columns,
            sort_types,
            page_size,
            datacenter_fn=em_datacenter,
        )

    # -----------------------------------------------------------------------
    # 工具方法
    # -----------------------------------------------------------------------

    @staticmethod
    def _clean_code(code: str) -> str:
        """去掉 SH/SZ/BJ 前后缀，只留6位纯数字。"""
        return clean_code(code)

    @staticmethod
    def _to_standard_symbol(code: str) -> str:
        """将纯数字股票代码转换为标准格式 (sh./sz./bj. 前缀)。"""
        return to_standard_symbol(code)
