"""东财数据采集共享原语（无状态纯函数，零 Polars / 离线框架依赖）。

供离线 EastMoneyProvider 与 Living 实时/盘后服务共同复用，
避免字段映射、分页逻辑与代码标准化散装重复。
"""

from __future__ import annotations

import calendar
import math
from datetime import datetime
from typing import Any, Callable

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.provider.em_utils import em_datacenter, em_push2

# ---------------------------------------------------------------------------
# 常量与字段契约
# ---------------------------------------------------------------------------

# 龙虎榜 / 机构买卖盘后保守发布小时偏移（18:00 CST）
EM_POST_CLOSE_SHIFT_HOURS = 18

# push2 板块列表与成分股字段契约
# 板块 fs 参数: m:90 t:3 f:!50 = 概念板块; m:90 t:2 f:!50 = 行业板块
BOARD_FIELDS = "f12,f14"  # f12=板块代码, f14=板块名称
BOARD_FIELD_MAP = {"f12": "board_code", "f14": "board_name"}

# 成分股 fs 参数: b:{board_code} f:!50 = 板块成分股
CONS_FIELDS = "f12,f14"   # f12=股票代码, f14=股票名称
CONS_FIELD_MAP = {"f12": "symbol", "f14": "stock_name"}
BOARD_CONS_COLUMNS = ["board_code", "board_name", "symbol", "stock_name"]

# 龙虎榜字段映射 (报表: RPT_DAILYBILLBOARD_DETAILSNEW)
LHB_FIELD_MAP = {
    "SECURITY_CODE": "symbol",                  # 股票代码
    "SECURITY_NAME_ABBR": "stock_name",         # 股票简称
    "TRADE_DATE": "trade_date",                 # 上榜日期
    "EXPLAIN": "explain",                       # 解读 (买一主买等)
    "CLOSE_PRICE": "close_price",               # 收盘价
    "CHANGE_RATE": "change_rate",               # 涨跌幅
    "BILLBOARD_NET_AMT": "net_amount",          # 龙虎榜净买额
    "BILLBOARD_BUY_AMT": "buy_amount",          # 龙虎榜买入额
    "BILLBOARD_SELL_AMT": "sell_amount",        # 龙虎榜卖出额
    "BILLBOARD_DEAL_AMT": "deal_amount",        # 龙虎榜成交额
    "ACCUM_AMOUNT": "market_amount",            # 市场总成交额
    "DEAL_NET_RATIO": "deal_net_ratio",         # 净买额占总成交比
    "DEAL_AMOUNT_RATIO": "deal_amount_ratio",   # 成交额占总成交比
    "TURNOVERRATE": "turnover_rate",            # 换手率
    "FREE_MARKET_CAP": "float_market_cap",      # 流通市值
    "EXPLANATION": "explanation",               # 上榜原因
    "D1_CLOSE_ADJCHRATE": "day1_change_rate",   # 上榜后1日涨跌幅
    "D2_CLOSE_ADJCHRATE": "day2_change_rate",   # 上榜后2日涨跌幅
    "D5_CLOSE_ADJCHRATE": "day5_change_rate",   # 上榜后5日涨跌幅
    "D10_CLOSE_ADJCHRATE": "day10_change_rate", # 上榜后10日涨跌幅
}

LHB_COLUMNS = (
    "ACCUM_AMOUNT,"        # 市场总成交额
    "BILLBOARD_BUY_AMT,"   # 龙虎榜买入额
    "BILLBOARD_DEAL_AMT,"  # 龙虎榜成交额
    "BILLBOARD_NET_AMT,"   # 龙虎榜净买额
    "BILLBOARD_SELL_AMT,"  # 龙虎榜卖出额
    "CHANGE_RATE,"         # 涨跌幅
    "CLOSE_PRICE,"         # 收盘价
    "D1_CLOSE_ADJCHRATE,"  # 上榜后1日涨跌幅
    "D2_CLOSE_ADJCHRATE,"  # 上榜后2日涨跌幅
    "D5_CLOSE_ADJCHRATE,"  # 上榜后5日涨跌幅
    "D10_CLOSE_ADJCHRATE," # 上榜后10日涨跌幅
    "DEAL_AMOUNT_RATIO,"   # 成交额占总成交比
    "DEAL_NET_RATIO,"      # 净买额占总成交比
    "EXPLAIN,"             # 解读 (买一主买等)
    "EXPLANATION,"         # 上榜原因
    "FREE_MARKET_CAP,"     # 流通市值
    "SECURITY_CODE,"       # 股票代码
    "SECURITY_NAME_ABBR,"  # 股票简称
    "TRADE_DATE,"          # 上榜日期
    "TURNOVERRATE"         # 换手率
)

LHB_NUM_COLS = (
    "BILLBOARD_NET_AMT",
    "BILLBOARD_BUY_AMT",
    "BILLBOARD_SELL_AMT",
    "BILLBOARD_DEAL_AMT",
    "ACCUM_AMOUNT",
    "FREE_MARKET_CAP",
    "D1_CLOSE_ADJCHRATE",
    "D2_CLOSE_ADJCHRATE",
    "D5_CLOSE_ADJCHRATE",
    "D10_CLOSE_ADJCHRATE",
    "CHANGE_RATE",
    "TURNOVERRATE",
    "DEAL_NET_RATIO",
    "DEAL_AMOUNT_RATIO",
    "CLOSE_PRICE",
)

# 机构交易字段映射 (报表: RPT_ORGANIZATION_TRADE_DETAILSNEW)
INST_FIELD_MAP = {
    "SECURITY_CODE": "symbol",                  # 股票代码
    "SECURITY_NAME_ABBR": "stock_name",         # 股票简称
    "CLOSE_PRICE": "close_price",               # 收盘价
    "CHANGE_RATE": "change_rate",               # 涨跌幅
    "BUY_TIMES": "buy_times",                   # 买方机构数
    "SELL_TIMES": "sell_times",                 # 卖方机构数
    "BUY_AMT": "buy_amount",                    # 机构买入总额
    "SELL_AMT": "sell_amount",                  # 机构卖出总额
    "NET_BUY_AMT": "net_buy_amount",            # 机构买入净额
    "ACCUM_AMOUNT": "market_amount",            # 市场总成交额
    "RATIO": "ratio",                           # 机构净买额占总成交额比
    "TURNOVERRATE": "turnover_rate",            # 换手率
    "FREECAP": "float_market_cap",              # 流通市值
    "EXPLANATION": "explanation",               # 上榜原因
    "TRADE_DATE": "trade_date",                 # 上榜日期
    "D1_CLOSE_ADJCHRATE": "day1_change_rate",   # 上榜后1日涨跌幅
    "D2_CLOSE_ADJCHRATE": "day2_change_rate",   # 上榜后2日涨跌幅
    "D3_CLOSE_ADJCHRATE": "day3_change_rate",   # 上榜后3日涨跌幅
    "D5_CLOSE_ADJCHRATE": "day5_change_rate",   # 上榜后5日涨跌幅
    "D10_CLOSE_ADJCHRATE": "day10_change_rate", # 上榜后10日涨跌幅
}

INST_COLUMNS = (
    "ACCUM_AMOUNT,"        # 市场总成交额
    "BUY_AMT,"             # 机构买入总额
    "BUY_TIMES,"           # 买方机构数
    "CHANGE_RATE,"         # 涨跌幅
    "CLOSE_PRICE,"         # 收盘价
    "EXPLANATION,"         # 上榜原因
    "FREECAP,"             # 流通市值
    "NET_BUY_AMT,"         # 机构买入净额
    "RATIO,"               # 机构净买额占总成交额比
    "SECURITY_CODE,"       # 股票代码
    "SECURITY_NAME_ABBR,"  # 股票简称
    "SELL_AMT,"            # 机构卖出总额
    "SELL_TIMES,"          # 卖方机构数
    "TRADE_DATE,"          # 上榜日期
    "TURNOVERRATE,"        # 换手率
    "D1_CLOSE_ADJCHRATE,"  # 上榜后1日涨跌幅
    "D2_CLOSE_ADJCHRATE,"  # 上榜后2日涨跌幅
    "D3_CLOSE_ADJCHRATE,"  # 上榜后3日涨跌幅
    "D5_CLOSE_ADJCHRATE,"  # 上榜后5日涨跌幅
    "D10_CLOSE_ADJCHRATE"  # 上榜后10日涨跌幅
)

INST_NUM_COLS = (
    "CLOSE_PRICE",
    "CHANGE_RATE",
    "BUY_TIMES",
    "SELL_TIMES",
    "BUY_AMT",
    "SELL_AMT",
    "NET_BUY_AMT",
    "ACCUM_AMOUNT",
    "RATIO",
    "TURNOVERRATE",
    "FREECAP",
    "D1_CLOSE_ADJCHRATE",
    "D2_CLOSE_ADJCHRATE",
    "D3_CLOSE_ADJCHRATE",
    "D5_CLOSE_ADJCHRATE",
    "D10_CLOSE_ADJCHRATE",
)

XDXR_FIELD_MAP = {
    "SECURITY_CODE": "symbol",                  # 股票代码
    "SECURITY_NAME_ABBR": "stock_name",         # 股票简称
    "EX_DIVIDEND_DATE": "trade_date",           # 除权除息日
    "EQUITY_RECORD_DATE": "record_date",        # 股权登记日
    "PLAN_NOTICE_DATE": "plan_notice_date",     # 预案公告日
    "PRETAX_BONUS_RMB": "cash_div_per_10",      # 税前每10股派息(元)
    "BONUS_IT_RATIO": "bonus_it_ratio",         # 每10股送转总比例
    "BONUS_RATIO": "bonus_ratio",               # 每10股送股比例
    "IT_RATIO": "transfer_ratio",               # 每10股转增比例
    "IMPL_PLAN_PROFILE": "plan_profile",        # 分红送转方案说明
}

XDXR_COLUMNS = ",".join(XDXR_FIELD_MAP.keys())

XDXR_NUM_COLS = (
    "PRETAX_BONUS_RMB",
    "BONUS_IT_RATIO",
    "BONUS_RATIO",
    "IT_RATIO",
)


def build_datacenter_schema(field_map: dict[str, str], num_cols: tuple[str, ...]) -> dict[str, str]:
    """依据字段映射与数值列定义生成显式 Schema（避免 T+0 全空列被推断为 Null）。"""
    num_set = set(num_cols)
    return {
        dst_col: ("Float64" if src_col in num_set else "String")
        for src_col, dst_col in field_map.items()
    }


LHB_SCHEMA: dict[str, str] = build_datacenter_schema(LHB_FIELD_MAP, LHB_NUM_COLS)
INST_SCHEMA: dict[str, str] = build_datacenter_schema(INST_FIELD_MAP, INST_NUM_COLS)
XDXR_SCHEMA: dict[str, str] = build_datacenter_schema(XDXR_FIELD_MAP, XDXR_NUM_COLS)
BOARD_CONS_SCHEMA: dict[str, str] = {col: "String" for col in BOARD_CONS_COLUMNS}


# ---------------------------------------------------------------------------
# 代码与参数工具
# ---------------------------------------------------------------------------


def clean_code(code: str) -> str:
    """去掉 SH/SZ/BJ 前后缀（含带点格式），只留 6 位纯数字。"""
    clean = code.strip().upper()
    for prefix in ("SH.", "SZ.", "BJ.", "SH", "SZ", "BJ"):
        if clean.startswith(prefix):
            clean = clean[len(prefix) :]
            break
    for suffix in (".SH", ".SZ", ".BJ"):
        if clean.endswith(suffix):
            clean = clean[: -len(suffix)]
            break
    return clean


def to_standard_symbol(code: str) -> str:
    """将纯数字股票代码转换为标准格式 (sh./sz./bj. 前缀)。"""
    raw = str(code).strip()
    if raw.startswith("6"):
        return f"sh.{raw}"
    if raw.startswith(("8", "4", "92")):
        return f"bj.{raw}"
    return f"sz.{raw}"


def board_fs(board_type: str) -> str:
    """板块列表的 push2 fs 参数。"""
    if board_type == "concept":
        return "m:90 t:3 f:!50"
    if board_type == "industry":
        return "m:90 t:2 f:!50"
    raise ValueError(f"Unknown board type: {board_type}")


def _to_float_or_none(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# 板块采集原语
# ---------------------------------------------------------------------------


def fetch_board_list(
    board_type: str,
    *,
    push2_fn: Callable[..., Any] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> dict[str, str]:
    """从 push2 接口拉取板块列表，返回 ``{board_code: board_name}``。"""
    if should_stop is not None and should_stop():
        raise InterruptedError(f"Aborted board_list fetch ({board_type}) due to stop signal")
    push2_fn = push2_fn or em_push2
    fs = board_fs(board_type)
    params = {
        "pn": "1",
        "pz": "100",
        "po": "1",
        "np": "1",
        "ut": "bd1d9ddb04089700cf9c27f6f7426281",
        "fltt": "2",
        "invt": "2",
        "fid": "f12",
        "fs": fs,
        "fields": BOARD_FIELDS,
    }
    r = push2_fn(params=params, timeout=15)
    data_json = r.json()
    data_block = data_json.get("data") if isinstance(data_json, dict) else None
    if not data_block or not isinstance(data_block, dict):
        return {}

    diff = data_block.get("diff") or []
    total = data_block.get("total") or 0
    if not diff:
        return {}

    per_page = len(diff)
    total_page = math.ceil(total / per_page) if per_page > 0 else 1
    all_rows = list(diff)

    for page in range(2, total_page + 1):
        if should_stop is not None and should_stop():
            raise InterruptedError(f"Aborted board_list pagination ({board_type}) due to stop signal")
        params["pn"] = str(page)
        r = push2_fn(params=params, timeout=15)
        d_json = r.json()
        d_block = d_json.get("data") if isinstance(d_json, dict) else None
        page_diff = d_block.get("diff") if isinstance(d_block, dict) else None
        if not page_diff:
            raise RuntimeError(
                f"EastMoney board_list({board_type}) pagination truncated at page {page}/{total_page}"
            )
        all_rows.extend(page_diff)

    return {row["f12"]: row["f14"] for row in all_rows}


def fetch_board_cons(
    board_type: str,
    board_code: str,
    *,
    push2_fn: Callable[..., Any] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """从 push2 接口拉取指定板块的成分股原始列表。"""
    push2_fn = push2_fn or em_push2
    fs = f"b:{board_code} f:!50"
    params = {
        "pn": "1",
        "pz": "100",
        "po": "1",
        "np": "1",
        "ut": "bd1d9ddb04089700cf9c27f6f7426281",
        "fltt": "2",
        "invt": "2",
        "fid": "f12",
        "fs": fs,
        "fields": CONS_FIELDS,
    }

    r = push2_fn(params=params, timeout=15)
    data_json = r.json()
    data_block = data_json.get("data") if isinstance(data_json, dict) else None
    if not data_block or not isinstance(data_block, dict):
        return []

    diff = data_block.get("diff") or []
    total = data_block.get("total") or 0
    if not diff:
        return []

    per_page = len(diff)
    total_page = math.ceil(total / per_page) if per_page > 0 else 1
    all_rows = list(diff)

    for page in range(2, total_page + 1):
        if should_stop is not None and should_stop():
            raise InterruptedError(f"Aborted board_cons pagination ({board_code}) due to stop signal")
        params["pn"] = str(page)
        r = push2_fn(params=params, timeout=15)
        d_json = r.json()
        d_block = d_json.get("data") if isinstance(d_json, dict) else None
        page_diff = d_block.get("diff") if isinstance(d_block, dict) else None
        if not page_diff:
            raise RuntimeError(
                f"EastMoney board_cons({board_code}) pagination truncated at page {page}/{total_page}"
            )
        all_rows.extend(page_diff)

    return [
        {CONS_FIELD_MAP[k]: v for k, v in row.items() if k in CONS_FIELD_MAP}
        for row in all_rows
    ]


def fetch_all_board_cons_rows(
    board_type: str,
    *,
    push2_fn: Callable[..., Any] | None = None,
    should_stop: Callable[[], bool] | None = None,
    on_progress: Callable[[int, int, str], None] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """拉取全量板块成分股，返回 ``(columns, standardized_rows)``；停机信号触发时立即中断以防残缺写入。"""
    if should_stop is not None and should_stop():
        raise InterruptedError(f"Aborted board_cons fetch ({board_type}) due to stop signal")
    push2_fn = push2_fn or em_push2
    name_map = fetch_board_list(board_type, push2_fn=push2_fn, should_stop=should_stop)
    rows: list[dict[str, Any]] = []
    total_boards = len(name_map)
    for idx, (b_code, b_name) in enumerate(name_map.items(), start=1):
        if should_stop is not None and should_stop():
            raise InterruptedError(f"Aborted board_cons fetch ({board_type}) due to stop signal")
        cons = fetch_board_cons(board_type, b_code, push2_fn=push2_fn, should_stop=should_stop)
        for item in cons:
            raw_sym = item.get("symbol", "")
            rows.append(
                {
                    "board_code": b_code,
                    "board_name": b_name,
                    "symbol": to_standard_symbol(raw_sym) if raw_sym else "",
                    "stock_name": item.get("stock_name", ""),
                }
            )
        if on_progress is not None:
            on_progress(idx, total_boards, b_name or b_code)
    return list(BOARD_CONS_COLUMNS), rows


# ---------------------------------------------------------------------------
# datacenter 分页与事件采集原语
# ---------------------------------------------------------------------------


def fetch_datacenter_all_pages(
    report_name: str,
    columns: str,
    filter_str: str,
    sort_columns: str,
    sort_types: str,
    page_size: int = 500,
    *,
    datacenter_fn: Callable[..., dict] | None = None,
) -> list[dict[str, Any]]:
    """自动分页拉取 datacenter 数据，直到拿完所有页。"""
    datacenter_fn = datacenter_fn or em_datacenter
    all_rows: list[dict[str, Any]] = []
    expected_total = 0
    page = 1
    while True:
        resp = datacenter_fn(
            report_name=report_name,
            columns=columns,
            filter_str=filter_str,
            page_number=page,
            page_size=page_size,
            sort_columns=sort_columns,
            sort_types=sort_types,
        )
        data = resp["data"]
        total = int(resp.get("count") or 0)
        if total > expected_total:
            expected_total = total
        if not data:
            if len(all_rows) < expected_total:
                raise RuntimeError(
                    f"EastMoney datacenter({report_name}) pagination truncated at page {page}: "
                    f"got {len(all_rows)}/{expected_total} rows"
                )
            break
        all_rows.extend(data)
        if len(all_rows) >= expected_total:
            break
        page += 1
    return all_rows


def fetch_datacenter_paginated(
    report_name: str,
    columns: str,
    start_date: str,
    end_date: str,
    code_filter: str = "",
    sort_columns: str = "",
    sort_types: str = "1,-1",
    page_size: int = 500,
    *,
    datacenter_fn: Callable[..., dict] | None = None,
) -> list[dict[str, Any]]:
    """按月分批 + 自动分页拉取 datacenter 数据。"""
    datacenter_fn = datacenter_fn or em_datacenter
    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")

    all_rows: list[dict[str, Any]] = []
    cur = start_dt.replace(day=1)

    while cur <= end_dt:
        month_start = max(cur, start_dt).strftime("%Y-%m-%d")
        last_day = calendar.monthrange(cur.year, cur.month)[1]
        month_end_dt = min(cur.replace(day=last_day), end_dt)
        month_end = month_end_dt.strftime("%Y-%m-%d")

        filter_str = (
            f"(TRADE_DATE>='{month_start}')"
            f"(TRADE_DATE<='{month_end}')"
            f"{code_filter}"
        )
        logger.debug(f"  [{month_start} ~ {month_end}] ")
        month_rows = fetch_datacenter_all_pages(
            report_name,
            columns,
            filter_str,
            sort_columns,
            sort_types,
            page_size,
            datacenter_fn=datacenter_fn,
        )
        all_rows.extend(month_rows)
        logger.debug(f"got {len(month_rows)} rows (cumulative: {len(all_rows)})")

        if cur.month == 12:
            cur = cur.replace(year=cur.year + 1, month=1)
        else:
            cur = cur.replace(month=cur.month + 1)

    return all_rows


_DATE_STRIP_COLS = frozenset({"TRADE_DATE", "EX_DIVIDEND_DATE", "EQUITY_RECORD_DATE", "PLAN_NOTICE_DATE"})


def _normalize_datacenter_rows(
    raw_rows: list[dict[str, Any]],
    field_map: dict[str, str],
    num_cols: tuple[str, ...],
) -> tuple[list[str], list[dict[str, Any]]]:
    """将 datacenter 原始字典列表标准化为 ``(columns, rows)``。"""
    num_set = set(num_cols)
    out_cols = list(field_map.values())
    rows: list[dict[str, Any]] = []
    for raw in raw_rows:
        item: dict[str, Any] = {}
        for src_col, dst_col in field_map.items():
            val = raw.get(src_col)
            if src_col in _DATE_STRIP_COLS and val is not None:
                val = str(val)[:10]
            elif src_col == "SECURITY_CODE" and val is not None:
                val = to_standard_symbol(str(val))
            elif src_col in num_set:
                val = _to_float_or_none(val)
            item[dst_col] = val
        rows.append(item)
    return out_cols, rows


def fetch_lhb_rows(
    start_date: str,
    end_date: str,
    *,
    code: str | None = None,
    datacenter_fn: Callable[..., dict] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """拉取指定日期区间龙虎榜明细，返回 ``(columns, standardized_rows)``。"""
    datacenter_fn = datacenter_fn or em_datacenter
    code_filter = f'(SECURITY_CODE="{clean_code(code)}")' if code else ""
    raw_rows = fetch_datacenter_paginated(
        "RPT_DAILYBILLBOARD_DETAILSNEW",
        LHB_COLUMNS,
        start_date,
        end_date,
        code_filter,
        sort_columns="SECURITY_CODE,TRADE_DATE",
        sort_types="1,-1",
        datacenter_fn=datacenter_fn,
    )
    return _normalize_datacenter_rows(raw_rows, LHB_FIELD_MAP, LHB_NUM_COLS)


def fetch_inst_trade_rows(
    start_date: str,
    end_date: str,
    *,
    code: str | None = None,
    datacenter_fn: Callable[..., dict] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """拉取指定日期区间机构买卖每日统计，返回 ``(columns, standardized_rows)``。"""
    datacenter_fn = datacenter_fn or em_datacenter
    code_filter = f'(SECURITY_CODE="{clean_code(code)}")' if code else ""
    raw_rows = fetch_datacenter_paginated(
        "RPT_ORGANIZATION_TRADE_DETAILSNEW",
        INST_COLUMNS,
        start_date,
        end_date,
        code_filter,
        sort_columns="TRADE_DATE,SECURITY_CODE",
        sort_types="1,1",
        datacenter_fn=datacenter_fn,
    )
    return _normalize_datacenter_rows(raw_rows, INST_FIELD_MAP, INST_NUM_COLS)


def fetch_xdxr_rows(
    start_date: str,
    end_date: str,
    *,
    code: str | None = None,
    datacenter_fn: Callable[..., dict] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """拉取指定除权除息日区间的分红送转明细 (RPT_SHAREBONUS_DET)，返回 ``(columns, standardized_rows)``。"""
    datacenter_fn = datacenter_fn or em_datacenter
    code_filter = f'(SECURITY_CODE="{clean_code(code)}")' if code else ""
    filter_str = (
        f"(EX_DIVIDEND_DATE>='{start_date}')"
        f"(EX_DIVIDEND_DATE<='{end_date}')"
        f"{code_filter}"
    )
    raw_rows = fetch_datacenter_all_pages(
        "RPT_SHAREBONUS_DET",
        XDXR_COLUMNS,
        filter_str,
        sort_columns="EX_DIVIDEND_DATE,SECURITY_CODE",
        sort_types="1,1",
        datacenter_fn=datacenter_fn,
    )
    return _normalize_datacenter_rows(raw_rows, XDXR_FIELD_MAP, XDXR_NUM_COLS)
