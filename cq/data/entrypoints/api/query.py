"""
cq/data/entrypoints/api/query.py

数据切片查询 REST 路由：
/api/v1/query, /api/v1/data/{market}/{category}
"""

from __future__ import annotations

import inspect
import math
from pathlib import Path
from typing import Optional

import polars as pl
from fastapi import APIRouter, HTTPException, Path as FastApiPath, Query

from cq.data.config import settings
from cq.data.entrypoints import accessors
from cq.data.entrypoints.api.common import handle_endpoint_exception, parse_comma_param
from cq.data.entrypoints.python_api import read
from cq.data.service.metadata_reader import MetadataReader
from cq.data.storage.metadata import load_metadata, resolve_table_root

router = APIRouter(prefix="/api/v1", tags=["query"])


def _apply_common_post_filters(
    df: pl.DataFrame,
    *,
    board_code: Optional[str],
    order: str,
    page: int,
    page_size: int,
):
    """统一执行板块过滤、时序排序与物理分页切片。"""
    if board_code and "board_code" in df.columns:
        df = df.filter(pl.col("board_code") == board_code.strip())

    sort_col = next((c for c in ["timestamp", "datetime", "date"] if c in df.columns), None)
    order_norm = order.strip().lower()
    if sort_col and order_norm == "desc":
        df = df.sort(sort_col, descending=True)
    elif sort_col and order_norm == "asc":
        df = df.sort(sort_col, descending=False)

    total = df.height
    total_pages = math.ceil(total / page_size) if total > 0 else 0
    offset = (page - 1) * page_size
    sliced_df = df.slice(offset, page_size) if not df.is_empty() else df
    return total, total_pages, sliced_df


@router.get("/query")
def api_query(
    table_id: str = Query(..., description="数据表 ID (如 ashare.kline.1d.raw.baostock 或 ashare.dragon_tiger.eastmoney)"),
    symbols: Optional[str] = Query(None, description="股票代码或以逗号分隔的代码列表 (如 sh.600000,sz.000001)"),
    board_code: Optional[str] = Query(None, description="板块代码 (如 BK0612) 用于精确定向获取板块成分股"),
    start_date: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    columns: Optional[str] = Query(None, description="选挑字段清单，以逗号分隔 (如 timestamp,close)"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)"),
):
    """统一切片查询接口 (自动按 table_id 智能路由)，支持 HTTP GET 查询参数与物理分页，输出二维 List 矩阵"""
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)

        df = read(
            table_id=table_id,
            symbols=parsed_symbols,
            start_date=start_date,
            end_date=end_date,
            columns=parsed_columns,
            format=format,
        )

        total, total_pages, sliced_df = _apply_common_post_filters(
            df,
            board_code=board_code,
            order=order,
            page=page,
            page_size=page_size,
        )

        return {
            "table_id": table_id,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "count": sliced_df.height,
            "columns": sliced_df.columns,
            "data": sliced_df.rows() if not sliced_df.is_empty() else [],
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET query")


@router.get("/data/{market}/{category}")
def api_dynamic_market_data(
    market: str = FastApiPath(..., description="资产市场或大类标识 (如 ashare, aetf, aindex 或自定义市场)"),
    category: str = FastApiPath(..., description="数据分类或表类型 (如 kline, concept, industry, dragon_tiger, adj_factor)"),
    symbols: Optional[str] = Query(None, description="证券代码或逗号分隔的代码列表 (如 sh.600000,sz.000001)"),
    board_code: Optional[str] = Query(None, description="板块代码 (如 BK0612) 用于精确定向获取板块成分股"),
    freq: str = Query("1d", description="K 线频率，支持 1d, 5m, 1m (仅对 kline 生效)"),
    adj: str = Query("raw", description="复权模式，支持 raw (不复权) 或 adj (后复权，自动享受服务端动态折算)"),
    start_date: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    columns: Optional[str] = Query(None, description="选挑字段清单，以逗号分隔 (如 timestamp,close,volume)"),
    source: Optional[str] = Query(None, description="指定底层数据源驱动 (未传则使用表内置默认源)"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)"),
):
    """
    通用动态业务语义数据切片查询接口：
    - 自动识别并路由内置高阶访问器 (如 cq.data.ashare.kline)，全自动在服务端执行动态后复权与静态表优先直读；
    - 未命中访问器时，自动在本地已持久化数据表中模糊检索匹配，原生支持外部导入/自定义数据表。
    """
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)

        mkt_name = market.strip().lower()
        cat_name = category.strip().lower()

        mkt_obj = getattr(accessors, mkt_name, None)
        resolved_table_id: Optional[str] = None
        df: Optional[pl.DataFrame] = None

        if mkt_obj is not None and hasattr(mkt_obj, cat_name):
            tbl_accessor = getattr(mkt_obj, cat_name)
            if hasattr(tbl_accessor, "get") and callable(tbl_accessor.get):
                candidate_args = {
                    "symbols": parsed_symbols,
                    "board_code": board_code,
                    "freq": freq,
                    "adj": adj,
                    "start_date": start_date,
                    "end_date": end_date,
                    "columns": parsed_columns,
                    "format": format,
                }
                if source is not None:
                    candidate_args["source"] = source

                real_func = getattr(type(tbl_accessor), "get", tbl_accessor.get)
                try:
                    sig = inspect.signature(real_func)
                except Exception:
                    sig = inspect.signature(tbl_accessor.get)

                has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
                if cat_name == "kline" and not has_var_kw and "adj" not in sig.parameters and adj != "raw":
                    raise ValueError(
                        f"Market '{mkt_name}' kline does not support adjustment mode '{adj}'."
                    )

                if has_var_kw:
                    call_args = candidate_args
                else:
                    call_args = {k: v for k, v in candidate_args.items() if k in sig.parameters}
                df = tbl_accessor.get(**call_args)

                eff_source = source or tbl_accessor.source
                if cat_name == "kline":
                    try:
                        resolved_table_id = tbl_accessor._resolve_table_by_attrs(
                            source=eff_source,
                            freq=freq,
                            adj=adj,
                        )
                    except ValueError:
                        resolved_table_id = tbl_accessor._resolve_table_by_attrs(
                            source=eff_source,
                            freq=freq,
                            adj="raw",
                        )
                else:
                    resolved_table_id = tbl_accessor._resolve_table_by_attrs(source=eff_source)

        if df is None:
            mr = MetadataReader()
            candidates = mr.find_tables(format=format, market=mkt_name, domain=cat_name)

            if not candidates:
                raise HTTPException(
                    status_code=404,
                    detail=f"Resource not found: no table matching market='{mkt_name}', domain='{cat_name}'",
                )

            filtered = candidates
            if source:
                mount_dirs = [Path(m) for m in settings.mounts]
                source_matched = []
                for tid in filtered:
                    t_attrs = mr.get_attrs(tid, format=format)
                    if t_attrs.get("source") == source:
                        source_matched.append(tid)
                        continue
                    for fmt_cand in (["parquet", "csv"] if format == "auto" else [format.lower()]):
                        root_dir = resolve_table_root(settings.data_dir, mount_dirs, tid, fmt_cand)
                        meta = load_metadata(root_dir, tid, fmt_cand)
                        if meta and meta.get("provider") == source:
                            source_matched.append(tid)
                            break
                if source_matched:
                    filtered = source_matched

            if cat_name == "kline" and len(filtered) > 1:
                freq_matched = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("freq") == freq]
                if freq_matched:
                    filtered = freq_matched
                adj_matched = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("adj") == adj]
                if adj_matched:
                    filtered = adj_matched

            resolved_table_id = filtered[0]
            df = read(
                table_id=resolved_table_id,
                symbols=parsed_symbols,
                start_date=start_date,
                end_date=end_date,
                columns=parsed_columns,
                format=format,
            )

        total, total_pages, sliced_df = _apply_common_post_filters(
            df,
            board_code=board_code,
            order=order,
            page=page,
            page_size=page_size,
        )

        return {
            "market": mkt_name,
            "category": cat_name,
            "resolved_table_id": resolved_table_id,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "count": sliced_df.height,
            "columns": sliced_df.columns,
            "data": sliced_df.rows() if not sliced_df.is_empty() else [],
        }
    except Exception as e:
        handle_endpoint_exception(e, f"GET dynamic data for {market}.{category}")
