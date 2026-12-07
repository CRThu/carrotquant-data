"""
cq/data/entrypoints/api/query.py

三模态数据查询 REST 路由：
- GET /api/v1/timeseries : 时序数据查询（支持语义寻址与动态后复权）
- GET /api/v1/events     : 离散事件流查询
- GET /api/v1/fields     : 无时间轴静态/截面映射查询
"""

from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, Query

from cq.data.entrypoints.api.common import (
    apply_column_projection,
    build_data_response,
    handle_endpoint_exception,
    parse_comma_param,
    parse_filter_params,
    slice_and_paginate_df,
)
from cq.data.service import query
from cq.data.service.metadata_reader import MetadataReader

router = APIRouter(prefix="/api/v1", tags=["query"])


@router.get("/timeseries")
def api_get_timeseries(
    table_id: Optional[str] = Query(None, description="时序表 ID (与 market+domain 二选一)"),
    market: Optional[str] = Query(None, description="市场标识 (如 ashare, aetf, aindex)"),
    domain: Optional[str] = Query(None, description="业务域 (如 kline)"),
    freq: Optional[str] = Query("1d", description="频率 (如 1d, 5m, 1m)，语义寻址时生效"),
    adj: str = Query("raw", description="复权模式：raw (不复权) 或 adj (后复权，支持静态表直读与动态折算)"),
    factor_table_id: Optional[str] = Query(None, description="显式指定复权因子表 ID (events 表)"),
    factor_source: Optional[str] = Query(None, description="显式指定复权因子数据源 (如 baostock)"),
    adj_columns: Optional[str] = Query(None, description="自定义待复权列名，逗号分隔 (默认 open,high,low,close,preclose)"),
    symbols: Optional[str] = Query(None, description="证券代码或逗号分隔列表"),
    filter: Optional[List[str]] = Query(None, description="通用列过滤，格式 column:value 或 column:v1,v2，可重复传参或用分号分隔"),
    start_date: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    columns: Optional[str] = Query(None, description="返回字段清单，逗号分隔"),
    source: Optional[str] = Query(None, description="数据源过滤 (如 baostock, tdx, stockdb)"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)"),
):
    """时序数据查询接口（timeseries 强契约，支持动态后复权算子）。"""
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)
        parsed_adj_columns = parse_comma_param(adj_columns)
        parsed_filters = parse_filter_params(filter)
        need_full_cols = bool(parsed_filters and parsed_columns and any(c not in parsed_columns for c in parsed_filters))

        resolved_tid, df = query.read_timeseries(
            table_id=table_id,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            factor_table_id=factor_table_id,
            factor_source=factor_source,
            adj_columns=parsed_adj_columns,
            symbols=parsed_symbols,
            start_date=start_date,
            end_date=end_date,
            columns=None if need_full_cols else parsed_columns,
            source=source,
            format=format,
        )
        total, total_pages, sliced_df = slice_and_paginate_df(
            df,
            filters=parsed_filters,
            order=order,
            page=page,
            page_size=page_size,
        )
        if need_full_cols:
            sliced_df = apply_column_projection(sliced_df, parsed_columns)
        return build_data_response(
            category="timeseries",
            table_id=resolved_tid,
            sliced_df=sliced_df,
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            timezone=MetadataReader().get_optional_timezone(resolved_tid, format=format),
        )
    except Exception as e:
        handle_endpoint_exception(e, "GET timeseries")


@router.get("/events")
def api_get_events(
    table_id: Optional[str] = Query(None, description="事件表 ID (与 market+domain 二选一)"),
    market: Optional[str] = Query(None, description="市场标识 (如 ashare)"),
    domain: Optional[str] = Query(None, description="业务域 (如 adj_factor, dragon_tiger, inst_trade)"),
    symbols: Optional[str] = Query(None, description="证券代码或逗号分隔列表"),
    filter: Optional[List[str]] = Query(None, description="通用列过滤，格式 column:value 或 column:v1,v2，可重复传参或用分号分隔"),
    start_date: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    columns: Optional[str] = Query(None, description="返回字段清单，逗号分隔"),
    source: Optional[str] = Query(None, description="数据源过滤"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)"),
):
    """离散事件流查询接口（events 强契约）。"""
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)
        parsed_filters = parse_filter_params(filter)
        need_full_cols = bool(parsed_filters and parsed_columns and any(c not in parsed_columns for c in parsed_filters))

        resolved_tid, df = query.read_events(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=parsed_symbols,
            start_date=start_date,
            end_date=end_date,
            columns=None if need_full_cols else parsed_columns,
            source=source,
            format=format,
        )
        total, total_pages, sliced_df = slice_and_paginate_df(
            df,
            filters=parsed_filters,
            order=order,
            page=page,
            page_size=page_size,
        )
        if need_full_cols:
            sliced_df = apply_column_projection(sliced_df, parsed_columns)
        return build_data_response(
            category="events",
            table_id=resolved_tid,
            sliced_df=sliced_df,
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            timezone=MetadataReader().get_optional_timezone(resolved_tid, format=format),
        )
    except Exception as e:
        handle_endpoint_exception(e, "GET events")


@router.get("/fields")
def api_get_fields(
    table_id: Optional[str] = Query(None, description="截面/映射表 ID (与 market+domain 二选一)"),
    market: Optional[str] = Query(None, description="市场标识 (如 ashare)"),
    domain: Optional[str] = Query(None, description="业务域 (如 concept, industry)"),
    symbols: Optional[str] = Query(None, description="证券代码或逗号分隔列表"),
    filter: Optional[List[str]] = Query(None, description="通用列过滤，格式 column:value 或 column:v1,v2，可重复传参或用分号分隔"),
    columns: Optional[str] = Query(None, description="返回字段清单，逗号分隔"),
    source: Optional[str] = Query(None, description="数据源过滤"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
):
    """静态/截面映射查询接口（fields 强契约，无时间轴参数）。"""
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)
        parsed_filters = parse_filter_params(filter)
        need_full_cols = bool(parsed_filters and parsed_columns and any(c not in parsed_columns for c in parsed_filters))

        resolved_tid, df = query.read_fields(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=parsed_symbols,
            columns=None if need_full_cols else parsed_columns,
            source=source,
            format=format,
        )
        total, total_pages, sliced_df = slice_and_paginate_df(
            df,
            filters=parsed_filters,
            order=None,
            page=page,
            page_size=page_size,
        )
        if need_full_cols:
            sliced_df = apply_column_projection(sliced_df, parsed_columns)
        return build_data_response(
            category="fields",
            table_id=resolved_tid,
            sliced_df=sliced_df,
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )
    except Exception as e:
        handle_endpoint_exception(e, "GET fields")
