"""
cq/data/entrypoints/api/tables.py

元数据与表探查 REST 路由：
/api/v1/tables*, /api/v1/sources
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Dict, List, Optional

import polars as pl
from fastapi import APIRouter, Query

from cq.data.config import settings
from cq.data.entrypoints.api.common import (
    apply_column_projection,
    build_data_response,
    handle_endpoint_exception,
    parse_comma_param,
    parse_filter_params,
    slice_and_paginate_df,
)
from cq.data.entrypoints.python_api import (
    get_row_count,
    get_schema,
    get_time_range,
    list_formats,
    list_sources,
    list_symbols,
    list_tables,
    read,
)
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.metadata_reader import MetadataReader
from cq.data.storage.metadata import load_metadata, resolve_table_root
from cq.data.utils.deps import format_install_hint, has_extra

router = APIRouter(prefix="/api/v1", tags=["tables"])


def _get_registered_table_definitions() -> List[Dict[str, Any]]:
    """从 ProviderManager 注册表动态生成已注册数据表定义。"""
    defs: List[Dict[str, Any]] = []
    for spec in ProviderManager.list_table_specs():
        src_spec = ProviderManager.get_source_spec(spec.source)
        src_name = src_spec.name if src_spec and src_spec.name else spec.source
        display_name = f"{src_name} · {spec.name}" if spec.name else spec.table_id
        defs.append(
            {
                "table_id": spec.table_id,
                "name": display_name,
                "category": spec.category,
                "source": spec.source,
                "description": spec.description or f"{src_name} 数据表 ({spec.table_id})",
            }
        )
    return defs


@router.get("/tables")
def api_list_all_tables(format: str = "auto"):
    """获取所有本地数据表总览清单 (平铺对象列表，含 category 属性)"""
    try:
        tables = list_tables(format=format)
        return {
            "tables": tables,
            "total": len(tables),
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET tables")


@router.get("/sources")
def api_list_sources():
    """获取系统当前已加载/注册的所有数据源驱动清单及其支持的数据表列表。"""
    try:
        providers_installed = has_extra("providers")
        sources = list_sources() if providers_installed else ProviderManager.get_all_sources()
        result = []
        for src in sources:
            src_spec = ProviderManager.get_source_spec(src)
            supported_tables = [s.table_id for s in ProviderManager.list_table_specs(source=src)]
            result.append(
                {
                    "source": src,
                    "name": src_spec.name if src_spec and src_spec.name else src,
                    "description": src_spec.description if src_spec else "",
                    "supported_tables": supported_tables,
                    "table_count": len(supported_tables),
                }
            )
        payload: Dict[str, Any] = {
            "total": len(result),
            "sources": result,
        }
        if not providers_installed:
            payload["message"] = f"未安装 providers 可选依赖，仅展示已注册的自定义/免依赖源。{format_install_hint('providers')}"
        return payload
    except Exception as e:
        handle_endpoint_exception(e, "GET sources")


@router.get("/tables/detailed")
def api_list_tables_detailed():
    """
    获取所有数据表及其各个存储格式 (Parquet / CSV) 独立物理元数据的详细列表。
    按照权威优先级（Baostock -> 通达信 -> StockDB -> 东方财富 -> 外部自定义）进行清晰组织排序。
    """
    try:
        if has_extra("providers"):
            ProviderManager.ensure_builtin_providers()
        mount_dirs = [Path(m) for m in settings.mounts]
        disk_tables = {t["table_id"] for t in list_tables(format="auto")}
        result = []

        known_defs = _get_registered_table_definitions()
        all_table_ids = {t["table_id"] for t in known_defs} | disk_tables
        known_map = {t["table_id"]: t for t in known_defs}
        known_order = {t["table_id"]: i for i, t in enumerate(known_defs)}
        source_priority = {"baostock": 10, "tdx": 20, "stockdb": 30, "eastmoney": 40}

        def table_sort_key(tid: str):
            if tid in known_order:
                return (0, known_order[tid])
            spec = ProviderManager.get_table_spec(tid)
            src = spec.source if spec is not None else "custom"
            return (1, source_priority.get(src, 99), tid)

        for table_id in sorted(all_table_ids, key=table_sort_key):
            formats_info = {}
            first_meta: Optional[Dict[str, Any]] = None
            for fmt in ["parquet", "csv"]:
                meta = (
                    load_metadata(resolve_table_root(None, mount_dirs, table_id, fmt), table_id, fmt)
                    if mount_dirs
                    else None
                )
                if meta and first_meta is None:
                    first_meta = meta
                if meta and "statistics" in meta:
                    stats = meta["statistics"]
                    formats_info[fmt] = {
                        "exists": True,
                        "updated_at": stats.get("updated_at"),
                        "start_datetime": stats.get("start_datetime"),
                        "end_datetime": stats.get("end_datetime"),
                        "total_rows": stats.get("total_rows", 0),
                        "symbol_count": stats.get("symbol_count", 0),
                    }
                else:
                    formats_info[fmt] = {
                        "exists": False,
                        "updated_at": None,
                        "start_datetime": None,
                        "end_datetime": None,
                        "total_rows": 0,
                        "symbol_count": 0,
                    }

            base_info = known_map.get(table_id)
            if base_info is None:
                raw_cat = (first_meta or {}).get("category")
                disk_category = raw_cat if isinstance(raw_cat, str) and raw_cat.strip() else "unknown"
                disk_provider = (first_meta or {}).get("provider")
                base_info = {
                    "table_id": table_id,
                    "name": table_id,
                    "category": disk_category,
                    "source": disk_provider if disk_provider else "custom",
                    "description": f"自定义本地数据表 ({table_id})",
                }

            result.append({**base_info, "formats": formats_info})

        return {
            "tables": result,
            "total": len(result),
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET tables/detailed")


@router.get("/tables/{table_id}/formats")
def api_list_formats(table_id: str):
    """获取某表在本地已有的格式列表"""
    try:
        return {"table_id": table_id, "formats": list_formats(table_id)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET formats for {table_id}")


@router.get("/tables/{table_id}/symbols")
def api_list_symbols(table_id: str, format: str = "auto"):
    """获取某表包含的 symbol 唯一代码列表"""
    try:
        symbols = list_symbols(table_id, format=format)
        return {"table_id": table_id, "symbol_count": len(symbols), "symbols": symbols}
    except Exception as e:
        handle_endpoint_exception(e, f"GET symbols for {table_id}")


@router.get("/tables/{table_id}/time_range")
def api_get_time_range(table_id: str, format: str = "auto"):
    """获取某表的时间跨度 (start_datetime, end_datetime)"""
    try:
        start_dt, end_dt = get_time_range(table_id, format=format)
        return {"table_id": table_id, "start_datetime": start_dt, "end_datetime": end_dt}
    except Exception as e:
        handle_endpoint_exception(e, f"GET time_range for {table_id}")


@router.get("/tables/{table_id}/schema")
def api_get_schema(table_id: str, format: str = "auto"):
    """获取某表在元数据中的字段 Schema 列名与类型"""
    try:
        return {"table_id": table_id, "schema": get_schema(table_id, format=format)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET schema for {table_id}")


@router.get("/tables/{table_id}/row_count")
def api_get_row_count(table_id: str, format: str = "auto"):
    """获取某表在物理存储中的记录总行数/条目数"""
    try:
        return {"table_id": table_id, "row_count": get_row_count(table_id, format=format)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET row_count for {table_id}")


@router.get("/tables/{table_id}/boards")
def api_get_boards(
    table_id: str,
    query: Optional[str] = Query(None, description="搜索板块代码或名称 (如 BK0612 或 低空经济)"),
    format: str = Query("auto", description="存储格式"),
    page: int = Query(1, ge=1, description="当前页码"),
    page_size: int = Query(500, ge=1, description="每页板块数"),
):
    """极速聚合获取板块概念/行业列表及各板块成分股计数 (轻量 20KB 数据包)"""
    try:
        df = read(table_id=table_id, format=format)
        if df.is_empty() or "board_code" not in df.columns:
            return {"table_id": table_id, "boards": [], "total": 0, "page": page, "page_size": page_size}

        boards_df = (
            df.group_by(["board_code", "board_name"])
            .agg(pl.len().alias("stock_count"))
            .sort("board_code")
        )

        if query:
            q = query.strip()
            boards_df = boards_df.filter(
                pl.col("board_name").str.contains(f"(?i){q}") | pl.col("board_code").str.contains(f"(?i){q}")
            )

        total = boards_df.height
        offset = (page - 1) * page_size
        sliced = boards_df.slice(offset, page_size) if not boards_df.is_empty() else boards_df

        boards_list = [
            {
                "board_code": row[0],
                "board_name": row[1],
                "stock_count": row[2],
            }
            for row in sliced.iter_rows()
        ]

        return {
            "table_id": table_id,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": math.ceil(total / page_size) if total > 0 else 0,
            "boards": boards_list,
        }
    except Exception as e:
        handle_endpoint_exception(e, f"GET boards for {table_id}")


@router.get("/tables/{table_id}/data")
def api_get_table_data(
    table_id: str,
    symbols: Optional[str] = Query(None, description="股票代码或逗号分隔的代码列表 (如 sh.600000,sz.000001)"),
    filter: Optional[List[str]] = Query(None, description="通用列过滤，格式 column:value 或 column:v1,v2，可重复传参或用分号分隔"),
    start_date: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    columns: Optional[str] = Query(None, description="选挑字段清单，以逗号分隔 (如 timestamp,close)"),
    format: str = Query("auto", description="存储格式 (auto, parquet, csv)"),
    page: int = Query(1, ge=1, description="当前页码 (从1开始)"),
    page_size: int = Query(5000, ge=1, description="每页记录数"),
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)"),
):
    """物理表直读切片接口：按 table_id 直接浏览原始存储数据，不做模态校验或复权计算。"""
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)
        parsed_filters = parse_filter_params(filter)
        need_full_cols = bool(parsed_filters and parsed_columns and any(c not in parsed_columns for c in parsed_filters))

        df = read(
            table_id=table_id,
            symbols=parsed_symbols,
            start_date=start_date,
            end_date=end_date,
            columns=None if need_full_cols else parsed_columns,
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
            table_id=table_id,
            sliced_df=sliced_df,
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            timezone=MetadataReader().get_optional_timezone(table_id, format=format),
        )
    except Exception as e:
        handle_endpoint_exception(e, f"GET data for {table_id}")
