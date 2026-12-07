"""
cq/data/entrypoints/api/common.py

REST API 共享辅助函数、异常状态码映射与请求数据模型。
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional

import polars as pl
from fastapi import HTTPException
from pydantic import BaseModel

from cq.data.logger import get_logger

logger = get_logger(__name__)


def handle_endpoint_exception(e: Exception, endpoint_name: str) -> None:
    """
    REST API 精细化异常分发与 HTTP 状态码转换：
    - FileNotFoundError / KeyError -> 404 Not Found
    - ValueError -> 400 Bad Request
    - HTTPException -> 原样抛出
    - 其他未捕获系统异常 -> 500 Internal Server Error
    """
    if isinstance(e, HTTPException):
        raise e
    if isinstance(e, (FileNotFoundError, KeyError)):
        logger.warning(f"[REST API] {endpoint_name} 资源未找到: {e}")
        raise HTTPException(status_code=404, detail=f"Resource not found: {e}")
    if isinstance(e, ValueError):
        logger.warning(f"[REST API] {endpoint_name} 请求参数错误: {e}")
        raise HTTPException(status_code=400, detail=f"Invalid parameters: {e}")
    logger.error(f"[REST API] {endpoint_name} 系统内部异常: {e}", exc_info=True)
    raise HTTPException(status_code=500, detail=f"Internal server error during {endpoint_name}: {str(e)}")


def parse_comma_param(val: Optional[str]) -> Optional[List[str]]:
    """解析逗号分隔的字符串为 List[str]"""
    if val is None:
        return None
    items = [item.strip() for item in val.split(",") if item.strip()]
    return items if items else None


def parse_filter_params(filters: Optional[List[str]]) -> Dict[str, List[str]]:
    """
    解析通用列过滤参数：支持重复传参 (?filter=a:1&filter=b:2,3) 及分号分隔 (?filter=a:1;b:2)。
    返回 {column_name: [value_str, ...]}。
    """
    if not filters:
        return {}
    parsed: Dict[str, List[str]] = {}
    for item in filters:
        for expr in item.split(";"):
            expr = expr.strip()
            if not expr:
                continue
            col, sep, raw_val = expr.partition(":")
            col = col.strip()
            if not sep or not col:
                raise ValueError(
                    f"Invalid filter expression '{expr}'. Expected 'column:value' or 'column:v1,v2'."
                )
            vals = [v.strip() for v in raw_val.split(",") if v.strip()]
            if not vals:
                raise ValueError(f"Filter expression '{expr}' has no value.")
            parsed.setdefault(col, []).extend(vals)
    return parsed


def _coerce_filter_values(col: str, vals: List[str], dtype: pl.DataType) -> List[Any]:
    """将过滤字符串列表按目标 Polars 列类型转换为强类型值列表。"""
    if dtype.is_integer():
        try:
            return [int(v) for v in vals]
        except ValueError as exc:
            raise ValueError(f"Invalid integer value for filter column '{col}': {vals}") from exc
    if dtype.is_float() or isinstance(dtype, pl.Decimal):
        try:
            return [float(v) for v in vals]
        except ValueError as exc:
            raise ValueError(f"Invalid numeric value for filter column '{col}': {vals}") from exc
    if dtype == pl.Boolean:
        result: List[bool] = []
        for v in vals:
            low = v.lower()
            if low in ("true", "1"):
                result.append(True)
            elif low in ("false", "0"):
                result.append(False)
            else:
                raise ValueError(f"Invalid boolean value for filter column '{col}': '{v}'")
        return result
    return vals


def apply_column_projection(df: pl.DataFrame, columns: Optional[List[str]]) -> pl.DataFrame:
    """按请求字段清单执行列裁剪。"""
    if not columns:
        return df
    keep_cols = [c for c in columns if c in df.columns]
    return df.select(keep_cols) if keep_cols else df.select([])


def slice_and_paginate_df(
    df: pl.DataFrame,
    *,
    filters: Optional[Dict[str, List[str]]] = None,
    order: Optional[str] = None,
    page: int = 1,
    page_size: int = 5000,
) -> tuple[int, int, pl.DataFrame]:
    """统一执行通用列过滤、时序排序与物理分页切片。"""
    if filters:
        missing = [c for c in filters if c not in df.columns]
        if missing:
            raise ValueError(f"Unknown filter column(s): {', '.join(missing)}")
        for col, vals in filters.items():
            typed_vals = _coerce_filter_values(col, vals, df.schema[col])
            if len(typed_vals) == 1:
                df = df.filter(pl.col(col) == typed_vals[0])
            else:
                df = df.filter(pl.col(col).is_in(typed_vals))

    if order is not None:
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


def build_data_response(
    *,
    table_id: str,
    sliced_df: pl.DataFrame,
    total: int,
    page: int,
    page_size: int,
    total_pages: int,
    category: Optional[str] = None,
    timezone: Optional[str] = None,
) -> Dict[str, Any]:
    """构建统一的二维矩阵查询响应体。"""
    payload: Dict[str, Any] = {
        "table_id": table_id,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "count": sliced_df.height,
        "columns": sliced_df.columns,
        "data": sliced_df.rows() if not sliced_df.is_empty() else [],
    }
    if category is not None:
        payload["category"] = category
    if timezone is not None:
        payload["timezone"] = timezone
    return payload


class SyncRequest(BaseModel):
    table_ids: List[str]
    formats: List[str] = ["parquet"]
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    force_refresh: bool = False
    batch_size: int = 100
    symbol_limit: Optional[int] = None
    partition: Optional[str] = None
    provider_kwargs: Optional[Dict[str, Any]] = None


class TableWriteRequest(BaseModel):
    table_id: str
    data: List[Dict[str, Any]]
    category: str = "events"
    formats: List[str] = ["parquet"]
    mode: str = "append"
    sort_keys: Optional[List[str]] = None
    attrs: Optional[Dict[str, Any]] = None
    tz: Optional[str] = None


class TdxDownloadRequest(BaseModel):
    vipdoc_dir: str = r"C:\new_tdx\vipdoc"
