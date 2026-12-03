"""
cq/data/entrypoints/api/common.py

REST API 共享辅助函数、异常状态码映射与请求数据模型。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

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


class TdxDownloadRequest(BaseModel):
    vipdoc_dir: str = r"C:\new_tdx\vipdoc"
