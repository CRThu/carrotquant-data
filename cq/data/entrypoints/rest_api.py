"""
cqdata/entrypoints/rest_api.py

FastAPI RESTful HTTP API 接入面模块。
全面复用统一的 Service 探查与查询接口，为 Web 应用、微服务与跨语言客户端提供 HTTP 数据服务。
数据切片查询统一使用 HTTP GET 形式，并提供标准的 page / page_size 分页支持。
"""

import math
import json
import asyncio
import inspect
import importlib.resources
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Union, Dict, Any
import polars as pl
from fastapi import FastAPI, HTTPException, BackgroundTasks, Query, Request, Path as FastApiPath
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from pydantic import BaseModel
from loguru import logger
from cq.data.config import settings
from cq.data.storage.metadata import load_metadata, resolve_table_root
from cq.data.utils.logger_utils import log_broadcaster, setup_logger
from cq.data import __version__
from cq.data.entrypoints.python_api import (
    read,
    write,
    list_tables,
    list_formats,
    list_symbols,
    get_time_range,
    get_schema,
    get_row_count,
    sync,
    list_sources
)
from cq.data.entrypoints import accessors
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.metadata_reader import MetadataReader
from cq.data.provider.tdx_downloader import download_and_extract
from cq.data.provider.tdx_utils import discover_tdx_symbols_from_local
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.sync_tracker import sync_tracker
from cq.data.service.sync_broadcaster import sync_broadcaster


class SPAStaticFiles(StaticFiles):
    """
    FastAPI / Starlette 标准 SPA 静态文件托管支持：
    - 已存在的静态文件 (JS/CSS/Font/Icon)：提供高性能异步流响应并支持 ETag 304 缓存
    - 前端 SPA 页面路由：文件不存在时自动回退渲染 index.html
    - /api/* 端点：未匹配时保持标准的 404 HTTP 异常
    """
    async def get_response(self, path: str, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as ex:
            if ex.status_code == 404:
                norm_path = path.replace("\\", "/")
                if norm_path.startswith("api/"):
                    raise StarletteHTTPException(status_code=404, detail=f"API endpoint '/{norm_path}' not found")
                return await super().get_response("index.html", scope)
            raise ex


# 初始化全系统 Loguru 日志，挂载 LogBroadcaster.sink 供 SSE 日志流使用
setup_logger(log_level=settings.log_level, log_dir=settings.log_dir)

app = FastAPI(title="CarrotQuant.Data REST API", version=__version__)

# 挂载 CORS 跨域中间件与 GZip 压缩中间件
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1000)


@app.get("/api/v1/health")
async def api_health_check():
    """健康检查与系统运行状态探针"""
    return {
        "status": "ok",
        "version": __version__,
        "data_dir": str(settings.data_dir),
        "log_dir": str(settings.log_dir),
        "log_level": str(settings.log_level),
        "active_tasks": len(ACTIVE_SYNC_TASKS)
    }


def handle_endpoint_exception(e: Exception, endpoint_name: str):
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
        raise HTTPException(status_code=400, detail=f"Bad request parameter: {e}")

    logger.error(f"[REST API] {endpoint_name} 服务器内部错误: {e}")
    raise HTTPException(status_code=500, detail=str(e))


# 全局并发锁集合，防止同一 table_id 重复并发同步
ACTIVE_SYNC_TASKS = set()


class SyncRequest(BaseModel):
    table_ids: List[str]
    formats: List[str] = ["parquet"]
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    force_refresh: bool = False
    batch_size: int = 100
    symbol_limit: Optional[int] = None
    provider_kwargs: Optional[Dict[str, Any]] = None


class TableWriteRequest(BaseModel):
    table_id: str
    data: List[Dict[str, Any]]
    category: str = "timeseries"
    formats: List[str] = ["parquet"]
    mode: str = "append"
    sort_keys: Optional[List[str]] = None
    attrs: Optional[Dict[str, Any]] = None




def parse_comma_param(val: Optional[str]) -> Optional[List[str]]:
    """将逗号分隔的 Query 字符串解析为 List[str] 清单"""
    if not val:
        return None
    items = [item.strip() for item in val.split(",") if item.strip()]
    return items if items else None


def run_sync_task(
    table_id: str,
    formats: List[str],
    start_date: Optional[str],
    end_date: Optional[str],
    force_refresh: bool,
    batch_size: int,
    symbol_limit: Optional[int],
    provider_kwargs: Optional[Dict[str, Any]] = None
):
    """后台同步任务执行器"""
    try:
        sync(
            table_ids=[table_id],
            formats=formats,
            start_date=start_date,
            end_date=end_date,
            force_refresh=force_refresh,
            batch_size=batch_size,
            symbol_limit=symbol_limit,
            provider_kwargs=provider_kwargs
        )
        logger.info(f"[REST API] Background sync finished for {table_id}")
    except Exception as e:
        logger.error(f"[REST API] Background sync failed for {table_id}: {e}")
    finally:
        ACTIVE_SYNC_TASKS.remove(table_id)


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


# ==================== 元数据探查 Endpoints ====================

@app.get("/api/v1/tables")
def api_list_all_tables(format: str = "auto"):
    """获取所有本地数据表总览清单 (平铺对象列表，含 category 属性)"""
    try:
        tables = list_tables(format=format)
        return {
            "tables": tables,
            "total": len(tables)
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET tables")


@app.get("/api/v1/sources")
def api_list_sources():
    """
    获取系统当前已加载/注册的所有数据源驱动清单及其支持的数据表列表。
    """
    try:
        sources = list_sources()
        result = []
        for src in sources:
            src_spec = ProviderManager.get_source_spec(src)
            supported_tables = [s.table_id for s in ProviderManager.list_table_specs(source=src)]
            result.append({
                "source": src,
                "name": src_spec.name if src_spec and src_spec.name else src,
                "description": src_spec.description if src_spec else "",
                "supported_tables": supported_tables,
                "table_count": len(supported_tables)
            })
        return {
            "total": len(result),
            "sources": result
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET sources")


@app.get("/api/v1/tables/detailed")
def api_list_tables_detailed():
    """
    获取所有数据表及其各个存储格式 (Parquet / CSV) 独立物理元数据的详细列表。
    按照权威优先级（Baostock -> 通达信 -> StockDB -> 东方财富 -> 外部自定义）进行清晰组织排序。
    """
    try:
        mount_dirs = [Path(m) for m in settings.mounts]
        disk_tables = {t["table_id"] for t in list_tables(format="auto")}
        result = []

        # 汇总所有的注册表以及磁盘发现的其他表
        known_defs = _get_registered_table_definitions()
        all_table_ids = set([t["table_id"] for t in known_defs]) | disk_tables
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
                root_dir = resolve_table_root(settings.data_dir, mount_dirs, table_id, fmt)
                meta = load_metadata(root_dir, table_id, fmt)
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
                disk_category = (first_meta or {}).get("category") or "events"
                disk_provider = (first_meta or {}).get("provider")
                base_info = {
                    "table_id": table_id,
                    "name": table_id,
                    "category": disk_category,
                    "source": disk_provider if disk_provider else "custom",
                    "description": f"自定义本地数据表 ({table_id})",
                }

            table_entry = {
                **base_info,
                "formats": formats_info
            }
            result.append(table_entry)

        return {
            "tables": result,
            "total": len(result)
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET tables/detailed")


@app.get("/api/v1/tables/{table_id}/formats")
def api_list_formats(table_id: str):
    """获取某表在本地已有的格式列表"""
    try:
        return {"table_id": table_id, "formats": list_formats(table_id)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET formats for {table_id}")


@app.get("/api/v1/tables/{table_id}/symbols")
def api_list_symbols(table_id: str, format: str = "auto"):
    """获取某表包含的 symbol 唯一代码列表"""
    try:
        symbols = list_symbols(table_id, format=format)
        return {"table_id": table_id, "symbol_count": len(symbols), "symbols": symbols}
    except Exception as e:
        handle_endpoint_exception(e, f"GET symbols for {table_id}")


@app.get("/api/v1/tables/{table_id}/time_range")
def api_get_time_range(table_id: str, format: str = "auto"):
    """获取某表的时间跨度 (start_datetime, end_datetime)"""
    try:
        start_dt, end_dt = get_time_range(table_id, format=format)
        return {"table_id": table_id, "start_datetime": start_dt, "end_datetime": end_dt}
    except Exception as e:
        handle_endpoint_exception(e, f"GET time_range for {table_id}")


@app.get("/api/v1/tables/{table_id}/schema")
def api_get_schema(table_id: str, format: str = "auto"):
    """获取某表在元数据中的字段 Schema 列名与类型"""
    try:
        return {"table_id": table_id, "schema": get_schema(table_id, format=format)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET schema for {table_id}")


@app.get("/api/v1/tables/{table_id}/row_count")
def api_get_row_count(table_id: str, format: str = "auto"):
    """获取某表在物理存储中的记录总行数/条目数"""
    try:
        return {"table_id": table_id, "row_count": get_row_count(table_id, format=format)}
    except Exception as e:
        handle_endpoint_exception(e, f"GET row_count for {table_id}")


@app.get("/api/v1/tables/{table_id}/boards")
def api_get_boards(
    table_id: str,
    query: Optional[str] = Query(None, description="搜索板块代码或名称 (如 BK0612 或 低空经济)"),
    format: str = Query("auto", description="存储格式"),
    page: int = Query(1, ge=1, description="当前页码"),
    page_size: int = Query(500, ge=1, description="每页板块数")
):
    """
    极速聚合获取板块概念/行业列表及各板块成分股计数 (轻量 20KB 数据包)
    """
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
                "stock_count": row[2]
            }
            for row in sliced.iter_rows()
        ]

        return {
            "table_id": table_id,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": math.ceil(total / page_size) if total > 0 else 0,
            "boards": boards_list
        }
    except Exception as e:
        handle_endpoint_exception(e, f"GET boards for {table_id}")


# ==================== 数据切片查询 Endpoints (纯 HTTP GET 形式) ====================

@app.get("/api/v1/query")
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
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)")
):
    """
    统一切片查询接口 (自动按 table_id 智能路由)，支持 HTTP GET 查询参数与物理分页，输出二维 List 矩阵
    """
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)

        df = read(
            table_id=table_id,
            symbols=parsed_symbols,
            start_date=start_date,
            end_date=end_date,
            columns=parsed_columns,
            format=format
        )

        # 支持按 board_code 过滤成分股
        if board_code and "board_code" in df.columns:
            df = df.filter(pl.col("board_code") == board_code.strip())

        # 支持显式按时间升序或降序排序
        sort_col = next((c for c in ["timestamp", "datetime", "date"] if c in df.columns), None)
        if sort_col and order.strip().lower() == "desc":
            df = df.sort(sort_col, descending=True)
        elif sort_col and order.strip().lower() == "asc":
            df = df.sort(sort_col, descending=False)

        total = df.height
        total_pages = math.ceil(total / page_size) if total > 0 else 0

        offset = (page - 1) * page_size
        sliced_df = df.slice(offset, page_size) if not df.is_empty() else df

        return {
            "table_id": table_id,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "count": sliced_df.height,
            "columns": sliced_df.columns,
            "data": sliced_df.rows() if not sliced_df.is_empty() else []
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET query")


@app.get("/api/v1/data/{market}/{category}")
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
    order: str = Query("asc", description="时序排序规则：asc (升序，默认)，desc (降序，最新在前)")
):
    """
    通用动态业务语义数据切片查询接口：
    - 自动识别并路由内置高阶访问器 (如 cq.data.ashare.kline)，全自动在服务端执行动态后复权与静态表优先直读；
    - 未命中访问器时，自动在本地已持久化数据表中模糊检索匹配，原生支持外部导入/自定义数据表 (如 crypto.kline, custom.factors)；
    - 输出统一的 2D 矩阵与分页元数据，与前端及第三方系统完全兼容。
    """
    try:
        parsed_symbols = parse_comma_param(symbols)
        parsed_columns = parse_comma_param(columns)

        mkt_name = market.strip().lower()
        cat_name = category.strip().lower()

        mkt_obj = getattr(accessors, mkt_name, None)
        resolved_table_id: Optional[str] = None
        df: Optional[pl.DataFrame] = None

        # 1. 优先尝试命中 Python OOP 访问器 (享用服务端动态复权折算与同源因子探测能力)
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
                        # 动态复权场景下若无静态 adj 表，记录实际读取的 raw 表 ID
                        resolved_table_id = tbl_accessor._resolve_table_by_attrs(
                            source=eff_source,
                            freq=freq,
                            adj="raw",
                        )
                else:
                    resolved_table_id = tbl_accessor._resolve_table_by_attrs(source=eff_source)

        # 2. 若未命中访问器，基于 metadata.json['attrs'] 检索本地物理表 (支持外部导入表，零 table_id 硬编码)
        if df is None:
            mr = MetadataReader()
            candidates = mr.find_tables(format=format, market=mkt_name, domain=cat_name)

            if not candidates:
                raise HTTPException(
                    status_code=404,
                    detail=f"Resource not found: no table matching market='{mkt_name}', domain='{cat_name}'"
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
                format=format
            )

        # 板块成分股定向过滤 (若包含 board_code)
        if board_code and "board_code" in df.columns:
            df = df.filter(pl.col("board_code") == board_code.strip())

        # 支持显式按时间升序或降序排序
        sort_col = next((c for c in ["timestamp", "datetime", "date"] if c in df.columns), None)
        if sort_col and order.strip().lower() == "desc":
            df = df.sort(sort_col, descending=True)
        elif sort_col and order.strip().lower() == "asc":
            df = df.sort(sort_col, descending=False)

        total = df.height
        total_pages = math.ceil(total / page_size) if total > 0 else 0

        offset = (page - 1) * page_size
        sliced_df = df.slice(offset, page_size) if not df.is_empty() else df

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
            "data": sliced_df.rows() if not sliced_df.is_empty() else []
        }
    except Exception as e:
        handle_endpoint_exception(e, f"GET dynamic data for {market}.{category}")


@app.post("/api/v1/write")
def api_write_data(request: TableWriteRequest):

    """
    统一数据写入/导入 API 端点。
    支持将外部 JSON 结构化数据写入本地指定的数据表，并自动生成/更新 metadata.json。
    """
    try:
        if not request.data:
            raise HTTPException(status_code=400, detail="Data payload cannot be empty.")

        df = pl.DataFrame(request.data)
        result = write(
            table_id=request.table_id,
            df=df,
            category=request.category,
            formats=request.formats,
            mode=request.mode,
            sort_keys=request.sort_keys,
            attrs=request.attrs,
        )
        return {
            "status": "success",
            "table_id": request.table_id,
            "result": result
        }
    except Exception as e:
        handle_endpoint_exception(e, f"POST write for {request.table_id}")



# ==================== 同步与控制 Endpoints ====================

@app.post("/api/v1/sync")
async def api_sync_data(request: SyncRequest, background_tasks: BackgroundTasks):
    """异步触发数据同步 (写/非幂等操作，保留 HTTP POST 方法)"""
    processing_tables = []
    locked_tables = []

    for table_id in request.table_ids:
        if table_id in ACTIVE_SYNC_TASKS:
            locked_tables.append(table_id)
        else:
            ACTIVE_SYNC_TASKS.add(table_id)
            processing_tables.append(table_id)

    if locked_tables and not processing_tables:
        raise HTTPException(status_code=409, detail=f"Tasks already running for tables: {locked_tables}")

    for table_id in processing_tables:
        background_tasks.add_task(
            run_sync_task,
            table_id,
            request.formats,
            request.start_date,
            request.end_date,
            request.force_refresh,
            request.batch_size,
            request.symbol_limit,
            request.provider_kwargs
        )

    return {
        "status": "accepted",
        "started_tasks": processing_tables,
        "ignored_tasks": locked_tables,
        "message": "Sync tasks started in background."
    }


@app.get("/api/v1/tasks")
async def api_get_active_tasks():
    """获取正在运行的后台同步任务"""
    return {"active_tasks": list(ACTIVE_SYNC_TASKS)}


@app.get("/api/v1/sync/status")
async def api_get_sync_status():
    """获取所有同步任务的详细精准状态与进度 (含 current, total, percentage, symbol 与 error_msg)"""
    return {
        "active_tasks": list(ACTIVE_SYNC_TASKS),
        "statuses": sync_tracker.get_all_statuses()
    }


@app.get("/api/v1/logs/stream")
async def api_logs_stream(request: Request):
    """
    【SSE】Server-Sent Events 全局 Loguru 日志与任务进度实时推送流。
    握手时自动补发最新 100 条历史 Log 上下文，随后增量流式推送系统与数据引擎日志。
    """
    async def log_event_generator():
        q = log_broadcaster.subscribe()
        try:
            # 1. 先推送历史 Buffer 缓存
            history = log_broadcaster.get_history()
            for entry in history:
                yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
            
            # 2. 循环推送实时增量 Loguru 日志 (定期检查客户端断连状态，防止 TestClient / CI 卡死)
            while not await request.is_disconnected():
                try:
                    # 1 秒超时以高频响应客户端断连检测
                    entry = await asyncio.wait_for(q.get(), timeout=1.0)
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            log_broadcaster.unsubscribe(q)

    headers = {
        "Content-Encoding": "identity",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive",
    }
    return StreamingResponse(log_event_generator(), media_type="text/event-stream", headers=headers)


@app.get("/api/v1/sync/stream")
async def api_sync_stream(request: Request):
    """
    【SSE】Server-Sent Events 任务同步进度与状态实时推流通道。
    连接建立时立即推送当前全量状态快照，之后在每次进度变更 (start/update/finish) 时毫秒级推流。
    彻底消除前端通过定时器进行 HTTP 轮询的延迟与性能浪费。
    """
    async def sync_event_generator():
        q = sync_broadcaster.subscribe()
        try:
            # 1. 握手时立即下发全量状态快照
            snapshot = {
                "type": "snapshot",
                "statuses": sync_tracker.get_all_statuses(),
                "active_tasks": list(ACTIVE_SYNC_TASKS),
            }
            yield f"data: {json.dumps(snapshot, ensure_ascii=False)}\n\n"

            # 2. 循环监听增量进度事件 (定期检查客户端断连状态)
            while not await request.is_disconnected():
                try:
                    payload = await asyncio.wait_for(q.get(), timeout=1.0)
                    yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            sync_broadcaster.unsubscribe(q)

    headers = {
        "Content-Encoding": "identity",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive",
    }
    return StreamingResponse(sync_event_generator(), media_type="text/event-stream", headers=headers)


# ==================== TDX 离线包与路径检查 Endpoints ====================

class TdxDownloadRequest(BaseModel):
    vipdoc_dir: str = r"C:\new_tdx\vipdoc"


@app.get("/api/v1/tdx/check")
def api_tdx_check(vipdoc_dir: str = Query(r"C:\new_tdx\vipdoc", description="通达信 vipdoc 目录路径")):
    """检查通达信 vipdoc 路径物理状态与包含的代码数量"""
    try:
        path = Path(vipdoc_dir)
        symbols = discover_tdx_symbols_from_local(path) if path.exists() else []
        return {
            "path": str(path),
            "exists": path.exists(),
            "symbol_count": len(symbols),
            "valid": len(symbols) > 0,
        }
    except Exception as e:
        handle_endpoint_exception(e, "GET tdx check")


def run_tdx_download_task(vipdoc_dir: str):
    """后台下载并解压通达信全量 hsjday.zip 包"""
    task_id = "tdx.download.hsjday"
    try:
        download_and_extract(Path(vipdoc_dir), task_id=task_id)
    except Exception as e:
        logger.error(f"[REST API] TDX Zip download failed: {e}")
    finally:
        if task_id in ACTIVE_SYNC_TASKS:
            ACTIVE_SYNC_TASKS.remove(task_id)


@app.post("/api/v1/tdx/download")
async def api_tdx_download(request: TdxDownloadRequest, background_tasks: BackgroundTasks):
    """触发后台从通达信官方服务器下载 hsjday.zip 离线日线行情包并自动解压部署"""
    task_id = "tdx.download.hsjday"
    if task_id in ACTIVE_SYNC_TASKS:
        raise HTTPException(status_code=409, detail="TDX zip download task is already running.")

    ACTIVE_SYNC_TASKS.add(task_id)
    background_tasks.add_task(run_tdx_download_task, request.vipdoc_dir)

    return {
        "status": "accepted",
        "task_id": task_id,
        "vipdoc_dir": request.vipdoc_dir,
        "message": "TDX hsjday.zip download started in background."
    }


# ==================== 本地文件系统探查 Endpoints ====================

def _scan_directory(target_path: Path) -> Dict[str, Any]:
    """安全扫描目录内容并输出标准化文件/文件夹元数据列表"""
    if not target_path.exists():
        return {
            "path": str(target_path),
            "exists": False,
            "is_dir": False,
            "total": 0,
            "items": []
        }

    if not target_path.is_dir():
        stat = target_path.stat()
        mtime_iso = datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat()
        return {
            "path": str(target_path),
            "exists": True,
            "is_dir": False,
            "total": 1,
            "items": [
                {
                    "name": target_path.name,
                    "path": str(target_path),
                    "is_dir": False,
                    "size": stat.st_size,
                    "updated_at": mtime_iso,
                }
            ]
        }

    items = []
    try:
        for child in sorted(target_path.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
            try:
                stat = child.stat()
                mtime_iso = datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat()
                items.append({
                    "name": child.name,
                    "path": str(child),
                    "is_dir": child.is_dir(),
                    "size": stat.st_size if child.is_file() else 0,
                    "updated_at": mtime_iso,
                })
            except Exception:
                pass
    except Exception as e:
        logger.warning(f"[REST API] 扫描目录 {target_path} 异常: {e}")

    return {
        "path": str(target_path.resolve()),
        "exists": True,
        "is_dir": True,
        "total": len(items),
        "items": items
    }


@app.get("/api/v1/filesystem/list")
def api_filesystem_list(
    path: Optional[str] = Query(None, description="要查看的本地目录或文件路径，默认指向数据目录")
):
    """
    通用本地文件系统探查 API。
    用于极速查看文件夹/文件内容、层级探查与本地文件浏览器 Modal 渲染。
    """
    try:
        target = Path(path or settings.data_dir).expanduser().resolve()
        return _scan_directory(target)
    except Exception as e:
        handle_endpoint_exception(e, "GET filesystem list")


# ==================== 静态前端 UI 托管 (SPA 标准挂载) ====================

try:
    STATIC_DIR = Path(importlib.resources.files("cqdata") / "static")
except Exception:
    STATIC_DIR = Path(__file__).parent.parent / "static"

if STATIC_DIR.exists() and (STATIC_DIR / "index.html").exists():
    logger.info(f"[REST API] 已挂载静态前端 UI 托管: {STATIC_DIR}")
    app.mount("/", SPAStaticFiles(directory=STATIC_DIR, html=True), name="static")


