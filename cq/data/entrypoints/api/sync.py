"""
cq/data/entrypoints/api/sync.py

数据写入、异步同步任务触发与 SSE 状态/进度流路由：
/api/v1/write, /api/v1/sync, /api/v1/tasks, /api/v1/sync/status, /api/v1/sync/stream
"""

from __future__ import annotations

import asyncio
import json

import polars as pl
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from cq.data.entrypoints.api.common import (
    SyncRequest,
    TableWriteRequest,
    handle_endpoint_exception,
)
from cq.data.entrypoints.python_api import write
from cq.data.service.sync_broadcaster import sync_broadcaster
from cq.data.service.sync_runner import sync_runner
from cq.data.service.sync_tracker import sync_tracker
from cq.data.utils.deps import require_extra

router = APIRouter(prefix="/api/v1", tags=["sync"])


@router.post("/write")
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
            tz=request.tz,
        )
        return {
            "status": "success",
            "table_id": request.table_id,
            "result": result,
        }
    except Exception as e:
        handle_endpoint_exception(e, f"POST write for {request.table_id}")


@router.post("/sync")
async def api_sync_data(request: SyncRequest):
    """异步触发数据同步 (受控线程池 + sync_tracker 单一运行态占位)"""
    try:
        require_extra("providers", feature="POST /api/v1/sync")
    except ImportError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    processing_tables, locked_tables = sync_runner.submit_sync_batch(
        table_ids=request.table_ids,
        formats=request.formats,
        start_date=request.start_date,
        end_date=request.end_date,
        force_refresh=request.force_refresh,
        batch_size=request.batch_size,
        symbol_limit=request.symbol_limit,
        partition=request.partition,
        provider_kwargs=request.provider_kwargs,
    )

    if locked_tables and not processing_tables:
        raise HTTPException(status_code=409, detail=f"Tasks already running for tables: {locked_tables}")

    return {
        "status": "accepted",
        "started_tasks": processing_tables,
        "ignored_tasks": locked_tables,
        "message": "Sync tasks started in background.",
    }


@router.get("/tasks")
async def api_get_active_tasks():
    """获取正在运行的后台同步任务"""
    return {"active_tasks": sync_runner.get_active_tasks()}


@router.get("/sync/status")
async def api_get_sync_status():
    """获取所有同步任务的详细精准状态与进度"""
    return {
        "active_tasks": sync_runner.get_active_tasks(),
        "statuses": sync_tracker.get_all_statuses(),
    }


@router.get("/sync/stream")
async def api_sync_stream(request: Request):
    """
    【SSE】Server-Sent Events 任务同步进度与状态实时推流通道。
    连接建立时立即推送当前全量状态快照，之后在每次进度变更时毫秒级推流。
    """

    async def sync_event_generator():
        q = sync_broadcaster.subscribe()
        try:
            snapshot = {
                "type": "snapshot",
                "statuses": sync_tracker.get_all_statuses(),
                "active_tasks": sync_runner.get_active_tasks(),
            }
            yield f"data: {json.dumps(snapshot, ensure_ascii=False)}\n\n"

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
