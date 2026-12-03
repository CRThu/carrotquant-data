"""
cq/data/entrypoints/api/logs.py

日志查询与 SSE 实时日志流路由：
/api/v1/logs, /api/v1/logs/stream
"""

from __future__ import annotations

import asyncio
import json
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from cq.data.config import settings
from cq.data.logger import log_broadcaster, log_manager, read_log_file

router = APIRouter(prefix="/api/v1", tags=["logs"])


@router.get("/logs")
async def api_get_logs(
    source: str = Query("memory", pattern="^(memory|file)$", description="日志来源: memory (内存缓冲) 或 file (磁盘尾部分页)"),
    service: Optional[str] = Query(None, pattern=r"^[A-Za-z0-9_.-]+$", description="按服务过滤 (如 server, sync, living)"),
    tag: Optional[str] = Query(None, max_length=64, description="按子标签过滤 (如 ws, ashare.snapshot)"),
    level: Optional[str] = Query(None, description="最低日志级别过滤 (DEBUG, INFO, WARNING, ERROR, CRITICAL)"),
    keyword: Optional[str] = Query(None, max_length=200, description="关键字过滤 (匹配 message 或 logger)"),
    limit: int = Query(100, ge=1, le=500, description="单页最大返回条数 (上限 500)"),
    offset: int = Query(0, ge=0, description="file 模式下的逆向偏移条数"),
    before_id: Optional[int] = Query(None, description="memory 模式下的游标 ID (返回更早记录)"),
    max_chars: Optional[int] = Query(None, ge=0, description="file 模式单条日志最大字符数；0 表示不截断，默认沿用配置"),
):
    """【REST】查询历史日志（支持过滤、游标/尾部分页与大文件安全保护）。"""
    if source == "file":
        target_service = (service or "server").strip()
        target_dir = log_manager.active_log_dir or settings.log_dir
        effective_max_chars = max_chars if max_chars is not None else settings.logs.max_message_chars
        try:
            items, has_more, truncated = read_log_file(
                target_dir,
                service=target_service,
                limit=limit,
                offset=offset,
                level=level,
                tag=tag,
                keyword=keyword,
                max_message_chars=effective_max_chars,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "source": "file",
            "service": target_service,
            "items": items,
            "count": len(items),
            "has_more": has_more,
            "truncated": truncated,
        }

    items, total, has_more = log_broadcaster.get_history(
        limit=limit,
        level=level,
        service=service,
        tag=tag,
        keyword=keyword,
        before_id=before_id,
    )
    return {
        "source": "memory",
        "items": items,
        "count": len(items),
        "total": total,
        "has_more": has_more,
        "truncated": False,
    }


@router.get("/logs/stream")
async def api_logs_stream(
    request: Request,
    history: int = Query(100, ge=0, le=500, description="建连时回放的历史条数上限"),
    level: Optional[str] = Query(None, description="最低日志级别过滤"),
    service: Optional[str] = Query(None, description="按服务过滤"),
    tag: Optional[str] = Query(None, max_length=64, description="按子标签过滤"),
    keyword: Optional[str] = Query(None, max_length=200, description="关键字过滤"),
):
    """
    【SSE】Server-Sent Events 全局日志实时推送流。
    支持按 level / service / tag / keyword 过滤，并限制初始历史回放条数。
    """

    async def log_event_generator():
        sub = log_broadcaster.subscribe(level=level, service=service, tag=tag, keyword=keyword)
        try:
            last_hist_id = 0
            if history > 0:
                hist_items, _, _ = log_broadcaster.get_history(
                    limit=history,
                    level=level,
                    service=service,
                    tag=tag,
                    keyword=keyword,
                )
                for entry in hist_items:
                    last_hist_id = max(last_hist_id, int(entry.get("id", 0)))
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"

            while not await request.is_disconnected():
                try:
                    entry = await asyncio.wait_for(sub.queue.get(), timeout=1.0)
                    if int(entry.get("id", 0)) <= last_hist_id:
                        continue
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            log_broadcaster.unsubscribe(sub)

    headers = {
        "Content-Encoding": "identity",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive",
    }
    return StreamingResponse(log_event_generator(), media_type="text/event-stream", headers=headers)
