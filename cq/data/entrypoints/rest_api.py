"""
cq/data/entrypoints/rest_api.py

FastAPI RESTful HTTP API 主装配入口。
聚合模块化路由 (tables, query, sync, logs, system) 与 React SPA 静态资源托管。
"""

from __future__ import annotations

import importlib.resources
from contextlib import asynccontextmanager
from pathlib import Path

from cq.data.utils.deps import require_extra

require_extra("server", feature="cq.data REST API")

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from cq.data import __version__
from cq.data.config import settings
from cq.data.entrypoints.api import logs, query, sync, system, tables
from cq.data.logger import configure_logging, get_logger, log_manager
from cq.data.service.sync_runner import sync_runner

logger = get_logger(__name__)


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


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    """在服务启动阶段按需初始化 server 日志与广播器，退出时优雅关闭同步执行器与刷盘日志。"""
    if not log_manager.broadcaster_enabled:
        configure_logging(service="server", logs=settings.logs, broadcaster=True)
    try:
        yield
    finally:
        sync_runner.shutdown(wait=False)
        log_manager.flush()


app = FastAPI(title="CarrotQuant.Data REST API", version=__version__, lifespan=_lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1000)

app.include_router(tables.router)
app.include_router(query.router)
app.include_router(sync.router)
app.include_router(logs.router)
app.include_router(system.router)

try:
    STATIC_DIR = Path(importlib.resources.files("cq.data") / "static")
except (ModuleNotFoundError, TypeError):
    STATIC_DIR = Path(__file__).parent.parent / "static"

if STATIC_DIR.exists() and (STATIC_DIR / "index.html").exists():
    logger.info(f"[REST API] 已挂载静态前端 UI 托管: {STATIC_DIR}")
    app.mount("/", SPAStaticFiles(directory=STATIC_DIR, html=True), name="static")
