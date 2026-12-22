"""
cq/data/entrypoints/api/system.py

健康检查、TDX 离线包与本地文件系统探查路由：
/api/v1/health, /api/v1/tdx/*, /api/v1/filesystem/list
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Query

from cq.data import __version__
from cq.data.config import settings
from cq.data.entrypoints.api.common import TdxDownloadRequest, handle_endpoint_exception
from cq.data.logger import get_logger
from cq.data.provider.tdx_downloader import discover_tdx_symbols_from_local
from cq.data.service.sync_runner import TDX_DOWNLOAD_TASK_ID, sync_runner

logger = get_logger(__name__)

router = APIRouter(prefix="/api/v1", tags=["system"])


@router.get("/health")
async def api_health_check():
    """健康检查与系统运行状态探针"""
    return {
        "status": "ok",
        "version": __version__,
        "data_dir": str(settings.offline.storage.dir),
        "log_dir": str(settings.log_dir),
        "log_level": str(settings.log_level),
        "active_tasks": len(sync_runner.get_active_tasks()),
    }


@router.get("/tdx/check")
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


@router.post("/tdx/download")
async def api_tdx_download(request: TdxDownloadRequest):
    """触发后台从通达信官方服务器下载 hsjday.zip 离线日线行情包并自动解压部署"""
    started = sync_runner.submit_tdx_download(request.vipdoc_dir)
    if not started:
        raise HTTPException(status_code=409, detail="TDX zip download task is already running.")

    return {
        "status": "accepted",
        "task_id": TDX_DOWNLOAD_TASK_ID,
        "vipdoc_dir": request.vipdoc_dir,
        "message": "TDX hsjday.zip download started in background.",
    }


def _scan_directory(target_path: Path) -> Dict[str, Any]:
    """安全扫描目录内容并输出标准化文件/文件夹元数据列表"""
    if not target_path.exists():
        return {
            "path": str(target_path),
            "exists": False,
            "is_dir": False,
            "total": 0,
            "items": [],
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
            ],
        }

    items = []
    try:
        for child in sorted(target_path.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
            try:
                stat = child.stat()
                mtime_iso = datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat()
                items.append(
                    {
                        "name": child.name,
                        "path": str(child),
                        "is_dir": child.is_dir(),
                        "size": stat.st_size if child.is_file() else 0,
                        "updated_at": mtime_iso,
                    }
                )
            except Exception:
                pass
    except Exception as e:
        logger.warning(f"[REST API] 扫描目录 {target_path} 异常: {e}")

    return {
        "path": str(target_path.resolve()),
        "exists": True,
        "is_dir": True,
        "total": len(items),
        "items": items,
    }


@router.get("/filesystem/list")
def api_filesystem_list(
    path: Optional[str] = Query(None, description="要查看的本地目录或文件路径，默认指向数据目录"),
):
    """通用本地文件系统探查 API。"""
    try:
        target = Path(path or settings.offline.storage.dir).expanduser().resolve()
        return _scan_directory(target)
    except Exception as e:
        handle_endpoint_exception(e, "GET filesystem list")
