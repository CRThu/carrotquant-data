"""
cq/data/service/sync_runner.py

受控后台同步任务调度与执行器 (SSOT)。
替代路由层零散的全局变量与 FastAPI BackgroundTasks，统一托管：
- 同步任务 (sync) 与 TDX 离线包下载任务 (tdx.download.hsjday)
- 基于 sync_tracker 的单一运行态占位与防重入
- 基于 ThreadPoolExecutor 的有界并发执行，避免占满 ASGI 默认线程池
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Dict, List, Optional, Tuple

from cq.data.config import settings
from cq.data.logger import get_logger
from cq.data.provider.tdx_downloader import download_and_extract
from cq.data.service.sync_manager import SyncManager
from cq.data.service.sync_tracker import sync_tracker
from cq.data.service.table_lock import TableWriteLock

logger = get_logger(__name__)

TDX_DOWNLOAD_TASK_ID = "tdx.download.hsjday"


class SyncRunner:
    """后台同步与离线包下载任务执行器。"""

    def __init__(self, max_workers: int = 2) -> None:
        self._max_workers = max(1, int(max_workers))
        self._executor: Optional[ThreadPoolExecutor] = None
        self._lock = Lock()

    def _get_executor(self) -> ThreadPoolExecutor:
        with self._lock:
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self._max_workers,
                    thread_name_prefix="cqdata-sync",
                )
            return self._executor

    def get_active_tasks(self) -> List[str]:
        """返回当前处于 running 状态的任务 ID 列表（委托 sync_tracker 单一事实来源）。"""
        return sync_tracker.get_active_tasks()

    def is_running(self, task_id: str) -> bool:
        return sync_tracker.is_running(task_id)

    def submit_sync_batch(
        self,
        *,
        table_ids: List[str],
        formats: List[str],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        force_refresh: bool = False,
        batch_size: int = 100,
        symbol_limit: Optional[int] = None,
        partition: Optional[str] = None,
        provider_kwargs: Optional[Dict[str, Any]] = None,
        sync_fn: Optional[Callable[..., Any]] = None,
    ) -> Tuple[List[str], List[str]]:
        """
        原子性占位并提交多表同步任务至有界线程池。

        Returns:
            (started_tasks, locked_tasks)
        """
        started: List[str] = []
        locked: List[str] = []

        for table_id in table_ids:
            if not sync_tracker.try_start_task(table_id, message=f"已提交同步队列，等待执行 {table_id}..."):
                locked.append(table_id)
                continue

            try:
                self._get_executor().submit(
                    self.run_sync_task,
                    table_id=table_id,
                    formats=formats,
                    start_date=start_date,
                    end_date=end_date,
                    force_refresh=force_refresh,
                    batch_size=batch_size,
                    symbol_limit=symbol_limit,
                    partition=partition,
                    provider_kwargs=provider_kwargs,
                    sync_fn=sync_fn,
                )
            except Exception as exc:
                sync_tracker.finish_task(
                    table_id,
                    success=False,
                    message=f"提交同步任务失败: {exc}",
                    error_msg=str(exc),
                )
                raise
            started.append(table_id)

        return started, locked

    def run_sync_task(
        self,
        *,
        table_id: str,
        formats: List[str],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        force_refresh: bool = False,
        batch_size: int = 100,
        symbol_limit: Optional[int] = None,
        partition: Optional[str] = None,
        provider_kwargs: Optional[Dict[str, Any]] = None,
        sync_fn: Optional[Callable[..., Any]] = None,
    ) -> None:
        """同步执行单表任务；确保异常时收敛任务状态为 failed，绝不残留 running 态。"""
        try:
            if sync_fn is not None:
                sync_fn(
                    table_ids=[table_id],
                    formats=formats,
                    start_date=start_date,
                    end_date=end_date,
                    force_refresh=force_refresh,
                    batch_size=batch_size,
                    symbol_limit=symbol_limit,
                    partition=partition,
                    provider_kwargs=provider_kwargs,
                )
            else:
                SyncManager().sync(
                    table_ids=[table_id],
                    formats=formats,
                    start_date=start_date,
                    end_date=end_date,
                    force_refresh=force_refresh,
                    batch_size=batch_size,
                    symbol_limit=symbol_limit,
                    partition=partition,
                    provider_kwargs=provider_kwargs,
                )
            # 若自定义 sync_fn 未显式结束状态，兜底收敛为 success
            if sync_tracker.is_running(table_id):
                sync_tracker.finish_task(table_id, success=True)
            logger.info(f"[SyncRunner] Background sync finished for {table_id}")
        except Exception as exc:
            logger.error(f"[SyncRunner] Background sync failed for {table_id}: {exc}")
            if sync_tracker.is_running(table_id):
                sync_tracker.finish_task(
                    table_id,
                    success=False,
                    message=f"同步失败: {exc}",
                    error_msg=str(exc),
                )

    def submit_tdx_download(
        self,
        vipdoc_dir: str,
        *,
        data_dir: Optional[str | Path] = None,
        download_fn: Optional[Callable[[Path], Any]] = None,
    ) -> bool:
        """原子占位并异步执行通达信离线包下载。已在运行中则返回 False。"""
        if not sync_tracker.try_start_task(
            TDX_DOWNLOAD_TASK_ID,
            message="已提交 TDX 离线数据包下载队列...",
        ):
            return False

        try:
            self._get_executor().submit(
                self.run_tdx_download_task,
                vipdoc_dir=vipdoc_dir,
                data_dir=data_dir,
                download_fn=download_fn,
            )
        except Exception as exc:
            sync_tracker.finish_task(
                TDX_DOWNLOAD_TASK_ID,
                success=False,
                message=f"提交 TDX 下载任务失败: {exc}",
                error_msg=str(exc),
            )
            raise
        return True

    def run_tdx_download_task(
        self,
        *,
        vipdoc_dir: str,
        data_dir: Optional[str | Path] = None,
        download_fn: Optional[Callable[[Path], Any]] = None,
    ) -> None:
        """执行通达信离线包下载任务，受表级锁保护并收敛任务状态。"""
        fn = download_fn or download_and_extract
        target_data_dir = data_dir if data_dir is not None else settings.offline.storage.dir
        try:
            with TableWriteLock(target_data_dir, TDX_DOWNLOAD_TASK_ID, blocking=False):
                logger.info(f"[SyncRunner] Background TDX download started -> {vipdoc_dir}")
                if download_fn is not None:
                    fn(Path(vipdoc_dir))
                else:
                    download_and_extract(Path(vipdoc_dir), task_id=TDX_DOWNLOAD_TASK_ID)
                if sync_tracker.is_running(TDX_DOWNLOAD_TASK_ID):
                    sync_tracker.finish_task(
                        TDX_DOWNLOAD_TASK_ID,
                        success=True,
                        message="TDX 日线离线包下载并解压完成",
                    )
                logger.info(f"[SyncRunner] Background TDX download finished -> {vipdoc_dir}")
        except Exception as exc:
            logger.error(f"[SyncRunner] Background TDX download failed: {exc}")
            if sync_tracker.is_running(TDX_DOWNLOAD_TASK_ID):
                sync_tracker.finish_task(
                    TDX_DOWNLOAD_TASK_ID,
                    success=False,
                    message=f"TDX 离线包下载失败: {exc}",
                    error_msg=str(exc),
                )

    def shutdown(self, wait: bool = False) -> None:
        with self._lock:
            executor = self._executor
            self._executor = None
        if executor is not None:
            executor.shutdown(wait=wait)


sync_runner = SyncRunner()
