"""
tests/unit/service/test_sync_runner_and_lock.py

覆盖 TableWriteLock、SyncProgressTracker 原子占位、SyncRunner 有界执行与异常收敛、
以及 REST /api/v1/sync 409 冲突与部分冲突分支。
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from cq.data.entrypoints.rest_api import app
from cq.data.service.sync_manager import SyncManager
from cq.data.service.sync_runner import TDX_DOWNLOAD_TASK_ID, SyncRunner
from cq.data.service.sync_tracker import sync_tracker
from cq.data.service.table_lock import TableLockError, TableWriteLock


@pytest.fixture(autouse=True)
def _clean_tracker():
    sync_tracker.reset()
    yield
    sync_tracker.reset()


def test_table_write_lock_mutual_exclusion_and_release(tmp_path):
    """验证 TableWriteLock 非阻塞排他、释放后可重入与跨表互不干扰。"""
    lock1 = TableWriteLock(tmp_path, "ashare.kline.1d/raw:baostock", blocking=False)
    lock2 = TableWriteLock(tmp_path, "ashare.kline.1d/raw:baostock", blocking=False)
    other_lock = TableWriteLock(tmp_path, "ashare.adj_factor.baostock", blocking=False)

    with lock1:
        assert lock1.lock_path.exists()
        with pytest.raises(TableLockError, match="currently locked"):
            lock2.acquire()

        # 不同表锁互不阻塞
        with other_lock:
            assert other_lock.lock_path.exists()

    # 释放后可重新获取
    with lock2:
        assert lock2.lock_path.exists()


def test_sync_tracker_try_start_and_active_tasks():
    """验证 try_start_task 原子防重入与状态收敛。"""
    tid = "ashare.kline.1d.raw.baostock"
    assert sync_tracker.try_start_task(tid) is True
    assert sync_tracker.is_running(tid) is True
    assert tid in sync_tracker.get_active_tasks()

    # 重复抢占必须失败
    assert sync_tracker.try_start_task(tid) is False

    sync_tracker.finish_task(tid, success=False, error_msg="network timeout")
    assert sync_tracker.is_running(tid) is False
    assert tid not in sync_tracker.get_active_tasks()
    assert sync_tracker.get_all_statuses()[tid]["status"] == "failed"


def test_sync_runner_batch_partial_conflict_and_exception_cleanup():
    """验证 SyncRunner 部分冲突分流、异常收敛为 failed 与线程池关闭。"""
    runner = SyncRunner(max_workers=1)
    sync_tracker.try_start_task("t.busy")

    def fake_sync(**kwargs):
        if kwargs["table_ids"] == ["t.fail"]:
            raise RuntimeError("boom")

    try:
        started, locked = runner.submit_sync_batch(
            table_ids=["t.busy", "t.ok", "t.fail"],
            formats=["parquet"],
            sync_fn=fake_sync,
        )
        assert locked == ["t.busy"]
        assert started == ["t.ok", "t.fail"]
        runner.shutdown(wait=True)

        statuses = sync_tracker.get_all_statuses()
        assert statuses["t.ok"]["status"] == "success"
        assert statuses["t.fail"]["status"] == "failed"
        assert "boom" in (statuses["t.fail"]["error_msg"] or "")
    finally:
        runner.shutdown(wait=True)


def test_sync_runner_tdx_download_conflict(tmp_path):
    """验证 submit_tdx_download 并发抢占互斥与显式 data_dir + download_fn 分支。"""
    runner = SyncRunner(max_workers=1)
    called = []

    assert runner.submit_tdx_download(
        "C:/vipdoc",
        data_dir=tmp_path,
        download_fn=lambda p: called.append(p),
    ) is True
    runner.shutdown(wait=True)
    assert len(called) == 1
    assert (tmp_path / ".locks").exists()
    assert sync_tracker.get_all_statuses()[TDX_DOWNLOAD_TASK_ID]["status"] == "success"

    assert sync_tracker.try_start_task(TDX_DOWNLOAD_TASK_ID) is True
    assert runner.submit_tdx_download("C:/vipdoc") is False
    runner.shutdown(wait=True)


def test_sync_manager_aborts_when_table_locked(tmp_path):
    """验证 SyncManager 在目标表已被跨进程持锁时立即失败，且不覆盖既有的 running 状态。"""
    tid = "ashare.kline.1d.raw.baostock"
    mgr = SyncManager(data_dir=str(tmp_path))

    # 模拟已有运行中的任务占位
    assert sync_tracker.try_start_task(tid, message="active task") is True

    with TableWriteLock(tmp_path, tid, blocking=False):
        with pytest.raises(TableLockError):
            mgr.sync(table_ids=[tid], formats=["parquet"])

    # 锁冲突不应把正在运行的任务状态刷成 failed
    status = sync_tracker.get_all_statuses()[tid]
    assert status["status"] == "running"


def test_table_lock_blank_key_and_submit_failure_cleanup(tmp_path):
    """验证空白 lock_key 归约为 default、TDX 遇锁收敛以及 submit() 异常回滚 running 状态。"""
    lock = TableWriteLock(tmp_path, "   ", blocking=False)
    assert lock.lock_path.name == "default.lock"

    runner = SyncRunner(max_workers=1)
    assert sync_tracker.try_start_task(TDX_DOWNLOAD_TASK_ID) is True
    with TableWriteLock(tmp_path, TDX_DOWNLOAD_TASK_ID, blocking=False):
        with patch("cq.data.service.sync_runner.settings.offline.storage.dir", str(tmp_path)):
            runner.run_tdx_download_task(vipdoc_dir=str(tmp_path))
    assert sync_tracker.get_all_statuses()[TDX_DOWNLOAD_TASK_ID]["status"] == "failed"

    # 模拟 executor.submit() 抛异常，验证不会残留 running 态
    with patch.object(runner, "_get_executor") as mock_exec:
        mock_exec.return_value.submit.side_effect = RuntimeError("executor closed")
        with pytest.raises(RuntimeError, match="executor closed"):
            runner.submit_sync_batch(table_ids=["t.submit_err"], formats=["parquet"])
        assert sync_tracker.is_running("t.submit_err") is False

        with pytest.raises(RuntimeError, match="executor closed"):
            runner.submit_tdx_download("C:/vipdoc")
        assert sync_tracker.is_running(TDX_DOWNLOAD_TASK_ID) is False


def test_rest_api_removed_logs_ws_and_write_value_error():
    """验证 /api/v1/logs/ws 已移除，且 /api/v1/write ValueError 映射为 400。"""
    from starlette.websockets import WebSocketDisconnect

    client = TestClient(app)
    with pytest.raises((WebSocketDisconnect, Exception)):
        with client.websocket_connect("/api/v1/logs/ws"):
            pass

    with patch("cq.data.entrypoints.api.sync.write", side_effect=ValueError("invalid schema")):
        res = client.post(
            "/api/v1/write",
            json={"table_id": "custom.err", "category": "fields", "data": [{"a": 1}]},
        )
        assert res.status_code == 400
        assert "invalid schema" in res.json()["detail"]


def test_rest_api_sync_409_and_partial_conflict():
    """验证 POST /api/v1/sync 全冲突 409 与部分冲突 200 分支。"""
    client = TestClient(app)
    sync_tracker.try_start_task("t.locked")

    res_409 = client.post("/api/v1/sync", json={"table_ids": ["t.locked"], "formats": ["parquet"]})
    assert res_409.status_code == 409

    with patch("cq.data.service.sync_runner.SyncManager"):
        res_partial = client.post(
            "/api/v1/sync",
            json={"table_ids": ["t.locked", "t.new"], "formats": ["parquet"]},
        )
        assert res_partial.status_code == 200
        body = res_partial.json()
        assert body["started_tasks"] == ["t.new"]
        assert body["ignored_tasks"] == ["t.locked"]
