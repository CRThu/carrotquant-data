"""
tests/unit/logger/test_logger.py

统一日志子系统（cq/data/logger/）单元测试。
"""

import asyncio
import sys
import threading
import time

import pytest

from cq.data.logger import (
    MAX_LOG_MESSAGE_CHARS,
    LogBroadcaster,
    SuppressOutput,
    configure_logging,
    get_logger,
    log_broadcaster,
    log_manager,
    read_log_file,
    shutdown_logging,
)


def test_log_broadcaster_bounded_query_and_filters():
    """验证 LogBroadcaster 历史存储、级别/服务/关键字过滤与游标分页。"""
    broadcaster = LogBroadcaster()
    broadcaster.clear_history()

    for i in range(10):
        broadcaster.publish(
            {
                "timestamp": f"2026-12-02 10:00:0{i}.000",
                "level": "ERROR" if i % 2 == 0 else "INFO",
                "logger": "cq.data.sync",
                "service": "sync" if i < 5 else "server",
                "message": f"event-{i}",
            }
        )

    items, total, has_more = broadcaster.get_history(limit=3, level="ERROR", service="server")
    assert total == 2
    assert has_more is False
    assert [x["message"] for x in items] == ["event-6", "event-8"]

    # before_id 游标向后翻页
    older, total_older, _ = broadcaster.get_history(limit=5, before_id=items[-1]["id"])
    assert total_older >= 1
    assert all(x["id"] < items[-1]["id"] for x in older)


def test_log_broadcaster_zero_log_cold_start():
    """验证冷启动 0 日志状态下的读取与空历史返回。"""
    broadcaster = LogBroadcaster()
    broadcaster.clear_history()

    items, total, has_more = broadcaster.get_history()
    assert items == []
    assert total == 0
    assert has_more is False


def test_log_broadcaster_subscribe_unsubscribe_and_filter_cleanup():
    """验证客户端订阅、动态过滤更新与断连清理。"""
    broadcaster = LogBroadcaster()
    sub1 = broadcaster.subscribe(level="WARNING", service="server")
    sub2 = broadcaster.subscribe(keyword="alpha")

    assert id(sub1) in broadcaster._subscribers
    assert id(sub2) in broadcaster._subscribers

    sub1.update_filter(level="ERROR", service="living", keyword="boom")
    assert sub1.matches({"level": "ERROR", "service": "living", "logger": "cq", "message": "boom happened"})
    assert not sub1.matches({"level": "INFO", "service": "living", "logger": "cq", "message": "boom happened"})

    broadcaster.unsubscribe(sub1)
    broadcaster.unsubscribe(sub2)
    assert id(sub1) not in broadcaster._subscribers
    assert id(sub2) not in broadcaster._subscribers


def test_log_broadcaster_high_concurrency_multithreaded():
    """验证多线程高并发写入日志时的线程安全性。"""
    broadcaster = LogBroadcaster()
    broadcaster.clear_history()

    def worker(thread_idx: int) -> None:
        for i in range(50):
            broadcaster.publish(
                {
                    "level": "INFO",
                    "service": "sync",
                    "logger": "cq.data.worker",
                    "message": f"thread {thread_idx} log {i}",
                }
            )

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    items, total, _ = broadcaster.get_history(limit=500)
    assert total == 500
    assert len(items) == 500


def test_log_broadcaster_special_characters_and_truncation(tmp_path):
    """验证换行符、Emoji 序列化与超长日志截断保护。"""
    log_broadcaster.clear_history()
    configure_logging(
        service="server",
        log_dir=tmp_path / "logs",
        level="INFO",
        console=False,
        file=False,
        broadcaster=True,
    )
    try:
        logger = get_logger("cq.data.test_trunc")
        special_msg = "📈 [Sync] 特殊字符 \n 换行 & Quote \" ' ✅ 🚀"
        logger.info(special_msg)
        logger.info("X" * (MAX_LOG_MESSAGE_CHARS + 500))
        log_manager.flush()

        items, _, _ = log_broadcaster.get_history(limit=10)
        assert any(special_msg in item["message"] for item in items)
        long_items = [item for item in items if item["message"].startswith("XXX")]
        assert len(long_items) == 1
        assert len(long_items[0]["message"]) < MAX_LOG_MESSAGE_CHARS + 100
        assert "[truncated 500 chars]" in long_items[0]["message"]

        # 验证 max_message_chars=0 关闭截断
        log_broadcaster.clear_history()
        configure_logging(
            service="server",
            log_dir=tmp_path / "logs",
            level="INFO",
            console=False,
            file=False,
            broadcaster=True,
            max_message_chars=0,
        )
        raw_long = "Y" * (MAX_LOG_MESSAGE_CHARS + 200)
        get_logger("cq.data.test_unbounded").info(raw_long)
        log_manager.flush()
        unbounded_items, _, _ = log_broadcaster.get_history(limit=5)
        assert unbounded_items[0]["message"] == raw_long
    finally:
        shutdown_logging()


def test_configure_logging_lazy_dir_and_file_rotation_and_tail_read(tmp_path):
    """
    验证：
    1. 未真实写日志前绝不创建空目录或 0 字节文件；
    2. 写入后落盘至 <log_dir>/<service>.log；
    3. 超过 max_size_mb 触发轮转并 gzip 压缩，retention_days=None 永久保留归档；
    4. read_log_file 支持大文件尾部安全分页与级别/关键字过滤。
    """
    log_dir = tmp_path / "unified_logs"
    log_broadcaster.clear_history()

    target = configure_logging(
        service="sync",
        log_dir=log_dir,
        level="INFO",
        console=False,
        file=True,
        broadcaster=True,
        max_size_mb=1,  # 配合手动调小 handler.max_bytes 验证轮转
        rotate_daily=True,
        compress=True,
        retention_days=None,
    )
    try:
        # 延迟建目录与文件：此时目录和文件都不应存在
        assert target == log_dir / "sync.log"
        assert not log_dir.exists()
        assert not target.exists()

        # 调小轮转阈值以在单测中触发轮转归档与压缩
        for h in log_manager._handlers:
            if hasattr(h, "max_bytes"):
                h.max_bytes = 250

        logger = get_logger(__name__, tag="batch")
        for idx in range(13):
            if idx % 3 == 0:
                logger.error("critical sync failure #%d %s", idx, "A" * 40)
            else:
                logger.info("normal sync progress #%d %s", idx, "B" * 40)
        log_manager.flush()

        assert log_dir.is_dir()
        assert target.is_file()
        assert list(log_dir.glob("sync.*.log.gz")) == [], "归档包不应散落在主日志根目录"
        gz_archives = list((log_dir / "archive").glob("sync.*.log.gz"))
        assert len(gz_archives) >= 1, "超过阈值后应自动轮转并 gzip 压缩至 archive/ 目录（不清理）"

        # 验证 Broadcaster 同步收到带 tag 与函数名定位的日志
        hist_items, _, _ = log_broadcaster.get_history(limit=20, service="sync", tag="batch")
        assert len(hist_items) == 13
        assert "test_configure_logging_lazy_dir_and_file_rotation_and_tail_read:" in hist_items[0]["logger"]

        # 验证 read_log_file 尾部读取与 service/tag/level 过滤
        err_items, _, _ = read_log_file(log_dir, service="sync", level="ERROR", tag="batch", limit=10)
        assert len(err_items) >= 1
        assert all(item["level"] == "ERROR" and item["tag"] == "batch" for item in err_items)
    finally:
        shutdown_logging()


def test_suppress_output():
    """验证 SuppressOutput 静默输出与多线程并发引用计数安全恢复。"""
    stdout_before = sys.stdout
    stderr_before = sys.stderr

    with SuppressOutput():
        print("This print should be suppressed")
        sys.stderr.write("This err should be suppressed\n")
        with SuppressOutput():
            print("Nested suppress")
        assert sys.stdout is not stdout_before

    assert sys.stdout is stdout_before
    assert sys.stderr is stderr_before


def test_read_log_file_rejects_path_traversal(tmp_path):
    """验证 read_log_file 严格拦截目录穿越 service 参数。"""
    with pytest.raises(ValueError, match="非法日志服务名"):
        read_log_file(tmp_path, service="../secret")
    with pytest.raises(ValueError, match="非法日志服务名"):
        read_log_file(tmp_path, service="a/b")


def test_settings_log_properties_sync_with_logs_config():
    """验证 Settings.log_dir / log_level 变更实时同步至 settings.logs。"""
    from cq.data.config.settings import Settings

    s = Settings()
    s.log_dir = "/tmp/custom_logs"
    s.log_level = "warning"
    assert s.logs.dir == "/tmp/custom_logs"
    assert s.logs.level == "WARNING"


@pytest.mark.asyncio
async def test_log_broadcaster_cross_thread_asyncio_wakeup():
    """验证后台 Worker 线程发布日志能够跨线程安全唤醒主事件循环中的订阅队列。"""
    broadcaster = LogBroadcaster()
    sub = broadcaster.subscribe(level="INFO", service="living")
    try:
        def bg_worker() -> None:
            time.sleep(0.02)
            broadcaster.publish(
                {
                    "timestamp": "2026-12-02 12:00:00.000",
                    "level": "INFO",
                    "logger": "cq.data.worker",
                    "service": "living",
                    "message": "Async wakeup from thread",
                }
            )

        t = threading.Thread(target=bg_worker)
        t.start()

        entry = await asyncio.wait_for(sub.queue.get(), timeout=1.0)
        assert entry["message"] == "Async wakeup from thread"
        t.join()
    finally:
        broadcaster.unsubscribe(sub)


def test_console_formatter_and_null_handler_and_exception_logging(tmp_path):
    """验证 _ConsoleFormatter 着色/纯文本、NullHandler 空配置、异常堆栈与 get_logger(None)。"""
    import logging
    from cq.data.logger.handlers import _ConsoleFormatter

    rec = logging.LogRecord(
        name="cq.data.my-plugin",
        level=logging.ERROR,
        pathname=__file__,
        lineno=10,
        msg="boom",
        args=(),
        exc_info=None,
    )
    plain = _ConsoleFormatter(service="server", use_color=False).format(rec)
    colored = _ConsoleFormatter(service="server", use_color=True).format(rec)
    assert "| ERROR    | server | cq.data.my-plugin:" in plain
    assert "\033[" in colored and "\033[" not in plain

    # 全关闭 sink 时走 NullHandler
    configure_logging(service="sdk", log_dir=tmp_path, console=False, file=False, broadcaster=False)
    assert log_manager.active_service == "sdk"
    get_logger(None).info("noop log")
    shutdown_logging()
    assert log_manager.active_log_dir is None

    # 异常堆栈完整写入文件与广播
    log_broadcaster.clear_history()
    log_dir = tmp_path / "exc_logs"
    configure_logging(service="sync", log_dir=log_dir, console=False, file=True, broadcaster=True, buffered=False)
    try:
        try:
            1 / 0
        except ZeroDivisionError:
            get_logger("my-plugin", tag="math calc").exception("division failed")
        log_manager.flush()

        items, _, _ = read_log_file(log_dir, service=" sync ")
        assert len(items) == 1
        assert items[0]["tag"] == "math_calc"
        assert "ZeroDivisionError" in items[0]["message"]
        assert "my-plugin" in items[0]["logger"]
    finally:
        shutdown_logging()


def test_rotating_handler_daily_retention_and_windows_permission_deferral(tmp_path, monkeypatch):
    """验证按天轮转、compress=False、retention_days 清理与 PermissionError 顺延不丢日志。"""
    import datetime
    import logging
    import os
    from cq.data.logger.handlers import _FileFormatter, _LazyRotatingFileHandler

    log_dir = tmp_path / "rot_logs"
    target = log_dir / "living.log"
    handler = _LazyRotatingFileHandler(
        target,
        max_bytes=0,
        rotate_daily=True,
        compress=False,
        retention_days=1,
        buffered=False,
    )
    handler.setFormatter(_FileFormatter(service="living"))

    rec = logging.LogRecord("cq.data.test", logging.INFO, __file__, 1, "day1 line", (), None)
    handler.emit(rec)
    # 模拟昨日文件与过期归档
    handler._current_date = datetime.date.today() - datetime.timedelta(days=1)
    stale_archive = handler.archive_dir / "living.2020-01-01.log"
    handler.archive_dir.mkdir(parents=True, exist_ok=True)
    stale_archive.write_text("old", encoding="utf-8")
    old_ts = time.time() - 5 * 86400
    os.utime(stale_archive, (old_ts, old_ts))

    # 模拟 Windows PermissionError 顺延
    orig_replace = os.replace
    monkeypatch.setattr(os, "replace", lambda *a, **kw: (_ for _ in ()).throw(PermissionError("locked")))
    rec2 = logging.LogRecord("cq.data.test", logging.INFO, __file__, 2, "locked day2", (), None)
    handler.emit(rec2)
    assert "locked day2" in target.read_text(encoding="utf-8")

    # 恢复 os.replace -> 成功按天轮转（不压缩）并清理过期归档
    monkeypatch.setattr(os, "replace", orig_replace)
    rec3 = logging.LogRecord("cq.data.test", logging.INFO, __file__, 3, "day2 rotated", (), None)
    handler.emit(rec3)
    handler.close()

    assert not stale_archive.exists()
    assert len(list(handler.archive_dir.glob("living.*.log"))) == 1
    assert "day2 rotated" in target.read_text(encoding="utf-8")


def test_broadcaster_slow_consumer_eviction_and_file_tail_pagination(tmp_path):
    """验证慢消费者队列淘汰、queue 实例退订与 read_log_file 分页/截断窗口。"""
    broadcaster = LogBroadcaster()
    sub = broadcaster.subscribe(max_queue=16)
    try:
        for i in range(25):
            broadcaster.publish({"level": "INFO", "service": "server", "logger": "x", "message": f"m-{i}"})
        assert sub.queue.qsize() == 16
        assert sub.queue.get_nowait()["message"] == "m-9"
    finally:
        broadcaster.unsubscribe(sub.queue)
        assert id(sub) not in broadcaster._subscribers

    # 验证 max_scan_bytes 截断与 offset 分页
    log_file = tmp_path / "server.log"
    lines = [
        f"2026-12-02 10:00:{i:02d}.000 | INFO     | server | cq.data.test:fn:{i} - entry-{i} " + ("Z" * 30)
        for i in range(20)
    ]
    log_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    page1, has_more1, truncated = read_log_file(tmp_path, service="server", limit=3, offset=0, max_scan_bytes=600)
    assert truncated is True
    assert len(page1) == 3
    assert page1[-1]["message"].startswith("entry-19")
    assert has_more1 is True

    page2, _, _ = read_log_file(tmp_path, service="server", limit=3, offset=3, max_scan_bytes=600)
    assert len(page2) >= 1
    assert page2[-1]["message"].startswith("entry-16")


def test_suppress_output_multithreaded_refcount():
    """验证多线程并发进入/退出 SuppressOutput 时正确恢复原始 stdout/stderr。"""
    stdout_before = sys.stdout
    stderr_before = sys.stderr
    barrier = threading.Barrier(4)

    def worker() -> None:
        barrier.wait()
        with SuppressOutput():
            print("silenced")
            time.sleep(0.01)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sys.stdout is stdout_before
    assert sys.stderr is stderr_before
