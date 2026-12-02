"""
cq/data/logger/manager.py

统一日志门面 (get_logger)、异步 Queue-Drain 监听器与全局生命周期管理器 (LogManager)。
"""

from __future__ import annotations

import atexit
import logging
import logging.handlers
import os
import queue
import re
import sys
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from cq.data.logger.broadcaster import (
    MAX_LOG_MESSAGE_CHARS,
    level_to_int,
    log_broadcaster,
    normalize_level_name,
)
from cq.data.logger.handlers import (
    _BroadcasterHandler,
    _ConsoleFormatter,
    _FileFormatter,
    _LazyRotatingFileHandler,
)

BASE_LOGGER_NAME = "cq.data"
DEFAULT_BATCH_DRAIN_SIZE = 128

# 确保库导入时即挂载 NullHandler，避免未初始化日志时标准库输出警告
_base_logger = logging.getLogger(BASE_LOGGER_NAME)
if not _base_logger.handlers:
    _base_logger.addHandler(logging.NullHandler())


class _TaggedLoggerAdapter(logging.LoggerAdapter):
    """轻量级 Tag 适配器，将可选 tag 合并至 LogRecord.extra。"""

    def process(self, msg: Any, kwargs: Dict[str, Any]) -> Tuple[Any, Dict[str, Any]]:
        extra = dict(self.extra or {})
        if "extra" in kwargs and isinstance(kwargs["extra"], dict):
            extra.update(kwargs["extra"])
        kwargs["extra"] = extra
        return msg, kwargs


def get_logger(
    name: Optional[str] = None,
    *,
    tag: Optional[str] = None,
) -> Union[logging.Logger, logging.LoggerAdapter]:
    """
    获取 CarrotQuant 统一命名空间下的 Logger。
    所有业务模块应通过此函数获取 logger，而非直接依赖第三方日志库。
    可选传入 tag（如 'ws'、'ashare.snapshot'），将格式化为 'service:tag'。
    """
    if not name or name == BASE_LOGGER_NAME:
        base = logging.getLogger(BASE_LOGGER_NAME)
    elif name.startswith(f"{BASE_LOGGER_NAME}."):
        base = logging.getLogger(name)
    else:
        base = logging.getLogger(f"{BASE_LOGGER_NAME}.{name}")

    cleaned_tag = re.sub(r"[\s|]+", "_", str(tag).strip()) if tag else ""
    if cleaned_tag:
        return _TaggedLoggerAdapter(base, {"tag": cleaned_tag})
    return base


class _FlushBarrier:
    """内部队列刷新栅栏对象，确保 QueueListener 已处理完之前所有日志记录。"""

    def __init__(self) -> None:
        self.event = threading.Event()


class _FlushableQueueListener(logging.handlers.QueueListener):
    """
    支持 Queue-Drain 批量消费与确定性 flush 栅栏的后台监听器：
    - 阻塞等待首条日志后，立即 non-blocking 抽干队列内积压记录（上限 DEFAULT_BATCH_DRAIN_SIZE）
    - 批次消费完毕后统一 flush 各 Handler，既保证单条零延迟可见，又避免突发刷屏时逐条 syscall
    - 收到 _SENTINEL 时确保剩余消息全部落盘并退出（atexit 零丢包）
    """

    def _flush_handlers(self) -> None:
        for handler in self.handlers:
            try:
                handler.flush()
            except Exception:
                pass

    def _monitor(self) -> None:
        has_task_done = hasattr(self.queue, "task_done")
        while True:
            try:
                first = self.dequeue(True)
            except queue.Empty:
                continue

            batch: List[Any] = [first]
            while len(batch) < DEFAULT_BATCH_DRAIN_SIZE:
                try:
                    batch.append(self.dequeue(False))
                except queue.Empty:
                    break

            stop_requested = False
            for record in batch:
                if record is self._sentinel:
                    stop_requested = True
                    if has_task_done:
                        self.queue.task_done()
                    continue
                if isinstance(record, _FlushBarrier):
                    self._flush_handlers()
                    record.event.set()
                elif not stop_requested:
                    self.handle(record)
                if has_task_done:
                    self.queue.task_done()

            self._flush_handlers()
            if stop_requested:
                break


class LogManager:
    """
    统一日志管理器（SSOT）：
    负责装配与平滑重建 QueueHandler -> QueueListener -> [Console / File / Broadcaster] 管线。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._queue: Optional[queue.SimpleQueue] = None
        self._queue_handler: Optional[logging.handlers.QueueHandler] = None
        self._listener: Optional[_FlushableQueueListener] = None
        self._handlers: List[logging.Handler] = []
        self._active_service: Optional[str] = None
        self._active_log_dir: Optional[Path] = None
        self._broadcaster_enabled: bool = False
        self._atexit_registered: bool = False

    @property
    def active_service(self) -> Optional[str]:
        return self._active_service

    @property
    def active_log_dir(self) -> Optional[Path]:
        return self._active_log_dir

    @property
    def broadcaster_enabled(self) -> bool:
        return self._broadcaster_enabled

    def configure(
        self,
        *,
        service: str = "sync",
        log_dir: Union[str, Path] = "logs",
        level: str = "INFO",
        console: bool = True,
        file: bool = True,
        broadcaster: bool = False,
        max_size_mb: int = 50,
        rotate_daily: bool = True,
        compress: bool = True,
        retention_days: Optional[int] = None,
        max_message_chars: Optional[int] = MAX_LOG_MESSAGE_CHARS,
        buffered: bool = True,
    ) -> Path:
        """配置全局 'cq.data' 异步日志管线，返回目标日志文件路径。"""
        norm_level = normalize_level_name(level)
        int_level = level_to_int(norm_level)

        dir_path = Path(log_dir)
        if not dir_path.is_absolute():
            dir_path = Path.cwd() / dir_path
        log_file_path = dir_path / f"{service}.log"

        new_handlers: List[logging.Handler] = []
        if console:
            stream = sys.__stderr__ if sys.__stderr__ is not None else sys.stderr
            use_color = bool(getattr(stream, "isatty", lambda: False)())
            ch = logging.StreamHandler(stream)
            ch.setLevel(int_level)
            ch.setFormatter(_ConsoleFormatter(service=service, use_color=use_color))
            new_handlers.append(ch)

        if file:
            fh = _LazyRotatingFileHandler(
                log_file_path,
                max_bytes=max(0, int(max_size_mb)) * 1024 * 1024,
                rotate_daily=rotate_daily,
                compress=compress,
                retention_days=retention_days,
                buffered=buffered,
            )
            fh.setLevel(int_level)
            fh.setFormatter(_FileFormatter(service=service))
            new_handlers.append(fh)

        if broadcaster:
            bh = _BroadcasterHandler(
                service=service,
                broadcaster=log_broadcaster,
                max_message_chars=max_message_chars,
            )
            bh.setLevel(int_level)
            new_handlers.append(bh)

        with self._lock:
            self._shutdown_unlocked()

            root_pkg_logger = logging.getLogger(BASE_LOGGER_NAME)
            root_pkg_logger.handlers.clear()
            root_pkg_logger.setLevel(int_level)
            root_pkg_logger.propagate = False

            if new_handlers:
                q: queue.SimpleQueue = queue.SimpleQueue()
                qh = logging.handlers.QueueHandler(q)
                qh.setLevel(int_level)
                listener = _FlushableQueueListener(q, *new_handlers, respect_handler_level=True)
                listener.start()

                root_pkg_logger.addHandler(qh)
                self._queue = q
                self._queue_handler = qh
                self._listener = listener
                self._handlers = new_handlers
            else:
                root_pkg_logger.addHandler(logging.NullHandler())

            self._active_service = service
            self._active_log_dir = dir_path
            self._broadcaster_enabled = broadcaster

            if not self._atexit_registered:
                atexit.register(self.shutdown)
                self._atexit_registered = True

        return log_file_path

    def flush(self) -> None:
        """等待内存队列中的待处理日志全部刷新到各个 Handler。"""
        with self._lock:
            q = self._queue
            listener = self._listener
            handlers = list(self._handlers)
        if q is not None and listener is not None:
            barrier = _FlushBarrier()
            q.put_nowait(barrier)
            barrier.event.wait(timeout=2.0)
        for h in handlers:
            try:
                h.flush()
            except Exception:
                pass

    def shutdown(self) -> None:
        with self._lock:
            self._shutdown_unlocked()

    def _shutdown_unlocked(self) -> None:
        # 先摘除包级 QueueHandler，确保 stop() 期间不会有新日志写入已停止队列
        root_pkg_logger = logging.getLogger(BASE_LOGGER_NAME)
        root_pkg_logger.handlers.clear()
        root_pkg_logger.addHandler(logging.NullHandler())
        root_pkg_logger.propagate = True

        if self._listener is not None:
            try:
                self._listener.stop()
            except Exception:
                pass
            self._listener = None

        if self._queue is not None:
            while True:
                try:
                    leftover = self._queue.get_nowait()
                except queue.Empty:
                    break
                if isinstance(leftover, _FlushBarrier):
                    leftover.event.set()

        for h in self._handlers:
            try:
                h.close()
            except Exception:
                pass
        self._handlers = []
        self._queue_handler = None
        self._queue = None
        self._active_service = None
        self._active_log_dir = None
        self._broadcaster_enabled = False


log_manager = LogManager()


def configure_logging(
    *,
    service: str = "sync",
    logs: Any = None,
    log_dir: Optional[Union[str, Path]] = None,
    level: Optional[str] = None,
    console: Optional[bool] = None,
    file: Optional[bool] = None,
    broadcaster: bool = False,
    max_size_mb: Optional[int] = None,
    rotate_daily: Optional[bool] = None,
    compress: Optional[bool] = None,
    retention_days: Optional[int] = None,
    max_message_chars: Optional[int] = None,
    buffered: Optional[bool] = None,
) -> Path:
    """统一日志初始化入口（支持传入 LogsConfig 对象或单项覆盖）。"""
    resolved_dir = log_dir if log_dir is not None else getattr(logs, "dir", "logs")
    resolved_level = level if level is not None else getattr(logs, "level", "INFO")
    resolved_console = console if console is not None else getattr(logs, "console", True)
    resolved_file = file if file is not None else getattr(logs, "file", True)
    resolved_max_mb = max_size_mb if max_size_mb is not None else getattr(logs, "max_size_mb", 50)
    resolved_daily = rotate_daily if rotate_daily is not None else getattr(logs, "rotate_daily", True)
    resolved_compress = compress if compress is not None else getattr(logs, "compress", True)
    resolved_retention = retention_days if retention_days is not None else getattr(logs, "retention_days", None)
    resolved_max_chars = (
        max_message_chars
        if max_message_chars is not None
        else getattr(logs, "max_message_chars", MAX_LOG_MESSAGE_CHARS)
    )
    resolved_buffered = buffered if buffered is not None else getattr(logs, "buffered", True)

    return log_manager.configure(
        service=service,
        log_dir=resolved_dir,
        level=resolved_level,
        console=resolved_console,
        file=resolved_file,
        broadcaster=broadcaster,
        max_size_mb=resolved_max_mb,
        rotate_daily=resolved_daily,
        compress=resolved_compress,
        retention_days=resolved_retention,
        max_message_chars=resolved_max_chars,
        buffered=resolved_buffered,
    )


def shutdown_logging() -> None:
    """安全刷新并关闭全局日志管线。"""
    log_manager.shutdown()


class SuppressOutput:
    """
    线程安全的上下文管理器，用于彻底屏蔽底层 C/Python 第三方库直接向 stdout/stderr 的打印输出。
    采用类级引用计数，确保多线程并发进入/退出时不会恢复错误的流句柄。
    """

    _lock = threading.Lock()
    _ref_count: int = 0
    _orig_stdout = None
    _orig_stderr = None
    _devnull_out = None
    _devnull_err = None

    def __enter__(self) -> "SuppressOutput":
        with SuppressOutput._lock:
            if SuppressOutput._ref_count == 0:
                SuppressOutput._orig_stdout = sys.stdout
                SuppressOutput._orig_stderr = sys.stderr
                if SuppressOutput._devnull_out is None or SuppressOutput._devnull_out.closed:
                    SuppressOutput._devnull_out = open(os.devnull, "w")
                if SuppressOutput._devnull_err is None or SuppressOutput._devnull_err.closed:
                    SuppressOutput._devnull_err = open(os.devnull, "w")
                sys.stdout = SuppressOutput._devnull_out
                sys.stderr = SuppressOutput._devnull_err
            SuppressOutput._ref_count += 1
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        with SuppressOutput._lock:
            if SuppressOutput._ref_count > 0:
                SuppressOutput._ref_count -= 1
                if SuppressOutput._ref_count == 0:
                    sys.stdout = SuppressOutput._orig_stdout
                    sys.stderr = SuppressOutput._orig_stderr
                    SuppressOutput._orig_stdout = None
                    SuppressOutput._orig_stderr = None
