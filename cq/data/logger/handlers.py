"""
cq/data/logger/handlers.py

日志格式化器与输出处理器：
- extract_record_parts: 统一提取时间、级别、service:tag、module:func:line 与完整异常消息（兼容直调与 QueueHandler）
- _ConsoleFormatter / _FileFormatter: 统一格式 '时间 | 级别 | 服务(:tag) | 模块:方法:行号 - 消息'
- _LazyRotatingFileHandler: 延迟建目录与文件、archive/ 独立归档、按天/大小轮转、gzip 压缩、保留原始 mtime
- _BroadcasterHandler: 结构化日志投递至 LogBroadcaster
"""

from __future__ import annotations

import datetime
import gzip
import io
import logging
import os
import shutil
from pathlib import Path
from typing import Dict, Optional, Tuple

from cq.data.logger.broadcaster import (
    MAX_LOG_MESSAGE_CHARS,
    LogBroadcaster,
    log_broadcaster,
    truncate_message,
)

_ANSI_RESET = "\033[0m"
_ANSI_LEVEL_COLORS: Dict[int, str] = {
    logging.DEBUG: "\033[36m",       # Cyan
    logging.INFO: "\033[32m",        # Green
    logging.WARNING: "\033[33m",     # Yellow
    logging.ERROR: "\033[31m",       # Red
    logging.CRITICAL: "\033[1;31m",  # Bold Red
}

_EXC_FORMATTER = logging.Formatter()


def format_service_tag(service: str, record: logging.LogRecord) -> str:
    tag = getattr(record, "tag", None)
    if tag:
        return f"{service}:{tag}"
    return service


def extract_record_parts(
    record: logging.LogRecord,
    service: str,
) -> Tuple[str, str, str, Optional[str], str, str]:
    """
    单一事实来源提取 LogRecord 格式化字段：
    返回 (timestamp, level_padded, service_tag, tag, location, message)。
    同时兼容经由 QueueHandler 预处理与直接调用 Formatter/Handler 的场景。
    """
    ts = datetime.datetime.fromtimestamp(record.created).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    msg = record.getMessage()
    if record.exc_info:
        exc_text = _EXC_FORMATTER.formatException(record.exc_info)
        msg = f"{msg}\n{exc_text}" if msg else exc_text
    if record.stack_info:
        stack_text = _EXC_FORMATTER.formatStack(record.stack_info)
        msg = f"{msg}\n{stack_text}" if msg else stack_text

    tag = getattr(record, "tag", None)
    service_tag = format_service_tag(service, record)
    loc = f"{record.name}:{record.funcName}:{record.lineno}"
    return ts, f"{record.levelname: <8}", service_tag, tag, loc, msg


class _BroadcasterHandler(logging.Handler):
    """将标准 logging.LogRecord 转换为结构化字典并投递至 LogBroadcaster。"""

    def __init__(
        self,
        service: str = "sdk",
        broadcaster: Optional[LogBroadcaster] = None,
        max_message_chars: Optional[int] = MAX_LOG_MESSAGE_CHARS,
    ) -> None:
        super().__init__()
        self.service = service
        self.broadcaster = broadcaster or log_broadcaster
        self.max_message_chars = max_message_chars

    def emit(self, record: logging.LogRecord) -> None:
        try:
            ts, level_padded, service_tag, tag, loc, msg_text = extract_record_parts(record, self.service)
            bounded_msg = truncate_message(msg_text, self.max_message_chars)
            raw_line = f"{ts} | {level_padded} | {service_tag} | {loc} - {bounded_msg}"

            entry = {
                "timestamp": ts,
                "level": record.levelname,
                "logger": loc,
                "service": self.service,
                "tag": tag,
                "message": bounded_msg,
                "raw_text": raw_line,
            }
            self.broadcaster.publish(entry)
        except Exception:
            self.handleError(record)


class _ConsoleFormatter(logging.Formatter):
    """带级别着色的轻量终端日志格式化器。"""

    def __init__(self, *, service: str = "sync", use_color: bool = True) -> None:
        super().__init__()
        self.service = service
        self.use_color = use_color

    def format(self, record: logging.LogRecord) -> str:
        ts, level_str, service_tag, _, loc, msg = extract_record_parts(record, self.service)
        if self.use_color:
            color = _ANSI_LEVEL_COLORS.get(record.levelno, "")
            return (
                f"\033[32m{ts}{_ANSI_RESET} | "
                f"{color}{level_str}{_ANSI_RESET} | "
                f"\033[35m{service_tag}{_ANSI_RESET} | "
                f"\033[36m{loc}{_ANSI_RESET} - "
                f"{color}{msg}{_ANSI_RESET}"
            )
        return f"{ts} | {level_str} | {service_tag} | {loc} - {msg}"


class _FileFormatter(logging.Formatter):
    """标准纯文本落盘格式化器，与 read_log_file 解析正则严格对齐。"""

    def __init__(self, *, service: str = "sync") -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        ts, level_str, service_tag, _, loc, msg = extract_record_parts(record, self.service)
        return f"{ts} | {level_str} | {service_tag} | {loc} - {msg}"


class _LazyRotatingFileHandler(logging.Handler):
    """
    高性能延迟文件轮转处理器：
    - 仅在首条真实日志写入时才创建目录与打开文件（零空目录、零 0 字节文件）
    - 归档文件独立收口至 <log_dir>/archive/ 子目录，保持主日志目录整洁
    - 支持按天切分 (rotate_daily) + 单文件大小上限 (max_bytes) 复合轮转
    - 支持归档 gzip 压缩 (compress) 与可选保留天数 (retention_days=None 表示永久保留不清理)
    - 支持 buffered 模式（合批结束后由 Listener 统一 flush）与非 buffered 模式（逐条 flush）
    """

    def __init__(
        self,
        file_path: Path,
        *,
        max_bytes: int = 50 * 1024 * 1024,
        rotate_daily: bool = True,
        compress: bool = True,
        retention_days: Optional[int] = None,
        buffered: bool = True,
        encoding: str = "utf-8",
    ) -> None:
        super().__init__()
        self.file_path = Path(file_path)
        self.archive_dir = self.file_path.parent / "archive"
        self.max_bytes = max(0, int(max_bytes))
        self.rotate_daily = bool(rotate_daily)
        self.compress = bool(compress)
        self.retention_days = retention_days if (retention_days is not None and retention_days > 0) else None
        self.buffered = bool(buffered)
        self.encoding = encoding
        self._stream: Optional[io.TextIOWrapper] = None
        self._current_date: Optional[datetime.date] = None

    def _open_stream(self) -> io.TextIOWrapper:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        if self.file_path.exists():
            mtime = self.file_path.stat().st_mtime
            self._current_date = datetime.datetime.fromtimestamp(mtime).date()
        else:
            self._current_date = datetime.date.today()
        return open(self.file_path, "a", encoding=self.encoding)

    def _should_rollover(self, formatted_bytes_len: int) -> bool:
        if not self.file_path.exists():
            return False
        today = datetime.date.today()
        if self.rotate_daily and self._current_date is not None and today > self._current_date:
            return True
        if self.max_bytes > 0:
            current_size = self._stream.tell() if self._stream is not None else self.file_path.stat().st_size
            if current_size > 0 and (current_size + formatted_bytes_len) >= self.max_bytes:
                return True
        return False

    def _next_archive_path(self, archive_date: datetime.date) -> Path:
        self.archive_dir.mkdir(parents=True, exist_ok=True)
        stem = self.file_path.stem
        suffix = self.file_path.suffix or ".log"
        date_tag = archive_date.strftime("%Y-%m-%d")
        candidate = self.archive_dir / f"{stem}.{date_tag}{suffix}"
        if not candidate.exists() and not candidate.with_name(f"{candidate.name}.gz").exists():
            return candidate
        index = 1
        while True:
            numbered = self.archive_dir / f"{stem}.{date_tag}.{index}{suffix}"
            if not numbered.exists() and not numbered.with_name(f"{numbered.name}.gz").exists():
                return numbered
            index += 1

    def _do_rollover(self) -> None:
        if self._stream is not None:
            self._stream.flush()
            self._stream.close()
            self._stream = None

        archive_date = self._current_date or datetime.date.today()
        if self.file_path.exists() and self.file_path.stat().st_size > 0:
            orig_stat = self.file_path.stat()
            dest = self._next_archive_path(archive_date)
            try:
                os.replace(self.file_path, dest)
            except PermissionError:
                self._stream = self._open_stream()
                self._current_date = archive_date
                return
            if self.compress:
                gz_path = dest.with_name(f"{dest.name}.gz")
                with open(dest, "rb") as f_in, gzip.open(gz_path, "wb") as f_out:
                    shutil.copyfileobj(f_in, f_out)
                dest.unlink(missing_ok=True)
                os.utime(gz_path, (orig_stat.st_atime, orig_stat.st_mtime))

        self._cleanup_expired_archives()
        self._stream = self._open_stream()

    def _cleanup_expired_archives(self) -> None:
        if self.retention_days is None or not self.archive_dir.exists():
            return
        cutoff = datetime.datetime.now().timestamp() - (self.retention_days * 86400)
        stem = self.file_path.stem
        for item in self.archive_dir.iterdir():
            if not item.is_file():
                continue
            if item.name.startswith(f"{stem}.") and item.stat().st_mtime < cutoff:
                item.unlink(missing_ok=True)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record) + "\n"
            msg_bytes_len = len(msg.encode(self.encoding, errors="replace"))
            with self.lock:
                if self._stream is None:
                    self._stream = self._open_stream()
                if self._should_rollover(msg_bytes_len):
                    self._do_rollover()
                self._stream.write(msg)
                if not self.buffered or record.levelno >= logging.ERROR:
                    self._stream.flush()
        except Exception:
            self.handleError(record)

    def flush(self) -> None:
        with self.lock:
            if self._stream is not None:
                try:
                    self._stream.flush()
                except Exception:
                    pass

    def close(self) -> None:
        with self.lock:
            if self._stream is not None:
                try:
                    self._stream.flush()
                    self._stream.close()
                except Exception:
                    pass
                self._stream = None
        super().close()
