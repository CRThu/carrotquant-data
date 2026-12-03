"""
cq/data/service/table_lock.py

跨进程表级写入互斥锁。
基于操作系统的文件锁 (Windows: msvcrt.locking / POSIX: fcntl.flock)，
确保同一数据目录下同一张表在同一时刻仅允许一个写者 (CLI sync 或 REST API SyncRunner)，
防止并发修改 .staging/ 分片与 metadata.json。
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Optional

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class TableLockError(RuntimeError):
    """当目标表或任务已被其他写者持有排他锁时抛出。"""


def _sanitize_lock_name(key: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", key.strip())
    return cleaned or "default"


class TableWriteLock:
    """
    跨进程非阻塞/阻塞文件排他锁上下文管理器。

    锁文件位于 `<data_dir>/.locks/<lock_key>.lock`。
    """

    def __init__(self, data_dir: str | Path, lock_key: str, *, blocking: bool = False) -> None:
        self.data_dir = Path(data_dir)
        self.lock_key = lock_key
        self.blocking = blocking
        self.lock_path = self.data_dir / ".locks" / f"{_sanitize_lock_name(lock_key)}.lock"
        self._fp: Optional[object] = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fp = open(self.lock_path, "a+b")
        try:
            if os.name == "nt":
                # 确保文件至少有 1 字节供 msvcrt.locking 锁定区域
                fp.seek(0, os.SEEK_END)
                if fp.tell() == 0:
                    fp.write(b"\0")
                    fp.flush()
                fp.seek(0)
                mode = msvcrt.LK_LOCK if self.blocking else msvcrt.LK_NBLCK
                msvcrt.locking(fp.fileno(), mode, 1)
            else:
                flags = fcntl.LOCK_EX
                if not self.blocking:
                    flags |= fcntl.LOCK_NB
                fcntl.flock(fp.fileno(), flags)
            self._fp = fp
        except OSError as exc:
            fp.close()
            raise TableLockError(
                f"Table or task '{self.lock_key}' is currently locked by another writer ({self.lock_path})."
            ) from exc

    def release(self) -> None:
        fp = self._fp
        if fp is None:
            return
        self._fp = None
        try:
            if os.name == "nt":
                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
        finally:
            fp.close()

    def __enter__(self) -> "TableWriteLock":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.release()
