"""
cq/data/utils/memory.py

物理内存探测与读取前 OOM 预检工具。
用于在 Polars 全量物化或 NumPy 矩阵分配前估算内存需求并快速失败，避免整机卡死或进程崩溃。
"""

from __future__ import annotations

import ctypes
import os
from typing import Mapping, Optional

import polars as pl


def get_available_memory() -> Optional[int]:
    """获取当前系统可用物理内存（字节）；无法探测时返回 None。"""
    try:
        if os.name == "nt":
            class _MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = _MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                return int(stat.ullAvailPhys)
            return None

        if os.path.exists("/proc/meminfo"):
            with open("/proc/meminfo", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("MemAvailable:"):
                        kb = int(line.split()[1])
                        return kb * 1024

        if hasattr(os, "sysconf"):
            pages = os.sysconf("SC_AVPHYS_PAGES")
            page_size = os.sysconf("SC_PAGE_SIZE")
            if pages > 0 and page_size > 0:
                return int(pages) * int(page_size)
    except Exception:
        return None
    return None


def _dtype_byte_width(dtype: pl.DataType) -> int:
    """估算单个 Polars 数据类型每行平均字节数。"""
    if dtype in (pl.Int64, pl.UInt64, pl.Float64):
        return 8
    if dtype in (pl.Int32, pl.UInt32, pl.Float32, pl.Date):
        return 4
    if dtype in (pl.Int16, pl.UInt16):
        return 2
    if dtype in (pl.Int8, pl.UInt8, pl.Boolean):
        return 1
    if isinstance(dtype, (pl.Datetime, pl.Duration, pl.Time)):
        return 8
    if dtype in (pl.String, getattr(pl, "Utf8", pl.String)):
        return 24
    return 16


def estimate_polars_memory(
    row_count: int,
    schema: Mapping[str, pl.DataType],
    *,
    sort: bool = True,
) -> int:
    """按行数、列类型及是否排序估算 Polars 物化峰值内存（字节）。"""
    if row_count <= 0 or not schema:
        return 0
    row_bytes = sum(_dtype_byte_width(dt) for dt in schema.values())
    base_bytes = int(row_count) * row_bytes
    return int(base_bytes * (2.0 if sort else 1.0))


def ensure_memory_available(
    need_bytes: int,
    *,
    operation: str,
    safety_ratio: float = 0.85,
) -> None:
    """若预估所需内存超过当前可用物理内存安全线，立即抛出 MemoryError。"""
    if need_bytes <= 0:
        return
    avail = get_available_memory()
    if avail is None:
        return
    limit = int(avail * safety_ratio)
    if need_bytes > limit:
        gib = 1024 ** 3
        raise MemoryError(
            f"[{operation}] 预估所需内存 {need_bytes / gib:.2f} GiB 超过当前可用物理内存安全上限 "
            f"({limit / gib:.2f} GiB / 总可用 {avail / gib:.2f} GiB)，请缩小时间/标的范围、"
            "使用 columns 列裁剪、传 sort=False 或改用 scan() 流式处理。"
        )


def preflight_lazy_memory(
    lf: pl.LazyFrame,
    *,
    operation: str,
    sort: bool = True,
    safety_ratio: float = 0.85,
) -> int:
    """通过轻量 pl.len() 探测过滤后精确行数，在全量物化前执行内存安全校验。"""
    schema = lf.collect_schema()
    if not schema:
        return 0
    row_count = int(lf.select(pl.len()).collect().item())
    need_bytes = estimate_polars_memory(row_count, schema, sort=sort)
    ensure_memory_available(need_bytes, operation=operation, safety_ratio=safety_ratio)
    return row_count
