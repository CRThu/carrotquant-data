"""
cq/data/living/storage/stream.py

Living 实时流（streams）二级 Parquet 存储控制器：
- 入队前按 (symbol, timestamp) 做轻量去重；
- 盘中微批刷入 year=YYYY/month=MM/day=DD/.staging；
- 盘后按 flush.archive 或启动自愈时复用 ParquetStorage.finalize 合并为 data.parquet。
"""

from __future__ import annotations

import asyncio
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

import polars as pl
from cq.data.logger import get_logger
from cq.data.storage.metadata import refresh_metadata_from_storage
from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.utils.time_utils import local_day_to_utc_ymds

logger = get_logger(__name__)


class StreamStorage:
    """
    实时流二级 Parquet 存储控制器（面向 streams）。
    - 入队前按 (symbol, timestamp) 做轻量去重；
    - 盘中微批刷入 day=DD/.staging；
    - 盘后或启动自愈时复用 ParquetStorage.finalize 合并为 day=DD/data.parquet。
    """

    def __init__(
        self,
        table: str,
        storage_dir: str | Path,
        *,
        timezone: str,
        compression_level: int = 7,
        attrs: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.table = table
        self.data_dir = Path(storage_dir)
        self.tz_name = timezone
        self._attrs: Optional[Dict[str, Any]] = dict(attrs) if attrs else None
        self._storage = ParquetStorage(
            data_dir=str(self.data_dir),
            category="timeseries",
            partition="day",
            compression_level=compression_level,
            format_suffix=False,
        )
        self._lock = threading.Lock()
        self._async_lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._buffer: List[Dict[str, Any]] = []
        self._last_ts_by_symbol: Dict[str, int] = {}
        self._schema_dict: Dict[str, str] = {}

    def _get_io_lock(self) -> asyncio.Lock:
        """获取绑定到当前运行事件循环的异步互斥锁，序列化刷盘与归档。"""
        loop = asyncio.get_running_loop()
        if self._async_lock is None or self._lock_loop is not loop:
            self._async_lock = asyncio.Lock()
            self._lock_loop = loop
        return self._async_lock

    def append(self, frames: Sequence[Any]) -> int:
        """
        将采集到的行情帧增量追加到微批缓冲区，按 (symbol, timestamp) 过滤未更新或时间倒退帧。
        返回实际入队的帧数。
        """
        if not frames:
            return 0

        added = 0
        with self._lock:
            for frame in frames:
                last_ts = self._last_ts_by_symbol.get(frame.symbol)
                if last_ts is not None and frame.timestamp <= last_ts:
                    continue
                self._last_ts_by_symbol[frame.symbol] = frame.timestamp
                self._buffer.append(frame.to_dict())
                added += 1
        return added

    def pending_count(self) -> int:
        """返回当前内存中尚未刷盘的缓冲帧数。"""
        with self._lock:
            return len(self._buffer)

    def _utc_day_dirs_for_trade_date(self, target_date: str) -> List[Path]:
        """将市场本地交易日映射到对应 UTC 0 的物理日目录列表（同日 1 个，跨 UTC 零点 2 个）。"""
        ymds = local_day_to_utc_ymds(target_date, source_tz=self.tz_name)
        table_dir = self.data_dir / self.table
        return [
            table_dir / f"year={y}" / f"month={m:02d}" / f"day={d:02d}"
            for y, m, d in ymds
        ]

    def has_staged_data(self, target_date: Optional[str] = None) -> bool:
        """检查磁盘上是否存在尚未归档的 .staging 分片。"""
        table_dir = self.data_dir / self.table
        if not table_dir.exists():
            return False

        if target_date is not None:
            for day_dir in self._utc_day_dirs_for_trade_date(target_date):
                stage_dir = day_dir / ".staging"
                if stage_dir.is_dir() and any(stage_dir.glob("*.parquet")):
                    return True
            return False

        return any(sd.is_dir() and any(sd.glob("*.parquet")) for sd in table_dir.glob("**/.staging"))

    def _write_chunk_sync(self, batch: List[Dict[str, Any]]) -> Dict[str, str]:
        df = pl.DataFrame(batch, infer_schema_length=None)
        self._storage.write_series(self.table, df, mode="append")
        return {k: str(v) for k, v in df.schema.items()}

    async def _flush_chunk_unlocked(self) -> int:
        with self._lock:
            if not self._buffer:
                return 0
            batch = self._buffer
            self._buffer = []

        try:
            schema_dict = await asyncio.to_thread(self._write_chunk_sync, batch)
        except Exception:
            with self._lock:
                self._buffer = batch + self._buffer
            raise

        self._schema_dict = schema_dict
        logger.debug(f"[Living:Storage:{self.table}] 微批刷盘 {len(batch)} 条至 .staging")
        return len(batch)

    async def flush_chunk(self) -> int:
        """将当前内存微批缓冲刷盘至 .staging 目录；失败时无损回退缓冲区。"""
        async with self._get_io_lock():
            return await self._flush_chunk_unlocked()

    def _build_staging_filter(self, target_date: Optional[str]) -> Optional[Callable[[Path], bool]]:
        if target_date is None:
            return None
        expected_parents = set(self._utc_day_dirs_for_trade_date(target_date))
        return lambda sd: sd.parent in expected_parents

    def _archive_sync(self, staging_filter: Optional[Callable[[Path], bool]]) -> None:
        self._storage.finalize(self.table, mode="append", staging_filter=staging_filter)
        refresh_metadata_from_storage(
            self.data_dir,
            self.table,
            "parquet",
            self._storage,
            category="timeseries",
            schema_dict_hint=self._schema_dict,
            tz_name=self.tz_name,
            format_suffix=False,
            provider="living",
            attrs=self._attrs,
        )

    async def _archive_unlocked(self, target_date: Optional[str], *, flush_first: bool) -> bool:
        if flush_first:
            await self._flush_chunk_unlocked()

        if not self.has_staged_data(target_date=target_date):
            return False

        staging_filter = self._build_staging_filter(target_date)
        await asyncio.to_thread(self._archive_sync, staging_filter)
        logger.info(
            f"[Living:Storage:{self.table}] 归档完成 (date={target_date or 'pending-all'})"
        )
        return True

    async def archive(self, target_date: Optional[str] = None, *, flush_first: bool = True) -> bool:
        """
        将指定日期（或全部遗留）的 .staging 分片流式归档为 data.parquet 并更新 metadata.json。
        返回是否实际执行了归档。
        """
        async with self._get_io_lock():
            return await self._archive_unlocked(target_date, flush_first=flush_first)

    async def heal_pending(self) -> bool:
        """启动自愈：将历史遗留或异常退出未归档的 .staging 分片自动合并落盘。"""
        async with self._get_io_lock():
            if not self.has_staged_data(target_date=None):
                return False
            logger.info(f"[Living:Storage:{self.table}] 检测到未归档 .staging 分片，执行启动自动自愈...")
            return await self._archive_unlocked(None, flush_first=False)
