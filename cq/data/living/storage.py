"""
cq/data/living/storage.py

Living 实时数据二级 Parquet 存储模块（复用离线 ParquetStorage / MetadataManager）。
- StreamStorage: 盘中按 (symbol, timestamp) 轻量去重缓冲，按 flush.chunk 写入
  year=YYYY/month=MM/day=DD/.staging，盘后按 flush.archive 及启动自愈时原子归档为 data.parquet；
- ScheduledStorage: events 与 fields 每日拉取后直接以月度 Hive 分区
  (year=YYYY/month=MM/data.parquet) 按 trade_date 幂等覆盖落盘。
"""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

import polars as pl
from loguru import logger

from cq.data.living.scheduled import TableFetchResult
from cq.data.service.metadata_manager import MetadataManager
from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.utils.time_utils import ts_to_iso


def _trade_date_to_ts(trade_date: str, tz_name: str) -> int:
    """将 YYYY-MM-DD 交易日对齐至市场收盘时间 (15:00:00) 的 UTC 毫秒时间戳。"""
    dt = datetime.strptime(trade_date[:10], "%Y-%m-%d").replace(
        hour=15, minute=0, second=0, microsecond=0, tzinfo=ZoneInfo(tz_name)
    )
    return int(dt.timestamp() * 1000)


def _update_parquet_metadata(
    base_dir: Path,
    table_id: str,
    storage: ParquetStorage,
    schema_dict: Dict[str, str],
    *,
    category: str,
    tz_name: str,
) -> None:
    """物理巡检并原子化更新 Living 表的 metadata.json，使 DataReader 可直接读取。"""
    meta_mgr = MetadataManager(str(base_dir))
    old_meta = meta_mgr.load(table_id, "parquet")

    total_bars = storage.get_total_bars(table_id)
    if total_bars == 0 and not old_meta:
        return

    resolved_schema = dict(old_meta.get("schema", {}))
    if schema_dict:
        resolved_schema = dict(schema_dict)
    elif not resolved_schema:
        active_files = storage._get_active_parquet_files(table_id)
        if active_files:
            resolved_schema = {
                k: str(v) for k, v in pl.scan_parquet(str(active_files[0])).collect_schema().items()
            }

    start_ts, end_ts = storage.get_global_time_range(table_id)
    updated_at = ts_to_iso(int(time.time() * 1000), display_tz=tz_name)

    stats: Dict[str, Any] = {
        "updated_at": updated_at,
        "total_bars": total_bars,
    }
    if start_ts != 0 or end_ts != 0:
        stats["start_timestamp"] = start_ts
        stats["end_timestamp"] = end_ts
        stats["start_datetime"] = ts_to_iso(start_ts, display_tz=tz_name) if start_ts else ""
        stats["end_datetime"] = ts_to_iso(end_ts, display_tz=tz_name) if end_ts else ""

    if category == "timeseries":
        stats["symbol_count"] = len(storage.get_all_symbols(table_id))
        stats["time_steps"] = len(storage.get_unique_timestamps(table_id))

    metadata = {
        "table_id": table_id,
        "category": category,
        "format": "parquet",
        "partition": storage.partition,
        "layout": "hive",
        "schema": resolved_schema,
        "statistics": stats,
    }
    meta_mgr.save(table_id, "parquet", metadata)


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
        timezone: str = "Asia/Shanghai",
        compression_level: int = 7,
    ) -> None:
        self.table = table
        self.data_dir = Path(storage_dir)
        self.tz_name = timezone
        self._storage = ParquetStorage(
            data_dir=str(self.data_dir / "parquet"),
            category="timeseries",
            partition="day",
            tz=timezone,
            compression_level=compression_level,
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

    def has_staged_data(self, target_date: Optional[str] = None) -> bool:
        """检查磁盘上是否存在尚未归档的 .staging 分片。"""
        table_dir = self.data_dir / "parquet" / self.table
        if not table_dir.exists():
            return False

        if target_date is not None:
            dt = datetime.strptime(target_date[:10], "%Y-%m-%d")
            stage_dir = (
                table_dir
                / f"year={dt.year}"
                / f"month={dt.month:02d}"
                / f"day={dt.day:02d}"
                / ".staging"
            )
            return stage_dir.is_dir() and any(stage_dir.glob("*.parquet"))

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
        dt = datetime.strptime(target_date[:10], "%Y-%m-%d")
        expected_parent = (
            self.data_dir
            / "parquet"
            / self.table
            / f"year={dt.year}"
            / f"month={dt.month:02d}"
            / f"day={dt.day:02d}"
        )
        return lambda sd: sd.parent == expected_parent

    def _archive_sync(self, staging_filter: Optional[Callable[[Path], bool]]) -> None:
        self._storage.finalize(self.table, mode="append", staging_filter=staging_filter)
        _update_parquet_metadata(
            self.data_dir,
            self.table,
            self._storage,
            self._schema_dict,
            category="timeseries",
            tz_name=self.tz_name,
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


_SCHEMA_TYPE_MAP: Dict[str, pl.DataType] = {
    "Int64": pl.Int64,
    "Float64": pl.Float64,
    "String": pl.String,
    "Boolean": pl.Boolean,
}


class ScheduledStorage:
    """
    定时表（events / fields）月度 Parquet 存储适配器。
    数据按 year=YYYY/month=MM/data.parquet 存储，并以 trade_date 为键幂等覆盖当日截面。
    """

    def __init__(
        self,
        storage_dir: str | Path,
        *,
        timezone: str = "Asia/Shanghai",
        compression_level: int = 7,
    ) -> None:
        self.data_dir = Path(storage_dir)
        self.tz_name = timezone
        self._compression_level = compression_level
        self._storages: Dict[str, ParquetStorage] = {}
        self._storage = self._get_storage(timezone)

    def _get_storage(self, tz_name: str) -> ParquetStorage:
        storage = self._storages.get(tz_name)
        if storage is None:
            storage = ParquetStorage(
                data_dir=str(self.data_dir / "parquet"),
                category="event",
                partition="month",
                tz=tz_name,
                compression_level=self._compression_level,
            )
            self._storages[tz_name] = storage
        return storage

    @staticmethod
    def _build_schema_overrides(result: TableFetchResult) -> Optional[Dict[str, pl.DataType]]:
        if not result.schema:
            return None
        return {
            col: _SCHEMA_TYPE_MAP[dtype_name]
            for col, dtype_name in result.schema.items()
            if dtype_name in _SCHEMA_TYPE_MAP
        } or None

    def _save_sync(self, table: str, result: TableFetchResult, tz_name: str) -> int:
        schema_overrides = self._build_schema_overrides(result)
        df = pl.DataFrame(result.rows, schema_overrides=schema_overrides, infer_schema_length=None)
        trade_date = (result.trade_date or "").strip()
        if not trade_date and "trade_date" in df.columns:
            trade_date = str(df["trade_date"][0])[:10]
        if not trade_date:
            trade_date = datetime.now(ZoneInfo(tz_name)).strftime("%Y-%m-%d")

        if "trade_date" not in df.columns:
            df = df.with_columns(pl.lit(trade_date).alias("trade_date"))

        if "timestamp" not in df.columns:
            ts = _trade_date_to_ts(trade_date, tz_name)
            df = df.with_columns(pl.lit(ts, dtype=pl.Int64).alias("timestamp"))

        if "datetime" not in df.columns:
            df = df.with_columns(
                pl.col("timestamp").map_elements(
                    lambda v: ts_to_iso(int(v), display_tz=tz_name),
                    return_dtype=pl.String,
                ).alias("datetime")
            )

        sort_keys = ["trade_date", "symbol"] if "symbol" in df.columns else ["trade_date"]
        storage = self._get_storage(tz_name)
        storage.write_event(table, df, mode="append", sort_keys=sort_keys)
        storage.finalize(
            table,
            mode="append",
            sort_keys=sort_keys,
            dedup_keys=["trade_date"],
        )
        _update_parquet_metadata(
            self.data_dir,
            table,
            storage,
            {k: str(v) for k, v in df.schema.items()},
            category="event",
            tz_name=tz_name,
        )
        return len(df)

    async def save_result(
        self,
        table: str,
        result: TableFetchResult,
        *,
        tz_name: Optional[str] = None,
    ) -> int:
        """将定时表最新拉取结果增量归档至月度 Parquet，返回写入行数。"""
        if not result.rows:
            return 0
        count = await asyncio.to_thread(self._save_sync, table, result, tz_name or self.tz_name)
        logger.info(f"[Living:Storage:{table}] 已归档 {count} 行至月度 Parquet")
        return count

    async def heal_pending(self, table: str, *, tz_name: Optional[str] = None) -> bool:
        """启动自愈：若指定定时表存在未清理的 .staging 分片，自动收敛落盘。"""
        table_dir = self.data_dir / "parquet" / table
        if not table_dir.exists():
            return False
        staging_files = sorted(
            p for sd in table_dir.glob("**/.staging") if sd.is_dir() for p in sd.glob("*.parquet")
        )
        if not staging_files:
            return False

        target_tz = tz_name or self.tz_name
        storage = self._get_storage(target_tz)

        def _finalize() -> None:
            cols = set(pl.scan_parquet(staging_files[0]).collect_schema().names())
            sort_keys: Optional[List[str]] = None
            if "trade_date" in cols:
                sort_keys = ["trade_date", "symbol"] if "symbol" in cols else ["trade_date"]
            storage.finalize(
                table,
                mode="append",
                sort_keys=sort_keys,
                dedup_keys=["trade_date"],
            )
            _update_parquet_metadata(
                self.data_dir,
                table,
                storage,
                {},
                category="event",
                tz_name=target_tz,
            )

        await asyncio.to_thread(_finalize)
        logger.info(f"[Living:Storage:{table}] 已自愈归档遗留 .staging 分片")
        return True
