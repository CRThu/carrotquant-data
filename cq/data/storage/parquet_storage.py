import gc
import os
import shutil
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from ._parquet_compactor import (
    cleanup_partition_orphans,
    compact_ev_frames,
    compact_ts_partition,
    get_staging_dir,
    write_partitioned_staging,
)
from .base import StorageManager
from .metadata import (
    load_metadata,
    parse_polars_schema,
    resolve_data_files,
    resolve_parquet_scan_source,
    resolve_table_dir,
)


class ParquetStorage(StorageManager):
    """
    Parquet 存储实现类，支持年度、月度与日度 Hive 分区存储。
    TS 路径规则：data_dir/parquet/{table_id}/year=YYYY[/month=MM[/day=DD]]/data.parquet
    EV 路径规则：data_dir/parquet/{table_id}/[year=YYYY[/month=MM]/]data.parquet
    """

    def __init__(
        self,
        data_dir: str = "data/offline",
        category: str = "timeseries",
        partition: str = None,
        layout: str = "hive",
        tz: Optional[str] = None,
        compression_level: Optional[int] = None,
        format_suffix: Optional[bool] = False,
    ):
        # 分区策略规约：默认年度分区 "year"；支持 "month" 月度、"day" 日度与 "none"/"flat" 平铺分区
        if partition is None:
            partition = "year"
        elif partition.lower() in ("day", "daily"):
            partition = "day"
        elif partition.lower() in ("month", "monthly"):
            partition = "month"
        elif partition.lower() in ("year", "yearly"):
            partition = "year"
        elif partition.lower() in ("none", "flat"):
            partition = "none"
            layout = "flat"

        super().__init__(category=category)
        self.data_dir = Path(data_dir)
        self._partition = partition
        self._layout = layout
        self._tz = tz
        self._compression_level = compression_level
        self.format_suffix = format_suffix
        self._lock = threading.Lock()

    def _table_key(self, table_id: str) -> str:
        return self._get_table_dir(table_id).name

    def _get_table_dir(self, table_id: str) -> Path:
        return resolve_table_dir(self.data_dir, table_id, "parquet", format_suffix=self.format_suffix)

    def _load_table_metadata(self, table_id: str) -> dict:
        meta = load_metadata(self.data_dir, table_id, "parquet", format_suffix=self.format_suffix)
        if not meta and self.format_suffix is False:
            meta = load_metadata(self.data_dir.parent, table_id, "parquet", format_suffix=False)
        return meta

    def _sink_parquet(self, q: pl.LazyFrame, path: Path) -> None:
        """流式写入 Parquet；仅在显式配置 compression_level 时覆盖压缩等级。"""
        if self._compression_level is not None:
            q.sink_parquet(path, compression="zstd", compression_level=self._compression_level)
        else:
            q.sink_parquet(path)

    @property
    def partition(self) -> str:
        return self._partition

    @property
    def layout(self) -> str:
        return self._layout

    def resolve_scan_source(self, table_id: str, metadata: Optional[dict] = None) -> Optional[str]:
        """解析供 Polars Lazy scan_parquet 使用的文件或通配路径。"""
        table_dir = self._get_table_dir(table_id)
        if metadata is None:
            metadata = self._load_table_metadata(table_id)
        return resolve_parquet_scan_source(table_dir, metadata=metadata)

    def _get_series_path(self, table_id: str, year: int, month: int = None, day: int = None) -> Path:
        """获取 TS Parquet 文件的完整路径。支持年度、月度与日度分区。"""
        table_dir = self._get_table_dir(table_id)
        if day is not None and month is not None:
            return table_dir / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / "data.parquet"
        if month is not None:
            return table_dir / f"year={year}" / f"month={month:02d}" / "data.parquet"
        return table_dir / f"year={year}" / "data.parquet"

    def _get_event_path(self, table_id: str, year: int, month: int = None) -> Path:
        """获取 EV 数据文件的完整路径。支持年度与月度分区，文件名固定为 data。"""
        table_dir = self._get_table_dir(table_id)
        if month is not None:
            return table_dir / f"year={year}" / f"month={month:02d}" / "data.parquet"
        return table_dir / f"year={year}" / "data.parquet"

    def _read_with_schema(self, table_id: str, path: Path, schema_override: dict = None) -> pl.DataFrame:
        """辅助方法：使用元数据中的 Schema 强锁类型读取 Parquet"""
        df = pl.read_parquet(path)
        if schema_override:
            valid_schema = {k: v for k, v in schema_override.items() if k in df.columns}
            return df.cast(valid_schema)

        metadata = self._load_table_metadata(table_id)
        schema_dict = metadata.get("schema")
        if schema_dict:
            return df.cast(parse_polars_schema(schema_dict, columns=df.columns))

        raise RuntimeError(
            f"Metadata not found for table '{table_id}' (format: parquet). "
            f"Parquet reading requires explicit schema from metadata.json to ensure type safety."
        )

    def read_series(self, table_id: str, symbol: str = None, year: int = None, month: int = None, day: int = None) -> pl.DataFrame:
        """读取 TS 数据。按 symbol 过滤。"""
        if year is None:
            raise ValueError("Year must be specified for reading series data")

        path = self._get_series_path(table_id, year, month, day)
        if not path.exists():
            return pl.DataFrame()

        df = self._read_with_schema(table_id, path)
        if df.is_empty():
            return df
        if symbol:
            df = df.filter(pl.col("symbol") == symbol)
        return df.sort("timestamp")

    def _get_flat_event_path(self, table_id: str) -> Path:
        """获取平铺 EV 数据文件路径（无 Hive 分区）。"""
        return self._get_table_dir(table_id) / "data.parquet"

    def _is_flat_event(self, table_id: str) -> bool:
        """判断该表是否使用平铺布局（无 timestamp 列的 fields/板块数据等）。"""
        return self.category == "fields" or bool(
            resolve_data_files(self._get_table_dir(table_id), "parquet", flat_only=True)
        )

    def read_event(self, table_id: str, year: int = None, month: int = None) -> pl.DataFrame:
        """读取 EV/Fields 数据。优先检查平铺文件，其次按年份/月份读取。"""
        if self._is_flat_event(table_id):
            files = resolve_data_files(self._get_table_dir(table_id), "parquet", flat_only=True)
            if not files:
                return pl.DataFrame()
            dfs = [self._read_with_schema(table_id, p) for p in files]
            return dfs[0] if len(dfs) == 1 else pl.concat(dfs, how="diagonal_relaxed")

        if year is None:
            raise ValueError("Year must be specified for partitioned event data")
        path = self._get_event_path(table_id, year, month)
        return self._read_with_schema(table_id, path) if path.exists() else pl.DataFrame()

    def _get_staging_dir(self, table_id: str, year: int = None, month: int = None, day: int = None) -> Path:
        """获取分片暂存目录 (.staging)"""
        return get_staging_dir(self.data_dir, self._table_key(table_id), year, month, day)

    def write_series(self, table_id: str, df: pl.DataFrame, mode: str = "append"):
        """
        写入时间序列 (TS) 数据分片至 .staging 暂存目录。
        按年、月或日切分毫秒级写入独立的轻量分片，0 读盘开销，0 内存膨胀。
        """
        if df.is_empty():
            return
        with self._lock:
            write_partitioned_staging(
                self.data_dir,
                self._table_key(table_id),
                df,
                partition=self._partition,
                tz=self._tz,
                dedup_ts_cols=True,
            )

    def write_event(self, table_id: str, df: pl.DataFrame, mode: str = "append", sort_keys: list[str] = None):
        """
        写入事件数据 (EV) 分片至 .staging 暂存目录。
        支持平铺模式与 Hive 分区模式独立分片写入。
        """
        if df.is_empty():
            return
        with self._lock:
            write_partitioned_staging(
                self.data_dir,
                self._table_key(table_id),
                df,
                partition=self._partition,
                tz=self._tz,
                dedup_ts_cols=False,
            )

    def finalize(
        self,
        table_id: str,
        mode: str = "append",
        sort_keys: list[str] = None,
        progress_callback: Any = None,
        dedup_keys: Optional[list[str]] = None,
        staging_filter: Optional[Callable[[Path], bool]] = None,
    ):
        """
        收敛所有暂存分片 (.staging) 并基于流式管道 (sink_parquet) 与分治 Anti-Join 执行一次性落盘。
        严格遵循 keep="last" 契约，确保新数据精准覆盖旧数据。
        """
        with self._lock:
            # 1. 平铺模式暂存目录
            flat_staging = self._get_staging_dir(table_id)
            if flat_staging.exists():
                staging_files = sorted(flat_staging.glob("*.parquet"))
                if staging_files:
                    if progress_callback:
                        progress_callback("平铺数据", 1, 1)
                    target_path = self._get_flat_event_path(table_id)
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    tmp_path = target_path.with_name(f".tmp_{target_path.stem}_{uuid.uuid4().hex[:8]}.tmp")
                    compact_ev_frames(
                        staging_files,
                        target_path,
                        tmp_path,
                        mode=mode,
                        sort_keys=sort_keys,
                        dedup_keys=dedup_keys,
                        anti_fallback_all=True,
                        sink_fn=self._sink_parquet,
                    )
                    os.replace(tmp_path, target_path)
                    gc.collect()
                shutil.rmtree(flat_staging, ignore_errors=True)

            # 2. 各级 Hive 分区暂存目录 (year=YYYY / year=YYYY/month=MM / year=YYYY/month=MM/day=DD)
            table_dir = self._get_table_dir(table_id)
            if not table_dir.exists():
                return

            candidate_dirs = [
                sd for sd in sorted(table_dir.glob("**/.staging"))
                if sd.is_dir()
                and sd != flat_staging
                and (staging_filter is None or staging_filter(sd))
            ]
            staging_dirs = []
            for sd in candidate_dirs:
                if list(sd.glob("*.parquet")):
                    staging_dirs.append(sd)
                else:
                    shutil.rmtree(sd, ignore_errors=True)

            total_stages = len(staging_dirs)
            is_ts = self.category == "timeseries"

            for idx, stage_dir in enumerate(staging_dirs, start=1):
                target_dir = stage_dir.parent
                cleanup_partition_orphans(target_dir)
                stage_name = str(target_dir.relative_to(table_dir)).replace("\\", "/")
                staging_files = sorted(stage_dir.glob("*.parquet"))

                if not is_ts and progress_callback:
                    progress_callback(stage_name, idx, total_stages)

                logger.info(f"[*] [收敛落盘] 正在合并 {table_id} {stage_name} (分片数: {len(staging_files)}, 进度: {idx}/{total_stages})...")
                t_start = time.time()

                target_path = target_dir / "data.parquet"
                target_path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = target_path.with_name(f".tmp_{target_path.stem}_{uuid.uuid4().hex[:8]}.tmp")

                if is_ts:
                    compact_ts_partition(
                        table_id,
                        stage_name,
                        staging_files,
                        target_dir,
                        target_path,
                        tmp_path,
                        mode=mode,
                        sink_fn=self._sink_parquet,
                        progress_callback=progress_callback,
                    )
                else:
                    compact_ev_frames(
                        staging_files,
                        target_path,
                        tmp_path,
                        mode=mode,
                        sort_keys=sort_keys,
                        dedup_keys=dedup_keys,
                        anti_fallback_all=False,
                        sink_fn=self._sink_parquet,
                    )

                os.replace(tmp_path, target_path)
                shutil.rmtree(stage_dir, ignore_errors=True)
                gc.collect()
                logger.info(f"[+] [收敛落盘] 完成 {table_id} {stage_name} 合并落盘, 耗时: {time.time() - t_start:.2f}s")

    def cleanup(self, table_id: str):
        """清理该表下所有未提交的临时分片目录，实现任务异常中断时的无损自愈。"""
        with self._lock:
            flat_staging = self._get_staging_dir(table_id)
            if flat_staging.exists():
                shutil.rmtree(flat_staging, ignore_errors=True)

            table_dir = self._get_table_dir(table_id)
            if table_dir.exists():
                for s in table_dir.glob("**/.staging"):
                    shutil.rmtree(s, ignore_errors=True)
                for m in table_dir.glob("**/.merge_chunks_*"):
                    shutil.rmtree(m, ignore_errors=True)

    def _get_active_parquet_files(self, table_id: str) -> list[Path]:
        """获取所有正式落盘的 Parquet 文件路径（按扩展名扫描并排除 .staging/.tmp 等临时文件）。"""
        flat_only = self.layout == "flat"
        return resolve_data_files(self._get_table_dir(table_id), "parquet", flat_only=flat_only)

    def get_all_symbols(self, table_id: str) -> list[str]:
        """扫描所有 parquet 文件，提取唯一证券代码"""
        if self.category in ("events", "fields"):
            return []

        parquet_files = self._get_active_parquet_files(table_id)
        if not parquet_files:
            return []

        symbols = set()
        for pf in parquet_files:
            try:
                df = pl.scan_parquet(str(pf)).select("symbol").unique().collect()
                symbols.update(df["symbol"].to_list())
            except Exception:
                pass
        return sorted(symbols)

    def get_total_rows(self, table_id: str) -> int:
        """极速统计总行数 (基于 Parquet Metadata)"""
        parquet_files = [str(p) for p in self._get_active_parquet_files(table_id)]
        if not parquet_files:
            return 0
        return pl.scan_parquet(parquet_files).select(pl.len()).collect().item()

    def get_global_time_range(self, table_id: str) -> tuple[int, int]:
        """计算数据集全局最小/最大时间戳"""
        if self.category == "fields":
            return (0, 0)

        parquet_files = [str(p) for p in self._get_active_parquet_files(table_id)]
        if not parquet_files:
            return (0, 0)

        lf = pl.scan_parquet(parquet_files)
        if "timestamp" not in lf.collect_schema().names():
            return (0, 0)

        res = lf.select([
            pl.col("timestamp").min().alias("min_ts"),
            pl.col("timestamp").max().alias("max_ts"),
        ]).collect()

        min_ts = res["min_ts"][0] if not res.is_empty() and res["min_ts"][0] is not None else 0
        max_ts = res["max_ts"][0] if not res.is_empty() and res["max_ts"][0] is not None else 0
        return (min_ts, max_ts)

    def get_unique_timestamps(self, table_id: str) -> list[int]:
        """获取全局去重后的时间点"""
        if self.category == "fields":
            return []

        parquet_files = self._get_active_parquet_files(table_id)
        if not parquet_files:
            return []

        unique_ts_set = set()
        for pf in parquet_files:
            try:
                lf = pl.scan_parquet(str(pf))
                if "timestamp" not in lf.collect_schema().names():
                    continue
                df = lf.select("timestamp").unique().collect()
                if not df.is_empty():
                    unique_ts_set.update(df["timestamp"].to_list())
            except Exception:
                continue
        return sorted(unique_ts_set)
