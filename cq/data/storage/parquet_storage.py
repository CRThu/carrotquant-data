import gc
import os
import shutil
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Optional
from loguru import logger
import polars as pl
from .base import StorageManager
from ..service.metadata_manager import MetadataManager


class ParquetStorage(StorageManager):
    """
    Parquet 存储实现类，支持年度、月度与日度 Hive 分区存储。
    TS 路径规则：data_dir/parquet/{table_id}/year=YYYY[/month=MM[/day=DD]]/data.parquet
    EV 路径规则：data_dir/parquet/{table_id}/year=YYYY[/month=MM]/data.parquet
    """

    def __init__(
        self,
        data_dir: str = "data/parquet",
        category: str = "timeseries",
        partition: str = None,
        layout: str = "hive",
        tz: Optional[str] = None,
        compression_level: Optional[int] = None,
    ):
        # 分区策略规约：默认年度分区 "year"；支持 "month" 月度分区与 "day" 日度分区
        if partition is None:
            partition = "year"
        elif partition.lower() in ("day", "daily"):
            partition = "day"
        elif partition.lower() in ("month", "monthly"):
            partition = "month"
        elif partition.lower() in ("year", "yearly"):
            partition = "year"

        super().__init__(category=category)
        self.data_dir = Path(data_dir)
        self._partition = partition
        self._layout = layout
        self._tz = tz
        self._compression_level = compression_level
        self._lock = threading.Lock()

    def _dt_expr(self) -> pl.Expr:
        """构造毫秒时间戳转日期时间的表达式；指定 tz 时转换至市场本地时区。"""
        expr = pl.from_epoch(pl.col("timestamp"), time_unit="ms")
        if self._tz:
            return expr.dt.replace_time_zone("UTC").dt.convert_time_zone(self._tz)
        return expr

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

    def _get_series_path(self, table_id: str, year: int, month: int = None, day: int = None) -> Path:
        """获取 TS Parquet 文件的完整路径。支持年度、月度与日度分区。"""
        if day is not None and month is not None:
            return self.data_dir / table_id / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / "data.parquet"
        if month is not None or self._partition == "month":
            if month is not None:
                return self.data_dir / table_id / f"year={year}" / f"month={month:02d}" / "data.parquet"
        return self.data_dir / table_id / f"year={year}" / "data.parquet"

    def _get_event_path(self, table_id: str, year: int, month: int = None) -> Path:
        """获取 EV 数据文件的完整路径。支持年度与月度分区，文件名固定为 data。"""
        if month is not None:
            return self.data_dir / table_id / f"year={year}" / f"month={month:02d}" / "data.parquet"
        return self.data_dir / table_id / f"year={year}" / "data.parquet"

    def _read_with_schema(self, table_id: str, path: Path, schema_override: dict = None) -> pl.DataFrame:
        """辅助方法：使用元数据中的 Schema 强锁类型读取 Parquet"""
        # 1. 物理读取
        df = pl.read_parquet(path)
        
        # 2. 优先使用传入的 override schema (用于同步过程中的增量合并)
        if schema_override:
            # 过滤掉不存在于 df 中的列，防止 cast 报错
            valid_schema = {k: v for k, v in schema_override.items() if k in df.columns}
            return df.cast(valid_schema)

        # 3. 加载元数据
        meta_mgr = MetadataManager(self.data_dir.parent)
        metadata = meta_mgr.load(table_id, "parquet")
        
        schema_dict = metadata.get("schema")
        if schema_dict:
            # 映射表：String -> Polars DataType
            type_map = {
                "Int64": pl.Int64,
                "Float64": pl.Float64,
                "String": pl.String,
                "Boolean": pl.Boolean,
                "Date": pl.Date,
                "Datetime": pl.Datetime
            }
            
            polars_schema = {}
            for col, dtype_str in schema_dict.items():
                if col not in df.columns:
                    continue
                # 处理可能带参数的 Datetime 字符串
                if dtype_str.startswith("Datetime"):
                    polars_schema[col] = pl.Datetime
                else:
                    polars_schema[col] = type_map.get(dtype_str, pl.String)
            
            # 显式执行 cast 强制对齐类型
            return df.cast(polars_schema)
            
        # 强制要求元数据：保持架构统一性
        raise RuntimeError(f"Metadata not found for table '{table_id}' (format: parquet). "
                          f"Parquet reading requires explicit schema from metadata.json to ensure type safety.")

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
        return self.data_dir / table_id / "data.parquet"

    def _is_flat_event(self, table_id: str) -> bool:
        """判断该表是否使用平铺布局（无 timestamp 列的板块数据等）。"""
        return self._get_flat_event_path(table_id).exists()

    def read_event(self, table_id: str, year: int = None, month: int = None) -> pl.DataFrame:
        """读取 EV 数据。优先检查平铺文件，其次按年份/月份读取。"""
        # 平铺模式
        if self._is_flat_event(table_id):
            path = self._get_flat_event_path(table_id)
            if not path.exists():
                return pl.DataFrame()
            return self._read_with_schema(table_id, path)
        # Hive 分区模式
        if year is None:
            raise ValueError("Year must be specified for partitioned event data")
        path = self._get_event_path(table_id, year, month)
        if not path.exists():
            return pl.DataFrame()
        return self._read_with_schema(table_id, path)

    def _get_staging_dir(self, table_id: str, year: int = None, month: int = None, day: int = None) -> Path:
        """获取分片暂存目录 (.staging)"""
        if year is not None and month is not None and day is not None:
            return self.data_dir / table_id / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / ".staging"
        if year is not None and month is not None:
            return self.data_dir / table_id / f"year={year}" / f"month={month:02d}" / ".staging"
        if year is not None:
            return self.data_dir / table_id / f"year={year}" / ".staging"
        return self.data_dir / table_id / ".staging"

    def write_series(self, table_id: str, df: pl.DataFrame, mode: str = "append"):
        """
        写入时间序列 (TS) 数据分片至 .staging 暂存目录。
        按年、月或日切分毫秒级写入独立的轻量分片，0 读盘开销，0 内存膨胀。
        后续需调用 finalize 统一流式收敛落盘。
        """
        if df.is_empty():
            return

        with self._lock:
            dt_col = self._dt_expr()
            if self._partition == "day":
                df = df.with_columns(
                    dt_col.dt.year().alias("_year"),
                    dt_col.dt.month().alias("_month"),
                    dt_col.dt.day().alias("_day"),
                )
                for (year, month, day), group_df in df.partition_by(["_year", "_month", "_day"], as_dict=True).items():
                    patch_df = group_df.drop(["_year", "_month", "_day"])
                    if "symbol" in patch_df.columns and "timestamp" in patch_df.columns:
                        patch_df = patch_df.unique(subset=["symbol", "timestamp"], keep="last").sort(["symbol", "timestamp"])
                    stage_dir = self._get_staging_dir(table_id, year, month, day)
                    stage_dir.mkdir(parents=True, exist_ok=True)
                    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                    patch_df.write_parquet(part_path, compression="zstd")
            elif self._partition == "month":
                df = df.with_columns(
                    dt_col.dt.year().alias("_year"),
                    dt_col.dt.month().alias("_month")
                )
                for (year, month), group_df in df.partition_by(["_year", "_month"], as_dict=True).items():
                    patch_df = group_df.drop(["_year", "_month"])
                    if "symbol" in patch_df.columns and "timestamp" in patch_df.columns:
                        patch_df = patch_df.unique(subset=["symbol", "timestamp"], keep="last").sort(["symbol", "timestamp"])
                    stage_dir = self._get_staging_dir(table_id, year, month)
                    stage_dir.mkdir(parents=True, exist_ok=True)
                    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                    patch_df.write_parquet(part_path, compression="zstd")
            else:
                df = df.with_columns(
                    dt_col.dt.year().alias("_year")
                )
                for (year,), group_df in df.partition_by(["_year"], as_dict=True).items():
                    patch_df = group_df.drop("_year")
                    if "symbol" in patch_df.columns and "timestamp" in patch_df.columns:
                        patch_df = patch_df.unique(subset=["symbol", "timestamp"], keep="last").sort(["symbol", "timestamp"])
                    stage_dir = self._get_staging_dir(table_id, year)
                    stage_dir.mkdir(parents=True, exist_ok=True)
                    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                    patch_df.write_parquet(part_path, compression="zstd")

    def write_event(self, table_id: str, df: pl.DataFrame, mode: str = "append", sort_keys: list[str] = None):
        """
        写入事件数据 (EV) 分片至 .staging 暂存目录。
        支持平铺模式与 Hive 分区模式独立分片写入。
        后续需调用 finalize 统一流式收敛落盘。
        """
        if df.is_empty():
            return

        with self._lock:
            if "timestamp" not in df.columns:
                # 平铺模式
                stage_dir = self._get_staging_dir(table_id)
                stage_dir.mkdir(parents=True, exist_ok=True)
                part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                df.write_parquet(part_path, compression="zstd")
                return

            # Hive 分区模式
            dt_col = self._dt_expr()
            if self._partition == "month":
                df = df.with_columns(
                    dt_col.dt.year().alias("_year"),
                    dt_col.dt.month().alias("_month"),
                )
                for (year, month), group_df in df.partition_by(["_year", "_month"], as_dict=True).items():
                    patch_df = group_df.drop(["_year", "_month"])
                    stage_dir = self._get_staging_dir(table_id, year, month)
                    stage_dir.mkdir(parents=True, exist_ok=True)
                    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                    patch_df.write_parquet(part_path, compression="zstd")
            else:
                df = df.with_columns(
                    dt_col.dt.year().alias("_year")
                )
                for (year,), group_df in df.partition_by(["_year"], as_dict=True).items():
                    patch_df = group_df.drop("_year")
                    stage_dir = self._get_staging_dir(table_id, year)
                    stage_dir.mkdir(parents=True, exist_ok=True)
                    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
                    patch_df.write_parquet(part_path, compression="zstd")

    @staticmethod
    def _resolve_non_null_schema(
        primary: pl.Schema,
        others: list[pl.LazyFrame],
    ) -> dict[str, pl.DataType]:
        """解析统一列类型：当某分片将全空列推断为 pl.Null 时，优先采用其他分片或旧文件中的非 Null 类型。"""
        resolved: dict[str, pl.DataType] = dict(primary.items())
        for lf in others:
            for col, dtype in lf.collect_schema().items():
                if col in resolved and resolved[col] == pl.Null and dtype != pl.Null:
                    resolved[col] = dtype
        return resolved

    @staticmethod
    def _cleanup_partition_orphans(target_dir: Path) -> None:
        """清理异常退出残留在分区目录下的临时文件与合并分桶目录。"""
        for leftover in target_dir.glob(".tmp_*.tmp"):
            leftover.unlink(missing_ok=True)
        for merge_dir in target_dir.glob(".merge_chunks_*"):
            if merge_dir.is_dir():
                shutil.rmtree(merge_dir, ignore_errors=True)

    @staticmethod
    def _concat_ev_stages(
        lazy_stages: list[pl.LazyFrame],
        resolved_schema: dict[str, pl.DataType],
        dedup_keys: Optional[list[str]],
    ) -> pl.LazyFrame:
        """合并 EV .staging 分片；存在多片且指定 dedup_keys 时保留最新分片的完整键组。"""
        valid_keys = [k for k in (dedup_keys or []) if k in resolved_schema]
        if len(lazy_stages) > 1 and valid_keys:
            indexed = [
                ls.cast(resolved_schema).with_columns(pl.lit(idx).alias("__batch_idx"))
                for idx, ls in enumerate(lazy_stages)
            ]
            combined = pl.concat(indexed)
            latest_batch = combined.group_by(valid_keys).agg(pl.col("__batch_idx").max().alias("__max_idx"))
            return (
                combined.join(latest_batch, on=valid_keys, how="inner")
                .filter(pl.col("__batch_idx") == pl.col("__max_idx"))
                .drop(["__batch_idx", "__max_idx"])
                .unique(subset=None, keep="last")
            )
        return pl.concat([ls.cast(resolved_schema) for ls in lazy_stages]).unique(subset=None, keep="last")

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
        彻底消除批处理中每批重复重写大文件的 O(N^2) 写放大，且通过 Anti-Join 规避巨型哈希表 OOM。
        同时严格遵循 keep="last" 契约，确保新数据精准覆盖旧数据。
        """
        with self._lock:
            # 1. 检查平铺模式的暂存目录
            flat_staging = self._get_staging_dir(table_id)
            if flat_staging.exists():
                staging_files = sorted(list(flat_staging.glob("*.parquet")))
                if staging_files:
                    if progress_callback:
                        progress_callback("平铺数据", 1, 1)

                    target_path = self._get_flat_event_path(table_id)
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    tmp_path = target_path.with_name(f".tmp_{target_path.stem}_{uuid.uuid4().hex[:8]}.tmp")

                    lazy_stages = [pl.scan_parquet(f) for f in staging_files]
                    base_schema = lazy_stages[0].collect_schema()
                    old_frames = [pl.scan_parquet(target_path)] if (mode == "append" and target_path.exists()) else []
                    resolved_schema = self._resolve_non_null_schema(base_schema, lazy_stages[1:] + old_frames)
                    new_lazy = self._concat_ev_stages(lazy_stages, resolved_schema, dedup_keys)

                    if old_frames:
                        lazy_old = old_frames[0]
                        old_cols = set(lazy_old.collect_schema().names())
                        valid_schema = {k: v for k, v in resolved_schema.items() if k in old_cols}
                        lazy_old = lazy_old.cast(valid_schema)
                        col_order = [c for c in resolved_schema if c in valid_schema]
                        anti_keys = dedup_keys if dedup_keys else (sort_keys if sort_keys else list(col_order))
                        anti_keys = [k for k in anti_keys if k in col_order]
                        if anti_keys:
                            new_key_set = new_lazy.select(anti_keys).unique()
                            clean_old = lazy_old.join(new_key_set, on=anti_keys, how="anti").select(col_order)
                            q = pl.concat([clean_old, new_lazy.select(col_order)])
                        else:
                            q = pl.concat([lazy_old.select(col_order), new_lazy.select(col_order)]).unique(subset=None, keep="last")
                    else:
                        q = new_lazy

                    if sort_keys:
                        q = q.sort(sort_keys)
                    self._sink_parquet(q, tmp_path)
                    os.replace(tmp_path, target_path)
                    del q, new_lazy, lazy_stages, old_frames
                    gc.collect()
                shutil.rmtree(flat_staging, ignore_errors=True)

            # 2. 检查各 Hive 分区目录下的暂存目录 (递归兼容 year=YYYY/.staging、year=YYYY/month=MM/.staging 与 day=DD/.staging)
            table_dir = self.data_dir / table_id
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
                self._cleanup_partition_orphans(target_dir)
                stage_name = str(target_dir.relative_to(table_dir)).replace("\\", "/")
                staging_files = sorted(list(stage_dir.glob("*.parquet")))

                if not is_ts and progress_callback:
                    progress_callback(stage_name, idx, total_stages)

                logger.info(f"[*] [收敛落盘] 正在合并 {table_id} {stage_name} (分片数: {len(staging_files)}, 进度: {idx}/{total_stages})...")
                t_start = time.time()

                lazy_stages = [pl.scan_parquet(f) for f in staging_files]
                target_path = target_dir / "data.parquet"
                target_path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = target_path.with_name(f".tmp_{target_path.stem}_{uuid.uuid4().hex[:8]}.tmp")

                base_schema = lazy_stages[0].collect_schema()

                if is_ts:
                    col_order = list(base_schema.names())
                    has_old = mode == "append" and target_path.exists()

                    # 1. 单一内核：提取所有涉及的证券代码 (新分片 + 旧大表) 并严格升序排序
                    staging_scans = [pl.scan_parquet(f).select("symbol") for f in staging_files]
                    if has_old:
                        staging_scans.append(pl.scan_parquet(target_path).select("symbol"))
                    all_symbols = (
                        pl.concat(staging_scans)
                        .unique()
                        .collect()["symbol"]
                        .sort()
                        .to_list()
                    )
                    del staging_scans
                    gc.collect()

                    # 2. 分桶保序流式归并 (每桶处理 100 个代码，内存恒定 ~250MB，新盖旧 keep="last"，绝对保序)
                    chunk_size = 100
                    total_chunks = (len(all_symbols) + chunk_size - 1) // chunk_size
                    chunk_dir = target_dir / f".merge_chunks_{uuid.uuid4().hex[:8]}"
                    chunk_dir.mkdir(parents=True, exist_ok=True)
                    chunk_files = []

                    logger.info(f"[*] [收敛落盘] {table_id} {stage_name} 涉及标的共 {len(all_symbols)} 个，拆解为 {total_chunks} 个分桶流式归并 (每桶 {chunk_size} 标的)...")

                    try:
                        if has_old:
                            lazy_old_sample = pl.scan_parquet(target_path)
                            valid_schema = {k: v for k, v in base_schema.items() if k in lazy_old_sample.collect_schema().names()}
                            col_order_old = [c for c in base_schema.names() if c in valid_schema]
                            del lazy_old_sample

                        for c_idx in range(0, len(all_symbols), chunk_size):
                            chunk_num = c_idx // chunk_size + 1
                            chunk_syms = all_symbols[c_idx:c_idx + chunk_size]
                            stage_msg = f"{stage_name} [{chunk_syms[0]} ~ {chunk_syms[-1]}]"
                            if progress_callback:
                                progress_callback(stage_msg, chunk_num, total_chunks)
                            logger.info(f"[*] [收敛落盘] {table_id} 正在处理 {stage_msg} ({chunk_num}/{total_chunks})...")

                            # 独立按桶构建计算图，避免全局共享 LazyFrame 导致底层 Rust 内存池无限累积
                            new_chunks = [
                                pl.scan_parquet(f).cast(base_schema).select(col_order).filter(pl.col("symbol").is_in(chunk_syms))
                                for f in staging_files
                            ]
                            new_chunk = pl.concat(new_chunks)

                            if has_old:
                                old_chunk = (
                                    pl.scan_parquet(target_path)
                                    .cast(valid_schema)
                                    .select(col_order_old)
                                    .filter(pl.col("symbol").is_in(chunk_syms))
                                )
                                clean_old_chunk = old_chunk.join(
                                    new_chunk.select(["symbol", "timestamp"]),
                                    on=["symbol", "timestamp"],
                                    how="anti",
                                )
                                sources = [clean_old_chunk, new_chunk]
                            else:
                                sources = [new_chunk]

                            merged_chunk = (
                                pl.concat(sources)
                                .unique(subset=["symbol", "timestamp"], keep="last")
                                .sort(["symbol", "timestamp"])
                            )
                            part_file = chunk_dir / f"chunk_{c_idx:06d}.parquet"
                            merged_chunk.sink_parquet(part_file)
                            if part_file.exists() and part_file.stat().st_size > 0:
                                chunk_files.append(part_file)
                                file_mb = part_file.stat().st_size / 1024 / 1024
                                logger.info(f"[+] [收敛落盘] {table_id} {stage_msg} 暂存完成 ({file_mb:.2f} MB)")

                            # 关键：彻底解除每桶所有引用并即刻进行底层内存修剪与物理页归还
                            del new_chunks, new_chunk, sources, merged_chunk
                            if has_old:
                                del old_chunk, clean_old_chunk
                            gc.collect()

                        # 各分桶代码单调递增且内部严格有序，流式直写收敛落盘
                        logger.info(f"[*] [收敛落盘] {table_id} {stage_name} 所有分桶 ({total_chunks}/{total_chunks}) 处理完毕，正在流式合成最终大表...")
                        if chunk_files:
                            self._sink_parquet(pl.concat([pl.scan_parquet(cf) for cf in chunk_files]), tmp_path)
                        else:
                            pl.DataFrame(schema=base_schema).write_parquet(tmp_path)
                        gc.collect()
                    finally:
                        shutil.rmtree(chunk_dir, ignore_errors=True)
                        gc.collect()
                else:
                    # EV 模式：解析非 Null 统一 Schema，按 dedup_keys 对多分片与旧文件执行幂等覆盖
                    has_old = mode == "append" and target_path.exists()
                    old_frames = [pl.scan_parquet(target_path)] if has_old else []
                    resolved_schema = self._resolve_non_null_schema(base_schema, lazy_stages[1:] + old_frames)
                    new_lazy = self._concat_ev_stages(lazy_stages, resolved_schema, dedup_keys)
                    if has_old:
                        lazy_old = old_frames[0]
                        old_cols = set(lazy_old.collect_schema().names())
                        valid_schema = {k: v for k, v in resolved_schema.items() if k in old_cols}
                        lazy_old = lazy_old.cast(valid_schema)
                        col_order = [c for c in resolved_schema if c in valid_schema]
                        valid_dedup_keys = [k for k in dedup_keys if k in col_order] if dedup_keys else []
                        if valid_dedup_keys:
                            new_key_set = new_lazy.select(valid_dedup_keys).unique()
                            clean_old = lazy_old.select(col_order).join(new_key_set, on=valid_dedup_keys, how="anti")
                            q = pl.concat([clean_old, new_lazy.select(col_order)]).unique(subset=None, keep="last")
                        else:
                            q = pl.concat([lazy_old.select(col_order), new_lazy.select(col_order)]).unique(subset=None, keep="last")
                    else:
                        q = new_lazy

                    if sort_keys:
                        q = q.sort(sort_keys)
                    elif "timestamp" in q.collect_schema().names():
                        q = q.sort(["timestamp"])

                    self._sink_parquet(q, tmp_path)
                    del q, new_lazy, old_frames

                os.replace(tmp_path, target_path)
                shutil.rmtree(stage_dir, ignore_errors=True)

                # 显式清理引用并强制垃圾回收
                del lazy_stages
                gc.collect()

                logger.info(f"[+] [收敛落盘] 完成 {table_id} {stage_name} 合并落盘, 耗时: {time.time() - t_start:.2f}s")

    def cleanup(self, table_id: str):
        """
        清理该表下所有未提交的临时分片目录，实现任务异常中断时的无损自愈。
        """
        with self._lock:
            flat_staging = self._get_staging_dir(table_id)
            if flat_staging.exists():
                shutil.rmtree(flat_staging, ignore_errors=True)

            table_dir = self.data_dir / table_id
            if table_dir.exists():
                for s in table_dir.glob("**/.staging"):
                    shutil.rmtree(s, ignore_errors=True)
                for m in table_dir.glob("**/.merge_chunks_*"):
                    shutil.rmtree(m, ignore_errors=True)

    def _get_active_parquet_files(self, table_id: str) -> list[Path]:
        """获取所有正式落盘的 data.parquet 文件路径 (仅过滤表根目录下的 .staging/.merge_chunks 等临时子目录)"""
        table_dir = self.data_dir / table_id
        if not table_dir.exists():
            return []
        return sorted([
            p for p in table_dir.glob("**/data.parquet")
            if not any(part.startswith((".", "_")) for part in p.relative_to(table_dir).parts)
        ])

    def get_all_symbols(self, table_id: str) -> list[str]:
        """扫描所有 parquet 文件，提取唯一证券代码"""
        if self.category == "event":
            return []
            
        parquet_files = self._get_active_parquet_files(table_id)
        if not parquet_files:
            return []
        
        symbols = set()
        for pf in parquet_files:
            try:
                # 流式去重提取 symbol，避免千万级行全量载入内存
                df = pl.scan_parquet(str(pf)).select("symbol").unique().collect()
                symbols.update(df["symbol"].to_list())
            except Exception:
                pass
        
        return sorted(list(symbols))

    def get_total_bars(self, table_id: str) -> int:
        """极速统计总行数 (基于 Parquet Metadata)"""
        # 平铺模式
        if self._is_flat_event(table_id):
            path = self._get_flat_event_path(table_id)
            if not path.exists():
                return 0
            return pl.scan_parquet(str(path)).select(pl.len()).collect().item()

        parquet_files = [str(p) for p in self._get_active_parquet_files(table_id)]
        if not parquet_files:
            return 0
        
        return pl.scan_parquet(parquet_files).select(pl.len()).collect().item()

    def get_global_time_range(self, table_id: str) -> tuple[int, int]:
        """计算数据集全局最小/最大时间戳"""
        # 平铺模式（无 timestamp）返回 (0, 0)
        if self._is_flat_event(table_id):
            return (0, 0)

        parquet_files = [str(p) for p in self._get_active_parquet_files(table_id)]
        if not parquet_files:
            return (0, 0)
            
        res = pl.scan_parquet(parquet_files).select([
            pl.col("timestamp").min().alias("min_ts"),
            pl.col("timestamp").max().alias("max_ts")
        ]).collect()
        
        min_ts = res["min_ts"][0] if not res.is_empty() and res["min_ts"][0] is not None else 0
        max_ts = res["max_ts"][0] if not res.is_empty() and res["max_ts"][0] is not None else 0
        return (min_ts, max_ts)

    def get_unique_timestamps(self, table_id: str) -> list[int]:
        """获取全局去重后的时间点 (Map-Reduce 分治法，单文件去重并在 Python Set 汇聚，内存恒定 < 10MB)"""
        # 平铺模式（无 timestamp）返回空列表
        if self._is_flat_event(table_id):
            return []

        parquet_files = self._get_active_parquet_files(table_id)
        if not parquet_files:
            return []
            
        unique_ts_set = set()
        for pf in parquet_files:
            try:
                df = pl.scan_parquet(str(pf)).select("timestamp").unique().collect()
                if not df.is_empty():
                    unique_ts_set.update(df["timestamp"].to_list())
            except Exception:
                continue

        return sorted(list(unique_ts_set))
