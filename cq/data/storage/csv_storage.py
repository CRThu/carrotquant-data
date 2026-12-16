import threading
import uuid
from pathlib import Path
from typing import Optional
import polars as pl
import os
from .base import StorageManager
from .data_merger import DataMerger
from .metadata import load_metadata, parse_polars_schema, resolve_data_files, resolve_table_dir

class CSVStorage(StorageManager):
    """
    CSV 存储实现类，支持 Hive 分区样式的存储格式。
    TS 路径规则：data_dir/csv/{table_id}/year={yyyy}/{symbol}.csv
    EV 路径规则：data_dir/csv/{table_id}/year={yyyy}/data.csv
    """

    def __init__(
        self,
        data_dir: str = "data/offline",
        category: str = "timeseries",
        partition: str = None,
        layout: str = "hive",
        format_suffix: Optional[bool] = False,
    ):
        # 若为 events/fields 表，partition 默认为 "none"；timeseries 默认为 "symbol"
        if partition is None:
            partition = "none" if category in ("events", "fields") else "symbol"
            
        super().__init__(category=category)
        self.data_dir = Path(data_dir)
        self._partition = partition
        self._layout = layout
        self.format_suffix = format_suffix
        self._lock = threading.Lock()

    def _get_table_dir(self, table_id: str) -> Path:
        return resolve_table_dir(self.data_dir, table_id, "csv", format_suffix=self.format_suffix)

    def _load_table_metadata(self, table_id: str) -> dict:
        meta = load_metadata(self.data_dir, table_id, "csv", format_suffix=self.format_suffix)
        if not meta and self.format_suffix is False:
            meta = load_metadata(self.data_dir.parent, table_id, "csv", format_suffix=False)
        return meta

    @property
    def partition(self) -> str:
        return self._partition

    @property
    def layout(self) -> str:
        # 动态检测：检查是否有平铺文件
        # 注意：这只检查第一个 table_id，实际使用时 layout 是按 table_id 粒度的
        # 但由于 layout 用于 metadata 写入，这里返回默认值
        # 真正的 layout 判断在 _update_metadata 中根据文件结构决定
        return self._layout

    def _get_series_path(self, table_id: str, symbol: str, year: int) -> Path:
        """获取 TS 数据文件的完整路径。"""
        return self._get_table_dir(table_id) / f"year={year}" / f"{symbol}.csv"

    def _get_event_path(self, table_id: str, year: int) -> Path:
        """获取 EV 数据文件的完整路径。文件名固定为 data。"""
        return self._get_table_dir(table_id) / f"year={year}" / "data.csv"

    def _read_with_schema(self, table_id: str, path: Path, schema_override: dict = None) -> pl.DataFrame:
        """辅助方法：使用元数据中的 Schema 强锁类型读取 CSV"""
        # 1. 优先使用传入的 override schema (用于同步过程中的增量合并)
        if schema_override:
            return pl.read_csv(path, schema=schema_override)

        # 2. 加载元数据
        metadata = self._load_table_metadata(table_id)

        schema_dict = metadata.get("schema")
        if schema_dict:
            return pl.read_csv(path, schema=parse_polars_schema(schema_dict))
            
        # 强制要求元数据：禁止自动推断以消除类型风险
        raise RuntimeError(f"Metadata not found for table '{table_id}' (format: csv). "
                          f"CSV reading requires explicit schema from metadata.json to ensure type safety.")

    def read_series(self, table_id: str, symbol: str, year: int) -> pl.DataFrame:
        """读取 TS 数据"""
        path = self._get_series_path(table_id, symbol, year)
        if not path.exists():
            return pl.DataFrame()
        return self._read_with_schema(table_id, path)

    def _get_flat_event_path(self, table_id: str) -> Path:
        """获取平铺 EV 数据文件路径（无 Hive 分区）。"""
        return self._get_table_dir(table_id) / "data.csv"

    def _is_flat_event(self, table_id: str) -> bool:
        """判断该表是否使用平铺布局（无 timestamp 列的 fields/板块数据等）。"""
        return self.category == "fields" or bool(
            resolve_data_files(self._get_table_dir(table_id), "csv", flat_only=True)
        )

    def read_event(self, table_id: str, year: int = None) -> pl.DataFrame:
        """读取 events/fields 数据。优先检查平铺文件，其次按年份读取。"""
        # 平铺模式
        if self._is_flat_event(table_id):
            files = resolve_data_files(self._get_table_dir(table_id), "csv", flat_only=True)
            if not files:
                return pl.DataFrame()
            dfs = [self._read_with_schema(table_id, p) for p in files]
            return dfs[0] if len(dfs) == 1 else pl.concat(dfs, how="diagonal_relaxed")
        # Hive 分区模式
        if year is None:
            return pl.DataFrame()
        path = self._get_event_path(table_id, year)
        if not path.exists():
            return pl.DataFrame()
        return self._read_with_schema(table_id, path)

    def write_series(self, table_id: str, df: pl.DataFrame, mode: str = "append"):
        """
        写入时间序列数据 (TS)。按 symbol 和 year 分区存储。
        """
        if df.is_empty():
            return

        with self._lock:
            # 基于核心的 timestamp (ms) 提取年份用于 Hive 分区
            df = df.with_columns(
                pl.from_epoch(pl.col("timestamp"), time_unit="ms").dt.year().alias("_year")
            )

            # 按 symbol 和 _year 分组并处理每一块
            for (symbol, year), group_df in df.partition_by(["symbol", "_year"], as_dict=True).items():
                path = self._get_series_path(table_id, symbol, year)
                
                # 去除生成的 _year 辅助列，以便写入
                patch_df = group_df.drop("_year")
                
                if mode == "append" and path.exists():
                    # 读取并合并
                    old_df = self._read_with_schema(table_id, path, schema_override=patch_df.schema)
                    # TS 模式：基于 [symbol, timestamp] 去重
                    merged_df = DataMerger.merge(old_df, patch_df, subset=["symbol", "timestamp"])
                else:
                    # 首次写入或 Overwrite
                    merged_df = patch_df
                
                # 显式使用单 symbol 时间轴排序
                final_df = DataMerger.sort(merged_df, keys=["timestamp"])
                
                # 统一路径创建与原子落盘
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = path.with_name(f".tmp_{path.stem}_{uuid.uuid4().hex[:8]}.tmp")
                final_df.write_csv(tmp_path)
                os.replace(tmp_path, path)

    def write_event(self, table_id: str, df: pl.DataFrame, mode: str = "append", sort_keys: list[str] = None):
        """
        写入事件数据 (EV)。
        - 有 timestamp 列: 按 year Hive 分区布局 + 全行去重
        - 无 timestamp 列: 平铺布局 + 全行去重 (板块成分股等静态列表)
        """
        if df.is_empty():
            return

        with self._lock:
            if "timestamp" not in df.columns:
                # 平铺模式：无 Hive 分区，文件路径为 {table_dir}/data.csv
                path = self._get_flat_event_path(table_id)
                
                dedup_subset = (
                    [k for k in sort_keys if k in df.columns] or None
                    if (self.category == "fields" and sort_keys)
                    else None
                )
                if mode == "append" and path.exists():
                    old_df = self._read_with_schema(table_id, path, schema_override=df.schema)
                    merged_df = DataMerger.merge(old_df, df, subset=dedup_subset)
                else:
                    merged_df = df.unique(subset=dedup_subset, keep="last", maintain_order=True) if dedup_subset else df
                
                final_df = DataMerger.sort(merged_df, keys=sort_keys)
                
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = path.with_name(f".tmp_{path.stem}_{uuid.uuid4().hex[:8]}.tmp")
                final_df.write_csv(tmp_path)
                os.replace(tmp_path, path)
                return

            # Hive 分区模式：基于 timestamp (ms) 提取年份用于分区
            df = df.with_columns(
                pl.from_epoch(pl.col("timestamp"), time_unit="ms").dt.year().alias("_year")
            )

            # 按 _year 分组并处理每一块
            for (year,), group_df in df.partition_by(["_year"], as_dict=True).items():
                path = self._get_event_path(table_id, year)
                
                # 去除生成的 _year 辅列，以便写入
                patch_df = group_df.drop("_year")
                
                if mode == "append" and path.exists():
                    # 读取并合并
                    old_df = self._read_with_schema(table_id, path, schema_override=patch_df.schema)
                    # EV 模式：全行去重
                    merged_df = DataMerger.merge(old_df, patch_df, subset=None)
                else:
                    # 首次写入或 Overwrite
                    merged_df = patch_df
                
                final_df = DataMerger.sort(merged_df, keys=sort_keys)
                
                # 统一路径创建与原子落盘
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = path.with_name(f".tmp_{path.stem}_{uuid.uuid4().hex[:8]}.tmp")
                final_df.write_csv(tmp_path)
                os.replace(tmp_path, path)

    def get_all_symbols(self, table_id: str) -> list[str]:
        """扫描所有 year 目录，提取唯一 Symbol (文件名)"""
        if self.category in ("events", "fields"):
            return []

        table_dir = self._get_table_dir(table_id)
        if not table_dir.exists():
            return []

        symbols = set()
        for csv_file in table_dir.glob("year=*/*.csv"):
            if not csv_file.name.startswith("."):
                symbols.add(csv_file.stem)

        return sorted(list(symbols))

    def get_total_rows(self, table_id: str) -> int:
        """利用 scan_csv 按扩展名扫描汇总总行数。"""
        files = [str(p) for p in resolve_data_files(self._get_table_dir(table_id), "csv")]
        if not files:
            return 0
        return pl.scan_csv(
            files,
            schema_overrides={"timestamp": pl.Int64},
        ).select(pl.len()).collect().item()

    def get_global_time_range(self, table_id: str) -> tuple[int, int]:
        """计算数据集全局最小/最大时间戳"""
        if self._is_flat_event(table_id):
            return (0, 0)
        files = [str(p) for p in resolve_data_files(self._get_table_dir(table_id), "csv")]
        if not files:
            return (0, 0)

        res = pl.scan_csv(
            files,
            schema_overrides={"timestamp": pl.Int64},
        ).select([
            pl.col("timestamp").min().alias("min_ts"),
            pl.col("timestamp").max().alias("max_ts"),
        ]).collect()

        min_ts = res["min_ts"][0] if not res.is_empty() and res["min_ts"][0] is not None else 0
        max_ts = res["max_ts"][0] if not res.is_empty() and res["max_ts"][0] is not None else 0
        return (min_ts, max_ts)

    def get_unique_timestamps(self, table_id: str) -> list[int]:
        """获取全局去重后的时间点"""
        if self._is_flat_event(table_id):
            return []
        files = [str(p) for p in resolve_data_files(self._get_table_dir(table_id), "csv")]
        if not files:
            return []

        df = pl.scan_csv(
            files,
            schema_overrides={"timestamp": pl.Int64},
        ).select("timestamp").unique().sort("timestamp").collect()
        return df["timestamp"].to_list() if not df.is_empty() else []
