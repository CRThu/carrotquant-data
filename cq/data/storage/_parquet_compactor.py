"""
cq/data/storage/_parquet_compactor.py

ParquetStorage 内部物理分片写入与流式收敛算子（不作为公共导出契约）：
- write_partitioned_staging: 统一日/月/年/平铺 .staging 分片写出；
- compact_ts_partition: TS 分桶流式 Anti-Join 归并；
- compact_ev_frames: EV 多分片统一非 Null Schema 解析与按主键 Anti-Join 归并。
"""

from __future__ import annotations

import gc
import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)


def make_dt_expr(tz: Optional[str]) -> pl.Expr:
    """构造毫秒时间戳转日期时间的表达式；指定 tz 时转换至市场本地时区。"""
    expr = pl.from_epoch(pl.col("timestamp"), time_unit="ms")
    if tz:
        return expr.dt.replace_time_zone("UTC").dt.convert_time_zone(tz)
    return expr


def get_staging_dir(
    data_dir: Path,
    table_id: str,
    year: Optional[int] = None,
    month: Optional[int] = None,
    day: Optional[int] = None,
) -> Path:
    """构造各级 .staging 暂存目录路径。"""
    if year is not None and month is not None and day is not None:
        return data_dir / table_id / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / ".staging"
    if year is not None and month is not None:
        return data_dir / table_id / f"year={year}" / f"month={month:02d}" / ".staging"
    if year is not None:
        return data_dir / table_id / f"year={year}" / ".staging"
    return data_dir / table_id / ".staging"


def _write_stage_chunk(stage_dir: Path, chunk_df: pl.DataFrame, *, dedup_ts_cols: bool) -> None:
    if dedup_ts_cols and "symbol" in chunk_df.columns and "timestamp" in chunk_df.columns:
        chunk_df = chunk_df.unique(subset=["symbol", "timestamp"], keep="last").sort(["symbol", "timestamp"])
    stage_dir.mkdir(parents=True, exist_ok=True)
    part_path = stage_dir / f"part_{time.time_ns():020d}_{uuid.uuid4().hex[:8]}.parquet"
    chunk_df.write_parquet(part_path, compression="zstd")


def write_partitioned_staging(
    data_dir: Path,
    table_id: str,
    df: pl.DataFrame,
    *,
    partition: str,
    tz: Optional[str],
    dedup_ts_cols: bool,
) -> None:
    """按 flat / year / month / day 将批数据切分写入对应分区的 .staging 暂存目录。"""
    if partition in ("none", "flat") or "timestamp" not in df.columns:
        stage_dir = get_staging_dir(data_dir, table_id)
        _write_stage_chunk(stage_dir, df, dedup_ts_cols=False)
        return

    dt_col = make_dt_expr(tz)
    if partition == "day":
        temp_cols = ["_year", "_month", "_day"]
        exprs = [dt_col.dt.year().alias("_year"), dt_col.dt.month().alias("_month"), dt_col.dt.day().alias("_day")]
    elif partition == "month":
        temp_cols = ["_year", "_month"]
        exprs = [dt_col.dt.year().alias("_year"), dt_col.dt.month().alias("_month")]
    else:
        temp_cols = ["_year"]
        exprs = [dt_col.dt.year().alias("_year")]

    tagged_df = df.with_columns(exprs)
    for key_tuple, group_df in tagged_df.partition_by(temp_cols, as_dict=True).items():
        patch_df = group_df.drop(temp_cols)
        year = key_tuple[0]
        month = key_tuple[1] if len(key_tuple) >= 2 else None
        day = key_tuple[2] if len(key_tuple) >= 3 else None
        stage_dir = get_staging_dir(data_dir, table_id, year, month, day)
        _write_stage_chunk(stage_dir, patch_df, dedup_ts_cols=dedup_ts_cols)


def cleanup_partition_orphans(target_dir: Path) -> None:
    """清理异常退出残留在分区目录下的临时文件与合并分桶目录。"""
    for leftover in target_dir.glob(".tmp_*.tmp"):
        leftover.unlink(missing_ok=True)
    for merge_dir in target_dir.glob(".merge_chunks_*"):
        if merge_dir.is_dir():
            shutil.rmtree(merge_dir, ignore_errors=True)


def resolve_non_null_schema(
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


def compact_ev_frames(
    staging_files: list[Path],
    target_path: Path,
    tmp_path: Path,
    *,
    mode: str,
    sort_keys: Optional[list[str]],
    dedup_keys: Optional[list[str]],
    anti_fallback_all: bool,
    sink_fn: Callable[[pl.LazyFrame, Path], None],
) -> None:
    """流式收敛平铺或 Hive 分区下的 EV 分片，并与既有正式文件执行 Anti-Join 合并。"""
    lazy_stages = [pl.scan_parquet(f) for f in staging_files]
    base_schema = lazy_stages[0].collect_schema()
    has_old = mode == "append" and target_path.exists()
    old_frames = [pl.scan_parquet(target_path)] if has_old else []
    resolved_schema = resolve_non_null_schema(base_schema, lazy_stages[1:] + old_frames)
    new_lazy = _concat_ev_stages(lazy_stages, resolved_schema, dedup_keys)

    if has_old:
        lazy_old = old_frames[0]
        old_cols = set(lazy_old.collect_schema().names())
        valid_schema = {k: v for k, v in resolved_schema.items() if k in old_cols}
        lazy_old = lazy_old.cast(valid_schema)
        col_order = [c for c in resolved_schema if c in valid_schema]
        if dedup_keys:
            raw_anti = dedup_keys
        elif anti_fallback_all:
            raw_anti = sort_keys if sort_keys else list(col_order)
        else:
            raw_anti = []
        anti_keys = [k for k in raw_anti if k in col_order]
        if anti_keys:
            new_key_set = new_lazy.select(anti_keys).unique()
            clean_old = lazy_old.select(col_order).join(new_key_set, on=anti_keys, how="anti")
            q = pl.concat([clean_old, new_lazy.select(col_order)])
            if not anti_fallback_all:
                q = q.unique(subset=None, keep="last")
        else:
            q = pl.concat([lazy_old.select(col_order), new_lazy.select(col_order)]).unique(subset=None, keep="last")
    else:
        q = new_lazy

    if sort_keys:
        q = q.sort(sort_keys)
    elif not anti_fallback_all and "timestamp" in q.collect_schema().names():
        q = q.sort(["timestamp"])

    sink_fn(q, tmp_path)
    del q, new_lazy, lazy_stages, old_frames


def compact_ts_partition(
    table_id: str,
    stage_name: str,
    staging_files: list[Path],
    target_dir: Path,
    target_path: Path,
    tmp_path: Path,
    *,
    mode: str,
    sink_fn: Callable[[pl.LazyFrame, Path], None],
    progress_callback: Any = None,
) -> None:
    """按 100 标的分桶流式收敛单个 Hive TS 分区下的 .staging 分片。"""
    base_schema = pl.scan_parquet(staging_files[0]).collect_schema()
    col_order = list(base_schema.names())
    has_old = mode == "append" and target_path.exists()

    staging_scans = [pl.scan_parquet(f).select("symbol") for f in staging_files]
    if has_old:
        staging_scans.append(pl.scan_parquet(target_path).select("symbol"))
    all_symbols = pl.concat(staging_scans).unique().collect()["symbol"].sort().to_list()
    del staging_scans
    gc.collect()

    chunk_size = 100
    total_chunks = (len(all_symbols) + chunk_size - 1) // chunk_size
    chunk_dir = target_dir / f".merge_chunks_{uuid.uuid4().hex[:8]}"
    chunk_dir.mkdir(parents=True, exist_ok=True)
    chunk_files: list[Path] = []

    logger.info(
        f"[*] [收敛落盘] {table_id} {stage_name} 涉及标的共 {len(all_symbols)} 个，拆解为 {total_chunks} 个分桶流式归并 (每桶 {chunk_size} 标的)..."
    )

    try:
        valid_schema: dict[str, pl.DataType] = {}
        col_order_old: list[str] = []
        if has_old:
            old_names = set(pl.scan_parquet(target_path).collect_schema().names())
            valid_schema = {k: v for k, v in base_schema.items() if k in old_names}
            col_order_old = [c for c in base_schema.names() if c in valid_schema]

        for c_idx in range(0, len(all_symbols), chunk_size):
            chunk_num = c_idx // chunk_size + 1
            chunk_syms = all_symbols[c_idx:c_idx + chunk_size]
            stage_msg = f"{stage_name} [{chunk_syms[0]} ~ {chunk_syms[-1]}]"
            if progress_callback:
                progress_callback(stage_msg, chunk_num, total_chunks)
            logger.info(f"[*] [收敛落盘] {table_id} 正在处理 {stage_msg} ({chunk_num}/{total_chunks})...")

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

            del new_chunks, new_chunk, sources, merged_chunk
            if has_old:
                del old_chunk, clean_old_chunk
            gc.collect()

        logger.info(f"[*] [收敛落盘] {table_id} {stage_name} 所有分桶 ({total_chunks}/{total_chunks}) 处理完毕，正在流式合成最终大表...")
        if chunk_files:
            sink_fn(pl.concat([pl.scan_parquet(cf) for cf in chunk_files]), tmp_path)
        else:
            pl.DataFrame(schema=base_schema).write_parquet(tmp_path)
        gc.collect()
    finally:
        shutil.rmtree(chunk_dir, ignore_errors=True)
        gc.collect()
