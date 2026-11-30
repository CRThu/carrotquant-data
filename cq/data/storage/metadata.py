"""
cq/data/storage/metadata.py

存储层共享元信息、Schema 类型映射与物理布局探测基础模块（零上层业务依赖）。
作为 metadata.json 读写、Polars Schema 解析与 Hive/Flat 分区布局识别的单一事实来源 (SSOT)。
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, Optional, Sequence, Tuple

import polars as pl

from cq.data.utils.time_utils import ts_to_iso

POLARS_TYPE_MAP: Dict[str, pl.DataType] = {
    "Int64": pl.Int64,
    "Float64": pl.Float64,
    "String": pl.String,
    "Boolean": pl.Boolean,
    "Date": pl.Date,
    "Datetime": pl.Datetime,
}

_VALID_HIVE_PARTITIONS = frozenset({"day", "month", "year"})


def parse_polars_schema(
    schema_dict: Optional[Dict[str, str]],
    *,
    columns: Optional[Sequence[str]] = None,
) -> Dict[str, pl.DataType]:
    """将 metadata.json 中的字符串 Schema 映射转换为强类型 Polars Dtype 字典。"""
    if not schema_dict:
        return {}
    allowed = set(columns) if columns is not None else None
    parsed: Dict[str, pl.DataType] = {}
    for col, dtype_str in schema_dict.items():
        if allowed is not None and col not in allowed:
            continue
        if dtype_str.startswith("Datetime"):
            parsed[col] = pl.Datetime
        else:
            parsed[col] = POLARS_TYPE_MAP.get(dtype_str, pl.String)
    return parsed


def _infer_dir_identity(table_dir: Path) -> Optional[Tuple[str, str]]:
    """
    识别单个表目录的 (table_id, format)：
    1. 优先读取 metadata.json 中的 table_id 与 format（外层目录名可完全解耦）；
    2. 无完整元数据时仅根据目录内实际存在的数据文件扩展名 (.parquet/.csv) 判定格式，
       不凭空目录名后缀盲猜。
    """
    if not table_dir.is_dir() or table_dir.name.startswith("."):
        return None

    meta_path = table_dir / "metadata.json"
    meta_tid: Optional[str] = None
    meta_fmt: Optional[str] = None
    if meta_path.is_file():
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                if isinstance(data.get("table_id"), str) and data["table_id"].strip():
                    meta_tid = data["table_id"].strip()
                if isinstance(data.get("format"), str) and data["format"].strip():
                    meta_fmt = data["format"].strip().lower()
        except (json.JSONDecodeError, OSError):
            pass

    if meta_tid and meta_fmt in ("parquet", "csv"):
        return (meta_tid, meta_fmt)

    name = table_dir.name
    dir_tid = name
    for ext in (".parquet", ".csv"):
        if name.endswith(ext) and len(name) > len(ext):
            dir_tid = name[: -len(ext)]
            break

    resolved_tid = meta_tid or dir_tid
    if meta_fmt in ("parquet", "csv"):
        return (resolved_tid, meta_fmt)

    if any(table_dir.glob("*.parquet")) or any(table_dir.glob("**/*.parquet")):
        return (resolved_tid, "parquet")
    if any(table_dir.glob("*.csv")) or any(table_dir.glob("**/*.csv")):
        return (resolved_tid, "csv")
    return None


def scan_table_dirs(base_dir: Path | str) -> Dict[Tuple[str, str], Path]:
    """
    扫描 base_dir 下所有非隐藏表目录，返回 {(table_id, format): table_dir}。
    若同一 (table_id, format) 存在多个物理目录，立即抛出 ValueError 提醒。
    """
    base = Path(base_dir)
    if not base.is_dir():
        return {}

    grouped: Dict[Tuple[str, str], list[Path]] = {}
    for entry in sorted(base.iterdir(), key=lambda p: p.name):
        ident = _infer_dir_identity(entry)
        if ident is None:
            continue
        grouped.setdefault(ident, []).append(entry)

    duplicates = {k: v for k, v in grouped.items() if len(v) > 1}
    if duplicates:
        details = "; ".join(
            f"{tid} ({fmt}): {[str(p) for p in paths]}"
            for (tid, fmt), paths in sorted(duplicates.items())
        )
        raise ValueError(f"发现重复的表目录，请保留唯一目录或将备份目录以 '.' 开头隐藏: {details}")

    return {k: v[0] for k, v in grouped.items()}


def resolve_table_dir(
    base_dir: Path | str,
    table_id: str,
    fmt: str,
    *,
    format_suffix: Optional[bool] = None,
) -> Path:
    """
    解析表物理根目录：
    - format_suffix=True : {base_dir}/{table_id}.{fmt} (离线写入默认)
    - format_suffix=False: {base_dir}/{table_id} (Living 写入默认)
    - format_suffix=None : 扫描 base_dir 优先按 metadata.json 匹配 (table_id, fmt)，
                           发现重复表立即抛错，未找到时返回 {base_dir}/{table_id}.{fmt}
    """
    base = Path(base_dir)
    fmt_lower = fmt.lower()
    suffixed = base / f"{table_id}.{fmt_lower}"
    if format_suffix is True:
        return suffixed
    plain = base / table_id
    if format_suffix is False:
        return plain

    matched = scan_table_dirs(base).get((table_id, fmt_lower))
    return matched if matched is not None else suffixed


def get_metadata_path(
    base_dir: Path,
    table_id: str,
    fmt: str,
    *,
    format_suffix: Optional[bool] = None,
) -> Path:
    """返回元文件路径：{table_dir}/metadata.json。"""
    return resolve_table_dir(base_dir, table_id, fmt, format_suffix=format_suffix) / "metadata.json"


def load_metadata(
    base_dir: Path,
    table_id: str,
    fmt: str,
    *,
    format_suffix: Optional[bool] = None,
) -> Dict[str, Any]:
    """加载 metadata.json，缺失或损坏时返回空字典；旧版缺 version 时自动补齐 1。"""
    path = get_metadata_path(base_dir, table_id, fmt, format_suffix=format_suffix)
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict) and data and "version" not in data:
                data["version"] = 1
            return data if isinstance(data, dict) else {}
    except (json.JSONDecodeError, IOError):
        return {}


def save_metadata(
    base_dir: Path,
    table_id: str,
    fmt: str,
    metadata: Dict[str, Any],
    *,
    format_suffix: bool = True,
) -> None:
    """原子化写入 metadata.json（写 .tmp -> fsync -> os.replace）。"""
    path = get_metadata_path(base_dir, table_id, fmt, format_suffix=format_suffix)
    path.parent.mkdir(parents=True, exist_ok=True)
    if "version" not in metadata:
        metadata["version"] = 1

    tmp_path = path.with_suffix(".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def detect_table_format(base_dir: Path, table_id: str, requested_format: str = "auto") -> str:
    """确定指定表在磁盘上的实际存储格式（auto 时优先 parquet，其次 csv；重复表直接抛错）。"""
    table_map = scan_table_dirs(base_dir)
    if requested_format != "auto":
        return requested_format.lower()

    for fmt in ("parquet", "csv"):
        if (table_id, fmt) in table_map:
            return fmt
    return "parquet"


def detect_parquet_layout(
    table_dir: Path,
    metadata: Optional[Dict[str, Any]] = None,
) -> Tuple[str, Optional[str]]:
    """
    物理探测 Parquet 表的布局与分区粒度：
    返回 ``(layout, partition)``：
    - 平铺表：``("flat", "none")``
    - 已有 Hive 目录或元数据声明：``("hive", "day" | "month" | "year")``
    - 盘上尚无数据且未声明：``("hive", None)``
    """
    if (metadata and metadata.get("layout") == "flat") or (table_dir / "data.parquet").exists():
        return ("flat", "none")

    meta_partition = metadata.get("partition") if metadata else None
    if isinstance(meta_partition, str) and meta_partition in _VALID_HIVE_PARTITIONS:
        return ("hive", meta_partition)

    if any(table_dir.glob("year=*/month=*/day=*")):
        return ("hive", "day")
    if any(table_dir.glob("year=*/month=*")):
        return ("hive", "month")
    if any(table_dir.glob("year=*/data.parquet")) or any(table_dir.glob("year=*")):
        return ("hive", "year")

    return ("hive", None)


def resolve_parquet_scan_source(
    table_dir: Path,
    metadata: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """根据物理布局返回供 Polars ``scan_parquet`` 使用的文件路径或 Hive 通配 Pattern。"""
    if not table_dir.exists():
        return None

    layout, partition = detect_parquet_layout(table_dir, metadata=metadata)
    if layout == "flat":
        flat_file = table_dir / "data.parquet"
        return str(flat_file) if flat_file.exists() else None
    if partition == "day":
        return str(table_dir / "year=*" / "month=*" / "day=*" / "data.parquet")
    if partition == "month":
        return str(table_dir / "year=*" / "month=*" / "data.parquet")
    return str(table_dir / "year=*" / "data.parquet")


def _extract_schema_dict(
    table_path: Path,
    fmt: str,
    storage: Any,
    old_meta: Dict[str, Any],
    df_hint: Optional[pl.DataFrame],
    schema_dict_hint: Optional[Dict[str, str]],
) -> Dict[str, str]:
    """按 显式 df_hint > schema_dict_hint > 磁盘 Parquet 实际扫描 > 已有元数据 顺位提取 Schema 字典。"""
    if df_hint is not None and not df_hint.is_empty():
        return {k: str(v) for k, v in df_hint.schema.items()}
    if schema_dict_hint:
        return dict(schema_dict_hint)

    old_schema = old_meta.get("schema", {}) if old_meta else {}

    if fmt == "parquet":
        candidates = (
            storage._get_active_parquet_files(table_path.name)
            if hasattr(storage, "_get_active_parquet_files")
            else []
        )
        if not candidates:
            flat_pq = table_path / "data.parquet"
            if flat_pq.exists():
                candidates = [flat_pq]
            else:
                candidates = (
                    list(table_path.glob("year=*/month=*/day=*/data.parquet"))
                    or list(table_path.glob("year=*/month=*/data.parquet"))
                    or list(table_path.glob("year=*/data.parquet"))
                )
        if candidates:
            try:
                disk_schema = {k: str(v) for k, v in pl.scan_parquet(str(candidates[0])).collect_schema().items()}
                # 仅当磁盘首片存在 pl.Null 列时，依次尝试其余磁盘分片与历史元数据补全非 Null 类型，不复活已删除列
                null_cols = {k for k, v in disk_schema.items() if v == "Null"}
                if null_cols:
                    for cand in candidates[1:]:
                        for col, dtype in pl.scan_parquet(str(cand)).collect_schema().items():
                            dtype_str = str(dtype)
                            if col in null_cols and dtype_str != "Null":
                                disk_schema[col] = dtype_str
                                null_cols.discard(col)
                        if not null_cols:
                            break
                    for col in null_cols:
                        old_type = old_schema.get(col)
                        if old_type and old_type != "Null":
                            disk_schema[col] = old_type
                return disk_schema
            except (OSError, pl.exceptions.PolarsError):
                pass
    if old_schema:
        return dict(old_schema)
    return {}


def refresh_metadata_from_storage(
    base_dir: Path,
    table_id: str,
    fmt: str,
    storage: Any,
    *,
    category: str,
    df_hint: Optional[pl.DataFrame] = None,
    schema_dict_hint: Optional[Dict[str, str]] = None,
    tz_name: Optional[str] = None,
    meta_mgr: Optional[Any] = None,
    format_suffix: bool = True,
) -> Optional[Dict[str, Any]]:
    """
    物理巡检表目录，统一构建并原子化保存 metadata.json。
    若磁盘记录为 0（无论是首次无数据还是增量无新记录）均不改写元数据并返回 None。
    """
    base = Path(base_dir)
    old_meta = (
        meta_mgr.load(table_id, fmt)
        if meta_mgr is not None
        else load_metadata(base, table_id, fmt, format_suffix=format_suffix)
    )
    total_bars = storage.get_total_bars(table_id)
    if total_bars == 0:
        return None

    table_path = resolve_table_dir(base, table_id, fmt, format_suffix=format_suffix)
    schema_dict = _extract_schema_dict(table_path, fmt, storage, old_meta or {}, df_hint, schema_dict_hint)

    is_flat = (table_path / "data.csv").exists() or (table_path / "data.parquet").exists()
    layout = "flat" if is_flat else "hive"
    effective_partition = "none" if layout == "flat" else storage.partition

    start_ts, end_ts = storage.get_global_time_range(table_id)
    iso_kwargs = {"display_tz": tz_name} if tz_name else {}
    updated_at_str = ts_to_iso(int(time.time() * 1000), **iso_kwargs)

    if category == "timeseries":
        all_symbols = storage.get_all_symbols(table_id)
        unique_tss = storage.get_unique_timestamps(table_id)
        stats: Dict[str, Any] = {
            "updated_at": updated_at_str,
            "start_timestamp": start_ts,
            "end_timestamp": end_ts,
            "start_datetime": ts_to_iso(start_ts, **iso_kwargs) if start_ts else "",
            "end_datetime": ts_to_iso(end_ts, **iso_kwargs) if end_ts else "",
            "total_bars": total_bars,
            "symbol_count": len(all_symbols),
            "time_steps": len(unique_tss),
        }
    elif start_ts == 0 and end_ts == 0:
        stats = {
            "updated_at": updated_at_str,
            "total_bars": total_bars,
        }
    else:
        stats = {
            "updated_at": updated_at_str,
            "start_timestamp": start_ts,
            "end_timestamp": end_ts,
            "start_datetime": ts_to_iso(start_ts, **iso_kwargs) if start_ts else "",
            "end_datetime": ts_to_iso(end_ts, **iso_kwargs) if end_ts else "",
            "total_bars": total_bars,
        }

    metadata = {
        "table_id": table_id,
        "category": category,
        "format": fmt,
        "partition": effective_partition,
        "layout": layout,
        "schema": schema_dict,
        "statistics": stats,
    }
    if meta_mgr is not None:
        meta_mgr.save(table_id, fmt, metadata)
    else:
        save_metadata(base, table_id, fmt, metadata, format_suffix=format_suffix)
    return metadata
