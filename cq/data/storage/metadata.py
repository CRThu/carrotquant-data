"""
cq/data/storage/metadata.py

存储层共享元信息、Schema 类型映射与 metadata.json 读写模块（零上层业务依赖）。
路径解析与物理布局探测函数位于同级 ``resolver.py``，并在此重导出以保持统一引用。
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, Optional, Sequence
from zoneinfo import ZoneInfo

import polars as pl

from cq.data.storage.resolver import (
    detect_mounted_table_format,
    detect_parquet_layout,
    detect_table_format,
    detect_table_layout,
    is_hidden_or_temp,
    has_data_files,
    resolve_data_files,
    resolve_parquet_scan_source,
    resolve_scan_source,
    resolve_table_dir,
    resolve_table_root,
    scan_mounted_tables,
    scan_table_dirs,
)
from cq.data.utils.time_utils import DEFAULT_TIMEZONE, ts_to_iso

_UNSET = object()


def resolve_table_timezone(
    metadata: Optional[Dict[str, Any]],
    explicit_tz: Optional[str] = None,
    *,
    table_id: str = "",
) -> str:
    """解析表级时区：优先使用显式传入的 tz，其次读取 metadata['timezone']；缺失时严格报错（零隐式回退）。"""
    if explicit_tz is not None and str(explicit_tz).strip():
        tz = str(explicit_tz).strip()
        ZoneInfo(tz)
        return tz
    if isinstance(metadata, dict):
        meta_tz = metadata.get("timezone")
        if isinstance(meta_tz, str) and meta_tz.strip():
            tz = meta_tz.strip()
            ZoneInfo(tz)
            return tz
    label = f"表 '{table_id}'" if table_id else "目标表"
    raise ValueError(f"{label} 的 metadata.json 缺失 'timezone' 字段，请显式传入 tz 或补齐 metadata.json。")


def resolve_write_timezone(
    table_id: str,
    category: str = "timeseries",
    *,
    explicit_tz: Optional[str] = None,
    existing_metadata: Optional[Dict[str, Any]] = None,
    spec_timezone: Optional[str] = None,
) -> str:
    """
    统一解析写入/注册/元数据生成场景的表级时区（SSOT）：
    显式参数 > 已有 metadata['timezone'] > 注册表规格；
    均缺失时，仅 fields 静态表允许回退 DEFAULT_TIMEZONE，timeseries/events 严格报错。
    """
    for candidate in (
        explicit_tz,
        existing_metadata.get("timezone") if isinstance(existing_metadata, dict) else None,
        spec_timezone,
    ):
        if isinstance(candidate, str) and candidate.strip():
            tz = candidate.strip()
            ZoneInfo(tz)
            return tz
    if str(category).lower() == "fields":
        return DEFAULT_TIMEZONE
    raise ValueError(
        f"表 '{table_id}' ({category}) 必须显式指定市场时区 timezone/tz（如 'Asia/Shanghai'、'America/New_York'、'UTC'），禁止隐式回退。"
    )


def build_table_attrs(
    *,
    attrs: Optional[Dict[str, Any]] = None,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = None,
    adj: Optional[str] = None,
    extra_attrs: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """合并并清洗数据表结构化属性字典（剔除 None 值，offline 与 living 注册层共用）。"""
    merged: Dict[str, Any] = {}
    if attrs:
        for k, v in attrs.items():
            if v is not None:
                merged[k] = v
    for k, v in (("market", market), ("domain", domain), ("freq", freq), ("adj", adj)):
        if v is not None:
            merged[k] = v
    if extra_attrs:
        for k, v in extra_attrs.items():
            if v is not None:
                merged[k] = v
    return merged

POLARS_TYPE_MAP: Dict[str, pl.DataType] = {
    "Int64": pl.Int64,
    "Float64": pl.Float64,
    "String": pl.String,
    "Boolean": pl.Boolean,
    "Date": pl.Date,
    "Datetime": pl.Datetime,
}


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
    """加载 metadata.json，缺失时返回空字典；损坏或类型非法时显式抛错；旧版缺 version 时自动补齐 1。"""
    path = get_metadata_path(base_dir, table_id, fmt, format_suffix=format_suffix)
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict):
        raise ValueError(
            f"Invalid metadata.json at '{path}': expected JSON object, got {type(data).__name__}."
        )
    if data and "version" not in data:
        data["version"] = 1
    return data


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
            candidates = resolve_data_files(table_path, "parquet")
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
    meta_mgr: Any = None,
    format_suffix: bool = True,
    dir_name: Optional[str] = None,
    provider: Any = _UNSET,
    attrs: Any = _UNSET,
) -> Optional[Dict[str, Any]]:
    """巡检 Storage 实际落盘状态并原子化刷新 metadata.json；无数据时跳过写盘并返回 None。"""
    base = Path(base_dir)
    # 物理目录键默认与 table_id 一致；外部表目录名与 table_id 解耦时通过 dir_name 显式指定
    storage_key = dir_name if dir_name is not None else table_id
    total_rows = storage.get_total_rows(storage_key)
    if meta_mgr is not None:
        old_meta = meta_mgr.load(storage_key, fmt)
    else:
        old_meta = load_metadata(base, storage_key, fmt, format_suffix=format_suffix)
    if total_rows == 0 and not old_meta:
        return None

    table_path = resolve_table_dir(base, storage_key, fmt, format_suffix=format_suffix)
    schema_dict = _extract_schema_dict(table_path, fmt, storage, old_meta or {}, df_hint, schema_dict_hint)

    is_flat = detect_table_layout(table_path, fmt, metadata=old_meta or {})[0] == "flat"
    layout = "flat" if is_flat else "hive"
    effective_partition = "none" if layout == "flat" else storage.partition

    start_ts, end_ts = storage.get_global_time_range(storage_key)
    resolved_timezone = resolve_table_timezone(old_meta, explicit_tz=tz_name, table_id=table_id)

    updated_at_str = ts_to_iso(int(time.time() * 1000), display_tz=resolved_timezone)

    if category == "timeseries":
        all_symbols = storage.get_all_symbols(storage_key)
        unique_tss = storage.get_unique_timestamps(storage_key)
        stats: Dict[str, Any] = {
            "updated_at": updated_at_str,
            "start_timestamp": start_ts,
            "end_timestamp": end_ts,
            "start_datetime": ts_to_iso(start_ts, display_tz=resolved_timezone) if start_ts else "",
            "end_datetime": ts_to_iso(end_ts, display_tz=resolved_timezone) if end_ts else "",
            "total_rows": total_rows,
            "symbol_count": len(all_symbols),
            "time_steps": len(unique_tss),
        }
    elif category == "fields" or (start_ts == 0 and end_ts == 0):
        stats = {
            "updated_at": updated_at_str,
            "total_rows": total_rows,
        }
    else:
        stats = {
            "updated_at": updated_at_str,
            "start_timestamp": start_ts,
            "end_timestamp": end_ts,
            "start_datetime": ts_to_iso(start_ts, display_tz=resolved_timezone) if start_ts else "",
            "end_datetime": ts_to_iso(end_ts, display_tz=resolved_timezone) if end_ts else "",
            "total_rows": total_rows,
        }

    # 保留外部调度器维护的业务同步水位（如 living synced_date），避免 heal_pending 等元数据刷新抹除既有水位
    old_stats = old_meta.get("statistics") if isinstance(old_meta, dict) and isinstance(old_meta.get("statistics"), dict) else {}
    old_synced_date = old_stats.get("synced_date")
    if old_synced_date:
        stats["synced_date"] = old_synced_date

    if provider is _UNSET:
        resolved_provider = old_meta.get("provider") if old_meta and "provider" in old_meta else None
    else:
        resolved_provider = provider

    if attrs is _UNSET:
        resolved_attrs = old_meta.get("attrs") if old_meta and isinstance(old_meta.get("attrs"), dict) else None
    else:
        resolved_attrs = dict(attrs) if attrs else None

    metadata: Dict[str, Any] = {
        "table_id": table_id,
        "provider": resolved_provider,
        "category": category,
        "format": fmt,
        "partition": effective_partition,
        "layout": layout,
        "timezone": resolved_timezone,
        "schema": schema_dict,
        "statistics": stats,
    }
    if resolved_attrs:
        metadata["attrs"] = resolved_attrs
    if meta_mgr is not None:
        meta_mgr.save(storage_key, fmt, metadata)
    else:
        save_metadata(base, storage_key, fmt, metadata, format_suffix=format_suffix)
    return metadata


__all__ = [
    "POLARS_TYPE_MAP",
    "parse_polars_schema",
    "is_hidden_or_temp",
    "has_data_files",
    "resolve_data_files",
    "scan_table_dirs",
    "scan_mounted_tables",
    "resolve_table_dir",
    "resolve_table_root",
    "detect_table_format",
    "detect_mounted_table_format",
    "detect_table_layout",
    "detect_parquet_layout",
    "resolve_scan_source",
    "resolve_parquet_scan_source",
    "get_metadata_path",
    "load_metadata",
    "save_metadata",
    "build_table_attrs",
    "resolve_table_timezone",
    "resolve_write_timezone",
    "refresh_metadata_from_storage",
]
