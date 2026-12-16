import json
from pathlib import Path
from typing import Any, Dict, Optional, Union

from cq.data.config.settings import settings
from cq.data.provider.base import VALID_CATEGORIES
from cq.data.provider.provider_manager import ProviderManager
from cq.data.storage.metadata import (
    _UNSET,
    detect_table_layout,
    get_metadata_path,
    load_metadata,
    refresh_metadata_from_storage,
    resolve_data_files,
    resolve_write_timezone,
    save_metadata,
)
from cq.data.storage.storage_factory import StorageFactory
from cq.data.utils.time_utils import DEFAULT_TIMEZONE


def generate_metadata(
    table_dir: Union[str, Path],
    *,
    category: str,
    table_id: Optional[str] = None,
    provider: Optional[str] = None,
    attrs: Optional[Dict[str, Any]] = None,
    timezone: Optional[str] = None,
) -> Dict[str, Any]:
    """为外部或本地已落盘的数据表目录显式生成 metadata.json。"""
    resolved_category = category.strip().lower()
    if resolved_category not in VALID_CATEGORIES:
        raise ValueError(f"无效的 category '{category}'，必须是 timeseries / events / fields。")

    target_dir = Path(table_dir).resolve()
    if not target_dir.is_dir():
        raise FileNotFoundError(f"目录 '{table_dir}' 不存在。")

    pq_files = resolve_data_files(target_dir, "parquet")
    csv_files = resolve_data_files(target_dir, "csv")
    if pq_files and csv_files:
        raise ValueError("目录中同时存在 .parquet 和 .csv 文件，请保持单目录单一格式。")
    if pq_files:
        fmt = "parquet"
    elif csv_files:
        fmt = "csv"
    else:
        raise ValueError("目录中未找到任何 .parquet 或 .csv 数据文件。")

    if table_id and table_id.strip():
        resolved_tid = table_id.strip()
    else:
        existing_tid: Optional[str] = None
        existing_meta_path = target_dir / "metadata.json"
        if existing_meta_path.is_file():
            try:
                existing_raw = json.loads(existing_meta_path.read_text(encoding="utf-8"))
                if isinstance(existing_raw, dict) and isinstance(existing_raw.get("table_id"), str):
                    candidate = existing_raw["table_id"].strip()
                    if candidate:
                        existing_tid = candidate
            except (json.JSONDecodeError, OSError):
                pass
        if not existing_tid:
            raise ValueError("未指定 table_id，且目标目录中不存在有效的 metadata.json，请通过 --table-id 显式指定。")
        resolved_tid = existing_tid

    resolved_provider = (
        None
        if (provider is None or str(provider).strip().lower() in ("", "null", "none"))
        else str(provider).strip()
    )
    _, partition = detect_table_layout(target_dir, fmt)
    # 物理目录名与 table_id 完全解耦：通过 format_suffix=False + dir_name=target_dir.name 精确定位目标目录
    storage = StorageFactory.get_storage(
        storage_format=fmt,
        data_dir=str(target_dir.parent),
        category=resolved_category,
        partition=partition if fmt == "parquet" and partition in ("day", "month", "year") else "year",
        format_suffix=False,
    )
    resolved_attrs: Any = _UNSET
    spec = ProviderManager.get_table_spec(resolved_tid)
    if attrs is not None:
        resolved_attrs = dict(attrs) if attrs else None
    else:
        if spec is not None and spec.attrs:
            resolved_attrs = dict(spec.attrs)

    existing_meta = load_metadata(target_dir.parent, target_dir.name, fmt, format_suffix=False)
    resolved_tz = resolve_write_timezone(
        resolved_tid,
        resolved_category,
        explicit_tz=timezone,
        existing_metadata=existing_meta,
        spec_timezone=spec.timezone if spec is not None else None,
    )

    meta = refresh_metadata_from_storage(
        target_dir.parent,
        resolved_tid,
        fmt,
        storage,
        category=resolved_category,
        tz_name=resolved_tz,
        format_suffix=False,
        dir_name=target_dir.name,
        provider=resolved_provider,
        attrs=resolved_attrs,
    )
    if meta is None:
        raise ValueError("数据文件为空或无法生成 metadata.json。")
    return meta


class MetadataManager:
    """元数据 IO 与生成管理类，负责 metadata.json 的读取、生成与原子化保存 (包含 version: 1 版本控制)"""

    def __init__(self, data_dir: str = None):
        target_dir = data_dir or settings.offline.storage.dir
        self.data_dir = Path(target_dir)

    def _get_metadata_path(self, table_id: str, format: str) -> Path:
        """元数据路径：data_dir/{table_id}.{format}/metadata.json"""
        return get_metadata_path(self.data_dir, table_id, format)

    def load(self, table_id: str, format: str) -> dict:
        """加载元数据，若不存在则返回全空结构，自动补齐 version 默认版本号"""
        return load_metadata(self.data_dir, table_id, format)

    def save(self, table_id: str, format: str, metadata: dict):
        """原子化保存：先写 .tmp，再 replace 到主路径 (自动注入 version: 1)"""
        save_metadata(self.data_dir, table_id, format, metadata)

    @staticmethod
    def generate(
        table_dir: Union[str, Path],
        *,
        category: str,
        table_id: Optional[str] = None,
        provider: Optional[str] = None,
        attrs: Optional[Dict[str, Any]] = None,
        timezone: Optional[str] = None,
    ) -> Dict[str, Any]:
        """为指定表目录显式生成 metadata.json。"""
        return generate_metadata(
            table_dir,
            category=category,
            table_id=table_id,
            provider=provider,
            attrs=attrs,
            timezone=timezone,
        )
