"""
cq/data/service/metadata_reader.py

元数据探查与资源发现服务模块。
提供开箱即用的本地已持久化数据表、格式、股票代码列表、时间范围与 Schema 查询功能。
"""

from pathlib import Path
from typing import Any, List, Tuple, Dict, Optional, Sequence, Union

from cq.data.config import settings
from cq.data.service.metadata_manager import MetadataManager
from cq.data.storage.metadata import (
    detect_mounted_table_format,
    load_metadata,
    resolve_table_root,
    resolve_table_timezone,
    scan_mounted_tables,
)
from cq.data.storage.storage_factory import StorageFactory
from cq.data.utils.time_utils import ts_to_iso


def resolve_table_category(base_dir: Path, table_id: str, fmt: str) -> str:
    """从本地 metadata.json 读取数据集类别 ('timeseries' | 'events' | 'fields')，缺失时显式报错（零回退）。"""
    meta = load_metadata(base_dir, table_id, fmt)
    category = meta.get("category")
    if isinstance(category, str) and category.strip():
        return category.strip().lower()
    raise ValueError(
        f"Table '{table_id}' (format='{fmt}') metadata.json 缺失有效的 'category' 字段。"
    )


class MetadataReader:
    """
    元数据只读查询服务类
    用于探测本地物理存储结构与元数据信息
    """

    def __init__(
        self,
        data_dir: Optional[Union[str, Path]] = None,
        mount_dirs: Optional[Sequence[Union[str, Path]]] = None,
    ):
        """
        初始化 MetadataReader

        Args:
            data_dir: 数据存储根目录 (未指定时默认只扫描 settings.mounts)
            mount_dirs: 显式只读挂载目录列表
        """
        self.data_dir: Optional[Path] = Path(data_dir) if data_dir else None
        if mount_dirs is not None:
            self._mount_dirs = [Path(m) for m in mount_dirs]
        else:
            self._mount_dirs = [Path(m) for m in settings.mounts] if data_dir is None else []
        mgr_dir = self.data_dir or (self._mount_dirs[0] if self._mount_dirs else Path("."))
        self.meta_mgr = MetadataManager(str(mgr_dir))

    def _resolve_root(self, table_id: str, fmt: str) -> Path:
        return resolve_table_root(self.data_dir, self._mount_dirs, table_id, fmt)

    def determine_format(self, table_id: str, requested_format: str = "auto") -> str:
        """根据本地磁盘文件存在情况确定实际存储格式。"""
        return detect_mounted_table_format(self.data_dir, self._mount_dirs, table_id, requested_format)

    def get_table_category(self, table_id: str, fmt: str) -> str:
        """从本地 metadata.json 读取数据集类别 ('timeseries' | 'events' | 'fields')，缺失时显式报错。"""
        return resolve_table_category(self._resolve_root(table_id, fmt), table_id, fmt)

    def list_formats(self, table_id: str) -> List[str]:
        """
        获取指定数据表在本地物理存储中存在的所有格式
        
        Args:
            table_id: 表 ID (例如 'ashare.kline.1d.raw.baostock')
            
        Returns:
            List[str]: 本地存在的格式列表，例如 ['parquet', 'csv']
        """
        table_map = scan_mounted_tables(self.data_dir, self._mount_dirs)
        return [fmt for fmt in ("parquet", "csv") if (table_id, fmt) in table_map]

    def list_series_tables(self, format: str = "auto") -> List[str]:
        """
        列出本地已下载/存在的所有【时间序列 (TimeSeries)】数据表
        
        Args:
            format: 指定格式 ('auto', 'parquet', 'csv')
            
        Returns:
            List[str]: 时序表 ID 列表
        """
        return self._list_tables_by_category(category="timeseries", requested_format=format)

    def list_event_tables(self, format: str = "auto") -> List[str]:
        """列出本地已下载/存在的所有【时变事件 (events)】数据表"""
        return self._list_tables_by_category(category="events", requested_format=format)

    def list_field_tables(self, format: str = "auto") -> List[str]:
        """列出本地已下载/存在的所有【非时变截面 (fields)】数据表"""
        return self._list_tables_by_category(category="fields", requested_format=format)

    def _list_tables_by_category(self, category: str, requested_format: str = "auto") -> List[str]:
        """内部方法：按 category 扫描本地表 ID（优先采信 metadata.json 内部 table_id 与 format）"""
        table_map = scan_mounted_tables(self.data_dir, self._mount_dirs)
        target_formats = {"parquet", "csv"} if requested_format == "auto" else {requested_format.lower()}
        found_tables = set()

        for (table_id, fmt), (root_dir, _) in table_map.items():
            if fmt not in target_formats:
                continue
            if resolve_table_category(root_dir, table_id, fmt) == category:
                found_tables.add(table_id)

        return sorted(list(found_tables))

    def list_symbols(self, table_id: str, format: str = "auto") -> List[str]:
        """
        获取指定数据表在本地已存储的所有 symbol 股票/指数代码列表
        
        Args:
            table_id: 表 ID
            format: 存储格式 ('auto', 'parquet', 'csv')
            
        Returns:
            List[str]: 唯一代码列表
        """
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        category = resolve_table_category(root_dir, table_id, fmt)
        storage = StorageFactory.get_storage(
            storage_format=fmt,
            data_dir=str(root_dir),
            category=category,
            format_suffix=None,
        )
        return storage.get_all_symbols(table_id)

    def get_time_range(self, table_id: str, format: str = "auto") -> Tuple[str, str]:
        """
        获取指定表的全局起始与结束 ISO 时间字符串 tuple (start_datetime, end_datetime)
        用于辅助用户进行时间切片过滤
        
        Args:
            table_id: 表 ID
            format: 存储格式 ('auto', 'parquet', 'csv')
            
        Returns:
            Tuple[str, str]: 起止 ISO 时间，如 ('2020-01-01T15:00:00.000+08:00', '2024-06-30T15:00:00.000+08:00')
                             若无有效时间戳返回 ('', '')
        """
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        stats = meta.get("statistics", {})

        start_dt = stats.get("start_datetime")
        end_dt = stats.get("end_datetime")

        if start_dt and end_dt:
            return (start_dt, end_dt)

        # 降级：从 Storage 获取最小最大时间戳
        root_dir = self._resolve_root(table_id, fmt)
        category = resolve_table_category(root_dir, table_id, fmt)
        storage = StorageFactory.get_storage(
            storage_format=fmt,
            data_dir=str(root_dir),
            category=category,
            format_suffix=None,
        )
        min_ts, max_ts = storage.get_global_time_range(table_id)
        if min_ts == 0 and max_ts == 0:
            return ("", "")
        table_tz = resolve_table_timezone(meta, table_id=table_id)
        return (ts_to_iso(min_ts, display_tz=table_tz), ts_to_iso(max_ts, display_tz=table_tz))

    def get_timezone(self, table_id: str, format: str = "auto") -> str:
        """获取指定表在 metadata.json 中记录的市场时区（缺失时严格抛错）。"""
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        return resolve_table_timezone(meta, table_id=table_id)

    def get_optional_timezone(self, table_id: str, format: str = "auto") -> Optional[str]:
        """表存在于存储时严格解析其 metadata['timezone']（缺失仍抛 ValueError），表未落盘时返回 None。"""
        try:
            return self.get_timezone(table_id, format=format)
        except FileNotFoundError:
            return None

    def get_schema(self, table_id: str, format: str = "auto") -> Dict[str, str]:
        """
        获取指定表在元数据中的字段 Schema 映射字典 (列名 -> 类型名)
        用于辅助用户在 read_series / read_events 中传入 columns 参数精确定向过滤
        
        Args:
            table_id: 表 ID
            format: 存储格式 ('auto', 'parquet', 'csv')
            
        Returns:
            Dict[str, str]: 例如 {"symbol": "String", "timestamp": "Int64", "close": "Float64"}
        """
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        return meta.get("schema", {})

    def get_row_count(self, table_id: str, format: str = "auto") -> int:
        """
        获取指定表在物理存储中的总记录行数/条目数
        
        Args:
            table_id: 表 ID
            format: 存储格式 ('auto', 'parquet', 'csv')
            
        Returns:
            int: 物理记录总行数
        """
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        stats = meta.get("statistics", {})

        if "total_rows" in stats:
            return stats["total_rows"]

        # 降级从 Storage 实时极速统计
        category = resolve_table_category(root_dir, table_id, fmt)
        storage = StorageFactory.get_storage(
            storage_format=fmt,
            data_dir=str(root_dir),
            category=category,
            format_suffix=None,
        )
        return storage.get_total_rows(table_id)

    def get_attrs(self, table_id: str, format: str = "auto") -> Dict[str, Any]:
        """获取指定表在 metadata.json 中持久化的结构化 attrs 字典。"""
        fmt = self.determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        raw_attrs = meta.get("attrs")
        return dict(raw_attrs) if isinstance(raw_attrs, dict) else {}

    def find_tables(self, format: str = "auto", **attrs: Any) -> List[str]:
        """
        基于本地 metadata.json['attrs'] 按属性子集检索匹配的 table_id 列表。
        传入值为 None 的过滤键会被忽略；历史未持久化 attrs 的表不会命中非空属性查询。
        """
        fmt_norm = format.lower()
        if fmt_norm not in ("auto", "parquet", "csv"):
            raise ValueError(f"Unsupported format '{format}'. Must be 'auto', 'parquet', or 'csv'.")

        table_map = scan_mounted_tables(self.data_dir, self._mount_dirs)
        target_formats = {"parquet", "csv"} if fmt_norm == "auto" else {fmt_norm}
        matched: set[str] = set()

        for (table_id, fmt), (root_dir, _) in table_map.items():
            if fmt not in target_formats:
                continue
            meta = load_metadata(root_dir, table_id, fmt)
            meta_attrs = meta.get("attrs") if isinstance(meta.get("attrs"), dict) else {}
            if any(meta_attrs.get(k) != v for k, v in attrs.items() if v is not None):
                continue
            matched.add(table_id)

        return sorted(matched)

    def find_tables_missing_attrs(self, format: str = "auto") -> List[str]:
        """返回本地 metadata.json 缺失非空 'attrs' 字段的表 ID 列表（仅用于诊断提示）。"""
        fmt_norm = format.lower()
        target_formats = {"parquet", "csv"} if fmt_norm == "auto" else {fmt_norm}
        table_map = scan_mounted_tables(self.data_dir, self._mount_dirs)
        missing: set[str] = set()
        for (table_id, fmt), (root_dir, _) in table_map.items():
            if fmt not in target_formats:
                continue
            meta = load_metadata(root_dir, table_id, fmt)
            raw_attrs = meta.get("attrs")
            if not isinstance(raw_attrs, dict) or not raw_attrs:
                missing.add(table_id)
        return sorted(missing)

    def filter_tables_by_source(
        self,
        table_ids: Sequence[str],
        source: str,
        format: str = "auto",
    ) -> List[str]:
        """以 metadata.json['provider'] 为来源唯一事实来源过滤候选表；仅当 provider 为空（外部静态表）时读取 attrs['source']。"""
        fmt_norm = format.lower()
        if fmt_norm not in ("auto", "parquet", "csv"):
            raise ValueError(f"Unsupported format '{format}'. Must be 'auto', 'parquet', or 'csv'.")

        matched: List[str] = []
        for tid in table_ids:
            try:
                # format="auto" 时只核查最终将被读取的权威优先级格式，避免按 csv 准入却按 parquet 读取
                resolved_fmt = self.determine_format(tid, fmt_norm) if fmt_norm == "auto" else fmt_norm
                root_dir = self._resolve_root(tid, resolved_fmt)
                meta = load_metadata(root_dir, tid, resolved_fmt)
            except FileNotFoundError:
                continue
            if not meta:
                continue
            provider = meta.get("provider")
            if isinstance(provider, str) and provider.strip():
                if provider.strip() == source:
                    matched.append(tid)
                continue
            attrs = meta.get("attrs")
            if isinstance(attrs, dict) and attrs.get("source") == source:
                matched.append(tid)
        return matched


# 快捷导出的单例/包装函数
def list_series_tables(format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> List[str]:
    """列出本地所有【时间序列 (TimeSeries)】表 ID"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.list_series_tables(format=format)


def list_event_tables(format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> List[str]:
    """列出本地所有【时变事件 (events)】表 ID"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.list_event_tables(format=format)


def list_field_tables(format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> List[str]:
    """列出本地所有【非时变截面 (fields)】表 ID"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.list_field_tables(format=format)


def list_formats(table_id: str, data_dir: Optional[Union[str, Path]] = None) -> List[str]:
    """列出某表本地存在的所有存储格式"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.list_formats(table_id=table_id)


def list_symbols(table_id: str, format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> List[str]:
    """列出某表已下载的股票/指数代码列表"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.list_symbols(table_id=table_id, format=format)


def get_time_range(table_id: str, format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> Tuple[str, str]:
    """获取某表的起止 ISO 时间 tuple"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.get_time_range(table_id=table_id, format=format)


def get_schema(table_id: str, format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> Dict[str, str]:
    """获取某表字段名称及数据类型字典"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.get_schema(table_id=table_id, format=format)


def get_row_count(table_id: str, format: str = "auto", data_dir: Optional[Union[str, Path]] = None) -> int:
    """获取某表在物理存储中的总记录行数"""
    mr = MetadataReader(data_dir=data_dir)
    return mr.get_row_count(table_id=table_id, format=format)
