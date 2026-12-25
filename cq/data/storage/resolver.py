"""
cq/data/storage/resolver.py

存储层路径解析、表目录扫描、物理布局探测与数据文件发现纯函数模块（零上层业务依赖）。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

from cq.data.logger import get_logger
from cq.data.utils.time_utils import DEFAULT_TIMEZONE, date_bounds_to_utc_ymds

logger = get_logger(__name__)

_VALID_HIVE_PARTITIONS = frozenset({"day", "month", "year"})


def is_hidden_or_temp(path: Path, root: Path) -> bool:
    """判断路径是否位于隐藏/暂存目录 (`.`/`_` 开头) 或为临时文件 (`.tmp`)。"""
    if path.name.endswith(".tmp"):
        return True
    try:
        rel_parts = path.relative_to(root).parts
    except ValueError:
        rel_parts = path.parts
    return any(part.startswith((".", "_")) for part in rel_parts)


def has_data_files(
    table_dir: Path,
    fmt: str,
    *,
    flat_only: bool = False,
) -> bool:
    """短路探测表目录下是否存在至少一个正式落盘的数据文件（避免全树遍历排序）。"""
    if not table_dir.exists():
        return False
    ext = fmt.lower().lstrip(".")
    pattern = f"*.{ext}" if flat_only else f"**/*.{ext}"
    return any(
        p.is_file() and not is_hidden_or_temp(p, table_dir)
        for p in table_dir.glob(pattern)
    )


def resolve_data_files(
    table_dir: Path,
    fmt: str,
    *,
    flat_only: bool = False,
) -> list[Path]:
    """扫描表目录下所有正式落盘的数据文件（按扩展名匹配，排除 .staging/.tmp 等临时文件）。"""
    if not table_dir.exists():
        return []
    ext = fmt.lower().lstrip(".")
    pattern = f"*.{ext}" if flat_only else f"**/*.{ext}"
    return sorted(
        p for p in table_dir.glob(pattern)
        if p.is_file() and not is_hidden_or_temp(p, table_dir)
    )


def _infer_dir_identity(table_dir: Path) -> Optional[Tuple[str, str]]:
    """
    识别单个表目录的 (table_id, format)：
    1. 优先读取 metadata.json 中的 table_id 与 format（外层目录名可完全解耦）；
    2. 无完整元数据时仅根据目录内实际存在的数据文件扩展名 (.parquet/.csv) 判定格式。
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

    if resolve_data_files(table_dir, "parquet"):
        return (resolved_tid, "parquet")
    if resolve_data_files(table_dir, "csv"):
        return (resolved_tid, "csv")
    return None


def scan_table_dirs(
    base_dir: Path | str,
    *,
    require_metadata: bool = False,
) -> Dict[Tuple[str, str], Path]:
    """
    扫描 base_dir 下所有非隐藏表目录，返回 {(table_id, format): table_dir}。
    若同一 (table_id, format) 存在多个物理目录，记录警告并优先选用首个目录。
    当 require_metadata=True (用于只读挂载目录) 时，缺失 metadata.json 的目录将记录警告并跳过。
    """
    base = Path(base_dir)
    if not base.is_dir():
        return {}

    grouped: Dict[Tuple[str, str], list[Path]] = {}
    for entry in sorted(base.iterdir(), key=lambda p: p.name):
        if is_hidden_or_temp(entry, base) or not entry.is_dir():
            continue
        if require_metadata and not (entry / "metadata.json").is_file():
            logger.warning(f"[Mounts] 跳过未包含 metadata.json 的外部目录: {entry}")
            continue
        ident = _infer_dir_identity(entry)
        if ident is None:
            continue
        grouped.setdefault(ident, []).append(entry)

    duplicates = {k: v for k, v in grouped.items() if len(v) > 1}
    if duplicates:
        for (tid, fmt), paths in sorted(duplicates.items()):
            logger.warning(
                f"[Storage] 发现重复的表目录 {tid} ({fmt})，将优先使用首个目录 {paths[0]}，忽略: {[str(p) for p in paths[1:]]}"
            )

    return {k: v[0] for k, v in grouped.items()}


def _iter_unique_mount_dirs(primary: Optional[Path], mount_dirs: Iterable[Path | str]) -> Iterable[Path]:
    """遍历挂载目录并按规范化绝对路径去重，自动跳过与主库或前序目录重复的路径。"""
    seen = {primary.resolve()} if primary is not None else set()
    for mdir in mount_dirs:
        mpath = Path(mdir)
        resolved = mpath.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        yield mpath


def scan_mounted_tables(
    primary_dir: Optional[Path | str],
    mount_dirs: Iterable[Path | str] = (),
) -> Dict[Tuple[str, str], Tuple[Path, Path]]:
    """
    合并扫描主库目录与只读挂载目录，返回 {(table_id, format): (root_base_dir, table_dir)}。
    当 primary_dir 为 None 或空字符串时仅扫描 mount_dirs（纯只读模式不隐式回退本地目录）。
    """
    primary = Path(primary_dir) if primary_dir else None
    result: Dict[Tuple[str, str], Tuple[Path, Path]] = (
        {k: (primary, v) for k, v in scan_table_dirs(primary).items()}
        if primary is not None
        else {}
    )
    for mpath in _iter_unique_mount_dirs(primary, mount_dirs):
        for k, tdir in scan_table_dirs(mpath, require_metadata=True).items():
            if k in result:
                logger.warning(
                    f"[Mounts] 表 {k[0]} ({k[1]}) 在 {tdir} 与已有目录 {result[k][1]} 重复，将优先使用已有目录 {result[k][1]}"
                )
                continue
            result[k] = (mpath, tdir)
    return result


def resolve_table_root(
    primary_dir: Optional[Path | str],
    mount_dirs: Iterable[Path | str],
    table_id: str,
    fmt: str,
) -> Path:
    """解析 (table_id, fmt) 所属的数据根目录（主库优先，其次挂载目录）。"""
    fmt_lower = fmt.lower()
    primary = Path(primary_dir) if primary_dir else None
    if primary is not None and (table_id, fmt_lower) in scan_table_dirs(primary):
        return primary
    first_mount: Optional[Path] = None
    for mpath in _iter_unique_mount_dirs(primary, mount_dirs):
        if first_mount is None:
            first_mount = mpath
        if (table_id, fmt_lower) in scan_table_dirs(mpath, require_metadata=True):
            return mpath
    if primary is not None:
        return primary
    if first_mount is not None:
        return first_mount
    raise FileNotFoundError(f"表 {table_id} ({fmt}) 未找到，且未配置 data_dir 或 mounts")


def detect_mounted_table_format(
    primary_dir: Optional[Path | str],
    mount_dirs: Iterable[Path | str],
    table_id: str,
    requested_format: str = "auto",
) -> str:
    """在主库与只读挂载目录中确定指定表的实际存储格式。"""
    table_map = scan_mounted_tables(primary_dir, mount_dirs)
    req = requested_format.lower()
    if req != "auto":
        if (table_id, req) in table_map:
            return req
        return req

    if (table_id, "parquet") in table_map:
        return "parquet"
    if (table_id, "csv") in table_map:
        return "csv"
    return "parquet"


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


def detect_table_format(base_dir: Path, table_id: str, requested_format: str = "auto") -> str:
    """确定指定表在磁盘上的实际存储格式（auto 时优先 parquet，其次 csv；重复表直接抛错）。"""
    table_map = scan_table_dirs(base_dir)
    if requested_format != "auto":
        return requested_format.lower()

    for fmt in ("parquet", "csv"):
        if (table_id, fmt) in table_map:
            return fmt
    return "parquet"


def detect_table_layout(
    table_dir: Path,
    fmt: str = "parquet",
    metadata: Optional[Dict[str, Any]] = None,
) -> Tuple[str, Optional[str]]:
    """
    统一物理探测指定格式表的布局与分区粒度：
    返回 ``(layout, partition)``：
    - 平铺表：``("flat", "none")``
    - 已有 Hive 目录或元数据声明：``("hive", "day" | "month" | "year")``
    - 盘上尚无数据且未声明：``("hive", None)``
    """
    ext = fmt.lower().lstrip(".")
    if (
        (metadata and (metadata.get("layout") == "flat" or metadata.get("category") == "fields"))
        or bool(resolve_data_files(table_dir, ext, flat_only=True))
    ):
        return ("flat", "none")

    meta_partition = metadata.get("partition") if metadata else None
    if isinstance(meta_partition, str) and meta_partition in _VALID_HIVE_PARTITIONS:
        return ("hive", meta_partition)

    if any(table_dir.glob("year=*/month=*/day=*")):
        return ("hive", "day")
    if any(table_dir.glob("year=*/month=*")):
        return ("hive", "month")
    if any(table_dir.glob(f"year=*/*.{ext}")) or any(table_dir.glob("year=*")):
        return ("hive", "year")

    return ("hive", None)


def detect_parquet_layout(
    table_dir: Path,
    metadata: Optional[Dict[str, Any]] = None,
) -> Tuple[str, Optional[str]]:
    """物理探测 Parquet 表的布局与分区粒度。"""
    return detect_table_layout(table_dir, "parquet", metadata=metadata)


def resolve_scan_source(
    table_dir: Path,
    fmt: str = "parquet",
    metadata: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """根据物理布局返回供 Polars 扫描使用的文件路径或 Hive 扩展名通配 Pattern。"""
    if not table_dir.exists():
        return None

    ext = fmt.lower().lstrip(".")
    layout, partition = detect_table_layout(table_dir, ext, metadata=metadata)
    if layout == "flat":
        flat_files = resolve_data_files(table_dir, ext, flat_only=True)
        if not flat_files:
            return None
        return str(flat_files[0]) if len(flat_files) == 1 else str(table_dir / f"*.{ext}")
    if partition == "day":
        return str(table_dir / "year=*" / "month=*" / "day=*" / f"*.{ext}")
    if partition == "month":
        return str(table_dir / "year=*" / "month=*" / f"*.{ext}")
    return str(table_dir / "year=*" / f"*.{ext}")


def _extract_partition_key(path: Path, table_dir: Path, depth: int) -> Optional[Tuple[int, ...]]:
    """从 Hive 路径中提取前 depth 级 (year[, month[, day]]) 整数键，任意层级不合规返回 None。"""
    try:
        parts = path.relative_to(table_dir).parts
    except ValueError:
        return None
    if len(parts) < depth + 1:
        return None
    prefixes = ("year=", "month=", "day=")
    key: List[int] = []
    for idx in range(depth):
        part = parts[idx]
        if not part.startswith(prefixes[idx]):
            return None
        try:
            key.append(int(part[len(prefixes[idx]) :]))
        except ValueError:
            return None
    return tuple(key)


def resolve_parquet_scan_source(
    table_dir: Path,
    metadata: Optional[Dict[str, Any]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    tz: str = DEFAULT_TIMEZONE,
) -> Optional[Union[str, List[str]]]:
    """
    根据物理布局返回供 Polars ``scan_parquet`` 使用的文件路径、Hive 通配 Pattern 或剪枝后的文件列表。
    当传入 start_date/end_date 且表为 Hive 分区（year / month / day）时，自动按分区目录执行物理剪枝。
    """
    pattern_or_file = resolve_scan_source(table_dir, "parquet", metadata=metadata)
    if pattern_or_file is None or (start_date is None and end_date is None):
        return pattern_or_file

    s_ymd, e_ymd = date_bounds_to_utc_ymds(start_date, end_date, source_tz=tz)

    layout, partition = detect_table_layout(table_dir, "parquet", metadata=metadata)
    if layout != "hive" or partition not in _VALID_HIVE_PARTITIONS:
        return pattern_or_file

    depth = {"year": 1, "month": 2, "day": 3}[partition]
    s_key = s_ymd[:depth] if s_ymd is not None else None
    e_key = e_ymd[:depth] if e_ymd is not None else None

    all_files = resolve_data_files(table_dir, "parquet")
    if not all_files:
        return []

    matched: List[str] = []
    for fp in all_files:
        p_key = _extract_partition_key(fp, table_dir, depth)
        if p_key is None:
            matched.append(str(fp))
            continue
        if s_key is not None and p_key < s_key:
            continue
        if e_key is not None and p_key > e_key:
            continue
        matched.append(str(fp))
    return matched
