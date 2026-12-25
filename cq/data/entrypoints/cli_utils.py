"""CLI 共享表元信息格式化与输出辅助函数。"""

from __future__ import annotations

from typing import List, Optional

import typer

from cq.data.config import settings
from cq.data.service.metadata_reader import MetadataReader


def _create_reader(
    data_dir: Optional[str] = None,
    mount_dirs: Optional[List[str]] = None,
) -> MetadataReader:
    return MetadataReader(data_dir=data_dir, mount_dirs=mount_dirs)


def echo_tables_overview(
    title: str,
    *,
    format: str = "auto",
    data_dir: Optional[str] = None,
    mount_dirs: Optional[List[str]] = None,
    header_lines: Optional[List[str]] = None,
) -> None:
    """按模态分类打印本地数据表概览（含行数与时间范围）。"""
    reader = _create_reader(data_dir=data_dir, mount_dirs=mount_dirs)
    by_cat = {
        "timeseries": reader.list_series_tables(format=format),
        "events": reader.list_event_tables(format=format),
        "fields": reader.list_field_tables(format=format),
    }

    typer.echo(f"==================== {title} ====================")
    for line in header_lines or ():
        typer.echo(line)

    labels = (
        ("timeseries", "【时间序列 (TimeSeries) 表】", "  (暂无时序表)"),
        ("events", "【时变事件 (Events) 表】", "  (暂无事件表)"),
        ("fields", "【非时变截面 (Fields) 表】", "  (暂无截面表)"),
    )
    for cat, cat_title, empty_msg in labels:
        typer.echo(f"\n{cat_title}:")
        tids = by_cat[cat]
        if not tids:
            typer.echo(empty_msg)
            continue
        for tid in tids:
            try:
                rows = reader.get_row_count(tid, format=format)
                start_dt, end_dt = reader.get_time_range(tid, format=format)
                span = f"{start_dt[:10]} ~ {end_dt[:10]}" if start_dt and end_dt else "N/A"
                typer.echo(f"  - {tid:<32} rows={rows:<10,} range={span}")
            except Exception as exc:
                typer.echo(f"  - {tid:<32} [ERROR: {exc}]")
    typer.echo("=" * (42 + len(title)))


def echo_table_info(
    table_id: str,
    *,
    format: str = "auto",
    data_dir: Optional[str] = None,
    mount_dirs: Optional[List[str]] = None,
) -> None:
    """查询并打印指定数据表的行数、代码数、时间范围与 Schema。"""
    reader = _create_reader(data_dir=data_dir, mount_dirs=mount_dirs)

    try:
        symbols = reader.list_symbols(table_id, format=format)
        start_dt, end_dt = reader.get_time_range(table_id, format=format)
        schema = reader.get_schema(table_id, format=format)
        rows = reader.get_row_count(table_id, format=format)

        typer.echo(f"==================== 表元数据: {table_id} ====================")
        typer.echo(f"记录总行数 (Total Rows): {rows:,}")
        typer.echo(f"代码总数量 (Symbol Count): {len(symbols):,}")
        typer.echo(f"时间跨度 (Time Range): {start_dt or 'N/A'} ~ {end_dt or 'N/A'}")
        typer.echo("\n【字段列定义 (Schema)】:")
        for col_name, dtype in schema.items():
            typer.echo(f"  - {col_name:<20} : {dtype}")

        if symbols:
            preview_syms = symbols[:5]
            typer.echo(f"\n【代码示例 (前5个)】: {', '.join(preview_syms)}{' ...' if len(symbols) > 5 else ''}")
        typer.echo("================================================================")
    except Exception as e:
        typer.echo(f"[!] Error fetching info for '{table_id}': {e}", err=True)
