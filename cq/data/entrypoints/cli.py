"""
cqdata/entrypoints/cli.py

cqdata 终端命令行控制台主入口 (Typer CLI)。
集成数据同步 (sync)、服务启动 (serve)、交互向导 (wizard)、表探索 (tables) 与信息探查 (info)。
"""

import os
import sys
import threading
import webbrowser
import typer
import uvicorn
from typing import Dict, List, Optional
from pathlib import Path

import polars as pl
from cq.data.config import settings
from cq.data.config.loader import resolve_config_path
from cq.data.entrypoints.python_api import (
    sync as api_sync,
    write,
    list_tables,
    list_symbols,
    get_time_range,
    get_schema,
    get_row_count,
    list_sources
)

from cq.data.provider.tdx_downloader import download_and_extract as tdx_download_and_extract
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.wizard import start_wizard as run_wizard
from cq.data.logger import configure_logging


app = typer.Typer(
    help="CarrotQuant.Data (cqdata) - 本地金融数据同步与管理工具 CLI",
    add_completion=False
)

tdx_app = typer.Typer(help="通达信数据源专属操作命令")
app.add_typer(tdx_app, name="tdx")

from cq.data.living.cli import living_app
app.add_typer(living_app, name="living")


@app.command(name="sync")
def sync_cmd(
    tables: Optional[str] = typer.Option(None, "--tables", "-t", help="需要同步的表 ID，多表用逗号分隔；未指定时按配置文件 offline.sync 预设执行"),
    formats: str = typer.Option("parquet,csv", "--formats", "-f", help="落地方式，逗号分隔 (如 parquet,csv)"),
    start: Optional[str] = typer.Option(None, "--start", "-s", help="起始日期 (YYYY-MM-DD)"),
    end: Optional[str] = typer.Option(None, "--end", "-e", help="结束日期 (YYYY-MM-DD)"),
    force: bool = typer.Option(False, "--force", help="是否强制全量覆盖刷新水位线"),
    batch: Optional[int] = typer.Option(None, "--batch", help="批处理聚合长度 (默认 100)"),
    limit: Optional[int] = typer.Option(None, "--limit", help="限制同步的证券数量 (常用于测试)"),
    partition: Optional[str] = typer.Option(None, "--partition", "-p", help="指定 Parquet 分区策略：'year' (按年)、'month' (按月) 或 'auto' (自动推导)"),
    config: Optional[str] = typer.Option(None, "--config", "-c", help="加载指定 YAML 配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
):
    """
    触发全自动数据同步流程
    """
    resolved_config = resolve_config_path(config, required=False)
    if resolved_config:
        settings.configure(resolved_config)

    configure_logging(service="sync", logs=settings.logs, broadcaster=False)

    if tables and tables.strip():
        table_list = [t.strip() for t in tables.split(",") if t.strip()]
        format_list = [f.strip() for f in formats.split(",") if f.strip()]
        api_sync(
            table_ids=table_list,
            formats=format_list,
            start_date=start,
            end_date=end,
            force_refresh=force,
            batch_size=batch,
            symbol_limit=limit,
            partition=partition,
            provider_kwargs={},
        )
        return

    configured_jobs = [job for job in settings.config.sync if job.enabled]
    if not configured_jobs:
        raise typer.BadParameter(
            "未指定 --tables 且配置文件 offline.sync 中无已启用的预设任务",
            param_hint="--tables",
        )

    for job in configured_jobs:
        api_sync(
            table_ids=[job.table],
            formats=job.formats,
            start_date=start,
            end_date=end,
            force_refresh=force,
            batch_size=batch if batch is not None else job.batch_size,
            symbol_limit=limit,
            partition=partition if partition is not None else job.partition,
            provider_kwargs={},
        )


@app.command(name="server")
def server_cmd(
    host: str = typer.Option("0.0.0.0", "--host", "-h", help="监听地址"),
    port: int = typer.Option(8888, "--port", "-p", help="监听端口"),
    reload: bool = typer.Option(False, "--reload", help="是否开启热重载"),
    open_browser: bool = typer.Option(False, "--open", "-o", help="服务启动后自动调起系统默认浏览器访问 Web 终端"),
    config: Optional[str] = typer.Option(None, "--config", "-c", help="加载指定 YAML 配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
):
    """
    启动 FastAPI REST API HTTP 服务与 React Web 终端 (例如 cqdata server -p 8888 --open)
    """

    if config:
        os.environ["CQDATA_CONFIG"] = str(Path(config).resolve())
        settings.configure(config)
    configure_logging(service="server", logs=settings.logs, broadcaster=True)

    if open_browser:
        display_host = "localhost" if host in ("0.0.0.0", "127.0.0.1") else host
        url = f"http://{display_host}:{port}"
        typer.echo(f"[+] 正在准备自动唤醒默认浏览器打开 Web 终端: {url}")
        threading.Timer(1.2, lambda: webbrowser.open(url)).start()

    typer.echo(f"[+] Starting cqdata REST API server on http://{host}:{port} (data_dir: {settings.data_dir})")
    uvicorn.run("cq.data.entrypoints.rest_api:app", host=host, port=port, reload=reload)



@app.command(name="wizard")
def wizard_cmd():
    """
    启动终端交互式同步向导
    """
    run_wizard()


@app.command(name="tables")
def tables_cmd(
    format: str = typer.Option("auto", "--format", "-f", help="指定物理存储格式 (auto, parquet, csv)"),
    config: Optional[str] = typer.Option(None, "--config", "-c", help="加载指定 YAML 配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
):
    """
    查看本地已存储的所有数据表列表
    """
    if config:
        settings.configure(config)
    all_tables = list_tables(format=format)
    series_tables = [t["table_id"] for t in all_tables if t["category"] == "timeseries"]
    event_tables = [t["table_id"] for t in all_tables if t["category"] == "events"]
    field_tables = [t["table_id"] for t in all_tables if t["category"] == "fields"]

    typer.echo("==================== 本地数据表概览 ====================")
    typer.echo("【时间序列 (TimeSeries) 表】:")
    if not series_tables:
        typer.echo("  (暂无时序表)")
    else:
        for t in series_tables:
            typer.echo(f"  - {t}")

    typer.echo("\n【时变事件 (Events) 表】:")
    if not event_tables:
        typer.echo("  (暂无事件表)")
    else:
        for t in event_tables:
            typer.echo(f"  - {t}")

    typer.echo("\n【非时变截面 (Fields) 表】:")
    if not field_tables:
        typer.echo("  (暂无截面表)")
    else:
        for t in field_tables:
            typer.echo(f"  - {t}")
    typer.echo("==========================================================")


@app.command(name="sources")
def sources_cmd():
    """
    列出系统当前所有已注册/可用数据源驱动及其支持的数据表
    """
    from cq.data.provider.provider_manager import ProviderManager

    sources = list_sources()

    typer.echo("==================== 系统可用数据源 ====================")
    for src in sources:
        src_spec = ProviderManager.get_source_spec(src)
        supported_tables = [s.table_id for s in ProviderManager.list_table_specs(source=src)]
        label = f"{src} ({src_spec.name})" if src_spec and src_spec.name and src_spec.name != src else src
        typer.echo(f"【数据源: {label}】(支持 {len(supported_tables)} 张表):")
        if src_spec and src_spec.description:
            typer.echo(f"  说明: {src_spec.description}")
        for t in supported_tables:
            typer.echo(f"  - {t}")
        typer.echo("")
    typer.echo("==========================================================")



@app.command(name="info")
def info_cmd(
    table_id: str = typer.Argument(..., help="数据表 ID (如 ashare.kline.1d.raw.baostock)"),
    format: str = typer.Option("auto", "--format", "-f", help="指定物理存储格式"),
    config: Optional[str] = typer.Option(None, "--config", "-c", help="加载指定 YAML 配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
):
    """
    查看某数据表的详细元数据与物理统计信息
    """
    if config:
        settings.configure(config)
    try:
        symbols = list_symbols(table_id, format=format)
        start_dt, end_dt = get_time_range(table_id, format=format)
        schema = get_schema(table_id, format=format)
        rows = get_row_count(table_id, format=format)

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


@tdx_app.command(name="download")
def tdx_download_cmd(
    vipdoc: str = typer.Option(r"C:\new_tdx\vipdoc", "--vipdoc", "-v", help="vipdoc 目录路径")
):
    """
    下载通达信日线 ZIP 包并解压 lday 数据到本地 vipdoc 目录
    """
    vipdoc_path = Path(vipdoc)
    tdx_download_and_extract(vipdoc_path)


metadata_app = typer.Typer(help="本地表元数据管理工具")
app.add_typer(metadata_app, name="metadata")


@metadata_app.command(name="generate")
def metadata_generate_cmd(
    table_dir: str = typer.Argument(..., help="目标数据表目录路径"),
    category: str = typer.Option(..., "--category", "-c", help="显式指定表类别 ('timeseries' | 'events' | 'fields')"),
    table_id: Optional[str] = typer.Option(None, "--table-id", "-t", help="表 ID (默认从目录名推导)"),
    provider: Optional[str] = typer.Option(None, "--provider", "-p", help="数据源驱动标识 (默认 null 表示静态/外部表)"),
    market: Optional[str] = typer.Option(None, "--market", help="数据集所属市场维度属性 (如 ashare, aetf, us, crypto)"),
    domain: Optional[str] = typer.Option(None, "--domain", help="数据集所属业务域属性 (如 kline, adj_factor, concept)"),
    freq: Optional[str] = typer.Option(None, "--freq", help="K线频率维度属性 (如 1d, 5m, 1m)"),
    adj: Optional[str] = typer.Option(None, "--adj", help="复权维度属性 (如 raw, adj)"),
    attr: Optional[List[str]] = typer.Option(None, "--attr", help="额外自定义属性键值对 (格式 key=value，可多次传入)"),
):
    """
    为外部或本地已落盘的数据表目录显式生成 metadata.json。
    """
    attrs: Dict[str, str] = {}
    for k, v in (("market", market), ("domain", domain), ("freq", freq), ("adj", adj)):
        if v is not None and v.strip():
            attrs[k] = v.strip()
    if attr:
        for item in attr:
            if "=" not in item:
                typer.echo(f"[!] 错误: --attr 格式必须为 key=value，收到: {item!r}", err=True)
                raise typer.Exit(code=1)
            k, v = item.split("=", 1)
            k, v = k.strip(), v.strip()
            if not k or not v:
                typer.echo(f"[!] 错误: --attr 键和值不能为空，收到: {item!r}", err=True)
                raise typer.Exit(code=1)
            attrs[k] = v

    try:
        meta = MetadataManager.generate(
            table_dir,
            category=category,
            table_id=table_id,
            provider=provider,
            attrs=attrs or None,
        )
    except (ValueError, FileNotFoundError) as exc:
        typer.echo(f"[!] 错误: {exc}", err=True)
        raise typer.Exit(code=1)

    typer.echo(
        f"[+] 已生成 metadata.json: table_id={meta['table_id']}, format={meta['format']}, "
        f"category={meta['category']}, provider={meta['provider']}, rows={meta['statistics'].get('total_rows', 0)}"
    )


if __name__ == "__main__":
    app()

