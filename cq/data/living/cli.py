"""
cq/data/living/cli.py

Living 模块 Typer 命令行控制台接口定义。
支持 run, probe, status 等子命令。
"""

import asyncio
from typing import Optional, Union

import typer

from cq.data.config import settings
from cq.data.config.app import AppConfig
from cq.data.config.loader import resolve_config_path
from cq.data.config.living import LivingConfig
from cq.data.config.models import ProxyConfig
from cq.data.logger import configure_logging
from cq.data.service.metadata_reader import MetadataReader
from cq.data.utils.deps import require_extra

living_app = typer.Typer(
    help="Living 实时行情数据服务命令组",
    add_completion=False,
)


def _resolve_living_config_path(config: Optional[str]) -> str:
    """解析 Living 配置文件路径：显式 --config > 环境变量 CQDATA_CONFIG（禁止隐式回退默认路径）。"""
    try:
        resolved = resolve_config_path(config, required=True)
        assert resolved is not None
        return resolved
    except ValueError as exc:
        raise typer.BadParameter(
            "未指定 Living 配置文件，请通过 --config / -c 或环境变量 CQDATA_CONFIG 显式指定",
            param_hint="--config",
        ) from exc


async def _serve_living(
    cfg: Union[AppConfig, LivingConfig],
    *,
    stream_filter: Optional[str] = None,
    proxy_config: Optional[ProxyConfig] = None,
) -> None:
    """构建 LivingRuntime 与纯 WebSocket 网关并阻塞运行直至收到退出信号。"""
    from cq.data.living.runtime import LivingRuntime
    from cq.data.living.server import LivingWSServer

    living_cfg = cfg.living if isinstance(cfg, AppConfig) else cfg
    runtime = LivingRuntime(
        cfg,
        stream_filter=stream_filter,
        proxy_config=proxy_config,
    )
    server = LivingWSServer(runtime, living_cfg.server)
    await server.serve_forever()


async def _probe_streams(
    cfg: Union[AppConfig, LivingConfig],
    *,
    stream_filter: Optional[str] = None,
    proxy_config: Optional[ProxyConfig] = None,
) -> bool:
    """逐流逐源执行真实网络连通性与单包格式探针，返回是否全部健康。"""
    from cq.data.living.provider import LivingProviderRegistry, ProbeResult

    living_cfg = cfg.living if isinstance(cfg, AppConfig) else cfg
    resolved_proxy = (cfg.proxy if isinstance(cfg, AppConfig) else None) if proxy_config is None else proxy_config
    all_ok = True
    matched = [s for s in living_cfg.streams if stream_filter is None or s.table == stream_filter or s.name == stream_filter]
    if stream_filter is not None and not matched:
        raise typer.BadParameter(f"未在配置中找到匹配的数据流: {stream_filter}", param_hint="--stream")

    for s in matched:
        typer.echo(f"--- 数据流 [{s.table}] ---")
        for p in s.sources:
            try:
                create_kwargs = {"proxy_config": resolved_proxy} if resolved_proxy is not None else {}
                provider = LivingProviderRegistry.create(p, table=s.table, **create_kwargs)
                async with provider:
                    res: ProbeResult = await provider.probe()
            except Exception as exc:
                res = ProbeResult(
                    ok=False,
                    latency_ms=0.0,
                    provider=p.name,
                    table=s.table,
                    sample_count=0,
                    error=str(exc),
                )

            if res.ok:
                typer.secho(
                    f"  [OK]   {res.provider:<14} 优先级: {p.priority:<2} "
                    f"延迟: {res.latency_ms:>6.1f}ms 样本数: {res.sample_count}",
                    fg=typer.colors.GREEN,
                )
            else:
                all_ok = False
                typer.secho(
                    f"  [FAIL] {res.provider:<14} 优先级: {p.priority:<2} "
                    f"延迟: {res.latency_ms:>6.1f}ms 错误: {res.error or 'unknown'}",
                    fg=typer.colors.RED,
                )
    return all_ok


@living_app.command(name="run")
def run_cmd(
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (YAML/JSON；未指定时读环境变量 CQDATA_CONFIG)"),
    stream: Optional[str] = typer.Option(None, "--stream", "-s", help="指定运行的数据流表名或别名 (默认启动所有流)"),
):
    """
    前台启动 Living 实时行情采集与 WebSocket 广播守护进程
    """
    require_extra("living", feature="cqdata living run")
    resolved_config = _resolve_living_config_path(config)
    settings.load_from_file(resolved_config)
    cfg = settings.living
    resolved_storage_enabled = cfg.storage.enabled
    resolved_data_dir = cfg.storage.dir or settings.offline.storage.dir
    configure_logging(service="living", logs=settings.logs, broadcaster=True)

    active_streams = [s for s in cfg.streams if stream is None or s.table == stream or s.name == stream]
    active_events = [e for e in cfg.events if stream is None or e.table == stream or e.name == stream]
    active_fields = [f for f in cfg.fields if stream is None or f.table == stream or f.name == stream]
    active_timeseries = [t for t in cfg.timeseries if stream is None or t.table == stream or t.name == stream]
    if stream is not None and not (
        active_streams or active_events or active_fields or active_timeseries
    ):
        raise typer.BadParameter(f"未在配置中找到匹配的数据流或每日表: {stream}", param_hint="--stream")

    typer.secho("[*] 正在初始化 CarrotQuant Living 实时服务...", fg=typer.colors.CYAN)
    typer.echo(f"[*] 配置文件: {resolved_config}")
    typer.echo(f"[*] WebSocket 实时协议端点: {cfg.server.ws}")
    typer.echo(f"[*] 接入鉴权: {'已启用 Token 校验' if cfg.server.token else '未启用 (仅本机调试推荐)'}")
    typer.echo(
        f"[*] 数据持久化: {'已启用 -> ' + resolved_data_dir if resolved_storage_enabled else '已禁用'}"
    )
    typer.secho(
        f"[*] 激活数据流: {len(active_streams)}, 每日事件: {len(active_events)}, "
        f"每日维度表: {len(active_fields)}, 每日时序表: {len(active_timeseries)}",
        fg=typer.colors.GREEN,
    )
    for s in active_streams:
        typer.echo(
            f"    - [stream]     {s.table} (轮询周期: {s.interval}, 推送窗口: {s.push_window}, 驱动源: {len(s.sources)})"
        )
    for e in active_events:
        typer.echo(f"    - [event]      {e.table} (定时: {e.update_at}, 重试: {e.retry_interval})")
    for f in active_fields:
        typer.echo(f"    - [field]      {f.table} (定时: {f.update_at}, 重试: {f.retry_interval})")
    for t in active_timeseries:
        typer.echo(f"    - [timeseries] {t.table} (定时: {t.update_at}, 重试: {t.retry_interval})")

    try:
        asyncio.run(
            _serve_living(
                settings.app,
                stream_filter=stream,
            )
        )
    except KeyboardInterrupt:
        typer.secho("\n[*] 收到中断信号，CarrotQuant Living 服务已停止。", fg=typer.colors.YELLOW)


@living_app.command(name="probe")
def probe_cmd(
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
    stream: Optional[str] = typer.Option(None, "--stream", "-s", help="指定测试的数据流表名或别名"),
):
    """
    执行各数据源的网络连通性、单包响应延迟与数据格式健康检查
    """
    require_extra("living", feature="cqdata living probe")
    resolved_config = _resolve_living_config_path(config)
    settings.load_from_file(resolved_config)
    typer.secho("[*] 启动数据源探针健康检测...", fg=typer.colors.CYAN)
    all_ok = asyncio.run(_probe_streams(settings.app, stream_filter=stream))
    if not all_ok:
        raise typer.Exit(code=1)


@living_app.command(name="status")
def status_cmd(
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (未指定时读环境变量 CQDATA_CONFIG)"),
):
    """
    查看 Living 守护服务配置状态、启用通道与本地实时表水位线
    """
    resolved_config = _resolve_living_config_path(config)
    settings.load_from_file(resolved_config)
    cfg = settings.living
    resolved_data_dir = cfg.storage.dir or settings.offline.storage.dir
    typer.echo("==================== Living 服务状态摘要 ====================")
    typer.echo(f"Living 服务配置地址: {cfg.server.ws}")
    typer.echo(f"存储目录 (storage.dir): {resolved_data_dir} (enabled={cfg.storage.enabled})")
    typer.echo(f"日志目录 (logs.dir): {settings.logs.dir}")
    typer.echo(f"已定义数据流数: {len(cfg.streams)}")
    typer.echo(f"已定义事件表数: {len(cfg.events)}")
    typer.echo(f"已定义维度表数: {len(cfg.fields)}")
    typer.echo(f"已定义时序表数: {len(cfg.timeseries)}")

    reader = MetadataReader(data_dir=resolved_data_dir, mount_dirs=[])
    local_tables = set(
        reader.list_series_tables(format="parquet")
        + reader.list_event_tables(format="parquet")
        + reader.list_field_tables(format="parquet")
    )

    sections = (
        ("streams", cfg.streams),
        ("events", cfg.events),
        ("fields", cfg.fields),
        ("timeseries", cfg.timeseries),
    )
    for title, items in sections:
        typer.echo(f"\n【{title}】:")
        if not items:
            typer.echo("  (未配置)")
            continue
        for item in items:
            srcs = [s.name for s in item.sources]
            if item.table in local_tables:
                try:
                    rows = reader.get_row_count(item.table, format="parquet")
                    start_dt, end_dt = reader.get_time_range(item.table, format="parquet")
                    span = f"{start_dt[:10]} ~ {end_dt[:10]}" if start_dt and end_dt else "N/A"
                    typer.echo(f"  - {item.table:<24} sources={srcs} | rows={rows:,} range={span}")
                    continue
                except Exception:
                    pass
            typer.echo(f"  - {item.table:<24} sources={srcs} | (尚未落盘)")
    typer.echo("=============================================================")
