"""
cq/data/living/cli.py

Living 模块 Typer 命令行控制台接口定义。
支持 run, probe, status 等子命令。
"""

import asyncio
import os
from typing import Optional

import typer

from cq.data.config import settings
from cq.data.living.config.models import LivingConfig, ServerConfig, StorageConfig, load_living_config
from cq.data.living.provider import LivingProviderRegistry, ProbeResult
from cq.data.living.runtime import LivingRuntime
from cq.data.living.server import LivingWSServer
from cq.data.utils.logger_utils import setup_logger

living_app = typer.Typer(
    help="Living 实时行情数据服务命令组",
    add_completion=False,
)


def _resolve_living_config_path(config: Optional[str]) -> str:
    """解析 Living 配置文件路径：显式 --config > 环境变量 CQDATA_LIVING_CONFIG > 默认 config/living.yaml。"""
    if config is not None and config.strip():
        return config.strip()
    env_cfg = os.getenv("CQDATA_LIVING_CONFIG")
    if env_cfg and env_cfg.strip():
        return env_cfg.strip()
    return "config/living.yaml"


async def _serve_living(
    cfg: LivingConfig,
    *,
    stream_filter: Optional[str] = None,
) -> None:
    """构建 LivingRuntime 与纯 WebSocket 网关并阻塞运行直至收到退出信号。"""
    runtime = LivingRuntime(
        cfg,
        stream_filter=stream_filter,
    )
    server = LivingWSServer(runtime, cfg.server)
    await server.serve_forever()


async def _probe_streams(
    cfg: LivingConfig,
    *,
    stream_filter: Optional[str] = None,
) -> bool:
    """逐流逐源执行真实网络连通性与单包格式探针，返回是否全部健康。"""
    all_ok = True
    matched = [s for s in cfg.streams if stream_filter is None or s.table == stream_filter or s.name == stream_filter]
    if stream_filter is not None and not matched:
        raise typer.BadParameter(f"未在配置中找到匹配的数据流: {stream_filter}", param_hint="--stream")

    for s in matched:
        typer.echo(f"--- 数据流 [{s.table}] ---")
        for p in s.providers:
            try:
                provider = LivingProviderRegistry.create(p, table=s.table)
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
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (YAML/JSON；未指定时读 CQDATA_LIVING_CONFIG 或 config/living.yaml)"),
    root: Optional[str] = typer.Option(None, "--root", "-r", help="运行时基准根目录 (重定向所有相对数据/缓存/日志路径)"),
    stream: Optional[str] = typer.Option(None, "--stream", "-s", help="指定运行的数据流表名或别名 (默认启动所有流)"),
    ws: Optional[str] = typer.Option(None, "--ws", help="覆盖 WebSocket 监听地址 (如 ws://0.0.0.0:8765/ws)"),
    token: Optional[str] = typer.Option(None, "--token", help="覆盖 WebSocket 鉴权令牌"),
    log_dir: Optional[str] = typer.Option(None, "--log-dir", help="日志持久化落盘目录"),
    log_level: Optional[str] = typer.Option(None, "--log-level", help="日志输出级别 (INFO/DEBUG/WARNING/ERROR)"),
    data_dir: Optional[str] = typer.Option(None, "--data-dir", help="数据持久化根目录 (覆盖 living.storage.dir)"),
    no_storage: bool = typer.Option(False, "--no-storage", help="禁用实时行情与定时表 Parquet 持久化落盘"),
):
    """
    前台启动 Living 实时行情采集与 WebSocket 广播守护进程
    """
    resolved_config = _resolve_living_config_path(config)
    cfg = load_living_config(resolved_config, root=root)
    resolved_log_dir = log_dir or cfg.log.dir or settings.log_dir
    resolved_log_level = (log_level or cfg.log.level or settings.log_level).upper()
    resolved_storage_enabled = False if no_storage else cfg.storage.enabled
    clean_data_dir = data_dir.strip() if data_dir is not None and data_dir.strip() else None
    resolved_data_dir = clean_data_dir or cfg.storage.dir or settings.data_dir
    settings.log_dir = resolved_log_dir
    settings.log_level = resolved_log_level
    setup_logger(log_level=resolved_log_level, log_dir=resolved_log_dir, log_file_prefix="living")
    if ws is not None or token is not None:
        cfg.server = ServerConfig(
            ws=ws if ws is not None else cfg.server.ws,
            token=token if token is not None else cfg.server.token,
        )
    if clean_data_dir is not None or no_storage:
        cfg.storage = StorageConfig(
            enabled=resolved_storage_enabled,
            dir=clean_data_dir if clean_data_dir is not None else cfg.storage.dir,
        )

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
        typer.echo(f"    - [stream]     {s.table} (采样周期: {s.interval}, 驱动源: {len(s.providers)})")
    for e in active_events:
        typer.echo(f"    - [event]      {e.table} (定时: {e.update_at}, 重试: {e.retry_interval})")
    for f in active_fields:
        typer.echo(f"    - [field]      {f.table} (定时: {f.update_at}, 重试: {f.retry_interval})")
    for t in active_timeseries:
        typer.echo(f"    - [timeseries] {t.table} (定时: {t.update_at}, 重试: {t.retry_interval})")

    try:
        asyncio.run(
            _serve_living(
                cfg,
                stream_filter=stream,
            )
        )
    except KeyboardInterrupt:
        typer.secho("\n[*] 收到中断信号，CarrotQuant Living 服务已停止。", fg=typer.colors.YELLOW)


@living_app.command(name="probe")
def probe_cmd(
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (未指定时读 CQDATA_LIVING_CONFIG 或 config/living.yaml)"),
    root: Optional[str] = typer.Option(None, "--root", "-r", help="运行时基准根目录"),
    stream: Optional[str] = typer.Option(None, "--stream", "-s", help="指定测试的数据流表名或别名"),
):
    """
    执行各数据源的网络连通性、单包响应延迟与数据格式健康检查
    """
    cfg = load_living_config(_resolve_living_config_path(config), root=root)
    typer.secho("[*] 启动数据源探针健康检测...", fg=typer.colors.CYAN)
    all_ok = asyncio.run(_probe_streams(cfg, stream_filter=stream))
    if not all_ok:
        raise typer.Exit(code=1)


@living_app.command(name="status")
def status_cmd(
    config: Optional[str] = typer.Option(None, "--config", "-c", help="配置文件路径 (未指定时读 CQDATA_LIVING_CONFIG 或 config/living.yaml)"),
    root: Optional[str] = typer.Option(None, "--root", "-r", help="运行时基准根目录"),
):
    """
    查询 Living 守护服务当前运行状态与统计指标
    """
    cfg = load_living_config(_resolve_living_config_path(config), root=root)
    typer.echo(f"Living 服务配置地址: {cfg.server.ws}")
    typer.echo(f"已定义数据流数: {len(cfg.streams)}")
    typer.echo(f"已定义事件表数: {len(cfg.events)}")
    typer.echo(f"已定义维度表数: {len(cfg.fields)}")
    typer.echo(f"已定义时序表数: {len(cfg.timeseries)}")
