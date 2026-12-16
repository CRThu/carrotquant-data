"""
tests/unit/service/test_offline_context.py

覆盖 resolve_config_path、load_config、OfflineContext 显式依赖隔离、
以及 CLI sync 命令基于 offline.sync 预设执行与参数缺失校验分支。
"""

from __future__ import annotations

from unittest.mock import patch

import polars as pl
import pytest
from typer.testing import CliRunner

from cq.data.config import settings
from cq.data.config.loader import resolve_config_path
from cq.data.config.app import load_config
from cq.data.config.models import OfflineConfig
from cq.data.entrypoints.cli import app as cli_app
from cq.data.service.context import OfflineContext


def test_resolve_config_path_priority(monkeypatch):
    """验证 resolve_config_path: 显式参数 > CQDATA_CONFIG > None / ValueError。"""
    monkeypatch.setenv("CQDATA_CONFIG", "env_cfg.yaml")
    assert resolve_config_path("cli_cfg.yaml") == "cli_cfg.yaml"
    assert resolve_config_path("  ") == "env_cfg.yaml"

    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    assert resolve_config_path(None, required=False) is None
    with pytest.raises(ValueError, match="未指定配置文件"):
        resolve_config_path(None, required=True)


def test_offline_context_isolated_from_global_settings(tmp_path):
    """验证 OfflineContext 加载配置、读写隔离以及 sync_configured 预设调度。"""
    main_dir = tmp_path / "offline_main"
    mount_dir = tmp_path / "living_mount"
    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        f"""
root: "{tmp_path.as_posix()}"
proxy:
  type: "http"
  address: "127.0.0.1:7890"
providers:
  qmt:
    url: "http://127.0.0.1:18800"
mounts:
  - "living_mount"
offline:
  storage:
    dir: "offline_main"
  sync:
    - table: "ashare.kline.1d.raw.baostock"
      formats: ["parquet"]
      partition: "year"
      batch_size: 50
      enabled: true
    - table: "ashare.disabled.table"
      enabled: false
""",
        encoding="utf-8",
    )

    prev_global_dir = settings.offline.storage.dir
    ctx = OfflineContext(cfg_file)
    assert ctx.data_dir == main_dir
    assert ctx.mount_dirs == [mount_dir]
    assert ctx.app is not None
    assert ctx.proxy is not None and ctx.proxy.address == "127.0.0.1:7890"
    assert ctx.providers["qmt"]["url"] == "http://127.0.0.1:18800"
    # 不污染全局 settings
    assert settings.offline.storage.dir == prev_global_dir

    # 在上下文目录写入 fields 表并读取
    df_fields = pl.DataFrame({"symbol": ["sh.600000"], "name": ["浦发银行"]})
    ctx.writer.write("custom.fields.test", df_fields, category="fields", formats=["parquet"])
    read_df = ctx.read("custom.fields.test")
    assert read_df.height == 1
    assert read_df["name"][0] == "浦发银行"
    assert any(t["table_id"] == "custom.fields.test" for t in ctx.list_tables())

    # 验证 sync_configured 仅同步 enabled=true 任务
    with patch.object(ctx.sync_manager, "sync") as mock_sync:
        synced = ctx.sync_configured(start_date="2026-01-01", symbol_limit=5)
        assert synced == ["ashare.kline.1d.raw.baostock"]
        mock_sync.assert_called_once_with(
            table_ids=["ashare.kline.1d.raw.baostock"],
            formats=["parquet"],
            start_date="2026-01-01",
            end_date=None,
            force_refresh=False,
            batch_size=50,
            symbol_limit=5,
            partition="year",
        )


def test_offline_context_invalid_type_raises():
    with pytest.raises(TypeError, match="Unsupported config type"):
        OfflineContext(12345)  # type: ignore[arg-type]


def test_offline_context_constructors_and_read_routing(tmp_path):
    """验证 OfflineContext(None)、OfflineContext(OfflineConfig) 与 timeseries/events 路由。"""
    default_ctx = OfflineContext()
    assert isinstance(default_ctx.config, OfflineConfig)
    assert default_ctx.sync_configured() == []

    cfg = OfflineConfig(storage={"dir": str(tmp_path)})
    ctx = OfflineContext(cfg)

    df_series = pl.DataFrame(
        {
            "symbol": ["sh.600000"],
            "timestamp": [1704153600000],
            "datetime": ["2024-01-02T15:00:00.000+08:00"],
            "close": [10.5],
        }
    )
    ctx.writer.write("custom.series.test", df_series, category="timeseries", formats=["parquet"], tz="UTC")
    assert ctx.read("custom.series.test").height == 1

    df_events = pl.DataFrame(
        {
            "symbol": ["sh.600000"],
            "timestamp": [1704153600000],
            "datetime": ["2024-01-02T15:00:00.000+08:00"],
            "factor": [1.2],
        }
    )
    ctx.writer.write("custom.events.test", df_events, category="events", formats=["parquet"], tz="UTC")
    assert ctx.read("custom.events.test").height == 1


def test_load_config_and_cli_sync_presets(tmp_path, monkeypatch):
    """验证 cqdata sync 未传 --tables 时使用 offline.sync 预设，无预设时报错。"""
    runner = CliRunner()

    # 1. 无 --tables 且无预设时应拒绝执行
    monkeypatch.setattr(settings._app, "offline", OfflineConfig())
    res_err = runner.invoke(cli_app, ["sync"])
    assert res_err.exit_code != 0

    # 2. 配置文件含 offline.sync 预设时自动执行
    cfg_file = tmp_path / "sync_preset.yaml"
    cfg_file.write_text(
        f"""
offline:
  storage:
    dir: "{(tmp_path / 'data').as_posix()}"
  sync:
    - table: "ashare.kline.1d.raw.baostock"
      formats: ["parquet"]
      partition: "year"
      batch_size: 80
""",
        encoding="utf-8",
    )
    loaded = load_config(cfg_file).offline
    assert len(loaded.sync) == 1

    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync, \
         patch("cq.data.entrypoints.cli.configure_logging"):
        res_ok = runner.invoke(cli_app, ["sync", "-c", str(cfg_file), "--limit", "3"])
        assert res_ok.exit_code == 0, res_ok.output
        mock_api_sync.assert_called_once_with(
            table_ids=["ashare.kline.1d.raw.baostock"],
            formats=["parquet"],
            start_date=None,
            end_date=None,
            force_refresh=False,
            batch_size=80,
            symbol_limit=3,
            partition="year",
            provider_kwargs={},
        )

        # 验证 CQDATA_CONFIG 环境变量 + --batch/--partition 覆盖预设
        mock_api_sync.reset_mock()
        monkeypatch.setenv("CQDATA_CONFIG", str(cfg_file))
        res_override = runner.invoke(cli_app, ["sync", "--batch", "20", "--partition", "month"])
        assert res_override.exit_code == 0, res_override.output
        mock_api_sync.assert_called_once_with(
            table_ids=["ashare.kline.1d.raw.baostock"],
            formats=["parquet"],
            start_date=None,
            end_date=None,
            force_refresh=False,
            batch_size=20,
            symbol_limit=None,
            partition="month",
            provider_kwargs={},
        )
