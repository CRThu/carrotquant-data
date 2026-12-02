"""
tests/unit/entrypoints/test_entrypoint_cli.py

cq/data/entrypoints/cli.py (cqdata CLI) 单元测试：
覆盖 sync, server, wizard, tables, sources, info, tdx download, metadata generate
的参数解析、配置注入、业务逻辑路由与异常退出边界。
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from cq.data.config import settings
from cq.data.entrypoints.cli import app

runner = CliRunner()


@pytest.fixture
def isolated_settings(tmp_path):
    """隔离全局 settings 关键字段，防止 CLI 单测污染其他用例。"""
    orig_data_dir = settings.data_dir
    orig_log_dir = settings.log_dir
    orig_log_level = settings.log_level
    yield tmp_path
    settings.data_dir = orig_data_dir
    settings.log_dir = orig_log_dir
    settings.log_level = orig_log_level


def test_sync_cmd_routes_args_and_tdx_kwargs(isolated_settings):
    """验证 sync 命令解析多表、多格式、日志配置与 TDX local 模式参数。"""
    tmp_dir = isolated_settings / "out"
    log_dir = isolated_settings / "logs"

    with (
        patch("cq.data.entrypoints.cli.setup_logger") as mock_logger,
        patch("cq.data.entrypoints.cli.api_sync") as mock_sync,
    ):
        result = runner.invoke(
            app,
            [
                "sync",
                "--tables", "ashare.kline.1d.raw.tdx, aindex.kline.1d.raw.baostock",
                "--formats", "parquet, csv",
                "--start", "2024-01-01",
                "--end", "2024-01-31",
                "--force",
                "--batch", "50",
                "--limit", "10",
                "--partition", "month",
                "--output", str(tmp_dir),
                "--log-dir", str(log_dir),
                "--log-level", "debug",
                "--local",
                "--tdx-vipdoc", r"D:\tdx\vipdoc",
            ],
        )

    assert result.exit_code == 0
    assert settings.data_dir == str(tmp_dir)
    assert settings.log_dir == str(log_dir)
    assert settings.log_level == "DEBUG"
    mock_logger.assert_called_once_with(
        log_level="DEBUG",
        log_dir=str(log_dir),
        log_file_prefix="cli_sync",
    )
    mock_sync.assert_called_once_with(
        table_ids=["ashare.kline.1d.raw.tdx", "aindex.kline.1d.raw.baostock"],
        formats=["parquet", "csv"],
        start_date="2024-01-01",
        end_date="2024-01-31",
        force_refresh=True,
        batch_size=50,
        symbol_limit=10,
        partition="month",
        provider_kwargs={"mode": "local", "vipdoc_dir": r"D:\tdx\vipdoc"},
    )


def test_sync_cmd_non_tdx_has_empty_provider_kwargs(isolated_settings):
    """非 TDX 表同步不应注入 TDX 专属 provider_kwargs。"""
    with (
        patch("cq.data.entrypoints.cli.setup_logger"),
        patch("cq.data.entrypoints.cli.api_sync") as mock_sync,
    ):
        result = runner.invoke(
            app,
            ["sync", "-t", "ashare.kline.1d.raw.baostock"],
        )

    assert result.exit_code == 0
    mock_sync.assert_called_once()
    assert mock_sync.call_args.kwargs["provider_kwargs"] == {}


def test_server_cmd_configures_and_starts_uvicorn_with_browser(isolated_settings):
    """验证 server 命令的 --config/--open/--host/--port 行为。"""
    cfg_path = isolated_settings / "offline.yaml"
    cfg_path.write_text("data_dir: ./data\n", encoding="utf-8")
    data_dir = isolated_settings / "srv_data"
    log_dir = isolated_settings / "srv_logs"

    timer_mock = MagicMock()
    with (
        patch.object(settings, "configure") as mock_configure,
        patch("cq.data.entrypoints.cli.setup_logger") as mock_logger,
        patch("cq.data.entrypoints.cli.threading.Timer", return_value=timer_mock) as mock_timer,
        patch("cq.data.entrypoints.cli.uvicorn.run") as mock_uvicorn,
    ):
        result = runner.invoke(
            app,
            [
                "server",
                "--host", "0.0.0.0",
                "--port", "9999",
                "--reload",
                "--open",
                "--config", str(cfg_path),
                "--data-dir", str(data_dir),
                "--log-dir", str(log_dir),
                "--log-level", "warning",
            ],
        )

    assert result.exit_code == 0
    mock_configure.assert_called_once_with(str(cfg_path))
    assert settings.data_dir == str(data_dir)
    assert settings.log_level == "WARNING"
    mock_logger.assert_called_once_with(
        log_level="WARNING",
        log_dir=str(log_dir),
        log_file_prefix="server",
    )
    mock_timer.assert_called_once()
    timer_mock.start.assert_called_once()
    mock_uvicorn.assert_called_once_with(
        "cq.data.entrypoints.rest_api:app",
        host="0.0.0.0",
        port=9999,
        reload=True,
    )
    assert "http://localhost:9999" in result.output


def test_wizard_cmd_invokes_run_wizard():
    """验证 wizard 命令转发至 run_wizard。"""
    with patch("cq.data.entrypoints.cli.run_wizard") as mock_wizard:
        result = runner.invoke(app, ["wizard"])
    assert result.exit_code == 0
    mock_wizard.assert_called_once_with()


def test_tables_cmd_prints_populated_and_empty_categories():
    """验证 tables 命令按 timeseries/events/fields 分组展示及空分组提示。"""
    with patch(
        "cq.data.entrypoints.cli.list_tables",
        return_value=[
            {"table_id": "ashare.kline.1d.raw.baostock", "category": "timeseries"},
            {"table_id": "ashare.adj_factor.baostock", "category": "events"},
            {"table_id": "ashare.concept.eastmoney", "category": "fields"},
        ],
    ) as mock_list:
        result = runner.invoke(app, ["tables", "--format", "parquet"])

    assert result.exit_code == 0
    mock_list.assert_called_once_with(format="parquet")
    assert "ashare.kline.1d.raw.baostock" in result.output
    assert "ashare.adj_factor.baostock" in result.output
    assert "ashare.concept.eastmoney" in result.output

    with patch("cq.data.entrypoints.cli.list_tables", return_value=[]):
        empty_res = runner.invoke(app, ["tables"])
    assert empty_res.exit_code == 0
    assert "(暂无时序表)" in empty_res.output
    assert "(暂无事件表)" in empty_res.output
    assert "(暂无截面表)" in empty_res.output


def test_sources_cmd_prints_registered_sources():
    """验证 sources 命令列出已注册数据源及其支持表。"""
    fake_spec = MagicMock(name="BaoStock", description="历史行情驱动")
    fake_spec.name = "BaoStock"
    fake_table = MagicMock(table_id="ashare.kline.1d.raw.baostock")

    with (
        patch("cq.data.entrypoints.cli.list_sources", return_value=["baostock"]),
        patch("cq.data.provider.provider_manager.ProviderManager.get_source_spec", return_value=fake_spec),
        patch("cq.data.provider.provider_manager.ProviderManager.list_table_specs", return_value=[fake_table]),
    ):
        result = runner.invoke(app, ["sources"])

    assert result.exit_code == 0
    assert "baostock (BaoStock)" in result.output
    assert "历史行情驱动" in result.output
    assert "ashare.kline.1d.raw.baostock" in result.output


def test_info_cmd_success_and_error_handling():
    """验证 info 命令正常输出（含 >5 标的截断）及异常提示。"""
    with (
        patch("cq.data.entrypoints.cli.list_symbols", return_value=["s1", "s2", "s3", "s4", "s5", "s6"]),
        patch("cq.data.entrypoints.cli.get_time_range", return_value=("2024-01-01", "2024-12-31")),
        patch("cq.data.entrypoints.cli.get_schema", return_value={"timestamp": "Int64", "close": "Float64"}),
        patch("cq.data.entrypoints.cli.get_row_count", return_value=12345),
    ):
        result = runner.invoke(app, ["info", "ashare.kline.1d.raw.baostock", "-f", "parquet"])

    assert result.exit_code == 0
    assert "12,345" in result.output
    assert "6" in result.output
    assert "2024-01-01 ~ 2024-12-31" in result.output
    assert "s1, s2, s3, s4, s5 ..." in result.output

    with patch("cq.data.entrypoints.cli.list_symbols", side_effect=FileNotFoundError("missing table")):
        err_res = runner.invoke(app, ["info", "missing.table"])
    assert err_res.exit_code == 0
    assert "Error fetching info for 'missing.table': missing table" in err_res.output


def test_tdx_download_cmd_forwards_vipdoc_path():
    """验证 tdx download 命令传递 vipdoc 路径。"""
    with patch("cq.data.entrypoints.cli.tdx_download_and_extract") as mock_dl:
        result = runner.invoke(app, ["tdx", "download", "--vipdoc", r"D:\custom\vipdoc"])

    assert result.exit_code == 0
    mock_dl.assert_called_once_with(Path(r"D:\custom\vipdoc"))


def test_metadata_generate_cmd_success_and_validation(tmp_path):
    """验证 metadata generate 的正常生成、--attr 格式校验与异常处理。"""
    fake_meta = {
        "table_id": "custom.kline.1d.raw",
        "format": "parquet",
        "category": "timeseries",
        "provider": None,
        "statistics": {"total_rows": 42},
    }
    with patch("cq.data.entrypoints.cli.MetadataManager.generate", return_value=fake_meta) as mock_gen:
        ok_res = runner.invoke(
            app,
            [
                "metadata", "generate", str(tmp_path),
                "--category", "timeseries",
                "--table-id", "custom.kline.1d.raw",
                "--market", "ashare",
                "--domain", "kline",
                "--freq", "1d",
                "--adj", "raw",
                "--attr", "vendor=local",
            ],
        )

    assert ok_res.exit_code == 0
    mock_gen.assert_called_once_with(
        str(tmp_path),
        category="timeseries",
        table_id="custom.kline.1d.raw",
        provider=None,
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "vendor": "local"},
    )
    assert "rows=42" in ok_res.output

    # 缺少 '=' 的 --attr
    bad_attr = runner.invoke(
        app,
        ["metadata", "generate", str(tmp_path), "-c", "events", "--attr", "broken"],
    )
    assert bad_attr.exit_code == 1
    assert "--attr 格式必须为 key=value" in bad_attr.output

    # 空键/空值的 --attr
    empty_attr = runner.invoke(
        app,
        ["metadata", "generate", str(tmp_path), "-c", "events", "--attr", "k="],
    )
    assert empty_attr.exit_code == 1
    assert "--attr 键和值不能为空" in empty_attr.output

    # MetadataManager.generate 抛出 ValueError
    with patch("cq.data.entrypoints.cli.MetadataManager.generate", side_effect=ValueError("bad dir")):
        err_gen = runner.invoke(
            app,
            ["metadata", "generate", str(tmp_path), "-c", "fields"],
        )
    assert err_gen.exit_code == 1
    assert "bad dir" in err_gen.output
