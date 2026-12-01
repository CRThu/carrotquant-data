"""
tests/integration/test_cqdata_cli.py

cqdata Typer CLI 终端命令行全量子命令与选项集成测试
"""

from pathlib import Path
import pytest
from typer.testing import CliRunner
from unittest.mock import patch
from cq.data.entrypoints.cli import app
from cq.data.storage.storage_factory import StorageFactory
from cq.data.service.metadata_manager import MetadataManager
import polars as pl

runner = CliRunner(env={"COLUMNS": "200", "TERM": "dumb"})


@pytest.fixture
def mock_cli_storage(temp_data_dir):
    """初始化模拟存储用于 CLI 命令解析测试"""
    table_id = "ashare.kline.1d.raw.baostock"
    df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1700000000000],
        "datetime": ["2023-11-14T15:00:00.000+08:00"],
        "close": [10.0]
    })
    pq = StorageFactory.get_storage("parquet", str(temp_data_dir), "timeseries")
    pq.write_series(table_id, df)

    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(table_id, "parquet", {
        "category": "timeseries",
        "schema": {
            "symbol": "String",
            "timestamp": "Int64",
            "datetime": "String",
            "close": "Float64"
        },
        "statistics": {
            "start_timestamp": 1700000000000,
            "end_timestamp": 1700000000000,
            "start_datetime": "2023-11-14T15:00:00.000+08:00",
            "end_datetime": "2023-11-14T15:00:00.000+08:00",
            "total_rows": 1
        }
    })
    return table_id


def test_cli_help():
    """测试 cqdata --help 命令"""
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "cqdata" in result.stdout


def test_cli_tables_command(mock_cli_storage, temp_data_dir):
    """测试 cqdata tables 命令输出"""
    result = runner.invoke(app, ["tables", "-f", "parquet"])
    assert result.exit_code == 0
    assert "本地数据表概览" in result.stdout


def test_cli_sources_command():
    """测试 cqdata sources 命令输出"""
    result = runner.invoke(app, ["sources"])
    assert result.exit_code == 0
    assert "系统可用数据源" in result.stdout
    assert "baostock" in result.stdout
    assert "eastmoney" in result.stdout
    assert "tdx" in result.stdout
    assert "stockdb" in result.stdout



def test_cli_info_command(mock_cli_storage, temp_data_dir):
    """测试 cqdata info 命令输出"""
    table_id = mock_cli_storage
    result = runner.invoke(app, ["info", table_id, "-f", "parquet"])
    assert result.exit_code == 0
    assert "表元数据" in result.stdout
    assert "close" in result.stdout


def test_cli_sync_command(mock_cli_storage, temp_data_dir):
    """测试 cqdata sync 命令调用参数挂载"""
    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync:
        result = runner.invoke(app, [
            "sync",
            "-t", "ashare.kline.1d.raw.baostock",
            "-f", "parquet",
            "-s", "2024-01-01",
            "-e", "2024-01-31",
            "--limit", "10"
        ])
        assert result.exit_code == 0
        assert mock_api_sync.called
        kwargs = mock_api_sync.call_args.kwargs
        assert kwargs["table_ids"] == ["ashare.kline.1d.raw.baostock"]
        assert kwargs["formats"] == ["parquet"]
        assert kwargs["start_date"] == "2024-01-01"
        assert kwargs["end_date"] == "2024-01-31"
        assert kwargs["symbol_limit"] == 10


def test_cli_sync_partition_and_batch_options(mock_cli_storage, temp_data_dir):
    """测试 cqdata sync 传递 --partition / -p 与 --batch 参数正确透传至 api_sync"""
    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync:
        result = runner.invoke(app, [
            "sync",
            "-t", "ashare.kline.1m.raw.stockdb",
            "-f", "parquet",
            "-p", "month",
            "--batch", "20"
        ])
        assert result.exit_code == 0
        assert mock_api_sync.called
        kwargs = mock_api_sync.call_args.kwargs
        assert kwargs["table_ids"] == ["ashare.kline.1m.raw.stockdb"]
        assert kwargs["partition"] == "month"
        assert kwargs["batch_size"] == 20


def test_cli_sync_command_with_log_options(mock_cli_storage, temp_data_dir):
    """测试 cqdata sync 传递 --log-dir 与 --log-level 参数生效"""
    custom_log_dir = temp_data_dir / "cli_logs"
    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync:
        result = runner.invoke(app, [
            "sync",
            "-t", "ashare.kline.1d.raw.baostock",
            "--log-dir", str(custom_log_dir),
            "--log-level", "DEBUG"
        ])
        assert result.exit_code == 0
        assert mock_api_sync.called
        from cq.data.config import settings
        assert settings.log_dir == str(custom_log_dir)
        assert settings.log_level == "DEBUG"


def test_cli_server_help():
    """测试 cqdata server --help"""
    result = runner.invoke(app, ["server", "--help"])
    assert result.exit_code == 0
    assert "port" in result.stdout.lower()


def test_cli_tdx_help():
    """测试 cqdata tdx download --help"""
    result = runner.invoke(app, ["tdx", "download", "--help"])
    assert result.exit_code == 0
    assert "vipdoc" in result.stdout.lower()


def test_cli_tdx_download_command():
    """测试 cqdata tdx download 命令执行与路径透传"""
    with patch("cq.data.entrypoints.cli.tdx_download_and_extract") as mock_download:
        result = runner.invoke(app, ["tdx", "download", "--vipdoc", "C:/mock/vipdoc"])
        assert result.exit_code == 0
        assert mock_download.called
        assert str(mock_download.call_args[0][0]) == str(Path("C:/mock/vipdoc"))


def test_cli_wizard_help():
    """测试 cqdata wizard --help"""
    result = runner.invoke(app, ["wizard", "--help"])
    assert result.exit_code == 0


def test_cli_wizard_command():
    """测试 cqdata wizard 命令执行调用"""
    with patch("cq.data.entrypoints.cli.run_wizard") as mock_wizard:
        result = runner.invoke(app, ["wizard"])
        assert result.exit_code == 0
        assert mock_wizard.called


def test_cli_metadata_generate_command(temp_data_dir):
    """测试 cqdata metadata generate 显式生成 metadata.json 及结构化 attrs 参数"""
    import json

    table_dir = temp_data_dir / "external.events.parquet"
    table_dir.mkdir(parents=True)
    pl.DataFrame({"timestamp": [1704096000000], "datetime": ["2024-01-01T15:00:00.000+08:00"], "val": [1.0]}).write_parquet(
        table_dir / "data.parquet"
    )

    # 未传 --table-id 且目录无 metadata.json 时应显式报错，禁止从目录名猜测
    missing_tid_res = runner.invoke(app, [
        "metadata",
        "generate",
        str(table_dir),
        "--category", "events",
    ])
    assert missing_tid_res.exit_code == 1

    result = runner.invoke(app, [
        "metadata",
        "generate",
        str(table_dir),
        "--table-id", "external.events",
        "--category", "events",
        "--market", "us",
        "--domain", "kline",
        "--freq", "1d",
        "--adj", "raw",
        "--attr", "exchange=NASDAQ",
    ])
    assert result.exit_code == 0
    assert "已生成 metadata.json" in result.stdout
    meta_file = table_dir / "metadata.json"
    assert meta_file.is_file()
    meta = json.loads(meta_file.read_text(encoding="utf-8"))
    assert meta["table_id"] == "external.events"
    assert meta["attrs"] == {
        "market": "us",
        "domain": "kline",
        "freq": "1d",
        "adj": "raw",
        "exchange": "NASDAQ",
    }

    # 已有 metadata.json 时可省略 --table-id（沿用既有 table_id）
    reuse_res = runner.invoke(app, [
        "metadata",
        "generate",
        str(table_dir),
        "--category", "events",
    ])
    assert reuse_res.exit_code == 0
    assert json.loads(meta_file.read_text(encoding="utf-8"))["table_id"] == "external.events"

    # 非法 --attr 格式及空键/空值拦截
    for bad_attr in ("invalid_pair_without_equals", "=val", "key="):
        bad_res = runner.invoke(app, [
            "metadata",
            "generate",
            str(table_dir),
            "--category", "events",
            "--attr", bad_attr,
        ])
        assert bad_res.exit_code == 1


def test_cli_sync_tdx_local_and_output(temp_data_dir):
    """测试 cqdata sync 对 TDX local 模式及自定义 output 目录的参数处理"""
    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync:
        result = runner.invoke(app, [
            "sync",
            "-t", "ashare.kline.1d.raw.tdx",
            "--local",
            "--tdx-vipdoc", "D:/test/vipdoc",
            "-o", str(temp_data_dir)
        ])
        assert result.exit_code == 0
        assert mock_api_sync.called
        kwargs = mock_api_sync.call_args.kwargs
        assert kwargs["provider_kwargs"] == {"mode": "local", "vipdoc_dir": "D:/test/vipdoc"}


def test_cli_server_command():
    """测试 cqdata server 命令参数解析与 uvicorn.run / 浏览器唤醒"""
    with patch("uvicorn.run") as mock_uvicorn, \
         patch("webbrowser.open") as mock_open:
        result = runner.invoke(app, [
            "server",
            "-h", "127.0.0.1",
            "-p", "9999",
            "--open"
        ])
        assert result.exit_code == 0
        assert mock_uvicorn.called
        uvicorn_kwargs = mock_uvicorn.call_args.kwargs
        assert uvicorn_kwargs["host"] == "127.0.0.1"
        assert uvicorn_kwargs["port"] == 9999


def test_cli_tables_empty(temp_data_dir):
    """测试空存储目录下的 tables 输出提示"""
    with patch("cq.data.entrypoints.cli.list_tables", return_value=[]):
        result = runner.invoke(app, ["tables", "-f", "parquet"])
        assert result.exit_code == 0
        assert "暂无时序表" in result.stdout
        assert "暂无事件表" in result.stdout


def test_cli_metadata_generate_validation(temp_data_dir):
    """测试 cqdata metadata generate 校验无效类别、空目录与不存在目录"""
    empty_dir = temp_data_dir / "empty_dir"
    empty_dir.mkdir()

    res_bad_cat = runner.invoke(app, ["metadata", "generate", str(empty_dir), "--category", "invalid"])
    assert res_bad_cat.exit_code != 0

    res_empty = runner.invoke(app, ["metadata", "generate", str(empty_dir), "--category", "fields"])
    assert res_empty.exit_code != 0


def test_cli_metadata_generate_nonexistent_dir():
    """测试 cqdata metadata generate 传入不存在目录时的防御退出"""
    result = runner.invoke(app, ["metadata", "generate", "nonexistent_dir_xyz", "--category", "fields"])
    assert result.exit_code != 0


def test_cli_sync_log_options(temp_data_dir):
    """测试 cqdata sync 支持 --log-dir 与 --log-level 选项"""
    with patch("cq.data.entrypoints.cli.api_sync") as mock_api_sync, \
         patch("cq.data.entrypoints.cli.setup_logger") as mock_setup_logger:
        result = runner.invoke(app, [
            "sync",
            "-t", "ashare.kline.1d.raw.baostock",
            "--log-dir", str(temp_data_dir / "logs"),
            "--log-level", "DEBUG",
            "-o", str(temp_data_dir)
        ])
        assert result.exit_code == 0
        assert mock_setup_logger.called
        assert mock_setup_logger.call_args[1]["log_dir"] == str(temp_data_dir / "logs")
        assert mock_setup_logger.call_args[1]["log_level"] == "DEBUG"


def test_cli_server_log_options(temp_data_dir):
    """测试 cqdata server 支持 --log-dir 与 --log-level 选项"""
    with patch("uvicorn.run") as mock_uvicorn, \
         patch("cq.data.entrypoints.cli.setup_logger") as mock_setup_logger:
        result = runner.invoke(app, [
            "server",
            "--log-dir", str(temp_data_dir / "server_logs"),
            "--log-level", "WARNING"
        ])
        assert result.exit_code == 0
        assert mock_setup_logger.called
        assert mock_setup_logger.call_args[1]["log_dir"] == str(temp_data_dir / "server_logs")
        assert mock_setup_logger.call_args[1]["log_level"] == "WARNING"


