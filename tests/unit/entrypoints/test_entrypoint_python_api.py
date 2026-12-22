"""
tests/unit/test_entrypoint_python_api.py

Python SDK 接入面 (python_api.py) 单元测试。
包含 read_series, read_events, list_*, get_*, sync, configure 等接口的断言与 Mock 覆盖。
"""

import pytest
import polars as pl
from unittest.mock import patch, MagicMock

import cq.data
from cq.data.entrypoints import python_api


def test_read_unified_polars(monkeypatch, tmp_path):
    """测试统一 read 接口按 table_id 元数据 category 路由返回 Polars DataFrame"""
    import json

    monkeypatch.setattr(python_api.settings, "mounts", [str(tmp_path)])
    for tid, cat in (
        ("ashare.kline.1d.raw.baostock", "timeseries"),
        ("ashare.concept.eastmoney", "fields"),
    ):
        tdir = tmp_path / f"{tid}.parquet"
        tdir.mkdir(parents=True, exist_ok=True)
        (tdir / "metadata.json").write_text(
            json.dumps({"table_id": tid, "category": cat, "format": "parquet", "timezone": "Asia/Shanghai"}),
            encoding="utf-8",
        )

    mock_pl_df = pl.DataFrame({
        "timestamp": [1704067200000],
        "symbol": ["sh.600000"],
        "close": [10.5]
    })
    with patch("cq.data.service.reader.read_series", return_value=mock_pl_df):
        res_pl = python_api.read("ashare.kline.1d.raw.baostock", symbols="sh.600000")
        assert isinstance(res_pl, pl.DataFrame)
        assert res_pl.height == 1

    mock_fields_df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "board_name": ["银行"]
    })
    with patch("cq.data.service.reader.read_fields", return_value=mock_fields_df):
        res_fields = python_api.read("ashare.concept.eastmoney")
        assert isinstance(res_fields, pl.DataFrame)
        assert res_fields.height == 1


def test_read_invalid_table_id_raises_error():
    """测试当 table_id 为空或非法类型时直接抛出 ValueError 报错"""
    with pytest.raises(ValueError, match="non-empty string"):
        python_api.read("")

    with pytest.raises(ValueError, match="non-empty string"):
        python_api.read(None)


def test_write_and_register_provider_delegation():
    """测试 write 和 register_provider 快捷函数正确委托 (包含 partition 透传)"""
    mock_df = pl.DataFrame({"symbol": ["test"], "timestamp": [1000], "val": [1]})
    with patch("cq.data.service.writer.DataWriter.write", return_value={"status": "success"}) as mock_write:
        res = python_api.write("custom_table", mock_df, partition="month")
        assert res["status"] == "success"
        assert mock_write.called
        assert mock_write.call_args.kwargs["partition"] == "month"

    with patch("cq.data.provider.provider_manager.ProviderManager.register_provider") as mock_reg:
        mock_cls = MagicMock()
        python_api.register_provider("custom_src", mock_cls)
        mock_reg.assert_called_with(
            source="custom_src",
            provider=mock_cls,
            name="",
            description="",
            desc="",
            tables=None,
            timezone=None,
        )

    with patch("cq.data.provider.provider_manager.ProviderManager.register_provider", return_value=lambda cls: cls) as mock_reg_decor:
        decorator = python_api.register_provider("custom_decor_src", tables=["t1"])
        mock_reg_decor.assert_called_with(
            source="custom_decor_src",
            provider=None,
            name="",
            description="",
            desc="",
            tables=["t1"],
            timezone=None,
        )
        assert callable(decorator)



def test_list_and_get_metadata_functions():
    """测试 list_* 与 get_* 元数据读取助手函数正确委托给 metadata_reader"""
    with patch("cq.data.service.metadata_reader.list_series_tables", return_value=["table1"]), \
         patch("cq.data.service.metadata_reader.list_event_tables", return_value=["table2"]), \
         patch("cq.data.service.metadata_reader.list_field_tables", return_value=["table3"]):
        tables = python_api.list_tables()
        assert len(tables) == 3
        assert tables[0] == {"table_id": "table1", "category": "timeseries"}
        assert tables[1] == {"table_id": "table2", "category": "events"}
        assert tables[2] == {"table_id": "table3", "category": "fields"}

    with patch("cq.data.service.metadata_reader.list_formats", return_value=["parquet"]):
        assert python_api.list_formats("table1") == ["parquet"]

    with patch("cq.data.service.metadata_reader.list_symbols", return_value=["sh.600000"]):
        assert python_api.list_symbols("table1") == ["sh.600000"]

    with patch("cq.data.service.metadata_reader.get_time_range", return_value=("2024-01-01", "2024-01-31")):
        assert python_api.get_time_range("table1") == ("2024-01-01", "2024-01-31")

    with patch("cq.data.service.metadata_reader.get_schema", return_value={"close": "Float64"}):
        assert python_api.get_schema("table1") == {"close": "Float64"}

    with patch("cq.data.service.metadata_reader.get_row_count", return_value=500):
        assert python_api.get_row_count("table1") == 500


def test_sync_function_delegation():
    """测试 sync 快捷函数正确转发至 SyncManager (包含 partition 与 batch_size 透传)"""
    with patch("cq.data.service.sync_manager.sync") as mock_sync:
        python_api.sync("ashare.kline.1m.raw.stockdb", formats="parquet", start_date="2024-01-01", batch_size=20, partition="month")
        assert mock_sync.called
        kwargs = mock_sync.call_args.kwargs
        assert kwargs["table_ids"] == "ashare.kline.1m.raw.stockdb"
        assert kwargs["formats"] == "parquet"
        assert kwargs["start_date"] == "2024-01-01"
        assert kwargs["batch_size"] == 20
        assert kwargs["partition"] == "month"


def test_configure():
    """测试 configure 全局参数配置"""
    assert cq.data.settings is not None

    with patch("cq.data.config.settings.Settings.configure") as mock_conf:
        python_api.configure("/tmp/test_config.yaml")
        assert mock_conf.called


def test_top_level_scan_and_modality_sdk_exports(monkeypatch, tmp_path):
    """测试 cq.data 顶层导出的 scan、timeseries/events/fields 三模态入口与 MatrixData"""
    import numpy as np
    monkeypatch.setattr(cq.data.settings, "mounts", [str(tmp_path)])

    assert hasattr(cq.data, "scan")
    assert hasattr(cq.data, "timeseries")
    assert hasattr(cq.data, "events")
    assert hasattr(cq.data, "fields")
    assert hasattr(cq.data, "MatrixData")
    assert hasattr(cq.data, "AdjustmentFactors")
    assert hasattr(cq.data, "DataAdjuster")
    assert not hasattr(cq.data, "ashare")
    assert not hasattr(cq.data, "aetf")
    assert not hasattr(cq.data, "aindex")
    assert not hasattr(cq.data, "read_matrix")
    assert not hasattr(cq.data, "read_events_as_matrix")

    import json

    for tid, cat in (
        ("ashare.kline.1d.raw.baostock", "timeseries"),
        ("ashare.adj_factor.baostock", "events"),
    ):
        tdir = tmp_path / f"{tid}.parquet"
        tdir.mkdir(parents=True, exist_ok=True)
        (tdir / "metadata.json").write_text(
            json.dumps({"table_id": tid, "category": cat, "format": "parquet", "timezone": "Asia/Shanghai"}),
            encoding="utf-8",
        )

    mock_lf = pl.DataFrame({"timestamp": [1704067200000], "symbol": ["sh.600000"], "close": [10.5]}).lazy()
    with patch("cq.data.service.reader.scan_series", return_value=mock_lf):
        res_lf = cq.data.scan("ashare.kline.1d.raw.baostock", symbols="sh.600000")
        assert isinstance(res_lf, pl.LazyFrame)
        assert res_lf.collect().height == 1

    mock_matrix = cq.data.MatrixData(
        dates=np.array([1704067200000], dtype=np.int64),
        symbols=["sh.600000"],
        arrays={"close": np.array([[10.5]])},
    )
    with patch("cq.data.service.query.matrix_timeseries", return_value=mock_matrix):
        res_mat = cq.data.timeseries.matrix(fields="close", table_id="ashare.kline.1d.raw.baostock")
        assert isinstance(res_mat, cq.data.MatrixData)
        assert res_mat.shape == (1, 1)

    with patch("cq.data.service.query.matrix_events", return_value=mock_matrix):
        res_ev = cq.data.events.matrix(
            "back_adj_factor",
            dates=np.array([1704067200000], dtype=np.int64),
            symbols=["sh.600000"],
            table_id="ashare.adj_factor.baostock",
        )
        assert isinstance(res_ev, cq.data.MatrixData)
        assert res_ev.shape == (1, 1)

    with pytest.raises(ValueError, match="non-empty string"):
        cq.data.scan("")

    assert hasattr(cq.data, "register_table")


def test_configure_supports_kwargs_yaml_override_and_empty_guard(tmp_path):
    """验证 cq.data.configure 支持 root/mounts/data_dir/logs、YAML+覆写以及参数校验。"""
    from pathlib import Path
    from cq.data.config.models import LogsConfig

    orig_mounts = list(python_api.settings.mounts)
    orig_dir = python_api.settings.offline.storage.dir
    orig_logs = python_api.settings.logs.model_copy(deep=True)
    try:
        # 1. 全空参数与非法 logs 类型显式报错
        with pytest.raises(ValueError, match="config_path"):
            python_api.configure()
        with pytest.raises(TypeError, match="LogsConfig or dict"):
            python_api.configure(logs="invalid")

        # 2. 不写 YAML 直接传入相对路径 + root + logs dict（支持 console/file 等全字段）
        mount_dir = tmp_path / "ext_data"
        python_api.write(
            "custom.alpha",
            pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1704067200000], "val": [1.5]}),
            category="timeseries",
            data_dir=mount_dir,
            tz="Asia/Shanghai",
        )
        res = python_api.configure(
            root=tmp_path,
            mounts=["ext_data"],
            logs={"dir": "custom_logs", "level": "debug", "console": False, "file": True},
        )
        assert res is python_api.settings
        assert [Path(m) for m in python_api.settings.mounts] == [mount_dir]
        assert Path(python_api.settings.log_dir) == tmp_path / "custom_logs"
        assert python_api.settings.log_level == "DEBUG"
        assert python_api.settings.logs.console is False
        assert python_api.settings.logs.file is True
        assert python_api.read("custom.alpha")["val"][0] == 1.5

        # 3. YAML + LogsConfig 实例覆写
        yaml_file = tmp_path / "cqdata.yaml"
        yaml_file.write_text(
            f'root: "{tmp_path.as_posix()}"\nmounts:\n  - "from_yaml"\n',
            encoding="utf-8",
        )
        custom_logs = LogsConfig(dir=str(tmp_path / "logs2"), level="WARNING", console=True, file=False)
        python_api.configure(yaml_file, mounts=[mount_dir], logs=custom_logs)
        assert python_api.settings.mounts == [str(mount_dir)]
        assert python_api.settings.log_level == "WARNING"
        assert python_api.settings.logs.file is False
        # 显式传入 logs 时应立即激活全局日志管线，且 file=False 不建日志目录
        import logging
        assert logging.getLogger("cq.data").level == logging.WARNING
        assert not (tmp_path / "logs2").exists()
    finally:
        python_api.settings.mounts = orig_mounts
        python_api.settings.offline.storage.dir = orig_dir
        python_api.settings.configure(logs=orig_logs)
    assert cq.data.register_table is python_api.register_table
