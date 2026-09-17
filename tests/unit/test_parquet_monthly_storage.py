import shutil
import tempfile
from pathlib import Path
import polars as pl
import pytest

from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.service.metadata_manager import MetadataManager


@pytest.fixture
def temp_data_dir():
    d = tempfile.mkdtemp(prefix="cq_test_parquet_monthly_")
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


def test_parquet_monthly_storage_lifecycle(temp_data_dir):
    """测试 Parquet 月度 Hive 分区的完整写入、暂存、收敛落盘与统计巡检生命周期"""
    table_id = "test.kline.1m.mock"
    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(table_id, "parquet", {
        "table_id": table_id,
        "category": "timeseries",
        "format": "parquet",
        "partition": "month",
        "layout": "hive",
        "schema": {
            "symbol": "String",
            "timestamp": "Int64",
            "open": "Float64",
            "close": "Float64",
            "volume": "Float64"
        },
        "statistics": {}
    })

    storage = ParquetStorage(
        data_dir=str(temp_data_dir / "parquet"),
        category="timeseries",
        partition="month"
    )

    # 1. 构造跨 2 个月 (2024-01 与 2024-02) 的时间序列测试数据
    # 2024-01-15 09:30:00 UTC+8 -> 1705282200000
    # 2024-02-15 09:30:00 UTC+8 -> 1707960600000
    df1 = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001", "sh.600000"],
        "timestamp": [1705282200000, 1705282200000, 1707960600000],
        "open": [10.0, 15.0, 10.5],
        "close": [10.2, 15.3, 10.8],
        "volume": [1000.0, 2000.0, 1500.0]
    })

    # 写入分片暂存
    storage.write_series(table_id, df1)

    # 验证暂存目录结构
    jan_staging = temp_data_dir / "parquet" / table_id / "year=2024" / "month=01" / ".staging"
    feb_staging = temp_data_dir / "parquet" / table_id / "year=2024" / "month=02" / ".staging"
    assert jan_staging.exists()
    assert feb_staging.exists()
    assert len(list(jan_staging.glob("*.parquet"))) == 1
    assert len(list(feb_staging.glob("*.parquet"))) == 1

    # 2. 执行收敛落盘 (finalize)
    storage.finalize(table_id, mode="append")

    # 验证正式数据文件存在，且 .staging 已被自动物理排空
    jan_file = temp_data_dir / "parquet" / table_id / "year=2024" / "month=01" / "data.parquet"
    feb_file = temp_data_dir / "parquet" / table_id / "year=2024" / "month=02" / "data.parquet"
    assert jan_file.exists()
    assert feb_file.exists()
    assert not jan_staging.exists()
    assert not feb_staging.exists()

    # 3. 验证物理巡检函数
    total_bars = storage.get_total_bars(table_id)
    assert total_bars == 3

    symbols = storage.get_all_symbols(table_id)
    assert symbols == ["sh.600000", "sz.000001"]

    min_ts, max_ts = storage.get_global_time_range(table_id)
    assert min_ts == 1705282200000
    assert max_ts == 1707960600000

    # 验证 Map-Reduce 分治去重时间戳
    unique_tss = storage.get_unique_timestamps(table_id)
    assert unique_tss == [1705282200000, 1707960600000]

    # 4. 验证增量更新覆盖 (append mode with duplicate timestamp, keep="last")
    df_update = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1705282200000],
        "open": [99.0],
        "close": [99.9],
        "volume": [8888.0]
    })
    storage.write_series(table_id, df_update)
    storage.finalize(table_id, mode="append")

    # 读回 2024-01 数据，验证已覆盖为 99.9 且总行数保持不变
    jan_df = storage.read_series(table_id, symbol="sh.600000", year=2024, month=1)
    assert len(jan_df) == 1
    assert jan_df["close"][0] == 99.9
    assert storage.get_total_bars(table_id) == 3


def test_parquet_yearly_storage_backward_compatibility(temp_data_dir):
    """验证 partition='year' 模式下存量年度大表逻辑绝对兼容且正常落盘"""
    table_id = "test.kline.1d.mock"
    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(table_id, "parquet", {
        "table_id": table_id,
        "category": "timeseries",
        "format": "parquet",
        "partition": "year",
        "layout": "hive",
        "schema": {"symbol": "String", "timestamp": "Int64", "close": "Float64"},
        "statistics": {}
    })

    storage = ParquetStorage(
        data_dir=str(temp_data_dir / "parquet"),
        category="timeseries",
        partition="year"
    )

    df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1705282200000],  # 2024
        "close": [10.0]
    })
    storage.write_series(table_id, df)
    storage.finalize(table_id)

    # 验证存为 year=2024/data.parquet (非 month)
    yearly_file = temp_data_dir / "parquet" / table_id / "year=2024" / "data.parquet"
    assert yearly_file.exists()
    assert storage.get_total_bars(table_id) == 1
    assert storage.get_unique_timestamps(table_id) == [1705282200000]
