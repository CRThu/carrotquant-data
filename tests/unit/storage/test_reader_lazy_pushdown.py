import shutil
import tempfile
from pathlib import Path
import polars as pl
import pytest

from cq.data.service.reader import DataReader
from cq.data.service.writer import DataWriter


@pytest.fixture
def temp_env():
    d = tempfile.mkdtemp(prefix="cq_test_reader_lazy_")
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


def test_reader_lazy_pushdown_and_monthly_pruning(temp_env):
    """测试 DataReader 在月度 Hive 布局下的物理目录剪枝、谓词下推与列投影下推"""
    table_id = "ashare.kline.1m.mock"
    writer = DataWriter(data_dir=temp_env)

    # 1. 构造 2024-01、2024-02、2024-03 跨 3 个月的数据
    # 2024-01-10 09:30:00 -> 1704850200000 ("2024-01-10")
    # 2024-02-10 09:30:00 -> 1707528600000 ("2024-02-10")
    # 2024-03-10 09:30:00 -> 1710034200000 ("2024-03-10")
    df = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001", "sh.600000", "sz.000001", "sh.600000", "sz.000001"],
        "timestamp": [
            1704850200000, 1704850200000,
            1707528600000, 1707528600000,
            1710034200000, 1710034200000
        ],
        "open": [10.0, 15.0, 11.0, 16.0, 12.0, 17.0],
        "close": [10.5, 15.5, 11.5, 16.5, 12.5, 17.5],
        "volume": [100.0, 200.0, 300.0, 400.0, 500.0, 600.0]
    })

    # 使用 partition="month" 写入并落盘
    res = writer.write(
        table_id=table_id,
        df=df,
        category="timeseries",
        formats="parquet",
        partition="month",
        tz="UTC",
    )
    assert res["status"] == "success"

    # 验证物理落盘目录为月度结构
    p_jan = temp_env / f"{table_id}.parquet" / "year=2024" / "month=01" / "data.parquet"
    p_feb = temp_env / f"{table_id}.parquet" / "year=2024" / "month=02" / "data.parquet"
    p_mar = temp_env / f"{table_id}.parquet" / "year=2024" / "month=03" / "data.parquet"
    assert p_jan.exists()
    assert p_feb.exists()
    assert p_mar.exists()

    reader = DataReader(data_dir=temp_env)

    # 2. 测试数据源解析模式：依据元数据自动匹配月度 Hive Pattern
    source = reader._resolve_parquet_source(table_id=table_id)
    assert source is not None
    assert source.replace("\\", "/").endswith("year=*/month=*/*.parquet")

    # 3. 测试切片读取 + 谓词下推 (symbol 过滤)
    df_sym = reader.read_series(
        table_id=table_id,
        symbols=["sh.600000"],
        start_date="2024-02-01",
        end_date="2024-02-28"
    )
    assert len(df_sym) == 1
    assert df_sym["symbol"][0] == "sh.600000"
    assert df_sym["close"][0] == 11.5

    # 4. 测试列投影下推 (Projection Pushdown)
    df_proj = reader.read_series(
        table_id=table_id,
        symbols=["sh.600000"],
        columns=["timestamp", "close"]
    )
    assert set(df_proj.columns) == {"timestamp", "close"}
    assert len(df_proj) == 3

    # 5. 测试跨月份且无 symbol 过滤的时间切片
    df_slice = reader.read_series(
        table_id=table_id,
        start_date="2024-01-01",
        end_date="2024-02-28"
    )
    # 1月与2月共 4 行
    assert len(df_slice) == 4

    # 6. 测试单边时间区间谓词下推 (仅 start_date 或仅 end_date)
    df_only_start = reader.read_series(table_id, start_date="2024-02-01")
    # 应只命中 2024-02 与 2024-03 (4 行)
    assert len(df_only_start) == 4
    assert all("2024-01" not in s for s in df_only_start["datetime"].to_list())

    df_only_end = reader.read_series(table_id, end_date="2024-02-28")
    # 应只命中 2024-01 与 2024-02 (4 行)
    assert len(df_only_end) == 4
    assert all("2024-03" not in s for s in df_only_end["datetime"].to_list())

    # 7. 测试列投影包含不存在列的防御过滤
    df_safe_cols = reader.read_series(
        table_id=table_id,
        symbols=["sh.600000"],
        columns=["timestamp", "close", "non_existent_column"]
    )
    assert set(df_safe_cols.columns) == {"timestamp", "close"}
    assert len(df_safe_cols) == 3
