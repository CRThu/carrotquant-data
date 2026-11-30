import shutil
import tempfile
from pathlib import Path
import polars as pl
import pytest

from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.service.data_reader import DataReader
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
        data_dir=str(temp_data_dir), format_suffix=True,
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
    jan_staging = temp_data_dir / f"{table_id}.parquet" / "year=2024" / "month=01" / ".staging"
    feb_staging = temp_data_dir / f"{table_id}.parquet" / "year=2024" / "month=02" / ".staging"
    assert jan_staging.exists()
    assert feb_staging.exists()
    assert len(list(jan_staging.glob("*.parquet"))) == 1
    assert len(list(feb_staging.glob("*.parquet"))) == 1

    # 2. 执行收敛落盘 (finalize)
    storage.finalize(table_id, mode="append")

    # 验证正式数据文件存在，且 .staging 已被自动物理排空
    jan_file = temp_data_dir / f"{table_id}.parquet" / "year=2024" / "month=01" / "data.parquet"
    feb_file = temp_data_dir / f"{table_id}.parquet" / "year=2024" / "month=02" / "data.parquet"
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
        data_dir=str(temp_data_dir), format_suffix=True,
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
    yearly_file = temp_data_dir / f"{table_id}.parquet" / "year=2024" / "data.parquet"
    assert yearly_file.exists()
    assert storage.get_total_bars(table_id) == 1
    assert storage.get_unique_timestamps(table_id) == [1705282200000]


def test_parquet_daily_storage_and_data_reader(temp_data_dir):
    """验证 partition='day' 无元数据物理探测、.staging 共存隔离、统计方法、cleanup 与 DataReader 查询"""
    table_id = "test.snapshot.day"
    storage = ParquetStorage(
        data_dir=str(temp_data_dir), format_suffix=True,
        category="timeseries",
        partition="day",
        tz="Asia/Shanghai",
        compression_level=7,
    )

    # 2026-11-26 09:31:00+08:00 与 2026-11-27 09:31:00+08:00
    ts_26 = 1795656660000
    ts_27 = 1795743060000
    df = pl.DataFrame({
        "symbol": ["sz.000001", "sh.600000", "sh.600000"],
        "timestamp": [ts_26, ts_26, ts_27],
        "price": [11.2, 10.5, 10.8],
    })
    storage.write_series(table_id, df)

    day26_staging = temp_data_dir / f"{table_id}.parquet" / "year=2026" / "month=11" / "day=26" / ".staging"
    day27_staging = temp_data_dir / f"{table_id}.parquet" / "year=2026" / "month=11" / "day=27" / ".staging"
    assert day26_staging.exists()
    assert day27_staging.exists()

    # 仅存在 .staging 且无正式 data.parquet 与 metadata.json 时，DataReader 应干净返回空表
    reader = DataReader(data_dir=str(temp_data_dir))
    assert reader.read_series(table_id).is_empty()

    # 仅归档 26 日，27 日 .staging 保持不变
    storage.finalize(table_id, mode="append", staging_filter=lambda sd: sd.parent.name == "day=26")
    day26_file = temp_data_dir / f"{table_id}.parquet" / "year=2026" / "month=11" / "day=26" / "data.parquet"
    day27_file = temp_data_dir / f"{table_id}.parquet" / "year=2026" / "month=11" / "day=27" / "data.parquet"
    assert day26_file.exists()
    assert not day26_staging.exists()
    assert day27_staging.exists()
    assert not day27_file.exists()

    # day=26 已归档 + day=27/.staging 共存且无 metadata.json 时，DataReader 只读取正式分区而不污染 .staging
    partial_df = reader.read_series(table_id)
    assert len(partial_df) == 2
    assert partial_df["symbol"].to_list() == ["sh.600000", "sz.000001"]
    assert storage.get_total_bars(table_id) == 2

    # 再归档 27 日
    storage.finalize(table_id, mode="append")
    assert day27_file.exists()
    assert not day27_staging.exists()

    # 验证 ParquetStorage 自身统计（无 metadata.json 下 read_series 应显式拒绝，写入 metadata.json 后正常读回）
    assert storage.get_total_bars(table_id) == 3
    assert storage.get_all_symbols(table_id) == ["sh.600000", "sz.000001"]
    assert storage.get_global_time_range(table_id) == (ts_26, ts_27)
    assert storage.get_unique_timestamps(table_id) == [ts_26, ts_27]
    with pytest.raises(RuntimeError, match="Metadata not found"):
        storage.read_series(table_id, year=2026, month=11, day=26)

    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(table_id, "parquet", {
        "table_id": table_id,
        "category": "timeseries",
        "format": "parquet",
        "partition": "day",
        "layout": "hive",
        "schema": {"symbol": "String", "timestamp": "Int64", "price": "Float64"},
        "statistics": {},
    })
    assert len(storage.read_series(table_id, year=2026, month=11, day=26)) == 2

    # 验证无 metadata.json 下 DataReader 物理探测切片读回
    res_all = reader.read_series(table_id, symbols=["sh.600000"])
    assert len(res_all) == 2
    assert res_all["price"].to_list() == [10.5, 10.8]

    res_27 = reader.read_series(table_id, start_date="2026-11-27", end_date="2026-11-27")
    assert len(res_27) == 1
    assert res_27["price"][0] == 10.8

    # 再写一批进入 .staging 后执行 cleanup() 应清理全部未提交暂存目录
    storage.write_series(table_id, df)
    assert day26_staging.exists()
    storage.cleanup(table_id)
    assert not day26_staging.exists()
    assert not day27_staging.exists()


def test_parquet_daily_timezone_boundary_and_dot_ancestor(temp_data_dir):
    """验证跨 UTC/上海时区日界切分与含 . / _ 前缀父级路径下的正式文件探测。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    ancestor_root = temp_data_dir / ".cq_hidden" / "_sub_dir"
    storage = ParquetStorage(
        data_dir=str(ancestor_root),
        category="timeseries",
        partition="day",
        tz="Asia/Shanghai",
        format_suffix=True,
    )
    table_id = "test.tz.day"
    # 2026-11-26 17:30:00 UTC == 2026-11-27 01:30:00+08:00 (必须归入 day=27)
    ts_utc_prev = int(datetime(2026, 11, 26, 17, 30, 0, tzinfo=ZoneInfo("UTC")).timestamp() * 1000)
    df = pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [ts_utc_prev], "price": [12.3]})
    storage.write_series(table_id, df)
    storage.finalize(table_id, mode="append")

    expected_file = ancestor_root / f"{table_id}.parquet" / "year=2026" / "month=11" / "day=27" / "data.parquet"
    assert expected_file.is_file()
    assert storage.get_total_bars(table_id) == 1
    assert storage.get_all_symbols(table_id) == ["sh.600000"]


def test_parquet_monthly_event_with_dedup_keys(temp_data_dir):
    """验证 EV 月度分区、多 .staging 分片同日覆盖与 Null/Float64 跨日合并兼容性"""
    table_id = "test.event.monthly"
    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(table_id, "parquet", {
        "table_id": table_id,
        "category": "event",
        "format": "parquet",
        "partition": "month",
        "layout": "hive",
        "schema": {"trade_date": "String", "symbol": "String", "timestamp": "Int64", "val": "Float64"},
        "statistics": {},
    })

    storage = ParquetStorage(
        data_dir=str(temp_data_dir), format_suffix=True,
        category="event",
        partition="month",
        tz="Asia/Shanghai",
    )

    df_d1 = pl.DataFrame({
        "trade_date": ["2026-11-26", "2026-11-26"],
        "symbol": ["sh.600000", "sz.000001"],
        "timestamp": [1795676400000, 1795676400000],
        "val": [1.0, 2.0],
    })
    # 同一天连续写入两批 .staging 再一次性 finalize，应保留最新一批的完整截面
    df_d1_newer_stage = pl.DataFrame({
        "trade_date": ["2026-11-26", "2026-11-26"],
        "symbol": ["sh.600000", "sz.000002"],
        "timestamp": [1795676400000, 1795676400000],
        "val": [8.8, 7.7],
    })
    storage.write_event(table_id, df_d1)
    storage.write_event(table_id, df_d1_newer_stage)
    storage.finalize(table_id, mode="append", sort_keys=["trade_date", "symbol"], dedup_keys=["trade_date"])

    df_d2 = pl.DataFrame({
        "trade_date": ["2026-11-27"],
        "symbol": ["sh.600000"],
        "timestamp": [1795762800000],
        "val": [3.0],
    })
    storage.write_event(table_id, df_d2)
    storage.finalize(table_id, mode="append", sort_keys=["trade_date", "symbol"], dedup_keys=["trade_date"])

    # 新分片全为空 (pl.Null) 与既有 Float64 文件合并时不应因 Float64 -> Null 强转崩溃
    df_d3_all_null = pl.DataFrame({
        "trade_date": ["2026-11-28"],
        "symbol": ["sh.600000"],
        "timestamp": [1795849200000],
        "val": [None],
    })
    storage.write_event(table_id, df_d3_all_null)
    storage.finalize(table_id, mode="append", sort_keys=["trade_date", "symbol"], dedup_keys=["trade_date"])

    # 重写 2026-11-26，仅保留 1 条记录；应覆盖 26 日全部旧记录但保留 27、28 日
    df_d1_retry = pl.DataFrame({
        "trade_date": ["2026-11-26"],
        "symbol": ["sh.600000"],
        "timestamp": [1795676400000],
        "val": [9.9],
    })
    storage.write_event(table_id, df_d1_retry)
    storage.finalize(table_id, mode="append", sort_keys=["trade_date", "symbol"], dedup_keys=["trade_date"])

    monthly_df = storage.read_event(table_id, year=2026, month=11)
    assert len(monthly_df) == 3
    assert monthly_df.schema["val"] == pl.Float64
    assert monthly_df.filter(pl.col("trade_date") == "2026-11-26")["val"].to_list() == [9.9]
    assert monthly_df.filter(pl.col("trade_date") == "2026-11-27")["val"].to_list() == [3.0]
    assert monthly_df.filter(pl.col("trade_date") == "2026-11-28")["val"].to_list() == [None]
