"""
tests/unit/service/test_metadata_reader.py

元数据探查服务 (MetadataReader) 单元测试
"""

import json
import pytest
import polars as pl
from cq.data.service.writer import DataWriter
from cq.data.service.metadata_reader import (
    MetadataReader,
    list_series_tables,
    list_event_tables,
    list_formats,
    list_symbols,
    get_time_range,
    get_schema,
    get_row_count
)
from cq.data.storage.storage_factory import StorageFactory
from cq.data.service.metadata_manager import MetadataManager
from cq.data.utils.time_utils import parse_date_to_ts, ts_to_iso


@pytest.fixture
def mock_storage_env(temp_data_dir):
    """在临时目录初始化模拟元数据与数据文件"""
    ts_table = "ashare.kline.1d.raw.baostock"
    ev_table = "ashare.dragon_tiger.eastmoney"

    ts1 = parse_date_to_ts("2023-01-01")
    ts2 = parse_date_to_ts("2024-06-30")

    # 1. 模拟 TS 时序数据 (Parquet & CSV)
    df_ts = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001"],
        "timestamp": [ts1, ts2],
        "datetime": [ts_to_iso(ts1), ts_to_iso(ts2)],
        "close": [10.0, 12.5]
    })
    
    pq_ts = StorageFactory.get_storage("parquet", str(temp_data_dir), "timeseries")
    pq_ts.write_series(ts_table, df_ts)
    pq_ts.finalize(ts_table)

    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(ts_table, "parquet", {
        "category": "timeseries",
        "schema": {
            "symbol": "String",
            "timestamp": "Int64",
            "datetime": "String",
            "close": "Float64"
        },
        "statistics": {
            "start_timestamp": ts1,
            "end_timestamp": ts2,
            "start_datetime": ts_to_iso(ts1),
            "end_datetime": ts_to_iso(ts2),
            "total_rows": 2
        }
    })

    # 2. 模拟 EV 事件数据 (Flat Parquet)
    df_ev = pl.DataFrame({
        "symbol": ["sh.600000"],
        "stock_name": ["浦发银行"],
        "buy_amount": [1000000.0]
    })
    pq_ev = StorageFactory.get_storage("parquet", str(temp_data_dir), "events")
    pq_ev.write_event(ev_table, df_ev, mode="overwrite", sort_keys=["symbol"])
    pq_ev.finalize(ev_table, mode="overwrite", sort_keys=["symbol"])

    meta_mgr.save(ev_table, "parquet", {
        "category": "events",
        "schema": {
            "symbol": "String",
            "stock_name": "String",
            "buy_amount": "Float64"
        },
        "statistics": {
            "total_rows": 1
        }
    })

    return ts_table, ev_table


def test_list_series_tables(mock_storage_env, temp_data_dir):
    """测试探查时序表列表"""
    ts_table, _ = mock_storage_env
    tables = list_series_tables(data_dir=temp_data_dir)
    assert ts_table in tables


def test_list_event_tables(mock_storage_env, temp_data_dir):
    """测试探查事件表列表"""
    _, ev_table = mock_storage_env
    tables = list_event_tables(data_dir=temp_data_dir)
    assert ev_table in tables


def test_list_formats(mock_storage_env, temp_data_dir):
    """测试获取表支持的格式"""
    ts_table, _ = mock_storage_env
    formats = list_formats(ts_table, data_dir=temp_data_dir)
    assert "parquet" in formats


def test_list_symbols(mock_storage_env, temp_data_dir):
    """测试获取 symbol 唯一列表"""
    ts_table, _ = mock_storage_env
    symbols = list_symbols(ts_table, data_dir=temp_data_dir)
    assert set(symbols) == {"sh.600000", "sz.000001"}


def test_get_time_range(mock_storage_env, temp_data_dir):
    """测试获取起止 ISO 时间 tuple"""
    ts_table, _ = mock_storage_env
    start_dt, end_dt = get_time_range(ts_table, data_dir=temp_data_dir)
    assert "2023-01-01" in start_dt
    assert "2024-06-30" in end_dt


def test_get_schema(mock_storage_env, temp_data_dir):
    """测试获取 Schema"""
    ts_table, _ = mock_storage_env
    schema = get_schema(ts_table, data_dir=temp_data_dir)
    assert schema.get("close") == "Float64"
    assert schema.get("symbol") == "String"


def test_get_row_count(mock_storage_env, temp_data_dir):
    """测试获取物理行数"""
    ts_table, ev_table = mock_storage_env
    assert get_row_count(ts_table, data_dir=temp_data_dir) == 2
    assert get_row_count(ev_table, data_dir=temp_data_dir) == 1


def test_dual_format_coexistence_with_suffix_isolation(temp_data_dir):
    """验证同表名在 {table_id}.parquet 与 {table_id}.csv 目录下平铺共存且互不覆盖。"""
    from cq.data.service.reader import DataReader
    from cq.data.service.writer import DataWriter

    table_id = "ashare.kline.1d.raw.dual"
    ts1 = parse_date_to_ts("2024-01-02")
    df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [ts1],
        "datetime": [ts_to_iso(ts1)],
        "close": [10.5],
    })

    writer = DataWriter(data_dir=temp_data_dir)
    writer.write(table_id, df, formats=["parquet", "csv"], tz="Asia/Shanghai")

    assert (temp_data_dir / f"{table_id}.parquet" / "metadata.json").is_file()
    assert (temp_data_dir / f"{table_id}.csv" / "metadata.json").is_file()
    assert not (temp_data_dir / "parquet").exists()
    assert not (temp_data_dir / "csv").exists()

    assert set(list_formats(table_id, data_dir=temp_data_dir)) == {"parquet", "csv"}
    assert table_id in list_series_tables(format="parquet", data_dir=temp_data_dir)
    assert table_id in list_series_tables(format="csv", data_dir=temp_data_dir)

    reader = DataReader(data_dir=temp_data_dir)
    df_pq = reader.read_series(table_id, format="parquet")
    df_csv = reader.read_series(table_id, format="csv")
    assert df_pq["close"].to_list() == [10.5]
    assert df_csv["close"].to_list() == [10.5]


def test_decoupled_dir_name_and_duplicate_table_fail(temp_data_dir):
    """验证外层目录名与内部 table_id 解耦识别，且重复表直接抛错提醒（点号开头备份目录跳过）。"""
    from cq.data.service.reader import DataReader
    from cq.data.service.writer import DataWriter

    table_id = "ashare.kline.1d.raw.aliased"
    ts1 = parse_date_to_ts("2024-01-03")
    df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [ts1],
        "datetime": [ts_to_iso(ts1)],
        "close": [11.2],
    })

    writer = DataWriter(data_dir=temp_data_dir)
    writer.write(table_id, df, formats=["parquet"], tz="Asia/Shanghai")

    # 将外层目录重命名为完全无关的别名目录
    orig_dir = temp_data_dir / f"{table_id}.parquet"
    alias_dir = temp_data_dir / "my_custom_alias_dir"
    orig_dir.rename(alias_dir)

    assert table_id in list_series_tables(data_dir=temp_data_dir)
    assert list_formats(table_id, data_dir=temp_data_dir) == ["parquet"]
    read_df = DataReader(data_dir=temp_data_dir).read_series(table_id)
    assert read_df["close"].to_list() == [11.2]

    # 以 '.' 开头的备份目录应被安全忽略，不触发重复告警
    import shutil
    shutil.copytree(alias_dir, temp_data_dir / ".bak_copy")
    assert DataReader(data_dir=temp_data_dir).read_series(table_id)["close"].to_list() == [11.2]

    # 同一 data_dir 下出现两份非隐藏目录声明相同 (table_id, format) 时记录警告并优先选用首个目录
    dup_dir = temp_data_dir / table_id
    shutil.copytree(alias_dir, dup_dir)
    assert table_id in list_series_tables(data_dir=temp_data_dir)
    assert DataReader(data_dir=temp_data_dir).read_series(table_id)["close"].to_list() == [11.2]


def test_metadata_attrs_persistence_and_find_tables(temp_data_dir):
    """验证 attrs 持久化至 metadata.json，且 MetadataReader 支持 get_attrs 与 find_tables 数据集识别。"""
    ts1 = parse_date_to_ts("2024-01-03")
    df_kline = pl.DataFrame({
        "symbol": ["AAPL"],
        "timestamp": [ts1],
        "datetime": [ts_to_iso(ts1)],
        "close": [185.0],
    })
    df_factor = pl.DataFrame({
        "symbol": ["AAPL"],
        "timestamp": [ts1],
        "datetime": [ts_to_iso(ts1)],
        "back_adj_factor": [1.05],
    })

    writer = DataWriter(data_dir=temp_data_dir)
    writer.write(
        "us.kline.1d.raw.custom",
        df_kline,
        category="timeseries",
        formats=["parquet"],
        attrs={"market": "us", "domain": "kline", "freq": "1d", "adj": "raw"},
        tz="America/New_York",
    )
    writer.write(
        "us.adj_factor.custom",
        df_factor,
        category="events",
        formats=["parquet"],
        attrs={"market": "us", "domain": "adj_factor"},
        tz="America/New_York",
    )
    # 已在 ProviderManager 注册的表未显式传 attrs 时自动继承 TableSpec.attrs
    from cq.data.provider.provider_manager import ProviderManager
    ProviderManager.ensure_builtin_provider("baostock")
    writer.write(
        "ashare.kline.1d.raw.baostock",
        df_kline.with_columns(pl.lit("sh.600000").alias("symbol")),
        category="timeseries",
        formats=["parquet"],
    )

    meta_raw = json.loads((temp_data_dir / "us.kline.1d.raw.custom.parquet" / "metadata.json").read_text(encoding="utf-8"))
    assert meta_raw["attrs"] == {"market": "us", "domain": "kline", "freq": "1d", "adj": "raw"}

    mr = MetadataReader(data_dir=temp_data_dir)
    assert mr.get_attrs("us.kline.1d.raw.custom") == {
        "market": "us",
        "domain": "kline",
        "freq": "1d",
        "adj": "raw",
    }
    assert mr.get_attrs("ashare.kline.1d.raw.baostock").get("market") == "ashare"
    assert mr.find_tables(market="us") == ["us.adj_factor.custom", "us.kline.1d.raw.custom"]
    assert mr.find_tables(market="us", domain="kline", freq="1d") == ["us.kline.1d.raw.custom"]
    assert mr.find_tables(market="nonexistent") == []

    # None 过滤条件应被忽略；历史未写 attrs 的表命中空过滤但不命中非空属性过滤
    writer.write(
        "legacy.no_attrs.custom",
        df_kline,
        category="timeseries",
        formats=["csv"],
        tz="UTC",
    )
    assert mr.get_attrs("legacy.no_attrs.custom", format="csv") == {}
    assert "legacy.no_attrs.custom" in mr.find_tables(format="csv")
    assert "legacy.no_attrs.custom" not in mr.find_tables(format="csv", market="us")
    assert mr.find_tables(format="parquet", market="us", freq=None) == [
        "us.adj_factor.custom",
        "us.kline.1d.raw.custom",
    ]
    with pytest.raises(ValueError, match="Unsupported format"):
        mr.find_tables(format="json", market="us")
