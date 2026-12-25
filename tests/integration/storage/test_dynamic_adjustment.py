"""
tests/integration/test_dynamic_adjustment.py

集成测试：动态后复权全链路端到端验证 (跨年份存储、历史截断继承、高频分钟线与跨源组装)。
"""

import numpy as np
import polars as pl
import pytest
from pathlib import Path

import cq.data
from cq.data.storage.storage_factory import StorageFactory
from cq.data.service.metadata_manager import MetadataManager


@pytest.fixture
def populated_kline_and_factor_storage(temp_data_dir):
    """
    在临时存储目录中写入真实跨年份的 K 线与复权因子数据：
    - 2023 年: 2023-05-10 除权送股，back_adj_factor = 1.2
    - 2024 年: 2024-06-03 除权送股，back_adj_factor = 1.5
    - K 线数据涵盖 2023 与 2024 年的多只股票
    """
    data_dir = str(temp_data_dir)
    meta_mgr = MetadataManager(data_dir)

    # 1. 准备复权因子数据 (ashare.adj_factor.baostock)
    factor_df_2023 = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2023-05-10T15:00:00.000+08:00"],
        "timestamp": [1683702000000],
        "back_adj_factor": [1.2],
    }, schema={
        "symbol": pl.String,
        "datetime": pl.String,
        "timestamp": pl.Int64,
        "back_adj_factor": pl.Float64,
    })

    factor_df_2024 = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001"],
        "datetime": ["2024-06-03T15:00:00.000+08:00", "2024-06-04T15:00:00.000+08:00"],
        "timestamp": [1717398000000, 1717484400000],
        "back_adj_factor": [1.5, 2.0],
    }, schema={
        "symbol": pl.String,
        "datetime": pl.String,
        "timestamp": pl.Int64,
        "back_adj_factor": pl.Float64,
    })

    storage_pq_ev = StorageFactory.get_storage("parquet", data_dir=data_dir, category="event")
    storage_pq_ev.write_event("ashare.adj_factor.baostock", factor_df_2023)
    storage_pq_ev.write_event("ashare.adj_factor.baostock", factor_df_2024)
    storage_pq_ev.finalize("ashare.adj_factor.baostock")

    meta_mgr.save("ashare.adj_factor.baostock", "parquet", {
        "version": 1,
        "table_id": "ashare.adj_factor.baostock",
        "category": "events",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "baostock",
        "attrs": {"market": "ashare", "domain": "adj_factor", "source": "baostock"},
        "schema": {"symbol": "String", "datetime": "String", "timestamp": "Int64", "back_adj_factor": "Float64"},
        "statistics": {"start_datetime": "2023-05-10T15:00:00.000+08:00", "end_datetime": "2024-06-04T15:00:00.000+08:00", "total_rows": 3}
    })

    # 2. 准备 Baostock 原始日线 K 线数据 (ashare.kline.1d.raw.baostock)
    kline_df_2024 = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000", "sz.000001", "sh.688001"],
        "datetime": [
            "2024-06-01T15:00:00.000+08:00",
            "2024-06-05T15:00:00.000+08:00",
            "2024-06-05T15:00:00.000+08:00",
            "2024-06-05T15:00:00.000+08:00",
        ],
        "timestamp": [1717225200000, 1717570800000, 1717570800000, 1717570800000],
        "open": [10.0, 10.5, 20.0, 50.0],
        "high": [10.2, 10.8, 20.5, 51.0],
        "low": [9.8, 10.2, 19.5, 49.0],
        "close": [10.0, 10.4, 20.0, 50.0],
        "volume": [1000.0, 1200.0, 2000.0, 500.0],
        "amount": [10000.0, 12480.0, 40000.0, 25000.0],
        "trade_status": ["1", "1", "1", "1"],
    }, schema={
        "symbol": pl.String,
        "datetime": pl.String,
        "timestamp": pl.Int64,
        "open": pl.Float64,
        "high": pl.Float64,
        "low": pl.Float64,
        "close": pl.Float64,
        "volume": pl.Float64,
        "amount": pl.Float64,
        "trade_status": pl.String,
    })

    storage_pq_ts = StorageFactory.get_storage("parquet", data_dir=data_dir, category="timeseries")
    storage_pq_ts.write_series("ashare.kline.1d.raw.baostock", kline_df_2024)
    storage_pq_ts.finalize("ashare.kline.1d.raw.baostock")

    meta_mgr.save("ashare.kline.1d.raw.baostock", "parquet", {
        "version": 1,
        "table_id": "ashare.kline.1d.raw.baostock",
        "category": "timeseries",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "baostock",
        "attrs": {"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"},
        "schema": {
            "symbol": "String", "datetime": "String", "timestamp": "Int64",
            "open": "Float64", "high": "Float64", "low": "Float64", "close": "Float64",
            "volume": "Float64", "amount": "Float64", "trade_status": "String"
        },
        "statistics": {
            "start_datetime": "2024-06-01T15:00:00.000+08:00",
            "end_datetime": "2024-06-05T15:00:00.000+08:00",
            "total_rows": 4,
            "symbol_count": 3
        }
    })

    # 3. 准备 TDX 原始 1 分钟高频 K 线数据 (ashare.kline.1m.raw.tdx)
    tdx_min_df_2024 = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000"],
        "datetime": [
            "2024-06-05T09:30:00.000+08:00",
            "2024-06-05T09:31:00.000+08:00",
        ],
        "timestamp": [1717551000000, 1717551060000],
        "open": [10.5, 10.6],
        "high": [10.6, 10.7],
        "low": [10.4, 10.5],
        "close": [10.5, 10.6],
        "volume": [100.0, 120.0],
        "amount": [1050.0, 1272.0],
    }, schema={
        "symbol": pl.String,
        "datetime": pl.String,
        "timestamp": pl.Int64,
        "open": pl.Float64,
        "high": pl.Float64,
        "low": pl.Float64,
        "close": pl.Float64,
        "volume": pl.Float64,
        "amount": pl.Float64,
    })

    storage_pq_ts.write_series("ashare.kline.1m.raw.tdx", tdx_min_df_2024)
    storage_pq_ts.finalize("ashare.kline.1m.raw.tdx")

    meta_mgr.save("ashare.kline.1m.raw.tdx", "parquet", {
        "version": 1,
        "table_id": "ashare.kline.1m.raw.tdx",
        "category": "timeseries",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "tdx",
        "attrs": {"market": "ashare", "domain": "kline", "freq": "1m", "adj": "raw", "source": "tdx"},
        "schema": {
            "symbol": "String", "datetime": "String", "timestamp": "Int64",
            "open": "Float64", "high": "Float64", "low": "Float64", "close": "Float64",
            "volume": "Float64", "amount": "Float64"
        },
        "statistics": {
            "start_datetime": "2024-06-05T09:30:00.000+08:00",
            "end_datetime": "2024-06-05T09:31:00.000+08:00",
            "total_rows": 2,
            "symbol_count": 1
        }
    })

    return temp_data_dir


def test_end_to_end_default_raw_zero_io(populated_kline_and_factor_storage):
    """端到端验证：默认 get() 参数为 raw，直读原始物理价格，不触发因子表计算。"""
    df_raw = cq.data.timeseries.read(market="ashare", domain="kline", 
        symbols="sh.600000",
        start_date="2024-06-01",
        end_date="2024-06-05"
    )
    assert not df_raw.is_empty()
    assert df_raw["close"].to_list() == [10.0, 10.4]
    assert df_raw["volume"].to_list() == [1000.0, 1200.0]


def test_end_to_end_dynamic_adj_with_history_truncation(populated_kline_and_factor_storage):
    """端到端验证：显式指定 adj='adj'，仅查 2024-06 月切片，正确跨年份继承 2023 年历史累计因子并折算。"""
    df_adj = cq.data.timeseries.read(market="ashare", domain="kline", 
        symbols="sh.600000",
        adj="adj",
        start_date="2024-06-01",
        end_date="2024-06-05"
    )
    assert not df_adj.is_empty()
    # 2024-06-01 继承 2023-05-10 的 1.2 因子 -> 10.0 * 1.2 = 12.0
    # 2024-06-05 匹配 2024-06-03 的 1.5 因子 -> 10.4 * 1.5 = 15.6
    assert df_adj["close"].to_list() == pytest.approx([12.0, 15.6])
    assert df_adj["open"].to_list() == pytest.approx([12.0, 15.75])
    # 非价格列严格保持不变
    assert df_adj["volume"].to_list() == [1000.0, 1200.0]
    assert df_adj["trade_status"].to_list() == ["1", "1"]


def test_end_to_end_tdx_1m_high_freq_dynamic_adjustment(populated_kline_and_factor_storage):
    """端到端验证：TDX 1m 超高频分笔行情 + Baostock 因子表动态复权。"""
    df_tdx_adj = cq.data.timeseries.read(market="ashare", domain="kline", 
        freq="1m",
        adj="adj",
        source="tdx",
        symbols="sh.600000",
        start_date="2024-06-05",
        end_date="2024-06-05"
    )
    assert not df_tdx_adj.is_empty()
    # 2024-06-05 当日 1m bar 共享 1.5 因子 -> 10.5 * 1.5 = 15.75, 10.6 * 1.5 = 15.90
    assert df_tdx_adj["close"].to_list() == pytest.approx([15.75, 15.90])
    assert df_tdx_adj["open"].to_list() == pytest.approx([15.75, 15.90])
    assert df_tdx_adj["volume"].to_list() == [100.0, 120.0]


def test_end_to_end_subnew_stock_fallback(populated_kline_and_factor_storage):
    """端到端验证：次新股 (sh.688001) 无因子记录时，复权调用自动保底 1.0，价格不变。"""
    df_subnew = cq.data.timeseries.read(market="ashare", domain="kline", 
        symbols="sh.688001",
        adj="adj",
        start_date="2024-06-01",
        end_date="2024-06-05"
    )
    assert not df_subnew.is_empty()
    assert df_subnew["close"].to_list() == [50.0]
    assert df_subnew["open"].to_list() == [50.0]


def test_end_to_end_static_adj_precedence(populated_kline_and_factor_storage, temp_data_dir):
    """端到端验证：当本地已同步静态 adj 表时，优先 0 Join 直读静态表"""
    data_dir = str(temp_data_dir)
    meta_mgr = MetadataManager(data_dir)
    storage_pq_ts = StorageFactory.get_storage("parquet", data_dir=data_dir, category="timeseries")

    # 写入静态 adj 数据 (假设 close 值为 99.0 以明确区分动态计算)
    static_adj_df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "open": [99.0],
        "high": [100.0],
        "low": [98.0],
        "close": [99.0],
        "volume": [1200.0],
        "amount": [12480.0],
        "trade_status": ["1"],
    }, schema={
        "symbol": pl.String,
        "datetime": pl.String,
        "timestamp": pl.Int64,
        "open": pl.Float64,
        "high": pl.Float64,
        "low": pl.Float64,
        "close": pl.Float64,
        "volume": pl.Float64,
        "amount": pl.Float64,
        "trade_status": pl.String,
    })

    storage_pq_ts.write_series("ashare.kline.1d.adj.baostock", static_adj_df)
    storage_pq_ts.finalize("ashare.kline.1d.adj.baostock")
    meta_mgr.save("ashare.kline.1d.adj.baostock", "parquet", {
        "version": 1,
        "table_id": "ashare.kline.1d.adj.baostock",
        "category": "timeseries",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "baostock",
        "attrs": {"market": "ashare", "domain": "kline", "freq": "1d", "adj": "adj", "source": "baostock"},
        "schema": {
            "symbol": "String", "datetime": "String", "timestamp": "Int64",
            "open": "Float64", "high": "Float64", "low": "Float64", "close": "Float64",
            "volume": "Float64", "amount": "Float64", "trade_status": "String"
        },
        "statistics": {"start_datetime": "2024-06-05T15:00:00.000+08:00", "end_datetime": "2024-06-05T15:00:00.000+08:00", "total_rows": 1}
    })

    # 调用 get(adj="adj") -> 优先直读静态 adj 表
    df_res = cq.data.timeseries.read(market="ashare", domain="kline", 
        symbols="sh.600000",
        adj="adj",
        start_date="2024-06-05",
        end_date="2024-06-05"
    )
    assert not df_res.is_empty()
    assert df_res["close"].to_list() == [99.0]


def test_end_to_end_matrix_adjustment_1d_1m_and_aetf(populated_kline_and_factor_storage, temp_data_dir):
    """端到端验证：ashare/aetf get_matrix(adj='adj') 在 1d、1m 跨源以及 factor 复用上的全链路"""
    data_dir = str(temp_data_dir)
    meta_mgr = MetadataManager(data_dir)
    storage_pq_ts = StorageFactory.get_storage("parquet", data_dir=data_dir, category="timeseries")
    storage_pq_ev = StorageFactory.get_storage("parquet", data_dir=data_dir, category="event")

    # 1. A 股 1d 动态后复权矩阵（跨年历史 1.2 -> 1.5，次新股 sh.688001 保底 1.0）
    m_1d = cq.data.timeseries.matrix(market="ashare", domain="kline", 
        fields=["open", "close", "volume"],
        freq="1d",
        adj="adj",
        symbols=["sh.600000", "sz.000001", "sh.688001"],
        source="baostock",
        start_date="2024-06-01",
        end_date="2024-06-05",
    )
    assert m_1d.shape == (2, 3)
    assert m_1d.symbols == ["sh.600000", "sz.000001", "sh.688001"]
    # sh.600000 (idx=0): 2024-06-01 close=10.0*1.2=12.0; 2024-06-05 close=10.4*1.5=15.6
    assert m_1d["close"][0, 0] == pytest.approx(12.0)
    assert m_1d["close"][1, 0] == pytest.approx(15.6)
    # sz.000001 (idx=1): 2024-06-05 close=20.0*2.0=40.0
    assert m_1d["close"][1, 1] == pytest.approx(40.0)
    # sh.688001 (idx=2): 2024-06-05 close=50.0*1.0=50.0
    assert m_1d["close"][1, 2] == pytest.approx(50.0)
    # volume 保持物理原样
    assert m_1d["volume"][1, 0] == pytest.approx(1200.0)

    # 2. A 股 1m (TDX) 自动回退到 Baostock 日频因子复用
    m_1m_raw = cq.data.timeseries.matrix(market="ashare", domain="kline", 
        fields=["close", "volume"],
        freq="1m",
        adj="raw",
        symbols="sh.600000",
        source="tdx",
        start_date="2024-06-01",
        end_date="2024-06-05",
    )
    m_1m_adj = cq.data.timeseries.matrix(market="ashare", domain="kline", 
        fields=["close", "volume"],
        freq="1m",
        adj="adj",
        symbols="sh.600000",
        source="tdx",
        start_date="2024-06-01",
        end_date="2024-06-05",
    )
    factors = cq.data.DataAdjuster.load_factors(
        dates=m_1m_raw.dates,
        symbols=m_1m_raw.symbols,
        factor_table_id="ashare.adj_factor.baostock",
    )
    m_reused = factors.apply(m_1m_raw, inplace=False)
    assert np.allclose(m_1m_adj["close"], m_reused["close"])
    assert m_1m_adj["volume"][:, 0].tolist() == m_1m_raw["volume"][:, 0].tolist()

    # 3. 写入 ETF 1d 行情与因子，验证 aetf.kline.get_matrix(adj='adj') 对称行为
    etf_kline = pl.DataFrame({
        "symbol": ["sh.510300", "sh.510300"],
        "datetime": ["2024-06-03T15:00:00.000+08:00", "2024-06-04T15:00:00.000+08:00"],
        "timestamp": [1717398000000, 1717484400000],
        "open": [3.5, 3.6],
        "close": [3.55, 3.65],
        "volume": [10000.0, 12000.0],
    })
    storage_pq_ts.write_series("aetf.kline.1d.raw.stockdb", etf_kline)
    storage_pq_ts.finalize("aetf.kline.1d.raw.stockdb")
    meta_mgr.save("aetf.kline.1d.raw.stockdb", "parquet", {
        "version": 1,
        "table_id": "aetf.kline.1d.raw.stockdb",
        "category": "timeseries",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "stockdb",
        "attrs": {"market": "aetf", "domain": "kline", "freq": "1d", "adj": "raw", "source": "stockdb"},
        "schema": {
            "symbol": "String", "datetime": "String", "timestamp": "Int64",
            "open": "Float64", "close": "Float64", "volume": "Float64",
        },
        "statistics": {
            "start_datetime": "2024-06-03T15:00:00.000+08:00",
            "end_datetime": "2024-06-04T15:00:00.000+08:00",
            "total_rows": 2,
        },
    })

    etf_factor = pl.DataFrame({
        "symbol": ["sh.510300"],
        "datetime": ["2024-06-04T15:00:00.000+08:00"],
        "timestamp": [1717484400000],
        "back_adj_factor": [1.1],
    })
    storage_pq_ev.write_event("aetf.adj_factor.stockdb", etf_factor)
    storage_pq_ev.finalize("aetf.adj_factor.stockdb")
    meta_mgr.save("aetf.adj_factor.stockdb", "parquet", {
        "version": 1,
        "table_id": "aetf.adj_factor.stockdb",
        "category": "events",
        "format": "parquet",
        "timezone": "Asia/Shanghai",
        "provider": "stockdb",
        "attrs": {"market": "aetf", "domain": "adj_factor", "source": "stockdb"},
        "schema": {"symbol": "String", "datetime": "String", "timestamp": "Int64", "back_adj_factor": "Float64"},
        "statistics": {
            "start_datetime": "2024-06-04T15:00:00.000+08:00",
            "end_datetime": "2024-06-04T15:00:00.000+08:00",
            "total_rows": 1,
        },
    })

    m_etf = cq.data.timeseries.matrix(market="aetf", domain="kline", 
        fields=["open", "close", "volume"],
        freq="1d",
        adj="adj",
        symbols="sh.510300",
        source="stockdb",
    )
    assert m_etf["close"][:, 0].tolist() == pytest.approx([3.55, 3.65 * 1.1])
    assert m_etf["volume"][:, 0].tolist() == [10000.0, 12000.0]

    # 4. 不传 kline_prefix，纯按结构化维度 (market/freq/kline_source) 解析并动态复权
    m_by_dims = cq.data.DataAdjuster.resolve_matrix(
        market="aetf",
        freq="1d",
        kline_source="stockdb",
        fields=["close"],
        adj="adj",
        symbols="sh.510300",
    )
    assert m_by_dims["close"][:, 0].tolist() == pytest.approx([3.55, 3.65 * 1.1])


def test_end_to_end_5m_csv_aetf_1m_aindex_and_factor_source(populated_kline_and_factor_storage, temp_data_dir):
    """端到端验证：5m 频率、CSV 格式复权、AETF 1m、AIndex 多周期及显式 factor_source 切换。"""
    from cq.data.service.writer import DataWriter

    writer = DataWriter(data_dir=temp_data_dir)

    # 1. 写入 ashare 5m raw (tdx) 与 5m static adj (baostock)
    df_5m_tdx = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000"],
        "datetime": ["2024-06-05T09:35:00.000+08:00", "2024-06-05T09:40:00.000+08:00"],
        "timestamp": [1717551300000, 1717551600000],
        "open": [10.0, 10.2],
        "close": [10.2, 10.4],
        "volume": [500.0, 600.0],
    })
    writer.write(
        "ashare.kline.5m.raw.tdx", df_5m_tdx, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "5m", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )

    df_5m_adj_bs = df_5m_tdx.with_columns(pl.lit(77.0).alias("close"))
    writer.write(
        "ashare.kline.5m.adj.baostock", df_5m_adj_bs, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "5m", "adj": "adj", "source": "baostock"}, tz="Asia/Shanghai",
    )

    # 5m 动态复权 (tdx + baostock 1.5 因子) & 5m 静态直读 (baostock)
    df_5m_dyn = cq.data.timeseries.read(market="ashare", domain="kline", freq="5m", adj="adj", source="tdx", symbols="sh.600000")
    assert df_5m_dyn["close"].to_list() == pytest.approx([10.2 * 1.5, 10.4 * 1.5])
    m_5m_dyn = cq.data.timeseries.matrix(market="ashare", domain="kline", fields="close", freq="5m", adj="adj", source="tdx", symbols="sh.600000")
    assert m_5m_dyn["close"][:, 0].tolist() == pytest.approx([10.2 * 1.5, 10.4 * 1.5])

    df_5m_static = cq.data.timeseries.read(market="ashare", domain="kline", freq="5m", adj="adj", source="baostock", symbols="sh.600000")
    assert df_5m_static["close"].to_list() == [77.0, 77.0]

    # 2. 显式 factor_source="stockdb" 跨源因子切换
    df_stockdb_factor = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "back_adj_factor": [2.5],
    })
    writer.write(
        "ashare.adj_factor.stockdb", df_stockdb_factor, category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "stockdb"}, tz="Asia/Shanghai",
    )

    df_cross = cq.data.timeseries.read(market="ashare", domain="kline", 
        freq="5m", adj="adj", source="tdx", factor_source="stockdb", symbols="sh.600000"
    )
    assert df_cross["close"].to_list() == pytest.approx([10.2 * 2.5, 10.4 * 2.5])
    m_cross = cq.data.timeseries.matrix(market="ashare", domain="kline", 
        fields="close", freq="5m", adj="adj", source="tdx", factor_source="stockdb", symbols="sh.600000"
    )
    assert m_cross["close"][:, 0].tolist() == pytest.approx([10.2 * 2.5, 10.4 * 2.5])

    # 3. CSV 格式下的动态复权 (get + get_matrix)
    df_csv_kline = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "open": [10.0],
        "close": [10.4],
        "volume": [1200.0],
    })
    writer.write(
        "ashare.kline.1d.raw.tdx", df_csv_kline, category="timeseries", formats=["csv"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write("ashare.adj_factor.baostock", pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "back_adj_factor": [1.5],
    }), category="events", formats=["csv"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"}, tz="Asia/Shanghai",
    )

    df_csv_adj = cq.data.timeseries.read(
        market="ashare", domain="kline", freq="1d", adj="adj", source="tdx", format="csv", factor_source="baostock", symbols="sh.600000"
    )
    assert df_csv_adj["close"].to_list() == pytest.approx([10.4 * 1.5])
    m_csv_adj = cq.data.timeseries.matrix(market="ashare", domain="kline", 
        fields="close", freq="1d", adj="adj", source="tdx", format="csv", factor_source="baostock", symbols="sh.600000"
    )
    assert m_csv_adj["close"][0, 0] == pytest.approx(10.4 * 1.5)

    # 4. AETF 1d & 1m get(adj='adj') 与 get_matrix(freq='1m', adj='adj')
    etf_1m = pl.DataFrame({
        "symbol": ["sh.510300", "sh.510300"],
        "datetime": ["2024-06-04T09:31:00.000+08:00", "2024-06-04T09:32:00.000+08:00"],
        "timestamp": [1717464660000, 1717464720000],
        "open": [3.6, 3.62],
        "close": [3.62, 3.65],
        "volume": [1000.0, 1100.0],
    })
    writer.write(
        "aetf.kline.1m.raw.stockdb", etf_1m, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "aetf", "domain": "kline", "freq": "1m", "adj": "raw", "source": "stockdb"}, tz="Asia/Shanghai",
    )
    writer.write("aetf.adj_factor.stockdb", pl.DataFrame({
        "symbol": ["sh.510300"],
        "datetime": ["2024-06-04T15:00:00.000+08:00"],
        "timestamp": [1717484400000],
        "back_adj_factor": [1.1],
    }), category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "aetf", "domain": "adj_factor", "source": "stockdb"}, tz="Asia/Shanghai",
    )

    df_etf_1m = cq.data.timeseries.read(market="aetf", domain="kline", freq="1m", adj="adj", symbols="sh.510300")
    assert df_etf_1m["close"].to_list() == pytest.approx([3.62 * 1.1, 3.65 * 1.1])
    m_etf_1m = cq.data.timeseries.matrix(market="aetf", domain="kline", fields="close", freq="1m", adj="adj", symbols="sh.510300")
    assert m_etf_1m["close"][:, 0].tolist() == pytest.approx([3.62 * 1.1, 3.65 * 1.1])

    # 5. AIndex 1d (baostock) 与 5m/1m (tdx) 真实读取
    idx_1d = pl.DataFrame({
        "symbol": ["sh.000001"],
        "datetime": ["2024-06-04T15:00:00.000+08:00"],
        "timestamp": [1717484400000],
        "close": [3100.0],
    })
    writer.write(
        "aindex.kline.1d.raw.baostock", idx_1d, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "aindex", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"}, tz="Asia/Shanghai",
    )
    writer.write(
        "aindex.kline.1m.raw.tdx", etf_1m.with_columns(pl.lit("sh.000001").alias("symbol"), pl.lit(3105.0).alias("close")),
        category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "aindex", "domain": "kline", "freq": "1m", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )

    assert cq.data.timeseries.read(market="aindex", domain="kline", freq="1d", symbols="sh.000001")["close"].to_list() == [3100.0]
    assert cq.data.timeseries.read(market="aindex", domain="kline", freq="1m", source="tdx", symbols="sh.000001")["close"].to_list() == [3105.0, 3105.0]

