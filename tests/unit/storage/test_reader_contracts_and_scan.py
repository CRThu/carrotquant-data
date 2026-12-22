"""
tests/unit/storage/test_reader_contracts_and_scan.py

测试 Reader 抽象契约 (Protocol)、LazyFrame 惰性扫描 (series / events / fields)、
Parquet/CSV 排序一致性、CSV 重复扫盘修复与 DataReader 实例缓存。
"""

import shutil
import tempfile
from pathlib import Path
from unittest.mock import patch

import numpy as np
import polars as pl
import pytest

from cq.data.config import settings
from cq.data.service.models import MatrixData
from cq.data.service.protocols import DataReaderProtocol, MetadataReaderProtocol
from cq.data.service.reader import (
    DataReader,
    get_data_reader,
    read_events_as_matrix,
    read_fields,
    read_matrix,
    scan_events,
    scan_fields,
    scan_series,
)
from cq.data.service.writer import DataWriter
from cq.data.service.metadata_reader import MetadataReader
from cq.data.storage.csv_storage import CSVStorage
from cq.data.utils.time_utils import parse_date_to_ts, ts_to_iso


@pytest.fixture
def temp_env():
    d = tempfile.mkdtemp(prefix="cq_test_reader_contracts_")
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


def _write_dual_format_series(root: Path, table_id: str) -> None:
    ts_2023_1 = parse_date_to_ts("2023-05-01")
    ts_2023_2 = parse_date_to_ts("2023-05-02")
    ts_2024_1 = parse_date_to_ts("2024-01-15")

    # 故意打乱写入顺序（sz 在前、2024 在前）以验证读取排序归一化
    df = pl.DataFrame(
        {
            "symbol": [
                "sz.000001",
                "sh.600000",
                "sz.000001",
                "sh.600000",
                "sz.000001",
                "sh.600000",
            ],
            "timestamp": [
                ts_2024_1,
                ts_2024_1,
                ts_2023_2,
                ts_2023_2,
                ts_2023_1,
                ts_2023_1,
            ],
            "datetime": [
                ts_to_iso(ts_2024_1),
                ts_to_iso(ts_2024_1),
                ts_to_iso(ts_2023_2),
                ts_to_iso(ts_2023_2),
                ts_to_iso(ts_2023_1),
                ts_to_iso(ts_2023_1),
            ],
            "open": [15.8, 10.8, 15.1, 10.1, 14.8, 9.8],
            "close": [16.0, 11.0, 15.2, 10.2, 15.0, 10.0],
        }
    )

    writer = DataWriter(data_dir=root)
    res = writer.write(
        table_id=table_id,
        df=df,
        category="timeseries",
        formats=["parquet", "csv"],
        mode="overwrite",
        tz="UTC",
    )
    assert res["status"] == "success"


def _write_dual_format_events(root: Path, table_id: str) -> None:
    ts_2023 = parse_date_to_ts("2023-06-15")
    ts_2024_a = parse_date_to_ts("2024-02-01")
    ts_2024_b = parse_date_to_ts("2024-03-01")

    df = pl.DataFrame(
        {
            "symbol": ["sz.000001", "sh.600000", "sh.600000"],
            "timestamp": [ts_2024_b, ts_2023, ts_2024_a],
            "datetime": [ts_to_iso(ts_2024_b), ts_to_iso(ts_2023), ts_to_iso(ts_2024_a)],
            "buy_amount": [300.0, 100.0, 200.0],
        }
    )

    writer = DataWriter(data_dir=root)
    res = writer.write(
        table_id=table_id,
        df=df,
        category="events",
        formats=["parquet", "csv"],
        mode="overwrite",
        tz="UTC",
    )
    assert res["status"] == "success"


def _write_dual_format_fields(root: Path, table_id: str) -> None:
    df = pl.DataFrame(
        {
            "symbol": ["sh.600000", "sz.000001", "sh.600036"],
            "board_code": ["BK001", "BK001", "BK002"],
            "board_name": ["银行", "银行", "煤炭"],
        }
    )

    writer = DataWriter(data_dir=root)
    res = writer.write(
        table_id=table_id,
        df=df,
        category="fields",
        formats=["parquet", "csv"],
        mode="overwrite",
    )
    assert res["status"] == "success"


def test_reader_protocol_compliance(temp_env):
    """验证 DataReader 与 MetadataReader 满足 runtime_checkable Protocol 契约"""
    assert isinstance(DataReader(data_dir=temp_env), DataReaderProtocol)
    assert isinstance(MetadataReader(data_dir=temp_env), MetadataReaderProtocol)


def test_scan_series_returns_lazyframe_and_supports_chaining(temp_env):
    """验证 scan_series 返回未物化的 LazyFrame 且支持下游表达式拼接"""
    table_id = "ashare.kline.1d.mock"
    _write_dual_format_series(temp_env, table_id)

    lf = scan_series(
        table_id=table_id,
        symbols=["sh.600000"],
        columns=["symbol", "timestamp", "close"],
        data_dir=temp_env,
    )
    assert isinstance(lf, pl.LazyFrame)

    df = lf.with_columns((pl.col("close") * 2.0).alias("double_close")).collect()
    assert len(df) == 3
    assert df["double_close"].to_list() == [20.0, 20.4, 22.0]


def test_scan_missing_table_returns_empty_lazyframe(temp_env):
    """验证不存在的表在 scan_series / scan_events / scan_fields 下安全返回空 LazyFrame"""
    lf_ts = scan_series("non.existent.table", data_dir=temp_env)
    lf_ev = scan_events("non.existent.event", data_dir=temp_env)
    lf_fd = scan_fields("non.existent.field", data_dir=temp_env)
    assert isinstance(lf_ts, pl.LazyFrame)
    assert isinstance(lf_ev, pl.LazyFrame)
    assert isinstance(lf_fd, pl.LazyFrame)
    assert lf_ts.collect().is_empty()
    assert lf_ev.collect().is_empty()
    assert lf_fd.collect().is_empty()


def test_parquet_and_csv_sort_order_consistency(temp_env):
    """验证 Parquet 与 CSV 分支在相同查询下返回完全一致的 ["symbol", "timestamp"] 排序"""
    table_id = "ashare.kline.1d.mock"
    _write_dual_format_series(temp_env, table_id)

    reader = DataReader(data_dir=temp_env)
    df_pq = reader.read_series(table_id=table_id, format="parquet")
    df_csv = reader.read_series(table_id=table_id, format="csv")

    assert df_pq["symbol"].to_list() == [
        "sh.600000",
        "sh.600000",
        "sh.600000",
        "sz.000001",
        "sz.000001",
        "sz.000001",
    ]
    assert df_csv["symbol"].to_list() == df_pq["symbol"].to_list()
    assert df_csv["timestamp"].to_list() == df_pq["timestamp"].to_list()
    assert df_csv["close"].to_list() == df_pq["close"].to_list()


def test_csv_branch_scans_symbols_once_and_projects_cleanly(temp_env):
    """验证 CSV 多年度读取仅调用一次 get_all_symbols，且纯数值列投影仍能正确过滤与排序"""
    table_id = "ashare.kline.1d.mock"
    _write_dual_format_series(temp_env, table_id)

    reader = DataReader(data_dir=temp_env)
    with patch.object(CSVStorage, "get_all_symbols", wraps=CSVStorage.get_all_symbols, autospec=True) as spy:
        df = reader.read_series(
            table_id=table_id,
            start_date="2023-01-01",
            end_date="2024-12-31",
            columns=["close"],
            format="csv",
        )
        assert spy.call_count == 1

    assert df.columns == ["close"]
    assert df["close"].to_list() == [10.0, 10.2, 11.0, 15.0, 15.2, 16.0]


@pytest.mark.parametrize("fmt", ["parquet", "csv"])
def test_scan_and_read_events_across_formats(temp_env, fmt):
    """验证 scan_events / read_events 在 Parquet 与 CSV 下的过滤、排序与列投影"""
    table_id = "ashare.dragon_tiger.mock"
    _write_dual_format_events(temp_env, table_id)

    lf = scan_events(
        table_id=table_id,
        symbols=["sh.600000"],
        start_date="2024-01-01",
        end_date="2024-12-31",
        columns=["symbol", "buy_amount"],
        format=fmt,
        data_dir=temp_env,
    )
    assert isinstance(lf, pl.LazyFrame)
    df = lf.collect()
    assert df.columns == ["symbol", "buy_amount"]
    assert len(df) == 1
    assert df["buy_amount"][0] == 200.0

    # 全量读取应按 timestamp 升序
    df_all = DataReader(data_dir=temp_env).read_events(table_id=table_id, format=fmt)
    assert df_all["buy_amount"].to_list() == [100.0, 200.0, 300.0]


@pytest.mark.parametrize("fmt", ["parquet", "csv"])
def test_scan_and_read_fields_across_formats(temp_env, fmt):
    """验证 scan_fields / read_fields 在 Parquet 与 CSV 下的过滤、投影与链式计算"""
    table_id = "ashare.board.mock"
    _write_dual_format_fields(temp_env, table_id)

    lf = scan_fields(
        table_id=table_id,
        symbols=["sh.600000", "sh.600036"],
        columns=["symbol", "board_name"],
        format=fmt,
        data_dir=temp_env,
    )
    assert isinstance(lf, pl.LazyFrame)
    df_filtered = lf.filter(pl.col("board_name") == "银行").collect()
    assert df_filtered.columns == ["symbol", "board_name"]
    assert df_filtered["symbol"].to_list() == ["sh.600000"]

    df_all = read_fields(table_id=table_id, format=fmt, data_dir=temp_env)
    assert len(df_all) == 3


def test_get_data_reader_caches_by_data_dir_and_mounts(temp_env, monkeypatch):
    """验证 get_data_reader 按 (data_dir, mounts) 精确区分缓存实例"""
    r1 = get_data_reader(temp_env)
    r2 = get_data_reader(temp_env)
    assert r1 is r2

    other_dir = temp_env / "other"
    other_dir.mkdir()
    r3 = get_data_reader(other_dir)
    assert r3 is not r1

    monkeypatch.setattr(settings.offline.storage, "dir", str(temp_env))
    monkeypatch.setattr(settings, "mounts", [])
    m1 = get_data_reader()
    monkeypatch.setattr(settings, "mounts", [str(other_dir)])
    m2 = get_data_reader()
    assert m1 is not m2


@pytest.mark.parametrize("fmt", ["parquet", "csv"])
def test_read_matrix_alignment_nan_and_tensor(temp_env, fmt):
    """验证 read_matrix 在停牌缺失场景下的网格对齐、NaN 填充与 3D 张量堆叠"""
    table_id = "ashare.kline.1d.suspended"
    t1 = parse_date_to_ts("2024-01-02")
    t2 = parse_date_to_ts("2024-01-03")
    t3 = parse_date_to_ts("2024-01-04")

    # sz.000001 在 t2 停牌（缺行）
    df = pl.DataFrame(
        {
            "symbol": ["sh.600000", "sz.000001", "sh.600000", "sh.600000", "sz.000001"],
            "timestamp": [t1, t1, t2, t3, t3],
            "datetime": [ts_to_iso(t1), ts_to_iso(t1), ts_to_iso(t2), ts_to_iso(t3), ts_to_iso(t3)],
            "open": [10.0, 20.0, 10.5, 11.0, 21.0],
            "close": [10.2, 20.2, 10.7, 11.2, 21.2],
        }
    )
    writer = DataWriter(data_dir=temp_env)
    writer.write(table_id=table_id, df=df, category="timeseries", formats=[fmt], mode="overwrite", tz="UTC")

    m = read_matrix(
        table_id=table_id,
        fields=["open", "close"],
        format=fmt,
        data_dir=temp_env,
    )
    assert isinstance(m, MatrixData)
    assert m.shape == (3, 2)
    assert m.symbols == ["sh.600000", "sz.000001"]
    assert m.dates.tolist() == [t1, t2, t3]
    assert m.fields == ["open", "close"]

    close = m["close"]
    assert close.dtype == np.float64
    assert close[0, 0] == pytest.approx(10.2)
    assert close[1, 0] == pytest.approx(10.7)
    assert np.isnan(close[1, 1])
    assert close[2, 1] == pytest.approx(21.2)

    mask = m.valid_mask("close")
    assert mask.tolist() == [[True, True], [True, False], [True, True]]

    assert m.to_numpy(["close"]).shape == (3, 2)
    tensor_3d = m.to_numpy()
    assert tensor_3d.shape == (3, 2, 2)
    assert tensor_3d[2, 1, 0] == pytest.approx(21.0)
    assert tensor_3d[2, 1, 1] == pytest.approx(21.2)


def test_read_matrix_float32_and_memory_order(temp_env):
    """验证 read_matrix 支持 float32 及 C/F 行列内存连续性"""
    table_id = "ashare.kline.1d.mock"
    _write_dual_format_series(temp_env, table_id)

    m_c = read_matrix(
        table_id=table_id,
        fields="close",
        dtype=np.float32,
        order="C",
        data_dir=temp_env,
    )
    assert m_c["close"].dtype == np.float32
    assert m_c["close"].flags.c_contiguous is True

    m_f = read_matrix(
        table_id=table_id,
        fields="close",
        dtype=np.float32,
        order="F",
        data_dir=temp_env,
    )
    assert m_f["close"].dtype == np.float32
    assert m_f["close"].flags.f_contiguous is True


def test_read_matrix_empty_and_validation_errors(temp_env):
    """验证 read_matrix 对空表返回 (0, N) 及非法参数显式抛错"""
    m_empty = read_matrix(
        table_id="non.existent.table",
        fields=["close"],
        symbols=["sz.000001", "sh.600000"],
        data_dir=temp_env,
    )
    assert m_empty.shape == (0, 2)
    assert m_empty.symbols == ["sh.600000", "sz.000001"]
    assert m_empty["close"].shape == (0, 2)

    table_id = "ashare.kline.1d.mock"
    _write_dual_format_series(temp_env, table_id)

    with pytest.raises(ValueError, match="fields must not be empty"):
        read_matrix(table_id=table_id, fields=[], data_dir=temp_env)

    with pytest.raises(ValueError, match="Unsupported memory order"):
        read_matrix(table_id=table_id, fields=["close"], order="X", data_dir=temp_env)

    with pytest.raises(KeyError, match="non_existent_col"):
        read_matrix(table_id=table_id, fields=["non_existent_col"], data_dir=temp_env)


def test_read_events_as_matrix_day_alignment_weekend_ffill_and_intraday(temp_env):
    """验证 read_events_as_matrix：历史前向填充、周末事件顺延、新股 1.0 保底与日内多 Bar 映射"""
    factor_table = "ashare.adj_factor.mock"
    # sh.600000: 历史 2023-12-01 因子 1.5；周末 2024-01-06(周六) 除权变成 2.0 -> 应顺延到 2024-01-08(周一) 生效
    # sz.000001: 无任何除权事件 -> 应保底 1.0
    ts_hist = parse_date_to_ts("2023-12-01")
    ts_wknd = parse_date_to_ts("2024-01-06")
    df_factor = pl.DataFrame(
        {
            "symbol": ["sh.600000", "sh.600000"],
            "timestamp": [ts_hist, ts_wknd],
            "datetime": [ts_to_iso(ts_hist), ts_to_iso(ts_wknd)],
            "back_adj_factor": [1.5, 2.0],
        }
    )
    DataWriter(data_dir=temp_env).write(
        table_id=factor_table,
        df=df_factor,
        category="events",
        formats=["parquet"],
        mode="overwrite",
        tz="UTC",
    )

    # 模拟 1m 日内多 Bar 目标时间轴：2024-01-05 两根 Bar + 2024-01-08 两根 Bar
    d_fri = parse_date_to_ts("2024-01-05")
    d_mon = parse_date_to_ts("2024-01-08")
    target_dates = np.array(
        [
            d_fri + 31 * 60_000,
            d_fri + 32 * 60_000,
            d_mon + 31 * 60_000,
            d_mon + 32 * 60_000,
        ],
        dtype=np.int64,
    )
    m = read_events_as_matrix(
        table_id=factor_table,
        fields="back_adj_factor",
        dates=target_dates,
        symbols=["sh.600000", "sz.000001"],
        align_by="day",
        ffill=True,
        fill_value=1.0,
        data_dir=temp_env,
    )
    assert m.shape == (4, 2)
    assert m["back_adj_factor"][:, 0].tolist() == [1.5, 1.5, 2.0, 2.0]
    assert m["back_adj_factor"][:, 1].tolist() == [1.0, 1.0, 1.0, 1.0]


def test_ashare_kline_get_matrix_dynamic_adjustment(temp_env, monkeypatch):
    """验证 cq.data.timeseries.matrix(adj='adj') 自动将价格列乘以对齐复权因子矩阵，且不触碰 volume"""
    import cq.data

    monkeypatch.setattr(settings.offline.storage, "dir", str(temp_env))
    monkeypatch.setattr(settings, "mounts", [str(temp_env)])

    raw_table = "ashare.kline.1d.raw.baostock"
    factor_table = "ashare.adj_factor.baostock"
    t1 = parse_date_to_ts("2024-01-05")
    t2 = parse_date_to_ts("2024-01-08")

    writer = DataWriter(data_dir=temp_env)
    writer.write(
        table_id=raw_table,
        df=pl.DataFrame(
            {
                "symbol": ["sh.600000", "sh.600000"],
                "timestamp": [t1, t2],
                "datetime": [ts_to_iso(t1), ts_to_iso(t2)],
                "open": [10.0, 10.0],
                "close": [10.0, 10.0],
                "volume": [1000.0, 2000.0],
            }
        ),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"},
        tz="Asia/Shanghai",
    )
    writer.write(
        table_id=factor_table,
        df=pl.DataFrame(
            {
                "symbol": ["sh.600000", "sh.600000"],
                "timestamp": [t1, t2],
                "datetime": [ts_to_iso(t1), ts_to_iso(t2)],
                "back_adj_factor": [1.5, 2.0],
            }
        ),
        category="events",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"},
        tz="Asia/Shanghai",
    )

    m_adj = cq.data.timeseries.matrix(
        fields=["open", "close", "volume"],
        market="ashare",
        domain="kline",
        freq="1d",
        adj="adj",
        symbols="sh.600000",
        source="baostock",
        format="parquet",
    )
    assert m_adj["open"][:, 0].tolist() == [15.0, 20.0]
    assert m_adj["close"][:, 0].tolist() == [15.0, 20.0]
    assert m_adj["volume"][:, 0].tolist() == [1000.0, 2000.0]
