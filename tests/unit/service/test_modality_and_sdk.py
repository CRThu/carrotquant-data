"""
tests/unit/service/test_modality_and_sdk.py

三模态共享内核 (cq.data.service.modality) 与 Python SDK (timeseries/events/fields) 单元测试。
"""

from unittest.mock import patch

import numpy as np
import polars as pl
import pytest

import cq.data
from cq.data.config.settings import settings
from cq.data.service.data_writer import DataWriter


def test_timeseries_read_scan_matrix_and_static_adj_precedence(tmp_path, monkeypatch):
    """验证 timeseries.read / scan / matrix 语义寻址、静态 adj 优先直读与动态后复权"""
    monkeypatch.setattr(settings, "data_dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    df_raw = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00", "2024-06-06T15:00:00.000+08:00"],
        "timestamp": [1717570800000, 1717657200000],
        "open": [10.0, 10.5],
        "close": [10.5, 11.0],
        "volume": [1000.0, 1200.0],
    })
    df_factor = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "back_adj_factor": [1.5],
    })
    writer.write("ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite")
    writer.write("ashare.adj_factor.baostock", df_factor, category="events", formats=["parquet"], mode="overwrite")

    # 1. raw read & scan
    res_raw = cq.data.timeseries.read(market="ashare", domain="kline", source="tdx", symbols="sh.600000")
    assert res_raw["close"].to_list() == [10.5, 11.0]

    lf_raw = cq.data.timeseries.scan(market="ashare", domain="kline", source="tdx", symbols="sh.600000")
    assert isinstance(lf_raw, pl.LazyFrame)
    assert lf_raw.collect().height == 2

    # 2. 动态后复权 read / scan / matrix
    res_adj = cq.data.timeseries.read(
        market="ashare", domain="kline", source="tdx", adj="adj", symbols="sh.600000", columns=["timestamp", "close"]
    )
    assert res_adj.columns == ["timestamp", "close"]
    assert res_adj["close"].to_list() == pytest.approx([15.75, 16.5])

    lf_adj = cq.data.timeseries.scan(
        market="ashare", domain="kline", source="tdx", adj="adj", factor_source="baostock", symbols="sh.600000"
    )
    assert isinstance(lf_adj, pl.LazyFrame)
    assert lf_adj.collect()["close"].to_list() == pytest.approx([15.75, 16.5])

    mat_adj = cq.data.timeseries.matrix(
        fields=["close", "volume"],
        table_id="ashare.kline.1d.raw.tdx",
        adj="adj",
        symbols="sh.600000",
    )
    assert mat_adj["close"][:, 0].tolist() == pytest.approx([15.75, 16.5])
    assert mat_adj["volume"][:, 0].tolist() == [1000.0, 1200.0]

    # 3. 静态 adj 表存在时优先直读静态表
    writer.write(
        "ashare.kline.1d.adj.baostock",
        df_raw.with_columns(pl.lit(88.0).alias("close")),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
    )
    res_static = cq.data.timeseries.read(market="ashare", domain="kline", source="baostock", adj="adj", symbols="sh.600000")
    assert res_static["close"].to_list() == [88.0, 88.0]

    mat_static = cq.data.timeseries.matrix(fields="close", market="ashare", domain="kline", source="baostock", adj="adj", symbols="sh.600000")
    assert mat_static["close"][:, 0].tolist() == [88.0, 88.0]


def test_timeseries_empty_and_error_branches(tmp_path, monkeypatch):
    """验证 timeseries 空表短路、非法 adj 模式、缺失因子表与模态不匹配报错"""
    monkeypatch.setattr(settings, "data_dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    writer.write(
        "aindex.kline.1d.raw.baostock",
        pl.DataFrame({
            "symbol": ["sh.000001"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "close": [3100.0],
        }),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.adj_factor.baostock",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "back_adj_factor": [1.5],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.kline.1d.raw.tdx",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "close": [10.0],
        }),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
    )

    with pytest.raises(ValueError, match="Unsupported adjustment mode"):
        cq.data.timeseries.read(table_id="aindex.kline.1d.raw.baostock", adj="qfq")

    with pytest.raises(ValueError, match="not supported"):
        cq.data.timeseries.read(market="aindex", domain="kline", adj="adj")

    with pytest.raises(ValueError, match="not supported"):
        cq.data.timeseries.matrix(fields="close", market="aindex", domain="kline", adj="adj")

    # 空结果集短路不抛错
    empty_df = cq.data.timeseries.read(table_id="ashare.kline.1d.raw.tdx", adj="adj", symbols="sh.999999")
    assert empty_df.is_empty()

    empty_mat = cq.data.timeseries.matrix(fields="close", table_id="ashare.kline.1d.raw.tdx", adj="adj", symbols="sh.999999")
    assert empty_mat.shape[0] == 0


def test_events_and_fields_sdk_and_modality_mismatch(tmp_path, monkeypatch):
    """验证 events.{read, scan, matrix}、fields.{read, scan} 与模态不匹配拦截"""
    monkeypatch.setattr(settings, "data_dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    writer.write(
        "ashare.adj_factor.baostock",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "back_adj_factor": [1.5],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.concept.eastmoney",
        pl.DataFrame({
            "symbol": ["sh.600000", "sz.000001"],
            "board_code": ["BK0612", "BK0999"],
            "board_name": ["低空经济", "人工智能"],
        }),
        category="fields",
        formats=["parquet"],
        mode="overwrite",
    )

    # events read / scan / matrix
    ev_df = cq.data.events.read(market="ashare", domain="adj_factor", symbols="sh.600000")
    assert ev_df["back_adj_factor"].to_list() == [1.5]
    assert cq.data.events.scan(table_id="ashare.adj_factor.baostock").collect().height == 1

    ev_mat = cq.data.events.matrix(
        fields="back_adj_factor",
        dates=np.array([1717570800000], dtype=np.int64),
        symbols=["sh.600000"],
        market="ashare",
        domain="adj_factor",
    )
    assert ev_mat["back_adj_factor"][0, 0] == pytest.approx(1.5)

    # fields read / scan
    fld_df = cq.data.fields.read(market="ashare", domain="concept")
    assert fld_df.height == 2
    assert cq.data.fields.scan(table_id="ashare.concept.eastmoney").collect().height == 2

    # 模态不匹配 -> ValueError
    with pytest.raises(ValueError, match="belongs to category"):
        cq.data.fields.read(table_id="ashare.adj_factor.baostock")
    with pytest.raises(ValueError, match="belongs to category"):
        cq.data.events.read(table_id="ashare.concept.eastmoney")
