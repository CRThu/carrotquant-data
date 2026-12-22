"""
tests/unit/service/test_modality_and_sdk.py

三模态共享内核 (cq.data.service.query) 与 Python SDK (timeseries/events/fields) 单元测试。
"""

from unittest.mock import patch

import numpy as np
import polars as pl
import pytest

import cq.data
from cq.data.config.settings import settings
from cq.data.service.writer import DataWriter


def test_timeseries_read_scan_matrix_and_static_adj_precedence(tmp_path, monkeypatch):
    """验证 timeseries.read / scan / matrix 语义寻址、静态 adj 优先直读与动态后复权"""
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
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
    writer.write(
        "ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.adj_factor.baostock", df_factor, category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"}, tz="Asia/Shanghai",
    )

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
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "adj", "source": "baostock"},
        tz="Asia/Shanghai",
    )
    res_static = cq.data.timeseries.read(market="ashare", domain="kline", source="baostock", adj="adj", symbols="sh.600000")
    assert res_static["close"].to_list() == [88.0, 88.0]

    mat_static = cq.data.timeseries.matrix(fields="close", market="ashare", domain="kline", source="baostock", adj="adj", symbols="sh.600000")
    assert mat_static["close"][:, 0].tolist() == [88.0, 88.0]


def test_timeseries_empty_and_error_branches(tmp_path, monkeypatch):
    """验证 timeseries 空表短路、非法 adj 模式、缺失因子表与模态不匹配报错"""
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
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
        attrs={"market": "aindex", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"},
        tz="Asia/Shanghai",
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
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"},
        tz="Asia/Shanghai",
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
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "tdx"},
        tz="Asia/Shanghai",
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
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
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
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"},
        tz="Asia/Shanghai",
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
        attrs={"market": "ashare", "domain": "concept", "source": "eastmoney"},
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


def test_timeseries_scan_adj_is_truly_lazy_and_sort_flag(tmp_path, monkeypatch):
    """验证 timeseries.scan(adj='adj') 真惰性不提前物化、列裁剪生效且 sort=False 跳过排序"""
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    df_raw = pl.DataFrame({
        "symbol": ["sz.000001", "sh.600000"],
        "datetime": ["2024-06-06T15:00:00.000+08:00", "2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717657200000, 1717570800000],
        "open": [20.0, 10.0],
        "close": [21.0, 10.5],
        "volume": [2000.0, 1000.0],
    })
    df_factor = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001"],
        "timestamp": [1717570800000, 1717657200000],
        "back_adj_factor": [1.5, 2.0],
    })
    writer.write(
        "ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.adj_factor.baostock", df_factor, category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"}, tz="Asia/Shanghai",
    )

    # scan(adj="adj") 绝不能触发 read_timeseries 全量物化
    with patch("cq.data.service.query.read_timeseries", side_effect=AssertionError("must stay lazy")):
        lf = cq.data.timeseries.scan(
            table_id="ashare.kline.1d.raw.tdx",
            adj="adj",
            columns=["symbol", "timestamp", "close"],
            sort=False,
        )
        assert isinstance(lf, pl.LazyFrame)
        assert lf.collect_schema().names() == ["symbol", "timestamp", "close"]
        df_res = lf.collect()
        assert df_res.height == 2
        assert dict(zip(df_res["symbol"].to_list(), df_res["close"].to_list())) == {
            "sh.600000": pytest.approx(15.75),
            "sz.000001": pytest.approx(42.0),
        }

    # sort=False vs sort=True 对比（raw 模式）
    df_unsorted = cq.data.timeseries.scan(
        table_id="ashare.kline.1d.raw.tdx",
        adj="raw",
        sort=False,
    ).collect()
    assert df_unsorted.height == 2
    df_sorted = cq.data.timeseries.scan(
        table_id="ashare.kline.1d.raw.tdx",
        adj="raw",
        sort=True,
    ).collect()
    assert df_sorted["symbol"].to_list() == ["sh.600000", "sz.000001"]


def test_adjustment_factors_apply_chunked_and_non_monotonic():
    """验证 AdjustmentFactors 按日切片广播与非单调 dates 兜底分块数值完全一致"""
    from cq.data.service.adjuster import AdjustmentFactors

    d1, d2 = 1717570800000, 1717657200000
    day1 = (d1 + 8 * 3600 * 1000) // (86400 * 1000)
    day2 = (d2 + 8 * 3600 * 1000) // (86400 * 1000)
    factors = AdjustmentFactors(
        daily_days=np.array([day1, day2], dtype=np.int64),
        symbols=["sh.600000", "sz.000001"],
        daily_factors=np.array([[1.5, 2.0], [3.0, 4.0]], dtype=np.float64),
    )

    # 非单调交替日期（触发非连续兜底分支）
    dates_mixed = np.array([d1, d2, d1, d2], dtype=np.int64)
    arr = np.ones((4, 2), dtype=np.float64) * 10.0
    out = factors.apply_array(arr, dates_mixed, inplace=False)
    expected = np.array([
        [15.0, 20.0],
        [30.0, 40.0],
        [15.0, 20.0],
        [30.0, 40.0],
    ])
    np.testing.assert_allclose(out, expected)

    # 连续多日内分钟步（每个交易日多行连续，触发按日切片广播分支）与 MatrixData.apply(inplace=True/False)
    from cq.data.service.models import MatrixData

    dates_intraday = np.array([d1 - 1000, d1, d2 - 1000, d2], dtype=np.int64)
    mat = MatrixData(
        dates=dates_intraday,
        symbols=["sh.600000", "sz.000001"],
        arrays={
            "close": np.ones((4, 2), dtype=np.float64) * 10.0,
            "volume": np.ones((4, 2), dtype=np.float64) * 100.0,
        },
    )
    mat_copy = factors.apply(mat, inplace=False)
    expected_intraday = np.array([
        [15.0, 20.0],
        [15.0, 20.0],
        [30.0, 40.0],
        [30.0, 40.0],
    ])
    np.testing.assert_allclose(mat_copy["close"], expected_intraday)
    np.testing.assert_allclose(mat["close"], np.ones((4, 2)) * 10.0)  # 原矩阵未改
    assert mat_copy["volume"] is mat["volume"]  # 非价格列零拷贝共享

    factors.apply(mat, inplace=True)
    np.testing.assert_allclose(mat["close"], expected_intraday)


def test_top_level_scan_sort_false_and_adjust_lazy_edge_cases(tmp_path, monkeypatch):
    """验证顶层 cq.data.scan(..., sort=False) 与 DataAdjuster.adjust_lazy 边界分支"""
    from cq.data.service.adjuster import DataAdjuster

    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    df_raw = pl.DataFrame({
        "symbol": ["sz.000001", "sh.600000"],
        "timestamp": [1717657200000, 1717570800000],
        "close": [21.0, 10.5],
    })
    writer.write("ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite", tz="Asia/Shanghai")

    lf_top = cq.data.scan("ashare.kline.1d.raw.tdx", columns=["symbol", "close"], sort=False)
    assert lf_top.collect().columns == ["symbol", "close"]

    # adjust_lazy: 空因子或无匹配价格列时原样返回
    lf_res_none = DataAdjuster.adjust_lazy(df_raw.lazy(), None)
    assert lf_res_none.collect().height == 2
    lf_res_no_price = DataAdjuster.adjust_lazy(df_raw.select(["symbol", "timestamp"]).lazy(), df_raw.lazy())
    assert lf_res_no_price.collect().columns == ["symbol", "timestamp"]


def test_memory_preflight_guard(tmp_path, monkeypatch):
    """验证 memory.py 物理内存探测、Polars 体积估算与读取前 MemoryError 拦截"""
    from cq.data.utils import memory as mem_util

    avail = mem_util.get_available_memory()
    assert avail is None or avail > 0

    est_unsorted = mem_util.estimate_polars_memory(1000, {"timestamp": pl.Int64, "close": pl.Float64}, sort=False)
    est_sorted = mem_util.estimate_polars_memory(1000, {"timestamp": pl.Int64, "close": pl.Float64}, sort=True)
    assert est_unsorted == 16000
    assert est_sorted == 32000

    monkeypatch.setattr(mem_util, "get_available_memory", lambda: 1000)
    with pytest.raises(MemoryError, match="预估所需内存"):
        mem_util.ensure_memory_available(900, operation="test_op")

    # 端到端拦截 read_series / read_matrix
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)
    df_raw = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001"],
        "timestamp": [1717570800000, 1717657200000],
        "close": [10.5, 21.0],
    })
    writer.write("ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite", tz="Asia/Shanghai")

    monkeypatch.setattr(mem_util, "get_available_memory", lambda: 10)
    with pytest.raises(MemoryError, match="read_timeseries"):
        cq.data.timeseries.read(table_id="ashare.kline.1d.raw.tdx")
    with pytest.raises(MemoryError, match="read_matrix"):
        cq.data.timeseries.matrix(fields="close", table_id="ashare.kline.1d.raw.tdx")


def test_timeseries_iter_matrix_by_symbols_and_dates(tmp_path, monkeypatch):
    """验证 iter_matrix 按 symbols / dates 流式切分、对齐全局时间轴、动态复权与 step 滑动窗口。"""
    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    # 构造同一天内 4 个分钟级时间戳，且 sz.000002 缺失前两个时间步（模拟次新股/停牌）
    t0 = 1717550700000  # 2024-06-05 09:25
    t1 = 1717551000000  # 2024-06-05 09:30
    t2 = 1717551060000  # 2024-06-05 09:31
    t3 = 1717637400000  # 2024-06-06 09:30

    df_raw = pl.DataFrame({
        "symbol": [
            "sh.600000", "sh.600000", "sh.600000", "sh.600000",
            "sz.000001", "sz.000001", "sz.000001", "sz.000001",
            "sz.000002", "sz.000002",
        ],
        "timestamp": [
            t0, t1, t2, t3,
            t0, t1, t2, t3,
            t2, t3,
        ],
        "close": [
            10.0, 10.5, 11.0, 12.0,
            20.0, 20.5, 21.0, 22.0,
            30.0, 31.0,
        ],
    })
    writer.write(
        "ashare.kline.1m.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1m", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )

    df_fac = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000", "sz.000001", "sz.000002"],
        "timestamp": [t0, t3, t0, t0],
        "back_adj_factor": [1.0, 2.0, 1.5, 3.0],
    })
    writer.write(
        "ashare.adj_factor.baostock", df_fac, category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"}, tz="Asia/Shanghai",
    )

    full_mat = cq.data.timeseries.matrix(
        fields="close",
        table_id="ashare.kline.1m.raw.tdx",
        adj="adj",
        factor_table_id="ashare.adj_factor.baostock",
        dtype=np.float32,
        order="F",
    )

    # 1. by="symbols"：即使第 2 批只含缺失前两步的 sz.000002，dates 仍严格对齐为 4 个全局时间步
    sym_batches = list(
        cq.data.timeseries.iter_matrix(
            fields="close",
            by="symbols",
            batch_size=2,
            table_id="ashare.kline.1m.raw.tdx",
            adj="adj",
            factor_table_id="ashare.adj_factor.baostock",
            dtype=np.float32,
            order="F",
        )
    )
    assert len(sym_batches) == 2
    assert sym_batches[0].symbols == ["sh.600000", "sz.000001"]
    assert sym_batches[1].symbols == ["sz.000002"]
    for b in sym_batches:
        assert np.array_equal(b.dates, full_mat.dates)
        assert b["close"].dtype == np.float32
        assert b["close"].flags["F_CONTIGUOUS"]
    merged_by_sym = np.concatenate([b["close"] for b in sym_batches], axis=1)
    assert np.allclose(merged_by_sym, full_mat["close"], equal_nan=True)

    # 2. by="dates"：按时间步切 2 批（[t0, t1], [t2, t3]），精确截断同日分钟 bar
    date_batches = list(
        cq.data.timeseries.iter_matrix(
            fields="close",
            by="dates",
            batch_size=2,
            table_id="ashare.kline.1m.raw.tdx",
            adj="adj",
            factor_table_id="ashare.adj_factor.baostock",
            dtype=np.float32,
            order="C",
        )
    )
    assert len(date_batches) == 2
    assert list(date_batches[0].dates) == [t0, t1]
    assert list(date_batches[1].dates) == [t2, t3]
    assert date_batches[0]["close"].flags["C_CONTIGUOUS"]
    merged_by_date = np.concatenate([b["close"] for b in date_batches], axis=0)
    assert np.allclose(merged_by_date, full_mat["close"], equal_nan=True)

    # 3. by="dates" + step 滑动重叠窗口：batch_size=3, step=2 -> [t0, t1, t2], [t2, t3]
    sliding_batches = list(
        cq.data.timeseries.iter_matrix(
            fields="close",
            by="dates",
            batch_size=3,
            step=2,
            table_id="ashare.kline.1m.raw.tdx",
            adj="raw",
        )
    )
    assert [list(b.dates) for b in sliding_batches] == [[t0, t1, t2], [t2, t3]]

    # 4. 非法参数与空结果校验
    with pytest.raises(ValueError, match="Unsupported slice axis"):
        list(cq.data.timeseries.iter_matrix(fields="close", by="month", table_id="ashare.kline.1m.raw.tdx"))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="batch_size"):
        list(cq.data.timeseries.iter_matrix(fields="close", batch_size=0, table_id="ashare.kline.1m.raw.tdx"))
    with pytest.raises(ValueError, match="step"):
        list(cq.data.timeseries.iter_matrix(fields="close", step=0, table_id="ashare.kline.1m.raw.tdx"))
    empty_batches = list(
        cq.data.timeseries.iter_matrix(
            fields="close",
            table_id="ashare.kline.1m.raw.tdx",
            start_date="2099-01-01",
        )
    )
    assert empty_batches == []

    # 5. step > batch_size 跨步、batch_size=1、symbols 去重
    step_gt_batches = list(
        cq.data.timeseries.iter_matrix(
            fields="close",
            by="dates",
            batch_size=1,
            step=2,
            table_id="ashare.kline.1m.raw.tdx",
            symbols=["sz.000001", "sh.600000", "sz.000001"],
        )
    )
    assert [list(b.dates) for b in step_gt_batches] == [[t0], [t2]]
    assert step_gt_batches[0].symbols == ["sh.600000", "sz.000001"]


def test_review_defect_fixes_and_hive_pruning(tmp_path, monkeypatch):
    """验证审查发现的严重/中等缺陷修复：缺失因子禁止静默降级、dates 单调校验、索引字段、空列、Hive 分区剪枝与 epoch 边界。"""
    from cq.data.storage.resolver import resolve_parquet_scan_source
    from cq.data.utils.time_utils import align_to_day_end

    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    writer = DataWriter(data_dir=tmp_path)

    t0 = 1717550700000
    t1 = 1717637400000
    df_raw = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001"],
        "timestamp": [t0, t1],
        "close": [10.0, 20.0],
    })
    writer.write("ashare.kline.1d.raw.tdx", df_raw, category="timeseries", formats=["parquet"], mode="overwrite", tz="Asia/Shanghai")

    # 1. scan_timeseries(adj="adj") 缺少因子表（已注册为 events 但磁盘无文件）或 0 行时显式抛错，禁止静默退化为 raw
    with pytest.raises(FileNotFoundError, match="not found on disk"):
        cq.data.timeseries.scan(
            table_id="ashare.kline.1d.raw.tdx",
            adj="adj",
            factor_table_id="ashare.adj_factor.baostock",
        )
    # 模拟存在 parquet 文件但 metadata total_rows=0 的空因子表
    import json as _json
    fac_dir = tmp_path / "ashare.adj_factor.baostock.parquet"
    fac_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(schema={"symbol": pl.String, "timestamp": pl.Int64, "back_adj_factor": pl.Float64}).write_parquet(
        fac_dir / "data.parquet"
    )
    (fac_dir / "metadata.json").write_text(
        _json.dumps({"table_id": "ashare.adj_factor.baostock", "category": "events", "total_rows": 0}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="0 rows"):
        cq.data.timeseries.scan(
            table_id="ashare.kline.1d.raw.tdx",
            adj="adj",
            factor_table_id="ashare.adj_factor.baostock",
        )

    # 2. read_matrix / events.matrix 对降序或重复 dates 显式抛 ValueError
    reader = cq.data.service.reader.get_data_reader(data_dir=tmp_path)
    with pytest.raises(ValueError, match="strictly increasing"):
        reader.read_matrix("ashare.kline.1d.raw.tdx", fields="close", dates=np.array([t1, t0]))
    with pytest.raises(ValueError, match="strictly increasing"):
        reader.read_matrix("ashare.kline.1d.raw.tdx", fields="close", dates=np.array([t0, t0]))

    # 3. read_matrix 支持 timestamp 数值提取，拒绝 symbol 字符串索引字段
    mat_ts = reader.read_matrix("ashare.kline.1d.raw.tdx", fields=["timestamp", "close"])
    assert int(mat_ts["timestamp"][0, 0]) == t0
    assert int(mat_ts["timestamp"][1, 1]) == t1
    with pytest.raises(ValueError, match="symbol"):
        reader.read_matrix("ashare.kline.1d.raw.tdx", fields=["symbol", "close"])

    # 4. read_series 传入全部不存在的列名时返回 0 列而非全表
    df_none_cols = reader.read_series("ashare.kline.1d.raw.tdx", columns=["nonexistent_col"])
    assert df_none_cols.columns == []

    # 5. 时区默认常量与 UTC 0 日历投影单点导出正常
    from cq.data.utils.time_utils import DAY_MS, DEFAULT_TIMEZONE, parse_date_to_ymd, ts_to_ymd
    assert DAY_MS == 86_400 * 1000
    assert DEFAULT_TIMEZONE == "UTC"
    assert parse_date_to_ymd("2024-02-01", source_tz="Asia/Shanghai", target_tz="UTC") == (2024, 1, 31)
    assert parse_date_to_ymd("2024-01-01T23:00:00-05:00", target_tz="UTC") == (2024, 1, 2)
    assert ts_to_ymd(t0, tz="UTC") == (2024, 6, 5)

    # 6. symbols=[] 显式空列表短路，不扫全表也不崩溃
    assert reader.read_series("ashare.kline.1d.raw.tdx", symbols=[]).is_empty()
    empty_sym_mat = reader.read_matrix("ashare.kline.1d.raw.tdx", fields="close", symbols=[])
    assert empty_sym_mat.shape == (0, 0)

    # 7. 仅存在单张静态 adj 表时语义请求 adj="raw" 显式抛 FileNotFoundError
    adj_only_dir = tmp_path / "only_adj"
    adj_writer = DataWriter(data_dir=adj_only_dir)
    adj_writer.write(
        "ashare.kline.1d.adj.tdx",
        df_raw,
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "adj"},
        tz="Asia/Shanghai",
    )
    with pytest.raises(FileNotFoundError, match="No raw timeseries table"):
        cq.data.timeseries.scan(market="ashare", domain="kline", freq="1d", adj="raw", data_dir=adj_only_dir)

    # 8. year / month / day 三种 Hive 分区按 UTC 0 物理剪枝（验证北京时间跨零点与精确剪枝）
    for partition, rel_paths, start_d, end_d, expected_count in [
        ("year", ["year=2023/data.parquet", "year=2024/data.parquet", "year=2025/data.parquet"], "2024-01-02", "2024-12-31", 1),
        ("year_cross", ["year=2023/data.parquet", "year=2024/data.parquet", "year=2025/data.parquet"], "2024-01-01", "2024-12-31", 2),
        ("month", ["year=2024/month=01/data.parquet", "year=2024/month=02/data.parquet", "year=2024/month=03/data.parquet"], "2024-02-02", "2024-02-28", 1),
        ("day", ["year=2024/month=02/day=01/data.parquet", "year=2024/month=02/day=05/data.parquet", "year=2024/month=02/day=10/data.parquet"], "2024-02-05", "2024-02-05", 1),
    ]:
        part_name = "year" if partition == "year_cross" else partition
        t_dir = tmp_path / f"hive_{partition}"
        for rel in rel_paths:
            fp = t_dir / rel
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_bytes(b"PAR1")
        pruned = resolve_parquet_scan_source(
            t_dir,
            metadata={"partition": part_name},
            start_date=start_d,
            end_date=end_d,
            tz="Asia/Shanghai",
        )
        assert isinstance(pruned, list) and len(pruned) == expected_count
