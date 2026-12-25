"""
tests/unit/service/test_timezone_contract.py

验证全链路 UTC 0 物理分区 + 表级 metadata.json['timezone'] 契约：
1. 缺失 timezone 时的严格零隐式回退报错；
2. 非 Asia/Shanghai 及含夏令时 (DST) 市场全链路写入、读取、复权矩阵；
3. DataAdjuster.resolve_matrix 与 timeseries.read(..., adj='adj') 时区一致性校验；
4. CSV vs Parquet 在 UTC 0 跨年边界下的一致性；
5. read_events_as_matrix(align_by='day') 在跨 UTC 零点与显式 tz 覆盖下的准确性。
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl
import pytest

import cq.data
from cq.data.service.adjuster import DataAdjuster
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.reader import DataReader
from cq.data.service.writer import DataWriter
from cq.data.storage.metadata import refresh_metadata_from_storage
from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.utils.time_utils import parse_date_to_ts, parse_date_to_ymd


def test_missing_timezone_raises_explicit_error(tmp_path):
    """metadata.json 缺失 timezone 且未显式传 tz 时，读写刷新均应显式抛 ValueError（零隐式回退）。"""
    table_id = "legacy.no_tz.table"
    storage = ParquetStorage(str(tmp_path), category="timeseries", format_suffix=True)
    ts = parse_date_to_ts("2024-06-05", source_tz="UTC")
    storage.write_series(table_id, pl.DataFrame({"symbol": ["AAPL"], "timestamp": [ts], "close": [100.0]}))
    storage.finalize(table_id)

    MetadataManager(str(tmp_path)).save(
        table_id,
        "parquet",
        {
            "table_id": table_id,
            "category": "timeseries",
            "format": "parquet",
            "partition": "year",
            "layout": "hive",
            "schema": {"symbol": "String", "timestamp": "Int64", "close": "Float64"},
            "statistics": {"total_rows": 1},
        },
    )

    reader = DataReader(data_dir=tmp_path)
    with pytest.raises(ValueError, match="缺失 'timezone'"):
        reader.read_series(table_id)

    with pytest.raises(ValueError, match="缺失 'timezone'"):
        refresh_metadata_from_storage(tmp_path, table_id, "parquet", storage, category="timeseries")

    # 显式传入 tz 时允许读取并可补齐刷新
    df = reader.read_series(table_id, tz="UTC")
    assert len(df) == 1
    meta = refresh_metadata_from_storage(tmp_path, table_id, "parquet", storage, category="timeseries", tz_name="UTC")
    assert meta is not None and meta["timezone"] == "UTC"


def test_us_dst_end_to_end_write_read_matrix_and_adjust(tmp_path, monkeypatch):
    """验证 America/New_York 含夏令时切换日 (2024-03-08 EST -> 2024-03-11 EDT) 全链路读写与动态复权。"""
    monkeypatch.setattr(cq.data.settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(cq.data.settings, "mounts", [])

    writer = DataWriter(data_dir=tmp_path)
    # 2024-03-08 16:00 EST (UTC-5 -> 21:00 UTC), 2024-03-11 16:00 EDT (UTC-4 -> 20:00 UTC)
    # 若错误使用东八区 (+8h)，21:00 UTC 会变成次日 05:00 CST 而错位
    t_est = int(datetime(2024, 3, 8, 16, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    t_edt = int(datetime(2024, 3, 11, 16, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)

    writer.write(
        "us.kline.1d.raw.local",
        pl.DataFrame({
            "symbol": ["AAPL", "AAPL"],
            "timestamp": [t_est, t_edt],
            "open": [170.0, 172.0],
            "close": [170.0, 173.0],
        }),
        category="timeseries",
        tz="America/New_York",
        attrs={"market": "us", "domain": "kline", "freq": "1d", "adj": "raw"},
    )
    writer.write(
        "us.adj_factor.local",
        pl.DataFrame({
            "symbol": ["AAPL"],
            "timestamp": [t_edt],
            "back_adj_factor": [2.0],
        }),
        category="events",
        tz="America/New_York",
        attrs={"market": "us", "domain": "adj_factor"},
    )

    reader = DataReader(data_dir=tmp_path)
    mr = MetadataReader(data_dir=tmp_path)
    assert mr.get_timezone("us.kline.1d.raw.local") == "America/New_York"

    # 美东 2024-03-08 16:00 = UTC 21:00，若错用 Asia/Shanghai 裁剪 end_date="2024-03-08" (UTC 15:59) 会漏掉该条
    df_est = reader.read_series("us.kline.1d.raw.local", start_date="2024-03-08", end_date="2024-03-08")
    assert len(df_est) == 1
    assert df_est["close"].to_list() == [170.0]

    # 动态复权矩阵（跨 DST 切换日准确对齐：03-08 为 1.0，03-11 为 2.0）
    mat_adj = DataAdjuster.resolve_matrix(
        market="us",
        freq="1d",
        adj="adj",
        factor_table_id="us.adj_factor.local",
        fields="close",
        symbols=["AAPL"],
        start_date="2024-03-08",
        end_date="2024-03-11",
        reader=reader,
        metadata_reader=mr,
    )
    assert mat_adj["close"].ravel().tolist() == pytest.approx([170.0, 346.0])

    # 因子表与行情表时区不一致时显式报错拦截
    writer.write(
        "us.adj_factor.wrong_tz",
        pl.DataFrame({"symbol": ["AAPL"], "timestamp": [t_edt], "back_adj_factor": [2.0]}),
        category="events",
        tz="Asia/Shanghai",
    )
    with pytest.raises(ValueError, match="Timezone mismatch"):
        DataAdjuster.resolve_matrix(
            market="us",
            freq="1d",
            adj="adj",
            factor_table_id="us.adj_factor.wrong_tz",
            fields="close",
            symbols=["AAPL"],
            reader=reader,
            metadata_reader=mr,
        )
    with pytest.raises(ValueError, match="Timezone mismatch"):
        cq.data.timeseries.matrix(
            market="us",
            domain="kline",
            freq="1d",
            adj="adj",
            factor_table_id="us.adj_factor.wrong_tz",
            fields="close",
            symbols=["AAPL"],
            data_dir=tmp_path,
        )


def test_csv_vs_parquet_utc0_year_boundary_consistency(tmp_path):
    """验证跨年零点边界 (2024-01-01 01:00+08:00 = UTC 2023-12-31 17:00) 在 CSV 与 Parquet 下读取一致。"""
    writer = DataWriter(data_dir=tmp_path)
    ts_cross_year = int(datetime(2024, 1, 1, 1, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    df_in = pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [ts_cross_year], "close": [12.5]})

    writer.write("ashare.cross_year", df_in, formats=["parquet", "csv"], mode="overwrite", tz="Asia/Shanghai")

    # 物理上位于 UTC year=2023 目录
    assert (tmp_path / "ashare.cross_year.parquet" / "year=2023").is_dir()
    assert (tmp_path / "ashare.cross_year.csv" / "year=2023").is_dir()

    reader = DataReader(data_dir=tmp_path)
    df_pq = reader.read_series("ashare.cross_year", start_date="2024-01-01", end_date="2024-01-01", format="parquet")
    df_csv = reader.read_series("ashare.cross_year", start_date="2024-01-01", end_date="2024-01-01", format="csv")
    assert df_pq["close"].to_list() == [12.5]
    assert df_csv["close"].to_list() == [12.5]


def test_events_matrix_day_align_cross_utc_and_tz_override(tmp_path):
    """验证 read_events_as_matrix(align_by='day') 跨 UTC 午夜对齐与显式 tz 覆盖。"""
    writer = DataWriter(data_dir=tmp_path)
    # 同一美东交易日 2024-06-05: 事件在 15:00 EDT (19:00 UTC)，行情 Bar 在 20:30 EDT (次日 00:30 UTC)
    ev_ts = int(datetime(2024, 6, 5, 15, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    bar_ts = int(datetime(2024, 6, 5, 20, 30, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)

    writer.write(
        "global.macro.events",
        pl.DataFrame({"symbol": ["AAPL"], "timestamp": [ev_ts], "signal": [3.5]}),
        category="events",
        tz="UTC",
    )

    reader = DataReader(data_dir=tmp_path)
    # 按 UTC 0 时区对齐时：ev_ts 在 06-05，bar_ts 在 06-06（若 ffill=False 则不匹配）
    m_utc = reader.read_events_as_matrix(
        "global.macro.events",
        fields="signal",
        dates=np.array([bar_ts], dtype=np.int64),
        symbols=["AAPL"],
        align_by="day",
        ffill=False,
    )
    assert np.isnan(m_utc["signal"][0, 0])

    # 显式按目标市场 America/New_York 对齐时：两者同属 2024-06-05 美东日，精确命中
    m_ny = reader.read_events_as_matrix(
        "global.macro.events",
        fields="signal",
        dates=np.array([bar_ts], dtype=np.int64),
        symbols=["AAPL"],
        align_by="day",
        ffill=False,
        tz="America/New_York",
    )
    assert m_ny["signal"][0, 0] == pytest.approx(3.5)
    assert parse_date_to_ymd("2024-01-01T23:00:00-05:00", target_tz="UTC") == (2024, 1, 2)


def test_iter_matrix_by_dates_cross_utc_boundary(tmp_path):
    """回归：iter_matrix_timeseries(by='dates') 在跨 UTC 日界分批时不丢失数据。"""
    from cq.data.service.query import iter_matrix_timeseries

    writer = DataWriter(data_dir=tmp_path)
    # 东八区 00:30（UTC 前一日 16:30）与 09:30（UTC 当日 01:30）
    ts1 = int(datetime(2024, 6, 5, 0, 30, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts2 = int(datetime(2024, 6, 5, 9, 30, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    writer.write(
        "ashare.kline.1m.test",
        pl.DataFrame({"symbol": ["sh.600000", "sh.600000"], "timestamp": [ts1, ts2], "close": [10.0, 11.0]}),
        tz="Asia/Shanghai",
    )

    chunks = list(
        iter_matrix_timeseries(
            fields="close",
            by="dates",
            batch_size=1,
            table_id="ashare.kline.1m.test",
            data_dir=tmp_path,
        )
    )
    assert len(chunks) == 2
    assert chunks[0]["close"][0, 0] == pytest.approx(10.0)
    assert chunks[1]["close"][0, 0] == pytest.approx(11.0)


def test_csv_lazy_year_pruning_negative_offset_cross_year(tmp_path):
    """回归：CSV 年份裁剪在负偏移市场年末跨 UTC 年界不漏读 year=2025。"""
    writer = DataWriter(data_dir=tmp_path)
    ts_est = int(datetime(2024, 12, 31, 20, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    writer.write(
        "us.cross_year",
        pl.DataFrame({"symbol": ["AAPL"], "timestamp": [ts_est], "close": [250.0]}),
        formats="csv",
        tz="America/New_York",
    )
    assert (tmp_path / "us.cross_year.csv" / "year=2025").is_dir()

    reader = DataReader(data_dir=tmp_path)
    df = reader.read_series("us.cross_year", start_date="2024-12-31", end_date="2024-12-31", format="csv")
    assert df["close"].to_list() == [250.0]


def test_write_timezone_priority_and_invalid_tz(tmp_path):
    """验证 python_api.write(tz=...)、DataWriter 时区四级优先级与非法时区防御。"""
    from zoneinfo import ZoneInfoNotFoundError
    from cq.data.entrypoints.python_api import write as sdk_write
    from cq.data.storage.metadata import load_metadata

    df = pl.DataFrame({"symbol": ["AAPL"], "date": ["2024-06-05"], "close": [180.0]})
    sdk_write("custom.us.daily", df, data_dir=tmp_path, tz="America/New_York")
    meta = load_metadata(tmp_path, "custom.us.daily", "parquet")
    assert meta["timezone"] == "America/New_York"

    # 已有表 append 不传 tz 时继承已有 metadata["timezone"]
    df2 = pl.DataFrame({"symbol": ["AAPL"], "date": ["2024-06-06"], "close": [181.0]})
    sdk_write("custom.us.daily", df2, data_dir=tmp_path)
    meta2 = load_metadata(tmp_path, "custom.us.daily", "parquet")
    assert meta2["timezone"] == "America/New_York"

    # 非法 IANA 时区名应抛出 ZoneInfoNotFoundError
    with pytest.raises(ZoneInfoNotFoundError):
        sdk_write("custom.invalid.tz", df, data_dir=tmp_path, tz="Invalid/Zone")


def test_metadata_reader_fallback_time_range_and_reader_missing_tz(tmp_path):
    """验证 MetadataReader.get_time_range 降级分支与 DataReader 各入口缺 timezone 抛错。"""
    import json
    from cq.data.service.metadata_reader import MetadataReader

    writer = DataWriter(data_dir=tmp_path)
    ts = parse_date_to_ts("2024-06-05", source_tz="Asia/Shanghai")
    writer.write("ashare.ev.no_stats", pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [ts], "v": [1.0]}), category="events", tz="Asia/Shanghai")

    meta_path = tmp_path / "ashare.ev.no_stats.parquet" / "metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta["statistics"].pop("start_datetime", None)
    meta["statistics"].pop("end_datetime", None)
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

    mr = MetadataReader(data_dir=tmp_path)
    tr = mr.get_time_range("ashare.ev.no_stats")
    assert tr[0].endswith("+08:00")

    # 移除 timezone 后，MetadataReader 与 DataReader 各入口均严格抛 ValueError
    meta.pop("timezone", None)
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

    with pytest.raises(ValueError, match="timezone"):
        mr.get_time_range("ashare.ev.no_stats")

    reader = DataReader(data_dir=tmp_path)
    with pytest.raises(ValueError, match="timezone"):
        reader.scan_events("ashare.ev.no_stats").collect()
    with pytest.raises(ValueError, match="timezone"):
        reader.read_events_as_matrix(
            "ashare.ev.no_stats",
            fields="v",
            dates=np.array([ts], dtype=np.int64),
            symbols=["sh.600000"],
            align_by="exact",
        )


def test_adjuster_rejects_string_date_without_timestamp_and_provider_normalize_dates():
    """验证 DataAdjuster 拒绝无 timestamp 的字符串日期降级及 BaseProvider._normalize_fetch_dates。"""
    from cq.data.service.adjuster import DataAdjuster
    from cq.data.provider.base import BaseProvider
    from cq.data.provider.provider_manager import register_provider, register_table

    lf_k = pl.LazyFrame({"symbol": ["sh.600000"], "datetime": ["2024-06-05T15:00:00.000+08:00"], "close": [10.0]})
    lf_f = pl.LazyFrame({"symbol": ["sh.600000"], "date": ["2024-06-05"], "back_adj_factor": [2.0]})
    with pytest.raises(ValueError, match="timestamp"):
        DataAdjuster.adjust_lazy(lf_k, lf_f, tz="Asia/Shanghai")

    @register_provider("_tz_test_src", timezone="America/New_York")
    @register_table("us.test.1d", market="us", domain="kline", freq="1d")
    class _TzTestProvider(BaseProvider):
        def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
            return pl.DataFrame()

        def get_all_symbols(self, table_id):
            return []

    p = _TzTestProvider()
    ts_est = int(datetime(2024, 12, 31, 20, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    s_str, e_str = p._normalize_fetch_dates("us.test.1d._tz_test_src", ts_est, None)
    assert s_str == "2024-12-31"
    assert len(e_str) == 10


def test_strict_no_implicit_utc_on_write_and_register(tmp_path):
    """验证新建未注册时序/事件表写入与注册缺失时区时严格抛 ValueError（fields 表除外）。"""
    from cq.data.provider.base import BaseProvider
    from cq.data.provider.provider_manager import register_provider, register_table
    from cq.data.service.metadata_manager import MetadataManager

    writer = DataWriter(data_dir=tmp_path)
    df_ts = pl.DataFrame({"symbol": ["AAPL"], "date": ["2024-06-05"], "close": [180.0]})
    with pytest.raises(ValueError, match="必须显式指定市场时区"):
        writer.write("unregistered.ts.table", df_ts, category="timeseries")

    df_ev = pl.DataFrame({"symbol": ["AAPL"], "date": ["2024-06-05"], "val": [1.0]})
    with pytest.raises(ValueError, match="必须显式指定市场时区"):
        writer.write("unregistered.ev.table", df_ev, category="events")

    # fields 静态表允许缺省 tz，默认落盘 UTC
    df_fields = pl.DataFrame({"symbol": ["AAPL"], "sector": ["Tech"]})
    writer.write("unregistered.fields.table", df_fields, category="fields")

    # register_provider / register_table 注册 timeseries/events 缺失 timezone 严格抛错
    from cq.data.provider.base import TableSpec

    with pytest.raises(ValueError, match="必须显式指定市场时区"):
        @register_provider("_bad_no_tz_src")
        @register_table("bad.ts", category="timeseries")
        class _BadNoTzProvider(BaseProvider):
            def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
                return pl.DataFrame()

            def get_all_symbols(self, table_id):
                return []

    class _SpecProvider(BaseProvider):
        def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
            return pl.DataFrame()

        def get_all_symbols(self, table_id):
            return []

    with pytest.raises(ValueError, match="必须显式指定市场时区"):
        register_provider(
            "_bad_tablespec_src",
            _SpecProvider,
            tables=[TableSpec(table_id="bad.spec.ts", category="timeseries", source="_bad_tablespec_src")],
        )

    # MetadataManager.generate 对 timeseries/events 缺失时区也严格报错
    raw_dir = tmp_path / "manual.ts.parquet"
    raw_dir.mkdir(parents=True)
    pl.DataFrame({"symbol": ["AAPL"], "timestamp": [1717570800000], "close": [10.0]}).write_parquet(
        raw_dir / "data.parquet"
    )
    with pytest.raises(ValueError, match="必须显式指定市场时区"):
        MetadataManager.generate(raw_dir, category="timeseries", table_id="manual.ts")


