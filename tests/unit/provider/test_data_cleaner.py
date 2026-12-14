"""DataCleaner.standardize 单元测试（String / Date / Int64 毫秒戳 / 空表 / 列置顶与原始时间列剥离）。"""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from cq.data.provider.data_cleaner import DataCleaner


def test_standardize_string_date_with_shift_and_column_order():
    df = pl.DataFrame(
        {
            "val": [1.5, 2.5],
            "symbol": ["sh.600000", "sz.000001"],
            "trade_date": ["2026-11-30", "2026-12-01"],
        }
    )
    out = DataCleaner.standardize(
        df,
        "trade_date",
        time_fmt="%Y-%m-%d",
        source_tz="Asia/Shanghai",
        display_tz="Asia/Shanghai",
        time_shift_hours=15,
    )
    assert out.columns == ["symbol", "datetime", "timestamp", "val"]
    assert "trade_date" not in out.columns
    assert out["datetime"].to_list() == [
        "2026-11-30T15:00:00.000+08:00",
        "2026-12-01T15:00:00.000+08:00",
    ]
    expected_ts = int(datetime(2026, 11, 30, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    assert out["timestamp"][0] == expected_ts


def test_standardize_date_column():
    df = pl.DataFrame({"symbol": ["sh.600000"], "d": [date(2026, 6, 19)], "close": [10.0]})
    out = DataCleaner.standardize(
        df, "d", source_tz="Asia/Shanghai", display_tz="Asia/Shanghai", time_shift_hours=15
    )
    assert out.columns == ["symbol", "datetime", "timestamp", "close"]
    assert out["datetime"][0] == "2026-06-19T15:00:00.000+08:00"


def test_standardize_int64_utc_timestamp_to_display_tz():
    ts_a = int(datetime(2026, 11, 26, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_b = int(datetime(2026, 11, 27, 9, 30, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    df = pl.DataFrame({"val": [1.0, 2.0], "timestamp": [ts_a, ts_b], "symbol": ["sh.600000", "sh.600000"]})

    out = DataCleaner.standardize(df, "timestamp", display_tz="Asia/Shanghai")
    assert out.columns == ["symbol", "datetime", "timestamp", "val"]
    assert out["timestamp"].to_list() == [ts_a, ts_b]
    assert out["datetime"].to_list() == [
        "2026-11-26T15:00:00.000+08:00",
        "2026-11-27T09:30:00.000+08:00",
    ]


def test_standardize_int64_rejects_time_shift_hours():
    ts = int(datetime(2026, 11, 26, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    df = pl.DataFrame({"timestamp": [ts], "val": [1.0]})
    with pytest.raises(ValueError, match="time_shift_hours"):
        DataCleaner.standardize(df, "timestamp", display_tz="Asia/Shanghai", time_shift_hours=15)


def test_standardize_empty_df_preserves_leading_columns_and_drops_source_col():
    df = pl.DataFrame(schema={"val": pl.Float64, "symbol": pl.String, "trade_date": pl.String})
    out = DataCleaner.standardize(df, "trade_date", time_fmt="%Y-%m-%d", source_tz="UTC", display_tz="UTC")
    assert out.is_empty()
    assert out.columns == ["symbol", "datetime", "timestamp", "val"]
    assert out.schema["timestamp"] == pl.Int64
    assert out.schema["datetime"] == pl.String


def test_standardize_empty_int64_rejects_time_shift_hours():
    df = pl.DataFrame(schema={"timestamp": pl.Int64, "val": pl.Float64})
    with pytest.raises(ValueError, match="time_shift_hours"):
        DataCleaner.standardize(df, "timestamp", display_tz="Asia/Shanghai", time_shift_hours=15)


def test_standardize_int64_with_null_and_custom_column_name():
    ts_a = int(datetime(2026, 11, 26, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    df = pl.DataFrame({"ts_ms": [ts_a, None], "val": [1.0, 2.0]}, schema={"ts_ms": pl.Int64, "val": pl.Float64})
    out = DataCleaner.standardize(df, "ts_ms", display_tz="Asia/Shanghai")
    assert out.columns == ["datetime", "timestamp", "val"]
    assert "ts_ms" not in out.columns
    assert out["timestamp"].to_list() == [ts_a, None]
    assert out["datetime"].to_list() == ["2026-11-26T15:00:00.000+08:00", None]


def test_standardize_tz_aware_datetime_preserves_physical_timestamp():
    dt_utc = datetime(2026, 11, 26, 7, 0, 0, tzinfo=ZoneInfo("UTC"))
    expected_ms = int(dt_utc.timestamp() * 1000)
    df = pl.DataFrame({"ts": [dt_utc], "val": [1.0]})

    out = DataCleaner.standardize(df, "ts", source_tz="Asia/Shanghai", display_tz="Asia/Shanghai")
    assert out["timestamp"][0] == expected_ms
    assert out["datetime"][0] == "2026-11-26T15:00:00.000+08:00"

    with pytest.raises(ValueError, match="time_shift_hours"):
        DataCleaner.standardize(df, "ts", display_tz="Asia/Shanghai", time_shift_hours=15)


def test_standardize_dst_spring_forward_day_keeps_local_wall_clock():
    # 2024-03-10 是美东夏令时切换日（02:00 跳 03:00），+15h 应落在当地时间 15:00-04:00
    df = pl.DataFrame({"symbol": ["AAPL"], "trade_date": ["2024-03-10"]})
    out = DataCleaner.standardize(
        df,
        "trade_date",
        time_fmt="%Y-%m-%d",
        source_tz="America/New_York",
        display_tz="America/New_York",
        time_shift_hours=15,
    )
    assert out["datetime"][0] == "2024-03-10T15:00:00.000-04:00"
    expected_ts = int(datetime(2024, 3, 10, 15, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    assert out["timestamp"][0] == expected_ts
