"""
tests/unit/living/test_living_timeseries.py

Living 盘后定时时序表 (timeseries，如 ashare.kline.1d.raw.living) 单元测试（全离线 Mock）。
覆盖：
1. TimeseriesConfig / LivingConfig 校验与 root 路径重映射；
2. TimeseriesSourceRegistry & EastMoneyDailyKlineSource 快照转 1d；
3. ScheduledStorage(kind='timeseries') 年度 Hive Parquet 落盘与 DataReader.read_matrix 直读；
4. LivingRuntime 对 timeseries 定时表的装配与变更驱动注册。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from cq.data.config.app import AppConfig, load_config
from cq.data.config.living import LivingConfig, SourceItemConfig, SymbolsConfig
from cq.data.living.model import AShareSnapshotFrame, TableFetchResult
from cq.data.living.runtime import LivingRuntime
from cq.data.living.table_source import BaseTableSource
from cq.data.living.storage import ScheduledStorage
from cq.data.living.symbols import SymbolPoolService
from cq.data.living.timeseries import (
    EastMoneyDailyKlineSource,
    SinaDailyKlineSource,
    TimeseriesSourceRegistry,
)
from cq.data.living.timeseries._utils import frames_to_daily_result
from cq.data.service.reader import DataReader
from cq.data.storage.parquet_storage import ParquetStorage

TZ_SH = ZoneInfo("Asia/Shanghai")


def test_living_config_timeseries_validation_and_root(tmp_path: Path) -> None:
    from cq.data.config.app import AppConfig

    app_cfg = AppConfig.model_validate(
        {
            "root": str(tmp_path),
            "living": {
                "calendars": {
                    "cn_stock": {
                        "timezone": "Asia/Shanghai",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30", "13:00-15:00"],
                        "file": "trade_calendar.json",
                    }
                },
                "timeseries": [
                    {
                        "table": "ashare.kline.1d.raw.living",
                        "calendar": "cn_stock",
                        "update_at": "15:05",
                        "sources": ["eastmoney"],
                    }
                ],
            },
        }
    )
    cfg = app_cfg.living
    assert cfg.get_timeseries("ashare.kline.1d.raw.living") is not None
    assert cfg.timeseries[0].update_at == "15:05"

    with pytest.raises(ValueError, match="重复的数据表定义"):
        LivingConfig.model_validate(
            {
                "calendars": {
                    "cn_stock": {
                        "timezone": "Asia/Shanghai",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30", "13:00-15:00"],
                        "file": "trade_calendar.json",
                    }
                },
                "streams": [{"table": "ashare.kline.1d.raw.living", "calendar": "cn_stock", "flush": {"archive": "15:05"}}],
                "timeseries": [{"table": "ashare.kline.1d.raw.living", "calendar": "cn_stock", "update_at": "15:05", "sources": ["eastmoney"]}],
            }
        )


@pytest.mark.asyncio
async def test_daily_kline_source_and_timeseries_storage_read_matrix(tmp_path: Path) -> None:
    assert (
        TimeseriesSourceRegistry.get_source_class("eastmoney", "ashare.kline.1d.raw.living")
        is EastMoneyDailyKlineSource
    )

    src = EastMoneyDailyKlineSource(config=SourceItemConfig(name="eastmoney"))
    src.set_timezone("Asia/Shanghai")
    fake_frames = [
        AShareSnapshotFrame(
            symbol="sh.600519",
            timestamp=1796108400000,
            datetime="2026-12-01 15:00:00",
            price=1500.0,
            open=1490.0,
            high=1510.0,
            low=1488.0,
            close=1500.0,
            preclose=1495.0,
            volume=12345.0,
            amount=185000000.0,
        ),
        AShareSnapshotFrame(
            symbol="sz.000001",
            timestamp=1796108400000,
            datetime="2026-12-01 15:00:00",
            price=0.0,
            open=0.0,
            high=0.0,
            low=0.0,
            close=0.0,
            preclose=0.0,
            volume=0.0,
            amount=0.0,
        ),
    ]
    with patch.object(src._provider, "fetch_quotes", return_value=fake_frames):
        res = await src.fetch("ashare.kline.1d.raw.living", "2026-12-01")

    assert len(res.rows) == 1
    assert res.rows[0]["symbol"] == "sh.600519"
    assert res.rows[0]["close"] == pytest.approx(1500.0)
    assert res.rows[0]["preclose"] == pytest.approx(1495.0)

    storage = ScheduledStorage(
        tmp_path,
        table_attrs={"ashare.kline.1d.raw.living": {"freq": "1d"}},
    )
    written = await storage.save_result("ashare.kline.1d.raw.living", res, kind="timeseries", tz_name="Asia/Shanghai")
    assert written == 1

    pq_file = tmp_path / "ashare.kline.1d.raw.living" / "year=2026" / "data.parquet"
    assert pq_file.is_file()
    meta = json.loads((tmp_path / "ashare.kline.1d.raw.living" / "metadata.json").read_text(encoding="utf-8"))
    assert meta["category"] == "timeseries"

    reader = DataReader(data_dir=str(tmp_path))
    mat = reader.read_matrix(
        table_id="ashare.kline.1d.raw.living",
        format="parquet",
        fields=["close", "preclose"],
        symbols=["sh.600519"],
    )
    assert mat.symbols == ["sh.600519"]
    assert mat["close"][0, 0] == pytest.approx(1500.0)
    assert mat["preclose"][0, 0] == pytest.approx(1495.0)


@pytest.mark.asyncio
async def test_runtime_wires_timeseries_runner() -> None:
    cfg = LivingConfig.model_validate(
        {
            "storage": {"enabled": False},
            "calendars": {
                "cn_stock": {
                    "timezone": "Asia/Shanghai",
                    "update_at": None,
                    "sources": ["szse"],
                    "sessions": ["09:30-11:30", "13:00-15:00"],
                }
            },
            "timeseries": [
                {
                    "table": "ashare.kline.1d.raw.living",
                    "calendar": "cn_stock",
                    "update_at": "15:05",
                    "sources": ["eastmoney"],
                }
            ],
        }
    )

    class _StubSource(BaseTableSource):
        name = "stub"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            return TableFetchResult(columns=["symbol"], rows=[], source="stub")

    runtime = LivingRuntime(
        cfg,
        timeseries_source_factory=lambda s, t, **kw: _StubSource(config=s),
    )
    assert "ashare.kline.1d.raw.living" in runtime.scheduled_runners
    assert runtime.scheduled_runners["ashare.kline.1d.raw.living"].kind == "timeseries"
    assert not runtime.cache.has_table("ashare.kline.1d.raw.living")


@pytest.mark.asyncio
async def test_sina_daily_kline_source_and_living_yaml_valid(tmp_path: Path) -> None:
    assert (
        TimeseriesSourceRegistry.get_source_class("sina", "ashare.kline.1d.raw.living")
        is SinaDailyKlineSource
    )

    sym_file = tmp_path / "symbols_ashare.json"
    sym_file.write_text(
        json.dumps({"symbols": ["sh.600000"], "updated_at": "2026-12-01T09:15:00+08:00"}),
        encoding="utf-8",
    )
    pool = SymbolPoolService(config=SymbolsConfig(kind="ashare", calendar="cn_stock", timezone="Asia/Shanghai", file=str(sym_file), update_at=None))
    pool.ensure_ready = AsyncMock(return_value=True)
    pool._symbols = ["sh.600000"]

    src = SinaDailyKlineSource(config=SourceItemConfig(name="sina"), symbol_pool=pool)
    src.set_timezone("Asia/Shanghai")
    fake_frame = AShareSnapshotFrame(
        symbol="sh.600000",
        timestamp=1796108400000,
        datetime="2026-12-01 15:00:00",
        price=10.5,
        open=10.2,
        high=10.6,
        low=10.1,
        close=10.5,
        preclose=10.3,
        volume=50000.0,
        amount=52000000.0,
    )
    with patch.object(src._provider, "fetch_quotes", return_value=[fake_frame]) as mock_fetch:
        res = await src.fetch("ashare.kline.1d.raw.living", "2026-12-01")
        mock_fetch.assert_awaited_once_with(symbols=["sh.600000"])

    assert res.source == "sina"
    assert len(res.rows) == 1
    assert res.rows[0]["close"] == pytest.approx(10.5)

    cfg = load_config("config/cqdata.yaml").living
    assert cfg.storage.dir == "data/living"
    assert Path(cfg.calendars["cn_stock"].file) == Path("data/living/trade_calendar.json")
    assert Path(cfg.symbols["cn_ashare"].file) == Path("data/living/symbols_ashare.json")
    assert cfg.get_event("ashare.xdxr.eastmoney.living") is not None
    assert cfg.get_event("ashare.adj_factor.baostock.living") is not None
    ts_cfg = cfg.get_timeseries("ashare.kline.1d.raw.living")
    assert ts_cfg is not None
    assert ts_cfg.symbols == "cn_ashare"

    rebased = AppConfig.model_validate(
        {
            "root": str(tmp_path),
            "living": {
                "storage": {"dir": "custom_living"},
                "calendars": {
                    "cn_stock": {
                        "timezone": "Asia/Shanghai",
                        "file": "trade_calendar.json",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30", "13:00-15:00"],
                    },
                    "custom_sub": {
                        "timezone": "Asia/Shanghai",
                        "file": "nested/cal.json",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30", "13:00-15:00"],
                    },
                },
            },
        }
    ).living
    assert Path(rebased.storage.dir) == tmp_path / "custom_living"
    assert Path(rebased.calendars["cn_stock"].file) == tmp_path / "custom_living/trade_calendar.json"
    assert Path(rebased.calendars["custom_sub"].file) == tmp_path / "nested/cal.json"


@pytest.mark.asyncio
async def test_frames_to_daily_result_filters_invalid_and_stale_frames() -> None:
    from cq.data.living.utils import trade_date_close_ts

    ts_dec01 = trade_date_close_ts("2026-12-01", "Asia/Shanghai")
    ts_nov30 = trade_date_close_ts("2026-11-30", "Asia/Shanghai")
    frames = [
        AShareSnapshotFrame(
            symbol="sh.600000",
            timestamp=ts_dec01,
            datetime="2026-12-01T15:00:00.000+08:00",
            price=10.5,
            open=10.2,
            high=10.6,
            low=10.1,
            close=10.5,
            preclose=10.3,
            volume=100.0,
            amount=1000.0,
        ),
        # close <= 0 应被过滤（即使 preclose > 0）
        AShareSnapshotFrame(
            symbol="sz.000001",
            timestamp=ts_dec01,
            datetime="2026-12-01T15:00:00.000+08:00",
            price=0.0,
            open=0.0,
            high=0.0,
            low=0.0,
            close=0.0,
            preclose=11.0,
            volume=0.0,
            amount=0.0,
        ),
        # 跨日旧快照应被过滤（即使 datetime 误填，也严格按 timestamp 过滤）
        AShareSnapshotFrame(
            symbol="sz.300750",
            timestamp=ts_nov30,
            datetime="2026-12-01T15:00:00.000+08:00",
            price=200.0,
            open=198.0,
            high=201.0,
            low=197.0,
            close=200.0,
            preclose=199.0,
            volume=100.0,
            amount=20000.0,
        ),
        # 缺失 timestamp (<= 0) 亦必须过滤，禁止混入目标交易日
        AShareSnapshotFrame(
            symbol="sz.000002",
            timestamp=0,
            datetime="2026-12-01T15:00:00.000+08:00",
            price=12.0,
            open=11.8,
            high=12.2,
            low=11.7,
            close=12.0,
            preclose=11.9,
            volume=100.0,
            amount=1200.0,
        ),
    ]
    res = frames_to_daily_result(frames, source="sina", trade_date="2026-12-01", tz_name="Asia/Shanghai")
    assert [r["symbol"] for r in res.rows] == ["sh.600000"]


@pytest.mark.asyncio
async def test_sina_daily_kline_symbol_fallbacks_and_close(tmp_path: Path) -> None:
    # 1. 显式 config["symbols"] 优先
    src_explicit = SinaDailyKlineSource(config=SourceItemConfig(name="sina", symbols=["sz.000001"]))
    src_explicit.set_timezone("Asia/Shanghai")
    with patch.object(src_explicit._provider, "fetch_quotes", return_value=[]) as mock_fetch:
        await src_explicit.fetch("ashare.kline.1d.raw.living", "2026-12-01")
        mock_fetch.assert_awaited_once_with(symbols=["sz.000001"])
    with (
        patch.object(src_explicit._provider, "close", new_callable=AsyncMock) as mock_p_close,
        patch.object(src_explicit._symbol_source, "close", new_callable=AsyncMock) as mock_s_close,
    ):
        await src_explicit.close()
        mock_p_close.assert_awaited_once()
        mock_s_close.assert_awaited_once()

    # 2. _symbol_pool 为 None 时回退 SinaAShareSymbolSource.fetch_symbols()
    src_fallback = SinaDailyKlineSource(config=SourceItemConfig(name="sina"))
    src_fallback.set_timezone("Asia/Shanghai")
    with (
        patch.object(src_fallback._symbol_source, "fetch_symbols", return_value={"sh.600519": "贵州茅台"}),
        patch.object(src_fallback._provider, "fetch_quotes", return_value=[]) as mock_fetch,
    ):
        await src_fallback.fetch("ashare.kline.1d.raw.living", "2026-12-01")
        mock_fetch.assert_awaited_once_with(symbols=["sh.600519"])


@pytest.mark.asyncio
async def test_scheduled_storage_timeseries_heal_pending(tmp_path: Path) -> None:
    storage = ScheduledStorage(
        tmp_path,
        table_attrs={"ashare.kline.1d.raw.living": {"freq": "1d"}},
    )
    pq = ParquetStorage(
        data_dir=str(tmp_path),
        category="timeseries",
        partition="year",
        format_suffix=False,
    )
    ts1 = int(datetime(2026, 5, 15, 15, 0, tzinfo=TZ_SH).timestamp() * 1000)
    df = pl.DataFrame(
        {
            "symbol": ["sh.600000", "sh.600000"],
            "trade_date": ["2026-05-15", "2026-05-15"],
            "timestamp": [ts1, ts1],
            "datetime": ["2026-05-15T15:00:00.000+08:00", "2026-05-15T15:00:00.000+08:00"],
            "open": [10.0, 10.1],
            "high": [10.5, 10.6],
            "low": [9.9, 10.0],
            "close": [10.2, 10.4],
            "preclose": [10.0, 10.0],
            "volume": [100.0, 200.0],
            "amount": [1000.0, 2000.0],
        }
    )
    pq.write_series("ashare.kline.1d.raw.living", df, mode="append")
    assert any((tmp_path / "ashare.kline.1d.raw.living").glob("**/.staging/*.parquet"))

    healed = await storage.heal_pending("ashare.kline.1d.raw.living", kind="timeseries", tz_name="Asia/Shanghai")
    assert healed is True
    assert not any((tmp_path / "ashare.kline.1d.raw.living").glob("**/.staging/*.parquet"))
    out = pl.read_parquet(tmp_path / "ashare.kline.1d.raw.living/year=2026/data.parquet")
    assert len(out) == 1
    assert out["close"][0] == pytest.approx(10.4)


@pytest.mark.asyncio
async def test_eastmoney_daily_kline_source_fetch_end_to_end():
    """验证 EastMoneyDailyKlineSource.fetch() 经 _provider.fetch_quotes 到 frames_to_daily_result 的完整链路。"""
    from cq.data.config.living import LimiterConfig
    from cq.data.living.context import LivingContext
    from cq.data.living.timeseries.eastmoney import EastMoneyDailyKlineSource

    ctx = LivingContext(LivingConfig(limiters={"eastmoney": LimiterConfig(concurrency=1, min_interval=0.0, rpm=60)}))
    src = EastMoneyDailyKlineSource(config=SourceItemConfig(name="eastmoney"), context=ctx)
    src.set_timezone("Asia/Shanghai")
    assert src._provider._rate_limiter is ctx.limiters.get("eastmoney")

    fake_frame = AShareSnapshotFrame(
        symbol="sh.600519",
        timestamp=1796108400000,
        datetime="2026-12-01 15:00:00",
        price=1500.0,
        open=1490.0,
        high=1510.0,
        low=1485.0,
        close=1500.0,
        preclose=1495.0,
        volume=10000.0,
        amount=15000000.0,
    )
    with patch.object(src._provider, "fetch_quotes", new=AsyncMock(return_value=[fake_frame])) as mock_fetch:
        res = await src.fetch("ashare.kline.1d.raw.living", "2026-12-01")
        mock_fetch.assert_awaited_once_with(symbols=None)

    assert res.source == "eastmoney"
    assert len(res.rows) == 1
    assert res.rows[0]["symbol"] == "sh.600519"
    assert res.rows[0]["close"] == pytest.approx(1500.0)
    await src.close()


@pytest.mark.asyncio
async def test_table_source_missing_timezone_raises() -> None:
    """未通过 set_timezone() 注入且未声明 default_timezone 时应显式报错，禁止回退 UTC。"""
    src = EastMoneyDailyKlineSource(config=SourceItemConfig(name="eastmoney"))
    with pytest.raises(ValueError, match="缺失 timezone"):
        _ = src.timezone
    await src.close()
