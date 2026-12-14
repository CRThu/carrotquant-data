"""
tests/unit/living/test_living_storage.py

Living 二级 Parquet 存储管线单元测试：
1. StreamStorage 按 (symbol, timestamp) 入队去重、微批 .staging 刷盘、失败回退与盘后归档；
2. 归档后通过 DataReader / MetadataReader 直接切片查询与统计校验；
3. 启动自愈 heal_pending 自动收敛历史遗留 .staging 分片；
4. ScheduledStorage 对 fields（平铺覆盖 data.parquet）与 events（月度 Hive 按 trade_date 幂等覆盖）的持久化；
5. LivingRuntime 生命周期集成（prepare 自愈、maybe_persist 盘后归档、close 强刷、storage.enabled=False 开关）。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from cq.data.living.config.models import (
    CalendarConfig,
    EventConfig,
    FieldConfig,
    FlushConfig,
    LivingConfig,
    ProviderConfig,
    SourceItemConfig,
    StorageConfig,
    StreamConfig,
)
from cq.data.living.model import AIndexSnapshotFrame, AShareSnapshotFrame, TableFetchResult
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.provider.base import BaseQuoteProvider, ProbeResult
from cq.data.living.runtime import LivingRuntime
from cq.data.living.table_source import BaseTableSource
from cq.data.service.reader import DataReader
from cq.data.service.metadata_reader import MetadataReader


def _make_stock_frame(symbol: str, price: float, ts: int, volume: float = 1000.0) -> AShareSnapshotFrame:
    dt = datetime.fromtimestamp(ts / 1000.0, tz=ZoneInfo("Asia/Shanghai"))
    return AShareSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime=dt.isoformat(timespec="milliseconds"),
        price=price,
        open=price - 0.1,
        high=price + 0.2,
        low=price - 0.2,
        close=price,
        preclose=price - 0.05,
        volume=volume,
        amount=price * volume * 100.0,
        bids=[(price - 0.01, 100.0)],
        asks=[(price + 0.01, 200.0)],
    )


def _make_index_frame(symbol: str, price: float, ts: int) -> AIndexSnapshotFrame:
    dt = datetime.fromtimestamp(ts / 1000.0, tz=ZoneInfo("Asia/Shanghai"))
    return AIndexSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime=dt.isoformat(timespec="milliseconds"),
        price=price,
        open=price - 5.0,
        high=price + 10.0,
        low=price - 8.0,
        close=price,
        preclose=price - 2.0,
        volume=100000.0,
        amount=500000000.0,
    )


@dataclass
class _StubCalendar:
    trading_day: bool = True
    in_session: bool = True

    def load(self) -> bool:
        return True

    def is_trading_day(self, target=None) -> bool:
        return self.trading_day

    def is_in_session(self, dt=None) -> bool:
        return self.in_session

    async def ensure_ready(self, *, save: bool = True) -> bool:
        return False


class _StubQuoteProvider(BaseQuoteProvider):
    name = "tencent"
    table = "aindex.snapshot"
    requires_symbols = True
    supports_full_market = False

    def __init__(self, frames: List[Any]) -> None:
        super().__init__(ProviderConfig(name="tencent"))
        self._frames = frames

    async def probe(self) -> ProbeResult:
        return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table=self.table, sample_count=len(self._frames))

    async def fetch_quotes(self, symbols=None) -> List[Any]:
        return list(self._frames)


class _StubTableSource(BaseTableSource):
    name = "eastmoney"

    def __init__(self, result: TableFetchResult) -> None:
        super().__init__(SourceItemConfig(name="eastmoney"))
        self._result = result

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        return self._result


@pytest.mark.asyncio
async def test_stream_storage_dedup_staging_archive_and_read(tmp_path):
    """验证 StreamStorage 去重入队、.staging 微批刷盘、归档与 DataReader 切片查询全链路。"""
    persister = StreamStorage("ashare.snapshot", tmp_path, timezone="Asia/Shanghai")

    # 2026-11-27 09:31:00+08:00 与 09:31:03+08:00
    ts1 = int(datetime(2026, 11, 27, 9, 31, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts2 = int(datetime(2026, 11, 27, 9, 31, 3, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)

    # 第一轮：2 只股票入队
    added_1 = persister.append([
        _make_stock_frame("sz.000001", 11.0, ts1),
        _make_stock_frame("sh.600000", 10.0, ts1),
    ])
    assert added_1 == 2
    assert persister.pending_count() == 2

    # 第二轮：sz.000001 时间戳未变化应被去重跳过；sh.600000 更新应入队
    added_2 = persister.append([
        _make_stock_frame("sz.000001", 11.0, ts1),
        _make_stock_frame("sh.600000", 10.2, ts2),
    ])
    assert added_2 == 1
    assert persister.pending_count() == 3

    # 刷入 .staging
    flushed = await persister.flush_chunk()
    assert flushed == 3
    assert persister.pending_count() == 0
    assert persister.has_staged_data("2026-11-27") is True

    stage_dir = tmp_path / "ashare.snapshot" / "year=2026" / "month=11" / "day=27" / ".staging"
    assert stage_dir.is_dir()
    assert len(list(stage_dir.glob("*.parquet"))) == 1

    # 归档为日分区 data.parquet 并清理 .staging
    archived = await persister.archive(target_date="2026-11-27")
    assert archived is True
    assert not stage_dir.exists()

    data_file = tmp_path / "ashare.snapshot" / "year=2026" / "month=11" / "day=27" / "data.parquet"
    assert data_file.is_file()

    # 验证按 ["symbol", "timestamp"] 排序及 MetadataReader / DataReader 直接读取
    raw_df = pl.read_parquet(data_file)
    assert raw_df["symbol"].to_list() == ["sh.600000", "sh.600000", "sz.000001"]
    assert raw_df["timestamp"].to_list() == [ts1, ts2, ts1]

    mr = MetadataReader(data_dir=tmp_path)
    assert "ashare.snapshot" in mr.list_series_tables()
    assert mr.list_symbols("ashare.snapshot") == ["sh.600000", "sz.000001"]
    assert mr.get_row_count("ashare.snapshot") == 3

    reader = DataReader(data_dir=tmp_path)
    sliced = reader.read_series("ashare.snapshot", symbols=["sh.600000"], start_date="2026-11-27", end_date="2026-11-27")
    assert len(sliced) == 2
    assert sliced["price"].to_list() == [10.0, 10.2]


@pytest.mark.asyncio
async def test_stream_storage_rollback_on_write_error(tmp_path, monkeypatch):
    """验证微批刷盘失败时缓冲区无损回退，且恢复后可重新成功落盘。"""
    persister = StreamStorage("aindex.snapshot", tmp_path, timezone="Asia/Shanghai")
    ts1 = int(datetime(2026, 11, 27, 9, 31, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    persister.append([_make_index_frame("sh.000001", 3300.0, ts1)])
    assert persister.pending_count() == 1

    orig_write = persister._storage.write_series

    def _boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(persister._storage, "write_series", _boom)
    with pytest.raises(OSError, match="disk full"):
        await persister.flush_chunk()

    # 缓冲记录应被回退保留，故障解除后再次写入并在原顺序之前追加新帧均可完整落盘
    assert persister.pending_count() == 1
    monkeypatch.setattr(persister._storage, "write_series", orig_write)
    ts2 = ts1 + 3000
    assert persister.append([_make_index_frame("sh.000001", 3305.0, ts2)]) == 1
    assert await persister.flush_chunk() == 2
    assert await persister.archive("2026-11-27") is True

    df = DataReader(data_dir=tmp_path).read_series("aindex.snapshot")
    assert df["price"].to_list() == [3300.0, 3305.0]


@pytest.mark.asyncio
async def test_stream_storage_heal_pending_on_startup(tmp_path):
    """验证进程异常退出遗留 .staging 分片时，新实例启动 heal_pending 可自动归档自愈并补全元数据。"""
    ts_old = int(datetime(2026, 11, 26, 14, 50, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    p1 = StreamStorage("aindex.snapshot", tmp_path, timezone="Asia/Shanghai")
    p1.append([_make_index_frame("sh.000001", 3290.0, ts_old)])
    await p1.flush_chunk()

    stage_dir = tmp_path / "aindex.snapshot" / "year=2026" / "month=11" / "day=26" / ".staging"
    assert stage_dir.is_dir()

    # 模拟重启后的新实例执行自愈（此时 _schema_dict 为空，需自动推断补写 metadata.json）
    p2 = StreamStorage("aindex.snapshot", tmp_path, timezone="Asia/Shanghai")
    healed = await p2.heal_pending()
    assert healed is True
    assert not stage_dir.exists()

    data_file = tmp_path / "aindex.snapshot" / "year=2026" / "month=11" / "day=26" / "data.parquet"
    assert data_file.is_file()
    meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("aindex.snapshot", "parquet")
    assert meta["partition"] == "day"
    assert meta["schema"]["price"] == "Float64"
    assert meta["statistics"]["total_rows"] == 1
    assert meta["statistics"]["symbol_count"] == 1
    assert meta["statistics"]["time_steps"] == 1

    df = DataReader(data_dir=tmp_path).read_series("aindex.snapshot")
    assert len(df) == 1
    assert df["price"][0] == 3290.0


@pytest.mark.asyncio
async def test_stream_storage_empty_regression_multiday_and_rearchive(tmp_path):
    """验证空边界、备源时间戳倒退过滤、跨多日按天归档、同日二次归档与并发安全。"""
    import asyncio

    p = StreamStorage("ashare.snapshot", tmp_path, timezone="Asia/Shanghai")
    assert p.append([]) == 0
    assert await p.flush_chunk() == 0
    assert await p.archive() is False
    assert await p.heal_pending() is False

    ts_26 = int(datetime(2026, 11, 26, 14, 59, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_27_a = int(datetime(2026, 11, 27, 9, 31, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_27_old = int(datetime(2026, 11, 27, 9, 30, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_27_b = int(datetime(2026, 11, 27, 9, 31, 3, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)

    assert p.append([
        _make_stock_frame("sz.000001", 11.0, ts_26),   # 停牌或前日股
        _make_stock_frame("sh.600000", 10.0, ts_27_a),
    ]) == 2
    # 时间倒退帧（如备源延迟帧）必须被跳过且不污染 _last_ts_by_symbol
    assert p.append([_make_stock_frame("sh.600000", 9.9, ts_27_old)]) == 0
    assert p.append([_make_stock_frame("sh.600000", 10.0, ts_27_a)]) == 0
    assert await p.flush_chunk() == 2

    # 多日并存：只归档 26 日，27 日 .staging 保留
    assert p.has_staged_data("2026-11-26") is True
    assert p.has_staged_data("2026-11-27") is True
    assert await p.archive("2026-11-26") is True
    assert p.has_staged_data("2026-11-26") is False
    assert p.has_staged_data("2026-11-27") is True

    # 归档 27 日后再次对 27 日增量归档，并发触发 flush_chunk + archive 不丢失数据
    assert await p.archive("2026-11-27") is True
    p.append([_make_stock_frame("sh.600000", 10.5, ts_27_b)])
    await asyncio.gather(p.flush_chunk(), p.archive("2026-11-27"))

    reader = DataReader(data_dir=tmp_path)
    df = reader.read_series("ashare.snapshot")
    assert len(df) == 3
    assert df.filter(pl.col("symbol") == "sh.600000")["price"].to_list() == [10.0, 10.5]
    meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("ashare.snapshot", "parquet")
    assert meta["statistics"]["total_rows"] == 3
    assert meta["statistics"]["time_steps"] == 3


@pytest.mark.asyncio
async def test_scheduled_storage_fields_flat_and_events_monthly_parquet(tmp_path):
    """验证 fields 平铺全量覆盖（含旧 Hive 迁移、失败回滚与 sort_keys 边界）及 events 月度幂等累积。"""
    from unittest.mock import patch

    persister = ScheduledStorage(tmp_path, timezone="Asia/Shanghai")

    # 非法 kind 显式抛 ValueError
    with pytest.raises(ValueError, match="kind"):
        await persister.save_result("ashare.concept", TableFetchResult(columns=[], rows=[], source="eastmoney"), kind="bad")

    # _resolve_sort_keys 边界分支
    assert persister._resolve_sort_keys(["board_code", "symbol"], "fields") == ["board_code", "symbol"]
    assert persister._resolve_sort_keys(["board_code", "board_name"], "fields") == ["board_code"]
    assert persister._resolve_sort_keys(["timestamp", "symbol"], "fields") == ["symbol"]
    assert persister._resolve_sort_keys(["timestamp", "symbol"], "events") == ["timestamp", "symbol"]
    assert persister._resolve_sort_keys(["timestamp"], "events") == ["timestamp"]
    assert persister._resolve_sort_keys(["val"], "fields") is None

    # 1. fields (ashare.concept, kind="fields"): 平铺覆盖写入 data.parquet
    res_d1 = TableFetchResult(
        columns=["board_code", "board_name", "symbol", "stock_name"],
        rows=[
            {"board_code": "BK01", "board_name": "AI", "symbol": "sh.600000", "stock_name": "浦发银行"},
            {"board_code": "BK01", "board_name": "AI", "symbol": "sz.000001", "stock_name": "平安银行"},
        ],
        source="eastmoney",
        trade_date="2026-11-26",
    )
    assert await persister.save_result("ashare.concept", res_d1, kind="fields") == 2

    # 模拟 finalize 抛错失败：回滚清理 .staging，避免与后续新截面拼接污染
    with patch("cq.data.storage.parquet_storage.ParquetStorage.finalize", side_effect=OSError("disk full")):
        with pytest.raises(OSError, match="disk full"):
            await persister.save_result("ashare.concept", res_d1, kind="fields")
    assert not (tmp_path / "ashare.concept" / ".staging").exists()

    res_d2 = TableFetchResult(
        columns=["board_code", "board_name", "symbol", "stock_name"],
        rows=[
            {"board_code": "BK02", "board_name": "算力", "symbol": "sh.600000", "stock_name": "浦发银行"},
        ],
        source="eastmoney",
        trade_date="2026-11-27",
    )
    assert await persister.save_result("ashare.concept", res_d2, kind="fields") == 1

    concept_file = tmp_path / "ashare.concept" / "data.parquet"
    assert concept_file.is_file()
    assert not list((tmp_path / "ashare.concept").glob("year=*"))

    reader = DataReader(data_dir=tmp_path)
    df_field = reader.read_events("ashare.concept")
    assert len(df_field) == 1
    assert df_field["board_code"].to_list() == ["BK02"]
    assert "trade_date" not in df_field.columns
    assert "timestamp" not in df_field.columns

    meta_reader = MetadataReader(data_dir=tmp_path)
    meta = meta_reader.meta_mgr.load("ashare.concept", "parquet")
    assert meta["category"] == "fields"
    assert meta["layout"] == "flat"
    assert meta["partition"] == "none"
    assert meta["statistics"]["total_rows"] == 1
    assert "symbol_count" not in meta["statistics"]
    assert meta_reader.get_time_range("ashare.concept") == ("", "")
    assert meta_reader.get_row_count("ashare.concept") == 1
    assert "board_code" in meta_reader.get_schema("ashare.concept")

    # 2. events (ashare.dragon_tiger, kind="events"): 月度 Hive 多日累积 + 同日幂等覆盖
    from cq.data.living.utils import trade_date_close_ts

    ts_26 = trade_date_close_ts("2026-11-26", "Asia/Shanghai")
    ts_27 = trade_date_close_ts("2026-11-27", "Asia/Shanghai")
    ev_d1 = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "net_buy"],
        rows=[
            {"symbol": "sh.600000", "datetime": "2026-11-26T15:00:00.000+08:00", "timestamp": ts_26, "net_buy": 100.0},
            {"symbol": "sz.000001", "datetime": "2026-11-26T15:00:00.000+08:00", "timestamp": ts_26, "net_buy": 200.0},
        ],
        source="eastmoney",
        trade_date="2026-11-26",
    )
    ev_d2 = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "net_buy"],
        rows=[{"symbol": "sz.000001", "datetime": "2026-11-27T15:00:00.000+08:00", "timestamp": ts_27, "net_buy": 12345.0}],
        source="eastmoney",
        trade_date="2026-11-27",
    )
    ev_d1_retry = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "net_buy"],
        rows=[{"symbol": "sh.600000", "datetime": "2026-11-26T15:00:00.000+08:00", "timestamp": ts_26, "net_buy": 999.0}],
        source="eastmoney",
        trade_date="2026-11-26",
    )
    assert await persister.save_result("ashare.dragon_tiger", ev_d1, kind="events") == 2
    assert await persister.save_result("ashare.dragon_tiger", ev_d2, kind="events") == 1
    assert await persister.save_result("ashare.dragon_tiger", ev_d1_retry, kind="events") == 1

    assert (tmp_path / "ashare.dragon_tiger" / "year=2026" / "month=11" / "data.parquet").is_file()

    ev_all = reader.read_events("ashare.dragon_tiger")
    assert len(ev_all) == 2
    assert "trade_date" not in ev_all.columns
    assert ev_all.filter(pl.col("timestamp") == ts_26)["symbol"].to_list() == ["sh.600000"]
    assert ev_all.filter(pl.col("timestamp") == ts_26)["net_buy"].to_list() == [999.0]
    assert ev_all.filter(pl.col("timestamp") == ts_27)["net_buy"].to_list() == [12345.0]
    ev_meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("ashare.dragon_tiger", "parquet")
    assert ev_meta["layout"] == "hive"
    assert ev_meta["partition"] == "month"
    assert "symbol_count" not in ev_meta["statistics"]


@pytest.mark.asyncio
async def test_scheduled_storage_t0_null_schema_cross_month_and_heal_pending(tmp_path):
    """验证 T+0 全空 Float64 显式 Schema、跨月写入联合读取、多行 timestamp 转 datetime 与 heal_pending。"""
    from cq.data.provider.em_primitives import LHB_SCHEMA

    persister = ScheduledStorage(tmp_path, timezone="Asia/Shanghai")

    # 空行直接返回 0
    assert await persister.save_result("ashare.dragon_tiger", TableFetchResult(columns=[], rows=[], source="eastmoney")) == 0

    # T+0 当日 day1_change_rate~day10_change_rate 全 None，借助 schema 保持 Float64 而非 pl.Null
    from cq.data.living.utils import trade_date_close_ts

    lhb_std_schema = {
        "symbol": "String",
        "datetime": "String",
        "timestamp": "Int64",
        **{k: v for k, v in LHB_SCHEMA.items() if k not in ("symbol", "trade_date")},
    }
    res_nov_t0 = TableFetchResult(
        columns=list(lhb_std_schema.keys()),
        rows=[
            {
                "symbol": "sh.600000",
                "datetime": "2026-11-30T15:00:00.000+08:00",
                "timestamp": trade_date_close_ts("2026-11-30", "Asia/Shanghai"),
                "stock_name": "浦发银行",
                "explain": "买一主买",
                "close_price": 10.5,
                "change_rate": 10.0,
                "net_amount": 100.0,
                "buy_amount": 200.0,
                "sell_amount": 100.0,
                "deal_amount": 300.0,
                "market_amount": 1000.0,
                "deal_net_ratio": 10.0,
                "deal_amount_ratio": 30.0,
                "turnover_rate": 5.0,
                "float_market_cap": 10000.0,
                "explanation": "涨幅偏离",
                "day1_change_rate": None,
                "day2_change_rate": None,
                "day5_change_rate": None,
                "day10_change_rate": None,
            }
        ],
        source="eastmoney",
        trade_date="2026-11-30",
        schema=lhb_std_schema,
    )
    res_dec_t1 = TableFetchResult(
        columns=list(lhb_std_schema.keys()),
        rows=[
            {
                **res_nov_t0.rows[0],
                "datetime": "2026-12-01T15:00:00.000+08:00",
                "timestamp": trade_date_close_ts("2026-12-01", "Asia/Shanghai"),
                "day1_change_rate": 3.5,
                "day2_change_rate": -1.2,
            }
        ],
        source="eastmoney",
        trade_date="2026-12-01",
        schema=lhb_std_schema,
    )
    assert await persister.save_result("ashare.dragon_tiger", res_nov_t0) == 1
    assert await persister.save_result("ashare.dragon_tiger", res_dec_t1) == 1

    meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("ashare.dragon_tiger", "parquet")
    assert meta["schema"]["day1_change_rate"] == "Float64"
    assert meta["schema"]["day10_change_rate"] == "Float64"

    # 跨 2026-11 与 2026-12 联合读取不应报 SchemaError，且核心键列置顶与离线一致
    df_cross = DataReader(data_dir=tmp_path).read_events("ashare.dragon_tiger")
    assert len(df_cross) == 2
    assert df_cross.columns[:3] == ["symbol", "datetime", "timestamp"]
    assert df_cross["day1_change_rate"].to_list() == [None, 3.5]

    # 纯持久化契约守门：缺失 timestamp/datetime 或携带未清洗 trade_date 时必须显式抛 ValueError
    ts_a = int(datetime(2026, 11, 26, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_b = int(datetime(2026, 11, 27, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    with pytest.raises(ValueError, match="pre-standardized"):
        await persister.save_result(
            "custom.ev.missing_dt",
            TableFetchResult(
                columns=["timestamp", "val"],
                rows=[{"timestamp": ts_a, "val": 1.0}],
                source="eastmoney",
                trade_date="2026-11-26",
            ),
        )
    with pytest.raises(ValueError, match="trade_date"):
        await persister.save_result(
            "custom.ev.raw_td",
            TableFetchResult(
                columns=["trade_date", "timestamp", "datetime", "val"],
                rows=[
                    {
                        "trade_date": "2026-11-26",
                        "timestamp": ts_a,
                        "datetime": "2026-11-26T15:00:00.000+08:00",
                        "val": 1.0,
                    }
                ],
                source="eastmoney",
                trade_date="2026-11-26",
            ),
        )

    # 非法或缺失时间列应显式抛 ValueError
    with pytest.raises(ValueError):
        await persister.save_result(
            "custom.ev.bad",
            TableFetchResult(columns=["v"], rows=[{"v": 1}], source="eastmoney", trade_date="bad-date"),
        )

    # ScheduledStorage.heal_pending 自愈孤立 .staging 分片
    orphan_stage = tmp_path / "orphan.event" / "year=2026" / "month=11" / ".staging"
    orphan_stage.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "trade_date": ["2026-11-25"],
        "symbol": ["sh.600000"],
        "timestamp": [ts_a],
        "v": [42.0],
    }).write_parquet(orphan_stage / "part_orphan.parquet")
    assert await persister.heal_pending("orphan.event") is True
    assert not orphan_stage.exists()
    df_healed = DataReader(data_dir=tmp_path).read_events("orphan.event")
    assert df_healed["v"].to_list() == [42.0]

    # ScheduledStorage.heal_pending(kind="fields")：多份遗留分片仅保留最新、剔除旧 metadata 死列并收敛至平铺 data.parquet
    from cq.data.storage.metadata import save_metadata

    save_metadata(
        tmp_path,
        "orphan.field",
        "parquet",
        {
            "table_id": "orphan.field",
            "category": "event",
            "format": "parquet",
            "partition": "month",
            "layout": "hive",
            "schema": {
                "board_code": "String",
                "symbol": "String",
                "trade_date": "String",
                "timestamp": "Int64",
                "datetime": "String",
            },
            "statistics": {"total_rows": 1},
        },
        format_suffix=False,
    )
    flat_field_stage = tmp_path / "orphan.field" / ".staging"
    flat_field_stage.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "board_code": ["BK_OLD"],
        "symbol": ["sh.600000"],
        "trade_date": ["2026-11-25"],
        "timestamp": [ts_a],
        "datetime": ["2026-11-25T15:00:00.000+08:00"],
    }).write_parquet(flat_field_stage / "part_0001.parquet")
    pl.DataFrame({
        "board_code": ["BK_NEW"],
        "symbol": ["sz.000001"],
        "trade_date": ["2026-11-26"],
    }).write_parquet(flat_field_stage / "part_0002.parquet")

    assert await persister.heal_pending("orphan.field", kind="fields") is True
    assert not flat_field_stage.exists()
    assert (tmp_path / "orphan.field" / "data.parquet").is_file()
    df_healed_field = DataReader(data_dir=tmp_path).read_events("orphan.field")
    assert df_healed_field["board_code"].to_list() == ["BK_NEW"]
    assert "timestamp" not in df_healed_field.columns
    healed_field_meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("orphan.field", "parquet")
    assert healed_field_meta["layout"] == "flat"
    assert "timestamp" not in healed_field_meta["schema"]

    # 空根目录 .staging 不应误导 Hive 月度 events heal_pending；平铺 events .staging 正常自愈
    empty_root_staging = tmp_path / "orphan.event" / ".staging"
    empty_root_staging.mkdir(parents=True, exist_ok=True)
    flat_event_stage = tmp_path / "orphan.flat.event" / ".staging"
    flat_event_stage.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "symbol": ["sh.600000"],
        "trade_date": ["2026-11-26"],
        "back_adj_factor": [1.5],
        "timestamp": [ts_b],
        "datetime": ["2026-11-26T15:00:00.000+08:00"],
    }).write_parquet(flat_event_stage / "part_0001.parquet")
    assert await persister.heal_pending("orphan.flat.event", kind="events") is True
    assert not flat_event_stage.exists()
    assert (tmp_path / "orphan.flat.event" / "data.parquet").is_file()


@pytest.mark.asyncio
async def test_runtime_persistence_lifecycle_and_disabled_flag(tmp_path):
    """验证 LivingRuntime 集成：关闭强刷、盘后 archive 触发及 storage.enabled=False 零落盘。"""
    ts_close = int(datetime(2026, 11, 27, 14, 59, 57, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30", "13:00-15:00"])},
        streams=[
            StreamConfig(
                table="aindex.snapshot",
                calendar="cn_stock",
                flush=FlushConfig(chunk="10m", archive="15:05"),
                sources=[ProviderConfig(name="tencent")],
            )
        ],
        events=[
            EventConfig(
                table="ashare.dragon_tiger",
                calendar="cn_stock",
                update_at="00:00",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
        fields=[
            FieldConfig(
                table="ashare.concept",
                calendar="cn_stock",
                file=str(tmp_path / "concept.json"),
                update_at="00:00",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
    )

    frame = _make_index_frame("sh.000001", 3350.0, ts_close)
    ts_ev_27 = int(datetime(2026, 11, 27, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ev_res = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "net_buy"],
        rows=[{"symbol": "sh.600000", "datetime": "2026-11-27T15:00:00.000+08:00", "timestamp": ts_ev_27, "net_buy": 88.0}],
        source="eastmoney",
        trade_date="2026-11-27",
    )
    fld_res = TableFetchResult(
        columns=["board_code", "board_name", "symbol", "stock_name"],
        rows=[{"board_code": "BK01", "board_name": "AI", "symbol": "sh.600000", "stock_name": "浦发银行"}],
        source="eastmoney",
        trade_date="2026-11-27",
    )

    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: _StubQuoteProvider([frame]),
        calendar_factory=lambda _, __: _StubCalendar(),
        event_source_factory=lambda _, __, **kw: _StubTableSource(ev_res),
        field_source_factory=lambda _, __, **kw: _StubTableSource(fld_res),
        symbols_override={"aindex.snapshot": ["sh.000001"]},
    )

    await runtime.prepare()
    runner = runtime.runners["aindex.snapshot"]
    await runner.open()
    assert await runner.poll_once() == 1
    assert runner._storage is not None and runner._storage.pending_count() == 1

    # 退出关闭强制将微批刷至 .staging
    await runner.close()
    assert runner._storage.pending_count() == 0
    assert runner._storage.has_staged_data("2026-11-27") is True

    # 模拟到达 15:05 盘后归档时间点（由独立 DailyRunner 驱动）
    await runtime._archive_runners["aindex.snapshot"].tick_once(
        now=datetime(2026, 11, 27, 15, 5, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
    )
    assert runner._storage.has_staged_data("2026-11-27") is False
    assert (tmp_path / "aindex.snapshot" / "year=2026" / "month=11" / "day=27" / "data.parquet").is_file()

    # 定时表刷新即落盘（events 落月度 Parquet，fields 落平铺覆盖 Parquet）
    await runtime.scheduled_runners["ashare.dragon_tiger"].poll_once()
    await runtime.scheduled_runners["ashare.concept"].poll_once()
    assert (tmp_path / "ashare.dragon_tiger" / "year=2026" / "month=11" / "data.parquet").is_file()
    assert (tmp_path / "ashare.concept" / "data.parquet").is_file()

    # storage_enabled=False 时流与定时表均不创建持久化目录
    disabled_dir = tmp_path / "disabled_out"
    rt_disabled = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: _StubQuoteProvider([frame]),
        calendar_factory=lambda _, __: _StubCalendar(),
        event_source_factory=lambda _, __, **kw: _StubTableSource(ev_res),
        field_source_factory=lambda _, __, **kw: _StubTableSource(fld_res),
        symbols_override={"aindex.snapshot": ["sh.000001"]},
        storage_dir=str(disabled_dir),
        storage_enabled=False,
    )
    await rt_disabled.runners["aindex.snapshot"].open()
    await rt_disabled.runners["aindex.snapshot"].poll_once()
    await rt_disabled.runners["aindex.snapshot"].close()
    await rt_disabled.scheduled_runners["ashare.dragon_tiger"].poll_once()
    await rt_disabled.scheduled_runners["ashare.concept"].poll_once()
    assert not disabled_dir.exists()


@pytest.mark.asyncio
async def test_stream_runner_run_loop_chunk_session_exit_archive_and_graceful_stop(tmp_path, monkeypatch):
    """真实启动 StreamRunner.run() / LivingRuntime.start()/stop()，校验定时刷盘、休市刷盘、停牌股归档与优雅停机。"""
    import asyncio
    import cq.data.living.runtime as runtime_mod
    import cq.data.living.scheduler as scheduler_mod

    class _FrozenIntradayDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 27, 14, 59, 30, tzinfo=tz)

    monkeypatch.setattr(runtime_mod, "datetime", _FrozenIntradayDatetime)
    monkeypatch.setattr(scheduler_mod, "datetime", _FrozenIntradayDatetime)

    ts_prev = int(datetime(2026, 11, 20, 14, 59, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_base = int(datetime(2026, 11, 27, 14, 59, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    tick = {"n": 0}

    class _SeqProvider(BaseQuoteProvider):
        name = "tencent"
        table = "ashare.snapshot"
        requires_symbols = True
        supports_full_market = False

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider="tencent", table="ashare.snapshot", sample_count=2)

        async def fetch_quotes(self, symbols=None) -> List[Any]:
            tick["n"] += 1
            return [
                _make_stock_frame("sz.000001", 8.5, ts_prev),  # 停牌股保持历史日时间戳
                _make_stock_frame("sh.600000", 10.0 + tick["n"] * 0.1, ts_base + tick["n"] * 1000),
            ]

    cal = _StubCalendar(trading_day=True, in_session=True)
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30", "13:00-15:00"])},
        streams=[
            StreamConfig(
                table="ashare.snapshot",
                calendar="cn_stock",
                interval="30ms",
                close_delay="0s",
                flush=FlushConfig(chunk="150ms", archive="15:05"),
                sources=[ProviderConfig(name="tencent")],
            )
        ],
    )
    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: _SeqProvider(ProviderConfig(name="tencent")),
        calendar_factory=lambda _, __: cal,
        symbols_override={"ashare.snapshot": ["sh.600000", "sz.000001"]},
        max_idle_sleep_seconds=0.05,
    )

    await runtime.start()
    try:
        # 1. 在 run() 主循环中等待到达 chunk="1s"，触发周期性微批刷盘至 .staging
        runner = runtime.runners["ashare.snapshot"]
        assert runner._storage is not None
        for _ in range(40):
            if runner._storage.has_staged_data("2026-11-27"):
                break
            await asyncio.sleep(0.05)
        assert runner._storage.has_staged_data("2026-11-27") is True
        assert runner._storage.has_staged_data("2026-11-20") is True

        # 2. 切换至休市 (in_session=False) 应立即刷出残余缓冲
        cal.in_session = False
        for _ in range(20):
            if runner._storage.pending_count() == 0:
                break
            await asyncio.sleep(0.03)
        assert runner._storage.pending_count() == 0

        # 3. 到达 15:05 盘后归档（由独立 DailyRunner 驱动）：当日与停牌股历史日分片一并归档；当日不重复归档，次日自动复位
        archive_calls = 0
        orig_archive = runner._storage.archive

        async def _spy_archive(*args, **kwargs):
            nonlocal archive_calls
            archive_calls += 1
            return await orig_archive(*args, **kwargs)

        runner._storage.archive = _spy_archive
        archive_job = runtime._archive_runners["ashare.snapshot"]
        t_close_d1 = datetime(2026, 11, 27, 15, 5, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
        await archive_job.tick_once(now=t_close_d1)
        await archive_job.tick_once(now=t_close_d1)
        assert archive_calls == 1
        assert runner._storage.has_staged_data() is False

        # 次日再收到新数据且到达 15:05 应允许重新归档
        ts_next = int(datetime(2026, 11, 28, 14, 59, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
        runner._storage.append([_make_stock_frame("sh.600000", 11.2, ts_next)])
        await archive_job.tick_once(now=datetime(2026, 11, 28, 15, 5, 0, tzinfo=ZoneInfo("Asia/Shanghai")))
        assert archive_calls == 2
    finally:
        await runtime.stop()

    assert not runtime.scheduler.is_running
    reader = DataReader(data_dir=tmp_path)
    df = reader.read_series("ashare.snapshot")
    assert set(df["symbol"].to_list()) == {"sh.600000", "sz.000001"}


@pytest.mark.asyncio
async def test_scheduled_table_runner_retry_on_persist_failure(tmp_path):
    """验证定时表 Parquet 落盘失败后，保留待补偿结果并在下轮自动重试写入而不重打外部数据源。"""
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30"])},
        events=[
            EventConfig(
                table="ashare.dragon_tiger",
                calendar="cn_stock",
                update_at="00:00",
                retry_interval="0s",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
    )
    fetch_calls = {"n": 0}
    today_str = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d")
    ts_today = int(datetime.strptime(today_str, "%Y-%m-%d").replace(hour=15, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ev_res = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "net_buy"],
        rows=[{"symbol": "sh.600000", "datetime": f"{today_str}T15:00:00.000+08:00", "timestamp": ts_today, "net_buy": 88.0}],
        source="eastmoney",
        trade_date=today_str,
    )

    class _CountingSource(BaseTableSource):
        name = "eastmoney"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            fetch_calls["n"] += 1
            return ev_res

    rt = LivingRuntime(
        cfg,
        calendar_factory=lambda _, __: _StubCalendar(),
        event_source_factory=lambda _, __, **kw: _CountingSource(SourceItemConfig(name="eastmoney")),
    )
    runner = rt.scheduled_runners["ashare.dragon_tiger"]
    assert rt._scheduled_storage is not None

    orig_save = rt._scheduled_storage.save_result
    fail_once = {"flag": True}

    async def _flaky_save(*args, **kwargs):
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise OSError("temporary io error")
        return await orig_save(*args, **kwargs)

    rt._scheduled_storage.save_result = _flaky_save

    # 首轮 fetch 成功，save_result 抛错被捕获隔离，保留 _pending_save
    daily = next(j for j in rt.scheduler.jobs if j.name == "events-ashare.dragon_tiger")
    assert await daily.tick_once() is True
    assert fetch_calls["n"] == 1
    assert runner._pending_save is not None

    # 次轮过冷却期后由 DailyRunner 自动触发补偿落盘，不再重打外部数据源
    import asyncio
    await asyncio.sleep(0.06)
    assert await daily.tick_once() is True
    assert fetch_calls["n"] == 1
    assert runner._pending_save is None
    df = DataReader(data_dir=tmp_path).read_events("ashare.dragon_tiger")
    assert len(df) == 1


@pytest.mark.asyncio
async def test_scheduled_runner_pending_save_does_not_starve_new_fetch(tmp_path):
    """验证 _pending_save 重试失败不会阻塞新一轮独立节流的 fetch()（如 field 新快照）。"""
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30"])},
        fields=[
            FieldConfig(
                table="ashare.concept",
                calendar="cn_stock",
                update_at="00:00",
                retry_interval="10m",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
    )
    day_new = TableFetchResult(
        columns=["board_code", "symbol", "trade_date"],
        rows=[{"board_code": "BK_TODAY", "symbol": "sh.600000", "trade_date": "2026-11-27"}],
        source="eastmoney",
        trade_date="2026-11-27",
    )
    fetch_calls = {"n": 0}

    class _FieldSource(BaseTableSource):
        name = "eastmoney"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            fetch_calls["n"] += 1
            return day_new

    rt = LivingRuntime(
        cfg,
        calendar_factory=lambda _, __: _StubCalendar(),
        field_source_factory=lambda _, __, **kw: _FieldSource(SourceItemConfig(name="eastmoney")),
    )
    runner = rt.scheduled_runners["ashare.concept"]
    runner._pending_save = TableFetchResult(
        columns=["board_code", "symbol", "trade_date"],
        rows=[{"board_code": "BK_YESTERDAY", "symbol": "sh.600000", "trade_date": "2026-11-26"}],
        source="eastmoney",
        trade_date="2026-11-26",
    )

    orig_save = rt._scheduled_storage.save_result
    calls = {"n": 0}

    async def _fail_pending_then_ok(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("pending retry error")
        return await orig_save(*args, **kwargs)

    rt._scheduled_storage.save_result = _fail_pending_then_ok

    assert await runner.poll_once() is True
    assert fetch_calls["n"] == 1
    assert runner._pending_save is None
    df = DataReader(data_dir=tmp_path).read_events("ashare.concept")
    assert df["board_code"].to_list() == ["BK_TODAY"]


@pytest.mark.asyncio
async def test_living_storage_persists_attrs_and_supports_find_tables(tmp_path):
    """验证 StreamStorage 与 ScheduledStorage 支持将 attrs 写入 metadata.json 并被 MetadataReader 检索。"""
    from cq.data.living.model import TableFetchResult

    ts = int(datetime(2026, 11, 26, 10, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    stream_attrs = {"market": "ashare", "domain": "snapshot", "freq": "tick"}
    ss = StreamStorage("ashare.snapshot", tmp_path, timezone="Asia/Shanghai", attrs=stream_attrs)
    ss.append([_make_stock_frame("sh.600000", 10.5, ts)])
    assert await ss.archive("2026-11-26") is True

    field_attrs = {"market": "ashare", "domain": "concept"}
    sched = ScheduledStorage(
        tmp_path,
        timezone="Asia/Shanghai",
        table_attrs={"ashare.concept": field_attrs},
    )
    await sched.save_result(
        "ashare.concept",
        TableFetchResult(
            columns=["board_code", "board_name", "symbol"],
            rows=[{"board_code": "BK001", "board_name": "AI", "symbol": "sh.600000"}],
            source="eastmoney",
            trade_date="2026-11-26",
        ),
        kind="fields",
    )

    reader = MetadataReader(data_dir=tmp_path)
    assert reader.get_attrs("ashare.snapshot", format="parquet") == stream_attrs
    assert reader.get_attrs("ashare.concept", format="parquet") == field_attrs
    assert reader.find_tables(market="ashare", domain="snapshot") == ["ashare.snapshot"]
    assert reader.find_tables(market="ashare", domain="concept") == ["ashare.concept"]
    assert reader.meta_mgr.load("ashare.snapshot", "parquet")["provider"] == "living"
    assert reader.meta_mgr.load("ashare.concept", "parquet")["provider"] == "living"


@pytest.mark.asyncio
async def test_stream_storage_cross_utc_midnight_archive_and_read(tmp_path):
    """验证美股等跨 UTC 00:00 午夜市场：同一本地交易日跨越 2 个 UTC 物理目录时的暂存探测、定向归档与读取。"""
    persister = StreamStorage("us.snapshot", tmp_path, timezone="America/New_York")
    # 2024-06-05 美东 EDT (UTC-4) 盘中 10:00 (= UTC 2024-06-05 14:00) 与 21:00 (= UTC 2024-06-06 01:00)
    ts_day1 = int(datetime(2024, 6, 5, 10, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    ts_day2 = int(datetime(2024, 6, 5, 21, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)
    # 下一本地交易日 2024-06-06 美东 21:00 (= UTC 2024-06-07 01:00)，归档 06-05 时不应误收
    ts_next_day = int(datetime(2024, 6, 6, 21, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)

    persister.append([
        _make_stock_frame("AAPL", 190.0, ts_day1),
        _make_stock_frame("AAPL", 191.5, ts_day2),
        _make_stock_frame("AAPL", 195.0, ts_next_day),
    ])
    assert await persister.flush_chunk() == 3

    utc_d1_stage = tmp_path / "us.snapshot" / "year=2024" / "month=06" / "day=05" / ".staging"
    utc_d2_stage = tmp_path / "us.snapshot" / "year=2024" / "month=06" / "day=06" / ".staging"
    utc_d3_stage = tmp_path / "us.snapshot" / "year=2024" / "month=06" / "day=07" / ".staging"
    assert utc_d1_stage.is_dir() and utc_d2_stage.is_dir() and utc_d3_stage.is_dir()

    assert persister.has_staged_data("2024-06-05") is True
    assert await persister.archive("2024-06-05") is True
    assert not utc_d1_stage.exists()
    assert not utc_d2_stage.exists()
    # 次日 .staging 保持未归档
    assert utc_d3_stage.is_dir()

    meta = MetadataReader(data_dir=tmp_path).meta_mgr.load("us.snapshot", "parquet")
    assert meta["timezone"] == "America/New_York"

    df = DataReader(data_dir=tmp_path).read_series("us.snapshot", start_date="2024-06-05", end_date="2024-06-05")
    assert df["price"].to_list() == [190.0, 191.5]


@pytest.mark.asyncio
async def test_scheduled_storage_has_events_trade_date_cross_utc_month(tmp_path: Path):
    """验证非 UTC 时区跨月零点收盘的事件，has_events_trade_date 能通过 UTC 月度投影正确命中。"""
    from cq.data.storage.metadata import load_metadata, save_metadata

    # America/Los_Angeles (UTC-8): 2026-11-30 16:30 -> UTC 2026-12-01 00:30 (落入 year=2026/month=12)
    tz_la = "America/Los_Angeles"
    ts_cross = int(datetime(2026, 11, 30, 16, 30, 0, tzinfo=ZoneInfo(tz_la)).timestamp() * 1000)
    persister = ScheduledStorage(tmp_path, timezone=tz_la)
    res = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "val"],
        rows=[{"symbol": "AAPL", "datetime": "2026-11-30T16:30:00.000-08:00", "timestamp": ts_cross, "val": 1.0}],
        source="stub",
        trade_date="2026-11-30",
    )
    assert await persister.save_result("us.events", res, kind="events") == 1
    assert (tmp_path / "us.events" / "year=2026" / "month=12" / "data.parquet").is_file()

    # 清空 synced_trade_date 强制走 Parquet 回退扫描，仍能跨月命中 2026-11-30
    meta = load_metadata(tmp_path, "us.events", "parquet", format_suffix=False)
    meta["statistics"].pop("synced_trade_date", None)
    save_metadata(tmp_path, "us.events", "parquet", meta, format_suffix=False)

    assert persister.has_events_trade_date("us.events", "2026-11-30") is True
    assert persister.has_events_trade_date("us.events", "2026-12-01") is False
