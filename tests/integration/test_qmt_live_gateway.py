"""本机真实 qmt-gateway 全接口联调集成测试（默认不执行，需显式运行 `uv run pytest -m qmt`）。

覆盖全部已接入接口：
  1. 同步 QmtRestClient 全量方法（health, status, get_full_tick, download_history_data,
     get_market_data, get_sector_list, get_stock_list_in_sector, get_trading_dates）
  2. Offline QmtProvider 全量 9 张注册表（get_all_symbols + fetch）：
     ashare.kline.{1d,1m}.raw.qmt, ashare.tick.raw.qmt, aindex.kline.{1d,1m}.raw.qmt,
     aindex.tick.raw.qmt, ashare.adj_factor.qmt, ashare.xdxr.qmt, ashare.sector.qmt
  3. 异步 AsyncQmtRestClient 全量方法（health, status, get_full_tick, get_sector_list, get_stock_list_in_sector）
  4. Living 实时流驱动：QmtAShareProvider / QmtAIndexProvider 的 rest 与 ws（共享长连接）双模式 + probe()
  5. Living 定时表源：QmtDailyKlineSource (ashare.kline.1d) 与 QmtSectorFieldSource (ashare.sector)

前置条件：
  - 本机已启动大 QMT 客户端与 `qmt-gateway`（默认 http://127.0.0.1:18800）；
  - 环境变量或仓库根目录 `.env` 已配置 `QMT_GATEWAY_QUOTE_KEY`（可选 `QMT_GATEWAY_URL`）。
  - 所有用例均为只读验证，不写入生产数据目录。
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta
from typing import Tuple
from zoneinfo import ZoneInfo

import pytest
from dotenv import dotenv_values

from cq.data.config.living import ProviderConfig, SourceItemConfig
from cq.data.living.events import QmtAdjFactorEventSource, QmtXdxrEventSource
from cq.data.living.fields import QmtSectorFieldSource
from cq.data.living.provider import QmtAIndexProvider, QmtAShareProvider
from cq.data.living.symbols import QmtAShareSymbolSource, QmtIndexSymbolSource
from cq.data.living.timeseries import QmtDailyKlineSource
from cq.data.living.timeseries._utils import DAILY_KLINE_COLUMNS
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_GATEWAY_URL,
    QMT_ADJ_FACTOR_COLUMNS,
    QMT_SECTOR_COLUMNS,
    QMT_XDXR_COLUMNS,
    AsyncQmtRestClient,
    QmtAuthError,
    QmtRestClient,
    filter_public_sectors,
)
from cq.data.provider.qmt_provider import QmtProvider

pytestmark = pytest.mark.qmt

_KLINE_REQUIRED_COLS = {
    "symbol",
    "datetime",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "preclose",
    "volume",
    "amount",
    "suspend_flag",
}


def _load_live_qmt_env() -> Tuple[str, str]:
    """读取真实 qmt-gateway 地址与只读 QUOTE_KEY；缺失时显式失败（杜绝假阳性跳过）。"""
    dotenv_map = dotenv_values(".env") if os.path.exists(".env") else {}
    url = (
        os.environ.get("QMT_GATEWAY_URL")
        or dotenv_map.get("QMT_GATEWAY_URL")
        or DEFAULT_QMT_GATEWAY_URL
    ).strip()
    token = (
        os.environ.get("QMT_GATEWAY_QUOTE_KEY")
        or dotenv_map.get("QMT_GATEWAY_QUOTE_KEY")
        or ""
    ).strip()
    assert token, (
        "运行 `-m qmt` 实机联调需要配置 QMT_GATEWAY_QUOTE_KEY（环境变量或仓库根目录 .env）"
    )
    return url, token


def _recent_trading_window(client: QmtRestClient, *, days_back: int = 30) -> Tuple[str, str, str]:
    """基于交易所真实历史交易日历计算近期已完成交易窗口，避免节假日/周末或盘前切日后尚未开盘导致空区间。"""
    now_sh = datetime.now(ZoneInfo("Asia/Shanghai"))
    end_dt = now_sh.date()
    start_compact = (end_dt - timedelta(days=days_back)).strftime("%Y%m%d")
    end_compact = end_dt.strftime("%Y%m%d")
    dates = client.get_trading_dates(market="SH", start_date=start_compact, end_date=end_compact)
    # QMT 在 08:30~08:45 盘前切日后即包含当日交易日，盘前/盘中尚未收盘时排除当日以保证 1d/1m/tick 均已完整落盘
    if dates and dates[-1] == end_compact and now_sh.hour < 15:
        dates = dates[:-1]
    assert len(dates) >= 2, f"近 {days_back} 天内已完成交易日不足: {dates}"
    start_iso = f"{dates[-min(len(dates), 5)][:4]}-{dates[-min(len(dates), 5)][4:6]}-{dates[-min(len(dates), 5)][6:8]}"
    end_iso = f"{dates[-1][:4]}-{dates[-1][4:6]}-{dates[-1][6:8]}"
    return start_iso, end_iso, dates[-1]


def test_qmt_live_sync_rest_client_all_endpoints() -> None:
    """验证同步 QmtRestClient 全部 8 个接口连通性与返回契约。"""
    url, token = _load_live_qmt_env()

    with QmtRestClient(url=url, token=token, timeout=30.0) as client:
        assert client.health().get("status") == "ok"

        status = client.status()
        assert isinstance(status, dict)

        full_tick = client.get_full_tick(["sh.600000", "sh.000001"])
        ticks = full_tick.get("ticks")
        assert isinstance(ticks, dict) and len(ticks) >= 1

        start_iso, end_iso, _ = _recent_trading_window(client)
        start_compact = start_iso.replace("-", "")
        end_compact = end_iso.replace("-", "")

        dl_resp = client.download_history_data(
            "sh.600000",
            period="1d",
            start_time=start_compact,
            end_time=end_compact,
        )
        assert isinstance(dl_resp, dict)

        md_resp = client.get_market_data(
            ["sh.600000"],
            period="1d",
            fields=("time", "open", "high", "low", "close", "volume", "amount", "preClose", "suspendFlag"),
            start_time=start_compact,
            end_time=end_compact,
            fill_data=False,
        )
        assert isinstance(md_resp.get("data"), dict)

        sectors = client.get_sector_list()
        public_sectors = filter_public_sectors(sectors)
        assert len(public_sectors) > 100

        ashare_stocks = client.get_stock_list_in_sector("沪深京A股")
        assert len(ashare_stocks) > 4000

        divid = client.get_divid_factors("sh.600000")
        assert isinstance(divid, dict) and len(divid) > 10


def test_qmt_live_offline_provider_all_tables() -> None:
    """验证 Offline QmtProvider 全部 9 张注册表的 get_all_symbols() 与 fetch()。"""
    url, token = _load_live_qmt_env()
    with QmtRestClient(url=url, token=token, timeout=30.0) as client:
        start_str, end_str, _ = _recent_trading_window(client)

    provider = QmtProvider(url=url, token=token, timeout=30.0, download_before_read=True)
    try:
        # 1. 全量标的与板块发现
        ashare_syms = provider.get_all_symbols("ashare.kline.1d.raw.qmt")
        assert len(ashare_syms) > 4000 and "sh.600000" in ashare_syms

        aindex_syms = provider.get_all_symbols("aindex.kline.1d.raw.qmt")
        assert len(aindex_syms) > 100 and "sh.000001" in aindex_syms

        sector_paths = provider.get_all_symbols("ashare.sector.qmt")
        assert len(sector_paths) > 100

        # 2. 个股 1d / 1m
        for table_id in (
            "ashare.kline.1d.raw.qmt",
            "ashare.kline.1m.raw.qmt",
        ):
            df = provider.fetch(table_id, "sh.600000", start_str, end_str)
            assert not df.is_empty(), f"{table_id} returned empty DataFrame"
            assert _KLINE_REQUIRED_COLS <= set(df.columns)
            assert (df["close"] > 0).all()

        # 3. 指数 1d / 1m
        for table_id in (
            "aindex.kline.1d.raw.qmt",
            "aindex.kline.1m.raw.qmt",
        ):
            df = provider.fetch(table_id, "sh.000001", start_str, end_str)
            assert not df.is_empty(), f"{table_id} returned empty DataFrame"
            assert _KLINE_REQUIRED_COLS <= set(df.columns)
            assert (df["close"] > 0).all()

        # 4. 个股与指数 1 天历史 tick（按自然日单日切片）
        df_stock_tick = provider.fetch("ashare.tick.raw.qmt", "sh.600000", end_str, end_str)
        assert not df_stock_tick.is_empty(), "ashare.tick.raw.qmt returned empty DataFrame"
        assert {"symbol", "datetime", "timestamp", "price", "volume", "bid1", "bid_vol1", "transaction_num", "stock_status"} <= set(df_stock_tick.columns)
        pos_tick = df_stock_tick.filter((df_stock_tick["volume"] > 0) & (df_stock_tick["amount"] > 0) & (df_stock_tick["price"] > 0)).tail(1)
        if not pos_tick.is_empty():
            avg_px = pos_tick["amount"][0] / pos_tick["volume"][0]
            assert pos_tick["price"][0] * 0.5 <= avg_px <= pos_tick["price"][0] * 2.0

        df_idx_tick = provider.fetch("aindex.tick.raw.qmt", "sh.000001", end_str, end_str)
        assert not df_idx_tick.is_empty(), "aindex.tick.raw.qmt returned empty DataFrame"
        assert "bid1" not in df_idx_tick.columns
        assert {"symbol", "datetime", "timestamp", "price", "volume", "transaction_num", "stock_status"} <= set(df_idx_tick.columns)

        # 5. 复权因子与除权明细表
        df_adj = provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2000-01-01", end_str)
        assert not df_adj.is_empty() and df_adj.columns == ["symbol", "datetime", "timestamp", "back_adj_factor"]
        assert float(df_adj["back_adj_factor"][-1]) > 5.0
        df_xdxr = provider.fetch("ashare.xdxr.qmt", "sh.600000", "2000-01-01", end_str)
        assert not df_xdxr.is_empty() and len(df_xdxr.columns) == 10

        # 6. 板块成分映射表（取首个非空公共板块验证）
        df_sector = provider.fetch("ashare.sector.qmt", sector_paths[0], end_str, end_str)
        assert list(df_sector.columns) == list(QMT_SECTOR_COLUMNS)
    finally:
        provider.close()


@pytest.mark.asyncio
async def test_qmt_live_async_client_and_living_providers() -> None:
    """验证异步 AsyncQmtRestClient 全量接口及 Living 个股/指数驱动的 REST 与 WS 双模式。"""
    url, token = _load_live_qmt_env()

    # 1. AsyncQmtRestClient 全量接口（health/status/full-tick/sectors/stocks/download/divid）
    async with AsyncQmtRestClient(url=url, token=token, timeout=15.0) as client:
        assert (await client.health()).get("status") == "ok"
        assert isinstance(await client.status(), dict)
        tick_resp = await client.get_full_tick(["sh.600000", "sh.000001"])
        assert isinstance(tick_resp.get("ticks"), dict)
        sectors = await client.get_sector_list()
        assert len(filter_public_sectors(sectors)) > 100
        stocks = await client.get_stock_list_in_sector("沪深京A股")
        assert len(stocks) > 4000
        today_compact = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
        dl_resp = await client.download_history_data("sh.600000", period="1d", start_time=today_compact, end_time=today_compact)
        assert dl_resp.get("done") is True
        divid = await client.get_divid_factors("sh.600000")
        assert isinstance(divid, dict) and len(divid) > 10

    # 2. Living REST 模式（个股 + 指数 + probe）
    p_ashare_rest = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url=url, token=token, mode="rest", timeout=10.0)
    )
    p_aindex_rest = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url=url, token=token, mode="rest", timeout=10.0)
    )
    async with p_ashare_rest, p_aindex_rest:
        res_s = await p_ashare_rest.probe()
        assert res_s.ok is True, f"QMT AShare REST probe failed: {res_s.error}"
        res_i = await p_aindex_rest.probe()
        assert res_i.ok is True, f"QMT AIndex REST probe failed: {res_i.error}"

    # 3. Living WS 共享长连接模式（个股 + 指数复用同一连接）
    p_ashare_ws = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url=url, token=token, mode="ws", timeout=10.0)
    )
    p_aindex_ws = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url=url, token=token, mode="ws", timeout=10.0)
    )
    async with p_ashare_ws, p_aindex_ws:
        probe_ws = await p_ashare_ws.probe()
        assert probe_ws.ok is True, f"QMT AShare WS probe failed: {probe_ws.error}"

        stock_frames = await p_ashare_ws.fetch_quotes(["sh.600000", "sz.000001"])
        assert len(stock_frames) == 2
        assert all(f.price > 0 and f.timestamp > 0 for f in stock_frames)
        for f in stock_frames:
            if f.volume > 0 and f.amount > 0:
                avg_px = f.amount / f.volume
                assert f.price * 0.5 <= avg_px <= f.price * 2.0, (
                    f"{f.symbol} volume 量纲异常（期望为股）: amount/volume={avg_px}, price={f.price}"
                )

        index_frames = await p_aindex_ws.fetch_quotes(["sh.000001"])
        assert len(index_frames) == 1
        assert index_frames[0].price > 0

        await asyncio.sleep(0.2)


@pytest.mark.asyncio
async def test_qmt_live_living_daily_kline_and_sector_fields() -> None:
    """验证 Living 盘后日线源 (QmtDailyKlineSource) 与板块维度表源 (QmtSectorFieldSource)。"""
    url, token = _load_live_qmt_env()
    with QmtRestClient(url=url, token=token, timeout=30.0) as sync_client:
        _, latest_trade_date, _ = _recent_trading_window(sync_client)

    # 1. QmtDailyKlineSource（按最近交易日校验，周末/节假日同样稳定）
    daily_src = QmtDailyKlineSource(
        config=SourceItemConfig(
            name="qmt",
            url=url,
            token=token,
            timeout=10.0,
            symbols=["sh.600000", "sz.000001"],
        )
    )
    daily_src.set_timezone("Asia/Shanghai")
    try:
        daily_res = await daily_src.fetch("ashare.kline.1d.raw.living", latest_trade_date)
        assert daily_res.source == "qmt"
        assert daily_res.columns == DAILY_KLINE_COLUMNS
    finally:
        await daily_src.close()

    # 2. QmtSectorFieldSource（代表性 5 个真实公共板块抽样，避免全量 2,700+ 板块拖慢实测）
    async with AsyncQmtRestClient(url=url, token=token, timeout=15.0) as client:
        real_get_sector_list = client.get_sector_list

        async def _sampled_sector_list(parent: str = "") -> dict[str, str]:
            all_sectors = await real_get_sector_list(parent=parent)
            sampled = dict(filter_public_sectors(all_sectors)[:5])
            assert len(sampled) == 5
            return sampled

        client.get_sector_list = _sampled_sector_list  # type: ignore[method-assign]
        sector_src = QmtSectorFieldSource(
            config=SourceItemConfig(name="qmt", url=url, token=token, timeout=15.0),
            rest_client=client,
        )
        try:
            sector_res = await sector_src.fetch("ashare.sector.qmt.living", latest_trade_date)
            assert sector_res.source == "qmt"
            assert sector_res.columns == list(QMT_SECTOR_COLUMNS)
            assert len(sector_res.rows) > 0
            assert len({r["sector_path"] for r in sector_res.rows}) <= 5
        finally:
            await sector_src.close()

    # 3. Living 独立事件源：QmtAdjFactorEventSource & QmtXdxrEventSource
    adj_src = QmtAdjFactorEventSource(
        config=SourceItemConfig(name="qmt", url=url, token=token, timeout=15.0, symbols=["sh.600000", "sz.000001"])
    )
    xdxr_src = QmtXdxrEventSource(
        config=SourceItemConfig(name="qmt", url=url, token=token, timeout=15.0, symbols=["sh.600000", "sz.000001"])
    )
    try:
        adj_res = await adj_src.fetch("ashare.adj_factor.qmt.living", latest_trade_date)
        assert adj_res.source == "qmt" and adj_res.overwrite is True
        assert adj_res.columns == list(QMT_ADJ_FACTOR_COLUMNS)
        assert len(adj_res.rows) > 20

        xdxr_res = await xdxr_src.fetch("ashare.xdxr.qmt.living", latest_trade_date)
        assert xdxr_res.source == "qmt" and xdxr_res.overwrite is True
        assert xdxr_res.columns == list(QMT_XDXR_COLUMNS)
        assert len(xdxr_res.rows) > 20
    finally:
        await adj_src.close()
        await xdxr_src.close()

    # 4. Living 标的池发现源：QmtAShareSymbolSource & QmtIndexSymbolSource
    async with QmtAShareSymbolSource(
        config=SourceItemConfig(name="qmt", url=url, token=token, timeout=10.0)
    ) as sym_ashare:
        ashare_map = await sym_ashare.fetch_symbols()
        assert len(ashare_map) > 5000
        assert "sh.600000" in ashare_map and "sz.000001" in ashare_map

    async with QmtIndexSymbolSource(
        config=SourceItemConfig(name="qmt", url=url, token=token, timeout=10.0)
    ) as sym_aindex:
        aindex_map = await sym_aindex.fetch_symbols()
        assert len(aindex_map) > 500
        assert {"sh.000001", "sh.000300", "bj.899050"}.issubset(aindex_map)


@pytest.mark.asyncio
async def test_qmt_live_error_and_edge_cases() -> None:
    """验证真实 qmt-gateway 下的错误响应与边界契约（错误 Token -> 401、未知标的返回空）。"""
    url, token = _load_live_qmt_env()

    # 1. 错误 Token 必须触发强类型 QmtAuthError (HTTP 401)
    with QmtRestClient(url=url, token="invalid-live-token", timeout=5.0) as bad_sync:
        with pytest.raises(QmtAuthError) as exc_info:
            bad_sync.status()
        assert exc_info.value.status_code == 401

    async with AsyncQmtRestClient(url=url, token="invalid-live-token", timeout=5.0) as bad_async:
        with pytest.raises(QmtAuthError) as exc_info:
            await bad_async.status()
        assert exc_info.value.status_code == 401

    # 2. 不存在的标的代码在 full-tick 中不伪造价格帧
    p_rest = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url=url, token=token, mode="rest", timeout=5.0)
    )
    async with p_rest:
        frames = await p_rest.fetch_quotes(["sh.999999"])
        assert all(f.price == 0.0 for f in frames) or frames == []
