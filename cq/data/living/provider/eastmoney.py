"""
cq/data/living/provider/eastmoney.py

东方财富实时行情驱动 (push2 ulist.np / clist)。
严格遵循 cq/data/provider/em_utils.py 与可行性报告的防封风控铁律:
- 单连接串行限流 (concurrency = 1)，禁止并发突刺；
- 单次 HTTP 请求最小间隔 >= EM_MIN_INTERVAL (默认 1.0s) + 随机抖动 (0.1~0.5s)；
- 滑动窗口每分钟请求上限控制 (默认 45 次/分，远低于 200 次/分 WAF 阈值)；
- 整轮拉取冷却间隔 (min_poll_interval 默认 60.0s)，防止 3s 高频轮询触发封禁；
- 多 push2 URL 自动回退 (webguest -> weblogin -> api)。
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from cq.data.living.config.models import ProviderConfig
from cq.data.living.limiter import AsyncRateLimiter, RateLimiterRegistry
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider._utils import (
    build_time_fields_from_ms,
    chunk_sequence,
    safe_float,
    split_symbol,
)
from cq.data.living.provider.base import BaseAsyncHttpProvider, ProbeResult, TFrame
from cq.data.living.provider.registry import register_living_provider
from cq.data.provider.em_utils import (
    EM_MIN_INTERVAL,
    EM_PROXY,
    EM_REFERER,
    EM_UT,
    PUSH2_ULIST_URLS,
    PUSH2_URLS,
)

ULIST_URLS: Tuple[str, ...] = tuple(PUSH2_ULIST_URLS)
CLIST_URLS: Tuple[str, ...] = tuple(PUSH2_URLS)

_EM_REFERER = EM_REFERER
_EM_UT = EM_UT

# A 股沪深京全部股票 market filter
_ASHARE_CLIST_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048"
# A 股核心沪深指数 market filter
_AINDEX_CLIST_FS = "m:1+s:2,m:0+t:5"

_EM_FIELDS = "f2,f5,f6,f12,f13,f14,f15,f16,f17,f18,f31,f32,f124"


def to_em_secid(symbol: str) -> str:
    """转换为东财 push2 secid (上证 1.xxxxxx，深证/北证 0.xxxxxx)。"""
    market, code = split_symbol(symbol)
    em_market = "1" if market == "sh" else "0"
    return f"{em_market}.{code}"


def from_em_market_code(market_id: Any, code: str) -> str:
    """将东财 (f13 市场号, f12 代码) 还原为标准代码，区分深市与北交所。"""
    clean_code = str(code).strip()
    if str(market_id) == "1":
        return f"sh.{clean_code}"
    if clean_code.startswith(("4", "8", "92")):
        return f"bj.{clean_code}"
    return f"sz.{clean_code}"


class _EastMoneyBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """东方财富实时快照驱动公共内核。"""

    source_name = "eastmoney"
    requires_symbols = False
    supports_full_market = True
    # 实测 push2 ulist.np 在 secids>=800 时返回 502 Bad Gateway，700 可用，取 500 留足安全余量
    default_batch_size = 500
    default_max_concurrency = 1
    default_timeout_seconds = 10.0
    default_min_interval = 1.0
    default_min_poll_interval = 60.0
    clist_fs: str = ""
    clist_page_size: int = 100

    def __init__(
        self,
        config: Optional[ProviderConfig] = None,
        *,
        rate_limiter: Optional[AsyncRateLimiter] = None,
        min_interval: Optional[float] = None,
        min_poll_interval: Optional[float] = None,
        **kwargs,
    ):
        # 东财严禁高并发，强制压制并发数上限为 1
        kwargs.setdefault("max_concurrency", 1)
        super().__init__(config=config, **kwargs)
        self.max_concurrency = 1
        limiter_key = (config.get("limiter") if config is not None else None) or self.source_name
        env_interval = max(1.0, float(os.environ.get("EM_MIN_INTERVAL", str(EM_MIN_INTERVAL))))
        self._rate_limiter = rate_limiter or RateLimiterRegistry.get(
            limiter_key,
            default_concurrency=1,
            default_min_interval=env_interval,
            default_jitter_range=(0.1, 0.5),
            default_rpm=45,
        )

        cfg_min_interval = config.get("min_interval") if config is not None else None
        if min_interval is not None:
            self.min_interval = float(min_interval)
        elif cfg_min_interval is not None:
            self.min_interval = float(cfg_min_interval)
        else:
            self.min_interval = self.default_min_interval

        cfg_poll = config.get("min_poll_interval") if config is not None else None
        if min_poll_interval is not None:
            self.min_poll_interval = float(min_poll_interval)
        elif cfg_poll is not None:
            self.min_poll_interval = float(cfg_poll)
        else:
            self.min_poll_interval = self.default_min_poll_interval

        self._last_poll_completed_at: float = 0.0

    async def open(self) -> None:
        await super().open()
        if self._session is not None and not self._external_session and EM_PROXY:
            self._session.proxies = {"http": EM_PROXY, "https": EM_PROXY}

    async def _push2_get(
        self,
        urls: Sequence[str],
        params: Dict[str, Any],
    ) -> Dict[str, Any]:
        """受限流保护的 push2 多 URL 回退请求。"""
        session = await self._ensure_session()
        headers = {"Referer": _EM_REFERER}
        last_exc: Optional[Exception] = None

        for url in urls:
            try:
                async with self._rate_limiter.slot(min_interval_override=self.min_interval):
                    resp = await session.get(
                        url,
                        params=params,
                        headers=headers,
                        timeout=self.timeout_seconds,
                    )
                if resp.status_code != 200:
                    raise RuntimeError(f"HTTP {resp.status_code} from {url}")
                payload = resp.json()
                if not isinstance(payload, dict):
                    raise RuntimeError(f"Invalid JSON payload from {url}")
                return payload
            except Exception as exc:
                last_exc = exc
                continue

        raise RuntimeError(
            f"All EastMoney push2 endpoints failed: {last_exc}"
        ) from last_exc

    async def _fetch_ulist_batch(self, batch_symbols: Sequence[str]) -> List[TFrame]:
        secids = ",".join(to_em_secid(sym) for sym in batch_symbols)
        params = {
            "fltt": "2",
            "invt": "2",
            "ut": _EM_UT,
            "fields": _EM_FIELDS,
            "secids": secids,
        }
        payload = await self._push2_get(ULIST_URLS, params)
        diff = (payload.get("data") or {}).get("diff") or []
        return self._parse_items(diff)

    async def _fetch_clist_full_market(self) -> List[TFrame]:
        """当未传入 symbols 时，按 100/页串行受控翻页拉取全市场。"""
        all_frames: List[TFrame] = []
        page = 1
        while True:
            params = {
                "pn": str(page),
                "pz": str(self.clist_page_size),
                "po": "1",
                "np": "1",
                "ut": _EM_UT,
                "fltt": "2",
                "invt": "2",
                "fid": "f12",
                "fs": self.clist_fs,
                "fields": _EM_FIELDS,
            }
            payload = await self._push2_get(CLIST_URLS, params)
            data = payload.get("data") or {}
            diff = data.get("diff") or []
            if not diff:
                break
            all_frames.extend(self._parse_items(diff))
            total = int(data.get("total") or 0)
            if page * self.clist_page_size >= total or len(diff) < self.clist_page_size:
                break
            page += 1
        return all_frames

    def _parse_items(self, items: Any) -> List[TFrame]:
        if isinstance(items, dict):
            iterable = items.values()
        elif isinstance(items, list):
            iterable = items
        else:
            return []

        frames: List[TFrame] = []
        for item in iterable:
            if not isinstance(item, dict):
                continue
            frame = self._parse_row(item)
            if frame is not None:
                frames.append(frame)
        return frames

    def _parse_row(self, item: Dict[str, Any]) -> Optional[TFrame]:
        raise NotImplementedError

    async def _respect_poll_cooldown(self) -> None:
        """强制整轮轮询冷却，防止上层误配 3s 高频循环击穿东财风控。"""
        if self.min_poll_interval <= 0 or self._last_poll_completed_at <= 0:
            return
        elapsed = time.monotonic() - self._last_poll_completed_at
        if elapsed < self.min_poll_interval:
            await asyncio.sleep(self.min_poll_interval - elapsed)

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        await self._respect_poll_cooldown()
        try:
            normalized = self._validate_symbols(symbols)
            if not normalized:
                return await self._fetch_clist_full_market()
            batches = chunk_sequence(normalized, self.batch_size)
            return await self._gather_batches(batches, self._fetch_ulist_batch)
        finally:
            self._last_poll_completed_at = time.monotonic()

    async def probe(self) -> ProbeResult:
        """探针仅用单只标的执行 1 次受限流保护的 ulist 请求，不触发整轮冷却。"""
        t0 = time.perf_counter()
        try:
            frames = await self._fetch_ulist_batch(self.probe_symbols)
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            ok = len(frames) > 0
            return ProbeResult(
                ok=ok,
                latency_ms=latency_ms,
                provider=self.name,
                table=self.supported_table,
                sample_count=len(frames),
                error=None if ok else "Empty probe response",
            )
        except Exception as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            return ProbeResult(
                ok=False,
                latency_ms=latency_ms,
                provider=self.name,
                table=self.supported_table,
                sample_count=0,
                error=str(exc),
            )


@register_living_provider("eastmoney", "ashare.snapshot")
class EastMoneyAShareProvider(_EastMoneyBaseProvider[AShareSnapshotFrame]):
    """东方财富 A 股个股实时快照驱动。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)
    clist_fs = _ASHARE_CLIST_FS

    def _parse_row(self, item: Dict[str, Any]) -> Optional[AShareSnapshotFrame]:
        code = str(item.get("f12") or "").strip()
        if not code:
            return None
        symbol = from_em_market_code(item.get("f13", 0), code)
        raw_ts = item.get("f124")
        ts_ms = int(raw_ts) * 1000 if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)

        price = safe_float(item.get("f2"))
        bid1 = safe_float(item.get("f31"))
        ask1 = safe_float(item.get("f32"))
        bids = [(bid1, 0.0)] if bid1 > 0 else []
        asks = [(ask1, 0.0)] if ask1 > 0 else []

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(item.get("f17")),
            high=safe_float(item.get("f15")),
            low=safe_float(item.get("f16")),
            close=price,
            pre_close=safe_float(item.get("f18")),
            volume=safe_float(item.get("f5")),
            amount=safe_float(item.get("f6")),
            bids=bids,
            asks=asks,
        )


@register_living_provider("eastmoney", "aindex.snapshot")
class EastMoneyIndexProvider(_EastMoneyBaseProvider[AIndexSnapshotFrame]):
    """东方财富 A 股指数实时快照驱动。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)
    clist_fs = _AINDEX_CLIST_FS

    def _parse_row(self, item: Dict[str, Any]) -> Optional[AIndexSnapshotFrame]:
        code = str(item.get("f12") or "").strip()
        if not code:
            return None
        symbol = from_em_market_code(item.get("f13", 1), code)
        raw_ts = item.get("f124")
        ts_ms = int(raw_ts) * 1000 if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(item.get("f2"))

        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(item.get("f17")),
            high=safe_float(item.get("f15")),
            low=safe_float(item.get("f16")),
            close=price,
            pre_close=safe_float(item.get("f18")),
            volume=safe_float(item.get("f5")),
            amount=safe_float(item.get("f6")),
        )
