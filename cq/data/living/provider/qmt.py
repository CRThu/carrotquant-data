"""
cq/data/living/provider/qmt.py

国金大 QMT (qmt-gateway) Living 实时行情驱动。
- 默认 mode="ws"：复用共享 QmtWsTickCache 订阅 WS /v1/ws (quote.tick + gateway.state)，
  ashare.snapshot.living 与 aindex.snapshot.living 共享单条长连接，fetch_quotes() 零网络阻塞直接读取内存最新截面；
- 可选 mode="rest"：通过 AsyncQmtRestClient 轮询 POST /v1/quote/full-tick。
- 100% 复用既有 AShareSnapshotFrame（含五档盘口，成交量与盘口量均由手换算为股、成交额为元）与 AIndexSnapshotFrame。
"""

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from cq.data.config.living import ProviderConfig, SourceItemConfig, parse_duration
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider._utils import (
    SH_TZ,
    build_time_fields_from_ms,
    chunk_sequence,
    normalize_symbol,
    safe_float,
)
from cq.data.living.provider.base import BaseQuoteProvider, DeliveryMode, ProbeResult, TFrame
from cq.data.living.provider.registry import register_living_provider
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_GATEWAY_URL,
    DEFAULT_QMT_TICK_BATCH_SIZE,
    DEFAULT_QMT_TIMEOUT_SECONDS,
    AsyncQmtRestClient,
    QmtChannelUnavailableError,
    QmtWsTickCache,
    QmtWsTickCacheHub,
    QmtWsTickSubscription,
    _parse_full_tick_payload,
    extract_tick_time_ms,
)

_VALID_MODES = frozenset({"ws", "rest"})


def build_qmt_rest_client(
    config: Optional[SourceItemConfig | ProviderConfig],
    *,
    rest_client: Optional[AsyncQmtRestClient] = None,
    timeout: Optional[float] = None,
    max_retries: int = 1,
) -> Tuple[AsyncQmtRestClient, bool, str, str, float]:
    """统一解析 Living QMT 配置并装配异步 REST 客户端（供定时表源与标的源复用，消除重复解析）。"""
    url = str((config.get("url") if config is not None else None) or DEFAULT_QMT_GATEWAY_URL).strip()
    token = str((config.get("token") if config is not None else None) or "").strip()
    if timeout is not None:
        resolved_timeout = float(timeout)
    else:
        raw_timeout = config.get("timeout") if config is not None else None
        resolved_timeout = (
            parse_duration(raw_timeout) if raw_timeout is not None else DEFAULT_QMT_TIMEOUT_SECONDS
        )
    owns_client = rest_client is None
    client = rest_client or AsyncQmtRestClient(
        url=url,
        token=token,
        timeout=resolved_timeout,
        max_retries=max_retries,
    )
    return client, owns_client, url, token, resolved_timeout


def _parse_qmt_depth(prices: Any, vols: Any) -> List[Tuple[float, float]]:
    """原样提取 QMT 盘口深度 [(price, volume_shares), ...]，手 -> 股换算，不做硬编码档位截断。"""
    if not isinstance(prices, (list, tuple)) or not isinstance(vols, (list, tuple)):
        return []
    depth: List[Tuple[float, float]] = []
    for raw_px, raw_vol in zip(prices, vols):
        px = safe_float(raw_px)
        # QMT 盘口 bidVol/askVol 原生单位为手，统一换算为股
        vol = safe_float(raw_vol) * 100.0
        if px > 0 or vol > 0:
            depth.append((px, vol))
    return depth


def tick_to_ashare_frame(symbol: str, tick: Dict[str, Any]) -> AShareSnapshotFrame:
    """将 QMT 单标的全推 Tick 字典转换为标准 AShareSnapshotFrame（成交量与盘口量由手换算为股）。"""
    norm_sym = normalize_symbol(symbol)
    ts_ms, dt_str = build_time_fields_from_ms(extract_tick_time_ms(tick), tz=SH_TZ)
    price = safe_float(tick.get("lastPrice"))
    return AShareSnapshotFrame(
        symbol=norm_sym,
        timestamp=ts_ms,
        datetime=dt_str,
        price=price,
        open=safe_float(tick.get("open")),
        high=safe_float(tick.get("high")),
        low=safe_float(tick.get("low")),
        close=price,
        preclose=safe_float(tick.get("lastClose")),
        # QMT full-tick volume 原生单位为手，统一换算为股
        volume=safe_float(tick.get("volume")) * 100.0,
        amount=safe_float(tick.get("amount")),
        bids=_parse_qmt_depth(tick.get("bidPrice"), tick.get("bidVol")),
        asks=_parse_qmt_depth(tick.get("askPrice"), tick.get("askVol")),
    )


def tick_to_aindex_frame(symbol: str, tick: Dict[str, Any]) -> AIndexSnapshotFrame:
    """将 QMT 单指数全推 Tick 字典转换为标准 AIndexSnapshotFrame（成交量由手换算为股）。"""
    norm_sym = normalize_symbol(symbol)
    ts_ms, dt_str = build_time_fields_from_ms(extract_tick_time_ms(tick), tz=SH_TZ)
    price = safe_float(tick.get("lastPrice"))
    return AIndexSnapshotFrame(
        symbol=norm_sym,
        timestamp=ts_ms,
        datetime=dt_str,
        price=price,
        open=safe_float(tick.get("open")),
        high=safe_float(tick.get("high")),
        low=safe_float(tick.get("low")),
        close=price,
        preclose=safe_float(tick.get("lastClose")),
        # QMT 指数 full-tick volume 原生单位为手，统一换算为股
        volume=safe_float(tick.get("volume")) * 100.0,
        amount=safe_float(tick.get("amount")),
    )


class _QmtBaseLivingProvider(BaseQuoteProvider[TFrame]):
    """QMT Living 快照驱动公共内核，支持 WS 共享缓存 (默认) 与 REST 轮询双模式。"""

    source_name = "qmt"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = DEFAULT_QMT_TICK_BATCH_SIZE
    default_max_concurrency = 1
    default_timeout_seconds = DEFAULT_QMT_TIMEOUT_SECONDS
    probe_symbols: Tuple[str, ...] = ()

    def __init__(
        self,
        config: Optional[ProviderConfig] = None,
        *,
        rest_client: Optional[AsyncQmtRestClient] = None,
        ws_cache: Optional[QmtWsTickCache] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(config=config, **kwargs)
        raw_url = config.get("url") if config is not None else None
        raw_token = config.get("token") if config is not None else None
        raw_mode = config.get("mode") if config is not None else None

        self._url = str(raw_url or DEFAULT_QMT_GATEWAY_URL).strip().rstrip("/")
        self._token = str(raw_token or "").strip()
        self.mode = str(raw_mode or "ws").strip().lower()
        if self.mode not in _VALID_MODES:
            raise ValueError(
                f"Unsupported QMT living mode: {self.mode!r} (expected one of {sorted(_VALID_MODES)})"
            )

        self._injected_rest = rest_client
        self._injected_ws_cache = ws_cache
        self._rest_client: Optional[AsyncQmtRestClient] = rest_client
        self._ws_cache: Optional[QmtWsTickCache] = ws_cache
        self._ws_sub: Optional[QmtWsTickSubscription] = None
        self._ws_sub_symbols_key: Optional[Tuple[str, ...]] = None
        self._ws_baseline_ready: bool = False
        self._owns_hub_lease: bool = False
        self._opened: bool = False

    @property
    def delivery_mode(self) -> DeliveryMode:
        """mode='ws' 走事件驱动 push，mode='rest' 走定时 poll。"""
        return "push" if self.mode == "ws" else "poll"

    def _convert_tick(self, symbol: str, tick: Dict[str, Any]) -> TFrame:
        raise NotImplementedError

    def _validate_symbols(self, symbols: Optional[Sequence[str]]) -> List[str]:
        if not symbols:
            raise ValueError(
                f"Provider '{self.name}' ({self.supported_table}) requires non-empty symbols"
            )
        return [normalize_symbol(s) for s in symbols]

    async def open(self) -> None:
        if self._opened:
            return
        try:
            if self.mode == "ws":
                if self._ws_cache is None:
                    self._ws_cache = await QmtWsTickCacheHub.acquire(
                        self._url,
                        self._token,
                        timeout=self.timeout_seconds,
                    )
                    self._owns_hub_lease = True
                else:
                    await self._ws_cache.start()
                await self._ws_cache.wait_ready(timeout=min(self.timeout_seconds, 5.0))
            else:
                if self._rest_client is None:
                    self._rest_client = AsyncQmtRestClient(
                        url=self._url,
                        token=self._token,
                        timeout=self.timeout_seconds,
                    )
                await self._rest_client.open()
            self._opened = True
        except BaseException:
            # 建连或 wait_ready 被取消/抛错时必须立即归还 Hub 引用或关闭自建 REST 客户端，严禁泄露
            await self.close()
            raise

    async def close(self) -> None:
        self._opened = False
        if self.mode == "ws":
            if self._ws_cache is not None and self._ws_sub is not None:
                self._ws_cache.unsubscribe_updates(self._ws_sub)
            self._ws_sub = None
            self._ws_sub_symbols_key = None
            self._ws_baseline_ready = False
            if self._owns_hub_lease:
                self._owns_hub_lease = False
                self._ws_cache = None
                await QmtWsTickCacheHub.release(self._url, self._token)
        else:
            if self._rest_client is not None and self._injected_rest is None:
                client = self._rest_client
                self._rest_client = None
                await client.close()

    def _ensure_ws_subscription(self, normalized: List[str]) -> bool:
        """
        确保 WS 订阅句柄已按目标标的注册/同步，并在预热前完成注册以消除冷启动丢包窗口。
        返回 True 表示本次为新订阅或标的集合发生变更，需要产出一次全量基线。
        """
        assert self._ws_cache is not None
        sym_key = tuple(normalized)
        if self._ws_sub is None:
            self._ws_sub = self._ws_cache.subscribe_updates(normalized)
            self._ws_sub_symbols_key = sym_key
            self._ws_baseline_ready = False
            return True
        if self._ws_sub_symbols_key != sym_key:
            self._ws_cache.update_subscription_symbols(self._ws_sub, normalized)
            self._ws_sub_symbols_key = sym_key
            self._ws_baseline_ready = False
            return True
        return False

    async def _warm_and_read_ws_baseline(self, normalized: List[str]) -> List[TFrame]:
        """预热目标标的并在无 await 临界区内清空已覆盖的待推送集合，原子返回全量基线。"""
        assert self._ws_cache is not None
        await self._ws_cache.warm_symbols(normalized, batch_size=self.batch_size)
        if self._ws_sub is not None:
            self._ws_sub.pending_symbols.clear()
            self._ws_sub.state_changed = False
            self._ws_sub.event.clear()
        self._ws_baseline_ready = True
        ticks = self._ws_cache.get_ticks(normalized)
        return [self._convert_tick(sym, ticks[sym]) for sym in normalized if sym in ticks]

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        normalized = self._validate_symbols(symbols)
        if not self._opened:
            await self.open()

        if self.mode == "ws":
            assert self._ws_cache is not None
            if not self._ws_cache.is_healthy():
                raise QmtChannelUnavailableError(
                    self._ws_cache.last_error or "QMT WS tick cache is disconnected or unhealthy"
                )
            self._ensure_ws_subscription(normalized)
            return await self._warm_and_read_ws_baseline(normalized)

        assert self._rest_client is not None
        frames: List[TFrame] = []
        for batch in chunk_sequence(normalized, self.batch_size):
            resp = await self._rest_client.get_full_tick(batch)
            ticks = _parse_full_tick_payload(resp)
            for sym in batch:
                tick = ticks.get(sym)
                if tick is not None:
                    frames.append(self._convert_tick(sym, tick))
        return frames

    async def wait_push_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
        *,
        timeout: Optional[float] = None,
        coalesce_seconds: float = 0.05,
    ) -> List[TFrame]:
        """仅在 mode='ws' 下阻塞等待 WS 增量推送，并仅转换本批发生更新的标的。"""
        if self.mode != "ws":
            return await super().wait_push_quotes(
                symbols, timeout=timeout, coalesce_seconds=coalesce_seconds
            )
        normalized = self._validate_symbols(symbols)
        if not self._opened:
            await self.open()
        assert self._ws_cache is not None
        if not self._ws_cache.is_healthy():
            raise QmtChannelUnavailableError(
                self._ws_cache.last_error or "QMT WS tick cache is disconnected or unhealthy"
            )
        if self._ensure_ws_subscription(normalized) or not self._ws_baseline_ready:
            return await self._warm_and_read_ws_baseline(normalized)

        assert self._ws_sub is not None
        changed = await self._ws_cache.wait_updates(
            self._ws_sub,
            timeout=timeout,
            coalesce_seconds=coalesce_seconds,
        )
        if not changed:
            return []
        ticks = self._ws_cache.get_ticks(changed)
        return [self._convert_tick(sym, ticks[sym]) for sym in changed if sym in ticks]

    async def probe(self) -> ProbeResult:
        t0 = time.perf_counter()
        try:
            probe_syms = list(self.probe_symbols)
            if self.mode == "ws":
                normalized = self._validate_symbols(probe_syms)
                if not self._opened:
                    await self.open()
                assert self._ws_cache is not None
                if not self._ws_cache.is_healthy():
                    raise QmtChannelUnavailableError(
                        self._ws_cache.last_error or "QMT WS tick cache is disconnected or unhealthy"
                    )
                # 探活必须强制绕过内存旧缓存实测网关最新快照，避免运行期熔断恢复产生假阳性与虚假低延迟
                await self._ws_cache.warm_symbols(normalized, force=True, batch_size=self.batch_size)
                ticks = self._ws_cache.get_ticks(normalized)
                frames = [self._convert_tick(sym, ticks[sym]) for sym in normalized if sym in ticks]
            else:
                frames = await self.fetch_quotes(probe_syms)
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


@register_living_provider("qmt", "ashare.snapshot.living", market="ashare", domain="snapshot")
class QmtAShareProvider(_QmtBaseLivingProvider[AShareSnapshotFrame]):
    """QMT A 股个股实时快照驱动（含五档盘口，默认 WS 共享缓存模式）。"""

    supported_table = "ashare.snapshot.living"
    probe_symbols = ("sh.600000",)

    def _convert_tick(self, symbol: str, tick: Dict[str, Any]) -> AShareSnapshotFrame:
        return tick_to_ashare_frame(symbol, tick)


@register_living_provider("qmt", "aindex.snapshot.living", market="aindex", domain="snapshot")
class QmtAIndexProvider(_QmtBaseLivingProvider[AIndexSnapshotFrame]):
    """QMT A 股指数实时快照驱动（与 QmtAShareProvider 共享同一 WS 长连接）。"""

    supported_table = "aindex.snapshot.living"
    probe_symbols = ("sh.000001",)

    def _convert_tick(self, symbol: str, tick: Dict[str, Any]) -> AIndexSnapshotFrame:
        return tick_to_aindex_frame(symbol, tick)
