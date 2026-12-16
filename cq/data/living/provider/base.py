"""
cq/data/living/provider/base.py

实时行情数据源驱动统一抽象契约 (Option A: 按 (source, table) 特化驱动)。
"""

from __future__ import annotations

import abc
import asyncio
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Generic, List, Literal, Optional, Self, Sequence, Tuple, TypeVar

from curl_cffi import CurlHttpVersion
from curl_cffi.requests import AsyncSession

from cq.data.config.models import ProxyConfig
from cq.data.living.config.models import ProviderConfig
from cq.data.living.provider._utils import normalize_symbol
from cq.data.provider.http_client import AsyncCurlClient

TFrame = TypeVar("TFrame")
DeliveryMode = Literal["poll", "push"]


@dataclass(slots=True, frozen=True)
class ProbeResult:
    """数据源健康探测结果，服务于断路器心跳与 CLI probe 诊断。"""

    ok: bool
    latency_ms: float
    provider: str
    table: str
    sample_count: int = 0
    error: Optional[str] = None


class BaseQuoteProvider(abc.ABC, Generic[TFrame]):
    """
    通用实时快照驱动抽象基类，支持 poll（定时轮询）与 push（事件推送）两种采集模式。

    设计约束:
    - 每个子类专注单一 (source_name, supported_table) 物理映射与单一 Frame 类型。
    - 调度优先级 (priority) 与断路器状态属于编排层职责，不污染驱动实例本身。
    - 并发分片与单包容量由驱动自身根据上游接口特性自包含管理。
    """

    source_name: str = ""
    supported_table: str = ""
    delivery_mode: DeliveryMode = "poll"
    requires_symbols: bool = True
    supports_full_market: bool = False
    default_batch_size: int = 800
    default_max_concurrency: int = 2
    default_timeout_seconds: float = 1.5

    def __init__(
        self,
        config: Optional[ProviderConfig] = None,
        *,
        timeout_seconds: Optional[float] = None,
        batch_size: Optional[int] = None,
        max_concurrency: Optional[int] = None,
        limiters: Optional[Any] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ):
        self.config = config
        self._limiters = limiters
        self._proxy_config = proxy_config
        self.name = config.name if config is not None else self.source_name

        if timeout_seconds is not None:
            self.timeout_seconds = float(timeout_seconds)
        elif config is not None and config.timeout is not None:
            self.timeout_seconds = config.timeout_seconds
        else:
            self.timeout_seconds = self.default_timeout_seconds

        if batch_size is not None:
            self.batch_size = int(batch_size)
        elif config is not None and config.batch_size is not None:
            self.batch_size = int(config.batch_size)
        else:
            self.batch_size = self.default_batch_size

        cfg_concurrency = config.get("concurrency") if config is not None else None
        if max_concurrency is not None:
            self.max_concurrency = max(1, int(max_concurrency))
        elif cfg_concurrency is not None:
            self.max_concurrency = max(1, int(cfg_concurrency))
        else:
            self.max_concurrency = self.default_max_concurrency

    async def open(self) -> None:
        """初始化异步网络连接池或会话资源。"""
        return None

    async def close(self) -> None:
        """释放底层网络连接池或客户端句柄。"""
        return None

    def cooldown_remaining(self) -> float:
        """返回整轮冷却剩余秒数；默认无冷却。"""
        return 0.0

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    @abc.abstractmethod
    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        """
        拉取最新实时快照（poll 模式用于周期拉取，push 模式用于冷启动基线读取）。

        Args:
            symbols: 标准化标的代码序列 (如 ['sh.600000', 'sz.000001'])。
                     当传入 None 时，仅 supports_full_market=True 的驱动可执行全市场拉取；
                     requires_symbols=True 的驱动遇到空标的必须显式抛出 ValueError。

        Returns:
            List[TFrame]: 强类型数据帧列表。
        """

    async def wait_push_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
        *,
        timeout: Optional[float] = None,
        coalesce_seconds: float = 0.05,
    ) -> List[TFrame]:
        """
        可选 push 驱动扩展契约：阻塞等待上游推送事件并返回本批增量更新帧；
        超时无新数据时返回空列表，非 push 驱动默认显式抛出 NotImplementedError。
        """
        raise NotImplementedError(
            f"Provider '{self.name}' ({self.supported_table}) does not support push delivery"
        )

    @abc.abstractmethod
    async def probe(self) -> ProbeResult:
        """
        轻量健康探测，返回连通性、往返延迟与样本校验结果。
        """

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__} "
            f"name={self.name} table={self.supported_table}>"
        )


class BaseAsyncHttpProvider(BaseQuoteProvider[TFrame]):
    """
    基于 AsyncCurlClient 组合的公共异步 HTTP 行情驱动基类。
    统一承接会话懒初始化/复用、代理直连隔离、并发信号量与标准 probe() 耗时统计，消除各源重复代码。
    """

    probe_symbols: Tuple[str, ...] = ("sh.600000",)
    impersonate: Optional[str] = "chrome"
    http_version: Optional[CurlHttpVersion] = None

    def __init__(
        self,
        config: Optional[ProviderConfig] = None,
        *,
        session: Optional[AsyncSession] = None,
        **kwargs,
    ):
        super().__init__(config=config, **kwargs)
        http_kwargs: Dict[str, Any] = {
            "proxy": config.get("proxy", False) if config is not None else False,
            "timeout": self.timeout_seconds,
            "impersonate": self.impersonate,
            "http_version": self.http_version,
            "session": session,
        }
        if self._proxy_config is not None:
            http_kwargs["global_proxy"] = self._proxy_config
        self._http = AsyncCurlClient(**http_kwargs)

    @property
    def _session(self) -> Optional[AsyncSession]:
        return self._http.session

    async def open(self) -> None:
        await self._http.open()

    async def close(self) -> None:
        await self._http.close()

    async def _ensure_session(self) -> AsyncSession:
        return await self._http.ensure_session()

    async def _gather_batches(
        self,
        batches: Sequence[Sequence[str]],
        worker: Callable[[Sequence[str]], Any],
    ) -> List[TFrame]:
        """按 max_concurrency 并发信号量批量执行分片抓取并扁平化结果。"""
        if not batches:
            return []
        sem = asyncio.Semaphore(self.max_concurrency)

        async def _run_one(batch: Sequence[str]) -> List[TFrame]:
            async with sem:
                return await worker(batch)

        results = await asyncio.gather(*(_run_one(b) for b in batches))
        merged: List[TFrame] = []
        for chunk in results:
            merged.extend(chunk)
        return merged

    def _validate_symbols(self, symbols: Optional[Sequence[str]]) -> List[str]:
        """校验并归一化标的列表。"""
        if not symbols:
            if self.requires_symbols:
                raise ValueError(
                    f"Provider '{self.name}' ({self.supported_table}) requires non-empty symbols"
                )
            return []
        return [normalize_symbol(s) for s in symbols]

    async def probe(self) -> ProbeResult:
        """默认探针：使用 probe_symbols 拉取最小样本，统计耗时并校验返回帧。"""
        t0 = time.perf_counter()
        try:
            frames = await self.fetch_quotes(list(self.probe_symbols))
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
