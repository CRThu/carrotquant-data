"""离线与实时数据源共享 curl_cffi HTTP 传输底座 (SSOT)。

统一收敛 `build_curl_session_kwargs()` 三态代理与 `CurlOpt.NOPROXY="*"` 强制直连内核，
对外提供两个薄执行外壳：
- `CurlHttpClient`：同步会话复用 + `SyncRateLimiter` + `tenacity` 瞬时重试（供 offline 驱动使用）；
- `AsyncCurlClient`：异步 `AsyncSession` 懒初始化/复用/关闭，零底层重试（供 living 驱动组合使用）。
"""

from __future__ import annotations

import random
import threading
import time
from datetime import date
from typing import Any, Dict, FrozenSet, Optional, Tuple

from curl_cffi import CurlOpt, requests as curl_requests
from curl_cffi.requests import AsyncSession
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential

from cq.data.config import settings
from cq.data.config.models import ProxyConfig, resolve_proxy_setting

DEFAULT_HTTP_IMPERSONATE = "chrome124"
DEFAULT_HTTP_TIMEOUT_SECONDS = 15.0
DEFAULT_HTTP_MAX_RETRIES = 3
DEFAULT_RETRYABLE_STATUS_CODES: FrozenSet[int] = frozenset({429, 500, 502, 503, 504})
_UNSET: Any = object()


class HttpClientError(RuntimeError):
    """HTTP 客户端不可重试的协议或业务异常。"""


class HttpTransientError(HttpClientError):
    """HTTP 客户端可重试的瞬时网络/限流异常。"""


def normalize_ymd(raw_date: str) -> str:
    """将日期或 ISO8601 字符串严格规范为 YYYY-MM-DD（非法日期立即抛 ValueError）。"""
    return date.fromisoformat(str(raw_date).strip()[:10]).isoformat()


def build_curl_session_kwargs(
    *,
    proxy: bool = False,
    global_proxy: Optional[ProxyConfig] = None,
    impersonate: Optional[str] = DEFAULT_HTTP_IMPERSONATE,
    http_version: Optional[Any] = None,
    timeout: Optional[float] = None,
) -> Tuple[Optional[str], Dict[str, Any]]:
    """统一构建 curl_cffi Session / AsyncSession 构造参数 (SSOT)。

    返回 ``(resolved_proxy_url, session_kwargs)``：
    - ``proxy=False`` -> ``resolved_proxy_url == ""``，注入 ``curl_options={CurlOpt.NOPROXY: "*"}`` 强制直连；
    - ``proxy=True`` + 显式地址 -> 注入 ``proxies={"http": url, "https": url}``；
    - ``proxy=True`` + ``env=True`` -> 仅在显式允许时继承进程环境变量代理。
    """
    resolved_proxy = resolve_proxy_setting(proxy, global_proxy)
    kwargs: Dict[str, Any] = {}
    if timeout is not None:
        kwargs["timeout"] = float(timeout)
    if impersonate:
        kwargs["impersonate"] = impersonate
    if http_version is not None:
        kwargs["http_version"] = http_version
    if resolved_proxy is not None:
        if resolved_proxy:
            kwargs["proxies"] = {"http": resolved_proxy, "https": resolved_proxy}
        else:
            # 默认 proxy=False 强制直连：libcurl 需显式设 NOPROXY="*" 才能阻断环境 HTTP_PROXY/HTTPS_PROXY/ALL_PROXY
            kwargs["curl_options"] = {CurlOpt.NOPROXY: "*"}
    return resolved_proxy, kwargs


class SyncRateLimiter:
    """线程安全同步限流器（与 living.limiter.AsyncRateLimiter 语义对称）。"""

    def __init__(
        self,
        *,
        min_interval: float = 0.0,
        jitter_range: Tuple[float, float] = (0.0, 0.0),
    ) -> None:
        if min_interval < 0:
            raise ValueError(f"min_interval must be >= 0, got {min_interval}")
        if jitter_range[0] < 0 or jitter_range[1] < jitter_range[0]:
            raise ValueError(f"Invalid jitter_range: {jitter_range}")
        self._min_interval = float(min_interval)
        self._jitter_range = (float(jitter_range[0]), float(jitter_range[1]))
        self._lock = threading.Lock()
        self._last_ts: Optional[float] = None

    def acquire(self, min_interval_override: Optional[float] = None) -> None:
        """获取单次请求时间窗口许可，必要时同步等待至满足最小间距 + 随机抖动。"""
        target = (
            float(min_interval_override)
            if min_interval_override is not None
            else self._min_interval
        )
        if target <= 0:
            return
        with self._lock:
            now = time.monotonic()
            if self._last_ts is not None:
                wait = target - (now - self._last_ts)
                if wait > 0:
                    jitter = (
                        random.uniform(*self._jitter_range)
                        if self._jitter_range[1] > 0
                        else 0.0
                    )
                    time.sleep(wait + jitter)
            self._last_ts = time.monotonic()


class CurlHttpClient:
    """离线数据源共享同步 curl_cffi HTTP 客户端（会话复用 + 代理隔离 + 限流 + 瞬时重试）。"""

    def __init__(
        self,
        *,
        proxy: bool = False,
        global_proxy: Any = _UNSET,
        timeout: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_HTTP_MAX_RETRIES,
        min_interval: float = 0.0,
        jitter_range: Tuple[float, float] = (0.0, 0.0),
        impersonate: str = DEFAULT_HTTP_IMPERSONATE,
        default_headers: Optional[Dict[str, str]] = None,
        retry_statuses: FrozenSet[int] = DEFAULT_RETRYABLE_STATUS_CODES,
    ) -> None:
        if timeout <= 0:
            raise ValueError(f"timeout must be > 0, got {timeout}")
        if max_retries < 1:
            raise ValueError(f"max_retries must be >= 1, got {max_retries}")

        effective_global_proxy: Optional[ProxyConfig] = (
            settings.proxy if global_proxy is _UNSET else global_proxy
        )
        self._proxy_url, self._session_kwargs = build_curl_session_kwargs(
            proxy=proxy,
            global_proxy=effective_global_proxy,
            impersonate=impersonate,
        )
        self._timeout = float(timeout)
        self._max_retries = int(max_retries)
        self._impersonate = impersonate
        self._default_headers = dict(default_headers) if default_headers else None
        self._retry_statuses = retry_statuses
        self._limiter = SyncRateLimiter(min_interval=min_interval, jitter_range=jitter_range)

        self._session_lock = threading.Lock()
        self._session: Optional[curl_requests.Session] = None

    @property
    def proxy_url(self) -> Optional[str]:
        """解析后的代理配置（'' 表示强制直连，None 表示继承系统环境代理，非空为具体 URL）。"""
        return self._proxy_url

    def _get_session(self) -> curl_requests.Session:
        """延迟初始化并复用 curl_cffi 会话。"""
        with self._session_lock:
            if self._session is None:
                sess = curl_requests.Session(**self._session_kwargs)
                if self._default_headers:
                    sess.headers.update(self._default_headers)
                self._session = sess
            return self._session

    def close(self) -> None:
        """关闭底层 curl_cffi 会话并释放句柄（幂等）。"""
        with self._session_lock:
            sess = self._session
            self._session = None
        if sess is not None:
            try:
                sess.close()
            except Exception:
                pass

    def __enter__(self) -> "CurlHttpClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def get(
        self,
        url: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        min_interval: Optional[float] = None,
        max_retries: Optional[int] = None,
        **kwargs: Any,
    ) -> Any:
        """执行限流 GET 请求，仅对传输异常与可重试状态码 (429/5xx) 进行指数退避重试。"""
        if timeout is not None and float(timeout) <= 0:
            raise ValueError(f"timeout must be > 0, got {timeout}")
        if max_retries is not None and int(max_retries) < 1:
            raise ValueError(f"max_retries must be >= 1, got {max_retries}")
        if min_interval is not None and float(min_interval) < 0:
            raise ValueError(f"min_interval must be >= 0, got {min_interval}")

        eff_timeout = float(timeout) if timeout is not None else self._timeout
        eff_retries = int(max_retries) if max_retries is not None else self._max_retries

        def _once() -> Any:
            self._limiter.acquire(min_interval_override=min_interval)
            session = self._get_session()
            try:
                resp = session.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=eff_timeout,
                    **kwargs,
                )
            except Exception as exc:
                raise HttpTransientError(f"HTTP transport error for '{url}': {exc}") from exc

            if resp.status_code in self._retry_statuses:
                raise HttpTransientError(f"HTTP {resp.status_code} for '{url}'")
            return resp

        if eff_retries <= 1:
            return _once()

        for attempt in Retrying(
            retry=retry_if_exception_type(HttpTransientError),
            stop=stop_after_attempt(eff_retries),
            wait=wait_exponential(multiplier=1.0, min=1.0, max=8.0),
            reraise=True,
        ):
            with attempt:
                return _once()
        raise HttpClientError(f"Request exhausted retries for '{url}'")


class AsyncCurlClient:
    """实时异步 curl_cffi 会话组合对象（共用 build_curl_session_kwargs，零底层重试以保留 Failover 快速熔断）。"""

    def __init__(
        self,
        *,
        proxy: bool = False,
        global_proxy: Any = _UNSET,
        timeout: float = 5.0,
        impersonate: Optional[str] = "chrome",
        http_version: Optional[Any] = None,
        session: Optional[AsyncSession] = None,
    ) -> None:
        if timeout <= 0:
            raise ValueError(f"timeout must be > 0, got {timeout}")
        self._external_session = session is not None
        self._session: Optional[AsyncSession] = session
        effective_global_proxy: Optional[ProxyConfig] = (
            settings.proxy if global_proxy is _UNSET else global_proxy
        )
        self._proxy_url, self._session_kwargs = build_curl_session_kwargs(
            proxy=proxy,
            global_proxy=effective_global_proxy,
            impersonate=impersonate,
            http_version=http_version,
            timeout=timeout,
        )

    @property
    def proxy_url(self) -> Optional[str]:
        """解析后的代理配置（''=强制直连，None=显式环境代理，非空=具体代理 URL）。"""
        return self._proxy_url

    @property
    def session(self) -> Optional[AsyncSession]:
        return self._session

    async def open(self) -> None:
        if self._session is None:
            self._session = AsyncSession(**self._session_kwargs)

    async def close(self) -> None:
        if self._external_session:
            return
        sess = self._session
        self._session = None
        if sess is not None:
            await sess.close()

    async def ensure_session(self) -> AsyncSession:
        if self._session is None:
            await self.open()
        assert self._session is not None
        return self._session
