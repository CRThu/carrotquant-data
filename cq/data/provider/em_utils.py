"""东财数据中心公共模块 — 节流请求 + push2/datacenter 统一查询。

所有 eastmoney.com 请求通过 em_get() / em_push2() 走统一入口，自动限流防封。
push2 接口支持多 URL 回退，应对东财封禁。

核心防封策略:
  1. curl_cffi TLS 指纹模拟浏览器 (JA3 hash + sec-ch-ua)
  2. 全局节流 + 请求间隔控制
  3. tenacity 自动重试 (指数退避)

Ref: https://github.com/simonlin1212/TradingAgents-astoc (a_stock.py)
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import threading
from typing import Any, Iterator, Optional, Tuple

from cq.data.config import settings
from cq.data.config.models import ProxyConfig, resolve_proxy_setting
from cq.data.provider.http_client import CurlHttpClient

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

# datacenter 统一查询
# 参考: https://datacenter-web.eastmoney.com/api/data/v1/get
# 浏览器测试: https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_DAILYBILLBOARD_DETAILSNEW&columns=ALL&filter=&pageNumber=1&pageSize=5&sortColumns=TRADE_DATE&sortTypes=-1&source=WEB&client=WEB
# 报表列表: https://data.eastmoney.com/stock/lhb.html
DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"

# push2 行情接口 — 按优先级排列，遇封禁自动回退
# 参考: https://quote.eastmoney.com/center/gridlist.html
# 浏览器测试: https://push2.eastmoney.com/webguest/api/qt/clist/get?np=1&fltt=1&invt=2&fs=m:90+t:3+f:!50&fields=f12,f13,f14&fid=f3&pn=1&pz=5&po=1&dect=1&ut=fa5fd1943c7b386f172d6893dbfba10b
# 2026-06: 原 /api/ 路径被封，webguest/weblogin 仍可用
PUSH2_URLS = [
    "https://push2.eastmoney.com/webguest/api/qt/clist/get",
    "https://push2.eastmoney.com/weblogin/api/qt/clist/get",
    "https://push2.eastmoney.com/api/qt/clist/get",
]
PUSH2_ULIST_URLS = [
    "https://push2.eastmoney.com/webguest/api/qt/ulist.np/get",
    "https://push2.eastmoney.com/weblogin/api/qt/ulist.np/get",
    "https://push2.eastmoney.com/api/qt/ulist.np/get",
]
EM_REFERER = "https://quote.eastmoney.com/center/gridlist.html"
EM_UT = "fa5fd1943c7b386f172d6893dbfba10b"

# A 股沪深京全部股票 / 核心指数 clist market filter
ASHARE_CLIST_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048"
AINDEX_CLIST_FS = "m:1+s:2,m:0+t:5"


def from_em_market_code(market_id: object, code: str) -> str:
    """将东财 (f13 市场号, f12 代码) 还原为标准代码，区分沪/深/北交所。"""
    clean_code = str(code).strip()
    if str(market_id) == "1":
        return f"sh.{clean_code}"
    if clean_code.startswith(("4", "8", "92")):
        return f"bj.{clean_code}"
    return f"sz.{clean_code}"


# ---------------------------------------------------------------------------
# 东财防封：TLS 指纹 + 节流 + 自动重试
# ---------------------------------------------------------------------------

# 供 living 侧共享引用的默认配置常量（import 期零副作用，避免因未配环境代理阻断包导入）
EM_MIN_INTERVAL: float = 1.0
EM_PROXY: str = ""

_CLIENT_LOCK = threading.Lock()
_EM_CLIENT: Optional[CurlHttpClient] = None
_EM_CLIENT_KEY: Optional[Tuple[Any, Optional[str]]] = None
_EM_PROXY_CTX: ContextVar[Optional[Tuple[Any, Optional[ProxyConfig]]]] = ContextVar(
    "_EM_PROXY_CTX",
    default=None,
)


@contextmanager
def em_proxy_context(
    proxy: Any,
    global_proxy: Optional[ProxyConfig] = None,
) -> Iterator[None]:
    """在当前协程/线程池作用域内显式绑定东财代理配置（供 living 定时表透传，与离线 settings 隔离）。"""
    token = _EM_PROXY_CTX.set((proxy, global_proxy))
    try:
        yield
    finally:
        _EM_PROXY_CTX.reset(token)


def get_em_min_interval() -> float:
    """动态读取当前 eastmoney 最小请求间隔（configure() 重载后实时生效）。"""
    cfg = settings.get_provider_config("eastmoney")
    return float(cfg.get("min_interval", EM_MIN_INTERVAL))


def get_em_proxy() -> Optional[str]:
    """动态解析当前 eastmoney 代理配置（''=直连，None=继承环境变量，非空=具体代理 URL）。"""
    ctx = _EM_PROXY_CTX.get()
    if ctx is not None:
        return resolve_proxy_setting(ctx[0], ctx[1])
    cfg = settings.get_provider_config("eastmoney")
    return resolve_proxy_setting(cfg.get("proxy", False), settings.proxy)


def _get_em_runtime_cfg() -> Tuple[float, int, Any, Optional[ProxyConfig]]:
    """动态读取当前 eastmoney 驱动配置，确保 configure() 切换或上下文作用域绑定后立即生效。"""
    cfg = settings.get_provider_config("eastmoney")
    ctx = _EM_PROXY_CTX.get()
    if ctx is not None:
        proxy_val, global_proxy = ctx
    else:
        proxy_val, global_proxy = cfg.get("proxy", False), settings.proxy
    return (
        float(cfg.get("min_interval", EM_MIN_INTERVAL)),
        int(cfg.get("max_retries", 3)),
        proxy_val,
        global_proxy,
    )


def _get_em_client(
    proxy: Any,
    global_proxy: Optional[ProxyConfig] = None,
    *,
    _use_settings_proxy: bool = True,
) -> CurlHttpClient:
    """获取或按代理配置变更原子重建东财共享 CurlHttpClient（不强杀在途旧会话）。"""
    global _EM_CLIENT, _EM_CLIENT_KEY
    eff_global_proxy = settings.proxy if (_use_settings_proxy and global_proxy is None) else global_proxy
    # 先校验 proxy 类型，避免非 bool 值污染缓存键或绕过强校验
    resolve_proxy_setting(proxy, eff_global_proxy)
    global_proxy_key = eff_global_proxy.model_dump_json() if eff_global_proxy is not None else None
    key = (proxy, global_proxy_key)
    with _CLIENT_LOCK:
        if _EM_CLIENT is None or _EM_CLIENT_KEY != key:
            _EM_CLIENT = CurlHttpClient(
                proxy=proxy,
                global_proxy=eff_global_proxy,
                timeout=15.0,
                max_retries=3,
                min_interval=1.0,
                jitter_range=(0.1, 0.5),
                impersonate="chrome",
                default_headers={"Accept-Language": "zh-CN,zh;q=0.9"},
            )
            _EM_CLIENT_KEY = key
        return _EM_CLIENT


def close_em_client() -> None:
    """显式关闭并清理东财共享客户端（供进程退出或测试清理调用）。"""
    global _EM_CLIENT, _EM_CLIENT_KEY
    with _CLIENT_LOCK:
        old = _EM_CLIENT
        _EM_CLIENT = None
        _EM_CLIENT_KEY = None
    if old is not None:
        old.close()


def em_get(
    url: str,
    params: dict | None = None,
    headers: dict | None = None,
    timeout: int = 15,
    **kwargs: Any,
) -> Any:
    """东财统一请求入口：自动节流 + 重试 + TLS 指纹模拟。

    风控规则: >5次/秒 或 并发≥10 或 1分钟≥200次 → 封 IP。
    重试: tenacity 指数退避，仅对连接/超时错误重试。
    """
    min_interval, max_retries, proxy, global_proxy = _get_em_runtime_cfg()
    client = _get_em_client(proxy, global_proxy=global_proxy, _use_settings_proxy=False)
    return client.get(
        url,
        params=params,
        headers=headers,
        timeout=timeout,
        min_interval=min_interval,
        max_retries=max_retries,
        **kwargs,
    )


def em_push2(
    params: dict,
    timeout: int = 15,
    referer: str = "https://quote.eastmoney.com/center/gridlist.html",
    **kwargs: Any,
) -> Any:
    """push2 行情接口：自动回退多个 URL，应对东财封禁。

    按 PUSH2_URLS 顺序逐个尝试，首个成功即返回。
    自动添加 Referer 头（push2 接口需要）。
    """
    headers = {"Referer": referer}
    last_exc: Exception | None = None
    for url in PUSH2_URLS:
        try:
            r = em_get(url, params=params, headers=headers, timeout=timeout, **kwargs)
            r.raise_for_status()
            return r
        except Exception as e:
            last_exc = e
            continue
    raise RuntimeError(
        f"所有 push2 URL 均失败: {[u.split('/')[-2] for u in PUSH2_URLS]}"
    ) from last_exc


def em_datacenter(
    report_name: str,
    columns: str = "ALL",
    filter_str: str = "",
    page_number: int = 1,
    page_size: int = 50,
    sort_columns: str = "",
    sort_types: str = "-1",
) -> dict:
    """东财数据中心单次查询，返回完整 JSON 响应。

    Returns:
        dict: {"data": [...], "count": N} — data 可能为空列表。
    """
    params = {
        "reportName": report_name,
        "columns": columns,
        "filter": filter_str,
        "pageNumber": str(page_number),
        "pageSize": str(page_size),
        "sortColumns": sort_columns,
        "sortTypes": sort_types,
        "source": "WEB",
        "client": "WEB",
    }
    r = em_get(DATACENTER_URL, params=params, timeout=15)
    r.raise_for_status()
    d = r.json()
    result = d.get("result") or {}
    return {"data": result.get("data") or [], "count": result.get("count", 0)}
