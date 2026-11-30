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

import os
import random
import threading
import time

from curl_cffi.requests import Session
from tenacity import (
    Retrying,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

from cq.data.config import settings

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

EM_MIN_INTERVAL = float(settings.get_provider_config("eastmoney").get("min_interval", 1.0))
EM_PROXY = str(settings.get_provider_config("eastmoney").get("proxy", "") or "")
_last_call = [0.0]
_SESSION_LOCK = threading.Lock()

# curl_cffi session — impersonate 自动处理 TLS 指纹 + sec-ch-ua 头
_SESSION = Session(impersonate="chrome")
_SESSION.headers.update({
    "Accept-Language": "zh-CN,zh;q=0.9",
})


def _get_em_runtime_cfg() -> tuple[float, int, str]:
    """动态读取当前 eastmoney 驱动配置，确保 configure() 切换后立即生效。"""
    cfg = settings.get_provider_config("eastmoney")
    return (
        float(cfg.get("min_interval", EM_MIN_INTERVAL)),
        int(cfg.get("max_retries", 3)),
        str(cfg.get("proxy", EM_PROXY) or ""),
    )


def _throttle(min_interval: float) -> None:
    """全局节流：确保请求间隔不低于 min_interval。"""
    wait = min_interval - (time.time() - _last_call[0])
    if wait > 0:
        time.sleep(wait + random.uniform(0.1, 0.5))
    _last_call[0] = time.time()


def em_get(
    url: str,
    params: dict | None = None,
    headers: dict | None = None,
    timeout: int = 15,
    **kwargs,
) -> "Session.Response":
    """东财统一请求入口：自动节流 + 重试 + TLS 指纹模拟。

    风控规则: >5次/秒 或 并发≥10 或 1分钟≥200次 → 封 IP。
    重试: tenacity 指数退避，仅对连接/超时错误重试。
    """
    min_interval, max_retries, proxy = _get_em_runtime_cfg()
    for attempt in Retrying(
        stop=stop_after_attempt(max_retries),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((ConnectionError, TimeoutError)),
        reraise=True,
    ):
        with attempt:
            with _SESSION_LOCK:
                _SESSION.proxies = {"http": proxy, "https": proxy} if proxy else {}
                _throttle(min_interval)
                return _SESSION.get(
                    url, params=params, headers=headers, timeout=timeout, **kwargs
                )


def em_push2(
    params: dict,
    timeout: int = 15,
    referer: str = "https://quote.eastmoney.com/center/gridlist.html",
    **kwargs,
) -> "Session.Response":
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
