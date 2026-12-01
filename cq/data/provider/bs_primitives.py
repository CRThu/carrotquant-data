"""
cq/data/provider/bs_primitives.py

Baostock 底层线程安全原语与会话管理（SSOT）。
Baostock Python SDK 依赖模块级全局 Socket 与登录态，所有离线与实时调用方必须统一通过
``BS_LOCK`` 与 ``bs_session`` 串行访问，避免多线程并发登录/登出互相踢断连接或串包。
"""

from __future__ import annotations

import math
import socket
import threading
from contextlib import contextmanager
from typing import Any, Iterator, Optional

import baostock as bs

from cq.data.utils.logger_utils import SuppressOutput

# 全局可重入锁：保护进程内所有 Baostock 全局 Socket / 登录态调用
BS_LOCK = threading.RLock()


@contextmanager
def bs_session(
    bs_module: Any = None,
    *,
    timeout: float = 10.0,
) -> Iterator[Any]:
    """
    获取全局串行锁并建立一次性 Baostock 登录会话，退出时安全登出。
    发生握手超时或非零错误码时立即熔断抛出 ``RuntimeError``。
    """
    mod = bs_module or bs
    with BS_LOCK:
        old_timeout = socket.getdefaulttimeout()
        try:
            socket.setdefaulttimeout(timeout)
            with SuppressOutput():
                lg = mod.login()
        except Exception as exc:
            raise RuntimeError(f"Baostock login socket exception: {exc}") from exc
        finally:
            socket.setdefaulttimeout(old_timeout)

        if lg is None or lg.error_code != "0":
            code = lg.error_code if lg is not None else "unknown"
            msg = lg.error_msg if lg is not None else "unknown"
            raise RuntimeError(f"Baostock login failed: {msg} (code={code})")

        try:
            yield mod
        finally:
            try:
                with SuppressOutput():
                    mod.logout()
            except Exception:
                pass


def parse_positive_float(raw: Any) -> Optional[float]:
    """解析并校验有限正浮点数（过滤 NaN、inf 及 <= 0 的非法复权因子）。"""
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val) or val <= 0:
        return None
    return val
