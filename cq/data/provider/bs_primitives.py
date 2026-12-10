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
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator, List, Optional

import baostock as bs
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.logger import SuppressOutput

# 全局可重入锁：保护进程内所有 Baostock 全局 Socket / 登录态调用
BS_LOCK = threading.RLock()


def bs_login(
    bs_module: Any = None,
    *,
    timeout: float = 10.0,
    action: str = "login",
) -> Any:
    """在全局串行锁保护下带 socket 超时熔断执行 Baostock 登录。"""
    mod = bs_module or bs
    with BS_LOCK:
        old_timeout = socket.getdefaulttimeout()
        try:
            socket.setdefaulttimeout(timeout)
            with SuppressOutput():
                lg = mod.login()
        except Exception as exc:
            raise RuntimeError(f"Baostock {action} socket exception: {exc}") from exc
        finally:
            socket.setdefaulttimeout(old_timeout)

        if lg is None or lg.error_code != "0":
            code = lg.error_code if lg is not None else "unknown"
            msg = lg.error_msg if lg is not None else "unknown"
            raise RuntimeError(f"Baostock {action} failed: {msg} (code={code})")
        return lg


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
        bs_login(mod, timeout=timeout, action="login")
        try:
            yield mod
        finally:
            try:
                with SuppressOutput():
                    mod.logout()
            except Exception:
                pass


def bs_relogin(
    bs_module: Any = None,
    *,
    timeout: float = 10.0,
) -> Any:
    """在全局串行锁保护下安全登出并带超时重登 Baostock。"""
    mod = bs_module or bs
    with BS_LOCK:
        try:
            with SuppressOutput():
                mod.logout()
        except Exception:
            pass
        return bs_login(mod, timeout=timeout, action="re-login")


def _retry_relogin(
    mod: Any,
    *,
    attempt: int,
    max_retries: int,
    timeout: float,
    label: str,
    reason: str,
) -> None:
    """重试前执行退避等待并安全重登；单次重登失败仅记告警，交由后续重试继续尝试。"""
    if attempt >= 1:
        time.sleep(min(1.0 * (2 ** (attempt - 1)), 8.0))
    logger.warning(f"[Baostock] {label} {reason}，重登并重试 ({attempt + 1}/{max_retries})")
    try:
        bs_relogin(mod, timeout=timeout)
    except Exception as relogin_exc:
        # 避免瞬时网络抖动导致单次重登失败直接中断整轮长任务
        logger.warning(f"[Baostock] {label} 重登失败 ({relogin_exc})，将在下轮继续重试")


def bs_call_with_relogin(
    fn: Callable[..., Any],
    *args: Any,
    bs_module: Any = None,
    max_retries: int = 5,
    timeout: float = 10.0,
    should_stop: Optional[Callable[[], bool]] = None,
    label: str = "baostock",
    **kwargs: Any,
) -> Any:
    """
    执行单次 Baostock 查询；遇到非零错误码或底层网络异常时自动重登并重试。
    停机信号触发时立即抛出 ``InterruptedError``。
    """
    mod = bs_module or bs
    last_err_msg = ""
    last_err_code = ""
    for attempt in range(max_retries + 1):
        if should_stop is not None and should_stop():
            raise InterruptedError(f"Aborted Baostock call ({label}) due to stop signal")
        try:
            with BS_LOCK, SuppressOutput():
                rs = fn(*args, **kwargs)
        except (socket.error, ConnectionError, OSError) as exc:
            last_err_msg = str(exc)
            last_err_code = type(exc).__name__
            if attempt < max_retries:
                _retry_relogin(
                    mod,
                    attempt=attempt,
                    max_retries=max_retries,
                    timeout=timeout,
                    label=label,
                    reason=f"网络异常 ({exc})",
                )
                continue
            raise RuntimeError(f"Baostock {label} failed: {last_err_msg} (code={last_err_code})") from exc

        if rs is not None and getattr(rs, "error_code", None) == "0":
            return rs

        last_err_code = str(getattr(rs, "error_code", "unknown")) if rs is not None else "None"
        last_err_msg = str(getattr(rs, "error_msg", "")) if rs is not None else "empty response"
        if attempt < max_retries:
            _retry_relogin(
                mod,
                attempt=attempt,
                max_retries=max_retries,
                timeout=timeout,
                label=label,
                reason=f"异常 (code={last_err_code}, msg={last_err_msg})",
            )

    raise RuntimeError(f"Baostock {label} failed: {last_err_msg} (code={last_err_code})")


def bs_fetch_rows_with_relogin(
    fn: Callable[..., Any],
    *args: Any,
    bs_module: Any = None,
    max_retries: int = 5,
    timeout: float = 10.0,
    should_stop: Optional[Callable[[], bool]] = None,
    label: str = "baostock",
    **kwargs: Any,
) -> List[List[str]]:
    """
    执行 Baostock 查询并完整拉取全部分页行；对首包及翻页期间的网络中断或非零错误码
    统一丢弃残缺结果并重登重试，确保绝不静默返回被截断的分页数据。
    """
    mod = bs_module or bs
    last_err_msg = ""
    last_err_code = ""
    for attempt in range(max_retries + 1):
        if should_stop is not None and should_stop():
            raise InterruptedError(f"Aborted Baostock fetch ({label}) due to stop signal")
        rows: List[List[str]] = []
        try:
            with BS_LOCK, SuppressOutput():
                rs = fn(*args, **kwargs)
                if rs is not None and getattr(rs, "error_code", None) == "0":
                    while rs.error_code == "0" and rs.next():
                        if should_stop is not None and should_stop():
                            raise InterruptedError(f"Aborted Baostock fetch ({label}) due to stop signal")
                        rec = rs.get_row_data()
                        if rec:
                            rows.append(rec)
        except InterruptedError:
            raise
        except (socket.error, ConnectionError, OSError) as exc:
            last_err_msg = str(exc)
            last_err_code = type(exc).__name__
            if attempt < max_retries:
                _retry_relogin(
                    mod,
                    attempt=attempt,
                    max_retries=max_retries,
                    timeout=timeout,
                    label=label,
                    reason=f"翻页网络异常 ({exc})",
                )
                continue
            raise RuntimeError(f"Baostock {label} failed: {last_err_msg} (code={last_err_code})") from exc

        # 翻页结束后必须再次校验 error_code，防止 rs.next() 内部断流导致静默截断
        if rs is not None and getattr(rs, "error_code", None) == "0":
            return rows

        last_err_code = str(getattr(rs, "error_code", "unknown")) if rs is not None else "None"
        last_err_msg = str(getattr(rs, "error_msg", "")) if rs is not None else "empty response"
        if attempt < max_retries:
            _retry_relogin(
                mod,
                attempt=attempt,
                max_retries=max_retries,
                timeout=timeout,
                label=label,
                reason=f"查询/翻页异常 (code={last_err_code}, msg={last_err_msg})",
            )

    raise RuntimeError(f"Baostock {label} failed: {last_err_msg} (code={last_err_code})")


def parse_positive_float(raw: Any) -> Optional[float]:
    """解析并校验有限正浮点数（过滤 NaN、inf 及 <= 0 的非法复权因子）。"""
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val) or val <= 0:
        return None
    return val
