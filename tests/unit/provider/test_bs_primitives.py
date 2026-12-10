"""cq/data/provider/bs_primitives.py 单元测试。"""

from __future__ import annotations

import socket
from types import SimpleNamespace

import pytest

from cq.data.provider.bs_primitives import (
    bs_call_with_relogin,
    bs_fetch_rows_with_relogin,
    bs_login,
    bs_relogin,
)


class _DummyBS:
    def __init__(self, login_error: str = "0") -> None:
        self.login_error = login_error
        self.login_calls = 0
        self.logout_calls = 0

    def login(self):
        self.login_calls += 1
        return SimpleNamespace(error_code=self.login_error, error_msg="login err" if self.login_error != "0" else "")

    def logout(self):
        self.logout_calls += 1
        return SimpleNamespace(error_code="0", error_msg="")


def test_bs_login_and_relogin_errors():
    ok_bs = _DummyBS("0")
    lg = bs_login(ok_bs, timeout=1.0)
    assert lg.error_code == "0"
    assert ok_bs.login_calls == 1

    bs_relogin(ok_bs, timeout=1.0)
    assert ok_bs.logout_calls == 1
    assert ok_bs.login_calls == 2

    bad_bs = _DummyBS("10001")
    with pytest.raises(RuntimeError, match="code=10001"):
        bs_login(bad_bs, timeout=1.0)


def test_bs_call_with_relogin_none_and_socket_and_exhaustion(monkeypatch):
    monkeypatch.setattr("cq.data.provider.bs_primitives.time.sleep", lambda _: None)
    bs_mod = _DummyBS("0")

    # 1. 返回 None 触发重登重试而非误判成功
    calls = 0

    def _none_then_ok():
        nonlocal calls
        calls += 1
        if calls == 1:
            return None
        return SimpleNamespace(error_code="0", error_msg="")

    rs = bs_call_with_relogin(_none_then_ok, bs_module=bs_mod, max_retries=2, label="test_none")
    assert rs.error_code == "0"
    assert calls == 2
    assert bs_mod.login_calls == 1

    # 2. socket.error 触发重登并耗尽 max_retries 时抛出 RuntimeError
    def _always_sock():
        raise socket.timeout("timed out")

    with pytest.raises(RuntimeError, match="code=TimeoutError"):
        bs_call_with_relogin(_always_sock, bs_module=bs_mod, max_retries=2, label="test_sock")

    # 3. should_stop 中断立即抛出 InterruptedError
    with pytest.raises(InterruptedError):
        bs_call_with_relogin(
            _none_then_ok,
            bs_module=bs_mod,
            should_stop=lambda: True,
            label="test_stop",
        )


def test_bs_call_with_relogin_survives_transient_relogin_failure(monkeypatch):
    """单次重登失败不应中断剩余重试，后续重登恢复后应正常返回。"""
    monkeypatch.setattr("cq.data.provider.bs_primitives.time.sleep", lambda _: None)

    class _FlakyLoginBS(_DummyBS):
        def __init__(self) -> None:
            super().__init__("0")

        def login(self):
            self.login_calls += 1
            if self.login_calls == 1:
                return SimpleNamespace(error_code="10002007", error_msg="网络接收错误")
            return SimpleNamespace(error_code="0", error_msg="")

    bs_mod = _FlakyLoginBS()
    calls = 0

    def _fail_twice_then_ok():
        nonlocal calls
        calls += 1
        if calls <= 2:
            return SimpleNamespace(error_code="10002007", error_msg="网络接收错误")
        return SimpleNamespace(error_code="0", error_msg="")

    rs = bs_call_with_relogin(_fail_twice_then_ok, bs_module=bs_mod, max_retries=3, label="flaky_relogin")
    assert rs.error_code == "0"
    assert calls == 3
    assert bs_mod.login_calls == 2


def test_bs_fetch_rows_with_relogin_detects_mid_pagination_truncation(monkeypatch):
    """翻页中途断流（error_code 变非零或抛 socket 异常）必须丢弃残缺页并重登重试，耗尽时抛错。"""
    monkeypatch.setattr("cq.data.provider.bs_primitives.time.sleep", lambda _: None)
    bs_mod = _DummyBS("0")

    class _TruncatingRS:
        def __init__(self, rows, *, fail_after=None, raise_socket_after=None):
            self.error_code = "0"
            self.error_msg = ""
            self._rows = list(rows)
            self._idx = -1
            self._fail_after = fail_after
            self._raise_socket_after = raise_socket_after

        def next(self) -> bool:
            self._idx += 1
            if self._fail_after is not None and self._idx >= self._fail_after:
                self.error_code = "10002007"
                self.error_msg = "网络接收错误"
                return False
            if self._raise_socket_after is not None and self._idx >= self._raise_socket_after:
                raise socket.timeout("mid-page timeout")
            return self._idx < len(self._rows)

        def get_row_data(self):
            return self._rows[self._idx]

    # 1. 第 1 次翻页中途 error_code 变非零，第 2 次抛 socket 超时，第 3 次完整返回
    attempts = 0

    def _query():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return _TruncatingRS([["sh.600000"], ["sh.600001"], ["sz.000001"]], fail_after=1)
        if attempts == 2:
            return _TruncatingRS([["sh.600000"], ["sh.600001"], ["sz.000001"]], raise_socket_after=2)
        return _TruncatingRS([["sh.600000"], ["sh.600001"], ["sz.000001"]])

    rows = bs_fetch_rows_with_relogin(_query, bs_module=bs_mod, max_retries=3, label="page_retry")
    assert rows == [["sh.600000"], ["sh.600001"], ["sz.000001"]]
    assert attempts == 3
    assert bs_mod.login_calls == 2

    # 2. 持续中途截断耗尽重试时必须抛 RuntimeError，绝不返回残缺数据
    def _always_truncated():
        return _TruncatingRS([["sh.600000"], ["sh.600001"]], fail_after=1)

    with pytest.raises(RuntimeError, match="code=10002007"):
        bs_fetch_rows_with_relogin(_always_truncated, bs_module=bs_mod, max_retries=2, label="always_trunc")

    # 3. should_stop 中断立即抛出 InterruptedError
    with pytest.raises(InterruptedError):
        bs_fetch_rows_with_relogin(_query, bs_module=bs_mod, should_stop=lambda: True, label="stop_fetch")
