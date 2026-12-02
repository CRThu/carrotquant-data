"""cq/data/provider/bs_primitives.py 单元测试。"""

from __future__ import annotations

import socket
from types import SimpleNamespace

import pytest

from cq.data.provider.bs_primitives import bs_call_with_relogin, bs_login, bs_relogin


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
