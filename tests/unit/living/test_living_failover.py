"""
tests/unit/living/test_living_failover.py

FailoverChain 通用主备顺位、熔断切换、全断连与探活恢复单元测试。
"""

from __future__ import annotations

import pytest

from cq.data.living.failover import FailoverChain


@pytest.mark.asyncio
async def test_failover_chain_trip_all_down_probe_exception_and_recover():
    chain = FailoverChain(
        "Test:stream",
        [("p1", "obj1"), ("p2", "obj2")],
        max_failures=2,
        health_check_seconds=0.02,
    )
    assert chain.is_connected is True
    assert chain.active_name == "p1"

    # 第 1 次失败未达阈值
    switched, status = chain.record_failure(chain.active_slot, "err1", now=10.0)
    assert switched is False
    assert status is None
    assert chain.active_name == "p1"

    # 第 2 次失败熔断切换到 p2
    switched, status = chain.record_failure(chain.active_slot, "err2", now=10.1)
    assert switched is True
    assert status == (True, "p2", "failover from p1: err2")
    assert chain.active_name == "p2"

    # 备源 p2 连续失败 2 次 -> 全断连
    chain.record_failure(chain.active_slot, "p2_e1", now=10.2)
    switched, status = chain.record_failure(chain.active_slot, "p2_e2", now=10.3)
    assert switched is False
    assert status == (False, None, "all providers tripped; last failure on p2: p2_e2")
    assert chain.is_connected is False
    assert chain.active_name is None

    # 探测时若 probe_fn 抛异常，不崩且保持未恢复
    async def _boom_probe(_item: str):
        raise RuntimeError("probe crashed")

    rec_fail = await chain.try_recover(_boom_probe, now=10.4)
    assert rec_fail is None
    assert chain.is_connected is False

    # 冷却期满后 p1 探测恢复
    async def _ok_for_p1(item: str):
        return (item == "obj1", None)

    rec_ok = await chain.try_recover(_ok_for_p1, now=10.5)
    assert rec_ok == (True, "p1", "recovered primary provider p1")
    assert chain.is_connected is True
    assert chain.active_name == "p1"


@pytest.mark.asyncio
async def test_failover_chain_backup_recovers_after_all_tripped():
    """验证全断连后备源 (idx > 0) 先恢复时的状态事件原因分支。"""
    chain = FailoverChain(
        "Test:backup-rec",
        [("p1", "obj1"), ("p2", "obj2")],
        max_failures=1,
        health_check_seconds=0.01,
    )
    chain.record_failure(chain.active_slot, "p1 down", now=1.0)
    switched, status = chain.record_failure(chain.active_slot, "p2 down", now=1.1)
    assert switched is False
    assert chain.is_connected is False

    async def _only_p2_ok(item: str):
        return (item == "obj2", None)

    rec = await chain.try_recover(_only_p2_ok, now=2.0)
    assert rec == (True, "p2", "recovered backup provider p2")
    assert chain.is_connected is True
    assert chain.active_name == "p2"
