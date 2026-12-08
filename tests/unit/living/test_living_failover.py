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


@pytest.mark.asyncio
async def test_failover_chain_exponential_backoff_and_next_attempt_slot():
    """验证探活失败指数退避（封顶 max_health_check_seconds）与同轮即时兜底候选迭代。"""
    chain = FailoverChain(
        "Test:backoff",
        [("p1", "obj1"), ("p2", "obj2"), ("p3", "obj3")],
        max_failures=2,
        health_check_seconds=10.0,
        max_health_check_seconds=35.0,
    )

    # 验证 next_attempt_slot 同轮即时兜底顺序
    assert chain.next_attempt_slot(set()) == (0, chain.slots[0])
    assert chain.next_attempt_slot({0}) == (1, chain.slots[1])
    assert chain.next_attempt_slot({0, 1}) == (2, chain.slots[2])
    assert chain.next_attempt_slot({0, 1, 2}) is None

    # p1 连续失败 2 次触发熔断 -> active 切至 p2，初始退避 10s
    chain.record_failure(chain.slots[0], "e1", now=100.0)
    chain.record_failure(chain.slots[0], "e2", now=101.0)
    assert chain.active_name == "p2"

    probe_calls: list[float] = []

    async def _still_down(_item: str):
        probe_calls.append(1.0)
        return False, "timeout"

    # 未满 10s 不探活
    await chain.try_recover(_still_down, now=110.0)
    assert len(probe_calls) == 0

    # 111s（+10s）首次探活失败 -> 下次退避翻倍为 20s（111 + 20 = 131）
    await chain.try_recover(_still_down, now=111.0)
    assert len(probe_calls) == 1
    await chain.try_recover(_still_down, now=130.9)
    assert len(probe_calls) == 1

    # 131s（+20s）第二次探活失败 -> 下次退避翻倍为 40s，但封顶 35s（131 + 35 = 166）
    await chain.try_recover(_still_down, now=131.0)
    assert len(probe_calls) == 2
    await chain.try_recover(_still_down, now=165.9)
    assert len(probe_calls) == 2

    # 166s（+35s）探活成功 -> 恢复 p1 并重置退避
    async def _ok(_item: str):
        return True, None

    rec = await chain.try_recover(_ok, now=166.0)
    assert rec == (True, "p1", "failback from p2 to p1")
    assert chain.slots[0].probe_failures == 0


@pytest.mark.asyncio
async def test_failover_chain_non_active_backup_trip_does_not_disconnect_primary():
    """验证非活跃备源在同轮即时兜底中熔断时，不会误伤仍在位的主源或误报全断连。"""
    chain = FailoverChain(
        "Test:backup-trip",
        [("p1", "obj1"), ("p2", "obj2")],
        max_failures=2,
        health_check_seconds=0.0,
        max_health_check_seconds=0.0,
    )
    # 第 1 轮：p1 1/2 失败 -> p2 1/2 失败
    chain.record_failure(chain.slots[0], "p1_e1", now=1.0)
    chain.record_failure(chain.slots[1], "p2_e1", now=1.1)
    # 第 2 轮：p1 成功清零，但 p2 计数仍为 1
    chain.record_success(chain.slots[0])
    assert chain.active_name == "p1"
    # 第 3 轮：p1 1/2 失败 -> 即时兜底 p2 2/2 熔断
    chain.record_failure(chain.slots[0], "p1_e2", now=2.0)
    switched, status = chain.record_failure(chain.slots[1], "p2_e2", now=2.1)
    assert switched is False
    assert status is None
    assert chain.is_connected is True
    assert chain.active_name == "p1"
    assert chain.slots[1].is_tripped is True
    # next_attempt_slot 跳过已熔断的 p2
    assert chain.next_attempt_slot({0}) is None

    # health_check_seconds == 0.0 时无需等待即可立即探活
    assert chain._next_probe_interval(chain.slots[1]) == 0.0
