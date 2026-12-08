"""
cq/data/living/failover.py

通用主备源故障切换与探活恢复策略组件 (FailoverChain)。
将顺位优先级、连续失败熔断 (max_failures)、周期探活恢复 (health_check) 收敛为单点状态机。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Generic, List, Optional, Sequence, Tuple, TypeVar

from cq.data.logger import get_logger

logger = get_logger(__name__)

T = TypeVar("T")


@dataclass
class FailoverSlot(Generic[T]):
    """单个按优先级排列的数据源槽位状态。"""

    name: str
    item: T
    consecutive_failures: int = 0
    tripped_at: Optional[float] = None
    last_probe_at: float = 0.0
    probe_failures: int = 0
    last_error: Optional[str] = None

    @property
    def is_tripped(self) -> bool:
        return self.tripped_at is not None


class FailoverChain(Generic[T]):
    """
    通用主备顺位熔断与探活恢复状态机。
    - 正常期固定使用当前最高可用顺位；
    - 连续失败达到 max_failures 时熔断并顺位切换至下一未熔断槽位；
    - 降级或全断连期间按 health_check_seconds 起步并指数退避（封顶 max_health_check_seconds）探活高顺位槽位，健康即切回。
    """

    def __init__(
        self,
        tag: str,
        slots: Sequence[Tuple[str, T]],
        *,
        max_failures: int = 2,
        health_check_seconds: float = 30.0,
        max_health_check_seconds: float = 600.0,
    ) -> None:
        self.tag = tag
        self.max_failures = max(1, int(max_failures))
        self.health_check_seconds = max(0.0, float(health_check_seconds))
        self.max_health_check_seconds = max(self.health_check_seconds, float(max_health_check_seconds))
        self._slots: List[FailoverSlot[T]] = [
            FailoverSlot(name=name, item=item) for name, item in slots
        ]
        self._active_idx: int = 0
        self._connected: bool = bool(self._slots)
        self._last_error: Optional[str] = None
        if self._slots:
            self._slots[0].last_probe_at = time.monotonic()

    @property
    def slots(self) -> List[FailoverSlot[T]]:
        return self._slots

    @property
    def active_slot(self) -> Optional[FailoverSlot[T]]:
        if not self._slots or self._active_idx < 0 or self._active_idx >= len(self._slots):
            return None
        return self._slots[self._active_idx]

    @property
    def active_name(self) -> Optional[str]:
        slot = self.active_slot
        return slot.name if (self._connected and slot is not None) else None

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def last_error(self) -> Optional[str]:
        return self._last_error

    @property
    def consecutive_failures(self) -> int:
        slot = self.active_slot
        return slot.consecutive_failures if slot is not None else 0

    def record_success(self, slot: FailoverSlot[T]) -> None:
        """记录成功采集，清零失败计数与探活退避并确保处于已连接状态。"""
        slot.consecutive_failures = 0
        slot.probe_failures = 0
        slot.tripped_at = None
        slot.last_error = None
        self._last_error = None
        self._connected = True

    def _next_probe_interval(self, slot: FailoverSlot[T]) -> float:
        """计算下一次探活的指数退避间隔：base * 2^probe_failures，封顶 max_health_check_seconds。"""
        if self.health_check_seconds <= 0:
            return 0.0
        exponent = min(max(0, slot.probe_failures), 10)
        return min(self.max_health_check_seconds, self.health_check_seconds * (2 ** exponent))

    def next_attempt_slot(self, tried_indices: set[int]) -> Optional[Tuple[int, FailoverSlot[T]]]:
        """返回本轮尚未尝试的候选槽位：优先当前未熔断 active_slot，失败后顺延未熔断备源实现即时兜底。"""
        if not self._connected or not self._slots:
            return None
        if (
            0 <= self._active_idx < len(self._slots)
            and self._active_idx not in tried_indices
            and not self._slots[self._active_idx].is_tripped
        ):
            return self._active_idx, self._slots[self._active_idx]
        for idx, slot in enumerate(self._slots):
            if idx not in tried_indices and not slot.is_tripped:
                return idx, slot
        return None

    async def try_recover(
        self,
        probe_fn: Callable[[T], Awaitable[Tuple[bool, Optional[str]]]],
        *,
        now: Optional[float] = None,
    ) -> Optional[Tuple[bool, Optional[str], str]]:
        """
        当处于降级备源或全断连状态时，按 health_check_seconds 起步并指数退避探测高优先级槽位；
        若发生恢复切换，返回 ``(connected=True, active_name, reason)``，否则返回 None。
        """
        if not self._slots:
            return None
        now_mono = time.monotonic() if now is None else now
        upper_bound = len(self._slots) if not self._connected else self._active_idx

        for idx in range(upper_bound):
            slot = self._slots[idx]
            if (now_mono - slot.last_probe_at) < self._next_probe_interval(slot):
                continue
            slot.last_probe_at = now_mono
            try:
                ok, err = await probe_fn(slot.item)
            except Exception as exc:
                ok, err = False, str(exc)

            if ok:
                slot.consecutive_failures = 0
                slot.probe_failures = 0
                slot.tripped_at = None
                slot.last_error = None
                for other in self._slots:
                    if not other.is_tripped:
                        other.consecutive_failures = 0
                prev_name = self.active_slot.name if (self._connected and self.active_slot) else None
                self._active_idx = idx
                self._connected = True
                self._last_error = None
                if prev_name is None:
                    role = "primary" if idx == 0 else "backup"
                    reason = f"recovered {role} provider {slot.name}"
                else:
                    reason = f"failback from {prev_name} to {slot.name}"
                logger.info(f"[{self.tag}] {reason}")
                return True, slot.name, reason

            slot.probe_failures += 1
            slot.last_error = err or "probe returned ok=False"

        return None

    def record_failure(
        self,
        slot: FailoverSlot[T],
        error_msg: str,
        *,
        now: Optional[float] = None,
    ) -> Tuple[bool, Optional[Tuple[bool, Optional[str], str]]]:
        """
        记录一次采集失败并在达到 max_failures 时熔断切换。
        返回 ``(switched_to_backup, status_change)``，其中 ``status_change`` 为
        ``(connected, active_name, reason)``（仅发生熔断切换或全断连时非空）。
        """
        now_mono = time.monotonic() if now is None else now
        slot.consecutive_failures += 1
        slot.last_error = error_msg
        self._last_error = error_msg

        logger.warning(
            f"[{self.tag}] 源 {slot.name} 采集失败 "
            f"({slot.consecutive_failures}/{self.max_failures}): {error_msg}"
        )

        if slot.consecutive_failures < self.max_failures:
            return False, None

        slot.tripped_at = now_mono
        slot.last_probe_at = now_mono
        slot.probe_failures = 0

        # 非活跃备源在同轮即时兜底中熔断时，仅隔离该备源自身，不影响仍在位的 active_slot
        if slot is not self.active_slot:
            logger.warning(f"[{self.tag}] 备源 {slot.name} 熔断隔离 (active={self.active_name}): {error_msg}")
            return False, None

        for candidate_idx, candidate in enumerate(self._slots):
            if candidate is slot:
                continue
            if not candidate.is_tripped:
                self._active_idx = candidate_idx
                self._connected = True
                reason = f"failover from {slot.name}: {error_msg}"
                logger.warning(f"[{self.tag}] {reason} -> active={candidate.name}")
                return True, (True, candidate.name, reason)

        self._connected = False
        reason = f"all providers tripped; last failure on {slot.name}: {error_msg}"
        logger.error(f"[{self.tag}] {reason}")
        return False, (False, None, reason)
