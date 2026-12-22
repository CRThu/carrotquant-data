"""
tests/integration/living/test_living_events_fields_network.py

Living events & fields 真实网络集成测试（需显式指定 `-m network` 运行）。
覆盖：
1. EastMoneyDragonTigerSource 与 EastMoneyInstTradeSource 真实联网拉取固定历史交易日；
2. EastMoneyConceptSource 绑定 stop_event 后，在真实网络拉取首个板块即触发停机中断，避免全量数百板块耗时。
"""

from __future__ import annotations

import pytest

from cq.data.config.living import LivingConfig, SourceItemConfig
from cq.data.living.context import LivingContext
from cq.data.living.events import EventSourceRegistry
from cq.data.living.fields import FieldSourceRegistry

pytestmark = pytest.mark.network


@pytest.mark.asyncio
async def test_living_eastmoney_events_network():
    lhb = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.dragon_tiger.eastmoney.living")
    res_lhb = await lhb.fetch("ashare.dragon_tiger.eastmoney.living", "2026-06-18")
    assert res_lhb.source == "eastmoney"
    assert len(res_lhb.rows) > 0
    assert "symbol" in res_lhb.columns
    assert res_lhb.rows[0]["symbol"].startswith(("sh.", "sz.", "bj."))

    inst = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.inst_trade.eastmoney.living")
    res_inst = await inst.fetch("ashare.inst_trade.eastmoney.living", "2026-06-18")
    assert res_inst.source == "eastmoney"
    assert len(res_inst.rows) > 0
    assert "buy_times" in res_inst.columns


@pytest.mark.asyncio
async def test_living_eastmoney_field_respects_stop_event_network():
    ctx = LivingContext(config=LivingConfig())
    ctx.stop_event.set()
    concept = FieldSourceRegistry.create(
        SourceItemConfig(name="eastmoney"),
        table="ashare.concept.eastmoney.living",
        context=ctx,
    )

    with pytest.raises(InterruptedError):
        await concept.fetch("ashare.concept.eastmoney.living", "2026-06-18")
