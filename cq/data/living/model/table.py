"""
cq/data/living/model/table.py

Living 定时表（events / fields）共享数据契约模型。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass(slots=True)
class TableFetchResult:
    """定时表（events / fields）拉取结果契约。"""

    columns: List[str]
    rows: List[Dict[str, Any]]
    source: str
    trade_date: Optional[str] = None
    schema: Optional[Dict[str, str]] = None
    empty_is_valid: bool = False
    overwrite: bool = False
