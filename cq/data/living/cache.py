"""
cq/data/living/cache.py

Living 内存最新快照缓存与 CarrotQuant Realtime Protocol v1 序列化模块。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple


def now_ms() -> int:
    """返回当前 UTC 毫秒级时间戳。"""
    return int(time.time() * 1000)


_ON_CHANGE_MODES = frozenset({"events", "fields", "timeseries"})


@dataclass
class _TableBuffer:
    """单张实时表的内存最新截面状态。"""

    table: str
    mode: str = "snapshot"
    columns: List[str] = field(default_factory=list)
    rows_by_symbol: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    rows_list: List[Dict[str, Any]] = field(default_factory=list)
    symbol_index: Dict[str, List[int]] = field(default_factory=dict)
    source: Optional[str] = None
    ts: int = 0
    trade_date: Optional[str] = None

    @property
    def is_on_change(self) -> bool:
        return self.mode in _ON_CHANGE_MODES

    @property
    def row_count(self) -> int:
        return len(self.rows_list) if self.is_on_change else len(self.rows_by_symbol)


class SnapshotCache:
    """
    线程安全的多表实时快照内存缓存。
    按 symbol 原地覆盖最新截面，为 WebSocket 实时点查 (/snapshot) 与订阅广播 (/ws) 提供统一视图。
    """

    def __init__(self, tables: Optional[Sequence[str]] = None) -> None:
        self._lock = threading.RLock()
        self._buffers: Dict[str, _TableBuffer] = {}
        if tables:
            for table in tables:
                self.register_table(table)

    def register_table(self, table: str, *, mode: str = "snapshot") -> None:
        """注册受管表并初始化空缓冲（若已有数据则幂等保留并同步更新 mode）。"""
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                self._buffers[table] = _TableBuffer(table=table, mode=mode)
            else:
                buf.mode = mode

    def is_on_change(self, table: str) -> bool:
        """判断目标表是否为变更驱动推送模式（events / fields）。"""
        with self._lock:
            buf = self._buffers.get(table)
            return buf.is_on_change if buf is not None else False

    def has_table(self, table: str) -> bool:
        """检查目标表是否已在快照缓冲中注册。"""
        with self._lock:
            return table in self._buffers

    def list_tables(self) -> List[str]:
        """返回已注册的所有快照表 ID。"""
        with self._lock:
            return list(self._buffers.keys())

    def update(
        self,
        table: str,
        frames: Sequence[Any],
        *,
        source: str,
        ts: Optional[int] = None,
    ) -> int:
        """
        将一批标准化行情帧增量更新至指定表的最新内存截面。
        空列表不会抹除已有有效快照；更新时以帧自身的 ``to_dict()`` 键序作为权威列定义。
        """
        if not frames:
            return 0

        rows: List[Tuple[str, Dict[str, Any]]] = []
        columns: Optional[List[str]] = None
        for frame in frames:
            row = frame.to_dict()
            if columns is None:
                columns = list(row.keys())
            rows.append((frame.symbol, row))

        update_ts = ts if ts is not None else now_ms()
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                buf = _TableBuffer(table=table, columns=columns or [])
                self._buffers[table] = buf
            elif columns:
                buf.columns = columns

            for sym, row in rows:
                buf.rows_by_symbol[sym] = row
            buf.source = source
            buf.ts = update_ts
            return len(rows)

    def replace_rows(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Dict[str, Any]],
        *,
        source: str,
        ts: Optional[int] = None,
        mode: str = "events",
        trade_date: Optional[str] = None,
    ) -> int:
        """
        以全量行列表原子替换指定表（供 events / fields / timeseries 多行或复合主键表使用）。
        同时构建按 ``symbol`` 的倒排索引，兼容客户端订阅时的 ``symbols`` 过滤。
        """
        update_ts = ts if ts is not None else now_ms()
        copied_rows = [dict(r) for r in rows]
        sym_idx: Dict[str, List[int]] = {}
        for idx, row in enumerate(copied_rows):
            sym = row.get("symbol")
            if sym is not None:
                sym_str = str(sym)
                sym_idx.setdefault(sym_str, []).append(idx)

        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                buf = _TableBuffer(table=table, mode=mode)
                self._buffers[table] = buf
            elif buf.mode == "snapshot" and mode in _ON_CHANGE_MODES:
                buf.mode = mode

            if columns:
                buf.columns = list(columns)
            elif copied_rows:
                buf.columns = list(copied_rows[0].keys())
            buf.rows_list = copied_rows
            buf.symbol_index = sym_idx
            buf.rows_by_symbol.clear()
            buf.source = source
            buf.ts = update_ts
            buf.trade_date = trade_date
            return len(copied_rows)

    def clear_table(self, table: str) -> None:
        """清空指定表的数据与时间戳（保留表注册与列名结构，供跨日失效使用）。"""
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                return
            buf.rows_by_symbol.clear()
            buf.rows_list.clear()
            buf.symbol_index.clear()
            buf.source = None
            buf.ts = 0
            buf.trade_date = None

    def get_table_meta(self, table: str) -> Tuple[int, Optional[str], int]:
        """返回 ``(row_count, source, last_update_ts)``，表未注册时抛出 ``KeyError``。"""
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                raise KeyError(table)
            return buf.row_count, buf.source, buf.ts

    def get_table_trade_date(self, table: str) -> Optional[str]:
        """返回表最近一次替换写入的业务交易日（未设置或未注册时返回 None）。"""
        with self._lock:
            buf = self._buffers.get(table)
            return buf.trade_date if buf is not None else None

    def get_snapshot_rows(
        self,
        table: str,
        symbols: Optional[Sequence[str]] = None,
    ) -> Tuple[List[str], List[Dict[str, Any]], Optional[str], int]:
        """
        按可选标的过滤并返回 ``(columns, row_dicts, source, ts)``。
        指定 ``symbols`` 时按去重后的请求顺序提取匹配行，避免客户端重复代码导致行数虚增。
        """
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                raise KeyError(table)

            columns = list(buf.columns)
            if buf.is_on_change:
                if symbols:
                    unique_symbols = dict.fromkeys(symbols)
                    selected = [
                        dict(buf.rows_list[idx])
                        for s in unique_symbols
                        for idx in buf.symbol_index.get(s, ())
                    ]
                else:
                    selected = [dict(row) for row in buf.rows_list]
            else:
                if symbols:
                    unique_symbols = dict.fromkeys(symbols)
                    selected = [dict(buf.rows_by_symbol[s]) for s in unique_symbols if s in buf.rows_by_symbol]
                else:
                    selected = [dict(row) for row in buf.rows_by_symbol.values()]

            if not columns and selected:
                columns = list(selected[0].keys())
            return columns, selected, buf.source, buf.ts

    def format_snapshot_payload(
        self,
        table: str,
        *,
        symbols: Optional[Sequence[str]] = None,
        envelope_type: Optional[str] = None,
    ) -> Dict[str, Any]:
        """构造符合 CarrotQuant Realtime Protocol v1 的单表快照载荷（列头 + 二维矩阵）。"""
        columns, rows, source, ts = self.get_snapshot_rows(table, symbols=symbols)
        payload: Dict[str, Any] = {}
        if envelope_type is not None:
            payload["type"] = envelope_type
        payload.update(
            {
                "table": table,
                "source": source,
                "ts": ts,
                "count": len(rows),
                "columns": columns,
                "data": [[row.get(col) for col in columns] for row in rows],
            }
        )
        return payload

    def format_multi_snapshot_payload(
        self,
        tables: Sequence[str],
        *,
        symbols: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """构造符合 Protocol v1 的多表 ``results`` 分离快照载荷。"""
        results: Dict[str, Dict[str, Any]] = {}
        max_ts = 0
        for table in tables:
            item = self.format_snapshot_payload(table, symbols=symbols)
            results[table] = item
            if item["ts"] > max_ts:
                max_ts = item["ts"]
        return {
            "ts": max_ts or now_ms(),
            "results": results,
        }
