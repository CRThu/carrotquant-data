"""
cq/data/living/cache.py

Living 实时流（streams）最新快照内存缓存与 CarrotQuant Realtime Protocol v1 序列化模块。
定时表（events / fields / timeseries）直接落盘 data/living Parquet，不常驻本缓存。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple


def now_ms() -> int:
    """返回当前 UTC 毫秒级时间戳。"""
    return int(time.time() * 1000)


@dataclass
class _TableBuffer:
    """单条实时流的内存最新截面状态。"""

    table: str
    columns: List[str] = field(default_factory=list)
    rows_by_symbol: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    source: Optional[str] = None
    ts: int = 0

    @property
    def row_count(self) -> int:
        return len(self.rows_by_symbol)


class SnapshotCache:
    """
    线程安全的多表实时快照内存缓存（仅服务 streams）。
    按 symbol 原地覆盖最新截面，为 WebSocket 实时点查 (snapshot 指令) 与增量广播 (/ws) 提供统一视图。
    """

    def __init__(self, tables: Optional[Sequence[str]] = None) -> None:
        self._lock = threading.RLock()
        self._buffers: Dict[str, _TableBuffer] = {}
        if tables:
            for table in tables:
                self.register_table(table)

    def register_table(self, table: str) -> None:
        """注册受管实时流并初始化空缓冲（若已注册则幂等保留）。"""
        with self._lock:
            if table not in self._buffers:
                self._buffers[table] = _TableBuffer(table=table)

    def has_table(self, table: str) -> bool:
        """检查目标流是否已在快照缓冲中注册。"""
        with self._lock:
            return table in self._buffers

    def list_tables(self) -> List[str]:
        """返回已注册的所有实时流表 ID。"""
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
        将一批标准化行情帧增量更新至指定流的最新内存截面。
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

    def get_table_meta(self, table: str) -> Tuple[int, Optional[str], int]:
        """返回 ``(row_count, source, last_update_ts)``，表未注册时抛出 ``KeyError``。"""
        with self._lock:
            buf = self._buffers.get(table)
            if buf is None:
                raise KeyError(table)
            return buf.row_count, buf.source, buf.ts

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
