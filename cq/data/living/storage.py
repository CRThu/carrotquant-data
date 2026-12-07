"""
cq/data/living/storage.py

Living 实时数据二级 Parquet 存储模块（复用离线 ParquetStorage / MetadataManager）。
- StreamStorage: 盘中按 (symbol, timestamp) 轻量去重缓冲，按 flush.chunk 写入
  year=YYYY/month=MM/day=DD/.staging，盘后按 flush.archive 及启动自愈时原子归档为 data.parquet；
- ScheduledStorage: events 每日以月度 Hive 分区 (year=YYYY/month=MM/data.parquet) 按 timestamp
  幂等覆盖落盘（落盘前剥离 trade_date，统一 timestamp + datetime）；fields 每日以平铺文件 (data.parquet) 全量覆盖最新截面。
"""

from __future__ import annotations

import asyncio
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.living.model import TableFetchResult
from cq.data.living.utils import trade_date_close_ts
from cq.data.storage.metadata import (
    load_metadata,
    parse_polars_schema,
    refresh_metadata_from_storage,
    save_metadata,
)
from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.utils.time_utils import align_to_day_end, local_day_to_utc_ymds, parse_date_to_ts, ts_to_iso

SCHEDULED_CATEGORIES = frozenset({"events", "fields", "timeseries"})


class StreamStorage:
    """
    实时流二级 Parquet 存储控制器（面向 streams）。
    - 入队前按 (symbol, timestamp) 做轻量去重；
    - 盘中微批刷入 day=DD/.staging；
    - 盘后或启动自愈时复用 ParquetStorage.finalize 合并为 day=DD/data.parquet。
    """

    def __init__(
        self,
        table: str,
        storage_dir: str | Path,
        *,
        timezone: str,
        compression_level: int = 7,
        attrs: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.table = table
        self.data_dir = Path(storage_dir)
        self.tz_name = timezone
        self._attrs: Optional[Dict[str, Any]] = dict(attrs) if attrs else None
        self._storage = ParquetStorage(
            data_dir=str(self.data_dir),
            category="timeseries",
            partition="day",
            compression_level=compression_level,
            format_suffix=False,
        )
        self._lock = threading.Lock()
        self._async_lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._buffer: List[Dict[str, Any]] = []
        self._last_ts_by_symbol: Dict[str, int] = {}
        self._schema_dict: Dict[str, str] = {}

    def _get_io_lock(self) -> asyncio.Lock:
        """获取绑定到当前运行事件循环的异步互斥锁，序列化刷盘与归档。"""
        loop = asyncio.get_running_loop()
        if self._async_lock is None or self._lock_loop is not loop:
            self._async_lock = asyncio.Lock()
            self._lock_loop = loop
        return self._async_lock

    def append(self, frames: Sequence[Any]) -> int:
        """
        将采集到的行情帧增量追加到微批缓冲区，按 (symbol, timestamp) 过滤未更新或时间倒退帧。
        返回实际入队的帧数。
        """
        if not frames:
            return 0

        added = 0
        with self._lock:
            for frame in frames:
                last_ts = self._last_ts_by_symbol.get(frame.symbol)
                if last_ts is not None and frame.timestamp <= last_ts:
                    continue
                self._last_ts_by_symbol[frame.symbol] = frame.timestamp
                self._buffer.append(frame.to_dict())
                added += 1
        return added

    def pending_count(self) -> int:
        """返回当前内存中尚未刷盘的缓冲帧数。"""
        with self._lock:
            return len(self._buffer)

    def _utc_day_dirs_for_trade_date(self, target_date: str) -> List[Path]:
        """将市场本地交易日映射到对应 UTC 0 的物理日目录列表（同日 1 个，跨 UTC 零点 2 个）。"""
        ymds = local_day_to_utc_ymds(target_date, source_tz=self.tz_name)
        table_dir = self.data_dir / self.table
        return [
            table_dir / f"year={y}" / f"month={m:02d}" / f"day={d:02d}"
            for y, m, d in ymds
        ]

    def has_staged_data(self, target_date: Optional[str] = None) -> bool:
        """检查磁盘上是否存在尚未归档的 .staging 分片。"""
        table_dir = self.data_dir / self.table
        if not table_dir.exists():
            return False

        if target_date is not None:
            for day_dir in self._utc_day_dirs_for_trade_date(target_date):
                stage_dir = day_dir / ".staging"
                if stage_dir.is_dir() and any(stage_dir.glob("*.parquet")):
                    return True
            return False

        return any(sd.is_dir() and any(sd.glob("*.parquet")) for sd in table_dir.glob("**/.staging"))

    def _write_chunk_sync(self, batch: List[Dict[str, Any]]) -> Dict[str, str]:
        df = pl.DataFrame(batch, infer_schema_length=None)
        self._storage.write_series(self.table, df, mode="append")
        return {k: str(v) for k, v in df.schema.items()}

    async def _flush_chunk_unlocked(self) -> int:
        with self._lock:
            if not self._buffer:
                return 0
            batch = self._buffer
            self._buffer = []

        try:
            schema_dict = await asyncio.to_thread(self._write_chunk_sync, batch)
        except Exception:
            with self._lock:
                self._buffer = batch + self._buffer
            raise

        self._schema_dict = schema_dict
        logger.debug(f"[Living:Storage:{self.table}] 微批刷盘 {len(batch)} 条至 .staging")
        return len(batch)

    async def flush_chunk(self) -> int:
        """将当前内存微批缓冲刷盘至 .staging 目录；失败时无损回退缓冲区。"""
        async with self._get_io_lock():
            return await self._flush_chunk_unlocked()

    def _build_staging_filter(self, target_date: Optional[str]) -> Optional[Callable[[Path], bool]]:
        if target_date is None:
            return None
        expected_parents = set(self._utc_day_dirs_for_trade_date(target_date))
        return lambda sd: sd.parent in expected_parents

    def _archive_sync(self, staging_filter: Optional[Callable[[Path], bool]]) -> None:
        self._storage.finalize(self.table, mode="append", staging_filter=staging_filter)
        refresh_metadata_from_storage(
            self.data_dir,
            self.table,
            "parquet",
            self._storage,
            category="timeseries",
            schema_dict_hint=self._schema_dict,
            tz_name=self.tz_name,
            format_suffix=False,
            provider="living",
            attrs=self._attrs,
        )

    async def _archive_unlocked(self, target_date: Optional[str], *, flush_first: bool) -> bool:
        if flush_first:
            await self._flush_chunk_unlocked()

        if not self.has_staged_data(target_date=target_date):
            return False

        staging_filter = self._build_staging_filter(target_date)
        await asyncio.to_thread(self._archive_sync, staging_filter)
        logger.info(
            f"[Living:Storage:{self.table}] 归档完成 (date={target_date or 'pending-all'})"
        )
        return True

    async def archive(self, target_date: Optional[str] = None, *, flush_first: bool = True) -> bool:
        """
        将指定日期（或全部遗留）的 .staging 分片流式归档为 data.parquet 并更新 metadata.json。
        返回是否实际执行了归档。
        """
        async with self._get_io_lock():
            return await self._archive_unlocked(target_date, flush_first=flush_first)

    async def heal_pending(self) -> bool:
        """启动自愈：将历史遗留或异常退出未归档的 .staging 分片自动合并落盘。"""
        async with self._get_io_lock():
            if not self.has_staged_data(target_date=None):
                return False
            logger.info(f"[Living:Storage:{self.table}] 检测到未归档 .staging 分片，执行启动自动自愈...")
            return await self._archive_unlocked(None, flush_first=False)


class ScheduledStorage:
    """
    定时表（events / fields）Parquet 存储适配器：
    - events: 按 year=YYYY/month=MM/data.parquet 月度 Hive 分区并以 timestamp 幂等覆盖累积历史（不落盘 trade_date）；
    - fields: 不设时间分区，直接平铺覆盖写入 {table}/data.parquet，仅保留最新全量截面。
    """

    def __init__(
        self,
        storage_dir: str | Path,
        *,
        timezone: Optional[str] = None,
        compression_level: int = 7,
        table_attrs: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> None:
        self.data_dir = Path(storage_dir)
        self.tz_name: Optional[str] = timezone
        self._compression_level = compression_level
        self._table_attrs: Dict[str, Dict[str, Any]] = {
            k: dict(v) for k, v in (table_attrs or {}).items() if v
        }
        self._storages: Dict[tuple[str, str, str], ParquetStorage] = {}

    def _resolve_attrs(self, table: str) -> Optional[Dict[str, Any]]:
        raw = self._table_attrs.get(table)
        return dict(raw) if raw else None

    @staticmethod
    def _extract_table_freq(table: str, attrs: Optional[Dict[str, Any]] = None) -> str:
        """从表属性或表名契约提取频次标识（如 1d/1m/5m/tick）。"""
        if attrs and attrs.get("freq"):
            return str(attrs["freq"]).strip().lower()
        parts = [p.strip().lower() for p in (table or "").split(".") if p.strip()]
        for token in parts:
            if token in ("1d", "1w", "1m", "5m", "15m", "30m", "60m", "tick"):
                return token
        return ""

    def _resolve_partition(self, table: str, kind: str) -> str:
        """按表类别与频次解析落盘分区粒度（对齐 offline：1m/5m/tick 用 month，1d 用 year）。"""
        if kind == "fields":
            return "none"
        if kind == "timeseries":
            freq = self._extract_table_freq(table, self._resolve_attrs(table))
            return "month" if freq in ("1m", "5m", "tick") else "year"
        return "month"

    def _get_storage(
        self,
        tz_name: str,
        category: str = "events",
        *,
        partition: Optional[str] = None,
    ) -> ParquetStorage:
        resolved_partition = partition or ("year" if category == "timeseries" else "month")
        key = (tz_name, category, resolved_partition)
        storage = self._storages.get(key)
        if storage is None:
            layout = "flat" if resolved_partition == "none" else "hive"
            storage = ParquetStorage(
                data_dir=str(self.data_dir),
                category=category,
                partition=resolved_partition,
                layout=layout,
                compression_level=self._compression_level,
                format_suffix=False,
            )
            self._storages[key] = storage
        return storage

    @staticmethod
    def _build_schema_overrides(result: TableFetchResult) -> Optional[Dict[str, pl.DataType]]:
        return parse_polars_schema(result.schema) or None

    @staticmethod
    def _resolve_sort_keys(cols: Sequence[str] | set[str], kind: str) -> Optional[List[str]]:
        col_set = set(cols)
        if kind == "timeseries":
            ts_keys = [c for c in ("symbol", "timestamp") if c in col_set]
            if ts_keys:
                return ts_keys
        if kind == "fields":
            board_keys = [c for c in ("board_code", "symbol") if c in col_set]
            if board_keys:
                return board_keys
        ts_keys = [c for c in ("timestamp", "symbol") if c in col_set]
        if ts_keys:
            return ts_keys
        return None

    def _finalize_and_cleanup(
        self,
        storage: ParquetStorage,
        table: str,
        df: pl.DataFrame,
        *,
        kind: str,
        mode: str,
        sort_keys: Optional[List[str]],
        dedup_keys: Optional[List[str]],
    ) -> None:
        """写入并原子收敛单次定时表数据；失败时清理本次遗留的未提交 .staging 分片。"""
        if mode == "overwrite":
            storage.cleanup(table)
        try:
            if kind == "timeseries":
                storage.write_series(table, df, mode=mode)
            else:
                storage.write_event(table, df, mode=mode, sort_keys=sort_keys)
            storage.finalize(
                table,
                mode=mode,
                sort_keys=sort_keys,
                dedup_keys=dedup_keys,
            )
        except Exception:
            storage.cleanup(table)
            raise

    def _save_sync(self, table: str, result: TableFetchResult, *, kind: str, tz_name: str) -> int:
        schema_overrides = self._build_schema_overrides(result)
        df = pl.DataFrame(result.rows, schema_overrides=schema_overrides, infer_schema_length=None)
        partition: Optional[str] = self._resolve_partition(table, kind)
        if kind == "fields":
            # fields 仅保留最新全量维度映射：剥离时间轴与 trade_date 列，启用平铺模式 overwrite 替换 data.parquet
            drop_cols = [c for c in ("timestamp", "datetime", "trade_date") if c in df.columns]
            if drop_cols:
                df = df.drop(drop_cols)
            mode = "overwrite"
            dedup_keys: Optional[List[str]] = None
        else:
            trade_date = (result.trade_date or "").strip()
            if not trade_date and "trade_date" in df.columns and not df.is_empty():
                raw_td = df["trade_date"][0]
                if raw_td is not None:
                    trade_date = str(raw_td).strip()[:10]
            if not trade_date:
                trade_date = datetime.now(ZoneInfo(tz_name)).strftime("%Y-%m-%d")

            if "trade_date" in df.columns and df["trade_date"].null_count() > 0:
                df = df.with_columns(pl.col("trade_date").cast(pl.String).fill_null(trade_date))

            if "timestamp" not in df.columns:
                if "trade_date" in df.columns and not df.is_empty():
                    unique_tds = [str(v)[:10] for v in df["trade_date"].unique().to_list() if v is not None]
                    ts_map = {td: trade_date_close_ts(td, tz_name) for td in unique_tds}
                    df = df.with_columns(
                        pl.col("trade_date")
                        .cast(pl.String)
                        .str.slice(0, 10)
                        .replace_strict(ts_map, default=trade_date_close_ts(trade_date, tz_name), return_dtype=pl.Int64)
                        .alias("timestamp")
                    )
                else:
                    ts = trade_date_close_ts(trade_date, tz_name)
                    df = df.with_columns(pl.lit(ts, dtype=pl.Int64).alias("timestamp"))
            if "datetime" not in df.columns:
                df = df.with_columns(
                    pl.col("timestamp").map_elements(
                        lambda v: ts_to_iso(int(v), display_tz=tz_name),
                        return_dtype=pl.String,
                    ).alias("datetime")
                )
            # 统一与离线表 Schema 对齐：生成 timestamp + datetime 后剥离原始 trade_date 列
            if "trade_date" in df.columns:
                df = df.drop("trade_date")
            if result.overwrite:
                mode = "overwrite"
                dedup_keys = None
                partition = "none"
            else:
                mode = "append"
                dedup_keys = ["symbol", "timestamp"] if kind == "timeseries" else ["timestamp"]

        sort_keys = self._resolve_sort_keys(df.columns, kind)
        storage = self._get_storage(tz_name, category=kind, partition=partition)
        self._finalize_and_cleanup(
            storage,
            table,
            df,
            kind=kind,
            mode=mode,
            sort_keys=sort_keys,
            dedup_keys=dedup_keys,
        )
        refresh_metadata_from_storage(
            self.data_dir,
            table,
            "parquet",
            storage,
            category=kind,
            df_hint=df,
            tz_name=tz_name,
            format_suffix=False,
            provider="living",
            attrs=self._resolve_attrs(table),
        )
        if kind == "events" and trade_date:
            self.mark_events_synced(table, trade_date)
        return len(df)

    def mark_events_synced(self, table: str, trade_date: str) -> None:
        """在 metadata.json['statistics'] 中记录已确认同步的截止交易日（用于无事件日冷启动判重）。"""
        td = (trade_date or "").strip()
        if not td:
            return
        meta = load_metadata(self.data_dir, table, "parquet", format_suffix=False)
        if not isinstance(meta, dict) or not meta:
            return
        stats = meta.setdefault("statistics", {})
        prev = str(stats.get("synced_trade_date") or "").strip()
        if td > prev:
            stats["synced_trade_date"] = td
            save_metadata(self.data_dir, table, "parquet", meta, format_suffix=False)

    async def save_result(
        self,
        table: str,
        result: TableFetchResult,
        *,
        kind: str = "events",
        tz_name: Optional[str] = None,
    ) -> int:
        """将定时表最新拉取结果归档至 Parquet，返回写入行数。"""
        if kind not in SCHEDULED_CATEGORIES:
            raise ValueError(f"kind 必须是 'events'、'fields' 或 'timeseries'，收到: {kind!r}")
        if not result.rows:
            return 0
        target_tz = tz_name or self.tz_name
        if not target_tz:
            raise ValueError("tz_name is required when ScheduledStorage has no default timezone")
        count = await asyncio.to_thread(
            self._save_sync,
            table,
            result,
            kind=kind,
            tz_name=target_tz,
        )
        resolved_part = "none" if (kind == "fields" or result.overwrite) else self._resolve_partition(table, kind)
        if resolved_part == "none":
            layout_desc = "平铺覆盖 Parquet"
        elif kind == "timeseries":
            layout_desc = "月度时序 Parquet" if resolved_part == "month" else "年度时序 Parquet"
        else:
            layout_desc = "月度 Parquet"
        logger.info(f"[Living:Storage:{table}] 已归档 {count} 行至{layout_desc}")
        return count

    async def heal_pending(
        self,
        table: str,
        *,
        kind: str = "events",
        tz_name: Optional[str] = None,
    ) -> bool:
        """启动自愈：若指定定时表存在未清理的 .staging 分片，自动收敛落盘。"""
        if kind not in SCHEDULED_CATEGORIES:
            raise ValueError(f"kind 必须是 'events'、'fields' 或 'timeseries'，收到: {kind!r}")
        table_dir = self.data_dir / table
        if not table_dir.exists():
            return False
        staging_files = sorted(
            (p for sd in table_dir.glob("**/.staging") if sd.is_dir() for p in sd.glob("*.parquet")),
            key=lambda p: p.name,
        )
        if not staging_files:
            return False

        target_tz = tz_name or self.tz_name
        if not target_tz:
            raise ValueError("tz_name is required when ScheduledStorage has no default timezone")
        has_flat_staging = any((table_dir / ".staging").glob("*.parquet"))
        partition = "none" if (kind == "fields" or has_flat_staging) else self._resolve_partition(table, kind)
        storage = self._get_storage(target_tz, category=kind, partition=partition)

        def _finalize() -> None:
            df_hint: Optional[pl.DataFrame] = None
            if kind == "fields":
                # fields 采用全量覆盖：仅取最新一份分片并剥离旧时间列，迁移收敛至平铺 data.parquet
                latest_df = pl.read_parquet(staging_files[-1])
                drop_cols = [c for c in ("timestamp", "datetime", "trade_date") if c in latest_df.columns]
                if drop_cols:
                    latest_df = latest_df.drop(drop_cols)
                sort_keys = self._resolve_sort_keys(latest_df.columns, "fields")
                self._finalize_and_cleanup(
                    storage,
                    table,
                    latest_df,
                    kind="fields",
                    mode="overwrite",
                    sort_keys=sort_keys,
                    dedup_keys=None,
                )
                df_hint = latest_df
            else:
                cols = pl.scan_parquet(staging_files[0]).collect_schema().names()
                sort_keys = self._resolve_sort_keys(cols, kind)
                mode = "overwrite" if has_flat_staging else "append"
                dedup_keys = None if has_flat_staging else (["symbol", "timestamp"] if kind == "timeseries" else ["timestamp"])
                storage.finalize(
                    table,
                    mode=mode,
                    sort_keys=sort_keys,
                    dedup_keys=dedup_keys,
                )
            refresh_metadata_from_storage(
                self.data_dir,
                table,
                "parquet",
                storage,
                category=kind,
                df_hint=df_hint,
                tz_name=target_tz,
                format_suffix=False,
                provider="living",
                attrs=self._resolve_attrs(table),
            )

        await asyncio.to_thread(_finalize)
        logger.info(f"[Living:Storage:{table}] 已自愈归档遗留 .staging 分片")
        return True

    def load_fields_snapshot(
        self,
        table: str,
    ) -> Optional[Tuple[List[str], List[Dict[str, Any]], Optional[str], str]]:
        """从 fields 平铺 Parquet 与 metadata.json 恢复最新截面与更新时间。"""
        data_file = self.data_dir / table / "data.parquet"
        if not data_file.is_file():
            return None

        try:
            df = pl.read_parquet(data_file)
        except Exception as exc:
            logger.warning(f"[Living:Storage:{table}] 读取 fields Parquet 恢复缓存失败: {exc}")
            return None

        if df.is_empty():
            return None

        meta = load_metadata(self.data_dir, table, "parquet", format_suffix=False)
        updated_at: Optional[str] = None
        source = "parquet"
        if meta:
            stats = meta.get("statistics")
            if isinstance(stats, dict):
                raw_upd = stats.get("updated_at")
                if isinstance(raw_upd, str) and raw_upd.strip():
                    updated_at = raw_upd.strip()
            raw_provider = meta.get("provider")
            if isinstance(raw_provider, str) and raw_provider.strip():
                source = raw_provider.strip()

        return list(df.columns), df.to_dicts(), updated_at, source

    def has_events_trade_date(self, table: str, trade_date: str) -> bool:
        """检查 events（平铺 data.parquet 或月度分区）中是否已覆盖指定交易日（含无事件日）。"""
        td = (trade_date or "").strip()
        if len(td) < 7:
            return False

        # 优先采信 metadata.json 记录的已同步截止交易日，避免无事件日及跨月尚无新分区文件时重复扫描
        meta = load_metadata(self.data_dir, table, "parquet", format_suffix=False)
        stats = meta.get("statistics") if isinstance(meta, dict) else None
        if isinstance(stats, dict):
            synced_td = str(stats.get("synced_trade_date") or "").strip()
            if synced_td >= td:
                return True

        tz_name = (meta.get("timezone") if isinstance(meta, dict) else None) or self.tz_name or "UTC"
        table_dir = self.data_dir / table
        flat_file = table_dir / "data.parquet"
        if flat_file.is_file():
            candidate_files = [flat_file]
        else:
            ym_pairs = list(dict.fromkeys((y, m) for y, m, _ in local_day_to_utc_ymds(td, source_tz=tz_name)))
            candidate_files = [
                p
                for y, m in ym_pairs
                if (p := table_dir / f"year={y}" / f"month={m:02d}" / "data.parquet").is_file()
            ]
        if not candidate_files:
            return False

        try:
            start_ts = parse_date_to_ts(td, source_tz=tz_name)
            end_ts = align_to_day_end(start_ts, display_tz=tz_name)
            for data_file in candidate_files:
                lf = pl.scan_parquet(data_file)
                schema_names = set(lf.collect_schema().names())
                if "timestamp" not in schema_names:
                    continue
                matched = lf.filter(pl.col("timestamp").is_between(start_ts, end_ts)).limit(1).collect()
                if not matched.is_empty():
                    return True
            return False
        except Exception as exc:
            logger.warning(f"[Living:Storage:{table}] 检查 events 交易日 {td} 归档失败: {exc}")
            return False
