"""
cq/data/living/storage/scheduled.py

Living 定时表（events / fields / timeseries）Parquet 存储适配器：
- 写入侧复用 ParquetStorage + refresh_metadata_from_storage（metadata.json 仍完整保留
  end_timestamp / end_datetime 供离线查询、DataReader 与 CLI 使用）；
- 水位侧仅读取 metadata.json 中的 synced_date（全部定时表统一），updated_at 仅作审计时间，
  不加载 Parquet 数据进内存；
- 启动自愈 heal_pending 负责收敛强杀遗留的 .staging 分片（不推进 synced_date）。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import polars as pl
from cq.data.living.model import TableFetchResult
from cq.data.logger import get_logger
from cq.data.storage.metadata import (
    load_metadata,
    parse_polars_schema,
    refresh_metadata_from_storage,
    save_metadata,
)
from cq.data.storage.parquet_storage import ParquetStorage

logger = get_logger(__name__)

SCHEDULED_CATEGORIES = frozenset({"events", "fields", "timeseries"})


class ScheduledStorage:
    """
    定时表（events / fields / timeseries）Parquet 存储适配器：
    - events: 默认按 year=YYYY/month=MM/data.parquet 月度 Hive 分区覆盖当日（overwrite=True 时平铺）；
    - timeseries: 1m/5m/tick 用月度分区，其余用年度分区；
    - fields: 平铺 data.parquet 全量覆盖。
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

    def _resolve_partition(self, table: str, kind: str) -> str:
        """按表类别与 attrs['freq'] 解析落盘分区粒度（严禁从 table_id 字符串推断）。"""
        if kind == "fields":
            return "none"
        if kind == "timeseries":
            attrs = self._resolve_attrs(table)
            raw_freq = attrs.get("freq") if attrs else None
            if not isinstance(raw_freq, str) or not raw_freq.strip():
                raise ValueError(
                    f"Timeseries table '{table}' 缺失 attrs['freq']，无法确定分区粒度（禁止从表名推断）。"
                )
            freq = raw_freq.strip().lower()
            return "month" if freq in ("1m", "5m", "tick") else "year"
        return "month"

    def _get_storage(
        self,
        tz_name: str,
        category: str = "events",
        *,
        partition: str,
    ) -> ParquetStorage:
        key = (tz_name, category, partition)
        storage = self._storages.get(key)
        if storage is None:
            layout = "flat" if partition == "none" else "hive"
            storage = ParquetStorage(
                data_dir=str(self.data_dir),
                category=category,
                partition=partition,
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

    def _save_sync(
        self,
        table: str,
        result: TableFetchResult,
        *,
        kind: str,
        tz_name: str,
        synced_date: Optional[str] = None,
    ) -> int:
        schema_overrides = self._build_schema_overrides(result)
        df = pl.DataFrame(result.rows, schema_overrides=schema_overrides, infer_schema_length=None)
        partition: Optional[str] = self._resolve_partition(table, kind)
        resolved_synced_date = ((synced_date if synced_date is not None else result.trade_date) or "").strip()[:10]
        if kind == "fields":
            # fields 仅保留最新全量维度映射：剥离时间轴与 trade_date 列，启用平铺模式 overwrite 替换 data.parquet
            drop_cols = [c for c in ("timestamp", "datetime", "trade_date") if c in df.columns]
            if drop_cols:
                df = df.drop(drop_cols)
            mode = "overwrite"
            dedup_keys: Optional[List[str]] = None
        else:
            # 纯持久化契约：events / timeseries 必须在采集源侧完成 DataCleaner 清洗，严禁存储层隐式兜底
            if "timestamp" not in df.columns or "datetime" not in df.columns:
                raise ValueError(
                    f"Table '{table}' ({kind}) requires pre-standardized 'timestamp' and 'datetime' columns."
                )
            if "trade_date" in df.columns:
                raise ValueError(
                    f"Table '{table}' ({kind}) must not contain raw 'trade_date' column; standardize at source first."
                )
            if df.schema["timestamp"] != pl.Int64:
                df = df.with_columns(pl.col("timestamp").cast(pl.Int64))
            lead_cols = [c for c in ("symbol", "datetime", "timestamp") if c in df.columns]
            if lead_cols:
                df = df.select(lead_cols + [c for c in df.columns if c not in lead_cols])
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
        if resolved_synced_date:
            self.mark_synced(
                table,
                resolved_synced_date,
                kind=kind,
                tz_name=tz_name,
            )
        return len(df)

    def mark_synced(
        self,
        table: str,
        trade_date: str,
        *,
        kind: Optional[str] = None,
        tz_name: Optional[str] = None,
        confirmed_at: Optional[str] = None,
    ) -> None:
        """
        在 metadata.json['statistics'] 中记录已确认同步的截止交易日（含合法空日）。
        - 自动归一化截断 YYYY-MM-DD 并校验形态；
        - 全新表尚无 metadata.json 时初始化最小合法元数据；
        - 若显式传入 confirmed_at，仅在晚于现有 updated_at 时单调推进。
        """
        td = (trade_date or "").strip()[:10]
        if len(td) != 10:
            return
        try:
            datetime.strptime(td, "%Y-%m-%d")
        except ValueError:
            logger.warning(f"[Living:Storage:{table}] 忽略非法 synced_date: {trade_date!r}")
            return

        meta = load_metadata(self.data_dir, table, "parquet", format_suffix=False)
        changed = False
        if not isinstance(meta, dict) or not meta:
            resolved_kind = kind if kind in SCHEDULED_CATEGORIES else "events"
            resolved_tz = tz_name or self.tz_name
            if not resolved_tz:
                logger.warning(
                    f"[Living:Storage:{table}] 缺少 metadata.json 且未提供时区，跳过持久化 synced_date={td}"
                )
                return
            meta_partition = self._resolve_partition(table, resolved_kind)
            meta = {
                "table_id": table,
                "provider": "living",
                "category": resolved_kind,
                "format": "parquet",
                "partition": meta_partition,
                "layout": "flat" if meta_partition == "none" else "hive",
                "timezone": resolved_tz,
                "schema": {},
                "statistics": {"total_rows": 0},
            }
            changed = True

        stats = meta.setdefault("statistics", {})
        prev = str(stats.get("synced_date") or "").strip()[:10]
        if td > prev:
            stats["synced_date"] = td
            changed = True
        if confirmed_at and str(confirmed_at).strip():
            ts_str = str(confirmed_at).strip()
            existing_str = str(stats.get("updated_at") or "").strip()
            should_update_ts = not existing_str
            if existing_str and existing_str != ts_str:
                try:
                    new_dt = datetime.fromisoformat(ts_str)
                    old_dt = datetime.fromisoformat(existing_str)
                except ValueError:
                    should_update_ts = ts_str > existing_str
                else:
                    if new_dt.tzinfo is None or old_dt.tzinfo is None:
                        tz_str = tz_name or str(meta.get("timezone") or "") or self.tz_name
                        if not tz_str:
                            raise ValueError(
                                f"Table '{table}' 缺少 timezone，无法比较无时区偏移的 confirmed_at ({ts_str!r})。"
                            )
                        effective_tz = ZoneInfo(tz_str)
                        new_dt = new_dt.replace(tzinfo=effective_tz) if new_dt.tzinfo is None else new_dt
                        old_dt = old_dt.replace(tzinfo=effective_tz) if old_dt.tzinfo is None else old_dt
                    should_update_ts = new_dt > old_dt
            if should_update_ts:
                stats["updated_at"] = ts_str
                changed = True
        if changed:
            save_metadata(self.data_dir, table, "parquet", meta, format_suffix=False)

    async def save_result(
        self,
        table: str,
        result: TableFetchResult,
        *,
        kind: str = "events",
        tz_name: Optional[str] = None,
        synced_date: Optional[str] = None,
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
            synced_date=synced_date,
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

    def read_watermark(
        self,
        table: str,
    ) -> Tuple[Optional[str], Optional[str], int, Optional[str]]:
        """
        仅读取 metadata.json 中的水位摘要，不扫描 Parquet：
        返回 ``(synced_date, updated_at, total_rows, provider)``。
        """
        raw = load_metadata(self.data_dir, table, "parquet", format_suffix=False)
        meta = raw if isinstance(raw, dict) else {}
        stats = meta.get("statistics") if isinstance(meta.get("statistics"), dict) else {}
        raw_synced_date = str(stats.get("synced_date")).strip()[:10] if stats.get("synced_date") else ""
        synced_date = raw_synced_date or None
        updated_at = str(stats.get("updated_at")).strip() if stats.get("updated_at") else None
        raw_rows = stats.get("total_rows")
        try:
            total_rows = max(0, int(raw_rows)) if raw_rows is not None else 0
        except (TypeError, ValueError):
            total_rows = 0
        source = str(meta.get("provider")).strip() if meta.get("provider") else None
        return synced_date, updated_at, total_rows, source
