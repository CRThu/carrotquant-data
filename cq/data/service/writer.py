"""
cqdata/service/writer.py

数据写入与导入服务模块。
负责将外部 DataFrame 标准化并落地至本地存储 (Parquet / CSV)，
并原子化创建或更新 metadata.json 元数据。
"""

import time
from pathlib import Path
from typing import List, Optional, Union, Dict, Any
from zoneinfo import ZoneInfo
import polars as pl
from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.config import settings
from cq.data.service.metadata_manager import MetadataManager
from cq.data.storage.metadata import _UNSET, detect_parquet_layout, refresh_metadata_from_storage, resolve_table_dir, resolve_write_timezone
from cq.data.storage.storage_factory import StorageFactory
from cq.data.utils.time_utils import DEFAULT_TIMEZONE
from cq.data.provider.base import VALID_CATEGORIES
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.provider_manager import ProviderManager


class DataWriter:
    """
    数据写入核心服务类
    负责外部数据集的验证、标准化、持久化落盘与元数据盖章
    """

    def __init__(self, data_dir: Optional[Union[str, Path]] = None):
        """
        初始化 DataWriter
        
        Args:
            data_dir: 自定义数据存储根目录，未指定时使用全局 settings.offline.storage.dir
        """
        self.data_dir = Path(data_dir) if data_dir else Path(settings.offline.storage.dir)
        self.meta_mgr = MetadataManager(str(self.data_dir))

    def _resolve_write_timezone(
        self,
        table_id: str,
        formats: List[str],
        explicit_tz: Optional[str],
        *,
        category: str = "timeseries",
    ) -> str:
        """收集既有 metadata 与注册表规格后委派给 resolve_write_timezone (SSOT)。"""
        existing_meta: Optional[Dict[str, Any]] = None
        for fmt in formats:
            loaded = self.meta_mgr.load(table_id, fmt)
            if isinstance(loaded, dict) and isinstance(loaded.get("timezone"), str) and loaded["timezone"].strip():
                existing_meta = loaded
                break
        spec = ProviderManager.get_table_spec(table_id)
        return resolve_write_timezone(
            table_id,
            category,
            explicit_tz=explicit_tz,
            existing_metadata=existing_meta,
            spec_timezone=spec.timezone if spec is not None else None,
        )

    def _normalize_dataframe(
        self,
        df: pl.DataFrame,
        category: str = "timeseries",
        tz: str = DEFAULT_TIMEZONE,
    ) -> tuple[pl.DataFrame, str]:
        """
        验证并标准化 DataFrame 的时间与主键列。
        
        策略 (TS 默认 & 显式契约):
        - 默认 category 为 'timeseries'，要求提供 symbol 和时间列 (timestamp/date/datetime/trade_date)；
        - 时变事件表需声明 category='events'；
        - 无时间列的非时变静态平铺表需声明 category='fields'。
        """
        if not isinstance(df, pl.DataFrame):
            raise TypeError(f"Expected polars.DataFrame, got {type(df).__name__}")

        resolved_category = category.lower() if isinstance(category, str) else "timeseries"
        if resolved_category not in VALID_CATEGORIES:
            raise ValueError(f"Invalid category: '{category}'. Must be 'timeseries', 'events', or 'fields'.")

        if df.is_empty():
            return df, resolved_category

        result_df = df

        # 1. 常用主键/时间别名自动规范化 (code/ticker -> symbol, trade_date -> date, time -> datetime)
        cols_lower_map = {c.lower(): c for c in result_df.columns}
        if "symbol" not in result_df.columns:
            if "code" in cols_lower_map:
                result_df = result_df.rename({cols_lower_map["code"]: "symbol"})
            elif "ticker" in cols_lower_map:
                result_df = result_df.rename({cols_lower_map["ticker"]: "symbol"})

        if "timestamp" not in result_df.columns and "date" not in result_df.columns and "datetime" not in result_df.columns:
            if "trade_date" in cols_lower_map:
                result_df = result_df.rename({cols_lower_map["trade_date"]: "date"})
            elif "time" in cols_lower_map:
                result_df = result_df.rename({cols_lower_map["time"]: "datetime"})

        # 2. 如果缺少 timestamp 但有 date 或 datetime，进行标准化
        if "timestamp" not in result_df.columns:
            if "date" in result_df.columns:
                result_df = DataCleaner.standardize(result_df, time_col="date", source_tz=tz, display_tz=tz)
            elif "datetime" in result_df.columns:
                result_df = DataCleaner.standardize(result_df, time_col="datetime", source_tz=tz, display_tz=tz)

        # 3. 如果已有 timestamp 但缺少 datetime，补齐 datetime
        if "timestamp" in result_df.columns and "datetime" not in result_df.columns:
            if result_df.schema["timestamp"] != pl.Int64:
                result_df = result_df.with_columns(pl.col("timestamp").cast(pl.Int64))

            result_df = result_df.with_columns(
                pl.from_epoch(pl.col("timestamp"), time_unit="ms")
                .dt.replace_time_zone("UTC")
                .dt.convert_time_zone(tz)
                .dt.strftime("%Y-%m-%dT%H:%M:%S%.3f%:z")
                .alias("datetime")
            )

        # 4. 时序表契约检查 (Fail-Fast)
        if resolved_category == "timeseries":
            if "symbol" not in result_df.columns:
                raise ValueError("TimeSeries table requires a 'symbol' column. For events/fields tables, pass category='events' or 'fields'.")
            if "timestamp" not in result_df.columns:
                raise ValueError("TimeSeries table requires a time column ('timestamp', 'date', or 'datetime'). For static flat tables, pass category='fields'.")

        # 5. 保证 symbol 为 String 类型
        if "symbol" in result_df.columns and result_df.schema["symbol"] != pl.String:
            result_df = result_df.with_columns(pl.col("symbol").cast(pl.String))

        # 6. 将主键列排在最前
        priority_cols = [c for c in ["symbol", "datetime", "timestamp"] if c in result_df.columns]
        other_cols = [c for c in result_df.columns if c not in priority_cols]
        result_df = result_df.select(priority_cols + other_cols)

        return result_df, resolved_category

    def write(
        self,
        table_id: str,
        df: pl.DataFrame,
        category: str = "timeseries",
        formats: Union[List[str], str] = "parquet",
        mode: str = "append",
        sort_keys: Optional[List[str]] = None,
        partition: Optional[str] = None,
        attrs: Optional[Dict[str, Any]] = None,
        tz: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        写入数据至指定的本地数据表
        
        Args:
            table_id: 表标识符 (如 'my_factor' 或 'crypto.kline.1d.binance')
            df: 要写入的 Polars DataFrame
            category: 数据集类别 ('timeseries' 或 'event')，默认为 'timeseries'
            formats: 存储格式 ('parquet', 'csv', 或 ['parquet', 'csv'])
            mode: 写入模式 ('append' 增量合并，'overwrite' 覆盖)
            sort_keys: 事件表排序键 (可选)
            partition: 分区策略 ('year', 'month', 'auto')
            
        Returns:
            Dict[str, Any]: 写入结果元信息
        """
        if not table_id or not isinstance(table_id, str):
            raise ValueError("table_id must be a non-empty string.")

        target_formats = [formats] if isinstance(formats, str) else list(formats)
        target_formats = [f.lower() for f in target_formats]

        for fmt in target_formats:
            if fmt not in ("parquet", "csv"):
                raise ValueError(f"Unsupported format: {fmt}. Must be 'parquet' or 'csv'.")

        if mode not in ("append", "overwrite"):
            raise ValueError(f"Invalid mode: {mode}. Must be 'append' or 'overwrite'.")

        resolved_tz = self._resolve_write_timezone(table_id, target_formats, tz, category=category)

        # 标准化 DataFrame
        normalized_df, resolved_category = self._normalize_dataframe(df, category, tz=resolved_tz)

        if normalized_df.is_empty():
            logger.warning(f"DataWriter: Attempting to write empty DataFrame to {table_id}. Skipping.")
            return {
                "table_id": table_id,
                "category": resolved_category,
                "formats": target_formats,
                "rows_written": 0,
                "status": "empty_skipped"
            }

        # 逐个格式落盘
        for fmt in target_formats:
            effective_partition = partition
            if fmt == "parquet" and (effective_partition is None or str(effective_partition).lower() == "auto"):
                old_meta = self.meta_mgr.load(table_id, "parquet")
                _, detected = detect_parquet_layout(
                    resolve_table_dir(self.data_dir, table_id, "parquet", format_suffix=True),
                    old_meta,
                )
                if detected in ("day", "month", "year"):
                    effective_partition = detected

            storage = StorageFactory.get_storage(
                storage_format=fmt,
                data_dir=str(self.data_dir),
                category=resolved_category,
                partition=effective_partition
            )

            if resolved_category in ("events", "fields"):
                storage.write_event(table_id, normalized_df, mode=mode, sort_keys=sort_keys)
            else:
                storage.write_series(table_id, normalized_df, mode=mode)

            # 单次写入后立即流式收敛落盘，保障外部 SDK/CLI 用户即写即读
            storage.finalize(table_id, mode=mode, sort_keys=sort_keys if resolved_category in ("events", "fields") else None)

            # 更新 metadata.json
            self._update_metadata(table_id, fmt, storage, normalized_df, resolved_category, attrs=attrs, tz_name=resolved_tz)

        logger.info(f"[+] Successfully written {len(normalized_df)} rows to table '{table_id}' ({target_formats}).")
        return {
            "table_id": table_id,
            "category": resolved_category,
            "formats": target_formats,
            "rows_written": len(normalized_df),
            "status": "success"
        }

    def _update_metadata(
        self,
        table_id: str,
        format: str,
        storage: Any,
        df: pl.DataFrame,
        category: str,
        attrs: Optional[Dict[str, Any]] = None,
        tz_name: Optional[str] = None,
    ):
        """物理巡检并原子化保存 metadata.json"""
        resolved_attrs: Any = _UNSET
        if attrs is not None:
            resolved_attrs = attrs
        else:
            spec = ProviderManager.get_table_spec(table_id)
            if spec is not None and spec.attrs:
                resolved_attrs = dict(spec.attrs)

        refresh_metadata_from_storage(
            self.data_dir,
            table_id,
            format,
            storage,
            category=category,
            df_hint=df,
            tz_name=tz_name,
            meta_mgr=self.meta_mgr,
            provider=None,
            attrs=resolved_attrs,
        )


def write(
    table_id: str,
    df: pl.DataFrame,
    category: str = "timeseries",
    formats: Union[List[str], str] = "parquet",
    mode: str = "append",
    sort_keys: Optional[List[str]] = None,
    partition: Optional[str] = None,
    data_dir: Optional[Union[str, Path]] = None,
    attrs: Optional[Dict[str, Any]] = None,
    tz: Optional[str] = None,
) -> Dict[str, Any]:
    """
    写入数据至指定数据表的快捷函数
    
    Args:
        table_id: 表标识符
        df: Polars DataFrame
        category: 数据集类别 ('timeseries' 或 'event')，默认为 'timeseries'
        formats: 存储格式 ('parquet', 'csv' 或 ['parquet', 'csv'])
        mode: 写入模式 ('append' 或 'overwrite')
        sort_keys: 事件表排序字段
        partition: 分区策略 ('year', 'month', 'auto')
        data_dir: 自定义数据存储根目录
        attrs: 可选数据集结构化属性字典
        tz: 可选表级市场时区 (如 'Asia/Shanghai', 'America/New_York', 'UTC')
    """

    writer = DataWriter(data_dir=data_dir)
    return writer.write(
        table_id=table_id,
        df=df,
        category=category,
        formats=formats,
        mode=mode,
        sort_keys=sort_keys,
        partition=partition,
        attrs=attrs,
        tz=tz,
    )
