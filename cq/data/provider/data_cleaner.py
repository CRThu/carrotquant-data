import polars as pl
from datetime import datetime
from zoneinfo import ZoneInfo

from cq.data.utils.time_utils import DEFAULT_TIMEZONE

class DataCleaner:
    """
    数据清洗工具类，负责标准化时间、列名等数据清洗逻辑
    """

    @staticmethod
    def standardize(df: pl.DataFrame, time_col: str, time_fmt: str = None, 
                   source_tz: str = DEFAULT_TIMEZONE, display_tz: str = DEFAULT_TIMEZONE,
                   time_shift_hours: int = 0) -> pl.DataFrame:
        """
        标准化时间列，生成 timestamp (Int64) 和 datetime (String) 字段
        
        Args:
            df: 输入的 Polars DataFrame
            time_col: 原始时间列名 (支持 String / Date / naive Datetime / tz-aware Datetime / 整数 UTC 0 毫秒戳)
            time_fmt: 字符串时间解析格式 (例如 "%Y-%m-%d" 或 "%Y%m%d%H%M%S%.3f")
            source_tz: 原始数据的时区名称 (IANA 格式，默认 UTC；对整数 UTC 毫秒戳和 tz-aware Datetime 忽略)
            display_tz: 展示时区名称 (IANA 格式，默认 UTC)
            time_shift_hours: 时间偏移（小时），正数表示向后偏移，用于将00:00对齐到收盘时间（如15:00）；
                对整数 UTC 毫秒戳和 tz-aware Datetime 禁止非零偏移

        Returns:
            标准化后的 DataFrame，包含 timestamp 和 datetime 列
        """
        col_dtype = df.schema.get(time_col)
        is_int_ts = col_dtype is not None and col_dtype.is_integer()
        is_tz_aware = isinstance(col_dtype, pl.Datetime) and col_dtype.time_zone is not None
        if (is_int_ts or is_tz_aware) and time_shift_hours != 0:
            raise ValueError(
                "time_shift_hours is not supported when standardizing UTC integer or timezone-aware timestamp columns."
            )

        if df.is_empty():
            # 即使是空表，也要添加标准化的列
            # 检查是否存在 time_col
            if time_col in df.columns:
                # 添加 timestamp 和 datetime 列（即使为空）
                df = df.with_columns([
                    pl.lit(None).cast(pl.Int64).alias("timestamp"),
                    pl.lit(None).cast(pl.String).alias("datetime")
                ])
                
                # 按照规范，将核心列 [timestamp, datetime, symbol] 移动到最前面
                cols = list(df.columns)
                # 从后往前处理插入，确保最终顺序为 [symbol, datetime, timestamp, ...]
                for col in ["timestamp", "datetime", "symbol"]:
                    if col in cols:
                        cols.remove(col)
                        cols.insert(0, col)
                
                # 剔除原始的时间处理列 (如果它不是 symbol 或其他核心列)
                if time_col in cols and time_col not in ["timestamp", "datetime", "symbol"]:
                    cols.remove(time_col)
                        
                return df.select(cols)
            else:
                # 如果没有 time_col，直接返回
                return df
            
        # 1. 检测并转换 time_col 为带时区的 _temp_tz 列
        if is_int_ts:
            # 整数时间列按契约固定为 UTC 0 epoch 毫秒戳，禁止叠加墙钟偏移或当成本地时间重贴标签
            df = df.with_columns(
                pl.from_epoch(pl.col(time_col).cast(pl.Int64), time_unit="ms")
                .dt.replace_time_zone("UTC")
                .alias("_temp_tz")
            )
        elif is_tz_aware:
            # 已带时区的 Datetime 本身就是精确物理时间点，直接复用而不做 replace_time_zone 篡改
            df = df.with_columns(pl.col(time_col).alias("_temp_tz"))
        else:
            if col_dtype == pl.String:
                if time_fmt:
                    df = df.with_columns(pl.col(time_col).str.to_datetime(format=time_fmt))
                else:
                    df = df.with_columns(pl.col(time_col).str.to_datetime())
            elif col_dtype == pl.Date:
                df = df.with_columns(pl.col(time_col).cast(pl.Datetime))

            # 可选：时间偏移，用于将日期调整至收盘时间 (如 15:00)
            if time_shift_hours != 0:
                df = df.with_columns(pl.col(time_col) + pl.duration(hours=time_shift_hours))

            # 2. 标签化：将 naive datetime 视为 source_tz 的当地时间
            df = df.with_columns(
                pl.col(time_col).dt.replace_time_zone(source_tz).alias("_temp_tz")
            )
        
        # 3. 存物理戳：转换为 UTC 并获取毫秒戳
        df = df.with_columns(
            pl.col("_temp_tz")
            .dt.convert_time_zone("UTC")
            .dt.timestamp("ms")
            .alias("timestamp")
        )
        
        # 4. 转展示列：转换为 display_tz 并格式化为带时区偏移的字符串
        df = df.with_columns(
            pl.col("_temp_tz")
            .dt.convert_time_zone(display_tz)
            .dt.strftime("%Y-%m-%dT%H:%M:%S%.3f%:z")
            .alias("datetime")
        )
        
        # 5. 清理临时列
        df = df.drop("_temp_tz")
        
        # 6. 按照规范，将核心列 [timestamp, datetime, symbol] 移动到最前面
        cols = list(df.columns)
        # 从后往前处理插入，确保最终顺序为 [symbol, datetime, timestamp, ...]
        for col in ["timestamp", "datetime", "symbol"]:
            if col in cols:
                cols.remove(col)
                cols.insert(0, col)
        
        # 7. 剔除原始的时间处理列 (如果它不是 symbol 或其他核心列)
        if time_col in cols and time_col not in ["timestamp", "datetime", "symbol"]:
            cols.remove(time_col)
                
        return df.select(cols)