from typing import Optional

from .base import StorageManager
from .csv_storage import CSVStorage
from .parquet_storage import ParquetStorage

class StorageFactory:
    """存储工厂类，负责根据格式返回对应的存储引擎实例 (Simplifying dependencies)"""

    @staticmethod
    def get_storage(
        storage_format: str,
        data_dir: str,
        category: str = "timeseries",
        partition: str = None,
        format_suffix: Optional[bool] = True,
    ) -> StorageManager:
        """
        获取存储引擎。
        
        Args:
            storage_format: 存储格式 (如 "csv")
            data_dir: 数据存储根目录
            category: 数据类别 (TS 或 EV)
            partition: 分区粒度 ("year", "month", "none" 等)
            format_suffix: 表目录是否附加 .{format} 后缀 (离线默认 True，Living 无后缀目录为 False)
            
        Returns:
            StorageManager: 存储管理实例
        """
        if storage_format == "csv":
            return CSVStorage(data_dir=str(data_dir), category=category, format_suffix=format_suffix)
        elif storage_format == "parquet":
            return ParquetStorage(data_dir=str(data_dir), category=category, partition=partition, format_suffix=format_suffix)
        else:
            raise ValueError(f"Unsupported storage format: {storage_format}")
