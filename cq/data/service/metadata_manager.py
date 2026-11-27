from pathlib import Path

from cq.data.config.settings import settings
from cq.data.storage.metadata import get_metadata_path, load_metadata, save_metadata


class MetadataManager:
    """元数据 IO 管理类，负责 metadata.json 的读取和原子化保存 (包含 version: 1 版本控制)"""

    def __init__(self, data_dir: str = None):
        target_dir = data_dir or settings.data_dir
        self.data_dir = Path(target_dir)

    def _get_metadata_path(self, table_id: str, format: str) -> Path:
        """元数据路径：data_dir/{format}/{table_id}/metadata.json"""
        return get_metadata_path(self.data_dir, table_id, format)

    def load(self, table_id: str, format: str) -> dict:
        """加载元数据，若不存在则返回全空结构，自动补齐 version 默认版本号"""
        return load_metadata(self.data_dir, table_id, format)

    def save(self, table_id: str, format: str, metadata: dict):
        """原子化保存：先写 .tmp，再 replace 到主路径 (自动注入 version: 1)"""
        save_metadata(self.data_dir, table_id, format, metadata)
