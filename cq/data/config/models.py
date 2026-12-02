"""
cq/data/config/models.py

离线模块强类型配置模型体系 (Pydantic v2)。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field, field_validator, model_validator

from cq.data.config.loader import rebase_path, unwrap_config_section


class OfflineStorageConfig(BaseModel):
    """离线主存储配置（唯一可读写数据根目录）"""

    dir: str = Field(default="data/offline", description="离线主数据存储根目录")


class OfflineLogConfig(BaseModel):
    """离线日志配置"""

    dir: str = Field(default="logs/offline", description="日志输出目录")
    level: str = Field(default="INFO", description="日志输出级别")

    @field_validator("level")
    @classmethod
    def normalize_level(cls, value: str) -> str:
        cleaned = str(value).strip().upper()
        return cleaned or "INFO"


class OfflineConfig(BaseModel):
    """离线配置顶层模型（与 LivingConfig 对称）"""

    root: str = Field(default=".", description="相对路径解析基准根目录")
    storage: OfflineStorageConfig = Field(default_factory=OfflineStorageConfig)
    log: OfflineLogConfig = Field(default_factory=OfflineLogConfig)
    providers: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="各数据源驱动连接、限流与重试参数配置",
    )
    plugins: List[str] = Field(
        default_factory=list,
        description="外部自定义 Provider Python 模块名或 .py 文件路径列表",
    )
    mounts: List[str] = Field(
        default_factory=list,
        description="额外只读挂载的外部标准化数据根目录列表",
    )

    @field_validator("root")
    @classmethod
    def normalize_root(cls, value: Optional[str]) -> str:
        if value is None:
            return "."
        cleaned = str(value).strip()
        return cleaned or "."

    @model_validator(mode="before")
    @classmethod
    def unwrap_and_normalize(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        payload = unwrap_config_section(data, "offline")

        # 兼容扁平写法 (data_dir / log_dir / log_level) 自动归位到结构化节点
        if "data_dir" in payload:
            storage = dict(payload.get("storage") or {})
            storage.setdefault("dir", str(payload.pop("data_dir")))
            payload["storage"] = storage
        if "log_dir" in payload or "log_level" in payload:
            log = dict(payload.get("log") or {})
            if "log_dir" in payload:
                log.setdefault("dir", str(payload.pop("log_dir")))
            if "log_level" in payload:
                log.setdefault("level", str(payload.pop("log_level")))
            payload["log"] = log
        return payload

    @model_validator(mode="after")
    def resolve_paths(self) -> "OfflineConfig":
        if self.root != ".":
            self.apply_root(self.root)
        return self

    def apply_root(self, root_dir: Union[str, Path]) -> "OfflineConfig":
        """将 root 及所有相对路径统一基于 root_dir 解析；绝对路径保持不变。"""
        cleaned = str(root_dir).strip() or "."
        self.root = cleaned
        if cleaned == ".":
            return self

        self.storage.dir = rebase_path(self.storage.dir, cleaned, "data/offline") or self.storage.dir
        self.log.dir = rebase_path(self.log.dir, cleaned, "logs/offline") or self.log.dir
        self.mounts = [rebase_path(m, cleaned) or m for m in self.mounts]
        rebased_plugins: List[str] = []
        for plugin in self.plugins:
            if plugin.endswith(".py") or "/" in plugin or "\\" in plugin:
                rebased_plugins.append(rebase_path(plugin, cleaned) or plugin)
            else:
                rebased_plugins.append(plugin)
        self.plugins = rebased_plugins
        return self
