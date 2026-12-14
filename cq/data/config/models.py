"""
cq/data/config/models.py

离线模块强类型配置模型体系 (Pydantic v2)。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field, field_validator, model_validator

from cq.data.config.loader import load_yaml_with_env, rebase_path, unwrap_config_section
from cq.data.logger import normalize_level_name


class OfflineSyncJobConfig(BaseModel):
    """声明式离线同步任务预设（可选，用于 cqdata sync 默认批量同步）"""

    table: str = Field(..., description="目标表 ID")
    formats: List[str] = Field(default_factory=lambda: ["parquet"], description="落盘格式列表")
    partition: Optional[str] = Field(default=None, description="Parquet 分区策略 (year / month / auto)")
    batch_size: Optional[int] = Field(default=None, ge=1, description="批处理大小")
    enabled: bool = Field(default=True, description="是否启用该同步任务")


class OfflineStorageConfig(BaseModel):
    """离线主存储配置（唯一可读写数据根目录）"""

    dir: str = Field(default="data/offline", description="离线主数据存储根目录")


class LogsConfig(BaseModel):
    """全局统一日志配置（Offline 与 Living 共享 SSOT）。"""

    dir: str = Field(default="logs", description="统一日志输出根目录")
    level: str = Field(default="INFO", description="日志输出级别")
    console: bool = Field(default=True, description="是否输出到控制台")
    file: bool = Field(default=True, description="是否写入日志文件")
    max_size_mb: int = Field(default=50, ge=0, description="单日志文件大小上限 (MB)，0 表示不按大小切分")
    rotate_daily: bool = Field(default=True, description="是否按天自动归档")
    compress: bool = Field(default=True, description="归档旧日志是否自动 gzip 压缩")
    retention_days: Optional[int] = Field(
        default=None,
        description="归档保留天数；None 或 <= 0 表示永久保留不清理",
    )
    max_message_chars: int = Field(
        default=8192,
        ge=0,
        description="内存广播与接口单条日志最大字符数；0 表示不截断",
    )
    buffered: bool = Field(
        default=True,
        description="后台写盘是否启用 Queue-Drain 合批刷盘（false 时严格逐条 flush）",
    )

    @field_validator("dir")
    @classmethod
    def normalize_dir(cls, value: Optional[str]) -> str:
        cleaned = str(value or "").strip()
        return cleaned or "logs"

    @field_validator("level")
    @classmethod
    def normalize_level(cls, value: str) -> str:
        return normalize_level_name(value, default="INFO")


class GlobalConfig(BaseModel):
    """顶层全局基础设施配置（不依赖 offline / living 同步引擎，供读取侧独立消费）。"""

    root: str = Field(default=".", description="相对路径解析基准根目录")
    logs: LogsConfig = Field(default_factory=LogsConfig, description="全局统一日志配置")
    mounts: List[str] = Field(
        default_factory=list,
        description="全局只读数据挂载根目录列表 (供 SDK / CLI / Server 统一读取)",
    )
    providers: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="全局共享数据源连接参数配置（offline 与 living 自动继承）",
    )

    @field_validator("root")
    @classmethod
    def normalize_root(cls, value: Optional[str]) -> str:
        if value is None:
            return "."
        cleaned = str(value).strip()
        return cleaned or "."

    @model_validator(mode="after")
    def resolve_paths(self) -> "GlobalConfig":
        if self.root != ".":
            self.apply_root(self.root)
        return self

    def apply_root(self, root_dir: Union[str, Path]) -> "GlobalConfig":
        """将 root 及相对路径统一基于 root_dir 解析；绝对路径保持不变。"""
        cleaned = str(root_dir).strip() or "."
        self.root = cleaned
        if cleaned == ".":
            return self
        self.logs.dir = rebase_path(self.logs.dir, cleaned, "logs") or self.logs.dir
        self.mounts = [rebase_path(m, cleaned) or m for m in self.mounts]
        return self


def load_global_config(config_path: Union[str, Path]) -> GlobalConfig:
    """从统一 YAML 配置文件加载顶层 GlobalConfig（解析 root / logs / mounts / providers）。"""
    raw = load_yaml_with_env(config_path, load_local_dotenv=True)
    return GlobalConfig.model_validate(raw)


class OfflineConfig(BaseModel):
    """离线同步配置顶层模型（与 LivingConfig 对称，仅聚焦离线同步与主库写入）"""

    root: str = Field(default=".", description="相对路径解析基准根目录")
    storage: OfflineStorageConfig = Field(default_factory=OfflineStorageConfig)
    logs: LogsConfig = Field(default_factory=LogsConfig)
    providers: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="各数据源驱动连接、限流与重试参数配置",
    )
    plugins: List[str] = Field(
        default_factory=list,
        description="外部自定义 Provider Python 模块名或 .py 文件路径列表",
    )
    sync: List[OfflineSyncJobConfig] = Field(
        default_factory=list,
        description="声明式离线同步任务预设清单",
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
        return unwrap_config_section(data, "offline")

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
        self.logs.dir = rebase_path(self.logs.dir, cleaned, "logs") or self.logs.dir
        rebased_plugins: List[str] = []
        for plugin in self.plugins:
            if plugin.endswith(".py") or "/" in plugin or "\\" in plugin:
                rebased_plugins.append(rebase_path(plugin, cleaned) or plugin)
            else:
                rebased_plugins.append(plugin)
        self.plugins = rebased_plugins
        return self


def load_offline_config(config_path: Union[str, Path]) -> OfflineConfig:
    """从统一 YAML 配置文件加载并校验 OfflineConfig（与 load_living_config 对称）。"""
    raw = load_yaml_with_env(config_path, load_local_dotenv=True)
    return OfflineConfig.model_validate(raw)
