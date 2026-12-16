"""
cq/data/config/app.py

CarrotQuant Data 统一配置聚合根 (AppConfig) 与单一文件加载入口 (load_config)。
1 份 YAML = 1 个强类型 AppConfig 实例：
- 顶层共享设施（root / logs / proxy / mounts / providers）单点定义；
- offline / living 两个子段仅保留各自引擎专属配置，零冗余同步。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, field_validator, model_validator

from cq.data.config.living import LivingConfig
from cq.data.config.loader import load_yaml_with_env, rebase_path
from cq.data.config.models import LogsConfig, OfflineConfig, ProxyConfig


class AppConfig(BaseModel):
    """CarrotQuant Data 统一配置根模型（SSOT）。"""

    model_config = ConfigDict(extra="forbid")
    _root_applied: bool = PrivateAttr(default=False)

    root: str = Field(default=".", description="相对路径解析基准根目录")
    logs: LogsConfig = Field(default_factory=LogsConfig, description="全局统一日志配置")
    proxy: Optional[ProxyConfig] = Field(
        default=None,
        description="全局代理节点配置（供显式设置 proxy: true 的数据源复用）",
    )
    mounts: List[str] = Field(
        default_factory=list,
        description="全局只读数据挂载根目录列表 (供 SDK / CLI / Server 统一读取)",
    )
    providers: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="全局共享数据源连接、限流与重试参数配置（offline 与 living 共用）",
    )
    offline: OfflineConfig = Field(default_factory=OfflineConfig, description="离线批量同步引擎配置")
    living: LivingConfig = Field(default_factory=LivingConfig, description="Living 实时服务引擎配置")

    @field_validator("root")
    @classmethod
    def normalize_root(cls, value: Optional[str]) -> str:
        if value is None:
            return "."
        cleaned = str(value).strip()
        return cleaned or "."

    @model_validator(mode="after")
    def finalize_config(self) -> "AppConfig":
        """单遍完成顶层 providers 下发、Living 代理 Fail-Fast 校验与全局 root 相对路径重基。"""
        if self.providers:
            self.living.apply_provider_defaults(self.providers)
        self.living.validate_proxy_settings(self.proxy)
        if self.root != ".":
            self.apply_root(self.root)
        else:
            self.living._resolve_file_paths(".", fallback_storage_dir=self.offline.storage.dir)
        return self

    def apply_root(self, root_dir: Union[str, Path]) -> "AppConfig":
        """将 root 及所有顶层/子引擎相对路径统一基于 root_dir 解析；绝对路径保持不变（仅允许对未重基实例执行一次）。"""
        cleaned = str(root_dir).strip() or "."
        if self._root_applied:
            if cleaned == self.root:
                return self
            raise ValueError(
                f"AppConfig 已按 root={self.root!r} 完成相对路径重基，禁止再次 apply_root({cleaned!r}) 造成双重拼接；"
                "请基于原始配置重建 AppConfig 或通过 settings.configure(root=...) 重载。"
            )
        self.root = cleaned
        if cleaned == ".":
            self.living._resolve_file_paths(".", fallback_storage_dir=self.offline.storage.dir)
            return self
        self.logs.dir = rebase_path(self.logs.dir, cleaned, "logs") or self.logs.dir
        self.mounts = [rebase_path(m, cleaned) or m for m in self.mounts]
        self.offline.apply_root(cleaned)
        self.living.apply_root(cleaned, fallback_storage_dir=self.offline.storage.dir)
        self._root_applied = True
        return self

    def get_provider_config(self, source: str) -> Dict[str, Any]:
        """获取指定数据源驱动的 KV 配置副本。"""
        return dict(self.providers.get(source, {}))


def load_config(
    config_path: Union[str, Path],
    *,
    root: Optional[str] = None,
    living_storage_dir: Optional[str] = None,
) -> AppConfig:
    """
    从统一 YAML 配置文件加载并校验完整的 AppConfig（支持 ${VAR:-default} 环境变量插值）。
    """
    raw = load_yaml_with_env(config_path, load_local_dotenv=True)
    if root is not None and root.strip():
        raw["root"] = root.strip()
    if living_storage_dir is not None and living_storage_dir.strip():
        raw_living = raw.get("living")
        if raw_living is None or isinstance(raw_living, dict):
            living_sec = dict(raw_living or {})
            raw_storage = living_sec.get("storage")
            if raw_storage is None or isinstance(raw_storage, dict):
                storage_sec = dict(raw_storage or {})
                storage_sec["dir"] = living_storage_dir.strip()
                living_sec["storage"] = storage_sec
                raw["living"] = living_sec
    return AppConfig.model_validate(raw)
