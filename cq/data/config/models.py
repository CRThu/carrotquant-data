"""
cq/data/config/models.py

离线模块强类型配置模型体系 (Pydantic v2)。
"""

from __future__ import annotations

import ipaddress
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
from urllib.parse import quote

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

    @field_validator("dir", mode="before")
    @classmethod
    def normalize_dir(cls, value: Optional[str]) -> str:
        if value is None:
            return "data/offline"
        cleaned = str(value).strip()
        return cleaned or "data/offline"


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


VALID_PROXY_TYPES = frozenset({"http", "https", "socks5", "socks5h"})


class ProxyConfig(BaseModel):
    """全局代理节点配置（offline 与 living 自动继承，由显式配置 proxy: true 的数据源消费）。"""

    type: str = Field(default="http", description="代理协议类型 (http / https / socks5 / socks5h)")
    address: Optional[str] = Field(default=None, description="代理服务地址 (host:port，如 127.0.0.1:7890)")
    env: bool = Field(
        default=False,
        description="为 true 时直接使用系统环境变量代理 (HTTP_PROXY/HTTPS_PROXY)，忽略 address",
    )
    username: Optional[str] = Field(default=None, description="可选代理认证用户名")
    password: Optional[str] = Field(default=None, description="可选代理认证密码")

    @field_validator("type")
    @classmethod
    def normalize_type(cls, value: str) -> str:
        norm = str(value).strip().lower() if value is not None else ""
        if norm not in VALID_PROXY_TYPES:
            raise ValueError(
                f"Invalid proxy type '{value}'. Must be one of {sorted(VALID_PROXY_TYPES)}."
            )
        return norm

    @field_validator("address")
    @classmethod
    def normalize_address(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = str(value).strip()
        if not cleaned:
            return None
        if "://" in cleaned:
            raise ValueError(
                f"proxy.address 仅接受 'host:port' 格式（如 '127.0.0.1:7890'），协议请通过 proxy.type 指定，got: '{cleaned}'"
            )
        if any(ch in cleaned for ch in ("@", "/", "?", "#")) or any(ch.isspace() for ch in cleaned):
            raise ValueError(
                f"proxy.address 不允许包含 '@', '/', '?', '#' 或空白字符（认证信息请通过 username/password 配置），got: '{cleaned}'"
            )
        host, sep, port_str = cleaned.rpartition(":")
        if (
            not sep
            or not host
            or not (port_str.isascii() and port_str.isdigit())
            or not (1 <= int(port_str) <= 65535)
        ):
            raise ValueError(
                f"proxy.address 必须为有效的 'host:port' 格式（端口 1-65535），got: '{cleaned}'"
            )
        if ":" in host:
            if not (host.startswith("[") and host.endswith("]")):
                raise ValueError(
                    f"IPv6 地址必须用方括号包裹（如 '[::1]:7890'），got: '{cleaned}'"
                )
            try:
                ipaddress.ip_address(host[1:-1])
            except ValueError as exc:
                raise ValueError(f"proxy.address 包含无效的 IPv6 地址: '{cleaned}'") from exc
        elif "[" in host or "]" in host:
            raise ValueError(f"proxy.address 包含非法的方括号: '{cleaned}'")
        return cleaned

    @field_validator("username")
    @classmethod
    def normalize_username(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned or None

    @model_validator(mode="after")
    def validate_credentials(self) -> "ProxyConfig":
        if self.password and not self.username:
            raise ValueError("proxy 配置提供了 password 但未提供有效 username。")
        if not self.env and not self.address:
            raise ValueError(
                "顶层 proxy 配置未开启 env: true 且缺失 address（例如 '127.0.0.1:7890'）。"
            )
        return self

    def to_url(self) -> Optional[str]:
        """组装代理 URL；当 env=True 时返回 None（交由底层客户端继承系统环境变量代理）。"""
        if self.env:
            return None
        if not self.address:
            raise ValueError(
                "顶层 proxy 配置未开启 env: true 且缺失 address（例如 '127.0.0.1:7890'）。"
            )
        auth = ""
        if self.username:
            auth = f"{quote(self.username, safe='')}:{quote(self.password or '', safe='')}@"
        return f"{self.type}://{auth}{self.address}"


_PROXY_ENV_KEYS = (
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
)


def _has_env_proxy() -> bool:
    """检查当前进程是否设置了任意非空系统代理环境变量。"""
    return any(bool((os.getenv(k) or "").strip()) for k in _PROXY_ENV_KEYS)


def resolve_proxy_setting(
    proxy: bool = False,
    global_proxy: Optional[ProxyConfig] = None,
) -> Optional[str]:
    """
    统一解析数据源代理布尔开关（SSOT，默认 False 强制直连）：
    - False -> ""（显式强制直连，忽略系统 HTTP_PROXY/HTTPS_PROXY 环境变量）
    - True  -> 优先使用顶层 global_proxy.to_url()；走 env 模式或未配置顶层 proxy 时，
               预检测系统环境变量存在有效代理后返回 None（继承环境代理），全空则立即报错。
    """
    if not isinstance(proxy, bool):
        raise ValueError(
            f"provider 的 proxy 参数仅接受布尔值 true/false（代理地址请在顶层 proxy 节点配置），got: {proxy!r}"
        )
    if not proxy:
        return ""
    if global_proxy is not None and not global_proxy.env:
        return global_proxy.to_url()
    if not _has_env_proxy():
        raise ValueError(
            "已开启 proxy: true，但未配置顶层 proxy.address 且系统环境变量 "
            "(HTTP_PROXY / HTTPS_PROXY / ALL_PROXY) 均为空。"
        )
    return None


class GlobalConfig(BaseModel):
    """顶层全局基础设施配置（不依赖 offline / living 同步引擎，供读取侧独立消费）。"""

    root: str = Field(default=".", description="相对路径解析基准根目录")
    logs: LogsConfig = Field(default_factory=LogsConfig, description="全局统一日志配置")
    proxy: Optional[ProxyConfig] = Field(
        default=None,
        description="全局代理节点配置（供显式设置 proxy: true 的海外数据源复用）",
    )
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
    proxy: Optional[ProxyConfig] = Field(
        default=None,
        description="全局代理节点配置（自动继承顶层 proxy，供 proxy: true 的数据源复用）",
    )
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
