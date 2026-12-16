"""
cq/data/config/settings.py

全局配置管理模块。
统一由 CQDATA_CONFIG / configure(config_path) 加载统一 YAML 配置中的 offline 段，
并保留 mounts / log_dir / log_level 等高频属性透传。
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Union

from dotenv import load_dotenv

from cq.data.config.loader import load_yaml_with_env, rebase_path
from cq.data.config.models import (
    GlobalConfig,
    LogsConfig,
    OfflineConfig,
    ProxyConfig,
)
from cq.data.logger import configure_logging, get_logger

if TYPE_CHECKING:
    from cq.data.living.config.models import LivingConfig

logger = get_logger(__name__)

_LOADED_PLUGINS: set[str] = set()


def _load_plugin_target(target: str) -> None:
    """按模块名或 .py 文件路径幂等导入外部 Provider 插件。"""
    cleaned = str(target).strip()
    if not cleaned or cleaned in _LOADED_PLUGINS:
        return

    path = Path(cleaned)
    if cleaned.endswith(".py") or path.is_file():
        if not path.is_file():
            raise FileNotFoundError(f"Plugin file not found: {cleaned}")
        resolved = str(path.resolve())
        if resolved in _LOADED_PLUGINS:
            return
        module_name = f"cq_data_plugin_{abs(hash(resolved))}"
        spec = importlib.util.spec_from_file_location(module_name, resolved)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load plugin module from: {resolved}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = mod
        spec.loader.exec_module(mod)
        _LOADED_PLUGINS.add(cleaned)
        _LOADED_PLUGINS.add(resolved)
        return

    importlib.import_module(cleaned)
    _LOADED_PLUGINS.add(cleaned)


class Settings:
    """全库统一配置中心（SSOT）：一次载入统一 YAML，按需提供顶层共享设施、OfflineConfig 与 LivingConfig。"""

    def __init__(self) -> None:
        self._raw: Dict[str, Any] = {}
        self._global = GlobalConfig()
        self._config = OfflineConfig()
        self._living: Optional["LivingConfig"] = None
        self._sync_attrs_from_config()
        self._load_initial_config()

    def _sync_attrs_from_config(self) -> None:
        """将 GlobalConfig 与 OfflineConfig 核心字段同步为实例属性。"""
        self.plugins: List[str] = list(self._config.plugins)
        self.mounts: List[str] = list(self._global.mounts)

    @property
    def log_dir(self) -> str:
        return self._global.logs.dir

    @log_dir.setter
    def log_dir(self, value: str) -> None:
        cleaned = str(value).strip() or "logs"
        self._global.logs.dir = cleaned
        self._config.logs.dir = cleaned

    @property
    def log_level(self) -> str:
        return self._global.logs.level

    @log_level.setter
    def log_level(self, value: str) -> None:
        from cq.data.logger import normalize_level_name

        norm = normalize_level_name(value, default="INFO")
        self._global.logs.level = norm
        self._config.logs.level = norm

    @property
    def config(self) -> OfflineConfig:
        return self._config

    @property
    def living(self) -> "LivingConfig":
        """惰性解析并缓存当前统一配置中的 living 段（自动继承顶层 root/logs/proxy/providers）。"""
        if self._living is None:
            from cq.data.living.config.models import build_living_config_from_raw

            self._living = build_living_config_from_raw(self._raw)
        return self._living

    @property
    def logs(self) -> LogsConfig:
        return self._global.logs

    @property
    def proxy(self) -> Optional[ProxyConfig]:
        return self._config.proxy if self._config.proxy is not None else self._global.proxy

    @property
    def providers(self) -> Dict[str, Dict[str, Any]]:
        return self._config.providers

    def get_provider_config(self, source: str) -> Dict[str, Any]:
        """获取指定数据源驱动的 KV 配置副本（proxy 布尔开关由各 Provider 统一解析）。"""
        return dict(self._config.providers.get(source, {}))

    def _load_initial_config(self) -> None:
        """
        初始化加载配置：
        1. 若当前目录存在 .env，加载至环境变量池以供 YAML ${VAR} 插值；
        2. 若环境变量 CQDATA_CONFIG 指定了存在的 YAML 文件，加载并校验。
        """
        env_file = Path(".env")
        if env_file.is_file():
            load_dotenv(dotenv_path=env_file, override=True)

        config_path_env = os.getenv("CQDATA_CONFIG")
        if config_path_env:
            path = Path(config_path_env)
            if path.exists():
                self.load_from_file(path)
            else:
                logger.warning(f"[Config] CQDATA_CONFIG 指向的配置文件不存在，已回退默认配置: {path}")

    def load_from_file(self, config_path: Union[str, Path]) -> "Settings":
        """显式从指定统一 YAML 配置文件加载全量配置（global / offline / 惰性 living）并激活外部插件。"""
        raw = load_yaml_with_env(config_path, load_local_dotenv=True)
        self._raw = raw
        self._global = GlobalConfig.model_validate(raw)
        self._config = OfflineConfig.model_validate(raw)
        self._living = None
        self._sync_attrs_from_config()
        for plugin in self._config.plugins:
            _load_plugin_target(plugin)
        return self

    def configure(
        self,
        config_path: Optional[Union[str, Path]] = None,
        *,
        root: Optional[Union[str, Path]] = None,
        mounts: Optional[Sequence[Union[str, Path]]] = None,
        logs: Optional[Union[LogsConfig, Dict[str, Any]]] = None,
        proxy: Optional[Union[ProxyConfig, Dict[str, Any]]] = None,
    ) -> "Settings":
        """从统一 YAML 配置文件和/或顶层配置参数（root/mounts/logs/proxy）更新全局配置。"""
        if config_path is None and root is None and mounts is None and logs is None and proxy is None:
            raise ValueError(
                "Must provide config_path or at least one option (root, mounts, logs, proxy)."
            )
        if config_path is not None:
            self.load_from_file(config_path)
        if proxy is not None:
            if isinstance(proxy, ProxyConfig):
                resolved_proxy = proxy.model_copy(deep=True)
            elif isinstance(proxy, dict):
                resolved_proxy = ProxyConfig.model_validate(proxy)
            else:
                raise TypeError(f"proxy must be ProxyConfig or dict, got {type(proxy).__name__}")
            self._global.proxy = resolved_proxy
            self._config.proxy = resolved_proxy.model_copy(deep=True)
            self._raw["proxy"] = resolved_proxy.model_dump()
            if isinstance(self._raw.get("living"), dict):
                self._raw["living"] = dict(self._raw["living"])
                self._raw["living"].pop("proxy", None)
            self._living = None
        if logs is not None:
            if isinstance(logs, LogsConfig):
                resolved_logs = logs.model_copy(deep=True)
            elif isinstance(logs, dict):
                merged_logs = self._global.logs.model_dump()
                merged_logs.update(logs)
                resolved_logs = LogsConfig.model_validate(merged_logs)
            else:
                raise TypeError(f"logs must be LogsConfig or dict, got {type(logs).__name__}")
            self._global.logs = resolved_logs
            self._config.logs = resolved_logs.model_copy(deep=True)
            self._raw["logs"] = resolved_logs.model_dump()
            if isinstance(self._raw.get("living"), dict):
                self._raw["living"] = dict(self._raw["living"])
                self._raw["living"].pop("logs", None)
            self._living = None
        if mounts is not None:
            self.mounts = [str(m) for m in mounts]
            self._global.mounts = list(self.mounts)
        if root is not None:
            cleaned_root = str(root).strip() or "."
            self._global.root = cleaned_root
            self._config.root = cleaned_root
            self._raw["root"] = cleaned_root
            if isinstance(self._raw.get("living"), dict):
                self._raw["living"] = dict(self._raw["living"])
                self._raw["living"].pop("root", None)
            self._living = None
            if cleaned_root != ".":
                self.mounts = [rebase_path(m, cleaned_root) or m for m in self.mounts]
                self._global.mounts = list(self.mounts)
                self._config.storage.dir = (
                    rebase_path(self._config.storage.dir, cleaned_root, "data/offline")
                    or self._config.storage.dir
                )
                rebased_log_dir = rebase_path(self._global.logs.dir, cleaned_root, "logs") or self._global.logs.dir
                self._global.logs.dir = rebased_log_dir
                self._config.logs.dir = rebased_log_dir
        if logs is not None:
            # 仅在用户显式传入 logs 参数时立即应用日志管线，保持默认 import / YAML 加载零副作用
            configure_logging(service="offline", logs=self._global.logs)
        return self


# 全局 Settings 单例实例
settings = Settings()
