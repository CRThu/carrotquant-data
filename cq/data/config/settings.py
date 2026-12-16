"""
cq/data/config/settings.py

全局配置管理模块。
统一由 CQDATA_CONFIG / load_from_file / configure 加载统一 YAML 配置，
平级暴露 GlobalConfig 共享设施、OfflineConfig（settings.offline）与 LivingConfig（settings.living）。
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Union

from dotenv import load_dotenv

from cq.data.config.living import LivingConfig, build_living_config_from_raw
from cq.data.config.loader import load_yaml_with_env, rebase_path
from cq.data.config.models import (
    GlobalConfig,
    LogsConfig,
    OfflineConfig,
    ProxyConfig,
)
from cq.data.logger import configure_logging, get_logger, normalize_level_name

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
    """全库统一配置中心（SSOT）：一次载入统一 YAML，平级提供顶层共享设施、OfflineConfig 与 LivingConfig。"""

    def __init__(self) -> None:
        self._raw: Dict[str, Any] = {}
        self._global = GlobalConfig()
        self._offline = OfflineConfig()
        self._living = LivingConfig()
        self._sync_attrs_from_config()
        self._load_initial_config()

    def _sync_attrs_from_config(self) -> None:
        """将 OfflineConfig 核心字段同步为实例属性。"""
        self.plugins: List[str] = list(self._offline.plugins)

    @staticmethod
    def _clear_section_override(raw: Dict[str, Any], key: str) -> None:
        """清除候选配置字典中 offline / living 子段与顶层显式覆写冲突的同名键。"""
        for section in ("offline", "living"):
            sec_val = raw.get(section)
            if isinstance(sec_val, dict) and key in sec_val:
                copied = dict(sec_val)
                copied.pop(key, None)
                raw[section] = copied

    def _commit_raw(self, next_raw: Dict[str, Any], *, load_plugins: bool = False) -> None:
        """
        基于候选配置字典事务性构建并提交 global / offline / living 三份强类型配置。
        任意校验失败均不污染当前实例状态。
        """
        next_global = GlobalConfig.model_validate(next_raw)
        next_offline = OfflineConfig.model_validate(next_raw)
        next_living = build_living_config_from_raw(next_raw)
        self._raw = next_raw
        self._global = next_global
        self._offline = next_offline
        self._living = next_living
        self._sync_attrs_from_config()
        if load_plugins:
            for plugin in self._offline.plugins:
                _load_plugin_target(plugin)

    @property
    def mounts(self) -> List[str]:
        return self._global.mounts

    @mounts.setter
    def mounts(self, value: Sequence[Union[str, Path]]) -> None:
        raw_mounts = [str(m) for m in value]
        self._raw["mounts"] = list(raw_mounts)
        root = self._global.root
        self._global.mounts = (
            [rebase_path(m, root) or m for m in raw_mounts] if root != "." else list(raw_mounts)
        )

    def _apply_logs_override(self, **updates: Any) -> None:
        """同步更新 _raw['logs'] 与三方强类型 LogsConfig（按当前 root 即时重基，不扰动其他子段属性）。"""
        base_logs = (
            dict(self._raw["logs"])
            if isinstance(self._raw.get("logs"), dict)
            else LogsConfig().model_dump()
        )
        base_logs.update(updates)
        resolved = LogsConfig.model_validate(base_logs)
        self._raw["logs"] = resolved.model_dump()
        self._clear_section_override(self._raw, "logs")
        if self._global.root != ".":
            resolved.dir = rebase_path(resolved.dir, self._global.root, "logs") or resolved.dir
        self._global.logs = resolved
        self._offline.logs = resolved.model_copy(deep=True)
        self._living.logs = resolved.model_copy(deep=True)

    @property
    def log_dir(self) -> str:
        return self._global.logs.dir

    @log_dir.setter
    def log_dir(self, value: str) -> None:
        cleaned = str(value).strip() or "logs"
        self._apply_logs_override(dir=cleaned)

    @property
    def log_level(self) -> str:
        return self._global.logs.level

    @log_level.setter
    def log_level(self, value: str) -> None:
        norm = normalize_level_name(value, default="INFO")
        self._apply_logs_override(level=norm)

    @property
    def offline(self) -> OfflineConfig:
        """当前统一配置中的 offline 段（自动继承顶层 root/logs/proxy/providers）。"""
        return self._offline

    @property
    def living(self) -> LivingConfig:
        """当前统一配置中的 living 段（自动继承顶层 root/logs/proxy/providers）。"""
        return self._living

    @property
    def logs(self) -> LogsConfig:
        return self._global.logs

    @property
    def proxy(self) -> Optional[ProxyConfig]:
        """离线/共享默认视图代理配置（优先返回 offline.proxy，否则回退顶层 proxy；Living 视图请使用 settings.living.proxy）。"""
        return self._offline.proxy if self._offline.proxy is not None else self._global.proxy

    @property
    def providers(self) -> Dict[str, Dict[str, Any]]:
        """离线视图数据源配置字典（Living 视图请使用 settings.living.providers）。"""
        return self._offline.providers

    def get_provider_config(self, source: str) -> Dict[str, Any]:
        """获取离线视图指定数据源驱动的 KV 配置副本（Living 视图请使用 settings.living.get_provider_config）。"""
        return dict(self._offline.providers.get(source, {}))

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
        """显式从指定统一 YAML 配置文件加载全量配置（global / offline / living）并激活外部插件。"""
        raw = load_yaml_with_env(config_path, load_local_dotenv=True)
        self._commit_raw(raw, load_plugins=True)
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
        """从统一 YAML 配置文件和/或顶层配置参数（root/mounts/logs/proxy）原子更新全局配置。"""
        if config_path is None and root is None and mounts is None and logs is None and proxy is None:
            raise ValueError(
                "Must provide config_path or at least one option (root, mounts, logs, proxy)."
            )
        next_raw = (
            load_yaml_with_env(config_path, load_local_dotenv=True)
            if config_path is not None
            else dict(self._raw)
        )
        if proxy is not None:
            if isinstance(proxy, ProxyConfig):
                resolved_proxy = proxy.model_copy(deep=True)
            elif isinstance(proxy, dict):
                resolved_proxy = ProxyConfig.model_validate(proxy)
            else:
                raise TypeError(f"proxy must be ProxyConfig or dict, got {type(proxy).__name__}")
            next_raw["proxy"] = resolved_proxy.model_dump()
            self._clear_section_override(next_raw, "proxy")
        if logs is not None:
            if isinstance(logs, LogsConfig):
                resolved_logs = logs.model_copy(deep=True)
            elif isinstance(logs, dict):
                base_logs = (
                    dict(next_raw["logs"])
                    if isinstance(next_raw.get("logs"), dict)
                    else LogsConfig().model_dump()
                )
                base_logs.update(logs)
                resolved_logs = LogsConfig.model_validate(base_logs)
            else:
                raise TypeError(f"logs must be LogsConfig or dict, got {type(logs).__name__}")
            next_raw["logs"] = resolved_logs.model_dump()
            self._clear_section_override(next_raw, "logs")
        if mounts is not None:
            next_raw["mounts"] = [str(m) for m in mounts]
        if root is not None:
            next_raw["root"] = str(root).strip() or "."
            self._clear_section_override(next_raw, "root")

        self._commit_raw(next_raw, load_plugins=(config_path is not None))
        if logs is not None:
            # 仅在用户显式传入 logs 参数时立即应用日志管线，保持默认 import / YAML 加载零副作用
            configure_logging(service="offline", logs=self._global.logs)
        return self


# 全局 Settings 单例实例
settings = Settings()
