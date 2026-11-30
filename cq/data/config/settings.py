"""
cq/data/config/settings.py

全局配置管理模块。
统一由 CQDATA_OFFLINE_CONFIG / configure(config_path) 加载离线 YAML 配置，
并保留 data_dir / log_dir / log_level 等高频属性透传。
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Union

from dotenv import load_dotenv
from loguru import logger

from cq.data.config.loader import load_yaml_with_env
from cq.data.config.models import OfflineConfig
from cq.data.utils.logger_utils import setup_logger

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
    """全局 Settings 单例包装器（底层委托 OfflineConfig，保留高频属性透传）。"""

    def __init__(self) -> None:
        self._config = OfflineConfig()
        self._sync_attrs_from_config()
        self._load_initial_config()
        self._refresh_logger()

    def _sync_attrs_from_config(self) -> None:
        """将 OfflineConfig 核心字段同步为实例属性，兼容 unittest.mock.patch 等直接属性操作。"""
        self.data_dir: str = self._config.storage.dir
        self.log_dir: str = self._config.log.dir
        self.log_level: str = self._config.log.level
        self.plugins: List[str] = list(self._config.plugins)
        self.mounts: List[str] = list(self._config.mounts)

    @property
    def config(self) -> OfflineConfig:
        return self._config

    @property
    def providers(self) -> Dict[str, Dict[str, Any]]:
        return self._config.providers

    def get_provider_config(self, source: str) -> Dict[str, Any]:
        """获取指定数据源驱动的 KV 配置副本。"""
        return dict(self._config.providers.get(source, {}))

    def _load_initial_config(self) -> None:
        """
        初始化加载配置：
        1. 若当前目录存在 .env，加载至环境变量池以供 YAML ${VAR} 插值；
        2. 若环境变量 CQDATA_OFFLINE_CONFIG 指定了存在的 YAML 文件，加载并校验。
        """
        env_file = Path(".env")
        if env_file.is_file():
            load_dotenv(dotenv_path=env_file, override=True)

        config_path_env = os.getenv("CQDATA_OFFLINE_CONFIG")
        if config_path_env:
            path = Path(config_path_env)
            if path.exists():
                self.load_from_file(path)
            else:
                logger.warning(f"[Config] CQDATA_OFFLINE_CONFIG 指向的配置文件不存在，已回退默认配置: {path}")

    def load_from_file(self, config_path: Union[str, Path]) -> "Settings":
        """显式从指定 YAML 配置文件加载离线配置并激活声明的外部插件。"""
        raw = load_yaml_with_env(config_path)
        self._config = OfflineConfig.model_validate(raw)
        self._sync_attrs_from_config()
        for plugin in self._config.plugins:
            _load_plugin_target(plugin)
        return self

    def configure(self, config_path: Union[str, Path]) -> "Settings":
        """从指定 YAML 配置文件加载全局参数并刷新日志句柄。"""
        self.load_from_file(config_path)
        self._refresh_logger()
        return self

    def _refresh_logger(self) -> None:
        """配置变更后安全刷新 loggerHandler。"""
        try:
            setup_logger(log_level=self.log_level, log_dir=self.log_dir)
        except Exception as exc:
            logger.debug(f"[Config] 刷新日志句柄失败: {exc}")


# 全局 Settings 单例实例
settings = Settings()
