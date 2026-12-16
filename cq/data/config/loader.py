"""
cq/data/config/loader.py

离线与实时模块共用的底层配置加载基础设施：
- YAML 加载与 ${VAR} / ${VAR:-default} 环境变量插值展开；
- 统一 root 相对路径归一化工具。
"""

from __future__ import annotations

import copy
import os
import re
from pathlib import Path
from typing import Any, Dict, Optional, Union

import yaml
from dotenv import load_dotenv

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def expand_env_vars(value: Any) -> Any:
    """递归展开配置中的 ${VAR} 与 ${VAR:-default} 环境变量占位符。"""
    if isinstance(value, str):
        def _replace(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default_val = match.group(2)
            env_val = os.getenv(var_name)
            if env_val is not None and env_val != "":
                return env_val
            if default_val is not None:
                return default_val
            raise ValueError(f"环境变量 '{var_name}' 未设置且未提供默认值")

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, list):
        return [expand_env_vars(item) for item in value]
    if isinstance(value, dict):
        return {k: expand_env_vars(v) for k, v in value.items()}
    return value


def load_yaml_with_env(
    config_path: Union[str, Path],
    *,
    load_local_dotenv: bool = False,
) -> Dict[str, Any]:
    """加载 YAML 配置文件并递归展开其中的 ${VAR:-default} 环境变量插值。"""
    if load_local_dotenv:
        env_file = Path(".env")
        if env_file.is_file():
            load_dotenv(dotenv_path=env_file, override=True)

    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid configuration format in {path}, expected dictionary")

    return expand_env_vars(raw)


def unwrap_config_section(raw: Dict[str, Any], section: str) -> Dict[str, Any]:
    """从统一配置字典中提取指定子配置段（如 'offline' / 'living'），未单独覆写时继承顶层 root、logs、proxy 与 providers。"""
    if section in raw and isinstance(raw[section], dict):
        payload = dict(raw[section])
        if "root" not in payload and raw.get("root") is not None:
            payload["root"] = raw["root"]
        top_logs = raw.get("logs")
        if isinstance(top_logs, dict):
            sec_logs = payload.get("logs")
            if isinstance(sec_logs, dict):
                merged_logs = dict(top_logs)
                merged_logs.update(sec_logs)
                payload["logs"] = merged_logs
            elif "logs" not in payload:
                payload["logs"] = dict(top_logs)
        top_proxy = raw.get("proxy")
        if isinstance(top_proxy, dict):
            sec_proxy = payload.get("proxy")
            if isinstance(sec_proxy, dict):
                merged_proxy = dict(top_proxy)
                merged_proxy.update(sec_proxy)
                # 子段显式覆写 address 且未写 env 时，自动退出顶层 env: true 模式避免 address 被静默忽略
                if "address" in sec_proxy and "env" not in sec_proxy:
                    merged_proxy["env"] = False
                payload["proxy"] = merged_proxy
            elif "proxy" not in payload:
                payload["proxy"] = dict(top_proxy)
        # 顶层 providers 按 source 名称做二级深拷贝合并继承；子段非 dict 非 None 时保留原值交由 Pydantic 报错
        top_providers = raw.get("providers")
        if isinstance(top_providers, dict):
            sec_providers = payload.get("providers")
            if "providers" not in payload or sec_providers is None or isinstance(sec_providers, dict):
                merged_providers: Dict[str, Any] = copy.deepcopy(top_providers)
                if isinstance(sec_providers, dict):
                    for k, v in sec_providers.items():
                        if isinstance(v, dict) and isinstance(merged_providers.get(k), dict):
                            merged_entry = copy.deepcopy(merged_providers[k])
                            merged_entry.update(copy.deepcopy(v))
                            merged_providers[k] = merged_entry
                        else:
                            merged_providers[k] = copy.deepcopy(v)
                payload["providers"] = merged_providers
        return payload
    return dict(raw)


def rebase_path(
    raw_path: Optional[str],
    root_dir: Union[str, Path],
    default_rel: Optional[str] = None,
) -> Optional[str]:
    """将相对路径基于 root_dir 归一化；绝对路径保持不变。"""
    target = raw_path if raw_path is not None else default_rel
    if target is None:
        return None
    cleaned_root = str(root_dir).strip() or "."
    if cleaned_root == ".":
        return target
    p = Path(target)
    if p.is_absolute():
        return str(p)
    return str(Path(cleaned_root).expanduser() / p)


def resolve_config_path(config: Optional[str] = None, *, required: bool = False) -> Optional[str]:
    """
    统一解析配置文件路径：显式 --config > 环境变量 CQDATA_CONFIG。
    当 required=True 且两者均未提供时抛出 ValueError。
    """
    if config is not None and config.strip():
        return config.strip()
    env_cfg = os.getenv("CQDATA_CONFIG")
    if env_cfg and env_cfg.strip():
        return env_cfg.strip()
    if required:
        raise ValueError("未指定配置文件，请通过 --config / -c 或环境变量 CQDATA_CONFIG 显式指定")
    return None
