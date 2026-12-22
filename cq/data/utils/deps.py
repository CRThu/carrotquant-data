"""
cq/data/utils/deps.py

可选依赖（extras）单点权威清单与入口预检工具 (SSOT)。
与 pyproject.toml [project.optional-dependencies] 保持严格一致：
- providers: 全部离线/实时采集驱动依赖
- server: FastAPI REST API + Web 控制台 + Typer CLI
- living: 实时守护进程（复用 providers + typer）

预检结果在进程内按 extra 缓存：入口校验通过一次后，后续同进程调用 O(1) 短路，
避免在内部循环或子模块反复执行 importlib.util.find_spec 扫描。
"""

from __future__ import annotations

import importlib.util
from typing import Dict, List, Sequence, Tuple

_PROVIDERS_PACKAGES: Tuple[str, ...] = ("baostock", "curl_cffi", "tdxpy", "tenacity", "websockets")

EXTRA_PACKAGES: Dict[str, Tuple[str, ...]] = {
    "providers": _PROVIDERS_PACKAGES,
    "server": ("fastapi", "uvicorn", "typer"),
    "living": _PROVIDERS_PACKAGES + ("typer",),
}

_VERIFIED_EXTRAS: set[str] = set()


def format_install_hint(extra: str) -> str:
    """生成统一的可选依赖安装指引（SSOT）。"""
    return f"请执行: uv add 'carrotquant-data[{extra}]' (或 pip install 'carrotquant-data[{extra}]')"


def clear_extra_cache() -> None:
    """清空进程级已通过预检的 extra 缓存（供单元测试隔离使用）。"""
    _VERIFIED_EXTRAS.clear()


def missing_extra_packages(extra: str) -> List[str]:
    """返回指定 extra 当前环境中缺失的顶层模块列表。"""
    if extra not in EXTRA_PACKAGES:
        raise ValueError(
            f"Unknown optional dependency extra '{extra}'. Expected one of {sorted(EXTRA_PACKAGES)}."
        )
    return [pkg for pkg in EXTRA_PACKAGES[extra] if importlib.util.find_spec(pkg) is None]


def has_extra(extra: str) -> bool:
    """探测指定 extra 的全部依赖是否均已安装（只读环境探测，不抛异常）。"""
    if extra in _VERIFIED_EXTRAS:
        return True
    ok = not missing_extra_packages(extra)
    if ok:
        _VERIFIED_EXTRAS.add(extra)
    return ok


def require_modules(modules: Sequence[str], *, extra: str, feature: str | None = None) -> None:
    """校验最小必要模块子集（如 CLI 入口仅需 typer），缺失时抛统一安装指引。"""
    missing = [pkg for pkg in modules if importlib.util.find_spec(pkg) is None]
    if not missing:
        return
    target = feature or f"cq.data [{extra}]"
    raise ImportError(
        f"{target} 缺少可选依赖: {', '.join(missing)}。{format_install_hint(extra)}"
    )


def require_extra(extra: str, *, feature: str | None = None) -> None:
    """
    入口 Fail-Fast 预检：一次性校验指定 extra 全部依赖，通过后进程内缓存。
    缺失任一依赖时立即抛出包含完整缺失清单与安装指引的 ImportError。
    """
    if extra in _VERIFIED_EXTRAS:
        return
    missing = missing_extra_packages(extra)
    if missing:
        target = feature or f"cq.data [{extra}]"
        raise ImportError(
            f"{target} 缺少可选依赖: {', '.join(missing)}。{format_install_hint(extra)}"
        )
    _VERIFIED_EXTRAS.add(extra)
