"""
cq/data/living/registry.py

Living 模块通用类工厂注册表基类。
提供单键（``name``）与作用域双键（``(source, scope)``）两种标准注册模式，
各子类通过 ``__init_subclass__`` 自动隔离 ``_registry`` 存储，消除重复样板代码。
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Generic, List, Optional, Tuple, Type, TypeVar

from cq.data.storage.metadata import build_table_attrs

T = TypeVar("T")
K = TypeVar("K")
ScopedKey = Tuple[str, str]


class BaseClassRegistry(Generic[K, T]):
    """通用类工厂注册表基类，各子类自动隔离 ``_registry`` 字典。"""

    _kind_label: str = "item"
    _registry: Dict[K, Type[T]]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._registry = {}


class SingleKeyRegistry(BaseClassRegistry[str, T]):
    """按单一名称键（如 ``szse`` / ``eastmoney``）映射实现类的注册表。"""

    @staticmethod
    def _normalize_key(name: str) -> str:
        key = name.strip().lower()
        if not key:
            raise ValueError("registry key name must be non-empty")
        return key

    @classmethod
    def register(cls, name: str, target_cls: Type[T]) -> Type[T]:
        """注册名称对应的实现类。"""
        cls._registry[cls._normalize_key(name)] = target_cls
        return target_cls

    @classmethod
    def get_class(cls, name: str) -> Type[T]:
        """查找名称对应的实现类，未注册时显式抛出 KeyError。"""
        key = cls._normalize_key(name)
        if key not in cls._registry:
            raise KeyError(
                f"Unsupported {cls._kind_label} '{name}'. "
                f"Available: {sorted(cls._registry.keys())}"
            )
        return cls._registry[key]

    @classmethod
    def list_supported(cls) -> List[str]:
        """列出所有已注册的名称键。"""
        return sorted(cls._registry.keys())

    @classmethod
    def decorator(cls, name: str) -> Callable[[Type[T]], Type[T]]:
        """类装饰器：将实现类注册到当前注册表。"""

        def _wrap(target_cls: Type[T]) -> Type[T]:
            return cls.register(name, target_cls)

        return _wrap


class ScopedClassRegistry(BaseClassRegistry[ScopedKey, T]):
    """按 ``(source, scope)`` 二元组（如 ``(source, table)`` 或 ``(source, kind)``）映射实现类的注册表。"""

    _scope_label: str = "scope"
    _scope_attrs: Dict[str, Dict[str, Any]]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._scope_attrs = {}

    @staticmethod
    def _normalize_key(source: str, scope: str) -> ScopedKey:
        s = source.strip().lower()
        sc = scope.strip().lower()
        if not s or not sc:
            raise ValueError("source and scope must be non-empty strings")
        return (s, sc)

    @classmethod
    def register(
        cls,
        source: str,
        scope: str,
        target_cls: Type[T],
        *,
        attrs: Optional[Dict[str, Any]] = None,
    ) -> Type[T]:
        """注册 ``(source, scope)`` 对应的实现类，并可选挂接作用域级语义属性 ``attrs``。"""
        key = cls._normalize_key(source, scope)
        cls._registry[key] = target_cls
        if attrs:
            existing = cls._scope_attrs.setdefault(key[1], {})
            existing.update(attrs)
        return target_cls

    @classmethod
    def get_scope_attrs(cls, scope: str) -> Dict[str, Any]:
        """返回指定作用域（如 ``table``）注册的默认 ``attrs`` 副本，未声明时返回空字典。"""
        key = scope.strip().lower()
        if not key:
            return {}
        return dict(cls._scope_attrs.get(key, {}))

    @classmethod
    def get_class(cls, source: str, scope: str) -> Type[T]:
        """查找 ``(source, scope)`` 对应的实现类，未注册时显式抛出 KeyError。"""
        key = cls._normalize_key(source, scope)
        if key not in cls._registry:
            target_scope = key[1]
            available = sorted(s for (s, sc) in cls._registry if sc == target_scope)
            raise KeyError(
                f"No {cls._kind_label} registered for source='{source}', {cls._scope_label}='{scope}'. "
                f"Available for '{scope}': {available}"
            )
        return cls._registry[key]

    @classmethod
    def list_supported(cls, scope: Optional[str] = None) -> List[ScopedKey]:
        """列出已注册的 ``(source, scope)`` 组合，可选按 ``scope`` 过滤。"""
        if scope is None:
            return sorted(cls._registry.keys())
        target = scope.strip().lower()
        return sorted(key for key in cls._registry if key[1] == target)

    @classmethod
    def decorator(
        cls,
        source: str,
        scope: str,
        *,
        market: Optional[str] = None,
        domain: Optional[str] = None,
        freq: Optional[str] = None,
        adj: Optional[str] = None,
        attrs: Optional[Dict[str, Any]] = None,
        **extra_attrs: Any,
    ) -> Callable[[Type[T]], Type[T]]:
        """类装饰器：将实现类注册到当前注册表，并支持与离线 @register_table 一致的 attrs 参数。"""
        resolved_attrs = build_table_attrs(
            attrs=attrs,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            extra_attrs=extra_attrs or None,
        )

        def _wrap(target_cls: Type[T]) -> Type[T]:
            return cls.register(source, scope, target_cls, attrs=resolved_attrs or None)

        return _wrap
