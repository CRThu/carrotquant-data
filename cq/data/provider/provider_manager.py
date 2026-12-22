import copy
import importlib
import inspect
import threading
from dataclasses import replace
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Type, Union
from zoneinfo import ZoneInfo

from cq.data.config import settings
from cq.data.provider.base import BaseProvider, SourceSpec, TableSpec, VALID_CATEGORIES
from cq.data.storage.metadata import build_table_attrs as _build_table_attrs, resolve_write_timezone
from cq.data.utils.deps import require_extra
from cq.data.utils.time_utils import DEFAULT_TIMEZONE

# 内置数据源模块单点映射（按需导入，避免 import cq.data 急切拉起采集重依赖）
_BUILTIN_PROVIDER_MODULES: Dict[str, str] = {
    "baostock": "cq.data.provider.baostock_provider",
    "eastmoney": "cq.data.provider.eastmoney_provider",
    "tdx": "cq.data.provider.tdx_provider",
    "stockdb": "cq.data.provider.stockdb",
    "qmt": "cq.data.provider.qmt_provider",
    "yahoo": "cq.data.provider.yahoo_provider",
    "fred": "cq.data.provider.fred_provider",
}


def _normalize_table_spec(
    source: str,
    entry: Union[TableSpec, Dict[str, Any], str],
    default_timezone: Optional[str] = None,
) -> TableSpec:
    """将装饰器传入的多种表定义格式统一归一化为 TableSpec（若未带 .{source} 后缀则自动补全）。"""
    if isinstance(entry, TableSpec):
        raw_id = entry.table_id.strip()
        if not raw_id:
            raise ValueError("TableSpec.table_id must be a non-empty string.")
        table_id = raw_id if raw_id.endswith(f".{source}") else f"{raw_id}.{source}"
        return TableSpec(
            table_id=table_id,
            category=entry.category,
            source=source,
            sort_keys=entry.sort_keys,
            timezone=resolve_write_timezone(
                table_id,
                entry.category,
                explicit_tz=entry.timezone,
                spec_timezone=default_timezone,
            ),
            name=entry.name,
            description=entry.description,
            attrs=dict(entry.attrs),
        )

    if isinstance(entry, str):
        raw_id = entry.strip()
        if not raw_id:
            raise ValueError("Table ID string must be non-empty.")
        table_id = raw_id if raw_id.endswith(f".{source}") else f"{raw_id}.{source}"
        return TableSpec(
            table_id=table_id,
            category="timeseries",
            source=source,
            sort_keys=("timestamp",),
            timezone=resolve_write_timezone(table_id, "timeseries", spec_timezone=default_timezone),
        )

    if isinstance(entry, dict):
        raw_id = entry.get("table_id") or entry.get("table")
        if not raw_id or not isinstance(raw_id, str) or not raw_id.strip():
            raise ValueError(f"Table spec dict must contain non-empty 'table' or 'table_id': {entry}")
        raw_id = raw_id.strip()
        table_id = raw_id if raw_id.endswith(f".{source}") else f"{raw_id}.{source}"
        category = str(entry.get("category", "timeseries")).lower()
        if category not in VALID_CATEGORIES:
            raise ValueError(
                f"Invalid category '{category}' for table '{table_id}'. "
                f"Must be one of {sorted(VALID_CATEGORIES)}."
            )
        default_sort = ("timestamp",) if category == "timeseries" else ("timestamp", "symbol")
        raw_sort = entry.get("sort_keys")
        sort_keys: Tuple[str, ...] = tuple(raw_sort) if raw_sort is not None else default_sort
        description = str(entry.get("description") or entry.get("desc") or "")
        spec_attrs = _build_table_attrs(
            attrs=entry.get("attrs"),
            market=entry.get("market"),
            domain=entry.get("domain"),
            freq=entry.get("freq"),
            adj=entry.get("adj"),
            extra_attrs=entry.get("extra_attrs"),
        )
        return TableSpec(
            table_id=table_id,
            category=category,
            source=source,
            sort_keys=sort_keys,
            timezone=resolve_write_timezone(
                table_id,
                category,
                explicit_tz=entry.get("timezone"),
                spec_timezone=default_timezone,
            ),
            name=str(entry.get("name", "")),
            description=description,
            attrs=spec_attrs,
        )

    raise TypeError(f"Unsupported table spec entry type: {type(entry).__name__}")


def register_table(
    table: str,
    *,
    category: str = "timeseries",
    sort_keys: Optional[Iterable[str]] = None,
    timezone: Optional[str] = None,
    name: str = "",
    description: str = "",
    desc: str = "",
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = None,
    adj: Optional[str] = None,
    attrs: Optional[Dict[str, Any]] = None,
    **extra_attrs: Any,
) -> Callable[[Type[BaseProvider]], Type[BaseProvider]]:
    """
    类装饰器：为离线 Provider 声明单张支持的数据表及结构化识别属性。
    需配合顶层 @register_provider(...) 使用；支持在同一个类上叠加多行 @register_table(...)。
    """
    resolved_desc = description or desc
    resolved_attrs = _build_table_attrs(
        attrs=attrs,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj,
        extra_attrs=extra_attrs or None,
    )

    def decorator(provider_cls: Type[BaseProvider]) -> Type[BaseProvider]:
        pending = provider_cls.__dict__.get("_PENDING_TABLES")
        if pending is None:
            pending = []
            provider_cls._PENDING_TABLES = pending
        # Python 装饰器自底向上执行，使用头插以保留从上到下的声明顺序
        pending.insert(
            0,
            {
                "table": table,
                "category": category,
                "sort_keys": list(sort_keys) if sort_keys is not None else None,
                "timezone": timezone,
                "name": name,
                "description": resolved_desc,
                "attrs": resolved_attrs,
            },
        )
        return provider_cls

    return decorator


class ProviderManager:
    """
    驱动管理器，负责离线数据源与表规格的统一注册、实例化与缓存。
    """

    _instance = None
    _lock = threading.Lock()
    _providers: Dict[str, BaseProvider] = {}
    _provider_configs: Dict[str, Dict[str, Any]] = {}
    _registry: Dict[str, Union[BaseProvider, Type[BaseProvider]]] = {}
    _source_specs: Dict[str, SourceSpec] = {}
    _table_specs: Dict[str, TableSpec] = {}

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(ProviderManager, cls).__new__(cls)
        return cls._instance

    @classmethod
    def register_provider(
        cls,
        source: str,
        provider: Optional[Union[BaseProvider, Type[BaseProvider]]] = None,
        *,
        name: str = "",
        description: str = "",
        desc: str = "",
        timezone: Optional[str] = None,
        tables: Optional[Iterable[Union[TableSpec, Dict[str, Any], str]]] = None,
    ) -> Union[Any, Callable]:
        """
        注册数据源驱动及支持的表清单 (支持普通调用与类装饰器两种模式，可配合 @register_table 叠加使用)。

        Args:
            source: 数据源标识符 (如 'baostock' 或 table_id 末段)
            provider: BaseProvider 实例或子类 (若为 None 则返回类装饰器)
            name: 数据源显示名称
            description: 数据源描述
            tables: 该数据源支持的表定义列表 (可选，与类上 @register_table 声明合并)
        """
        if not source or not isinstance(source, str):
            raise ValueError("source must be a non-empty string.")

        resolved_desc = description or desc

        def _bind(target: Union[BaseProvider, Type[BaseProvider]]):
            with cls._lock:
                cls._registry[source] = target
                cls._providers.pop(source, None)
                cls._provider_configs.pop(source, None)
            cls._source_specs[source] = SourceSpec(
                source=source,
                name=name or source,
                description=resolved_desc,
            )

            # 清理该 source 旧表规格，避免重复注册残留
            for tid in [k for k, spec in cls._table_specs.items() if spec.source == source]:
                del cls._table_specs[tid]

            pending_entries: List[Union[TableSpec, Dict[str, Any], str]] = []
            if isinstance(target, type) and "_PENDING_TABLES" in target.__dict__:
                pending_entries.extend(target.__dict__["_PENDING_TABLES"])
                target._PENDING_TABLES = []
            if tables is not None:
                pending_entries.extend(tables)

            if pending_entries:
                spec_map: Dict[str, TableSpec] = {}
                for item in pending_entries:
                    spec = _normalize_table_spec(source, item, default_timezone=timezone)
                    existing_spec = cls._table_specs.get(spec.table_id)
                    if existing_spec is not None and existing_spec.source != source:
                        raise ValueError(
                            f"Table '{spec.table_id}' is already registered by source '{existing_spec.source}', "
                            f"cannot register for '{source}'."
                        )
                    spec_map[spec.table_id] = spec
                    cls._table_specs[spec.table_id] = spec
                target._REGISTERED_SOURCE = source
                target._REGISTERED_TABLES = spec_map
            else:
                existing_tables = target._REGISTERED_TABLES
                if isinstance(existing_tables, dict) and existing_tables:
                    updated_map: Dict[str, TableSpec] = {}
                    for tid, spec in existing_tables.items():
                        existing_spec = cls._table_specs.get(tid)
                        if existing_spec is not None and existing_spec.source != source:
                            raise ValueError(
                                f"Table '{tid}' is already registered by source '{existing_spec.source}', "
                                f"cannot register for '{source}'."
                            )
                        resolved_spec = (
                            replace(spec, timezone=timezone)
                            if timezone and spec.timezone == DEFAULT_TIMEZONE
                            else spec
                        )
                        updated_map[tid] = resolved_spec
                        cls._table_specs[tid] = resolved_spec
                    target._REGISTERED_TABLES = updated_map
            return target

        if provider is None:
            def decorator(provider_cls: Union[BaseProvider, Type[BaseProvider]]):
                return _bind(provider_cls)
            return decorator

        return _bind(provider)

    @classmethod
    def close_all(cls) -> None:
        """显式关闭并清空所有缓存的 Provider 实例（用于进程退出或测试清理）。"""
        with cls._lock:
            cached = list(cls._providers.values())
            cls._providers.clear()
            cls._provider_configs.clear()
        for inst in cached:
            try:
                inst.close()
            except Exception:
                pass

    @classmethod
    def ensure_builtin_provider(cls, source: str) -> None:
        """按需加载单个内置 Provider；缺失可选依赖时立即抛 ImportError（Fail-Fast）。"""
        module_path = _BUILTIN_PROVIDER_MODULES.get(source)
        if module_path is None:
            return
        with cls._lock:
            if source in cls._registry:
                return
        require_extra("providers", feature=f"内置数据源 '{source}'")
        importlib.import_module(module_path)

    @classmethod
    def ensure_builtin_providers(cls) -> None:
        """一次性校验 providers extra 并加载全部内置 Provider，避免同步/发现中途缺失依赖。"""
        require_extra("providers", feature="内置数据采集驱动 (providers)")
        for source, module_path in _BUILTIN_PROVIDER_MODULES.items():
            with cls._lock:
                already_loaded = source in cls._registry
            if not already_loaded:
                importlib.import_module(module_path)

    def get_provider_by_source(self, source: str, **kwargs) -> BaseProvider:
        """
        根据 source 标识符直接获取对应的 Provider 实例，自动合入顶层 providers 配置。
        - 无显式 kwargs：线程安全地复用共享实例；当配置快照变更时原子重建（不强杀在途旧实例）。
        - 显式传入 kwargs：返回独立临时实例，不污染或销毁共享缓存。
        """
        with self._lock:
            registered = source in self._registry
        if not registered and source in _BUILTIN_PROVIDER_MODULES:
            self.ensure_builtin_provider(source)
        with self._lock:
            if source not in self._registry:
                raise ValueError(f"Unsupported data source: {source}")
            target = self._registry[source]

        if isinstance(target, type):
            base_cfg = copy.deepcopy(settings.get_provider_config(source))
            sig = inspect.signature(target.__init__)
            accepts_var_kw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )

            def _filter_init_kwargs(cfg: Dict[str, Any]) -> Dict[str, Any]:
                return cfg if accepts_var_kw else {k: v for k, v in cfg.items() if k in sig.parameters}

            if kwargs:
                merged_kwargs = dict(base_cfg)
                merged_kwargs.update(kwargs)
                return target(**_filter_init_kwargs(merged_kwargs))

            cache_snapshot = {
                "provider": base_cfg,
                "proxy": settings.proxy.model_dump() if settings.proxy is not None else None,
            }
            with self._lock:
                if source in self._providers and self._provider_configs.get(source) == cache_snapshot:
                    return self._providers[source]
                new_inst = target(**_filter_init_kwargs(base_cfg))
                self._providers[source] = new_inst
                self._provider_configs[source] = cache_snapshot
                return new_inst

        with self._lock:
            self._providers[source] = target
        return target

    def get_provider(
        self,
        table_id: str,
        *,
        source: Optional[str] = None,
        **kwargs,
    ) -> BaseProvider:
        """
        根据 table_id 或显式 source 获取对应的 Provider。
        优先使用显式 source；未指定时从注册表 _table_specs 解析，未注册且未显式指定时报错。
        """
        if source is not None:
            resolved_source = source
        else:
            spec = self._table_specs.get(table_id)
            if spec is None:
                self.ensure_builtin_providers()
                spec = self._table_specs.get(table_id)
            if spec is None:
                raise ValueError(
                    f"Table '{table_id}' is not registered in ProviderManager and no explicit source was provided."
                )
            resolved_source = spec.source
        return self.get_provider_by_source(resolved_source, **kwargs)

    @classmethod
    def get_all_sources(cls) -> List[str]:
        """获取所有已注册的数据源标识符列表。"""
        return list(cls._registry.keys())

    @classmethod
    def get_source_spec(cls, source: str) -> Optional[SourceSpec]:
        """从注册表查询指定 source 的 SourceSpec。"""
        return cls._source_specs.get(source)

    @classmethod
    def list_source_specs(cls) -> List[SourceSpec]:
        """列出所有已注册数据源的 SourceSpec。"""
        return list(cls._source_specs.values())

    @classmethod
    def get_table_spec(cls, table_id: str) -> Optional[TableSpec]:
        """从注册表查询指定 table_id 的 TableSpec。"""
        return cls._table_specs.get(table_id)

    @classmethod
    def get_table_attrs(cls, table_id: str) -> Dict[str, Any]:
        """从注册表查询指定 table_id 的结构化属性字典，未注册时返回空字典。"""
        spec = cls._table_specs.get(table_id)
        return dict(spec.attrs) if spec is not None and spec.attrs else {}

    @classmethod
    def list_table_specs(cls, source: Optional[str] = None) -> List[TableSpec]:
        """列出所有已注册的表规格，可选按 source 过滤。"""
        specs = list(cls._table_specs.values())
        if source is not None:
            specs = [s for s in specs if s.source == source]
        return specs

    @classmethod
    def find_tables(
        cls,
        *,
        source: Optional[str] = None,
        category: Optional[str] = None,
        **attrs: Any,
    ) -> List[TableSpec]:
        """按 source、category 及结构化 attrs 子集检索匹配的已注册 TableSpec 列表。"""
        results: List[TableSpec] = []
        for spec in cls._table_specs.values():
            if source is not None and spec.source != source:
                continue
            if category is not None and spec.category != category:
                continue
            if any(spec.attrs.get(k) != v for k, v in attrs.items() if v is not None):
                continue
            results.append(spec)
        return results

    @classmethod
    def resolve_table_id(
        cls,
        *,
        source: Optional[str] = None,
        category: Optional[str] = None,
        **attrs: Any,
    ) -> str:
        """按结构化维度精确解析唯一 table_id；无匹配或存在多个候选时显式抛出 ValueError。"""
        matches = cls.find_tables(source=source, category=category, **attrs)
        if not matches:
            raise ValueError(
                f"No registered table matches source={source!r}, category={category!r}, attrs={attrs!r}."
            )
        if len(matches) > 1:
            candidates = [m.table_id for m in matches]
            raise ValueError(
                f"Ambiguous table query (source={source!r}, category={category!r}, attrs={attrs!r}); "
                f"candidates: {candidates}."
            )
        return matches[0].table_id


register_provider = ProviderManager.register_provider
