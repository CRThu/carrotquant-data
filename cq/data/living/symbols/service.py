"""
cq/data/living/symbols/service.py

标的代码池顺位发现、本地原子化 JSON 缓存与每日定时全量覆盖服务。
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.config.models import ProxyConfig
from cq.data.living.config.models import SymbolsConfig
from cq.data.living.symbols.base import BaseSymbolSource
from cq.data.living.symbols.sources import SymbolSourceRegistry
from cq.data.living.utils import atomic_write_json, is_cache_expired, run_cached_refresh, should_refresh_daily_cache
from cq.data.utils.time_utils import ts_to_iso


class SymbolPoolService:
    """
    标的代码池管理服务：
    - 支持本地 JSON 缓存载入与每日 update_at 全量原子覆盖；
    - sync() 严格按 SymbolsConfig.sources 顺位回退，首个返回非空列表的源即采信。
    """

    def __init__(
        self,
        config: Optional[SymbolsConfig] = None,
        *,
        pool_name: str = "default",
        sources: Optional[Sequence[BaseSymbolSource]] = None,
        refresh_retry_seconds: Optional[float] = None,
        max_stale_days: Optional[int] = 7,
        limiters: Optional[Any] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ):
        if config is None:
            raise ValueError("SymbolPoolService requires an explicit SymbolsConfig with timezone")
        if not config.timezone:
            raise ValueError("SymbolPoolService requires config.timezone (or LivingConfig calendar inheritance)")
        self.config = config
        self.pool_name = pool_name
        self._tz = ZoneInfo(self.config.timezone)
        self._explicit_sources = list(sources) if sources is not None else None
        retry_val = self.config.retry_interval_seconds if refresh_retry_seconds is None else refresh_retry_seconds
        self._refresh_retry_seconds = max(0.0, float(retry_val))
        self._max_stale_days = max_stale_days
        self._limiters = limiters
        self._proxy_config = proxy_config
        self._last_refresh_attempt_mono: Optional[float] = None
        self._symbols: List[str] = []
        self._names: Dict[str, str] = {}
        self._active_source: Optional[str] = None
        self._updated_at: Optional[str] = None
        self._last_error: Optional[str] = None

    @property
    def cache_path(self) -> Path:
        return Path(self.config.file)

    @property
    def symbols(self) -> List[str]:
        return list(self._symbols)

    @property
    def names(self) -> Dict[str, str]:
        return dict(self._names)

    @property
    def active_source(self) -> Optional[str]:
        return self._active_source

    def load(self) -> bool:
        """载入本地 JSON 缓存；缓存不存在时返回 False。"""
        path = self.cache_path
        if not path.is_file():
            return False

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        raw_names = data.get("names") or {}
        if isinstance(raw_names, dict) and raw_names:
            self._names = {
                str(k).strip(): str(v).strip()
                for k, v in raw_names.items()
                if str(k).strip() and str(v).strip()
            }
            self._symbols = sorted({str(k).strip() for k in raw_names.keys() if str(k).strip()})
        else:
            raw_symbols = data.get("symbols") or []
            self._symbols = sorted({str(s).strip() for s in raw_symbols if str(s).strip()})
            self._names = {}
        self._active_source = data.get("source")
        self._updated_at = data.get("updated_at")
        return bool(self._symbols)

    def is_cache_valid(self, now: Optional[datetime] = None) -> bool:
        """判断本地标的池缓存是否有效（非空且未超过 ``max_stale_days`` 失效上限）。"""
        if not self._symbols:
            return False
        if self.config.update_at is None:
            return True
        return not is_cache_expired(
            self._updated_at,
            self._max_stale_days,
            self.config.timezone,
            now=now,
        )

    def needs_refresh(self, now: Optional[datetime] = None) -> bool:
        """基于 update_at 判断本地标的池缓存是否需要执行每日全量刷新。"""
        return should_refresh_daily_cache(
            self._updated_at,
            self.config.update_at,
            self.config.timezone,
            now=now,
        )

    async def ensure_ready(
        self,
        *,
        save: bool = True,
        now: Optional[datetime] = None,
        respect_cooldown: bool = True,
    ) -> bool:
        """
        确保本地标的池已加载且在有效期内；空池、超期或到达刷新时间时自动执行同步，返回是否触发了同步。
        无有效缓存或已超 ``max_stale_days`` 失效时，全源失败直接抛错；未超期例行刷新失败打 error 日志并按冷却间隔重试。
        """
        did_sync, self._last_refresh_attempt_mono = await run_cached_refresh(
            is_loaded=bool(self._symbols),
            load_fn=self.load,
            is_valid_fn=lambda: self.is_cache_valid(now=now),
            needs_refresh_fn=lambda: self.needs_refresh(now=now),
            sync_fn=lambda: self.sync(save=save),
            last_attempt_mono=self._last_refresh_attempt_mono if respect_cooldown else None,
            retry_seconds=self._refresh_retry_seconds if respect_cooldown else 0.0,
            tag=f"Symbols:{self.pool_name}",
            on_error=lambda err: setattr(self, "_last_error", err),
        )
        return did_sync

    async def sync(self, *, save: bool = True) -> Dict[str, Any]:
        """按配置顺位依次拉取全市场标的池；首个成功返回非空列表即采信并全量原子覆盖本地缓存。"""
        if self._explicit_sources is not None:
            ordered_sources = list(self._explicit_sources)
            should_close = False
        else:
            sorted_cfgs = sorted(self.config.sources, key=lambda c: c.priority)
            create_kwargs: Dict[str, Any] = {"limiters": self._limiters}
            if self._proxy_config is not None:
                create_kwargs["proxy_config"] = self._proxy_config
            ordered_sources = [
                SymbolSourceRegistry.create(cfg, self.config.kind, **create_kwargs)
                for cfg in sorted_cfgs
            ]
            should_close = True

        if not ordered_sources:
            raise ValueError(f"SymbolsConfig '{self.pool_name}' sources must not be empty")

        errors: List[str] = []
        chosen_name: Optional[str] = None
        chosen_symbols: List[str] = []
        chosen_names: Dict[str, str] = {}

        for src in ordered_sources:
            src_name = getattr(src, "name", None) or getattr(src, "source_name", "unknown")
            try:
                if should_close:
                    async with src:
                        fetched = await src.fetch_symbols()
                else:
                    fetched = await src.fetch_symbols()

                unique = sorted({str(s).strip() for s in (fetched or {}) if str(s).strip()})
                if not unique:
                    raise RuntimeError("Empty symbol list")

                chosen_name = src_name
                chosen_symbols = unique
                chosen_names = {
                    s: str(fetched.get(s) or "").strip()
                    for s in unique
                }
                break
            except Exception as exc:
                errors.append(f"{src_name}: {exc}")
                logger.warning(f"[Symbols:{self.pool_name}] 源 '{src_name}' 拉取失败，尝试下一顺位备源: {exc}")

        if chosen_name is None:
            err_msg = f"All symbol sources failed for '{self.pool_name}': {errors}"
            self._last_error = err_msg
            raise RuntimeError(err_msg)

        self._symbols = chosen_symbols
        self._names = {s: name for s, name in chosen_names.items() if name}
        self._active_source = chosen_name
        self._last_error = None
        updated_at = ts_to_iso(
            int(datetime.now(self._tz).timestamp() * 1000),
            self.config.timezone,
        )
        self._updated_at = updated_at

        payload = {
            "version": 1,
            "pool": self.pool_name,
            "kind": self.config.kind,
            "timezone": self.config.timezone,
            "updated_at": updated_at,
            "source": chosen_name,
            "total_symbols": len(chosen_symbols),
            "names": chosen_names,
        }
        if save:
            atomic_write_json(self.cache_path, payload)
        return payload

    def get_status(self) -> Dict[str, Any]:
        """返回标的代码池健康状态摘要（供 LivingRuntime.get_health 聚合）。"""
        valid = self.is_cache_valid()
        return {
            "kind": self.config.kind,
            "source": self._active_source,
            "count": len(self._symbols),
            "valid": valid,
            "stale": bool(self._symbols) and not valid,
            "updated_at": self._updated_at,
            "last_error": self._last_error,
        }
