"""
cq/data/service/context.py

Offline 显式运行时上下文 (OfflineContext)。
将配置、读写服务与同步总管绑定至独立实例，避免隐式依赖全局 settings 单例，
实现与 LivingRuntime 对称的显式依赖注入体验。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import polars as pl

from cq.data.config.app import AppConfig, load_config
from cq.data.config.models import OfflineConfig, ProxyConfig
from cq.data.service.reader import DataReader
from cq.data.service.writer import DataWriter
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.sync_manager import SyncManager


class OfflineContext:
    """Offline 显式上下文容器（读写与存储目录隔离；sync_configured 底层 Provider 实例化当前仍经全局 ProviderManager 读取 settings）。"""

    def __init__(self, config: Optional[Union[AppConfig, OfflineConfig, str, Path]] = None) -> None:
        mount_list: List[str] = []
        self.app: Optional[AppConfig] = None
        self.proxy: Optional[ProxyConfig] = None
        self.providers: Dict[str, Dict[str, Any]] = {}
        if config is None:
            self.config = OfflineConfig()
        elif isinstance(config, (str, Path)):
            app_cfg = load_config(config)
            self.app = app_cfg
            self.config = app_cfg.offline
            self.proxy = app_cfg.proxy
            self.providers = {k: dict(v) for k, v in app_cfg.providers.items()}
            mount_list = list(app_cfg.mounts)
        elif isinstance(config, AppConfig):
            self.app = config
            self.config = config.offline
            self.proxy = config.proxy
            self.providers = {k: dict(v) for k, v in config.providers.items()}
            mount_list = list(config.mounts)
        elif isinstance(config, OfflineConfig):
            self.config = config
        else:
            raise TypeError(f"Unsupported config type for OfflineContext: {type(config)!r}")

        self.data_dir = Path(self.config.storage.dir)
        self.mount_dirs: List[Path] = [Path(m) for m in mount_list]
        self.metadata_mgr = MetadataManager(str(self.data_dir))
        self.reader = DataReader(data_dir=self.data_dir, mount_dirs=self.mount_dirs)
        self.metadata_reader = MetadataReader(data_dir=self.data_dir, mount_dirs=self.mount_dirs)
        self.writer = DataWriter(data_dir=str(self.data_dir))
        self.sync_manager = SyncManager(data_dir=str(self.data_dir))

    def read(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.DataFrame:
        """基于当前上下文读取表数据（自动路由 timeseries / events / fields）。"""
        actual_fmt = self.reader._determine_format(table_id, format)
        category = self.reader._get_table_category(table_id, actual_fmt)
        if category in ("events", "fields"):
            return self.reader.read_events(
                table_id=table_id,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                columns=columns,
                format=format,
            )
        return self.reader.read_series(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
        )

    def list_tables(self, format: str = "auto"):
        """列出当前上下文目录下所有已存储表及其类别（与 python_api.list_tables 契约一致）。"""
        series = self.metadata_reader.list_series_tables(format=format)
        events = self.metadata_reader.list_event_tables(format=format)
        fields = self.metadata_reader.list_field_tables(format=format)
        return (
            [{"table_id": t, "category": "timeseries"} for t in series]
            + [{"table_id": t, "category": "events"} for t in events]
            + [{"table_id": t, "category": "fields"} for t in fields]
        )

    def sync_configured(
        self,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        force_refresh: bool = False,
        symbol_limit: Optional[int] = None,
    ) -> List[str]:
        """按 OfflineConfig.sync 中声明的启用任务依次执行增量同步，返回已同步表列表。"""
        synced: List[str] = []
        for job in self.config.sync:
            if not job.enabled:
                continue
            self.sync_manager.sync(
                table_ids=[job.table],
                formats=job.formats,
                start_date=start_date,
                end_date=end_date,
                force_refresh=force_refresh,
                batch_size=job.batch_size,
                symbol_limit=symbol_limit,
                partition=job.partition,
            )
            synced.append(job.table)
        return synced
