import time
from pathlib import Path
from typing import Any, Optional

import polars as pl

from cq.data.logger import get_logger
from ..config.settings import settings
from ..provider.provider_manager import ProviderManager
from ..utils.deps import require_extra
from ..storage.metadata import detect_parquet_layout, refresh_metadata_from_storage, resolve_table_dir
from ..storage.storage_factory import StorageFactory
from ..utils.time_utils import ts_to_iso, ts_to_str
from .metadata_manager import MetadataManager
from .sync_tracker import sync_tracker
from .table_lock import TableWriteLock
from .task_planner import TaskPlanner

logger = get_logger(__name__)

class SyncManager:
    """
    同步总管：串联规划、采集、落地、巡检、盖章整个流程。
    支持单次抓取、多格式并行落地。
    """

    def __init__(self, data_dir: str = None):
        # 内部自治实例化：基于配置中心
        self.data_dir = data_dir or settings.offline.storage.dir
        self.metadata_mgr = MetadataManager(self.data_dir)
        self.planner = TaskPlanner(self.metadata_mgr)
        self.provider_mgr = ProviderManager()

    def sync(
        self,
        table_ids: list[str] | str,
        formats: list[str] | str,
        start_date: str = None,
        end_date: str = None,
        force_refresh: bool = False,
        batch_size: int = None,
        symbol_limit: int = None,
        partition: str = None,
        provider_kwargs: dict = None
    ):
        """
        执行全自动化同步闭环。
        支持多表、多格式列表传入。

        Args:
            table_ids: 需要同步的表ID或列表
            formats: 需要存储的格式或列表
            start_date: 起始日期 (YYYY-MM-DD)
            end_date: 结束日期 (YYYY-MM-DD)
            force_refresh: 是否强制刷新水位线
            batch_size: 批处理大小 (默认 100)
            symbol_limit: 限制同步的证券数量 (常用于生成测试数据)
            partition: Parquet 分区策略 ('year', 'month', 'auto')
            provider_kwargs: 传递给 Provider 构造函数的额外参数 (如 TDXProvider 的 mode, vipdoc_dir)
        """
        if isinstance(table_ids, str):
            table_ids = [table_ids]
        if isinstance(formats, str):
            formats = [formats]

        # 入口统一预检 providers extra（进程级缓存，通过一次后零重复扫描）
        require_extra("providers", feature="SyncManager.sync")

        time_info = f"range=[{start_date or 'epoch_start'} -> {end_date or 'latest_now'}]"
        logger.info(f"[*] Starting orchestrated sync for {table_ids} into {formats} ({time_info}, batch_size={batch_size}, partition={partition}, force_refresh={force_refresh}, symbol_limit={symbol_limit})...")

        for table_id in table_ids:
            self._sync_single_table(table_id, formats, start_date, end_date, force_refresh, batch_size, symbol_limit, partition, provider_kwargs)

    def _sync_single_table(
        self,
        table_id: str,
        formats: list[str],
        start_date: str,
        end_date: str,
        force_refresh: bool,
        batch_size: int = None,
        symbol_limit: int = None,
        partition: str = None,
        provider_kwargs: dict = None
    ):
        """
        单表同步逻辑：一次拉取，多处落地。

        Args:
            table_id: 表标识符
            formats: 存储格式列表
            start_date: 起始日期
            end_date: 结束日期
            force_refresh: 是否强制刷新
            batch_size: 批处理大小
            symbol_limit: 限制同步的证券数量 (常用于生成测试数据)
            partition: 分区粒度
        """
        # 0. 在获取写锁与任务占位前先完成 Provider 解析与依赖预检（Fail-Fast），
        # 同时确保后续 partition="auto" 首次建表时能正确读取表规格中的 freq。
        existing_meta = None
        for fmt in formats:
            loaded = self.metadata_mgr.load(table_id, fmt)
            if loaded:
                existing_meta = loaded
                break

        try:
            if existing_meta is not None:
                declared_provider = existing_meta.get("provider")
                if not declared_provider:
                    logger.warning(f"[Sync] 表 '{table_id}' 的 provider 为 null，跳过同步更新。")
                    sync_tracker.start_task(table_id, message=f"正在准备同步 {table_id}...")
                    sync_tracker.finish_task(table_id, success=True, message="provider=null，已跳过更新")
                    return
                if str(declared_provider) == "living":
                    logger.warning(f"[Sync] 表 '{table_id}' 为实时表 (provider=living)，跳过离线同步更新。")
                    sync_tracker.start_task(table_id, message=f"正在准备同步 {table_id}...")
                    sync_tracker.finish_task(table_id, success=True, message="provider=living，已跳过离线更新")
                    return
                provider = self.provider_mgr.get_provider(
                    table_id, source=str(declared_provider), **(provider_kwargs or {})
                )
            else:
                provider = self.provider_mgr.get_provider(table_id, **(provider_kwargs or {}))
            category = provider.get_table_category(table_id)
        except ValueError as exc:
            logger.error(f"[Sync] 表 '{table_id}' 同步失败（{exc}）")
            sync_tracker.start_task(table_id, message=f"正在准备同步 {table_id}...")
            sync_tracker.finish_task(table_id, success=False, message=f"同步失败: {exc}", error_msg=str(exc))
            raise

        storages = {}
        table_lock = TableWriteLock(self.data_dir, table_id, blocking=False)
        table_lock.acquire()
        sync_tracker.start_task(table_id, message=f"正在准备同步 {table_id}...")

        try:
            # 1. 契约化解析 effective_batch_size 与 effective_partition（此时内置 Provider 规格已就绪）
            if batch_size is not None:
                effective_batch_size = batch_size
            else:
                effective_batch_size = 100

            if partition is not None and partition.lower() != "auto":
                effective_partition = partition.lower()
            else:
                old_meta = self.metadata_mgr.load(table_id, "parquet")
                _, detected = detect_parquet_layout(
                    resolve_table_dir(self.data_dir, table_id, "parquet", format_suffix=True),
                    old_meta,
                )
                if detected in ("day", "month", "year"):
                    effective_partition = detected
                else:
                    spec_freq = ProviderManager.get_table_attrs(table_id).get("freq")
                    if spec_freq == "tick":
                        effective_partition = "day"
                    elif spec_freq in ("1m", "5m"):
                        effective_partition = "month"
                    else:
                        effective_partition = "year"

            reg_src = getattr(provider, "_REGISTERED_SOURCE", None)
            spec = ProviderManager.get_table_spec(table_id)
            provider_source = (
                reg_src
                if isinstance(reg_src, str) and reg_src
                else (
                    spec.source
                    if spec is not None and spec.source
                    else (
                        str(existing_meta["provider"])
                        if existing_meta and existing_meta.get("provider")
                        else None
                    )
                )
            )
            
            # 3. 获取所有目标存储引擎并重置未提交暂存
            storages = {
                fmt: StorageFactory.get_storage(fmt, self.data_dir, category=category, partition=effective_partition if fmt == "parquet" else None)
                for fmt in formats
            }
            for storage in storages.values():
                storage.category = category
                storage.cleanup(table_id)
            
            # 4. 自动发现全量代码
            symbols = provider.get_all_symbols(table_id)
            
            # 限制代码数量
            if symbol_limit:
                symbols = symbols[:symbol_limit]
                logger.info(f"[*] Symbol limit applied: {symbol_limit}")
            
            # 5. 规划补丁
            raw_provider_tz = provider.get_table_timezone(table_id) if hasattr(provider, "get_table_timezone") else None
            table_tz = (
                str(existing_meta["timezone"]).strip()
                if existing_meta and isinstance(existing_meta.get("timezone"), str) and existing_meta["timezone"].strip()
                else (
                    raw_provider_tz.strip()
                    if isinstance(raw_provider_tz, str) and raw_provider_tz.strip()
                    else (spec.timezone.strip() if spec is not None and isinstance(spec.timezone, str) and spec.timezone.strip() else "UTC")
                )
            )
            sync_tracker.update_progress(table_id, current=0, total=len(symbols), message=f"正在规划 {len(symbols)} 个代码的数据水位线...")
            tasks = self.planner.plan(table_id, formats, symbols, start_date, end_date, force_refresh=force_refresh, tz=table_tz)
            total_tasks = len(tasks)
            if tasks:
                start_ts_min = min(t['start'] for t in tasks)
                end_ts_max = max(t['end'] for t in tasks)
                time_range_desc = f"[{ts_to_str(start_ts_min, display_tz=table_tz)} -> {ts_to_str(end_ts_max, display_tz=table_tz)}]"
            else:
                time_range_desc = "None (本地已是最新)"
            sync_tracker.update_progress(table_id, current=0, total=total_tasks, message=f"规划完成: 需补全 {total_tasks} 个代码 {time_range_desc}")
            logger.info(f"[*] Task planning finished for {table_id}. {total_tasks}/{len(symbols)} symbols need to be patched. Time range: {time_range_desc}")
            
            # 6. 执行采集与落地循环
            last_success_df = None
            success_count = 0
            data_written = False
            # fields 表为非时变全量截面快照：未传 symbol_limit 时默认走 overwrite 原子替换，防止已剔除标的残留
            mode_to_use = "overwrite" if (force_refresh or (category == "fields" and not symbol_limit)) else "append"
            # CSV 无分片暂存机制，fields 全量覆盖时先聚合各批 DataFrame，全部成功后再一次性原子覆写 data.csv
            defer_csv_fields_overwrite = (
                category == "fields" and mode_to_use == "overwrite" and "csv" in storages
            )
            csv_fields_batches: list[pl.DataFrame] = []
            
            # 将任务切分为批次 (使用契约解析出的 effective_batch_size)
            for batch_idx in range(0, total_tasks, effective_batch_size):
                batch_tasks = tasks[batch_idx : batch_idx + effective_batch_size]
                batch_dfs = []
                
                logger.info(f"[BATCH] Processing batch {batch_idx//effective_batch_size + 1} ({len(batch_tasks)} symbols)")
                
                for j, task in enumerate(batch_tasks):
                    symbol = task['symbol']
                    start_ts = task['start']
                    end_ts = task['end']
                    
                    # 实时进度 Log 与 命令行动态提示信息更新
                    current_idx = batch_idx + j + 1
                    s_str = ts_to_str(start_ts, display_tz=table_tz)
                    e_str = ts_to_str(end_ts, display_tz=table_tz)
                    msg_text = f"正在抓取 {symbol} ({current_idx}/{total_tasks}) [{s_str} -> {e_str}]"
                    sync_tracker.update_progress(table_id, current=current_idx, total=total_tasks, current_symbol=symbol, message=msg_text)
                    logger.info(f"[PROGRESS] {table_id} | {current_idx}/{total_tasks} | {symbol} | [{s_str} -> {e_str}]")
                    
                    try:
                        # Step 1: Provider 采集标准化数据
                        df = provider.fetch(table_id, symbol, start_ts, end_ts)
                        
                        if last_success_df is None or not df.is_empty():
                            last_success_df = df
                        
                        if not df.is_empty():
                            batch_dfs.append(df)
                            logger.debug(f"[Sync] {symbol} 下载成功 ({len(df)} rows)")
                        else:
                            logger.debug(f"[Sync] {symbol} (No new data)")
                        
                        success_count += 1
                    except Exception as e:
                        # 失败策略：标记失败与错误信息并抛出异常，停止任务
                        logger.error(f"[Sync] {symbol} 失败，执行 Fail-Fast 策略: {e}")
                        sync_tracker.finish_task(table_id, success=False, message=f"抓取 {symbol} 失败: {e}", error_msg=str(e))
                        raise e
                
                # Step 2: 批次内存聚合与多路分片暂存下沉 (写入独立分片，消除 OOM 与写放大)
                if batch_dfs:
                    big_df = pl.concat(batch_dfs)
                    
                    # 获取表类别 (timeseries / events / fields) 和排序键
                    category = provider.get_table_category(table_id)
                    sort_keys = provider.get_sort_keys(table_id)
                    
                    sync_tracker.update_progress(table_id, current=current_idx, total=total_tasks, current_symbol=symbol, message=f"正在暂存 {len(batch_dfs)} 个代码数据至 {formats}...")

                    for fmt, storage in storages.items():
                        if defer_csv_fields_overwrite and fmt == "csv":
                            csv_fields_batches.append(big_df)
                            continue
                        logger.debug(f"[BATCH] Writing partition batch to storage: {fmt} (category={category})")
                        # 批处理循环中：直接写入分片，避免中间过程重复大文件合并与 OOM
                        if category in ("events", "fields"):
                            storage.write_event(table_id, big_df, sort_keys=sort_keys)
                        else:
                            # 默认为 TS
                            storage.write_series(table_id, big_df)
                    
                    data_written = True
                    logger.info(f"[BATCH] Aggregated {len(batch_dfs)} symbols, total {len(big_df)} rows written to {formats}.")
                    batch_dfs.clear()
                    del big_df

                # 每批暂存落盘后通知驱动按批释放上游本地缓存，避免全量同步期间本地缓存爆盘
                provider.on_batch_written(table_id, [t["symbol"] for t in batch_tasks])

            # 全表所有批次成功采集并暂存后，统一触发流式合并与排序刷盘 (Finalize)
            if data_written:
                sort_keys = provider.get_sort_keys(table_id) if category in ("events", "fields") else None
                if defer_csv_fields_overwrite and csv_fields_batches:
                    full_csv_df = (
                        pl.concat(csv_fields_batches)
                        if len(csv_fields_batches) > 1
                        else csv_fields_batches[0]
                    )
                    storages["csv"].write_event(
                        table_id,
                        full_csv_df,
                        mode="overwrite",
                        sort_keys=sort_keys,
                    )
                    csv_fields_batches.clear()
                for fmt, storage in storages.items():
                    logger.info(f"[*] Finalizing staged partitions for {table_id} ({fmt}, mode={mode_to_use})...")
                    def _on_finalize_progress(stage_name: str, cur: int, total: int):
                        msg = f"[收敛落盘] 正在合并 {stage_name} ({cur}/{total})..."
                        sync_tracker.update_progress(table_id, current=total_tasks, total=total_tasks, message=msg)

                    storage.finalize(
                        table_id,
                        mode=mode_to_use,
                        sort_keys=sort_keys,
                        progress_callback=_on_finalize_progress,
                    )

            # 统一更新元数据水位线，防止中途中断导致水位线虚高
            for fmt, storage in storages.items():
                self._update_metadata(
                    table_id,
                    fmt,
                    storage,
                    last_success_df,
                    data_written,
                    force_refresh,
                    provider_source=provider_source,
                    tz_name=table_tz,
                )
            
            if total_tasks == 0:
                finish_msg = "本地数据已是最新 (无需补全)"
            else:
                finish_msg = f"已成功同步完成 ({success_count}/{total_tasks} 代码)"

            sync_tracker.finish_task(table_id, success=True, message=finish_msg)
            logger.info(f"[+] Sync finished for {table_id}. {finish_msg}")
        except Exception as err:
            # 发生异常时，清理各存储引擎未提交的暂存分片，杜绝脏文件残留
            for fmt, storage in storages.items():
                try:
                    storage.cleanup(table_id)
                except Exception:
                    pass
            sync_tracker.finish_task(table_id, success=False, message=f"同步中断: {err}", error_msg=str(err))
            raise err
        finally:
            table_lock.release()

    def _update_metadata(
        self,
        table_id: str,
        format: str,
        storage: Any,
        last_success_df: pl.DataFrame,
        data_written: bool,
        force_refresh: bool,
        provider_source: Optional[str] = None,
        tz_name: Optional[str] = None,
    ):
        """执行物理巡检并更新元数据"""
        logger.info(f"[*] Updating metadata for {table_id} ({format})...")
        old_metadata = self.metadata_mgr.load(table_id, format)
        if not data_written and old_metadata and not force_refresh:
            logger.debug(f"[*] No new data written and metadata exists for {table_id} | {format}. Skipping metadata update.")
            return

        spec = ProviderManager.get_table_spec(table_id)
        spec_attrs = dict(spec.attrs) if spec is not None and spec.attrs else None

        updated = refresh_metadata_from_storage(
            Path(self.data_dir),
            table_id,
            format,
            storage,
            category=storage.category,
            df_hint=last_success_df,
            tz_name=tz_name,
            meta_mgr=self.metadata_mgr,
            provider=provider_source,
            attrs=spec_attrs if spec_attrs else old_metadata.get("attrs") if old_metadata else None,
        )
        if updated is None:
            if not old_metadata:
                logger.warning(f"[!] No data found for {table_id} | {format} on disk. Skipping metadata creation.")
            else:
                logger.debug(f"[*] Total bars is 0, but metadata already exists for {table_id} | {format}. Keeping existing metadata.")
            return
        logger.info(f"[+] Metadata updated for {table_id} | {format}")


def sync(
    table_ids: list[str] | str,
    formats: list[str] | str = "parquet",
    start_date: str = None,
    end_date: str = None,
    force_refresh: bool = False,
    batch_size: int = None,
    symbol_limit: int = None,
    partition: str = None,
    data_dir: str = None,
    provider_kwargs: dict = None
):
    """
    触发全自动化同步闭环的快捷函数
    
    Args:
        table_ids: 表 ID 或表 ID 列表
        formats: 落地格式 ('parquet', 'csv', 或 ['parquet', 'csv'])
        start_date: 起始日期 ('YYYY-MM-DD')
        end_date: 结束日期 ('YYYY-MM-DD')
        force_refresh: 是否强制全量覆盖刷新
        batch_size: 批处理数量 (默认 100)
        symbol_limit: 限制处理的证券数
        partition: 分区策略 ('year', 'month', 'auto')
        data_dir: 自定义数据存储根目录
        provider_kwargs: 传递给 Provider 的选项字典
    """
    sm = SyncManager(data_dir=data_dir)
    return sm.sync(
        table_ids=table_ids,
        formats=formats,
        start_date=start_date,
        end_date=end_date,
        force_refresh=force_refresh,
        batch_size=batch_size,
        symbol_limit=symbol_limit,
        partition=partition,
        provider_kwargs=provider_kwargs
    )
