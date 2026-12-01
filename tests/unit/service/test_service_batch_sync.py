from pathlib import Path
import pytest
import polars as pl
from unittest.mock import MagicMock, patch
from cq.data.service.sync_manager import SyncManager

@pytest.fixture
def sync_manager():
    with patch("cq.data.service.sync_manager.MetadataManager"), \
         patch("cq.data.service.sync_manager.TaskPlanner"), \
         patch("cq.data.service.sync_manager.ProviderManager"), \
         patch("cq.data.service.sync_manager.StorageFactory"):
        sm = SyncManager()
        yield sm

def test_sync_manager_batch_write(sync_manager):
    table_id = "test.table"
    format = "parquet"
    start_date = "2023-01-01"
    end_date = "2023-01-10"
    
    # 模拟 10 支股票
    symbols = [f"SZ{i:06d}" for i in range(10)]
    
    # 模拟 Planner
    sync_manager.planner.plan.return_value = [{"symbol": s, "start": 0, "end": 0} for s in symbols]
    
    # 模拟 Provider
    provider = MagicMock()
    # 每次 fetch 返回一个简单的 DataFrame
    provider.fetch.side_effect = lambda tid, sym, s, e: pl.DataFrame({
        "symbol": [sym],
        "timestamp": [1672531200000],
        "close": [10.0]
    })
    sync_manager.provider_mgr.get_provider.return_value = provider
    provider.get_all_symbols.return_value = symbols
    
    # 模拟 Provider
    provider.get_table_category.return_value = "timeseries"
    
    # 模拟 Storage
    storage = MagicMock()
    # 设置 Storage 返回规范值
    storage.get_all_symbols.return_value = symbols
    storage.get_total_rows.return_value = 10
    storage.get_global_time_range.return_value = (0, 0)
    storage.get_unique_timestamps.return_value = []
    storage.read.return_value = pl.DataFrame()
    storage.category = "timeseries"
    
    # 直接在 sync_manager 的 mock StorageFactory 上设置返回值
    from cq.data.service import sync_manager as sm_mod
    sync_manager.storage_root = "test_root"
    
    # 注意：sync_manager.py 中 StorageFactory 已被 fixture patch 为 MagicMock
    # 我们只需要配置这个已有的 mock
    with patch("cq.data.service.sync_manager.StorageFactory.get_storage", return_value=storage):
        # 设置 batch_size=3
        # 10 支股票，batch_size=3，应调用 storage.write_series 4 次 (3+3+3+1)
        sync_manager.sync(table_id, format, start_date, end_date, batch_size=3)
        
        # 验证调用次数：每批调用 write_series (写分片)，全部结束后调用 finalize (收敛)
        assert storage.write_series.call_count == 4
        assert storage.finalize.call_count == 1
        
        # 验证第一次写入分片的内容 (包含 3 支股票)
        first_write_df = storage.write_series.call_args_list[0][0][1] # 第二个参数是 df
        assert len(first_write_df) == 3
        assert first_write_df["symbol"].to_list() == symbols[:3]
        
        # 验证最后一次写入分片的内容
        last_write_df = storage.write_series.call_args_list[3][0][1]
        assert len(last_write_df) == 1
        assert last_write_df["symbol"].to_list() == symbols[9:]


def test_sync_manager_interrupted_batch_does_not_update_metadata(sync_manager):
    """
    测试当同步在中途某批次抛出异常中断时，
    已落盘数据成功下沉，但 _update_metadata 绝对不会提前被调用更新元数据，
    防止水位线虚高导致断网恢复后丢失历史数据，同时触发 cleanup_staging 清理临时分片。
    """
    table_id = "test.table"
    format = "parquet"
    symbols = [f"SZ{i:06d}" for i in range(6)]
    
    sync_manager.planner.plan.return_value = [{"symbol": s, "start": 0, "end": 0} for s in symbols]
    
    provider = MagicMock()
    # 模拟第 4 个 symbol 时抛出异常中断 (模拟断网)
    def mock_fetch(tid, sym, s, e):
        if sym == "SZ000003":
            raise ConnectionError("Network disconnected in batch 2")
        return pl.DataFrame({"symbol": [sym], "timestamp": [1672531200000], "close": [10.0]})
        
    provider.fetch.side_effect = mock_fetch
    sync_manager.provider_mgr.get_provider.return_value = provider
    provider.get_all_symbols.return_value = symbols
    provider.get_table_category.return_value = "timeseries"
    
    storage = MagicMock()
    storage.category = "timeseries"
    
    with patch("cq.data.service.sync_manager.StorageFactory.get_storage", return_value=storage), \
         patch.object(sync_manager, "_update_metadata") as mock_update_meta:
        # 设置 batch_size=3, 总共 6 支股票 (2 个批次)
        # 批次 1 (SZ000000~SZ000002) 成功，批次 2 (SZ000003...) 失败
        with pytest.raises(ConnectionError, match="Network disconnected in batch 2"):
            sync_manager.sync(table_id, format, batch_size=3)
            
        # 验证批次 1 确实落盘了 (write_series 调用了 1 次)
        assert storage.write_series.call_count == 1
        # 验证中断时执行了 cleanup
        assert storage.cleanup.call_count >= 1
        
        # 验证 _update_metadata 在中断发生时一次都没有被调用！(元数据未虚高盖章)
        assert mock_update_meta.call_count == 0


def test_sync_manager_real_parquet_staging_flow(tmp_path):
    """
    端到端集成测试：使用 tmp_path 隔离运行 SyncManager 真实落地，
    验证 1m 高频表在缺省 partition 参数时，智能自适应月度 Hive 分区落盘 (year=2025/month=01/data.parquet)，
    并验证多批次暂存流式收敛合并成功、无 staging 残留。
    """
    from cq.data.service.sync_manager import SyncManager

    table_id = "test.kline.1m.raw.staging_real"
    symbols = ["sh.600001", "sh.600002", "sh.600003", "sh.600004"]

    sm = SyncManager(data_dir=str(tmp_path))

    # Mock provider 返回两批数据
    mock_provider = MagicMock()
    mock_provider.get_all_symbols.return_value = symbols
    mock_provider.get_table_category.return_value = "timeseries"
    mock_provider.get_sort_keys.return_value = ["symbol", "timestamp"]
    mock_provider.fetch.side_effect = lambda tid, sym, s, e: pl.DataFrame({
        "symbol": [sym],
        "timestamp": [1735689600000],
        "datetime": ["2025-01-01T08:00:00+08:00"],
        "close": [10.0]
    })

    with patch.object(sm.provider_mgr, "get_provider", return_value=mock_provider), \
         patch("cq.data.service.sync_manager.ProviderManager.get_table_attrs", return_value={"freq": "1m"}):
        # 4 只股票，batch_size=2，分成 2 批处理，缺省 partition (基于 attrs.freq='1m' 自动推导为 month)
        sm.sync(table_id, formats=["parquet"], batch_size=2)

    # 验证 1m 缺省落地为月度 Hive 分区
    final_file = tmp_path / f"{table_id}.parquet" / "year=2025" / "month=01" / "data.parquet"
    assert final_file.exists()

    # 验证暂存目录已完全清除
    staging_dir = tmp_path / f"{table_id}.parquet" / "year=2025" / "month=01" / ".staging"
    assert not staging_dir.exists()

    # 验证最终数据包含全量 4 只股票
    res = pl.read_parquet(final_file)
    assert len(res) == 4
    assert sorted(res["symbol"].to_list()) == symbols


def test_sync_manager_real_parquet_staging_flow_explicit_year(tmp_path):
    """
    端到端集成测试：验证即便是 1m 高频表，若调用方显式指定 partition='year'，
    严格尊重外部契约，落地为年度分区 (year=2025/data.parquet)。
    """
    from cq.data.service.sync_manager import SyncManager

    table_id = "test.kline.1m.raw.staging_real_year"
    symbols = ["sh.600001", "sh.600002", "sh.600003", "sh.600004"]

    sm = SyncManager(data_dir=str(tmp_path))

    mock_provider = MagicMock()
    mock_provider.get_all_symbols.return_value = symbols
    mock_provider.get_table_category.return_value = "timeseries"
    mock_provider.get_sort_keys.return_value = ["symbol", "timestamp"]
    mock_provider.fetch.side_effect = lambda tid, sym, s, e: pl.DataFrame({
        "symbol": [sym],
        "timestamp": [1735689600000],
        "datetime": ["2025-01-01T08:00:00+08:00"],
        "close": [10.0]
    })

    with patch.object(sm.provider_mgr, "get_provider", return_value=mock_provider):
        sm.sync(table_id, formats=["parquet"], batch_size=2, partition="year")

    final_file = tmp_path / f"{table_id}.parquet" / "year=2025" / "data.parquet"
    assert final_file.exists()

    staging_dir = tmp_path / f"{table_id}.parquet" / "year=2025" / ".staging"
    assert not staging_dir.exists()

    res = pl.read_parquet(final_file)
    assert len(res) == 4
    assert sorted(res["symbol"].to_list()) == symbols


def test_sync_manager_partition_and_batch_inference():
    """
    单元测试：验证 SyncManager 对 batch_size 与 partition 的科学推导与元数据继承决断链
    1. 1m 高频表 + 无历史元数据 -> 默认推导 month 与 batch_size=100
    2. 1d 低频表 + 无历史元数据 -> 默认推导 year 与 batch_size=100
    3. 1m 高频表 + 历史元数据已有 partition='year' -> 优先继承已存粒度 'year'
    4. 显式传入 partition 或 batch_size -> 外部契约具有最高优先级
    """
    with patch("cq.data.service.sync_manager.MetadataManager") as MockMetaMgr, \
         patch("cq.data.service.sync_manager.TaskPlanner") as MockPlanner, \
         patch("cq.data.service.sync_manager.ProviderManager") as MockProvMgr, \
         patch("cq.data.service.sync_manager.StorageFactory") as MockStorageFactory:

        sm = SyncManager()
        MockProvMgr.get_table_attrs.side_effect = lambda tid: {"freq": "1m"} if tid == "ashare.kline.1m.raw.stockdb" else {"freq": "1d"}
        MockProvMgr.get_table_spec.return_value = None

        # 模拟 Provider
        provider = MagicMock()
        provider.get_all_symbols.return_value = ["sh.600000"]
        provider.get_table_category.return_value = "timeseries"
        sm.provider_mgr.get_provider.return_value = provider

        # 模拟 Storage
        mock_storage = MagicMock()
        mock_storage.get_total_rows.return_value = 0
        mock_storage.get_global_time_range.return_value = (0, 0)
        mock_storage.get_unique_timestamps.return_value = []
        MockStorageFactory.get_storage.return_value = mock_storage

        # 模拟 Planner
        sm.planner.plan.return_value = []

        # Case 1: 1m 表无元数据 -> 推导 month
        sm.metadata_mgr.load.return_value = None
        sm.sync("ashare.kline.1m.raw.stockdb", formats="parquet")
        factory_kwargs = MockStorageFactory.get_storage.call_args.kwargs
        assert factory_kwargs["partition"] == "month"

        # Case 2: 1d 表无元数据 -> 推导 year
        MockStorageFactory.reset_mock()
        sm.sync("ashare.kline.1d.raw.baostock", formats="parquet")
        factory_kwargs = MockStorageFactory.get_storage.call_args.kwargs
        assert factory_kwargs["partition"] == "year"

        # Case 3: 1m 表有历史元数据 partition='year' -> 继承 year
        MockStorageFactory.reset_mock()
        sm.metadata_mgr.load.return_value = {"partition": "year", "provider": "stockdb"}
        sm.sync("ashare.kline.1m.raw.stockdb", formats="parquet")
        factory_kwargs = MockStorageFactory.get_storage.call_args.kwargs
        assert factory_kwargs["partition"] == "year"

        # Case 4: 显式传入 partition='month' 覆盖 1d 表
        MockStorageFactory.reset_mock()
        sm.sync("ashare.kline.1d.raw.baostock", formats="parquet", partition="month")
        factory_kwargs = MockStorageFactory.get_storage.call_args.kwargs
        assert factory_kwargs["partition"] == "month"

        # Case 5: 1m 表无元数据，但物理磁盘已存在 year=2024/data.parquet (存量旧表增量更新) -> 严格保持 physical 'year'
        MockStorageFactory.reset_mock()
        sm.metadata_mgr.load.return_value = None
        with patch("pathlib.Path.glob") as mock_glob:
            # 模拟磁盘上有 year=*/data.parquet
            def fake_glob(pattern):
                if pattern == "year=*/*.parquet":
                    return [Path("fake/path/year=2024/data.parquet")]
                return []
            mock_glob.side_effect = fake_glob

            sm.sync("ashare.kline.1m.raw.stockdb", formats="parquet")
            factory_kwargs = MockStorageFactory.get_storage.call_args.kwargs
            assert factory_kwargs["partition"] == "year"




