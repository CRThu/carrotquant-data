import pytest
import polars as pl
from pathlib import Path
from unittest.mock import MagicMock, patch
from cq.data.service.sync_manager import SyncManager
from cq.data.provider.base import BaseProvider
from cq.data.utils.time_utils import parse_date_to_ts, align_to_day_end

class FakeProvider(BaseProvider):
    """模拟数据源驱动"""
    def get_supported_tables(self):
        return ["ashare.kline.1d.adj.baostock"]

    def get_all_symbols(self, table_id):
        return ["sh.600000", "sz.000001"]

    def get_table_category(self, table_id):
        return "timeseries"

    def get_sort_keys(self, table_id):
        return ["timestamp"]

    def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
        data = {
            "timestamp": [start_date, end_date],
            "datetime": ["2024-01-01T00:00:00.000", "2024-01-02T00:00:00.000"],
            "symbol": [symbol] * 2,
            "close": [10.0, 11.0]
        }
        if start_date <= end_date:
            return pl.DataFrame(data)
        return pl.DataFrame()

def test_sync_full_flow(temp_data_dir):
    """
    测试 SyncManager 全链路流程：全量下载 -> 增量下载 -> 物理巡检 -> 元数据盖章
    """
    table_id = "ashare.kline.1d.adj.baostock"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            # --- Step 1: 第一次同步 (全量) ---
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            # 验证元数据
            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            expected_end_ts = align_to_day_end(parse_date_to_ts("2024-01-02"))
            actual_end_ts = metadata["statistics"]["end_timestamp"]
            assert actual_end_ts == expected_end_ts

            # --- Step 2: 第二次同步 (增量) ---
            # Mock fetch 以验证传入参数
            original_fetch = fake_provider.fetch
            def mock_fetch(tid, sym, start, end, **kwargs):
                # 增量同步应该从本地结束时间开始
                expected_start = parse_date_to_ts("2024-01-02")
                assert start == expected_start, f"预期 {expected_start}，实际 {start}"
                return original_fetch(tid, sym, start, end, **kwargs)

            fake_provider.fetch = MagicMock(side_effect=mock_fetch)

            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-05")

            # 验证总行数
            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            # 2 symbol × 4 timestamps each (no overlap between first and incremental fetch) = 8
            assert metadata["statistics"]["total_rows"] == 8
            assert metadata["statistics"]["symbol_count"] == 2

            # --- Step 3: 验证物理巡检与元数据 1:1 匹配 ---
            from cq.data.storage.csv_storage import CSVStorage
            storage = CSVStorage(str(temp_data_dir), format_suffix=True)
            total_disk_bars = storage.get_total_rows(table_id)
            assert total_disk_bars == metadata["statistics"]["total_rows"]

def test_sync_incremental_logic(temp_data_dir):
    """
    测试增量同步逻辑：验证本地已有数据时的补丁计算
    """
    table_id = "ashare.kline.1d.adj.baostock"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            # --- 先同步 2024-01-01 到 2024-01-02 ---
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            # --- 再同步 2024-01-01 到 2024-01-05 ---
            # Mock fetch 验证增量逻辑
            original_fetch = fake_provider.fetch
            call_count = 0

            def mock_fetch(tid, sym, start, end, **kwargs):
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    # 增量同步应该从本地结束时间开始
                    expected_start = parse_date_to_ts("2024-01-02")
                    assert start == expected_start
                return original_fetch(tid, sym, start, end, **kwargs)

            fake_provider.fetch = MagicMock(side_effect=mock_fetch)

            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-05")

            # 验证增量同步后数据量
            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            assert metadata["statistics"]["total_rows"] == 8

def test_sync_force_refresh(temp_data_dir):
    """
    测试强制刷新模式：忽略本地水位，直接覆盖
    """
    table_id = "ashare.kline.1d.adj.baostock"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            # --- 先同步一次 ---
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            # --- 强制刷新同一时间范围 ---
            original_fetch = fake_provider.fetch
            def mock_fetch(tid, sym, start, end, **kwargs):
                # 强制刷新应该直接使用请求的时间范围
                expected_start = parse_date_to_ts("2024-01-01")
                expected_end = align_to_day_end(parse_date_to_ts("2024-01-02"))
                assert start == expected_start
                assert end == expected_end
                return original_fetch(tid, sym, start, end, **kwargs)

            fake_provider.fetch = MagicMock(side_effect=mock_fetch)

            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02", force_refresh=True)

            # 验证数据量不变（覆盖写入）
            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            assert metadata["statistics"]["total_rows"] == 4

def test_sync_empty_data_defense(temp_data_dir):
    """
    测试空数据防御：无数据不创建文件夹、不更新元数据
    """
    table_id = "ashare.kline.1d.adj.baostock"
    
    # 创建返回空数据的 Provider
    class EmptyProvider(BaseProvider):
        def get_supported_tables(self):
            return ["ashare.kline.1d.adj.baostock"]
        
        def get_all_symbols(self, table_id):
            return []
        
        def get_table_category(self, table_id):
            return "timeseries"
        
        def get_sort_keys(self, table_id):
            return ["timestamp"]
        
        def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
            return pl.DataFrame()
    
    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        empty_provider = EmptyProvider()
        
        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=empty_provider):
            # 同步空数据
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-05")
            
            # 验证表目录不存在
            table_dir = temp_data_dir / f"{table_id}.csv"
            assert not table_dir.exists(), "空数据不应该创建表目录"