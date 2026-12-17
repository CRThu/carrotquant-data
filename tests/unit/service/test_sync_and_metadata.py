import pytest
import polars as pl
from pathlib import Path
from unittest.mock import MagicMock, patch
from cq.data.service.sync_manager import SyncManager
from cq.data.service.metadata_manager import MetadataManager
from cq.data.storage.csv_storage import CSVStorage
from cq.data.storage.parquet_storage import ParquetStorage
from cq.data.provider.base import BaseProvider
from cq.data.utils.time_utils import parse_date_to_ts, align_to_day_end


class FakeProvider(BaseProvider):
    """模拟数据源驱动，用于元数据一致性测试"""

    def __init__(self, symbols=None, data_map=None):
        self._symbols = symbols or ["sh.600000", "sz.000001"]
        self._data_map = data_map or {}

    def get_supported_tables(self):
        return ["test.table"]

    def get_all_symbols(self, table_id):
        return self._symbols

    def get_table_category(self, table_id):
        return "timeseries"

    def get_sort_keys(self, table_id):
        return ["timestamp"]

    def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
        if symbol in self._data_map:
            return self._data_map[symbol]
        ts_list = [start_date, end_date]
        return pl.DataFrame({
            "timestamp": ts_list,
            "datetime": ["2024-01-01T00:00:00.000+08:00", "2024-01-02T00:00:00.000+08:00"],
            "symbol": [symbol] * 2,
            "close": [10.0, 11.0]
        })


class FakeEVProvider(BaseProvider):
    """模拟事件类型数据源驱动"""

    def __init__(self, symbols=None, data_df=None):
        self._symbols = symbols or ["sh.600000"]
        self._data_df = data_df

    def get_supported_tables(self):
        return ["test.ev.table"]

    def get_all_symbols(self, table_id):
        return self._symbols

    def get_table_category(self, table_id):
        return "event"

    def get_sort_keys(self, table_id):
        return ["timestamp", "symbol"]

    def fetch(self, table_id, symbol, start_date, end_date, **kwargs):
        if self._data_df is not None:
            return self._data_df
        return pl.DataFrame({
            "timestamp": [start_date, end_date],
            "datetime": ["2024-01-01T00:00:00.000+08:00", "2024-01-02T00:00:00.000+08:00"],
            "symbol": [symbol] * 2,
            "back_adj_factor": [1.0, 1.1]
        })


def test_metadata_and_sync_flow_csv(temp_data_dir):
    """
    测试元数据与同步流程的闭环集成（CSV 格式）
    通过 SyncManager 完整流程写入数据，验证物理统计与元数据的一致性
    """
    table_id = "test.metadata.sync.csv"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            # 验证元数据已创建
            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            assert metadata, "元数据应该已通过 _update_metadata 创建"
            assert "statistics" in metadata, "元数据应包含 statistics 字段"

            stats = metadata["statistics"]
            assert stats["total_rows"] > 0, "total_bars 应大于 0"
            assert stats["symbol_count"] == 2, "symbol_count 应为 2"
            assert stats["start_timestamp"] > 0, "start_timestamp 应大于 0"
            assert stats["end_timestamp"] > 0, "end_timestamp 应大于 0"
            assert "start_datetime" in stats, "应包含 start_datetime"
            assert "end_datetime" in stats, "应包含 end_datetime"
            assert "time_steps" in stats, "TS 类型应包含 time_steps"

            # 验证物理统计与元数据一致
            storage = CSVStorage(str(temp_data_dir), format_suffix=True)
            assert storage.get_total_rows(table_id) == stats["total_rows"]
            assert len(storage.get_all_symbols(table_id)) == stats["symbol_count"]


def test_metadata_and_sync_flow_parquet(temp_data_dir):
    """
    测试元数据与同步流程的闭环集成（Parquet 格式）
    """
    table_id = "test.metadata.sync.parquet"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider(symbols=["sh.600000", "sz.000001", "sz.000002"])

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "parquet", "2024-01-01", "2024-01-02")

            metadata = sync_mgr.metadata_mgr.load(table_id, "parquet")
            assert metadata, "元数据应该已创建"
            stats = metadata["statistics"]
            assert stats["total_rows"] == 6, f"3 symbols * 2 rows = 6, got {stats['total_rows']}"
            assert stats["symbol_count"] == 3
            assert "time_steps" in stats

            # 验证物理统计与元数据一致
            storage = ParquetStorage(str(temp_data_dir), format_suffix=True)
            assert storage.get_total_rows(table_id) == stats["total_rows"]
            assert len(storage.get_all_symbols(table_id)) == stats["symbol_count"]
            time_range = storage.get_global_time_range(table_id)
            assert stats["start_timestamp"] == time_range[0]
            assert stats["end_timestamp"] == time_range[1]


def test_metadata_physical_stats_consistency(temp_data_dir):
    """
    测试元数据与物理统计的一致性
    """
    table_id = "test.metadata.consistency"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            stats = metadata["statistics"]

            # 重新通过物理巡检获取统计
            storage = CSVStorage(str(temp_data_dir), format_suffix=True)
            physical_total = storage.get_total_rows(table_id)
            physical_symbols = storage.get_all_symbols(table_id)
            physical_timestamps = storage.get_unique_timestamps(table_id)

            assert stats["total_rows"] == physical_total, "元数据 total_bars 应与物理统计完全一致"
            assert stats["symbol_count"] == len(physical_symbols), "元数据 symbol_count 应与物理统计完全一致"
            assert stats["time_steps"] == len(physical_timestamps), "元数据 time_steps 应与物理统计完全一致"


def test_metadata_schema_validation(temp_data_dir):
    """
    测试元数据 schema 字段的正确性
    """
    table_id = "test.metadata.schema"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            assert "schema" in metadata, "元数据应包含 schema 字段"

            schema = metadata["schema"]
            assert "timestamp" in schema, "schema 应包含 timestamp 字段"
            assert "symbol" in schema, "schema 应包含 symbol 字段"
            assert "datetime" in schema, "schema 应包含 datetime 字段"
            assert "close" in schema, "schema 应包含 close 字段"

            # 验证 schema 类型映射正确
            assert schema["timestamp"] == "Int64"
            assert schema["symbol"] == "String"
            assert schema["close"] == "Float64"


def test_metadata_time_range_accuracy(temp_data_dir):
    """
    测试元数据时间范围的准确性
    """
    table_id = "test.metadata.time_range"
    start_ts = parse_date_to_ts("2024-01-01")
    end_ts = parse_date_to_ts("2024-01-02")

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")

            metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            stats = metadata["statistics"]

            assert stats["start_timestamp"] == start_ts, \
                f"元数据 start_timestamp 应为 {start_ts}，实际 {stats['start_timestamp']}"
            assert stats["end_timestamp"] == align_to_day_end(end_ts), \
                f"元数据 end_timestamp 应为 {align_to_day_end(end_ts)}，实际 {stats['end_timestamp']}"


def test_metadata_empty_storage(temp_data_dir):
    """
    测试空存储的元数据处理
    """
    table_id = "test.metadata.empty"

    metadata_mgr = MetadataManager(str(temp_data_dir))
    metadata = metadata_mgr.load(table_id, "csv")

    assert metadata == {}, "空存储的元数据应该返回空字典"


def test_metadata_multiple_formats_consistency(temp_data_dir):
    """
    测试多格式元数据的一致性
    同样的数据同步到 CSV 和 Parquet，验证物理统计应该一致
    """
    table_id = "test.metadata.multi_format"

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()
        fake_provider = FakeProvider()

        with patch.object(sync_mgr.provider_mgr, 'get_provider', return_value=fake_provider):
            sync_mgr.sync(table_id, "csv", "2024-01-01", "2024-01-02")
            sync_mgr.sync(table_id, "parquet", "2024-01-01", "2024-01-02")

            csv_metadata = sync_mgr.metadata_mgr.load(table_id, "csv")
            parquet_metadata = sync_mgr.metadata_mgr.load(table_id, "csv")

            csv_stats = csv_metadata["statistics"]
            parquet_stats = parquet_metadata["statistics"]

            assert csv_stats["total_rows"] == parquet_stats["total_rows"], \
                "CSV 和 Parquet 的 total_bars 应该一致"
            assert csv_stats["symbol_count"] == parquet_stats["symbol_count"], \
                "CSV 和 Parquet 的 symbol 列表应该一致"


def test_sync_fields_full_overwrite_and_limit_append(temp_data_dir):
    """验证 fields 表全量同步（Parquet 与 CSV）默认走原子 overwrite 清理已移除标的，带 symbol_limit 时走 append 保留全量。"""
    table_id = "ashare.basic.mock"

    class _FieldsProvider(BaseProvider):
        _REGISTERED_SOURCE = "mock"

        def __init__(self, rows_by_sym: dict[str, dict], *, fail_on: str | None = None):
            self._rows = rows_by_sym
            self._fail_on = fail_on

        def get_table_category(self, _tid: str) -> str:
            return "fields"

        def get_sort_keys(self, _tid: str) -> list[str]:
            return ["symbol"]

        def get_table_timezone(self, _tid: str) -> str:
            return "Asia/Shanghai"

        def get_all_symbols(self, _tid: str) -> list[str]:
            return sorted(self._rows.keys())

        def fetch(self, _tid: str, symbol: str, *_args, **_kwargs) -> pl.DataFrame:
            if self._fail_on == symbol:
                raise RuntimeError(f"mock fetch error on {symbol}")
            return pl.DataFrame([self._rows[symbol]])

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        from cq.data.storage.storage_factory import StorageFactory

        sync_mgr = SyncManager()
        pq_storage = StorageFactory.get_storage("parquet", str(temp_data_dir), category="fields")
        csv_storage = StorageFactory.get_storage("csv", str(temp_data_dir), category="fields")

        # 1. 首次全量双格式多批次同步（batch_size=1）2 只标的
        p1 = _FieldsProvider({
            "sh.600000": {"symbol": "sh.600000", "name": "浦发银行"},
            "sz.000001": {"symbol": "sz.000001", "name": "平安银行"},
        })
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p1):
            sync_mgr.sync(table_id, ["parquet", "csv"], batch_size=1)

        expected_1 = [
            {"symbol": "sh.600000", "name": "浦发银行"},
            {"symbol": "sz.000001", "name": "平安银行"},
        ]
        assert pq_storage.read_event(table_id).to_dicts() == expected_1
        assert csv_storage.read_event(table_id).to_dicts() == expected_1

        # 2. 中途失败保护：第 2 批报错时，Parquet 与 CSV 的既有全量文件均保持完好无损
        p_fail = _FieldsProvider(
            {
                "sh.600000": {"symbol": "sh.600000", "name": "不应落盘"},
                "sz.000001": {"symbol": "sz.000001", "name": "触发失败"},
            },
            fail_on="sz.000001",
        )
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p_fail):
            with pytest.raises(RuntimeError, match="mock fetch error"):
                sync_mgr.sync(table_id, ["parquet", "csv"], batch_size=1)

        assert pq_storage.read_event(table_id).to_dicts() == expected_1
        assert csv_storage.read_event(table_id).to_dicts() == expected_1

        # 3. 二次全量同步（不传 force_refresh）：移除 sz.000001、更新 sh.600000，双格式均应自动 overwrite 清理旧标的
        p2 = _FieldsProvider({
            "sh.600000": {"symbol": "sh.600000", "name": "浦发银行_新"},
        })
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p2):
            sync_mgr.sync(table_id, ["parquet", "csv"], batch_size=1)

        expected_2 = [{"symbol": "sh.600000", "name": "浦发银行_新"}]
        assert pq_storage.read_event(table_id).to_dicts() == expected_2
        assert csv_storage.read_event(table_id).to_dicts() == expected_2

        # 4. 带 symbol_limit=1 同步：应走 append 保留已有标的，不清空全量表
        p3 = _FieldsProvider({
            "bj.920000": {"symbol": "bj.920000", "name": "安徽凤凰"},
            "sh.600000": {"symbol": "sh.600000", "name": "浦发银行_未触发"},
        })
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p3):
            sync_mgr.sync(table_id, ["parquet", "csv"], symbol_limit=1)

        expected_3 = [
            {"symbol": "bj.920000", "name": "安徽凤凰"},
            {"symbol": "sh.600000", "name": "浦发银行_新"},
        ]
        assert pq_storage.read_event(table_id).to_dicts() == expected_3
        assert csv_storage.read_event(table_id).to_dicts() == expected_3

        # 5. 带 symbol_limit=1 更新已有标的名称：append 模式下应按 symbol 去重覆盖，无重复行
        p4 = _FieldsProvider({
            "bj.920000": {"symbol": "bj.920000", "name": "安徽凤凰_改名"},
            "sh.600000": {"symbol": "sh.600000", "name": "浦发银行_未触发"},
        })
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p4):
            sync_mgr.sync(table_id, ["parquet", "csv"], symbol_limit=1)

        expected_4 = [
            {"symbol": "bj.920000", "name": "安徽凤凰_改名"},
            {"symbol": "sh.600000", "name": "浦发银行_新"},
        ]
        assert pq_storage.read_event(table_id).to_dicts() == expected_4
        assert csv_storage.read_event(table_id).to_dicts() == expected_4


def test_sync_manager_calls_on_batch_written_per_batch_and_on_empty_batch(temp_data_dir):
    """验证 SyncManager 按批回调 on_batch_written（含空 DataFrame 批次），fetch 失败的批次不触发回调。"""
    table_id = "ashare.kline.1d.raw.mock"

    class _BatchTrackProvider(BaseProvider):
        _REGISTERED_SOURCE = "mock"

        def __init__(self, symbols: list[str], *, empty_all: bool = False, fail_on: str | None = None):
            self._symbols = symbols
            self._empty_all = empty_all
            self._fail_on = fail_on
            self.written_batches: list[tuple[str, list[str]]] = []

        def get_table_category(self, _tid: str) -> str:
            return "timeseries"

        def get_sort_keys(self, _tid: str) -> list[str]:
            return ["symbol", "timestamp"]

        def get_table_timezone(self, _tid: str) -> str:
            return "Asia/Shanghai"

        def get_all_symbols(self, _tid: str) -> list[str]:
            return list(self._symbols)

        def fetch(self, _tid: str, symbol: str, *_args, **_kwargs) -> pl.DataFrame:
            if self._fail_on == symbol:
                raise RuntimeError(f"boom on {symbol}")
            if self._empty_all:
                return pl.DataFrame(
                    schema={"symbol": pl.String, "datetime": pl.String, "timestamp": pl.Int64, "close": pl.Float64}
                )
            return pl.DataFrame(
                {
                    "symbol": [symbol],
                    "datetime": ["2026-12-10T15:00:00.000+08:00"],
                    "timestamp": [1796886000000],
                    "close": [10.0],
                }
            )

        def on_batch_written(self, tid: str, symbols) -> None:
            self.written_batches.append((tid, list(symbols)))

    with patch("cq.data.config.settings.settings.offline.storage.dir", str(temp_data_dir)):
        sync_mgr = SyncManager()

        # 1) 5 只标的按 batch_size=2 分为 3 批依次回调
        p1 = _BatchTrackProvider(["sh.600001", "sh.600002", "sh.600003", "sh.600004", "sh.600005"])
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p1):
            sync_mgr.sync(table_id, ["parquet"], start_date="2026-12-10", end_date="2026-12-10", batch_size=2, force_refresh=True)
        assert p1.written_batches == [
            (table_id, ["sh.600001", "sh.600002"]),
            (table_id, ["sh.600003", "sh.600004"]),
            (table_id, ["sh.600005"]),
        ]

        # 2) batch_dfs 为空时依然触发 on_batch_written（清理上游已下载的空结果缓存）
        p2 = _BatchTrackProvider(["sh.600001", "sh.600002"], empty_all=True)
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p2):
            sync_mgr.sync(table_id, ["parquet"], start_date="2026-12-10", end_date="2026-12-10", batch_size=2, force_refresh=True)
        assert p2.written_batches == [(table_id, ["sh.600001", "sh.600002"])]

        # 3) 第 2 批 fetch 失败时，仅第 1 批回调，第 2 批不得触发 on_batch_written
        p3 = _BatchTrackProvider(["sh.600001", "sh.600002", "sh.600003"], fail_on="sh.600003")
        with patch.object(sync_mgr.provider_mgr, "get_provider", return_value=p3):
            with pytest.raises(RuntimeError, match="boom on sh.600003"):
                sync_mgr.sync(table_id, ["parquet"], start_date="2026-12-10", end_date="2026-12-10", batch_size=2, force_refresh=True)
        assert p3.written_batches == [(table_id, ["sh.600001", "sh.600002"])]

