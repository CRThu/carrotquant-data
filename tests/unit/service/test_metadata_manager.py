import json
import pytest
from pathlib import Path
from cq.data.service.metadata_manager import MetadataManager


class TestMetadataManagerLoad:
    """测试 MetadataManager 加载逻辑"""

    def test_load_nonexistent_returns_empty(self, temp_data_dir):
        """加载不存在的元数据应返回空字典"""
        mgr = MetadataManager(str(temp_data_dir))
        result = mgr.load("nonexistent.table", "csv")
        assert result == {}

    def test_load_existing_returns_dict(self, temp_data_dir):
        """加载存在的元数据应返回字典"""
        mgr = MetadataManager(str(temp_data_dir))
        mgr.save("test.table", "csv", {"table_id": "test.table", "format": "csv"})

        result = mgr.load("test.table", "csv")
        assert result["table_id"] == "test.table"
        assert result["format"] == "csv"

    def test_load_corrupt_json_raises(self, temp_data_dir):
        """加载损坏的 JSON 必须显式抛错，严禁静默返回空字典"""
        mgr = MetadataManager(str(temp_data_dir))
        path = mgr._get_metadata_path("test.table", "csv")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("not valid json {{{", encoding="utf-8")

        with pytest.raises(json.JSONDecodeError):
            mgr.load("test.table", "csv")

    def test_load_empty_file_raises(self, temp_data_dir):
        """加载空文件必须显式抛错，严禁静默返回空字典"""
        mgr = MetadataManager(str(temp_data_dir))
        path = mgr._get_metadata_path("test.table", "csv")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")

        with pytest.raises(json.JSONDecodeError):
            mgr.load("test.table", "csv")


class TestMetadataManagerSave:
    """测试 MetadataManager 保存逻辑"""

    def test_save_creates_file(self, temp_data_dir):
        """保存应创建元数据文件"""
        mgr = MetadataManager(str(temp_data_dir))
        mgr.save("test.table", "csv", {"key": "value"})

        path = mgr._get_metadata_path("test.table", "csv")
        assert path.exists(), "metadata.json 应被创建"

    def test_save_atomic_write(self, temp_data_dir):
        """保存应为原子化操作（不留 .tmp 文件）"""
        mgr = MetadataManager(str(temp_data_dir))
        mgr.save("test.table", "csv", {"key": "value"})

        path = mgr._get_metadata_path("test.table", "csv")
        tmp_path = path.with_suffix(".tmp")
        assert not tmp_path.exists(), ".tmp 文件应已被清理"

    def test_save_content_correct(self, temp_data_dir):
        """保存内容应与传入一致"""
        mgr = MetadataManager(str(temp_data_dir))
        data = {
            "table_id": "test.table",
            "category": "timeseries",
            "format": "csv",
            "statistics": {"total_rows": 100, "symbol_count": 10}
        }
        mgr.save("test.table", "csv", data)

        result = mgr.load("test.table", "csv")
        assert result == data

    def test_save_overwrites_existing(self, temp_data_dir):
        """保存应覆盖已有元数据"""
        mgr = MetadataManager(str(temp_data_dir))
        mgr.save("test.table", "csv", {"version": 1})
        mgr.save("test.table", "csv", {"version": 2})

        result = mgr.load("test.table", "csv")
        assert result["version"] == 2

    def test_save_creates_parent_dirs(self, temp_data_dir):
        """保存应自动创建父目录"""
        mgr = MetadataManager(str(temp_data_dir))
        mgr.save("deeply.nested.table", "csv", {"key": "value"})

        path = mgr._get_metadata_path("deeply.nested.table", "csv")
        assert path.exists()


class TestMetadataManagerPath:
    """测试元数据路径生成"""

    def test_get_metadata_path_format(self, temp_data_dir):
        """路径应符合 storage_root/{table_id}.{format}/metadata.json 格式"""
        mgr = MetadataManager(str(temp_data_dir))
        path = mgr._get_metadata_path("ashare.kline.1d.adj.baostock", "csv")
        expected = temp_data_dir / "ashare.kline.1d.adj.baostock.csv" / "metadata.json"
        assert path == expected

    def test_get_metadata_path_parquet(self, temp_data_dir):
        """Parquet 格式路径验证"""
        mgr = MetadataManager(str(temp_data_dir))
        path = mgr._get_metadata_path("ashare.kline.1d.adj.baostock", "parquet")
        expected = temp_data_dir / "ashare.kline.1d.adj.baostock.parquet" / "metadata.json"
        assert path == expected

    def test_save_load_roundtrip_csv(self, temp_data_dir):
        """CSV 格式的保存加载往返测试"""
        mgr = MetadataManager(str(temp_data_dir))
        data = {
            "table_id": "ashare.kline.1d.adj.baostock",
            "category": "timeseries",
            "format": "csv",
            "schema": {"timestamp": "Int64", "symbol": "String", "close": "Float64"},
            "statistics": {
                "start_timestamp": 1704067200000,
                "end_timestamp": 1704153600000,
                "total_rows": 2,
                "symbol_count": 1,
                "time_steps": 2
            }
        }
        mgr.save("ashare.kline.1d.adj.baostock", "csv", data)
        loaded = mgr.load("ashare.kline.1d.adj.baostock", "csv")
        assert loaded == data

    def test_save_load_roundtrip_parquet(self, temp_data_dir):
        """Parquet 格式的保存加载往返测试"""
        mgr = MetadataManager(str(temp_data_dir))
        data = {
            "table_id": "ashare.kline.1d.adj.baostock",
            "category": "timeseries",
            "format": "parquet",
            "statistics": {"total_rows": 100}
        }
        mgr.save("ashare.kline.1d.adj.baostock", "parquet", data)
        loaded = mgr.load("ashare.kline.1d.adj.baostock", "parquet")
        assert loaded == data


class TestMetadataManagerGenerate:
    """覆盖 MetadataManager.generate 各种输入校验、自动推导与异常分支"""

    def test_generate_rejects_invalid_category_and_missing_dir(self, tmp_path):
        with pytest.raises(ValueError, match="无效的 category"):
            MetadataManager.generate(tmp_path, category="unknown")

        with pytest.raises(FileNotFoundError, match="不存在"):
            MetadataManager.generate(tmp_path / "missing_dir", category="events")

    def test_generate_rejects_mixed_or_empty_data_dir(self, tmp_path):
        empty_dir = tmp_path / "empty"
        empty_dir.mkdir()
        with pytest.raises(ValueError, match="未找到任何"):
            MetadataManager.generate(empty_dir, category="fields", table_id="t.empty")

        mixed_dir = tmp_path / "mixed"
        mixed_dir.mkdir()
        (mixed_dir / "data.parquet").write_bytes(b"PAR1")
        (mixed_dir / "data.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        with pytest.raises(ValueError, match="同时存在"):
            MetadataManager.generate(mixed_dir, category="fields", table_id="t.mixed")

    def test_generate_csv_and_infer_table_id_from_existing_metadata(self, tmp_path):
        import json
        import polars as pl

        table_dir = tmp_path / "ashare.kline.1d.raw.baostock.csv"
        table_dir.mkdir()
        pl.DataFrame({
            "timestamp": [1704067200000],
            "datetime": ["2024-01-01T15:00:00.000+08:00"],
            "symbol": ["sh.600000"],
            "close": [10.0],
        }).write_csv(table_dir / "data.csv")
        (table_dir / "metadata.json").write_text(
            json.dumps({"table_id": "ashare.kline.1d.raw.baostock"}),
            encoding="utf-8",
        )

        meta = MetadataManager.generate(table_dir, category="timeseries", attrs={})
        assert meta["table_id"] == "ashare.kline.1d.raw.baostock"
        assert meta["format"] == "csv"
        assert meta["provider"] is None
        assert "attrs" not in meta

    def test_generate_falls_back_to_spec_attrs_and_errors_when_tid_missing(self, tmp_path):
        import polars as pl

        table_dir = tmp_path / "ashare.concept.eastmoney"
        table_dir.mkdir()
        pl.DataFrame({"symbol": ["sh.600000"], "concept": ["AI"]}).write_parquet(
            table_dir / "data.parquet"
        )
        # 损坏的 metadata.json 无论是否显式传 table_id 均应统一抛出 JSONDecodeError
        meta_path = table_dir / "metadata.json"
        meta_path.write_text("{broken json", encoding="utf-8")
        with pytest.raises(json.JSONDecodeError):
            MetadataManager.generate(table_dir, category="fields")
        with pytest.raises(json.JSONDecodeError):
            MetadataManager.generate(
                table_dir,
                category="fields",
                table_id="ashare.concept.eastmoney",
                provider="eastmoney",
            )
        meta_path.unlink()

        # 显式传入已注册表名时，自动继承 ProviderManager TableSpec.attrs
        from cq.data.provider.provider_manager import ProviderManager
        ProviderManager.ensure_builtin_provider("eastmoney")
        meta = MetadataManager.generate(
            table_dir,
            category="fields",
            table_id="ashare.concept.eastmoney",
            provider="eastmoney",
        )
        assert meta["table_id"] == "ashare.concept.eastmoney"
        assert meta["provider"] == "eastmoney"
        assert meta.get("attrs", {}).get("market") == "ashare"

    def test_generate_empty_parquet_raises(self, tmp_path):
        import polars as pl

        empty_pq_dir = tmp_path / "empty_pq"
        empty_pq_dir.mkdir()
        pl.DataFrame({"symbol": pl.Series([], dtype=pl.String)}).write_parquet(
            empty_pq_dir / "data.parquet"
        )
        with pytest.raises(ValueError, match="数据文件为空"):
            MetadataManager.generate(empty_pq_dir, category="fields", table_id="t.empty_pq")

    def test_generate_decoupled_dir_name_from_table_id(self, tmp_path):
        """物理目录名与 table_id 彻底解耦：任意目录名均应正确生成 metadata.json 并可挂载读取"""
        import polars as pl
        from cq.data.service.reader import DataReader

        table_dir = tmp_path / "my_external_btc_folder"
        table_dir.mkdir()
        pl.DataFrame({
            "timestamp": [1704067200000, 1704153600000],
            "datetime": ["2024-01-01T00:00:00.000+00:00", "2024-01-02T00:00:00.000+00:00"],
            "symbol": ["BTCUSDT", "BTCUSDT"],
            "close": [42000.0, 44000.0],
        }).write_parquet(table_dir / "data.parquet")

        meta = MetadataManager.generate(
            table_dir,
            category="timeseries",
            table_id="crypto.kline.1d.raw.binance",
            attrs={"market": "crypto", "domain": "kline", "freq": "1d", "adj": "raw"},
            timezone="UTC",
        )
        assert meta["table_id"] == "crypto.kline.1d.raw.binance"
        assert meta["statistics"]["total_rows"] == 2
        assert (table_dir / "metadata.json").is_file()

        df = DataReader(data_dir=str(tmp_path)).read_series("crypto.kline.1d.raw.binance")
        assert len(df) == 2
        assert df["close"].to_list() == [42000.0, 44000.0]
