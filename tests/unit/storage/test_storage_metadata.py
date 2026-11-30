"""
tests/unit/storage/test_storage_metadata.py

验证统一物理元信息、Schema 映射与布局探测基座 (`cq/data/storage/metadata.py`)，
以及存储层/Living 子模块单向依赖边界约束。
"""

from __future__ import annotations

import ast
from pathlib import Path

import polars as pl

from cq.data.living.scheduled import ScheduledTableRunner
from cq.data.service.data_reader import DataReader
from cq.data.service.sync_manager import SyncManager
from cq.data.storage.metadata import (
    detect_parquet_layout,
    detect_table_format,
    parse_polars_schema,
    refresh_metadata_from_storage,
    resolve_parquet_scan_source,
)
from cq.data.storage.parquet_storage import ParquetStorage


def test_parse_polars_schema_and_datetime_params():
    schema = parse_polars_schema({
        "symbol": "String",
        "timestamp": "Int64",
        "price": "Float64",
        "ok": "Boolean",
        "d": "Date",
        "dt": "Datetime('us', 'UTC')",
        "unknown": "CustomType",
    })
    assert schema == {
        "symbol": pl.String,
        "timestamp": pl.Int64,
        "price": pl.Float64,
        "ok": pl.Boolean,
        "d": pl.Date,
        "dt": pl.Datetime,
        "unknown": pl.String,
    }
    filtered = parse_polars_schema({"symbol": "String", "price": "Float64"}, columns=["price"])
    assert filtered == {"price": pl.Float64}


def test_detect_parquet_layout_and_scan_source(tmp_path: Path):
    base = tmp_path / "parquet"

    # 1. 空目录 -> ("hive", None)
    t_empty = base / "t.empty"
    assert detect_parquet_layout(t_empty) == ("hive", None)
    assert resolve_parquet_scan_source(t_empty) is None

    # 2. 平铺布局
    t_flat = base / "t.flat"
    t_flat.mkdir(parents=True)
    (t_flat / "data.parquet").write_bytes(b"")
    assert detect_parquet_layout(t_flat) == ("flat", "none")
    assert Path(resolve_parquet_scan_source(t_flat)) == t_flat / "data.parquet"

    # 3. 日 / 月 / 年 Hive 分区物理探测（无 metadata.json）
    t_day = base / "t.day"
    (t_day / "year=2026" / "month=11" / "day=27").mkdir(parents=True)
    assert detect_parquet_layout(t_day) == ("hive", "day")
    assert resolve_parquet_scan_source(t_day).replace("\\", "/").endswith("year=*/month=*/day=*/data.parquet")

    t_month = base / "t.month"
    (t_month / "year=2026" / "month=11").mkdir(parents=True)
    assert detect_parquet_layout(t_month) == ("hive", "month")
    assert resolve_parquet_scan_source(t_month).replace("\\", "/").endswith("year=*/month=*/data.parquet")

    t_year = base / "t.year"
    (t_year / "year=2026").mkdir(parents=True)
    assert detect_parquet_layout(t_year) == ("hive", "year")
    assert resolve_parquet_scan_source(t_year).replace("\\", "/").endswith("year=*/data.parquet")

    # 4. ParquetStorage 与 DataReader 返回一致扫描路径，detect_table_format 准确识别格式
    assert ParquetStorage(data_dir=str(tmp_path)).resolve_scan_source("t.month") == DataReader(data_dir=tmp_path)._resolve_parquet_source("t.month")
    assert detect_table_format(tmp_path, "t.month", "auto") == "parquet"
    (tmp_path / "t.csv_only.csv").mkdir(parents=True)
    (tmp_path / "t.csv_only.csv" / "data.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    assert detect_table_format(tmp_path, "t.csv_only", "auto") == "csv"


def test_refresh_metadata_handles_monthly_schema_fallback(tmp_path: Path):
    """验证无 df_hint 时，refresh_metadata_from_storage 与 SyncManager._update_metadata 能从月度分区采样 Schema。"""
    table_id = "ashare.kline.1m.raw.mock"
    storage = ParquetStorage(data_dir=str(tmp_path), category="timeseries", partition="month", format_suffix=True)
    df = pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1704850200000],
        "datetime": ["2024-01-10T09:30:00.000+08:00"],
        "close": [10.5],
    })
    storage.write_series(table_id, df)
    storage.finalize(table_id)

    sync_mgr = SyncManager(data_dir=str(tmp_path))
    sync_mgr._update_metadata(table_id, "parquet", storage, None, data_written=True, force_refresh=True)
    loaded = sync_mgr.metadata_mgr.load(table_id, "parquet")
    assert loaded["partition"] == "month"
    assert loaded["schema"] == {"symbol": "String", "timestamp": "Int64", "datetime": "String", "close": "Float64"}
    assert loaded["statistics"]["total_bars"] == 1
    assert loaded["statistics"]["time_steps"] == 1

    # 空目录调用不写盘
    assert refresh_metadata_from_storage(tmp_path, "nonexistent.table", "parquet", storage, category="timeseries") is None

    # 无 df_hint 时以磁盘 Parquet 列为准（自动淘汰 old_meta 遗留死列），同时保留全 Null 列类型
    flat_storage = ParquetStorage(data_dir=str(tmp_path), category="event", format_suffix=True)
    flat_dir = tmp_path / "ashare.flat_refresh.parquet"
    flat_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"board_code": ["BK01"], "extra_rate": pl.Series([None], dtype=pl.Null)}).write_parquet(
        flat_dir / "data.parquet"
    )
    from cq.data.storage.metadata import save_metadata

    save_metadata(
        tmp_path,
        "ashare.flat_refresh",
        "parquet",
        {
            "table_id": "ashare.flat_refresh",
            "category": "event",
            "format": "parquet",
            "schema": {"board_code": "String", "extra_rate": "Float64", "removed_col": "Int64"},
        },
    )
    refreshed = refresh_metadata_from_storage(tmp_path, "ashare.flat_refresh", "parquet", flat_storage, category="event")
    assert refreshed is not None
    assert refreshed["layout"] == "flat"
    assert refreshed["schema"] == {"board_code": "String", "extra_rate": "Float64"}


def test_unidirectional_layer_imports():
    """验证单向分层边界：storage 不依赖 service/provider，living.storage 不依赖 scheduled，symbols 不依赖 provider.eastmoney。"""
    root = Path(__file__).resolve().parents[3] / "cq" / "data"

    def _imported_modules(rel_path: str) -> list[str]:
        tree = ast.parse((root / rel_path).read_text(encoding="utf-8"))
        mods: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                mods.append(node.module)
            elif isinstance(node, ast.Import):
                mods.extend(alias.name for alias in node.names)
        return mods

    for storage_rel in ("storage/metadata.py", "storage/parquet_storage.py", "storage/csv_storage.py"):
        mods = _imported_modules(storage_rel)
        assert not any("service" in m or "provider" in m or "entrypoints" in m for m in mods), (
            f"{storage_rel} 不应反向依赖上层: {mods}"
        )

    assert not any("scheduled" in m for m in _imported_modules("living/storage.py"))
    assert not any("living.provider.eastmoney" in m for m in _imported_modules("living/symbols/sources/eastmoney.py"))
    assert hasattr(ScheduledTableRunner, "timezone")
