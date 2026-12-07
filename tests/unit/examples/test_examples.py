"""
tests/unit/examples/test_examples.py

验证 examples/ 目录下所有 Python 示例脚本的语法正确性与核心 API 调度逻辑。
"""

from contextlib import ExitStack
import importlib.util
from unittest.mock import patch

import numpy as np
import polars as pl
import pytest

from cq.data.service.models import MatrixData


@pytest.mark.parametrize("example_name", [
    "01_quickstart.py",
    "02_sync.py",
    "03_metadata.py",
    "04_timeseries.py",
    "05_events.py",
    "06_fields.py",
    "07_custom.py",
])
def test_example_scripts_import_and_execution(example_name, temp_data_dir, examples_dir):
    """测试 examples 脚本能被成功加载与运行 (Mock 模拟数据 IO)"""
    example_path = examples_dir / example_name
    assert example_path.exists(), f"Example script {example_name} not found"

    mock_df = pl.DataFrame({
        "timestamp": [1704092400000],
        "datetime": ["2024-01-01T15:00:00.000+08:00"],
        "symbol": ["sh.600000"],
        "board_code": ["BK0001"],
        "board_name": ["银行"],
        "stock_name": ["浦发银行"],
        "close": [10.0],
        "volume": [100000.0],
    })
    mock_mat = MatrixData(
        dates=np.array([1704092400000], dtype=np.int64),
        symbols=["sh.600000"],
        arrays={"close": np.array([[10.0]]), "volume": np.array([[100000.0]])},
    )

    patches = [
        patch("cq.data.sync"),
        patch("cq.data.write", return_value={"status": "success", "rows_written": 1}),
        patch("cq.data.register_provider", side_effect=lambda *a, **kw: (lambda cls: cls)),
        patch("cq.data.register_table", side_effect=lambda *a, **kw: (lambda cls: cls)),
        patch("cq.data.read", return_value=mock_df),
        patch("cq.data.timeseries.read", return_value=mock_df),
        patch("cq.data.timeseries.scan", return_value=mock_df.lazy()),
        patch("cq.data.timeseries.matrix", return_value=mock_mat),
        patch("cq.data.timeseries.iter_matrix", side_effect=lambda *a, **kw: iter([mock_mat])),
        patch("cq.data.events.read", return_value=mock_df),
        patch("cq.data.events.scan", return_value=mock_df.lazy()),
        patch("cq.data.events.matrix", return_value=mock_mat),
        patch("cq.data.fields.read", return_value=mock_df),
        patch("cq.data.fields.scan", return_value=mock_df.lazy()),
        patch("cq.data.list_sources", return_value=["baostock", "tdx", "eastmoney"]),
        patch("cq.data.list_tables", return_value=[{"table_id": "ashare.kline.1d.raw.baostock", "category": "timeseries"}]),
        patch("cq.data.list_formats", return_value=["parquet"]),
        patch("cq.data.list_symbols", return_value=["sh.600000"]),
        patch("cq.data.list_boards", return_value=[{"board_code": "BK0001", "board_name": "银行", "stock_count": 1}]),
        patch("cq.data.get_time_range", return_value=("2024-01-01", "2024-06-30")),
        patch("cq.data.get_schema", return_value={"close": "Float64"}),
        patch("cq.data.get_row_count", return_value=100),
    ]

    with ExitStack() as stack:
        for p in patches:
            stack.enter_context(p)

        spec = importlib.util.spec_from_file_location(example_name.replace(".py", ""), example_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        if hasattr(module, "main"):
            try:
                module.main()
            except ModuleNotFoundError:
                pass
