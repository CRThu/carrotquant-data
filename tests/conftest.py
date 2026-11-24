import pytest
import os
import sys
import shutil
from pathlib import Path
from unittest.mock import MagicMock, patch

# 将当前根目录加入系统路径
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.append(str(PROJECT_ROOT))

from cq.data.config.settings import settings

@pytest.fixture(scope="session")
def project_root() -> Path:
    """单一权威事实来源：工程根目录 Path"""
    return PROJECT_ROOT

@pytest.fixture(scope="session")
def config_dir(project_root: Path) -> Path:
    """公共配置目录 Path"""
    return project_root / "config"

@pytest.fixture(scope="session")
def examples_dir(project_root: Path) -> Path:
    """样例脚本目录 Path"""
    return project_root / "examples"

@pytest.fixture(scope="session")
def fixtures_dir(project_root: Path) -> Path:
    """静态测试桩与样本目录 Path"""
    return project_root / "tests" / "fixtures"

@pytest.fixture(scope="session")
def tdx_vipdoc_dir(fixtures_dir: Path) -> Path:
    """通达信微型测试 vipdoc 目录 Path"""
    return fixtures_dir / "tdx" / "vipdoc"

@pytest.fixture
def temp_data_dir(tmp_path):
    """
    创建一个临时的存储根目录，并自动清理。
    """
    original_root = settings.data_dir
    settings.data_dir = str(tmp_path)
    yield tmp_path
    settings.data_dir = original_root

@pytest.fixture
def mock_baostock():
    """
    Mock Baostock 核心驱动，避免网络 IO。
    """
    with patch("cq.data.provider.baostock_provider.bs") as mock_bs:
        mock_bs.login.return_value = MagicMock(error_code="0")
        # 默认模拟 query_stock_basic
        mock_rs_basic = MagicMock()
        mock_rs_basic.error_code = "0"
        mock_rs_basic.next.side_effect = [True, False]
        mock_rs_basic.get_row_data.return_value = ["sh.600000", "浦发银行", "1999-11-10", "", "1", "1"]
        mock_bs.query_stock_basic.return_value = mock_rs_basic
        
        # 默认模拟 query_history_k_data_plus
        mock_rs_k = MagicMock()
        mock_rs_k.error_code = "0"
        mock_rs_k.next.return_value = False # 默认空数据
        mock_bs.query_history_k_data_plus.return_value = mock_rs_k
        
        # 默认模拟 query_adjust_factor
        mock_rs_adj = MagicMock()
        mock_rs_adj.error_code = "0"
        mock_rs_adj.next.return_value = False # 默认空数据
        mock_bs.query_adjust_factor.return_value = mock_rs_adj
        
        yield mock_bs