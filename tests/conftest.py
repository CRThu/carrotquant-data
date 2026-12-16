import pytest
import atexit
import os
import sys
import shutil
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

# 将当前根目录加入系统路径
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.append(str(PROJECT_ROOT))

from cq.data.config.settings import settings

# 测试隔离：清理本地 .env 注入的环境变量，避免开发者本地配置污染自动化测试
_LOCAL_ENV_KEYS = ("CQDATA_CONFIG",)
for _k in _LOCAL_ENV_KEYS:
    os.environ.pop(_k, None)

_TEST_LOG_DIR = tempfile.mkdtemp(prefix="cqdata_test_logs_")
atexit.register(lambda: shutil.rmtree(_TEST_LOG_DIR, ignore_errors=True))

settings.offline.storage.dir = "data/offline"
settings.log_dir = _TEST_LOG_DIR
settings.log_level = "INFO"
settings.mounts = []
settings.plugins = []


def pytest_xdist_auto_num_workers(config: pytest.Config):
    """运行 `-m qmt` 且未显式指定 worker 数时自动返回 0（单进程），避免 Windows spawn 8 个空 worker。"""
    markexpr = str(getattr(config.option, "markexpr", "") or "")
    if "qmt" in markexpr and "not qmt" not in markexpr:
        return 0
    return None


@pytest.fixture(autouse=True)
def _isolate_local_dotenv(monkeypatch):
    """确保单元测试不受仓库根目录 .env 文件影响，同时允许测试自身在 tmp_path 构造 .env。"""
    for key in _LOCAL_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    settings_mod = sys.modules["cq.data.config.settings"]
    orig_load_dotenv = settings_mod.load_dotenv
    repo_env = (PROJECT_ROOT / ".env").resolve()

    def _safe_load_dotenv(*args, **kwargs):
        dotenv_path = kwargs.get("dotenv_path") or (args[0] if args else Path(".env"))
        if Path(dotenv_path).resolve() == repo_env:
            return False
        return orig_load_dotenv(*args, **kwargs)

    monkeypatch.setattr(settings_mod, "load_dotenv", _safe_load_dotenv)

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
    original_root = settings.offline.storage.dir
    original_mounts = list(settings.mounts)
    settings.offline.storage.dir = str(tmp_path)
    settings.mounts = [str(tmp_path)]
    yield tmp_path
    settings.offline.storage.dir = original_root
    settings.mounts = original_mounts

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