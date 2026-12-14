from pathlib import Path
import polars as pl
import pytest

import cq.data
from cq.data.config.settings import Settings
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.reader import DataReader
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.sync_manager import SyncManager


def test_settings_default_fallback(monkeypatch):
    """测试无任何配置或环境变量时全自动回退至默认 'data/offline' 与 'logs'"""
    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    s = Settings()
    assert s.config.storage.dir == "data/offline"
    assert s.log_dir == "logs"
    assert s.log_level == "INFO"
    assert s.mounts == []
    assert s.plugins == []


def test_settings_yaml_env_interpolation_and_root(tmp_path, monkeypatch):
    """测试通过 CQDATA_CONFIG 加载结构化 YAML、${VAR:-default} 插值与 root 路径归一化"""
    root_dir = tmp_path / "quant_root"
    custom_yaml = tmp_path / "offline.yaml"
    custom_yaml.write_text(
        f"""
root: "${{TEST_OFFLINE_ROOT:-{root_dir.as_posix()}}}"
logs:
  dir: "logs"
  level: "${{TEST_LOG_LEVEL:-DEBUG}}"
mounts:
  - "external_mount"
offline:
  storage:
    dir: "data/offline"
  providers:
    eastmoney:
      min_interval: 1.5
      proxy: "${{TEST_EM_PROXY:-}}"
""",
        encoding="utf-8",
    )

    monkeypatch.setenv("CQDATA_CONFIG", str(custom_yaml))
    monkeypatch.setenv("TEST_EM_PROXY", "http://127.0.0.1:7890")
    s = Settings()

    assert Path(s.config.storage.dir) == root_dir / "data/offline"
    assert Path(s.log_dir) == root_dir / "logs"
    assert s.log_level == "DEBUG"
    assert [Path(m) for m in s.mounts] == [root_dir / "external_mount"]
    assert s.get_provider_config("eastmoney") == {
        "min_interval": 1.5,
        "proxy": "http://127.0.0.1:7890",
    }


def test_settings_dotenv_feeds_yaml_interpolation(tmp_path, monkeypatch):
    """测试当前目录 .env 自动为 YAML 中的 ${VAR} 插值提供变量值"""
    (tmp_path / ".env").write_text("TEST_DOTENV_DIR=/from/dotenv/offline\n", encoding="utf-8")
    cfg = tmp_path / "offline.yaml"
    cfg.write_text(
        """
offline:
  storage:
    dir: "${TEST_DOTENV_DIR}"
""",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TEST_DOTENV_DIR", raising=False)
    monkeypatch.setenv("CQDATA_CONFIG", str(cfg))

    s = Settings()
    assert s.config.storage.dir == "/from/dotenv/offline"


def test_cqdata_configure_from_file_and_property_assignment(tmp_path):
    """测试通过 cq.data.configure 显式加载与 settings 属性透传"""
    config_file = tmp_path / "test_cfg.yaml"
    config_file.write_text("offline:\n  storage:\n    dir: '/path/from/yaml'\n", encoding="utf-8")

    cq.data.configure(config_file)
    assert cq.data.settings.config.storage.dir == "/path/from/yaml"

    cq.data.settings.config.storage.dir = "data/offline"
    assert cq.data.settings.config.storage.dir == "data/offline"


def test_configure_non_existent_file_raises():
    """测试 cq.data.configure 传入不存在的 YAML 文件路径时抛出 FileNotFoundError"""
    with pytest.raises(FileNotFoundError, match="Config file not found"):
        cq.data.configure("non_existent_path_12345.yaml")


def test_settings_plugins_dynamic_loading(tmp_path):
    """测试 offline.plugins 按 .py 路径动态导入并注册自定义 Provider"""
    plugin_file = tmp_path / "my_plugin_provider.py"
    plugin_file.write_text(
        """
from cq.data.provider.base import BaseProvider
from cq.data.provider.provider_manager import register_provider, register_table

@register_provider("yaml_plugin_src", name="YAML Plugin")
@register_table("custom.plugin.table", category="fields")
class YamlPluginProvider(BaseProvider):
    def fetch(self, table_id, symbol=None, start_ts=None, end_ts=None):
        raise NotImplementedError
    def get_all_symbols(self, table_id):
        return []
""",
        encoding="utf-8",
    )
    cfg = tmp_path / "offline_plugin.yaml"
    cfg.write_text(
        f"""
offline:
  plugins:
    - "{plugin_file.as_posix()}"
""",
        encoding="utf-8",
    )

    s = Settings()
    s.load_from_file(cfg)
    assert "yaml_plugin_src" in ProviderManager.get_all_sources()
    assert ProviderManager.get_table_spec("custom.plugin.table.yaml_plugin_src") is not None


def test_mounts_readonly_and_provider_null_sync_guard(tmp_path, monkeypatch):
    """测试 mounts 只读挂载（跳过无 metadata.json 目录）与 provider=null 拒绝 sync 更新"""
    primary_dir = tmp_path / "primary"
    primary_dir.mkdir()
    mount_dir = tmp_path / "mount_archive"
    mount_dir.mkdir()

    # 1. 在挂载目录写入一张带 metadata.json (provider=null) 的外部表
    cq.data.write(
        "external.alpha.factor",
        pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1704096000000], "score": [0.95]}),
        category="timeseries",
        data_dir=mount_dir,
        tz="Asia/Shanghai",
    )
    # 2. 在挂载目录放置一个没有 metadata.json 的杂项目录，应被静默跳过
    unmanaged = mount_dir / "raw_unmanaged"
    unmanaged.mkdir()
    pl.DataFrame({"a": [1]}).write_parquet(unmanaged / "data.parquet")

    monkeypatch.setattr(cq.data.settings.config.storage, "dir", str(primary_dir))
    monkeypatch.setattr(cq.data.settings, "mounts", [str(mount_dir)])

    mr = MetadataReader()
    assert mr.list_series_tables() == ["external.alpha.factor"]
    assert "raw_unmanaged" not in mr.list_field_tables()

    dr = DataReader()
    df = dr.read_series("external.alpha.factor")
    assert len(df) == 1
    assert df["score"][0] == pytest.approx(0.95)

    # 3. 验证 provider=null / 不存在 / 不匹配在 SyncManager 中均记录警告并安全跳过
    sm = SyncManager(data_dir=str(mount_dir))
    sm.sync("external.alpha.factor", formats=["parquet"])

    # 4. 构造 provider 不存在与 provider 不匹配的表，均应警告跳过不崩溃
    from cq.data.service.metadata_manager import MetadataManager

    unknown_dir = tmp_path / "other" / "unknown.table.parquet"
    unknown_dir.mkdir(parents=True)
    pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1704096000000], "v": [1.0]}).write_parquet(
        unknown_dir / "data.parquet"
    )
    MetadataManager.generate(unknown_dir, category="timeseries", table_id="unknown.table", provider="unknown_src_xyz", timezone="UTC")
    SyncManager(data_dir=str(tmp_path / "other")).sync("unknown.table", formats=["parquet"])

    mismatch_dir = tmp_path / "other" / "custom.mismatch.parquet"
    mismatch_dir.mkdir(parents=True)
    pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1704096000000], "v": [1.0]}).write_parquet(
        mismatch_dir / "data.parquet"
    )
    MetadataManager.generate(mismatch_dir, category="timeseries", table_id="custom.mismatch", provider="baostock", timezone="UTC")
    SyncManager(data_dir=str(tmp_path / "other")).sync("custom.mismatch", formats=["parquet"])

    # 5. 验证 mounts 按书写顺序优先采用靠前的目录
    cq.data.write(
        "external.alpha.factor",
        pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1704096000000], "score": [0.12]}),
        category="timeseries",
        data_dir=primary_dir,
        tz="Asia/Shanghai",
    )
    monkeypatch.setattr(cq.data.settings, "mounts", [str(primary_dir), str(mount_dir)])
    df_primary = DataReader().read_series("external.alpha.factor")
    assert df_primary["score"][0] == pytest.approx(0.12)


def test_unified_config_shared_root_and_child_override(tmp_path, monkeypatch):
    """验证统一 cqdata.yaml 顶层 root 由 offline 与 living 共同继承，且子段显式 root 可局部覆写。"""
    from cq.data.living.config import load_living_config

    shared_root = tmp_path / "quant_prod"
    living_override_root = tmp_path / "living_custom"
    unified_yaml = tmp_path / "cqdata.yaml"
    unified_yaml.write_text(
        f"""
root: "{shared_root.as_posix()}"

logs:
  dir: "logs"
  level: "WARNING"
  max_size_mb: 80

mounts:
  - "data/offline"
  - "data/living"

offline:
  storage:
    dir: "data/offline"

living:
  storage:
    enabled: true
    dir: "data/living"
  streams: []
""",
        encoding="utf-8",
    )

    monkeypatch.setenv("CQDATA_CONFIG", str(unified_yaml))
    s = Settings()
    lc = load_living_config(unified_yaml)

    assert Path(s.config.storage.dir) == shared_root / "data/offline"
    assert [Path(m) for m in s.mounts] == [shared_root / "data/offline", shared_root / "data/living"]
    assert Path(s.log_dir) == shared_root / "logs"
    assert s.log_level == "WARNING"
    assert s.logs.max_size_mb == 80
    assert Path(lc.storage.dir) == shared_root / "data/living"
    assert Path(lc.logs.dir) == shared_root / "logs"
    assert lc.logs.level == "WARNING"

    # 子段显式 root 优先于顶层 root
    override_yaml = tmp_path / "cqdata_override.yaml"
    override_yaml.write_text(
        f"""
root: "{shared_root.as_posix()}"

offline:
  storage:
    dir: "data/offline"

living:
  root: "{living_override_root.as_posix()}"
  storage:
    dir: "data/living"
  streams: []
""",
        encoding="utf-8",
    )
    lc_override = load_living_config(override_yaml)
    assert Path(lc_override.storage.dir) == living_override_root / "data/living"


def test_top_level_mounts_readonly_without_offline_and_dedup(tmp_path, monkeypatch):
    """验证纯只读配置不写 offline 段时不扫描本地 data/offline，且 mounts 与 primary_dir 重合时自动物理去重。"""
    import polars as pl
    from cq.data.service.metadata_reader import MetadataReader
    from cq.data.storage.resolver import scan_mounted_tables

    off_dir = tmp_path / "data/offline"
    liv_dir = tmp_path / "data/living"
    (off_dir / "t1.parquet").mkdir(parents=True)
    pl.DataFrame({"a": [1]}).write_parquet(off_dir / "t1.parquet" / "data.parquet")
    (off_dir / "t1.parquet" / "metadata.json").write_text(
        '{"table_id": "t1", "format": "parquet", "category": "timeseries"}', encoding="utf-8"
    )
    (liv_dir / "t2").mkdir(parents=True)
    pl.DataFrame({"a": [2]}).write_parquet(liv_dir / "t2" / "data.parquet")
    (liv_dir / "t2" / "metadata.json").write_text(
        '{"table_id": "t2", "format": "parquet", "category": "timeseries"}', encoding="utf-8"
    )

    ro_yaml = tmp_path / "readonly.yaml"
    ro_yaml.write_text(
        f"""
root: "{tmp_path.as_posix()}"
mounts:
  - "data/living"
""",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CQDATA_CONFIG", str(ro_yaml))
    s = Settings()
    assert s.config.storage.dir == str(tmp_path / "data/offline")
    assert [Path(m) for m in s.mounts] == [liv_dir]

    # 读侧完全独立，仅扫描 mounts，绝不会去扫本地 data/offline
    mr = MetadataReader(mount_dirs=s.mounts)
    assert mr.list_series_tables() == ["t2"]

    # 当 primary_dir 为 data/offline 且 mounts 同时包含 data/offline 与 data/living 时不重复扫描
    table_map = scan_mounted_tables(off_dir, [off_dir, liv_dir, off_dir])
    assert sorted(table_map.keys()) == [("t1", "parquet"), ("t2", "parquet")]
