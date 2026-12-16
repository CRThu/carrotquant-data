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
    assert s.offline.storage.dir == "data/offline"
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

    assert Path(s.offline.storage.dir) == root_dir / "data/offline"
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
    assert s.offline.storage.dir == "/from/dotenv/offline"


def test_cqdata_configure_from_file_and_property_assignment(tmp_path):
    """测试通过 cq.data.configure 显式加载与 settings 属性透传"""
    config_file = tmp_path / "test_cfg.yaml"
    config_file.write_text("offline:\n  storage:\n    dir: '/path/from/yaml'\n", encoding="utf-8")

    cq.data.configure(config_file)
    assert cq.data.settings.offline.storage.dir == "/path/from/yaml"

    cq.data.settings.offline.storage.dir = "data/offline"
    assert cq.data.settings.offline.storage.dir == "data/offline"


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

    monkeypatch.setattr(cq.data.settings.offline.storage, "dir", str(primary_dir))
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
    from cq.data.config.living import load_living_config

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

    assert Path(s.offline.storage.dir) == shared_root / "data/offline"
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
    assert s.offline.storage.dir == str(tmp_path / "data/offline")
    assert [Path(m) for m in s.mounts] == [liv_dir]

    # 读侧完全独立，仅扫描 mounts，绝不会去扫本地 data/offline
    mr = MetadataReader(mount_dirs=s.mounts)
    assert mr.list_series_tables() == ["t2"]

    # 当 primary_dir 为 data/offline 且 mounts 同时包含 data/offline 与 data/living 时不重复扫描
    table_map = scan_mounted_tables(off_dir, [off_dir, liv_dir, off_dir])
    assert sorted(table_map.keys()) == [("t1", "parquet"), ("t2", "parquet")]


def test_settings_peer_offline_and_living_symmetry(tmp_path: Path, monkeypatch) -> None:
    """Settings 平级暴露 offline 与 living（零旧版 .config 兼容垫片），并同步顶层共享参数。"""
    from cq.data.config import LivingConfig, OfflineConfig

    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    monkeypatch.chdir(tmp_path)

    s = Settings()
    assert isinstance(s.offline, OfflineConfig)
    assert isinstance(s.living, LivingConfig)
    assert not hasattr(s, "config")

    s.log_dir = "custom_logs"
    s.log_level = "debug"
    assert s.logs.dir == "custom_logs"
    assert s.offline.logs.dir == "custom_logs"
    assert s.living.logs.dir == "custom_logs"
    assert s.logs.level == "DEBUG"
    assert s.offline.logs.level == "DEBUG"
    assert s.living.logs.level == "DEBUG"

    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        """
root: "."
proxy:
  type: http
  address: "127.0.0.1:7890"
offline:
  storage:
    dir: "data/offline"
living:
  storage:
    dir: "data/living"
""",
        encoding="utf-8",
    )
    s.load_from_file(cfg_file)
    assert s.offline.proxy is not None and s.offline.proxy.address == "127.0.0.1:7890"
    assert s.living.proxy is not None and s.living.proxy.address == "127.0.0.1:7890"

    s.configure(proxy={"type": "socks5", "address": "127.0.0.1:10808"})
    assert s.offline.proxy is not None and s.offline.proxy.address == "127.0.0.1:10808"
    assert s.living.proxy is not None and s.living.proxy.address == "127.0.0.1:10808"


def test_settings_multi_step_configure_and_setter_ssot_consistency(tmp_path: Path, monkeypatch) -> None:
    """验证多步 configure() 与 log_dir/log_level setter 经 _raw SSOT 重建后三方状态严格一致。"""
    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    monkeypatch.chdir(tmp_path)

    root_a = tmp_path / "root_a"
    root_b = tmp_path / "root_b"
    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        f"""
root: "{root_a.as_posix()}"
mounts:
  - "data/offline"
  - "data/living"
logs:
  dir: "logs"
  level: "INFO"
offline:
  storage:
    dir: "data/offline"
living:
  storage:
    dir: "data/living"
""",
        encoding="utf-8",
    )

    s = Settings()
    s.load_from_file(cfg_file)
    assert Path(s.offline.storage.dir) == root_a / "data/offline"
    assert Path(s.living.storage.dir) == root_a / "data/living"

    # 1. log_dir / log_level setter 后再调用 configure(proxy=...)，living.logs 不得回退
    s.log_dir = "custom_logs"
    s.log_level = "warning"
    s.configure(proxy={"type": "http", "address": "127.0.0.1:7890"})
    assert Path(s.logs.dir) == root_a / "custom_logs"
    assert Path(s.offline.logs.dir) == root_a / "custom_logs"
    assert Path(s.living.logs.dir) == root_a / "custom_logs"
    assert s.logs.level == "WARNING"
    assert s.offline.logs.level == "WARNING"
    assert s.living.logs.level == "WARNING"

    # 2. 已有 root 下再调用 configure(logs=...)，三方 logs.dir 均应基于当前 root 重基
    s.configure(logs={"dir": "rebased_logs", "level": "DEBUG"})
    assert Path(s.logs.dir) == root_a / "rebased_logs"
    assert Path(s.offline.logs.dir) == root_a / "rebased_logs"
    assert Path(s.living.logs.dir) == root_a / "rebased_logs"

    # 3. 二次切换 root（root_a -> root_b），mounts / offline / living 全部对称迁移至 root_b
    s.configure(root=root_b)
    assert [Path(m) for m in s.mounts] == [root_b / "data/offline", root_b / "data/living"]
    assert Path(s.offline.storage.dir) == root_b / "data/offline"
    assert Path(s.living.storage.dir) == root_b / "data/living"
    assert Path(s.logs.dir) == root_b / "rebased_logs"
    assert Path(s.offline.logs.dir) == root_b / "rebased_logs"
    assert Path(s.living.logs.dir) == root_b / "rebased_logs"

    # 4. 直接赋值 mounts 后再调用 configure(logs=...)，mounts 不得被 _raw 旧值覆写
    s.mounts = []
    s.configure(logs={"level": "ERROR"})
    assert s.mounts == []
    assert s.logs.level == "ERROR"
    assert s.living.logs.level == "ERROR"


def test_settings_transactional_configure_and_setter_rebase_edge_cases(tmp_path: Path, monkeypatch) -> None:
    """验证事务性 _commit_raw：无 logs 段双重重基防御、YAML+参数单遍提交、异常零半途污染。"""
    from cq.data.config.models import LogsConfig

    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    monkeypatch.chdir(tmp_path)

    # 1. 无 logs 段 + 相对 root 下改 log_level，再调 configure(proxy=...) 不得双重重基为 sub/sub/logs
    s1 = Settings()
    s1.configure(root="sub")
    assert Path(s1.log_dir) == Path("sub/logs")
    s1.log_level = "DEBUG"
    assert Path(s1.log_dir) == Path("sub/logs")
    s1.configure(proxy={"type": "http", "address": "127.0.0.1:7890"})
    assert Path(s1.log_dir) == Path("sub/logs")
    assert Path(s1.offline.logs.dir) == Path("sub/logs")
    assert Path(s1.living.logs.dir) == Path("sub/logs")

    # 2. 无 logs 段 + 绝对 root_a 下改 log_level，切换至 root_b 时 logs.dir 必须跟着迁移
    root_a = tmp_path / "root_a"
    root_b = tmp_path / "root_b"
    s2 = Settings()
    s2.configure(root=root_a)
    s2.log_level = "WARNING"
    assert Path(s2.log_dir) == root_a / "logs"
    s2.configure(root=root_b)
    assert Path(s2.log_dir) == root_b / "logs"
    assert Path(s2.living.logs.dir) == root_b / "logs"

    # 3. configure(logs=LogsConfig(...)) 在非 "." root 下：相对路径重基，绝对路径保持不变
    s2.configure(logs=LogsConfig(dir="rel_logs", level="INFO", file=False))
    assert Path(s2.log_dir) == root_b / "rel_logs"
    assert Path(s2.living.logs.dir) == root_b / "rel_logs"
    abs_log = tmp_path / "abs_logs"
    s2.configure(logs=LogsConfig(dir=str(abs_log), level="INFO", file=False))
    assert Path(s2.log_dir) == abs_log
    assert Path(s2.living.logs.dir) == abs_log

    # 4. configure(config_path=..., proxy=...) 单遍校验：YAML 中 living 含 proxy: true 但缺顶层 proxy 时可被参数补齐
    for env_key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(env_key, raising=False)
    proxy_yaml = tmp_path / "living_needs_proxy.yaml"
    proxy_yaml.write_text(
        """
living:
  streams:
    - table: ashare.snapshot
      calendar: cn
      symbols: cn
      flush:
        chunk: "1m"
        archive: "15:05"
      sources:
        - name: eastmoney
          proxy: true
  calendars:
    cn:
      file: cal.json
      update_at: "08:30"
      timezone: Asia/Shanghai
      sessions: ["09:30-11:30"]
      sources: [szse]
  symbols:
    cn:
      kind: ashare
      calendar: cn
      file: sym.json
      update_at: "08:30"
      timezone: Asia/Shanghai
      sources: [eastmoney]
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="proxy"):
        Settings().load_from_file(proxy_yaml)
    s3 = Settings()
    s3.configure(proxy_yaml, proxy={"type": "http", "address": "127.0.0.1:7890"})
    assert s3.living.proxy is not None and s3.living.proxy.address == "127.0.0.1:7890"
    assert len(s3.living.streams[0].sources) == 1
    assert s3.living.streams[0].sources[0].proxy is True

    # 5. configure(config_path=..., root=ws) 单遍提交：相对 .py 插件应基于新 root 加载
    ws = tmp_path / "ws_plugin"
    ws.mkdir()
    plugin_file = ws / "my_test_plugin.py"
    plugin_file.write_text("PLUGIN_LOADED_MARKER = True\n", encoding="utf-8")
    plugin_yaml = tmp_path / "plugin_cfg.yaml"
    plugin_yaml.write_text(
        """
offline:
  plugins:
    - "my_test_plugin.py"
""",
        encoding="utf-8",
    )
    s4 = Settings()
    s4.configure(plugin_yaml, root=ws)
    assert [Path(p) for p in s4.plugins] == [plugin_file]

    # 6. 原子回滚：后置参数抛异常时 _raw 与已有状态不被半途污染
    before_proxy = s3.proxy.model_dump() if s3.proxy else None
    before_raw = dict(s3._raw)
    with pytest.raises(TypeError, match="logs must be LogsConfig or dict"):
        s3.configure(proxy={"type": "socks5", "address": "127.0.0.1:10808"}, logs="bad_type")  # type: ignore[arg-type]
    assert (s3.proxy.model_dump() if s3.proxy else None) == before_proxy
    assert s3._raw == before_raw
