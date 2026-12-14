"""
tests/unit/config/test_config_loader_and_models.py

cq/data/config/loader.py 与 cq/data/config/models.py 单元测试：
覆盖环境变量插值异常、.env 加载、YAML 空文件/非字典校验、rebase_path 边界、
以及 OfflineConfig 扁平兼容写法与 apply_root 路径解析分支。
"""

from pathlib import Path

import pytest

from cq.data.config.loader import expand_env_vars, load_yaml_with_env, rebase_path
from cq.data.config.models import OfflineConfig


def test_expand_env_vars_raises_when_missing_without_default(monkeypatch):
    monkeypatch.delenv("CQ_MISSING_VAR_XYZ", raising=False)
    with pytest.raises(ValueError, match="CQ_MISSING_VAR_XYZ"):
        expand_env_vars({"key": "${CQ_MISSING_VAR_XYZ}"})


def test_load_yaml_with_env_empty_nondict_and_dotenv(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("CQ_DOTENV_TOKEN=from_dotenv\n", encoding="utf-8")

    cfg_path = tmp_path / "cfg.yaml"
    cfg_path.write_text("token: ${CQ_DOTENV_TOKEN}\n", encoding="utf-8")
    loaded = load_yaml_with_env(cfg_path, load_local_dotenv=True)
    assert loaded == {"token": "from_dotenv"}

    empty_path = tmp_path / "empty.yaml"
    empty_path.write_text("", encoding="utf-8")
    assert load_yaml_with_env(empty_path) == {}

    list_path = tmp_path / "list.yaml"
    list_path.write_text("- item1\n- item2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="expected dictionary"):
        load_yaml_with_env(list_path)


def test_rebase_path_edge_cases(tmp_path):
    assert rebase_path(None, tmp_path, None) is None
    assert rebase_path("rel/dir", ".", None) == "rel/dir"
    abs_target = str((tmp_path / "abs").resolve())
    assert rebase_path(abs_target, tmp_path / "root") == abs_target


def test_offline_config_unwrap_flat_fields_and_apply_root(tmp_path):
    from cq.data.config.models import GlobalConfig

    # 非字典输入直接透传给 Pydantic 抛 ValidationError
    with pytest.raises(Exception):
        OfflineConfig.model_validate(["not-a-dict"])

    cfg = OfflineConfig.model_validate(
        {
            "root": "  ",
            "storage": {"dir": "custom_data"},
            "logs": {"dir": "custom_logs", "level": "debug", "max_size_mb": 20, "retention_days": None},
            "plugins": ["my_pkg.plugin", "plugins/local_drv.py"],
        }
    )
    assert cfg.root == "."
    assert cfg.storage.dir == "custom_data"
    assert cfg.logs.dir == "custom_logs"
    assert cfg.logs.level == "DEBUG"
    assert cfg.logs.max_size_mb == 20
    assert cfg.logs.retention_days is None

    # apply_root(".") 保持原样
    assert cfg.apply_root(".").storage.dir == "custom_data"

    # apply_root(tmp_path) 仅对脚本路径插件/storage/logs 做相对路径归位，包名保持不变
    cfg.apply_root(tmp_path)
    assert Path(cfg.storage.dir) == tmp_path / "custom_data"
    assert Path(cfg.logs.dir) == tmp_path / "custom_logs"

    gcfg = GlobalConfig.model_validate({"root": str(tmp_path), "mounts": ["ext_mount"]})
    assert Path(gcfg.mounts[0]) == tmp_path / "ext_mount"
    assert cfg.plugins[0] == "my_pkg.plugin"
    assert Path(cfg.plugins[1]) == tmp_path / "plugins/local_drv.py"


def test_top_level_providers_inheritance_and_override(tmp_path):
    """顶层 providers 应同时继承给 GlobalConfig、OfflineConfig 与 LivingConfig，且支持局部覆写。"""
    from cq.data.config.models import load_global_config, load_offline_config
    from cq.data.living.config.models import load_living_config

    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        """
root: "."
providers:
  qmt:
    url: "http://127.0.0.1:18800"
    token: "secret-quote-key"
    timeout: 30.0
  tdx:
    mode: "online"

offline:
  storage:
    dir: "data/offline"
  providers:
    qmt:
      download_before_read: false
      timeout: 45.0

living:
  storage:
    dir: "data/living"
  providers:
    qmt:
      mode: "ws"
""",
        encoding="utf-8",
    )

    g_cfg = load_global_config(cfg_file)
    assert g_cfg.providers["qmt"]["url"] == "http://127.0.0.1:18800"
    assert g_cfg.providers["qmt"]["token"] == "secret-quote-key"

    off_cfg = load_offline_config(cfg_file)
    assert off_cfg.providers["qmt"] == {
        "url": "http://127.0.0.1:18800",
        "token": "secret-quote-key",
        "timeout": 45.0,
        "download_before_read": False,
    }
    assert off_cfg.providers["tdx"] == {"mode": "online"}

    liv_cfg = load_living_config(cfg_file)
    assert liv_cfg.get_provider_config("qmt") == {
        "url": "http://127.0.0.1:18800",
        "token": "secret-quote-key",
        "timeout": 30.0,
        "mode": "ws",
    }
    assert liv_cfg.get_provider_config("tdx") == {"mode": "online"}
    assert liv_cfg.get_provider_config("nonexistent") == {}


def test_top_level_providers_invalid_section_not_swallowed_and_deepcopy_isolated(tmp_path):
    """子段非 dict 的非法 providers 不得被静默吞没；顶层嵌套可变对象必须深拷贝隔离。"""
    import pytest
    from pydantic import ValidationError
    from cq.data.config.loader import unwrap_config_section
    from cq.data.config.models import OfflineConfig

    bad_raw = {
        "providers": {"qmt": {"url": "http://127.0.0.1:18800"}},
        "offline": {"providers": "invalid-not-a-dict"},
    }
    unwrapped = unwrap_config_section(bad_raw, "offline")
    assert unwrapped["providers"] == "invalid-not-a-dict"
    with pytest.raises(ValidationError):
        OfflineConfig.model_validate(bad_raw)

    # 深拷贝隔离：修改 unwrapped 嵌套字段不得污染原始 raw
    nested_raw = {
        "providers": {"qmt": {"url": "http://127.0.0.1:18800", "extra": {"tags": ["a"]}}},
        "offline": {"providers": {"qmt": {"timeout": 15.0}}},
    }
    u1 = unwrap_config_section(nested_raw, "offline")
    u1["providers"]["qmt"]["extra"]["tags"].append("mutated")
    assert nested_raw["providers"]["qmt"]["extra"]["tags"] == ["a"]
