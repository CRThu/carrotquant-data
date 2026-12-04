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
