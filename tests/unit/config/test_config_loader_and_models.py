"""
tests/unit/config/test_config_loader_and_models.py

cq/data/config/loader.py、models.py 与 app.py 单元测试：
覆盖环境变量插值异常、.env 加载、YAML 空文件/非字典校验、rebase_path 边界、
以及统一 AppConfig 的 apply_root 与顶层 providers 共享契约。
"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from cq.data.config.app import AppConfig, load_config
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


def test_app_config_and_apply_root(tmp_path):
    # 非字典输入直接透传给 Pydantic 抛 ValidationError
    with pytest.raises(ValidationError):
        AppConfig.model_validate(["not-a-dict"])
    with pytest.raises(ValidationError):
        OfflineConfig.model_validate(["not-a-dict"])

    cfg = AppConfig.model_validate(
        {
            "root": "  ",
            "mounts": ["ext_mount"],
            "logs": {"dir": "custom_logs", "level": "debug", "max_size_mb": 20, "retention_days": None},
            "offline": {
                "storage": {"dir": "custom_data"},
                "plugins": ["my_pkg.plugin", "plugins/local_drv.py"],
            },
        }
    )
    assert cfg.root == "."
    assert cfg.offline.storage.dir == "custom_data"
    assert cfg.logs.dir == "custom_logs"
    assert cfg.logs.level == "DEBUG"
    assert cfg.logs.max_size_mb == 20
    assert cfg.logs.retention_days is None

    # apply_root(".") 保持原样
    assert cfg.apply_root(".").offline.storage.dir == "custom_data"

    # apply_root(tmp_path) 统一重基 mounts / logs / offline.storage / 脚本路径插件，包名保持不变
    cfg.apply_root(tmp_path)
    assert Path(cfg.mounts[0]) == tmp_path / "ext_mount"
    assert Path(cfg.offline.storage.dir) == tmp_path / "custom_data"
    assert Path(cfg.logs.dir) == tmp_path / "custom_logs"
    assert cfg.offline.plugins[0] == "my_pkg.plugin"
    assert Path(cfg.offline.plugins[1]) == tmp_path / "plugins/local_drv.py"


def test_top_level_providers_shared_across_offline_and_living(tmp_path):
    """顶层 providers 唯一事实来源：同时供 Offline 读取并自动注入 Living 源项默认参数。"""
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

living:
  storage:
    dir: "data/living"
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
      sources: [qmt]
""",
        encoding="utf-8",
    )

    app_cfg = load_config(cfg_file)
    assert app_cfg.get_provider_config("qmt") == {
        "url": "http://127.0.0.1:18800",
        "token": "secret-quote-key",
        "timeout": 30.0,
    }
    assert app_cfg.get_provider_config("tdx") == {"mode": "online"}
    assert app_cfg.get_provider_config("nonexistent") == {}
    # Living 源项自动获得顶层 providers.qmt 的默认连接参数
    qmt_sym_src = app_cfg.living.symbols["cn"].sources[0]
    assert qmt_sym_src.get("url") == "http://127.0.0.1:18800"
    assert qmt_sym_src.get("token") == "secret-quote-key"


def test_app_config_invalid_providers_raises_validation_error():
    """非法非 dict 的 providers 字段必须严格抛出 ValidationError。"""
    with pytest.raises(ValidationError):
        AppConfig.model_validate({"providers": "invalid-not-a-dict"})


def test_app_config_living_storage_dir_none_and_custom_rebase(tmp_path):
    """验证 root 非 '.' 时 living.storage.dir=None 保持 None 并按 offline.storage.dir 解析纯文件名缓存。"""
    from cq.data.living.runtime import LivingRuntime

    app_none = AppConfig.model_validate(
        {
            "root": str(tmp_path),
            "proxy": {"type": "http", "address": "127.0.0.1:7890"},
            "offline": {"storage": {"dir": "off_dir"}},
            "living": {
                "storage": {"dir": None},
                "calendars": {
                    "cn": {
                        "timezone": "Asia/Shanghai",
                        "file": "cal.json",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30"],
                    },
                    "sub": {
                        "timezone": "Asia/Shanghai",
                        "file": "nested/sub_cal.json",
                        "update_at": None,
                        "sources": ["szse"],
                        "sessions": ["09:30-11:30"],
                    },
                },
            },
        }
    )
    assert app_none.living.storage.dir is None
    assert Path(app_none.living.calendars["cn"].file) == tmp_path / "off_dir/cal.json"
    assert Path(app_none.living.calendars["sub"].file) == tmp_path / "nested/sub_cal.json"

    # LivingRuntime 直接接收 AppConfig：自动提取 living / proxy / offline.storage.dir 回退
    rt = LivingRuntime(app_none, storage_enabled=False)
    assert Path(rt.context.storage_dir) == tmp_path / "off_dir"
    assert rt.context.proxy is not None and rt.context.proxy.address == "127.0.0.1:7890"


@pytest.mark.parametrize(
    "bad_payload",
    [
        {"unknown_root_key": 1},
        {"offline": {"root": "/tmp"}},
        {"offline": {"logs": {"dir": "logs"}}},
        {"offline": {"proxy": {"type": "http", "address": "127.0.0.1:7890"}}},
        {"offline": {"providers": {"qmt": {"url": "http://127.0.0.1:18800"}}}},
        {"living": {"root": "/tmp"}},
        {"living": {"logs": {"dir": "logs"}}},
        {"living": {"proxy": {"type": "http", "address": "127.0.0.1:7890"}}},
        {"living": {"providers": {"qmt": {"url": "http://127.0.0.1:18800"}}}},
        {"logs": {"unknown_log_opt": True}},
        {"proxy": {"type": "http", "address": "127.0.0.1:7890", "extra_field": 1}},
    ],
)
def test_extra_forbid_rejects_legacy_and_unknown_keys(bad_payload):
    """确认删除旧子段兼容后，AppConfig/OfflineConfig/LivingConfig 对未知与旧子段键执行 Fail-Fast。"""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        AppConfig.model_validate(bad_payload)


def test_app_config_apply_root_idempotent_and_guards_double_rebase():
    """验证 apply_root 对同目录调用幂等，对已重基实例二次切换不同目录直接报错防双重拼接。"""
    cfg = AppConfig.model_validate({"root": "ws_a"})
    assert Path(cfg.logs.dir) == Path("ws_a/logs")
    assert Path(cfg.offline.storage.dir) == Path("ws_a/data/offline")

    # 同目录重入幂等
    cfg.apply_root("ws_a")
    assert Path(cfg.logs.dir) == Path("ws_a/logs")

    # 切换不同目录必须报错，禁止静默拼接出 ws_b/ws_a/logs
    with pytest.raises(ValueError, match="禁止再次 apply_root"):
        cfg.apply_root("ws_b")


def test_load_config_non_dict_living_or_storage_raises_validation_error(tmp_path):
    """YAML 中 living 或 living.storage 非 dict 时，即使传入 living_storage_dir 也应抛出标准 ValidationError。"""
    from pydantic import ValidationError

    bad_living = tmp_path / "bad_living.yaml"
    bad_living.write_text('living: "invalid"\n', encoding="utf-8")
    with pytest.raises(ValidationError):
        load_config(bad_living, living_storage_dir="override_dir")

    bad_storage = tmp_path / "bad_storage.yaml"
    bad_storage.write_text('living:\n  storage: "invalid"\n', encoding="utf-8")
    with pytest.raises(ValidationError):
        load_config(bad_storage, living_storage_dir="override_dir")


def test_living_validators_do_not_mutate_input_dict():
    """验证 StreamConfig / CalendarConfig / EventConfig 的 before validator 不原地污染调用方入参 dict。"""
    from cq.data.config.living import CalendarConfig, EventConfig, StreamConfig

    raw_cal = {
        "timezone": "Asia/Shanghai",
        "file": "cal.json",
        "update_at": "08:30",
        "sources": ["szse"],
        "sessions": ["09:30-11:30"],
    }
    CalendarConfig.model_validate(raw_cal)
    assert raw_cal["sources"] == ["szse"]

    raw_stream = {
        "table": "ashare.snapshot.living",
        "calendar": "cn",
        "sources": ["tencent"],
        "flush": {"chunk": "10m", "archive": "15:05"},
    }
    StreamConfig.model_validate(raw_stream)
    assert raw_stream["sources"] == ["tencent"]
    assert "name" not in raw_stream

    raw_event = {
        "table": "ashare.xdxr.eastmoney.living",
        "calendar": "cn",
        "update_at": "09:00",
        "sources": ["qmt"],
    }
    EventConfig.model_validate(raw_event)
    assert raw_event["sources"] == ["qmt"]
    assert "name" not in raw_event
