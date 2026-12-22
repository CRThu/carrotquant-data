"""
tests/unit/living/test_living_framework.py

CarrotQuant Living 架构骨架单元测试。
测试日历显式复用 (Calendar = TradeDates + Sessions)、日历源与行情驱动字典展开与归一化、A 股个股与指数快照序列化及 CLI 挂载。
"""

from pathlib import Path
import pytest
from typer.testing import CliRunner

from cq.data.config.app import load_config
from cq.data.config.living import (
    LivingConfig,
    StreamConfig,
    ProviderConfig,
    ServerConfig,
    CalendarConfig,
    SourceItemConfig,
    StorageConfig,
    SymbolsConfig,
    FlushConfig,
    FallbackConfig,
    parse_duration,
    parse_session,
)
from cq.data.living.model.frame import (
    AShareSnapshotFrame,
    AIndexSnapshotFrame,
)
from cq.data.entrypoints.cli import app
from cq.data.living.provider import ProbeResult

runner = CliRunner()


def test_parse_duration():
    """测试人性化时间跨度解析"""
    assert parse_duration("3s") == 3.0
    assert parse_duration("10m") == 600.0
    assert parse_duration("1.5h") == 5400.0
    assert parse_duration(5) == 5.0


def test_parse_session():
    """测试开盘时段区间字符串解析与跨日判定"""
    s1 = parse_session("09:30-11:30")
    assert s1.start == "09:30:00"
    assert s1.end == "11:30:00"
    assert not s1.cross_midnight

    s2 = parse_session("21:00-02:30")
    assert s2.start == "21:00:00"
    assert s2.end == "02:30:00"
    assert s2.cross_midnight


def test_living_config_defaults_and_expansion():
    """测试配置默认值、日历复用、日历源展开与驱动字典展开支持"""
    cfg = LivingConfig(
        server=ServerConfig(ws="ws://127.0.0.1:9000/custom-ws", token="secret-tok"),
        calendars={
            "cn_stock": CalendarConfig(
                update_at=None,
                timezone="Asia/Shanghai",
                file="data/living/cache/trade_calendar.json",
                sources=[
                    "szse",
                    {"name": "baostock", "timeout": "5s", "retry": 3},
                ],
                sessions=["09:30-11:30", "13:00-15:00"],
            )
        },
        streams=[
            StreamConfig(
                flush=FlushConfig(archive="15:05"),
                table="test.snapshot",
                calendar="cn_stock",
                sources=[
                    "eastmoney",
                    ProviderConfig(name="tencent", timeout="2s", batch_size=500),
                    "sina",
                ],
            )
        ],
    )
    assert cfg.server.ws == "ws://127.0.0.1:9000/custom-ws"
    assert cfg.server.host == "127.0.0.1"
    assert cfg.server.port == 9000
    assert cfg.server.ws_path == "/custom-ws"
    assert cfg.server.token == "secret-tok"
    assert cfg.server.ws_url == "ws://127.0.0.1:9000/custom-ws"
    assert cfg.storage.enabled is True
    assert cfg.storage.dir is None
    custom_storage = StorageConfig(enabled=False, dir="   ")
    assert custom_storage.enabled is False
    assert custom_storage.dir is None
    cal = cfg.get_calendar("cn_stock")
    assert cal is not None
    assert len(cal.parsed_sessions) == 2
    assert cal.parsed_sessions[0].start == "09:30:00"

    # 验证 sources 展开、顺位优先级与属性获取
    assert len(cal.sources) == 2
    assert cal.sources[0].name == "szse"
    assert cal.sources[0].priority == 1
    assert cal.sources[1].name == "baostock"
    assert cal.sources[1].priority == 2
    assert cal.sources[1].timeout == "5s"
    assert cal.sources[1].retry == 3
    assert cal.sources[1].get("retry") == 3
    assert cal.sources[1].get("nonexistent", 999) == 999

    stream = cfg.get_stream("test.snapshot")
    assert stream is not None
    assert stream.table == "test.snapshot"
    assert stream.calendar == "cn_stock"
    assert stream.interval_seconds == 3.0
    assert stream.flush.chunk == "10m"
    assert stream.flush.archive == "15:05"
    assert stream.fallback.max_failures == 2
    assert stream.fallback.health_check_seconds == 30.0

    # 验证 sources 按顺序自动赋予优先级
    assert [p.name for p in stream.sources] == ["eastmoney", "tencent", "sina"]
    assert [p.priority for p in stream.sources] == [1, 2, 3]
    # 验证字典展开项的属性
    assert stream.sources[1].timeout_seconds == 2.0
    assert stream.sources[1].batch_size == 500
    assert stream.sources[1].get("batch_size") == 500


def test_load_living_yaml(config_dir):
    """测试从实际 yaml 文件载入配置"""
    yaml_path = config_dir / "cqdata.yaml"
    assert yaml_path.exists(), f"config/cqdata.yaml not found at {yaml_path}"

    app_cfg = load_config(yaml_path)
    cfg = app_cfg.living
    assert cfg.server.ws == "ws://127.0.0.1:8765/ws"
    assert cfg.server.host == "127.0.0.1"
    assert cfg.server.port == 8765
    assert cfg.server.ws_path == "/ws"
    assert cfg.server.token is None
    assert cfg.server.ws_url == "ws://127.0.0.1:8765/ws"
    assert app_cfg.logs.dir == "logs"
    assert app_cfg.logs.level == "INFO"
    assert cfg.storage.enabled is True
    assert cfg.storage.dir == "data/living"
    assert "cn_stock" in cfg.calendars
    assert "cn_ashare" in cfg.symbols
    assert "cn_aindex" in cfg.symbols
    assert "eastmoney" in cfg.limiters
    assert cfg.limiters["eastmoney"].concurrency == 1
    assert cfg.limiters["eastmoney"].min_interval == 1.0
    assert cfg.limiters["eastmoney"].rpm == 45
    assert len(cfg.streams) >= 2

    cal = cfg.get_calendar("cn_stock")
    assert cal is not None
    assert cal.update_at == "08:30"
    assert len(cal.parsed_sessions) == 2
    assert [s.name for s in cal.sources] == ["szse", "baostock"]

    ashare_pool = cfg.get_symbols("cn_ashare")
    assert ashare_pool is not None
    assert ashare_pool.kind == "ashare"
    assert ashare_pool.update_at == "09:15"
    assert [s.name for s in ashare_pool.sources] == ["sina", "eastmoney"]

    stock_stream = cfg.get_stream("ashare.snapshot.living")
    assert stock_stream is not None
    assert stock_stream.table == "ashare.snapshot.living"
    assert stock_stream.calendar == "cn_stock"
    assert stock_stream.symbols == "cn_ashare"
    assert len(stock_stream.sources) == 5
    assert [p.name for p in stock_stream.sources] == [
        "sina",
        "tencent",
        "wallstreetcn",
        "xueqiu",
        "eastmoney",
    ]
    assert stock_stream.sources[0].priority == 1
    assert stock_stream.sources[-1].get("interval") == "60s"

    index_stream = cfg.get_stream("aindex.snapshot.living")
    assert index_stream is not None
    assert index_stream.table == "aindex.snapshot.living"
    assert index_stream.calendar == "cn_stock"
    assert len(index_stream.sources) == 5
    assert index_stream.sources[0].name == "sina"


def test_ashare_snapshot_frame_to_dict():
    """测试 A 股个股快照帧序列化与字段展平 (对齐 ashare.snapshot.living)"""
    frame = AShareSnapshotFrame(
        symbol="sh.600000",
        timestamp=1764034260000,
        datetime="2026-11-24 09:31:00",
        price=10.69,
        open=10.62,
        high=10.75,
        low=10.45,
        close=10.69,
        preclose=10.75,
        volume=1250000.0,
        amount=13320000.0,
        bids=[(10.68, 500.0), (10.67, 300.0)],
        asks=[(10.69, 400.0), (10.70, 600.0)],
    )
    d = frame.to_dict()
    assert d["symbol"] == "sh.600000"
    assert d["price"] == 10.69
    assert d["bid1"] == 10.68
    assert d["bid_vol1"] == 500.0
    assert d["bid3"] == 0.0
    assert len(d) == 31


def test_aindex_snapshot_frame_to_dict():
    """测试 A 股指数快照帧序列化 (对齐 aindex.snapshot.living)"""
    frame = AIndexSnapshotFrame(
        symbol="sh.000001",
        timestamp=1764034260000,
        datetime="2026-11-24 09:31:00",
        price=3380.50,
        open=3375.20,
        high=3385.10,
        low=3370.00,
        close=3380.50,
        preclose=3372.00,
        volume=450000000.0,
        amount=620000000000.0,
    )
    d = frame.to_dict()
    assert d["symbol"] == "sh.000001"
    assert d["price"] == 3380.50
    assert d["volume"] == 450000000.0
    assert d["amount"] == 620000000000.0
    assert "bid1" not in d


def test_cli_living_commands(config_dir, monkeypatch):
    """测试 CLI 挂载与命令执行（离线 mock 探针，避免依赖外网）"""
    yaml_path = config_dir / "cqdata.yaml"

    # 1. 帮助命令
    result = runner.invoke(app, ["living", "--help"])
    assert result.exit_code == 0
    assert "Living 实时行情数据服务命令组" in result.output

    # 2. probe 测试（mock 数据源探针，验证离线可测性与正常输出）
    class _FakeProbeProvider:
        def __init__(self, name: str, table: str, ok: bool = True):
            self._name = name
            self._table = table
            self._ok = ok

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

        async def probe(self) -> ProbeResult:
            return ProbeResult(
                ok=self._ok,
                latency_ms=12.5,
                provider=self._name,
                table=self._table,
                sample_count=3 if self._ok else 0,
                error=None if self._ok else "mock timeout",
            )

    monkeypatch.setattr(
        "cq.data.living.provider.registry.LivingProviderRegistry.create",
        lambda p, table: _FakeProbeProvider(p.name, table, ok=True),
    )

    result_probe = runner.invoke(app, ["living", "probe", "--config", str(yaml_path)])
    assert result_probe.exit_code == 0
    assert "启动数据源探针健康检测" in result_probe.output
    assert "ashare.snapshot.living" in result_probe.output
    assert "aindex.snapshot.living" in result_probe.output
    assert "[OK]" in result_probe.output

    # 3. probe 异常退出码校验（任一数据源失败应返回 exit_code=1）
    monkeypatch.setattr(
        "cq.data.living.provider.registry.LivingProviderRegistry.create",
        lambda p, table: _FakeProbeProvider(p.name, table, ok=False),
    )
    result_probe_fail = runner.invoke(app, ["living", "probe", "--config", str(yaml_path)])
    assert result_probe_fail.exit_code == 1
    assert "[FAIL]" in result_probe_fail.output


def test_living_root_resolution_and_precedence(config_dir, tmp_path, monkeypatch):
    """测试顶层 root 重定向相对路径、保留绝对路径，以及 CLI > ENV > YAML 优先级。"""
    from pathlib import Path

    yaml_path = config_dir / "cqdata.yaml"

    # 1. 默认 root="." 保持相对路径解析至 storage.dir
    app_default = load_config(yaml_path)
    assert app_default.root == "."
    assert app_default.living.calendars["cn_stock"].file == "data/living/trade_calendar.json"
    assert app_default.living.symbols["cn_ashare"].file == "data/living/symbols_ashare.json"

    # 2. YAML 中 ${CQDATA_LIVING_ROOT} 插值重定向相对路径
    env_root = tmp_path / "env_root"
    monkeypatch.setenv("CQDATA_LIVING_ROOT", str(env_root))
    interp_yaml = tmp_path / "interp_cqdata.yaml"
    interp_yaml.write_text(
        yaml_path.read_text(encoding="utf-8").replace('root: "."', 'root: "${CQDATA_LIVING_ROOT:-.}"', 1),
        encoding="utf-8",
    )
    app_env = load_config(interp_yaml)
    assert Path(app_env.living.storage.dir) == env_root / "data/living"
    assert Path(app_env.logs.dir) == env_root / "logs"
    assert Path(app_env.living.calendars["cn_stock"].file) == env_root / "data/living/trade_calendar.json"
    assert Path(app_env.living.symbols["cn_ashare"].file) == env_root / "data/living/symbols_ashare.json"
    assert app_env.living.get_field("ashare.concept.eastmoney.living") is not None

    # 3. 显式参数 root 覆盖 YAML root，且绝对路径保持不变
    cli_root = tmp_path / "cli_root"
    abs_cal = (tmp_path / "abs_cal.json").resolve()
    custom_yaml = tmp_path / "custom_cqdata.yaml"
    custom_yaml.write_text(
        f"""
root: "."
logs:
  dir: "logs"
living:
  storage:
    dir: "data/living"
  calendars:
    cn_stock:
      timezone: "Asia/Shanghai"
      update_at: null
      sources: [szse]
      file: "{abs_cal.as_posix()}"
      sessions: ["09:30-11:30"]
""",
        encoding="utf-8",
    )
    app_cli = load_config(custom_yaml, root=str(cli_root))
    assert Path(app_cli.living.storage.dir) == cli_root / "data/living"
    assert Path(app_cli.logs.dir) == cli_root / "logs"
    assert Path(app_cli.living.calendars["cn_stock"].file) == abs_cal

    # 4. CLI status 支持 --config 与 CQDATA_CONFIG 环境变量
    res_status = runner.invoke(app, ["living", "status", "--config", str(yaml_path)])
    assert res_status.exit_code == 0
    assert "Living 服务配置地址" in res_status.output

    # 5. CQDATA_CONFIG 环境变量在未传 --config 时生效，且显式 --config 优先
    monkeypatch.setenv("CQDATA_CONFIG", str(yaml_path))
    res_env = runner.invoke(app, ["living", "status"])
    assert res_env.exit_code == 0
    assert "Living 服务配置地址" in res_env.output

    from cq.data.living.cli import _resolve_living_config_path
    assert _resolve_living_config_path(None) == str(yaml_path)
    assert _resolve_living_config_path(str(custom_yaml)) == str(custom_yaml)


def test_living_config_validates_refs_session_hours_jitter_and_flush():
    """验证 LivingConfig 引用完整性、parse_session 单数字小时、LimiterConfig.jitter 与 FlushConfig 校验。"""
    from pydantic import ValidationError
    from cq.data.config.living import (
        FlushConfig,
        LimiterConfig,
        ProviderConfig,
        SymbolsConfig,
    )

    with pytest.raises(ValueError, match="未定义的 calendar"):
        LivingConfig(
            streams=[
                StreamConfig(
                    flush=FlushConfig(archive="15:05"),
                    table="ashare.snapshot.living",
                    calendar="no_such_cal",
                    sources=[ProviderConfig(name="sina")],
                )
            ]
        )

    with pytest.raises(ValueError, match="未定义的 symbols"):
        LivingConfig(
            calendars={"cn_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai")},
            streams=[
                StreamConfig(
                    flush=FlushConfig(archive="15:05"),
                    table="ashare.snapshot.living",
                    calendar="cn_stock",
                    symbols="no_such_pool",
                    sources=[ProviderConfig(name="sina")],
                )
            ]
        )

    cal_cfg = CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", retry_interval="2m")
    sym_cfg = SymbolsConfig(kind="ashare", calendar="cn_stock", update_at=None, timezone="Asia/Shanghai", retry_interval="90s")
    assert cal_cfg.retry_interval_seconds == 120.0
    assert sym_cfg.retry_interval_seconds == 90.0

    sess = parse_session("9:30-11:30")
    assert sess.start == "09:30:00"
    assert sess.end == "11:30:00"
    assert sess.cross_midnight is False
    with pytest.raises(ValueError, match="非法时段"):
        parse_session("bad-time")

    with pytest.raises(ValueError, match="jitter"):
        LimiterConfig(jitter=(0.5, 0.1))

    with pytest.raises(ValidationError):
        FlushConfig(archive="")
    with pytest.raises(ValidationError):
        FlushConfig(archive="25:99")

    with pytest.raises(ValidationError):
        CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], file="cal.json")
    with pytest.raises(ValidationError):
        CalendarConfig(timezone="Asia/Shanghai", file="cal.json")
    with pytest.raises(ValidationError):
        CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Invalid/Zone", file="cal.json")
    with pytest.raises(ValidationError):
        SymbolsConfig(calendar="cn_stock", update_at=None, file="sym.json")
    with pytest.raises(ValidationError):
        FlushConfig()
    with pytest.raises(ValidationError):
        StreamConfig(table="ashare.snapshot.living")

    from cq.data.living.symbols.service import SymbolPoolService
    with pytest.raises(ValueError, match="timezone"):
        SymbolPoolService(SymbolsConfig(kind="ashare", calendar="cn_stock", update_at=None, file="sym.json"))

    # SymbolsConfig 在 LivingConfig 内自动继承所挂载 calendar 的 timezone，且校验未定义 calendar
    inherited_cfg = LivingConfig(
        calendars={"us_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="America/New_York")},
        symbols={"us_eq": SymbolsConfig(update_at=None, kind="us", calendar="us_stock")},
    )
    assert inherited_cfg.symbols["us_eq"].timezone == "America/New_York"

    with pytest.raises(ValueError, match="未定义的 calendar"):
        LivingConfig(
            calendars={"cn_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai")},
            symbols={"us_eq": SymbolsConfig(update_at=None, kind="us", calendar="us_stock")},
        )


def test_living_registries_expose_explicit_table_attrs():
    """验证 Living 四类注册表显式声明的 attrs 契约，且未注册表不做 table_id 猜测。"""
    import cq.data.living.events  # noqa: F401
    import cq.data.living.fields  # noqa: F401
    import cq.data.living.provider  # noqa: F401
    import cq.data.living.timeseries  # noqa: F401
    from cq.data.living.events import EventSourceRegistry
    from cq.data.living.fields import FieldSourceRegistry
    from cq.data.living.provider.registry import LivingProviderRegistry
    from cq.data.living.timeseries import TimeseriesSourceRegistry

    assert LivingProviderRegistry.get_scope_attrs("ashare.snapshot.living") == {
        "market": "ashare",
        "domain": "snapshot",
    }
    assert LivingProviderRegistry.get_scope_attrs("aindex.snapshot.living") == {
        "market": "aindex",
        "domain": "snapshot",
    }
    assert EventSourceRegistry.get_scope_attrs("ashare.xdxr.eastmoney.living") == {
        "market": "ashare",
        "domain": "xdxr",
    }
    assert EventSourceRegistry.get_scope_attrs("ashare.dragon_tiger.eastmoney.living") == {
        "market": "ashare",
        "domain": "dragon_tiger",
    }
    assert EventSourceRegistry.get_scope_attrs("ashare.inst_trade.eastmoney.living") == {
        "market": "ashare",
        "domain": "inst_trade",
    }
    assert EventSourceRegistry.get_scope_attrs("ashare.adj_factor.baostock.living") == {
        "market": "ashare",
        "domain": "adj_factor",
    }
    assert FieldSourceRegistry.get_scope_attrs("ashare.concept.eastmoney.living") == {
        "market": "ashare",
        "domain": "concept",
    }
    assert FieldSourceRegistry.get_scope_attrs("ashare.industry.eastmoney.living") == {
        "market": "ashare",
        "domain": "industry",
    }
    assert TimeseriesSourceRegistry.get_scope_attrs("ashare.kline.1d.raw.living") == {
        "market": "ashare",
        "domain": "kline",
        "freq": "1d",
        "adj": "raw",
    }
    assert LivingProviderRegistry.get_scope_attrs("unknown.table") == {}


def test_living_runtime_wires_registered_attrs_and_yaml_overrides(tmp_path):
    """验证 LivingRuntime 自动装配注册表 attrs，并支持配置层显式覆写合并。"""
    import cq.data.living.events  # noqa: F401
    import cq.data.living.fields  # noqa: F401
    import cq.data.living.provider  # noqa: F401
    import cq.data.living.timeseries  # noqa: F401
    from cq.data.config.living import (
        EventConfig,
        FieldConfig,
        LivingConfig,
        ProviderConfig,
        SourceItemConfig,
        StorageConfig,
        StreamConfig,
        TimeseriesConfig,
    )
    from cq.data.living.runtime import LivingRuntime

    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path / "data/living")),
        calendars={"cn_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai")},
        streams=[
            StreamConfig(
                flush=FlushConfig(archive="15:05"),
                table="ashare.snapshot.living",
                calendar="cn_stock",
                sources=[ProviderConfig(name="sina")],
            ),
            StreamConfig(
                flush=FlushConfig(archive="15:05"),
                table="aindex.snapshot.living",
                calendar="cn_stock",
                sources=[ProviderConfig(name="sina")],
                attrs={"custom": "yes"},
            ),
        ],
        events=[
            EventConfig(
                table="ashare.xdxr.eastmoney.living",
                calendar="cn_stock",
                update_at="08:15",
                sources=[SourceItemConfig(name="eastmoney")],
            ),
        ],
        fields=[
            FieldConfig(
                table="ashare.concept.eastmoney.living",
                calendar="cn_stock",
                update_at="07:00",
                sources=[SourceItemConfig(name="eastmoney")],
            ),
        ],
        timeseries=[
            TimeseriesConfig(
                table="ashare.kline.1d.raw.living",
                calendar="cn_stock",
                update_at="15:05",
                sources=[SourceItemConfig(name="sina")],
                attrs={"adj": "qfq"},
            ),
        ],
    )

    rt = LivingRuntime(cfg)
    assert rt._stream_storages["ashare.snapshot.living"]._attrs == {
        "market": "ashare",
        "domain": "snapshot",
    }
    assert rt._stream_storages["aindex.snapshot.living"]._attrs == {
        "market": "aindex",
        "domain": "snapshot",
        "custom": "yes",
    }
    assert rt._scheduled_storage is not None
    assert rt._scheduled_storage._resolve_attrs("ashare.xdxr.eastmoney.living") == {
        "market": "ashare",
        "domain": "xdxr",
    }
    assert rt._scheduled_storage._resolve_attrs("ashare.concept.eastmoney.living") == {
        "market": "ashare",
        "domain": "concept",
    }
    assert rt._scheduled_storage._resolve_attrs("ashare.kline.1d.raw.living") == {
        "market": "ashare",
        "domain": "kline",
        "freq": "1d",
        "adj": "qfq",
    }


def test_living_runtime_standalone_living_config_resolves_state_files(tmp_path):
    """独立构造 LivingConfig 传入 LivingRuntime 时，纯文件名状态缓存应解析至 storage.dir 且不污染原对象。"""
    from pathlib import Path
    from cq.data.config.living import (
        CalendarConfig,
        LivingConfig,
        SourceItemConfig,
        StorageConfig,
        SymbolsConfig,
    )
    from cq.data.living.runtime import LivingRuntime

    living_dir = tmp_path / "standalone_living"
    cfg = LivingConfig(
        storage=StorageConfig(enabled=False, dir=str(living_dir)),
        calendars={
            "cn_stock": CalendarConfig(
                timezone="Asia/Shanghai",
                file="trade_calendar.json",
                update_at=None,
                sources=[SourceItemConfig(name="szse")],
                sessions=["09:30-11:30"],
            )
        },
        symbols={
            "cn_ashare": SymbolsConfig(
                kind="ashare",
                calendar="cn_stock",
                file="ashare_symbols.json",
                update_at=None,
                sources=[SourceItemConfig(name="eastmoney")],
            )
        },
    )

    rt = LivingRuntime(cfg, storage_enabled=False)
    assert Path(rt.config.calendars["cn_stock"].file) == living_dir / "trade_calendar.json"
    assert Path(rt.config.symbols["cn_ashare"].file) == living_dir / "ashare_symbols.json"
    # 不污染调用方传入的原始 LivingConfig
    assert cfg.calendars["cn_stock"].file == "trade_calendar.json"
    assert cfg.symbols["cn_ashare"].file == "ashare_symbols.json"
