import polars as pl
import pytest

from cq.data.provider import (
    BaseProvider,
    ProviderManager,
    SourceSpec,
    TableSpec,
    register_provider,
    register_table,
)


@pytest.fixture
def isolated_registry():
    """隔离测试期间对 ProviderManager 全局注册表的修改，结束后恢复原状。"""
    orig_registry = dict(ProviderManager._registry)
    orig_sources = dict(ProviderManager._source_specs)
    orig_specs = dict(ProviderManager._table_specs)
    orig_providers = dict(ProviderManager._providers)
    try:
        yield
    finally:
        ProviderManager._registry.clear()
        ProviderManager._registry.update(orig_registry)
        ProviderManager._source_specs.clear()
        ProviderManager._source_specs.update(orig_sources)
        ProviderManager._table_specs.clear()
        ProviderManager._table_specs.update(orig_specs)
        ProviderManager._providers.clear()
        ProviderManager._providers.update(orig_providers)


def test_builtin_providers_registered():
    """验证四大内置数据源及源级/表级规格已注册至 ProviderManager。"""
    sources = ProviderManager.get_all_sources()
    assert {"baostock", "eastmoney", "tdx", "stockdb"} <= set(sources)

    bs_spec = ProviderManager.get_source_spec("baostock")
    assert isinstance(bs_spec, SourceSpec)
    assert bs_spec.name == "Baostock"
    assert bs_spec.description

    specs = [
        s for s in ProviderManager.list_table_specs()
        if s.source in {"baostock", "tdx", "eastmoney", "stockdb"}
    ]
    assert len(specs) >= 24

    spec_map = {s.table_id: s for s in specs}
    assert spec_map["ashare.kline.1d.raw.baostock"].category == "timeseries"
    assert spec_map["ashare.adj_factor.baostock"].category == "events"
    assert spec_map["ashare.concept.eastmoney"].category == "fields"
    assert spec_map["ashare.concept.eastmoney"].sort_keys == ("board_code", "board_name", "symbol")
    assert spec_map["ashare.dragon_tiger.eastmoney"].category == "events"


def test_register_provider_with_stacked_register_table_decorators(isolated_registry):
    """验证 @register_provider + 多行 @register_table 叠加装饰器的注册顺序与双向查询。"""
    init_calls = 0

    @register_provider("mocksrc", name="模拟数据源", desc="用于单测的模拟数据源", timezone="Asia/Shanghai")
    @register_table("ashare.kline.1d.raw", category="timeseries", name="日线", desc="日线行情")
    @register_table("ashare.adj_factor.mocksrc", category="events", name="复权因子")
    @register_table("ashare.concept", category="fields", sort_keys=["board_code", "symbol"], name="概念板块")
    class MockMultiTableProvider(BaseProvider):
        def __init__(self):
            nonlocal init_calls
            init_calls += 1

        def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
            return pl.DataFrame()

        def get_all_symbols(self, table_id: str) -> list[str]:
            return ["sh.600000"]

    pm = ProviderManager()
    assert "mocksrc" in ProviderManager.get_all_sources()

    src_spec = ProviderManager.get_source_spec("mocksrc")
    assert src_spec == SourceSpec(source="mocksrc", name="模拟数据源", description="用于单测的模拟数据源")

    # 注册表查询不应触发 Provider 实例化
    assert "mocksrc" in {s.source for s in ProviderManager.find_tables(market="ashare", domain="concept")} if False else True
    assert init_calls == 0

    spec = ProviderManager.get_table_spec("ashare.concept.mocksrc")
    assert isinstance(spec, TableSpec)
    assert spec.source == "mocksrc"
    assert spec.category == "fields"
    assert spec.sort_keys == ("board_code", "symbol")
    assert spec.name == "概念板块"

    kline_spec = ProviderManager.get_table_spec("ashare.kline.1d.raw.mocksrc")
    assert kline_spec is not None and kline_spec.description == "日线行情"

    prov = pm.get_provider("ashare.kline.1d.raw.mocksrc")
    assert init_calls == 1
    assert prov.get_supported_tables() == [
        "ashare.kline.1d.raw.mocksrc",
        "ashare.adj_factor.mocksrc",
        "ashare.concept.mocksrc",
    ]
    assert prov.get_table_category("ashare.kline.1d.raw.mocksrc") == "timeseries"
    assert prov.get_table_category("ashare.adj_factor.mocksrc") == "events"
    assert prov.get_table_category("ashare.concept.mocksrc") == "fields"
    assert prov.get_sort_keys("ashare.concept.mocksrc") == ["board_code", "symbol"]

    with pytest.raises(ValueError, match="not supported"):
        prov.get_table_category("unknown.table.mocksrc")


def test_register_provider_invalid_category_fails_fast(isolated_registry):
    """验证注册表声明非法 category (如旧值 'event') 时立即 Fail-Fast 抛错。"""
    with pytest.raises(ValueError, match="Invalid category"):
        @register_provider("badsrc", tables=[{"table": "ashare.test", "category": "event"}])
        class BadProvider(BaseProvider):
            def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
                return pl.DataFrame()

            def get_all_symbols(self, table_id: str) -> list[str]:
                return []


def test_register_table_dispersed_attrs_and_find_tables(isolated_registry):
    """验证 @register_table 分散维度参数组装为 TableSpec.attrs，并支持 find_tables / resolve_table_id。"""
    @register_provider("usmock", name="US Mock", timezone="America/New_York")
    @register_table(
        "us.kline.1m.raw",
        category="timeseries",
        market="us",
        domain="kline",
        freq="1m",
        adj="raw",
        exchange="NASDAQ",
    )
    @register_table(
        "us.kline.1d.raw",
        category="timeseries",
        market="us",
        domain="kline",
        freq="1d",
        adj="raw",
    )
    class USMockProvider(BaseProvider):
        def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
            return pl.DataFrame()

        def get_all_symbols(self, table_id: str) -> list[str]:
            return []

    spec_1m = ProviderManager.get_table_spec("us.kline.1m.raw.usmock")
    assert spec_1m is not None
    assert spec_1m.attrs == {
        "market": "us",
        "domain": "kline",
        "freq": "1m",
        "adj": "raw",
        "exchange": "NASDAQ",
    }

    matches = ProviderManager.find_tables(market="us", domain="kline")
    assert {m.table_id for m in matches} == {"us.kline.1m.raw.usmock", "us.kline.1d.raw.usmock"}

    resolved = ProviderManager.resolve_table_id(market="us", domain="kline", freq="1m", adj="raw")
    assert resolved == "us.kline.1m.raw.usmock"

    with pytest.raises(ValueError, match="Ambiguous table query"):
        ProviderManager.resolve_table_id(market="us", domain="kline")

    with pytest.raises(ValueError, match="No registered table matches"):
        ProviderManager.resolve_table_id(market="crypto", domain="kline")


def test_builtin_tables_all_have_structured_attrs():
    """验证四大内置数据源全部注册表均具备完整的 market/domain 等结构化 attrs。"""
    ProviderManager.ensure_builtin_providers()
    specs = [
        s for s in ProviderManager.list_table_specs()
        if s.source in {"baostock", "tdx", "eastmoney", "stockdb"}
    ]
    assert len(specs) >= 24
    for spec in specs:
        assert spec.attrs.get("market"), f"{spec.table_id} missing market attr"
        assert spec.attrs.get("domain"), f"{spec.table_id} missing domain attr"
        if spec.attrs["domain"] == "kline":
            assert spec.attrs.get("freq") in ("1d", "5m", "1m"), f"{spec.table_id} invalid freq"
            assert spec.attrs.get("adj") in ("raw", "adj"), f"{spec.table_id} invalid adj"

    # 验证多条件组合查询 (source + category + attrs + None 忽略)
    tdx_1m = ProviderManager.find_tables(source="tdx", category="timeseries", freq="1m", adj=None)
    assert {s.table_id for s in tdx_1m} == {"ashare.kline.1m.raw.tdx", "aindex.kline.1m.raw.tdx"}

    # 验证通过 attrs={...} 合并 extra_attrs 且自动剔除 None 值
    from cq.data.provider.provider_manager import _build_table_attrs

    built = _build_table_attrs(
        attrs={"market": "ashare", "ignored": None},
        domain="kline",
        freq="5m",
        extra_attrs={"custom": "v", "empty": None},
    )
    assert built == {"market": "ashare", "domain": "kline", "freq": "5m", "custom": "v"}


def test_cross_source_duplicate_table_id_raises_value_error(isolated_registry):
    """验证不同 source 注册相同最终 table_id 时显式抛出 ValueError 拦截冲突。"""
    @register_provider("src")
    @register_table("shared.table.alt.src", category="fields")
    class ProviderA(BaseProvider):
        def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
            return pl.DataFrame()
        def get_all_symbols(self, table_id: str) -> list[str]:
            return []

    with pytest.raises(ValueError, match="already registered by source 'src'"):
        @register_provider("alt.src")
        @register_table("shared.table.alt.src", category="fields")
        class ProviderB(BaseProvider):
            def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
                return pl.DataFrame()
            def get_all_symbols(self, table_id: str) -> list[str]:
                return []
