"""
tests/unit/utils/test_deps_and_lazy_loading.py

验证可选依赖 (extras) 单点声明、进程级一次预检缓存、全入口懒加载隔离、
以及 metadata.json 缺失 attrs / category 时无 ProviderManager 回退契约。
"""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import polars as pl
import pytest

from cq.data.service.metadata_reader import MetadataReader, resolve_table_category
from cq.data.service.query import resolve_modality_table
from cq.data.utils.deps import (
    EXTRA_PACKAGES,
    clear_extra_cache,
    has_extra,
    missing_extra_packages,
    require_extra,
    require_modules,
)


def _normalize_req_name(req: str) -> str:
    """提取 PEP 508 依赖名并做小写及 '-' -> '_' 归一化（忽略版本约束与环境标记）。"""
    base = req.split(";", 1)[0].strip()
    match = re.match(r"^([A-Za-z0-9_.\-]+)", base)
    assert match is not None, f"Cannot parse requirement: {req!r}"
    return match.group(1).lower().replace("-", "_")


def test_extra_packages_match_pyproject_ssot():
    """确保 EXTRA_PACKAGES 与 pyproject.toml [project.optional-dependencies]（含 all）严格对齐。"""
    pyproject_path = Path(__file__).resolve().parents[3] / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    opt = data["project"]["optional-dependencies"]

    def _expand(extra: str) -> set[str]:
        pkgs: set[str] = set()
        for req in opt[extra]:
            if req.startswith("carrotquant-data["):
                inner = req.split("[", 1)[1].rstrip("]")
                for sub in inner.split(","):
                    pkgs.update(_expand(sub.strip()))
            else:
                pkgs.add(_normalize_req_name(req))
        return pkgs

    for extra_name, modules in EXTRA_PACKAGES.items():
        assert extra_name in opt, f"Extra '{extra_name}' missing from pyproject.toml"
        assert _expand(extra_name) == {m.lower() for m in modules}

    assert "all" in opt
    expected_all = set().union(*(_expand(k) for k in EXTRA_PACKAGES))
    assert _expand("all") == expected_all


def test_require_extra_reports_all_missing_and_caches_once(monkeypatch):
    """缺失多个可选依赖时一次性列出完整清单；通过后进程内缓存不再重复扫描 find_spec。"""
    clear_extra_cache()
    try:
        monkeypatch.setattr(
            importlib.util,
            "find_spec",
            lambda name: None if name in ("baostock", "tdxpy") else object(),
        )
        assert missing_extra_packages("providers") == ["baostock", "tdxpy"]
        assert has_extra("providers") is False
        with pytest.raises(ImportError, match="baostock, tdxpy") as exc_info:
            require_extra("providers", feature="cqdata sync")
        assert "carrotquant-data[providers]" in str(exc_info.value)

        with pytest.raises(ImportError, match="typer"):
            monkeypatch.setattr(importlib.util, "find_spec", lambda name: None)
            require_modules(("typer",), extra="server", feature="cqdata CLI")

        with pytest.raises(ValueError, match="Unknown optional dependency extra"):
            missing_extra_packages("nonexistent")

        # 通过一次后缓存生效，后续调用不再触发 find_spec
        calls: list[str] = []

        def _count_find(name: str):
            calls.append(name)
            return object()

        monkeypatch.setattr(importlib.util, "find_spec", _count_find)
        require_extra("providers")
        first_count = len(calls)
        assert first_count == len(EXTRA_PACKAGES["providers"])
        require_extra("providers")
        assert len(calls) == first_count
    finally:
        clear_extra_cache()


def test_import_core_and_cli_load_no_heavy_optional_modules():
    """在独立子进程中分别验证 core、provider、living.cli 与 entrypoints.cli 零重依赖急切加载。"""
    provider_heavy = sorted(EXTRA_PACKAGES["providers"])
    cases = [
        (
            "import cq.data, cq.data.service.query, cq.data.service.adjuster, cq.data.provider, cq.data.living",
            sorted({pkg for pkgs in EXTRA_PACKAGES.values() for pkg in pkgs}),
        ),
        (
            "import cq.data.living.cli",
            provider_heavy + ["fastapi", "uvicorn"],
        ),
        (
            "import cq.data.entrypoints.cli",
            provider_heavy + ["fastapi", "uvicorn"],
        ),
        (
            "import cq.data.entrypoints.rest_api",
            provider_heavy,
        ),
    ]
    for stmt, forbidden in cases:
        code = (
            f"import sys; {stmt}; "
            f"loaded = sorted(m for m in {forbidden!r} if m in sys.modules); "
            "assert not loaded, f'Unexpected optional deps loaded by {stmt!r}: {loaded}'"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"stmt={stmt}\nstdout={proc.stdout}\nstderr={proc.stderr}"


def test_missing_attrs_and_category_contracts_without_provider_fallback(tmp_path):
    """metadata.json 缺失 category 抛 ValueError；语义无结果抛 FileNotFoundError 并附注缺 attrs 表清单。"""
    table_id = "ashare.kline.1d.raw.baostock"
    table_dir = tmp_path / f"{table_id}.parquet"
    table_dir.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1717570800000],
        "close": [10.0],
    }).write_parquet(table_dir / "data.parquet")

    # 1. 缺失 category -> ValueError
    (table_dir / "metadata.json").write_text(
        json.dumps({"table_id": table_id, "format": "parquet", "timezone": "Asia/Shanghai"}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="缺失有效的 'category' 字段"):
        resolve_table_category(tmp_path, table_id, "parquet")

    # 2. 有 category 但缺失 attrs -> 语义寻址抛 FileNotFoundError 并附注缺 attrs 表名
    (table_dir / "metadata.json").write_text(
        json.dumps({"table_id": table_id, "category": "timeseries", "format": "parquet", "timezone": "Asia/Shanghai"}),
        encoding="utf-8",
    )
    with pytest.raises(FileNotFoundError, match=table_id):
        resolve_modality_table(
            "timeseries",
            market="ashare",
            domain="kline",
            data_dir=tmp_path,
        )

    # 3. 物理 table_id 直读不受 attrs 缺失影响
    mr, resolved_tid, fmt = resolve_modality_table("timeseries", table_id=table_id, data_dir=tmp_path)
    assert isinstance(mr, MetadataReader)
    assert resolved_tid == table_id
    assert fmt == "parquet"


def test_sync_auto_partition_loads_builtin_spec_before_partition_inference(tmp_path, monkeypatch):
    """新表首次同步 partition='auto' 时必须先加载 Provider 规格，避免 1m 表被错分区为 'year'。"""
    from cq.data.provider.provider_manager import ProviderManager
    from cq.data.service.sync_manager import SyncManager

    # 模拟未预加载的内置 1m 表（验证 partition 决策发生在 get_provider 之后）
    captured: dict[str, object] = {}

    class _Fake1mProvider:
        _REGISTERED_SOURCE = "tdx"

        def get_table_category(self, tid: str) -> str:
            return "timeseries"

        def get_all_symbols(self, tid: str) -> list[str]:
            return []

        def get_table_timezone(self, tid: str) -> str:
            return "Asia/Shanghai"

    mgr = SyncManager(data_dir=str(tmp_path))

    def _fake_get_provider(tid: str, **kwargs):
        captured["provider_loaded_before_attrs"] = True
        return _Fake1mProvider()

    def _fake_get_attrs(tid: str):
        # 只有 get_provider 先被调用，才返回 freq="1m"
        return {"freq": "1m"} if captured.get("provider_loaded_before_attrs") else {}

    monkeypatch.setattr(mgr.provider_mgr, "get_provider", _fake_get_provider)
    monkeypatch.setattr(ProviderManager, "get_table_attrs", staticmethod(_fake_get_attrs))
    monkeypatch.setattr(
        "cq.data.service.sync_manager.require_extra",
        lambda extra, feature=None: None,
    )

    from cq.data.storage.storage_factory import StorageFactory

    orig_get_storage = StorageFactory.get_storage

    def _spy_get_storage(fmt, data_dir, category="timeseries", partition=None, **kw):
        captured["partition"] = partition
        return orig_get_storage(fmt, data_dir, category=category, partition=partition, **kw)

    monkeypatch.setattr(StorageFactory, "get_storage", staticmethod(_spy_get_storage))

    mgr.sync(["ashare.kline.1m.raw.tdx"], formats=["parquet"], partition="auto")
    assert captured.get("partition") == "month"


def test_api_sources_returns_custom_sources_without_providers_extra(monkeypatch):
    """未安装 providers extra 但已注册自定义源时，GET /api/v1/sources 必须正常返回 200 而非 500。"""
    from fastapi.testclient import TestClient

    from cq.data.entrypoints.rest_api import app
    from cq.data.provider.provider_manager import ProviderManager

    client = TestClient(app)
    monkeypatch.setattr("cq.data.entrypoints.api.tables.has_extra", lambda extra: False)
    monkeypatch.setattr(ProviderManager, "get_all_sources", classmethod(lambda cls: ["my_custom"]))
    monkeypatch.setattr(ProviderManager, "get_source_spec", classmethod(lambda cls, s: None))
    monkeypatch.setattr(ProviderManager, "list_table_specs", classmethod(lambda cls, source=None: []))

    resp = client.get("/api/v1/sources")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["sources"][0]["source"] == "my_custom"
    assert "carrotquant-data[providers]" in body["message"]


def test_api_sync_returns_503_without_providers_extra(monkeypatch):
    """未安装 providers extra 时，POST /api/v1/sync 必须 Fail-Fast 返回 503 并附安装指引。"""
    from fastapi.testclient import TestClient

    from cq.data.entrypoints.rest_api import app

    def _raise_missing(extra: str, feature: str | None = None) -> None:
        raise ImportError(
            f"{feature} 缺少可选依赖: baostock。请执行: uv add 'carrotquant-data[{extra}]'"
        )

    client = TestClient(app)
    monkeypatch.setattr("cq.data.entrypoints.api.sync.require_extra", _raise_missing)

    resp = client.post("/api/v1/sync", json={"table_ids": ["ashare.kline.1d.raw.baostock"]})
    assert resp.status_code == 503
    assert "carrotquant-data[providers]" in resp.json()["detail"]


def test_api_tables_detailed_loads_builtin_providers_when_installed(monkeypatch):
    """GET /api/v1/tables/detailed 在 providers 可用时主动加载内置驱动，避免输出随请求顺序漂移。"""
    from fastapi.testclient import TestClient

    from cq.data.entrypoints.rest_api import app
    from cq.data.provider.provider_manager import ProviderManager

    called: list[bool] = []
    monkeypatch.setattr("cq.data.entrypoints.api.tables.has_extra", lambda extra: extra == "providers")
    monkeypatch.setattr(
        ProviderManager,
        "ensure_builtin_providers",
        classmethod(lambda cls: called.append(True)),
    )

    client = TestClient(app)
    resp = client.get("/api/v1/tables/detailed")
    assert resp.status_code == 200
    assert called == [True]


def test_resolve_factor_table_id_ignores_non_events_table(tmp_path):
    """语义检索复权因子表复用 resolve_modality_table，拒绝非 events 表、多表歧义与静默选表。"""
    from cq.data.service.query import resolve_factor_table_id

    bad_dir = tmp_path / "ashare.adj_factor.bad.parquet"
    bad_dir.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["sh.600000"],
        "timestamp": [1717570800000],
        "back_adj_factor": [1.0],
    }).write_parquet(bad_dir / "data.parquet")
    (bad_dir / "metadata.json").write_text(
        json.dumps({
            "table_id": "ashare.adj_factor.bad",
            "category": "timeseries",
            "format": "parquet",
            "timezone": "Asia/Shanghai",
            "attrs": {"market": "ashare", "domain": "adj_factor"},
        }),
        encoding="utf-8",
    )

    mr = MetadataReader(data_dir=tmp_path)
    with pytest.raises(ValueError, match="do not belong to category 'events'"):
        resolve_factor_table_id(mr, resolved_table_id="ashare.kline.1d.raw.mock", market="ashare")

    # 存在多张有效 events 复权因子表且未指定 factor_source 时，必须显式抛错而非静默取字母序首个
    for tid, src in (("ashare.adj_factor.a", "src_a"), ("ashare.adj_factor.b", "src_b")):
        d = tmp_path / f"{tid}.parquet"
        d.mkdir(parents=True)
        pl.DataFrame({"symbol": ["sh.600000"], "timestamp": [1717570800000], "back_adj_factor": [1.0]}).write_parquet(
            d / "data.parquet"
        )
        (d / "metadata.json").write_text(
            json.dumps({
                "table_id": tid,
                "category": "events",
                "format": "parquet",
                "timezone": "Asia/Shanghai",
                "attrs": {"market": "ashare", "domain": "adj_factor", "source": src},
            }),
            encoding="utf-8",
        )

    with pytest.raises(ValueError, match="Ambiguous events tables"):
        resolve_factor_table_id(mr, resolved_table_id="ashare.kline.1d.raw.mock", market="ashare")

    assert (
        resolve_factor_table_id(
            mr,
            resolved_table_id="ashare.kline.1d.raw.mock",
            market="ashare",
            factor_source="src_b",
        )
        == "ashare.adj_factor.b"
    )


def test_scheduled_storage_requires_attrs_freq_no_table_id_guessing(tmp_path):
    """ScheduledStorage 对 timeseries 表严禁从 table_id 字符串推断 freq，缺失 attrs['freq'] 立即报错。"""
    from cq.data.living.storage import ScheduledStorage

    storage = ScheduledStorage(tmp_path)
    with pytest.raises(ValueError, match="attrs\\['freq'\\]"):
        storage._resolve_partition("ashare.kline.1m.raw.living", "timeseries")

    storage_with_attrs = ScheduledStorage(
        tmp_path,
        table_attrs={"custom.name.no_token": {"freq": "1m"}},
    )
    assert storage_with_attrs._resolve_partition("custom.name.no_token", "timeseries") == "month"


def test_filter_tables_by_source_validates_format_and_respects_auto_priority(tmp_path):
    """filter_tables_by_source 校验非法 format，且 format='auto' 只采信最终将被读取的权威格式 (parquet > csv)。"""
    tid = "ashare.adj_factor.dual"
    pq_dir = tmp_path / f"{tid}.parquet"
    csv_dir = tmp_path / f"{tid}.csv"
    pq_dir.mkdir(parents=True)
    csv_dir.mkdir(parents=True)
    (pq_dir / "metadata.json").write_text(
        json.dumps({"table_id": tid, "category": "events", "format": "parquet", "provider": "src_pq", "attrs": {"source": "src_pq"}}),
        encoding="utf-8",
    )
    (csv_dir / "metadata.json").write_text(
        json.dumps({"table_id": tid, "category": "events", "format": "csv", "provider": "src_csv", "attrs": {"source": "src_csv"}}),
        encoding="utf-8",
    )

    mr = MetadataReader(data_dir=tmp_path)
    with pytest.raises(ValueError, match="Unsupported format"):
        mr.filter_tables_by_source([tid], "src_pq", format="invalid")

    assert mr.filter_tables_by_source([tid], "src_pq", format="auto") == [tid]
    assert mr.filter_tables_by_source([tid], "src_csv", format="auto") == []
    assert mr.filter_tables_by_source([tid], "src_csv", format="csv") == [tid]

    # provider 为来源唯一权威：有 provider 时直接匹配 provider 且忽略冲突的 attrs['source']
    prov_auth_id = "ashare.adj_factor.prov_auth"
    prov_auth_dir = tmp_path / f"{prov_auth_id}.parquet"
    prov_auth_dir.mkdir(parents=True)
    (prov_auth_dir / "metadata.json").write_text(
        json.dumps({"table_id": prov_auth_id, "category": "events", "format": "parquet", "provider": "real_src", "attrs": {"market": "ashare", "source": "stale_alias"}}),
        encoding="utf-8",
    )
    assert mr.filter_tables_by_source([prov_auth_id], "real_src", format="auto") == [prov_auth_id]
    assert mr.filter_tables_by_source([prov_auth_id], "stale_alias", format="auto") == []

    # 外部静态表 provider=None 时才读取显式声明的 attrs['source']
    ext_id = "ashare.adj_factor.ext_static"
    ext_dir = tmp_path / f"{ext_id}.parquet"
    ext_dir.mkdir(parents=True)
    (ext_dir / "metadata.json").write_text(
        json.dumps({"table_id": ext_id, "category": "events", "format": "parquet", "provider": None, "attrs": {"market": "ashare", "source": "ext_vendor"}}),
        encoding="utf-8",
    )
    assert mr.filter_tables_by_source([ext_id], "ext_vendor", format="auto") == [ext_id]


def test_resolve_modality_table_strict_freq_and_adj_no_silent_skip(tmp_path):
    """缺 attrs['freq'] / attrs['adj'] 时必须显式抛 FileNotFoundError，严禁静默跳过过滤。"""
    tid = "custom.kline.no_meta_dims"
    d = tmp_path / f"{tid}.parquet"
    d.mkdir(parents=True)
    pl.DataFrame({"symbol": ["AAA"], "timestamp": [1717570800000], "close": [1.0]}).write_parquet(d / "data.parquet")
    (d / "metadata.json").write_text(
        json.dumps({
            "table_id": tid,
            "category": "timeseries",
            "format": "parquet",
            "timezone": "UTC",
            "attrs": {"market": "custom", "domain": "kline"},
        }),
        encoding="utf-8",
    )
    with pytest.raises(FileNotFoundError, match="freq='1m'"):
        resolve_modality_table("timeseries", market="custom", domain="kline", freq="1m", data_dir=tmp_path)
    with pytest.raises(FileNotFoundError, match="No raw timeseries table"):
        resolve_modality_table("timeseries", market="custom", domain="kline", adj="raw", data_dir=tmp_path)


def test_scheduled_storage_mark_synced_no_silent_utc_fallback(tmp_path):
    """比较无 offset 的 confirmed_at 且缺失 timezone 时必须抛 ValueError，严禁静默回退 UTC。"""
    from cq.data.living.storage import ScheduledStorage

    t_dir = tmp_path / "ashare.no_tz"
    t_dir.mkdir(parents=True)
    (t_dir / "metadata.json").write_text(
        json.dumps({
            "table_id": "ashare.no_tz",
            "provider": "living",
            "category": "events",
            "format": "parquet",
            "statistics": {"total_rows": 0, "updated_at": "2026-12-18T15:00:00"},
        }),
        encoding="utf-8",
    )
    storage = ScheduledStorage(tmp_path)
    with pytest.raises(ValueError, match="缺少 timezone"):
        storage.mark_synced("ashare.no_tz", "2026-12-19", confirmed_at="2026-12-19T15:00:00")
