"""
tests/unit/living/test_living_cli.py

Living CLI 子命令 (cqdata living status / run) 参数解析、路径重定向与存储覆写单元测试。
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict
from unittest.mock import patch

from typer.testing import CliRunner

from cq.data.entrypoints.cli import app


def test_living_status_and_run_from_yaml(tmp_path: Path, monkeypatch):
    """验证 cqdata living status 与 run 直接从 YAML 加载配置并启动。"""
    monkeypatch.chdir(tmp_path)
    yaml_path = tmp_path / "cqdata.yaml"
    yaml_path.write_text(
        (
            "root: \".\"\n"
            "living:\n"
            "  storage:\n"
            "    enabled: true\n"
            "    dir: data/living\n"
            "  calendars:\n"
            "    cn_stock:\n"
            "      timezone: Asia/Shanghai\n"
            "      update_at: \"08:30\"\n"
            "      sources: [szse]\n"
            "      sessions: [\"09:30-11:30\", \"13:00-15:00\"]\n"
            "      file: trade_calendar.json\n"
            "  symbols:\n"
            "    cn_ashare:\n"
            "      kind: ashare\n"
            "      calendar: cn_stock\n"
            "      update_at: \"09:15\"\n"
            "      file: symbols_ashare.json\n"
            "  streams: []\n"
        ),
        encoding="utf-8",
    )

    runner = CliRunner()
    status_res = runner.invoke(app, ["living", "status", "-c", str(yaml_path)])
    assert status_res.exit_code == 0, status_res.output
    assert "Living 服务配置地址" in status_res.output

    # 模拟本地已有落盘表时，living status 输出 rows 与 range；未落盘表提示尚未落盘
    yaml_with_stream = tmp_path / "cqdata_stream.yaml"
    yaml_with_stream.write_text(
        (
            "root: \".\"\n"
            "living:\n"
            "  storage:\n"
            "    enabled: true\n"
            "    dir: data/living\n"
            "  calendars:\n"
            "    cn_stock:\n"
            "      timezone: Asia/Shanghai\n"
            "      update_at: \"08:30\"\n"
            "      sources: [szse]\n"
            "      sessions: [\"09:30-11:30\", \"13:00-15:00\"]\n"
            "      file: trade_calendar.json\n"
            "  symbols:\n"
            "    cn_ashare:\n"
            "      kind: ashare\n"
            "      calendar: cn_stock\n"
            "      update_at: \"09:15\"\n"
            "      file: symbols_ashare.json\n"
            "  streams:\n"
            "    - table: ashare.snapshot.living\n"
            "      calendar: cn_stock\n"
            "      symbols: cn_ashare\n"
            "      flush:\n"
            "        archive: \"15:05\"\n"
            "      sources: [sina]\n"
            "  events:\n"
            "    - table: ashare.xdxr.eastmoney.living\n"
            "      calendar: cn_stock\n"
            "      update_at: \"08:15\"\n"
            "      sources: [eastmoney]\n"
        ),
        encoding="utf-8",
    )
    with (
        patch("cq.data.living.cli.MetadataReader.list_series_tables", return_value=["ashare.snapshot.living"]),
        patch("cq.data.living.cli.MetadataReader.list_event_tables", return_value=[]),
        patch("cq.data.living.cli.MetadataReader.list_field_tables", return_value=[]),
        patch("cq.data.living.cli.MetadataReader.get_row_count", return_value=256),
        patch("cq.data.living.cli.MetadataReader.get_time_range", return_value=("2026-12-01T09:30:00", "2026-12-01T15:00:00")),
    ):
        rich_status = runner.invoke(app, ["living", "status", "-c", str(yaml_with_stream)])
    assert rich_status.exit_code == 0, rich_status.output
    assert "rows=256 range=2026-12-01 ~ 2026-12-01" in rich_status.output
    assert "(尚未落盘)" in rich_status.output

    captured: Dict[str, Any] = {}

    async def fake_serve(cfg, *, stream_filter=None):
        living_cfg = cfg.living if hasattr(cfg, "living") else cfg
        captured["enabled"] = living_cfg.storage.enabled
        captured["dir"] = living_cfg.storage.dir
        captured["cal_file"] = living_cfg.calendars["cn_stock"].file
        captured["sym_file"] = living_cfg.symbols["cn_ashare"].file

    with patch("cq.data.living.cli._serve_living", side_effect=fake_serve):
        res = runner.invoke(app, ["living", "run", "-c", str(yaml_path)])
        assert res.exit_code == 0, res.output
        assert captured == {
            "enabled": True,
            "dir": "data/living",
            "cal_file": "data/living/trade_calendar.json",
            "sym_file": "data/living/symbols_ashare.json",
        }


def test_living_cli_requires_explicit_config_without_implicit_fallback(tmp_path: Path, monkeypatch):
    """即使当前目录存在 config/living.yaml，未显式传 -c 且未设 CQDATA_CONFIG 时也应拒绝隐式回退。"""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CQDATA_CONFIG", raising=False)
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "living.yaml").write_text("living:\n  streams: []\n", encoding="utf-8")

    runner = CliRunner()
    ansi_re = re.compile(r"\x1b\[[0-9;]*m")
    for subcmd in ("status", "probe", "run"):
        res = runner.invoke(app, ["living", subcmd])
        assert res.exit_code != 0
        plain_output = ansi_re.sub("", res.output)
        assert "--config" in plain_output
        assert "CQDATA_CONFIG" in plain_output
