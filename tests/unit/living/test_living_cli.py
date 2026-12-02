"""
tests/unit/living/test_living_cli.py

Living CLI 子命令 (cqdata living status / run) 参数解析、路径重定向与存储覆写单元测试。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict
from unittest.mock import patch

from typer.testing import CliRunner

from cq.data.entrypoints.cli import app


def test_living_status_and_no_storage_keeps_none_dir(tmp_path: Path):
    """验证 cqdata living status 与 --no-storage 参数边界。"""
    yaml_path = tmp_path / "living.yaml"
    yaml_path.write_text(
        "living:\n  storage:\n    enabled: true\n  streams: []\n",
        encoding="utf-8",
    )

    runner = CliRunner()
    status_res = runner.invoke(app, ["living", "status", "-c", str(yaml_path)])
    assert status_res.exit_code == 0, status_res.output
    assert "Living 服务配置地址" in status_res.output

    captured: Dict[str, Any] = {}

    async def fake_serve(cfg, *, stream_filter=None):
        captured["enabled"] = cfg.storage.enabled
        captured["dir"] = cfg.storage.dir

    with patch("cq.data.living.cli._serve_living", side_effect=fake_serve):
        res = runner.invoke(app, ["living", "run", "-c", str(yaml_path), "--no-storage", "--data-dir", "   "])
        assert res.exit_code == 0, res.output
        assert captured == {"enabled": False, "dir": None}


def test_cli_living_run_storage_and_root_overrides(tmp_path: Path):
    """验证 cqdata living run 的 --data-dir、--no-storage 与 --root 联合参数覆写及缓存路径重算。"""
    yaml_path = tmp_path / "living.yaml"
    yaml_path.write_text(
        (
            "living:\n"
            "  storage:\n"
            "    enabled: true\n"
            "    dir: data/living\n"
            "  calendars:\n"
            "    cn_stock:\n"
            "      file: trade_calendar.json\n"
            "  symbols:\n"
            "    cn_ashare:\n"
            "      file: symbols_ashare.json\n"
            "  streams: []\n"
        ),
        encoding="utf-8",
    )

    captured: Dict[str, Any] = {}

    async def fake_serve(cfg, *, stream_filter=None):
        captured["enabled"] = cfg.storage.enabled
        captured["dir"] = cfg.storage.dir
        captured["cal_file"] = cfg.calendars["cn_stock"].file
        captured["sym_file"] = cfg.symbols["cn_ashare"].file

    runner = CliRunner()
    with patch("cq.data.living.cli._serve_living", side_effect=fake_serve):
        custom_dir = tmp_path / "custom"
        res1 = runner.invoke(app, ["living", "run", "-c", str(yaml_path), "--data-dir", str(custom_dir)])
        assert res1.exit_code == 0, res1.output
        assert captured == {
            "enabled": True,
            "dir": str(custom_dir),
            "cal_file": (custom_dir / "trade_calendar.json").as_posix(),
            "sym_file": (custom_dir / "symbols_ashare.json").as_posix(),
        }

        res2 = runner.invoke(app, ["living", "run", "-c", str(yaml_path), "--no-storage"])
        assert res2.exit_code == 0, res2.output
        assert captured["enabled"] is False
        assert captured["dir"] == "data/living"

        root_dir = tmp_path / "workspace_root"
        res3 = runner.invoke(
            app,
            ["living", "run", "-c", str(yaml_path), "--root", str(root_dir), "--data-dir", "rel_custom"],
        )
        assert res3.exit_code == 0, res3.output
        assert captured["enabled"] is True
        assert Path(captured["dir"]) == root_dir / "rel_custom"
        assert Path(captured["cal_file"]) == root_dir / "rel_custom" / "trade_calendar.json"
        assert Path(captured["sym_file"]) == root_dir / "rel_custom" / "symbols_ashare.json"
