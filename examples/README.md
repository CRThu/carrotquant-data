# CarrotQuant.Data (cq.data) Python SDK 示例代码

本目录按“**快速上手 → 同步与盘点 → 三模态核心用法 → 自定义扩展**”的渐进路线组织，每个脚本聚焦单一主题。

---

## 示例清单

| 序号 | 文件名 | 主题 | 重点 API |
| :---: | :--- | :--- | :--- |
| **01** | [`01_quickstart.py`](01_quickstart.py) | 3 分钟快速上手 | `cq.data.sync`, `cq.data.timeseries`, `cq.data.read` |
| **02** | [`02_sync.py`](02_sync.py) | 数据同步 | `cq.data.sync`（覆盖 `timeseries` / `events` / `fields` 与 Parquet/CSV） |
| **03** | [`03_metadata.py`](03_metadata.py) | 存储盘点 | `list_sources`, `list_tables`, `list_formats`, `list_symbols`, `get_time_range`, `get_schema`, `get_row_count` |
| **04** | [`04_timeseries.py`](04_timeseries.py) | 时序与动态复权 | `cq.data.timeseries.{read, scan, matrix, iter_matrix}`（`raw` vs `adj`、`.to_pandas()`） |
| **05** | [`05_events.py`](05_events.py) | 事件与网格对齐 | `cq.data.events.{read, scan, matrix}`（复权因子、龙虎榜对齐交易日网格） |
| **06** | [`06_fields.py`](06_fields.py) | 截面与板块穿透 | `cq.data.fields.{read, scan}`, `cq.data.list_boards` |
| **07** | [`07_custom.py`](07_custom.py) | 自定义表与驱动扩展 | `cq.data.write`, `@register_provider`, `@register_table` |

---

## 运行方法

在项目根目录下直接使用 `uv` 运行对应脚本：

```bash
uv run python examples/01_quickstart.py
uv run python examples/02_sync.py
uv run python examples/03_metadata.py
uv run python examples/04_timeseries.py
uv run python examples/05_events.py
uv run python examples/06_fields.py
uv run python examples/07_custom.py
```
