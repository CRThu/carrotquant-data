# CarrotQuant Living 实时数据守护模块开发与使用指南 (living.md)

> **导航**：[Wiki 首页](README.md) | [Config 配置规范](config.md) | [CLI 命令行指南](cli.md) | [Python SDK 指南](sdk.md) | [REST API 指南](rest_api.md) | [Schema 与数据结构](schema.md) | [Web 终端指南](web.md) | **Living 实时服务**

`living` 是 `carrotquant-data` 子系统下**面向实盘交易与日内高频行情的通用多模态数据采集、广播与分级落盘守护进程 (Daemon)**。

本文档详细说明 `living` 模块的系统架构、配置规范、数据帧物理对齐、存储生命周期以及 CLI 控制台操作。

---

## 目录
- [一、系统架构与设计哲学](#一系统架构与设计哲学)
- [二、配置文件契约规范 (cqdata.yaml living 段)](#二配置文件契约规范-cqdatayaml-living-段)
- [三、核心内存数据帧 (Frame) 与存储表对齐](#三核心内存数据帧-frame-与存储表对齐)
- [四、存储生命周期与二级落盘机制](#四存储生命周期与二级落盘机制)
- [五、断路器与驱动顺位回退机制](#五断路器与驱动顺位回退机制)
- [六、通信协议 (CarrotQuant Realtime Protocol v1)](#六通信协议-carrotquant-realtime-protocol-v1)
- [七、CLI 命令行控制台使用手册](#七cli-命令行控制台使用手册)

---

## 一、系统架构与设计哲学

传统批量数据同步专注于盘后历史清洗与 EOD 归档。`living` 模块则专注于**盘中低延迟采集与分级落盘**：

1. **显式日历复用与约定优于配置 (Calendar Explicit Reuse & Conventions)**：
   * 各市场的交易日历（如 A 股日历 `cn_stock` 包含交易日比对源与 `09:30-11:30, 13:00-15:00` 开盘时段）在顶层 `calendars` 单点权威定义（SSOT）；
   * 各数据流通道显式声明 `calendar: cn_stock` 进行复用，彻底消灭每个通道重复手写开盘时段，杜绝黑盒隐式逻辑；
   * 工业级参数（如 3s 采样、10m 微批分块、15:05 盘后归档、2次连续失败顺位回退）全部作为内置默认值，支持在 YAML 中按需显式覆写。
2. **渐进式披露与多源双模态 (Progressive Disclosure)**：
   * 行情驱动与日历校验源均支持纯字符串简写（如 `sources: [eastmoney, tencent, sina]`、`sources: [szse, baostock]`）；
   * 需要专业柜台连接参数（如 OpenCTP）或独立调优（如 `timeout: 2s`, `batch_size: 500`, `retry: 3`）的源支持就地展开为字典配置，无缝兼顾极简与专业扩展。
3. **内存极致紧凑与强类型边界**：
   * 采用 Python `@dataclass(slots=True)` 消除实例动态字典 `__dict__`，节省 50%+ 内存并提速属性访问；
   * 杜绝弱类型动态字典反模式，所有快照与目标 Parquet 表的 Schema 保持 1:1 强类型物理映射。
4. **局部自包含二级落盘**：
   * 盘中毫秒级增量暂存至表内隐藏微批目录（`.staging/`）；
   * 盘后定时原子合并压缩归档，兼顾盘中零丢数据与盘后单文件高效读取。
5. **纯 WebSocket 实时网关 (CarrotQuant Realtime Protocol v1)**：
   * 通过 `server.ws`（默认 `ws://127.0.0.1:8765/ws`）提供多表订阅推流、按需单次点查（`snapshot`）、健康诊断（`health`）与可选 Token 握手鉴权（`Authorization: Bearer <token>` 或 `?token=<token>`），按目标表完整 Schema 无损透传。

---

## 二、配置文件契约规范 (cqdata.yaml living 段)

主配置模板位于 `config/cqdata.yaml`（生产环境通过 `-c` 或 `CQDATA_CONFIG` 显式指定）。

### 1. 显式复用与自解释结构示例

```yaml
root: "."

# 统一日志配置（Offline 与 Living 共享顶层 logs）
logs:
  dir: "logs"
  level: "INFO"

living:
  # WebSocket 实时服务配置 (CarrotQuant Realtime Protocol v1 - Pure WS)
  server:
    ws: "ws://127.0.0.1:8765/ws"
    # token: null                   # 可选鉴权令牌 (Header Authorization: Bearer <token> 或 ?token=<token>)

  # 数据持久化落盘配置 (默认落盘至 data/living；设为 null 则沿用全局 offline.storage.dir)
  storage:
    enabled: true
    dir: "data/living"

  # 市场交易日历定义库 (统筹各市场时区、交易日比对源与日内开盘时段)
  calendars:
    cn_stock:
      timezone: "Asia/Shanghai"
      file: "trade_calendar.json"
      update_at: "08:30"
      sources:
        - szse
        - baostock
      sessions:
        - "09:30-11:30"
        - "13:00-15:00"

  # 标的代码池定义库 (每日盘前全量发现与缓存，挂载 calendar 继承时区与交易日门控)
  symbols:
    cn_ashare:
      kind: "ashare"
      calendar: cn_stock
      file: "symbols_ashare.json"
      update_at: "09:15"
      sources:
        # - qmt                       # 需配置顶层 providers.qmt（沪深京A股，毫秒级无公网限流）
        - sina
        - eastmoney

    cn_aindex:
      kind: "aindex"
      calendar: cn_stock
      file: "symbols_aindex.json"
      update_at: "09:15"
      sources:
        # - qmt                       # 需配置顶层 providers.qmt（沪深指数 + 京市指数，覆盖北证50）
        - sina
        - eastmoney

  # 源级共享限流策略定义库 (按源名自动匹配，或通过 limiter 字段显式引用)
  limiters:
    eastmoney:
      concurrency: 1
      min_interval: 1.0
      jitter: [0.1, 0.5]
      rpm: 45

  # 实时数据流通道定义 (Streams)
  streams:
    # 1. A 股个股连续快照流 (当前核心)
    - table: ashare.snapshot.living
      calendar: cn_stock              # 显式复用 cn_stock 交易日历 (日历 + 开盘时段)
      symbols: cn_ashare              # 显式复用 cn_ashare 标的代码池
      flush:
        chunk: "10m"
        archive: "15:05"
      # 报价驱动顺位列表 (书写顺序即为顺位优先级，第一个为主力源)
      # 东财单请求限流由 limiters.eastmoney 控制，interval 为单源整轮冷却
      sources:
        - sina
        - tencent
        - wallstreetcn
        - xueqiu
        - name: eastmoney
          interval: 60s

      # --- [如需针对特定源微调，原生支持字典展开] ---
      # sources:
      #   - tencent
      #   - name: sina
      #     timeout: 2s
      #     batch_size: 800

      # --- [可选高级参数，未声明时自动采用以下默认值] ---
      # interval: 3s                  # 采样轮询周期，默认 3s
      # flush:
      #   chunk: 10m                  # 盘中微批分块暂存周期，默认 10m
      #   archive: "15:05"            # 盘后终局原子合并归档触发时间，默认 15:05
      # fallback:
      #   max_failures: 2             # 连续失败切换顺位阈值，默认 2
      #   health_check: 30s           # 断路器探测主力源恢复的初始心跳间隔（失败后指数退避，上限 600s），默认 30s

    # 2. A 股大盘与行业指数连续快照流 (当前核心)
    - table: aindex.snapshot.living
      calendar: cn_stock              # 显式复用 cn_stock 交易日历
      symbols: cn_aindex              # 显式复用 cn_aindex 标的代码池
      sources:
        - sina
        - tencent
        - wallstreetcn
        - xueqiu
        - name: eastmoney
          interval: 60s
      # interval: 3s
      flush:
        chunk: 10m
        archive: "15:05"

  # 每日事件表 (Events - 纯采集透传：直接落盘 data/living Parquet，仅维护 metadata 水位与 WS status 通知)
  events:
    - table: ashare.dragon_tiger.eastmoney.living
      calendar: cn_stock
      update_at: "18:00"
      # retry_interval: "15m"
      sources:
        - eastmoney

    - table: ashare.inst_trade.eastmoney.living
      calendar: cn_stock
      update_at: "18:00"
      # retry_interval: "15m"
      sources:
        - eastmoney

    - table: ashare.xdxr.eastmoney.living
      calendar: cn_stock
      update_at: "08:15"
      # retry_interval: "15m"
      sources:
        - eastmoney

    - table: ashare.adj_factor.baostock.living
      calendar: cn_stock
      update_at: "22:00"
      # retry_interval: "15m"
      sources:
        - baostock

    # QMT 独立复权因子与除权明细（08:30~08:45 完成盘前切日，推荐 09:00 触发）
    # - table: ashare.adj_factor.qmt.living
    #   calendar: cn_stock
    #   update_at: "09:00"
    #   sources:
    #     - qmt
    #
    # - table: ashare.xdxr.qmt.living
    #   calendar: cn_stock
    #   update_at: "09:00"
    #   sources:
    #     - qmt

  # 每日盘后定时时序表 (Timeseries - 按 symbol+timestamp 年度分区落盘，完成后推送轻量 WS status 通知)
  timeseries:
    - table: ashare.kline.1d.raw.living
      calendar: cn_stock
      symbols: cn_ashare
      update_at: "15:05"
      # retry_interval: "15m"
      sources:
        - sina
        - eastmoney

  # 每日缓变维度映射表 (Fields - 磁盘平铺全量覆盖，完成后推送轻量 WS status 通知)
  fields:
    - table: ashare.concept.eastmoney.living
      calendar: cn_stock
      update_at: "07:00"
      # retry_interval: "15m"
      sources:
        - eastmoney

    - table: ashare.industry.eastmoney.living
      calendar: cn_stock
      update_at: "07:10"
      # retry_interval: "15m"
      sources:
        - eastmoney
```

### 2. 字段详细契约表

| 字段路径 | 类型 | 缺省默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `living.server.ws` | `string` | `"ws://127.0.0.1:8765/ws"` | WebSocket 服务完整地址（自动解析 `host`、`port`、`ws_path`）。 |
| `living.server.token` | `string \| null` | `null` | 可选握手鉴权令牌（支持 `Authorization: Bearer <token>` 或 `?token=<token>`）。 |
| `living.storage.enabled` | `bool` | `true` | 是否启用实时流与定时表的 Parquet 持久化落盘。 |
| `living.storage.dir` | `string \| null` | `null` | 数据持久化根目录（`null` 时沿用 `offline.storage.dir`；`config/cqdata.yaml` 默认显式设为 `"data/living"`）。 |
| `living.calendars` | `dict` | `{"cn_stock": ...}` | 市场交易日历定义库（统筹交易日历与交易时段）。 |
| `calendars.<key>.file` | `string` | `"data/living/trade_calendar.json"` | 本地日历持久化文件路径（纯文件名自动解析至 `storage.dir` 下）。 |
| `calendars.<key>.update_at` | `string \| null` | `"08:30"` | 每日定时刷新时间（`HH:MM`）；设为 `null` 关闭自动更新。 |
| `calendars.<key>.sources` | `list` | `["szse", "baostock"]` | 日历顺位回退源列表（书写顺序即优先级）。支持字符串或字典展开混写。 |
| `calendars.<key>.sessions` | `list` | `["09:30-11:30", "13:00-15:00"]` | 开盘交易时段列表，支持自动跨日判定。 |
| `calendars.<key>.timezone` | `string` | `"Asia/Shanghai"` | 所属市场时区（国内市场为 `Asia/Shanghai`，美股为 `America/New_York`）；落盘时同步写入表 `metadata.json["timezone"]`，供 `DataReader`/`DataAdjuster` 按市场日界读取与复权。 |
| `living.symbols` | `dict` | `{}` | 标的代码池定义库（全市场代码与名称发现与本地持久化）。 |
| `symbols.<key>.kind` | `string` | `"ashare"` | 标的类别标识（如 `ashare`、`aindex`）。 |
| `symbols.<key>.file` | `string` | `"data/living/symbols_ashare.json"` | 本地标的池持久化文件路径（纯文件名自动解析至 `storage.dir` 下）。 |
| `symbols.<key>.update_at` | `string \| null` | `"09:15"` | 每日全量刷新时间（`HH:MM`）；超 7 天未更新视为缓存失效。 |
| `symbols.<key>.sources` | `list` | `[]` | 标的池顺位发现数据源列表。 |
| `living.limiters` | `dict` | `{}` | 源级共享限流策略库（按源名自动匹配或由 `limiter` 字段引用）。 |
| `limiters.<key>.concurrency` | `int \| null` | `null` | 最大并发请求数。 |
| `limiters.<key>.min_interval` | `float` | `0.0` | 相邻请求最小间隔（秒）。 |
| `limiters.<key>.jitter` | `tuple[float, float]` | `(0.0, 0.0)` | 随机附加抖动区间（秒）。 |
| `limiters.<key>.rpm` | `int \| null` | `null` | 60s 滑动窗口最大请求数。 |
| `living.streams` | `list` | `[]` | 实时行情流定义列表。 |
| `streams[].table` | `string` | **必填** | 目标物理存储表标识（如 `ashare.snapshot.living`, `aindex.snapshot.living`）。 |
| `streams[].calendar` | `string` | `"cn_stock"` | 显式绑定的市场交易日历标识（对应 `calendars` 中的键）。 |
| `streams[].symbols` | `string \| null` | `null` | 显式绑定的标的代码池标识（对应 `symbols` 中的键）。 |
| `streams[].sources` | `list` | `[]` | 数据源顺位列表。支持字符串或展开字典混写，顺序即为优先级。 |
| `streams[].interval` | `string` | `"3s"` | `poll` 模式轮询采样周期（`push` 模式如 `qmt` `mode: ws` 自动忽略该参数）。支持时间跨度字符串（如 `3s`, `1s`）。 |
| `streams[].push_window` | `string` | `"50ms"` | `push` 模式固定首帧微批合并窗口（设为 `"0s"` 关闭合并，避免高频分包刷屏与饥饿阻塞）。 |
| `streams[].close_delay` | `string` | `"15s"` | 交易时段结束（如 `11:30`/`15:00`）后延迟补采 1 帧收尾快照的缓冲时长；设为 `"0s"` 关闭。 |
| `streams[].flush.chunk` | `string` | `"10m"` | 盘中微批后台异步写入 `.staging/` 的刷新周期（不阻塞主采样循环）。 |
| `streams[].flush.archive` | `string` | `"15:05"` | 每日收盘后触发 `.staging` 原子合并归档为 `data.parquet` 的挂钟时间。 |
| `streams[].fallback.max_failures` | `int` | `2` | 主力源连续请求失败触发顺位回退的容错阈值。 |
| `streams[].fallback.health_check` | `string` | `"30s"` | 降级期间断路器心跳探测主力源是否恢复的初始间隔（连续探测失败后指数退避至上限 `600s`）。 |
| `living.events` | `list` | `[]` | 每日事件表配置列表（如龙虎榜、机构买卖；纯采集直落 Parquet，仅维护 `metadata.json` `synced_date` 水位并推送轻量 `status` 通知）。 |
| `events[].table` | `string` | **必填** | 目标事件表标识（如 `ashare.dragon_tiger.eastmoney.living`、`ashare.inst_trade.eastmoney.living`）。 |
| `events[].calendar` | `string` | `"cn_stock"` | 显式绑定的市场交易日历标识。 |
| `events[].update_at` | `string` | **必填** | 每日盘后定时拉取时间（`HH:MM`；龙虎榜/机构表建议配置为 `"18:00"`）。 |
| `events[].retry_interval` | `string` | `"15m"` | 拉取失败或数据尚未发布时的冷却重试间隔。 |
| `events[].sources` | `list` | `[]` | 顺位回退数据源列表。 |
| `living.fields` | `list` | `[]` | 每日缓变维度映射表配置列表（如概念板块、行业板块；平铺全量覆盖落盘，调度统一以 `metadata.json` `synced_date` 水位判定并推送轻量 `status` 通知）。 |
| `fields[].table` | `string` | **必填** | 目标维度表标识（如 `ashare.concept.eastmoney.living`、`ashare.industry.eastmoney.living`、`ashare.sector.qmt.living`）。 |
| `fields[].calendar` | `string` | `"cn_stock"` | 显式绑定的市场交易日历标识。 |
| `fields[].update_at` | `string` | `"15:30"` | 每日定时刷新时间（`HH:MM`）。 |
| `fields[].retry_interval` | `string` | `"15m"` | 拉取失败或未出数据时的冷却重试间隔。 |
| `fields[].sources` | `list` | `[]` | 顺位回退数据源列表。 |
| `living.timeseries` | `list` | `[]` | 每日盘后定时时序表配置列表（如 `ashare.kline.1d.raw.living`；按 `symbol+timestamp` 年度分区落盘，水位语义与 `events` 统一并推送轻量 `status` 通知）。 |
| `timeseries[].table` | `string` | **必填** | 目标时序表标识（如 `ashare.kline.1d.raw.living`）。 |
| `timeseries[].calendar` | `string` | `"cn_stock"` | 显式绑定的市场交易日历标识。 |
| `timeseries[].symbols` | `string \| null` | `null` | 显式绑定的标的代码池标识（对应 `symbols` 中的键，如 `cn_ashare`）。 |
| `timeseries[].update_at` | `string` | `"15:05"` | 每日盘后定时拉取时间（`HH:MM`）。 |
| `timeseries[].retry_interval` | `string` | `"15m"` | 拉取失败或未出数据时的冷却重试间隔。 |
| `timeseries[].sources` | `list` | `[]` | 顺位回退数据源列表（如 `qmt`、`sina`、`eastmoney`）。 |

### 3. 日历源与行情驱动展开范例

#### (1) 日历源展开 (sources)
```yaml
sources:
  - szse                              # 纯字符串简写，使用默认抓取参数
  - name: baostock                    # 展开覆盖连接超时与重试参数
    timeout: 5s
    retry: 3
```

#### (2) 行情驱动源展开 (sources)
```yaml
sources:
  - qmt                               # 继承顶层 providers.qmt 的 url/token/timeout，默认 mode: "ws"（共享 WS 长连接）
  - name: qmt                         # 如需改为 REST full-tick 轮询，可局部覆写 mode
    mode: rest
    timeout: 5s
  - eastmoney                         # 纯字符串简写，内部常量自包含
  - name: tencent                     # 展开覆盖通用通信参数
    timeout: 2s
    batch_size: 500
```

> **QMT (`qmt-gateway`) Living 接入说明**：
> - `symbols`（`cn_ashare` / `cn_aindex`）：支持配置 `- qmt` 作为标的池主源（自动继承顶层 `providers.qmt`），分别读取 QMT `沪深京A股` 与 `沪深指数 + 京市指数`（含北证 50），并通过有界并发本地网关 RPC（`get_instrument_detail`）补齐标的中文名称（缺失详情时留空，网关异常整体抛错回退备源）；若网关未启动自动顺位回退 `sina` / `eastmoney`；
> - `ashare.snapshot.living` 与 `aindex.snapshot.living`：默认 `mode: "ws"`，采集模式声明为 `delivery_mode="push"`（忽略 `streams[].interval`，由上游推送事件直接驱动，按 `push_window` 默认 `50ms` 微批合并并仅转换/入库/推流本批变更标的），通过 `QmtWsTickCacheHub` 按 `(ws_url, token)` 共享单条 `WS /v1/ws` 长连接（订阅 `quote.tick` 与 `gateway.state`），自动处理 `1008` 慢消费者断线重连与冷门股 REST `full-tick` 基线预热，100% 复用既有 `AShareSnapshotFrame`（五档盘口，成交量与盘口量单位统一为股）与 `AIndexSnapshotFrame`；若配置 `mode: "rest"` 则退回 `delivery_mode="poll"` 按 `interval` 定时轮询；
> - `ashare.kline.1d.raw.living`（盘后 `timeseries`）：复用 `POST /v1/quote/full-tick` 与共享 `frames_to_daily_result()` 输出标准日线；
> - `ashare.sector.qmt.living`（缓变 `fields`）：独立于东财 `ashare.industry.eastmoney.living` / `ashare.concept.eastmoney.living`，Schema 为 `(sector_path, sector_name, symbol)`，自动排除 `{"我的", "持仓板块", "扩展数据", "过期合约"}` 个人/杂项根节点；
> - `ashare.adj_factor.qmt.living` 与 `ashare.xdxr.qmt.living`（`events`）：独立 QMT 复权因子（4 列，`cumprod(dr)`）与原始除权明细（10 列）定时事件表，`overwrite=True` 全量覆盖平铺 `data.parquet`（全市场 ~25s），与 Baostock `ashare.adj_factor.baostock.living`、东财 `ashare.xdxr.eastmoney.living` 物理隔离。实测大 QMT 无需重启即可在 `08:30~08:45` 完成盘前切日（推荐配置 `update_at: "09:00"`），采集前自动对单只哨兵股执行一次 `download_history_data(period="1d")`（~15ms）触发全市场除权缓存即时同步落盘。
> - **分级重试契约**：`AsyncQmtRestClient` 与同步 `QmtRestClient` 共用同一套瞬时故障重试内核（仅重试 `502/503/504`/超时/传输断连，鉴权与 4xx 绝不重试，`/clear-cache` 强制 `retry_on_503=False`）；`streams` 实时快照与 `probe()` 保持 `max_retries=1` 确保 `Failover` 快速熔断，批量/逐股 RPC 源（`symbols` / `events` / `fields` / `timeseries`）统一使用 `max_retries=3`（`DEFAULT_QMT_MAX_RETRIES`）。

---

## 三、核心内存数据帧 (Frame) 与存储表对齐

为保证量化回测与实盘数据的纯净性，系统对**个股**与**指数**进行严格物理隔离：

### 1. A 股个股快照 (`AShareSnapshotFrame` ➔ `ashare.snapshot.living`)
包含个股特有的五档买卖盘口与涨跌停价，直接构造单字典，1:1 对齐 Parquet 列：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `symbol` | `string` | 标的代码（如 `sh.600000`） |
| `datetime` | `string` | ISO8601 带时区偏移字符串（如 `2026-11-24T09:31:00.000+08:00`，仅供展示/调试） |
| `timestamp`| `int64`  | UTC-0 毫秒时间戳（唯一计算/索引/过滤主键） |
| `price`, `open`, `high`, `low`, `close`, `preclose` | `float64` | 最新价与基准量价 |
| `volume`, `amount` | `float64` | 今日累计成交量（股）与成交额（元） |
| `bid1` ~ `bid5`, `bid_vol1` ~ `bid_vol5` | `float64` | 买一至买五档位价格与量（股） |
| `ask1` ~ `ask5`, `ask_vol1` ~ `ask_vol5` | `float64` | 卖一至卖五档位价格与量（股） |

### 2. A 股指数快照 (`AIndexSnapshotFrame` ➔ `aindex.snapshot.living`)
指数属于统计点位，**无买卖订单簿盘口与涨跌停限制**。存储表杜绝假盘口数据，仅保留纯净时序字段：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `symbol` | `string` | 指数代码（如 `sh.000001` 上证指数） |
| `datetime`, `timestamp` | `string` / `int64` | 时间维度字段（`timestamp` 为唯一主键，`datetime` 仅供展示/调试） |
| `price`, `open`, `high`, `low`, `close`, `preclose` | `float64` | 指数最新点位与开高低收基准 |
| `volume`, `amount` | `float64` | 全市场成分股汇总成交量（股）与成交额（元） |

---

## 四、存储生命周期与二级落盘机制

高频行情如果盘中每次请求都落盘，会导致极高的 IO 碎片；如果全存内存，进程异常退出会导致数据丢失。系统复用离线 `ParquetStorage` / `MetadataManager` 能力，实现**三级 Hive 分区 + 局部二级持久化**：

```
data/living/
├── trade_calendar.json                          # 交易日历本地持久化文件
├── symbols_ashare.json / symbols_aindex.json    # 标的池与股票名称持久化文件
├── ashare.snapshot.living/
│   ├── metadata.json                            # 表级 Schema 与统计水位线 (DataReader 直接可读)
│   └── year=2026/
│       └── month=11/
│           └── day=27/
│               ├── .staging/                    # 盘中微批隐藏暂存区
│               │   ├── part_xxxx.parquet        # 每 flush.chunk (默认 10m) 写入一块
│               │   └── ...
│               └── data.parquet                 # 15:05 原子归档终局单文件 (["symbol", "timestamp"] 排序, ZSTD-7)
│
├── aindex.snapshot.living/
│   └── year=2026/
│       └── month=11/
│           └── day=27/
│               ├── .staging/
│               └── data.parquet
│
├── ashare.dragon_tiger.eastmoney.living/                         # events：月度 Hive 分区，按 timestamp 幂等覆盖
│   └── year=2026/
│       └── month=11/
│           └── data.parquet
│
├── ashare.kline.1d.raw.living/                             # timeseries：年度 Hive 分区，按 (symbol, timestamp) 去重合并
│   └── year=2026/
│       └── data.parquet
│
└── ashare.concept.eastmoney.living/                              # fields：磁盘平铺全量覆盖最新截面，重启仅读 metadata.json 水位
    └── data.parquet
```

1. **盘中微批暂存 (Intraday Staging)**：
   * 入队前按 `(symbol, timestamp)` 轻量去重，过滤未更新重复帧；
   * 每隔 `flush.chunk`（默认 10 分钟）后台异步派发微批刷盘（不阻塞主采样轮询），并在午休/收盘切换至非交易时段（按 `close_delay` 补采最后一帧后）或收到 `SIGINT` 正常退出时等待刷盘落入 `year=YYYY/month=MM/day=DD/.staging/`（物理分区目录统一按 UTC 0 `timestamp` 划分，`calendars.<key>.timezone` 仅用于交易时段门控与 `datetime` 展示）；
2. **盘后原子归档与启动自愈 (EOD Compaction & Auto-Heal)**：
   * 到达 `flush.archive`（默认 15:05，按所绑定 `calendar` 的 `timezone` 挂钟时间触发），后台复用 `ParquetStorage.finalize()` 按 100 标的流式分桶合并当日分块，以 `["symbol", "timestamp"]` 排序去重、ZSTD Level 7 原子替换生成 `data.parquet` 并更新 `metadata.json`（写入所属日历 `timezone`），校验后自动清除 `.staging/`；按本地 `target_date` 归档时，`StreamStorage` 会将其精确投影为对应的 UTC 0 日目录（`UTC` 时区为 1 个，非 `UTC` 时区为起止 2 个相邻 UTC 日目录）并合并归档；
   * 若盘中异常崩溃导致遗留未归档的 `.staging/`，下次 `cqdata living run` 启动准备阶段会自动扫描并合并归档，无需手工介入；
3. **每日事件表、维度表与定时时序表差异化落盘（纯采集透传）**：
   * 定时表（`events` / `fields` / `timeseries`）**不常驻 `SnapshotCache` 内存副本**，拉取后直接原子落盘至 `data/living` Parquet，并通过 WS 仅广播一条轻量 `status` 更新通知（`reason="refreshed"` 或 `"empty_confirmed"`，携带 `trade_date` / `row_count`）；下游交易端通过独立 `DataReader(data_dir=None, mount_dirs=["data/living"])` 按需读取磁盘权威 Parquet；
   * `events`（龙虎榜、机构买卖、除权除息 `ashare.xdxr.eastmoney.living`）按 `year=YYYY/month=MM/data.parquet` 月度分区增量合并（按 `timestamp` 幂等覆盖当日，累积月度历史，落盘仅保留 `timestamp`/`datetime` 并剥离 `trade_date`；其中 `dragon_tiger`/`inst_trade` 对齐 `18:00:00+08:00` / `10:00Z`，`xdxr`/`adj_factor` 与 `timeseries` 日线 `ashare.kline.1d.raw.living` 对齐 `15:00:00+08:00` / `07:00Z`，实时 `snapshot.living` 保留真实快照 UTC 时刻）；全量覆盖类事件表（如复权因子 `ashare.adj_factor.baostock.living`，声明 `overwrite=True`）保留 `timestamp`/`datetime` 时间列并以 `{table}/data.parquet` 平铺单文件覆盖落盘（`layout="flat"`, `partition="none"`）；
   * `timeseries`（盘后日线 `ashare.kline.1d.raw.living`）按 `year=YYYY/data.parquet` 年度分区增量合并（`["symbol", "timestamp"]` 排序去重），与离线 `timeseries` 完全兼容，`DataReader.read_matrix` 可直接拉取矩阵；
   * **全部定时表（`events` / `fields` / `timeseries`）统一的跨日与水位契约（单一事实来源）**：
     - 状态机统一维护 `metadata.json["statistics"]["synced_date"]`（磁盘已确认同步的日期，含合法空日）；刷新触发 `needs_refresh` 全部由 `synced_date < today` 且到达 `update_at` 派生，`updated_at` 仅作墙钟审计时间（不参与任何调度判定）；
     - **启动水位加载 (`load_watermark()`)**：仅读取 `metadata.json`（不扫描、不加载 Parquet 进内存）；若当前交易日已到达 `update_at` 且 `synced_date` 为空或 `< today`，立即触发拉取今日；若 `synced_date >= today`，跳过重复拉取；若尚未到达 `update_at`，静默等待定时触发（不做历史 `prev_day` 预热；连续历史断档统一由 `offline` `cqdata sync` 负责回补）；
     - **跨自然日 `00:00`**：仅清除隔夜 `_last_error`，刷新触发与 `events` / `timeseries` 的 `ready` / `stale` 随日期推进自动翻转；
     - **崩溃自愈 (`heal_pending()`)**：启动时仍自动收敛强杀遗留的 `.staging` 分片，但自愈故意不推进 `synced_date`，确保下次到达 `update_at` 时重新确认完整数据；
   * `fields`（概念/行业板块成分股）按 `{table}/data.parquet` 平铺全量覆盖（`mode="overwrite"`），仅保留最新一版纯净维度截面；启动仅读取 `metadata.json` 恢复水位（非空即 `ready=True`，跨日沿用旧值至新截面就绪，是否刷新统一由 `synced_date` 与 `update_at` 判定）。
4. **无缝接入 `DataReader` 与 SDK**：
   * 归档后因全部 Living 表均带 `.living` 后缀（与 `offline` 零同名冲突），可直接通过单一 `DataReader(data_dir=None, mount_dirs=["data/offline", "data/living"]).read_series("ashare.snapshot.living")` / `read_events("ashare.dragon_tiger.eastmoney.living")` 联合挂载查询。

---

## 五、断路器与驱动顺位回退机制

针对公网与专线数据源的网络波动，采用**极简线性顺位回退与心跳探针机制 (Fallback)**：

1. **单一活动源原则**：
   * 正常情况下 100% 信任第一顺位主力源（如 `eastmoney`）；
2. **同轮即时兜底与毫秒级顺位回退**：
   * 若主力源单次采集失败但尚未达到熔断阈值（`fallback.max_failures`，默认 2 次），本轮**不丢帧**，立即同轮顺延尝试下一未熔断备源补采当帧；
   * 若主力源连续调用失败达到 `fallback.max_failures`，断路器熔断，立即毫秒级顺位回退到第二顺位源（如 `tencent`）；
   * 若非活跃备源在即时兜底中熔断，仅隔离该备源自身，不影响仍在位的主力源。
3. **静默心跳探测与指数退避复归**：
   * 在降级运行期间，后台探针以 `fallback.health_check`（默认 30s）为初始间隔向高优先级槽位发起轻量 Canary Ping；若探测仍失败，间隔按指数退避翻倍（`30s -> 60s -> 120s -> ...`，封顶 `600s`），避免在限流期间频繁撞击延长封禁；
   * 一旦探测到高优先级源恢复正常，自动平滑切回并重置退避间隔。

---

## 六、通信协议 (CarrotQuant Realtime Protocol v1 - Pure WebSocket)

对外在 `server.ws`（默认 `ws://127.0.0.1:8765/ws`）提供统一纯 WebSocket 长连接入口：
- **路径与握手鉴权**：路径不匹配时握手直接返回 HTTP `404`；若配置了 `server.token`，客户端需通过 Header `Authorization: Bearer <token>` 或查询参数 `?token=<token>` 传递令牌，校验失败在握手阶段返回 HTTP `401`。
- **纯 `Push` / `Pull` 消费模型**：
  - **订阅推流 (`subscribe` — `Push`)**：订阅后若内存缓冲已有暖数据立即回送当前全量基线首帧；随后采集端每次产生新帧立即按本批更新标的增量推流（`push` 源仅序列化并推送本批更新的标的，`poll` 源推本轮全量帧），零服务端定时轮询器（协议已移除历史 `subscribe.interval_ms` 字段）。首帧基线与后续增量帧共用 `type="snapshot"`，客户端按 `symbol` 执行 upsert 即可维护完整截面。
  - **按需点查 (`snapshot` — `Pull`)**：客户端按自身需要的节奏主动发送 `snapshot` 请求拉取最新全市场（或指定 `symbols`）截面。
  - **定时表 (`events` / `fields` / `timeseries`)**：订阅后不回送全量数据行，仅在采集落盘或确认合法空日后推送轻量 `type="status"` 通知（含 `reason`、`trade_date`、`row_count`）；数据正文统一由交易端通过 `DataReader` 从 `data/living` 读取（`snapshot` 指令仅支持实时 `streams`）。
- **慢消费者保护**：每个客户端维护有界发送队列（默认 1024 批，按 `50ms` 满频可缓冲 ~51 秒、正常 3s 节奏可缓冲数十分钟），零静默丢帧；若客户端持续卡死导致队列满载，服务端主动以标准状态码 `1008` (`slow consumer`) 断开连接，由客户端自动重连并重新 `subscribe` 获取最新全量基线。

### 1. 操作指令总览

| 上行操作 (`op`) | 下行响应/推送 (`type`) | 说明 |
| :--- | :--- | :--- |
| `subscribe` | `ack` + `snapshot` / `status` | 支持 `tables`（或 `["*"]`）、`symbols`（省略为全市场）；仅 `streams` 回送基线快照并持续增量推送，定时表仅推送轻量 `status` 更新通知 |
| `unsubscribe` | `ack` | 取消指定表或全部（`["*"]`）订阅推流 |
| `snapshot` | `snapshot` | 仅支持实时 `streams` 的单表（`table`）或多表（`tables`）截面点查；定时表显式报错引导通过 `DataReader` 读取 |
| `health` | `health` | 返回服务状态、版本、在线 WS 客户端数、运行时长及 `streams` / `events` / `fields` / `timeseries` / `calendars` / `symbols` 运行状态 |
| `ping` | `pong` | 心跳保活探测 |

### 2. 客户端上行操作帧 (Client ➔ Server)

所有交互统一通过 JSON 文本帧触发（`tables` 支持多表或 `["*"]`，`symbols` 省略或为空 `[]` 表示全市场）：

```json
// 1. 订阅多表全市场实时推流 (发送后若缓冲有暖数据立即回送全量基线首帧，后续按更新增量推流)
{
  "op": "subscribe",
  "req_id": "sub-1",
  "tables": ["ashare.snapshot.living", "aindex.snapshot.living"],
  "symbols": []
}

// 2. 订阅指定自选标的即时推送
{
  "op": "subscribe",
  "req_id": "sub-2",
  "tables": ["ashare.snapshot.living", "ashare.dragon_tiger.eastmoney.living"],
  "symbols": ["sh.600000", "sz.000001"]
}

// 3. 按需单次截面点查 (Pull 模式：单表 "table" 或多表 "tables")
{
  "op": "snapshot",
  "req_id": "snap-1",
  "table": "ashare.snapshot.living",
  "symbols": ["sh.600000", "sz.000001"]
}

// 4. 服务健康与运行状态诊断
{ "op": "health", "req_id": "health-1" }

// 5. 取消订阅与心跳
{ "op": "unsubscribe", "req_id": "unsub-1", "tables": ["aindex.snapshot.living"] }
{ "op": "ping", "req_id": "ping-1" }
```

### 3. 服务端下行推送与响应帧 (Server ➔ Client)

统一采用 `columns` + 二维 `data` 矩阵，包含目标表完整字段（`AShareSnapshotFrame` 31 列 / `AIndexSnapshotFrame` 11 列），零裁剪透传：

```json
// 1. 订阅/退订确认、错误响应与心跳响应 (校验失败或非法 JSON 返回 ok: false 与 error)
{ "type": "ack", "req_id": "sub-1", "op": "subscribe", "ok": true, "tables": ["ashare.snapshot.living", "aindex.snapshot.living"], "ts": 1764034250100 }
{ "type": "ack", "req_id": "bad-t", "op": "snapshot", "ok": false, "error": "未知的数据表: unknown.table", "ts": 1764034250200 }
{ "type": "pong", "req_id": "ping-1", "ts": 1764034253000 }

// 2. 健康诊断响应 (对应 op: "health")
{
  "type": "health",
  "req_id": "health-1",
  "ts": 1764034253500,
  "status": "ok",
  "service": "carrotquant-living",
  "version": "1.8.0",
  "ws_clients": 2,
  "uptime_s": 362.4,
  "streams": {
    "ashare.snapshot.living": { "connected": true, "active_provider": "qmt", "delivery_mode": "push", "symbols": 5350, "in_session": true, "last_update_ts": 1764034253000, "consecutive_failures": 0, "last_error": null }
  },
  "events": {
    "ashare.dragon_tiger.eastmoney.living": { "kind": "events", "ready": true, "stale": false, "trade_date": "2026-11-26", "fetching": false, "fetching_started_at": null, "progress": null, "active_source": "eastmoney", "row_count": 42, "updated_at": "2026-11-26T18:00:02.000+08:00", "last_update_ts": 1795687202000, "last_error": null }
  },
  "fields": {
    "ashare.concept.eastmoney.living": { "kind": "fields", "ready": true, "stale": false, "trade_date": null, "fetching": false, "fetching_started_at": null, "progress": null, "active_source": "eastmoney", "row_count": 5350, "updated_at": "2026-11-26T08:51:10.000+08:00", "last_update_ts": 1764055800000, "last_error": null }
  },
  "timeseries": {
    "ashare.kline.1d.raw.living": { "kind": "timeseries", "ready": true, "stale": false, "trade_date": "2026-11-26", "fetching": false, "fetching_started_at": null, "progress": null, "active_source": "sina", "row_count": 5350, "updated_at": "2026-11-26T15:05:08.000+08:00", "last_update_ts": 1764140708000, "last_error": null }
  },
  "calendars": {
    "cn_stock": { "source": "szse", "total_days": 243, "is_trading_day": true, "in_session": true, "valid": true, "updated_at": "2026-11-26T08:30:01.000+08:00", "last_error": null }
  },
  "symbols": {
    "cn_ashare": { "kind": "ashare", "source": "eastmoney", "count": 5350, "valid": true, "stale": false, "updated_at": "2026-11-26T09:15:02.000+08:00", "last_error": null }
  }
}

// 3. 实时流单表快照推送/点查帧 (仅 streams；定时表仅推送 type="status" 通知，数据通过 DataReader 读取)
{
  "type": "snapshot",
  "source": "tencent",
  "table": "aindex.snapshot.living",
  "ts": 1764034260000,
  "count": 1,
  "columns": [
    "symbol", "datetime", "timestamp",
    "price", "open", "high", "low", "close", "preclose", "volume", "amount"
  ],
  "data": [
    ["sh.000001", "2026-11-24T09:31:00.000+08:00", 1764034260000, 3380.50, 3375.20, 3385.10, 3370.00, 3380.50, 3372.00, 450000000.0, 620000000000.0]
  ]
}

// 4. 多表点查响应帧 (对应 op: "snapshot" + "tables": [...])
{
  "type": "snapshot",
  "req_id": "snap-2",
  "ts": 1764034260000,
  "results": {
    "ashare.snapshot.living": { "table": "ashare.snapshot.living", "source": "tencent", "ts": 1764034260000, "count": 1, "columns": ["symbol", "...31列..."], "data": [["..."]] },
    "aindex.snapshot.living": { "table": "aindex.snapshot.living", "source": "sina", "ts": 1764034260000, "count": 1, "columns": ["symbol", "...11列..."], "data": [["..."]] }
  }
}

// 5. 上游断连 / 主备切换 / 探活恢复状态通知
{
  "type": "status",
  "source": "cqdata",
  "table": "ashare.snapshot.living",
  "connected": true,
  "active_provider": "sina",
  "reason": "failover from tencent: HTTP timeout",
  "ts": 1764034265000
}
```

---

## 七、CLI 命令行控制台使用手册

`living` 命令挂载于 `cqdata` 根命令下：

### 1. 子命令与参数说明

| 子命令 | 参数 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `cqdata living run` | `-c, --config` | `None` | 配置文件路径（未指定时读环境变量 `CQDATA_CONFIG`，禁止隐式回退） |
| | `-s, --stream` | `None` | 指定运行的数据流表名或别名（默认启动所有流） |
| `cqdata living probe` | `-c, --config` / `-s, --stream` | `None` | 执行各数据源的网络连通性、单包响应延迟与数据格式健康检查 |
| `cqdata living status` | `-c, --config` | `None` | 查看当前配置中 WS 服务地址、启用通道及本地实时表水位线 |

### 2. 常用命令示例

```bash
# 查看命令帮助
uv run cqdata living --help

# 1. 前台启动实时守护进程 (显式指定配置或设 CQDATA_CONFIG)
uv run cqdata living run -c config/cqdata.yaml

# 仅运行指定单条数据流
uv run cqdata living run -c config/cqdata.yaml -s ashare.snapshot.living

# 2. 执行所有配置数据源的连通性与健康探针检测
uv run cqdata living probe -c config/cqdata.yaml

# 3. 查看当前配置、通道状态与本地水位线
uv run cqdata living status -c config/cqdata.yaml
```
