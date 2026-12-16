"""
cq/data/config/living.py

Living 实时服务强类型配置模型体系 (Pydantic v2)。
与 OfflineConfig 平级收敛于 cq/data/config/，严格遵循单一事实来源 (SSOT) 与单向依赖原则。
"""

import copy
import math
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, TypeVar, Union
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cq.data.config.loader import load_yaml_with_env, rebase_path, unwrap_config_section
from cq.data.config.models import LogsConfig, ProxyConfig, resolve_proxy_setting


def parse_update_at(value: Optional[str]) -> Optional[str]:
    """校验并规范化每日刷新时间字符串（如 '9:15' -> '09:15'）。"""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    parts = raw.split(":")
    if len(parts) not in (2, 3):
        raise ValueError(f"Invalid update_at format (expected HH:MM or HH:MM:SS): {value!r}")
    hour = int(parts[0])
    minute = int(parts[1])
    second = int(parts[2]) if len(parts) == 3 else 0
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise ValueError(f"update_at time out of range: {value!r}")
    return f"{hour:02d}:{minute:02d}:{second:02d}" if len(parts) == 3 else f"{hour:02d}:{minute:02d}"


def parse_duration(val: Union[str, float, int]) -> float:
    """
    解析人性化时间跨度字符串为秒数浮点数。
    支持 '3s', '10m', '1h' 或纯数字。
    """
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().lower()
    if s.endswith("ms"):
        return float(s[:-2]) / 1000.0
    elif s.endswith("s"):
        return float(s[:-1])
    elif s.endswith("m"):
        return float(s[:-1]) * 60.0
    elif s.endswith("h"):
        return float(s[:-1]) * 3600.0
    return float(s)


class SessionItem(BaseModel):
    """单一时段区间解析对象"""
    start: str
    end: str
    cross_midnight: bool = False


def _normalize_session_time(raw: str) -> str:
    parts = [p.strip() for p in raw.strip().split(":")]
    if len(parts) not in (2, 3) or any(not p.isdigit() for p in parts):
        raise ValueError(f"非法时段格式: {raw!r}，应为 HH:MM 或 HH:MM:SS")
    hh = int(parts[0])
    mm = int(parts[1])
    ss = int(parts[2]) if len(parts) == 3 else 0
    if not (0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59):
        raise ValueError(f"时段超出合法范围: {raw!r}")
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def parse_session(s: str) -> SessionItem:
    """
    解析字符串时段区间 (如 '09:30-11:30'、'9:30-11:30' 或 '21:00-02:30')。
    """
    parts = s.split("-")
    if len(parts) != 2:
        raise ValueError(f"非法时段区间格式: {s!r}，应为 'HH:MM-HH:MM'")
    start = _normalize_session_time(parts[0])
    end = _normalize_session_time(parts[1])
    return SessionItem(start=start, end=end, cross_midnight=(end < start))


class SourceItemConfig(BaseModel):
    """
    元数据顺位数据源配置（供 calendars 与 symbols 共用）。
    支持纯字符串简写或展开为带有专有参数的字典对象。
    """
    name: str = Field(..., description="数据源标识 (如 szse, baostock, eastmoney, sina)")
    priority: int = Field(default=1, ge=1, description="顺位优先级 (数值越小优先级越高)")

    model_config = ConfigDict(extra="allow")

    def get(self, key: str, default: Any = None) -> Any:
        """便捷获取专有扩展参数"""
        if hasattr(self, key):
            return getattr(self, key)
        if self.__pydantic_extra__ and key in self.__pydantic_extra__:
            return self.__pydantic_extra__[key]
        return default


def _normalize_source_items(data: Any) -> Any:
    """将纯字符串或字典混写的 sources 列表统一归一化为带顺位 priority 的配置项。"""
    if isinstance(data, dict) and isinstance(data.get("sources"), list):
        norm = []
        for idx, s in enumerate(data["sources"]):
            if isinstance(s, str):
                norm.append({"name": s, "priority": idx + 1})
            elif isinstance(s, dict):
                item = dict(s)
                if "priority" not in item:
                    item["priority"] = idx + 1
                norm.append(item)
            elif isinstance(s, SourceItemConfig):
                if "priority" not in s.model_fields_set:
                    s.priority = idx + 1
                norm.append(s)
            else:
                norm.append(s)
        data["sources"] = norm
    return data


class CachedSourceConfig(BaseModel):
    """带本地 JSON 缓存、每日定时刷新 (update_at) 与顺位回退数据源的公共配置基类。"""
    file: str = Field(..., description="本地缓存文件路径")
    update_at: Optional[str] = Field(default="08:30", description="每日自动刷新时间 (HH:MM)；设为 null 关闭自动更新")
    retry_interval: str = Field(default="15m", description="拉取失败时的冷却重试间隔")
    timezone: Optional[str] = Field(default=None, description="所属市场 IANA 时区")
    sources: List[SourceItemConfig] = Field(default_factory=list, description="顺位回退数据源列表")

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        tz = value.strip()
        if not tz:
            raise ValueError("timezone 不能为空")
        try:
            ZoneInfo(tz)
        except Exception as exc:
            raise ValueError(f"无效的 IANA 时区: {tz!r}") from exc
        return tz

    @field_validator("update_at")
    @classmethod
    def validate_update_at(cls, value: Optional[str]) -> Optional[str]:
        return parse_update_at(value)

    @property
    def retry_interval_seconds(self) -> float:
        """重试冷却间隔转换为秒数。"""
        return parse_duration(self.retry_interval)

    @model_validator(mode="before")
    @classmethod
    def normalize_sources(cls, data: Any) -> Any:
        return _normalize_source_items(data)


class CalendarConfig(CachedSourceConfig):
    """
    市场交易日历配置。
    统筹本地日历缓存、顺位回退数据源 (sources) 与日内开盘时段 (sessions)，并作为市场时区的 SSOT。
    """
    timezone: str = Field(..., description="所属市场 IANA 时区")
    file: str = Field(default="trade_calendar.json", description="本地日历持久化文件路径")
    update_at: Optional[str] = Field(..., description="每日自动刷新时间 (HH:MM)；设为 null 关闭自动更新")
    sources: List[SourceItemConfig] = Field(
        ...,
        description="日历顺位回退数据源列表 (书写顺序即优先级，支持纯字符串与展开字典混写)"
    )
    sessions: List[str] = Field(
        ...,
        description="开盘时段区间列表 (如 ['09:30-11:30', '13:00-15:00'])"
    )

    @property
    def parsed_sessions(self) -> List[SessionItem]:
        """解析为结构化时段对象列表"""
        return [parse_session(s) for s in self.sessions]


class SymbolsConfig(CachedSourceConfig):
    """
    标的代码池配置。
    支持本地缓存与每日盘前顺位发现刷新 (sources)，通过 calendar 继承市场时区与交易日门控。
    """
    kind: str = Field(..., description="标的类别标识 (如 ashare, aindex)")
    calendar: str = Field(..., description="显式关联的市场日历标识 (对应顶层 calendars 中的定义)")
    file: str = Field(default="symbols.json", description="本地标的池持久化文件路径")
    update_at: Optional[str] = Field(..., description="每日自动刷新时间 (HH:MM)；设为 null 关闭自动更新")
    sources: List[SourceItemConfig] = Field(default_factory=list, description="标的池顺位发现数据源列表")


class ProviderConfig(BaseModel):
    """
    单一行情驱动数据源配置。
    支持基础通信属性与驱动专有扩展参数 (extra='allow')。
    """
    name: str = Field(..., description="驱动标识 (如 eastmoney, tencent, sina, openctp)")
    timeout: Optional[Union[float, str]] = Field(default=None, description="单次请求超时")
    batch_size: Optional[int] = Field(default=None, ge=1, description="单批打包标的数量 (None 为由驱动内部决定)")
    priority: int = Field(default=1, ge=1, description="顺位优先级 (数值越小优先级越高)")

    model_config = ConfigDict(extra="allow")

    def get(self, key: str, default: Any = None) -> Any:
        """便捷获取专有扩展参数"""
        if hasattr(self, key):
            return getattr(self, key)
        if self.__pydantic_extra__ and key in self.__pydantic_extra__:
            return self.__pydantic_extra__[key]
        return default

    @property
    def timeout_seconds(self) -> float:
        """超时时间转换为秒数"""
        return parse_duration(self.timeout) if self.timeout is not None else 1.0


class FlushConfig(BaseModel):
    """存储分级落盘周期配置"""
    chunk: str = Field(default="10m", description="盘中微批分块暂存周期")
    archive: str = Field(..., description="盘后原子合并归档触发时间 (HH:MM)")

    @field_validator("archive")
    @classmethod
    def validate_archive(cls, value: str) -> str:
        normalized = parse_update_at(value)
        if normalized is None:
            raise ValueError("flush.archive 不能为空")
        return normalized


class FallbackConfig(BaseModel):
    """驱动顺位回退与恢复心跳配置"""
    max_failures: int = Field(default=2, ge=1, description="连续失败切换阈值")
    health_check: str = Field(default="30s", description="心跳探测主力源恢复间隔")

    @property
    def health_check_seconds(self) -> float:
        """心跳探测周期转换为秒数"""
        return parse_duration(self.health_check)


class StreamConfig(BaseModel):
    """
    独立行情流通道配置。
    物理对应单一目标数据表，显式关联市场交易日历与驱动顺位回退链。
    """
    table: str = Field(..., description="目标物理存储表标识 (如 ashare.snapshot, aindex.snapshot)")
    calendar: str = Field(..., description="显式关联的市场日历标识 (对应顶层 calendars 中的定义)")
    symbols: Optional[str] = Field(default=None, description="显式关联的标的代码池标识 (对应顶层 symbols 中的定义)")
    name: Optional[str] = Field(default=None, description="流通道别名 (默认等于 table)")
    sources: List[ProviderConfig] = Field(default_factory=list, description="驱动源顺位列表")
    interval: str = Field(default="3s", description="poll 模式轮询采样周期（push 模式忽略）")
    push_window: str = Field(default="50ms", description="push 模式固定首帧微批合并窗口（设为 '0s' 关闭合并）")
    close_delay: str = Field(
        default="15s",
        description="交易时段结束后延迟补采最后一帧的缓冲时长；设为 '0s' 关闭",
    )
    flush: FlushConfig = Field(..., description="分级落盘配置")
    fallback: FallbackConfig = Field(default_factory=FallbackConfig, description="顺位回退配置")
    attrs: Dict[str, Any] = Field(default_factory=dict, description="表级结构化属性字典 (写入 metadata.json['attrs'])")

    @model_validator(mode="before")
    @classmethod
    def normalize_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            # 归一化 sources: 支持纯字符串、字典与 ProviderConfig 实例混写，自动按序赋予 priority
            if "sources" in data and isinstance(data["sources"], list):
                normalized = []
                for idx, p in enumerate(data["sources"]):
                    if isinstance(p, str):
                        item = {"name": p, "priority": idx + 1}
                    elif isinstance(p, dict):
                        item = dict(p)
                        if "priority" not in item:
                            item["priority"] = idx + 1
                    elif isinstance(p, ProviderConfig):
                        if "priority" not in p.model_fields_set:
                            p.priority = idx + 1
                        item = p
                    else:
                        item = p
                    normalized.append(item)
                data["sources"] = normalized

            if not data.get("name") and data.get("table"):
                data["name"] = data["table"]
        return data

    @field_validator("push_window")
    @classmethod
    def validate_push_window(cls, value: str) -> str:
        val = parse_duration(value)
        if not math.isfinite(val) or val < 0:
            raise ValueError(f"push_window 必须为非负有限时长: {value!r}")
        return value

    @field_validator("close_delay")
    @classmethod
    def validate_close_delay(cls, value: str) -> str:
        val = parse_duration(value)
        if not math.isfinite(val) or val < 0:
            raise ValueError(f"close_delay 必须为非负有限时长: {value!r}")
        return value

    @property
    def interval_seconds(self) -> float:
        """采样周期转换为秒数"""
        return parse_duration(self.interval)

    @property
    def push_window_seconds(self) -> float:
        """push 微批合并窗口转换为秒数（>= 0.0）"""
        return max(0.0, parse_duration(self.push_window))

    @property
    def close_delay_seconds(self) -> float:
        """收盘补采延迟转换为秒数（>= 0.0）"""
        return max(0.0, parse_duration(self.close_delay))


class _ScheduledTableConfig(BaseModel):
    """events、fields 与 timeseries 的公共定时配置基类。"""
    table: str = Field(..., description="目标表标识 (如 ashare.dragon_tiger, ashare.concept)")
    name: Optional[str] = Field(default=None, description="通道别名 (默认等于 table)")
    calendar: str = Field(..., description="显式关联的市场日历标识")
    symbols: Optional[str] = Field(default=None, description="可选关联的标的代码池标识 (对应顶层 symbols 中的定义)")
    update_at: str = Field(..., description="每日定时刷新时间 (HH:MM)")
    retry_interval: str = Field(default="15m", description="拉取失败或未出数据时的冷却重试间隔")
    sources: List[SourceItemConfig] = Field(default_factory=list, description="顺位回退数据源列表")
    attrs: Dict[str, Any] = Field(default_factory=dict, description="表级结构化属性字典 (写入 metadata.json['attrs'])")

    @field_validator("update_at")
    @classmethod
    def validate_update_at(cls, value: str) -> str:
        normalized = parse_update_at(value)
        if normalized is None:
            raise ValueError("update_at 不能为空")
        return normalized

    @model_validator(mode="before")
    @classmethod
    def normalize_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            data = _normalize_source_items(data)
            if not data.get("name") and data.get("table"):
                data["name"] = data["table"]
        return data

    @property
    def retry_interval_seconds(self) -> float:
        """重试冷却间隔转换为秒数。"""
        return parse_duration(self.retry_interval)


class EventConfig(_ScheduledTableConfig):
    """强时效当日事件表配置 (如龙虎榜、机构买卖；跨交易日自动清空失效)。"""


class FieldConfig(_ScheduledTableConfig):
    """缓变维度映射表配置 (如概念板块、行业板块；跨日沿用旧值至刷新覆盖)。"""
    max_stale_days: Optional[int] = Field(default=7, ge=0, description="缓存最大允许陈旧天数 (None 表示永不过期)")


class TimeseriesConfig(_ScheduledTableConfig):
    """盘后定时时序表配置 (如日线 1d；跨交易日清空当日缓存，按 symbol+timestamp 归档)。"""


class StorageConfig(BaseModel):
    """Living 实时数据持久化落盘配置"""
    enabled: bool = Field(default=True, description="是否启用实时流数据持久化落盘")
    dir: Optional[str] = Field(default=None, description="数据持久化根目录 (None 时沿用全局 offline.storage.dir)")

    @field_validator("dir")
    @classmethod
    def normalize_dir(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned or None


class ServerConfig(BaseModel):
    """Living WebSocket 服务监听与鉴权配置 (CarrotQuant Realtime Protocol v1)"""
    ws: str = Field(
        default="ws://127.0.0.1:8765/ws",
        description="WebSocket 服务监听地址 (如 ws://127.0.0.1:8765/ws)",
    )
    token: Optional[str] = Field(default=None, description="可选 WebSocket 鉴权令牌 (Authorization Bearer / ?token=...)")

    @field_validator("ws")
    @classmethod
    def validate_and_normalize_ws(cls, value: str) -> str:
        raw = str(value).strip()
        parsed = urlsplit(raw)
        if parsed.scheme.lower() != "ws":
            raise ValueError(f"WebSocket 地址必须以 ws:// 开头: {value!r}")
        if not parsed.hostname:
            raise ValueError(f"WebSocket 地址缺少主机名: {value!r}")
        if parsed.query or parsed.fragment:
            raise ValueError(f"服务端监听地址不应包含查询参数或片段: {value!r}")

        port = parsed.port if parsed.port is not None else 8765
        if port < 0 or port > 65535:
            raise ValueError(f"WebSocket 端口超出合法范围 (0-65535): {port}")

        path = parsed.path.strip() or "/ws"
        if not path.startswith("/"):
            path = "/" + path
        return f"ws://{parsed.hostname}:{port}{path}"

    @property
    def host(self) -> str:
        """解析后的服务监听主机名。"""
        return urlsplit(self.ws).hostname or "127.0.0.1"

    @property
    def port(self) -> int:
        """解析后的服务监听端口。"""
        parsed_port = urlsplit(self.ws).port
        return parsed_port if parsed_port is not None else 8765

    @property
    def ws_path(self) -> str:
        """解析后的 WebSocket 接入路径。"""
        return urlsplit(self.ws).path or "/ws"

    @property
    def ws_url(self) -> str:
        """WebSocket 服务统一接入端点 URI。"""
        return self.ws


class LimiterConfig(BaseModel):
    """源级共享限流策略配置，供 symbols 与 streams 跨数据集复用。"""
    concurrency: Optional[int] = Field(default=None, ge=1, description="最大并发请求数")
    min_interval: float = Field(default=0.0, ge=0.0, description="单次 HTTP 请求最小间隔 (秒)")
    jitter: Tuple[float, float] = Field(default=(0.0, 0.0), description="随机防指纹抖动范围 [min, max] (秒)")
    rpm: Optional[int] = Field(default=None, ge=1, description="每分钟最大请求数 (滑动窗口上限)")

    @field_validator("jitter")
    @classmethod
    def validate_jitter(cls, value: Tuple[float, float]) -> Tuple[float, float]:
        low, high = float(value[0]), float(value[1])
        if low < 0 or high < 0:
            raise ValueError("limiter.jitter 不能为负数")
        if high < low:
            raise ValueError("limiter.jitter 上界必须大于等于下界")
        return (low, high)


TSourceCfg = TypeVar("TSourceCfg", ProviderConfig, SourceItemConfig)


def _merge_provider_defaults(item: TSourceCfg, defaults: Dict[str, Any]) -> TSourceCfg:
    """将 providers.<name> 全局连接参数作为默认值合入单条源配置（内联显式参数始终优先）。"""
    merged = copy.deepcopy(defaults)
    merged.pop("name", None)
    merged.pop("priority", None)
    inline = item.model_dump(exclude_unset=True)
    merged.update(inline)
    merged["name"] = item.name
    merged["priority"] = item.priority
    return type(item).model_validate(merged)


def _resolve_storage_file(
    file_val: Optional[str],
    storage_dir: str,
    root_dir: str,
) -> Optional[str]:
    """解析基础状态文件路径：纯文件名直接落入 storage_dir；含目录分隔符或绝对路径则按 root_dir 解析。"""
    if file_val is None:
        return None
    cleaned = str(file_val).strip()
    if not cleaned:
        return None
    p = Path(cleaned)
    if p.is_absolute() or "/" in cleaned or "\\" in cleaned:
        return rebase_path(cleaned, root_dir) if root_dir != "." else cleaned
    return (Path(storage_dir) / cleaned).as_posix()


class LivingConfig(BaseModel):
    """Living 守护服务全局配置聚合根"""
    root: str = Field(default=".", description="Living 运行时基准根目录 (默认当前工作目录 cwd)")
    server: ServerConfig = Field(default_factory=ServerConfig, description="WebSocket 服务监听与鉴权配置")
    logs: LogsConfig = Field(default_factory=LogsConfig, description="统一日志落盘配置")
    proxy: Optional[ProxyConfig] = Field(
        default=None,
        description="全局代理节点配置（自动继承顶层 proxy，可局部覆写）",
    )
    storage: StorageConfig = Field(default_factory=StorageConfig, description="数据持久化落盘配置")
    calendars: Dict[str, CalendarConfig] = Field(
        default_factory=dict,
        description="市场交易日历定义库 (供 streams 显式复用)"
    )
    symbols: Dict[str, SymbolsConfig] = Field(
        default_factory=dict,
        description="标的代码池定义库 (供 streams 显式复用)"
    )
    limiters: Dict[str, LimiterConfig] = Field(
        default_factory=dict,
        description="源级共享限流策略定义库 (按源名自动匹配或通过 limiter 字段显式引用)"
    )
    providers: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="数据源连接参数配置（自动继承顶层 providers，可局部覆写）"
    )
    streams: List[StreamConfig] = Field(default_factory=list, description="多流通道配置列表")
    events: List[EventConfig] = Field(default_factory=list, description="强时效事件表配置列表 (如龙虎榜、除权除息)")
    fields: List[FieldConfig] = Field(default_factory=list, description="缓变维度映射表配置列表 (如概念/行业板块)")
    timeseries: List[TimeseriesConfig] = Field(default_factory=list, description="盘后定时时序表配置列表 (如日线 1d)")

    @field_validator("root")
    @classmethod
    def normalize_root(cls, value: Optional[str]) -> str:
        if value is None:
            return "."
        cleaned = str(value).strip()
        return cleaned or "."

    @model_validator(mode="after")
    def resolve_and_validate(self) -> "LivingConfig":
        """校验表名唯一性、calendar/symbols 引用完整性，并在 root 非默认 '.' 时重定向相对路径。"""
        seen: Dict[str, str] = {}
        for section, items in (
            ("streams", self.streams),
            ("events", self.events),
            ("fields", self.fields),
            ("timeseries", self.timeseries),
        ):
            for item in items:
                if item.table in seen:
                    raise ValueError(
                        f"重复的数据表定义 '{item.table}' (同时出现在 {seen[item.table]} 与 {section})"
                    )
                seen[item.table] = section
                if item.calendar not in self.calendars:
                    raise ValueError(
                        f"{section} 表 '{item.table}' 引用了未定义的 calendar '{item.calendar}'"
                    )
                if item.symbols is not None and item.symbols not in self.symbols:
                    raise ValueError(
                        f"{section} 表 '{item.table}' 引用了未定义的 symbols '{item.symbols}'"
                    )

        for pool_name, sym in self.symbols.items():
            if sym.calendar not in self.calendars:
                raise ValueError(
                    f"symbols '{pool_name}' 引用了未定义的 calendar '{sym.calendar}'"
                )
            if sym.timezone is None:
                sym.timezone = self.calendars[sym.calendar].timezone

        if self.providers:
            self._apply_provider_defaults()
        self._validate_proxy_settings()

        if self.root != ".":
            self.apply_root(self.root)
        else:
            self._resolve_file_paths(".")
        return self

    def _validate_proxy_settings(self) -> None:
        """在配置加载期 Fail-Fast 校验所有源项的 proxy 布尔开关与代理可用性（纯校验，零隐藏状态）。"""
        for stream in self.streams:
            for src in stream.sources:
                resolve_proxy_setting(src.get("proxy", False), self.proxy)
        for items in (self.events, self.fields, self.timeseries):
            for cfg in items:
                for src in cfg.sources:
                    resolve_proxy_setting(src.get("proxy", False), self.proxy)
        for container in (self.calendars.values(), self.symbols.values()):
            for cfg in container:
                for src in cfg.sources:
                    resolve_proxy_setting(src.get("proxy", False), self.proxy)

    def _apply_provider_defaults(self) -> None:
        """为 streams/events/fields/timeseries/calendars/symbols 的所有源项注入 providers.<name> 默认连接参数。"""
        for stream in self.streams:
            stream.sources = [
                _merge_provider_defaults(src, self.providers[src.name])
                if isinstance(self.providers.get(src.name), dict) and self.providers[src.name]
                else src
                for src in stream.sources
            ]
        for items in (self.events, self.fields, self.timeseries):
            for cfg in items:
                cfg.sources = [
                    _merge_provider_defaults(src, self.providers[src.name])
                    if isinstance(self.providers.get(src.name), dict) and self.providers[src.name]
                    else src
                    for src in cfg.sources
                ]
        for container in (self.calendars.values(), self.symbols.values()):
            for cfg in container:
                cfg.sources = [
                    _merge_provider_defaults(src, self.providers[src.name])
                    if isinstance(self.providers.get(src.name), dict) and self.providers[src.name]
                    else src
                    for src in cfg.sources
                ]

    def _resolve_file_paths(self, root_dir: str) -> None:
        base_storage = self.storage.dir or (
            "data/living" if root_dir == "." else (Path(root_dir) / "data/living").as_posix()
        )
        for cal in self.calendars.values():
            cal.file = _resolve_storage_file(cal.file, base_storage, root_dir) or cal.file
        for sym in self.symbols.values():
            sym.file = _resolve_storage_file(sym.file, base_storage, root_dir) or sym.file

    def apply_root(self, root_dir: Union[str, Path]) -> "LivingConfig":
        """将 root 及所有相对路径（storage/log/file）统一基于 root_dir 解析；绝对路径保持不变。"""
        cleaned = str(root_dir).strip() or "."
        self.root = cleaned
        if cleaned == ".":
            self._resolve_file_paths(".")
            return self

        self.storage.dir = rebase_path(self.storage.dir, cleaned, "data/living")
        self.logs.dir = rebase_path(self.logs.dir, cleaned, "logs") or self.logs.dir
        self._resolve_file_paths(cleaned)
        return self

    def get_calendar(self, name: str) -> Optional[CalendarConfig]:
        """获取指定标识的市场日历配置"""
        return self.calendars.get(name)

    def get_symbols(self, name: str) -> Optional[SymbolsConfig]:
        """获取指定标识的标的代码池配置"""
        return self.symbols.get(name)

    def get_limiter(self, name: str) -> Optional[LimiterConfig]:
        """获取指定标识的限流策略配置"""
        return self.limiters.get(name)

    def get_provider_config(self, source: str) -> Dict[str, Any]:
        """获取指定数据源驱动的 KV 配置副本"""
        return dict(self.providers.get(source, {}))

    def get_stream(self, table_or_name: str) -> Optional[StreamConfig]:
        """按表名或流通道别名获取对应配置"""
        for s in self.streams:
            if s.table == table_or_name or s.name == table_or_name:
                return s
        return None

    def get_event(self, table_or_name: str) -> Optional[EventConfig]:
        """按表名或别名获取事件表配置"""
        for e in self.events:
            if e.table == table_or_name or e.name == table_or_name:
                return e
        return None

    def get_field(self, table_or_name: str) -> Optional[FieldConfig]:
        """按表名或别名获取维度表配置"""
        for f in self.fields:
            if f.table == table_or_name or f.name == table_or_name:
                return f
        return None

    def get_timeseries(self, table_or_name: str) -> Optional[TimeseriesConfig]:
        """按表名或别名获取定时时序表配置"""
        for ts_cfg in self.timeseries:
            if ts_cfg.table == table_or_name or ts_cfg.name == table_or_name:
                return ts_cfg
        return None


def build_living_config_from_raw(
    raw_dict: Dict[str, Any],
    *,
    root: Optional[str] = None,
    storage_dir: Optional[str] = None,
) -> LivingConfig:
    """从已展开环境变量的统一配置字典构建并校验 LivingConfig（供 Settings.living 与 load_living_config 共用）。"""
    root_data = unwrap_config_section(raw_dict, "living")
    if root is not None and root.strip():
        root_data["root"] = root.strip()
    if storage_dir is not None and storage_dir.strip():
        storage_sec = dict(root_data.get("storage") or {})
        storage_sec["dir"] = storage_dir.strip()
        root_data["storage"] = storage_sec

    return LivingConfig.model_validate(root_data)


def load_living_config(
    config_path: Union[str, Path],
    *,
    root: Optional[str] = None,
    storage_dir: Optional[str] = None,
) -> LivingConfig:
    """
    从 YAML 或 JSON 文件加载并校验 LivingConfig（支持 ${VAR:-default} 环境变量插值）。
    root 优先级：显式参数 root > YAML living.root > YAML 顶层 root > '.' (cwd)。
    """
    raw_dict = load_yaml_with_env(config_path, load_local_dotenv=True)
    return build_living_config_from_raw(raw_dict, root=root, storage_dir=storage_dir)
