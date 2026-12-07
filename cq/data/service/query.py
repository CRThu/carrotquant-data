"""
cq/data/service/query.py

三模态数据查询与复权共享内核 (SSOT)：
同时服务于 Python SDK (cq.data.timeseries / events / fields) 与 REST API。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterator, List, Literal, Optional, Sequence, Tuple, Union

import numpy as np
import polars as pl

from cq.data.config import settings
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service import reader as dr
from cq.data.service.adjuster import AdjustmentFactors, DataAdjuster
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.models import MatrixData
from cq.data.storage.metadata import load_metadata, resolve_table_root
from cq.data.utils.memory import preflight_lazy_memory
from cq.data.utils.time_utils import ts_to_str


def _get_effective_attrs(mr: MetadataReader, table_id: str, format: str) -> dict:
    """获取表的结构化属性，优先读取 metadata.json['attrs']，缺失时回退至 ProviderManager 注册表。"""
    attrs = mr.get_attrs(table_id, format=format)
    if attrs:
        return attrs
    spec = ProviderManager.get_table_spec(table_id)
    return dict(spec.attrs) if spec and spec.attrs else {}


def _find_local_tables_by_semantics(
    mr: MetadataReader,
    *,
    format: str,
    market: str,
    domain: str,
) -> List[str]:
    """按语义 (market, domain) 检索本地已持久化表，兼容未写入 attrs 的内置注册表。"""
    found = set(mr.find_tables(format=format, market=market, domain=domain))
    fmt_norm = format.lower()
    for spec in ProviderManager.find_tables(market=market, domain=domain):
        if spec.table_id in found:
            continue
        local_fmts = mr.list_formats(spec.table_id)
        if not local_fmts:
            continue
        if fmt_norm == "auto" or fmt_norm in local_fmts:
            found.add(spec.table_id)
    return sorted(found)


def _match_source(
    mr: MetadataReader,
    candidates: List[str],
    source: str,
    format: str,
) -> List[str]:
    """按 attrs['source']、ProviderManager 注册源或 metadata['provider'] 过滤候选表。"""
    mount_dirs = [Path(m) for m in settings.mounts]
    matched: List[str] = []
    for tid in candidates:
        t_attrs = _get_effective_attrs(mr, tid, format)
        if t_attrs.get("source") == source:
            matched.append(tid)
            continue
        spec = ProviderManager.get_table_spec(tid)
        if spec is not None and spec.source == source:
            matched.append(tid)
            continue
        for fmt_cand in (["parquet", "csv"] if format == "auto" else [format.lower()]):
            try:
                root_dir = resolve_table_root(None, mount_dirs, tid, fmt_cand)
                meta = load_metadata(root_dir, tid, fmt_cand)
                if meta and meta.get("provider") == source:
                    matched.append(tid)
                    break
            except FileNotFoundError:
                continue
    return matched


def resolve_modality_table(
    expected_category: str,
    *,
    table_id: Optional[str] = None,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = None,
    adj: Optional[str] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> Tuple[MetadataReader, str, str]:
    """
    解析并校验目标表是否符合指定物理模态 ('timeseries' | 'events' | 'fields')。
    支持显式 table_id 或语义寻址 (market + domain)。
    """
    mr = MetadataReader(data_dir=data_dir)

    if table_id:
        resolved_fmt = mr._determine_format(table_id, format)
        actual_cat = mr._get_table_category(table_id, resolved_fmt)
        if actual_cat != expected_category:
            raise ValueError(
                f"Table '{table_id}' belongs to category '{actual_cat}', expected '{expected_category}'."
            )
        return mr, table_id, resolved_fmt

    if not market or not domain:
        raise ValueError("Either 'table_id' or both 'market' and 'domain' must be provided.")

    mkt = market.strip().lower()
    dom = domain.strip().lower()
    candidates = _find_local_tables_by_semantics(mr, format=format, market=mkt, domain=dom)
    if not candidates:
        raise FileNotFoundError(f"No table matching market='{mkt}', domain='{dom}'")

    cat_matched = [
        tid
        for tid in candidates
        if mr._get_table_category(tid, mr._determine_format(tid, format)) == expected_category
    ]
    if not cat_matched:
        raise ValueError(
            f"Tables for market='{mkt}', domain='{dom}' do not belong to category '{expected_category}'."
        )

    filtered = cat_matched
    if source:
        filtered = _match_source(mr, filtered, source.strip(), format)
        if not filtered:
            raise FileNotFoundError(
                f"No table matching market='{mkt}', domain='{dom}', source='{source}'"
            )

    if expected_category == "timeseries" and freq:
        has_freq_attr = any(_get_effective_attrs(mr, tid, format).get("freq") is not None for tid in filtered)
        if has_freq_attr:
            freq_matched = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("freq") == freq]
            if not freq_matched:
                raise FileNotFoundError(
                    f"No timeseries table matching market='{mkt}', domain='{dom}', freq='{freq}'"
                )
            filtered = freq_matched

    if expected_category == "timeseries" and adj:
        if adj == "adj" and len(filtered) > 1:
            static_adj = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "adj"]
            raw_tables = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "raw"]
            filtered = static_adj or raw_tables or filtered
        elif adj == "raw":
            raw_tables = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "raw"]
            if raw_tables:
                filtered = raw_tables
            elif all(_get_effective_attrs(mr, tid, format).get("adj") == "adj" for tid in filtered):
                raise FileNotFoundError(
                    f"No raw timeseries table matching market='{mkt}', domain='{dom}', freq='{freq}'"
                )

    resolved_tid = sorted(filtered)[0]
    resolved_fmt = mr._determine_format(resolved_tid, format)
    return mr, resolved_tid, resolved_fmt


def resolve_factor_table_id(
    mr: MetadataReader,
    *,
    resolved_table_id: str,
    market: Optional[str],
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
) -> str:
    """解析用于动态后复权的 events 复权因子表。"""
    if factor_table_id:
        fmt = mr._determine_format(factor_table_id, "auto")
        cat = mr._get_table_category(factor_table_id, fmt)
        if cat != "events":
            raise ValueError(
                f"Factor table '{factor_table_id}' must belong to category 'events', got '{cat}'."
            )
        return factor_table_id

    if not market:
        raise ValueError(
            f"Adjustment mode 'adj' is not supported for table '{resolved_table_id}' (missing market metadata)."
        )

    factor_candidates = _find_local_tables_by_semantics(mr, format="auto", market=market, domain="adj_factor")
    if factor_source:
        factor_candidates = _match_source(mr, factor_candidates, factor_source.strip(), "auto")
    if not factor_candidates:
        raise ValueError(
            f"Adjustment mode 'adj' is not supported for market '{market}' (no adj_factor table available)."
        )
    return sorted(factor_candidates)[0]


def _normalize_adj_mode(adj: str) -> str:
    adj_norm = adj.strip().lower()
    if adj_norm not in ("raw", "adj"):
        raise ValueError(f"Unsupported adjustment mode '{adj}'. Only 'raw' and 'adj' are supported.")
    return adj_norm


def _normalize_columns(columns: Optional[Union[str, Sequence[str]]]) -> Optional[List[str]]:
    if columns is None:
        return None
    if isinstance(columns, str):
        return [c.strip() for c in columns.split(",") if c.strip()] or None
    return [c.strip() for c in columns if c.strip()] or None


def read_timeseries(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = "1d",
    adj: str = "raw",
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
    adj_columns: Optional[Sequence[str]] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    sort: bool = True,
) -> Tuple[str, pl.DataFrame]:
    """
    读取时序长表 DataFrame，支持静态 adj 直读与 raw + adj_factor 动态后复权。
    内置 OOM 内存预检（preflight_lazy_memory），大规模聚合可设 sort=False 跳过跨分区全局排序。
    """
    adj_norm = _normalize_adj_mode(adj)
    mr, resolved_tid, resolved_fmt = resolve_modality_table(
        "timeseries",
        table_id=table_id,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj_norm,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    attrs = _get_effective_attrs(mr, resolved_tid, resolved_fmt)
    is_dynamic_adj = adj_norm == "adj" and attrs.get("adj") != "adj"
    col_list = _normalize_columns(columns)

    # 在 sort 与 join_asof 之前对原始扫描层做轻量预检，避免 select(pl.len()) 触发双重排序/关联
    reader = dr.get_data_reader(data_dir=data_dir)
    lf_preflight = reader.scan_series(
        table_id=resolved_tid,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=None if not col_list else list(dict.fromkeys([*col_list, "symbol", "timestamp"])),
        format=resolved_fmt,
        sort=False,
    )
    preflight_lazy_memory(
        lf_preflight,
        operation=f"read_timeseries({resolved_tid})",
        sort=bool(sort or is_dynamic_adj),
    )

    lf = scan_timeseries(
        table_id=resolved_tid,
        market=market or attrs.get("market"),
        domain=domain,
        freq=freq,
        adj=adj_norm,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
        adj_columns=adj_columns,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        source=source,
        format=resolved_fmt,
        data_dir=data_dir,
        sort=sort,
    )
    return resolved_tid, lf.collect()


def scan_timeseries(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = "1d",
    adj: str = "raw",
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
    adj_columns: Optional[Sequence[str]] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    sort: bool = True,
) -> pl.LazyFrame:
    """
    惰性扫描时序长表 LazyFrame；动态后复权路径全程保持 LazyFrame 并下推列裁剪。
    若无需严格 (symbol, timestamp) 全局有序，可传 sort=False 避免跨分区排序开销。
    """
    adj_norm = _normalize_adj_mode(adj)
    col_list = _normalize_columns(columns)

    mr, resolved_tid, resolved_fmt = resolve_modality_table(
        "timeseries",
        table_id=table_id,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj_norm,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    reader = dr.get_data_reader(data_dir=data_dir)
    attrs = _get_effective_attrs(mr, resolved_tid, resolved_fmt)
    if adj_norm == "raw" or attrs.get("adj") == "adj":
        return reader.scan_series(
            table_id=resolved_tid,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=col_list,
            format=resolved_fmt,
            sort=sort,
        )

    mkt = attrs.get("market") or (market.strip().lower() if market else None)
    factor_tid = resolve_factor_table_id(
        mr,
        resolved_table_id=resolved_tid,
        market=mkt,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
    )

    lf_kline = reader.scan_series(
        table_id=resolved_tid,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=None,
        format=resolved_fmt,
        sort=False,
    )
    kline_schema = set(lf_kline.collect_schema().names())
    if not kline_schema:
        return lf_kline

    # 列裁剪下推：仅保留目标列 + 复权关联必需键 (symbol + 首选时间键)，避免加载冗余字符串列
    if col_list:
        time_key = next((k for k in ("timestamp", "datetime", "date") if k in kline_schema), None)
        needed_cols = list(dict.fromkeys([*col_list, "symbol", *([time_key] if time_key else [])]))
        valid_needed = [c for c in needed_cols if c in kline_schema]
        if valid_needed:
            lf_kline = lf_kline.select(valid_needed)

    # 严格防御：因子表在本地缺失或 0 行时显式抛错，严禁静默降级为未复权 raw
    factor_formats = mr.list_formats(factor_tid)
    if not factor_formats:
        raise FileNotFoundError(
            f"Adjustment factor table '{factor_tid}' not found on disk."
        )
    if mr.get_row_count(factor_tid) == 0:
        raise ValueError(
            f"Adjustment factor table '{factor_tid}' contains 0 rows."
        )

    kline_tz = mr.get_timezone(resolved_tid, format=resolved_fmt)
    factor_tz = mr.get_timezone(factor_tid, format="auto")
    if kline_tz != factor_tz:
        raise ValueError(
            f"Timezone mismatch between kline table '{resolved_tid}' ({kline_tz!r}) "
            f"and factor table '{factor_tid}' ({factor_tz!r})."
        )

    lf_factor = reader.scan_events(
        table_id=factor_tid,
        symbols=symbols,
        start_date=None,
        end_date=end_date,
        columns=None,
        format="auto",
        sort=False,
        tz=factor_tz,
    )
    factor_schema = set(lf_factor.collect_schema().names())
    if not factor_schema:
        raise FileNotFoundError(
            f"Adjustment factor table '{factor_tid}' schema could not be loaded."
        )
    f_time_key = next((k for k in ("timestamp", "datetime", "date") if k in factor_schema), None)
    f_needed = [c for c in ("symbol", f_time_key, "back_adj_factor") if c and c in factor_schema]
    if f_needed:
        lf_factor = lf_factor.select(f_needed)

    lf_adj = DataAdjuster.adjust_lazy(
        lf_kline=lf_kline,
        lf_factor=lf_factor,
        price_columns=adj_columns,
        preserve_order=False,
        sort=sort,
        tz=kline_tz,
    )
    if col_list:
        keep_cols = [c for c in col_list if c in kline_schema]
        lf_adj = lf_adj.select(keep_cols) if keep_cols else lf_adj.select([])
    return lf_adj


def _build_matrix_chunk(
    reader: dr.DataReader,
    *,
    resolved_tid: str,
    resolved_fmt: str,
    factor_tid: Optional[str],
    adj_columns: Optional[Sequence[str]],
    field_list: List[str],
    symbols: Optional[Union[str, List[str]]],
    start_date: Optional[str],
    end_date: Optional[str],
    dates: Optional[np.ndarray],
    dtype: Any,
    fill_value: float,
    order: Literal["C", "F"],
    preloaded_factors: Optional[AdjustmentFactors] = None,
) -> MatrixData:
    """读取单个矩阵切片并按需执行日频因子原地后复权（供 matrix_timeseries 与 iter_matrix_timeseries 共用）。"""
    m_raw = reader.read_matrix(
        table_id=resolved_tid,
        fields=field_list,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        dtype=dtype,
        fill_value=fill_value,
        order=order,
        format=resolved_fmt,
        dates=dates,
    )
    if factor_tid is None and preloaded_factors is None:
        return m_raw

    target_price_cols = adj_columns if adj_columns is not None else DataAdjuster.PRICE_COLUMNS
    if m_raw.shape[0] == 0 or not any(c in m_raw for c in target_price_cols):
        return m_raw

    if preloaded_factors is not None:
        factors = preloaded_factors.slice(dates=m_raw.dates, symbols=m_raw.symbols)
    else:
        factors = DataAdjuster.load_factors(
            dates=m_raw.dates,
            symbols=m_raw.symbols,
            factor_table_id=factor_tid,  # type: ignore[arg-type]
            dtype=dtype,
            order=order,
            reader=reader,
        )
    return factors.apply(
        m_raw,
        price_fields=target_price_cols,
        inplace=True,
    )


def _resolve_matrix_context(
    *,
    table_id: Optional[str],
    market: Optional[str],
    domain: Optional[str],
    freq: Optional[str],
    adj: str,
    factor_table_id: Optional[str],
    factor_source: Optional[str],
    source: Optional[str],
    format: str,
    data_dir: Optional[Union[str, Path]],
) -> Tuple[dr.DataReader, str, str, Optional[str]]:
    """一次性解析矩阵查询的存储表、格式与复权因子表 ID，避免分批迭代时重复探测元数据。"""
    adj_norm = _normalize_adj_mode(adj)
    mr, resolved_tid, resolved_fmt = resolve_modality_table(
        "timeseries",
        table_id=table_id,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj_norm,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    reader = dr.get_data_reader(data_dir=data_dir)
    attrs = _get_effective_attrs(mr, resolved_tid, resolved_fmt)
    if adj_norm == "raw" or attrs.get("adj") == "adj":
        return reader, resolved_tid, resolved_fmt, None

    mkt = attrs.get("market") or (market.strip().lower() if market else None)
    factor_tid = resolve_factor_table_id(
        mr,
        resolved_table_id=resolved_tid,
        market=mkt,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
    )
    kline_tz = mr.get_timezone(resolved_tid, format=resolved_fmt)
    factor_tz = mr.get_timezone(factor_tid, format="auto")
    if kline_tz != factor_tz:
        raise ValueError(
            f"Timezone mismatch between kline table '{resolved_tid}' ({kline_tz!r}) "
            f"and factor table '{factor_tid}' ({factor_tz!r})."
        )
    return reader, resolved_tid, resolved_fmt, factor_tid


def matrix_timeseries(
    fields: Union[str, Sequence[str]] = ("open", "high", "low", "close", "volume"),
    *,
    table_id: Optional[str] = None,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = "1d",
    adj: str = "raw",
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
    adj_columns: Optional[Sequence[str]] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    dtype: Any = np.float64,
    fill_value: float = float("nan"),
    order: Literal["C", "F"] = "C",
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> MatrixData:
    """
    提取时间×标的对齐矩阵 (MatrixData)，支持静态 adj 直读与日频因子原地乘法折算（无 join_asof 开销）。
    大规模数值计算建议传 dtype=np.float32 减半内存，并按计算方向选 order='C'（截面）或 'F'（单标的时序递推）。
    """
    field_list = [fields] if isinstance(fields, str) else list(dict.fromkeys(fields))
    reader, resolved_tid, resolved_fmt, factor_tid = _resolve_matrix_context(
        table_id=table_id,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    return _build_matrix_chunk(
        reader,
        resolved_tid=resolved_tid,
        resolved_fmt=resolved_fmt,
        factor_tid=factor_tid,
        adj_columns=adj_columns,
        field_list=field_list,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        dates=None,
        dtype=dtype,
        fill_value=fill_value,
        order=order,
    )


def iter_matrix_timeseries(
    fields: Union[str, Sequence[str]] = ("open", "high", "low", "close", "volume"),
    *,
    by: Literal["symbols", "dates"] = "symbols",
    batch_size: Optional[int] = None,
    step: Optional[int] = None,
    table_id: Optional[str] = None,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = "1d",
    adj: str = "raw",
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
    adj_columns: Optional[Sequence[str]] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    dtype: Any = np.float64,
    fill_value: float = float("nan"),
    order: Literal["C", "F"] = "C",
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> Iterator[MatrixData]:
    """
    流式分批提取时间×标的对齐矩阵生成器，用于 1m 等大规模数据的恒定内存批处理。

    - by='symbols'（默认 batch_size=512）：按标的切批并对齐到同一基准时间轴，适合三维卡尔曼滤波等单标的时间递推；
    - by='dates'（默认 batch_size=4096）：按时间步切批，跨频率保持单批内存近似恒定，支持 step 滑动重叠窗口。
    """
    if by not in ("symbols", "dates"):
        raise ValueError(f"Unsupported slice axis '{by}'. Only 'symbols' and 'dates' are supported.")

    actual_batch = batch_size if batch_size is not None else (512 if by == "symbols" else 4096)
    if actual_batch <= 0:
        raise ValueError(f"batch_size must be a positive integer, got {actual_batch}.")

    actual_step = step if step is not None else actual_batch
    if actual_step <= 0:
        raise ValueError(f"step must be a positive integer, got {actual_step}.")

    field_list = [fields] if isinstance(fields, str) else list(dict.fromkeys(fields))
    reader, resolved_tid, resolved_fmt, factor_tid = _resolve_matrix_context(
        table_id=table_id,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
        source=source,
        format=format,
        data_dir=data_dir,
    )

    # 仅扫描单列 timestamp 提取全局升序时间轴，保证所有批次时间坐标严格一致且几乎不占内存
    ts_df = (
        reader.scan_series(
            table_id=resolved_tid,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=["timestamp"],
            format=resolved_fmt,
            sort=False,
        )
        .unique()
        .sort("timestamp")
        .collect()
    )
    if ts_df.is_empty():
        return
    all_dates = ts_df["timestamp"].to_numpy().astype(np.int64, copy=False)

    if isinstance(symbols, str):
        all_symbols = [symbols]
    elif isinstance(symbols, list):
        all_symbols = sorted(dict.fromkeys(symbols))
    else:
        sym_df = (
            reader.scan_series(
                table_id=resolved_tid,
                symbols=None,
                start_date=start_date,
                end_date=end_date,
                columns=["symbol"],
                format=resolved_fmt,
                sort=False,
            )
            .unique()
            .sort("symbol")
            .collect()
        )
        all_symbols = sym_df["symbol"].to_list() if not sym_df.is_empty() else []

    if not all_symbols:
        return

    table_tz = reader._resolve_table_timezone(resolved_tid, resolved_fmt)

    # 迭代前一次性加载全局日频复权因子，避免 O(B) 批重复扫描因子表
    preloaded_factors: Optional[AdjustmentFactors] = None
    target_price_cols = adj_columns if adj_columns is not None else DataAdjuster.PRICE_COLUMNS
    if factor_tid is not None and any(c in field_list for c in target_price_cols):
        preloaded_factors = DataAdjuster.load_factors(
            dates=all_dates,
            symbols=all_symbols,
            factor_table_id=factor_tid,
            dtype=dtype,
            order=order,
            reader=reader,
        )

    if by == "symbols":
        for i in range(0, len(all_symbols), actual_step):
            batch_syms = all_symbols[i : i + actual_batch]
            yield _build_matrix_chunk(
                reader,
                resolved_tid=resolved_tid,
                resolved_fmt=resolved_fmt,
                factor_tid=None if preloaded_factors is not None else factor_tid,
                adj_columns=adj_columns,
                field_list=field_list,
                symbols=batch_syms,
                start_date=start_date,
                end_date=end_date,
                dates=all_dates,
                dtype=dtype,
                fill_value=fill_value,
                order=order,
                preloaded_factors=preloaded_factors,
            )
        return

    for i in range(0, len(all_dates), actual_step):
        batch_dates = all_dates[i : i + actual_batch]
        batch_start = ts_to_str(int(batch_dates[0]), display_tz=table_tz)
        batch_end = ts_to_str(int(batch_dates[-1]), display_tz=table_tz)
        yield _build_matrix_chunk(
            reader,
            resolved_tid=resolved_tid,
            resolved_fmt=resolved_fmt,
            factor_tid=None if preloaded_factors is not None else factor_tid,
            adj_columns=adj_columns,
            field_list=field_list,
            symbols=all_symbols,
            start_date=batch_start,
            end_date=batch_end,
            dates=batch_dates,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            preloaded_factors=preloaded_factors,
        )


def read_events(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> Tuple[str, pl.DataFrame]:
    """读取离散事件流 DataFrame。"""
    _, resolved_tid, resolved_fmt = resolve_modality_table(
        "events",
        table_id=table_id,
        market=market,
        domain=domain,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    df = dr.get_data_reader(data_dir=data_dir).read_events(
        table_id=resolved_tid,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=_normalize_columns(columns),
        format=resolved_fmt,
    )
    return resolved_tid, df


def scan_events(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> pl.LazyFrame:
    """惰性扫描离散事件流 LazyFrame。"""
    _, resolved_tid, resolved_fmt = resolve_modality_table(
        "events",
        table_id=table_id,
        market=market,
        domain=domain,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    return dr.get_data_reader(data_dir=data_dir).scan_events(
        table_id=resolved_tid,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=_normalize_columns(columns),
        format=resolved_fmt,
    )


def matrix_events(
    fields: Union[str, List[str]],
    dates: np.ndarray,
    symbols: List[str],
    *,
    table_id: Optional[str] = None,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    align_by: Literal["exact", "day"] = "day",
    ffill: bool = True,
    fill_value: float = float("nan"),
    dtype: Any = np.float64,
    order: Literal["C", "F"] = "C",
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> MatrixData:
    """将稀疏事件表对齐到目标 (dates, symbols) 网格。"""
    _, resolved_tid, resolved_fmt = resolve_modality_table(
        "events",
        table_id=table_id,
        market=market,
        domain=domain,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    return dr.get_data_reader(data_dir=data_dir).read_events_as_matrix(
        table_id=resolved_tid,
        fields=fields,
        dates=dates,
        symbols=symbols,
        align_by=align_by,
        ffill=ffill,
        fill_value=fill_value,
        dtype=dtype,
        order=order,
        format=resolved_fmt,
    )


def read_fields(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> Tuple[str, pl.DataFrame]:
    """读取无时间轴静态/截面映射 DataFrame。"""
    _, resolved_tid, resolved_fmt = resolve_modality_table(
        "fields",
        table_id=table_id,
        market=market,
        domain=domain,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    df = dr.get_data_reader(data_dir=data_dir).read_fields(
        table_id=resolved_tid,
        symbols=symbols,
        columns=_normalize_columns(columns),
        format=resolved_fmt,
    )
    return resolved_tid, df


def scan_fields(
    table_id: Optional[str] = None,
    *,
    market: Optional[str] = None,
    domain: Optional[str] = None,
    symbols: Optional[Union[str, List[str]]] = None,
    columns: Optional[Union[str, Sequence[str]]] = None,
    source: Optional[str] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> pl.LazyFrame:
    """惰性扫描无时间轴静态/截面映射 LazyFrame。"""
    _, resolved_tid, resolved_fmt = resolve_modality_table(
        "fields",
        table_id=table_id,
        market=market,
        domain=domain,
        source=source,
        format=format,
        data_dir=data_dir,
    )
    return dr.get_data_reader(data_dir=data_dir).scan_fields(
        table_id=resolved_tid,
        symbols=symbols,
        columns=_normalize_columns(columns),
        format=resolved_fmt,
    )
