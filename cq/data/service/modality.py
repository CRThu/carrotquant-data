"""
cq/data/service/modality.py

三模态数据查询与复权共享内核 (SSOT)：
同时服务于 Python SDK (cq.data.timeseries / events / fields) 与 REST API。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, List, Literal, Optional, Sequence, Tuple, Union

import numpy as np
import polars as pl

from cq.data.config import settings
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service import data_reader as dr
from cq.data.service.data_adjuster import DataAdjuster
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.models import MatrixData
from cq.data.storage.metadata import load_metadata, resolve_table_root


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
                root_dir = resolve_table_root(settings.data_dir, mount_dirs, tid, fmt_cand)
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

    if expected_category == "timeseries" and adj and len(filtered) > 1:
        if adj == "adj":
            static_adj = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "adj"]
            raw_tables = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "raw"]
            filtered = static_adj or raw_tables or filtered
        elif adj == "raw":
            raw_tables = [tid for tid in filtered if _get_effective_attrs(mr, tid, format).get("adj") == "raw"]
            if raw_tables:
                filtered = raw_tables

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
) -> Tuple[str, pl.DataFrame]:
    """读取时序 DataFrame，支持静态 adj 直读与 raw + adj_factor 动态后复权。"""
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
        df = reader.read_series(
            table_id=resolved_tid,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=col_list,
            format=resolved_fmt,
        )
        return resolved_tid, df

    mkt = attrs.get("market") or (market.strip().lower() if market else None)
    factor_tid = resolve_factor_table_id(
        mr,
        resolved_table_id=resolved_tid,
        market=mkt,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
    )
    df_kline = reader.read_series(
        table_id=resolved_tid,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=None,
        format=resolved_fmt,
    )
    if not df_kline.is_empty():
        df_factor = reader.read_events(
            table_id=factor_tid,
            symbols=symbols,
            start_date=None,
            end_date=end_date,
            columns=None,
            format="auto",
        )
        df_kline = DataAdjuster.adjust(
            df_kline=df_kline,
            df_factor=df_factor,
            price_columns=adj_columns,
        )

    if col_list:
        keep_cols = [c for c in col_list if c in df_kline.columns]
        df_kline = df_kline.select(keep_cols) if keep_cols else df_kline.select([])
    return resolved_tid, df_kline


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
) -> pl.LazyFrame:
    """惰性扫描时序数据；若需要动态后复权则自动关联因子表并返回 LazyFrame。"""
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
    attrs = _get_effective_attrs(mr, resolved_tid, resolved_fmt)
    if adj_norm == "raw" or attrs.get("adj") == "adj":
        return dr.get_data_reader(data_dir=data_dir).scan_series(
            table_id=resolved_tid,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=col_list,
            format=resolved_fmt,
        )

    _, df_adj = read_timeseries(
        table_id=resolved_tid,
        adj="adj",
        factor_table_id=factor_table_id,
        factor_source=factor_source,
        adj_columns=adj_columns,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=col_list,
        format=resolved_fmt,
        data_dir=data_dir,
    )
    return df_adj.lazy()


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
    """提取时序对齐矩阵 (MatrixData)，支持静态 adj 直读与日频因子动态原地折算。"""
    adj_norm = _normalize_adj_mode(adj)
    field_list = [fields] if isinstance(fields, str) else list(fields)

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
        return reader.read_matrix(
            table_id=resolved_tid,
            fields=field_list,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            format=resolved_fmt,
        )

    mkt = attrs.get("market") or (market.strip().lower() if market else None)
    factor_tid = resolve_factor_table_id(
        mr,
        resolved_table_id=resolved_tid,
        market=mkt,
        factor_table_id=factor_table_id,
        factor_source=factor_source,
    )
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
    )
    target_price_cols = adj_columns if adj_columns is not None else DataAdjuster.PRICE_COLUMNS
    if m_raw.shape[0] == 0 or not any(c in m_raw for c in target_price_cols):
        return m_raw

    factors = DataAdjuster.load_factors(
        dates=m_raw.dates,
        symbols=m_raw.symbols,
        factor_table_id=factor_tid,
        dtype=dtype,
        order=order,
        reader=reader,
    )
    return factors.apply(
        m_raw,
        price_fields=target_price_cols,
        inplace=True,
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
