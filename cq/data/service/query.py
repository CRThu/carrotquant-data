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
from cq.data.service import reader as dr
from cq.data.service.adjuster import AdjustmentFactors, DataAdjuster
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.models import MatrixData
from cq.data.storage.metadata import resolve_table_dir
from cq.data.utils.memory import preflight_lazy_memory
from cq.data.utils.time_utils import ts_to_str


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
    metadata_reader: Optional[MetadataReader] = None,
    require_unique: bool = False,
) -> Tuple[MetadataReader, str, str]:
    """
    解析并校验目标表是否符合指定物理模态 ('timeseries' | 'events' | 'fields')。
    支持显式 table_id 或语义寻址 (market + domain)；require_unique=True 时多候选显式报错。
    """
    mr = metadata_reader if metadata_reader is not None else MetadataReader(data_dir=data_dir)

    if table_id:
        resolved_fmt = mr.determine_format(table_id, format)
        root_dir = mr._resolve_root(table_id, resolved_fmt)
        if not resolve_table_dir(root_dir, table_id, resolved_fmt).exists():
            raise FileNotFoundError(
                f"Table '{table_id}' (format='{resolved_fmt}') not found on disk."
            )
        actual_cat = mr.get_table_category(table_id, resolved_fmt)
        if actual_cat != expected_category:
            raise ValueError(
                f"Table '{table_id}' belongs to category '{actual_cat}', expected '{expected_category}'."
            )
        return mr, table_id, resolved_fmt

    if not market or not domain:
        raise ValueError("Either 'table_id' or both 'market' and 'domain' must be provided.")

    mkt = market.strip().lower()
    dom = domain.strip().lower()
    candidates = sorted(mr.find_tables(format=format, market=mkt, domain=dom))
    if not candidates:
        missing_attrs = mr.find_tables_missing_attrs(format=format)
        hint = (
            f"（注意：本地以下表的 metadata.json 缺失 'attrs' 字段，无法参与语义寻址: {missing_attrs}。"
            "若目标为其中之一，请补齐 metadata.json['attrs'] 或改用物理 table_id 直读。）"
            if missing_attrs
            else ""
        )
        raise FileNotFoundError(f"No table matching market='{mkt}', domain='{dom}'{hint}")

    cat_matched = [
        tid
        for tid in candidates
        if mr.get_table_category(tid, mr.determine_format(tid, format)) == expected_category
    ]
    if not cat_matched:
        raise ValueError(
            f"Tables for market='{mkt}', domain='{dom}' do not belong to category '{expected_category}'."
        )

    filtered = cat_matched
    if source:
        filtered = mr.filter_tables_by_source(filtered, source.strip(), format=format)
        if not filtered:
            raise FileNotFoundError(
                f"No table matching market='{mkt}', domain='{dom}', source='{source}'"
            )

    if expected_category == "timeseries" and freq:
        freq_matched = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("freq") == freq]
        if not freq_matched:
            raise FileNotFoundError(
                f"No timeseries table matching market='{mkt}', domain='{dom}', freq='{freq}'"
            )
        filtered = freq_matched

    if expected_category == "timeseries" and adj:
        if adj == "adj" and len(filtered) > 1:
            static_adj = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("adj") == "adj"]
            raw_tables = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("adj") == "raw"]
            adj_matched = static_adj or raw_tables
            if not adj_matched:
                raise FileNotFoundError(
                    f"No timeseries table with attrs['adj'] in ('adj', 'raw') matching market='{mkt}', domain='{dom}', freq='{freq}'"
                )
            filtered = adj_matched
        elif adj == "raw":
            raw_tables = [tid for tid in filtered if mr.get_attrs(tid, format=format).get("adj") == "raw"]
            if not raw_tables:
                raise FileNotFoundError(
                    f"No raw timeseries table matching market='{mkt}', domain='{dom}', freq='{freq}'"
                )
            filtered = raw_tables

    if require_unique and len(filtered) > 1:
        extra_dims = "".join(
            f", {k}={v!r}"
            for k, v in (("freq", freq), ("adj", adj), ("source", source))
            if v
        )
        raise ValueError(
            f"Ambiguous {expected_category} tables for market='{mkt}', domain='{dom}'"
            f"{extra_dims}: {sorted(filtered)}. "
            "Please specify table_id or source explicitly."
        )

    resolved_tid = sorted(filtered)[0]
    resolved_fmt = mr.determine_format(resolved_tid, format)
    return mr, resolved_tid, resolved_fmt


def resolve_factor_table_id(
    mr: MetadataReader,
    *,
    resolved_table_id: str,
    market: Optional[str],
    factor_table_id: Optional[str] = None,
    factor_source: Optional[str] = None,
) -> str:
    """解析用于动态后复权的唯一 events 复权因子表（统一复用 resolve_modality_table，拒绝静默选表）。"""
    if factor_table_id:
        _, resolved_tid, _ = resolve_modality_table(
            "events",
            table_id=factor_table_id,
            format="auto",
            metadata_reader=mr,
        )
        return resolved_tid

    if not market:
        raise ValueError(
            f"Adjustment mode 'adj' is not supported for table '{resolved_table_id}' (missing market metadata)."
        )

    try:
        _, resolved_tid, _ = resolve_modality_table(
            "events",
            market=market,
            domain="adj_factor",
            source=factor_source.strip() if factor_source else None,
            format="auto",
            metadata_reader=mr,
            require_unique=True,
        )
    except FileNotFoundError as exc:
        src_hint = f", factor_source={factor_source!r}" if factor_source else ""
        raise ValueError(
            f"Adjustment mode 'adj' is not supported for market '{market}'{src_hint} "
            f"(no adj_factor table available): {exc}"
        ) from exc
    return resolved_tid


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
    attrs = mr.get_attrs(resolved_tid, format=resolved_fmt)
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
    attrs = mr.get_attrs(resolved_tid, format=resolved_fmt)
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

    mkt = attrs.get("market")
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

    # 列裁剪下推：仅保留目标列 + 复权关联必需键 (symbol + timestamp SSOT)，避免加载冗余字符串列
    if col_list:
        time_key = "timestamp" if "timestamp" in kline_schema else None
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
    f_needed = [c for c in ("symbol", "timestamp", "back_adj_factor") if c in factor_schema]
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
    attrs = mr.get_attrs(resolved_tid, format=resolved_fmt)
    if adj_norm == "raw" or attrs.get("adj") == "adj":
        return reader, resolved_tid, resolved_fmt, None

    mkt = attrs.get("market")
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
    dr.validate_matrix_fill_value(dtype, fill_value)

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

    dr.validate_matrix_fill_value(dtype, fill_value)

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

    if symbols is None:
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
    elif isinstance(symbols, str):
        all_symbols = [symbols]
    elif isinstance(symbols, (list, tuple)):
        all_symbols = list(dict.fromkeys(symbols))
    else:
        raise TypeError(
            f"symbols must be str, list, tuple, or None, got {type(symbols).__name__}."
        )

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
