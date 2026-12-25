"""
cq/data/entrypoints/python_api.py

Python SDK API 接入面模块。
为 Python 量化脚本与交互环境提供干净、专一、直观的高阶函数调用。
"""

from typing import Any, Callable, Dict, Iterator, List, Literal, Optional, Sequence, Tuple, Union
from pathlib import Path
import numpy as np
import polars as pl

from cq.data.service import reader as dr
from cq.data.service import query
from cq.data.service.models import MatrixData
from cq.data.service.adjuster import AdjustmentFactors, DataAdjuster
from cq.data.service import metadata_reader as mr
from cq.data.config import settings
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.writer import DataWriter
from cq.data.provider.provider_manager import ProviderManager



def read(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto"
) -> pl.DataFrame:
    """
    统一物理表长表读取入口（按 table_id 元数据自动路由到 timeseries / events / fields）。

    返回窄/长表形态的 ``pl.DataFrame``（每行一条记录，保留磁盘原始列类型）。
    大表查询务必通过 ``symbols`` / ``start_date`` / ``end_date`` / ``columns`` 缩减扫描范围；
    若需先做表达式聚合或流式降维，请优先使用 ``scan()``；若需对齐的 ``时间×标的`` 纯数值二维矩阵，请使用 ``timeseries.matrix()``。

    Args:
        table_id: 数据集 ID（例如 ``'ashare.kline.1d.raw.baostock'`` 或自定义表名）。
        symbols: 标的代码或代码列表；为 ``None`` 时读取全市场。
        start_date: 起始日期（``'YYYY-MM-DD'``，仅对含时间轴的表生效）。
        end_date: 结束日期（``'YYYY-MM-DD'``，仅对含时间轴的表生效）。
        columns: 列裁剪清单（如 ``['symbol', 'timestamp', 'close']``）；强烈建议仅选所需列以降低内存占用。
        format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``），默认优先 Parquet。

    Returns:
        pl.DataFrame: 长表数据；按 ``(symbol, timestamp)`` 有序（fields 表按静态结构返回）。
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    reader = dr.get_data_reader()
    actual_fmt = reader._determine_format(table_id, format)
    category = reader._get_table_category(table_id, actual_fmt)

    if category == "fields":
        return dr.read_fields(
            table_id=table_id,
            symbols=symbols,
            columns=columns,
            format=format,
        )
    if category == "events":
        return dr.read_events(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
        )
    return dr.read_series(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
    )


def scan(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    sort: bool = True,
) -> pl.LazyFrame:
    """
    统一惰性扫描入口（按 table_id 自动路由，返回未物化的 ``pl.LazyFrame`` 长表）。

    支持在 ``.collect()`` 前链式拼接 ``.filter()``、``.with_columns()``、``.group_by()`` 与 ``.cast(pl.Float32)``，
    由 Polars 查询优化器下推谓词和列裁剪，是大规模数据降维聚合的首选入口。

    Args:
        table_id: 数据集 ID（例如 ``'ashare.kline.1m.raw.tdx'``）。
        symbols: 标的代码或代码列表。
        start_date: 起始日期（``'YYYY-MM-DD'``）。
        end_date: 结束日期（``'YYYY-MM-DD'``）。
        columns: 列裁剪清单；仅读取后续计算所需的列。
        format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
        sort: 是否按 ``(symbol, timestamp)`` 做全局排序（默认 ``True``）。
            仅做按日截面聚合或无需严格有序时设为 ``False``，可跳过跨分区全局排序并大幅降低峰值内存。

    Returns:
        pl.LazyFrame: 未物化的惰性长表。
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    reader = dr.get_data_reader()
    actual_fmt = reader._determine_format(table_id, format)
    category = reader._get_table_category(table_id, actual_fmt)

    if category == "fields":
        return dr.scan_fields(
            table_id=table_id,
            symbols=symbols,
            columns=columns,
            format=format,
        )
    if category == "events":
        return dr.scan_events(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
            sort=sort,
        )
    return dr.scan_series(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
        sort=sort,
    )


class _TimeseriesSDK:
    """时序模态 Python SDK 入口 (cq.data.timeseries)。"""

    def read(
        self,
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
    ) -> pl.DataFrame:
        """
        读取时序长表 ``pl.DataFrame``，支持语义寻址与动态后复权。

        Args:
            table_id: 显式数据表 ID；未传时按 ``(market, domain, freq, adj, source)`` 语义解析。
            market: 市场标识（如 ``'ashare'`` / ``'aetf'`` / ``'aindex'``）。
            domain: 数据域（如 ``'kline'``）。
            freq: 频率（如 ``'1d'`` / ``'5m'`` / ``'1m'``）。
            adj: 复权模式，``'raw'`` 为原始价格，``'adj'`` 为后复权。
                若目标源无静态复权表，会额外扫描复权因子表并执行 ``join_asof`` 动态折算（大图高频下开销明显高于 ``matrix(..., adj='adj')``）。
            factor_table_id: 可选，显式指定复权因子 ``events`` 表 ID。
            factor_source: 可选，显式指定复权因子数据源（如 ``'baostock'``）。
            adj_columns: 可选，自定义待复权价格列名；默认覆盖 ``open/high/low/close/preclose``。
            symbols: 标的代码或代码列表。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            columns: 列裁剪清单；强烈建议只取必要列。
            source: 可选，指定数据源（如 ``'baostock'`` / ``'tdx'``）。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。
            sort: 是否按 ``(symbol, timestamp)`` 全局排序（默认 ``True``）；无需有序时设为 ``False`` 可避免排序内存峰值。

        Returns:
            pl.DataFrame: 时序长表数据。
        """
        _, df = query.read_timeseries(
            table_id=table_id,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            factor_table_id=factor_table_id,
            factor_source=factor_source,
            adj_columns=adj_columns,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
            sort=sort,
        )
        return df

    def scan(
        self,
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
        惰性扫描时序长表 ``pl.LazyFrame``，支持列裁剪下推与真惰性动态后复权。

        适合先在 Polars Lazy 引擎中完成过滤、派生列、``.cast(pl.Float32)`` 或按日降维聚合再 ``.collect()``。

        Args:
            table_id: 显式数据表 ID；未传时按语义参数解析。
            market: 市场标识（如 ``'ashare'``）。
            domain: 数据域（如 ``'kline'``）。
            freq: 频率（如 ``'1d'`` / ``'1m'``）。
            adj: 复权模式（``'raw'`` | ``'adj'``）；动态后复权会在扫描流水线中关联复权因子表并做 ``join_asof`` 折算。
            factor_table_id: 可选，显式指定复权因子表 ID。
            factor_source: 可选，显式指定复权因子数据源。
            adj_columns: 可选，自定义待复权价格列名。
            symbols: 标的代码或代码列表。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            columns: 列裁剪清单（已下推至动态复权前后，不会读取未请求的冗余列）。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。
            sort: 是否按 ``(symbol, timestamp)`` 排序（默认 ``True``）；截面或聚合前可设为 ``False`` 跳过全局排序。

        Returns:
            pl.LazyFrame: 未物化的时序惰性长表。
        """
        return query.scan_timeseries(
            table_id=table_id,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            factor_table_id=factor_table_id,
            factor_source=factor_source,
            adj_columns=adj_columns,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
            sort=sort,
        )

    def matrix(
        self,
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
        提取时间×标的对齐的二维数值矩阵容器（``MatrixData``），支持原地动态后复权。

        每个请求字段对应一张独立的 ``(T_dates, N_symbols)`` NumPy 二维数组（可通过 ``mat['close']`` 访问），
        跳过全局排序与中间 pivot 宽表，适合卡尔曼滤波、协方差/PCA、Numba/向量化回测等纯数值密集计算。

        Args:
            fields: 要提取的数值字段名或列表，默认 ``('open', 'high', 'low', 'close', 'volume')``。
            table_id: 显式数据表 ID；未传时按语义参数解析。
            market: 市场标识（如 ``'ashare'``）。
            domain: 数据域（如 ``'kline'``）。
            freq: 频率（如 ``'1d'`` / ``'1m'``）。
            adj: 复权模式（``'raw'`` | ``'adj'``）；动态复权直接在目标矩阵上原地乘法折算，无 ``join_asof`` 开销。
            factor_table_id: 可选，显式指定复权因子表 ID。
            factor_source: 可选，显式指定复权因子数据源。
            adj_columns: 可选，自定义待复权价格列名。
            symbols: 标的代码或代码列表（传入列表时按输入顺序保序去重；未传时按字典序返回）。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            dtype: 目标数组元素类型（默认 ``np.float64``）；大规模计算推荐传入 ``np.float32`` 直接减半内存。
            fill_value: 缺失或停牌位置的填充值（默认 ``NaN``）。
            order: NumPy 内存连续布局：
                ``'C'``（行优先，默认）使同一时刻的全市场截面连续，适合横截面算子；
                ``'F'``（列优先）使同一只股票的完整时间序列连续，适合单标的时间递推（如卡尔曼滤波、EMA）。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            MatrixData: 包含对齐的 ``dates``、``symbols`` 与 ``arrays[field]`` 的矩阵容器。
        """
        return query.matrix_timeseries(
            fields=fields,
            table_id=table_id,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            factor_table_id=factor_table_id,
            factor_source=factor_source,
            adj_columns=adj_columns,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            source=source,
            format=format,
            data_dir=data_dir,
        )

    def iter_matrix(
        self,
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
        流式分批提取时间×标的对齐矩阵生成器（``Iterator[MatrixData]``），用于 1m 等大规模数据的恒定内存批处理。

        每次迭代仅物化当前批次的 ``MatrixData``，处理完毕进入下一轮循环后立即释放内存。

        Args:
            fields: 要提取的数值字段名或列表，默认 ``('open', 'high', 'low', 'close', 'volume')``。
            by: 切分轴：
                ``'symbols'``（默认）沿标的列轴切分，所有批次自动对齐到同一全局 ``dates`` 时间轴，适合三维卡尔曼滤波等单标的时间递推；
                ``'dates'`` 沿时间步行轴切分，跨不同频率保持单批矩阵内存近似恒定，适合截面计算与接力递推。
            batch_size: 每批大小（正整数）；默认 ``None`` 时按确定性常量取值（``by='symbols'`` 取 ``512`` 只标的，``by='dates'`` 取 ``4096`` 个时间步）。
            step: 滑动步长（正整数）；默认 ``None`` 时等于 ``batch_size``（互不重叠分批）。
                传入 ``step < batch_size`` 可产生重叠滑动窗口（如 ``by='dates', batch_size=4096, step=2048``）。
            table_id: 显式数据表 ID；未传时按语义参数解析。
            market: 市场标识（如 ``'ashare'``）。
            domain: 数据域（如 ``'kline'``）。
            freq: 频率（如 ``'1d'`` / ``'1m'``）。
            adj: 复权模式（``'raw'`` | ``'adj'``）。
            factor_table_id: 可选，显式指定复权因子表 ID。
            factor_source: 可选，显式指定复权因子数据源。
            adj_columns: 可选，自定义待复权价格列名。
            symbols: 标的代码或代码列表（传入列表时按输入顺序保序去重；未传时按字典序返回）。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            dtype: 目标数组元素类型（默认 ``np.float64``；大规模计算推荐传入 ``np.float32``）。
            fill_value: 缺失或停牌位置填充值（默认 ``NaN``）。
            order: NumPy 内存布局，``'C'`` 行优先（截面连续）或 ``'F'`` 列优先（单标的时间序列连续）。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Yields:
            MatrixData: 当前批次对齐后的二维数值矩阵容器。
        """
        return query.iter_matrix_timeseries(
            fields=fields,
            by=by,
            batch_size=batch_size,
            step=step,
            table_id=table_id,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj,
            factor_table_id=factor_table_id,
            factor_source=factor_source,
            adj_columns=adj_columns,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            source=source,
            format=format,
            data_dir=data_dir,
        )


class _EventsSDK:
    """离散事件流模态 Python SDK 入口 (cq.data.events)。"""

    def read(
        self,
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
    ) -> pl.DataFrame:
        """
        读取离散事件流长表 ``pl.DataFrame``（如复权因子 ``adj_factor``、龙虎榜等）。

        Args:
            table_id: 显式数据表 ID；未传时按 ``(market, domain, source)`` 解析。
            market: 市场标识（如 ``'ashare'``）。
            domain: 事件域（如 ``'adj_factor'`` / ``'dragon_tiger'``）。
            symbols: 标的代码或代码列表。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            columns: 列裁剪清单。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            pl.DataFrame: 离散事件长表。
        """
        _, df = query.read_events(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
        )
        return df

    def scan(
        self,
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
        """
        惰性扫描离散事件流 ``pl.LazyFrame``。

        Args:
            table_id: 显式数据表 ID；未传时按 ``(market, domain, source)`` 解析。
            market: 市场标识。
            domain: 事件域。
            symbols: 标的代码或代码列表。
            start_date: 起始日期（``'YYYY-MM-DD'``）。
            end_date: 结束日期（``'YYYY-MM-DD'``）。
            columns: 列裁剪清单。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            pl.LazyFrame: 未物化的离散事件惰性长表。
        """
        return query.scan_events(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
        )

    def matrix(
        self,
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
        """
        将稀疏事件表对齐投影到目标 ``(dates, symbols)`` 二维数值网格（``MatrixData``）。

        Args:
            fields: 要投影的数值字段名或列表（如 ``'back_adj_factor'``）。
            dates: 目标时间坐标轴（通常直接传入 ``mat.dates``）。
            symbols: 目标标的坐标轴（通常直接传入 ``mat.symbols``）。
            table_id: 显式数据表 ID；未传时按语义参数解析。
            market: 市场标识。
            domain: 事件域。
            align_by: 时间对齐方式；``'day'`` 按自然日对齐（适合分钟线对齐日频事件），``'exact'`` 按精确时间戳对齐。
            ffill: 事件发生后是否向后前向填充至下一次事件（默认 ``True``）。
            fill_value: 首个事件之前或无事件标的的默认填充值（默认 ``NaN``）。
            dtype: 目标数组元素类型（默认 ``np.float64``，可选 ``np.float32``）。
            order: NumPy 内存布局，``'C'`` 行优先（时间截面连续）或 ``'F'`` 列优先（单标的时间序列连续）。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            MatrixData: 与目标 ``(dates, symbols)`` 严格对齐的事件矩阵。
        """
        return query.matrix_events(
            fields=fields,
            dates=dates,
            symbols=symbols,
            table_id=table_id,
            market=market,
            domain=domain,
            align_by=align_by,
            ffill=ffill,
            fill_value=fill_value,
            dtype=dtype,
            order=order,
            source=source,
            format=format,
            data_dir=data_dir,
        )


class _FieldsSDK:
    """静态/截面映射模态 Python SDK 入口 (cq.data.fields，无时间轴与复权)。"""

    def read(
        self,
        table_id: Optional[str] = None,
        *,
        market: Optional[str] = None,
        domain: Optional[str] = None,
        symbols: Optional[Union[str, List[str]]] = None,
        columns: Optional[Union[str, Sequence[str]]] = None,
        source: Optional[str] = None,
        format: str = "auto",
        data_dir: Optional[Union[str, Path]] = None,
    ) -> pl.DataFrame:
        """
        读取无时间轴静态/截面映射表 ``pl.DataFrame``（如概念板块 ``concept``、行业 ``industry``）。

        Args:
            table_id: 显式数据表 ID；未传时按 ``(market, domain, source)`` 解析。
            market: 市场标识。
            domain: 数据域（如 ``'concept'`` / ``'industry'``）。
            symbols: 标的代码或代码列表。
            columns: 列裁剪清单。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            pl.DataFrame: 静态截面映射长表。
        """
        _, df = query.read_fields(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=symbols,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
        )
        return df

    def scan(
        self,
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
        """
        惰性扫描无时间轴静态/截面映射表 ``pl.LazyFrame``。

        Args:
            table_id: 显式数据表 ID；未传时按 ``(market, domain, source)`` 解析。
            market: 市场标识。
            domain: 数据域。
            symbols: 标的代码或代码列表。
            columns: 列裁剪清单。
            source: 可选，数据源名称。
            format: 存储格式（``'auto'`` / ``'parquet'`` / ``'csv'``）。
            data_dir: 可选，覆盖默认数据根目录。

        Returns:
            pl.LazyFrame: 未物化的静态截面惰性表。
        """
        return query.scan_fields(
            table_id=table_id,
            market=market,
            domain=domain,
            symbols=symbols,
            columns=columns,
            source=source,
            format=format,
            data_dir=data_dir,
        )


timeseries = _TimeseriesSDK()
events = _EventsSDK()
fields = _FieldsSDK()


def write(
    table_id: str,
    df: pl.DataFrame,
    category: str = "timeseries",
    formats: Union[List[str], str] = "parquet",
    mode: str = "append",
    sort_keys: Optional[List[str]] = None,
    partition: Optional[str] = None,
    data_dir: Optional[Union[str, Path]] = None,
    attrs: Optional[Dict[str, Any]] = None,
    tz: Optional[str] = None,
) -> Dict[str, Any]:
    """
    统一数据写入与导入入口。
    将外部 DataFrame 写入本地物理存储 (Parquet / CSV) 并自动生成/更新 metadata.json。

    Args:
        table_id: 数据表 ID (如 'my_factor' 或 'crypto.kline.1d.binance')
        df: 要写入的 Polars DataFrame
        category: 数据集类别 ('timeseries'、'events' 或 'fields')，默认为 'timeseries'
        formats: 存储格式 ('parquet', 'csv' 或 ['parquet', 'csv'])
        mode: 写入模式 ('append' 或 'overwrite')
        sort_keys: 事件表排序字段列表
        partition: 分区策略 ('year', 'month', 'auto')
        data_dir: 自定义存储根目录 (可选)
        attrs: 附加元数据字段 (可选)
        tz: 显式指定表级市场 IANA 时区 (如 'Asia/Shanghai'、'America/New_York')，可选

    Returns:
        Dict[str, Any]: 包含 table_id, category, formats, rows_written 等信息的字典
    """
    writer = DataWriter(data_dir=data_dir)
    return writer.write(
        table_id=table_id,
        df=df,
        category=category,
        formats=formats,
        mode=mode,
        sort_keys=sort_keys,
        partition=partition,
        attrs=attrs,
        tz=tz,
    )


def register_provider(
    source: str,
    provider: Optional[Any] = None,
    *,
    name: str = "",
    description: str = "",
    desc: str = "",
    tables: Optional[Any] = None,
    timezone: Optional[str] = None,
) -> Union[Any, Callable]:
    """
    注册自定义数据源 Provider 驱动 (支持普通函数调用与类装饰器两种模式，支持声明数据源描述、默认时区与 tables 清单)。
    """
    return ProviderManager.register_provider(
        source=source,
        provider=provider,
        name=name,
        description=description,
        desc=desc,
        tables=tables,
        timezone=timezone,
    )


def register_table(
    table: str,
    *,
    category: str = "timeseries",
    sort_keys: Optional[List[str]] = None,
    timezone: Optional[str] = None,
    name: str = "",
    description: str = "",
    desc: str = "",
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = None,
    adj: Optional[str] = None,
    attrs: Optional[Dict[str, Any]] = None,
    **extra_attrs: Any,
) -> Callable:
    """
    类装饰器：为离线 Provider 声明单张支持的数据表（配合 @register_provider 使用）。
    """
    from cq.data.provider.provider_manager import register_table as _register_table

    return _register_table(
        table=table,
        category=category,
        sort_keys=sort_keys,
        timezone=timezone,
        name=name,
        description=description,
        desc=desc,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj,
        attrs=attrs,
        **extra_attrs,
    )




def list_sources() -> List[str]:
    """
    列出当前系统中所有已注册/可用数据源驱动标识符清单。
    自动加载全部内置数据源（缺失 providers 可选依赖时抛出明确 ImportError）。

    Returns:
        List[str]: 数据源标识符列表，例如 ['baostock', 'eastmoney', 'tdx', 'stockdb', ...]
    """
    ProviderManager.ensure_builtin_providers()
    return ProviderManager.get_all_sources()


def list_tables(format: str = "auto") -> List[Dict[str, str]]:
    """
    列出本地已存在的所有数据表清单及分类信息 (平铺对象列表)

    Returns:
        List[Dict[str, str]]: [{'table_id': '...', 'category': 'timeseries'|'events'|'fields'}, ...]
    """
    series_tables = mr.list_series_tables(format=format)
    event_tables = mr.list_event_tables(format=format)
    field_tables = mr.list_field_tables(format=format)

    tables = [{"table_id": tid, "category": "timeseries"} for tid in series_tables]
    tables.extend([{"table_id": tid, "category": "events"} for tid in event_tables])
    tables.extend([{"table_id": tid, "category": "fields"} for tid in field_tables])
    return tables


def list_formats(table_id: str) -> List[str]:
    """获取指定表在本地存在的所有存储格式"""
    return mr.list_formats(table_id=table_id)


def list_symbols(table_id: str, format: str = "auto") -> List[str]:
    """获取指定表在本地已存储的所有 symbol 股票/指数代码列表"""
    return mr.list_symbols(table_id=table_id, format=format)


def get_time_range(table_id: str, format: str = "auto") -> Tuple[str, str]:
    """获取指定表的全局起止 ISO 时间字符串 tuple (start_datetime, end_datetime)"""
    return mr.get_time_range(table_id=table_id, format=format)


def get_schema(table_id: str, format: str = "auto") -> Dict[str, str]:
    """获取指定表在元数据中的字段 Schema 映射字典 (列名 -> 类型名)"""
    return mr.get_schema(table_id=table_id, format=format)


def get_row_count(table_id: str, format: str = "auto") -> int:
    """获取指定表在物理存储中的总记录行数/条目数"""
    return mr.get_row_count(table_id=table_id, format=format)


def list_boards(table_id: str, format: str = "auto") -> List[Dict[str, Any]]:
    """获取板块概念/行业列表及各板块成分股计数"""
    df = read(table_id=table_id, format=format)
    if df.is_empty() or "board_code" not in df.columns:
        return []
    boards_df = df.group_by(["board_code", "board_name"]).agg(pl.len().alias("stock_count")).sort("board_code")
    return [{"board_code": row[0], "board_name": row[1], "stock_count": row[2]} for row in boards_df.iter_rows()]


def sync(
    table_ids: Union[List[str], str],
    formats: Union[List[str], str] = "parquet",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    force_refresh: bool = False,
    batch_size: Optional[int] = None,
    symbol_limit: Optional[int] = None,
    partition: Optional[str] = None,
    provider_kwargs: Optional[dict] = None
):
    """
    触发全自动化同步闭环的快捷函数
    
    Args:
        table_ids: 表 ID 或表 ID 列表
        formats: 落地格式 ('parquet', 'csv', 或 ['parquet', 'csv'])
        start_date: 起始日期 ('YYYY-MM-DD')
        end_date: 结束日期 ('YYYY-MM-DD')
        force_refresh: 是否强制全量覆盖刷新
        batch_size: 批处理数量 (默认 100)
        symbol_limit: 限制处理的证券数
        partition: 分区策略 ('year', 'month', 'auto')
        provider_kwargs: 传递给 Provider 的选项字典
    """
    from cq.data.service import sync_manager as sm

    return sm.sync(
        table_ids=table_ids,
        formats=formats,
        start_date=start_date,
        end_date=end_date,
        force_refresh=force_refresh,
        batch_size=batch_size,
        symbol_limit=symbol_limit,
        partition=partition,
        provider_kwargs=provider_kwargs
    )


def configure(
    config_path: Optional[Union[str, Path]] = None,
    *,
    root: Optional[Union[str, Path]] = None,
    mounts: Optional[Sequence[Union[str, Path]]] = None,
    logs: Optional[Any] = None,
):
    """
    全局配置入口（与 cqdata.yaml 顶层结构 1:1 对齐：config_path / root / mounts / logs）。
    可以在 import cq.data 后在代码入口处显式调用；显式传入 logs 时立即激活全局日志管线。

    示例:
        import cq.data
        cq.data.configure("./config/cqdata.yaml")
        cq.data.configure(
            mounts=["./data/offline", "./data/living"],
            logs={"dir": "./logs", "level": "DEBUG", "console": True, "file": False},
        )
    """
    return settings.configure(
        config_path=config_path,
        root=root,
        mounts=mounts,
        logs=logs,
    )

