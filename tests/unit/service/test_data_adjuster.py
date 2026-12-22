"""
tests/unit/test_adjuster.py

单元测试：DataAdjuster 动态后复权引擎与七大核心边界防御测试。
"""

import shutil
import tempfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from cq.data.service.models import MatrixData
from cq.data.service.adjuster import AdjustmentFactors, DataAdjuster
from cq.data.service.reader import DataReader
from cq.data.service.writer import DataWriter
from cq.data.service.metadata_manager import MetadataManager
from cq.data.storage.storage_factory import StorageFactory
from cq.data.utils.time_utils import parse_date_to_ts, ts_to_iso


class TestDataAdjusterEdgeCases:
    """测试 DataAdjuster 复权计算的七大核心边界条件与异常防御。"""

    def test_normal_daily_adjustment(self):
        """标准日线后复权折算测试。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000", "sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00", "2024-06-02T15:00:00.000+08:00"],
            "timestamp": [1717225200000, 1717311600000],
            "open": [10.0, 10.5],
            "high": [11.0, 11.2],
            "low": [9.8, 10.3],
            "close": [10.2, 11.0],
            "preclose": [9.9, 10.2],
            "volume": [1000.0, 1200.0],
            "amount": [10200.0, 13200.0],
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000", "sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00", "2024-06-02T15:00:00.000+08:00"],
            "timestamp": [1717225200000, 1717311600000],
            "back_adj_factor": [1.5, 2.0],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)

        # 验证价格列乘以对应因子
        assert df_res["open"].to_list() == [15.0, 21.0]
        assert df_res["high"].to_list() == [16.5, 22.4]
        assert df_res["low"].to_list() == pytest.approx([14.7, 20.6])
        assert df_res["close"].to_list() == pytest.approx([15.3, 22.0])
        assert df_res["preclose"].to_list() == pytest.approx([14.85, 20.4])

        # 验证非价格列保持物理原样
        assert df_res["volume"].to_list() == [1000.0, 1200.0]
        assert df_res["amount"].to_list() == [10200.0, 13200.0]

    def test_minute_kline_alignment(self):
        """边界5：高频分钟线 (1m/5m) 与日线因子对齐，同日所有 Bar 共享当日因子。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000", "sh.600000", "sh.600000"],
            "datetime": [
                "2024-06-01T09:30:00.000+08:00",
                "2024-06-01T09:35:00.000+08:00",
                "2024-06-01T15:00:00.000+08:00",
            ],
            "timestamp": [1717205400000, 1717205700000, 1717225200000],
            "open": [10.0, 10.2, 10.8],
            "high": [10.3, 10.5, 11.0],
            "low": [9.9, 10.1, 10.7],
            "close": [10.1, 10.4, 10.9],
            "volume": [100.0, 150.0, 300.0],
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)

        # 3 个分钟 Bar 全部正确乘以当日 1.5 因子
        assert df_res["close"].to_list() == pytest.approx([15.15, 15.6, 16.35])
        assert df_res["volume"].to_list() == [100.0, 150.0, 300.0]

    def test_date_range_truncation_backward_fill(self):
        """边界2：日期区间截断断流，K 线在 2024-06，因子在 2023-05，正确前向继承历史累计因子。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000", "sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00", "2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717225200000, 1717570800000],
            "close": [10.0, 10.5],
        })

        # 因子表包含历史 2023-05-10 的因子 1.2，以及 2024-06-03 的新除权因子 1.5
        df_factor = pl.DataFrame({
            "symbol": ["sh.600000", "sh.600000"],
            "datetime": ["2023-05-10T15:00:00.000+08:00", "2024-06-03T15:00:00.000+08:00"],
            "timestamp": [1683702000000, 1717398000000],
            "back_adj_factor": [1.2, 1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)

        # 2024-06-01 继承 2023-05-10 的 1.2 因子 -> 10.0 * 1.2 = 12.0
        # 2024-06-05 匹配 2024-06-03 的 1.5 因子 -> 10.5 * 1.5 = 15.75
        assert df_res["close"].to_list() == pytest.approx([12.0, 15.75])

    def test_new_stock_without_factor(self):
        """边界3：次新股或从未除权的标的，因子表中无记录，自动保底为 1.0，价格不变。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.688001"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "open": [50.0],
            "close": [52.0],
        })

        # 因子表无该标的记录
        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["open"].to_list() == [50.0]
        assert df_res["close"].to_list() == [52.0]

    def test_multi_symbol_batch_isolation(self):
        """边界4：批量多标的查询，标的 A 的因子绝不污染标的 B。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000", "sz.000001", "sh.600000", "sz.000001"],
            "datetime": [
                "2024-06-01T15:00:00.000+08:00",
                "2024-06-01T15:00:00.000+08:00",
                "2024-06-02T15:00:00.000+08:00",
                "2024-06-02T15:00:00.000+08:00",
            ],
            "timestamp": [1717225200000, 1717225200000, 1717311600000, 1717311600000],
            "close": [10.0, 20.0, 10.5, 21.0],
        })

        # sh.600000 因子为 1.5，sz.000001 因子为 2.0
        df_factor = pl.DataFrame({
            "symbol": ["sh.600000", "sz.000001"],
            "datetime": ["2024-06-01T15:00:00.000+08:00", "2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000, 1717225200000],
            "back_adj_factor": [1.5, 2.0],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["close"].to_list() == pytest.approx([15.0, 40.0, 15.75, 42.0])

    def test_partial_symbols_missing_factor(self):
        """边界6：多股票查询中部分股票缺失因子，缺失者保底 1.0，其余正常复权。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000", "sh.688999"],
            "datetime": ["2024-06-01T15:00:00.000+08:00", "2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000, 1717225200000],
            "close": [10.0, 88.0],
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["close"].to_list() == pytest.approx([15.0, 88.0])

    def test_suspension_preserves_status_and_volume(self):
        """边界1：停牌期间价格折算，但 trade_status 与 volume 严格保持物理原样。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "close": [10.0],
            "volume": [0.0],
            "trade_status": ["0"],
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["close"].to_list() == [15.0]
        assert df_res["volume"].to_list() == [0.0]
        assert df_res["trade_status"].to_list() == ["0"]

    def test_null_price_preservation(self):
        """边界7：价格列含 null (如上市首日 preclose) 自动保留 null，不因标量计算报错。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "open": [10.0],
            "close": [10.5],
            "preclose": [None],
        }, schema={
            "symbol": pl.String,
            "datetime": pl.String,
            "timestamp": pl.Int64,
            "open": pl.Float64,
            "close": pl.Float64,
            "preclose": pl.Float64,
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["open"].to_list() == [15.0]
        assert df_res["close"].to_list() == [15.75]
        assert df_res["preclose"].to_list() == [None]

    def test_adjust_flag_updated_to_adj(self):
        """若原始 K 线包含 adjust_flag 列，复权计算后应更新为 'adj'。"""
        df_kline = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "close": [10.0],
            "adjust_flag": ["raw"],
        })

        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        df_res = DataAdjuster.adjust(df_kline, df_factor)
        assert df_res["adjust_flag"].to_list() == ["adj"]

    def test_empty_dataframe_handling(self):
        """空 DataFrame 防御：空输入直接返回，不抛出异常。"""
        df_empty_kline = pl.DataFrame()
        df_factor = pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-01T15:00:00.000+08:00"],
            "timestamp": [1717225200000],
            "back_adj_factor": [1.5],
        })

        assert DataAdjuster.adjust(df_empty_kline, df_factor).is_empty()

        df_kline = pl.DataFrame({"symbol": ["sh.600000"], "close": [10.0]})
        # factor 为 None 或空表时返回原样
        assert DataAdjuster.adjust(df_kline, None)["close"].to_list() == [10.0]
        assert DataAdjuster.adjust(df_kline, pl.DataFrame())["close"].to_list() == [10.0]

    def test_adjust_date_and_timestamp_column_variations(self):
        """测试使用 date 或 timestamp 列进行日期匹配的场景及无时间列的防御。"""
        # 使用 date 列
        df_kline_date = pl.DataFrame({
            "symbol": ["sh.600000"],
            "date": ["2024-06-01"],
            "close": [10.0]
        })
        df_factor_date = pl.DataFrame({
            "symbol": ["sh.600000"],
            "date": ["2024-06-01"],
            "back_adj_factor": [2.0]
        })
        res_date = DataAdjuster.adjust(df_kline_date, df_factor_date)
        assert res_date["close"].to_list() == [20.0]

        # 使用 timestamp 整数毫秒列
        df_kline_ts = pl.DataFrame({
            "symbol": ["sh.600000"],
            "timestamp": [1717225200000],
            "close": [10.0]
        })
        df_factor_ts = pl.DataFrame({
            "symbol": ["sh.600000"],
            "timestamp": [1717225200000],
            "back_adj_factor": [2.0]
        })
        res_ts = DataAdjuster.adjust(df_kline_ts, df_factor_ts)
        assert res_ts["close"].to_list() == [20.0]

        # 缺少价格列直接返回
        df_no_price = pl.DataFrame({"symbol": ["sh.600000"], "volume": [100]})
        assert DataAdjuster.adjust(df_no_price, df_factor_date)["volume"].to_list() == [100]

        # 缺少时间字段直接返回
        df_no_time = pl.DataFrame({"symbol": ["sh.600000"], "close": [10.0]})
        assert DataAdjuster.adjust(df_no_time, df_factor_date)["close"].to_list() == [10.0]


class TestAdjustmentFactorsAndMatrixAdjuster:
    """测试 AdjustmentFactors 日频因子载体与 DataAdjuster 矩阵复权引擎。"""

    @pytest.fixture
    def temp_dir(self):
        d = tempfile.mkdtemp(prefix="cq_test_adj_matrix_")
        yield Path(d)
        shutil.rmtree(d, ignore_errors=True)

    def test_adjustment_factors_apply_inplace_and_copy(self):
        """验证 inplace=False 保留原矩阵且非价格列零拷贝共享；inplace=True 原地修改。"""
        d1 = parse_date_to_ts("2024-06-03", source_tz="Asia/Shanghai")
        d2 = parse_date_to_ts("2024-06-04", source_tz="Asia/Shanghai")
        # 构造含 1m 日内多 Bar 的时间轴
        dates_1m = np.array(
            [
                d1 - 5 * 3600_000,
                d1 - 4 * 3600_000,
                d2 - 5 * 3600_000,
            ],
            dtype=np.int64,
        )
        daily_days = np.unique((dates_1m + 8 * 3600_000) // (86400 * 1000))
        factors = AdjustmentFactors(
            daily_days=daily_days,
            symbols=["sh.600000", "sz.000001"],
            daily_factors=np.array([[1.5, 1.0], [2.0, 1.2]], dtype=np.float64),
            tz="Asia/Shanghai",
        )
        assert factors.shape == (2, 2)

        raw_close = np.array([[10.0, 20.0], [10.2, 20.5], [11.0, 21.0]], dtype=np.float64)
        raw_vol = np.array([[100.0, 200.0], [150.0, 250.0], [300.0, 400.0]], dtype=np.float64)
        m_raw = MatrixData(
            dates=dates_1m,
            symbols=["sh.600000", "sz.000001"],
            arrays={"close": raw_close, "volume": raw_vol},
        )

        # 1. inplace=False: 不污染原矩阵，volume 零拷贝共享
        m_adj = factors.apply(m_raw, inplace=False)
        assert m_adj is not m_raw
        assert m_adj["volume"] is m_raw["volume"]
        assert m_adj["close"] is not m_raw["close"]
        assert m_raw["close"][:, 0].tolist() == [10.0, 10.2, 11.0]
        assert m_adj["close"][:, 0].tolist() == pytest.approx([15.0, 15.3, 22.0])
        assert m_adj["close"][:, 1].tolist() == pytest.approx([20.0, 20.5, 25.2])

        # 2. apply_array 带自定义 out 缓冲区
        out_buf = np.empty_like(raw_close)
        res_arr = factors.apply_array(raw_close, dates_1m, out=out_buf)
        assert res_arr is out_buf
        assert out_buf[:, 0].tolist() == pytest.approx([15.0, 15.3, 22.0])

        # 3. inplace=True: 原地乘回
        m_in = factors.apply(m_raw, inplace=True)
        assert m_in is m_raw
        assert m_raw["close"][:, 0].tolist() == pytest.approx([15.0, 15.3, 22.0])

    def test_adjustment_factors_validation_errors(self):
        """验证日期未覆盖、标的不匹配与数组形状不匹配的显式报错。"""
        d1 = parse_date_to_ts("2024-06-03")
        d_uncovered = parse_date_to_ts("2024-06-10")
        daily_days = np.unique((np.array([d1], dtype=np.int64) + 8 * 3600_000) // (86400 * 1000))
        factors = AdjustmentFactors(
            daily_days=daily_days,
            symbols=["sh.600000"],
            daily_factors=np.array([[1.5]], dtype=np.float64),
        )

        with pytest.raises(ValueError, match="not covered"):
            factors.step_indices(np.array([d_uncovered], dtype=np.int64))

        with pytest.raises(ValueError, match="symbols"):
            factors.apply(
                MatrixData(
                    dates=np.array([d1], dtype=np.int64),
                    symbols=["sz.000001"],
                    arrays={"close": np.array([[10.0]])},
                )
            )

        with pytest.raises(ValueError, match="does not match expected"):
            factors.apply_array(np.array([[10.0, 20.0]]), np.array([d1], dtype=np.int64))

    def test_load_factors_compresses_to_daily_and_sanitizes_invalid(self, temp_dir):
        """验证 load_factors 对 1m 时间轴仅产出日频 (D, N) 矩阵，并清洗 <=0 非法因子为 1.0。"""
        t1 = parse_date_to_ts("2024-06-03")
        t2 = parse_date_to_ts("2024-06-04")
        factor_table = "ashare.adj_factor.mock"

        df_factor = pl.DataFrame(
            {
                "symbol": ["sh.600000", "sh.600000", "sz.000001"],
                "timestamp": [t1, t2, t1],
                "datetime": [ts_to_iso(t1), ts_to_iso(t2), ts_to_iso(t1)],
                "back_adj_factor": [1.5, -2.0, 0.0],
            }
        )
        DataWriter(data_dir=temp_dir).write(
            table_id=factor_table,
            df=df_factor,
            category="events",
            formats=["parquet"],
            mode="overwrite",
            tz="UTC",
        )

        dates_1m = np.array(
            [
                t1 + 10 * 3600_000,
                t1 + 14 * 3600_000,
                t2 + 10 * 3600_000,
                t2 + 14 * 3600_000,
            ],
            dtype=np.int64,
        )
        reader = DataReader(data_dir=temp_dir)
        factors = DataAdjuster.load_factors(
            dates=dates_1m,
            symbols=["sh.600000", "sz.000001"],
            factor_table_id=factor_table,
            reader=reader,
        )
        # 4 根 1m Bar 压缩为 2 个交易日
        assert factors.shape == (2, 2)
        assert factors.daily_factors[:, 0].tolist() == [1.5, 1.0]
        assert factors.daily_factors[:, 1].tolist() == [1.0, 1.0]

    def test_load_factors_missing_or_empty_table_raises(self, temp_dir):
        """验证复权因子表本地未同步或 0 行空表时立即抛错，严禁静默全 1.0 假复权。"""
        t1 = parse_date_to_ts("2024-06-03")
        reader = DataReader(data_dir=temp_dir)
        with pytest.raises(FileNotFoundError):
            DataAdjuster.load_factors(
                dates=np.array([t1], dtype=np.int64),
                symbols=["sh.600000"],
                factor_table_id="ashare.adj_factor.missing",
                reader=reader,
            )

        # 构造存在 metadata.json 但 0 行的空因子表
        empty_table = "ashare.adj_factor.empty"
        storage = StorageFactory.get_storage("parquet", data_dir=str(temp_dir), category="events")
        storage.write_event(
            empty_table,
            pl.DataFrame(
                schema={
                    "symbol": pl.String,
                    "timestamp": pl.Int64,
                    "datetime": pl.String,
                    "back_adj_factor": pl.Float64,
                }
            ),
        )
        MetadataManager(str(temp_dir)).save(
            empty_table,
            "parquet",
            {
                "version": 1,
                "table_id": empty_table,
                "category": "events",
                "format": "parquet",
                "schema": {
                    "symbol": "String",
                    "timestamp": "Int64",
                    "datetime": "String",
                    "back_adj_factor": "Float64",
                },
                "statistics": {"total_rows": 0},
            },
        )
        with pytest.raises(ValueError, match="contains 0 rows"):
            DataAdjuster.load_factors(
                dates=np.array([t1], dtype=np.int64),
                symbols=["sh.600000"],
                factor_table_id=empty_table,
                reader=reader,
            )

    def test_resolve_matrix_invalid_mode_and_missing_factor_id(self, temp_dir):
        """验证 resolve_matrix 对非法 adj 模式与缺失 factor_table_id 显式报错。"""
        reader = DataReader(data_dir=temp_dir)
        with pytest.raises(ValueError, match="Unsupported adjustment mode"):
            DataAdjuster.resolve_matrix(
                market="ashare",
                freq="1d",
                kline_source="mock",
                adj="pre",
                reader=reader,
            )

        t1 = parse_date_to_ts("2024-06-03")
        DataWriter(data_dir=temp_dir).write(
            table_id="custom.kline.1d.raw.mock",
            df=pl.DataFrame(
                {
                    "symbol": ["sh.600000"],
                    "timestamp": [t1],
                    "datetime": [ts_to_iso(t1)],
                    "close": [10.0],
                }
            ),
            category="timeseries",
            formats=["parquet"],
            mode="overwrite",
            attrs={"market": "custom_mkt", "domain": "kline", "freq": "1d", "adj": "raw", "source": "mock"},
            tz="UTC",
        )
        # 未注册但带 attrs 的表可通过 MetadataReader 识别并正常读取 raw；adj 模式缺失因子表时显式报错
        m_custom_raw = DataAdjuster.resolve_matrix(
            market="custom_mkt",
            freq="1d",
            kline_source="mock",
            fields="close",
            adj="raw",
            reader=reader,
        )
        assert m_custom_raw["close"][0, 0] == pytest.approx(10.0)

        with pytest.raises(ValueError, match="factor_table_id is required"):
            DataAdjuster.resolve_matrix(
                market="custom_mkt",
                freq="1d",
                kline_source="mock",
                factor_table_id=None,
                fields="close",
                adj="adj",
                reader=reader,
            )

    def test_resolve_kline_table_id_branches(self):
        """验证 _resolve_kline_table_id 仅基于本地 MetadataReader 的解析、歧义拦截与无匹配返回 None 分支。"""
        assert (
            DataAdjuster._resolve_kline_table_id(
                market="ashare",
                kline_source="baostock",
                freq="5m",
                adj_mode="adj",
            )
            is None
        )

        class _SingleMetaReader:
            def find_tables(self, **kw):
                if kw.get("market") == "ashare" and kw.get("freq") == "5m" and kw.get("adj") == "adj":
                    return ["ashare.kline.5m.adj.baostock"]
                return []

            def filter_tables_by_source(self, table_ids, source, format="auto"):
                return [tid for tid in table_ids if tid == "ashare.kline.5m.adj.baostock" and source == "baostock"]

        assert (
            DataAdjuster._resolve_kline_table_id(
                market="ashare",
                kline_source="baostock",
                freq="5m",
                adj_mode="adj",
                metadata_reader=_SingleMetaReader(),
            )
            == "ashare.kline.5m.adj.baostock"
        )
        assert (
            DataAdjuster._resolve_kline_table_id(
                market="unknown_mkt",
                kline_source="custom",
                freq="1d",
                adj_mode="raw",
                metadata_reader=_SingleMetaReader(),
            )
            is None
        )

        # 本地 MetadataReader 返回多张匹配表时抛出 Ambiguous local kline tables
        class _DupMetaReader:
            def find_tables(self, **kw):
                return ["local_a", "local_b"]

            def filter_tables_by_source(self, table_ids, source, format="auto"):
                return list(table_ids) if source == "custom" else []

        with pytest.raises(ValueError, match="Ambiguous local kline tables"):
            DataAdjuster._resolve_kline_table_id(
                market="custom_mkt",
                kline_source="custom",
                freq="1d",
                adj_mode="raw",
                metadata_reader=_DupMetaReader(),
            )

    def test_resolve_matrix_prefers_static_adj_table(self, temp_dir):
        """验证 resolve_matrix 在静态 adj 表存在时直接读取静态表，不触发因子加载。"""
        reader = DataReader(data_dir=temp_dir)
        t1 = parse_date_to_ts("2024-06-03")
        DataWriter(data_dir=temp_dir).write(
            table_id="ashare.kline.1d.adj.baostock",
            df=pl.DataFrame(
                {
                    "symbol": ["sh.600000"],
                    "timestamp": [t1],
                    "datetime": [ts_to_iso(t1)],
                    "close": [88.8],
                }
            ),
            category="timeseries",
            formats=["parquet"],
            mode="overwrite",
            attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "adj", "source": "baostock"},
            tz="Asia/Shanghai",
        )
        mat = DataAdjuster.resolve_matrix(
            market="ashare",
            freq="1d",
            kline_source="baostock",
            factor_table_id="ashare.adj_factor.missing",
            fields="close",
            adj="adj",
            reader=reader,
        )
        assert mat["close"][0, 0] == pytest.approx(88.8)

