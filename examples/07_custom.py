"""
examples/07_custom.py

CarrotQuant.Data 自定义数据表与数据源扩展示例
演示使用 cq.data.write 写入带 attrs 的自定义表，以及通过 @register_provider + @register_table
注册自定义数据源后直接通过三模态 SDK 读取。
"""

import polars as pl
import cq.data
from cq.data.provider.base import BaseProvider


@cq.data.register_provider("my_binance", name="自定义 Binance 驱动")
@cq.data.register_table(
    "crypto.kline.1d.my_binance",
    category="timeseries",
    market="crypto",
    domain="kline",
    freq="1d",
    adj="raw",
    name="自定义加密日线",
)
class MyCryptoProvider(BaseProvider):
    """自定义加密货币数据源示例驱动"""

    def fetch(self, table_id: str, symbol: str, start_date: str = None, end_date: str = None, **kwargs) -> pl.DataFrame:
        return pl.DataFrame({
            "symbol": [symbol, symbol],
            "timestamp": [1704067200000, 1704153600000],
            "datetime": ["2024-01-01T15:00:00.000+08:00", "2024-01-02T15:00:00.000+08:00"],
            "close": [42500.0, 43200.0],
            "volume": [1200.5, 1350.2],
        })

    def get_all_symbols(self, table_id: str) -> list[str]:
        return ["BTC.USDT", "ETH.USDT"]


def main():
    print("=== 1. 写入自定义量化因子时序表 ===")
    df_factor = pl.DataFrame({
        "symbol": ["sh.600000", "sh.600000", "sz.000001", "sz.000001"],
        "date": ["2024-01-02", "2024-01-03", "2024-01-02", "2024-01-03"],
        "alpha_momentum": [1.45, 1.52, 0.88, 0.91],
    })
    write_res = cq.data.write(
        table_id="custom.factor.alpha101",
        df=df_factor,
        category="timeseries",
        formats=["parquet", "csv"],
        mode="append",
        attrs={"market": "custom", "domain": "alpha101"},
    )
    print("写入结果:", write_res)

    print("\n=== 2. 写入自定义平铺截面表 (fields) ===")
    df_board = pl.DataFrame({
        "board_code": ["BK_CUSTOM_01", "BK_CUSTOM_02"],
        "board_name": ["具身智能", "商业航天"],
        "symbol": ["sh.688001", "sz.300002"],
    })
    cq.data.write(
        table_id="custom.board.thematic",
        df=df_board,
        category="fields",
        formats="parquet",
    )

    print("\n=== 3. 物理直读自定义表 ===")
    df_read = cq.data.read(
        table_id="custom.factor.alpha101",
        symbols=["sh.600000"],
        columns=["timestamp", "datetime", "alpha_momentum"],
    )
    print(df_read)

    print("\n=== 4. 同步自定义 Provider 并通过语义寻址读取 ===")
    cq.data.sync(table_ids="crypto.kline.1d.my_binance", formats="parquet", force_refresh=True)
    df_crypto = cq.data.timeseries.read(market="crypto", domain="kline", source="my_binance")
    print(df_crypto)


if __name__ == "__main__":
    main()
