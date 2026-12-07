"""
examples/04_timeseries.py

CarrotQuant.Data 时序模态 (cq.data.timeseries) 示例
演示 raw 与动态后复权 adj 的 read / scan / matrix / iter_matrix 读取形态及 Pandas 导出。
"""

import cq.data


def main():
    print("=== 1. 读取不复权与动态后复权 DataFrame ===")
    df_raw = cq.data.timeseries.read(
        market="ashare",
        domain="kline",
        freq="1d",
        adj="raw",
        symbols=["sh.600000"],
        start_date="2024-01-01",
        end_date="2024-01-10",
        columns=["timestamp", "datetime", "symbol", "close", "volume"],
    )
    print("[raw] rows:", df_raw.height)

    df_adj = cq.data.timeseries.read(
        market="ashare",
        domain="kline",
        freq="1d",
        adj="adj",
        symbols=["sh.600000"],
        start_date="2024-01-01",
        end_date="2024-01-10",
    )
    print("[adj] rows:", df_adj.height)

    print("\n=== 2. 惰性扫描 (LazyFrame) ===")
    lf = cq.data.timeseries.scan(
        market="ashare",
        domain="kline",
        freq="1d",
        symbols=["sh.600000"],
        start_date="2024-01-01",
        end_date="2024-01-10",
    )
    print("LazyFrame -> collect rows:", lf.collect().height)

    print("\n=== 3. 提取 2D 对齐矩阵 (MatrixData) ===")
    mat = cq.data.timeseries.matrix(
        fields=["open", "close", "volume"],
        market="ashare",
        domain="kline",
        freq="1d",
        adj="adj",
        symbols=["sh.600000", "sz.000001"],
        start_date="2024-01-01",
        end_date="2024-01-10",
    )
    print("MatrixData shape:", mat.shape)

    print("\n=== 4. 流式分批提取矩阵 (iter_matrix) ===")
    for i, batch in enumerate(
        cq.data.timeseries.iter_matrix(
            fields=["close", "volume"],
            market="ashare",
            domain="kline",
            freq="1d",
            by="symbols",
            batch_size=1,
            symbols=["sh.600000", "sz.000001"],
            start_date="2024-01-01",
            end_date="2024-01-10",
            dtype="float32",
            order="F",
        )
    ):
        print(f"Batch {i}: shape={batch.shape}, symbols={batch.symbols}")

    print("\n=== 5. 导出为 Pandas DataFrame ===")
    df_pandas = df_adj.to_pandas()
    print("Pandas type:", type(df_pandas))


if __name__ == "__main__":
    main()
