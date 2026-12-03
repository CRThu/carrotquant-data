"""
examples/02_sync.py

CarrotQuant.Data 数据同步示例
演示不同模态表（timeseries / events / fields）、存储格式（Parquet / CSV）与增量/强刷同步。
"""

import cq.data


def main():
    print("=== 1. 同步 A 股日线 K 线 (timeseries -> Parquet) ===")
    cq.data.sync(
        table_ids="ashare.kline.1d.raw.baostock",
        formats="parquet",
        start_date="2024-01-01",
        end_date="2024-01-15",
        symbol_limit=2,
        force_refresh=True,
    )

    print("\n=== 2. 同步复权因子 (events -> Parquet) ===")
    cq.data.sync(
        table_ids="ashare.adj_factor.baostock",
        formats="parquet",
        start_date="2024-01-01",
        end_date="2024-01-15",
        symbol_limit=2,
    )

    print("\n=== 3. 同步东方财富概念板块 (fields -> CSV) ===")
    cq.data.sync(
        table_ids="ashare.concept.eastmoney",
        formats="csv",
        symbol_limit=2,
        force_refresh=True,
    )
    print("\n数据同步任务全部执行完成！")


if __name__ == "__main__":
    main()
