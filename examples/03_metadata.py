"""
examples/03_metadata.py

CarrotQuant.Data 存储盘点与元数据探查示例
演示查看本地数据表清单、数据源、存储格式、代码列表、时间跨度、Schema 与记录条数。
"""

import cq.data


def main():
    table_id = "ashare.kline.1d.raw.baostock"

    print("=== 1. 盘点系统数据源与本地数据表 ===")
    print("已注册数据源:", cq.data.list_sources())
    print("本地数据表清单:", cq.data.list_tables())

    print(f"\n=== 2. 盘点表 [{table_id}] 元信息 ===")
    print("存储格式:", cq.data.list_formats(table_id))
    print("股票代码列表:", cq.data.list_symbols(table_id))

    start_dt, end_dt = cq.data.get_time_range(table_id)
    print(f"数据覆盖时间跨度: {start_dt} ~ {end_dt}")
    print("物理总存储行数:", cq.data.get_row_count(table_id))

    print("\n=== 3. 查看字段 Schema 定义 ===")
    for col_name, col_type in cq.data.get_schema(table_id).items():
        print(f"  - {col_name}: {col_type}")


if __name__ == "__main__":
    main()
