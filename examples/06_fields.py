"""
examples/06_fields.py

CarrotQuant.Data 截面/映射模态 (cq.data.fields) 与板块穿透示例
演示概念/行业板块列表聚合、静态映射读取及基于 Polars 表达式的成分股筛选。
"""

import polars as pl
import cq.data


def main():
    table_id = "ashare.concept.eastmoney"

    print(f"=== 1. 聚合查询 {table_id} 板块清单 ===")
    boards = cq.data.list_boards(table_id)
    print(f"共发现 {len(boards)} 个板块:")
    for b in boards[:5]:
        print(f"  - [{b['board_code']}] {b['board_name']}: {b['stock_count']} 只成分股")

    print("\n=== 2. 通过 fields.read / scan 筛选成分股 ===")
    df_concept = cq.data.fields.read(market="ashare", domain="concept")
    if boards:
        target_code = boards[0]["board_code"]
        filtered = df_concept.filter(pl.col("board_code") == target_code)
        print(f"板块 [{target_code}] 成分股记录数: {filtered.height}")
        print(filtered.head(5))

    lf_industry = cq.data.fields.scan(market="ashare", domain="industry")
    print("industry lazy rows:", lf_industry.collect().height)


if __name__ == "__main__":
    main()
