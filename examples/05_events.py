"""
examples/05_events.py

CarrotQuant.Data 离散事件模态 (cq.data.events) 示例
演示读取复权因子、龙虎榜等稀疏事件流，并将其对齐投影到目标 (dates, symbols) 网格。
"""

import numpy as np
import cq.data


def main():
    print("=== 1. 读取与扫描离散事件表 ===")
    df_factor = cq.data.events.read(
        market="ashare",
        domain="adj_factor",
        symbols=["sh.600000", "sz.000001"],
    )
    print("adj_factor rows:", df_factor.height)

    lf_lhb = cq.data.events.scan(
        market="ashare",
        domain="dragon_tiger",
        start_date="2024-01-01",
    )
    print("dragon_tiger lazy rows:", lf_lhb.collect().height)

    print("\n=== 2. 对齐稀疏事件到交易日网格 (MatrixData) ===")
    target_dates = np.array([1704092400000], dtype=np.int64)
    mat_factor = cq.data.events.matrix(
        fields="back_adj_factor",
        dates=target_dates,
        symbols=["sh.600000"],
        market="ashare",
        domain="adj_factor",
        align_by="day",
        ffill=True,
    )
    print("events.matrix() shape:", mat_factor.shape)


if __name__ == "__main__":
    main()
