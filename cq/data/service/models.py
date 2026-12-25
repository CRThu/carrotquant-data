"""
cq/data/service/models.py

数据读取与矩阵计算的核心只读数据模型。
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple
import numpy as np


@dataclass(slots=True)
class MatrixData:
    """
    时间×标的对齐的通用数值矩阵容器（每字段独立 2D ndarray）。
    注意：``timeseries.matrix()`` / ``iter_matrix()`` 显式传入 ``symbols`` 列表时保序去重，
    未传（``None``）时按字典序返回；下游仍建议按 ``mat.symbols`` 寻址避免列错位。
    """

    dates: np.ndarray
    symbols: List[str]
    arrays: Dict[str, np.ndarray]

    @property
    def shape(self) -> Tuple[int, int]:
        """返回矩阵维度 (T, N)。"""
        return (len(self.dates), len(self.symbols))

    @property
    def fields(self) -> List[str]:
        """返回包含的字段名列表。"""
        return list(self.arrays.keys())

    def __getitem__(self, field: str) -> np.ndarray:
        return self.arrays[field]

    def __contains__(self, field: str) -> bool:
        return field in self.arrays

    def valid_mask(self, field: Optional[str] = None) -> np.ndarray:
        """返回有效非 NaN 单元格的布尔掩码 (T, N)。"""
        if not self.arrays:
            return np.zeros(self.shape, dtype=bool)
        target = self.arrays[field] if field is not None else next(iter(self.arrays.values()))
        return ~np.isnan(target)

    def to_numpy(self, fields: Optional[List[str]] = None) -> np.ndarray:
        """单字段返回 2D (T, N) 矩阵，多字段沿末轴堆叠为 3D (T, N, F) 张量。"""
        target_fields = fields if fields is not None else self.fields
        if not target_fields:
            fallback_dtype = next(iter(self.arrays.values())).dtype if self.arrays else np.float64
            return np.empty((len(self.dates), len(self.symbols), 0), dtype=fallback_dtype)
        if len(target_fields) == 1:
            return self.arrays[target_fields[0]]
        return np.stack([self.arrays[f] for f in target_fields], axis=-1)
