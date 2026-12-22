"""
cq/data/living/__init__.py

CarrotQuant Living 实时多模态行情数据服务模块。
顶层保持轻量零重依赖，具体组件请从对应子模块直接导入
（如 ``cq.data.living.runtime``、``cq.data.living.server``）。
"""

from cq.data import __version__

__all__ = ["__version__"]
