import os

if 'UNITTEST' in os.environ:
    import tests  # noqa: F401

# 将活动模块类放到包的顶层，供 mgr 加载包时发现。
from .module import Module

# 通配导入只公开模块入口。
__all__ = ['Module']
