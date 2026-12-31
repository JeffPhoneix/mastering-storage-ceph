import os

if 'UNITTEST' in os.environ:
    import tests

# 将活跃端的模块类暴露在包命名空间中，供 mgr 加载时查找 MgrModule 子类。
from .module import MDSAutoscaler
