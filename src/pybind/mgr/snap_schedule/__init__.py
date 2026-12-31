# -*- coding: utf-8 -*-

from os import environ

if 'SNAP_SCHED_UNITTEST' in environ:
    import tests
elif 'UNITTEST' in environ:
    import tests
    from .module import Module
else:
    # 在包顶层暴露活动模块类，供 mgr 导入包后查找 MgrModule 子类。
    from .module import Module
