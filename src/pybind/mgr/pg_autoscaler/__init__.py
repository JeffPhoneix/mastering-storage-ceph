import os

if 'UNITTEST' in os.environ:
    import tests

# 将活动模块类和比例换算函数导出到包入口，供 Mgr 发现模块及外部导入。
from .module import PgAutoscaler, effective_target_ratio
