# 借用 mgr 的命令装饰器和参数解析逻辑。
from mgr_module import CLICommandBase

# 为本模块单独分配前缀表，装饰器登记和命令分派共用这张表。
BalancerCLICommand = CLICommandBase.make_registry_subtype("BalancerCLICommand")
