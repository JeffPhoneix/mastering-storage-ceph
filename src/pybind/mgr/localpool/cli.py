# 借用管理器的命令装饰器基类来隔离各模块登记的命令。
from mgr_module import CLICommandBase

# 新子类自带空的 COMMANDS 字典，向 MON 发送的建池命令不会登记在这里。
LocalpoolCLICommand = CLICommandBase.make_registry_subtype("LocalpoolCLICommand")
