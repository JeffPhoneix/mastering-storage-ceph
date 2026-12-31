# 复用 mgr 的命令装饰器，由其工厂为本模块单独分配注册表。
from mgr_module import CLICommandBase

# 工厂返回一个新子类，其 COMMANDS 字典按命令前缀索引，本模块没有装饰器向其中写入条目。
OSDSupportCLICommand = CLICommandBase.make_registry_subtype("OSDSupportCLICommand")
