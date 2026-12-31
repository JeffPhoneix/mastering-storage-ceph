from mgr_module import CLICommandBase

# 为镜像模块单独创建命令表，读写装饰器按命令前缀登记处理函数，避免与其他模块共用条目。
MirroringCLICommand = CLICommandBase.make_registry_subtype("MirroringCLICommand")
