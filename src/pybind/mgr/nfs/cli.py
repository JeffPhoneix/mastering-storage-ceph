from mgr_module import CLICommandBase

# 为 NFS 单独建立命令注册表，Module.CLICommand 与命令装饰器共用这个子类。
NFSCLICommand = CLICommandBase.make_registry_subtype("NFSCLICommand")
