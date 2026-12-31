from mgr_module import CLICommandBase

# 为本模块单独创建命令表，读写装饰器和运行时分派共用这张表。
CephSecretsCLICommand = CLICommandBase.make_registry_subtype("CephSecretsCLICommand")
