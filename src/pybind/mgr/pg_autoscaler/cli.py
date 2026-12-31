from mgr_module import CLICommandBase

# 为本模块单独创建命令表，读写装饰器登记的处理函数由 PgAutoscaler 引用。
PGAutoscalerCLICommand = CLICommandBase.make_registry_subtype("PGAutoscalerCLICommand")
