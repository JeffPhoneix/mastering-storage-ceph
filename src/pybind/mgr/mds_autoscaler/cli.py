from mgr_module import CLICommandBase

# 为本模块单独建立命令注册表，避免收集到其他 mgr 模块的命令。
MDSAutoscalerCLICommand = CLICommandBase.make_registry_subtype("MDSAutoscalerCLICommand")
