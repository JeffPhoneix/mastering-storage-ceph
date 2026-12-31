from mgr_module import CLICommandBase

# 新子类独享初始为空的命令表，其他模块注册的命令不会混入本模块。
NVMeoFCLICommand = CLICommandBase.make_registry_subtype("NVMeoFCLICommand")
