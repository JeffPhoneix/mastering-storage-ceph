from mgr_module import CLICommandBase

# 为 volumes 单独分配装饰器命令字典，避免其他模块注册的同名前缀截获本模块命令。
VolumesCLICommand = CLICommandBase.make_registry_subtype("VolumesCLICommand")
