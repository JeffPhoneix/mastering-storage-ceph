from mgr_module import CLICommandBase

# 为快照计划单独分配命令表，装饰器注册和按前缀分派共用这张表。
SnapScheduleCLICommand = CLICommandBase.make_registry_subtype("SnapScheduleCLICommand")
