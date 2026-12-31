from mgr_module import CLICommandBase

# 为本模块单独保存命令前缀和处理函数，供 Module 注册和分派时共用。
RBDSupportCLICommand = CLICommandBase.make_registry_subtype("RBDSupportCLICommand")
