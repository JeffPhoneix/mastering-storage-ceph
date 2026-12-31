from .secret_store import SecretStoreMon

# 模块初始化时按配置名查找后端类，实例由当前 mgr 模块持有。
BACKENDS = {
    # 目前只有 mon 能匹配，其他名称会使模块初始化失败。
    "mon": SecretStoreMon,
}
