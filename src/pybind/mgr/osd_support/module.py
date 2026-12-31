# 继承主 mgr 的模块接口，沿用基类的命令和选项注册流程。
from mgr_module import MgrModule

# 引入本包专用的命令装饰器类，供加载器在构造实例前收集命令。
from .cli import OSDSupportCLICommand


# 为旧版 Octopus 升级保留可加载的模块类，沿用空的 serve 实现，不在后台调节 OSD。
class OSDSupport(MgrModule):
    # 基类的 _register_commands 通过此属性找到本模块的命令注册表。
    CLICommand = OSDSupportCLICommand
    # Kept to keep upgrades from older point releases working.
    # This module can be removed as soon as we no longer
    # support upgrades from old octopus point releases.

    # On the other hand, if you find a use for this module,
    # Feel free to use it!

    # 加载器要求命令描述按列表提供，基类从空注册表收集命令后仍可交付空列表。
    COMMANDS = []

    # 冒号只标注名称，实际列表由基类的 _register_options 创建并填入通用日志选项。
    MODULE_OPTIONS: []

    # 此处同样没有赋值，模块自身未声明要跟踪的原生配置项。
    NATIVE_OPTIONS: []

    # 主 mgr 将构造工作排入 Finisher，先传入模块名，随后两个胶囊分别封装模块集合和当前模块的指针。
    def __init__(self, *args, **kwargs):
        # 交给基类绑定原生对象并初始化日志，异常上抛时调用方会清除待启动标记且不登记实例。
        super(OSDSupport, self).__init__(*args, **kwargs)
