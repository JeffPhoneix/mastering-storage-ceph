import logging
from typing import Any

from .cli import NVMeoFCLICommand
from mgr_module import MgrModule

logger = logging.getLogger(__name__)

# 仅为编排层约定的默认元数据池提供自动建池入口。
POOL_NAME = ".nvmeof"


# 活动管理器按模块名分派跨模块调用，建池由调用方按需触发。
class NVMeoF(MgrModule):
    # 基类注册命令时读取这张表，下面的普通方法不会自动成为命令。
    CLICommand = NVMeoFCLICommand

    # 实例化时只初始化管理器接口，主备切换本身不会触发建池。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 将模块名和管理器传入的对象指针交给基类，供查询集群状态和发送命令使用。
        super(NVMeoF, self).__init__(*args, **kwargs)

    # 按池名判断是否需要初始化，不检查池的应用标记。
    def _pool_exists(self, pool_name: str) -> bool:
        logger.info(f"checking if pool {pool_name} exists")
        # 基类在管理器提供的 OSDMap 池列表中匹配名称，查询不会预留池名。
        pool_exists = self.pool_exists(pool_name)
        # 两个分支只记录本次查询结果，调用方据此决定是否发命令。
        if pool_exists:
            logger.info(f"pool {pool_name} already exists")
        else:
            logger.info(f"pool {pool_name} doesn't exist")
        return pool_exists

    # 等待监视器返回建池结果，再允许调用方设置应用标记。
    def _create_pool(self, pool_name: str) -> None:
        try:
            # 基类发送 osd pool create，初始 PG 数为 1，最小值为 1，最大值为 32。
            self.create_pool(pool_name)
            logger.info(f"Pool '{pool_name}' created.")
        # 监视器返回非零状态时基类会抛出异常，连同其他调用异常一起记录。
        except Exception:
            logger.error(f"Error creating pool '{pool_name}'", exc_info=True)
            # 保留原异常并中断初始化，避免继续向目标池写入应用标记。
            raise

    # 为指定池启用应用标记，建池和启用应用分别由两条监视器命令完成。
    def _enable_application(self, pool_name: str, application_name: str) -> None:
        try:
            # 基类将池名和应用名分别传给 osd pool application enable 并等待回复。
            self.appify_pool(pool_name, application_name)
            logger.info(f"'{application_name}' application enabled on pool '{pool_name}'.")
        # 此处失败时建池命令已经返回成功，本模块没有删池回滚步骤。
        except Exception:
            logger.error(
                f"Failed to enable '{application_name}' application on '{pool_name}'",
                exc_info=True
            )
            # 将失败传回跨模块分派层，调用方会收到运行时异常。
            raise

    # 编排助手确认模块已启用后，通过 remote 调用此入口准备默认池。
    def create_pool_if_not_exists(self) -> None:
        # 只要查询时已能看到同名池就直接结束，即使上次启用应用失败也不会补做。
        if not self._pool_exists(POOL_NAME):
            # 查询和建池之间没有跨请求互斥，是否成功以监视器的回复为准。
            self._create_pool(POOL_NAME)
            # 建池正常返回后再标记元数据用途，第二条命令成功后本次初始化才正常结束。
            self._enable_application(POOL_NAME, 'nvmeof-meta')
