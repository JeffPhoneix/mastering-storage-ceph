import re

from typing import Dict, Optional, Tuple, TYPE_CHECKING, Union


# 性能查询用两个空值表示全局范围，区别于指定池的默认命名空间。
GLOBAL_POOL_KEY = (None, None)


# 将权限拒绝与参数错误分开，命令包装器据此返回 EACCES。
class NotAuthorizedError(Exception):
    pass


if TYPE_CHECKING:
    from rbd_support.module import Module


# 用当前命令会话的权限检查指定池和命名空间。
def is_authorized(module: 'Module',
                  pool: Optional[str],
                  namespace: Optional[str]) -> bool:
    # 将缺省范围转换成 mgr 权限匹配接口接收的空字符串。
    return module.is_authorized({"pool": pool or '',
                                 "namespace": namespace or ''})


# 在授权被拒绝时抛出专用异常，中断后续目标访问。
def authorize_request(module: 'Module',
                      pool: Optional[str],
                      namespace: Optional[str]) -> None:
    # 拒绝时保留请求范围，便于调用方定位哪一个目标未获授权。
    if not is_authorized(module, pool, namespace):
        raise NotAuthorizedError("not authorized on pool={}, namespace={}".format(
            pool, namespace))


# 指定池时两个分量都是字符串，全局查询才同时为空值。
PoolKeyT = Union[Tuple[str, str], Tuple[None, None]]


# 把性能命令的可选范围拆成可复用的查询键。
def extract_pool_key(pool_spec: Optional[str]) -> PoolKeyT:
    # 省略整个范围时不限定池。
    if not pool_spec:
        return GLOBAL_POOL_KEY

    # 仅接受池名或池名加非空命名空间，拒绝额外路径段。
    match = re.match(r'^([^/]+)(?:/([^/]+))?$', pool_spec)
    # 解析失败交给命令层转换为参数错误。
    if not match:
        raise ValueError("Invalid pool spec: {}".format(pool_spec))
    # 单独指定池名时用空串选取默认命名空间。
    return (match.group(1), match.group(2) or '')


# 从 mgr 的池元数据中提取已标记 RBD 应用的池。
def get_rbd_pools(module: 'Module') -> Dict[int, str]:
    # 读取当前 OSDMap 的池列表，供各处理器重新发现目标。
    pools = module.get('osd_map_pools')
    # 以数值池号索引当前名称，缺少应用标记的池不参与扫描。
    return {pool['pool']: pool['pool_name'] for pool in pools
            if 'rbd' in pool.get('application_metadata', {})}
