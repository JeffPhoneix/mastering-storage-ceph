import logging
from typing import Optional, Any

from rados import TimedOut, ObjectNotFound, Rados
from mgr_module import NFS_POOL_NAME as POOL_NAME
from .ganesha_conf import format_block
from .utils import USER_CONF_PREFIX
from .ganesha_raw_conf import RawBlock

log = logging.getLogger(__name__)


# 通知监视公共配置对象的客户端，调用方已经完成本轮对象修改。
def _check_rados_notify(ioctx: Any, obj: str) -> None:
    try:
        ioctx.notify(obj)
    # 只记录通知超时，不重试也不撤销写入，其他异常继续上抛。
    except TimedOut:
        log.exception("Ganesha timed out")


# 在同一配置池内按 NFS 集群命名空间隔离对象操作。
class NFSRados:
    # 保存 mgr 的连接，每次操作单独打开并关闭池上下文。
    def __init__(self, rados: 'Rados', namespace: str) -> None:
        # 连接由外层持有，退出单次操作只释放 ioctx。
        self.rados = rados
        # 各集群共用 mgr 指定的 NFS 池。
        self.pool = POOL_NAME
        # 同名 export 对象靠此命名空间区分。
        self.namespace = namespace

    # 生成 Ganesha 能沿公共配置找到目标对象的完整地址。
    def _make_rados_url(self, obj: str) -> str:
        return "rados://{}/{}/{}".format(self.pool, self.namespace, obj)

    # 用专用指令节点交给统一写出器，删除时也依赖其引号和换行。
    def _create_url_block(self, obj_name: str) -> RawBlock:
        return RawBlock('%url', values={'value': self._make_rados_url(obj_name)})

    # 新建配置内容，传入公共对象名时再把引用追加到公共配置。
    def write_obj(self,
                  conf_block: str,
                  obj: str,
                  config_obj: str = '',
                  should_notify: Optional[bool] = True) -> None:
        # 正常返回和中途异常都会退出上下文，已完成的写入不会随之回滚。
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 先选集群，后续内容、引用和通知都在同一命名空间内。
            ioctx.set_namespace(self.namespace)
            # 先完整覆盖目标对象，避免新引用先于正文出现。
            ioctx.write_full(obj, conf_block.encode('utf-8'))
            # 初始化公共对象时没有上层引用，也不触发通知。
            if not config_obj:
                # Return after creating empty common config object
                return
            log.debug("write configuration into rados object %s/%s/%s",
                      self.pool, self.namespace, obj)

            # Add created obj url to common config obj
            # 追加前不查重，失败后重试需区分正文已写与引用已追加两种状态。
            ioctx.append(config_obj, format_block(
                         self._create_url_block(obj)).encode('utf-8'))
            # 关闭通知仍保留新引用，允许调用方稍后统一重载。
            if should_notify:
                # 监视点是公共配置，通知目标与刚写入的子对象不同。
                _check_rados_notify(ioctx, config_obj)
            log.debug("Added %s url to %s", obj, config_obj)

    # 读取单个配置对象，允许调用方区分对象缺失与内容为空。
    def read_obj(self, obj: str) -> Optional[str]:
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 读取前将新上下文限定在当前集群。
            ioctx.set_namespace(self.namespace)
            try:
                # 单次最多读取 1 MiB，超出部分不会继续读取。
                return ioctx.read(obj, 1048576).decode()
            # 仅将读对象时的不存在映射成空值，解码错误仍会传播。
            except ObjectNotFound:
                return None

    # 更新已有引用指向的内容，避免再次追加同一条地址。
    def update_obj(self, conf_block: str, obj: str, config_obj: str,
                   should_notify: Optional[bool] = True) -> None:
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 更新与创建必须选用相同的集群命名空间。
            ioctx.set_namespace(self.namespace)
            # 整体替换旧正文，公共对象中的引用保持原样。
            ioctx.write_full(obj, conf_block.encode('utf-8'))
            log.debug("write configuration into rados object %s/%s/%s",
                      self.pool, self.namespace, obj)
            # 需要重启或合并多次变更时，上层可禁止这次即时通知。
            if should_notify:
                # 通知失败也不会还原目标对象的旧内容。
                _check_rados_notify(ioctx, config_obj)
            log.debug("Update export %s in %s", obj, config_obj)

    # 先摘除公共配置中的引用，再删除对应的正文对象。
    def remove_obj(self, obj: str, config_obj: str, should_notify: Optional[bool] = True) -> None:
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 仅改动所属集群的引用列表。
            ioctx.set_namespace(self.namespace)
            # 按公共对象当前字节数读取，读改写之间没有版本检查。
            size, _ = ioctx.stat(config_obj)
            export_urls = ioctx.read(config_obj, size)
            # 匹配写出器生成的完整指令，包括尾部两个换行。
            url = '%url "{}"\n\n'.format(self._make_rados_url(obj))
            # 一次去掉全部完全匹配的引用，其他格式的行会保留。
            export_urls = export_urls.replace(url.encode('utf-8'), b'')
            # 整体写回可能覆盖读取后其他写者追加的引用。
            ioctx.write_full(config_obj, export_urls)
            # 此步失败时公共配置已改，正文可能仍留在池中。
            ioctx.remove_object(obj)
            # 只有前两步都返回后才按需通知监视者。
            if should_notify:
                _check_rados_notify(ioctx, config_obj)
            log.debug("Object deleted: %s", url)

    # 为先前推迟通知的写入单独触发公共对象通知。
    def notify_conf(self, config_obj: str) -> None:
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 选中原写入所在的命名空间，避免通知同名的其他对象。
            ioctx.set_namespace(self.namespace)
            # 这里只发送通知，不重新写入配置。
            _check_rados_notify(ioctx, config_obj)
            log.debug("Notified ganesha for %s", config_obj)

    # 删除集群时清空其命名空间内的全部对象。
    def remove_all_obj(self) -> None:
        with self.rados.open_ioctx(self.pool) as ioctx:
            # 清理范围依靠命名空间限制，不按对象名前缀筛选。
            ioctx.set_namespace(self.namespace)
            # 逐个删除，遇到异常会停止，先前删除的对象不会恢复。
            for obj in ioctx.list_objects():
                obj.remove()

    # 探测当前集群是否还留有任意对象。
    def has_objects(self) -> bool:
        with self.rados.open_ioctx(self.pool) as ioctx:
            ioctx.set_namespace(self.namespace)
            # 只取首项即可区分空命名空间，无需遍历整个池。
            return next(ioctx.list_objects(), None) is not None

    # 按前缀检查配置是否存在，默认查找用户自定义配置。
    def check_config(self, config: str = USER_CONF_PREFIX) -> bool:
        with self.rados.open_ioctx(self.pool) as ioctx:
            ioctx.set_namespace(self.namespace)
            # 在当前集群逐个检查对象名，不读取对象内容。
            for obj in ioctx.list_objects():
                # 命中任一同前缀对象即可提前返回。
                if obj.key.startswith(config):
                    return True
        # 遍历完仍无匹配才判定缺失。
        return False
