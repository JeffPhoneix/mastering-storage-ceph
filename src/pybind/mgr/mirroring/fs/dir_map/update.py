import errno
import pickle
import logging

import rados

from ..utils import MIRROR_OBJECT_NAME, DIRECTORY_MAP_PREFIX, \
    INSTANCE_ID_PREFIX, MIRROR_OBJECT_PREFIX

log = logging.getLogger(__name__)

# 每批按待更新和待删除的逻辑条目合计限额，优先安排更新。
MAX_UPDATE = 256

# 将目录映射变更拆成串行异步写，整个请求向调用方报告一次结果。
class UpdateDirMapRequest:
    # 接收调用方为本次写入准备的工作集和完成回调。
    def __init__(self, ioctx, update_mapping, removals, on_finish_callback):
        # 借用文件系统策略持有的元数据池上下文。
        self.ioctx = ioctx
        # 按路径保存尚未取出的映射，组批时会从字典中移走。
        self.update_mapping = update_mapping
        # 待删除路径按剩余额度从列表头部消费。
        self.removals = removals
        # 回调可将结果排入收尾队列，也可直接唤醒等待删除标记写入的线程。
        self.on_finish_callback = on_finish_callback

    # 构造与目录加载器扫描前缀一致的完整键。
    @staticmethod
    def omap_key(dir_path):
        return f'{DIRECTORY_MAP_PREFIX}{dir_path}'

    # 启动首批写入，后续批次交给完成回调驱动。
    def send(self):
        log.info('updating image map')
        # 提交首批后无需在这里等待对象写完成。
        self.send_update()

    # 在同一对象写操作中组合本批目录更新与删除。
    def send_update(self):
        log.debug(f'pending updates: {len(self.update_mapping)}+{len(self.removals)}')
        try:
            # 每批独立构造写操作，提交后由异步完成对象报告结果。
            with rados.WriteOpCtx() as write_op:
                # 键和值按相同下标配对，值为序列化后的映射记录。
                keys = []
                vals = []
                # 先截取本批路径快照，遍历时可安全修改待写字典。
                dir_keys = list(self.update_mapping.keys())[0:MAX_UPDATE]
                # gather updates
                # 逐项扩充本批的目录键和值。
                for dir_path in dir_keys:
                    # 组批时即移出工作集，失败时请求内部不会自动放回。
                    mapping = self.update_mapping.pop(dir_path)
                    # 加上目录前缀以区别同一对象中的实例记录。
                    keys.append(UpdateDirMapRequest.omap_key(dir_path))
                    # 完整保存调用方提供的字段，包括可能存在的删除标记。
                    vals.append(pickle.dumps(mapping))
                    # 每轮都把截至当前的全部键值加入写操作，前面的键会重复出现。
                    self.ioctx.set_omap(write_op, tuple(keys), tuple(vals))
                # gather deletes
                # 更新用满限额时，本轮不给删除项分配名额。
                slicept = MAX_UPDATE - len(dir_keys)
                # 只为本批能容纳的待删路径生成完整键。
                removals = [UpdateDirMapRequest.omap_key(dir_path) for dir_path in self.removals[0:slicept]]
                # 保留未装入本批的尾部，等待成功回调继续提交。
                self.removals = self.removals[slicept:]
                # 将删键操作排在本批设置键值之后。
                self.ioctx.remove_omap_keys(write_op, tuple(removals))
                log.debug(f'applying {len(keys)} updates, {len(removals)} deletes')
                # 异步提交到共享对象，后续批次必须等待本批完成。
                self.ioctx.operate_aio_write_op(write_op, MIRROR_OBJECT_NAME, oncomplete=self.handle_update)
        # 组装或提交时同步抛出的 RADOS 错误直接走请求收尾。
        except rados.Error as e:
            log.error(f'UpdateDirMapRequest.send_update exception: {e}')
            # 把异常首参取负交给上层，不再尝试剩余批次。
            self.finish(-e.args[0])

    # 根据这一批的完成码决定终止、续写或报告全部完成。
    def handle_update(self, completion):
        # 从完成对象读取实际写结果，不能用提交返回代替。
        r = completion.get_return_value()
        log.debug(f'handle_update: r={r}')
        # 任一批失败就停止，之前完成的批次不会回滚。
        if not r == 0:
            self.finish(r)
        # 只有本批成功且仍有更新或删除时才发下一批。
        elif self.update_mapping or self.removals:
            self.send_update()
        else:
            # 两类工作集都已耗尽且最后一批成功。
            self.finish(0)

    # 将整个请求的结果交给创建请求时指定的处理函数。
    def finish(self, r):
        log.info(f'finish: r={r}')
        # 常规映射更新由上层按原始路径集合继续推进或重试。
        self.on_finish_callback(r)

# 先清除退出实例的专属对象，再分批修改共享对象中的实例表。
class UpdateInstanceRequest:
    # 接收实例变更快照，将清理对象与删除登记分开记账。
    def __init__(self, ioctx, instances_added, instances_removed, on_finish_callback):
        # 两类对象都位于该文件系统的元数据池中。
        self.ioctx = ioctx
        # 新增实例按编号保存版本和地址，写入时逐项取走。
        self.instances_added = instances_added
        # purge vs remove: purge list is for purging on-disk instance
        # object. remove is for purging instance map.
        # 保留完整待删编号，直到进入共享表更新阶段。
        self.instances_removed = instances_removed.copy()
        # 单独消费这份副本，清理专属对象不会丢失后续删键所需的编号。
        self.instances_purge = instances_removed.copy()
        # 完成回调把请求结果和原始增删清单交还文件系统策略。
        self.on_finish_callback = on_finish_callback

    # 实例登记键带有加载器筛选实例时使用的前缀。
    @staticmethod
    def omap_key(instance_id):
        return f'{INSTANCE_ID_PREFIX}{instance_id}'

    # 构造与通知发送端一致的实例专属对象名。
    @staticmethod
    def cephfs_mirror_object_name(instance_id):
        # 实例编号不能为空，空编号只用来表示目录尚未分配。
        assert instance_id != ''
        return f'{MIRROR_OBJECT_PREFIX}.{instance_id}'

    # 从清理退出实例开始处理这组变更。
    def send(self):
        log.info('updating instances')
        # 首轮进入清理阶段，之后由异步回调接续。
        self.send_update()

    # 把专属对象清理作为修改共享实例表的前置步骤。
    def send_update(self):
        self.remove_instance_object()

    # 一次只删除一个专属对象，等完成后再选择下一项。
    def remove_instance_object(self):
        log.debug(f'pending purges: {len(self.instances_purge)}')
        # 没有待清理对象时直接进入登记更新，纯新增请求也走这里。
        if not self.instances_purge:
            # 此时待删登记列表仍保留全部退出实例。
            self.update_instance_map()
            return
        # 从副本尾部取出本轮唯一要清理的实例。
        instance_id = self.instances_purge.pop()
        # 异步删除专属对象，只有提交后的完成结果才由下方回调处理。
        self.ioctx.aio_remove(
            UpdateInstanceRequest.cephfs_mirror_object_name(instance_id), oncomplete=self.handle_remove)

    # 判断专属对象是否已经消失，以决定能否继续清理。
    def handle_remove(self, completion):
        # 读取本次删除的完成码。
        r = completion.get_return_value()
        log.debug(f'handle_remove: r={r}')
        # cephfs-mirror instances remove their respective instance
        # objects upon termination. so we handle ENOENT here. note
        # that when an instance is blocklisted, it wont be able to
        # purge its instance object, so we do it on its behalf.
        # 实例自行退出可能已删对象，只有成功或对象不存在才允许继续。
        if not r == 0 and not r == -errno.ENOENT:
            # 其他错误立即回报，此时尚未提交共享实例表更新。
            self.finish(r)
            return
        # 继续处理剩余实例，最后一次回调会转入共享表更新。
        self.remove_instance_object()

    # 把新增实例的地址记录和退出实例的删键请求合并提交。
    def update_instance_map(self):
        log.debug(f'pending updates: {len(self.instances_added)}+{len(self.instances_removed)}')
        try:
            # 每批使用独立写操作，目标始终是共享镜像对象。
            with rados.WriteOpCtx() as write_op:
                # 按相同顺序收集实例键和二进制记录。
                keys = []
                vals = []
                # 先固定本批新增编号，避免遍历时直接修改原字典。
                instance_ids = list(self.instances_added.keys())[0:MAX_UPDATE]
                # gather updates
                # 逐个取出待写实例并累积本批内容。
                for instance_id in instance_ids:
                    # 该条已进入本批，后续批次不再从工作集取它。
                    data = self.instances_added.pop(instance_id)
                    # 使用登记键而非刚清理过的专属对象名。
                    keys.append(UpdateInstanceRequest.omap_key(instance_id))
                    # 序列化版本和地址，供下次初始化观察器时恢复。
                    vals.append(pickle.dumps(data))
                    # 循环内每次追加当前全部键值，同批较早的键会重复写入。
                    self.ioctx.set_omap(write_op, tuple(keys), tuple(vals))
                # gather deletes
                # 新增项占用额度后，余量留给本批删除。
                slicept = MAX_UPDATE - len(instance_ids)
                # 按实例表前缀生成本轮待移除的登记键。
                removals = [UpdateInstanceRequest.omap_key(instance_id) \
                            for instance_id in self.instances_removed[0:slicept]]
                # 留下超出本批额度的编号供下一次回调处理。
                self.instances_removed = self.instances_removed[slicept:]
                # 将删除登记排在设置新增记录之后。
                self.ioctx.remove_omap_keys(write_op, tuple(removals))
                log.debug(f'applying {len(keys)} updates, {len(removals)} deletes')
                # 提交共享表变更，完成回调只续写登记表，无需再次清理专属对象。
                self.ioctx.operate_aio_write_op(write_op, MIRROR_OBJECT_NAME, oncomplete=self.handle_update)
        # 此处仅捕获实例表组批和提交阶段的 RADOS 异常。
        except rados.Error as e:
            log.error(f'UpdateInstanceRequest.update_instance_map exception: {e}')
            # 向上层报告异常首参的负值，已完成的对象清理不撤销。
            self.finish(-e.args[0])

    # 串行推进实例表批次，首个失败即结束请求。
    def handle_update(self, completion):
        # 取出本批异步写入的结果码。
        r = completion.get_return_value()
        log.debug(f'handle_update: r={r}')
        # 失败时停止发送剩余变更，保留已成功批次的效果。
        if not r == 0:
            self.finish(r)
        # 任一工作集非空时只需继续更新共享表。
        elif self.instances_added or self.instances_removed:
            self.update_instance_map()
        else:
            # 最后一批完成后才报告整组成功。
            self.finish(0)

    # 将清理或登记操作的最终结果交还调用方。
    def finish(self, r):
        log.info(f'finish: r={r}')
        # 上层将实例变更排入收尾队列，当前处理函数未按结果码过滤变更。
        self.on_finish_callback(r)
