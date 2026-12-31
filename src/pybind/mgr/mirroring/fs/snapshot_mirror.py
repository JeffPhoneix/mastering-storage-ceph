import base64
import errno
import json
import logging
import os
import pickle
import re
import stat
import threading
import time
import uuid
from typing import Dict, Any

import cephfs
import rados

from mgr_util import RTimer, CephfsClient, open_filesystem,\
    CephfsConnectionException
from mgr_module import NotifyType
from .blocklist import blocklist
from .notify import Notifier, InstanceWatcher
from .utils import INSTANCE_ID_PREFIX, MIRROR_OBJECT_NAME, Finisher, \
    AsyncOpTracker, get_metadata_pool, norm_path, connect_to_filesystem, \
    disconnect_from_filesystem
from .metrics.cache import (
    COMPLETE_CACHE_MAX, lru_cache_timeout, PARTIAL_CACHE_MAX,
    metrics_for_dir_and_peers, try_get_from_complete)
from .metrics import load as metrics_load
from .exception import MirrorException
from .dir_map.create import create_mirror_object
from .dir_map.load import load_dir_map, load_instances
from .dir_map.update import UpdateDirMapRequest, UpdateInstanceRequest
from .dir_map.policy import Policy
from .dir_map.state_transition import ActionType, State
from .checkpoint import (
    Checkpoint,
    checkpoint_from_snap,
    is_checkpointed,
)

log = logging.getLogger(__name__)

# 策略每轮等待一秒，也用这个间隔限制再均衡重试频率。
CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL = 1

# 每个已启用镜像的文件系统独立维护目录分配、实例探测和在途请求。
class FSPolicy:
    # 将观察器报告的成员变化转交所属文件系统的策略。
    class InstanceListener(InstanceWatcher.Listener):
        # 监听器随策略创建，供后续启动的观察器调用。
        def __init__(self, fspolicy):
            # 保留所属策略，避免跨文件系统更新实例表。
            self.fspolicy = fspolicy

        # 接收新增和移除实例各自的编号到地址映射。
        def handle_instances(self, added, removed):
            # 观察器仍持有自己的锁，策略层在此发起实例变更。
            self.fspolicy.update_instances(added, removed)

    # 建立本池的调度资源，持久化状态稍后由初始化入口装入。
    def __init__(self, mgr, ioctx):
        # 管理器负责向监视器提交实例地址封禁命令。
        self.mgr = mgr
        # 目录和实例请求共用该元数据池上下文。
        self.ioctx = ioctx
        # 此列表在本类中没有后续读写，待调度路径另行保存。
        self.pending = []
        # 目录状态、实例归属和迁移选择由内部策略维护。
        self.policy = Policy()
        # 串行化定时调度、命令修改和异步完成对本池状态的访问。
        self.lock = threading.Lock()
        # 新增目录时用此条件等待初始映射请求回调。
        self.cond = threading.Condition(self.lock)
        # 待执行路径按追加顺序留到定时器下一轮处理。
        self.dir_paths = []
        # 用请求编号持有异步更新对象，完成处理时删除对应项。
        self.async_requests = {}
        # 将映射写入结果转交专用线程，避免在底层回调中直接重入策略锁。
        self.finisher = Finisher()
        # 关闭时等待已登记的映射请求和目录通知完成。
        self.op_tracker = AsyncOpTracker()
        # 定向通知通过实例专属对象发送。
        self.notifier = Notifier(ioctx)
        # 实例变化经监听器回到当前策略。
        self.instance_listener = FSPolicy.InstanceListener(self)
        # 恢复实例表后才创建观察器，空值表示尚未启动探测。
        self.instance_watcher = None
        # 关闭标志让已进入回调的工作跳过后续调度。
        self.stopping = threading.Event()
        # 周期定时器同时推进目录动作和到期的再均衡。
        self.timer_task = RTimer(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL,
                                 self.process_updates)
        # 定时器在构造阶段启动，首次触发前并未在这里等待映射装载。
        self.timer_task.start()
        # Deferred rebalance deadline checked by timer_task / process_updates().
        # None means no retry is pending. Clearing this does NOT abort in-flight
        # directory SHUFFLING — it only drops a future policy.rebalance() retry.
        # 空值表示没有预约重试，否则保存按秒计算的绝对时刻。
        self.rebalance_at = None

    # 将可立即推进的路径追加到本池队列，不在调用线程执行动作。
    def schedule_action(self, dir_paths):
        # 批量追加保留原顺序，此处不去重。
        self.dir_paths.extend(dir_paths)

    # 取消未来的均衡检查，已排入目录状态机的迁移仍继续。
    def _clear_rebalance_at(self):
        """Drop a pending deferred rebalance retry only.

        Active directory SHUFFLING transitions continue unaffected.
        """
        self.rebalance_at = None

    # 用相对等待秒数覆盖下次再均衡的截止时刻。
    def _schedule_rebalance_at(self, delay):
        """Request a deferred rebalance after delay seconds via timer_task."""
        # 关闭期间不再建立新的重试期限。
        if self.stopping.is_set():
            return
        # Clamp so we never schedule a non-positive wait.
        # 至少等待一个调度周期，避免非正延迟反复触发。
        delay = max(float(delay), float(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL))
        # 记录绝对时间，由周期任务检查是否到期。
        self.rebalance_at = time.time() + delay
        log.info(f'scheduling deferred rebalance in {delay:.1f}s')

    # 根据负载差、迁移冷却时间和本轮选取结果决定是否复查。
    def _maybe_schedule_rebalance(self, just_shuffled=False):
        """Arm deferred rebalance if the map is still uneven.

        Re-arm rules (avoid infinite / tight loops):
        - Balanced (max-min <= 1): clear any pending deadline.
        - Still throttled: wait throttle_remaining() so we align with mapped_time.
        - Just scheduled SHUFFLING dirs: counts stay uneven until UNMAP; recheck
          shortly so we can stop once transitions finish.
        - Idle, unthrottled, shuffle picked nothing: do NOT spin every 1s —
          wait for the next instance add/remove.
        """
        # 停机或存活实例间目录数之差已不超过一时撤销预约。
        if self.stopping.is_set() or not self.policy.needs_rebalance():
            self._clear_rebalance_at()
            return
        # 取各目录尚余冷却秒数的最大值。
        remaining = self.policy.throttle_remaining()
        # 仍有目录在冷却期内时优先等到该期限。
        if remaining > 0:
            self._schedule_rebalance_at(remaining)
        # 刚排入迁移时旧归属可能仍计入负载，下一轮再核对。
        elif just_shuffled:
            # In-flight shuffle; poll soon, then stop once needs_rebalance is false.
            self._schedule_rebalance_at(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL)
        else:
            # 无冷却限制也没有选出目录时，等待成员变化再触发。
            self._clear_rebalance_at()
            log.warning('directory map still uneven but no shuffle candidates '
                        'and throttle elapsed; waiting for instance change')

    # 在调度锁内重新计算到期时仍需要迁移的目录。
    def _handle_rebalance(self):
        """Deferred retry of directory shuffle after throttle allows.

        Caller must hold self.lock (invoked from process_updates upkeep).
        """
        # 关闭已开始时不再提交迁移。
        if self.stopping.is_set():
            return
        # 等待期间其他动作可能已经消除负载差。
        if not self.policy.needs_rebalance():
            log.debug('deferred rebalance: already balanced')
            return
        # 复用实例加入时的选取逻辑，但不新增实例。
        schedules = self.policy.rebalance()
        # 只把当前可推进的迁移放进目录队列。
        if schedules:
            log.info(f'deferred rebalance remapping: {schedules}')
            self.schedule_action(schedules)
        # 根据本次结果决定下一次检查时间。
        self._maybe_schedule_rebalance(just_shuffled=bool(schedules))

    def get_live_instance_ids(self):
        watcher = self.instance_watcher
        if watcher is None:
            return None
        with watcher.lock:
            return frozenset(str(instance_id) for instance_id in watcher.instances)

    # 在同一临界区内恢复目录状态并建立实例探测基线。
    def init(self, dir_mapping, instances):
        # 持有本池锁，使定时器无法在恢复到一半时推进目录。
        with self.lock:
            # 根据持久化的实例编号和清理标志恢复目录所处阶段。
            self.policy.init(dir_mapping)
            # we'll schedule action for all directories, so don't bother capturing
            # directory names here.
            # 首次装载会识别仍被目录引用但已不在实例表中的编号。
            self.policy.add_instances(list(instances.keys()), initial_update=True)
            # 从已知地址开始探测，后续变化经监听器回传。
            self.instance_watcher = InstanceWatcher(self.ioctx, instances,
                                                    self.instance_listener)
            # 所有恢复出的目录都要重新驱动，包括尚未分配和正在删除的目录。
            self.schedule_action(list(dir_mapping.keys()))

    # 停止周期调度，再等实例探测结束和已登记的异步工作收尾。
    def shutdown(self):
        # 先与调度线程互斥发布停止状态。
        with self.lock:
            log.debug('FSPolicy.shutdown')
            # 回调取得策略锁后可据此跳过新的状态推进。
            self.stopping.set()
            # 撤销尚未触发的均衡重试。
            self._clear_rebalance_at()
            log.debug('canceling update timer task')
            # 取消定时等待，已被唤醒的任务仍需检查停止标志。
            self.timer_task.cancel()
            log.debug('update timer task canceled')
        # 释放策略锁后再等观察器，避免它持观察器锁回调时等待本锁。
        if self.instance_watcher:
            log.debug('stopping instance watcher')
            # 仍持续应答的实例会使等待继续。
            self.instance_watcher.wait_and_stop()
            log.debug('stopping instance watcher')
        # 观察器停止后再等它最后提交的实例更新和其他在途操作。
        self.op_tracker.wait_for_ops()
        log.debug('FSPolicy.shutdown done')

    # 在完成线程中回收目录映射请求并转交整批结果。
    def handle_update_mapping(self, updates, removals, request_id, callback, r):
        log.info(f'handle_update_mapping: {updates} {removals} {request_id} {callback} {r}')
        # 持锁恢复请求与目录队列的一致视图。
        with self.lock:
            try:
                # 先移除请求引用，再运行可能唤醒命令线程的回调。
                self.async_requests.pop(request_id)
                # 有后续处理时将更新路径、删除路径和返回码一起交回。
                if callback:
                    callback(updates, removals, r)
            finally:
                # 即使回调抛错也核销本次请求。
                self.op_tracker.finish_async_op()

    # 在实例更新请求结束后按成员变化重新安排目录。
    def handle_update_instances(self, instances_added, instances_removed, request_id, r):
        log.info(f'handle_update_instances: {instances_added} {instances_removed} {request_id} {r}')
        # 与定时器互斥修改实例归属和待执行目录。
        with self.lock:
            try:
                # 按请求编号回收对象，此处未按返回码区分更新成功与失败。
                self.async_requests.pop(request_id)
                # 关闭期间只做请求收尾，不再改变目录分配。
                if self.stopping.is_set():
                    log.debug(f'handle_update_instances: policy shutting down')
                    return
                # Instance set changed: drop any stale deferred retry. This does
                # not cancel in-flight SHUFFLING; remove_instances/add_instances
                # below continue to own those transitions.
                # 旧期限依据此前的实例集合计算，成员变化后重新评估。
                self._clear_rebalance_at()

                # 合并故障迁移和新增实例带来的调度结果。
                schedules = []
                # 先处理离线实例，避免后续均衡仍把它们作为目标。
                if instances_removed:
                    # Forced failover shuffle for dirs on the dead instance.
                    # 强制迁移失联实例上的目录，已在解除关联的目录除外。
                    schedules.extend(self.policy.remove_instances(instances_removed))
                # 再按新的存活实例集合计算分配。
                if instances_added:
                    # Least-load shuffle; may be empty if dirs are still throttled
                    # after a recent failover remap.
                    # 新增实例也可能让此前无目标的目录恢复推进。
                    schedules.extend(self.policy.add_instances(instances_added))
                # 将两类可执行路径一并交给周期任务。
                self.schedule_action(schedules)

                # If still uneven (typical: daemon rejoins within the throttle
                # window after failover), schedule a retry aligned to
                # mapped_time rather than leaving a permanent imbalance.
                # timer_task / process_updates() picks this up when due.
                # 若负载仍不均，按冷却期限或本轮迁移情况预约复查。
                self._maybe_schedule_rebalance(just_shuffled=bool(schedules))
            finally:
                # 关闭早退和正常完成都必须归还在途计数。
                self.op_tracker.finish_async_op()

    # 把一批目录更新和删除封装成一个可跟踪的异步请求。
    def update_mapping(self, update_map, removals, callback=None):
        log.info(f'updating directory map: {len(update_map)}+{len(removals)} updates')
        # 以独立编号关联请求对象与最终回调。
        request_id = str(uuid.uuid4())
        # 底层请求结束时只负责移交结果，策略处理稍后执行。
        def async_callback(r):
            # 保留原始路径集合，使分批写入后仍能逐目录推进状态。
            self.finisher.queue(self.handle_update_mapping,
                                [list(update_map.keys()), removals, request_id, callback, r])
        # 请求会逐批取走条目，因此交给它可消耗的副本。
        request = UpdateDirMapRequest(self.ioctx, update_map.copy(), removals.copy(), async_callback)
        # 在发送前保留请求，防止快速完成时找不到登记项。
        self.async_requests[request_id] = request
        # 整个分批请求只登记一次，最终回调处理完才核销。
        self.op_tracker.start_async_op()
        log.debug(f'async request_id: {request_id}')
        # 启动对象映射写入，返回不代表所有批次已完成。
        request.send()

    # 按探测差量隔离失联地址并更新持久化实例表。
    def update_instances(self, added, removed):
        logging.debug(f'update_instances: added={added}, removed={removed}')
        # 对每个移除项使用观察器最后一次记录的地址。
        for instance_id, addr in removed.items():
            log.info(f'blocklisting instance_id: {instance_id} addr: {addr}')
            # 在取得策略锁前请求封禁，返回码非零也不会阻止后续删除。
            blocklist(self.mgr, addr)
        # 持锁登记更新请求，与关闭和完成处理互斥。
        with self.lock:
            # 新增项需要完整记录，删除项只需要编号。
            instances_added = {}
            instances_removed = []
            # 将新增地址包装为可从对象映射恢复的版本化记录。
            for instance_id, addr in added.items():
                instances_added[instance_id] = {'version': 1, 'addr': addr}
            # 移除列表同时用于删除实例对象和实例表键。
            instances_removed = list(removed.keys())
            # 单独分配请求编号，允许多轮探测的更新同时在途。
            request_id = str(uuid.uuid4())
            # 将底层结果移交给完成线程，避免在发送栈内再次取策略锁。
            def async_callback(r):
                # 传递本轮成员编号，供完成处理调整内存中的分配。
                self.finisher.queue(self.handle_update_instances,
                                    [list(instances_added.keys()), instances_removed, request_id, r])
            # blacklisted instances can be removed at this point. remapping directories
            # mapped to blacklisted instances on module startup is handled in policy
            # add_instances().
            # 请求先逐个删除离线实例对象，再分批改写共享实例表。
            request = UpdateInstanceRequest(self.ioctx, instances_added.copy(),
                                            instances_removed.copy(), async_callback)
            # 保留请求直到完成线程按编号取走。
            self.async_requests[request_id] = request
            log.debug(f'async request_id: {request_id}')
            # 在开始删除对象前登记整个请求。
            self.op_tracker.start_async_op()
            # 发送后由最终回调负责触发目录调度。
            request.send()

    # 按同一个完成结果分别推进本批受影响的目录。
    def continue_action(self, updates, removals, r):
        log.debug(f'continuing action: {updates}+{removals} r={r}')
        # 已关闭的策略不再排入后续动作。
        if self.stopping.is_set():
            log.debug('continue_action: policy shutting down')
            return
        schedules = []
        # 逐项处理映射写入或单个实例通知的结果。
        for dir_path in updates:
            # 失败通常重排原动作，对已判死实例的通知失败则允许继续转换。
            schedule = self.policy.finish_action(dir_path, r)
            # 仅在仍有待执行动作时保留路径。
            if schedule:
                schedules.append(dir_path)
        # 删除映射的目录也须完成当前转换，才能执行相应清理。
        for dir_path in removals:
            # 将批次返回码交由目录状态机决定重试或结束。
            schedule = self.policy.finish_action(dir_path, r)
            # 需要后续转换的删除项与更新项一起排队。
            if schedule:
                schedules.append(dir_path)
        # 交给下一轮调度，避免在完成回调里递归发送。
        self.schedule_action(schedules)

    # 普通目录通知的应答驱动目录状态机。
    def handle_peer_ack(self, dir_path, r):
        log.info(f'handle_peer_ack: {dir_path} r={r}')
        # 与周期任务互斥消费该目录的动作结果。
        with self.lock:
            try:
                # 停机时丢弃后续动作，仍执行计数收尾。
                if self.stopping.is_set():
                    log.debug(f'handle_peer_ack: policy shutting down')
                    return
                # 把通知返回码作为单个目录的动作结果。
                self.continue_action([dir_path], [], r)
            finally:
                # 每次已回调的通知核销一次登记。
                self.op_tracker.finish_async_op()

    # 检查点刷新借用接管消息，回调只负责结束在途跟踪。
    def handle_checkpoint_acquire_ack(self, dir_path, r):
        """Ack for checkpoint refresh acquire; does not advance the policy state machine."""
        log.debug(f'handle_checkpoint_acquire_ack: {dir_path} r={r}')
        # 与关闭路径串行检查停止状态。
        with self.lock:
            try:
                # 停机时同样经过最终计数清理。
                if self.stopping.is_set():
                    log.debug('handle_checkpoint_acquire_ack: policy shutting down')
                    return
            finally:
                # 无论通知结果如何都不会在这里改变目录状态或检查点状态。
                self.op_tracker.finish_async_op()

    # 周期性收集目录状态机给出的动作，分成映射写入和实例通知两路提交。
    def process_updates(self):
        # 构造接管消息，让目标实例把目录交给各对端的回放器。
        def acquire_message(dir_path):
            return json.dumps({'dir_path': dir_path,
                               'mode': 'acquire'
                               })
        # 构造释放消息，区分普通迁移和用户要求的清理。
        def release_message(dir_path, purging=False):
            msg = {'dir_path': dir_path,
                   'mode': 'release'}
            # 只有删除目录时才附加清理标志，供回放器清除持久化同步记录。
            if purging:
                msg['purging'] = True
            return json.dumps(msg)
        # 锁住本轮取动作、提交和清空队列的全过程，回调稍后才能追加新路径。
        with self.lock:
            # 定时器取消时仍可能唤醒，先检查策略是否已关闭。
            if self.stopping.is_set():
                return
            # Upkeep: deferred instance-level rebalance when throttle allows.
            # 即使队列为空也先检查再均衡期限，重试本身可以产生新动作。
            if (self.rebalance_at is not None
                    and time.time() >= self.rebalance_at):
                # 先消费旧期限，让本次处理可以重新预约。
                self.rebalance_at = None
                # 根据当前负载重新挑选目录。
                self._handle_rebalance()
            # 没有待推进路径时无需创建写请求。
            if not self.dir_paths:
                return
            # 以路径聚合待写入的版本化映射记录。
            update_map = {}
            # 删除操作只需保留路径键。
            removals = []
            # 按路径记录目标实例和通知正文。
            notifies = {}
            # 本轮没有向这个局部列表追加清理项。
            instance_purges = []
            # 每个待调度路径只取当前阶段要求的动作。
            for dir_path in self.dir_paths:
                # 启动动作可能先分配实例，须在其后读取归属。
                action_type = self.policy.start_action(dir_path)
                # 获取本次消息或映射写入所需的实例、时间和清理标志。
                lookup_info = self.policy.lookup(dir_path)
                log.debug(f'processing action: dir_path: {dir_path}, lookup_info: {lookup_info}, action_type: {action_type}')
                # 暂时没有可执行动作的路径不发请求。
                if action_type == ActionType.NONE:
                    continue
                # 映射更新要保存目标编号及映射时间，便于重新装载。
                elif action_type == ActionType.MAP_UPDATE:
                    # take care to not overwrite purge status
                    update_map[dir_path] = {'version': 1,
                                            'instance_id': lookup_info['instance_id'],
                                            'last_shuffled': lookup_info['mapped_time']
                    }
                    # 正在删除的目录必须保留标志，避免恢复时重新接管。
                    if lookup_info['purging']:
                        update_map[dir_path]['purging'] = 1
                # 解除映射时只删除对应对象映射键。
                elif action_type == ActionType.MAP_REMOVE:
                    removals.append(dir_path)
                # 将接管消息定向送到刚查得的实例。
                elif action_type == ActionType.ACQUIRE:
                    notifies[dir_path] = (lookup_info['instance_id'], acquire_message(dir_path))
                # 释放消息仍发往当前持有者，并带上是否清理的语义。
                elif action_type == ActionType.RELEASE:
                    notifies[dir_path] = (lookup_info['instance_id'],
                                          release_message(dir_path,
                                                          lookup_info['purging']))
            # 仅在有持久化变更时提交批量请求。
            if update_map or removals:
                # 整批请求完成后将返回码交回各目录的状态机。
                self.update_mapping(update_map, removals, callback=self.continue_action)
            # 每条实例通知独立等待自己的完成回调。
            for dir_path, message in notifies.items():
                # 先记在途数，再让通知有机会完成。
                self.op_tracker.start_async_op()
                # 同步提交若抛异常，这里没有补扣计数或继续清空队列的分支。
                self.notifier.notify(dir_path, message, self.handle_peer_ack)
            # 本轮提交结束后清空待办，回调取得锁后再加入下一步路径。
            self.dir_paths.clear()

    # 接受新增跟踪请求，等待初始映射回调后才排入目录分配。
    def add_dir(self, dir_path):
        # 在同一把锁下检查现有归属并建立初始状态。
        with self.lock:
            # 先区分正在删除与已正常跟踪的目录。
            lookup_info = self.policy.lookup(dir_path)
            if lookup_info:
                # 正在移除的路径允许调用方稍后重试。
                if lookup_info['purging']:
                    raise MirrorException(-errno.EAGAIN, f'remove in-progress for {dir_path}')
                else:
                    # 普通重复添加返回已存在。
                    raise MirrorException(-errno.EEXIST, f'directory {dir_path} is already tracked')
            # 内部策略还会拒绝与已跟踪目录存在祖先或子树关系的路径。
            schedule = self.policy.add_dir(dir_path)
            # 未产生可立即执行的动作时直接返回。
            if not schedule:
                return
            # 空实例编号和零时间表示尚未分配，重载时可从关联阶段继续。
            update_map = {dir_path: {'version': 1, 'instance_id': '', 'last_shuffled': 0.0}}
            # 本次调用用单独的完成标志区分共享条件上的其他唤醒。
            updated = False
            # 在持有策略锁的映射完成处理中唤醒命令线程。
            def update_safe(updates, removals, r):
                nonlocal updated
                # 此处只标记回调已到达，没有检查写入返回码。
                updated = True
                self.cond.notifyAll()
            # 提交初始记录，稍后的实例选择由定时任务执行。
            self.update_mapping(update_map, [], callback=update_safe)
            # 等待时释放策略锁，完成线程才能取得同一把锁并更新标志。
            self.cond.wait_for(lambda: updated)
            # 醒来后把路径交给调度器，命令返回时仍可能尚未分配实例。
            self.schedule_action([dir_path])

    # 先请求写入清理标志，再让状态机解除目录关联。
    def remove_dir(self, dir_path):
        # 等待写回调期间仍持有策略锁，防止其他动作改写当前归属。
        with self.lock:
            # 从现有记录取得即将保留的实例和映射时间。
            lookup_info = self.policy.lookup(dir_path)
            # 未跟踪的路径没有可删除的映射。
            if not lookup_info:
                raise MirrorException(-errno.ENOENT, f'directory {dir_path} id not tracked')
            # 已进入清理流程时拒绝重复移除。
            if lookup_info['purging']:
                raise MirrorException(-errno.EINVAL, f'directory {dir_path} is under removal')
            # 沿用原归属并标记正在清理，恢复时可据此继续解除关联。
            update_map = {dir_path: {'version': 1,
                                     'instance_id': lookup_info['instance_id'],
                                     'last_shuffled': lookup_info['mapped_time'],
                                     'purging': 1}}
            # 仅等待本次写请求的回调到达。
            updated = False
            # 使用独立锁通知完成，避免回调争用命令线程仍持有的策略锁。
            sync_lock = threading.Lock()
            # 此条件只保护本次请求的完成标志。
            sync_cond = threading.Condition(sync_lock)
            # 直接接收底层完成结果，不经需要策略锁的完成线程。
            def update_safe(r):
                # 修改标志与唤醒等待者由同一把局部锁保护。
                with sync_lock:
                    nonlocal updated
                    # 写入失败也会置位，这条路径没有按返回码中止移除。
                    updated = True
                    sync_cond.notifyAll()
            # 单独构造请求，以便回调只依赖局部同步对象。
            request = UpdateDirMapRequest(self.ioctx, update_map.copy(), [], update_safe)
            # 提交带清理标志的映射更新。
            request.send()
            # 回调可能已经执行，取得局部锁后先检查标志。
            with sync_lock:
                # 等待时仅释放局部锁，继续阻止周期任务处理该目录。
                sync_cond.wait_for(lambda: updated)
            # 由策略决定立即解除关联还是等当前转换结束。
            schedule = self.policy.remove_dir(dir_path)
            # 仅对能立即开始的动作主动排队。
            if schedule:
                self.schedule_action([dir_path])

    def status(self, dir_path):
        with self.lock:
            res = self.policy.dir_status(dir_path)
            return 0, json.dumps(res, indent=4, sort_keys=True), ''

    def summary(self):
        with self.lock:
            res = self.policy.instance_summary()
            return 0, json.dumps(res, indent=4, sort_keys=True), ''

# 依据管理器缓存的文件系统映射维护各池策略，并承接镜像命令。
class FSSnapshotMirror:
    # 监视器配置键按本地文件系统和对端编号分隔连接配置。
    PEER_CONFIG_KEY_PREFIX = "cephfs/mirror/peer"

    # 模块实例化时从当前文件系统映射恢复镜像策略。
    def __init__(self, mgr):
        # 保存管理器接口，用于读取集群映射、配置和发送监视器命令。
        self.mgr = mgr
        # 本地元数据池使用管理器已有的集群连接。
        self.rados = mgr.rados
        # 按文件系统名索引已初始化的策略。
        self.pool_policy = {}
        # 先读取当前映射，后续由文件系统映射通知触发重读。
        self.fs_map = self.mgr.get('fs_map')
        # 外层锁保护映射替换与策略表增删，目录调度另有每池锁。
        self.lock = threading.Lock()
        # 启动时也要为已经启用镜像的文件系统装入策略。
        self.refresh_pool_policy()
        # 本地访问通过该客户端的连接池借用文件系统句柄。
        self.local_fs = CephfsClient(mgr)
        # 传入查询函数，使检查点操作按客户端配置定位快照目录。
        self.checkpoint = Checkpoint(self._client_snapdir)

    # 接收模块转发的通知，变更内容从管理器缓存重新获取。
    def notify(self, notify_type: NotifyType):
        log.debug(f'got notify type {notify_type}')
        # 只在文件系统映射更新时重算镜像策略集合。
        if notify_type == NotifyType.fs_map:
            # 在同一临界区内替换映射并处理新增和移除的策略。
            with self.lock:
                # 通知没有携带完整映射，重新读取当前版本。
                self.fs_map = self.mgr.get('fs_map')
                # 已持外层锁，直接调用不再取锁的刷新入口。
                self.refresh_pool_policy_locked()

    # 把对端记录中的完整客户端实体名与集群名拼成匹配用的规格。
    @staticmethod
    def make_spec(client_name, cluster_name):
        return f'{client_name}@{cluster_name}'

    # 将命令中的对端规格拆为连接所需的用户编号和集群名。
    @staticmethod
    def split_spec(spec):
        try:
            # 要求恰好分出实体名和集群名两部分。
            client_id, cluster_name = spec.split('@')
            # 去掉点号前的实体类型，供远端连接使用。
            _, client_name = client_id.split('.')
            return client_name, cluster_name
        # 分隔结果无法按两项解包时报告参数错误。
        except ValueError:
            raise MirrorException(-errno.EINVAL, f'invalid cluster spec {spec}')

    # 按文件系统名查询映射中的文件系统编号。
    @staticmethod
    def get_filesystem_id(filesystem, fs_map):
        # 遍历给定映射，匹配后取文件系统条目自身的编号。
        for fs in fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return fs['id']
        # 名称未匹配时返回空值。
        return None

    # 组成对端连接配置的存取键，新增和移除必须使用相同路径。
    @staticmethod
    def peer_config_key(filesystem, peer_uuid):
        return f'{FSSnapshotMirror.PEER_CONFIG_KEY_PREFIX}/{filesystem}/{peer_uuid}'

    # 通过监视器配置存储保存或删除对端连接参数。
    def config_set(self, key, val=None):
        """set or remove a key from mon config store"""
        # 只有真值才触发写入，空字符串也会进入删除分支。
        if val:
            cmd = {'prefix': 'config-key set',
                   'key': key, 'val': val}
        else:
            # 不传值时移除该键，供删除对端及添加失败时清理。
            cmd = {'prefix': 'config-key rm',
                   'key': key}
        # 等待监视器返回后再继续对端变更。
        r, outs, err = self.mgr.mon_command(cmd)
        # 写入或删除失败统一转换为参数错误。
        if r < 0:
            log.error(f'mon command to set/remove config-key {key} failed: {err}')
            raise Exception(-errno.EINVAL)

    # 读取对端连接信息，允许没有单独保存连接配置的对端。
    def config_get(self, key):
        """fetch a config key value from mon config store"""
        cmd = {'prefix': 'config-key get', 'key': key}
        # 从监视器取回此前写入的配置内容。
        r, outs, err = self.mgr.mon_command(cmd)
        # 键不存在以外的负返回码会中止当前操作。
        if r < 0 and not r == -errno.ENOENT:
            log.error(f'mon command to get config-key {key} failed: {err}')
            raise Exception(-errno.EINVAL)
        # 缺键时返回空配置，远端连接将按集群名读取文件配置。
        val = {}
        # 只有查询成功才按 JSON 解析返回值。
        if r == 0:
            val = json.loads(outs)
        return val

    # 在当前映射中检查文件系统是否存在，与是否开启镜像分开判断。
    def filesystem_exist(self, filesystem):
        # 逐个对照元数据服务映射中的文件系统名。
        for fs in self.fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return True
        # 遍历未命中时由命令入口报告名称不存在。
        return False

    # 以非空镜像信息筛选应当拥有策略的文件系统名。
    def get_mirrored_filesystems(self):
        return [fs['mdsmap']['fs_name'] for fs in self.fs_map['filesystems'] if fs.get('mirror_info', None)]

    # 从已启用镜像的文件系统中取出按对端编号索引的记录。
    def get_filesystem_peers(self, filesystem):
        """To be used when mirroring in enabled for the filesystem"""
        # 按文件系统名称查找对应的镜像信息。
        for fs in self.fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return fs['mirror_info']['peers']
        # 映射中没有该文件系统时返回空值。
        return None

    # 检查当前对端集合中是否已有相同连接规格和远端文件系统。
    def peer_exists(self, filesystem, remote_cluster_spec, remote_fs_name):
        # 只在指定本地文件系统的对端内查重。
        peers = self.get_filesystem_peers(filesystem)
        # 逐个提取远端实体、集群和文件系统名。
        for _, rem in peers.items():
            remote = rem['remote']
            # 还原为命令使用的规格再比较。
            spec = FSSnapshotMirror.make_spec(remote['client_name'], remote['cluster_name'])
            # 规格和目标文件系统均相同才视作重复。
            if spec == remote_cluster_spec and remote['fs_name'] == remote_fs_name:
                return True
        # 遍历结束仍未命中时允许进入新增流程。
        return False

    # 读取文件系统根目录上的镜像来源标记。
    @staticmethod
    def get_mirror_info(fs):
        try:
            # 从扩展属性读取源集群和源文件系统的组合标识。
            val = fs.getxattr('/', 'ceph.mirror.info')
            # 按写入格式校验集群标识和十进制文件系统编号。
            match = re.search(r'^cluster_id=([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}) fs_id=(\d+)$',
                              val.decode('utf-8'))
            # 两项都能提取时将文件系统编号转为整数供身份比较。
            if match and len(match.groups()) == 2:
                return {'cluster_id': match.group(1),
                        'fs_id': int(match.group(2))
                        }
            # 属性存在但格式不合法时拒绝推断来源。
            raise MirrorException(-errno.EINVAL, 'invalid ceph.mirror.info value format')
        # 保留底层错误码，让调用方能区分属性缺失与读取失败。
        except cephfs.Error as e:
            raise MirrorException(-e.errno, 'error fetching ceph.mirror.info xattr')

    # 在目标根目录登记来源，已有标记时仅接受相同来源。
    @staticmethod
    def set_mirror_info(local_cluster_id, local_fsid, remote_fs):
        log.info(f'setting {local_cluster_id}::{local_fsid} on remote')
        try:
            # 以独占创建方式写入，避免覆盖另一个来源的标记。
            remote_fs.setxattr('/', 'ceph.mirror.info',
                               f'cluster_id={local_cluster_id} fs_id={local_fsid}'.encode('utf-8'), os.XATTR_CREATE)
        except cephfs.Error as e:
            # 属性已存在时回读核对，允许相同来源重复登记。
            if e.errno == errno.EEXIST:
                try:
                    # 从实际挂载的目标读取当前来源。
                    mi = FSSnapshotMirror.get_mirror_info(remote_fs)
                    cluster_id = mi['cluster_id']
                    fs_id = mi['fs_id']
                    # 集群和文件系统编号必须同时相同才能沿用已有标记。
                    if not (cluster_id == local_cluster_id and fs_id == local_fsid):
                        raise MirrorException(-errno.EEXIST, f'peer mirrorred by: (cluster_id: {cluster_id}, fs_id: {fs_id})')
                # 读取异常和上面的来源冲突都会被转换为同一占用错误。
                except MirrorException:
                    # if mirror info cannot be fetched for some reason, let's just
                    # fail.
                    raise MirrorException(-errno.EEXIST, f'already an active peer')
            else:
                log.error(f'error setting mirrored fsid: {e}')
                # 其他写属性失败按原错误码向上报告。
                raise Exception(-e.errno)

    # 用对端编号从本地文件系统映射中解析远端连接目标。
    def resolve_peer(self, fs_name, peer_uuid):
        # 先限定对端所属的文件系统。
        peers = self.get_filesystem_peers(fs_name)
        # 只取编号匹配的远端信息。
        for peer, rem in peers.items():
            if peer == peer_uuid:
                return rem['remote']
        # 未找到时让清理路径跳过远端访问。
        return None

    # 在删除本地对端记录前用现有连接信息清除目标上的来源标记。
    def purge_mirror_info(self, local_fs_name, peer_uuid):
        log.debug(f'local fs={local_fs_name} peer_uuid={peer_uuid}')
        # resolve the peer to its spec
        # 此时仍可从当前映射解析对端。
        rem = self.resolve_peer(local_fs_name, peer_uuid)
        # 找不到对端时不访问远端，调用方仍会请求监视器删除记录。
        if not rem:
            return
        log.debug(f'peer_uuid={peer_uuid} resolved to {rem}')
        # 远端连接需要不带实体类型的用户编号。
        _, client_name = rem['client_name'].split('.')

        # fetch auth details from config store
        # 按本地文件系统和对端编号读取认证配置。
        remote_conf = self.config_get(FSSnapshotMirror.peer_config_key(local_fs_name, peer_uuid))
        # 使用映射中的目标文件系统名建立临时挂载。
        remote_cluster, remote_fs = connect_to_filesystem(client_name,
                                                          rem['cluster_name'],
                                                          rem['fs_name'], 'remote', conf_dct=remote_conf)
        try:
            # 直接删除根属性，此处没有再次比对来源编号。
            remote_fs.removexattr('/', 'ceph.mirror.info')
        except cephfs.Error as e:
            # 仅忽略不存在这一错误码，其他删除错误会中止后续对端移除。
            if not e.errno == errno.ENOENT:
                log.error('error removing mirror info')
                raise Exception(-e.errno)
        finally:
            # 删除成功或异常都按顺序关闭远端挂载及集群连接。
            disconnect_from_filesystem(rem['cluster_name'], rem['fs_name'], remote_cluster, remote_fs)

    # 核验两端身份和镜像方向后再在目标上写入来源。
    def verify_and_set_mirror_info(self, local_fs_name, remote_cluster_spec, remote_fs_name, remote_conf={}):
        log.debug(f'local fs={local_fs_name} remote={remote_cluster_spec}/{remote_fs_name}')

        # 将客户端实体和集群名分开用于远端连接。
        client_name, cluster_name = FSSnapshotMirror.split_spec(remote_cluster_spec)
        # 用传入的引导配置或本地配置挂载目标。
        remote_cluster, remote_fs = connect_to_filesystem(client_name, cluster_name, remote_fs_name,
                                                          'remote', conf_dct=remote_conf)
        try:
            # 分别读取两端实际连接的集群标识，不能只凭站点名称判断。
            local_cluster_id = self.rados.get_fsid()
            remote_cluster_id = remote_cluster.get_fsid()
            log.debug(f'local_cluster_id={local_cluster_id} remote_cluster_id={remote_cluster_id}')
            # 引导配置带有集群标识时才校验目标是否与令牌一致。
            if 'fsid' in remote_conf:
                # 标识不一致就退出，不修改目标属性。
                if not remote_cluster_id == remote_conf['fsid']:
                    raise MirrorException(-errno.EINVAL, 'FSID mismatch between bootstrap token and remote cluster')

            # 文件系统编号只在所属集群内有意义，后面要成对比较。
            local_fscid = remote_fscid = None
            # 从本地连接池借用源句柄，离开上下文时归还。
            with open_filesystem(self.local_fs, local_fs_name) as local_fsh:
                # 从实际挂载取得两端文件系统编号。
                local_fscid = local_fsh.get_fscid()
                remote_fscid = remote_fs.get_fscid()
                log.debug(f'local_fscid={local_fscid} remote_fscid={remote_fscid}')
                # 初始按本地尚无来源记录处理。
                mi = None
                try:
                    # 检查本地是否已在接收该远端文件系统的镜像。
                    mi = FSSnapshotMirror.get_mirror_info(local_fsh)
                except MirrorException as me:
                    # 只有属性缺失允许继续，其他读取异常统一报告参数错误。
                    if me.args[0] != -errno.ENODATA:
                        raise Exception(-errno.EINVAL)
                # 本地来源正是拟添加的目标时拒绝建立反向关系。
                if mi and mi['cluster_id'] == remote_cluster_id and mi['fs_id'] == remote_fscid:
                    raise MirrorException(-errno.EINVAL, f'file system is an active peer for file system: {remote_fs_name}')

            # 两端集群和文件系统编号都相同意味着指向自身。
            if local_cluster_id == remote_cluster_id and local_fscid == remote_fscid:
                raise MirrorException(-errno.EINVAL, "'Source and destination cluster fsid and "\
                                      "file-system name can't be the same")
            # 验证通过后把本地身份写在远端，供后续添加时查重。
            FSSnapshotMirror.set_mirror_info(local_cluster_id, local_fscid, remote_fs)
        finally:
            # 核验失败、写入失败或正常结束都关闭临时连接。
            disconnect_from_filesystem(cluster_name, remote_fs_name, remote_cluster, remote_fs)

    # 为新出现的镜像文件系统从元数据池重建策略。
    def init_pool_policy(self, filesystem):
        # 按缓存映射定位保存控制对象的元数据池。
        metadata_pool_id = get_metadata_pool(filesystem, self.fs_map)
        # 此处用真值检查，空值和编号零都会被拒绝。
        if not metadata_pool_id:
            log.error(f'cannot find metadata pool-id for filesystem {filesystem}')
            raise Exception(-errno.EINVAL)
        try:
            # 按池编号打开上下文，后续探测与映射操作继续复用。
            ioctx = self.rados.open_ioctx2(metadata_pool_id)
            # TODO: make async if required
            # 先按目录前缀分页装载映射和清理标志。
            dir_mapping = load_dir_map(ioctx)
            # 再独立读取实例编号及地址，两次读取并非单一快照。
            instances = load_instances(ioctx)
            # init policy
            # 为该文件系统建立独立调度器和完成线程。
            fspolicy = FSPolicy(self.mgr, ioctx)
            log.debug(f'init policy for filesystem {filesystem}: pool-id {metadata_pool_id}')
            # 用两张表恢复状态并安排目录动作。
            fspolicy.init(dir_mapping, instances)
            # 初始化返回后才将策略发布给命令入口。
            self.pool_policy[filesystem] = fspolicy
        # 池访问异常转为携带负错误码的异常。
        except rados.Error as e:
            log.error(f'failed to access pool-id {metadata_pool_id} for filesystem {filesystem}: {e}')
            raise Exception(-e.errno)

    # 调用方持有外层锁，按镜像文件系统名称增删策略。
    def refresh_pool_policy_locked(self):
        # 从同一份缓存映射取得目标集合。
        filesystems = self.get_mirrored_filesystems()
        log.debug(f'refreshing policy for {filesystems}')
        # 遍历现有键的副本，允许循环中移除策略。
        for filesystem in list(self.pool_policy):
            # 已消失或不再启用镜像的文件系统需要停止调度。
            if not filesystem in filesystems:
                log.info(f'shutdown pool policy for {filesystem}')
                # 先从表中取出策略，再同步等待其关闭。
                fspolicy = self.pool_policy.pop(filesystem)
                # 等待期间仍占用外层锁，其他映射刷新与命令需等候。
                fspolicy.shutdown()
        # 逐个核对目标集合，保留同名的已有策略。
        for filesystem in filesystems:
            # 仅为缺少策略的名称装载持久化状态。
            if not filesystem in self.pool_policy:
                log.info(f'init pool policy for {filesystem}')
                self.init_pool_policy(filesystem)

    # 为尚未持锁的初始化路径提供刷新入口。
    def refresh_pool_policy(self):
        # 取得外层锁后复用通知路径的增删逻辑。
        with self.lock:
            self.refresh_pool_policy_locked()

    # 先准备共享控制对象，再请求监视器启用镜像。
    def enable_mirror(self, filesystem):
        log.info(f'enabling mirror for filesystem {filesystem}')
        # 与文件系统映射刷新串行，使用同一版本定位元数据池。
        with self.lock:
            try:
                # 查找待启用文件系统的元数据池编号。
                metadata_pool_id = get_metadata_pool(filesystem, self.fs_map)
                # 池编号未通过真值检查时不创建对象。
                if not metadata_pool_id:
                    log.error(f'cannot find metadata pool-id for filesystem {filesystem}')
                    raise Exception(-errno.EINVAL)
                # 独占创建遇到对象已存在会返回错误码，此处允许继续。
                create_mirror_object(self.rados, metadata_pool_id)
                cmd = {'prefix': 'fs mirror enable', 'fs_name': filesystem}
                # 将镜像开关交给监视器更新，策略由后续映射刷新建立。
                r, outs, err = self.mgr.mon_command(cmd)
                # 命令失败时不回删此前准备的共享对象。
                if r < 0:
                    log.error(f'mon command to enable mirror failed: {err}')
                    raise Exception(-errno.EINVAL)
                # 返回成功仅表示启用命令已成功，未等待本地策略装载。
                return 0, json.dumps({}), ''
            # 业务异常保留具体说明，其他异常只返回操作级错误文本。
            except MirrorException as me:
                return me.args[0], '', me.args[1]
            except Exception as me:
                return me.args[0], '', 'failed to enable mirroring'

    # 请求关闭镜像，已有策略在后续映射刷新时退出。
    def disable_mirror(self, filesystem):
        log.info(f'disabling mirror for filesystem {filesystem}')
        try:
            # 持外层锁提交命令，避免本地刷新与此操作交错。
            with self.lock:
                cmd = {'prefix': 'fs mirror disable', 'fs_name': filesystem}
                # 通过监视器修改文件系统的镜像开关。
                r, outs, err = self.mgr.mon_command(cmd)
                # 负返回码转成统一的命令失败结果。
                if r < 0:
                    log.error(f'mon command to disable mirror failed: {err}')
                    raise Exception(-errno.EINVAL)
                # 这里不等待实例停止应答或在途请求清空。
                return 0, json.dumps({}), ''
        # 单独透传业务错误的返回码和说明。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to disable mirroring'

    def peer_list(self, filesystem, format='json'):
        try:
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                peers = self.get_filesystem_peers(filesystem)
                peer_res = {}
                for peer_uuid, rem in peers.items():
                    remote = rem['remote']
                    peer_res[peer_uuid] = {'client_name': remote['client_name'],
                                           'site_name': remote['cluster_name'],
                                           'fs_name': remote['fs_name']
                                           }
                if format == 'json-pretty':
                    return 0, json.dumps(peer_res, indent=2), ''
                else:
                    return 0, json.dumps(peer_res), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to list peers'

    # 验证并登记远端来源，再把对端配置和成员关系交给监视器。
    def peer_add(self, filesystem, remote_cluster_spec, remote_fs_name, remote_conf):
        try:
            # 未指定远端文件系统时沿用本地名称。
            if remote_fs_name == None:
                remote_fs_name = filesystem
            # 在外层锁内核对缓存并提交变更，映射通知只能稍后处理。
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                # 没有已初始化的镜像策略时拒绝添加对端。
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                ### peer updates for key, site-name are not yet supported
                # 已有相同目标时直接成功，不用本次配置覆盖原记录。
                if self.peer_exists(filesystem, remote_cluster_spec, remote_fs_name):
                    return 0, json.dumps({}), ''
                # _own_ the peer
                # 先在远端标记来源，后续本地登记失败时该属性可能保留。
                self.verify_and_set_mirror_info(filesystem, remote_cluster_spec, remote_fs_name, remote_conf)
                # unique peer uuid
                # 为新关系分配编号，配置存储和文件系统映射共用此编号。
                peer_uuid = str(uuid.uuid4())
                # 将连接配置限定在当前文件系统和新编号下。
                config_key = FSSnapshotMirror.peer_config_key(filesystem, peer_uuid)
                # 监视器地址和密钥都可用时才单独保存远端配置。
                if remote_conf.get('mon_host') and remote_conf.get('key'):
                    # 先写连接信息，之后提交的成员记录只携带目标规格等字段。
                    self.config_set(config_key, json.dumps(remote_conf))
                # 将本地名称、新编号和远端目标组合为成员变更请求。
                cmd = {'prefix': 'fs mirror peer_add',
                       'fs_name': filesystem,
                       'uuid': peer_uuid,
                       'remote_cluster_spec': remote_cluster_spec,
                       'remote_fs_name': remote_fs_name}
                # 由监视器更新对端关系，当前缓存等待映射通知刷新。
                r, outs, err = self.mgr.mon_command(cmd)
                # 成员登记失败后尝试撤销连接配置。
                if r < 0:
                    log.error(f'mon command to add peer failed: {err}')
                    try:
                        log.debug(f'cleaning up config-key for {peer_uuid}')
                        # 省略配置值表示删键，未同时撤销远端根属性。
                        self.config_set(config_key)
                    # 清理失败也保留原成员登记失败的处理路径。
                    except:
                        pass
                    raise Exception(-errno.EINVAL)
                return 0, json.dumps({}), ''
        # 对端冲突等业务错误带具体说明返回。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        # 其余异常由命令入口补充添加失败信息。
        except Exception as e:
            return e.args[0], '', 'failed to add peer'

    # 依次清理远端来源、监视器中的成员关系和独立连接配置。
    def peer_remove(self, filesystem, peer_uuid):
        try:
            # 持外层锁保留解析对端所需的文件系统映射。
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                # 未启用镜像时没有可供清理的本地策略。
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                # ok, this is being a bit lazy. remove mirror info from peer followed
                # by purging the peer from fsmap. if the mirror daemon fs map updates
                # are laggy, they happily continue to synchronize. ideally, we should
                # purge the peer from fsmap here and purge mirror info on fsmap update
                # (in notify()). but thats not straightforward -- before purging mirror
                # info, we would need to wait for all mirror daemons to catch up with
                # fsmap updates. this involves mirror daemons sending the fsmap epoch
                # they have seen in reply to a notify request. TODO: fix this.
                # 先清理远端，此时尚未等待各守护进程停止同步。
                self.purge_mirror_info(filesystem, peer_uuid)
                cmd = {'prefix': 'fs mirror peer_remove',
                       'fs_name': filesystem,
                       'uuid': peer_uuid}
                # 请求监视器按编号删除成员关系。
                r, outs, err = self.mgr.mon_command(cmd)
                # 删除失败时连接配置仍保留，已清除的远端属性不会自动恢复。
                if r < 0:
                    log.error(f'mon command to remove peer failed: {err}')
                    raise Exception(-errno.EINVAL)
                # 成员删除成功才移除连接配置，此步失败仍会向命令方报错。
                self.config_set(FSSnapshotMirror.peer_config_key(filesystem, peer_uuid))
                return 0, json.dumps({}), ''
        # 业务错误保留原说明，其余错误使用通用移除失败信息。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to remove peer'

    # 为目标文件系统授权并导出建立镜像关系所需的连接令牌。
    def peer_bootstrap_create(self, fs_name, client_name, site_name):
        """create a bootstrap token for this peer filesystem"""
        try:
            # 串行执行授权和凭据读取，期间持有模块外层锁。
            with self.lock:
                # 指定根路径权限，包含读写、布局及快照相关操作。
                cmd = {'prefix': 'fs authorize',
                       'filesystem': fs_name,
                       'entity': client_name,
                       'caps': ['/', 'rwps']}
                # 先请求监视器为指定客户端授权。
                r, outs, err = self.mgr.mon_command(cmd)
                # 授权失败时不再读取凭据。
                if r < 0:
                    log.error(f'mon command to create peer user failed: {err}')
                    raise Exception(-errno.EINVAL)
                # 以同一实体名请求可解析的认证记录。
                cmd = {'prefix': 'auth get',
                       'entity': client_name,
                       'format': 'json'}
                # 从监视器获取授权后的密钥。
                r, outs, err = self.mgr.mon_command(cmd)
                # 读取失败中止令牌生成，此处没有撤销此前授权。
                if r < 0:
                    log.error(f'mon command to fetch keyring failed: {err}')
                    raise Exception(-errno.EINVAL)
                # 从返回的认证记录列表取第一项。
                outs = json.loads(outs)
                outs0 = outs[0]
                # 把集群标识、文件系统、实体、站点和连接参数放入同一令牌。
                token_dct = {'fsid': self.mgr.rados.get_fsid(),
                             'filesystem': fs_name,
                             'user': outs0['entity'],
                             'site_name': site_name,
                             'key': outs0['key'],
                             'mon_host': self.mgr.rados.conf_get('mon_host')}
                # 将结构序列化成字节，供导入端按相反顺序解码。
                token_str = json.dumps(token_dct).encode('utf-8')
                # 编码后的令牌仍包含可还原的密钥。
                encoded_token = base64.b64encode(token_str)
                return 0, json.dumps({'token': encoded_token.decode('utf-8')}), ''
        # 业务异常携带具体原因，其他异常统一报告引导失败。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to bootstrap peer'

    # 解开引导令牌并复用普通对端添加流程。
    def peer_bootstrap_import(self, filesystem, token):
        try:
            # 依次恢复原始字节和配置字典。
            token_str = base64.b64decode(token)
            token_dct = json.loads(token_str.decode('utf-8'))
        # 这里只捕获解码和解析失败，后面的必需字段提取不在保护范围内。
        except:
            return -errno.EINVAL, '', 'failed to parse token'
        # 取出连接规格和目标名称，剩余字段供连接和集群身份检查使用。
        client_name = token_dct.pop('user')
        cluster_name = token_dct.pop('site_name')
        remote_fs_name = token_dct.pop('filesystem')
        # 令牌中的站点名作为远端集群名参与规格匹配。
        remote_cluster_spec = f'{client_name}@{cluster_name}'
        # 由添加路径负责重复检查、远端标记和本地登记。
        return self.peer_add(filesystem, remote_cluster_spec, remote_fs_name, token_dct)

    # 从镜像命令入口把规范化目录交给对应文件系统的策略。
    def add_dir(self, filesystem, dir_path):
        try:
            # 持外层锁直到策略接受请求，防止中途移除该策略。
            with self.lock:
                # 先区分目标文件系统不存在的情形。
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                # 已存在但没有镜像策略时报告参数错误。
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                # 先统一路径表示，再检查重复和祖先关系。
                dir_path = norm_path(dir_path)
                log.debug(f'path normalized to {dir_path}')
                # 等待初始记录回调，实际目录接管由后台调度。
                fspolicy.add_dir(dir_path)
                return 0, json.dumps({}), ''
        # 透传路径冲突等业务原因，其他异常使用添加失败说明。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to add directory'

    # 将移除请求交给当前文件系统的目录状态机。
    def remove_dir(self, filesystem, dir_path):
        try:
            # 在查找和提交移除期间阻止映射刷新替换策略。
            with self.lock:
                # 文件系统已消失时直接返回不存在。
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                # 文件系统仍在但未建立镜像策略时拒绝移除。
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                # 用与添加时相同的路径规则定位目录键。
                dir_path = norm_path(dir_path)
                # 请求标记清理并安排解除关联，不等待后台删除映射键。
                fspolicy.remove_dir(dir_path)
                return 0, json.dumps({}), ''
        # 已在清理等业务错误保留原说明，其余异常统一报告移除失败。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to remove directory'

    def list_dirs(self, filesystem):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                return 0, json.dumps(list(fspolicy.policy.dir_states.keys()), indent=4, sort_keys=True), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to list directories'

    def status(self,filesystem, dir_path):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                dir_path = norm_path(dir_path)
                return fspolicy.status(dir_path)
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    def show_distribution(self, filesystem):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                return fspolicy.summary()
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    def _metrics_cache_enabled(self):
        return self.mgr.get_module_option('snapshot_mirror_metrics_cache_enabled')

    @lru_cache_timeout(
        lambda self, *_args, **_kwargs: self.mgr.get_module_option(
            'snapshot_mirror_metrics_cache_ttl'),
        COMPLETE_CACHE_MAX)
    def sync_stat_complete_cache(self, filesystem):
        """Load all directories and all peers for a filesystem from omap.

        Cache key: (time_token, filesystem). Each entry stores the full omap
        snapshot for that filesystem (all dirs, all peers). A hit means every
        directory is present, so full-scan queries can be served safely.
        Used for 'status <fs>' and 'status <fs> --peer_uuid=<uuid>'; peer
        filtering is applied when serving.
        """
        log.debug('sync stat metrics for filesystem %s loaded from omap (complete)',
                  filesystem)
        fspolicy = self.pool_policy[filesystem]
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        return metrics_load.load_sync_stat_metrics(
            ioctx, filesystem, None, fspolicy.policy,
            fspolicy.get_live_instance_ids(),
            self.get_filesystem_peers(filesystem))

    @lru_cache_timeout(
        lambda self, *_args, **_kwargs: self.mgr.get_module_option(
            'snapshot_mirror_metrics_cache_ttl'),
        PARTIAL_CACHE_MAX)
    def sync_stat_partial_cache(self, filesystem, dir_path, peer_ids):
        """Load sync-stat omap keys for one directory and a peer set.

        Cache key: (time_token, filesystem, dir_path, peer_ids). Used as a
        fallback for 'status <fs> <dir>' when the complete cache is cold or
        does not contain the requested directory.
        """
        peer_scope = (next(iter(peer_ids)) if len(peer_ids) == 1 else '*')
        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                  'loaded from omap',
                  filesystem, dir_path, peer_scope)
        peers = {peer_id: None for peer_id in peer_ids}
        fspolicy = self.pool_policy[filesystem]
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        metrics, _, _ = metrics_load.fetch_sync_stat_metrics(
            ioctx, filesystem, peers, dir_path, None,
            fspolicy.policy, fspolicy.get_live_instance_ids())
        return metrics

    def _load_sync_stat_metrics_from_omap(self, filesystem, mirrored_dir_path,
                                          peer_uuid, peers, fspolicy):
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        if mirrored_dir_path:
            dir_path = norm_path(mirrored_dir_path)
            metrics, _, _ = metrics_load.fetch_sync_stat_metrics(
                ioctx, filesystem, peers, mirrored_dir_path, peer_uuid,
                fspolicy.policy, fspolicy.get_live_instance_ids())
            return metrics_for_dir_and_peers(metrics, dir_path, peers)
        complete_metrics = metrics_load.load_sync_stat_metrics(
            ioctx, filesystem, None, fspolicy.policy,
            fspolicy.get_live_instance_ids(), peers)
        return try_get_from_complete(
            complete_metrics, mirrored_dir_path, peer_uuid, peers)

    def metrics_status(self, filesystem, mirrored_dir_path, peer_uuid):
        """Return persisted mirror directory snapshot metrics as JSON.

        Uses two caches (see metrics/cache.py): complete for full-scan queries
        where a hit proves all dirs are present; partial for single-dir
        queries when the complete cache is cold or lacks that directory.
        """
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT,
                                          f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL,
                                          f'filesystem {filesystem} is not mirrored')
                if mirrored_dir_path:
                    dir_path = norm_path(mirrored_dir_path)
                    if not fspolicy.policy.lookup(dir_path):
                        raise MirrorException(-errno.ENOENT,
                                              f'directory {dir_path} is not mirrored')
                all_peers = self.get_filesystem_peers(filesystem)
                if not all_peers:
                    return 0, json.dumps({'metrics': {}}, indent=4), ''

                if peer_uuid:
                    if peer_uuid not in all_peers:
                        raise MirrorException(-errno.ENOENT,
                                              f'peer {peer_uuid} not found for '
                                              f'filesystem {filesystem}')
                    requested_peers = {peer_uuid: all_peers[peer_uuid]}
                else:
                    requested_peers = all_peers

                if not self._metrics_cache_enabled():
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'cache disabled; loading from omap',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                    metrics = self._load_sync_stat_metrics_from_omap(
                        filesystem, mirrored_dir_path, peer_uuid,
                        requested_peers, fspolicy)
                    return 0, json.dumps({'metrics': metrics}, indent=4), ''

                if mirrored_dir_path:
                    dir_path = norm_path(mirrored_dir_path)
                    # Single-dir query: peek complete cache (key: filesystem
                    # only); on miss fall back to partial cache (key:
                    # filesystem, dir_path, peer_ids).
                    complete_metrics = self.sync_stat_complete_cache.cache_peek(
                        filesystem)
                    if complete_metrics is not None:
                        metrics = try_get_from_complete(
                            complete_metrics, mirrored_dir_path, peer_uuid,
                            requested_peers)
                        if metrics is not None:
                            log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                      'served from complete cache',
                                      filesystem, dir_path, peer_uuid or '*')
                            return 0, json.dumps({'metrics': metrics}, indent=4), ''

                    partial_info_before = self.sync_stat_partial_cache.cache_info()
                    raw_metrics = self.sync_stat_partial_cache(
                        filesystem, dir_path, frozenset(requested_peers))
                    if (self.sync_stat_partial_cache.cache_info().hits >
                            partial_info_before.hits):
                        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                  'served from partial cache',
                                  filesystem, dir_path, peer_uuid or '*')
                    else:
                        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                  'loaded from omap',
                                  filesystem, dir_path, peer_uuid or '*')
                    metrics = metrics_for_dir_and_peers(
                        raw_metrics, dir_path, requested_peers)
                    return 0, json.dumps({'metrics': metrics}, indent=4), ''

                # Full-scan query: load complete cache on miss (key: filesystem
                # only); peer filtering is applied when serving.
                complete_info_before = self.sync_stat_complete_cache.cache_info()
                complete_metrics = self.sync_stat_complete_cache(filesystem)
                complete_hit = (self.sync_stat_complete_cache.cache_info().hits >
                                complete_info_before.hits)
                metrics = try_get_from_complete(
                    complete_metrics, mirrored_dir_path, peer_uuid, requested_peers)
                if complete_hit:
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'served from complete cache',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                else:
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'loaded from omap',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                return 0, json.dumps({'metrics': metrics}, indent=4), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            log.error(f'failed to get snapshot mirror metrics: {e}')
            return -errno.EINVAL, '', 'failed to get snapshot mirror metrics'

    def daemon_status(self, format='json'):
        try:
            with self.lock:
                daemons = []
                sm = self.mgr.get('service_map')
                daemon_entry = sm['services'].get('cephfs-mirror', None)
                log.debug(f'daemon_entry: {daemon_entry}')
                if daemon_entry is not None:
                    for daemon_key in daemon_entry.get('daemons', []):
                        try:
                            daemon_id = int(daemon_key)
                        except ValueError:
                            continue
                        daemon = {
                            'daemon_id'   : daemon_id,
                            'filesystems' : []
                        } # type: Dict[str, Any]
                        daemon_status = self.mgr.get_daemon_status('cephfs-mirror', daemon_key)
                        if not daemon_status:
                            log.debug(f'daemon status not yet available for cephfs-mirror daemon: {daemon_key}')
                            continue
                        status = json.loads(daemon_status['status_json'])
                        for fs_id, fs_desc in status.items():
                            fs = {'filesystem_id'   : int(fs_id),
                                'name'            : fs_desc['name'],
                                'directory_count' : fs_desc.get('directory_count', 0),
                                'peers'           : []
                            } # type: Dict[str, Any]
                            for peer_uuid, peer_desc in fs_desc['peers'].items():
                                # Get basic peer info from daemon status (FSMap data)
                                remote = peer_desc['remote'].copy()  # Don't modify original

                                # Fetch mon_host and fsid from config database
                                config_key = FSSnapshotMirror.peer_config_key(fs_desc['name'], peer_uuid)
                                try:
                                    remote_config = self.config_get(config_key)
                                    if remote_config:
                                        if 'mon_host' in remote_config:
                                            remote['mon_host'] = remote_config['mon_host']
                                        if 'fsid' in remote_config:
                                            remote['fsid'] = remote_config['fsid']
                                except Exception as e:
                                    log.warning(f'failed to fetch config for fs={fs_desc["name"]}, peer={peer_uuid}: {e}')
                                peer = {
                                    'uuid'   : peer_uuid,
                                    'remote' : remote,
                                    'stats'  : peer_desc['stats']
                                }
                                fs['peers'].append(peer)
                            daemon['filesystems'].append(fs)
                        daemons.append(daemon)
                if format == 'json-pretty':
                    return 0, json.dumps(daemons, indent=2), ''
                else:
                    return 0, json.dumps(daemons), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    # 在模块锁内确认目录属于当前镜像策略，返回后文件系统访问另行进行。
    def _validate_checkpoint_dir(self, fs_name, dir_path):
        """Validate filesystem and mirrored directory; return normalized dir path."""
        # 文件系统名必须存在于当前缓存的文件系统映射中。
        if not self.filesystem_exist(fs_name):
            raise MirrorException(-errno.ENOENT, f'filesystem {fs_name} does not exist')

        # 检查该名称是否已有可用的镜像策略。
        fspolicy = self.pool_policy.get(fs_name, None)
        # 存在但未启用镜像的文件系统不能操作检查点。
        if not fspolicy:
            raise MirrorException(-errno.EINVAL, f'filesystem {fs_name} is not mirrored')

        # 复用目录登记时的绝对路径规范化规则。
        dir_path = norm_path(dir_path)
        # 规范化后仍为空时拒绝继续查表。
        if not dir_path:
            raise MirrorException(-errno.EINVAL, 'directory path is required')

        # 内部策略在自己的锁下返回当前目录状态的副本。
        lookup_info = fspolicy.policy.lookup(dir_path)
        # 必须精确命中跟踪路径，只有祖先被跟踪也不会通过。
        if not lookup_info:
            raise MirrorException(-errno.ENOENT, f'directory {dir_path} is not tracked')

        # 已进入清理流程的目录不再接受检查点操作。
        if lookup_info['purging']:
            raise MirrorException(-errno.EINVAL, f'directory {dir_path} is under removal')

        # 此阶段未要求目录已经分配实例，发送刷新通知时才检查关联状态。
        return dir_path

    # 从客户端配置查询快照目录名，供检查点对象动态构造路径。
    def _client_snapdir(self):
        return self.mgr.get_foreign_ceph_option('client', 'client_snapdir')

    # 检查点写入后尝试让当前持有目录的守护进程重新初始化检查点。
    def _send_acquire_notification(self, fs_name, dir_path):
        """Send acquire notification directly to daemon for a directory."""
        try:
            # 文件系统操作期间已释放模块锁，此处重新锁定并查找策略。
            with self.lock:
                fspolicy = self.pool_policy.get(fs_name, None)
                # 若镜像已关闭则跳过通知，不撤销此前写入的元数据。
                if not fspolicy:
                    log.warning(f'filesystem {fs_name} is not mirrored')
                    return

                # 先持模块锁再取每池锁，防止选择目标与目录重新分配交错。
                with fspolicy.lock:
                    # 重新查询本轮通知应使用的目录归属。
                    lookup_info = fspolicy.policy.lookup(dir_path)
                    # 目录可能在写入期间被移除，此时没有刷新目标。
                    if not lookup_info:
                        log.warning(f'directory {dir_path} not found in policy map')
                        return

                    # 只有已关联目录才补发接管消息，跳过正在转换的目录。
                    if lookup_info.get('state') != State.ASSOCIATED:
                        log.debug(f'directory {dir_path} is not associated yet '
                                  f'(state={lookup_info.get("state")}), skipping acquire notification')
                        return

                    # 以本次查询的实例编号定位专属通知对象。
                    instance_id = lookup_info['instance_id']
                    # 即使状态已关联也不能向空编号发送定向通知。
                    if not instance_id:
                        log.warning(f'directory {dir_path} not mapped to any instance yet')
                        return

                    # 重用接管消息，回放器在检查目录是否重复之前就会登记检查点初始化。
                    acquire_msg = json.dumps({'dir_path': dir_path, 'mode': 'acquire'})

                    log.debug(f'sending acquire notification for {dir_path} to instance {instance_id}')
                    # 关闭时需要等待这次额外通知的回调。
                    fspolicy.op_tracker.start_async_op()
                    # 使用专用回调，避免把刷新结果当成普通接管动作的完成信号。
                    fspolicy.notifier.notify(dir_path, (instance_id, acquire_msg),
                                               fspolicy.handle_checkpoint_acquire_ack)
        # 发送失败只记日志，若登记后同步抛错，此处没有核销在途计数。
        except Exception as e:
            log.error(f'failed to send acquire notification for {dir_path}: {e}')

    # 在指定的已有快照上写入初始检查点属性。
    def checkpoint_add(self, fs_name, dir_path, snap_name):
        """Add a checkpoint for a snapshot via snapshot metadata on the primary filesystem."""
        try:
            # 模块锁只覆盖策略校验，不跨越本地文件系统操作。
            with self.lock:
                # 确认路径处于跟踪中且未在清理。
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            # 借用本地句柄，退出上下文时归还连接池。
            with open_filesystem(self.local_fs, fs_name) as fsh:
                # 获取指定快照的编号及已有属性，供重复检查和结果返回。
                info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                # 逐键创建状态和时间，写入失败时不进入通知阶段。
                self.checkpoint.write_metadata(fsh, dir_path, snap_name, info)

            # Send acquire notification to trigger checkpoint state initialization
            # 归还句柄后再尝试通知，命令不等待守护进程的应答。
            self._send_acquire_notification(fs_name, dir_path)

            # 回报的是本地已创建状态，远端复制结果需另行读取。
            result = {
                'status': 'success',
                'message': f'checkpoint added for snapshot {snap_name}',
                'dir_root': dir_path,
                'snap_id': info['id'],
                'snap_name': snap_name,
                'checkpoint_status': 'created',
            }
            return 0, json.dumps(result), ''
        # 校验失败和重复创建等业务错误保留具体原因。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        # 直接来自元数据写入的文件系统异常按负错误码返回。
        except cephfs.Error as e:
            return -e.errno, '', f'failed to add checkpoint: {e}'
        # 其余异常统一映射为参数错误。
        except Exception as e:
            log.error(f'failed to add checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to add checkpoint: {str(e)}'

    # 从指定快照移除检查点属性，不发起快照删除。
    def checkpoint_remove(self, fs_name, dir_path, snap_name):
        """Remove a checkpoint from a snapshot via snapshot metadata on the primary filesystem."""
        try:
            # 在模块锁内复核文件系统与目录是否允许操作。
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            # 释放模块锁后再从本地连接池借用句柄。
            with open_filesystem(self.local_fs, fs_name) as fsh:
                # 读取当前键集合，删除只针对已观察到的检查点属性。
                info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                # 删除缺少状态键的检查点会报不存在。
                self.checkpoint.remove_metadata(fsh, dir_path, snap_name, info)

            # 删除路径直接返回结果，不补发接管通知。
            result = {
                'status': 'success',
                'message': f'checkpoint removed for snapshot {snap_name}',
                'dir_root': dir_path,
                'snap_name': snap_name,
            }
            return 0, json.dumps(result), ''
        # 透传目录或检查点不存在等业务错误。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        # 单键删除失败时保留底层错误码，已删除的键不会回滚。
        except cephfs.Error as e:
            return -e.errno, '', f'failed to remove checkpoint: {e}'
        # 其他异常按参数错误返回给命令方。
        except Exception as e:
            log.error(f'failed to remove checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to remove checkpoint: {str(e)}'

    # 从本地快照属性汇总检查点，单个快照查询失败时允许返回其余结果。
    def checkpoint_ls(self, fs_name, dir_path, format='json'):
        """List all checkpoints for a directory from snapshot metadata on the primary filesystem."""
        try:
            # 在枚举前用模块锁保护目录资格检查。
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            # 只收集存在检查点状态键的快照。
            checkpoints = []
            # 同一轮枚举和逐项查询复用一个本地句柄。
            with open_filesystem(self.local_fs, fs_name) as fsh:
                # 按过滤后的名称逐项读取，目录枚举和属性查询并非原子操作。
                for snap_name in self.checkpoint.list_directory_snapshots(fsh, dir_path):
                    try:
                        # 读取该名称此时对应的快照编号和元数据。
                        info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                    # 查询失败时记录并跳过该项，其他快照仍可列出。
                    except MirrorException as me:
                        log.warning(
                            f'failed to get snapshot info for {snap_name!r} '
                            f'under {dir_path}: {me.args[1]}')
                        continue
                    # 缺少元数据时按空集合检查。
                    md = info.get('metadata', {})
                    # 状态值即使为零或未知也仍属于检查点。
                    if is_checkpointed(md):
                        # 将快照身份和读取到的状态、时间及可选错误信息合并。
                        checkpoints.append(
                            checkpoint_from_snap(info['id'], snap_name, md))

            # 以编号升序返回，避免依赖目录遍历顺序。
            checkpoints.sort(key=lambda cp: cp['snap_id'])
            result = {'dir_root': dir_path, 'checkpoints': checkpoints}

            if format == 'json-pretty':
                return 0, json.dumps(result, indent=2), ''
            return 0, json.dumps(result), ''
        # 目录校验或整轮枚举失败时返回业务错误。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        # 未转换的文件系统异常保留原错误码。
        except cephfs.Error as e:
            return -e.errno, '', f'failed to list checkpoints: {e}'
        # 其他异常终止列表请求并返回参数错误。
        except Exception as e:
            log.error(f'failed to list checkpoints: {e}')
            return -errno.EINVAL, '', f'failed to list checkpoints: {str(e)}'

    # 在现有快照中选择编号最大者建立检查点。
    def checkpoint_now(self, fs_name, dir_path):
        """Create a checkpoint on the latest snapshot via snapshot metadata."""
        try:
            # 只在验证镜像目录时持模块锁，后续扫描可与策略变化交错。
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            # 在同一借用句柄上完成候选选择与属性写入。
            with open_filesystem(self.local_fs, fs_name) as fsh:
                # 无候选时返回不存在，任一快照信息读取失败也会中止选择。
                snap_name, info = self.checkpoint.get_latest_snap(fsh, dir_path)
                # 最新快照已有检查点时直接报重复，不回退到更早的快照。
                self.checkpoint.write_metadata(fsh, dir_path, snap_name, info)

            # Send acquire notification to trigger checkpoint state initialization
            # 写入后按当时的实例归属尝试刷新，不等远端完成同步。
            self._send_acquire_notification(fs_name, dir_path)

            # 返回本轮实际选中的快照身份和初始状态。
            result = {
                'status': 'success',
                'message': 'checkpoint created on latest snapshot',
                'dir_root': dir_path,
                'snap_id': info['id'],
                'snap_name': snap_name,
                'checkpoint_status': 'created',
            }
            return 0, json.dumps(result), ''
        # 保留无快照或已有检查点等业务错误的具体说明。
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        # 写入异常携带底层错误码，部分已写的属性可能仍在。
        except cephfs.Error as e:
            return -e.errno, '', f'failed to create checkpoint: {e}'
        # 其余异常统一转换为参数错误。
        except Exception as e:
            log.error(f'failed to create checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to create checkpoint: {str(e)}'
