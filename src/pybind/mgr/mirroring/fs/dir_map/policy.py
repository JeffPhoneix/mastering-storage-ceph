import os
import errno
import logging
import time
from threading import Lock
from typing import Dict

from .state_transition import ActionType, PolicyAction, Transition, \
    State, StateTransition
from ..exception import MirrorException

log = logging.getLogger(__name__)

# 每个受跟踪路径独占一份状态，贯穿选址、通知、迁移和删除。
class DirectoryState:
    # 新目录以空归属起步，恢复目录可传入上次持久化的编号和时间。
    def __init__(self, instance_id=None, mapped_time=None):
        # 当前选定的镜像实例编号，未分配时可能为空串或空值。
        self.instance_id = instance_id
        # 记录选定实例时的时间戳，单位为秒，解除映射后清空。
        self.mapped_time = mapped_time
        # 先置为未关联，初始化方再按持久化记录选择流程。
        self.state = State.UNASSOCIATED
        # 选不到可用实例时暂停，首批实例到来后重新调度。
        self.stalled = False
        # 保存待执行步骤，空动作也是进入各流程时的查表起点。
        self.transition = Transition(ActionType.NONE)
        # 忙时只保留一个后继状态，后来的请求可覆盖它。
        self.next_state = None
        # 删除意图独立于当前流程，写映射和发送释放通知时都要保留。
        self.purging = False

    def __str__(self):
        return f'[instance_id={self.instance_id}, mapped_time={self.mapped_time},'\
            f' state={self.state}, transition={self.transition}, next_state={self.next_state},'\
            f' purging={self.purging}]'

# 为单个文件系统维护目录归属和实例负载，外部读写与通知由文件系统策略调度。
class Policy:
    # number of seconds after which a directory can be reshuffled
    # to other mirror daemon instances.
    # 普通再均衡要求距上次选址严格超过五分钟，失效迁移绕过此限制。
    DIR_SHUFFLE_THROTTLE_INTERVAL = 300

    # 初始化两份互相对应的索引和等待迁出的失效实例清单。
    def __init__(self):
        # 按路径保存目录状态，包括尚未选到实例的目录。
        self.dir_states = {}
        # 按实例编号保存路径列表，空列表也参与最小负载选址。
        self.instance_to_dir_map = {}
        # 仍有目录需要迁出的失效实例暂留在反向索引中。
        self.dead_instances = []
        # 同一把非重入锁保护状态和索引，避免实例变更与动作完成交叉改写归属。
        self.lock = Lock()

    # 只有发给实例的接管和释放通知才可能因目标已失效而跳过失败重试。
    @staticmethod
    def is_instance_action(action_type):
        return action_type in (ActionType.ACQUIRE,
                               ActionType.RELEASE)

    # 按策略已登记的失效清单判断，不在这里探测实例。
    def is_dead_instance(self, instance_id):
        return instance_id in self.dead_instances

    # 同时检查正在执行和等待执行的流程，避免覆盖已排队的删除。
    def is_state_scheduled(self, dir_state, state):
        return dir_state.state == state or dir_state.next_state == state

    # 统计迁出名额时，已排队的迁移也算作一次。
    def is_shuffling(self, dir_path):
        log.debug(f'is_shuffling: {dir_path}')
        return self.is_state_scheduled(self.dir_states[dir_path], State.SHUFFLING)

    # 筛选普通均衡候选，调用方在持锁遍历负载时检查目录。
    def can_shuffle_dir(self, dir_path):
        """Return True if dir_path may be reshuffled to another instance.

        A directory is eligible only when:
        - its state machine is idle (not mid ASSOCIATING/SHUFFLING/...), and
        - either it has no mapped_time yet, or DIR_SHUFFLE_THROTTLE_INTERVAL
          seconds have elapsed since it was last mapped.

        The throttle avoids thrashing directory assignments when mirror
        daemons flap. Dead-instance failover bypasses this via forced
        SHUFFLING in _remove_instances().
        """
        log.debug(f'can_shuffle_dir: {dir_path}')
        # 从本轮负载列表的路径定位对应状态。
        dir_state = self.dir_states[dir_path]
        # 进行中的写入或通知尚未收尾，本轮不能另起迁移。
        if not StateTransition.is_idle(dir_state.state):
            return False
        # Never mapped / just unmapped: nothing to throttle against.
        # 没有选址时间时不受时间窗口限制。
        if dir_state.mapped_time is None:
            return True
        # 按墙钟秒数计算，恰好到达间隔边界仍不满足严格大于条件。
        return (time.time() - dir_state.mapped_time) > Policy.DIR_SHUFFLE_THROTTLE_INTERVAL

    # 从反向索引提取存活实例的负载，供持锁调用方比较。
    def _live_dir_counts(self):
        """Per live instance directory counts (includes idle instances with 0)."""
        counts = []
        # 每个实例贡献一个目录数，刚加入的空实例也计入。
        for instance_id, dir_paths in self.instance_to_dir_map.items():
            # 失效实例仍可能保留待迁路径，不参与目标负载比较。
            if self.is_dead_instance(instance_id):
                continue
            # 负载按目录个数衡量，不按目录大小或同步量加权。
            counts.append(len(dir_paths))
        return counts

    # 判断是否还需要安排一次延迟均衡。
    def needs_rebalance(self):
        """True if live instances differ by more than one directory.

        Using max-min > 1 (rather than len > floor(n/k)) avoids perpetual
        ping-pong when the directory count is not evenly divisible — e.g.
        5 dirs on 2 daemons is balanced as 3+2, not a bug to keep "fixing".
        """
        # 在同一份实例和失效清单快照上收集负载。
        with self.lock:
            counts = self._live_dir_counts()
            # 不足两个存活实例时没有可调节的负载差。
            if len(counts) <= 1:
                return False
            # 仅当最忙和最闲实例相差至少两个目录时才要求重试。
            return (max(counts) - min(counts)) > 1

    # 计算延迟均衡需要等待的最长剩余秒数。
    def throttle_remaining(self):
        """Seconds until the last throttled directory becomes shuffle-eligible.

        Aligns deferred rebalance with each dir's mapped_time + throttle,
        rather than always waiting a full DIR_SHUFFLE_THROTTLE_INTERVAL from
        daemon join. Returns 0 if every directory is already eligible.
        """
        # 持锁读取全部选址时间，防止迁移中途清空或重写时间戳。
        with self.lock:
            # 同一次扫描共用一个墙钟时间点。
            now = time.time()
            remaining = []
            # 扫描所有目录，此处只估算时间限制，不判断流程是否空闲。
            for dir_state in self.dir_states.values():
                # 未记录选址时间的目录不会延长等待。
                if dir_state.mapped_time is None:
                    continue
                # 用节流间隔减去已过去的秒数，保留不足一秒的余量。
                left = Policy.DIR_SHUFFLE_THROTTLE_INTERVAL - (now - dir_state.mapped_time)
                # 已到期的目录无需安排额外等待。
                if left > 0:
                    remaining.append(left)
            # 按最晚到期的目录安排重查，返回零也不代表所有状态都空闲。
            return max(remaining) if remaining else 0

    # 延迟任务到期后用现有实例重新选择可迁目录。
    def rebalance(self):
        """Retry directory shuffle with the current instance set.

        Equivalent to add_instances([]) — used by deferred rebalance after
        the throttle window. Does not abort in-flight SHUFFLING transitions.
        """
        # 空增量复用加入实例时的均衡算法，调用前需有存活实例。
        return self.add_instances([]) or []

    # 尝试切换目录流程，返回值表示是否需要调用方立即排队。
    def set_state(self, dir_state, state, ignore_current_state=False):
        # 默认忽略与当前流程相同的请求，强制迁移可跳过这一检查。
        if not ignore_current_state and dir_state.state == state:
            return False
        # 只有稳定状态能立即安装新流程，不打断尚在等待回调的步骤。
        elif StateTransition.is_idle(dir_state.state):
            # 先切换流程，再用新流程和原动作确定下一步。
            dir_state.state = state
            # 立即切换已消费待办位置，旧请求不再保留。
            dir_state.next_state = None
            # 通常从空动作起步，无归属删除则预先填入释放动作以跳过通知。
            dir_state.transition = StateTransition.transit(
                dir_state.state, dir_state.transition.action_type)
            # 有新步骤可供外层立即调度。
            return True
        # 当前流程仍忙时只记下后继，等完成回调进入稳定状态再启动。
        dir_state.next_state = state
        # 此时另行排队会重复发出当前动作。
        return False

    # 从持久化目录表重建双向索引，并为每条记录选择恢复步骤。
    def init(self, dir_mapping):
        # 在同一临界区恢复归属和动作，避免调度端看到半建的反向索引。
        with self.lock:
            # 逐条按路径还原上一次保存的映射。
            for dir_path, dir_map in dir_mapping.items():
                # 空编号是新增目录尚未完成选址时写入的占位值。
                instance_id = dir_map['instance_id']
                # 仅有归属的目录才计入实例负载。
                if instance_id:
                    # 首次遇到该编号时建表，稍后再与实例登记表核对。
                    if not instance_id in self.instance_to_dir_map:
                        self.instance_to_dir_map[instance_id] = []
                    # 恢复路径与原实例的对应关系，供失效迁移遍历。
                    self.instance_to_dir_map[instance_id].append(dir_path)
                # 沿用上次分配的秒级时间戳，重启不会重新开始计时。
                self.dir_states[dir_path] = DirectoryState(instance_id, dir_map['last_shuffled'])
                dir_state = self.dir_states[dir_path]
                # 有原实例则重发接管通知，无归属则从选址写映射开始。
                state = State.INITIALIZING if instance_id else State.ASSOCIATING
                # 没有删除字段的旧记录按正常映射恢复。
                purging = dir_map.get('purging', 0)
                # 已记录删除意图时优先续删，避免恢复成正常接管。
                if purging:
                    # 保留删除标志，供释放消息携带。
                    dir_state.purging = True
                    # 覆盖按归属选出的默认流程。
                    state = State.DISASSOCIATING
                    # 没有旧实例可通知时，预置释放步骤使下一次查表直接得到删键动作。
                    if not instance_id:
                        dir_state.transition = StateTransition.transit(state,
                                                                       dir_state.transition.action_type)
                log.debug(f'starting state: {dir_path} {state}: {dir_state}')
                # 安装首个待执行步骤，外层初始化结束后统一调度所有路径。
                self.set_state(dir_state, state)
                log.debug(f'init dir_state: {dir_state}')

    # 返回调度器生成写入记录和通知所需的同一时刻的目录信息。
    def lookup(self, dir_path):
        log.debug(f'looking up {dir_path}')
        # 持锁复制字段，避免实例编号与时间来自不同轮选址。
        with self.lock:
            dir_state = self.dir_states.get(dir_path, None)
            # 仅返回字段副本，调用方不会持有可变的目录状态对象。
            if dir_state:
                return {'instance_id': dir_state.instance_id,
                        'mapped_time': dir_state.mapped_time,
                        'purging': dir_state.purging,
                        'state': dir_state.state}
            # 路径未跟踪或已清理完毕时返回空值。
            return None

    # 供指标整理逻辑按目录取得策略当前记录的实例编号。
    def get_tracked_instance_id(self, dir_path):
        # 复用带锁查询，避免直接访问可能被删除的状态。
        lookup = self.lookup(dir_path)
        # 查不到路径时没有可关联的实例。
        if not lookup:
            return None
        # 路径存在也可能仍在等待选址，原样保留空编号。
        return lookup.get('instance_id')

    # 在写映射前选定一个存活实例，并同步更新内存负载。
    def map(self, dir_path, dir_state):
        log.debug(f'mapping {dir_path}')
        # 空候选表示尚未找到可接管目录的实例。
        min_instance_id = None
        current_instance_id = dir_state.instance_id
        # 写失败重试时沿用仍有效的目标，不重复登记目录或刷新时间。
        if current_instance_id and not self.is_dead_instance(current_instance_id):
            return True
        # 原目标已失效时先撤销旧归属，避免一条路径计入两个实例。
        if self.is_dead_instance(current_instance_id):
            self.unmap(dir_path, dir_state)
        # 按反向索引顺序扫描可用实例。
        for instance_id, dir_paths in self.instance_to_dir_map.items():
            # 尚有目录未迁完的失效实例不能接收新目录。
            if self.is_dead_instance(instance_id):
                continue
            # 仅在负载更小时替换候选，平局保留先遇到的实例。
            if not min_instance_id or len(dir_paths) < len(self.instance_to_dir_map[min_instance_id]):
                min_instance_id = instance_id
        # 没有存活目标时让启动方暂停，暂不提交映射写。
        if not min_instance_id:
            log.debug(f'instance unavailable for {dir_path}')
            return False
        log.debug(f'dir_path {dir_path} maps to instance {min_instance_id}')
        # 先登记选定的实例，供调度器随后读取并写入共享对象。
        dir_state.instance_id = min_instance_id
        # 以选址时刻的墙钟秒数作为下一次普通迁移的计时起点。
        dir_state.mapped_time = time.time()
        # 立即计入负载，同一轮后续目录选址也能看到这次分配。
        self.instance_to_dir_map[min_instance_id].append(dir_path)
        # 这里只表示本地选址完成，仍需写映射并通知接管。
        return True

    # 释放旧归属时同时撤销反向索引和目录上的选址信息。
    def unmap(self, dir_path, dir_state):
        # 先保留旧编号，清空目录字段后仍需据此回收失效实例。
        instance_id = dir_state.instance_id
        log.debug(f'unmapping {dir_path} from instance {instance_id}')
        # 从原实例的负载中扣除该目录，调用前必须已有对应路径。
        self.instance_to_dir_map[instance_id].remove(dir_path)
        # 清空归属和计时起点，使后续选址不沿用旧实例。
        dir_state.instance_id = None
        dir_state.mapped_time = None
        # 失效实例最后一个目录迁出后才能同时移除索引和失效标记。
        if self.is_dead_instance(instance_id) and not self.instance_to_dir_map[instance_id]:
            # 存活实例即使已空也要保留，以便下次参与选址。
            self.instance_to_dir_map.pop(instance_id)
            # 同步移除失效标记，保持存活实例数的计算一致。
            self.dead_instances.remove(instance_id)

    # 按每个实例的目标目录数选出迁移候选，必要时一并唤醒停滞目录。
    def shuffle(self, dirs_per_instance, include_stalled_dirs):
        log.debug(f'directories per instance: {dirs_per_instance}')
        shuffle_dirs = []
        # 逐个检查反向索引中的路径列表，包含尚未清空的失效实例。
        for instance_id, dir_paths in self.instance_to_dir_map.items():
            # 超过目标的目录数就是该实例本轮需要迁出的数量。
            cut_off = len(dir_paths) - dirs_per_instance
            # 未超出目标时保留全部现有归属。
            if cut_off > 0:
                # 按路径列表顺序找候选，忙碌或受限目录可留待以后处理。
                for dir_path in dir_paths:
                    # 已安排和本轮新选的目录合计足够时停止扫描该实例。
                    if cut_off == 0:
                        break
                    # 已在迁移或排队迁移的目录占用一个名额，不能重复加入结果。
                    if self.is_shuffling(dir_path):
                        cut_off -= 1
                    # 空闲且通过时间限制的目录才作为新候选。
                    elif self.can_shuffle_dir(dir_path):
                        # 选中一个候选就消耗一个迁出名额。
                        cut_off -= 1
                        shuffle_dirs.append(dir_path)
        # 加入前没有存活实例时，还要找出此前无法选址的目录。
        if include_stalled_dirs:
            # 停滞路径可能没有实例归属，需要扫描完整目录表。
            for dir_path, dir_state in self.dir_states.items():
                # 只唤醒明确因选址失败而暂停的流程。
                if dir_state.stalled:
                    log.debug(f'{dir_path} is stalled: {dir_state} -- trigerring kick')
                    # 清除暂停标记，交由调度器重试原步骤。
                    dir_state.stalled = False
                    shuffle_dirs.append(dir_path)
        # 返回需要外层进一步安排的路径，此处不发送通知。
        return shuffle_dirs

    # 执行转移表指定的本地动作，调用方已持有策略锁。
    def execute_policy_action(self, dir_path, dir_state, policy_action):
        log.debug(f'executing for directory {dir_path} policy_action {policy_action}')

        # 解除归属和清理无需等待实例，只有选址可能返回未完成。
        done = True
        # 选址失败通过布尔值交给启动方决定是否暂停。
        if policy_action == PolicyAction.MAP:
            done = self.map(dir_path, dir_state)
        # 释放结束后在旧实例索引中撤销目录。
        elif policy_action == PolicyAction.UNMAP:
            self.unmap(dir_path, dir_state)
        # 删除键的回调可能已启动后继流程，需要复查当前状态。
        elif policy_action == PolicyAction.REMOVE:
            # 只有仍处于未关联状态才从跟踪表中移除路径。
            if dir_state.state == State.UNASSOCIATED:
                self.dir_states.pop(dir_path)
        # 未知策略动作不能按成功处理。
        else:
            raise Exception()
        # 返回本地动作是否完成，供外部操作启动前检查。
        return done

    # 调度器取出路径时执行前置动作，并取得本轮应提交的操作类型。
    def start_action(self, dir_path):
        log.debug(f'start action: {dir_path}')
        # 持锁完成选址和暂停标记更新，实例变更不能插入两者之间。
        with self.lock:
            dir_state = self.dir_states.get(dir_path, None)
            # 已排队的路径必须仍有状态，否则无法判定应发动作。
            if not dir_state:
                raise Exception()
            log.debug(f'dir_state: {dir_state}')
            # 有前置策略动作时先执行，确保写映射前已有可用归属。
            if dir_state.transition.start_policy_action:
                # 把本地动作未完成转换成停滞判断。
                stalled = not self.execute_policy_action(dir_path, dir_state,
                                                         dir_state.transition.start_policy_action)
                # 选址失败时没有目标可写入，先假定本轮无需外部操作。
                if stalled:
                    next_action = ActionType.NONE
                    # 删除已在排队时无需再等实例加入，可直接转入删键流程。
                    if dir_state.purging:
                        # 丢弃原先排队的状态，改由当前调用接手删除。
                        dir_state.next_state = None
                        # 临时恢复为稳定状态，使切换请求能立即生效。
                        dir_state.state = State.UNASSOCIATED
                        # 预置释放动作作为查表起点，跳过对空实例的通知。
                        dir_state.transition = StateTransition.transit(State.DISASSOCIATING, ActionType.NONE)
                        # 从释放之后开始删除，得到移除映射键的步骤。
                        self.set_state(dir_state, State.DISASSOCIATING)
                        # 本轮直接把删键动作交给调度器。
                        next_action = dir_state.transition.action_type
                    # 普通选址失败时保留原转移，等待实例加入。
                    else:
                        # 标记待唤醒路径，调度器收到空动作后不会产生完成回调。
                        dir_state.stalled = True
                        log.debug(f'state machine stalled')
                    # 返回空动作或改走的删键动作。
                    return next_action
            # 前置条件满足后由外层按类型合并写请求或发送实例通知。
            return dir_state.transition.action_type

    # 消费一次对象写或实例通知的完成码，返回该路径是否仍需调度。
    def finish_action(self, dir_path, r):
        log.debug(f'finish action {dir_path} r={r}')
        # 在锁内推进转移并修改索引，避免与新删除请求或实例失效处理交错。
        with self.lock:
            dir_state = self.dir_states.get(dir_path, None)
            # 完成回调必须还能定位到对应路径的转移记录。
            if not dir_state:
                raise Exception()
            # 负值通常保留原步骤重试，只有目标已明确失效的实例通知允许继续推进。
            if r < 0 and (not Policy.is_instance_action(dir_state.transition.action_type) or
                          not dir_state.instance_id or
                          not dir_state.instance_id in self.dead_instances):
                # 返回真让外层重新排队，此时尚未执行收尾动作或切换状态。
                return True
            log.debug(f'dir_state: {dir_state}')
            # 先保存旧步骤的收尾动作，查表会覆盖当前转移记录。
            finish_policy_action = dir_state.transition.finish_policy_action
            # 按当前流程和已完成动作取得下一步，失效实例的通知错误也走这里。
            dir_state.transition = StateTransition.transit(
                dir_state.state, dir_state.transition.action_type)
            log.debug(f'transitioned to dir_state: {dir_state}')
            # 到达终点时先落实稳定状态，再判断是否接续排队请求。
            if dir_state.transition.final_state:
                log.debug('reached final state')
                # 采用表项指定的已关联或未关联状态。
                dir_state.state = dir_state.transition.final_state
                # 清空已完成动作，使后继流程从首步开始。
                dir_state.transition = Transition(ActionType.NONE)
                log.debug(f'final dir_state: {dir_state}')
            # 忙时暂存的请求只在当前流程进入稳定状态后接手。
            if StateTransition.is_idle(dir_state.state) and dir_state.next_state:
                # 安装后继流程的首个动作并清空待办位置。
                self.set_state(dir_state, dir_state.next_state)
            # 按切换后的动作判断是否需要再次排队。
            pending = not dir_state.transition.action_type == ActionType.NONE
            # 最后执行旧步骤的收尾，使删除动作能看到后继流程是否已经启动。
            if finish_policy_action:
                # 释放完成时撤销旧归属，删键完成时按当前状态决定是否移除路径。
                self.execute_policy_action(dir_path, dir_state, finish_policy_action)
            # 外层只会把仍有动作的目录加入下一轮。
            return pending

    # 检查待添加目录是否与已跟踪目录构成祖先和子树关系。
    def find_tracked_ancestor_or_subtree(self, dir_path):
        # 逐一比较已跟踪路径，遇到第一处重叠就返回。
        for tracked_path, _ in self.dir_states.items():
            comp = [dir_path, tracked_path]
            # 按路径分量求公共路径，避免把同名前缀的兄弟目录误判为嵌套。
            cpath = os.path.commonpath(comp)
            # 公共路径等于其中一方才说明它覆盖另一方。
            if cpath in comp:
                # 以待添加目录为参照，已有路径是公共路径时新目录属于其子树。
                what = 'subtree' if cpath == tracked_path else 'ancestor'
                return (tracked_path, what)
        # 所有路径均不重叠时允许建立独立跟踪记录。
        return None

    # 为新路径建立本地跟踪记录，首轮调度由外层写占位记录后安排。
    def add_dir(self, dir_path):
        log.debug(f'adding dir_path {dir_path}')
        # 把查重、嵌套检查和插入放在同一临界区，避免并发加入重叠目录。
        with self.lock:
            # 已跟踪路径不再重复创建或排队。
            if dir_path in self.dir_states:
                return False
            # 在登记新目录前检查两个方向的路径包含关系。
            as_info = self.find_tracked_ancestor_or_subtree(dir_path)
            # 发现重叠时以参数错误返回冲突路径和关系。
            if as_info:
                raise MirrorException(-errno.EINVAL, f'{dir_path} is a {as_info[1]} of tracked path {as_info[0]}')
            # 新记录没有实例和选址时间，尚未计入任何实例负载。
            self.dir_states[dir_path] = DirectoryState()
            dir_state = self.dir_states[dir_path]
            log.debug(f'add dir_state: {dir_state}')
            # 当前构造函数初始为未关联，按这条创建路径不会命中恢复状态。
            if dir_state.state == State.INITIALIZING:
                return False
            # 切入首次分配流程，实际选址推迟到启动动作时。
            return self.set_state(dir_state, State.ASSOCIATING)

    # 外层等删除标记写请求返回后，在内存中安排解除关联。
    def remove_dir(self, dir_path):
        log.debug(f'removing dir_path {dir_path}')
        # 持锁检查停滞状态并设置删除意图，防止选址回调同时推进。
        with self.lock:
            dir_state = self.dir_states.get(dir_path, None)
            # 已无记录时不再安排删除。
            if not dir_state:
                return False
            log.debug(f'removing dir_state: {dir_state}')
            # 即使当前流程尚忙，后续写入和释放通知也要携带删除意图。
            dir_state.purging = True
            # advance the state machine with DISASSOCIATING state for removal
            # 停滞目录没有待返回的通知，不能只把删除排在原流程之后。
            if dir_state.stalled:
                # 切回稳定状态以便立即改走删除流程。
                dir_state.state = State.UNASSOCIATED
                # 以释放为已走过的步骤，无实例时直接删除映射键。
                dir_state.transition = StateTransition.transit(State.DISASSOCIATING, ActionType.NONE)
            # 空闲时立即启动，忙时让当前动作完成后接续删除。
            r = self.set_state(dir_state, State.DISASSOCIATING)
            log.debug(f'dir_state: {dir_state}')
            # 返回是否需要外层现在就调度该路径。
            return r

    # 启动时在调用方锁内对照两张持久化表，识别仍被目录引用的旧实例。
    def add_instances_initial(self, instance_ids):
        """Take care of figuring out instances which no longer exist
        and remove them. This is to be done only once on startup to
        identify instances which were previously removed but directories
        are still mapped (on-disk) to them.
        """
        # 按实例登记表补齐没有目录的实例，保留已经恢复的路径列表。
        for instance_id in instance_ids:
            # 只为反向索引中缺失的编号创建空列表。
            if not instance_id in self.instance_to_dir_map:
                self.instance_to_dir_map[instance_id] = []
        # 先收集失效编号，避免遍历期间修改反向索引。
        dead_instances = []
        # 反查每个目录归属是否仍有实例登记。
        for instance_id, _ in self.instance_to_dir_map.items():
            # 仅出现在目录表中的编号按失效实例处理。
            if not instance_id in instance_ids:
                dead_instances.append(instance_id)
        # 存在残余归属时复用失效迁移流程。
        if dead_instances:
            # 启动方随后统一调度所有恢复路径，这里无需返回单独的调度清单。
            self._remove_instances(dead_instances)

    # 区分启动核对与运行期实例加入，后者同时触发负载调整。
    def add_instances(self, instance_ids, initial_update=False):
        log.debug(f'adding instances: {instance_ids} initial_update {initial_update}')
        # 在同一把锁内完成成员更新、目标计算和候选状态切换。
        with self.lock:
            # 首次传入的是完整登记清单，只用于恢复和核对。
            if initial_update:
                # 复用当前锁，避免在启动清理时再次获取非重入锁。
                self.add_instances_initial(instance_ids)
            else:
                # 先计算加入前的实例数，以判断是否需要唤醒停滞目录。
                nr_instances = len(self.instance_to_dir_map)
                # 失效实例仍占反向索引位置，应从可用数中扣除。
                nr_dead_instances = len(self.dead_instances)
                # 反向索引非空时校正原有实例数。
                if nr_instances > 0:
                    # adjust dead instances
                    nr_instances -= nr_dead_instances
                # 从没有可用实例恢复时需要重试此前暂停的选址。
                include_stalled_dirs = nr_instances == 0
                # 把本次新增编号纳入选址范围，空增量也会继续执行均衡。
                for instance_id in instance_ids:
                    # 已有编号保留其原有目录负载。
                    if not instance_id in self.instance_to_dir_map:
                        self.instance_to_dir_map[instance_id] = []
                # 用所有跟踪目录数除以加入后的存活实例数取整，这里要求分母为正。
                dirs_per_instance = int(len(self.dir_states) /
                                        (len(self.instance_to_dir_map) - nr_dead_instances))
                # 目录少于实例时把目标下限设为一个，避免每个非空实例都被选中。
                if dirs_per_instance == 0:
                    dirs_per_instance += 1
                # 单独收集可以立即发起迁移的路径。
                shuffle_dirs = []
                # super set of directories which are candidates for shuffling -- choose
                # those which can be shuffle rightaway (others will be shuffled when
                # they reach idle state).
                # 按目标负载筛选迁出路径，必要时加入等待首次选址的目录。
                shuffle_dirs_ss = self.shuffle(dirs_per_instance, include_stalled_dirs)
                # 可用实例从零恢复时直接重试候选的原步骤，无需再插入释放流程。
                if include_stalled_dirs:
                    return shuffle_dirs_ss
                # 普通均衡逐个尝试安装迁移流程。
                for dir_path in shuffle_dirs_ss:
                    dir_state = self.dir_states[dir_path]
                    # 只把立即切换成功的路径返回调度器，忙路径由完成回调接续。
                    if self.set_state(dir_state, State.SHUFFLING):
                        shuffle_dirs.append(dir_path)
                log.debug(f'remapping directories: {shuffle_dirs}')
                # 返回需新排队的路径，空列表表示本轮没有立即可发的迁移。
                return shuffle_dirs

    # 运行期收到实例退出清单时，在策略锁内安排受影响的目录。
    def remove_instances(self, instance_ids):
        # 锁住成员清单和路径状态，避免迁移选择与解除归属同时修改列表。
        with self.lock:
            # 与已持锁的启动核对共用内部实现。
            return self._remove_instances(instance_ids)

    # 将失效实例排除出选址，并强制迁移其仍负责的目录。
    def _remove_instances(self, instance_ids):
        log.debug(f'removing instances: {instance_ids}')
        # 只返回需要立即调度的路径，其他迁移由在途动作接续。
        shuffle_dirs = []
        # 逐个检查退出编号是否仍占有目录。
        for instance_id in instance_ids:
            # 未登记的编号没有可迁移的本地归属。
            if not instance_id in self.instance_to_dir_map:
                continue
            # 空实例可直接移除，无需等待任何目录解除归属。
            if not self.instance_to_dir_map[instance_id]:
                self.instance_to_dir_map.pop(instance_id)
                continue
            # 仍有目录时先标为失效，最后一次解除归属才回收索引。
            self.dead_instances.append(instance_id)
            # 保留原路径列表，后续释放回调仍需按旧编号撤销归属。
            dir_paths = self.instance_to_dir_map[instance_id]
            log.debug(f'force shuffling instance_id {instance_id}, directories {dir_paths}')
            # 对每个受影响目录独立决定跳过、排队或立即迁移。
            for dir_path in dir_paths:
                dir_state = self.dir_states[dir_path]
                # 正在删除或已排队删除的路径无需重新分配，保留其删除请求。
                if self.is_state_scheduled(dir_state, State.DISASSOCIATING):
                    log.debug(f'dir_path {dir_path} is disassociating, ignoring...')
                    continue
                log.debug(f'shuffling dir_path {dir_path}')
                # 绕过普通时间限制和同状态去重，忙时仍只登记后继迁移。
                if self.set_state(dir_state, State.SHUFFLING, True):
                    # 立即进入迁移流程的路径需要由外层发起释放。
                    shuffle_dirs.append(dir_path)
        log.debug(f'shuffling {shuffle_dirs}')
        # 把需启动的路径交还实例变更处理方。
        return shuffle_dirs

    def dir_status(self, dir_path):
        with self.lock:
            dir_state = self.dir_states.get(dir_path, None)
            if not dir_state:
                raise MirrorException(-errno.ENOENT, f'{dir_path} is not tracked')
            res = {} # type: Dict
            if dir_state.stalled:
                res['state'] = 'stalled'
                res['reason'] = 'no mirror daemons running'
            elif dir_state.state == State.ASSOCIATING:
                res['state'] = 'mapping'
            else:
                state = None
                dstate = dir_state.state
                if dstate == State.ASSOCIATING:
                    state = 'mapping'
                elif dstate == State.DISASSOCIATING:
                    state = 'unmapping'
                elif dstate == State.SHUFFLING:
                    state = 'shuffling'
                elif dstate == State.ASSOCIATED:
                    state = 'mapped'
                elif dstate == State.INITIALIZING:
                    state = 'resolving'
                res['state'] = state
                res['instance_id'] = dir_state.instance_id
                res['last_shuffled'] = dir_state.mapped_time
            return res

    def instance_summary(self):
        with self.lock:
            res = {
                'mapping': {}
            } # type: Dict
            for instance_id, dir_paths in self.instance_to_dir_map.items():
                res['mapping'][instance_id] = f'{len(dir_paths)} directories'
            return res
