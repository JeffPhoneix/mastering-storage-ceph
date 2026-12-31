// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Policy.h"

#include "common/debug.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"

#include "librbd/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_map::Policy: " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_map {

namespace {

// 仅发送给实例的动作才可能因目标已失效而放弃重试。
bool is_instance_action(ActionType action_type) {
  switch (action_type) {
  // 接管和释放都依赖指定实例响应。
  case ACTION_TYPE_ACQUIRE:
  case ACTION_TYPE_RELEASE:
    return true;
  // 空动作和两类映射写入均不依赖实例应答。
  case ACTION_TYPE_NONE:
  case ACTION_TYPE_MAP_UPDATE:
  case ACTION_TYPE_MAP_REMOVE:
    break;
  }
  return false;
}

} // anonymous namespace

using ::operator<<;
using librbd::util::unique_lock_name;

// 每个策略对象独立持锁，初始化时先登记本地实例。
Policy::Policy(librados::IoCtx &ioctx)
  : m_ioctx(ioctx),
    m_map_lock(ceph::make_shared_mutex(
     unique_lock_name("rbd::mirror::image_map::Policy::m_map_lock", this))) {

  // map should at least have once instance
  // 将连接实例号转为映射表使用的字符串键。
  std::string instance_id = stringify(ioctx.get_instance_id());
  // 即使还没有镜像，也要让本地实例参与负载比较。
  m_map.emplace(instance_id, std::set<std::string>{});
}

// 领导者加载成功后，按原归属重建内存索引和待接管流程。
void Policy::init(
    const std::map<std::string, cls::rbd::MirrorImageMap> &image_mapping) {
  dout(20) << dendl;

  // 写锁覆盖整批恢复，查找方不会看到只填好一侧的索引。
  std::unique_lock map_lock{m_map_lock};
  // 每条记录的键是全局镜像 ID，值必须指向具体实例。
  for (auto& it : image_mapping) {
    ceph_assert(!it.second.instance_id.empty());
    // 将镜像计入原实例负载，同一归属不应重复装入。
    auto map_result = m_map[it.second.instance_id].emplace(it.first);
    ceph_assert(map_result.second);

    // 保留原映射时间，后续均衡仍按原来的时间起算。
    auto image_state_result = m_image_states.emplace(
      it.first, ImageState{it.second.instance_id, it.second.mapped_time});
    ceph_assert(image_state_result.second);

    // ensure we (re)send image acquire actions to the instance
    auto& image_state = image_state_result.first->second;
    // 初始化流程从接管开始，跳过选址和写映射步骤。
    auto start_action = set_state(&image_state,
                                  StateTransition::STATE_INITIALIZING, false);
    // 新建状态必须能立即启动，调用方将逐个调度这些镜像。
    ceph_assert(start_action);
  }
}

// 返回策略当前看到的归属，可能早于对象写入完成。
LookupInfo Policy::lookup(const std::string &global_image_id) {
  dout(20) << "global_image_id=" << global_image_id << dendl;

  // 读锁防止选址或解绑在复制实例 ID 与时间之间插入。
  std::shared_lock map_lock{m_map_lock};
  LookupInfo info;

  // 从镜像状态直接查找，未找到时保留默认的空归属。
  auto it = m_image_states.find(global_image_id);
  if (it != m_image_states.end()) {
    // 两个字段取自同一轮映射，解锁后调用方使用其副本。
    info.instance_id = it->second.instance_id;
    info.mapped_time = it->second.mapped_time;
  }
  return info;
}

// 收到新增镜像时，决定是否需要新调度一次关联流程。
bool Policy::add_image(const std::string &global_image_id) {
  dout(5) << "global_image_id=" << global_image_id << dendl;

  // 在写锁内创建或复用状态，避免与动作完成时的状态回收交错。
  std::unique_lock map_lock{m_map_lock};
  // 已存在的镜像沿用原状态和待执行动作。
  auto image_state_result = m_image_states.emplace(global_image_id,
                                                   ImageState{});
  auto& image_state = image_state_result.first->second;
  // 恢复流程已经安排接管，启动时重复发现同一镜像无需再排队。
  if (image_state.state == StateTransition::STATE_INITIALIZING) {
    // avoid duplicate acquire notifications upon leader startup
    return false;
  }

  // 空闲时立即启动关联，忙时由当前流程收尾后接续。
  return set_state(&image_state, StateTransition::STATE_ASSOCIATING, false);
}

// 请求释放镜像并移除映射，返回是否需要立即调度。
bool Policy::remove_image(const std::string &global_image_id) {
  dout(5) << "global_image_id=" << global_image_id << dendl;

  // 将查找和登记解除请求置于同一写锁内，防止状态在两者之间被删。
  std::unique_lock map_lock{m_map_lock};
  auto it = m_image_states.find(global_image_id);
  // 没有状态就没有可释放的归属，不为删除事件新建记录。
  if (it == m_image_states.end()) {
    return false;
  }

  auto& image_state = it->second;
  // 若有动作在途，先记下解除请求，等待该流程结束。
  return set_state(&image_state, StateTransition::STATE_DISSOCIATING, false);
}

// 合入实例列表，先处理失效归属，再选出普通均衡候选。
void Policy::add_instances(const InstanceIds &instance_ids,
                           GlobalImageIds* global_image_ids) {
  dout(5) << "instance_ids=" << instance_ids << dendl;

  // 持写锁完成成员变更和候选筛选，期间动作回调不能改变负载。
  std::unique_lock map_lock{m_map_lock};
  // 逐个登记非空实例 ID，重复加入时保留已有镜像集合。
  for (auto& instance : instance_ids) {
    ceph_assert(!instance.empty());
    m_map.emplace(instance, std::set<std::string>{});
  }

  // post-failover, remove any dead instances and re-shuffle their images
  // 仅首轮将未出现在列表中的旧实例视为失效，后续列表可以只是增量。
  if (m_initial_update) {
    dout(5) << "initial instance update" << dendl;
    // 即便本轮没有失效实例，也不再执行全量核对。
    m_initial_update = false;

    // 用本轮传入的实例集合核对从持久化记录恢复的归属。
    std::set<std::string> alive_instances(instance_ids.begin(),
                                          instance_ids.end());
    InstanceIds dead_instances;
    // 先收集缺席的实例，遍历结束后才能安全删除空实例条目。
    for (auto& map_pair : m_map) {
      // 旧表中存在但首轮列表未包含的实例需要退出分配。
      if (alive_instances.find(map_pair.first) == alive_instances.end()) {
        dead_instances.push_back(map_pair.first);
      }
    }

    // 有缺席实例时复用已持锁入口，强制迁移结果直接追加到输出。
    if (!dead_instances.empty()) {
      remove_instances(m_map_lock, dead_instances, global_image_ids);
    }
  }

  GlobalImageIds shuffle_global_image_ids;
  // 以全部镜像状态数估算负载，包括暂未绑定实例的中间状态。
  do_shuffle_add_instances(m_map, m_image_states.size(), &shuffle_global_image_ids);
  dout(5) << "shuffling global_image_ids=[" << shuffle_global_image_ids
          << "]" << dendl;
  // 逐个把选出的全局 ID 转为迁移流程，候选必须仍有状态。
  for (auto& global_image_id : shuffle_global_image_ids) {
    auto it = m_image_states.find(global_image_id);
    ceph_assert(it != m_image_states.end());

    auto& image_state = it->second;
    // 只有立即启动的迁移才交给调用方调度，排队项由在途流程接续。
    if (set_state(&image_state, StateTransition::STATE_SHUFFLING, false)) {
      global_image_ids->emplace(global_image_id);
    }
  }
}

// 响应实例退出事件，向调用方返回需要立即调度的镜像。
void Policy::remove_instances(const InstanceIds &instance_ids,
                              GlobalImageIds* global_image_ids) {
  // 写锁使失效标记与迁移登记对并发选址同时可见。
  std::unique_lock map_lock{m_map_lock};
  // 复用首轮存活核对的清理逻辑，不重复获取写锁。
  remove_instances(m_map_lock, instance_ids, global_image_ids);
}

// 在已有写锁下处理退出实例，保留仍被释放通知引用的归属。
void Policy::remove_instances(const ceph::shared_mutex& lock,
                              const InstanceIds &instance_ids,
                              GlobalImageIds* global_image_ids) {
  // 由两个入口负责加锁，内部直接修改实例表和镜像状态。
  ceph_assert(ceph_mutex_is_wlocked(m_map_lock));
  dout(5) << "instance_ids=" << instance_ids << dendl;

  // 逐个查找退出实例，已清理或未知的实例无需重复迁移。
  for (auto& instance_id : instance_ids) {
    auto map_it = m_map.find(instance_id);
    if (map_it == m_map.end()) {
      continue;
    }

    auto& instance_global_image_ids = map_it->second;
    // 无镜像的实例可立即移除，不需要保留失效标记。
    if (instance_global_image_ids.empty()) {
      m_map.erase(map_it);
      continue;
    }

    // 先禁止新的分配，旧归属仍供释放和失败判定使用。
    m_dead_instances.insert(instance_id);
    dout(5) << "force shuffling: instance_id=" << instance_id << ", "
            << "global_image_ids=[" << instance_global_image_ids << "]"<< dendl;
    // 遍历旧实例名下的镜像，此处只安排动作，不直接修改该集合。
    for (auto& global_image_id : instance_global_image_ids) {
      auto it = m_image_states.find(global_image_id);
      ceph_assert(it != m_image_states.end());

      auto& image_state = it->second;
      // 正在解除或等待解除的镜像不再分配给其他实例。
      if (is_state_scheduled(image_state,
                             StateTransition::STATE_DISSOCIATING)) {
        // don't shuffle images that no longer exist
        continue;
      }

      // 强制迁移绕过冷却期，即使正在迁移也允许再排一次。
      if (set_state(&image_state, StateTransition::STATE_SHUFFLING, true)) {
        // 忙碌镜像留给回调推进，仅把立即启动的镜像加入输出。
        global_image_ids->emplace(global_image_id);
      }
    }
  }
}

// 在 ImageMap 查询归属并发出外部动作之前，准备本步所需的内存状态。
ActionType Policy::start_action(const std::string &global_image_id) {
  // 写锁串行化前置操作和标记清除，避免重试时重复选址。
  std::unique_lock map_lock{m_map_lock};

  // 调度集合只能引用尚未回收且已有外部动作的镜像。
  auto it = m_image_states.find(global_image_id);
  ceph_assert(it != m_image_states.end());

  auto& image_state = it->second;
  auto& transition = image_state.transition;
  ceph_assert(transition.action_type != ACTION_TYPE_NONE);

  dout(5) << "global_image_id=" << global_image_id << ", "
          << "state=" << image_state.state << ", "
          << "action_type=" << transition.action_type << dendl;
  // 需要写映射时先选址，使随后的查找能取到目标实例和时间。
  if (transition.start_policy_action) {
    execute_policy_action(global_image_id, &image_state,
                          *transition.start_policy_action);
    // 消耗一次性操作，写失败重试时沿用同一归属。
    transition.start_policy_action = boost::none;
  }
  // 外部写入或通知由调用方在策略锁外发起。
  return transition.action_type;
}

// 消费一次外部结果，决定原步重试、继续下一步或结束调度。
bool Policy::finish_action(const std::string &global_image_id, int r) {
  // 持写锁读取最新失效标记，并与并发新增或解除请求串行推进状态。
  std::unique_lock map_lock{m_map_lock};

  // 完成事件依赖原镜像状态仍在，回收只能发生在相应动作收尾时。
  auto it = m_image_states.find(global_image_id);
  ceph_assert(it != m_image_states.end());

  auto& image_state = it->second;
  auto& transition = image_state.transition;
  dout(5) << "global_image_id=" << global_image_id << ", "
          << "state=" << image_state.state << ", "
          << "action_type=" << transition.action_type << ", "
          << "r=" << r << dendl;

  // retry on failure unless it's an RPC message to an instance that is dead
  // 写入失败一律重试，通知失败也只有目标非空且已标记失效才允许推进。
  if (r < 0 &&
      (!is_instance_action(image_state.transition.action_type) ||
       image_state.instance_id == UNMAPPED_INSTANCE_ID ||
       m_dead_instances.find(image_state.instance_id) ==
         m_dead_instances.end())) {
    // 保留原动作并要求重新调度，不消费收尾操作或后继请求。
    return true;
  }

  // 查表会覆盖当前步骤，先保存刚完成动作的收尾操作。
  auto finish_policy_action = transition.finish_policy_action;
  // 只有成功或允许忽略的失败才能切换到下一步。
  StateTransition::transit(image_state.state, &image_state.transition);
  // 表项带终态时整段流程结束，此时才能接续其他请求。
  if (transition.finish_state) {
    // in-progress state machine complete
    ceph_assert(StateTransition::is_idle(*transition.finish_state));
    // 先落到空闲状态并清空动作，使后继流程从空动作开始查表。
    image_state.state = *transition.finish_state;
    image_state.transition = {};
  }

  // 忙时登记的最后一个目标在本轮结束后立即转为当前流程。
  if (StateTransition::is_idle(image_state.state) && image_state.next_state) {
    // advance to pending state machine
    // 在旧步骤收尾之前启动后继，避免重新关联所需的状态被回收。
    bool start_action = set_state(&image_state, *image_state.next_state, false);
    ceph_assert(start_action);
  }

  // image state may get purged in execute_policy_action()
  // 收尾可能擦除当前条目，须提前记下是否还要调度。
  bool pending_action = image_state.transition.action_type != ACTION_TYPE_NONE;
  // 执行旧步骤留下的解绑或回收操作，之后不能再解引用原状态。
  if (finish_policy_action) {
    execute_policy_action(global_image_id, &image_state, *finish_policy_action);
  }

  // 真值使 ImageMap 将该全局 ID 放回待处理集合。
  return pending_action;
}

// 在调用方持有的写锁内执行表项指定的本地变更。
void Policy::execute_policy_action(
    const std::string& global_image_id, ImageState* image_state,
    StateTransition::PolicyAction policy_action) {
  dout(5) << "global_image_id=" << global_image_id << ", "
          << "policy_action=" << policy_action << dendl;

  switch (policy_action) {
  // 写入映射前先建立可供查找的实例归属。
  case StateTransition::POLICY_ACTION_MAP:
    map(global_image_id, image_state);
    break;
  // 释放步骤结束后清除旧归属，保留后续动作所需的状态。
  case StateTransition::POLICY_ACTION_UNMAP:
    unmap(global_image_id, image_state);
    break;
  case StateTransition::POLICY_ACTION_REMOVE:
    // 只有仍停在未关联终态时才回收，已接续的新关联需保留状态。
    if (image_state->state == StateTransition::STATE_UNASSOCIATED) {
      // 回收前应已完成解绑且不存在尚未消费的后继请求。
      ceph_assert(image_state->instance_id == UNMAPPED_INSTANCE_ID);
      ceph_assert(!image_state->next_state);
      // 擦除后传入的状态指针立即失效。
      m_image_states.erase(global_image_id);
    }
    break;
  }
}

// 为镜像选择实例，并在同一临界区登记映射时间和负载。
void Policy::map(const std::string& global_image_id, ImageState* image_state) {
  // 选址依据的负载在登记完成前不能被其他动作改变。
  ceph_assert(ceph_mutex_is_wlocked(m_map_lock));

  std::string instance_id = image_state->instance_id;
  // 已绑定且未标记失效时沿用原归属，不刷新迁移时间。
  if (instance_id != UNMAPPED_INSTANCE_ID && !is_dead_instance(instance_id)) {
    return;
  }
  // 原实例已失效时先从旧集合移除，避免同一镜像计入两份负载。
  if (is_dead_instance(instance_id)) {
    unmap(global_image_id, image_state);
  }

  // 由具体策略选择可用实例，空 ID 不能写入映射。
  instance_id = do_map(m_map, global_image_id);
  ceph_assert(!instance_id.empty());
  dout(5) << "global_image_id=" << global_image_id << ", "
          << "instance_id=" << instance_id << dendl;

  // 以本地选址时刻作为迁移间隔起点，后续写入会携带该时间。
  image_state->instance_id = instance_id;
  image_state->mapped_time = ceph_clock_now();

  // 反向索引只允许新增一次，供下次选址统计负载。
  auto ins = m_map[instance_id].emplace(global_image_id);
  ceph_assert(ins.second);
}

// 解除镜像的内存归属，并按需清理已经卸空的失效实例。
void Policy::unmap(const std::string &global_image_id,
                   ImageState* image_state) {
  // 写锁覆盖负载扣减和状态清空，防止查找读到过期归属。
  ceph_assert(ceph_mutex_is_wlocked(m_map_lock));

  std::string instance_id = image_state->instance_id;
  // 已解除的镜像无需再扣减负载，也不能用空键创建实例。
  if (instance_id == UNMAPPED_INSTANCE_ID) {
    return;
  }

  dout(5) << "global_image_id=" << global_image_id << ", "
          << "instance_id=" << instance_id << dendl;

  ceph_assert(!instance_id.empty());
  // 从旧实例集合移除后清空实例和时间，镜像状态仍可继续流转。
  m_map[instance_id].erase(global_image_id);
  image_state->instance_id = UNMAPPED_INSTANCE_ID;
  image_state->mapped_time = {};

  // 仅失效实例在最后一个镜像移出后退出表，空闲存活实例仍可接收分配。
  if (is_dead_instance(instance_id) && m_map[instance_id].empty()) {
    dout(5) << "removing dead instance_id=" << instance_id << dendl;
    // 同时清除实例条目和失效标记，后续查找不再依赖旧归属。
    m_map.erase(instance_id);
    m_dead_instances.erase(instance_id);
  }
}

// 供均衡扫描判断该镜像是否已经占用迁移名额。
bool Policy::is_image_shuffling(const std::string &global_image_id) {
  // 调用方持锁遍历实例集合，确保对应镜像状态仍存在。
  ceph_assert(ceph_mutex_is_locked(m_map_lock));

  auto it = m_image_states.find(global_image_id);
  ceph_assert(it != m_image_states.end());
  auto& image_state = it->second;

  // avoid attempting to re-shuffle a pending shuffle
  // 当前或后继流程只要有一个是迁移，就计入已安排数量。
  auto result = is_state_scheduled(image_state,
                                   StateTransition::STATE_SHUFFLING);
  dout(20) << "global_image_id=" << global_image_id << ", "
           << "result=" << result << dendl;
  return result;
}

// 判断普通均衡能否立即迁移此镜像，实例退出不经过这项筛选。
bool Policy::can_shuffle_image(const std::string &global_image_id) {
  // 在均衡扫描所持的锁内同时检查流程状态和映射时间。
  ceph_assert(ceph_mutex_is_locked(m_map_lock));

  // 从本地池上下文读取迁移最小间隔，单位为秒。
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  int migration_throttle = cct->_conf.get_val<uint64_t>(
    "rbd_mirror_image_policy_migration_throttle");

  // 候选来自实例负载集合，必须有对应的镜像状态。
  auto it = m_image_states.find(global_image_id);
  ceph_assert(it != m_image_states.end());
  auto& image_state = it->second;

  // 冷却期从上次建立归属时起算，恢复时沿用持久化时间。
  utime_t last_shuffled_time = image_state.mapped_time;

  // idle images that haven't been recently remapped can shuffle
  utime_t now = ceph_clock_now();
  // 流程必须空闲，间隔非正时免等，否则达到阈值即可迁移。
  auto result = (StateTransition::is_idle(image_state.state) &&
                 ((migration_throttle <= 0) ||
                  (now - last_shuffled_time >= migration_throttle)));
  dout(10) << "global_image_id=" << global_image_id << ", "
           << "migration_throttle=" << migration_throttle << ", "
           << "last_shuffled_time=" << last_shuffled_time << ", "
           << "result=" << result << dendl;
  return result;
}

// 将目标流程立即启动或记入唯一的后继位置，返回是否需立即调度。
bool Policy::set_state(ImageState* image_state, StateTransition::State state,
                       bool ignore_current_state) {
  // 普通请求与当前流程相同时取消旧后继，强制请求可跳过此合并。
  if (!ignore_current_state && image_state->state == state) {
    image_state->next_state = boost::none;
    return false;
  // 空闲时直接安装新流程，清除已消费的后继目标。
  } else if (StateTransition::is_idle(image_state->state)) {
    image_state->state = state;
    image_state->next_state = boost::none;

    // 从空动作查出第一步，合法流程必须先产生外部动作。
    StateTransition::transit(image_state->state, &image_state->transition);
    ceph_assert(image_state->transition.action_type != ACTION_TYPE_NONE);
    ceph_assert(!image_state->transition.finish_state);
    return true;
  }

  // 忙时只保留最新目标，不打断当前动作，也不另行调度。
  image_state->next_state = state;
  return false;
}

// 查找指定流程时同时考虑正在执行和已排队的目标。
bool Policy::is_state_scheduled(const ImageState& image_state,
                                StateTransition::State state) const {
  return (image_state.state == state ||
          (image_state.next_state && *image_state.next_state == state));
}

} // namespace image_map
} // namespace mirror
} // namespace rbd
