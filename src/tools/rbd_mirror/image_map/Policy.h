// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_POLICY_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_POLICY_H

#include <map>
#include <set>
#include <string>
#include <tuple>
#include <boost/optional.hpp>

#include "cls/rbd/cls_rbd_types.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/image_map/StateTransition.h"
#include "tools/rbd_mirror/image_map/Types.h"

class Context;

namespace rbd {
namespace mirror {
namespace image_map {

// 维护每个镜像的归属和动作进度，外部写入与通知由 ImageMap 执行。
class Policy {
public:
  // 借用池上下文并把本地实例加入初始候选集合。
  Policy(librados::IoCtx &ioctx);

  // 允许 ImageMap 通过基类指针释放具体策略。
  virtual ~Policy() {
  }

  // init -- called during initialization
  // 从清理后的持久化映射重建索引，为每个旧归属准备接管动作。
  void init(
      const std::map<std::string, cls::rbd::MirrorImageMap> &image_mapping);

  // lookup an image from the map
  // 返回锁内复制的当前归属，未找到时实例 ID 为空。
  LookupInfo lookup(const std::string &global_image_id);

  // add, remove
  // 返回真表示需要立即调度，已有流程接管请求时返回假。
  bool add_image(const std::string &global_image_id);
  // 请求解除归属，未知镜像无需启动动作。
  bool remove_image(const std::string &global_image_id);

  // shuffle images when instances are added/removed
  // 首轮以传入集合核对存活实例，后续增量加入并输出需立即调度的镜像。
  void add_instances(const InstanceIds &instance_ids,
                     GlobalImageIds* global_image_ids);
  // 标记退出的实例并返回可立即启动强制迁移的镜像。
  void remove_instances(const InstanceIds &instance_ids,
                        GlobalImageIds* global_image_ids);

  // 执行本步一次性的前置操作，返回调用方应发出的外部动作。
  ActionType start_action(const std::string &global_image_id);
  // 消费外部结果，返回真表示还需调度重试或后继动作。
  bool finish_action(const std::string &global_image_id, int r);

protected:
  // 实例 ID 对应其名下全局镜像 ID 集合，空集合也可参与选址。
  typedef std::map<std::string, std::set<std::string> > InstanceToImageMap;

  // 调用方须持有映射锁，失效标记和实例负载必须一起读取。
  bool is_dead_instance(const std::string instance_id) {
    ceph_assert(ceph_mutex_is_locked(m_map_lock));
    // 仅检查显式标记，实例表中没有该键并不等于已标记失效。
    return m_dead_instances.find(instance_id) != m_dead_instances.end();
  }

  // 正在迁移或已有迁移排队时，均衡时应抵扣一个名额。
  bool is_image_shuffling(const std::string &global_image_id);
  // 普通均衡要求流程空闲且距上次映射已达配置间隔。
  bool can_shuffle_image(const std::string &global_image_id);

  // map an image (global image id) to an instance
  // 子类在映射锁内选择目标，返回非空实例 ID。
  virtual std::string do_map(const InstanceToImageMap& map,
                             const std::string &global_image_id) = 0;

  // shuffle images when instances are added/removed
  // 子类依据实例负载和镜像状态总数选出需重新分配的全局 ID。
  virtual void do_shuffle_add_instances(
      const InstanceToImageMap& map, size_t image_count,
      std::set<std::string> *remap_global_image_ids) = 0;

private:
  // 同一镜像只运行一段流程，另保留一个可被覆盖的后继请求。
  struct ImageState {
    // 用空串表示尚未选址或刚解除内存归属。
    std::string instance_id = UNMAPPED_INSTANCE_ID;
    // 记录选定实例时的系统时间，解除归属时归零。
    utime_t mapped_time;

    // 新镜像从未关联状态开始，等待策略选址。
    ImageState() {}
    // 恢复时保留原实例和时间，避免重新计算迁移间隔起点。
    ImageState(const std::string& instance_id, const utime_t& mapped_time)
      : instance_id(instance_id), mapped_time(mapped_time) {
    }

    // active state and action
    // 当前流程决定如何解释后续动作的完成事件。
    StateTransition::State state = StateTransition::STATE_UNASSOCIATED;
    // 当前步骤保留到结果可推进为止，失败时可原步重试。
    StateTransition::Transition transition;

    // next scheduled state
    // 有在途流程时保存后继目标，空值表示无需接续。
    boost::optional<StateTransition::State> next_state = boost::none;
  };

  // 以全局 ID 索引状态，未绑定实例的中间步骤也保留在表内。
  typedef std::map<std::string, ImageState> ImageStates;

  // 借用本地上下文读取实例身份和迁移间隔配置。
  librados::IoCtx &m_ioctx;

  // 读锁保护归属快照，写锁串行修改两张索引、失效集合及流程状态。
  ceph::shared_mutex m_map_lock;        // protects m_map
  // 供选址和迁移扫描的反向索引，失效实例可暂留至最后一个镜像移走。
  InstanceToImageMap m_map; // instance_id -> global_id map

  // 记录各镜像的归属与动作，供查找和异步回调继续推进。
  ImageStates m_image_states;
  // 保存仍有镜像待迁出的失效实例，选址时跳过这些实例。
  std::set<std::string> m_dead_instances;

  // 仅首次加入实例时把传入列表作为完整存活集合核对。
  bool m_initial_update = true;

  // 已持写锁的入口，供首次核对和显式移除共用。
  void remove_instances(const ceph::shared_mutex& lock,
			const InstanceIds &instance_ids,
                        GlobalImageIds* global_image_ids);

  // 返回真表示立即启动，强制模式允许与当前流程相同的请求再次排队。
  bool set_state(ImageState* image_state, StateTransition::State state,
                 bool ignore_current_state);

  // 执行表项指定的内存操作，回收后调用方不能再访问原状态。
  void execute_policy_action(const std::string& global_image_id,
                             ImageState* image_state,
                             StateTransition::PolicyAction policy_action);

  // 在写锁内选址并同步更新归属、时间和实例负载。
  void map(const std::string& global_image_id, ImageState* image_state);
  // 解除内存归属，最后一个镜像移走时清理失效实例。
  void unmap(const std::string &global_image_id, ImageState* image_state);

  // 同时匹配当前与待执行流程，防止漏掉排队中的请求。
  bool is_state_scheduled(const ImageState& image_state,
                          StateTransition::State state) const;

};

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_POLICY_H
