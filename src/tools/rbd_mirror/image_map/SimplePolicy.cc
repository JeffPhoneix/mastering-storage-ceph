// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"

#include "SimplePolicy.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_map::SimplePolicy: " << this \
                           << " " << __func__ << ": "
namespace rbd {
namespace mirror {
namespace image_map {

// 由基类先登记本地实例，使初次分配有候选目标。
SimplePolicy::SimplePolicy(librados::IoCtx &ioctx)
  : Policy(ioctx) {
}

// 根据镜像状态总数估算均衡目标，分母只含存活实例。
size_t SimplePolicy::calc_images_per_instance(const InstanceToImageMap& map,
                                              size_t image_count) {
  size_t nr_instances = 0;
  // 遍历实例表时仍可能看到等待卸完镜像的失效实例。
  for (auto const &it : map) {
    // 失效实例不再承担新分配，不能摊薄目标负载。
    if (!Policy::is_dead_instance(it.first)) {
      ++nr_instances;
    }
  }
  // 至少要有一个可接管镜像的实例才能计算目标。
  ceph_assert(nr_instances > 0);

  // 整除舍去余数，目标用于挑选迁移候选，并非硬性容量上限。
  size_t images_per_instance = image_count / nr_instances;
  // 镜像少于实例时把目标提到一，避免让单镜像实例也迁出。
  if (images_per_instance == 0) {
    ++images_per_instance;
  }

  return images_per_instance;
}

// 扫描超过目标负载的实例，只提出迁移候选，暂不指定接收方。
void SimplePolicy::do_shuffle_add_instances(
    const InstanceToImageMap& map, size_t image_count,
    std::set<std::string> *remap_global_image_ids) {
  // 本轮各实例共用同一个目标，遍历过程中不重算。
  uint64_t images_per_instance = calc_images_per_instance(map, image_count);
  dout(5) << "images per instance=" << images_per_instance << dendl;

  // 逐一检查表中的实例，失效实例的强制迁移由基类另行安排。
  for (auto const &instance : map) {
    // 等于目标时也无需迁出。
    if (instance.second.size() <= images_per_instance) {
      continue;
    }

    auto it = instance.second.begin();
    // 只需抵消当前集合超过目标的部分。
    uint64_t cut_off = instance.second.size() - images_per_instance;

    // 按全局 ID 顺序检查，候选耗尽时允许仍有超额。
    while (it != instance.second.end() && cut_off > 0) {
      // 已在执行或排队的迁移抵扣一个名额，避免重复安排。
      if (Policy::is_image_shuffling(*it)) {
        --cut_off;
      // 其余镜像须空闲且满足迁移间隔才消耗名额。
      } else if (Policy::can_shuffle_image(*it)) {
        --cut_off;
        // 记录全局 ID，实际分配推迟到释放旧归属之后。
        remap_global_image_ids->emplace(*it);
      }

      // 暂不可迁移的镜像不抵扣名额，继续检查下一项。
      ++it;
    }
  }
}

// 选择镜像数最少的存活实例，负载相同时保留键序靠前者。
std::string SimplePolicy::do_map(const InstanceToImageMap& map,
                                 const std::string &global_image_id) {
  // 用尾迭代器表示尚未找到存活候选。
  auto min_it = map.end();
  // 扫描所有实例，确认目标镜像已从旧归属移除。
  for (auto it = map.begin(); it != map.end(); ++it) {
    ceph_assert(it->second.find(global_image_id) == it->second.end());
    // 尚未清空的失效实例仍在表内，但不能作为接收方。
    if (Policy::is_dead_instance(it->first)) {
      continue;
    // 首个存活实例提供比较基准。
    } else if (min_it == map.end()) {
      min_it = it;
    // 仅在负载严格更小时替换候选。
    } else if (it->second.size() < min_it->second.size()) {
      min_it = it;
    }
  }

  // 若不存在存活实例，无法生成有效的持久化归属。
  ceph_assert(min_it != map.end());
  dout(20) << "global_image_id=" << global_image_id << " maps to instance_id="
           << min_it->first << dendl;
  // 只返回实例 ID，双向索引由基类统一登记。
  return min_it->first;
}

} // namespace image_map
} // namespace mirror
} // namespace rbd
