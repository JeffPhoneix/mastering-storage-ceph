// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Request.h"

#include "include/intarith.h" // for round_up_to()

#include <ostream>

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ssd::Request: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 预估普通写的数据空间，控制块由日志层根据条目数另计。
template <typename T>
void C_WriteRequest<T>::setup_buffer_resources(
    uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
    uint64_t *number_log_entries) {

  // 每次申请都从零重新累计，避免延迟重试时重复计费。
  *bytes_cached = 0;
  *bytes_allocated = 0;
  // 每个镜像区间会独立创建一条写操作。
  *number_log_entries = this->image_extents.size();

  // 按分段分别取整，两个短段仍各自占用整块空间。
  for (auto &extent : this->image_extents) {
    // 缓存有效字节不计对齐填充。
    *bytes_cached += extent.second;
    // 设备占用按最小分配单元向上取整。
    *bytes_allocated += round_up_to(extent.second, MIN_WRITE_ALLOC_SSD_SIZE);
  }
  // 普通写的所有有效数据都需要回写镜像。
  *bytes_dirtied = *bytes_cached;
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_CompAndWriteRequest<T> &req) {
  os << (C_WriteRequest<T>&)req
     << " cmp_bl=" << req.cmp_bl
     << ", read_bl=" << req.read_bl
     << ", compare_succeeded=" << req.compare_succeeded
     << ", mismatch_offset=" << req.mismatch_offset;
  return os;
}

// 重复写的逻辑脏字节和物理分配量来自不同长度。
template <typename T>
void C_WriteSameRequest<T>::setup_buffer_resources(
    uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
    uint64_t *number_log_entries) {
  // 调用方已将目标限定为一个区间，只生成一条日志。
  ceph_assert(this->image_extents.size() == 1);
  *number_log_entries = 1;
  // 回写需要覆盖整个镜像区间。
  *bytes_dirtied = this->image_extents[0].second;
  // 缓存只保留一份模式，分配时也只对模式长度取整。
  *bytes_cached = this->bl.length();
  *bytes_allocated = round_up_to(*bytes_cached, MIN_WRITE_ALLOC_SSD_SIZE);
}

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

// 为镜像上下文使用的通用日志实例化三类 SSD 写请求。
template class librbd::cache::pwl::ssd::C_WriteRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::ssd::C_WriteSameRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::ssd::C_CompAndWriteRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
