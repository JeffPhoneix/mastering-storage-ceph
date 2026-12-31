// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_SSD_REQUEST_H
#define CEPH_LIBRBD_CACHE_SSD_REQUEST_H

#include "librbd/cache/pwl/Request.h"

#include <iosfwd>

namespace librbd {
class BlockGuardCell;

namespace cache {
namespace pwl {

template<typename T>
class AbstractWriteLog;

namespace ssd {

// 普通写和比较成功后的写共享 SSD 分段计费规则。
template <typename T>
class C_WriteRequest : public pwl::C_WriteRequest<T> {
public:
  // 比较写保留两份输入和差异位置指针，供范围保护内的读后比较使用。
  C_WriteRequest(
      T &pwl, const utime_t arrived, io::Extents &&image_extents,
      bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
      const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req)
    : pwl::C_WriteRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(cmp_bl),
        std::move(bl), mismatch_offset, fadvise_flags,
        lock, perfcounter, user_req) {}

  // 普通写直接移交镜像区间及连续数据，基类保存日志锁与用户回调。
  C_WriteRequest(
      T &pwl, const utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req)
    : pwl::C_WriteRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(bl),
        fadvise_flags, lock, perfcounter, user_req) {}
protected:
  // 分别返回缓存数据量、脏数据量、对齐后的数据占用和所需条目数。
  void setup_buffer_resources(
      uint64_t *bytes_cached, uint64_t *bytes_dirtied,
      uint64_t *bytes_allocated, uint64_t *number_log_entries) override;
};

// 比较写的预读由通用日志发起，只有匹配才进入此类继承的写分配路径。
template <typename T>
class C_CompAndWriteRequest : public C_WriteRequest<T> {
public:
  // 把期望数据和待写数据分别转交，差异下标写回调用方提供的位置。
  C_CompAndWriteRequest(
      T &pwl, const utime_t arrived, io::Extents &&image_extents,
      bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
      const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req)
    : C_WriteRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(cmp_bl),
        std::move(bl), mismatch_offset,fadvise_flags,
        lock, perfcounter, user_req) {}

  const char *get_name() const override {
    return "C_CompAndWriteRequest";
  }
  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_CompAndWriteRequest<U> &req);
};

// 重复写按一个模式申请缓存，但按整个镜像区间跟踪脏数据。
template <typename T>
class C_WriteSameRequest : public pwl::C_WriteSameRequest<T> {
public:
  // 基类接管模式和目标区间，后续创建专用的重复写操作。
  C_WriteSameRequest(
      T &pwl, const utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req)
    : pwl::C_WriteSameRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(bl), fadvise_flags,
        lock, perfcounter, user_req) {}

  // 为单区间重复写返回一条记录及模式所需的对齐空间。
  void setup_buffer_resources(
      uint64_t *bytes_cached, uint64_t *bytes_dirtied,
      uint64_t *bytes_allocated, uint64_t *number_log_entries) override;
};

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_SSD_REQUEST_H
