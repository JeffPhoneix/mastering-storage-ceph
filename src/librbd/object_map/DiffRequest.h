// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_DIFF_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_DIFF_REQUEST_H

#include "include/int_types.h"
#include "common/bit_vector.hpp"
#include "common/ceph_mutex.h"
#include "librbd/object_map/Types.h"
#include <set>
#include <shared_mutex> // for std::shared_lock

struct Context;

namespace librbd {

struct ImageCtx;

namespace object_map {

// 沿版本顺序合并对象映射，为整对象差异遍历或深拷贝生成两位差异状态。
template <typename ImageCtxT>
class DiffRequest {
public:
  // 调用方提供输出位图和完成通知，启动后由请求在完成时自行释放。
  static DiffRequest* create(ImageCtxT* image_ctx,
                             uint64_t snap_id_start, uint64_t snap_id_end,
                             uint64_t start_object_no, uint64_t end_object_no,
                             BitVector<2>* object_diff_state,
                             Context* on_finish) {
    return new DiffRequest(image_ctx, snap_id_start, snap_id_end,
                           start_object_no, end_object_no, object_diff_state,
                           on_finish);
  }

  // 保存版本端点和对象半开区间，实际读取从 send 开始。
  DiffRequest(ImageCtxT* image_ctx,
              uint64_t snap_id_start, uint64_t snap_id_end,
              uint64_t start_object_no, uint64_t end_object_no,
              BitVector<2>* object_diff_state, Context* on_finish);

  // 校验范围，可直接用内存表时同步完成，否则逐版异步读取。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |     /---------\
   *    |     |         |
   *    v     v         |
   * LOAD_OBJECT_MAP ---/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 借用源镜像的版本元数据、布局和当前打开的对象映射。
  ImageCtxT* m_image_ctx;
  // 比较起点的快照 ID，零表示从所有对象均为空洞的初态开始。
  uint64_t m_snap_id_start;
  // 比较终点，允许用 CEPH_NOSNAP 指定 HEAD。
  uint64_t m_snap_id_end;
  // 包含的首个对象号，区间结果从下标零开始存放。
  uint64_t m_start_object_no;
  // 不含的结束对象号，与零起点配合的 UINT64_MAX 表示深拷贝。
  uint64_t m_end_object_no;
  // 调用方持有的累积表，每项记录空洞或数据以及是否发生变化。
  BitVector<2>* m_object_diff_state;
  // 传递最终状态码，失败时调用方不能采用已计算的部分差异。
  Context* m_on_finish;

  // 按 ID 升序保留尚待处理的版本，不为虚拟零起点读取映射。
  std::set<uint64_t> m_snap_ids;
  // 当前正在校验或读取的版本，零为选取前的初值。
  uint64_t m_current_snap_id = 0;
  // 仅中间版本允许跳过 ENOENT，两个比较端点都不能跳过。
  bool m_ignore_enoent = false;

  // 选中版本的镜像字节数，供异步读取后按布局计算对象数。
  uint64_t m_current_size = 0;

  // 串行复用的对象类回复缓冲区，每轮提交前清空。
  bufferlist m_out_bl;

  // 根据对象范围判断是否采用区间遍历的空洞与缩容语义。
  bool is_diff_iterate() const;

  // 在镜像锁内核验特性、版本和快速差异标志并记录长度。
  int prepare_for_object_map();
  // 按对象号把当前表折入已有结果，长度不足时拒绝使用。
  int process_object_map(const BitVector<2>& object_map);

  // 接手已持有的读锁，选取下一版本并在提交或完成前解锁。
  void load_object_map(std::shared_lock<ceph::shared_mutex>* image_locker);
  // 解码一次读取并累积差异，成功或可跳过时继续下一版。
  void handle_load_object_map(int r);

  // 先通知结果再删除请求，调用者返回后不能再访问它。
  void finish(int r);

};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::DiffRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_DIFF_REQUEST_H
