// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_REFRESH_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_REFRESH_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "common/bit_vector.hpp"
#include "common/ceph_mutex.h"

class Context;
class RWLock;

namespace librbd {

class ImageCtx;

namespace object_map {

// 打开指定版本的对象映射，校验可覆盖范围并在读取异常时准备保守副本。
template <typename ImageCtxT = ImageCtx>
class RefreshRequest {
public:
  // 由 ObjectMap 传入待发布的位图、配套锁和打开完成通知。
  static RefreshRequest *create(ImageCtxT &image_ctx,
				ceph::shared_mutex* object_map_lock,
                                ceph::BitVector<2> *object_map,
                                uint64_t snap_id, Context *on_finish) {
    return new RefreshRequest(image_ctx, object_map_lock, object_map, snap_id,
                              on_finish);
  }

  // 绑定目标版本和输出位置，加载期间先使用请求私有位图。
  RefreshRequest(ImageCtxT &image_ctx, ceph::shared_mutex* object_map_lock,
                 ceph::BitVector<2> *object_map, uint64_t snap_id,
                 Context *on_finish);

  // 读取版本大小，按对象数上限和版本类型决定打开方式。
  void send();

private:
  /**
   * @verbatim
   *
   * <start> -----> LOCK (skip if snapshot)
   *    *             |
   *    *             v  (other errors)
   *    *           LOAD * * * * * * * > INVALIDATE ------------\
   *    *             |    *                                    |
   *    *             |    * (-EINVAL or too small)             |
   *    *             |    * * * * * * > INVALIDATE_AND_RESIZE  |
   *    *             |                      |              *   |
   *    *             |                      |              *   |
   *    *             |                      v              *   |
   *    *             |                    RESIZE           *   |
   *    *             |                      |              *   |
   *    *             |                      |  * * * * * * *   |
   *    *             |                      |  *               |
   *    *             |                      v  v               |
   *    *             \--------------------> LOCK <-------------/
   *    *                                     |
   *    v                                     v
   * INVALIDATE_AND_CLOSE ---------------> <finish>
   *
   * @endverbatim
   */

  // 借用镜像的版本目录、特性标志与元数据池连接。
  ImageCtxT &m_image_ctx;
  // 保护调用方位图的整体替换和清空，读取期间无需一直持有。
  ceph::shared_mutex* m_object_map_lock;
  // 调用方所有的两位状态表，加载或补救结束后才发布。
  ceph::BitVector<2> *m_object_map;
  // CEPH_NOSNAP 表示需要尝试加锁的 HEAD，其他值指定快照。
  uint64_t m_snap_id;
  // 交回打开结果的上下文，持有外层 ObjectMap 的引用。
  Context *m_on_finish;

  // 启动时按布局换算的目标条目数，单位为对象。
  uint64_t m_object_count;
  // 暂存解码结果，异常时改存全部标为存在的备用表。
  ceph::BitVector<2> m_on_disk_object_map;
  // 仅加载返回 EINVAL 时置真，修复写入前需先清空损坏内容。
  bool m_truncate_on_disk_object_map;
  // 保存对象类加载回复，解码前与公开位图隔离。
  bufferlist m_out_bl;

  // 超限转失效关闭，快照跳过加锁，HEAD 尝试取锁。
  void send_lock();
  // 锁请求结束后衔接映射加载。
  Context *handle_lock(int *ret_val);

  // 向元数据池读取该版本的映射编码。
  void send_load();
  // 按读取结果与表长选择发布、失效或修复。
  Context *handle_load(int *ret_val);

  // 无法正常读取时构造保守状态并强制尝试标记失效。
  void send_invalidate();
  // 发布备用表并返回失效操作结果。
  Context *handle_invalidate(int *ret_val);

  // 在修复损坏或过短的映射前先禁用其存在性判断。
  void send_resize_invalidate();
  // 仅在失效成功后允许改写映射对象。
  Context *handle_resize_invalidate(int *ret_val);

  // 需要时先截断，再将持久化映射调整到目标长度。
  void send_resize();
  // 修复失败也使用保守内存表，保留失效状态。
  Context *handle_resize(int *ret_val);

  // 超限时以非强制模式请求失效，不分配超大位图。
  void send_invalidate_and_close();
  // 清空公开位图，并报告失效错误或容量超限。
  Context *handle_invalidate_and_close(int *ret_val);

  // 重新验证长度后在映射写锁内替换调用方位图。
  void apply();
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::RefreshRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_REFRESH_REQUEST_H
