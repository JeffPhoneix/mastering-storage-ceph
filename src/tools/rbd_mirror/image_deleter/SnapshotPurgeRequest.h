// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETER_SNAPSHOT_PURGE_REQUEST_H
#define CEPH_RBD_MIRROR_IMAGE_DELETER_SNAPSHOT_PURGE_REQUEST_H

#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <string>
#include <vector>

class Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_deleter {

// 在删除回收站镜像前串行清理其快照，任一步失败都停止本轮。
template <typename ImageCtxT = librbd::ImageCtx>
class SnapshotPurgeRequest {
public:
  // 分配一次性请求，发送后由完成路径自行释放。
  static SnapshotPurgeRequest* create(librados::IoCtx &io_ctx,
                                      const std::string &image_id,
                                      Context *on_finish) {
    return new SnapshotPurgeRequest(io_ctx, image_id, on_finish);
  }

  // 借用池上下文并复制本地镜像标识，回调须保持有效直至结束。
  SnapshotPurgeRequest(librados::IoCtx &io_ctx, const std::string &image_id,
                       Context *on_finish)
    : m_io_ctx(io_ctx), m_image_id(image_id), m_on_finish(on_finish) {
  }

  // 从打开镜像开始，调用者等最终回调再决定是否删除镜像。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN_IMAGE
   *    |
   *    v
   * ACQUIRE_LOCK
   *    |
   *    | (repeat for each snapshot)
   *    |/------------------------\
   *    |                         |
   *    v (skip if not needed)    |
   * SNAP_UNPROTECT               |
   *    |                         |
   *    v (skip if not needed)    |
   * SNAP_REMOVE -----------------/
   *    |
   *    v
   * CLOSE_IMAGE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 沿用外层删除请求的本地池和命名空间。
  librados::IoCtx &m_io_ctx;
  // 回收站中的镜像按本地标识打开，原名称可能已被复用。
  std::string m_image_id;
  // 向外层报告清理结果，忙错误由外层安排重试。
  Context *m_on_finish;

  // 打开期间持有的镜像上下文，打开失败或关闭后清空。
  ImageCtxT *m_image_ctx = nullptr;
  // 零表示尚无业务错误，负值优先于后续关闭结果。
  int m_ret_val = 0;

  // 复制本轮待处理的快照标识，只有删除成功才弹出末项。
  std::vector<librados::snap_t> m_snaps;
  // 当前快照的命名空间，与名称共同定位操作目标。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 保存当前名称，供解除保护和随后删除共用。
  std::string m_snap_name;

  // 按可修改非主镜像的策略打开本地镜像头。
  void open_image();
  // 打开成功才进入锁检查，失败直接结束。
  void handle_open_image(int r);

  // 存在独占锁对象时异步申请镜像所有权。
  void acquire_lock();
  // 取锁失败仍须关闭已经打开的镜像。
  void handle_acquire_lock(int r);

  // 一次复制待删列表，后续回调逐个推进。
  void start_snap_unprotect();
  // 检查末项的保护状态，无保护时直接删除。
  void snap_unprotect();
  // 仅在解除保护成功后更新缓存并继续删除。
  void handle_snap_unprotect(int r);

  // 为当前快照单独登记删除操作。
  void snap_remove();
  // 成功才推进列表，否则保留错误并关闭。
  void handle_snap_remove(int r);

  // 统一收回本轮打开的镜像资源。
  void close_image();
  // 关闭回调后不再访问镜像上下文。
  void handle_close_image(int r);

  // 选取最终错误并通知外层请求后自销毁。
  void finish(int r);

  // 返回操作结束时须调用的回调，空指针表示拒绝操作且已写入错误码。
  Context *start_lock_op(int* r);

};

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_deleter::SnapshotPurgeRequest<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_DELETER_SNAPSHOT_PURGE_REQUEST_H

