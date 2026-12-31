// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_VALIDATE_POOL_REQUEST_H
#define CEPH_LIBRBD_IMAGE_VALIDATE_POOL_REQUEST_H

#include "include/common_fwd.h"
#include "include/rados/librados.hpp"
#include "include/buffer.h"

class Context;

namespace librbd {

struct ImageCtx;
namespace asio { struct ContextWQ; }

namespace image {

// 在数据池验证自管理快照和覆盖写能力，结果由池内各命名空间共享。
template <typename ImageCtxT>
class ValidatePoolRequest {
public:
  // 为目标池分配一次性验证请求，完成后请求自行释放。
  static ValidatePoolRequest* create(librados::IoCtx& io_ctx,
                                     Context *on_finish) {
    return new ValidatePoolRequest(io_ctx, on_finish);
  }

  // 复制调用方的池上下文，单独选择默认命名空间。
  ValidatePoolRequest(librados::IoCtx& io_ctx, Context *on_finish);

  // 先查已有验证进度，需要时才分配临时快照编号。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v           (overwrites validated)
   * READ RBD INFO  . . . . . . . . .
   *    |   .                       .
   *    |   . (snapshots validated) .
   *    |   . . . . . . . . . .     .
   *    v                     .     .
   * CREATE SNAPSHOT          .     .
   *    |                     .     .
   *    v                     .     .
   * WRITE RBD INFO           .     .
   *    |                     .     .
   *    v                     .     .
   * REMOVE SNAPSHOT          .     .
   *    |                     .     .
   *    v                     .     .
   * OVERWRITE RBD INFO < . . .     .
   *    |                           .
   *    v                           .
   * <finish>  < . . . . . .  . . . .`
   *
   * @endverbatim
   */

  // 独立的池句柄，所有探测都访问默认命名空间。
  librados::IoCtx m_io_ctx;
  // 借用该池客户端的运行上下文记录验证错误。
  CephContext* m_cct;
  // 交给创建镜像或池初始化流程的最终通知。
  Context* m_on_finish;

  // 初始写的错误跨越快照清理回调保存，零表示可以继续覆盖写。
  int m_ret_val = 0;
  // 保存整个验证对象的字节内容，按完整标记匹配进度。
  bufferlist m_out_bl;
  // 快照分配成功后填入的池内编号，仅用于配对删除。
  uint64_t m_snap_id = 0;

  // 读取池级标记，判断哪些探测已成功。
  void read_rbd_info();
  // 区分完成标记、中间标记、未知内容和读取错误。
  void handle_read_rbd_info(int r);

  // 尝试为本池分配自管理快照编号。
  void create_snapshot();
  // 分配失败直接结束，成功才写中间标记。
  void handle_create_snapshot(int r);

  // 排他创建验证对象，避免初写覆盖并发验证者的内容。
  void write_rbd_info();
  // 缓存初写错误并安排释放快照编号。
  void handle_write_rbd_info(int r);

  // 删除本请求成功分配的临时快照。
  void remove_snapshot();
  // 清理失败只记日志，下一步由先前的写结果决定。
  void handle_remove_snapshot(int r);

  // 从偏移零写入完成标记以实际探测覆盖能力。
  void overwrite_rbd_info();
  // 将不支持覆盖写转换为池配置错误。
  void handle_overwrite_rbd_info(int r);

  // 通知调用者后释放请求及其私有池句柄。
  void finish(int r);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::ValidatePoolRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_VALIDATE_POOL_REQUEST_H
