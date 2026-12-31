// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// GetUuidRequest 自持一份切到默认命名空间的 m_io_ctx，调用方的命名空间保持不变。
// send 从池级镜像对象读取标识，m_out_bl 保存待解码响应，m_cct 用于记录读取错误。
// 调用者提供的 m_mirror_uuid 在失败时被清空，空标识按不存在处理。
// finish 将最终返回码交给 m_on_finish 后销毁请求，输出字符串由调用方持有。
#ifndef CEPH_LIBRBD_MIRROR_GET_UUID_REQUEST_H
#define CEPH_LIBRBD_MIRROR_GET_UUID_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {

template <typename ImageCtxT = librbd::ImageCtx>
class GetUuidRequest {
public:
  static GetUuidRequest *create(librados::IoCtx& io_ctx,
                                std::string* mirror_uuid, Context* on_finish) {
    return new GetUuidRequest(io_ctx, mirror_uuid, on_finish);
  }

  GetUuidRequest(librados::IoCtx& io_ctx, std::string* mirror_uuid,
                 Context* on_finish);

  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_MIRROR_UUID
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  librados::IoCtx m_io_ctx;
  std::string* m_mirror_uuid;
  Context* m_on_finish;

  CephContext* m_cct;

  bufferlist m_out_bl;

  void get_mirror_uuid();
  void handle_get_mirror_uuid(int r);

  void finish(int r);
};

} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::GetUuidRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_GET_UUID_REQUEST_H
