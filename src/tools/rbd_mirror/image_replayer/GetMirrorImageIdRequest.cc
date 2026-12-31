// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_replayer/GetMirrorImageIdRequest.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::" \
                           << "GetMirrorImageIdRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_rados_callback;

// 从全局标识开始单次反查。
template <typename I>
void GetMirrorImageIdRequest<I>::send() {
  dout(20) << dendl;
  get_image_id();
}

// 在当前池的镜像关系对象上构造并提交只读请求。
template <typename I>
void GetMirrorImageIdRequest<I>::get_image_id() {
  dout(20) << dendl;

  // attempt to cross-reference a image id by the global image id
  librados::ObjectReadOperation op;
  // 查的是全局标识到池内标识的映射，无需镜像名称。
  librbd::cls_client::mirror_image_get_image_id_start(&op, m_global_image_id);

  // 回调保留请求地址，以便从成员缓冲区解码。
  librados::AioCompletion *aio_comp = create_rados_callback<
    GetMirrorImageIdRequest<I>,
    &GetMirrorImageIdRequest<I>::handle_get_image_id>(
      this);
  // 立即返回值只检查提交，查找结果由完成回调接收。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  // 交出提交方的完成对象引用，无需等待读取结束。
  aio_comp->release();
}

// 合并对象读取与响应解码的错误通道。
template <typename I>
void GetMirrorImageIdRequest<I>::handle_get_image_id(int r) {
  // 只有对象操作成功才可读取返回缓冲区。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    // 解码直接写入调用方的结果槽，解码错误也要向上传递。
    r = librbd::cls_client::mirror_image_get_image_id_finish(
      &iter, m_image_id);
  }

  dout(20) << "r=" << r << ", "
           << "image_id=" << *m_image_id << dendl;

  // 缺失与其他错误分别记录，均保留原码让两端准备流程自行判断。
  if (r < 0) {
    if (r == -ENOENT) {
      dout(10) << "global image " << m_global_image_id << " not registered"
               << dendl;
    } else {
      derr << "failed to retrieve image id: " << cpp_strerror(r) << dendl;
    }
    finish(r);
    return;
  }

  // 此时调用方可以使用池内标识继续查询。
  finish(0);
}

// 先调用上层完成函数，再销毁持有响应缓冲区的请求。
template <typename I>
void GetMirrorImageIdRequest<I>::finish(int r) {
  dout(20) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::GetMirrorImageIdRequest<librbd::ImageCtx>;
