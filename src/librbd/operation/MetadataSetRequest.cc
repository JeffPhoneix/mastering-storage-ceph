// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/MetadataSetRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::MetadataSetRequest: "

namespace librbd {
namespace operation {

// 固定本次事件和元数据写入共用的键值副本。
template <typename I>
MetadataSetRequest<I>::MetadataSetRequest(I &image_ctx,
                                          Context *on_finish,
                                          const std::string &key,
                                          const std::string &value)
  : Request<I>(image_ctx, on_finish), m_key(key), m_value(value) {
}

// 通过基类日志阶段后进入单次写入路径。
template <typename I>
void MetadataSetRequest<I>::send_op() {
  send_metadata_set();
}

// 写入结果直接决定请求完成，无需额外读取确认。
template <typename I>
bool MetadataSetRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << " r=" << r << dendl;

  // 写失败时保留负值，外层通知包装器据此跳过广播。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  return true;
}

// 将单键输入适配为对象类的批量元数据写入。
template <typename I>
void MetadataSetRequest<I>::send_metadata_set() {
  I &image_ctx = this->m_image_ctx;
  // 发送时沿用操作层的本地所有权锁，快照限制已在入口检查。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 将值追加到请求内新建的缓冲区，不会拼接存储端旧值。
  m_data[m_key].append(m_value);
  librados::ObjectWriteOperation op;
  // 只将本次提供的键值表编码到写操作中。
  cls_client::metadata_set(&op, m_data);

  // 完成句柄把实际写入结果交回请求基类。
  librados::AioCompletion *comp = this->create_callback_completion();
  // 通过元数据池访问镜像头，数据对象不参与修改。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  // 这里只检查提交状态，释放提交方引用后仍需等待回调。
  ceph_assert(r == 0);
  comp->release();
}

} // namespace operation
} // namespace librbd

template class librbd::operation::MetadataSetRequest<librbd::ImageCtx>;
