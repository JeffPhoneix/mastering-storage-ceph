// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/GetImageStateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/Types.h"
#include "librbd/mirror/snapshot/Utils.h"

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::GetImageStateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_rados_callback;

// 启动顺序读取，第一轮必须先取得带头部的零号对象。
template <typename I>
void GetImageStateRequest<I>::send() {
  read_object();
}


// 每次只发出一次完整对象读取。
template <typename I>
void GetImageStateRequest<I>::read_object() {
  CephContext *cct = m_image_ctx->cct;

  // 三个标识共同定位该镜像快照的当前状态分片。
  auto oid = util::image_state_object_name(m_image_ctx, m_snap_id,
                                           m_object_index);
  ldout(cct, 15) << oid << dendl;

  librados::ObjectReadOperation op;
  // 清空单轮缓冲区，偏移和长度均为零表示从头读取整个对象。
  m_bl.clear();
  op.read(0, 0, &m_bl, nullptr);

  librados::AioCompletion *comp = create_rados_callback<
    GetImageStateRequest<I>,
    &GetImageStateRequest<I>::handle_read_object>(this);
  // 读结果直接填入操作绑定的缓冲区，由回调继续拼接。
  int r = m_image_ctx->md_ctx.aio_operate(oid, comp, &op, nullptr);
  // 提交成功即可释放本地完成句柄引用，无需等待对象返回。
  ceph_assert(r == 0);
  comp->release();
}

// 将当前对象的正文接到前几轮结果之后。
template <typename I>
void GetImageStateRequest<I>::handle_read_object(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 任一分片缺失或读取失败都不能用已有前缀还原状态。
  if (r < 0) {
    lderr(cct) << "failed to read image state object: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 每轮从对象首字节开始，只有首轮会推进迭代器跳过头部。
  auto iter = m_bl.cbegin();

  // 对象总数只编码在零号对象内。
  if (m_object_index == 0) {
    ImageStateHeader header;
    try {
      using ceph::decode;
      // 解码头部同时把迭代器移到正文开头。
      decode(header, iter);
    } catch (const buffer::error &err) {
      lderr(cct) << "failed to decode image state object header" << dendl;
      // 头部损坏时无法确定读取范围，返回消息格式错误。
      finish(-EBADMSG);
      return;
    }
    // 保存包含当前对象的总数，供后续各轮判断终点。
    m_object_count = header.object_count;
  }

  bufferlist bl;
  // 按字节截取未消费部分，后续对象从偏移零开始追加。
  bl.substr_of(m_bl, iter.get_off(), m_bl.length() - iter.get_off());
  // 把分片移交给累计缓冲区，下一轮可以清空单轮结果。
  m_state_bl.claim_append(bl);

  // 下标递增后也表示已读对象数。
  m_object_index++;

  // 到达头部声明的数量才尝试解码完整正文。
  if (m_object_index >= m_object_count) {
    finish(0);
    return;
  }

  // 串行读取下一片，保持编码时的字节顺序。
  read_object();
}

// 在通知上层之前把完整正文解码到调用者的输出对象。
template <typename I>
void GetImageStateRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 读取或头部解析已经失败时保留原错误。
  if (r == 0) {
    try {
      using ceph::decode;
      // 一次解码跨对象拼接的状态，字段可以跨越对象边界。
      decode(*m_image_state, m_state_bl);
    } catch (const buffer::error &err) {
      lderr(cct) << "failed to decode image state" << dendl;
      // 正文格式错误也按坏消息报告，调用者不能使用部分结果。
      r = -EBADMSG;
    }
  }

  // 交付最终状态码后销毁请求及临时缓冲区。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::GetImageStateRequest<librbd::ImageCtx>;
