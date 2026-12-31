// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MetadataCopyRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"
#include "librbd/image/GetMetadataRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::MetadataCopyRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

namespace {

// 每批最多返回一百二十八个过滤后的键值对，按条目数限制。
const uint64_t MAX_METADATA_ITEMS = 128;

} // anonymous namespace

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 保存两端镜像及最终回调，分页状态由请求跨回调维护。
template <typename I>
MetadataCopyRequest<I>::MetadataCopyRequest(I *src_image_ctx, I *dst_image_ctx,
                                            Context *on_finish)
  : m_src_image_ctx(src_image_ctx), m_dst_image_ctx(dst_image_ctx),
    m_on_finish(on_finish), m_cct(dst_image_ctx->cct) {

  ldout(m_cct, 20) << "src_image_id=" << m_src_image_ctx->id
                   << ", dst_image_id=" << m_dst_image_ctx->id
		   << dendl;
}

// 启动读一批、写一批的串行复制。
template <typename I>
void MetadataCopyRequest<I>::send() {
  // 初始游标为空，从源头对象开始枚举。
  list_src_metadata();
}

// 为当前游标创建一次过滤后的元数据读取。
template <typename I>
void MetadataCopyRequest<I>::list_src_metadata() {
  ldout(m_cct, 20) << "start_key=" << m_last_metadata_key << dendl;

  // 上一批已完成写入，清空结果以免重复发送旧键。
  m_metadata.clear();
  // 读取完成后再检查条目数并决定是否写入。
  auto ctx = create_context_callback<
    MetadataCopyRequest<I>,
    &MetadataCopyRequest<I>::handle_list_src_metadata>(this);
  // 启用内部键过滤且不限制键前缀，从上一批末键之后读取。
  auto req = image::GetMetadataRequest<I>::create(
    m_src_image_ctx->md_ctx, m_src_image_ctx->header_oid, true, "",
    m_last_metadata_key, MAX_METADATA_ITEMS, &m_metadata, ctx);
  // 子请求负责底层分页和解码，结果保存到本请求的映射中。
  req->send();
}

// 根据本批结果决定结束或准备目标写入。
template <typename I>
void MetadataCopyRequest<I>::handle_list_src_metadata(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 读取错误直接上报，之前已写入的批次不会回滚。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve metadata: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 没有可复制的键时无需向目标提交空操作。
  if (m_metadata.empty()) {
    finish(0);
    return;
  }

  // 取字典序最大的键作排他游标，写成功后才会用它续读。
  m_last_metadata_key = m_metadata.rbegin()->first;
  // 满批只能说明可能还有数据，整倍数时需再读一个空批次。
  m_more_metadata = (m_metadata.size() >= MAX_METADATA_ITEMS);
  // 先写完当前批次，避免下一次读取清空尚待使用的结果。
  set_dst_metadata();
}

// 在目标头对象上设置本批键值，保留目标独有的其他键。
template <typename I>
void MetadataCopyRequest<I>::set_dst_metadata() {
  ldout(m_cct, 20) << "count=" << m_metadata.size() << dendl;

  librados::ObjectWriteOperation op;
  // 将整批键值编码进同一个对象写操作。
  librbd::cls_client::metadata_set(&op, m_metadata);

  // 由写完成回调决定是否继续读取下一页。
  librados::AioCompletion *aio_comp = create_rados_callback<
    MetadataCopyRequest<I>,
    &MetadataCopyRequest<I>::handle_set_dst_metadata>(this);
  // 向目标元数据池异步提交，当前调用不等待写结果。
  m_dst_image_ctx->md_ctx.aio_operate(m_dst_image_ctx->header_oid, aio_comp,
                                      &op);
  // 释放提交方的完成句柄引用，异步操作仍会触发回调。
  aio_comp->release();
}

// 串行衔接写入结果与下一轮读取。
template <typename I>
void MetadataCopyRequest<I>::handle_set_dst_metadata(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 目标写失败即停止，不能越过失败批次继续推进游标。
  if (r < 0) {
    lderr(m_cct) << "failed to set metadata: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 满批写成功后再从记录的末键继续读取。
  if (m_more_metadata) {
    list_src_metadata();
    return;
  }

  // 不满一批且写入成功，所有可见键已处理完毕。
  finish(0);
}

// 将首个失败或全部完成的结果交给上层。
template <typename I>
void MetadataCopyRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;
  m_on_finish->complete(r);
  // 回调返回后销毁分页状态，外部无需释放请求。
  delete this;
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::MetadataCopyRequest<librbd::ImageCtx>;
