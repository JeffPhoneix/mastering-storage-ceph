// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_METADATA_SET_REQUEST_H
#define CEPH_LIBRBD_OPERATION_METADATA_SET_REQUEST_H

#include "librbd/operation/Request.h"
#include "include/buffer.h"
#include <string>
#include <map>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 将单个键值写入镜像头，并为可用日志提供重放参数。
template <typename ImageCtxT = ImageCtx>
class MetadataSetRequest : public Request<ImageCtxT> {
public:
  // 复制调用者的键和值，供异步发送和日志记录复用。
  MetadataSetRequest(ImageCtxT &image_ctx, Context *on_finish,
                     const std::string &key, const std::string &value);

protected:
  // 日志准备就绪后提交元数据修改。
  void send_op() override;
  // 头对象写入回调即为本请求的最后阶段。
  bool should_complete(int r) override;

  // 事件保留原始键值，让重放可重建相同写入。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::MetadataSetEvent(op_tid, m_key, m_value);
  }

private:
  // 镜像内的元数据键，兼作提交映射的索引。
  std::string m_key;
  // 调用方提供的值，发送时复制到字节缓冲区。
  std::string m_value;
  // 对象类批量接口所需的键值表，本次只填一个键。
  std::map<std::string, bufferlist> m_data;

  // 将请求值封装为缓冲区后异步写镜像头。
  void send_metadata_set();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::MetadataSetRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_METADATA_SET_REQUEST_H
