// -*- mode:C++; tab-width:8; c-basic-offremove:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_METADATA_REMOVE_REQUEST_H
#define CEPH_LIBRBD_OPERATION_METADATA_REMOVE_REQUEST_H

#include "librbd/operation/Request.h"
#include <iosfwd>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 删除镜像头的一项元数据，完成通知由操作层包装。
template <typename ImageCtxT = ImageCtx>
class MetadataRemoveRequest : public Request<ImageCtxT> {
public:
  // 复制键名，使异步操作不依赖调用方字符串的生命周期。
  MetadataRemoveRequest(ImageCtxT &image_ctx, Context *on_finish,
                        const std::string &key);

protected:
  // 在基类完成必要的日志准备后执行删除。
  void send_op() override;
  // 单次头对象操作返回后即可结束。
  bool should_complete(int r) override;

  // 以操作编号和键名记录可重放的删除事件。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::MetadataRemoveEvent(op_tid, m_key);
  }

private:
  // 日志事件与存储端删除操作使用同一份键名。
  std::string m_key;

  // 将指定键的删除操作提交到镜像元数据池。
  void send_metadata_remove();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::MetadataRemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_METADATA_REMOVE_REQUEST_H
