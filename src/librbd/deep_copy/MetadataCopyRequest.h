// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_METADATA_COPY_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_METADATA_COPY_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "librbd/ImageCtx.h"
#include <map>
#include <string>

class Context;

namespace librbd {
namespace deep_copy {

// 按键分批把源镜像头的非内部元数据写到目标镜像头。
template <typename ImageCtxT = librbd::ImageCtx>
class MetadataCopyRequest {
public:
  // 创建一次性请求，由最终回调路径自行销毁。
  static MetadataCopyRequest* create(ImageCtxT *src_image_ctx,
                                     ImageCtxT *dst_image_ctx,
                                     Context *on_finish) {
    return new MetadataCopyRequest(src_image_ctx, dst_image_ctx, on_finish);
  }

  // 借用两端上下文，调用方需保持它们有效直到完成。
  MetadataCopyRequest(ImageCtxT *src_image_ctx, ImageCtxT *dst_image_ctx,
                      Context *on_finish);

  // 从空游标开始读取首批键值。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * LIST_SRC_METADATA <------\
   *    |                     | (repeat if additional
   *    v                     |  metadata)
   * SET_DST_METADATA --------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 元数据以字符串键排序，值按原始字节保存。
  typedef std::map<std::string, bufferlist> Metadata;

  // 提供源头对象和读取所用的元数据池上下文。
  ImageCtxT *m_src_image_ctx;
  // 提供接收当前批次的目标头对象。
  ImageCtxT *m_dst_image_ctx;
  // 全部批次写完或首次失败时通知调用方。
  Context *m_on_finish;

  // 使用目标端上下文记录分页过程。
  CephContext *m_cct;
  // 当前读取委托给子请求，此缓冲区未参与分页。
  bufferlist m_out_bl;

  // 当前批次的过滤结果，在写回完成前保留。
  std::map<std::string, bufferlist> m_metadata;
  // 上批最大键，下一批从其后开始。
  std::string m_last_metadata_key;
  // 批次达到上限时需要再查一次才能确认结束。
  bool m_more_metadata = false;

  // 读取下一批并排除内部键。
  void list_src_metadata();
  // 从有序结果提取续读位置，空批次直接完成。
  void handle_list_src_metadata(int r);

  // 将本批键值作为一次头对象写操作提交。
  void set_dst_metadata();
  // 写成功后才能复用批次缓冲区。
  void handle_set_dst_metadata(int r);

  // 通知上层并销毁本请求。
  void finish(int r);

};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::MetadataCopyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_METADATA_COPY_REQUEST_H
