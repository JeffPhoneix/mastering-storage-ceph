// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_IMAGE_WRITEBACK
#define CEPH_LIBRBD_CACHE_IMAGE_WRITEBACK

#include "include/buffer_fwd.h"
#include "include/int_types.h"
#include "librbd/io/Types.h"
#include <vector>

class Context;

namespace librbd {

struct ImageCtx;

namespace cache {

// 供镜像缓存向下补读和回写，调用者通过完成回调取得异步结果。
class ImageWritebackInterface {
public:
  // 每对数值依次为镜像字节偏移和字节数，顺序决定缓冲区布局。
  typedef std::vector<std::pair<uint64_t,uint64_t> > Extents;
  // 允许经接口指针析构具体回写器。
  virtual ~ImageWritebackInterface() {
  }
  // 按区间顺序填充调用方保留到完成时的输出缓冲区。
  virtual void aio_read(Extents &&image_extents, ceph::bufferlist *bl,
                        int fadvise_flags, Context *on_finish) = 0;
  // 一次接收多段镜像地址及其连续排列的写数据。
  virtual void aio_write(Extents &&image_extents, ceph::bufferlist&& bl,
                         int fadvise_flags, Context *on_finish) = 0;
  // 丢弃单段镜像范围，并向下传递以字节计的丢弃粒度。
  virtual void aio_discard(uint64_t offset, uint64_t length,
                           uint32_t discard_granularity_bytes, Context *on_finish) = 0;
  // 保留刷新来源，完成时报告下层刷新结果。
  virtual void aio_flush(io::FlushSource flush_source, Context *on_finish) = 0 ;
  // 用传入模式重复填充指定字节范围。
  virtual void aio_writesame(uint64_t offset, uint64_t length,
                             ceph::bufferlist&& bl,
                             int fadvise_flags, Context *on_finish) = 0;
  // 一并提交期望值与替换值，比较失败时可经输出指针返回不匹配位置。
  virtual void aio_compare_and_write(Extents &&image_extents,
                                     ceph::bufferlist&& cmp_bl,
                                     ceph::bufferlist&& bl,
                                     uint64_t *mismatch_offset,
                                     int fadvise_flags, Context *on_finish) = 0;
};

/**
 * client-side, image extent cache writeback handler
 */
// 具体实现以写回缓存层为分派起点，避免补读或回写递归进入缓存。
template <typename ImageCtxT = librbd::ImageCtx>
class ImageWriteback : public ImageWritebackInterface {
public:
  // 沿用接口约定的镜像区间表示。
  using ImageWritebackInterface::Extents;

  // 绑定已打开的镜像，生命周期由外部管理。
  explicit ImageWriteback(ImageCtxT &image_ctx);

  // 用下层读结果适配器写入指定缓冲区。
  void aio_read(Extents &&image_extents, ceph::bufferlist *bl,
                int fadvise_flags, Context *on_finish);
  // 将数据区写请求送到后续镜像层。
  void aio_write(Extents &&image_extents, ceph::bufferlist&& bl,
                 int fadvise_flags, Context *on_finish);
  // 将单段丢弃封装为镜像区间列表。
  void aio_discard(uint64_t offset, uint64_t length,
                   uint32_t discard_granularity_bytes, Context *on_finish);
  // 从缓存之后发起指定来源的刷新。
  void aio_flush(io::FlushSource flush_source, Context *on_finish);
  // 向下转交模式而无需在这里扩展到目标长度。
  void aio_writesame(uint64_t offset, uint64_t length,
                     ceph::bufferlist&& bl,
                     int fadvise_flags, Context *on_finish);
  // 通过同一个完成对象跟踪比较和条件写入。
  void aio_compare_and_write(Extents &&image_extents,
                             ceph::bufferlist&& cmp_bl,
                             ceph::bufferlist&& bl,
                             uint64_t *mismatch_offset,
                             int fadvise_flags, Context *on_finish);
private:
  // 所有请求共享该镜像的数据上下文来源和分派入口。
  ImageCtxT &m_image_ctx;

};

} // namespace cache
} // namespace librbd

extern template class librbd::cache::ImageWriteback<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_IMAGE_WRITEBACK
