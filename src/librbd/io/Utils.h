// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_UTILS_H
#define CEPH_LIBRBD_IO_UTILS_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/rados/rados_types.hpp"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <map>

class ObjectExtent;

namespace neorados { struct Op; }

namespace librbd {

struct ImageCtx;

namespace io {
namespace util {

// 将访问模式提示和副本读策略分别传入已有的底层操作。
void apply_op_flags(uint32_t op_flags, uint32_t flags, neorados::Op* op);

// 按对象的缓冲区映射追加重复写数据，返回真表示只需向下传一份非空模式。
bool assemble_write_same_extent(const LightweightObjectExtent &object_extent,
                                const ceph::bufferlist& data,
                                ceph::bufferlist *ws_data,
                                bool force_write);

// 将对象读范围反映射到父镜像，调用方须保留结果槽直到完成通知。
template <typename ImageCtxT = librbd::ImageCtx>
void read_parent(ImageCtxT *image_ctx, uint64_t object_no,
                 ReadExtents* read_extents, librados::snap_t snap_id,
                 const ZTracer::Trace &trace, Context* on_finish);

// 按指定镜像区域原地裁剪各段长度，首个错误以负值返回。
template <typename ImageCtxT = librbd::ImageCtx>
int clip_request(ImageCtxT* image_ctx, Extents* image_extents, ImageArea area);

// 求各段逻辑字节数之和，供限速等路径按请求数据量计量。
inline uint64_t get_extents_length(const Extents &extents) {
  uint64_t total_bytes = 0;
  // 只累计长度，不合并重叠段，也不计入段间空隙。
  for (auto [_, extent_length] : extents) {
    total_bytes += extent_length;
  }
  return total_bytes;
}

// 对按起点升序且互不重叠的区间保留边界 size 之前的部分。
void prune_extents(Extents& extents, uint64_t size);
// 按源起点和有效区间重建指定长度的连续缓冲区，空洞补零。
void unsparsify(CephContext* cct, ceph::bufferlist* bl,
                const Extents& extent_map, uint64_t bl_off,
                uint64_t out_bl_len);

// 有父重叠才提交空写触发复制，返回假时回调仍由调用方负责。
template <typename ImageCtxT = librbd::ImageCtx>
bool trigger_copyup(ImageCtxT *image_ctx, uint64_t object_no,
                    IOContext io_context, Context* on_finish);

// 按条带布局拆分区域内字节范围，并从给定缓冲区偏移记录各片段的位置。
template <typename ImageCtxT = librbd::ImageCtx>
void area_to_object_extents(ImageCtxT* image_ctx, uint64_t offset,
                            uint64_t length, ImageArea area,
                            uint64_t buffer_offset,
                            striper::LightweightObjectExtents* object_extents);

// 从对象内区间恢复镜像区域及区间列表，要求结果属于同一区域。
template <typename ImageCtxT = librbd::ImageCtx>
std::pair<Extents, ImageArea> object_to_area_extents(
    ImageCtxT* image_ctx, uint64_t object_no, const Extents& object_extents);

// 将指定区域内的字节偏移换算为布局使用的原始偏移。
template <typename ImageCtxT = librbd::ImageCtx>
uint64_t area_to_raw_offset(const ImageCtxT& image_ctx, uint64_t offset,
                            ImageArea area);

// 根据数据区起点把原始偏移还原为区域内偏移及对应区域。
template <typename ImageCtxT = librbd::ImageCtx>
std::pair<uint64_t, ImageArea> raw_to_area_offset(const ImageCtxT& image_ctx,
                                                  uint64_t offset);

// 分派从游标之后开始，要重新进入指定层就传其前一编号，目标不能是链首哨兵。
inline ObjectDispatchLayer get_previous_layer(ObjectDispatchLayer layer) {
  return (ObjectDispatchLayer)(((int)layer) - 1);
}

} // namespace util
} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_UTILS_H
