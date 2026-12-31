// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_PLUGIN_API_H
#define CEPH_LIBRBD_PLUGIN_API_H

#include "common/Timer.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"
#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "librbd/io/Types.h"
#include "librbd/io/ReadResult.h"

namespace ZTracer { struct Trace; }

namespace librbd {

namespace io {
class AioCompletion;
class C_AioRequest;
}

struct ImageCtx;

namespace plugin {

// 插件通过镜像注册表提供的接口调用 librbd，镜像相关操作通过参数或完成对象定位镜像。
template <typename ImageCtxT>
struct Api {
  // 每段用镜像内的字节偏移和字节长度表示。
  using Extents = librbd::io::Extents;

  // 接口自身不保存镜像状态，可供同一镜像的多个插件共用。
  Api() {}
  // 允许注册表通过接口指针销毁派生实现。
  virtual ~Api() {}

  // 按当前快照的继承范围向上一级镜像读，调用方须保留对象读区间直至回调。
  virtual void read_parent(
      ImageCtxT *image_ctx, uint64_t object_no, io::ReadExtents* extents,
      librados::snap_t snap_id, const ZTracer::Trace &trace,
      Context* on_finish);

  // 调用方持有 owner_lock 时可提交镜像元数据写入，结果由回调返回。
  virtual void execute_image_metadata_set(
      ImageCtxT *image_ctx,
      const std::string &key,
      const std::string &value,
      Context *on_finish);

  // 在调用方持有 owner_lock 时按键删除镜像元数据，错误交给回调处理。
  virtual void execute_image_metadata_remove(
      ImageCtxT *image_ctx,
      const std::string &key,
      Context *on_finish);

  // 同时借出同一 CephContext 下的共享定时器和操作它所需的互斥锁。
  virtual void get_image_timer_instance(
      CephContext *cct, SafeTimer **timer,
      ceph::mutex **timer_lock);

  // 仅当镜像包含掩码指定的全部特性时返回真。
  virtual bool test_image_features(
      ImageCtxT *image_ctx,
      uint64_t features);

  // 读请求提交前一次性登记回调数，并把读结果接收端移交给完成对象。
  virtual void update_aio_comp(
      io::AioCompletion* aio_comp,
      uint32_t request_count,
      io::ReadResult& read_result,
      io::Extents &image_extents);

  // 无需组装读数据时只登记子请求数，零表示无需等待实际的缓存请求。
  virtual void update_aio_comp(
      io::AioCompletion* aio_comp,
      uint32_t request_count);

  // 为一批镜像区间创建读回调，buffer_offset 是它们在输出缓冲区中的起始字节位置。
  virtual io::ReadResult::C_ImageReadRequest* create_image_read_request(
      io::AioCompletion* aio_comp, uint64_t buffer_offset,
      const Extents& image_extents);

  // 每个已计数的非读子请求各取一个回调，交给缓存完成一次。
  virtual io::C_AioRequest* create_aio_request(io::AioCompletion* aio_comp);

private:
  // 复用上游已启动的异步操作，缺少登记时才补入镜像的在途列表。
  void start_in_flight_io(io::AioCompletion* aio_comp);
};

} // namespace plugin
} // namespace librbd

// 生产镜像类型的模板代码由 Api.cc 统一实例化。
extern template class librbd::plugin::Api<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_PLUGIN_API_H
