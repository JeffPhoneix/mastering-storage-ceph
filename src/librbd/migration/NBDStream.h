// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_NBD_STREAM_H
#define CEPH_LIBRBD_MIGRATION_NBD_STREAM_H

#include "include/int_types.h"
#include "librbd/migration/StreamInterface.h"
#include <json_spirit/json_spirit.h>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

// 将单个导出设备的句柄操作封装在客户端内。
template <typename> class NBDClient;

// 通过网络块设备读取迁移源，同时尝试获取零区间信息。
template <typename ImageCtxT>
class NBDStream : public StreamInterface {
public:
  // 按流描述分配实例，连接在打开阶段建立。
  static NBDStream* create(ImageCtxT* image_ctx,
                           const json_spirit::mObject& json_object) {
    return new NBDStream(image_ctx, json_object);
  }

  // 保存设备配置和镜像执行环境。
  NBDStream(ImageCtxT* image_ctx, const json_spirit::mObject& json_object);
  // 客户端成员析构时释放剩余句柄。
  ~NBDStream() override;

  // 禁止复制连接及其关联的串行任务队列。
  NBDStream(const NBDStream&) = delete;
  NBDStream& operator=(const NBDStream&) = delete;

  // 连接前先请求协商块分配状态元数据。
  void open(Context* on_finish) override;
  // 尝试正常断开，忽略只读连接的关闭错误。
  void close(Context* on_finish) override;

  // 返回导出设备的字节容量。
  void get_size(uint64_t* size, Context* on_finish) override;

  // 分段定位读取，任一失败都会清空整次输出。
  void read(io::Extents&& byte_extents, bufferlist* data,
            Context* on_finish) override;

  // 查询不到分配状态的部分按数据区间返回。
  void list_sparse_extents(io::Extents&& byte_extents,
                           io::SparseExtents* sparse_extents,
                           Context* on_finish) override;

private:
  // 使用镜像上下文报告设备调用错误。
  CephContext* m_cct;
  // 共享引擎承载分段任务，流对象持有其引用。
  std::shared_ptr<AsioEngine> m_asio_engine;
  // 保留来源配置直到打开时提取设备地址。
  json_spirit::mObject m_json_object;
  // 同一连接的分段读和状态查询按任务串行执行。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;

  // 独占设备客户端，显式关闭时清空。
  std::unique_ptr<NBDClient<ImageCtxT>> m_nbd_client;

  // 在各轮读取之间保留输出和下一个区间的位置。
  struct ReadRequest;
  // 逐轮合并裁剪后的设备分配状态。
  struct ListSparseExtentsRequest;
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::NBDStream<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_NBD_STREAM_H
