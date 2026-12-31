// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_FILE_STREAM_H
#define CEPH_LIBRBD_MIGRATION_FILE_STREAM_H

#include "include/int_types.h"
#include "librbd/migration/StreamInterface.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/posix/stream_descriptor.hpp>
#include <json_spirit/json_spirit.h>
#include <memory>
#include <string>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

// 为迁移格式提供基于本地文件绝对偏移的只读字节流。
template <typename ImageCtxT>
class FileStream : public StreamInterface {
public:
  // 构造时只保存流描述，路径有效性留到打开时检查。
  static FileStream* create(ImageCtxT* image_ctx,
                            const json_spirit::mObject& json_object) {
    return new FileStream(image_ctx, json_object);
  }

  // 从源镜像取得执行引擎，供后续定位和读取共用。
  FileStream(ImageCtxT* image_ctx, const json_spirit::mObject& json_object);
  // 析构路径还会检查保存的文件编号。
  ~FileStream() override;

  // 同一文件位置和描述符不能复制给另一套执行队列。
  FileStream(const FileStream&) = delete;
  FileStream& operator=(const FileStream&) = delete;

  // 只读打开并在描述符就绪后通知格式层。
  void open(Context* on_finish) override;
  // 调用方应在读任务结束后释放描述符包装。
  void close(Context* on_finish) override;

  // 成功时返回文件末尾的字节偏移。
  void get_size(uint64_t* size, Context* on_finish) override;

  // 按传入顺序紧密拼接各段，文件中的间隔不占输出空间。
  void read(io::Extents&& byte_extents, bufferlist* data,
            Context* on_finish) override;

  // 未探测空洞时将整个请求范围标为数据。
  void list_sparse_extents(io::Extents&& byte_extents,
                           io::SparseExtents* sparse_extents,
                           Context* on_finish) override;

private:
  // 借用源镜像的上下文记录系统调用错误。
  CephContext* m_cct;
  // 持有执行引擎以支持分段任务重新排队。
  std::shared_ptr<AsioEngine> m_asio_engine;
  // 保存路径所在的配置副本，供打开时取值。
  json_spirit::mObject m_json_object;

  // 大小查询和每次定位读取共用此队列，防止文件位置被并发改写。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;
// 支持 POSIX 时，可选包装持有打开的描述符，读请求保存跨轮次的区间下标。
#ifdef BOOST_ASIO_HAS_POSIX_STREAM_DESCRIPTOR
  std::optional<boost::asio::posix::stream_descriptor> m_stream_descriptor;

  struct ReadRequest;

#endif // BOOST_ASIO_HAS_POSIX_STREAM_DESCRIPTOR

  // 初值为 -1，定位直接使用打开时保存的编号，关闭包装后此值可能已经失效。
  int m_file_no = -1;
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::FileStream<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_FILE_STREAM_H
