// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_HTTP_STREAM_H
#define CEPH_LIBRBD_MIGRATION_HTTP_STREAM_H

#include "include/int_types.h"
#include "librbd/migration/StreamInterface.h"
#include <boost/beast/http/message.hpp>
#include <boost/beast/http/string_body.hpp>
#include <json_spirit/json_spirit.h>
#include <memory>
#include <string>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

template <typename> class HttpClient;

// 将迁移字节流请求转交给同一资源的 HTTP 客户端。
template <typename ImageCtxT>
class HttpStream : public StreamInterface {
public:
  // 工厂只创建流实例，连接结果通过打开回调返回。
  static HttpStream* create(ImageCtxT* image_ctx,
                            const json_spirit::mObject& json_object) {
    return new HttpStream(image_ctx, json_object);
  }

  // 保留镜像执行环境和来源配置。
  HttpStream(ImageCtxT* image_ctx, const json_spirit::mObject& json_object);
  // 随流释放持有的客户端对象。
  ~HttpStream() override;

  // 禁止复制独占客户端及其会话状态。
  HttpStream(const HttpStream&) = delete;
  HttpStream& operator=(const HttpStream&) = delete;

  // 从来源提取地址并等待会话建立。
  void open(Context* on_finish) override;
  // 未创建客户端也可完成关闭。
  void close(Context* on_finish) override;

  // 通过响应头获取资源的字节长度。
  void get_size(uint64_t* size, Context* on_finish) override;

  // 每个字节区间交由客户端独立读取并拼装。
  void read(io::Extents&& byte_extents, bufferlist* data,
            Context* on_finish) override;

  // 此协议路径不查询分配状态，请求范围全部视为数据。
  void list_sparse_extents(io::Extents&& byte_extents,
                           io::SparseExtents* sparse_extents,
                           Context* on_finish) override;

private:
  // 字符串正文响应可容纳请求范围内的二进制字节。
  using HttpResponse = boost::beast::http::response<
    boost::beast::http::string_body>;

  // 创建客户端时传递源镜像上下文。
  ImageCtxT* m_image_ctx;
  // 借用镜像环境报告配置错误。
  CephContext* m_cct;
  // 持有镜像共享的异步执行引擎。
  std::shared_ptr<AsioEngine> m_asio_engine;
  // 保存来源描述副本，打开时检查地址类型。
  json_spirit::mObject m_json_object;

  // 保存传给客户端解析的完整资源地址。
  std::string m_url;

  // 每条流独占一个客户端，大小查询和读取共用会话。
  std::unique_ptr<HttpClient<ImageCtxT>> m_http_client;

};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::HttpStream<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_HTTP_STREAM_H
