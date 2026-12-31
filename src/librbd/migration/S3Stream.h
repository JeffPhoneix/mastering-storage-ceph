// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_S3_STREAM_H
#define CEPH_LIBRBD_MIGRATION_S3_STREAM_H

#include "include/int_types.h"
#include "librbd/migration/StreamInterface.h"
#include <boost/beast/http/empty_body.hpp>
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

// 在通用 HTTP 字节流请求上增加 S3 对象访问认证。
template <typename ImageCtxT>
class S3Stream : public StreamInterface {
public:
  // 为一个对象地址创建流，凭据到打开时才解析。
  static S3Stream* create(ImageCtxT* image_ctx,
                            const json_spirit::mObject& json_object) {
    return new S3Stream(image_ctx, json_object);
  }

  // 借用镜像上下文并保存连接配置的副本。
  S3Stream(ImageCtxT* image_ctx, const json_spirit::mObject& json_object);
  // 由成员的所有权顺序释放客户端和请求处理器。
  ~S3Stream() override;

  // 处理器回指当前流，不能复制给另一实例。
  S3Stream(const S3Stream&) = delete;
  // 禁止赋值替换已绑定的请求处理器。
  S3Stream& operator=(const S3Stream&) = delete;

  // 校验地址和凭据并异步打开 HTTP 客户端。
  void open(Context* on_finish) override;
  // 客户端尚未建立时也可安全完成关闭。
  void close(Context* on_finish) override;

  // 通过对象响应头返回总字节数。
  void get_size(uint64_t* size, Context* on_finish) override;

  // 读取对象的指定字节区间，完成时向调用者交付拼接结果。
  void read(io::Extents&& byte_extents, bufferlist* data,
            Context* on_finish) override;

  // 无法从对象范围请求获得空洞信息，全部按数据返回。
  void list_sparse_extents(io::Extents&& byte_extents,
                           io::SparseExtents* sparse_extents,
                           Context* on_finish) override;

private:
  // 对象长度查询和范围读取都使用空请求体。
  using HttpRequest = boost::beast::http::request<
    boost::beast::http::empty_body>;
  // HTTP 响应体用字符串承载对象字节。
  using HttpResponse = boost::beast::http::response<
    boost::beast::http::string_body>;

  // 将客户端发送前的处理回调转交给所属流。
  struct HttpProcessor;

  // 从源镜像借用元数据连接并创建 HTTP 客户端。
  ImageCtxT* m_image_ctx;
  // 沿用源镜像的 Ceph 上下文记录请求状态。
  CephContext* m_cct;
  // 保存镜像异步引擎的共享引用。
  std::shared_ptr<AsioEngine> m_asio_engine;
  // 保留流子对象，打开时从中提取地址和两项凭据。
  json_spirit::mObject m_json_object;

  // 此流只针对该 URL 指向的对象。
  std::string m_url;
  // 解析后的访问标识随签名一起放入请求头。
  std::string m_access_key;
  // 解析后的密钥只作为签名计算的输入。
  std::string m_secret_key;

  // 客户端借用此处理器，成员逆序析构时先销毁客户端。
  std::unique_ptr<HttpProcessor> m_http_processor;
  // 该流独占负责连接和读请求的 HTTP 客户端。
  std::unique_ptr<HttpClient<ImageCtxT>> m_http_client;

  // 依据实际请求方法、日期和目标填写认证头。
  void process_request(HttpRequest& http_request);

};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::S3Stream<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_S3_STREAM_H
