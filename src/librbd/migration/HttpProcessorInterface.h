// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_HTTP_PROCESSOR_INTERFACE_H
#define CEPH_LIBRBD_MIGRATION_HTTP_PROCESSOR_INTERFACE_H

#include <boost/beast/http/empty_body.hpp>
#include <boost/beast/http/message.hpp>

namespace librbd {
namespace migration {

// 供共享客户端的来源类型在每次实际发送前补充请求头。
struct HttpProcessorInterface {
  // 读和查询大小都无需发送正文。
  using EmptyBody = boost::beast::http::empty_body;
  // 保留可修改的方法、目标路径和首部字段。
  using EmptyRequest = boost::beast::http::request<EmptyBody>;

  // 允许持有者通过接口释放具体处理器。
  virtual ~HttpProcessorInterface() {
  }

  // 原位修改即将发送的请求，重发时会再次调用。
  virtual void process_request(EmptyRequest& request) = 0;

};

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_HTTP_PROCESSOR_INTERFACE_H
