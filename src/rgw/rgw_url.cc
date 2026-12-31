// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>

#include <string>
#include <string_view>

#include <boost/url/parse.hpp>
#include <boost/url/url_view.hpp>

namespace rgw {

// 为消息端点拆分连接地址与凭据。
bool parse_url_authority(const std::string& url,
                         std::string& host,
                         std::string& user,
                         std::string& password) {
  // 交给 URI 解析器区分用户信息、主机和端口。
  auto r = boost::urls::parse_uri(url);
  // 语法错误时尚未改写任何输出。
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  // 显式端口按原文本拼回连接地址。
  if (v.has_port()) {
    // port() hands back a boost::core::string_view, whose conversion to
    // std::string_view is a template operator that fmt's formattable
    // check does not see through before fmt 11
    host = fmt::format("{}:{}", v.host(), std::string_view(v.port()));
  } else {
    // 未指定端口时留给连接端选择默认值。
    host = std::string(v.host());
  }
  // 分别复制凭据，使输出不依赖输入字符串的寿命。
  user = std::string(v.user());
  password = std::string(v.password());
  return true;
}

// 通知配置只需检查端点是否携带用户信息。
bool parse_url_userinfo(const std::string& url,
                        std::string& user,
                        std::string& password) {
  auto r = boost::urls::parse_uri(url);
  // 解析失败与成功但没有凭据由返回值区分。
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  // 缺省字段以空串覆盖调用者的旧值。
  user = std::string(v.user());
  password = std::string(v.password());
  return true;
}
// 为证书连接等调用提供独立的主机和数值端口。
bool parse_url_host_port(const std::string& url,
                         std::string& host,
                         uint16_t& port,
                         uint16_t default_port) {
  auto r = boost::urls::parse_uri(url);
  // 无法解析时不使用默认端口掩盖错误。
  if (!r) {
    return false;
  }
  const auto& v = r.value();
  // 合法 URI 也可能缺少连接所需的主机。
  if (v.host().empty()) {
    return false;
  }
  // 取地址部分，去掉 IPv6 字面量的方括号。
  host = std::string(v.host_address());
  // 只有未声明端口时才采用调用方给出的默认值。
  port = v.has_port() ? v.port_number() : default_port;
  return true;
}
} // namespace rgw
