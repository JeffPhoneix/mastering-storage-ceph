// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_TYPES_H
#define CEPH_LIBRBD_MIGRATION_TYPES_H

#include <string>
#include <utility>

namespace librbd {
namespace migration {

// 解析源地址后，客户端按协议选择普通连接或 TLS 连接。
enum UrlScheme {
  // 省略协议时也走明文 HTTP。
  URL_SCHEME_HTTP,
  // HTTPS 连接在发送对象请求前进行 TLS 握手。
  URL_SCHEME_HTTPS,
};

// 保存连接和构造请求所需的地址分量，解析器不保留查询串和片段。
struct UrlSpec {
  // 解析新地址前用默认值清除上次的主机、端口和路径。
  UrlSpec() {}
  // 显式构造时照收四个分量，调用方负责匹配协议和端口。
  UrlSpec(UrlScheme scheme, const std::string& host, const std::string& port,
          const std::string& path)
    : scheme(scheme), host(host), port(port), path(path) {
  }

  // 默认协议与下面的端口 80 配套。
  UrlScheme scheme = URL_SCHEME_HTTP;
  // 解析器提取的主机名同时用于地址解析和 HTTPS 主机名校验。
  std::string host;
  // 端口以字符串交给解析器，HTTPS 默认改用 443，显式端口优先。
  std::string port = "80";
  // 保留开头的斜杠，未指定路径时直接请求根目录。
  std::string path = "/";

};

// 四个分量逐项相等才视为相同地址，这里不再规范化字符串。
inline bool operator==(const UrlSpec& lhs, const UrlSpec& rhs) {
  return (lhs.scheme == rhs.scheme &&
          lhs.host == rhs.host &&
          lhs.port == rhs.port &&
          lhs.path == rhs.path);
}

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_TYPES_H
