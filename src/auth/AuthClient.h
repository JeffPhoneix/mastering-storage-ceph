// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <string>
#include <vector>
#include "include/buffer_fwd.h"
#include "include/common_fwd.h"

class AuthConnectionMeta;
class Connection;

// 消息协议通过这些回调推进出站握手，跨轮状态由连接元数据承接。
class AuthClient {
public:
  // 允许通过接口释放具体客户端实现。
  virtual ~AuthClient() {}

  /// Build an authentication request to begin the handshake
  // 为指定连接输出认证方法、按偏好排列的模式和首包，负值终止本次尝试。
  virtual int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    ceph::buffer::list *out) = 0;

  /// Handle server's request to continue the handshake
  // 消费服务端续包并写出下一轮请求，返回成功只表示可以继续发送。
  virtual int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) = 0;

  /// Handle server's indication that authentication succeeded
  // 核对最终载荷并按需交回密钥，msgr2 复查连接状态后才安装数据流处理器。
  virtual int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const ceph::buffer::list& bl,
    CryptoKey *session_key,
    std::string *connection_secret) = 0;

  /// Handle server's indication that the previous auth attempt failed
  // 根据失败方法和对端允许列表决定是否重试，负值让消息协议结束本轮连接。
  virtual int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) = 0;
};
