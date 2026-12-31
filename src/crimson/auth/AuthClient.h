// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <string>
#include <tuple>
#include <vector>
#include "include/buffer_fwd.h"
#include "include/common_fwd.h"
#include "crimson/net/Fwd.h"

namespace crimson::auth {

// 客户端无法构造认证报文时抛出此异常，首轮由 ProtocolV2::client_auth 捕获并关闭连接。
class error : public std::logic_error {
public:
  // 沿用标准异常的构造函数，让调用方能通过 what() 取得具体失败原因。
  using std::logic_error::logic_error;
};

// 请求帧用这个编号区分 NONE、CephX 等认证方法，连接保护模式另行协商。
using method_t = uint32_t;

// TODO: revisit interfaces for non-dummy implementations
// ProtocolV2 通过 call_auth 在认证对象所属分片同步调用这些接口，连接分片等待结果再收发帧。
class AuthClient {
public:
  // 允许经客户端基类析构具体实现，Messenger 注册时只借用其指针。
  virtual ~AuthClient() {}

  // 首轮和更换方法后的重试都要重新提供构造 AuthRequestFrame 的三项数据。
  struct auth_request_t {
    // 协议层把本轮方法记入连接元数据，供后续应答处理使用。
    method_t auth_method;
    // 按客户端偏好排列可接受的连接模式，由服务端选定一项。
    std::vector<uint32_t> preferred_modes;
    // 方法专用的首轮载荷，跨分片时由协议层转成字符串带回连接侧。
    ceph::bufferlist auth_bl;
  };
  // MonClient 按连接区分向 MON 发起认证和为其他对端构造授权凭据，后者将凭据保存在 auth_meta。
  /// Build an authentication request to begin the handshake
  ///
  /// @throw auth::error if unable to build the request
  virtual auth_request_t get_auth_request(crimson::net::Connection &conn,
					  AuthConnectionMeta &auth_meta) = 0;

  // 根据本轮载荷和已有握手状态生成续包，协议层发出 AuthRequestMoreFrame 后继续等应答。
  /// Handle server's request to continue the handshake
  ///
  /// @throw auth::error if unable to build the request
  virtual ceph::bufferlist handle_auth_reply_more(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    const ceph::bufferlist& bl) = 0;

  // 对端发来全局编号、选定模式和最终载荷后仍需本地确认，负值会中止本次握手。
  // 返回零后协议层才记录模式，并在跨分片时取回会话密钥和连接秘密。
  /// Handle server's indication that authentication succeeded
  ///
  /// @return 0 if authenticated, a negative number otherwise
  virtual int handle_auth_done(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const bufferlist& bl) = 0;

  // 拒绝帧带回旧方法、错误码及允许的方法和模式，MON 连接只从旧方法之后找双方支持的方法。
  // 返回零后协议层重新取首包，返回负值则中止本次握手。
  /// Handle server's indication that the previous auth attempt failed
  ///
  /// @return 0 if will try next auth method, a negative number if we have no
  ///         more options
  virtual int handle_auth_bad_method(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) = 0;
};

} // namespace crimson::auth
