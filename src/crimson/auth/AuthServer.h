// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <utility>
#include <vector>
#include "crimson/net/Fwd.h"

// 具体认证方法提供的凭据验证器，服务端按对端类型和方法查找。
struct AuthAuthorizeHandler;

namespace crimson::auth {

// 接入连接的协议层负责帧收发，认证分片上的实现负责模式选择和逐轮验证。
class AuthServer {
public:
  // 允许通过服务端接口析构实现，注册到 Messenger 的指针由外部管理。
  virtual ~AuthServer() {}

  // 拒绝当前方法时，协议层把该类对端可用的方法列表写入 AuthBadMethodFrame。
  // Get authentication methods for the given peer type
  virtual std::vector<uint32_t>
  get_supported_auth_methods(int peer_type) = 0;
  // 拒绝帧中的模式列表针对当前方法查询，不能当成所有候选方法的共同能力。
  // Get supported connection modes for the given peer type and auth method 
  virtual std::vector<uint32_t>
  get_supported_con_modes(
    int peer_type,
    uint32_t auth_method) = 0;
  // 首轮先按对端偏好选模式，返回 UNKNOWN 时协议层回送 -EOPNOTSUPP 并等待新请求。
  // Choose a connection mode for the given peer type and auth method
  virtual uint32_t pick_con_mode(
    int peer_type,
    uint32_t auth_method,
    const std::vector<uint32_t>& preferred_modes) = 0;
  // MonClient 借用返回的验证器检查授权凭据，查不到时以 -EOPNOTSUPP 拒绝本轮。
  // return an AuthAuthorizeHandler for the given peer type and auth method
  virtual AuthAuthorizeHandler* get_auth_authorize_handler(
    int peer_type,
    int auth_method) = 0;
  // 首包传入 more=false，续包沿用原方法及 auth_meta 中的质询状态，传入 more=true。
  // 协议层传入对端全局编号的副本和空回复，回调后先写回编号，再按返回值决定如何发送回复。
  // 返回 1 表示发完成帧，返回 0 表示发质询并等待续包。
  // -EBUSY 使当前握手进入故障路径，其他负值触发方法拒绝帧并等待重新协商。
  // Handle an authentication request on an incoming connection
  virtual int handle_auth_request(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    bool more,           //< true if this is not the first part of the handshake
    uint32_t auth_method,
    const bufferlist& bl,
    uint64_t *p_peer_global_id,
    bufferlist *reply) = 0;
};

} // namespace crimson::auth
