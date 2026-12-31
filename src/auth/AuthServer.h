// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "AuthRegistry.h"
#include "include/common_fwd.h"

#include <vector>

class Connection;

// 入站握手先协商连接模式，再由具体服务处理认证载荷。
class AuthServer {
public:
  // 每个服务端实例持有策略和可复用的授权凭据验证器。
  AuthRegistry auth_registry;

  // 用本进程配置初始化注册表并开始观察变更。
  AuthServer(CephContext *cct) : auth_registry(cct) {}
  // 具体服务端析构时一并释放注册表。
  virtual ~AuthServer() {}

  /// Get authentication methods for the given peer type
  // 向被拒绝的对端列出当前角色允许的认证方法。
  virtual void get_supported_auth_methods(
    int peer_type,
    std::vector<uint32_t> *methods) {
    // 只取方法列表，模式还取决于本轮尝试的方法。
    auth_registry.get_supported_methods(peer_type, methods, nullptr);
  }

  /// Get supported connection modes for the given peer type and auth method
  // 生成拒绝应答中的模式列表，排除该认证方法无法使用的模式。
  virtual void get_supported_con_modes(
    int peer_type,
    uint32_t auth_method,
    std::vector<uint32_t> *modes) {
    // 以对端类型选取配置，再按本轮方法过滤。
    auth_registry.get_supported_modes(peer_type, auth_method, modes);
  }

  /// Choose a connection mode for the given peer type and auth method
  // 按对端偏好返回首个共同模式，没有交集时返回未知模式。
  virtual uint32_t pick_con_mode(
    int peer_type,
    uint32_t auth_method,
    const std::vector<uint32_t>& preferred_modes) {
    // 委托注册表统一应用方法对传输模式的限制。
    return auth_registry.pick_mode(peer_type, auth_method, preferred_modes);
  }

  /// return an AuthAuthorizeHandler for the given peer type and auth method
  // 借用注册表持有的验证器，方法不适用或没有实现时返回空指针。
  AuthAuthorizeHandler *get_auth_authorize_handler(
    int peer_type,
    int auth_method) {
    // 取缓存前仍要按本次对端类型检查方法是否允许。
    return auth_registry.get_handler(peer_type, auth_method);
  }

  /// Handle an authentication request on an incoming connection
  // 首包的 more 为假，返回零要求续包，返回一允许发送认证完成帧，负值交协议层处理。
  virtual int handle_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    bool more,           ///< true if this is not the first part of the handshake
    uint32_t auth_method,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) = 0;
};
