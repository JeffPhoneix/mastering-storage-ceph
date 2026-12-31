// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "AuthClient.h"
#include "AuthServer.h"

namespace crimson::auth {

// 同一个无状态对象可同时充当握手两端，只约定免认证和 CRC 校验，不验证对端身份。
class DummyAuthClientServer : public AuthClient,
                              public AuthServer {
public:
  // 固定的握手应答无需预先装载密钥或建立会话状态。
  DummyAuthClientServer() {}

  // client
  // 下面四个方法实现 AuthServer 接口，其中认证方法列表对所有对端都只列出 NONE。
  std::vector<uint32_t>
  get_supported_auth_methods(int peer_type) final {
    return {CEPH_AUTH_NONE};
  }

  // 查询模式时忽略传入的方法，即使方法不受支持也只列出 CRC。
  std::vector<uint32_t>
  get_supported_con_modes(int peer_type,
			  uint32_t auth_method) final {
    return {CEPH_CON_MODE_CRC};
  }

  // 固定握手要求两端事先约定首选模式，不匹配时触发断言。
  uint32_t pick_con_mode(int peer_type,
			 uint32_t auth_method,
			 const std::vector<uint32_t>& preferred_modes) final {
    // 先限定为免认证，避免把需要验证凭据的请求交给下方直接放行的回调。
    ceph_assert(auth_method == CEPH_AUTH_NONE);
    // 先判非空再取首项，若只有第二项是 CRC 仍会触发断言。
    ceph_assert(preferred_modes.size() &&
                preferred_modes[0] == CEPH_CON_MODE_CRC);
    // 将已确认的模式交给协议层写入完成帧。
    return CEPH_CON_MODE_CRC;
  }

  // 此实现不调用凭据验证器，查询时始终返回空指针。
  AuthAuthorizeHandler* get_auth_authorize_handler(int peer_type,
						   int auth_method) final {
    return nullptr;
  }

  // 主动连接时直接给出与服务端断言相符的方法和唯一模式，首包载荷为空。
  AuthClient::auth_request_t get_auth_request(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta) override {
    return {CEPH_AUTH_NONE, {CEPH_CON_MODE_CRC}, {}};
  }

  // 固定流程没有质询轮次，收到续包要求会直接终止进程。
  ceph::bufferlist handle_auth_reply_more(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    const bufferlist& bl) override {
    ceph_abort();
  }

  // 客户端忽略完成帧中的编号、模式和载荷，以零通知协议层继续建连。
  int handle_auth_done(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const bufferlist& bl) override {
    return 0;
  }

  // 没有备用方法，收到拒绝帧就终止进程，不会按对端列表重试。
  int handle_auth_bad_method(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override {
    ceph_abort();
  }

  // server
  // 服务端不检查轮次和载荷，也不修改传入的全局编号与回复缓冲区。
  int handle_auth_request(
    crimson::net::Connection &conn,
    AuthConnectionMeta &auth_meta,
    bool more,
    uint32_t auth_method,
    const bufferlist& bl,
    uint64_t *p_peer_global_id,
    bufferlist *reply) override {
    // 服务端用 1 触发完成帧，在此接口返回零反而会让对端继续答复。
    return 1;
  }
};

} // namespace crimson::auth
