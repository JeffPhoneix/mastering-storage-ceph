// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/ceph_features.h"
#include <map>

namespace ceph::net {

// 以对端实体类型为键，同类实例共享一条策略。
using peer_type_t = int;

/**
 * A Policy describes the rules of a Connection. Is there a limit on how
 * much data this Connection can have locally? When the underlying connection
 * experiences an error, does the Connection disappear? Can this Messenger
 * re-establish the underlying connection?
 */
// 连接取得策略副本，副本中的限流器指针仍可指向同一份额度。
template<class ThrottleType>
struct Policy {
  /// If true, the Connection is tossed out on errors.
  // 有损模式不保留已发队列，二代主动端还会按服务端握手标志更新此值。
  bool lossy;
  /// If true, the underlying connection can't be re-established from this end.
  // 服务端即使还有待发消息也等待对端重新连接。
  bool server;
  /// If true, we will standby when idle
  // 故障后允许空闲连接进入待机，待发数据可唤醒主动连接端。
  bool standby;
  /// If true, we will try to detect session resets
  // 会话标识不再匹配时据此决定是否要求完整重置。
  bool resetcheck;

  /// Server: register lossy client connections.
  // 有损服务端关闭此项后把来连归入匿名集合，绕过按地址登记。
  bool register_lossy_clients = true;
  // The net result of this is that a given client can only have one
  // open connection with the server.  If a new connection is made,
  // the old (registered) one is closed by the messenger during the accept
  // process.
  
  /**
   *  The throttler is used to limit how much data is held by Messages from
   *  the associated Connection(s). When reading in a new Message, the Messenger
   *  will call throttler->throttle() for the size of the new Message.
   */
  // 按接收字节借用额度，解码成功后由消息接管，失败时协议归还已借额度。
  ThrottleType* throttler_bytes;
  // 每条消息单独占用一份条数额度，空指针表示不做这一层限制。
  ThrottleType* throttler_messages;
  
  // 正常构建使用固定的本端能力集合，握手时与对端能力协商。
  /// Specify features supported locally by the endpoint.
#ifdef MSG_POLICY_UNIT_TESTING
  uint64_t features_supported{CEPH_FEATURES_SUPPORTED_DEFAULT};
#else
  static constexpr uint64_t features_supported{CEPH_FEATURES_SUPPORTED_DEFAULT};
#endif

  /// Specify features any remotes must have to talk to this endpoint.
  // 此掩码指定额外必需能力，二代接受端还会并入协议自身要求再检查对端。
  uint64_t features_required;
  
  // 默认允许主动重连并检查会话重置，初始不挂接限流器。
  Policy()
    : lossy(false), server(false), standby(false), resetcheck(true),
      throttler_bytes(NULL),
      throttler_messages(NULL),
      features_required(0) {}
private:
  // 各预设依次选择有损、被动重连、空闲待机、重置检查和来连登记。
  Policy(bool l, bool s, bool st, bool r, bool rlc, uint64_t req)
    : lossy(l), server(s), standby(st), resetcheck(r),
      register_lossy_clients(rlc),
      throttler_bytes(NULL),
      throttler_messages(NULL),
      features_required(req) {}
  
public:
  // 有状态服务端保留重发所需状态，等待客户端重连并检查重置。
  static Policy stateful_server(uint64_t req) {
    return Policy(false, true, true, true, true, req);
  }
  // 无状态服务端仍登记有损来连，便于按对端地址找到旧连接。
  static Policy stateless_registered_server(uint64_t req) {
    return Policy(true, true, false, false, true, req);
  }
  // 无状态且无需按地址复用时，允许有损客户端以匿名连接接入。
  static Policy stateless_server(uint64_t req) {
    return Policy(true, true, false, false, false, req);
  }
  // 对等端可主动重连，空闲时待机，关闭额外的重置检查。
  static Policy lossless_peer(uint64_t req) {
    return Policy(false, false, true, false, true, req);
  }
  // 复用对等会话时启用重置检查，识别另一端丢失的会话状态。
  static Policy lossless_peer_reuse(uint64_t req) {
    return Policy(false, false, true, true, true, req);
  }
  // 客户端不保留已发送队列，断线后的业务重试交给上层。
  static Policy lossy_client(uint64_t req) {
    return Policy(true, false, false, false, true, req);
  }
  // 可靠客户端可主动恢复会话，不因发送队列空而选择空闲待机。
  static Policy lossless_client(uint64_t req) {
    return Policy(false, false, false, true, true, req);
  }
};

// 保存类型覆盖项和默认项，读写互斥由外层调用者提供。
template<class ThrottleType>
class PolicySet {
  // 同一策略表内使用相同类型的限流器。
  using policy_t = Policy<ThrottleType> ;
  /// the default Policy we use for Pipes
  // 所有未单独配置的类型共用这个对象。
  policy_t default_policy;
  /// map specifying different Policies for specific peer types
  // 键是实体角色而非实例编号，只有显式设置才新增覆盖项。
  std::map<int, policy_t> policy_map; // entity_name_t::type -> Policy

public:
  // 只读查找返回表内引用，由调用者保证访问期间策略稳定。
  const policy_t& get(peer_type_t peer_type) const {
    // 先匹配专用策略，未命中时不插入新条目。
    if (auto found = policy_map.find(peer_type); found != policy_map.end()) {
      return found->second;
    } else {
      return default_policy;
    }
  }
  // 可写查找直接返回实际生效的策略对象。
  policy_t& get(peer_type_t peer_type) {
    if (auto found = policy_map.find(peer_type); found != policy_map.end()) {
      return found->second;
    } else {
      // 未配置该类型时，通过返回引用写入会改变共享默认项。
      return default_policy;
    }
  }
  // 新增或整体覆盖指定类型的策略，原限流器指针也随之替换。
  void set(peer_type_t peer_type, const policy_t& p) {
    policy_map[peer_type] = p;
  }
  // 直接读取默认项，忽略已有的类型覆盖。
  const policy_t& get_default() const {
    return default_policy;
  }
  // 修改兜底策略不会回写各个专用条目。
  void set_default(const policy_t& p) {
    default_policy = p;
  }
  // 同时设置两种接收额度，调用者仍负责限流器的生命周期。
  void set_throttlers(peer_type_t peer_type,
                      ThrottleType* byte_throttle,
                      ThrottleType* msg_throttle) {
    // 先取生效项，若只想影响一个类型，应先为它设置独立策略。
    auto& policy = get(peer_type);
    // 字节额度按指针共享，传空可取消该项限制。
    policy.throttler_bytes = byte_throttle;
    // 条数额度也会被覆盖，省略上层可选参数会清空原指针。
    policy.throttler_messages = msg_throttle;
  }
};

}
