// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CONNECTION_H
#define CEPH_CONNECTION_H

#include "auth/Auth.h"
#include "common/RefCountedObj.h"
#include "common/config.h"
#include "common/ref.h"
#include "common/ceph_mutex.h"
#include "include/ceph_assert.h" // Because intusive_ptr clobbers our assert...
#include "include/buffer.h"
#include "include/types.h"
#include "common/item_history.h"
#include "msg/MessageRef.h"

// ======================================================

// abstract Connection, for keeping per-connection state

class Messenger;

#ifdef UNIT_TESTS_BUILT
class Interceptor;
#endif

// 协议和上层会话共享同一连接对象，持有引用只能保证对象存活。
struct Connection : public RefCountedObjectSafe {
  // 这把锁串行化私有对象的替换和保活时间的读写，协议写队列另有锁。
  mutable ceph::mutex lock = ceph::make_mutex("Connection::lock");
  // 借用所属信使，发送和读取配置时要求它仍然存活。
  Messenger *msgr;
  // 上层可在连接上挂一个带引用计数的会话对象。
  RefCountedPtr priv;
  // 对端角色未确定时为负值，不能据此选择已知角色的策略。
  int peer_type = -1;
  // 二版协议记录实体编号，负初值与合法的零号实体区分。
  int64_t peer_id = -1;  // [msgr2 only] the 0 of osd.0, 4567 or client.4567
  // 地址更新保留历史版本，读者可引用先前取得的地址向量。
  safe_item_history<entity_addrvec_t> peer_addrs;
  // 分别保存保活接收时间与保活应答携带的时间戳。
  utime_t last_keepalive, last_keepalive_ack;
  // 标识匿名出站连接，独立于对端认证身份。
  bool anon = false;  ///< anonymous outgoing connection
private:
  // 尚未写入协商结果时不声明任何特性。
  uint64_t features = 0;
public:
  // 回环发送直接交给本地投递线程，绕过网络编解码。
  bool is_loopback = false;
  // 有损连接失败后可据此识别失效对象。
  bool failed = false; // true if we are a lossy connection that has failed.

  // 预留给接收缓冲的登记代次，下面的登记代码当前被禁用。
  int rx_buffers_version = 0;
  // 预留按事务号关联缓冲和版本的表。
  std::map<ceph_tid_t,std::pair<ceph::buffer::list, int>> rx_buffers;

  // authentication state
  // FIXME make these private after ms_handle_authorizer is removed
public:
  // 对端认证携带的权限信息供上层解析。
  AuthCapsInfo peer_caps_info;
  // 认证主体名与消息头中的发送实体分别保存。
  EntityName peer_name;
  // 认证分配的全局标识独立于协议交换的实体编号。
  uint64_t peer_global_id = 0;

#ifdef UNIT_TESTS_BUILT
  Interceptor *interceptor;
#endif

public:
  // 替换连接持有的私有引用，旧对象可能仍被分发器持有。
  void set_priv(const RefCountedPtr& o) {
    // 与读取和清除共用一把锁，避免复制时旧引用已被释放。
    std::lock_guard l{lock};
    priv = o;
  }

  // 在锁内复制强引用，返回后即使连接解绑也能继续使用。
  RefCountedPtr get_priv() {
    std::lock_guard l{lock};
    return priv;
  }

  // 只撤销连接的一份持有关系。
  void clear_priv() {
    std::lock_guard l{lock};
    // 清空后下一次读取会得到空引用，除非期间又绑定了对象。
    priv.reset(nullptr);
  }

  /**
   * Used to judge whether this connection is ready to send. Usually, the
   * implementation need to build a own shakehand or sesson then it can be
   * ready to send.
   *
   * @return true if ready to send, or false otherwise
   */
  // 询问协议当前是否已可发送，结果无法为后续写入保留连接。
  virtual bool is_connected() = 0;

  // 默认按旧协议处理，支持二版的实现自行覆盖。
  virtual bool is_msgr2() const {
    return false;
  }

  // 供调用者辨别匿名出站路径。
  bool is_anon() const {
    return anon;
  }

  // 返回借用指针，不延长信使的生命周期。
  Messenger *get_messenger() {
    return msgr;
  }

  /**
   * Queue the given Message to send out on the given Connection.
   * Success in this function does not guarantee Message delivery, only
   * success in queueing the Message. Other guarantees may be provided based
   * on the Connection policy.
   *
   * @param m The Message to send. The Messenger consumes a single reference
   * (if a stupid pointer) when you pass it in.
   *
   * @return 0 on success, or -errno on failure.
   */
  // 旧接口接收调用者交出的一份引用，即使发送失败也由这条路径收尾。
  int send_message(Message* _m) {
    // 禁止构造时再增计数，否则调用者交来的那一份会滞留。
    auto m = ceph::ref_t<Message>(_m, false); /* consume ref */
    // 把发送决定交给具体连接，返回值不代表对端已处理。
    return send_msg(std::move(m));
  }
  // 左值调用保留原引用，另复制一份供发送路径接管。
  int send_message2(const MessageRef& m) {
    return send_msg(MessageRef(m));
  }
  // 右值允许实现直接移走引用，早退时未必发生移动。
  int send_message2(MessageRef&& m) {
    return send_msg(std::move(m));
  }

  /**
   * Send a "keepalive" ping along the given Connection, if it's working.
   * If the underlying connection has broken, this function does nothing.
   *
   * @return 0, or implementation-defined error numbers.
   */
  // 请求协议发送保活探测，结果通过单独的应答时间观察。
  virtual void send_keepalive() = 0;
  /**
   * Mark down the given Connection.
   *
   * This will cause us to discard its outgoing queue, and if reset
   * detection is enabled in the policy and the endpoint tries to
   * reconnect they will discard their queue when we inform them of
   * the session reset.
   *
   * It does not generate any notifications to the Dispatcher.
   */
  // 主动废弃发送队列，调用方不能依赖收到重置通知来清理自身状态。
  virtual void mark_down() = 0;

  /**
   * Mark a Connection as "disposable", setting it to lossy
   * (regardless of initial Policy).  This does not immediately close
   * the Connection once Messages have been delivered, so as long as
   * there are no errors you can continue to receive responses; but it
   * will not attempt to reconnect for message delivery or preserve
   * your old delivery semantics, either.
   *
   * TODO: There's some odd stuff going on in our SimpleMessenger
   * implementation during connect that looks unused; is there
   * more of a contract that that's enforcing?
   */
  // 改用有损策略，现有连接仍可收回复，故障后不再保证重发。
  virtual void mark_disposable() = 0;

  /*
   * Politely shutdown the connection.  Finish sending any messages.  This
   * queues a connection reset event.
   */
  // 请求发送收尾并排入重置事件，实际关闭由具体协议推进。
  virtual void shutdown() = 0;

  // WARNING / FIXME: this is not populated for loopback connections
  // 读取认证权限前须考虑回环连接未填充认证字段的情形。
  AuthCapsInfo const& get_peer_caps_info() const {
    return peer_caps_info;
  }
  // 借用连接保存的认证名，跨连接生命周期使用时需复制。
  const EntityName& get_peer_entity_name() {
    return peer_name;
  }
  // 取认证全局编号，零初值本身不能证明认证已完成。
  uint64_t get_peer_global_id() {
    return peer_global_id;
  }

  // 策略选择按角色进行，同一角色可有多个实体。
  int get_peer_type() const { return peer_type; }
  // 保存建连时获知的角色，供分发和策略判断使用。
  void set_peer_type(int t) { peer_type = t; }

  // peer_id is only defined for msgr2
  // 只有二版协议提供这里的实体编号。
  int64_t get_peer_id() const { return peer_id; }
  // 保存对端通告的编号，角色另存于对端类型。
  void set_peer_id(int64_t t) { peer_id = t; }

  // 判断直接相连的一方是否为监视器。
  bool peer_is_mon() const { return peer_type == CEPH_ENTITY_TYPE_MON; }
  // 管理器有独立角色，不能与监视器混用。
  bool peer_is_mgr() const { return peer_type == CEPH_ENTITY_TYPE_MGR; }
  // 判断直接对端是否为元数据服务。
  bool peer_is_mds() const { return peer_type == CEPH_ENTITY_TYPE_MDS; }
  // 区分存储守护进程对端与普通客户端。
  bool peer_is_osd() const { return peer_type == CEPH_ENTITY_TYPE_OSD; }
  // 以连接角色判断客户端身份，转发时须留意直接对端。
  bool peer_is_client() const { return peer_type == CEPH_ENTITY_TYPE_CLIENT; }

  /// which of the peer's addrs is actually in use for this connection
  // 查询底层套接字实际选中的地址。
  virtual entity_addr_t get_peer_socket_addr() const = 0;

  // 空集合返回默认地址，否则取首项，实际套接字可能使用另一项。
  entity_addr_t get_peer_addr() const {
    return peer_addrs->front();
  }
  // 借用完整地址集合，保留同一对端的多种协议地址。
  const entity_addrvec_t& get_peer_addrs() const {
    return *peer_addrs;
  }
  // 将单地址包装成一组替换原集合。
  void set_peer_addr(const entity_addr_t& a) {
    peer_addrs = entity_addrvec_t(a);
  }
  // 整组发布新地址，避免读者看到只更新了一部分的列表。
  void set_peer_addrs(const entity_addrvec_t& av) { peer_addrs = av; }

  // 发送编码可据此选择双方支持的布局。
  uint64_t get_features() const { return features; }
  // 掩码中任一位命中就为真。
  bool has_feature(uint64_t f) const { return features & f; }
  // 组合要求必须逐位满足，空掩码也满足这个条件。
  bool has_features(uint64_t f) const {
    return (features & f) == f;
  }
  // 握手完成后用新集合覆盖先前的协商结果。
  void set_features(uint64_t f) { features = f; }
  // 追加特性时保留已经置位的能力。
  void set_feature(uint64_t f) { features |= f; }

  // 默认报告校验模式，具体协议可返回实际协商模式。
  virtual int get_con_mode() const {
    return CEPH_CON_MODE_CRC;
  }

  // 当前实现不登记预置缓冲，调用者不能假定回复会写入此列表。
  void post_rx_buffer(ceph_tid_t tid, ceph::buffer::list& bl) {
#if 0
    std::lock_guard l{lock};
    ++rx_buffers_version;
    rx_buffers[tid] = pair<bufferlist,int>(bl, rx_buffers_version);
#endif
  }

  // 与登记接口一样，撤销操作当前没有运行时代码。
  void revoke_rx_buffer(ceph_tid_t tid) {
#if 0
    std::lock_guard l{lock};
    rx_buffers.erase(tid);
#endif
  }

  // 在更新锁内复制时间值，避免与协议接收线程交错读取。
  utime_t get_last_keepalive() const {
    std::lock_guard l{lock};
    return last_keepalive;
  }
  // 收到保活请求时记录本地时间。
  void set_last_keepalive(utime_t t) {
    std::lock_guard l{lock};
    last_keepalive = t;
  }
  // 在锁内取得最近应答时间，供上层判断保活是否过期。
  utime_t get_last_keepalive_ack() const {
    std::lock_guard l{lock};
    return last_keepalive_ack;
  }
  // 二版协议写入应答回显的请求时间，不能当作本地收到回复的时刻。
  void set_last_keepalive_ack(utime_t t) {
    std::lock_guard l{lock};
    last_keepalive_ack = t;
  }
  // 命中时异步发送可以返回零且不向协议提交消息。
  bool is_blackhole() const;

protected:
  // 派生连接沿用上下文的引用计数设施并记住所属信使。
  Connection(CephContext *cct, Messenger *m)
    : RefCountedObjectSafe(cct),
      msgr(m)
  {}

  // 通过引用计数释放派生对象，禁止外部直接销毁基类。
  ~Connection() override;

  // 实现决定拒绝、回环投递或交给协议发送，业务结果另由回复携带。
  virtual int send_msg(MessageRef&& m) = 0;
};

// 消息和连接事件借此把连接的寿命延长到异步回调结束。
using ConnectionRef = ceph::ref_t<Connection>;

#endif /* CEPH_CONNECTION_H */
