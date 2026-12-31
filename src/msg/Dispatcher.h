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


#ifndef CEPH_DISPATCHER_H
#define CEPH_DISPATCHER_H

#include <memory>
#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "msg/MessageRef.h"

#include <variant>

class Messenger;
class Connection;
class KeyStore;

// 信使按注册顺序和优先级调用处理器，快速路径另有候选列表。
class Dispatcher {
public:
  /* Ordering of dispatch for a list of Dispatchers. */
  // 这里的数值越小越先被询问，与消息队列的优先级方向不同。
  using priority_t = uint32_t;
  // 高优先级处理器先于默认组获得认领机会。
  static constexpr priority_t PRIORITY_HIGH = std::numeric_limits<priority_t>::max() / 4;
  // 未显式指定时，头插和尾插分别落在默认组两端。
  static constexpr priority_t PRIORITY_DEFAULT = std::numeric_limits<priority_t>::max() / 2;
  // 低优先级组可接收前面尚未终止传播的消息。
  static constexpr priority_t PRIORITY_LOW = (std::numeric_limits<priority_t>::max() / 4) * 3;

  // 保存所属上下文，处理器的注册由信使另行完成。
  explicit Dispatcher(CephContext *cct_)
    : cct(cct_)
  {
  }
  // 支持通过处理器基类析构派生实例。
  virtual ~Dispatcher() = default;

  /**
   * The Messenger calls this function to query if you are capable
   * of "fast dispatch"ing a message. Indicating that you can fast
   * dispatch it requires that you:
   * 1) Handle the Message quickly and without taking long-term contended
   * locks. (This function is likely to be called in-line with message
   * receipt.)
   * 2) Be able to accept the Message even if you have not yet received
   * an ms_handle_accept() notification for the Connection it is associated
   * with, and even if you *have* called mark_down() or received an
   * ms_handle_reset() (or similar) call on the Connection. You will
   * not receive more than one dead "message" (and should generally be
   * prepared for that circumstance anyway, since the normal dispatch can begin,
   * then trigger Connection failure before it's percolated through your system).
   * We provide ms_handle_fast_[connect|accept] calls if you need them, under
   * similar speed and state constraints as fast_dispatch itself.
   * 3) Be able to make a determination on fast_dispatch without relying
   * on particular system state -- the ms_can_fast_dispatch() call might
   * be called multiple times on a single message; the state might change between
   * calling ms_can_fast_dispatch and ms_fast_dispatch; etc.
   *
   * @param m The message we want to fast dispatch.
   * @returns True if the message can be fast dispatched; false otherwise.
   */
  // 默认不认领，覆盖时应允许信使在实际投递前重复询问。
  virtual bool ms_can_fast_dispatch(const Message* m) const {
    return false;
  }
  // 只借用消息进行判断，兼容旧式指针接口。
  virtual bool ms_can_fast_dispatch2(const Message& m) const {
    return ms_can_fast_dispatch(&m);
  }
  /**
   * This function determines if a dispatcher is included in the
   * list of fast-dispatch capable Dispatchers.
   * @returns True if the Dispatcher can handle any messages via
   * fast dispatch; false otherwise.
   */
  // 注册时须主动声明快速能力，才会进入预处理和快速匹配列表。
  virtual bool ms_can_fast_dispatch_any() const { return false; }
  /**
   * Perform a "fast dispatch" on a given message. See
   * ms_can_fast_dispatch() for the requirements.
   *
   * @param m The Message to fast dispatch.
   */
  // 认领消息后必须实现快速消费入口，否则默认路径立即终止。
  virtual void ms_fast_dispatch(Message *m) { ceph_abort(); }

  /* ms_fast_dispatch2 because otherwise the child must define both */
  // 快速匹配只调用首个接受者，不再等待布尔结果。
  virtual void ms_fast_dispatch2(const MessageRef &m) {
    /* allow old style dispatch handling that expects a Message * with a floating ref */
    // 从副本分离一份引用给旧回调，旧回调必须释放或转交它。
    return ms_fast_dispatch(MessageRef(m).detach()); /* XXX N.B. always consumes ref */
  }

  /**
   * Let the Dispatcher preview a Message before it is dispatched. This
   * function is called on *every* Message, prior to the fast/regular dispatch
   * decision point, but it is only used on fast-dispatch capable systems. An
   * implementation of ms_fast_preprocess must be essentially lock-free in the
   * same way as the ms_fast_dispatch function is (in particular, ms_fast_preprocess
   * may be called while the Messenger holds internal locks that prevent progress from
   * other threads, so any locks it takes must be at the very bottom of the hierarchy).
   * Messages are delivered in receipt order within a single Connection, but there are
   * no guarantees across Connections. This makes it useful for some limited
   * coordination between Messages which can be fast_dispatch'ed and those which must
   * go through normal dispatch.
   *
   * @param m A message which has been received
   */
  // 分流前可观察同一连接上的接收顺序，避免在信使内部锁下阻塞。
  virtual void ms_fast_preprocess(Message *m) {}

  /* ms_fast_preprocess2 because otherwise the child must define both */
  // 新接口默认把预览转给旧实现。
  virtual void ms_fast_preprocess2(const MessageRef &m) {
    /* allow old style dispatch handling that expects a Message* */
    // 预览只借用指针，若需留到回调后使用须自行取得引用。
    return ms_fast_preprocess(m.get());
  }

  /**
   * The Messenger calls this function to deliver a single message.
   *
   * @param m The message being delivered. You (the Dispatcher)
   * are given a single reference count on it.
   */
  // 旧接口返回真表示接管传入的一份引用，返回假则留给适配层收回。
  virtual bool ms_dispatch(Message *m) {
    ceph_abort();
  }

  /* ms_dispatch2 because otherwise the child must define both */
  // 信使收到此结果就停止遍历普通处理器。
  struct HANDLED {};
  // 此处理器不接手，继续询问下一位。
  struct UNHANDLED {};
  // 允许继续传播并免除最终的无人处理告警，不会发送网络确认。
  struct ACKNOWLEDGED {};
  // 同时兼容旧布尔约定和显式的三种分发结果。
  typedef std::variant<bool, HANDLED, UNHANDLED, ACKNOWLEDGED> dispatch_result_t;

  // 将新旧处理器的返回值统一成信使可判断的标记。
  static inline dispatch_result_t fold_dispatch_result(dispatch_result_t r) {
    // 仅旧式布尔结果需要转换。
    if (std::holds_alternative<bool>(r)) {
      // 真值终止传播，假值仍允许后面的处理器接手。
      if (std::get<bool>(r)) {
        return HANDLED();
      } else {
        return UNHANDLED();
      }
    } else {
      // 显式结果原样透传，保留已知晓但继续传播的语义。
      return r;
    }
  }

  // 普通分发适配器为旧回调单独准备一份可转移引用。
  virtual dispatch_result_t ms_dispatch2(const MessageRef &m) {
    /* allow old style dispatch handling that expects a Message * with a floating ref */
    // 保留调用方的句柄，使拒绝处理后仍能把消息传给下一位。
    MessageRef mr(m);
    // 旧回调确认消费时才放弃对副本的管理。
    if (ms_dispatch(mr.get())) {
      // 避免局部句柄析构时再次释放已交出的引用。
      mr.detach(); /* dispatcher consumed ref */
      return true;
    }
    // 拒绝处理时局部副本随返回自动减计数。
    return false;
  }

  /**
   * This function will be called whenever a Connection is newly-created
   * or reconnects in the Messenger.
   *
   * @param con The new Connection which has been established. You are not
   * granted a reference to it -- take one if you need one!
   */
  // 普通建连通知可能晚于快速消息，异步保存连接需另取引用。
  virtual void ms_handle_connect(Connection *con) {}

  /**
   * This function will be called synchronously whenever a Connection is
   * newly-created or reconnects in the Messenger, if you support fast
   * dispatch. It is guaranteed to be called before any messages are
   * dispatched.
   *
   * @param con The new Connection which has been established. You are not
   * granted a reference to it -- take one if you need one!
   */
  // 在消息分发前同步初始化主动连接所需的快速状态。
  virtual void ms_handle_fast_connect(Connection *con) {}

  /**
   * Callback indicating we have accepted an incoming connection.
   *
   * @param con The (new or existing) Connection associated with the session
   */
  // 普通接受通知可对应新连接或已有会话。
  virtual void ms_handle_accept(Connection *con) {}

  /**
   * Callback indicating we have accepted an incoming connection, if you
   * support fast dispatch. It is guaranteed to be called before any messages
   * are dispatched.
   *
   * @param con The (new or existing) Connection associated with the session
   */
  // 在第一条快速消息到来前准备入站会话。
  virtual void ms_handle_fast_accept(Connection *con) {}

  /*
   * this indicates that the ordered+reliable delivery semantics have
   * been violated.  Messages may have been lost due to a fault
   * in the network connection.
   * Only called on lossy Connections.
   *
   * @param con The Connection which broke. You are not granted
   * a reference to it.
   */
  // 本地重置可能伴随消息丢失，返回真会阻止后续处理器收到通知。
  virtual bool ms_handle_reset(Connection *con) = 0;

  /**
   * This indicates that the ordered+reliable delivery semantics
   * have been violated because the remote somehow reset.
   * It implies that incoming messages were dropped, and
   * probably some of our previous outgoing messages were too.
   *
   * @param con The Connection which broke. You are not granted
   * a reference to it.
   */
  // 对端重置会话时所有普通处理器都会收到通知，各自检查未完成请求。
  virtual void ms_handle_remote_reset(Connection *con) = 0;

  /**
   * This indicates that the connection is both broken and further
   * connection attempts are failing because other side refuses
   * it.
   *
   * @param con The Connection which broke. You are not granted
   * a reference to it.
   */
  // 连接被拒时按序询问，返回真表示本处理器已接手。
  virtual bool ms_handle_refused(Connection *con) = 0;

  /**
   * @defgroup Authentication
   * @{
   */

  /**
   * handle successful authentication (msgr2)
   *
   * Authenticated result/state will be attached to the Connection. This is
   * called via the MonClient.
   *
   * Do not acquire locks in this method! It is considered "fast" delivery.
   *
   * Note: MonClient is the only caller of this method and it is configured
   *       to only call a single dispatcher.
   *
   * return true for success (auth succeeds for this stage of session construction)
   * return false for failure (failure to parse caps, for instance)
   */
  // 由监视器客户端同步核验认证附带状态，默认拒绝通过此阶段。
  [[nodiscard]] virtual bool ms_handle_fast_authentication(Connection *con) {
    return false;
  }

  /**
   * @} //Authentication
   */

protected:
  // 借用上下文，处理器存活期间由外部维持其寿命。
  CephContext *cct;
private:
  // 限制复制构造，信使列表按处理器指针注册。
  explicit Dispatcher(const Dispatcher &rhs);
  // 限制赋值，避免通过基类覆盖已注册实例的状态。
  Dispatcher& operator=(const Dispatcher &rhs);
};

#endif
