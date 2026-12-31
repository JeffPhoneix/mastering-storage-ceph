// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iterator>
#include <set>

#include <boost/container/flat_map.hpp>

#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>

#include "crimson/net/Connection.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/pg.h"
#include "include/denc.h"

namespace crimson::osd {

// 一次通知可同时等待多个订阅者回复。
class Notify;
// 各订阅者共享同一份通知进度。
using NotifyRef = seastar::shared_ptr<Notify>;

// NOTE: really need to have this public. Otherwise `shared_from_this()`
// will abort. According to cppreference.com:
//
//   "The constructors of std::shared_ptr detect the presence
//   of an unambiguous and accessible (ie. public inheritance
//   is mandatory) (since C++17) enable_shared_from_this base".
//
// I expect the `seastar::shared_ptr` shares this behaviour.
// 每个运行时订阅关联一个对象和客户端，连接断开后仍可保留待发通知。
class Watch : public seastar::enable_shared_from_this<Watch> {
  // this is a private tag for the public constructor that turns it into
  // de facto private one. The motivation behind the hack is make_shared
  // used by create().
  // 生产构造标签使工厂统一建立可供回调持有的共享引用。
  struct private_ctag_t{};

  // A dedicated private tag for the unit-test-only constructor below. Being
  // private, it can only be named by `Watch` itself, so the sole way to reach
  // that constructor is `create_for_test()`. Its presence in the signature
  // also doubly documents -- at the definition and at every (test-only) call
  // site -- that the constructor is not for production use.
  struct unit_test_ctag_t{};

  // 按通知编号索引未确认项，允许用整数直接查找。
  std::set<NotifyRef, std::less<>> in_progress_notifies;
  // 跨核连接句柄为空时只缓存通知。
  crimson::net::ConnectionXcoreRef conn;
  // 持有被订阅对象，超时请求据此恢复目标对象名。
  crimson::osd::ObjectContextRef obc;

  // 保存登记时的订阅标识、超时秒数和对端地址。
  watch_info_t winfo;
  // 与 cookie 组成对象内的订阅键。
  entity_name_t entity_name;
  // 超时后在这个 PG 的分片服务发起内部取消订阅请求。
  Ref<PG> pg;
  // set once the watch is torn down (remove()/discard_state()); guards a reset
  // that races watch removal. Mirrors classic Watch::discarded.
  // 丢弃后忽略旧连接迟到的重置回调。
  bool discarded = false;

  // 连接、断开及有效心跳都会重设订阅期限。
  seastar::timer<seastar::lowres_clock> timeout_timer;

  // 先记入未确认集合，有连接才发消息。
  seastar::future<> start_notify(NotifyRef);
  // 用当前连接发送一次通知，重连重放也走此入口。
  seastar::future<> send_notify_msg(NotifyRef);
  // 超时清理会清空成员连接，调用者需传入预先保留的句柄。
  seastar::future<> send_disconnect_msg(crimson::net::ConnectionXcoreRef conn);

  // Register/unregister this watch in its connection's per-connection registry
  // (crimson::osd::WatchConState, living in the connection's OSDConnectionPriv)
  // so that a reset of the connection can find and disconnect it. These perform
  // a cross-core hop because the watch lives on its PG's core while the registry
  // lives on the connection's home core. Defined in watch_conn.cc (they touch
  // OSD-only symbols and so must stay out of watch.cc, which is also compiled
  // into unit tests).
  // register_on_conn() returns whether the registration is effective: true if
  // the connection was still connected, false if it was reset during the hop
  // (in which case the entry is rolled back and the caller disconnects locally).
  // 返回假表示登记时连接已断，连接侧索引已撤销。
  seastar::future<bool> register_on_conn();
  // 在原连接所属核解除登记，空连接无需操作。
  seastar::future<> deregister_from_conn();

  // 通知对象直接调用订阅的投递入口。
  friend Notify;
  // 内部超时请求需要读取订阅身份和目标对象。
  friend class WatchTimeoutRequest;

public:
  // 保存对象与 PG 引用，首次连接或断开时才启动计时。
  Watch(private_ctag_t,
        crimson::osd::ObjectContextRef obc,
        const watch_info_t& winfo,
        const entity_name_t& entity_name,
        Ref<PG> pg)
    : obc(std::move(obc)),
      winfo(winfo),
      entity_name(entity_name),
      pg(std::move(pg)),
      // 到期时把持久订阅删除交给内部请求。
      timeout_timer([this] {
        return do_watch_timeout();
      }) {
    // 缺少 PG 就无法调度超时清理。
    assert(this->pg);
  }

  // UNIT-TEST ONLY. Builds a Watch without an ObjectContext, a PG or a
  // connection -- just enough state to exercise the connection- and
  // PG-agnostic bookkeeping (notably the in_progress_notifies handling in
  // cancel_notify()/notify_ack()). Because `obc` and `pg` are left null, the
  // caller must NOT arm timeout_timer or invoke anything that dereferences
  // them (e.g. do_watch_timeout(), remove(), start_notify() on a connected
  // watch). The timeout callback is deliberately a no-op: wiring
  // do_watch_timeout() here would make every test translation unit depend on
  // the PG operation framework (WatchTimeoutRequest et al.), which is exactly
  // what this seam avoids. Reachable only through create_for_test(); see
  // unit_test_ctag_t.
  Watch(unit_test_ctag_t,
        const watch_info_t& winfo,
        const entity_name_t& entity_name)
    : winfo(winfo),
      entity_name(entity_name),
      timeout_timer([] { /* never armed in tests; see note above */ }) {
  }
  // 最后一个引用释放时结束订阅实例的生命周期。
  ~Watch();

  // 更换连接并重放缓存，当前实现未使用布尔参数。
  seastar::future<> connect(crimson::net::ConnectionXcoreRef, bool);
  // 保留未确认项并重新计算断线宽限期。
  void disconnect();
  // 此实现固定返回真，不能用它判断网络连接是否有效。
  bool is_alive() const {
    return true;
  }
  // 这里只检查句柄是否存在。
  bool is_connected() const {
    return static_cast<bool>(conn);
  }
  // 通过地址识别过期连接的重置事件，不在本核读取远端对象。
  bool is_connected_to(const crimson::net::Connection* con) const {
    // identity comparison only; safe to call from any core.
    return conn.get() == con;
  }
  // 重置回调据此跳过已清理的订阅。
  bool is_discarded() const {
    return discarded;
  }
  // 仅有连接时按本地时钟续期。
  void got_ping(utime_t);

  // 直接丢弃本地状态，不逐项完成通知。
  void discard_state();

  // 等待退出各通知及由此触发的完成消息发送，连接索引的跨核注销另行完成。
  seastar::future<> remove();

  /// Call when notify_ack received on notify_id
  // 按编号消费一次确认，由本核的 Notify 汇总回复后再发给通知发起方。
  seastar::future<> notify_ack(
    uint64_t notify_id, ///< [in] id of acked notify
    const ceph::bufferlist& reply_bl); ///< [in] notify reply buffer

  // 生产工厂创建绑定对象及 PG 的共享订阅。
  template <class... Args>
  static seastar::shared_ptr<Watch> create(Args&&... args) {
    return seastar::make_shared<Watch>(private_ctag_t{},
                                       std::forward<Args>(args)...);
  };

  // UNIT-TEST ONLY factory for the unit_test_ctag_t constructor above.
  static seastar::shared_ptr<Watch> create_for_test(
      const watch_info_t& winfo,
      const entity_name_t& entity_name) {
    return seastar::make_shared<Watch>(unit_test_ctag_t{}, winfo, entity_name);
  };

  // 回复和漏答清单使用客户端数字标识。
  uint64_t get_watcher_gid() const {
    return entity_name.num();
  }
  // 返回持有引用的 PG，供调用方延长其生命周期。
  auto get_pg() const {
    return pg;
  }
  // 取完整实体名以区分不同客户端。
  auto& get_entity() const {
    return entity_name;
  }
  // 同一实体可用不同 cookie 登记多个订阅。
  auto& get_cookie() const {
    return winfo.cookie;
  }
  // 取登记记录中的地址，断线时也能读取。
  auto& get_peer_addr() const {
    return winfo.addr;
  }
  // 通知超时后撤销对应的重放项。
  void cancel_notify(const uint64_t notify_id);
  // 定时器到期或地址被列入阻止名单时发起内部 UNWATCH，调用方不等待请求结束。
  void do_watch_timeout();
};

// 在订阅所属核共享实例，跨核存放时再用外部指针包装。
using WatchRef = seastar::shared_ptr<Watch>;

// A per-connection registry of the watches currently reachable over one client
// connection. It lives in that connection's OSDConnectionPriv (on the
// connection's home core) and lets OSD::ms_handle_reset() find and disconnect
// every watch of a reset connection. This is crimson's equivalent of classic
// WatchConState (src/osd/Watch.h) / Session::wstate.
//
// A Watch is owned by its ObjectContext and therefore lives on its PG's core,
// which may differ from the connection's core. Entries are consequently held as
// cross-core `seastar::foreign_ptr<WatchRef>` and keyed by the Watch's address
// (used purely as an opaque identity). All methods run on the connection's core;
// reset() fans out one cross-core hop per watch to disconnect it on its own
// core. Defined in watch_conn.cc.
// 连接所属核维护反向索引，重置时据此找到各订阅所属核。
class WatchConState {
  // A flat_map (contiguous, one growable allocation) rather than std::map: the
  // set is small (the objects a single connection watches), never touched on
  // the notify data path, mutated only on watch establishment/teardown, and
  // iterated only on reset -- so cache-friendly iteration matters more than
  // node stability or ordered lookup, and the pointer key is opaque identity.
  // 地址只作身份键，外部指针让引用在原核释放。
  boost::container::flat_map<const void*, seastar::foreign_ptr<WatchRef>> watches;

public:
  /// Register a (foreign) watch under its identity key.
  // 同一订阅重复登记时替换旧引用。
  void add_watch(const void* key, seastar::foreign_ptr<WatchRef> watch);
  /// Unregister a watch; a no-op if it is not present.
  // 按身份解除登记，允许重置已经取走该项。
  void remove_watch(const void* key);
  // 空表表示当前没有需要回调的订阅。
  bool empty() const {
    return watches.empty();
  }
  /// Disconnect every registered watch that is still connected to `con`,
  /// emptying the registry. Called on a connection reset.
  // 取走当前批次并等待各所属核完成身份检查。
  seastar::future<> reset(const crimson::net::Connection* con);
};

// 汇总回复按客户端和订阅标识排序。
struct notify_reply_t {
  // 产生回复的客户端数字编号。
  uint64_t watcher_gid;
  // 区分该客户端在对象上的多次订阅。
  uint64_t watcher_cookie;
  // 保留确认消息携带的原始回复。
  ceph::bufferlist bl;

  // 排序只使用订阅身份，忽略载荷。
  bool operator<(const notify_reply_t& rhs) const;
  // 编解码顺序为客户端编号、订阅标识、回复内容。
  DENC(notify_reply_t, v, p) {
    // there is no versioning / preamble
    denc(v.watcher_gid, p);
    denc(v.watcher_cookie, p);
    denc(v.bl, p);
  }
};
std::ostream &operator<<(std::ostream &out, const notify_reply_t &rhs);

// 一次通知共享一组待确认订阅，最后退出者或超时回调负责收尾。
class Notify : public seastar::enable_shared_from_this<Notify> {
  // 待回复集合也持有订阅引用，退出时需解除双向持有。
  std::set<WatchRef> watchers;
  // 保存通知编号、发起方 cookie、载荷和超时秒数。
  const notify_info_t ninfo;
  // 完成事件发往通知发起连接。
  crimson::net::ConnectionXcoreRef conn;
  // 发起客户端编号随通知交给订阅者。
  const uint64_t client_gid;
  // 记录发起通知时携带的对象用户版本。
  const uint64_t user_version;
  // 标记已进入收尾，阻止迟到确认或尚未执行的投递再次登记。
  bool complete{false};
  // 退出和确认路径都检查废弃位，本实现初始化为假。
  bool discarded{false};
  // 单次通知的回复期限独立于每个订阅的心跳期限。
  seastar::timer<seastar::lowres_clock> timeout_timer{
    [this] { do_notify_timeout(); }
  };

  // 通知引用全部释放后销毁汇总状态。
  ~Notify();

  /// (gid,cookie) -> reply_bl for everyone who acked the notify
  // 保留排序键相同的多份回复。
  std::multiset<notify_reply_t> notify_replies;

  // 未确认集合以通知编号作为比较键。
  uint64_t get_id() const { return ninfo.notify_id; }

  /// Sends notify completion if watchers.empty() or timeout
  // 汇总已答与漏答，默认空漏答集合表示正常完成。
  seastar::future<> send_completion(
    std::set<WatchRef> timedout_watchers = {});

  /// Called on Notify timeout
  // 到期后撤销全部剩余订阅上的缓存。
  void do_notify_timeout();

  // 空订阅集合走此构造，无需启动定时器。
  Notify(crimson::net::ConnectionXcoreRef conn,
         const notify_info_t& ninfo,
         const uint64_t client_gid,
         const uint64_t user_version);
  // 从非空范围保存等待集合并按通知期限计时。
  template <class WatchIteratorT>
  Notify(WatchIteratorT begin,
         WatchIteratorT end,
         crimson::net::ConnectionXcoreRef conn,
         const notify_info_t& ninfo,
         const uint64_t client_gid,
         const uint64_t user_version);
  // this is a private tag for the public constructor that turns it into
  // de facto private one. The motivation behind the hack is make_shared
  // used by create_n_propagate factory.
  // 限制构造入口，让工厂选择是否需要等待回复。
  struct private_ctag_t{};

  // 比较器使用共享引用，避免为查找复制通知内容。
  using ptr_t = seastar::shared_ptr<Notify>;
  // 两个通知按编号比较，不按引用地址排序。
  friend bool operator<(const ptr_t& lhs, const ptr_t& rhs) {
    assert(lhs);
    assert(rhs);
    return lhs->get_id() < rhs->get_id();
  }
  // 支持以整数编号作为查找右值。
  friend bool operator<(const ptr_t& ptr, const uint64_t id) {
    assert(ptr);
    return ptr->get_id() < id;
  }
  // 反向比较补齐按编号查找所需的两种参数顺序。
  friend bool operator<(const uint64_t id, const ptr_t& ptr) {
    assert(ptr);
    return id < ptr->get_id();
  }

  // 订阅投递需要读取通知内容和完成标记。
  friend Watch;

public:
  // 由工厂转发到空集合或非空集合构造。
  template <class... Args>
  Notify(private_ctag_t, Args&&... args) : Notify(std::forward<Args>(args)...) {
  }

  // 返回值覆盖逐个发起投递的过程，确认由后续请求驱动。
  template <class WatchIteratorT, class... Args>
  static seastar::future<> create_n_propagate(
    WatchIteratorT begin,
    WatchIteratorT end,
    Args&&... args);

  // 订阅撤销时直接退出等待，不生成回复数据。
  seastar::future<> remove_watcher(WatchRef watch);
  // 记录确认载荷后退出等待，最后一项触发完成消息。
  seastar::future<> complete_watcher(WatchRef watch,
                                     const ceph::bufferlist& reply_bl);
};


// 将订阅范围复制进通知，后续确认只修改这份集合。
template <class WatchIteratorT>
Notify::Notify(WatchIteratorT begin,
               WatchIteratorT end,
               crimson::net::ConnectionXcoreRef conn,
               const notify_info_t& ninfo,
               const uint64_t client_gid,
               const uint64_t user_version)
  : watchers(begin, end),
    ninfo(ninfo),
    conn(std::move(conn)),
    client_gid(client_gid),
    user_version(user_version) {
  // 空范围应由工厂直接完成，不能进入等待构造。
  assert(!std::empty(watchers));
  // 零秒不启动计时，非零时从构造开始计算回复期限。
  if (ninfo.timeout) {
    timeout_timer.arm(std::chrono::seconds{ninfo.timeout});
  }
}

// 根据订阅范围决定立即回送完成事件还是逐一投递。
template <class WatchIteratorT, class... Args>
seastar::future<> Notify::create_n_propagate(
  WatchIteratorT begin,
  WatchIteratorT end,
  Args&&... args)
{
  // 范围必须提供共享订阅引用才能跨异步发送持有对象。
  static_assert(
    std::is_same_v<typename std::iterator_traits<WatchIteratorT>::value_type,
                   crimson::osd::WatchRef>);
  // 无人订阅时不会有确认来驱动收尾。
  if (begin == end) {
    auto notify = seastar::make_shared<Notify>(
      private_ctag_t{},
      std::forward<Args>(args)...);
    // 直接等待完成消息的发送结果。
    return notify->send_completion();
  } else {
    // 先建立完整等待集合，首个确认到来时也能看到其他订阅。
    auto notify = seastar::make_shared<Notify>(
      private_ctag_t{},
      begin, end,
      std::forward<Args>(args)...);
    // 遍历调用者提供的范围，确认或超时可同时缩小通知自己的等待集合。
    // 每轮只等当前订阅登记和可能的发送，不等客户端确认。
    return seastar::do_for_each(begin, end, [=] (auto& watchref) {
      // 用同一个通知实例归集不同订阅的回复。
      return watchref->start_notify(notify);
    });
  }
}

} // namespace crimson::osd

WRITE_CLASS_DENC(crimson::osd::notify_reply_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::notify_reply_t> : fmt::ostream_formatter {};
#endif
