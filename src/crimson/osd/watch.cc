// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/algorithm_ext/insert.hpp>

#include "crimson/osd/watch.h"

#include "messages/MWatchNotify.h"

#include <fmt/ostream.h>


namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 析构只记录身份，取消订阅由显式移除路径负责。
Watch::~Watch()
{
  logger().debug("{} gid={} cookie={}", __func__, get_watcher_gid(), get_cookie());
}

// 将订阅切回离线状态，保留重连所需的未确认项。
void Watch::disconnect()
{
  logger().debug("{} gid={} cookie={} (was {}connected)",
                 __func__, get_watcher_gid(), get_cookie(),
                 is_connected() ? "" : "dis");
  // Drop the (possibly dead) connection and fall back to buffering: subsequent
  // notifies are recorded in in_progress_notifies and replayed by connect()
  // once the client reconnects. Mirrors classic Watch::disconnect()
  // (src/osd/Watch.cc). Called both for watches loaded from disk (already
  // disconnected - a no-op here) and, on a connection reset, for a currently
  // connected watch.
  // 清空本核句柄，让后续投递只进入缓存。
  // 主 PG 重建持久订阅时也走此路径，客户端重连前到达的通知可先缓存。
  conn = {};
  // 即使原本离线也从本次断开起重新计时，单位为秒。
  timeout_timer.cancel();
  // 经典实现按是否心跳决定断开时是否注册回调，这里每次都重新设定计时器。
  timeout_timer.arm(std::chrono::seconds{winfo.timeout_seconds});
}

// 首发与重放都根据此刻的连接判断能否发送。
seastar::future<> Watch::send_notify_msg(NotifyRef notify)
{
  logger().info("{} for notify(id={})", __func__, notify->ninfo.notify_id);
  // 两次重放之间可能再次断线，跳过发送但不删除待确认记录。
  if (!is_connected()) {
    // The connection may be dropped between iterations of connect()'s buffered-
    // notify replay: a reset can run during a preceding send's await and call
    // disconnect(), clearing conn. Guard here so the notify stays in
    // in_progress_notifies and is replayed on the next reconnect rather than
    // dereferencing a cleared conn. Safe shard-wise: this only inspects the
    // local conn handle on the watch's own core. (Unlike send_disconnect_msg(),
    // which is given the connection to use, this path reads this->conn: it must
    // observe an in-flight reset so the notify falls back to buffering.)
    logger().debug("{} not connected, buffering notify(id={})",
                   __func__, notify->ninfo.notify_id);
    return seastar::now();
  }
  // 用订阅 cookie 路由事件，并附上通知编号、用户版本、载荷及发起者。
  return conn->send(crimson::make_message<MWatchNotify>(
    winfo.cookie,
    notify->user_version,
    notify->ninfo.notify_id,
    CEPH_WATCH_EVENT_NOTIFY,
    notify->ninfo.bl,
    notify->client_gid));
}

// 将通知加入本订阅的确认跟踪范围。
seastar::future<> Watch::start_notify(NotifyRef notify)
{
  logger().debug("{} gid={} cookie={} starting notify(id={})",
                 __func__,  get_watcher_gid(), get_cookie(),
                 notify->ninfo.notify_id);
  // 前序订阅发送期间可能已经超时，不能重新挂入已收尾的通知。
  if (notify->complete) {
    // The notify already completed -- in practice because it timed out while
    // Notify::create_n_propagate() was still walking the watchers and this
    // watcher had not been reached yet. Do not record or deliver it: emplacing
    // an already-complete notify would leave a stale in_progress_notifies entry
    // (the timer has fired, so nothing would later remove it unless the client
    // acks), and delivering it would push a NOTIFY whose timeout completion was
    // already sent to the notifier. Same core as do_notify_timeout(), so reading
    // `complete` here is race-free.
    logger().debug("{} notify(id={}) already complete, skipping",
                   __func__, notify->ninfo.notify_id);
    return seastar::now();
  }
  // 先建立待确认引用，再让消息有机会到达客户端。
  auto [ it, emplaced ] = in_progress_notifies.emplace(std::move(notify));
  // 同一订阅不能重复登记同一通知编号。
  ceph_assert(emplaced);
  ceph_assert(is_alive());
  // 离线时登记即结束，之后由连接恢复路径重放。
  return is_connected() ? send_notify_msg(*it) : seastar::now();
}

// 只消费本订阅仍在等待的确认。
seastar::future<> Watch::notify_ack(
  const uint64_t notify_id,
  const ceph::bufferlist& reply_bl)
{
  logger().debug("{} gid={} cookie={} notify_id={}",
                 __func__,  get_watcher_gid(), get_cookie(), notify_id);
  // 直接用通知编号查找，无需构造临时通知。
  const auto it = in_progress_notifies.find(notify_id);
  // 迟到或重复确认找不到记录时直接结束，不重复汇总。
  if (it == std::end(in_progress_notifies)) {
    logger().error("{} notify_id={} not found on the in-progress list."
                   " Suppressing but this should not happen.",
                   __func__, notify_id);
    return seastar::now();
  }
  // 先保留共享引用，避免删除集合元素时失去通知对象。
  auto notify = *it;
  logger().debug("Watch::notify_ack gid={} cookie={} found notify(id={})",
    get_watcher_gid(),
    get_cookie(),
    notify->get_id());
  // let's ensure we're extending the life-time till end of this method
  static_assert(std::is_same_v<decltype(notify), NotifyRef>);
  // 先解除本端持有，重连时不会再重放已确认消息。
  in_progress_notifies.erase(it);
  // 交给通知对象记录回复，并检查是否已收齐。
  return notify->complete_watcher(shared_from_this(), reply_bl);
}

// 内部请求结束后用预留连接报告断开，中断也可能被内部请求吸收，不能据此判断删除已落盘。
seastar::future<> Watch::send_disconnect_msg(crimson::net::ConnectionXcoreRef conn)
{
  // `conn` is passed in explicitly (rather than read from this->conn) because
  // the timeout path tears the watch down -- discard_state() clears this->conn
  // -- before this runs; see do_watch_timeout(). A null handle means the watch
  // was already disconnected, so there is nobody to tell.
  // 超时前已离线就没有可接收断开事件的连接。
  if (!conn) {
    return seastar::now();
  }
  // 断开事件只标识订阅，版本和通知编号均填零。
  ceph::bufferlist empty;
  return conn->send(crimson::make_message<MWatchNotify>(
    winfo.cookie,
    0,
    0,
    CEPH_WATCH_EVENT_DISCONNECT,
    empty));
}

// 按本地处理时刻续期，不使用传入的时间戳。
void Watch::got_ping(utime_t)
{
  // 离线时心跳不能延长断线宽限期。
  if (is_connected()) {
    // using cancel() + arm() as rearm() has no overload for time delta.
    // 取消旧期限后重新等待登记的秒数。
    timeout_timer.cancel();
    timeout_timer.arm(std::chrono::seconds{winfo.timeout_seconds});
  }
}

// 通知到期时撤销本订阅的待发项。
void Watch::cancel_notify(const uint64_t notify_id)
{
  logger().debug("{} gid={} cookie={} notify(id={})",
                 __func__,  get_watcher_gid(), get_cookie(),
                 notify_id);
  // 按编号定位本次到期的通知。
  const auto it = in_progress_notifies.find(notify_id);
  // 超时可能早于轮到本订阅的投递，缺项无需补建。
  if (it == std::end(in_progress_notifies)) {
    // A notify timeout can fire while `Notify::create_n_propagate()` is still
    // walking the watchers: `Notify::watchers` is populated synchronously and
    // the timer is armed up front, but each watcher only records the notify in
    // `in_progress_notifies` once its (asynchronous) `start_notify()` runs.
    // `do_notify_timeout()` then iterates the full watcher set and may reach a
    // watcher that has not started this notify yet. Treat that as a no-op
    // rather than dereferencing `end()`. Mirrors `notify_ack()`.
    logger().debug("{} notify_id={} not on the in-progress list, ignoring",
                   __func__, notify_id);
    return;
  }
  // 后续重连取快照时不再包含该项，已复制到重放快照的引用仍然有效。
  in_progress_notifies.erase(it);
}

// 先比较客户端编号，再比较同一客户端的订阅标识。
bool notify_reply_t::operator<(const notify_reply_t& rhs) const
{
  // comparing std::pairs to emphasize our legacy. ceph-osd stores
  // notify_replies as std::multimap<std::pair<gid, cookie>, bl>.
  // unfortunately, what seems to be an implementation detail, got
  // exposed as part of our public API (the `reply_buffer` parameter
  // of the `rados_notify` family).
  const auto lhsp = std::make_pair(watcher_gid, watcher_cookie);
  const auto rhsp = std::make_pair(rhs.watcher_gid, rhs.watcher_cookie);
  return lhsp < rhsp;
}

std::ostream &operator<<(std::ostream &out, const notify_reply_t &rhs)
{
  out << "notify_reply_t{watcher_gid=" << rhs.watcher_gid
      << ", watcher_cookie=" << rhs.watcher_cookie << "}";
  return out;
}

// 无订阅者时只保留回送完成事件所需的连接和通知信息。
Notify::Notify(crimson::net::ConnectionXcoreRef conn,
               const notify_info_t& ninfo,
               const uint64_t client_gid,
               const uint64_t user_version)
  : ninfo(ninfo),
    conn(std::move(conn)),
    client_gid(client_gid),
    user_version(user_version)
{}

// 最后一个通知引用退出时释放汇总内容。
Notify::~Notify()
{
  logger().debug("{} for notify(id={})", __func__, ninfo.notify_id);
}

// 撤销订阅和收到确认都通过这里减少等待数。
seastar::future<> Notify::remove_watcher(WatchRef watch)
{
  logger().debug("{} for notify(id={})", __func__, ninfo.notify_id);

  // 已废弃或已经收尾时忽略迟到的退出请求。
  if (discarded || complete) {
    logger().debug("{} for notify(id={}) discarded/complete already"
                   " discarded: {} complete: {}", __func__,
                   ninfo.notify_id, discarded ,complete);
    return seastar::now();
  }
  // 活跃通知要求退出者确实还在等待集合。
  [[maybe_unused]] const auto num_removed = watchers.erase(watch);
  assert(num_removed > 0);
  // 最后一个订阅退出即可完成，即使本次退出没有回复载荷。
  if (watchers.empty()) {
    // 在异步发送前封闭状态，阻止另一条路径重复完成。
    complete = true;
    // 断言要求此时仍能取消计时器，构造时若超时值为零就不满足这个条件。
    [[maybe_unused]] bool was_armed = timeout_timer.cancel();
    assert(was_armed);
    // 将完成消息的发送结果传回最后一个退出者。
    return send_completion();
  } else {
    // 其他订阅仍可能回复，当前退出无需等待它们。
    return seastar::now();
  }
}


// 把本次确认并入汇总后再判断是否收齐。
seastar::future<> Notify::complete_watcher(
  WatchRef watch,
  const ceph::bufferlist& reply_bl)
{
  logger().debug("{} for notify(id={})", __func__, ninfo.notify_id);

  // 已进入收尾时不再改动已汇总的数据。
  if (discarded || complete) {
    logger().debug("{} for notify(id={}) discarded/complete already"
                   " discarded: {} complete: {}", __func__,
                   ninfo.notify_id, discarded ,complete);
    return seastar::now();
  }
  // 用回复者的身份和载荷记录一份确认。
  notify_replies.emplace(notify_reply_t{
    watch->get_watcher_gid(),
    watch->get_cookie(),
    reply_bl});
  // 最后一项可能立即编码汇总，因此先记回复再移除。
  return remove_watcher(std::move(watch));
}

// 把已有回复与漏答清单一起发回通知发起者。
seastar::future<> Notify::send_completion(
  std::set<WatchRef> timedout_watchers)
{
  logger().info("{} -- {} in progress watchers, timedout watchers {}",
                __func__, watchers.size(), timedout_watchers.size());
  logger().debug("{} sending notify replies: {}", __func__, notify_replies);

  ceph::bufferlist empty;
  // 完成事件使用发起方的 cookie，区别于投递时的订阅 cookie。
  auto reply = crimson::make_message<MWatchNotify>(
    ninfo.cookie,
    user_version,
    ninfo.notify_id,
    CEPH_WATCH_EVENT_NOTIFY_COMPLETE,
    empty,
    client_gid);
  ceph::bufferlist reply_bl;
  {
    // 漏答者只编码客户端编号和订阅标识。
    std::vector<std::pair<uint64_t,uint64_t>> missed;
    missed.reserve(std::size(timedout_watchers));
    // 逐个提取超时时仍未退出的订阅身份。
    boost::insert(
      missed, std::begin(missed),
      timedout_watchers | boost::adaptors::transformed([] (auto w) {
        return std::make_pair(w->get_watcher_gid(), w->get_cookie());
      }));
    // 接收端先解码回复集合，再解码漏答列表。
    ceph::encode(notify_replies, reply_bl);
    ceph::encode(missed, reply_bl);
  }
  // 将汇总缓冲移入消息数据段。
  reply->set_data(std::move(reply_bl));
  // 只要有漏答就返回超时，同时保留已收到的部分回复。
  if (!timedout_watchers.empty()) {
    reply->return_code = -ETIMEDOUT;
  }
  // 沿发起通知的连接发送，调用者决定是否等待。
  return conn->send(std::move(reply));
}

// 通知截止时一次性终止所有剩余等待。
void Notify::do_notify_timeout()
{
  logger().debug("{} complete={}", __func__, complete);
  // 正常收齐已进入收尾时无需再发事件。
  if (complete) {
    return;
  }
  // it might be that `this` is kept alive only because of the reference
  // a watcher stores and which is being removed by `cancel_notify()`.
  // to avoid use-after-free we bump up the ref counter with `guard_ptr`.
  // 删除订阅侧引用可能释放最后一个持有者，先保活自身。
  [[maybe_unused]] auto guard_ptr = shared_from_this();
  // Mark the notify complete before cancelling watchers and sending the timeout
  // completion. Propagation (Notify::create_n_propagate) may still be walking
  // the watchers: a watcher whose start_notify() has not run yet is skipped by
  // cancel_notify() (a no-op for a not-yet-recorded notify) and is still sent a
  // NOTIFY once propagation resumes. Without `complete` set, that watcher's
  // later ACK would reach complete_watcher()/remove_watcher() with `watchers`
  // already emptied here, tripping their asserts (debug) or emitting a second
  // NOTIFY_COMPLETE (release). Setting `complete` makes the late ACK a no-op via
  // the guards in those methods.
  // 先封闭通知，尚未执行的 start_notify 会跳过登记，迟到确认也不再计入。
  complete = true;
  // 只遍历仍未回复的订阅。
  for (auto& watcher : watchers) {
    logger().debug("canceling watcher cookie={} gid={} use_count={}",
      watcher->get_cookie(),
      watcher->get_watcher_gid(),
      watcher->use_count());
    // 解除订阅对本通知的引用，防止重连后继续发送。
    watcher->cancel_notify(ninfo.notify_id);
  }
  // 将剩余集合交作漏答名单，定时器回调不等待网络发送。
  std::ignore = send_completion(std::move(watchers));
  // 显式清空移动后的集合，释放残留引用。
  watchers.clear();
}

} // namespace crimson::osd
