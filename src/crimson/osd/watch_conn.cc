// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/do_with.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>

#include "crimson/osd/watch.h"
#include "crimson/osd/osd_connection_priv.h"

#include <fmt/ostream.h>

// The connection-coupled half of the Watch machinery: (re)connect, teardown,
// and the per-connection watch registry (WatchConState) used to disconnect a
// connection's watches on reset. It is separated from watch.cc because it
// touches OSD-only symbols (get_osd_priv / OSDConnectionPriv), which watch.cc
// must avoid so that it can also be compiled into the standalone unit tests.
//
// Cores: a Watch lives on its PG's core; its connection is a foreign reference
// to a Connection homed on a possibly-different core. Registering therefore
// hops PG-core -> connection-core, and reset (running on the connection-core)
// hops back connection-core -> PG-core once per watch.

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 从订阅所属核到连接所属核登记重置回调需要的引用。
seastar::future<bool> Watch::register_on_conn()
{
  // 登记前必须已经安装新连接。
  ceph_assert(conn);
  // 取得连接归属核，裸指针只在该核解引用。
  const auto conn_shard = conn.get_owner_shard();
  auto* const raw_conn = conn.get();
  // 订阅地址在远端仅用于索引。
  const void* const key = this;
  // Move a foreign ref of ourselves onto the connection's core and file it in
  // that connection's registry. `conn` (held by this Watch, kept alive by the
  // caller for the duration of connect()) keeps `raw_conn` valid across the hop.
  // 用外部指针携带共享引用，使其最终在订阅所属核释放。
  return seastar::smp::submit_to(conn_shard,
    [raw_conn, key, fwatch=seastar::make_foreign(shared_from_this())]() mutable {
      // 首次订阅时才在连接私有数据中创建索引。
      auto& state = get_osd_priv(raw_conn).ensure_watch_conn_state();
      // 先插入再检查连接，覆盖重置已先于登记发生的情况。
      state.add_watch(key, std::move(fwatch));
      // 此刻仍连通，后续重置可以从表中找到订阅。
      if (raw_conn->is_connected()) {
        return true;
      }
      // 已断开的连接可能不会再触发重置，立即撤销并向原核报告。
      state.remove_watch(key);
      return false;
    });
}

// 在旧连接所属核移除反向索引。
seastar::future<> Watch::deregister_from_conn()
{
  // 没有关联连接时无需跨核。
  if (!conn) {
    return seastar::now();
  }
  // 在切换句柄前保存原连接的归属核与地址。
  const auto conn_shard = conn.get_owner_shard();
  auto* const raw_conn = conn.get();
  const void* const key = this;
  // Keep the connection alive across the hop (via the finally keep-alive) in
  // case this Watch holds its last reference and drops `conn` right after.
  // 回调只按地址删键，不需要在连接核访问订阅内容。
  return seastar::smp::submit_to(conn_shard,
    [raw_conn, key] {
      // 未建立私有数据时没有索引可清理。
      if (raw_conn->has_user_private()) {
        auto& priv = get_osd_priv(raw_conn);
        // 解除登记无需为从未登记过的连接分配表。
        if (priv.watch_conn_state) {
          priv.watch_conn_state->remove_watch(key);
        }
      }
    // 即使调用者立即清空成员，也持有旧连接直到跨核操作结束。
    }).finally([keep=conn] {});
}

// 切换订阅的连接并在登记成功后重放未确认通知。
seastar::future<> Watch::connect(crimson::net::ConnectionXcoreRef conn, bool)
{
  // 同一连接重复接入直接返回，不重新计时或重放。
  if (this->conn == conn) {
    logger().debug("conn={} already connected", *conn);
    return seastar::now();
  }
  // If we were connected over a different connection, leave its registry before
  // adopting the new one, so a later reset of the old connection cannot
  // disconnect us. deregister_from_conn() reads the current (old) `conn`, so it
  // must run before we overwrite it below.
  // 等旧索引撤销后再发布新连接，回调同时持有订阅和新句柄。
  return deregister_from_conn().then(
    [this, this_shared=shared_from_this(),
     new_conn=std::move(conn)]() mutable {
      // 按登记的秒数重新计算心跳截止时间。
      // 此处未按传入的心跳布尔值分支，换连接后统一按订阅期限计时。
      timeout_timer.cancel();
      timeout_timer.arm(std::chrono::seconds{winfo.timeout_seconds});
      // 先保存句柄，登记函数据此选择目标核。
      this->conn = std::move(new_conn);
      return register_on_conn();
    }).then([this, this_shared=shared_from_this()](bool connected) {
      // 新连接已失效时退回离线缓存状态，本次不重放。
      if (!connected) {
        this_shared->disconnect();
        return seastar::now();
      }
      // Now (re)connected: replay every notify buffered while disconnected.
      // Mirrors classic Watch::connect() (src/osd/Watch.cc). start_notify()
      // records a notify in in_progress_notifies even while disconnected but
      // only *delivers* it once connected, so the buffered ones must be
      // (re)sent here. Resending an already-delivered NOTIFY is harmless -- the
      // client de-duplicates by notify_id. Snapshot first so a concurrent
      // notify_ack()/cancel_notify() cannot invalidate the iteration.
      // 将待发引用复制到独立容器，异步发送期间确认可能删除原集合元素。
      return seastar::do_with(
        std::vector<NotifyRef>(std::begin(in_progress_notifies),
                               std::end(in_progress_notifies)),
        [this_shared](auto& buffered) {
          // 每次发送只复查连接，期间已确认或超时的快照项仍可能发出。
          return seastar::do_for_each(buffered, [this_shared](auto& notify) {
            return this_shared->send_notify_msg(notify);
          });
        });
    });
}

// 对象上下文放弃订阅时清理本地引用和超时回调。
void Watch::discard_state()
{
  logger().debug("{} gid={} cookie={}", __func__, get_watcher_gid(), get_cookie());
  ceph_assert(obc);
  // 清空待重放通知并取消内部超时请求的定时入口。
  in_progress_notifies.clear();
  timeout_timer.cancel();
  // 跨核重置可能稍后才到，先标记该实例已废弃。
  discarded = true;
  // 仍持有连接才需要清理反向索引。
  if (conn) {
    // Leave the connection's registry -- this also breaks the Watch<->Connection
    // reference cycle (Watch -> conn -> OSDConnectionPriv -> WatchConState ->
    // foreign Watch). Fire-and-forget: discard_state() is synchronous, and
    // deregister_from_conn() keeps the connection alive across its own hop.
    // 注销打破订阅经连接索引持有自身的循环，跨核期间由 finally 保活连接。
    std::ignore = deregister_from_conn();
    conn = {};
  }
}

// 主动移除时先让等待该订阅的通知有机会发出完成事件。
seastar::future<> Watch::remove()
{
  logger().debug("{} gid={} cookie={}", __func__, get_watcher_gid(), get_cookie());
  // in contrast to ceph-osd crimson sends CEPH_WATCH_EVENT_DISCONNECT directly
  // from the timeout handler and _after_ CEPH_WATCH_EVENT_NOTIFY_COMPLETE.
  // this simplifies the Watch::remove() interface as callers aren't obliged
  // anymore to decide whether EVENT_DISCONNECT needs to be send or not -- it
  // becomes an implementation detail of Watch.
  // 遍历尚未确认的通知，回调持有订阅直到本轮退出完成。
  return seastar::do_for_each(in_progress_notifies,
    [this_shared=shared_from_this()] (auto notify) {
      logger().debug("Watch::remove gid={} cookie={} notify(id={})",
                     this_shared->get_watcher_gid(),
                     this_shared->get_cookie(),
                     notify->ninfo.notify_id);
      // 该订阅若是最后一项，这里会等待完成消息发送。
      // 内部 UNWATCH 正常执行完这些动作后，超时回调才用预留连接发断开事件。
      return notify->remove_watcher(this_shared);
    }).then([this_shared=shared_from_this()] {
      // 前面的操作正常结束后才统一丢弃状态。
      this_shared->discard_state();  // also deregisters from the connection
      return seastar::now();
    });
}

// 以订阅地址覆盖登记，保留最新传入的跨核引用。
void WatchConState::add_watch(const void* key,
                              seastar::foreign_ptr<WatchRef> watch)
{
  watches.insert_or_assign(key, std::move(watch));
}

// 重置已搬走整张表时删除缺失键也安全。
void WatchConState::remove_watch(const void* key)
{
  watches.erase(key);
}

// 连接重置时将断线处理分派回每个订阅的所属核。
seastar::future<> WatchConState::reset(const crimson::net::Connection* con)
{
  logger().debug("WatchConState::reset {} watch(es)", watches.size());
  // Take the whole set at once so concurrent (de)registration cannot race the
  // fan-out, then disconnect each watch on its own core. Mirrors classic
  // WatchConState::reset() (src/osd/Watch.cc).
  // 先换出整批引用，等待期间的新登记进入空表。
  return seastar::do_with(std::exchange(watches, {}),
    [con](auto& entries) {
      // 并行调度各订阅，外层容器保活裸指针直到全部返回。
      return seastar::parallel_for_each(entries, [con](auto& kv) {
        // 由外部指针确定可访问订阅成员的核。
        const auto shard = kv.second.get_owner_shard();
        auto* const watch = kv.second.get();
        // 回到订阅核才读取废弃标记和当前连接。
        return seastar::smp::submit_to(shard, [watch, con] {
          // On the watch's own core. Skip a watch that was already torn down or
          // that reconnected onto a different connection between the reset and
          // this hop (classic's is_connected(con) guard).
          // 已移除或已换连接的订阅不能被旧重置断开。
          if (!watch->is_discarded() && watch->is_connected_to(con)) {
            // 仅清连接并开始断线计时，保留重连所需的待发项。
            watch->disconnect();
          }
        });
      });
    });
  // `entries` (and its foreign refs) is destroyed here on the connection's core.
}

// 连接私有状态初建时无需分配订阅表。
OSDConnectionPriv::OSDConnectionPriv() = default;
// 随连接私有状态释放仍在表内的外部引用。
OSDConnectionPriv::~OSDConnectionPriv() = default;

// 每条连接复用自己的订阅索引。
WatchConState &OSDConnectionPriv::ensure_watch_conn_state()
{
  // 只在首次登记时分配表。
  if (!watch_conn_state) {
    watch_conn_state = std::make_unique<WatchConState>();
  }
  return *watch_conn_state;
}

} // namespace crimson::osd
