// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "client.h"

#include <fmt/chrono.h>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>

#include "crimson/common/config_proxy.h" // for local_conf()
#include "crimson/common/log.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/common/coroutine.h"
#include "messages/MMgrConfigure.h"
#include "messages/MMgrMap.h"
#include "messages/MMgrOpen.h"
#include "messages/MMgrReport.h"

SET_SUBSYS(mgrc);

using crimson::common::local_conf;

namespace crimson::mgr
{

// 把 OSD 的统计接口和性能回调接到同一个 Mgr 会话上。
Client::Client(crimson::net::Messenger& msgr,
	       WithStats& with_stats,
	       set_perf_queries_cb_t cb_set,
	       get_perf_report_cb_t cb_get,
	       stats_warning_cb_t stats_warning_cb)
  : msgr{msgr},
    with_stats{with_stats},
    // 这里只绑定到期动作，首次启动定时器要等 Mgr 下发周期。
    report_timer{[this] {report();}},
    set_perf_queries_cb(cb_set),
    get_perf_report_cb(cb_get),
    stats_warning_cb(std::move(stats_warning_cb))
{}

// OSD 另行向 Monitor 订阅 MgrMap，启动入口无需主动建连。
seastar::future<> Client::start()
{
  LOG_PREFIX(Client::start);
  DEBUGDPP("", *this);
  co_return;
}

// OSD 关闭分片服务前在这里等待使用宿主回调的后台工作结束。
seastar::future<> Client::stop()
{
  LOG_PREFIX(Client::stop);
  DEBUGDPP("", *this);
  // 先撤销定时触发，已经开始的采集仍由各分片的门跟踪。
  report_timer.cancel();
  // 首份映射到达前或重连等待期间可能没有连接可关闭。
  if (conn) {
    DEBUGDPP("marking down", *this);
    // 主动关闭会取消待处理的读写，不再向本客户端派发重置事件。
    conn->mark_down();
  }
  // 各门在所属分片关闭，已进入的任务须自行结束才能完成停机。
  co_await gates.close_all();
}

// 尝试用当前连接发送一次，跳过的消息不留到重连后补发。
seastar::future<> Client::send(MessageURef msg)
{
  LOG_PREFIX(Client::send);
  DEBUGDPP("{}", *this, *msg);
  // 重连可能持独占锁等待重试间隔，拿不到共享锁就放弃本次发送。
  if (!conn_lock.try_lock_shared()) {
    WARNDPP("ongoing reconnect, report skipped", *this, *msg);
    co_return;
  }
  // 共享锁跨越异步发送，正常结束、提前返回和异常退出都会释放。
  auto unlocker = seastar::defer([this] {
    conn_lock.unlock_shared();
  });
  // 重连找不到可用的 Mgr 时也会释放锁，此时仍没有发送目标。
  if (!conn) {
    WARNDPP("no conn available, report skipped", *this, *msg);
    co_return;
  }
  DEBUGDPP("sending {}", *this, *msg);
  // 把所有权交给连接并等待发送接口完成，此处没有等待 Mgr 处理报告的应答。
  co_await conn->send(std::move(msg));
}

// 同步决定是否认领消息，把异步处理的完成和异常交给当前分片的门。
std::optional<seastar::future<>>
Client::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  LOG_PREFIX(Client::ms_dispatch);
  DEBUGDPP("{}", *this, *m);
  // 门已关闭而未进入回调时也保留默认的已认领状态。
  bool dispatched = true;
  // 入门时立即执行类型判断，跨越异步等待的处理函数按值持有消息引用。
  gates.dispatch_in_background(__func__, *this,
  [this, conn, &m, &dispatched, FNAME] {
    DEBUGDPP("dispatching in background {}", *this, *m);
    switch(m->get_type()) {
    case MSG_MGR_MAP:
      // Monitor 推送的映射决定下一次应连接哪个 Mgr。
      return handle_mgr_map(conn, boost::static_pointer_cast<MMgrMap>(m));
    case MSG_MGR_CONFIGURE:
      // Mgr 下发的配置决定报告频率和 OSD 要采集的性能指标。
      return handle_mgr_conf(conn, boost::static_pointer_cast<MMgrConfigure>(m));
    default:
      // 对其他类型仅结束本次门内工作，保留分发链继续查找的机会。
      dispatched = false;
      return seastar::now();
    }
  });
  // 已认领时立即放行消息器，后续重连或跨分片配置不阻塞这条分发链。
  return (dispatched ? std::make_optional(seastar::now()) : std::nullopt);
}

// 收到连接成功通知后，向仍在使用的 Mgr 发起会话协商。
void Client::ms_handle_connect(
    crimson::net::ConnectionRef c,
    seastar::shard_id prv_shard)
{
  LOG_PREFIX(Client::ms_handle_connect);
  DEBUGDPP("prev_shard: {}", *this, prv_shard);
  // The mgr client is chained into the OSD's public and cluster messengers,
  // so it sees connect events for every peer, including OSD connections
  // that a reconnect moved to another shard. Only the mgr connection is
  // expected to stay on the shard it was created on.
  // 共享分发链上的 OSD 对端可能已跨分片迁移，须先按对端类型过滤。
  if (!c->peer_is_mgr()) {
    return;
  }
  // Mgr 连接要求回调仍在原分片执行，违反该约束会触发断言。
  ceph_assert_always(prv_shard == seastar::this_shard_id());
  // 将开启会话的发送纳入停机等待范围。
  gates.dispatch_in_background(__func__, *this,
  [this, c, FNAME] {
    // 等待握手期间映射可能已更新，旧连接成功不能替新连接开启会话。
    if (conn == c) {
      DEBUGDPP("dispatching in background", *this);
      // ask for the mgrconfigure message
      // 用开启消息请求 Mgr 返回包含上报周期的配置。
      auto m = crimson::make_message<MMgrOpen>();
      // 用本地实例标识让 Mgr 关联后续守护进程报告。
      m->daemon_name = local_conf()->name.get_id();
      // 新会话从版本零获取配置快照，同时记下后续报告用于比较的版本。
      local_conf().get_config_bl(0, &m->config_bl, &last_config_bl_version);
      // 默认值单独随开启消息发送，周期报告只检查配置版本。
      local_conf().get_defaults_bl(&m->config_defaults_bl);
      // 门跟踪到发送返回，配置应答经独立的消息分发路径到达。
      return send(std::move(m));
    } else {
      DEBUGDPP("connection changed", *this);
      return seastar::now();
    }
  });
}

// 连接重置时只按句柄判断是否恢复会话，不区分是否由替换引起。
void Client::ms_handle_reset(crimson::net::ConnectionRef c, bool /* is_replace */)
{
  LOG_PREFIX(Client::ms_handle_reset);
  DEBUGDPP("", *this);
  // 重试等待可以跨越本次通知，停机时仍需等待它结束。
  gates.dispatch_in_background(__func__, *this,
  [this, c, FNAME] {
    DEBUGDPP("dispatching in background", *this);
    // 其他对端或旧连接的重置不能撤销当前会话的定时器。
    if (conn == c) {
      // 新会话收到配置后再恢复周期上报。
      report_timer.cancel();
      // 沿用最近收到的映射尝试重建一次连接。
      return reconnect();
    } else {
      return seastar::now();
    }
  });
}

// 按本地配置延迟下一次连接尝试，等待期间让出分片执行权。
seastar::future<> Client::retry_interval()
{
  LOG_PREFIX(Client::retry_interval);
  // 配置以秒为单位，允许小数，转换为单调时钟的计时粒度。
  auto retry_interval = std::chrono::duration<double>(
    local_conf().get_val<double>("mgr_connect_retry_interval"));
  auto a_while = std::chrono::duration_cast<seastar::steady_clock_type::duration>(
    retry_interval);
  DEBUGDPP("reconnecting in {} seconds", *this, retry_interval);
  // 此等待未绑定取消源，关闭后台任务的门不会主动唤醒它。
  co_await seastar::sleep(a_while);
}

// 串行替换连接，映射不可用或地址不匹配时留下空句柄。
seastar::future<> Client::reconnect()
{
  LOG_PREFIX(Client::reconnect);
  DEBUGDPP("", *this);
  // 等已有发送释放共享锁，也让映射更新和连接重置触发的重连依次执行。
  co_await conn_lock.lock();
  // 独占锁覆盖清理、延迟和新句柄发布，所有退出路径都要解锁。
  auto unlocker = seastar::defer([this] {
    conn_lock.unlock();
  });
  // 等锁时前一次重连可能已装入连接，此处以拿锁后的句柄为准。
  if (conn) {
    DEBUGDPP("marking down", *this);
    // 主动断开旧连接不会递归触发重置回调。
    conn->mark_down();
    // 即使下面提前退出，也不能让发送方继续使用旧连接。
    conn = {};
  }
  // 映射尚未宣布活跃 Mgr 可用时等待后续映射，此处没有循环重试。
  if (!mgrmap.get_available()) {
    WARNDPP("No active mgr available yet", *this);
    co_return;
  }
  // 首次建连也经过这段延迟，此间发送尝试会因独占锁而跳过。
  co_await retry_interval();

  // 映射赋值不受连接锁保护，醒来后按当时的地址集和本地协议类型选址。
  auto peer = mgrmap.get_active_addrs().pick_addr(msgr.get_myaddr().get_type());
  // 空地址表示未选到兼容端点，本轮不会向消息器发起连接。
  if (peer == entity_addr_t{}) {
    // crimson msgr only uses the first bound addr
    ERRORDPP("mgr.{} does not have an addr compatible with me",
             *this, mgrmap.get_active_name());
    co_return;
  }
  // 先保存消息器返回的句柄，等 ms_handle_connect 通知握手完成再发 MMgrOpen。
  conn = msgr.connect(peer, CEPH_ENTITY_TYPE_MGR);
  DEBUGDPP("reconnected successfully", *this);
}

// 每次收到映射都先替换本地视图，再决定是否保留当前连接。
seastar::future<> Client::handle_mgr_map(crimson::net::ConnectionRef,
                                         Ref<MMgrMap> m)
{
  LOG_PREFIX(Client::handle_mgr_map);
  DEBUGDPP("", *this);
  // 此处不比较映射版本，正在等待重试的协程也能读到这次更新。
  mgrmap = m->get_map();
  // 缺少连接或对端与旧版协议地址不同就重连，此比较与建连时按协议选址有别。
  if (!conn || conn->get_peer_addr() !=
               mgrmap.get_active_addrs().legacy_addr()) {
    // 映射触发的重连没有像重置回调那样先取消上报定时器。
    co_await reconnect();
  }
}

// 按消息内容调整定时器和查询，两项配置彼此独立。
seastar::future<> Client::handle_mgr_conf(crimson::net::ConnectionRef,
                                          Ref<MMgrConfigure> m)
{
  LOG_PREFIX(Client::handle_mgr_conf);
  DEBUGDPP("{}", *this, *m);

  // Mgr 以秒指定上报周期，零值用于关闭周期上报。
  auto report_period = std::chrono::seconds{m->stats_period};
  if (report_period.count()) {
    // 定时器已经运行时保留下次到期时刻，之后按新间隔触发。
    if (report_timer.armed()) {
      report_timer.rearm(report_timer.get_timeout(), report_period);
    } else {
      // 首次启用或取消后恢复时，从当前时刻起等待一个完整周期。
      report_timer.arm_periodic(report_period);
    }
  } else {
    // 取消定时触发不影响 OSD 主动调用 report。
    report_timer.cancel();
  }
  // 空查询不会调用宿主清除旧查询，周期为零时仍可安装非空查询。
  if (!m->osd_perf_metric_queries.empty()) {
    // 收到查询的宿主必须能处理它，否则断言失败。
    ceph_assert(set_perf_queries_cb);
    // 等待 OSD 将查询安装到各分片的 PG，期间定时器的调整已经生效。
    co_await set_perf_queries_cb(m->osd_perf_metric_queries);
  }
}

// 每次触发都发起守护进程报告，另行判断是否启动 PG 统计采集。
void Client::report()
{
  LOG_PREFIX(Client::report);
  DEBUGDPP("", *this);
  // 先启动独立的报告任务，避免慢速 PG 采集阻断健康和配置上报。
  _send_report();
  // 在途区间包含等待 OSD 汇总统计的时间，未必已进入网络发送。
  if (stats_in_flight) {
    // 按触发次数计数，定时上报和主动上报共用计数器。
    ++stats_skip_count;
    // 达到阈值的这一轮直接往下重试，不再走跳过和周期告警分支。
    if (stats_skip_count >= STATS_ABANDON_THRESHOLD) {
      WARNDPP("pg stats send stuck for {} ticks, abandoning and retrying",
	      *this, stats_skip_count);
      // 只撤销对新一轮的限制，旧任务没有被取消，仍可发送并执行收尾。
      stats_in_flight = false;
    } else {
      WARNDPP("pg stats send still in flight, skipped (count={})",
	      *this, stats_skip_count);
      // 仅在宿主注册回调且连续跳过次数为告警间隔的整数倍时通知集群。
      if (stats_warning_cb &&
	  stats_skip_count % STATS_WARN_INTERVAL == 0) {
	// 传给宿主的是次数，不能据此认定实际经过了固定秒数。
	stats_warning_cb(stats_skip_count);
      }
      // 本轮只跳过 PG 统计，前面启动的守护进程报告仍会继续。
      return;
    }
  }
  // 在异步采集前占用在途标志，新一轮从零开始累计跳过次数。
  stats_in_flight = true;
  stats_skip_count = 0;
  // 调用方无需等待，当前分片的门跟踪采集、发送和最后的清理。
  gates.dispatch_in_background(__func__, *this, [this, FNAME] {
    DEBUGDPP("dispatching in background", *this);
    // OSD 从主分片发起 PG 统计归并，并等待存储后端返回各池的空间统计。
    return with_stats.get_stats(
    ).then([this](auto &&pg_stats) {
      // 仅采集成功才移交 MPGStats，发送时再检查当时的连接。
      return send(std::move(pg_stats));
    }).finally([this] {
      // 成功、跳过或异常都清除此标志，超限重试后旧任务也可能清掉新一轮的标志。
      stats_in_flight = false;
    });
  });
}

// 接收 OSD 定期采集的健康快照，多次更新只保留最近一份。
void Client::update_daemon_health(std::vector<DaemonHealthMetric>&& metrics)
{
  daemon_health_metrics = std::move(metrics);
}

// 组装守护进程报告，宿主提供性能回调时等指标合并后再发送。
void Client::_send_report()
{
  LOG_PREFIX(Client::_send_report);
  DEBUGDPP("", *this);
  // 每份报告独立进入当前分片的门，上一份仍在汇总时也可启动下一份。
  gates.dispatch_in_background(__func__, *this, [this, FNAME] {
    DEBUGDPP("dispatching in background", *this);
    // 将本轮快照装入单独的消息，后续异步回调持有这份消息。
    auto report = make_message<MMgrReport>();
    // 传统性能计数器只填占位内容，动态查询结果另走指标消息字段。
    // Adding empty information since we don't support perfcounters yet
    report->undeclare_types.emplace_back();
    ENCODE_START(1, 1, report->packed);
    report->declare_types.emplace_back();
    ENCODE_FINISH(report->packed);

    // 优先使用指定的守护进程名，否则沿用开启会话时的本地实例标识。
    if (daemon_name.size()) {
      report->daemon_name = daemon_name;
    } else {
      report->daemon_name = local_conf()->name.get_id();
    }
    // 服务名为空时也原样传递，不从实例标识推导。
    report->service_name = service_name;
    // 健康快照在发送前已移出，即使本次跳过发送也不会自动放回。
    report->daemon_health_metrics = std::move(daemon_health_metrics);
    // 仅版本变化时填入配置快照并更新版本记录，此时尚未确认发送成功。
    local_conf().get_config_bl(last_config_bl_version, &report->config_bl,
	                      &last_config_bl_version);
    // OSD 提供回调时先归并各分片的动态性能统计。
    if (get_perf_report_cb) {
      // 将已组装的报告移入成功回调，采集失败时跳过发送并由门处理异常。
      return get_perf_report_cb(
      ).then([report=std::move(report), this](auto payload) mutable {
	// 将宿主返回的指标载荷封装为 Mgr 协议字段。
	report->metric_report_message = MetricReportMessage(std::move(payload));
	// 返回发送的 future，使门继续跟踪本轮报告直至发送路径结束。
	return send(std::move(report));
      });
    }
    // 无性能回调时直接发送已有的身份、健康和配置数据。
    return send(std::move(report));
  });
}

void Client::print(std::ostream& out) const
{
  out << "mgrc ";
}

}
