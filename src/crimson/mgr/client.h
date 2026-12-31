// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/timer.hh>
#include <seastar/core/shared_mutex.hh>

#include "crimson/common/gated.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/net/Fwd.h"
#include "mgr/DaemonHealthMetric.h"
#include "mon/MgrMap.h"
#include "mgr/MetricTypes.h"

// 分发器与异步处理函数共享收到的消息，最后一个引用释放后才销毁消息。
template<typename Message> using Ref = boost::intrusive_ptr<Message>;
namespace crimson::net {
  class Messenger;
}

class MMgrMap;
class MMgrConfigure;

namespace crimson::mgr
{

// implement WithStats if you want to report stats to mgr periodically
// 由宿主负责采集统计，Mgr 客户端只接收组装好的消息。
class WithStats {
public:
  // OSD 在汇总各分片的 PG 和存储池统计后交出 MPGStats 的所有权。
  virtual seastar::future<MessageURef> get_stats() = 0;
  // 允许通过统计接口析构实现对象，Client 自身只借用该对象。
  virtual ~WithStats() {}
};

// OSD 将此客户端挂入消息分发链，由 MgrMap 驱动连接，由 MgrConfigure 驱动上报。
class Client : public crimson::net::Dispatcher {
  // 异步汇总动态性能指标，结果随守护进程报告发送。
  using get_perf_report_cb_t = std::function<seastar::future<MetricPayload> ()>;
  // OSD 负责将查询分发给各分片，返回的 future 覆盖这次分发。
  using set_perf_queries_cb_t =
    std::function<seastar::future<> (const ConfigPayload &)>;
  // 回调接收连续跳过 PG 统计的次数，实际耗时随上报周期变化。
  using stats_warning_cb_t = std::function<void(uint32_t skips)>;
public:
  // 宿主须让消息器和统计提供者存活到后台工作排空。
  Client(crimson::net::Messenger& msgr,
	 WithStats& with_stats,
	 set_perf_queries_cb_t cb_set,
	 get_perf_report_cb_t cb_get,
	 stats_warning_cb_t stats_warning_cb);
  // 启动完成时可能尚未收到首份 MgrMap。
  seastar::future<> start();
  // 停止周期上报并等待各分片已登记的后台任务结束。
  seastar::future<> stop();
  // 消耗传入的消息，重连占锁或缺少连接时直接跳过且正常返回。
  seastar::future<> send(MessageURef msg);
  // 定时器和 OSD 都可触发上报，调用方无需等待采集或发送。
  void report();
  // 用新快照替换尚未装入报告的健康指标。
  void update_daemon_health(std::vector<DaemonHealthMetric>&& metrics);

private:
  // 返回空值允许后续分发器接手，返回就绪的 future 表示已认领消息。
  std::optional<seastar::future<>> ms_dispatch(
      crimson::net::ConnectionRef conn, Ref<Message> m) override;
  // 仅当前连接的重置会中止定时上报并触发重连。
  void ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace) final;
  // 当前 Mgr 连接在原分片接通后才发送开启会话的消息。
  void ms_handle_connect(crimson::net::ConnectionRef conn, seastar::shard_id) final;
  // 用收到的映射更新活跃 Mgr 信息并判断是否需要换连接。
  seastar::future<> handle_mgr_map(crimson::net::ConnectionRef conn,
				   Ref<MMgrMap> m);
  // 先调整上报周期，再等待宿主安装非空的性能查询。
  seastar::future<> handle_mgr_conf(crimson::net::ConnectionRef conn,
				    Ref<MMgrConfigure> m);
  // 尝试替换连接，返回时不保证握手已完成或存在可用地址。
  seastar::future<> reconnect();
  // 每次尝试建连前按当前配置异步等待一次。
  seastar::future<> retry_interval();

  void print(std::ostream&) const;
  friend std::ostream& operator<<(std::ostream& out, const Client& client);
private:
  // 最近收到的映射同时提供可用标志和活跃 Mgr 的地址集合。
  MgrMap mgrmap;
  // 借用 OSD 的公网消息器，按其绑定地址类型选择对端。
  crimson::net::Messenger& msgr;
  // 宿主 OSD 持有 PG 分片视图，客户端通过此接口发起采集。
  WithStats& with_stats;
  // 连接句柄也用于识别旧连接迟到的回调，非空时握手仍可能在进行。
  crimson::net::ConnectionRef conn;
  // 发送持共享锁，重连持独占锁，性能查询和汇总回调均在锁外执行。
  seastar::shared_mutex conn_lock;
  // 收到非零秒数的配置后才周期触发 report。
  seastar::timer<seastar::lowres_clock> report_timer;
  // 按执行分片跟踪后台任务，关停时逐分片等待，任务本身不会因此迁移。
  crimson::common::gate_per_shard gates;
  // 记录最近装入消息的本地配置版本，零表示从头取，发送失败也不会回滚。
  uint64_t last_config_bl_version = 0;
  // 服务名原样上报，守护进程名为空时改用本地配置中的实例标识。
  std::string service_name, daemon_name;
  // 接收非空查询时必须有宿主提供的安装回调。
  set_perf_queries_cb_t set_perf_queries_cb;
  // 未提供此回调时仍可发送不含动态性能指标的报告。
  get_perf_report_cb_t get_perf_report_cb;

  // OSD 定期刷新此快照，组装下一份 MMgrReport 时移走内容。
  std::vector<DaemonHealthMetric> daemon_health_metrics;

  // 从开始采集到发送结束抑制重复采集，达到放弃阈值后允许新旧任务重叠。
  bool stats_in_flight = false;
  // 每次触发上报却发现统计仍在途时加一，启动新一轮时清零。
  uint32_t stats_skip_count = 0;
  // 每隔十二次跳过通知宿主一次，手动触发也计入次数。
  // emit a cluster-log warning every this many skipped reports (~60s)
  static constexpr uint32_t STATS_WARN_INTERVAL = 12;
  // 第六十次发现仍在途时立即重试，旧任务的 future 仍由门跟踪。
  // abandon a stuck in-flight stats send after this many skips (~5min)
  static constexpr uint32_t STATS_ABANDON_THRESHOLD = 5 * STATS_WARN_INTERVAL;
  // 宿主可选的集群告警入口，缺省时只保留客户端日志。
  stats_warning_cb_t stats_warning_cb;

  // 独立发送守护进程报告，不受 PG 统计在途标志限制。
  void _send_report();
};

inline std::ostream& operator<<(std::ostream& out, const Client& client) {
  client.print(out);
  return out;
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::mgr::Client> : fmt::ostream_formatter {};
#endif
