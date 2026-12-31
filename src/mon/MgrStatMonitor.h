// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "PaxosService.h"
#include "mon/PGMap.h"
#include "mgr/ServiceMap.h"

// 订阅对象由监视器会话表持有，发送一次后可能被移除。
struct Subscription;

 // 将管理进程上报的统计摘要和服务映射作为独立的 Paxos 服务复制。
 class MgrStatMonitor : public PaxosService, 
                        public md_config_obs_t {
  // live version
  // 刷新时取已提交版本，编码提案时先递增，不能充当服务映射的订阅游标。
  version_t version = 0;
  // 查询使用的放置组汇总，按池和状态等维度组织。
  PGMapDigest digest;
  // 已加载的服务注册表，独立的 epoch 决定是否推送。
  ServiceMap service_map;
  // 最近载入的进度事件按事件标识索引。
  std::map<std::string,ProgressEvent> progress_events;
  // 按池编号保存从已提交记录解出的可用性统计。
  std::map<uint64_t, PoolAvailability> pool_availability;

  // pending commit
  // 本轮报告替换的放置组摘要，初值取自当前摘要。
  PGMapDigest pending_digest;
  // 报告携带的健康检查由基类另写入健康状态键。
  health_check_map_t pending_health_checks;
  // 待提交的整组进度事件，空集合也能覆盖旧事件。
  std::map<std::string,ProgressEvent> pending_progress_events;
  // 保留已编码的服务映射，报告省略此项时仍能写出完整记录。
  ceph::buffer::list pending_service_map_bl;
  // 领导者逐次累计的池统计，可领先于已提交副本。
  std::map<uint64_t, PoolAvailability> pending_pool_availability;
  // committed version that pending_pool_availability is based on
  // 记录累计结果对应的版本，含在途提案，选举时归零。
  version_t pending_pool_availability_version = 0;

public:
  // 构造时注册配置观察者以接收可用性参数变化。
  MgrStatMonitor(Monitor &mn, Paxos &p, const std::string& service_name);
  // 析构时注销观察者，结束配置回调的生命周期。
  ~MgrStatMonitor() override;

  // 串行化配置回调、池统计清零、累计和编码对待提交统计的访问。
  ceph::mutex lock = ceph::make_mutex("MgrStatMonitor::lock");

  // 配置监听已在构造时启动，无需另行初始化。
  void init() override {}
  // 此服务没有需要在关闭钩子中撤销的周期任务。
  void on_shutdown() override {}

  // 建立首版服务映射供第一次统计提案使用。
  void create_initial() override;
  // 恢复统计快照，检查订阅并按条件更新下一轮累计值。
  void update_from_paxos(bool *need_bootstrap) override;
  // 从已加载状态预填报告可能省略的内容。
  void create_pending() override;
  // 将统计快照和版本指针写入同一事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // 仅保留最近一段历史供版本裁剪使用。
  version_t get_trim_to() const override;

  // 由已载入的放置组摘要判断快照集合转换是否确定完成。
  bool definitely_converted_snapsets() const {
    return digest.definitely_converted_snapsets();
  }

  // 统计查询就地答复，合格的报告继续走写路径。
  bool preprocess_query(MonOpRequestRef op) override;
  // 领导者只从管理报告提取待提交统计。
  bool prepare_update(MonOpRequestRef op) override;

  // 各版本自带完整统计记录，无需另编码快照。
  void encode_full(MonitorDBStore::TransactionRef t) override { }

  // 对非零发送者编号核验当前主实例身份。
  bool preprocess_report(MonOpRequestRef op);
  // 解出报告摘要并接收随报文附带的服务映射和进度。
  bool prepare_report(MonOpRequestRef op);

  // 按请求中的池名返回能从当前摘要查到的统计。
  bool preprocess_getpoolstats(MonOpRequestRef op);
  // 使用当前 OSD 映射和摘要计算集群或指定池的容量。
  bool preprocess_statfs(MonOpRequestRef op);

  // 按当前不可用放置组集合累计各池的可用和中断时间。
  void calc_pool_availability();
  // 关闭时暂停累计，重新开启时重置计时起点。
  bool enable_availability_tracking = g_conf().get_val<bool>("enable_availability_tracking"); ///< tracking availability score feature 
  // 两次统计更新之间至少相隔的秒数。
  double pool_availability_update_interval = g_conf().get_val<double>("pool_availability_update_interval");
  // 最近一次完成累计的墙钟时刻，初值取对象创建时间。
  utime_t pool_availability_last_updated = ceph_clock_now(); 

  // 只重置指定池的待提交统计，不主动发起提案。
  void clear_pool_availability(int64_t poolid);
  // 检查时间间隔是否满足，开关由实际计算阶段复查。
  bool should_calc_pool_availability();

  // 注册或刷新时按服务映射版本决定是否发送。
  void check_sub(Subscription *sub);
  // 遍历服务映射订阅并允许当前订阅在发送后删除。
  void check_subs();
  // 此处仅有声明，管理摘要订阅由 MgrMonitor 负责发送。
  void send_digests();

  // 服务激活时用当前摘要刷新监视器计数。
  void on_active() override;
  // 选举后使旧的待提交版本标记失效。
  void on_restart() override;
  // 池统计由提交刷新路径驱动，周期钩子为空。
  void tick() override;

  // 按 OSD 编号查出摘要中最近的统计序列号。
  uint64_t get_last_osd_stat_seq(int osd) {
    return digest.get_last_osd_stat_seq(osd);
  }

  void update_logger();

  // 返回已载入的服务注册表，调用者不接触待写缓冲区。
  const ServiceMap& get_service_map() const {
    return service_map;
  }

  // 读取最近恢复的事件集合，后续报告可能整组替换它。
  const std::map<std::string,ProgressEvent>& get_progress_events() {
    return progress_events;
  }

  // pg stat access
  // 借用池统计条目，摘要尚未包含该池时返回空指针。
  const pool_stat_t* get_pool_stat(int64_t poolid) const {
    auto i = digest.pg_pool_sum.find(poolid);
    // 命中时直接引用摘要内的条目，避免复制整份统计。
    if (i != digest.pg_pool_sum.end()) {
      return &i->second;
    }
    return nullptr;
  }

  // 提供监视器其他服务使用的当前放置组摘要。
  const PGMapDigest& get_digest() {
    return digest;
  }

  // 只暴露已加载的池统计，未提交的累计值仍由内部维护。
  const std::map<uint64_t, PoolAvailability>& get_pool_availability() {
    return pool_availability;
  }

  // 可选池编号限制容量统计范围，缺省时使用集群口径。
  ceph_statfs get_statfs(OSDMap& osdmap,
			 std::optional<int64_t> data_pool) const {
    return digest.get_statfs(osdmap, data_pool);
  }

  void print_summary(ceph::Formatter *f, std::ostream *out) const {
    digest.print_summary(f, out);
  }
  void dump_info(ceph::Formatter *f) const {
    digest.dump(f);
    f->dump_object("servicemap", get_service_map());
    f->dump_unsigned("mgrstat_first_committed", get_first_committed());
    f->dump_unsigned("mgrstat_last_committed", get_last_committed());
  }
  void dump_cluster_stats(std::stringstream *ss,
			  ceph::Formatter *f,
			  bool verbose) const {
    digest.dump_cluster_stats(ss, f, verbose);
  }
  void dump_pool_stats(const OSDMap& osdm, std::stringstream *ss, ceph::Formatter *f,
		       bool verbose) const {
    digest.dump_pool_stats_full(osdm, ss, f, verbose);
  }

  // config observer 
  // 限定观察范围为跟踪开关和更新间隔。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 仅更新发生变化的配置项，并在恢复跟踪时跳过停用期。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;
};
