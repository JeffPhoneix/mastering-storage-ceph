// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MgrStatMonitor.h"
#include "mon/OSDMonitor.h"
#include "mon/MgrMonitor.h"
#include "mon/Monitor.h"
#include "mon/MonMap.h"
#include "mon/PGMap.h"
#include "messages/MGetPoolStats.h"
#include "messages/MGetPoolStatsReply.h"
#include "messages/MMonMgrReport.h"
#include "messages/MStatfs.h"
#include "messages/MStatfsReply.h"
#include "messages/MServiceMap.h"

#include "common/debug.h"
#include "include/ceph_assert.h"	// re-clobber assert

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon)

using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::ErasureCodeInterfaceRef;
using ceph::ErasureCodeProfile;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;

static ostream& _prefix(std::ostream *_dout, Monitor &mon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").mgrstat ";
}

// 将统计服务接入共享 Paxos，并监听运行时的可用性配置。
MgrStatMonitor::MgrStatMonitor(Monitor &mn, Paxos &p, const string& service_name)
  : PaxosService(mn, p, service_name)
{
    // 对象构造后即可接收跟踪开关和采样间隔的变更。
    g_conf().add_observer(this);
}

// 在成员销毁前解除全局配置对象对本实例的引用。
MgrStatMonitor::~MgrStatMonitor() 
{
  g_conf().remove_observer(this);
}

// 只订阅会影响池统计累计方式的两个配置键。
std::vector<std::string> MgrStatMonitor::get_tracked_keys() const noexcept
{
  return {
    "enable_availability_tracking",
    "pool_availability_update_interval",
  };
}

// 在配置回调中分别应用跟踪开关和采样间隔的变化。
void MgrStatMonitor::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string>& changed)
{
  // 只有开关变化才需要比较新旧跟踪状态。
  if (changed.count("enable_availability_tracking")) {
    // 与统计累计共用锁，防止计算途中只重置了部分池的时间戳。
    std::scoped_lock l(lock);
    // 保存当前开关以识别从停用到启用的转换。
    bool oldval = enable_availability_tracking;
    bool newval = g_conf().get_val<bool>("enable_availability_tracking");
    dout(10) << __func__ << " enable_availability_tracking config option is changed from " 
             << oldval << " to " << newval
             << dendl;

    // if fetaure is toggled from off to on, 
    // reset last_uptime and last_downtime across all pools
    // 仅在重新开启时跳过停用期，已累计的时长和故障次数继续保留。
    if (newval > oldval) {
      // 所有待提交的池共用同一个恢复时刻。
      utime_t now = ceph_clock_now(); 
      // 同时重置两种状态的计时基准，以覆盖恢复后的任意状态转换。
      for (const auto& i : pending_pool_availability) {
        const auto& poolid = i.first;
        pending_pool_availability[poolid].last_downtime = now;
        pending_pool_availability[poolid].last_uptime = now;
      }
      dout(20) << __func__ << " reset last_uptime and last_downtime to " 
               << now << dendl;
    }
    // 在锁内完成时间戳调整后再更新跟踪开关。
    enable_availability_tracking = newval;
  }

  // 两个键可在同一轮变化，调整间隔无需切换开关。
  if (changed.count("pool_availability_update_interval")) {
      // 与到期判断互斥，离开此分支时释放锁。
      std::scoped_lock l(lock);
      dout(10) << __func__ << " pool_availability_update_interval config changed from " 
             << pool_availability_update_interval << " to " 
             << g_conf().get_val<double>("pool_availability_update_interval")
             << dendl;
      
      // 新间隔以秒为单位，下次判断仍沿用上次完成时间。
      pool_availability_update_interval = g_conf().get_val<double>("pool_availability_update_interval"); 
  }
}

// 为第一次统计提交准备一个有版本号的空服务映射。
void MgrStatMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
  // 统计版本由编码阶段递增，服务映射先独立起步于第一版。
  version = 0;
  service_map.epoch = 1;
  service_map.modified = ceph_clock_now();
  // 清除预填内容，避免把两个映射串接到同一字段。
  pending_service_map_bl.clear();
  // 初始映射按完整特性集编码，后续提案可沿用已加载的映射。
  encode(service_map, pending_service_map_bl, CEPH_FEATURES_ALL);
}

// 应 OSD 监视器的清零请求重置单个池的待提交记录。
void MgrStatMonitor::clear_pool_availability(int64_t poolid)
{
  dout(20) << __func__ << dendl;
  // 与累计和快照编码互斥，查找至替换期间条目不能被删除。
  std::scoped_lock l(lock);
  auto pool_itr = pending_pool_availability.find(poolid);
  // 找到时保留池编号，以新记录重置计数和计时起点。
  if (pool_itr != pending_pool_availability.end()) {
    pool_itr->second = PoolAvailability();
  } else {
    dout(1) << "failed to clear a non-existing pool: " << poolid << dendl;
    // 未跟踪的池不因清零请求而创建，返回时自动解锁。
    return; 
  };
  dout(20) << __func__ << " cleared availability score for pool: " << poolid << dendl;
}

// 比较墙钟经过的时间和配置的最小更新间隔。
bool MgrStatMonitor::should_calc_pool_availability() 
{
  dout(20) << __func__ << dendl;
  // 在同一临界区读取最近累计时刻和秒数阈值。
  std::scoped_lock l(lock); 

  utime_t now = ceph_clock_now();
  // 恰好达到间隔即可计算，此处不预先推进时间戳。
  if ((now  - pool_availability_last_updated) >= pool_availability_update_interval) {
    return true; 
  }
  return false; 
}

// 根据已加载的摘要和当前池清单结算本轮时间。
void MgrStatMonitor::calc_pool_availability()
{
  dout(20) << __func__ << dendl;
  // 整轮持锁，避免清零或提案编码插入池清单调整与累计之间。
  std::scoped_lock l(lock);

  // if feature is disabled by user, do not update the uptime 
  // and downtime, exit early
  // 停用时连上次完成时刻也保持不变，早退自动释放锁。
  if (!enable_availability_tracking) {
    dout(20) << __func__ << " tracking availability score is disabled" << dendl;
    return;
  }

  // Add new pools from digest
  // 摘要中没有不可用放置组的池也可能有一个空集合条目。
  for ([[maybe_unused]] const auto& [poolid, _] : digest.pool_pg_unavailable_map) {
    // 仅为首次出现的池创建默认可用记录，已有池继续累计。
    if (!pending_pool_availability.contains(poolid)) {
      pending_pool_availability.emplace(poolid, PoolAvailability{});
      dout(20) << fmt::format("{}: Adding pool: {}",
                              __func__, poolid) << dendl;
    }
  }

  // Remove unavailable pools
  // A pool is removed if it meets either of the following criteria:
  // 1. It is not present in the digest's pool_pg_unavailable_map.
  // 2. It is not present in the osdmap (checked via mon.osdmon()->osdmap).
  // 在更新名称和状态前剔除失去统计依据的池。
  std::erase_if(pending_pool_availability, [&](const auto& kv) {
    const auto& poolid = kv.first;

    // 摘要缺项时无法判断可用性，不能按空集合计为可用。
    if (!digest.pool_pg_unavailable_map.contains(poolid)) {
      dout(20) << fmt::format("{}: Deleting pool (not in digest): {}",
                              __func__, poolid) << dendl;
      return true;
    }
    // 摘要可能落后于删池操作，再由当前 OSD 映射确认池仍存在。
    if (!mon.osdmon()->osdmap.have_pg_pool(poolid)) {
      dout(20) << fmt::format("{}: Deleting pool (not in osdmap): {}",
                              __func__, poolid) << dendl;
      return true;
    }
    // 两边都存在才保留历史累计值。
    return false;
  });

  // Update pool availability
  // 以同一采样时刻结算所有保留下来的池。
  utime_t now(ceph_clock_now());
  for (auto& [poolid, avail] : pending_pool_availability) {
    // 按编号重新取名，使重命名不打断历史统计。
    avail.pool_name = mon.osdmon()->osdmap.get_pool_name(poolid);

    auto it = digest.pool_pg_unavailable_map.find(poolid);
    // 只有条目存在且不可用放置组集合为空才判为可用。
    const bool currently_avail = (it != digest.pool_pg_unavailable_map.end()) &&
                                 it->second.empty();

    // 先按上轮状态选择计时起点，再根据本轮状态决定如何结算。
    if (avail.is_avail) {
      // 从可用转为中断时只计一次故障，连续中断不会重复计数。
      if (!currently_avail) {            // Available → Unavailable
        dout(20) << fmt::format("{}: Pool {} status: Available to Unavailable",
                              __func__, poolid) << dendl;
        avail.is_avail        = false;
        ++avail.num_failures;
        // 以本轮为中断起点，把此前一段计入可用时间。
        avail.last_downtime   = now;
        avail.uptime         += now - avail.last_uptime;
      } else {
        // Available to Available
        dout(20) << fmt::format("{}: Pool {} status: Available to Available",
                              __func__, poolid) << dendl;
        // 连续可用时只累加上轮以来的秒数，随后前移起点。
        avail.uptime         += now - avail.last_uptime;
        avail.last_uptime     = now;
      }
    } else {                             // Unavailable
      // 恢复时切回可用状态并重新设定可用计时起点。
      if (currently_avail) {             // Unavailable to Available
        dout(20) << fmt::format("{}: Pool {} status: Unavailable to Available",
                              __func__, poolid) << dendl;
        avail.is_avail        = true;
        avail.last_uptime     = now;
        // 此处把距上次中断采样的间隔加到可用时长中。
        avail.uptime         += now - avail.last_downtime;
      } else {                           // Unavailable to Unavailable
        dout(20) << fmt::format("{}: Pool {} status: Unavailable to Unavailable",
                              __func__, poolid) << dendl;
        // 连续中断才在这里累计停机时长，并前移中断计时起点。
        avail.downtime       += now - avail.last_downtime;
        avail.last_downtime   = now;
      }
    }

  }
  // 全部池结算完再推进本机采样时间，结果留待后续提案编码。
  pool_availability_last_updated = now; 
}

// 从最近提交的统计记录恢复各字段，再判断是否继续累计。
void MgrStatMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 刷新可能由其他服务的提交触发，重新读取本服务的版本指针。
  version = get_last_committed();
  dout(10) << " " << version << dendl;
  bufferlist bl;
  // 按统计版本取完整记录，零版本跳过解码。
  get_version(version, bl);
  if (version) {
    // 非零版本必须有对应内容，空记录会触发断言。
    ceph_assert(bl.length());
    try {
      auto p = bl.cbegin();
      // 与编码顺序一致，先恢复放置组摘要，再读取服务映射。
      decode(digest, p);
      decode(service_map, p);
      // 旧记录可能在服务映射处结束，有尾部数据才读取进度事件。
      if (!p.end()) {
	decode(progress_events, p);
      }
      // 池可用性是更晚追加的字段，独立检查剩余内容。
      if (!p.end()) {
        decode(pool_availability, p);
      }
      dout(10) << __func__ << " v" << version
	       << " service_map e" << service_map.epoch
	       << " " << progress_events.size() << " progress events"
         << " " << pool_availability.size() << " pools availability tracked"
	       << dendl;
    }
    // 解码异常仅记录错误，已解出的字段不会回滚，仍会继续刷新。
    catch (ceph::buffer::error& e) {
      derr << "failed to decode mgrstat state; luminous dev version? "
	   << e.what() << dendl;
    }
  }
  // 按服务映射自身的版本检查订阅，即使本次仅更新了统计。
  check_subs();
  // 用刚加载的摘要更新监视器的集群计数。
  update_logger();
  // 通知 OSD 监视器用新摘要复查拉伸集群能否结束恢复。
  mon.osdmon()->notify_new_pg_digest();

  {
    // pending_pool_availability holds results that are not committed yet.
    // This refresh can come from a commit of any service, also while our
    // own proposal (pending_pool_availability_version == version + 1) is
    // in flight. Reload it from the committed state only if it is older
    // than the last committed version (e.g. a peon, or a new leader after
    // an election, where on_restart() sets the version to 0).
    // 复制累计值和版本时持锁，避免与配置回调重置计时起点交错。
    std::scoped_lock l(lock);
    // 跟随者总是对齐提交值，领导者仅在本地记录落后时覆盖它。
    if (!mon.is_leader() || pending_pool_availability_version < version) {
      pending_pool_availability = pool_availability;
      // 同步标记所用的基线，避免同版本刷新冲掉尚未提交的累计值。
      pending_pool_availability_version = version;
    }
  }

  // only calculate pool_availability within leader mon
  // and if configured interval has elapsed
  // 先释放复制阶段的锁，再分别进入带锁的到期检查和实际计算。
  if (mon.is_leader() && should_calc_pool_availability()) {
      // 仅由领导者累计，计算时再次检查跟踪开关。
      calc_pool_availability();
  }
}

void MgrStatMonitor::update_logger()
{
  dout(20) << __func__ << dendl;

  mon.cluster_logger->set(l_cluster_osd_bytes, digest.osd_sum.statfs.total);
  mon.cluster_logger->set(l_cluster_osd_bytes_used,
                           digest.osd_sum.statfs.get_used_raw());
  mon.cluster_logger->set(l_cluster_osd_bytes_avail,
                           digest.osd_sum.statfs.available);

  mon.cluster_logger->set(l_cluster_num_pool, digest.pg_pool_sum.size());
  uint64_t num_pg = 0;
  for (auto i : digest.num_pg_by_pool) {
    num_pg += i.second;
  }
  mon.cluster_logger->set(l_cluster_num_pg, num_pg);

  unsigned active = 0, active_clean = 0, peering = 0;
  for (auto p = digest.num_pg_by_state.begin();
       p != digest.num_pg_by_state.end();
       ++p) {
    if (p->first & PG_STATE_ACTIVE) {
      active += p->second;
      if (p->first & PG_STATE_CLEAN)
	active_clean += p->second;
    }
    if (p->first & PG_STATE_PEERING)
      peering += p->second;
  }
  mon.cluster_logger->set(l_cluster_num_pg_active_clean, active_clean);
  mon.cluster_logger->set(l_cluster_num_pg_active, active);
  mon.cluster_logger->set(l_cluster_num_pg_peering, peering);

  mon.cluster_logger->set(l_cluster_num_object, digest.pg_sum.stats.sum.num_objects);
  mon.cluster_logger->set(l_cluster_num_object_degraded, digest.pg_sum.stats.sum.num_objects_degraded);
  mon.cluster_logger->set(l_cluster_num_object_misplaced, digest.pg_sum.stats.sum.num_objects_misplaced);
  mon.cluster_logger->set(l_cluster_num_object_unfound, digest.pg_sum.stats.sum.num_objects_unfound);
  mon.cluster_logger->set(l_cluster_num_bytes, digest.pg_sum.stats.sum.num_bytes);

}

// 选举会使上一任领导者基于未提交提案的版本标记失效。
void MgrStatMonitor::on_restart()
{
  // called on every election: the pending state may be based on a
  // proposal that did not commit, so reload it on the next refresh
  // 置零让下次非零提交刷新能够重新装入累计基线。
  pending_pool_availability_version = 0;
}

// 为下一份报告准备可直接沿用的摘要和服务映射。
void MgrStatMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  // 以当前摘要为起点，收到报告时再用其中的数据覆盖。
  pending_digest = digest;
  // 重新编码前清空旧字节，报告没有携带新映射时沿用这份内容。
  pending_service_map_bl.clear();
  // 按当前仲裁组共有的连接特性编码映射。
  encode(service_map, pending_service_map_bl, mon.get_quorum_con_features());
}

// 将一份完整统计快照和最新版本指针排入同一事务。
void MgrStatMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  // 先分配本次提案版本，提交结果仍由后续刷新确认。
  ++version;
  dout(10) << " " << version << dendl;
  bufferlist bl;
  // 摘要位于记录开头，采用仲裁组共同支持的格式。
  encode(pending_digest, bl, mon.get_quorum_con_features());
  {
    // 交给基类另存健康检查，避免混入统计快照的解码顺序。
    auto& m = get_health_checks_pending_writeable();
    m = pending_health_checks;
  }
  // 即使报告未更新服务映射，也必须有预填的有效编码。
  ceph_assert(pending_service_map_bl.length());
  // 映射已序列化，直接拼接以免额外写入缓冲区长度。
  bl.append(pending_service_map_bl);
  // 进度事件整组跟在映射后，允许空集合清除旧事件。
  encode(pending_progress_events, bl);
  {
    // 持锁编码同一批池记录并标记版本，防止清零插入两步之间。
    std::scoped_lock l(lock);
    encode(pending_pool_availability, bl);
    // 记录在途版本，其他服务引起的刷新不能用旧值覆盖它。
    pending_pool_availability_version = version;
  }
  // 版本数据与指向它的提交标记一同交由 Paxos 处理。
  put_version(t, version, bl);
  put_last_committed(t, version);
}

// 每版可独立恢复，版本超过五时才给出非零裁剪边界。
version_t MgrStatMonitor::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  if (version > 5) {
    return version - 5;
  }
  return 0;
}

// 服务激活时让集群计数反映当前载入的摘要。
void MgrStatMonitor::on_active()
{
  update_logger();
}

// 周期回调不发起采样，更新间隔在提交刷新时检查。
void MgrStatMonitor::tick()
{
}

// 将容量和池查询留在本地，把符合条件的报告交给写路径。
bool MgrStatMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case CEPH_MSG_STATFS:
    // 从现有摘要计算容量，不产生新统计版本。
    return preprocess_statfs(op);
  case MSG_MON_MGR_REPORT:
    // 先检查报告来源，过期主实例的报告在此终止。
    return preprocess_report(op);
  case MSG_GETPOOLSTATS:
    // 按请求列出的池名读取当前统计。
    return preprocess_getpoolstats(op);
  default:
    // 未识别的消息标记为无需回复并终止分派。
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
}

// 可写的领导者将通过预检查的报告合入候选状态。
bool MgrStatMonitor::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MON_MGR_REPORT:
    // 报告准备结果决定框架是否继续调度提案。
    return prepare_report(op);
  default:
    // 非预期类型不发送答复，此分支仍向框架返回真。
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
}

// 用已提交的管理映射筛除已失去主身份的报告发送者。
bool MgrStatMonitor::preprocess_report(MonOpRequestRef op)
{
  auto m = op->get_req<MMonMgrReport>();
  // 报告没有单独的成功应答，拒绝时也不回包。
  mon.no_reply(op);
  // 只有携带非零编号才比对当前主实例，零编号绕过这项检查。
  if (m->gid &&
      m->gid != mon.mgrmon()->get_map().get_active_gid()) {
    dout(10) << "ignoring report from non-active mgr " << m->gid
	     << dendl;
    return true;
  }
  // 返回假让框架转发给领导者或等待本服务可写。
  return false;
}

// 从报告的数据区和附带字段分别提取本次提案内容。
bool MgrStatMonitor::prepare_report(MonOpRequestRef op)
{
  auto m = op->get_req<MMonMgrReport>();
  // 数据区保存放置组摘要，服务映射使用独立缓冲区。
  bufferlist bl = m->get_data();
  auto p = bl.cbegin();
  // 按报告内容替换候选摘要，健康检查也随本次报告更新。
  decode(pending_digest, p);
  pending_health_checks = m->health_checks;
  // 只有发送方附带新映射才替换原有编码，空缓冲区表示沿用。
  if (m->service_map_bl.length()) {
    pending_service_map_bl.swap(m->service_map_bl);
  }
  // 进度事件无条件交换，旧集合随消息释放。
  pending_progress_events.swap(m->progress_events);
  dout(10) << __func__ << " " << pending_digest << ", "
	   << pending_health_checks.checks.size() << " health checks, "
	   << progress_events.size() << " progress events" << dendl;
  dout(20) << "pending_digest:\n";
  JSONFormatter jf(true);
  jf.open_object_section("pending_digest");
  pending_digest.dump(&jf);
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
  dout(20) << "health checks:\n";
  JSONFormatter jf(true);
  jf.open_object_section("health_checks");
  pending_health_checks.dump(&jf);
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
  dout(20) << "progress events:\n";
  JSONFormatter jf(true);
  jf.open_object_section("progress_events");
  for (auto& i : pending_progress_events) {
    jf.dump_object(i.first.c_str(), i.second);
  }
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
  dout(20) << "pool_availability:\n";
  JSONFormatter jf(true);
  jf.open_object_section("pool_availability");
  std::scoped_lock l(lock);
  for (auto& i : pending_pool_availability) {
    jf.dump_object(std::to_string(i.first), i.second);
  }
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
  // 允许服务框架安排提案，此时订阅者尚未看到新版本。
  return true;
}

// 校验会话和集群后，按请求名称收集可查到的池统计。
bool MgrStatMonitor::preprocess_getpoolstats(MonOpRequestRef op)
{
  op->mark_pgmon_event(__func__);
  auto m = op->get_req<MGetPoolStats>();
  auto session = op->get_session();
  // 缺少会话时无法核验权限，结束处理且不发送统计。
  if (!session)
    return true;
  // 读取池统计要求会话拥有 pg 服务读权限。
  if (!session->is_capable("pg", MON_CAP_R)) {
    dout(0) << "MGetPoolStats received from entity with insufficient caps "
            << session->caps << dendl;
    return true;
  }
  // 集群标识不匹配时丢弃请求，避免返回其他集群的数据。
  if (m->fsid != mon.monmap->fsid) {
    dout(0) << __func__ << " on fsid "
	    << m->fsid << " != " << mon.monmap->fsid << dendl;
    return true;
  }
  // 回复使用统计服务的提交版本和原请求事务号。
  epoch_t ver = get_last_committed();
  auto reply = new MGetPoolStatsReply(m->fsid, m->get_tid(), ver);
  // 告知调用方摘要是否使用按池统计的口径。
  reply->per_pool = digest.use_per_pool_stats();
  // 逐个解析请求池名，单个池缺失不影响其他结果。
  for (const auto& pool_name : m->pools) {
    // 先在当前 OSD 映射中将名称解析为池编号。
    const auto pool_id = mon.osdmon()->osdmap.lookup_pg_pool_name(pool_name);
    // 已删除或不存在的池直接跳过。
    if (pool_id == -ENOENT)
      continue;
    // 新池可能已在映射中出现但尚未进入统计摘要。
    auto pool_stat = get_pool_stat(pool_id);
    // 摘要缺项时省略该池，避免用零值冒充实测统计。
    if (!pool_stat)
      continue;
    // 将命中的记录复制到按原请求名称索引的回复中。
    reply->pool_stats[pool_name] = *pool_stat;
  }
  // 一次发送全部命中项，允许结果为空。
  mon.send_reply(op, reply);
  return true;
}

// 在本地用已加载的统计和当前池布局答复容量请求。
bool MgrStatMonitor::preprocess_statfs(MonOpRequestRef op)
{
  op->mark_pgmon_event(__func__);
  auto statfs = op->get_req<MStatfs>();
  auto session = op->get_session();

  // 没有会话就无法确定读取权限，直接结束请求。
  if (!session)
    return true;
  // 容量查询与池统计共用 pg 读权限要求。
  if (!session->is_capable("pg", MON_CAP_R)) {
    dout(0) << "MStatfs received from entity with insufficient privileges "
            << session->caps << dendl;
    return true;
  }
  // 忽略发给其他集群的请求，不返回本集群容量。
  if (statfs->fsid != mon.monmap->fsid) {
    dout(0) << __func__ << " on fsid " << statfs->fsid
            << " != " << mon.monmap->fsid << dendl;
    return true;
  }
  // 未指定数据池时按整个集群计算。
  const auto& pool = statfs->data_pool;
  // 指定池已被删除时无法在回复中表达错误，因而不回包。
  if (pool && !mon.osdmon()->osdmap.have_pg_pool(*pool)) {
    // There's no error field for MStatfsReply so just ignore the request.
    // This is known to happen when a client is still accessing a removed fs.
    dout(1) << __func__ << " on removed pool " << *pool << dendl;
    return true;
  }
  dout(10) << __func__ << " " << *statfs
           << " from " << statfs->get_orig_source() << dendl;
  // 将查询结果关联到统计提交版本和请求事务号。
  epoch_t ver = get_last_committed();
  auto reply = new MStatfsReply(statfs->fsid, statfs->get_tid(), ver);
  // 结合 OSD 映射中的池配置换算摘要中的容量数据。
  reply->h.st = get_statfs(mon.osdmon()->osdmap, pool);
  // 查询结果直接发回会话，无需等待新报告。
  mon.send_reply(op, reply);
  return true;
}

// 根据订阅者要求的最低版本推送当前完整服务映射。
void MgrStatMonitor::check_sub(Subscription *sub)
{
  dout(10) << __func__
	   << " next " << sub->next
	   << " vs service_map.epoch " << service_map.epoch << dendl;
  // 统计版本递增不一定带来新映射，比较时只用服务映射的 epoch。
  if (sub->next <= service_map.epoch) {
    // 满足游标后封装最新快照，无需逐版重放。
    auto m = new MServiceMap(service_map);
    // 将消息交给连接后即处理订阅，不等待对端确认。
    sub->session->con->send_message(m);
    // 一次性订阅发送后从会话表移除。
    if (sub->onetime) {
      // 由监视器在会话表锁内执行删除，返回后不再访问该订阅。
      mon.with_session_map([sub](MonSessionMap& session_map) {
	  session_map.remove_sub(sub);
	});
    } else {
      // 持续订阅从所发版本的下一版开始等待。
      sub->next = service_map.epoch + 1;
    }
  }
}

// 对所有服务映射订阅检查本轮刷新是否满足游标。
void MgrStatMonitor::check_subs()
{
  dout(10) << __func__ << dendl;
  // 尚无有效映射时不进行批量推送。
  if (!service_map.epoch) {
    return;
  }
  // 只查服务注册表的订阅队列，缺少类型键时直接退出。
  auto subs = mon.session_map.subs.find("servicemap");
  if (subs == mon.session_map.subs.end()) {
    return;
  }
  auto p = subs->second->begin();
  // 每次检查前先移到下一项，当前一次性订阅可能被删除。
  while (!p.end()) {
    auto sub = *p;
    ++p;
    // 由单项检查决定发送、删除或推进游标。
    check_sub(sub);
  }
}
