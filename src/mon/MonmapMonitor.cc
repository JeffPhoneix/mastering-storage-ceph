// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "MonmapMonitor.h"
#include "Monitor.h"
#include "OSDMonitor.h"
#include "Paxos.h"
#include "messages/MMonCommand.h"
#include "messages/MMonJoin.h"

#include "common/ceph_argparse.h"
#include "common/debug.h"
#include "common/errno.h"
#include <sstream>
#include "common/config.h"
#include "common/cmdparse.h"
#include "crush/CrushWrapper.h"

#include "include/ceph_assert.h"
#include "include/stringify.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon)
using namespace TOPNSPC::common;

using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, Monitor &mon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").monmap v" << mon.monmap->epoch << " ";
}

// 领导者首次激活且服务提交版本为零时，用启动图建立首个可复制版本。
void MonmapMonitor::create_initial()
{
  dout(10) << __func__ << " using current monmap" << dendl;
  // 继承启动时发现的成员和集群标识，服务版本固定从一开始。
  pending_map = *mon.monmap;
  pending_map.epoch = 1;

  if (g_conf()->mon_debug_no_initial_persistent_features) {
    derr << __func__ << " mon_debug_no_initial_persistent_features=true"
	 << dendl;
  } else {
    // initialize with default persistent features for new clusters
    // 新集群默认记录本版本的持久特性和最低发行版。
    pending_map.persistent_features = ceph::features::mon::get_persistent();
    pending_map.min_mon_release = ceph_release();
  }
}

// 基类刷新服务版本后，把已提交的完整成员图安装到 Monitor。
void MonmapMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 这里读取的是 monmap 服务版本，与选举轮次和共享 Paxos 日志版本分别计数。
  version_t version = get_last_committed();
  // 当前图可能已由其他路径更新，只允许向较新的版本推进。
  if (version <= mon.monmap->get_epoch())
    return;

  dout(10) << __func__ << " version " << version
	   << ", my v " << mon.monmap->epoch << dendl;
  
  // 需要重新评估成员和选举状态时仅置位，由 Paxos 在各服务刷新后执行引导。
  if (need_bootstrap && version != mon.monmap->get_epoch()) {
    dout(10) << " signaling that we need a bootstrap" << dendl;
    *need_bootstrap = true;
  }

  // read and decode
  // 读取接口要求空缓冲区，先丢弃上一次完整图的编码。
  monmap_bl.clear();
  // 用已提交版本定位图内容，缺失或空值都违反提交标记与数据同批写入的约定。
  int ret = get_version(version, monmap_bl);
  ceph_assert(ret == 0);
  ceph_assert(monmap_bl.length());

  dout(10) << __func__ << " got " << version << dendl;
  // 直接替换 Monitor 持有的视图，后续订阅检查才能看到新版本。
  mon.monmap->decode(monmap_bl);

  // 已有正式版本后，首次建库留下的种子图便可删除。
  if (mon.store->exists("mkfs", "monmap")) {
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // 将种子键的删除放入独立的本地事务。
    t->erase("mkfs", "monmap");
    // 同步清理本机启动数据，无需再为此发起提案。
    mon.store->apply_transaction(t);
  }

  // 用刚安装的版本检查已到期的订阅。
  check_subs();

  // make sure we've recorded min_mon_release
  string val;
  // 库外标记缺失、为空或与本机发行版不同时尝试更新。
  if (mon.store->read_meta("min_mon_release", &val) < 0 ||
      val.size() == 0 ||
      atoi(val.c_str()) != (int)ceph_release()) {
    dout(10) << __func__ << " updating min_mon_release meta" << dendl;
    // 此处写的是本机 ceph_release()，写入返回值不影响已安装的图。
    mon.store->write_meta("min_mon_release",
			   stringify(ceph_release()));
  }

  // 允许 Monitor 更新外部状态，并把策略和移除的排名通知选举器。
  mon.notify_new_monmap(true);
}

// 启动时先从已有图建立 Monitor 依赖的状态。
void MonmapMonitor::init()
{
  /* init relevant Monitor state */
  // 禁止改变外部状态并跳过移除排名通知，避免把历史删除再应用一次。
  mon.notify_new_monmap(false, false);
}

// 领导者准备下一次修改时从当前生效的完整图复制草稿。
void MonmapMonitor::create_pending()
{
  pending_map = *mon.monmap;
  // 预留下一服务版本并记录草稿生成时间。
  pending_map.epoch++;
  pending_map.last_changed = ceph_clock_now();
  // 移除记录只描述本轮变更，不能把上轮排名再交给选举器删除。
  pending_map.removed_ranks.clear();
  dout(20) << __func__ << " epoch " << pending_map.epoch
     << dendl;
}

// 将本轮完整图和配套状态放进 PaxosService 提供的事务。
void MonmapMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << __func__ << " epoch " << pending_map.epoch << dendl;

  // 除建库首版外，草稿必须紧接当前图的版本。
  ceph_assert(mon.monmap->epoch + 1 == pending_map.epoch ||
	 pending_map.epoch == 1);  // special case mkfs!
  bufferlist bl;
  // 按本届 quorum 共同支持的连接特性选择编码格式。
  pending_map.encode(bl, mon.get_quorum_con_features());

  // 在服务前缀下以十进制版本为键存放整张图。
  put_version(t, pending_map.epoch, bl);
  // 在同一批次推进服务提交标记，首版还会初始化首个提交版本。
  put_last_committed(t, pending_map.epoch);

  // generate a cluster fingerprint, too?
  // 只有第一版需要随提案创建集群指纹。
  if (pending_map.epoch == 1) {
    // 把指纹交给同一事务，避免提前在本地宣布生效。
    mon.prepare_new_fingerprint(t);
  }

  //health
  // 获取待提交的健康检查集合，基类随后把它编码进同一事务。
  auto& next = get_health_checks_pending_writeable();
  // 依据新成员图重新计算健康状态。
  pending_map.check_health(&next);
}

// 保存等待可写期间的选举结果，唤醒时重新检查是否仍能采用。
class C_ApplyFeatures : public Context {
  // 借用负责本轮提案的服务实例。
  MonmapMonitor *svc;
  // 保存本届 quorum 各成员支持特性的交集。
  mon_feature_t features;
  // 记录参加本轮选举的成员中最低的发行版。
  ceph_release_t min_mon_release;
public:
  // 复制能力信息，等待期间不依赖调用处参数的寿命。
  C_ApplyFeatures(MonmapMonitor *s, const mon_feature_t& f, ceph_release_t mmr) :
    svc(s), features(f), min_mon_release(mmr) { }
  // 根据唤醒结果决定重试还是放弃原 quorum 的能力信息。
  void finish(int r) override {
    // 正常唤醒时重新走可写性和全员在场检查。
    if (r >= 0) {
      svc->apply_mon_features(features, min_mon_release);
    // 重选或取消后丢弃旧结果，留给下一次激活重新协商。
    } else if (r == -EAGAIN || r == -ECANCELED) {
      // discard features if we're no longer on the quorum that
      // established them in the first place.
      return;
    } else {
      // 其他结果不在等待回调约定内，不能继续推进特性。
      ceph_abort_msg("bad C_ApplyFeatures return value");
    }
  }
};

// 把全体成员共同支持的持久能力和发行版下限写入下一版成员图。
void MonmapMonitor::apply_mon_features(const mon_feature_t& features,
				       ceph_release_t min_mon_release)
{
  // 服务正提案或尚无可写草稿时不能直接改图。
  if (!is_writeable()) {
    dout(5) << __func__ << " wait for service to be writeable" << dendl;
    // 交给基类等待队列，当前调用不发起提案。
    wait_for_writeable_ctx(new C_ApplyFeatures(this, features, min_mon_release));
    return;
  }

  // do nothing here unless we have a full quorum
  // 选举期结束时过半支持可胜出，自动提升兼容要求则须等图中全部成员到齐。
  if (mon.get_quorum().size() < mon.monmap->size()) {
    return;
  }

  ceph_assert(is_writeable());
  // 已记录的持久特性必须仍受本届 quorum 支持。
  ceph_assert(features.contains_all(pending_map.persistent_features));
  // we should never hit this because `features` should be the result
  // of the quorum's supported features. But if it happens, die.
  // 协商结果也必须在本机实现的能力范围内。
  ceph_assert(ceph::features::mon::get_supported().contains_all(features));

  // 先筛出可持久化的协商位，再与当前记录求差异。
  mon_feature_t new_features =
    (pending_map.persistent_features ^
     (features & ceph::features::mon::get_persistent()));

  // 特性集合和最低发行版都相同时省去一次提案。
  if (new_features.empty() &&
      pending_map.min_mon_release == min_mon_release) {
    dout(10) << __func__ << " min_mon_release (" << (int)min_mon_release
	     << ") and features (" << features << ") match" << dendl;
    return;
  }

  // 只有位集合有差异时才更新草稿中的特性。
  if (!new_features.empty()) {
    dout(1) << __func__ << " applying new features "
	    << new_features << ", had " << pending_map.persistent_features
	    << ", will have "
	    << (new_features | pending_map.persistent_features)
	    << dendl;
    // 通过按位或保留原有特性，已有要求不会被清除。
    pending_map.persistent_features |= new_features;
  }
  // 只允许提高最低发行版，较低的协商值不会覆盖原值。
  if (min_mon_release > pending_map.min_mon_release) {
    dout(1) << __func__ << " increasing min_mon_release to "
	    << to_integer<int>(min_mon_release) << " (" << min_mon_release
	    << ")" << dendl;
    pending_map.min_mon_release = min_mon_release;
  }

  // 将草稿交给共享 Paxos，实际生效仍需提交后刷新。
  propose_pending();
}

// 选举结束或提案完成后服务可再次激活，此处操作需容忍重复调用。
void MonmapMonitor::on_active()
{
  // 至少有一版已提交图且本机尚未记下加入历史时才写标记。
  if (get_last_committed() >= 1 && !mon.has_ever_joined) {
    // make note of the fact that i was, once, part of the quorum.
    dout(10) << "noting that i was, once, part of an active quorum." << dendl;

    /* This is some form of nasty in-breeding we have between the MonmapMonitor
       and the Monitor itself. We should find a way to get rid of it given our
       new architecture. Until then, stick with it since we are a
       single-threaded process and, truth be told, no one else relies on this
       thing besides us.
     */
    // 加入历史属于本机状态，单独构造本地写批次。
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // 用 Monitor 自身的前缀保存加入标志，区别于复制的成员图。
    t->put(Monitor::MONITOR_NAME, "joined", 1);
    // 先同步写库再更新内存标记，使重启后也能识别曾经加入过的节点。
    mon.store->apply_transaction(t);
    mon.has_ever_joined = true;
  }

  if (mon.is_leader()) {
    mon.clog->debug() << "monmap " << *mon.monmap;
  }

  // 以当届选举汇总的特性交集和最低发行版尝试升级。
  apply_mon_features(mon.get_quorum_mon_features(),
		     mon.quorum_min_mon_release);

  // 由 Monitor 比较本机版本元数据，必要时通知管理器。
  mon.update_pending_metadata();
}

// 在基类已确认可读后分流命令和加入消息，返回真会结束本次分派。
bool MonmapMonitor::preprocess_query(MonOpRequestRef op)
{
  // 从请求中取出服务消息以识别具体协议类型。
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
    // READs
  case MSG_MON_COMMAND:
    try {
      // 先尝试本地处理查询，写命令留给基类检查领导者身份。
      return preprocess_command(op);
    }
    // 参数类型错误直接回复无效参数，避免再转发给领导者。
    catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  case MSG_MON_JOIN:
    // 先过滤无需修改成员图的加入请求。
    return preprocess_join(op);
  default:
    // 服务只接受上述两类消息，其他类型表示路由错误。
    ceph_abort();
    return true;
  }
}

void MonmapMonitor::dump_info(Formatter *f)
{
  f->dump_unsigned("monmap_first_committed", get_first_committed());
  f->dump_unsigned("monmap_last_committed", get_last_committed());
  f->open_object_section("monmap");
  mon.monmap->dump(f);
  f->close_section();
  f->open_array_section("quorum");
  for (set<int>::iterator q = mon.get_quorum().begin(); q != mon.get_quorum().end(); ++q)
    f->dump_int("mon", *q);
  f->close_section();
}

// 解析命令并从稳定视图提供读取结果，未处理的写命令返回假。
bool MonmapMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  // 以负一表示尚未生成本地答复，末尾据此决定是否继续写路径。
  int r = -1;
  bufferlist rdata;
  stringstream ss;

  cmdmap_t cmdmap;
  // JSON 解析失败时带上原因和当前提交版本立即答复。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  // 命令前缀决定由哪个服务和处理阶段接手。
  cmd_getval(cmdmap, "prefix", prefix);

  MonSession *session = op->get_session();
  // 无会话时拒绝请求，不能继续读取或转交其他服务。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", get_last_committed());
    return true;
  }

  // 支持按池管理跨站点模式时，由修改池配置的 OSDMonitor 主导启停。
  if ((prefix == "mon enable_stretch_mode" ||
       prefix == "mon disable_stretch_mode") &&
      mon.osdmon()->num_zones_supported()) {
    // stretch mode follows the pools, which OSDMonitor changes
    // 把原请求交给另一服务重新分派，本服务不再安排提案。
    mon.osdmon()->dispatch(op);
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  if (prefix == "mon stat") {
    if (f) {
      f->open_object_section("monmap");
      mon.monmap->dump_summary(f.get());
      f->dump_string("leader", mon.get_leader_name());
      f->open_array_section("quorum");
      for (auto rank: mon.get_quorum()) {
        std::string name = mon.monmap->get_name(rank);
        f->open_object_section("mon");
        f->dump_int("rank", rank);
        f->dump_string("name", name);
        f->close_section();  // mon
      }
      f->close_section();  // quorum
      f->close_section();  // monmap
      f->flush(ss);
    } else {
      mon.monmap->print_summary(ss);
      ss << ", election epoch " << mon.get_epoch() << ", leader "
         << mon.get_leader() << " " << mon.get_leader_name()
         << ", quorum " << mon.get_quorum()
         << " " << mon.get_quorum_names();
    }

    rdata.append(ss);
    ss.str("");
    r = 0;

  } else if (prefix == "mon getmap" ||
             prefix == "mon dump") {

    epoch_t epoch;
    // 省略版本或指定零时直接使用当前成员图。
    int64_t epochnum = cmd_getval_or<int64_t>(cmdmap, "epoch", 0);
    epoch = epochnum;

    MonMap *p = mon.monmap;
    // 指定非零版本才从本地服务历史读取独立副本。
    if (epoch) {
      bufferlist bl;
      r = get_version(epoch, bl);
      // 找不到指定版本时明确回复缺失，不能退回当前版本。
      if (r == -ENOENT) {
        ss << "there is no map for epoch " << epoch;
        goto reply;
      }
      // 其余读错误或空内容都不符合已存版本的读取约定。
      ceph_assert(r == 0);
      ceph_assert(bl.length() > 0);
      // 在临时对象中解码历史图，避免覆盖当前选举使用的图。
      p = new MonMap;
      p->decode(bl);
    }

    ceph_assert(p);

    if (prefix == "mon getmap") {
      // 按请求连接支持的特性重新编码，兼容与 quorum 能力不同的读者。
      p->encode(rdata, m->get_connection()->get_features());
      r = 0;
      ss << "got monmap epoch " << p->get_epoch();
    } else if (prefix == "mon dump") {
      stringstream ds;
      if (f) {
        f->open_object_section("monmap");
        p->dump(f.get());
        f->open_array_section("quorum");
        for (set<int>::iterator q = mon.get_quorum().begin();
            q != mon.get_quorum().end(); ++q) {
          f->dump_int("mon", *q);
        }
        f->close_section();
        f->close_section();
        f->flush(ds);
        r = 0;
      } else {
        p->print(ds);
        r = 0;
      }
      rdata.append(ds);
      ss << "dumped monmap epoch " << p->get_epoch();
    }
    // 仅释放按版本查询时分配的临时图。
    if (p != mon.monmap) {
       delete p;
       p = nullptr;
    }

  } else if (prefix == "mon feature ls") {
   
    bool list_with_value = false;
    cmd_getval_compat_cephbool(cmdmap, "with_value", list_with_value);

    MonMap *p = mon.monmap;

    // list features
    mon_feature_t supported = ceph::features::mon::get_supported();
    mon_feature_t persistent = ceph::features::mon::get_persistent();
    mon_feature_t required = p->get_required_features();

    stringstream ds;
    auto print_feature = [&](mon_feature_t& m_features, const char* m_str) {
      if (f) {
        if (list_with_value)
          m_features.dump_with_value(f.get(), m_str);
        else
          m_features.dump(f.get(), m_str);
      } else {
        if (list_with_value)
          m_features.print_with_value(ds);
        else
          m_features.print(ds);
      }
    };

    if (f) {
      f->open_object_section("features");

      f->open_object_section("all");
      print_feature(supported, "supported");
      print_feature(persistent, "persistent");
      f->close_section(); // all

      f->open_object_section("monmap");
      print_feature(p->persistent_features, "persistent");
      print_feature(p->optional_features, "optional");
      print_feature(required, "required");
      f->close_section(); // monmap 

      f->close_section(); // features
      f->flush(ds);

    } else {
      ds << "all features" << std::endl
        << "\tsupported: ";
      print_feature(supported, nullptr);
      ds << std::endl
        << "\tpersistent: ";
      print_feature(persistent, nullptr);
      ds << std::endl
        << std::endl;

      ds << "on current monmap (epoch "
         << p->get_epoch() << ")" << std::endl
         << "\tpersistent: ";
      print_feature(p->persistent_features, nullptr);
      ds << std::endl
        // omit optional features in plain-text
        // makes it easier to read, and they're, currently, empty.
	 << "\trequired: ";
      print_feature(required, nullptr);
      ds << std::endl;
    }
    rdata.append(ds);
    r = 0;
  }

reply:
  // 有明确结果时在本阶段答复，包括历史版本不存在等错误。
  if (r != -1) {
    string rs;
    getline(ss, rs);

    // 回复版本取服务最新提交位置，数据本身可以来自历史版本。
    mon.reply_command(op, r, rs, rdata, get_last_committed());
    return true;
  } else
    // 未处理的命令交回基类，由其转发给领导者或等待可写。
    return false;
}


// 领导者取得可写草稿后才进入此处，返回值决定是否需要发起提案。
bool MonmapMonitor::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  dout(7) << __func__ << " " << *m << " from " << m->get_orig_source_inst() << dendl;
  
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 命令路径自行安排即时答复、重试或提交回调。
      return prepare_command(op);
    // 写参数提取失败时立即报错，返回假阻止基类提案。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return false;
    }
  case MSG_MON_JOIN:
    // 加入消息直接修改成员草稿，不创建客户端命令回调。
    return prepare_join(op);
  default:
    // 不支持的消息类型不能按成员变更处理。
    ceph_abort();
  }

  return false;
}

// 根据稳定图检查请求，在草稿上实施变更并安排相应的答复时机。
bool MonmapMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  stringstream ss;
  int err;
  MonSession *session = nullptr;


  /* We should follow the following rules:
   *
   * - 'monmap' is the current, consistent version of the monmap
   * - 'pending_map' is the uncommitted version of the monmap
   *
   * All checks for the current state must be made against 'monmap'.
   * All changes are made against 'pending_map'.
   *
   * If there are concurrent operations modifying 'pending_map', please
   * follow the following rules.
   *
   * - if pending_map has already been changed, the second operation must
   *   wait for the proposal to finish and be run again; This is the easiest
   *   path to guarantee correctness but may impact performance (i.e., it
   *   will take longer for the user to get a reply).
   *
   * - if the result of the second operation can be guaranteed to be
   *   idempotent, the operation may reply to the user once the proposal
   *   finishes; still needs to wait for the proposal to finish.
   *
   * - An operation _NEVER_ returns to the user based on pending state.
   *
   * If an operation does not modify current stable monmap, it may be
   * serialized before current pending map, regardless of any change that
   * has been made to the pending map -- remember, pending is uncommitted
   * state, thus we are not bound by it.
   */

  // 保留当前生效图的引用，成员冲突检查以它为准。
  ceph_assert(mon.monmap);
  MonMap &monmap = *mon.monmap;

  cmdmap_t cmdmap;
  string prefix;
  // 领导者重新解析原始命令，失败时走不提案的统一出口。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    err = -EINVAL;
    goto reply_no_propose;
  }
  // 取出命令前缀供下方逐类选择变更。
  cmd_getval(cmdmap, "prefix", prefix);

  session = op->get_session();
  // 请求必须仍关联会话，否则以权限错误结束。
  if (!session) {
    err = -EACCES;
    goto reply_no_propose;
  }

  /* Please note:
   *
   * Adding or removing monitors may lead to loss of quorum.
   *
   * Because quorum may be lost, it's important to reply something
   * to the user, lest she end up waiting forever for a reply. And
   * no reply will ever be sent until quorum is formed again.
   *
   * On the other hand, this means we're leaking uncommitted state
   * to the user. As such, please be mindful of the reply message.
   *
   * e.g., 'adding monitor mon.foo' is okay ('adding' is an on-going
   * operation and conveys its not-yet-permanent nature); whereas
   * 'added monitor mon.foo' presumes the action has successfully
   * completed and state has been committed, which may not be true.
   */


  // 新增成员前先将输入地址规范化，再与稳定图比较。
  if (prefix == "mon add") {
    string name;
    // 名称用于确认身份，地址字符串另行解析成可比较的端点。
    cmd_getval(cmdmap, "name", name);
    string addrstr;
    cmd_getval(cmdmap, "addr", addrstr);
    entity_addr_t addr;
    bufferlist rdata;

    // 地址无法解析时拒绝新增，不修改草稿。
    if (!addr.parse(addrstr)) {
      err = -EINVAL;
      ss << "addr " << addrstr << "does not parse";
      goto reply_no_propose;
    }

    vector<string> locationvec;
    map<string, string> loc;
    cmd_getval(cmdmap, "location", locationvec);
    // 将位置参数拆成 CRUSH 层级名与位置名的映射。
    CrushWrapper::parse_loc_map(locationvec, &loc);
    // 用户指定位置时，当前 quorum 必须共同支持携带位置的成员信息。
    if (locationvec.size() &&
	!mon.get_quorum_mon_features().contains_all(
				        ceph::features::mon::FEATURE_PINGING)) {
      err = -ENOTSUP;
      ss << "Not all monitors support adding monitors with a location; please upgrade first!";
      goto reply_no_propose;
    }
    // 显式给出了位置却未解析出任何条目时，不能当作省略位置。
    if (locationvec.size() && !loc.size()) {
      ss << "We could not parse your input location to anything real; " << locationvec
	 << " turned into an empty map!";
      err = -EINVAL;
      goto reply_no_propose;
    }

    dout(10) << "mon add setting location for " << name << " to " << loc << dendl;

    // TODO: validate location in crush map
    // 跨站点模式要求新成员有位置，此处尚未验证位置是否匹配现有拓扑。
    if (monmap.stretch_mode_enabled && !loc.size()) {
      ss << "We are in stretch mode and new monitors must have a location, but "
	 << "could not parse your input location to anything real; " << locationvec
	 << " turned into an empty map!";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // TODO: validate location against any existing stretch config

    entity_addrvec_t addrs;
    // 已持久化 Nautilus 特性后允许记录多个协议端点。
    if (monmap.persistent_features.contains_all(
	  ceph::features::mon::FEATURE_NAUTILUS)) {
      // IANA 默认端口按第二版消息协议解释。
      if (addr.get_port() == CEPH_MON_PORT_IANA) {
	addr.set_type(entity_addr_t::TYPE_MSGR2);
      }
      // 旧默认端口按未指定端口处理，随后同时补齐两种默认端点。
      if (addr.get_port() == CEPH_MON_PORT_LEGACY) {
	// if they specified the *old* default they probably don't care
	addr.set_port(0);
      }
      // 仍有明确端口时只保留这个端点。
      if (addr.get_port()) {
	addrs.v.push_back(addr);
      } else {
	// 未限定端口时把第二版地址排在旧协议地址之前。
	addr.set_type(entity_addr_t::TYPE_MSGR2);
	addr.set_port(CEPH_MON_PORT_IANA);
	addrs.v.push_back(addr);
	addr.set_type(entity_addr_t::TYPE_LEGACY);
	addr.set_port(CEPH_MON_PORT_LEGACY);
	addrs.v.push_back(addr);
      }
    } else {
      // 旧集群只记录旧协议，未给端口时补其默认值。
      if (addr.get_port() == 0) {
	addr.set_port(CEPH_MON_PORT_LEGACY);
      }
      addr.set_type(entity_addr_t::TYPE_LEGACY);
      addrs.v.push_back(addr);
    }
    dout(20) << __func__ << " addr " << addr << " -> addrs " << addrs << dendl;

    /**
     * If we have a monitor with the same name and different addr, then EEXIST
     * If we have a monitor with the same addr and different name, then EEXIST
     * If we have a monitor with the same addr and same name, then wait for
     * the proposal to finish and return success.
     * If we don't have the monitor, add it.
     */

    err = 0;
    if (!ss.str().empty())
      ss << "; ";

    do {
      // 先按名称核对已提交成员，区分重复添加和同名冲突。
      if (monmap.contains(name)) {
        // 名称和地址向量完全一致就立即成功，无需再等一次提交。
        if (monmap.get_addrs(name) == addrs) {
          // stable map contains monitor with the same name at the same address.
          // serialize before current pending map.
          err = 0; // for clarity; this has already been set above.
          ss << "mon." << name << " at " << addrs << " already exists";
          goto reply_no_propose;
        } else {
          ss << "mon." << name
             << " already exists at address " << monmap.get_addrs(name);
        }
      // 名称未用但地址已归其他成员时，同样不能新增。
      } else if (monmap.contains(addrs)) {
        // we established on the previous branch that name is different
        ss << "mon." << monmap.get_name(addrs)
           << " already exists at address " << addr;
      } else {
        // go ahead and add
        // 两类检查都未命中才离开冲突检查并继续修改草稿。
        break;
      }
      // 同名异址和异名占址统一按已存在答复。
      err = -EEXIST;
      goto reply_no_propose;
    } while (false);

    if (pending_map.stretch_mode_enabled) {
      
    }
    
    /* Given there's no delay between proposals on the MonmapMonitor (see
     * MonmapMonitor::should_propose()), there is no point in checking for
     * a mismatch between name and addr on pending_map.
     *
     * Once we established the monitor does not exist in the committed state,
     * we can simply go ahead and add the monitor.
     */

    // 将规范化后的端点登记到下一版图，当前 quorum 不会在此处改变。
    auto& info = pending_map.add(name, addrs);
    // 把位置和变更时间随成员记录一起提交。
    info.crush_loc = loc;
    pending_map.last_changed = ceph_clock_now();
    ss << "adding " << info;
    dout(0) << __func__ << " proposing new mon." << name << dendl;

  } else if (prefix == "mon remove" ||
             prefix == "mon rm") {
    string name;
    cmd_getval(cmdmap, "name", name);
    // 稳定图中已无此成员时删除请求幂等成功。
    if (!monmap.contains(name)) {
      err = 0;
      ss << "mon." << name << " does not exist or has already been removed";
      goto reply_no_propose;
    }

    // 拒绝删掉最后一个成员，避免留下空成员图。
    if (monmap.size() == 1) {
      err = -EINVAL;
      ss << "error: refusing removal of last monitor " << name;
      goto reply_no_propose;
    }

    // 跨站点模式下须先更换仲裁节点才能移除原仲裁者。
    if (pending_map.stretch_mode_enabled &&
	name == pending_map.tiebreaker_mon) {
      err = -EINVAL;
      ss << "you cannot remove stretch mode's tiebreaker monitor";
      goto reply_no_propose;
    }
    /* At the time of writing, there is no risk of races when multiple clients
     * attempt to use the same name. The reason is simple but may not be
     * obvious.
     *
     * In a nutshell, we do not collate proposals on the MonmapMonitor. As
     * soon as we return 'true' below, PaxosService::dispatch() will check if
     * the service should propose, and - if so - the service will be marked as
     * 'proposing' and a proposal will be triggered. The PaxosService class
     * guarantees that once a service is marked 'proposing' no further writes
     * will be handled.
     *
     * The decision on whether the service should propose or not is, in this
     * case, made by MonmapMonitor::should_propose(), which always considers
     * the proposal delay being 0.0 seconds. This is key for PaxosService to
     * trigger the proposal immediately.
     * 0.0 seconds of delay.
     *
     * From the above, there's no point in performing further checks on the
     * pending_map, as we don't ever have multiple proposals in-flight in
     * this service. As we've established the committed state contains the
     * monitor, we can simply go ahead and remove it.
     *
     * Please note that the code hinges on all of the above to be true. It
     * has been true since time immemorial and we don't see a good reason
     * to make it sturdier at this time - mainly because we don't think it's
     * going to change any time soon, lest for any bug that may be unwillingly
     * introduced.
     */

    // 删除前取得原地址，随后由 MonMap 记录被移除的排名。
    entity_addrvec_t addrs = pending_map.get_addrs(name);
    // 从草稿删除成员并更新排名索引，刷新时再通知选举器。
    pending_map.remove(name);
    // 同步清除其禁止当选记录并更新变更时间。
    pending_map.disallowed_leaders.erase(name);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon feature set") {

    /* PLEASE NOTE:
     *
     * We currently only support setting/unsetting persistent features.
     * This is by design, given at the moment we still don't have optional
     * features, and, as such, there is no point introducing an interface
     * to manipulate them. This allows us to provide a cleaner, more
     * intuitive interface to the user, modifying solely persistent
     * features.
     *
     * In the future we should consider adding another interface to handle
     * optional features/flags; e.g., 'mon feature flag set/unset', or
     * 'mon flag set/unset'.
     */
    string feature_name;
    // 未提供持久特性名称时直接拒绝。
    if (!cmd_getval(cmdmap, "feature_name", feature_name)) {
      ss << "missing required feature name";
      err = -EINVAL;
      goto reply_no_propose;
    }

    mon_feature_t feature;
    // 将名称解析为特性位，未知名称单独返回未找到。
    feature = ceph::features::mon::get_feature_by_name(feature_name);
    if (feature == ceph::features::mon::FEATURE_NONE) {
      ss << "unknown feature '" << feature_name << "'";
      err = -ENOENT;
      goto reply_no_propose;
    }

    bool sure = false;
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);
    // 持久能力会影响后续成员兼容性，必须显式确认。
    if (!sure) {
      ss << "please specify '--yes-i-really-mean-it' if you "
         << "really, **really** want to set feature '"
         << feature << "' in the monmap.";
      err = -EPERM;
      goto reply_no_propose;
    }

    // 手动设置检查当前 quorum 的共同能力，此处没有自动升级的全员在场判断。
    if (!mon.get_quorum_mon_features().contains_all(feature)) {
      ss << "current quorum does not support feature '" << feature
         << "'; supported features: "
         << mon.get_quorum_mon_features();
      err = -EINVAL;
      goto reply_no_propose;
    }

    ss << "setting feature '" << feature << "'";

    // 已提交图已包含该位时立即答复成功。
    if (monmap.persistent_features.contains_all(feature)) {
      err = 0;
      ss << " feature '" << feature << "' already set on monmap";
      goto reply_no_propose;
    }

    // 将特性位加入待提交集合并记录变更时间。
    pending_map.persistent_features.set_feature(feature);
    pending_map.last_changed = ceph_clock_now();

    dout(1) << __func__ << " " << ss.str() << "; new features will be: "
            << "persistent = " << pending_map.persistent_features
            // output optional nevertheless, for auditing purposes.
            << ", optional = " << pending_map.optional_features << dendl;

  } else if (prefix == "mon set-rank") {
    string name;
    int64_t rank;
    // 调整排名必须同时指定成员和目标位置。
    if (!cmd_getval(cmdmap, "name", name) ||
	!cmd_getval(cmdmap, "rank", rank)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 先在草稿中解析成员当前排名，负值表示成员不存在。
    int oldrank = pending_map.get_rank(name);
    if (oldrank < 0) {
      ss << "mon." << name << " does not exist in monmap";
      err = -ENOENT;
      goto reply_no_propose;
    }
    // 底层会拒绝越界排名，此处未检查返回值，仍会更新时间并走提案出口。
    pending_map.set_rank(name, rank);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon set-addrs") {
    string name;
    string addrs;
    // 地址替换要求同时提供成员名和完整地址向量。
    if (!cmd_getval(cmdmap, "name", name) ||
	!cmd_getval(cmdmap, "addrs", addrs)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 只允许替换已有成员的端点，不能借此新增成员。
    if (!pending_map.contains(name)) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }
    entity_addrvec_t av;
    // 整个地址向量必须能解析，失败时保留原配置。
    if (!av.parse(addrs.c_str(), nullptr)) {
      ss << "failed to parse addrs '" << addrs << "'";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 逐个清除端点的进程随机标识，使成员地址不绑定某次启动。
    for (auto& a : av.v) {
      a.set_nonce(0);
      // 与新增时自动补端口不同，替换地址要求每个端口都非零。
      if (!a.get_port()) {
	ss << "monitor must bind to a non-zero port, not " << a;
	err = -EINVAL;
        goto reply_no_propose;
      }
    }
    // 所有端点通过检查后才整体替换并更新时间。
    pending_map.set_addrvec(name, av);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon set-weight") {
    string name;
    int64_t weight;
    // 设置权重时成员名和权重值缺一不可。
    if (!cmd_getval(cmdmap, "name", name) ||
        !cmd_getval(cmdmap, "weight", weight)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 找不到目标成员时不为该名称创建记录。
    if (!pending_map.contains(name)) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }
    // 在草稿中修改权重并标记变更时间。
    pending_map.set_weight(name, weight);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon enable-msgr2") {
    // 只有图中要求 Nautilus 能力时才能批量补充第二版地址。
    if (!monmap.get_required_features().contains_all(
	  ceph::features::mon::FEATURE_NAUTILUS)) {
      err = -EACCES;
      ss << "all monitors must be running nautilus to enable v2";
      goto reply_no_propose;
    }
    // 先假定没有可转换的成员，首次实际修改后清除此标志。
    err = -EALREADY;
    // 遍历草稿中的全部成员，保留已有多地址和非默认端口配置。
    for (auto& i : pending_map.mon_info) {
      // 仅转换恰有一个旧协议默认端点的成员。
      if (i.second.public_addrs.v.size() == 1 &&
	  i.second.public_addrs.front().is_legacy() &&
	  i.second.public_addrs.front().get_port() == CEPH_MON_PORT_LEGACY) {
	entity_addrvec_t av;
	// 沿用原 IP 构造第二版默认端点，再追加原地址供旧客户端使用。
	entity_addr_t a = i.second.public_addrs.front();
	a.set_type(entity_addr_t::TYPE_MSGR2);
	a.set_port(CEPH_MON_PORT_IANA);
	av.v.push_back(a);
	av.v.push_back(i.second.public_addrs.front());
	dout(10) << " setting mon." << i.first
		 << " addrs " << i.second.public_addrs
		 << " -> " << av << dendl;
	// 写回新向量并记录本轮至少修改了一个成员。
	pending_map.set_addrvec(i.first, av);
	pending_map.last_changed = ceph_clock_now();
        err = 0;
      }
    }
    // 没有匹配项时直接成功，不能据此推断每个自定义端点都支持第二版。
    if (err == -EALREADY) {
      err = 0;
      ss << "all monitors have already enabled msrg2";
      goto reply_no_propose;
    }
  } else if (prefix == "mon set election_strategy") {
    // 变更选举策略前要求本届 quorum 共同支持探测特性。
    if (!mon.get_quorum_mon_features().contains_all(
				        ceph::features::mon::FEATURE_PINGING)) {
      err = -ENOTSUP;
      ss << "Not all monitors support changing election strategies; please upgrade first!";
      goto reply_no_propose;
    }
    string strat;
    MonMap::election_strategy strategy;
    // 缺少目标策略时没有可提交的变更。
    if (!cmd_getval(cmdmap, "strategy", strat)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 跨站点模式固定使用连通性策略，连重复设置也在此被拒绝。
    if (pending_map.stretch_mode_enabled) {
        err = -EINVAL;
        ss << "Stretch mode is enabled, so you cannot change the election strategy; please disable stretch mode first!";
        ceph_assert(pending_map.strategy == MonMap::CONNECTIVITY);
        goto reply_no_propose;
    }
    // 经典策略已生效时直接成功，否则记录切换目标。
    if (strat == "classic") {
      if (pending_map.strategy == MonMap::CLASSIC) {
        err = 0;
        ss << "You are already in classic election strategy";
        goto reply_no_propose;
      }
      strategy = MonMap::CLASSIC;
    // 禁选策略同样跳过重复设置，禁选名单由其他命令维护。
    } else if (strat == "disallow") {
      if (pending_map.strategy == MonMap::DISALLOW) {
          err = 0;
          ss << "You are already in disallow election strategy";
          goto reply_no_propose;
      }
      strategy = MonMap::DISALLOW;
    // 连通性策略已选用时无需再写一版。
    } else if (strat == "connectivity") {
      if (pending_map.strategy == MonMap::CONNECTIVITY) {
        err = 0;
        ss << "You are already in connectivity election strategy";
        goto reply_no_propose;
      }
      strategy = MonMap::CONNECTIVITY;
    } else {
      // 未识别的策略名称按参数错误处理。
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 写入前再次确认目标与草稿不同。
    if (strategy == pending_map.strategy) {
      err = 0;
      goto reply_no_propose;
    }
    // 这里只改变下一版策略，刷新后的通知才让选举器采用它。
    pending_map.strategy = strategy;
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon add disallowed_leader") {
    // 加入禁选名单也要求当前 quorum 支持新选举机制。
    if (!mon.get_quorum_mon_features().contains_all(
				        ceph::features::mon::FEATURE_PINGING)) {
      err = -ENOTSUP;
      ss << "Not all monitors support changing election strategies; please upgrade first!";
      goto reply_no_propose;
    }
    string name;
    // 必须指定要限制的成员名称。
    if (!cmd_getval(cmdmap, "name", name)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 只有禁选和连通性策略会使用这份限制名单。
    if (pending_map.strategy != MonMap::DISALLOW &&
	pending_map.strategy != MonMap::CONNECTIVITY) {
      ss << "You cannot disallow monitors in your current election mode";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 名单只能引用现有成员，避免遗留无效名称。
    if (!pending_map.contains(name)) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }
    // 已禁止该成员当选时重复请求直接成功。
    if (pending_map.disallowed_leaders.count(name)) {
      ss << "mon." << name << " is already disallowed";
      err = 0;
      goto reply_no_propose;
    }
    // 若再加入就无人可当选，则拒绝本次限制。
    if (pending_map.disallowed_leaders.size() == pending_map.size() - 1) {
      ss << "mon." << name << " is the only remaining allowed leader!";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 只限制领导者资格，成员仍保留在图中。
    pending_map.disallowed_leaders.insert(name);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon rm disallowed_leader") {
    // 撤销禁选前仍须确认 quorum 支持相关策略。
    if (!mon.get_quorum_mon_features().contains_all(
				        ceph::features::mon::FEATURE_PINGING)) {
      err = -ENOTSUP;
      ss << "Not all monitors support changing election strategies; please upgrade first!";
      goto reply_no_propose;
    }
    string name;
    // 未指定成员时不能确定要移除的限制。
    if (!cmd_getval(cmdmap, "name", name)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 经典模式不在此维护禁选名单。
    if (pending_map.strategy != MonMap::DISALLOW &&
	pending_map.strategy != MonMap::CONNECTIVITY) {
      ss << "You cannot disallow monitors in your current election mode";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 目标必须仍在成员图中，未知名称返回未找到。
    if (!pending_map.contains(name)) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }
    // 本就没有禁选记录时按幂等成功处理。
    if (!pending_map.disallowed_leaders.count(name)) {
      ss << "mon." << name << " is already allowed";
      err = 0;
      goto reply_no_propose;
    }
    // 从草稿名单移除名称，待刷新后由 Monitor 更新选举器。
    pending_map.disallowed_leaders.erase(name);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon set_location") {
    // 位置字段要求本届 quorum 具备相应的探测特性。
    if (!mon.get_quorum_mon_features().contains_all(
				        ceph::features::mon::FEATURE_PINGING)) {
      err = -ENOTSUP;
      ss << "Not all monitors support monitor locations; please upgrade first!";
      goto reply_no_propose;
    }
    string name;
    // 缺少名称时无法定位要更新的成员。
    if (!cmd_getval(cmdmap, "name", name)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 先确认成员存在，避免下标访问隐式插入新成员。
    if (!pending_map.contains(name)) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }

    vector<string> argvec;
    map<string, string> loc;
    // 读取位置参数列表并按 CRUSH 层级解析。
    cmd_getval(cmdmap, "args", argvec);
    CrushWrapper::parse_loc_map(argvec, &loc);

    dout(10) << "mon set_location for " << name << " to " << loc << dendl;

    // TODO: validate location in crush map
    // 空映射会被拒绝，此处不检查每个位置是否存在于 CRUSH 中。
    if (!loc.size()) {
      ss << "We could not parse your input location to anything real; " << argvec
	 << " turned into an empty map!";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // TODO: validate location against any existing stretch config
    // 整体替换成员位置，未提供的旧层级不会合并回来。
    pending_map.mon_info[name].crush_loc = loc;
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon set_new_tiebreaker") {
    // 只有已启用跨站点模式的草稿才允许更换仲裁者。
    if (!pending_map.stretch_mode_enabled) {
      err = -EINVAL;
      ss << "Stretch mode is not enabled, so there is no tiebreaker";
      goto reply_no_propose;
    }
    string name;
    // 要求显式指定新仲裁成员，不能在此走自动选择。
    if (!cmd_getval(cmdmap, "name", name)) {
      err = -EINVAL;
      goto reply_no_propose;
    }
    bool sure = false;
    // 此处读取确认参数，但下方同位置冲突判断未使用它。
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);

    // 同时定位原仲裁者和候选者，比较位置时会排除原仲裁者。
    const auto &existing_tiebreaker_info_i = pending_map.mon_info.find(pending_map.tiebreaker_mon);
    const auto &new_tiebreaker_info_i = pending_map.mon_info.find(name);
    // 候选者必须是草稿中的现有成员。
    if (new_tiebreaker_info_i == pending_map.mon_info.end()) {
      ss << "mon." << name << " does not exist";
      err = -ENOENT;
      goto reply_no_propose;
    }
    const auto& new_info = new_tiebreaker_info_i->second;
    // 没有任何位置记录时无法核对故障域。
    if (new_info.crush_loc.empty()) {
      ss << "mon." << name << " does not have a location specified";
      err = -EINVAL;
      goto reply_no_propose;
    }

    // 划分层级来自 OSDMap，须等 OSD 服务可读才能继续。
    if (!mon.osdmon()->is_readable()) {
      dout(10) << __func__
	       << ": waiting for osdmon readable to inspect crush barrier"
	       << dendl;
      // 保留原请求待重新分派，本次不发起成员图提案。
      mon.osdmon()->wait_for_readable(op, new Monitor::C_RetryMessage(&mon, op));
      return false;  /* do not propose, yet */
    }
    // 将 OSDMap 中的分隔层级编号还原为 CRUSH 类型名。
    int32_t stretch_divider_id = mon.osdmon()->osdmap.stretch_mode_bucket;
    string stretch_bucket_divider = mon.osdmon()->osdmap.crush->
      get_type_name(stretch_divider_id);

    // 只比较划分站点的那一级，其他位置字段不能代替它。
    const auto& new_loc_i = new_info.crush_loc.find(stretch_bucket_divider);
    // 候选者未登记该级位置时拒绝切换。
    if (new_loc_i == new_info.crush_loc.end()) {
      ss << "mon." << name << " has a specificed location, but not a "
	 << stretch_bucket_divider << ", which is the stretch divider";
      err = -EINVAL;
      goto reply_no_propose;
    }
    const string& new_loc = new_loc_i->second;
    set<string> matching_mons;
    // 遍历其余成员，收集与候选者处在同一划分位置的名称。
    for (const auto& mii : pending_map.mon_info) {
      const auto& other_loc_i = mii.second.crush_loc.find(stretch_bucket_divider);
      // 跳过候选者自身，避免把自身算作冲突。
      if (mii.first == name) {
	continue;
      }
      // 缺少该层级的其他成员不参与本次比较。
      if (other_loc_i == mii.second.crush_loc.end()) { // huh
	continue;
      }
      const string& other_loc = other_loc_i->second;
      // 原仲裁者可以与新仲裁者同址，其他同址成员都记为冲突。
      if (other_loc == new_loc &&
	  mii.first != existing_tiebreaker_info_i->first) {
	matching_mons.insert(mii.first);
      }
    }
    // 即使传入确认选项，只要冲突集合非空仍返回参数错误。
    if (!matching_mons.empty()) {
      ss << "mon." << name << " has location " << new_loc_i->second
	 << ", which matches mons " << matching_mons << " on the "
	 << stretch_bucket_divider << " dividing bucket for stretch mode. "
	"Pass --yes-i-really-mean-it if you're sure you want to do this."
	"(You really don't.)";
      err = -EINVAL;
      goto reply_no_propose;
    }
    // 替换仲裁者并加入禁选名单，此处分支没有移除旧仲裁者的禁选记录。
    pending_map.tiebreaker_mon = name;
    pending_map.disallowed_leaders.insert(name);
    pending_map.last_changed = ceph_clock_now();
  } else if (prefix == "mon enable_stretch_mode") {
    // 启用操作还需修改池配置，先等 OSD 服务有可写草稿。
    if (!mon.osdmon()->is_writeable()) {
      dout(10) << __func__
	      << ":  waiting for osdmon writeable for stretch mode" << dendl;
      // 可写后重新分派整个命令，避免只准备成员图一侧。
      mon.osdmon()->wait_for_writeable(op, new Monitor::C_RetryMessage(&mon, op));
      return false;  /* do not propose, yet */
    }
    // 已提交图已启用时无需重复修改池和选举状态。
    if (monmap.stretch_mode_enabled) {
      ss << "stretch mode is already engaged";
      err = 0;
      goto reply_no_propose;
    }
    // 若只有草稿显示启用，还不能按成功回复。
    if (pending_map.stretch_mode_enabled) {
      dout(10) << "stretch mode currently committing; "
               << "waiting for commit before retrying command"
               << dendl;
      // 等服务提交再重新判断，让重试读取已生效状态。
      wait_for_commit(op, new Monitor::C_RetryMessage(&mon, op));
      return false;
    }
    string new_crush_rule;
    // 必须给出可跨站点放置副本的新 CRUSH 规则。
    if (!cmd_getval(cmdmap, "new_crush_rule", new_crush_rule)) {
      ss << "must specify a new crush rule that spreads out copies over multiple sites";
      err = -EINVAL;
      goto reply_no_propose;
    }
    string dividing_bucket;
    // 必须指定划分两个数据区的桶类型。
    if (!cmd_getval(cmdmap, "dividing_bucket", dividing_bucket)) {
      ss << "must specify a dividing bucket";
      err = -EINVAL;
      goto reply_no_propose;
    }
    string tiebreaker_mon;
    // 省略仲裁者时用空名称请求按位置自动选择。
    if (!cmd_getval(cmdmap, "tiebreaker_mon", tiebreaker_mon)) {
      tiebreaker_mon = "";
    }
    //okay, initial arguments make sense, check pools and cluster state
    // 先由 OSD 服务确认集群支持跨站点特性，失败沿用其错误码。
    err = mon.osdmon()->check_cluster_features(CEPH_FEATUREMASK_STRETCH_MODE, ss);
    if (err) goto reply_no_propose;
    
    // Get pending CRUSH once for validation
    // 固定本次调用的待用 CRUSH 视图，供两个服务在两轮检查中共用。
    CrushWrapper crush = mon.osdmon()->_get_pending_crush();
    
    // 收集要切换规则的池，两个服务共用检查结果和错误码。
    set<pg_pool_t*> pools;
    bool okay = false;
    int errcode = 0;
    // 作用域对象暂缓发起共享 Paxos 提案，避免只带上一个服务的修改。
    struct Plugger {
      // RAII helper to make sure no paxos commits during critical section.
      // Auto unplug upon destruction.
      public:
        // 进入时设置提案阻塞标志，要求此前没有其他阻塞者。
        explicit Plugger(Paxos &p) : paxos(p) { paxos.plug(); }
        // 正常离开或跳转到错误出口都会解除阻塞，解除本身不触发提交。
        ~Plugger() { paxos.unplug(); }
        // 禁止复制，确保本次阻塞只由一个析构函数解除。
        Plugger(const Plugger&) = delete; // prevent copying
        Plugger& operator=(const Plugger&) = delete; // prevent object assignment
      private:
        // 借用两个服务共享的 Paxos 实例。
        Paxos &paxos;
    };
    // 从池筛选到 OSD 服务准备提案期间保持阻塞。
    Plugger plugger(paxos);
    // 先检查池与新放置规则，收集后续要调整的池。
    mon.osdmon()->try_enable_stretch_mode_pools(ss, &okay, &errcode,
              &pools, new_crush_rule);
    // 池检查失败时直接带回错误，不再准备两张图。
    if (!okay) {
      err = errcode;
      goto reply_no_propose;
    }
    // 第一遍只验证成员位置和仲裁者，不改成员草稿。
    try_enable_stretch_mode(ss, &okay, &errcode, false,
          tiebreaker_mon, dividing_bucket, crush);
    // 成员布局不满足要求时跳过 OSD 侧变更。
    if (!okay) {
      err = errcode;
      goto reply_no_propose;
    }
    // 再按双站点布局检查 OSD 侧配置，此轮仍不写入。
    mon.osdmon()->try_enable_stretch_mode(ss, &okay, &errcode, false,
              dividing_bucket, 2, pools, new_crush_rule, crush, true);
    // 返回 OSD 侧校验错误，离开作用域时自动恢复提案能力。
    if (!okay) {
      err = errcode;
      goto reply_no_propose;
    }
    // everything looks good, actually commit the changes!
    // 两侧校验都通过后，第二遍才写入成员草稿。
    try_enable_stretch_mode(ss, &okay, &errcode, true,
          tiebreaker_mon, dividing_bucket, crush);
    // 在同一 CRUSH 视图下准备两个站点的池和 OSDMap 变更。
    mon.osdmon()->try_enable_stretch_mode(ss, &okay, &errcode, true,
              dividing_bucket,
              2, // right now we only support 2 sites
              pools, new_crush_rule, crush, true);
    // 第二遍依赖前一遍的检查结果，失败说明前提已被破坏。
    ceph_assert(okay == true);
    // 先让 OSD 服务编码变更，退出阻塞区后本服务再触发共享提案。
    request_proposal(mon.osdmon());
  } else if (prefix == "mon disable_stretch_mode") {
    // 关闭模式也会修改池，OSD 服务不可写时先等待。
    if (!mon.osdmon()->is_writeable()) {
      dout(10) << __func__
        << ":  waiting for osdmon writeable for stretch mode" << dendl;
      // 把原命令交给重试回调，当前分派不提案。
      mon.osdmon()->wait_for_writeable(op, new Monitor::C_RetryMessage(&mon, op));
      return false;  /* do not propose, yet */
    }
    bool sure = false;
    bool okay = false;
    int errcode = 0;
    // 草稿已关闭时按无效请求处理，与重复启用的返回值不同。
    if (!pending_map.stretch_mode_enabled) {
      ss << "stretch mode is already disabled";
      err = -EINVAL;
      goto reply_no_propose;
    }
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);
    // 关闭会改变池的副本数和规则，缺少明确确认时拒绝。
    if (!sure) {
      ss << " This command will disable stretch mode, "
      "which means all your pools will be reverted back "
      "to the default size, min_size and crush_rule. "
      "Pass --yes-i-really-mean-it to proceed.";
      err = -EPERM;
      goto reply_no_propose;
    }
    // 可选规则未给出时向 OSD 服务传空字符串。
    string crush_rule = cmd_getval_or<string>(cmdmap, "crush_rule", string{});
    // 先让 OSD 服务准备恢复池设置，失败则保留成员图中的模式状态。
    mon.osdmon()->try_disable_stretch_mode(ss, &okay, &errcode, crush_rule);
    if (!okay) {
      err = errcode;
      goto reply_no_propose;
    }
    // 清除模式和仲裁者，同时清空整份禁选名单与降级记录。
    pending_map.stretch_mode_enabled = false;
    pending_map.tiebreaker_mon = "";
    pending_map.disallowed_leaders.clear();
    pending_map.stretch_marked_down_mons.clear();
    pending_map.last_changed = ceph_clock_now();
    // 请求 OSD 服务为对应池变更提案。
    request_proposal(mon.osdmon());
  } else if (prefix == "mon set") {
    std::string name;
    // 读取要修改的认证配置名及其文本值。
    cmd_getval(cmdmap, "name", name);
    std::string value;
    cmd_getval(cmdmap, "value", value);
    if (name == "auth_service_cipher") {
      // 将服务端算法名转换为内部编号，未知名称不进入草稿。
      int c = CryptoManager::get_key_type(value);
      if (c < 0) {
        err = -EINVAL;
        goto reply_no_propose;
      }
      // 目标已是当前草稿值时直接返回成功。
      if (c == pending_map.auth_service_cipher) {
        err = 0;
        ss << "already set";
        goto reply_no_propose;
      }
      // 选择该算法前要求 quorum 全员支持对应认证特性。
      if (c == CEPH_CRYPTO_AES256KRB5) {
        if (!mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
          ss << "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5";
          err = -ENOTSUP;
          goto reply_no_propose;
        }
      }
      // 校验通过后只改服务端算法字段。
      pending_map.auth_service_cipher = c;
    } else if (name == "auth_allowed_ciphers") {
      std::vector<std::string> v;
      std::vector<int> ciphers;
      // 按逗号或空格拆分允许列表，保留各项供逐一验证。
      get_str_vec(value, ", ", v);
      // 每项都必须解析成已知编号，单项失败会放弃整次替换。
      for (auto& cipher : v) {
        int c = CryptoManager::get_key_type(cipher);
        if (c < 0) {
          err = -EINVAL;
          goto reply_no_propose;
        }
        // 列表中包含新算法时也要检查整个 quorum 的兼容能力。
        if (c == CEPH_CRYPTO_AES256KRB5) {
          if (!mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
            ss << "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5";
            err = -ENOTSUP;
            goto reply_no_propose;
          }
        }
        // 先写入临时向量，避免失败时只更新部分允许项。
        ciphers.push_back(c);
      }
      // 排序后比较，使输入顺序不影响相同列表的判断。
      std::sort(ciphers.begin(), ciphers.end());
      // 规范化结果相同则不产生新版本。
      if (ciphers == pending_map.auth_allowed_ciphers) {
        err = 0;
        ss << "already set";
        goto reply_no_propose;
      }
      // 所有条目通过验证后一次性替换允许列表。
      pending_map.auth_allowed_ciphers = std::move(ciphers);
    } else if (name == "auth_preferred_cipher") {
      // 将首选算法解析为编号，解析失败时直接报错。
      int c = CryptoManager::get_key_type(value);
      if (c < 0) {
        err = -EINVAL;
        goto reply_no_propose;
      }
      // 已经首选该算法时无须提案。
      if (c == pending_map.auth_preferred_cipher) {
        err = 0;
        ss << "already set";
        goto reply_no_propose;
      }
      // 同样要求所有 quorum 成员支持新首选算法。
      if (c == CEPH_CRYPTO_AES256KRB5) {
        if (!mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
          ss << "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5";
          err = -ENOTSUP;
          goto reply_no_propose;
        }
      }
      // 只更新首选项，不在此处联动改写允许列表。
      pending_map.auth_preferred_cipher = c;
    } else {
      ss << "unknown name " << name;
      // 未知配置名虽设置错误码，却没有跳转到免提案出口，后面会清零。
      err = -EINVAL;
    }
  } else {
    // 未知命令前缀明确跳过提案并返回参数错误。
    ss << "unknown command " << prefix;
    err = -EINVAL;
    goto reply_no_propose;
  }

  // 所有顺序到达这里的分支都会按成功登记提交回调。
  err = 0;
  goto reply_propose;

// 校验失败或无需修改时直接回复当前提交版本。
reply_no_propose:
  {
    string rs;
    getline(ss, rs);
    // 没有专门的错误说明时补上错误码对应的文本。
    if (err < 0 && rs.size() == 0)
      rs = cpp_strerror(err);
    // 回复后返回假，基类不再为本次请求触发提案。
    mon.reply_command(op, err, rs, get_last_committed());
    return false;
  }

// 需要修改时先保存答复，再让基类发起提案。
reply_propose:
  {
    string rs;
    getline(ss, rs);
    // 各服务刷新后本服务版本前进才正常答复，重选返回 EAGAIN 时回调重新分派，取消则丢弃。
    wait_for_commit(op, new Monitor::C_Command(mon, op, err, rs, get_last_committed() + 1));
    // 返回真让基类继续提案，此时并未向客户端确认提交。
    return true;
  }
}

// 对照已提交成员位置验证双站点布局，只有写入阶段才改变草稿。
void MonmapMonitor::validate_and_enable_stretch_mode(
    const MonMap& monmap, // passed as arg for unittest
    MonMap& pending_map, // passed as arg for unittest
    stringstream& ss, bool *okay,
    int *errcode, bool commit,
    string tiebreaker_mon,
    const string& dividing_bucket,
    const CrushWrapper& crush)
{
  /* A helper function so that we can unittest
  *  the logic of going into stretch mode.
  *  Validates against the current committed monmap state,
  *  but modifies pending_map only when commit=true.
  */
  // 默认校验失败，各个早退分支给出原因和负错误码。
  *okay = false;
  MonMap::election_strategy strategy = pending_map.strategy;
  // 跨站点模式要求连通性策略，先在局部变量准备切换目标。
  if (strategy != MonMap::CONNECTIVITY) {
    strategy = MonMap::CONNECTIVITY;
  }
  // Validate tiebreaker_mon only if explicitly specified
  // 显式仲裁者必须在已提交图中，空名留到位置检查后推选。
  if (!tiebreaker_mon.empty() && !monmap.contains(tiebreaker_mon)) {
    ss << "mon " << tiebreaker_mon << " does not seem to exist";
    *errcode = -ENOENT;
    return;
  }
  // Get CRUSH subtrees and dividing_id
  // 此处直接解引用可选类型编号，依赖传入的划分类型能在 CRUSH 中解析。
  int dividing_id = *crush.get_validated_type_id(dividing_bucket);
  vector<int> subtrees;
  // 收集该类型的子树，作为两个数据区的拓扑依据。
  crush.get_subtree_of_type(dividing_id, &subtrees);
  // 子树数量必须恰为两个，仲裁位置不占用这两个数据区。
  if (subtrees.size() != 2) {
    ss << "there are " << subtrees.size() << " " << dividing_bucket
       << "'s in the cluster but stretch mode currently only works with 2!";
    *errcode = -EINVAL;
    return;
  }

  // Get subtree names from CRUSH
  set<string> subtree_names;
  // 逐一将子树编号转换为与成员位置可比较的名称。
  for (int subtree_id : subtrees) {
    const char *subtree_name = crush.get_item_name(subtree_id);
    // 只保留可解析的名字，集合同时去掉重复名称。
    if (subtree_name) {
      subtree_names.insert(subtree_name);
    }
  }
  // 必须取得两个不同名称才能继续匹配。
  if (subtree_names.size() != 2) {
    ss << "Could not get names for both CRUSH subtrees";
    *errcode = -EINVAL;
    return;
  }

  // Build map of monitor names to their location at dividing_bucket level
  map<string,string> mon_name_to_crush_loc;
  // 从已提交图逐个取出成员在划分层级上的位置。
  for (const auto& [mon_name, mon_info] : monmap.mon_info) {
    auto loc_it = mon_info.crush_loc.find(dividing_bucket);
    // 任一成员缺少该层级就无法完成分区和仲裁校验。
    if (loc_it == mon_info.crush_loc.end()) {
      ss << "Could not find location entry for " << dividing_bucket
	       << " on monitor " << mon_name;
      *errcode = -EINVAL;
      return;
    }
    // 保存成员名到站点名的对应关系，供后续检查候选者。
    mon_name_to_crush_loc.emplace(mon_name, loc_it->second);
  }

  // Identify the two data zones - they must match the CRUSH subtree names
  map<string, set<string>> location_to_mons;
  // 反向按站点聚合成员，便于确认每个数据区都有人驻留。
  for (const auto& [mon_name, loc_name] : mon_name_to_crush_loc) {
    location_to_mons[loc_name].insert(mon_name);
  }

  vector<string> data_zones;
  // 以 CRUSH 子树名称确定数据区，其他位置留作仲裁候选。
  for (const string& subtree_name : subtree_names) {
    if (location_to_mons.count(subtree_name)) {
      data_zones.push_back(subtree_name);
    }
  }

  // 两个数据区都要能匹配到成员，缺任一侧即拒绝。
  if (data_zones.size() != 2) {
    ss << "Could not find monitors in both CRUSH subtrees (";
    for (auto it = subtree_names.begin(); it != subtree_names.end(); ++it) {
      if (it != subtree_names.begin()) ss << ", ";
      ss << *it;
    }
    ss << "); found monitors only in: ";
    for (size_t i = 0; i < data_zones.size(); ++i) {
      if (i > 0) ss << ", ";
      ss << data_zones[i];
    }
    *errcode = -EINVAL;
    return;
  }

  string data_zone1 = data_zones[0];
  string data_zone2 = data_zones[1];

  // Verify each data zone has at least 1 monitor
  // 分别统计两个已匹配站点上的成员数。
  size_t zone1_mon_count = location_to_mons[data_zone1].size();
  size_t zone2_mon_count = location_to_mons[data_zone2].size();

  // 此处要求各区至少一名成员，没有要求两边人数相等。
  if (zone1_mon_count == 0 || zone2_mon_count == 0) {
    ss << "Each data zone must have at least 1 monitor; "
       << data_zone1 << " has " << zone1_mon_count << ", "
       << data_zone2 << " has " << zone2_mon_count;
    *errcode = -EINVAL;
    return;
  }

  // Auto-select tiebreaker monitor if not specified
  // 未指定仲裁者时按数据区外的成员数量决定能否自动选择。
  if (tiebreaker_mon.empty()) {
    // Find tiebreaker monitor(s) - must be exactly one monitor not in data zones
    vector<string> tiebreaker_mons;
    // 逐个检查成员位置，只收集两个数据区以外的成员。
    for (const auto& [mon_name, loc_name] : mon_name_to_crush_loc) {
      if (loc_name != data_zone1 && loc_name != data_zone2) {
        tiebreaker_mons.push_back(mon_name);
      }
    }

    // 没有第三处成员就没有可用的自动仲裁者。
    if (tiebreaker_mons.empty()) {
      ss << "Could not auto-select a tiebreaker monitor; "
         << "must have a monitor in a third " << dividing_bucket
         << " location (found only " << data_zone1 << " and " << data_zone2 << ")";
      *errcode = -EINVAL;
      return;
    }

    // 候选多于一个时拒绝猜测，即使它们位于同一个第三站点。
    if (tiebreaker_mons.size() > 1) {
      ss << "Could not auto-select a tiebreaker monitor; "
         << "found " << tiebreaker_mons.size() << " monitors (" << tiebreaker_mons
         << ") not in the 2 data zones "
         << data_zone1 << " and " << data_zone2 << ", need exactly 1";
      *errcode = -EINVAL;
      return;
    }

    // Exactly one tiebreaker monitor found
    // 唯一候选成为本轮局部选择，写入阶段再保存其名称。
    tiebreaker_mon = tiebreaker_mons[0];
  } else {
    // Validate explicitly specified tiebreaker monitor
    // 显式选择只核对指定成员的位置，不要求区外候选唯一。
    auto tiebreaker_loc_it = mon_name_to_crush_loc.find(tiebreaker_mon);
    // 无法在按层级整理的位置表中找到该成员时返回参数错误。
    if (tiebreaker_loc_it == mon_name_to_crush_loc.end()) {
      // tiebreaker doesn't belong to any of the dividing_bucket locations
      ss << "tiebreaker monitor " << tiebreaker_mon
         << " does not have a location specified for " << dividing_bucket;
      *errcode = -EINVAL;
      return;
    }

    const string& tiebreaker_location = tiebreaker_loc_it->second;
    // 仲裁者必须独立于两个数据区，不能与任一数据区同址。
    if (tiebreaker_location == data_zone1 || tiebreaker_location == data_zone2) {
      ss << "tiebreaker monitor " << tiebreaker_mon
         << " is in " << tiebreaker_location
         << ", which is one of the two data zones ("
         << data_zone1 << ", " << data_zone2
         << "); tiebreaker must be in a third location";
      *errcode = -EINVAL;
      return;
    }
  }

  // 试验性检查到此即可成功，只有 commit 为真才修改待提交图。
  if (commit) {
    // 写入连通性策略，并禁止仲裁者担任领导者。
    pending_map.strategy = strategy;
    pending_map.disallowed_leaders.insert(tiebreaker_mon);
    // 将仲裁身份与模式开关保存在同一份草稿。
    pending_map.tiebreaker_mon = tiebreaker_mon;
    pending_map.stretch_mode_enabled = true;
  }
  // 成功仅指本轮校验或草稿更新完成，尚未达成 Paxos 提交。
  *okay = true;
}

// 为跨服务启用流程补充 quorum 能力检查，再复用拓扑校验。
void MonmapMonitor::try_enable_stretch_mode(stringstream& ss, bool *okay,
					    int *errcode, bool commit,
					    string tiebreaker_mon,
					    const string& dividing_bucket,
					    const CrushWrapper& crush)
{
  dout(20) << __func__ << dendl;
  
  // Check if monitors support connectivity election strategy if not already using it
  // 已经使用连通性策略时无需重复验证策略切换能力。
  if (pending_map.strategy != MonMap::CONNECTIVITY) {
    // 否则要求 quorum 全员支持探测，缺失时向调用方报告不支持。
    if (!mon.get_quorum_mon_features().contains_all(
        ceph::features::mon::FEATURE_PINGING)) {
      *okay = false;
      *errcode = -ENOTSUP;
      ss << "Not all monitors support changing election strategies; please upgrade first!";
      return;
    }
  }
  
  // 传入稳定图和独立草稿，由 commit 决定是否应用校验结果。
  validate_and_enable_stretch_mode(*mon.monmap, pending_map, ss, okay, errcode, commit,
                                     tiebreaker_mon, dividing_bucket, crush);

  // Add debug logging if successful
  if (*okay && !tiebreaker_mon.empty()) {
    // Note: tiebreaker_mon may have been auto-selected, but we can't easily retrieve it here
    // The validate_and_enable_stretch_mode function modifies it internally
    dout(20) << __func__ << " stretch mode validation succeeded" << dendl;
  }

  // 正式写入阶段不应再失败，只有预检查可以正常返回错误。
  if (!*okay) {
    ceph_assert(!commit);
  }
}

// 降级时将故障成员随成员图提案传播，供 Monitor 调整选举限制。
void MonmapMonitor::trigger_degraded_stretch_mode(const set<string>& dead_mons)
{
  dout(20) << __func__ << dendl;
  // 合并本轮故障集合，保留先前已标记的成员。
  pending_map.stretch_marked_down_mons.insert(dead_mons.begin(), dead_mons.end());
  // 将成员侧变更编码到共享提案，实际发起仍受 Paxos 阻塞标志控制。
  propose_pending();
}

// 恢复健康后让成员图撤销降级期间的故障标记。
void MonmapMonitor::trigger_healthy_stretch_mode()
{
  dout(20) << __func__ << dendl;
  // 只清空降级名单，保留仲裁者等常设禁选配置。
  pending_map.stretch_marked_down_mons.clear();
  // 通过服务提案传播恢复结果，其他节点在刷新时采用。
  propose_pending();
}

// OSD 服务移除最后一个跨站点池时同步收回成员侧配置。
void MonmapMonitor::clear_stretch_mode_state()
{
  dout(10) << __func__ << " clearing per-pool stretch mode state from monmap" << dendl;
  // 要求调用方已暂缓共享提案，防止成员图先于配套变更单独发出。
  ceph_assert(paxos.is_plugged());

  // 关闭模式并清空仲裁、禁选及故障名单，选举策略在此保持原值。
  pending_map.stretch_mode_enabled = false;
  pending_map.tiebreaker_mon = "";
  pending_map.disallowed_leaders.clear();
  pending_map.stretch_marked_down_mons.clear();
  pending_map.last_changed = ceph_clock_now();

  // 把清理结果并入待发事务，由外层协调解除阻塞和触发提案。
  propose_pending();
}

// 在进入写路径前过滤无权加入或无需改图的 Monitor 消息。
bool MonmapMonitor::preprocess_join(MonOpRequestRef op)
{
  // 取出加入者声明的名称、地址和位置，供下面两种身份匹配使用。
  auto join = op->get_req<MMonJoin>();
  dout(10) << __func__ << " " << join->name << " at " << join->addrs << dendl;

  MonSession *session = op->get_session();
  // 缺少会话或未同时具备 Monitor 写入与执行权限时消费消息，不发起变更。
  if (!session ||
      !session->is_capable("mon", MON_CAP_W | MON_CAP_X)) {
    dout(10) << " insufficient caps" << dendl;
    return true;
  }

  // 先在草稿中按名称查找，已登记非空 IP 时通常无需重新加入。
  const auto name_info_i = pending_map.mon_info.find(join->name);
  // 同名且首地址已有 IP 时，只有强制更新位置且位置不同才继续检查，不比较新旧地址。
  if (name_info_i != pending_map.mon_info.end() &&
      !name_info_i->second.public_addrs.front().is_blank_ip() &&
      (!join->force_loc || join->crush_loc == name_info_i->second.crush_loc)) {
    dout(10) << " already have " << join->name << dendl;
    return true;
  }
  string addr_name;
  // 再按地址反查持有者，后面还可借用其已登记位置。
  if (pending_map.contains(join->addrs)) {
    addr_name = pending_map.get_name(join->addrs);
  }
  // 同址同名且没有有效的位置变更时也直接结束。
  if (!addr_name.empty() &&
      addr_name == join->name &&
      (!join->force_loc || join->crush_loc.empty() ||
       pending_map.mon_info[addr_name].crush_loc == join->crush_loc)) {
    dout(10) << " already have " << join->addrs << dendl;
    return true;
  }
  // 跨站点加入必须能从消息或该地址的原记录中取得位置。
  if (pending_map.stretch_mode_enabled &&
      join->crush_loc.empty() &&
      (addr_name.empty() ||
       pending_map.mon_info[addr_name].crush_loc.empty())) {
    dout(10) << "stretch mode engaged but no source of crush_loc" << dendl;
    mon.clog->info() << join->name << " attempted to join from " << join->name
		      << ' ' << join->addrs
		      << "; but lacks a crush_location for stretch mode";
    return true;
  }
  // 仍需改图时返回假，让基类转交可写的领导者。
  return false;
}

// 领导者在草稿内清理地址和名称冲突，再登记加入者。
bool MonmapMonitor::prepare_join(MonOpRequestRef op)
{
  auto join = op->get_req<MMonJoin>();
  dout(0) << "adding/updating " << join->name
	  << " at " << join->addrs << " to monitor cluster" << dendl;
  map<string,string> existing_loc;
  // 若新地址已登记，先按地址定位旧成员以保留其位置。
  if (pending_map.contains(join->addrs)) {
    string name = pending_map.get_name(join->addrs);
    // 删除前复制位置，避免继续引用已移除的成员记录。
    existing_loc = pending_map.mon_info[name].crush_loc;
    // 释放原地址对应的成员条目，允许用新名称重新登记。
    pending_map.remove(name);
  }
  // 同名记录可能持有另一地址，也要移除后才能添加。
  if (pending_map.contains(join->name))
    pending_map.remove(join->name);
  // 按消息给出的名称和地址重建成员记录。
  auto& mon_info = pending_map.add(join->name, join->addrs);
  // 强制更新或原地址没有位置时采用消息位置，否则沿用地址原有位置。
  mon_info.crush_loc =
    ((join->force_loc || existing_loc.empty()) ?
     join->crush_loc : existing_loc);
  // 标记变更时间并通知基类需要提案，加入消息没有命令应答回调。
  pending_map.last_changed = ceph_clock_now();
  return true;
}

// 成员变更不在服务层等待合并，基类可立即封装草稿。
bool MonmapMonitor::should_propose(double& delay)
{
  // 等待时间单位为秒，零延迟仍须经过 Paxos 接受和提交。
  delay = 0.0;
  return true;
}

// 为同步前的成员图选择读取最新已提交版本的原始编码。
int MonmapMonitor::get_monmap(bufferlist &bl)
{
  // 用服务版本标记找键，不直接编码可能来自引导流程的内存图。
  version_t latest_ver = get_last_committed();
  dout(10) << __func__ << " ver " << latest_ver << dendl;

  // 查不到对应键时返回缺失，调用方还可检查同步备份。
  if (!mon.store->exists(get_service_name(), stringify(latest_ver)))
    return -ENOENT;

  // 实际取值仍可能失败，保留错误码供调用方区分。
  int err = get_version(latest_ver, bl);
  if (err < 0) {
    dout(1) << __func__ << " error obtaining monmap: "
            << cpp_strerror(err) << dendl;
    return err;
  }
  return 0;
}

// 安装新图后在会话表中查找所有成员图订阅。
void MonmapMonitor::check_subs()
{
  const string type = "monmap";
  // 回调期间持有会话表锁，避免订阅集合在遍历时被其他线程改写。
  mon.with_session_map([this, &type](const MonSessionMap& session_map) {
      auto subs = session_map.subs.find(type);
      // 没有此类订阅时结束本次检查。
      if (subs == session_map.subs.end())
	return;
      // 每个订阅单独比较期望版本，落后多版也只需发送最新图。
      for (auto sub : *subs->second) {
	check_sub(sub);
      }
    });
}

// 新建订阅和成员图刷新都通过此处判断是否应该推送。
void MonmapMonitor::check_sub(Subscription *sub)
{
  const auto epoch = mon.monmap->get_epoch();
  dout(10) << __func__
	   << " monmap next " << sub->next
	   << " have " << epoch << dendl;
  // 只有已安装版本达到订阅起点才发送，未来版本的请求继续等待。
  if (sub->next <= epoch) {
    // 按连接协商特性编码最新图并交给消息层，不等待对端确认。
    mon.send_latest_monmap(sub->session->con.get());
    // 一次性订阅发送后即删除，后续不再读取该记录。
    if (sub->onetime) {
      // 删除也通过会话表加锁入口，批量检查路径此时已处在外层回调内。
      mon.with_session_map([sub](MonSessionMap& session_map) {
	  session_map.remove_sub(sub);
	});
    } else {
      // 持续订阅从下一版开始等待，避免重复发送当前版本。
      sub->next = epoch + 1;
    }
  }
}

// 周期检查旧成员图是否缺少创建时间，并尝试从历史记录补齐。
void MonmapMonitor::tick()
{
  // 只有服务活跃且本机是领导者时才允许准备修复提案。
  if (!is_active() ||
      !mon.is_leader()) {
    return;
  }

  // 创建时间为零才进入历史扫描，已填写的值保持不变。
  if (mon.monmap->created.is_zero()) {
    dout(10) << __func__ << " detected empty created stamp" << dendl;
    utime_t ctime;
    // 从第一版向最新提交版查找最早可用的变更时间。
    for (version_t v = 1; v <= get_last_committed(); v++) {
      bufferlist bl;
      // 读取每个历史版本，失败时跳过该版继续向后查找。
      int r = get_version(v, bl);
      if (r < 0) {
	continue;
      }
      MonMap m;
      auto p = bl.cbegin();
      // 在临时图中解码，避免历史状态覆盖当前成员视图。
      decode(m, p);
      // 首个非零变更时间作为推定创建时间，随后停止扫描。
      if (!m.last_changed.is_zero()) {
	dout(10) << __func__ << " first monmap with last_changed is "
		 << v << " with " << m.last_changed << dendl;
	ctime = m.last_changed;
	break;
      }
    }
    // 整段历史都没有可用时间时退回当前时钟。
    if (ctime.is_zero()) {
      ctime = ceph_clock_now();
    }
    dout(10) << __func__ << " updating created stamp to " << ctime << dendl;
    // 将推定时间写入草稿，经提案传播到其余节点。
    pending_map.created = ctime;
    propose_pending();
  }
}

// AuthMonitor 协调认证变更时，在成员草稿中推进独立的认证版本。
epoch_t MonmapMonitor::bump_auth_epoch(epoch_t e)
{
  // 调用者须已确认成员服务可写，才能共享本轮待提交状态。
  ceph_assert(is_writeable());
  // 把最大整数视为异常旧值，先归零再进行单调性检查。
  if (unlikely(pending_map.auth_epoch == std::numeric_limits<epoch_t>::max())) {
    dout(10) << __func__ << " repairing invalid auth_epoch " << pending_map.auth_epoch << " -> 0" << dendl;
    pending_map.auth_epoch = 0;
  }
  // 允许保持原值或前进，正常版本不能回退。
  ceph_assert(e >= pending_map.auth_epoch);
  // 此处只改草稿并返回版本，后续由 AuthMonitor 请求本服务提案。
  pending_map.auth_epoch = e;
  return e;
}
