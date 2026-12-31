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

#include "SessionMap.h"
#include "Capability.h"
#include "CDentry.h" // for struct ClientLease
#include "CInode.h"
#include "MDSContext.h" // for MDSIOContextBase
#include "MDSRank.h"
#include "MDCache.h"
#include "Mutation.h"
#include "osdc/Filer.h"
#include "osdc/Objecter.h"
#include "common/Finisher.h"

#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/DecayCounter.h"
#include "common/perf_counters.h"
#include "common/strescape.h" // for get_trimmed_path()
#include "include/ceph_assert.h"
#include "include/stringify.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << ".sessionmap "

using namespace std;

// 创建会话时初始化运行时链表和衰减计数，恢复流程允许暂时没有连接。
Session::Session(ConnectionRef con) :
  // 状态队列通过内嵌节点反查本会话。
  item_session_list(this),
  // 用请求中节点的偏移量从链表定位 MDRequestImpl。
  requests(member_offset(MDRequestImpl, item_session_request)),
  // 召回量与释放量采用同一衰减参数，便于比较近期进展。
  recall_caps(g_conf().get_val<double>("mds_recall_warning_decay_rate")),
  release_caps(g_conf().get_val<double>("mds_recall_warning_decay_rate")),
  // 两级召回节流分别使用配置值和固定参数。
  recall_caps_throttle(g_conf().get_val<double>("mds_recall_max_decay_rate")),
  recall_caps_throttle2o(0.5),
  // 缓存活跃度与目录读取发放能力的速度分别计量。
  session_cache_liveness(g_conf().get_val<double>("mds_session_cache_liveness_decay_rate")),
  cap_acquisition(g_conf().get_val<double>("mds_session_cap_acquisition_decay_rate")),
  // 从构造起计算存续时间，覆盖绕过 add_session 的恢复路径。
  birth_time(clock::now())
{
  // 转交连接引用，有连接时同时提取对端身份。
  set_connection(std::move(con));
}

// 访问能力时提高会话活跃度，并优先保留最近使用的条目。
void Session::touch_cap(Capability *cap) {
  session_cache_liveness.hit(1.0);
  // 复用能力自带的节点移到链首，避免重复挂链。
  caps.push_front(&cap->item_session_caps);
}

// 这次访问仍计入活跃度，但把该能力放在末尾。
void Session::touch_cap_bottom(Capability *cap) {
  session_cache_liveness.hit(1.0);
  // 链首留给需要优先保留的能力。
  caps.push_back(&cap->item_session_caps);
}

// 目录项租约的使用也反映客户端缓存的活跃程度。
void Session::touch_lease(ClientLease *r) {
  session_cache_liveness.hit(1.0);
  // 将该租约的嵌入节点移到会话租约链尾。
  leases.push_back(&r->item_session_lease);
}

namespace {
// 对象读写经 Finisher 返回，基类取得 mds_lock 后才进入派生类的完成逻辑。
class SessionMapIOContext : public MDSIOContextBase
{
  protected:
    // 回调借用发起操作的会话表，表须存活到回调结束。
    SessionMap *sessionmap;
    // 基类通过所属 MDS 与消息分发串行修改会话索引和等待队列。
    MDSRank *get_mds() override {return sessionmap->mds;}
  public:
    // 各批读写都要绑定其结果所属的会话表。
    explicit SessionMapIOContext(SessionMap *sessionmap_) : sessionmap(sessionmap_) {
      // 缺少会话表就无法定位负责完成操作的 MDS。
      ceph_assert(sessionmap != NULL);
    }
};
};

// 绑定本地 MDS，并缓存单个会话编码值的字节限制。
SessionMap::SessionMap(MDSRank *m)
  : mds(m),
    mds_session_metadata_threshold(g_conf().get_val<Option::size_t>("mds_session_metadata_threshold")) {
}

// 销毁运行时表所分配的状态队列和计数器。
SessionMap::~SessionMap()
{
  // 每个出现过的状态都有独立分配的链表容器。
  for (auto p : by_state)
      delete p.second;

  // 只有已注册的计数器才需要先从全局集合摘除。
  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger);
  }

  // 注销后再释放计数器对象。
  delete logger;
}

// 为会话增删、状态切换及超限驱逐等更新路径注册计数器。
void SessionMap::register_perfcounters()
{
  PerfCountersBuilder plb(g_ceph_context, "mds_sessions",
      l_mdssm_first, l_mdssm_last);

  plb.add_u64(l_mdssm_session_count, "session_count",
      "Session count", "sess", PerfCountersBuilder::PRIO_INTERESTING);

  plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  plb.add_u64_counter(l_mdssm_session_add, "session_add",
      "Sessions added");
  plb.add_u64_counter(l_mdssm_session_remove, "session_remove",
      "Sessions removed");
  plb.add_u64(l_mdssm_session_open, "sessions_open",
              "Sessions currently open");
  plb.add_u64(l_mdssm_session_stale, "sessions_stale",
              "Sessions currently stale");
  plb.add_u64(l_mdssm_total_load, "total_load", "Total Load");
  plb.add_u64(l_mdssm_avg_load, "average_load", "Average Load");
  plb.add_u64(l_mdssm_avg_session_uptime, "avg_session_uptime",
               "Average session uptime");
  plb.add_u64(l_mdssm_metadata_threshold_sessions_evicted, "mdthresh_evicted",
	      "Sessions evicted on reaching metadata threshold");

  // 构造完成后保留指针，后续会话操作按编号更新。
  logger = plb.create_perf_counters();
  // 发布到进程计数器集合，析构时配对移除。
  g_ceph_context->get_perfcounters_collection()->add(logger);
}

void SessionMap::dump()
{
  dout(10) << "dump" << dendl;
  for (auto p = session_map.begin(); p != session_map.end(); ++p) 
    dout(10) << p->first << " " << p->second
	     << " state " << p->second->get_state_name()
	     << " completed " << p->second->info.completed_requests
	     << " free_prealloc_inos " << p->second->free_prealloc_inos
	     << " delegated_inos " << p->second->delegated_inos
	     << dendl;
}


// ----------------
// LOAD


// 同一文件系统的不同 MDS 编号使用各自的会话表对象。
object_t SessionMap::get_object_name() const
{
  char s[30];
  snprintf(s, sizeof(s), "mds%d_sessionmap", int(mds->get_nodeid()));
  return object_t(s);
}

namespace {
// 单次分页读取的输出由回调持有，直到完成时交给会话表解码。
class C_IO_SM_Load : public SessionMapIOContext {
public:
  // 仅首次读取包含表头，续页不能再次判断旧格式。
  const bool first;  //< Am I the initial (header) load?
  // 表头子操作有独立返回码。
  int header_r;  //< Return value from OMAP header read
  // 键值子操作失败时不能将空结果视为读到末尾。
  int values_r;  //< Return value from OMAP value read
  // 首批读取的表版本编码保存在此缓冲区。
  bufferlist header_bl;
  // 按实体名排序保存本批结果，末键用于续读。
  std::map<std::string, bufferlist> session_vals;
  // 由对象读取结果指示是否还有下一批。
  bool more_session_vals = false;

  // 初始化本批操作的结果槽，续页不发起头读取。
  C_IO_SM_Load(SessionMap *cm, const bool f)
    : SessionMapIOContext(cm), first(f), header_r(0), values_r(0) {}

  // 基类在停机时丢弃完成通知，遇到超时或被阻止访问时走重启路径。
  void finish(int r) override {
    // 将整次读取结果与各子操作结果一起交给加载流程判断。
    sessionmap->_load_finish(r, header_r, values_r, first, header_bl, session_vals,
      more_session_vals);
  }
  void print(ostream& out) const override {
    out << "session_load";
  }
};
}


/**
 * Decode OMAP header.  Call this once when loading.
 */
// 从带格式版本的 OMAP 头中还原全表版本。
void SessionMapStore::decode_header(
      bufferlist &header_bl)
{
  auto q = header_bl.cbegin();
  // 先解释编码封装，再读取日志重放使用的表版本。
  DECODE_START(1, q)
  decode(version, q);
  DECODE_FINISH(q);
}

// 将已应用的表版本写入头部，单个会话值另存为键值对。
void SessionMapStore::encode_header(
    bufferlist *header_bl)
{
  ENCODE_START(1, 1, *header_bl);
  // 在途日志投影尚未生效，不能用 projected 代替此版本。
  encode(version, *header_bl);
  ENCODE_FINISH(*header_bl);
}

/**
 * Decode and insert some serialized OMAP values.  Call this
 * repeatedly to insert batched loads.
 */
// 逐批将 OMAP 键值恢复到主表，状态队列留到末批统一建立。
void SessionMapStore::decode_values(std::map<std::string, bufferlist> &session_vals)
{
  // 每个键标识一个实体，值中保存对应的会话信息。
  for (std::map<std::string, bufferlist>::iterator i = session_vals.begin();
       i != session_vals.end(); ++i) {

    entity_inst_t inst;

    // 将持久键解析回主表所用的实体名。
    bool parsed = inst.name.parse(i->first);
    // 无效键无法关联客户端，抛出格式错误交给加载完成路径处理。
    if (!parsed) {
      derr << "Corrupt entity name '" << i->first << "' in sessionmap" << dendl;
      throw buffer::malformed_input("Corrupt entity name in sessionmap");
    }

    // 复用可能已由连接路径创建的会话对象。
    Session *s = get_or_add_session(inst);
    // 仅将关闭态恢复为打开态，保留其他已有状态。
    if (s->is_closed()) {
      s->set_state(Session::STATE_OPEN);
      // 打开后才能初始化本会话的请求负载计数。
      s->set_load_avg_decay_rate(decay_rate);
    }
    auto q = i->second.cbegin();
    // 由会话自身解码持久字段并派生空闲号段。
    s->decode(q);
  }
}

/**
 * An OMAP read finished.
 */
// 依次检查读取结果、恢复本批记录，再决定续读或通知全部等待者。
void SessionMap::_load_finish(
    int operation_r,
    int header_r,
    int values_r,
    bool first,
    bufferlist &header_bl,
    std::map<std::string, bufferlist> &session_vals,
    bool more_session_vals)
{
  // 整次对象读失败时子操作结果不可用，不能当作旧格式回退。
  if (operation_r < 0) {
    derr << "_load_finish got " << cpp_strerror(operation_r) << dendl;
    mds->clog->error() << "error reading sessionmap '" << get_object_name()
                       << "' " << operation_r << " ("
                       << cpp_strerror(operation_r) << ")";
    // 报告本 rank 损坏，停止用不完整的会话表继续恢复。
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }

  // Decode header
  // 只有首批操作读取了头，后续批次沿用已解出的版本。
  if (first) {
    // 头读取报错与成功读到空头分开处理。
    if (header_r != 0) {
      derr << __func__ << ": header error: " << cpp_strerror(header_r) << dendl;
      mds->clog->error() << "error reading sessionmap header "
                         << header_r << " (" << cpp_strerror(header_r) << ")";
      // 无法确定表版本时走损坏处理，不唤醒加载等待者。
      mds->damaged();
      ceph_abort();  // Should be unreachable because damaged() calls respawn()
    }

    // 成功读到空头才尝试从对象数据区恢复旧格式。
    if(header_bl.length() == 0) {
      dout(4) << __func__ << ": header missing, loading legacy..." << dendl;
      // 沿用已有等待者，当前批次不再解码键值。
      load_legacy();
      return;
    }

    try {
      // 首批先确定表版本，随后才装入会话。
      decode_header(header_bl);
    // 非空头无法解码属于损坏，不能再按旧表解释。
    } catch (buffer::error &e) {
      mds->clog->error() << "corrupt sessionmap header: " << e.what();
      mds->damaged();
      ceph_abort();  // Should be unreachable because damaged() calls respawn()
    }
    dout(10) << __func__ << " loaded version " << version << dendl;
  }

  // 每一页都要独立检查键值子操作的返回码。
  if (values_r != 0) {
    derr << __func__ << ": error reading values: "
      << cpp_strerror(values_r) << dendl;
    mds->clog->error() << "error reading sessionmap values: " 
                       << values_r << " (" << cpp_strerror(values_r) << ")";
    // 任一页失败都无法形成完整索引。
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }

  // Decode session_vals
  try {
    // 将本批结果累加到前几批已建立的主表。
    decode_values(session_vals);
  // 实体名或会话内容损坏时停止恢复，避免发布部分结果。
  } catch (buffer::error &e) {
    mds->clog->error() << "corrupt sessionmap values: " << e.what();
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }

  // 仍有后续记录时保留加载等待队列。
  if (more_session_vals) {
    // Issue another read if we're not at the end of the omap
    // 续读以本批最大键为排他起点，依赖有下一页时本批非空。
    const std::string last_key = session_vals.rbegin()->first;
    dout(10) << __func__ << ": continue omap load from '"
             << last_key << "'" << dendl;
    // 在同一元数据池和会话表对象上继续读取。
    object_t oid = get_object_name();
    object_locator_t oloc(mds->get_metadata_pool());
    // 续页使用新的结果容器，并明确跳过头处理。
    C_IO_SM_Load *c = new C_IO_SM_Load(this, false);
    ObjectOperation op;
    // 空前缀允许所有实体，每批最多请求配置指定的键数。
    op.omap_get_vals(last_key, "", g_conf()->mds_sessionmap_keys_per_op,
		     &c->session_vals, &c->more_session_vals, &c->values_r);
    // 由 Objecter 异步读当前对象，完成后经 Finisher 回到本函数。
    mds->objecter->read(oid, oloc, op, CEPH_NOSNAP, NULL, 0,
        new C_OnFinisher(c, mds->finisher));
  } else {
    // I/O is complete.  Update `by_state`
    dout(10) << __func__ << ": omap load complete" << dendl;
    // 末批到达后才遍历完整主表，按各会话当前状态建索引。
    for (auto i = session_map.begin(); i != session_map.end(); ++i) {
      Session *s = i->second;
      auto by_state_entry = by_state.find(s->get_state());
      // 首次遇到该状态时创建独立队列。
      if (by_state_entry == by_state.end())
	by_state_entry = by_state.emplace(s->get_state(),
					  new xlist<Session*>).first;
      // 挂入会话内嵌节点，后续续租可直接移动它。
      by_state_entry->second->push_back(&s->item_session_list);
    }

    // Population is complete.  Trigger load waiters.
    dout(10) << __func__ << ": v " << version 
	   << ", " << session_map.size() << " sessions" << dendl;
    // 从同一持久版本起步，加载本身不产生待确认的投影或写入。
    projected = committing = committed = version;
    dump();
    // 索引和版本都就绪后才执行加载完成回调。
    finish_contexts(g_ceph_context, waiting_for_load);
  }
}

/**
 * Populate session state from OMAP records in this
 * rank's sessionmap object.
 */
// 首次加载同时请求表头和第一批会话，降低一次往返开销。
void SessionMap::load(MDSContext *onload)
{
  dout(10) << "load" << dendl;

  // 有完成回调时先登记，分页和格式回退期间一直保留。
  if (onload)
    waiting_for_load.push_back(onload);
  
  // 首批上下文同时接收头和键值子操作的结果。
  C_IO_SM_Load *c = new C_IO_SM_Load(this, true);
  object_t oid = get_object_name();
  // 会话表位于文件系统元数据池。
  object_locator_t oloc(mds->get_metadata_pool());

  ObjectOperation op;
  // 将两种结果分别写入回调持有的缓冲区。
  op.omap_get_header(&c->header_bl, &c->header_r);
  // 起始键和前缀均为空，从头开始按键数上限读取。
  op.omap_get_vals("", "", g_conf()->mds_sessionmap_keys_per_op,
		   &c->session_vals, &c->more_session_vals, &c->values_r);

  // 读取当前对象版本，返回后由完成队列接手续读和解码。
  mds->objecter->read(oid, oloc, op, CEPH_NOSNAP, NULL, 0, new C_OnFinisher(c, mds->finisher));
}

namespace {
// 旧格式没有分键记录，回调持有整个对象数据区。
class C_IO_SM_LoadLegacy : public SessionMapIOContext {
public:
  // 完整数据必须一直保留到解码结束。
  bufferlist bl;
  // 绑定原会话表以复用首次加载的等待队列。
  explicit C_IO_SM_LoadLegacy(SessionMap *cm) : SessionMapIOContext(cm) {}
  // 将整体读的返回码和数据一起移交给旧格式恢复路径。
  void finish(int r) override {
    sessionmap->_load_legacy_finish(r, bl);
  }
  void print(ostream& out) const override {
    out << "session_load_legacy";
  }
};
}


/**
 * Load legacy (object data blob) SessionMap format, assuming
 * that waiting_for_load has already been populated with
 * the relevant completion.  This is the fallback if we do not
 * find an OMAP header when attempting to load normally.
 */
// 在 OMAP 头缺失时从同一个对象读取旧表。
void SessionMap::load_legacy()
{
  dout(10) << __func__ << dendl;

  // 为整对象读取单独保留结果空间。
  C_IO_SM_LoadLegacy *c = new C_IO_SM_LoadLegacy(this);
  object_t oid = get_object_name();
  object_locator_t oloc(mds->get_metadata_pool());

  // 异步读取全部数据，原始加载回调仍由会话表保管。
  mds->objecter->read_full(oid, oloc, CEPH_NOSNAP, &c->bl, 0,
			   new C_OnFinisher(c, mds->finisher));
}

// 恢复旧表并安排在下次保存时一次性转换到 OMAP。
void SessionMap::_load_legacy_finish(int r, bufferlist &bl)
{ 
  auto blp = bl.cbegin();
  // 旧数据读取失败直接中止，此处没有下一种格式可尝试。
  if (r < 0) {
    derr << "_load_finish got " << cpp_strerror(r) << dendl;
    ceph_abort_msg("failed to load sessionmap");
  }
  dump();
  // 先恢复主表和状态队列，再建立写回版本基线。
  decode_legacy(blp);  // note: this sets last_cap_renew = now()
  dout(10) << "_load_finish v " << version 
	   << ", " << session_map.size() << " sessions, "
	   << bl.length() << " bytes"
	   << dendl;
  // 下一次日志投影从旧表的持久版本继续编号。
  projected = committing = committed = version;
  dump();

  // Mark all sessions dirty, so that on next save() we will write
  // a complete OMAP version of the data loaded from the legacy format
  // 将所有现存键列入同一轮迁移，不能按常规阈值中途送写。
  for (auto i = session_map.begin(); i != session_map.end(); ++i) {
    // Don't use mark_dirty because on this occasion we want to ignore the
    // keys_per_op limit and do one big write (upgrade must be atomic)
    // 直接登记键以保留原表版本，不为迁移逐项分配版本。
    dirty_sessions.insert(i->first);
  }
  // 下次保存需在写入新格式的同一操作中截断旧数据。
  loaded_legacy = true;

  // 通知的是内存恢复完成，格式转换仍要等后续保存。
  finish_contexts(g_ceph_context, waiting_for_load);
}


// ----------------
// SAVE

namespace {
// 版本写回的回调只确认发起时捕获的版本。
class C_IO_SM_Save : public SessionMapIOContext {
  // 写入期间内存表可能继续前进，不能在回调时重读当前版本。
  version_t version;
public:
  // 将本批头部编码所用的版本带到完成阶段。
  C_IO_SM_Save(SessionMap *cm, version_t v) : SessionMapIOContext(cm), version(v) {}
  // 区分对象写失败与可通知版本等待者的成功结果。
  void finish(int r) override {
    // 非零结果交由 MDS 按配置处理，不推进 committed 或完成等待者。
    if (r != 0) {
      get_mds()->handle_write_error(r);
    } else {
      // 成功后才让相应日志段继续过期流程。
      sessionmap->_save_finish(version);
    }
  }
  void print(ostream& out) const override {
    out << "session_save";
  }
};
}

// 按在线 MDS 支持的特性编码会话，再以实际字节数检查大小。
bool SessionMap::validate_and_encode_session(MDSRank *mds, Session *session, bufferlist& bl) {
  session->info.encode(bl, mds->mdsmap->get_up_features());
  // 恰好达到阈值也会被拒绝。
  return bl.length() < mds_session_metadata_threshold;
}

// 将表头、脏会话和待删键合成一次对象更新。
void SessionMap::save(MDSContext *onsave, version_t needv)
{
  dout(10) << __func__ << ": needv " << needv << ", v " << version << dendl;
 
  // 非零需求已被最近送写版本覆盖时复用该次写入。
  if (needv && committing >= needv) {
    // 调用方应先排除已确认的需求，此处要求确有写入在途。
    ceph_assert(committing > committed);
    // 等待者挂在实际送写版本下，完成时按该版本精确取出。
    commit_waiters[committing].push_back(onsave);
    return;
  }

  // 新写入捕获当前已应用版本，可与调用方要求的最低版本不同。
  commit_waiters[version].push_back(onsave);

  // 先记下在途边界，写成功前 committed 仍保持旧值。
  committing = version;
  SnapContext snapc;
  // 写回与加载使用相同的对象和元数据池。
  object_t oid = get_object_name();
  object_locator_t oloc(mds->get_metadata_pool());

  ObjectOperation op;

  /* Compose OSD OMAP transaction for full write */
  bufferlist header_bl;
  // 即使没有会话值需要更新，也要写入本次表版本。
  encode_header(&header_bl);
  op.omap_set_header(header_bl);

  /* If we loaded a legacy sessionmap, then erase the old data.  If
   * an old-versioned MDS tries to read it, it'll fail out safely
   * with an end_of_buffer exception */
  // 从旧格式加载后的首次保存还需移除旧数据区。
  if (loaded_legacy) {
    dout(4) << __func__ << " erasing legacy sessionmap" << dendl;
    // 截断和写入 OMAP 在同一对象操作中提交。
    op.truncate(0);
    // 组装本次操作后清除迁移标志，不等待写完成再清。
    loaded_legacy = false;  // only need to truncate once.
  }

  dout(20) << " updating keys:" << dendl;
  map<string, bufferlist> to_set;
  std::set<entity_name_t> to_blocklist;
  // 脏集合按实体去重，每个键只编码当前会话的最新内容。
  for(std::set<entity_name_t>::iterator i = dirty_sessions.begin();
      i != dirty_sessions.end(); ++i) {
    const entity_name_t name = *i;
    // 标脏后若会话被移除，移除路径应已将它移出此集合。
    Session *session = session_map[name];

    // 关闭或强制终止尚未完成时仍保存会话，已关闭及正在打开的条目跳过。
    if (session->is_open() ||
	session->is_closing() ||
	session->is_stale() ||
	session->is_killing()) {
      dout(20) << "  " << name << dendl;

      // Serialize V
      bufferlist bl;
      // 超限值不能放进本批操作，记录客户端后继续编码其他会话。
      if (!validate_and_encode_session(mds, session, bl)) {
	derr << __func__ << ": session (" << name << ") exceeds"
	     << " sesion metadata threshold - blocklisting" << dendl;
	// 延后驱逐，避免在遍历脏集合时改变会话索引。
	to_blocklist.emplace(name);
	continue;
      }

      // Serialize K
      // 将实体名序列化为与加载解析规则一致的字符串键。
      CachedStackStringStream css;
      *css << name;

      // Add to RADOS op
      // 缓存本次写入的编码快照。
      to_set[std::string(css->strv())] = bl;

      // 编码后即清除完成记录标志，等待期间的新修改可再次置位。
      session->clear_dirty_completed_requests();
    } else {
      dout(20) << "  " << name << " (ignoring)" << dendl;
    }
  }
  // 有可写值才向事务追加批量设置操作。
  if (!to_set.empty()) {
    op.omap_set(to_set);
  }

  dout(20) << " removing keys:" << dendl;
  set<string> to_remove;
  // 将已移除会话的实体名逐个转换为待删的 OMAP 键。
  for(std::set<entity_name_t>::const_iterator i = null_sessions.begin();
      i != null_sessions.end(); ++i) {
    dout(20) << "  " << *i << dendl;
    CachedStackStringStream css;
    *css << *i;
    to_remove.insert(css->str());
  }
  // 仅在有待删键时加入批量删除操作。
  if (!to_remove.empty()) {
    op.omap_rm_keys(to_remove);
  }

  // 本轮键已归入操作，之后的新变更进入下一轮集合。
  dirty_sessions.clear();
  null_sessions.clear();

  // 异步提交并绑定本次版本，返回时尚不能通知日志段写回成功。
  mds->objecter->mutate(oid, oloc, op, snapc,
			ceph::real_clock::now(),
			0,
			new C_OnFinisher(new C_IO_SM_Save(this, version),
					 mds->finisher));
  // 提交后另行发起超限客户端驱逐，版本回调不等待驱逐完成。
  apply_blocklist(to_blocklist);
  logger->inc(l_mdssm_metadata_threshold_sessions_evicted, to_blocklist.size());
}

// 对象写成功后按提交时的版本交付等待者。
void SessionMap::_save_finish(version_t v)
{
  dout(10) << "_save_finish v" << v << dendl;
  // 先发布已确认进度，使被唤醒的调用方能观察到它。
  committed = v;

  // 完成所有复用该版本写入的回调。
  finish_contexts(g_ceph_context, commit_waiters[v]);
  // 回调移交后移除该版本的等待组。
  commit_waiters.erase(v);
}


/**
 * Deserialize sessions, and update by_state index
 */
// 运行时加载旧表需要先解码，再补齐按状态访问的索引。
void SessionMap::decode_legacy(bufferlist::const_iterator &p)
{
  // Populate `sessions`
  // 存储层负责识别旧格式并恢复主表。
  SessionMapStore::decode_legacy(p);

  // Update `by_state`
  // 逐项按解码后的状态归队，供后续超时扫描使用。
  for (auto i = session_map.begin(); i != session_map.end(); ++i) {
    Session *s = i->second;
    auto by_state_entry = by_state.find(s->get_state());
    // 只在该状态首次出现时分配队列。
    if (by_state_entry == by_state.end())
      by_state_entry = by_state.emplace(s->get_state(),
					new xlist<Session*>).first;
    // 使用对象自身的节点建立索引，不复制会话。
    by_state_entry->second->push_back(&s->item_session_list);
  }
}

// 切换主状态时同步更新状态序号、队列位置和负载计数。
uint64_t SessionMap::set_state(Session *session, int s) {
  // 状态相同则保持队列位置和原有负载历史。
  if (session->state != s) {
    // 先更新状态和序号，使后续判断读取新状态。
    session->set_state(s);
    auto by_state_entry = by_state.find(s);
    // 按需创建目标状态的队列。
    if (by_state_entry == by_state.end())
      by_state_entry = by_state.emplace(s, new xlist<Session*>).first;
    // 侵入式链表会先摘下原节点，再把它放到新状态队尾。
    by_state_entry->second->push_back(&session->item_session_list);

    // 进入打开或过期状态时按当前配置重建请求负载计数器。
    if (session->is_open() || session->is_stale()) {
      session->set_load_avg_decay_rate(decay_rate);
    }

    // refresh number of sessions for states which have perf
    // couters associated
    logger->set(l_mdssm_session_open,
                get_session_count_in_state(Session::STATE_OPEN));
    logger->set(l_mdssm_session_stale,
                get_session_count_in_state(Session::STATE_STALE));
  }

  // 调用方保存返回值以识别日志等待期间被取代的状态切换。
  return session->get_state_seq();
}

// 通过首个整数区分带格式标记的旧表和更早的直接编码。
void SessionMapStore::decode_legacy(bufferlist::const_iterator& p)
{
  // 最早格式中的会话共用本次恢复的续租时间。
  auto now = clock::now();
  uint64_t pre;
  // 首字段既可能是格式哨兵，也可能就是表版本。
  decode(pre, p);
  // 全一位模式表示后面还有版本化编码封装。
  if (pre == (uint64_t)-1) {
    DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, p);
    // 此分支要求至少支持第二版记录布局。
    ceph_assert(struct_v >= 2);
    
    // 封装版本和会话表自身的版本分别读取。
    decode(version, p);
    
    // 记录以实体名开头，逐个解码直到输入耗尽。
    while (!p.end()) {
      entity_inst_t inst;
      decode(inst.name, p);
      // 先按名字查找，以保留抢先连接的会话对象。
      Session *s = get_or_add_session(inst);
      // 对尚未打开的对象补齐打开状态和负载参数。
      if (s->is_closed()) {
        s->set_state(Session::STATE_OPEN);
        s->set_load_avg_decay_rate(decay_rate);
      }
      // 从当前位置读取一条会话记录，并恢复空闲号段。
      s->decode(p);
    }

    DECODE_FINISH(p);
  } else {
    // --- old format ----
    // 没有格式哨兵时首字段就是表版本。
    version = pre;

    // this is a meaningless upper bound.  can be ignored.
    __u32 n;
    // 读取历史格式的条目数上界，实际数据可提前结束。
    decode(n, p);
    
    // 数量用尽或读到末尾都会结束循环。
    while (n-- && !p.end()) {
      // 保存记录起点，若已有同名会话则回退并向原对象重解码。
      auto p2 = p;
      // 此格式未单列实体名，需先解码临时对象才能查表。
      Session *s = new Session(ConnectionRef());
      s->info.decode(p);
      {
        auto& name = s->info.inst.name;
        // 从刚读出的实例中提取实体名作为查找键。
        auto it = session_map.find(name);
        // 已连接的对象可能带有有效连接，必须保留其身份和引用关系。
        if (it != session_map.end()) {
	  // eager client connected too fast!  aie.
	  dout(10) << " already had session for " << name << ", recovering" << dendl;
	  // 只释放临时对象，随后复用表中原对象。
	  delete s;
	  s = it->second;
	  // 回到同一记录的开头，第二次解码后仍指向下一条。
	  p = p2;
	  s->info.decode(p);
        } else {
	  // 此分支查找结果为 end()，直接解引用并不能插入新会话。
	  it->second = s;
        }
      }
      // 该格式逐条恢复打开状态、负载参数和续租时间。
      s->set_state(Session::STATE_OPEN);
      s->set_load_avg_decay_rate(decay_rate);
      s->last_cap_renew = now;
    }
  }
}

void Session::dump(Formatter *f, bool cap_dump) const
{
  f->dump_int("id", info.inst.name.num());
  f->dump_object("auth_name", info.auth_name);
  f->dump_object("entity", info.inst);
  f->dump_string("state", get_state_name());
  f->dump_int("num_leases", leases.size());
  f->dump_int("num_caps", caps.size());
  if (cap_dump) {
    f->open_array_section("caps");
    for (const auto& cap : caps) {
      f->dump_object("cap", *cap);
    }
    f->close_section();
  }
  if (is_open() || is_stale()) {
    f->dump_unsigned("request_load_avg", get_load_avg());
  }
  f->dump_float("uptime", get_session_uptime());
  f->dump_unsigned("requests_in_flight", get_request_count());
  f->dump_unsigned("num_completed_requests", get_num_completed_requests());
  f->dump_unsigned("num_completed_flushes", get_num_completed_flushes());
  f->dump_bool("reconnecting", reconnecting);
  f->dump_int("importing_count", importing_count);
  f->dump_object("recall_caps", recall_caps);
  f->dump_object("release_caps", release_caps);
  f->dump_object("recall_caps_throttle", recall_caps_throttle);
  f->dump_object("recall_caps_throttle2o", recall_caps_throttle2o);
  f->dump_object("session_cache_liveness", session_cache_liveness);
  f->dump_object("cap_acquisition", cap_acquisition);

  f->dump_unsigned("last_trim_completed_requests_tid", last_trim_completed_requests_tid);
  f->dump_unsigned("last_trim_completed_flushes_tid", last_trim_completed_flushes_tid);

  f->open_array_section("delegated_inos");
  for (const auto& [start, len] : delegated_inos) {
    f->open_object_section("ino_range");
    f->dump_stream("start") << start;
    f->dump_unsigned("length", len);
    f->close_section();
  }
  f->close_section();

  info.dump(f);
}

void SessionMapStore::dump(Formatter *f) const
{
  f->open_array_section("sessions");
  for (const auto& p : session_map) {
    f->dump_object("session", *p.second);
  }
  f->close_section(); // Sessions
}

// 按实体名复用对象或为尚未连接的客户端建立主表条目。
Session* SessionMapStore::get_or_add_session(const entity_inst_t& i) {
  Session *s;
  auto session_map_entry = session_map.find(i.name);
  // 命中时保留现有连接和续租时间。
  if (session_map_entry != session_map.end()) {
    s = session_map_entry->second;
  } else {
    // 恢复或导入可先于网络连接，先建立空连接会话。
    s = session_map[i.name] = new Session(ConnectionRef());
    // 用调用方提供的实例补齐新会话身份。
    s->info.inst = i;
    // 给新条目设置续租起点，避免从零时刻计算超时。
    s->last_cap_renew = Session::clock::now();
    // 离线使用存储层时可能没有计数器。
    if (logger) {
      logger->set(l_mdssm_session_count, session_map.size());
      logger->inc(l_mdssm_session_add);
    }
  }

  return s;
}

std::list<SessionMapStore> SessionMapStore::generate_test_instances()
{
  std::list<SessionMapStore> ls;
  // pretty boring for now
  ls.push_back(SessionMapStore());
  return ls;
}

// 清空主表时沿用正常移除流程，为后续写回保留删键信息。
void SessionMap::wipe()
{
  dout(1) << "wipe start" << dendl;
  dump();
  // 每次移除都会修改主表，下一轮重新取当前首项。
  while (!session_map.empty()) {
    Session *s = session_map.begin()->second;
    // 统一摘除状态索引并归还表持有的引用。
    remove_session(s);
  }
  // 整批清空只占一个新版本，从已投影边界继续递增。
  version = ++projected;
  dout(1) << "wipe result" << dendl;
  dump();
  dout(1) << "wipe done" << dendl;
}

// 丢弃所有会话的预分配号段，但保留会话本身。
void SessionMap::wipe_ino_prealloc()
{
  // 对每个会话同时清理三类运行时号段和持久集合。
  for (auto p = session_map.begin();  p != session_map.end();  ++p) {
    p->second->pending_prealloc_inos.clear();
    p->second->free_prealloc_inos.clear();
    p->second->delegated_inos.clear();
    // 清除编码来源，避免以后重建出已经放弃的号码。
    p->second->info.prealloc_inos.clear();
  }
  // 从已应用版本推进一次并对齐投影，此处没有逐项标脏。
  projected = ++version;
}

// 将外部已创建的会话登记到主表与状态索引。
void SessionMap::add_session(Session *s)
{
  dout(10) << __func__ << " s=" << s << " name=" << s->info.inst.name << dendl;

  // 同名会话不能直接覆盖，否则旧节点和引用将失去对应关系。
  ceph_assert(session_map.count(s->info.inst.name) == 0);
  // 使用连接或恢复流程填好的实体名建立索引。
  session_map[s->info.inst.name] = s;
  auto by_state_entry = by_state.find(s->state);
  // 首次使用该状态时分配队列。
  if (by_state_entry == by_state.end())
    by_state_entry = by_state.emplace(s->state, new xlist<Session*>).first;
  // 新加入的会话排在该状态队尾。
  by_state_entry->second->push_back(&s->item_session_list);
  // 表额外持有一个引用，调用方释放自身引用后对象仍可用。
  s->get();

  // 更新均值时表大小已经包含新成员。
  update_average_birth_time(*s);

  logger->set(l_mdssm_session_count, session_map.size());
  logger->inc(l_mdssm_session_add);
}

// 移除运行时索引，将持久删除留给下一次版本写回。
void SessionMap::remove_session(Session *s)
{
  dout(10) << __func__ << " s=" << s << " name=" << s->info.inst.name << dendl;

  // 均值计算需要移除前的原始会话数。
  update_average_birth_time(*s, false);

  // 零下界清空该会话的普通请求去重记录。
  s->trim_completed_requests(0);
  // 先从状态队列摘链，避免超时扫描再取得此会话。
  s->item_session_list.remove_myself();
  // 兼容性集合也保存裸指针，必须在释放前清除。
  broken_root_squash_clients.erase(s);
  // 取消按实体名访问的入口。
  session_map.erase(s->info.inst.name);
  // 本轮不能再编码已移除的会话，改为登记删除同名键。
  dirty_sessions.erase(s->info.inst.name);
  null_sessions.insert(s->info.inst.name);
  // 放回主表引用后对象可能立即析构。
  s->put();

  logger->set(l_mdssm_session_count, session_map.size());
  logger->inc(l_mdssm_session_remove);
}

// 续租时刷新时间并将本会话排到同状态的其他会话之后。
void SessionMap::touch_session(Session *session)
{
  dout(10) << __func__ << " s=" << session << " name=" << session->info.inst.name << dendl;

  // Move to the back of the session list for this state (should
  // already be on a list courtesy of add_session and set_state)
  // 此路径要求会话已经入队，不能替代首次登记。
  ceph_assert(session->item_session_list.is_on_list());
  auto by_state_entry = by_state.find(session->state);
  // 找不到当前状态队列时补建容器。
  if (by_state_entry == by_state.end())
    by_state_entry = by_state.emplace(session->state,
				      new xlist<Session*>).first;
  // 移动已有节点，使队首继续作为最老候选者。
  by_state_entry->second->push_back(&session->item_session_list);

  // 用本地单调时钟记录续租时刻。
  session->last_cap_renew = clock::now();
}

// 合并同名脏键，并在允许时控制单次 OMAP 更新规模。
void SessionMap::_mark_dirty(Session *s, bool may_save)
{
  // 重复标脏无需增加键数，外层仍会推进版本。
  if (dirty_sessions.count(s->info.inst.name))
    return;

  // 新键将使批次超限时先送写旧批次，重放等路径可禁止中途保存。
  if (may_save &&
      dirty_sessions.size() >= g_conf()->mds_sessionmap_keys_per_op) {
    // Pre-empt the usual save() call from journal segment trim, in
    // order to avoid building up an oversized OMAP update operation
    // from too many sessions modified at once
    // 此时尚未计入新变更，提交的是此前的表版本。
    save(new C_MDSInternalNoop, version);
  }

  // 同名会话重新生效时撤销尚未送出的删除。
  null_sessions.erase(s->info.inst.name);
  // 新键归入接下来需要保存的批次。
  dirty_sessions.insert(s->info.inst.name);
}

// 日志生效后按全局顺序确认一次会话投影。
void SessionMap::mark_dirty(Session *s, bool may_save)
{
  dout(20) << __func__ << " s=" << s << " name=" << s->info.inst.name
    << " v=" << version << dendl;

  // 先处理可能触发的旧批次写回，避免旧批次头带上新版本。
  _mark_dirty(s, may_save);
  // 即使键已在脏集合中，每次日志变更仍占一个版本。
  version++;
  // 与本会话投影队首核对，检测乱序或漏掉的确认。
  s->pop_pv(version);
}

// 重放直接应用日志记录，无需等待新的日志完成回调。
void SessionMap::replay_dirty_session(Session *s)
{
  dout(20) << __func__ << " s=" << s << " name=" << s->info.inst.name
    << " v=" << version << dendl;

  // 禁止在恢复途中因脏键数量达到上限而提前保存。
  _mark_dirty(s, false);

  // 重放没有对应的投影队列项，直接同步两条版本进度。
  replay_advance_version();
}

// 补记一次日志版本，即使原会话已不在表中也能保持顺序。
void SessionMap::replay_advance_version()
{
  version++;
  // 后续新投影从此次重放后的版本开始。
  projected = version;
}

// 重放批量强制打开事件，跳过已经随先前写回保存的前缀。
void SessionMap::replay_open_sessions(version_t event_cmapv,
			    map<client_t,entity_inst_t>& client_map,
			    map<client_t,client_metadata_t>& client_metadata_map)
{
  unsigned already_saved;

  // 若每个客户端占一个版本仍补不齐差额，说明事件与表版本不一致。
  if (version + client_map.size() < event_cmapv)
    goto bad;

  // Server::finish_force_open_sessions() marks sessions dirty one by one.
  // Marking a session dirty may flush all existing dirty sessions. So it's
  // possible that some sessions are already saved in sessionmap.
  // 事件结束版本减当前版本得到待重放数，其余为已保存数。
  already_saved = client_map.size() - (event_cmapv - version);
  // 按客户端映射顺序重走原来的逐会话标脏次序。
  for (const auto& p : client_map) {
    // 使用事件中的实例恢复缺失条目。
    Session *s = get_or_add_session(p.second);
    auto q = client_metadata_map.find(p.first);
    // 事件附带元数据时先合并，已保存的前缀也执行此步。
    if (q != client_metadata_map.end())
      s->info.client_metadata.merge(q->second);

    // 前缀中的会话已经占过版本，不能再次标脏推进。
    if (already_saved > 0) {
      // 应已保存却仍处于关闭态，无法按已恢复前缀解释。
      if (s->is_closed())
	goto bad;

      // 消耗一个已保存名额后直接检查下一项。
      --already_saved;
      continue;
    }

    // 剩余会话需补齐打开状态及其状态索引。
    set_state(s, Session::STATE_OPEN);
    // 每个未保存条目只补记一次版本。
    replay_dirty_session(s);
  }
  return;

bad:
  mds->clog->error() << "error replaying open sessions(" << client_map.size()
		     << ") sessionmap v " << event_cmapv << " table " << version;
  // 仅显式允许清空会话时才能继续这条不一致恢复路径。
  ceph_assert(g_conf()->mds_wipe_sessions);
  // 清除现有会话后，以事件结束版本重新对齐进度。
  mds->sessionmap.wipe();
  mds->sessionmap.set_version(event_cmapv);
}

// 在提交日志前为这次会话修改预留全表版本。
version_t SessionMap::mark_projected(Session *s)
{
  dout(20) << __func__ << " s=" << s << " name=" << s->info.inst.name
    << " pv=" << projected << " -> " << projected + 1 << dendl;
  // 不同会话共享同一个递增序列。
  ++projected;
  // 本会话只保存属于自己的版本，供 mark_dirty 逐个核对。
  s->push_pv(projected);
  // 返回预留值供日志事件记录，尚未改变已应用版本。
  return projected;
}

namespace {
// 额外写回只完成所属批次的子回调，不更新表头版本。
class C_IO_SM_Save_One : public SessionMapIOContext {
  // 由日志段汇聚器创建，每个实际提交的批次持有一个。
  MDSContext *on_safe;
public:
  // 将子回调保留到对象写入返回。
  C_IO_SM_Save_One(SessionMap *cm, MDSContext *on_safe_)
    : SessionMapIOContext(cm), on_safe(on_safe_) {}
  // 根据写结果决定能否向汇聚器报告完成。
  void finish(int r) override {
    // 失败交给 MDS 写错误策略，此处不报告该批成功也不自行重试。
    if (r != 0) {
      get_mds()->handle_write_error(r);
    } else {
      // 成功后完成本批子回调，其他批次仍可能在途。
      on_safe->complete(r);
    }
  }
  void print(ostream& out) const override {
    out << "session_save_one";
  }
};
}


// 日志段过期前，单独保存未纳入版本写回的完成记录变更。
void SessionMap::save_if_dirty(const std::set<entity_name_t> &tgt_sessions,
                               MDSGatherBuilder *gather_bld)
{
  // 每个实际发出的对象操作都要有可登记的汇聚器。
  ceph_assert(gather_bld != NULL);

  // 将超限驱逐对象与待写编码分开收集。
  std::set<entity_name_t> to_blocklist;
  std::map<entity_name_t, bufferlist> write_sessions;

  // Decide which sessions require a write
  // 只检查日志段记录的目标实体，无需扫描整张会话表。
  for (std::set<entity_name_t>::iterator i = tgt_sessions.begin();
       i != tgt_sessions.end(); ++i) {
    const entity_name_t &session_id = *i;

    // 已移除的会话不能因旧日志段引用而重新创建。
    if (session_map.count(session_id) == 0) {
      // Session isn't around any more, never mind.
      continue;
    }

    Session *session = session_map[session_id];
    // 完成记录没有待写变动时跳过本轮额外写入。
    if (!session->has_dirty_completed_requests()) {
      // Session hasn't had completed_requests
      // modified since last write, no need to
      // write it now.
      continue;
    }

    // 已纳入正常版本写回的会话无需再提交一次。
    if (dirty_sessions.count(session_id) > 0) {
      // Session is already dirtied, will be written, no
      // need to pre-empt that.
      continue;
    }

    // Serialize V
    bufferlist bl;
    // 与整表写回执行相同的单值字节限制。
    if (!validate_and_encode_session(mds, session, bl)) {
      derr << __func__ << ": session (" << session_id << ") exceeds"
	   << " sesion metadata threshold - blocklisting" << dendl;
      // 只登记驱逐对象，不让该值中断其他会话写回。
      to_blocklist.emplace(session_id);
      continue;
    }

    // Okay, passed all our checks, now we write
    // this session out.  The version we write
    // into the OMAP may now be higher-versioned
    // than the version in the header, but that's
    // okay because it's never a problem to have
    // an overly-fresh copy of a session.
    // 保留编码快照，允许单个会话内容领先于表头版本。
    write_sessions.emplace(session_id, std::move(bl));
    // 清除本次快照涵盖的标志，后续修改可重新置位。
    session->clear_dirty_completed_requests();
  }

  dout(4) << __func__ << ": writing " << write_sessions.size() << dendl;

  // Batch writes into mds_sessionmap_keys_per_op
  // 每批上限按键数计算，下面的取模要求该值非零。
  const uint32_t kpo = g_conf()->mds_sessionmap_keys_per_op;
  map<string, bufferlist> to_set;

  // 用从零开始的全局下标判断批次边界。
  uint32_t i = 0;
  // 按实体名逐条将已通过校验的快照加入当前批次。
  for (auto &[session_id, bl] : write_sessions) {
    // Serialize K
    CachedStackStringStream css;
    *css << session_id;

    // Add to RADOS op
    // 将编码缓冲区移入按持久字符串键组织的集合。
    to_set[css->str()] = std::move(bl);

    // Complete this write transaction?
    // 凑满一批或到达最后一条时提交，尾批无需填满。
    if (i == write_sessions.size() - 1
        || i % kpo == kpo - 1) {
      ObjectOperation op;
      // 本次只写键值，不推进 OMAP 头和全表提交版本。
      op.omap_set(to_set);
      // 操作已收录本批内容，清空容器以接收下一批。
      to_set.clear(); // clear to start a new transaction      

      SnapContext snapc;
      // 所有批次仍写向同一个会话表对象。
      object_t oid = get_object_name();
      object_locator_t oloc(mds->get_metadata_pool());
      // 每批只申请一个子回调，没有待写项时不会增加等待数。
      MDSContext *on_safe = gather_bld->new_sub();
      // 异步提交后继续组装下一批，成功通知经 Finisher 送回汇聚器。
      mds->objecter->mutate(oid, oloc, op, snapc,
			    ceph::real_clock::now(), 0,
			    new C_OnFinisher(
			      new C_IO_SM_Save_One(this, on_safe),
			      mds->finisher));
    }
    // 跨批次连续计数，使最后一项判断覆盖不足上限的尾批。
    ++i;
  }

  // 驱逐使用独立的汇聚器，与日志段等待的对象写分开。
  apply_blocklist(to_blocklist);
  logger->inc(l_mdssm_metadata_threshold_sessions_evicted, to_blocklist.size());
}

// =================
// Session

#undef dout_prefix
#define dout_prefix *_dout << "Session "

/**
 * Calculate the length of the `requests` member list,
 * because elist does not have a size() method.
 *
 * O(N) runtime.
 */
// 统计仍挂在会话上的请求，已完成事务另由去重表记录。
size_t Session::get_request_count() const
{
  size_t result = 0;
  // 逐节点计数，调用期间需保持请求链可遍历。
  for (auto p = requests.begin(); !p.end(); ++p)
    ++result;
  return result;
}

/**
 * Capped in response to a CEPH_MSG_CLIENT_CAPRELEASE message,
 * with n_caps equal to the number of caps that were released
 * in the message.  Used to update state about how many caps a
 * client has released since it was last instructed to RECALL_STATE.
 */
// Locker 按客户端释放消息携带的能力条目数反馈召回进度。
void Session::notify_cap_release(size_t n_caps)
{
  // 先转为有符号浮点数再取负，避免无符号取负后变成大正数。
  recall_caps.hit(-(double)n_caps);
  // 单独累计释放量，便于与近期召回量对照。
  release_caps.hit(n_caps);
}

/**
 * Called when a CEPH_MSG_CLIENT_SESSION->CEPH_SESSION_RECALL_STATE
 * message is sent to the client.  Update our recall-related state
 * in order to generate health metrics if the session doesn't see
 * a commensurate number of calls to ::notify_cap_release
 */
// Server 发送召回时传入期望保留的能力数，返回本轮召回统计的增量。
uint64_t Session::notify_recall_sent(size_t new_limit)
{
  // 以发送时本会话的实际持有数为基准。
  const auto num_caps = caps.size();
  // 调用方只应在目标低于现有数量时要求归还。
  ceph_assert(new_limit < num_caps);  // Behaviour of Server::recall_client_state
  // 差额是本次要求释放的数量，尚未收到客户端确认。
  const auto count = num_caps-new_limit;
  uint64_t new_change;
  // 比较保存的基准与目标，本函数没有把新目标写回 recall_limit。
  if (recall_limit != new_limit) {
    new_change = count;
  } else {
    // 目标等于基准时返回零，会话级计量仍按完整差额执行。
    new_change = 0; /* no change! */
  }

  /* Always hit the session counter as a RECALL message is still sent to the
   * client and we do not want the MDS to burn its global counter tokens on a
   * session that is not releasing caps (i.e. allow the session counter to
   * throttle future RECALL messages).
   */
  // 两级会话节流都按本次要求释放的全量计入。
  recall_caps_throttle.hit(count);
  recall_caps_throttle2o.hit(count);
  // 召回余额在收到释放消息后由 notify_cap_release 抵扣。
  recall_caps.hit(count);
  // Server 将返回值计入本轮结果，全局节流另按召回数量记账。
  return new_change;
}

/**
 * Use client metadata to generate a somewhat-friendlier
 * name for the client than its session ID.
 *
 * This is *not* guaranteed to be unique, and any machine
 * consumers of session-related output should always use
 * the session ID as a primary capacity and use this only
 * as a presentation hint.
 */
// 从客户端元数据派生便于识别的名称，不改变查表身份。
void Session::_update_human_name()
{
  auto info_client_metadata_entry = info.client_metadata.find("hostname");
  // 存在主机名时优先用它构造显示名。
  if (info_client_metadata_entry != info.client_metadata.end()) {
    // Happy path, refer to clients by hostname
    human_name = info_client_metadata_entry->second;
    // 非默认认证标识可帮助区分同一主机上的客户端。
    if (!info.auth_name.has_default_id()) {
      // When a non-default entity ID is set by the user, assume they
      // would like to see it in references to the client, if it's
      // reasonable short.  Limit the length because we don't want
      // to put e.g. uuid-generated names into a "human readable"
      // rendering.
      const int arbitrarily_short = 16;
      // 只追加短于十六字节的标识，避免过长名称。
      if (info.auth_name.get_id().size() < arbitrarily_short) {
        human_name += std::string(":") + info.auth_name.get_id();
      }
    }
  } else {
    // Fallback, refer to clients by ID e.g. client.4567
    // 没有主机名时退回实体编号。
    human_name = stringify(info.inst.name.num());
  }
}

// 从持久会话记录恢复运行时可推导的字段。
void Session::decode(bufferlist::const_iterator &p)
{
  // 先读入身份、完成历史和预分配号段。
  info.decode(p);

  // 以持久范围重建本地空闲集合，委托划分不在此重新分配。
  free_prealloc_inos = info.prealloc_inos;

  // 根据刚恢复的元数据重新生成显示名。
  _update_human_name();
}

// 在 Server 给出的访问掩码下检查布局兼容性与会话授权。
int Session::check_access(std::string_view fs_name, CInode *in, unsigned mask,
			  int caller_uid, int caller_gid,
			  const vector<uint64_t> *caller_gid_list,
			  int new_uid, int new_gid,
                          bool check_quarantine_access)
{
  dout(20) << __func__ << ": " << *in
           << " caller_uid=" << caller_uid
           << " caller_gid=" << caller_gid
           << " caller_gid_list=" << *caller_gid_list
           << dendl;

  /*
   * The path only matters to a grant limited to one.  Building it walks
   * every ancestor dentry, which is a real cost when done for each request,
   * so skip it for the common unrestricted caps ("allow *", "allow rw").
   */
  // 只有授权规则涉及路径时才需要沿目录项向上查找。
  const bool need_path = auth_caps.path_restricted();
  string path;
  // 基础 inode 跳过父目录检查，后面仍可按需构造路径。
  if (need_path && !in->is_base()) {
    // 沿投影父目录项查找，考虑尚未完全应用的目录关系。
    auto* dn = in->get_projected_parent_dn();
    // 从目录项所属目录分片取得父目录 inode。
    auto* pdiri = dn->get_dir()->get_inode();
    // 仅在有父目录对象时检查是否已移入 stray。
    if (pdiri) {
      // 被摘除的 inode 可能已经挂到内部暂存目录。
      if (pdiri->is_stray()) {
        // 用摘除前保存的路径匹配授权，避免拿内部暂存路径判权。
        path = in->get_projected_inode()->stray_prior_path;
      // 父目录不是基础 inode 时还可向上检查一层。
      } else if (!pdiri->is_base()) {
        /* is the pdiri in the stray (is this inode in a snapshotted deleted directory?) */
        // 快照中的子项可能仍在已被摘除的目录下。
        auto* gpdiri = pdiri->get_projected_parent_dn()->get_dir()->get_inode();
        /* stray_prior_path will not necessarily be part of the inode because
         * it's set on unlink but that happens after the snapshot, naturally.
         * We need to construct it manually.
         */
        // 若父目录已移入暂存目录，子项自身可能没有原路径记录。
        if (gpdiri->is_stray()) {
          /* just check access on the parent dir */
          // 此时按父目录摘除前的路径检查权限。
          path = pdiri->get_projected_inode()->stray_prior_path;
        }
      }
    }
  }

  string trimmed_path = "";
  // 无路径限制时保留空路径，后续身份和操作权限仍需校验。
  if (!need_path) {
    dout(20) << __func__ << " caps not path restricted" << dendl;
  // 已找到原路径时不再用当前目录树覆盖它。
  } else if (!path.empty()) {
    dout(20) << __func__ << " stray_prior_path " << path << dendl;
  } else {
    // 没有可用的历史路径，才沿投影目录关系构造完整路径。
    in->make_path_string(path, true);
    /* Log only 10 final components fo the path to since logging entire
     * path is not useful and also reduces readability. */
    dout(20) << __func__ << " path " << get_trimmed_path_str(path) << dendl;
  }
  // 非空路径去掉开头的斜杠，转换为授权规则使用的相对形式。
  if (path.length())
    path = path.substr(1);    // drop leading /
  // is_capable() logs this at level 10
  // 仅为日志准备截短的副本，授权仍收到完整相对路径。
  if (g_conf()->subsys.should_gather<ceph_subsys_mds, 10>())
    trimmed_path = get_trimmed_path_str(path);

  // 属主、模式和布局取自当前 inode，区别于上面用于寻路的投影关系。
  const auto& inode = in->get_inode();
  // 目录布局指定池命名空间时，连接对端必须理解第二版文件布局。
  if (in->is_dir() &&
      inode->has_layout() &&
      inode->layout.pool_ns.length() &&
      !connection->has_feature(CEPH_FEATURE_FS_FILE_LAYOUT_V2)) {
    dout(10) << __func__ << " client doesn't support FS_FILE_LAYOUT_V2" << dendl;
    // 协议特性不足单独返回 I/O 错误，调用方据此结束请求。
    return -EIO;
  }

  // 同时传入文件系统、完整路径、属主模式、调用者及其附加组和访问掩码。
  if (!auth_caps.is_capable(fs_name, path, inode->uid, inode->gid, inode->mode,
			    caller_uid, caller_gid, caller_gid_list, mask,
			    // 授权还要核对目标属主和客户端地址，启用隔离检查时只接受带隔离权限的规则。
			    new_uid, new_gid, info.inst.addr, trimmed_path,
                            check_quarantine_access)) {
    // 授权不满足时由 Server 将拒绝访问的错误回给请求方。
    return -EACCES;
  }
  // 检查通过只允许调用方继续操作，此处不发放 inode 能力。
  return 0;
}

// track total and per session load
// 统计全表和单个会话的请求负载。
void SessionMap::hit_session(Session *session) {
  // 平均值分母包含过渡态与过期会话，排除已关闭条目。
  uint64_t sessions = get_session_count_in_state(Session::STATE_OPENING) +
                      get_session_count_in_state(Session::STATE_OPEN) +
                      get_session_count_in_state(Session::STATE_STALE) +
                      get_session_count_in_state(Session::STATE_CLOSING) +
                      get_session_count_in_state(Session::STATE_KILLING);
  // 记录请求时必须至少有一个未关闭会话。
  ceph_assert(sessions != 0);

  // 先将当前请求计入全表衰减值，再计算平均值。
  double total_load = total_load_avg.hit();
  double avg_load = total_load / sessions;

  logger->set(l_mdssm_total_load, (uint64_t)total_load);
  logger->set(l_mdssm_avg_load, (uint64_t)avg_load);

  // 单会话只对本次请求所属的对象记一次。
  session->hit_session();
}

// 按发生变更的配置键分别更新计量参数和写回阈值。
void SessionMap::handle_conf_change(const std::set<std::string>& changed)
{
  // 会话级更新仅遍历打开及过期队列，跳过其他过渡态。
  auto apply_to_open_sessions = [this](auto f) {
    // 存在打开队列时对其中每个会话应用本项更新。
    if (auto it = by_state.find(Session::STATE_OPEN); it != by_state.end()) {
      for (const auto &session : *(it->second)) {
        f(session);
      }
    }
    // 过期会话仍保留缓存和能力，也要更新同一参数。
    if (auto it = by_state.find(Session::STATE_STALE); it != by_state.end()) {
      for (const auto &session : *(it->second)) {
        f(session);
      }
    }
  };

  // 请求负载参数改变时同步重建全表与会话计数器。
  if (changed.count("mds_request_load_average_decay_rate")) {
    auto d = g_conf().get_val<double>("mds_request_load_average_decay_rate");

    // 保留新参数，后续打开的会话也要使用它。
    decay_rate = d;
    // 重建会丢弃原有全表采样。
    total_load_avg = DecayCounter(d);

    auto mut = [d](auto s) {
      s->set_load_avg_decay_rate(d);
    };
    // 将相同衰减参数用于两类现有会话。
    apply_to_open_sessions(mut);
  }
  // 召回限速参数只影响可配置的那一级节流。
  if (changed.count("mds_recall_max_decay_rate")) {
    auto d = g_conf().get_val<double>("mds_recall_max_decay_rate");
    auto mut = [d](auto s) {
      // 重建该会话的召回节流计数，固定参数的另一级保持不变。
      s->recall_caps_throttle = DecayCounter(d);
    };
    apply_to_open_sessions(mut);
  }
  // 告警衰减参数同时控制召回余额和实际释放量。
  if (changed.count("mds_recall_warning_decay_rate")) {
    auto d = g_conf().get_val<double>("mds_recall_warning_decay_rate");
    auto mut = [d](auto s) {
      // 两个计数器从同一起点重新累计。
      s->recall_caps = DecayCounter(d);
      s->release_caps = DecayCounter(d);
    };
    apply_to_open_sessions(mut);
  }
  // 缓存活跃度参数变化时需要为现存能力补入初值。
  if (changed.count("mds_session_cache_liveness_decay_rate")) {
    auto d = g_conf().get_val<double>("mds_session_cache_liveness_decay_rate");
    auto mut = [d](auto s) {
      s->session_cache_liveness = DecayCounter(d);
      // 以持有能力数作为活跃度起点，避免清零后立即触发回收。
      s->session_cache_liveness.hit(s->caps.size()); /* so the MDS doesn't immediately start trimming a new session */
    };
    apply_to_open_sessions(mut);
  }
  // 目录读取的能力获取速度使用独立衰减参数。
  if (changed.count("mds_session_cap_acquisition_decay_rate")) {
    auto d = g_conf().get_val<double>("mds_session_cap_acquisition_decay_rate");
    auto mut = [d](auto s) {
      // 重新累计获取量，不改变已经发出的能力。
      s->cap_acquisition = DecayCounter(d);
    };
    apply_to_open_sessions(mut);
  }

  // 大小限制变更只更新后续编码检查的阈值，此处不扫描驱逐。
  if (changed.count("mds_session_metadata_threshold")) {
    mds_session_metadata_threshold = g_conf().get_val<Option::size_t>("mds_session_metadata_threshold");
  }
}

// 用当前单调时间减去平均创建时间，得到平均存续秒数。
void SessionMap::update_average_session_age() {
  // 空表没有可用均值，保留上次统计结果。
  if (!session_map.size()) {
    return;
  }

  double avg_uptime = std::chrono::duration<double>(clock::now()-avg_birth_time).count();
  // 上报时只保留整秒。
  logger->set(l_mdssm_avg_session_uptime, (uint64_t)avg_uptime);
}

// 为编码超限的会话发起异步驱逐，是否加入阻止列表取决于配置。
void SessionMap::apply_blocklist(const std::set<entity_name_t>& victims) {
  // 没有超限会话就无需创建汇聚回调。
  if (victims.empty()) {
    return;
  }

  // 驱逐完成后无需再通知保存者，使用独立的空收尾回调。
  C_GatherBuilder gather(g_ceph_context, new C_MDSInternalNoop);
  // 每个去重后的实体编号对应一次驱逐尝试。
  for (auto &victim : victims) {
    CachedStackStringStream css;
    // 在持有 MDS 锁时以非等待方式调用，登记子回调但不检查同步返回值。
    mds->evict_client(victim.num(), false, g_conf()->mds_session_blocklist_on_evict, *css,
		      gather.new_sub());
  }
  // 所有子项登记后再激活汇聚，不在此处等待客户端退出。
  gather.activate();
}

int SessionFilter::parse(
    const std::vector<std::string> &args,
    std::ostream *ss)
{
  ceph_assert(ss != NULL);

  for (const auto &s : args) {
    dout(20) << __func__ << " parsing filter '" << s << "'" << dendl;

    auto eq = s.find("=");
    if (eq == std::string::npos || eq == s.size()) {
      // allow this to be a bare id for compatibility with pre-octopus asok
      // 'session evict'.
      std::string err;
      id = strict_strtoll(s.c_str(), 10, &err);
      if (!err.empty()) {
	*ss << "Invalid filter '" << s << "'";
	return -EINVAL;
      }
      return 0;
    }

    // Keys that start with this are to be taken as referring
    // to freeform client metadata fields.
    const std::string metadata_prefix("client_metadata.");

    auto k = s.substr(0, eq);
    auto v = s.substr(eq + 1);

    dout(20) << __func__ << " parsed k='" << k << "', v='" << v << "'" << dendl;

    if (k.compare(0, metadata_prefix.size(), metadata_prefix) == 0
        && k.size() > metadata_prefix.size()) {
      // Filter on arbitrary metadata key (no fixed schema for this,
      // so anything after the dot is a valid field to filter on)
      auto metadata_key = k.substr(metadata_prefix.size());
      metadata.insert(std::make_pair(metadata_key, v));
    } else if (k == "auth_name") {
      // Filter on client entity name
      auth_name = v;
    } else if (k == "state") {
      state = v;
    } else if (k == "id") {
      std::string err;
      if (v == "*") {
        // evict all clients , by default id set to 0
        return 0;
      } else {
        try {
          if (!std::stoi(v)) {
            *ss << "Invalid value";
            return -EINVAL; } 
          } catch (...) {
            *ss << "Invalid input";
            return -EINVAL;
          }
        }
      id = strict_strtoll(v.c_str(), 10, &err);
      if (!err.empty()) {
        *ss << err;
        return -EINVAL;
      }
    } else if (k == "reconnecting") {

      /**
       * Strict boolean parser.  Allow true/false/0/1.
       * Anything else is -EINVAL.
       */
      auto is_true = [](std::string_view bstr, bool *out) -> bool
      {
        ceph_assert(out != nullptr);

        if (bstr == "true" || bstr == "1") {
          *out = true;
          return 0;
        } else if (bstr == "false" || bstr == "0") {
          *out = false;
          return 0;
        } else {
          return -EINVAL;
        }
      };

      bool bval;
      int r = is_true(v, &bval);
      if (r == 0) {
        set_reconnecting(bval);
      } else {
        *ss << "Invalid boolean value '" << v << "'";
        return -EINVAL;
      }
    } else {
      *ss << "Invalid filter key '" << k << "'";
      return -EINVAL;
    }
  }

  return 0;
}

bool SessionFilter::match(
    const Session &session,
    std::function<bool(client_t)> is_reconnecting) const
{
  for (const auto &m : metadata) {
    const auto &k = m.first;
    const auto &v = m.second;
    auto it = session.info.client_metadata.find(k);
    if (it == session.info.client_metadata.end()) {
      return false;
    }
    if (it->second != v) {
      return false;
    }
  }

  if (!auth_name.empty() && auth_name != session.info.auth_name.get_id()) {
    return false;
  }

  if (!state.empty() && state != session.get_state_name()) {
    return false;
  }

  if (id != 0 && id != session.info.inst.name.num()) {
    return false;
  }

  if (reconnecting.first) {
    const bool am_reconnecting = is_reconnecting(session.info.inst.name.num());
    if (reconnecting.second != am_reconnecting) {
      return false;
    }
  }

  return true;
}

std::ostream& operator<<(std::ostream &out, const Session &s)
{
 if (s.get_human_name() == stringify(s.get_client())) {
   out << s.get_human_name();
 } else {
   out << s.get_human_name() << " (" << std::dec << s.get_client() << ")";
 }
 return out;
}

