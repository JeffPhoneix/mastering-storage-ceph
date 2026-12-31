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

#ifndef CEPH_MDS_SESSIONMAP_H
#define CEPH_MDS_SESSIONMAP_H

#include <deque>
#include <functional>
#include <list>
#include <map>
#include <ostream>
#include <set>
#include <string>
#include <unordered_map>

#include "include/ceph_assert.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/Context.h"
#include "include/xlist.h"
#include "include/elist.h"
#include "include/interval_set.h"
#include "include/object.h" // for object_t
#include "mdstypes.h" // for session_info_t
#include "metareqid_t.h"
#include "mds/MDSAuthCaps.h"
#include "common/ceph_time.h" // for ceph::coarse_mono_{clock,time}
#include "common/DecayCounter.h"
#include "common/RefCountedObj.h"

#include "msg/Connection.h" // for ConnectionRef
#include "msg/Message.h"

// 会话用请求内嵌的链表节点跟踪在途操作。
struct MDRequestImpl;
class MDSContext;
class C_MDSInternalNoop;
// 每批异步写占一个子回调，日志段通过汇聚对象等待这些写完成。
using MDSGather = C_GatherBase<MDSContext, C_MDSInternalNoop>;
// 调用方按实际提交的批次数创建子回调。
using MDSGatherBuilder = C_GatherBuilderBase<MDSContext, MDSGather>;

enum {
  l_mdssm_first = 5500,
  l_mdssm_session_count,
  l_mdssm_session_add,
  l_mdssm_session_remove,
  l_mdssm_session_open,
  l_mdssm_session_stale,
  l_mdssm_total_load,
  l_mdssm_avg_load,
  l_mdssm_avg_session_uptime,
  l_mdssm_metadata_threshold_sessions_evicted,
  l_mdssm_last,
};

struct ClientLease;
class Capability;
class CInode;

/* 
 * session
 */

// 一个会话保存客户端身份和去重记录，连接断开后仍可由会话表持有。
class Session : public RefCountedObject {
  // -- state etc --
public:
  /*
                    
        <deleted> <-- closed <------------+
             ^         |                  |
             |         v                  |
          killing <-- opening <----+      |
             ^         |           |      |
             |         v           |      |
           stale <--> open --> closing ---+

    + additional dimension of 'importing' (with counter)

  */

  // 会话超时按单调时钟计算，不受系统时间校准影响。
  using clock = ceph::coarse_mono_clock;
  // 续租和创建时间使用同一时钟的时间点。
  using time = ceph::coarse_mono_time;

  // 开关会话的日志写入有独立过渡态，导入计数可与这些状态并存。
  enum {
    // 新建对象尚未打开，关闭后也可暂时留在表中。
    STATE_CLOSED = 0,
    // 打开操作正在等待日志确认。
    STATE_OPENING = 1,   // journaling open
    // 可按已打开会话处理客户端请求。
    STATE_OPEN = 2,
    // 关闭操作已启动，写回仍可能需要保留原记录。
    STATE_CLOSING = 3,   // journaling close
    // 续租过期后保留会话，客户端可恢复活跃。
    STATE_STALE = 4,
    // 强制终止已启动，直到移除才登记删除键。
    STATE_KILLING = 5
  };

  // 构造时必须明确给出连接或空引用。
  Session() = delete;
  // 恢复会话可传空连接，稍后由持久记录补全身份。
  Session(ConnectionRef con);
  // 最后一个引用释放时清理尚未发送的消息。
  ~Session() override {
    // 状态索引必须先摘链，否则仍可经链表访问已析构对象。
    ceph_assert(!item_session_list.is_on_list());
    // 释放队列持有的消息引用。
    preopen_out_queue.clear();
  }

  // 状态名也供按状态筛选会话时做精确匹配。
  static std::string_view get_state_name(int s) {
    switch (s) {
    case STATE_CLOSED: return "closed";
    case STATE_OPENING: return "opening";
    case STATE_OPEN: return "open";
    case STATE_CLOSING: return "closing";
    case STATE_STALE: return "stale";
    case STATE_KILLING: return "killing";
    default: return "???";
    }
  }

  void dump(ceph::Formatter *f, bool cap_dump=false) const;
  // 按日志投影顺序保存本会话占用的全表版本。
  void push_pv(version_t pv)
  {
    // 同一次投影不能在队尾重复登记。
    ceph_assert(projected.empty() || projected.back() != pv);
    projected.push_back(pv);
  }

  // 日志生效时只允许核销本会话最早的未完成投影。
  void pop_pv(version_t v)
  {
    // 每次正常标脏都应有对应的预留版本。
    ceph_assert(!projected.empty());
    // 用递增后的全表版本检查跨会话的应用顺序。
    ceph_assert(projected.front() == v);
    projected.pop_front();
  }

  // 返回当前状态，导入进度需另查。
  int get_state() const { return state; }
  // 此处只改会话自身，已入状态索引的会话通过 SessionMap 切换。
  void set_state(int new_state)
  {
    // 重复设置相同状态时保留原序号。
    if (state != new_state) {
      state = new_state;
      // 日志回调据此识别等待期间发生的状态变化，即使状态又切了回来。
      state_seq++;
    }
  }

  // 记录该会话是否还在重连过程中。
  void set_reconnecting(bool s) { reconnecting = s; }

  // 从持久记录恢复会话并重建可用预分配号段。
  void decode(ceph::buffer::list::const_iterator &p);
  // 接收客户端元数据，允许调用者转移容器内容。
  template<typename T>
  void set_client_metadata(T&& meta)
  {
    info.client_metadata = std::forward<T>(meta);
    // 主机名可能已变，刷新便于识别的显示名。
    _update_human_name();
  }

  // 显示名允许重复，查表仍须使用实体名。
  const std::string& get_human_name() const {return human_name;}

  // 遍历在途请求链得到数量，不含已完成记录。
  size_t get_request_count() const;

  // 按释放的能力数抵扣近期召回量。
  void notify_cap_release(size_t n_caps);
  // 传入目标保留数，返回供 Server 累加到本轮召回结果的数量。
  uint64_t notify_recall_sent(size_t new_limit);
  // 读取会话近期被要求归还的能力数，用于限制召回频率。
  auto get_recall_caps_throttle() const {
    return recall_caps_throttle.get();
  }
  // 读取另一衰减周期内的召回量，限制短时间连续召回。
  auto get_recall_caps_throttle2o() const {
    return recall_caps_throttle2o.get();
  }
  // 查看召回与释放相抵后的衰减值。
  auto get_recall_caps() const {
    return recall_caps.get();
  }
  // 查看近期实际释放的能力数。
  auto get_release_caps() const {
    return release_caps.get();
  }
  // 用近期能力和租约访问量估计缓存活跃程度。
  auto get_session_cache_liveness() const {
    return session_cache_liveness.get();
  }
  // 目录读取发放过多能力时，调用方据此判断是否限速。
  auto get_cap_acquisition() const {
    return cap_acquisition.get();
  }

  // 从运行时号段取走一个 inode 号，持久集合由日志应用路径更新。
  inodeno_t take_ino(inodeno_t ino = 0) {
    // 指定号码时必须属于本会话的预分配范围。
    if (ino) {
      // 返回零让分配方识别本次未取得号码。
      if (!info.prealloc_inos.contains(ino))
        return 0;
      // 客户端可交回此前已委托给它的号码用于创建。
      if (delegated_inos.contains(ino)) {
	delegated_inos.erase(ino);
      // 未委托的指定号码也要从空闲集合摘除，防止再次分配。
      } else if (free_prealloc_inos.contains(ino)) {
	free_prealloc_inos.erase(ino);
      } else {
	// 属于持久范围却不在任一可取集合中，无法再次消费。
	ceph_assert(0);
      }
    // 未指定时只取空闲区间的首号，避开客户端持有的号码。
    } else if (!free_prealloc_inos.empty()) {
      ino = free_prealloc_inos.range_start();
      free_prealloc_inos.erase(ino);
    }
    // 没有空闲号且未指定号码时仍返回零。
    return ino;
  }

  // 将空闲号段转交客户端，输出集合只追加本轮新增部分。
  void delegate_inos(int want, interval_set<inodeno_t>& inos) {
    // 目标是委托总数，扣掉客户端已有的份额。
    want -= (int)delegated_inos.size();
    // 已达到目标时不收回多出的号码。
    if (want <= 0)
      return;

    // 按区间填补缺口，空闲集合耗尽时允许少给。
    for (auto it = free_prealloc_inos.begin(); it != free_prealloc_inos.end(); ) {
      // 本段超过缺口时只切走前缀。
      if (want < (int)it.get_len()) {
	// 将同一段写入应答和会话的委托记录。
	inos.insert(it.get_start(), (inodeno_t)want);
	delegated_inos.insert(it.get_start(), (inodeno_t)want);
	// 从本地可分配范围移除前缀后即已满足目标。
	free_prealloc_inos.erase(it.get_start(), (inodeno_t)want);
	break;
      }
      // 整段转交时把剩余需求带到下一轮。
      want -= (int)it.get_len();
      inos.insert(it.get_start(), it.get_len());
      delegated_inos.insert(it.get_start(), it.get_len());
      // 先推进迭代器再删除当前段，保留下轮位置。
      free_prealloc_inos.erase(it++);
      // 恰好用完整段时无需继续扫描。
      if (want <= 0)
	break;
    }
  }

  // sans any delegated ones
  // 返回当前本地可取的号码个数，不按区间条数计。
  int get_num_prealloc_inos() const {
    return free_prealloc_inos.size();
  }

  // 估算补充分配后的可用量，计入尚待日志确认的号段。
  int get_num_projected_prealloc_inos() const {
    return get_num_prealloc_inos() + pending_prealloc_inos.size();
  }

  // 从会话实体身份取得客户端编号。
  client_t get_client() const {
    return info.get_client();
  }

  // 将本会话的当前状态映射为名称。
  std::string_view get_state_name() const { return get_state_name(state); }
  // 留存此序号可在异步操作返回时检查状态是否变过。
  uint64_t get_state_seq() const { return state_seq; }
  // 判断是否已关闭或尚未打开。
  bool is_closed() const { return state == STATE_CLOSED; }
  // 判断打开日志是否仍在等待确认。
  bool is_opening() const { return state == STATE_OPENING; }
  // 仅完全打开时满足此条件，过期会话另行判断。
  bool is_open() const { return state == STATE_OPEN; }
  // 判断是否处于正常关闭流程。
  bool is_closing() const { return state == STATE_CLOSING; }
  // 判断是否已因续租超时进入过期状态。
  bool is_stale() const { return state == STATE_STALE; }
  // 判断是否正在强制终止会话。
  bool is_killing() const { return state == STATE_KILLING; }

  // 每个并行导入分别登记，避免一项完成就解除全部导入状态。
  void inc_importing() {
    ++importing_count;
  }
  // 导入收尾时配对释放一次计数。
  void dec_importing() {
    // 零计数不能继续扣减。
    ceph_assert(importing_count > 0);
    --importing_count;
  }
  // 只要还有任一导入尚未结束就保持标记。
  bool is_importing() const { return importing_count > 0; }

  // 重新建立请求负载计数器，旧采样随之清空。
  void set_load_avg_decay_rate(double rate) {
    // 只有打开或过期会话在此更新负载衰减参数。
    ceph_assert(is_open() || is_stale());
    load_avg = DecayCounter(rate);
  }
  // 读取衰减后的请求量并舍去小数部分。
  uint64_t get_load_avg() const {
    return (uint64_t)load_avg.get();
  }
  // 为当前会话增加一次请求负载。
  void hit_session() {
    load_avg.adjust();
  }

  // 返回自对象构造起经过的秒数，保留小数。
  double get_session_uptime() const {
    std::chrono::duration<double> uptime = clock::now() - birth_time;
    return uptime.count();
  }

  // 提供计算全表平均创建时间所需的单调时间点。
  time get_birth_time() const {
    return birth_time;
  }

  // Locker 撤销过期会话的能力时推进代次。
  void inc_cap_gen() { ++cap_gen; }
  // 能力可据此判断自身代次是否仍与会话一致。
  uint32_t get_cap_gen() const { return cap_gen; }

  // 先递增再返回本次向客户端推送的序号。
  version_t inc_push_seq() { return ++cap_push_seq; }
  // 查询当前推送边界，不为查询本身分配新序号。
  version_t get_push_seq() const { return cap_push_seq; }

  // 在发送 FLUSHMSG 前按当前序号登记等待者，返回消息应携带的序号。
  version_t wait_for_flush(MDSContext* c) {
    // 多个调用方可共同等待同一批推送得到确认。
    waitfor_flush[get_push_seq()].push_back(c);
    return get_push_seq();
  }
  // 将确认范围内的回调移交给调用方排队，此处不直接执行。
  void finish_flush(version_t seq, std::vector<MDSContext*>& ls) {
    // 按推送序号从小到大处理，允许一条确认覆盖多组等待者。
    while (!waitfor_flush.empty()) {
      auto it = waitfor_flush.begin();
      // 遇到更晚的推送就停止，保留该组及之后的回调。
      if (it->first > seq)
	break;
      auto& v = it->second;
      // 同一序号内按登记顺序追加到输出列表。
      ls.insert(ls.end(), v.begin(), v.end());
      // 摘掉已移交的组，重复确认不会再次取出它们。
      waitfor_flush.erase(it);
    }
  }

  // 按目录读取获得的能力数计量，单次读取可涉及多个目录项。
  void touch_readdir_cap(uint32_t count) {
    cap_acquisition.hit(count);
  }

  // 将最近访问的能力移到会话链首。
  void touch_cap(Capability *cap);
  // 将能力排到链尾，保留其他能力的优先顺序。
  void touch_cap_bottom(Capability *cap);

  // 更新租约活跃度并移到租约链尾。
  void touch_lease(ClientLease *r);

  // 判断是否仍有推送确认等待者。
  bool is_any_flush_waiter() {
    return !waitfor_flush.empty();
  }

  // 按会话内事务号保存成功结果，创建类请求还需记住 inode 号。
  void add_completed_request(ceph_tid_t t, inodeno_t created) {
    // 零值表示没有可回填的创建号，键存在仍表示请求已完成。
    info.completed_requests[t] = created;
    // 日志段过期时可据此单独写回该会话。
    completed_requests_dirty = true;
  }
  // 删除客户端不再重试的旧事务，返回本轮是否实际删除过记录。
  bool trim_completed_requests(ceph_tid_t mintid) {
    // trim
    bool erased_any = false;
    // 即使没有记录可删也记下本次裁剪边界。
    last_trim_completed_requests_tid = mintid;
    // 有序表只需删除小于下界的前缀，零是全部清空的特殊值。
    while (!info.completed_requests.empty() && 
	   (mintid == 0 || info.completed_requests.begin()->first < mintid)) {
      info.completed_requests.erase(info.completed_requests.begin());
      erased_any = true;
    }

    // 确实删除后才需要为这次裁剪安排写回。
    if (erased_any) {
      completed_requests_dirty = true;
    }
    return erased_any;
  }
  // 重试和重放按事务号查重，可只查存在性而不取创建号。
  bool have_completed_request(ceph_tid_t tid, inodeno_t *pcreated) const {
    auto p = info.completed_requests.find(tid);
    // 未命中时不写输出参数。
    if (p == info.completed_requests.end())
      return false;
    // 普通 CREATE 重试用原创建号补齐应答，再按打开操作继续。
    if (pcreated)
      *pcreated = p->second;
    return true;
  }

  // 单独记录能力刷回事务号，此处只插入集合。
  void add_completed_flush(ceph_tid_t tid) {
    info.completed_flushes.insert(tid);
  }
  // 按客户端最老的刷回事务号回收确认历史。
  bool trim_completed_flushes(ceph_tid_t mintid) {
    bool erased_any = false;
    // 保存最近一次收到的刷回裁剪边界。
    last_trim_completed_flushes_tid = mintid;
    // 保留下界本身，传零则删除所有已完成刷回记录。
    while (!info.completed_flushes.empty() &&
	(mintid == 0 || *info.completed_flushes.begin() < mintid)) {
      info.completed_flushes.erase(info.completed_flushes.begin());
      erased_any = true;
    }
    // 刷回历史缩减也复用请求完成记录的写回标记。
    if (erased_any) {
      completed_requests_dirty = true;
    }
    return erased_any;
  }
  // Locker 用此结果决定是否补发刷回确认。
  bool have_completed_flush(ceph_tid_t tid) const {
    return info.completed_flushes.count(tid);
  }

  // 返回本会话能力链上的条目数，供召回计算目标差额。
  uint64_t get_num_caps() const {
    return caps.size();
  }

  // 统计尚未裁剪的刷回事务数。
  unsigned get_num_completed_flushes() const { return info.completed_flushes.size(); }
  // 获取刷回记录积压已触发的告警次数。
  unsigned get_num_trim_flushes_warnings() const {
    return num_trim_flushes_warnings;
  }
  // 记录一次刷回积压告警。
  void inc_num_trim_flushes_warnings() { ++num_trim_flushes_warnings; }
  // 积压缓解后重新开始计算刷回告警次数。
  void reset_num_trim_flushes_warnings() { num_trim_flushes_warnings = 0; }

  // 统计仍可用于请求去重的事务数。
  unsigned get_num_completed_requests() const { return info.completed_requests.size(); }
  // 查询请求完成记录积压的告警次数。
  unsigned get_num_trim_requests_warnings() const {
    return num_trim_requests_warnings;
  }
  // 本次请求积压告警计入后续告警判断。
  void inc_num_trim_requests_warnings() { ++num_trim_requests_warnings; }
  // 裁剪取得进展后可重置请求告警计数。
  void reset_num_trim_requests_warnings() { num_trim_requests_warnings = 0; }

  // 检查是否有需要额外写回的完成记录变更。
  bool has_dirty_completed_requests() const
  {
    return completed_requests_dirty;
  }

  // 本轮编码已包含这些变更，后续变更可再次置位。
  void clear_dirty_completed_requests()
  {
    completed_requests_dirty = false;
  }

  // 结合文件系统、调用者及目标属主检查权限，成功返回零，失败返回负错误码。
  int check_access(std::string_view fs_name, CInode *in, unsigned mask, int caller_uid, int caller_gid,
		   const std::vector<uint64_t> *gid_list, int new_uid, int new_gid,
                   bool check_quarantine_access);

  // 仅按文件系统名和权限掩码检查授权范围。
  bool fs_name_capable(std::string_view fs_name, unsigned mask) const {
    return auth_caps.fs_name_capable(fs_name, mask);
  }

  // 替换连接引用，断开时仍保留此前记录的身份。
  void set_connection(ConnectionRef con) {
    connection = std::move(con);
    auto& c = connection;
    // 只有实际连接才能提供认证名、对端地址和全局实体编号。
    if (c) {
      // 认证身份用于区分授权主体。
      info.auth_name = c->get_peer_entity_name();
      info.inst.addr = c->get_peer_socket_addr();
      // 会话表以实体类型和全局编号组成的名字为键。
      info.inst.name = entity_name_t(c->get_peer_type(), c->get_peer_global_id());
    }
  }
  // 借用当前连接引用，恢复期间可能为空。
  const ConnectionRef& get_connection() const {
    return connection;
  }

  // 清理本轮会话分配和去重状态，保留对象及其连接身份。
  void clear() {
    // 同时丢弃待确认、本地空闲和已委托三类号段。
    pending_prealloc_inos.clear();
    free_prealloc_inos.clear();
    delegated_inos.clear();
    // 清除持久预分配号、完成记录和客户端元数据。
    info.clear_meta();

    // 新一轮推送重新编号，续租时间也回到未设置状态。
    cap_push_seq = 0;
    last_cap_renew = clock::zero();
  }

  // 回收过程中指向被接管的旧会话，结束后解除关联。
  Session *reclaiming_from = nullptr;
  // 按会话编码进对象的身份、预分配号和去重信息。
  session_info_t info;                         ///< durable bits
  // 认证授权规则供文件系统和 inode 访问检查使用。
  MDSAuthCaps auth_caps;

  // True if the session is opened by the client.
  // False if the session is forced to open, until it is opened again by the client.
  // 区分客户端主动打开与迁移等流程强制打开的会话。
  bool client_opened = false;

  // 一个嵌入节点只能挂在一个状态队列中。
  xlist<Session*>::item item_session_list;

  // 尚无连接时由队列持有待发消息引用。
  std::list<ceph::ref_t<Message>> preopen_out_queue;  ///< messages for client, queued before they connect

  /* This is mutable to allow get_request_count to be const. elist does not
   * support const iterators yet.
   */
  // 请求对象提供链表节点，Server 登记在途操作时挂入此链。
  mutable elist<MDRequestImpl*> requests;

  // 分配已发起但日志尚未确认，不能直接取用。
  interval_set<inodeno_t> pending_prealloc_inos; // journaling prealloc, will be added to prealloc_inos
  // MDS 可立即取用且尚未委托的号段。
  interval_set<inodeno_t> free_prealloc_inos; //
  // 已随应答交给客户端，普通本地分配须跳过。
  interval_set<inodeno_t> delegated_inos; // hand these out to client

  // 按使用顺序组织该会话持有的 inode 能力。
  xlist<Capability*> caps;     // inodes with caps; front=most recently used
  // 目录项租约使用独立链表，访问后移到尾部。
  xlist<ClientLease*> leases;  // metadata leases to clients
  // 最近续租的单调时间点，零表示尚无记录。
  time last_cap_renew = clock::zero();
  // 最近观察到客户端活动的时间，可晚于显式续租。
  time last_seen = clock::zero();

  // -- leases --
  // 目录项授予租约时递增，标识同一会话的不同发放批次。
  uint32_t lease_seq = 0;

protected:
  // 持有当前通信连接，空引用允许先恢复会话再连接。
  ConnectionRef connection;

private:
  // 会话表切换状态和更新衰减参数时需要访问内部成员。
  friend class SessionMap;

  // Human (friendly) name is soft state generated from client metadata
  // 从主机名和认证身份派生可读名称。
  void _update_human_name();

  // 主状态决定本会话所挂的状态队列。
  int state = STATE_CLOSED;
  // 单独记录重连进度，不占用主状态枚举。
  bool reconnecting = false;
  // 每次真实状态切换递增，供日志回调核对。
  uint64_t state_seq = 0;
  // 并行导入尚未结束的次数，零表示没有导入。
  int importing_count = 0;

  // 仅供识别的名称缓存，不能用作唯一键。
  std::string human_name;

  // Versions in this session was projected: used to verify
  // that appropriate mark_dirty calls follow.
  // 保存本会话尚待日志确认的全表版本，队首最先应用。
  std::deque<version_t> projected;

  // request load average for this session
  // 单会话近期请求量，重新设置衰减参数时重建。
  DecayCounter load_avg;

  // Ephemeral state for tracking progress of capability recalls
  // caps being recalled recently by this session; used for Beacon warnings
  // 发送召回时增加，收到释放时扣减。
  DecayCounter recall_caps;  // caps that have been released
  // 单独累计近期实际释放的能力数。
  DecayCounter release_caps;
  // throttle on caps recalled
  // 按请求归还的能力数消耗会话召回额度。
  DecayCounter recall_caps_throttle;
  // second order throttle that prevents recalling too quickly
  // 使用另一衰减参数约束连续召回。
  DecayCounter recall_caps_throttle2o;
  // New limit in SESSION_RECALL
  // 召回时与新目标比较的保留数基准，初值为零。
  uint32_t recall_limit = 0;

  // session caps liveness
  // 能力和租约被访问时增加，用于判断缓存活跃度。
  DecayCounter session_cache_liveness;

  // cap acquisition via readdir
  // 跟踪目录读取带来的能力增长。
  DecayCounter cap_acquisition;

  // session start time -- used to track average session time
  // note that this is initialized in the constructor rather
  // than at the time of adding a session to the sessionmap
  // as journal replay of sessionmap will not call add_session().
  // 构造时记录的单调时间点，重连不重置它。
  time birth_time;

  // -- caps --
  // 会话能力代次，与单条推送序号分别维护。
  uint32_t cap_gen = 0;
  // 当前会话已编号的推送边界。
  version_t cap_push_seq = 0;        // cap push seq #
  // 按序号分组保存等待客户端确认推送的回调。
  std::map<version_t, std::vector<MDSContext*> > waitfor_flush; // flush session messages

  // Has completed_requests been modified since the last time we
  // wrote this session out?
  // 单会话额外写回标记，与整表版本标脏分开维护。
  bool completed_requests_dirty = false;

  // 刷回确认历史积压的告警次数。
  unsigned num_trim_flushes_warnings = 0;
  // 普通请求去重历史积压的告警次数。
  unsigned num_trim_requests_warnings = 0;

  // 最近用于裁剪普通请求的事务号下界。
  ceph_tid_t last_trim_completed_requests_tid = 0;
  // 最近用于裁剪能力刷回的事务号下界。
  ceph_tid_t last_trim_completed_flushes_tid = 0;
};

class SessionFilter
{
public:
  SessionFilter() : reconnecting(false, false) {}

  bool match(
      const Session &session,
      std::function<bool(client_t)> is_reconnecting) const;
  int parse(const std::vector<std::string> &args, std::ostream *ss);
  void set_reconnecting(bool v)
  {
    reconnecting.first = true;
    reconnecting.second = v;
  }

  std::map<std::string, std::string> metadata;
  std::string auth_name;
  std::string state;
  int64_t id = 0;
protected:
  // First is whether to filter, second is filter value
  std::pair<bool, bool> reconnecting;
};

/*
 * session map
 */

class MDSRank;

/**
 * Encapsulate the serialized state associated with SessionMap.  Allows
 * encode/decode outside of live MDS instance.
 */
// 将会话持久格式与运行中的 MDS 分离，解码时只需维护主表。
class SessionMapStore {
public:
  // 沿用会话时钟，以便恢复时设置续租时间。
  using clock = Session::clock;
  // 用同一时间点类型保存会话创建时间。
  using time = Session::time;

  // 按配置初始化全表请求量的衰减计数。
  SessionMapStore(): total_load_avg(decay_rate) {}
  // 允许通过存储基类析构运行时会话表。
  virtual ~SessionMapStore() {};

  // 取得已应用的表版本，可能领先于对象写回进度。
  version_t get_version() const {return version;}

  // 将表版本单独编码到 OMAP 头。
  virtual void encode_header(ceph::buffer::list *header_bl);
  // 从首批读取的头恢复已保存版本。
  virtual void decode_header(ceph::buffer::list &header_bl);
  // 将一批实体名与会话值合并进主表。
  virtual void decode_values(std::map<std::string, ceph::buffer::list> &session_vals);
  // 兼容从对象数据区整体恢复的旧记录。
  virtual void decode_legacy(ceph::buffer::list::const_iterator& blp);
  void dump(ceph::Formatter *f) const;

  // 设置存储层使用的 MDS 编号。
  void set_rank(mds_rank_t r)
  {
    rank = r;
  }

  // 按实体名复用现有会话，缺失时创建无连接对象。
  Session* get_or_add_session(const entity_inst_t& i);

  static std::list<SessionMapStore> generate_test_instances();
  // 仅清空主表索引，不执行逐会话移除或登记删键。
  void reset_state()
  {
    session_map.clear();
  }

  // 尚未指定所属 MDS 时使用无效编号。
  mds_rank_t rank = MDS_RANK_NONE;

protected:
  // 已应用到内存的全表版本，也是下次编码的头版本。
  version_t version = 0;
  // 按实体名查会话，连接地址变化不改变索引键。
  std::unordered_map<entity_name_t, Session*> session_map;
  // 离线解码时可以没有运行时计数器。
  PerfCounters *logger =nullptr;

  // total request load avg
  // 保存新建负载计数器所用的衰减参数。
  double decay_rate = g_conf().get_val<double>("mds_request_load_average_decay_rate");
  // 汇总所有会话近期处理的请求量。
  DecayCounter total_load_avg;
};

// 在持久主表之上维护状态队列、日志投影和异步写回进度。
class SessionMap : public SessionMapStore {
public:
  // 运行时会话表需要所属的 MDS 实例。
  SessionMap() = delete;
  // 绑定本地 MDS，后续通过它访问元数据池和完成队列。
  explicit SessionMap(MDSRank *m);

  // 释放各状态队列及已注册的计数器。
  ~SessionMap() override;

  // 同步迁移状态队列并返回供日志回调比对的状态序号。
  uint64_t set_state(Session *session, int state);
  // 将平均创建时间换算成当前平均存续秒数。
  void update_average_session_age();

  // 注册会话表更新路径使用的计数器。
  void register_perfcounters();

  // 恢复时同时校准已应用和已预留版本，不改变写回进度。
  void set_version(const version_t v)
  {
    version = projected = v;
  }

  // 只调整投影边界，已应用版本保持原值。
  void set_projected(const version_t v)
  {
    projected = v;
  }

  // 获取最近预留给日志事件的版本。
  version_t get_projected() const
  {
    return projected;
  }

  // 返回已由写成功回调确认或加载时恢复的版本。
  version_t get_committed() const
  {
    return committed;
  }

  // 读取最近送写的版本，仍需与已确认版本比较。
  version_t get_committing() const
  {
    return committing;
  }

  // sessions
  // 运行时恢复旧格式还要重建状态队列。
  void decode_legacy(ceph::buffer::list::const_iterator& blp) override;
  // 检查主表是否完全为空，关闭状态的条目也算在内。
  bool empty() const { return session_map.empty(); }
  // 借用主表供遍历，不复制会话或增加引用。
  const auto& get_sessions() const {
    return session_map;
  }

  // 判断给定状态是否至少有一个会话。
  bool is_any_state(int state) const {
    auto it = by_state.find(state);
    // 状态队列可能从未分配，也可能已被移空。
    if (it == by_state.end() || it->second->empty())
      return false;
    return true;
  }

  // 关闭和强制终止仍在进行时也不能视为全部关闭。
  bool have_unclosed_sessions() const {
    return
      is_any_state(Session::STATE_OPENING) ||
      is_any_state(Session::STATE_OPEN) ||
      is_any_state(Session::STATE_CLOSING) ||
      is_any_state(Session::STATE_STALE) ||
      is_any_state(Session::STATE_KILLING);
  }
  // 按实体名检查主表成员，不要求会话已打开。
  bool have_session(entity_name_t w) const {
    return session_map.count(w);
  }
  // 借用可修改的会话指针，未命中返回空且不插入。
  Session* get_session(entity_name_t w) {
    auto session_map_entry = session_map.find(w);
    return (session_map_entry != session_map.end() ?
	    session_map_entry-> second : nullptr);
  }
  // 只读调用方也需处理会话已移除的情形。
  const Session* get_session(entity_name_t w) const {
    auto p = session_map.find(w);
    if (p == session_map.end()) {
      return NULL;
    } else {
      return p->second;
    }
  }

  // 将外部会话加入主表和状态队列，并为表取得引用。
  void add_session(Session *s);
  // 摘除索引并登记待删除的持久键，最后释放表引用。
  void remove_session(Session *s);
  // 更新续租时间并将会话移到当前状态队尾。
  void touch_session(Session *session);

  // 登记存在 root_squash 兼容性问题的客户端。
  void add_to_broken_root_squash_clients(Session* s) {
    broken_root_squash_clients.insert(s);
  }
  // 按会话去重统计受影响的客户端数量。
  uint64_t num_broken_root_squash_clients() const {
    return broken_root_squash_clients.size();
  }
  // 借用兼容性记录，移除会话时对应指针也会被删除。
  auto const& get_broken_root_squash_clients() const {
    return broken_root_squash_clients;
  }

  // 取指定状态的队首供超时扫描，顺序受续租和状态切换影响。
  Session *get_oldest_session(int state) {
    auto by_state_entry = by_state.find(state);
    // 尚无该状态或队列已空时没有候选者。
    if (by_state_entry == by_state.end() || by_state_entry->second->empty())
      return 0;
    return by_state_entry->second->front();
  }

  void dump();

  // 遍历客户端实体，状态筛选由回调自行决定。
  template<typename F>
  void get_client_sessions(F&& f) const {
    for (const auto& p : session_map) {
      auto& session = p.second;
      // 跳过非客户端实体，避免将其他连接当作客户端。
      if (session->info.inst.name.is_client())
	f(session);
    }
  }
  // 将当前客户端指针追加到调用方集合，不额外持有引用。
  template<typename C>
  void get_client_session_set(C& c) const {
    auto f = [&c](auto& s) {
      c.insert(s);
    };
    // 复用同一实体类型筛选规则。
    get_client_sessions(f);
  }

  // helpers
  // 调用方须保证实体存在，返回会话内的实例引用。
  entity_inst_t& get_inst(entity_name_t w) {
    ceph_assert(session_map.count(w));
    return session_map[w]->info.inst;
  }
  // 按客户端编号构造实体键，要求会话仍在表中。
  version_t get_push_seq(client_t client) {
    return get_session(entity_name_t::CLIENT(client.v))->get_push_seq();
  }
  // 按请求所属实体和事务号联合查重，无会话时返回假。
  bool have_completed_request(metareqid_t rid) {
    Session *session = get_session(rid.name);
    return session && session->have_completed_request(rid.tid, NULL);
  }
  // 要求目标会话存在，裁剪其事务号下界之前的完成记录。
  void trim_completed_requests(entity_name_t c, ceph_tid_t tid) {
    Session *session = get_session(c);
    ceph_assert(session);
    session->trim_completed_requests(tid);
  }

  // 逐项移除会话并为清空后的表分配版本。
  void wipe();
  // 保留会话，清空运行时和持久信息中的预分配号码。
  void wipe_ino_prealloc();

  // 按本地 MDS 编号定位元数据池中的会话表对象。
  object_t get_object_name() const;

  // 发起首次读取，可传空回调，完整恢复后才通知等待者。
  void load(MDSContext *onload);
  // 分别检查整次读、头和键值结果，根据续页标志决定是否继续。
  void _load_finish(
      int operation_r,
      int header_r,
      int values_r,
      bool first,
      ceph::buffer::list &header_bl,
      std::map<std::string, ceph::buffer::list> &session_vals,
      bool more_session_vals);

  // 头为空时沿用原等待队列，改读对象数据区。
  void load_legacy();
  // 整体解码旧表并登记下一次保存所需的迁移工作。
  void _load_legacy_finish(int r, ceph::buffer::list &bl);

  // 非零目标版本可复用覆盖它的在途写，零表示发起当前版本的保存。
  void save(MDSContext *onsave, version_t needv=0);
  // 成功确认指定版本并完成挂在该版本上的等待者。
  void _save_finish(version_t v);

  /**
   * Advance the version, and mark this session
   * as dirty within the new version.
   *
   * Dirty means journalled but needing writeback
   * to the backing store.  Must have called
   * mark_projected previously for this session.
   */
  // 按投影顺序应用一次日志变更，允许时可先送写已积累的脏键。
  void mark_dirty(Session *session, bool may_save=true);

  /**
   * Advance the projected version, and mark this
   * session as projected within the new version
   *
   * Projected means the session is updated in memory
   * but we're waiting for the journal write of the update
   * to finish.  Must subsequently call mark_dirty
   * for sessions in the same global order as calls
   * to mark_projected.
   */
  // 为即将写日志的会话变更占用下一个全表版本。
  version_t mark_projected(Session *session);

  /**
   * During replay, advance versions to account
   * for a session modification, and mark the
   * session dirty.
   */
  // 重放时直接标脏并推进版本，无需事先排入投影队列。
  void replay_dirty_session(Session *session);

  /**
   * During replay, if a session no longer present
   * would have consumed a version, advance `version`
   * and `projected` to account for that.
   */
  // 会话已消失时仍须计入日志事件占用的版本。
  void replay_advance_version();

  /**
   * During replay, open sessions, advance versions and
   * mark these sessions as dirty.
   */
  // 按事件结束版本识别已保存的前缀，只为余下会话补记变更。
  void replay_open_sessions(version_t event_cmapv,
			    std::map<client_t,entity_inst_t>& client_map,
			    std::map<client_t,client_metadata_t>& client_metadata_map);

  /**
   * For these session IDs, if a session exists with this ID, and it has
   * dirty completed_requests, then persist it immediately
   * (ahead of usual project/dirty versioned writes
   *  of the map).
   */
  // 为日志段涉及且需要额外写回的会话创建分批写子回调。
  void save_if_dirty(const std::set<entity_name_t> &tgt_sessions,
                     MDSGatherBuilder *gather_bld);

  // 同时更新全表和本会话的请求负载。
  void hit_session(Session *session);
  // 按变动的配置键重建相应计数器或更新编码大小限制。
  void handle_conf_change(const std::set <std::string> &changed);

  // 所属 MDS 提供对象访问、完成队列和错误处理。
  MDSRank *mds;
  // 各状态对应一条侵入式队列，队首供最老会话查询。
  std::map<int,xlist<Session*>*> by_state;
  // 按实际送写版本归集等待者，多个日志段可等待同一版本。
  std::map<version_t, std::vector<MDSContext*>> commit_waiters;

  // -- loading, saving --
  // 保留的 inode 编号字段，当前对象名由本地 MDS 编号构造。
  inodeno_t ino;
  // 首次读取和旧格式回退共用的加载完成队列。
  std::vector<MDSContext*> waiting_for_load;

protected:
  // 合并同一实体的待写项，按需先提交上一批。
  void _mark_dirty(Session *session, bool may_save);

  // 依次记录已投影、最近送写和已确认的全表版本。
  version_t projected = 0, committing = 0, committed = 0;
  // 下次版本写回需要检查并编码的实体名。
  std::set<entity_name_t> dirty_sessions;
  // 下次保存要从 OMAP 删除的键，同名会话重新标脏时撤销。
  std::set<entity_name_t> null_sessions;
  // 从旧格式恢复后置位，下一次保存同时截断旧数据。
  bool loaded_legacy = false;

private:
  // 缺少队列时按零计数，避免查询创建空队列。
  uint64_t get_session_count_in_state(int state) {
    return !is_any_state(state) ? 0 : by_state[state]->size();
  }

  // 插入后或移除前更新均值，此时表大小都包含目标会话。
  void update_average_birth_time(const Session &s, bool added=true) {
    uint32_t sessions = session_map.size();
    time birth_time = s.get_birth_time();

    // 首次加入直接取创建时间，最后移除清零并避免除以零。
    if (sessions == 1) {
      avg_birth_time = added ? birth_time : clock::zero();
      return;
    }

    // 新增时按原有数量和新增的一项加权。
    if (added) {
      avg_birth_time = clock::time_point(
        ((avg_birth_time - clock::zero()) / sessions) * (sessions - 1) +
        (birth_time - clock::zero()) / sessions);
    // 移除时从原总量扣除目标时间，再按剩余数量求均值。
    } else {
      avg_birth_time = clock::time_point(
        ((avg_birth_time - clock::zero()) / (sessions - 1)) * sessions -
        (birth_time - clock::zero()) / (sessions - 1));
    }
  }

  // 保存平均创建时间点，统计时才换算为经过的秒数。
  time avg_birth_time = clock::zero();

  // 单个会话编码字节数必须严格小于该阈值。
  size_t mds_session_metadata_threshold;

  // 编码后检查实际长度，返回假时调用方跳过该值并登记驱逐。
  bool validate_and_encode_session(MDSRank *mds, Session *session, bufferlist& bl);
  // 按配置异步驱逐超限客户端，是否加入阻止列表另由配置决定。
  void apply_blocklist(const std::set<entity_name_t>& victims);

  // 记录不兼容 root_squash 的会话指针，随主表移除而清理。
  std::set<Session*> broken_root_squash_clients;
};

std::ostream& operator<<(std::ostream &out, const Session &s);
#endif
