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

#include "Server.h"
#include "RetryMessage.h"
#include "RetryRequest.h"
#include "BatchOp.h"

#include <boost/lexical_cast.hpp>
#include "include/ceph_assert.h"  // lexical_cast includes system assert.h
#include "include/cephfs/metrics/Types.h"
#include "include/cephfs/keys_and_values.h"
#include "include/random.h" // for ceph::util::generate_random_number()

#include <boost/config/warning_disable.hpp>
#include <boost/fusion/include/std_pair.hpp>
#include <boost/range/adaptor/reversed.hpp>

#include "MDSRank.h"
#include "Locker.h"
#include "MDCache.h"
#include "MDLog.h"
#include "Migrator.h"
#include "MDBalancer.h"
#include "InoTable.h"
#include "SnapClient.h"
#include "SnapRealm.h"
#include "Mutation.h"
#include "MetricsHandler.h"
#include "cephfs_features.h"
#include "MDSContext.h"
#include "QuarantineManager.h"

#include "messages/MClientReconnect.h"
#include "messages/MClientReply.h"
#include "messages/MClientRequest.h"
#include "messages/MClientSession.h"
#include "messages/MClientSnap.h"
#include "messages/MClientReclaim.h"
#include "messages/MClientReclaimReply.h"
#include "messages/MLock.h"
#include "messages/MMDSPeerRequest.h"
#include "msg/Messenger.h"

#include "osdc/Objecter.h"

#include "events/EUpdate.h"
#include "events/EPeerUpdate.h"
#include "events/ESession.h"
#include "events/EOpen.h"
#include "events/ECommitted.h"
#include "events/EPurged.h"

#include "include/stringify.h"
#include "common/filepath.h"
#include "common/strescape.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "common/errno.h" // for cpp_strerror()
#include "common/Timer.h"
#include "common/perf_counters.h"
#include "include/compat.h"
#include "osd/OSDMap.h"
#include "fscrypt.h"

#include <list>
#include <regex>
#include <string_view>
#include <functional>

#include "common/config.h"

#include "msg/Message.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".server "

using namespace std;

// 普通完成回调通过所属 Server 找回执行请求的 rank。
class ServerContext : public MDSContext {
  protected:
  // 借用当前 rank 的服务对象，回调不负责销毁它。
  Server *server;
  // 由 MDSContext 在完成时定位所属 MDS。
  MDSRank *get_mds() override
  {
    return server->mds;
  }

  public:
  // 构造时把后续完成动作绑定到发起操作的服务。
  explicit ServerContext(Server *s) : server(s) {
    ceph_assert(server != NULL);
  }
};

// 让同一对象上可合并的查询共用队首的查找结果，各请求仍独立应答。
class Batch_Getattr_Lookup : public BatchOp {
protected:
  // 转发和应答都要回到原服务实例。
  Server* server;
  // 保留当前负责继续取锁和查找的请求。
  ceph::ref_t<MDRequestImpl> mdr;
  // 排队期间持有跟随请求的引用，取消后仍须检查 killed。
  std::vector<ceph::ref_t<MDRequestImpl>> batch_reqs;
  // 此处初始化为零，实际分发的结果来自 _respond 的参数。
  int res = 0;
public:
  // 批次索引随查找对象存放，换队首时也要保留同一张表。
  Batch_Getattr_Lookup(Server* s, const ceph::ref_t<MDRequestImpl>& r)
    : server(s), mdr(r) {
    // LOOKUP 依赖名字的绑定，故挂在末级目录项上。
    if (mdr->client_request->get_op() == CEPH_MDS_OP_LOOKUP)
      mdr->batch_op_map = &mdr->dn[0].back()->batch_ops;
    else
      // 只有直接按号码查询的 GETATTR 才会走到这里，以目标 inode 为批次宿主。
      mdr->batch_op_map = &mdr->in[0]->batch_ops;
  }
  // 加入等待队列后由队首统一转发或分发结果。
  void add_request(const ceph::ref_t<MDRequestImpl>& r) override {
    batch_reqs.push_back(r);
  }
  // 仅在队首被取消并清理时选出接替者，由 MDCache 排队重试。
  ceph::ref_t<MDRequestImpl> find_new_head() override {
    while (!batch_reqs.empty()) {
      // 先把尾部引用移到局部变量，弹出后仍可检查候选请求。
      auto r = std::move(batch_reqs.back());
      batch_reqs.pop_back();
      // 已取消的成员不能接管尚未完成的查找。
      if (r->killed)
	continue;

      // 把索引归属移给新队首，旧请求清理时不再管理该批次。
      r->batch_op_map = mdr->batch_op_map;
      mdr->batch_op_map = nullptr;
      mdr = r;
      return mdr;
    }
    // 已无可接手的请求，调用方可以移除批次记录。
    return nullptr;
  }
  // 整批请求指向同一 rank，各客户端收到转发通知后自行重发。
  void _forward(mds_rank_t t) override {
    MDCache* mdcache = server->mdcache;
    // 外层 request_forward 会清理队首，这里只取走原消息并尝试通知客户端。
    mdcache->mds->forward_message_mds(mdr, t);
    // 更新队首的处理时间，队首本身留给外层清理。
    mdr->set_mds_stamp(ceph_clock_now());
    for (auto& m : batch_reqs) {
      // 对每个未取消的跟随者尝试通知重发，再清理本端请求。
      if (!m->killed)
	mdcache->request_forward(m, t);
    }
    // 释放批次对全部跟随者的引用，包括上面跳过的已取消请求。
    batch_reqs.clear();
  }
  // 复用查找结果，保留每个请求各自的会话和事务号。
  void _respond(int r) override {
    // 用完成查找的时点更新队首记录，之后逐个处理还活着的成员。
    mdr->set_mds_stamp(ceph_clock_now());
    for (auto& m : batch_reqs) {
      if (!m->killed) {
	// 借用队首固定的轨迹指针，在队首收尾前按各自会话编码能力与租约。
	m->tracei = mdr->tracei;
	m->tracedn = mdr->tracedn;
	server->respond_to_request(m, r);
      }
    }
    // 跟随请求全部处理后才允许队首释放其持有的资源。
    batch_reqs.clear();
    // 直接走最终回包，避免再次向本批次分发。
    server->reply_client_request(mdr, ceph::make_message<MClientReply>(*mdr->client_request, r));
  }
  void print(std::ostream& o) const override {
    o << "[batch front=" << *mdr << "]";
  }
};

// 日志完成上下文把提交阶段和具体操作的收尾连接起来。
class ServerLogContext : public MDSLogContextBase {
protected:
  // 由发起日志操作的服务实例应用结果。
  Server *server;
  // 日志回调与原请求共用同一 rank。
  MDSRank *get_mds() override
  {
    return server->mds;
  }

  // 会话日志可以没有对应的元数据请求。
  MDRequestRef mdr;
  // 批量完成时在取得 mds_lock 前记录日志进度，具体收尾仍要等锁内回调。
  void pre_finish(int r) override {
    if (mdr)
      mdr->mark_event("journal_committed: ");
  }
public:
  // 独立会话事件仅保留服务入口。
  explicit ServerLogContext(Server *s) : server(s) {
    ceph_assert(server != NULL);
  }
  // 请求型事件持有引用直到日志回调结束。
  explicit ServerLogContext(Server *s, const MDRequestRef& r) : server(s), mdr(r) {
    ceph_assert(server != NULL);
  }
};

void Server::create_logger()
{
  PerfCountersBuilder plb(g_ceph_context, "mds_server", l_mdss_first, l_mdss_last);

  plb.add_u64_counter(l_mdss_handle_client_request, "handle_client_request",
                      "Client requests", "hcr", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_handle_peer_request, "handle_peer_request",
                      "Peer requests", "hsr", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_handle_client_session,
                      "handle_client_session", "Client session messages", "hcs",
                      PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_cap_revoke_eviction, "cap_revoke_eviction",
                      "Cap Revoke Client Eviction", "cre", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_session_recall_throttle, "session_recall_throttle",
                      "Session recall throttle counter", "srt", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_session_recall_throttle2o, "session_recall_throttle2o",
                      "Session recall throttle2o counter", "srt2", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_global_recall_throttle, "global_recall_throttle",
        "Global recall throttle counter", "grt", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64_counter(l_mdss_cap_acquisition_throttle,
                      "cap_acquisition_throttle", "Cap acquisition throttle counter", "cat",
                      PerfCountersBuilder::PRIO_INTERESTING);

  // fop latencies are useful
  plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  plb.add_time_avg(l_mdss_req_lookuphash_latency, "req_lookuphash_latency",
                   "Request type lookup hash of inode latency");
  plb.add_time_avg(l_mdss_req_lookupino_latency, "req_lookupino_latency",
                   "Request type lookup inode latency");
  plb.add_time_avg(l_mdss_req_lookupparent_latency, "req_lookupparent_latency",
                   "Request type lookup parent latency");
  plb.add_time_avg(l_mdss_req_lookupname_latency, "req_lookupname_latency",
                   "Request type lookup name latency");
  plb.add_time_avg(l_mdss_req_lookup_latency, "req_lookup_latency",
                   "Request type lookup latency");
  plb.add_time_avg(l_mdss_req_lookupsnap_latency, "req_lookupsnap_latency",
                   "Request type lookup snapshot latency");
  plb.add_time_avg(l_mdss_req_getattr_latency, "req_getattr_latency",
                   "Request type get attribute latency");
  plb.add_time_avg(l_mdss_req_setattr_latency, "req_setattr_latency",
                   "Request type set attribute latency");
  plb.add_time_avg(l_mdss_req_setlayout_latency, "req_setlayout_latency",
                   "Request type set file layout latency");
  plb.add_time_avg(l_mdss_req_setdirlayout_latency, "req_setdirlayout_latency",
                   "Request type set directory layout latency");
  plb.add_time_avg(l_mdss_req_getvxattr_latency, "req_getvxattr_latency",
                   "Request type get virtual extended attribute latency");
  plb.add_time_avg(l_mdss_req_setxattr_latency, "req_setxattr_latency",
                   "Request type set extended attribute latency");
  plb.add_time_avg(l_mdss_req_rmxattr_latency, "req_rmxattr_latency",
                   "Request type remove extended attribute latency");
  plb.add_time_avg(l_mdss_req_readdir_latency, "req_readdir_latency",
                   "Request type read directory latency");
  plb.add_time_avg(l_mdss_req_setfilelock_latency, "req_setfilelock_latency",
                   "Request type set file lock latency");
  plb.add_time_avg(l_mdss_req_getfilelock_latency, "req_getfilelock_latency",
                   "Request type get file lock latency");
  plb.add_time_avg(l_mdss_req_create_latency, "req_create_latency",
                   "Request type create latency");
  plb.add_time_avg(l_mdss_req_open_latency, "req_open_latency",
                   "Request type open latency");
  plb.add_time_avg(l_mdss_req_mknod_latency, "req_mknod_latency",
                   "Request type make node latency");
  plb.add_time_avg(l_mdss_req_link_latency, "req_link_latency",
                   "Request type link latency");
  plb.add_time_avg(l_mdss_req_unlink_latency, "req_unlink_latency",
                   "Request type unlink latency");
  plb.add_time_avg(l_mdss_req_rmdir_latency, "req_rmdir_latency",
                   "Request type remove directory latency");
  plb.add_time_avg(l_mdss_req_rename_latency, "req_rename_latency",
                   "Request type rename latency");
  plb.add_time_avg(l_mdss_req_mkdir_latency, "req_mkdir_latency",
                   "Request type make directory latency");
  plb.add_time_avg(l_mdss_req_symlink_latency, "req_symlink_latency",
                   "Request type symbolic link latency");
  plb.add_time_avg(l_mdss_req_lssnap_latency, "req_lssnap_latency",
                   "Request type list snapshot latency");
  plb.add_time_avg(l_mdss_req_mksnap_latency, "req_mksnap_latency",
                   "Request type make snapshot latency");
  plb.add_time_avg(l_mdss_req_rmsnap_latency, "req_rmsnap_latency",
                   "Request type remove snapshot latency");
  plb.add_time_avg(l_mdss_req_renamesnap_latency, "req_renamesnap_latency",
                   "Request type rename snapshot latency");
  plb.add_time_avg(l_mdss_req_snap_md_op_latency, "req_snap_md_op_latency",
                   "Request type snapshot metadata op latency");
  plb.add_time_avg(l_mdss_req_snapdiff_latency, "req_snapdiff_latency",
		   "Request type snapshot difference latency");
    plb.add_time_avg(l_mdss_req_file_blockdiff_latency, "req_blockdiff_latency",
		   "Request type file blockdiff latency");

  plb.set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);
  plb.add_u64_counter(l_mdss_dispatch_client_request, "dispatch_client_request",
                      "Client requests dispatched");
  plb.add_u64_counter(l_mdss_dispatch_peer_request, "dispatch_server_request",
                      "Server requests dispatched");

  logger = plb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(logger);
}

// 从同一 rank 取得缓存和日志，读取初始请求策略。
Server::Server(MDSRank *m, MetricsHandler *metrics_handler) :
  mds(m), 
  mdcache(mds->mdcache), mdlog(mds->mdlog),
  inject_rename_corrupt_dentry_first(g_conf().get_val<double>("mds_inject_rename_corrupt_dentry_first")),
  recall_throttle(g_conf().get_val<double>("mds_recall_max_decay_rate")),
  metrics_handler(metrics_handler)
{
  // 分别控制权威转发、关闭会话的重放以及查询合并。
  forward_all_requests_to_auth = g_conf().get_val<bool>("mds_forward_all_requests_to_auth");
  replay_unsafe_with_closed_session = g_conf().get_val<bool>("mds_replay_unsafe_with_closed_session");
  allow_batched_ops = g_conf().get_val<bool>("mds_allow_batched_ops");
  cap_revoke_eviction_timeout = g_conf().get_val<double>("mds_cap_revoke_eviction_timeout");
  max_snaps_per_dir = g_conf().get_val<uint64_t>("mds_max_snaps_per_dir");
  delegate_inos_pct = g_conf().get_val<uint64_t>("mds_client_delegate_inos_pct");
  // 目录遍历会结合已持能力数和近期获取速率判断是否限流。
  max_caps_per_client = g_conf().get_val<uint64_t>("mds_max_caps_per_client");
  cap_acquisition_throttle = g_conf().get_val<uint64_t>("mds_session_cap_acquisition_throttle");
  max_caps_throttle_ratio = g_conf().get_val<double>("mds_session_max_caps_throttle_ratio");
  caps_throttle_retry_request_timeout = g_conf().get_val<double>("mds_cap_acquisition_throttle_retry_request_timeout");
  dir_max_entries = g_conf().get_val<uint64_t>("mds_dir_max_entries");
  bal_fragment_size_max = g_conf().get_val<int64_t>("mds_bal_fragment_size_max");
  dispatch_client_request_delay = g_conf().get_val<std::chrono::milliseconds>("mds_server_dispatch_client_request_delay");
  dispatch_killpoint_random = g_conf().get_val<double>("mds_server_dispatch_killpoint_random");
  // 会话打开时向支持协商的客户端返回这两组特性。
  supported_features = feature_bitset_t(CEPHFS_FEATURES_MDS_SUPPORTED);
  supported_metric_spec = feature_bitset_t(CEPHFS_METRIC_FEATURES_ALL);
}

// 销毁时释放仍未被重连完成路径取走的回调。
Server::~Server() {
  g_ceph_context->get_perfcounters_collection()->remove(logger);
  delete logger;
  delete reconnect_done;
}

// 先按恢复阶段分流，再把可执行的消息交给对应入口。
void Server::dispatch(const cref_t<Message> &m)
{
  switch (m->get_type()) {
  // 重连本身推进恢复，不能等到正常服务才接收。
  case CEPH_MSG_CLIENT_RECONNECT:
    // 重连状态机自行决定等待、拒绝还是接纳该客户端。
    handle_client_reconnect(ref_cast<MClientReconnect>(m));
    return;
  }

/*
 *In reconnect phase, client sent unsafe requests to mds before reconnect msg. Seting sessionclosed_isok will handle scenario like this:

1. In reconnect phase, client sent unsafe requests to mds.
2. It reached reconnect timeout. All sessions without sending reconnect msg in time, some of which may had sent unsafe requests, are marked as closed.
(Another situation is #31668, which will deny all client reconnect msg to speed up reboot).
3.So these unsafe request from session without sending reconnect msg in time or being denied could be handled in clientreplay phase.

*/
  bool sessionclosed_isok = replay_unsafe_with_closed_session;
  // active?
  // handle_peer_request()/handle_client_session() will wait if necessary
  if (m->get_type() == CEPH_MSG_CLIENT_REQUEST && !mds->is_active()) {
    const auto &req = ref_cast<MClientRequest>(m);
    // requests from another mds have no session, they wait for active below
    // 只在重连窗口收集客户端直接送来的待重放请求。
    if (!req->get_source().is_mds() &&
	(mds->is_reconnect() || mds->get_want_state() == CEPH_MDS_STATE_RECONNECT)) {
      // 从消息连接取得会话，后续按会话内的事务号去重。
      Session *session = mds->get_session(req);
      // 放宽关闭状态的检查仍要求存在会话对象。
      if (!session || (!session->is_open() && !sessionclosed_isok)) {
	dout(5) << "session is closed, dropping " << req->get_reqid() << dendl;
	return;
      }
      bool queue_replay = false;
      dout(5) << "dispatch request in up:reconnect: " << *req << dendl;
      // 重放和异步操作都可能携带已经交给客户端的 inode 号。
      if (req->is_replay() || req->is_async()) {
	dout(3) << "queuing replayed op" << dendl;
	queue_replay = true;
	// 已完成的事务不再登记待重放的分配。
	if (req->head.ino &&
	    !session->have_completed_request(req->get_reqid().tid, nullptr)) {
	  inodeno_t ino(req->head.ino);
	  // 把待重放的创建号码留给缓存恢复流程识别。
	  mdcache->add_replay_ino_alloc(ino);
	  // 必要时把重放要用的号码从空闲集移回委托集。
	  if (replay_unsafe_with_closed_session &&
	      session->free_prealloc_inos.contains(ino)) {
	    // don't purge inodes that will be created by later replay
	    session->free_prealloc_inos.erase(ino);
	    session->delegated_inos.insert(ino);
	  }
	}
      // 普通重试只有命中已完成记录才进入本轮重放。
      } else if (req->get_retry_attempt()) {
	// process completed request in clientreplay stage. The completed request
	// might have created new file/directorie. This guarantees MDS sends a reply
	// to client before other request modifies the new file/directorie.
        bool r = session->have_completed_request(req->get_reqid().tid, NULL);
	if (r) {
	  dout(3) << __func__ << ": queuing completed op" << dendl;
	  queue_replay = true;
	} else {
          dout(20) << __func__  << ": request not complete" << dendl;
        }
	// this request was created before the cap reconnect message, drop any embedded
	// cap releases.
	// 普通重试可能早于能力重连消息生成，不能再消费其中的旧释放信息。
	req->releases.clear();
      }
      if (queue_replay) {
	// 标记与入队配对，稍后可在 CLIENTREPLAY 阶段通过下方检查。
	req->mark_queued_for_replay();
	// 使用消息级重试，因为此时还没有在缓存中建立请求。
	mds->enqueue_replay(new C_MDS_RetryMessage(mds, m));
	return;
      }
    }

    bool wait_for_active = true;
    // 停机期间仍允许处理请求，重放阶段只放行先前排队的请求。
    if (mds->is_stopping()) {
      wait_for_active = false;
    } else if (mds->is_clientreplay()) {
      if (req->is_queued_for_replay()) {
	wait_for_active = false;
      }
    }
    if (wait_for_active) {
      dout(3) << "not active yet, waiting" << dendl;
      // 保留原消息，进入活动状态后重新走分派。
      mds->wait_for_active(new C_MDS_RetryMessage(mds, m));
      return;
    }
  }

  switch (m->get_type()) {
  case CEPH_MSG_CLIENT_SESSION:
    // 会话控制消息直接改变会话状态，不经过普通操作调度。
    handle_client_session(ref_cast<MClientSession>(m));
    return;
  case CEPH_MSG_CLIENT_REQUEST:
    // 客户端请求先交给调度器，实际建请求在 handle_client_request。
    mds->mds_dmclock_scheduler->handle_client_request(ref_cast<MClientRequest>(m));
    return;
  case CEPH_MSG_CLIENT_REPLY:
    // 这是本端主动发起的内部客户端请求的返回方向。
    handle_client_reply(ref_cast<MClientReply>(m));
    return;
  case CEPH_MSG_CLIENT_RECLAIM:
    // 接管旧客户端状态需要独立校验身份和目标 UUID。
    handle_client_reclaim(ref_cast<MClientReclaim>(m));
    return;
  case MSG_MDS_PEER_REQUEST:
    // 对端协作消息按请求轮次继续此前的锁或见证操作。
    handle_peer_request(ref_cast<MMDSPeerRequest>(m));
    return;
  default:
    derr << "Server unknown message " << m->get_type() << " from peer type " << m->get_connection()->get_peer_type() << dendl;
    ceph_abort_msg("server unknown message  " + to_string(m->get_type()) + " from peer type " + to_string(m->get_connection()->get_peer_type()));  
  }
}



// ----------------------------------------------------------
// SESSION management

// 将会话状态变更和号码回收所需的快照带到日志完成点。
class C_MDS_session_finish : public ServerLogContext {
  // 对应提交时选中的会话。
  Session *session;
  // 用状态序号识别等待期间发生的重新打开或关闭。
  uint64_t state_seq;
  // 区分打开和关闭两类日志。
  bool open;
  // 记录本次投影的会话表版本。
  version_t cmapv;
  // 可以直接归还号码表的预分配范围。
  interval_set<inodeno_t> inos_to_free;
  // 对应释放操作投影后的号码表版本。
  version_t inotablev;
  // 已委托的号码可能存在对象，需要先清理。
  interval_set<inodeno_t> inos_to_purge;
  // 保留登记待清理范围的日志段。
  LogSegmentRef ls = nullptr;
  // 可选的外层通知在会话记账之后触发。
  Context *fin;
public:
  // 打开会话时没有待释放的号码。
  C_MDS_session_finish(Server *srv, Session *se, uint64_t sseq, bool s, version_t mv, Context *fin_ = nullptr) :
    ServerLogContext(srv), session(se), state_seq(sseq), open(s), cmapv(mv), inotablev(0), fin(fin_) { }
  // 关闭会话时复制两类号码集合，避免等待期间集合变化。
  C_MDS_session_finish(Server *srv, Session *se, uint64_t sseq, bool s, version_t mv,
		       const interval_set<inodeno_t>& to_free, version_t iv,
		       const interval_set<inodeno_t>& to_purge, LogSegmentRef const& _ls, Context *fin_ = nullptr) :
    ServerLogContext(srv), session(se), state_seq(sseq), open(s), cmapv(mv),
    inos_to_free(to_free), inotablev(iv), inos_to_purge(to_purge), ls(_ls), fin(fin_) {}
  // 先应用日志对应的状态，再通知驱逐等外层操作。
  void finish(int r) override {
    ceph_assert(r == 0);
    // 即使状态序号过期，仍要先完成号码和会话表记账。
    server->_session_logged(session, state_seq, open, cmapv, inos_to_free, inotablev, inos_to_purge, ls);
    if (fin) {
      fin->complete(r);
    }
  }
};

// 从会话元数据匹配 UUID，重复匹配时优先保留正在接管的会话。
Session* Server::find_session_by_uuid(std::string_view uuid)
{
  Session* session = nullptr;
  for (auto& it : mds->sessionmap.get_sessions()) {
    auto& metadata = it.second->info.client_metadata;

    auto p = metadata.find("uuid");
    // 没有上报 UUID 的会话不会成为接管目标。
    if (p == metadata.end() || p->second != uuid)
      continue;

    if (!session) {
      session = it.second;
    } else if (!session->reclaiming_from) {
      ceph_assert(it.second->reclaiming_from == session);
      session = it.second;
    } else {
      ceph_assert(session->reclaiming_from == it.second);
    }
  }
  return session;
}

// 仅接受已打开或暂时失活的会话发起重置。
void Server::reclaim_session(Session *session, const cref_t<MClientReclaim> &m)
{
  if (!session->is_open() && !session->is_stale()) {
    dout(10) << "session not open, dropping this req" << dendl;
    return;
  }

  auto reply = make_message<MClientReclaimReply>(0);
  // 缺少目标标识时直接返回参数错误。
  if (m->get_uuid().empty()) {
    dout(10) << __func__ << " invalid message (no uuid)" << dendl;
    reply->set_result(-EINVAL);
    mds->send_message_client(reply, session);
    return;
  }

  unsigned flags = m->get_flags();
  // 当前只支持单独的 RESET 操作。
  if (flags != CEPH_RECLAIM_RESET) { // currently only support reset
    dout(10) << __func__ << " unsupported flags" << dendl;
    reply->set_result(-EINVAL);
    mds->send_message_client(reply, session);
    return;
  }

  Session* target = find_session_by_uuid(m->get_uuid());
  if (target) {
    // UUID 只用于定位，接管双方还必须具有相同认证名。
    if (session->info.auth_name != target->info.auth_name) {
      dout(10) << __func__ << " session auth_name " << session->info.auth_name
	       << " != target auth_name " << target->info.auth_name << dendl;
      reply->set_result(-EPERM);
      mds->send_message_client(reply, session);
      return;
    }

    ceph_assert(!target->reclaiming_from);
    ceph_assert(!session->reclaiming_from);
    // 暂存旧会话并把其地址带回请求方。
    session->reclaiming_from = target;
    reply->set_addrs(entity_addrvec_t(target->info.inst.addr));
  } else {
    derr << ": could not find session by uuid:" << m->get_uuid() << dendl;
    mds->sessionmap.dump();
  }

  if (flags & CEPH_RECLAIM_RESET) {
    finish_reclaim_session(session, reply);
  } else ceph_assert(0); /* no other flags are handled at this time */
}

// 解除接管关系后决定是直接关闭旧会话还是先驱逐。
void Server::finish_reclaim_session(Session *session, const ref_t<MClientReclaimReply> &reply)
{
  Session *target = session->reclaiming_from;
  if (target) {
    // 清掉原关联，防止后续结束消息再次驱逐同一目标。
    session->reclaiming_from = nullptr;

    Context *send_reply;
    if (reply) {
      int64_t session_id = session->get_client().v;
      // 等待期间请求方也可能消失，按客户端号重新查找会话。
      send_reply = new LambdaContext([this, session_id, reply](int r) {
	    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
	    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(session_id));
	    if (!session) {
	      return;
	    }
	    // 回复携带完成时看到的 OSDMap 版本。
	    auto epoch = mds->objecter->with_osdmap([](const OSDMap &map){ return map.get_epoch(); });
	    reply->set_epoch(epoch);
	    mds->send_message_client(reply, session);
	  });
    } else {
      send_reply = nullptr;
    }

    bool blocklisted = mds->objecter->with_osdmap([target](const OSDMap &map) {
	  return map.is_blocklisted(target->info.inst.addr);
	});

    // 地址已被封禁或策略无需封禁时直接关闭。
    if (blocklisted || !g_conf()->mds_session_blocklist_on_evict) {
      kill_session(target, send_reply);
    } else {
      CachedStackStringStream css;
      // 需要封禁时将回复回调交给异步驱逐流程。
      mds->evict_client(target->get_client().v, false, true, *css, send_reply);
    }
  // 未找到旧会话时无需等待驱逐。
  } else if (reply) {
    mds->send_message_client(reply, session);
  }
}

// 校验文件系统权限及恢复阶段后再处理接管协议。
void Server::handle_client_reclaim(const cref_t<MClientReclaim> &m)
{
  Session *session = mds->get_session(m);
  uint32_t flags = m->get_flags();
  dout(3) << __func__ <<  " " << *m << " from " << m->get_source() << dendl;
  ceph_assert(m->is_a_client()); // should _not_ come from an mds!

  if (!session) {
    dout(0) << " ignoring sessionless msg " << *m << dendl;
    return;
  }

  std::string_view fs_name = mds->mdsmap->get_fs_name();
  // 没有该文件系统读取权限的会话不能发起接管。
  if (!fs_name.empty() && !session->fs_name_capable(fs_name, MAY_READ)) {
    dout(0) << " dropping message not allowed for this fs_name: " << *m << dendl;
    return;
  }

  // 重放前先等待会话状态恢复。
  if (mds->get_state() < MDSMap::STATE_CLIENTREPLAY) {
    mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
    return;
  }

  if (flags & MClientReclaim::FLAG_FINISH) {
    // FINISH 不能与其他操作位混用。
    if (flags ^ MClientReclaim::FLAG_FINISH) {
      dout(0) << __func__ << " client specified FLAG_FINISH with other flags."
                             " Other flags:" << flags << dendl;
      auto reply = make_message<MClientReclaimReply>(0);
      reply->set_result(-EINVAL);
      mds->send_message_client(reply, session);
      return;
    }
    // 结束消息不额外传入重置回复，已有接管关系仍要清理。
    finish_reclaim_session(session);
  } else {
    reclaim_session(session, m);
  }
}

// 会话控制消息按操作分别检查恢复阶段和推送序号。
void Server::handle_client_session(const cref_t<MClientSession> &m)
{
  version_t pv;
  Session *session = mds->get_session(m);

  dout(3) << "handle_client_session " << *m << " from " << m->get_source() << dendl;
  ceph_assert(m->is_a_client()); // should _not_ come from an mds!

  // 无会话可用时只能沿原连接发送拒绝消息。
  if (!session) {
    dout(0) << " ignoring sessionless msg " << *m << dendl;
    auto reply = make_message<MClientSession>(CEPH_SESSION_REJECT);
    reply->metadata["error_string"] = "sessionless";
    mds->send_message(reply, m->get_connection());
    return;
  }

  std::string_view fs_name = mds->mdsmap->get_fs_name();
  // 在进入任何会话操作前核对认证范围中的文件系统名。
  if (!fs_name.empty() && !session->fs_name_capable(fs_name, MAY_READ)) {
    dout(0) << " dropping message not allowed for this fs_name: " << *m << dendl;
    auto reply = make_message<MClientSession>(CEPH_SESSION_REJECT);
    reply->metadata["error_string"] = "client doesn't have caps for FS \"" +
				      std::string(fs_name) + "\"";
    mds->send_message(std::move(reply), m->get_connection());
    return;
  }

  // 续约无需等待重放，关闭则要等到活动阶段。
  if (m->get_op() == CEPH_SESSION_REQUEST_RENEWCAPS) {
    // always handle renewcaps (state >= MDSMap::STATE_RECONNECT)
  } else if (m->get_op() == CEPH_SESSION_REQUEST_CLOSE) {
    // close requests need to be handled when mds is active
    if (mds->get_state() < MDSMap::STATE_ACTIVE) {
      mds->wait_for_active(new C_MDS_RetryMessage(mds, m));
      return;
    }
  } else {
    if (mds->get_state() < MDSMap::STATE_CLIENTREPLAY) {
      mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
      return;
    }
  }

  if (logger)
    logger->inc(l_mdss_handle_client_session);

  uint64_t sseq = 0;
  switch (m->get_op()) {
  case CEPH_SESSION_REQUEST_OPEN:
    // 文件系统禁止新会话时在投影状态之前拒绝。
    if(mds->mdsmap->test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
      dout(0) << "new sessions are not permitted, enable again via"
                 "`ceph fs set <fs_name> refuse_client_session false`" << dendl;
      auto reply = make_message<MClientSession>(CEPH_SESSION_REJECT);
      reply->metadata["error_string"] = "new sessions are not permitted,"
                                        " enable again via `ceph fs set"
                                        " <fs_name> refuse_client_session false`";
      mds->send_message(reply, m->get_connection());
      return;
    }
    // 标记客户端主动打开，避免导入回滚误关此会话。
    if (!session->client_opened) {
      session->client_opened = true;
    }
    if (session->is_closing()) {
      // 等旧关闭日志安全后重试，避免两次状态转换交错。
      mdlog->wait_for_safe(
        new MDSInternalContextWrapper(mds, new C_MDS_RetryMessage(mds, m)));
      return;
    } else if (session->is_opening() ||
	session->is_open() ||
	session->is_stale() ||
	session->is_killing() ||
	terminating_sessions) {
      // 支持状态通知的客户端可在重复打开时重新取得会话信息。
      if (m->supported_features.test(CEPHFS_FEATURE_NOTIFY_SESSION_STATE)) {
	// 已打开且本端未停机时才重发打开确认。
	if (session->is_open() && !mds->is_stopping()) {
          dout(10) << "currently already opened" << dendl;

          auto reply = make_message<MClientSession>(CEPH_SESSION_OPEN,
                                                    session->get_push_seq());
          if (session->info.has_feature(CEPHFS_FEATURE_MIMIC))
            reply->supported_features = supported_features;
          session->auth_caps.get_cap_auths(&reply->cap_auths);
          mds->send_message_client(reply, session);
          // 打开确认之外还要单独通知只读状态。
          if (mdcache->is_readonly()) {
            auto m = make_message<MClientSession>(CEPH_SESSION_FORCE_RO);
            mds->send_message_client(m, session);
          }
	}
      }
      dout(10) << "currently " << session->get_state_name()
               << ", dropping this req" << dendl;
      return;
    }
    ceph_assert(session->is_closed() || session->is_closing());

    // 即使客户端从未成功打开过，停机期间也不新增会话。
    if (mds->is_stopping()) {
      dout(10) << "mds is stopping, dropping open req" << dendl;
      return;
    }

    {
      auto& addr = session->info.inst.addr;
      // 后续特性与挂载路径校验都使用本次上报的元数据。
      session->set_client_metadata(client_metadata_t(m->metadata, m->supported_features, m->metric_spec));
      auto& client_metadata = session->info.client_metadata;

      auto log_session_status = [this, m, session](std::string_view status, std::string_view err) {
        auto now = ceph_clock_now();
        auto throttle_elapsed = m->get_recv_complete_stamp() - m->get_throttle_stamp();
        auto elapsed = now - m->get_recv_stamp();
        CachedStackStringStream css;
        *css << "New client session:"
             << " addr=\"" <<  session->info.inst.addr << "\""
             << ",elapsed=" << elapsed
             << ",throttled=" << throttle_elapsed
             << ",status=\"" << status << "\"";
        if (!err.empty()) {
          *css << ",error=\"" << err << "\"";
        }
        const auto& metadata = session->info.client_metadata;
        if (auto it = metadata.find("root"); it != metadata.end()) {
          *css << ",root=\"" << it->second << "\"";
        }
        dout(2) << css->strv() << dendl;
      };

      // 所有打开拒绝共用协议编码，旧客户端不一定能接收原因字符串。
      auto send_reject_message = [this, &session, &log_session_status](std::string_view err_str, unsigned flags=0) {
	auto m = make_message<MClientSession>(CEPH_SESSION_REJECT, 0, flags);
	if (session->info.has_feature(CEPHFS_FEATURE_MIMIC))
	  m->metadata["error_string"] = err_str;
	mds->send_message_client(m, session);
        log_session_status("REJECTED", err_str);
      };

      // 以当前 OSDMap 检查客户端地址，已封禁者不能重新打开。
      bool blocklisted = mds->objecter->with_osdmap(
	  [&addr](const OSDMap &osd_map) -> bool {
	    return osd_map.is_blocklisted(addr);
	  });

      if (blocklisted) {
	dout(10) << "rejecting blocklisted client " << addr << dendl;
	// This goes on the wire and the "blacklisted" substring is
	// depended upon by the kernel client for detecting whether it
	// has been blocklisted.  If mounted with recover_session=clean
	// (since 5.4), it tries to automatically recover itself from
	// blocklisting.
        unsigned flags = 0;
	flags |= MClientSession::SESSION_BLOCKLISTED;
	send_reject_message("blocklisted (blacklisted)", flags);
	// 拒绝后清除本次带来的会话数据，防止后续尝试复用。
	session->clear();
	break;
      }

      // 老客户端未携带特性集合时从连接推断。
      if (client_metadata.features.empty())
	infer_supported_features(session, client_metadata);

      dout(20) << __func__ << " CEPH_SESSION_REQUEST_OPEN metadata entries:" << dendl;
      dout(20) << " features: '" << client_metadata.features << "'" << dendl;
      dout(20) << " metric specification: [" << client_metadata.metric_spec << "]" << dendl;
      for (const auto& p : client_metadata) {
	dout(20) << "  " << p.first << ": " << p.second << dendl;
      }

      // 从必需集合扣除已支持项，剩余任一项都阻止打开。
      feature_bitset_t missing_features = required_client_features;
      missing_features -= client_metadata.features;
      if (!missing_features.empty()) {
	CachedStackStringStream css;
	*css << "missing required features '" << missing_features << "'";
	send_reject_message(css->strv());
	mds->clog->warn() << "client session (" << session->info.inst
                          << ") lacks required features " << missing_features
                          << "; client supports " << client_metadata.features;
	session->clear();
	break;
      }

      std::string_view fs_name = mds->mdsmap->get_fs_name();
      bool client_caps_check = client_metadata.features.test(CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK);
      // 单独跟踪无法在客户端执行相关权限检查的会话。
      if (session->auth_caps.root_squash_in_caps(fs_name) && !client_caps_check) {
        mds->sessionmap.add_to_broken_root_squash_clients(session);
      }
      // Special case for the 'root' metadata path; validate that the claimed
      // root is actually within the caps of the session
      if (auto it = client_metadata.find("root"); it != client_metadata.end()) {
	auto claimed_root = it->second;
	CachedStackStringStream css;
	bool denied = false;
	// claimed_root has a leading "/" which we strip before passing
	// into caps check
	// 挂载根须为绝对路径，交给授权检查时去掉首个斜杠。
	if (claimed_root.empty() || claimed_root[0] != '/') {
	  denied = true;
	  *css << "invalue root '" << claimed_root << "'";
	} else if (!session->auth_caps.path_capable(claimed_root.substr(1))) {
	  denied = true;
	  *css << "non-allowable root '" << claimed_root << "'";
	}

	if (denied) {
	  // Tell the client we're rejecting their open
	  send_reject_message(css->strv());
	  mds->clog->warn() << "client session with " << css->strv()
			    << " denied (" << session->info.inst << ")";
	  session->clear();
	  break;
	}
      }

      // 已有相同 UUID 时拒绝新会话，避免接管目标不唯一。
      if (auto it = client_metadata.find("uuid"); it != client_metadata.end()) {
	if (find_session_by_uuid(it->second)) {
	  send_reject_message("duplicated session uuid");
	  mds->clog->warn() << "client session with duplicated session uuid '"
			    << it->second << "' denied (" << session->info.inst << ")";
	  session->clear();
	  break;
	}
      }

      // 首次打开的关闭态会话需先加入会话表才能投影版本。
      if (session->is_closed()) {
        mds->sessionmap.add_session(session);
      }

      // 先投影版本并进入 OPENING，完成回调再核对状态序号。
      pv = mds->sessionmap.mark_projected(session);
      // 保存 OPENING 对应的状态序号，以便日志完成时辨别旧事件。
      sseq = mds->sessionmap.set_state(session, Session::STATE_OPENING);
      mds->sessionmap.touch_session(session);
      auto fin = new LambdaContext([log_session_status = std::move(log_session_status)](int r){
        ceph_assert(r == 0);
        log_session_status("ACCEPTED", "");
      });
      // 把认证名和客户端元数据一起记入可重放的会话事件。
      mdlog->submit_entry(new ESession(m->get_source_inst(), true, pv,
      client_metadata, session->info.auth_name),
				new C_MDS_session_finish(this, session, sseq, true, pv, fin));
      // 推动日志写出，打开应答由完成回调发送。
      mdlog->flush();
    }
    break;

  case CEPH_SESSION_REQUEST_RENEWCAPS:
    if (session->is_open() || session->is_stale()) {
      mds->sessionmap.touch_session(session);
      // 失活会话恢复后让 Locker 重新评估此前暂停的能力。
      if (session->is_stale()) {
	mds->sessionmap.set_state(session, Session::STATE_OPEN);
	mds->locker->resume_stale_caps(session);
	mds->sessionmap.touch_session(session);
      }
      // 利用客户端仍需要的最早事务号裁剪去重记录。
      trim_completed_request_list(m->oldest_client_tid, session);
      // 续约回复回显请求序号，使客户端能匹配本次续约。
      auto reply = make_message<MClientSession>(CEPH_SESSION_RENEWCAPS, m->get_seq());
      mds->send_message_client(reply, session);
    } else {
      dout(10) << "ignoring renewcaps on non open|stale session (" << session->get_state_name() << ")" << dendl;
    }
    break;
    
  case CEPH_SESSION_REQUEST_CLOSE:
    {
      if (session->is_closed() || 
	  session->is_closing() ||
	  session->is_killing()) {
	dout(10) << "already closed|closing|killing, dropping this req" << dendl;
	return;
      }
      // 导入尚未完成时不能拆掉接收能力的会话。
      if (session->is_importing()) {
	dout(10) << "ignoring close req on importing session" << dendl;
	return;
      }
      ceph_assert(session->is_open() || 
	     session->is_stale() || 
	     session->is_opening());
      // 旧关闭消息未覆盖随后推送的状态，不能据此关闭。
      if (m->get_seq() < session->get_push_seq()) {
	dout(10) << "old push seq " << m->get_seq() << " < " << session->get_push_seq() 
		 << ", dropping" << dendl;
	return;
      }
      // We are getting a seq that is higher than expected.
      // Handle the same as any other seqn error.
      //
      // 超过本端推送进度的序号同样不可接受。
      if (m->get_seq() != session->get_push_seq()) {
	dout(0) << "old push seq " << m->get_seq() << " != " << session->get_push_seq()
		<< ", BUGGY!" << dendl;
	mds->clog->warn() << "incorrect push seq " << m->get_seq() << " != "
			  << session->get_push_seq() << ", dropping" << " from client : " << session->get_human_name();
	return;
      }
      // 序号一致才开始记录关闭事件。
      journal_close_session(session, Session::STATE_CLOSING, NULL);
    }
    break;

  case CEPH_SESSION_FLUSHMSG_ACK:
    // 按确认序号唤醒等待客户端处理消息的操作。
    finish_flush_session(session, m->get_seq());
    break;

  case CEPH_SESSION_REQUEST_FLUSH_MDLOG:
    // 客户端要求刷日志时只在正常活动阶段执行。
    if (mds->is_active())
      mdlog->flush();
    break;

  default:
    auto m = make_message<MClientSession>(CEPH_SESSION_REJECT);
    mds->send_message_client(m, session);
    derr << "Server received unknown message " << m->get_type() << ", closing session and blocklisting the client " << session->get_client() << dendl;
    CachedStackStringStream css;
    // 未知会话操作在拒绝后触发驱逐。
    mds->evict_client(session->get_client().v, false, true, *css, nullptr);
  }
}

// 只为有连接且支持该协议的打开会话建立消息屏障。
void Server::flush_session(Session *session, MDSGatherBuilder& gather) {
  if (!session->is_open() ||
      !session->get_connection() ||
      !session->get_connection()->has_feature(CEPH_FEATURE_EXPORT_PEER)) {
    return;
  }

  // 先按推送序号登记子回调，再要求客户端确认。
  version_t seq = session->wait_for_flush(gather.new_sub());
  mds->send_message_client(
    make_message<MClientSession>(CEPH_SESSION_FLUSHMSG, seq), session);
}

// 为涉及导出的各客户端共用一个完成集合。
void Server::flush_client_sessions(set<client_t>& client_set, MDSGatherBuilder& gather)
{
  for (const auto& client : client_set) {
    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
    ceph_assert(session);
    flush_session(session, gather);
  }
}

// 把本次确认覆盖的等待者交回 rank 排队执行。
void Server::finish_flush_session(Session *session, version_t seq)
{
  MDSContext::vec finished;
  // 提取已被该序号覆盖的等待者，不直接在确认栈中执行它们。
  session->finish_flush(seq, finished);
  mds->queue_waiters(finished);
}

// 日志完成后先兑现号码变动，再根据状态序号决定能否切换会话。
void Server::_session_logged(Session *session, uint64_t state_seq, bool open, version_t pv,
			     const interval_set<inodeno_t>& inos_to_free, version_t piv,
			     const interval_set<inodeno_t>& inos_to_purge, LogSegmentRef const& ls)
{
  dout(10) << "_session_logged " << session->info.inst
	   << " state_seq " << state_seq
	   << " " << (open ? "open":"close") << " " << pv
	   << " inos_to_free " << inos_to_free << " inotablev " << piv
	   << " inos_to_purge " << inos_to_purge << dendl;

  if (!open) {
    if (inos_to_purge.size()){
      ceph_assert(ls);
      // 委托过的号码转入日志段的清理集合，暂不直接归还。
      session->info.prealloc_inos.subtract(inos_to_purge);
      ls->purging_inodes.insert(inos_to_purge);
      // 只有可执行清理的阶段才立即发起对象删除。
      if (mds->is_clientreplay() || mds->is_active() || mds->is_stopping())
	// 对有遗留对象风险的号码发起清理，日志段跟踪其进度。
	mdcache->purge_inodes(inos_to_purge, ls);
    }

    if (inos_to_free.size()) {
      ceph_assert(piv);
      ceph_assert(session->is_closing() || session->is_killing() ||
	  session->is_opening()); // re-open closing session
      session->info.prealloc_inos.subtract(inos_to_free);
      // 对未使用的范围兑现先前投影的释放。
      mds->inotable->apply_release_ids(inos_to_free);
      ceph_assert(mds->inotable->get_version() == piv);
    }
    // 用剩余预分配范围重建空闲集并清空旧委托关系。
    session->free_prealloc_inos = session->info.prealloc_inos;
    session->delegated_inos.clear();
  }

  // 即使稍后发现序号过期，本次日志对应的会话表更新仍须记脏。
  mds->sessionmap.mark_dirty(session);

  // apply
  // 旧事件仍须记账，但不能覆盖更新的会话状态。
  if (session->get_state_seq() != state_seq) {
    dout(10) << " journaled state_seq " << state_seq << " != current " << session->get_state_seq()
	     << ", noop" << dendl;
    // close must have been canceled (by an import?), or any number of other things..
  } else if (open) {
    // 打开生效后将会话纳入请求调度。
    mds->mds_dmclock_scheduler->add_session(session);
    ceph_assert(session->is_opening());
    mds->sessionmap.set_state(session, Session::STATE_OPEN);
    mds->sessionmap.touch_session(session);
    metrics_handler->add_session(session);
    ceph_assert(session->get_connection());
    auto reply = make_message<MClientSession>(CEPH_SESSION_OPEN);
    // 只向理解协商字段的客户端提供特性和指标集合。
    if (session->info.has_feature(CEPHFS_FEATURE_MIMIC)) {
      reply->supported_features = supported_features;
      reply->metric_spec = supported_metric_spec;
    }
    session->auth_caps.get_cap_auths(&reply->cap_auths);
    auto delay = g_conf().get_val<double>("mds_inject_session_open_reply_delay");
    if (unlikely(delay > 0)) {
      // the session is open here, but the client is not told so until the
      // reply goes out; pushes to the session meanwhile race the reply.
      dout(0) << __func__ << " delaying session open reply to "
	      << session->info.inst << " by " << delay << "s (injected)" << dendl;
      int64_t session_id = session->get_client().v;
      mds->timer.add_event_after(delay, new LambdaContext([this, session_id, reply](int r) {
	    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
	    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(session_id));
	    if (!session || !session->is_open()) {
	      return;
	    }
	    mds->send_message_client(reply, session);
	  }));
    } else {
      mds->send_message_client(reply, session);
    }
    // 文件系统已经只读时新会话还需要收到单独的状态通知。
    if (mdcache->is_readonly()) {
      auto m = make_message<MClientSession>(CEPH_SESSION_FORCE_RO);
      mds->send_message_client(m, session);
    }
  } else if (session->is_closing() ||
	     session->is_killing()) {
    // kill any lingering capabilities, leases, requests
    bool killing = session->is_killing();
    // 逐个移除 inode 能力，向 Locker 区分正常关闭与强制终止。
    while (!session->caps.empty()) {
      Capability *cap = session->caps.front();
      CInode *in = cap->get_inode();
      dout(20) << " killing capability " << ccap_string(cap->issued()) << " on " << *in << dendl;
      mds->locker->remove_client_cap(in, cap, killing);
    }
    // 目录项租约独立于 inode 能力，也要逐项撤销。
    while (!session->leases.empty()) {
      ClientLease *r = session->leases.front();
      CDentry *dn = static_cast<CDentry*>(r->parent);
      dout(20) << " killing client lease of " << *dn << dendl;
      dn->remove_client_lease(r, mds->locker);
    }
    // 已关闭客户端不应继续阻塞重连或重放完成。
    if (client_reconnect_gather.erase(session->info.get_client())) {
      dout(20) << " removing client from reconnect set" << dendl;
      if (client_reconnect_gather.empty()) {
        dout(7) << " client " << session->info.inst << " was last reconnect, finishing" << dendl;
        reconnect_gather_finish();
      }
    }
    // 若此客户端也在等待接管，其退出可能让重放得以结束。
    if (client_reclaim_gather.erase(session->info.get_client())) {
      dout(20) << " removing client from reclaim set" << dendl;
      if (client_reclaim_gather.empty()) {
        dout(7) << " client " << session->info.inst << " was last reclaimed, finishing" << dendl;
	mds->maybe_clientreplay_done();
      }
    }
    
    if (session->is_closing()) {
      // mark con disposable.  if there is a fault, we will get a
      // reset and clean it up.  if the client hasn't received the
      // CLOSE message yet, they will reconnect and get an
      // ms_handle_remote_reset() and realize they had in fact closed.
      // do this *before* sending the message to avoid a possible
      // race.
      if (session->get_connection()) {
        // Conditional because terminate_sessions will indiscrimately
        // put sessions in CLOSING whether they ever had a conn or not.
        // 正常关闭允许最后的关闭消息发出后丢弃连接。
        session->get_connection()->mark_disposable();
      }

      mds->mds_dmclock_scheduler->remove_session(session);
      // reset session
      // 发送正常关闭确认后再清理会话并移出会话表。
      mds->send_message_client(make_message<MClientSession>(CEPH_SESSION_CLOSE), session);
      mds->sessionmap.set_state(session, Session::STATE_CLOSED);
      session->clear();
      metrics_handler->remove_session(session);
      mds->sessionmap.remove_session(session);
    } else if (session->is_killing()) {
      // destroy session, close connection
      if (session->get_connection()) {
        // 强制终止直接断开连接并移除会话。
        session->get_connection()->mark_down();
        mds->sessionmap.set_state(session, Session::STATE_CLOSED);
        session->set_connection(nullptr);
      }
      mds->mds_dmclock_scheduler->remove_session(session);
      metrics_handler->remove_session(session);
      mds->sessionmap.remove_session(session);
    } else {
      ceph_abort();
    }
  } else {
    ceph_abort();
  }
}

/**
 * Inject sessions from some source other than actual connections.
 *
 * For example:
 *  - sessions inferred from journal replay
 *  - sessions learned from other MDSs during rejoin
 *  - sessions learned from other MDSs during dir/caps migration
 *  - sessions learned from other MDSs during a cross-MDS rename
 */
// 导入能力前准备接收会话，返回最后投影的会话表版本。
version_t Server::prepare_force_open_sessions(map<client_t,entity_inst_t>& cm,
					      map<client_t,client_metadata_t>& cmm,
					      map<client_t, pair<Session*,uint64_t> >& smap)
{
  version_t pv = mds->sessionmap.get_projected();

  dout(10) << "prepare_force_open_sessions " << pv 
	   << " on " << cm.size() << " clients"
	   << dendl;

  mds->objecter->with_osdmap(
      [this, &cm, &cmm](const OSDMap &osd_map) {
	for (auto p = cm.begin(); p != cm.end(); ) {
	  // 同步剔除被封禁地址及其元数据，避免导入时复活旧客户端。
	  if (osd_map.is_blocklisted(p->second.addr)) {
	    dout(10) << " ignoring blocklisted client." << p->first
		     << " (" <<  p->second.addr << ")" << dendl;
	    cmm.erase(p->first);
	    cm.erase(p++);
	  } else {
	    ++p;
	  }
	}
      });

  for (map<client_t,entity_inst_t>::iterator p = cm.begin(); p != cm.end(); ++p) {
    Session *session = mds->sessionmap.get_or_add_session(p->second);
    // 每个导入客户端都参与会话表的投影版本推进。
    pv = mds->sessionmap.mark_projected(session);
    uint64_t sseq;
    // 只有需要重新打开的会话才生成新的状态序号。
    if (session->is_closed() || 
	session->is_closing() ||
	session->is_killing()) {
      sseq = mds->sessionmap.set_state(session, Session::STATE_OPENING);
      auto q = cmm.find(p->first);
      if (q != cmm.end())
	// 合并导出方提供的元数据，保留已有会话的其他字段。
	session->info.client_metadata.merge(q->second);
    } else {
      ceph_assert(session->is_open() ||
	     session->is_opening() ||
	     session->is_stale());
      // 零表示沿用已有状态，回滚时不得关闭它。
      sseq = 0;
    }
    smap[p->first] = make_pair(session, sseq);
    // 导入计数阻止客户端关闭与能力移交交错。
    session->inc_importing();
  }
  return pv;
}

// 仅兑现序号仍有效的打开操作，可由调用方延后释放导入计数。
void Server::finish_force_open_sessions(map<client_t,pair<Session*,uint64_t> >& smap,
					bool dec_import)
{
  /*
   * FIXME: need to carefully consider the race conditions between a
   * client trying to close a session and an MDS doing an import
   * trying to force open a session...  
   */
  dout(10) << "finish_force_open_sessions on " << smap.size() << " clients,"
	   << " initial v " << mds->sessionmap.get_version() << dendl;

  for (auto &it : smap) {
    Session *session = it.second.first;
    uint64_t sseq = it.second.second;
    if (sseq > 0) {
      // 序号不一致表示已有更新的转换接管会话，不能重发打开确认。
      if (session->get_state_seq() != sseq) {
	dout(10) << "force_open_sessions skipping changed " << session->info.inst << dendl;
      } else {
	dout(10) << "force_open_sessions opened " << session->info.inst << dendl;
	// 记录打开后的新序号，供回滚辨别后续状态变化。
	it.second.second = mds->sessionmap.set_state(session, Session::STATE_OPEN);
	mds->sessionmap.touch_session(session);
        metrics_handler->add_session(session);
        mds->mds_dmclock_scheduler->add_session(session);

	auto reply = make_message<MClientSession>(CEPH_SESSION_OPEN);
	if (session->info.has_feature(CEPHFS_FEATURE_MIMIC)) {
	  reply->supported_features = supported_features;
          reply->metric_spec = supported_metric_spec;
	}
	session->auth_caps.get_cap_auths(&reply->cap_auths);
	mds->send_message_client(reply, session);

	if (mdcache->is_readonly())
	  mds->send_message_client(make_message<MClientSession>(CEPH_SESSION_FORCE_RO), session);
      }
    } else {
      dout(10) << "force_open_sessions skipping already-open " << session->info.inst << dendl;
      ceph_assert(session->is_open() || session->is_stale());
    }

    // 分阶段导入时允许调用方继续持有导入计数。
    if (dec_import) {
      session->dec_importing();
    }

    // 导入计数是否本次扣减不影响会话表持久化记账。
    mds->sessionmap.mark_dirty(session);
  }

  dout(10) << __func__ << ": final v " << mds->sessionmap.get_version() << dendl;
}

// 撤销强制打开时只关闭仍由这次导入独占的会话。
void Server::close_forced_opened_sessions(const map<client_t,pair<Session*,uint64_t> >& smap)
{
  dout(10) << __func__ << " on " << smap.size() << " clients" << dendl;

  for (auto &it : smap) {
    Session *session = it.second.first;
    uint64_t sseq = it.second.second;
    // 序号为零说明导入前已打开，跳过回滚关闭。
    if (sseq == 0)
      continue;
    if (session->get_state_seq() != sseq) {
      dout(10) << "skipping changed session (" << session->get_state_name() << ") "
	       << session->info.inst << dendl;
      continue;
    }
    // 客户端随后主动打开过就保留会话。
    if (session->client_opened)
      continue;
    dout(10) << "closing forced opened session (" << session->get_state_name() << ") "
	     << session->info.inst << dendl;
    ceph_assert(!session->is_importing());
    // 满足原序号且没有主动打开记录时才提交关闭事件。
    journal_close_session(session, Session::STATE_CLOSING, NULL);
  }
}

// 等终止会话的日志安全后解除批量关闭标记。
class C_MDS_TerminatedSessions : public ServerContext {
  // 最后一批关闭日志安全后允许后续打开检查通过。
  void finish(int r) override {
    server->terminating_sessions = false;
  }
  public:
  explicit C_MDS_TerminatedSessions(Server *s) : ServerContext(s) {}
};

// 遍历会话快照，避免重复关闭已在退出的会话。
void Server::terminate_sessions()
{
  dout(5) << "terminating all sessions..." << dendl;

  terminating_sessions = true;

  // kill them off.  clients will retry etc.
  set<Session*> sessions;
  mds->sessionmap.get_client_session_set(sessions);
  for (set<Session*>::const_iterator p = sessions.begin();
       p != sessions.end();
       ++p) {
    Session *session = *p;
    if (session->is_closing() ||
	session->is_killing() ||
	session->is_closed())
      continue;
    // 使用普通关闭流程，让客户端收到会话结束通知。
    journal_close_session(session, Session::STATE_CLOSING, NULL);
  }

  // 以日志安全点作为本轮终止的完成条件。
  mdlog->wait_for_safe(new C_MDS_TerminatedSessions(this));
}


// 先筛选失活会话，再处理达到自动关闭期限的客户端。
void Server::find_idle_sessions()
{
  auto now = clock::now();
  auto last_cleared_laggy = mds->last_cleared_laggy();

  dout(10) << "find_idle_sessions. last cleared laggy state " << last_cleared_laggy << "s ago" << dendl;
  
  // timeout/stale
  //  (caps go stale, lease die)
  // 将消息排队秒数计入超时，避免把服务端积压算成客户端失联。
  double queue_max_age = mds->get_dispatch_queue_max_age(ceph_clock_now());
  double cutoff = queue_max_age + mds->mdsmap->get_session_timeout();

  // don't kick clients if we've been laggy
  // 本端刚从迟滞恢复时给续约消息留出到达时间。
  if (last_cleared_laggy < cutoff) {
    dout(10) << " last cleared laggy " << last_cleared_laggy << "s ago (< cutoff " << cutoff
	     << "), not marking any client stale" << dendl;
    return;
  }

  bool defer_session_stale = g_conf().get_val<bool>("mds_defer_session_stale");
  const auto sessions_p1 = mds->sessionmap.by_state.find(Session::STATE_OPEN);
  // 只有启用延后策略才查询当前映射中的 OSD 迟滞状态。
  bool defer_client_eviction =
  g_conf().get_val<bool>("defer_client_eviction_on_laggy_osds")
  && mds->objecter->with_osdmap([](const OSDMap &map) {
    return map.any_osd_laggy(); });
  if (sessions_p1 != mds->sessionmap.by_state.end() && !sessions_p1->second->empty()) {
    std::vector<Session*> new_stale;

    for (auto session : *(sessions_p1->second)) {
      auto last_cap_renew_span = std::chrono::duration<double>(now - session->last_cap_renew).count();
      // 按续约时间扫描，遇到尚未超时的会话即可停止。
      if (last_cap_renew_span < cutoff) {
	dout(20) << "laggiest active session is " << session->info.inst
		 << " and renewed caps recently (" << last_cap_renew_span << "s ago)" << dendl;
	break;
      }

      // 最近收到的消息比续约更新时单独复核，不能据此结束整轮扫描。
      if (session->last_seen > session->last_cap_renew) {
	last_cap_renew_span = std::chrono::duration<double>(now - session->last_seen).count();
	if (last_cap_renew_span < cutoff) {
	  dout(20) << "laggiest active session is " << session->info.inst
		   << " and renewed caps recently (" << last_cap_renew_span << "s ago)" << dendl;
	  continue;
	}
      }

      // 已过自动关闭期限的会话直接列为驱逐候选。
      if (last_cap_renew_span >= mds->mdsmap->get_session_autoclose()) {
	dout(20) << "evicting session " << session->info.inst << " since autoclose "
		    "has arrived" << dendl;
	// evict session without marking it stale
	laggy_clients.insert(session->get_client());
	continue;
      }

      // 延后失活时仍须顾及正在等待消息确认或能力归还的操作。
      if (defer_session_stale &&
	  !session->is_any_flush_waiter() &&
	  !mds->locker->is_revoking_any_caps_from(session->get_client())) {
	dout(20) << "deferring marking session " << session->info.inst << " stale "
		    "since it holds no caps" << dendl;
	continue;
      }

      auto it = session->info.client_metadata.find("timeout");
      if (it != session->info.client_metadata.end()) {
	unsigned timeout = strtoul(it->second.c_str(), nullptr, 0);
	// 客户端指定零超时时跳过此处的失活转换。
	if (timeout == 0) {
	  dout(10) << "skipping session " << session->info.inst
		   << ", infinite timeout specified" << dendl;
	  continue;
	}
	double cutoff = queue_max_age + timeout;
	if  (last_cap_renew_span < cutoff) {
	  dout(10) << "skipping session " << session->info.inst
		   << ", timeout (" << timeout << ") specified"
		   << " and renewed caps recently (" << last_cap_renew_span << "s ago)" << dendl;
	  continue;
	}

	// do not go through stale, evict it directly.
	laggy_clients.insert(session->get_client());
      } else {
	dout(10) << "new stale session " << session->info.inst
		 << " last renewed caps " << last_cap_renew_span << "s ago" << dendl;
	new_stale.push_back(session);
      }
    }

    // 先收集再改状态，避免在遍历打开列表时移动节点。
    for (auto session : new_stale) {
      // 进入失活列表后再尝试撤销能力，供后续续约恢复或超时驱逐。
      mds->sessionmap.set_state(session, Session::STATE_STALE);
      // 撤回能力成功后移除租约并解除消息屏障。
      if (mds->locker->revoke_stale_caps(session)) {
	mds->locker->remove_stale_leases(session);
	finish_flush_session(session, session->get_push_seq());
	auto m = make_message<MClientSession>(CEPH_SESSION_STALE);
	mds->send_message_client(m, session);
      } else {
	// 无法正常撤销时将该客户端转入驱逐候选集合。
	laggy_clients.insert(session->get_client());
      }
    }
  }

  // autoclose
  // 失活列表使用更长的自动关闭期限，单位仍为秒。
  cutoff = queue_max_age + mds->mdsmap->get_session_autoclose();

  // Collect a list of sessions exceeding the autoclose threshold
  const auto sessions_p2 = mds->sessionmap.by_state.find(Session::STATE_STALE);
  if (sessions_p2 != mds->sessionmap.by_state.end() && !sessions_p2->second->empty()) {
    for (auto session : *(sessions_p2->second)) {
      ceph_assert(session->is_stale());
      auto last_cap_renew_span = std::chrono::duration<double>(now - session->last_cap_renew).count();
      // 失活列表按续约时间排列，遇到尚未到期的会话即停止。
      if (last_cap_renew_span < cutoff) {
	dout(20) << "oldest stale session is " << session->info.inst
		 << " and recently renewed caps " << last_cap_renew_span << "s ago" << dendl;
	break;
      }
      laggy_clients.insert(session->get_client());
    }
  }

  // don't evict client(s) if osds are laggy
  // 配置允许时等迟滞的 OSD 恢复后再驱逐客户端。
  if(defer_client_eviction && !laggy_clients.empty()) {
    dout(5) << "Detected " << laggy_clients.size()
            << " laggy clients, possibly due to laggy OSDs."
               " Eviction is skipped until the OSDs return to normal."
            << dendl;
    return;
  }

  for (auto client: laggy_clients) {
    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
    // 导入期间不能移除即将接收能力的会话。
    if (session->is_importing()) {
      dout(10) << "skipping session " << session->info.inst << ", it's being imported" << dendl;
      continue;
    }

    auto last_cap_renew_span = std::chrono::duration<double>(now - session->last_cap_renew).count();
    mds->clog->warn() << "evicting unresponsive client " << *session
		      << ", after " << last_cap_renew_span << " seconds";
    dout(10) << "autoclosing stale session " << session->info.inst
	     << " last renewed caps " << last_cap_renew_span << "s ago" << dendl;

    // 按超时策略选择先封禁地址或仅在本端终止。
    if (g_conf()->mds_session_blocklist_on_timeout) {
      CachedStackStringStream css;
      mds->evict_client(session->get_client().v, false, true, *css, nullptr);
    } else {
      kill_session(session, NULL);
    }
  }
  // clear as there's no use to keep the evicted clients in laggy_clients
  clear_laggy_clients();
}

// 扫描长时间未回应能力撤销的客户端，零超时禁用此路径。
void Server::evict_cap_revoke_non_responders() {
  if (!cap_revoke_eviction_timeout) {
    return;
  }

  // 由 Locker 按发出撤销请求后的等待时间筛选客户端。
  auto&& to_evict = mds->locker->get_late_revoking_clients(cap_revoke_eviction_timeout);
  // don't evict client(s) if osds are laggy
  bool defer_client_eviction =
  g_conf().get_val<bool>("defer_client_eviction_on_laggy_osds")
  && mds->objecter->with_osdmap([](const OSDMap &map) {
    return map.any_osd_laggy(); })
  && to_evict.size();
  // 存储端迟滞时可推迟驱逐，避免误判客户端。
  if(defer_client_eviction) {
    laggy_clients.insert(to_evict.begin(), to_evict.end());
    dout(0) << "Detected " << to_evict.size()
            << " unresponsive clients, possibly due to laggy OSDs."
               " Eviction is skipped until the OSDs return to normal."
            << dendl;
    return;
  }

  for (auto const &client: to_evict) {
    mds->clog->warn() << "client id " << client << " has not responded to"
                      << " cap revoke by MDS for over " << cap_revoke_eviction_timeout
                      << " seconds, evicting";
    dout(1) << __func__ << ": evicting cap revoke non-responder client id "
            << client << dendl;

    CachedStackStringStream css;
    bool evicted = mds->evict_client(client.v, false,
                                     g_conf()->mds_session_blocklist_on_evict,
                                     *css, nullptr);
    if (evicted && logger) {
      logger->inc(l_mdss_cap_revoke_eviction);
    }
  }
}

// 仅刷新发生变化的请求和会话策略。
void Server::handle_conf_change(const std::set<std::string>& changed) {
  if (changed.count("mds_allow_async_dirops")){
    mds_allow_async_dirops = g_conf().get_val<bool>("mds_allow_async_dirops");
  }
  if (changed.count("mds_forward_all_requests_to_auth")){
    forward_all_requests_to_auth = g_conf().get_val<bool>("mds_forward_all_requests_to_auth");
  }
  if (changed.count("mds_allow_batched_ops")) {
    allow_batched_ops = g_conf().get_val<bool>("mds_allow_batched_ops");
  }
  if (changed.count("mds_cap_revoke_eviction_timeout")) {
    cap_revoke_eviction_timeout = g_conf().get_val<double>("mds_cap_revoke_eviction_timeout");
    dout(20) << __func__ << " cap revoke eviction timeout changed to "
            << cap_revoke_eviction_timeout << dendl;
  }
  if (changed.count("mds_recall_max_decay_rate")) {
    // 衰减参数改变时重新建立全局召回计数器。
    recall_throttle = DecayCounter(g_conf().get_val<double>("mds_recall_max_decay_rate"));
  }
  if (changed.count("mds_max_snaps_per_dir")) {
    max_snaps_per_dir = g_conf().get_val<uint64_t>("mds_max_snaps_per_dir");
    dout(20) << __func__ << " max snapshots per directory changed to "
            << max_snaps_per_dir << dendl;
  }
  if (changed.count("mds_client_delegate_inos_pct")) {
    delegate_inos_pct = g_conf().get_val<uint64_t>("mds_client_delegate_inos_pct");
  }
  if (changed.count("mds_max_caps_per_client")) {
    max_caps_per_client = g_conf().get_val<uint64_t>("mds_max_caps_per_client");
  }
  if (changed.count("mds_session_cap_acquisition_throttle")) {
    cap_acquisition_throttle = g_conf().get_val<uint64_t>("mds_session_cap_acquisition_throttle");
  }
  if (changed.count("mds_session_max_caps_throttle_ratio")) {
    max_caps_throttle_ratio = g_conf().get_val<double>("mds_session_max_caps_throttle_ratio");
  }
  if (changed.count("mds_cap_acquisition_throttle_retry_request_timeout")) {
    caps_throttle_retry_request_timeout = g_conf().get_val<double>("mds_cap_acquisition_throttle_retry_request_timeout");
  }
  if (changed.count("mds_alternate_name_max")) {
    alternate_name_max  = g_conf().get_val<Option::size_t>("mds_alternate_name_max");
  }
  if (changed.count("mds_fscrypt_last_block_max_size")) {
    fscrypt_last_block_max_size = g_conf().get_val<Option::size_t>("mds_fscrypt_last_block_max_size");
  }
  if (changed.count("mds_dir_max_entries")) {
    dir_max_entries = g_conf().get_val<uint64_t>("mds_dir_max_entries");
    dout(20) << __func__ << " max entries per directory changed to "
            << dir_max_entries << dendl;
  }
  if (changed.count("mds_bal_fragment_size_max")) {
    bal_fragment_size_max = g_conf().get_val<int64_t>("mds_bal_fragment_size_max");
    dout(20) << __func__ << " max fragment size changed to "
            << bal_fragment_size_max << dendl;
  }
  if (changed.count("mds_inject_rename_corrupt_dentry_first")) {
    inject_rename_corrupt_dentry_first = g_conf().get_val<double>("mds_inject_rename_corrupt_dentry_first");
  }
  if (changed.count("mds_server_dispatch_client_request_delay")) {
    dispatch_client_request_delay = g_conf().get_val<std::chrono::milliseconds>("mds_server_dispatch_client_request_delay");
    dout(20) << __func__ << " mds_server_dispatch_client_request_delay now "
            << dispatch_client_request_delay << dendl;
  }
  if (changed.count("mds_server_dispatch_killpoint_random")) {
    dispatch_killpoint_random = g_conf().get_val<double>("mds_server_dispatch_killpoint_random");
    dout(20) << __func__ << " mds_server_dispatch_killpoint_random now "
            << dispatch_killpoint_random << dendl;
  }
}

/*
 * XXX bump in the interface here, not using an MDSContext here
 * because all the callers right now happen to use a SaferCond
 */
// 按当前状态发起强制关闭，已有关闭日志时复用其安全点。
void Server::kill_session(Session *session, Context *on_safe)
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  // 仅尚未退出且不在导入中的会话可以新建强制关闭事件。
  if ((session->is_opening() ||
       session->is_open() ||
       session->is_stale()) &&
      !session->is_importing()) {
    dout(10) << "kill_session " << session << dendl;
    journal_close_session(session, Session::STATE_KILLING, on_safe);
  } else {
    dout(10) << "kill_session importing or already closing/killing " << session << dendl;
    if (session->is_closing() ||
	session->is_killing()) {
      // 关闭已在途时把外层通知挂到日志安全点。
      if (on_safe)
	mdlog->wait_for_safe(new MDSInternalContextWrapper(mds, on_safe));
    } else {
      ceph_assert(session->is_closed() ||
		  session->is_importing());
      // 已关闭或仍在导入时本次不提交新事件，直接完成通知。
      if (on_safe)
	on_safe->complete(0);
    }
  }
}

// 先在同一份 OSDMap 下收集命中地址的客户端，再逐一终止。
size_t Server::apply_blocklist()
{
  std::vector<Session*> victims;
  const auto& sessions = mds->sessionmap.get_sessions();
  mds->objecter->with_osdmap(
    [&](const OSDMap& o) {
      for (const auto& p : sessions) {
	if (!p.first.is_client()) {
	  // Do not apply OSDMap blocklist to MDS daemons, we find out
	  // about their death via MDSMap.
	  continue;
	}
	if (o.is_blocklisted(p.second->info.inst.addr)) {
	  victims.push_back(p.second);
	}
      }
    });

  // 离开映射读取回调后逐个终止，避免边遍历会话表边改变成员。
  for (const auto& s : victims) {
    kill_session(s, nullptr);
  }

  dout(10) << "apply_blocklist: killed " << victims.size() << dendl;

  return victims.size();
}

// 记录会话关闭及号码处置，提交后开始取消未完成请求。
void Server::journal_close_session(Session *session, int state, Context *on_safe)
{
  dout(10) << __func__ << " : "
	   << session->info.inst
	   << " pending_prealloc_inos " << session->pending_prealloc_inos
	   << " free_prealloc_inos " << session->free_prealloc_inos
	   << " delegated_inos " << session->delegated_inos << dendl;

  // 保存本次状态序号，防止迟到的完成回调关闭新会话。
  uint64_t sseq = mds->sessionmap.set_state(session, state);
  version_t pv = mds->sessionmap.mark_projected(session);
  version_t piv = 0;

  // release alloc and pending-alloc inos for this session
  // and wipe out session state, in case the session close aborts for some reason
  interval_set<inodeno_t> inos_to_free;
  // 合并尚在预分配和已经空闲的范围，委托范围另行清理。
  inos_to_free.insert(session->pending_prealloc_inos);
  inos_to_free.insert(session->free_prealloc_inos);
  if (inos_to_free.size()) {
    // 这里只投影释放，实际归还由 _session_logged 完成。
    mds->inotable->project_release_ids(inos_to_free);
    piv = mds->inotable->get_projected_version();
  } else
    piv = 0;
  
  auto le = new ESession(session->info.inst, false, pv, inos_to_free, piv,
    session->delegated_inos, session->info.auth_name);
  // 回调保留日志段，便于追踪可能已有孤儿对象的号码。
  auto fin = new C_MDS_session_finish(this, session, sseq, false, pv, inos_to_free, piv,
				      session->delegated_inos, mdlog->get_current_segment(), on_safe);
  // 日志接管关闭事件和完成通知，随后取消请求不等于关闭已持久化。
  mdlog->submit_entry(le, fin);
  mdlog->flush();

  // clean up requests, too
  // 每次重新取队首，request_kill 会把当前项从会话链表摘下。
  while(!session->requests.empty()) {
    auto mdr = MDRequestRef(*session->requests.begin());
    // 已提交到日志的请求仍由原回调收尾，等待对端的请求也可能延后中止。
    mdcache->request_kill(mdr);
  }

  // 会话不再接收确认，释放等待当前推送进度的操作。
  finish_flush_session(session, session->get_push_seq());
}

// 只等待原来打开的客户端重连，并保存恢复流程的完成通知。
void Server::reconnect_clients(MDSContext *reconnect_done_)
{
  reconnect_done = reconnect_done_;

  auto now = clock::now();
  set<Session*> sessions;
  mds->sessionmap.get_client_session_set(sessions);
  for (auto session : sessions) {
    if (session->is_open()) {
      client_reconnect_gather.insert(session->get_client());
      session->set_reconnecting(true);
      // 从本轮恢复开始重新计算续约时间。
      session->last_cap_renew = now;
    }
  }

  // 没有待重连客户端时直接进入后续同步检查。
  if (client_reconnect_gather.empty()) {
    dout(7) << "reconnect_clients -- no sessions, doing nothing." << dendl;
    reconnect_gather_finish();
    return;
  }

  // clients will get the mdsmap and discover we're reconnecting via the monitor.
  
  reconnect_start = now;
  dout(1) << "reconnect_clients -- " << client_reconnect_gather.size() << " sessions" << dendl;
  mds->sessionmap.dump();
}

// 逐条恢复快照域和能力，最后一个分片才结束该客户端的重连。
void Server::handle_client_reconnect(const cref_t<MClientReconnect> &m)
{
  dout(7) << "handle_client_reconnect " << m->get_source()
	  << (m->has_more() ? " (more)" : "") << dendl;
  client_t from = m->get_source().num();
  Session *session = mds->get_session(m);
  // 未找到会话时沿原连接拒绝，不能凭重连消息新建会话。
  if (!session) {
    dout(0) << " ignoring sessionless msg " << *m << dendl;
    auto reply = make_message<MClientSession>(CEPH_SESSION_REJECT);
    reply->metadata["error_string"] = "sessionless";
    mds->send_message(reply, m->get_connection());
    return;
  }

  if(mds->mdsmap->test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
    mds->clog->warn() << "client could not reconnect as" 
                         " file system flag refuse_client_session is set";
    dout(0) << "client cannot reconnect when file system flag"
               " refuse_client_session is set" << dendl;
    auto reply = make_message<MClientSession>(CEPH_SESSION_CLOSE);
    reply->metadata["error_string"] = "client cannot reconnect when file system flag" 
                                        " refuse_client_session is set";
    mds->send_message(reply, m->get_connection());
    return;
  }

  // 重连不能代替正常打开已经关闭的会话。
  if (!session->is_open()) {
    dout(0) << " ignoring msg from not-open session " << *m << dendl;
    auto reply = make_message<MClientSession>(CEPH_SESSION_CLOSE);
    mds->send_message(reply, m->get_connection());
    return;
  }

  bool reconnect_all_deny = g_conf().get_val<bool>("mds_deny_all_reconnect");

  // 已申请但尚未进入重连状态时保留消息重试。
  if (!mds->is_reconnect() && mds->get_want_state() == CEPH_MDS_STATE_RECONNECT) {
    dout(10) << " we're almost in reconnect state (mdsmap delivery race?); waiting" << dendl;
    // 由状态切换唤醒原重连消息，避免提前套用超时策略。
    mds->wait_for_reconnect(new C_MDS_RetryMessage(mds, m));
    return;
  }

  auto delay = std::chrono::duration<double>(clock::now() - reconnect_start).count();
  dout(10) << " reconnect_start " << reconnect_start << " delay " << delay << dendl;

  bool deny = false;
  // 一旦进入超时驱逐阶段就不再接受迟到的重连。
  if (reconnect_all_deny || !mds->is_reconnect() || mds->get_want_state() != CEPH_MDS_STATE_RECONNECT || reconnect_evicting) {
    // XXX maybe in the future we can do better than this?
    if (reconnect_all_deny) {
      dout(1) << "mds_deny_all_reconnect was set to speed up reboot phase, ignoring reconnect, sending close" << dendl;
    } else {
      dout(1) << "no longer in reconnect state, ignoring reconnect, sending close" << dendl;
    }
    mds->clog->info() << "denied reconnect attempt (mds is "
       << ceph_mds_state_name(mds->get_state())
       << ") from " << m->get_source_inst()
       << " after " << delay << " (allowed interval " << g_conf()->mds_reconnect_timeout << ")";
    deny = true;
  } else {
    std::string error_str;
    if (!session->is_open()) {
      error_str = "session is closed";
    } else if (mdcache->is_readonly()) {
      error_str = "mds is readonly";
    } else {
      if (session->info.client_metadata.features.empty())
	infer_supported_features(session,  session->info.client_metadata);

      // 按当前必需特性重新审查旧会话。
      feature_bitset_t missing_features = required_client_features;
      missing_features -= session->info.client_metadata.features;
      if (!missing_features.empty()) {
	CachedStackStringStream css;
	*css << "missing required features '" << missing_features << "'";
	error_str = css->strv();
      }
      std::string_view fs_name = mds->mdsmap->get_fs_name();
      bool client_caps_check = session->info.client_metadata.features.test(CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK);
      if (session->auth_caps.root_squash_in_caps(fs_name) && !client_caps_check) {
        mds->sessionmap.add_to_broken_root_squash_clients(session);
      }
    }

    if (!error_str.empty()) {
      deny = true;
      dout(1) << " " << error_str << ", ignoring reconnect, sending close" << dendl;
      mds->clog->info() << "denied reconnect attempt from "
			<< m->get_source_inst() << " (" << error_str << ")";
    }
  }

  // 拒绝时通知关闭，并跟踪仍在等待集合内的客户端。
  if (deny) {
    auto r = make_message<MClientSession>(CEPH_SESSION_CLOSE);
    mds->send_message_client(r, session);
    if (session->is_open()) {
      client_reconnect_denied.insert(session->get_client());
    }
    return;
  }

  // 只有末片才恢复调度并返回打开确认。
  if (!m->has_more()) {
    metrics_handler->add_session(session);
    mds->mds_dmclock_scheduler->add_session(session);
    // notify client of success with an OPEN
    auto reply = make_message<MClientSession>(CEPH_SESSION_OPEN);
    if (session->info.has_feature(CEPHFS_FEATURE_MIMIC)) {
      reply->supported_features = supported_features;
      reply->metric_spec = supported_metric_spec;
    }
    session->auth_caps.get_cap_auths(&reply->cap_auths);
    mds->send_message_client(reply, session);
    mds->clog->debug() << "reconnect by " << session->info.inst << " after " << delay;
  }

  // 每个接收分片都刷新该会话的能力续约起点。
  session->last_cap_renew = clock::now();
  
  // snaprealms
  // 记录客户端所见的快照域序号，跳过正在清理的 inode。
  for (const auto &r : m->realms) {
    CInode *in = mdcache->get_inode(inodeno_t(r.realm.ino));
    if (in && in->state_test(CInode::STATE_PURGING))
      continue;
    if (in) {
      if (in->snaprealm) {
	dout(15) << "open snaprealm (w inode) on " << *in << dendl;
      } else {
	// this can happen if we are non-auth or we rollback snaprealm
	dout(15) << "open snaprealm (null snaprealm) on " << *in << dendl;
      }
      mdcache->add_reconnected_snaprealm(from, inodeno_t(r.realm.ino), snapid_t(r.realm.seq));
    } else {
      dout(15) << "open snaprealm (w/o inode) on " << inodeno_t(r.realm.ino)
	       << " seq " << r.realm.seq << dendl;
      mdcache->add_reconnected_snaprealm(from, inodeno_t(r.realm.ino), snapid_t(r.realm.seq));
    }
  }

  // caps
  for (const auto &p : m->caps) {
    // make sure our last_cap_id is MAX over all issued caps
    // 提高本端能力编号水位，避免重用客户端仍持有的编号。
    if (p.second.capinfo.cap_id > mdcache->last_cap_id)
      mdcache->last_cap_id = p.second.capinfo.cap_id;
    
    CInode *in = mdcache->get_inode(p.first);
    if (in && in->state_test(CInode::STATE_PURGING))
      continue;
    // 本端权威 inode 可直接恢复能力和客户端文件锁。
    if (in && in->is_auth()) {
      // we recovered it, and it's ours.  take note.
      dout(15) << "open cap realm " << inodeno_t(p.second.capinfo.snaprealm)
	       << " on " << *in << dendl;
      in->reconnect_cap(from, p.second, session);
      mdcache->add_reconnected_cap(from, p.first, p.second);
      // 在本地权威对象上按原始客户端身份重建文件锁。
      recover_filelocks(in, p.second.flockbl, m->get_orig_source().num());
      continue;
    }
      
    // 已知权威位置时准备导出，否则留给缓存重加入阶段定位。
    if (in && !in->is_auth()) {
      // not mine.
      dout(10) << "non-auth " << *in << ", will pass off to authority" << dendl;
      // add to cap export list.
      mdcache->rejoin_export_caps(p.first, from, p.second,
				  in->authority().first, true);
    } else {
      // don't know if the inode is mine
      dout(10) << "missing ino " << p.first << ", will load later" << dendl;
      // 本地没有 inode 时保留未定位能力，等待重加入阶段匹配。
      mdcache->rejoin_recovered_caps(p.first, from, p.second, MDS_RANK_NONE);
    }
  }

  // 每个分片都刷新最近活动时间，防止大批量恢复中途超时。
  reconnect_last_seen = clock::now();

  if (!m->has_more()) {
    // 登记恢复的客户端后才从等待集合移除。
    mdcache->rejoin_recovered_client(session->get_client(), session->info.inst);

    // remove from gather set
    client_reconnect_gather.erase(from);
    session->set_reconnecting(false);
    // 最后一个客户端的最后一片才触发集合完成。
    if (client_reconnect_gather.empty())
      reconnect_gather_finish();
  }
}

// 兼容没有显式特性位图的旧用户态及内核客户端。
void Server::infer_supported_features(Session *session, client_metadata_t& client_metadata)
{
  int supported = -1;
  auto it = client_metadata.find("ceph_version");
  if (it != client_metadata.end()) {
    // user space client
    if (it->second.compare(0, 16, "ceph version 12.") == 0)
      supported = CEPHFS_FEATURE_LUMINOUS;
    else if (session->get_connection()->has_feature(CEPH_FEATURE_FS_CHANGE_ATTR))
      supported = CEPHFS_FEATURE_KRAKEN;
  } else {
    it = client_metadata.find("kernel_version");
    if (it != client_metadata.end()) {
      // kernel client
      if (session->get_connection()->has_feature(CEPH_FEATURE_NEW_OSDOP_ENCODING))
	supported = CEPHFS_FEATURE_LUMINOUS;
    }
  }
  if (supported == -1 &&
      session->get_connection()->has_feature(CEPH_FEATURE_FS_FILE_LAYOUT_V2))
    supported = CEPHFS_FEATURE_JEWEL;

  if (supported >= 0) {
    // 从最低位到推断出的版本位一起置位。
    unsigned long value = (1UL << (supported + 1)) - 1;
    client_metadata.features = feature_bitset_t(value);
    dout(10) << __func__ << " got '" << client_metadata.features << "'" << dendl;
  }
}

// 更新最低特性要求后检查已经存在的会话。
void Server::update_required_client_features()
{
  required_client_features = mds->mdsmap->get_required_client_features();
  dout(7) << "required_client_features: " << required_client_features << dendl;

  if (mds->get_state() >= MDSMap::STATE_RECONNECT) {
    set<Session*> sessions;
    mds->sessionmap.get_client_session_set(sessions);
    for (auto session : sessions) {
      feature_bitset_t missing_features = required_client_features;
      missing_features -= session->info.client_metadata.features;
      if (!missing_features.empty()) {
	bool blocklisted = mds->objecter->with_osdmap(
	    [session](const OSDMap &osd_map) -> bool {
	      return osd_map.is_blocklisted(session->info.inst.addr);
	    });
	// 地址已被封禁时无需再次发起驱逐。
	if (blocklisted)
	  continue;

	mds->clog->warn() << "evicting session " << *session << ", missing required features '"
			  << missing_features << "'";
	CachedStackStringStream css;
	mds->evict_client(session->get_client().v, false,
			  g_conf()->mds_session_blocklist_on_evict, *css);
      }
    }
  }
}

// 客户端等待结束后还须等快照客户端同步。
void Server::reconnect_gather_finish()
{
  dout(7) << "reconnect_gather_finish.  failed on " << failed_reconnects << " clients" << dendl;
  ceph_assert(reconnect_done);

  if (!mds->snapclient->is_synced()) {
    // make sure snaptable cache is populated. snaprealms will be
    // extensively used in rejoin stage.
    dout(7) << " snaptable cache isn't synced, delaying state transition" << dendl;
    // 将完成通知交给同步等待队列，避免提前推进恢复。
    mds->snapclient->wait_for_sync(reconnect_done);
  } else {
    // 快照表已经同步时直接交还恢复流程的控制权。
    reconnect_done->complete(0);
  }
  // 清空已移交或已执行的回调，防止重复完成。
  reconnect_done = NULL;
}

// 检查重连总时长及最近活动，决定是否结束等待。
void Server::reconnect_tick()
{
  bool reject_all_reconnect = false;
  // 正在等待驱逐回调时不再启动另一轮。
  if (reconnect_evicting) {
    dout(7) << "reconnect_tick: waiting for evictions" << dendl;
    return;
  }

  /*
   * Set mds_deny_all_reconnect to reject all the reconnect req ,
   * then load less meta information in rejoin phase. This will shorten reboot time.
   * Moreover, loading less meta increases the chance standby with less memory can failover.

   * Why not shorten reconnect period?
   * Clients may send unsafe or retry requests, which haven't been
   * completed before old mds stop, to new mds. These requests may
   * need to be processed during new mds's clientreplay phase,
   * see: #https://github.com/ceph/ceph/pull/29059.
   */
  bool reconnect_all_deny = g_conf().get_val<bool>("mds_deny_all_reconnect");
  if (client_reconnect_gather.empty())
    return;

  // 全部剩余客户端都已按策略拒绝时无需耗尽超时。
  if (reconnect_all_deny && (client_reconnect_gather == client_reconnect_denied))
    reject_all_reconnect = true;
 
  auto now = clock::now();
  auto elapse1 = std::chrono::duration<double>(now - reconnect_start).count();
  // 未超过总期限且没有全拒绝例外时继续等待。
  if (elapse1 < g_conf()->mds_reconnect_timeout && !reject_all_reconnect)
    return;

  vector<Session*> remaining_sessions;
  remaining_sessions.reserve(client_reconnect_gather.size());
  for (auto c : client_reconnect_gather) {
    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(c.v));
    ceph_assert(session);
    remaining_sessions.push_back(session);
    // client re-sends cap flush messages before the reconnect message
    // 把已收到但未必处理完的会话消息也计入最近活动。
    if (session->last_seen > reconnect_last_seen)
      reconnect_last_seen = session->last_seen;
  }

  auto elapse2 = std::chrono::duration<double>(now - reconnect_last_seen).count();
  // 最近半个超时窗口内还有进展时继续等候。
  if (elapse2 < g_conf()->mds_reconnect_timeout / 2 && !reject_all_reconnect) {
    dout(7) << "reconnect_tick: last seen " << elapse2
            << " seconds ago, extending reconnect interval" << dendl;
    return;
  }

  dout(7) << "reconnect timed out, " << remaining_sessions.size()
          << " clients have not reconnected in time" << dendl;

  // If we're doing blocklist evictions, use this to wait for them before
  // proceeding to reconnect_gather_finish
  MDSGatherBuilder gather(g_ceph_context);

  for (auto session : remaining_sessions) {
    // Keep sessions that have specified timeout. These sessions will prevent
    // mds from going to active. MDS goes to active after they all have been
    // killed or reclaimed.
    // 带自定义超时的会话转入接管等待集合，仍会阻止进入活动状态。
    if (session->info.client_metadata.find("timeout") !=
	session->info.client_metadata.end()) {
      dout(1) << "reconnect keeps " << session->info.inst
	      << ", need to be reclaimed" << dendl;
      // 从普通重连超时转入显式接管等待，不立即驱逐。
      client_reclaim_gather.insert(session->get_client());
      continue;
    }

    dout(1) << "reconnect gives up on " << session->info.inst << dendl;

    mds->clog->warn() << "evicting unresponsive client " << *session
		      << ", after waiting " << elapse1
		      << " seconds during MDS startup";

    // make _session_logged() purge orphan objects of lost async/unsafe requests
    // 将可能被丢失的异步创建使用过的号码送入清理路径。
    session->delegated_inos.swap(session->free_prealloc_inos);

    if (g_conf()->mds_session_blocklist_on_timeout) {
      CachedStackStringStream css;
      // 每个异步驱逐都占一个子回调，全部完成才继续恢复。
      mds->evict_client(session->get_client().v, false, true, *css,
			gather.new_sub());
    } else {
      kill_session(session, NULL);
    }

    failed_reconnects++;
  }
  client_reconnect_gather.clear();
  client_reconnect_denied.clear();

  // 只有发起封禁驱逐才会登记子回调，直接 kill_session 的路径不在此等关闭日志。
  if (gather.has_subs()) {
    dout(1) << "reconnect will complete once clients are evicted" << dendl;
    gather.set_finisher(new MDSInternalContextWrapper(mds, new LambdaContext(
	    [this](int r){reconnect_gather_finish();})));
    // 安装完统一完成回调后激活集合，等待所有异步驱逐结束。
    gather.activate();
    reconnect_evicting = true;
  } else {
    reconnect_gather_finish();
  }
}

// 按协议顺序恢复两套文件锁，并分别重建各客户端持锁数。
void Server::recover_filelocks(CInode *in, bufferlist locks, int64_t client)
{
  // 没有编码锁表的客户端无需创建锁状态。
  if (!locks.length()) return;
  int numlocks;
  ceph_filelock lock;
  auto p = locks.cbegin();
  decode(numlocks, p);
  for (int i = 0; i < numlocks; ++i) {
    decode(lock, p);
    // 使用重连客户端身份作为锁拥有者，按起始偏移索引。
    lock.client = client;
    in->get_fcntl_lock_state()->held_locks.insert(pair<uint64_t, ceph_filelock>(lock.start, lock));
    // 同步递增持锁计数，后续可按客户端回收记录。
    ++in->get_fcntl_lock_state()->client_held_lock_counts[client];
  }
  decode(numlocks, p);
  // 第二组记录归入 flock 状态，不能与 fcntl 的冲突表混用。
  for (int i = 0; i < numlocks; ++i) {
    decode(lock, p);
    lock.client = client;
    in->get_flock_lock_state()->held_locks.insert(pair<uint64_t, ceph_filelock> (lock.start, lock));
    ++in->get_flock_lock_state()->client_held_lock_counts[client];
  }
}

/**
 * Call this when the MDCache is oversized, to send requests to the clients
 * to trim some caps, and consequently unpin some inodes in the MDCache so
 * that it can trim too.
 */
// 根据缓存压力和会话活跃度发送召回目标，返回限流标志及召回记账数。
std::pair<bool, uint64_t> Server::recall_client_state(MDSGatherBuilder* gather, RecallFlags flags)
{
  const auto now = clock::now();
  const bool steady = !!(flags&RecallFlags::STEADY);
  const bool enforce_max = !!(flags&RecallFlags::ENFORCE_MAX);
  const bool enforce_liveness = !!(flags&RecallFlags::ENFORCE_LIVENESS);
  const bool trim = !!(flags&RecallFlags::TRIM);

  const auto max_caps_per_client = g_conf().get_val<uint64_t>("mds_max_caps_per_client");
  const auto min_caps_per_client = g_conf().get_val<uint64_t>("mds_min_caps_per_client");
  const auto recall_global_max_decay_threshold = g_conf().get_val<Option::size_t>("mds_recall_global_max_decay_threshold");
  const auto recall_max_caps = g_conf().get_val<Option::size_t>("mds_recall_max_caps");
  const auto recall_max_decay_threshold = g_conf().get_val<Option::size_t>("mds_recall_max_decay_threshold");
  const auto cache_liveness_magnitude = g_conf().get_val<Option::size_t>("mds_session_cache_liveness_magnitude");

  dout(7) << __func__ << ":"
           << " min=" << min_caps_per_client
           << " max=" << max_caps_per_client
           << " total=" << Capability::count()
           << " flags=" << flags
           << dendl;

  /* trim caps of sessions with the most caps first */
  std::multimap<uint64_t, Session*> caps_session;
  auto f = [&caps_session, enforce_max, enforce_liveness, trim, max_caps_per_client, cache_liveness_magnitude](auto& s) {
    auto num_caps = s->caps.size();
    auto cache_liveness = s->get_session_cache_liveness();
    // 主动裁剪、超过上限或相对持有量活跃度过低都可入选。
    if (trim || (enforce_max && num_caps > max_caps_per_client) || (enforce_liveness && cache_liveness < (num_caps>>cache_liveness_magnitude))) {
      caps_session.emplace(std::piecewise_construct, std::forward_as_tuple(num_caps), std::forward_as_tuple(s));
    }
  };
  mds->sessionmap.get_client_sessions(std::move(f));

  // 第二项只累计会话召回上限变化时的请求量，实际归还要等客户端后续消息。
  std::pair<bool, uint64_t> result = {false, 0};
  auto& [throttled, caps_recalled] = result;
  last_recall_state = now;
  // 优先处理持有能力最多的会话，跳过无法发送的连接。
  for (const auto& [num_caps, session] : boost::adaptors::reverse(caps_session)) {
    if (!session->is_open() ||
        !session->get_connection() ||
	!session->info.inst.name.is_client())
      continue;

    dout(10) << __func__ << ":"
             << " session " << session->info.inst
	     << " caps " << num_caps
	     << ", leases " << session->leases.size()
	     << dendl;

    uint64_t newlim;
    // 限制单轮降幅并保留最低数量，先比较再做无符号减法。
    if (num_caps < recall_max_caps || (num_caps-recall_max_caps) < min_caps_per_client) {
      newlim = min_caps_per_client;
    } else {
      newlim = num_caps-recall_max_caps;
    }
    if (num_caps > newlim) {
      /* now limit the number of caps we recall at a time to prevent overloading ourselves */
      // 按实际可降低的数量截断，避免突破最低保留量。
      uint64_t recall = std::min<uint64_t>(recall_max_caps, num_caps-newlim);
      newlim = num_caps-recall;
      const uint64_t session_recall_throttle = session->get_recall_caps_throttle();
      const uint64_t session_recall_throttle2o = session->get_recall_caps_throttle2o();
      const uint64_t global_recall_throttle = recall_throttle.get();
      // 分别检查会话两级衰减计数及全局预算。
      if (session_recall_throttle+recall > recall_max_decay_threshold) {
        dout(15) << "  session recall threshold (" << recall_max_decay_threshold << ") hit at " << session_recall_throttle << "; skipping!" << dendl;
        if (logger) {
          logger->inc(l_mdss_session_recall_throttle);
        }
        throttled = true;
        continue;
      // 第二级计数限制短时间内对同一会话的重复召回。
      } else if (session_recall_throttle2o+recall > recall_max_caps*2) {
        dout(15) << "  session recall 2nd-order threshold (" << 2*recall_max_caps << ") hit at " << session_recall_throttle2o << "; skipping!" << dendl;
        if (logger) {
          logger->inc(l_mdss_session_recall_throttle2o);
        }
        throttled = true;
        continue;
      // 全局衰减预算还要覆盖其他会话已发出的召回。
      } else if (global_recall_throttle+recall > recall_global_max_decay_threshold) {
        dout(15) << "  global recall threshold (" << recall_global_max_decay_threshold << ") hit at " << global_recall_throttle << "; skipping!" << dendl;
        if (logger) {
          logger->inc(l_mdss_global_recall_throttle);
        }
        throttled = true;
        break;
      }

      // now check if we've recalled caps recently and the client is unlikely to satisfy a new recall
      if (steady) {
        const auto session_recall = session->get_recall_caps();
        const auto session_release = session->get_release_caps();
        // 稳态下若先前大量召回尚未换来足够释放，暂缓追加。
        if (2*session_release < session_recall && 2*session_recall > recall_max_decay_threshold) {
          /* The session has been unable to keep up with the number of caps
           * recalled (by half); additionally, to prevent marking sessions
           * we've just begun to recall from, the session_recall counter
           * (decayed count of caps recently recalled) is **greater** than the
           * session threshold for the session's cap recall throttle.
           */
          dout(15) << "  2*session_release < session_recall"
                      " (2*" << session_release << " < " << session_recall << ") &&"
                      " 2*session_recall < recall_max_decay_threshold"
                      " (2*" << session_recall << " > " << recall_max_decay_threshold << ")"
                      " Skipping because we are unlikely to get more released." << dendl;
          continue;
        // 本轮剩余可召回量很小且近期已要求释放更多时也暂缓。
        } else if (recall < recall_max_caps && 2*recall < session_recall) {
          /* The number of caps recalled is less than the number we *could*
           * recall (so there isn't much left to recall?) and the number of
           * caps is less than the current recall_caps counter (decayed count
           * of caps recently recalled).
           */
          dout(15) << "  2*recall < session_recall "
                      " (2*" << recall << " < " << session_recall << ") &&"
                      " recall < recall_max_caps (" << recall << " < " << recall_max_caps << ");"
                      " Skipping because we are unlikely to get more released." << dendl;
          continue;
        }
      }

      dout(7) << "  recalling " << recall << " caps; session_recall_throttle = " << session_recall_throttle << "; global_recall_throttle = " << global_recall_throttle << dendl;

      auto m = make_message<MClientSession>(CEPH_SESSION_RECALL_STATE);
      // 消息携带期望保留上限，客户端实际释放发生在之后。
      m->head.max_caps = newlim;
      mds->send_message_client(m, session);
      // 调用方需要等待时追加消息确认屏障。
      if (gather) {
        flush_session(session, *gather);
      }
      // 会话按新上限记账，全局按本轮请求召回量累计。
      caps_recalled += session->notify_recall_sent(newlim);
      // 更新全局预算，让后续会话看到本轮已经发出的召回。
      recall_throttle.hit(recall);
    }
  }

  dout(7) << "recalled" << (throttled ? " (throttled)" : "") << " " << caps_recalled << " client caps." << dendl;

  return result;
}

// 将只读切换主动推送给打开或失活的客户端会话。
void Server::force_clients_readonly()
{
  dout(10) << "force_clients_readonly" << dendl;
  set<Session*> sessions;
  mds->sessionmap.get_client_session_set(sessions);
  for (set<Session*>::const_iterator p = sessions.begin();
      p != sessions.end();
      ++p) {
    Session *session = *p;
    if (!session->info.inst.name.is_client() ||
	!(session->is_open() || session->is_stale()))
      continue;
    mds->send_message_client(make_message<MClientSession>(CEPH_SESSION_FORCE_RO), session);
  }
}

/*******
 * some generic stuff for finishing off requests
 */
// 固定回包所需对象，尝试提前应答后把变更交给日志。
void Server::journal_and_reply(const MDRequestRef& mdr, CInode *in, CDentry *dn, LogEvent *le, MDSLogContextBase *fin)
{
  dout(10) << "journal_and_reply tracei " << in << " tracedn " << dn << dendl;
  ceph_assert(!mdr->has_completed);

  // note trace items for eventual reply.
  // 跨日志等待保留目标 inode，只有目录项的结果也可单独固定。
  mdr->tracei = in;
  if (in)
    mdr->pin(in);

  mdr->tracedn = dn;
  // 只有提供了名字才需在日志等待期间额外固定目录项。
  if (dn)
    mdr->pin(dn);

  // 此时尚未提交本次日志，允许发送的只能是不安全应答。
  early_reply(mdr, in, dn);
  
  // 标记进入提交阶段，实际应用投影由传入的完成回调负责。
  mdr->committing = true;
  // 将事件交给日志线程后仍需等待 fin 执行实际收尾。
  submit_mdlog_entry(le, fin, mdr, __func__);
  
  if (mdr->is_queued_for_replay()) {

    /* We want to queue the next replay op while waiting for the journaling, so
     * do it now when the early (unsafe) replay is dispatched. Don't wait until
     * this request is cleaned up in MDCache.cc.
     */

    // 记录已推动下一笔重放，避免清理请求时重复推进。
    mdr->set_queued_next_replay_op();
    // 本次日志仍在途时就可调度下一条重放消息。
    mds->queue_one_replay();
  } else if (mdr->did_early_reply) {
    // 提前应答后释放一般读锁，保留快照和策略读锁阻止后续相关修改越过本次提交。
    mds->locker->handle_locks_for_early_reply(mdr.get());
    // The MDSs that auth pinned an object for us keep it pinned until we
    // commit.  The requests and freezes that wait for those auth pins on
    // other MDSs cannot nudge our log: flush it rather than leave them
    // waiting for the next tick.
    // 远端冻结可能正等本端释放权威固定，主动刷日志缩短等待。
    if (mdr->is_any_remote_auth_pin())
      mdlog->flush();
  } else {
    // 未提前应答的普通请求需要尽快触发日志完成回调。
    mdlog->flush();
  }
}

// 关联请求存在时记录提交位置，再交给 MDLog 排队。
void Server::submit_mdlog_entry(LogEvent *le, MDSLogContextBase *fin, const MDRequestRef& mdr,
                                std::string_view event)
{
  if (mdr) {
    string event_str("submit entry: ");
    event_str += event;
    mdr->mark_event(event_str);
  } 
  // MDLog 接管事件和回调，提交线程追加事件后按结束位置登记安全等待。
  mdlog->submit_entry(le, fin);
}

/*
 * send response built from mdr contents and error code; clean up mdr
 */
// 统一保存执行结果，客户端和内部操作使用不同的完成通道。
void Server::respond_to_request(const MDRequestRef& mdr, int r)
{
  mdr->result = r;
  if (mdr->client_request) {
    if (mdr->is_batch_head()) {
      dout(20) << __func__ << ": batch head " << *mdr << dendl;
      // 先移出批次再逐个应答，防止队首清理时再次接管批次。
      mdr->release_batch_op()->respond(r);
    } else {
      // 单独请求用原协议头构造对应事务的最终应答。
      reply_client_request(mdr, ceph::make_message<MClientReply>(*mdr->client_request, r));
    }
  } else if (mdr->internal_op > -1) {
    dout(10) << __func__ << ": completing with result " << cpp_strerror(r) << " on internal " << *mdr << dendl;
    auto c = mdr->internal_op_finish;
    // 内部操作没有网络请求可供回复，必须在发起时提供完成通知。
    if (!c)
      ceph_abort_msg("trying to respond to internal op without finisher");
    // 内部操作先清理请求，再调用预先保存的完成通知。
    mdcache->request_finish(mdr);
    c->complete(r);
  }
}

// statistics mds req op number and latency 
void Server::perf_gather_op_latency(const cref_t<MClientRequest> &req, utime_t lat)
{
  int code = l_mdss_first;
  switch(req->get_op()) {
  case CEPH_MDS_OP_LOOKUPHASH:
    code = l_mdss_req_lookuphash_latency;
    break;
  case CEPH_MDS_OP_LOOKUPINO:
    code = l_mdss_req_lookupino_latency;
    break;
  case CEPH_MDS_OP_LOOKUPPARENT:
    code = l_mdss_req_lookupparent_latency;
    break;
  case CEPH_MDS_OP_LOOKUPNAME:
    code = l_mdss_req_lookupname_latency;
    break;
  case CEPH_MDS_OP_LOOKUP:
    code = l_mdss_req_lookup_latency;
    break;
  case CEPH_MDS_OP_LOOKUPSNAP:
    code = l_mdss_req_lookupsnap_latency;
    break;
  case CEPH_MDS_OP_GETATTR:
    code = l_mdss_req_getattr_latency;
    break;
  case CEPH_MDS_OP_SETATTR:
    code = l_mdss_req_setattr_latency;
    break;
  case CEPH_MDS_OP_SETLAYOUT:
    code = l_mdss_req_setlayout_latency;
    break;
  case CEPH_MDS_OP_SETDIRLAYOUT:
    code = l_mdss_req_setdirlayout_latency;
    break;
  case CEPH_MDS_OP_GETVXATTR:
    code = l_mdss_req_getvxattr_latency;
    break;
  case CEPH_MDS_OP_SETXATTR:
    code = l_mdss_req_setxattr_latency;
    break;
  case CEPH_MDS_OP_RMXATTR:
    code = l_mdss_req_rmxattr_latency;
    break;
  case CEPH_MDS_OP_READDIR:
    code = l_mdss_req_readdir_latency;
    break;
  case CEPH_MDS_OP_SETFILELOCK:
    code = l_mdss_req_setfilelock_latency;
    break;
  case CEPH_MDS_OP_GETFILELOCK:
    code = l_mdss_req_getfilelock_latency;
    break;
  case CEPH_MDS_OP_CREATE:
    code = l_mdss_req_create_latency;
    break;
  case CEPH_MDS_OP_OPEN:
    code = l_mdss_req_open_latency;
    break;
  case CEPH_MDS_OP_MKNOD:
    code = l_mdss_req_mknod_latency;
    break;
  case CEPH_MDS_OP_LINK:
    code = l_mdss_req_link_latency;
    break;
  case CEPH_MDS_OP_UNLINK:
    code = l_mdss_req_unlink_latency;
    break;
  case CEPH_MDS_OP_RMDIR:
    code = l_mdss_req_rmdir_latency;
    break;
  case CEPH_MDS_OP_RENAME:
    code = l_mdss_req_rename_latency;
    break;
  case CEPH_MDS_OP_MKDIR:
    code = l_mdss_req_mkdir_latency;
    break;
  case CEPH_MDS_OP_SYMLINK:
    code = l_mdss_req_symlink_latency;
    break;
  case CEPH_MDS_OP_LSSNAP:
    code = l_mdss_req_lssnap_latency;
    break;
  case CEPH_MDS_OP_MKSNAP:
    code = l_mdss_req_mksnap_latency;
    break;
  case CEPH_MDS_OP_RMSNAP:
    code = l_mdss_req_rmsnap_latency;
    break;
  case CEPH_MDS_OP_RENAMESNAP:
    code = l_mdss_req_renamesnap_latency;
    break;
  case CEPH_MDS_OP_SNAP_METADATA:
    code = l_mdss_req_snap_md_op_latency;
    break;
  case CEPH_MDS_OP_READDIR_SNAPDIFF:
    code = l_mdss_req_snapdiff_latency;
    break;
  case CEPH_MDS_OP_FILE_BLOCKDIFF:
    code = l_mdss_req_file_blockdiff_latency;
    break;
  default:
    dout(1) << ": unknown client op" << dendl;
    return;
  }
  logger->tinc(code, lat);   
}

// 仅对可由客户端重放的操作尝试发送不安全成功应答。
void Server::early_reply(const MDRequestRef& mdr, CInode *tracei, CDentry *tracedn)
{
  if (!g_conf()->mds_early_reply)
    return;

  // 操作自身可以禁止提前暴露结果。
  if (mdr->no_early_reply) {
    dout(10) << "early_reply - flag no_early_reply is set, not allowed." << dendl;
    return;
  }

  // 已有对端记日志时不能只凭本地投影宣布成功。
  if (mdr->has_more() && mdr->more()->has_journaled_peers) {
    dout(10) << "early_reply - there are journaled peers, not allowed." << dendl;
    return; 
  }

  // 从 InoTable 直接分配的号码须等日志确认，仅消费会话预分配号不会触发此检查。
  if (mdr->alloc_ino) {
    dout(10) << "early_reply - allocated ino, not allowed" << dendl;
    return;
  }

  const cref_t<MClientRequest> &req = mdr->client_request;
  entity_inst_t client_inst = req->get_source_inst();
  // MDS 发起的内部请求不走客户端提前确认协议。
  if (client_inst.name.is_mds())
    return;

  // 重放请求本来就需要最终确认，不再发送不安全应答。
  if (req->is_replay()) {
    dout(10) << " no early reply on replay op" << dendl;
    return;
  }


  auto reply = ceph::make_message<MClientReply>(*req, 0);
  // 显式标记尚不安全，后面仍要发送最终提交确认。
  reply->set_unsafe();

  // mark xlocks "done", indicating that we are exposing uncommitted changes.
  //
  //_rename_finish() does not send dentry link/unlink message to replicas.
  // so do not set xlocks on dentries "done", the xlocks prevent dentries
  // that have projected linkages from getting new replica.
  // 标记独占锁操作已完成，重命名跳过目录项锁与目录项版本锁，此处并未释放所有锁。
  mds->locker->set_xlocks_done(mdr.get(), req->get_op() == CEPH_MDS_OP_RENAME);

  dout(10) << "early_reply " << reply->get_result() 
	   << " (" << cpp_strerror(reply->get_result())
	   << ") " << *req << dendl;

  // 回包会携带这些对象的新状态，移出原有能力释放记录。
  if (tracei || tracedn) {
    if (tracei)
      mdr->cap_releases.erase(tracei->vino());
    if (tracedn)
      mdr->cap_releases.erase(tracedn->get_dir()->get_inode()->vino());

    // 只有首次应答附带路径轨迹，供客户端提前使用已投影的结果。
    set_trace_dist(reply, tracei, tracedn, mdr);
  }

  // 转移附加数据后最终应答不会再次发送同一载荷。
  reply->set_extra_bl(mdr->reply_extra_bl);
  mds->send_message_client(reply, mdr->session);

  // 记下已交给发送路径的早期应答，最终确认跳过轨迹编码，无需等客户端回执。
  mdr->did_early_reply = true;

  mds->logger->inc(l_mds_reply);
  utime_t lat = ceph_clock_now() - req->get_recv_stamp();
  mds->logger->tinc(l_mds_reply_latency, lat);
  if (lat >= g_conf()->mds_op_complaint_time) {
    mds->logger->inc(l_mds_slow_reply);
  }
  if (client_inst.name.is_client()) {
    mds->sessionmap.hit_session(mdr->session);
  }
  perf_gather_op_latency(req, lat);
  dout(20) << "lat " << lat << dendl;

  mdr->mark_event("early_replied");
}

/*
 * send given reply
 * include a trace to tracei
 * Clean up mdr
 */
// 汇合普通应答和提前应答后的最终确认，并结束缓存请求。
void Server::reply_client_request(const MDRequestRef& mdr, const ref_t<MClientReply> &reply)
{
  ceph_assert(mdr.get());
  const cref_t<MClientRequest> &req = mdr->client_request;
  
  dout(7) << "reply_client_request " << reply->get_result()
	   << " (" << cpp_strerror(reply->get_result())
	   << ") " << *req << dendl;

  mdr->mark_event("replying");

  Session *session = mdr->session;

  // note successful request in session map?
  //
  // setfilelock requests are special, they only modify states in MDS memory.
  // The states get lost when MDS fails. If Client re-send a completed
  // setfilelock request, it means that client did not receive corresponding
  // setfilelock reply.  So MDS should re-execute the setfilelock request.
  // 会话记录成功写入的事务号，内存中的文件锁在故障后需要重新执行。
  if (req->may_write() && req->get_op() != CEPH_MDS_OP_SETFILELOCK &&
      reply->get_result() == 0 && session) {
    // 同时记住直接分配或从会话预分配中消费的创建结果。
    inodeno_t created = mdr->alloc_ino ? mdr->alloc_ino : mdr->used_prealloc_ino;
    // 记录创建结果后，重试可以复用原号码而无需再次分配。
    session->add_completed_request(mdr->reqid.tid, created);
    if (mdr->ls) {
      // 让日志段跟踪发生去重记录变化的会话。
      mdr->ls->touched_sessions.insert(session->info.inst.name);
    }
  }

  // give any preallocated inos to the session
  // 在结束请求前兑现本次 inode 号分配。
  apply_allocated_inos(mdr, session);

  // get tracei/tracedn from mdr?
  CInode *tracei = mdr->tracei;
  CDentry *tracedn = mdr->tracedn;

  bool is_replay = mdr->client_request->is_replay();
  bool did_early_reply = mdr->did_early_reply;
  entity_inst_t client_inst = req->get_source_inst();

  // 仅首次正常回包计算客户端可见延迟。
  if (!did_early_reply && !is_replay) {

    mds->logger->inc(l_mds_reply);
    utime_t lat = ceph_clock_now() - mdr->client_request->get_recv_stamp();
    mds->logger->tinc(l_mds_reply_latency, lat);
    if (lat >= g_conf()->mds_op_complaint_time) {
      mds->logger->inc(l_mds_slow_reply);
    }
    if (session && client_inst.name.is_client()) {
      mds->sessionmap.hit_session(session);
    }
    perf_gather_op_latency(req, lat);
    dout(20) << "lat " << lat << dendl;
    
    if (tracei)
      mdr->cap_releases.erase(tracei->vino());
    if (tracedn)
      mdr->cap_releases.erase(tracedn->get_dir()->get_inode()->vino());
  }

  // drop non-rdlocks before replying, so that we can issue leases
  // 先通知远端结束操作再放本地非读锁，反序会漏发 FINISH，留下远端权威固定。
  mds->locker->request_drop_non_rdlocks(mdr);

  // reply at all?
  if (session && !client_inst.name.is_mds()) {
    // send reply.
    // 最终确认沿用新消息默认的 safe 标志，已提前应答时跳过轨迹和租约编码。
    if (!did_early_reply &&   // don't issue leases if we sent an earlier reply already
	(tracei || tracedn)) {
      // 重放尝试重接已有能力，普通应答才编码新的路径信息。
      if (is_replay) {
	if (tracei)
	  mdcache->try_reconnect_cap(tracei, session);
      } else {
	// include metadata in reply
	set_trace_dist(reply, tracei, tracedn, mdr);
      }
    }

    // We can set the extra bl unconditionally: if it's already been sent in the
    // early_reply, set_extra_bl will have claimed it and reply_extra_bl is empty
    // 提前应答已取走的附加数据在这里为空。
    reply->set_extra_bl(mdr->reply_extra_bl);

    // 附上发送时的 MDSMap 版本，供客户端更新路由判断。
    reply->set_mdsmap_epoch(mds->mdsmap->get_epoch());
    mds->send_message_client(reply, session);
  }

  // MDS 发起的重命名通过原连接接收结果。
  if (client_inst.name.is_mds() && reply->get_op() == CEPH_MDS_OP_RENAME) {
    mds->send_message(reply, mdr->client_request->get_connection());
  }

  if (req->is_queued_for_replay()) {
    // 排队重放失败只在此告警，随后仍结束请求，不会就地重试。
    if (int r = reply->get_result(); r < 0) {
      derr << "reply_client_request: failed to replay " << *req
           << " error " << r << " (" << cpp_strerror(r)  << ")" << dendl;
      mds->clog->warn() << "failed to replay " << req->get_reqid() << " error " << r;
    }
  }

  // clean up request
  // 交给缓存释放请求持有的锁、固定和活动表记录。
  mdcache->request_finish(mdr);

  // take a closer look at tracei, if it happens to be a remote link
  if (tracei && 
      tracedn &&
      tracedn->get_projected_linkage()->is_remote()) {
    // 请求结束后重新评估远程目录项的缓存关联。
    mdcache->eval_remote(tracedn);
  }
}

/*
 * pass inode OR dentry (not both, or we may get confused)
 *
 * trace is in reverse order (i.e. root inode comes last)
 */
// 按会话和快照视图分别编码父目录、名字租约与目标属性。
void Server::set_trace_dist(const ref_t<MClientReply> &reply,
			    CInode *in, CDentry *dn,
			    const MDRequestRef& mdr)
{
  // skip doing this for debugging purposes?
  if (g_conf()->mds_inject_traceless_reply_probability &&
      mdr->ls && !mdr->o_trunc &&
      (rand() % 10000 < g_conf()->mds_inject_traceless_reply_probability * 10000.0)) {
    dout(5) << "deliberately skipping trace for " << *reply << dendl;
    return;
  }

  // inode, dentry, dir, ..., inode
  bufferlist bl;
  mds_rank_t whoami = mds->get_nodeid();
  Session *session = mdr->session;
  snapid_t snapid = mdr->snapid;
  utime_t now = ceph_clock_now();

  dout(20) << "set_trace_dist snapid " << snapid << dendl;

  // realm
  // 当前版本附带快照域轨迹，目标缺失时从父目录取得。
  if (snapid == CEPH_NOSNAP) {
    SnapRealm *realm;
    if (in)
      realm = in->find_snaprealm();
    else
      realm = dn->get_dir()->get_inode()->find_snaprealm();
    // 按客户端支持的快照域格式返回轨迹。
    reply->snapbl = get_snap_trace(session, realm);
    dout(10) << "set_trace_dist snaprealm " << *realm << " len=" << reply->snapbl.length() << dendl;
  }

  // dir + dentry?
  // 有目录项时先编码父目录属性，再给出分片路由。
  if (dn) {
    reply->head.is_dentry = 1;
    CDir *dir = dn->get_dir();
    CInode *diri = dir->get_inode();

    // 先编码父目录 inode，使客户端能解释随后名字所属的目录。
    diri->encode_inodestat(bl, session, NULL, snapid);
    dout(20) << "set_trace_dist added diri " << *diri << dendl;

#ifdef MDS_VERIFY_FRAGSTAT
    if (dir->is_complete())
      dir->verify_fragstat();
#endif
    DirStat ds;
    ds.frag = dir->get_frag();
    ds.auth = dir->get_dir_auth().first;
    // 权威分片且允许副本服务时才填充可分发位置。
    if (dir->is_auth() && !forward_all_requests_to_auth)
      dir->get_dist_spec(ds.dist, whoami);

    // 将实际分片、权威 rank 和可选副本位置编码在名字之前。
    dir->encode_dirstat(bl, session->info, ds);
    dout(20) << "set_trace_dist added dir  " << *dir << dendl;

    encode(dn->get_name(), bl);
    // 目录和名字锁均允许时才签发有效租约，否则仍编码空租约，目标缺失也可返回名字。
    mds->locker->issue_client_lease(dn, in, mdr, now, bl);
  } else
    reply->head.is_dentry = 0;

  // inode
  if (in) {
    // 按请求的属性能力掩码编码目标，独立于是否返回名字。
    in->encode_inodestat(bl, session, NULL, snapid, 0, mdr->getattr_caps);
    dout(20) << "set_trace_dist added snap " << snapid << " in " << *in
             << dendl;
    reply->head.is_target = 1;
  } else
    reply->head.is_target = 0;

  // 目标与目录项的存在位独立设置，负查询也能携带父级信息。
  reply->set_trace(bl);
}

// trim completed_request list
// 按客户端声明的最早未完成事务裁剪去重记录。
void Server::trim_completed_request_list(ceph_tid_t tid, Session *session)
{
  // 全一值表示没有可用的裁剪边界。
  if (tid == UINT64_MAX || !session)
    return;

  dout(15) << " oldest_client_tid=" << tid << dendl;
  // 只有确实移除了历史事务才标记当前日志段涉及该会话。
  if (session->trim_completed_requests(tid)) {
    // Sessions 'completed_requests' was dirtied, mark it to be
    // potentially flushed at segment expiry.
    // 记录发生裁剪的会话，供日志段过期时同步。
    mdlog->get_current_segment()->touched_sessions.insert(session->info.inst.name);

    if (session->get_num_trim_requests_warnings() > 0 &&
        session->get_num_completed_requests() * 2 < g_conf()->mds_max_completed_requests)
      session->reset_num_trim_requests_warnings();
  } else {
    if (session->get_num_completed_requests() >=
        (g_conf()->mds_max_completed_requests << session->get_num_trim_requests_warnings())) {
      session->inc_num_trim_requests_warnings();
      CachedStackStringStream css;
      *css << "client." << session->get_client() << " does not advance its oldest_client_tid ("
         << tid << "), " << session->get_num_completed_requests()
         << " completed requests recorded in session\n";
      mds->clog->warn() << css->strv();
      dout(20) << __func__ << " " << css->strv() << dendl;
    }
  }
}

// 按协商格式返回创建号码，并在允许时补充委托范围。
void Server::set_reply_extra_bl(const cref_t<MClientRequest> &req, inodeno_t ino, bufferlist& extra_bl)
{
  Session *session = mds->get_session(req);

  // 委托格式要求本端允许异步目录操作且客户端支持号码委托。
  if (mds_allow_async_dirops && session->info.has_feature(CEPHFS_FEATURE_DELEG_INO)) {
    openc_response_t ocresp;

    dout(10) << "adding created_ino and delegated_inos" << dendl;
    ocresp.created_ino = ino;

    // 进入重放队列的请求只返回创建结果，不再追加委托号码。
    if (delegate_inos_pct && !req->is_queued_for_replay()) {
      // Try to delegate some prealloc_inos to the client, if it's down to half the max
      unsigned frac = 100 / delegate_inos_pct;
      // 剩余委托数低于目标的一半时才尝试补充。
      if (session->delegated_inos.size() < (unsigned)g_conf()->mds_client_prealloc_inos / frac / 2)
	session->delegate_inos(g_conf()->mds_client_prealloc_inos / frac, ocresp.delegated_inos);
    }

    encode(ocresp, extra_bl);
  // 不支持委托的旧协议可单独返回已创建的号码。
  } else if (req->get_connection()->has_feature(CEPH_FEATURE_REPLY_CREATE_INODE)) {
    dout(10) << "adding ino to reply to indicate inode was created" << dendl;
    // add the file created flag onto the reply if create_flags features is supported
    encode(ino, extra_bl);
  }
}

// 调度器交回消息后先检查会话和重复事务，再建立活动请求。
void Server::handle_client_request(const cref_t<MClientRequest> &req)
{
  dout(4) << "handle_client_request " << *req << dendl;

  if (mds->logger)
    mds->logger->inc(l_mds_request);
  if (logger)
    logger->inc(l_mdss_handle_client_request);

  // 缓存尚未打开时保留原消息，尚无可重入的 MDRequest。
  if (!mdcache->is_open()) {
    dout(5) << "waiting for root" << dendl;
    mdcache->wait_for_open(new C_MDS_RetryMessage(mds, req));
    return;
  }

  bool sessionclosed_isok = replay_unsafe_with_closed_session;
  // active session?
  Session *session = 0;
  if (req->is_a_client()) {
    // 只对客户端来源要求会话，内部 MDS 请求可没有客户端会话。
    session = mds->get_session(req);
    if (!session) {
      dout(5) << "no session for " << req->get_source() << ", dropping" << dendl;
    // 关闭中的会话不可用，已关闭会话只有特定重放策略可放行。
    } else if ((session->is_closed() && (!mds->is_clientreplay() || !sessionclosed_isok)) ||
	       session->is_closing() ||
	       session->is_killing()) {
      dout(5) << "session closed|closing|killing, dropping" << dendl;
      session = NULL;
    }
    if (!session) {
      // 丢弃已排队消息也要推动下一笔重放。
      if (req->is_queued_for_replay())
	mds->queue_one_replay();
      return;
    }
  }

  // old mdsmap?
  if (req->get_mdsmap_epoch() < mds->mdsmap->get_epoch()) {
    // send it?  hrm, this isn't ideal; they may get a lot of copies if
    // they have a high request rate.
  }

  // completed request?
  bool has_completed = false;
  if (req->is_replay() || req->get_retry_attempt()) {
    ceph_assert(session);
    inodeno_t created;
    // 以会话内事务号查询已完成结果，并取回创建的 inode 号。
    if (session->have_completed_request(req->get_reqid().tid, &created)) {
      has_completed = true;
      // 已命中完成记录但会话不再打开时不向它重发结果。
      if (!session->is_open())
        return;
      // Don't send traceless reply if the completed request has created
      // new inode. Treat the request as lookup request instead.
      // 显式重放可直接确认，普通 OPEN 和 CREATE 重试仍需恢复打开语义。
      if (req->is_replay() ||
	  ((created == inodeno_t() || !mds->is_clientreplay()) &&
	   req->get_op() != CEPH_MDS_OP_OPEN &&
	   req->get_op() != CEPH_MDS_OP_CREATE)) {
	dout(5) << "already completed " << req->get_reqid() << dendl;
        auto reply = ceph::make_message<MClientReply>(*req, 0);
	if (created != inodeno_t()) {
	  bufferlist extra;
	  // 创建结果使用与初次应答相同的扩展格式。
	  set_reply_extra_bl(req, created, extra);
	  reply->set_extra_bl(extra);
	}
        mds->send_message_client(reply, session);

	// 直接答复绕过正常请求清理，必须在此推进重放队列。
	if (req->is_queued_for_replay())
	  mds->queue_one_replay();

	return;
      }
      if (req->get_op() != CEPH_MDS_OP_OPEN &&
	  req->get_op() != CEPH_MDS_OP_CREATE) {
	dout(10) << " completed request which created new inode " << created
		 << ", convert it to lookup request" << dendl;
	// CLIENTREPLAY 阶段的普通重试已有创建号码，按是否需要名字补查轨迹。
	req->head.op = req->get_dentry_wanted() ? CEPH_MDS_OP_LOOKUP : CEPH_MDS_OP_GETATTR;
	req->head.args.getattr.mask = CEPH_STAT_CAP_INODE_ALL;
      }
    }
  }

  // trim completed_request list
  // 完成去重判断后再裁剪客户端不再需要的记录。
  trim_completed_request_list(req->get_oldest_client_tid(), session);

  // register + dispatch
  // 由缓存登记在途请求，返回空时本次不能继续分派。
  MDRequestRef mdr = mdcache->request_start(req);
  // 同号活动请求若为参与方则等待其结束，普通在途重复消息直接丢弃。
  if (!mdr.get()) {
    dout(5) << __func__ << ": possibly duplicate op " << *req << dendl;
    if (req->is_queued_for_replay())
      mds->queue_one_replay();
    return;
  }

  if (session) {
    mdr->session = session;
    // 链入会话，关闭时可定位并取消尚未结束的请求。
    session->requests.push_back(&mdr->item_session_request);
  }

  // 保留已完成标志，让打开分支避免再次执行创建或截断。
  if (has_completed)
    mdr->has_completed = true;

  // process embedded cap releases?
  //  (only if NOT replay!)
  // 只在初次接收非重放消息时消费随附的能力释放。
  if (!req->releases.empty() && req->is_a_client() && !req->is_replay()) {
    client_t client = req->get_source().num();
    for (const auto &r : req->releases) {
      // 每条记录独立交给 Locker，按客户端和名字处理能力释放。
      mds->locker->process_request_cap_release(mdr, client, r.item, r.dname);
    }
    // 清空已消费记录，后续因等锁重新分派时不会重复释放。
    req->releases.clear();
  }

  // 从此处起等待回调可复用已注册请求，跳过接收阶段的去重和释放。
  dispatch_client_request(mdr);
  return;
}

// 以事务号关联 MDS 自己发出的客户端式请求。
void Server::handle_client_reply(const cref_t<MClientReply> &reply)
{
  dout(4) << "handle_client_reply " << *reply << dendl;

  ceph_assert(reply->is_safe());
  ceph_tid_t tid = reply->get_tid();

  auto it = mds->internal_client_requests.find(tid);
  // 未找到内部事务时不再消费这份迟到的结果。
  if (it == mds->internal_client_requests.end()) {
    dout(1) << " no pending request on tid " << tid << dendl;
    return;
  }

  switch (reply->get_op()) {
  case CEPH_MDS_OP_RENAME:
    break;
  default:
    dout(5) << " unknown client op " << reply->get_op() << dendl;
  }

  // a stopping mds waits for each stray it migrates, see
  // MDCache::shutdown_export_strays(). -EAGAIN comes from
  // MDCache::request_forward(): the rename was not done, so migrate
  // the stray again.
  inodeno_t again;
  bool retry = false;
  // 停机导出遇到可重试错误时重新确认目录项仍为主链接。
  if (reply->get_result() == -EAGAIN && mds->is_stopping()) {
    auto req = dynamic_cast<StrayManager::StrayEvalRequest*>(it->second.get());
    if (req) {
      auto dnl = req->dentry->get_projected_linkage();
      if (dnl->is_primary()) {
	again = dnl->get_inode()->ino();
	retry = true;
      }
    }
  }

  // releases the dentry
  // 先撤销旧事务登记，再按保留的 inode 号继续导出。
  mds->internal_client_requests.erase(it);

  if (retry)
    // 用先前保留的主链接号码重新推进停机暂存导出。
    mdcache->shutdown_export_stray_finish(again);
}

// 从元数据池的 FULL 标志刷新请求准入状态。
void Server::handle_osd_map()
{
  /* Note that we check the OSDMAP_FULL flag directly rather than
   * using osdmap_full_flag(), because we want to know "is the flag set"
   * rather than "does the flag apply to us?" */
  mds->objecter->with_osdmap([this](const OSDMap& o) {
      auto pi = o.get_pg_pool(mds->get_metadata_pool());
      is_full = pi && pi->has_flag(pg_pool_t::FLAG_FULL);
      dout(7) << __func__ << ": full = " << is_full << " epoch = "
	      << o.get_epoch() << dendl;
    });
}

// 首次执行和等待后重入都从这里复核请求状态与写入限制。
void Server::dispatch_client_request(const MDRequestRef& mdr)
{
  // we shouldn't be waiting on anyone.
  // 进入操作分派前必须已收齐当前轮次所等的对端回复。
  ceph_assert(!mdr->has_more() || mdr->more()->waiting_on_peer.empty());

  // 已取消请求可能仍有排队回调，不能再次执行。
  if (mdr->killed) {
    // Should already be reset in request_cleanup().
    ceph_assert(!mdr->is_batch_head());
    return;
  } else if (mdr->aborted) {
    // 消费中止标志并让缓存统一取消请求。
    mdr->aborted = false;
    mdcache->request_kill(mdr);
    return;
  }

  const cref_t<MClientRequest> &req = mdr->client_request;

  if (logger) logger->inc(l_mdss_dispatch_client_request);

  dout(7) << "dispatch_client_request " << *req << dendl;

  auto zeroms = std::chrono::milliseconds::zero();
  if (unlikely(dispatch_client_request_delay > zeroms)) {
    std::this_thread::sleep_for(dispatch_client_request_delay);
  }
  if (unlikely(dispatch_killpoint_random > 0.0) && dispatch_killpoint_random >= ceph::util::generate_random_number(0.0, 1.0)) {
    ceph_abort("dispatch_killpoint_random");
  }

  // 只读状态按操作的潜在写入性拒绝请求。
  if (req->may_write() && mdcache->is_readonly()) {
    dout(10) << " read-only FS" << dendl;
    respond_to_request(mdr, -EROFS);
    return;
  }
  // 对端准备失败时沿原请求回传错误，停止后续本地修改。
  if (mdr->has_more() && mdr->more()->peer_error) {
    dout(10) << " got error from peers" << dendl;
    respond_to_request(mdr, mdr->more()->peer_error);
    return;
  }
  
  // 元数据池满只限制下列操作，不能一概拒绝查询。
  if (is_full) {
    if (req->get_op() == CEPH_MDS_OP_SETLAYOUT ||
        req->get_op() == CEPH_MDS_OP_SETDIRLAYOUT ||
        req->get_op() == CEPH_MDS_OP_RMXATTR ||
        req->get_op() == CEPH_MDS_OP_SETXATTR ||
        req->get_op() == CEPH_MDS_OP_CREATE ||
        req->get_op() == CEPH_MDS_OP_SYMLINK ||
        req->get_op() == CEPH_MDS_OP_MKSNAP ||
	// 链接与重命名若已有见证方参与，跳过此处的容量拦截。
	((req->get_op() == CEPH_MDS_OP_LINK ||
	  req->get_op() == CEPH_MDS_OP_RENAME) &&
	 (!mdr->has_more() || mdr->more()->witnessed.empty())) // haven't started peer request
	) {
      /*
       * The inode fetch below is specific to the operations above and the inode is
       * expected to be in memory as these operations are likely preceded by lookup.
       * Doing this generically outside the condition was incorrect as the ops like
       * getattr might not have the inode in memory as this could be a non-auth mds
       * and fails with ESTALE confusing the client without forwarding to the auth mds.
       */
      // 仅对受限操作定位权威 inode，避免副本查询因本地缺失而失败。
      CInode *cur = try_get_auth_inode(mdr, req->get_filepath().get_ino());
      if (!cur) {
        // the request is already responded to
        return;
      }
      // check_access 返回假前已按会话错误应答，下方仍会再次调用应答路径。
      if (check_access(mdr, cur, MAY_FULL)) {
        dout(20) << __func__ << ": full, has FULL caps, permitting op " << ceph_mds_op_name(req->get_op()) << dendl;
      } else {
        dout(20) << __func__ << ": full, responding ENOSPC to op " << ceph_mds_op_name(req->get_op()) << dendl;
        respond_to_request(mdr, -ENOSPC);
        return;
      }
    } else {
      dout(20) << __func__ << ": full, permitting op " << ceph_mds_op_name(req->get_op()) << dendl;
    }
  }

  switch (req->get_op()) {
  case CEPH_MDS_OP_LOOKUPHASH:
  case CEPH_MDS_OP_LOOKUPINO:
    // 两个开关均关闭时按号码返回目标自身。
    handle_client_lookup_ino(mdr, false, false);
    break;
  case CEPH_MDS_OP_LOOKUPPARENT:
    // 父目录查询沿主目录项向上定位。
    handle_client_lookup_ino(mdr, true, false);
    break;
  case CEPH_MDS_OP_LOOKUPNAME:
    // 名字查询需要把目录项一起带回。
    handle_client_lookup_ino(mdr, false, true);
    break;

    // inodes ops.
  case CEPH_MDS_OP_LOOKUP:
    // 名字查找与属性读取共用实现，但查找可返回负目录项。
    handle_client_getattr(mdr, true);
    break;

  case CEPH_MDS_OP_LOOKUPSNAP:
    // lookupsnap does not reference a CDentry; treat it as a getattr
  case CEPH_MDS_OP_GETATTR:
    // 只需目标属性时复用查找实现，不额外请求名字轨迹。
    handle_client_getattr(mdr, false);
    break;
  case CEPH_MDS_OP_GETVXATTR:
    // 虚拟属性按策略与继承关系计算，独立于普通 GETATTR 掩码。
    handle_client_getvxattr(mdr);
    break;

  case CEPH_MDS_OP_SETATTR:
    // 属性掩码决定后续申请哪些 inode 独占锁。
    handle_client_setattr(mdr);
    break;
  case CEPH_MDS_OP_SETLAYOUT:
    // 文件布局变更要检查已写入数据和截断历史。
    handle_client_setlayout(mdr);
    break;
  case CEPH_MDS_OP_SETDIRLAYOUT:
    // 目录布局变更作用于后续创建所继承的策略。
    handle_client_setdirlayout(mdr);
    break;
  case CEPH_MDS_OP_SETXATTR:
    // 设置入口还负责区分普通键、专用键和虚拟属性。
    handle_client_setxattr(mdr);
    break;
  case CEPH_MDS_OP_RMXATTR:
    // 显式删除需检查属性存在性，部分虚拟属性有独立清除语义。
    handle_client_removexattr(mdr);
    break;

  case CEPH_MDS_OP_READDIR:
    // 目录项按分片分页，可能因能力限流延后重试。
    handle_client_readdir(mdr);
    break;

  case CEPH_MDS_OP_SETFILELOCK:
    // 修改文件锁可能排队等待冲突范围解除。
    handle_client_file_setlock(mdr);
    break;

  case CEPH_MDS_OP_GETFILELOCK:
    // 查询文件锁只读取冲突范围，不新建持锁记录。
    handle_client_file_readlock(mdr);
    break;

    // funky.
  case CEPH_MDS_OP_CREATE:
    // 已完成的创建只补回原号码和打开结果，不再创建第二个目录项。
    if (mdr->has_completed) {
      inodeno_t created;

      ceph_assert(mdr->session);
      mdr->session->have_completed_request(req->get_reqid().tid, &created);
      ceph_assert(created != inodeno_t());

      // 按原分配结果补齐创建回复中的附加字段。
      set_reply_extra_bl(req, created, mdr->reply_extra_bl);
      handle_client_open(mdr);  // already created.. just open
    } else {
      // 首次创建进入检查名字、分配号码和提交日志的路径。
      handle_client_openc(mdr);
    }
    break;

  case CEPH_MDS_OP_OPEN:
    // 已有对象打开在处理函数中进一步区分截断标志。
    handle_client_open(mdr);
    break;

    // namespace.
    // no prior locks.
  case CEPH_MDS_OP_MKNOD:
    // 创建节点与创建并打开的应答及能力处理不同。
    handle_client_mknod(mdr);
    break;
  case CEPH_MDS_OP_LINK:
    // 硬链接根据目标 inode 权威端选择本地或跨端协议。
    handle_client_link(mdr);
    break;
  case CEPH_MDS_OP_UNLINK:
  case CEPH_MDS_OP_RMDIR:
    // 删除文件和空目录共享名字移除流程，后者还要锁下判空。
    handle_client_unlink(mdr);
    break;
  case CEPH_MDS_OP_RENAME:
    // 由目标名字的权威端协调源端和见证方。
    handle_client_rename(mdr);
    break;
  case CEPH_MDS_OP_MKDIR:
    // 新目录除 inode 外还要初始化首个空分片。
    handle_client_mkdir(mdr);
    break;
  case CEPH_MDS_OP_SYMLINK:
    // 符号链接把目标路径作为内容保存，无需查找目标对象。
    handle_client_symlink(mdr);
    break;


    // snaps
  case CEPH_MDS_OP_LSSNAP:
    // 快照列表返回本目录及继承的可见快照。
    handle_client_lssnap(mdr);
    break;
  case CEPH_MDS_OP_MKSNAP:
    // 创建需先向快照表准备事务，再写目录域日志。
    handle_client_mksnap(mdr);
    break;
  case CEPH_MDS_OP_RMSNAP:
    // 删除按原快照号码准备销毁事务。
    handle_client_rmsnap(mdr);
    break;
  case CEPH_MDS_OP_RENAMESNAP:
    // 快照改名保留编号，不能跨目录迁移。
    handle_client_renamesnap(mdr);
    break;
  case CEPH_MDS_OP_SNAP_METADATA:
    // 快照附带的键值数据使用单独的更新协议。
    handle_client_snap_md_op(mdr);
    break;
  case CEPH_MDS_OP_READDIR_SNAPDIFF:
    // 目录差异按快照两端的名字与属性筛选结果。
    handle_client_readdir_snapdiff(mdr);
    break;
  case CEPH_MDS_OP_FILE_BLOCKDIFF:
    // 文件块差异按扫描位置和对象数量限制本轮工作量。
    handle_client_file_blockdiff(mdr);
    break;

  default:
    dout(1) << " unknown client op " << req->get_op() << dendl;
    // 未识别操作通过正常请求收尾返回不支持。
    respond_to_request(mdr, -EOPNOTSUPP);
  }
}


// ---------------------------------------
// PEER REQUESTS

// 以请求号和尝试轮次关联对端消息，区分新操作与已有请求的后续指令。
void Server::handle_peer_request(const cref_t<MMDSPeerRequest> &m)
{
  dout(4) << "handle_peer_request " << m->get_reqid() << " from " << m->get_source() << dendl;
  mds_rank_t from = mds_rank_t(m->get_source().num());

  if (logger) logger->inc(l_mdss_handle_peer_request);

  // reply?
  // 回复必须回到发起方的等待状态，不能另建参与请求。
  if (m->is_reply())
    return handle_peer_request_reply(m);

  // the purpose of rename notify is enforcing causal message ordering. making sure
  // bystanders have received all messages from rename srcdn's auth MDS.
  // 重命名通知在此直接确认，不进入正常锁请求队列。
  if (m->get_op() == MMDSPeerRequest::OP_RENAMENOTIFY) {
    auto reply = make_message<MMDSPeerRequest>(m->get_reqid(), m->get_attempt(), MMDSPeerRequest::OP_RENAMENOTIFYACK);
    mds->send_message(reply, m->get_connection());
    return;
  }

  CDentry *straydn = NULL;
  // 先接收随消息复制的暂存目录项，后续请求可固定它。
  if (m->straybl.length() > 0) {
    mdcache->decode_replica_stray(straydn, nullptr, m->straybl, from);
    ceph_assert(straydn);
    m->straybl.clear();
  }

  // 尚不能参与对端操作时保留消息等待重放阶段。
  if (!mds->is_clientreplay() && !mds->is_active() && !mds->is_stopping()) {
    dout(3) << "not clientreplay|active yet, waiting" << dendl;
    mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
    return;
  }

  // am i a new peer?
  MDRequestRef mdr;
  if (mdcache->have_request(m->get_reqid())) {
    // existing?
    mdr = mdcache->request_get(m->get_reqid());

    // is my request newer?
    // 忽略比当前尝试更旧的消息，防止旧完成指令结束新请求。
    if (mdr->attempt > m->get_attempt()) {
      dout(10) << "local request " << *mdr << " attempt " << mdr->attempt << " > " << m->get_attempt()
	       << ", dropping " << *m << dendl;
      return;
    }

    // 更高轮次到达时结束旧的参与请求。
    if (mdr->attempt < m->get_attempt()) {
      // mine is old, close it out
      dout(10) << "local request " << *mdr << " attempt " << mdr->attempt << " < " << m->get_attempt()
	       << ", closing out" << dendl;
      mdcache->request_finish(mdr);
      mdr.reset();
    // 即使请求号相同，也不能让其他主端接管本轮参与状态。
    } else if (mdr->peer_to_mds != from) {
      dout(10) << "local request " << *mdr << " not peer to mds." << from << dendl;
      return;
    }

    // may get these while mdr->peer_request is non-null
    // 单独释放锁的指令保留请求以继续后续协作。
    if (m->get_op() == MMDSPeerRequest::OP_DROPLOCKS) {
      mds->locker->drop_locks(mdr.get());
      return;
    }
    if (m->get_op() == MMDSPeerRequest::OP_FINISH) {
      // 中止在途取锁时只留标记，由重入路径收尾。
      if (m->is_abort()) {
	mdr->aborted = true;
	if (mdr->peer_request) {
	  // only abort on-going xlock, wrlock and auth pin
	  ceph_assert(!mdr->peer_did_prepare());
	} else {
	  mdcache->request_finish(mdr);
	}
      } else {
	// 成功结束前保存回传的 inode 导出数据，供提交回调使用。
	if (m->inode_export.length() > 0)
	  mdr->more()->inode_import = m->inode_export;
	// finish off request.
	// 若已安装参与方决议回调，缓存会先执行该回调再完成最终清理。
	mdcache->request_finish(mdr);
      }
      return;
    }
  }
  if (!mdr.get()) {
    // new?
    // 本地已无请求时迟到的结束指令无需创建新状态。
    if (m->get_op() == MMDSPeerRequest::OP_FINISH) {
      dout(10) << "missing peer request for " << m->get_reqid()
	       << " OP_FINISH, must have lost race with a forward" << dendl;
      return;
    }
    // 仅为真正的新一轮对端操作登记请求。
    mdr = mdcache->request_start_peer(m->get_reqid(), m->get_attempt(), m);
    mdr->set_op_stamp(m->op_stamp);
  }
  ceph_assert(mdr->peer_request == 0);     // only one at a time, please!

  if (straydn) {
    mdr->pin(straydn);
    mdr->straydn = straydn;
  }

  // 重放中的本端可能需要等集群恢复活动后才能继续协作。
  if (mds->is_clientreplay() && !mds->mdsmap->is_clientreplay(from) &&
      mdr->locks.empty()) {
    dout(3) << "not active yet, waiting" << dendl;
    mds->wait_for_active(new C_MDS_RetryMessage(mds, m));
    return;
  }

  mdr->reset_peer_request(m);
  
  dispatch_peer_request(mdr);
}

// 把远端确认合并到主请求，再按所等待的阶段继续。
void Server::handle_peer_request_reply(const cref_t<MMDSPeerRequest> &m)
{
  mds_rank_t from = mds_rank_t(m->get_source().num());
  
  if (!mds->is_clientreplay() && !mds->is_active() && !mds->is_stopping()) {
    metareqid_t r = m->get_reqid();
    if (!mdcache->have_uncommitted_leader(r, from)) {
      dout(10) << "handle_peer_request_reply ignoring peer reply from mds."
	       << from << " reqid " << r << dendl;
      return;
    }
    dout(3) << "not clientreplay|active yet, waiting" << dendl;
    mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
    return;
  }

  // 提交确认由缓存按请求号消账，主请求本身可能已结束。
  if (m->get_op() == MMDSPeerRequest::OP_COMMITTED) {
    metareqid_t r = m->get_reqid();
    mdcache->committed_leader_peer(r, from);
    return;
  }

  MDRequestRef mdr = mdcache->request_get(m->get_reqid());
  // 其他轮次的回复不能满足本轮锁等待。
  if (m->get_attempt() != mdr->attempt) {
    dout(10) << "handle_peer_request_reply " << *mdr << " ignoring reply from other attempt "
	     << m->get_attempt() << dendl;
    return;
  }

  switch (m->get_op()) {
  case MMDSPeerRequest::OP_XLOCKACK:
    {
      // identify lock, leader request
      SimpleLock *lock = mds->locker->get_lock(m->get_lock_type(),
					       m->get_object_info());
      mdr->more()->peers.insert(from);
      // 将权威端返回的锁保护状态同步到本地副本。
      lock->decode_locked_state(m->get_lock_data());
      dout(10) << "got remote xlock on " << *lock << " on " << *lock->get_parent() << dendl;
      mdr->emplace_lock(lock, MutationImpl::LockOp::XLOCK);
      mdr->finish_locking(lock);
      lock->get_xlock(mdr, mdr->get_client());

      ceph_assert(mdr->more()->waiting_on_peer.count(from));
      mdr->more()->waiting_on_peer.erase(from);
      ceph_assert(mdr->more()->waiting_on_peer.empty());
      // 锁已记在请求上，从统一入口继续未完成的操作。
      mdcache->dispatch_request(mdr);
    }
    break;
    
  case MMDSPeerRequest::OP_WRLOCKACK:
    {
      // identify lock, leader request
      SimpleLock *lock = mds->locker->get_lock(m->get_lock_type(),
					       m->get_object_info());
      mdr->more()->peers.insert(from);
      dout(10) << "got remote wrlock on " << *lock << " on " << *lock->get_parent() << dendl;
      // 远程写锁还要记录授予它的 rank，释放时才能找到正确参与方。
      auto it = mdr->emplace_lock(lock, MutationImpl::LockOp::REMOTE_WRLOCK, from);
      ceph_assert(it->is_remote_wrlock());
      ceph_assert(it->wrlock_target == from);

      mdr->finish_locking(lock);

      ceph_assert(mdr->more()->waiting_on_peer.count(from));
      mdr->more()->waiting_on_peer.erase(from);
      ceph_assert(mdr->more()->waiting_on_peer.empty());
      // 从等待集合移除发送方后继续原来的取锁序列。
      mdcache->dispatch_request(mdr);
    }
    break;

  case MMDSPeerRequest::OP_AUTHPINACK:
    handle_peer_auth_pin_ack(mdr, m);
    break;

  case MMDSPeerRequest::OP_LINKPREPACK:
    handle_peer_link_prep_ack(mdr, m);
    break;

  case MMDSPeerRequest::OP_RMDIRPREPACK:
    handle_peer_rmdir_prep_ack(mdr, m);
    break;

  case MMDSPeerRequest::OP_RENAMEPREPACK:
    handle_peer_rename_prep_ack(mdr, m);
    break;

  case MMDSPeerRequest::OP_RENAMENOTIFYACK:
    handle_peer_rename_notify_ack(mdr, m);
    break;

  default:
    ceph_abort_msg("unknown op " + to_string(m->get_op()) + " requested");
  }
}

// 执行参与方的远程取锁、权威固定或命名空间准备操作。
void Server::dispatch_peer_request(const MDRequestRef& mdr)
{
  dout(7) << "dispatch_peer_request " << *mdr << " " << *mdr->peer_request << dendl;

  // 等待期间收到中止时不再尝试获取资源。
  if (mdr->aborted) {
    dout(7) << " abort flag set, finishing" << dendl;
    mdcache->request_finish(mdr);
    return;
  }

  if (logger) logger->inc(l_mdss_dispatch_peer_request);

  int op = mdr->peer_request->get_op();
  switch (op) {
  case MMDSPeerRequest::OP_XLOCK:
  case MMDSPeerRequest::OP_WRLOCK:
    {
      // identify object
      SimpleLock *lock = mds->locker->get_lock(mdr->peer_request->get_lock_type(),
					       mdr->peer_request->get_object_info());

      // we shouldn't be getting peer requests about local locks
      ceph_assert(!lock->is_locallock());

      if (!lock) {
	dout(10) << "don't have object, dropping" << dendl;
	ceph_abort_msg("don't have object"); // can this happen, if we auth pinned properly.
      }
      // 独占锁必须由对象权威端授予。
      if (op == MMDSPeerRequest::OP_XLOCK && !lock->get_parent()->is_auth()) {
	dout(10) << "not auth for remote xlock attempt, dropping on " 
		 << *lock << " on " << *lock->get_parent() << dendl;
      } else {
	// use acquire_locks so that we get auth_pinning.
	MutationImpl::LockOpVec lov;
	// 把已持有的锁纳入本轮需求，避免增量申请丢掉先前的保护。
	for (const auto& p : mdr->locks) {
	  if (p.is_xlock())
	    lov.add_xlock(p.lock);
	  else if (p.is_wrlock())
	    lov.add_wrlock(p.lock);
	}

	int replycode = 0;
	switch (op) {
	case MMDSPeerRequest::OP_XLOCK:
	  lov.add_xlock(lock);
	  replycode = MMDSPeerRequest::OP_XLOCKACK;
	  break;
	case MMDSPeerRequest::OP_WRLOCK:
	  lov.add_wrlock(lock);
	  replycode = MMDSPeerRequest::OP_WRLOCKACK;
	  break;
	}

        // avoid taking the quiesce lock, as we can't communicate a failure to lock it
        // Without communicating the failure which would make the peer request drop all locks,
        // blocking on quiesce here will create an opportunity for a deadlock
        // The current quiesce design shouldn't suffer from this though. The reason quiesce
        // will want to take other locks is to prevent issuing unwanted client capabilities,
        // but since replicas can't issue capabilities, it should be fine allowing remote locks
        // without taking the quiesce lock.
	// 末参数跳过静默锁，避免远端无法报告该锁阻塞时形成互等，未取齐其他锁则暂不确认。
	if (!mds->locker->acquire_locks(mdr, lov, nullptr, false, true))
	  return;
	
	// ack
	auto r = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, replycode);
	r->set_lock_type(lock->get_type());
	lock->get_parent()->set_object_info(r->get_object_info());
	// 仅独占锁确认需要传回锁保护的数据，供发起方同步副本。
	if (replycode == MMDSPeerRequest::OP_XLOCKACK)
	  lock->encode_locked_state(r->get_lock_data());
	mds->send_message(r, mdr->peer_request->get_connection());
      }

      // done.
      // 当前消息已经办完，参与请求本身仍保留已取得的锁。
      mdr->reset_peer_request();
    }
    break;

  case MMDSPeerRequest::OP_UNXLOCK:
  case MMDSPeerRequest::OP_UNWRLOCK:
    {  
      SimpleLock *lock = mds->locker->get_lock(mdr->peer_request->get_lock_type(),
					       mdr->peer_request->get_object_info());
      ceph_assert(lock);
      // 从请求已经持有的锁中查找对应项，解锁不能重新申请。
      auto it = mdr->locks.find(lock);
      ceph_assert(it != mdr->locks.end());
      bool need_issue = false;
      switch (op) {
      case MMDSPeerRequest::OP_UNXLOCK:
	// 独占锁结束可能改变可授予能力的集合，由输出标记带回。
	mds->locker->xlock_finish(it, mdr.get(), &need_issue);
	break;
      case MMDSPeerRequest::OP_UNWRLOCK:
	// 远程写锁在本端按写锁释放，与独占锁采用不同收尾。
	mds->locker->wrlock_finish(it, mdr.get(), &need_issue);
	break;
      }
      // 远端解锁改变可授予范围时重新计算客户端能力。
      if (need_issue)
	mds->locker->issue_caps(static_cast<CInode*>(lock->get_parent()));

      // done.  no ack necessary.
      // 解锁无需回复，清空本条消息以接收下一条协作指令。
      mdr->reset_peer_request();
    }
    break;

  case MMDSPeerRequest::OP_AUTHPIN:
    handle_peer_auth_pin(mdr);
    break;

  case MMDSPeerRequest::OP_LINKPREP:
  case MMDSPeerRequest::OP_UNLINKPREP:
    handle_peer_link_prep(mdr);
    break;

  case MMDSPeerRequest::OP_RMDIRPREP:
    handle_peer_rmdir_prep(mdr);
    break;

  case MMDSPeerRequest::OP_RENAMEPREP:
    handle_peer_rename_prep(mdr);
    break;

  default: 
    ceph_abort_msg("unknown op "+ to_string(op)+ " received");
  }
}

// 先验证整组对象可由本端固定，再处理重命名所需的冻结。
void Server::handle_peer_auth_pin(const MDRequestRef& mdr)
{
  dout(10) << "handle_peer_auth_pin " << *mdr << dendl;

  // build list of objects
  list<MDSCacheObject*> objects;
  CInode *auth_pin_freeze = NULL;
  bool nonblocking = mdr->peer_request->is_nonblocking();
  bool fail = false, wouldblock = false, readonly = false;
  ref_t<MMDSPeerRequest> reply;

  // 只读状态通过对端错误位返回给发起方。
  if (mdcache->is_readonly()) {
    dout(10) << " read-only FS" << dendl;
    readonly = true;
    fail = true;
  }

  if (!fail) {
    for (const auto &oi : mdr->peer_request->get_authpins()) {
      MDSCacheObject *object = mdcache->get_object(oi);
      // 有对象不在缓存时终止本轮收集，不能直接固定残缺的请求集合。
      if (!object) {
	dout(10) << " don't have " << oi << dendl;
	fail = true;
	break;
      }

      objects.push_back(object);
      // 从普通固定集合中识别需要额外阻止新固定的 inode。
      if (oi == mdr->peer_request->get_authpin_freeze())
	auth_pin_freeze = static_cast<CInode*>(object);
    }
  }
  
  // can we auth pin them?
  if (!fail) {
    for (const auto& obj : objects) {
      // 即使找到了对象也必须确认本端仍是权威端。
      if (!obj->is_auth()) {
	dout(10) << " not auth for " << *obj << dendl;
	fail = true;
	break;
      }
      // 重入时跳过本请求已固定的对象。
      if (mdr->is_auth_pinned(obj))
	continue;
      if (!mdr->can_auth_pin(obj)) {
	// 非阻塞模式以阻塞错误结束，等待由发起方决定。
	if (nonblocking) {
	  dout(10) << " can't auth_pin (freezing?) " << *obj << " nonblocking" << dendl;
	  fail = true;
	  wouldblock = true;
	  break;
	}
	// wait
	dout(10) << " waiting for authpinnable on " << *obj << dendl;
	// 登记解冻重试并释放已有本地固定，避免双方互相等待。
	obj->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
	// 等待解冻前解除已持有的本地权威固定，允许冻结继续。
	mdr->drop_local_auth_pins();

	mds->locker->notify_freeze_waiter(obj);
	goto blocked;
      }
    }
  }

  if (!fail) {
    /* freeze authpin wrong inode */
    // 重试改变冻结目标时先解除原 inode 的限制。
    if (mdr->has_more() && mdr->more()->is_freeze_authpin &&
	mdr->more()->rename_inode != auth_pin_freeze)
      mdr->unfreeze_auth_pin(true);

    /* handle_peer_rename_prep() call freeze_inode() to wait for all other operations
     * on the source inode to complete. This happens after all locks for the rename
     * operation are acquired. But to acquire locks, we need auth pin locks' parent
     * objects first. So there is an ABBA deadlock if someone auth pins the source inode
     * after locks are acquired and before Server::handle_peer_rename_prep() is called.
     * The solution is freeze the inode and prevent other MDRequests from getting new
     * auth pins.
     */
    if (auth_pin_freeze) {
      dout(10) << " freezing auth pin on " << *auth_pin_freeze << dendl;
      if (!mdr->freeze_auth_pin(auth_pin_freeze)) {
	// 冻结尚未完成，待其他持有者退出后再确认。
	auth_pin_freeze->add_waiter(CInode::WAIT_FROZEN, new C_MDS_RetryRequest(mdcache, mdr));
	mds->mdlog->flush();
	goto blocked;
      }
    }
  }

  reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_AUTHPINACK);

  if (fail) {
    mdr->drop_local_auth_pins();  // just in case
    if (readonly)
      reply->mark_error_rofs();
    if (wouldblock)
      reply->mark_error_wouldblock();
  } else {
    // auth pin!
    // 验证全部通过后才逐个取得剩余固定。
    for (const auto& obj : objects) {
      dout(10) << "auth_pinning " << *obj << dendl;
      mdr->auth_pin(obj);
    }
    // return list of my auth_pins (if any)
    // 回报实际仍由本请求固定的全集，便于对端删除过期记录。
    for (const auto &p : mdr->object_states) {
      if (!p.second.auth_pinned)
	continue;
      MDSCacheObjectInfo info;
      p.first->set_object_info(info);
      reply->get_authpins().push_back(info);
      if (p.first == (MDSCacheObject*)auth_pin_freeze)
	auth_pin_freeze->set_object_info(reply->get_authpin_freeze());
    }
  }

  mds->send_message_mds(reply, mdr->peer_to_mds);
  
  // clean up this request
  mdr->reset_peer_request();
  return;

blocked:
  // 需要通报阻塞时单独发消息，保留最终确认的责任。
  if (mdr->peer_request->should_notify_blocking()) {
    reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_AUTHPINACK);
    reply->mark_req_blocked();
    mds->send_message_mds(reply, mdr->peer_to_mds);
    mdr->peer_request->clear_notify_blocking();
  }
  return;
}

// 用回复中的实际固定集合校正本地对远端资源的记录。
void Server::handle_peer_auth_pin_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack)
{
  dout(10) << "handle_peer_auth_pin_ack on " << *mdr << " " << *ack << dendl;
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  // 阻塞通知只促使本地释放锁，不能当作固定完成。
  if (ack->is_req_blocked()) {
    // 对端阻塞后禁用锁缓存，防止重试再沿用此前持有的锁组合。
    mdr->disable_lock_cache();
    // peer auth pin is blocked, drop locks to avoid deadlock
    mds->locker->drop_locks(mdr.get(), nullptr);
    return;
  }

  // added auth pins?
  set<MDSCacheObject*> pinned;
  for (const auto &oi : ack->get_authpins()) {
    MDSCacheObject *object = mdcache->get_object(oi);
    ceph_assert(object);  // we pinned it
    dout(10) << " remote has pinned " << *object << dendl;
    mdr->set_remote_auth_pinned(object, from);
    if (oi == ack->get_authpin_freeze())
      mdr->set_remote_frozen_auth_pin(static_cast<CInode *>(object));
    pinned.insert(object);
  }

  // removed frozen auth pin ?
  // 对照确认中的冻结目标清理过期的远端冻结标记。
  if (mdr->more()->is_remote_frozen_authpin &&
      ack->get_authpin_freeze() == MDSCacheObjectInfo()) {
    auto stat_p = mdr->find_object_state(mdr->more()->rename_inode);
    ceph_assert(stat_p);
    if (stat_p->remote_auth_pinned == from) {
      mdr->more()->is_remote_frozen_authpin = false;
    }
  }

  // removed auth pins?
  // 仅撤掉来自本回复方且不在新集合中的固定。
  for (auto& p : mdr->object_states) {
    if (p.second.remote_auth_pinned == MDS_RANK_NONE)
      continue;
    MDSCacheObject* object = p.first;
    if (p.second.remote_auth_pinned == from && pinned.count(object) == 0) {
      dout(10) << " remote has unpinned " << *object << dendl;
      mdr->_clear_remote_auth_pinned(p.second);
    }
  }

  // note peer
  mdr->more()->peers.insert(from);

  // clear from waiting list
  // 先从等待集合删除发送方，最后一项消失时才可恢复主请求。
  auto ret = mdr->more()->waiting_on_peer.erase(from);
  ceph_assert(ret);

  // 将远端拒绝转换为主请求重入时可检查的错误码。
  if (ack->is_error_rofs()) {
    mdr->more()->peer_error = -EROFS;
  } else if (ack->is_error_wouldblock()) {
    mdr->more()->peer_error = -EAGAIN;
  }

  // go again?
  // 最后一个参与方回复后才恢复请求。
  if (mdr->more()->waiting_on_peer.empty())
    mdcache->dispatch_request(mdr);
  else 
    dout(10) << "still waiting on peers " << mdr->more()->waiting_on_peer << dendl;
}


// ---------------------------------------
// HELPERS


/**
 * check whether we are permitted to complete a request
 *
 * Check whether we have permission to perform the operation specified
 * by mask on the given inode, based on the capability in the mdr's
 * session.
 */
// 会话权限检查失败时本函数已经发送错误，调用方应停止执行。
bool Server::check_access(const MDRequestRef& mdr, CInode *in, unsigned mask)
{
  if (mdr->session) {
    std::string_view fs_name = mds->mdsmap->get_fs_name();
    // 对理解隔离协议的客户端把隔离状态交给权限检查。
    bool check_qtine = in->is_under_quarantine()
                       && mdr->session->info.has_feature(CEPHFS_FEATURE_QUARANTINE);
    // 同时传入调用者身份、附加组及拟设置的属主属组。
    int r = mdr->session->check_access(
      fs_name, in, mask,
      mdr->client_request->get_caller_uid(),
      mdr->client_request->get_caller_gid(),
      &mdr->client_request->get_caller_gid_list(),
      mdr->client_request->head.args.setattr.uid,
      mdr->client_request->head.args.setattr.gid,
      check_qtine);
    if (r < 0) {
      // 将会话返回的具体错误传给客户端，避免调用者重新推断原因。
      respond_to_request(mdr, r);
      return false;
    }
  }
  return true;
}

/**
 * Block client requests from non-quarantine-aware clients when the target
 * inode is under quarantine. Drops the request's locks and adds a waiter on
 * the subvolume root inode so the request will be retried when quarantine
 * is lifted.
 *
 * Returns true if the request was blocked (caller should return nullptr).
 */
// 旧客户端遇到隔离子卷时挂起请求，返回真表示调用者必须退出。
bool Server::check_quarantine_block(const MDRequestRef& mdr, CInode *in)
{
  if (!mdr->client_request || !mdr->session)
    return false;

  // 支持隔离的客户端继续走显式权限检查。
  if (mdr->session->info.has_feature(CEPHFS_FEATURE_QUARANTINE))
    return false;

  // 未受隔离影响的对象无需建立子卷等待。
  if (!in->is_under_quarantine())
    return false;

  auto snaprealm = in->find_snaprealm();
  // 沿快照域向上查找实际控制隔离状态的子卷根。
  while (snaprealm) {
    inodeno_t subvol_ino = snaprealm->get_subvolume_ino();
    auto *subvol_in = mdcache->get_inode(subvol_ino);
    if (subvol_in &&
        (subvol_in->is_being_quarantined() || subvol_in->has_quarantined())) {
      dout(10) << __func__ << " blocking request from old client "
               << mdr->get_client() << " on quarantined inode " << *in
               << " (subvol root " << subvol_ino << ")" << dendl;
      // Drop the locks taken during path traversal (and auth pins) before
      // waiting: they include snaplock rdlocks on the subvolume root, which
      // the in-progress quarantine operation needs to xlock -- holding them
      // here deadlocks quarantine enable. The request re-traverses on retry.
      // 让重试工厂释放路径锁和固定，根的快照独占锁才能继续推进。
      subvol_in->add_waiter(CInode::WAIT_QUARANTINE,
                            CF_MDS_RetryRequestFactory(mdcache, mdr, true).build());
      return true;
    }
    snaprealm = snaprealm->parent;
  }

  return false;
}

/**
 * check whether fragment has reached maximum size
 *
 */
// 单个目录分片达到上限时直接应答空间不足。
bool Server::check_fragment_space(const MDRequestRef& mdr, CDir *dir)
{
  const auto size = dir->get_frag_size();
  const auto max = bal_fragment_size_max;
  if (size >= max) {
    dout(10) << "fragment " << *dir << " size exceeds " << max << " (ENOSPC)" << dendl;
    // 达到阈值便拒绝新增目录项，调用方不能继续分配对象。
    respond_to_request(mdr, -ENOSPC);
    return false;
  } else {
    dout(20) << "fragment " << *dir << " size " << size << " < "  << max << dendl;
  }

  return true;
}

/**
 * check whether entries in a dir reached maximum size
 *
 */
// 整目录限制按投影中的文件数与子目录数之和判断，零禁用。
bool Server::check_dir_max_entries(const MDRequestRef& mdr, CDir *in)
{
  const uint64_t size = in->inode->get_projected_inode()->dirstat.nfiles +
                   in->inode->get_projected_inode()->dirstat.nsubdirs;
  if (dir_max_entries && size >= dir_max_entries) {
    dout(10) << "entries per dir " << *in << " size exceeds " << dir_max_entries << " (ENOSPC)" << dendl;
    respond_to_request(mdr, -ENOSPC);
    return false;
  }
  return true;
}


// 为失去主名字的 inode 准备暂存目录项，允许跨等待复用。
CDentry* Server::prepare_stray_dentry(const MDRequestRef& mdr, CInode *in)
{
  string straydname;
  in->name_stray_dentry(straydname);

  CDentry *straydn = mdr->straydn;
  // 上次尝试可能已固定暂存项，先判断本次是否仍需同一名字。
  if (straydn) {
    // 重试时只有名字仍对应当前 inode 才能复用原暂存项。
    if (straydn->get_name() == straydname)
      return straydn;

    /*
     * The victim inode changed since the stray dentry was prepared
     * (e.g. a concurrent rename replaced the target inode while this
     * request was deferred with its locks dropped), so the cached
     * stray dentry no longer matches this request.  Drop it and
     * prepare a fresh one for the current victim.
     */
    dout(10) << __func__ << ": cached stray dentry " << *straydn
             << " no longer matches " << *in << dendl;
    mdr->unpin(straydn);
    mdr->straydn = nullptr;
  }
  CDir *straydir = mdcache->get_stray_dir(in);

  // 重放跳过分片空间限制，以便重建已经发生的变更。
  if (!mdr->client_request->is_replay() &&
      !check_fragment_space(mdr, straydir))
    return nullptr;

  straydn = straydir->lookup(straydname);
  if (!straydn) {
    // 冻结期间无法新建暂存项，先放锁再等解冻。
    if (straydir->is_frozen_dir()) {
      dout(10) << __func__ << ": " << *straydir << " is frozen, waiting" << dendl;
      mds->locker->drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      // 解冻后重新分派请求，不能保留本轮查找结论。
      straydir->add_waiter(CInode::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
      return nullptr;
    }
    straydn = straydir->add_null_dentry(straydname);
    straydn->mark_new();
  } else {
    ceph_assert(straydn->get_projected_linkage()->is_null());
  }

  straydn->state_set(CDentry::STATE_STRAY);
  mdr->straydn = straydn;
  mdr->pin(straydn);

  return straydn;
}

/** prepare_new_inode
 *
 * create a new inode.  set c/m/atime.  hit dir pop.
 */
// 为新对象选择 inode 号并初始化继承属性，分配结果暂记在请求上。
CInode* Server::prepare_new_inode(const MDRequestRef& mdr, CDir *dir, inodeno_t useino, unsigned mode,
				  const file_layout_t *layout)
{
  CInode *in = new CInode(mdcache);
  auto _inode = in->_get_inode();
  
  // Server::prepare_force_open_sessions() can re-open session in closing
  // state. In that corner case, session's prealloc_inos are being freed.
  // To simplify the code, we disallow using/refilling session's prealloc_ino
  // while session is opening.
  // 只有完全打开的会话才能安全消费或补充预分配号码。
  bool allow_prealloc_inos = mdr->session->is_open();

  inodeno_t _useino = useino;

  // assign ino
  do {
    // 优先尝试会话可用范围，按需取客户端指定的号码。
    if (allow_prealloc_inos && (mdr->used_prealloc_ino = _inode->ino = mdr->session->take_ino(_useino))) {
      // 即使号码来自预分配集合，恢复期间也可能发现它已被占用。
      if (mdcache->test_and_clear_taken_inos(_inode->ino)) {
        _inode->ino = 0;
        dout(10) << "prepare_new_inode used_prealloc " << mdr->used_prealloc_ino
                 << " (" << mdr->session->info.prealloc_inos.size() << " left)"
	         << " but has been taken, will try again!" << dendl;
      } else {
        // 成功消费会话号码时投影会话表版本，以便日志重放匹配。
        mds->sessionmap.mark_projected(mdr->session);
        dout(10) << "prepare_new_inode used_prealloc " << mdr->used_prealloc_ino
                 << " (" << mdr->session->info.prealloc_inos.size() << " left)"
                 << dendl;
      }
    } else {
      // 指定号码已不在投影空闲集合时改由号码表另选。
      if (_useino && !mds->inotable->is_projected_free(_useino)) {
        // The ino is not in the session's prealloc_inos any more, e.g. the
        // session was closed in reconnect or evicted before its replayed
        // create runs (mds_replay_unsafe_with_closed_session), and the
        // closed session's delegated inos are not free in the inotable.
        // Allocate a new one.
        dout(10) << "prepare_new_inode " << _useino
                 << " is not free, allocating a new ino" << dendl;
        _useino = 0;
      }
      mdr->alloc_ino =
       _inode->ino = mds->inotable->project_alloc_id(_useino);
      // 发现号码实际已占用时先兑现占用，再清零触发下一轮。
      if (mdcache->test_and_clear_taken_inos(_inode->ino)) {
        mds->inotable->apply_alloc_id(_inode->ino);
        _inode->ino = 0;
        dout(10) << "prepare_new_inode alloc " << mdr->alloc_ino
	         << " but has been taken, will try again!" << dendl;
      } else {
        dout(10) << "prepare_new_inode alloc " << mdr->alloc_ino << dendl;
      }
    }
    // 冲突重试不再坚持客户端最初指定的号码。
    _useino = 0;
  } while (!_inode->ino);

  if (useino && useino != _inode->ino) {
    dout(0) << "WARNING: client specified " << useino << " and i allocated " << _inode->ino << dendl;
    mds->clog->error() << mdr->client_request->get_source()
       << " specified ino " << useino
       << " but mds." << mds->get_nodeid() << " allocated " << _inode->ino;
    //ceph_abort(); // just for now.
  }

  // 预分配不足时把补充范围先放入待确认集合。
  if (allow_prealloc_inos &&
      mdr->session->get_num_projected_prealloc_inos() < g_conf()->mds_client_prealloc_inos / 2) {
    int need = g_conf()->mds_client_prealloc_inos - mdr->session->get_num_projected_prealloc_inos();
    mds->inotable->project_alloc_ids(mdr->prealloc_inos, need);
    ceph_assert(mdr->prealloc_inos.size());  // or else fix projected increment semantics
    // 新号码先进入待确认集合，不能立即再次委托。
    mdr->session->pending_prealloc_inos.insert(mdr->prealloc_inos);
    mds->sessionmap.mark_projected(mdr->session);
    dout(10) << "prepare_new_inode prealloc " << mdr->prealloc_inos << dendl;
  }

  _inode->version = 1;
  _inode->xattr_version = 1;
  _inode->nlink = 1;   // FIXME

  _inode->mode = mode;

  // FIPS zeroization audit 20191117: this memset is not security related.
  memset(&_inode->dir_layout, 0, sizeof(_inode->dir_layout));
  // 目录和普通文件采用不同的布局初始化方式。
  if (_inode->is_dir()) {
    _inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;
  } else if (layout) {
    _inode->layout = *layout;
  } else {
    _inode->layout = mdcache->default_file_layout;
  }

  _inode->truncate_size = -1ull;  // not truncated, yet!
  _inode->truncate_seq = 1; /* starting with 1, 0 is kept for no-truncation logic */

  CInode *diri = dir->get_inode();
  auto pip = diri->get_projected_inode();

  dout(10) << oct << " dir mode 0" << pip->mode << " new mode 0" << mode << dec << dendl;

  // 父目录设置组继承位时沿用其组，新目录继续传递该位。
  if (pip->mode & S_ISGID) {
    dout(10) << " dir is sticky" << dendl;
    _inode->gid = pip->gid;
    if (S_ISDIR(mode)) {
      dout(10) << " new dir also sticky" << dendl;
      _inode->mode |= S_ISGID;
    }
  } else {
    _inode->gid = mdr->client_request->get_owner_gid();
    ceph_assert(_inode->gid != (unsigned)-1);
  }

  _inode->uid = mdr->client_request->get_owner_uid();
  ceph_assert(_inode->uid != (unsigned)-1);

  _inode->btime = _inode->ctime = _inode->mtime = _inode->atime =
    mdr->get_op_stamp();

  _inode->change_attr = 0;

  const cref_t<MClientRequest> &req = mdr->client_request;

  dout(10) << "copying fscrypt_auth len " << req->fscrypt_auth.size() << dendl;
  _inode->fscrypt_auth.assign(req->fscrypt_auth.begin(), req->fscrypt_auth.end());
  _inode->fscrypt_file.assign(req->fscrypt_file.begin(), req->fscrypt_file.end());

  // 创建请求附带的初始扩展属性随新 inode 一起记录。
  if (req->get_data().length()) {
    auto p = req->get_data().cbegin();

    // xattrs on new inode?
    auto _xattrs = CInode::allocate_xattr_map();
    decode_noshare(*_xattrs, p);
    dout(10) << "prepare_new_inode setting xattrs " << *_xattrs << dendl;
    in->reset_xattrs(std::move(_xattrs));
  }

  // 文件系统或客户端不支持内联数据时禁用该格式。
  if (!mds->mdsmap->get_inline_data_enabled() ||
      !mdr->session->get_connection()->has_feature(CEPH_FEATURE_MDS_INLINE_DATA))
    _inode->inline_data.version = CEPH_INLINE_NONE;

  // 初始化完成后加入缓存，名字绑定及日志提交仍由创建方负责。
  mdcache->add_inode(in);  // add
  dout(10) << "prepare_new_inode " << *in << dendl;
  return in;
}

// 把本次号码消耗及补充分配与命名空间变更写进同一元数据记录。
void Server::journal_allocated_inos(const MDRequestRef& mdr, EMetaBlob *blob)
{
  dout(20) << "journal_allocated_inos sessionmapv " << mds->sessionmap.get_projected()
	   << " inotablev " << mds->inotable->get_projected_version()
	   << dendl;
  blob->set_ino_alloc(mdr->alloc_ino,
		      mdr->used_prealloc_ino,
		      mdr->prealloc_inos,
		      mdr->client_request->get_source(),
		      mds->sessionmap.get_projected(),
		      mds->inotable->get_projected_version());
}

// 请求回包前将号码表与会话的投影分配兑现。
void Server::apply_allocated_inos(const MDRequestRef& mdr, Session *session)
{
  dout(10) << "apply_allocated_inos " << mdr->alloc_ino
	   << " / " << mdr->prealloc_inos
	   << " / " << mdr->used_prealloc_ino << dendl;

  // 直接分配的号码由本 rank 的 InoTable 确认。
  if (mdr->alloc_ino) {
    mds->inotable->apply_alloc_id(mdr->alloc_ino);
  }
  if (mdr->prealloc_inos.size()) {
    ceph_assert(session);
    // 新范围从待确认集合移到可用集合并更新持久会话信息。
    session->pending_prealloc_inos.subtract(mdr->prealloc_inos);
    session->free_prealloc_inos.insert(mdr->prealloc_inos);
    session->info.prealloc_inos.insert(mdr->prealloc_inos);
    mds->sessionmap.mark_dirty(session, !mdr->used_prealloc_ino);
    mds->inotable->apply_alloc_ids(mdr->prealloc_inos);
  }
  // 已消费的号码不再属于会话剩余预分配范围。
  if (mdr->used_prealloc_ino) {
    ceph_assert(session);
    session->info.prealloc_inos.erase(mdr->used_prealloc_ino);
    mds->sessionmap.mark_dirty(session);
  }
}

// 保存原请求和待查号码，跨越异步打开过程。
struct C_MDS_TryOpenInode : public ServerContext {
  // 保留需要重新分派或答复的原请求。
  MDRequestRef mdr;
  // 记录打开的基准号码，便于解释异步定位结果。
  inodeno_t ino;
  C_MDS_TryOpenInode(Server *s, const MDRequestRef& r, inodeno_t i) :
    ServerContext(s), mdr(r), ino(i) {}
  // 将定位结果交回服务端统一判断目标 rank。
  void finish(int r) override {
    server->_try_open_ino(mdr, r, ino);
  }
};

// 打开结果非负时表示目标 rank，不能简单按零判断成功。
void Server::_try_open_ino(const MDRequestRef& mdr, int r, inodeno_t ino)
{
  dout(10) << "_try_open_ino " << mdr.get() << " ino " << ino << " r=" << r << dendl;

  // `r` is a rank if >=0, else an error code
  if (r >= 0) {
    mds_rank_t dest_rank(r);
    // 本端找到就重入，其他 rank 负责时通知客户端改投该处。
    if (dest_rank == mds->get_nodeid())
      dispatch_client_request(mdr);
    else
      mdcache->request_forward(mdr, dest_rank);
    return;
  }

  // give up
  // 仅把对象或数据缺失映射为陈旧句柄，其他打开错误原样返回。
  if (r == -ENOENT || r == -ENODATA)
    r = -ESTALE;
  respond_to_request(mdr, r);
}

// 对端查找结束后决定重新分派还是继续按号码打开。
class C_MDS_TryFindInode : public ServerContext {
  // 等待其他 rank 回复期间维持原请求引用。
  MDRequestRef mdr;
  // 查找失败时仍要通过同一缓存检查清理状态并尝试打开。
  MDCache *mdcache;
  // 路径基准号码独立保存，避免重试时从其他路径取错。
  inodeno_t ino;
public:
  C_MDS_TryFindInode(Server *s, const MDRequestRef& r, MDCache *m, inodeno_t i) :
    ServerContext(s), mdr(r), mdcache(m), ino(i) {}
  // 仅对端查找返回 ESTALE 时兜底按号打开，其他结果触发重新分派。
  void finish(int r) override {
    if (r == -ESTALE) { // :( find_ino_peers failed
      /*
       * There has one case that when the MDS crashes and the
       * openfiletable journal couldn't be flushed and then
       * the replacing MDS is possibly won't load some already
       * opened CInodes into the MDCache. And if the clients
       * will retry some requests after reconnected, the MDS
       * will return -ESTALE after failing to find the ino in
       * all active peers.
       *
       * As a workaround users can run `ls -R ${mountpoint}`
       * to list all the sub-files or sub-direcotries from the
       * mountpoint.
       *
       * We need try to open the ino and try it again.
       */
      CInode *in = mdcache->get_inode(ino);
      // 正在清理的对象不应再次打开。
      if (in && in->state_test(CInode::STATE_PURGING))
        server->respond_to_request(mdr, r);
      else
        mdcache->open_ino(ino, (int64_t)-1, new C_MDS_TryOpenInode(server, mdr, ino));
    } else {
      server->dispatch_client_request(mdr);
    }
  }
};

// 单路径请求默认使用请求内的第一条路径。
CInode* Server::rdlock_path_pin_ref(const MDRequestRef& mdr,
				    bool want_auth,
				    bool no_want_auth)
{
  const filepath& refpath = mdr->get_filepath();
  return rdlock_path_pin_ref(mdr, refpath, want_auth, no_want_auth);
}

/* If this returns null, the request has been handled
 * as appropriate: forwarded on, or the client's been replied to */
// 读锁保护路径解析，目标驻留和权威固定分别管理。
CInode* Server::rdlock_path_pin_ref(const MDRequestRef& mdr,
				    const filepath& refpath,
				    bool want_auth,
				    bool no_want_auth)
{
  dout(10) << "rdlock_path_pin_ref " << *mdr << " " << refpath << dendl;

  // 已完成路径锁定的重入直接复用缓存目标。
  if (mdr->locking_state & MutationImpl::PATH_LOCKED)
    return mdr->in[0];

  // traverse
  CF_MDS_RetryRequestFactory cf(mdcache, mdr, true);
  int flags = 0;
  // 快照末段和强制转发策略受显式禁止追加权威要求的开关约束。
  if (refpath.is_last_snap()) {
    if (!no_want_auth)
      want_auth = true;
  } else {
    if (!no_want_auth && forward_all_requests_to_auth)
      want_auth = true;
    // 普通路径要求路径与快照读锁，快照末段采用上面的独立规则。
    flags |= MDS_TRAVERSE_RDLOCK_PATH | MDS_TRAVERSE_RDLOCK_SNAP;
  }
  if (want_auth)
    flags |= MDS_TRAVERSE_WANT_AUTH;
  // 遍历由缓存协调目录项读锁、发现缺失对象和权威转发。
  int r = mdcache->path_traverse(mdr, cf, refpath, flags, &mdr->dn[0], &mdr->in[0]);
  // 正值表示本轮已让出执行权，不能据此发送错误。
  if (r > 0)
    return nullptr; // delayed
  if (r < 0) {  // error
    // 名字不存在时仍可附上末级目录项供客户端缓存负查询。
    if (r == -ENOENT && !mdr->dn[0].empty()) {
      if (mdr->client_request &&
	  mdr->client_request->get_dentry_wanted())
        // 客户端需要名字时保留已解析出的最后一项，便于返回负租约。
        mdr->tracedn = mdr->dn[0].back();
      respond_to_request(mdr, r);
    // 基准 inode 失效时先向其他 rank 查找，再决定是否报错。
    } else if (r == -ESTALE) {
      dout(10) << "FAIL on ESTALE but attempting recovery" << dendl;
      inodeno_t ino = refpath.get_ino();
      // 回调持有请求，当前执行栈不再发送陈旧句柄错误。
      mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
    } else {
      dout(10) << "FAIL on error " << r << dendl;
      respond_to_request(mdr, r);
    }
    return nullptr;
  }
  CInode *ref = mdr->in[0];
  dout(10) << "ref is " << *ref << dendl;

  // 路径解析完成后才能确定目标是否位于隔离子卷中。
  if (check_quarantine_block(mdr, ref))
    return nullptr;

  if (want_auth) {
    // auth_pin?
    //   do NOT proceed if freezing, as cap release may defer in that case, and
    //   we could deadlock when we try to lock @ref.
    // if we're already auth_pinned, continue; the release has already been processed.
    // 冻结中且尚未持有固定时必须退让，避免等待被延迟的能力释放。
    if (ref->is_frozen() || ref->is_frozen_auth_pin() ||
	(ref->is_freezing() && !mdr->is_auth_pinned(ref))) {
      dout(7) << "waiting for !frozen/authpinnable on " << *ref << dendl;
      // 把重试挂到解冻事件，远程固定参与时还需通知冻结等待路径。
      ref->add_waiter(CInode::WAIT_UNFREEZE, cf.build());
      if (mdr->is_any_remote_auth_pin())
	mds->locker->notify_freeze_waiter(ref);
      return 0;
    }
    // 权威固定约束迁移，下面的普通固定只维持缓存对象驻留。
    mdr->auth_pin(ref);
  }

  // set and pin ref
  // 固定缓存对象本身，防止后续异步取锁期间被淘汰。
  mdr->pin(ref);
  return ref;
}


/** rdlock_path_xlock_dentry
 * traverse path to the directory that could/would contain dentry.
 * make sure i am auth for that dentry (or target inode if it exists and authexist),
 * forward as necessary. create null dentry in place (or use existing if okexist).
 * get rdlocks on traversed dentries, xlock on new dentry.
 *
 * set authexist true if caller requires the target inode to be auth when it exists.
 * the tail dentry is not always auth any more if authexist because it is impossible
 * to ensure tail dentry and target inode are both auth in one mds. the tail dentry
 * will not be xlocked too if authexist and the target inode exists.
 */
// 为创建或删除操作锁住末级名字，并按操作约束检查投影链接。
CDentry* Server::rdlock_path_xlock_dentry(const MDRequestRef& mdr,
					  bool create, bool okexist, bool authexist,
					  bool want_layout)
{
  const filepath& refpath = mdr->get_filepath();
  dout(10) << "rdlock_path_xlock_dentry " << *mdr << " " << refpath << dendl;

  if (mdr->locking_state & MutationImpl::PATH_LOCKED)
    return mdr->dn[0].back();

  // figure parent dir vs dname
  // 空路径没有可修改的末级目录项。
  if (refpath.depth() == 0) {
    dout(7) << "invalid path (zero length)" << dendl;
    respond_to_request(mdr, -EINVAL);
    return nullptr;
  }

  if (refpath.is_last_snap()) {
    respond_to_request(mdr, -EROFS);
    return nullptr;
  }

  // 特殊目录名在创建和移除路径下对应不同错误。
  if (refpath.is_last_dot_or_dotdot()) {
    dout(7) << "invalid path (last dot or dot_dot)" << dendl;
    if (create)
      respond_to_request(mdr, -EEXIST);
    else
      respond_to_request(mdr, -ENOTEMPTY);
    return nullptr;
  }

  // traverse to parent dir
  CF_MDS_RetryRequestFactory cf(mdcache, mdr, true);
  int flags = MDS_TRAVERSE_RDLOCK_SNAP | MDS_TRAVERSE_RDLOCK_PATH |
	      MDS_TRAVERSE_WANT_DENTRY | MDS_TRAVERSE_XLOCK_DENTRY |
	      MDS_TRAVERSE_WANT_AUTH;
  // 仅对允许锁缓存的单分量路径尝试复用。
  if (refpath.depth() == 1 && !mdr->lock_cache_disabled)
    flags |= MDS_TRAVERSE_CHECK_LOCKCACHE;
  // 创建还要稳定父目录权限，按需读取已有目标或继承布局。
  if (create)
    flags |= MDS_TRAVERSE_RDLOCK_AUTHLOCK;
  if (authexist)
    flags |= MDS_TRAVERSE_WANT_INODE;
  if (want_layout)
    flags |= MDS_TRAVERSE_WANT_DIRLAYOUT;
  int r = mdcache->path_traverse(mdr, cf, refpath, flags, &mdr->dn[0]);
  // 发现、等待或转发已经交给遍历路径处理，调用者直接退出。
  if (r > 0)
    return nullptr; // delayed
  if (r < 0) {
    // 路径基准缺失时交给对端查找回调恢复。
    if (r == -ESTALE) {
      dout(10) << "FAIL on ESTALE but attempting recovery" << dendl;
      inodeno_t ino = refpath.get_ino();
      mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
      return nullptr;
    }
    respond_to_request(mdr, r);
    return nullptr;
  }

  CDentry *dn = mdr->dn[0].back();
  CDir *dir = dn->get_dir();
  CInode *diri = dir->get_inode();

  if (check_quarantine_block(mdr, diri))
    return nullptr;

  if (!mdr->reqid.name.is_mds()) {
    if (diri->is_system() && !diri->is_root() &&
	(!diri->is_lost_and_found() ||
	 mdr->client_request->get_op() != CEPH_MDS_OP_UNLINK)) {
      respond_to_request(mdr, -EROFS);
      return nullptr;
    }
  }

  // 父目录已移入暂存区，客户端不能再在其下操作。
  if (!diri->is_base() && diri->get_projected_parent_dir()->inode->is_stray()) {
    respond_to_request(mdr, -ENOENT);
    return nullptr;
  }

  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  // 删除要求名字存在，独占创建则要求名字尚未绑定。
  if (dnl->is_null()) {
    if (!create && okexist) {
      respond_to_request(mdr, -ENOENT);
      return nullptr;
    }

    // 新名字的可见起点不得早于最新快照之后的版本。
    snapid_t next_snap = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
    dn->first = std::max(dn->first, next_snap);
  } else {
    if (!okexist) {
      respond_to_request(mdr, -EEXIST);
      return nullptr;
    }
    // 允许命中已有名字时缓存其目标，供后续普通打开复用。
    mdr->in[0] = dnl->get_inode();
  }

  return dn;
}

/** rdlock_two_paths_xlock_destdn
 * traverse two paths and lock the two paths in proper order.
 * The order of taking locks is:
 * 1. Lock directory inodes or dentries according to which trees they
 *    are under. Lock objects under fs root before objects under mdsdir.
 * 2. Lock directory inodes or dentries according to their depth, in
 *    ascending order.
 * 3. Lock directory inodes or dentries according to inode numbers or
 *    dentries' parent inode numbers, in ascending order.
 * 4. Lock dentries in the same directory in order of their keys.
 * 5. Lock non-directory inodes according to inode numbers, in ascending
 *    order.
 */
// 双路径按目标、源的顺序返回，源名字是否独占由操作决定。
std::pair<CDentry*, CDentry*>
Server::rdlock_two_paths_xlock_destdn(const MDRequestRef& mdr, bool xlock_srcdn)
{

  const filepath& refpath = mdr->get_filepath();
  const filepath& refpath2 = mdr->get_filepath2();

  dout(10) << "rdlock_two_paths_xlock_destdn " << *mdr << " " << refpath << " " << refpath2 << dendl;

  if (mdr->locking_state & MutationImpl::PATH_LOCKED)
    return std::make_pair(mdr->dn[0].back(), mdr->dn[1].back());

  // 这里要求两条路径都以父 inode 加单个名字表示。
  if (refpath.depth() != 1 || refpath2.depth() != 1) {
    respond_to_request(mdr, -EINVAL);
    return std::pair<CDentry*, CDentry*>(nullptr, nullptr);
  }

  if (refpath.is_last_snap() || refpath2.is_last_snap()) {
    respond_to_request(mdr, -EROFS);
    return std::make_pair(nullptr, nullptr);
  }

  // traverse to parent dir
  CF_MDS_RetryRequestFactory cf(mdcache, mdr, true);
  int flags = MDS_TRAVERSE_RDLOCK_SNAP |  MDS_TRAVERSE_WANT_DENTRY | MDS_TRAVERSE_WANT_AUTH;
  // 先解析目标，尚未完成时不能继续取源目录项。
  int r = mdcache->path_traverse(mdr, cf, refpath, flags, &mdr->dn[0]);
  if (r != 0) {
    if (r == -ESTALE) {
      dout(10) << "ESTALE on path, attempting recovery" << dendl;
      inodeno_t ino = refpath.get_ino();
      mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
    } else if (r < 0) {
      respond_to_request(mdr, r);
    }
    return std::make_pair(nullptr, nullptr);
  }

  flags = MDS_TRAVERSE_RDLOCK_SNAP2 | MDS_TRAVERSE_WANT_DENTRY | MDS_TRAVERSE_DISCOVER;
  // 源路径单独保存到第二条轨迹，便于按固定顺序组合锁。
  r = mdcache->path_traverse(mdr, cf, refpath2, flags, &mdr->dn[1]);
  if (r != 0) {
    if (r == -ESTALE) {
      dout(10) << "ESTALE on path2, attempting recovery" << dendl;
      inodeno_t ino = refpath2.get_ino();
      mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
    } else if (r < 0) {
      respond_to_request(mdr, r);
    }
    return std::make_pair(nullptr, nullptr);
  }

  CDentry *srcdn = mdr->dn[1].back();
  CDir *srcdir = srcdn->get_dir();
  CDentry *destdn = mdr->dn[0].back();
  CDir *destdir = destdn->get_dir();

  // 任一父目录处于隔离等待状态都要停止本轮操作。
  if (check_quarantine_block(mdr, srcdir->get_inode()) ||
      check_quarantine_block(mdr, destdir->get_inode()))
    return std::make_pair(nullptr, nullptr);

  if (!mdr->reqid.name.is_mds()) {
    if ((srcdir->get_inode()->is_system() && !srcdir->get_inode()->is_root()) ||
	(destdir->get_inode()->is_system() && !destdir->get_inode()->is_root())) {
      respond_to_request(mdr, -EROFS);
      return std::make_pair(nullptr, nullptr);
    }
  }

  if (!destdir->get_inode()->is_base() &&
      destdir->get_inode()->get_projected_parent_dir()->inode->is_stray()) {
    respond_to_request(mdr, -ENOENT);
    return std::make_pair(nullptr, nullptr);
  }

  MutationImpl::LockOpVec lov;
  // 同一父目录共用文件和嵌套统计写锁，跨分片时还可能需要远端写锁。
  if (srcdir->get_inode() == destdir->get_inode()) {
    lov.add_wrlock(&destdir->inode->filelock);
    lov.add_wrlock(&destdir->inode->nestlock);
    if (xlock_srcdn && srcdir != destdir) {
      mds_rank_t srcdir_auth = srcdir->authority().first;
      // 即使父 inode 相同，源分片也可能需要另一 rank 的统计写锁。
      if (srcdir_auth != mds->get_nodeid()) {
	lov.add_remote_wrlock(&srcdir->inode->filelock, srcdir_auth);
	lov.add_remote_wrlock(&srcdir->inode->nestlock, srcdir_auth);
      }
    }

    // 同目录按名字排序，避免反向重命名各持一端。
    if (srcdn->get_name() > destdn->get_name())
      lov.add_xlock(&destdn->lock);

    // 改名要独占源名字，硬链接只需读稳原绑定。
    if (xlock_srcdn)
      lov.add_xlock(&srcdn->lock);
    else
      lov.add_rdlock(&srcdn->lock);

    if (srcdn->get_name() < destdn->get_name())
      lov.add_xlock(&destdn->lock);
  } else {
    int cmp = mdr->compare_paths();
    // 跨目录按路径比较结果排序，相同时以目录号码判定先后。
    bool lock_destdir_first =
      (cmp < 0 || (cmp == 0 && destdir->ino() < srcdir->ino()));

    // 按统一顺序在源锁之前或之后加入目标锁，双方不能各自先锁目标。
    if (lock_destdir_first) {
      lov.add_wrlock(&destdir->inode->filelock);
      lov.add_wrlock(&destdir->inode->nestlock);
      lov.add_xlock(&destdn->lock);
    }

    if (xlock_srcdn) {
      mds_rank_t srcdir_auth = srcdir->authority().first;
      // 修改源目录统计时按分片权威位置选择本地或远端写锁。
      if (srcdir_auth == mds->get_nodeid()) {
	lov.add_wrlock(&srcdir->inode->filelock);
	lov.add_wrlock(&srcdir->inode->nestlock);
      } else {
	// 源分片不由本端管理时将远端写锁请求发给对应权威端。
	lov.add_remote_wrlock(&srcdir->inode->filelock, srcdir_auth);
	lov.add_remote_wrlock(&srcdir->inode->nestlock, srcdir_auth);
      }
      lov.add_xlock(&srcdn->lock);
    } else {
      lov.add_rdlock(&srcdn->lock);
    }

    if (!lock_destdir_first) {
      lov.add_wrlock(&destdir->inode->filelock);
      lov.add_wrlock(&destdir->inode->nestlock);
      lov.add_xlock(&destdn->lock);
    }
  }

  CInode *auth_pin_freeze = nullptr;
  // XXX any better way to do this?
  // 远端主链接改名还需阻止新的权威固定插入。
  if (xlock_srcdn && !srcdn->is_auth()) {
    CDentry::linkage_t *srcdnl = srcdn->get_projected_linkage();
    auth_pin_freeze = srcdnl->is_primary() ? srcdnl->get_inode() : nullptr;
  }
  // 整组锁未齐时返回两个空指针，等待重入后复查。
  if (!mds->locker->acquire_locks(mdr, lov, auth_pin_freeze))
    return std::make_pair(nullptr, nullptr);

  // 锁定后重新读取投影，源名字可能已被并发删除。
  if (srcdn->get_projected_linkage()->is_null()) {
    respond_to_request(mdr, -ENOENT);
    return std::make_pair(nullptr, nullptr);
  }

  // 空目标的可见起点不得落入已有快照。
  if (destdn->get_projected_linkage()->is_null()) {
    snapid_t next_snap = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
    destdn->first = std::max(destdn->first, next_snap);
  }

  // 只在两端锁齐且源仍存在后标记路径锁定完成。
  mdr->locking_state |= MutationImpl::PATH_LOCKED;

  return std::make_pair(destdn, srcdn);
}

/**
 * try_open_auth_dirfrag -- open dirfrag, or forward to dirfrag auth
 *
 * @param diri base inode
 * @param fg the exact frag we want
 * @param mdr request
 * @returns the pointer, or NULL if it had to be delayed (but mdr is taken care of)
 */
// 返回可由本端服务的目录分片，空值表示本轮不能继续。
CDir* Server::try_open_auth_dirfrag(CInode *diri, frag_t fg, const MDRequestRef& mdr)
{
  CDir *dir = diri->get_dirfrag(fg);

  if (dir) {
    // am i auth for the dirfrag?
    // 已打开分片按自身权威位置转发，可能与目录 inode 不同。
    if (!dir->is_auth()) {
      mds_rank_t auth = dir->authority().first;
      dout(7) << "try_open_auth_dirfrag: not auth for " << *dir
	<< ", fw to mds." << auth << dendl;
      // 通知客户端向分片权威端重发，本端结束这次请求。
      mdcache->request_forward(mdr, auth);
      return nullptr;
    }
  } else {
    // not open and inode not mine?
    // 未打开分片先由目录权威端定位。
    if (!diri->is_auth()) {
      mds_rank_t inauth = diri->authority().first;
      dout(7) << "try_open_auth_dirfrag: not open, not inode auth, fw to mds." << inauth << dendl;
      mdcache->request_forward(mdr, inauth);
      return nullptr;
    }

    // not open and inode frozen?
    // 目录冻结时等待解冻再尝试实例化分片。
    if (diri->is_frozen()) {
      dout(10) << "try_open_auth_dirfrag: dir inode is frozen, waiting " << *diri << dendl;
      ceph_assert(diri->get_parent_dir());
      diri->add_waiter(CInode::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
      return nullptr;
    }

    // invent?
    dir = diri->get_or_open_dirfrag(mdcache, fg);
  }

  return dir;
}


// ===============================================================================
// STAT

// 查询先尝试合并，再按所需属性及客户端已持能力决定读锁。
void Server::handle_client_getattr(const MDRequestRef& mdr, bool is_lookup)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  client_t client = mdr->get_client();

  // LOOKUP 必须提供名字，不能只给基准 inode。
  if (req->get_filepath().depth() == 0 && is_lookup) {
    // refpath can't be empty for lookup but it can for
    // getattr (we do getattr with empty refpath for mount of '/')
    respond_to_request(mdr, -EINVAL);
    return;
  }

  bool want_auth = false;
  int mask = req->head.args.getattr.mask;
  // 递归统计需要权威端视图。
  if (mask & CEPH_STAT_RSTAT)
    want_auth = true; // set want_auth for CEPH_STAT_RSTAT mask

  // 只有按号 GETATTR 和非快照单名字 LOOKUP 可合并，重入的队首不能再次入队。
  if (!mdr->is_batch_head() && allow_batched_ops && mdr->can_batch()) {
    // 候选须没有已持锁、本地或远端权威固定及锁缓存，普通缓存引用不在此限。
    CF_MDS_RetryRequestFactory cf(mdcache, mdr, false);
    // 先定位批次宿主，正式路径读锁在下方重新取得。
    int r = mdcache->path_traverse(mdr, cf, mdr->get_filepath(),
				   (want_auth ? MDS_TRAVERSE_WANT_AUTH : 0),
				   &mdr->dn[0], &mdr->in[0]);
    if (r > 0)
      return; // delayed

    // Do not batch if any xlock is held
    if (!r) {
      CInode *in = mdr->in[0];
      // 客户端持有相关独占锁时可能看到专属投影，不能与其他查询合并。
      if (((mask & CEPH_CAP_LINK_SHARED) && (in->linklock.is_xlocked_by_client(client))) ||
          ((mask & CEPH_CAP_AUTH_SHARED) && (in->authlock.is_xlocked_by_client(client))) ||
          ((mask & CEPH_CAP_XATTR_SHARED) && (in->xattrlock.is_xlocked_by_client(client))) ||
          ((mask & CEPH_CAP_FILE_SHARED) && (in->filelock.is_xlocked_by_client(client)))) {
	r = -1;
      }
    }

    // 预查失败仅放弃合并，正式遍历负责恢复或回错。
    if (r < 0) {
      // fall-thru. let rdlock_path_pin_ref() check again.
    } else if (is_lookup && mdr->dn[0].size()) {
      CDentry* dn = mdr->dn[0].back();
      // 跟随者也要固定批次宿主，保证等待期间名字对象仍在缓存。
      mdr->pin(dn);
      // 以末级名字和属性掩码区分 LOOKUP 批次。
      auto em = dn->batch_ops.emplace(std::piecewise_construct, std::forward_as_tuple(mask), std::forward_as_tuple());
      // 第一个插入该掩码的请求继续执行并负责后续分发。
      if (em.second) {
	em.first->second = std::make_unique<Batch_Getattr_Lookup>(this, mdr);
        mdr->mark_event("creating lookup batch head");
      } else {
	dout(20) << __func__ << ": LOOKUP op, wait for previous same getattr ops to respond. " << *mdr << dendl;
	// 跟随者只入队，等待队首统一完成或转发。
	em.first->second->add_request(mdr);
        mdr->mark_event("joining batch lookup");
	return;
      }
    } else {
      CInode *in = mdr->in[0];
      // 固定 inode 后再保留其批次表中的等待关系。
      mdr->pin(in);
      // GETATTR 按 inode 和掩码分组，不依赖名字索引。
      auto em = in->batch_ops.emplace(std::piecewise_construct, std::forward_as_tuple(mask), std::forward_as_tuple());
      if (em.second) {
	em.first->second = std::make_unique<Batch_Getattr_Lookup>(this, mdr);
        mdr->mark_event("creating getattr batch head");
      } else {
	dout(20) << __func__ << ": GETATTR op, wait for previous same getattr ops to respond. " << *mdr << dendl;
	// 同掩码的后续属性请求入队，不再各自申请读锁。
	em.first->second->add_request(mdr);
        mdr->mark_event("joining batch getattr");
	return;
      }
    }
  }

  // 队首及未合并请求在这里真正锁定路径并固定目标。
  CInode *ref = rdlock_path_pin_ref(mdr, want_auth, false);
  if (!ref)
    return;

  /*
   * if client currently holds the EXCL cap on a field, do not rdlock
   * it; client's stat() will result in valid info if _either_ EXCL
   * cap is held or MDS rdlocks and reads the value here.
   *
   * handling this case here is easier than weakening rdlock
   * semantics... that would cause problems elsewhere.
   */
  int issued = 0;
  Capability *cap = ref->get_client_cap(client);
  // 只有能力覆盖所查版本时才可据此省掉读锁。
  if (cap && (mdr->snapid == CEPH_NOSNAP ||
	      mdr->snapid <= cap->client_follows))
    issued = cap->issued();

  // FIXME
  MutationImpl::LockOpVec lov;
  // 分别检查链接、权限和扩展属性，已有对应独占能力时无需再读锁。
  if ((mask & CEPH_CAP_LINK_SHARED) && !(issued & CEPH_CAP_LINK_EXCL))
    lov.add_rdlock(&ref->linklock);
  // 权限读锁只覆盖请求需要且本客户端没有独占能力的字段。
  if ((mask & CEPH_CAP_AUTH_SHARED) && !(issued & CEPH_CAP_AUTH_EXCL))
    lov.add_rdlock(&ref->authlock);
  // 扩展属性独立判断，不能用文件数据能力代替。
  if ((mask & CEPH_CAP_XATTR_SHARED) && !(issued & CEPH_CAP_XATTR_EXCL))
    lov.add_rdlock(&ref->xattrlock);
  if ((mask & CEPH_CAP_FILE_SHARED) && !(issued & CEPH_CAP_FILE_EXCL)) {
    // Don't wait on unstable filelock if client is allowed to read file size.
    // This can reduce the response time of getattr in the case that multiple
    // clients do stat(2) and there are writers.
    // The downside of this optimization is that mds may not issue Fs caps along
    // with getattr reply. Client may need to send more getattr requests.
    // 重试时保留先前已取得的文件读锁。
    if (mdr->is_rdlocked(&ref->filelock)) {
      lov.add_rdlock(&ref->filelock);
    // 文件锁稳定、有写锁持有者或当前客户端不能直接读取时，需要显式申请读锁。
    } else if (ref->filelock.is_stable() ||
	       ref->filelock.get_num_wrlocks() > 0 ||
	       !ref->filelock.can_read(mdr->get_client())) {
      /* Since we're taking advantage of an optimization here:
       *
       * We cannot suddenly, due to a changing condition, add this filelock as
       * it can cause lock-order deadlocks. In this case, that condition is the
       * lock state changes between request retries. If that happens, we need
       * to check if we've acquired the other locks in this vector. If we have,
       * then we need to drop those locks and retry.
       */
      // 新增文件读锁可能颠倒既有取锁顺序，先检查是否已持其他属性锁。
      if (mdr->is_rdlocked(&ref->linklock) ||
          mdr->is_rdlocked(&ref->authlock) ||
          mdr->is_rdlocked(&ref->xattrlock)) {
        /* start over */
        dout(20) << " dropping locks and restarting request because filelock state change" << dendl;
	// 先释放已取得的属性锁，重入时按新顺序整组申请。
	mds->locker->drop_locks(mdr.get());
	// 在重新排队前撤掉本地固定，避免阻塞其他请求的冻结与迁移。
	mdr->drop_local_auth_pins();
	mds->queue_waiter(new C_MDS_RetryRequest(mdcache, mdr));
        return;
      }
      lov.add_rdlock(&ref->filelock);
      // 新增锁需求后旧的全锁齐备标志不再有效。
      mdr->locking_state &= ~MutationImpl::ALL_LOCKED;
    }
  }

  // 未取齐锁就退出本轮，重试时重新分派，批量查询只需唤醒队首。
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 在稳定的属性视图上检查读取权限。
  if (!check_access(mdr, ref, MAY_READ))
    return;

  utime_t now = ceph_clock_now();
  mdr->set_mds_stamp(now);

  // note which caps are requested, so we return at least a snapshot
  // value for them.  (currently this matters for xattrs and inline data)
  // 保存掩码供编码属性时返回所需的扩展属性或内联数据。
  mdr->getattr_caps = mask;

  mds->balancer->hit_inode(ref, META_POP_IRD);

  // reply
  dout(10) << "reply to stat on " << *req << dendl;
  // 保存目标供最终应答逐客户端编码属性。
  mdr->tracei = ref;
  // 只有名字查询才额外返回对应目录项。
  if (is_lookup && mdr->dn[0].size())
    mdr->tracedn = mdr->dn[0].back();
  // 队首在统一完成入口分发结果，单独查询直接回包。
  respond_to_request(mdr, 0);
}

// 保存按号码查找的请求，让异步定位结果回到第二阶段。
struct C_MDS_LookupIno2 : public ServerContext {
  // 保持发起号码查询的请求，定位完成后仍需读取原始参数。
  MDRequestRef mdr;
  C_MDS_LookupIno2(Server *s, const MDRequestRef& r) : ServerContext(s), mdr(r) {}
  // 回调结果可能是 rank 编号或负错误码，交给第二阶段解释。
  void finish(int r) override {
    server->_lookup_ino_2(mdr, r);
  }
};

/*
 * filepath:  ino
 */
// 按号码查询目标、父目录或指定父目录中的名字。
void Server::handle_client_lookup_ino(const MDRequestRef& mdr,
				      bool want_parent, bool want_dentry)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  // 带快照号时改走历史版本定位。
  if ((uint64_t)req->head.args.lookupino.snapid > 0)
    return _lookup_snap_ino(mdr);

  inodeno_t ino = req->get_filepath().get_ino();
  auto _ino = ino.val;

  /* It's been observed [1] that a client may lookup a private ~mdsdir inode.
   * I do not have an explanation for how that happened organically but this
   * check will ensure that the client can no longer do that.
   *
   * [1] https://tracker.ceph.com/issues/49922
   */
  // 私有号码和正在清理的对象都不能作为有效客户端句柄。
  if (MDS_IS_PRIVATE_INO(_ino)) {
    respond_to_request(mdr, -ESTALE);
    return;
  }

  CInode *in = mdcache->get_inode(ino);
  if (in && in->state_test(CInode::STATE_PURGING)) {
    // 已进入清理阶段的 inode 不能按缓存命中向客户端返回。
    respond_to_request(mdr, -ESTALE);
    return;
  }
  // 缓存缺失时异步定位 inode，完成后再决定执行位置。
  if (!in) {
    mdcache->open_ino(ino, (int64_t)-1, new C_MDS_LookupIno2(this, mdr), false);
    return;
  }

  if (check_quarantine_block(mdr, in))
    return;

  // check for nothing (not read or write); this still applies the
  // path check.
  if (!check_access(mdr, in, 0))
    return;

  CDentry *dn = in->get_projected_parent_dn();
  CInode *diri = dn ? dn->get_dir()->inode : NULL;

  MutationImpl::LockOpVec lov;
  // 需要父目录或名字时读锁保护主链接不被改名。
  if (dn && (want_parent || want_dentry)) {
    mdr->pin(dn);
    lov.add_rdlock(&dn->lock);
  }

  unsigned mask = req->head.args.lookupino.mask;
  if (mask) {
    Capability *cap = in->get_client_cap(mdr->get_client());
    int issued = 0;
    if (cap && (mdr->snapid == CEPH_NOSNAP || mdr->snapid <= cap->client_follows))
      issued = cap->issued();
    // FIXME
    // permission bits, ACL/security xattrs
    // 按实际请求的属性补齐客户端独占能力未覆盖的读锁。
    if ((mask & CEPH_CAP_AUTH_SHARED) && (issued & CEPH_CAP_AUTH_EXCL) == 0)
      lov.add_rdlock(&in->authlock);
    if ((mask & CEPH_CAP_XATTR_SHARED) && (issued & CEPH_CAP_XATTR_EXCL) == 0)
      lov.add_rdlock(&in->xattrlock);

    mdr->getattr_caps = mask;
  }

  if (!lov.empty()) {
    // 父链接和属性锁不齐时必须退出，等待后再复核父关系。
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    if (diri != NULL) {
      // need read access to directory inode
      if (!check_access(mdr, diri, MAY_READ))
        return;
    }
  }

  if (want_parent) {
    // 基础 inode 没有可按普通路径返回的父目录。
    if (in->is_base()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }
    // 失去正常父链接的对象对父目录查询表现为陈旧句柄。
    if (!diri || diri->is_stray()) {
      respond_to_request(mdr, -ESTALE);
      return;
    }
    dout(10) << "reply to lookup_parent " << *in << dendl;
    mdr->tracei = diri;
    // 父目录查询以父 inode 为目标完成，不能继续返回原对象。
    respond_to_request(mdr, 0);
  } else {
    if (want_dentry) {
      inodeno_t dirino = req->get_filepath2().get_ino();
      // 指定父号码与主链接不匹配时不能返回其他目录中的名字。
      if (!diri || (dirino != inodeno_t() && diri->ino() != dirino)) {
	respond_to_request(mdr, -ENOENT);
	return;
      }
      dout(10) << "reply to lookup_name " << *in << dendl;
    } else
      dout(10) << "reply to lookup_ino " << *in << dendl;

    mdr->tracei = in;
    if (want_dentry)
      mdr->tracedn = dn;
    // 按名字查询可附带目录项，仅按号码查找则只返回目标。
    respond_to_request(mdr, 0);
  }
}

// 在历史版本、当前 inode 和父目录分片之间定位快照对象。
void Server::_lookup_snap_ino(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  vinodeno_t vino;
  vino.ino = req->get_filepath().get_ino();
  vino.snapid = (__u64)req->head.args.lookupino.snapid;
  inodeno_t parent_ino = (__u64)req->head.args.lookupino.parent;
  __u32 hash = req->head.args.lookupino.hash;

  dout(7) << "lookup_snap_ino " << vino << " parent " << parent_ino << " hash " << hash << dendl;

  CInode *in = mdcache->lookup_snap_inode(vino);
  if (!in) {
    in = mdcache->get_inode(vino.ino);
    if (in) {
      if (in->state_test(CInode::STATE_PURGING) ||
	  !in->has_snap_data(vino.snapid)) {
	if (in->is_dir() || !parent_ino) {
	  respond_to_request(mdr, -ESTALE);
	  return;
	}
	in = NULL;
      }
    }
  }

  if (in) {
    if (!check_access(mdr, in, MAY_READ))
      return;

    dout(10) << "reply to lookup_snap_ino " << *in << dendl;
    mdr->snapid = vino.snapid;
    mdr->tracei = in;
    respond_to_request(mdr, 0);
    return;
  }

  CInode *diri = NULL;
  // 提供父目录号时可借助名字哈希到对应分片查找历史版本。
  if (parent_ino) {
    diri = mdcache->get_inode(parent_ino);
    if (!diri) {
      mdcache->open_ino(parent_ino, mds->get_metadata_pool(), new C_MDS_LookupIno2(this, mdr));
      return;
    }

    if (!diri->is_dir()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    MutationImpl::LockOpVec lov;
    // 先读锁分片树，避免按名字哈希定位时分片发生变化。
    lov.add_rdlock(&diri->dirfragtreelock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    frag_t frag = diri->dirfragtree[hash];
    // 分片权威与父 inode 权威可能不同，交由辅助函数选择执行位置。
    CDir *dir = try_open_auth_dirfrag(diri, frag, mdr);
    if (!dir)
      return;

    // 分片内容不全时等待解冻或读取数据后重新查找。
    if (!dir->is_complete()) {
      if (dir->is_frozen()) {
	mds->locker->drop_locks(mdr.get());
	mdr->drop_local_auth_pins();
	dir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
	return;
      }
      // 等待分片完整载入后从头定位历史名字。
      dir->fetch(new C_MDS_RetryRequest(mdcache, mdr), true);
      return;
    }

    // 已查完整个相关分片仍无对象，返回陈旧句柄。
    respond_to_request(mdr, -ESTALE);
  } else {
    // 无父目录线索时按 inode 号异步定位，回调决定转发或重试。
    mdcache->open_ino(vino.ino, mds->get_metadata_pool(), new C_MDS_LookupIno2(this, mdr), false);
  }
}

// 将按号码异步定位的结果转为本地重试、跨 rank 转发或最终错误。
void Server::_lookup_ino_2(const MDRequestRef& mdr, int r)
{
  inodeno_t ino = mdr->client_request->get_filepath().get_ino();
  dout(10) << "_lookup_ino_2 " << mdr.get() << " ino " << ino << " r=" << r << dendl;

  // `r` is a rank if >=0, else an error code
  if (r >= 0) {
    mds_rank_t dest_rank(r);
    if (dest_rank == mds->get_nodeid())
      dispatch_client_request(mdr);
    else
      mdcache->request_forward(mdr, dest_rank);
    return;
  }

  // give up
  if (r == -ENOENT || r == -ENODATA)
    r = -ESTALE;
  respond_to_request(mdr, r);
}


// 打开已有对象时分别处理普通能力、只读快照及带截断的写入。
void Server::handle_client_open(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  dout(7) << "open on " << req->get_filepath() << dendl;

  int flags = req->head.args.open.flags;
  int cmode = ceph_flags_to_mode(flags);
  // 打开标志无法转换成有效模式时拒绝请求。
  if (cmode < 0) {
    respond_to_request(mdr, -EINVAL);
    return;
  }
  
  // 非只读模式、截断和目录打开都要求权威端参与。
  bool need_auth = !file_mode_is_readonly(cmode) ||
		   (flags & (CEPH_O_TRUNC | CEPH_O_DIRECTORY));

  if ((cmode & CEPH_FILE_MODE_WR) && mdcache->is_readonly()) {
    dout(7) << "read-only FS" << dendl;
    respond_to_request(mdr, -EROFS);
    return;
  }
  
  CInode *cur = rdlock_path_pin_ref(mdr, need_auth);
  if (!cur)
    return;

  // 冻结或正在导出能力时重新要求权威路径。
  if (cur->is_frozen() || cur->state_test(CInode::STATE_EXPORTINGCAPS)) {
    ceph_assert(!need_auth);
    // 清掉原路径及整组锁完成标记，强制重新执行权威遍历。
    mdr->locking_state &= ~(MutationImpl::PATH_LOCKED | MutationImpl::ALL_LOCKED);
    CInode *cur = rdlock_path_pin_ref(mdr, true);
    if (!cur)
      return;
  }

  // 非普通文件在此只请求保持对象可用的能力模式。
  if (!cur->is_file()) {
    // can only open non-regular inode with mode FILE_MODE_PIN, at least for now.
    cmode = CEPH_FILE_MODE_PIN;
    // the inode is symlink and client wants to follow it, ignore the O_TRUNC flag.
    // 跟随符号链接时不把截断操作施加于链接自身。
    if (cur->is_symlink() && !(flags & CEPH_O_NOFOLLOW))
      flags &= ~CEPH_O_TRUNC;
  }

  dout(10) << "open flags = " << flags
	   << ", filemode = " << cmode
	   << ", need_auth = " << need_auth
	   << dendl;
  
  // regular file?
  /*if (!cur->inode.is_file() && !cur->inode.is_dir()) {
    dout(7) << "not a file or dir " << *cur << dendl;
    respond_to_request(mdr, -ENXIO);                 // FIXME what error do we want?
    return;
    }*/
  // 目录打开标志对普通非目录对象无效。
  if ((flags & CEPH_O_DIRECTORY) && !cur->is_dir() && !cur->is_symlink()) {
    dout(7) << "specified O_DIRECTORY on non-directory " << *cur << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // 只有普通文件可以在打开时截断。
  if ((flags & CEPH_O_TRUNC) && !cur->is_file()) {
    dout(7) << "specified O_TRUNC on !(file|symlink) " << *cur << dendl;
    // we should return -EISDIR for directory, return -EINVAL for other non-regular
    respond_to_request(mdr, cur->is_dir() ? -EISDIR : -EINVAL);
    return;
  }

  // 内联文件不能交给不理解该格式的客户端。
  if (cur->get_inode()->inline_data.version != CEPH_INLINE_NONE &&
      !mdr->session->get_connection()->has_feature(CEPH_FEATURE_MDS_INLINE_DATA)) {
    dout(7) << "old client cannot open inline data file " << *cur << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }
  
  // snapped data is read only
  // 快照对象不能按可写方式打开。
  if (mdr->snapid != CEPH_NOSNAP &&
      ((cmode & CEPH_FILE_MODE_WR) || req->may_write())) {
    dout(7) << "snap " << mdr->snapid << " is read-only " << *cur << dendl;
    respond_to_request(mdr, -EROFS);
    return;
  }

  MutationImpl::LockOpVec lov;
  // 读稳快照边界，按打开时附带的属性需求补充其他读锁。
  lov.add_rdlock(&cur->snaplock);

  unsigned mask = req->head.args.open.mask;
  if (mask) {
    Capability *cap = cur->get_client_cap(mdr->get_client());
    int issued = 0;
    // 按所查快照与客户端跟随进度判断独占能力是否仍可使用。
    if (cap && (mdr->snapid == CEPH_NOSNAP || mdr->snapid <= cap->client_follows))
      issued = cap->issued();
    // permission bits, ACL/security xattrs
    if ((mask & CEPH_CAP_AUTH_SHARED) && (issued & CEPH_CAP_AUTH_EXCL) == 0)
      lov.add_rdlock(&cur->authlock);
    if ((mask & CEPH_CAP_XATTR_SHARED) && (issued & CEPH_CAP_XATTR_EXCL) == 0)
      lov.add_rdlock(&cur->xattrlock);

    mdr->getattr_caps = mask;
  }

  // O_TRUNC
  // 已完成事务重试时跳过截断，避免抹掉后来写入的数据。
  if ((flags & CEPH_O_TRUNC) && !mdr->has_completed) {
    ceph_assert(cur->is_auth());

    // 文件独占锁串行化长度变更，取得后再核对写权限。
    lov.add_xlock(&cur->filelock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    if (!check_access(mdr, cur, MAY_WRITE))
      return;

    // wait for pending truncate?
    const auto& pi = cur->get_projected_inode();
    // 上一次截断还在进行时撤销锁和本地固定，等结束再重试。
    if (pi->is_truncating()) {
      dout(10) << " waiting for pending truncate from " << pi->truncate_from
	       << " to " << pi->truncate_size << " to complete on " << *cur << dendl;
      // 放掉文件锁和本地固定，避免阻止上次截断的收尾。
      mds->locker->drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      cur->add_waiter(CInode::WAIT_TRUNC, new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }
    
    // 截断路径自行记录变更和应答，不再走普通打开收尾。
    do_open_truncate(mdr, cmode);
    return;
  }

  // sync filelock if snapped.
  //  this makes us wait for writers to flushsnaps, ensuring we get accurate metadata,
  //  and that data itself is flushed so that we can read the snapped data off disk.
  // 历史文件需要读稳快照对应的文件状态。
  if (mdr->snapid != CEPH_NOSNAP && !cur->is_dir()) {
    lov.add_rdlock(&cur->filelock);
  }

  // 普通打开也要等快照和附加属性锁全部可用。
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  mask = MAY_READ;
  if (cmode & CEPH_FILE_MODE_WR)
    mask |= MAY_WRITE;
  if (!check_access(mdr, cur, mask))
    return;

  utime_t now = ceph_clock_now();
  mdr->set_mds_stamp(now);

  if (cur->is_file() || cur->is_dir()) {
    if (mdr->snapid == CEPH_NOSNAP) {
      // register new cap
      // 当前版本由 Locker 结合打开模式登记客户端能力。
      Capability *cap = mds->locker->issue_new_caps(cur, cmode, mdr, nullptr);
      if (cap)
	dout(12) << "open issued caps " << ccap_string(cap->pending())
		 << " for " << req->get_source()
		 << " on " << *cur << dendl;
    } else {
      int caps = ceph_caps_for_mode(cmode);
      dout(12) << "open issued IMMUTABLE SNAP caps " << ccap_string(caps)
	       << " for " << req->get_source()
	       << " snapid " << mdr->snapid
	       << " on " << *cur << dendl;
      // 历史版本只保存本次应答所需的不可变能力掩码。
      mdr->snap_caps = caps;
    }
  }

  // increase max_size?
  // 写打开还需检查客户端允许写入的最大范围。
  if (cmode & CEPH_FILE_MODE_WR)
    mds->locker->check_inode_max_size(cur);

  // make sure this inode gets into the journal
  // 只在打开文件表要求时记录权威当前版本的打开事件。
  if (cur->is_auth() && cur->last == CEPH_NOSNAP &&
      mdcache->open_file_table.should_log_open(cur)) {
    EOpen *le = new EOpen(mds->mdlog);
    le->add_clean_inode(cur);
    mdlog->submit_entry(le);
  }
  
  // hit pop
  if (cmode & CEPH_FILE_MODE_WR)
    mds->balancer->hit_inode(cur, META_POP_IWR);
  else
    mds->balancer->hit_inode(cur, META_POP_IRD);

  CDentry *dn = 0;
  // 只在客户端要求返回名字时附加末级目录项。
  if (req->get_dentry_wanted()) {
    ceph_assert(mdr->dn[0].size());
    dn = mdr->dn[0].back();
  }

  mdr->tracei = cur;
  mdr->tracedn = dn;
  respond_to_request(mdr, 0);
}

// 创建并打开的日志完成后兑现名字绑定和写入范围。
class C_MDS_openc_finish : public ServerLogContext { 
  // 等待主链接投影兑现的目标名字。
  CDentry *dn;
  // 创建完成后需共享写入上限的新文件。
  CInode *newi;
public:
  C_MDS_openc_finish(Server *s, const MDRequestRef& r, CDentry *d, CInode *ni) :
    ServerLogContext(s, r), dn(d), newi(ni) {}
  // 创建日志成功后按名字、父级投影和副本通知的次序收尾。
  void finish(int r) override {
    ceph_assert(r == 0);

    // crash current MDS and the replacing MDS will test the journal
    ceph_assert(!g_conf()->mds_kill_after_journal_logs_flushed);

    // 取出最早投影的链接，使新名字成为已提交绑定。
    dn->pop_projected_linkage();

    // dirty inode, dn, dir
    newi->mark_dirty(mdr->ls);
    newi->mark_dirty_parent(mdr->ls, true);

    // 应用本次请求积累的父目录及其他投影。
    mdr->apply();

    // 向能力持有者同步初始写入上限。
    get_mds()->locker->share_inode_max_size(newi);

    MDRequestRef null_ref;
    // 通知目录项副本更新名字绑定后再结束创建请求。
    get_mds()->mdcache->send_dentry_link(dn, null_ref);

    get_mds()->balancer->hit_inode(newi, META_POP_IWR);

    server->respond_to_request(mdr, 0);

    ceph_assert(g_conf()->mds_kill_openc_at != 1);
  }
};

// 同时检查条带参数和数据池是否属于本文件系统。
bool Server::is_valid_layout(file_layout_t *layout)
{
  // 条带和对象几何关系不合法时无需再查数据池。
  if (!layout->is_valid()) {
    dout(10) << " invalid initial file layout" << dendl;
    return false;
  }
  // 数据池必须已登记到当前文件系统，仅在 OSDMap 存在还不够。
  if (!mds->mdsmap->is_data_pool(layout->pool_id)) {
    dout(10) << " invalid data pool " << layout->pool_id << dendl;
    return false;
  }

  return true;
}

// 按父目录字符映射规则判断客户端能否安全操作名字。
bool Server::can_handle_charmap(const MDRequestRef& mdr, CDentry* dn)
{
  if (mdr->session) {
    CDir *dir = dn->get_dir();
    CInode *diri = dir->get_inode();
    // 仅当父目录已有字符映射时才要求客户端声明相关特性。
    if (auto* csp = diri->get_charmap()) {
      dout(20) << __func__ << ": with " << *csp << dendl;
      auto& client_metadata = mdr->session->info.client_metadata;
      bool allowed  = client_metadata.features.test(CEPHFS_FEATURE_CHARMAP);
      if (!allowed) {
        dout(5) << " client cannot handle charmap" << dendl;
        respond_to_request(mdr, -EPERM);
        return false;
      }
    }
  }
  return true;
}

// 带创建标志的打开在锁住名字后分成已有对象与新建两条路径。
void Server::handle_client_openc(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  client_t client = mdr->get_client();

  dout(7) << "open w/ O_CREAT on " << req->get_filepath() << dendl;

  int cmode = ceph_flags_to_mode(req->head.args.open.flags);
  if (cmode < 0) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  bool excl = req->head.args.open.flags & CEPH_O_EXCL;
  // 非独占创建允许命中已有目标，同时请求父目录继承布局。
  CDentry *dn = rdlock_path_xlock_dentry(mdr, true, !excl, true, true);
  if (!dn)
    return;

  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  // 已有绑定走普通打开，避免重复分配 inode 号。
  if (!excl && !dnl->is_null()) {
    // it existed.
    ceph_assert(mdr.get()->is_rdlocked(&dn->lock));

    // 名字存在且未要求独占时沿用已取得的路径执行普通打开。
    handle_client_open(mdr);
    return;
  }

  ceph_assert(dnl->is_null());

  if (!can_handle_charmap(mdr, dn)) {
    return;
  }

  // 备用名按字节限制，过长时尚未分配新对象。
  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }
  dn->set_alternate_name(req->get_alternate_name());

  // set layout
  file_layout_t layout;
  // 优先采用遍历所得目录布局，否则使用文件系统默认布局。
  if (mdr->dir_layout != file_layout_t())
    layout = mdr->dir_layout;
  else
    layout = mdcache->default_file_layout;

  // What kind of client caps are required to complete this operation
  uint64_t access = MAY_WRITE;

  const auto default_layout = layout;

  // fill in any special params from client
  // 只用客户端显式指定的非零条带参数覆盖继承值。
  if (req->head.args.open.stripe_unit)
    layout.stripe_unit = req->head.args.open.stripe_unit;
  if (req->head.args.open.stripe_count)
    layout.stripe_count = req->head.args.open.stripe_count;
  if (req->head.args.open.object_size)
    layout.object_size = req->head.args.open.object_size;
  // 只有理解建文件选池字段的连接才按请求覆盖池编号。
  if (req->get_connection()->has_feature(CEPH_FEATURE_CREATEPOOLID) &&
      (__s32)req->head.args.open.pool >= 0) {
    layout.pool_id = req->head.args.open.pool;

    // make sure we have as new a map as the client
    // 客户端看到更新的池配置时等到对应 MDSMap 再校验。
    if (req->get_mdsmap_epoch() > mds->mdsmap->get_epoch()) {
      mds->wait_for_mdsmap(req->get_mdsmap_epoch(), new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }
  }

  // If client doesn't have capability to modify layout pools, then
  // only permit this request if the requested pool matches what the
  // file would have inherited anyway from its parent.
  // 偏离默认布局时还需检查修改布局的权限。
  if (default_layout != layout) {
    access |= MAY_SET_VXATTR;
  }

  if (!is_valid_layout(&layout)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // created null dn.
  CDir *dir = dn->get_dir();
  CInode *diri = dir->get_inode();
  // 在父目录上校验写入及可能追加的布局权限。
  if (!check_access(mdr, diri, access))
    return;
  // 分片与整个目录分别检查容量，任一失败都已应答。
  if (!check_fragment_space(mdr, dir))
    return;
  if (!check_dir_max_entries(mdr, dir))
    return;

  // 单分量异步目录操作可为后续请求缓存锁和布局。
  if (mds_allow_async_dirops && mdr->dn[0].size() == 1)
    mds->locker->create_lock_cache(mdr, diri, &mdr->dir_layout);

  // create inode.
  // 权限与容量检查通过后才消费号码并初始化新文件。
  CInode *newi = prepare_new_inode(mdr, dn->get_dir(), inodeno_t(req->head.ino),
				   req->head.args.open.mode | S_IFREG, &layout);
  ceph_assert(newi);

  // it's a file.
  // 建立投影主链接，完成回调才将它转为已提交绑定。
  dn->push_projected_linkage(newi);

  auto _inode = newi->_get_inode();
  // 以目录项预留版本初始化 inode，后续一起标脏。
  _inode->version = dn->pre_dirty();
  // 记录与默认池的差异并更新反向路径信息。
  if (layout.pool_id != mdcache->default_file_layout.pool_id)
    _inode->add_old_pool(mdcache->default_file_layout.pool_id);
  _inode->update_backtrace();
  _inode->rstat.rfiles = 1;
  _inode->accounted_rstat = _inode->rstat;

  SnapRealm *realm = diri->find_snaprealm();
  snapid_t follows = mdcache->get_global_snaprealm()->get_newest_seq();
  ceph_assert(follows >= realm->get_newest_seq());

  ceph_assert(dn->first == follows+1);
  // 新 inode 从与名字相同的快照边界开始可见。
  newi->first = dn->first;

  // do the open
  // 按打开模式请求能力，关闭会话不授予，排队重放的新对象只尝试重接旧能力。
  Capability *cap = mds->locker->issue_new_caps(newi, cmode, mdr, realm);
  // 初始化权限和扩展属性锁状态，为新文件的独占能力做好准备。
  newi->authlock.set_state(LOCK_EXCL);
  newi->xattrlock.set_state(LOCK_EXCL);

  // 初始可写范围从零到一个条带单元，并记下所跟随的快照序号。
  if (cap && (cmode & CEPH_FILE_MODE_WR)) {
    _inode->client_ranges[client].range.first = 0;
    _inode->client_ranges[client].range.last = _inode->layout.stripe_unit;
    _inode->client_ranges[client].follows = follows;
    newi->mark_clientwriteable();
    cap->mark_clientwriteable();
  }
  
  // prepare finisher
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "openc");
  // 把去重信息、号码分配和父目录统计增量放进同一事件。
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  journal_allocated_inos(mdr, &le->metablob);
  mdcache->predirty_journal_parents(mdr, &le->metablob, newi, dn->get_dir(), PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
  // 把新名字和对应 inode 一起编码成主目录项记录。
  le->metablob.add_primary_dentry(dn, newi, true, true, true);

  // make sure this inode gets into the journal
  // 同时记录已打开号码，恢复时能够找回该文件。
  le->metablob.add_opened_ino(newi->ino());

  C_MDS_openc_finish *fin = new C_MDS_openc_finish(this, mdr, dn, newi);

  // 先准备创建结果，使允许提前应答的路径也能返回号码。
  set_reply_extra_bl(req, _inode->ino, mdr->reply_extra_bl);

  // 完成回调接管目录项与新 inode 的最终应用。
  journal_and_reply(mdr, newi, dn, le, fin);

  // We hit_dir (via hit_inode) in our finish callback, but by then we might
  // have overshot the split size (multiple opencs in flight), so here is
  // an early chance to split the dir if this openc makes it oversized.
  mds->balancer->maybe_fragment(dir, false);
}


// 普通列目录和快照差异共用分片结束标记与结果封装。
void Server::_finalize_readdir(const MDRequestRef& mdr,
                               CInode *diri,
                               CDir* dir,
                               bool start,
                               bool end,
                               __u16 flags,
                               __u32 numfiles,
                               bufferlist& dirbl,
                               bufferlist& dnbl)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  Session *session = mds->get_session(req);

  // 按实际返回项数累计会话获取能力的负载。
  session->touch_readdir_cap(numfiles);

  // 到达末尾只表示本分片结束，从头读到尾才能标为完整。
  if (end) {
    flags |= CEPH_READDIR_FRAG_END;
    if (start)
      flags |= CEPH_READDIR_FRAG_COMPLETE; // FIXME: what purpose does this serve
  }

  // finish final blob
  // 返回条数和标志位后拼接已经编码的目录项。
  encode(numfiles, dirbl);
  encode(flags, dirbl);
  // 移交条目缓冲，避免对已编码结果再次逐项复制。
  dirbl.claim_append(dnbl);

  // yay, reply
  dout(10) << "reply to " << *req << " readdir num=" << numfiles
    << " bytes=" << dirbl.length()
    << " start=" << (int)start
    << " end=" << (int)end
    << dendl;
  mdr->reply_extra_bl = dirbl;

  // bump popularity.  NOTE: this doesn't quite capture it.
  mds->balancer->hit_dir(dir, META_POP_READDIR, numfiles);

  // reply
  // 目录自身作为应答目标，具体条目已在扩展缓冲内。
  mdr->tracei = diri;
  respond_to_request(mdr, 0);
}

// 按分片和续读位置列举当前快照可见的目录项。
void Server::handle_client_readdir(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  Session *session = mds->get_session(req);
  client_t client = req->get_source().num();
  MutationImpl::LockOpVec lov;
  // 先定位目录 inode，实际请求位置随后由分片权威决定。
  CInode *diri = rdlock_path_pin_ref(mdr, false, true);
  if (!diri) return;

  // it's a directory, right?
  if (!diri->is_dir()) {
    // not a dir
    dout(10) << "reply to " << *req << " readdir -ENOTDIR" << dendl;
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  auto num_caps = session->get_num_caps();
  auto session_cap_acquisition = session->get_cap_acquisition();

  // 持有总量和近期获取量同时超限才推迟遍历。
  if (num_caps > static_cast<uint64_t>(max_caps_per_client * max_caps_throttle_ratio) && session_cap_acquisition >= cap_acquisition_throttle) {
      dout(20) << "readdir throttled. max_caps_per_client: " << max_caps_per_client << " num_caps: " << num_caps
	       << " session_cap_acquistion: " << session_cap_acquisition << " cap_acquisition_throttle: " << cap_acquisition_throttle << dendl;
      if (logger)
          logger->inc(l_mdss_cap_acquisition_throttle);

      mdr->mark_event("cap_acquisition_throttle");
      // 定时器按配置秒数重新提交原请求，本轮不发送空结果。
      mds->timer.add_event_after(caps_throttle_retry_request_timeout, new C_MDS_RetryRequest(mdcache, mdr));
      return;
  }

  /* readdir can add dentries to cache: acquire the quiescelock */
  // 读锁稳定目录内容和分片树，防止分页定位与分裂交错。
  lov.add_rdlock(&diri->filelock);
  lov.add_rdlock(&diri->dirfragtreelock);

  // 两把读锁未齐时保留请求等待，不能从旧分片位置继续读。
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 校验目录读取权限后才能遍历名字和签发租约。
  if (!check_access(mdr, diri, MAY_READ))
    return;

  // which frag?
  frag_t fg = (__u32)req->head.args.readdir.frag;
  unsigned req_flags = (__u32)req->head.args.readdir.flags;
  auto offset_str = std::string(req->get_string2());

  __u32 offset_hash = 0;
  // 有续读名字时按目录规则重算位置哈希。
  if (!offset_str.empty())
    offset_hash = ceph_frag_value(diri->hash_dentry_name(offset_str));
  else
    offset_hash = (__u32)req->head.args.readdir.offset_hash;

  dout(10) << " frag " << fg << " offset '" << offset_str << "'"
	   << " offset_hash " << offset_hash << " flags " << req_flags << dendl;

  // does the frag exist?
  // 客户端指定的分片已变化时依据协议能力重新定位。
  if (diri->dirfragtree[fg.value()] != fg) {
    frag_t newfg;
    if (req_flags & CEPH_READDIR_REPLY_BITFLAGS) {
      if (fg.contains((unsigned)offset_hash)) {
	newfg = diri->dirfragtree[offset_hash];
      } else {
	// client actually wants next frag
	newfg = diri->dirfragtree[fg.value()];
      }
    } else {
      offset_str.clear();
      newfg = diri->dirfragtree[fg.value()];
    }
    dout(10) << " adjust frag " << fg << " -> " << newfg << " " << diri->dirfragtree << dendl;
    fg = newfg;
  }
  
  CDir *dir = try_open_auth_dirfrag(diri, fg, mdr);
  if (!dir) return;

  // ok!
  dout(10) << "handle_client_readdir on " << *dir << dendl;
  ceph_assert(dir->is_auth());

  // 分片未加载完整时不能把缓存末尾当成目录末尾。
  if (!dir->is_complete()) {
    if (dir->is_frozen()) {
      dout(7) << "dir is frozen " << *dir << dendl;
      // 冻结期间放掉锁和本地固定，等解冻再读。
      mds->locker->drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      dir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }
    // fetch
    dout(10) << " incomplete dir contents for readdir on " << *dir << ", fetching" << dendl;
    dir->fetch(new C_MDS_RetryRequest(mdcache, mdr), true);
    return;
  }

#ifdef MDS_VERIFY_FRAGSTAT
  dir->verify_fragstat();
#endif

  utime_t now = ceph_clock_now();
  mdr->set_mds_stamp(now);

  snapid_t snapid = mdr->snapid;
  dout(10) << "snapid " << snapid << dendl;

  SnapRealm *realm = diri->find_snaprealm();

  unsigned max = req->head.args.readdir.max_entries;
  // 零条数上限用分片现有项数替代。
  if (!max)
    max = dir->get_num_any();  // whatever, something big.
  unsigned max_bytes = req->head.args.readdir.max_bytes;
  // 未指定字节预算时预留 512 KiB 加最大扩展属性大小。
  if (!max_bytes)
    // make sure at least one item can be encoded
    max_bytes = (512 << 10) + mds->mdsmap->get_max_xattr_size();

  // start final blob
  bufferlist dirbl;
  DirStat ds;
  ds.frag = dir->get_frag();
  ds.auth = dir->get_dir_auth().first;
  if (dir->is_auth() && !forward_all_requests_to_auth)
    dir->get_dist_spec(ds.dist, mds->get_nodeid());

  // 分片路由头也占用客户端给定的字节预算。
  dir->encode_dirstat(dirbl, mdr->session->info, ds);

  // count bytes available.
  //  this isn't perfect, but we should capture the main variable/unbounded size items!
  // 扣除目录头和快照轨迹后才是各项可用的字节数。
  int front_bytes = dirbl.length() + sizeof(__u32) + sizeof(__u8)*2;
  int bytes_left = max_bytes - front_bytes;
  // 快照轨迹随回复另行发送，需从本页预算中预扣。
  bytes_left -= get_snap_trace(session, realm).length();

  // build dir contents
  bufferlist dnbl;
  __u32 numfiles = 0;
  bool start = !offset_hash && offset_str.empty();
  // skip all dns < dentry_key_t(snapid, offset_str, offset_hash)
  dentry_key_t skip_key(snapid, offset_str, offset_hash);
  // 按快照、名字及哈希组合键定位续读候选。
  auto it = start ? dir->begin() : dir->lower_bound(skip_key);
  // Whether the client may hold dentry leases here at all depends only on
  // the directory, and nothing below changes that, so ask once.
  // 同目录共享租约资格判断，每个名字仍分别签发。
  const bool dir_leasable = mds->locker->can_lease_dentries_in(diri, mdr);
  bool end = (it == dir->end());
  // 每轮跳过不可见项，达到条数或字节上限时保留续读空间。
  for (; !end && numfiles < max; end = (it == dir->end())) {
    CDentry *dn = it->second;
    ++it;

    // 正在清理的名字不能重新授予客户端缓存权益。
    if (dn->state_test(CDentry::STATE_PURGING))
      continue;

    bool dnp = dn->use_projected(client, mdr);
    CDentry::linkage_t *dnl = dnp ? dn->get_projected_linkage() : dn->get_linkage();

    // 空链接不返回，只有无引用且无投影时才能清掉缓存项。
    if (dnl->is_null()) {
      if (dn->get_num_ref() == 0 && !dn->is_projected())
	dir->remove_dentry(dn);
      continue;
    }

    // 请求快照必须落在该名字的有效闭区间内。
    if (dn->last < snapid || dn->first > snapid) {
      dout(20) << "skipping non-overlapping snap " << *dn << dendl;
      continue;
    }

    if (!start) {
      dentry_key_t offset_key(dn->last, offset_str, offset_hash);
      // 续读严格越过上次返回的键，避免重复首项。
      if (!(offset_key < dn->key()))
	continue;
    }

    CInode *in = dnl->get_inode();

    if (in && in->ino() == CEPH_INO_CEPH)
      continue;

    // remote link?
    // better for the MDS to do the work, if we think the client will stat any of these files.
    // 远程链接缺少目标时先尝试关联本地缓存。
    if (dnl->is_remote() && !in) {
      in = mdcache->get_inode(dnl->get_remote_ino());
      if (in) {
	dn->link_remote(dnl, in);
      // 已知损坏的远程绑定不能重复触发同一次打开。
      } else if (dn->state_test(CDentry::STATE_BADREMOTEINO)) {
	dout(10) << "skipping bad remote ino on " << *dn << dendl;
	continue;
      } else {
	// touch everything i _do_ have
	for (auto &p : *dir) {
	  if (!p.second->get_linkage()->is_null())
	    mdcache->lru.lru_touch(p.second);
        }

	// already issued caps and leases, reply immediately.
	// 已发放部分能力和租约时先返回当前页，后台打开远端目标。
	if (dnbl.length() > 0) {
	  // 后台打开交给空操作回调，当前页不会由它再次应答。
	  mdcache->open_remote_dentry(dn, dnp, new C_MDSInternalNoop);
	  dout(10) << " open remote dentry after caps were issued, stopping at "
		   << dnbl.length() << " < " << bytes_left << dendl;
	  break;
	}

	// 尚无结果时放锁并让远端打开回调重试整个请求。
	mds->locker->drop_locks(mdr.get());
	mdr->drop_local_auth_pins();
	// 空页等待远程目标时由完成回调负责重新调度。
	mdcache->open_remote_dentry(dn, dnp, new C_MDS_RetryRequest(mdcache, mdr));
	return;
      }
    }
    ceph_assert(in);

    // 编码前先检查名字长度字段、名字和租约的最低空间。
    if ((int)(dnbl.length() + dn->get_name().length() + sizeof(__u32) + sizeof(LeaseStat)) > bytes_left) {
      dout(10) << " ran out of room, stopping at " << dnbl.length() << " < " << bytes_left << dendl;
      break;
    }

    unsigned start_len = dnbl.length();

    // dentry
    dout(12) << "including    dn " << *dn << dendl;
    encode(dn->get_name(), dnbl);
    // 名字后紧跟有效或空租约，随后将剩余预算交给 inode 编码器。
    mds->locker->issue_client_lease(dn, in, mdr, now, dnbl, dir_leasable);

    // inode
    dout(12) << "including inode in " << *in << " snap " << snapid << dendl;
    // 传给属性编码器的预算已扣除本项名字、租约和此前所有项。
    int r = in->encode_inodestat(dnbl, mdr->session, realm, snapid, bytes_left - (int)dnbl.length());
    // 属性装不下就截去本条已写的名字和租约，不计入条数。
    if (r < 0) {
      // chop off dn->name, lease
      dout(10) << " ran out of room, stopping at " << start_len << " < " << bytes_left << dendl;
      bufferlist keep;
      keep.substr_of(dnbl, 0, start_len);
      dnbl.swap(keep);
      break;
    }
    ceph_assert(r >= 0);
    // 仅完整编码的目录项才计入返回条数。
    numfiles++;

    // touch dn
    mdcache->lru.lru_touch(dn);
  }
  __u16 flags = 0;
  // client only understand END and COMPLETE flags ?
  if (req_flags & CEPH_READDIR_REPLY_BITFLAGS) {
    flags |= CEPH_READDIR_HASH_ORDER | CEPH_READDIR_OFFSET_HASH;
  }
  // 统一封装本页数据并标明是否还有后续项。
  _finalize_readdir(mdr, diri, dir, start, end, flags, numfiles, dirbl, dnbl);
}



// ===============================================================================
// INODE UPDATES


/*
 * alternate_name on a remote dentry does not touch the inode. The
 * inode's auth may be another MDS, and journal_dirty_inode would cow
 * the primary link there.
 */
// 远程名字更新仅兑现对应目录项和目录投影。
class C_MDS_remote_dentry_update_finish : public ServerLogContext {
  // 记录实际修改备用名的远程链接，不能替换成主目录项。
  CDentry *dn;
  // 使用提交前预留的目录项版本标脏。
  version_t pv;
public:
  C_MDS_remote_dentry_update_finish(Server *s, const MDRequestRef& r,
                                    CDentry *d, version_t v) :
    ServerLogContext(s, r), dn(d), pv(v) {}
  // 日志成功后应用目录投影，再结束设置备用名的请求。
  void finish(int r) override {
    ceph_assert(r == 0);
    dn->mark_dirty(pv, mdr->ls);
    mdr->apply();
    server->respond_to_request(mdr, 0);
  }
};

/* 
 * finisher for basic inode updates
 */
// 通用 inode 更新回调负责应用投影并启动必要的后续动作。
class C_MDS_inode_update_finish : public ServerLogContext {
  // 接收本次属性投影的 inode，也是后续能力更新对象。
  CInode *in;
  // 三个开关分别控制缩短截断、写入范围同步和快照域通知。
  bool truncating_smaller, changed_ranges, adjust_realm;
public:
  C_MDS_inode_update_finish(Server *s, const MDRequestRef& r, CInode *i,
			    bool sm=false, bool cr=false, bool ar=false) :
    ServerLogContext(s, r), in(i),
    truncating_smaller(sm), changed_ranges(cr), adjust_realm(ar) { }
  // 在兑现投影前判断原先是否存在独立快照域。
  void finish(int r) override {
    ceph_assert(r == 0);

    int snap_op = (in->snaprealm ? CEPH_SNAP_OP_UPDATE : CEPH_SNAP_OP_SPLIT);

    // apply
    mdr->apply();

    MDSRank *mds = get_mds();

    // notify any clients
    // 缩短文件的元数据已生效后再通知客户端并启动对象截断。
    if (truncating_smaller && in->get_inode()->is_truncating()) {
      mds->locker->issue_truncate(in);
      // 开始后台截断并关联日志段，元数据应答无需等待全部对象清理结束。
      mds->mdcache->truncate_inode(in, mdr->ls);
    }

    // 快照域关系改变时同步副本并通知受影响客户端。
    if (adjust_realm) {
      mds->mdcache->send_snap_update(in, 0, snap_op);
      mds->mdcache->do_realm_invalidate_and_update_notify(in, snap_op);
    }

    get_mds()->balancer->hit_inode(in, META_POP_IWR);

    server->respond_to_request(mdr, 0);

    // 写入范围变化需要另行向能力持有者共享新上限。
    if (changed_ranges)
      get_mds()->locker->share_inode_max_size(in);
  }
};


// 隔离操作在普通 inode 更新完成后另行结束跟踪。
class C_MDS_quarantine_inode_update_finish : public C_MDS_inode_update_finish {
  // 跟踪器跨越日志等待，记录尚未结束的隔离工作。
  QtineMgr qtine_mgr;
  // 仅保存根号码，完成时重新查找，避免依赖旧缓存指针。
  inodeno_t qtine_root_ino;
  public:
  C_MDS_quarantine_inode_update_finish(Server *s, const MDRequestRef& r, CInode *i, QtineMgr qm, inodeno_t ino) :
    C_MDS_inode_update_finish(s, r, i), qtine_mgr(qm), qtine_root_ino(ino) { }

  void finish(int r) override {
    // 复用通用更新的应答流程后再清除隔离进行中标记。
    C_MDS_inode_update_finish::finish(r);

    auto mds = get_mds();

    dout(20) << " C_MDS_quarantine_inode_update_finish" << dendl;
    // 按号码重新查找子卷根，仍在缓存时清除进行中标记。
    if (auto *root = mds->mdcache->get_inode(qtine_root_ino); root) {
      root->clear_being_quarantined();
    }
    // caps should have been revoked by now
    // so we declare the inode as quarantined
    // 通知隔离跟踪器该项完成，并归还本次工作持有的引用。
    qtine_mgr->work_done();
    dout(20) << __PRETTY_FUNCTION__ << " PUT" << dendl;
    qtine_mgr->put();
  }
};

// 将隔离状态与父级元数据一起记入日志，使用专用完成回调。
void Server::journal_quarantine_inode(MDRequestRef const& mdr, CInode *cur, unsigned qtine_op, QtineMgr qtine_mgr)
{
  // log + wait
  std::string op_str = (qtine_op == QUARANTINE_ADD ? "add" : "del");
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, ("quarantine flag " + op_str));
  // 先更新父级统计上下文，再记录隔离对象本身。
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);

  journal_and_reply(mdr, cur, 0, le,
                    new C_MDS_quarantine_inode_update_finish(this, mdr, cur,
                                                             qtine_mgr,
                                                             mdr->qtine_root_ino));
}

// 在权威 inode 上串行修改客户端文件锁及其等待记录。
void Server::handle_client_file_setlock(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  MutationImpl::LockOpVec lov;

  // get the inode to operate on, and set up any locks needed for that
  CInode *cur = rdlock_path_pin_ref(mdr, true);
  if (!cur)
    return;

  // 元数据独占锁保护锁表，客户端请求的字节范围锁另存其中。
  lov.add_xlock(&cur->flocklock);
  /* acquire_locks will return true if it gets the locks. If it fails,
     it will redeliver this request at a later date, so drop the request.
   */
  if (!mds->locker->acquire_locks(mdr, lov)) {
    dout(10) << "handle_client_file_setlock could not get locks!" << dendl;
    return;
  }

  // copy the lock change into a ceph_filelock so we can store/apply it
  ceph_filelock set_lock;
  set_lock.start = req->head.args.filelock_change.start;
  set_lock.length = req->head.args.filelock_change.length;
  set_lock.client = req->get_orig_source().num();
  set_lock.owner = req->head.args.filelock_change.owner;
  set_lock.pid = req->head.args.filelock_change.pid;
  set_lock.type = req->head.args.filelock_change.type;
  bool will_wait = req->head.args.filelock_change.wait;

  dout(10) << "handle_client_file_setlock: " << set_lock << dendl;

  ceph_lock_state_t *lock_state = NULL;
  bool interrupt = false;

  // get the appropriate lock state
  // 中断操作与原锁类型共用状态表，但只取消等待。
  switch (req->head.args.filelock_change.rule) {
  case CEPH_LOCK_FLOCK_INTR:
    interrupt = true;
    // fall-thru
  case CEPH_LOCK_FLOCK:
    lock_state = cur->get_flock_lock_state();
    break;

  case CEPH_LOCK_FCNTL_INTR:
    interrupt = true;
    // fall-thru
  case CEPH_LOCK_FCNTL:
    lock_state = cur->get_fcntl_lock_state();
    break;

  default:
    dout(10) << "got unknown lock type " << set_lock.type
	     << ", dropping request!" << dendl;
    respond_to_request(mdr, -EOPNOTSUPP);
    return;
  }

  dout(10) << " state prior to lock change: " << *lock_state << dendl;
  if (CEPH_LOCK_UNLOCK == set_lock.type) {
    MDSContext::vec waiters;
    bool changed = false;
    // 解锁先移除对应等待记录，普通解锁还要撤掉已持范围。
    if (lock_state->is_waiting(set_lock)) {
      dout(10) << " unlock removing waiting lock " << set_lock << dendl;
      lock_state->remove_waiting(set_lock);
      changed = true;
    }
    // 中断只取消待授予请求，不能误删同一拥有者已经持有的锁。
    if (!interrupt) {
      dout(10) << " unlock attempt on " << set_lock << dendl;
      lock_state->remove_lock(set_lock);
      changed = true;
    }
    // 锁表改变才取出等待者，让它们重新检查冲突。
    if (changed)
      cur->take_waiting(CInode::WAIT_FLOCK, waiters);
    mds->queue_waiters(waiters);

    respond_to_request(mdr, 0);
  } else {
    dout(10) << " lock attempt on " << set_lock << dendl;
    bool deadlock = false;
    // 曾经等待但记录已被删除说明请求被中断，返回 EINTR。
    if (mdr->more()->flock_was_waiting &&
	!lock_state->is_waiting(set_lock)) {
      dout(10) << " was waiting for lock but not anymore, must have been canceled " << set_lock << dendl;
      respond_to_request(mdr, -EINTR);
    // 由范围锁状态表判断冲突和死锁，重试还要说明此前是否排过队。
    } else if (!lock_state->add_lock(set_lock, will_wait, mdr->more()->flock_was_waiting, &deadlock)) {
      dout(10) << " it failed on this attempt" << dendl;
      // couldn't set lock right now
      // 死锁与普通冲突分开报告，非阻塞冲突返回 EAGAIN。
      if (deadlock) {
	respond_to_request(mdr, -EDEADLK);
      } else if (!will_wait) {
	respond_to_request(mdr, -EAGAIN);
      } else {
	dout(10) << " added to waiting list" << dendl;
	ceph_assert(lock_state->is_waiting(set_lock));
	mdr->more()->flock_was_waiting = true;
	// 阻塞等待不能持有保护锁表的锁，否则解锁者无法进入。
	mds->locker->drop_locks(mdr.get());
	mdr->drop_local_auth_pins();
	mdr->mark_event("failed to add lock, waiting");
	mdr->mark_nowarn();
	// 由后续解锁事件唤醒，重入时检查等待记录是否已取消。
	cur->add_waiter(CInode::WAIT_FLOCK, new C_MDS_RetryRequest(mdcache, mdr));
      }
    } else
      respond_to_request(mdr, 0);
  }
  dout(10) << " state after lock change: " << *lock_state << dendl;
}

// 查询冲突锁只读锁表，将冲突信息编码到扩展应答。
void Server::handle_client_file_readlock(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  MutationImpl::LockOpVec lov;

  // get the inode to operate on, and set up any locks needed for that
  CInode *cur = rdlock_path_pin_ref(mdr, true);
  if (!cur)
    return;

  /* acquire_locks will return true if it gets the locks. If it fails,
     it will redeliver this request at a later date, so drop the request.
  */
  // 读锁避免查询范围时锁记录被拆分或合并。
  lov.add_rdlock(&cur->flocklock);
  if (!mds->locker->acquire_locks(mdr, lov)) {
    dout(10) << "handle_client_file_readlock could not get locks!" << dendl;
    return;
  }
  
  // copy the lock change into a ceph_filelock so we can store/apply it
  ceph_filelock checking_lock;
  checking_lock.start = req->head.args.filelock_change.start;
  checking_lock.length = req->head.args.filelock_change.length;
  checking_lock.client = req->get_orig_source().num();
  checking_lock.owner = req->head.args.filelock_change.owner;
  checking_lock.pid = req->head.args.filelock_change.pid;
  checking_lock.type = req->head.args.filelock_change.type;

  // get the appropriate lock state
  ceph_lock_state_t *lock_state = NULL;
  switch (req->head.args.filelock_change.rule) {
  case CEPH_LOCK_FLOCK:
    lock_state = cur->get_flock_lock_state();
    break;

  case CEPH_LOCK_FCNTL:
    lock_state = cur->get_fcntl_lock_state();
    break;

  default:
    dout(10) << "got unknown lock type " << checking_lock.type << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }
  // 查找冲突会改写返回锁描述，随后按协议编码给客户端。
  lock_state->look_for_lock(checking_lock);

  bufferlist lock_bl;
  encode(checking_lock, lock_bl);

  mdr->reply_extra_bl = lock_bl;
  respond_to_request(mdr, 0);
}

// 按属性掩码确定锁集合，验证后在投影版本上更新属性。
void Server::handle_client_setattr(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  MutationImpl::LockOpVec lov;
  CInode *cur = rdlock_path_pin_ref(mdr, true);
  if (!cur) return;

  if (mdr->snapid != CEPH_NOSNAP) {
    respond_to_request(mdr, -EROFS);
    return;
  }
  if (cur->ino() < MDS_INO_SYSTEM_BASE && !cur->is_base()) {
    respond_to_request(mdr, -EPERM);
    return;
  }
  __u32 mask = req->head.args.setattr.mask;
  __u32 access_mask = MAY_WRITE;

  // 旧协议不能可靠携带加密元数据，限制其修改加密对象。
  if (req->get_header().version < 6) {
    // No changes to fscrypted inodes by downrevved clients
    if (!cur->get_inode()->fscrypt_auth.empty()) {
      respond_to_request(mdr, -EPERM);
      return;
    }

    // Only allow fscrypt field changes by capable clients
    if (mask & (CEPH_SETATTR_FSCRYPT_FILE|CEPH_SETATTR_FSCRYPT_AUTH)) {
      respond_to_request(mdr, -EINVAL);
      return;
    }
  }

  // xlock inode
  // 所有权、模式及认证数据共用权限独占锁。
  if (mask & (CEPH_SETATTR_MODE|CEPH_SETATTR_UID|CEPH_SETATTR_GID|CEPH_SETATTR_BTIME|CEPH_SETATTR_KILL_SGUID|CEPH_SETATTR_FSCRYPT_AUTH|CEPH_SETATTR_KILL_SUID|CEPH_SETATTR_KILL_SGID))
    lov.add_xlock(&cur->authlock);
  // 时间和长度更新需要文件独占锁，单独变更 ctime 还涉及版本锁。
  if (mask & (CEPH_SETATTR_MTIME|CEPH_SETATTR_ATIME|CEPH_SETATTR_SIZE|CEPH_SETATTR_FSCRYPT_FILE))
    lov.add_xlock(&cur->filelock);
  // 单独更改状态时间时用版本写锁协调元数据更新。
  if (mask & CEPH_SETATTR_CTIME)
    lov.add_wrlock(&cur->versionlock);

  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 只有实际更换属主或属组才追加相应权限要求。
  if ((mask & CEPH_SETATTR_UID) && (cur->get_inode()->uid != req->head.args.setattr.uid))
    access_mask |= MAY_CHOWN;

  if ((mask & CEPH_SETATTR_GID) && (cur->get_inode()->gid != req->head.args.setattr.gid))
    access_mask |= MAY_CHGRP;

  if (!check_access(mdr, cur, access_mask))
    return;

  // trunc from bigger -> smaller?
  const auto& pip = cur->get_projected_inode();

  uint64_t old_size = std::max<uint64_t>(pip->size, req->head.args.setattr.old_size);

  // ENOSPC on growing file while full, but allow shrinks
  // 满池时阻止长度增长，仍允许缩短文件。
  if (is_full && req->head.args.setattr.size > old_size) {
    dout(20) << __func__ << ": full, responding ENOSPC to setattr with larger size" << dendl;
    respond_to_request(mdr, -ENOSPC);
    return;
  }

  bool truncating_smaller = false;
  if (mask & CEPH_SETATTR_SIZE) {
    // 限制截断携带的加密尾块数据大小。
    if (req->get_data().length() >
        sizeof(struct ceph_fscrypt_last_block_header) + fscrypt_last_block_max_size) {
      dout(10) << __func__ << ": the last block size is too large" << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    truncating_smaller = req->head.args.setattr.size < old_size ||
	(req->head.args.setattr.size == old_size && req->get_data().length());
    // 连续缩短操作必须等先前截断结束后重新核对长度。
    if (truncating_smaller && pip->is_truncating()) {
      dout(10) << " waiting for pending truncate from " << pip->truncate_from
	       << " to " << pip->truncate_size << " to complete on " << *cur << dendl;
      mds->locker->drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      cur->add_waiter(CInode::WAIT_TRUNC, new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }

    // 携带尾块时解出客户端所依据的变更序号、文件偏移和块大小。
    if (truncating_smaller && req->get_data().length()) {
      struct ceph_fscrypt_last_block_header header;
      memset(&header, 0, sizeof(header));
      auto bl = req->get_data().cbegin();
      DECODE_START(1, bl);
      decode(header.change_attr, bl);
      decode(header.file_offset, bl);
      decode(header.block_size, bl);
      DECODE_FINISH(bl);

      dout(20) << __func__ << " mdr->retry:" << mdr->retry
               << " header.change_attr: " << header.change_attr
               << " header.file_offset: " << header.file_offset
               << " header.block_size: " << header.block_size
               << dendl;

      // 尾块依据的变更序号已过期时要求客户端重试。
      if (header.change_attr != pip->change_attr) {
        dout(5) << __func__ << ": header.change_attr:" << header.change_attr
                << " != current change_attr:" << pip->change_attr
                << ", let client retry it!" << dendl;
        // flush the journal to make sure the clients will get the lasted
        // change_attr as possible for the next retry
        // 主动推动日志，便于客户端下一轮取得更新的变更序号。
        mds->mdlog->flush();
        respond_to_request(mdr, -EAGAIN);
        return;
      }
    }
  }

  bool changed_ranges = false;

  // project update
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "setattr");

  // 从现有投影继续修改，保留未被掩码选中的属性。
  auto pi = cur->project_inode(mdr);

  if (mask & CEPH_SETATTR_UID)
    pi.inode->uid = req->head.args.setattr.uid;
  if (mask & CEPH_SETATTR_GID)
    pi.inode->gid = req->head.args.setattr.gid;

  if (mask & CEPH_SETATTR_MODE)
    pi.inode->mode = (pi.inode->mode & ~07777) | (req->head.args.setattr.mode & 07777);
  // 未直接指定模式时按属主变化和清除标记处理特权位。
  else if ((mask & (CEPH_SETATTR_UID|CEPH_SETATTR_GID|CEPH_SETATTR_KILL_SGUID|
		    CEPH_SETATTR_KILL_SUID|CEPH_SETATTR_KILL_SGID)) &&
	    S_ISREG(pi.inode->mode)) {
    if (mask & (CEPH_SETATTR_UID|CEPH_SETATTR_GID|CEPH_SETATTR_KILL_SGUID) &&
	(pi.inode->mode & (S_IXUSR|S_IXGRP|S_IXOTH))) {
      pi.inode->mode &= ~(S_ISUID|S_ISGID);
    } else {
      if (mask & CEPH_SETATTR_KILL_SUID) {
        pi.inode->mode &= ~S_ISUID;
      }
      if (mask & CEPH_SETATTR_KILL_SGID) {
        pi.inode->mode &= ~S_ISGID;
      }
    }
  }

  if (mask & CEPH_SETATTR_MTIME)
    pi.inode->mtime = req->head.args.setattr.mtime;
  if (mask & CEPH_SETATTR_ATIME)
    pi.inode->atime = req->head.args.setattr.atime;
  if (mask & CEPH_SETATTR_BTIME)
    pi.inode->btime = req->head.args.setattr.btime;
  // 手工更新时间后推进时间变更序号，供客户端识别非自然时间推进。
  if (mask & (CEPH_SETATTR_ATIME | CEPH_SETATTR_MTIME | CEPH_SETATTR_BTIME))
    pi.inode->time_warp_seq++;   // maybe not a timewarp, but still a serialization point.
  if (mask & CEPH_SETATTR_SIZE) {
    // 缩短需要登记截断开始，扩展只更新逻辑大小和字节统计。
    if (truncating_smaller) {
      pi.inode->truncate(old_size, req->head.args.setattr.size, req->get_data().cbegin());
      // 把截断起点记录到日志，恢复时可继续尚未完成的对象处理。
      le->metablob.add_truncate_start(cur->ino());
    } else {
      pi.inode->size = req->head.args.setattr.size;
      pi.inode->rstat.rbytes = pi.inode->size;
    }
    pi.inode->mtime = mdr->get_op_stamp();

    // adjust client's max_size?
    // 用新长度重算客户端写入范围，变化留给完成回调发布。
    if (mds->locker->calc_new_client_ranges(cur, pi.inode->size)) {
      dout(10) << " client_ranges "  << cur->get_previous_projected_inode()->client_ranges
	       << " -> " << pi.inode->client_ranges << dendl;
      changed_ranges = true;
    }
  }

  bool allow_all = mdr->session->auth_caps.allow_all();
  // 直接写入加密字段还要求会话具有全部权限。
  if (mask & (CEPH_SETATTR_FSCRYPT_FILE|CEPH_SETATTR_FSCRYPT_AUTH) && !allow_all) {
    respond_to_request(mdr, -EACCES);
    return;
  }

  if (mask & CEPH_SETATTR_FSCRYPT_AUTH)
    pi.inode->fscrypt_auth.assign(req->fscrypt_auth.begin(), req->fscrypt_auth.end());
  if (mask & CEPH_SETATTR_FSCRYPT_FILE)
    pi.inode->fscrypt_file.assign(req->fscrypt_file.begin(), req->fscrypt_file.end());

  pi.inode->version = cur->pre_dirty();
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;

  // log + wait
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 父级统计与当前 inode 变更一同进入日志。
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);
  
  // 将长度缩短与写入范围变化分别传给日志完成回调。
  journal_and_reply(mdr, cur, 0, le, new C_MDS_inode_update_finish(this, mdr, cur,
								   truncating_smaller, changed_ranges));

  // flush immediately if there are readers/writers waiting
  // 有客户端等待读写能力时主动刷出占有文件独占锁的更新。
  if (mdr->is_xlocked(&cur->filelock) &&
      (cur->get_caps_wanted() & (CEPH_CAP_FILE_RD|CEPH_CAP_FILE_WR)))
    mds->mdlog->flush();
}

/* Takes responsibility for mdr */
// 在打开请求持有文件独占锁时把截断和能力授予合并处理。
void Server::do_open_truncate(const MDRequestRef& mdr, int cmode)
{
  CInode *in = mdr->in[0];
  client_t client = mdr->get_client();
  ceph_assert(in);

  dout(10) << "do_open_truncate " << *in << dendl;

  SnapRealm *realm = in->find_snaprealm();
  // 截断式打开仍需按打开模式处理客户端能力。
  Capability *cap = mds->locker->issue_new_caps(in, cmode, mdr, realm);

  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "open_truncate");

  // prepare
  auto pi = in->project_inode(mdr);
  pi.inode->version = in->pre_dirty();
  pi.inode->mtime = pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;

  uint64_t old_size = std::max<uint64_t>(pi.inode->size, mdr->client_request->head.args.open.old_size);
  // 原长度非零才需要启动数据截断。
  if (old_size > 0) {
    // data struct size will be uint64_t or greater if inode is
    // fscrypt/encrypted; make sure to truncate logical size
    // 加密文件截断到零时还要同步加密元数据内记录的长度。
    if (pi.inode->fscrypt_file.size() >= sizeof(uint64_t))
      *(ceph_le64 *)pi.inode->fscrypt_file.data() = 0;
    pi.inode->truncate(old_size, 0);
    le->metablob.add_truncate_start(in->ino());
  }

  bool changed_ranges = false;
  // 写打开按截断后的长度重设客户端写入范围。
  if (cap && (cmode & CEPH_FILE_MODE_WR)) {
    pi.inode->client_ranges[client].range.first = 0;
    pi.inode->client_ranges[client].range.last = pi.inode->get_layout_size_increment();
    pi.inode->client_ranges[client].follows = realm->get_newest_seq();
    changed_ranges = true;
    in->mark_clientwriteable();
    cap->mark_clientwriteable();
  }
  
  // 记录原请求号，防止重试再次把后来写入的内容截断。
  le->metablob.add_client_req(mdr->reqid, mdr->client_request->get_oldest_client_tid());

  mdcache->predirty_journal_parents(mdr, &le->metablob, in, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, in);
  
  // make sure ino gets into the journal
  le->metablob.add_opened_ino(in->ino());
  
  mdr->o_trunc = true;

  CDentry *dn = 0;
  if (mdr->client_request->get_dentry_wanted()) {
    ceph_assert(mdr->dn[0].size());
    dn = mdr->dn[0].back();
  }

  // 由通用更新回调在日志完成后发起实际截断。
  journal_and_reply(mdr, in, dn, le, new C_MDS_inode_update_finish(this, mdr, in, old_size > 0,
								   changed_ranges));
  // Although the `open` part can give an early reply, the truncation won't
  // happen until our EUpdate is persistent, to give the client a prompt
  // response we must also flush that event.
  mdlog->flush();
}


/* This function cleans up the passed mdr */
// 修改普通文件布局前检查快照、历史截断和数据池约束。
void Server::handle_client_setlayout(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  CInode *cur = rdlock_path_pin_ref(mdr, true);
  if (!cur) return;

  if (mdr->snapid != CEPH_NOSNAP) {
    respond_to_request(mdr, -EROFS);
    return;
  }
  if (!cur->is_file()) {
    respond_to_request(mdr, -EINVAL);
    return;
  }
  // 即使当前长度为零，截断序号超过一也拒绝迁移布局。
  if (cur->get_projected_inode()->size ||
      cur->get_projected_inode()->truncate_seq > 1) {
    respond_to_request(mdr, -ENOTEMPTY);
    return;
  }

  // validate layout
  file_layout_t layout = cur->get_projected_inode()->layout;
  // save existing layout for later
  const auto old_layout = layout;

  int access = MAY_WRITE;

  // 未指定的字段保持旧布局参数。
  if (req->head.args.setlayout.layout.fl_object_size > 0)
    layout.object_size = req->head.args.setlayout.layout.fl_object_size;
  if (req->head.args.setlayout.layout.fl_stripe_unit > 0)
    layout.stripe_unit = req->head.args.setlayout.layout.fl_stripe_unit;
  if (req->head.args.setlayout.layout.fl_stripe_count > 0)
    layout.stripe_count=req->head.args.setlayout.layout.fl_stripe_count;
  if (req->head.args.setlayout.layout.fl_pg_pool > 0) {
    layout.pool_id = req->head.args.setlayout.layout.fl_pg_pool;

    // make sure we have as new a map as the client
    // 指定新池时等待客户端已知的 MDSMap 版本。
    if (req->get_mdsmap_epoch() > mds->mdsmap->get_epoch()) {
      mds->wait_for_mdsmap(req->get_mdsmap_epoch(), new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }
  }

  // Don't permit layout modifications without 'p' caps
  // 布局发生实质改变才追加专用权限检查。
  if (layout != old_layout) {
    access |= MAY_SET_VXATTR;
  }

  if (!is_valid_layout(&layout)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  MutationImpl::LockOpVec lov;
  // 在文件独占锁保护下投影新布局。
  lov.add_xlock(&cur->filelock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  if (!check_access(mdr, cur, access))
    return;

  // project update
  auto pi = cur->project_inode(mdr);
  pi.inode->layout = layout;
  // add the old pool to the inode
  pi.inode->add_old_pool(old_layout.pool_id);
  pi.inode->version = cur->pre_dirty();
  // a new pool needs the backtrace, and the old pools need the new pool id
  // 更换数据池时保留旧池信息，供反向路径更新使用。
  if (layout.pool_id != old_layout.pool_id) {
    pi.inode->update_backtrace();
  }
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;
  
  // log + wait
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "setlayout");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);
  
  journal_and_reply(mdr, cur, 0, le, new C_MDS_inode_update_finish(this, mdr, cur));
}

// 合并策略独占锁、快照锁与调用方追加的锁需求。
bool Server::xlock_policylock(const MDRequestRef& mdr, CInode *in, bool want_layout, bool xlock_snaplock, MutationImpl::LockOpVec lov)
{
  // 全部锁已满足的重入可以直接使用前次确认的策略。
  if (mdr->locking_state & MutationImpl::ALL_LOCKED)
    return true;

  lov.add_xlock(&in->policylock);
  // 改动快照域时独占快照锁，只需稳定继承关系时取读锁。
  if (xlock_snaplock)
    lov.add_xlock(&in->snaplock);
  else
    lov.add_rdlock(&in->snaplock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return false;

  // 本目录已有显式布局就无需再向上寻找继承值。
  if (want_layout && in->get_projected_inode()->has_layout()) {
    mdr->dir_layout = in->get_projected_inode()->layout;
    want_layout = false;
  }
  if (CDentry *pdn = in->get_projected_parent_dn(); pdn) {
    // 继续沿父目录读稳快照和所需布局，等待时让调用者退出。
    if (!mds->locker->try_rdlock_snap_layout(pdn->get_dir()->get_inode(), mdr, 0, want_layout))
      return false;
  }

  mdr->locking_state |= MutationImpl::ALL_LOCKED;
  return true;
}

// 按号码取得权威 inode，空值也可能表示已安排查找或转发。
CInode* Server::try_get_auth_inode(const MDRequestRef& mdr, inodeno_t ino)
{
  CInode *in = mdcache->get_inode(ino);
  if (!in) {
    // A request that waited for an export to finish runs again after the
    // inode has left the cache with its subtree. Look for the rank that has
    // it now, as rdlock_path_pin_ref() does, rather than answer ESTALE.
    dout(10) << __func__ << " " << ino << " is not in cache, looking for it" << dendl;
    // 导出后本地缺失不等于对象已删除，先让其他 rank 协助定位。
    mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
    return nullptr;
  }
  // 正在清理的对象不能再接受策略修改。
  if (in->state_test(CInode::STATE_PURGING)) {
    respond_to_request(mdr, -ESTALE);
    return nullptr;
  }
  // 本端只有副本时通知客户端向当前权威端重发。
  if (!in->is_auth()) {
    mdcache->request_forward(mdr, in->authority().first);
    return nullptr;
  }

  return in;
}

// 更新目录布局策略，后续新建文件可继承该布局。
void Server::handle_client_setdirlayout(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  // can't use rdlock_path_pin_ref because we need to xlock snaplock/policylock
  // 空返回可能已安排查找、通知重发或对正在清理的对象回复 ESTALE。
  CInode *cur = try_get_auth_inode(mdr, req->get_filepath().get_ino());
  if (!cur)
    return;

  if (!cur->is_dir()) {
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  // 在策略锁下取得本目录或上级的有效布局。
  if (!xlock_policylock(mdr, cur, true))
    return;

  // validate layout
  const auto& old_pi = cur->get_projected_inode();
  file_layout_t layout;
  // 依次选择本地设置、继承结果和系统默认值。
  if (old_pi->has_layout())
    layout = old_pi->layout;
  else if (mdr->dir_layout != file_layout_t())
    layout = mdr->dir_layout;
  else
    layout = mdcache->default_file_layout;

  // Level of access required to complete
  int access = MAY_WRITE;

  const auto old_layout = layout;

  if (req->head.args.setlayout.layout.fl_object_size > 0)
    layout.object_size = req->head.args.setlayout.layout.fl_object_size;
  if (req->head.args.setlayout.layout.fl_stripe_unit > 0)
    layout.stripe_unit = req->head.args.setlayout.layout.fl_stripe_unit;
  if (req->head.args.setlayout.layout.fl_stripe_count > 0)
    layout.stripe_count=req->head.args.setlayout.layout.fl_stripe_count;
  if (req->head.args.setlayout.layout.fl_pg_pool > 0) {
    layout.pool_id = req->head.args.setlayout.layout.fl_pg_pool;
    // make sure we have as new a map as the client
    // 等待池列表追上客户端版本后重试。
    if (req->get_mdsmap_epoch() > mds->mdsmap->get_epoch()) {
      mds->wait_for_mdsmap(req->get_mdsmap_epoch(), new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }  
  }

  // 新旧布局不同才提高本次所需权限。
  if (layout != old_layout) {
    access |= MAY_SET_VXATTR;
  }
  
  if (!is_valid_layout(&layout)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  if (!check_access(mdr, cur, access))
    return;

  // 仅投影目录策略，不改写已有子文件的数据布局。
  auto pi = cur->project_inode(mdr);
  pi.inode->layout = layout;
  pi.inode->version = cur->pre_dirty();

  // log + wait
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "setlayout");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);

  mdr->no_early_reply = true;
  journal_and_reply(mdr, cur, 0, le, new C_MDS_inode_update_finish(this, mdr, cur));
}

// XATTRS
// 从 JSON 布局解析条带和池信息，并在同一 OSDMap 中核验。
int Server::parse_layout_vxattr_json(
  string name, string value, const OSDMap& osdmap, file_layout_t *layout)
{
  auto parse_pool = [&](std::string pool_name, int64_t pool_id) -> int64_t {
    // 优先解析非空池名，只有缺少名字时才检查数字编号。
    if (pool_name != "") {
      int64_t _pool_id = osdmap.lookup_pg_pool_name(pool_name);
      if (_pool_id < 0) {
	dout(10) << __func__ << ": unknown pool name:" << pool_name << dendl;
	return -EINVAL;
      }
      return _pool_id;
    } else if (pool_id >= 0) {
      const auto pools = osdmap.get_pools();
      if (pools.find(pool_id) == pools.end()) {
	dout(10) << __func__ << ": unknown pool id:" << pool_id << dendl;
	return -EINVAL;
      }
      return pool_id;
    } else {
      return -EINVAL;
    }
  };

  try {
    if (name == "layout.json") {
      JSONParser json_parser;
      if (json_parser.parse(value.c_str(), value.length()) and json_parser.is_object()) {
	std::string field;
	try {
	  field = "object_size";
	  JSONDecoder::decode_json("object_size", layout->object_size, &json_parser, true);

	  field = "stripe_unit";
	  JSONDecoder::decode_json("stripe_unit", layout->stripe_unit, &json_parser, true);

	  field = "stripe_count";
	  JSONDecoder::decode_json("stripe_count", layout->stripe_count, &json_parser, true);

	  field = "pool_namespace";
	  JSONDecoder::decode_json("pool_namespace", layout->pool_ns, &json_parser, false);

	  field = "pool_id";
	  int64_t pool_id = 0;
	  JSONDecoder::decode_json("pool_id", pool_id, &json_parser, false);

	  field = "pool_name";
	  std::string pool_name;
	  JSONDecoder::decode_json("pool_name", pool_name, &json_parser, false);

	  pool_id = parse_pool(pool_name, pool_id);
	  if (pool_id < 0) {
	    return (int)pool_id;
	  }
	  layout->pool_id = pool_id;
	} catch (JSONDecoder::err&) {
	  dout(10) << __func__ << ": json is missing a mandatory field named "
		   << field << dendl;
	  return -EINVAL;
	}
      } else {
	dout(10) << __func__ << ": bad json" << dendl;
	return -EINVAL;
      }
    } else {
      dout(10) << __func__ << ": unknown layout vxattr " << name << dendl;
      return -ENODATA; // no such attribute
    }
  } catch (boost::bad_lexical_cast const&) {
    dout(10) << __func__ << ": bad vxattr value:" << value
	     << ", unable to parse for xattr:" << name << dendl;
    return -EINVAL;
  }
  return 0;
}

// parse old style layout string
// 字符串布局既可给出整组键值，也可只改一个子字段。
int Server::parse_layout_vxattr_string(
  string name, string value, const OSDMap& osdmap, file_layout_t *layout)
{
  try {
    if (name == "layout") {
      string::iterator begin = value.begin();
      string::iterator end = value.end();
      keys_and_values<string::iterator> p;    // create instance of parser
      std::map<string, string> m;             // map to receive results
      if (!qi::parse(begin, end, p, m)) {     // returns true if successful
	return -EINVAL;
      }
      string left(begin, end);
      dout(10) << __func__ << ": parsed " << m << " left '" << left << "'" << dendl;
      // 拒绝未被解析的尾部，避免只应用合法前缀。
      if (begin != end)
	return -EINVAL;
      // 把组合布局拆成单字段逐次解析，任一失败即放弃本轮更新。
      for (map<string,string>::iterator q = m.begin(); q != m.end(); ++q) {
        // Skip validation on each attr, we do it once at the end (avoid
        // rejecting intermediate states if the overall result is ok)
	int r = parse_layout_vxattr_string(string("layout.") + q->first, q->second,
					   osdmap, layout);
	if (r < 0)
	  return r;
      }
    } else if (name == "layout.object_size") {
      layout->object_size = boost::lexical_cast<unsigned>(value);
    } else if (name == "layout.stripe_unit") {
      layout->stripe_unit = boost::lexical_cast<unsigned>(value);
    } else if (name == "layout.stripe_count") {
      layout->stripe_count = boost::lexical_cast<unsigned>(value);
    } else if (name == "layout.pool") {
      try {
	layout->pool_id = boost::lexical_cast<unsigned>(value);
      } catch (boost::bad_lexical_cast const&) {
	int64_t pool = osdmap.lookup_pg_pool_name(value);
	// 未找到池时保留 ENOENT，让上层判断是否需要更新映射。
	if (pool < 0) {
	  dout(10) << __func__ << ": unknown pool " << value << dendl;
	  return -ENOENT;
	}
	layout->pool_id = pool;
      }
    } else if (name == "layout.pool_id") {
      layout->pool_id = boost::lexical_cast<int64_t>(value);
    } else if (name == "layout.pool_name") {
      layout->pool_id = osdmap.lookup_pg_pool_name(value);
      if (layout->pool_id < 0) {
	dout(10) << __func__ << ": unknown pool " << value << dendl;
	return -EINVAL;
      }
    } else if (name == "layout.pool_namespace") {
      layout->pool_ns = value;
    } else {
      dout(10) << __func__ << ": unknown layout vxattr " << name << dendl;
      return -ENODATA; // no such attribute
    }
  } catch (boost::bad_lexical_cast const&) {
    dout(10) << __func__ << ": bad vxattr value, unable to parse int for "
	     << name << dendl;
    return -EINVAL;
  }
  return 0;
}

// 按属性名选择解析器，成功后统一验证最终布局。
int Server::parse_layout_vxattr(string name, string value, const OSDMap& osdmap,
				file_layout_t *layout, bool validate)
{
  dout(20) << __func__ << ": name:" << name << " value:'" << value << "'" << dendl;

  int r;
  // 只有 JSON 专用名称进入对象解析，其他字段沿用文本解析。
  if (name == "layout.json") {
    r = parse_layout_vxattr_json(name, value, osdmap, layout);
  } else {
    r = parse_layout_vxattr_string(name, value, osdmap, layout);
  }
  if (r < 0) {
    return r;
  }
  
  // 当前实现总会检查布局有效性，未按 validate 参数跳过。
  if (!is_valid_layout(layout)) {
     return -EINVAL;
  }
  
  return 0;
}

// 将整组或单字段配额转换到同一份配额结构。
int Server::parse_quota_vxattr(string name, string value, quota_info_t *quota)
{
  dout(20) << "parse_quota_vxattr name " << name << " value '" << value << "'" << dendl;
  try {
    if (name == "quota") {
      string::iterator begin = value.begin();
      string::iterator end = value.end();
      // 空配额整值保持原限制不变，供请求建立配额域的路径使用。
      if (begin == end) {
	// keep quota unchanged. (for create_quota_realm())
	return 0;
      }
      keys_and_values<string::iterator> p;    // create instance of parser
      std::map<string, string> m;             // map to receive results
      if (!qi::parse(begin, end, p, m)) {     // returns true if successful
        return -EINVAL;
      }
      string left(begin, end);
      dout(10) << " parsed " << m << " left '" << left << "'" << dendl;
      if (begin != end)
        return -EINVAL;
      for (map<string,string>::iterator q = m.begin(); q != m.end(); ++q) {
        int r = parse_quota_vxattr(string("quota.") + q->first, q->second, quota);
        if (r < 0)
          return r;
      }
    // 字节上限使用容量解析，文件数量则要求非负整数。
    } else if (name == "quota.max_bytes") {
      string cast_err;
      int64_t q = strict_iec_cast<int64_t>(value, &cast_err);
      if(!cast_err.empty()) {
        dout(10) << __func__ << ":  failed to parse quota.max_bytes: "
        << cast_err << dendl;
        return -EINVAL;
      }
      quota->max_bytes = q;
    } else if (name == "quota.max_files") {
      int64_t q = boost::lexical_cast<int64_t>(value);
      // 文件数量不接受负值，避免转成无符号的大配额。
      if (q < 0)
        return -EINVAL;
      quota->max_files = q;
    } else {
      dout(10) << " unknown quota vxattr " << name << dendl;
      return -EINVAL;
    }
  } catch (boost::bad_lexical_cast const&) {
    dout(10) << "bad vxattr value, unable to parse int for " << name << dendl;
    return -EINVAL;
  }

  if (!quota->is_valid()) {
    dout(10) << "bad quota" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 通过发往权威端的空配额属性请求触发配额域创建。
void Server::create_quota_realm(CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;

  auto req = make_message<MClientRequest>(CEPH_MDS_OP_SETXATTR);
  req->set_filepath(filepath(in->ino()));
  req->set_string2("ceph.quota");
  // empty vxattr value
  req->set_tid(mds->issue_tid());

  // 由权威端执行空配额更新，本地不直接修改域。
  mds->send_message_mds(req, in->authority().first);
}

/*
 * Verify that the file layout attribute carried by client
 * is well-formatted.
 * Return 0 on success, otherwise this function takes
 * responsibility for the passed mdr.
 */
// 解析布局并决定缺池是最终错误还是映射滞后。
int Server::check_layout_vxattr(const MDRequestRef& mdr,
                                string name,
                                string value,
                                file_layout_t *layout)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  bool is_rmxattr = (req->get_op() == CEPH_MDS_OP_RMXATTR);
  epoch_t epoch;
  int r;

  // 在同一份映射中查池并保存版本，供失败后比较。
  mds->objecter->with_osdmap([&](const OSDMap& osdmap) {
      r = parse_layout_vxattr(name, value, osdmap, layout);
      epoch = osdmap.get_epoch();
    });

  if (r == -ENOENT) {
    if (is_rmxattr) {
      r = -EINVAL;

      respond_to_request(mdr, r);
      return r;
    }
    // we don't have the specified pool, make sure our map
    // is newer than or as new as the client.
    epoch_t req_epoch = req->get_osdmap_epoch();

    // 客户端版本较新时等待指定版本，回调重新分派请求。
    if (req_epoch > epoch) {

      // well, our map is older. consult mds.
      auto fin = new C_IO_Wrapper(mds, new C_MDS_RetryRequest(mdcache, mdr));

      mds->objecter->wait_for_map(req_epoch, lambdafy(fin));
      return r;
    // 老客户端没有版本号，只允许主动等待最新映射一次。
    } else if (req_epoch == 0 && !mdr->waited_for_osdmap) {

      // For compatibility with client w/ old code, we still need get the
      // latest map. One day if COMPACT_VERSION of MClientRequest >=3,
      // we can remove those code.
      // 等待前标记已尝试更新，防止池确实不存在时无限重试。
      mdr->waited_for_osdmap = true;
      mds->objecter->wait_for_latest_osdmap(
	[c = new C_IO_Wrapper(mds, new C_MDS_RetryRequest(mdcache, mdr))]
	(boost::system::error_code ec) {
	  c->complete(ceph::from_error_code(ec));
	});
      return r;
    }
  }

  if (r < 0) {

    // 已排除映射落后后把未知池转换成无效参数。
    if (r == -ENOENT)
      r = -EINVAL;

    respond_to_request(mdr, r);
    return r;
  }

  // all is well
  return 0;
}

// 虚拟属性按具体策略修改 inode 或目录项，各分支自行确定锁范围。
void Server::handle_client_setvxattr(const MDRequestRef& mdr, CInode *cur)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  bool is_rmxattr = (req->get_op() == CEPH_MDS_OP_RMXATTR);
  MutationImpl::LockOpVec lov;
  auto name = std::string(req->get_string2());
  bufferlist bl = req->get_data();
  string value (bl.c_str(), bl.length());

  dout(10) << "handle_client_setvxattr " << name
           << " val " << value.length()
           << " bytes on " << *cur
           << dendl;

  CDentry *dn = 0;
  CInode::mempool_inode *pip = nullptr;
  string rest;

  // 修改这些系统策略需专门的虚拟属性权限。
  if (!check_access(mdr, cur, MAY_SET_VXATTR)) {
    return;
  }

  bool adjust_realm = false;
  if (name.compare(0, 15, "ceph.dir.layout") == 0) {
    if (!cur->is_dir()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    // 目录布局先稳定继承策略，再锁住认证字段检查加密状态。
    if (!xlock_policylock(mdr, cur, true))
      return;

    /* We need 'As' caps for the fscrypt context */
    // 加密上下文由权限锁保护，布局策略锁本身不能稳定该字段。
    lov.add_xlock(&cur->authlock);
    if (!mds->locker->acquire_locks(mdr, lov)) {
      return;
    }

    /* encrypted directories can't have their layout changed */
    if (!cur->get_inode()->fscrypt_auth.empty()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    file_layout_t layout;
    // 修改单个布局字段前先找出其余字段的继承基础。
    if (cur->get_projected_inode()->has_layout())
      layout = cur->get_projected_inode()->layout;
    else if (mdr->dir_layout != file_layout_t())
      layout = mdr->dir_layout;
    else
      layout = mdcache->default_file_layout;

    if (is_rmxattr && name == "ceph.dir.layout") {
      lov.add_xlock(&cur->policylock);
      if (!mds->locker->acquire_locks(mdr, lov)) {
        return;
      }
      // 删除不存在的显式布局按成功处理。
      if (!cur->get_projected_inode()->has_layout()) {
        respond_to_request(mdr, 0);
        return;
      }
      auto pi = cur->project_inode(mdr);

      // 根目录恢复默认布局，其他目录清除覆盖后重新继承。
      if (cur->is_root()) {
	  pi.inode->layout = mdcache->default_file_layout;
      } else {
	pi.inode->clear_layout();
	pi.inode->version = cur->pre_dirty();
      }
      pip = pi.inode.get();
    } else {
      rest = name.substr(name.find("layout"));
      // 解析失败可能已挂起等待池映射，调用者不重复回复。
      if (check_layout_vxattr(mdr, rest, value, &layout) < 0)
	return;

      auto pi = cur->project_inode(mdr);
      pi.inode->layout = layout;
      pip = pi.inode.get();
    }

    mdr->no_early_reply = true;
  // 文件布局还要排除有数据或有截断历史的目标。
  } else if (name.compare(0, 16, "ceph.file.layout") == 0) {
    if (!cur->is_file()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }
    if (!cur->get_projected_inode()->has_layout()) {
      respond_to_request(mdr, 0);
      return;
    }
    // 已有数据或经历过截断的文件不能直接改条带映射。
    if (cur->get_projected_inode()->size ||
        cur->get_projected_inode()->truncate_seq > 1) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }
    file_layout_t layout = cur->get_projected_inode()->layout;
    rest = name.substr(name.find("layout"));
    if (check_layout_vxattr(mdr, rest, value, &layout) < 0)
      return;

    // 独占文件状态后再次依据加密信息判断能否改布局。
    lov.add_xlock(&cur->filelock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    /* encrypted files can't have their layout changed */
    if (!cur->get_inode()->fscrypt_auth.empty()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    auto pi = cur->project_inode(mdr);
    int64_t old_pool = pi.inode->layout.pool_id;
    pi.inode->add_old_pool(old_pool);
    pi.inode->layout = layout;
    pip = pi.inode.get();
  } else if (name.compare(0, 10, "ceph.quota") == 0) { 
    if (!cur->is_dir()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    quota_info_t quota = cur->get_projected_inode()->quota;
    // 清除未启用的配额无需产生新日志。
    if (is_rmxattr) {
      if (!quota.is_enabled()) {
        respond_to_request(mdr, 0);
        return;
      }
      value = "0";
    }

    rest = name.substr(name.find("quota"));
    int r = parse_quota_vxattr(rest, value, &quota);
    if (r < 0) {
      respond_to_request(mdr, r);
      return;
    }

    // 第一次启用配额可能需要创建快照域，因而要独占快照锁。
    if (quota.is_enabled() && !cur->get_projected_srnode())
      adjust_realm = true;

    if (!xlock_policylock(mdr, cur, false, adjust_realm))
      return;

    // 取锁后复核配额，避免重复记入相同设置。
    if (cur->get_projected_inode()->quota == quota) {
      respond_to_request(mdr, 0);
      return;
    }

    // 配额与新建域节点按同一份 inode 投影提交。
    auto pi = cur->project_inode(mdr, false, adjust_realm);
    pi.inode->quota = quota;

    if (adjust_realm)
      pi.snapnode->created = pi.snapnode->seq = cur->find_snaprealm()->get_newest_seq();

    // 禁止配额修改提前应答，使发起者等待日志结果。
    mdr->no_early_reply = true;
    pip = pi.inode.get();

    client_t exclude_ct = mdr->get_client();
    // 向其他客户端广播投影中的新配额，排除本次发起者。
    mdcache->broadcast_quota_to_client(cur, exclude_ct, true);
  } else if (name == "ceph.quiesce.block"sv) {
    std::string errstr;
    bool val = strict_strtob(value, &errstr);
    if (!errstr.empty()) {
      dout(10) << "bad vxattr value, unable to parse bool for " << name << ": " << errstr << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    /* Verify it's not already marked with lighter weight
     * rdlock.
     */
    // 先读策略判断是否已有目标值，避免无变化时获取独占锁。
    if (!mdr->more()->rdonly_checks) {
      lov.add_rdlock(&cur->policylock);
      if (!mds->locker->acquire_locks(mdr, lov))
        return;

      bool is_blocked = cur->get_projected_inode()->get_quiesce_block();
      if (is_blocked == val) {
        dout(20) << "already F_QUIESCE_BLOCK set" << dendl;
        respond_to_request(mdr, 0);
        return;
      }

      mdr->more()->rdonly_checks = true;
      dout(20) << "dropping rdlocks" << dendl;
      // 放掉读锁再按统一顺序申请独占锁，期间值可能变化。
      mds->locker->drop_locks(mdr.get());
    }

    // 从快速检查转入真正修改时同时独占策略和快照关系。
    if (!xlock_policylock(mdr, cur, false, true))
      return;

    /* repeat rdonly checks in case changed between rdlock -> xlock */
    bool is_blocked = cur->get_projected_inode()->get_quiesce_block();
    // 以独占锁下重新读取的结果决定是否投影。
    if (is_blocked == val) {
      dout(20) << "already F_QUIESCE_BLOCK set" << dendl;
      respond_to_request(mdr, 0);
      return;
    }

    auto pi = cur->project_inode(mdr);
    pi.inode->set_quiesce_block(val);
    dout(20) << (val ? "setting" : "unsetting") << " F_QUIESCE_BLOCK on ino: " << cur->ino() << dendl;

    mdr->no_early_reply = true;
    pip = pi.inode.get();
  } else if (name == "ceph.dir.subvolume"sv) {
    if (!cur->is_dir()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    bool val;
    try {
      if (is_rmxattr) {
        const auto srnode = cur->get_projected_srnode();
	if (srnode && !srnode->is_subvolume()) {
	  respond_to_request(mdr, 0);
	  return;
	}
        value = "0";
      }
      std::string errstr;
      val = strict_strtob(value, &errstr);
      if (!errstr.empty()) {
        dout(10) << "bad vxattr value, unable to parse bool for " << name << ": " << errstr << dendl;
        respond_to_request(mdr, -EINVAL);
        return;
      }
    } catch (boost::bad_lexical_cast const&) {
      dout(10) << "bad vxattr value, unable to parse bool for " << name << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    /* Verify it's not already a subvolume with lighter weight
     * rdlock.
     */
    // 子卷标志保存在快照域中，先读锁判断是否需要变更。
    if (!mdr->more()->rdonly_checks) {
      lov.add_rdlock(&cur->snaplock);
      if (!mds->locker->acquire_locks(mdr, lov))
        return;

      const auto srnode = cur->get_projected_srnode();
      // 已有子卷状态符合要求就直接返回，无需升级锁。
      if (val == (srnode && srnode->is_subvolume())) {
        dout(20) << "already marked subvolume" << dendl;
        respond_to_request(mdr, 0);
        return;
      }

      mdr->more()->rdonly_checks = true;
      dout(20) << "dropping rdlocks" << dendl;
      mds->locker->drop_locks(mdr.get());
    }

    // 释放读锁后重新申请策略和快照独占锁，随后重新确认域状态。
    if (!xlock_policylock(mdr, cur, false, true))
      return;

    /* repeat rdonly checks in case changed between rdlock -> xlock */
    SnapRealm *realm = cur->find_snaprealm();
    if (val) {
      inodeno_t subvol_ino = realm->get_subvolume_ino();
      // can't create subvolume inside another subvolume
      // 已处于其他子卷内时拒绝建立嵌套子卷。
      if (subvol_ino && subvol_ino != cur->ino()) {
	dout(20) << "subvol ino changed between rdlock release and xlock "
		 << "policylock; subvol_ino: " << subvol_ino << ", "
		 << "cur->ino: " << cur->ino()
		 << dendl;
	respond_to_request(mdr, -EINVAL);
	return;
      }
    }

    const auto srnode = cur->get_projected_srnode();
    if (val == (srnode && srnode->is_subvolume())) {
      respond_to_request(mdr, 0);
      return;
    }

    // 修改子卷标志必须投影快照域节点。
    auto pi = cur->project_inode(mdr, false, true);
    // 以前没有独立节点时先初始化快照域的起始版本。
    if (!srnode)
      pi.snapnode->created = pi.snapnode->seq = realm->get_newest_seq();
    if (val) {
      dout(20) << "marking subvolume for ino: " << cur->ino() << dendl;
      pi.snapnode->mark_subvolume();
    } else {
      dout(20) << "clearing subvolume for ino: " << cur->ino() << dendl;
      pi.snapnode->clear_subvolume();
    }

    mdr->no_early_reply = true;
    pip = pi.inode.get();
    adjust_realm = true;
  } else if (name == "ceph.dir.subvolume.snaps.visible"sv) {
    if (!cur->is_dir()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    bool val = true;
    try {
      std::string errstr;
      val = strict_strtob(value, &errstr);
      if (!errstr.empty()) {
        dout(10) << "bad vxattr value, unable to parse bool for " << name
                 << ": " << errstr << dendl;
        respond_to_request(mdr, -EINVAL);
        return;
      }
    } catch (boost::bad_lexical_cast const& e) {
      dout(10) << "bad vxattr value, unable to parse bool for " << name
               << ": " << e.what() << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    // perform few checks with lightweight rdlock
    // 快照目录可见性也先用读锁处理无需变更的情况。
    if (!mdr->more()->rdonly_checks) {
      lov.add_rdlock(&cur->snaplock);
      if (!mds->locker->acquire_locks(mdr, lov)) {
        dout(20) << "handle_client_getvxattr could not acquire rdlock on "
                 << *cur << dendl;
        return;
      }

      const auto srnode = cur->get_projected_srnode();
      if (!srnode) {
        dout(10) << "no-op since no snaprealm node found for "
                 << req->get_filepath() << dendl;
        respond_to_request(mdr, 0);
        return; 
      }
      // check if visibility already matches the desired value
      // 目标可见性已生效时不产生多余变更。
      if (val == srnode->is_snapdir_visible()) {
        dout(20) << "snapdir visibility for " << req->get_filepath()
                 << " is already set to " << std::boolalpha << val << dendl;
        respond_to_request(mdr, 0);
        return;
      }
      
      mdr->more()->rdonly_checks = true;
      dout(20) << "dropping rdlock on " << *cur << dendl;
      mds->locker->drop_locks(mdr.get());
    }

    if (!xlock_policylock(mdr, cur, false, true)) {
      return;
    }

    /* Repeat rdlocks checks to see if anything changed b/w rdlock release and
    *  xlock policylock acquisition
    */ 
    {
      const auto srnode = cur->get_projected_srnode();
      // 换成独占锁后重查域节点，避免使用等待前的指针。
      if (!srnode) {
        dout(10) << "no-op since no snaprealm node found for "
                 << req->get_filepath() << dendl;
        respond_to_request(mdr, 0);
        return; 
      }

      if (val == srnode->is_snapdir_visible()) {
        dout(20) << "snapdir visibility for " << req->get_filepath()
                 << " is already set to " << std::boolalpha << val << dendl;
        respond_to_request(mdr, 0);
        return;
      }
    }

    adjust_realm = true;
    auto pi = cur->project_inode(mdr, false, adjust_realm);
    dout(20) << "setting snapdir visibility to " << std::boolalpha
               << val << " for " << req->get_filepath() << dendl;
    // 分别设置或清除快照目录可见标志。
    if (val) {
      pi.snapnode->set_snapdir_visibility();
    } else {
      pi.snapnode->unset_snapdir_visibility();
    }
    pi.snapnode->last_modified = mdr->get_op_stamp();
    pi.snapnode->change_attr++;

    mdr->no_early_reply = true;
    pip = pi.inode.get();
  // 固定导出目标只适用于非根目录。
  } else if (name == "ceph.dir.pin"sv) {
    if (!cur->is_dir() || cur->is_root()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    mds_rank_t rank;
    try {
      if (is_rmxattr) {
	if (cur->get_projected_inode()->export_pin == -1) {
          respond_to_request(mdr, 0);
          return;
	}
        value = "-1";
      }
      rank = boost::lexical_cast<mds_rank_t>(value);
      // 负值解除固定，超出 rank 编号范围则返回定义域错误。
      if (rank < 0) rank = MDS_RANK_NONE;
      else if (rank >= MAX_MDS) {
        respond_to_request(mdr, -EDOM);
        return;
      }
    } catch (boost::bad_lexical_cast const&) {
      dout(10) << "bad vxattr value, unable to parse int for " << name << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    // 合法的固定目标仍需在策略独占锁下更新。
    if (!xlock_policylock(mdr, cur))
      return;

    auto pi = cur->project_inode(mdr);
    cur->set_export_pin(rank);
    pip = pi.inode.get();
  } else if (name == "ceph.dir.pin.random"sv) {
    if (!cur->is_dir() || cur->is_root()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    double val;
    try {
      if (is_rmxattr) {
	if (cur->get_projected_inode()->export_ephemeral_random_pin == 0.0) {
	  respond_to_request(mdr, 0);
          return;
	}
        value = "0";
      }
      val = boost::lexical_cast<double>(value);
    } catch (boost::bad_lexical_cast const&) {
      dout(10) << "bad vxattr value, unable to parse float for " << name << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    // 随机导出概率既要在零到一之间，也不能超过缓存配置上限。
    if (val < 0.0 || 1.0 < val) {
      respond_to_request(mdr, -EDOM);
      return;
    // 通过概率范围检查后，还要遵守本端配置的随机分布上限。
    } else if (mdcache->export_ephemeral_random_max < val) {
      dout(10) << "value " << val << " for " << name << " exceeds "
	       << "mds_export_ephemeral_random_max ("
	       << mdcache->export_ephemeral_random_max << ")" << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    if (!xlock_policylock(mdr, cur))
      return;

    auto pi = cur->project_inode(mdr);
    cur->setxattr_ephemeral_rand(val);
    pip = pi.inode.get();
  } else if (name == "ceph.dir.pin.distributed"sv) {
    if (!cur->is_dir() || cur->is_root()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    bool val;
    try {
      if (is_rmxattr) {
	if (cur->get_projected_inode()->get_ephemeral_distributed_pin() == 0) {
          respond_to_request(mdr, 0);
          return;
	}
        value = "0";
      }
      std::string errstr;
      val = strict_strtob(value, &errstr);
      if (!errstr.empty()) {
        dout(10) << "bad vxattr value, unable to parse bool for " << name << ": " << errstr << dendl;
        respond_to_request(mdr, -EINVAL);
        return;
      }
    } catch (boost::bad_lexical_cast const&) {
      dout(10) << "bad vxattr value, unable to parse bool for " << name << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    // 分布式导出标志通过目录策略锁串行更新。
    if (!xlock_policylock(mdr, cur))
      return;

    auto pi = cur->project_inode(mdr);
    cur->setxattr_ephemeral_dist(val);
    pip = pi.inode.get();
  } else if (name == "ceph.dir.charmap"sv) {
    // inheritance / InodeStat
    if (!cur->is_dir() || cur->is_root()) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    dout(25) << "not root, is dir" << dendl;

    MutationImpl::LockOpVec lov;
    // 用文件读锁稳定目录内容，策略锁保护字符映射变更。
    lov.add_rdlock(&cur->filelock);   // to verify it's empty
    if (!xlock_policylock(mdr, cur, false, false, std::move(lov)))
      return;

    // 已有名字或快照时改变映射可能改变历史查找结果。
    if (_dir_is_nonempty(mdr, cur) || _dir_has_snaps(mdr, cur)) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }

    // 整体字符映射可以移除，具体规则由各子属性单独设置。
    if (is_rmxattr) {
      if (!cur->get_projected_inode()->has_charmap()) {
        respond_to_request(mdr, 0);
        return;
      }
      auto pi = cur->project_inode(mdr);
      pip = pi.inode.get();
      dout(20) << "deleting charmap metadata" << dendl;
      pip->del_charmap();
    } else {
      respond_to_request(mdr, -EINVAL);
      return;
    }
  } else if (name == "ceph.dir.casesensitive"sv) {
    if (is_rmxattr) {
      value = "1";
    }

    MutationImpl::LockOpVec lov;
    // 大小写规则变动前同样要求目录为空且没有快照。
    lov.add_rdlock(&cur->filelock);   // to verify it's empty
    if (!xlock_policylock(mdr, cur, false, false, std::move(lov)))
      return;

    if (_dir_is_nonempty(mdr, cur) || _dir_has_snaps(mdr, cur)) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }

    std::string errstr;
    bool val = strict_strtob(value, &errstr);
    if (!errstr.empty()) {
      dout(10) << "bad vxattr value, unable to parse bool for " << name << ": " << errstr << dendl;
      respond_to_request(mdr, -EINVAL);
      return;
    }

    auto pi = cur->project_inode(mdr);
    pip = pi.inode.get();
    auto& c = pip->set_charmap();
    if (val) {
      c.mark_casesensitive();
      dout(20) << "marking case sensitive: " << c << dendl;
    } else  {
      c.mark_caseinsensitive();
      dout(20) << "marking case insensitive: " << c << dendl;
    }
  } else if (name == "ceph.dir.normalization"sv) {
    if (is_rmxattr) {
      value = "";
    }

    MutationImpl::LockOpVec lov;
    // 更改规范化规则时不能让新名字插入空目录检查与更新之间。
    lov.add_rdlock(&cur->filelock);   // to verify it's empty
    if (!xlock_policylock(mdr, cur, false, false, std::move(lov)))
      return;

    if (_dir_is_nonempty(mdr, cur) || _dir_has_snaps(mdr, cur)) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }

    auto pi = cur->project_inode(mdr);
    pip = pi.inode.get();
    auto& c = pip->set_charmap();
    if (value.size() > 0) {
      c.set_normalization(value);
    } else {
      c.set_normalization(c.get_default_normalization());
    }
    dout(20) << "set normalization: " << c << dendl;
  } else if (name == "ceph.dir.encoding"sv) {
    if (is_rmxattr) {
      value = "";
    }

    MutationImpl::LockOpVec lov;
    // 编码策略也需在内容稳定时检查历史名字。
    lov.add_rdlock(&cur->filelock);   // to verify it's empty
    if (!xlock_policylock(mdr, cur, false, false, std::move(lov)))
      return;

    if (_dir_is_nonempty(mdr, cur) || _dir_has_snaps(mdr, cur)) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }

    auto pi = cur->project_inode(mdr);
    pip = pi.inode.get();
    auto& c = pip->set_charmap();
    if (value.size() > 0) {
      c.set_encoding(value);
    } else {
      c.set_encoding(c.get_default_encoding());
    }
    dout(20) << "set encoding: " << c << dendl;
  } else if (name == "ceph.alternate_name"sv) {
    // 空字符串不能作为新的备用名。
    if (value == ""sv) {
      respond_to_request(mdr, -EINVAL);
      return;
    }
    // 备用名附着在具体目录项上，优先使用请求解析出的名字。
    if (!mdr->dn[0].empty()) {
      dn = mdr->dn[0].back();
    } else {
      dn = cur->get_projected_parent_dn();
    }

    // 没有对应名字时不能把备用名直接写到 inode 上。
    if (!dn) {
      respond_to_request(mdr, -EINVAL);
      return;
    }

    if (value.size() > alternate_name_max) {
      dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
      respond_to_request(mdr, -ENAMETOOLONG);
      return;
    }

    // 同值设置可以重试，已有不同备用名时不允许替换。
    if (dn->get_alternate_name() == value) {
      // name is already set with same value, this is a noop.
      respond_to_request(mdr, 0);
      return;
    }

    if (dn->get_alternate_name().size()) {
      respond_to_request(mdr, -EPERM);
      return;
    }

    // 远程硬链接只修改被点名的目录项，避免改到目标的主链接。
    if (dn->get_projected_linkage()->is_remote()) {
      // The named link is not the inode's primary. Journal this dentry
      // only; cowing the primary would target a different link.
      mdr->ls = mdlog->get_current_segment();
      EUpdate *le = new EUpdate(mdlog, "set vxattr alternate_name");
      le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());

      CDir *dir = dn->get_dir();
      auto pf = dir->project_fnode(mdr);
      // 先为快照保留旧目录项，再更新备用名及分片版本。
      mdcache->journal_cow_dentry(mdr.get(), &le->metablob, dn);
      dn->set_alternate_name(value);
      version_t pv = dn->pre_dirty();
      pf->version = pv;
      // 补入目录上下文和远程目录项，重放才能定位被修改的那条链接。
      le->metablob.add_dir_context(dir);
      le->metablob.add_dir(dir, true);
      le->metablob.add_remote_dentry(dn, true);

      // 使用目录项专用回调，跳过下方主 inode 更新路径。
      journal_and_reply(mdr, cur, dn, le,
                        new C_MDS_remote_dentry_update_finish(this, mdr, dn, pv));
      return;
    }

    auto pi = cur->project_inode(mdr);
    pip = pi.inode.get();
  } else {
    dout(10) << " unknown vxattr " << name << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  pip->change_attr++;
  pip->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pip->rstat.rctime)
    pip->rstat.rctime = mdr->get_op_stamp();
  pip->version = cur->pre_dirty();
  if (cur->is_file())
    pip->update_backtrace();

  // log + wait
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "set vxattr layout");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());

  CDir *dn_dir = 0;
  if (dn)
    dn_dir = dn->get_dir();

  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, dn_dir, PREDIRTY_PRIMARY);
  // 主链接改备用名也要在写入前保留历史绑定。
  if (dn && name == "ceph.alternate_name"sv) {
    mdcache->journal_cow_dentry(mdr.get(), &le->metablob, dn);
    dn->set_alternate_name(value);
  }
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);
  // 完成回调根据是否调整过快照域决定要不要发更新通知。
  auto* c = new C_MDS_inode_update_finish(this, mdr, cur, false, false, adjust_realm);
  // 将属性投影及必要的快照域通知交给日志完成路径。
  journal_and_reply(mdr, cur, dn, le, c);
  return;
}

// 按外部属性名组合校验、设置和删除三个操作。
const Server::XattrHandler Server::xattr_handlers[] = {
  {
    xattr_name: Server::DEFAULT_HANDLER,
    description: "default xattr handler",
    validate:  &Server::default_xattr_validate,
    setxattr: &Server::default_setxattr_handler,
    removexattr: &Server::default_removexattr_handler,
  },
  {
    xattr_name: "ceph.mirror.info",
    description: "mirror info xattr handler",
    validate: &Server::mirror_info_xattr_validate,
    setxattr: &Server::mirror_info_setxattr_handler,
    removexattr: &Server::mirror_info_removexattr_handler
  },
  {
    xattr_name: "ceph.dir.bal.mask",
    description: "balancer mask xattr handler",
    validate: &Server::bal_rank_mask_xattr_validate,
    setxattr: &Server::bal_rank_mask_setxattr_handler,
    removexattr: &Server::default_removexattr_handler
  },
};

// 优先匹配专用处理器，未命中时使用表中的默认项。
const Server::XattrHandler* Server::get_xattr_or_default_handler(std::string_view xattr_name) {
  const XattrHandler *default_xattr_handler = nullptr;

  for (auto &handler : xattr_handlers) {
    // 先记住默认项再继续扫描，避免覆盖后续的精确匹配。
    if (handler.xattr_name == Server::DEFAULT_HANDLER) {
      ceph_assert(default_xattr_handler == nullptr);
      default_xattr_handler = &handler;
    }
    if (handler.xattr_name == xattr_name) {
      dout(20) << "handler=" << handler.description << dendl;
      return &handler;
    }
  }

  ceph_assert(default_xattr_handler != nullptr);
  dout(20) << "handler=" << default_xattr_handler->description << dendl;
  return default_xattr_handler;
}

// 根据操作码和创建、替换、删除标志检查属性存在性。
int Server::xattr_validate(CInode *cur, const InodeStoreBase::xattr_map_const_ptr xattrs,
                           const std::string &xattr_name, int op, int flags) {
  if (op == CEPH_MDS_OP_SETXATTR) {
    if (xattrs) {
      // 仅创建模式遇到同名属性时返回已存在。
      if ((flags & CEPH_XATTR_CREATE) && xattrs->count(mempool::mds_co::string(xattr_name))) {
        dout(10) << "setxattr '" << xattr_name << "' XATTR_CREATE and EEXIST on " << *cur << dendl;
        return -EEXIST;
      }
    }
    // 替换及严格删除要求目标已经存在。
    if ((flags & CEPH_XATTR_REPLACE) && !(xattrs && xattrs->count(mempool::mds_co::string(xattr_name)))) {
      dout(10) << "setxattr '" << xattr_name << "' XATTR_REPLACE and ENODATA on " << *cur << dendl;
      return -ENODATA;
    }

    if ((flags & CEPH_XATTR_REMOVE2) && !(xattrs && xattrs->count(mempool::mds_co::string(xattr_name)))) {
      dout(10) << "setxattr '" << xattr_name << "' XATTR_REMOVE2 and ENODATA on " << *cur << dendl;
      return -ENODATA;
    }

    return 0;
  }

  // 独立删除操作对空属性表也返回无数据。
  if (op == CEPH_MDS_OP_RMXATTR) {
    if (!xattrs || xattrs->count(mempool::mds_co::string(xattr_name)) == 0) {
      dout(10) << "removexattr '" << xattr_name << "' and ENODATA on " << *cur << dendl;
      return -ENODATA;
    }

    return 0;
  }

  derr << ": unhandled validation for: " << xattr_name << dendl;
  return -EINVAL;
}

// 把请求缓冲复制到属性表，已有键则替换旧值。
void Server::xattr_set(InodeStoreBase::xattr_map_ptr xattrs, const std::string &xattr_name,
                       const bufferlist &xattr_value) {
  size_t len = xattr_value.length();
  bufferptr b = buffer::create(len);
  // 非空值需要复制完整字节序列，属性内容可能含有零字节。
  if (len) {
    xattr_value.begin().copy(len, b.c_str());
  }
  auto em = xattrs->emplace(std::piecewise_construct,
                            std::forward_as_tuple(mempool::mds_co::string(xattr_name)),
                            std::forward_as_tuple(b));
  if (!em.second) {
    em.first->second = b;
  }
}

// 删除投影属性表中指定的键。
void Server::xattr_rm(InodeStoreBase::xattr_map_ptr xattrs, const std::string &xattr_name) {
  xattrs->erase(mempool::mds_co::string(xattr_name));
}

// 普通属性直接沿用通用存在性校验。
int Server::default_xattr_validate(CInode *cur, const InodeStoreBase::xattr_map_const_ptr xattrs,
                                   XattrOp *xattr_op) {
  return xattr_validate(cur, xattrs, xattr_op->xattr_name, xattr_op->op, xattr_op->flags);
}

// 默认设置保留调用者指定的属性名和值。
void Server::default_setxattr_handler(CInode *cur, InodeStoreBase::xattr_map_ptr xattrs,
                                      const XattrOp &xattr_op) {
  xattr_set(xattrs, xattr_op.xattr_name, xattr_op.xattr_value);
}

// 默认删除只移除请求中的单个键。
void Server::default_removexattr_handler(CInode *cur, InodeStoreBase::xattr_map_ptr xattrs,
                                         const XattrOp &xattr_op) {
  xattr_rm(xattrs, xattr_op.xattr_name);
}

// mirror info xattr handlers
// 复合镜像值必须依序包含小写十六进制集群标识和十进制文件系统编号。
const std::string Server::MirrorXattrInfo::MIRROR_INFO_REGEX = "^cluster_id=([a-f0-9]{8}-" \
                                                               "[a-f0-9]{4}-[a-f0-9]{4}-" \
                                                               "[a-f0-9]{4}-[a-f0-9]{12})" \
                                                               " fs_id=(\\d+)$";
// 镜像集群标识实际存到此内部键中。
const std::string Server::MirrorXattrInfo::CLUSTER_ID = "ceph.mirror.info.cluster_id";
// 文件系统编号另存一键，更新时与集群标识共同校验。
const std::string Server::MirrorXattrInfo::FS_ID = "ceph.mirror.info.fs_id";
// 从镜像信息中提取集群标识和文件系统编号。
int Server::parse_mirror_info_xattr(const std::string &name, const std::string &value,
                                    std::string &cluster_id, std::string &fs_id) {
  dout(20) << "parsing name=" << name << ", value=" << value << dendl;

  static const std::regex regex(Server::MirrorXattrInfo::MIRROR_INFO_REGEX);
  std::smatch match;

  std::regex_search(value, match, regex);
  if (match.size() != 3) {
    derr << "mirror info parse error" << dendl;
    return -EINVAL;
  }

  cluster_id = match[1];
  fs_id = match[2];
  dout(20) << " parsed cluster_id=" << cluster_id << ", fs_id=" << fs_id << dendl;
  return 0;
}

// 镜像信息只允许写在根目录，两项内部字段必须有一致的校验结果。
int Server::mirror_info_xattr_validate(CInode *cur, const InodeStoreBase::xattr_map_const_ptr xattrs,
                                       XattrOp *xattr_op) {
  if (!cur->is_root()) {
    return -EINVAL;
  }

  // 对复合属性的两个内部键分别验证操作前提。
  int v1 = xattr_validate(cur, xattrs, Server::MirrorXattrInfo::CLUSTER_ID, xattr_op->op, xattr_op->flags);
  int v2 = xattr_validate(cur, xattrs, Server::MirrorXattrInfo::FS_ID, xattr_op->op, xattr_op->flags);
  if (v1 != v2) {
    derr << "inconsistent mirror info state (" << v1 << "," << v2 << ")" << dendl;
    return -EINVAL;
  }

  if (v1 < 0) {
    return v1;
  }

  // 删除只需检查已有键，设置还要解析并暂存两个字段。
  if (xattr_op->op == CEPH_MDS_OP_RMXATTR) {
    return 0;
  }

  std::string cluster_id;
  std::string fs_id;
  int r = parse_mirror_info_xattr(xattr_op->xattr_name, xattr_op->xattr_value.to_str(),
                                  cluster_id, fs_id);
  if (r < 0) {
    return r;
  }

  // 把解析结果交给本次操作，应用阶段无需再次解析原串。
  xattr_op->xinfo = std::make_unique<MirrorXattrInfo>(cluster_id, fs_id);
  return 0;
}

// 把已校验的镜像信息拆成两个独立存储键。
void Server::mirror_info_setxattr_handler(CInode *cur, InodeStoreBase::xattr_map_ptr xattrs,
                                          const XattrOp &xattr_op) {
  auto mirror_info = dynamic_cast<MirrorXattrInfo&>(*(xattr_op.xinfo));

  bufferlist bl;
  bl.append(mirror_info.cluster_id.c_str(), mirror_info.cluster_id.length());
  xattr_set(xattrs, Server::MirrorXattrInfo::CLUSTER_ID, bl);

  bl.clear();
  bl.append(mirror_info.fs_id.c_str(), mirror_info.fs_id.length());
  xattr_set(xattrs, Server::MirrorXattrInfo::FS_ID, bl);
}

// 成对移除镜像字段，避免留下不完整的标识。
void Server::mirror_info_removexattr_handler(CInode *cur, InodeStoreBase::xattr_map_ptr xattrs,
                                             const XattrOp &xattr_op) {
  xattr_rm(xattrs, Server::MirrorXattrInfo::CLUSTER_ID);
  xattr_rm(xattrs, Server::MirrorXattrInfo::FS_ID);
}

// 先核对存在性，再检查目录类型与均衡 rank 掩码格式。
int Server::bal_rank_mask_xattr_validate(CInode *cur, const InodeStoreBase::xattr_map_const_ptr xattrs,
                                       XattrOp *xattr_op) {
  int r = xattr_validate(cur, xattrs, xattr_op->xattr_name, xattr_op->op, xattr_op->flags);
  if (r < 0) {
    return r;
  }

  // 显式删除只需通用存在性检查，不解析新的 rank 列表。
  if (xattr_op->op == CEPH_MDS_OP_RMXATTR) {
    return 0;
  }

  if (!cur->is_dir()) {
    dout(10) << __func__ << " not a directory " << *cur << dendl;
    return -EINVAL;
  }

  std::string value = xattr_op->xattr_value.to_str();
  // 特殊值负一表示恢复默认策略，跳过普通掩码解析。
  if (value == "-1") {
    return 0;
  }

  CachedStackStringStream css;
  max_mds_bitset_t rank_mask_bitset;
  // 用均衡器实际接受的掩码语法验证输入。
  r = mds->balancer->rank_mask_list_str_to_bitset(cur, value, rank_mask_bitset, *css);
  if (r != 0) {
    dout(10) << __func__ << " invalid value " << css->str() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 写入负一时直接删除已存掩码。
void Server::bal_rank_mask_setxattr_handler(CInode *cur, InodeStoreBase::xattr_map_ptr xattrs,
                                      const XattrOp &xattr_op) {
  if (xattr_op.xattr_value.to_str() != "-1")
    xattr_set(xattrs, xattr_op.xattr_name, xattr_op.xattr_value);
  else
    xattr_rm(xattrs, xattr_op.xattr_name);
}

// 先分流虚拟属性，再在权威 inode 的属性锁下更新普通属性。
void Server::handle_client_setxattr(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  auto name = std::string(req->get_string2());

  // is a ceph virtual xattr?
  if (is_ceph_vxattr(name)) {
    if (name == "ceph.alternate_name"sv) {
      // Per-dentry field. Lock the link the client named.
      // 备用名必须独占具体名字，不能仅按 inode 号定位。
      CDentry *dn = rdlock_path_xlock_dentry(mdr, false, true, false);
      if (!dn)
        return;

      CInode *cur = dn->get_projected_linkage()->get_inode();
      // 目录项没有可用的关联 inode 时按陈旧句柄结束。
      if (!cur) {
        respond_to_request(mdr, -ESTALE);
        return;
      }
      handle_client_setvxattr(mdr, cur);
      return;
    }

    // can't use rdlock_path_pin_ref because we need to xlock snaplock/policylock
    // 其他虚拟属性直接按号码定位权威对象。
    CInode *cur = try_get_auth_inode(mdr, req->get_filepath().get_ino());
    if (!cur)
      return;

    handle_client_setvxattr(mdr, cur);
    return;
  }

  // 拒绝未经允许的保留命名空间属性。
  if (!is_allowed_ceph_xattr(name)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  CInode *cur = rdlock_path_pin_ref(mdr, true);
  if (!cur)
    return;

  // 快照视图禁止写入普通扩展属性。
  if (mdr->snapid != CEPH_NOSNAP) {
    respond_to_request(mdr, -EROFS);
    return;
  }

  int flags = req->head.args.setxattr.flags;

  MutationImpl::LockOpVec lov;
  // 独占扩展属性锁，保护容量核算和基于旧键值的条件写入。
  lov.add_xlock(&cur->xattrlock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  int access = MAY_WRITE;
  // 策略属性在普通写权限之外还需虚拟属性权限。
  if (is_policy_ceph_xattr(name)) {
    access |= MAY_SET_VXATTR;
  }
  if (!check_access(mdr, cur, access))
    return;

  size_t len = req->get_data().length();
  size_t inc = len + name.length();

  auto handler = Server::get_xattr_or_default_handler(name);
  const auto& pxattrs = cur->get_projected_xattrs();
  size_t cur_xattrs_size = 0;
  if (pxattrs) {
    // check xattrs kv pairs size
    for (const auto& p : *pxattrs) {
      // 显式替换时不把被覆盖的旧键值重复计入总大小。
      if ((flags & CEPH_XATTR_REPLACE) && name.compare(p.first) == 0) {
	continue;
      }
      cur_xattrs_size += p.first.length() + p.second.length();
    }

  }
  // 总键值字节数超过 MDSMap 限制时在投影前返回空间不足。
  if (((cur_xattrs_size + inc) > mds->mdsmap->get_max_xattr_size())) {
    dout(10) << "xattr kv pairs size too big. cur_xattrs_size "
	     << cur_xattrs_size << ", inc " << inc << dendl;
    respond_to_request(mdr, -ENOSPC);
    return;
  }

  XattrOp xattr_op(CEPH_MDS_OP_SETXATTR, name, req->get_data(), flags);
  // 分派到专用校验器，解析产物可留在本次操作上下文中。
  int r = std::invoke(handler->validate, this, cur, pxattrs, &xattr_op);
  // 专用校验失败时还没有创建属性投影。
  if (r < 0) {
    respond_to_request(mdr, r);
    return;
  }

  dout(10) << "setxattr '" << name << "' len " << len << " on " << *cur << dendl;

  // project update
  // 投影包含独立属性表，随 inode 一起推进版本。
  auto pi = cur->project_inode(mdr, true);
  pi.inode->version = cur->pre_dirty();
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;
  pi.inode->xattr_version++;

  // 设置请求也可以携带删除标志，按处理器的删除语义执行。
  if ((flags & (CEPH_XATTR_REMOVE | CEPH_XATTR_REMOVE2))) {
    std::invoke(handler->removexattr, this, cur, pi.xattrs, xattr_op);
  } else {
    // 将校验后的值写入投影，镜像属性可在此展开成多个键。
    std::invoke(handler->setxattr, this, cur, pi.xattrs, xattr_op);
  }

  // log + wait
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "setxattr");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 父级时间与目标属性变化一起写日志，再由通用回调应用。
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);

  journal_and_reply(mdr, cur, 0, le, new C_MDS_inode_update_finish(this, mdr, cur));
}

// 删除虚拟属性复用策略分支，普通键则修改扩展属性投影。
void Server::handle_client_removexattr(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  auto name = std::string(req->get_string2());

  // is a ceph virtual xattr?
  // 删除虚拟属性沿用设置入口，由操作码决定如何恢复默认值。
  if (is_ceph_vxattr(name)) {
    // can't use rdlock_path_pin_ref because we need to xlock snaplock/policylock
    CInode *cur = try_get_auth_inode(mdr, req->get_filepath().get_ino());
    if (!cur)
      return;

    handle_client_setvxattr(mdr, cur);
    return;
  }

  if (!is_allowed_ceph_xattr(name)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  CInode* cur = rdlock_path_pin_ref(mdr, true);
  if (!cur)
    return;

  if (mdr->snapid != CEPH_NOSNAP) {
    respond_to_request(mdr, -EROFS);
    return;
  }

  MutationImpl::LockOpVec lov;
  // 独占属性表直到投影删除完成，避免与条件替换交错。
  lov.add_xlock(&cur->xattrlock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 策略类键删除额外检查写入与虚拟属性权限。
  if (is_policy_ceph_xattr(name) &&
      !check_access(mdr, cur, MAY_WRITE | MAY_SET_VXATTR)) {
    return;
  }

  auto handler = Server::get_xattr_or_default_handler(name);
  bufferlist bl;
  XattrOp xattr_op(CEPH_MDS_OP_RMXATTR, name, bl, 0);

  const auto& pxattrs = cur->get_projected_xattrs();
  int r = std::invoke(handler->validate, this, cur, pxattrs, &xattr_op);
  if (r < 0) {
    respond_to_request(mdr, r);
    return;
  }

  dout(10) << "removexattr '" << name << "' on " << *cur << dendl;

  // project update
  // 在独立的属性投影中删除，完成日志后再应用。
  auto pi = cur->project_inode(mdr, true);
  pi.inode->version = cur->pre_dirty();
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;
  pi.inode->xattr_version++;
  // 通过专用处理器移除实际存储键，可能涉及多个字段。
  std::invoke(handler->removexattr, this, cur, pi.xattrs, xattr_op);

  // log + wait
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "removexattr");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  mdcache->predirty_journal_parents(mdr, &le->metablob, cur, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, cur);

  journal_and_reply(mdr, cur, 0, le, new C_MDS_inode_update_finish(this, mdr, cur));
}

// 读取由元数据推导的虚拟属性及单独支持的均衡掩码。
void Server::handle_client_getvxattr(const MDRequestRef& mdr)
{
  const auto& req = mdr->client_request;
  auto xattr_name = std::string(req->get_string2());

  /* ceph.dir.bal.mask is a stored xattr and not a virtual one, but a kernel
   * client sends this request for every ceph.* name it does not serve itself
   * and has no other way to read one. */
  const bool is_bal_mask = (xattr_name == "ceph.dir.bal.mask"sv);

  // is a ceph virtual xattr?
  // 除均衡掩码外，普通扩展属性不由虚拟属性接口返回。
  if (!is_ceph_vxattr(xattr_name) && !is_bal_mask) {
    respond_to_request(mdr, -ENODATA);
    return;
  }

  CInode *cur = rdlock_path_pin_ref(mdr, true, false);
  if (!cur) {
    return;
  }

  if (is_bal_mask) {
    if (!cur->is_dir()) {
      respond_to_request(mdr, -ENODATA);
      return;
    }

    MutationImpl::LockOpVec lov;
    // 均衡掩码实际保存在扩展属性表，需要对应读锁。
    lov.add_rdlock(&cur->xattrlock);
    if (!mds->locker->acquire_locks(mdr, lov)) {
      return;
    }
  }

  // 目录和文件专属属性在错误对象类型上返回无数据。
  if (is_ceph_dir_vxattr(xattr_name)) {
    if (!cur->is_dir()) {
      respond_to_request(mdr, -ENODATA);
      return;
    }
  } else if (is_ceph_file_vxattr(xattr_name)) {
    if (cur->is_dir()) {
      respond_to_request(mdr, -ENODATA);
      return;
    }
  }

  CachedStackStringStream css;
  int r = 0;
  ceph::bufferlist bl;
  // handle these vxattrs
  if ((xattr_name.substr(0, 15) == "ceph.dir.layout"sv) ||
      (xattr_name.substr(0, 16) == "ceph.file.layout"sv)) {
    std::string layout_field;

    struct layout_xattr_info_t {
      enum class InheritanceStatus : uint32_t {
	DEFAULT = 0,
	SET = 1,
	INHERITED = 2
      };

      const file_layout_t     layout;
      const InheritanceStatus status;

      layout_xattr_info_t(const file_layout_t& l, InheritanceStatus inh)
        : layout(l), status(inh) { }

      static std::string status_to_string(InheritanceStatus status) {
	switch (status) {
	  case InheritanceStatus::DEFAULT: return "default"s;
	  case InheritanceStatus::SET: return "set"s;
	  case InheritanceStatus::INHERITED: return "inherited"s;
	  default: return "unknown"s;
	}
      }
    };

    auto is_default_layout = [&](const file_layout_t& layout) -> bool {
      return (layout == mdcache->default_file_layout);
    };
    auto get_inherited_layout = [&](CInode *cur) -> layout_xattr_info_t {
      auto orig_in = cur;

      // 沿父链查找有效布局并区分显式、继承和默认来源。
      while (cur) {
        if (cur->get_projected_inode()->has_layout()) {
	  auto& curr_layout = cur->get_projected_inode()->layout;
	  // 命中系统默认布局时单独标注来源，避免误报为显式设置。
	  if (is_default_layout(curr_layout)) {
	    return {curr_layout, layout_xattr_info_t::InheritanceStatus::DEFAULT};
	  }
          if (cur == orig_in) {
	      // we've found a new layout at this inode
	      return {curr_layout, layout_xattr_info_t::InheritanceStatus::SET};
          } else {
	      return {curr_layout, layout_xattr_info_t::InheritanceStatus::INHERITED};
          }
        }

        // 追溯到根仍未找到布局违反此处的继承前提。
        if (cur->is_root()) {
          break;
	}

        cur = cur->get_projected_parent_dir()->get_inode();
      }
      mds->clog->error() << "no layout found at root dir!";
      ceph_abort("no layout found at root dir! something is really messed up with layouts!");
    };

    if (xattr_name == "ceph.dir.layout.json"sv ||
	xattr_name == "ceph.file.layout.json"sv) {
      // fetch layout only for valid xattr_name
      const auto lxi = get_inherited_layout(cur);

      *css << "{\"stripe_unit\": " << lxi.layout.stripe_unit
	   << ", \"stripe_count\": " << lxi.layout.stripe_count
	   << ", \"object_size\": " << lxi.layout.object_size
	   << ", \"pool_name\": ";
      mds->objecter->with_osdmap([lxi, &css](const OSDMap& o) {
	  *css << "\"";
          // 只有当前映射仍包含该池时才能补齐池名。
          if (o.have_pg_pool(lxi.layout.pool_id)) {
	    *css << o.get_pool_name(lxi.layout.pool_id);
	  }
	  *css << "\"";
	});
      *css << ", \"pool_id\": " << (uint64_t)lxi.layout.pool_id;
      *css << ", \"pool_namespace\": \"" << lxi.layout.pool_ns << "\"";
      *css << ", \"inheritance\": \"@"
	   << layout_xattr_info_t::status_to_string(lxi.status) << "\"}";
    } else if ((xattr_name == "ceph.dir.layout.pool_name"sv) ||
	       (xattr_name == "ceph.file.layout.pool_name"sv)) {
      // fetch layout only for valid xattr_name
      const auto lxi = get_inherited_layout(cur);
      mds->objecter->with_osdmap([lxi, &css](const OSDMap& o) {
	  if (o.have_pg_pool(lxi.layout.pool_id)) {
	  *css << o.get_pool_name(lxi.layout.pool_id);
	  }
	  });
    } else if ((xattr_name == "ceph.dir.layout.pool_id"sv) ||
               (xattr_name == "ceph.file.layout.pool_id"sv)) {
      // fetch layout only for valid xattr_name
      const auto lxi = get_inherited_layout(cur);
      *css << (uint64_t)lxi.layout.pool_id;
    } else {
      r = -ENODATA; // no such attribute
    }
  } else if (xattr_name == "ceph.quiesce.block"sv) {
    *css << cur->get_projected_inode()->get_quiesce_block();
  } else if (xattr_name == "ceph.dir.charmap"sv) {
    auto&& pip = cur->get_projected_inode();
    // 字符映射缺失时不能凭空构造已设置的映射。
    if (!pip->has_charmap()) {
      r = -ENODATA;
    } else {
      auto& c = pip->get_charmap();
      Formatter* f = new JSONFormatter;
      f->dump_object("charmap", c);
      f->flush(*css);
      delete f;
    }
  } else if (xattr_name == "ceph.dir.casesensitive"sv) {
    auto&& pip = cur->get_projected_inode();
    if (!pip->has_charmap()) {
      r = -ENODATA;
    } else {
      auto& c = pip->get_charmap();
      *css << c.is_casesensitive();
    }
  } else if (xattr_name == "ceph.dir.encoding"sv) {
    auto&& pip = cur->get_projected_inode();
    if (!pip->has_charmap()) {
      r = -ENODATA;
    } else {
      auto& c = pip->get_charmap();
      *css << c.get_encoding();
    }
  } else if (xattr_name == "ceph.dir.normalization"sv) {
    auto&& pip = cur->get_projected_inode();
    if (!pip->has_charmap()) {
      r = -ENODATA;
    } else {
      auto& c = pip->get_charmap();
      *css << c.get_normalization();
    }
  } else if (xattr_name.substr(0, 12) == "ceph.dir.pin"sv) {
    if (xattr_name == "ceph.dir.pin"sv) {
      *css << cur->get_projected_inode()->export_pin;
    } else if (xattr_name == "ceph.dir.pin.random"sv) {
      *css << cur->get_projected_inode()->export_ephemeral_random_pin;
    } else if (xattr_name == "ceph.dir.pin.distributed"sv) {
      *css << cur->get_projected_inode()->get_ephemeral_distributed_pin();
    } else {
      // otherwise respond as invalid request
      // since we only handle ceph vxattrs here
      r = -ENODATA; // no such attribute
    }
  } else if (xattr_name == "ceph.dir.subvolume"sv) {
    const auto* srnode = cur->get_projected_srnode();
    *css << (srnode && srnode->is_subvolume() ? "1"sv : "0"sv);
  } else if (xattr_name == "ceph.dir.subvolume.snaps.visible"sv) {
    if (!cur->is_dir()) {
      r = -ENOTDIR;
    } else {
      const auto srnode = cur->get_projected_srnode();
      // 快照目录可见性需要结合当前目录是否拥有域节点判断。
      if (!srnode) {
        dout(10) << "no-op since no snaprealm node found for "
                 << mdr->client_request->get_filepath() << dendl;
        r = 0;
      } else {
        *css << srnode->is_snapdir_visible();
      }
    }
  } else if (is_bal_mask) {
    /* With the xattrlock rdlocked, the projected xattrs differ from the
     * committed ones only by a change of this very client that is not
     * journaled yet, and the client was already told about that one. */
    // 读锁下从投影属性取值，缺失时保留无数据结果。
    const auto& pxattrs = cur->get_projected_xattrs();
    r = -ENODATA;
    if (pxattrs) {
      auto it = pxattrs->find(mempool::mds_co::string(xattr_name));
      if (it != pxattrs->end()) {
        *css << std::string_view(it->second.c_str(), it->second.length());
        r = 0;
      }
    }
  } else {
    // otherwise respond as invalid request
    // since we only handle ceph vxattrs here
    r = -ENODATA; // no such attribute
  }

  // 只有成功结果才把属性值按版本封装到附加应答。
  if (r == 0) {
    ENCODE_START(1, 1, bl);
    encode(css->strv(), bl);
    ENCODE_FINISH(bl);
    mdr->reply_extra_bl = bl;
  }

  respond_to_request(mdr, r);
}

// =================================================================
// DIRECTORY and NAMESPACE OPS


// ------------------------------------------------

// MKNOD

// 节点、目录和符号链接共用新建完成回调。
class C_MDS_mknod_finish : public ServerLogContext {
  // 记录即将兑现的主目录项。
  CDentry *dn;
  // 新建对象决定后续处理文件写入上限还是目录分片。
  CInode *newi;
public:
  C_MDS_mknod_finish(Server *s, const MDRequestRef& r, CDentry *d, CInode *ni) :
    ServerLogContext(s, r), dn(d), newi(ni) {}
  // 提交成功后统一发布节点绑定，再执行类型特有的收尾。
  void finish(int r) override {
    ceph_assert(r == 0);

    // crash current MDS and the replacing MDS will test the journal
    ceph_assert(!g_conf()->mds_kill_after_journal_logs_flushed);

    // link the inode
    // 弹出主链接投影后才能按实际父子关系标脏。
    dn->pop_projected_linkage();
    
    // be a bit hacky with the inode version, here.. we decrement it
    // just to keep mark_dirty() happen. (we didn't bother projecting
    // a new version of hte inode since it's just been created)
    // 在创建所属日志段标脏新 inode 和父链接。
    newi->mark_dirty(mdr->ls);
    newi->mark_dirty_parent(mdr->ls, true);

    // mkdir?
    // 新目录还要把初始分片登记为待写出的新目录。
    if (newi->is_dir()) {
      CDir *dir = newi->get_dirfrag(frag_t());
      ceph_assert(dir);
      dir->mark_dirty(mdr->ls);
      dir->mark_new(mdr->ls);
    }

    // 兑现请求投影后再对外通告目录项绑定。
    mdr->apply();

    MDRequestRef null_ref;
    get_mds()->mdcache->send_dentry_link(dn, null_ref);

    // 文件共享初始可写范围，目录则在绑定稳定后评估随机分布。
    if (newi->is_file()) {
      get_mds()->locker->share_inode_max_size(newi);
    } else if (newi->is_dir()) {
      // We do this now so that the linkages on the new directory are stable.
      newi->maybe_ephemeral_rand();
    }

    // hit pop
    get_mds()->balancer->hit_inode(newi, META_POP_IWR);

    // reply
    server->respond_to_request(mdr, 0);
  }
};


// 创建指定类型的节点，普通文件还要处理布局和能力。
void Server::handle_client_mknod(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  client_t client = mdr->get_client();

  unsigned mode = req->head.args.mknod.mode;
  // 未给出文件类型位时按普通文件处理。
  if ((mode & S_IFMT) == 0)
    mode |= S_IFREG;

  mdr->disable_lock_cache();
  // 要求末级名字尚未绑定，普通文件同时取得继承布局。
  CDentry *dn = rdlock_path_xlock_dentry(mdr, true, false, false, S_ISREG(mode));
  if (!dn)
    return;

  CDir *dir = dn->get_dir();
  CInode *diri = dir->get_inode();
  // 新增目录项需父目录写权限，并受分片及整目录容量限制。
  if (!check_access(mdr, diri, MAY_WRITE))
    return;
  if (!check_fragment_space(mdr, dir))
    return;
  if (!check_dir_max_entries(mdr, dir))
    return;

  ceph_assert(dn->get_projected_linkage()->is_null());
  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }
  dn->set_alternate_name(req->get_alternate_name());

  // set layout
  file_layout_t layout;
  // 先继承目录指定布局，再按最终池信息初始化节点。
  if (mdr->dir_layout != file_layout_t())
    layout = mdr->dir_layout;
  else
    layout = mdcache->default_file_layout;

  // 分配号码之前排除无效的条带或池配置。
  if (!is_valid_layout(&layout)) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // 新对象复用请求携带的号码选择规则。
  CInode *newi = prepare_new_inode(mdr, dn->get_dir(), inodeno_t(req->head.ino), mode, &layout);
  ceph_assert(newi);

  dn->push_projected_linkage(newi);

  auto _inode = newi->_get_inode();
  _inode->version = dn->pre_dirty();
  _inode->rdev = req->head.args.mknod.rdev;
  _inode->rstat.rfiles = 1;
  _inode->accounted_rstat = _inode->rstat;
  if (layout.pool_id != mdcache->default_file_layout.pool_id)
    _inode->add_old_pool(mdcache->default_file_layout.pool_id);
  _inode->update_backtrace();

  snapid_t follows = mdcache->get_global_snaprealm()->get_newest_seq();
  SnapRealm *realm = dn->get_dir()->inode->find_snaprealm();
  ceph_assert(follows >= realm->get_newest_seq());

  // if the client created a _regular_ file via MKNOD, it's highly likely they'll
  // want to write to it (e.g., if they are reexporting NFS)
  // 普通文件才进入此处的初始文件能力授予流程。
  if (S_ISREG(_inode->mode)) {
    // issue a cap on the file
    int cmode = CEPH_FILE_MODE_RDWR;
    // 创建普通文件时请求初始能力，关闭会话重放时可能返回空。
    Capability *cap = mds->locker->issue_new_caps(newi, cmode, mdr, realm);
    if (cap) {
      cap->set_wanted(0);

      // put locks in excl mode
      newi->filelock.set_state(LOCK_EXCL);
      newi->authlock.set_state(LOCK_EXCL);
      newi->xattrlock.set_state(LOCK_EXCL);

      dout(15) << " setting a client_range too, since this is a regular file" << dendl;
      _inode->client_ranges[client].range.first = 0;
      _inode->client_ranges[client].range.last = _inode->layout.stripe_unit;
      _inode->client_ranges[client].follows = follows;
      newi->mark_clientwriteable();
      cap->mark_clientwriteable();
    }
  }

  ceph_assert(dn->first == follows + 1);
  newi->first = dn->first;
    
  dout(10) << "mknod mode " << _inode->mode << " rdev " << _inode->rdev << dendl;

  // prepare finisher
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "mknod");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 将号码分配和父级统计增量一同交给创建事件。
  journal_allocated_inos(mdr, &le->metablob);
  
  mdcache->predirty_journal_parents(mdr, &le->metablob, newi, dn->get_dir(),
				    PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
  le->metablob.add_primary_dentry(dn, newi, true, true, true);

  // 与创建并打开不同，此处由通用节点创建回调收尾。
  journal_and_reply(mdr, newi, dn, le, new C_MDS_mknod_finish(this, mdr, dn, newi));
  mds->balancer->maybe_fragment(dn->get_dir(), false);
}



// MKDIR
// 创建目录的同时建立初始空分片。
void Server::handle_client_mkdir(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  mdr->disable_lock_cache();
  // 独占新名字，已有绑定不能被目录创建覆盖。
  CDentry *dn = rdlock_path_xlock_dentry(mdr, true);
  if (!dn)
    return;

  CDir *dir = dn->get_dir();
  CInode *diri = dir->get_inode();

  // mkdir check access
  if (!check_access(mdr, diri, MAY_WRITE))
    return;

  // 创建目录也要同时满足当前分片与整个父目录的条数限制。
  if (!check_fragment_space(mdr, dir))
    return;
  if (!check_dir_max_entries(mdr, dir))
    return;

  ceph_assert(dn->get_projected_linkage()->is_null());

  // 继承字符映射前确认客户端能按相同规则处理名字。
  if (!can_handle_charmap(mdr, dn)) {
    return;
  }

  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }
  dn->set_alternate_name(req->get_alternate_name());

  // new inode
  unsigned mode = req->head.args.mkdir.mode;
  mode &= ~S_IFMT;
  mode |= S_IFDIR;
  // 强制目录类型后再初始化号码、属主和模式。
  CInode *newi = prepare_new_inode(mdr, dir, inodeno_t(req->head.ino), mode);
  ceph_assert(newi);

  // it's a directory.
  // 挂入投影链接后再分配首个可见版本。
  dn->push_projected_linkage(newi);

  auto* _inode = newi->_get_inode();
  _inode->version = dn->pre_dirty();
  _inode->rstat.rsubdirs = 1;
  _inode->accounted_rstat = _inode->rstat;
  _inode->update_backtrace();
  // 把父目录的字符映射复制到新目录，维持子树命名规则。
  if (auto* csp = diri->get_charmap()) {
    dout(20) << " with " << *csp << dendl;
    auto& c = _inode->set_charmap();
    c = *csp;
  }

  snapid_t follows = mdcache->get_global_snaprealm()->get_newest_seq();
  SnapRealm *realm = dn->get_dir()->inode->find_snaprealm();
  ceph_assert(follows >= realm->get_newest_seq());

  dout(12) << " follows " << follows << dendl;
  ceph_assert(dn->first == follows + 1);
  // 新目录继承目录项的快照可见边界。
  newi->first = dn->first;

  // ...and that new dir is empty.
  CDir *newdir = newi->get_or_open_dirfrag(mdcache, frag_t());
  // 新目录内容已知为空，无需从存储读取就可标记完整。
  newdir->state_set(CDir::STATE_CREATING);
  newdir->mark_complete();
  newdir->_get_fnode()->version = newdir->pre_dirty();

  // prepare finisher
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "mkdir");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 记录本次号码分配，并把新目录计入父级统计。
  journal_allocated_inos(mdr, &le->metablob);
  mdcache->predirty_journal_parents(mdr, &le->metablob, newi, dn->get_dir(), PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
  le->metablob.add_primary_dentry(dn, newi, true, true);
  le->metablob.add_new_dir(newdir); // dirty AND complete AND new
  
  // issue a cap on the directory
  int cmode = CEPH_FILE_MODE_RDWR;
  // 在父快照域中为新目录建立初始能力。
  Capability *cap = mds->locker->issue_new_caps(newi, cmode, mdr, realm);
  // 取得能力后清零期望掩码，并把新目录的文件、权限和扩展属性锁设为独占状态。
  if (cap) {
    cap->set_wanted(0);

    // put locks in excl mode
    newi->filelock.set_state(LOCK_EXCL);
    newi->authlock.set_state(LOCK_EXCL);
    newi->xattrlock.set_state(LOCK_EXCL);
  }

  // make sure this inode gets into the journal
  le->metablob.add_opened_ino(newi->ino());

  // 由通用创建回调完成目录项和新分片的标脏。
  journal_and_reply(mdr, newi, dn, le, new C_MDS_mknod_finish(this, mdr, dn, newi));

  // We hit_dir (via hit_inode) in our finish callback, but by then we might
  // have overshot the split size (multiple mkdir in flight), so here is
  // an early chance to split the dir if this mkdir makes it oversized.
  mds->balancer->maybe_fragment(dir, false);
}


// SYMLINK

// 创建符号链接只保存目标字符串，不遍历目标路径。
void Server::handle_client_symlink(const MDRequestRef& mdr)
{
  const auto& req = mdr->client_request;

  mdr->disable_lock_cache();
  // 先独占链接自身的名字，再检查父目录权限和容量。
  CDentry *dn = rdlock_path_xlock_dentry(mdr, true);
  if (!dn)
    return;

  CDir *dir = dn->get_dir();
  CInode *diri = dir->get_inode();

  if (!check_access(mdr, diri, MAY_WRITE))
    return;
  if (!check_fragment_space(mdr, dir))
    return;
  if (!check_dir_max_entries(mdr, dir))
    return;

  ceph_assert(dn->get_projected_linkage()->is_null());

  // 父目录启用了字符映射时要求客户端也理解该命名规则。
  if (!can_handle_charmap(mdr, dn)) {
    return;
  }

  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }
  dn->set_alternate_name(req->get_alternate_name());

  // 符号链接使用固定类型与权限位。
  unsigned mode = S_IFLNK | 0777;
  CInode *newi = prepare_new_inode(mdr, dir, inodeno_t(req->head.ino), mode);
  ceph_assert(newi);

  // it's a symlink
  dn->push_projected_linkage(newi);

  // 以目标字符串的字节长度初始化文件大小和递归字节数。
  newi->symlink = std::string(req->get_string2());
  auto _inode = newi->_get_inode();
  _inode->version = dn->pre_dirty();
  // 链接大小记录目标文本字节数，与目标文件的数据大小无关。
  _inode->size = newi->symlink.length();
  _inode->rstat.rbytes = _inode->size;
  _inode->rstat.rfiles = 1;
  _inode->accounted_rstat = _inode->rstat;
  _inode->update_backtrace();

  newi->first = dn->first;

  // prepare finisher
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "symlink");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 号码分配、父目录增量和新链接进入同一事件。
  journal_allocated_inos(mdr, &le->metablob);
  mdcache->predirty_journal_parents(mdr, &le->metablob, newi, dn->get_dir(), PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
  le->metablob.add_primary_dentry(dn, newi, true, true);

  // 沿用节点创建完成路径，不进入普通文件的打开流程。
  journal_and_reply(mdr, newi, dn, le, new C_MDS_mknod_finish(this, mdr, dn, newi));
  mds->balancer->maybe_fragment(dir, false);

  // flush the journal as soon as possible
  if (g_conf()->mds_kill_after_journal_logs_flushed) {
    mdlog->flush();
  }
}





// LINK

// 硬链接只新增名字并修改目标链接计数，目标权威端决定协作方式。
void Server::handle_client_link(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  dout(7) << "handle_client_link " << req->get_filepath()
	  << " to " << req->get_filepath2()
	  << dendl;

  mdr->disable_lock_cache();

  CDentry *destdn;
  CInode *targeti;

  // 源仅给出号码时直接定位目标并单独稳定其父级快照关系。
  if (req->get_filepath2().depth() == 0) {
    targeti = mdcache->get_inode(req->get_filepath2().get_ino());
    // 按号码指定的已有目标可能不在缓存，需先完成定位。
    if (!targeti) {
      dout(10) << "ESTALE on path2, attempting recovery" << dendl;
      inodeno_t ino = req->get_filepath2().get_ino();
      mdcache->find_ino_peers(ino, new C_MDS_TryFindInode(this, mdr, mdcache, ino));
      return;
    }
    mdr->pin(targeti);

    if (!(mdr->locking_state & MutationImpl::SNAP2_LOCKED)) {
      CDentry *pdn = targeti->get_projected_parent_dn();
      if (!pdn) {
	dout(7) << "target has no parent dn, failing..." << dendl;
	respond_to_request(mdr, -EINVAL);
	return;
      }
      // 用第二条路径的锁定状态记录源侧快照读锁。
      if (!mds->locker->try_rdlock_snap_layout(pdn->get_dir()->get_inode(), mdr, 1))
	return;
      mdr->locking_state |= MutationImpl::SNAP2_LOCKED;
    }

    // 目标只有新名字时不要求创建新的 inode 或继承其布局。
    destdn = rdlock_path_xlock_dentry(mdr, false);
    if (!destdn)
      return;
  } else {
    // 源有名字时读稳源绑定，同时独占目标名字。
    auto ret = rdlock_two_paths_xlock_destdn(mdr, false);
    destdn = ret.first;
    if (!destdn)
      return;

    // 已有名字不能由硬链接覆盖。
    if (!destdn->get_projected_linkage()->is_null()) {
      respond_to_request(mdr, -EEXIST);
      return;
    }

    targeti = ret.second->get_projected_linkage()->get_inode();
  }

  ceph_assert(destdn->get_projected_linkage()->is_null());

  if (!can_handle_charmap(mdr, destdn)) {
    return;
  }

  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    // 备用名超过字节上限时拒绝新增链接。
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }
  destdn->set_alternate_name(req->get_alternate_name());

  // 禁止给目录创建额外硬链接。
  if (targeti->is_dir()) {
    dout(7) << "target is a dir, failing..." << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  CDir *dir = destdn->get_dir();
  dout(7) << "handle_client_link link " << destdn->get_name() << " in " << *dir << dendl;
  dout(7) << "target is " << *targeti << dendl;

  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;
    // 独占快照关系和链接计数，防止最后一次删除与本次增加交错。
    lov.add_xlock(&targeti->snaplock);
    lov.add_xlock(&targeti->linklock);

    // 取锁等待结束后还要复核链接数，不能直接使用初次查找结果。
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  // 锁齐后复核链接数，已经失去所有链接的对象不能复活。
  if (targeti->get_projected_inode()->nlink == 0) {
    dout(7) << "target has no link, failing..." << dendl;
    respond_to_request(mdr, -ENOENT);
    return;
  }

  // 见证方准备前检查两端权限和新增名字所需空间。
  if ((!mdr->has_more() || mdr->more()->witnessed.empty())) {
    if (!check_access(mdr, targeti, MAY_WRITE))
      return;

    // 新名字所在目录也必须允许写入。
    if (!check_access(mdr, dir->get_inode(), MAY_WRITE))
      return;

    if (!check_fragment_space(mdr, dir))
      return;

    if (!check_dir_max_entries(mdr, dir))
      return;
  }

  CInode* target_pin = targeti->get_projected_parent_dir()->inode;
  SnapRealm *target_realm = target_pin->find_snaprealm();
  ceph_assert(target_realm);
  dout(20) << "target_realm " << *target_realm << dendl;
  // 除暂存区回迁外，不允许硬链接跨越子卷边界。
  if (target_pin != dir->inode &&
      target_realm->get_subvolume_ino() !=
      dir->inode->find_snaprealm()->get_subvolume_ino() &&
      /* The inode is temporarily located in the stray dir pending reintegration */
      !target_pin->is_stray()) {
    dout(7) << "target is in different subvolume, failing..." << dendl;
    respond_to_request(mdr, -EXDEV);
    return;
  }

  // go!
  ceph_assert(g_conf()->mds_kill_link_at != 1);

  // local or remote?
  // 目标由本端管理时可一起提交，否则向目标权威端准备加一。
  if (targeti->is_auth()) 
    _link_local(mdr, destdn, targeti, target_realm);
  else 
    _link_remote(mdr, true, destdn, targeti);
  mds->balancer->maybe_fragment(dir, false);  
}


// 保留目录项和目标的投影版本供本地链接完成时兑现。
class C_MDS_link_local_finish : public ServerLogContext {
  // 新硬链接对应的名字，提交后需要通知其副本。
  CDentry *dn;
  // 原始目标负责持有增加后的链接计数。
  CInode *targeti;
  // 新名字预留的目录项版本，完成时按此标脏。
  version_t dnpv;
  // 保留准备阶段给目标 inode 预留的版本。
  version_t tipv;
  // 仅在切换全局快照域时需要额外通知。
  bool adjust_realm;
public:
  C_MDS_link_local_finish(Server *s, const MDRequestRef& r, CDentry *d, CInode *ti,
			  version_t dnpv_, version_t tipv_, bool ar) :
    ServerLogContext(s, r), dn(d), targeti(ti),
    dnpv(dnpv_), tipv(tipv_), adjust_realm(ar) { }
  // 将两个版本及域变化标志一并交还本地链接收尾。
  void finish(int r) override {
    ceph_assert(r == 0);
    server->_link_local_finish(mdr, dn, targeti, dnpv, tipv, adjust_realm);
  }
};


// 本地权威目标可将新增远程目录项与链接计数合并记账。
void Server::_link_local(const MDRequestRef& mdr, CDentry *dn, CInode *targeti, SnapRealm *target_realm)
{
  dout(10) << "_link_local " << *dn << " to " << *targeti << dendl;

  mdr->ls = mdlog->get_current_segment();

  // predirty NEW dentry
  version_t dnpv = dn->pre_dirty();
  version_t tipv = targeti->pre_dirty();
  
  // project inode update
  // 在目标投影中增加链接数及变更序号。
  auto pi = targeti->project_inode(mdr);
  pi.inode->nlink++;
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;
  pi.inode->version = tipv;

  bool adjust_realm = false;
  // 非子卷内的多链接对象需要记录全局快照域及原父关系。
  if (!target_realm->get_subvolume_ino() && !targeti->is_projected_snaprealm_global()) {
    sr_t *newsnap = targeti->project_snaprealm();
    targeti->mark_snaprealm_global(newsnap);
    targeti->record_snaprealm_parent_dentry(newsnap, target_realm, targeti->get_projected_parent_dn(), true);
    adjust_realm = true;
  }

  // log + wait
  EUpdate *le = new EUpdate(mdlog, "link_local");
  le->metablob.add_client_req(mdr->reqid, mdr->client_request->get_oldest_client_tid());
  // 新名字影响所在目录统计，目标变更还要沿主链接记账。
  mdcache->predirty_journal_parents(mdr, &le->metablob, targeti, dn->get_dir(), PREDIRTY_DIR, 1);      // new dn
  mdcache->predirty_journal_parents(mdr, &le->metablob, targeti, 0, PREDIRTY_PRIMARY);           // targeti
  le->metablob.add_remote_dentry(dn, true, targeti->ino(), targeti->d_type());  // new remote
  // 目标计数变化通过原主目录项记入日志。
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, targeti);

  // do this after predirty_*, to avoid funky extra dnl arg
  dn->push_projected_linkage(targeti->ino(), targeti->d_type());

  journal_and_reply(mdr, targeti, dn, le,
		    new C_MDS_link_local_finish(this, mdr, dn, targeti, dnpv, tipv, adjust_realm));
}

// 日志完成后关联新名字与原 inode，并发布快照域变化。
void Server::_link_local_finish(const MDRequestRef& mdr, CDentry *dn, CInode *targeti,
				version_t dnpv, version_t tipv, bool adjust_realm)
{
  dout(10) << "_link_local_finish " << *dn << " to " << *targeti << dendl;

  // link and unlock the NEW dentry
  CDentry::linkage_t *dnl = dn->pop_projected_linkage();
  // 远程链接尚未指向缓存对象时才补上关联。
  if (!dnl->get_inode())
    dn->link_remote(dnl, targeti);
  dn->mark_dirty(dnpv, mdr->ls);

  // target inode
  // 对新名字标脏后再应用目标 inode 和父目录的投影。
  mdr->apply();

  MDRequestRef null_ref;
  // 将新增链接同步给持有该目录项的副本。
  mdcache->send_dentry_link(dn, null_ref);

  // 仅在本次改变快照域时更新受影响的客户端视图。
  if (adjust_realm) {
    int op = CEPH_SNAP_OP_SPLIT;
    mds->mdcache->send_snap_update(targeti, 0, op);
    mds->mdcache->do_realm_invalidate_and_update_notify(targeti, op);
  }

  // bump target popularity
  mds->balancer->hit_inode(targeti, META_POP_IWR);
  mds->balancer->hit_dir(dn->get_dir(), META_POP_IWR);

  // reply
  respond_to_request(mdr, 0);
}


// link / unlink remote

// 远程链接回调保留增删方向及目录项版本。
class C_MDS_link_remote_finish : public ServerLogContext {
  // 同一回调同时支持远程增加和移除链接。
  bool inc;
  // 本端拥有并负责写日志的名字。
  CDentry *dn;
  // 另一 rank 管理链接计数的目标对象。
  CInode *targeti;
  // 新增名字时用于标脏的预留目录项版本。
  version_t dpv;
public:
  C_MDS_link_remote_finish(Server *s, const MDRequestRef& r, bool i, CDentry *d, CInode *ti) :
    ServerLogContext(s, r), inc(i), dn(d), targeti(ti),
    dpv(d->get_projected_version()) {}
  // 日志完成后再根据增删方向调整缓存绑定。
  void finish(int r) override {
    ceph_assert(r == 0);
    server->_link_remote_finish(mdr, inc, dn, targeti, dpv);
  }
};

// 先让目标权威端准备链接计数，再由本端提交名字变更。
void Server::_link_remote(const MDRequestRef& mdr, bool inc, CDentry *dn, CInode *targeti)
{
  dout(10) << "_link_remote " 
	   << (inc ? "link ":"unlink ")
	   << *dn << " to " << *targeti << dendl;

  // 1. send LinkPrepare to dest (journal nlink++ prepare)
  mds_rank_t linkauth = targeti->authority().first;
  // 重入已取得见证时跳过远端请求，避免重复增减链接数。
  if (mdr->more()->witnessed.count(linkauth) == 0) {
    if (mds->is_cluster_degraded() &&
	!mds->mdsmap->is_clientreplay_or_active_or_stopping(linkauth)) {
      dout(10) << " targeti auth mds." << linkauth << " is not active" << dendl;
      // 对端尚未恢复且没有其他回包可唤醒时登记活动等待。
      if (mdr->more()->waiting_on_peer.empty())
	mds->wait_for_active_peer(linkauth, new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }

    dout(10) << " targeti auth must prepare nlink++/--" << dendl;
    int op;
    // 根据增删方向选择链接或解除链接准备消息。
    if (inc)
      op = MMDSPeerRequest::OP_LINKPREP;
    else 
      op = MMDSPeerRequest::OP_UNLINKPREP;
    auto req = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, op);
    targeti->set_object_info(req->get_object_info());
    req->op_stamp = mdr->get_op_stamp();
    // 解除远程链接可能改变快照域，随准备消息带上新域状态。
    if (auto& desti_srnode = mdr->more()->desti_srnode)
      encode(*desti_srnode, req->desti_snapbl);
    // 发送准备请求后等待确认，本轮尚不记录本地名字变更。
    mds->send_message_mds(req, linkauth);

    ceph_assert(mdr->more()->waiting_on_peer.count(linkauth) == 0);
    mdr->more()->waiting_on_peer.insert(linkauth);
    return;
  }
  dout(10) << " targeti auth has prepared nlink++/--" << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 2);

  if (auto& desti_srnode = mdr->more()->desti_srnode) {
    delete desti_srnode;
    desti_srnode = NULL;
  }

  mdr->set_mds_stamp(ceph_clock_now());

  // add to event
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, inc ? "link_remote":"unlink_remote");
  le->metablob.add_client_req(mdr->reqid, mdr->client_request->get_oldest_client_tid());
  if (!mdr->more()->witnessed.empty()) {
    dout(20) << " noting uncommitted_peers " << mdr->more()->witnessed << dendl;
    le->reqid = mdr->reqid;
    le->had_peers = true;
    // 把仍需提交确认的参与方和本地日志段关联。
    mdcache->add_uncommitted_leader(mdr->reqid, mdr->ls, mdr->more()->witnessed);
  }

  // 新增时统计加一，删除时减一并保留快照所需的旧绑定。
  if (inc) {
    dn->pre_dirty();
    mdcache->predirty_journal_parents(mdr, &le->metablob, targeti, dn->get_dir(), PREDIRTY_DIR, 1);
    le->metablob.add_remote_dentry(dn, true, targeti->ino(), targeti->d_type()); // new remote
    dn->push_projected_linkage(targeti->ino(), targeti->d_type());
  } else {
    dn->pre_dirty();
    mdcache->predirty_journal_parents(mdr, &le->metablob, targeti, dn->get_dir(), PREDIRTY_DIR, -1);
    // 旧名字置空之前保存历史快照仍可见的版本。
    mdcache->journal_cow_dentry(mdr.get(), &le->metablob, dn);
    le->metablob.add_null_dentry(dn, true);
    dn->push_projected_linkage();
  }

  // 删除不返回目标 inode，仍可把名字信息交给应答路径。
  journal_and_reply(mdr, (inc ? targeti : nullptr), dn, le,
		    new C_MDS_link_remote_finish(this, mdr, inc, dn, targeti));
}

// 本地日志完成后发布目录项变化并推进分布式提交。
void Server::_link_remote_finish(const MDRequestRef& mdr, bool inc,
				 CDentry *dn, CInode *targeti,
				 version_t dpv)
{
  dout(10) << "_link_remote_finish "
	   << (inc ? "link ":"unlink ")
	   << *dn << " to " << *targeti << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 3);

  // 主端写入完成与所有参与方提交完成分开记账。
  if (!mdr->more()->witnessed.empty())
    mdcache->logged_leader_update(mdr->reqid);

  // 新增从投影取得链接，删除则先解除旧的实际绑定。
  if (inc) {
    // link the new dentry
    CDentry::linkage_t *dnl = dn->pop_projected_linkage();
    if (!dnl->get_inode())
      dn->link_remote(dnl, targeti);
    dn->mark_dirty(dpv, mdr->ls);
  } else {
    // unlink main dentry
    dn->get_dir()->unlink_inode(dn);
    dn->pop_projected_linkage();
    dn->mark_dirty(dn->get_projected_version(), mdr->ls);  // dirty old dentry
  }

  // 目录项关联调整完毕后兑现父级投影。
  mdr->apply();

  MDRequestRef null_ref;
  // 按增删方向通知副本更新目录项缓存。
  if (inc)
    mdcache->send_dentry_link(dn, null_ref);
  else
    mdcache->send_dentry_unlink(dn, NULL, null_ref);
  
  // bump target popularity
  mds->balancer->hit_inode(targeti, META_POP_IWR);
  mds->balancer->hit_dir(dn->get_dir(), META_POP_IWR);

  // reply
  respond_to_request(mdr, 0);

  // 删除完成后尝试清掉已无绑定的新目录项。
  if (!inc)
    // removing a new dn?
    dn->get_dir()->try_remove_unlinked_dn(dn);
}


// remote linking/unlinking

// 参与方准备日志完成后应用目标变更并回复主端。
class C_MDS_PeerLinkPrep : public ServerLogContext {
  // 参与方负责修改链接数的权威 inode。
  CInode *targeti;
  // 标记准备阶段是否改变了目标的快照域。
  bool adjust_realm;
public:
  C_MDS_PeerLinkPrep(Server *s, const MDRequestRef& r, CInode *t, bool ar) :
    ServerLogContext(s, r), targeti(t), adjust_realm(ar) { }
  // 交回域变化标志，准备确认前先应用本端投影。
  void finish(int r) override {
    ceph_assert(r == 0);
    server->_logged_peer_link(mdr, targeti, adjust_realm);
  }
};

// 等待主端最终决定，按结果提交或撤销链接计数。
class C_MDS_PeerLinkCommit : public ServerContext {
  // 保留等待主端提交或中止的参与请求。
  MDRequestRef mdr;
  // 记录已准备增减链接数的目标，供决议阶段使用。
  CInode *targeti;
public:
  C_MDS_PeerLinkCommit(Server *s, const MDRequestRef& r, CInode *t) :
    ServerContext(s), mdr(r), targeti(t) { }
  // 主端中止时由该回调转入链接回滚。
  void finish(int r) override {
    server->_commit_peer_link(mdr, r, targeti);
  }
};

// 目标权威端准备链接计数投影并保存可逆的旧状态。
void Server::handle_peer_link_prep(const MDRequestRef& mdr)
{
  dout(10) << "handle_peer_link_prep " << *mdr
	   << " on " << mdr->peer_request->get_object_info()
	   << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 4);

  CInode *targeti = mdcache->get_inode(mdr->peer_request->get_object_info().ino);
  ceph_assert(targeti);
  dout(10) << "targeti " << *targeti << dendl;
  CDentry *dn = targeti->get_parent_dn();
  CDentry::linkage_t *dnl = dn->get_linkage();
  ceph_assert(dnl->is_primary());

  // 沿用主端的操作时间，便于回滚识别同一轮更新。
  mdr->set_op_stamp(mdr->peer_request->op_stamp);

  mdr->auth_pin(targeti);

  //ceph_abort();  // test hack: make sure leader can handle a peer that fails to prepare...
  ceph_assert(g_conf()->mds_kill_link_at != 5);

  // journal it
  mdr->ls = mdlog->get_current_segment();
  EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_link_prep", mdr->reqid, mdr->peer_to_mds,
				      EPeerUpdate::OP_PREPARE, EPeerUpdate::LINK);
  auto pi = dnl->get_inode()->project_inode(mdr);

  // update journaled target inode
  bool inc;
  bool adjust_realm = false;
  bool realm_projected = false;
  // 新增与删除对链接计数和快照域的影响相反。
  if (mdr->peer_request->get_op() == MMDSPeerRequest::OP_LINKPREP) {
    inc = true;
    pi.inode->nlink++;

    CDentry *target_pdn = targeti->get_projected_parent_dn();
    SnapRealm *target_realm = target_pdn->get_dir()->inode->find_snaprealm();
    // 非子卷的目标新增硬链接时可能需要切换到全局快照域。
    if (!target_realm->get_subvolume_ino() && !targeti->is_projected_snaprealm_global()) {
      sr_t *newsnap = targeti->project_snaprealm();
      targeti->mark_snaprealm_global(newsnap);
      targeti->record_snaprealm_parent_dentry(newsnap, target_realm, target_pdn, true);
      adjust_realm = true;
      realm_projected = true;
    }
  } else {
    inc = false;
    pi.inode->nlink--;
    if (targeti->is_projected_snaprealm_global()) {
      ceph_assert(mdr->peer_request->desti_snapbl.length());
      auto p = mdr->peer_request->desti_snapbl.cbegin();

      sr_t *newsnap = targeti->project_snaprealm();
      decode(*newsnap, p);

      // 最后一个名字删除后标记孤儿状态。
      if (pi.inode->nlink == 0)
	ceph_assert(!newsnap->is_parent_global());

      realm_projected = true;
    } else {
      ceph_assert(mdr->peer_request->desti_snapbl.length() == 0);
    }
  }

  link_rollback rollback;
  rollback.reqid = mdr->reqid;
  rollback.ino = targeti->ino();
  rollback.old_ctime = targeti->get_inode()->ctime;   // we hold versionlock xlock; no concorrent projections
  const auto& pf = targeti->get_parent_dn()->get_dir()->get_projected_fnode();
  rollback.old_dir_mtime = pf->fragstat.mtime;
  rollback.old_dir_rctime = pf->rstat.rctime;
  rollback.was_inc = inc;
  if (realm_projected) {
    if (targeti->snaprealm) {
      encode(true, rollback.snapbl);
      targeti->encode_snap_blob(rollback.snapbl);
    } else {
      encode(false, rollback.snapbl);
    }
  }
  encode(rollback, le->rollback);
  mdr->more()->rollback_bl = le->rollback;

  pi.inode->ctime = mdr->get_op_stamp();
  pi.inode->version = targeti->pre_dirty();

  dout(10) << " projected inode " << pi.inode->ino << " v " << pi.inode->version << dendl;

  // commit case
  mdcache->predirty_journal_parents(mdr, &le->commit, dnl->get_inode(), 0, PREDIRTY_SHALLOW|PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mdr.get(), &le->commit, targeti);
  // 登记未提交参与记录，使恢复流程能向主端核实结果。
  mdcache->add_uncommitted_peer(mdr->reqid, mdr->ls, mdr->peer_to_mds);

  // set up commit waiter
  // 在准备日志提交前安装最终决议回调。
  mdr->more()->peer_commit = new C_MDS_PeerLinkCommit(this, mdr, targeti);

  mdr->more()->peer_update_journaled = true;
  // 将准备日志与最终提交事件分开，前者完成只代表可以回复准备确认。
  submit_mdlog_entry(le, new C_MDS_PeerLinkPrep(this, mdr, targeti, adjust_realm),
                     mdr, __func__);
  mdlog->flush();
}

// 应用准备阶段投影，此时仍保留回滚所需信息。
void Server::_logged_peer_link(const MDRequestRef& mdr, CInode *targeti, bool adjust_realm)
{
  dout(10) << "_logged_peer_link " << *mdr
	   << " " << *targeti << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 6);

  // update the target
  mdr->apply();

  // hit pop
  mds->balancer->hit_inode(targeti, META_POP_IWR);

  // done.
  // 清掉已执行的准备消息，保留请求等待最终决议。
  mdr->reset_peer_request();

  if (adjust_realm) {
    int op = CEPH_SNAP_OP_SPLIT;
    mds->mdcache->send_snap_update(targeti, 0, op);
    mds->mdcache->do_realm_invalidate_and_update_notify(targeti, op);
  }

  // ack
  // 若等待日志期间已中止，则直接进入请求收尾而不再确认准备。
  if (!mdr->aborted) {
    auto reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_LINKPREPACK);
    mds->send_message_mds(reply, mdr->peer_to_mds);
  } else {
    dout(10) << " abort flag set, finishing" << dendl;
    mdcache->request_finish(mdr);
  }
}


// 参与方提交事件完成后统一发送最终确认。
struct C_MDS_CommittedPeer : public ServerLogContext {
  C_MDS_CommittedPeer(Server *s, const MDRequestRef& m) : ServerLogContext(s, m) {}
  // 提交记录安全后才允许向主端报告本端结束。
  void finish(int r) override {
    server->_committed_peer(mdr);
  }
};

// 主端同意时补写提交事件，否则从保留的回滚记录恢复。
void Server::_commit_peer_link(const MDRequestRef& mdr, int r, CInode *targeti)
{  
  dout(10) << "_commit_peer_link " << *mdr
	   << " r=" << r
	   << " " << *targeti << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 7);

  if (r == 0) {
    // drop our pins, etc.
    mdr->cleanup();

    // write a commit to the journal
    EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_link_commit", mdr->reqid, mdr->peer_to_mds,
					EPeerUpdate::OP_COMMIT, EPeerUpdate::LINK);
    // 提交日志完成前不能通知主端删除未决记录。
    submit_mdlog_entry(le, new C_MDS_CommittedPeer(this, mdr), mdr, __func__);
    mdlog->flush();
  } else {
    do_link_rollback(mdr->more()->rollback_bl, mdr->peer_to_mds, mdr);
  }
}

// 清除参与方未决状态并向主端发送提交确认。
void Server::_committed_peer(const MDRequestRef& mdr)
{
  dout(10) << "_committed_peer " << *mdr << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 8);

  bool assert_exist = mdr->more()->peer_update_journaled;
  mdcache->finish_uncommitted_peer(mdr->reqid, assert_exist);
  auto req = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_COMMITTED);
  // 通知主端后再次进入缓存收尾，此时决议回调已被取走。
  mds->send_message_mds(req, mdr->peer_to_mds);
  mdcache->request_finish(mdr);
}

// 携带回滚投影及待发送的快照域拆分通知跨越日志等待。
struct C_MDS_LoggedLinkRollback : public ServerLogContext {
  // 独立持有恢复旧状态的变更，即使没有在线请求也能完成。
  MutationRef mut;
  // 按客户端保存待发送的快照域拆分消息。
  map<client_t,ref_t<MClientSnap>> splits;
  C_MDS_LoggedLinkRollback(Server *s, MutationRef& m, const MDRequestRef& r,
			   map<client_t,ref_t<MClientSnap>>&& _splits) :
    ServerLogContext(s, r), mut(m), splits(std::move(_splits)) {
  }
  // 回滚事件完成后由服务端应用投影并发送所需通知。
  void finish(int r) override {
    server->_link_rollback_finish(mut, mdr, splits);
  }
};

// 以独立变更恢复链接计数和快照域，也可在恢复阶段执行。
void Server::do_link_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr)
{
  link_rollback rollback;
  auto p = rbl.cbegin();
  decode(rollback, p);

  dout(10) << "do_link_rollback on " << rollback.reqid 
	   << (rollback.was_inc ? " inc":" dec") 
	   << " ino " << rollback.ino
	   << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 9);

  mdcache->add_rollback(rollback.reqid, leader); // need to finish this update before resolve finishes
  ceph_assert(mdr || mds->is_resolve());

  MutationRef mut(new MutationImpl(nullptr, utime_t(), rollback.reqid));
  mut->ls = mds->mdlog->get_current_segment();

  CInode *in = mdcache->get_inode(rollback.ino);
  ceph_assert(in);
  dout(10) << " target is " << *in << dendl;
  ceph_assert(!in->is_projected());  // live peer request hold versionlock xlock.
  
  auto pi = in->project_inode(mut);
  pi.inode->version = in->pre_dirty();

  // parent dir rctime
  CDir *parent = in->get_projected_parent_dn()->get_dir();
  auto pf = parent->project_fnode(mut);
  pf->version = parent->pre_dirty();
  // 只有时间仍对应被撤销操作时才回退父目录时间，保留后续更新。
  if (pf->fragstat.mtime == pi.inode->ctime) {
    pf->fragstat.mtime = rollback.old_dir_mtime;
    if (pf->rstat.rctime == pi.inode->ctime)
      pf->rstat.rctime = rollback.old_dir_rctime;
    mut->add_updated_lock(&parent->get_inode()->filelock);
    mut->add_updated_lock(&parent->get_inode()->nestlock);
  }

  // inode
  pi.inode->ctime = rollback.old_ctime;
  // 按原操作方向反向修正链接计数。
  if (rollback.was_inc)
    pi.inode->nlink--;
  else
    pi.inode->nlink++;

  map<client_t,ref_t<MClientSnap>> splits;
  // 有旧快照域记录时按原先是否独立成域恢复关系。
  if (rollback.snapbl.length() && in->snaprealm) {
    bool hadrealm;
    auto p = rollback.snapbl.cbegin();
    decode(hadrealm, p);
    if (hadrealm) {
      if (!mds->is_resolve()) {
	sr_t *new_srnode = new sr_t();
	decode(*new_srnode, p);
	in->project_snaprealm(new_srnode);
      } else {
	decode(in->snaprealm->srnode, p);
      }
    } else {
      SnapRealm *realm = parent->get_inode()->find_snaprealm();
      if (!mds->is_resolve())
	mdcache->prepare_realm_merge(in->snaprealm, realm, splits);
      in->project_snaprealm(NULL);
    }
  }

  // journal it
  // 将恢复结果写成回滚事件，便于再次恢复时识别最终决定。
  EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_link_rollback", rollback.reqid, leader,
				      EPeerUpdate::OP_ROLLBACK, EPeerUpdate::LINK);
  le->commit.add_dir_context(parent);
  le->commit.add_dir(parent, true);
  le->commit.add_primary_dentry(in->get_projected_parent_dn(), 0, true);
  
  submit_mdlog_entry(le, new C_MDS_LoggedLinkRollback(this, mut, mdr, std::move(splits)),
                     mdr, __func__);
  mdlog->flush();
}

// 回滚日志完成后应用修正并结束仍在场的原请求。
void Server::_link_rollback_finish(MutationRef& mut, const MDRequestRef& mdr,
				   map<client_t,ref_t<MClientSnap>>& splits)
{
  dout(10) << "_link_rollback_finish" << dendl;

  ceph_assert(g_conf()->mds_kill_link_at != 10);

  // 先应用回滚投影，再向仍在线的客户端传播域变化。
  mut->apply();

  // 恢复裁决阶段与在线回滚使用不同的客户端通知时机。
  if (!mds->is_resolve())
    mdcache->send_snaps(splits);

  if (mdr)
    mdcache->request_finish(mdr);

  mdcache->finish_rollback(mut->reqid, mdr);

  mut->cleanup();
}


// 记录目标权威端已写准备日志，唤醒主请求继续本地阶段。
void Server::handle_peer_link_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &m)
{
  dout(10) << "handle_peer_link_prep_ack " << *mdr
	   << " " << *m << dendl;
  mds_rank_t from = mds_rank_t(m->get_source().num());

  ceph_assert(g_conf()->mds_kill_link_at != 11);

  // note peer
  mdr->more()->peers.insert(from);
  
  // witnessed!
  ceph_assert(mdr->more()->witnessed.count(from) == 0);
  mdr->more()->witnessed.insert(from);
  ceph_assert(!m->is_not_journaled());
  // 有对端日志参与后禁止走单机提前应答。
  mdr->more()->has_journaled_peers = true;
  
  // remove from waiting list
  ceph_assert(mdr->more()->waiting_on_peer.count(from));
  mdr->more()->waiting_on_peer.erase(from);

  ceph_assert(mdr->more()->waiting_on_peer.empty());

  // 参与方已准备，回到主请求时会跳过已见证的目标。
  dispatch_client_request(mdr);  // go again!
}





// UNLINK

// 删除名字时区分主链接迁入暂存区和远程链接计数减少。
void Server::handle_client_unlink(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  client_t client = mdr->get_client();

  // rmdir or unlink?
  bool rmdir = (req->get_op() == CEPH_MDS_OP_RMDIR);

  if (rmdir)
    mdr->disable_lock_cache();
  // 末级名字必须存在且由本请求独占。
  CDentry *dn = rdlock_path_xlock_dentry(mdr, false, true);
  if (!dn)
    return;

  CDentry::linkage_t *dnl = dn->get_linkage(client, mdr);
  ceph_assert(!dnl->is_null());
  CInode *in = dnl->get_inode();

  if (rmdir) {
    dout(7) << "handle_client_rmdir on " << *dn << dendl;
  } else {
    dout(7) << "handle_client_unlink on " << *dn << dendl;
  }
  dout(7) << "dn links to " << *in << dendl;

  // rmdir vs is_dir 
  if (in->is_dir()) {
    if (rmdir) {
      // do empty directory checks
      // 无锁快速检查只能提前判定非空，稍后仍要在锁下复核。
      if (_dir_is_nonempty_unlocked(mdr, in)) {
	respond_to_request(mdr, -ENOTEMPTY);
	return;
      }
    } else {
      dout(7) << "handle_client_unlink on dir " << *in << ", returning error" << dendl;
      respond_to_request(mdr, -EISDIR);
      return;
    }
  } else {
    // 普通文件不能通过删除目录操作移除。
    if (rmdir) {
      // unlink
      dout(7) << "handle_client_rmdir on non-dir " << *in << ", returning error" << dendl;
      respond_to_request(mdr, -ENOTDIR);
      return;
    }
  }

  CInode *diri = dn->get_dir()->get_inode();
  if ((!mdr->has_more() || mdr->more()->witnessed.empty())) {
    // 取得见证前检查父目录写权限，避免对端已准备后才拒绝。
    if (!check_access(mdr, diri, MAY_WRITE))
      return;
  }

  // -- create stray dentry? --
  CDentry *straydn = NULL;
  // 主链接消失后仍需安置 inode，先取得暂存名字。
  if (dnl->is_primary()) {
    straydn = prepare_stray_dentry(mdr, dnl->get_inode());
    if (!straydn)
      return;
    dout(10) << " straydn is " << *straydn << dendl;
  // 重试发现已变成远程链接时撤销原暂存项固定。
  } else if (mdr->straydn) {
    mdr->unpin(mdr->straydn);
    mdr->straydn = NULL;
  }

  // lock
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;

    // 链接计数和快照关系必须一起稳定，目录还需读稳内容。
    lov.add_xlock(&in->linklock);
    lov.add_xlock(&in->snaplock);
    if (in->is_dir())
      lov.add_rdlock(&in->filelock);   // to verify it's empty

    // 暂存目录要写入统计并独占接收名字。
    if (straydn) {
      lov.add_wrlock(&straydn->get_dir()->inode->filelock);
      lov.add_wrlock(&straydn->get_dir()->inode->nestlock);
      lov.add_xlock(&straydn->lock);
    }

    // 锁集合还包括暂存位置，未齐时不能移动原主链接。
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  // 取得目录文件锁后再次检查，避免漏掉并发创建。
  if (in->is_dir() &&
      _dir_is_nonempty(mdr, in)) {
    respond_to_request(mdr, -ENOTEMPTY);
    return;
  }

  if (straydn)
    straydn->first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;

  // 根据删除后的链接数和历史快照准备域关系变更。
  if (!mdr->more()->desti_srnode) {
    if (in->is_projected_snaprealm_global()) {
      sr_t *new_srnode = in->prepare_new_srnode(0);
      in->record_snaprealm_parent_dentry(new_srnode, nullptr, dn, dnl->is_primary());
      // dropping the last linkage or dropping the last remote linkage,
      // detch the inode from global snaprealm
      auto nlink = in->get_projected_inode()->nlink;
      if (nlink == 1 ||
	  (nlink == 2 && !dnl->is_primary() &&
	   !in->get_projected_parent_dir()->inode->is_stray()))
	in->clear_snaprealm_global(new_srnode);
      mdr->more()->desti_srnode = new_srnode;
    } else if (dnl->is_primary()) {
      // prepare snaprealm blob for peer request
      SnapRealm *realm = in->find_snaprealm();
      snapid_t follows = realm->get_newest_seq();
      if (in->snaprealm || follows + 1 > in->get_oldest_snap()) {
	sr_t *new_srnode = in->prepare_new_srnode(follows);
	in->record_snaprealm_past_parent(new_srnode, straydn->get_dir()->inode->find_snaprealm());
	mdr->more()->desti_srnode = new_srnode;
      }
    }
  }

  // yay!
  // 涉及子树根的目录删除需让其他相关 rank 见证。
  if (in->is_dir() && in->has_subtree_root_dirfrag()) {
    // subtree root auths need to be witnesses
    set<mds_rank_t> witnesses;
    in->list_replicas(witnesses);
    dout(10) << " witnesses " << witnesses << ", have " << mdr->more()->witnessed << dendl;

    // 逐个询问尚未见证且当前不在等待集合中的 rank。
    for (set<mds_rank_t>::iterator p = witnesses.begin();
	 p != witnesses.end();
	 ++p) {
      // 已完成和仍在等待的见证都不能重复发送。
      if (mdr->more()->witnessed.count(*p)) {
	dout(10) << " already witnessed by mds." << *p << dendl;
      } else if (mdr->more()->waiting_on_peer.count(*p)) {
	dout(10) << " already waiting on witness mds." << *p << dendl;      
      } else {
	if (!_rmdir_prepare_witness(mdr, *p, mdr->dn[0], straydn))
	  return;
      }
    }
    // 未收齐准备确认时不得提交本地删除。
    if (!mdr->more()->waiting_on_peer.empty())
      return;  // we're waiting for a witness.
  }

  // 仅单名字的主链接文件删除可在这里建立异步锁缓存。
  if (mds_allow_async_dirops && !rmdir && dnl->is_primary() && mdr->dn[0].size() == 1)
    mds->locker->create_lock_cache(mdr, diri);

  // ok!
  // 远程链接且目标由其他 rank 管理时复用远程减链接协议。
  if (dnl->is_remote() && !dnl->get_inode()->is_auth()) 
    _link_remote(mdr, false, dn, dnl->get_inode());
  else
    _unlink_local(mdr, dn, straydn);
}

// 将原目录项和可选暂存项带到本地删除完成点。
class C_MDS_unlink_local_finish : public ServerLogContext {
  // 原名字在日志完成时需要置空并标脏。
  CDentry *dn;
  // 只有移除主链接时才需要接收 inode 的暂存项。
  CDentry *straydn;
  // 记住本次删除预留的版本，避免使用后来投影的版本。
  version_t dnpv;  // deleted dentry
public:
  C_MDS_unlink_local_finish(Server *s, const MDRequestRef& r, CDentry *d, CDentry *sd) :
    ServerLogContext(s, r), dn(d), straydn(sd),
    dnpv(d->get_projected_version()) {}
  // 按提交时保存的版本完成删除，随后才释放名字锁。
  void finish(int r) override {
    ceph_assert(r == 0);
    server->_unlink_local_finish(mdr, dn, straydn, dnpv);
  }
};

// 将名字置空、目标链接数变化和暂存迁移组织成一次更新。
void Server::_unlink_local(const MDRequestRef& mdr, CDentry *dn, CDentry *straydn)
{
  dout(10) << "_unlink_local " << *dn << dendl;

  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  CInode *in = dnl->get_inode();


  // ok, let's do it.
  mdr->ls = mdlog->get_current_segment();

  // prepare log entry
  EUpdate *le = new EUpdate(mdlog, "unlink_local");
  le->metablob.add_client_req(mdr->reqid, mdr->client_request->get_oldest_client_tid());
  // 有见证者时保留主端未决记录直到收到提交确认。
  if (!mdr->more()->witnessed.empty()) {
    dout(20) << " noting uncommitted_peers " << mdr->more()->witnessed << dendl;
    le->reqid = mdr->reqid;
    le->had_peers = true;
    mdcache->add_uncommitted_leader(mdr->reqid, mdr->ls, mdr->more()->witnessed);
  }

  if (straydn) {
    ceph_assert(dnl->is_primary());
    straydn->push_projected_linkage(in);
  }

  // the unlinked dentry
  dn->pre_dirty();

  // 投影目标 inode，更新链接数和移除前路径。
  auto pi = in->project_inode(mdr);
  {
    std::string t;
    dn->make_path_string(t, true);
    dout(20) << " stray_prior_path = " << t << dendl;
    pi.inode->stray_prior_path = std::move(t);
  }
  pi.inode->version = in->pre_dirty();
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->change_attr++;
  pi.inode->nlink--;
  // 链接数降为零只标记孤儿，数据清理另行判断。
  if (pi.inode->nlink == 0)
    in->state_set(CInode::STATE_ORPHAN);

  if (mdr->more()->desti_srnode) {
    auto& desti_srnode = mdr->more()->desti_srnode;
    in->project_snaprealm(desti_srnode);
    desti_srnode = NULL;
  }

  if (straydn) {
    // will manually pop projected inode

    // primary link.  add stray dentry.
    // 主链接迁移同时从原父扣除并向暂存父增加统计。
    mdcache->predirty_journal_parents(mdr, &le->metablob, in, dn->get_dir(), PREDIRTY_PRIMARY|PREDIRTY_DIR, -1);
    mdcache->predirty_journal_parents(mdr, &le->metablob, in, straydn->get_dir(), PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);

    pi.inode->update_backtrace();
    le->metablob.add_primary_dentry(straydn, in, true, true);
  } else {
    // remote link.  update remote inode.
    // 删除远程名字只扣该目录项，目标元数据沿主链接写入。
    mdcache->predirty_journal_parents(mdr, &le->metablob, in, dn->get_dir(), PREDIRTY_DIR, -1);
    mdcache->predirty_journal_parents(mdr, &le->metablob, in, 0, PREDIRTY_PRIMARY);
    mdcache->journal_dirty_inode(mdr.get(), &le->metablob, in);
  }

  // 置空原名字前保留快照仍能引用的版本。
  mdcache->journal_cow_dentry(mdr.get(), &le->metablob, dn);
  le->metablob.add_null_dentry(dn, true);

  if (in->is_dir()) {
    dout(10) << " noting renamed (unlinked) dir ino " << in->ino() << " in metablob" << dendl;
    le->metablob.renamed_dirino = in->ino();
  }

  dn->push_projected_linkage();

  if (straydn) {
    ceph_assert(in->first <= straydn->first);
    in->first = straydn->first;
  }

  if (in->is_dir()) {
    ceph_assert(straydn);
    mdcache->project_subtree_rename(in, dn->get_dir(), straydn->get_dir());
  }

  // 成功应答携带已移除的名字，不再返回目标对象。
  journal_and_reply(mdr, 0, dn, le, new C_MDS_unlink_local_finish(this, mdr, dn, straydn));
}

// 删除日志完成后兑现暂存迁移并在放锁前评估清理资格。
void Server::_unlink_local_finish(const MDRequestRef& mdr,
				  CDentry *dn, CDentry *straydn,
				  version_t dnpv) 
{
  dout(10) << "_unlink_local_finish " << *dn << dendl;

  if (!mdr->more()->witnessed.empty())
    mdcache->logged_leader_update(mdr->reqid);

  CInode *strayin = NULL;
  bool hadrealm = false;
  // 需要迁入暂存区时先取得原快照域状态，防止切换父链后丢失依据。
  if (straydn) {
    // if there is newly created snaprealm, need to split old snaprealm's
    // inodes_with_caps. So pop snaprealm before linkage changes.
    strayin = dn->get_linkage()->get_inode();
    hadrealm = strayin->snaprealm ? true : false;
    strayin->early_pop_projected_snaprealm();
  }

  // unlink main dentry
  // 解除原有绑定再弹出空链接投影，使旧名字不再指向目标。
  dn->get_dir()->unlink_inode(dn);
  dn->pop_projected_linkage();
  dn->mark_dirty(dnpv, mdr->ls);

  // relink as stray?  (i.e. was primary link?)
  if (straydn) {
    dout(20) << " straydn is " << *straydn << dendl;
    // 弹出暂存位置的主链接投影，接管原来的 inode。
    straydn->pop_projected_linkage();
    mdcache->touch_dentry_bottom(straydn);
  }

  // 应用父级投影后再调整子树和快照域关系。
  mdr->apply();
  
  // 通知副本删除原名，同时传递可能的新暂存位置。
  mdcache->send_dentry_unlink(dn, straydn, mdr);
  
  if (straydn) {
    // update subtree map?
    if (strayin->is_dir())
      mdcache->adjust_subtree_after_rename(strayin, dn->get_dir(), true);

    // 出现新的独立域时通知客户端拆分原有快照视图。
    if (strayin->snaprealm && !hadrealm)
      mdcache->do_realm_invalidate_and_update_notify(strayin, CEPH_SNAP_OP_SPLIT, false);
  }

  // bump pop
  mds->balancer->hit_dir(dn->get_dir(), META_POP_IWR);

  // clean up ?
  // evaluate stray before dropping locks to avoid racing with
  // concurrent link/unlink requests that may modify nlink.
  // 仍持锁时通知缓存评估暂存项，避免并发增删链接改变判断。
  if (straydn && !straydn->get_projected_linkage()->is_null()) {
    // Tip off the MDCache that this dentry is a stray that
    // might be elegible for purge.
    mdcache->notify_stray(straydn);
  }

  // reply
  respond_to_request(mdr, 0);

  // removing a new dn?
  // 回包释放请求资源后尝试回收原来的空名字。
  dn->get_dir()->try_remove_unlinked_dn(dn);

  // Dev config injection point: crash the MDS after the unlink journal
  // callback has committed nlink and moved the inode to the stray dir,
  // but before CDir::commit has written the directory omap to RADOS.
  // This reproduces the stale remote dentry crash in _eval_stray_remote
  // on recovery (tracker 62663).
  //
  // Test procedure (hardlink scenario):
  //   1. set mds_kill_after_unlink_finish = true
  //   2. create a file with primary + remote hardlinks (nlink >= 2)
  //   3. unlink the primary → nlink drops to 1, MDS crashes
  //   4. restart MDS → journal replay restores nlink=1 + stray location,
  //      stale type-'L' remote dentry on disk triggers eval_remote →
  //      _eval_stray_remote(nlink=1) → reintegrates; FS is healthy
  //   5. set mds_kill_after_unlink_finish = true again
  //   6. unlink the remaining primary link → nlink drops to 0, MDS crashes
  //   7. restart MDS → nlink=0 stray is purged; verify FS functional
  if (unlikely(g_conf()->mds_kill_after_unlink_finish)) {
    ceph_abort_msg(
        "mds_kill_after_unlink_finish is set; "
        "the nlink==0 commit was applied and the MDS will now crash. "
        "On recovery, any stale remote dentries still on disk will "
        "trigger the _eval_stray_remote path to verify the fix.");
  }
}

// 构造目录删除见证消息并登记尚未回应的 rank。
bool Server::_rmdir_prepare_witness(const MDRequestRef& mdr, mds_rank_t who, vector<CDentry*>& trace, CDentry *straydn)
{
  if (mds->is_cluster_degraded() &&
      !mds->mdsmap->is_clientreplay_or_active_or_stopping(who)) {
    dout(10) << "_rmdir_prepare_witness mds." << who << " is not active" << dendl;
    if (mdr->more()->waiting_on_peer.empty())
      // 对端未就绪时由活动状态变化重新唤醒主请求。
      mds->wait_for_active_peer(who, new C_MDS_RetryRequest(mdcache, mdr));
    return false;
  }
  
  dout(10) << "_rmdir_prepare_witness mds." << who << dendl;
  auto req = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RMDIRPREP);
  req->srcdnpath = filepath(trace.front()->get_dir()->ino());
  // 将源路径和暂存位置一起传给见证方重建迁移。
  for (auto dn : trace)
    req->srcdnpath.push_dentry(dn->get_name());
  // 对见证方编码暂存项副本，保证它能在删除原名后重新连接目录。
  mdcache->encode_replica_stray(straydn, who, req->straybl);
  if (mdr->more()->desti_srnode)
    encode(*mdr->more()->desti_srnode, req->desti_snapbl);

  req->op_stamp = mdr->get_op_stamp();
  mds->send_message_mds(req, who);
  
  ceph_assert(mdr->more()->waiting_on_peer.count(who) == 0);
  // 以参与方 rank 登记等待，后续重入不得重复发送。
  mdr->more()->waiting_on_peer.insert(who);
  return true;
}

// 准备日志回调保存原目录项与暂存目录项。
struct C_MDS_PeerRmdirPrep : public ServerLogContext {
  // 同时保留迁移前的源名字和迁移后的暂存名字。
  CDentry *dn, *straydn;
  C_MDS_PeerRmdirPrep(Server *s, const MDRequestRef& r, CDentry *d, CDentry *st)
    : ServerLogContext(s, r), dn(d), straydn(st) {}
  // 日志完成时才能向主端确认持久准备已完成。
  void finish(int r) override {
    server->_logged_peer_rmdir(mdr, dn, straydn);
  }
};

// 主端决议到达后依据结果处理暂存目录。
struct C_MDS_PeerRmdirCommit : public ServerContext {
  // 关联主端决定和此前准备的参与状态。
  MDRequestRef mdr;
  // 暂存位置用于提交时清理脏状态或中止时恢复绑定。
  CDentry *straydn;
  C_MDS_PeerRmdirCommit(Server *s, const MDRequestRef& r, CDentry *sd)
    : ServerContext(s), mdr(r), straydn(sd) { }
  // 最终决定由缓存结束请求时传入。
  void finish(int r) override {
    server->_commit_peer_rmdir(mdr, r, straydn);
  }
};

// 见证方定位原目录，准备把本地子树关系移往暂存区。
void Server::handle_peer_rmdir_prep(const MDRequestRef& mdr)
{
  dout(10) << "handle_peer_rmdir_prep " << *mdr
	   << " " << mdr->peer_request->srcdnpath
	   << " to " << mdr->peer_request->destdnpath
	   << dendl;

  vector<CDentry*> trace;
  filepath srcpath(mdr->peer_request->srcdnpath);
  dout(10) << " src " << srcpath << dendl;
  CInode *in;
  CF_MDS_RetryRequestFactory cf(mdcache, mdr, false);
  int r = mdcache->path_traverse(mdr, cf, srcpath,
				 MDS_TRAVERSE_DISCOVER | MDS_TRAVERSE_PATH_LOCKED,
				 &trace, &in);
  if (r > 0) return;
  // 源路径基准失效时向对端查找，找到后重试参与请求。
  if (r == -ESTALE) {
    mdcache->find_ino_peers(srcpath.get_ino(), new C_MDS_RetryRequest(mdcache, mdr),
			    mdr->peer_to_mds, true);
    return;
  }
  ceph_assert(r == 0);
  CDentry *dn = trace.back();
  dout(10) << " dn " << *dn << dendl;
  mdr->pin(dn);

  ceph_assert(mdr->straydn);
  CDentry *straydn = mdr->straydn;
  dout(10) << " straydn " << *straydn << dendl;
  
  mdr->set_op_stamp(mdr->peer_request->op_stamp);

  rmdir_rollback rollback;
  rollback.reqid = mdr->reqid;
  rollback.src_dir = dn->get_dir()->dirfrag();
  rollback.src_dname = dn->get_name();
  rollback.dest_dir = straydn->get_dir()->dirfrag();
  rollback.dest_dname = straydn->get_name();
  // 保存旧快照域状态供主端中止时恢复。
  if (mdr->peer_request->desti_snapbl.length()) {
    if (in->snaprealm) {
      encode(true, rollback.snapbl);
      in->encode_snap_blob(rollback.snapbl);
    } else {
      encode(false, rollback.snapbl);
    }
  }
  encode(rollback, mdr->more()->rollback_bl);
  // FIXME: rollback snaprealm
  dout(20) << " rollback is " << mdr->more()->rollback_bl.length() << " bytes" << dendl;

  // set up commit waiter
  mdr->more()->peer_commit = new C_MDS_PeerRmdirCommit(this, mdr, straydn);

  straydn->push_projected_linkage(in);
  dn->push_projected_linkage();

  ceph_assert(straydn->first >= in->first);
  in->first = straydn->first;

  // 本端没有该目录的权威子树根时可直接更新缓存并确认。
  if (!in->has_subtree_root_dirfrag(mds->get_nodeid())) {
    dout(10) << " no auth subtree in " << *in << ", skipping journal" << dendl;
    _logged_peer_rmdir(mdr, dn, straydn);
    return;
  }

  mdr->ls = mdlog->get_current_segment();
  EPeerUpdate *le =  new EPeerUpdate(mdlog, "peer_rmdir", mdr->reqid, mdr->peer_to_mds,
				       EPeerUpdate::OP_PREPARE, EPeerUpdate::RMDIR);
  le->rollback = mdr->more()->rollback_bl;

  le->commit.add_dir_context(straydn->get_dir());
  le->commit.add_primary_dentry(straydn, in, true);
  // peer: no need to journal original dentry

  dout(10) << " noting renamed (unlinked) dir ino " << in->ino() << " in metablob" << dendl;
  le->commit.renamed_dirino = in->ino();

  mdcache->project_subtree_rename(in, dn->get_dir(), straydn->get_dir());
  // 需要记录子树变化时登记未提交参与记录。
  mdcache->add_uncommitted_peer(mdr->reqid, mdr->ls, mdr->peer_to_mds);

  mdr->more()->peer_update_journaled = true;
  submit_mdlog_entry(le, new C_MDS_PeerRmdirPrep(this, mdr, dn, straydn),
                     mdr, __func__);
  mdlog->flush();
}

// 应用见证方目录迁移并告知主端本次是否写过准备日志。
void Server::_logged_peer_rmdir(const MDRequestRef& mdr, CDentry *dn, CDentry *straydn)
{
  dout(10) << "_logged_peer_rmdir " << *mdr << " on " << *dn << dendl;
  CInode *in = dn->get_linkage()->get_inode();

  bool new_realm;
  if (mdr->peer_request->desti_snapbl.length()) {
    new_realm = !in->snaprealm;
    in->decode_snap_blob(mdr->peer_request->desti_snapbl);
    ceph_assert(in->snaprealm);
  } else {
    new_realm = false;
  }

  // update our cache now, so we are consistent with what is in the journal
  // when we journal a subtree map
  dn->get_dir()->unlink_inode(dn);
  straydn->pop_projected_linkage();
  dn->pop_projected_linkage();

  mdcache->adjust_subtree_after_rename(in, dn->get_dir(), mdr->more()->peer_update_journaled);

  if (new_realm)
      mdcache->do_realm_invalidate_and_update_notify(in, CEPH_SNAP_OP_SPLIT, false);

  // done.
  mdr->reset_peer_request();
  mdr->straydn = 0;

  // 中止已到达时跳过准备确认，直接走决议收尾。
  if (!mdr->aborted) {
    auto reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RMDIRPREPACK);
    // 未记日志的确认显式带标志，主端可据此判断提前应答条件。
    if (!mdr->more()->peer_update_journaled)
      reply->mark_not_journaled();
    mds->send_message_mds(reply, mdr->peer_to_mds);
  } else {
    dout(10) << " abort flag set, finishing" << dendl;
    mdcache->request_finish(mdr);
  }
}

// 汇总目录删除准备确认，最后一份到达后重新分派。
void Server::handle_peer_rmdir_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack)
{
  dout(10) << "handle_peer_rmdir_prep_ack " << *mdr
	   << " " << *ack << dendl;

  mds_rank_t from = mds_rank_t(ack->get_source().num());

  mdr->more()->peers.insert(from);
  mdr->more()->witnessed.insert(from);
  // 只有实际记过日志的参与方才设置日志参与标志。
  if (!ack->is_not_journaled())
    mdr->more()->has_journaled_peers = true;

  // remove from waiting list
  ceph_assert(mdr->more()->waiting_on_peer.count(from));
  mdr->more()->waiting_on_peer.erase(from);

  // 最后一份回复到达时重新分派目录移除请求。
  if (mdr->more()->waiting_on_peer.empty())
    dispatch_client_request(mdr);  // go again!
  else 
    dout(10) << "still waiting on peers " << mdr->more()->waiting_on_peer << dendl;
}

// 目录删除按主端决议以及本端是否记过准备日志分别收尾。
void Server::_commit_peer_rmdir(const MDRequestRef& mdr, int r, CDentry *straydn)
{
  dout(10) << "_commit_peer_rmdir " << *mdr << " r=" << r << dendl;

  if (r == 0) {
    if (mdr->more()->peer_update_journaled) {
      CInode *strayin = straydn->get_projected_linkage()->get_inode();
      if (strayin && !strayin->snaprealm)
	mdcache->clear_dirty_bits_for_stray(strayin);
    }

    mdr->cleanup();

    // 有持久准备记录才需追加提交事件。
    if (mdr->more()->peer_update_journaled) {
      // write a commit to the journal
      EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_rmdir_commit", mdr->reqid,
					  mdr->peer_to_mds, EPeerUpdate::OP_COMMIT,
					  EPeerUpdate::RMDIR);
      submit_mdlog_entry(le, new C_MDS_CommittedPeer(this, mdr), mdr, __func__);
      mdlog->flush();
    } else {
      // 缓存见证没有持久准备记录，可直接通知主端提交结束。
      _committed_peer(mdr);
    }
  } else {
    // abort
    // 主端中止时用预先保存的目录关联执行回滚。
    do_rmdir_rollback(mdr->more()->rollback_bl, mdr->peer_to_mds, mdr);
  }
}

// 日志回调保留原请求号，恢复期间可以没有在线请求。
struct C_MDS_LoggedRmdirRollback : public ServerLogContext {
  // 用原事务号关联恢复等待，即使在线请求已消失。
  metareqid_t reqid;
  // 需要重新接回主链接的原目录项。
  CDentry *dn;
  // 需要解除临时绑定的暂存目录项。
  CDentry *straydn;
  C_MDS_LoggedRmdirRollback(Server *s, const MDRequestRef& m, metareqid_t mr, CDentry *d, CDentry *st)
    : ServerLogContext(s, m), reqid(mr), dn(d), straydn(st) {}
  // 回滚写入完成后同时修复两处缓存绑定。
  void finish(int r) override {
    server->_rmdir_rollback_finish(mdr, reqid, dn, straydn);
  }
};

// 还原原名字和暂存名字的绑定及目录快照域。
void Server::do_rmdir_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr)
{
  // unlink the other rollback methods, the rmdir rollback is only
  // needed to record the subtree changes in the journal for inode
  // replicas who are auth for empty dirfrags.  no actual changes to
  // the file system are taking place here, so there is no Mutation.

  rmdir_rollback rollback;
  auto p = rbl.cbegin();
  decode(rollback, p);
  
  dout(10) << "do_rmdir_rollback on " << rollback.reqid << dendl;
  mdcache->add_rollback(rollback.reqid, leader); // need to finish this update before resolve finishes
  ceph_assert(mdr || mds->is_resolve());

  CDir *dir = mdcache->get_dirfrag(rollback.src_dir);
  if (!dir)
    dir = mdcache->get_dirfrag(rollback.src_dir.ino, rollback.src_dname);
  ceph_assert(dir);
  CDentry *dn = dir->lookup(rollback.src_dname);
  ceph_assert(dn);
  dout(10) << " dn " << *dn << dendl;
  CDir *straydir = mdcache->get_dirfrag(rollback.dest_dir);
  ceph_assert(straydir);
  CDentry *straydn = straydir->lookup(rollback.dest_dname);
  ceph_assert(straydn);
  dout(10) << " straydn " << *straydn << dendl;
  CInode *in = straydn->get_linkage()->get_inode();

  dn->push_projected_linkage(in);
  straydn->push_projected_linkage();

  if (rollback.snapbl.length() && in->snaprealm) {
    bool hadrealm;
    auto p = rollback.snapbl.cbegin();
    decode(hadrealm, p);
    if (hadrealm) {
      decode(in->snaprealm->srnode, p);
    } else {
      in->snaprealm->merge_to(dir->get_inode()->find_snaprealm());
    }
  }

  // 纯缓存准备无需补写回滚日志，可立即应用逆向变更。
  if (mdr && !mdr->more()->peer_update_journaled) {
    ceph_assert(!in->has_subtree_root_dirfrag(mds->get_nodeid()));

    _rmdir_rollback_finish(mdr, rollback.reqid, dn, straydn);
    return;
  }


  EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_rmdir_rollback", rollback.reqid, leader,
				      EPeerUpdate::OP_ROLLBACK, EPeerUpdate::RMDIR);
  
  le->commit.add_dir_context(dn->get_dir());
  le->commit.add_primary_dentry(dn, in, true);
  // peer: no need to journal straydn
  
  dout(10) << " noting renamed (unlinked) dir ino " << in->ino() << " in metablob" << dendl;
  le->commit.renamed_dirino = in->ino();

  mdcache->project_subtree_rename(in, straydn->get_dir(), dn->get_dir());

  submit_mdlog_entry(le,
                     new C_MDS_LoggedRmdirRollback(this, mdr,rollback.reqid,
                                                   dn, straydn),
                     mdr, __func__);
  mdlog->flush();
}

// 兑现恢复后的两个链接并校正子树边界。
void Server::_rmdir_rollback_finish(const MDRequestRef& mdr, metareqid_t reqid, CDentry *dn, CDentry *straydn)
{
  dout(10) << "_rmdir_rollback_finish " << reqid << dendl;

  straydn->get_dir()->unlink_inode(straydn);
  dn->pop_projected_linkage();
  straydn->pop_projected_linkage();

  CInode *in = dn->get_linkage()->get_inode();
  mdcache->adjust_subtree_after_rename(in, straydn->get_dir(),
				       !mdr || mdr->more()->peer_update_journaled);

  // 裁决阶段可能不再需要暂存目录所在的副本子树。
  if (mds->is_resolve()) {
    CDir *root = mdcache->get_subtree_root(straydn->get_dir());
    mdcache->try_trim_non_auth_subtree(root);
  }

  if (mdr)
    mdcache->request_finish(mdr);

  mdcache->finish_rollback(reqid, mdr);
}


/** _dir_is_nonempty[_unlocked]
 *
 * check if a directory is non-empty (i.e. we can rmdir it).
 *
 * the unlocked varient this is a fastpath check.  we can't really be
 * sure until we rdlock the filelock.
 */
// 无锁检查返回假只表示未发现非空证据。
bool Server::_dir_is_nonempty_unlocked(const MDRequestRef& mdr, CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;
  ceph_assert(in->is_auth());

  // 缓存锁下可能有异步增删尚未汇总，不能依赖当前统计。
  if (in->filelock.is_cached())
    return false; // there can be pending async create/unlink. don't know.
  if (in->snaprealm && in->snaprealm->srnode.snaps.size())
    return true; // in a snapshot!

  auto&& ls = in->get_dirfrags();
  // 只用本端权威分片的投影统计提前判定非空。
  for (const auto& dir : ls) {
    // is the frag obviously non-empty?
    if (dir->is_auth()) {
      if (dir->get_projected_fnode()->fragstat.size()) {
	dout(10) << __func__ << " dirstat has "
		 << dir->get_projected_fnode()->fragstat.size() << " items " << *dir << dendl;
	return true;
      }
    }
  }

  return false;
}

// 从目录最早可见快照开始查找仍覆盖该目录的快照。
bool Server::_dir_has_snaps(const MDRequestRef& mdr, CInode *diri)
{
  dout(10) << __func__ << ": " << *diri << dendl;
  ceph_assert(diri->is_auth());
  ceph_assert(diri->snaplock.can_read(mdr->get_client()));

  SnapRealm *realm = diri->find_snaprealm();
  auto& snaps = realm->get_snaps();
  auto it = snaps.lower_bound(diri->get_oldest_snap());
  return it != snaps.end();
}

// 文件锁可读时核对分片统计与目录汇总，避免把缺失分片当空目录。
bool Server::_dir_is_nonempty(const MDRequestRef& mdr, CInode *in)
{
  dout(10) << "dir_is_nonempty " << *in << dendl;
  ceph_assert(in->is_auth());
  ceph_assert(in->filelock.can_read(mdr->get_client()));

  frag_info_t dirstat;
  version_t dirstat_version = in->get_projected_inode()->dirstat.version;

  auto&& ls = in->get_dirfrags();
  for (const auto& dir : ls) {
    const auto& pf = dir->get_projected_fnode();
    if (pf->fragstat.size()) {
      dout(10) << "dir_is_nonempty dirstat has "
	       << pf->fragstat.size() << " items " << *dir << dendl;
      return true;
    }

    // 已记账版本匹配时采用已汇总值，其他版本使用当前分片统计。
    if (pf->accounted_fragstat.version == dirstat_version)
      dirstat.add(pf->accounted_fragstat);
    else
      dirstat.add(pf->fragstat);
  }

  // 汇总值对不上也按非空处理，不能据此删除目录。
  return dirstat.size() != in->get_projected_inode()->dirstat.size();
}


// ======================================================


// 主端重命名完成回调同时保留源、目标及可选暂存名字。
class C_MDS_rename_finish : public ServerLogContext {
  // 原名字在应用阶段变为空链接。
  CDentry *srcdn;
  // 新名字接管源对象，可能替换原有目标。
  CDentry *destdn;
  // 可选暂存名字接收被覆盖的主链接。
  CDentry *straydn;
public:
  C_MDS_rename_finish(Server *s, const MDRequestRef& r,
		      CDentry *sdn, CDentry *ddn, CDentry *stdn) :
    ServerLogContext(s, r),
    srcdn(sdn), destdn(ddn), straydn(stdn) { }
  // 主端日志提交后把三处目录项交给统一改名收尾。
  void finish(int r) override {
    ceph_assert(r == 0);
    server->_rename_finish(mdr, srcdn, destdn, straydn);
  }
};


/** handle_client_rename
 *
 * rename leader is the destdn auth.  this is because cached inodes
 * must remain connected.  thus, any replica of srci, must also
 * replicate destdn, and possibly straydn, so that srci (and
 * destdn->inode) remain connected during the rename.
 *
 * to do this, we freeze srci, then leader (destdn auth) verifies that
 * all other nodes have also replciated destdn and straydn.  note that
 * destdn replicas need not also replicate srci.  this only works when 
 * destdn is leader.
 */
// 目标目录项权威端协调双路径锁、覆盖目标和跨 rank 见证，再记录重命名。
void Server::handle_client_rename(const MDRequestRef& mdr)
{
  const auto& req = mdr->client_request;
  dout(7) << "handle_client_rename " << *req << dendl;

  // a real forward happens while traversing the paths, before they are locked.
  // A request from an mds is dropped, not sent on, so the target rank is only
  // logged.
  if (req->get_source().is_mds() &&
      !(mdr->locking_state & MutationImpl::PATH_LOCKED) &&
      g_conf().get_val<bool>("mds_inject_rename_forward")) {
    dout(5) << " injecting a forward of a rename from mds" << dendl;
    mdcache->request_forward(mdr, req->get_source().num());
    return;
  }

  filepath destpath = req->get_filepath();
  filepath srcpath = req->get_filepath2();
  // 特殊路径分量不能作为可移动的普通名字。
  if (srcpath.is_last_dot_or_dotdot() || destpath.is_last_dot_or_dotdot()) {
    respond_to_request(mdr, -EBUSY);
    return;
  }

  if (req->get_alternate_name().size() > alternate_name_max) {
    dout(10) << " alternate_name longer than " << alternate_name_max << dendl;
    respond_to_request(mdr, -ENAMETOOLONG);
    return;
  }

  // 两个名字均须独占，辅助函数按目标在前的顺序返回。
  auto [destdn, srcdn] = rdlock_two_paths_xlock_destdn(mdr, true);
  if (!destdn)
    return;

  dout(10) << " destdn " << *destdn << dendl;
  CDir *destdir = destdn->get_dir();
  ceph_assert(destdir->is_auth());
  CDentry::linkage_t *destdnl = destdn->get_projected_linkage();

  dout(10) << " srcdn " << *srcdn << dendl;
  CDir *srcdir = srcdn->get_dir();
  CDentry::linkage_t *srcdnl = srcdn->get_projected_linkage();
  CInode *srci = srcdnl->get_inode();
  dout(10) << " srci " << *srci << dendl;

  if (!can_handle_charmap(mdr, destdn)) {
    return;
  }

  // -- some sanity checks --
  // 两条路径已指向同一目录项时无需日志更新。
  if (destdn == srcdn) {
    dout(7) << "rename src=dest, noop" << dendl;
    respond_to_request(mdr, 0);
    return;
  }

  // dest a child of src?
  // e.g. mv /usr /usr/foo
  // 按投影祖先关系拒绝把目录移到自己的子树内。
  if (srci->is_dir() && srci->is_projected_ancestor_of(destdir->get_inode())) {
    dout(7) << "cannot rename item to be a child of itself" << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // is this a stray migration, reintegration or merge? (sanity checks!)
  if (mdr->reqid.name.is_mds() &&
      !(MDS_INO_IS_STRAY(srcpath.get_ino()) &&
	MDS_INO_IS_STRAY(destpath.get_ino())) &&
      !(destdnl->is_remote() &&
	destdnl->get_remote_ino() == srci->ino())) {
    respond_to_request(mdr, -EINVAL);  // actually, this won't reply, but whatev.
    return;
  }

  CInode *oldin = 0;
  // 覆盖前先取得已有目标，必要时等待远程链接解析。
  if (!destdnl->is_null()) {
    //dout(10) << "dest dn exists " << *destdn << dendl;
    oldin = mdcache->get_dentry_inode(destdn, mdr, true);
    if (!oldin) return;
    dout(10) << " oldin " << *oldin << dendl;

    // non-empty dir? do trivial fast unlocked check, do another check later with read locks
    if (oldin->is_dir() && _dir_is_nonempty_unlocked(mdr, oldin)) {
      respond_to_request(mdr, -ENOTEMPTY);
      return;
    }

    // mv /some/thing /to/some/existing_other_thing
    // 源和已有目标的目录类型必须相容。
    if (oldin->is_dir() && !srci->is_dir()) {
      respond_to_request(mdr, -EISDIR);
      return;
    }
    if (!oldin->is_dir() && srci->is_dir()) {
      respond_to_request(mdr, -ENOTDIR);
      return;
    }
    // 普通名字已指向同一 inode 时成功返回，暂存区回迁仍需合并链接。
    if (srci == oldin && !srcdir->inode->is_stray()) {
      respond_to_request(mdr, 0);  // no-op.  POSIX makes no sense.
      return;
    }
    // 覆盖不能悄悄改变目标已有的备用名。
    if (destdn->get_alternate_name() != req->get_alternate_name()) {
      /* the dentry exists but the alternate_names do not match, fail... */
      respond_to_request(mdr, -EINVAL);
      return;
    }
  }

  vector<CDentry*>& srctrace = mdr->dn[1];
  vector<CDentry*>& desttrace = mdr->dn[0];

  // src+dest traces _must_ share a common ancestor for locking to prevent orphans
  // 跨父目录时向上补齐两条轨迹，内部暂存回迁有单独规则。
  if (destpath.get_ino() != srcpath.get_ino() &&
      !(req->get_source().is_mds() &&
	MDS_INO_IS_STRAY(srcpath.get_ino()))) {  // <-- mds 'rename' out of stray dir is ok!
    CInode *srcbase = srctrace[0]->get_dir()->get_inode();
    CInode *destbase = desttrace[0]->get_dir()->get_inode();
    // ok, extend srctrace toward root until it is an ancestor of desttrace.
    // 先找到也覆盖目标路径的源端祖先。
    while (srcbase != destbase &&
	   !srcbase->is_projected_ancestor_of(destbase)) {
      CDentry *pdn = srcbase->get_projected_parent_dn();
      srctrace.insert(srctrace.begin(), pdn);
      dout(10) << "rename prepending srctrace with " << *pdn << dendl;
      srcbase = pdn->get_dir()->get_inode();
    }

    // then, extend destpath until it shares the same parent inode as srcpath.
    // 再把目标路径补到同一个祖先，供见证方稳定两端关系。
    while (destbase != srcbase) {
      CDentry *pdn = destbase->get_projected_parent_dn();
      desttrace.insert(desttrace.begin(), pdn);
      dout(10) << "rename prepending desttrace with " << *pdn << dendl;
      destbase = pdn->get_dir()->get_inode();
    }
    dout(10) << "rename src and dest traces now share common ancestor " << *destbase << dendl;
  }


  bool linkmerge = srcdnl->get_inode() == destdnl->get_inode();
  if (linkmerge)
    dout(10) << " this is a link merge" << dendl;

  // -- create stray dentry? --
  CDentry *straydn = NULL;
  // 仅覆盖不同对象的主链接时需要为旧目标准备暂存位置。
  if (destdnl->is_primary() && !linkmerge) {
    straydn = prepare_stray_dentry(mdr, destdnl->get_inode());
    if (!straydn)
      return;
    dout(10) << " straydn is " << *straydn << dendl;
  } else if (mdr->straydn) {
    mdr->unpin(mdr->straydn);
    mdr->straydn = NULL;
  }


  // -- locks --
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;

    // we need to update srci's ctime.  xlock its least contended lock to do that...
    // 对源 inode 的链接计数和快照关系加独占锁。
    lov.add_xlock(&srci->linklock);
    lov.add_xlock(&srci->snaplock);

    if (oldin) {
      // xlock oldin (for nlink--)
      // 被覆盖对象同样需要保护，目录还需在读锁下判空。
      lov.add_xlock(&oldin->linklock);
      lov.add_xlock(&oldin->snaplock);
      if (oldin->is_dir()) {
	ceph_assert(srci->is_dir());
	lov.add_rdlock(&oldin->filelock);   // to verify it's empty

	// adjust locking order?
	int cmp = mdr->compare_paths();
	// 目录按路径及号码排序，非目录按号码排序，避免反向操作互锁。
	if (cmp < 0 || (cmp == 0 && oldin->ino() < srci->ino()))
	  std::reverse(lov.begin(), lov.end());
      } else {
	ceph_assert(!srci->is_dir());
	// adjust locking order;
	if (srci->ino() > oldin->ino())
	  std::reverse(lov.begin(), lov.end());
      }
    }

    // straydn?
    // 暂存名字和其父目录统计也必须进入本轮锁集合。
    if (straydn) {
      lov.add_wrlock(&straydn->get_dir()->inode->filelock);
      lov.add_wrlock(&straydn->get_dir()->inode->nestlock);
      lov.add_xlock(&straydn->lock);
    }

    CInode *auth_pin_freeze = !srcdn->is_auth() && srcdnl->is_primary() ? srci : nullptr;
    // 远端主链接转移时把冻结目标一并交给 Locker。
    if (!mds->locker->acquire_locks(mdr, lov, auth_pin_freeze))
      return;

    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  if (linkmerge)
    ceph_assert(srcdir->inode->is_stray() && srcdnl->is_primary() && destdnl->is_remote());

  // 在任何见证者准备之前检查双方权限和目标容量。
  if ((!mdr->has_more() || mdr->more()->witnessed.empty())) {
    if (!check_access(mdr, srcdir->get_inode(), MAY_WRITE))
      return;

    if (!check_access(mdr, destdn->get_dir()->get_inode(), MAY_WRITE))
      return;

    if (!linkmerge && !check_fragment_space(mdr, destdn->get_dir()))
      return;

    if (!linkmerge && !check_dir_max_entries(mdr, destdn->get_dir()))
      return;

    if (!check_access(mdr, srci, MAY_WRITE))
      return;
  }

  // with read lock, really verify oldin is empty
  // 锁齐后重新判空，早先的快速检查不能排除并发插入。
  if (oldin &&
      oldin->is_dir() &&
      _dir_is_nonempty(mdr, oldin)) {
    respond_to_request(mdr, -ENOTEMPTY);
    return;
  }

  /* project_snaprealm_past_parent() will do this job
   *
  // moving between snaprealms?
  if (srcdnl->is_primary() && srci->is_multiversion() && !srci->snaprealm) {
    SnapRealm *srcrealm = srci->find_snaprealm();
    SnapRealm *destrealm = destdn->get_dir()->inode->find_snaprealm();
    if (srcrealm != destrealm &&
	(srcrealm->get_newest_seq() + 1 > srcdn->first ||
	 destrealm->get_newest_seq() + 1 > srcdn->first)) {
      dout(10) << " renaming between snaprealms, creating snaprealm for " << *srci << dendl;
      mdcache->snaprealm_create(mdr, srci);
      return;
    }
  }
  */

  SnapRealm *dest_realm = nullptr;
  SnapRealm *src_realm = nullptr;
  if (!linkmerge) {
    dest_realm = destdir->inode->find_snaprealm();
    if (srcdir->inode == destdir->inode)
      src_realm = dest_realm;
    else
      src_realm = srcdir->inode->find_snaprealm();
    ceph_assert(dest_realm);
    ceph_assert(src_realm);
    dout(20) << "src_realm " << *src_realm << dendl;
    dout(20) << "dest_realm " << *dest_realm << dendl;
    // 快照域可以不同，但普通重命名不能跨子卷。
    if (src_realm != dest_realm &&
	src_realm->get_subvolume_ino() != dest_realm->get_subvolume_ino()) {
      respond_to_request(mdr, -EXDEV);
      return;
    }
  }

  ceph_assert(g_conf()->mds_kill_rename_at != 1);

  // -- open all srcdn inode frags, if any --
  // we need these open so that auth can properly delegate from inode to dirfrags
  // after the inode is _ours_.
  // 接收远程主目录前先打开全部叶分片，便于随后划分权威范围。
  if (srcdnl->is_primary() && 
      !srcdn->is_auth() && 
      srci->is_dir()) {
    dout(10) << "srci is remote dir, setting stickydirs and opening all frags" << dendl;
    mdr->set_stickydirs(srci);

    frag_vec_t leaves;
    srci->dirfragtree.get_leaves(leaves);
    for (const auto& leaf : leaves) {
      CDir *dir = srci->get_dirfrag(leaf);
      if (!dir) {
	dout(10) << " opening " << leaf << " under " << *srci << dendl;
	// 每次发现缺失分片就异步打开，重入后重新检查整棵分片树。
	mdcache->open_remote_dirfrag(srci, leaf, new C_MDS_RetryRequest(mdcache, mdr));
	return;
      }
    }
  }

  // -- prepare snaprealm ---

  if (linkmerge) {
    if (!mdr->more()->srci_srnode &&
	srci->get_projected_inode()->nlink == 1 &&
	srci->is_projected_snaprealm_global()) {
      sr_t *new_srnode = srci->prepare_new_srnode(0);
      srci->record_snaprealm_parent_dentry(new_srnode, nullptr, destdn, false);

      srci->clear_snaprealm_global(new_srnode);
      mdr->more()->srci_srnode = new_srnode;
    }
  } else {
    // 为被覆盖目标准备失去当前父链接后的快照关系。
    if (oldin && !mdr->more()->desti_srnode) {
      if (oldin->is_projected_snaprealm_global()) {
	sr_t *new_srnode = oldin->prepare_new_srnode(0);
	oldin->record_snaprealm_parent_dentry(new_srnode, dest_realm, destdn, destdnl->is_primary());
	// dropping the last linkage or dropping the last remote linkage,
	// detch the inode from global snaprealm
	auto nlink = oldin->get_projected_inode()->nlink;
	if (nlink == 1 ||
	    (nlink == 2 && !destdnl->is_primary() &&
	     !oldin->get_projected_parent_dir()->inode->is_stray()))
	  oldin->clear_snaprealm_global(new_srnode);
	mdr->more()->desti_srnode = new_srnode;
      } else if (destdnl->is_primary()) {
	snapid_t follows = dest_realm->get_newest_seq();
	if (oldin->snaprealm || follows + 1 > oldin->get_oldest_snap()) {
	  sr_t *new_srnode = oldin->prepare_new_srnode(follows);
	  oldin->record_snaprealm_past_parent(new_srnode, straydn->get_dir()->inode->find_snaprealm());
	  mdr->more()->desti_srnode = new_srnode;
	}
      }
    }
    // 源对象另行记录原父关系，供跨域移动后查询历史版本。
    if (!mdr->more()->srci_srnode) {
      if (srci->is_projected_snaprealm_global()) {
	sr_t *new_srnode = srci->prepare_new_srnode(0);
	srci->record_snaprealm_parent_dentry(new_srnode, src_realm, srcdn, srcdnl->is_primary());
	mdr->more()->srci_srnode = new_srnode;
      } else if (srcdnl->is_primary()) {
	snapid_t follows = src_realm->get_newest_seq();
	if (src_realm != dest_realm &&
	    (srci->snaprealm || follows + 1 > srci->get_oldest_snap())) {
	  sr_t *new_srnode = srci->prepare_new_srnode(follows);
	  srci->record_snaprealm_past_parent(new_srnode, dest_realm);
	  mdr->more()->srci_srnode = new_srnode;
	}
      }
    }
  }

  // -- prepare witnesses --

  /*
   * NOTE: we use _all_ replicas as witnesses.
   * this probably isn't totally necessary (esp for file renames),
   * but if/when we change that, we have to make sure rejoin is
   * sufficiently robust to handle strong rejoins from survivors
   * with totally wrong dentry->inode linkage.
   * (currently, it can ignore rename effects, because the resolve
   * stage will sort them out.)
   */
  // 从追加见证集合出发，纳入两端副本和远程链接的权威端。
  set<mds_rank_t> witnesses = mdr->more()->extra_witnesses;
  if (srcdn->is_auth())
    srcdn->list_replicas(witnesses);
  else
    witnesses.insert(srcdn->authority().first);
  if (srcdnl->is_remote() && !srci->is_auth())
    witnesses.insert(srci->authority().first);
  destdn->list_replicas(witnesses);
  if (destdnl->is_remote() && !oldin->is_auth())
    witnesses.insert(oldin->authority().first);
  dout(10) << " witnesses " << witnesses << ", have " << mdr->more()->witnessed << dendl;

  if (!witnesses.empty()) {
    // Replicas can't see projected dentry linkages and will get confused.
    // We have taken snaplocks on ancestor inodes. Later rename/rmdir requests
    // can't project these inodes' linkages.
    bool need_flush = false;
    // 副本看不到尚未提交的链接，逐段检查路径上是否仍有投影。
    for (auto& dn : srctrace) {
      if (dn->is_projected()) {
	need_flush = true;
	break;
      }
    }
    if (!need_flush) {
      CDentry *dn = destdn;
      do {
	if (dn->is_projected()) {
	  need_flush = true;
	  break;
	}
	CInode *diri = dn->get_dir()->get_inode();
	dn = diri->get_projected_parent_dn();
      } while (dn);
    }
    if (need_flush) {
      // 等现有日志安全后重新构造可供见证方解析的路径。
      mdlog->wait_for_safe(
	  new MDSInternalContextWrapper(mds,
	    new C_MDS_RetryRequest(mdcache, mdr)));
      mdlog->flush();
      return;
    }
  }

  // do srcdn auth last
  mds_rank_t last = MDS_RANK_NONE;
  // 记住远端源名字的权威端，最终导出须与其他见证协调。
  if (!srcdn->is_auth()) {
    last = srcdn->authority().first;
    mdr->more()->srcdn_auth_mds = last;
    // ask auth of srci to mark srci as ambiguous auth if more than two MDS
    // are involved in the rename operation.
    // 先要求源主链接标记权威未定，阻止其他操作误认迁移已完成。
    if (srcdnl->is_primary() && !mdr->more()->is_ambiguous_auth) {
      dout(10) << " preparing ambiguous auth for srci" << dendl;
      ceph_assert(mdr->more()->is_remote_frozen_authpin);
      ceph_assert(mdr->more()->rename_inode == srci);
      _rename_prepare_witness(mdr, last, witnesses, srctrace, desttrace, straydn);
      return;
    }
  }
  
  for (set<mds_rank_t>::iterator p = witnesses.begin();
       p != witnesses.end();
       ++p) {
    // 暂时跳过源权威端，向其余尚未确认的参与方发送准备。
    if (*p == last) continue;  // do it last!
    if (mdr->more()->witnessed.count(*p)) {
      dout(10) << " already witnessed by mds." << *p << dendl;
    } else if (mdr->more()->waiting_on_peer.count(*p)) {
      dout(10) << " already waiting on witness mds." << *p << dendl;      
    } else {
      if (!_rename_prepare_witness(mdr, *p, witnesses, srctrace, desttrace, straydn))
	return;
    }
  }
  if (!mdr->more()->waiting_on_peer.empty())
    return;  // we're waiting for a witness.

  // 收齐其他确认后再请求源权威端完成最后准备。
  if (last != MDS_RANK_NONE && mdr->more()->witnessed.count(last) == 0) {
    dout(10) << " preparing last witness (srcdn auth)" << dendl;
    ceph_assert(mdr->more()->waiting_on_peer.count(last) == 0);
    _rename_prepare_witness(mdr, last, witnesses, srctrace, desttrace, straydn);
    return;
  }

  // test hack: bail after peer does prepare, so we can verify it's _live_ rollback.
  if (!mdr->more()->peers.empty() && !srci->is_dir())
    ceph_assert(g_conf()->mds_kill_rename_at != 3);
  if (!mdr->more()->peers.empty() && srci->is_dir())
    ceph_assert(g_conf()->mds_kill_rename_at != 4);

  // -- declare now --
  mdr->set_mds_stamp(ceph_clock_now());

  // -- prepare journal entry --
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "rename");
  le->metablob.add_client_req(mdr->reqid, req->get_oldest_client_tid());
  // 主端保留参与方集合，便于故障恢复时核实提交结果。
  if (!mdr->more()->witnessed.empty()) {
    dout(20) << " noting uncommitted_peers " << mdr->more()->witnessed << dendl;
    
    le->reqid = mdr->reqid;
    le->had_peers = true;
    
    mdcache->add_uncommitted_leader(mdr->reqid, mdr->ls, mdr->more()->witnessed);
    // no need to send frozen auth pin to recovring auth MDS of srci
    mdr->more()->is_remote_frozen_authpin = false;
  }
  
  // 构造两端目录项、父级统计和可能的会话导入投影。
  _rename_prepare(mdr, &le->metablob, &le->client_map, srcdn, destdn, req->get_alternate_name(), straydn);
  if (le->client_map.length())
    le->cmapv = mds->sessionmap.get_projected();

  // -- commit locally --
  C_MDS_rename_finish *fin = new C_MDS_rename_finish(this, mdr, srcdn, destdn, straydn);

  // 日志回调负责应用迁移，成功结果指向源 inode 的新名字。
  journal_and_reply(mdr, srci, destdn, le, fin);
  mds->balancer->maybe_fragment(destdn->get_dir(), false);
}


// 主端日志完成后应用改名，评估被替换对象并结束请求。
void Server::_rename_finish(const MDRequestRef& mdr, CDentry *srcdn, CDentry *destdn, CDentry *straydn)
{
  dout(10) << "_rename_finish " << *mdr << dendl;

  if (!mdr->more()->witnessed.empty())
    // 主端日志完成先消除本地等待，参与方确认可能仍在途。
    mdcache->logged_leader_update(mdr->reqid);

  // apply
  // 将准备阶段的链接和子树投影转成实际绑定。
  _rename_apply(mdr, srcdn, destdn, straydn);

  mdcache->send_dentry_link(destdn, mdr);

  CDentry::linkage_t *destdnl = destdn->get_linkage();
  CInode *in = destdnl->get_inode();
  bool need_eval = mdr->more()->cap_imports.count(in);

  // test hack: test peer commit
  if (!mdr->more()->peers.empty() && !in->is_dir())
    ceph_assert(g_conf()->mds_kill_rename_at != 5);
  if (!mdr->more()->peers.empty() && in->is_dir())
    ceph_assert(g_conf()->mds_kill_rename_at != 6);
  
  // bump popularity
  mds->balancer->hit_dir(srcdn->get_dir(), META_POP_IWR);
  if (destdnl->is_remote() && in->is_auth())
    mds->balancer->hit_inode(in, META_POP_IWR);

  // did we import srci?  if so, explicitly ack that import that, before we unlock and reply.

  ceph_assert(g_conf()->mds_kill_rename_at != 7);

  // A stray that another rank migrated to us (migrate_stray()) loses its
  // state bits on the way. Set them as prepare_stray_dentry() and
  // scan_stray_dir() do, so that the stray is evaluated again when it loses
  // a reference, e.g. when a client closes the unlinked file.
  // 从其他 rank 接收暂存主链接后补回暂存标志，供最后引用消失时重新评估。
  if (destdnl->is_primary() && destdn->get_dir()->get_inode()->is_stray()) {
    destdn->state_set(CDentry::STATE_STRAY);
    if (in->is_auth() && in->get_inode()->nlink == 0)
      in->state_set(CInode::STATE_ORPHAN);
  }

  // clean up?
  // evaluate stray before dropping locks to avoid racing with
  // concurrent link/unlink requests that may modify nlink.
  // 仍有被覆盖对象时在放锁前通知缓存评估暂存项。
  if (straydn && !straydn->get_projected_linkage()->is_null()) {
    mdcache->notify_stray(straydn);
  }

  // reply
  respond_to_request(mdr, 0);

  // 先完成请求释放锁，再按需重新评估迁移对象的能力锁。
  if (need_eval)
    mds->locker->eval(in, CEPH_CAP_LOCKS, true);
}



// helpers

// 将两条路径、暂存项和快照上下文送给指定见证方。
bool Server::_rename_prepare_witness(const MDRequestRef& mdr, mds_rank_t who, set<mds_rank_t> &witnesse,
				     vector<CDentry*>& srctrace, vector<CDentry*>& dsttrace, CDentry *straydn)
{
  const auto& client_req = mdr->client_request;
  ceph_assert(client_req);

  if (mds->is_cluster_degraded() &&
      !mds->mdsmap->is_clientreplay_or_active_or_stopping(who)) {
    dout(10) << "_rename_prepare_witness mds." << who << " is not active" << dendl;
    if (mdr->more()->waiting_on_peer.empty())
      // 等待不可用的参与方恢复，避免同时安排多次重试。
      mds->wait_for_active_peer(who, new C_MDS_RetryRequest(mdcache, mdr));
    return false;
  }

  dout(10) << "_rename_prepare_witness mds." << who << dendl;
  auto req = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RENAMEPREP);

  req->srcdnpath = filepath(srctrace.front()->get_dir()->ino());
  // 把两条目录项轨迹分别展开成参与方可遍历的路径。
  for (auto dn : srctrace)
    req->srcdnpath.push_dentry(dn->get_name());
  req->destdnpath = filepath(dsttrace.front()->get_dir()->ino());
  for (auto dn : dsttrace)
    req->destdnpath.push_dentry(dn->get_name());
  req->alternate_name = client_req->alternate_name;
  // 只有覆盖目标需要暂存位置时才复制该目录项。
  if (straydn)
    mdcache->encode_replica_stray(straydn, who, req->straybl);

  // 源和旧目标各自的快照域变更分别编码。
  if (mdr->more()->srci_srnode)
    encode(*mdr->more()->srci_srnode, req->srci_snapbl);
  if (mdr->more()->desti_srnode)
    encode(*mdr->more()->desti_srnode, req->desti_snapbl);

  req->srcdn_auth = mdr->more()->srcdn_auth_mds;
  
  // srcdn auth will verify our current witness list is sufficient
  req->witnesses = witnesse;

  req->op_stamp = mdr->get_op_stamp();
  // 发往指定见证方，后续按发送方编号消除等待。
  mds->send_message_mds(req, who);
  
  ceph_assert(mdr->more()->waiting_on_peer.count(who) == 0);
  mdr->more()->waiting_on_peer.insert(who);
  return true;
}

// 导入前解码客户端信息并准备会话，返回导出时的旧版本。
version_t Server::_rename_prepare_import(const MDRequestRef& mdr, CDentry *srcdn, bufferlist *client_map_bl)
{
  version_t oldpv = mdr->more()->inode_import_v;

  CDentry::linkage_t *srcdnl = srcdn->get_linkage();

  /* import node */
  auto blp = mdr->more()->inode_import.cbegin();
	  
  // imported caps
  map<client_t,entity_inst_t> client_map;
  map<client_t, client_metadata_t> client_metadata_map;
  decode(client_map, blp);
  decode(client_metadata_map, blp);
  // 先为接收能力创建会话投影，再把客户端映射纳入主端日志。
  prepare_force_open_sessions(client_map, client_metadata_map,
			      mdr->more()->imported_session_map);
  encode(client_map, *client_map_bl, mds->mdsmap->get_up_features());
  encode(client_metadata_map, *client_map_bl);

  list<ScatterLock*> updated_scatterlocks;
  // 由迁移器恢复 inode 和待导入能力，此时还未最终接管权威。
  mdcache->migrator->decode_import_inode(srcdn, blp, srcdn->authority().first, mdr->ls,
					 mdr->more()->cap_imports, updated_scatterlocks);

  // hack: force back to !auth and clean, temporarily
  // 暂时撤销权威和脏标记，留待重命名应用阶段切换。
  srcdnl->get_inode()->state_clear(CInode::STATE_AUTH);
  srcdnl->get_inode()->mark_clean();

  return oldpv;
}

// 判断没有目标目录项权威时是否仍须为本地子树恢复记录路径。
bool Server::_need_force_journal(CInode *diri, bool empty)
{
  auto&& dirs = diri->get_dirfrags();

  bool force_journal = false;
  // 对空目录只需检查自身分片是否是本端权威子树根。
  if (empty) {
    for (const auto& dir : dirs) {
      if (dir->is_subtree_root() && dir->get_dir_auth().first == mds->get_nodeid()) {
	dout(10) << " frag " << dir->get_frag() << " is auth subtree dirfrag, will force journal" << dendl;
	force_journal = true;
	break;
      } else
	dout(20) << " frag " << dir->get_frag() << " is not auth subtree dirfrag" << dendl;
    }
  } else {
    // see if any children of our frags are auth subtrees.
    std::vector<CDir*> subtrees;
    mdcache->get_subtrees(subtrees);
    dout(10) << " subtrees " << subtrees << " frags " << dirs << dendl;
    // 非空目录还要检查更深层的子树根是否落在移动范围内。
    for (const auto& dir : dirs) {
      for (const auto& subtree : subtrees) {
	if (dir->contains(subtree)) {
	  if (subtree->get_dir_auth().first == mds->get_nodeid()) {
	    dout(10) << " frag " << dir->get_frag() << " contains (maybe) auth subtree, will force journal "
		     << *subtree << dendl;
	    force_journal = true;
	    break;
	  } else
	    dout(20) << " frag " << dir->get_frag() << " contains but isn't auth for " << *subtree << dendl;
	} else
	  dout(20) << " frag " << dir->get_frag() << " does not contain " << *subtree << dendl;
      }
      if (force_journal)
	break;
    }
  }
  return force_journal;
}

// 按本端权威范围建立改名投影，并选择恢复所需的日志内容。
void Server::_rename_prepare(const MDRequestRef& mdr,
			     EMetaBlob *metablob, bufferlist *client_map_bl,
			     CDentry *srcdn, CDentry *destdn, std::string_view alternate_name,
                             CDentry *straydn)
{
  dout(10) << "_rename_prepare " << *mdr << " " << *srcdn << " " << *destdn << dendl;
  if (straydn)
    dout(10) << " straydn " << *straydn << dendl;

  CDentry::linkage_t *srcdnl = srcdn->get_projected_linkage();
  CDentry::linkage_t *destdnl = destdn->get_projected_linkage();
  CInode *srci = srcdnl->get_inode();
  CInode *oldin = destdnl->get_inode();

  // primary+remote link merge?
  // 暂存主链接与目标远程链接指向同一对象时走合并路径。
  bool linkmerge = (srci == oldin);
  if (linkmerge)
    ceph_assert(srcdnl->is_primary() && destdnl->is_remote());
  bool silent = srcdn->get_dir()->inode->is_stray();

  bool force_journal_dest = false;
  // 导出目录或保留本地权威子树时可能仍要记录非权威目标。
  if (srci->is_dir() && !destdn->is_auth()) {
    if (srci->is_auth()) {
      // if we are auth for srci and exporting it, force journal because journal replay needs
      // the source inode to create auth subtrees.
      dout(10) << " we are exporting srci, will force journal destdn" << dendl;
      force_journal_dest = true;
    } else
      force_journal_dest = _need_force_journal(srci, false);
  }

  bool force_journal_stray = false;
  if (oldin && oldin->is_dir() && straydn && !straydn->is_auth())
    force_journal_stray = _need_force_journal(oldin, true);

  if (linkmerge)
    dout(10) << " merging remote and primary links to the same inode" << dendl;
  if (silent)
    dout(10) << " reintegrating stray; will avoid changing nlink or dir mtime" << dendl;
  if (force_journal_dest)
    dout(10) << " forcing journal destdn because we (will) have auth subtrees nested beneath it" << dendl;
  if (force_journal_stray)
    dout(10) << " forcing journal straydn because we (will) have auth subtrees nested beneath it" << dendl;

  if (srci->is_dir() && (destdn->is_auth() || force_journal_dest)) {
    dout(10) << " noting renamed dir ino " << srci->ino() << " in metablob" << dendl;
    metablob->renamed_dirino = srci->ino();
  } else if (oldin && oldin->is_dir() && force_journal_stray) {
    dout(10) << " noting rename target dir " << oldin->ino() << " in metablob" << dendl;
    metablob->renamed_dirino = oldin->ino();
  }

  // prepare
  CInode::mempool_inode *spi = 0;    // renamed inode
  CInode::mempool_inode *tpi = 0;  // target/overwritten inode
  
  // target inode
  // 非合并覆盖先为旧目标准备迁移或减少链接数的投影。
  if (!linkmerge) {
    if (destdnl->is_primary()) {
      ceph_assert(straydn);  // moving to straydn.
      // link--, and move.
      // 旧目标的主链接由本端管理时投影其失去名字后的状态。
      if (destdn->is_auth()) {
	auto pi= oldin->project_inode(mdr); //project_snaprealm
	pi.inode->version = straydn->pre_dirty(pi.inode->version);
	pi.inode->update_backtrace();
        tpi = pi.inode.get();
      }
      straydn->push_projected_linkage(oldin);
    } else if (destdnl->is_remote()) {
      // nlink-- targeti
      // 远程名字的 inode 可能仍归本端，需单独投影目标变化。
      if (oldin->is_auth()) {
	auto pi = oldin->project_inode(mdr);
	pi.inode->version = oldin->pre_dirty();
        tpi = pi.inode.get();
      }
    }
  }

  // dest
  if (destdnl->is_null()) {
    /* handle_client_rename checks that alternate_name matches for existing destdn */
    destdn->set_alternate_name(alternate_name);
  }
  // 移动远程名字与移动主链接需要记录不同的 inode 所有权变化。
  if (srcdnl->is_remote()) {
    if (!linkmerge) {
      // destdn
      if (destdn->is_auth())
	mdr->more()->pvmap[destdn] = destdn->pre_dirty();
      destdn->push_projected_linkage(srcdnl->get_remote_ino(), srcdnl->get_remote_d_type());
      // srci
      if (srci->is_auth()) {
	auto pi = srci->project_inode(mdr);
	pi.inode->version = srci->pre_dirty();
        spi = pi.inode.get();
      }
    } else {
      dout(10) << " will merge remote onto primary link" << dendl;
      if (destdn->is_auth()) {
	auto pi = oldin->project_inode(mdr);
	pi.inode->version = mdr->more()->pvmap[destdn] = destdn->pre_dirty(oldin->get_version());
        spi = pi.inode.get();
      }
    }
  } else { // primary
    if (destdn->is_auth()) {
      version_t oldpv;
      if (srcdn->is_auth())
	oldpv = srci->get_projected_version();
      else {
	// 源由其他 rank 导出时利用导入版本衔接新目录项版本。
	oldpv = _rename_prepare_import(mdr, srcdn, client_map_bl);

	// note which dirfrags have child subtrees in the journal
	// event, so that we can open those (as bounds) during replay.
	if (srci->is_dir()) {
	  auto&& ls = srci->get_dirfrags();
	  for (const auto& dir : ls) {
	    if (!dir->is_auth())
	      metablob->renamed_dir_frags.push_back(dir->get_frag());
	  }
	  dout(10) << " noting renamed dir open frags " << metablob->renamed_dir_frags << dendl;
	}
      }
      auto pi = srci->project_inode(mdr); // project snaprealm if srcdnl->is_primary
                                                 // & srcdnl->snaprealm
      pi.inode->version = mdr->more()->pvmap[destdn] = destdn->pre_dirty(oldpv);
      pi.inode->update_backtrace();
      spi = pi.inode.get();
    }
    destdn->push_projected_linkage(srci);
  }

  // src
  // 本端持有源名字权威时为其置空预留版本。
  if (srcdn->is_auth())
    mdr->more()->pvmap[srcdn] = srcdn->pre_dirty();
  srcdn->push_projected_linkage();  // push null linkage

  // 暂存区内部迁移跳过普通改名的时间与链接计数变更。
  if (!silent) {
    if (spi) {
      spi->ctime = mdr->get_op_stamp();
      if (mdr->get_op_stamp() > spi->rstat.rctime)
	spi->rstat.rctime = mdr->get_op_stamp();
      spi->change_attr++;
      if (linkmerge)
	spi->nlink--;
    }
    if (tpi) {
      tpi->ctime = mdr->get_op_stamp();
      if (mdr->get_op_stamp() > tpi->rstat.rctime)
	tpi->rstat.rctime = mdr->get_op_stamp();
      tpi->change_attr++;
      {
        std::string t;
        destdn->make_path_string(t, true);

	/* Log only 10 final components fo the path to since logging entire
	 * path is not useful and also reduces readability. */
        dout(20) << " stray_prior_path = " << get_trimmed_path_str(t) << dendl;
        tpi->stray_prior_path = std::move(t);
      }
      // 被替换目标失去一个名字，最后一个链接消失时标记孤儿。
      tpi->nlink--;
      if (tpi->nlink == 0)
	oldin->state_set(CInode::STATE_ORPHAN);
    }
  }

  // prepare nesting, mtime updates
  int predirty_dir = silent ? 0:PREDIRTY_DIR;
  
  // guarantee stray dir is processed first during journal replay. unlink the old inode,
  // then link the source inode to destdn
  if (destdnl->is_primary()) {
    ceph_assert(straydn);
    if (straydn->is_auth()) {
      metablob->add_dir_context(straydn->get_dir());
      metablob->add_dir(straydn->get_dir(), true);
    }
  }

  if (!linkmerge && destdnl->is_remote() && oldin->is_auth()) {
    CDir *oldin_dir = oldin->get_projected_parent_dir();
    if (oldin_dir != srcdn->get_dir() && oldin_dir != destdn->get_dir())
      mdcache->predirty_journal_parents(mdr, metablob, oldin, oldin_dir, PREDIRTY_PRIMARY);
  }

  // sub off target
  // 先扣除目标原绑定的统计，必要时增加暂存目录的统计。
  if (destdn->is_auth() && !destdnl->is_null()) {
    mdcache->predirty_journal_parents(mdr, metablob, oldin, destdn->get_dir(),
				      (destdnl->is_primary() ? PREDIRTY_PRIMARY:0)|predirty_dir, -1);
    if (destdnl->is_primary()) {
      ceph_assert(straydn);
      mdcache->predirty_journal_parents(mdr, metablob, oldin, straydn->get_dir(),
					PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
    }
  }

  if (srcdnl->is_remote() && srci->is_auth()) {
    CDir *srci_dir = srci->get_projected_parent_dir();
    if (srci_dir != srcdn->get_dir() && srci_dir != destdn->get_dir())
      mdcache->predirty_journal_parents(mdr, metablob, srci, srci_dir, PREDIRTY_PRIMARY);
  }
  
  // move srcdn
  int predirty_primary = (srcdnl->is_primary() && srcdn->get_dir() != destdn->get_dir()) ? PREDIRTY_PRIMARY:0;
  int flags = predirty_dir | predirty_primary;
  // 源目录扣一、目标目录加一，各自只由权威端投影。
  if (srcdn->is_auth())
    mdcache->predirty_journal_parents(mdr, metablob, srci, srcdn->get_dir(), PREDIRTY_SHALLOW|flags, -1);
  if (destdn->is_auth())
    mdcache->predirty_journal_parents(mdr, metablob, srci, destdn->get_dir(), flags, 1);

  // add it all to the metablob
  // target inode
  if (!linkmerge) {
    if (destdnl->is_primary()) {
      ceph_assert(straydn);
      if (destdn->is_auth()) {
	// project snaprealm, too
	// 旧主链接转入暂存区时保留快照追溯所需的父关系。
	if (auto& desti_srnode = mdr->more()->desti_srnode) {
	  oldin->project_snaprealm(desti_srnode);
	  if (tpi->nlink == 0)
	    ceph_assert(!desti_srnode->is_parent_global());
	  desti_srnode = NULL;
	}
	straydn->first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
	metablob->add_primary_dentry(straydn, oldin, true, true);
      } else if (force_journal_stray) {
	dout(10) << " forced journaling straydn " << *straydn << dendl;
	metablob->add_dir_context(straydn->get_dir());
	metablob->add_primary_dentry(straydn, oldin, true);
      }
    } else if (destdnl->is_remote()) {
      if (oldin->is_auth()) {
	sr_t *new_srnode = NULL;
	if (mdr->peer_request) {
	  if (mdr->peer_request->desti_snapbl.length() > 0) {
	    new_srnode = new sr_t();
	    auto p = mdr->peer_request->desti_snapbl.cbegin();
	    decode(*new_srnode, p);
	  }
	} else if (auto& desti_srnode = mdr->more()->desti_srnode) {
	  new_srnode = desti_srnode;
	  desti_srnode = NULL;
	}
	// 旧目标快照域有调整时与其链接数变更一起保存。
	if (new_srnode) {
	  oldin->project_snaprealm(new_srnode);
	  if (tpi->nlink == 0)
	    ceph_assert(!new_srnode->is_parent_global());
	}
	// auth for targeti
	CDentry *oldin_pdn = oldin->get_projected_parent_dn();
	// 远程目标的 inode 变化仍通过其主目录项保存历史。
	mdcache->journal_cow_dentry(mdr.get(), metablob, oldin_pdn);
	metablob->add_primary_dentry(oldin_pdn, oldin, true);
      }
    }
  }

  // dest
  if (srcdnl->is_remote()) {
    ceph_assert(!linkmerge);
    // 覆盖已有名字前对旧绑定做写时复制。
    if (destdn->is_auth() && !destdnl->is_null())
      mdcache->journal_cow_dentry(mdr.get(), metablob, destdn, CEPH_NOSNAP, 0, destdnl);
    else
      destdn->first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;

    if (destdn->is_auth())
      metablob->add_remote_dentry(destdn, true, srcdnl->get_remote_ino(), srcdnl->get_remote_d_type());

    if (srci->is_auth() ) { // it's remote
      if (mdr->peer_request) {
	if (mdr->peer_request->srci_snapbl.length() > 0) {
	  sr_t *new_srnode = new sr_t();
	  auto p = mdr->peer_request->srci_snapbl.cbegin();
	  decode(*new_srnode, p);
	  srci->project_snaprealm(new_srnode);
	}
      } else if (auto& srci_srnode = mdr->more()->srci_srnode) {
	srci->project_snaprealm(srci_srnode);
	srci_srnode = NULL;
      }

      CDentry *srci_pdn = srci->get_projected_parent_dn();
      mdcache->journal_cow_dentry(mdr.get(), metablob, srci_pdn);
      metablob->add_primary_dentry(srci_pdn, srci, true);
    }
  } else if (srcdnl->is_primary()) {
    // project snap parent update?
    // 源主链接迁到权威目标时一并投影其新快照域。
    if (destdn->is_auth()) {
      if (auto& srci_srnode = mdr->more()->srci_srnode) {
	srci->project_snaprealm(srci_srnode);
	srci_srnode = NULL;
      }
    }
    
    if (destdn->is_auth() && !destdnl->is_null())
      mdcache->journal_cow_dentry(mdr.get(), metablob, destdn, CEPH_NOSNAP, 0, destdnl);

    destdn->first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
    {
      auto do_corruption = inject_rename_corrupt_dentry_first;
      if (unlikely(do_corruption > 0.0)) {
        auto r = ceph::util::generate_random_number(0.0, 1.0);
        if (r < do_corruption) {
          dout(0) << "corrupting dn: " << *destdn << dendl;
          destdn->first = -10;
        }
      }
    }

    if (destdn->is_auth())
      metablob->add_primary_dentry(destdn, srci, true, true);
    else if (force_journal_dest) {
      dout(10) << " forced journaling destdn " << *destdn << dendl;
      metablob->add_dir_context(destdn->get_dir());
      metablob->add_primary_dentry(destdn, srci, true);
      // 移出的是目录时还要纳入源侧权威分片，供恢复重建子树。
      if (srcdn->is_auth() && srci->is_dir()) {
	// journal new subtrees root dirfrags
	auto&& ls = srci->get_dirfrags();
	for (const auto& dir : ls) {
	  if (dir->is_auth())
	    metablob->add_dir(dir, true);
	}
      }
    }
  }
    
  // src
  if (srcdn->is_auth()) {
    dout(10) << " journaling srcdn " << *srcdn << dendl;
    // 源端先保留旧版本，再记录删除当前名字的空目录项。
    mdcache->journal_cow_dentry(mdr.get(), metablob, srcdn, CEPH_NOSNAP, 0, srcdnl);
    // also journal the inode in case we need do peer rename rollback. It is Ok to add
    // both primary and NULL dentries. Because during journal replay, null dentry is
    // processed after primary dentry.
    // 跨端移动普通主链接还需保留可供参与方回滚的 inode。
    if (srcdnl->is_primary() && !srci->is_dir() && !destdn->is_auth())
      metablob->add_primary_dentry(srcdn, srci, true);
    metablob->add_null_dentry(srcdn, true);
  } else
    dout(10) << " NOT journaling srcdn " << *srcdn << dendl;

  // make renamed inode first track the dn
  // 新主链接和对应 inode 采用一致的快照可见起点。
  if (srcdnl->is_primary() && destdn->is_auth()) {
    ceph_assert(srci->first <= destdn->first);
    srci->first = destdn->first;
  }
  // make stray inode first track the straydn
  if (straydn && straydn->is_auth()) {
    ceph_assert(oldin->first <= straydn->first);
    oldin->first = straydn->first;
  }

  // 被覆盖目录迁往暂存区和源目录换父分别投影子树变化。
  if (oldin && oldin->is_dir()) {
    ceph_assert(straydn);
    mdcache->project_subtree_rename(oldin, destdn->get_dir(), straydn->get_dir());
  }
  if (srci->is_dir())
    mdcache->project_subtree_rename(srci, srcdn->get_dir(), destdn->get_dir());

}


// 先安置旧目标，再兑现源绑定、权威移交及子树调整。
void Server::_rename_apply(const MDRequestRef& mdr, CDentry *srcdn, CDentry *destdn, CDentry *straydn)
{
  dout(10) << "_rename_apply " << *mdr << " " << *srcdn << " " << *destdn << dendl;
  dout(10) << " pvs " << mdr->more()->pvmap << dendl;

  CDentry::linkage_t *srcdnl = srcdn->get_linkage();
  CDentry::linkage_t *destdnl = destdn->get_linkage();

  CInode *oldin = destdnl->get_inode();

  // primary+remote link merge?
  bool linkmerge = (srcdnl->get_inode() == oldin);
  if (linkmerge)
    ceph_assert(srcdnl->is_primary() && destdnl->is_remote());

  bool new_in_snaprealm = false;
  bool new_oldin_snaprealm = false;

  // target inode
  if (!linkmerge) {
    // 原目标是主链接时将其转入暂存位置，不能直接丢弃 inode。
    if (destdnl->is_primary()) {
      ceph_assert(straydn);
      dout(10) << "straydn is " << *straydn << dendl;

      // if there is newly created snaprealm, need to split old snaprealm's
      // inodes_with_caps. So pop snaprealm before linkage changes.
      if (destdn->is_auth()) {
	bool hadrealm = (oldin->snaprealm ? true : false);
	oldin->early_pop_projected_snaprealm();
	new_oldin_snaprealm = (oldin->snaprealm && !hadrealm);
      } else {
	ceph_assert(mdr->peer_request);
	if (mdr->peer_request->desti_snapbl.length()) {
	  new_oldin_snaprealm = !oldin->snaprealm;
	  oldin->decode_snap_blob(mdr->peer_request->desti_snapbl);
	  ceph_assert(oldin->snaprealm);
	}
      }

      destdn->get_dir()->unlink_inode(destdn, false);

      straydn->pop_projected_linkage();
      if (mdr->is_peer() && !mdr->more()->peer_update_journaled)
	ceph_assert(!straydn->is_projected()); // no other projected

      // nlink-- targeti
      // 本端负责被覆盖名字时兑现旧目标的 inode 投影。
      if (destdn->is_auth())
	oldin->pop_and_dirty_projected_inode(mdr->ls, mdr);

      mdcache->touch_dentry_bottom(straydn);  // drop dn as quickly as possible.
    } else if (destdnl->is_remote()) {
      destdn->get_dir()->unlink_inode(destdn, false);
      // 远程链接的目标由本端管理时兑现链接计数，否则同步域信息。
      if (oldin->is_auth()) {
	oldin->pop_and_dirty_projected_inode(mdr->ls, mdr);
      } else if (mdr->peer_request) {
	if (mdr->peer_request->desti_snapbl.length() > 0) {
	  ceph_assert(oldin->snaprealm);
	  oldin->decode_snap_blob(mdr->peer_request->desti_snapbl);
	}
      } else if (auto& desti_srnode = mdr->more()->desti_srnode) {
	delete desti_srnode;
	desti_srnode = NULL;
      }
    }
  }

  // unlink src before we relink it at dest
  CInode *in = srcdnl->get_inode();
  ceph_assert(in);

  bool srcdn_was_remote = srcdnl->is_remote();
  // 移动主链接前按本端角色取得源对象的新快照状态。
  if (!srcdn_was_remote) {
    // if there is newly created snaprealm, need to split old snaprealm's
    // inodes_with_caps. So pop snaprealm before linkage changes.
    if (destdn->is_auth()) {
      bool hadrealm = (in->snaprealm ? true : false);
      in->early_pop_projected_snaprealm();
      new_in_snaprealm = (in->snaprealm && !hadrealm);
    } else {
      ceph_assert(mdr->peer_request);
      if (mdr->peer_request->srci_snapbl.length()) {
	new_in_snaprealm = !in->snaprealm;
	in->decode_snap_blob(mdr->peer_request->srci_snapbl);
	ceph_assert(in->snaprealm);
      }
    }
  }

  srcdn->get_dir()->unlink_inode(srcdn);

  // dest
  // 源为远程链接时分别处理普通移动和同对象合并。
  if (srcdn_was_remote) {
    if (!linkmerge) {
      // destdn
      destdnl = destdn->pop_projected_linkage();
      if (mdr->is_peer() && !mdr->more()->peer_update_journaled)
	ceph_assert(!destdn->is_projected()); // no other projected

      destdn->link_remote(destdnl, in);
      // 远程链接改名由目标目录项权威端按预留版本标脏。
      if (destdn->is_auth())
	destdn->mark_dirty(mdr->more()->pvmap[destdn], mdr->ls);
      // in
      if (in->is_auth()) {
	in->pop_and_dirty_projected_inode(mdr->ls, mdr);
      } else if (mdr->peer_request) {
	if (mdr->peer_request->srci_snapbl.length() > 0) {
	  ceph_assert(in->snaprealm);
	  in->decode_snap_blob(mdr->peer_request->srci_snapbl);
	}
      } else if (auto& srci_srnode = mdr->more()->srci_srnode) {
	delete srci_srnode;
	srci_srnode = NULL;
      }
    } else {
      dout(10) << "merging remote onto primary link" << dendl;
      oldin->pop_and_dirty_projected_inode(mdr->ls, mdr);
    }
  } else { // primary
    if (linkmerge) {
      dout(10) << "merging primary onto remote link" << dendl;
      destdn->get_dir()->unlink_inode(destdn, false);
    }
    destdnl = destdn->pop_projected_linkage();
    if (mdr->is_peer() && !mdr->more()->peer_update_journaled)
      ceph_assert(!destdn->is_projected()); // no other projected

    // srcdn inode import?
    // 跨 rank 接管主链接时须完成会话和客户端能力导入。
    if (!srcdn->is_auth() && destdn->is_auth()) {
      ceph_assert(mdr->more()->inode_import.length() > 0);

      map<client_t,Capability::Import> imported_caps;
      
      // finish cap imports
      // 先让接收会话生效，迁移器才能把导入能力挂到正确客户端。
      finish_force_open_sessions(mdr->more()->imported_session_map);
      if (mdr->more()->cap_imports.count(destdnl->get_inode())) {
	mdcache->migrator->finish_import_inode_caps(destdnl->get_inode(),
						    mdr->more()->srcdn_auth_mds, true,
						    mdr->more()->imported_session_map,
						    mdr->more()->cap_imports[destdnl->get_inode()],
						    imported_caps);
      }

      // 复用导入缓冲回传能力映射，供原权威端完成导出。
      mdr->more()->inode_import.clear();
      encode(imported_caps, mdr->more()->inode_import);

      /* hack: add an auth pin for each xlock we hold. These were
       * remote xlocks previously but now they're local and
       * we're going to try and unpin when we xlock_finish. */

      // 逐把补齐由远端转为本地的独占锁所需的权威固定。
      for (auto i = mdr->locks.lower_bound(&destdnl->get_inode()->versionlock);
	   i !=  mdr->locks.end();
	   ++i) {
	SimpleLock *lock = i->lock;
	if (lock->get_parent() != destdnl->get_inode())
	  break;
	if (i->is_xlock() && !lock->is_locallock())
	  mds->locker->xlock_import(lock);
      }
      
      // hack: fix auth bit
      // 此时才恢复本地权威标志并解除迁移期间的权威未定状态。
      in->state_set(CInode::STATE_AUTH);

      mdr->clear_ambiguous_auth();
    }

    if (destdn->is_auth())
      in->pop_and_dirty_projected_inode(mdr->ls, mdr);
  }

  // src
  // 源目录项的空绑定由源权威端独立标脏。
  if (srcdn->is_auth())
    srcdn->mark_dirty(mdr->more()->pvmap[srcdn], mdr->ls);
  srcdn->pop_projected_linkage();
  if (mdr->is_peer() && !mdr->more()->peer_update_journaled)
    ceph_assert(!srcdn->is_projected()); // no other projected
  
  // apply remaining projected inodes (nested)
  // 目录项切换后应用其余投影，再修正目录子树位置。
  mdr->apply();

  // update subtree map?
  // 主目录换父后重新计算子树边界，暂存旧目录也有对应调整。
  if (destdnl->is_primary() && in->is_dir())
    mdcache->adjust_subtree_after_rename(in, srcdn->get_dir(), true);

  if (straydn && oldin->is_dir())
    mdcache->adjust_subtree_after_rename(oldin, destdn->get_dir(), true);

  // 新建的快照域需要通知原来共享父域的客户端。
  if (new_oldin_snaprealm)
    mdcache->do_realm_invalidate_and_update_notify(oldin, CEPH_SNAP_OP_SPLIT, false);
  if (new_in_snaprealm)
    mdcache->do_realm_invalidate_and_update_notify(in, CEPH_SNAP_OP_SPLIT, true);

  // removing a new dn?
  if (srcdn->is_auth())
    srcdn->get_dir()->try_remove_unlinked_dn(srcdn);
}



// ------------
// PEER

// 见证方日志回调保留三处名字，以便应用已准备的改名。
class C_MDS_PeerRenamePrep : public ServerLogContext {
  // 保存见证方已解析的源、目标和可选暂存项。
  CDentry *srcdn, *destdn, *straydn;
public:
  C_MDS_PeerRenamePrep(Server *s, const MDRequestRef& m, CDentry *sr, CDentry *de, CDentry *st) :
    ServerLogContext(s, m), srcdn(sr), destdn(de), straydn(st) {}
  // 将日志安全通知转换为应用准备结果和回复主端的动作。
  void finish(int r) override {
    server->_logged_peer_rename(mdr, srcdn, destdn, straydn);
  }
};

// 主端最终决议决定是否撤销参与方已应用的改名。
class C_MDS_PeerRenameCommit : public ServerContext {
  // 在准备与最终决议之间保留原参与请求。
  MDRequestRef mdr;
  // 跨提交等待持有改名涉及的三处目录项指针。
  CDentry *srcdn, *destdn, *straydn;
public:
  C_MDS_PeerRenameCommit(Server *s, const MDRequestRef& m, CDentry *sr, CDentry *de, CDentry *st) :
    ServerContext(s), mdr(m), srcdn(sr), destdn(de), straydn(st) {}
  // 缓存以完成结果区分主端确认与中止。
  void finish(int r) override {
    server->_commit_peer_rename(mdr, r, srcdn, destdn, straydn);
  }
};

// 客户端消息屏障完成后继续准备导出。
class C_MDS_PeerRenameSessionsFlushed : public ServerContext {
  // 会话确认可能晚于副本通知，必须保留原参与请求。
  MDRequestRef mdr;
public:
  C_MDS_PeerRenameSessionsFlushed(Server *s, const MDRequestRef& r) :
    ServerContext(s), mdr(r) {}
  // 最后一份客户端确认到达后由服务端移除屏障占位。
  void finish(int r) override {
    server->_peer_rename_sessions_flushed(mdr);
  }
};

// 见证方重建两端路径，源权威端还负责冻结与导出。
void Server::handle_peer_rename_prep(const MDRequestRef& mdr)
{
  dout(10) << "handle_peer_rename_prep " << *mdr
	   << " " << mdr->peer_request->srcdnpath
	   << " to " << mdr->peer_request->destdnpath
	   << dendl;

  // 已中断的准备消息仅回传中断结果，不再修改目录项。
  if (mdr->peer_request->is_interrupted()) {
    dout(10) << " peer request interrupted, sending noop reply" << dendl;
    auto reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RENAMEPREPACK);
    reply->mark_interrupted();
    mds->send_message_mds(reply, mdr->peer_to_mds);
    mdr->reset_peer_request();
    return;
  }

  // discover destdn
  filepath destpath(mdr->peer_request->destdnpath);
  dout(10) << " dest " << destpath << dendl;
  vector<CDentry*> trace;
  CF_MDS_RetryRequestFactory cf(mdcache, mdr, false);
  // 先发现目标路径，缺失基准时等待恢复再重试。
  int r = mdcache->path_traverse(mdr, cf, destpath,
				 MDS_TRAVERSE_DISCOVER | MDS_TRAVERSE_PATH_LOCKED | MDS_TRAVERSE_WANT_DENTRY,
				 &trace);
  if (r > 0) return;
  if (r == -ESTALE) {
    mdcache->find_ino_peers(destpath.get_ino(), new C_MDS_RetryRequest(mdcache, mdr),
			    mdr->peer_to_mds, true);
    return;
  }
  ceph_assert(r == 0);  // we shouldn't get an error here!
      
  CDentry *destdn = trace.back();
  CDentry::linkage_t *destdnl = destdn->get_projected_linkage();
  dout(10) << " destdn " << *destdn << dendl;
  mdr->pin(destdn);
  
  // discover srcdn
  filepath srcpath(mdr->peer_request->srcdnpath);
  dout(10) << " src " << srcpath << dendl;
  CInode *srci = nullptr;
  // 解析源绑定后才能判断本端是否承担导出责任。
  r = mdcache->path_traverse(mdr, cf, srcpath,
			     MDS_TRAVERSE_DISCOVER | MDS_TRAVERSE_PATH_LOCKED,
			     &trace, &srci);
  if (r > 0) return;
  ceph_assert(r == 0);

  CDentry *srcdn = trace.back();
  CDentry::linkage_t *srcdnl = srcdn->get_projected_linkage();
  dout(10) << " srcdn " << *srcdn << dendl;
  mdr->pin(srcdn);
  mdr->pin(srci);

  // stray?
  bool linkmerge = srcdnl->get_inode() == destdnl->get_inode();
  if (linkmerge)
    ceph_assert(srcdnl->is_primary() && destdnl->is_remote());
  CDentry *straydn = mdr->straydn;
  if (destdnl->is_primary() && !linkmerge)
    ceph_assert(straydn);

  mdr->set_op_stamp(mdr->peer_request->op_stamp);
  mdr->more()->srcdn_auth_mds = srcdn->authority().first;

  // set up commit waiter (early, to clean up any freezing etc we do)
  // 等待客户端或副本期间可能重入，最终决议只安装一次。
  if (!mdr->more()->peer_commit)
    mdr->more()->peer_commit = new C_MDS_PeerRenameCommit(this, mdr, srcdn, destdn, straydn);

  // am i srcdn auth?
  if (srcdn->is_auth()) {
    set<mds_rank_t> srcdnrep;
    srcdn->list_replicas(srcdnrep);

    bool reply_witness = false;
    // 仅源主链接的权威端负责冻结即将交接的 inode。
    if (srcdnl->is_primary() && !srcdnl->get_inode()->state_test(CInode::STATE_AMBIGUOUSAUTH)) {
      // freeze?
      // we need this to
      //  - avoid conflicting lock state changes
      //  - avoid concurrent updates to the inode
      //     (this could also be accomplished with the versionlock)
      int allowance = 3; // 1 for the mdr auth_pin, 1 for the link lock, 1 for the snap lock
      dout(10) << " freezing srci " << *srcdnl->get_inode() << " with allowance " << allowance << dendl;
      bool frozen_inode = srcdnl->get_inode()->freeze_inode(allowance);

      if (!frozen_inode) {
        // 等其他使用者退出，完成冻结前不能导出。
        srcdnl->get_inode()->add_waiter(CInode::WAIT_FROZEN, new C_MDS_RetryRequest(mdcache, mdr));
        return;
      }

      // unfreeze auth pin after freezing the inode to avoid queueing waiters
      // 完整冻结已阻止新操作，可以解除较早的权威固定限制。
      if (srcdnl->get_inode()->is_frozen_auth_pin())
        mdr->unfreeze_auth_pin();

      /*
       * set ambiguous auth for srci
       * NOTE: we don't worry about ambiguous cache expire as we do
       * with subtree migrations because all peers will pin
       * srcdn->get_inode() for duration of this rename.
       */
      // 在接收方接管之前标记权威未定。
      mdr->set_ambiguous_auth(srcdnl->get_inode());

      // just mark the source inode as ambiguous auth if more than two MDS are involved.
      // the leader will send another OP_RENAMEPREP peer request later.
      // 多参与方时先向主端补报源副本，稍后再接收正式准备。
      if (mdr->peer_request->witnesses.size() > 1) {
	dout(10) << " set srci ambiguous auth; providing srcdn replica list" << dendl;
	reply_witness = true;
      }

      // make sure bystanders have received all lock related messages
      // 向可用的旁观副本发送通知，等待此前锁消息被处理。
      for (set<mds_rank_t>::iterator p = srcdnrep.begin(); p != srcdnrep.end(); ++p) {
	if (*p == mdr->peer_to_mds ||
	    (mds->is_cluster_degraded() &&
	     !mds->mdsmap->is_clientreplay_or_active_or_stopping(*p)))
	  continue;
	auto notify = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RENAMENOTIFY);
	// 向现有副本发送顺序通知并将其加入待确认集合。
	mds->send_message_mds(notify, *p);
	mdr->more()->waiting_on_peer.insert(*p);
      }

      // make sure clients have received all cap related messages
      set<client_t> export_client_set;
      // 导出的能力决定哪些客户端必须先确认此前推送。
      mdcache->migrator->get_export_client_set(srcdnl->get_inode(), export_client_set);

      MDSGatherBuilder gather(g_ceph_context);
      // 为支持确认的打开会话登记异步等待，调用返回时推送仍可能未确认。
      flush_client_sessions(export_client_set, gather);
      if (gather.has_subs()) {
	// 先用一个占位代表全部会话，再激活集合，由汇总回调移除占位。
	mdr->more()->waiting_on_peer.insert(MDS_RANK_NONE);
	gather.set_finisher(new C_MDS_PeerRenameSessionsFlushed(this, mdr));
	gather.activate();
      }
    }

    // is witness list sufficient?
    for (set<mds_rank_t>::iterator p = srcdnrep.begin(); p != srcdnrep.end(); ++p) {
      if (*p == mdr->peer_to_mds ||
	  mdr->peer_request->witnesses.count(*p)) continue;
      dout(10) << " witness list insufficient; providing srcdn replica list" << dendl;
      reply_witness = true;
      break;
    }

    // 发现见证列表不完整时先返回副本集合，不能当作准备成功。
    if (reply_witness) {
      ceph_assert(!srcdnrep.empty());
      auto reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RENAMEPREPACK);
      reply->witnesses.swap(srcdnrep);
      mds->send_message_mds(reply, mdr->peer_to_mds);
      mdr->reset_peer_request();
      return;	
    }
    dout(10) << " witness list sufficient: includes all srcdn replicas" << dendl;
    // 通知或会话屏障未齐时保持请求等待。
    if (!mdr->more()->waiting_on_peer.empty()) {
      dout(10) << " still waiting for rename notify acks from "
	       << mdr->more()->waiting_on_peer << dendl;
      return;
    }
  // 本端为副本且主链接跨权威端移动时也要标记权威未定。
  } else if (srcdnl->is_primary() && srcdn->authority() != destdn->authority()) {
    // set ambiguous auth for srci on witnesses
    mdr->set_ambiguous_auth(srcdnl->get_inode());
  }

  // encode everything we'd need to roll this back... basically, just the original state.
  rename_rollback rollback;
  
  rollback.reqid = mdr->reqid;
  
  rollback.orig_src.dirfrag = srcdn->get_dir()->dirfrag();
  rollback.orig_src.dirfrag_old_mtime = srcdn->get_dir()->get_projected_fnode()->fragstat.mtime;
  rollback.orig_src.dirfrag_old_rctime = srcdn->get_dir()->get_projected_fnode()->rstat.rctime;
  rollback.orig_src.dname = srcdn->get_name();
  // 记录源原来是主链接还是远程链接，供反向恢复。
  if (srcdnl->is_primary())
    rollback.orig_src.ino = srcdnl->get_inode()->ino();
  else {
    ceph_assert(srcdnl->is_remote());
    rollback.orig_src.remote_ino = srcdnl->get_remote_ino();
    rollback.orig_src.remote_d_type = srcdnl->get_remote_d_type();
  }
  
  rollback.orig_dest.dirfrag = destdn->get_dir()->dirfrag();
  rollback.orig_dest.dirfrag_old_mtime = destdn->get_dir()->get_projected_fnode()->fragstat.mtime;
  rollback.orig_dest.dirfrag_old_rctime = destdn->get_dir()->get_projected_fnode()->rstat.rctime;
  rollback.orig_dest.dname = destdn->get_name();
  if (destdnl->is_primary())
    rollback.orig_dest.ino = destdnl->get_inode()->ino();
  else if (destdnl->is_remote()) {
    rollback.orig_dest.remote_ino = destdnl->get_remote_ino();
    rollback.orig_dest.remote_d_type = destdnl->get_remote_d_type();
  }
  
  // 暂存项存在时回滚也须撤销这次迁移。
  if (straydn) {
    rollback.stray.dirfrag = straydn->get_dir()->dirfrag();
    rollback.stray.dirfrag_old_mtime = straydn->get_dir()->get_projected_fnode()->fragstat.mtime;
    rollback.stray.dirfrag_old_rctime = straydn->get_dir()->get_projected_fnode()->rstat.rctime;
    rollback.stray.dname = straydn->get_name();
  }
  // 分别保存目标和源的原快照域信息。
  if (mdr->peer_request->desti_snapbl.length()) {
    CInode *oldin = destdnl->get_inode();
    if (oldin->snaprealm) {
      encode(true, rollback.desti_snapbl);
      oldin->encode_snap_blob(rollback.desti_snapbl);
    } else {
      encode(false, rollback.desti_snapbl);
    }
  }
  if (mdr->peer_request->srci_snapbl.length()) {
    if (srci->snaprealm) {
      encode(true, rollback.srci_snapbl);
      srci->encode_snap_blob(rollback.srci_snapbl);
    } else {
      encode(false, rollback.srci_snapbl);
    }
  }
  encode(rollback, mdr->more()->rollback_bl);
  // FIXME: rollback snaprealm
  dout(20) << " rollback is " << mdr->more()->rollback_bl.length() << " bytes" << dendl;

  // journal.
  mdr->ls = mdlog->get_current_segment();
  EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_rename_prep", mdr->reqid, mdr->peer_to_mds,
				      EPeerUpdate::OP_PREPARE, EPeerUpdate::RENAME);
  le->rollback = mdr->more()->rollback_bl;
  
  bufferlist blah;  // inode import data... obviously not used if we're the peer
  // 复用主端的投影规则，本端只记录自己负责的部分。
  _rename_prepare(mdr, &le->commit, &blah, srcdn, destdn, mdr->peer_request->alternate_name, straydn);

  // 空元数据记录无需写日志，仍须兑现缓存中的改名。
  if (le->commit.empty()) {
    dout(10) << " empty metablob, skipping journal" << dendl;
    delete le;
    mdr->ls = NULL;
    _logged_peer_rename(mdr, srcdn, destdn, straydn);
  } else {
    // 有持久变更时登记未决参与记录并等待准备日志完成。
    mdcache->add_uncommitted_peer(mdr->reqid, mdr->ls, mdr->peer_to_mds);
    mdr->more()->peer_update_journaled = true;
    // 日志完成回调接管参与方准备，本端先不发送成功确认。
    submit_mdlog_entry(le, new C_MDS_PeerRenamePrep(this, mdr, srcdn, destdn, straydn),
		       mdr, __func__);
    mdlog->flush();
  }
}

// 见证方应用改名并在需要时随确认导出 inode 和能力。
void Server::_logged_peer_rename(const MDRequestRef& mdr,
				  CDentry *srcdn, CDentry *destdn, CDentry *straydn)
{
  dout(10) << "_logged_peer_rename " << *mdr << dendl;

  // prepare ack
  ref_t<MMDSPeerRequest> reply;
  if (!mdr->aborted) {
    reply = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt, MMDSPeerRequest::OP_RENAMEPREPACK);
    // 显式告知主端本次是否留下需要提交的准备日志。
    if (!mdr->more()->peer_update_journaled)
      reply->mark_not_journaled();
  }

  CDentry::linkage_t *srcdnl = srcdn->get_linkage();
  //CDentry::linkage_t *straydnl = straydn ? straydn->get_linkage() : 0;

  // export srci?
  if (srcdn->is_auth() && srcdnl->is_primary()) {
    // set export bounds for CInode::encode_export()
    if (reply) {
      std::vector<CDir*> bounds;
      if (srcdnl->get_inode()->is_dir()) {
	srcdnl->get_inode()->get_dirfrags(bounds);
	for (const auto& bound : bounds) {
	  bound->state_set(CDir::STATE_EXPORTBOUND);
        }
      }

      map<client_t,entity_inst_t> exported_client_map;
      map<client_t, client_metadata_t> exported_client_metadata_map;
      bufferlist inodebl;
      // 由迁移器编码源对象及关联客户端，供目标端恢复会话。
      mdcache->migrator->encode_export_inode(srcdnl->get_inode(), inodebl,
					     exported_client_map,
					     exported_client_metadata_map);

      for (const auto& bound : bounds) {
	bound->state_clear(CDir::STATE_EXPORTBOUND);
      }

      // 客户端映射排在 inode 数据之前，与导入时的解码顺序一致。
      encode(exported_client_map, reply->inode_export, mds->mdsmap->get_up_features());
      encode(exported_client_metadata_map, reply->inode_export);
      reply->inode_export.claim_append(inodebl);
      reply->inode_export_v = srcdnl->get_inode()->get_version();
    }

    // remove mdr auth pin
    // 撤掉本请求在导出对象上的权威固定并记录导出角色。
    mdr->auth_unpin(srcdnl->get_inode());
    mdr->more()->is_inode_exporter = true;

    if (srcdnl->get_inode()->is_dirty())
      srcdnl->get_inode()->mark_clean();

    dout(10) << " exported srci " << *srcdnl->get_inode() << dendl;
  }

  // apply
  // 先应用本端目录项变更，再决定回送准备确认或执行中止。
  _rename_apply(mdr, srcdn, destdn, straydn);   

  CDentry::linkage_t *destdnl = destdn->get_linkage();

  // bump popularity
  mds->balancer->hit_dir(srcdn->get_dir(), META_POP_IWR);
  if (destdnl->get_inode() && destdnl->get_inode()->is_auth())
    mds->balancer->hit_inode(destdnl->get_inode(), META_POP_IWR);

  // done.
  mdr->reset_peer_request();
  mdr->straydn = 0;

  // 主端仍在等待准备结果时才发送已构造的导出信息。
  if (reply) {
    mds->send_message_mds(reply, mdr->peer_to_mds);
  } else {
    ceph_assert(mdr->aborted);
    dout(10) << " abort flag set, finishing" << dendl;
    mdcache->request_finish(mdr);
  }
}

// 按主端决议结束导出并提交，或恢复准备前的链接。
void Server::_commit_peer_rename(const MDRequestRef& mdr, int r,
				  CDentry *srcdn, CDentry *destdn, CDentry *straydn)
{
  dout(10) << "_commit_peer_rename " << *mdr << " r=" << r << dendl;

  CInode *in = destdn->get_linkage()->get_inode();

  inodeno_t migrated_stray;
  if (srcdn->is_auth() && srcdn->get_dir()->inode->is_stray())
    migrated_stray = in->ino();

  MDSContext::vec finished;
  if (r == 0) {
    // unfreeze+singleauth inode
    //  hmm, do i really need to delay this?
    if (mdr->more()->is_inode_exporter) {
      // drop our pins
      // we exported, clear out any xlocks that we moved to another MDS

      // 将导出 inode 上的本地独占锁转为迁移后的持有方式。
      for (auto i = mdr->locks.lower_bound(&in->versionlock);
	   i !=  mdr->locks.end(); ) {
	SimpleLock *lock = i->lock;
	if (lock->get_parent() != in)
	  break;
	// we only care about xlocks on the exported inode
	if (i->is_xlock() && !lock->is_locallock())
	  mds->locker->xlock_export(i++, mdr.get());
	else
	  ++i;
      }

      map<client_t,Capability::Import> peer_imported;
      auto bp = mdr->more()->inode_import.cbegin();
      decode(peer_imported, bp);

      dout(10) << " finishing inode export on " << *in << dendl;
      mdcache->migrator->finish_export_inode(in, mdr->peer_to_mds, peer_imported, finished);
      // 权威位置明确后唤醒等待单一权威的请求。
      mds->queue_waiters(finished);   // this includes SINGLEAUTH waiters.

      // unfreeze
      ceph_assert(in->is_frozen_inode());
      in->unfreeze_inode(finished);
    }

    // singleauth
    // 未承担导出的参与方也必须解除本次权威未定状态。
    if (mdr->more()->is_ambiguous_auth) {
      mdr->more()->rename_inode->clear_ambiguous_auth(finished);
      mdr->more()->is_ambiguous_auth = false;
    }

    if (straydn && mdr->more()->peer_update_journaled) {
      CInode *strayin = straydn->get_projected_linkage()->get_inode();
      if (strayin && !strayin->snaprealm)
	mdcache->clear_dirty_bits_for_stray(strayin);
    }

    mds->queue_waiters(finished);
    mdr->cleanup();

    // 只有写过准备日志才需补写提交记录。
    if (mdr->more()->peer_update_journaled) {
      // write a commit to the journal
      EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_rename_commit", mdr->reqid,
					  mdr->peer_to_mds, EPeerUpdate::OP_COMMIT,
					  EPeerUpdate::RENAME);
      submit_mdlog_entry(le, new C_MDS_CommittedPeer(this, mdr), mdr, __func__);
      mdlog->flush();
    } else {
      // 未写过准备记录时无需再为提交单独刷日志。
      _committed_peer(mdr);
    }
  } else {

    // abort
    //  rollback_bl may be empty if we froze the inode but had to provide an expanded
    // witness list from the leader, and they failed before we tried prep again.
    if (mdr->more()->rollback_bl.length()) {
      // 回滚已准备的导出前先恢复导出对象状态。
      if (mdr->more()->is_inode_exporter) {
	dout(10) << " reversing inode export of " << *in << dendl;
	in->abort_export();
      }
      // 裁决尚涉及原参与请求时只撤销变更，保留请求供后续处理。
      if (mdcache->is_ambiguous_peer_update(mdr->reqid, mdr->peer_to_mds)) {
	mdcache->remove_ambiguous_peer_update(mdr->reqid, mdr->peer_to_mds);
	// rollback but preserve the peer request
	do_rename_rollback(mdr->more()->rollback_bl, mdr->peer_to_mds, mdr, false);
	mdr->more()->rollback_bl.clear();
      } else
	do_rename_rollback(mdr->more()->rollback_bl, mdr->peer_to_mds, mdr, true);
    } else {
      dout(10) << " rollback_bl empty, not rollback back rename (leader failed after getting extra witnesses?)" << dendl;
      // singleauth
      // 若只交换了见证信息，解除权威未定状态即可收尾。
      if (mdr->more()->is_ambiguous_auth) {
	if (srcdn->is_auth())
	  mdr->more()->rename_inode->unfreeze_inode(finished);

	mdr->more()->rename_inode->clear_ambiguous_auth(finished);
	mdr->more()->is_ambiguous_auth = false;
      }
      mds->queue_waiters(finished);
      mdcache->request_finish(mdr);
    }
  }

  if (migrated_stray && mds->is_stopping())
    mdcache->shutdown_export_stray_finish(migrated_stray);
}

// 回滚时补回分片条目数、主链接递归统计及仍可恢复的时间。
static void _rollback_repair_dir(MutationRef& mut, CDir *dir,
				 rename_rollback::drec &r, utime_t ctime,
				 bool isdir, const nest_info_t &rstat)
{
  auto pf = dir->project_fnode(mut);
  pf->version = dir->pre_dirty();

  if (isdir) {
    pf->fragstat.nsubdirs += 1;
  } else {
    pf->fragstat.nfiles += 1;
  }    
  // 远程名字不重复累计目标文件的递归用量。
  if (r.ino) {
    pf->rstat.rbytes += rstat.rbytes;
    pf->rstat.rfiles += rstat.rfiles;
    pf->rstat.rsubdirs += rstat.rsubdirs;
    pf->rstat.rsnaps += rstat.rsnaps;
  }
  // 时间仍等于被撤销操作时才恢复旧值，避免覆盖后来修改。
  if (pf->fragstat.mtime == ctime) {
    pf->fragstat.mtime = r.dirfrag_old_mtime;
    if (pf->rstat.rctime == ctime)
      pf->rstat.rctime = r.dirfrag_old_rctime;
  }
  // 将目录内容与嵌套统计锁都登记为需要更新。
  mut->add_updated_lock(&dir->get_inode()->filelock);
  mut->add_updated_lock(&dir->get_inode()->nestlock);
}

// 保存回滚投影、三处目录项及两组快照通知直到日志完成。
struct C_MDS_LoggedRenameRollback : public ServerLogContext {
  // 回滚使用独立变更持有反向投影。
  MutationRef mut;
  // 原名字可能在本端没有副本，完成时按需恢复。
  CDentry *srcdn;
  // 仅源权威端用此版本标记恢复后的名字。
  version_t srcdnpv;
  // 目标需要还原为覆盖前的绑定类型。
  CDentry *destdn;
  // 暂存位置非空时要在恢复原主链接前解除临时绑定。
  CDentry *straydn;
  // 分开保存源与被覆盖对象的快照域通知，按客户端号索引。
  map<client_t,ref_t<MClientSnap>> splits[2];
  // 决定回滚后是否结束原参与请求，中止标志仍可要求结束。
  bool finish_mdr;
  C_MDS_LoggedRenameRollback(Server *s, MutationRef& m, const MDRequestRef& r,
			     CDentry *sd, version_t pv, CDentry *dd, CDentry *st,
			     map<client_t,ref_t<MClientSnap>> _splits[2], bool f) :
    ServerLogContext(s, r), mut(m), srcdn(sd), srcdnpv(pv), destdn(dd),
    straydn(st), finish_mdr(f) {
      // 把两组通知的所有权移给回调，避免依赖准备函数的局部容器。
      splits[0].swap(_splits[0]);
      splits[1].swap(_splits[1]);
    }
  // 回滚完成时同时交还独立变更与可能为空的原请求。
  void finish(int r) override {
    server->_rename_rollback_finish(mut, mdr, srcdn, srcdnpv,
				    destdn, straydn, splits, finish_mdr);
  }
};

// 根据准备时保存的绑定和版本，分角色反向重建重命名。
void Server::do_rename_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr,
				bool finish_mdr)
{
  rename_rollback rollback;
  auto p = rbl.cbegin();
  decode(rollback, p);

  dout(10) << "do_rename_rollback on " << rollback.reqid << dendl;
  // need to finish this update before sending resolve to claim the subtree
  mdcache->add_rollback(rollback.reqid, leader);

  // 使用原请求号创建回滚变更，允许在没有原活动请求时恢复。
  MutationRef mut(new MutationImpl(nullptr, utime_t(), rollback.reqid));
  mut->ls = mds->mdlog->get_current_segment();

  CDentry *srcdn = NULL;
  CDir *srcdir = mdcache->get_dirfrag(rollback.orig_src.dirfrag);
  // 原分片可能已变化，分别定位源和目标当前所在的分片。
  if (!srcdir)
    srcdir = mdcache->get_dirfrag(rollback.orig_src.dirfrag.ino, rollback.orig_src.dname);
  if (srcdir) {
    dout(10) << "  srcdir " << *srcdir << dendl;
    srcdn = srcdir->lookup(rollback.orig_src.dname);
    if (srcdn) {
      dout(10) << "   srcdn " << *srcdn << dendl;
      ceph_assert(srcdn->get_linkage()->is_null());
    } else
      dout(10) << "   srcdn not found" << dendl;
  } else
    dout(10) << "  srcdir not found" << dendl;

  CDentry *destdn = NULL;
  CDir *destdir = mdcache->get_dirfrag(rollback.orig_dest.dirfrag);
  if (!destdir)
    destdir = mdcache->get_dirfrag(rollback.orig_dest.dirfrag.ino, rollback.orig_dest.dname);
  if (destdir) {
    dout(10) << " destdir " << *destdir << dendl;
    destdn = destdir->lookup(rollback.orig_dest.dname);
    if (destdn)
      dout(10) << "  destdn " << *destdn << dendl;
    else
      dout(10) << "  destdn not found" << dendl;
  } else
    dout(10) << " destdir not found" << dendl;

  CInode *in = NULL;
  // 主链接可按记录的 inode 号找回源对象。
  if (rollback.orig_src.ino) {
    in = mdcache->get_inode(rollback.orig_src.ino);
    if (in && in->is_dir())
      ceph_assert(srcdn && destdn);
  } else
    in = mdcache->get_inode(rollback.orig_src.remote_ino);

  CDir *straydir = NULL;
  CDentry *straydn = NULL;
  // 若覆盖时使用暂存区，还需找到临时安置旧目标的位置。
  if (rollback.stray.dirfrag.ino) {
    straydir = mdcache->get_dirfrag(rollback.stray.dirfrag);
    if (straydir) {
      dout(10) << "straydir " << *straydir << dendl;
      straydn = straydir->lookup(rollback.stray.dname);
      if (straydn) {
	dout(10) << " straydn " << *straydn << dendl;
	ceph_assert(straydn->get_linkage()->is_primary());
      } else
	dout(10) << " straydn not found" << dendl;
    } else
      dout(10) << "straydir not found" << dendl;
  }

  CInode *target = NULL;
  // 区分旧目标主链接、远程链接和原本不存在三种状态。
  if (rollback.orig_dest.ino) {
    target = mdcache->get_inode(rollback.orig_dest.ino);
    if (target)
      ceph_assert(destdn && straydn);
  } else if (rollback.orig_dest.remote_ino)
    target = mdcache->get_inode(rollback.orig_dest.remote_ino);

  // can't use is_auth() in the resolve stage
  mds_rank_t whoami = mds->get_nodeid();
  // peer
  ceph_assert(!destdn || destdn->authority().first != whoami);
  ceph_assert(!straydn || straydn->authority().first != whoami);

  bool force_journal_src = false;
  bool force_journal_dest = false;
  // 即使不是名字权威端，也可能为恢复本地子树而必须写日志。
  if (in && in->is_dir() && srcdn->authority().first != whoami)
    force_journal_src = _need_force_journal(in, false);
  if (in && target && target->is_dir())
    force_journal_dest = _need_force_journal(in, true);
  
  version_t srcdnpv = 0;
  // repair src
  // 按原绑定类型恢复源名字，权威端另行投影目录版本。
  if (srcdn) {
    if (srcdn->authority().first == whoami)
      srcdnpv = srcdn->pre_dirty();
    if (rollback.orig_src.ino) {
      ceph_assert(in);
      srcdn->push_projected_linkage(in);
    } else
      srcdn->push_projected_linkage(rollback.orig_src.remote_ino,
				    rollback.orig_src.remote_d_type);
  }

  map<client_t,ref_t<MClientSnap>> splits[2];

  const CInode::mempool_inode *pip = nullptr;
  if (in) {
    bool projected;
    CDir *pdir = in->get_projected_parent_dir();
    // 由主父目录权威端投影 inode 的逆向变更。
    if (pdir->authority().first == whoami) {
      auto pi = in->project_inode(mut);
      pi.inode->version = in->pre_dirty();
      if (pdir != srcdir) {
	auto pf = pdir->project_fnode(mut);
	pf->version = pdir->pre_dirty();
      }
      // 仅撤销本次写下的时间，不能抹掉之后操作的时间戳。
      if (pi.inode->ctime == rollback.ctime)
	pi.inode->ctime = rollback.orig_src.old_ctime;
      projected = true;
    } else {
      if (in->get_inode()->ctime == rollback.ctime) {
	auto _inode = CInode::allocate_inode(*in->get_inode());
	_inode->ctime = rollback.orig_src.old_ctime;
	in->reset_inode(_inode);
      }
      projected = false;
    }
    pip = in->get_projected_inode().get();

    // 用保存的域信息恢复源的快照关系，在线时另备客户端通知。
    if (rollback.srci_snapbl.length() && in->snaprealm) {
      bool hadrealm;
      auto p = rollback.srci_snapbl.cbegin();
      decode(hadrealm, p);
      if (hadrealm) {
	if (projected && !mds->is_resolve()) {
	  sr_t *new_srnode = new sr_t();
	  decode(*new_srnode, p);
	  in->project_snaprealm(new_srnode);
	} else
	  decode(in->snaprealm->srnode, p);
      } else {
	SnapRealm *realm;
	if (rollback.orig_src.ino) {
	  ceph_assert(srcdir);
	  realm = srcdir->get_inode()->find_snaprealm();
	} else {
	  realm = in->snaprealm->parent;
	}
	if (!mds->is_resolve())
	  mdcache->prepare_realm_merge(in->snaprealm, realm, splits[0]);
	if (projected)
	  in->project_snaprealm(NULL);
	else
	  in->snaprealm->merge_to(realm);
      }
    }
  }

  // repair dest
  // 按覆盖前状态把目标还原为主链接、远程链接或空项。
  if (destdn) {
    // 原来存在主绑定时优先恢复被覆盖对象，再处理远程或空名字。
    if (rollback.orig_dest.ino && target) {
      destdn->push_projected_linkage(target);
    } else if (rollback.orig_dest.remote_ino) {
      destdn->push_projected_linkage(rollback.orig_dest.remote_ino,
				     rollback.orig_dest.remote_d_type);
    } else {
      // the dentry will be trimmed soon, it's ok to have wrong linkage
      if (rollback.orig_dest.ino)
	ceph_assert(mds->is_resolve());
      destdn->push_projected_linkage();
    }
  }

  // 目标复位后暂存位置不应再保留同一主链接。
  if (straydn)
    straydn->push_projected_linkage();

  if (target) {
    bool projected;
    CInode::inode_ptr ti;
    CDir *pdir = target->get_projected_parent_dir();
    if (pdir->authority().first == whoami) {
      auto pi = target->project_inode(mut);
      pi.inode->version = target->pre_dirty();
      if (pdir != srcdir) {
	auto pf = pdir->project_fnode(mut);
	pf->version = pdir->pre_dirty();
      }
      ti = pi.inode;
      projected = true;
    } else {
      ti = CInode::allocate_inode(*target->get_inode());
      projected = false;
    }

    if (ti->ctime == rollback.ctime)
      ti->ctime = rollback.orig_dest.old_ctime;
    // 暂存区内部移动与普通覆盖的链接数修正不同。
    if (MDS_INO_IS_STRAY(rollback.orig_src.dirfrag.ino)) {
      if (MDS_INO_IS_STRAY(rollback.orig_dest.dirfrag.ino))
	ceph_assert(!rollback.orig_dest.ino && !rollback.orig_dest.remote_ino);
      else
	ceph_assert(rollback.orig_dest.remote_ino &&
	       rollback.orig_dest.remote_ino == rollback.orig_src.ino);
    } else
      ti->nlink++;

    if (!projected)
      target->reset_inode(ti);

    // 目标快照域单独恢复，不能与源端通知混在一起。
    if (rollback.desti_snapbl.length() && target->snaprealm) {
      bool hadrealm;
      auto p = rollback.desti_snapbl.cbegin();
      decode(hadrealm, p);
      if (hadrealm) {
	if (projected && !mds->is_resolve()) {
	  sr_t *new_srnode = new sr_t();
	  decode(*new_srnode, p);
	  target->project_snaprealm(new_srnode);
	} else
	  decode(target->snaprealm->srnode, p);
      } else {
	SnapRealm *realm;
	if (rollback.orig_dest.ino) {
	  ceph_assert(destdir);
	  realm = destdir->get_inode()->find_snaprealm();
	} else {
	  realm = target->snaprealm->parent;
	}
	if (!mds->is_resolve())
	  mdcache->prepare_realm_merge(target->snaprealm, realm, splits[1]);
	if (projected)
	  target->project_snaprealm(NULL);
	else
	  target->snaprealm->merge_to(realm);
      }
    }
  }

  // 只有源名字的权威端负责修正对应分片的统计。
  if (srcdn && srcdn->authority().first == whoami) {
    nest_info_t blah;
    _rollback_repair_dir(mut, srcdir, rollback.orig_src, rollback.ctime,
			 in && in->is_dir(), pip ? pip->accounted_rstat : blah);
  }

  if (srcdn)
    dout(0) << " srcdn back to " << *srcdn << dendl;
  if (in)
    dout(0) << "  srci back to " << *in << dendl;
  if (destdn)
    dout(0) << " destdn back to " << *destdn << dendl;
  if (target)
    dout(0) << "  desti back to " << *target << dendl;
  
  // journal it
  EPeerUpdate *le = new EPeerUpdate(mdlog, "peer_rename_rollback", rollback.reqid, leader,
				      EPeerUpdate::OP_ROLLBACK, EPeerUpdate::RENAME);

  // 仅记录权威范围及恢复子树必需的源端路径。
  if (srcdn && (srcdn->authority().first == whoami || force_journal_src)) {
    le->commit.add_dir_context(srcdir);
    if (rollback.orig_src.ino)
      le->commit.add_primary_dentry(srcdn, 0, true);
    else
      le->commit.add_remote_dentry(srcdn, true);
  }

  if (!rollback.orig_src.ino && // remote linkage
      in && in->authority().first == whoami) {
    le->commit.add_dir_context(in->get_projected_parent_dir());
    le->commit.add_primary_dentry(in->get_projected_parent_dn(), in, true);
  }

  if (force_journal_dest) {
    ceph_assert(rollback.orig_dest.ino);
    le->commit.add_dir_context(destdir);
    le->commit.add_primary_dentry(destdn, 0, true);
  }

  // peer: no need to journal straydn

  if (target && target != in && target->authority().first == whoami) {
    ceph_assert(rollback.orig_dest.remote_ino);
    le->commit.add_dir_context(target->get_projected_parent_dir());
    le->commit.add_primary_dentry(target->get_projected_parent_dn(), target, true);
  }

  // 回滚目录迁移时记录重建权威边界所需的分片。
  if (in && in->is_dir() && (srcdn->authority().first == whoami || force_journal_src)) {
    dout(10) << " noting renamed dir ino " << in->ino() << " in metablob" << dendl;
    le->commit.renamed_dirino = in->ino();
    if (srcdn->authority().first == whoami) {
      auto&& ls = in->get_dirfrags();
      for (const auto& dir : ls) {
	if (!dir->is_auth())
	  le->commit.renamed_dir_frags.push_back(dir->get_frag());
      }
      dout(10) << " noting renamed dir open frags " << le->commit.renamed_dir_frags << dendl;
    }
  } else if (force_journal_dest) {
    dout(10) << " noting rename target ino " << target->ino() << " in metablob" << dendl;
    le->commit.renamed_dirino = target->ino();
  }
  
  // 先投影旧目标归位，再把源目录移回原父。
  if (target && target->is_dir()) {
    ceph_assert(destdn);
    mdcache->project_subtree_rename(target, straydir, destdir);
  }

  if (in && in->is_dir()) {
    ceph_assert(srcdn);
    mdcache->project_subtree_rename(in, destdir, srcdir);
  }

  // 未记准备日志的在线参与方只需恢复内存投影。
  if (mdr && !mdr->more()->peer_update_journaled) {
    ceph_assert(le->commit.empty());
    delete le;
    mut->ls = NULL;
    _rename_rollback_finish(mut, mdr, srcdn, srcdnpv, destdn, straydn, splits, finish_mdr);
  } else {
    ceph_assert(!le->commit.empty());
    if (mdr)
      mdr->more()->peer_update_journaled = false;
    // 其余路径把回滚对象交给日志回调，等待安全后再应用。
    MDSLogContextBase *fin = new C_MDS_LoggedRenameRollback(this, mut, mdr,
							    srcdn, srcdnpv, destdn, straydn,
							    splits, finish_mdr);
    // 已有持久准备记录时，回滚结果也要通过日志确认。
    submit_mdlog_entry(le, fin, mdr, __func__);
    mdlog->flush();
  }
}

// 兑现反向链接变更，恢复子树并解除迁移等待。
void Server::_rename_rollback_finish(MutationRef& mut, const MDRequestRef& mdr, CDentry *srcdn,
				     version_t srcdnpv, CDentry *destdn, CDentry *straydn,
				     map<client_t,ref_t<MClientSnap>> splits[2], bool finish_mdr)
{
  dout(10) << "_rename_rollback_finish " << mut->reqid << dendl;

  // 按暂存、目标、源的次序弹出投影，避免同时出现两个主链接。
  if (straydn) {
    straydn->get_dir()->unlink_inode(straydn);
    straydn->pop_projected_linkage();
  }
  if (destdn) {
    destdn->get_dir()->unlink_inode(destdn);
    destdn->pop_projected_linkage();
  }
  if (srcdn) {
    srcdn->pop_projected_linkage();
    // 源权威端按回滚版本标脏名字，并恢复主 inode 的权威身份。
    if (srcdn->authority().first == mds->get_nodeid()) {
      srcdn->mark_dirty(srcdnpv, mut->ls);
      if (srcdn->get_linkage()->is_primary())
	srcdn->get_linkage()->get_inode()->state_set(CInode::STATE_AUTH);
    }
  }

  // 应用回滚的 inode 与目录统计后再修复子树边界。
  mut->apply();

  if (srcdn && srcdn->get_linkage()->is_primary()) {
    CInode *in = srcdn->get_linkage()->get_inode();
    if (in && in->is_dir()) {
      ceph_assert(destdn);
      mdcache->adjust_subtree_after_rename(in, destdn->get_dir(), true);
    }
  }

  if (destdn) {
    CInode *oldin = destdn->get_linkage()->get_inode();
    // update subtree map?
    if (oldin && oldin->is_dir()) {
      ceph_assert(straydn);
      mdcache->adjust_subtree_after_rename(oldin, straydn->get_dir(), true);
    }
  }

  // 恢复裁决期间尝试裁剪已无本地权威的子树。
  if (mds->is_resolve()) {
    CDir *root = NULL;
    if (straydn)
      root = mdcache->get_subtree_root(straydn->get_dir());
    else if (destdn)
      root = mdcache->get_subtree_root(destdn->get_dir());
    if (root)
      mdcache->try_trim_non_auth_subtree(root);
  } else {
    // 在线回滚先送出目标侧再送出源侧的快照域通知。
    mdcache->send_snaps(splits[1]);
    mdcache->send_snaps(splits[0]);
  }

  if (mdr) {
    MDSContext::vec finished;
    if (mdr->more()->is_ambiguous_auth) {
      if (srcdn->is_auth())
	mdr->more()->rename_inode->unfreeze_inode(finished);

      mdr->more()->rename_inode->clear_ambiguous_auth(finished);
      mdr->more()->is_ambiguous_auth = false;
    }
    // 将冻结和权威未定状态解除后收集的等待者交给 rank 重新调度。
    mds->queue_waiters(finished);
    // 保留请求的回滚也要尊重等待期间到达的中止。
    if (finish_mdr || mdr->aborted)
      mdcache->request_finish(mdr);
    else
      mdr->more()->peer_rolling_back = false;
  }

  // 用回滚变更保留的请求号消除缓存中的恢复等待。
  mdcache->finish_rollback(mut->reqid, mdr);

  mut->cleanup();
}

// 主端区分中断、补充见证列表和真正的准备成功。
void Server::handle_peer_rename_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack)
{
  dout(10) << "handle_peer_rename_prep_ack " << *mdr
	   << " witnessed by " << ack->get_source()
	   << " " << *ack << dendl;
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  // note peer
  mdr->more()->peers.insert(from);
  // 源权威端确认冻结后在主端镜像权威未定状态。
  if (mdr->more()->srcdn_auth_mds == from &&
      mdr->more()->is_remote_frozen_authpin &&
      !mdr->more()->is_ambiguous_auth) {
    mdr->set_ambiguous_auth(mdr->more()->rename_inode);
  }

  // witnessed?  or add extra witnesses?
  ceph_assert(mdr->more()->witnessed.count(from) == 0);
  if (ack->is_interrupted()) {
    dout(10) << " peer request interrupted, noop" << dendl;
  // 回复没有追加见证者时才把发送方计入已见证集合。
  } else if (ack->witnesses.empty()) {
    mdr->more()->witnessed.insert(from);
    if (!ack->is_not_journaled())
      mdr->more()->has_journaled_peers = true;
  } else {
    dout(10) << " extra witnesses (srcdn replicas) are " << ack->witnesses << dendl;
    // 从追加集合排除本端，下次分派再联系新增参与方。
    mdr->more()->extra_witnesses = ack->witnesses;
    mdr->more()->extra_witnesses.erase(mds->get_nodeid());  // not me!
  }

  // srci import?
  // 留存导出的 inode 内容和版本，供目标端准备导入。
  if (ack->inode_export.length()) {
    dout(10) << " got srci import" << dendl;
    mdr->more()->inode_import.share(ack->inode_export);
    mdr->more()->inode_import_v = ack->inode_export_v;
  }

  // remove from waiting list
  ceph_assert(mdr->more()->waiting_on_peer.count(from));
  mdr->more()->waiting_on_peer.erase(from);

  // 等待集合清空只表示可重新分派，可能还要发下一轮准备。
  if (mdr->more()->waiting_on_peer.empty())
    dispatch_client_request(mdr);  // go again!
  else 
    dout(10) << "still waiting on peers " << mdr->more()->waiting_on_peer << dendl;
}

// 收到副本通知确认后只移除仍在等待的发送方。
void Server::handle_peer_rename_notify_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack)
{
  dout(10) << "handle_peer_rename_notify_ack " << *mdr << " from mds."
	   << ack->get_source() << dendl;
  ceph_assert(mdr->is_peer());
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  if (mdr->more()->waiting_on_peer.count(from)) {
    mdr->more()->waiting_on_peer.erase(from);

    if (mdr->more()->waiting_on_peer.empty()) {
      // 最后一份确认到达且仍有准备消息时才恢复参与方执行。
      if (mdr->peer_request)
	dispatch_peer_request(mdr);
    } else 
      dout(10) << " still waiting for rename notify acks from "
	       << mdr->more()->waiting_on_peer << dendl;
  }
}

// 移除会话占位后，仅在副本确认也已收齐且准备消息仍在时恢复执行。
void Server::_peer_rename_sessions_flushed(const MDRequestRef& mdr)
{
  dout(10) << "_peer_rename_sessions_flushed " << *mdr << dendl;

  if (mdr->more()->waiting_on_peer.count(MDS_RANK_NONE)) {
    mdr->more()->waiting_on_peer.erase(MDS_RANK_NONE);

    if (mdr->more()->waiting_on_peer.empty()) {
      if (mdr->peer_request)
	dispatch_peer_request(mdr);
    } else
      dout(10) << " still waiting for rename notify acks from "
	<< mdr->more()->waiting_on_peer << dendl;
  }
}

// snaps
// 在权威目录快照视图中按续读位置分页列举快照。
void Server::handle_client_lssnap(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  // traverse to path
  CInode *diri = try_get_auth_inode(mdr, req->get_filepath().get_ino());
  if (!diri)
    return;
  // looked up by ino (not via a path helper), so do the quarantine block
  // check here for clients that can't be refused via check_access()
  if (check_quarantine_block(mdr, diri))
    return;

  if (!diri->is_dir()) {
    respond_to_request(mdr, -ENOTDIR);
    return;
  }
  dout(10) << "lssnap on " << *diri << dendl;

  // lock snap
  // 读稳本目录和祖先快照关系后校验读取权限。
  if (!mds->locker->try_rdlock_snap_layout(diri, mdr))
    return;

  if (!check_access(mdr, diri, MAY_READ))
    return;

  SnapRealm *realm = diri->find_snaprealm();
  map<snapid_t,const SnapInfo*> infomap;
  realm->get_snap_info(infomap, diri->get_oldest_snap());

  unsigned max_entries = req->head.args.readdir.max_entries;
  // 未指定条目上限时以可见快照集合大小作为本页上界。
  if (!max_entries)
    max_entries = infomap.size();
  int max_bytes = req->head.args.readdir.max_bytes;
  if (!max_bytes)
    // make sure at least one item can be encoded
    max_bytes = (512 << 10) + mds->mdsmap->get_max_xattr_size();

  __u64 last_snapid = 0;
  auto offset_str = std::string(req->get_string2());
  // 将客户端上次返回的名字解析成可排序的快照号。
  if (!offset_str.empty())
    last_snapid = realm->resolve_snapname(offset_str, diri->ino());

  //Empty DirStat
  bufferlist dirbl;
  static DirStat empty;
  CDir::encode_dirstat(dirbl, mdr->session->info, empty);

  max_bytes -= dirbl.length() - sizeof(__u32) + sizeof(__u8) * 2;

  __u32 num = 0;
  bufferlist dnbl;
  auto p = infomap.upper_bound(last_snapid);
  // 沿快照号顺序遍历，到达条数限制或字节预算时保留续读位置。
  for (; p != infomap.end() && num < max_entries; ++p) {
    dout(10) << p->first << " -> " << *p->second << dendl;

    // actual
    string snap_name;
    // 本目录快照与继承快照采用不同的显示名。
    if (p->second->ino == diri->ino())
      snap_name = p->second->name;
    else
      snap_name = p->second->get_long_name();

    unsigned start_len = dnbl.length();
    // 先检查名字和租约空间，再尝试编码历史 inode。
    if (int(start_len + snap_name.length() + sizeof(__u32) + sizeof(LeaseStat)) > max_bytes)
      break;

    encode(snap_name, dnbl);

    //infinite lease
    LeaseStat e(CEPH_LEASE_VALID, -1, 0);
    e.alternate_name = std::string(p->second->alternate_name);
    mds->locker->encode_lease(dnbl, mdr->session->info, e);
    dout(20) << "encode_infinite_lease" << dendl;

    // 按该项快照号编码目录当时的属性，不能使用当前版本。
    int r = diri->encode_inodestat(dnbl, mdr->session, realm, p->first, max_bytes - (int)dnbl.length());
    // 属性超出预算时回退本条记录，保持返回条数与数据一致。
    if (r < 0) {
      bufferlist keep;
      keep.substr_of(dnbl, 0, start_len);
      dnbl.swap(keep);
      break;
    }
    ++num;
  }

  encode(num, dirbl);
  __u16 flags = 0;
  // 到达末尾且没有续读起点时才标明完整。
  if (p == infomap.end()) {
    flags = CEPH_READDIR_FRAG_END;
    if (last_snapid == 0)
      flags |= CEPH_READDIR_FRAG_COMPLETE;
  }
  encode(flags, dirbl);
  dirbl.claim_append(dnbl);
  
  mdr->reply_extra_bl = dirbl;
  mdr->tracei = diri;
  respond_to_request(mdr, 0);
}


// MKSNAP

// 保留新快照描述，供日志完成后选择通知和应答版本。
struct C_MDS_mksnap_finish : public ServerLogContext {
  // 由请求固定的目录接收快照域投影。
  CInode *diri;
  // 复制快照描述，保留事务完成后回复需要的快照号。
  SnapInfo info;
  C_MDS_mksnap_finish(Server *s, const MDRequestRef& r, CInode *di, SnapInfo &i) :
    ServerLogContext(s, r), diri(di), info(i) {}
  // 日志安全后才提交快照表的创建事务。
  void finish(int r) override {
    server->_mksnap_finish(mdr, diri, info);
  }
};

// 创建快照依次经过特性检查、快照表准备和本地日志提交。
void Server::handle_client_mksnap(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  // make sure we have as new a map as the client
  // 先等客户端所见的 MDSMap，避免按旧策略拒绝新开放的快照操作。
  if (req->get_mdsmap_epoch() > mds->mdsmap->get_epoch()) {
    mds->wait_for_mdsmap(req->get_mdsmap_epoch(), new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }
  if (!mds->mdsmap->allows_snaps()) {
    // you can't make snapshots until you set an option right now
    dout(5) << "new snapshots are disabled for this fs" << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }

  CInode *diri = try_get_auth_inode(mdr, req->get_filepath().get_ino());
  if (!diri)
    return;
  // looked up by ino (not via a path helper), so do the quarantine block
  // check here for clients that can't be refused via check_access()
  if (check_quarantine_block(mdr, diri))
    return;

  // dir only
  if (!diri->is_dir()) {
    respond_to_request(mdr, -ENOTDIR);
    return;
  }
  if (diri->is_system() && !diri->is_root()) {
    // no snaps in system dirs (root is ok)
    dout(5) << "is an internal system dir" << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }
  
  std::string_view snapname = req->get_filepath().last_dentry();

  // 快照操作还受调用者用户编号范围限制。
  if (mdr->client_request->get_caller_uid() < g_conf()->mds_snap_min_uid || mdr->client_request->get_caller_uid() > g_conf()->mds_snap_max_uid) {
    dout(20) << "mksnap " << snapname << " on " << *diri << " denied to uid " << mdr->client_request->get_caller_uid() << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }
  
  dout(10) << "mksnap " << snapname << " on " << *diri << dendl;

  // lock snap
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;
    // 独占本目录快照锁并读稳上级快照关系。
    lov.add_xlock(&diri->snaplock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;

    if (CDentry *pdn = diri->get_projected_parent_dn(); pdn) {
      if (!mds->locker->try_rdlock_snap_layout(pdn->get_dir()->get_inode(), mdr))
	return;
    }
    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  // 写目录权限之外还必须允许快照操作。
  if (!check_access(mdr, diri, MAY_WRITE|MAY_SNAPSHOT))
    return;

  // 子卷内只允许在子卷根创建快照。
  if (inodeno_t subvol_ino = diri->find_snaprealm()->get_subvolume_ino();
      (subvol_ino && subvol_ino != diri->ino())) {
    dout(5) << "is a descendent of a subvolume dir" << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }

  // check if we can create any more snapshots
  // we don't allow any more if we are already at or beyond the limit
  // 达到目录快照数上限时不再申请新的快照号。
  if (diri->snaprealm &&
      diri->snaprealm->get_snaps().size() >= max_snaps_per_dir) {
    respond_to_request(mdr, -EMLINK);
    return;
  }

  // make sure name is unique
  // 同名快照已存在时在申请事务之前返回已存在。
  if (diri->snaprealm &&
      diri->snaprealm->exists(snapname)) {
    respond_to_request(mdr, -EEXIST);
    return;
  }
  // 排除空名、超长名及留给继承快照的下划线前缀。
  if (snapname.length() == 0 ||
      snapname.length() > snapshot_name_max ||
      snapname[0] == '_') {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // allocate a snapid
  // 首次进入时异步申请事务，重入后复用已分配的事务号。
  if (!mdr->more()->stid) {
    // prepare an stid
    mds->snapclient->prepare_create(diri->ino(), snapname,
				    mdr->get_mds_stamp(),
				    &mdr->more()->stid, &mdr->more()->snapidbl,
				    new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }

  version_t stid = mdr->more()->stid;
  // 从准备结果解出快照号，不能用表事务号代替。
  snapid_t snapid;
  auto p = mdr->more()->snapidbl.cbegin();
  decode(snapid, p);
  dout(10) << " stid " << stid << " snapid " << snapid << dendl;

  ceph_assert(mds->snapclient->get_cached_version() >= stid);

  SnapPayload payload;
  // 旧客户端可能携带其他格式，创建时允许忽略无法解码的元数据。
  if (req->get_data().length()) {
    try {
      auto iter = req->get_data().cbegin();
      decode(payload, iter);
    } catch (const ceph::buffer::error &e) {
      // backward compat -- client sends xattr bufferlist. however,
      // that is not used anywhere -- so (log and) ignore.
      dout(20) << ": no metadata in payload (old client?)" << dendl;
    }
  }

  // journal
  SnapInfo info;
  info.ino = diri->ino();
  info.snapid = snapid;
  info.name = snapname;
  info.alternate_name = req->get_alternate_name();
  info.stamp = mdr->get_op_stamp();
  info.metadata = payload.metadata;

  // 投影目录及其快照域，记录创建时间和新版本。
  auto pi = diri->project_inode(mdr, false, true);
  pi.inode->ctime = info.stamp;
  if (info.stamp > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = info.stamp;
  pi.inode->rstat.rsnaps++;
  pi.inode->version = diri->pre_dirty();

  // project the snaprealm
  auto &newsnap = *pi.snapnode;
  newsnap.created = snapid;
  // 将新快照描述插入投影域，已有相同编号时用本次描述覆盖。
  auto em = newsnap.snaps.emplace(std::piecewise_construct, std::forward_as_tuple(snapid), std::forward_as_tuple(info));
  if (!em.second)
    em.first->second = info;
  newsnap.seq = snapid;
  newsnap.last_created = snapid;
  newsnap.last_modified = info.stamp;
  newsnap.change_attr++;

  // journal the inode changes
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "mksnap");

  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 将快照表事务和目录变更记在同一日志事件内。
  le->metablob.add_table_transaction(TABLE_SNAP, stid);
  mdcache->predirty_journal_parents(mdr, &le->metablob, diri, 0, PREDIRTY_PRIMARY, false);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, diri);

  // journal the snaprealm changes
  // 直接等待日志完成，后续由快照专用回调提交表事务。
  submit_mdlog_entry(le, new C_MDS_mksnap_finish(this, mdr, diri, info),
                     mdr, __func__);
  mdlog->flush();
}

// 本地日志完成后应用新域并通知其他 rank 和客户端。
void Server::_mksnap_finish(const MDRequestRef& mdr, CInode *diri, SnapInfo &info)
{
  dout(10) << "_mksnap_finish " << *mdr << " " << info << dendl;

  // 原先没有独立快照域时需发送拆分通知。
  int op = (diri->snaprealm? CEPH_SNAP_OP_CREATE : CEPH_SNAP_OP_SPLIT);

  mdr->apply();

  // 提交先前准备的表事务，关联负责恢复的日志段。
  mds->snapclient->commit(mdr->more()->stid, mdr->ls);

  // create snap
  dout(10) << "snaprealm now " << *diri->snaprealm << dendl;

  // notify other mds
  // 向其他 rank 传播创建或拆分，再使本地依赖该域的视图失效。
  mdcache->send_snap_update(diri, mdr->more()->stid, op);

  mdcache->do_realm_invalidate_and_update_notify(diri, op);

  // yay
  mdr->in[0] = diri;
  // 使用新快照号构造创建结果。
  mdr->snapid = info.snapid;
  mdr->tracei = diri;
  respond_to_request(mdr, 0);
}


// RMSNAP

// 删除回调保存被移除的快照号，独立于删除事务序号。
struct C_MDS_rmsnap_finish : public ServerLogContext {
  // 快照所属目录，完成后需发送域更新。
  CInode *diri;
  // 保留被删除的快照号，不能用新的域序号替代。
  snapid_t snapid;
  C_MDS_rmsnap_finish(Server *s, const MDRequestRef& r, CInode *di, snapid_t sn) :
    ServerLogContext(s, r), diri(di), snapid(sn) {}
  // 销毁回调继续提交快照表事务并通知其他持有者。
  void finish(int r) override {
    server->_rmsnap_finish(mdr, diri, snapid);
  }
};

// 只允许删除本目录拥有的快照，并同步更新快照表与目录域。
void Server::handle_client_rmsnap(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  CInode *diri = try_get_auth_inode(mdr, req->get_filepath().get_ino());
  if (!diri)
    return;
  // looked up by ino (not via a path helper), so do the quarantine block
  // check here for clients that can't be refused via check_access()
  if (check_quarantine_block(mdr, diri))
    return;

  if (!diri->is_dir()) {
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  std::string_view snapname = req->get_filepath().last_dentry();

  if (mdr->client_request->get_caller_uid() < g_conf()->mds_snap_min_uid || mdr->client_request->get_caller_uid() > g_conf()->mds_snap_max_uid) {
    dout(20) << "rmsnap " << snapname << " on " << *diri << " denied to uid " << mdr->client_request->get_caller_uid() << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }

  dout(10) << "rmsnap " << snapname << " on " << *diri << dendl;

  // does snap exist?
  // 下划线开头指向继承快照，不能从子目录删除。
  if (snapname.length() == 0 || snapname[0] == '_') {
    respond_to_request(mdr, -EINVAL);   // can't prune a parent snap, currently.
    return;
  }
  // 只能销毁当前快照域中确实存在的本地快照。
  if (!diri->snaprealm || !diri->snaprealm->exists(snapname)) {
    respond_to_request(mdr, -ENOENT);
    return;
  }
  snapid_t snapid = diri->snaprealm->resolve_snapname(snapname, diri->ino());
  dout(10) << " snapname " << snapname << " is " << snapid << dendl;
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;
    // 独占本地快照关系并沿父链取得快照读锁。
    lov.add_xlock(&diri->snaplock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;
    if (CDentry *pdn = diri->get_projected_parent_dn(); pdn) {
      if (!mds->locker->try_rdlock_snap_layout(pdn->get_dir()->get_inode(), mdr))
	return;
    }
    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  // 在锁定的快照关系下复核目录写入和快照操作权限。
  if (!check_access(mdr, diri, MAY_WRITE|MAY_SNAPSHOT))
    return;

  // prepare
  // 先准备销毁事务，等待期间保留原请求。
  if (!mdr->more()->stid) {
    mds->snapclient->prepare_destroy(diri->ino(), snapid,
				     &mdr->more()->stid, &mdr->more()->snapidbl,
				     new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }
  version_t stid = mdr->more()->stid;
  auto p = mdr->more()->snapidbl.cbegin();
  snapid_t seq;
  // 返回的序号用于推进域版本，被删除的仍是原快照号。
  decode(seq, p);  
  dout(10) << " stid is " << stid << ", seq is " << seq << dendl;

  ceph_assert(mds->snapclient->get_cached_version() >= stid);

  // journal
  auto pi = diri->project_inode(mdr, false, true);
  pi.inode->version = diri->pre_dirty();
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->rstat.rsnaps--;
  
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "rmsnap");
  
  // project the snaprealm
  auto &newnode = *pi.snapnode;
  // 按原编号删除快照，域版本和最近销毁序号使用表服务返回的新序号。
  newnode.snaps.erase(snapid);
  newnode.seq = seq;
  newnode.last_destroyed = seq;
  newnode.last_modified = mdr->get_op_stamp();
  newnode.change_attr++;

  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 将销毁事务号附到目录更新，恢复时可据此继续提交。
  le->metablob.add_table_transaction(TABLE_SNAP, stid);
  mdcache->predirty_journal_parents(mdr, &le->metablob, diri, 0, PREDIRTY_PRIMARY, false);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, diri);

  // 以原快照号构造专用回调，等待本地删除日志安全。
  submit_mdlog_entry(le, new C_MDS_rmsnap_finish(this, mdr, diri, snapid),
                     mdr, __func__);
  mdlog->flush();
}

// 应用删除投影后提交表事务并传播销毁通知。
void Server::_rmsnap_finish(const MDRequestRef& mdr, CInode *diri, snapid_t snapid)
{
  dout(10) << "_rmsnap_finish " << *mdr << " " << snapid << dendl;
  snapid_t stid = mdr->more()->stid;

  mdr->apply();

  // 本地投影生效后才向快照表提交销毁事务。
  mds->snapclient->commit(stid, mdr->ls);

  dout(10) << "snaprealm now " << *diri->snaprealm << dendl;

  // notify other mds
  // 通知其他 rank 后使本地快照域缓存失效并更新客户端。
  mdcache->send_snap_update(diri, mdr->more()->stid, CEPH_SNAP_OP_DESTROY);

  mdcache->do_realm_invalidate_and_update_notify(diri, CEPH_SNAP_OP_DESTROY);

  // yay
  mdr->in[0] = diri;
  mdr->tracei = diri;
  mdr->snapid = snapid;
  respond_to_request(mdr, 0);

  // purge snapshot data
  diri->purge_stale_snap_data(diri->snaprealm->get_snaps());
}

// 重命名和快照元数据变更共用更新完成回调。
struct C_MDS_SnapMutateGeneric_finish : public ServerLogContext {
  // 保存已投影新快照信息的目录。
  CInode *diri;
  // 名字或元数据改变后仍使用原快照编号。
  snapid_t snapid;
  C_MDS_SnapMutateGeneric_finish(Server *s, const MDRequestRef& r, CInode *di, snapid_t sn) :
    ServerLogContext(s, r), diri(di), snapid(sn) {}
  // 用更新事件统一完成两种保持快照编号不变的操作。
  void finish(int r) override {
    server->_snap_mutate_generic_finish(mdr, diri, snapid);
  }
};

// 重命名只改变同一目录内已有快照的名字。
void Server::handle_client_renamesnap(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;
  if (req->get_filepath().get_ino() != req->get_filepath2().get_ino()) {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  CInode *diri = try_get_auth_inode(mdr, req->get_filepath().get_ino());
  if (!diri)
    return;
  // looked up by ino (not via a path helper), so do the quarantine block
  // check here for clients that can't be refused via check_access()
  if (check_quarantine_block(mdr, diri))
    return;

  if (!diri->is_dir()) { // dir only
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  if (mdr->client_request->get_caller_uid() < g_conf()->mds_snap_min_uid ||
      mdr->client_request->get_caller_uid() > g_conf()->mds_snap_max_uid) {
    respond_to_request(mdr, -EPERM);
    return;
  }

  std::string_view dstname = req->get_filepath().last_dentry();
  std::string_view srcname = req->get_filepath2().last_dentry();
  dout(10) << "renamesnap " << srcname << "->" << dstname << " on " << *diri << dendl;

  // 源必须是本域快照，目标不能占用继承名字或已有名字。
  if (srcname.length() == 0 || srcname[0] == '_') {
    respond_to_request(mdr, -EINVAL);   // can't rename a parent snap.
    return;
  }
  if (!diri->snaprealm || !diri->snaprealm->exists(srcname)) {
    respond_to_request(mdr, -ENOENT);
    return;
  }
  if (dstname.length() == 0 || dstname[0] == '_') {
    respond_to_request(mdr, -EINVAL);
    return;
  }
  // 目标名字已存在时不能覆盖另一份快照。
  if (diri->snaprealm->exists(dstname)) {
    respond_to_request(mdr, -EEXIST);
    return;
  }

  snapid_t  snapid = diri->snaprealm->resolve_snapname(srcname, diri->ino());

  dout(10) << " snapname " << srcname << " is " << snapid << dendl;

  // lock snap
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;
    // 快照独占锁稳定名字映射，父目录快照关系在读锁下检查。
    lov.add_xlock(&diri->snaplock);
    if (!mds->locker->acquire_locks(mdr, lov))
      return;
    if (CDentry *pdn = diri->get_projected_parent_dn(); pdn) {
      if (!mds->locker->try_rdlock_snap_layout(pdn->get_dir()->get_inode(), mdr))
	return;
    }
    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  // 修改快照名也要求目录写入权限与快照操作权限。
  if (!check_access(mdr, diri, MAY_WRITE|MAY_SNAPSHOT))
    return;

    // prepare
  // 复用原快照号向表服务准备新名字。
  if (!mdr->more()->stid) {
    mds->snapclient->prepare_update(diri->ino(), snapid, dstname, utime_t(),
				    &mdr->more()->stid,
				    new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }

  version_t stid = mdr->more()->stid;
  dout(10) << " stid is " << stid << dendl;

  ceph_assert(mds->snapclient->get_cached_version() >= stid);

  // journal
  // 投影快照节点，保留快照身份并更新变更信息。
  auto pi = diri->project_inode(mdr, false, true);
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->version = diri->pre_dirty();

  // project the snaprealm
  auto &newsnap = *pi.snapnode;
  auto it = newsnap.snaps.find(snapid);
  ceph_assert(it != newsnap.snaps.end());
  // 只更新原编号对应的名字和域变更信息。
  it->second.name = dstname;
  newsnap.last_modified = mdr->get_op_stamp();
  newsnap.change_attr++;

  // journal the inode changes
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "renamesnap");

  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 在日志中关联本次快照表更新与目录投影。
  le->metablob.add_table_transaction(TABLE_SNAP, stid);
  mdcache->predirty_journal_parents(mdr, &le->metablob, diri, 0, PREDIRTY_PRIMARY, false);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, diri);

  // journal the snaprealm changes
  // 改名与键值修改都通过同一种快照更新回调发布。
  submit_mdlog_entry(le, new C_MDS_SnapMutateGeneric_finish(this, mdr, diri, snapid),
                     mdr, __func__);
  mdlog->flush();
}

// Finisher method for updating any snapshot metadata, be it custom user metadata
// or snapshot name
// 快照更新日志完成后提交表事务并传播更新事件。
void Server::_snap_mutate_generic_finish(const MDRequestRef& mdr, CInode *diri, snapid_t snapid)
{
  dout(10) << __func__ << " " << *mdr << " " << snapid << dendl;

  mdr->apply();

  mds->snapclient->commit(mdr->more()->stid, mdr->ls);

  dout(10) << "snaprealm now " << *diri->snaprealm << dendl;

  // notify other mds
  // 先同步其他 rank，再通知依赖此域的本地客户端。
  mdcache->send_snap_update(diri, mdr->more()->stid, CEPH_SNAP_OP_UPDATE);

  mdcache->do_realm_invalidate_and_update_notify(diri, CEPH_SNAP_OP_UPDATE);

  // yay
  mdr->in[0] = diri;
  mdr->tracei = diri;
  mdr->snapid = snapid;
  respond_to_request(mdr, 0);
}

// 解码快照元数据操作，先验证能否执行再发起表事务。
void Server::handle_client_snap_md_op(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest> &req = mdr->client_request;

  CInode* diri = rdlock_path_pin_ref(mdr, true, false);
  if (!diri)
    return;

  if (!diri->is_dir()) {
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  std::string_view snapname = req->get_filepath().last_dentry();

  if (req->get_caller_uid() < g_conf()->mds_snap_min_uid ||
      req->get_caller_uid() > g_conf()->mds_snap_max_uid) {
    dout(20) << __func__ << " " << snapname << " on " << *diri <<
                " denied to uid " << req->get_caller_uid() << dendl;
    respond_to_request(mdr, -EPERM);
    return;
  }

  dout(10) << __func__ << " for " << snapname << " on " << *diri << dendl;
  // does this snap exist?
  if (snapname.length() == 0 || snapname[0] == '_') {
    respond_to_request(mdr, -EINVAL);
    return;
  }

  if (!diri->snaprealm || !diri->snaprealm->exists(snapname)) {
    respond_to_request(mdr, -ENOENT);
    return;
  }

  string md_key;
  string md_val;
  // setting initial value to an invalid mode to ensure no valid mode is
  // assumed by default due to any unexpected errors from any code from the
  // following try-catch blocks. the invalid mode would cause
  // will_md_op_succeed() to reply negatively, preventing accidental changes
  // to the snap MD.
  // 默认操作码故意无效，缺少载荷时不能误写元数据。
  unsigned int op_flag = 3;
  if (req->get_data().length()) {
    try {
      auto iter = req->get_data().cbegin();
      decode(md_key, iter);
      decode(md_val, iter);
      decode(op_flag, iter);
    } catch (const ceph::buffer::error &e) {
      dout(20) << __func__ << " : no metadata in payload" << dendl;
      // 元数据修改要求明确的键值和操作类型，解码失败直接报错。
      respond_to_request(mdr, -EBADMSG);
      return;
    }
  }

  snapid_t snapid = diri->snaprealm->resolve_snapname(snapname, diri->ino());
  dout(10) << __func__ << " snapid " << snapid << dendl;

  // NOTE: check if metadata op will succeed before intiating the transaction or
  // projecting the inode so that there is not need to roll back.
  // 先检查操作前置条件，避免失败后还要撤销表事务和投影。
  bool will_succeed = diri->snaprealm->will_md_op_succeed(snapid, md_key,
                                                          md_val, op_flag);
  if (!will_succeed) {
    dout(10) << __func__ << " will_metadata_op_succeed() failed with md_key="
             << md_key << ", md_val=" << md_val << " and op_flag=" << op_flag
             << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // get stid
  // 已准备的事务重入时不重复申请。
  if (!mdr->more()->stid) {
    mds->snapclient->prepare_update(diri->ino(), snapid, snapname, utime_t(),
                                   &mdr->more()->stid,
                                   new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }
  version_t stid = mdr->more()->stid;
  dout(10) << __func__ << " stid = " << stid << dendl;

  // project the inode.
  auto pi = diri->project_inode(mdr, false, true);
  pi.inode->ctime = mdr->get_op_stamp();
  if (mdr->get_op_stamp() > pi.inode->rstat.rctime)
    pi.inode->rstat.rctime = mdr->get_op_stamp();
  pi.inode->version = diri->pre_dirty();

  // update snap md.
  auto& snapnode = *(pi.snapnode);
  auto it = snapnode.snaps.find(snapid);
  // 投影中仍须能定位该快照，否则返回名字不存在。
  if (it == snapnode.snaps.end()) {
    respond_to_request(mdr, -ENOENT);
    return;
  } else {
    auto& snapinfo = (*it).second;
    snapinfo.stamp = mdr->get_op_stamp();
    // 对投影中的快照描述应用已校验的键值操作。
    snapinfo.do_md_op(md_key, md_val, op_flag);
  }
  snapnode.last_modified = mdr->get_op_stamp();
  snapnode.change_attr++;

  // journal inode changes.
  mdr->ls = mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mdlog, "snap_metadata_op");
  le->metablob.add_client_req(req->get_reqid(), req->get_oldest_client_tid());
  // 持久化快照表事务号和相应的目录版本。
  le->metablob.add_table_transaction(TABLE_SNAP, stid);
  mdcache->predirty_journal_parents(mdr, &le->metablob, diri, 0, PREDIRTY_PRIMARY, false);
  mdcache->journal_dirty_inode(mdr.get(), &le->metablob, diri);

  // journal the snaprealm changes
  // 复用通用快照更新通知，保持原快照编号不变。
  auto finisher = new C_MDS_SnapMutateGeneric_finish(this, mdr, diri, snapid);
  submit_mdlog_entry(le, finisher, mdr, __func__);
  mdlog->flush();
}

// 将扫描游标、结果缓冲和请求引用保留到块差异计算结束。
class C_MDS_file_blockdiff_finish : public ServerContext {
public:
  C_MDS_file_blockdiff_finish(Server *server, const MDRequestRef& mdr, CInode *in, uint64_t scan_idx)
    : ServerContext(server),
      mdr(mdr),
      in(in) {
    // 初始化结果状态及本次扫描的对象游标。
    block_diff.rval = 0;
    block_diff.scan_idx = scan_idx;
  }

  // 将回调中保存的结果交给应答编码，错误时不附加差异。
  void finish(int r) override {
    server->handle_file_blockdiff_finish(mdr, in, block_diff, r);
  }

private:
  // 扫描期间原请求及其固定的对象必须仍然有效。
  MDRequestRef mdr;
  // 第二端文件作为完成回调的关联目标。
  CInode *in;

public:
  // 缓存异步写入该结果缓冲，回调结束后不再使用。
  BlockDiff block_diff;
};

// 比较两个文件快照的对象变化，以第二条路径定位执行端。
void Server::handle_client_file_blockdiff(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest>& req = mdr->client_request;

  dout(10) << __func__ << dendl;

  const filepath& refpath1 = mdr->get_filepath();
  const filepath& refpath2 = mdr->get_filepath2();
  // 两条路径都必须明确指向快照。
  if (!refpath1.is_last_snap() || !refpath2.is_last_snap()) {
    dout(10) << __func__ << ": not a snapshot path: " << refpath1
	     << " vs " << refpath2 << " req=" << req << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }
  // Only in2 decides where the request runs. The two snapshot versions can
  // have different auth ranks (e.g. a snapped inode left in the file's old
  // parent directory), so requiring auth for both could forward the request
  // back and forth. MDCache::file_blockdiff() handles a non-auth in1.
  // 第一端允许副本，避免两个历史版本分属不同 rank 时来回转发。
  CInode* in1 = rdlock_path_pin_ref(mdr, refpath1, false, true);
  if (!in1) {
    return;
  }
  // 第二次遍历会改写请求快照号，先保存第一端的版本。
  snapid_t snapid1 = mdr->snapid;
  CInode* in2 = rdlock_path_pin_ref(mdr, refpath2, true, false);
  if (!in2) {
    return;
  }
  snapid_t snapid2 = mdr->snapid;

  // 第一端权威未定时等待迁移结束，不能用不确定的位置发起扫描。
  if (in1->is_ambiguous_auth()) {
    dout(10) << __func__ << ": waiting for single auth on " << *in1 << dendl;
    CF_MDS_RetryRequestFactory cf(mdcache, mdr, true);
    in1->add_waiter(CInode::WAIT_SINGLEAUTH, cf.build());
    return;
  }

  // 两端必须都是普通文件，目录差异另走目录项比较。
  if (!in1->is_file() || !in2->is_file()) {
    dout(10) << __func__ << ": not a regular file req=" << req << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  // Snapshots must be supplied oldest first. The paths come from the
  // client, so reject the request rather than trip the assertion in
  // MDCache::file_blockdiff().
  // 调用方必须按从旧到新的顺序提供快照。
  if (snapid1 > snapid2) {
    dout(10) << __func__ << ": snapshots out of order: snapid1=" << snapid1
	     << " snapid2=" << snapid2 << " req=" << req << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  dout(20) << __func__ << ": snapid1=" << snapid1 << " in1=" << *in1
           << " snapid2=" << snapid2 << " in2=" << *in2 << dendl;

  // 扫描起点和本轮上限按对象计数。
  auto scan_idx = (uint64_t)req->head.args.blockdiff.scan_idx;
  auto max_objects = (uint32_t)req->head.args.blockdiff.max_objects;

  // 扫描结果直接写入回调对象，避免异步操作持有栈上缓冲。
  C_MDS_file_blockdiff_finish *ctx = new C_MDS_file_blockdiff_finish(this, mdr, in2, scan_idx);

  // 完全相同的对象版本直接返回空差异，未移交的回调在此释放。
  if (in1 == in2 && snapid1 == snapid2) {
    dout(10) << __func__ << ": no diffs between snaps" << dendl;
    handle_file_blockdiff_finish(mdr, in2, ctx->block_diff, 0);
    delete ctx;
    return;
  }

  // MDCache 接管 ctx，版本缺失可立即回报 ESTALE，实际扫描则等对象查询汇合。
  // 新版本可读但旧端非权威，或两端布局不同，缓存会按新文件全长报告变化。
  mdcache->file_blockdiff(in1, snapid1, in2, snapid2,
                          &(ctx->block_diff), max_objects, ctx);
}

// 只在扫描成功时编码差异，失败沿统一应答返回错误码。
void Server::handle_file_blockdiff_finish(const MDRequestRef& mdr, CInode *in, const BlockDiff &block_diff,
					  int r) {
  dout(10) << __func__ << ": in=" << *in << ", r=" << r << dendl;
  if (r == 0) {
    dout(10) << __func__ << ": blockdiff=" << block_diff << dendl;
  }

  ceph::bufferlist bl;
  if (r == 0) {
    // 本批成功仍可能需要续扫，客户端按结果中的 rval 和 scan_idx 判断进度。
    encode(block_diff, bl);
    mdr->reply_extra_bl = bl;
  }

  respond_to_request(mdr, r);
}

// 快照差异沿用列目录的限流和分片定位，再按两端版本比较。
void Server::handle_client_readdir_snapdiff(const MDRequestRef& mdr)
{
  const cref_t<MClientRequest>& req = mdr->client_request;
  Session* session = mds->get_session(req);
  MutationImpl::LockOpVec lov;
  CInode* diri = rdlock_path_pin_ref(mdr, false, true);
  if (!diri) return;

  // it's a directory, right?
  if (!diri->is_dir()) {
    // not a dir
    dout(10) << "reply to " << *req << " snapdiff -ENOTDIR" << dendl;
    respond_to_request(mdr, -ENOTDIR);
    return;
  }

  auto num_caps = session->get_num_caps();
  auto session_cap_acquisition = session->get_cap_acquisition();

  // 总量与获取速率同时越界时定时重试，避免继续签发能力。
  if (num_caps > static_cast<uint64_t>(max_caps_per_client * max_caps_throttle_ratio) && session_cap_acquisition >= cap_acquisition_throttle) {
    dout(20) << "snapdiff throttled. max_caps_per_client: " << max_caps_per_client << " num_caps: " << num_caps
      << " session_cap_acquistion: " << session_cap_acquisition << " cap_acquisition_throttle: " << cap_acquisition_throttle << dendl;
    if (logger)
      logger->inc(l_mdss_cap_acquisition_throttle);

    mdr->mark_event("cap_acquisition_throttle");
    mds->timer.add_event_after(caps_throttle_retry_request_timeout, new C_MDS_RetryRequest(mdcache, mdr));
    return;
  }

  // 读稳目录内容及分片树后再验证读取权限。
  lov.add_rdlock(&diri->filelock);
  lov.add_rdlock(&diri->dirfragtreelock);

  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 目录可读后才能向客户端暴露两个历史版本的差异。
  if (!check_access(mdr, diri, MAY_READ))
    return;

  // which frag?
  frag_t fg = (__u32)req->head.args.snapdiff.frag;
  unsigned req_flags = (__u32)req->head.args.snapdiff.flags;
  unsigned diff_mask = (__u32)req->head.args.snapdiff.mask;
  auto offset_str = std::string(req->get_string2());

  __u32 offset_hash = 0;
  if (!offset_str.empty()) {
    offset_hash = ceph_frag_value(diri->hash_dentry_name(offset_str));
  } else {
    offset_hash = (__u32)req->head.args.snapdiff.offset_hash;
  }

  dout(10) << __func__ << " frag " << fg << " offset '" << offset_str << "'"
    << " offset_hash " << offset_hash << " flags " << req_flags << dendl;

  // does the frag exist?
  // 分片发生变化时用续读哈希重新选择所属叶片。
  if (diri->dirfragtree[fg.value()] != fg) {
    frag_t newfg;
    if (req_flags & CEPH_READDIR_REPLY_BITFLAGS) {
      if (fg.contains((unsigned)offset_hash)) {
	newfg = diri->dirfragtree[offset_hash];
      } else {
	// client actually wants next frag
	newfg = diri->dirfragtree[fg.value()];
      }
    } else {
      offset_str.clear();
      newfg = diri->dirfragtree[fg.value()];
    }
    dout(10) << " adjust frag " << fg << " -> " << newfg << " " << diri->dirfragtree << dendl;
    fg = newfg;
  }

  CDir* dir = try_open_auth_dirfrag(diri, fg, mdr);
  if (!dir) return;

  // ok!
  dout(10) << __func__<< " on " << *dir << dendl;
  ceph_assert(dir->is_auth());

  // 未完整加载时先等待解冻或加载，不能用局部缓存判断删除。
  if (!dir->is_complete()) {
    if (dir->is_frozen()) {
      dout(7) << "dir is frozen " << *dir << dendl;
      mds->locker->drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      dir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));
      return;
    }
    // fetch
    dout(10) << " incomplete dir contents for snapdiff on " << *dir << ", fetching" << dendl;
    dir->fetch(new C_MDS_RetryRequest(mdcache, mdr), true);
    return;
  }

#ifdef MDS_VERIFY_FRAGSTAT
  dir->verify_fragstat();
#endif

  utime_t now = ceph_clock_now();
  mdr->set_mds_stamp(now);

  mdr->snapid_diff_other = (uint64_t)req->head.args.snapdiff.snap_other;
  dout(10) << __func__
    << " snap " << mdr->snapid
    << " vs. snap " << mdr->snapid_diff_other
    << " input mask 0x" << diff_mask
    << dendl;

  // 两端必须是不同的历史快照，当前版本标记不能参与。
  if (mdr->snapid_diff_other == mdr->snapid ||
      mdr->snapid == CEPH_NOSNAP ||
      mdr->snapid_diff_other == CEPH_NOSNAP) {
    dout(10) << "reply to " << *req << " snapdiff -EINVAL" << dendl;
    respond_to_request(mdr, -EINVAL);
    return;
  }

  unsigned max = req->head.args.snapdiff.max_entries;
  // 零条数上限换成分片项数后传给 _readdir_diff，该函数体未按此参数停止扫描。
  if (!max)
    max = dir->get_num_any();  // whatever, something big.
  unsigned max_bytes = req->head.args.snapdiff.max_bytes;
  // 缺省字节预算为 512 KiB 加允许的最大扩展属性长度。
  if (!max_bytes)
    // make sure at least one item can be encoded
    max_bytes = (512 << 10) + mds->mdsmap->get_max_xattr_size();

  SnapRealm* realm = diri->find_snaprealm();

  // start final blob
  bufferlist dirbl;
  DirStat ds;
  ds.frag = dir->get_frag();
  ds.auth = dir->get_dir_auth().first;
  if (dir->is_auth() && !forward_all_requests_to_auth)
    dir->get_dist_spec(ds.dist, mds->get_nodeid());

  dir->encode_dirstat(dirbl, mdr->session->info, ds);

  // count bytes available.
  //  this isn't perfect, but we should capture the main variable/unbounded size items!
  // 从客户端预算扣除分片头、条数及标志位。
  int front_bytes = dirbl.length() + sizeof(__u32) + sizeof(__u8) * 2;
  int bytes_left = max_bytes - front_bytes;
  // 这里按域的默认轨迹长度预留空间。
  bytes_left -= realm->get_snap_trace().length();

  // 将续读位置、剩余字节数和差异掩码交给分组编码器。
  _readdir_diff(
    now,
    mdr,
    diri,
    dir,
    realm,
    max,
    bytes_left,
    offset_str,
    offset_hash,
    req_flags,
    diff_mask,
    dirbl);
}


/**
 * Return true if server is in state RECONNECT and this
 * client has not yet reconnected.
 */
// 通过等待集合判断该客户端是否仍欠末片重连消息。
bool Server::waiting_for_reconnect(client_t c) const
{
  return client_reconnect_gather.count(c) > 0;
}

void Server::dump_reconnect_status(Formatter *f) const
{
  f->open_object_section("reconnect_status");
  f->dump_stream("client_reconnect_gather") << client_reconnect_gather;
  f->close_section();
}

// 由会话协商特性决定返回哪种快照域轨迹编码。
const bufferlist& Server::get_snap_trace(Session *session, SnapRealm *realm) const {
  ceph_assert(session);
  ceph_assert(realm);
  if (session->info.has_feature(CEPHFS_FEATURE_NEW_SNAPREALM_INFO)) {
    return realm->get_snap_trace_new();
  } else {
    return realm->get_snap_trace();
  }
}

// 按客户端号查回会话，再复用同一版本选择规则。
const bufferlist& Server::get_snap_trace(client_t client, SnapRealm *realm) const {
  Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
  return get_snap_trace(session, realm);
}

// 把差异按名字成组编码，续读位置只能越过完整的一组。
void Server::_readdir_diff(
  utime_t now,
  const MDRequestRef& mdr,
  CInode* diri,
  CDir* dir,
  SnapRealm* realm,
  unsigned max_entries,
  int bytes_left,
  const string& offset_str,
  uint32_t offset_hash,
  unsigned req_flags,
  unsigned diff_mask,
  bufferlist& dirbl)
{
  // build dir contents
  bufferlist dnbl;
  __u32 numfiles = 0;

  snapid_t snapid = mdr->snapid;
  snapid_t snapid_prev = mdr->snapid_diff_other;
  // 统一按旧到新比较，不依赖客户端给出两个目录快照的先后。
  if (snapid < snapid_prev) {
    std::swap(snapid, snapid_prev);
  }
  bool from_the_beginning = !offset_hash && offset_str.empty();
  // skip all dns <= dentry_key_t(*, offset_str, offset_hash)
  // 续读键使用当前版本上界，跳过上页最后名字的所有历史版本。
  dentry_key_t skip_key(CEPH_NOSNAP, offset_str, offset_hash);

  // We need to rollback all the entries with the same name
  // when some entries with this name don't fit into the same fragment.
  // This is caused by the limited ability for offset provisioning between
  // fragments - there is no way to identify specific snapshot for the last entry.
  // The following vars denote the potential rollback position for such a case.
  // Fixes: https://tracker.ceph.com/issues/72518
  //
  // The budget never rolls back the group at the start of the reply,
  // since an empty reply would leave the client nowhere to resume from.
  // That group is sent whole; if it exceeds the budget, the reply ends
  // after it.
  // 保存最近一组开始前的字节位置和条数，便于整组撤回。
  string last_name;
  size_t rollback_pos = 0;
  size_t rollback_num = 0;
  bool over_budget = false;

  bool waiting = false;
  // 扫描器识别差异，编码回调按字节预算和名字分组决定何时结束本页。
  bool end = build_snap_diff(
    mdr,
    dir,
    bytes_left,
    from_the_beginning ? nullptr : & skip_key,
    snapid_prev,
    snapid,
    diff_mask,
    dnbl,
    [&](CDentry* dn, CInode* in, bool exists) {
      snapid_t effective_snapid;
      const auto name = dn->get_name();
      // provide the first snapid for removed entries and
      // the last one for existent ones
      // 删除项从旧快照取属性，仍存在的项使用新快照。
      effective_snapid = exists ? snapid : snapid_prev;
      // in the group at the start of the reply?
      // 首组允许超过预算，否则客户端可能反复得到无法续读的空页。
      const bool first_group =
        numfiles == 0 || (name == last_name && rollback_num == 0);
      // 首组已经超出预算时，在遇到下一个名字前结束本页。
      if (over_budget && !first_group) {
	dout(10) << " over budget, stopping at " << dnbl.length()
		 << " > " << bytes_left << dendl;
	return false;
      }
      if (!first_group &&
          (int)(dnbl.length() + name.length() + sizeof(__u32) + sizeof(LeaseStat)) > bytes_left) {
	dout(10) << " ran out of room for name, stopping at " << dnbl.length() << " < " << bytes_left << dendl;
        // 同名组装不下时撤回该组先前已编码的所有版本。
        if (name == last_name) {
	  bufferlist keep;
	  keep.substr_of(dnbl, 0, rollback_pos);
	  dnbl.swap(keep);
          last_name.clear();
          rollback_pos = 0;
          numfiles = rollback_num;
          rollback_num = 0;
        }
	return false;
      }

      unsigned start_len = dnbl.length();
      dout(10) << "inc dn " << *dn << " as " << name
               << std::hex << " hash 0x"
               << ceph_frag_value(dir->get_inode()->hash_dentry_name(name))
               << std::dec << " " << effective_snapid
               << dendl;
      encode(name, dnbl);
      // 名字和租约先写入临时缓冲，后续属性失败时一起截回。
      mds->locker->issue_client_lease(dn, in, mdr, now, dnbl);

      // inode
      dout(10) << "inc inode " << *in << " snap "	<< effective_snapid << dendl;
      // 0: no limit
      // 首组传零解除单项字节限制，后续组只使用剩余空间。
      int r = in->encode_inodestat(dnbl, mdr->session, realm, effective_snapid,
        first_group ? 0 : bytes_left - (int)dnbl.length());
      if (r < 0) {
	// chop off dn->name, lease
	dout(10) << " ran out of room, stopping at "
	         << start_len << " < " << bytes_left << dendl;
	bufferlist keep;

	// 属性编码失败时同名项回退到组首，新名字只撤回当前项。
	if (name == last_name) {
	  keep.substr_of(dnbl, 0, rollback_pos);
	  numfiles = rollback_num;
	} else {
	  keep.substr_of(dnbl, 0, start_len);
	}
	dnbl.swap(keep);

        last_name.clear();
        rollback_pos = 0;
        rollback_num = 0;
	return false;
      }

      // set rollback position
      // 首次遇到新名字才更新回退点，不能覆盖同组的起始位置。
      if (name != last_name) {
        last_name = name;
        rollback_pos = start_len;
        rollback_num = numfiles;
      }
      // 超预算的首组必须完整发送，下一组留给续读。
      if (first_group && (int)dnbl.length() > bytes_left) {
	dout(10) << " sending " << name << " beyond the budget, "
		 << dnbl.length() << " > " << bytes_left << dendl;
	over_budget = true;
      }
      // touch dn
      // 完整编码一项后才更新缓存热度和本页条数。
      mdcache->lru.lru_touch(dn);
      ++numfiles;
      return true;
    },
    [&](CDentry* dn) {
      // build_snap_diff() ends the reply before dn without encoding it.
      // If the reply ends with entries of the same name, drop them as
      // well, or the next request would resume after that name and skip
      // dn. Only the encoding needs undoing: entries of a snapshot get
      // null leases and no caps. If the reply is left empty, the request
      // waits for dn's inode instead.
      // 因远程目标缺失而停在同名组中间时也要整组撤销。
      if (dn->get_name() != last_name)
        return;
      dout(10) << " dropping entries for " << last_name
               << " before stopping, " << dnbl.length() << " -> "
               << rollback_pos << dendl;
      bufferlist keep;
      keep.substr_of(dnbl, 0, rollback_pos);
      dnbl.swap(keep);
      last_name.clear();
      rollback_pos = 0;
      numfiles = rollback_num;
      rollback_num = 0;
    },
    &waiting);

  // 已经安排异步重试时不能再发送当前缓冲中的结果。
  if (waiting)
    return;

  __u16 flags = 0;
  if (req_flags & CEPH_READDIR_REPLY_BITFLAGS) {
    flags |= CEPH_READDIR_HASH_ORDER | CEPH_READDIR_OFFSET_HASH;
  }

  // 应答轨迹需要对侧快照视图，封装前交换两个快照号。
  std::swap(mdr->snapid, mdr->snapid_diff_other); // we want opponent snapid to be used for tracei

  _finalize_readdir(mdr, diri, dir, from_the_beginning, end, flags, numfiles,
    dirbl, dnbl);
}

// 返回真表示已遍历到底，返回假时还要看 waiting 才能区分分页停止与异步等待。
bool Server::build_snap_diff(
  const MDRequestRef& mdr,
  CDir* dir,
  int bytes_left,
  dentry_key_t* skip_key,
  snapid_t snapid_prev,
  snapid_t snapid,
  unsigned diff_mask,
  const bufferlist& dnbl,
  std::function<bool (CDentry*, CInode*, bool)> add_result_cb,
  std::function<void (CDentry*)> stop_before_cb,
  bool *waiting)
{
  // 保存旧快照可见的候选，直到遇到同名新版本或确定删除。
  struct EntryInfo {
    // 目录项提供名字和快照可见区间。
    CDentry* dn = nullptr;
    // inode 提供对象身份和待比较属性。
    CInode* in = nullptr;

    // 消费旧候选后同时清除两个引用。
    void reset() {
      *this = EntryInfo();
    }
    // 默认候选表示尚未遇到仅旧端可见的条目。
    EntryInfo() {}
    // 成对保存旧名字和目标对象供下一轮匹配。
    EntryInfo(CDentry* _dn, CInode* _in) : dn(_dn), in(_in) {}

    // 必须同时具备名字和 inode 才能输出旧版本。
    bool valid() const {
      return in != nullptr && dn != nullptr;
    }

    // 按输入掩码逐字段比较，输出掩码只标记实际不同的字段。
    static bool meta_differs(const CInode::mempool_inode& my,
                             const CInode::mempool_inode& oth,
                             unsigned mask,
                             unsigned& res_mask) {
      res_mask = 0;
      if ((mask & CEPH_SNAPDIFF_MODE) && (my.mode != oth.mode))
	res_mask |= CEPH_SNAPDIFF_MODE;
      if ((mask & CEPH_SNAPDIFF_UID) && (my.uid != oth.uid))
	res_mask |= CEPH_SNAPDIFF_UID;
      if ((mask & CEPH_SNAPDIFF_GID) && (my.gid != oth.gid))
	res_mask |= CEPH_SNAPDIFF_GID;
      if ((mask & CEPH_SNAPDIFF_SIZE) && (my.size != oth.size))
	res_mask |= CEPH_SNAPDIFF_SIZE;
      if ((mask & CEPH_SNAPDIFF_NLINK) && (my.nlink != oth.nlink))
	res_mask |= CEPH_SNAPDIFF_NLINK;
      if ((mask & CEPH_SNAPDIFF_MTIME) && (my.mtime != oth.mtime))
	res_mask |= CEPH_SNAPDIFF_MTIME;
      if ((mask & CEPH_SNAPDIFF_ATIME) && (my.atime != oth.atime))
	res_mask |= CEPH_SNAPDIFF_ATIME;
      if ((mask & CEPH_SNAPDIFF_CTIME) && (my.ctime != oth.ctime))
	res_mask |= CEPH_SNAPDIFF_CTIME;
      if ((mask & CEPH_SNAPDIFF_BTIME) && (my.btime != oth.btime))
	res_mask |= CEPH_SNAPDIFF_BTIME;
      return res_mask != 0;
    }

    // 用缓存的旧候选与同名新对象比较属性。
    bool meta_differs(const CInode* _in,
                      unsigned mask,
                      unsigned& res_mask) const {
      ceph_assert(in);
      ceph_assert(_in);
      return meta_differs(*in->get_inode(), *_in->get_inode(),
                          mask, res_mask);
    }
  } before;

  // 检查比较区间内是否还有客户端快照数据未刷回。
  auto snapflush_pending = [&](CInode *in) -> bool {
    if (!in->is_head() && !in->client_snap_caps.empty())
      return true;
    CInode *head = in->is_head() ? in : mdcache->get_inode(in->ino());
    // 缺少当前 inode 时无法证明刷回已经结束，按仍有等待处理。
    if (!head)
      return true;
    for (const auto& p : head->client_need_snapflush) {
      // 只考虑比较区间内仍有客户端未完成的快照刷回。
      if (p.first >= snapid_prev && p.first <= snapid && !p.second.empty())
	return true;
    }
    return false;
  };

  // rdlock filelock so pending snapflush completes before metadata is read.
  // 取文件读锁使比较看到刷回后的属性，失败时显式标明等待。
  auto rdlock_file_start = [&](CInode *in) -> bool {
    if (!mds->locker->rdlock_start(&in->filelock, mdr)) {
      dout(10) << __func__ << " waiting for snapflush, deferring readdir_snapdiff on "
           << *in << " snap " << snapid_prev << " vs. " << snapid << dendl;
      if (waiting)
        *waiting = true;
      return false;
    }
    return true;
  };
  // 单项比较完成后归还临时读锁，避免跨整个分片持有。
  auto rdlock_file_finish = [&](CInode *in) {
    auto lit = mdr->locks.find(&in->filelock);
    ceph_assert(lit != mdr->locks.end());
    mds->locker->rdlock_finish(lit, mdr.get(), nullptr);
  };

  // 输出仅旧端存在的名字后消费候选，回调可因分页拒绝继续。
  auto insert_deleted = [&](EntryInfo& ei) {
    dout(20) << "build_snap_diff deleted file " << ei.dn->get_name() << " "
      << ei.dn->first << "/" << ei.dn->last << dendl;
    // 向回调传假表示新端不存在，应从旧版本取属性。
    int r = add_result_cb(ei.dn, ei.in, false);
    ei.reset();
    return r;
  };
  client_t client = mdr->client_request->get_source().num();

  // Return the inode metadata visible at @snapid. Multiversion inodes keep
  // their historical versions in old_inodes, keyed by the version's last
  // snapshot.
  // 依据快照号选择当前 inode 或覆盖该版本的历史副本。
  auto inode_at_snap = [](const CInode* head, snapid_t snapid)
      -> const CInode::mempool_inode* {
    ceph_assert(head->is_head());

    if (snapid >= head->first)
      return head->get_inode().get();

    snapid_t old_last = head->pick_old_inode(snapid);
    // 找不到历史版本时返回未知，不能据此判定属性相同。
    if (!old_last)
      return nullptr;

    const auto& old_inodes = head->get_old_inodes();
    ceph_assert(old_inodes);
    auto it = old_inodes->find(old_last);
    ceph_assert(it != old_inodes->end());
    return &it->second.inode;
  };

  // 从续读键严格之后开始，避免再次输出上一组。
  auto it = !skip_key ? dir->begin() : dir->upper_bound(*skip_key);

  // 旧客户端没有提供掩码时只按修改时间比较。
  diff_mask = diff_mask != 0 ? diff_mask : CEPH_SNAPDIFF_MTIME; // to preserve backward compatibility with the original impl.

  // Batch pending snapflushes from the current entry to the end of the
  // fragment when the scan encounters an unreadable filelock. Replies that
  // need no snapflush can then stop at their page boundary without walking
  // the rest of the fragment again.
  // 一次收集后续需要等待的文件锁，减少逐项睡眠和重扫。
  auto await_pending_snapflushes = [&](auto start) -> bool {
    auto file_rdlock_target = [&](CInode *in) -> SimpleLock* {
      SimpleLock *lock = &in->filelock;
      // A snap inode's filelock in LOCK_SNAP_SYNC does not gather client caps.
      // Kick the head filelock while it still holds them.
      // 历史版本处于快照同步状态时可能需要推动当前 inode 的锁。
      if (!in->is_head() && in->is_auth() &&
	  lock->get_state() == LOCK_SNAP_SYNC) {
	CInode *head = mdcache->get_inode(in->ino());
	if (head) {
	  SimpleLock *hlock = &head->filelock;
	  if (hlock->get_state() != LOCK_SYNC) {
	    lock = hlock;
	  }
	}
      }
      return lock;
    };

    std::set<SimpleLock*> seen;
    std::vector<SimpleLock*> pending_locks;
    int visited = 0;
    const int hb_grace = mds->heartbeat_reset_grace();
    // 扫描剩余目录项，事先合并影响本次比较的锁等待。
    for (auto jit = start; jit != dir->end(); ++jit) {
      // 大分片预扫描期间按心跳宽限步数报告进度。
      if (hb_grace > 0 && (++visited % hb_grace) == 0) {
	mds->heartbeat_reset();
      }

      CDentry *dn = jit->second;
      if (dn->state_test(CDentry::STATE_PURGING)) {
	continue;
      }
      // 两端都不可见的历史名字无需等待其快照刷回。
      if (dn->last < snapid_prev || dn->first > snapid ||
	  (snapid_prev < dn->first && dn->last < snapid)) {
	continue;
      }

      // 根据请求可见性选择投影或已提交的链接。
      bool dnp = dn->use_projected(client, mdr);
      CDentry::linkage_t *dnl =
	dnp ? dn->get_projected_linkage() : dn->get_linkage();
      if (dnl->is_null()) {
	continue;
      }

      CInode *in = dnl->get_inode();
      if (!in && dnl->is_remote()) {
	in = mdcache->get_inode(dnl->get_remote_ino());
      }
      // 跳过缺失目标、目录和内部对象，正式扫描另行处理。
      if (!in || in->is_dir() || in->ino() == CEPH_INO_CEPH) {
	continue;
      }
      if (!snapflush_pending(in)) {
	continue;
      }

      SimpleLock *lock = file_rdlock_target(in);
      // 多个硬链接可能共用同一把文件锁，每把只等一次。
      if (!seen.insert(lock).second) {
	continue;
      }
      pending_locks.push_back(lock);
    }

    if (pending_locks.empty()) {
      return true;
    }

    MDSGatherBuilder gather(g_ceph_context);
    visited = 0;
    for (SimpleLock *lock : pending_locks) {
      if (hb_grace > 0 && (++visited % hb_grace) == 0) {
	mds->heartbeat_reset();
      }

      const client_t anon = -1;
      // 用匿名读者判断锁是否普遍可读，避免依赖某个客户端的特权。
      if (lock->can_rdlock(anon)) {
	continue;
      }
      // 推动锁状态机后立即复查，可能已经无需挂起。
      mds->locker->_rdlock_kick(lock, true);
      if (lock->can_rdlock(anon)) {
	continue;
      }

      // 权威且稳定的锁等可读事件，其他锁先等状态稳定。
      const int wait_on =
	(lock->get_parent()->is_auth() && lock->is_stable()) ?
	SimpleLock::WAIT_RD :
	SimpleLock::WAIT_STABLE;
      // 每把尚不可读的锁占一个等待子项，全部完成后统一重试。
      lock->add_waiter(wait_on, gather.new_sub());
      // A lock already unstable and held for a journal flush makes no
      // progress until the log is flushed. rdlock_start does the same.
      // 提醒日志路径推进可能阻塞锁转换的更新。
      mds->locker->nudge_log(lock);
    }

    if (!gather.has_subs()) {
      return true;
    }

    // 所有子项已同步完成时只收尾集合，不再重排本请求。
    if (gather.num_subs_remaining() == 0) {
      gather.set_finisher(new C_MDSInternalNoop);
      gather.activate();
      return true;
    }

    dout(10) << __func__ << " waiting for " << gather.num_subs_remaining()
	     << " snapflushes on " << *dir
	     << " snap " << snapid_prev << " vs. " << snapid << dendl;
    // 真正挂起前放掉原有锁与本地固定，让刷回所需操作继续。
    mds->locker->drop_locks(mdr.get());
    mdr->drop_local_auth_pins();

    // 用一个汇总回调重试原请求，避免每把锁分别触发重入。
    gather.set_finisher(new C_MDS_RetryRequest(mdcache, mdr));
    gather.activate();
    if (waiting)
      *waiting = true;
    return false;
  };

  // 主扫描按分片键序前进，保留当前位置供批量等待使用。
  while(it != dir->end()) {
    auto current = it;
    CDentry* dn = it->second;
    dout(20) << __func__ << " " << it->first << "->" << *dn << dendl;
    ++it;
    if (dn->state_test(CDentry::STATE_PURGING))
      continue;

    // 同一名字可能有待提交变化，按当前客户端可见性选取绑定。
    bool dnp = dn->use_projected(client, mdr);
    CDentry::linkage_t* dnl = dnp ? dn->get_projected_linkage() : dn->get_linkage();

    if (dnl->is_null()) {
      dout(20) << __func__ << " linkage is null, skipping" << dendl;
      continue;
    }

    // 与比较区间完全不相交的版本无需解析目标。
    if (dn->last < snapid_prev || dn->first > snapid) {
      dout(20) << __func__ << " not in range, skipping" << dendl;
      continue;
    }

    CInode* in = dnl->get_inode();
    if (in && in->ino() == CEPH_INO_CEPH)
      continue;

    // remote link?
    // better for the MDS to do the work, if we think the client will stat any of these files.
    // 远程链接优先复用缓存 inode，已知坏链接直接跳过。
    if (dnl->is_remote() && !in) {
      in = mdcache->get_inode(dnl->get_remote_ino());
      if (in) {
	dout(20) << __func__ << " remote in: " << *in << dendl;
	dn->link_remote(dnl, in);
      } else if (dn->state_test(CDentry::STATE_BADREMOTEINO)) {
	dout(10) << "skipping bad remote ino on " << *dn << dendl;
	continue;
      } else {
	// touch everything i _do_ have
	for (auto& p : *dir) {
	  if (!p.second->get_linkage()->is_null())
	    mdcache->lru.lru_touch(p.second);
	}

	// don't split the entries with dn's name between two replies
	// 停在未解析名字之前，先让编码方撤销不完整的同名组。
	stop_before_cb(dn);

	// already issued caps and leases, reply immediately.
	// 已有完整结果时先交付本页，后台补齐远程目标。
	if (dnbl.length() > 0) {
	  mdcache->open_remote_dentry(dn, dnp, new C_MDSInternalNoop);
	  dout(10) << " open remote dentry after caps were issued, stopping at "
	    << dnbl.length() << " < " << bytes_left << dendl;
	} else {
	  // 无结果可返回时释放锁和固定，改由远程打开回调重试。
	  mds->locker->drop_locks(mdr.get());
	  mdr->drop_local_auth_pins();
	  if (waiting)
	    *waiting = true;
	  // 真正等待打开时把原请求交给重试回调，本轮无页可返回。
	  mdcache->open_remote_dentry(dn, dnp, new C_MDS_RetryRequest(mdcache, mdr));
	}
	return false;
      }
    }
    ceph_assert(in);

    // 目录按两端存在性返回，调用方可继续向下比较子树。
    if (in->is_dir()) {

      // we need to maintain the order of entries (determined by their name hashes)
      // hence need to insert the previous entry if any immediately.
      // 遇到目录前先输出悬而未决的旧文件删除，保持键序。
      if (before.dn) {
	if (!insert_deleted(before)) {
	  return false;
	}
      }

      bool exists = true;
      // 仅在两次快照之间短暂存在的目录不属于任一端。
      if (snapid_prev < dn->first && dn->last < snapid) {
	dout(20) << __func__ << " skipping inner " << dn->get_name() << " "
	  << dn->first << "/" << dn->last << dendl;
	continue;
      // 旧端存在而新端已不再可见时按删除输出目录。
      } else if (dn->first <= snapid_prev && dn->last < snapid) {
	// dir deleted
	dout(20) << __func__ << " deleted dir " << dn->get_name() << " "
	  << dn->first << "/" << dn->last << dendl;
	exists = false;
      }
      bool r = add_result_cb(dn, in, exists);
      if (!r) {
	return false;
      }
    } else {
      if (snapid_prev < dn->first && snapid > dn->last) {
	dout(20) << __func__ << " skipping inner modification " << dn->get_name() << " "
	  << dn->first << "/" << dn->last << dendl;
	continue;
      }

      // 文件属性仍待刷回且读锁不可用时尝试批量等待。
      if (snapflush_pending(in) && !in->filelock.can_rdlock(-1) &&
	  !await_pending_snapflushes(current)) {
	return false;
      }

      // 同一名字跨越两端仍可能是指向已变更 inode 的硬链接。
      if (snapid_prev >= dn->first && snapid <= dn->last) {
        // A multiversion inode can be COWed without COWing its dentry.
        // Do not infer that the inode is unchanged solely because this
        // dentry spans both snapshots.
        CInode* head = in->is_head() ? in : mdcache->get_inode(in->ino());

        bool locked = false;
        if (snapflush_pending(in)) {
          if (before.valid() && !insert_deleted(before))
            return false;
          // 刷回未决时还要真正取得读锁，不能只依赖预扫描时的状态。
          if (!rdlock_file_start(in))
            return false;
          locked = true;
        }

        // A replica's first can lag the inode auth MDS, so only use the
        // range as a fast path when it is authoritative.
        // 仅权威端具备足够信息据版本跨度排除变化。
        const bool inode_state_authoritative = head && head->is_auth();
        bool inode_spans_both =
          inode_state_authoritative &&
          snapid_prev >= in->first && snapid <= in->last;

        unsigned res_mask = 0;
        bool attrs_known = false;
        bool attrs_changed = true;

        // old_inodes is authoritative only on the inode auth MDS. If this
        // rank has only a replica, report the entry conservatively rather
        // than silently losing an update.
        if (inode_state_authoritative) {
          // 尝试从同一当前对象取出两端各自的历史属性。
          const auto* prev_inode = inode_at_snap(head, snapid_prev);
          const auto* snap_inode = inode_at_snap(head, snapid);
          if (prev_inode && snap_inode) {
            attrs_known = true;
            attrs_changed = EntryInfo::meta_differs(
              *prev_inode, *snap_inode, diff_mask, res_mask);
          }
        }

        // 先释放临时读锁，再处理跳过或输出分支。
        if (locked)
          rdlock_file_finish(in);

        // 权威版本区间覆盖两端时可直接排除该对象的变化。
        if (inode_spans_both) {
          dout(20) << __func__ << " skipping unchanged " << dn->get_name() << " "
            << dn->first << "/" << dn->last << dendl;
          continue;
        }

        // 属性可确定且所选字段相同才可据比较结果省略该项。
        if (attrs_known && !attrs_changed) {
          dout(20) << __func__
            << " skipping unchanged hardlink inode attrs "
            << dn->get_name() << " " << dn->first << "/" << dn->last
            << dendl;
          continue;
        }

        // Preserve hash/name ordering if a deleted entry is pending.
        if (before.valid() && !insert_deleted(before))
          return false;

        if (attrs_known) {
          dout(20) << __func__
            << " inode attrs changed behind unchanged hardlink dentry "
            << dn->get_name() << " dn " << dn->first << "/" << dn->last
            << " inode " << in->first << "/" << in->last
            << " result mask: 0x" << std::hex << res_mask << std::dec
            << dendl;
        } else {
          dout(10) << __func__
            << " reporting unchanged-span hardlink conservatively "
            << dn->get_name() << " dn " << dn->first << "/" << dn->last
            << " inode " << in->first << "/" << in->last
            << dendl;
        }

        // 历史属性无法判明时保守报告，避免漏掉硬链接背后的变化。
        if (!add_result_cb(dn, in, true))
          return false;
        continue;
      }
      // 名字已变化说明旧候选没有配对项，先报告删除。
      if (before.valid() && before.dn->get_name() != dn->get_name()) {
        if (!insert_deleted(before)) {
          return false;
        }
        before.reset();
      }
      // 旧端可见的版本先缓存，等待同名的新端版本。
      if (snapid_prev >= dn->first && snapid_prev <= dn->last) {
	dout(30) << __func__ << " dn_before " << dn->get_name() << " "
	  << dn->first << "/" << dn->last << dendl;
	before = EntryInfo {dn, in};
	continue;
      } else {
	if (before.valid() && before.dn->get_name() == dn->get_name()) {
	  // 同名但号码已变表示替换，先发旧对象删除再发新增。
	  if (before.in->ino() != in->ino()) {
	    dout(30) << __func__ << " inode changed " << dn->get_name() << " "
		     << dn->first << "/" << dn->last
		     << dendl;
	    if (!insert_deleted(before)) {
	      return false;
	    }
	    before.reset();
	  } else {
	    unsigned res_mask = 0;
	    // 对号码未变的同名项按请求掩码比较，字段一致时再检查待刷回状态。
	    if (before.meta_differs(in, diff_mask, res_mask) ) {
	      dout(30) << __func__ << " attrs changed " << dn->get_name() << " "
		<< dn->first << "/" << dn->last
		<< " result mask: 0x" << std::hex << res_mask << std::dec
		<< dendl;
	      before.reset();
        // 同一对象属性相同且没有待刷回数据时可以跳过。
        } else if (!snapflush_pending(in)) {
          dout(30) << __func__ << " attrs not changed " << dn->get_name() << " "
          << dn->first << "/" << dn->last
          << dendl;
          before.reset();
          continue;
        } else {
          /* attrs match but snapflush is pending; rdlock so metadata is
           * read after writeback completes.
           */
          // 仍有刷回时取得读锁再比较，避免用过期属性判定未变。
          if (!rdlock_file_start(in))
            return false;
          bool differs = before.meta_differs(in, diff_mask, res_mask);
          // 第二次比较完成后立即释放文件读锁，不把它带到下一项。
          rdlock_file_finish(in);
          if (differs) {
            dout(30) << __func__ << " attrs changed " << dn->get_name() << " "
            << dn->first << "/" << dn->last
            << " result mask: 0x" << std::hex << res_mask << std::dec
            << " (after snapflush)"
            << dendl;
            before.reset();
          } else {
            dout(30) << __func__ << " attrs not changed " << dn->get_name() << " "
            << dn->first << "/" << dn->last
            << " (after snapflush)"
            << dendl;
            before.reset();
            continue;
          }
	    }
	  }
	}
	dout(20) << __func__ << " new file " << dn->get_name() << " "
	  << dn->first << "/" << dn->last
	  << dendl;
	ceph_assert(snapid >= dn->first && snapid <= dn->last);
      }
      // 输出新端存在的对象，回调拒绝时以未到末尾结束。
      if (!add_result_cb(dn, in, true)) {
	return false;
      }
    }
  }
  // 扫描结束仍无配对的最后一个旧名字也要报告删除。
  if (before.dn && !insert_deleted(before)) {
    return false;
  }
  return true;
}
