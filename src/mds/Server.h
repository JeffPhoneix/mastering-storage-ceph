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

#ifndef CEPH_MDS_SERVER_H
#define CEPH_MDS_SERVER_H

#include "Mutation.h"
#include "mds/mdstypes.h" // for xattr_map

#include <common/DecayCounter.h>
#include "common/ref.h" // for cref_t

#include "include/common_fwd.h"
#include "include/Context.h" // for C_GatherBase
#include "include/mempool.h"

#include "messages/MClientReclaimReply.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include "LogSegmentRef.h"

#include <boost/intrusive_ptr.hpp>

#include <map>
#include <memory>
#include <set>
#include <string_view>
#include <vector>

using namespace std::literals::string_view_literals;

class CDentry;
class CDir;
class CInode;
class OSDMap;
class LogEvent;
class EMetaBlob;
class EUpdate;
class LogSegment;
class MDCache;
class MDLog;
class MDSContext;
class C_MDSInternalNoop;
// 把多个 MDS 子回调汇合成一次完成通知。
using MDSGather = C_GatherBase<MDSContext, C_MDSInternalNoop>;
// 按需创建等待集合，适用于没有客户端需要确认的情况。
using MDSGatherBuilder = C_GatherBuilderBase<MDSContext, MDSGather>;
class MDSLogContextBase;
class MDSRank;
class Session;
struct SnapInfo;
struct SnapRealm;
class Message;
class MetricsHandler;
class MClientReconnect;
class MClientReply;
class MClientRequest;
class MClientSession;
class MClientSnap;
class MClientReclaim;
class MLock;
class MMDSPeerRequest;
class filepath;
class QuarantineTracker;

template<template<typename> class Allocator> struct inode_t;
// 使用 MDS 缓存内存池承载 inode 元数据。
using mempool_inode = inode_t<mempool::mds_co::pool_allocator>;
// 比较或校验时共享只读 inode 版本。
using inode_const_ptr = std::shared_ptr<const mempool_inode>;
// 属性键值表使用与缓存对象一致的分配器类型。
using mempool_xattr_map = xattr_map<mempool::mds_co::pool_allocator>; // FIXME bufferptr not in mempool
// 更新处理器接收可写的投影属性表。
using xattr_map_ptr = std::shared_ptr<mempool_xattr_map>;
// 校验处理器只观察变更前的属性视图。
using xattr_map_const_ptr = std::shared_ptr<const mempool_xattr_map>;
// 隔离跟踪器由发起路径和日志完成回调共享。
using QtineMgr = std::shared_ptr<QuarantineTracker>;

enum {
  l_mdss_first = 1000,
  l_mdss_dispatch_client_request,
  l_mdss_dispatch_peer_request,
  l_mdss_handle_client_request,
  l_mdss_handle_client_session,
  l_mdss_handle_peer_request,
  l_mdss_req_create_latency,
  l_mdss_req_getattr_latency,
  l_mdss_req_getfilelock_latency,
  l_mdss_req_link_latency,
  l_mdss_req_lookup_latency,
  l_mdss_req_lookuphash_latency,
  l_mdss_req_lookupino_latency,
  l_mdss_req_lookupname_latency,
  l_mdss_req_lookupparent_latency,
  l_mdss_req_lookupsnap_latency,
  l_mdss_req_lssnap_latency,
  l_mdss_req_mkdir_latency,
  l_mdss_req_mknod_latency,
  l_mdss_req_mksnap_latency,
  l_mdss_req_open_latency,
  l_mdss_req_readdir_latency,
  l_mdss_req_rename_latency,
  l_mdss_req_renamesnap_latency,
  l_mdss_req_snapdiff_latency,
  l_mdss_req_rmdir_latency,
  l_mdss_req_rmsnap_latency,
  l_mdss_req_snap_md_op_latency,
  l_mdss_req_rmxattr_latency,
  l_mdss_req_setattr_latency,
  l_mdss_req_setdirlayout_latency,
  l_mdss_req_setfilelock_latency,
  l_mdss_req_setlayout_latency,
  l_mdss_req_setxattr_latency,
  l_mdss_req_symlink_latency,
  l_mdss_req_unlink_latency,
  l_mdss_cap_revoke_eviction,
  l_mdss_session_recall_throttle,
  l_mdss_session_recall_throttle2o,
  l_mdss_global_recall_throttle,
  l_mdss_cap_acquisition_throttle,
  l_mdss_req_getvxattr_latency,
  l_mdss_req_file_blockdiff_latency,
  l_mdss_last,
};


// 负责本 rank 的会话、客户端元数据操作和跨 rank 请求协作。
class Server {
public:
  // 超时判断使用单调时钟，避免墙上时间调整影响等待期限。
  using clock = ceph::coarse_mono_clock;
  // 保存重连和能力召回的单调时间点。
  using time = ceph::coarse_mono_time;

  // 可组合的召回策略分别控制候选筛选和发送节奏。
  enum class RecallFlags : uint64_t {
    // 不主动启用任何筛选条件。
    NONE = 0,
    // 根据已发送和实际释放的比例放缓连续召回。
    STEADY = (1<<0),
    // 选择持有能力超过会话上限的客户端。
    ENFORCE_MAX = (1<<1),
    // 主动裁剪时把所有会话列为候选。
    TRIM = (1<<2),
    // 选择相对持有量而言缓存活跃度过低的会话。
    ENFORCE_LIVENESS = (1<<3),
  };

  // 绑定所属 rank 的缓存、日志及会话指标处理器。
  explicit Server(MDSRank *m, MetricsHandler *metrics_handler);
  // 清理服务计数器及还未移交的重连完成通知。
  ~Server();

  void create_logger();

  // message handler
  // 按消息类型和恢复阶段接收客户端与参与方消息。
  void dispatch(const cref_t<Message> &m);

  // 刷新元数据池满状态，供后续请求检查。
  void handle_osd_map();

  // -- sessions and recovery --
  // 判断是否仍在等待该客户端完成重连。
  bool waiting_for_reconnect(client_t c) const;
  void dump_reconnect_status(Formatter *f) const;

  // 返回最近一次执行召回扫描的时间。
  time last_recalled() const {
    return last_recall_state;
  }

  // 会话打开、续约、关闭和消息确认的协议入口。
  void handle_client_session(const cref_t<MClientSession> &m);
  // 日志完成后兑现号码处置，状态切换还须匹配提交时的序号。
  void _session_logged(Session *session, uint64_t state_seq, bool open, version_t pv,
		       const interval_set<inodeno_t>& inos_to_free, version_t piv,
		       const interval_set<inodeno_t>& inos_to_purge, LogSegmentRef const& ls);
  // 导入前准备接收会话并返回投影版本，输出表按客户端号保存会话与状态序号。
  version_t prepare_force_open_sessions(std::map<client_t,entity_inst_t> &cm,
					std::map<client_t,client_metadata_t>& cmm,
					std::map<client_t,std::pair<Session*,uint64_t> >& smap);
  // 兑现仍有效的强制打开，可选择延后扣减导入计数。
  void finish_force_open_sessions(std::map<client_t,std::pair<Session*,uint64_t> >& smap,
				  bool dec_import=true);
  // 回滚时只关闭本次创建且未被客户端主动打开的会话。
  void close_forced_opened_sessions(const std::map<client_t,std::pair<Session*,uint64_t> >& smap);
  // 只为已打开、有连接且支持确认的会话登记子回调，由调用方激活集合。
  void flush_client_sessions(std::set<client_t>& client_set, MDSGatherBuilder& gather);
  // 按已确认推送序号释放相应等待者。
  void finish_flush_session(Session *session, version_t seq);
  // 启动批量关闭并等待日志安全点。
  void terminate_sessions();
  // 根据续约时间、排队延迟和策略决定失活或驱逐。
  void find_idle_sessions();

  // 终止可关闭会话，按当前状态安排可选完成通知。
  void kill_session(Session *session, Context *on_safe);
  // 按 OSDMap 封禁地址筛选并终止客户端，返回命中数。
  size_t apply_blocklist();
  // 记录关闭并摘除会话中的请求，已进入提交阶段的操作仍可继续收尾。
  void journal_close_session(Session *session, int state, Context *on_safe);

  // 尚待接管或终止的客户端数量会影响重放完成判断。
  size_t get_num_pending_reclaim() const { return client_reclaim_gather.size(); }
  // 用客户端上报的 UUID 查找接管目标，未找到返回空。
  Session *find_session_by_uuid(std::string_view uuid);
  // 校验重置操作及双方认证身份。
  void reclaim_session(Session *session, const cref_t<MClientReclaim> &m);
  // 清理旧会话，提供回复时在驱逐完成后发送。
  void finish_reclaim_session(Session *session, const ref_t<MClientReclaimReply> &reply=nullptr);
  // 按权限和恢复阶段分派接管或结束消息。
  void handle_client_reclaim(const cref_t<MClientReclaim> &m);

  // 保存恢复回调并开始等待原有打开会话。
  void reconnect_clients(MDSContext *reconnect_done_);
  // 接收分片重连消息并恢复能力、快照域和文件锁。
  void handle_client_reconnect(const cref_t<MClientReconnect> &m);
  // 为未上报特性位图的旧客户端推断兼容范围。
  void infer_supported_features(Session *session, client_metadata_t& client_metadata);
  // 读取新的必需特性并检查已有会话是否仍合格。
  void update_required_client_features();

  //void process_reconnect_cap(CInode *in, int from, ceph_mds_cap_reconnect& capinfo);
  // 客户端等待结束后将完成通知交给快照同步路径。
  void reconnect_gather_finish();
  // 超时检查还会考虑最近重连进度和在途驱逐。
  void reconnect_tick();
  // 按协议中两组锁的顺序重建指定客户端的持锁记录。
  void recover_filelocks(CInode *in, bufferlist locks, int64_t client);

  // 返回是否受限流及本轮召回记账量，可附带客户端消息屏障。
  std::pair<bool, uint64_t> recall_client_state(MDSGatherBuilder* gather, RecallFlags=RecallFlags::NONE);
  // 向打开或失活会话推送强制只读通知。
  void force_clients_readonly();

  // -- requests --
  // 根据协商能力编码创建号码和可选的委托范围。
  void set_reply_extra_bl(const cref_t<MClientRequest> &req, inodeno_t ino, bufferlist& extra_bl);
  // 用客户端最早仍需要的事务号裁剪已完成记录。
  void trim_completed_request_list(ceph_tid_t tid, Session *session);
  // 为调度后的消息去重并登记在途请求。
  void handle_client_request(const cref_t<MClientRequest> &m);
  // 接收本 rank 以客户端身份发出的内部操作结果。
  void handle_client_reply(const cref_t<MClientReply> &m);

  // 固定应答对象、尝试提前应答并把最终应用移交日志回调。
  void journal_and_reply(const MDRequestRef& mdr, CInode *tracei, CDentry *tracedn,
			 LogEvent *le, MDSLogContextBase *fin);
  // 有请求时记录提交调用点，事件与回调交由 MDLog 按日志位置安排完成。
  void submit_mdlog_entry(LogEvent *le, MDSLogContextBase *fin,
                          const MDRequestRef& mdr, std::string_view event);
  // 首次执行与等待后重入共用此入口，重入复用已登记的请求并复查取消状态。
  void dispatch_client_request(const MDRequestRef& mdr);
  void perf_gather_op_latency(const cref_t<MClientRequest> &req, utime_t lat);
  // 允许提前应答时发送 unsafe 结果并置位 did_early_reply，最终确认仍由完成路径发送。
  void early_reply(const MDRequestRef& mdr, CInode *tracei, CDentry *tracedn);
  // 按批次、普通客户端或内部操作选择完成通道。
  void respond_to_request(const MDRequestRef& mdr, int r = 0);
  // 编码可选目录项、目标属性、租约和快照域信息。
  void set_trace_dist(const ref_t<MClientReply> &reply, CInode *in, CDentry *dn,
		      const MDRequestRef& mdr);

  // 按请求号与尝试轮次接收来自主端的参与指令。
  void handle_peer_request(const cref_t<MMDSPeerRequest> &m);
  // 将当前轮次的锁确认和见证结果合并到主请求。
  void handle_peer_request_reply(const cref_t<MMDSPeerRequest> &m);
  // 参与方重入时继续取锁、固定对象或准备变更。
  void dispatch_peer_request(const MDRequestRef& mdr);
  // 为主端固定一组权威对象，可附带冻结目标。
  void handle_peer_auth_pin(const MDRequestRef& mdr);
  // 校正远端固定集合，在收齐确认后重新调度。
  void handle_peer_auth_pin_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack);

  // some helpers
  // 检查单分片容量，失败时已经回复空间不足。
  bool check_fragment_space(const MDRequestRef& mdr, CDir *in);
  // 检查整目录投影中的文件与子目录总数。
  bool check_dir_max_entries(const MDRequestRef& mdr, CDir *in);
  // 权限拒绝会直接应答，调用者收到假值应停止本轮操作。
  bool check_access(const MDRequestRef& mdr, CInode *in, unsigned mask);
  // 返回真表示旧客户端请求已挂起等待解除隔离。
  bool check_quarantine_block(const MDRequestRef& mdr, CInode *in);
  // 此声明列出显式身份参数，当前请求路径使用上方的 check_access。
  bool _check_access(Session *session, CInode *in, unsigned mask, int caller_uid, int caller_gid, int setattr_uid, int setattr_gid);
  // 为主链接移除准备可跨重试保留的暂存名字。
  CDentry *prepare_stray_dentry(const MDRequestRef& mdr, CInode *in);
  // 初始化新 inode 并在请求上记录所用号码及待补充分配。
  CInode* prepare_new_inode(const MDRequestRef& mdr, CDir *dir, inodeno_t useino, unsigned mode,
			    const file_layout_t *layout=nullptr);
  // 将号码表与会话分配变化附到变更日志。
  void journal_allocated_inos(const MDRequestRef& mdr, EMetaBlob *blob);
  // 完成时将投影号码兑现到号码表和会话。
  void apply_allocated_inos(const MDRequestRef& mdr, Session *session);

  // 解释按号打开的结果，决定重试、转发或返回陈旧句柄。
  void _try_open_ino(const MDRequestRef& mdr, int r, inodeno_t ino);
  // 按请求默认路径读锁并固定目标，空返回表示调用方应退出。
  CInode* rdlock_path_pin_ref(const MDRequestRef& mdr, bool want_auth,
			      bool no_want_auth=false);
  // 显式路径版本可阻止快照或配置额外要求权威端。
  CInode* rdlock_path_pin_ref(const MDRequestRef& mdr, const filepath& refpath, bool want_auth,
			      bool no_want_auth=false);
  // 独占末级名字，按创建、允许已存在、需要已有对象和继承布局选择遍历条件。
  CDentry* rdlock_path_xlock_dentry(const MDRequestRef& mdr, bool create,
				    bool okexist=false, bool authexist=false,
				    bool want_layout=false);
  // 返回目标和源目录项，源可按需只读或独占，未取齐时两者均为空。
  std::pair<CDentry*, CDentry*>
	    rdlock_two_paths_xlock_destdn(const MDRequestRef& mdr, bool xlock_srcdn);

  // 取得权威分片，必要时安排转发或解冻重试。
  CDir* try_open_auth_dirfrag(CInode *diri, frag_t fg, const MDRequestRef& mdr);

  // requests on existing inodes.
  // 共用属性读取路径，名字查询可携带目录项与租约。
  void handle_client_getattr(const MDRequestRef& mdr, bool is_lookup);
  // 按 inode 号查目标，两个开关分别请求父目录或名字。
  void handle_client_lookup_ino(const MDRequestRef& mdr,
				bool want_parent, bool want_dentry);
  // 在快照历史版本或父目录分片中查找指定号码。
  void _lookup_snap_ino(const MDRequestRef& mdr);
  // 将异步号码定位结果交回本端分派或转发。
  void _lookup_ino_2(const MDRequestRef& mdr, int r);
  // 受能力限流、目录项数量和字节预算约束的分片遍历。
  void handle_client_readdir(const MDRequestRef& mdr);
  // 修改客户端文件锁，阻塞冲突可在放锁后排队重试。
  void handle_client_file_setlock(const MDRequestRef& mdr);
  // 查询冲突范围并把结果编码到附加应答。
  void handle_client_file_readlock(const MDRequestRef& mdr);

  // 在调用方已有锁需求上追加策略与快照锁，按需取得继承布局。
  bool xlock_policylock(const MDRequestRef& mdr, CInode *in,
			bool want_layout=false, bool xlock_snaplock=false,
                        MutationImpl::LockOpVec lov={});
  // 只返回本端权威对象，缺失时也可能已经启动异步定位。
  CInode* try_get_auth_inode(const MDRequestRef& mdr, inodeno_t ino);
  // 依掩码锁定并更新属性，缩短文件还需安排数据截断。
  void handle_client_setattr(const MDRequestRef& mdr);
  // 修改满足空文件和截断历史限制的文件布局。
  void handle_client_setlayout(const MDRequestRef& mdr);
  // 更新目录为新文件提供的布局策略。
  void handle_client_setdirlayout(const MDRequestRef& mdr);

  // 把配额整值或子字段解析到给定结构。
  int parse_quota_vxattr(std::string name, std::string value, quota_info_t *quota);
  // 向目录权威端请求建立配额域。
  void create_quota_realm(CInode *in);
  // 解析 JSON 并借助 OSDMap 核实池信息。
  int parse_layout_vxattr_json(std::string name, std::string value,
			       const OSDMap& osdmap, file_layout_t *layout);
  // 解析文本布局或单个布局字段。
  int parse_layout_vxattr_string(std::string name, std::string value, const OSDMap& osdmap,
				 file_layout_t *layout);
  // 统一选择解析器，当前实现始终验证最终布局。
  int parse_layout_vxattr(std::string name, std::string value, const OSDMap& osdmap,
			  file_layout_t *layout, bool validate=true);
  // 解析缺池时可等待更新的映射，负值表示本轮应退出。
  int check_layout_vxattr(const MDRequestRef& mdr,
                          std::string name,
                          std::string value,
                          file_layout_t *layout);
  // 将虚拟属性映射成具体策略、快照域或名字更新。
  void handle_client_setvxattr(const MDRequestRef& mdr, CInode *cur);
  // 从有效布局、目录策略或专用属性表构造查询结果。
  void handle_client_getvxattr(const MDRequestRef& mdr);
  // 区分虚拟属性和普通扩展属性并提交更新。
  void handle_client_setxattr(const MDRequestRef& mdr);
  // 分派策略移除或普通属性删除。
  void handle_client_removexattr(const MDRequestRef& mdr);

  // 本文件只声明同步入口，不能据此认定存在对应分派分支。
  void handle_client_fsync(const MDRequestRef& mdr);
  
  // check layout
  // 同时验证条带参数与文件系统数据池成员资格。
  bool is_valid_layout(file_layout_t *layout);

  // 判断客户端是否能按父目录字符映射处理该名字。
  bool can_handle_charmap(const MDRequestRef& mdr, CDentry* dn);

  // open
  // 为已有对象办理打开，重试时避免再次截断。
  void handle_client_open(const MDRequestRef& mdr);
  // 允许复用已有对象，否则创建并打开新文件。
  void handle_client_openc(const MDRequestRef& mdr);  // O_CREAT variant.
  // 接管截断式打开的日志与应答责任。
  void do_open_truncate(const MDRequestRef& mdr, int cmode);  // O_TRUNC variant.

  // namespace changes
  // 以请求模式创建节点，普通文件还会继承布局。
  void handle_client_mknod(const MDRequestRef& mdr);
  // 创建目录及其初始完整空分片。
  void handle_client_mkdir(const MDRequestRef& mdr);
  // 把目标字符串作为链接内容写入新 inode。
  void handle_client_symlink(const MDRequestRef& mdr);

  // link
  // 新增硬链接时根据目标权威位置选择提交协议。
  void handle_client_link(const MDRequestRef& mdr);
  // 本端共同记录新增名字与目标链接计数。
  void _link_local(const MDRequestRef& mdr, CDentry *dn, CInode *targeti, SnapRealm *target_realm);
  // 按准备阶段版本兑现名字和 inode，必要时更新快照域。
  void _link_local_finish(const MDRequestRef& mdr, CDentry *dn, CInode *targeti,
			  version_t, version_t, bool);

  // 由远端准备目标计数，inc 为真时增加名字，否则移除。
  void _link_remote(const MDRequestRef& mdr, bool inc, CDentry *dn, CInode *targeti);
  // 主端日志完成后发布目录项的增删结果。
  void _link_remote_finish(const MDRequestRef& mdr, bool inc, CDentry *dn, CInode *targeti,
			   version_t);

  // 目标权威端准备链接数变更并保留回滚记录。
  void handle_peer_link_prep(const MDRequestRef& mdr);
  // 参与方准备日志完成后应用计数并发送确认。
  void _logged_peer_link(const MDRequestRef& mdr, CInode *targeti, bool adjust_realm);
  // 按最终决议补写提交事件或撤销链接变化。
  void _commit_peer_link(const MDRequestRef& mdr, int r, CInode *targeti);
  // 删除参与方未决记录并通知主端提交完成。
  void _committed_peer(const MDRequestRef& mdr);  // use for rename, too
  // 主端收到目标准备确认后继续执行原请求。
  void handle_peer_link_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &m);
  // 在线中止和恢复裁决共用链接回滚入口。
  void do_link_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr);
  // 应用回滚投影并按阶段发送快照域拆分通知。
  void _link_rollback_finish(MutationRef& mut, const MDRequestRef& mdr,
			     std::map<client_t,ref_t<MClientSnap>>& split);

  // unlink
  // 统一接收文件解除链接与空目录移除。
  void handle_client_unlink(const MDRequestRef& mdr);
  // 快速判定明显非空，假值仍需锁下检查。
  bool _dir_is_nonempty_unlocked(const MDRequestRef& mdr, CInode *rmdiri);
  // 在文件锁可读时核对目录分片与汇总统计。
  bool _dir_is_nonempty(const MDRequestRef& mdr, CInode *rmdiri);
  // 检查是否存在覆盖目录生命周期的快照。
  bool _dir_has_snaps(const MDRequestRef& mdr, CInode *diri);
  // 减少目标链接数，必要时将主链接移入暂存区。
  void _unlink_local(const MDRequestRef& mdr, CDentry *dn, CDentry *straydn);
  // 日志完成后兑现链接并在放锁前评估暂存项。
  void _unlink_local_finish(const MDRequestRef& mdr,
			    CDentry *dn, CDentry *straydn,
			    version_t);
  // 请求指定 rank 见证目录迁移，无法发送时安排等待。
  bool _rmdir_prepare_witness(const MDRequestRef& mdr, mds_rank_t who, std::vector<CDentry*>& trace, CDentry *straydn);
  // 见证方按子树归属选择是否记录目录删除准备事件。
  void handle_peer_rmdir_prep(const MDRequestRef& mdr);
  // 应用本地目录迁移并回报是否写过日志。
  void _logged_peer_rmdir(const MDRequestRef& mdr, CDentry *srcdn, CDentry *straydn);
  // 按主端决议完成或撤销暂存迁移。
  void _commit_peer_rmdir(const MDRequestRef& mdr, int r, CDentry *straydn);
  // 登记已见证方并等待全部准备确认。
  void handle_peer_rmdir_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &ack);
  // 从回滚记录恢复被移除目录的主名字。
  void do_rmdir_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr);
  // 校正子树边界并通知缓存回滚结束。
  void _rmdir_rollback_finish(const MDRequestRef& mdr, metareqid_t reqid, CDentry *dn, CDentry *straydn);

  // rename
  // 协调双路径锁、目标覆盖、见证和权威迁移。
  void handle_client_rename(const MDRequestRef& mdr);
  // 主端改名日志完成后应用投影并答复客户端。
  void _rename_finish(const MDRequestRef& mdr,
		      CDentry *srcdn, CDentry *destdn, CDentry *straydn);

  // 在目录快照域中按快照号续读。
  void handle_client_lssnap(const MDRequestRef& mdr);
  // 申请快照表事务并记录目录快照域变更。
  void handle_client_mksnap(const MDRequestRef& mdr);
  // 兑现新快照并区分拆分域和已有域内创建。
  void _mksnap_finish(const MDRequestRef& mdr, CInode *diri, SnapInfo &info);
  // 删除本目录拥有的快照并更新域序号。
  void handle_client_rmsnap(const MDRequestRef& mdr);
  // 提交销毁事务并使客户端已缓存的域信息失效。
  void _rmsnap_finish(const MDRequestRef& mdr, CInode *diri, snapid_t snapid);
  // 在同一目录内更换快照名字，保持其编号。
  void handle_client_renamesnap(const MDRequestRef& mdr);
  // 校验并修改快照携带的键值元数据。
  void handle_client_snap_md_op(const MDRequestRef& mdr);
  // 快照改名和元数据修改共用更新通知与回包。
  void _snap_mutate_generic_finish(const MDRequestRef& mdr, CInode *diri, snapid_t snapid);
  // 定位两端快照对应的分片并构造分页差异。
  void handle_client_readdir_snapdiff(const MDRequestRef& mdr);
  // 由第二个快照的权威端处理，旧端非权威时可按新文件全长报告差异。
  void handle_client_file_blockdiff(const MDRequestRef& mdr);
  // 本批成功时返回差异和续扫进度，错误时只回传状态。
  void handle_file_blockdiff_finish(const MDRequestRef& mdr, CInode *in, const BlockDiff &block_diff,
				    int r);

  // helpers
  // 把双路径和快照变化送交见证方并登记等待。
  bool _rename_prepare_witness(const MDRequestRef& mdr, mds_rank_t who, std::set<mds_rank_t> &witnesse,
			       std::vector<CDentry*>& srctrace, std::vector<CDentry*>& dsttrace, CDentry *straydn);
  // 准备导入会话及 inode，返回导出对象原版本。
  version_t _rename_prepare_import(const MDRequestRef& mdr, CDentry *srcdn, bufferlist *client_map_bl);
  // 判断恢复本端权威子树是否需要额外记录非权威路径。
  bool _need_force_journal(CInode *diri, bool empty);
  // 构造重命名投影和当前 rank 负责的日志内容。
  void _rename_prepare(const MDRequestRef& mdr,
		       EMetaBlob *metablob, bufferlist *client_map_bl,
		       CDentry *srcdn, CDentry *destdn, std::string_view alternate_name,
                       CDentry *straydn);
  /* set not_journaling=true if you're going to discard the results --
   * this bypasses the asserts to make sure we're journaling the right
   * things on the right nodes */
  // 兑现准备好的名字、能力导入与子树位置变化。
  void _rename_apply(const MDRequestRef& mdr, CDentry *srcdn, CDentry *destdn, CDentry *straydn);

  // slaving
  // 参与方准备改名，源权威端还要协调导出屏障。
  void handle_peer_rename_prep(const MDRequestRef& mdr);
  // 处理准备确认、额外见证列表和源 inode 导出内容。
  void handle_peer_rename_prep_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &m);
  // 消除副本通知等待，必要时恢复参与请求。
  void handle_peer_rename_notify_ack(const MDRequestRef& mdr, const cref_t<MMDSPeerRequest> &m);
  // 客户端消息屏障完成时移除等待集合中的占位。
  void _peer_rename_sessions_flushed(const MDRequestRef& mdr);
  // 应用参与方变更，必要时编码并交出源 inode。
  void _logged_peer_rename(const MDRequestRef& mdr, CDentry *srcdn, CDentry *destdn, CDentry *straydn);
  // 接收最终决议，结束权威迁移或发起逆向恢复。
  void _commit_peer_rename(const MDRequestRef& mdr, int r, CDentry *srcdn, CDentry *destdn, CDentry *straydn);
  // 回滚可选择保留原请求，以继续处理未决状态。
  void do_rename_rollback(bufferlist &rbl, mds_rank_t leader, const MDRequestRef& mdr, bool finish_mdr=false);
  // 日志完成后恢复目录绑定并处理两端快照通知。
  void _rename_rollback_finish(MutationRef& mut, const MDRequestRef& mdr, CDentry *srcdn, version_t srcdnpv,
			       CDentry *destdn, CDentry *staydn, std::map<client_t,ref_t<MClientSnap>> splits[2],
			       bool finish_mdr);

  // 按撤销超时时限筛选未归还能力的客户端。
  void evict_cap_revoke_non_responders();
  // 根据变更键刷新服务端缓存的策略。
  void handle_conf_change(const std::set<std::string>& changed);

  // 批量终止开始后阻止重复打开，日志安全后复位。
  bool terminating_sessions = false;

  // 自定义超时会话等待接管或终止，集合未清空会影响恢复。
  std::set<client_t> client_reclaim_gather;

  // 返回迟滞客户端集合的副本。
  std::set<client_t> get_laggy_clients() const {
    return laggy_clients;
  }
  // 清空已记录的迟滞客户端，供后续重新评估。
  void clear_laggy_clients() {
    laggy_clients.clear();
  }

  // 按协商版本借用快照域保存的轨迹缓冲。
  const bufferlist& get_snap_trace(Session *session, SnapRealm *realm) const;
  // 通过客户端号定位会话后选择轨迹编码。
  const bufferlist& get_snap_trace(client_t client, SnapRealm *realm) const;

  // quarantine
  // 把隔离状态提交到日志，并在完成后通知隔离跟踪器。
  void journal_quarantine_inode(MDRequestRef const& mdr, CInode *cur, unsigned qtine_op, QtineMgr qtine_mgr);

private:
  friend class MDSContinuation;
  friend class ServerContext;
  friend class ServerLogContext;
  friend class Batch_Getattr_Lookup;

  // placeholder for validation handler to store xattr specific
  // data
  // 专用校验器借此把解析结果传给后续写入处理器。
  struct XattrInfo {
    // 允许通过基类指针释放具体属性的解析结果。
    virtual ~XattrInfo() {
    }
  };

  // 将镜像复合属性拆成两个可独立存储的字段。
  struct MirrorXattrInfo : XattrInfo {
    // 保存从复合值提取的集群标识。
    std::string cluster_id;
    // 保存文件系统编号的文本表示。
    std::string fs_id;

    // 限制镜像属性值的字段顺序和标识格式。
    static const std::string MIRROR_INFO_REGEX;
    // 集群标识在扩展属性表中的实际键名。
    static const std::string CLUSTER_ID;
    // 文件系统编号在扩展属性表中的实际键名。
    static const std::string FS_ID;

    // 复制两个字符串视图，避免依赖解析缓冲的寿命。
    MirrorXattrInfo(std::string_view cluster_id,
                    std::string_view fs_id)
      : cluster_id(cluster_id),
        fs_id(fs_id) {
    }
  };

  // 一次属性操作的校验与应用共享同一上下文。
  struct XattrOp {
    // 区分设置请求和独立的删除请求。
    int op;
    // 持有外部属性名，专用处理器可以映射成多个内部键。
    std::string xattr_name;
    // 借用请求载荷，解析期间原缓冲必须有效。
    const bufferlist &xattr_value;
    // 创建、替换及删除语义由标志位补充，默认无附加限制。
    int flags = 0;

    // 独占可选解析结果，普通属性无需分配。
    std::unique_ptr<XattrInfo> xinfo;

    // 复制名字并借用属性值供同步调用的处理器使用。
    XattrOp(int op, std::string_view xattr_name, const bufferlist &xattr_value, int flags)
      : op(op),
        xattr_name(xattr_name),
        xattr_value(xattr_value),
        flags (flags) {
    }
  };

  // 用同一条表项约束属性的校验、写入与移除行为。
  struct XattrHandler {
    // 精确匹配请求名，另有一项作为默认处理器。
    const std::string xattr_name;
    // 记录表项所对应的属性用途。
    const std::string description;

    // basic checks are to be done in this handler. return -errno to
    // reject xattr request (set or remove), zero to proceed. handlers
    // may parse xattr value for verification if needed and have an
    // option to store custom data in XattrOp::xinfo.
    // 在只读属性视图上校验，负错误码阻止进入写入阶段。
    int (Server::*validate)(CInode *cur, const xattr_map_const_ptr xattrs,
                            XattrOp *xattr_op);

    // set xattr for an inode in xattr_map
    // 将已通过校验的内容写入可变投影。
    void (Server::*setxattr)(CInode *cur, xattr_map_ptr xattrs,
                             const XattrOp &xattr_op);

    // remove xattr for an inode from xattr_map
    // 从投影移除外部名字所代表的一个或多个键。
    void (Server::*removexattr)(CInode *cur, xattr_map_ptr xattrs,
                                const XattrOp &xattr_op);
  };

  // 表内兜底标识，不是客户端要设置的实际键名。
  inline static const std::string DEFAULT_HANDLER = "<default>";
  // 共享的属性分派表，按名称选择成员函数。
  static const XattrHandler xattr_handlers[];

  // 查找专用表项，找不到时返回默认表项。
  const XattrHandler* get_xattr_or_default_handler(std::string_view xattr_name);

  // generic variant to set/remove xattr in/from xattr_map
  // 检查操作类型和属性存在条件，返回零或负错误码。
  int xattr_validate(CInode *cur, const xattr_map_const_ptr xattrs,
                     const std::string &xattr_name, int op, int flags);
  // 将二进制值复制到属性表并覆盖已有键。
  void xattr_set(xattr_map_ptr xattrs, const std::string &xattr_name,
                 const bufferlist &xattr_value);
  // 从可变属性表擦除指定键。
  void xattr_rm(xattr_map_ptr xattrs, const std::string &xattr_name);

  // default xattr handlers
  // 普通属性只做通用条件校验。
  int default_xattr_validate(CInode *cur, const xattr_map_const_ptr xattrs,
                             XattrOp *xattr_op);
  // 默认写入保持外部键名和值不变。
  void default_setxattr_handler(CInode *cur, xattr_map_ptr xattrs,
                                const XattrOp &xattr_op);
  // 默认删除按原始键名移除单个字段。
  void default_removexattr_handler(CInode *cur, xattr_map_ptr xattrs,
                                   const XattrOp &xattr_op);

  // mirror info xattr handler
  // 解析复合镜像值并分别输出集群和文件系统标识。
  int parse_mirror_info_xattr(const std::string &name, const std::string &value,
                              std::string &cluster_id, std::string &fs_id);
  // 限制镜像信息只用于根目录且两个内部键状态一致。
  int mirror_info_xattr_validate(CInode *cur, const xattr_map_const_ptr xattrs,
                                 XattrOp *xattr_op);
  // 将校验时保存的两个标识分别写入。
  void mirror_info_setxattr_handler(CInode *cur, xattr_map_ptr xattrs,
                                    const XattrOp &xattr_op);
  // 删除镜像信息时同时移除两个内部字段。
  void mirror_info_removexattr_handler(CInode *cur, xattr_map_ptr xattrs,
                                       const XattrOp &xattr_op);
  // 验证目录均衡掩码及用于恢复默认值的特殊输入。
  int bal_rank_mask_xattr_validate(CInode *cur, const xattr_map_const_ptr xattrs,
                                   XattrOp *xattr_op);
  // 负一删除策略覆盖，其他合法值按原文保存。
  void bal_rank_mask_setxattr_handler(CInode *cur, xattr_map_ptr xattrs,
                                      const XattrOp &xattr_op);

  // 区分需要修改元数据字段的虚拟属性与普通键值属性。
  static bool is_ceph_vxattr(std::string_view xattr_name) {
    return xattr_name.rfind("ceph.dir.layout", 0) == 0 ||
           xattr_name.rfind("ceph.file.layout", 0) == 0 ||
           xattr_name.rfind("ceph.quota", 0) == 0 ||
           xattr_name.rfind("ceph.alternate_name", 0) == 0 ||
           xattr_name == "ceph.quiesce.block"sv ||
           xattr_name == "ceph.dir.subvolume" ||
           xattr_name == "ceph.dir.pin" ||
           xattr_name == "ceph.dir.pin.random" ||
           xattr_name == "ceph.dir.pin.distributed" ||
           xattr_name == "ceph.dir.charmap"sv ||
           xattr_name == "ceph.dir.normalization"sv ||
           xattr_name == "ceph.dir.encoding"sv ||
           xattr_name == "ceph.dir.casesensitive"sv ||
           xattr_name == "ceph.dir.subvolume.snaps.visible"sv;
  }

  // 列出只适用于目录的策略与布局查询。
  static bool is_ceph_dir_vxattr(std::string_view xattr_name) {
    return xattr_name == "ceph.dir.layout" ||
	   xattr_name == "ceph.dir.layout.json" ||
	   xattr_name == "ceph.dir.layout.object_size" ||
	   xattr_name == "ceph.dir.layout.stripe_unit" ||
	   xattr_name == "ceph.dir.layout.stripe_count" ||
	   xattr_name == "ceph.dir.layout.pool" ||
	   xattr_name == "ceph.dir.layout.pool_name" ||
	   xattr_name == "ceph.dir.layout.pool_id" ||
	   xattr_name == "ceph.dir.layout.pool_namespace" ||
	   xattr_name == "ceph.dir.pin" ||
	   xattr_name == "ceph.dir.pin.random" ||
	   xattr_name == "ceph.dir.pin.distributed" ||
	   xattr_name == "ceph.dir.charmap"sv ||
	   xattr_name == "ceph.dir.normalization"sv ||
	   xattr_name == "ceph.dir.encoding"sv ||
	   xattr_name == "ceph.dir.casesensitive"sv ||
	   xattr_name == "ceph.dir.subvolume"sv ||
     xattr_name == "ceph.dir.subvolume.snaps.visible"sv;
  }

  // 文件布局查询需排除目录对象。
  static bool is_ceph_file_vxattr(std::string_view xattr_name) {
    return (xattr_name == "ceph.file.layout" ||
	    xattr_name == "ceph.file.layout.json" ||
	    xattr_name == "ceph.file.layout.object_size" ||
	    xattr_name == "ceph.file.layout.stripe_unit" ||
	    xattr_name == "ceph.file.layout.stripe_count" ||
	    xattr_name == "ceph.file.layout.pool" ||
	    xattr_name == "ceph.file.layout.pool_name" ||
	    xattr_name == "ceph.file.layout.pool_id" ||
	    xattr_name == "ceph.file.layout.pool_namespace");
  }

  // 普通命名空间直接放行，保留前缀只允许明确列出的键。
  static bool is_allowed_ceph_xattr(std::string_view xattr_name) {
    // not a ceph xattr -- allow!
    if (xattr_name.rfind("ceph.", 0) != 0) {
      return true;
    }

    return xattr_name == "ceph.mirror.info" ||
           xattr_name == "ceph.mirror.dirty_snap_id" ||
           xattr_name == "ceph.dir.bal.mask";
  }

  // xattrs that are kept in the xattr map, but decide where metadata
  // lives: like the ceph.dir.* vxattrs, changing them needs the 'p' flag
  // of the MDS caps.
  // 均衡掩码虽然存为普通属性，修改仍受策略权限约束。
  static bool is_policy_ceph_xattr(std::string_view xattr_name) {
    return xattr_name == "ceph.dir.bal.mask";
  }

  // 最终回包登记可去重的成功写入，已提前应答时跳过轨迹和租约，再结束请求。
  void reply_client_request(const MDRequestRef& mdr, const ref_t<MClientReply> &reply);
  // 先登记序号等待，再要求客户端确认先前推送。
  void flush_session(Session *session, MDSGatherBuilder& gather);

  // 合并目录头与条目缓冲并设置分片结束标志。
  void _finalize_readdir(const MDRequestRef& mdr,
                         CInode *diri,
                         CDir* dir,
                         bool start,
                         bool end,
                         __u16 flags,
                         __u32 numfiles,
                         bufferlist& dirbl,
                         bufferlist& dnbl);
  // 对差异按同名组控制字节预算，避免续读漏掉组内版本。
  void _readdir_diff(
    utime_t now,
    const MDRequestRef& mdr,
    CInode* diri,
    CDir* dir,
    SnapRealm* realm,
    unsigned max_entries,
    int bytes_left,
    const std::string& offset_str,
    uint32_t offset_hash,
    unsigned req_flags,
    unsigned diff_mask,
    bufferlist& dirbl);
  // 返回是否扫描到底，另用 waiting 区分异步挂起与正常分页。
  bool build_snap_diff(
    const MDRequestRef& mdr,
    CDir* dir,
    int bytes_left,
    dentry_key_t* skip_key,
    snapid_t snapid_before,
    snapid_t snapid,
    unsigned diff_mask,
    const bufferlist& dnbl,
    std::function<bool(CDentry*, CInode*, bool)> add_result_cb,
    std::function<void(CDentry*)> stop_before_cb,
    bool *waiting = nullptr);

  // 所属 rank 提供消息、定时器、会话和锁服务。
  MDSRank *mds;
  // 同一 rank 的缓存负责路径遍历、请求登记和最终清理。
  MDCache *mdcache;
  // 元数据日志接收投影事件与完成回调。
  MDLog *mdlog;
  PerfCounters *logger = nullptr;

  // OSDMap full status, used to generate ENOSPC on some operations
  // 最近一次观察到的元数据池满标志，只影响部分操作。
  bool is_full = false;

  // State for while in reconnect
  // 重连完成通知只能执行或移交一次，空指针表示当前未持有。
  MDSContext *reconnect_done = nullptr;
  // 累计重连超时后放弃等待的会话数。
  int failed_reconnects = 0;
  // 已进入异步驱逐时阻止重复超时处理和迟到重连。
  bool reconnect_evicting = false;  // true if I am waiting for evictions to complete
                            // before proceeding to reconnect_gather_finish
  // 本轮等待的起点，按单调时钟计算总超时。
  time reconnect_start = clock::zero();
  // 最近重连活动时间，用于判断是否仍在推进。
  time reconnect_last_seen = clock::zero();
  // 按客户端号等待最后一片重连消息。
  std::set<client_t> client_reconnect_gather;  // clients i need a reconnect msg from.
  // 记录已拒绝客户端，供全拒绝策略提前结束等待。
  std::set<client_t> client_reconnect_denied;  // clients whose reconnect msg have been denied .

  // 打开或重连时可向客户端声明的协议特性。
  feature_bitset_t supported_features;
  // 向支持协商的客户端声明的指标集合。
  feature_bitset_t supported_metric_spec;
  // 当前 MDSMap 要求客户端具备的特性位。
  feature_bitset_t required_client_features;

  // 控制异步目录操作所需的号码委托与锁缓存。
  bool mds_allow_async_dirops = true;
  // 影响路径遍历的权威要求以及应答中的分发位置。
  bool forward_all_requests_to_auth = false;
  // 允许特定恢复阶段继续处理已关闭会话的不安全重放。
  bool replay_unsafe_with_closed_session = false;
  // 能力撤销等待秒数，零禁用按撤销超时驱逐。
  double cap_revoke_eviction_timeout = 0;
  // 创建前检查的单目录快照数量上限。
  uint64_t max_snaps_per_dir = 100;
  // long snapshot names have the following format: "_<SNAPSHOT-NAME>_<INODE-NUMBER>"
  // 为继承快照名中的分隔符和 inode 号预留字节。
  uint64_t snapshot_name_max = NAME_MAX - 1 - 1 - 13;
  // 按预分配规模计算的委托百分比，零表示不补充。
  unsigned delegate_inos_pct = 0;
  // 全目录文件和子目录总数上限，零表示不限制。
  uint64_t dir_max_entries = 0;
  // 分片容量检查使用的条目数阈值，与整目录上限分别判断。
  int64_t bal_fragment_size_max = 0;
  // 允许合格的名字查找和属性读取按对象及掩码合并。
  bool allow_batched_ops = true;

  double inject_rename_corrupt_dentry_first = 0.0;

  // 跨会话累计近期请求召回的能力数量，随时间衰减。
  DecayCounter recall_throttle;
  // 最近执行召回扫描的单调时间点。
  time last_recall_state;

  // 会话生效和移除时同步更新指标处理器的成员关系。
  MetricsHandler *metrics_handler;

  // Cache cap acquisition throttle configs
  // 计算列目录限流阈值时采用的单客户端能力数量基准。
  uint64_t max_caps_per_client;
  // 会话近期获取能力的计数阈值，需与持有总量同时判断。
  uint64_t cap_acquisition_throttle;
  // 乘以能力数量基准得到列目录限流的持有量门槛。
  double max_caps_throttle_ratio;
  // 被限流请求交给定时器前使用的等待秒数。
  double caps_throttle_retry_request_timeout;

  std::chrono::milliseconds dispatch_client_request_delay{0};
  double dispatch_killpoint_random{0.0};

  // 备用目录项名字允许占用的最大字节数。
  size_t alternate_name_max = g_conf().get_val<Option::size_t>("mds_alternate_name_max");
  // 缩短加密文件时允许携带的尾块数据字节上限。
  size_t fscrypt_last_block_max_size = g_conf().get_val<Option::size_t>("mds_fscrypt_last_block_max_size");

  // record laggy clients due to laggy OSDs
  // 记录超时驱逐候选，存储端迟滞时可延后处理。
  std::set<client_t> laggy_clients;
};

// 合并召回策略位，允许同一轮同时采用多种筛选条件。
static inline constexpr auto operator|(Server::RecallFlags a, Server::RecallFlags b) {
  using T = std::underlying_type<Server::RecallFlags>::type;
  return static_cast<Server::RecallFlags>(static_cast<T>(a) | static_cast<T>(b));
}
// 提取指定策略位，供召回扫描判断启用项。
static inline constexpr auto operator&(Server::RecallFlags a, Server::RecallFlags b) {
  using T = std::underlying_type<Server::RecallFlags>::type;
  return static_cast<Server::RecallFlags>(static_cast<T>(a) & static_cast<T>(b));
}
static inline std::ostream& operator<<(std::ostream& os, const Server::RecallFlags& f) {
  using T = std::underlying_type<Server::RecallFlags>::type;
  return os << "0x" << std::hex << static_cast<T>(f) << std::dec;
}
// 全部策略位均为空时返回真。
static inline constexpr bool operator!(const Server::RecallFlags& f) {
  using T = std::underlying_type<Server::RecallFlags>::type;
  return static_cast<T>(f) == static_cast<T>(0);
}
#endif
