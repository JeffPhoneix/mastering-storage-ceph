// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_METASESSION_H
#define CEPH_CLIENT_METASESSION_H

#include "include/types.h"
#include "include/utime.h"
#include "include/xlist.h"
#include "mds/MDSMap.h"
#include "mds/mdstypes.h"
#include "messages/MClientCapRelease.h"

struct Cap;
struct Inode;
struct CapSnap;
struct MetaRequest;
class Context;

// Client 在 client_lock 下按 MDS rank 管理会话，集中跟踪授权、请求和重连状态。
struct MetaSession {
  // 会话表以此 rank 为键，回复也要与请求当前指向的 rank 匹配。
  mds_rank_t mds_num;
  // 持有向该 MDS 发送消息的连接，关闭会话时将连接标为断开。
  ConnectionRef con;
  // 记录已接收的会话推送进度，关闭请求携带此序号，重连时清零。
  version_t seq = 0;
  // 收到 STALE 通知时递增，使旧代的能力和目录项租约失效。
  uint64_t cap_gen = 0;
  // 分别保存有效截止时刻和最近续约发送时刻，后者加会话超时得到新期限。
  utime_t cap_ttl, last_cap_renew_request;
  // 每次发起续约递增，只接受与最新序号匹配的续约应答来更新期限。
  uint64_t cap_renew_seq = 0;
  // 保存建立会话时对应的 MDS 地址集合。
  entity_addrvec_t addrs;
  // OPEN 回复提供的特性位决定能否发送需要特定协议能力的请求。
  feature_bitset_t mds_features;
  // 记录对端支持的客户端指标类型，与请求所需的协议特性分开。
  feature_bitset_t mds_metric_flags;

  // 客户端与单个 rank 的会话状态独立于 MDSMap 中的服务端状态。
  enum {
    // 保留的初始枚举值，构造时直接进入等待打开阶段。
    STATE_NEW, // Unused
    // 请求等待 OPEN 结果，唤醒后重新选择并检查会话。
    STATE_OPENING,
    // 会话已建立，可通过当前连接发送元数据请求。
    STATE_OPEN,
    // 已请求关闭，期间收到新推送时需带最新序号再次请求关闭。
    STATE_CLOSING,
    // 关闭清理后从客户端会话表移除。
    STATE_CLOSED,
    // 连接重置后可暂留此状态，have_open_session 仍将其视作已打开。
    STATE_STALE,
    // 保留拒绝结果，使等待打开的请求可返回 EPERM。
    STATE_REJECTED,
  } state = STATE_OPENING;

  // 对旧客户端状态的回收另有进度，不能从连接是否打开推断。
  enum {
    // 尚未向此 rank 发起回收。
    RECLAIM_NULL,
    // 回收请求在途，重连时可重新发起。
    RECLAIMING,
    // 该 rank 已确认回收成功。
    RECLAIM_OK,
    // 回收应答报告失败，等待方据此结束尝试。
    RECLAIM_FAIL,
  } reclaim_state = RECLAIM_NULL;

  // 缓存地图中此 rank 的状态，用于跟踪服务端阶段切换。
  int mds_state = MDSMap::STATE_NULL;
  // MDS 强制只读时限制获取写能力，重连准备阶段清除此标记。
  bool readonly = false;

  // 打开成功或关闭均可唤醒这些等待者，醒来仍须检查会话状态。
  std::vector<Context*> waiting_for_open;
  // MDS pushes received before the session OPEN reply; see
  // Client::maybe_defer_mds_msg().
  // 持有提前到达的推送消息，打开后再分派，关闭时丢弃。
  std::vector<MessageConstRef> deferred_msgs;

  // 串联此会话持有的各 inode 授权，便于断开时逐项清理。
  xlist<Cap*> caps;
  // dirty_list keeps all the dirty inodes before flushing in current session.
  // 记录尚待向权威 MDS 刷新脏元数据的 inode。
  xlist<Inode*> dirty_list;
  // 跟踪已经发起能力刷新、仍需确认的 inode。
  xlist<Inode*> flushing_caps;
  // 当前发往该 rank 且尚未摘链的请求，包含已收到早期回复的请求。
  xlist<MetaRequest*> requests;
  // 收到 unsafe 回复后额外挂链，重连时据此优先重放。
  xlist<MetaRequest*> unsafe_requests;
  // 按事务号排序跟踪能力和快照刷新，最小值用于通告最早未确认的刷新。
  std::set<ceph_tid_t> flushing_caps_tids;

  // 聚合同一 MDS 的能力归还，发送时移交连接，重连时可直接丢弃旧批次。
  ceph::ref_t<MClientCapRelease> release;

  // 固定目标 rank、连接和地址，等待 OPEN 回复补齐协商信息。
  MetaSession(mds_rank_t mds_num, ConnectionRef con, const entity_addrvec_t& addrs)
    : mds_num(mds_num), con(con), addrs(addrs) {
  }
  // 析构只验证清理结果，摘链工作须在释放最后一个会话引用前完成。
  ~MetaSession() {
    // 各 inode 的授权必须已从会话中移除。
    ceph_assert(caps.empty());
    // 不能遗留等待刷新或仍在刷新中的 inode。
    ceph_assert(dirty_list.empty());
    ceph_assert(flushing_caps.empty());
    // 普通请求和额外挂链的 unsafe 请求都必须已脱离此会话。
    ceph_assert(requests.empty());
    ceph_assert(unsafe_requests.empty());
  }

  // 返回原链表供调用方挂入脏 inode，授权迁移时也要更新归属。
  xlist<Inode*> &get_dirty_list() { return dirty_list; }

  const char *get_state_name() const;

  void dump(Formatter *f, bool cap_dump=false) const;

  // 将授权标识、签发和迁移序号排入批次，屏障参数使用 OSDMap 的 epoch。
  void enqueue_cap_release(inodeno_t ino, uint64_t cap_id, ceph_seq_t iseq,
      ceph_seq_t mseq, epoch_t osd_barrier);
};

// 等待期间会话可能已被移出表，局部共享引用可保留对象供醒来检查。
using MetaSessionRef = std::shared_ptr<MetaSession>;
#endif
