// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <memory>
#include <sstream>
#include <string>

#include <boost/intrusive_ptr.hpp>
#include <boost/statechart/event.hpp>

#include "osd/osd_types.h"

class MOSDPGLog;

// 本地缺少目标 PG 时，工作队列可用这份快照尝试创建，再投递原事件。
/// what we need to instantiate a pg
struct PGCreateInfo {
  // 创建目标包含分片号，供 OSD 计算本地角色并关联对应的集合。
  spg_t pgid;
  // 创建起点取该版本的 OSDMap，日志应答走这条路径时传入原查询的版本。
  epoch_t epoch = 0;
  // 初始化 PG 时继承已有的区间和激活历史，供后续判断哪些副本可能持有数据。
  pg_history_t history;
  // 保留过去各区间的成员信息，使新建的本地 PG 能回查先前的参与者。
  PastIntervals past_intervals;
  // 监视器发起的创建还要核对当前主角色和池的创建状态，过时请求可直接丢弃。
  bool by_mon;
  // 复制历史和区间，使排队期间的创建资料独立于调用方传入的引用。
  PGCreateInfo(spg_t p, epoch_t e,
	       const pg_history_t& h,
	       const PastIntervals& pi,
	       bool mon)
    : pgid(p), epoch(e), history(h), past_intervals(pi), by_mon(mon) {}
};

// 把状态机事件和投递条件一起排队，PG 在实际分发前会再次检查期间是否发生过重置。
class PGPeeringEvent {
  // PG 处理前至少要推进到发送方使用的地图版本。
  epoch_t epoch_sent;
  // 记录原请求或消息要求的最低版本，防止重置前的请求借较新的应答进入本轮。
  epoch_t epoch_requested;
  // 构造时固定事件描述，状态机移走消息中的日志后仍可追溯原事件。
  std::string desc;
public:
  // 外层事件管理投递条件，内部引用保留具体事件类型以便状态机选择反应函数。
  boost::intrusive_ptr< const boost::statechart::event_base > evt;
  // 默认为真，MQuery 可传假，让经典 OSD 在没有 PG 锁时持队列排序锁答复查询。
  bool requires_pg;
  // 独占可选的创建资料，要求 PG 存在并不意味着缺失时一定能创建。
  std::unique_ptr<PGCreateInfo> create_info;
  MEMPOOL_CLASS_HELPERS();
  // 同时接收消息转换出的事件和本地回调事件，后者可将两个版本都设为当前地图版本。
  template <class T>
  PGPeeringEvent(
    epoch_t epoch_sent,
    epoch_t epoch_requested,
    const T &evt_,
    bool req = true,
    PGCreateInfo *ci = 0)
    : epoch_sent(epoch_sent),
      epoch_requested(epoch_requested),
      // 取得能跨越本次调用的事件引用，调用方可直接传入临时构造的状态机事件。
      evt(evt_.intrusive_from_this()),
      requires_pg(req),
      // 接管非空指针，事件即使在队列中被丢弃也会随之释放创建资料。
      create_info(ci) {
    std::stringstream out;
    out << "epoch_sent: " << epoch_sent
	<< " epoch_requested: " << epoch_requested << " ";
    evt_.print(&out);
    if (create_info) {
      out << " +create_info";
    }
    desc = out.str();
  }
  // 队列用发送版本等待地图，PG 还要将其与最近一次重置版本比较。
  epoch_t get_epoch_sent() const {
    return epoch_sent;
  }
  // PG 对两个版本分别检查，任一个严格早于最近一次重置就丢弃事件。
  epoch_t get_epoch_requested() const {
    return epoch_requested;
  }
  // 借出内部事件给 process_event 分发，引用的有效期依赖内部事件的持有者。
  const boost::statechart::event_base &get_event() const {
    return *evt;
  }
  // PeeringState 在分发前把这份描述复制到状态机的最近事件记录中。
  const std::string& get_desc() const {
    return desc;
  }
};
// 排队和分发路径可共同持有同一事件，最后一份引用释放时销毁外层对象。
typedef std::shared_ptr<PGPeeringEvent> PGPeeringEventRef;
// 申请恢复资源时，分别把获批和被抢占事件的所有权交给回调路径。
typedef std::unique_ptr<PGPeeringEvent> PGPeeringEventURef;

// 同一类信息消息在副本上可更新主端信息，在主端 Active 状态可确认副本已提交激活。
struct MInfoRec : boost::statechart::event< MInfoRec > {
  // 主端按发送分片去重，只有参与本轮激活的成员才计入已确认集合。
  pg_shard_t from;
  // 对端的 PG 信息快照，Stray 可据其中的 last_update 回退本地分歧日志。
  pg_info_t info;
  // 保留信息消息携带的地图版本，投递前的过期判断使用外层事件的两个版本。
  epoch_t msg_epoch;
  // 主端可随信息下发读租约，Stray 收到时一并处理。
  std::optional<pg_lease_t> lease;
  // 副本可捎带租约确认，主端在对激活确认去重之前先处理它。
  std::optional<pg_lease_ack_t> lease_ack;
  // 分别复制两个可选载荷，未携带租约信息的消息也能传递 PG 进度。
  MInfoRec(pg_shard_t from, const pg_info_t &info, epoch_t msg_epoch,
	   std::optional<pg_lease_t> l = {},
	   std::optional<pg_lease_ack_t> la = {})
    : from(from), info(info), msg_epoch(msg_epoch),
      lease(l), lease_ack(la) {}
  void print(std::ostream *out) const {
    *out << "MInfoRec from " << from << " info: " << info;
    if (lease) {
      *out << " " << *lease;
    }
    if (lease_ack) {
      *out << " " << *lease_ack;
    }
  }
};

// GetLog 用日志应答合并所选来源的历史，GetMissing 则用它校正各副本的缺失集合。
struct MLogRec : boost::statechart::event< MLogRec > {
  // GetLog 只接受当前选定的 auth_log_shard，其他来源不能触发 GotLog。
  pg_shard_t from;
  // GetLog 可再持有这份消息，等 GotLog 处理时才移走日志和缺失集合。
  boost::intrusive_ptr<MOSDPGLog> msg;
  // 调用者传入仍有效的日志消息，由事件取得自己的引用。
  MLogRec(pg_shard_t from, MOSDPGLog *msg);
  void print(std::ostream *out) const;
};

// 副本向主端通报自身历史，GetInfo 据此重新检查仍需探查的分片。
struct MNotifyRec : boost::statechart::event< MNotifyRec > {
  // 通知投递到的 PG 及目标分片。
  spg_t pgid;
  // 发送分片用于匹配主端尚在等待的信息请求。
  pg_shard_t from;
  // 通知中保留对端进度和历史，主端可据此调整探查范围。
  pg_notify_t notify;
  // GetInfo 将对端支持的特性位纳入共同可用特性的计算。
  uint64_t features;
  // 将消息内容与接收路径取得的特性位一起保存，供异步处理。
  MNotifyRec(spg_t p, pg_shard_t from, const pg_notify_t &notify, uint64_t f)
    : pgid(p), from(from), notify(notify), features(f) {}
  void print(std::ostream *out) const {
    *out << "MNotifyRec " << pgid << " from " << from << " notify: " << notify
	 << " features: 0x" << std::hex << features << std::dec;
  }
};

// 本地有 PG 时由状态机回答，缺少 PG 时经典 OSD 也可直接构造答复。
struct MQuery : boost::statechart::event< MQuery > {
  // 即使没有本地 PG 实例，仍可由目标标识确定查询的是哪个分片。
  spg_t pgid;
  // 请求方的 OSD 和分片决定应答去向。
  pg_shard_t from;
  // fulfill_query 先吸收请求携带的历史，再按 INFO 或日志查询组织应答。
  pg_query_t query;
  // 应答回带查询时的版本，便于请求方识别跨越重置的迟到回复。
  epoch_t query_epoch;
  // 一并保存请求内容与原查询版本，避免用答复时的地图版本覆盖请求起点。
  MQuery(spg_t p, pg_shard_t from, const pg_query_t &query, epoch_t query_epoch)
    : pgid(p), from(from), query(query), query_epoch(query_epoch) {}
  void print(std::ostream *out) const {
    *out << "MQuery " << pgid << " from " << from
	 << " query_epoch " << query_epoch
	 << " query: " << query;
  }
};

// 同一消息向主端报告已落盘进度，向副本下达日志裁剪指令。
struct MTrim : boost::statechart::event<MTrim> {
  // 消息的地图版本也填入外层事件的两个版本字段。
  epoch_t epoch;
  // 主端用发送 OSD 和分片号定位要更新的对端进度。
  int from;
  // 取自消息所带的分片化 PG 标识，参与构造进度表的键。
  shard_id_t shard;
  // 这是日志版本，主端用它重算各端最小落盘进度，副本用它指定裁剪边界。
  eversion_t trim_to;
  // 保留来源和版本，由接收端当前角色决定该版本的用途。
  MTrim(epoch_t epoch, int from, shard_id_t shard, eversion_t trim_to)
    : epoch(epoch), from(from), shard(shard), trim_to(trim_to) {}
  void print(std::ostream *out) const {
    *out << "MTrim epoch " << epoch << " from " << from << " shard " << shard
	 << " trim_to " << trim_to;
  }
};

// 独立下发读租约，副本处理后向当前主端发送确认。
struct MLease : boost::statechart::event<MLease> {
  // 标记下发时的地图版本，副本回信时另取本地当前版本。
  epoch_t epoch;
  // 记录消息来源，ReplicaActive 回信时从当前映射确定主端。
  int from;
  // 携带主端给出的可读时间约束，供副本更新本地租约。
  pg_lease_t lease;
  // 按值保存租约，使其在消息接收结束后仍能交给 proc_lease。
  MLease(epoch_t epoch, int from, pg_lease_t l)
    : epoch(epoch), from(from), lease(l) {}
  void print(std::ostream *out) const {
    *out << "MLease epoch " << epoch << " from osd." << from << " " << lease;
  }
};

// 主端可通过独立确认消息或 MInfoRec 中捎带的确认更新租约进度。
struct MLeaseAck : boost::statechart::event<MLeaseAck> {
  // 确认消息使用的地图版本，随外层事件参加过期检查。
  epoch_t epoch;
  // proc_lease_ack 按确认方的 OSD 编号归属此次回报。
  int from;
  // 副本回报的租约时间上界，供主端跟踪副本可能继续读取的期限。
  pg_lease_ack_t lease_ack;
  // 将确认内容和确认方绑定，主端分发时无需再访问原连接。
  MLeaseAck(epoch_t epoch, int from, pg_lease_ack_t l)
    : epoch(epoch), from(from), lease_ack(l) {}
  void print(std::ostream *out) const {
    *out << "MLeaseAck epoch " << epoch << " from osd." << from
	 << " " << lease_ack;
  }
};

// 副本先检查回填所需的额外空间，空间不足时直接走拒绝路径。
struct RequestBackfillPrio : boost::statechart::event< RequestBackfillPrio > {
  // 空间检查通过后按此优先级申请远端恢复名额。
  unsigned priority;
  // 主端报告的目标字节数，接收端会按分片布局折算。
  int64_t primary_num_bytes;
  // 请求中记录的目标副本已有字节数，折算后从目标大小中扣除。
  int64_t local_num_bytes;
  // 同时传递两端的大小，让副本按预计增量核算空间。
  explicit RequestBackfillPrio(unsigned prio, int64_t pbytes, int64_t lbytes) :
    boost::statechart::event< RequestBackfillPrio >(),
    priority(prio), primary_num_bytes(pbytes), local_num_bytes(lbytes) {}
  void print(std::ostream *out) const {
    *out << "RequestBackfillPrio: priority " << priority
         << " primary bytes " << primary_num_bytes
         << " local bytes " << local_num_bytes;
  }
};

// 普通恢复直接申请副本侧名额，获批后再由回调投递 RemoteRecoveryReserved。
struct RequestRecoveryPrio : boost::statechart::event< RequestRecoveryPrio > {
  // 零值兼容未提供优先级的旧主端，副本改用本地计算的恢复优先级。
  unsigned priority;
  // 保留请求原值，等副本处理时再决定是否回退到本地优先级。
  explicit RequestRecoveryPrio(unsigned prio) :
    boost::statechart::event< RequestRecoveryPrio >(),
    priority(prio) {}
  void print(std::ostream *out) const {
    *out << "RequestRecoveryPrio: priority " << priority;
  }
};

// 目标池副本把源端待迁入的数据计为新增占用，空间不足时拒绝预留。
struct RemotePoolMigrationRequest : boost::statechart::event<RemotePoolMigrationRequest> {
  // 通过容量检查后申请迁移名额所用的排队优先级。
  unsigned priority;
  // 待迁入的源端字节数，折算后叠加到目标分片现有大小上。
  int64_t source_num_bytes;
  // 源端对象数参与按分片布局估算实际占用。
  int64_t source_num_objects;
  // 保留同一请求的两项规模估计，供副本按迁移方式核算空间。
  explicit RemotePoolMigrationRequest(unsigned prio, int64_t sbytes, int64_t sobjs) :
    boost::statechart::event< RemotePoolMigrationRequest >(),
    priority(prio), source_num_bytes(sbytes),
    source_num_objects(sobjs) {}
  void print(std::ostream *out) const {
    *out << "RemotePoolMigrationRequest: priority " << priority
         << " source bytes " << source_num_bytes
         << " source objects " << source_num_objects;
  }
};

// 目标 PG 在 Clean 状态收到启动事件后，保存规模估计并进入远端预留流程。
struct StartTargetPoolMigration : boost::statechart::event<StartTargetPoolMigration> {
  // 目标主端为后续分片预留和重试保存的源端字节数。
  int64_t source_num_bytes;
  // 与字节数配套的对象数，重试时也随启动事件重新传递。
  int64_t source_num_objects;
  // 启动事件只传迁入规模，实际申请名额还要等待状态机推进。
  explicit StartTargetPoolMigration(int64_t sbytes, int64_t sobjs) :
    boost::statechart::event< StartTargetPoolMigration >(),
    source_num_bytes(sbytes),
    source_num_objects(sobjs) {}
  void print(std::ostream *out) const {
    *out << "StartTargetPoolMigration:"
         << " source bytes " << source_num_bytes
         << " source objects " << source_num_objects;
  }
};

// 无额外载荷的信号靠事件类型区分，排队所需的地图版本由外层事件携带。
#define TrivialEvent(T) struct T : boost::statechart::event< T > { \
    T() : boost::statechart::event< T >() {}			   \
    void print(std::ostream *out) const {			   \
      *out << #T;						   \
    }								   \
  };

// 让 PG 经队列推进地图，无需附带对端消息。
TrivialEvent(NullEvt)
// 已完成 peering 的主端收到创建事件时可向监视器补发创建确认。
TrivialEvent(PgCreateEvt)
// 推进回填名额申请，主端还要继续检查其余目标。
TrivialEvent(RemoteBackfillReserved)
// 表示回填空间不足，旧协议还复用该信号表示取消或撤销。
TrivialEvent(RemoteReservationRejectedTooFull)
// 区分已授予后因空间不足撤销和申请时即被拒绝两种情况。
TrivialEvent(RemoteReservationRevokedTooFull)
// 回填名额被撤销，若仍需回填则重新申请，已完成时可忽略迟到的撤销。
TrivialEvent(RemoteReservationRevoked)
// 主端发送 RELEASE，让副本取消等待或释放回填名额。
TrivialEvent(RemoteReservationCanceled)
// 恢复名额获批后，接收方可推进当前预留步骤。
TrivialEvent(RemoteRecoveryReserved)
// 恢复协议的 RELEASE 也产生该事件，副本据此退出本轮恢复。
TrivialEvent(RecoveryDone)
// 推进目标池逐个申请迁移名额的过程，首轮也由状态机自行投递。
TrivialEvent(RemotePoolMigrationReserved)
// 容量检查未通过，目标主端需处理迁移预留失败。
TrivialEvent(RemotePoolMigrationRejectedTooFull)
// 目标主端主动释放迁移预留，副本取消相应申请。
TrivialEvent(RemotePoolMigrationReservationCanceled)
// 已授予的迁移名额因空间不足被收回。
TrivialEvent(RemotePoolMigrationRevokedTooFull)
// 普通迁移撤销单独通知，以便与空间不足的重试路径区分。
TrivialEvent(RemotePoolMigrationRevoked)

// 仅仍在恢复时才取消本轮预留并安排 DoRecovery，已结束时忽略迟到的推迟事件。
struct DeferRecovery : boost::statechart::event<DeferRecovery> {
  // 再次投递前等待的秒数，零表示无需额外等待。
  float delay;
  // 保存退避时长，由 Recovering 退出当前工作前安排定时回调。
  explicit DeferRecovery(float delay) : delay(delay) {}
  void print(std::ostream *out) const {
    *out << "DeferRecovery: delay " << delay;
  }
};

// 若回填完成通知已先到达，Backfilling 会跳过挂起和重试。
struct DeferBackfill : boost::statechart::event<DeferBackfill> {
  // 重新发出 RequestBackfill 前的延迟秒数。
  float delay;
  // 只传递等待时长，是否仍需回填要在消费事件时复查。
  explicit DeferBackfill(float delay) : delay(delay) {}
  void print(std::ostream *out) const {
    *out << "DeferBackfill: delay " << delay;
  }
};

// 源端先暂停迁移，若在途工作排空后会安排恢复，就不再另设定时器。
struct DeferPoolMigration : boost::statechart::event<DeferPoolMigration> {
  // 排空后恢复或定时投递 DoPoolMigration 使用的延迟秒数。
  float delay;
  // 将重试间隔交给 MigratingSource 选择实际的恢复路径。
  explicit DeferPoolMigration(float delay) : delay(delay) {}
  void print(std::ostream *out) const {
    *out << "DeferPoolMigration: delay " << delay;
  }
};

// 主端在 Active 状态续租，有其他 acting 成员时才发送租约，随后安排下一次续租。
TrivialEvent(RenewLease)
