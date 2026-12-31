// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_REPLICATEDPG_H
#define CEPH_REPLICATEDPG_H

#include <boost/tuple/tuple.hpp>
#include "include/ceph_assert.h"
#include "include/client_t.h"
#include "DynamicPerfStats.h"
#include "OSD.h"
#include "PG.h"
#include "Watch.h"
#include "TierAgentState.h"
#include "messages/MOSDOpReply.h"
#include "common/admin_finisher.h"
#include "common/Checksummer.h"
#include "common/intrusive_timer.h"
#include "common/sharedptr_registry.hpp"
#include "common/shared_cache.hpp"
#include "ReplicatedBackend.h"
#include "PGTransaction.h"
#include "cls/cas/cls_cas_ops.h"
#include "Coroutines.h"

class CopyFromCallback;
class PromoteCallback;
struct RefCountCallback;

class PrimaryLogPG;
class PGLSFilter;
class HitSet;
struct TierAgentState;
class OSDService;

// 后台回调持有 PG 引用，使消息处理返回后仍能访问该实例。
void intrusive_ptr_add_ref(PrimaryLogPG *pg);
// 最后一个持有者释放引用时才允许回收 PG。
void intrusive_ptr_release(PrimaryLogPG *pg);
// 跟踪引用时为每次获取分配配对标识。
uint64_t get_with_id(PrimaryLogPG *pg);
// 归还时按原标识注销对应引用。
void put_with_id(PrimaryLogPG *pg, uint64_t id);

#ifdef PG_DEBUG_REFS
  typedef TrackedIntPtr<PrimaryLogPG> PrimaryLogPGRef;
#else
  typedef boost::intrusive_ptr<PrimaryLogPG> PrimaryLogPGRef;
#endif

struct inconsistent_snapset_wrapper;

// 同一 PG 实例承接客户端操作、后端复制回调和纠删码分片访问。
class PrimaryLogPG : public PG,
		     public PGBackend::Listener,
		     public ECListener {
  friend class OSD;
  friend class Watch;
  friend class PrimaryLogScrub;

public:
  MEMPOOL_CLASS_HELPERS();

  /*
   * state associated with a copy operation
   */
  // 一次复合请求的子操作共享对象状态和待提交事务。
  struct OpContext;
  // 复制发起者通过回调决定怎样接入最终事务。
  class CopyCallback;

  /**
   * CopyResults stores the object metadata of interest to a copy initiator.
   */
  // 分段读取积累的元数据随完成回调交还，目标写入可能尚未完成。
  struct CopyResults {
    // 保留源修改时间，避免把复制结束时间当成用户修改时间。
    ceph::real_time mtime; ///< the copy source's mtime
    // 源对象逻辑字节数与本轮收到的数据长度分别记录。
    uint64_t object_size; ///< the copied object's size
    // 临时对象已开始写入时，失败路径也要安排删除。
    bool started_temp_obj; ///< true if the callback needs to delete temp object
    // 后续分段及最终改名必须引用同一个临时对象。
    hobject_t temp_oid;    ///< temp object (if any)

    /**
     * Function to fill in transaction; if non-empty the callback
     * must execute it before any other accesses to the object
     * (in order to complete the copy).
     */
    // 单段复制直接写目标，多段复制写完临时对象再改名，最后一并写入属性。
    std::function<void(PGTransaction *)> fill_in_final_tx;

    // 已知版本用于后续分段的版本断言，防止拼接不同版本。
    version_t user_version; ///< The copy source's user version
    // 取消方决定原请求是否交回队列，完成方据此收尾。
    bool should_requeue;  ///< op should be requeued on cancel
    // 过滤已删除的快照，跨池迁移时查源池的删除队列。
    std::vector<snapid_t> snaps;  ///< src's snaps (if clone)
    // 复制头对象时保留源快照序列以判断克隆边界。
    snapid_t snap_seq;       ///< src's snap_seq (if head)
    // 镜像头对象时由额外的列快照请求填充。
    librados::snap_set_t snapset; ///< src snapset (if head)
    // 区分需要重建快照关系的复制和普通数据复制。
    bool mirror_snapset;
    // 即使用户数据为空也要单独判断有无对象映射。
    bool has_omap;
    // 摘要是否有效由源端标志决定，不能靠数值猜测。
    uint32_t flags;    // object_copy_data_t::FLAG_*
    // 源摘要有效而本地计算不一致时，复制以输入输出错误结束。
    uint32_t source_data_digest, source_omap_digest;
    // 目标按接收顺序累计两类摘要，跨分段保留计算结果。
    uint32_t data_digest, omap_digest;
    // 目标把这些历史请求号和用户版本附到日志，使迁移前的重试仍可识别。
    mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > reqids; // [(reqid, user_version)]
    // 键是上方请求向量的下标，随请求一起转移对应返回码。
    mempool::osd_pglog::map<uint32_t, int> reqid_return_codes; // std::map reqids by index to error code
    // 接收后为属性名补上内部下划线前缀，留待最终事务写入。
    std::map<std::string, ceph::buffer::list, std::less<>> attrs; // xattrs
    // 截断序号用于区分新旧截断操作。
    uint64_t truncate_seq;
    // 同一截断序号对应的目标大小以字节计。
    uint64_t truncate_size;
    // 源端删除占位需要保留删除语义，不能当作普通空对象。
    bool whiteout; ///< Source object is whiteout
    // 目标已裁掉克隆的全部快照时跳过本次克隆写入。
    bool clone_trimmed_on_target; ///< All clone snaps trimmed on target; skip the copy-from write
    // 用注册标识和客户端身份共同区分随对象转移的观察者。
    std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> watchers;

    // 只有源端提供数据摘要才有可比较的基准。
    bool is_data_digest() {
      return flags & object_copy_data_t::FLAG_DATA_DIGEST;
    }
    // 对象映射摘要可独立于数据摘要存在。
    bool is_omap_digest() {
      return flags & object_copy_data_t::FLAG_OMAP_DIGEST;
    }
    // 尚未读取源对象时没有临时对象，也没有可用摘要。
    CopyResults()
      : object_size(0), started_temp_obj(false),
	user_version(0),
	should_requeue(false), mirror_snapset(false),
	has_omap(false),
	flags(0),
	// 全一位模式初始化摘要，是否校验仍取决于标志位。
	source_data_digest(-1), source_omap_digest(-1),
	data_digest(-1), omap_digest(-1),
	truncate_seq(0), truncate_size(0),
        whiteout(false), clone_trimmed_on_target(false), watchers()
    {}
  };

  struct CopyOp;
  // 在途表和异步完成路径可共同持有同一复制状态。
  typedef std::shared_ptr<CopyOp> CopyOpRef;

  // 每轮从源游标继续读取，目标写入进度由另一个游标记录。
  struct CopyOp {
    // 完成或取消时通知原复制发起者。
    CopyCallback *cb;
    // 保持目标对象上下文存活，复制期间可阻塞冲突访问。
    ObjectContextRef obc;
    // 源标识包含所读快照，不能用目标对象名替代。
    hobject_t src;
    // 由源定位信息选定发往哪个池和命名空间。
    object_locator_t oloc;
    // 复制选项在发起源读时转换成请求标志。
    unsigned flags;
    // 首轮镜像头对象时并行查询快照集合。
    bool mirror_snapset;

    // 各轮共享结果，最后一次回调仍可使用首轮元数据。
    CopyResults results;

    // 记录当前源读的事务号，取消时交给 Objecter。
    ceph_tid_t objecter_tid;
    // 独立记录列快照请求，取消时两笔请求都要检查。
    ceph_tid_t objecter_tid2;

    // 源端返回的下一段起点同时描述属性、数据和映射的完成状态。
    object_copy_cursor_t cursor;
    // 暂存当前复制读取的扩展属性。
    std::map<std::string,ceph::buffer::list,std::less<>> attrs;
    // 非末段无法对齐的尾部会被裁掉并回退源游标，下一轮重新读取。
    ceph::buffer::list data;
    // 对象映射头与键值批次分开写入。
    ceph::buffer::list omap_header;
    // 保存本批编码后的映射条目。
    ceph::buffer::list omap_data;
    // 区分子操作的返回值和整组异步请求的完成状态。
    int rval;

    // 标明已纳入目标事务的范围，不能直接用源读进度代替。
    object_copy_cursor_t temp_cursor;

    /*
     * For CopyOp the process is:
     * step1: read the data(attr/omap/data) from the source object
     * step2: handle those data(w/ those data create a new object)
     * src_obj_fadvise_flags used in step1;
     * dest_obj_fadvise_flags used in step2
     */
    // 源读使用调用者指定的缓存访问提示。
    unsigned src_obj_fadvise_flags;
    // 目标写可独立选择缓存策略。
    unsigned dest_obj_fadvise_flags;

    // 按原对象内的字节偏移关联各分块的子复制。
    std::map<uint64_t, CopyOpRef> chunk_cops;
    // 每完成一个分块就减一，归零才汇总本批结果。
    int num_chunk;
    // 记住任一分块失败，避免其余成功回调掩盖错误。
    bool failed;
    // 本批首块在原对象中的起始字节位置。
    uint64_t start_offset = 0;
    // 记录末块的起点，下一批从更大的键继续。
    uint64_t last_offset = 0;
    // 子复制保存读操作本体，完成时从其输出取回块数据。
    std::vector<OSDOp> chunk_ops;

    // 绑定源、目标和完成方，尚未发起的请求号均为零。
    CopyOp(CopyCallback *cb_, ObjectContextRef _obc, hobject_t s,
	   object_locator_t l,
           version_t v,
	   unsigned f,
	   bool ms,
	   unsigned src_obj_fadvise_flags,
	   unsigned dest_obj_fadvise_flags)
      : cb(cb_), obc(_obc), src(s), oloc(l), flags(f),
	mirror_snapset(ms),
	objecter_tid(0),
	objecter_tid2(0),
	rval(-1),
	src_obj_fadvise_flags(src_obj_fadvise_flags),
	dest_obj_fadvise_flags(dest_obj_fadvise_flags),
	num_chunk(0),
	failed(false)
    {
      // 调用者未指定版本时由首轮读取确定后续断言值。
      results.user_version = v;
      // 将镜像选择一并交给最终写入方。
      results.mirror_snapset = mirror_snapset;
    }
  };

  /**
   * The CopyCallback class defines an interface for completions to the
   * copy_start code. Users of the copy infrastructure must implement
   * one and give an instance of the class to start_copy.
   *
   * The implementer is responsible for making sure that the CopyCallback
   * can associate itself with the correct copy operation.
   */
  // 普通分段路径把状态码和指向复制状态内嵌结果的指针一同交给回调。
  typedef boost::tuple<int, CopyResults*> CopyCallbackResults;

  friend class CopyFromCallback;
  friend struct CopyFromFinisher;
  friend class PromoteCallback;
  friend struct PromoteFinisher;
  friend struct C_gather;
  
  // 代理读保留原请求，远端完成后仍能填充原子操作结果。
  struct ProxyReadOp {
    // 持有客户端消息以维持子操作引用有效。
    OpRequestRef op;
    // 按被代理对象查找等待和取消状态。
    hobject_t soid;
    // 用远端请求号匹配此次转发。
    ceph_tid_t objecter_tid;
    // 直接引用原操作数组，使返回数据能随原回复发送。
    std::vector<OSDOp> &ops;
    // 代理读回复应携带实际读到的用户版本。
    version_t user_version;
    // 回复数据起始偏移按字节传递。
    int data_offset;
    // 取消后迟到的完成不能再次正常应答。
    bool canceled;              ///< true if canceled

    // 创建代理状态时远端请求尚未分配事务号。
    ProxyReadOp(OpRequestRef _op, hobject_t oid, std::vector<OSDOp>& _ops)
      : op(_op), soid(oid),
        objecter_tid(0), ops(_ops),
	user_version(0), data_offset(0),
	canceled(false) { }
  };
  // 转发登记和回调共享代理读的生命周期。
  typedef std::shared_ptr<ProxyReadOp> ProxyReadOpRef;

  // 代理写保留客户端身份和返回状态，便于跨池重试。
  struct ProxyWriteOp {
    // 转发时建立不绑定本地对象的上下文，代理完成后销毁。
    OpContext *ctx;
    // 保留原请求供回复或重新排队。
    OpRequestRef op;
    // 用目标对象标识关联同对象上的代理操作。
    hobject_t soid;
    // 取消远端写时使用本次转发的事务号。
    ceph_tid_t objecter_tid;
    // 子操作借用原消息内存，不能早于代理完成释放消息。
    std::vector<OSDOp> &ops;
    // 保存远端写返回给客户端的对象版本。
    version_t user_version;
    // 区分已经应答和仍需发送回复的写。
    bool sent_reply;
    // 传递写入的修改时间，避免转发改变时间语义。
    utime_t mtime;
    // 取消和正常完成共用状态以辨认失效回调。
    bool canceled;
    // 重试仍使用原请求号，不能用本轮转发事务号去重。
    osd_reqid_t reqid;

    // 开始转发前尚未绑定本地上下文或发送回复。
    ProxyWriteOp(OpRequestRef _op, hobject_t oid, std::vector<OSDOp>& _ops, osd_reqid_t _reqid)
      : ctx(NULL), op(_op), soid(oid),
        objecter_tid(0), ops(_ops),
	user_version(0), sent_reply(false),
	canceled(false),
        reqid(_reqid) { }
  };
  // 代理写可能在原处理栈退出后才收到远端结果。
  typedef std::shared_ptr<ProxyWriteOp> ProxyWriteOpRef;

  // 同一对象的兼容刷回请求共用一次向底层池的复制。
  struct FlushOp {
    // 持有待清除脏标记的缓存对象。
    ObjectContextRef obc;       ///< obc we are flushing
    // 后台主动刷回时可以没有客户端请求。
    OpRequestRef op;            ///< initiating op
    // 记录搭乘此次刷回的请求，结束时一并处理。
    std::list<OpRequestRef> dup_ops; ///< bandwagon jumpers
    // 清脏前重查用户版本，防止把并发新写也标为干净。
    version_t flushed_version;  ///< user version we are flushing
    // 底层复制的事务号用于中途撤销。
    ceph_tid_t objecter_tid;    ///< copy-from request tid
    // 先保留远端结果，再判断能否更新本地对象。
    int rval;                   ///< copy-from result
    // 阻塞模式在刷回期间拦住对象更新。
    bool blocking;              ///< whether we are blocking updates
    // 删除占位刷回时需删除底层对象。
    bool removal;               ///< we are removing the backend object
    // 完成或取消路径必须消费可选的收尾动作。
    std::optional<std::function<void()>> on_flush; ///< callback, may be null
    // for chunked object
    // 为分块刷回预留按位置保存结果的空间。
    std::map<uint64_t, int> io_results;
    // 取消时可逐块找到仍在途的请求号。
    std::map<uint64_t, ceph_tid_t> io_tids;
    // 预留分块数量字段，构造时尚未登记任何块。
    uint64_t chunks;

    // 初始没有在途块，也未阻塞对象。
    FlushOp()
      : flushed_version(0), objecter_tid(0), rval(0),
	blocking(false), removal(false), chunks(0) {}
    // 析构时仍有回调意味着收尾路径遗漏了交接。
    ~FlushOp() { ceph_assert(!on_flush); }
  };
  // 在途表和刷回完成方共享这份版本检查依据。
  typedef std::shared_ptr<FlushOp> FlushOpRef;

  // 对象类并发发出的子请求汇合后才能继续原操作。
  struct CLSGatherOp {
    // 回到发起对象类调用的上下文。
    OpContext *ctx = nullptr;
    // 等待子请求时保持目标对象存活。
    ObjectContextRef obc;
    // 取消时可找回需要重排的原请求。
    OpRequestRef op;
    // 每个远端请求都要能独立取消。
    std::vector<ceph_tid_t> objecter_tids;
    // 汇合结果供对象类调用的完成路径使用。
    int rval = 0;

    // 从活跃调用保存恢复执行所需的三个引用。
    CLSGatherOp(OpContext *ctx_, ObjectContextRef obc_, OpRequestRef op_)
      : ctx(ctx_), obc(obc_), op(op_)  {}
    // 允许在按对象登记时先构造空记录。
    CLSGatherOp() {}
    ~CLSGatherOp() {}
  };

  friend struct RefCountCallback;
  // 清单引用更新可拆成多个块操作，按偏移汇总后再决定是否发布。
  struct ManifestOp {
    // 引用计数变更完成后由发起方继续处理。
    RefCountCallback *cb = nullptr;
    // 保存单笔远端操作的取消标识。
    ceph_tid_t objecter_tid = 0;
    // 失败时通过原请求返回引用更新错误。
    OpRequestRef op;
    // 按偏移记录结果，失败也可登记在零位置供汇总检查。
    std::map<uint64_t, int> results;
    // 按同一偏移跟踪子请求以支持逐笔取消。
    std::map<uint64_t, ceph_tid_t> tids; 
    // 从块对象反查其对应的逻辑字节偏移和长度。
    std::map<hobject_t, std::pair<uint64_t, uint64_t>> chunks;
    // 结果数达到预期块数才进入完成判断。
    uint64_t num_chunks = 0;
    // 引用操作未完成时单独保留候选清单。
    object_manifest_t new_manifest;
    // 保持清单所属对象的上下文有效。
    ObjectContextRef obc;
    

    // 创建时绑定对象和引用变更的完成方。
    ManifestOp(ObjectContextRef obc, RefCountCallback* cb)
      : cb(cb), obc(obc) {}
    // 禁止隐式产生没有对象归属的清单操作。
    ManifestOp() = delete;
  };
  // 多笔异步引用更新共享同一汇总记录。
  typedef std::shared_ptr<ManifestOp> ManifestOpRef;
  // 用清单所属对象查回当前在途操作。
  std::map<hobject_t, ManifestOpRef> manifest_ops;

  // PG 持有具体后端，复制池和纠删码池通过同一接口提交。
  boost::scoped_ptr<PGBackend> pgbackend;
  // 返回借用指针，后端生命周期由本 PG 管理。
  PGBackend *get_pgbackend() override {
    return pgbackend.get();
  }

  // 只读调用方仅查询后端状态。
  const PGBackend *get_pgbackend() const override {
    return pgbackend.get();
  }

  /// Listener methods
  // 临时对象开始使用时登记，便于区间切换时清理。
  void add_temp_obj(const hobject_t &oid) override { get_pgbackend()->add_temp_obj(oid); }
  // 临时对象已被事务消耗时撤销跟踪。
  void clear_temp_obj(const hobject_t &oid) override { get_pgbackend()->clear_temp_obj(oid); }
  DoutPrefixProvider *get_dpp() override {
    return this;
  }

  // 本地恢复把缺失状态及对象元数据更新接入恢复事务。
  void on_local_recover(
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info,
    ObjectContextRef obc,
    bool is_delete,
    ObjectStore::Transaction *t
    ) override;
  // 对端恢复完成时按实际恢复版本更新该分片的缺失记录。
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info
    ) override {
    recovery_state.on_peer_recover(peer, oid, recovery_info.version);
  }
  // 发起恢复前先让恢复状态机登记目标分片和对象。
  void begin_peer_recover(
    pg_shard_t peer,
    const hobject_t oid) override {
    recovery_state.begin_peer_recover(peer, oid);
  }
  // 对象完成全局恢复后结算统计并处理等待者。
  void on_global_recover(
    const hobject_t &oid,
    const object_stat_sum_t &stat_diff,
    bool is_delete) override;
  // 拉取失败时结合来源集合与版本修正可恢复位置。
  void on_failed_pull(
    const std::set<pg_shard_t> &from,
    const hobject_t &soid,
    const eversion_t &version) override;
  // 撤销此对象的拉取跟踪，允许后续重新调度。
  void cancel_pull(const hobject_t &soid) override;
  // 后端按对象上报本次变更的统计增量。
  void apply_stats(
    const hobject_t &soid,
    const object_stat_sum_t &delta_stats) override;

  // 按版本强制标记本地缺失，返回真表示已找不到可用恢复来源。
  bool primary_error(const hobject_t& soid, eversion_t v);

  // 按缺失记录的删除版本清理本地对象，完成后通知调用者。
  void remove_missing_object(const hobject_t &oid,
			     eversion_t v,
			     Context *on_complete) override;

  // 后端回到 PG 内更新共享状态前取得 PG 锁。
  void pg_lock() override {
    lock();
  }
  // 离开受保护的 PG 操作区间时释放同一把锁。
  void pg_unlock() override {
    unlock();
  }
  // 异步工作跨越调用栈时显式延长 PG 生命周期。
  void pg_add_ref() override {
    intrusive_ptr_add_ref(this);
  }
  // 后端不再使用 PG 时归还先前持有的引用。
  void pg_dec_ref() override {
    intrusive_ptr_release(this);
  }

  // 异步完成时先取得 PG 锁再核对代次，同步完成直接调用原回调。
  template<class T> class BlessedGenContext;
  // 无锁包装器在异步完成时检查代次，自身不取得 PG 锁。
  template<class T> class UnlockedBlessedGenContext;
  // 普通整数结果回调也需隔离旧区间的完成事件。
  class BlessedContext;
  // 普通异步回调加锁后丢弃重置前的工作，同步完成则直接转交结果。
  Context *bless_context(Context *c) override;

  // 保留线程池句柄供通过重置检查的工作使用。
  GenContext<ThreadPool::TPHandle&> *bless_gencontext(
    GenContext<ThreadPool::TPHandle&> *c) override;
  // 调用方自行安排同步时选用不额外加锁的包装。
  GenContext<ThreadPool::TPHandle&> *bless_unlocked_gencontext(
    GenContext<ThreadPool::TPHandle&> *c) override;

  // 使用本 PG 当前地图代次向目标 OSD 发送集群消息。
  void send_message(int to_osd, Message *m) override {
    osd->send_message_osd_cluster(to_osd, m, get_osdmap_epoch());
  }
  // 把事务移交本集合的存储队列，入队不代表已提交。
  void queue_transaction(ObjectStore::Transaction&& t,
			 OpRequestRef op) override {
    osd->store->queue_transaction(ch, std::move(t), op);
  }
  // 同批事务共用集合句柄和原请求的跟踪信息。
  void queue_transactions(std::vector<ObjectStore::Transaction>& tls,
			  OpRequestRef op) override {
    osd->store->queue_transactions(ch, tls, op, NULL);
  }
  // 以当前区间起点区分成员关系变化前后的工作。
  epoch_t get_interval_start_epoch() const override {
    return info.history.same_interval_since;
  }
  // 后端用最近一次重新对等的代次识别旧回调。
  epoch_t get_last_peering_reset_epoch() const override {
    return get_last_peering_reset();
  }
  // 恢复发送范围还包含正在回填的目标。
  const std::set<pg_shard_t> &get_acting_recovery_backfill_shards() const override {
    return get_acting_recovery_backfill();
  }
  // 纠删码后端可直接按分片编号选择参与者。
  const shard_id_set &get_acting_recovery_backfill_shard_id_set() const override {
    return PG::get_acting_recovery_backfill_shard_id_set();
  }
  // 只取当前实际服务的分片集合。
  const std::set<pg_shard_t> &get_acting_shards() const override {
    return recovery_state.get_actingset();
  }
  // 单独返回需要按回填进度判断的目标。
  const std::set<pg_shard_t> &get_backfill_shards() const override {
    return get_backfill_targets();
  }

  std::ostream& gen_dbg_prefix(std::ostream& out) const override {
    return gen_prefix(out);
  }

  // 从缺失对象反查可能提供数据的分片。
  const HobjToShardSetMapping& get_missing_loc_shards() const override
  {
    return recovery_state.get_missing_loc().get_missing_locs();
  }
  // 从对端角度查询每个分片还缺哪些对象。
  const std::map<pg_shard_t, pg_missing_t> &get_shard_missing() const override {
    return recovery_state.get_peer_missing();
  }
  // 此接口要求指定分片已经建立缺失记录。
  const pg_missing_const_i &get_shard_missing(pg_shard_t peer) const override {
    auto m = maybe_get_shard_missing(peer);
    // 查不到记录属于调用前提被破坏，不能按没有缺失处理。
    ceph_assert(m);
    return *m;
  }
  // 对端信息按分片索引，主分片另有本地信息。
  const std::map<pg_shard_t, pg_info_t> &get_shard_info() const override {
    return recovery_state.get_peer_info();
  }
  // 统一提供指定分片的进度信息。
  const pg_info_t &get_shard_info(pg_shard_t peer) const override {
    // 查询主分片时直接使用自身信息。
    if (peer == primary_shard()) {
      return get_info();
    } else {
      // 其他分片必须已经在对等过程中登记。
      std::map<pg_shard_t, pg_info_t>::const_iterator i =
        get_shard_info().find(peer);
      // 返回引用前确认对应记录存在。
      ceph_assert(i != get_shard_info().end());
      return i->second;
    }
  }
  // 本地缺失追踪器由本分片的 PG 日志维护。
  const pg_missing_tracker_t &get_local_missing() const override {
    return recovery_state.get_pg_log().get_missing();
  }
  // 后端借用恢复状态机持有的日志视图。
  const PGLog &get_log() const override {
    return recovery_state.get_pg_log();
  }
  // 将下一条本地事件交给恢复状态机维护缺失进度。
  void add_local_next_event(const pg_log_entry_t& e) override {
    recovery_state.add_local_next_event(e);
  }
  // 后端按本 PG 当前角色决定是否承担主分片职责。
  bool pgb_is_primary() const override {
    return is_primary();
  }
  // 借用此 PG 正在使用的地图，避免混用其他代次。
  const OSDMapRef& pgb_get_osdmap() const override final {
    return get_osdmap();
  }
  // 生成后端消息时可单独读取地图代次。
  epoch_t pgb_get_osdmap_epoch() const override final {
    return get_osdmap_epoch();
  }
  // 提供本地 PG 版本和完整性进度。
  const pg_info_t &get_info() const override {
    return info;
  }
  // 后端按本池参数选择存储行为。
  const pg_pool_t &get_pool() const override {
    return pool.info;
  }
  // 返回 PG 已确认提交的版本边界，用于限制日志裁剪。
  eversion_t get_pg_committed_to() const override {
    return recovery_state.get_pg_committed_to();
  }

  // 恢复方已有属性时允许据此建立对象上下文。
  ObjectContextRef get_obc(
    const hobject_t &hoid,
    const std::map<std::string, ceph::buffer::list, std::less<>> &attrs) override {
    return get_object_context(hoid, true, &attrs);
  }

  // 后端尝试立即取得对象读锁，任一前提不满足都返回失败。
  bool try_lock_for_read(
    const hobject_t &hoid,
    ObcLockManager &manager) override {
    // 缺失对象即使仍有缓存上下文也不能作为可读数据。
    if (is_missing_object(hoid))
      return false;
    // 只查现有对象，不能为了读锁创建空对象。
    auto obc = get_object_context(hoid, false, nullptr);
    // 无可用上下文就没有可以锁定的对象状态。
    if (!obc)
      return false;
    // 成功后由传入的管理器记录锁，供调用方统一释放。
    return manager.try_get_read_lock(hoid, obc);
  }

  // 解锁还要处理被阻塞的请求，统一走 PG 的释放路径。
  void release_locks(ObcLockManager &manager) override {
    release_object_locks(manager);
  }

  void inc_osd_stat_repaired() override {
    osd->inc_osd_stat_repaired();
  }
  // 远端回填期间后端需要区分本地和全局字节变化。
  bool pg_is_remote_backfilling() override {
    return is_remote_backfilling();
  }
  // 本地增加的字节单独计入本分片。
  void pg_add_local_num_bytes(int64_t num_bytes) override {
    add_local_num_bytes(num_bytes);
  }
  // 本地移除数据时扣回对应字节。
  void pg_sub_local_num_bytes(int64_t num_bytes) override {
    sub_local_num_bytes(num_bytes);
  }
  // 把新增字节计入 PG 统计。
  void pg_add_num_bytes(int64_t num_bytes) override {
    add_num_bytes(num_bytes);
  }
  // 从 PG 统计扣除移除的字节。
  void pg_sub_num_bytes(int64_t num_bytes) override {
    sub_num_bytes(num_bytes);
  }

  // 快照到对象的索引与对象修改放进同一存储事务。
  void pgb_set_object_snap_mapping(
    const hobject_t &soid,
    const std::set<snapid_t> &snaps,
    ObjectStore::Transaction *t) override {
    return update_object_snap_mapping(t, soid, snaps);
  }
  // 移除快照关联时也要在相同事务中清除反向索引。
  void pgb_clear_object_snap_mapping(
    const hobject_t &soid,
    ObjectStore::Transaction *t) override {
    return clear_object_snap_mapping(t, soid);
  }

  // 后端将日志、裁剪边界和对象变更交给同一个事务处理。
  void log_operation(
    std::vector<pg_log_entry_t>&& logv,
    const std::optional<pg_hit_set_history_t> &hset_history,
    const eversion_t &trim_to,
    const eversion_t &roll_forward_to,
    const eversion_t &pg_committed_to,
    bool transaction_applied,
    ObjectStore::Transaction &t,
    bool async = false) override {
    // 主分片负责检查裁剪范围不越过已提交版本。
    if (is_primary()) {
      ceph_assert(trim_to <= pg_committed_to);
    }
    // 只有随事务带来新的访问历史时才替换旧记录。
    if (hset_history) {
      recovery_state.update_hset(*hset_history);
    }
    // 实际应用对象变更时才同步快照索引。
    if (transaction_applied) {
      update_snap_map(logv, t);
    }
    // 用最后一条日志的版本确定本批覆盖的预记范围。
    auto last = logv.rbegin();
    // 主分片有新日志时才从在途索引移除已接入正式日志的部分。
    if (is_primary() && last != logv.rend()) {
      // 先把预记日志的回滚边界推进到头部，再执行裁剪。
      projected_log.skip_can_rollback_to_to_head();
      projected_log.trim(cct, last->version, nullptr, nullptr, nullptr);
    }
    // 副本需处理本次复制涉及的缓存对象上下文。
    if (!is_primary()) {
      clear_repop_obc(logv, t);
    }
    // 交给恢复状态机追加正式日志，同时传递应用状态和各版本边界。
    recovery_state.append_log(
      std::move(logv), trim_to, roll_forward_to, pg_committed_to,
      t, transaction_applied, async);
  }

  // 副本按日志对象清掉整组克隆缓存，因为它们共享快照集合。
  void clear_repop_obc(
    const std::vector<pg_log_entry_t> &logv,
    ObjectStore::Transaction &t);

  // 本地应用推进可读进度，全部提交另由复制回调报告。
  void op_applied(const eversion_t &applied_version) override;

  // 按对端回填边界及恢复状态判断是否发送实际对象修改。
  bool should_send_op(
    pg_shard_t peer,
    const hobject_t &hoid) override;

  // 后端可据此识别服务分片数不足的 PG。
  bool pg_is_undersized() const override {
    return is_undersized();
  }

  // 区分普通读错和正在执行修复的场景。
  bool pg_is_repair() const override {
    return is_repair();
  }

  // 记录指定对端报告的连续完整落盘版本。
  void update_peer_last_complete_ondisk(
    pg_shard_t fromosd,
    eversion_t lcod) override {
    recovery_state.update_peer_last_complete_ondisk(fromosd, lcod);
  }

  // 本地提交回调独立推进本分片的完整落盘边界。
  void update_last_complete_ondisk(
    eversion_t lcod) override {
    recovery_state.update_last_complete_ondisk(lcod);
  }

  // 将收到的 PG 提交边界交给恢复状态机。
  void update_pct(eversion_t pct) override {
    recovery_state.update_pct(pct);
  }

  // 用接收的统计快照覆盖当前值，并同步迁移字节统计。
  void update_stats(
    const pg_stat_t &stat) override {
    recovery_state.update_stats(
      [&stat](auto &history, auto &stats) {
	// 此处直接替换整份统计，不叠加增量。
	stats = stat;
	return false;
      });
    // 替换后重新计算迁移所需的本地字节数。
    update_pool_migration_local_bytes();
  }

  // 按给定代价调度恢复工作，执行时提供线程池句柄。
  void schedule_recovery_work(
    GenContext<ThreadPool::TPHandle&> *c,
    uint64_t cost) override;

  // 后端延迟任务使用 PG 提供的定时器。
  common::intrusive_timer &get_pg_timer() override;

  // 本地身份包含 OSD 和分片号。
  pg_shard_t whoami_shard() const override {
    return pg_whoami;
  }
  // 将逻辑 PG 编号与主分片号组合为消息目标。
  spg_t primary_spg_t() const override {
    return spg_t(info.pgid.pgid, get_primary().shard);
  }
  // 获取当前主分片的完整身份。
  pg_shard_t primary_shard() const override {
    return get_primary();
  }
  // 选择对端都支持的协议特性。
  uint64_t min_peer_features() const override {
    return recovery_state.get_min_peer_features();
  }
  // 同时考虑期望和实际服务集合的共同能力。
  uint64_t min_upacting_features() const override {
    return recovery_state.get_min_upacting_features();
  }
  // 按当前服务集合取得 PG 特性向量。
  pg_feature_vec_t get_pg_acting_features() const override {
    return recovery_state.get_pg_acting_features();
  }
  // 沿用发起时的地图代次发送，供发送层核对目标。
  void send_message_osd_cluster(
    int peer, Message *m, epoch_t from_epoch) override {
    osd->send_message_osd_cluster(peer, m, from_epoch);
  }
  // 单笔恢复推送也经由批量发送路径。
  void send_message_osd_cluster(
    int osd, MOSDPGPush* msg, epoch_t from_epoch) override {
    // 保留目标编号和消息的一一对应关系。
    std::vector wrapped_msg {
      std::make_pair(osd, static_cast<Message*>(msg))
    };
    // 复用批量接口传递原始地图代次。
    send_message_osd_cluster(wrapped_msg, from_epoch);
  }
  // 把已按目标配好的消息交给 OSD 集群通信层。
  void send_message_osd_cluster(
    std::vector<std::pair<int, Message*>>& messages, epoch_t from_epoch) override {
    osd->send_message_osd_cluster(messages, from_epoch);
  }
  // 已有连接时直接移交消息引用。
  void send_message_osd_cluster(
    MessageRef m, Connection *con) override {
    osd->send_message_osd_cluster(std::move(m), con);
  }
  // 使用调用者保留的连接引用发送原始消息。
  void send_message_osd_cluster(
    Message *m, const ConnectionRef& con) override {
    osd->send_message_osd_cluster(m, con);
  }
  // 异步发起监视器命令，输出缓冲需保持到完成通知。
  void start_mon_command(
    std::vector<std::string>&& cmd, bufferlist&& inbl,
    bufferlist *outbl, std::string *outs,
    Context *onfinish) override {
    osd->monc->start_mon_command(std::move(cmd), std::move(inbl), outbl, outs, onfinish);
  }
  // 按目标和请求起始代次取得可用集群连接。
  ConnectionRef get_con_osd_cluster(int peer, epoch_t from_epoch) override;
  // 内部请求使用本 OSD 的集群通信身份。
  entity_name_t get_cluster_msgr_name() override {
    return osd->get_cluster_msgr_name();
  }

  PerfCounters *get_logger() override;
  PerfCounters &get_perf_logger() override {
    return PG::get_perf_logger();
  }

  // 复制事务从 OSD 分配标识，和客户端请求号分开。
  ceph_tid_t get_tid() override { return osd->get_tid(); }

  OstreamTemp clog_error() override { return osd->clog->error(); }
  OstreamTemp clog_warn() override { return osd->clog->warn(); }

  /**
   * a scrub-map arrived from a replica
   */
  // 主分片接收副本的校验结果以便比对。
  void do_replica_scrub_map(OpRequestRef op);

  // 暂存待断开的观察者，等操作允许产生副作用时执行。
  struct watch_disconnect_t {
    // 同一客户端可用不同注册标识观察同一对象。
    uint64_t cookie;
    // 结合客户端身份才能唯一定位注册记录。
    entity_name_t name;
    // 指明移除注册时是否还需向客户端发送断开通知。
    bool send_disconnect;
    // 保存执行断开时需要的身份和通知选择。
    watch_disconnect_t(uint64_t c, entity_name_t n, bool sd)
      : cookie(c), name(n), send_disconnect(sd) {}
  };
  // 在目标对象的活动观察者中落实已记录的断开操作。
  void complete_disconnect_watches(
    ObjectContextRef obc,
    const std::list<watch_disconnect_t> &to_disconnect);

  // 子操作等待异步结果时保留继续执行的入口。
  struct OpFinisher {
    // 通过基类销毁时也要清理各子操作持有的资源。
    virtual ~OpFinisher() {
    }

    // 重入子操作时消费先前的异步结果并返回操作状态。
    virtual int execute() = 0;
  };

  /*
   * Capture all object state associated with an in-progress read or write.
   */
  // 一次请求可多次进入执行阶段，暂存的事务和跨轮完成器各有生命周期。
  struct OpContext {
    // 客户端请求维持消息存活，内部事务可为空。
    OpRequestRef op;
    // 用原请求号先查在途日志再查正式日志，重试不随复制事务号变化。
    osd_reqid_t reqid;
    // 借用消息中的子操作数组，结果也写回这里。
    std::vector<OSDOp> *ops;

    // 指向对象上下文中的状态，执行前据此重建工作副本。
    const ObjectState *obs; // Old objectstate
    // 无快照上下文时没有可引用的旧快照集合。
    const SnapSet *snapset; // Old snapset

    // 将子操作的增删和元数据变化暂存在工作副本。
    ObjectState new_obs;  // resulting ObjectState
    // 克隆和重叠范围的变化先在本次写入的副本上计算。
    SnapSet new_snapset;  // resulting SnapSet (in case of a write)
    //pg_stat_t new_stats;  // resulting Stats
    // 按请求累计对象数、字节数等增减量。
    object_stat_sum_t delta_stats;

    // 即使事务暂时为空也可强制继续准备对象变更。
    bool modify;          // (force) modification (even if op_t is empty)
    // 只有对用户可见的修改才按通常写入规则递增用户版本。
    bool user_modify;     // user-visible modification
    // 显式清脏时避免普通写入规则再次设置脏标记。
    bool undirty;         // user explicitly un-dirtying this object
    // 缓存驱逐需要区别于用户删除，避免误减清单引用。
    bool cache_operation;     ///< true if this is a cache eviction
    // 记录调用方要求绕过缓存的选择。
    bool ignore_cache;    ///< true if IGNORE_CACHE flag is std::set
    // 内部操作可跳过普通请求统计。
    bool ignore_log_op_stats;  // don't log op stats
    // 出错写和部分无变化写仅记录去重结果，不复制对象数据。
    bool update_log_only; ///< this is a write that returned an error - just record in pg log for dup detection
    // 整体替换仍需检查最低发行版是否支持对应日志类型。
    bool use_replace_op = false;  ///< use REPLACE op type instead of MODIFY/DELETE (set by finish_copyfrom)
    // 迁移复制保留源克隆重叠关系，避免按本地写入重算。
    bool pool_migration;  ///< true if this is a pool migration copy — suppresses clone_overlap update in make_writeable
    // 跟踪未被此次修改破坏的区域，供恢复判断可复用范围。
    ObjectCleanRegions clean_regions;

    // side effects
    // 保存新注册及是否由客户端定期续约的选择。
    std::list<std::pair<watch_info_t,bool> > watch_connects; ///< new watch + will_ping flag
    // 旧注册的断开动作延后到副作用阶段。
    std::list<watch_disconnect_t> watch_disconnects; ///< old watch + send_discon
    // 暂存待分发通知，避免准备失败时提前送达。
    std::list<notify_info_t> notifies;
    // 记录一次通知的确认信息，供后续匹配等待者。
    struct NotifyAck {
      // 缺少注册标识时不能按单个注册过滤。
      std::optional<uint64_t> watch_cookie;
      // 用原通知编号匹配尚未完成的通知。
      uint64_t notify_id;
      // 保存观察者返回给通知发起者的数据。
      ceph::buffer::list reply_bl;
      // 仅给出通知编号时保留空的注册标识。
      explicit NotifyAck(uint64_t notify_id) : notify_id(notify_id) {}
      // 完整确认同时指定注册标识和返回内容。
      NotifyAck(uint64_t notify_id, uint64_t cookie, ceph::buffer::list& rbl)
	: watch_cookie(cookie), notify_id(notify_id) {
	// 接管回复缓冲，避免依赖解码临时量的生命周期。
	reply_bl = std::move(rbl);
      }
    };
    // 同一请求中的多次确认按记录顺序保留。
    std::list<NotifyAck> notify_acks;

    // 分别按字节统计事务写入和请求读取的数据量。
    uint64_t bytes_written, bytes_read;

    // 用户写采用请求携带的修改时间。
    utime_t mtime;
    // 写者的快照序列与列表决定是否先克隆旧头对象。
    SnapContext snapc;           // writer snap context
    // 以当前地图代次和预记末版本加一开始，若先记克隆日志则再递增给头对象。
    eversion_t at_version;       // pg's current version pointer
    // 回复使用对象的用户版本，普通用户修改时至少达到日志版本的数值部分。
    version_t user_at_version;   // pg's current user version pointer

    /// index of the current subop - only valid inside of do_osd_ops()
    // 每轮执行从零重新编号，以便找回对应子操作的完成器。
    int current_osd_subop_num;
    /// total number of subops processed in this context for cls_cxx_subop_version()
    // 累计已处理的子操作数，供对象类计算子操作版本，区别于每轮重置的下标。
    int processed_subop_count = 0;

    // 本轮独占待提交事务，发给后端时移走，提前结束时丢弃。
    PGTransactionUPtr op_t;
    // 同一事务可产生克隆和头对象等多条有序日志。
    std::vector<pg_log_entry_t> log;
    // 只有变更访问历史的事务才附带更新值。
    std::optional<pg_hit_set_history_t> updated_hset_history;

    // 用逻辑字节区间记录改写范围，供扣减克隆重叠部分。
    interval_set<uint64_t> modified_ranges;
    // 持有主操作对象，保证引用的对象状态在等待期间有效。
    ObjectContextRef obc;
    // 新建克隆也需随事务移交给后端。
    ObjectContextRef clone_obc;    // if we created a clone
    // 裁剪克隆还可能修改头对象上的快照元数据。
    ObjectContextRef head_obc;     // if we also update snapset (see trim_object)

    // FIXME: we may want to kill this msgr hint off at some point!
    // 未提供数据偏移时回复头可回退到零。
    std::optional<int> data_off = std::nullopt;

    // 待发回复由上下文持有，转交发送方后清空指针。
    MOSDOpReply *reply;

    // 子操作完成器借此回到所属 PG 继续执行。
    PrimaryLogPG *pg;

    // 统计读子操作次数，和读取字节数分别累计。
    int num_read;    ///< count read ops
    // 统计更新子操作次数，混合请求也可同时含读。
    int num_write;   ///< count update ops

    // 将复制带来的历史请求和用户版本附加到新日志。
    mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > extra_reqids;
    // 以附加请求的向量下标关联其返回码。
    mempool::osd_pglog::map<uint32_t, int> extra_reqid_return_codes;

    // 此列表留在操作上下文中，普通复制构造时仅转移提交、成功和收尾列表。
    std::list<std::function<void()>> on_applied;
    // 全部提交后可发送带落盘标志的客户端回复。
    std::list<std::function<void()>> on_committed;
    // 正常移除或中止都需要执行的资源清理。
    std::list<std::function<void()>> on_finish;
    // 按复制队列顺序成功退出时才执行对象副作用。
    std::list<std::function<void()>> on_success;
    // 登记无论成功与否都要运行的收尾工作。
    template <typename F>
    void register_on_finish(F &&f) {
      // 转发可调用对象，保留其捕获的资源直到清理。
      on_finish.emplace_back(std::forward<F>(f));
    }
    // 将依赖成功的动作与无条件清理分开。
    template <typename F>
    void register_on_success(F &&f) {
      // 依注册顺序追加，取消复制时这组动作会被清除。
      on_success.emplace_back(std::forward<F>(f));
    }
    // 这里只登记应用回调，不代表此时已经应用。
    template <typename F>
    void register_on_applied(F &&f) {
      // 保留在上下文自身的应用列表中。
      on_applied.emplace_back(std::forward<F>(f));
    }
    // 注册等待全部提交的动作。
    template <typename F>
    void register_on_commit(F &&f) {
      // 复制状态构造时整体接手此列表。
      on_committed.emplace_back(std::forward<F>(f));
    }

    // 发送回复后置位，避免提交回调重复发送。
    bool sent_reply = false;

    // pending async reads <off, len, op_flags> -> <outbl, outr>
    // 每段待读字节范围和标志都配有输出缓冲及完成回调。
    std::list<std::pair<boost::tuple<uint64_t, uint64_t, unsigned>,
	      std::pair<ceph::buffer::list*, Context*> > > pending_async_reads;
    // 一次批量异步读置一，批次完成才减一，不能按区间数递减。
    int inflightreads;
    friend struct OnReadComplete;
    // 移出待发列表，转换区间后交给纠删码后端读取。
    void start_async_reads(PrimaryLogPG *pg);
    // 最后一批完成时移出队首，唤醒等待协程或直接重入执行。
    void finish_read(PrimaryLogPG *pg);
    // 协程据此决定是否仍需让出执行权。
    bool async_reads_complete() {
      // 零表示没有在途批次，读取错误另由子操作完成器解释。
      return inflightreads == 0;
    }

    // 普通读选读锁，按写排序的纯写选写锁，取锁失败时恢复为无锁。
    RWState::State lock_type;
    // 集中持有本次取得的对象锁，提交时移交复制状态。
    ObcLockManager lock_manager;

    // 按子操作序号保存继续执行的入口，重入时避免重复发起异步工作。
    std::map<int, std::unique_ptr<OpFinisher>> op_finishers;

    // 这里仅声明复制构造，正常执行及重入传递同一上下文。
    OpContext(const OpContext& other);
    // 赋值接口也只有声明，事务移交使用独占指针移动。
    const OpContext& operator=(const OpContext& other);

    // 已定位对象时从现有状态开始，避免直接在共享对象上试写。
    OpContext(OpRequestRef _op, osd_reqid_t _reqid, std::vector<OSDOp>* _ops,
	      ObjectContextRef& obc,
	      PrimaryLogPG *_pg) :
      op(_op), reqid(_reqid), ops(_ops),
      // 后续比较仍需访问原对象状态。
      obs(&obc->obs),
      snapset(0),
      // 独立复制对象信息和存在性，允许准备阶段模拟创建或删除。
      new_obs(obs->oi, obs->exists),
      modify(false), user_modify(false), undirty(false), cache_operation(false),
      // 是否只写日志由本轮准备结果决定，初始走正常对象路径。
      ignore_cache(false), ignore_log_op_stats(false), update_log_only(false),
      pool_migration(false),
      bytes_written(0), bytes_read(0), user_at_version(0),
      current_osd_subop_num(0),
      // 用强引用维持上方借用指针指向的对象。
      obc(obc),
      reply(NULL), pg(_pg),
      num_read(0),
      num_write(0),
      sent_reply(false),
      inflightreads(0),
      // 构造上下文本身尚未取得对象锁。
      lock_type(RWState::RWNONE) {
      // 只有关联快照上下文的对象才同时准备两份快照视图。
      if (obc->ssc) {
	// 工作副本用于本轮修改。
	new_snapset = obc->ssc->snapset;
	// 原集合供判断已有快照与克隆关系。
	snapset = &obc->ssc->snapset;
      }
    }
    // 尚未绑定对象的路径先只保存请求，不能直接解引用旧状态。
    OpContext(OpRequestRef _op, osd_reqid_t _reqid,
              std::vector<OSDOp>* _ops, PrimaryLogPG *_pg) :
      op(_op), reqid(_reqid), ops(_ops), obs(NULL), snapset(0),
      modify(false), user_modify(false), undirty(false), cache_operation(false),
      ignore_cache(false), ignore_log_op_stats(false), update_log_only(false),
      pool_migration(false),
      bytes_written(0), bytes_read(0), user_at_version(0),
      current_osd_subop_num(0),
      reply(NULL), pg(_pg),
      num_read(0),
      num_write(0),
      inflightreads(0),
      lock_type(RWState::RWNONE) {}
    // 异步完成后重新执行时从当前对象刷新候选状态。
    void reset_obs(ObjectContextRef obc) {
      // 丢弃上轮试算的对象信息和存在性。
      new_obs = ObjectState(obc->obs.oi, obc->obs.exists);
      // 若已有快照上下文，同步刷新工作副本及原集合引用。
      if (obc->ssc) {
	new_snapset = obc->ssc->snapset;
	snapset = &obc->ssc->snapset;
      }
    }
    // 析构只清理尚未转交的回复和待发读回调。
    ~OpContext() {
      // 普通提交移走事务，提前关闭则显式重置，析构时两条路径都不应残留事务。
      ceph_assert(!op_t);
      // 发送方已接手时指针为空，不再归还消息引用。
      if (reply)
	reply->put();
      // 逐项移除尚未交给后端的读请求。
      for (std::list<std::pair<boost::tuple<uint64_t, uint64_t, unsigned>,
		     std::pair<ceph::buffer::list*, Context*> > >::iterator i =
	     pending_async_reads.begin();
	   i != pending_async_reads.end();
	   pending_async_reads.erase(i++)) {
	// 仅销毁未发出的回调，输出缓冲由其他对象持有。
	delete i->second.second;
      }
    }
    // 子操作编码按请求连接协商的特性选择。
    uint64_t get_features() {
      // 内部任务可能没有客户端消息。
      if (op && op->get_req()) {
        // 有消息时从对应连接读取协商结果。
        return op->get_req()->get_connection()->get_features();
      }
      // 无客户端约束时返回所有位均置位的掩码。
      return -1ull;
    }
  };
  // 内部事务可用独占指针明确提交前的清理责任。
  using OpContextUPtr = std::unique_ptr<OpContext>;
  friend struct OpContext;

  /*
   * State on the PG primary associated with the replicated mutation
   */
  // 一笔复制从入队到移除都由此记录持锁、提交进度和回调。
  class RepGather {
  public:
    // 从操作上下文取得本次修改的对象标识。
    hobject_t hoid;
    // 重置时可把原请求与重复等待者按序重新排队。
    OpRequestRef op;
    // 嵌入队列节点使提交顺序独立于回调到达顺序。
    xlist<RepGather*>::item queue_item;
    // 队列、调用者和异步回调分别持有引用。
    int nref;

    // 用最终 PG 版本匹配等待落盘的重复请求，临时对象操作可为零版本。
    eversion_t v;
    // 仅写日志时可携带原错误码，负值优先用于回复重复请求。
    int r = 0;

    // 后端按复制事务号关联各分片的完成消息。
    ceph_tid_t rep_tid;

    // 重置后阻止迟到提交回调继续推进旧写。
    bool rep_aborted;
    // 全部提交才允许处理回复，依序移除还要检查队首。
    bool all_committed;

    // 记录复制开始时间，覆盖等待后端的阶段。
    utime_t   start;

    // 保存发起时本地连续完整版本，完成时与本次版本一起报告。
    eversion_t          pg_local_last_complete;

    // 对象锁跨越后端异步提交，在移除复制记录时释放。
    ObcLockManager lock_manager;

    // 全部提交时运行，先于按队首执行的成功动作。
    std::list<std::function<void()>> on_committed;
    // 只在队首连续已提交的范围内依次执行。
    std::list<std::function<void()>> on_success;
    // 中止也要运行，普通写在这里销毁操作上下文。
    std::list<std::function<void()>> on_finish;

    // 从普通写接管锁和三组回调，事务仍由发起路径交给后端。
    RepGather(
      OpContext *c, ceph_tid_t rt,
      eversion_t lc) :
      hoid(c->obc->obs.oi.soid),
      op(c->op),
      // 节点反向指向本条复制记录。
      queue_item(this),
      // 初始引用之外，入队和异步回调还会分别持有记录。
      nref(1),
      rep_tid(rt),
      rep_aborted(false),
      all_committed(false),
      // 固定提交前进度，避免完成时误用更晚的值。
      pg_local_last_complete(lc),
      // 移交后原上下文不再负责解锁。
      lock_manager(std::move(c->lock_manager)),
      // 连同回复动作一起转移，保留它捕获的上下文。
      on_committed(std::move(c->on_committed)),
      on_success(std::move(c->on_success)),
      on_finish(std::move(c->on_finish)) {}

    // 仅复制日志时直接接收锁、请求和结果，无需完整操作上下文。
    RepGather(
      ObcLockManager &&manager,
      OpRequestRef &&o,
      std::optional<std::function<void(void)> > &&on_complete,
      ceph_tid_t rt,
      eversion_t lc,
      int r) :
      op(o),
      queue_item(this),
      nref(1),
      // 保留日志对应的原操作结果，供重复请求复用。
      r(r),
      rep_tid(rt),
      rep_aborted(false),
      all_committed(false),
      pg_local_last_complete(lc),
      lock_manager(std::move(manager)) {
      // 调用方可以只提交日志而不指定成功通知。
      if (on_complete) {
	// 可选通知只进入成功列表，取消时不会调用。
	on_success.push_back(std::move(*on_complete));
      }
    }

    // 为队列或异步使用者增加一份持有权。
    RepGather *get() {
      nref++;
      return this;
    }
    // 释放一份持有权时必须仍有有效引用。
    void put() {
      ceph_assert(nref > 0);
      // 最后一个使用者退出才可释放记录。
      if (--nref == 0) {
	delete this;
	//generic_dout(0) << "deleting " << this << dendl;
      }
    }
  };


protected:

  // 保持当前协程所借用的原请求有效。
  OpRequestRef active_coro_op = nullptr;
  // 异步完成通过共享恢复令牌回到挂起的协程。
  std::shared_ptr<resume_token_t> coro_resumer = nullptr;
  // 指向可重入的上下文，提前关闭时要清空以免恢复后悬空。
  OpContext* active_coro_ctx = nullptr;
  /// the coroutine waits for active_coro_ctx's async reads, to run the op
  /// again itself (OpContext::finish_read() resumes it)
  // 仅在协程正等待这批读时由完成方唤醒，否则直接重入。
  bool coro_awaits_reads = false;

  /**
   * Grabs locks for OpContext, should be cleaned up in close_op_ctx
   *
   * @param ctx [in,out] ctx to get locks for
   * @return true on success, false if we are queued
   */
  // 按写排序且需读数据时取排他锁，若还需锁头对象则先锁它，冲突时请求排队。
  bool get_rw_locks(bool write_ordered, OpContext *ctx);

  /**
   * Cleans up OpContext
   *
   * @param ctx [in] ctx to clean up
   */
  // 未移交复制的路径释放锁、丢弃事务、运行收尾并销毁上下文。
  void close_op_ctx(OpContext *ctx);

  /**
   * Releases locks
   *
   * @param manager [in] manager with locks to release
   *
   * (moved to .cc due to scrubber access)
   */
  // 释放后唤醒恢复、裁剪和迁移工作，仍受校验阻塞的请求转入校验队列。
  void release_object_locks(ObcLockManager &lock_manager);

  // replica ops
  // [primary|tail]
  // 队列保留发起顺序，重复请求据此检查目标版本及更早写是否都已提交。
  xlist<RepGather*> repop_queue;

  friend class C_OSD_RepopCommit;
  // 全部提交时先置标志，已中止的旧写不再推进版本或执行正常回复。
  void repop_all_committed(RepGather *repop);
  // 先按版本回复重复请求，只有队首连续已提交的记录才能执行成功动作并解锁。
  void eval_repop(RepGather*);
  // 先在预记日志登记请求，再移交事务与提交回调，后端返回时可能仍未提交。
  void issue_repop(RepGather *repop, OpContext *ctx);
  // 普通写入队时捕获本地完整版本并接手上下文中的对象锁。
  RepGather *new_repop(
    OpContext *ctx,
    ceph_tid_t rep_tid);
  // 仅日志更新直接指定版本和返回码，也参与同一完成顺序。
  boost::intrusive_ptr<RepGather> new_repop(
    eversion_t version,
    int r,
    ObcLockManager &&manager,
    OpRequestRef &&op,
    std::optional<std::function<void(void)> > &&on_complete);
  // 执行最终清理后释放对象锁，再归还队列持有的引用。
  void remove_repop(RepGather *repop);

  // 为内部修改分配本地请求号和空事务，无需客户端消息。
  OpContextUPtr simple_opc_create(ObjectContextRef obc);
  // 内部操作也发起复制，返回时独占上下文即释放，锁已转入复制记录。
  void simple_opc_submit(OpContextUPtr ctx);

  /**
   * Merge entries atomically into all acting_recovery_backfill osds
   * adjusting missing and recovery state as necessary.
   *
   * Also used to store error log entries for dup detection.
   */
  // 仅记日志也按写顺序合并并等待确认，出错写借此保留原返回码。
  void submit_log_entries(
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    ObcLockManager &&manager,
    std::optional<std::function<void(void)> > &&on_complete,
    OpRequestRef op = OpRequestRef(),
    int r = 0);
  // 按一次日志更新跟踪尚未确认的分片。
  struct LogUpdateCtx {
    // 在确认收齐之前保持对应复制记录有效。
    boost::intrusive_ptr<RepGather> repop;
    // 本地主分片提交和对端回复各移除自身，最后一方负责通知全部提交。
    std::set<pg_shard_t> waiting_on;
  };
  // 区间改变时丢弃旧日志更新的等待关系。
  void cancel_log_updates();
  // 按内部事务号将回复路由到对应的待确认集合。
  std::map<ceph_tid_t, LogUpdateCtx> log_entry_update_waiting_on;


  // hot/cold tracking
  // 当前统计窗口内累计访问过的对象。
  HitSetRef hit_set;        ///< currently accumulating HitSet
  // 窗口开始时间也是归档对象命名的依据。
  utime_t hit_set_start_stamp;    ///< time the current HitSet started recording


  // 停用访问跟踪时释放当前集合。
  void hit_set_clear();     ///< discard any HitSet state
  // 根据池配置和已有历史恢复访问跟踪。
  void hit_set_setup();     ///< initialize HitSet state
  // 新窗口开始时创建空的访问集合。
  void hit_set_create();    ///< create a new HitSet
  // 将本窗口访问记录和历史更新一同持久化。
  void hit_set_persist();   ///< persist hit info
  // 从日志补录窗口内的对象访问，报告是否有更新。
  bool hit_set_apply_log(); ///< apply log entries to update in-memory HitSet
  // 超过保留数量时在当前事务中移除旧归档。
  void hit_set_trim(OpContextUPtr &ctx, unsigned max); ///< discard old HitSets
  // 单独限制内存中保留的历史窗口数。
  void hit_set_in_memory_trim(uint32_t max_in_memory); ///< discard old in memory HitSets
  // 清除所有访问归档时同步处理历史记录。
  void hit_set_remove_all();

  // 按窗口时间定位当前访问集合对象。
  hobject_t get_hit_set_current_object(utime_t stamp);
  // 起止时间和时区选择共同决定归档对象名。
  hobject_t get_hit_set_archive_object(utime_t start,
				       utime_t end,
				       bool using_gmt);

  // agent
  // 缓存分层代理保留扫描位置、工作模式和访问历史。
  boost::scoped_ptr<TierAgentState> agent_state;

  // 根据池的分层配置初始化代理。
  void agent_setup();       ///< initialize agent state
  // 未单列刷回配额时允许把整轮额度用于刷回。
  bool agent_work(int max) override ///< entry point to do some agent work
  {
    // 将总量同时作为本轮刷回上限。
    return agent_work(max, max);
  }
  // 按总工作量和单独的刷回上限推进扫描。
  bool agent_work(int max, int agent_flush_quota) override;
  // 判断脏对象是否适合发起后台刷回。
  bool agent_maybe_flush(ObjectContextRef& obc);  ///< maybe flush
  // 结合刚完成刷回的状态判断能否驱逐缓存副本。
  bool agent_maybe_evict(ObjectContextRef& obc, bool after_flush);  ///< maybe evict

  // 为温度估计按需载入历史访问集合。
  void agent_load_hit_sets();  ///< load HitSets, if needed

  /// estimate object atime and temperature
  ///
  /// @param oid [in] object name
  /// @param temperature [out] relative temperature (# consider both access time and frequency)
  // 根据多轮访问记录估计对象热度，供驱逐决策使用。
  void agent_estimate_temp(const hobject_t& oid, int *temperature);

  /// stop the agent
  // 停止当前代理调度。
  void agent_stop() override;
  // 暂时无法取得进展时推迟下一轮扫描。
  void agent_delay() override;

  /// clear agent state
  // 清除代理状态使旧扫描位置不再沿用。
  void agent_clear() override;

  /// choose (new) agent mode(s), returns true if op is requeued
  // 根据缓存占用重新选择代理模式，返回真表示请求已重排。
  bool agent_choose_mode(bool restart = false, OpRequestRef op = OpRequestRef());
  // 重启调度时重新评估当前模式。
  void agent_choose_mode_restart() override;

  /// true if we can send an ondisk/commit for v
  // 跳过零版本临时操作，遇到不晚于目标的未提交写就不能立即重放回复。
  bool already_complete(eversion_t v);

  // projected object info
  // 同一对象的并发访问共享上下文和锁状态，空闲项受缓存容量约束。
  SharedLRU<hobject_t, ObjectContext> object_contexts;
  // std::map from oid.snapdir() to SnapSetContext *
  // 用快照目录标识让头对象和克隆共享一份快照集合。
  std::map<hobject_t, SnapSetContext*> snapset_contexts;
  // 查找增引用和最后一次释放摘表用同一把锁，防止取回已销毁的集合。
  ceph::mutex snapset_contexts_lock =
    ceph::make_mutex("PrimaryLogPG::snapset_contexts_lock");

  // debug order that client ops are applied
  std::map<hobject_t, std::map<client_t, ceph_tid_t>> debug_op_order;

  // 从对象元数据重建内存中的观察者，供通知路径使用。
  void populate_obc_watchers(ObjectContextRef obc);
  // 检查单个对象的注册者是否已被禁止访问。
  void check_blocklisted_obc_watchers(ObjectContextRef obc);
  // 名单更新后遍历现有对象处理失效注册。
  void check_blocklisted_watchers() override;
  void get_watchers(std::list<obj_watch_item_t> *ls) override;
  void get_obc_watchers(ObjectContextRef obc, std::list<obj_watch_item_t> &pg_watchers);
public:
  // 超时回调通过 PG 更新观察者状态。
  void handle_watch_timeout(WatchRef watch);
protected:

  // 用对象信息和共享快照集合创建受缓存管理的上下文。
  ObjectContextRef create_object_context(const object_info_t& oi, SnapSetContext *ssc);
  // 允许创建时可为不存在的对象准备上下文，取得上下文本身不证明对象存在。
  ObjectContextRef get_object_context(
    const hobject_t& soid,
    bool can_create,
    const std::map<std::string, ceph::buffer::list, std::less<>> *attrs = 0
    );

  // 区间变化时逐个丢弃旧上下文中的活动观察者。
  void context_registry_on_change();
  // 对象销毁时归还它持有的快照集合引用。
  void object_context_destructor_callback(ObjectContext *obc);
  // 将缓存对象析构与 PG 的快照引用清理关联起来。
  class C_PG_ObjectContext;

  // 按需将快照号映射到克隆，返回可重试错误时指出应等待的对象。
  int find_object_context(const hobject_t& oid,
			  ObjectContextRef *pobc,
			  bool can_create,
			  bool map_snapid_to_clone=false,
			  hobject_t *missing_oid=NULL);

  // 回填统计需同时计入对象的脏标记、删除占位和克隆等状态。
  void add_object_context_to_pg_stat(ObjectContextRef obc, pg_stat_t *stat);

  // 源定位键为空时沿用对象名作为放置键。
  void get_src_oloc(const object_t& oid, const object_locator_t& oloc, object_locator_t& src_oloc);

  // 按快照目录共享引用，已知头对象从未存在时可省去属性读取。
  SnapSetContext *get_snapset_context(
    const hobject_t& oid,
    bool can_create,
    const std::map<std::string, ceph::buffer::list, std::less<>> *attrs = 0,
    bool oid_existed = true //indicate this oid whether exsited in backend
    );
  // 未持注册表锁的调用方从这里登记快照集合。
  void register_snapset_context(SnapSetContext *ssc) {
    // 与查找增引用和末次释放互斥，避免同键创建两份集合。
    std::lock_guard l(snapset_contexts_lock);
    // 在锁内完成重复检查和插入。
    _register_snapset_context(ssc);
  }
  // 已持锁的装载路径可直接复用登记逻辑。
  void _register_snapset_context(SnapSetContext *ssc) {
    // 检查和写表必须处在同一临界区。
    ceph_assert(ceph_mutex_is_locked(snapset_contexts_lock));
    // 同一实例重复登记无需再写表。
    if (!ssc->registered) {
      // 首次登记不能覆盖另一个仍有引用的实例。
      ceph_assert(snapset_contexts.count(ssc->oid) == 0);
      // 最后释放时据此判断是否需要从表中移除。
      ssc->registered = true;
      // 让后续查找共享当前集合及引用计数。
      snapset_contexts[ssc->oid] = ssc;
    }
  }
  // 锁内减引用，归零时先摘除已登记项再销毁。
  void put_snapset_context(SnapSetContext *ssc);

  // 按对象记录已启动的恢复，防止重复发起并保留所需上下文。
  std::map<hobject_t, ObjectContextRef> recovering;

  /*
   * Backfill
   *
   * peer_info[backfill_target].last_backfill == info.last_backfill on the peer.
   *
   * objects prior to peer_info[backfill_target].last_backfill
   *   - are on the peer
   *   - are included in the peer stats
   *
   * objects \in (last_backfill, last_backfill_started]
   *   - are on the peer or are in backfills_in_flight
   *   - are not included in pg stats (yet)
   *   - have their stats in pending_backfill_updates on the primary
   */
  // 尚未完成的推送限制对端回填边界可前进的位置。
  std::set<hobject_t> backfills_in_flight;
  // 按对象暂存边界之外的统计，推进边界时才并入对端。
  std::map<hobject_t, pg_stat_t> pending_backfill_updates;

  void dump_recovery_info(ceph::Formatter *f) const override {
    f->open_array_section("waiting_on_backfill");
    for (std::set<pg_shard_t>::const_iterator p = waiting_on_backfill.begin();
        p != waiting_on_backfill.end(); ++p)
      f->dump_stream("osd") << *p;
    f->close_section();
    f->dump_stream("last_backfill_started") << last_backfill_started;
    {
      f->open_object_section("backfill_info");
      backfill_info.dump(f);
      f->close_section();
    }
    {
      f->open_array_section("peer_backfill_info");
      for (std::map<pg_shard_t, ReplicaBackfillInterval>::const_iterator pbi =
	     peer_backfill_info.begin();
          pbi != peer_backfill_info.end(); ++pbi) {
        f->dump_stream("osd") << pbi->first;
        f->open_object_section("BackfillInterval");
          pbi->second.dump(f);
        f->close_section();
      }
      f->close_section();
    }
    {
      f->open_array_section("backfills_in_flight");
      for (std::set<hobject_t>::const_iterator i = backfills_in_flight.begin();
	   i != backfills_in_flight.end();
	   ++i) {
	f->dump_stream("object") << *i;
      }
      f->close_section();
    }
    {
      f->open_array_section("recovering");
      for (std::map<hobject_t, ObjectContextRef>::const_iterator i = recovering.begin();
	   i != recovering.end();
	   ++i) {
	f->dump_stream("object") << i->first;
      }
      f->close_section();
    }
    {
      f->open_object_section("pg_backend");
      pgbackend->dump_recovery_info(f);
      f->close_section();
    }
  }

  /// last backfill operation started
  // 已开始回填的最远对象参与判断是否向对端发送新写。
  hobject_t last_backfill_started;
  // 新一轮回填需要重新建立扫描区间。
  bool new_backfill;

  /// current watermark tracking pool migration progress
  // 迁移水位用于区分已迁移前缀和仍由源池处理的对象。
  hobject_t pool_migration_watermark;
  /// currently migrating objects
  // 仍有对象在途时才需要按迁移区间阻塞写入。
  std::set<hobject_t> pool_migrations_in_flight;
  /// new writes blocked by pool migration
  // 离开迁移范围后按对象找回被推迟的写。
  std::set<hobject_t> pool_migration_blocked_writes;
  /// Deletes that advanced the watermark but have not committed on every
  /// shard yet: version of the delete -> the watermark it moved past. Until
  /// they commit the advance can be rolled back by peering, so do_op must not
  /// redirect ops for objects at or above the oldest entry.
  // 按源删除版本保留推进前的水位，最早未提交项限制重定向。
  std::map<eversion_t, hobject_t> pool_migration_uncommitted_watermarks;
  /// ops waiting for an entry in pool_migration_uncommitted_watermarks to commit
  // 对应删除全部提交后重新排队，再按当前水位判断。
  std::list<OpRequestRef> waiting_for_pool_migration_commit;
  /// count of snaps being migrated per head object
  // 按头对象统计未完成克隆，防止过早删除头对象。
  std::map<hobject_t,int> pool_migration_clones_in_flight;
  /// Heads with a live C_Migrate callback. Distinct from a head whose own copy
  /// has already completed and is waiting for its clones (no outstanding op).
  /// Used by the NEW_INTERVAL quiesce to avoid discarding a head that still has a live op.
  // 区分头复制仍有回调和仅等待克隆的状态，便于重置时排空。
  std::set<hobject_t> pool_migration_head_copy_in_flight;
  /// objecter tids of in-flight migration copy-from ops. on_shutdown must
  /// be able to cancel these tids.
  // 关闭时按对象找到必须取消的远端迁移请求。
  std::map<hobject_t, ceph_tid_t> pool_migration_copy_tids;
  /// last pool migration operation started
  // 在途阶段以最后启动对象的头标识限制阻塞范围。
  hobject_t last_pool_migration_started;
  /// set for 1st object migration after activate
  // 激活后首笔迁移需要建立新区间的起始状态。
  bool new_pool_migration_interval;
  /// set while migrating 1st object after activate
  // 区分首笔尚未发出和已经发出但未完成。
  bool new_pool_migration_interval_in_flight;

  /// Reason for quiescing pool migration operations
  // 暂停发起新复制后，排空原因决定能否继续及如何恢复。
  enum class PoolMigrationQuiesceReason {
    // 正常状态可以继续调度。
    NONE,           // Not quiescing
    // 不可恢复错误在排空后终止本轮迁移。
    FATAL_ERROR,    // Fatal error (ENOENT, EIO, etc.) - stop migration
    // 暂时冲突待当前复制结束后重试。
    RETRY_NEEDED,   // Retryable error (EBUSY) - retry after drain
    // 暂停请求要等已发出的复制全部收尾。
    SUSPEND_NEEDED, // Suspension requested - drain any in-flight migrations first
    // 源重新对等后先等旧回调退出再启动新区间。
    NEW_INTERVAL    // Source PG re-peered - drain any in-flight migrations before restarting
  };
  /// Current quiesce state for pool migration
  // 多个异步完成路径共享本轮停止调度的原因。
  PoolMigrationQuiesceReason pool_migration_quiesce_reason = PoolMigrationQuiesceReason::NONE;
  /// Error code that triggered quiesce (for logging and decision making)
  // 保存触发停止的错误，后续回调不能丢失该结果。
  int pool_migration_quiesce_error_code = 0;
  /// a suspended source resumes this long after its in-flight copies drain
  // 若排空期间已请求恢复，完成暂停后还需重新调度。
  bool pool_migration_resume_pending = false;
  // 从排空完成到再次发起迁移的延时以秒计。
  float pool_migration_resume_delay = 0;

  /// objects waiting for lock retry to delete source after successful copy_from
  // 目标复制成功但源删除未取得写锁时保留待重试对象。
  std::set<hobject_t> pool_migration_source_delete_pending_lock;
  /// current source PG reservation TID. Not 0 means source PG is waiting for a response
  // 非零表示源正在等目标答复本次预留请求。
  ceph_tid_t pool_migration_reservation_tid = 0;
  /// increased whenever an outstanding reservation attempt is abandoned (release /
  /// on_change); async reservation continuations that captured an older value
  /// are stale and must not touch pool_migration_reservation_tid
  // 放弃尝试时推进代次，使旧回调不能覆盖新请求号。
  uint64_t pool_migration_reservation_gen = 0;
  /// source PG has received reservation granted response from target PG
  // 源端收到授予答复后才记录目标已就绪。
  bool pool_migration_reservations_granted_source = false;
  /// target PG has taken reservations and replied to the source PG
  // 目标端单独跟踪已占用并通知源端的额度。
  bool pool_migration_reservations_granted_target = false;
  /// current migration target pg
  // 尚未选定目标 PG 时可以没有绑定。
  std::optional<pg_t> pool_migration_target_pg;
  /// pending reservation requests for target to reply to
  // 目标侧保留待回复请求，等预留结果确定后响应。
  std::vector<OpRequestRef> pending_pool_migration_reservation_ops;

  // 综合扫描区间和缺失表选择下一对象，避免越过未恢复数据。
  hobject_t next_pool_migration(std::optional<hobject_t> start);
  // 无指定起点时寻找当前范围最早的迁移对象。
  hobject_t earliest_pool_migration()
  {
    return next_pool_migration(std::nullopt);
  }
  // 恢复状态机给出新水位时同步本地路由判断依据。
  void update_migration_watermark(const hobject_t &watermark) override
  {
    pool_migration_watermark = watermark;
  }
  // 根据本批删除和对应日志版本判断能否推进迁移水位。
  std::optional<hobject_t> consider_updating_migration_watermark(
    std::set<hobject_t> &deleted, const eversion_t &version) override;

  // 准备向缺失指定版本的副本推送，另行报告是否已启动工作。
  int prep_object_replica_pushes(const hobject_t& soid, eversion_t v,
				 PGBackend::RecoveryHandle *h,
				 bool *work_started);
  // 对需要补齐删除的副本安排删除，锁冲突时可推迟。
  int prep_object_replica_deletes(const hobject_t& soid, eversion_t v,
				  PGBackend::RecoveryHandle *h,
				  bool *work_started);

  // 对象不再降级时解除依赖该对象的等待。
  void finish_degraded_object(const hobject_t oid);

  // Cancels/resets pulls from peer
  // 地图变化后重新检查在途拉取所依赖的源。
  void check_recovery_sources(const OSDMapRef& map) override ;

  // 按所需版本及优先级恢复缺失对象，必要时先恢复头对象。
  int recover_missing(
    const hobject_t& oid,
    eversion_t v,
    int priority,
    PGBackend::RecoveryHandle *h);

  // low level ops

  // 在改写头对象前把原内容和元数据复制到新克隆。
  void _make_clone(
    OpContext *ctx,
    PGTransaction* t,
    ObjectContextRef clone_obc,
    const hobject_t& head, const hobject_t& coid,
    object_info_t *poi);
  // 异步未完成时保留上下文，返回重试错误时关闭本轮，普通写才交给复制队列。
  void execute_ctx(OpContext *ctx);
  // 用户修改时先取 PG 与对象用户版本较大值加一，再以日志版本数值为下限。
  void finish_ctx(OpContext *ctx, int log_op_type, int result=0);
  // 直接返回指定错误并关闭仍由调用者持有的上下文。
  void reply_ctx(OpContext *ctx, int err);
  // 写头对象时按快照边界决定是否克隆并更新重叠区间。
  void make_writeable(OpContext *ctx);
  void log_op_stats(const OpRequest& op, uint64_t inb, uint64_t outb);

  // 按字节偏移和长度更新对象大小、用量及改写范围，整写可缩短对象。
  void write_update_size_and_usage(object_stat_sum_t& stats, object_info_t& oi,
				   interval_set<uint64_t>& modified, uint64_t offset,
				   uint64_t length, bool write_full=false);
  // 截断按新旧字节数之差调整统计和对象长度。
  inline void truncate_update_size_and_usage(
    object_stat_sum_t& delta_stats,
    object_info_t& oi,
    uint64_t truncate_size);

  // 缓存及清单分流的结果区分继续本地执行、等待和已经接手。
  enum class cache_result_t {
    // 只有此值允许原路径继续处理请求。
    NOOP,
    // 缓存空间不足，写入需等待释放容量。
    BLOCKED_FULL,
    // 请求需等待从底层提升对象。
    BLOCKED_PROMOTE,
    // 代理请求已接手后续回复。
    HANDLED_PROXY,
    // 已通知客户端改向其他目标。
    HANDLED_REDIRECT,
    // 已返回重试错误，当前路径不能再回复。
    REPLIED_WITH_EAGAIN,
    // 所需对象尚待恢复。
    BLOCKED_RECOVERY,
  };
  // 结合查找结果、写排序和命中历史决定代理、提升或阻塞。
  cache_result_t maybe_handle_cache_detail(OpRequestRef op,
					   bool write_ordered,
					   ObjectContextRef obc, int r,
					   hobject_t missing_oid,
					   bool must_promote,
					   bool in_hit_set,
					   ObjectContextRef *promote_obc);
  // 根据对象清单和读写要求判断能否直接代理请求。
  cache_result_t maybe_handle_manifest_detail(OpRequestRef op,
						     bool write_ordered,
						     ObjectContextRef obc);
  // 调用者只关心清单路径是否接手时使用此入口。
  bool maybe_handle_manifest(OpRequestRef op,
			      bool write_ordered,
			      ObjectContextRef obc) {
    // 等待也算已接手，不能继续构造第二笔操作。
    return cache_result_t::NOOP != maybe_handle_manifest_detail(
      op,
      write_ordered,
      obc);
  }

  /**
   * This helper function is called from do_op if the ObjectContext lookup fails.
   * @returns true if the caching code is handling the Op, false otherwise.
   */
  // 缓存查找失败时可指定必须提升，或允许依据访问历史选择。
  bool maybe_handle_cache(OpRequestRef op,
			  bool write_ordered,
			  ObjectContextRef obc, int r,
			  const hobject_t& missing_oid,
			  bool must_promote,
			  bool in_hit_set = false) {
    // 除继续本地处理外，所有结果都要求原调用者停下。
    return cache_result_t::NOOP != maybe_handle_cache_detail(
      op,
      write_ordered,
      obc,
      r,
      missing_oid,
      must_promote,
      in_hit_set,
      nullptr);
  }

  /**
   * This helper function checks if a promotion is needed.
   */
  // 结合近期命中情况判断是否提升，可选地交回新上下文。
  bool maybe_promote(ObjectContextRef obc,
		     const hobject_t& missing_oid,
		     const object_locator_t& oloc,
		     bool in_hit_set,
		     uint32_t recency,
		     OpRequestRef promote_op,
		     ObjectContextRef *promote_obc = nullptr);
  /**
   * This helper function tells the client to redirect their request elsewhere.
   */
  // 通过回复引导客户端向底层池重新发送。
  void do_cache_redirect(OpRequestRef op);
  /**
   * This function attempts to start a promote.  Either it succeeds,
   * or places op on a wait std::list.  If op is null, failure means that
   * this is a noop.  If a future user wants to be able to distinguish
   * these cases, a return value should be added.
   */
  // 发起提升或挂起原请求，后台调用没有客户端请求可供排队。
  void promote_object(
    ObjectContextRef obc,            ///< [optional] obc
    const hobject_t& missing_object, ///< oid (if !obc)
    const object_locator_t& oloc,    ///< locator for obc|oid
    OpRequestRef op,                 ///< [optional] client op
    ObjectContextRef *promote_obc = nullptr ///< [optional] new obc for object
    );

  // 先执行子操作再取写版本，避免协程让出期间其他写推进版本。
  int prepare_transaction(OpContext *ctx);
  // 批量异步读按发起顺序保存请求与上下文，完成者必须位于队首。
  std::list<std::pair<OpRequestRef, OpContext*> > in_progress_async_reads;
  // 读成功返回当前用户版本，遇到对象不存在错误则给出版本下界，回复后解锁。
  void complete_read_ctx(int result, OpContext *ctx);

  // pg on-disk content
  void check_local() override;

  // 丢弃本轮恢复跟踪，避免旧进度跨区间继续使用。
  void _clear_recovery_state() override;

  // 在本轮额度内调度恢复并向调用者报告启动数量。
  bool start_recovery_ops(
    uint64_t max,
    ThreadPool::TPHandle &handle, uint64_t *started) override;

  // 优先补齐主分片缺失的版本，为后续副本恢复提供数据。
  uint64_t recover_primary(uint64_t max, ThreadPool::TPHandle &handle);
  // 推送副本缺失内容时另行报告本轮是否取得进展。
  uint64_t recover_replicas(uint64_t max, ThreadPool::TPHandle &handle,
		            bool *recovery_started);
  // 以最慢对端的回填位置确定共同扫描起点。
  hobject_t earliest_peer_backfill() const;
  // 所有对端都到达末端才能整体结束回填。
  bool all_peer_done() const;
  /**
   * @param work_started will be std::set to true if recover_backfill got anywhere
   * @returns the number of operations started
   */
  // 在额度内比较主副本区间，返回启动数量并单独标记进展。
  uint64_t recover_backfill(uint64_t max, ThreadPool::TPHandle &handle,
			    bool *work_started);

  /**
   * scan a (hash) range of objects in the current pg
   *
   * @min return at least this many items, unless we are done
   * @max return no more than this many items
   * @bi.begin first item should be >= this value
   * @bi [out] resulting std::map of objects to eversion_t's
   */
  // 从副本区间起点枚举对象及版本，数量上限按对象个数计。
  void scan_range_replica(
    int min, int max, ReplicaBackfillInterval *bi,
    ThreadPool::TPHandle &handle
    );

  // 主分片按指定回填目标建立可比较的对象版本区间。
  void scan_range_primary(
    int min, int max, PrimaryBackfillInterval *bi,
    ThreadPool::TPHandle &handle,
    const std::set<pg_shard_t> &backfill_targets
    );

  // 从指定对象开始为池迁移建立有界扫描结果。
  void scan_range_migration(
    int min, int max, PoolMigrationInterval *pmi,
    HBHandle *handle,
    hobject_t start
    );

  /// Update a hash range to reflect changes since the last scan
  // 用扫描后发生的日志变更刷新主分片回填视图。
  void update_range(
    PrimaryBackfillInterval *bi, ///< [in,out] interval to update
    ThreadPool::TPHandle &handle ///< [in] tp handle
    );

  // 迁移扫描也要纳入扫描后对象版本的变化。
  void update_range(
    PoolMigrationInterval *pmi,
    HBHandle *handle
    );

  // 将指定版本的对象推送给本轮需要补齐的对端。
  int prep_backfill_object_push(
    hobject_t oid, eversion_t v, ObjectContextRef obc,
    std::vector<pg_shard_t> peers,
    PGBackend::RecoveryHandle *h);
  // 对端多出的对象按指定版本发送移除请求。
  void send_remove_op(const hobject_t& oid, eversion_t v, pg_shard_t peer);


  // 主分片在本地恢复事务应用后结算活跃推送。
  class C_OSD_AppliedRecoveredObject;
  // 推送提交时需检查原区间是否仍有效。
  class C_OSD_CommittedPushedObject;
  // 副本应用完成后可唤醒等待推送结束的副本校验。
  class C_OSD_AppliedRecoveredObjectReplica;

  // 主分片最后一笔推送应用后检查是否需要继续校验。
  void _applied_recovered_object(ObjectContextRef obc);
  // 副本独立扣减推送计数，归零后通知副本校验路径。
  void _applied_recovered_object_replica();
  // 在 PG 锁内排除旧代次回调后再更新恢复提交进度。
  void _committed_pushed_object(epoch_t epoch, eversion_t lc);
  // 按实际取得的对象版本消除对应缺失记录。
  void recover_got(hobject_t oid, eversion_t v);

  /**
   * Schedule pool migration work
   * @param work_started will be std::set to true if recover_migration got anywhere
   * @returns the number of operations started
   */
  // 池迁移复用恢复工作额度，区分启动笔数和是否有进展。
  uint64_t recover_pool_migration(uint64_t max, ThreadPool::TPHandle &handle,
			          bool *work_started);
  // 根据对象哈希及源池布局还原所属源 PG。
  pg_t get_source_pg_from_hash(const hobject_t &hobj);
  // 使用目标池的布局定位接收复制的 PG。
  pg_t get_target_pg_from_hash(const hobject_t &hobj);
  // 估算从当前位置起还需覆盖的目标 PG 数量。
  uint16_t count_remaining_target_pgs(const hobject_t &hobj);
  // 源向目标请求迁移额度，等待异步授予。
  void pool_migration_request_target_reservation() override;
  // 不再使用目标额度时解除预留关系。
  void pool_migration_release_target_reservation() override;
  // 取消当前预留尝试并隔离迟到的完成回调。
  void cancel_pool_migration_reservation_op();

  // 目标侧按预计字节数和对象数启动迁移。
  void start_target_pool_migration(int64_t num_bytes, int64_t num_objects);
  // 结束目标侧的迁移占用并清理预留状态。
  void stop_target_pool_migration();
  // 缺失对象没有已知来源时停止当前迁移。
  void stop_pool_migration_unfound();
  // 容量不足时暂停继续向目标写入。
  void stop_pool_migration_toofull();
  // 授予的额度被撤回时终止当前调度。
  void stop_pool_migration_revoked();
  // 保存导致迁移停止的具体错误码。
  void stop_pool_migration_error(int error_code);
  // 源端暂停时协调仍在途的复制。
  void on_pool_migration_source_suspended() override;
  // 需要先排空时记录恢复意图和延时，避免并发重启。
  bool pool_migration_resume_after_drain(float delay) override;
  // 目标获得额度后处理等待的源端预留请求。
  void on_pool_migration_target_reserved(HBHandle *handle) override;
  // 目标暂停时区分空间不足与其他暂停原因。
  void on_pool_migration_target_suspended(bool toofull) override;

  // -- copyfrom --
  // 每个目标对象只登记当前复制，旧回调还需核对事务号。
  std::map<hobject_t, CopyOpRef> copy_ops;

  // 源端按复制游标返回本轮能装下的数据和元信息。
  int do_copy_get(OpContext *ctx, ceph::buffer::list::const_iterator& bp, OSDOp& op,
		  ObjectContextRef& obc);
  // 此处仅声明复制读取的结束接口。
  int finish_copy_get();

  // 即使源对象不存在也会查询至多十条历史请求记录，随错误回复带回。
  void fill_in_copy_get_noent(OpRequestRef& op, hobject_t oid,
                              OSDOp& osd_op);

  /**
   * To copy an object, call start_copy.
   *
   * @param cb: The CopyCallback to be activated when the copy is complete
   * @param obc: The ObjectContext we are copying into
   * @param src: The source object
   * @param oloc: the source object locator
   * @param version: the version of the source object to copy (0 for any)
   */
  // 向同一目标启动新复制前先撤销旧复制，源版本为零时首轮再确定。
  void start_copy(CopyCallback *cb, ObjectContextRef obc, hobject_t src,
		  object_locator_t oloc, version_t version, unsigned flags,
		  bool mirror_snapset, unsigned src_obj_fadvise_flags,
		  unsigned dest_obj_fadvise_flags);
  // 迁移开始时取消同对象的旧复制并重排，让它重新判断是否应转向目标池。
  void migration_copy_from_check(hobject_t soid);
  // 按对象和事务号排除旧回调，未读完就写临时对象，读完再检查摘要。
  void process_copy_chunk(hobject_t oid, ceph_tid_t tid, int r);
  // 将本批数据按目标游标写进事务，处理对齐约束后再推进游标。
  void _write_copy_chunk(CopyOpRef cop, PGTransaction *t);
  // 计算一次源读取的字节预算，兼顾目标池的写入对齐。
  uint64_t get_copy_chunk_size() const {
    // 配置值是向上对齐前的分段字节数。
    uint64_t size = cct->_conf->osd_copyfrom_max_chunk;
    // 没有对齐要求时直接使用配置值。
    if (pool.info.required_alignment()) {
      uint64_t alignment = pool.info.required_alignment();
      // 已整除时不再额外增加一个对齐单元。
      if (size % alignment) {
	// 只补齐到下一个对齐边界，实际预算可能超过配置值。
	size += alignment - (size % alignment);
      }
    }
    return size;
  }
  // 首轮可并行列快照，后续读取断言源用户版本以防跨版本拼接。
  void _copy_some(ObjectContextRef obc, CopyOpRef cop);
  // 重入时先检查克隆是否已被裁完，否则把最终数据和源版本接回原写事务。
  void finish_copyfrom(CopyFromCallback *cb);
  // 缓存提升按复制结果创建对象或处理源端缺失，和客户端复制共用读源流程。
  void finish_promote(int r, CopyResults *results, ObjectContextRef obc);
  /// r is passed to the copy callback; a copy-from op is only answered
  /// for an r other than -ECANCELED
  // 撤销远端读并解除对象阻塞，回调按重排标志处理原请求，随后释放对象引用。
  void cancel_copy(CopyOpRef cop, bool requeue, std::vector<ceph_tid_t> *tids,
                   int r = -ECANCELED);
  // 遍历在途复制，统一交回需要取消的事务号。
  void cancel_copy_ops(bool requeue, std::vector<ceph_tid_t> *tids);
  // 只撤销池迁移复制，避免误伤其他复制用途。
  void cancel_pool_migration_copy_ops(std::vector<ceph_tid_t> *tids);

  friend struct C_Copyfrom;

  // -- flush --
  // 按缓存对象登记刷回，供并发请求合并及内部读验证。
  std::map<hobject_t, FlushOpRef> flush_ops;

  /// start_flush takes ownership of on_flush iff ret == -EINPROGRESS
  // 发起阻塞或非阻塞刷回，需要先恢复克隆时可报告缺失对象。
  int start_flush(
    OpRequestRef op, ObjectContextRef obc,
    bool blocking, hobject_t *pmissing,
    std::optional<std::function<void()>> &&on_flush,
    bool force_dedup = false);
  // 匹配刷回事务后依据底层结果决定是否尝试本地清脏。
  void finish_flush(hobject_t oid, ceph_tid_t tid, int r);
  // 对象消失或版本变化返回忙，不能用旧刷回结果清除新写。
  int try_flush_mark_clean(FlushOpRef fop);
  // 撤销刷回时处理原请求、合并等待者和可选收尾动作。
  void cancel_flush(FlushOpRef fop, bool requeue, std::vector<ceph_tid_t> *tids);
  // 批量收集刷回事务号，供区间切换时取消。
  void cancel_flush_ops(bool requeue, std::vector<ceph_tid_t> *tids);

  /// @return false if clone is has been evicted
  // 不允许缺克隆或克隆仍在缺失表中时按存在处理，避免误判已驱逐。
  bool is_present_clone(hobject_t coid);

  friend struct C_Flush;

  // -- cls_gather --
  // 按发起对象保存对象类调用的并发子请求。
  std::map<hobject_t, CLSGatherOp> cls_gather_ops;
  // 收集某组子请求的事务号，并按要求重排原调用。
  void cancel_cls_gather(std::map<hobject_t,CLSGatherOp>::iterator iter, bool requeue, std::vector<ceph_tid_t> *tids);
  // 区间变化时逐组撤销尚未汇合的对象类调用。
  void cancel_cls_gather_ops(bool requeue, std::vector<ceph_tid_t> *tids);

  // -- scrub --
  // 判断指定对象范围是否还与在途操作冲突。
  bool _range_available_for_scrub(
    const hobject_t &begin, const hobject_t &end) override;

  // 进入 PG 分裂钩子时复制队列必须已经排空。
  void _split_into(pg_t child_pgid, PG *child,
                   unsigned split_bits) override;
  // 中止旧复制并清除提交和成功回调，需要重试时连同重复等待者按序重排。
  void apply_and_flush_repops(bool requeue);

  // 把属性按无符号整数解释后执行指定比较。
  int do_xattr_cmp_u64(int op, uint64_t v1, ceph::buffer::list& xattr);
  // 字符串比较保留属性字节序列的比较语义。
  int do_xattr_cmp_str(int op, std::string& v1s, ceph::buffer::list& xattr);

  // -- checksum --
  // 校验和操作先读取指定范围，异步读可延后计算。
  int do_checksum(OpContext *ctx, OSDOp& osd_op, ceph::buffer::list::const_iterator *bl_it);
  // 使用请求指定的算法和初始值生成各段校验结果。
  int finish_checksum(OSDOp& osd_op, Checksummer::CSumType csum_type,
                      ceph::buffer::list::const_iterator *init_value_bl_it,
                      const ceph::buffer::list &read_bl);

  friend struct C_ChecksumRead;

  // 读取待比较的对象区间，复用异步完成路径。
  int do_extent_cmp(OpContext *ctx, OSDOp& osd_op);
  // 读短处按零比较，首个不匹配字节下标编码在负返回值中。
  int finish_extent_cmp(OSDOp& osd_op, const ceph::buffer::list &read_bl);

  friend struct C_ExtentCmpRead;

  // 依据截断序号及对象大小调整实际读取范围。
  int do_read(OpContext *ctx, OSDOp& osd_op);
  // 稀疏读同时返回有效区间和对应数据。
  int do_sparse_read(OpContext *ctx, OSDOp& osd_op);
  // 用输入模式重复填充指定写范围。
  int do_writesame(OpContext *ctx, OSDOp& osd_op);

  // 按请求过滤条件决定对象能否进入枚举结果。
  bool pgls_filter(const PGLSFilter& filter, const hobject_t& sobj);

  // 从请求解码过滤器，同时返回状态和过滤器所有权。
  std::pair<int, std::unique_ptr<const PGLSFilter>> get_pgls_filter(
    ceph::buffer::list::const_iterator& iter);

  // 按对象保存正在代理的原请求，便于对象状态改变时重新调度。
  std::map<hobject_t, std::list<OpRequestRef>> in_progress_proxy_ops;
  // 代理不再阻塞对象后唤醒相关等待者。
  void kick_proxy_ops_blocked(hobject_t& soid);
  // 统一撤销代理读写，按调用方选择决定是否重排。
  void cancel_proxy_ops(bool requeue, std::vector<ceph_tid_t> *tids);

  // -- proxyread --
  // 以远端事务号区分同一对象上的并发代理读。
  std::map<ceph_tid_t, ProxyReadOpRef> proxyread_ops;

  // 将读转发给实际持有数据的目标，允许本地没有对象上下文。
  void do_proxy_read(OpRequestRef op, ObjectContextRef obc = NULL);
  // 根据事务号找回原读并交还远端数据和版本。
  void finish_proxy_read(hobject_t oid, ceph_tid_t tid, int r);
  // 标记代理读失效并交出需要取消的事务号。
  void cancel_proxy_read(ProxyReadOpRef prdop, std::vector<ceph_tid_t> *tids);

  friend struct C_ProxyRead;

  // -- proxywrite --
  // 代理写的确认按转发事务号查找原操作。
  std::map<ceph_tid_t, ProxyWriteOpRef> proxywrite_ops;

  // 转发时保留原写请求号以支持目标去重。
  void do_proxy_write(OpRequestRef op, ObjectContextRef obc = NULL);
  // 远端提交后根据登记状态完成原写回复。
  void finish_proxy_write(hobject_t oid, ceph_tid_t tid, int r);
  // 撤销写代理时阻止迟到回调再次应答。
  void cancel_proxy_write(ProxyWriteOpRef pwop, std::vector<ceph_tid_t> *tids);

  friend struct C_ProxyWrite_Commit;

  // -- chunkop --
  // 清单变更按块是否已存在选择不同引用操作。
  enum class refcount_t {
    // 对已经存在的块增加引用。
    INCREMENT_REF,
    // 清单解除依赖时减去对应引用。
    DECREMENT_REF,
    // 首次写入可创建块，内容已有时复用并取得引用。
    CREATE_OR_GET_REF,
  };
  // 针对清单缺块决定代理读取还是走完整对象处理。
  void do_proxy_chunked_op(OpRequestRef op, const hobject_t& missing_oid,
			   ObjectContextRef obc, bool write_ordered);
  // 用子操作下标及字节范围把分块结果放回原请求。
  void do_proxy_chunked_read(OpRequestRef op, ObjectContextRef obc, int op_index,
			     uint64_t chunk_index, uint64_t req_offset, uint64_t req_length,
			     uint64_t req_total_len, bool write_ordered);
  // 检查各读区间能否由清单中需要代理的块覆盖。
  bool can_proxy_chunked_read(OpRequestRef op, ObjectContextRef obc);
  // 从给定逻辑偏移开始按批次并行读取清单分块。
  void _copy_some_manifest(ObjectContextRef obc, CopyOpRef cop, uint64_t start_offset);
  // 按块偏移核对事务并汇合结果，整批结束后才继续。
  void process_copy_chunk_manifest(hobject_t oid, ceph_tid_t tid, int r, uint64_t offset);
  // 分块提升完成时把拼好的数据交回目标对象。
  void finish_promote_manifest(int r, CopyResults *results, ObjectContextRef obc);
  // 对象状态改变后撤销其旧代理并重排原请求。
  void cancel_and_requeue_proxy_ops(hobject_t oid);
  // 撤销在途清单操作时一并收集各块的远端请求号。
  void cancel_manifest_ops(bool requeue, std::vector<ceph_tid_t> *tids);
  // 为源对象向目标块发起引用操作，创建块时可附数据。
  ceph_tid_t refcount_manifest(hobject_t src_soid, hobject_t tgt_soid, refcount_t type,
			      Context *cb, std::optional<bufferlist> chunk);
  // 移除清单时计算应从各块扣除的引用。
  void dec_all_refcount_manifest(const object_info_t& oi, OpContext* ctx);
  // 按引用增减记录向相应块发起减引用请求。
  void dec_refcount(const hobject_t& soid, const object_ref_delta_t& refs);
  // 从清单中调整被本次改写覆盖的块关系。
  void update_chunk_map_by_dirty(OpContext* ctx);
  // 只释放因改写而不再需要的块引用。
  void dec_refcount_by_dirty(OpContext* ctx);
  // 查找前一个克隆以比较相邻版本的块关系。
  ObjectContextRef get_prev_clone_obc(ObjectContextRef obc);
  // 需要相邻克隆参与引用计算时先检查其可用性。
  bool recover_adjacent_clones(ObjectContextRef obc, OpRequestRef op);
  // 遇到不可读邻居就挂起原请求并返回其快照编号，否则返回默认值。
  snapid_t do_recover_adjacent_clones(ObjectContextRef obc, OpRequestRef op);
  // 分别交回快照顺序中较小和较大的相邻对象。
  void get_adjacent_clones(ObjectContextRef src_obc, 
			   ObjectContextRef& _l, ObjectContextRef& _g);
  // 设置新清单前为新增依赖申请引用。
  bool inc_refcount_by_set(OpContext* ctx, object_manifest_t& tgt,
			   OSDOp& osd_op);
  // 按内容划分对象，分别保存块描述和对应字节数据。
  int do_cdc(const object_info_t& oi, std::map<uint64_t, chunk_info_t>& chunk_map,
	     std::map<uint64_t, bufferlist>& chunks);
  // 启动内容去重写入，和按请求号消除重试是两条独立路径。
  int start_dedup(OpRequestRef op, ObjectContextRef obc);
  // 根据块内容生成指纹对象标识，连同计算状态返回。
  std::pair<int, hobject_t> get_fpoid_from_chunk(const hobject_t soid, bufferlist& chunk);
  // 以偏移和事务号归并去重块结果，确认后再更新清单。
  int finish_set_dedup(hobject_t oid, int r, ceph_tid_t tid, uint64_t offset);
  // 等清单所需引用操作结束后继续原设置请求。
  int finish_set_manifest_refcount(hobject_t oid, int r, ceph_tid_t tid, uint64_t offset);

  friend struct C_ProxyChunkRead;
  friend class PromoteManifestCallback;
  friend struct C_CopyChunk;
  friend struct RefCountCallback;
  friend struct C_SetDedupChunks;
  friend struct C_SetManifestRefCountDone;
  friend struct SetManifestFinisher;
  friend struct C_Migrate;
  friend struct C_PoolMigrationReservationCallback;

public:
  // 根据池布局及纠删码配置创建后端，并接入共享区间缓存。
  PrimaryLogPG(OSDService *o, OSDMapRef curmap,
	       const PGPool &_pool,
	       const std::map<std::string,std::string>& ec_profile,
	       spg_t p,
               ECExtentCache::LRU &ec_extent_cache_lru);
  // PG 析构时结束本实例持有的后端和状态机生命周期。
  ~PrimaryLogPG() override;

  void do_command(
    std::string_view prefix,
    const cmdmap_t& cmdmap,
    const ceph::buffer::list& idata,
    asok_finisher on_finish) override;

  // 清除对象上下文缓存，使后续查找重新加载。
  void clear_cache() override;
  int get_cache_obj_count() override {
    return object_contexts.get_count();
  }
  // 按 PG 标识散列到本 OSD 的工作分片，与纠删码分片号分开。
  unsigned get_pg_shard() const {
    return info.pgid.hash_to_shard(osd->get_num_shards());
  }
  // 通过 PG 请求分派检查后，客户端对象操作由 do_op 选择执行方式。
  void do_request(
    OpRequestRef& op,
    ThreadPool::TPHandle &handle) override;
  // 仅允许纠删码优化且包含对象类调用的请求需要此协程路径。
  bool should_use_coroutine(MOSDOp* m);
  /// unwind a suspended coroutine op, free its stack and its OpContext
  // 后端取消读之前先展开挂起协程，避免重复关闭同一上下文。
  void stop_coroutine();
  // 写或缓存请求命中历史请求号时，已提交的复用原结果，其余按版本等待落盘。
  void do_op_impl(OpRequestRef op, ThreadPool::TPHandle *handle = nullptr);
  // 解码后选择直接执行或协程执行，已有协程在途时后续请求先排队。
  void do_op(OpRequestRef& op, ThreadPool::TPHandle *handle = nullptr);
  // 清除活动协程状态，让等待请求重新参与调度。
  void on_coroutine_complete();
  // 可将错误或无变化写的结果单独记入日志，完成方接管原回复以便确认后发送。
  void record_write_error(OpRequestRef op, const hobject_t &soid,
			  MOSDOpReply *orig_reply, int r,
			  OpContext *ctx_for_op_returns=nullptr);
  // 枚举等 PG 级操作不要求先定位单个目标对象。
  void do_pg_op(OpRequestRef op, ThreadPool::TPHandle *handle = nullptr);
  // 交换回填区间中的对象及版本，供主分片比较差异。
  void do_scan(
    OpRequestRef op,
    ThreadPool::TPHandle &handle);
  // 按回填消息更新进度并处理完成确认。
  void do_backfill(OpRequestRef op);
  // 副本按主分片给出的移除列表删除多余对象。
  void do_backfill_remove(OpRequestRef op);

  // 将客户端确认范围裁到本 PG 边界后交给会话。
  void handle_backoff(OpRequestRef& op);

  // 将克隆裁剪和头对象快照集合更新放入同一上下文。
  int add_trim_to_ctx(OpContext *ctx, const hobject_t &coid, snapid_t snap_to_trim,
                      ObjectContextRef obc, ObjectContextRef head_obc,
                      int64_t src_pool = -1);
  // 首个对象取锁失败可进入等锁状态，已有在途裁剪时先等复制。
  int trim_object(bool first, const hobject_t &coid, snapid_t snap_to_trim,
                  OpContextUPtr *ctxp);
  // 工作线程按排队代次把裁剪工作送回状态机。
  void snap_trimmer(epoch_t e) override;
  // 调度条件变化后触发一次裁剪资格检查。
  void kick_snap_trim() override;
  // 校验结束时通知等待校验的裁剪状态。
  void snap_trimmer_scrub_complete() override;
  // 按序执行复合请求，重入时按子操作下标消费已保存结果。
  int do_osd_ops(OpContext *ctx, std::vector<OSDOp>& ops);

  // 读取旧式映射对象并分离头部和键值内容。
  int _get_tmap(OpContext *ctx, ceph::buffer::list *header, ceph::buffer::list *vals);
  // 在同一操作中将旧式映射转换为对象映射。
  int do_tmap2omap(OpContext *ctx, unsigned flags);
  // 按输入指令合并旧式映射的键值变更。
  int do_tmapup(OpContext *ctx, ceph::buffer::list::const_iterator& bp, OSDOp& osd_op);
  // 无法按顺序直接合并时解码完整映射再执行更新。
  int do_tmapup_slow(OpContext *ctx, ceph::buffer::list::const_iterator& bp, OSDOp& osd_op, ceph::buffer::list& bl);

  // 将已记录的观察、断开、通知和确认落实到连接及观察者。
  void do_osd_op_effects(OpContext *ctx, const ConnectionRef& conn);
  // 分发对象类子请求并保留原上下文，等结果汇合后继续。
  int start_cls_gather(OpContext *ctx, std::map<std::string, bufferlist> *src_objs, const std::string& pool,
		       const char *cls, const char *method, bufferlist& inbl);

  // 结束指定对象的恢复跟踪并释放所持上下文。
  void release_recovering(const hobject_t &oid);
  // 结合排空状态区分可重试与致命错误，旧区间完成还需单独收尾。
  void handle_pool_migration_copy_failure(hobject_t oid, int r, bool stale = false);
  /// true if soid is in the range of objects whose migration is in progress
  // 有复制在途且对象落在水位至最后启动头对象之间时才阻塞。
  bool is_pool_migration_in_progress(const hobject_t& soid) const;
  /// requeue blocked writes for objects that have left that range
  // 重新检查每个等待对象，只放行已离开在途区间的写。
  void kick_pool_migration_blocked_writes();
  /// drop heads from pool_migrations_in_flight that no outstanding op will drain
  // 清除没有后续回调可负责移除的头对象，避免排空永久等待。
  void drop_pool_migration_heads_without_ops();
  // 根据停止原因选择重试、暂停、终止或重新扫描。
  void handle_pool_migration_quiesce_complete();

  // 协调头对象和克隆的复制进度，满足条件后才删源头对象。
  void pool_migration_source_start_delete_head(hobject_t oid);
  // 登记复制成功后仍需执行的源端删除。
  void pool_migration_source_start_delete(hobject_t oid);
  // 取迁移写锁失败返回假并保留待删记录，取到锁才构造删除事务。
  bool pool_migration_source_delete(hobject_t oid);
  // 重新尝试此前未获得对象写锁的源删除。
  void pool_migration_source_delete_pending();
  // 解锁路径只调度删除重试，避免在释放锁时递归执行删除。
  void queue_pool_migration_source_deletes();
  // 按来源清理水位起的旧复制和数据，仍有保留克隆的头对象需跳过。
  void pool_migration_target_delete(const pg_t& source_pg, const hobject_t& watermark,
                                    HBHandle *handle = nullptr);

private:
  int do_scrub_ls(const MOSDOp *op, OSDOp *osd_op);
  // 接口声明接受源和目标对象标识，供两者关系检查。
  bool check_src_targ(const hobject_t& soid, const hobject_t& toid) const;

  // 用递增序号区分同一目标的不同临时副本。
  uint64_t temp_seq; ///< last id for naming temp objects
  /// generate a new temp object name
  // 为多段复制生成可独立写入的临时对象标识。
  hobject_t generate_temp_object(const hobject_t& target);
  /// generate a new temp object name (for recovery)
  // 恢复临时对象还需区分目标版本。
  hobject_t get_temp_recovery_object(const hobject_t& target,
				     eversion_t version) override;
public:
  // 向调用方提供本 PG 的存储集合标识。
  coll_t get_coll() {
    return coll;
  }
  // 在同一事务中创建子集合、划分对象并初始化子 PG 元数据。
  void split_colls(
    spg_t child,
    int split_bits,
    int seed,
    const pg_pool_t *pool,
    ObjectStore::Transaction &t) override {
    // 由子 PG 及分片身份确定目标集合。
    coll_t target = coll_t(child);
    // 先创建接收集合，拆分操作才能向其分配对象。
    create_pg_collection(t, child, split_bits);
    // 按分裂位数和种子从当前集合划出匹配对象。
    t.split_collection(
      coll,
      split_bits,
      seed,
      target);
    // 把子 PG 的磁盘初始化一并交给当前事务。
    init_pg_ondisk(t, child, pool);
  }
private:

  // 工作队列轮到该 PG 时通知状态机执行一批裁剪。
  struct DoSnapWork : boost::statechart::event< DoSnapWork > {
    DoSnapWork() : boost::statechart::event < DoSnapWork >() {}
  };
  // 新的裁剪机会只触发条件检查，不能直接越过预留。
  struct KickTrim : boost::statechart::event< KickTrim > {
    KickTrim() : boost::statechart::event < KickTrim >() {}
  };
  // 本批在途对象全部成功退出复制队列后发出。
  struct RepopsComplete : boost::statechart::event< RepopsComplete > {
    RepopsComplete() : boost::statechart::event < RepopsComplete >() {}
  };
  // 校验结束使等待互斥条件的裁剪可以重新检查资格。
  struct ScrubComplete : boost::statechart::event< ScrubComplete > {
    ScrubComplete() : boost::statechart::event < ScrubComplete >() {}
  };
  // 对象锁释放时通知此前因写锁冲突停下的裁剪。
  struct TrimWriteUnblocked : boost::statechart::event< TrimWriteUnblocked > {
    TrimWriteUnblocked() : boost::statechart::event < TrimWriteUnblocked >() {}
  };
  // 区间重置时退出当前裁剪并撤销关联等待。
  struct Reset : boost::statechart::event< Reset > {
    Reset() : boost::statechart::event< Reset >() {}
  };
  // 调度器授予裁剪额度后才选择本轮快照。
  struct SnapTrimReserved : boost::statechart::event< SnapTrimReserved > {
    SnapTrimReserved() : boost::statechart::event< SnapTrimReserved >() {}
  };
  // 批次间隔结束，允许重新评估是否继续。
  struct SnapTrimTimerReady : boost::statechart::event< SnapTrimTimerReady > {
    SnapTrimTimerReady() : boost::statechart::event< SnapTrimTimerReady >() {}
  };

  struct NotTrimming;
  // 每个 PG 独立推进快照裁剪，初始处于空闲状态。
  struct SnapTrimmer : public boost::statechart::state_machine< SnapTrimmer, NotTrimming > {
    // 通过所属 PG 访问裁剪队列、地图及对象锁。
    PrimaryLogPG *pg;
    // 状态机嵌入所属 PG，异步回调另行持有强引用。
    explicit SnapTrimmer(PrimaryLogPG *pg) : pg(pg) {}
    void log_enter(const char *state_name);
    void log_exit(const char *state_name, utime_t duration);
    // 要求 PG 干净、有待裁剪快照且不与校验和迁移冲突。
    bool permit_trim();
    // 各等待状态恢复时需要同时检查本地资格和集群开关。
    bool can_trim() {
      return
	// 先检查当前 PG 是否仍具备裁剪条件。
	permit_trim() &&
	// 地图禁止快照裁剪时，即使已取得额度也要停下。
	!pg->get_osdmap()->test_flag(CEPH_OSDMAP_NOSNAPTRIM);
    }
  } snap_trimmer_machine;

  struct WaitReservation;
  // 所有持有或等待裁剪额度的子状态共用退出清理。
  struct Trimming : boost::statechart::state< Trimming, SnapTrimmer, WaitReservation >, NamedState {
    typedef boost::mpl::list <
      // 裁剪已经启动时忽略重复触发。
      boost::statechart::custom_reaction< KickTrim >,
      // 重置直接返回空闲态，连同子状态一起退出。
      boost::statechart::transition< Reset, NotTrimming >
      > reactions;

    // 每个已提交对象在成功回调中移除，最后一个负责推进状态机。
    std::set<hobject_t> in_flight;
    // 获得预留后从裁剪队列取出本轮快照编号。
    snapid_t snap_to_trim;

    // 进入外层状态后先等待调度额度。
    explicit Trimming(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "Trimming") {
      context< SnapTrimmer >().log_enter(state_name);
      // 进入时必须满足本地资格，不能带着冲突工作开始。
      ceph_assert(context< SnapTrimmer >().permit_trim());
      // 新轮次不能继承旧批次的待完成对象。
      ceph_assert(in_flight.empty());
    }
    // 正常结束和重置共用额度及状态清理。
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
      auto *pg = context< SnapTrimmer >().pg;
      // 无论正在申请还是已经获准，都撤销此 PG 的预留。
      pg->osd->snap_reserver.cancel_reservation(pg->get_pgid());
      // 退出整个裁剪阶段才清除活跃标记。
      pg->state_clear(PG_STATE_SNAPTRIM);
      // 同步发布退出后的 PG 状态。
      pg->publish_stats_to_osd();
    }
    // 活跃轮次不因重复触发再申请一份额度。
    boost::statechart::result react(const KickTrim&) {
      return discard_event();
    }
  };

  /* SnapTrimmerStates */
  // 两批复制之间按配置等待，保留外层裁剪状态。
  struct WaitTrimTimer : boost::statechart::state< WaitTrimTimer, Trimming >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< SnapTrimTimerReady >
      > reactions;
    // 保存尚未触发的定时事件，提前退出时用它撤销等待。
    Context *wakeup = nullptr;
    // 进入等待时只安排一次唤醒。
    explicit WaitTrimTimer(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "Trimming/WaitTrimTimer") {
      context< SnapTrimmer >().log_enter(state_name);
      // 上一批必须已经排空，定时器不能替代复制确认。
      ceph_assert(context<Trimming>().in_flight.empty());
      // 定时回调跨越状态生命周期，需自行保留 PG 及排队代次。
      struct OnTimer : Context {
	// 强引用避免定时器触发前 PG 已销毁。
	PrimaryLogPGRef pg;
	// 记录排队时地图代次以识别重置。
	epoch_t epoch;
	// 创建时同时固定回调目标和有效性检查基准。
	OnTimer(PrimaryLogPGRef pg, epoch_t epoch) : pg(pg), epoch(epoch) {}
	// 定时器线程必须重新进入 PG 的同步范围。
	void finish(int) override {
	  // 与重置和其他状态机事件串行处理。
	  pg->lock();
	  // 旧区间排出的唤醒不得推动新一轮裁剪。
	  if (!pg->pg_has_reset_since(epoch))
	    // 检查通过后才向当前状态投递到期事件。
	    pg->snap_trimmer_machine.process_event(SnapTrimTimerReady());
	  // 即使事件因重置被忽略也要释放 PG 锁。
	  pg->unlock();
	}
      };
      auto *pg = context< SnapTrimmer >().pg;
      // 读取两轮裁剪之间的等待秒数。
      float osd_snap_trim_sleep = pg->osd->osd->get_osd_snap_trim_sleep();
      // 只有正延时才需要真实定时器。
      if (osd_snap_trim_sleep > 0) {
	// 与同一睡眠定时器的取消操作互斥。
	std::lock_guard l(pg->osd->sleep_lock);
	// 保存定时器返回的句柄，供提前退出时取消。
	wakeup = pg->osd->sleep_timer.add_event_after(
	  osd_snap_trim_sleep,
	  new OnTimer{pg, pg->get_osdmap_epoch()});
      } else {
	// 无延时也通过事件切换状态，避免在构造期间直接跳转。
	post_event(SnapTrimTimerReady());
      }
    }
    // 超时之外的退出路径也要撤销遗留唤醒。
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
      auto *pg = context< SnapTrimmer >().pg;
      // 正常到期已清空句柄，无需再次取消。
      if (wakeup) {
	// 在管理此定时器的锁内执行撤销。
	std::lock_guard l(pg->osd->sleep_lock);
	// 取消尚未交付的事件，防止退出后再次唤醒。
	pg->osd->sleep_timer.cancel_event(wakeup);
	// 作废本状态保存的定时器句柄。
	wakeup = nullptr;
      }
    }
    // 收到唤醒后按最新条件决定下一批能否开始。
    boost::statechart::result react(const SnapTrimTimerReady &) {
      // 先解除对已交付事件的跟踪，退出时不能再取消它。
      wakeup = nullptr;
      // 等待期间可能启动校验或设置禁裁标记。
      if (!context< SnapTrimmer >().can_trim()) {
	// 先排入重新检查事件，退出后再按空闲态规则处理。
	post_event(KickTrim());
	// 退出外层裁剪并归还预留。
	return transit< NotTrimming >();
      } else {
	// 资格仍有效时将下一批交给工作队列。
	return transit< AwaitAsyncWork >();
      }
    }
  };

  // 首个对象写锁冲突时等待解锁，避免忙循环。
  struct WaitRWLock : boost::statechart::state< WaitRWLock, Trimming >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< TrimWriteUnblocked >
      > reactions;
    // 等锁状态依赖对象锁管理器发出的解除阻塞事件。
    explicit WaitRWLock(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "Trimming/WaitRWLock") {
      context< SnapTrimmer >().log_enter(state_name);
      // 有在途复制时应先等待那批复制结束。
      ceph_assert(context<Trimming>().in_flight.empty());
    }
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
    }
    // 锁释放只提供重试机会，不代表已经拿到写锁。
    boost::statechart::result react(const TrimWriteUnblocked&) {
      // 此时可能已不满足裁剪前提。
      if (!context< SnapTrimmer >().can_trim()) {
	// 资格变化时退回空闲态重新判断。
	post_event(KickTrim());
	return transit< NotTrimming >();
      } else {
	// 重新排工作，由实际裁剪路径再尝试取锁。
	return transit< AwaitAsyncWork >();
      }
    }
  };

  // 已发出一批裁剪事务，等其成功回调清空在途集合。
  struct WaitRepops : boost::statechart::state< WaitRepops, Trimming >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< RepopsComplete >
      > reactions;
    // 本轮暂不扫描更多对象，以免重复处理尚未完成的映射。
    explicit WaitRepops(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "Trimming/WaitRepops") {
      context< SnapTrimmer >().log_enter(state_name);
      // 没有在途对象就不会再有复制完成事件。
      ceph_assert(!context<Trimming>().in_flight.empty());
    }
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
    }
    // 最后一笔复制成功后决定是否保留本轮预留。
    boost::statechart::result react(const RepopsComplete&) {
      // 本批运行期间可能出现新的校验或迁移限制。
      if (!context< SnapTrimmer >().can_trim()) {
	// 条件失效时安排从空闲状态重新检查。
	post_event(KickTrim());
	return transit< NotTrimming >();
      } else {
	// 正常进入批次间隔，避免无间隔连续提交。
	return transit< WaitTrimTimer >();
      }
    }
  };

  // 等待 OSD 工作队列调度，实际处理时再次核对资格。
  struct AwaitAsyncWork : boost::statechart::state< AwaitAsyncWork, Trimming >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< DoSnapWork >
      > reactions;
    // 按平均对象大小估算调度代价并排入裁剪工作。
    explicit AwaitAsyncWork(my_context ctx);
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
    }
    // 逐个准备裁剪事务，按有无在途工作决定等锁、等复制或结束。
    boost::statechart::result react(const DoSnapWork&);
  };

  // 预留阶段置于裁剪内部，使重置也能触发外层额度清理。
  struct WaitReservation : boost::statechart::state< WaitReservation, Trimming >, NamedState {
    /* WaitReservation is a sub-state of trimming simply so that exiting Trimming
     * always cancels the reservation */
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< SnapTrimReserved >
      > reactions;
    // 预留回调可能晚于状态退出到达，需能识别已撤销申请。
    struct ReservationCB : public Context {
      // 即使等待状态已退出，回调仍持有可加锁的 PG。
      PrimaryLogPGRef pg;
      // 由退出路径在 PG 锁内标记，完成方在同一锁内读取。
      bool canceled;
      // 刚申请的回调允许投递一次授予事件。
      explicit ReservationCB(PrimaryLogPG *pg) : pg(pg), canceled(false) {}
      // 调度器通知到达时先与退出路径同步。
      void finish(int) override {
	// 将检查取消和推进状态机放在同一临界区。
	pg->lock();
	// 已退出等待状态的旧授予不能启动新批次。
	if (!canceled)
	  // 仍在等待时通知状态机选择快照并调度工作。
	  pg->snap_trimmer_machine.process_event(SnapTrimReserved());
	// 交付或忽略事件后都结束本次锁保护。
	pg->unlock();
      }
      // 退出方只使回调失效，调度额度由外层状态归还。
      void cancel() {
	// 调用方必须已经持有与完成方相同的 PG 锁。
	ceph_assert(pg->is_locked());
	// 同一个申请不能重复撤销。
	ceph_assert(!canceled);
	// 使已经排队但尚未取得锁的回调跳过事件投递。
	canceled = true;
      }
    };
    // 仅在尚未消费授予事件时保留可取消的回调指针。
    ReservationCB *pending = nullptr;

    // 开始申请调度额度并公布等待状态。
    explicit WaitReservation(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "Trimming/WaitReservation") {
      context< SnapTrimmer >().log_enter(state_name);
      // 申请新额度之前不应已有裁剪复制。
      ceph_assert(context<Trimming>().in_flight.empty());
      auto *pg = context< SnapTrimmer >().pg;
      // 先保存回调地址，确保提前退出时能够标记取消。
      pending = new ReservationCB(pg);
      // 按 PG 标识排队申请额度，后续由回调通知结果。
      pg->osd->snap_reserver.request_reservation(
	pg->get_pgid(),
	pending,
	0);
      // 区分等待额度与已开始裁剪的 PG。
      pg->state_set(PG_STATE_SNAPTRIM_WAIT);
      // 发布等待状态使调度进度可见。
      pg->publish_stats_to_osd();
    }
    // 收到授予先清空待处理指针，复查资格后选取队首快照。
    boost::statechart::result react(const SnapTrimReserved&);
    // 获准和中途撤销都必须清除等待标记。
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
      // 正常授予已解除关联，只有提前退出还需要取消。
      if (pending)
	// 在 PG 锁保护下使未消费的回调失效。
	pending->cancel();
      // 退出后不再保留调度器持有的回调地址。
      pending = nullptr;
      auto *pg = context< SnapTrimmer >().pg;
      // 等待结束后清掉预留等待标志。
      pg->state_clear(PG_STATE_SNAPTRIM_WAIT);
      // 同时清除上轮遗留的裁剪错误状态。
      pg->state_clear(PG_STATE_SNAPTRIM_ERROR);
      // 将两个标记的变化一并发布。
      pg->publish_stats_to_osd();
    }
  };

  // 校验排队或运行期间先等待校验结束，不占用裁剪额度。
  struct WaitScrub : boost::statechart::state< WaitScrub, SnapTrimmer >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< ScrubComplete >,
      boost::statechart::custom_reaction< KickTrim >,
      // 重置直接放弃旧区间的校验等待。
      boost::statechart::transition< Reset, NotTrimming >
      > reactions;
    explicit WaitScrub(my_context ctx)
      : my_base(ctx),
	NamedState(nullptr, "WaitScrub") {
      context< SnapTrimmer >().log_enter(state_name);
    }
    void exit() {
      context< SnapTrimmer >().log_exit(state_name, enter_time);
    }
    // 校验结束后重新检查整个启动条件。
    boost::statechart::result react(const ScrubComplete&) {
      // 让空闲态处理新的启动事件。
      post_event(KickTrim());
      return transit< NotTrimming >();
    }
    // 等待校验期间重复触发不能绕过校验互斥。
    boost::statechart::result react(const KickTrim&) {
      return discard_event();
    }
  };

  // 空闲态按角色、活跃性、迁移、集群开关及校验状态选择去向。
  struct NotTrimming : boost::statechart::state< NotTrimming, SnapTrimmer >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< KickTrim >,
      boost::statechart::transition< Reset, NotTrimming >
      > reactions;
    explicit NotTrimming(my_context ctx);
    void exit();
    // 只有满足启动条件的主分片才会申请额度或等待校验。
    boost::statechart::result react(const KickTrim&);
  };

  // 头对象驱逐前检查克隆，缺失、仍存在或复制中均返回忙。
  int _verify_no_head_clones(const hobject_t& soid,
			     const SnapSet& ss);
  // return true if we're creating a local object, false for a
  // whiteout or no change.
  // 新建对象或清除删除占位，可只更新工作状态而省去创建指令。
  void maybe_create_new_object(OpContext *ctx, bool ignore_transaction=false);
  // 按缓存和迁移语义决定实际删除还是保留删除占位。
  int _delete_oid(OpContext *ctx, bool no_whiteout, bool try_no_whiteout, bool pool_migration=false);
  // 定位回滚快照，必要时等待对应克隆可用。
  int _rollback_to(OpContext *ctx, OSDOp& op);
  // 已取得回滚来源后把恢复内容和元数据写入本次事务。
  void _do_rollback_to(OpContext *ctx, ObjectContextRef rollback_to,
				    OSDOp& op);
public:
  // 查本地日志缺失表，区别于对象本来就不存在。
  bool is_missing_object(const hobject_t& oid) const;
  // 可读性同时受本地缺失和参与分片能否提供数据约束。
  bool is_unreadable_object(const hobject_t &oid) const {
    // 本地已知缺失时直接判不可读。
    return is_missing_object(oid) ||
      // 否则还需当前服务集合能满足读取要求。
      !recovery_state.get_missing_loc().readable_with_acting(
	oid, get_actingset());
  }
  // 一并检查头对象及克隆，避免只看请求中的快照号。
  bool is_missing_any_head_or_clone_of(const hobject_t &hoid) {
    return recovery_state.is_missing_any_head_or_clone_of(hoid);
  }
  // 对确需恢复且未在恢复的对象尝试提前调度。
  void maybe_kick_recovery(const hobject_t &soid);
  // 按不可读对象登记请求，等待数据重新可用。
  void wait_for_unreadable_object(const hobject_t& oid, OpRequestRef op);
  // 可读性恢复时处理此前按该对象挂起的操作。
  void finish_unreadable_object(const hobject_t oid);

  // 查询清单所指指纹对象的引用数量。
  int get_manifest_ref_count(ObjectContextRef obc, std::string& fp_oid, OpRequestRef op);

  // 可读期限失效时副本可返回重试，主分片将请求排入可读等待队列。
  bool check_laggy(OpRequestRef& op);
  // 重排时仍处于等待或滞后状态的请求放回队首。
  bool check_laggy_requeue(OpRequestRef& op);
  // 重新评估可读期限，符合条件后再放行等待请求。
  void recheck_readable() override;

  // 判断指定分片是否需要按回填边界限制发送。
  bool is_backfill_target(pg_shard_t osd) const {
    return recovery_state.is_backfill_target(osd);
  }
  // 提供当前回填目标集合，供区间比较选择对端。
  const std::set<pg_shard_t> &get_backfill_targets() const {
    return recovery_state.get_backfill_targets();
  }
  // 判断对端是否按异步恢复规则接收写入。
  bool is_async_recovery_target(pg_shard_t peer) const {
    return recovery_state.is_async_recovery_target(peer);
  }
  // 遍历异步恢复目标时使用恢复状态机维护的集合。
  const std::set<pg_shard_t> &get_async_recovery_targets() const {
    return recovery_state.get_async_recovery_targets();
  }
  // 检查对象缺失副本或处于回填范围，决定写是否需等待。
  bool is_degraded_or_backfilling_object(const hobject_t& oid);
  // 单独判断异步恢复目标上的缺失情况。
  bool is_degraded_on_async_recovery_target(const hobject_t& soid);
  // 把依赖副本恢复的操作挂在对应对象上。
  void wait_for_degraded_object(const hobject_t& oid, OpRequestRef op);

  // 缓存满时记录受阻对象，空间释放后再试写入。
  void block_write_on_full_cache(
    const hobject_t& oid, OpRequestRef op);
  // 主副本修复要求 PG 干净，未满足时先挂起原读。
  void block_for_clean(
    const hobject_t& oid, OpRequestRef op);
  // 回滚需要提升快照时阻塞头对象后续写入。
  void block_write_on_snap_rollback(
    const hobject_t& oid, ObjectContextRef obc, OpRequestRef op);
  // 保存头对象对降级快照的依赖，以便后续写等待同一克隆。
  void block_write_on_degraded_snap(const hobject_t& oid, OpRequestRef op);
  // 不可读快照会阻塞相关头对象写，直到可读性恢复。
  void block_write_on_unreadable_snap(const hobject_t& snap, OpRequestRef op);

  // 查询已有头对象上下文，只有确实挂起请求才返回真。
  bool maybe_await_blocked_head(const hobject_t &soid, OpRequestRef op);
  // 复制等长操作阻塞对象时保存原请求。
  void wait_for_blocked_object(const hobject_t& soid, OpRequestRef op);
  // 对象解除阻塞时唤醒依赖其上下文的请求。
  void kick_object_context_blocked(ObjectContextRef obc);
  // 按对象标识找回等待队列并重新调度。
  void requeue_op_blocked_by_object(const hobject_t &soid);

  // 降级或回填期间日志过长时尝试优先恢复最旧缺失对象。
  void maybe_force_recovery();

  // 按选定的丢失处理方式更新无法找到的对象，异步通知完成。
  void mark_all_unfound_lost(
    int what,
    asok_finisher on_finish);
  // 从可用副本中选择可回退到的最新版本。
  eversion_t pick_newest_available(const hobject_t& oid);

  // 副本合并日志及缺失更新，完成回调在 PG 锁内确认未重置才回复。
  void do_update_log_missing(
    OpRequestRef &op);

  // 按事务号和分片身份消除等待项，重复确认不能替其他分片完成。
  void do_update_log_missing_reply(
    OpRequestRef &op);

  // 不再担任主分片时停止积累本轮访问集合。
  void plpg_on_role_change() override;
  // 池模式变化后重新检查缓存满等待者，并刷新访问跟踪和代理配置。
  void plpg_on_pool_change() override;
  // 关闭仍在异步读队列中的上下文，归还其对象锁。
  void clear_async_reads();
  // 区间变化先停止协程，按当前角色中止或重排旧复制。
  void on_change(ObjectStore::Transaction &t) override;
  // 主副本共用激活后的恢复准备和迁移区间初始化。
  void _on_activate_committed(HBHandle *handle);
  // 副本在激活提交后进入公共处理路径。
  void on_activate_committed(HBHandle *handle) override;
  // 主分片完成激活后按缺失情况决定是否启动恢复。
  void on_activate_complete(HBHandle *handle) override;
  // 刷新完成后重排等待者，未完成对等或已非主分片时要求对象缓存为空。
  void on_flushed() override;
  // 移除前先关闭在途工作，事务提交后再继续删除。
  void on_removal(ObjectStore::Transaction &t) override;
  // 关闭时先展开协程再取消后端操作，旧复制不再重排。
  void on_shutdown() override;
  // 通过 OSD 检查是否已经达到保护性满盘阈值。
  bool check_failsafe_full() override;
  // 副本写入时由校验器判断对应对象是否仍受阻塞。
  bool maybe_preempt_replica_scrub(const hobject_t& oid) override;
  // 向纠删码后端提供本 PG 的监听接口。
  struct ECListener *get_eclistener() override;
  // 允许对端缺失信息尚未建立，调用者需区分空指针与空缺失表。
  const pg_missing_const_i * maybe_get_shard_missing(
    pg_shard_t peer) const {
    // 查询主分片时使用本地日志的缺失追踪器。
    if (peer == primary_shard()) {
      return &get_local_missing();
    } else {
      // 其他分片按完整对端身份查表。
      std::map<pg_shard_t, pg_missing_t>::const_iterator i =
        get_shard_missing().find(peer);
      // 尚未取得对端记录时返回空指针，不能据此宣称完整。
      if (i == get_shard_missing().end()) {
        return nullptr;
      } else {
        // 返回表内记录的借用地址，不能跨越记录失效继续访问。
        return &(i->second);
      }
    }
  }
  // 副本读错或纠删码直读错误返回重试，复制池主分片可启动修复。
  int rep_repair_primary_object(const hobject_t& soid, OpContext *ctx);

  // attr cache handling
  // 把单个属性更新记入目标对象的事务。
  void setattr_maybe_cache(
    ObjectContextRef obc,
    PGTransaction *t,
    const std::string &key,
    ceph::buffer::list &val);
  // 将多项属性变更一起交给事务执行。
  void setattrs_maybe_cache(
    ObjectContextRef obc,
    PGTransaction *t,
    std::map<std::string, ceph::buffer::list, std::less<>> &attrs);
  // 属性删除和对象数据更新共用事务边界。
  void rmattr_maybe_cache(
    ObjectContextRef obc,
    PGTransaction *t,
    const std::string &key);
  /** 
   * getattr_maybe_cache 
   *
   * Populates val (if non-null) with the value of the attr with the specified key. 
   * Returns -ENOENT if object does not exist, -ENODATA if the object exists, 
   * but the specified key does not. 
   */
  // 纠删码池查属性缓存，区分对象不存在和对象存在但缺少指定键。
  int getattr_maybe_cache(
    ObjectContextRef obc,
    const std::string &key,
    ceph::buffer::list *val);
  // 从缓存或后端读取后只交回用户属性，并去除内部名称前缀。
  int getattrs_maybe_cache(
    ObjectContextRef obc,
    std::map<std::string, ceph::buffer::list, std::less<>> *out);
  int get_internal_versions(const hobject_t& soid,
                            std::map<shard_id_t, eversion_t>* out);
  int get_internal_versions_v2(const hobject_t& soid,
                            std::map<shard_id_t, eversion_t>* out);

public:
  void set_dynamic_perf_stats_queries(
      const std::list<OSDPerfMetricQuery> &queries)  override;
  void get_dynamic_perf_stats(DynamicPerfStats *stats)  override;

private:
  DynamicPerfStats m_dynamic_perf_stats;

};

inline ostream& operator<<(ostream& out, const PrimaryLogPG::RepGather& repop)
{
  out << "repgather(" << &repop
      << " " << repop.v
      << " rep_tid=" << repop.rep_tid
      << " committed?=" << repop.all_committed
      << " r=" << repop.r
      << ")";
  return out;
}

inline ostream& operator<<(ostream& out,
			   const PrimaryLogPG::ProxyWriteOpRef& pwop)
{
  out << "proxywrite(" << &pwop
      << " " << pwop->user_version
      << " pwop_tid=" << pwop->objecter_tid;
  if (pwop->ctx->op)
    out << " op=" << *(pwop->ctx->op->get_req());
  out << ")";
  return out;
}

// 异步提交回调通过侵入式指针保留复制记录。
void intrusive_ptr_add_ref(PrimaryLogPG::RepGather *repop);
// 回调销毁时归还其引用，队列可能仍持有同一记录。
void intrusive_ptr_release(PrimaryLogPG::RepGather *repop);

#endif
