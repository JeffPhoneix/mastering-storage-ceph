// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/shard_services.h"

#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGScan.h"
#include "osd/recovery_types.h"
#include "osd/osd_types.h"

namespace crimson::osd {
class PG;

class PGRecovery;

// 每个 PG 共享一套对象恢复登记和回填协议，数据搬运由池类型决定。
class RecoveryBackend {
public:
  // 同一对象的多个阻塞请求可共享一份恢复状态。
  class WaitForObjectRecovery;
public:
  // 恢复操作的异步结果携带 PG 区间和停机中断条件。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;
  // 在重复、并行和回调边界沿用同一套中断判断。
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  // 借用 PG 及其分片服务，按传入的存储索引选择集合所在后端。
  RecoveryBackend(crimson::osd::PG& pg,
		  crimson::osd::ShardServices& shard_services,
		  crimson::os::CollectionRef coll,
      store_index_t store_index,
		  PGBackend* backend)
    : pg{pg},
      shard_services{shard_services},
      store(shard_services.get_store(store_index)),
      coll{coll},
      backend{backend} {}
  // 允许 PG 通过基类指针释放具体池的恢复实现。
  virtual ~RecoveryBackend() {}

  // 按池类型创建与数据后端匹配的恢复实例。
  static std::unique_ptr<RecoveryBackend> create(
    const pg_pool_t& pool,
    crimson::osd::PG& pg,
    crimson::osd::ShardServices& shard_services,
    crimson::os::CollectionRef coll,
    PGBackend* backend);

  // 返回登记项和是否首次插入，只有首次登记者负责启动恢复。
  std::pair<WaitForObjectRecovery&, bool> add_recovering(const hobject_t& soid) {
    // 以含快照号的对象标识合并并发恢复请求。
    auto [it, added] = recovering.emplace(soid, new WaitForObjectRecovery(pg));
    assert(it->second);
    return {*(it->second), added};
  }
  // 无已知可用来源时，同一对象的请求共用发现通知。
  seastar::future<> add_unfound(const hobject_t &soid) {
    auto [it, added] = unfound.emplace(soid, seastar::shared_promise());
    // 即使已有登记也从原承诺取得新的等待句柄。
    return it->second.get_shared_future();
  }
  // 全局恢复收尾时通知先前因找不到对象而阻塞的请求。
  void found_and_remove(const hobject_t &soid) {
    auto it = unfound.find(soid);
    // 没有此类等待者的普通恢复无需补建承诺。
    if (it != unfound.end()) {
      auto &found_promise = it->second;
      // 先唤醒现有订阅者，再允许后续缺失建立独立等待。
      found_promise.set_value();
      unfound.erase(it);
    }
  }
  // 仅供已登记的恢复路径按对象取回状态。
  WaitForObjectRecovery& get_recovering(const hobject_t& soid) {
    assert(is_recovering(soid));
    return *(recovering.at(soid));
  }
  // 移除表持有的引用，其他阻塞操作仍可能持有等待器。
  void remove_recovering(const hobject_t& soid) {
    recovering.erase(soid);
  }
  // 只判断是否有在途登记，不检查本地对象是否可读。
  bool is_recovering(const hobject_t& soid) const {
    return recovering.count(soid) != 0;
  }
  // 按对象统计恢复项，同一对象的多个目标只算一次。
  uint64_t total_recovering() const {
    return recovering.size();
  }

  // 接收具体后端转交的通用恢复消息，部分应答复用来路连接。
  virtual interruptible_future<> handle_recovery_op(
    Ref<MOSDFastDispatchOp> m,
    crimson::net::ConnectionXcoreRef conn);

  // 调用前须登记等待器，EC 路径派发消息后即可返回，全局完成另看 wait_for_recovered。
  virtual interruptible_future<> recover_object(
    const hobject_t& soid,
    eversion_t need) = 0;

  // 缺失记录指向删除时，先完成本地删除再检查其他副本。
  interruptible_future<> recover_delete(
    const hobject_t& soid,
    eversion_t need);
  // 只将删除传播给尚缺该操作的远端成员。
  interruptible_future<> push_delete(
    const hobject_t& soid,
    eversion_t need);

  // 主端按回填目标生成可能含分片特定版本的扫描区间。
  interruptible_future<PrimaryBackfillInterval> scan_for_backfill_primary(
    const hobject_t from,
    std::int64_t min,
    std::int64_t max,
    const std::set<pg_shard_t> &backfill_targets);

  // 副本每个对象只报告自身版本，返回下一页起点。
  interruptible_future<ReplicaBackfillInterval> scan_for_backfill_replica(
    const hobject_t from,
    std::int64_t min,
    std::int64_t max);

  // 区间中断和后端停止分别通知，枚举仅描述前者。
  enum interrupt_cause_t : uint8_t {
    // 成员区间改变后旧回复无法再满足当前等待。
    INTERVAL_CHANGE,
    // 枚举上界不能作为实际的清理原因。
    MAX
  };
  // 将旧区间临时对象的删除并入 PG 提供的事务。
  void on_peering_interval_change(ceph::os::Transaction& t) {
    clean_up(t, interrupt_cause_t::INTERVAL_CHANGE);
  }

  // 停机时先解除恢复资源，再让派生后端执行额外收尾。
  seastar::future<> stop() {
    // 外部引用可能让等待器活得比 obc_loader 更久，须趁加载器仍在时销毁锁管理器。
    for (auto& [soid, recovery_waiter] : recovering) {
      // release now: obc_loader is destroyed before this backend, so
      // the Manager dtors must not run after it
      recovery_waiter->drop_clone_locks();
      // 让所有已登记阶段收到关闭异常。
      recovery_waiter->stop();
    }
    // 查无来源的请求另存一张表，也必须解除等待。
    for (auto& [soid, promise] : unfound) {
      promise.set_exception(
	crimson::common::system_shutdown_exception());
    }
    // 将派生类的停止完成点返回给 PG。
    return on_stop();
  }

  // 供 PG 检查当前拉取来源并通知需要重试的对象。
  template <typename Func>
  void for_each_recovery_waiter(Func &&f) {
    // 把对象标识和等待器一起交给访问者。
    for (auto &[soid, recovery_waiter] : recovering) {
      std::forward<Func>(f)(soid, recovery_waiter);
    }
  }
protected:
  // 所属 PG 提供成员身份、缺失记录和区间版本。
  crimson::osd::PG& pg;
  // 当前执行分片的服务负责发送恢复消息和启动本地操作。
  crimson::osd::ShardServices& shard_services;
  // 存储索引选择实例，访问封装另按存储所在执行核决定是否跨核。
  crimson::os::BackendStore store;
  // 持有本 PG 集合，供对象读写和事务定位。
  crimson::os::CollectionRef coll;
  // 复用数据后端的元数据读取、对象枚举与临时对象登记。
  PGBackend* backend;

  // 主端为一次拉取保留跨消息的来源、进度及克隆依赖。
  struct pull_info_t {
    // 记录本轮选中的源副本，供发送与来源失效检查。
    pg_shard_t from;
    // 指向本轮缺失的具体对象或快照克隆。
    hobject_t soid;
    // 保存上一个响应推进到的数据字节位置和映射进度。
    ObjectRecoveryProgress recovery_progress;
    // 保存目标版本、大小及需传输或可本地复制的范围。
    ObjectRecoveryInfo recovery_info;
    // 拉取克隆时从对象头取得共享快照集合。
    crimson::osd::ObjectContextRef head_ctx;
    // 首块元数据到达后缓存目标上下文供最后一块加锁。
    crimson::osd::ObjectContextRef obc;
    // 按可用数据字节、映射键和完成对象累计拉取量。
    object_stat_sum_t stat;
    // locks on neighbor clones used as clone-overlap sources
    // 管理器持有选中来源的读锁，重算或拉取结束时释放。
    std::vector<ObjectContextLoader::Manager> clone_locks;
    // 按本地重算的复制范围末端和映射完成位判断，空范围只需等映射。
    bool is_complete() const {
      return recovery_progress.is_complete(recovery_info);
    }
  };

  // 同一对象向多个目标推送时，各自维护独立游标。
  struct push_info_t {
    // 记录最近构造块的结束位置，收到确认后据此续传。
    ObjectRecoveryProgress recovery_progress;
    // 各目标的缺失情况不同，可复用的数据范围也不同。
    ObjectRecoveryInfo recovery_info;
    // 持有读取源对象的上下文，供多块推送使用。
    crimson::osd::ObjectContextRef obc;
    // 按该目标累计发送的键数、字节数和完成对象数。
    object_stat_sum_t stat;
    // locks on neighbor clones used as clone-overlap sources
    // 保留此目标所用的邻接克隆读锁，直到完成或失败。
    std::vector<ObjectContextLoader::Manager> clone_locks;
  };

public:
  // 分片内共享等待器使用非线程安全引用计数，跨异步等待需保留引用。
  class WaitForObjectRecovery :
    public boost::intrusive_ref_counter<
      WaitForObjectRecovery, boost::thread_unsafe_counter>,
    public crimson::BlockerT<WaitForObjectRecovery> {
      // 从所属 PG 读取区间改变后本机是否仍为主。
      crimson::osd::PG &pg;
    // 按需区分可读、全局恢复和本地拉取完成三类通知。
    std::optional<seastar::shared_promise<>> readable, recovered, pulled;
    // 每个远端一份承诺，数据推送与删除回复都由此唤醒。
    std::map<pg_shard_t, seastar::shared_promise<>> pushes;
  public:
    static constexpr const char* type_name = "WaitForObjectRecovery";

    // 初始没有阶段订阅者，首次等待时再创建承诺。
    WaitForObjectRecovery(crimson::osd::PG &pg) : pg(pg) {}

    // 记录当前恢复对象，供全局完成或中断清理读标记。
    crimson::osd::ObjectContextRef obc;
    // 只有发起过拉取才保留其进度和统计。
    std::optional<pull_info_t> pull_info;
    // 分片键对应推送状态，完成后仍可取其统计。
    std::map<pg_shard_t, push_info_t> pushing;

    // Release the clone-overlap locks now. The Manager dtors would
    // also release them, but only once every intrusive_ptr ref to this
    // waiter (e.g. a blocked op) drops, which callers here can't rely on.
    // 在等待器最终析构前主动解除对克隆源的保护。
    void drop_clone_locks() {
      // 每个目标可能选用不同来源，需逐组销毁管理器。
      for (auto& [shard, push_info] : pushing) {
        push_info.clone_locks.clear();
      }
      // 纯推送没有拉取状态，存在时才释放其锁。
      if (pull_info) {
        pull_info->clone_locks.clear();
      }
    }

    // 订阅下一次可读通知，此接口不保存历史完成状态。
    seastar::future<> wait_for_readable() {
      // 首个读等待者创建承诺，后续请求共享它。
      if (!readable) {
	readable = seastar::shared_promise<>();
      }
      return readable->get_shared_future();
    }
    // 按目标建立等待，允许先登记再发送以免漏掉快速回复。
    seastar::future<> wait_for_pushes(pg_shard_t shard) {
      return pushes[shard].get_shared_future();
    }
    // 判断是否还有未核销的目标，包括并发删除。
    bool has_pushes() const {
      return !pushes.empty();
    }
    // 等待已登记的所有目标分别回包。
    seastar::future<> wait_for_all_pushes() {
      return seastar::parallel_for_each(pushes,
	[](auto& entry) {
	  // 每个共享未来量都要结束，单个目标完成不足以放行。
	  return entry.second.get_shared_future();
	});
    }
    // 重复恢复申请通过此入口等待全局完成。
    seastar::future<> wait_for_recovered() {
      // 同一批等待者只需创建一次全局通知。
      if (!recovered) {
	recovered = seastar::shared_promise<>();
      }
      return recovered->get_shared_future();
    }
    // 把阻塞事件和等待器的引用寿命绑定到异步结果。
    template <typename T, typename F>
    auto wait_track_blocking(T &trigger, F &&fut) {
      // 即使恢复表提前移除该项，最终回调仍持有它。
      WaitForObjectRecoveryRef ref = this;
      // 记录触发方的阻塞关系，成功和异常均经最终回调释放引用。
      return track_blocking(
	trigger,
	std::forward<F>(fut)
      ).finally([ref] {});
    }
    // 带触发方的版本同时跟踪全局恢复等待。
    template <typename T>
    seastar::future<> wait_for_recovered(T &trigger) {
      WaitForObjectRecoveryRef ref = this;
      // 复用无触发方接口使用的同一承诺。
      if (!recovered) {
	recovered = seastar::shared_promise<>();
      }
      // 将共享等待纳入调用方的阻塞记录。
      return wait_track_blocking(trigger, recovered->get_shared_future());
    }
    // 等待本次拉取的最后一块在本地提交。
    seastar::future<> wait_for_pull() {
      // 重试时前一轮承诺已清除，需重新订阅。
      if (!pulled) {
	pulled = seastar::shared_promise<>();
      }
      return pulled->get_shared_future();
    }
    // 主端在 on_local_recover 中即可通知可读，此时恢复事务还未提交。
    void set_readable() {
      // 无人订阅时跳过，已通知的承诺不留给下一轮。
      if (readable) {
	readable->set_value();
	readable.reset();
      }
    }
    // 全局恢复完成后通知合并进来的其他请求。
    void set_recovered() {
      // 只兑现已经有人等待的全局承诺。
      if (recovered) {
	recovered->set_value();
	recovered.reset();
      }
    }
    // 按回包来源完成一个目标，其他目标继续等待。
    void set_pushed(pg_shard_t shard) {
      auto it = pushes.find(shard);
      // 成功通知要求目标仍在表内，不能重复核销。
      ceph_assert(it != pushes.end());
      it->second.set_value();
      // 已兑现的目标退出未完成集合。
      pushes.erase(it);
    }
    // 最后一块拉取完成后放行后续推送。
    void set_pulled() {
      // 拉取承诺只对当前一轮有效，兑现后解除登记。
      if (pulled) {
	pulled->set_value();
	pulled.reset();
      }
    }
    // 仅重启拉取这一阶段，合并进来的请求继续等原来的全局恢复通知。
    void repeat_pull() {
      // 重试要求已有正在等待的拉取。
      ceph_assert(pulled);
      // 用可重试错误唤醒外层重复循环。
      pulled->set_exception(crimson::ct_error::eagain::exception_ptr());
      // Drop the failed promise so the retry's wait_for_pull() creates a
      // fresh one instead of getting the already-failed future back.
      pulled.reset();
    }
    // 以是否存在拉取承诺判断当前是否在等回复。
    bool is_pulling() const {
      return (bool)pulled;
    }
    // 将构造后续块的异常转交对应目标的等待者。
    void set_push_failed(pg_shard_t shard, std::exception_ptr e) {
      auto it = pushes.find(shard);
      // 已无该目标时不重复通知。
      if (it != pushes.end()) {
	auto &push_promise = it->second;
	// 先传递原异常再移除目标，防止汇合一直等待。
	push_promise.set_exception(e);
	pushes.erase(it);
      }
    }
    // 按区间变化结束尚未兑现的各类等待。
    void interrupt(interrupt_cause_t why);
    // 关闭路径使用停机异常，不要求在新区间重试。
    void stop();
    void dump_detail(Formatter* f) const {
    }
  };
  // 把多个对象恢复造成的阻塞聚合到请求事件中。
  using RecoveryBlockingEvent =
    crimson::AggregateBlockingEvent<WaitForObjectRecovery::BlockingEvent>;
  // 表和异步阻塞跟踪共同持有等待器。
  using WaitForObjectRecoveryRef = boost::intrusive_ptr<WaitForObjectRecovery>;
protected:
  // 在途表按完整对象标识索引，区间变化时整体撤销。
  std::map<hobject_t, WaitForObjectRecoveryRef> recovering;
  // 暂无来源的对象独立等待，普通区间清理未清空此表。
  std::map<hobject_t, seastar::shared_promise<>> unfound;

  friend PGRecovery;
  // 为跨块恢复生成同一版本和区间内可重算的暂存标识。
  hobject_t get_temp_recovery_object(
    const hobject_t& target,
    eversion_t version) const;

  // 首块未完成时登记临时对象供异常清理。
  void add_temp_obj(const hobject_t &oid);
  // 最后一块安排改名时撤销临时登记。
  void clear_temp_obj(const hobject_t &oid);
  // 从数据后端遍历仍未转正的临时对象。
  template <typename Func>
  void for_each_temp_obj(Func &&f) {
    backend->for_each_temp_obj(std::forward<Func>(f));
  }
  // 清空内存记录，存储删除由调用方事务承担。
  void clear_temp_objs() {
    backend->clear_temp_objs();
  }

  // 清理旧区间的暂存对象、上下文和阻塞关系。
  void clean_up(ceph::os::Transaction& t, interrupt_cause_t why);
  // 共用停止步骤之后由派生后端补充收尾。
  virtual seastar::future<> on_stop() = 0;

  /**
   * replica_push_targets
   *
   * Holds obc on replica for in-progress pushes, see
   * ReplicatedRecoveryBackend::handle_push
   */
  // 副本从首块起按对象保留上下文，末块提交后移除。
  std::map<hobject_t, crimson::osd::ObjectContextRef> replica_push_targets;
private:
  // 将本地恢复进度写入事务，提交后用冻结的地图版本校验。
  interruptible_future<> on_local_recover_persist(
    const hobject_t& soid,
    const ObjectRecoveryInfo& _recovery_info,
    bool is_delete,
    epoch_t epoch_to_freeze);
  // 按需移除本地旧对象并记录所需删除版本。
  interruptible_future<> local_recover_delete(
    const hobject_t& soid,
    eversion_t need,
    epoch_t epoch_frozen);
  // 副本完成本地删除后沿原请求返回确认。
  interruptible_future<> handle_recovery_delete(
    Ref<MOSDPGRecoveryDelete> m);
  // 主端更新对端缺失进度并完成对应删除等待。
  interruptible_future<> handle_recovery_delete_reply(
    Ref<MOSDPGRecoveryDeleteReply> m);

  // 副本发出完成确认并启动本地恢复结束事件。
  void handle_backfill_finish(
    MOSDPGBackfill& m,
    crimson::net::ConnectionXcoreRef conn);
  // 把中途进度或最终统计写入副本集合。
  interruptible_future<> handle_backfill_progress(
    MOSDPGBackfill& m);
  // 主端将一个回填目标的完成通知转给恢复处理器。
  interruptible_future<> handle_backfill_finish_ack(
    MOSDPGBackfill& m);
  // 过滤旧区间消息并分派回填控制操作。
  interruptible_future<> handle_backfill(
    MOSDPGBackfill& m,
    crimson::net::ConnectionXcoreRef conn);

  // 从指定对象开始扫描并沿请求连接返回摘要。
  interruptible_future<> handle_scan_get_digest(
    MOSDPGScan& m,
    crimson::net::ConnectionXcoreRef conn);
  // 把目标副本的摘要转换成回填状态机事件。
  interruptible_future<> handle_scan_digest(
    MOSDPGScan& m);
  // 根据扫描操作码区分请求和摘要回复。
  interruptible_future<> handle_scan(
    MOSDPGScan& m,
    crimson::net::ConnectionXcoreRef conn);
  // 将回填中多余的对象及相关快照映射成批移除。
  interruptible_future<> handle_backfill_remove(MOSDPGBackfillRemove& m);
};

}
