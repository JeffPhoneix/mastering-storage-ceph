// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OSD_INTERNAL_TYPES_H
#define CEPH_OSD_INTERNAL_TYPES_H

#include "osd_types.h"
#include "OpRequest.h"
#include "object_state.h"
#include "Watch.h" // for WatchRef

/*
  * keep tabs on object modifications that are in flight.
  * we need to know the projected existence, size, snapset,
  * etc., because we don't send writes down to disk until after
  * replicas ack.
  */

// 同一对象的头版本和各克隆共享快照元数据，避免各自维护一份克隆关系。
struct SnapSetContext {
  // PG 用 get_snapdir() 归一化版本标识，最后一次归还时也用此键摘表。
  hobject_t oid;
  // 从头对象的 SS_ATTR 解码，记录快照序列、克隆及其覆盖范围。
  SnapSet snapset;
  // 每次借出或给新克隆共享时增加引用，归零后由 PG 删除上下文。
  int ref;
  // 标记是否已进入 PG 的快照上下文表，决定销毁时是否需要摘表。
  bool registered : 1;
  // 表示快照集是否存在，允许创建时即使属性为空也可以缓存上下文。
  bool exists : 1;

  // 构造时尚未登记或借出，加载路径会按属性内容修正存在标志。
  explicit SnapSetContext(const hobject_t& o) :
    oid(o), ref(0), registered(false), exists(true) { }
};

inline std::ostream& operator<<(std::ostream& out, const SnapSetContext& ssc)
{
  return out << "ssc(" << ssc.oid << " snapset: " << ssc.snapset
             << " ref: " << ssc.ref << " registered: "
             << ssc.registered << " exists: " << ssc.exists << ")";
}

// 对象上下文可由操作、恢复任务和锁管理器共同持有。
struct ObjectContext;
// 即使发起操作的上下文已关闭，异步持有者仍可访问同一份对象状态。
typedef std::shared_ptr<ObjectContext> ObjectContextRef;

// PG 在对象粒度协调在途操作，映射版本不足的请求另由 PG 按来源排队。
struct ObjectContext {
  // 保存当前对象信息和存在标志，操作准备中的新状态另放在 OpContext 中。
  ObjectState obs;

  // 关联共享快照集，未关联时析构回调无需归还快照引用。
  SnapSetContext *ssc;  // may be null

  // PG 安装的收尾回调可在对象成员仍有效时访问 ssc。
  Context *destructor_callback;

public:

  // any entity in obs.oi.watchers MUST be in either watchers or unconnected_watchers.
  // 用订阅标识 cookie 和实体名定位运行中的 Watch，与对象元数据中的订阅记录对应。
  std::map<std::pair<uint64_t, entity_name_t>, WatchRef> watchers;

  // attr cache
  // 纠删码池加载对象时按属性名缓存二进制值，后续读取可直接查表。
  std::map<std::string, ceph::buffer::list, std::less<>> attr_cache;

  // 在 PG 串行保护下记录对象锁模式、持有数和等待数，取锁失败时调用线程无需睡眠。
  RWState rwstate;
  // 保存需要重试的请求引用，使发起方关闭 OpContext 后请求仍然存活。
  std::list<OpRequestRef> waiters;  ///< ops waiting on state change
  // 普通读失败时无条件保存请求，无请求的试探应走 try_get_read_lock。
  bool get_read(OpRequestRef& op) {
    // 即使已有读者，只要有人排队，后来的读也要让行。
    if (rwstate.get_read_lock()) {
      // 已计入读者数，调用方只需记下将来要归还的读锁。
      return true;
    } // else
      // Now we really need to bump up the ref-counter.
    // 复制引用到对象队尾，留给最后一个持锁者移交。
    waiters.emplace_back(op);
    // 同步增加等待数，阻止后续普通读写越过本次请求。
    rwstate.inc_waiters();
    return false;
  }
  // 写模式可与其他写者并存，需要独占读改写时由 PG 另选 RWEXCL。
  bool get_write(OpRequestRef& op, bool greedy=false) {
    // 贪心写跳过等待数和恢复读标志检查，仍须避开读锁和独占锁。
    if (rwstate.get_write_lock(greedy)) {
      return true;
    } // else
    // 内部操作可以不带请求，此时失败后的重试由调用方安排。
    if (op) {
      // 保留写请求并把它计入后续普通取锁的让行条件。
      waiters.emplace_back(op);
      rwstate.inc_waiters();
    }
    return false;
  }
  // 需要按写排序且可能读取数据的操作可借独占模式隔离并发写。
  bool get_excl(OpRequestRef& op) {
    // 仅空闲对象能进入独占模式，第二个独占者也不能加入。
    if (rwstate.get_excl_lock()) {
      return true;
    } // else
    // 只为带请求的调用保留重试位置，空引用不会增加等待数。
    if (op) {
      waiters.emplace_back(op);
      rwstate.inc_waiters();
    }
    return false;
  }
  // 最后一个持有者交出整批等待请求，实际重新调度由 PG 决定。
  void wake(std::list<OpRequestRef> *requeue) {
    // 清除本批等待数，否则重试请求会被自己的旧计数挡住。
    rwstate.release_waiters();
    // 按原顺序追加链表节点，移交后本对象的等待链为空。
    requeue->splice(requeue->end(), waiters);
  }
  // 归还一份读锁，其他读者仍在使用对象时继续保留等待链。
  void put_read(std::list<OpRequestRef> *requeue) {
    if (rwstate.put_read()) {
      // 读者数归零后，写和独占请求才有机会进入。
      wake(requeue);
    }
  }
  // 多个写者各归还一次，只有最后一次使对象回到空闲模式。
  void put_write(std::list<OpRequestRef> *requeue) {
    if (rwstate.put_write()) {
      // 提前移交会让读请求在仍有写者时再次排队。
      wake(requeue);
    }
  }
  // 独占模式只有一个持有者，正常释放后即可移交全部等待者。
  void put_excl(std::list<OpRequestRef> *requeue) {
    if (rwstate.put_excl()) {
      wake(requeue);
    }
  }
  // 只检查是否没有持锁者，后台任务的重试标志单独判断。
  bool empty() const { return rwstate.empty(); }

  // 按 PG 为本次操作选定的模式取锁，返回值表示能否立即继续。
  bool get_lock_type(OpRequestRef& op, RWState::State type) {
    switch (type) {
    case RWState::RWWRITE:
      // 从通用入口申请普通写，遵守已有等待者的优先次序。
      return get_write(op);
    case RWState::RWREAD:
      // 普通读允许共享，失败时把请求留在本对象上。
      return get_read(op);
    case RWState::RWEXCL:
      // 独占操作须等所有在途读写退出。
      return get_excl(op);
    default:
      // 空闲状态不能作为申请模式，传入它说明上游选锁出错。
      ceph_abort_msg("invalid lock type");
      return true;
    }
  }
  // 新建快照克隆时允许越过排队请求，调用方会断言取锁成功。
  bool get_write_greedy(OpRequestRef& op) {
    return get_write(op, true);
  }
  // 单独登记快照裁剪的唤醒需求，不增加写者数。
  void snaptrimmer_set_write_marker() {
    rwstate.snaptrimmer_set_write_marker();
  }
  // 裁剪按普通写规则取锁，仅在失败且调用方要求时留下重试标志。
  bool get_snaptrimmer_write(bool mark_if_unsuccessful) {
    return rwstate.get_snaptrimmer_write(mark_if_unsuccessful);
  }
  // 恢复先置标志再尝试读锁，失败时也让后来的普通写让行。
  bool get_recovery_read() {
    return rwstate.get_recovery_read();
  }
  // 迁移写失败时由 RWState 登记后台重试，还可同时保留前台请求。
  bool get_pool_migration_write(std::optional<OpRequestRef>&& op) {
    // 取到普通写锁即可继续，成功路径无需挂起请求。
    if (rwstate.get_pool_migration_write()) {
      return true;
    } // else
    // 源池删除传入 nullopt，只依靠迁移标志触发重试。
    if (op.has_value()) {
      // 判断的是可选值是否存在，传入有值的参数会占用一个等待位置。
      waiters.emplace_back(*op);
      rwstate.inc_waiters();
    }
    return false;
  }
  // 试读也遵守等待顺序，失败时既不保留请求也不增加等待数。
  bool try_get_read_lock() {
    return rwstate.get_read_lock();
  }
  // 恢复完成或取消时归还已取得的读锁，并把可重试请求交给调用方。
  void drop_recovery_read(std::list<OpRequestRef> *ls) {
    // 标志在申请时就已设置，调用方还须确认此前确实成功持锁。
    ceph_assert(rwstate.recovery_read_marker);
    // 与普通读者共享计数，若仍有读者则不会移出等待链。
    put_read(ls);
    // 此次恢复已退出，解除对后来普通写的限制。
    rwstate.recovery_read_marker = false;
  }
  // 先归还本次持锁，再把对象空闲时可重启的后台工作汇总给 PG。
  void put_lock_type(
    RWState::State type,
    std::list<OpRequestRef> *to_wake,
    bool *requeue_recovery,
    bool *requeue_snaptrimmer,
    bool *requeue_pool_migration) {
    switch (type) {
    case RWState::RWWRITE:
      // 普通写、裁剪写和迁移写都从同一写者计数中扣除。
      put_write(to_wake);
      break;
    case RWState::RWREAD:
      // 只归还管理器记录的读锁，恢复持有的读锁由恢复路径归还。
      put_read(to_wake);
      break;
    case RWState::RWEXCL:
      // 退出独占模式后再检查后台任务，避免遗漏被独占者挡住的恢复。
      put_excl(to_wake);
      break;
    default:
      // 管理器只能归还成功取得的模式，空闲状态没有对应的释放操作。
      ceph_abort_msg("invalid lock type");
    }
    // 对象已空闲时，恢复标志表示有恢复读需要重新尝试。
    if (rwstate.empty() && rwstate.recovery_read_marker) {
      // 消费本对象的标志，由 PG 在整批解锁后统一调度恢复。
      rwstate.recovery_read_marker = false;
      *requeue_recovery = true;
    }
    // 同一对象可能还挡住了裁剪，恢复需要重试时也要独立检查。
    if (rwstate.empty() && rwstate.snaptrimmer_write_marker) {
      // 把一次解阻通知交给裁剪状态机，下一次取锁失败可重新登记。
      rwstate.snaptrimmer_write_marker = false;
      *requeue_snaptrimmer = true;
    }
    // 迁移源对象删除没有前台请求时，靠此标志重新调度待删除集合。
    if (rwstate.empty() && rwstate.pool_migration_write_marker) {
      // 只置真输出，保留本批其他对象已经触发的调度请求。
      rwstate.pool_migration_write_marker = false;
      *requeue_pool_migration = true;
    }
  }
  // 缓存代理据此跳过仍有持锁者的对象，不统计等待链长度。
  bool is_request_pending() {
    return !rwstate.empty();
  }

  // 创建时还未关联快照集或安装清理回调，也没有复制阻塞或待恢复的巡检。
  ObjectContext()
    : ssc(NULL),
      destructor_callback(0),
      blocked(false), requeue_scrub_on_unblock(false) {}

  // 最后一个共享引用消失时，先检查锁已归还，再通知 PG 清理关联状态。
  ~ObjectContext() {
    ceph_assert(rwstate.empty());
    // 未安装回调的上下文可直接销毁，已安装时以成功状态完成清理回调。
    if (destructor_callback)
      destructor_callback->complete(0);
  }

  // 跨异步复制等阶段暂停普通访问，布尔标志不支持嵌套阻塞。
  void start_block() {
    ceph_assert(!blocked);
    blocked = true;
  }
  // 只撤销阻塞标志，等待请求另由 PG 的 kick_object_context_blocked 移交。
  void stop_block() {
    ceph_assert(blocked);
    blocked = false;
  }
  // PG 在取对象锁之前检查此状态，属于刷新流程的请求可走专门分支。
  bool is_blocked() const {
    return blocked;
  }

  /// in-progress copyfrom ops for this object
  // 阻塞期间普通请求进入 PG 的对象阻塞队列，与本对象的锁等待链分开。
  bool blocked;
  // 巡检遇到阻塞对象时置位，解阻时清除，只有 PG 仍活跃才重新排巡检。
  bool requeue_scrub_on_unblock;    // true if we need to requeue scrub on unblock
};

inline std::ostream& operator<<(std::ostream& out, const ObjectState& obs)
{
  out << obs.oi.soid;
  if (!obs.exists)
    out << "(dne)";
  return out;
}

inline std::ostream& operator<<(std::ostream& out, const ObjectContext& obc)
{
  return out << "obc(" << obc.obs << " " << obc.rwstate << ")";
}

// 汇集一次操作跨对象取得的锁，复制写可将整批锁移交给 RepGather 持有。
class ObcLockManager {
  // 每个成功申请都要保留对象和原始模式，以便稍后按模式归还。
  struct ObjectLockState {
    // 保持对象存活，直到解锁并移交等待请求。
    ObjectContextRef obc;
    // 记录本次取得的模式，释放时无需根据操作类型重新推断。
    RWState::State type;
    // 接管传入的共享引用，构造记录本身不会再次取锁。
    ObjectLockState(
      ObjectContextRef obc,
      RWState::State type)
      : obc(std::move(obc)), type(type) {}
  };
  // 用包含快照版本的完整对象标识区分头对象和克隆，每个键只记一份锁。
  std::map<hobject_t, ObjectLockState> locks;
public:
  // 新操作从空集合开始，逐次登记成功取得的锁。
  ObcLockManager() = default;
  // RepGather 构造时接手操作上下文中的锁，延长持锁期至复制收尾。
  ObcLockManager(ObcLockManager &&) = default;
  // 禁止复制，避免两个管理器归还同一份持锁计数。
  ObcLockManager(const ObcLockManager &) = delete;
  // 移动赋值不会替目标释放旧锁，接收方应先归还已有锁。
  ObcLockManager &operator=(ObcLockManager &&) = default;
  // 仅判断本管理器是否还有归还责任，其他操作仍可能持锁。
  bool empty() const {
    return locks.empty();
  }
  // 为指定对象申请 PG 选定的模式，失败不会自动回滚先前取得的其他锁。
  bool get_lock_type(
    RWState::State type,
    const hobject_t &hoid,
    ObjectContextRef& obc,
    OpRequestRef& op) {
    // 必须在修改持锁计数之前排除重复键，否则一次登记无法配对两次申请。
    ceph_assert(locks.find(hoid) == locks.end());
    // 对象上下文负责决定能否进入以及失败时是否保存请求。
    if (obc->get_lock_type(op, type)) {
      // 成功后才承担归还责任，等待中的请求没有持锁计数。
      locks.insert(std::make_pair(hoid, ObjectLockState(obc, type)));
      return true;
    } else {
      // 普通请求由 do_op 标记延迟并关闭此次操作上下文。
      return false;
    }
  }
  /// Get write lock, ignore starvation
  // 内部复制收尾可加入已有写者，失败时没有请求挂到对象等待链。
  bool take_write_lock(
    const hobject_t &hoid,
    ObjectContextRef obc) {
    ceph_assert(locks.find(hoid) == locks.end());
    // 已是写模式才直接增加计数，其他状态仍走普通写检查。
    if (obc->rwstate.take_write_lock()) {
      // 加入已有写者也要单独记录一次归还责任。
      locks.insert(
	std::make_pair(
	  hoid, ObjectLockState(obc, RWState::RWWRITE)));
      return true;
    } else {
      // 例如恢复读占用对象时，复制收尾路径可据此返回 -EAGAIN。
      return false;
    }
  }
  /// Flag that trimmer needs kicking when write lock is released
  // 允许调用方只登记裁剪解阻通知，不向管理器增加持锁记录。
  void snaptrimmer_set_write_marker(ObjectContextRef obc, bool mark_if_unsuccessful) {
    // 关闭登记时保留对象上原有的标志。
    if (mark_if_unsuccessful) {
      obc->snaptrimmer_set_write_marker();
    }
  }
  /// Get write lock for snap trim
  // 裁剪先锁克隆再锁头对象，两次申请各自登记。
  bool get_snaptrimmer_write(
    const hobject_t &hoid,
    ObjectContextRef obc,
    bool mark_if_unsuccessful) {
    ceph_assert(locks.find(hoid) == locks.end());
    // 裁剪调用方传入 first，决定本次失败是否需要解锁通知。
    if (obc->get_snaptrimmer_write(mark_if_unsuccessful)) {
      // 裁剪持有普通写模式，关闭操作上下文即可按写锁释放。
      locks.insert(
	std::make_pair(
	  hoid, ObjectLockState(obc, RWState::RWWRITE)));
      return true;
    } else {
      // 若第二次申请失败，调用方关闭上下文归还克隆锁并返回 -ENOLCK。
      return false;
    }
  }
  /// Get write lock for pool migration
  // 源池删除须取得对象写锁，失败时对象仍留在 PG 的待删除集合。
  bool get_pool_migration_write(
    const hobject_t &hoid,
    ObjectContextRef obc,
    std::optional<OpRequestRef>&& op) {
    ceph_assert(locks.find(hoid) == locks.end());
    // 转交可选请求，是否登记后台迁移重试由对象锁状态决定。
    if (obc->get_pool_migration_write(std::move(op))) {
      // 取得写锁后调用方才可从等待集合摘除对象并准备删除。
      locks.insert(
	std::make_pair(
	  hoid, ObjectLockState(obc, RWState::RWWRITE)));
      return true;
    } else {
      // 调用方关闭本次上下文，解锁通知可再次触发源池删除。
      return false;
    }
  }
  /// Get write lock greedy
  // 克隆创建使用贪心写规则，取得后仍按普通写锁归还。
  bool get_write_greedy(
    const hobject_t &hoid,
    ObjectContextRef obc,
    OpRequestRef op) {
    ceph_assert(locks.find(hoid) == locks.end());
    // 只放宽排队限制，若模式冲突仍由对象上下文决定是否挂起请求。
    if (obc->get_write_greedy(op)) {
      locks.insert(
	std::make_pair(
	  hoid, ObjectLockState(obc, RWState::RWWRITE)));
      return true;
    } else {
      return false;
    }
  }

  /// try get read lock
  // 后台读取尝试立即取得读锁，失败时由调用方选择后续动作。
  bool try_get_read_lock(
    const hobject_t &hoid,
    ObjectContextRef obc) {
    ceph_assert(locks.find(hoid) == locks.end());
    // 试探成功已经占用一份读者计数，必须登记以便稍后释放。
    if (obc->try_get_read_lock()) {
      locks.insert(
	std::make_pair(
	  hoid,
	  ObjectLockState(obc, RWState::RWREAD)));
      return true;
    } else {
      return false;
    }
  }

  // 批量归还锁并按对象交出等待链，三个后台重试输出由调用方预置为假。
  void put_locks(
    std::list<std::pair<ObjectContextRef, std::list<OpRequestRef> > > *to_requeue,
    bool *requeue_recovery,
    bool *requeue_snaptrimmer,
    bool *requeue_pool_migration) {
    // 遍历全部成功记录，即使后续对象取锁失败也要归还先前的锁。
    for (auto& p: locks) {
      // 单独收集每个对象的等待者，PG 随后按头对象判断巡检是否阻塞。
      std::list<OpRequestRef> _to_requeue;
      // 按原模式减计数，各对象共用同一组输出以合并后台重试需求。
      p.second.obc->put_lock_type(
	p.second.type,
	&_to_requeue,
	requeue_recovery,
        requeue_snaptrimmer,
        requeue_pool_migration);
      // 未提供输出链时局部请求引用随本轮结束释放，此处不会自行调度。
      if (to_requeue) {
        // We can safely std::move here as the whole `locks` is going
        // to die just after the loop.
        // 连同对象引用一起移交，即使等待链为空也保留这一项。
	to_requeue->emplace_back(std::move(p.second.obc),
				 std::move(_to_requeue));
      }
    }
    // 所有计数均已归还，清空记录避免后续收尾再次解锁。
    locks.clear();
  }
  // 析构只检查归还责任已履行，无法替 PG 安排等待者重试。
  ~ObcLockManager() {
    ceph_assert(locks.empty());
  }
};



#endif
