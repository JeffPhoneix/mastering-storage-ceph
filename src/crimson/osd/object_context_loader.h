#pragma once

#include <functional>

#include <seastar/core/future.hh>
#include <seastar/util/defer.hh>
#include "crimson/common/coroutine.h"
#include "crimson/common/errorator.h"
#include "crimson/common/log.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg_backend.h"
#include "osd/object_state_fmt.h"

namespace crimson::osd {
// 将 PG 的对象缓存、后端元数据读取和对象锁组合成一次受控访问。
class ObjectContextLoader {
public:
  // 只跟踪已有管理器登记的对象，供区间切换时中断等待者。
  using obc_accessing_list_t = boost::intrusive::list<
    ObjectContext,
    ObjectContext::obc_accessing_option_t>;

  /// called whenever the state of a head obc is set (see on_head_loaded)
  // 头对象状态装入后由 PG 通过此回调恢复内存监视项。
  using on_head_loaded_t = std::function<void(ObjectContextRef&)>;

  // 借用 PG 的缓存与后端，接管加载完成回调。
  ObjectContextLoader(
    ObjectContextRegistry& _obc_services,
    PGBackend& _backend,
    DoutPrefixProvider& dpp,
    on_head_loaded_t _on_head_loaded)
    : obc_registry{_obc_services},
      backend{_backend},
      dpp{dpp},
      on_head_loaded{std::move(_on_head_loaded)}
    {}

  // 区分快照不存在和元数据损坏，客户端据此返回不同错误。
  using load_obc_ertr = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::object_corrupted>;
  // 让加载等待也能被 PG 停止或区间变化打断。
  using load_obc_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_obc_ertr>;

  // 一次访问的管理器负责持有头和目标引用，并按实际取得的模式解锁。
  class Manager {
    // 注销访问时须回到登记它的加载器。
    ObjectContextLoader &loader;
    // 初始为请求标识，解析快照后可能改为克隆或头对象。
    hobject_t target;

    // 没有加载器和目标时无法建立有效的访问记录。
    Manager() = delete;
    // 构造时只保存目标，允许排队后再决定加载哪个版本。
    template <typename T>
    Manager(ObjectContextLoader &loader, T &&t)
      : loader(loader), target(std::forward<T>(t)) {}
    // 禁止复制持锁状态，避免两个管理器重复解锁。
    Manager(const Manager &) = delete;
    Manager &operator=(const Manager &o) = delete;

    // 指定是否需要借助头对象将快照解析成实际目标。
    struct options_t {
      // 已知物理克隆标识的调用者可关闭解析。
      bool resolve_clone = true;
    } options;

    // 每个状态槽分别跟踪上下文引用及本管理器承担的解锁责任。
    struct state_t {
      // 尚未取锁时为空模式，即使已经持有对象引用。
      RWState::State state = RWState::RWNONE;
      // 在异步等待与访问登记期间保留缓存条目。
      ObjectContextRef obc;
      // 空槽按引用判断，与对象存在标志无关。
      bool is_empty() const { return !obc; }

      // 首次加载必须同步独占，不能让第二个请求也开始读盘。
      void lock_excl_sync() {
	bool locked = obc->lock.try_lock_for_excl();
	// 若不能立即独占，首次加载的前提已被破坏。
	ceph_assert(locked);
	state = RWState::RWEXCL;
      }

      // 恢复选择重叠来源时只尝试一次读锁，不排队等候。
      bool try_lock_for_read() {
        assert(state == RWState::RWNONE);
        // 只有实际取得锁才记录需要归还的模式。
        if (obc->lock.try_lock_for_read()) {
          state = RWState::RWREAD;
          return true;
        }
        // 失败后保留无锁状态，允许调用方改试其他克隆。
        return false;
      }

      // 完成首次加载后直接从独占模式转到请求需要的模式。
      void demote_excl_to(RWState::State lock_type) {
	assert(state == RWState::RWEXCL);
	switch (lock_type) {
	case RWState::RWWRITE:
	  // 转为共享写模式，允许其他写请求进入但仍阻止读。
	  obc->lock.demote_to_write();
	  state = RWState::RWWRITE;
	  break;
	case RWState::RWREAD:
	  // 转为共享读模式，等待者此后可观察完整元数据。
	  obc->lock.demote_to_read();
	  state = RWState::RWREAD;
	  break;
	case RWState::RWNONE:
	  // 调用方无需持锁时直接释放加载用的独占锁。
	  obc->lock.unlock_for_excl();
	  state = RWState::RWNONE;
	  break;
	// 需要继续独占时保持原状。
	case RWState::RWEXCL:
	  //noop
	  break;
	default:
	  ceph_assert(0 == "impossible");
	}
      }

      // 对已开始加载的对象按所需模式排队，成功后才登记锁状态。
      auto lock_to(RWState::State lock_type) {
	assert(state == RWState::RWNONE);
	switch (lock_type) {
	case RWState::RWWRITE:
	  // 共享写等待与读者及独占访问互斥。
	  return interruptor::make_interruptible(
	    obc->lock.lock_for_write().then([this] {
	      state = RWState::RWWRITE;
	    }));
	case RWState::RWREAD:
	  // 读者须等正在加载的独占者或写者退出。
	  return interruptor::make_interruptible(
	    obc->lock.lock_for_read().then([this] {
	      state = RWState::RWREAD;
	    }));
	case RWState::RWNONE:
	  // noop
	  // 无锁请求立即就绪，不会等待正在进行的加载。
	  return interruptor::now();
	case RWState::RWEXCL:
	  // 独占请求要等所有其他持有者退出。
	  return interruptor::make_interruptible(
	    obc->lock.lock_for_excl().then([this] {
	      state = RWState::RWEXCL;
	    }));
	default:
	  ceph_assert(0 == "impossible");
	  return interruptor::now();
	}
      }

      // 根据实际持有模式释放，未获锁的失败路径无需解锁。
      void release_lock() {
	switch (state) {
	case RWState::RWREAD:
	  // 归还本管理器占用的一份读者计数。
	  obc->lock.unlock_for_read();
	  break;
	case RWState::RWWRITE:
	  // 只归还当前写者的份额，其他写者可能仍在执行。
	  obc->lock.unlock_for_write();
	  break;
	case RWState::RWEXCL:
	  // 结束独占访问，允许锁唤醒排队请求。
	  obc->lock.unlock_for_excl();
	  break;
	case RWState::RWNONE:
	  // noop
	  break;
	default:
	  ceph_assert(0 == "invalid");
	}
	// 清空责任，避免后续析构再次释放同一把锁。
	state = RWState::RWNONE;
      }
    };
    // 保存用于解析快照和提供共享快照集的头对象。
    state_t head_state;
    // 保存实际操作对象，解析结果为头时两槽可共享引用。
    state_t target_state;

    friend ObjectContextLoader;

    // 将此前为空的槽绑定到对象并登记区间变更通知。
    void set_state_obc(state_t &s, ObjectContextRef _obc) {
      ceph_assert(s.is_empty());
      s.obc = std::move(_obc);
      // 等锁前即登记，使排队中的请求也能收到中断。
      s.obc->append_to(loader.obc_set_accessing);
    }

    // 清理单个槽位，允许加载部分完成后沿同一路径退出。
    void release_state(state_t &s) {
      LOG_PREFIX(ObjectContextLoader::release_state);
      // 尚未绑定或已经清理的槽无需再注销。
      if (s.is_empty()) return;

      // 在移除访问登记和放弃引用前先解锁。
      s.release_lock();
      SUBDEBUGDPP(osd, "releasing obc {}, {}", loader.dpp, *(s.obc), s.obc->obs);
      // 抵消一次访问登记，其他槽仍可能引用同一对象。
      s.obc->remove_from(loader.obc_set_accessing);
      // 重置引用及模式，使显式释放后析构也安全。
      s = state_t();
    }
  public:
    // 移动时交换两个槽及解析选项，源管理器不再负责释放。
    Manager(Manager &&rhs) : loader(rhs.loader) {
      std::swap(target, rhs.target);
      std::swap(options, rhs.options);
      std::swap(head_state, rhs.head_state);
      std::swap(target_state, rhs.target_state);
    }

    // 先析构释放原有锁和登记，再原地接管新的访问状态。
    Manager &operator=(Manager &&o) {
      this->~Manager();
      new(this) Manager(std::move(o));
      return *this;
    }

    // 直接为已绑定的目标取得独占锁。
    void lock_excl_sync() {
      target_state.lock_excl_sync();
    }

    // 仅向调用方交付已绑定且元数据已安装的目标。
    ObjectContextRef &get_obc() {
      ceph_assert(!target_state.is_empty());
      ceph_assert(target_state.obc->is_loaded());
      return target_state.obc;
    }

    // 返回已加载的头对象，供克隆操作读取共享快照信息。
    ObjectContextRef &get_head_obc() {
      ceph_assert(!head_state.is_empty());
      ceph_assert(head_state.obc->is_loaded());
      return head_state.obc;
    }

    // 按头槽、目标槽的顺序清理各自的锁和登记。
    void release() {
      release_state(head_state);
      release_state(target_state);
    }

    // 创建作用域清理器，加载成功时可取消以保留锁。
    auto get_releaser() {
      return seastar::defer([this] {
	release();
      });
    }

    // 正常返回和异常展开都通过析构归还剩余资源。
    ~Manager() {
      release();
    }
  };

  // 在实际加载前固定头对象，保证同一快照族在同一条流水线排队。
  class Orderer {
    friend ObjectContextLoader;
    // 持有头对象引用，避免等待期间排序所依赖的条目被回收。
    ObjectContextRef orderer_obc;
  public:
    // 借用头对象的阶段队列，此时无需读取对象元数据。
    CommonOBCPipeline &obc_pp() {
      ceph_assert(orderer_obc);
      return orderer_obc->obc_pipeline;
    }

    // 生命周期结束时随成员析构交还排序所持的引用。
    ~Orderer() {
      LOG_PREFIX(ObjectContextLoader::~Orderer);
      SUBDEBUG(osd, "releasing obc {}", *(orderer_obc));
    }
  };

  /**
   * create_cached_obc_from_push_data
   *
   * Creates a fresh cached obc from passed oi, ssc and attrs.
   * Overwrites any obc already in cache for this object.
   *
   * Note, this interface may be used to create a clone obc
   * with a null ssc.  The capability is useful when handling
   * a clone push on a replica -- we don't necessarily have
   * a valid local copy of the head since the primary may not
   * push the head first.  That obc with a null ssc may
   * remain in the cache.  ObjectContextLoader::load_and_lock_clone
   * will fix the ssc member if null, but users of any other
   * access mechanism must be aware that ssc on a clone obc may be
   * null.
   */
  // 用恢复推送携带的状态填充缓存，允许克隆早于头对象到达。
  ObjectContextRef create_cached_obc_from_push_data(
    const object_info_t &oi,
    SnapSetContextRef ssc,
    const ObjectContext::attr_cache_t &attrs) {
    // 根据推送对象标识复用或建立缓存条目。
    auto obc = obc_registry.get_cached_obc(oi.soid).first;
    // 头对象必须携带快照集，安装后通知 PG 重建监视项。
    if (oi.soid.is_head()) {
      ceph_assert(ssc); // head, ssc may not be null
      obc->set_head_state(ObjectState(oi, true), SnapSetContextRef(ssc));
      on_head_loaded(obc);
    } else {
      // clone, ssc may be null
      // 克隆先按已存在安装状态，快照集引用允许随后补齐。
      obc->set_clone_state(ObjectState(oi, true));
      obc->set_clone_ssc(SnapSetContextRef(ssc));
    }
    // 用推送属性替换旧缓存，不能沿用旧的键值头部。
    obc->attr_cache = attrs;
    // the OSD does not know the omap header of the pushed object
    obc->omap_header.reset();
    return obc;
  }

  // 以头对象为排序键，即使请求的目标是快照。
  Orderer get_obc_orderer(const hobject_t &oid) {
    Orderer ret;
    std::tie(ret.orderer_obc, std::ignore) =
      obc_registry.get_cached_obc(oid.get_head());
    return ret;
  }

  // 只建立访问计划，默认稍后按快照集解析目标。
  Manager get_obc_manager(const hobject_t &oid, bool resolve_clone = true) {
    Manager ret(*this, oid);
    ret.options.resolve_clone = resolve_clone;
    return ret;
  }

  // 已经有目标引用时直接登记，不再重新解析快照编号。
  Manager get_obc_manager(ObjectContextRef obc) {
    Manager ret = get_obc_manager(obc->obs.oi.soid, false);
    ret.set_state_obc(ret.target_state, obc);
    return ret;
  }

  // Try a non-blocking read lock on an already-cached obc, without
  // loading it. Returns nullopt if the obc isn't cached or can't be
  // locked right now.
  // 为恢复候选尝试缓存内读锁，此入口不检查元数据是否已装入。
  std::optional<Manager> try_lock_cached_obc_for_read(const hobject_t &oid) {
    auto obc = obc_registry.maybe_get_cached_obc(oid);
    // 未命中直接放弃该候选，不为了复用数据额外读盘。
    if (!obc) {
      return std::nullopt;
    }
    Manager manager(*this, oid);
    // 按给定克隆本身登记访问，避免转向别的快照版本。
    manager.options.resolve_clone = false;
    manager.set_state_obc(manager.target_state, obc);
    // 冲突时返回空值，局部管理器析构会撤销访问登记。
    if (!manager.target_state.try_lock_for_read()) {
      return std::nullopt;
    }
    // 成功移交管理器，由接收者决定持锁时长。
    return manager;
  }

  // 将排队使用的头对象引用交给加载管理器继续使用。
  Manager get_obc_manager(
    Orderer &orderer, const hobject_t &oid, bool resolve_clone = true) {
    Manager ret = get_obc_manager(oid, resolve_clone);
    ret.set_state_obc(ret.head_state, orderer.orderer_obc);
    return ret;
  }

  // 加锁与加载共享对象不存在和损坏两类错误。
  using load_and_lock_ertr = load_obc_ertr;
  // 把 PG 区间中断与加载业务错误分开传播。
  using load_and_lock_iertr = interruptible::interruptible_errorator<
    IOInterruptCondition, load_and_lock_ertr>;
  // 等待完成后通过管理器取得对象和锁。
  using load_and_lock_fut = load_and_lock_iertr::future<>;
private:
  // 加载头对象并保留调用方要求的模式。
  load_and_lock_fut load_and_lock_head(Manager &, RWState::State);
  // 先确定头对象再加载克隆，已有外部头锁时可跳过重复加锁。
  load_and_lock_fut load_and_lock_clone(Manager &, RWState::State, bool lock_head=true);
public:
  // 按目标类型分派，成功后由传入的管理器持锁。
  load_and_lock_fut load_and_lock(Manager &, RWState::State);

  // 为对象锁排队提供与 PG 操作相同的中断条件。
  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;

  // 回调依次收到头和目标引用，二者可能指向同一个对象。
  using with_obc_func_t =
    std::function<load_obc_iertr::future<> (ObjectContextRef, ObjectContextRef)>;

  // Use this variant by default
  // If oid is a clone object, the clone obc *and* it's
  // matching head obc will be locked and can be used in func.
  // resolve_clone: For SnapTrim, it may be possible that it
  //                won't be possible to resolve the clone.
  // See SnapTrimObjSubEvent::remove_or_update - in_removed_snaps_queue usage.
  // 将加载、持锁调用和退出清理限定在同一协程内。
  template<RWState::State State>
  load_obc_iertr::future<> with_obc(hobject_t oid,
                                    with_obc_func_t func,
                                    bool resolve_clone = true) {
    auto manager = get_obc_manager(oid, resolve_clone);
    // 先完成加载和取锁，失败时不会调用业务回调。
    co_await load_and_lock(manager, State);
    // 等到业务回调结束才析构管理器并释放锁。
    co_await std::invoke(
      func, manager.get_head_obc(), manager.get_obc());
  }

  // Use this variant in the case where the head object
  // obc is already locked and only the clone obc is needed.
  // Avoid nesting with_head_obc() calls by using with_clone_obc()
  // with an already locked head.
  // 调用者已保护头对象时仅为克隆建立新的访问范围。
  template<RWState::State State>
  load_obc_iertr::future<> with_clone_obc_only(ObjectContextRef head,
                                               hobject_t clone_oid,
                                               with_obc_func_t func,
                                               bool resolve_clone = true) {
    LOG_PREFIX(ObjectContextLoader::with_clone_obc_only);
    SUBDEBUGDPP(osd, "{}", dpp, clone_oid);
    auto manager = get_obc_manager(clone_oid, resolve_clone);
    // We populate head_state here with the passed obc assuming that
    // it has been loaded and locked appropriately.  We do not populate
    // head_state.state because we won't be taking or releasing any
    // locks on head as part of this call.
    // 借用外部头对象，头槽保持无锁模式以免释放外层的锁。
    manager.head_state.obc = head;
    // 借用的引用也登记访问，退出时配对注销。
    manager.head_state.obc->append_to(obc_set_accessing);
    // 关闭内部头锁获取，避免嵌套等待自己持有的锁。
    co_await load_and_lock_clone(manager, State, false);
    // 回调完成前保留克隆锁及借用的头引用。
    co_await std::invoke(func, head, manager.get_obc());
  }

  // 将区间变化及当前主分片身份通知正在等待对象锁的操作。
  void notify_on_change(bool is_primary);

  // 允许恢复路径直接装入已解码的元数据。
  void load_obc(
    ObjectContextRef obc,
    PGBackend::loaded_object_md_t::ref);

private:
  // 复用 PG 的缓存，使并发请求共享同一把对象锁。
  ObjectContextRegistry& obc_registry;
  // 缓存首次加载时通过本 PG 后端读取元数据。
  PGBackend& backend;
  // 为加载错误提供所属 PG 的日志上下文。
  DoutPrefixProvider& dpp;

  /**
   * on_head_loaded
   *
   * Invoked each time the state of a head obc is set, whether loaded
   * from the store (load_obc()) or built from recovery push data
   * (create_cached_obc_from_push_data()).  The PG uses it to rebuild
   * the in-memory watchers from the persisted oi.watchers, as an obc
   * (re)created after an interval change starts with none.
   */
  // 安装头状态后调用，克隆沿用头对象的快照集。
  on_head_loaded_t on_head_loaded;
  // 同一对象即使被多个槽引用也只入链一次。
  obc_accessing_list_t obc_set_accessing;

  // 等待后端结果并检查头对象快照集完整性，再交给同步安装入口。
  load_obc_iertr::future<> load_obc(
    ObjectContextRef obc,
    PGBackend::load_metadata_iertr::future<PGBackend::loaded_object_md_t::ref> md);
};

// 请求侧用此别名保存一次访问的锁与引用。
using ObjectContextManager = ObjectContextLoader::Manager;

}
