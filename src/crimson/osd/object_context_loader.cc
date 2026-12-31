#include "crimson/common/coroutine.h"
#include "crimson/osd/object_context_loader.h"
#include "osd/osd_types_fmt.h"
#include "osd/object_state_fmt.h"

SET_SUBSYS(osd);

namespace crimson::osd {

using crimson::common::local_conf;


// 为头对象取得所需访问权，首次加载期间先独占对象。
ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock_head(Manager &manager, RWState::State lock_type)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock_head);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  // 在任何可能失败的等待前安排清理，成功时再取消。
  auto releaser = manager.get_releaser();
  ceph_assert(manager.target.is_head());

  // 排序阶段可能已绑定头对象，只有空槽才需查询注册表。
  if (manager.head_state.is_empty()) {
    auto [obc, _] = obc_registry.get_cached_obc(manager.target);
    // 将头对象登记到可中断访问链。
    manager.set_state_obc(manager.head_state, obc);
  }
  // 目标也是头对象时复用同一引用，由目标槽承担实际锁。
  if (manager.target_state.is_empty()) {
    manager.set_state_obc(manager.target_state, manager.head_state.obc);
  }

  // 已有加载者时不重复读盘，按请求模式取得访问权。
  if (manager.target_state.obc->loading_started) {
    co_await manager.target_state.lock_to(lock_type);
    // A prior caller may have held the excl lock while loading failed,
    // leaving loading_started=true but fully_loaded=false.  Detect this
    // and propagate object_corrupted so the caller can handle it properly.
    // 前一次加载失败也会释放独占锁，取锁后仍须检查状态是否已安装。
    if (!manager.target_state.obc->is_loaded()) {
      ERRORDPP("obc {} was previously loaded with an error (loading_started but"
               " not fully_loaded), returning object_corrupted",
               dpp, manager.target);
      // 未安装的缓存条目按对象损坏上报，由清理器释放刚取得的锁。
      co_await load_obc_iertr::future<>(
        crimson::ct_error::object_corrupted::make());
    }
  } else {
    // 首次加载同步独占并置位，中间不能挂起让另一个请求抢先加载。
    manager.target_state.lock_excl_sync();
    manager.target_state.obc->loading_started = true;
    // 持独占锁等待后端元数据并安装到同一条目。
    co_await load_obc(
      manager.target_state.obc,
      backend.load_metadata(manager.target_state.obc->get_oid()));
    // 安装成功才降到所需模式，避免暴露半加载状态。
    manager.target_state.demote_excl_to(lock_type);
  }
  // 取消失败清理，把后续解锁责任留给管理器。
  releaser.cancel();
}

// 先保护头对象并确定目标，再取得实际克隆的读锁。
ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock_clone(
  Manager &manager, RWState::State lock_type, bool lock_head)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock_clone);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  // 任一步失败都统一清理已经绑定的头和目标状态。
  auto releaser = manager.get_releaser();

  ceph_assert(!manager.target.is_head());

  // 未由外部提供头对象时按请求的头标识查缓存。
  if (manager.head_state.is_empty()) {
    auto [obc, _] = obc_registry.get_cached_obc(manager.target.get_head());
    manager.set_state_obc(manager.head_state, obc);
  }

  // 头对象尚未加载时必须由本次访问取得加载锁。
  if (!manager.head_state.obc->loading_started) {
    // caller is responsible for pre-populating a loaded obc if lock_head is
    // false
    // 跳过头锁的调用方应已提供加载完成的头对象。
    ceph_assert(lock_head);
    // 在首次等待前独占头对象并标记加载开始。
    manager.head_state.lock_excl_sync();
    manager.head_state.obc->loading_started = true;
    // 先装入头对象的快照集，才能确定请求对应的克隆。
    co_await load_obc(
      manager.head_state.obc,
      backend.load_metadata(manager.head_state.obc->get_oid()));
    // 降为读锁，继续保护解析所依赖的快照集。
    manager.head_state.demote_excl_to(RWState::RWREAD);
  } else if (lock_head) {
    // 已开始加载且未借用外部锁时也要先取得头读锁。
    co_await manager.head_state.lock_to(RWState::RWREAD);
    // A prior load may have failed; if so the head obc is not fully loaded.
    // 不能用此前加载失败留下的头对象解析快照。
    if (!manager.head_state.obc->is_loaded()) {
      ERRORDPP("head obc {} was previously loaded with an error, returning"
               " object_corrupted", dpp, manager.head_state.obc->get_oid());
      co_await load_obc_iertr::future<>(
        crimson::ct_error::object_corrupted::make());
    }
  }

  // 客户端快照需要解析，直接指定克隆的内部请求可跳过。
  if (manager.options.resolve_clone) {
    // target_state must be empty because we won't know which object to load
    // until now
    // 解析前还不能把请求快照当作实际缓存键。
    ceph_assert(manager.target_state.is_empty());
    // 用受保护的头快照集寻找该快照真正所属的版本。
    auto resolved_oid = resolve_oid(
      manager.head_state.obc->get_head_ss(),
      manager.target);
    // 快照无对应版本时返回不存在，区别于元数据损坏。
    if (!resolved_oid) {
      ERRORDPP("clone {} not found", dpp, manager.target);
      co_await load_obc_iertr::future<>(
	crimson::ct_error::enoent::make()
      );
    }
    // note: might be head if snap was taken after most recent write!
    // 用解析结果更新后续缓存查找和加锁的目标。
    manager.target = *resolved_oid;
  }

  // 快照晚于最近写入时可直接复用头对象。
  if (manager.target.is_head()) {
    /* Yes, we assert at the top that manager.target is not head.  However, it's
     * possible that the requested snap (the resolve_clone path above) actually
     * maps to head (a read on an rbd snapshot more recent than the most recent
     * write on this specific rbd block, for example).
     *
     * In such an event, it's hypothetically possible that lock_type isn't
     * RWREAD, in which case we need to drop and reacquire the lock.  However,
     * this case is at present impossible.  Actual client requests cannot write
     * to a snapshot and will therefore always be RWREAD.  The pathways that
     * actually can mutate a clone do not set resolve_clone, so target will not
     * become head here.
     */
    ceph_assert(manager.options.resolve_clone);
    ceph_assert(manager.target_state.is_empty());
    // 两槽共享头对象引用，随后只保留一份解锁责任。
    manager.set_state_obc(manager.target_state, manager.head_state.obc);
    // 模式不同时先释放再重取，中间可能让出执行权。
    if (lock_type != manager.head_state.state) {
      // This case isn't actually possible at the moment for the above reason.
      manager.head_state.release_lock();
      co_await manager.target_state.lock_to(lock_type);
    } else {
      // 模式一致只转移锁记录，避免重复取锁或释放两次。
      manager.target_state.state = manager.head_state.state;
      manager.head_state.state = RWState::RWNONE;
    }
  } else {
    // caller may have already populated this if !resolve_clone
    // 未预置目标时才按确定后的克隆编号查询缓存。
    if (manager.target_state.is_empty()) {
      auto [obc, _] = obc_registry.get_cached_obc(manager.target);
      manager.set_state_obc(manager.target_state, obc);
    }

    // 已开始加载的实际克隆固定取读锁，不沿用头对象分支的模式参数。
    if (manager.target_state.obc->loading_started) {
      co_await manager.target_state.lock_to(RWState::RWREAD);
      // A prior load may have failed; if so the target obc is not fully loaded.
      // 获取读锁后检查先前加载是否失败，失败时两槽都由清理器回收。
      if (!manager.target_state.obc->is_loaded()) {
        ERRORDPP("clone obc {} was previously loaded with an error, returning"
                 " object_corrupted", dpp, manager.target);
        co_await load_obc_iertr::future<>(
          crimson::ct_error::object_corrupted::make());
      }
      // 克隆可能先于头对象被推送，补上当时无法取得的共享引用。
      if (!manager.target_state.obc->ssc) {
 // A cached clone obc may have a null ssc if created via
 // create_cached_obc_from_push_data.  This interface
 // is responsible for fixing that if found.
 manager.target_state.obc->ssc = manager.head_state.obc->ssc;
      }
    } else {
      // 首次加载克隆时仍保留头对象保护，同时独占目标克隆。
      manager.target_state.lock_excl_sync();
      manager.target_state.obc->loading_started = true;
      // 等待克隆自己的对象信息和属性装入。
      co_await load_obc(
        manager.target_state.obc,
        backend.load_metadata(manager.target_state.obc->get_oid()));
      // 关联头快照集之后才允许其他读者访问。
      manager.target_state.obc->set_clone_ssc(manager.head_state.obc->ssc);
      manager.target_state.demote_excl_to(RWState::RWREAD);
    }
  }

  // Check if objects are corrupted (missing snapset)
  // 任一上下文缺少快照集引用都不能交给后续业务操作。
  if (!manager.target_state.obc->ssc || !manager.head_state.obc->ssc) {
    LOG_PREFIX(ObjectContextLoader::load_and_lock_clone);
    ERRORDPP("object {} or head {} has null ssc - corrupted snapset",
             dpp, manager.target, manager.head_state.obc->get_oid());
    co_await load_obc_iertr::future<>(
      crimson::ct_error::object_corrupted::make()
    );
  }

  ceph_assert(manager.target_state.obc->ssc);
  ceph_assert(manager.head_state.obc->ssc);
  // 两个槽都通过检查后，将访问范围延长到管理器释放时。
  releaser.cancel();
}

// 按请求的初始标识选择加载顺序，快照之后仍可能解析为头对象。
ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock(Manager &manager, RWState::State lock_type)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  // 头对象无需再经快照集查找实际目标。
  if (manager.target.is_head()) {
    return load_and_lock_head(manager, lock_type);
  } else {
    return load_and_lock_clone(manager, lock_type);
  }
}

// 等待后端元数据并在安装前验证头对象所需的快照集。
ObjectContextLoader::load_obc_iertr::future<>
ObjectContextLoader::load_obc(
  ObjectContextRef obc,
  PGBackend::load_metadata_iertr::future<PGBackend::loaded_object_md_t::ref> _md)
{
  LOG_PREFIX(ObjectContextLoader::load_obc);
  // 后端错误从此处传播，失败时不会设置加载完成标志。
  auto md = co_await std::move(_md);
  // 克隆可以稍后关联头快照集，头对象缺失该引用则视为损坏。
  if (md->os.oi.soid.is_head() && !md->ssc) {
	  ERRORDPP("oid {} missing snapsetcontext",
               dpp, md->os.oi.soid);
	  co_await load_obc_iertr::future<>(
          crimson::ct_error::object_corrupted::make());
  }
  // 将通过校验的元数据移交给同步安装入口。
  load_obc(obc, std::move(md));
}

// 把读盘或恢复解码得到的状态安装到目标上下文。
void
ObjectContextLoader::load_obc(
  ObjectContextRef obc,
  PGBackend::loaded_object_md_t::ref md)
{
  const hobject_t& oid = md->os.oi.soid;
  LOG_PREFIX(ObjectContextLoader::load_obc);
  DEBUGDPP("loaded obs {} for {}", dpp, md->os.oi, oid);
  // 头对象同时接管对象信息和快照集引用。
  if (oid.is_head()) {
    ceph_assert(md->ssc);
    obc->set_head_state(std::move(md->os),
		      std::move(md->ssc));
    // 状态就绪后通知 PG，回调在下面两项缓存替换之前执行。
    on_head_loaded(obc);
  } else {
    // we load and set the ssc only for head obc.
    // For clones, the head's ssc will be referenced later.
    // See set_clone_ssc
    // 克隆只安装自身状态，头对象引用由外层补齐。
    obc->set_clone_state(std::move(md->os));
  }
  // 将属性缓存和可选头部一并移交，避免保留旧版本的值。
  obc->attr_cache = std::move(md->attr_cache);
  obc->omap_header = std::move(md->omap_header);
  DEBUGDPP("loaded obc {} for {}", dpp, obc->obs.oi, obc->obs.oi.soid);
}

// PG 区间改变时中断仍在等待对象访问权的请求。
void ObjectContextLoader::notify_on_change(bool is_primary)
{
  LOG_PREFIX(ObjectContextLoader::notify_on_change);
  DEBUGDPP("is_primary: {}", dpp, is_primary);
  // 只遍历登记中的对象，同一对象上的等待者由锁统一唤醒。
  for (auto& obc : obc_set_accessing) {
    DEBUGDPP("interrupting obc: {}", dpp, obc.get_oid());
    // 异常携带当前是否为主分片的信息，缓存失效另由 PG 执行。
    obc.interrupt(::crimson::common::actingset_changed(is_primary));
  }
}
}
