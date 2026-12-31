// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <optional>
#include <utility>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>

#include "common/fmt_common.h"
#include "common/intrusive_lru.h"
#include "osd/object_state.h"
#include "crimson/common/exception.h"
#include "crimson/common/tri_mutex.h"
#include "crimson/osd/osd_operation.h"

namespace ceph {
  class Formatter;
}

namespace crimson::common {
  class ConfigProxy;
}

namespace crimson::osd {

class Watch;
struct SnapSetContext;
// 头对象和克隆通过侵入式引用共享同一份快照集。
using SnapSetContextRef = boost::intrusive_ptr<SnapSetContext>;

// 为侵入式缓存从对象上下文提取查找键。
template <typename OBC>
struct obc_to_hoid {
  // 缓存以含快照编号的逻辑对象标识区分各版本。
  using type = hobject_t;
  // 直接借用对象信息中的标识，引用随上下文生存。
  const type &operator()(const OBC &obc) {
    return obc.obs.oi.soid;
  }
};

// 快照集在执行分片内共享，引用计数不提供跨线程同步。
struct SnapSetContext :
  public boost::intrusive_ref_counter<SnapSetContext,
                                     boost::thread_unsafe_counter>
{
  // 标识该快照集所属的对象。
  hobject_t oid;
  // 保存快照序列、克隆列表及各克隆对应的快照。
  SnapSet snapset;
  // 缓存中有容器时也可能尚无对应的快照集。
  bool exists = false;
  /**
   * exists
   *
   * Because ObjectContext's are cached, we need to be able to express the case
   * where the object to which a cached ObjectContext refers does not exist.
   * ObjectContext's for yet-to-be-created objects are initialized with exists=false.
   * The ObjectContext for a deleted object will have exists set to false until it falls
   * out of cache (or another write recreates the object).
   */
  // 新建时只记录标识，等待加载或创建填入内容。
  explicit SnapSetContext(const hobject_t& o) :
    oid(o), exists(false) {}
};

// 将对象元数据、请求排序及访问锁绑定到同一个缓存条目。
class ObjectContext : public ceph::common::intrusive_lru_base<
  ceph::common::intrusive_lru_config<
    hobject_t, ObjectContext, obc_to_hoid<ObjectContext>>>
{
private:
  // 同一对象允许多读或多写并行，读写互斥，首次加载需要独占。
  tri_mutex lock;
  // 标记恢复正在使用对象，与锁内部的读者计数分别维护。
  bool recovery_read_marker = false;

public:
  // 对象信息与存在标志可表示已缓存但实际不存在的对象。
  ObjectState obs;
  // 克隆可暂缺此引用，加载器随后从头对象补齐。
  SnapSetContextRef ssc;
  // the watch / notify machinery rather stays away from the hot and
  // frequented paths. std::map is used mostly because of developer's
  // convenience.
  // 用监视 cookie 与客户端实体名共同区分注册项。
  using watch_key_t = std::pair<uint64_t, entity_name_t>;
  // 保留运行中的监视对象，头对象重新加载时可依据持久化信息重建。
  std::map<watch_key_t, seastar::shared_ptr<crimson::osd::Watch>> watchers;

  // attr cache. ECTransaction is the initial user
  // 属性名映射到二进制属性值，允许按不同字符串类型查找。
  using attr_cache_t = std::map<std::string, ceph::buffer::list, std::less<>>;
  // 纠删码读扩展属性依赖此缓存，写事务也会更新它。
  attr_cache_t attr_cache;

  /// The omap header, kept like attr_cache: loaded with the obc and
  /// changed when a request is submitted, so a read sees the header as it
  /// was before the request. std::nullopt if the OSD does not know the
  /// header: then OMAPGETHEADER reads it from the store. Used on
  /// replicated pools only. Kept in memory while the obc is cached.
  // 副本池用空可选值表示头部未知，已知的空头部仍可命中。
  std::optional<ceph::buffer::list> omap_header;

  // 同一头对象下的请求共用处理、等待复制和回复阶段。
  CommonOBCPipeline obc_pipeline;

  // 创建缓存项时只建立锁和初始对象状态，元数据可以稍后加载。
  ObjectContext(hobject_t hoid) : lock(hoid.to_str()),
                                  obs(std::move(hoid)) {}

  // 同时替换对象状态和快照集引用，保留现有锁与流水线。
  void update_from(
    std::pair<ObjectState, SnapSetContextRef> obc_data) {
    obs = obc_data.first;
    ssc = obc_data.second;
  }

  // 返回实际缓存对象的标识，可能已经从请求快照解析为克隆。
  const hobject_t &get_oid() const {
    return obs.oi.soid;
  }

  // 依据对象标识判断是否能作为快照集的加载来源。
  bool is_head() const {
    return get_oid().is_head();
  }

  // 统一取头对象标识，供同一快照族查找共享状态。
  hobject_t get_head_oid() const {
    return get_oid().get_head();
  }

  // 仅允许从已有快照集上下文的头对象借用快照集。
  const SnapSet &get_head_ss() const {
    ceph_assert(is_head());
    ceph_assert(ssc);
    return ssc->snapset;
  }

  // 安装头对象状态和快照集，供后续快照解析使用。
  void set_head_state(ObjectState &&_obs, SnapSetContextRef &&_ssc) {
    ceph_assert(is_head());
    obs = std::move(_obs);
    ssc = std::move(_ssc);
    // ObjectContextLoader::load_and_lock* rely on this to determine whether to
    // start loading from disk.  As this method fills in the metadata, such
    // loading will not be necessary in the future. loading_started will already
    // be set if this is invoked from ObjectContextLoader::load_and_lock*
    // 直接从推送安装状态时也要阻止加载器重复发起读盘。
    loading_started = true;
    fully_loaded = true;
  }

  // 安装克隆自身的对象状态，快照集引用另行补齐。
  void set_clone_state(ObjectState &&_obs) {
    ceph_assert(!is_head());
    obs = std::move(_obs);
    // ObjectContextLoader::load_and_lock* rely on this to determine whether to
    // start loading from disk.  As this method fills in the metadata, such
    // loading will not be necessary in the future. loading_started will already
    // be set if this is invoked from ObjectContextLoader::load_and_lock*
    // 这里的加载完成只表示对象状态已就绪，克隆仍可能缺快照集。
    loading_started = true;
    fully_loaded = true;
  }

  // 为克隆接入头对象的快照集引用。
  void set_clone_ssc(SnapSetContextRef head_ssc) {
    ceph_assert(!is_head());
    ssc = head_ssc;
  }

  /// pass the provided exception to any waiting consumers of this ObjectContext
  // 区间改变时向等待该对象锁的请求传播异常。
  template<typename Exception>
  void interrupt(Exception ex) {
    // 使排队者异常完成，已经持有的锁仍由各自管理器释放。
    lock.abort(std::move(ex));
    // 若恢复仍有标记，同步撤销以结束旧区间的跟踪。
    if (recovery_read_marker) {
      drop_recovery_read();
    }
  }

  // 区分状态已经安装和仅仅开始加载。
  bool is_loaded() const {
    return fully_loaded;
  }

  // 已被缓存失效操作移除的旧引用不能代表当前对象状态。
  bool is_valid() const {
    return !invalidated;
  }

private:
  // 管理器通过这个独立链钩将对象加入正在访问的集合。
  boost::intrusive::list_member_hook<> obc_accessing_hook;
  // 统计登记此对象的状态槽个数，头和目标可以指向同一个对象。
  uint64_t list_link_cnt = 0;

  /**
   * loading_started
   *
   * ObjectContext instances may be used for pipeline stages
   * prior to actually being loaded.
   *
   * ObjectContextLoader::load_and_lock* use loading_started
   * to determine whether to initiate loading or simply take
   * the desired lock directly.
   *
   * If loading_started is not set, the task must set it and
   * (syncronously) take an exclusive lock.  That exclusive lock
   * must be held until the loading completes, at which point the
   * lock may be relaxed or released.
   *
   * If loading_started is set, it is safe to directly take
   * the desired lock, once the lock is obtained loading may
   * be assumed to be complete.
   *
   * loading_started, once set, remains set for the lifetime
   * of the object.
   */
  // 首个加载者持独占锁置位，加载失败也不会将其复原。
  bool loading_started = false;

  /// true once set_*_state has been called, used for debugging
  // 只有安装过头对象或克隆的状态才为真，取锁后据此识别上次加载失败。
  bool fully_loaded = false;

  /**
   * invalidated
   *
   * Set to true upon eviction from cache.  This happens to all
   * cached obc's upon interval change and to the target of
   * a repop received on a replica to ensure that the cached
   * state is refreshed upon subsequent replica read.
   */
  // 对仍有外部引用的被逐出条目记录失效，避免误用旧状态。
  bool invalidated = false;

  friend class ObjectContextRegistry;
  friend class ObjectContextLoader;
public:

  // 多个管理器共享同一链钩，首次登记才真正入链。
  template <typename ListType>
  void append_to(ListType& list) {
    if (list_link_cnt++ == 0) {
      list.push_back(*this);
    }
  }

  // 每次注销抵消一次登记，最后一个使用者负责摘链。
  template <typename ListType>
  void remove_from(ListType&& list) {
    // 未登记的状态不能释放，避免计数下溢。
    assert(list_link_cnt > 0);
    // 还有其他使用者时必须保留区间变化通知入口。
    if (--list_link_cnt == 0) {
      list.erase(std::decay_t<ListType>::s_iterator_to(*this));
    }
  }

  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext & ctx) const {
    return fmt::format_to(
      ctx.out(), "ObjectContext({}, oid={}, refcount={})",
      (void*)this,
      get_oid(),
      get_use_count());
  }

  // 让加载器按访问链钩组织对象，独立于缓存的淘汰顺序。
  using obc_accessing_option_t = boost::intrusive::member_hook<
    ObjectContext,
    boost::intrusive::list_member_hook<>,
    &ObjectContext::obc_accessing_hook>;

  // 这里只检查锁是否空闲，不判断对象在存储中是否存在。
  bool empty() const {
    return !lock.is_acquired();
  }
  // 以锁是否被持有判断请求占用，不能据此计算排队人数。
  bool is_request_pending() const {
    return lock.is_acquired();
  }

  // 尝试立即取得恢复读锁，失败时不排队也不设置标记。
  bool get_recovery_read() {
    if (lock.try_lock_for_read()) {
      // 仅在取锁成功后记录恢复正在使用对象。
      recovery_read_marker = true;
      return true;
    } else {
      return false;
    }
  }
  // 调用方已经持有读锁，此处只核对读者并置标记。
  void wait_recovery_read() {
    assert(lock.get_readers() > 0);
    recovery_read_marker = true;
  }
  // 清除恢复标记不减少读锁计数，锁的释放另由持锁路径负责。
  void drop_recovery_read() {
    assert(recovery_read_marker);
    recovery_read_marker = false;
  }
};
// 通过缓存引用让上下文跨异步等待保持存活。
using ObjectContextRef = ObjectContext::Ref;

// 每个 PG 的注册表按对象标识复用上下文并监听容量配置。
class ObjectContextRegistry : public md_config_obs_t  {
  // 侵入式缓存同时管理按键查找和无外部引用对象的淘汰。
  ObjectContext::lru_t obc_lru;

public:
  // 从配置取得缓存条目目标数并订阅变化。
  ObjectContextRegistry(crimson::common::ConfigProxy &conf);
  // 析构时将缓存目标调到零以清理空闲条目。
  ~ObjectContextRegistry();

  // 返回引用和是否命中已有条目，新建时布尔值为假。
  std::pair<ObjectContextRef, bool> get_cached_obc(const hobject_t &hoid) {
    return obc_lru.get_or_create(hoid);
  }
  // 只查现有缓存，缺失时返回空引用且不触发加载。
  ObjectContextRef maybe_get_cached_obc(const hobject_t &hoid) {
    return obc_lru.get(hoid);
  }

  // 使包含两端的对象范围失效，单对象更新可传入相同的两端。
  void clear_range(const hobject_t &from,
                   const hobject_t &to) {
    obc_lru.clear_range(from, to, [](auto &obc) {
      // 仍被持有的旧条目会脱离缓存，持有者可据标记识别它。
      obc.invalidated = true;
    });
  }

  // PG 区间切换时清空全部索引，后续访问重新建立上下文。
  void invalidate_on_interval_change() {
    obc_lru.clear([](auto &obc) {
      obc.invalidated = true;
    });
  }

  // 逐项以持有引用的方式访问当前注册表。
  template <class F>
  void for_each(F&& f) {
    obc_lru.for_each(std::forward<F>(f));
  }

  // 只订阅对象上下文缓存容量配置。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 配置变化后重新设置缓存目标条目数。
  void handle_conf_change(const crimson::common::ConfigProxy& conf,
                          const std::set <std::string> &changed) final;
};

// 将请求快照映射成头对象或实际克隆，找不到对应版本时返回空值。
std::optional<hobject_t> resolve_oid(const SnapSet &ss,
                                     const hobject_t &oid);

} // namespace crimson::osd

template <>
struct fmt::formatter<RWState::State> : fmt::ostream_formatter {};
