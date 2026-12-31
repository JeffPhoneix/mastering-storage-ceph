// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <deque>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <vector>
#include <seastar/core/reactor.hh>
#include <seastar/core/sharded.hh>
#include "common/config.h"
#include "common/config_obs.h"
#include "common/config_obs_mgr.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "crimson/common/config_key.h"

namespace ceph {
class Formatter;
}

namespace ceph::global {
// 供全局配置实现接收设置，Crimson 的弱实现直接返回零。
int g_conf_set_val(const std::string& key, const std::string& s);
// 为删除覆盖项保留全局入口，弱实现不会修改分片快照。
int g_conf_rm_val(const std::string& key);
}

namespace crimson::common {

// a facade for managing config. each shard has its own copy of ConfigProxy.
//
// In seastar-osd, there could be multiple instances of @c ConfigValues in a
// single process, as we are using a variant of read-copy-update mechinary to
// update the settings at runtime.
// 各分片就近读值，修改集中到快照所属分片执行，再向其他分片发布。
class ConfigProxy : public seastar::peering_sharded_service<ConfigProxy>
{
  // 同一版本的快照由所属分片上的轻量引用计数管理。
  using LocalConfigValues = seastar::lw_shared_ptr<ConfigValues>;
  // 外层引用记录所属分片，其他代理可持有该版本而不直接改本地引用计数。
  seastar::foreign_ptr<LocalConfigValues> values;

  // 非零分片启动后借用零号分片的配置实现。
  md_config_t* remote_config = nullptr;
  // 仅零号分片拥有配置实现并负责其生命周期。
  std::unique_ptr<md_config_t> local_config;

  // A copy of *values that this shard owns, at the same address for the
  // life of the shard, see get_local_values(). Updated whenever values is.
  // 原址更新供跨等待保存引用的调用方使用，内容可能随等待发生变化。
  ConfigValues local_values;

  // 观察者收到发生变化的本地代理以及自己订阅的键。
  using ConfigObserver = ceph::md_config_obs_impl<ConfigProxy>;
  // 每个分片独立登记观察者，发布时分别收集回调。
  ObserverMgr<ConfigObserver> obs_mgr;

  // The effective values of the options that were read by a hashed key
  // (see conf_key_t), indexed by that hash. Filled on first use, and
  // emptied whenever this shard's 'values' is replaced.
  //
  // An open-addressing table, its size a power of two: a hit is one masked
  // index and, nearly always, one probe. The values live in a deque, so
  // that a reference to one stays valid while the table grows.
  // 缓存项保留名字和值，索引扩容时无需移动它。
  struct cached_val_t {
    // 借用键名以检查不同名称的散列碰撞。
    std::string_view name;
    // 保存解析后的有效值，命中时可直接按类型取引用。
    Option::value_t value;
  };
  // 索引槽只记录查找信息，不拥有值。
  struct cache_slot_t {
    // 零也可作合法散列，空槽由指针判定。
    uint64_t hash = 0;
    // 指向双端队列里的条目，整批失效时必须清空。
    cached_val_t* val = nullptr;   // null: the slot is free
  };
  // 初始槽数取二的幂，后续翻倍仍可用掩码取模。
  static constexpr std::size_t val_cache_initial_slots = 64;
  // 本分片的只读查询也可填充索引。
  mutable std::vector<cache_slot_t> val_cache_slots =
    std::vector<cache_slot_t>(val_cache_initial_slots);
  // 尾部追加保留已有元素地址，使先前返回的引用在扩容后仍有效。
  mutable std::deque<cached_val_t> val_cache_store;

  // 切换快照时同时废弃索引和实际值。
  void invalidate_cache() noexcept {
    // 尚未缓存任何值时不用扫描槽表。
    if (val_cache_store.empty()) {
      return;
    }
    // 先断开槽内指针，再销毁它们指向的值。
    std::ranges::fill(val_cache_slots, cache_slot_t{});
    val_cache_store.clear();
  }

  // the slot holding 'hash', or the free one where it should go
  // 按完整散列找已有条目或可插入的第一个空位。
  cache_slot_t& find_cache_slot(uint64_t hash) const noexcept {
    // 槽数为二的幂，掩码同时承担定位和回绕。
    const std::size_t mask = val_cache_slots.size() - 1;
    // 低位相同的键逐槽向后探测，到表尾后从零继续。
    for (std::size_t i = hash & mask; ; i = (i + 1) & mask) {
      auto& slot = val_cache_slots[i];
      // 散列相同就交给读方核名，空槽表示该键尚未缓存。
      if (slot.hash == hash || !slot.val) {
        return slot;
      }
    }
  }

  // 把按名称解析出的值加入当前版本的缓存。
  cached_val_t& cache_value(conf_key_t key, Option::value_t&& value) const {
    // at most half full, so that probe sequences stay short (and end)
    // 插入后若超过半满就先扩容，确保探测总能遇到空槽。
    if ((val_cache_store.size() + 1) * 2 > val_cache_slots.size()) {
      std::vector<cache_slot_t> old(val_cache_slots.size() * 2);
      // 交换后新表全空，旧索引留给下面的重排过程。
      old.swap(val_cache_slots);
      // 按新掩码重排所有已占用槽，值本身仍留在原地址。
      for (const auto& slot : old) {
        // 空槽没有对应值，无需迁移。
        if (slot.val) {
          find_cache_slot(slot.hash) = slot;
        }
      }
    }
    // 移入有效值后再发布地址，避免槽指向临时参数。
    auto& val = val_cache_store.emplace_back(key.name, std::move(value));
    // 扩容可能改变位置，必须重新定位新键。
    find_cache_slot(key.hash) = cache_slot_t{key.hash, &val};
    return val;
  }

  // 读配置时优先使用启动阶段安装的远端实现，否则访问本地实现。
  const md_config_t& get_config() const {
    return remote_config ? *remote_config : * local_config;
  }
  // 变更路径也复用同一实现，快照的发布顺序由变更入口控制。
  md_config_t& get_config() {
    return remote_config ? *remote_config : * local_config;
  }

  // apply changes to all shards
  // @param func a functor which accepts @c "ConfigValues&"
  // 把修改函数移到快照所属分片，返回结果覆盖各分片的通知过程。
  template<typename Func>
  auto do_change(Func&& func) {
    // 区分只修改配置的动作和还需向调用方交付结果的动作。
    using T = std::invoke_result_t<Func, ConfigValues&>;
    // 按引用记录的归属投递，让连续修改从所属分片的最新快照开始。
    return container().invoke_on(values.get_owner_shard(),
                                 [func = std::move(func)](ConfigProxy& owner) {
      // apply the changes to a copy of the values
      // 复制当前版本，修改函数抛出时不会用这份副本替换现有快照。
      auto new_values = seastar::make_lw_shared(*owner.values);
      // 上轮广播可能尚未结束，本轮只记录自己改过的键。
      new_values->changed.clear();

      // always apply the new settings synchronously on the owner shard, to
      // avoid racings with other do_change() calls in parallel.
      // 所属分片在首次异步等待前完成本地替换和通知。
      auto apply_and_propagate = [&owner, new_values]() {
        // 反向索引把多个变更键合并到同一观察者的一次调用中。
        ObserverMgr<ConfigObserver>::rev_obs_map rev_obs;
        // 先发布新引用，再更新固定地址副本和缓存，供回调读取。
        owner.values.reset(new_values);
        owner.local_values = *owner.values;
        owner.invalidate_cache();
        std::map<std::string, bool> changes_present;
        // 逐键收集查询状态，观察者匹配按键名进行。
        for (const auto& change : owner.values->changed) {
          std::string dummy;
          // 这里存的是查询返回码转成的布尔值，查询得到的字符串被丢弃。
          changes_present[change] = owner.get_val(change, &dummy);
        }
        // 按本分片订阅关系分组，空输出流使查询状态不参与通知筛选。
        owner.obs_mgr.for_each_change(changes_present,
                                      [&rev_obs](auto obs,
                                                 const std::string &key) {
                                        rev_obs[obs].insert(key);
                                      }, nullptr);
        // 同步通知每个命中的观察者，此时其他分片可能仍读旧版本。
        for (auto& [obs, keys] : rev_obs) {
          (*obs)->handle_conf_change(owner, keys);
        }

        // 零号分片已完成本地更新，并行向其余分片分发同一版本。
        return seastar::parallel_for_each(std::views::iota(1u, seastar::this_smp_shard_count()),
                                          [&owner, new_values] (auto cpu) {
          // 为目标分片单独持有跨分片引用，避免广播期间快照提前释放。
          return owner.container().invoke_on(cpu,
            [foreign_values = seastar::make_foreign(new_values)](ConfigProxy& proxy) mutable {
              // 在目标分片替换旧引用，再原址刷新供长期借用的副本。
              proxy.values.reset();
              proxy.values = std::move(foreign_values);
              proxy.local_values = *proxy.values;
              // 先清掉旧缓存，避免观察者按散列读到上一个版本。
              proxy.invalidate_cache();

              std::map<std::string, bool> changes_present;
              // 从收到的版本重建键表，不从所属分片借用临时容器。
              for (const auto& change : proxy.values->changed) {
                std::string dummy;
                changes_present[change] = proxy.get_val(change, &dummy);
              }

              // 目标分片有自己的订阅关系，需要重新按观察者归并。
              ObserverMgr<ConfigObserver>::rev_obs_map rev_obs;
              proxy.obs_mgr.for_each_change(changes_present,
                [&rev_obs](auto obs, const std::string& key) {
                  rev_obs[obs].insert(key);
                }, nullptr);
              // 在目标分片同步调用本地观察者，返回后该分片的通知才结束。
              for (auto& [obs, keys] : rev_obs) {
                (*obs)->handle_conf_change(proxy, keys);
              }
            });
          }).finally([new_values] {
            // 广播成功或失败都清空这版的变更集，已安装的快照不会回滚。
            new_values->changed.clear();
          });
      };

      // Construct the functor result directly so T need not be
      // default-constructible or assignable.
      // 无返回值时修改成功即可发布，异常会跳过发布步骤。
      if constexpr (std::is_void_v<T>) {
        func(*new_values);
        return apply_and_propagate();
      } else {
        // 先保存修改函数的结果，等传播成功才移交调用者。
        auto result = func(*new_values);
        return apply_and_propagate().then(
          [result = std::move(result)]() mutable {
            return std::move(result);
          });
      }
    });
  }
public:
  // 构造负责建立初值，其他分片的读取依赖后续启动分发。
  ConfigProxy(const EntityName& name, std::string_view cluster);
  // 借用当前版本，跨等待前需考虑快照被替换。
  const ConfigValues* operator->() const noexcept {
    return values.get();
  }
  // 按值复制，调用者可独立保留这一时刻的配置。
  const ConfigValues get_config_values() {
     return *values.get();
  }
  // The values of this shard, at an address that stays valid for the life
  // of the shard. A config change replaces the object behind operator->()
  // and frees the old one, so code that keeps a reference across a wait
  // (cls methods run in a seastar::thread and wait for reads) must use this.
  // A change that lands during the wait updates these values in place.
  // 需要跨等待持有地址时使用此引用，恢复后读取的可能是新值。
  const ConfigValues& get_local_values() const noexcept {
    return local_values;
  }
  // 直接访问当前快照的可写成员，此入口本身不会触发发布。
  ConfigValues* operator->() noexcept {
    return values.get();
  }

  // 按调用方已有版本请求配置编码和返回版本。
  void get_config_bl(uint64_t have_version,
		     ceph::buffer::list *bl,
		     uint64_t *got_version) {
    get_config().get_config_bl(get_config_values(), have_version,
                               bl, got_version);
  }
  // 按当前配置上下文编码默认值。
  void get_defaults_bl(ceph::buffer::list *bl) {
    get_config().get_defaults_bl(get_config_values(), bl);
  }
  // 等待初值分发到其他代理。
  seastar::future<> start();
  // required by sharded<>
  // 服务停止接口无需额外异步清理，立即报告完成。
  seastar::future<> stop() {
    return seastar::make_ready_future<>();
  }
  // 注册到当前分片的订阅表。
  void add_observer(ConfigObserver* obs) {
    obs_mgr.add_observer(obs);
  }
  // 对象退出订阅时从本分片移除，避免后续通知它。
  void remove_observer(ConfigObserver* obs) {
    obs_mgr.remove_observer(obs);
  }
  // 移除显式配置项，先调用全局入口再更新分片快照。
  seastar::future<> rm_val(const std::string& key) {
    ceph::global::g_conf_rm_val(key);
    // 复制键名，使跨分片执行时不再依赖入参引用。
    return do_change([key, this](ConfigValues& values) {
      auto ret = get_config().rm_val(values, key);
      // 负返回码转为异常，阻止发布副本，前面的全局调用没有补偿步骤。
      if (ret < 0) {
        throw std::invalid_argument(cpp_strerror(ret));
      }
    });
  }
  // 设置覆盖值，分片发布结果由后续变更链决定。
  seastar::future<> set_val(const std::string& key,
			    const std::string& val) {
    // 调用全局设置入口后继续修改快照，不依据该入口的返回码分支。
    ceph::global::g_conf_set_val(key, val);
    return do_change([key, val, this](ConfigValues& values) {
      std::stringstream err;
      // 让配置实现校验字符串并收集失败原因。
      auto ret = get_config().set_val(values, obs_mgr, key, val, &err);
      // 校验失败时把详细原因送回调用方。
      if (ret < 0) {
	throw std::invalid_argument(err.str());
      }
    });
  }
  // 按名称输出字符串形式的值并保留查询状态码。
  int get_val(std::string_view key, std::string *val) const {
    return get_config().get_val(*values, key, val);
  }
  // 按名称获取指定类型的值副本，不依赖散列缓存寿命。
  template<typename T>
  const T get_val(std::string_view key) const {
    return get_config().template get_val<T>(*values, key);
  }
  /**
   * The value of an option named by a hashed key, e.g.
   * get_val<uint64_t>("osd_max_pgls"_ckey).
   *
   * Much cheaper than the by-name flavour, as the effective value is taken
   * from this shard's cache. The first read of an option after a
   * configuration change takes the by-name path, and refills the cache.
   *
   * The reference is valid until the next configuration change: do not
   * hold on to it across a point where the reactor may run something else.
   *
   * As with the by-name flavour, std::bad_variant_access is thrown for an
   * unknown option, or one that is not of type T.
   */
  // 按编译期键借用缓存值，不能跨可能改变配置的调度点保留引用。
  template<typename T>
  const T& get_val(conf_key_t key) const {
    const auto& slot = find_cache_slot(key.hash);
    // 首次读取或失效后按原名解析，成功才写入缓存。
    if (!slot.val) [[unlikely]] {
      return std::get<T>(
        cache_value(
          key,
          Option::value_t{
            std::in_place_type<T>,
            get_config().template get_val<T>(*values, key.name)}).value);
    }
    // two option names with the same hash?
    // 同地址的字面量可快速通过，否则核对内容以拒绝同散列异名。
    ceph_assert(slot.val->name.data() == key.name.data() ||
                slot.val->name == key.name);
    // 按请求类型借用值，类型不符会抛出变体访问异常。
    return std::get<T>(slot.val->value);
  }

  // 向调用方列出配置实现识别的节名。
  int get_all_sections(std::vector<std::string>& sections) const {
    return get_config().get_all_sections(sections);
  }

  // 按给定节列表查文件值，由调用方决定是否展开元变量。
  int get_val_from_conf_file(const std::vector<std::string>& sections,
			     const std::string& key, std::string& out,
			     bool expand_meta) const {
    return get_config().get_val_from_conf_file(*values, sections, key,
					       out, expand_meta);
  }

  // 默认最小副本数为零时按给定副本数折半向上取整，否则不超过副本数。
  unsigned get_osd_pool_default_min_size(uint8_t size) const {
    return get_config().get_osd_pool_default_min_size(*values, size);
  }
  // 默认总数取默认区域数与每区域副本数的乘积。
  uint64_t get_osd_pool_default_total_size() const {
    return get_config().get_osd_pool_default_total_size(*values);
  }

  // 复制监视器下发的键值表，在所属分片应用后通知各代理。
  seastar::future<>
  set_mon_vals(const std::map<std::string,std::string,std::less<>>& kv) {
    return do_change([kv, this](ConfigValues& values) {
      get_config().set_mon_vals(nullptr, values, obs_mgr, kv, nullptr);
    });
  }

  // 把运行时注入的参数作为一次配置变更。
  seastar::future<> inject_args(const std::string& s) {
    return do_change([s, this](ConfigValues& values) {
      std::stringstream err;
      // 注入返回非零时中止发布，并把解析原因转为异常。
      if (get_config().injectargs(values, obs_mgr, s, &err)) {
        throw std::invalid_argument(err.str());
      }
    });
  }
  void show_config(ceph::Formatter* f) const;

  // 消费已识别的命令行选项，异步返回其余参数。
  seastar::future<std::vector<std::string>>
  parse_argv(std::vector<std::string> args) {
    // Take args by value so the lambda can safely be invoked on another shard
    return do_change([args = std::move(args), this](ConfigValues& values) {
      // 从闭包拥有的字符串临时借用字符指针。
      auto argv_view = args | std::views::transform(&std::string::c_str);
      std::vector<const char*> argv(argv_view.begin(), argv_view.end());
      // 按命令行优先级解析，参数容器只留下未消费项。
      get_config().parse_argv(values, obs_mgr, argv, CONF_CMDLINE);
      // 在闭包释放字符串前将剩余参数复制为独立结果。
      return std::vector<std::string>(argv.begin(), argv.end());
    });
  }

  // 按 OSD 身份解析环境设置，再沿统一路径发布。
  seastar::future<> parse_env() {
    return do_change([this](ConfigValues& values) {
      get_config().parse_env(CEPH_ENTITY_TYPE_OSD,
			     values,
			     obs_mgr);
    });
  }

  // 依次尝试候选文件，可忽略的失败耗尽列表时也会正常结束。
  seastar::future<> parse_config_files(const std::string& conf_files);

  // 用分片服务容器统一管理每个反应器的配置代理。
  using ShardedConfig = seastar::sharded<ConfigProxy>;

private:
  // 所有本地访问和跨分片调用共享此容器。
  static ShardedConfig sharded_conf;
  friend ConfigProxy& local_conf();
  friend ShardedConfig& sharded_conf();
};

// 直接取得当前分片代理，不跨核请求配置值。
inline ConfigProxy& local_conf() {
  return ConfigProxy::sharded_conf.local();
}

// 启动和停止等需要管理全部代理的操作使用容器入口。
inline ConfigProxy::ShardedConfig& sharded_conf() {
  return ConfigProxy::sharded_conf;
}

// 动态名称走本分片按名查询，返回独立值。
template<typename T>
const T get_conf(std::string_view key) {
  return local_conf().template get_val<T>(key);
}

/// the cheap flavour: get_conf<T>("option_name"_ckey).
/// See ConfigProxy::get_val(conf_key_t) for the lifetime of the reference.
// 字面量键走本分片缓存，引用只在本轮配置有效期间使用。
template<typename T>
const T& get_conf(conf_key_t key) {
  return local_conf().template get_val<T>(key);
}

}
