// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include <map>
#include <set>
#include <string>

#include "common/config_tracker.h"

class ConfigValues;

// @c ObserverMgr manages a set of config observers which are interested in
// the changes of settings at runtime.
// 按键索引订阅关系，普通代理在自身锁内修改和遍历这张表。
template<class ConfigObs>
class ObserverMgr : public ConfigTracker {
public:
  // 共享的是存放裸指针的对象，计数归零不会删除观察者本身。
  using config_obs_ptr = std::shared_ptr<ConfigObs*>;
  // 注销方用弱引用检查是否还有通知批次持有本次注册。
  using config_obs_wptr = std::weak_ptr<ConfigObs*>;
  // 将同一次注册命中的多个键合并，交付时只需调用一次观察者。
  typedef std::map<config_obs_ptr, std::set<std::string>> rev_obs_map;
  // 收集函数可保留注册引用，键名若要跨出遍历则需复制。
  typedef std::function<void(config_obs_ptr, const std::string&)> config_gather_cb;

  // Adds a new observer to this configuration. You can do this at any time,
  // but it will only receive notifications for the changes that happen after
  // you attach it, obviously.
  //
  // Most developers will probably attach their observers after global_init,
  // but before anyone can call injectargs.
  //
  // The caller is responsible for allocating observers.
  // 调用者保证观察者存活，并为注销提供至少一个可匹配的键。
  void add_observer(ConfigObs* observer);

  // Remove an observer from this configuration.
  // This doesn't delete the observer! If you allocated it with new(),
  // you need to delete it yourself.
  // This function will assert if you try to delete an observer that isn't
  // there.
  // 移除索引后返回弱引用，等待在途通知结束由代理负责。
  config_obs_wptr remove_observer(ConfigObs* observer);
  // invoke callback for every observers tracking keys
  // 全量初始化时枚举每对订阅关系，无需先产生变更。
  void for_each_observer(config_gather_cb callback);
  // invoke callback for observers keys tracking the provided change set
  // 只遍历变更键对应的订阅，布尔标记控制输出提示。
  void for_each_change(const std::map<std::string,bool>& changes,
                       config_gather_cb callback, std::ostream *oss);
  // 提供写入检查所需的按键查询，不触发回调。
  bool is_tracking(const std::string& name) const override;

private:
  // Maps configuration options to the observer listening for them.
  // 同一配置可由多个组件独立订阅。
  using obs_map_t = std::multimap<std::string, config_obs_ptr>;
  // 索引持有键名及注册引用，观察者内存仍归注册方。
  obs_map_t observers;
};

// we could put the implementations in a .cc file, and only instantiate the
// used template specializations explicitly, but that forces us to involve
// unused headers and libraries at compile-time. for instance, for instantiate,
// to instantiate ObserverMgr for seastar, we will need to include seastar
// headers to get the necessary types in place, but that would force us to link
// the non-seastar binaries against seastar libraries. so, to avoid pulling
// in unused dependencies at the expense of increasing compiling time, we put
// the implementation in the header file.
// 每次注册创建一份共享记录，供该观察者的所有键复用。
template<class ConfigObs>
void ObserverMgr<ConfigObs>::add_observer(ConfigObs* observer)
{
  // 用同一控制块关联索引和稍后收集的通知批次。
  auto ptr = std::make_shared<ConfigObs*>(observer);

  // 逐个接收观察者声明的键，空列表不会留下索引项。
  for (auto&& k : observer->get_tracked_keys()) {
    // 把临时列表中的字符串移入索引，避免保存临时引用。
    observers.emplace(std::move(k), ptr);
  }
}

// 按裸指针扫描全部键，注销后新批次无法再从索引收集它。
template<class ConfigObs>
typename ObserverMgr<ConfigObs>::config_obs_wptr ObserverMgr<ConfigObs>::remove_observer(ConfigObs* observer)
{
  [[maybe_unused]] bool found_obs = false;
  config_obs_ptr ptr;
  // 同一对象可能订阅多个不相邻的键，命中后仍需继续扫描。
  for (auto o = observers.begin(); o != observers.end(); ) {
    // 对比实际观察者地址，而非共享记录的存放地址。
    if (*o->second == observer) {
      // 先保留注册引用，删除节点后仍能为等待方构造弱引用。
      ptr = std::move(o->second);
      // 使用删除返回的后继，避免越过相邻的匹配项。
      o = observers.erase(o);
      found_obs = true;
    } else {
      // 未匹配的订阅保留给后续通知。
      ++o;
    }
  }
  // 未找到任何订阅意味着注册和注销不配对。
  ceph_assert(found_obs);
  // 局部强引用退出时释放，已收集的批次仍可延长记录寿命。
  return config_obs_wptr(ptr);
}

// 枚举所有注册键，由调用方负责按观察者归并。
template<class ConfigObs>
void ObserverMgr<ConfigObs>::for_each_observer(config_gather_cb callback)
{
  for (const auto& [key, obs] : observers) {
    // 每次只提交一对记录和键，同一对象可能出现多次。
    callback(obs, key);
  }
}

// 将变更集合与订阅索引按键匹配，实际通知留到收集结束后。
template<class ConfigObs>
void ObserverMgr<ConfigObs>::for_each_change(const std::map<std::string,bool>& changes,
                                             config_gather_cb callback, std::ostream *oss)
{
  // create the reverse observer mapping, mapping observers to the set of
  // changed keys that they'll get.
  std::string val;
  // 每轮独立定位一个变更键对应的全部观察者。
  for (auto& [key, present] : changes) {
    auto [first, last] = observers.equal_range(key);
    // 仅对可读取的键输出提示，下面的回调收集不受此条件限制。
    if ((oss) && present) {
      (*oss) << key << " = '" << val << "' ";
      if (first == last) {
        (*oss) << "(not observed, change may require restart) ";
      }
    }
    // 即使读取失败，也要把这个键交给所有匹配的订阅者。
    for (auto r = first; r != last; ++r) {
      callback(r->second, key);
    }
  }
}

// 运行期检查只需知道该键是否至少有一个订阅。
template<class ConfigObs>
bool ObserverMgr<ConfigObs>::is_tracking(const std::string& name) const
{
  return observers.count(name) > 0;
}
