// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/ConfigWatcher.h"
#include "include/container_ios.h"
#include "common/config_obs.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/api/Config.h"
#include <deque>
#include <string>
#include <vector>
#include <boost/algorithm/string/predicate.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ConfigWatcher: " \
                           << __func__ << ": "

namespace librbd {

// 为每个打开的镜像建立独立观察者，共享全局配置源。
template <typename I>
struct ConfigWatcher<I>::Observer : public md_config_obs_t {
  // 回指创建者，由创建者在自身销毁前注销本观察者。
  ConfigWatcher<I>* m_config_watcher;

  // 保存订阅键名，配置值由镜像刷新流程重新读取。
  std::vector<std::string> m_config_key_strs;

  // 注册前一次性从选项定义收集键，包含尚未显式赋值的选项。
  Observer(CephContext* cct, ConfigWatcher<I>* config_watcher)
    : m_config_watcher(config_watcher) {
    static const std::string rbd_key_prefix("rbd_");
    // 使用当前 CephContext 的配置模式确定可订阅范围。
    auto& schema = cct->_conf.get_schema();
    // 遍历全部定义，不依赖某一镜像当前的覆盖列表。
    for (auto& pair : schema) {
      // watch all "rbd_" keys for simplicity
      // 非 RBD 选项不会进入这条镜像更新路径。
      if (!pair.first.starts_with(rbd_key_prefix)) {
        continue;
      }

      // 复制键名供配置代理查询订阅范围。
      m_config_key_strs.emplace_back(pair.first);
    }
  }

  // 返回订阅列表的副本，后续覆盖关系变化无需重新注册。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return m_config_key_strs;
  }

  // 配置代理只需提供本轮变化的键，镜像自行判断影响范围。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string> &changed) override {
    // 复制变更集合，过滤时保留其他观察者看到的原始内容。
    m_config_watcher->handle_global_config_change(changed);
  }
};

// 构造时只绑定镜像，尚未向全局配置暴露回调。
template <typename I>
ConfigWatcher<I>::ConfigWatcher(I& image_ctx)
  : m_image_ctx(image_ctx) {
}

// 关闭流程负责注销，析构时检查是否仍有外部回调入口。
template <typename I>
ConfigWatcher<I>::~ConfigWatcher() {
  ceph_assert(m_observer == nullptr);
}

// 在镜像打开期间把已初始化的观察者交给配置代理。
template <typename I>
void ConfigWatcher<I>::init() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 先准备好回指和订阅列表，再允许配置代理调用它。
  m_observer = new Observer(cct, this);
  // 观察者的释放责任仍由本实例承担。
  cct->_conf.add_observer(m_observer);
}

// 关闭镜像时先解除订阅，再销毁回调依赖的对象。
template <typename I>
void ConfigWatcher<I>::shut_down() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 此路径只接受已初始化且尚未关闭的实例。
  ceph_assert(m_observer != nullptr);
  // 在回指仍有效时从注册表移除观察者。
  cct->_conf.remove_observer(m_observer);

  // 注销后才能释放观察者及其订阅列表。
  delete m_observer;
  // 清空所有权记录供析构检查。
  m_observer = nullptr;
}

// 只要有一个变更键未被镜像覆盖，就触发一次更新通知。
template <typename I>
void ConfigWatcher<I>::handle_global_config_change(
    std::set<std::string> changed_keys) {

  {
    // ignore any global changes that are being overridden
    // 与 apply_metadata 重建覆盖集合时的写锁互斥，避免读到半套配置。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 逐个剔除已成功应用的镜像级覆盖键。
    for (auto& key : m_image_ctx.config_overrides) {
      changed_keys.erase(key);
    }
  }
  // 全部变化都被覆盖时无需推进镜像刷新序号。
  if (changed_keys.empty()) {
    return;
  }

  auto cct = m_image_ctx.cct;
  ldout(cct, 10) << "changed_keys=" << changed_keys << dendl;

  // refresh the image to pick up any global config overrides
  // 离开镜像读锁后推进刷新序号，实际配置重载留给后续刷新。
  m_image_ctx.state->handle_update_notification();
}

} // namespace librbd

template class librbd::ConfigWatcher<librbd::ImageCtx>;
