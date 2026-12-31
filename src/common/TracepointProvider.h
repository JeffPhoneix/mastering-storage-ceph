// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_TRACEPOINT_PROVIDER_H
#define CEPH_TRACEPOINT_PROVIDER_H

#include "common/ceph_context.h"
#include "common/config_obs.h"
#include "common/ceph_mutex.h"
#include "include/dlfcn_compat.h"

// 将一组跟踪点的动态库寿命绑定到配置观察者。
class TracepointProvider : public md_config_obs_t {
public:
  // 用库名和配置键描述一个提供者，供模板选择单例类型。
  struct Traits {
    // 借用动态库名，构造提供者时复制到成员。
    const char *library;
    // 借用启用开关的名称，供配置系统订阅。
    const char *config_key;

    // 保存两个指针，描述项所引用的文本需保持有效。
    Traits(const char *library, const char *config_key)
      : library(library), config_key(config_key) {
    }
  };

  // 上下文保存此包装对象，由它独占堆上的配置观察者。
  class Singleton {
  public:
    // 创建单例时同时开始监听对应的配置键。
    Singleton(CephContext *cct, const char *library, const char *config_key)
      : tracepoint_provider(new TracepointProvider(cct, library, config_key)) {
    }
    // 释放包装对象时连同观察者和动态库句柄一起收尾。
    ~Singleton() {
      delete tracepoint_provider;
    }

    // 只检查是否已经取得句柄，不重新读取配置或加锁。
    inline bool is_enabled() const {
      return tracepoint_provider->m_handle != nullptr;
    }
  private:
    // 包装对象负责删除该提供者。
    TracepointProvider *tracepoint_provider;
  };

  // 让不同描述项对应不同类型，配合库名构成上下文中的查找键。
  template <const Traits &traits>
  class TypedSingleton : public Singleton {
  public:
    // 将静态描述中的两个名称交给通用包装对象。
    explicit TypedSingleton(CephContext *cct)
      : Singleton(cct, traits.library, traits.config_key) {
    }
  };

  // 注册观察者并立即检查已有配置，便于启动时载入。
  TracepointProvider(CephContext *cct, const char *library,
                     const char *config_key);
  // 先取消订阅，再归还持有的库引用。
  ~TracepointProvider() override;

  // 禁止复制和移动，保持注册地址和句柄归属稳定。
  TracepointProvider(const TracepointProvider&) = delete;
  TracepointProvider operator =(const TracepointProvider&) = delete;
  TracepointProvider(TracepointProvider&&) = delete;
  TracepointProvider operator =(TracepointProvider&&) = delete;

  // 启用后端时在上下文锁内按库名和类型查找或创建，派生进程不要求丢弃该对象。
  template <const Traits &traits>
  static void initialize(CephContext *cct) {
#ifdef WITH_LTTNG
     cct->lookup_or_create_singleton_object<TypedSingleton<traits>>(
       traits.library, false, cct);
#endif
  }

protected:
  // 每个实例只订阅控制自身库的一个配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{m_config_key};
  }
  // 配置通知允许延后首次加载，关闭开关不会主动卸载。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set <std::string> &changed) override;

private:
  // 借用管理单例的上下文，用于注册、注销和错误输出。
  CephContext *m_cct;
  // 保存动态加载所需的库名副本。
  std::string m_library;
  // 订阅和读取配置使用同一个键。
  std::string m_config_key;

  // 串行化初始检查和配置回调中的句柄创建。
  ceph::mutex m_lock = ceph::make_mutex("TracepointProvider::m_lock");
  // 空值表示尚未取得库引用，成功后保持到析构。
  void* m_handle = nullptr;

  // 在没有句柄且开关明确启用时尝试加载。
  void verify_config(const ConfigProxy& conf);
};

#endif // CEPH_TRACEPOINT_PROVIDER_H
