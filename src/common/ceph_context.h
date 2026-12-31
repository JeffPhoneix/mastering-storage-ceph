// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CEPHCONTEXT_H
#define CEPH_CEPHCONTEXT_H

#include <atomic>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <typeinfo>
#include <typeindex>
#include <vector>

#include <boost/intrusive_ptr.hpp>

#include "include/any.h"
#include "include/common_fwd.h"
#include "include/compat.h"

#include "common/cmdparse.h"
#include "common/code_environment.h"
#include "msg/msg_types.h"
#ifdef WITH_CRIMSON
#include "crimson/common/config_proxy.h"
#else
#include "common/config_proxy.h"
#include "include/spinlock.h"
#endif


#include "common/debug_level_guard.h"
#include "crush/CrushLocation.h"

#ifdef HAVE_BREAKPAD
namespace google_breakpad {
  class ExceptionHandler;
}
#endif

class AdminSocket;
class AdminSocketHook;
class MonMap;

namespace ceph::common {
  // 后台线程借用上下文，必须在其依赖的服务销毁前退出。
  class CephContextServiceThread;
  // 将配置变更同步到实验特性集合和本地拓扑位置。
  class CephContextObs;
  // 管理套接字通过此适配器调用上下文的命令入口。
  class CephContextHook;
}

namespace ceph {
  class PluginRegistry;
  class HeartbeatMap;
  namespace logging {
    class Log;
    class SubsystemMap;
  }
}

#ifdef WITH_CRIMSON
namespace crimson::common {
// Crimson 上下文引用当前分片的配置和计数设施，自行持有随机源。
class CephContext {
public:
  // 从本地分片取得依赖，调用方需先准备好相应服务。
  CephContext();
  // 保留通用构造签名，三个传入参数均不影响此分支的初始化。
  CephContext(uint32_t,
	      code_environment_t=CODE_ENVIRONMENT_UTILITY,
	      int = 0)
    : CephContext{}
  {}
  // 移动时转移随机源，引用成员仍指向原分片服务。
  CephContext(CephContext&&) = default;
  // 在实现文件中销毁需要完整类型的随机源。
  ~CephContext();

  // 此实现固定报告对象存储服务类型。
  uint32_t get_module_type() const;
  // 此分支无条件放行实验特性，不查询传统上下文的名称集合。
  bool check_experimental_feature_enabled(const std::string& feature) {
    // everything crimson is experimental...
    return true;
  }
  // 借用当前上下文的随机源，调用方不负责删除。
  CryptoRandom* random() const;
  // 返回分片计数服务内部的集合。
  PerfCountersCollectionImpl* get_perfcounters_collection();
  // 配置代理由分片管理，引用不延长其寿命。
  crimson::common::ConfigProxy& _conf;
  // 计数服务同样由当前分片提供。
  crimson::common::PerfCountersCollection& _perf_counters_collection;
  // 在本地增加一次引用并返回原地址。
  CephContext* get();
  // 归还最后一份引用会触发自删除。
  void put();
private:
  // 随上下文释放的随机数生成器。
  std::unique_ptr<CryptoRandom> _crypto_random;
  // 从创建者的一份引用开始，普通计数不支持并发跨线程增减。
  unsigned nref = 1;
};
}
#else
#ifdef __cplusplus
namespace ceph::common {
#endif
/* A CephContext represents the context held by a single library user.
 * There can be multiple CephContexts in the same process.
 *
 * For daemons and utility programs, there will be only one CephContext.  The
 * CephContext contains the configuration, the dout object, and anything else
 * that you might want to pass to libcommon with every function call.
 */
// 传统上下文以引用计数管理一组共享服务，观察者和后台线程都回指本实例。
class CephContext {
public:
  // 常规入口由模块类型、运行环境和初始化标志选择服务配置。
  CephContext(uint32_t module_type_,
              enum code_environment_t code_env=CODE_ENVIRONMENT_UTILITY,
              int init_flags_ = 0);
  // 扩展入口允许调用方替换日志对象的创建方式。
  struct create_options {
    // 只有守护进程环境向配置代理传入守护进程标记。
    enum code_environment_t code_env=CODE_ENVIRONMENT_UTILITY;
    // 位掩码为零时不额外禁止后台服务。
    int init_flags = 0;
    // 工厂接收当前配置的子系统表，返回对象由上下文停止并删除。
    std::function<ceph::logging::Log* (const ceph::logging::SubsystemMap *)> create_log;
  };
  // 构造阶段安装观察者和命令入口，服务线程留到后续启动。
  CephContext(uint32_t module_type_,
	      const create_options& options);
  // 禁止复制和移动，避免已经注册的回调继续指向旧地址。
  CephContext(const CephContext&) = delete;
  CephContext& operator =(const CephContext&) = delete;
  CephContext(CephContext&&) = delete;
  CephContext& operator =(CephContext&&) = delete;

  // 供串行初始化去重，置位时后台服务可能还没有启动。
  bool _finished = false;
  // 先收回服务线程和各类回调，再释放它们借用的资源。
  ~CephContext();

  // ref count!
private:
  // 原子计数只管理上下文寿命，不保护各服务内部的数据。
  std::atomic<unsigned> nref;
public:
  // 调用方须已持有有效引用，新增的一份引用需用 put 归还。
  CephContext *get() {
    ++nref;
    return this;
  }
  // 最后一次归还会同步销毁上下文，调用后不能继续借用其成员。
  void put();

  // 配置代理持有实例配置，并按变更键通知已登记的观察者。
  ConfigProxy _conf;
  // 日志对象引用配置中的子系统表，由上下文负责停止和删除。
  ceph::logging::Log *_log;
#ifdef HAVE_BREAKPAD
  std::unique_ptr<google_breakpad::ExceptionHandler> _ex_handler;
  static_assert(sizeof(std::unique_ptr<google_breakpad::ExceptionHandler>) == sizeof(std::unique_ptr<char>));
#else
  // Reserve the space for the case when part of ceph is compiled with and other without HAVE_BREAKPAD
  std::unique_ptr<char> _ex_handler;
#endif

  /* init ceph::crypto */
  // 每次调用增加配对计数，首次调用才进入底层初始化入口。
  void init_crypto();

  /// shutdown crypto (should match init_crypto calls)
  // 与初始化串行配对，最后一次归还时才调用底层关闭入口。
  void shutdown_crypto();

  /* Start the Ceph Context's service thread */
  // 首次创建服务线程后再重放配置观察者并按路径启动管理套接字。
  void start_service_thread();

  /* Reopen the log files */
  // 仅向现有服务线程提出重开请求，返回时文件可能尚未重开。
  void reopen_logs();

  /* Get the module type (client, mon, osd, mds, etc.) */
  // 返回构造时指定的实体类型，区别于代码运行环境。
  uint32_t get_module_type() const;

  // this is here only for testing purposes!
  void _set_module_type(uint32_t t) {
    _module_type = t;
  }

  // 全局初始化可在早期阶段整体替换标志位。
  void set_init_flags(int flags);
  // 返回当前掩码，供启动和清理路径检查同一组选项。
  int get_init_flags() const;

  /* Get the PerfCountersCollection of this CephContext */
  // 借用上下文持有的计数器集合。
  PerfCountersCollection *get_perfcounters_collection();

  // 工作线程在此表登记心跳，服务线程从同一张表检查健康状态。
  ceph::HeartbeatMap *get_heartbeat_map() {
    return _heartbeat_map;
  }

  /**
   * Get the admin socket associated with this CephContext.
   *
   * Currently there is always an admin socket object,
   * so this will never return NULL.
   *
   * @return the admin socket
   */
  // 返回已构造的对象，是否已监听还取决于启动标志和套接字路径。
  AdminSocket *get_admin_socket();

  /**
   * process an admin socket command
   */
  // 将命令参数类型错误转换为负错误码，并把原因写入错误流。
  int do_command(std::string_view command, const cmdmap_t& cmdmap,
		 Formatter *f,
		 std::ostream& errss,
		 ceph::bufferlist *out);
  // 具体分派配置命令，调用方需提供有效的格式化器和输出缓冲区。
  int _do_command(std::string_view command, const cmdmap_t& cmdmap,
		  Formatter *f,
		  std::ostream& errss,
		  ceph::bufferlist *out);

  // 单个关联对象可用的内联存储上限，单位为字节。
  static constexpr std::size_t largest_singleton = 8 * 72;

  // 按名称和实际类型复用对象，构造参数和派生清理策略只在首次创建时生效。
  template<typename T, typename... Args>
  T& lookup_or_create_singleton_object(std::string_view name,
				       bool drop_on_fork,
				       Args&&... args) {
    // 编译期拒绝超过内联容量的类型。
    static_assert(sizeof(T) <= largest_singleton,
		  "Please increase largest_singleton.");
    // 在同一临界区查找和构造，防止并发调用为同一键创建两个实例。
    std::lock_guard lg(associated_objs_lock);
    // 类型参与索引，同名的不同类型可以共存。
    std::type_index type = typeid(T);

    // 借用名称视图查找，只有新节点需要保存名称副本。
    auto i = associated_objs.find(std::make_pair(name, type));
    // 命中已有对象时跳过构造，也不会补记新的清理标志。
    if (i == associated_objs.cend()) {
      // 清理表仅记录名称，派生前会清掉该名称下的所有类型。
      if (drop_on_fork) {
	associated_objs_drop_on_fork.insert(std::string(name));
      }
      // 在映射节点里直接构造对象，避免移动持有锁等不可移动资源的实例。
      i = associated_objs.emplace_hint(
	i,
	std::piecewise_construct,
	std::forward_as_tuple(name, type),
	std::forward_as_tuple(std::in_place_type<T>,
			      std::forward<Args>(args)...));
    }
    // 返回借用引用，解锁后对象内容由使用方同步，删除节点后引用失效。
    return ceph::any_cast<T&>(i->second);
  }

  /**
   * get a crypto handler
   */
  // 取得上下文拥有的管理器，调用者不能接管所有权。
  CryptoManager *get_crypto_manager() {
    return _crypto_mgr.get();
  }

  // 同一上下文的调用方共用一个随机源。
  CryptoRandom* random() const { return _crypto_random.get(); }

  /// check if experimental feature is enable, and emit appropriate warnings
  // 同时记录检查说明并返回是否允许使用该特性。
  bool check_experimental_feature_enabled(const std::string& feature);
  // 调用者提供有效的消息流，允许和拒绝两种结果都会写入说明。
  bool check_experimental_feature_enabled(const std::string& feature,
					  std::ostream *message);

  // 返回本实例的插件注册表，插件清理由上下文析构路径负责。
  ceph::PluginRegistry *get_plugin_registry() {
    return _plugin_registry;
  }

  // 保存稍后切换到的身份，本调用不改变进程权限。
  void set_uid_gid(uid_t u, gid_t g) {
    _set_uid = u;
    _set_gid = g;
  }
  // 返回管理套接字等文件应使用的用户编号。
  uid_t get_set_uid() const {
    return _set_uid;
  }
  // 返回与目标用户配套的组编号。
  gid_t get_set_gid() const {
    return _set_gid;
  }

  // 同时保留目标身份的文本表示，供启动阶段报告文件归属变更。
  void set_uid_gid_strings(const std::string &u, const std::string &g) {
    _set_uid_string = u;
    _set_gid_string = g;
  }
  // 按值取出用户标识文本，不借用内部字符串。
  std::string get_set_uid_string() const {
    return _set_uid_string;
  }
  // 按值取出组标识文本。
  std::string get_set_gid_string() const {
    return _set_gid_string;
  }

  // 由外部持有的观察者在进程派生前后分别调整自身状态。
  class ForkWatcher {
   public:
    // 允许通过基类析构，注册表本身不删除观察者。
    virtual ~ForkWatcher() {}
    // 在关联对象清理之前执行，仍可访问即将丢弃的资源。
    virtual void handle_pre_fork() = 0;
    // 子进程重启日志后通知观察者恢复运行。
    virtual void handle_post_fork() = 0;
  };

  // 只保存裸指针，调用方须保证观察者在通知期间仍有效。
  void register_fork_watcher(ForkWatcher *w) {
    // 与通知遍历共用自旋锁，回调内不能再次注册。
    std::lock_guard lg(_fork_watchers_lock);
    // 依登记顺序追加，同一指针重复登记会收到多次通知。
    _fork_watchers.push_back(w);
  }

  // 前台运行时移除首个匹配的临时异步网络栈。
  void drop_temp_messenger_obj();
  // 在启动静止期通知观察者，再删除标记为派生前丢弃的对象。
  void notify_pre_fork();
  // 只调用派生后钩子，已删除的关联对象需由后续使用方重新创建。
  void notify_post_fork();

  /**
   * update CephContext with a copy of the passed in MonMap mon addrs
   *
   * @param mm MonMap to extract and update mon addrs
   */
  // 从监视器映射复制各成员的公开地址组。
  void set_mon_addrs(const MonMap& mm);
  // 整体替换地址列表，使持有旧快照的读者可继续使用原列表。
  void set_mon_addrs(const std::vector<entity_addrvec_t>& in) {
    // 先复制输入向量，之后原映射的修改不影响这份地址数据。
    auto ptr = std::make_shared<std::vector<entity_addrvec_t>>(in);
// 两种实现均以宽松内存序替换共享指针，不为其他状态建立同步顺序。
#ifdef __cpp_lib_atomic_shared_ptr
    _mon_addrs.store(std::move(ptr), std::memory_order_relaxed);
#else
    atomic_store_explicit(&_mon_addrs, std::move(ptr), std::memory_order_relaxed);
#endif
  }
  // 返回共享所有权，尚未设置时可能为空，调用方还需检查列表是否为空。
  std::shared_ptr<std::vector<entity_addrvec_t>> get_mon_addrs() const {
#ifdef __cpp_lib_atomic_shared_ptr
    auto ptr = _mon_addrs.load(std::memory_order_relaxed);
#else
    auto ptr = atomic_load_explicit(&_mon_addrs, std::memory_order_relaxed);
#endif
    // 持有返回值可延长该版本的寿命，指针原子操作不保护向量的原地修改。
    return ptr;
  }

private:


  /* Stop and join the Ceph Context's service thread */
  // 先摘下线程指针再等待退出，避免持有自旋锁阻塞。
  void join_service_thread();

  // 配置实体对应的模块类型编号。
  uint32_t _module_type;

  // 启动阶段保存的选项位，服务停止时也会读取。
  int _init_flags;

  // 目标身份编号初始均为零，延迟降权路径检查其中是否有非零值。
  uid_t _set_uid; ///< uid to drop privs to
  gid_t _set_gid; ///< gid to drop privs to
  // 与数字身份配套的用户和组文本。
  std::string _set_uid_string;
  std::string _set_gid_string;

  // 尚未配对关闭的初始化次数，由生命周期路径串行维护。
  int _crypto_inited;

// 不同标准库分别使用原子共享指针或共享指针的原子自由函数。
#ifdef __cpp_lib_atomic_shared_ptr
  std::atomic<std::shared_ptr<std::vector<entity_addrvec_t>>> _mon_addrs;
#else
  std::shared_ptr<std::vector<entity_addrvec_t>> _mon_addrs;
#endif

  /* libcommon service thread.
   * SIGHUP wakes this thread, which then reopens logfiles */
  friend class CephContextServiceThread;
  // 由上下文拥有，空指针表示尚未创建或已被停止路径摘下。
  CephContextServiceThread *_service_thread;

  // 观察者以当前配置代理和变更键集接收通知。
  using md_config_obs_t = ceph::md_config_obs_impl<ConfigProxy>;

  // 在日志对象销毁前必须先从配置代理注销。
  md_config_obs_t *_log_obs;

  /* The admin socket associated with this context */
  // 构造时即可登记命令，实际监听推迟到服务启动阶段。
  AdminSocket *_admin_socket;

  /* lock which protects service thread creation, destruction, etc. */
  // 协调线程创建、重开请求和摘除，不代替线程内部的等待锁。
  ceph::spinlock _service_thread_lock;

  /* The collection of profiling loggers associated with this context */
  // 计数集合的寿命覆盖服务线程对计数器的访问。
  PerfCountersCollection *_perf_counters_collection;

  // 预留的计数器配置观察者指针，本实现初始化为空并在析构时清理。
  md_config_obs_t *_perf_counters_conf_obs;

  // 管理套接字只引用此钩子，注销完成后由上下文删除。
  CephContextHook *_admin_hook;

  // 上下文持有的工作线程心跳表，退出服务线程后才可释放。
  ceph::HeartbeatMap *_heartbeat_map;

  // 串行化正常运行期的关联对象查找和创建，派生清理另有静止期前提。
  ceph::spinlock associated_objs_lock;

  // 让存储的字符串和查询用的视图按同一复合键顺序比较。
  struct associated_objs_cmp {
    // 启用异构查找，避免每次命中都构造临时字符串。
    using is_transparent = std::true_type;
    // 先按名称排序，仅在名称相同时比较类型索引。
    template<typename T, typename U>
    bool operator ()(const std::pair<T, std::type_index>& l,
		     const std::pair<U, std::type_index>& r) const noexcept {
      return ((l.first < r.first)  ||
	      (l.first == r.first && l.second < r.second));
    }
  };

  // 节点持有名字、类型及原地构造的实例，擦除节点即析构实例。
  std::map<std::pair<std::string, std::type_index>,
	   ceph::immobile_any<largest_singleton>,
	   associated_objs_cmp> associated_objs;
  // 派生前按名称批量清理，遍历结束后清空本轮标记。
  std::set<std::string> associated_objs_drop_on_fork;

  // 保护观察者列表，通知期间也保持加锁。
  ceph::spinlock _fork_watchers_lock;
  // 保留注册顺序，裸指针不转移对象所有权。
  std::vector<ForkWatcher*> _fork_watchers;

  // crypto
  // 随本实例自动释放的随机源。
  std::unique_ptr<CryptoRandom> _crypto_random;
  // 在配对关闭加密设施之前显式销毁管理器。
  std::unique_ptr<CryptoManager> _crypto_mgr;

  // experimental
  // 负责接收全量通知及后续增量变更的上下文观察者。
  CephContextObs *_cct_obs;
  // 将整批名称重建与特性查询互斥，避免读到半份列表。
  ceph::spinlock _feature_lock;
  // 名称去重保存，星号表示放行所有特性。
  std::set<std::string> _experimental_features;

  // 注册表借用当前上下文，析构时在日志仍可用的阶段删除。
  ceph::PluginRegistry* _plugin_registry;

  DebugLevelGuard _debug_level_guard;

#ifdef CEPH_DEBUG_MUTEX
  md_config_obs_t *_lockdep_obs;
#endif

  // 多个通信实例共用一个由上下文持有的管理钩子。
  std::unique_ptr<AdminSocketHook> _msgr_hook;
  // 把首次创建与后续修改串行化，防止并发注册多个钩子。
  ceph::mutex _msgr_hook_lock = ceph::make_mutex("CephContext::msgr_hook");
public:
  // 保存当前实例的拓扑位置，配置更新由上下文观察者转入。
  TOPNSPC::crush::CrushLocation crush_location;

  /// Check debug subsystem levels and auto-revert any that have been
  /// above high_debug_level_threshold for longer than
  /// high_debug_level_reset_timeout. Called from daemon tick functions.
  void check_debug_level_guard();
  // 钩子不存在时执行创建函数，已有钩子时只执行修改函数。
  void modify_msgr_hook(std::function<AdminSocketHook*(void)> create,
			std::function<void(AdminSocketHook*)> add);
private:

  enum {
    l_cct_first,
    l_cct_total_workers,
    l_cct_unhealthy_workers,
    l_cct_last
  };
  enum {
    l_mempool_first = 873222,
    l_mempool_bytes,
    l_mempool_items,
    l_mempool_last
  };
  // This is just how PerfCounters indices work, we have a bunch of
  // bare enums all over.
  enum {
    // Picked by grepping for the current highest value and adding 1000
    l_service_first = 1001000,
    l_service_unique_id,
    l_service_last
  };
  PerfCounters *_cct_perf = nullptr;
  PerfCounters* _mempool_perf = nullptr;
  std::vector<std::string> _mempool_perf_names, _mempool_perf_descriptions;
  std::string service_unique_id;
  PerfCounters* _service_perf = nullptr;

  /**
   * Enable the performance counters.
   */
  void _enable_perf_counter();

  /**
   * Disable the performance counter.
   */
  void _disable_perf_counter();

  /**
   * Refresh perf counter values.
   */
  void _refresh_perf_values();

  // 允许观察者在特性锁内直接重建名称集合。
  friend class CephContextObs;
};
#ifdef __cplusplus
}
#endif
#endif	// WITH_CRIMSON

#if !defined(WITH_CRIMSON) && defined(__cplusplus)
namespace ceph::common {
// 智能指针取得共享所有权时沿用上下文的原子引用计数。
inline void intrusive_ptr_add_ref(CephContext* cct)
{
  cct->get();
}

// 智能指针释放时通过统一入口执行最后一次销毁。
inline void intrusive_ptr_release(CephContext* cct)
{
  cct->put();
}
}
#endif // !defined(WITH_CRIMSON) && defined(__cplusplus)
#endif
