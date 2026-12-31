// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_realm_reloader.h"

#include "rgw_auth_registry.h"
#include "rgw_bucket.h"
#include "rgw_log.h"
#include "rgw_rest.h"
#include "driver/rados/rgw_user.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_sal_rados.h"
#endif

#include "services/svc_zone.h"

#include "common/errno.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw realm reloader: ")


// safe callbacks from SafeTimer are unnecessary. reload() can take a long
// time, so we don't want to hold the mutex and block handle_notify() for the
// duration
// 让定时器在执行回调前释放互斥锁，重载途中才能再次加锁检查排队事件。
static constexpr bool USE_SAFE_TIMER_CALLBACKS = false;


// 绑定网关共享环境，初始没有待处理的重载事件。
RGWRealmReloader::RGWRealmReloader(RGWProcessEnv& env,
                                   const rgw::auth::ImplicitTenants& implicit_tenants,
                                   std::map<std::string, std::string>& service_map_meta,
                                   Pauser* frontends,
				   boost::asio::io_context& io_context)
  : env(env),
    implicit_tenants(implicit_tenants),
    service_map_meta(service_map_meta),
    frontends(frontends),
    io_context(io_context),
    timer(env.driver->ctx(), mutex, USE_SAFE_TIMER_CALLBACKS),
    mutex(ceph::make_mutex("RGWRealmReloader")),
    reload_scheduled(nullptr)
{
  // 成员构造完成后启动定时器线程，等待通知投递任务。
  timer.init();
}

// 主程序先撤销监听，再销毁重载器，最后释放回调借用的暂停器。
RGWRealmReloader::~RGWRealmReloader()
{
  // 按定时器约定持锁关闭，避免同时修改待执行队列。
  std::lock_guard lock{mutex};
  // 取消未执行事件并临时解锁等待线程退出，正在执行的重载须自行返回。
  timer.shutdown();
}

// 定时器持有一次性上下文，到期时由它发起重载。
class RGWRealmReloader::C_Reload : public Context {
  // 只借用重载器，析构时由定时器关闭流程等待回调结束。
  RGWRealmReloader* reloader;
 public:
  // 排队时保存目标实例，不复制进程环境。
  explicit C_Reload(RGWRealmReloader* reloader) : reloader(reloader) {}
  // 到期只作为启动信号，配置内容由重载器重新读取。
  void finish(int r) override { reloader->reload(); }
};

// 在通知线程合并重载请求，不消费下一条事件的字节。
void RGWRealmReloader::handle_notify(RGWRealmNotify type,
                                     bufferlist::const_iterator& p)
{
  // 此检查在取锁前，看到空驱动便直接丢弃通知，也不会唤醒下方的失败等待。
  if (!env.driver) {
    /* we're in the middle of reload */
    return;
  }

  // 在原驱动仍可见时取得日志上下文。
  CephContext *const cct = env.driver->ctx();

  // 把检查、登记和投递放在同一临界区，避免两个通知各排一次重载。
  std::lock_guard lock{mutex};
  // 已有回调负责重读配置时直接返回，不为每次通知保留快照。
  if (reload_scheduled) {
    ldout(cct, 4) << "Notification on realm, reconfiguration "
        "already scheduled" << dendl;
    return;
  }

  // 先公布待处理回调，使等待方重新取锁时能检查到它。
  reload_scheduled = new C_Reload(this);
  // 若上一轮因配置不可用而睡眠，通知它接手这次更新。
  cond.notify_one(); // wake reload() if it blocked on a bad configuration

  // schedule reload() without delay
  // 零延迟只表示立即具备执行资格，耗时操作留给定时器线程。
  timer.add_event_after(0, reload_scheduled);

  ldout(cct, 4) << "Notification on realm, reconfiguration scheduled" << dendl;
}

// 暂停使用旧驱动的组件，在同一回调中重读配置并安装新驱动。
void RGWRealmReloader::reload()
{
  // 先保留进程上下文，关闭旧驱动后仍需用它初始化替代实例。
  CephContext *const cct = env.driver->ctx();
  const DoutPrefix dp(cct, dout_subsys, "rgw realm reloader: ");
  ldpp_dout(&dp, 1) << "Pausing frontends for realm update..." << dendl;

  // 组合暂停器依次暂停前端和推送器等参与者，之后才拆除旧驱动。
  frontends->pause();

  ldpp_dout(&dp, 1) << "Frontends paused" << dendl;

  // TODO: make RGWRados responsible for rgw_log_usage lifetime
  // 先结束依赖旧驱动的用量日志服务，重建成功后再绑定新驱动。
  rgw_log_usage_finalize();

  // 先请求旧驱动停机，再由存储管理器结束并释放实例。
  env.driver->shutdown();
  // destroy the existing driver
  // 关闭流程会调用最终清理并删除对象，不能再通过原指针取配置。
  DriverManager::close_storage(env.driver);
  // 空值表示暂时没有可用驱动，也是下方重建循环的进入条件。
  env.driver = nullptr;

  ldpp_dout(&dp, 1) << "driver closed" << dendl;
  {
    // allow a new notify to reschedule us. it's important that we do this
    // before we start loading the new realm, or we could miss some updates
    // 与通知投递共用锁，只在临界区内清除本轮调度标记。
    std::lock_guard lock{mutex};
    // 清空标记并不绕过通知入口对空驱动的检查。
    reload_scheduled = nullptr;
  }


  // 若创建失败或候选驱动被更新事件淘汰，保持前端暂停并重新检查。
  while (!env.driver) {
    // reload the new configuration from ConfigStore
    // 直接从配置存储加载站点，不依赖推送器收到的周期快照。
    int r = env.site->load(&dp, null_yield, env.cfgstore);
    // 只有加载成功才尝试创建驱动，否则沿用空指针进入失败分支。
    if (r == 0) {
      ldpp_dout(&dp, 1) << "Creating new driver" << dendl;

      // recreate and initialize a new driver
      // 按网关服务模式取得驱动配置，重建时显式关闭过滤层。
      DriverManager::Config cfg = DriverManager::get_config(false, g_ceph_context);
      cfg.filter_name = "none";
      // 用新站点和原异步上下文创建驱动，返回空指针表示初始化未成功。
      env.driver = DriverManager::get_storage(&dp, cct, cfg, io_context,
	  *env.site,
          // 按各自开关恢复回收、生命周期、还原和配额后台线程。
          cct->_conf->rgw_enable_gc_threads,
          cct->_conf->rgw_enable_lc_threads,
	  cct->_conf->rgw_enable_restore_threads,
          cct->_conf->rgw_enable_quota_threads,
          // 同步与动态分片也各有开关，此处只传递启动选项。
          cct->_conf->rgw_run_sync_thread,
          cct->_conf.get_val<bool>("rgw_dynamic_resharding"),
          // 按接口参数顺序启用通知线程、桶日志线程和后台任务。
          true,
          true, // run notification thread
          true, // run bucket logging thread
          // 沿用配置存储和缓存开关，在定时器线程使用非协程调用方式。
          null_yield, env.cfgstore,
          cct->_conf->rgw_cache_enabled);
    }

    // 暂存被更新事件淘汰的候选驱动，推迟到释放调度锁后关闭。
    rgw::sal::Driver* store_cleanup = nullptr;
    {
      // 持锁复查重建期间是否又有事件，条件等待可暂时释放这把锁。
      std::unique_lock lock{mutex};

      // failure to recreate RGWRados is not a recoverable error, but we
      // don't want to assert or abort the entire cluster.  instead, just
      // sleep until we get another notification, and retry until we get
      // a working configuration
      // 站点加载或驱动创建失败都进入等待，旧驱动已释放，前端无法回退。
      if (env.driver == nullptr) {
        ldpp_dout(&dp, -1) << "Failed to reload realm after a period "
            "configuration update. Waiting for a new update." << dendl;

        // sleep until another event is scheduled
	// 等待会解锁并在唤醒后持锁复查，若后续通知均看到空驱动，此处可能一直等待。
	cond.wait(lock, [this] { return reload_scheduled; });
        ldpp_dout(&dp, 1) << "Woke up with a new configuration, retrying "
            "realm reload." << dendl;
      }

      // 即使刚创建成功，只要已有后续事件就由当前循环接手。
      if (reload_scheduled) {
        // cancel the event; we'll handle it now
        // 取消定时器队列里的后续回调，避免当前循环处理后再执行一遍。
        timer.cancel_event(reload_scheduled);
        // 取消后不再保留回调指针，允许下一次调度。
        reload_scheduled = nullptr;

        // if we successfully created a driver, clean it up outside of the lock,
        // then continue to loop and recreate another
        // 把候选移交给锁外清理，同时让环境重新变空以触发下一轮加载。
        std::swap(env.driver, store_cleanup);
      }
    }

    // 只有已创建却被淘汰的驱动才需要释放。
    if (store_cleanup) {
      ldpp_dout(&dp, 4) << "Got another notification, restarting realm "
          "reload." << dendl;

      // 在锁外结束并删除候选实例，关闭期间不占用定时器锁。
      DriverManager::close_storage(store_cleanup);
    }
  }

  // 用保留下来的网关元数据为最终选中的驱动重新注册服务。
  int r = env.driver->register_to_service_map(&dp, "rgw", service_map_meta);
  // 登记失败仅记录错误，仍继续初始化并恢复服务。
  if (r < 0) {
    ldpp_dout(&dp, -1) << "ERROR: failed to register to service map: " << cpp_strerror(-r) << dendl;

    /* ignore error */
  }

  ldpp_dout(&dp, 1) << "Finishing initialization of new driver" << dendl;
  // finish initializing the new driver
  ldpp_dout(&dp, 1) << " - REST subsystem init" << dendl;
  // 按新区域组刷新前端解析请求所用的 REST 配置。
  rgw_rest_init(cct, env.driver->get_zone()->get_zonegroup());
  ldpp_dout(&dp, 1) << " - usage subsystem init" << dendl;
  // 恢复用量日志服务，使后续记录使用新驱动。
  rgw_log_usage_init(cct, env.driver);

  /* Initialize the registry of auth strategies which will coordinate
   * the dynamic reconfiguration. */
  // 保留隐式租户规则，用新驱动重建认证策略集合。
  env.auth_registry = rgw::auth::StrategyRegistry::create(
      cct, implicit_tenants, env.driver);
  // 仅在原先启用脚本管理器时重建，沿用原有依赖包路径。
  if (env.lua.manager.get()) {
    // 先从旧管理器取路径再替换实例，使用 RADOS 时还会重建监听并重新关联已有的脚本后台任务。
    env.lua.manager = env.driver->get_lua_manager(
        env.lua.manager->luarocks_path());
#ifdef WITH_RADOSGW_RADOS
    if (env.driver->get_name() == "rados") {
      static_cast<rgw::sal::RadosLuaManager*>(env.lua.manager.get())->watch_reload(&dp);
      if (env.lua.background) {
        env.lua.background->set_manager(env.lua.manager.get());
        env.lua.manager.get()->set_lua_background(env.lua.background);
      }
    }
#endif
  }

  ldpp_dout(&dp, 1) << "Resuming frontends with new realm configuration." << dendl;

  // 驱动及依赖组件更新完毕后恢复参与者，推送器此时才会重放排队周期。
  frontends->resume(env.driver);
}
