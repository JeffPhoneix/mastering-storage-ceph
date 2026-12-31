// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_service.h"

#include "services/svc_bi_rados.h"
#include "services/svc_bilog_rados.h"
#include "services/svc_bucket_sobj.h"
#include "services/svc_bucket_sync_sobj.h"
#include "services/svc_cls.h"
#include "services/svc_config_key_rados.h"
#include "services/svc_mdlog.h"
#include "services/svc_notify.h"
#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"
#include "services/svc_quota.h"
#include "services/svc_sync_modules.h"
#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_cache.h"
#include "services/svc_sys_obj_core.h"
#include "services/svc_user_rados.h"

#include "common/errno.h"

#include "account.h"
#include "group.h"
#include "oidc.h"
#include "rgw_bucket.h"
#include "rgw_cr_rados.h"
#include "rgw_datalog.h"
#include "rgw_metadata.h"
#include "rgw_otp.h"
#include "rgw_sal_rados.h"
#include "rgw_user.h"
#include "role.h"
#include "rgw_pubsub.h"
#include "topic.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 构造时沿用成员初值，服务尚未装配。
RGWServices_Def::RGWServices_Def() = default;
// 在成员智能指针释放前补做关闭。
RGWServices_Def::~RGWServices_Def()
{
  shutdown();
}

// 先创建实例并连接相互依赖，再按运行模式启动服务。
int RGWServices_Def::init(CephContext *cct,
			  rgw::sal::RadosStore* driver,
			  bool have_cache,
                          bool raw,
			  bool run_sync,
			  bool background_tasks,
			  optional_yield y,
                          const DoutPrefixProvider *dpp,
                          rgw::sal::ConfigStore* cfgstore,
                          const rgw::SiteConfig* site)
{
  // 普通桶、向量桶与桶同步各有独立实例。
  bucket_sobj = std::make_unique<RGWSI_Bucket_SObj>(cct);
  vector_bucket_sobj = std::make_unique<RGWSI_VectorBucket_SObj>(cct);
  bucket_sync_sobj = std::make_unique<RGWSI_Bucket_Sync_SObj>(cct);
  // 桶索引和索引日志相互引用，先分别创建再连接。
  bi_rados = std::make_unique<RGWSI_BucketIndex_RADOS>(cct);
  bilog_rados = std::make_unique<RGWSI_BILog_RADOS_BackendDispatcher>(cct);
  // 创建对象类和配置键服务，稍后绑定集群句柄。
  cls = std::make_unique<RGWSI_Cls>(cct);
  config_key_rados = std::make_unique<RGWSI_ConfigKey_RADOS>(cct);
  // 数据变更日志直接使用驱动，元数据日志另接收同步开关。
  datalog_rados = std::make_unique<RGWDataChangesLog>(driver);
  mdlog = std::make_unique<RGWSI_MDLog>(cct, run_sync, cfgstore);
  // 只有系统对象使用缓存才需要通知实例。
  if (have_cache) {
    notify = std::make_unique<RGWSI_Notify>(cct);
  }
  // 区域服务借用配置存储与站点配置。
  zone = std::make_unique<RGWSI_Zone>(cct, cfgstore, site);
  zone_utils = std::make_unique<RGWSI_ZoneUtils>(cct);
  // 配额和同步模块随后都依赖区域服务。
  quota = std::make_unique<RGWSI_Quota>(cct);
  sync_modules = std::make_unique<RGWSI_SyncModules>(cct);
  // 分开创建系统对象入口与底层核心实现。
  sysobj = std::make_unique<RGWSI_SysObj>(cct);
  sysobj_core = std::make_unique<RGWSI_SysObj_Core>(cct);
  // 用户后端稍后接入系统对象入口。
  user_rados = std::make_unique<RGWSI_User_RADOS>(cct);
  // 按配置的线程数分配异步处理器。
  async_processor = std::make_unique<RGWAsyncRadosProcessor>(
    cct, cct->_conf->rgw_num_async_rados_threads);

  // 无缓存模式不构造缓存层，后面传给依赖方的指针为空。
  if (have_cache) {
    sysobj_cache = std::make_unique<RGWSI_SysObj_Cache>(dpp, cct);
  }

  // 在元数据日志接入前启动共享工作线程。
  async_processor->start();
  // 索引服务同时接入桶索引日志和数据变更日志。
  bi_rados->init(zone.get(), driver->getRados()->get_rados_handle(),
		 bilog_rados.get(), datalog_rados.get());
  // 日志分派器反向引用索引服务，并借用异步集群接口。
  bilog_rados->init(bi_rados.get(), driver->get_neorados());
  // 普通桶元数据需要系统对象、索引、日志与同步策略。
  bucket_sobj->init(zone.get(), sysobj.get(), sysobj_cache.get(),
                    bi_rados.get(), mdlog.get(),
                    sync_modules.get(), bucket_sync_sobj.get());
  // 向量桶复用同一组底层服务，保留独立桶入口。
  vector_bucket_sobj->init(zone.get(), sysobj.get(), sysobj_cache.get(),
                    bi_rados.get(), mdlog.get(),
                    sync_modules.get(), bucket_sync_sobj.get());
  // 桶同步服务回指普通桶实现，至此双方实例均已存在。
  bucket_sync_sobj->init(zone.get(),
                         sysobj.get(),
                         sysobj_cache.get(),
                         bucket_sobj.get());
  // 对象类操作依赖区域和集群，配置键直接借用集群。
  cls->init(zone.get(), driver->getRados()->get_rados_handle());
  config_key_rados->init(driver->getRados()->get_rados_handle());
  // 元数据日志通过系统对象和异步处理器访问底层存储。
  mdlog->init(driver->getRados()->get_rados_handle(), zone.get(), sysobj.get(),
	      cls.get(), async_processor.get());
  // 仅对实际创建的通知服务注入区域和集群依赖。
  if (notify) {
    notify->init(zone.get(), driver->getRados()->get_rados_handle());
  }
  // 区域服务反向接入同步模块及桶同步策略。
  zone->init(sysobj.get(), driver->getRados()->get_rados_handle(),
	     sync_modules.get(), bucket_sync_sobj.get());
  // 区域工具、配额及同步模块共享同一区域实例。
  zone_utils->init(driver->getRados()->get_rados_handle(), zone.get());
  quota->init(zone.get());
  sync_modules->init(zone.get());
  // 核心实现始终接入存储，缓存是可选的访问路径。
  sysobj_core->core_init(driver->getRados()->get_rados_handle(), zone.get());
  // 开启缓存时将通知服务交给缓存层，再把入口指向缓存。
  if (have_cache) {
    sysobj_cache->init(driver->getRados()->get_rados_handle(), zone.get(), notify.get());
    sysobj->init(driver->getRados()->get_rados_handle(), sysobj_cache.get());
  } else {
    // 关闭缓存时系统对象直接走核心实现。
    sysobj->init(driver->getRados()->get_rados_handle(), sysobj_core.get());
  }
  // 用户服务使用统一入口，并可额外访问缓存。
  user_rados->init(driver->getRados()->get_rados_handle(), zone.get(),
                   mdlog.get(), sysobj.get(), sysobj_cache.get());

  // 从此处起即使某个启动步骤失败，析构也可统一关闭。
  can_shutdown = true;

  int r = 0;

  // 通知服务会先调用 zone->start()，因此启用缓存时原始模式也会尝试启动区域服务。
  if (notify) {
    r = notify->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start notify service (" << cpp_strerror(-r) << dendl;
      return r;
    }
  }

  // 原始模式跳过区域、数据日志、元数据日志及同步模块的显式启动。
  if (!raw) {
    // 必须先取得区域配置才能初始化下方的数据日志。
    r = zone->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start zone service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 将区域、区域参数和后台任务开关一并交给数据变更日志。
    r = datalog_rados->start(dpp, &zone->get_zone(),
			     zone->get_zone_params(),
			     background_tasks);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start datalog_rados service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 元数据日志启动失败时停止向后推进。
    r = mdlog->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start mdlog service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 同步模块在完整模式下启动，其错误直接交给驱动。
    r = sync_modules->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start sync modules service (" << cpp_strerror(-r) << dendl;
      return r;
    }
  }

  // 两种模式都需要对象类服务，启动失败立即返回。
  r = cls->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start cls service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 配置键服务不受缓存或同步开关影响。
  r = config_key_rados->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start config_key service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 区域工具有独立启动步骤，原始模式也会执行。
  r = zone_utils->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start zone_utils service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 配额服务启动失败时不再继续启动系统对象层。
  r = quota->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start quota service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 先启动系统对象核心实现，缓存模式也执行此步。
  r = sysobj_core->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start sysobj_core service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 仅在已构建缓存层时启动它，失败不降级到无缓存路径。
  if (have_cache) {
    r = sysobj_cache->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start sysobj_cache service (" << cpp_strerror(-r) << dendl;
      return r;
    }
  }

  // 底层准备好后启动统一系统对象入口。
  r = sysobj->start(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start sysobj service (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 原始模式不显式启动桶和用户业务服务。
  if (!raw) {
    // 普通桶启动失败时中止本轮初始化。
    r = bucket_sobj->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start bucket service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 向量桶单独检查结果，普通桶成功不能代替它。
    r = vector_bucket_sobj->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start s3vector bucket service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 两种桶服务之后检查桶同步服务。
    r = bucket_sync_sobj->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start bucket_sync service (" << cpp_strerror(-r) << dendl;
      return r;
    }

    // 用户后端是此处最后一个显式启动的业务服务。
    r = user_rados->start(y, dpp);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to start user_rados service (" << cpp_strerror(-r) << dendl;
      return r;
    }
  }

  /* cache or core services will be started by sysobj */

  return  0;
}

// 显式关闭和析构共用此序列，调用方负责串行调用。
void RGWServices_Def::shutdown()
{
  // 依赖尚未装配完时不能对空成员执行关闭。
  if (!can_shutdown) {
    return;
  }

  // 已完成的关闭不再重复，标志本身不提供互斥。
  if (has_shutdown) {
    return;
  }

  // 直接释放数据日志，外部借用指针从此失效。
  datalog_rados.reset();
  // 停止用户后端和同步模块，再处理可选通知。
  user_rados->shutdown();
  sync_modules->shutdown();
  // 关闭缓存时没有对应通知实例。
  if (notify) {
    notify->shutdown();
  }
  // 先停元数据日志，再停配置键及对象类服务。
  mdlog->shutdown();
  config_key_rados->shutdown();
  cls->shutdown();
  // 日志分派器先于它引用的索引服务关闭。
  bilog_rados->shutdown();
  bi_rados->shutdown();
  // 桶同步和两类桶后端都在系统对象层之前关闭。
  bucket_sync_sobj->shutdown();
  bucket_sobj->shutdown();
  vector_bucket_sobj->shutdown();

  // 停止系统对象入口与核心实现。
  sysobj->shutdown();
  sysobj_core->shutdown();
  // 仅在分配过缓存层时调用其关闭钩子。
  if (sysobj_cache) {
    sysobj_cache->shutdown();
  }
  // 先停止依赖区域的配额和工具服务，再关闭区域本身。
  quota->shutdown();
  zone_utils->shutdown();
  zone->shutdown();
  // 最后停止供各服务共用的异步处理器。
  async_processor->stop();

  // 整个序列结束后才标记关闭完成。
  has_shutdown = true;
}

// 将驱动传入的运行模式交给内部集合，成功后发布借用指针。
int RGWServices::do_init(CephContext *_cct, rgw::sal::RadosStore* driver, bool have_cache, bool raw, bool run_sync, bool background_tasks, optional_yield y, const DoutPrefixProvider *dpp, const rgw::SiteConfig& _site, rgw::sal::ConfigStore* cfgstore)
{
  // 站点配置按地址保存，不在此复制。
  cct = _cct;
  site = &_site;

  // 内部初始化出错时直接返回，不发布半初始化的服务。
  int r = _svc.init(cct, driver, have_cache, raw, run_sync, background_tasks, y, dpp, cfgstore, site);
  if (r < 0) {
    return r;
  }

  // 索引的通用入口和具体入口共用同一实例，日志另有分派器。
  bi_rados = _svc.bi_rados.get();
  bi = bi_rados;
  bilog_rados = _svc.bilog_rados.get();
  // 普通桶与向量桶分别绑定到自己的系统对象实现。
  bucket_sobj = _svc.bucket_sobj.get();
  bucket = bucket_sobj;
  vector_bucket_sobj = _svc.vector_bucket_sobj.get();
  vector_bucket = vector_bucket_sobj;
  // 桶同步的两个入口也只借用一个实例。
  bucket_sync_sobj = _svc.bucket_sync_sobj.get();
  bucket_sync = bucket_sync_sobj;
  // 发布对象类和配置键服务，配置键保留两种接口。
  cls = _svc.cls.get();
  config_key_rados = _svc.config_key_rados.get();
  config_key = config_key_rados;
  // 数据变更与元数据变更分别由两套日志维护。
  datalog_rados = _svc.datalog_rados.get();
  mdlog = _svc.mdlog.get();
  // 向驱动暴露区域配置及其配套服务。
  zone = _svc.zone.get();
  zone_utils = _svc.zone_utils.get();
  quota = _svc.quota.get();
  sync_modules = _svc.sync_modules.get();
  // 缓存可为空，系统对象入口已在内部选好后端。
  sysobj = _svc.sysobj.get();
  cache = _svc.sysobj_cache.get();
  core = _svc.sysobj_core.get();
  // 用户服务和异步处理器的所有权仍在内部集合。
  user = _svc.user_rados.get();
  async_processor = _svc.async_processor.get();

  return 0;
}

// 基类析构不替代服务集合的显式关闭序列。
RGWServiceInstance::~RGWServiceInstance() {}

// 用启动状态截断服务依赖环，只有第一次进入才执行钩子。
int RGWServiceInstance::start(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 正在启动和已经启动都返回零，重入者不会等待外层完成。
  if (start_state != StateInit) {
    return 0;
  }

  // 在调用派生类前置位，避免互相启动时无限递归。
  start_state = StateStarting;; /* setting started prior to do_start() on purpose so that circular
                                   references can call start() on each other */

  // 允许实现通过调用方的协程上下文启动依赖。
  int r = do_start(y, dpp);
  // 失败不回退到初态，再次调用也不会重试该钩子。
  if (r < 0) {
    return r;
  }

  // 只有钩子成功后，查询接口才报告已启动。
  start_state = StateStarted;

  return 0;
}

// 控制器集合先空构造，由初始化函数连接各服务。
RGWCtlDef::RGWCtlDef() {}
// 成员的独占指针负责销毁控制器。
RGWCtlDef::~RGWCtlDef() {}
// 元数据组件在取得服务后才具体分配。
RGWCtlDef::_meta::_meta() {}
// 元数据处理器由内部集合自动释放。
RGWCtlDef::_meta::~_meta() {}


// 创建控制器与元数据处理器，注册留给外层执行。
int RGWCtlDef::init(RGWServices& svc, rgw::sal::Driver* driver,
                    librados::Rados& rados, const DoutPrefixProvider *dpp)
{
  // 所有类别共用一个元数据管理器。
  meta.mgr.reset(new RGWMetadataManager());

  // 用户处理器直接适配用户服务。
  meta.user = create_user_metadata_handler(svc.user);

  // 普通桶控制器分别接入账户与用户的普通桶列表定位函数。
  bucket.reset(new RGWBucketCtl(svc.zone,
                                svc.bucket,
                                svc.bucket_sync,
                                svc.bi, svc.user,
                                svc.datalog_rados,
                                rgwrados::account::get_buckets_obj,
                                &RGWSI_User::get_buckets_obj));
  // 向量桶改用专用服务和列表定位函数，共享索引及数据日志。
  vector_bucket.reset(new RGWBucketCtl(svc.zone,
                                svc.vector_bucket,
                                svc.bucket_sync,
                                svc.bi, svc.user,
                                svc.datalog_rados,
                                rgwrados::account::get_vector_buckets_obj,
                                &RGWSI_User::get_vector_buckets_obj));

  // 先询问当前同步模块是否接管桶元数据处理。
  auto sync_module = svc.sync_modules->get_sync_module();
  // 存在模块时三类桶处理器均由该模块分配。
  if (sync_module) {
    meta.bucket = sync_module->alloc_bucket_meta_handler(rados, svc.bucket, bucket.get());
    // 实例处理器还需要索引和数据变更日志。
    meta.bucket_instance = sync_module->alloc_bucket_instance_meta_handler(
        driver, svc.zone, svc.bucket, svc.bi, svc.datalog_rados);
    // 向量桶处理器绑定专用控制器。
    meta.vector_bucket = sync_module->alloc_vector_bucket_meta_handler(rados, svc.vector_bucket, vector_bucket.get());
  } else {
    // 缺少同步模块时使用本地默认工厂。
    meta.bucket = create_bucket_metadata_handler(rados, svc.bucket, bucket.get());
    // 默认实例处理器同样接入索引及数据日志。
    meta.bucket_instance = create_bucket_instance_metadata_handler(
        driver, svc.zone, svc.bucket, svc.bi, svc.datalog_rados);
    // 默认向量桶处理器仍与普通桶隔离。
    meta.vector_bucket = create_vector_bucket_metadata_handler(rados, svc.vector_bucket, vector_bucket.get());
  }

  // 一次性口令处理器还需对象类服务。
  meta.otp = rgwrados::otp::create_metadata_handler(
      *svc.sysobj, *svc.cls, *svc.mdlog, svc.zone->get_zone_params());
  // 角色元数据由集群、系统对象和元数据日志共同支撑。
  meta.role = rgwrados::role::create_metadata_handler(
      rados, *svc.sysobj, *svc.mdlog, svc.zone->get_zone_params());
  // 身份提供方使用独立的元数据处理器。
  meta.oidc = rgwrados::oidc::create_metadata_handler(
      rados, *svc.sysobj, *svc.mdlog, svc.zone->get_zone_params());
  // 账户处理器通过区域参数定位系统对象。
  meta.account = rgwrados::account::create_metadata_handler(
      *svc.sysobj, svc.zone->get_zone_params());
  // 用户组处理器还接收集群句柄。
  meta.group = rgwrados::group::create_metadata_handler(
      *svc.sysobj, rados, svc.zone->get_zone_params());

  // 先建立用户控制器，再处理它与桶控制器的相互引用。
  user = std::make_unique<RGWUserCtl>(svc.zone, svc.user);

  // 即使未启用系统对象缓存也创建主题缓存，此时 init 收到空指针就跳过注册。
  meta.topic_cache = std::make_unique<RGWChainedCacheImpl<rgwrados::topic::cache_entry>>();
  meta.topic_cache->init(svc.cache);

  // 主题处理器与外层访问者共同使用这份缓存。
  meta.topic = rgwrados::topic::create_metadata_handler(
      *svc.sysobj, svc.cache, *svc.mdlog, rados,
      svc.zone->get_zone_params(), *meta.topic_cache);

  // 用户控制器回指普通桶，两种桶控制器都接入用户与数据日志。
  user->init(bucket.get());
  bucket->init(user.get(), svc.datalog_rados, dpp);
  vector_bucket->init(user.get(), svc.datalog_rados, dpp);

  return 0;
}

// 先发布内部组件的别名，再逐项注册元数据类别。
int RGWCtl::init(RGWServices *_svc, rgw::sal::Driver* driver,
                 librados::Rados& rados, const DoutPrefixProvider *dpp)
{
  // 控制器沿用服务集合及其进程上下文。
  svc = _svc;
  cct = svc->cct;

  // 内部构造失败时不对外发布控制器。
  int r = _ctl.init(*svc, driver, rados, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start init ctls (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 管理器和处理器均由内部集合持有，此处只取地址。
  meta.mgr = _ctl.meta.mgr.get();
  meta.user = _ctl.meta.user.get();
  // 普通桶入口、桶实例和向量桶分别对应三类处理器。
  meta.bucket = _ctl.meta.bucket.get();
  meta.bucket_instance = _ctl.meta.bucket_instance.get();
  meta.vector_bucket = _ctl.meta.vector_bucket.get();
  // 主题处理器及其缓存一并对外提供。
  meta.otp = _ctl.meta.otp.get();
  meta.role = _ctl.meta.role.get();
  meta.topic = _ctl.meta.topic.get();
  meta.topic_cache = _ctl.meta.topic_cache.get();

  // 业务调用通过这些别名进入已连接的控制器。
  user = _ctl.user.get();
  bucket = _ctl.bucket.get();
  vector_bucket = _ctl.vector_bucket.get();

  // 从用户类别开始依次注册，任一步失败即返回，此处不撤销前项。
  r = meta.user->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.user ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 注册普通桶入口，失败时不继续注册实例。
  r = meta.bucket->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.bucket ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 桶实例属于独立元数据类别，需单独检查注册结果。
  r = meta.bucket_instance->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.bucket_instance ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 向量桶注册失败同样中止初始化。
  r = meta.vector_bucket->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.vector_bucket ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 注册一次性口令类别以便管理器分派。
  r = meta.otp->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init otp ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 角色注册成功后才继续身份提供方注册。
  r = meta.role->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.role ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 身份提供方没有外层别名，通过内部持有者注册。
  r = _ctl.meta.oidc->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.oidc ctl ("
                  << cpp_strerror(-r) << ")" << dendl;
    return r;
  }

  // 账户处理器也从内部集合直接挂接。
  r = _ctl.meta.account->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.account ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }

  // 将已连接缓存的主题处理器加入管理器。
  r = meta.topic->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init topic ctl ("
                  << cpp_strerror(-r) << dendl;
    return r;
  }

  // 最后检查用户组注册结果，全部通过才返回成功。
  r = _ctl.meta.group->attach(meta.mgr);
  if (r < 0) {
    ldout(cct, 0) << "ERROR: failed to start init meta.group ctl (" << cpp_strerror(-r) << dendl;
    return r;
  }
  return 0;
}

