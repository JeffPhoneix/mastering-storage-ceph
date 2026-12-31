// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <vector>
#include <memory>

#include "common/async/yield_context.h"

#include "rgw_common.h"

namespace rgw {
  class SiteConfig;
  namespace sal {
    class RadosStore;
  }
}

struct RGWServices_Def;

namespace rgwrados::topic { struct cache_entry; }

// 单个服务通过启动状态避免循环依赖反复进入初始化。
class RGWServiceInstance
{
  // 服务集合负责调用受保护的关闭钩子。
  friend struct RGWServices_Def;

protected:
  // 借用进程上下文读取配置并记录日志。
  CephContext *cct;

  // 状态用于识别递归启动，没有为并发调用加锁。
  enum StartState {
    // 只有初态允许进入实际启动钩子。
    StateInit = 0,
    // 执行钩子前先置位，钩子失败也停在此态。
    StateStarting = 1,
    // 钩子成功返回后才对外报告已启动。
    StateStarted = 2,
  } start_state{StateInit};

  // 无额外资源的服务沿用空关闭钩子。
  virtual void shutdown() {}
  // 派生服务可在此启动依赖并返回负错误码。
  virtual int do_start(optional_yield, const DoutPrefixProvider *dpp) {
    return 0;
  }
public:
  // 创建实例时只记录上下文，不触发服务启动。
  RGWServiceInstance(CephContext *_cct) : cct(_cct) {}
  // 允许通过服务基类释放具体实例。
  virtual ~RGWServiceInstance();

  // 已进入启动流程就直接返回零，包括依赖环中的重入。
  int start(optional_yield y, const DoutPrefixProvider *dpp);
  // 查询实际启动是否成功，不能只看重复调用的返回码。
  bool is_started() {
    return (start_state == StateStarted);
  }

  // 返回借用的进程上下文。
  CephContext *ctx() {
    return cct;
  }
};

class RGWSI_Bucket;
class RGWSI_Bucket_SObj;
class RGWSI_VectorBucket_SObj;
class RGWSI_Bucket_Sync;
class RGWSI_Bucket_Sync_SObj;
class RGWSI_BucketIndex;
class RGWSI_BucketIndex_RADOS;
class RGWSI_BILog_RADOS;
class RGWSI_Cls;
class RGWSI_ConfigKey;
class RGWSI_ConfigKey_RADOS;
class RGWSI_MDLog;
class RGWSI_Notify;
class RGWSI_OTP;
class RGWSI_Zone;
class RGWSI_ZoneUtils;
class RGWSI_Quota;
class RGWSI_SyncModules;
class RGWSI_SysObj;
class RGWSI_SysObj_Core;
class RGWSI_SysObj_Cache;
class RGWSI_User;
class RGWSI_User_RADOS;
class RGWDataChangesLog;
class RGWAsyncRadosProcessor;

// 集中拥有各服务实例，先建立依赖再按模式启动。
struct RGWServices_Def
{
  // 必需服务及其依赖装配完成后才允许统一关闭。
  bool can_shutdown{false};
  // 避免显式关闭后析构再次执行相同序列。
  bool has_shutdown{false};

  // 以系统对象保存普通桶元数据。
  std::unique_ptr<RGWSI_Bucket_SObj> bucket_sobj;
  // 向量桶使用独立的元数据实现。
  std::unique_ptr<RGWSI_VectorBucket_SObj> vector_bucket_sobj;
  // 为桶提供同步策略相关的系统对象访问。
  std::unique_ptr<RGWSI_Bucket_Sync_SObj> bucket_sync_sobj;
  // 桶索引服务负责定位和操作索引分片。
  std::unique_ptr<RGWSI_BucketIndex_RADOS> bi_rados;
  // 分派桶索引日志到对应后端。
  std::unique_ptr<RGWSI_BILog_RADOS> bilog_rados;
  // 为依赖对象类操作的服务提供访问入口。
  std::unique_ptr<RGWSI_Cls> cls;
  // 管理通过集群访问的配置键。
  std::unique_ptr<RGWSI_ConfigKey_RADOS> config_key_rados;
  // 元数据变更日志使用独立的同步配置。
  std::unique_ptr<RGWSI_MDLog> mdlog;
  // 仅启用缓存时创建失效通知服务。
  std::unique_ptr<RGWSI_Notify> notify;
  // 持有区域服务，供写入路径查询放置策略。
  std::unique_ptr<RGWSI_Zone> zone;
  // 封装需要区域信息和集群句柄的辅助操作。
  std::unique_ptr<RGWSI_ZoneUtils> zone_utils;
  // 在区域配置下提供配额服务。
  std::unique_ptr<RGWSI_Quota> quota;
  // 管理当前区域使用的同步模块。
  std::unique_ptr<RGWSI_SyncModules> sync_modules;
  // 统一的系统对象入口按配置选择缓存或核心实现。
  std::unique_ptr<RGWSI_SysObj> sysobj;
  // 无缓存时由核心实现直接访问存储。
  std::unique_ptr<RGWSI_SysObj_Core> sysobj_core;
  // 可选缓存层依赖通知服务。
  std::unique_ptr<RGWSI_SysObj_Cache> sysobj_cache;
  // 用户元数据后端复用系统对象与元数据日志。
  std::unique_ptr<RGWSI_User_RADOS> user_rados;
  // 数据变更日志在关闭时直接释放。
  std::unique_ptr<RGWDataChangesLog> datalog_rados;
  // 异步工作线程由服务集合统一启停。
  std::unique_ptr<RGWAsyncRadosProcessor> async_processor;

  // 构造空的所有权容器，实际实例由初始化创建。
  RGWServices_Def();
  // 释放各成员之前执行统一关闭。
  ~RGWServices_Def();

  // 原始存储模式跳过部分业务服务，缓存与后台任务由独立参数控制。
  int init(CephContext *cct, rgw::sal::RadosStore* store, bool have_cache,
	   bool raw_storage, bool run_sync, bool background_tasks,
	   optional_yield y, const DoutPrefixProvider *dpp, rgw::sal::ConfigStore* cfgstore, const rgw::SiteConfig* site);
  // 按依赖次序停止已装配的服务，可在析构前显式调用。
  void shutdown();
};

namespace rgw { class SiteConfig; }

// 向驱动提供服务指针，实例寿命由内部集合管理。
struct RGWServices
{
  // 唯一持有下列服务实现，外部别名不转移所有权。
  RGWServices_Def _svc;

  // 保存初始化时传入的进程上下文。
  CephContext *cct;
  // 借用站点配置，调用方需保证引用有效。
  const rgw::SiteConfig* site{nullptr};

  // 面向普通桶的通用服务入口。
  RGWSI_Bucket *bucket{nullptr};
  // 向量桶的通用入口指向另一套实现。
  RGWSI_Bucket *vector_bucket{nullptr};
  // 普通桶系统对象实现与通用入口共享实例。
  RGWSI_Bucket_SObj *bucket_sobj{nullptr};
  // 供需要具体向量桶实现的调用者访问。
  RGWSI_VectorBucket_SObj *vector_bucket_sobj{nullptr};
  // 访问桶同步策略的通用接口。
  RGWSI_Bucket_Sync *bucket_sync{nullptr};
  // 指向同一桶同步服务的具体实现。
  RGWSI_Bucket_Sync_SObj *bucket_sync_sobj{nullptr};
  // 供桶控制器按接口使用索引服务。
  RGWSI_BucketIndex *bi{nullptr};
  // 需要底层分片能力时使用具体索引实现。
  RGWSI_BucketIndex_RADOS *bi_rados{nullptr};
  // 访问桶索引变更日志的后端分派器。
  RGWSI_BILog_RADOS *bilog_rados{nullptr};
  // 提供对象类调用所需的服务。
  RGWSI_Cls *cls{nullptr};
  // 配置键的集群后端实例。
  RGWSI_ConfigKey_RADOS *config_key_rados{nullptr};
  // 配置键通用接口借用上述后端。
  RGWSI_ConfigKey *config_key{nullptr};
  // 服务关闭会释放数据日志，之后不能沿用该指针。
  RGWDataChangesLog *datalog_rados{nullptr};
  // 供元数据处理器登记变更。
  RGWSI_MDLog *mdlog{nullptr};
  // 写入处理器由此取得区域放置参数。
  RGWSI_Zone *zone{nullptr};
  // 提供区域辅助查询。
  RGWSI_ZoneUtils *zone_utils{nullptr};
  // 配额检查所用的服务实例。
  RGWSI_Quota *quota{nullptr};
  // 供控制器选择同步模块的元数据处理器。
  RGWSI_SyncModules *sync_modules{nullptr};
  // 提供统一的系统对象读写入口。
  RGWSI_SysObj *sysobj{nullptr};
  // 禁用缓存时保持为空。
  RGWSI_SysObj_Cache *cache{nullptr};
  // 无论是否启用缓存都装配核心实现。
  RGWSI_SysObj_Core *core{nullptr};
  // 向用户控制器提供用户存储接口。
  RGWSI_User *user{nullptr};
  // 初始化成功后才绑定异步工作线程入口。
  RGWAsyncRadosProcessor* async_processor;

  // 初始化内部集合成功后再发布服务别名。
  int do_init(CephContext *cct, rgw::sal::RadosStore* store, bool have_cache,
	      bool raw_storage, bool run_sync, bool background_tasks, optional_yield y,
	      const DoutPrefixProvider *dpp, const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore);

  // 完整模式保留调用者指定的同步和后台任务开关。
  int init(CephContext *cct, rgw::sal::RadosStore* store, bool have_cache,
	   bool run_sync, bool background_tasks, optional_yield y, const DoutPrefixProvider *dpp,
	   const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore) {
    return do_init(cct, store, have_cache, false, run_sync, background_tasks, y, dpp, site, cfgstore);
  }

  // 原始存储模式同时关闭同步与后台任务参数。
  int init_raw(CephContext *cct, rgw::sal::RadosStore* store,
	       bool have_cache, optional_yield y,
	       const DoutPrefixProvider *dpp,
	       const rgw::SiteConfig& site, rgw::sal::ConfigStore* cfgstore) {
    return do_init(cct, store, have_cache, true, false, false, y, dpp, site, cfgstore);
  }
  // 关闭服务不重置外层借用指针。
  void shutdown() {
    _svc.shutdown();
  }
};

class RGWMetadataManager;
class RGWMetadataHandler;
class RGWUserCtl;
class RGWBucketCtl;

template <class T>
class RGWChainedCacheImpl;

// 拥有控制器、元数据分派器及各类处理器。
struct RGWCtlDef {
  // 将元数据处理器与依赖的主题缓存集中管理。
  struct _meta {
    // 按元数据类别分派已注册的处理器。
    std::unique_ptr<RGWMetadataManager> mgr;
    // 处理普通桶入口元数据。
    std::unique_ptr<RGWMetadataHandler> bucket;
    // 单独处理具体桶实例的元数据。
    std::unique_ptr<RGWMetadataHandler> bucket_instance;
    // 为向量桶维护独立处理器。
    std::unique_ptr<RGWMetadataHandler> vector_bucket;
    // 用户元数据处理器依赖用户服务。
    std::unique_ptr<RGWMetadataHandler> user;
    // 一次性口令元数据需要对象类服务。
    std::unique_ptr<RGWMetadataHandler> otp;
    // 角色处理器使用系统对象与元数据日志。
    std::unique_ptr<RGWMetadataHandler> role;
    // 身份提供方处理器由内部集合直接注册。
    std::unique_ptr<RGWMetadataHandler> oidc;
    // 主题元数据与主题缓存共同使用。
    std::unique_ptr<RGWMetadataHandler> topic;
    // 账户处理器通过系统对象访问区域数据。
    std::unique_ptr<RGWMetadataHandler> account;
    // 用户组处理器还需要集群句柄。
    std::unique_ptr<RGWMetadataHandler> group;

    // 主题派生缓存跟随底层缓存失效。
    std::unique_ptr<RGWChainedCacheImpl<rgwrados::topic::cache_entry>> topic_cache;

    // 构造时尚未分配各类处理器。
    _meta();
    // 由成员智能指针释放处理器与缓存。
    ~_meta();
  } meta;

  // 持有连接普通桶控制器的用户控制器。
  std::unique_ptr<RGWUserCtl> user;
  // 普通桶控制器使用普通桶列表定位函数。
  std::unique_ptr<RGWBucketCtl> bucket;
  // 向量桶控制器使用专门的列表定位函数。
  std::unique_ptr<RGWBucketCtl> vector_bucket;

  // 先构造空控制器集合，延后注入服务。
  RGWCtlDef();
  // 控制器实例随内部集合释放。
  ~RGWCtlDef();

  // 利用已经装配的服务构建控制器和处理器。
  int init(RGWServices& svc, rgw::sal::Driver* driver,
           librados::Rados& rados, const DoutPrefixProvider *dpp);
};

// 发布控制器借用指针并将元数据处理器注册到管理器。
struct RGWCtl {
  // 复用服务集合的进程上下文。
  CephContext *cct{nullptr};
  // 借用底层服务，控制器使用期间需保持有效。
  RGWServices *svc{nullptr};

  // 持有外层指针指向的具体控制器和处理器。
  RGWCtlDef _ctl;

  // 仅暴露需要直接访问的元数据组件。
  struct _meta {
    // 各类别处理器共用的注册目标。
    RGWMetadataManager *mgr{nullptr};

    // 普通桶入口处理器别名。
    RGWMetadataHandler *bucket{nullptr};
    // 桶实例处理器单独注册。
    RGWMetadataHandler *bucket_instance{nullptr};
    // 向量桶处理器与普通桶入口分开。
    RGWMetadataHandler *vector_bucket{nullptr};
    // 用户元数据注册入口。
    RGWMetadataHandler *user{nullptr};
    // 一次性口令处理器的借用指针。
    RGWMetadataHandler *otp{nullptr};
    // 角色元数据处理器入口。
    RGWMetadataHandler *role{nullptr};
    // 主题元数据处理器入口。
    RGWMetadataHandler* topic{nullptr};

    // 与主题处理器共享的派生缓存。
    RGWChainedCacheImpl<rgwrados::topic::cache_entry>* topic_cache{nullptr};
  } meta;

  // 用户控制操作入口。
  RGWUserCtl *user{nullptr};
  // 普通桶控制操作入口。
  RGWBucketCtl *bucket{nullptr};
  // 向量桶操作需走专用控制器。
  RGWBucketCtl *vector_bucket{nullptr};

  // 首个注册错误即中止，调用方必须检查返回值。
  int init(RGWServices *_svc, rgw::sal::Driver* driver,
           librados::Rados& rados, const DoutPrefixProvider *dpp);
};
