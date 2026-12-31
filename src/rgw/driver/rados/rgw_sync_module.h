// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/rados/librados_fwd.hpp"
#include "rgw_common.h"
#include "rgw_coroutine.h"

class RGWBucketInfo;
class RGWRemoteDataLog;
struct RGWDataSyncCtx;
struct RGWDataSyncEnv;
struct rgw_bucket_entry_owner;
struct rgw_obj_key;
struct rgw_bucket_sync_pipe;


// 桶同步驱动只对已完成且对象名非空的条目分派操作，空任务由调用栈按成功处理。
class RGWDataSyncModule {
public:
  RGWDataSyncModule() {}
  virtual ~RGWDataSyncModule() {}

  // 同步状态已读出，模块可用持久化的实例号初始化连接和目标名称。
  virtual void init(RGWDataSyncCtx *sync_env, uint64_t instance_id) {}

  // 构建全量映射前调用，默认没有额外的初始化任务。
  virtual RGWCoroutine *init_sync(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc) {
    return nullptr;
  }

  // 进入分片同步前调用，恢复既有同步时也会经过此处。
  virtual RGWCoroutine *start_sync(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc) {
    return nullptr;
  }
  // 新增对象和关联逻辑头共用此入口，代次可缺省，站点轨迹随事件传入。
  virtual RGWCoroutine *sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc,
                                    rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                                    std::optional<uint64_t> versioned_epoch,
                                    const rgw_zone_set_entry& my_trace_entry,
                                    rgw_zone_set *zones_trace) = 0;
  // 删除或解除版本关联时传入事件时间和版本信息，供具体目标决定删除语义。
  virtual RGWCoroutine *remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& bucket_info, rgw_obj_key& key, real_time& mtime,
                                      bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) = 0;
  // 删除标记另带所有者，目标可返回空任务跳过创建，日志进度由驱动维护。
  virtual RGWCoroutine *create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& bucket_info, rgw_obj_key& key, real_time& mtime,
                                             rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) = 0;
};

class RGWRESTMgr;
class RGWMetadataHandler;
class RGWBucketInstanceMetadataHandlerBase;
class RGWSI_Bucket;
class RGWSI_BucketIndex;
class RGWSI_Zone;
class RGWBucketCtl;
class RGWDataChangesLog;

// 站点按配置创建实例，数据同步与请求分发共用它提供的处理器。
class RGWSyncModuleInstance {
public:
  RGWSyncModuleInstance() {}
  virtual ~RGWSyncModuleInstance() {}
  // 返回由实例持有的处理器，调用者只借用指针。
  virtual RGWDataSyncModule *get_data_handler() = 0;
  // 按协议选择请求入口，默认沿用原管理器。
  virtual RGWRESTMgr *get_rest_filter(int dialect, RGWRESTMgr *orig) {
    return orig;
  }
  // 实例默认不开放用户写入，派生类可以覆盖这一判断。
  virtual bool supports_user_writes() {
    return false;
  }
  // 交出桶入口元数据处理器的独占所有权。
  virtual auto alloc_bucket_meta_handler(librados::Rados& rados,
                                         RGWSI_Bucket* svc_bucket,
                                         RGWBucketCtl* ctl_bucket)
      -> std::unique_ptr<RGWMetadataHandler>;
  // 桶实例元数据处理还可访问站点、桶索引和数据变更日志。
  virtual auto alloc_bucket_instance_meta_handler(rgw::sal::Driver* driver,
                                                  RGWSI_Zone* svc_zone,
                                                  RGWSI_Bucket* svc_bucket,
                                                  RGWSI_BucketIndex* svc_bi,
                                                  RGWDataChangesLog *svc_datalog)
      -> std::unique_ptr<RGWMetadataHandler>;
  // 向量桶通过单独的工厂接入元数据同步。
  virtual auto alloc_vector_bucket_meta_handler(librados::Rados& rados,
                                         RGWSI_Bucket* svc_bucket,
                                         RGWBucketCtl* ctl_bucket)
      -> std::unique_ptr<RGWMetadataHandler>;

  // indication whether the sync module start with full sync (default behavior)
  // incremental sync would follow anyway
  // 初始化桶同步时决定是否先做全量，走全量时还会用日志尾标初始化分片增量位置。
  virtual bool should_full_sync() const {
      return true;
  }
};

// 共享引用使服务持有的实例能被同步环境复用。
typedef std::shared_ptr<RGWSyncModuleInstance> RGWSyncModuleInstanceRef;

class JSONFormattable;

// 注册表保存模块工厂，具体站点配置在创建实例时才传入。
class RGWSyncModule {

public:
  RGWSyncModule() {}
  virtual ~RGWSyncModule() {}

  // 模块级写能力默认关闭，实例另有用户写入判断。
  virtual bool supports_writes() {
    return false;
  }
  // 判断该类型的站点能否充当数据导出源。
  virtual bool supports_data_export() = 0;
  // 解析站点配置并通过输出指针交回实例，负值表示创建失败。
  virtual int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) = 0;
};

// 查找方可在离开注册表锁后继续持有工厂。
typedef std::shared_ptr<RGWSyncModule> RGWSyncModuleRef;


// 按站点的层类型名称解析模块及其能力。
class RGWSyncModulesManager {
  // 注册和单项查找共用一把互斥锁，枚举路径未取此锁。
  ceph::mutex lock = ceph::make_mutex("RGWSyncModulesManager");

  // 空字符串是默认工厂的别名，普通名称对应显式配置。
  std::map<std::string, RGWSyncModuleRef> modules;
public:
  RGWSyncModulesManager() = default;

  // 注册同名工厂时替换原引用，可同时指定默认入口。
  void register_module(const std::string& name, RGWSyncModuleRef& module, bool is_default = false) {
    // 持锁完成两次映射更新，单项查找不会看到中间状态。
    std::lock_guard l{lock};
    modules[name] = module;
    // 注册非空名称时，只有指定默认项才同时更新空名映射。
    if (is_default) {
      modules[std::string()] = module;
    }
  }

  // 输出指针可以为空，此时只查询名称是否存在。
  bool get_module(const std::string& name, RGWSyncModuleRef *module) {
    // 保护查找和共享引用复制，所有返回路径都由作用域释放锁。
    std::lock_guard l{lock};
    auto iter = modules.find(name);
    // 未命中时保留调用方原有输出，不自动回退到默认模块。
    if (iter == modules.end()) {
      return false;
    }
    // 在锁内取得引用，后续同名替换不会销毁已取出的工厂。
    if (module != nullptr) {
      *module = iter->second;
    }
    return true;
  }


  // 未注册的类型按不支持数据导出处理。
  bool supports_data_export(const std::string& name) {
    RGWSyncModuleRef module;
    if (!get_module(name, &module)) {
      return false;
    }

    // 查找结束已释放注册表锁，再调用具体模块的能力判断。
    return module->supports_data_export();
  }

  // 把按名称选取工厂与按站点配置创建实例分开。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const std::string& name, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) {
    RGWSyncModuleRef module;
    // 未知名称直接返回找不到模块，避免按默认配置启动。
    if (!get_module(name, &module)) {
      return -ENOENT;
    }

    // 配置解析在锁外执行，原样传回具体工厂的错误。
    return module.get()->create_instance(dpp, cct, config, instance);
  }

  // 枚举时没有加锁，调用方需避开并发注册。
  std::vector<std::string> get_registered_module_names() const {
    std::vector<std::string> names;
    // 按映射键顺序收集可显式配置的名称。
    for (auto& i: modules) {
      // 排除空名，避免把默认别名列成另一个模块。
      if (!i.first.empty()) {
        names.push_back(i.first);
      }
    }
    return names;
  }
};

// 远端属性查询成功后，由派生协程消费源对象快照。
class RGWStatRemoteObjCBCR : public RGWCoroutine {
protected:
  // 借用当前源站点的同步上下文。
  RGWDataSyncCtx *sc;
  // 从上下文取得共享服务和异步请求管理器。
  RGWDataSyncEnv *sync_env;

  // 保留查询时的源桶，目标桶可能另有映射。
  rgw_bucket src_bucket;
  // 对象键副本保留版本实例，供后续读取或索引使用。
  rgw_obj_key key;

  // 源对象修改时间可用于后续条件读取。
  ceph::real_time mtime;
  // 源对象字节数决定云端上传方式。
  uint64_t size = 0;
  // 源端实体标签用于校验读取条件或写入索引。
  std::string etag;
  // 二进制扩展属性包含访问策略等内部信息。
  std::map<std::string, bufferlist> attrs;
  // 文本响应头供后续构造目标请求。
  std::map<std::string, std::string> headers;
public:
  // 构造时固定查询对象，属性结果稍后由父协程注入。
  RGWStatRemoteObjCBCR(RGWDataSyncCtx *_sc,
                       rgw_bucket& _src_bucket, rgw_obj_key& _key);
  ~RGWStatRemoteObjCBCR() override {}

  // 父协程在调度回调前交付本次查询的完整结果。
  void set_result(ceph::real_time& _mtime,
                  uint64_t _size,
                  const std::string& _etag,
                  std::map<std::string, bufferlist>&& _attrs,
                  std::map<std::string, std::string>&& _headers) {
    // 复制标量和标签，使回调可以独立读取这些值。
    mtime = _mtime;
    size = _size;
    etag = _etag;
    // 两个容器移入回调，父协程不再依赖其原有内容。
    attrs = std::move(_attrs);
    headers = std::move(_headers);
  }
};

// 串行等待远端属性查询和模块回调，向上报告整个操作的结果。
class RGWCallStatRemoteObjCR : public RGWCoroutine {
  // 查询子协程通过成员地址回填修改时间。
  ceph::real_time mtime;
  // 字节数跨挂起保留，成功后才交给回调。
  uint64_t size{0};
  // 保存与本次属性查询对应的源端标签。
  std::string etag;
  // 接收原始扩展属性，供回调按类型解码。
  std::map<std::string, bufferlist> attrs;
  // 单独保留文本头，避免和二进制属性混用。
  std::map<std::string, std::string> headers;

protected:
  // 源站点标识从借用的上下文取得。
  RGWDataSyncCtx *sc;
  // 驱动和异步处理器由同步环境提供。
  RGWDataSyncEnv *sync_env;

  // 复制源桶使查询期间无需引用调用方的临时桶参数。
  rgw_bucket src_bucket;
  // 固定对象名和版本，回调与查询使用相同的键。
  rgw_obj_key key;

public:
  // 绑定查询上下文及对象身份，实际请求等到调度时发出。
  RGWCallStatRemoteObjCR(RGWDataSyncCtx *_sc,
                     rgw_bucket& _src_bucket, rgw_obj_key& _key);

  ~RGWCallStatRemoteObjCR() override {}

  // 查询或回调失败都会使本协程返回错误。
  int operate(const DoutPrefixProvider *dpp) override;

  // 派生类按需创建后续协程，默认仅查询属性。
  virtual RGWStatRemoteObjCBCR *allocate_callback() {
    return nullptr;
  }
};

// 服务初始化时登记内置模块，随后才能按站点配置创建实例。
void rgw_register_sync_modules(RGWSyncModulesManager *modules_manager);
