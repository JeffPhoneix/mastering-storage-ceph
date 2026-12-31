// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/RWLock.h"
#include "driver/rados/rgw_service.h"
#include "rgw_cache.h"

#include "svc_sys_obj_core.h"

#include <shared_mutex> // for std::shared_lock

class RGWSI_Notify;

class RGWSI_SysObj_Cache_CB;
class RGWSI_SysObj_Cache_ASocketHook;

// 在系统对象后端之上复用本地读取结果，并通过通知传播写入和失效。
class RGWSI_SysObj_Cache : public RGWSI_SysObj_Core
{
  friend class RGWSI_SysObj_Cache_CB;
  friend RGWServices_Def;
  friend class ASocketHandler;

  // 借用通知服务注册观察回调和分发对象变更。
  RGWSI_Notify *notify_svc{nullptr};
  // 按池、命名空间和对象名保存原始数据及其依赖关系。
  ObjectCache cache;

  // 服务持有回调对象，通知服务登记的是其裸指针。
  std::shared_ptr<RGWSI_SysObj_Cache_CB> cb;

  // 将读写与通知接收端的对象地址转换为相同的缓存定位信息。
  void normalize_pool_and_obj(const rgw_pool& src_pool, const std::string& src_obj, rgw_pool& dst_pool, std::string& dst_obj);
protected:
  // 装配核心存储依赖和额外的通知通道。
  void init(librados::Rados* rados_,
            RGWSI_Zone *_zone_svc,
            RGWSI_Notify *_notify_svc) {
    // 复用核心层的连接和区域配置以便未命中时直读。
    core_init(rados_, _zone_svc);
    notify_svc = _notify_svc;
  }

  // 启动依赖后注册回调，接收观察通道当前的可用状态。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;
  // 退出本服务时调用核心层的关闭流程。
  void shutdown() override;

  // 只有缓存具备完整元数据、属性和所需版本时才能满足查询。
  int raw_stat(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
               uint64_t *psize, real_time *pmtime,
               std::map<std::string, bufferlist> *attrs,
               RGWObjVersionTracker *objv_tracker,
               optional_yield y) override;

  // 从起点读取时按请求字段查缓存，非零偏移直接转交核心层。
  int read(const DoutPrefixProvider *dpp,
           RGWSI_SysObj_Obj_GetObjState& read_state,
           RGWObjVersionTracker *objv_tracker,
           const rgw_raw_obj& obj,
           bufferlist *bl, off_t ofs, off_t end,
           ceph::real_time* pmtime, uint64_t* psize,
           std::map<std::string, bufferlist> *attrs,
	   bool raw_attrs,
           rgw_cache_entry_info *cache_info,
           boost::optional<obj_version>,
           optional_yield y) override;

  // 可从完整属性表按名称取值，缺少整表时回源。
  int get_attr(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, const char *name, bufferlist *dest,
               optional_yield y) override;

  // 对象属性修改成功后按增删清单合并缓存。
  int set_attrs(const DoutPrefixProvider *dpp, 
                const rgw_raw_obj& obj, 
                std::map<std::string, bufferlist>& attrs,
                std::map<std::string, bufferlist> *rmattrs,
                RGWObjVersionTracker *objv_tracker,
                bool exclusive, optional_yield y) override;

  // 底层删除成功后移除本地缓存并请求其他网关失效。
  int remove(const DoutPrefixProvider *dpp, 
             RGWObjVersionTracker *objv_tracker,
             const rgw_raw_obj& obj,
             optional_yield y) override;

  // 将整对象写入结果连同属性和时间发布给缓存。
  int write(const DoutPrefixProvider *dpp, 
            const rgw_raw_obj& obj,
            real_time *pmtime,
            std::map<std::string, bufferlist>& attrs,
            bool exclusive,
            const bufferlist& data,
            RGWObjVersionTracker *objv_tracker,
            real_time set_mtime,
            optional_yield y) override;

  // 仅发布正文和可用版本，不承诺提供完整统计信息。
  int write_data(const DoutPrefixProvider *dpp,
                 const rgw_raw_obj& obj,
                 const bufferlist& bl,
                 bool exclusive,
                 RGWObjVersionTracker *objv_tracker,
                 optional_yield y) override;

  // 按规范化名称选择通知目标，消息中保留原始对象地址。
  int distribute_cache(const DoutPrefixProvider *dpp, const std::string& normal_name, const rgw_raw_obj& obj,
                       ObjectCacheInfo& obj_info, int op,
                       optional_yield y);

  // 解析观察者收到的消息并在本地应用更新或失效。
  int watch_cb(const DoutPrefixProvider *dpp,
               uint64_t notify_id,
               uint64_t cookie,
               uint64_t notifier_id,
               bufferlist& bl);

  // 接收通知服务的启停状态，关闭时清空缓存。
  void set_enabled(bool status);

public:
  // 在首次访问前把进程配置交给对象缓存。
  RGWSI_SysObj_Cache(const DoutPrefixProvider *dpp, CephContext *cct) : RGWSI_SysObj_Core(cct), asocket(dpp, this) {
    cache.set_ctx(cct);
  }

  // 仅当所有源条目仍匹配读取时的代数才挂接派生值。
  bool chain_cache_entry(const DoutPrefixProvider *dpp,
                         std::initializer_list<rgw_cache_entry_info *> cache_info_entries,
                         RGWChainedCache::Entry *chained_entry);
  // 让整个派生缓存参与源缓存的全量失效。
  void register_chained_cache(RGWChainedCache *cc);
  // 将派生缓存从注册列表移除并回调解除关联。
  void unregister_chained_cache(RGWChainedCache *cc);

  class ASocketHandler {
    const DoutPrefixProvider *dpp;
    RGWSI_SysObj_Cache *svc;

    std::unique_ptr<RGWSI_SysObj_Cache_ASocketHook> hook;

  public:
    ASocketHandler(const DoutPrefixProvider *dpp, RGWSI_SysObj_Cache *_svc);
    ~ASocketHandler();

    int start();
    void shutdown();

    // `call_list` must iterate over all cache entries and call
    // `cache_list_dump_helper` with the supplied Formatter on any that
    // include `filter` as a substd::string.
    //
    void call_list(const std::optional<std::string>& filter, Formatter* f);

    // `call_inspect` must look up the requested target and, if found,
    // dump it to the supplied Formatter and return true. If not found,
    // it must return false.
    //
    int call_inspect(const std::string& target, Formatter* f);

    // `call_erase` must erase the requested target and return true. If
    // the requested target does not exist, it should return false.
    int call_erase(const std::string& target);

    // `call_zap` must erase the cache.
    int call_zap();
  } asocket;
};

// 按业务键缓存已解析的值，源对象变动时由对象缓存反向通知失效。
template <class T>
class RGWChainedCacheImpl : public RGWChainedCache {
  // 记录已注册的源服务，空指针表示无需在析构时注销。
  RGWSI_SysObj_Cache *svc{nullptr};
  // 从配置秒数转换出的有效期，零表示不按时间过期。
  ceph::timespan expiry;
  // 读锁保护查询与复制，写锁串行化插入、单键删除和清空。
  RWLock lock;

  // 每个业务键对应值的副本和启用过期时的单调时钟写入时间。
  std::unordered_map<std::string, std::pair<T, ceph::coarse_mono_time>> entries;

public:
  // 构造时只建立本地锁，源缓存由初始化阶段指定。
  RGWChainedCacheImpl() : lock("RGWChainedCacheImpl::lock") {}
  // 析构时解除仍存在的注册关系。
  ~RGWChainedCacheImpl() {
    // 未启用缓存或已被源缓存注销时无需再次调用服务。
    if (!svc) {
      return;
    }
    // 注销由源缓存持锁完成，本地不先取写锁。
    svc->unregister_chained_cache(this);
  }

  // 源缓存解除注册后清空反向指针，避免析构再次访问。
  void unregistered() override {
    svc = nullptr;
  }

  // 接入可选的系统对象缓存并读取本实例的过期策略。
  void init(RGWSI_SysObj_Cache *_svc) {
    // 未配置缓存服务时保留未注册状态。
    if (!_svc) {
      return;
    }
    svc = _svc;
    // 注册后才能接收源缓存发出的整体失效回调。
    svc->register_chained_cache(this);
    // 配置单位为秒，查找时与单调时钟的时间差比较。
    expiry = std::chrono::seconds(svc->ctx()->_conf.get_val<uint64_t>(
				    "rgw_cache_expiry_interval"));
  }

  // 命中时返回值副本，避免调用者在解锁后引用已删除的元素。
  boost::optional<T> find(const std::string& key) {
    // 从定位到复制结束持有共享锁，阻止失效回调并发擦除。
    std::shared_lock rl{lock};
    auto iter = entries.find(key);
    // 尚未填充或已经失效的键交给调用方重新加载。
    if (iter == entries.end()) {
      return boost::none;
    }
    // 非零有效期内严格超过期限才算未命中，读锁下不擦除条目。
    if (expiry.count() &&
	(ceph::coarse_mono_clock::now() - iter->second.second) > expiry) {
      return boost::none;
    }

    // 在共享锁释放前完成值复制，命中不会刷新时间。
    return iter->second.first;
  }

  // 将候选值和读取时取得的源缓存信息交给源服务核对。
  bool put(const DoutPrefixProvider *dpp, RGWSI_SysObj_Cache *svc, const std::string& key, T *entry,
	   std::initializer_list<rgw_cache_entry_info *> cache_info_entries) {
    // 缺少源服务时无法建立失效关系，拒绝单独缓存派生值。
    if (!svc) {
      return false;
    }

    // 描述符仅借用输入指针，实际值由同步回调复制。
    Entry chain_entry(this, key, entry);

    /* we need the svc cache to call us under its lock to maintain lock ordering */
    // 先由源缓存加锁校验各条目的代数，再进入本地写锁。
    return svc->chain_cache_entry(dpp, cache_info_entries, &chain_entry);
  }

  // 源缓存确认依赖仍有效后在其锁内调用这里。
  void chain_cb(const std::string& key, void *data) override {
    // 还原本次挂接传入的值指针，只在回调期间使用。
    T *entry = static_cast<T *>(data);
    // 独占本地表，使读者不会看到新值配旧时间。
    std::unique_lock wl{lock};
    // 保存副本后调用者可释放或移动原始值。
    entries[key].first = *entry;
    // 只有需要按时间过期时才记录本次插入时刻。
    if (expiry.count() > 0) {
      entries[key].second = ceph::coarse_mono_clock::now();
    }
  }

  // 源条目发生变化时撤销由它派生的指定业务键。
  void invalidate(const std::string& key) override {
    // 等待正在复制值的读者退出后再删除映射。
    std::unique_lock wl{lock};
    entries.erase(key);
  }

  // 源缓存整体失效时丢弃所有派生结果。
  void invalidate_all() override {
    // 独占整张表以免清空与插入或读取交错。
    std::unique_lock wl{lock};
    entries.clear();
  }
}; /* RGWChainedCacheImpl */
