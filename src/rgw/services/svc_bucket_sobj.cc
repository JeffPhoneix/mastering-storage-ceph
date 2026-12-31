// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include "svc_bucket_sobj.h"
#include "svc_zone.h"
#include "svc_sys_obj.h"
#include "svc_sys_obj_cache.h"
#include "svc_bi.h"
#include "svc_mdlog.h"
#include "svc_sync_modules.h"

#include "rgw_bucket.h"
#include "rgw_metadata_lister.h"
#include "rgw_string.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_zone.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 写入或读取实例前，先把外部元数据键转换成池内对象名。
// convert bucket instance oids back to the tenant/ format for metadata keys.
// it's safe to parse 'tenant:' only for oids, because they won't contain the
// optional :shard at the end
std::string RGWSI_Bucket_SObj::instance_meta_key_to_oid(const std::string& metadata_key) const
{
  // 复用列举时使用的实例前缀，避免与桶入口重名。
  const auto& prefix = instance_oid_prefix();
  std::string oid = string_cat_reserve(prefix, metadata_key);

  // replace tenant/ with tenant:
  // 从前缀之后查找租户分隔符，无租户的键无需替换。
  auto c = oid.find('/', prefix.size());
  if (c != string::npos) {
    // 只改租户后的斜杠，保留桶名和实例号之间的冒号。
    oid[c] = ':';
  }

  return oid;
}

// 实例列举需要逆向转换，传入的名字应已按实例前缀筛选。
// convert bucket instance oids back to the tenant/ format for metadata keys.
// it's safe to parse 'tenant:' only for oids, because they won't contain the
// optional :shard at the end
std::string RGWSI_Bucket_SObj::instance_oid_to_meta_key(const std::string& oid) const
{
  const auto prefix_size = instance_oid_prefix().size();
  // 长度不足以容纳前缀时返回空键，避免截取越界。
  if (oid.size() < prefix_size) { /* just sanity check */
    return string();
  }

  // 去掉物理对象名前缀，保留租户、桶名和实例号。
  std::string key = oid.substr(prefix_size);

  // find first : (could be tenant:bucket or bucket:instance)
  // 首个冒号也可能只是桶名与实例号的分界。
  auto c = key.find(':');
  if (c != string::npos) {
    // if we find another :, the first one was for tenant
    // 只有存在第二个冒号时才把首个冒号还原为租户分隔符。
    if (key.find(':', c + 1) != string::npos) {
      key[c] = '/';
    }
  }

  return key;
}

// 构造基类后仍需注入服务依赖并启动缓存。
RGWSI_Bucket_SObj::RGWSI_Bucket_SObj(CephContext *cct): RGWSI_Bucket(cct) {
}

// 服务销毁时由智能指针释放桶信息缓存。
RGWSI_Bucket_SObj::~RGWSI_Bucket_SObj() {
}

// 在启动前登记桶元数据读写所依赖的服务。
void RGWSI_Bucket_SObj::init(RGWSI_Zone *_zone_svc, RGWSI_SysObj *_sysobj_svc,
                             RGWSI_SysObj_Cache *_cache_svc, RGWSI_BucketIndex *_bi,
                             RGWSI_MDLog* mdlog_svc,
                             RGWSI_SyncModules *_sync_modules_svc,
                             RGWSI_Bucket_Sync *_bucket_sync_svc)
{
  // 记录当前实例，供服务集合回指桶服务。
  svc.bucket = this;
  // 区域配置决定入口池和实例池的位置。
  svc.zone = _zone_svc;
  // 系统对象负责持久化，缓存服务负责源对象失效通知。
  svc.sysobj = _sysobj_svc;
  svc.cache = _cache_svc;
  // 索引服务提供统计并处理覆盖前的同步开关变化。
  svc.bi = _bi;
  // 元数据写入成功后通过日志服务登记完成。
  svc.mdlog = mdlog_svc;
  // 保存同步模块及维护桶间同步关系的服务引用。
  svc.sync_modules = _sync_modules_svc;
  svc.bucket_sync = _bucket_sync_svc;
}

// 启动时建立解码后的桶信息缓存。
int RGWSI_Bucket_SObj::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 缓存项同时保留桶配置、属性和修改时间。
  binfo_cache.reset(new RGWChainedCacheImpl<bucket_info_cache_entry>);
  // 有系统对象缓存时注册失效关联，未启用时仍可走底层读取。
  binfo_cache->init(svc.cache);
  return 0;
}


// 从元数据池的对象列表中筛出桶入口。
class BucketEntrypointLister : public RGWMetadataLister {
 public:
  // 沿用通用列举器对池和分页状态的管理。
  using RGWMetadataLister::RGWMetadataLister;

  // 将本页可用的入口名移入调用者的键列表。
  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // bucket entrypoints and instances share a namespace, so filter out the
    // instances based on prefix
    // 排除所有以点号开头的对象，包括共用池中的实例元数据。
    constexpr auto filter = [] (const std::string& oid) {
                              return oid.starts_with('.');
                            };
    // 'oids' is mutable so we can move its elements instead of copying
    // 对保留的名字使用移动迭代器，原页不再需要这些字符串。
    std::remove_copy_if(std::make_move_iterator(oids.begin()),
                        std::make_move_iterator(oids.end()),
                        std::back_inserter(keys), filter);
  }
};

// 统一实例读写和列举使用的对象名前缀。
const std::string& RGWSI_Bucket_SObj::instance_oid_prefix() const
{
  // 静态存储使返回的前缀引用在调用后仍有效。
  static const std::string instance_oid_prefix = ".bucket.meta.";
  return instance_oid_prefix;
}

// 普通桶入口存放在本区的域根池。
const rgw_pool& RGWSI_Bucket_SObj::get_entrypoint_pool() const
{
  return svc.zone->get_zone_params().domain_root;
}

// 普通桶和向量桶都从域根池访问带实例号的元数据。
const rgw_pool& RGWSI_Bucket_SObj::get_instance_pool() const
{
  // Bucket ids distinguish S3 and vector instances, even for the same name.
  // Only their entrypoints need separate namespaces.
  return svc.zone->get_zone_params().domain_root;
}

// 建立按游标续读的入口列举器。
int RGWSI_Bucket_SObj::create_entrypoint_lister(
    const DoutPrefixProvider* dpp,
    const std::string& marker,
    std::unique_ptr<RGWMetadataLister>& lister)
{
  // 经虚方法取得入口池，向量桶可使用独立命名空间。
  const rgw_pool& pool = get_entrypoint_pool();
  // 将系统对象池句柄交给专门过滤入口的列举器。
  auto p = std::make_unique<BucketEntrypointLister>(svc.sysobj->get_pool(pool));
  // 入口没有共同前缀，从指定游标扫描后再过滤。
  int r = p->init(dpp, marker, ""); // empty prefix
  // 初始化失败时局部指针负责释放列举器。
  if (r < 0) {
    return r;
  }
  // 只有就绪的列举器才移交给调用者。
  lister = std::move(p);
  return 0;
}

// 向量桶入口使用专用池，避免和同名普通桶冲突。
const rgw_pool& RGWSI_VectorBucket_SObj::get_entrypoint_pool() const
{
  return svc.zone->get_zone_params().vector_pool;
}

// 将实例池的物理对象列表转换为元数据接口使用的键。
class BucketInstanceLister : public RGWMetadataLister {
  // 借用桶服务做名称转换，服务需覆盖列举器使用期。
  const RGWSI_Bucket_SObj* const bucket_sobj;
 public:
  // 基类保存池句柄，派生类保留转换所需的服务引用。
  BucketInstanceLister(RGWSI_SysObj::Pool pool, const RGWSI_Bucket_SObj* _bucket_sobj) :
    RGWMetadataLister(pool),
    bucket_sobj(_bucket_sobj) {}
  // 销毁列举器时不接管桶服务的生命周期。
  ~BucketInstanceLister() override = default;

  // 对已按前缀过滤的一页实例名逐个还原外部键。
  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // transform instance oids to metadata keys
    // 将转换后的键追加到已有结果末尾。
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   [this](const std::string& oid) {
                     // 复用实例服务的租户分隔符规则。
                     return bucket_sobj->instance_oid_to_meta_key(oid);
                   });
  }
};

// 创建只枚举桶实例的分页查询。
int RGWSI_Bucket_SObj::create_instance_lister(
    const DoutPrefixProvider* dpp,
    const std::string& marker,
    std::unique_ptr<RGWMetadataLister>& lister)
{
  // 两类桶共用实例池，按物理前缀筛选实例。
  const rgw_pool& pool = get_instance_pool();
  // 传入当前服务供列举器还原元数据键。
  auto p = std::make_unique<BucketInstanceLister>(svc.sysobj->get_pool(pool), this);
  // 用实例前缀和上次游标共同初始化扫描。
  int r = p->init(dpp, marker, instance_oid_prefix());
  // 初始化失败时不替换调用者的列举器。
  if (r < 0) {
    return r;
  }
  // 转移所有权以便后续分页沿用同一游标。
  lister = std::move(p);
  return 0;
}

// 按入口键读取桶名映射及其系统对象版本。
int RGWSI_Bucket_SObj::read_bucket_entrypoint_info(const string& key,
                                                   RGWBucketEntryPoint *entry_point,
                                                   RGWObjVersionTracker *objv_tracker,
                                                   real_time *pmtime,
                                                   map<string, bufferlist> *pattrs,
                                                   optional_yield y,
                                                   const DoutPrefixProvider *dpp,
                                                   rgw_cache_entry_info *cache_info,
                                                   boost::optional<obj_version> refresh_version)
{
  // 根据桶服务类型选择入口所在的池。
  const rgw_pool& pool = get_entrypoint_pool();
  bufferlist bl;
  // 将版本、属性和缓存依赖与入口内容一起读取。
  int ret = rgw_get_system_obj(svc.sysobj, pool, key, bl,
                               objv_tracker, pmtime, y, dpp,
                               pattrs, cache_info, refresh_version);
  // 底层失败直接返回，避免把缺少入口误判为编码损坏。
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    // 解码结果可能包含实例引用，也可能内嵌旧版桶信息。
    decode(*entry_point, iter);
  // 无法解析入口时以 I/O 错误通知调用者。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode buffer info, caught buffer::error" << dendl;
    return -EIO;
  }
  return 0;
}


// 普通桶通过元数据日志登记已完成的变更。
int RGWSI_Bucket_SObj::complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv) {
  // 将元数据类别、逻辑键和版本一并交给日志服务。
  return svc.mdlog->complete_entry(dpp, y, section, key, objv);
}

// 保存桶入口并在成功后登记变更。
int RGWSI_Bucket_SObj::store_bucket_entrypoint_info(const string& key,
                                                    RGWBucketEntryPoint& info,
                                                    bool exclusive,
                                                    real_time mtime,
                                                    const map<string, bufferlist> *pattrs,
                                                    RGWObjVersionTracker *objv_tracker,
                                                    optional_yield y,
                                                    const DoutPrefixProvider *dpp)
{
  bufferlist bl;
  // 编码入口映射，系统对象的扩展属性另行传递。
  encode(info, bl);

  // 根据桶类型确定入口命名空间。
  const rgw_pool& pool = get_entrypoint_pool();
  // 使用入口键直接写入，排他标志控制是否允许覆盖。
  int ret = rgw_put_system_obj(dpp, svc.sysobj, pool, key, bl, exclusive,
                               objv_tracker, mtime, y, pattrs);
  // 写入失败时不能登记入口已更新。
  if (ret < 0) {
    return ret;
  }

  // 日志失败会向上传播，此时入口写入已经成功。
  return complete_entry(dpp, y, "bucket", key, objv_tracker);
}

// 按给定版本条件移除桶名入口。
int RGWSI_Bucket_SObj::remove_bucket_entrypoint_info(const string& key,
                                                     RGWObjVersionTracker *objv_tracker,
                                                     optional_yield y,
                                                     const DoutPrefixProvider *dpp)
{
  // 删除必须与创建使用同一类型的入口池。
  const rgw_pool& pool = get_entrypoint_pool();
  // 删除的是入口系统对象，实例和桶目录由其他路径清理。
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, key, objv_tracker, y);
  // 包括入口不存在在内的删除错误都会阻止后续登记。
  if (ret < 0) {
    return ret;
  }

  // 入口已删除后才记录元数据变更，日志出错不会恢复入口。
  return complete_entry(dpp, y, "bucket", key, objv_tracker);
}

// 按完整实例键读取桶信息，优先复用解码结果。
int RGWSI_Bucket_SObj::read_bucket_instance_info(const string& key,
                                                 RGWBucketInfo *info,
                                                 real_time *pmtime, map<string, bufferlist> *pattrs,
                                                 optional_yield y,
                                                 const DoutPrefixProvider *dpp,
                                                 rgw_cache_entry_info *cache_info,
                                                 boost::optional<obj_version> refresh_version)
{
  // 实例缓存使用独立前缀，避免与按桶名解析的结果混用。
  string cache_key("bi/");
  // 后续登记和查询都使用完整键，失效操作按传入字符串精确删除。
  cache_key.append(key);

  // 查找在共享锁下复制缓存项，离开查找后即使条目失效也能安全检查副本。
  if (auto e = binfo_cache->find(cache_key)) {
    // 版本号和标签都相等才触发刷新，其他版本仍可直接使用。
    if (refresh_version &&
        e->info.objv_tracker.read_version.compare(&(*refresh_version))) {
      ldpp_dout(dpp, -1) << "WARNING: The bucket info cache is inconsistent. This is "
        << "a failure that should be debugged. I am a nice machine, "
        << "so I will try to recover." << dendl;
      // 失效操作在独占锁下按原始键删除，无法匹配本次查找所用的 bi/ 前缀键。
      binfo_cache->invalidate(key);
    } else {
      // 直接复制缓存配置，此分支不会填写底层缓存依赖输出。
      *info = e->info;
      // 属性和修改时间仅在调用者提供接收位置时复制。
      if (pattrs)
	*pattrs = e->attrs;
      if (pmtime)
	*pmtime = e->mtime;
      return 0;
    }
  }

  // 即使调用者只要配置，也收集完整数据供后续缓存命中使用。
  bucket_info_cache_entry e;
  rgw_cache_entry_info ci;

  // 携带刷新版本向系统对象层重读，并取得源对象的缓存信息。
  int ret = do_read_bucket_instance_info(key, &e.info, &e.mtime, &e.attrs,
                                         &ci, refresh_version, y, dpp);
  // 先复制结果再检查返回值，出错时不能据此认定实例存在。
  *info = e.info;

  // 缺失与其他错误仅日志级别不同，均原样返回。
  if (ret < 0) {
    if (ret != -ENOENT) {
      ldpp_dout(dpp, -1) << "ERROR: do_read_bucket_instance_info failed: " << ret << dendl;
    } else {
      ldpp_dout(dpp, 20) << "do_read_bucket_instance_info, bucket instance not found (key=" << key << ")" << dendl;
    }
    return ret;
  }

  // 成功时按需返回与本次实例读取对应的修改时间。
  if (pmtime) {
    *pmtime = e.mtime;
  }
  // 从同一缓存单元复制实例属性。
  if (pattrs) {
    *pattrs = e.attrs;
  }
  // 调用方可用源对象信息为按桶名查询的结果建立依赖。
  if (cache_info) {
    *cache_info = ci;
  }

  // 登记时由源缓存持锁回调桶缓存，再取桶缓存写锁，避免两层反向取锁。
  /* chain to only bucket instance and *not* bucket entrypoint */
  // 仅依赖实例对象，若登记时源对象已变化则放弃缓存此次结果。
  if (!binfo_cache->put(dpp, svc.cache, cache_key, &e, {&ci})) {
    ldpp_dout(dpp, 20) << "couldn't put binfo cache entry, might have raced with data changes" << dendl;
  }

  // 重读后版本仍相同只给出警告，不改变本次读取的成功状态。
  if (refresh_version &&
      refresh_version->compare(&info->objv_tracker.read_version)) {
    ldpp_dout(dpp, -1) << "WARNING: The OSD has the same version I have. Something may "
               << "have gone squirrelly. An administrator may have forced a "
               << "change; otherwise there is a problem somewhere." << dendl;
  }

  return 0;
}

// 读取并解码实例系统对象，为配置补上实际读到的版本。
int RGWSI_Bucket_SObj::do_read_bucket_instance_info(const string& key,
                                                    RGWBucketInfo *info,
                                                    real_time *pmtime, map<string, bufferlist> *pattrs,
                                                    rgw_cache_entry_info *cache_info,
                                                    boost::optional<obj_version> refresh_version,
                                                    optional_yield y,
                                                    const DoutPrefixProvider *dpp)
{
  // 实例统一从共享池读取，与入口池的选择无关。
  const rgw_pool& pool = get_instance_pool();
  // 将外部实例键转换成带前缀的物理对象名。
  const std::string oid = instance_meta_key_to_oid(key);
  bufferlist bl;
  // 单独接收系统对象版本，避免与编码内容中的字段混淆。
  RGWObjVersionTracker objv;

  // 请求内容、属性和缓存信息，并向下传递需要刷新的版本。
  int ret = rgw_get_system_obj(svc.sysobj, pool, oid, bl, &objv, pmtime, y,
                               dpp, pattrs, cache_info, refresh_version);
  // 定位或读取失败时保留底层错误码。
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    // 从对象内容恢复桶布局、放置规则等实例配置。
    decode(*info, iter);
  // 编码损坏时不可使用部分解码的桶配置。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode buffer info, caught buffer::error" << dendl;
    return -EIO;
  }
  // 后续条件更新使用系统对象层返回的版本。
  info->objv_tracker = objv;
  return 0;
}

// 按调用者是否已经确定实例决定要不要解析桶入口。
int RGWSI_Bucket_SObj::read_bucket_info(const rgw_bucket& bucket,
                                        RGWBucketInfo *info,
                                        real_time *pmtime,
                                        map<string, bufferlist> *pattrs,
                                        boost::optional<obj_version> refresh_version,
                                        optional_yield y,
                                        const DoutPrefixProvider *dpp)
{
  rgw_cache_entry_info cache_info;

  // 带实例号时直接读取目标实例，避免入口切换后读到另一代桶。
  if (!bucket.bucket_id.empty()) {
    return read_bucket_instance_info(get_bi_meta_key(bucket), info,
                                     pmtime, pattrs, y, dpp,
                                     &cache_info, refresh_version);
  }

  // 缺少实例号时用不含实例号的入口键定位桶。
  string bucket_entry = get_entrypoint_meta_key(bucket);
  // 按桶名缓存的解析结果与直接按实例查询分开存储。
  string cache_key("b/");
  cache_key.append(bucket_entry);

  // 先检查能否复用上一次从入口解析出的完整配置。
  if (auto e = binfo_cache->find(cache_key)) {
    // 有实例号的请求已提前返回，此路径通常不再受实例号限制。
    bool found_version = (bucket.bucket_id.empty() ||
                          bucket.bucket_id == e->info.bucket.bucket_id);

    // 实例不合要求或命中待刷新版本时放弃旧映射。
    if (!found_version ||
        (refresh_version &&
         e->info.objv_tracker.read_version.compare(&(*refresh_version)))) {
      ldpp_dout(dpp, -1) << "WARNING: The bucket info cache is inconsistent. This is "
        << "a failure that should be debugged. I am a nice machine, "
        << "so I will try to recover." << dendl;
      // 使用带前缀的缓存键使按桶名保存的结果失效。
      binfo_cache->invalidate(cache_key);
    } else {
      // 命中时直接复制已解析的实例信息，省去两次系统对象读取。
      *info = e->info;
      // 可选的属性和时间来自缓存的同一份实例结果。
      if (pattrs)
	*pattrs = e->attrs;
      if (pmtime)
	*pmtime = e->mtime;
      return 0;
    }
  }

  // 为入口单独保存版本、修改时间和缓存依赖。
  RGWBucketEntryPoint entry_point;
  real_time ep_mtime;
  RGWObjVersionTracker ot;
  rgw_cache_entry_info entry_cache_info;
  // 先读桶名指向的入口，记录其依赖以跟踪后续改指。
  int ret = read_bucket_entrypoint_info(bucket_entry, &entry_point, &ot,
                                        &ep_mtime, pattrs, y, dpp,
                                        &entry_cache_info, refresh_version);
  // 入口读取失败时只回填请求中的桶标识。
  if (ret < 0) {
    /* only init these fields */
    info->bucket = bucket;
    return ret;
  }

  // 兼容直接把桶信息存放在入口内的旧格式。
  if (entry_point.has_bucket_info) {
    *info = entry_point.old_bucket_info;
    // 用请求的租户补全旧信息，此路径不再读取实例对象。
    info->bucket.tenant = bucket.tenant;
    ldpp_dout(dpp, 20) << "rgw_get_bucket_info: old bucket info, bucket=" << info->bucket << " owner " << info->owner << dendl;
    return 0;
  }

  /* data is in the bucket instance object, we need to get attributes from there, clear everything
   * that we got
   */
  // 分离存储时清除入口属性，防止混入实例属性。
  if (pattrs) {
    pattrs->clear();
  }

  ldpp_dout(dpp, 20) << "rgw_get_bucket_info: bucket instance: " << entry_point.bucket << dendl;


  /* read bucket instance info */

  // 收集实例的完整缓存单元，供按桶名的缓存复用。
  bucket_info_cache_entry e;

  // 按入口实际指向的实例键读取布局和属性。
  ret = read_bucket_instance_info(get_bi_meta_key(entry_point.bucket),
                                  &e.info, &e.mtime, &e.attrs, y, dpp,
                                  &cache_info, refresh_version);
  *info = e.info;
  // 实例读取失败时恢复请求的桶标识，不缓存这次解析。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: read_bucket_instance_from_oid failed: " << ret << dendl;
    info->bucket = bucket;
    // XXX and why return anything in case of an error anyway?
    return ret;
  }

  // 返回实例的修改时间，入口的修改时间仅保存在局部变量中。
  if (pmtime)
    *pmtime = e.mtime;
  // 调用者最终得到实例属性。
  if (pattrs)
    *pattrs = e.attrs;

  /* chain to both bucket entry point and bucket instance */
  // 入口改指或实例更新均应使结果失效，依赖登记失败不影响本次读取。
  if (!binfo_cache->put(dpp, svc.cache, cache_key, &e, {&entry_cache_info, &cache_info})) {
    ldpp_dout(dpp, 20) << "couldn't put binfo cache entry, might have raced with data changes" << dendl;
  }

  // 刷新后仍读到原版本只告警，避免在此无限重读。
  if (refresh_version &&
      refresh_version->compare(&info->objv_tracker.read_version)) {
    ldpp_dout(dpp, -1) << "WARNING: The OSD has the same version I have. Something may "
               << "have gone squirrelly. An administrator may have forced a "
               << "change; otherwise there is a problem somewhere." << dendl;
  }

  return 0;
}


// 保存实例配置，覆盖前处理同步开关，写入后维护日志和同步提示。
int RGWSI_Bucket_SObj::store_bucket_instance_info(const string& key,
                                                  RGWBucketInfo& info,
                                                  std::optional<RGWBucketInfo *> orig_info,
                                                  bool exclusive,
                                                  real_time mtime,
                                                  const map<string, bufferlist> *pattrs,
                                                  optional_yield y,
                                                  const DoutPrefixProvider *dpp)
{
  bufferlist bl;
  // 先编码待写配置，旧值只用于比较和后续同步处理。
  encode(info, bl);

  /*
   * we might need some special handling if overwriting
   */
  // 在函数内保留补读的旧配置，直到同步更新完成。
  RGWBucketInfo shared_bucket_info;
  // 只在允许覆盖且调用者尚未查过旧值时补读，显式空指针表示已确认不存在。
  if (!orig_info && !exclusive) {  /* if exclusive, we're going to fail when try
                                      to overwrite, so the whole check here is moot */
    /*
     * we're here because orig_info wasn't passed in
     * we don't have info about what was there before, so need to fetch first
     */
    // 只需旧实例配置，无需取回属性和修改时间。
    int r  = read_bucket_instance_info(key, &shared_bucket_info,
                                       nullptr, nullptr, y, dpp,
                                       nullptr, boost::none);
    if (r < 0) {
      // 不存在可按新建继续，其他错误不能当作没有旧配置。
      if (r != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_bucket_instance_info() of key=" << key << " returned r=" << r << dendl;
        return r;
      }
    } else {
      // 让后续覆盖检查和同步更新复用同一份旧值。
      orig_info = &shared_bucket_info;
    }
  }

  // 只有确有旧实例且允许覆盖时才处理新旧状态差异。
  if (orig_info && *orig_info && !exclusive) {
    // 在写实例前调整同步日志，后续写入失败不会在此撤销这些变化。
    int r = svc.bi->handle_overwrite(dpp, info, *(orig_info.value()), y);
    // 日志切换报错时不继续写新配置。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): svc.bi->handle_overwrite() of key=" << key << " returned r=" << r << dendl;
      return r;
    }
  }

  // 实例始终使用共享池和转换后的物理对象名。
  const rgw_pool& pool = get_instance_pool();
  const std::string oid = instance_meta_key_to_oid(key);
  // 传递实例自身的版本跟踪器、排他条件和可选属性。
  int ret = rgw_put_system_obj(dpp, svc.sysobj, pool, oid, bl, exclusive,
                               &info.objv_tracker, mtime, y, pattrs);
  // 只有本次系统对象写入成功才执行后续登记。
  if (ret >= 0) {
    // Shared instance storage also allows writes through the S3 bucket service.
    // Vector metadata must remain local regardless of which service wrote it.
    // 即便经普通桶服务写入，向量实例也跳过跨区日志和同步提示。
    if (info.is_vector()) {
      return 0;
    }
    // 普通实例以逻辑键和写后版本登记元数据变更。
    int r = complete_entry(dpp, y, "bucket.instance",
                                      key, &info.objv_tracker);
    // 此时实例已写入，日志失败会阻止同步提示更新。
    if (r < 0) {
      return r;
    }

    // 将新旧配置交给同步服务维护关系，缺少旧配置时传空指针。
    r = svc.bucket_sync->handle_bi_update(dpp, info, orig_info.value_or(nullptr), y);
    // 同步更新失败会返回错误，之前完成的实例写入和日志登记仍保留。
    if (r < 0) {
      return r;
    }
  // 并发创建遇到已存在时保留对方写入的实例，不重复执行成功分支。
  } else if (ret == -EEXIST) {
    /* well, if it's exclusive we shouldn't overwrite it, because we might race with another
     * bucket operation on this specific bucket (e.g., being synced from the master), but
     * since bucket instance meta object is unique for this specific bucket instance, we don't
     * need to return an error.
     * A scenario where we'd get -EEXIST here, is in a multi-zone config, we're not on the
     * master, creating a bucket, sending bucket creation to the master, we create the bucket
     * locally, while in the sync thread we sync the new bucket.
     */
    // 将同一实例已存在视为成功，未比较双方写入的内容。
    ret = 0;
  }

  // 其余系统对象写入错误原样交回调用者。
  if (ret < 0) {
    return ret;
  }

  return ret;
}

// 删除实例元数据，再尽力清理普通桶的同步提示。
int RGWSI_Bucket_SObj::remove_bucket_instance_info(const string& key,
                                                   const RGWBucketInfo& info,
                                                   RGWObjVersionTracker *objv_tracker,
                                                   optional_yield y,
                                                   const DoutPrefixProvider *dpp)
{
  // 从共享池解析实例对象，避免误删同名入口。
  const rgw_pool& pool = get_instance_pool();
  const std::string oid = instance_meta_key_to_oid(key);
  // 让系统对象层执行带版本条件的删除。
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, oid, objv_tracker, y);
  // 已不存在也可继续清理提示，其他错误直接返回。
  if (ret < 0 &&
      ret != -ENOENT) {
    return ret;
  }

  // 向量桶没有跨区同步提示需要清除。
  if (info.is_vector()) {
    return 0;
  }

  // 根据删除前的配置清理桶实例同步关系。
  int r = svc.bucket_sync->handle_bi_removal(dpp, info, y);
  // 清理失败可能留下多余提示，不改变实例删除成功的结果。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update bucket instance sync index: r=" << r << dendl;
    /* returning success as index is just keeping hints, so will keep extra hints,
     * but bucket removal succeeded
     */
  }

  return 0;
}

// 根据已解析的布局从索引服务读取桶用量。
int RGWSI_Bucket_SObj::read_bucket_stats(const RGWBucketInfo& bucket_info,
                                         RGWBucketEnt *ent,
                                         optional_yield y,
                                         const DoutPrefixProvider *dpp)
{
  // 先清零对象数、字节数和取整字节数，避免沿用旧统计。
  ent->count = 0;
  ent->size = 0;
  ent->size_rounded = 0;

  vector<rgw_bucket_dir_header> headers;

  // 由索引后端汇总各片目录头，不扫描正文。
  int r = svc.bi->read_stats(dpp, bucket_info, ent, y);
  // 索引读取出错时不能将清零后的结果当成空桶。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_stats returned r=" << r << dendl;
    return r;
  }

  return 0;
}

// 从桶标识解析实例配置，再查询目录统计。
int RGWSI_Bucket_SObj::read_bucket_stats(const rgw_bucket& bucket,
                                         RGWBucketEnt *ent,
                                         optional_yield y,
                                         const DoutPrefixProvider *dpp)
{
  RGWBucketInfo bucket_info;
  // 同时请求修改时间，省去为取得时间再次访问桶元数据。
  int ret = read_bucket_info(bucket, &bucket_info, &ent->modification_time, nullptr, boost::none, y, dpp);
  // 无法确定桶配置时不能选择正确的索引代。
  if (ret < 0) {
    return ret;
  }

  // 使用已取得的实例配置调用统计重载。
  return read_bucket_stats(bucket_info, ent, y, dpp);
}

// 依次回填桶列表的统计信息。
int RGWSI_Bucket_SObj::read_buckets_stats(std::vector<RGWBucketEnt>& buckets,
                                          optional_yield y,
                                          const DoutPrefixProvider *dpp)
{
  // 按引用更新每个桶条目，保留输入顺序。
  for (auto& ent : buckets) {
    // 每轮独立解析该桶的布局并汇总其索引。
    int r = read_bucket_stats(ent.bucket, &ent, y, dpp);
    // 首次失败即停止，前面已写入的统计不会撤销。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): read_bucket_stats returned r=" << r << dendl;
      return r;
    }
  }

  // 全部成功时返回桶的数量，空列表返回零。
  return buckets.size();
}

// 向量桶只在本地维护元数据，入口变更无需提交跨区日志。
int RGWSI_VectorBucket_SObj::complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv) {
  // vector buckets are not synced between the zones of a zonegroup, so their
  // changes are not written to the metadata log
  return 0;
}
