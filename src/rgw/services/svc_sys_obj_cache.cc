// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <chrono>
#include <thread>

#include "common/admin_socket.h"

#include "svc_sys_obj_cache.h"
#include "svc_zone.h"
#include "svc_notify.h"

#include "rgw_zone.h"
#include "driver/rados/rgw_tools.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将通知服务的观察事件和启停事件转交系统对象缓存。
class RGWSI_SysObj_Cache_CB : public RGWSI_Notify::CB
{
  // 反向借用持有本回调的缓存服务，避免循环持有。
  RGWSI_SysObj_Cache *svc;
public:
  // 创建时绑定接收通知的服务实例。
  RGWSI_SysObj_Cache_CB(RGWSI_SysObj_Cache *_svc) : svc(_svc) {}
  // 由观察者传入通知标识、订阅信息和编码后的变更。
  int watch_cb(const DoutPrefixProvider *dpp,
               uint64_t notify_id,
               uint64_t cookie,
               uint64_t notifier_id,
               bufferlist& bl) {
    // 外层观察者在转发结束后独立应答，即使这里返回解码错误也会应答。
    return svc->watch_cb(dpp, notify_id, cookie, notifier_id, bl);
  }

  // 观察集合齐备时启用缓存，从齐备状态丢失观察者时停用。
  void set_enabled(bool status) {
    // 让服务统一处理停用时的缓存清理。
    svc->set_enabled(status);
  }
};

// 依赖服务启动成功后才把缓存接入观察通道。
int RGWSI_SysObj_Cache::do_start(optional_yield y, const DoutPrefixProvider *dpp)
{
  int r = asocket.start();
  if (r < 0) {
    return r;
  }

  // 先完成核心层启动，失败时不继续建立通知依赖。
  r = RGWSI_SysObj_Core::do_start(y, dpp);
  if (r < 0) {
    return r;
  }

  // 启动通知服务以建立控制对象上的观察关系。
  r = notify_svc->start(y, dpp);
  // 无法启动通知服务时不注册缓存回调。
  if (r < 0) {
    return r;
  }

  // 注册前要求通知服务已经进入启动态。
  assert(notify_svc->is_started());

  // 由缓存服务持有回调，保证注册时传出的指针有宿主。
  cb.reset(new RGWSI_SysObj_Cache_CB(this));

  // 通知服务在观察者写锁内登记指针并同步当前启用状态。
  notify_svc->register_watch_cb(cb.get());

  return 0;
}

// 本服务关闭时不直接撤销通知服务持有的观察关系。
void RGWSI_SysObj_Cache::shutdown()
{
  asocket.shutdown();
  // 将存储后端的收尾交回核心层。
  RGWSI_SysObj_Core::shutdown();
}

// 将池名、命名空间和对象名拼成读写双方共用的键。
static string normal_name(rgw_pool& pool, const std::string& oid) {
  std::string buf;
  // 为三段名称和两个分隔符预留字节。
  buf.reserve(pool.name.size() + pool.ns.size() + oid.size() + 2);
  buf.append(pool.name).append("+").append(pool.ns).append("+").append(oid);
  return buf;
}

// 统一缓存地址表示，避免通知失效时找不到对应读条目。
void RGWSI_SysObj_Cache::normalize_pool_and_obj(const rgw_pool& src_pool, const string& src_obj, rgw_pool& dst_pool, string& dst_obj)
{
  // 明确给出对象名时保留原池及命名空间。
  if (src_obj.size()) {
    dst_pool = src_pool;
    dst_obj = src_obj;
  } else {
    // 空对象名按区域根池下以源池名命名的对象计算缓存键。
    dst_pool = zone_svc->get_zone_params().domain_root;
    dst_obj = src_pool.name;
  }
}


// 以核心层删除结果决定是否触发本地和远端失效。
int RGWSI_SysObj_Cache::remove(const DoutPrefixProvider *dpp, 
                               RGWObjVersionTracker *objv_tracker,
                               const rgw_raw_obj& obj,
                               optional_yield y)

{
  // 先按原始地址和可选版本条件执行真实删除。
  int r = RGWSI_SysObj_Core::remove(dpp, objv_tracker, obj, y);
  // 包括对象已缺失在内的删除错误均直接返回。
  if (r < 0) {
    return r;
  }

  rgw_pool pool;
  string oid;
  // 成功后再按读取路径的规则构造缓存地址。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);

  string name = normal_name(pool, oid);
  // 移除本地条目及关联的派生值，不写入对象不存在的结论。
  cache.invalidate_remove(dpp, name);

  ObjectCacheInfo info;
  // 让接收端也删除旧副本，以便下一次读取重新确认。
  r = distribute_cache(dpp, name, obj, info, INVALIDATE_OBJ, y);
  // 广播失败只记录错误，已完成的删除仍向调用者返回成功。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to distribute cache: r=" << r << dendl;
  } // not fatal

  return 0;
}

// 按本次所需字段选择缓存或回源，并避免把可能截断的数据当成全文。
int RGWSI_SysObj_Cache::read(const DoutPrefixProvider *dpp,
                             RGWSI_SysObj_Obj_GetObjState& read_state,
                             RGWObjVersionTracker *objv_tracker,
                             const rgw_raw_obj& obj,
                             bufferlist *obl, off_t ofs, off_t end,
                             ceph::real_time* pmtime, uint64_t* psize,
                             map<string, bufferlist> *attrs,
			     bool raw_attrs,
                             rgw_cache_entry_info *cache_info,
                             boost::optional<obj_version> refresh_version,
                             optional_yield y)
{
  rgw_pool pool;
  string oid;
  // 非零起点需要按偏移读，不能直接复用从头保存的缓冲区。
  if (ofs != 0) {
    // 透传原始范围和读状态，让核心层检查跨次读取的版本。
    return RGWSI_SysObj_Core::read(dpp, read_state, objv_tracker, obj, obl,
                                   ofs, end, pmtime, psize, attrs, raw_attrs,
                                   cache_info, refresh_version, y);
  }

  // 用与写入和失效相同的规则定位缓存条目。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);
  string name = normal_name(pool, oid);

  ObjectCacheInfo info;

  // 末端为零时不要求数据标志，其他末端包括负值都要求正文。
  uint32_t flags = (end != 0 ? CACHE_FLAG_DATA : 0);
  // 需要回填逻辑版本时，缺少版本的条目不能满足请求。
  if (objv_tracker)
    flags |= CACHE_FLAG_OBJV;
  // 大小和修改时间共用一个元数据标志。
  if (pmtime || psize)
    flags |= CACHE_FLAG_META;
  // 属性查询需要完整的未过滤属性集合。
  if (attrs)
    flags |= CACHE_FLAG_XATTRS;
  
  // 同时获取源条目位置和代数，供上层挂接派生缓存。
  int r = cache.get(dpp, name, info, flags, cache_info);
  // 指定了待刷新版本且它与缓存版本相同时绕过命中，重新读取。
  if (r == 0 &&
      (!refresh_version || !info.version.compare(&(*refresh_version)))) {
    // 条目本身携带错误时不交付数据。
    if (info.status < 0)
      return info.status;

    bufferlist& bl = info.data;

    bufferlist::iterator i = bl.begin();

    // 清除调用者之前的内容，命中路径复制整份缓存数据而不按末端裁剪。
    obl->clear();

    i.copy_all(*obl);
    // 将命中的逻辑版本交给调用者用于后续条件操作。
    if (objv_tracker)
      objv_tracker->read_version = info.version;
    // 从同一缓存条目按需返回时间和字节数。
    if (pmtime) {
      *pmtime = info.meta.mtime;
    }
    if (psize) {
      *psize = info.meta.size;
    }
    // 按本次请求决定是否保留非 RGW 属性。
    if (attrs) {
      if (raw_attrs) {
	*attrs = info.xattrs;
      } else {
	// 从原始属性表筛选，避免改变缓存中可供其他读取使用的内容。
	rgw_filter_attrset(info.xattrs, RGW_ATTR_PREFIX, attrs);
      }
    }
    // 返回实际复制的字节数。
    return obl->length();
  }
  // 缓存用无数据错误表示命中负条目，对外还原为对象不存在。
  if(r == -ENODATA)
    return -ENOENT;

  // if we only ask for one of mtime or size, ask for the other too so we can
  // satisfy CACHE_FLAG_META
  uint64_t size = 0;
  real_time mtime;
  // 只请求时间时用局部变量接收大小，便于缓存完整元数据。
  if (pmtime) {
    if (!psize) {
      psize = &size;
    }
  } else if (psize) {
    // 只请求大小时同样补取修改时间。
    if (!pmtime) {
      pmtime = &mtime;
    }
  }

  map<string, bufferlist> unfiltered_attrset;
  // 回源时要求原始属性，过滤仅作用于最终交付的副本。
  r = RGWSI_SysObj_Core::read(dpp, read_state, objv_tracker,
                         obj, obl, ofs, end, pmtime, psize,
			 (attrs ? &unfiltered_attrset : nullptr),
			 true, /* cache unfiltered attrs */
			 cache_info,
                         refresh_version, y);
  // 读取失败时不发布可能已经填入的部分数据。
  if (r < 0) {
    // 只缓存对象不存在的结果，版本冲突等错误留给以后重试。
    if (r == -ENOENT) { // only update ENOENT, we'd rather retry other errors
      info.status = r;
      // 写入负条目让后续查询能直接返回缺失。
      cache.put(dpp, name, info, cache_info);
    }
    return r;
  }

  // 从零开始恰好读满请求范围时，不能判断后面是否还有数据。
  if (obl->length() == end + 1) {
    /* in this case, most likely object contains more data, we can't cache it */
    // 撤销本次正文标志，其他有效字段仍可缓存。
    flags &= ~CACHE_FLAG_DATA;
  } else {
    bufferptr p(r);
    bufferlist& bl = info.data;
    bl.clear();
    bufferlist::iterator o = obl->begin();
    // 未读满范围时把返回的内容复制到候选条目。
    o.copy_all(bl);
  }

  // 以成功状态和调整后的标志描述本次取得的字段。
  info.status = 0;
  info.flags = flags;
  // 将实际读到的逻辑版本与数据一起保存。
  if (objv_tracker) {
    info.version = objv_tracker->read_version;
  }
  // 将补取的时间和大小一起写入元数据。
  if (pmtime) {
    info.meta.mtime = *pmtime;
  }
  if (psize) {
    info.meta.size = *psize;
  }
  // 调用者请求属性时缓存完整集合，再按接口要求交付。
  if (attrs) {
    info.xattrs = std::move(unfiltered_attrset);
    // 原始模式复制全表，缓存仍保有原值。
    if (raw_attrs) {
      *attrs = info.xattrs;
    } else {
      // 常规模式仅输出 RGW 属性。
      rgw_filter_attrset(info.xattrs, RGW_ATTR_PREFIX, attrs);
    }
  }
  // 回填条目并允许调用者取得本次更新后的缓存代数。
  cache.put(dpp, name, info, cache_info);
  return r;
}

// 区分对象缺失、属性缺失和缓存无法回答三种情况。
int RGWSI_SysObj_Cache::get_attr(const DoutPrefixProvider *dpp,
                                 const rgw_raw_obj& obj,
                                 const char *attr_name,
                                 bufferlist *dest,
                                 optional_yield y)
{
  rgw_pool pool;
  string oid;

  // 单属性查询与整对象读取共用缓存键。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);
  string name = normal_name(pool, oid);

  ObjectCacheInfo info;

  // 只有完整属性表才能判定某个名称确实缺失。
  uint32_t flags = CACHE_FLAG_XATTRS;

  // 此处不向调用者提供可挂接的源条目信息。
  int r = cache.get(dpp, name, info, flags, nullptr);
  // 命中后先检查对象状态再查属性名。
  if (r == 0) {
    if (info.status < 0)
      return info.status;

    auto iter = info.xattrs.find(attr_name);
    // 对象存在而指定属性不存在时返回无数据。
    if (iter == info.xattrs.end()) {
      return -ENODATA;
    }

    // 命中时以属性值的字节数作为成功返回值。
    *dest = iter->second;
    return dest->length();
  } else if (r == -ENODATA) {
    // 负条目对应对象本身不存在。
    return -ENOENT;
  }
  /* don't try to cache this one */
  // 回源只取单个值，不能据此建立完整属性缓存。
  return RGWSI_SysObj_Core::get_attr(dpp, obj, attr_name, dest, y);
}

// 将属性变更作为增量发布，保留未涉及的缓存字段。
int RGWSI_SysObj_Cache::set_attrs(const DoutPrefixProvider *dpp, 
                                  const rgw_raw_obj& obj, 
                                  map<string, bufferlist>& attrs,
                                  map<string, bufferlist> *rmattrs,
                                  RGWObjVersionTracker *objv_tracker,
                                  bool exclusive, optional_yield y)
{
  rgw_pool pool;
  string oid;
  // 预先计算成功更新和失败失效共用的地址。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);
  ObjectCacheInfo info;
  // 保存调用者提交的设置清单，核心层会另行跳过空值。
  info.xattrs = attrs;
  // 有删除清单时也要传给接收端，以便先删再设。
  if (rmattrs) {
    info.rm_xattrs = *rmattrs;
  }
  info.status = 0;
  // 增量标志使接收端不会用本次变更覆盖整张属性表。
  info.flags = CACHE_FLAG_MODIFY_XATTRS;
  // 等待底层完成创建条件、版本检查和属性修改。
  int ret = RGWSI_SysObj_Core::set_attrs(dpp, obj, attrs, rmattrs, objv_tracker, exclusive, y);
  string name = normal_name(pool, oid);
  // 只有存储成功才允许合并并传播变更。
  if (ret >= 0) {
    // 跟踪器有非零读版本时才能声明本次更新携带有效版本。
    if (objv_tracker && objv_tracker->read_version.ver) {
      info.version = objv_tracker->read_version;
      info.flags |= CACHE_FLAG_OBJV;
    }
    // 先合并本地变更并使依赖旧条目的派生值失效。
    cache.put(dpp, name, info, NULL);
    // 再通知其他网关按相同增删清单更新。
    int r = distribute_cache(dpp, name, obj, info, UPDATE_OBJ, y);
    // 通知错误不会替代属性写入的返回值。
    if (r < 0)
      ldpp_dout(dpp, 0) << "ERROR: failed to distribute cache for " << obj << dendl;
  } else {
    // 写入失败时丢弃本地旧条目，避免继续使用可能过时的状态。
    cache.invalidate_remove(dpp, name);
  }

  return ret;
}

// 完整写入成功后发布正文、属性和统计信息。
int RGWSI_SysObj_Cache::write(const DoutPrefixProvider *dpp, 
                             const rgw_raw_obj& obj,
                             real_time *pmtime,
                             map<std::string, bufferlist>& attrs,
                             bool exclusive,
                             const bufferlist& data,
                             RGWObjVersionTracker *objv_tracker,
                             real_time set_mtime,
                             optional_yield y)
{
  rgw_pool pool;
  string oid;
  // 统一缓存键，底层写入仍使用传入的原始地址。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);
  ObjectCacheInfo info;
  // 用请求中的属性和正文准备候选缓存条目。
  info.xattrs = attrs;
  info.status = 0;
  info.data = data;
  // 此路径同时提供完整属性、正文及元数据三类字段。
  info.flags = CACHE_FLAG_XATTRS | CACHE_FLAG_DATA | CACHE_FLAG_META;
  ceph::real_time result_mtime;
  // 即使调用者不取时间也要向核心层获取实际采用的修改时间。
  int ret = RGWSI_SysObj_Core::write(dpp, obj, &result_mtime, attrs,
                                     exclusive, data,
                                     objv_tracker, set_mtime, y);
  // 此处在判断写结果之前回填，调用者只能在成功时采信该时间。
  if (pmtime) {
    *pmtime = result_mtime;
  }
  // 跟踪器提供非零版本时才给候选条目标注版本。
  if (objv_tracker && objv_tracker->read_version.ver) {
    info.version = objv_tracker->read_version;
    info.flags |= CACHE_FLAG_OBJV;
  }
  // 以核心层返回的时间和本次全量数据的字节数构造统计信息。
  info.meta.mtime = result_mtime;
  info.meta.size = data.length();
  string name = normal_name(pool, oid);
  // 写结果决定发布新条目还是撤销本地旧条目。
  if (ret >= 0) {
    // 本地缓存接受更新时同步撤销依赖上一代内容的派生结果。
    cache.put(dpp, name, info, NULL);
    // 发送同一份候选数据供其他网关更新。
    int r = distribute_cache(dpp, name, obj, info, UPDATE_OBJ, y);
    // 分发失败不回滚存储，也不把成功写入改报为失败。
    if (r < 0)
      ldpp_dout(dpp, 0) << "ERROR: failed to distribute cache for " << obj << dendl;
  } else {
    // 不发布失败写入的数据，并使本地旧副本失效。
    cache.invalidate_remove(dpp, name);
  }

  return ret;
}

// 只写正文时向缓存提交有限字段，不能据此推断全部元数据。
int RGWSI_SysObj_Cache::write_data(const DoutPrefixProvider *dpp, 
                                   const rgw_raw_obj& obj,
                                   const bufferlist& data,
                                   bool exclusive,
                                   RGWObjVersionTracker *objv_tracker,
                                   optional_yield y)
{
  rgw_pool pool;
  string oid;
  // 使用与完整写入相同的对象定位规则。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);

  ObjectCacheInfo info;
  info.data = data;
  // 已知新正文的字节数，但没有取得修改时间。
  info.meta.size = data.length();
  info.status = 0;
  // 仅声明正文有效，避免把不完整的统计信息作为命中结果。
  info.flags = CACHE_FLAG_DATA;

  // 通过核心层替换正文，保留未要求修改的属性。
  int ret = RGWSI_SysObj_Core::write_data(dpp, obj, data, exclusive, objv_tracker, y);
  string name = normal_name(pool, oid);
  // 仅成功路径可发布这份新正文。
  if (ret >= 0) {
    // 已知写后版本时一并传递，避免沿用旧版号。
    if (objv_tracker && objv_tracker->read_version.ver) {
      info.version = objv_tracker->read_version;
      info.flags |= CACHE_FLAG_OBJV;
    }
    // 本地合并正文时对象缓存会撤销旧的元数据有效标志。
    cache.put(dpp, name, info, NULL);
    // 远端也按字段标志应用此次正文变更。
    int r = distribute_cache(dpp, name, obj, info, UPDATE_OBJ, y);
    // 通知出错仍保留原始正文写入结果。
    if (r < 0)
      ldpp_dout(dpp, 0) << "ERROR: failed to distribute cache for " << obj << dendl;
  } else {
    // 底层写失败后下一次读取需重新确认对象状态。
    cache.invalidate_remove(dpp, name);
  }

  return ret;
}

// 先查缓存中的统计和原始属性，缺少任一必要字段时回源。
int RGWSI_SysObj_Cache::raw_stat(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                                 uint64_t *psize, real_time *pmtime,
                                 map<string, bufferlist> *attrs,
                                 RGWObjVersionTracker *objv_tracker,
                                 optional_yield y)
{
  rgw_pool pool;
  string oid;
  // 与正文读取共用同一条目的元数据。
  normalize_pool_and_obj(obj.pool, obj.oid, pool, oid);

  string name = normal_name(pool, oid);

  uint64_t size;
  real_time mtime;

  ObjectCacheInfo info;
  // 即使上层只取大小，也按完整元数据和属性集合查询。
  uint32_t flags = CACHE_FLAG_META | CACHE_FLAG_XATTRS;
  // 请求版本时还必须能从缓存恢复逻辑版本。
  if (objv_tracker)
    flags |= CACHE_FLAG_OBJV;
  // 此次查询无需回传派生缓存所用的定位信息。
  int r = cache.get(dpp, name, info, flags, NULL);
  // 命中后沿用条目中的统计值，无需访问存储。
  if (r == 0) {
    // 条目带错时跳过所有成功输出。
    if (info.status < 0)
      return info.status;

    size = info.meta.size;
    mtime = info.meta.mtime;
    // 有跟踪器时同步恢复本次查询的版本基准。
    if (objv_tracker)
      objv_tracker->read_version = info.version;
    // 跳过回源和再次写缓存，直接交付结果。
    goto done;
  }
  // 负缓存命中时返回对象不存在。
  if (r == -ENODATA) {
    return -ENOENT;
  }
  // 一次取全统计值和未过滤属性，为后续读请求复用。
  r = RGWSI_SysObj_Core::raw_stat(dpp, obj, &size, &mtime, &info.xattrs,
                                  objv_tracker, y);
  // 回源失败时不交付局部统计值。
  if (r < 0) {
    // 对象缺失可写负缓存，其他错误不阻止下次重试。
    if (r == -ENOENT) {
      info.status = r;
      cache.put(dpp, name, info, NULL);
    }
    return r;
  }
  // 成功条目只声明这次实际取得的字段。
  info.status = 0;
  info.meta.mtime = mtime;
  info.meta.size = size;
  info.flags = CACHE_FLAG_META | CACHE_FLAG_XATTRS;
  // 有版本跟踪时补充版本标志及对应值。
  if (objv_tracker) {
    info.flags |= CACHE_FLAG_OBJV;
    info.version = objv_tracker->read_version;
  }
  // 将完整统计和属性写入缓存后再选择调用者需要的输出。
  cache.put(dpp, name, info, NULL);
done:
  // 命中与回源共用按需回填逻辑。
  if (psize)
    *psize = size;
  if (pmtime)
    *pmtime = mtime;
  // 原始属性留给外层统计接口按需筛选。
  if (attrs)
    *attrs = info.xattrs;
  return 0;
}

// 将对象地址和缓存操作交给通知服务分发。
int RGWSI_SysObj_Cache::distribute_cache(const DoutPrefixProvider *dpp, 
                                         const string& normal_name,
                                         const rgw_raw_obj& obj,
                                         ObjectCacheInfo& obj_info, int op,
                                         optional_yield y)
{
  // for testing: hold the cache notification in-flight to reproduce
  // timing-sensitive races
  if (cct->_conf->rgw_inject_delay_sec > 0) {
    if (std::string_view(cct->_conf->rgw_inject_delay_pattern) ==
        "delay_distribute_cache") {
      const double delay_sec = cct->_conf->rgw_inject_delay_sec;
      ldpp_dout(dpp, 0) << "distribute_cache: injecting delay of " << delay_sec
          << "s before notify for " << obj << dendl;
      std::this_thread::sleep_for(std::chrono::duration<double>(delay_sec));
    }
  }

  // 通知同时携带操作类型、缓存内容和接收端重建键所需的原始地址。
  RGWCacheNotifyInfo info;
  info.op = op;
  info.obj_info = obj_info;
  info.obj = obj;
  // 尚无观察通道时分发可直接返回成功，实际发送超时才改发失效通知有限重试。
  return notify_svc->distribute(dpp, normal_name, info, y);
}

// 通知服务持观察者读锁调用此处，只更新本地缓存以免再次广播。
int RGWSI_SysObj_Cache::watch_cb(const DoutPrefixProvider *dpp,
                                 uint64_t notify_id,
                                 uint64_t cookie,
                                 uint64_t notifier_id,
                                 bufferlist& bl)
{
  RGWCacheNotifyInfo info;

  try {
    auto iter = bl.cbegin();
    // 从消息体取得对象地址和操作，通知序号不参与缓存版本判断。
    decode(info, iter);
  } catch (buffer::end_of_buffer& err) {
    ldpp_dout(dpp, 0) << "ERROR: got bad notification" << dendl;
    // 消息截断时返回输入输出错误，不应用残缺变更。
    return -EIO;
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: buffer::error" << dendl;
    // 其他解码异常同样在修改缓存之前终止。
    return -EIO;
  }

  rgw_pool pool;
  string oid;
  // 接收端按原始地址重建与发送端一致的缓存键。
  normalize_pool_and_obj(info.obj.pool, info.obj.oid, pool, oid);
  string name = normal_name(pool, oid);
  
  // 根据消息操作码区分合并更新和直接失效。
  switch (info.op) {
  case UPDATE_OBJ:
    // 对象缓存按字段合并，双方都有版本且标签相同时会跳过序号更小的更新。
    cache.put(dpp, name, info.obj_info, NULL);
    break;
  case INVALIDATE_OBJ:
    // 失效只撤销本地副本，后续读取仍可回源。
    cache.invalidate_remove(dpp, name);
    break;
  default:
    ldpp_dout(dpp, 0) << "WARNING: got unknown notification op: " << info.op << dendl;
    // 未知操作不改变缓存并向通知层返回参数错误。
    return -EINVAL;
  }

  return 0;
}

// 通知通道停用时让对象缓存连同派生结果一起失效。
void RGWSI_SysObj_Cache::set_enabled(bool status)
{
  cache.set_enabled(status);
}

// 把源条目的有效性检查和派生值安装交给同一把源缓存锁保护。
bool RGWSI_SysObj_Cache::chain_cache_entry(const DoutPrefixProvider *dpp,
                                           std::initializer_list<rgw_cache_entry_info *> cache_info_entries,
                                           RGWChainedCache::Entry *chained_entry)
{
  // 任一源条目消失或代数变化都会使挂接失败。
  return cache.chain_cache_entry(dpp, cache_info_entries, chained_entry);
}

// 将派生缓存登记为全量失效的接收者。
void RGWSI_SysObj_Cache::register_chained_cache(RGWChainedCache *cc)
{
  // 注册列表由对象缓存内部的独占锁保护。
  cache.chain_cache(cc);
}

// 在派生缓存销毁前解除全量失效注册。
void RGWSI_SysObj_Cache::unregister_chained_cache(RGWChainedCache *cc)
{
  // 源缓存找到注册项后会回调派生缓存清除服务指针。
  cache.unchain_cache(cc);
}

static void cache_list_dump_helper(Formatter* f,
                                   const std::string& name,
                                   const ceph::real_time mtime,
                                   const std::uint64_t size)
{
  f->dump_string("name", name);
  f->dump_string("mtime", ceph::to_iso_8601(mtime));
  f->dump_unsigned("size", size);
}

class RGWSI_SysObj_Cache_ASocketHook : public AdminSocketHook {
  RGWSI_SysObj_Cache *svc;

  static constexpr std::string_view admin_commands[][2] = {
    { "cache list name=filter,type=CephString,req=false",
      "cache list [filter_str]: list object cache, possibly matching substrings" },
    { "cache inspect name=target,type=CephString,req=true",
      "cache inspect target: print cache element" },
    { "cache erase name=target,type=CephString,req=true",
      "cache erase target: erase element from cache" },
    { "cache zap",
      "cache zap: erase all elements from cache" }
  };

public:
    RGWSI_SysObj_Cache_ASocketHook(RGWSI_SysObj_Cache *_svc) : svc(_svc) {}

    int start();
    void shutdown();

    int call(std::string_view command, const cmdmap_t& cmdmap,
	     const bufferlist&,
	     Formatter *f,
	     std::ostream& ss,
	     bufferlist& out) override;
};

int RGWSI_SysObj_Cache_ASocketHook::start()
{
  auto admin_socket = svc->ctx()->get_admin_socket();
  for (auto cmd : admin_commands) {
    int r = admin_socket->register_command(cmd[0], this, cmd[1]);
    if (r < 0) {
      ldout(svc->ctx(), 0) << "ERROR: fail to register admin socket command (r=" << r
                           << ")" << dendl;
      return r;
    }
  }
  return 0;
}

void RGWSI_SysObj_Cache_ASocketHook::shutdown()
{
  auto admin_socket = svc->ctx()->get_admin_socket();
  admin_socket->unregister_commands(this);
}

int RGWSI_SysObj_Cache_ASocketHook::call(
  std::string_view command, const cmdmap_t& cmdmap,
  const bufferlist&,
  Formatter *f,
  std::ostream& ss,
  bufferlist& out)
{
  if (command == "cache list"sv) {
    std::optional<std::string> filter;
    if (auto i = cmdmap.find("filter"); i != cmdmap.cend()) {
      filter = boost::get<std::string>(i->second);
    }
    f->open_array_section("cache_entries");
    svc->asocket.call_list(filter, f);
    f->close_section();
    return 0;
  } else if (command == "cache inspect"sv) {
    const auto& target = boost::get<std::string>(cmdmap.at("target"));
    if (svc->asocket.call_inspect(target, f)) {
      return 0;
    } else {
      ss << "Unable to find entry "s + target + ".\n";
      return -ENOENT;
    }
  } else if (command == "cache erase"sv) {
    const auto& target = boost::get<std::string>(cmdmap.at("target"));
    if (svc->asocket.call_erase(target)) {
      return 0;
    } else {
      ss << "Unable to find entry "s + target + ".\n";
      return -ENOENT;
    }
  } else if (command == "cache zap"sv) {
    svc->asocket.call_zap();
    return 0;
  }
  return -ENOSYS;
}

RGWSI_SysObj_Cache::ASocketHandler::ASocketHandler(const DoutPrefixProvider *_dpp, RGWSI_SysObj_Cache *_svc) : dpp(_dpp), svc(_svc)
{
  hook.reset(new RGWSI_SysObj_Cache_ASocketHook(_svc));
}

RGWSI_SysObj_Cache::ASocketHandler::~ASocketHandler()
{
}

int RGWSI_SysObj_Cache::ASocketHandler::start()
{
  return hook->start();
}

void RGWSI_SysObj_Cache::ASocketHandler::shutdown()
{
  return hook->shutdown();
}

void RGWSI_SysObj_Cache::ASocketHandler::call_list(const std::optional<std::string>& filter, Formatter* f)
{
  svc->cache.for_each(
    [&filter, f] (const string& name, const ObjectCacheEntry& entry) {
      if (!filter || name.find(*filter) != name.npos) {
	cache_list_dump_helper(f, name, entry.info.meta.mtime,
                               entry.info.meta.size);
      }
    });
}

int RGWSI_SysObj_Cache::ASocketHandler::call_inspect(const std::string& target, Formatter* f)
{
  if (const auto entry = svc->cache.get(dpp, target)) {
    f->open_object_section("cache_entry");
    f->dump_string("name", target.c_str());
    entry->dump(f);
    f->close_section();
    return true;
  } else {
    return false;
  }
}

int RGWSI_SysObj_Cache::ASocketHandler::call_erase(const std::string& target)
{
  return svc->cache.invalidate_remove(dpp, target);
}

int RGWSI_SysObj_Cache::ASocketHandler::call_zap()
{
  svc->cache.invalidate_all();
  return 0;
}
