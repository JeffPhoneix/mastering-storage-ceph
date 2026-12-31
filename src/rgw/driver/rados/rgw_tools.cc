// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "auth/AuthRegistry.h"

#include "common/errno.h"
#include "librados/AioCompletionImpl.h"
#include "librados/librados_asio.h"

#include "include/stringify.h"

#include "rgw_tools.h"
#include "rgw_acl_s3.h"
#include "rgw_aio_throttle.h"
#include "rgw_asio_thread.h"
#include "rgw_compression.h"
#include "services/svc_sys_obj.h"

#define dout_subsys ceph_subsys_rgw

#define READ_CHUNK_LEN (512 * 1024)

using namespace std;

// 打开指定池，按调用参数决定是否补建，并设置命名空间与满池行为。
int rgw_init_ioctx(const DoutPrefixProvider *dpp,
                   librados::Rados *rados, const rgw_pool& pool,
                   librados::IoCtx& ioctx, bool create,
                   bool mostly_omap,
                   bool bulk)
{
  // 先尝试打开已有池，成功时跳过所有建池设置。
  int r = rados->ioctx_create(pool.name.c_str(), ioctx);
  // 只有池不存在且调用方允许创建时才发起建池。
  if (r == -ENOENT && create) {
    r = rados->pool_create(pool.name.c_str());
    // 范围错误额外提示检查放置组配置，随后仍按失败返回。
    if (r == -ERANGE) {
      ldpp_dout(dpp, 0)
        << __func__
        << " ERROR: librados::Rados::pool_create returned " << cpp_strerror(-r)
        << " (this can be due to a pool or placement group misconfiguration, e.g."
        << " pg_num < pgp_num or mon_max_pg_per_osd exceeded)"
        << dendl;
    }
    // 并发建池可能已抢先成功，重名时继续尝试打开。
    if (r < 0 && r != -EEXIST) {
      return r;
    }

    // 必须重新取得池上下文，建池成功本身不能用于对象操作。
    r = rados->ioctx_create(pool.name.c_str(), ioctx);
    if (r < 0) {
      return r;
    }

    // 将新打开的池标记为网关应用使用。
    r = ioctx.application_enable(pg_pool_t::APPLICATION_NAME_RGW, false);
    // 兼容不支持应用标记的集群，其他失败向上传递。
    if (r < 0 && r != -EOPNOTSUPP) {
      return r;
    }

    // 仅为以对象映射为主的池尝试调整两个参数。
    if (mostly_omap) {
      // set pg_autoscale_bias
      // 从网关配置取自动伸缩偏置并提交给监视器。
      float bias = g_conf().get_val<double>("rgw_rados_pool_autoscale_bias");
      int r = rados->mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" +
	pool.name + "\", \"var\": \"pg_autoscale_bias\", \"val\": \"" +
	stringify(bias) + "\"}",
	{}, NULL, NULL);
      // 偏置设置失败只记录警告，仍继续设置恢复优先级。
      if (r < 0) {
	ldpp_dout(dpp, 10) << __func__ << " warning: failed to set pg_autoscale_bias on "
		 << pool.name << dendl;
      }
      // set recovery_priority
      // 独立读取恢复优先级，前一个命令不会替它赋值。
      int p = g_conf().get_val<uint64_t>("rgw_rados_pool_recovery_priority");
      r = rados->mon_command(
	"{\"prefix\": \"osd pool set\", \"pool\": \"" +
	pool.name + "\", \"var\": \"recovery_priority\", \"val\": \"" +
	stringify(p) + "\"}",
	{}, NULL, NULL);
      // 调优失败不撤销已经创建的池。
      if (r < 0) {
	ldpp_dout(dpp, 10) << __func__ << " warning: failed to set recovery_priority on "
		 << pool.name << dendl;
      }
    }
    // 大容量标志与对象映射优化相互独立。
    if (bulk) {
      // set bulk
      int r = rados->mon_command(
        "{\"prefix\": \"osd pool set\", \"pool\": \"" +
        pool.name + "\", \"var\": \"bulk\", \"val\": \"true\"}",
        {}, NULL, NULL);
      // 设置大容量属性失败仍可继续使用池。
      if (r < 0) {
        ldpp_dout(dpp, 10) << __func__ << " warning: failed to set 'bulk' on "
                 << pool.name << dendl;
      }
    }
  // 未进入建池分支的打开错误原样传回。
  } else if (r < 0) {
    return r;
  }
  // 非空命名空间必须写入上下文，避免同名对象落到默认空间。
  if (!pool.ns.empty()) {
    ioctx.set_namespace(pool.ns);
  }
  // at pool quota, never block waiting for space - we want to error immediately
  // 池满时让请求尽快得到错误，避免一直占用网关请求资源。
  ioctx.set_pool_full_try();
  return 0;
}

// 将物理对象、池上下文和定位键绑定为可提交操作的引用。
int rgw_get_rados_ref(const DoutPrefixProvider* dpp, librados::Rados* rados,
		      rgw_raw_obj obj, rgw_rados_ref* ref)
{
  // 先接管对象名，后续打开失败时不能使用这份半初始化引用。
  ref->obj = std::move(obj);

  // 允许池缺失时创建，普通条带不启用对象映射专用调优。
  int r = rgw_init_ioctx(dpp, rados, ref->obj.pool,
			 ref->ioctx, true, false);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: creating ioctx (pool=" << ref->obj.pool
        << "); r=" << r << dendl;
    return r;
  }

  // 以清单给出的定位键决定对象放置，不能只保留对象名。
  ref->ioctx.locator_set_key(ref->obj.loc);
  return 0;
}

// 为指定对象注册监听，成功后通过句柄标识这次注册。
int rgw_rados_ref::watch(const DoutPrefixProvider* dpp, uint64_t* handle,
                         librados::WatchCtx2* ctx, optional_yield y)
{
  // 有协程时挂起等待注册完成，通知回调由调用方提供。
  if (y) {
    auto& yield = y.get_yield_context();
    boost::system::error_code ec;
    // 将监听句柄输出地址和回调上下文交给异步接口。
    librados::async_watch(yield.get_executor(), ioctx, obj.oid,
                          handle, ctx, 0, yield[ec]);
    // 把完成错误转换成网关使用的返回码。
    return ceph::from_error_code(ec);
  } else {
    maybe_warn_about_blocking(dpp);
    // 无协程时同步等待注册结果。
    return ioctx.watch2(obj.oid, handle, ctx);
  }
}

// 使用注册时取得的句柄解除监听。
int rgw_rados_ref::unwatch(const DoutPrefixProvider* dpp, uint64_t handle,
                           optional_yield y)
{
  // 协程等待解除完成后才向调用者返回状态。
  if (y) {
    auto& yield = y.get_yield_context();
    boost::system::error_code ec;
    librados::async_unwatch(yield.get_executor(), ioctx, handle, yield[ec]);
    return ceph::from_error_code(ec);
  } else {
    maybe_warn_about_blocking(dpp);
    // 无协程时直接按句柄同步注销。
    return ioctx.unwatch2(handle);
  }
}

// 以静态对象的地址表示仅更新数据，内容是否为空不参与判断。
map<string, bufferlist>* no_change_attrs() {
  static map<string, bufferlist> no_change;
  return &no_change;
}

// 经系统对象服务写入数据，属性参数决定是否同时替换属性。
int rgw_put_system_obj(const DoutPrefixProvider *dpp, RGWSI_SysObj* svc_sysobj,
                       const rgw_pool& pool, const string& oid, bufferlist& data, bool exclusive,
                       RGWObjVersionTracker *objv_tracker, real_time set_mtime, optional_yield y, const map<string, bufferlist> *pattrs)
{
  map<string,bufferlist> no_attrs;
  // 空指针转为空属性表，仍走带属性的完整写入路径。
  if (!pattrs) {
    pattrs = &no_attrs;
  }

  rgw_raw_obj obj(pool, oid);

  // 按池和对象名取得系统对象操作入口。
  auto sysobj = svc_sysobj->get_obj(obj);
  int ret;

  // 按指针身份识别保留属性的哨兵，普通空表不会命中它。
  if (pattrs != no_change_attrs()) {
    // 将版本条件、独占开关、修改时间及属性一起交给完整写操作。
    ret = sysobj.wop()
      .set_objv_tracker(objv_tracker)
      .set_exclusive(exclusive)
      .set_mtime(set_mtime)
      .set_attrs(*pattrs)
      .write(dpp, data, y);
  } else {
    // write_data 只向后端转交独占和版本条件，操作上设置的修改时间不会传下去。
    ret = sysobj.wop()
      .set_objv_tracker(objv_tracker)
      .set_exclusive(exclusive)
      .set_mtime(set_mtime)
      .write_data(dpp, data, y);
  }

  return ret;
}

// 查询系统对象属性、时间及字节数，此实现没有向下传递版本跟踪器。
int rgw_stat_system_obj(const DoutPrefixProvider *dpp, RGWSI_SysObj* svc_sysobj,
                        const rgw_pool& pool, const std::string& key,
                        RGWObjVersionTracker *objv_tracker,
			real_time *pmtime, uint64_t *psize, optional_yield y,
			std::map<std::string, bufferlist> *pattrs)
{
  rgw_raw_obj obj(pool, key);
  // 通过系统对象服务定位目标，避免为查询状态读取整份正文。
  auto sysobj = svc_sysobj->get_obj(obj);
  // 绑定可选输出位置后执行状态查询。
  return sysobj.rop()
               .set_attrs(pattrs)
               .set_last_mod(pmtime)
               .set_obj_size(psize)
               .stat(y, dpp);
}


// 读取系统对象正文，并按需返回属性、时间与缓存关联信息。
int rgw_get_system_obj(RGWSI_SysObj* svc_sysobj, const rgw_pool& pool, const string& key, bufferlist& bl,
                       RGWObjVersionTracker *objv_tracker, real_time *pmtime, optional_yield y,
                       const DoutPrefixProvider *dpp, map<string, bufferlist> *pattrs,
                       rgw_cache_entry_info *cache_info,
		       boost::optional<obj_version> refresh_version, bool raw_attrs)
{
  const rgw_raw_obj obj(pool, key);
  // 从同一对象入口创建读操作，使缓存与底层访问共用参数。
  auto sysobj = svc_sysobj->get_obj(obj);
  auto rop = sysobj.rop();
  // 同时传入版本跟踪、原始属性开关及期望刷新的版本。
  return rop.set_attrs(pattrs)
            .set_last_mod(pmtime)
            .set_objv_tracker(objv_tracker)
            .set_raw_attrs(raw_attrs)
            .set_cache_info(cache_info)
            .set_refresh_version(refresh_version)
            .read(dpp, &bl, y);
}

// 通过系统对象写接口删除指定池中的对象。
int rgw_delete_system_obj(const DoutPrefixProvider *dpp,
                          RGWSI_SysObj *sysobj_svc, const rgw_pool& pool, const string& oid,
                          RGWObjVersionTracker *objv_tracker, optional_yield y)
{
  // 删除目标由池和对象名共同确定。
  auto sysobj = sysobj_svc->get_obj(rgw_raw_obj{pool, oid});
  rgw_raw_obj obj(pool, oid);
  // 把可选版本条件传给删除操作，冲突由下层报告。
  return sysobj.wop()
               .set_objv_tracker(objv_tracker)
               .remove(dpp, y);
}

// 执行单对象复合读，协程与同步分支的聚合输出处理不同。
int rgw_rados_operate(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                      librados::ObjectReadOperation&& op, bufferlist* pbl,
                      optional_yield y, int flags, const jspan_context* trace_info,
                      version_t* pver)
{
  // given a yield_context, call async_operate() to yield the coroutine instead
  // of blocking
  // 有协程时在关联执行器上等待异步结果。
  if (y) {
    auto& yield = y.get_yield_context();
    auto ex = yield.get_executor();
    boost::system::error_code ec;
    // 将读操作移交异步接口，恢复时一并取得版本和聚合缓冲。
    auto [ver, bl] = librados::async_operate(ex, ioctx, oid, std::move(op),
                                             flags, trace_info, yield[ec]);
    // 仅在调用方需要时移出聚合读结果。
    if (pbl) {
      *pbl = std::move(bl);
    }
    // 版本可独立于数据缓冲返回，使用前仍应检查错误码。
    if (pver) {
      *pver = ver;
    }
    // 将异步错误值转换成负数返回。
    return -ec.value();
  }
  maybe_warn_about_blocking(dpp);
  // 同步分支给聚合输出传空指针，子操作可另有各自的输出位置。
  int r = ioctx.operate(oid, &op, nullptr, flags);
  // 需要版本时从已执行操作的上下文取最后版本。
  if (pver) {
    *pver = ioctx.get_last_version();
  }
  return r;
}

// 等待单个复合写返回，头写可取回版本供索引更新使用。
int rgw_rados_operate(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                      librados::ObjectWriteOperation&& op, optional_yield y,
		      int flags, const jspan_context* trace_info, version_t* pver)
{
  // 有协程时只挂起当前协程，直到写完成后恢复。
  if (y) {
    auto& yield = y.get_yield_context();
    auto ex = yield.get_executor();
    boost::system::error_code ec;
    // 操作移交给异步接口，标志与追踪上下文随请求传递。
    version_t ver = librados::async_operate(ex, ioctx, oid, std::move(op),
                                            flags, trace_info, yield[ec]);
    // 仅在调用者提供地址时复制返回的版本号。
    if (pver) {
      *pver = ver;
    }
    // 通过负错误码向上层报告失败，版本值不能替代结果检查。
    return -ec.value();
  }
  maybe_warn_about_blocking(dpp);
  // 无协程时同步执行相同的复合写。
  int r = ioctx.operate(oid, &op, flags, trace_info);
  // 同步路径从池上下文读取最后版本供调用者使用。
  if (pver) {
    *pver = ioctx.get_last_version();
  }
  return r;
}

// 向对象监听者发送通知并按毫秒超时等待回复。
int rgw_rados_notify(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                     bufferlist& bl, uint64_t timeout_ms, bufferlist* pbl,
                     optional_yield y)
{
  // 有协程时通过其执行器接收通知结果。
  if (y) {
    auto& yield = y.get_yield_context();
    boost::system::error_code ec;
    // 异步接口同时返回版本和回复，此处只向外提供回复。
    auto [ver, reply] = librados::async_notify(
        yield.get_executor(), ioctx, oid, bl, timeout_ms, yield[ec]);
    // 允许调用方忽略回复内容而只检查状态。
    if (pbl) {
      *pbl = std::move(reply);
    }
    return -ec.value();
  }
  maybe_warn_about_blocking(dpp);
  // 同步分支直接传入超时和可选回复缓冲。
  return ioctx.notify2(oid, bl, timeout_ms, pbl);
}

// 从有序属性表中提取连续的指定前缀区间。
void rgw_filter_attrset(map<string, bufferlist>& unfiltered_attrset, const string& check_prefix,
                        map<string, bufferlist> *attrset)
{
  // 先清空输出，调用者应提供与输入分离的属性表。
  attrset->clear();
  map<string, bufferlist>::iterator iter;
  // 从可能匹配的第一个键起向后扫描，跳过字典序更小的键。
  for (iter = unfiltered_attrset.lower_bound(check_prefix);
       iter != unfiltered_attrset.end(); ++iter) {
    // 遇到首个不匹配的键即可停止，后续不会重新出现同一前缀。
    if (!boost::algorithm::starts_with(iter->first, check_prefix))
      break;
    // 保留完整属性名及其二进制值。
    (*attrset)[iter->first] = iter->second;
  }
}

// 用指定结果主动触发完成对象的回调，供外层自行结束异步操作。
void rgw_complete_aio_completion(librados::AioCompletion* c, int r) {
  auto pc = c->pc;
  // 构造回调时增持底层引用，允许用户回调释放自己持有的引用。
  librados::CB_AioCompleteAndSafe cb(pc);
  // 先在锁内公布结果，再解锁调用已注册的回调，最后唤醒等待者并归还引用。
  cb(r);
}

// 检查配置允许的监视器认证方法和连接模式是否全部安全。
bool rgw_check_secure_mon_conn(const DoutPrefixProvider *dpp)
{
  AuthRegistry reg(dpp->get_cct());

  // 先刷新认证配置，避免只依据注册表初始值判断。
  reg.refresh_config();

  std::vector<uint32_t> methods;
  std::vector<uint32_t> modes;

  // 只枚举监视器对应的候选方法与模式，不探测具体连接。
  reg.get_supported_methods(CEPH_ENTITY_TYPE_MON, &methods, &modes);
  ldpp_dout(dpp, 20) << __func__ << "(): auth registry supported: methods=" << methods << " modes=" << modes << dendl;

  // 任一可选认证方法不安全就立即返回否。
  for (auto method : methods) {
    if (!reg.is_secure_method(method)) {
      ldpp_dout(dpp, 20) << __func__ << "(): method " << method << " is insecure" << dendl;
      return false;
    }
  }

  // 认证方法全部通过后还要逐项核对传输模式。
  for (auto mode : modes) {
    if (!reg.is_secure_mode(mode)) {
      ldpp_dout(dpp, 20) << __func__ << "(): mode " << mode << " is insecure" << dendl;
      return false;
    }
  }

  // 两轮均未发现不安全选项就通过，空列表也不会触发拒绝。
  return true;
}

int rgw_clog_warn(librados::Rados* h, const string& msg)
{
  string cmd =
    "{"
      "\"prefix\": \"log\", "
      "\"level\": \"warn\", "
      "\"logtext\": [\"" + msg + "\"]"
    "}";

  return h->mon_command(std::move(cmd), {}, nullptr, nullptr);
}

// 使用池游标分页枚举物理对象，不经过桶索引的名字列表。
int rgw_list_pool(const DoutPrefixProvider *dpp,
		  librados::IoCtx& ioctx,
		  uint32_t max,
		  const rgw::AccessListFilter& filter,
		  std::string& marker,
		  std::vector<string> *oids,
		  bool *is_truncated)
{
  librados::ObjectCursor oc;
  // 游标解析失败时拒绝请求，避免静默从头重列。
  if (!oc.from_str(marker)) {
    ldpp_dout(dpp, 10) << "failed to parse cursor: " << marker << dendl;
    return -EINVAL;
  }
  librados::NObjectIterator iter;
  try {
    // 从指定游标开始遍历，初始化异常转换为网关错误码。
    iter = ioctx.nobjects_begin(oc);
  } catch (const std::system_error& e) {
    ldpp_dout(dpp, 1) << "rgw_list_pool: Failed to begin iteration of pool "
		      << ioctx.get_pool_name() << " with error "
		      << e.what() << dendl;
    return ceph::from_error_code(e.code());
  }
  /// Pool_iterate
  // 起始位置已经到尾部时返回对象不存在。
  if (iter == ioctx.nobjects_end())
    return -ENOENT;

  try {
    // 上限按输出容器总数计算，被过滤的条目不占名额。
    for (; oids->size() < max && iter != ioctx.nobjects_end(); ++iter) {
      string oid = iter->get_oid();
      ldpp_dout(dpp, 20) << "RGWRados::pool_iterate: got " << oid << dendl;

      // fill it in with initial values; we may correct later
      // 过滤器可同时改写输出名，返回假时跳到下一物理对象。
      if (filter && !filter(oid, oid))
	continue;

      // 将过滤后的名称追加到调用方已有结果。
      oids->push_back(oid);
    }
  // 中途异常会保留已经追加的条目，但不会执行下方游标更新。
  } catch (const std::system_error& e) {
    ldpp_dout(dpp, 1) << "rgw_list_pool: Failed iterating pool "
		      << ioctx.get_pool_name() << " with error "
		      << e.what() << dendl;
    return ceph::from_error_code(e.code());
  }

  // 返回下一个待访问位置，供下一页继续。
  marker = iter.get_cursor().to_str();
  // 截断标记只说明还有物理条目，后续仍可能全部被过滤。
  if (is_truncated)
    *is_truncated = (iter != ioctx.nobjects_end());

  // 返回输出容器的总条数。
  return oids->size();
}
