// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <coroutine>
#include <functional>
#include <string>
#include <string_view>

#include <boost/asio/deferred.hpp>
#include <boost/asio/async_result.hpp>

#include <boost/asio/experimental/co_composed.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/errc.hpp>

#include <fmt/format.h>

#include "include/types.h"
#include "include/ceph_hash.h"

#include "include/neorados/RADOS.hpp"

#include "common/ceph_time.h"
#include "common/dout.h"

#include "osd/osd_types.h"

#include "rgw_common.h"
#include "rgw_obj_types.h"
#include "rgw_pool_types.h"

class RGWSI_SysObj;

class RGWRados;
struct RGWObjVersionTracker;
class optional_yield;

struct obj_version;

// 打开池并设置命名空间，默认不建池，后两个开关仅在建池路径使用。
int rgw_init_ioctx(const DoutPrefixProvider *dpp,
                   librados::Rados *rados, const rgw_pool& pool,
                   librados::IoCtx& ioctx,
                   bool create = false,
                   bool mostly_omap = false,
                   bool bulk = false);

// 负一表示未指定分片，不能用作实际分片下标。
#define RGW_NO_SHARD -1

// 小规模分片使用较小的素数作为第一层模数。
#define RGW_SHARDS_PRIME_0 7877
// 较大模数同时决定支持的最大分片数。
#define RGW_SHARDS_PRIME_1 65521

// 分段上传元对象名使用的公共后缀。
extern const std::string MP_META_SUFFIX;

// 返回分片散列规则支持的上限。
inline int rgw_shards_max()
{
  return RGW_SHARDS_PRIME_1;
}

// only called by rgw_shard_id and rgw_bucket_shard_index
// 按分片规模选择中间模数，再映射到从零开始的有效下标。
static inline int rgw_shards_mod(unsigned hval, int max_shards)
{
  // 非正分片数没有可用下标，避免对零取余。
  if (max_shards <= 0) {
    return -1;
  // 较小规模沿用原有映射，切换模数会改变键的归属。
  } else if (max_shards <= RGW_SHARDS_PRIME_0) {
    return hval % RGW_SHARDS_PRIME_0 % max_shards;
  } else {
    // 较大规模需要更宽的中间范围才能覆盖高编号分片。
    return hval % RGW_SHARDS_PRIME_1 % max_shards;
  }
}

// used for logging and tagging
// 日志和标记按完整键字节散列后套用分片规则。
inline int rgw_shard_id(const std::string& key, int max_shards)
{
  return rgw_shards_mod(ceph_str_hash_linux(key.c_str(), key.size()),
			max_shards);
}

// 按键散列值直接对正分片数取余，可同时返回分片编号。
void rgw_shard_name(const std::string& prefix, unsigned max_shards, const std::string& key, std::string& name, int *shard_id);
// 先异或分区名和键的散列值，再生成带前缀的分片名。
void rgw_shard_name(const std::string& prefix, unsigned max_shards, const std::string& section, const std::string& key, std::string& name);
// 已知编号时直接把十进制编号接到前缀后。
void rgw_shard_name(const std::string& prefix, unsigned shard_id, std::string& name);

// 写系统对象，空属性指针与专用的保留属性哨兵含义不同。
int rgw_put_system_obj(const DoutPrefixProvider *dpp, RGWSI_SysObj* svc_sysobj,
                       const rgw_pool& pool, const std::string& oid,
                       bufferlist& data, bool exclusive,
                       RGWObjVersionTracker *objv_tracker,
                       real_time set_mtime, optional_yield y,
                       const std::map<std::string, bufferlist> *pattrs = nullptr);
// 读取系统对象，允许指定刷新版本并取得缓存依赖信息。
int rgw_get_system_obj(RGWSI_SysObj* svc_sysobj, const rgw_pool& pool,
                       const std::string& key, bufferlist& bl,
                       RGWObjVersionTracker *objv_tracker, real_time *pmtime,
                       optional_yield y, const DoutPrefixProvider *dpp,
                       std::map<std::string, bufferlist> *pattrs = nullptr,
                       rgw_cache_entry_info *cache_info = nullptr,
		       boost::optional<obj_version> refresh_version = boost::none,
                       bool raw_attrs=false);
// 删除时向系统对象服务传入可选版本条件。
int rgw_delete_system_obj(const DoutPrefixProvider *dpp,
                          RGWSI_SysObj *sysobj_svc, const rgw_pool& pool, const std::string& oid,
                          RGWObjVersionTracker *objv_tracker, optional_yield y);
// 查询系统对象状态，当前实现没有使用签名中的版本跟踪器。
int rgw_stat_system_obj(const DoutPrefixProvider *dpp, RGWSI_SysObj* svc_sysobj,
                        const rgw_pool& pool, const std::string& key,
                        RGWObjVersionTracker *objv_tracker,
                        real_time *pmtime, uint64_t *psize, optional_yield y,
                        std::map<std::string, bufferlist> *pattrs = nullptr);

// 按扩展名借用类型字符串，未命中时返回空视图。
std::string_view rgw_find_mime_by_ext(std::string_view ext);

// 以匹配前缀的完整键值覆盖独立输出表。
void rgw_filter_attrset(std::map<std::string, bufferlist>& unfiltered_attrset, const std::string& check_prefix,
                        std::map<std::string, bufferlist> *attrset);

/// perform the rados operation, using the yield context when given
// 复合读可返回对象版本，聚合缓冲仅由协程分支赋值。
int rgw_rados_operate(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                      librados::ObjectReadOperation&& op, bufferlist* pbl,
                      optional_yield y, int flags = 0, const jspan_context* trace_info = nullptr,
                      version_t* pver = nullptr);
// 等待复合写结果，按需输出对象版本。
int rgw_rados_operate(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                      librados::ObjectWriteOperation&& op, optional_yield y,
		      int flags = 0, const jspan_context* trace_info = nullptr,
                      version_t* pver = nullptr);
// 通知超时以毫秒计，调用者可不接收回复内容。
int rgw_rados_notify(const DoutPrefixProvider *dpp, librados::IoCtx& ioctx, const std::string& oid,
                     bufferlist& bl, uint64_t timeout_ms, bufferlist* pbl,
                     optional_yield y);

// 将物理对象地址与已设置定位键的池上下文配对使用。
struct rgw_rados_ref {
  // 保存池、命名空间及定位键等操作环境。
  librados::IoCtx ioctx;
  // 物理对象包含后续每次提交使用的对象名。
  rgw_raw_obj obj;


  // 用绑定的对象名执行读操作并传递可选协程。
  int operate(const DoutPrefixProvider* dpp, librados::ObjectReadOperation&& op,
	      bufferlist* pbl, optional_yield y, int flags = 0) {
    return rgw_rados_operate(dpp, ioctx, obj.oid, std::move(op), pbl, y, flags);
  }

  // 使用同一池上下文等待复合写结果。
  int operate(const DoutPrefixProvider* dpp, librados::ObjectWriteOperation&& op,
	      optional_yield y, int flags = 0) {
    return rgw_rados_operate(dpp, ioctx, obj.oid, std::move(op), y, flags);
  }

  // 提交失败不会触发完成回调，提交成功时回调可能在本函数返回前就已执行。
  int aio_operate(librados::AioCompletion* c,
		  librados::ObjectWriteOperation* op) {
    return ioctx.aio_operate(obj.oid, c, op);
  }

  // 异步读调用者须让输出缓冲保持有效直到完成。
  int aio_operate(librados::AioCompletion* c, librados::ObjectReadOperation* op,
		  bufferlist *pbl) {
    return ioctx.aio_operate(obj.oid, c, op, pbl);
  }

  // 注册对象监听，输出句柄用于日后注销。
  int watch(const DoutPrefixProvider* dpp, uint64_t* handle,
            librados::WatchCtx2* ctx, optional_yield y);

  // 解除注册后仍可能有在途回调，通知服务另用 watch_flush 等待它们退出。
  int unwatch(const DoutPrefixProvider* dpp, uint64_t handle, optional_yield y);

  // 对当前对象发通知并等待回复或超时。
  int notify(const DoutPrefixProvider* dpp, bufferlist& bl, uint64_t timeout_ms,
	     bufferlist* pbl, optional_yield y) {
    return rgw_rados_notify(dpp, ioctx, obj.oid, bl, timeout_ms, pbl, y);
  }

  // 用通知编号与监听标识将回复关联到原通知。
  void notify_ack(uint64_t notify_id, uint64_t cookie, bufferlist& bl) {
    ioctx.notify_ack(obj.oid, notify_id, cookie, bl);
  }
};

inline std::ostream& operator <<(std::ostream& m, const rgw_rados_ref& ref) {
  return m << ref.obj;
}

// 从物理地址打开池并设置定位键，成功后引用才可用。
int rgw_get_rados_ref(const DoutPrefixProvider* dpp, librados::Rados* rados,
		      rgw_raw_obj obj, rgw_rados_ref* ref);



// 初始化扩展名映射，类型文件缺失不会阻止启动。
int rgw_tools_init(const DoutPrefixProvider *dpp, CephContext *cct);
// 释放映射后，先前取得的字符串视图不能再使用。
void rgw_tools_cleanup();

/// Complete an AioCompletion. To return error values or otherwise
/// satisfy the caller. Useful for making complicated asynchronous
/// calls and error handling.
// 用调用者提供的结果结束一次异步完成通知。
void rgw_complete_aio_completion(librados::AioCompletion* c, int r);

/// This returns a static, non-NULL pointer, recognized only by
/// rgw_put_system_obj(). When supplied instead of the attributes, the
/// attributes will be unmodified.
///
// (Currently providing nullptr will wipe all attributes.)

// 仅以此固定地址请求保留原属性，不应修改返回的共享表。
std::map<std::string, ceph::buffer::list>* no_change_attrs();

// 检查本地配置允许的监视器连接选项，供配置键服务判断。
bool rgw_check_secure_mon_conn(const DoutPrefixProvider *dpp);
int rgw_clog_warn(librados::Rados* h, const std::string& msg);

// 按物理游标分页，过滤后追加到结果容器并返回容器大小。
int rgw_list_pool(const DoutPrefixProvider *dpp,
		  librados::IoCtx& ioctx,
		  uint32_t max,
		  const rgw::AccessListFilter& filter,
		  std::string& marker,
		  std::vector<std::string> *oids,
		  bool *is_truncated);

// Asio's co_compse generates spurious warnings when compiled with
// -O0. the 'mismatched' `operator new` calls directly into the
// matching `operator new`, returning its result.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
namespace rgw {
// 用标签类型选择面向对象映射负载的池配置。
struct mostly_omap_t {};
// 调用方传此常量启用对应重载。
inline constexpr mostly_omap_t mostly_omap;

// 创建标签允许查池失败时按缺失原因决定是否补建。
struct create_t {};
// 用此常量区别只查池和允许建池的接口。
inline constexpr create_t create;

// 依次向监视器提交自动伸缩偏置与恢复优先级设置。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code)> CompletionToken>
auto set_mostly_omap(const DoutPrefixProvider* dpp,
		     neorados::RADOS& rados, std::string name,
		     CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 将两个异步命令组合为一次错误码回调。
  return asio::async_initiate<CompletionToken, void(sys::error_code)>
    (asio::experimental::co_composed<void(sys::error_code)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, std::string name) -> void {
       try {
	 // 让取消在协程等待点以异常方式传播。
	 state.throw_if_cancelled(true);
	 try {
	   // set pg_autoscale_bias
	   // 从当前集群配置读取对象映射池的伸缩偏置。
	   auto bias = rados.cct()->_conf.get_val<double>(
	     "rgw_rados_pool_autoscale_bias");
	   std::vector<std::string> biascommand{
	     {fmt::format(R"({{"prefix": "osd pool set", "pool": "{}", )"
			  R"("var": "pg_autoscale_bias", "val": "{}"}})",
			  name, bias)}
	   };
	   // 等待第一条命令成功后才继续配置恢复优先级。
	   co_await rados.mon_command(std::move(biascommand), {}, nullptr,
				      nullptr, asio::deferred);
	 } catch (const std::exception& e) {
	   ldpp_dout(dpp, 2)
	     << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	     << "mon_command to set "
	     <<  "autoscale bias failed with error: "
	     << e.what() << dendl;
	   // 偏置设置失败时保留原异常，跳过第二条命令。
	   throw;
	 }
	 try {
	   // set recovery_priority
	   // 单独读取恢复优先级，用于构造下一条监视器请求。
	   auto p = rados.cct()->_conf.get_val<uint64_t>(
	     "rgw_rados_pool_recovery_priority");
	   std::vector<std::string> recoverycommand{
	     {fmt::format(R"({{"prefix": "osd pool set", "pool": "{}", )"
			  R"("var": "recovery_priority": "{}"}})",
			  name, p)}
	   };
	   // 等待第二项设置结果，失败不会撤销前面的偏置设置。
	   co_await rados.mon_command(std::move(recoverycommand), {}, nullptr,
				      nullptr, asio::deferred);
	 } catch (const std::exception& e) {
	   ldpp_dout(dpp, 2)
	     << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	     << "mon_command to set recovery priority failed with error: "
	     << e.what() << dendl;
	   // 记录失败位置后再向外传播异常。
	   throw;
	 }
	 // 两条命令均完成后才报告成功。
	 co_return sys::error_code{};
       } catch (const sys::system_error& e) {
	 ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
			    << ": " << e.what() << dendl;
	 // 将捕获的系统错误作为组合操作的完成结果。
	 co_return e.code();
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(name));
}

// 异步创建池，只有本次实际创建成功才继续启用网关应用。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code)> CompletionToken>
auto create_pool(const DoutPrefixProvider* dpp, neorados::RADOS& rados,
		 std::string name, CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 组合创建与应用标记操作，调用者只接收一个完成结果。
  return asio::async_initiate<CompletionToken, void(sys::error_code)>
    (asio::experimental::co_composed<void(sys::error_code)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, std::string name) -> void {
       try {
	 // 将等待期间的取消纳入异常处理路径。
	 state.throw_if_cancelled(true);
	 try {
	   // 保留池名供下一步启用应用时使用。
	   co_await rados.create_pool(std::string(name), std::nullopt,
				      asio::deferred);
	 } catch (const sys::system_error& e) {
	   // 参数越界时补充放置组配置提示后继续抛出。
	   if (e.code() == sys::errc::result_out_of_range) {
	     ldpp_dout(dpp, 0)
	       << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	       << "ERROR: RADOS::create_pool failed with " << e.what()
	       << " (this can be due to a pool or placement group "
	       << "misconfiguration, e.g. pg_num < pgp_num or "
	       << "mon_max_pg_per_osd exceeded)" << dendl;
	     throw;
	   // 并发建池导致的重名按成功返回，跳过下方应用标记。
	   } else if (e.code() == sys::errc::file_exists) {
	     co_return sys::error_code{};
	   } else {
	     ldpp_dout(dpp, 2)
	       << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	       << "RADOS::create_pool failed with error: " << e.what() << dendl;
	     // 其他建池错误不能按已有池处理。
	     throw;
	   }
	 } catch (const std::exception& e) {
	   ldpp_dout(dpp, 2)
	     << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	     << "RADOS::create_pool failed with error: " << e.what() << dendl;
	   // 未分类异常交由外层统一转换。
	   throw;
	 }
	 // 创建成功后为该池启用网关应用，失败时不会在这里删除新池。
	 co_await rados.enable_application(std::move(name),
					   pg_pool_t::APPLICATION_NAME_RGW,
					   false, asio::deferred);
	 co_return sys::error_code{};
       } catch (const std::system_error& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 保留系统异常携带的错误码。
	 co_return e.code();
       } catch (const std::exception& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 其他标准异常统一通过输入输出错误结束请求。
	 co_return sys::error_code{EIO, sys::generic_category()};
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(name));
}

// 将普通建池与对象映射池调优串成一次异步操作。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code)> CompletionToken>
auto create_pool(const DoutPrefixProvider* dpp, neorados::RADOS& rados,
		 std::string name, mostly_omap_t, CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 组合操作复用集群执行器和调用者的完成令牌。
  return asio::async_initiate<CompletionToken, void(sys::error_code)>
    (asio::experimental::co_composed<void(sys::error_code)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, std::string name) -> void {
       try {
	 // 在等待建池和调优时允许取消抛出异常。
	 state.throw_if_cancelled(true);
	 // 先确认池存在，失败时不会继续调优。
	 co_await create_pool(dpp, rados, name, asio::deferred);
	 // 即使建池因重名按成功返回，也会尝试调整已有池。
	 co_await set_mostly_omap(dpp, rados, std::move(name), asio::deferred);
	 co_return sys::error_code{};
       } catch (const std::system_error& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 将建池或调优的系统错误传给完成方。
	 co_return e.code();
       } catch (const std::exception& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 无具体系统错误码时按输入输出错误报告。
	 co_return sys::error_code{EIO, sys::generic_category()};
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(name));
}

// 只查询已有池，完成时同时返回错误码与操作上下文。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, neorados::IOContext)> CompletionToken>
auto init_iocontext(const DoutPrefixProvider* dpp,
		    neorados::RADOS& rados, rgw_pool pool,
		    CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 将异步查到的池编号组装成可供调用方使用的上下文。
  return asio::async_initiate<CompletionToken, void(sys::error_code, R::IOContext)>
    (asio::experimental::co_composed<void(sys::error_code, R::IOContext)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, rgw_pool pool) -> void {
       try {
	 // 取消时按等待点异常路径结束查询。
	 state.throw_if_cancelled(true);
	 R::IOContext ioc;
	 try {
	   // 名称查找成功后才设置数值池编号。
	   ioc.set_pool(co_await rados.lookup_pool(pool.name, asio::deferred));
	 } catch (const std::exception& e) {
	   ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	     << "RADOS::lookup_pool failed with error: " << e.what() << dendl;
	   // 查找失败直接传播，此重载没有建池逻辑。
	   throw;
	 }
	 // 使用请求指定的命名空间后再移交上下文。
	 ioc.set_ns(pool.ns);
	 co_return {sys::error_code{}, std::move(ioc)};
       } catch (const std::system_error& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 系统错误附带空上下文，不能用它继续访问池。
	 co_return {e.code(), R::IOContext{}};
       } catch (const std::exception& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 其他异常统一返回输入输出错误和空上下文。
	 co_return {sys::error_code{EIO, sys::generic_category()},
		    R::IOContext{}};
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(pool));
}

// 允许创建缺失的池，并在创建后重新查询池编号。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, neorados::IOContext)> CompletionToken>
auto init_iocontext(const DoutPrefixProvider* dpp,
		    neorados::RADOS& rados, rgw_pool pool,
		    create_t, CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 将查询、按需创建及重新定位串成一个完成结果。
  return asio::async_initiate<CompletionToken, void(sys::error_code,
						    R::IOContext)>
    (asio::experimental::co_composed<void(sys::error_code, R::IOContext)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, rgw_pool pool) -> void {
       // 记录缺池条件，离开异常处理块后再发起异步创建。
       bool must_create = false;
       try {
	 // 等待过程可通过取消异常提前终止。
	 state.throw_if_cancelled(true);
	 R::IOContext ioc;
	 try {
	   // 优先复用已存在的池，省去创建与第二次查询。
	   ioc.set_pool(co_await rados.lookup_pool(pool.name, asio::deferred));
	 } catch (const sys::system_error& e) {
	   // 仅明确的池不存在错误允许进入建池路径。
	   if (e.code() == sys::errc::no_such_file_or_directory) {
	     must_create = true;
	   } else {
	     ldpp_dout(dpp, 2)
	       << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	       << "RADOS::lookup_pool failed with error: " << e.what() << dendl;
	     // 权限等其他查找错误直接传回，不能通过建池恢复。
	     throw;
	   }
	 }
	 // 只有首次查询缺池才执行下面两次等待。
	 if (must_create) {
	   // 创建操作也接受并发创建造成的重名。
	   co_await create_pool(dpp, rados, pool.name, asio::deferred);
	   // 创建结果不含池编号，需要重新查找才能定位。
	   ioc.set_pool(co_await rados.lookup_pool(pool.name, asio::deferred));
	 }
	 // 新建和已有池都使用传入的命名空间。
	 ioc.set_ns(pool.ns);
	 co_return {sys::error_code{}, std::move(ioc)};
       } catch (const std::system_error& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 任一阶段出现系统错误均返回原错误和空上下文。
	 co_return {e.code(), R::IOContext{}};
       } catch (const std::exception& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 其余异常按输入输出错误结束，不交出部分初始化的上下文。
	 co_return {sys::error_code{EIO, sys::generic_category()},
		    R::IOContext{}};
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(pool));
}

// 组合允许创建和对象映射调优，已有池也执行调优。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, neorados::IOContext)> CompletionToken>
auto init_iocontext(const DoutPrefixProvider* dpp,
		    neorados::RADOS& rados, rgw_pool pool,
		    create_t, mostly_omap_t, CompletionToken&& token)
{
  namespace asio = ::boost::asio;
  namespace sys = ::boost::system;
  namespace R = ::neorados;
  // 完成令牌同时接收状态和最终可用的池上下文。
  return asio::async_initiate<CompletionToken, void(sys::error_code,
						    R::IOContext)>
    (asio::experimental::co_composed<void(sys::error_code, R::IOContext)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 R::RADOS& rados, rgw_pool pool) -> void {
       try {
	 // 在两个子操作的等待点响应取消。
	 state.throw_if_cancelled(true);
	 // 复用允许创建的重载取得已设置命名空间的上下文。
	 auto ioc = co_await init_iocontext(dpp, rados, pool, create,
					    asio::deferred);
	 // 等待池参数设置完成后才能把上下文交给调用方。
	 co_await set_mostly_omap(dpp, rados, pool.name, asio::deferred);
	 co_return {sys::error_code{}, std::move(ioc)};
       } catch (const std::system_error& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 调优即使发生在成功开池后，系统错误也会使本次返回空上下文。
	 co_return {e.code(), R::IOContext{}};
       } catch (const std::exception& e) {
	 ldpp_dout(dpp, 2)
	   << __PRETTY_FUNCTION__ << ":" << __LINE__ << ": "
	   << "ERROR: " << e.what() << dendl;
	 // 非系统异常统一映射为输入输出错误。
	 co_return {sys::error_code{EIO, sys::generic_category()},
		    R::IOContext{}};
       }
     }, rados.get_executor()),
     token, dpp, std::ref(rados), std::move(pool));
}

// 允许两个标签以相反顺序传入，保持行为一致。
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, neorados::IOContext)> CompletionToken>
auto init_iocontext(const DoutPrefixProvider* dpp,
		    neorados::RADOS& rados, rgw_pool pool,
		    mostly_omap_t, create_t, CompletionToken&& token)
{
  // 统一转到创建标签在前的实现，并转发原完成令牌。
  return init_iocontext(dpp, rados, pool, create, mostly_omap,
			std::forward<CompletionToken>(token));
}
} // namespace rgw
#pragma GCC diagnostic push
