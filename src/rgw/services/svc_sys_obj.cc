// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_sys_obj.h"
#include "svc_sys_obj_core.h"
#include "svc_zone.h"

#include "rgw_zone.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将原始对象地址与当前系统对象后端绑定。
RGWSI_SysObj::Obj RGWSI_SysObj::get_obj(const rgw_raw_obj& obj)
{
  // 这里只生成句柄，实际访问由后续读写操作触发。
  return Obj(core_svc, obj);
}

// 每个读操作单独持有后端状态，重复调用时可复用。
RGWSI_SysObj::Obj::ROp::ROp(Obj& _source) : source(_source) {
  // 就地构造读取状态，供后端保存分段读取时观察到的对象版本。
  state.emplace<RGWSI_SysObj_Core::GetObjState>();
}

// 查询系统对象元数据，使用调用方预设的输出位置。
int RGWSI_SysObj::Obj::ROp::stat(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 从目标句柄取得配套的服务和对象地址。
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 一并传入属性过滤选项、修改时间、字节数及版本要求。
  return svc->stat(*state, obj, attrs, raw_attrs,
                   lastmod, obj_size, objv_tracker, y, dpp);
}

// 读取系统对象内容，可同时取得版本和缓存依赖。
int RGWSI_SysObj::Obj::ROp::read(const DoutPrefixProvider *dpp,
                                 int64_t ofs, int64_t end, bufferlist *bl,
                                 optional_yield y)
{
  // 沿用句柄绑定的后端，是否命中缓存由后端决定。
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 同一读操作复用状态，核心层发现分段间版本变化时可返回 ECANCELED。
  return svc->read(dpp, *state,
                   objv_tracker,
                   // 非负结束偏移按包含末字节计算，负值表示一直读到末尾。
                   obj, bl, ofs, end,
                   lastmod, obj_size,
                   attrs,
		   raw_attrs,
                   // 把缓存依赖输出与待刷新版本传给缓存层。
                   cache_info,
                   refresh_version, y);
}

// 直接读取指定扩展属性，无需取得整个对象的数据。
int RGWSI_SysObj::Obj::ROp::get_attr(const DoutPrefixProvider *dpp,
                                     const char *name, bufferlist *dest,
                                     optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 此路径只传属性名和结果缓冲，不使用批量属性过滤选项。
  return svc->get_attr(dpp, obj, name, dest, y);
}

// 通过写操作删除目标系统对象。
int RGWSI_SysObj::Obj::WOp::remove(const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 删除沿用版本条件，不受创建时的排他设置影响。
  return svc->remove(dpp, objv_tracker, obj, y);
}

// 提交包含内容、扩展属性和修改时间的完整写入。
int RGWSI_SysObj::Obj::WOp::write(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 排他模式要求新建，普通完整写入可替换旧对象及其属性。
  return svc->write(dpp, obj, pmtime, attrs, exclusive,
                    // 传入内容、版本跟踪器和请求时间，写入结果直接返回上层。
                    bl, objv_tracker, mtime, y);
}

// 仅更新系统对象内容，供保留原属性的写入路径使用。
int RGWSI_SysObj::Obj::WOp::write_data(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 仍检查排他和版本条件，不传入完整写入使用的时间与属性。
  return svc->write_data(dpp, obj, bl, exclusive, objv_tracker, y);
}

// 批量更新扩展属性，同时保留原有内容。
int RGWSI_SysObj::Obj::WOp::write_attrs(const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 删除属性表传空，因此未列出的属性不因本次更新而被移除。
  return svc->set_attrs(dpp, obj, attrs, nullptr, objv_tracker, exclusive, y);
}

// 将单个属性更新交给批量设置接口。
int RGWSI_SysObj::Obj::WOp::write_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& bl,
                                       optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.get_obj();

  // 使用局部表，避免把写操作之前保存的其他属性一起提交。
  map<string, bufferlist> m;
  m[name] = bl;

  // 单属性更新同样沿用对象版本和排他条件。
  return svc->set_attrs(dpp, obj, m, nullptr, objv_tracker, exclusive, y);
}

// 遍历池中匹配前缀的对象并把非空后缀交给回调。
int RGWSI_SysObj::Pool::list_prefixed_objs(const DoutPrefixProvider *dpp, const string& prefix, std::function<void(const string&)> cb)
{
  // 由核心服务循环取页并去掉前缀，某页出错时直接传播。
  return core_svc->pool_list_prefixed_objs(dpp, pool, prefix, cb);
}

// 准备后续取页共用的池上下文。
int RGWSI_SysObj::Pool::Op::init(const DoutPrefixProvider *dpp, const string& marker, const string& prefix)
{
  // 将起始游标和前缀交给后端保存，打开池失败时返回错误。
  return source.core_svc->pool_list_objects_init(dpp, source.pool, marker, prefix, &ctx);
}

// 从当前扫描位置取一页系统对象名。
int RGWSI_SysObj::Pool::Op::get_next(const DoutPrefixProvider *dpp, int max, vector<string> *oids, bool *is_truncated)
{
  // 后端推进游标并返回截断标志，未初始化的上下文会被拒绝。
  return source.core_svc->pool_list_objects_next(dpp, ctx, max, oids, is_truncated);
}

// 导出本次枚举的续读位置。
int RGWSI_SysObj::Pool::Op::get_marker(string *marker)
{
  // 直接取后端保存的游标，不能用最后一个过滤后对象名替代。
  return source.core_svc->pool_list_objects_get_marker(ctx, marker);
}

// 收集目标系统对象的全部 OMAP 键值。
int RGWSI_SysObj::Obj::OmapOp::get_all(const DoutPrefixProvider *dpp, std::map<string, bufferlist> *m,
                                       optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 后端按最后一个键续读多批，后续批次出错时前面的结果仍在表中。
  return svc->omap_get_all(dpp, obj, m, y);
}

// 限定本轮返回的键值数量，并允许调用方继续翻页。
int RGWSI_SysObj::Obj::OmapOp::get_vals(const DoutPrefixProvider *dpp, 
                                        const string& marker, uint64_t count,
                                        std::map<string, bufferlist> *m,
                                        bool *pmore, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 从指定键之后开始，按条数扣减额度，可选输出指示是否还有更多。
  return svc->omap_get_vals(dpp, obj, marker, count, m, pmore, y);
}

// 在目标对象的 OMAP 中设置一个键。
int RGWSI_SysObj::Obj::OmapOp::set(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& bl,
                                   optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 存在性约束检查的是承载对象，允许写入之前没有的键。
  return svc->omap_set(dpp, obj, key, bl, must_exist, y);
}

// 对同一系统对象批量设置多个键值。
int RGWSI_SysObj::Obj::OmapOp::set(const DoutPrefixProvider *dpp, const map<std::string, bufferlist>& m,
                                   optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 后端将可选的存在性断言和键值更新放入同一写操作。
  return svc->omap_set(dpp, obj, m, must_exist, y);
}

// 从目标对象的 OMAP 移除指定键。
int RGWSI_SysObj::Obj::OmapOp::del(const DoutPrefixProvider *dpp, const std::string& key, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 删除接口不传设置键值时使用的存在性选项。
  return svc->omap_del(dpp, obj, key, y);
}

// 通过目标系统对象向监听者发送通知。
int RGWSI_SysObj::Obj::WNOp::notify(const DoutPrefixProvider *dpp, bufferlist& bl, uint64_t timeout_ms,
                                    bufferlist *pbl, optional_yield y)
{
  RGWSI_SysObj_Core *svc = source.core_svc;
  rgw_raw_obj& obj = source.obj;

  // 保持超时的毫秒单位，通知内容与应答缓冲分别传递。
  return svc->notify(dpp, obj, bl, timeout_ms, pbl, y);
}

// 取得当前系统对象实现所依赖的区域服务。
RGWSI_Zone *RGWSI_SysObj::get_zone_svc()
{
  // 从已绑定的后端查询，避免句柄另存一份区域配置。
  return core_svc->get_zone_svc();
}
