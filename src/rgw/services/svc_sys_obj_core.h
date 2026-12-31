// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_service.h"

#include "svc_sys_obj.h"
#include "svc_sys_obj_core_types.h"


class RGWSI_Zone;

struct rgw_cache_entry_info;

// 系统对象服务通过虚接口选择直接访问 RADOS 或先经过本地缓存。
class RGWSI_SysObj_Core : public RGWServiceInstance
{
  friend struct RGWServices_Def;
  friend class RGWSI_SysObj;

protected:
  // 借用存储驱动的集群连接来打开系统池。
  librados::Rados* rados{nullptr};
  // 保留区域服务供上层查询系统对象所在的池。
  RGWSI_Zone *zone_svc{nullptr};

  // 将通用读取状态还原为带 RADOS 版本的实现。
  using GetObjState = RGWSI_SysObj_Core_GetObjState;
  // 将通用列表上下文还原为带池游标的实现。
  using PoolListImplInfo = RGWSI_SysObj_Core_PoolListImplInfo;

  // 由服务装配阶段注入连接和区域，缓存子类也复用这组依赖。
  void core_init(librados::Rados* rados_,
                 RGWSI_Zone *_zone_svc) {
    rados = rados_;
    zone_svc = _zone_svc;
  }
  // 为单次操作解析池和对象，空对象名返回参数错误。
  int get_rados_obj(const DoutPrefixProvider *dpp, RGWSI_Zone *zone_svc, const rgw_raw_obj& obj, rgw_rados_ref* pobj);

  // 取得未过滤属性以及按需读取的字节数和修改时间。
  virtual int raw_stat(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                       uint64_t *psize, real_time *pmtime,
                       std::map<std::string, bufferlist> *attrs,
                       RGWObjVersionTracker *objv_tracker,
                       optional_yield y);

  // 读取含末端的字节区间，跨次读取发现版本变化时返回取消错误。
  virtual int read(const DoutPrefixProvider *dpp,
                   RGWSI_SysObj_Obj_GetObjState& read_state,
                   RGWObjVersionTracker *objv_tracker,
                   const rgw_raw_obj& obj,
                   bufferlist *bl, off_t ofs, off_t end,
                   ceph::real_time* pmtime, uint64_t* psize,
                   std::map<std::string, bufferlist> *attrs,
		   bool raw_attrs,
                   rgw_cache_entry_info *cache_info,
                   boost::optional<obj_version>,
                   optional_yield y);

  // 删除单个系统对象，可随操作附带逻辑版本条件。
  virtual int remove(const DoutPrefixProvider *dpp, 
                     RGWObjVersionTracker *objv_tracker,
                     const rgw_raw_obj& obj,
                     optional_yield y);

  // 将数据与非空属性一起写入，独占模式要求对象尚不存在。
  virtual int write(const DoutPrefixProvider *dpp, 
                    const rgw_raw_obj& obj,
                    real_time *pmtime,
                    std::map<std::string, bufferlist>& attrs,
                    bool exclusive,
                    const bufferlist& data,
                    RGWObjVersionTracker *objv_tracker,
                    real_time set_mtime,
                    optional_yield y);

  // 只替换正文，保留已有对象的其他属性。
  virtual int write_data(const DoutPrefixProvider *dpp, 
                         const rgw_raw_obj& obj,
                         const bufferlist& bl,
                         bool exclusive,
                         RGWObjVersionTracker *objv_tracker,
                         optional_yield y);

  // 按完整属性名查询单个值，调用者用负值判断失败。
  virtual int get_attr(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                       const char *name, bufferlist *dest,
                       optional_yield y);

  // 在同一对象操作内先删指定属性再设置非空值。
  virtual int set_attrs(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                        std::map<std::string, bufferlist>& attrs,
                        std::map<std::string, bufferlist> *rmattrs,
                        RGWObjVersionTracker *objv_tracker,
                        bool exclusive, optional_yield y);

  // 分批收集此对象的全部 OMAP 键值。
  virtual int omap_get_all(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, std::map<std::string, bufferlist> *m,
                           optional_yield y);
  // 从标记之后至多取指定条数，可回传是否还有后续键。
  virtual int omap_get_vals(const DoutPrefixProvider *dpp, 
                            const rgw_raw_obj& obj,
                            const std::string& marker,
                            uint64_t count,
                            std::map<std::string, bufferlist> *m,
                            bool *pmore,
                            optional_yield y);
  // 写单键时可要求承载 OMAP 的对象已存在。
  virtual int omap_set(const DoutPrefixProvider *dpp, 
                       const rgw_raw_obj& obj, const std::string& key,
                       bufferlist& bl, bool must_exist,
                       optional_yield y);
  // 批量设置多个键，共用一次对象存在性检查。
  virtual int omap_set(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                       const std::map<std::string, bufferlist>& m, bool must_exist,
                       optional_yield y);
  // 只移除指定的 OMAP 键，保留承载对象。
  virtual int omap_del(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, const std::string& key,
                       optional_yield y);

  // 向对象的观察者发送载荷，超时以毫秒计并可接收回复。
  virtual int notify(const DoutPrefixProvider *dpp, 
                     const rgw_raw_obj& obj, bufferlist& bl,
                     uint64_t timeout_ms, bufferlist *pbl,
                     optional_yield y);

  // 遍历指定前缀下的对象，回调接收去掉前缀后的非空名称。
  virtual int pool_list_prefixed_objs(const DoutPrefixProvider *dpp,
                                      const rgw_pool& pool,
                                      const std::string& prefix,
                                      std::function<void(const std::string&)> cb);

  // 打开目标池并将前缀和起始游标装入列表上下文。
  virtual int pool_list_objects_init(const DoutPrefixProvider *dpp,
                                     const rgw_pool& pool,
                                     const std::string& marker,
                                     const std::string& prefix,
                                     RGWSI_SysObj::Pool::ListCtx *ctx);
  // 复用上下文读取下一页，成功返回输出容器的元素数。
  virtual int pool_list_objects_next(const DoutPrefixProvider *dpp,
                                     RGWSI_SysObj::Pool::ListCtx& ctx,
                                     int max,
                                     std::vector<std::string> *oids,
                                     bool *is_truncated);

  // 导出可交给下一次初始化的池游标。
  virtual int pool_list_objects_get_marker(RGWSI_SysObj::Pool::ListCtx& _ctx,
                                           std::string *marker);

  // 统一整理缓存或后端返回的属性，默认只向上层交付 RGW 属性。
  int stat(RGWSI_SysObj_Obj_GetObjState& state,
           const rgw_raw_obj& obj,
           std::map<std::string, bufferlist> *attrs,
	   bool raw_attrs,
           real_time *lastmod,
           uint64_t *obj_size,
           RGWObjVersionTracker *objv_tracker,
           optional_yield y,
           const DoutPrefixProvider *dpp);

public:
  // 构造时只接入服务框架，集群连接由后续初始化提供。
  RGWSI_SysObj_Core(CephContext *cct): RGWServiceInstance(cct) {}

  // 允许系统对象门面沿当前后端取得对应区域服务。
  RGWSI_Zone *get_zone_svc() {
    return zone_svc;
  }
};
