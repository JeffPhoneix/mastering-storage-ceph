// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/static_ptr.h"

#include "driver/rados/rgw_service.h"

#include "svc_sys_obj_types.h"
#include "svc_sys_obj_core_types.h"


class RGWSI_Zone;
class RGWSI_SysObj;

struct rgw_cache_entry_info;

// 为桶元数据等系统对象提供按对象和按池操作的统一入口。
class RGWSI_SysObj : public RGWServiceInstance
{
  // 服务集合负责在使用前注入底层实现。
  friend struct RGWServices_Def;

public:
  // 绑定一个原始对象地址，后续操作借用这个句柄。
  class Obj {
    friend class ROp;

    // 指向实际执行读写的服务，可能包含缓存层。
    RGWSI_SysObj_Core *core_svc;
    // 按值保存池、对象名等寻址信息。
    rgw_raw_obj obj;

  public:
    // 构造句柄只保存地址和服务，不发起存储请求。
    Obj(RGWSI_SysObj_Core *_core_svc, const rgw_raw_obj& _obj)
        : core_svc(_core_svc), obj(_obj) {}

    // 返回句柄内的地址引用，操作执行时从这里取得目标。
    rgw_raw_obj& get_obj() {
      return obj;
    }

    // 一次读操作保存读取状态以及调用方选择的输出位置。
    struct ROp {
      // 借用目标对象，读操作使用期间原句柄必须存活。
      Obj& source;

      // 在操作内部存放后端读取状态，连续分段读取可据此检查版本变化。
      ceph::static_ptr<RGWSI_SysObj_Obj_GetObjState, sizeof(RGWSI_SysObj_Core_GetObjState)> state;
      
      // 可选版本跟踪器，用于读取系统对象版本或附带版本条件。
      RGWObjVersionTracker *objv_tracker{nullptr};
      // 调用者提供的属性输出表，空指针表示不要求返回属性。
      std::map<std::string, bufferlist> *attrs{nullptr};
      // 默认仅返回 RGW 属性，开启后保留原始扩展属性。
      bool raw_attrs{false};
      // 指定需要绕过的缓存版本，未设置时允许正常命中。
      boost::optional<obj_version> refresh_version{boost::none};
      // 可选输出指向系统对象最后修改时间。
      ceph::real_time *lastmod{nullptr};
      // 可选输出接收对象总字节数，区别于本次读取长度。
      uint64_t *obj_size{nullptr};
      // 接收底层缓存依赖信息，供上层登记派生缓存。
      rgw_cache_entry_info *cache_info{nullptr};

      // 绑定调用方持有的版本跟踪器。
      ROp& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }

      // 请求在查询状态或读取内容时一并返回修改时间。
      ROp& set_last_mod(ceph::real_time *_lastmod) {
        lastmod = _lastmod;
        return *this;
      }

      // 指定对象总长度的接收位置。
      ROp& set_obj_size(uint64_t *_obj_size) {
        obj_size = _obj_size;
        return *this;
      }

      // 登记扩展属性输出表，不复制调用方容器。
      ROp& set_attrs(std::map<std::string, bufferlist> *_attrs) {
        attrs = _attrs;
        return *this;
      }

      // 选择是否绕过 RGW 属性前缀过滤。
      ROp& set_raw_attrs(bool ra) {
	raw_attrs = ra;
	return *this;
      }

      // 复制需刷新的版本，避免依赖调用方临时参数的寿命。
      ROp& set_refresh_version(boost::optional<obj_version>& rf) {
        refresh_version = rf;
        return *this;
      }

      // 让本次内容读取返回可用于关联缓存的源信息。
      ROp& set_cache_info(rgw_cache_entry_info *ci) {
        cache_info = ci;
        return *this;
      }

      // 为目标句柄创建独立的后端读取状态。
      ROp(Obj& _source);

      // 查询大小、时间等元数据，无需返回对象内容。
      int stat(optional_yield y, const DoutPrefixProvider *dpp);
      // 按字节起止位置读取，非负结束位置包含在范围内。
      int read(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, bufferlist *pbl, optional_yield y);
      // 从首字节开始请求整个系统对象。
      int read(const DoutPrefixProvider *dpp, bufferlist *pbl, optional_yield y) {
        // 负结束位置让后端读到对象末尾。
        return read(dpp, 0, -1, pbl, y);
      }
      // 直接按名读取单个扩展属性。
      int get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist *dest, optional_yield y);
    };

    // 汇集一次系统对象写入或删除所需的参数。
    struct WOp {
      // 写操作引用目标句柄，调用结束前需保持其有效。
      Obj& source;

      // 可选跟踪器向后端提供版本条件并接收写后状态。
      RGWObjVersionTracker *objv_tracker{nullptr};
      // 操作自身持有待写属性，独立于调用者的属性表。
      std::map<std::string, bufferlist> attrs;
      // 请求设置的修改时间，完整写入时零值使用当前时间。
      ceph::real_time mtime;
      // 可选输出用于接收完整写入实际采用的修改时间。
      ceph::real_time *pmtime{nullptr};
      // 默认允许覆盖，开启后要求排他创建。
      bool exclusive{false};

      // 让写入或删除携带调用者指定的版本条件。
      WOp& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }

      // 复制属性表，调用者可以继续使用原容器。
      WOp& set_attrs(const std::map<std::string, bufferlist>& _attrs) {
        attrs = _attrs;
        return *this;
      }

      // 接管可移动的属性表，避免再复制一份映射。
      WOp& set_attrs(std::map<std::string, bufferlist>&& _attrs) {
        attrs = std::move(_attrs);
        return *this;
      }

      // 为完整写入指定要保存的修改时间。
      WOp& set_mtime(const ceph::real_time& _mtime) {
        mtime = _mtime;
        return *this;
      }

      // 指定接收写后修改时间的位置，与输入时间分开。
      WOp& set_pmtime(ceph::real_time *_pmtime) {
        pmtime = _pmtime;
        return *this;
      }

      // 无参调用即开启排他创建，传入假值可恢复覆盖模式。
      WOp& set_exclusive(bool _exclusive = true) {
        exclusive = _exclusive;
        return *this;
      }

      // 绑定目标对象，操作提交前仍可继续设置写入参数。
      WOp(Obj& _source) : source(_source) {}

      // 删除整个系统对象，可附带版本检查。
      int remove(const DoutPrefixProvider *dpp, optional_yield y);
      // 用给定内容和已设置的属性执行完整写入。
      int write(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y);

      // 仅替换内容，保留已有扩展属性。
      int write_data(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y); /* write data only */
      // 只提交已设置的属性集合，不替换对象内容。
      int write_attrs(const DoutPrefixProvider *dpp, optional_yield y); /* write attrs only */
      // 仅提交参数中的一个属性，不合并预设的属性集合。
      int write_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& bl,
                     optional_yield y); /* write attrs only */
    };

    // 对一个系统对象的 OMAP 键值集合进行读写。
    struct OmapOp {
      // 所有键都属于此句柄指定的同一对象。
      Obj& source;

      // 仅设置键值时可要求承载 OMAP 的对象预先存在。
      bool must_exist{false};

      // 开启后由后端在写入操作中断言对象存在。
      OmapOp& set_must_exist(bool _must_exist = true) {
        must_exist = _must_exist;
        return *this;
      }

      // 绑定键值操作的目标，初始不要求对象已存在。
      OmapOp(Obj& _source) : source(_source) {}

      // 分批取回所有键值并插入结果表。
      int get_all(const DoutPrefixProvider *dpp, std::map<std::string, bufferlist> *m, optional_yield y);
      // 从游标之后读取至多指定数量的键值，可返回是否还有下一页。
      int get_vals(const DoutPrefixProvider *dpp, const std::string& marker, uint64_t count,
                   std::map<std::string, bufferlist> *m,
                   bool *pmore, optional_yield y);
      // 写入单个键值并沿用对象存在性要求。
      int set(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& bl, optional_yield y);
      // 在同一对象操作中提交整张键值表。
      int set(const DoutPrefixProvider *dpp, const std::map<std::string, bufferlist>& m, optional_yield y);
      // 只删除指定键，保留承载它的对象。
      int del(const DoutPrefixProvider *dpp, const std::string& key, optional_yield y);
    };

    // 封装发给系统对象监听者的通知操作。
    struct WNOp {
      // 借用被监听对象的句柄确定通知目标。
      Obj& source;

      // 构造时绑定目标，通知内容在发送时提供。
      WNOp(Obj& _source) : source(_source) {}

      // 以毫秒指定通知超时，并将响应写入接收缓冲。
      int notify(const DoutPrefixProvider *dpp, bufferlist& bl, uint64_t timeout_ms, bufferlist *pbl,
                 optional_yield y);
    };
    // 为一组相关读取建立新的版本状态。
    ROp rop() {
      return ROp(*this);
    }

    // 返回参数独立的写操作，避免沿用前次的排他条件。
    WOp wop() {
      return WOp(*this);
    }

    // 为当前对象创建键值操作句柄。
    OmapOp omap() {
      return OmapOp(*this);
    }

    // 为当前对象创建通知句柄。
    WNOp wn() {
      return WNOp(*this);
    }
  };

  // 持有系统对象池的地址，支持全量回调和分页枚举。
  class Pool {
    friend class Op;
    friend class RGWSI_SysObj_Core;

    // 由底层服务打开池并推进列举。
    RGWSI_SysObj_Core *core_svc;
    // 按值保存池名和命名空间。
    rgw_pool pool;

  protected:
    // 用公共接口表示具体后端的分页状态。
    using ListImplInfo = RGWSI_SysObj_Pool_ListInfo;

    // 每次枚举独占一个上下文，跨页保留进度。
    struct ListCtx {
      // 内联空间按当前后端的游标实现预留，初始化时才构造。
      ceph::static_ptr<ListImplInfo, sizeof(RGWSI_SysObj_Core_PoolListImplInfo)> impl; /* update this if creating new backend types */
    };

  public:
    // 创建池句柄时保留配置，实际访问推迟到列举。
    Pool(RGWSI_SysObj_Core *_core_svc,
         const rgw_pool& _pool) : core_svc(_core_svc),
                                  pool(_pool) {}

    // 返回句柄保存的池描述引用。
    rgw_pool& get_pool() {
      return pool;
    }

    // 将一次分页枚举的初始化、取页和导出游标绑定在一起。
    struct Op {
      // 借用池句柄来访问同一底层服务。
      Pool& source;
      // 保存本次枚举的前缀、池上下文和续读位置。
      ListCtx ctx;

      // 创建操作后仍需初始化才能取页。
      Op(Pool& _source) : source(_source) {}

      // 使用起始游标和前缀建立扫描上下文。
      int init(const DoutPrefixProvider *dpp, const std::string& marker, const std::string& prefix);
      // 按对象数限制一页的规模，同时返回是否截断。
      int get_next(const DoutPrefixProvider *dpp, int max, std::vector<std::string> *oids, bool *is_truncated);
      // 导出当前位置，供后续枚举恢复进度。
      int get_marker(std::string *marker);
    };

    // 遍历匹配对象，对每个非空后缀调用一次回调。
    int list_prefixed_objs(const DoutPrefixProvider *dpp, const std::string& prefix, std::function<void(const std::string&)> cb);

    // 用容器收集移除公共前缀后的名字。
    template <typename Container>
    int list_prefixed_objs(const DoutPrefixProvider *dpp, const std::string& prefix,
                           Container *result) {
      // 复用回调式枚举，底层出错时保留先前已追加的结果。
      return list_prefixed_objs(dpp, prefix, [&](const std::string& val) {
        // 按回调顺序追加，不清空原容器。
        result->push_back(val);
      });
    }

    // 创建独立枚举操作，使同一池可保留多个进度。
    Op op() {
      return Op(*this);
    }
  };

  friend class Obj;
  friend class Obj::ROp;
  friend class Obj::WOp;
  friend class Pool;
  friend class Pool::Op;

protected:
  // 保留服务框架提供的集群连接引用。
  librados::Rados* rados{nullptr};
  // 对象和池句柄都借用此后端，服务需覆盖句柄使用期。
  RGWSI_SysObj_Core *core_svc{nullptr};

  // 由服务框架一次绑定集群连接和实际读写实现。
  void init(librados::Rados* rados_,
            RGWSI_SysObj_Core *_core_svc) {
    rados = rados_;
    core_svc = _core_svc;
  }

public:
  // 先建立服务上下文，后端在初始化时接入。
  RGWSI_SysObj(CephContext *cct): RGWServiceInstance(cct) {}

  // 按原始池和对象地址生成对象句柄。
  Obj get_obj(const rgw_raw_obj& obj);

  // 生成池级句柄供元数据列举器持有。
  Pool get_pool(const rgw_pool& pool) {
    return Pool(core_svc, pool);
  }

  // 获取后端用于解析区域配置的服务。
  RGWSI_Zone *get_zone_svc();
};

// 为使用系统对象的调用方提供较短的句柄类型名。
using RGWSysObj = RGWSI_SysObj::Obj;
