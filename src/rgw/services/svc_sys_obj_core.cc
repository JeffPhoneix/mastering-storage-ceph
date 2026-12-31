// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_sys_obj_core.h"
#include "svc_zone.h"

#include "driver/rados/rgw_tools.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 为绑定到同一对象的读取状态按需建立可复用的引用。
int RGWSI_SysObj_Core_GetObjState::get_rados_obj(const DoutPrefixProvider *dpp,
                                                 librados::Rados* rados,
                                                 RGWSI_Zone *zone_svc,
                                                 const rgw_raw_obj& obj,
                                                 rgw_rados_ref** pobj)
{
  // 已绑定时不再比较传入的对象名，复用范围由调用者保证。
  if (!has_rados_obj) {
    // 拒绝把空对象名传给底层定位接口。
    if (obj.oid.empty()) {
      ldpp_dout(dpp, 0) << "ERROR: obj.oid is empty" << dendl;
      return -EINVAL;
    }

    // 将池和对象定位信息写入读状态内部的引用。
    int r = rgw_get_rados_ref(dpp, rados, obj, &rados_obj);
    // 定位失败时保持未绑定，下一次调用仍会尝试解析。
    if (r < 0) {
      return r;
    }
    has_rados_obj = true;
  }
  // 返回成员地址，其有效期受读状态约束。
  *pobj = &rados_obj;
  return 0;
}

// 为不依赖读状态的操作填充调用者提供的对象引用。
int RGWSI_SysObj_Core::get_rados_obj(const DoutPrefixProvider *dpp,
                                     RGWSI_Zone *zone_svc,
                                     const rgw_raw_obj& obj,
                                     rgw_rados_ref* pobj)
{
  // 核心层要求实际对象名，缓存键的空名转换不在这里生效。
  if (obj.oid.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: obj.oid is empty" << dendl;
    return -EINVAL;
  }

  // 用集群连接打开原始对象所在的池并设置定位信息。
  int r = rgw_get_rados_ref(dpp, rados, obj, pobj);
  // 将池打开等错误原样交给上层。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 在一次对象读取中取得原始属性和所需的元数据。
int RGWSI_SysObj_Core::raw_stat(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                                uint64_t *psize, real_time *pmtime,
                                map<string, bufferlist> *attrs,
                                RGWObjVersionTracker *objv_tracker,
                                optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 先定位对象，失败时无需组装查询。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    return r;
  }

  uint64_t size = 0;
  struct timespec mtime_ts;

  librados::ObjectReadOperation op;
  // 要求版本跟踪时把版本条件和版本读取并入本次操作。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_read(&op);
  }
  // 这里保留所有扩展属性，前缀筛选留给外层。
  op.getxattrs(attrs, nullptr);
  // 只要请求大小或时间之一，就一并读取字节数和高精度时间。
  if (psize || pmtime) {
    op.stat2(&size, &mtime_ts, nullptr);
  }
  bufferlist outbl;
  // 等待组合读完成后才能使用各子操作填入的结果。
  r = rados_obj.operate(dpp, std::move(op), &outbl, y);
  // 失败时不向调用者回填局部统计值。
  if (r < 0)
    return r;

  if (psize)
    *psize = size;
  // 将底层秒和纳秒表示转换为 RGW 的实时时间。
  if (pmtime)
    *pmtime = ceph::real_clock::from_timespec(mtime_ts);

  return 0;
}

// 让缓存和直读路径共用同一套属性筛选及可选输出规则。
int RGWSI_SysObj_Core::stat(RGWSI_SysObj_Obj_GetObjState& _state,
                            const rgw_raw_obj& obj,
                            map<string, bufferlist> *attrs,
			    bool raw_attrs,
                            real_time *lastmod,
                            uint64_t *obj_size,
                            RGWObjVersionTracker *objv_tracker,
                            optional_yield y,
                            const DoutPrefixProvider *dpp)
{
  uint64_t size = 0;
  ceph::real_time mtime;
  std::map<std::string, bufferlist> attrset;

  // 通过虚调用取得完整元数据，启用缓存时可直接命中。
  int r = raw_stat(dpp, obj, &size, &mtime, &attrset, objv_tracker, y);
  // 查询出错时不把默认大小和时间交给上层。
  if (r < 0)
    return r;

  // 未要求属性时省去结果复制和过滤。
  if (attrs) {
    // 原始模式将整张属性表移交调用者。
    if (raw_attrs) {
      *attrs = std::move(attrset);
    } else {
      // 常规模式只保留 RGW 前缀下的属性。
      rgw_filter_attrset(attrset, RGW_ATTR_PREFIX, attrs);
    }
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
      map<string, bufferlist>::iterator iter;
      for (iter = attrs->begin(); iter != attrs->end(); ++iter) {
        ldpp_dout(dpp, 20) << "Read xattr: " << iter->first << dendl;
      }
    }
  }

  // 按需回填整个对象的大小和最后修改时间。
  if (obj_size)
    *obj_size = size;
  if (lastmod)
    *lastmod = mtime;

  return 0;
}

// 将数据、统计和属性组成一次读取，并检测分段读取期间的并发写。
int RGWSI_SysObj_Core::read(const DoutPrefixProvider *dpp,
                            RGWSI_SysObj_Obj_GetObjState& _read_state,
                            RGWObjVersionTracker *objv_tracker,
                            const rgw_raw_obj& obj,
                            bufferlist *bl, off_t ofs, off_t end,
                            ceph::real_time* pmtime, uint64_t* psize,
                            map<string, bufferlist> *attrs,
			    bool raw_attrs,
                            rgw_cache_entry_info *cache_info,
                            boost::optional<obj_version>,
                            optional_yield y)
{
  // 从读操作持有的状态取回上一次成功读取的版本。
  auto& read_state = static_cast<GetObjState&>(_read_state);

  uint64_t len;
  struct timespec mtime_ts;
  librados::ObjectReadOperation op;

  // 负末端表示一直读到对象尾，底层用长度零表达。
  if (end < 0)
    len = 0;
  else
    // 非负末端也在读取范围内，因此字节数要加一。
    len = end - ofs + 1;

  // 把逻辑版本检查和获取放到数据所在的同一操作中。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_read(&op);
  }
  // 需要统计时取整个对象的大小，与本段实际读出的字节数区分。
  if (psize || pmtime) {
    op.stat2(psize, &mtime_ts, nullptr);
  }

  ldpp_dout(dpp, 20) << "rados->read ofs=" << ofs << " len=" << len << dendl;
  // 指定从对象起点算起的字节偏移和本段长度。
  op.read(ofs, len, bl, nullptr);

  map<string, bufferlist> unfiltered_attrset;

  // 未请求属性时不增加取属性子操作。
  if (attrs) {
    // 原始模式让底层直接填入调用者的属性表。
    if (raw_attrs) {
      op.getxattrs(attrs, nullptr);
    } else {
      // 需过滤时先暂存全部属性，等版本核对通过再筛选。
      op.getxattrs(&unfiltered_attrset, nullptr);
    }
  }

  rgw_rados_ref ref;
  // 本次读取单独解析对象引用，跨次比较依靠读状态中的版本。
  int r = get_rados_obj(dpp, zone_svc, obj, &ref);
  // 定位失败时不提交已组装的读请求。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  version_t op_ver = 0;
  // 有协程时让出执行权等待完成，否则阻塞读取，同时取回本次 RADOS 版本。
  r = rgw_rados_operate(dpp, ref.ioctx, obj.oid, std::move(op), nullptr, y, 0, nullptr, &op_ver);
  // 底层报错时保留原来的版本基准。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "rados_obj.operate() r=" << r << " bl.length=" << bl->length() << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "rados_obj.operate() r=" << r << " bl.length=" << bl->length() << dendl;

  // 已有非零版本且本次版本不同，继续拼接会混入另一版数据。
  if (read_state.last_ver > 0 &&
      read_state.last_ver != op_ver) {
    ldpp_dout(dpp, 5) << "raced with an object write, abort" << dendl;
    // 即使缓冲区已有数据，调用者也应丢弃这次跨版本读取的结果。
    return -ECANCELED;
  }

  // 版本一致后再导出本次统计的修改时间。
  if (pmtime) {
    *pmtime = ceph::real_clock::from_timespec(mtime_ts);
  }
  // 只有暂存过原始属性的路径需要在这里过滤。
  if (attrs && !raw_attrs) {
    rgw_filter_attrset(unfiltered_attrset, RGW_ATTR_PREFIX, attrs);
  }

  // 记录成功读取的版本供同一读操作的下一段核对。
  read_state.last_ver = op_ver;

  // 返回缓冲区字节数，零长度读取也可能成功。
  return bl->length();
}

// 直读单个扩展属性时通过输出缓冲区交付值，成功状态为零。
/**
 * Get an attribute for a system object.
 * obj: the object to get attr
 * name: name of the attr to retrieve
 * dest: bufferlist to store the result in
 * Returns: 0 on success, -ERR# otherwise.
 */
int RGWSI_SysObj_Core::get_attr(const DoutPrefixProvider *dpp,
                                const rgw_raw_obj& obj,
                                const char *name,
                                bufferlist *dest,
                                optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 先定位承载该属性的系统对象，失败则直接返回。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectReadOperation op;

  int rval;
  // 将指定名称对应的值直接读入目标缓冲区。
  op.getxattr(name, dest, &rval);

  // 以组合操作的结果判定成功与否，不单独返回子操作的长度。
  r = rados_obj.operate(dpp, std::move(op), nullptr, y);
  if (r < 0)
    return r;

  return 0;
}

// 将属性删除和写入按顺序合并到一个对象写操作。
int RGWSI_SysObj_Core::set_attrs(const DoutPrefixProvider *dpp, 
                                 const rgw_raw_obj& obj,
                                 map<string, bufferlist>& attrs,
                                 map<string, bufferlist> *rmattrs,
                                 RGWObjVersionTracker *objv_tracker,
                                 bool exclusive, optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 解析失败时不会对目标属性做任何修改。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;

  // 独占模式先要求创建新对象，已有对象不能被这次修改覆盖。
  if (exclusive) {
    op.create(true); // exclusive create
  }
  // 将可选的版本校验和更新与属性修改一同提交。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }

  map<string, bufferlist>::iterator iter;
  // 没有删除清单时保留未指定的属性。
  if (rmattrs) {
    // 删除阶段只使用键名，同名属性可在后续设置阶段重新写入。
    for (iter = rmattrs->begin(); iter != rmattrs->end(); ++iter) {
      const string& name = iter->first;
      op.rmxattr(name.c_str());
    }
  }

  // 遍历调用方要求设置的属性值。
  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    // 空值直接跳过，删除属性须通过删除清单表达。
    if (!bl.length())
      continue;

    // 只把有内容的值加入设置操作。
    op.setxattr(name.c_str(), bl);
  }

  // 创建、版本和属性子操作均为空时无需访问存储。
  if (!op.size())
    return 0;

  bufferlist bl;

  // 等待整组修改完成，出错时不推进调用方的版本。
  r = rados_obj.operate(dpp, std::move(op), y);
  if (r < 0)
    return r;

  // 将已成功的写版本转换为下次操作可用的读版本。
  if (objv_tracker) {
    objv_tracker->apply_write();
  }
  return 0;
}

// 在服务端单批返回不足时继续取键，直到满足调用者的条数上限。
int RGWSI_SysObj_Core::omap_get_vals(const DoutPrefixProvider *dpp, 
                                     const rgw_raw_obj& obj,
                                     const string& marker,
                                     uint64_t count,
                                     std::map<string, bufferlist> *m,
                                     bool *pmore,
                                     optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 所有批次共用同一对象引用，定位错误在分页前返回。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  // 标记是排他下界，续读不会再次返回该键。
  string start_after = marker;
  bool more;

  // 每轮使用新的结果表接收本批键值。
  do {
    librados::ObjectReadOperation op;

    std::map<string, bufferlist> t;
    int rval;
    // 用剩余条数约束本批，并让服务端报告后面是否还有键。
    op.omap_get_vals2(start_after, count, &t, &more, &rval);
  
    // 等到本批读完才可推进游标。
    r = rados_obj.operate(dpp, std::move(op), nullptr, y);
    // 中途失败直接返回，已插入输出表的前几批仍在。
    if (r < 0) {
      return r;
    }
    // 空批没有可推进的末键，停止循环以免重复读取。
    if (t.empty()) {
      break;
    }
    // 按实际返回的键数扣减预算。
    count -= t.size();
    // 下一批从本批字典序最大的键之后开始。
    start_after = t.rbegin()->first;
    // 合并到调用者的表中，已有同名键不会被覆盖。
    m->insert(t.begin(), t.end());
  } while (more && count > 0);

  // 即使本次预算耗尽也要让调用者知道能否续读。
  if (pmore) {
    *pmore = more;
  }
  return 0;
}

// 以固定批量遍历单个系统对象的 OMAP。
int RGWSI_SysObj_Core::omap_get_all(const DoutPrefixProvider *dpp, 
                                    const rgw_raw_obj& obj,
                                    std::map<string, bufferlist> *m,
                                    optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 在进入循环前确认能够访问目标池。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

#define MAX_OMAP_GET_ENTRIES 1024
  // 每次最多请求一千零二十四个键，限制单次响应规模。
  const int count = MAX_OMAP_GET_ENTRIES;
  string start_after;
  bool more;

  // 从空标记开始，只要服务端指示还有数据就继续。
  do {
    librados::ObjectReadOperation op;

    std::map<string, bufferlist> t;
    int rval;
    // 每批独立请求相同上限，全量读取不递减总预算。
    op.omap_get_vals2(start_after, count, &t, &more, &rval);

    // 读取本批键值并等待服务端给出续读标志。
    r = rados_obj.operate(dpp, std::move(op), nullptr, y);
    // 失败不会撤销之前已合并的键值。
    if (r < 0) {
      return r;
    }
    // 没有末键可作游标时提前结束。
    if (t.empty()) {
      break;
    }
    // 先从本批取得排他下界，再将这一批并入结果。
    start_after = t.rbegin()->first;
    m->insert(t.begin(), t.end());
  } while (more);
  return 0;
}

// 将单键写入转换为底层接受的键值表操作。
int RGWSI_SysObj_Core::omap_set(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, const std::string& key,
                                bufferlist& bl, bool must_exist,
                                optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 定位承载映射的系统对象，失败时终止写入。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  ldpp_dout(dpp, 15) << "omap_set obj=" << obj << " key=" << key << dendl;

  map<string, bufferlist> m;
  // 单键也使用批量接口的编码形式。
  m[key] = bl;
  librados::ObjectWriteOperation op;
  // 要求对象存在时将断言与修改放在一起，避免先查后写的竞争。
  if (must_exist)
    op.assert_exists();
  // 设置指定键而不清空其他键。
  op.omap_set(m);
  // 将存在性断言或写入的错误直接返回。
  r = rados_obj.operate(dpp, std::move(op), y);
  return r;
}

// 把同一对象的多项 OMAP 更新作为一次写入提交。
int RGWSI_SysObj_Core::omap_set(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj,
                                const std::map<std::string, bufferlist>& m,
                                bool must_exist, optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 一次解析决定整批键值的目标对象。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;
  // 该断言针对承载对象，不要求每个键已经存在。
  if (must_exist)
    op.assert_exists();
  // 将调用者的整张变更表加入本次操作。
  op.omap_set(m);
  // 等待批量写入结束后返回统一状态。
  r = rados_obj.operate(dpp, std::move(op), y);
  return r;
}

// 从系统对象的 OMAP 中删除一个键。
int RGWSI_SysObj_Core::omap_del(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, const std::string& key,
                                optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 目标池无法打开时无需构造待删键集合。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  set<string> k;
  // 只将调用者指定的键纳入删除集合。
  k.insert(key);

  librados::ObjectWriteOperation op;

  // 删除映射项时不删除对象正文。
  op.omap_rm_keys(k);

  // 将底层删除结果交还调用者决定如何处理缺失。
  r = rados_obj.operate(dpp, std::move(op), y);
  return r;
}

// 通过指定的 RADOS 对象向观察者发送通知。
int RGWSI_SysObj_Core::notify(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, bufferlist& bl,
                              uint64_t timeout_ms, bufferlist *pbl,
                              optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 定位通知目标失败时不会进入等待应答阶段。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  // 传递毫秒超时和回复缓冲区，调用结果反映本轮通知状态。
  r = rados_obj.notify(dpp, bl, timeout_ms, pbl, y);
  return r;
}

// 对指定系统对象执行可带版本条件的删除。
int RGWSI_SysObj_Core::remove(const DoutPrefixProvider *dpp, 
                              RGWObjVersionTracker *objv_tracker,
                              const rgw_raw_obj& obj,
                              optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 无法解析对象时直接返回，缓存层据此跳过失效广播。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;

  // 需要版本跟踪时把条件与版本操作排在删除之前。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }

  // 移除整个对象及其附属数据。
  op.remove();
  // 等待删除完成，保留对象缺失和条件冲突等错误供上层区分。
  r = rados_obj.operate(dpp, std::move(op), y);
  if (r < 0)
    return r;

  // 删除成功后没有新对象版本要回填。
  return 0;
}

// 在单个系统对象内提交正文、属性和修改时间。
int RGWSI_SysObj_Core::write(const DoutPrefixProvider *dpp, 
                             const rgw_raw_obj& obj,
                             real_time *pmtime,
                             map<std::string, bufferlist>& attrs,
                             bool exclusive,
                             const bufferlist& data,
                             RGWObjVersionTracker *objv_tracker,
                             real_time set_mtime,
                             optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 先打开目标池，定位失败不进入创建或替换阶段。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;

  // 独占创建让已存在的同名对象触发冲突。
  if (exclusive) {
    op.create(true); // exclusive create
  } else {
    // 覆盖时先删除再创建，旧对象未列出的属性不会沿用。
    op.remove();
    // 允许前一个删除子操作失败，使对象原先不存在时也能继续创建。
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.create(false);
  }

  // 按操作构造顺序在创建之后追加逻辑版本操作。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }

  // 未指定修改时间时用当前实时时钟填补零值。
  if (real_clock::is_zero(set_mtime)) {
    set_mtime = real_clock::now();
  }

  struct timespec mtime_ts = real_clock::to_timespec(set_mtime);
  // 将选定的时间连同正文一起提交。
  op.mtime2(&mtime_ts);
  // 全量替换正文，旧数据超出新长度的部分不会保留。
  op.write_full(data);

  bufferlist acl_bl;

  // 逐项追加新对象要携带的扩展属性。
  for (map<string, bufferlist>::iterator iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    // 空缓冲区不产生设置属性的子操作。
    if (!bl.length())
      continue;

    // 属性写入和正文共用同一对象操作。
    op.setxattr(name.c_str(), bl);
  }

  // 协程恢复或同步调用返回后才能判断整次写入是否成功。
  r = rados_obj.operate(dpp, std::move(op), y);
  // 失败时既不应用写版本也不导出选定时间。
  if (r < 0) {
    return r;
  }

  // 成功后更新跟踪器，供缓存和元数据日志读取。
  if (objv_tracker) {
    objv_tracker->apply_write();
  }

  // 只有请求回传时才输出本次采用的修改时间。
  if (pmtime) {
    *pmtime = set_mtime;
  }

  return 0;
}


// 只覆盖系统对象正文，不执行删除重建或重写普通属性。
int RGWSI_SysObj_Core::write_data(const DoutPrefixProvider *dpp, 
                                  const rgw_raw_obj& obj,
                                  const bufferlist& bl,
                                  bool exclusive,
                                  RGWObjVersionTracker *objv_tracker,
                                  optional_yield y)
{
  rgw_rados_ref rados_obj;
  // 定位失败直接终止，后续不会推进版本。
  int r = get_rados_obj(dpp, zone_svc, obj, &rados_obj);
  if (r < 0) {
    ldpp_dout(dpp, 20) << "get_rados_obj() on obj=" << obj << " returned " << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;

  // 独占写仍需拒绝已有对象，普通写直接进入版本和数据操作。
  if (exclusive) {
    op.create(true);
  }

  // 将逻辑版本条件附加到本次正文替换。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }
  // 整段写入从对象起点开始并截断旧尾部。
  op.write_full(bl);
  // 等待写入结果，失败时跟踪器保留原状态。
  r = rados_obj.operate(dpp, std::move(op), y);
  if (r < 0)
    return r;

  // 仅在正文替换成功后推进本地版本。
  if (objv_tracker) {
    objv_tracker->apply_write();
  }
  return 0;
}

// 分页扫描系统池，将符合前缀的对象名后缀同步交给回调。
int RGWSI_SysObj_Core::pool_list_prefixed_objs(const DoutPrefixProvider *dpp,
                                               const rgw_pool& pool, const string& prefix,
                                               std::function<void(const string&)> cb)
{
  bool is_truncated;

  librados::IoCtx rados_pool;
  // 允许创建缺失的池，此路径未检查初始化返回值就继续枚举。
  rgw_init_ioctx(dpp, rados, pool, rados_pool, true, false);

  // 在池迭代时按对象名前缀筛选。
  auto filter{rgw::AccessListFilterPrefix(prefix)};
  std::string marker;

  // 从空游标开始逐页扫描，截断时沿用更新后的游标。
  do {
    vector<string> oids;
    static constexpr auto MAX_OBJS_DEFAULT = 1000u;
    // 每页最多收集一千个匹配对象。
    int r = rgw_list_pool(dpp, rados_pool, MAX_OBJS_DEFAULT, filter, marker,
			  &oids, &is_truncated);
    // 枚举错误直接返回，之前各页触发的回调不会撤销。
    if (r < 0) {
      return r;
    }
    // 按当前页返回的顺序逐个交付对象。
    for (auto& val : oids) {
      // 对象名恰好等于前缀时没有可交付的后缀。
      if (val.size() > prefix.size()) {
        // 回调只接收剥离公共前缀后的部分。
        cb(val.substr(prefix.size()));
      }
    }
  } while (is_truncated);

  return 0;
}

// 为可暂停的池枚举保存过滤器、起始游标及池上下文。
int RGWSI_SysObj_Core::pool_list_objects_init(const DoutPrefixProvider *dpp,
                                              const rgw_pool& pool,
                                              const string& marker,
                                              const string& prefix,
                                              RGWSI_SysObj::Pool::ListCtx *_ctx)
{
  // 重建实现状态，使新一轮枚举从指定标记开始。
  _ctx->impl.emplace<PoolListImplInfo>(prefix, marker);

  auto& ctx = static_cast<PoolListImplInfo&>(*_ctx->impl);

  // 允许创建缺失的池，并将打开的池保存在上下文中供各页复用。
  int r = rgw_init_ioctx(dpp, rados, pool, ctx.pool, true, false);
  // 即使实现状态已构造，打开池失败也必须向调用者报错。
  if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to create IoCtx returned r=" << r << dendl;
    return r;
  }
  return 0;
}

// 读取一页匹配对象并在原上下文中推进游标。
int RGWSI_SysObj_Core::pool_list_objects_next(const DoutPrefixProvider *dpp,
                                              RGWSI_SysObj::Pool::ListCtx& _ctx,
                                              int max,
                                              vector<string> *oids,
                                              bool *is_truncated)
{
  // 尚未初始化的上下文没有可供枚举的池。
  if (!_ctx.impl) {
    return -EINVAL;
  }
  auto& ctx = static_cast<PoolListImplInfo&>(*_ctx.impl);
  // 底层按条数上限填充对象名，并更新游标和截断标志。
  int r = rgw_list_pool(dpp, ctx.pool, max, ctx.filter, ctx.marker, oids,
			is_truncated);
  // 包括迭代起点已到末尾的缺失错误也原样返回。
  if (r < 0) {
    if(r != -ENOENT)
      ldpp_dout(dpp, 10) << "failed to list objects pool_iterate returned r=" << r << dendl;
    return r;
  }

  // 成功值是输出向量当前的元素总数。
  return oids->size();
}

// 复制当前池游标供调用者跨枚举上下文续读。
int RGWSI_SysObj_Core::pool_list_objects_get_marker(RGWSI_SysObj::Pool::ListCtx& _ctx,
                                                    string *marker)
{
  // 没有实现状态时不能导出有效标记。
  if (!_ctx.impl) {
    return -EINVAL;
  }

  auto& ctx = static_cast<PoolListImplInfo&>(*_ctx.impl);
  // 导出标记本身不会推动迭代位置。
  *marker = ctx.marker;
  return 0;
}
