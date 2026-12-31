// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <utility>
#include <boost/optional.hpp>

#include "include/types.h"
#include "rgw_common.h"
#include "rgw_period_history.h"
#include "rgw_mdlog_types.h"
#include "cls/version/cls_version_types.h"
#include "cls/log/cls_log_types.h"
#include "common/RefCountedObj.h"
#include "common/ceph_time.h"
#include "rgw_sal_fwd.h"


class RGWCoroutine;
class JSONObj;
struct RGWObjVersionTracker;

struct obj_version;


// 各类元数据快照共用版本和修改时间，具体内容由派生类型持有。
class RGWMetadataObject {
protected:
  // 读取快照时记录的对象版本可作为后续删除的前置条件。
  obj_version objv;
  // 修改时间随快照传递，导出时零时间会被省略。
  ceph::real_time mtime;
  // 可选的借用属性表按名称保存二进制值，基类不负责释放。
  std::map<std::string, bufferlist> *pattrs{nullptr};
  
public:
  // 允许派生类先建立空快照，再填充所需状态。
  RGWMetadataObject() {}
  // 将调用者提供的版本和修改时间一并保存。
  RGWMetadataObject(const obj_version& v,
		    real_time m) : objv(v), mtime(m) {}
  // 管理器通过基类指针释放具体类型的快照。
  virtual ~RGWMetadataObject() {}
  // 返回快照自身的版本引用，供导出和条件删除使用。
  obj_version& get_version();
  // 导入处理器可取出输入携带的修改时间用于写回。
  real_time& get_mtime() { return mtime; }
  // 绑定外部属性表，表的有效期须覆盖后续访问。
  void set_pattrs(std::map<std::string, bufferlist> *_pattrs) {
    pattrs = _pattrs;
  }
  // 没有绑定属性表时调用方会得到空指针。
  std::map<std::string, bufferlist> *get_pattrs() {
    return pattrs;
  }

  // 派生类负责输出数据部分，键与版本由管理器统一输出。
  virtual void dump(Formatter *f) const {}
};

class RGWMetadataManager;

// 每种元数据通过处理器规定条目寻址、变更及枚举方式。
class RGWMetadataHandler {
  friend class RGWMetadataManager;

public:
  // 处理器构造和向管理器注册是两个独立步骤。
  RGWMetadataHandler() {}
  // 允许持有者通过统一接口销毁不同类型的处理器。
  virtual ~RGWMetadataHandler();
  // 返回注册表中唯一的类型名，也是复合键的首段。
  virtual std::string get_type() = 0;

  // 解析输入的数据部分并转交快照所有权，空指针表示输入无效。
  virtual RGWMetadataObject *get_meta_obj(JSONObj *jo, const obj_version& objv, const ceph::real_time& mtime) = 0;

  // 成功时交出新快照，管理器使用完后负责删除。
  virtual int get(std::string& entry, RGWMetadataObject **obj, optional_yield, const DoutPrefixProvider *dpp) = 0;
  // 借用输入快照执行导入，版本跟踪器还可带回本地读版本。
  virtual int put(std::string& entry,
                  RGWMetadataObject *obj,
                  RGWObjVersionTracker& objv_tracker,
                  optional_yield, 
                  const DoutPrefixProvider *dpp,
                  RGWMDLogSyncType type,
                  bool from_remote_zone) = 0;
  // 依据管理器先前读取的版本尝试移除指定条目。
  virtual int remove(std::string& entry, RGWObjVersionTracker& objv_tracker, optional_yield, const DoutPrefixProvider *dpp) = 0;

  // 由具体类型决定如何执行变更回调，不支持时可直接拒绝。
  virtual int mutate(const std::string& entry,
		     const ceph::real_time& mtime,
		     RGWObjVersionTracker *objv_tracker,
                     optional_yield y,
                     const DoutPrefixProvider *dpp,
		     RGWMDLogStatus op_type,
		     std::function<int()> f) = 0;

  // 按起始标记建立类型私有的枚举句柄，成功后须配对结束。
  virtual int list_keys_init(const DoutPrefixProvider *dpp, const std::string& marker, void **phandle) = 0;
  // 从现有句柄取页，过滤后返回的键数可能小于扫描上限。
  virtual int list_keys_next(const DoutPrefixProvider *dpp, void *handle, int max, std::list<std::string>& keys, bool *truncated) = 0;
  // 释放类型私有的枚举资源，随后句柄不再有效。
  virtual void list_keys_complete(void *handle) = 0;

  // 取出可传回初始化接口的续列位置。
  virtual std::string get_marker(void *handle) = 0;

  // 默认把条目归入零号分片，特殊布局由派生类覆盖。
  virtual int get_shard_id(const std::string& entry, int *shard_id) {
    *shard_id = 0;
    return 0;
  }
  // the section of this handler is not listed as one of the metadata
  // sections that are synced between the zones of a zonegroup
  // 默认参与跨区域同步，返回假时管理器会从同步列表中排除该类型。
  virtual bool is_synced() const { return true; }
  // 向指定管理器登记自身，重复的类型名会被拒绝。
  virtual int attach(RGWMetadataManager *manager);
};

class RGWMetadataTopHandler;

// 按元数据类型分派请求，并管理跨页调用所需的外层句柄。
class RGWMetadataManager {
  friend class RGWMetadataHandler;

  // 类中声明了进程上下文指针，当前构造函数没有给它赋值。
  CephContext *cct;
  // 类型名映射到借用的处理器指针，注册不会接管所有权。
  std::map<std::string, RGWMetadataHandler *> handlers;
  // 管理器单独拥有顶层处理器，空类型的查询由它回答。
  std::unique_ptr<RGWMetadataTopHandler> md_top_handler;

  // 拆出条目并选择处理器，未知的非空类型返回缺项。
  int find_handler(const std::string& metadata_key, RGWMetadataHandler **handler, std::string& entry);
  // 按处理器声明的类型注册，禁止替换已登记的同名处理器。
  int register_handler(RGWMetadataHandler *handler);

public:
  // 构造时创建负责枚举同步类型的顶层处理器。
  RGWMetadataManager();
  // 销毁自有顶层处理器，注册表中的外部对象由各自持有者释放。
  ~RGWMetadataManager();

  // 只在注册表按类型查找，未注册时返回空指针。
  RGWMetadataHandler *get_handler(const std::string& type);

  // 按复合键读取并导出版本、可选修改时间及数据。
  int get(std::string& metadata_key, Formatter *f, optional_yield y, const DoutPrefixProvider *dpp);
  // 先用请求键路由再解析输入，按需向调用者返回处理器读到的版本。
  int put(std::string& metadata_key, bufferlist& bl, optional_yield y,
          const DoutPrefixProvider *dpp,
          RGWMDLogSyncType sync_mode,
          bool from_remote_zone,
          obj_version *existing_version = NULL);
  // 先读取当前快照，再把读版本交给处理器执行删除。
  int remove(std::string& metadata_key, optional_yield y, const DoutPrefixProvider *dpp);

  // 将操作类型、版本与变更函数转给键所属的处理器。
  int mutate(const std::string& metadata_key,
	     const ceph::real_time& mtime,
	     RGWObjVersionTracker *objv_tracker,
             optional_yield y,
             const DoutPrefixProvider *dpp,
	     RGWMDLogStatus op_type,
	     std::function<int()> f);

  // 省略标记时从该类型的起始位置枚举。
  int list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, void **phandle);
  // 成功时返回同时保存处理器和内部游标的外层句柄。
  int list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void **phandle);
  // 复用初始化时选定的处理器，避免每页重新解析类型。
  int list_keys_next(const DoutPrefixProvider *dpp, void *handle, int max, std::list<std::string>& keys, bool *truncated);
  // 先结束内部枚举，再销毁外层句柄。
  void list_keys_complete(void *handle);

  // 从尚未释放的句柄取得处理器定义的续列标记。
  std::string get_marker(void *handle);

  void dump_log_entry(cls::log::entry& entry, Formatter *f);

  // 只追加允许其他区域同步的注册类型。
  void get_sections(std::list<std::string>& sections);

  // 按首个冒号拆键，无冒号时只赋类型而不改写条目参数。
  void parse_metadata_key(const std::string& metadata_key, std::string& type, std::string& entry);

  // 按类型请求条目分片号，未注册的类型返回参数错误。
  int get_shard_id(const std::string& section, const std::string& key, int *shard_id);
};

// 分片数须大于零，调用方可选择是否同时接收数值编号。
void rgw_shard_name(const std::string& prefix, unsigned max_shards, const std::string& key, std::string& name, int *shard_id);
// 将分区和条目的哈希异或后按非零分片数取模。
void rgw_shard_name(const std::string& prefix, unsigned max_shards, const std::string& section, const std::string& key, std::string& name);
// 已知编号时直接拼接十进制后缀，无须重新计算哈希。
void rgw_shard_name(const std::string& prefix, unsigned shard_id, std::string& name);

// 导入前限定属性命名空间，防止原始扩展属性覆盖内部版本信息。
// metadata reads only return attrs under RGW_ATTR_PREFIX, but a put would
// write any other name as a raw xattr, such as the one cls_version keeps
bool rgw_metadata_attrs_valid(const DoutPrefixProvider* dpp,
                              const std::map<std::string, bufferlist>& attrs);

