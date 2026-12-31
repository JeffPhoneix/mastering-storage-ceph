// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=2 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * SAL implementation for the CORTX Daos backend
 *
 * Copyright (C) 2022 Seagate Technology LLC and/or its Affiliates
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <daos.h>
#include <daos_s3.h>
#include <uuid/uuid.h>

#include <map>
#include <set>
#include <string>
#include <vector>

#include "rgw_multi.h"
#include "rgw_notify.h"
#include "rgw_putobj_processor.h"
#include "rgw_rados.h"
#include "rgw_role.h"
#include "rgw_sal_store.h"

inline bool IsDebuggerAttached() {
#ifdef DEBUG
  char buf[4096];

  const int status_fd = ::open("/proc/self/status", O_RDONLY);
  if (status_fd == -1) return false;

  const ssize_t num_read = ::read(status_fd, buf, sizeof(buf) - 1);
  ::close(status_fd);

  if (num_read <= 0) return false;

  buf[num_read] = '\0';
  constexpr char tracerPidString[] = "TracerPid:";
  const auto tracer_pid_ptr = ::strstr(buf, tracerPidString);
  if (!tracer_pid_ptr) return false;

  for (const char* characterPtr = tracer_pid_ptr + sizeof(tracerPidString) - 1;
       characterPtr <= buf + num_read; ++characterPtr) {
    if (::isspace(*characterPtr))
      continue;
    else
      return ::isdigit(*characterPtr) != 0 && *characterPtr != '0';
  }
#endif  // DEBUG
  return false;
}

inline void DebugBreak() {
#ifdef DEBUG
  // only break into the debugger if the debugger is attached
  if (IsDebuggerAttached())
    raise(SIGINT);  // breaks into GDB and stops, can be continued
#endif              // DEBUG
}

inline int NotImplementedLog(const DoutPrefixProvider* ldpp,
                             const char* filename, int linenumber,
                             const char* functionname) {
  if (ldpp)
    ldpp_dout(ldpp, 20) << filename << "(" << linenumber << ") " << functionname
                        << ": Not implemented" << dendl;
  return 0;
}

inline int NotImplementedGdbBreak(const DoutPrefixProvider* ldpp,
                                  const char* filename, int linenumber,
                                  const char* functionname) {
  NotImplementedLog(ldpp, filename, linenumber, functionname);
  DebugBreak();
  return 0;
}

#define DAOS_NOT_IMPLEMENTED_GDB_BREAK(ldpp) \
  NotImplementedGdbBreak(ldpp, __FILE__, __LINE__, __FUNCTION__)
#define DAOS_NOT_IMPLEMENTED_LOG(ldpp) \
  NotImplementedLog(ldpp, __FILE__, __LINE__, __FUNCTION__)

namespace rgw::sal {

// 桶、用户和对象通过驱动借用同一池连接。
class DaosStore;
// 读写操作依赖具体对象包装提供 DS3 句柄。
class DaosObject;

#ifdef DEBUG
// Prepends each log entry with the "filename(source_line) function_name". Makes
// it simple to
//  associate log entries with the source that generated the log entry
#undef ldpp_dout
#define ldpp_dout(dpp, v)                                                     \
  if (decltype(auto) pdpp = (dpp);                                            \
      pdpp) /* workaround -Wnonnull-compare for 'this' */                     \
  dout_impl(pdpp->get_cct(), ceph::dout::need_dynamic(pdpp->get_subsys()), v) \
          pdpp->gen_prefix(*_dout)                                            \
      << __FILE__ << "(" << __LINE__ << ") " << __FUNCTION__ << " - "
#endif  // DEBUG

// 用户主记录将资料、版本和属性放在同一个编码区。
struct DaosUserInfo {
  // 保存用户标识、邮箱和访问键等资料。
  RGWUserInfo info;
  // 写入前用数字版本检查调用者是否基于同一份记录修改。
  obj_version user_version;
  // 用户扩展属性随资料整体替换。
  rgw::sal::Attrs attrs;

  // 按第三版格式依次写入资料、版本和属性。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 3, bl);
    encode(info, bl);
    encode(user_version, bl);
    encode(attrs, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复三部分，供加载和写前检查共用。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(info, bl);
    decode(user_version, bl);
    decode(attrs, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(DaosUserInfo);

// 接收 SAL 的事件信息，当前两个发布阶段均为占位实现。
class DaosNotification : public StoreNotification {
 public:
  // 源对象、目标对象和事件类型交给通知基类保存。
  DaosNotification(Object* _obj,
                   Object* _src_obj,
                   const rgw::notify::EventTypeList& _types)
      : StoreNotification(_obj, _src_obj, _types) {}
  // 析构时没有待取消的后端预留。
  ~DaosNotification() = default;

  // 返回零但没有为通知分配队列空间。
  virtual int publish_reserve(const DoutPrefixProvider* dpp,
                              RGWObjTags* obj_tags = nullptr) override {
    return DAOS_NOT_IMPLEMENTED_LOG(dpp);
  }
  // 完成写入后的通知调用也不会实际投递事件。
  virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
                             const ceph::real_time& mtime,
                             const std::string& etag,
                             const std::string& version) override {
    return DAOS_NOT_IMPLEMENTED_LOG(dpp);
  }
};

// 将 SAL 用户资料和 DS3 用户索引联系起来。
class DaosUser : public StoreUser {
 private:
  // 借用驱动访问用户记录和桶工厂。
  DaosStore* store;
  // 保存访问键字符串的地址，供 DS3 描述符借用，重新编码会重建数组。
  std::vector<const char*> access_ids;

 public:
  // 仅知道用户标识时先构造包装，随后可加载完整记录。
  DaosUser(DaosStore* _st, const rgw_user& _u) : StoreUser(_u), store(_st) {}
  // 索引查询可直接传入资料，读版本和扩展属性仍需另行加载。
  DaosUser(DaosStore* _st, const RGWUserInfo& _i) : StoreUser(_i), store(_st) {}
  // 只关联驱动，用户身份留待后续设置。
  DaosUser(DaosStore* _st) : store(_st) {}
  // 默认复制也会复制访问键地址，写入前须重新组装描述符。
  DaosUser(DaosUser& _o) = default;
  // 空构造没有设置驱动指针，不能直接访问池。
  DaosUser() {}

  // 复制当前用户包装，共用原驱动。
  virtual std::unique_ptr<User> clone() override {
    return std::make_unique<DaosUser>(*this);
  }
  // 通过 existed 区分已有桶和新桶，成功后输出桶由调用方持有。
  virtual int create_bucket(
      const DoutPrefixProvider* dpp, const rgw_bucket& b,
      const std::string& zonegroup_id, rgw_placement_rule& placement_rule,
      std::string& swift_ver_location, const RGWQuotaInfo* pquota_info,
      const RGWAccessControlPolicy& policy, Attrs& attrs, RGWBucketInfo& info,
      obj_version& ep_objv, bool exclusive, bool obj_lock_enabled,
      bool* existed, req_info& req_info, std::unique_ptr<Bucket>* bucket,
      optional_yield y) override;
  // 属性单读入口未实现，完整加载会恢复属性。
  virtual int read_attrs(const DoutPrefixProvider* dpp,
                         optional_yield y) override;
  // 按键合并缓存并以非独占模式保存用户。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp,
                                    Attrs& new_attrs,
                                    optional_yield y) override;
  // 统计值和最近同步时间不会由该接口填充。
  virtual int read_stats(const DoutPrefixProvider* dpp, optional_yield y,
                         RGWStorageStats* stats,
                         ceph::real_time* last_stats_sync = nullptr,
                         ceph::real_time* last_stats_update = nullptr) override;
  // 不提交异步读取，调用者不能等待此接口触发回调。
  virtual int read_stats_async(const DoutPrefixProvider* dpp,
                               boost::intrusive_ptr<ReadStatsCB> cb) override;
  // 未跟踪待完成的用户统计刷新。
  virtual int complete_flush_stats(const DoutPrefixProvider* dpp,
                                   optional_yield y) override;
  // 用户用量查询未提供分页记录。
  virtual int read_usage(
      const DoutPrefixProvider* dpp, uint64_t start_epoch, uint64_t end_epoch,
      uint32_t max_entries, bool* is_truncated, RGWUsageIter& usage_iter,
      std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  // 指定时段的用量不会在这里裁剪。
  virtual int trim_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                         uint64_t end_epoch) override;

  // 成功时同时替换资料、属性和读版本。
  virtual int load_user(const DoutPrefixProvider* dpp,
                        optional_yield y) override;
  // 版本不符可返回取消，独占请求命中相符版本时跳过覆盖。
  virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y,
                         bool exclusive,
                         RGWUserInfo* old_info = nullptr) override;
  // 按当前用户资料提供删除所需的索引字段。
  virtual int remove_user(const DoutPrefixProvider* dpp,
                          optional_yield y) override;

  /** Read user info without loading it */
  // 只填充输出记录，供写前比较而不覆盖本地修改。
  int read_user(const DoutPrefixProvider* dpp, std::string name,
                DaosUserInfo* duinfo);

  // 返回的描述符借用调用方缓冲区和成员中的访问键数组。
  std::unique_ptr<struct ds3_user_info> get_encoded_info(bufferlist& bl,
                                                         obj_version& obj_ver);

  // 桶实现可以直接访问关联用户的私有状态。
  friend class DaosBucket;
};

// RGWBucketInfo and other information that are shown when listing a bucket is
// represented in struct DaosBucketInfo. The structure is encoded and stored
// as the value of the global bucket instance index.
// TODO: compare pros and cons of separating the bucket_attrs (ACLs, tag etc.)
// into a different index.
// 桶列表和按名加载使用同一种持久化记录。
struct DaosBucketInfo {
  // 桶标识、所有者、版本控制标志和放置配置均在这里。
  RGWBucketInfo info;

  // 保存桶元数据版本，与对象键中的实例标识分开。
  obj_version bucket_version;
  // 记录桶元数据的修改时刻，独立于桶创建时间。
  ceph::real_time mtime;

  // 扩展属性随桶信息一起编码，列桶时只取前面的资料。
  rgw::sal::Attrs bucket_attrs;

  // 第四版格式把修改时间放在版本与属性之间。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 4, bl);
    encode(info, bl);
    encode(bucket_version, bl);
    encode(mtime, bl);
    encode(bucket_attrs, bl);  // rgw_cache.h example for a map
    ENCODE_FINISH(bl);
  }

  // 沿同一迭代器按字段顺序还原整个桶记录。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(info, bl);
    decode(bucket_version, bl);
    decode(mtime, bl);
    decode(bucket_attrs, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(DaosBucketInfo);

// 桶包装保存元数据，并为其下对象按需提供打开的容器。
class DaosBucket : public StoreBucket {
 private:
  // 通过所属驱动取得池连接，桶本身不负责断开连接。
  DaosStore* store;
  // 内存策略单独保存，更新它不会自动写回桶记录。
  RGWAccessControlPolicy acls;

 public:
  /** Container ds3b handle */
  // 空指针表示当前包装未持有打开的桶句柄。
  ds3_bucket_t* ds3b = nullptr;

  // 只绑定驱动，尚未指定桶。
  DaosBucket(DaosStore* _st) : store(_st), acls() {}

  // 复制只沿用驱动，策略和句柄重新初始化，未复制原桶基类状态。
  DaosBucket(const DaosBucket& _daos_bucket)
      : store(_daos_bucket.store), acls(), ds3b(nullptr) {
    // TODO: deep copy all objects
  }

  // 先绑定用户，桶标识可稍后补充。
  DaosBucket(DaosStore* _st, User* _u) : StoreBucket(_u), store(_st), acls() {}

  // 从桶键构造待加载的包装。
  DaosBucket(DaosStore* _st, const rgw_bucket& _b)
      : StoreBucket(_b), store(_st), acls() {}

  // 从列桶条目初始化基类中的桶状态。
  DaosBucket(DaosStore* _st, const RGWBucketEnt& _e)
      : StoreBucket(_e), store(_st), acls() {}

  // 直接接收已有桶资料，不发起后端查询。
  DaosBucket(DaosStore* _st, const RGWBucketInfo& _i)
      : StoreBucket(_i), store(_st), acls() {}

  // 同时指定桶键和用户，供加载或新建路径使用。
  DaosBucket(DaosStore* _st, const rgw_bucket& _b, User* _u)
      : StoreBucket(_b, _u), store(_st), acls() {}

  // 将列举条目关联到给定用户。
  DaosBucket(DaosStore* _st, const RGWBucketEnt& _e, User* _u)
      : StoreBucket(_e, _u), store(_st), acls() {}

  // 用现成元数据和用户构造桶，句柄仍延迟打开。
  DaosBucket(DaosStore* _st, const RGWBucketInfo& _i, User* _u)
      : StoreBucket(_i, _u), store(_st), acls() {}

  // 桶析构会尝试关闭自身的 DS3 句柄。
  ~DaosBucket();

  // 返回绑定当前桶的对象，桶须在对象操作期间存活。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
  // 按前缀和分隔符列对象，普通列表只接受当前且非删除标记的条目。
  virtual int list(const DoutPrefixProvider* dpp, ListParams&, int,
                   ListResults&, optional_yield y) override;
  // 由删除子对象选项控制传给后端的销毁范围。
  virtual int remove(const DoutPrefixProvider* dpp, bool delete_children,
                     optional_yield y) override;
  // 绕过回收时固定请求连同子对象销毁。
  virtual int remove_bypass_gc(int concurrent_max,
                               bool keep_index_consistent,
                               optional_yield y,
                               const DoutPrefixProvider* dpp) override;
  // 返回可修改的缓存策略引用。
  virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
  // 只更新本地策略，没有持久化编码后的桶属性。
  virtual int set_acl(const DoutPrefixProvider* dpp,
                      RGWAccessControlPolicy& acl, optional_yield y) override;
  // 加载元数据并把放置配置设为默认目标。
  virtual int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 未提供分片统计和版本输出。
  virtual int read_stats(const DoutPrefixProvider* dpp,
                         const bucket_index_layout_generation& idx_layout,
                         int shard_id, std::string* bucket_ver,
                         std::string* master_ver,
                         std::map<RGWObjCategory, RGWStorageStats>& stats,
                         std::string* max_marker = nullptr,
                         bool* syncstopped = nullptr) override;
  // 异步统计占位实现不会调用完成回调。
  virtual int read_stats_async(const DoutPrefixProvider* dpp,
                               const bucket_index_layout_generation& idx_layout,
                               int shard_id,
                               boost::intrusive_ptr<ReadStatsCB> ctx) override;
  // 不向用户记录汇总桶统计。
  virtual int sync_owner_stats(const DoutPrefixProvider* dpp,
                               optional_yield y) override;
  // 此驱动未接入桶分片检查。
  virtual int check_bucket_shards(const DoutPrefixProvider* dpp) override;
  // 请求更换桶所有者不会改动后端记录。
  virtual int chown(const DoutPrefixProvider* dpp,
                    const rgw_owner& new_user,
                    const std::string& new_owner_name,
                    optional_yield y) override;
  // 整体写回桶信息，当前实现未使用独占标志和传入时间。
  virtual int put_info(const DoutPrefixProvider* dpp, bool exclusive,
                       ceph::real_time mtime) override;
  // 比较缓存的所有者，调用前需确保已加载桶信息。
  virtual bool is_owner(User* user) override;
  // 该入口未列举对象，不能用成功返回值证明桶为空。
  virtual int check_empty(const DoutPrefixProvider* dpp,
                          optional_yield y) override;
  // 未执行容量或数量限制检查。
  virtual int check_quota(const DoutPrefixProvider* dpp, RGWQuota& quota,
                          uint64_t obj_size, optional_yield y,
                          bool check_size_only = false) override;
  // 合入传入属性后写回整个桶记录。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& attrs,
                                    optional_yield y) override;
  // 不依据外部修改时间检测缓存是否过期。
  virtual int try_refresh_info(const DoutPrefixProvider* dpp,
                               ceph::real_time* pmtime) override;
  // 不提供按时间范围查询桶用量的结果。
  virtual int read_usage(
      const DoutPrefixProvider* dpp, uint64_t start_epoch, uint64_t end_epoch,
      uint32_t max_entries, bool* is_truncated, RGWUsageIter& usage_iter,
      std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  // 未实现按时间段裁剪桶用量。
  virtual int trim_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                         uint64_t end_epoch) override;
  // 没有独立的索引解绑路径，不能用此接口删除对象。
  virtual int remove_objs_from_index(
      const DoutPrefixProvider* dpp,
      std::list<rgw_obj_index_key>& objs_to_unlink) override;
  // 不计算已有统计与重算统计的差异。
  virtual int check_index(
      const DoutPrefixProvider* dpp,
      std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
      std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) override;
  // 桶列举直接依赖 DS3，无单独的索引重建实现。
  virtual int rebuild_index(const DoutPrefixProvider* dpp) override;
  // 不向后端设置对象标签超时。
  virtual int set_tag_timeout(const DoutPrefixProvider* dpp,
                              uint64_t timeout) override;
  // 桶实例清理入口没有执行销毁。
  virtual int purge_instance(const DoutPrefixProvider* dpp) override;
  // 克隆沿用上面的复制构造行为，不会复用已打开的桶。
  virtual std::unique_ptr<Bucket> clone() override {
    return std::make_unique<DaosBucket>(*this);
  }
  // 可按上传标识恢复会话，省略时可供新上传初始化。
  virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
      const std::string& oid,
      std::optional<std::string> upload_id = std::nullopt, ACLOwner owner = {},
      ceph::real_time mtime = real_clock::now()) override;
  // 未完成上传与普通对象分开列举，返回上传包装和公共前缀。
  virtual int list_multiparts(
      const DoutPrefixProvider* dpp, const std::string& prefix,
      std::string& marker, const std::string& delim, const int& max_uploads,
      std::vector<std::unique_ptr<MultipartUpload>>& uploads,
      std::map<std::string, bool>* common_prefixes,
      bool* is_truncated) override;
  // 桶级中止没有逐项移除上传会话。
  virtual int abort_multiparts(const DoutPrefixProvider* dpp,
                               CephContext* cct) override;

  // 首次按桶名打开，重复调用复用已有句柄。
  int open(const DoutPrefixProvider* dpp);
  // 关闭后清空句柄，即使后端报告错误也不保留指针。
  int close(const DoutPrefixProvider* dpp);
  // 仅判断本地指针，未重新确认远端桶是否存在。
  bool is_open() { return ds3b != nullptr; }
  // 编码结果引用传入缓冲区，使用描述符期间须保留该缓冲区。
  std::unique_ptr<struct ds3_bucket_info> get_encoded_info(
      bufferlist& bl, ceph::real_time mtime);

  // 驱动可访问桶的内部状态以构造和加载包装。
  friend class DaosStore;
};

// 将区域组中的某个放置层配置暴露给 SAL。
class DaosPlacementTier : public StorePlacementTier {
  // 保留来源驱动指针，不持有池连接的所有权。
  DaosStore* store;
  // 按值保存命中的层配置，查询不依赖原映射迭代器。
  RGWZoneGroupPlacementTier tier;

 public:
  // 复制选定的配置供后续策略查询。
  DaosPlacementTier(DaosStore* _store, const RGWZoneGroupPlacementTier& _tier)
      : store(_store), tier(_tier) {}
  // 配置副本随包装销毁。
  virtual ~DaosPlacementTier() = default;

  // 返回层配置中的类型名称。
  virtual const std::string& get_tier_type() { return tier.tier_type; }
  // 由配置判断该层是否属于 S3 类型。
  virtual bool is_tier_type_s3() { return (tier.is_tier_type_s3()); }
  // 取出此层对应的存储类名称。
  virtual const std::string& get_storage_class() { return tier.storage_class; }
  // 指示迁移后是否保留头对象。
  virtual bool retain_head_object() { return tier.retain_head_object; }
  // 指示迁移是否保留当前版本。
  virtual bool retain_current_version() { return tier.retain_current_version; }
  // 查询能否在读取时触发恢复。
  virtual bool allow_read_through() { return tier.allow_read_through; }
  // 读取触发恢复时，保留期限以天计。
  virtual uint64_t get_read_through_restore_days() { return tier.read_through_restore_days; }
  // 允许直接修改本包装中的配置副本。
  RGWZoneGroupPlacementTier& get_rt() { return tier; }
};

// 基于区域组快照回答放置目标和区域成员查询。
class DaosZoneGroup : public StoreZoneGroup {
  // 用于构造放置层及克隆区域组。
  DaosStore* store;
  // 只读配置副本决定本实例可查询的目标范围。
  const RGWZoneGroup group;
  // 预留的空字符串，当前查询没有引用它。
  std::string empty;

 public:
  // 未提供区域组时使用默认构造的配置。
  DaosZoneGroup(DaosStore* _store) : store(_store), group() {}
  // 指定配置时复制整个区域组。
  DaosZoneGroup(DaosStore* _store, const RGWZoneGroup& _group)
      : store(_store), group(_group) {}
  // 区域组配置随本实例释放。
  virtual ~DaosZoneGroup() = default;

  // 借用配置中的区域组标识。
  virtual const std::string& get_id() const override { return group.get_id(); };
  // 返回区域组的配置名称。
  virtual const std::string& get_name() const override {
    return group.get_name();
  };
  // 通常比较区域组标识，主区域组还接受空标识。
  virtual int equals(const std::string& other_zonegroup) const override {
    return group.equals(other_zonegroup);
  };
  // 仅按名称检查放置目标表。
  virtual bool placement_target_exists(std::string& target) const override;
  // 由组配置判断是否为主区域组。
  virtual bool is_master_zonegroup() const override {
    return group.is_master_zonegroup();
  };
  // 提供对外接口使用的区域组名。
  virtual const std::string& get_api_name() const override {
    return group.api_name;
  };
  // 将所有放置目标名追加到调用者的集合。
  virtual void get_placement_target_names(
      std::set<std::string>& names) const override;
  // 返回组配置选定的默认放置目标名称。
  virtual const std::string& get_default_placement_name() const override {
    return group.default_placement.name;
  };
  // 以组内主机名覆盖输出列表。
  virtual int get_hostnames(std::list<std::string>& names) const override {
    names = group.hostnames;
    return 0;
  };
  // 单独返回 S3 网站端点使用的主机名列表。
  virtual int get_s3website_hostnames(
      std::list<std::string>& names) const override {
    names = group.hostnames_s3website;
    return 0;
  };
  // 统计配置中登记的区域数。
  virtual int get_zone_count() const override { return group.zones.size(); }
  // 先按目标名再按存储类查找，任一层缺失都返回找不到。
  virtual int get_placement_tier(const rgw_placement_rule& rule,
                                 std::unique_ptr<PlacementTier>* tier);
  // 克隆保留组配置快照并共享驱动。
  virtual std::unique_ptr<ZoneGroup> clone() override {
    return std::make_unique<DaosZoneGroup>(store, group);
  }
  // 以只读引用提供配置，供区域创建组副本。
  const RGWZoneGroup& get_group() { return group; }
};

// 驱动内嵌的区域持有本地默认放置配置。
class DaosZone : public StoreZone {
 protected:
  // 供构造区域组和克隆区域时沿用。
  DaosStore* store;
  // 提供域名称与标识，构造函数中分配。
  RGWRealm* realm{nullptr};
  // 当前只内嵌一个区域组，按标识查询也基于它。
  DaosZoneGroup zonegroup;
  // 保存外部可见的端点和日志配置。
  RGWZone* zone_public_config{
      nullptr}; /* external zone params, e.g., entrypoints, log flags, etc. */
  // 放置校验及压缩类型查询依赖这份内部参数。
  RGWZoneParams* zone_params{
      nullptr}; /* internal zone params, e.g., rados pools */
  // 保存当前周期对象，供查询周期标识。
  RGWPeriod* current_period{nullptr};
  // 构造时从区域参数取得的标识副本。
  rgw_zone_id cur_zone_id;

 public:
  // 为未指定区域组的驱动建立默认区域环境。
  DaosZone(DaosStore* _store) : store(_store), zonegroup(_store) {
    // 分别创建域、公开配置、内部参数和周期对象。
    realm = new RGWRealm();
    zone_public_config = new RGWZone();
    zone_params = new RGWZoneParams();
    current_period = new RGWPeriod();
    // 缓存初始区域标识，后续查询无需重新取值。
    cur_zone_id = rgw_zone_id(zone_params->get_id());

    // XXX: only default and STANDARD supported for now
    RGWZonePlacementInfo info;
    RGWZoneStorageClasses sc;
    // 仅登记标准存储类，两个可选参数均留空。
    sc.set_storage_class("STANDARD", nullptr, nullptr);
    info.storage_classes = sc;
    // 将这组存储类挂到默认放置目标。
    zone_params->placement_pools["default"] = info;
  }
  // 传入区域组时沿用其配置，区域内部参数仍重新创建。
  DaosZone(DaosStore* _store, DaosZoneGroup _zg)
      : store(_store), zonegroup(_zg) {
    // 为新区域单独分配配置对象，未从组中读取已有区域参数。
    realm = new RGWRealm();
    zone_public_config = new RGWZone();
    zone_params = new RGWZoneParams();
    current_period = new RGWPeriod();
    // 以新建的内部参数确定本地标识。
    cur_zone_id = rgw_zone_id(zone_params->get_id());

    // XXX: only default and STANDARD supported for now
    RGWZonePlacementInfo info;
    RGWZoneStorageClasses sc;
    // 指定区域组也只初始化标准存储类。
    sc.set_storage_class("STANDARD", nullptr, nullptr);
    info.storage_classes = sc;
    // 将固定放置配置写入本地池映射。
    zone_params->placement_pools["default"] = info;
  }
  // 默认析构未显式释放构造时分配的裸指针对象。
  ~DaosZone() = default;

  // 克隆重新构造默认区域，不复制现有区域组和周期。
  virtual std::unique_ptr<Zone> clone() override {
    return std::make_unique<DaosZone>(store);
  }
  // 直接借用内嵌区域组。
  virtual ZoneGroup& get_zonegroup() override;
  // 返回当前组的独立副本，不按传入标识筛选。
  virtual int get_zonegroup(const std::string& id,
                            std::unique_ptr<ZoneGroup>* zonegroup) override;
  // 返回构造时缓存的区域标识。
  virtual const rgw_zone_id& get_id() override;
  // 区域名直接来自内部参数。
  virtual const std::string& get_name() const override;
  // 本区固定允许写入。
  virtual bool is_writeable() override;
  // 始终报告没有可用重定向端点。
  virtual bool get_redirect_endpoint(std::string* endpoint) override;
  // 返回当前周期对象中的标识。
  virtual const std::string& get_current_period_id() override;
  // 借用区域参数中的系统访问键。
  virtual const RGWAccessKey& get_system_key() {
    return zone_params->system_key;
  }
  // 从所属域取得名称。
  virtual const std::string& get_realm_name() { return realm->get_name(); }
  // 从所属域取得标识。
  virtual const std::string& get_realm_id() { return realm->get_id(); }
  // 当前区域固定报告网关层类型。
  virtual const std::string_view get_tier_type() { return "rgw"; }

  // 驱动直接使用区域参数检查放置和压缩配置。
  friend class DaosStore;
};

// 提供脚本管理接口，当前脚本与包操作均报告找不到。
class DaosLuaManager : public StoreLuaManager {
  // 保存所属驱动，现有占位操作未访问存储。
  DaosStore* store;

 public:
  // 构造时仅记录驱动指针。
  DaosLuaManager(DaosStore* _s) : store(_s) {}
  // 没有脚本执行环境需要在此销毁。
  virtual ~DaosLuaManager() = default;

  // 读取脚本返回不存在，不填充内容。
  virtual int get_script(const DoutPrefixProvider* dpp, optional_yield y,
                         const std::string& key, std::string& script) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };

  // 写入请求返回错误，未保存脚本。
  virtual int put_script(const DoutPrefixProvider* dpp, optional_yield y,
                         const std::string& key,
                         const std::string& script) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };

  // 删除请求不会修改脚本存储。
  virtual int del_script(const DoutPrefixProvider* dpp, optional_yield y,
                         const std::string& key) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };

  // 添加包返回错误，未登记包名。
  virtual int add_package(const DoutPrefixProvider* dpp, optional_yield y,
                          const std::string& package_name) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };

  // 移除包时同样报告找不到。
  virtual int remove_package(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& package_name) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };

  // 不生成可用的包清单。
  virtual int list_packages(const DoutPrefixProvider* dpp, optional_yield y,
                            rgw::lua::packages_t& packages) override {
    DAOS_NOT_IMPLEMENTED_LOG(dpp);
    return -ENOENT;
  };
};

// 对象包装把桶内键、打开的正文句柄和序列化元数据联系起来。
class DaosObject : public StoreObject {
 private:
  // 借用驱动获取上下文及上传会话连接。
  DaosStore* store;
  // 对象访问策略缓存，与后端编码属性分开维护。
  RGWAccessControlPolicy acls;

 public:
  // 读操作负责解析版本和传递含首尾的读取范围。
  struct DaosReadOp : public StoreReadOp {
   private:
    // 借用源对象，准备时会更新其键、标签与大小。
    DaosObject* source;

   public:
    // 绑定源对象，构造阶段不打开后端句柄。
    DaosReadOp(DaosObject* _source);

    // 版本桶未指定实例时通过最新链接解析目标。
    virtual int prepare(optional_yield y,
                        const DoutPrefixProvider* dpp) override;

    /*
     * Both `read` and `iterate` read up through index `end`
     * *inclusive*. The number of bytes that could be returned is
     * `end - ofs + 1`.
     */
    // 将指定区间读到输出缓冲区，返回后端状态。
    virtual int read(int64_t off, int64_t end, bufferlist& bl, optional_yield y,
                     const DoutPrefixProvider* dpp) override;
    // 同步读取整个区间并调用一次数据处理回调。
    virtual int iterate(const DoutPrefixProvider* dpp, int64_t off, int64_t end,
                        RGWGetDataCB* cb, optional_yield y) override;

    // 读取单键属性，当前实现的成功分支会提前返回无数据。
    virtual int get_attr(const DoutPrefixProvider* dpp, const char* name,
                         bufferlist& dest, optional_yield y) override;
  };

  // 删除操作按源对象的后端键直接销毁对象。
  struct DaosDeleteOp : public StoreDeleteOp {
   private:
    // 源对象由调用方持有，删除前可能清除空版本标识。
    DaosObject* source;

   public:
    // 只保存源对象地址，执行时才打开桶。
    DaosDeleteOp(DaosObject* _source);

    // 直接返回 DS3 删除状态，未构造版本删除标记。
    virtual int delete_obj(const DoutPrefixProvider* dpp,
                           optional_yield y, uint32_t flags) override;
  };

  // 空值表示尚未打开或已关闭，析构依据该指针释放资源。
  ds3_obj_t* ds3o = nullptr;

  // 默认构造不绑定驱动或桶。
  DaosObject() = default;

  // 仅指定键时仍需在访问对象前关联桶。
  DaosObject(DaosStore* _st, const rgw_obj_key& _k)
      : StoreObject(_k), store(_st), acls() {}
  // 绑定已有桶与键，创建及查找均延迟执行。
  DaosObject(DaosStore* _st, const rgw_obj_key& _k, Bucket* _b)
      : StoreObject(_k, _b), store(_st), acls() {}

  // 默认复制也会复制裸句柄，两个包装没有独立打开对象。
  DaosObject(DaosObject& _o) = default;

  // 析构尝试关闭非空句柄。
  virtual ~DaosObject();

  // 将桶信息装入删除参数并执行删除操作。
  virtual int delete_object(const DoutPrefixProvider* dpp, optional_yield y,
                            uint32_t flags, std::list<rgw_obj_index_key>* remove_objs,
                            RGWObjVersionTracker* objv) override;
  // 复制接口没有写入目标或检查条件头。
  virtual int copy_object(
      const ACLOwner& owner, const rgw_user& remote_user,
      req_info* info, const rgw_zone_id& source_zone,
      rgw::sal::Object* dest_object, rgw::sal::Bucket* dest_bucket,
      rgw::sal::Bucket* src_bucket, const rgw_placement_rule& dest_placement,
      ceph::real_time* src_mtime, ceph::real_time* mtime,
      const ceph::real_time* mod_ptr, const ceph::real_time* unmod_ptr,
      bool high_precision_time, const char* if_match, const char* if_nomatch,
      const char* dest_if_match, const char* dest_if_nomatch,
      AttrsMod attrs_mod, bool copy_if_newer, Attrs& attrs,
      RGWObjCategory category, uint64_t olh_epoch,
      boost::optional<ceph::real_time> delete_at, std::string* version_id,
      std::string* tag, std::string* etag, void (*progress_cb)(off_t, void*),
      void* progress_data, rgw::sal::DataProcessorFactory* dp_factory,
      const DoutPrefixProvider* dpp, optional_yield y) override;
  // 返回对象本地的访问策略引用。
  virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
  // 只替换缓存策略，不提交属性记录。
  virtual int set_acl(const RGWAccessControlPolicy& acl) override {
    acls = acl;
    return 0;
  }

  // 从目录项恢复存在状态、长度、修改时间和标签。
  virtual int load_obj_state(const DoutPrefixProvider *dpp, optional_yield y,
                             bool follow_olh = true) override;
  // 以传入集合或缓存为底，按删除清单移除键后写回。
  virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                            Attrs* delattrs, optional_yield y, uint32_t flags) override;
  // 将当前对象属性读入缓存，未使用可选目标对象。
  virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp,
                            rgw_obj* target_obj = NULL) override;
  // 先读完整记录再替换指定键。
  virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                               optional_yield y,
                               const DoutPrefixProvider* dpp,
                               uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
  // 删除键时其余属性取自当前缓存。
  virtual int delete_obj_attrs(const DoutPrefixProvider* dpp,
                               const char* attr_name,
                               optional_yield y) override;
  // 按已加载的非零删除时间判断是否到期。
  virtual bool is_expired() override;
  // 生成新版本实例名，仅改变内存键。
  virtual void gen_rand_obj_instance_name() override;
  // 按默认复制构造克隆，已打开时需留意句柄别名。
  virtual std::unique_ptr<Object> clone() override {
    return std::make_unique<DaosObject>(*this);
  }
  // 返回分段上传的占位锁接口，不能据此推断互斥。
  virtual std::unique_ptr<MPSerializer> get_serializer(
      const DoutPrefixProvider* dpp, const std::string& lock_name) override;
  // 本地存储层迁移未实际执行。
  virtual int transition(Bucket* bucket,
                         const rgw_placement_rule& placement_rule,
                         const real_time& mtime, uint64_t olh_epoch,
                         const DoutPrefixProvider* dpp,
                         optional_yield y,
                         uint32_t flags) override;
  // 云端迁移不生成远端副本。
  virtual int transition_to_cloud(Bucket* bucket, rgw::sal::PlacementTier* tier,
                                  rgw_bucket_dir_entry& o,
                                  std::set<std::string>& cloud_targets,
                                  CephContext* cct, bool update_object,
                                  const DoutPrefixProvider* dpp,
                                  optional_yield y) override;
  // 云端恢复不回填进度或对象大小。
  virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
			   RGWObjTier& tier_config,
			   uint64_t olh_epoch,
			   std::optional<uint64_t> days,
		           bool& in_progress,
		           uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override;
  // 当前对任意两条放置规则都报告匹配。
  virtual bool placement_rules_match(rgw_placement_rule& r1,
                                     rgw_placement_rule& r2) override;
  virtual int dump_obj_layout(const DoutPrefixProvider* dpp, optional_yield y,
                              Formatter* f) override;

  /* Swift versioning */
  // 此入口没有从 Swift 历史版本恢复对象。
  virtual int swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
                                       const DoutPrefixProvider* dpp, optional_yield y) override;
  // 此入口不会创建 Swift 历史副本。
  virtual int swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
                                    const DoutPrefixProvider* dpp, optional_yield y) override;

  /* OPs */
  // 取得借用当前对象的读操作。
  virtual std::unique_ptr<ReadOp> get_read_op() override;
  // 取得借用当前对象的删除操作。
  virtual std::unique_ptr<DeleteOp> get_delete_op() override;

  /* OMAP */
  // 对象映射查询未返回指定键的值。
  virtual int omap_get_vals_by_keys(const DoutPrefixProvider* dpp,
                                    const std::string& oid,
                                    const std::set<std::string>& keys,
                                    Attrs* vals) override;
  // 映射写入不执行存在性检查。
  virtual int omap_set_val_by_key(const DoutPrefixProvider* dpp,
                                  const std::string& key, bufferlist& val,
                                  bool must_exist, optional_yield y) override;
  // 更改所有者入口返回零但未更新记录。
  virtual int chown(User& new_user, const DoutPrefixProvider* dpp,
                    optional_yield y) override;

  // 非空指针仅表明本地保留着句柄。
  bool is_open() { return ds3o != nullptr; };
  // Only lookup the object, do not create
  // 只打开已有对象，找不到时向上传递错误。
  int lookup(const DoutPrefixProvider* dpp);
  // Create the object, truncate if exists
  // 句柄已打开时直接复用，否则请求后端创建。
  int create(const DoutPrefixProvider* dpp);
  // Release the daos resources
  // 释放当前句柄并将指针清空。
  int close(const DoutPrefixProvider* dpp);
  // Write to object starting from offset
  // 按字节偏移写正文，目录信息另行提交。
  int write(const DoutPrefixProvider* dpp, bufferlist&& data, uint64_t offset);
  // Read size bytes from object starting from offset
  // 长度参数以字节计，调用后接收后端回填值。
  int read(const DoutPrefixProvider* dpp, bufferlist& data, uint64_t offset,
           uint64_t& size);
  // Get the object's dirent and attrs
  // 可省略目录项输出，读取属性时仍会消费目录项前缀。
  int get_dir_entry_attrs(const DoutPrefixProvider* dpp,
                          rgw_bucket_dir_entry* ent, Attrs* getattrs = nullptr);
  // Set the object's dirent and attrs
  // 目录项必传，省略属性时使用缓存值。
  int set_dir_entry_attrs(const DoutPrefixProvider* dpp,
                          rgw_bucket_dir_entry* ent, Attrs* setattrs = nullptr);
  // Marks this DAOS object as being the latest version and unmarks all other
  // versions as latest
  // 仅尝试更新原最新条目和链接，没有扫描所有历史版本。
  int mark_as_latest(const DoutPrefixProvider* dpp, ceph::real_time set_mtime);
  // get_bucket casted as DaosBucket*
  // 调用前要求对象已绑定 DAOS 桶。
  DaosBucket* get_daos_bucket() {
    return static_cast<DaosBucket*>(get_bucket());
  }
};

// A placeholder locking class for multipart upload.
// 分段上传的锁接口未实现跨请求互斥。
class MPDaosSerializer : public StoreMPSerializer {
 public:
  // 不保存锁名和对象，也不建立租约。
  MPDaosSerializer(const DoutPrefixProvider* dpp, DaosStore* store,
                   DaosObject* obj, const std::string& lock_name) {}

  // 返回零却未设置基类的持锁标志，也未取得租约，完成与中止请求仍可能交错。
  virtual int try_lock(const DoutPrefixProvider* dpp, utime_t dur,
                       optional_yield y) override {
    return DAOS_NOT_IMPLEMENTED_LOG(dpp);
  }
  // 没有锁状态可释放，返回零不代表曾持锁。
  virtual int unlock() override { return DAOS_NOT_IMPLEMENTED_LOG(nullptr); }
};

// 普通写入器分阶段创建对象、写正文、提交目录属性和版本链接。
class DaosAtomicWriter : public StoreWriter {
 protected:
  // 指向所属驱动，实际对象操作通过下方对象包装执行。
  rgw::sal::DaosStore* store;
  // 借用所有者信息供完成阶段填写目录项。
  const ACLOwner& owner;
  // 保留尾部放置规则指针，正文写入未据此另选目标。
  const rgw_placement_rule* ptail_placement_rule;
  // 保存逻辑头版本参数，当前切换最新链接未检查该值。
  uint64_t olh_epoch;
  // 借用请求标签，未将它用作隔离并发写入的对象键。
  const std::string& unique_tag;
  // 自有对象包装持有独立打开的句柄，桶仍来自请求。
  DaosObject obj;
  // 成功数据块的输入字节总和，从零开始，与计费长度分开。
  uint64_t total_data_size = 0;  // for total data being uploaded

 public:
  // 从传入对象取键和桶，构造写入器自己的目标。
  DaosAtomicWriter(const DoutPrefixProvider* dpp, optional_yield y,
                   rgw::sal::Object* obj,
                   DaosStore* _store, const rgw_user& _owner,
                   const rgw_placement_rule* _ptail_placement_rule,
                   uint64_t _olh_epoch, const std::string& _unique_tag);
  // 成员析构关闭目标句柄，没有自动删除未完成写入。
  ~DaosAtomicWriter() = default;

  // prepare to start processing object data
  // 取得目标句柄后才能写正文。
  virtual int prepare(optional_yield y) override;

  // Process a bufferlist
  // 按给定字节位置写块，空块不触发元数据提交。
  virtual int process(bufferlist&& data, uint64_t offset) override;

  // complete the operation and make its result visible to clients
  // 接收计费长度和属性，目录写入与版本链接更新分处不同调用。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time* mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at, const char* if_match,
                       const char* if_nomatch, const std::string* user_data,
                       rgw_zone_set* zones_trace, bool* canceled,
                       const req_context& rctx,
                       uint32_t flags) override;
};

// 单个分段的写入器，完成只提交本段信息。
class DaosMultipartWriter : public StoreWriter {
 protected:
  // 经驱动连接访问分段数据和属性。
  rgw::sal::DaosStore* store;
  // 借用上传会话取得桶名，要求其寿命覆盖写入操作。
  MultipartUpload* upload;
  // 构造时复制上传标识，用于定位所属会话。
  std::string upload_id;

  // Part parameters.
  // 数字分段号参与打开和提交分段信息。
  const uint64_t part_num;
  // 保存请求中的文本段号，后端定位使用数字段号。
  const std::string part_num_str;
  // 累加成功写入回填的字节数，初始为空段。
  uint64_t actual_part_size = 0;

  // 准备阶段取得的分段句柄由写入器析构关闭。
  ds3_part_t* ds3p = nullptr;
  // 据此避免关闭尚未取得的句柄。
  bool is_open() { return ds3p != nullptr; };

 public:
  // 固定上传标识和分段号，实际打开延迟到准备阶段。
  DaosMultipartWriter(const DoutPrefixProvider* dpp, optional_yield y,
                      MultipartUpload* _upload,
                      rgw::sal::Object* obj,
                      DaosStore* _store, const ACLOwner& owner,
                      const rgw_placement_rule* ptail_placement_rule,
                      uint64_t _part_num, const std::string& part_num_str)
      : StoreWriter(dpp, y),
        store(_store),
        upload(_upload),
        upload_id(_upload->get_upload_id()),
        part_num(_part_num),
        part_num_str(part_num_str) {}
  // 释放打开的分段，上传会话继续由调用方管理。
  virtual ~DaosMultipartWriter();

  // prepare to start processing object data
  // 按桶、上传标识和段号打开可写分段。
  virtual int prepare(optional_yield y) override;

  // Process a bufferlist
  // 偏移相对于当前分段起点，单位为字节。
  virtual int process(bufferlist&& data, uint64_t offset) override;

  // complete the operation and make its result visible to clients
  // 保存段号、标签、两种长度及压缩信息，供后续合并读取。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time* mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at, const char* if_match,
                       const char* if_nomatch, const std::string* user_data,
                       rgw_zone_set* zones_trace, bool* canceled,
                       optional_yield y,
                       uint32_t flags) override;

  // 引用上传会话关联的桶名。
  const std::string& get_bucket_name();
};

// 包装列分段时解码出的单段记录。
class DaosMultipartPart : public StoreMultipartPart {
 protected:
  // 同时保存实际大小、计费大小和校验合并所需的信息。
  RGWUploadPartInfo info;

 public:
  // 先构造空包装，再由上传会话解码填充。
  DaosMultipartPart() = default;
  // 随包装释放分段资料，不删除存储中的正文。
  virtual ~DaosMultipartPart() = default;

  // 返回记录内的段号。
  virtual uint32_t get_num() { return info.num; }
  // 对外长度取计费字节数，可能不同于实际写入长度。
  virtual uint64_t get_size() { return info.accounted_size; }
  // 返回合并请求用于核对的实体标签。
  virtual const std::string& get_etag() { return info.etag; }
  // 提供分段完成时记录的修改时间。
  virtual ceph::real_time& get_mtime() { return info.modified; }

  // 校验和可缺省，直接引用记录中的可选值。
  virtual const std::optional<rgw::cksum::Cksum>& get_cksum() {
    return info.cksum;
  }

  // 上传会话可直接解码和读取完整分段信息。
  friend class DaosMultipartUpload;
};

// 管理一次上传的初始化、逐页列段、合并和中止。
class DaosMultipartUpload : public StoreMultipartUpload {
  // 通过驱动连接访问上传记录及分段。
  DaosStore* store;
  // 关联目标键、上传标识和派生的分段名称。
  RGWMPObj mp_obj;
  // 发起人信息由会话保存，初始化目录项时使用。
  ACLOwner owner;
  // 会话时间由构造方提供，列上传时来自目录项。
  ceph::real_time mtime;
  // 缓存解码后的放置规则，允许只查询规则时跳过后端。
  rgw_placement_rule placement;
  // 保留对象清单成员，当前合并路径直接复制分段正文。
  RGWObjManifest manifest;

 public:
  // 用桶和目标键建立会话，可携带已有上传标识。
  DaosMultipartUpload(DaosStore* _store, Bucket* _bucket,
                      const std::string& oid,
                      std::optional<std::string> upload_id, ACLOwner _owner,
                      ceph::real_time _mtime)
      : StoreMultipartUpload(_bucket),
        store(_store),
        mp_obj(oid, upload_id),
        owner(_owner),
        mtime(_mtime) {}
  // 销毁本地会话不会自动中止上传。
  virtual ~DaosMultipartUpload() = default;

  // 返回分段命名规则生成的元数据名称。
  virtual const std::string& get_meta() const { return mp_obj.get_meta(); }
  // 返回最终对象键，上传列表据此排序。
  virtual const std::string& get_key() const { return mp_obj.get_key(); }
  // 返回本次会话的上传标识，供分段定位。
  virtual const std::string& get_upload_id() const {
    return mp_obj.get_upload_id();
  }
  // 借用会话中保存的发起人。
  virtual const ACLOwner& get_owner() const override { return owner; }
  // 返回会话时间的可修改引用。
  virtual ceph::real_time& get_mtime() { return mtime; }
  // 用上传标识构造分段命名空间下的对象包装。
  virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() override;
  // 生成上传标识并提交初始记录，标识冲突时重试。
  virtual int init(const DoutPrefixProvider* dpp, optional_yield y,
                   ACLOwner& owner, rgw_placement_rule& dest_placement,
                   rgw::sal::Attrs& attrs) override;
  // 成功后分段映射只包含当前页，后续页从返回标记继续。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
                         int num_parts, int marker, int* next_marker,
                         bool* truncated,
                         bool assume_unsorted = false) override;
  // 移除本次上传记录，后端结果直接返回。
  virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) override;
  // 核对请求清单并合成目标对象，分段属性提交与整对象完成分属不同阶段。
  virtual int complete(const DoutPrefixProvider* dpp, optional_yield y,
                       CephContext* cct, std::map<int, std::string>& part_etags,
                       std::list<rgw_obj_index_key>& remove_objs,
                       uint64_t& accounted_size, bool& compressed,
                       RGWCompressionInfo& cs_info, off_t& off,
                       std::string& tag, ACLOwner& owner, uint64_t olh_epoch,
                       rgw::sal::Object* target_obj,
                       prefix_map_t& processed_prefixes) override;
  // 孤立分段清理明确报告不支持。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
      CephContext *cct, optional_yield y,
      const rgw_obj& obj,
      std::list<rgw_obj_index_key>& remove_objs,
      prefix_map_t& processed_prefixes) override;
  // 规则输出借用成员地址，属性输出取得副本。
  virtual int get_info(const DoutPrefixProvider* dpp, optional_yield y,
                       rgw_placement_rule** rule,
                       rgw::sal::Attrs* attrs = nullptr) override;
  // 每个指定段号取得自己的写入器。
  virtual std::unique_ptr<Writer> get_writer(
      const DoutPrefixProvider* dpp, optional_yield y,
      rgw::sal::Object* obj, const ACLOwner& owner,
      const rgw_placement_rule* ptail_placement_rule, uint64_t part_num,
      const std::string& part_num_str) override;
  // 桶名来自基类关联的桶。
  const std::string& get_bucket_name() { return bucket->get_name(); }
};

// SAL 驱动入口负责池连接、对象工厂和区域配置。
class DaosStore : public StoreDriver {
 private:
  // 驱动内嵌区域，供放置校验和压缩查询使用。
  DaosZone zone;
  // 保存同步模块引用，查询只返回现有值。
  RGWSyncModuleInstanceRef sync_module;

 public:
  // 连接成功后由用户、桶和分段操作共用，收尾后置空。
  ds3_t* ds3 = nullptr;

  // 借用网关上下文供配置读取和随机标识生成。
  CephContext* cctx;

  // 构造默认区域并保存上下文，此时尚未连接池。
  DaosStore(CephContext* c) : zone(this), cctx(c) {}
  // 默认析构没有调用断开接口，连接由显式收尾释放。
  ~DaosStore() = default;

  // 驱动选择时使用的后端名称。
  virtual const std::string get_name() const override { return "daos"; }

  // 按用户标识构造尚未加载资料的包装。
  virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
  // 当前不提供非空集群标识。
  virtual std::string get_cluster_id(const DoutPrefixProvider* dpp,
                                     optional_yield y) override;
  // 通过访问键查询资料，成功后替换输出用户。
  virtual int get_user_by_access_key(const DoutPrefixProvider* dpp,
                                     const std::string& key, optional_yield y,
                                     std::unique_ptr<User>* user) override;
  // 通过邮箱查询资料，不恢复本地读版本。
  virtual int get_user_by_email(const DoutPrefixProvider* dpp,
                                const std::string& email, optional_yield y,
                                std::unique_ptr<User>* user) override;
  // 不支持 Swift 用户查找，输出指针不会被设置。
  virtual int get_user_by_swift(const DoutPrefixProvider* dpp,
                                const std::string& user_str, optional_yield y,
                                std::unique_ptr<User>* user) override;
  // 返回只绑定对象键的包装，后续还需关联桶。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
  // 使用已有资料构造桶，不重新读取元数据。
  std::unique_ptr<Bucket> get_bucket(User* u, const RGWBucketInfo& i) override;
  // 根据桶键创建输出包装并加载，须以状态码判断是否成功。
  int load_bucket(const DoutPrefixProvider* dpp, User* u,
                  const rgw_bucket& b, std::unique_ptr<Bucket>* bucket,
                  optional_yield y) override;
  // 列池内的桶，当前实现未按所有者或租户过滤结果。
  int list_buckets(const DoutPrefixProvider* dpp,
                   const rgw_owner& owner, const std::string& tenant,
                   const std::string& marker, const std::string& end_marker,
                   uint64_t max, bool need_stats,
                   BucketList& buckets, optional_yield y) override;
  // 本地固定担当元数据主区。
  virtual bool is_meta_master() override;
  // 返回内嵌区域地址，调用者不接管所有权。
  virtual Zone* get_zone() { return &zone; }
  // 区域唯一标识生成接口固定返回空串。
  virtual std::string zone_unique_id(uint64_t unique_num) override;
  // 区域事务标识未编码输入序号。
  virtual std::string zone_unique_trans_id(const uint64_t unique_num) override;
  // 不读取集群容量信息。
  virtual int cluster_stat(RGWClusterStat& stats) override;
  // 生命周期管理接口返回空指针。
  virtual std::unique_ptr<Lifecycle> get_lifecycle(void) override;
  // 不创建批量恢复管理器。
  virtual std::unique_ptr<Restore> get_restore(const int n_objs,
		 const std::vector<std::string_view>& obj_names) override;
  // 未处理过期队列，返回假。
  virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 为单种事件构造通知包装，不保证事件已投递。
  virtual std::unique_ptr<Notification> get_notification(
      rgw::sal::Object* obj, rgw::sal::Object* src_obj, struct req_state* s,
      rgw::notify::EventType event_type, optional_yield y,
      const std::string* object_name = nullptr) override;
  // 接收多种事件，发布阶段仍由占位通知实现。
  virtual std::unique_ptr<Notification> get_notification(
      const DoutPrefixProvider* dpp,
      rgw::sal::Object* obj,
      rgw::sal::Object* src_obj,
      const rgw::notify::EventTypeList& event_types,
      rgw::sal::Bucket* _bucket,
      std::string& _user_id,
      std::string& _user_tenant,
      std::string& _req_id,
      optional_yield y) override;
  // 无生命周期后台实例可供调用。
  virtual RGWLC* get_rgwlc(void) override { return NULL; }
  // 无恢复后台实例可供调用。
  virtual RGWRestore* get_rgwrestore(void) override { return NULL; }
  // 驱动未提供协程管理器注册表。
  virtual RGWCoroutinesManagerRegistry* get_cr_registry() override {
    return NULL;
  }

  // 未将用户桶用量批次写入后端。
  virtual int log_usage(
      const DoutPrefixProvider* dpp,
      std::map<rgw_user_bucket, RGWUsageBatch>& usage_info) override;
  // 操作日志没有对应的持久化实现。
  virtual int log_op(const DoutPrefixProvider* dpp, std::string& oid,
                     bufferlist& bl) override;
  // 未向服务映射写入进程元数据。
  virtual int register_to_service_map(
      const DoutPrefixProvider* dpp, const std::string& daemon_type,
      const std::map<std::string, std::string>& meta) override;
  // 不覆盖调用者已有的配额配置。
  virtual void get_quota(RGWQuota& quota) override;
  // 不填充桶、用户、账户及匿名请求的限速值。
  virtual void get_ratelimit(RGWRateLimitInfo& bucket_ratelimit,
                             RGWRateLimitInfo& user_ratelimit,
                             RGWRateLimitInfo& account_ratelimit,
                             RGWRateLimitInfo& anon_ratelimit) override;
  // 批量启停接口不改变桶状态。
  virtual int set_buckets_enabled(const DoutPrefixProvider* dpp,
                                  std::vector<rgw_bucket>& buckets,
                                  bool enabled) override;
  // 占位返回值恒为零，不能区分不同请求。
  virtual uint64_t get_new_req_id() override {
    return DAOS_NOT_IMPLEMENTED_LOG(nullptr);
  }
  // 同步策略查询不生成处理器引用。
  virtual int get_sync_policy_handler(const DoutPrefixProvider* dpp,
                                      std::optional<rgw_zone_id> zone,
                                      std::optional<rgw_bucket> bucket,
                                      RGWBucketSyncPolicyHandlerRef* phandler,
                                      optional_yield y) override;
  // 不提供按源区域划分的同步管理器。
  virtual RGWDataSyncStatusManager* get_data_sync_manager(
      const rgw_zone_id& source_zone) override;
  // 不唤醒元数据同步分片。
  virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) override {
    return;
  }
  // 数据变更通知未转交给同步任务。
  virtual void wakeup_data_sync_shards(
      const DoutPrefixProvider* dpp, const rgw_zone_id& source_zone,
      boost::container::flat_map<
          int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids)
      override {
    return;
  }
  // 清空请求不会删除用量记录。
  virtual int clear_usage(const DoutPrefixProvider* dpp) override {
    return DAOS_NOT_IMPLEMENTED_LOG(dpp);
  }
  // 全局用量遍历没有可返回的分页数据。
  virtual int read_all_usage(
      const DoutPrefixProvider* dpp, uint64_t start_epoch, uint64_t end_epoch,
      uint32_t max_entries, bool* is_truncated, RGWUsageIter& usage_iter,
      std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  // 未按时间范围删除全局用量。
  virtual int trim_all_usage(const DoutPrefixProvider* dpp,
                             uint64_t start_epoch, uint64_t end_epoch) override;
  // 不向输出缓冲区提供配置值。
  virtual int get_config_key_val(std::string name, bufferlist* bl) override;
  // 不创建按元数据分区遍历的句柄。
  virtual int meta_list_keys_init(const DoutPrefixProvider* dpp,
                                  const std::string& section,
                                  const std::string& marker,
                                  void** phandle) override;
  // 未填充键列表或截断标志。
  virtual int meta_list_keys_next(const DoutPrefixProvider* dpp, void* handle,
                                  int max, std::list<std::string>& keys,
                                  bool* truncated) override;
  // 结束遍历时不操作传入句柄。
  virtual void meta_list_keys_complete(void* handle) override;
  // 遍历标记固定为空。
  virtual std::string meta_get_marker(void* handle) override;
  // 删除请求未修改元数据存储。
  virtual int meta_remove(const DoutPrefixProvider* dpp,
                          std::string& metadata_key, optional_yield y) override;

  // 返回驱动保存的同步模块引用，不负责初始化模块。
  virtual const RGWSyncModuleInstanceRef& get_sync_module() {
    return sync_module;
  }
  // 当前未生成主机标识。
  virtual std::string get_host_id() { return ""; }

  // 获取驱动的脚本管理包装。
  std::unique_ptr<LuaManager> get_lua_manager(const DoutPrefixProvider *dpp = nullptr, const std::string& luarocks_path = "") override;
  // 按角色参数创建时返回空指针。
  virtual std::unique_ptr<RGWRole> get_role(
      std::string name, std::string tenant, rgw_account_id account_id, std::string path = "",
      std::string trust_policy = "", std::string description = "", std::string max_session_duration_str = "",
      std::multimap<std::string, std::string> tags = {}) override;
  // 已有角色资料也不能获得可用角色实例。
  virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) override;
  // 按标识读取角色同样返回空指针。
  virtual std::unique_ptr<RGWRole> get_role(std::string id) override;
  // 租户角色列表未实现分页查询。
  int list_roles(const DoutPrefixProvider *dpp,
                 optional_yield y,
                 const std::string& tenant,
                 const std::string& path_prefix,
                 const std::string& marker,
                 uint32_t max_items,
                 RoleList& listing) override;
  // 身份提供方写入未实现版本条件。
  int store_oidc_provider(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          const RGWOIDCProviderInfo& info,
                          bool exclusive,
                          RGWObjVersionTracker* objv_tracker) override;
  // 不加载身份提供方资料或对应版本。
  int load_oidc_provider(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view tenant,
                         std::string_view url,
                         RGWOIDCProviderInfo& info,
                         RGWObjVersionTracker* objv_tracker) override;
  // 不移除指定租户下的身份提供方。
  int delete_oidc_provider(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::string_view url) override;
  // 不填充租户身份提供方列表。
  int get_oidc_providers(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view tenant,
                         std::vector<RGWOIDCProviderInfo>& providers) override;
  // 追加路径未提供写入器，无法据此获取已有计费大小。
  virtual std::unique_ptr<Writer> get_append_writer(
      const DoutPrefixProvider* dpp, optional_yield y,
      rgw::sal::Object* obj, const ACLOwner& owner,
      const rgw_placement_rule* ptail_placement_rule,
      const std::string& unique_tag, uint64_t position,
      uint64_t* cur_accounted_size) override;
  // 普通 PUT 通过此工厂取得分阶段写入器。
  virtual std::unique_ptr<Writer> get_atomic_writer(
      const DoutPrefixProvider* dpp, optional_yield y,
      rgw::sal::Object* obj, const ACLOwner& owner,
      const rgw_placement_rule* ptail_placement_rule, uint64_t olh_epoch,
      const std::string& unique_tag) override;
  // 根据区域内部参数查询规则对应的压缩类型。
  virtual const std::string& get_compression_type(
      const rgw_placement_rule& rule) override;
  // 在当前区域配置中验证放置规则。
  virtual bool valid_placement(const rgw_placement_rule& rule) override;

  // 释放池连接并清理 DS3 库状态。
  virtual void finalize(void) override;

  // 返回构造时借用的网关上下文。
  virtual CephContext* ctx(void) override { return cctx; }

  // 初始化 DS3 并连接配置指定的池。
  virtual int initialize(CephContext* cct,
                         const DoutPrefixProvider* dpp) override;
};

}  // namespace rgw::sal
