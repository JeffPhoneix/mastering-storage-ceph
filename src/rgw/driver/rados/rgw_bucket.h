// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <memory>
#include <variant>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "include/rados/librados_fwd.hpp"
#include "include/types.h"
#include "rgw_common.h"
#include "rgw_tools.h"
#include "rgw_metadata.h"
#include "rgw/rgw_bucket.h"

#include "rgw_string.h"
#include "rgw_sal.h"

#include "common/Formatter.h"
#include "common/lru_map.h"
#include "common/ceph_time.h"

#include "rgw_formats.h"

#include "services/svc_bucket_sync.h"

// define as static when RGWBucket implementation completes
// 按用户标识输出桶目录对象名，此处只声明定位接口。
extern void rgw_get_buckets_obj(const rgw_user& user_id, std::string& buckets_obj_id);

#ifdef WITH_RADOSGW_RADOS
class RGWBucketMetadataHandler;
#endif
class RGWBucketInstanceMetadataHandler;
class RGWUserCtl;
class RGWBucketCtl;
class RGWZone;
struct RGWZoneParams;

// this is used as a filter to RGWRados::cls_bucket_list_ordered; it
// conforms to the type RGWBucketListNameFilter
extern bool rgw_bucket_object_check_filter(const std::string& oid);

// 初始化第零代索引布局，普通索引会追加日志代，不清空已有日志，也不创建分片对象。
void init_default_bucket_layout(CephContext *cct, rgw::BucketLayout& layout,
				const RGWZone& zone,
				std::optional<rgw::BucketIndexType> type,
				std::optional<uint32_t> shards);

// 把桶实例元数据与扩展属性作为一个同步单元。
struct RGWBucketCompleteInfo {
  // 实例身份、数据放置、索引布局和版本跟踪信息由这里携带。
  RGWBucketInfo info;
  // 按属性名保存编码值，包含生命周期和通知规则。
  std::map<std::string, bufferlist> attrs;

  // 分别输出实例信息与属性，保留两者的字段边界。
  void dump(Formatter *f) const;
  // 恢复两组字段，供元数据处理器校验并应用。
  void decode_json(JSONObj *obj);
};

// 封装按桶名寻址的入口，供元数据框架读取或写入。
class RGWBucketEntryMetadataObject : public RGWMetadataObject {
  // 入口记录当前指向的实例及其所有者目录关联状态。
  RGWBucketEntryPoint ep;
  // 入口属性独立于实例属性，基类通过指针访问本容器。
  std::map<std::string, bufferlist> attrs;
public:
  // 由传入元数据构造入口快照，初始属性表为空。
  RGWBucketEntryMetadataObject(RGWBucketEntryPoint& _ep, const obj_version& v, real_time m) : ep(_ep) {
    // 版本和修改时间描述入口对象本身。
    objv = v;
    mtime = m;
    // 让通用元数据接口访问与本对象同寿命的属性表。
    set_pattrs (&attrs);
  }
  // 读取已有入口后接管其属性，避免逐项复制缓冲。
  RGWBucketEntryMetadataObject(RGWBucketEntryPoint& _ep, const obj_version& v, real_time m, std::map<std::string, bufferlist>&& _attrs) :
    ep(_ep), attrs(std::move(_attrs)) {
    objv = v;
    mtime = m;
    // 移动完成后把基类属性指针指向成员容器。
    set_pattrs (&attrs);
  }

  // 入口内容由入口类型编码，属性另由基类接口提供。
  void dump(Formatter *f) const override {
    ep.dump(f);
  }

  // 返回可修改的入口引用，使用期受此元数据对象限制。
  RGWBucketEntryPoint& get_ep() {
    return ep;
  }

  // 允许调用者直接更新随入口写入的属性。
  std::map<std::string, bufferlist>& get_attrs() {
    return attrs;
  }
};

// 封装按实例键寻址的完整元数据。
class RGWBucketInstanceMetadataObject : public RGWMetadataObject {
  // 实例属性随完整信息一起保存和编解码。
  RGWBucketCompleteInfo info;
public:
  // 允许先创建空容器再从输入填充实例。
  RGWBucketInstanceMetadataObject() {}
  // 复制实例快照，并单独记录元数据框架使用的版本与时间。
  RGWBucketInstanceMetadataObject(RGWBucketCompleteInfo& i, const obj_version& v, real_time m) : info(i) {
    objv = v;
    mtime = m;
  }

  // 导出时保留实例属性，供另一端重建相关配置。
  void dump(Formatter *f) const override {
    info.dump(f);
  }

  // 将输入交给完整信息的解码器。
  void decode_json(JSONObj *obj) {
    info.decode_json(obj);
  }

  // 写入准备阶段可通过此引用调整本地布局和属性。
  RGWBucketCompleteInfo& get_bci() {
    return info;
  }
  // 仅需实例配置时直接返回内嵌信息的引用。
  RGWBucketInfo& get_bucket_info() {
    return info.info;
  }
};

/**
 * store a list of the user's buckets, with associated functions.
 */
// 在内存中按桶名维护用户的目录快照。
class RGWUserBuckets {
  // 每个桶名只对应一个目录项，同名的不同实例不能并存。
  std::map<std::string, RGWBucketEnt> buckets;

public:
  // 新快照不含任何桶。
  RGWUserBuckets() = default;
  // 移动构造时接管原目录容器。
  RGWUserBuckets(RGWUserBuckets&&) = default;

  // 复制赋值用另一份快照替换当前目录内容。
  RGWUserBuckets& operator=(const RGWUserBuckets&) = default;

  // 将以桶名为键的整张表写入缓冲。
  void encode(bufferlist& bl) const {
    using ceph::encode;
    encode(buckets, bl);
  }
  // 从迭代器当前位置恢复目录表。
  void decode(bufferlist::const_iterator& bl) {
    using ceph::decode;
    decode(buckets, bl);
  }
  /**
   * Check if the user owns a bucket by the given name.
   */
  // 只判断名称是否在快照中，不查询当前入口的所有者。
  bool owns(std::string& name) {
    std::map<std::string, RGWBucketEnt>::iterator iter;
    iter = buckets.find(name);
    return (iter != buckets.end());
  }

  /**
   * Add a (created) bucket to the user's bucket list.
   */
  // 按名称插入或替换目录项，已有同名实例会被覆盖。
  void add(const RGWBucketEnt& bucket) {
    buckets[bucket.bucket.name] = bucket;
  }

  /**
   * Remove a bucket from the user's list by name.
   */
  // 按名称移除本地记录，目标缺失时保持原状。
  void remove(const std::string& name) {
    std::map<std::string, RGWBucketEnt>::iterator iter;
    iter = buckets.find(name);
    if (iter != buckets.end()) {
      buckets.erase(iter);
    }
  }

  /**
   * Get the user's buckets as a map.
   */
  // 返回内部表的可写引用，修改立即反映到本快照。
  std::map<std::string, RGWBucketEnt>& get_buckets() { return buckets; }

  /**
   * Cleanup data structure
   */
  // 仅清空本地快照，不向存储服务发起删桶操作。
  void clear() { buckets.clear(); }

  // 计数单位为不同桶名的个数。
  size_t count() { return buckets.size(); }
};
WRITE_CLASS_ENCODER(RGWUserBuckets)

// bucket entrypoint metadata handler factory
// 创建负责桶入口和所有者目录关联的处理器。
auto create_bucket_metadata_handler(librados::Rados& rados,
                                    RGWSI_Bucket* svc_bucket,
                                    RGWBucketCtl* ctl_bucket)
    -> std::unique_ptr<RGWMetadataHandler>;

// bucket instance metadata handler factory
// 实例处理器在元数据写入后初始化索引并维护关联配置。
auto create_bucket_instance_metadata_handler(rgw::sal::Driver* driver,
                                             RGWSI_Zone* svc_zone,
                                             RGWSI_Bucket* svc_bucket,
                                             RGWSI_BucketIndex* svc_bi,
                                             RGWDataChangesLog *svc_datalog)
    -> std::unique_ptr<RGWMetadataHandler>;

// archive bucket entrypoint metadata handler factory
// 归档入口处理器把删除转换为改名并保留旧数据。
auto create_archive_bucket_metadata_handler(librados::Rados& rados,
                                            RGWSI_Bucket* svc_bucket,
                                            RGWBucketCtl* ctl_bucket)
    -> std::unique_ptr<RGWMetadataHandler>;

// archive bucket instance metadata handler factory
// 归档实例处理器沿用写入流程，但忽略实例删除请求。
auto create_archive_bucket_instance_metadata_handler(rgw::sal::Driver* driver,
                                                     RGWSI_Zone* svc_zone,
                                                     RGWSI_Bucket* svc_bucket,
                                                     RGWSI_BucketIndex* svc_bi,
                                                     RGWDataChangesLog *svc_datalog)
    -> std::unique_ptr<RGWMetadataHandler>;


// vector bucket entrypoint metadata handler factory
// 向量桶入口使用独立元数据类型，仅在本区域维护。
auto create_vector_bucket_metadata_handler(librados::Rados& rados,
                                    RGWSI_Bucket* svc_bucket,
                                    RGWBucketCtl* ctl_bucket)
    -> std::unique_ptr<RGWMetadataHandler>;

// 按调用方提供的对象键删除，默认记录操作且不强制执行。
extern int rgw_remove_object(const DoutPrefixProvider* dpp,
			     rgw::sal::Driver* driver,
			     rgw::sal::Bucket* bucket,
			     rgw_obj_key& key,
			     optional_yield y,
			     const bool force = false);

// 按属性名读取编码值，rgw_bucket.cc 内部使用的同名函数还接收日志上下文。
extern int rgw_object_get_attr(rgw::sal::Driver* driver, rgw::sal::Object* obj,
			       const char* attr_name, bufferlist& out_bl,
			       optional_yield y);

void check_bad_owner_bucket_mapping(rgw::sal::Driver* driver,
                                    const rgw_owner& owner,
                                    const std::string& owner_name,
                                    const std::string& tenant,
                                    bool fix, optional_yield y,
                                    const DoutPrefixProvider *dpp);

// 在桶管理接口和具体操作之间传递请求参数与已加载的桶。
struct RGWBucketAdminOpState {
  // 用户身份中的租户也是未显式限定桶名时的默认租户。
  rgw_user uid;
  // 指定账户时，变更归属优先使用账户身份。
  rgw_account_id account_id;
  // 初始化后保存用户显示名，账户名称需另外读取。
  std::string display_name;
  // 保留调用方提供的桶名，可带租户前缀。
  std::string bucket_name;
  // 空值表示按入口查当前实例，非空值指定实例。
  std::string bucket_id;
  // 权限查询中空名选择桶 ACL，非空名选择对象 ACL。
  std::string object_name;
  // 重新关联时可指定目标桶名和租户。
  std::string new_bucket_name;
  // 按所有者列桶时传给下一次列举的起点。
  std::string marker;
  // 以桶为单位限制列举数量，调用方需赋值，零表示未指定上限。
  uint32_t max_entries;

  bool list_buckets;
  bool stat_buckets;
  bool check_objects;
  bool fix_index;
  // 常规删桶时是否同时清除子对象。
  bool delete_child_objects;
  // 记录是否调用过保存桶句柄的接口，不能代替初始化结果。
  bool bucket_stored;
  // 请求的同步状态，写实例时转换成方向相反的禁用位。
  bool sync_bucket;
  bool dump_keys;
  bool hide_progress;
  bool restore_stats;
  // 绕过垃圾回收时传给驱动的并发操作数，初值为零。
  int max_aio = 0;
  ceph::timespan min_age = std::chrono::hours::zero();

  // 操作状态独占加载结果的克隆，后续操作可再克隆后修改。
  std::unique_ptr<rgw::sal::Bucket>  bucket;

  // 写回实例时整体替换原桶配额。
  RGWQuotaInfo quota;
  // 保存请求携带的桶级限流配置。
  RGWRateLimitInfo ratelimit_info;

  void set_fetch_stats(bool value) { stat_buckets = value; }
  void set_restore_stats(bool value) { restore_stats = value; }
  void set_check_objects(bool value) { check_objects = value; }
  void set_fix_index(bool value) { fix_index = value; }
  // 控制常规删除是否允许一并清理桶内容。
  void set_delete_children(bool value) { delete_child_objects = value; }
  void set_hide_progress(bool value) { hide_progress = value; }
  void set_dump_keys(bool value) { dump_keys = value; }

  // 设置直删路径传给驱动的并发上限。
  void set_max_aio(int value) { max_aio = value; }
  void set_min_age(ceph::timespan value) { min_age = value; }

  // 忽略空用户标识，保留已有用户信息。
  void set_user_id(const rgw_user& user_id) {
    if (!user_id.empty())
      uid = user_id;
  }
  // 直接修改用户身份中的租户部分。
  void set_tenant(const std::string& tenant_str) {
    uid.tenant = tenant_str;
  }
  // 先保留输入原文，加载时再解析租户前缀。
  void set_bucket_name(const std::string& bucket_str) {
    bucket_name = bucket_str; 
  }
  // 保存单对象操作使用的名称。
  void set_object(std::string& object_str) {
    object_name = object_str;
  }
  // 为重新关联指定目标名称，空值保留原名。
  void set_new_bucket_name(std::string& new_bucket_str) {
    new_bucket_name = new_bucket_str;
  }
  // 复制配额参数，此时尚未写入桶实例。
  void set_quota(RGWQuotaInfo& value) {
    quota = value;
  }
  // 复制限流配置供管理请求使用。
  void set_bucket_ratelimit(RGWRateLimitInfo& value) {
    ratelimit_info = value;
  }


  // 按正向语义保存是否开启桶数据同步。
  void set_sync_bucket(bool value) { sync_bucket = value; }

  // 返回可修改的用户身份，租户字段与请求共用。
  rgw_user& get_user_id() { return uid; }
  // 读取或填充目标账户标识。
  rgw_account_id& get_account_id() { return account_id; }
  // 取得初始化阶段保存的用户显示名。
  std::string& get_user_display_name() { return display_name; }
  // 返回原始桶名，包含可能存在的租户前缀。
  std::string& get_bucket_name() { return bucket_name; }
  // 取得删除或查询 ACL 的对象名。
  std::string& get_object_name() { return object_name; }
  // 返回用户标识中的租户，显式桶名前缀只在解析时覆盖局部值。
  std::string& get_tenant() { return uid.tenant; }

  // 借用操作状态持有的桶，替换或释放状态后不可继续使用。
  rgw::sal::Bucket* get_bucket() { return bucket.get(); }
  // 接管桶句柄并记录保存动作。
  void set_bucket(std::unique_ptr<rgw::sal::Bucket> _bucket) {
    bucket = std::move(_bucket);
    // 该标志不检查指针是否为空，也不表示用户已加载。
    bucket_stored = true;
  }

  // 显式指定要加载的桶实例。
  void set_bucket_id(const std::string& bi) {
    bucket_id = bi;
  }
  // 读取实例选择条件，空串保留按名解析的行为。
  const std::string& get_bucket_id() { return bucket_id; }

  bool will_fetch_stats() { return stat_buckets; }
  bool will_fix_index() { return fix_index; }
  // 常规删桶和转发请求共同读取子对象清理选项。
  bool will_delete_children() { return delete_child_objects; }
  bool will_check_objects() { return check_objects; }
  // 仅根据用户标识判断是否指定用户。
  bool is_user_op() { return !uid.empty(); }
  // 账户标识单独判断，可与用户条件同时成立。
  bool is_account_op() { return !account_id.empty(); }
  // 这里只检查用户为空，指定账户也可能满足该条件。
  bool is_system_op() { return uid.empty(); }
  // 返回保存标志，使用桶前仍需核对初始化结果。
  bool has_bucket_stored() { return bucket_stored; }
  // 返回直删路径使用的并发参数。
  int get_max_aio() { return max_aio; }
  // 返回期望的同步状态，尚未读取持久化结果。
  bool will_sync_bucket() { return sync_bucket; }

  // 默认保留子对象并开启同步，列举上限和恢复统计选项须由使用方另行初始化。
  RGWBucketAdminOpState() : list_buckets(false), stat_buckets(false), check_objects(false), 
                            fix_index(false), delete_child_objects(false),
                            bucket_stored(false), sync_bucket(true),
                            dump_keys(false), hide_progress(false) {}
};


/*
 * A simple wrapper class for administrative bucket operations
 */
// 为一次桶管理操作保存驱动、用户和桶句柄。
class RGWBucket {
  // 本地用户目录容器与单次加载的目标桶分开保存。
  RGWUserBuckets buckets;
  // 借用初始化时传入的存储驱动。
  rgw::sal::Driver* driver;
  // 预留访问句柄，构造时为空。
  RGWAccessHandle handle;

  // 独占本次操作使用的桶，与请求状态中的克隆分离。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 用户句柄提供默认租户及加载后的所有者资料。
  std::unique_ptr<rgw::sal::User> user;

  // 封装内部的失败标记，具体操作结果仍以返回码为准。
  bool failure;

  // 为入口对象保留的版本跟踪器，与实例信息内的版本分开。
  RGWObjVersionTracker ep_objv; // entrypoint object version

public:
  // 构造时尚未绑定存储驱动和目标桶。
  RGWBucket() : driver(NULL), handle(NULL), failure(false) {}
  // 解析目标并加载桶和可选用户，返回错误时状态中可能已有桶克隆。
  int init(rgw::sal::Driver* storage, RGWBucketAdminOpState& op_state, optional_yield y,
             const DoutPrefixProvider *dpp, std::string *err_msg = NULL);

  int check_bad_index_multipart(rgw::sal::RadosStore* const rados_store,
				RGWBucketAdminOpState& op_state,
				RGWFormatterFlusher& flusher,
				const DoutPrefixProvider *dpp,
				optional_yield y,
				std::string *err_msg = nullptr);

  int check_object_index(const DoutPrefixProvider *dpp, 
                         RGWBucketAdminOpState& op_state,
                         RGWFormatterFlusher& flusher,
                         optional_yield y,
                         std::string *err_msg = NULL);
  int check_index_olh(rgw::sal::RadosStore* rados_store, const DoutPrefixProvider *dpp, RGWBucketAdminOpState& op_state,
                      RGWFormatterFlusher& flusher);
  int check_index_unlinked(rgw::sal::RadosStore* rados_store, const DoutPrefixProvider *dpp, RGWBucketAdminOpState& op_state,
                           RGWFormatterFlusher& flusher);
  int check_index_orphan(rgw::sal::RadosStore* rados_store, const DoutPrefixProvider *dpp, RGWBucketAdminOpState& op_state,
                         RGWFormatterFlusher& flusher);

  int check_index(const DoutPrefixProvider *dpp, optional_yield y,
          RGWBucketAdminOpState& op_state,
          std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
          std::map<RGWObjCategory, RGWStorageStats>& calculated_stats,
          std::string *err_msg = NULL);

  // 按账户或独立用户变更归属，标记用于续接对象遍历。
  int chown(RGWBucketAdminOpState& op_state, const std::string& marker,
            optional_yield y, const DoutPrefixProvider *dpp, std::string *err_msg = NULL);
  // 在桶副本上替换配额并写回实例。
  int set_quota(RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = NULL);

  // 只用请求中的对象名构造键，沿用默认删除标志。
  int remove_object(const DoutPrefixProvider *dpp, RGWBucketAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);
  // 对象名为空时读取桶策略，否则读取指定对象的策略。
  int get_policy(RGWBucketAdminOpState& op_state, RGWAccessControlPolicy& policy, optional_yield y, const DoutPrefixProvider *dpp);
  // 只允许元数据主区域修改桶的数据同步开关。
  int sync(RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = NULL);

  // 清除本地标志，不会重试失败的存储操作。
  void clear_failure() { failure = false; }

  // 初始化成功后可借用桶实例信息。
  const RGWBucketInfo& get_bucket_info() const { return bucket->get_info(); }
  // 借用已创建的用户句柄，调用方不接管其所有权。
  rgw::sal::User* get_user() { return user.get(); }
};

// 为管理请求提供按操作初始化桶的统一入口。
class RGWBucketAdminOp {
public:
  static int get_policy(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
                  RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp, optional_yield y);
  // 向调用者返回解码后的 ACL，保留底层读取错误。
  static int get_policy(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
                  RGWAccessControlPolicy& policy, const DoutPrefixProvider *dpp, optional_yield y);
  static int dump_s3_policy(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
                  std::ostream& os, const DoutPrefixProvider *dpp, optional_yield y);

  // 从指定所有者目录摘除桶，并尝试清除入口关联位。
  static int unlink(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = nullptr);
  // 重建所有者及默认桶 ACL，可同时改名，分步写入不保证整体回滚。
  static int link(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = NULL);
  // 变更桶归属，未强制桶所有权时还会遍历对象版本修改 ACL。
  static int chown(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const std::string& marker, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = NULL);

  static int check_index(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
                  RGWFormatterFlusher& flusher, optional_yield y, const DoutPrefixProvider *dpp);
  static int check_index_olh(rgw::sal::RadosStore* driver, RGWBucketAdminOpState& op_state,
                             RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp);
  static int check_index_unlinked(rgw::sal::RadosStore* driver, RGWBucketAdminOpState& op_state,
                                  RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp);
  static int check_index_orphan(rgw::sal::RadosStore* driver, RGWBucketAdminOpState& op_state,
                                RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp);

  // 先协调主区域，再按选项执行常规删除或绕过垃圾回收的直接删除。
  static int remove_bucket(rgw::sal::Driver* driver, const rgw::SiteConfig& site, RGWBucketAdminOpState& op_state, optional_yield y,
			   const DoutPrefixProvider *dpp, bool bypass_gc = false, bool keep_index_consistent = true, bool forwarded_request = false);
  // 初始化桶后转发单对象删除结果。
  static int remove_object(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y);
  static int info(rgw::sal::Driver* driver, const rgw::SiteConfig& site, RGWBucketAdminOpState& op_state, RGWFormatterFlusher& flusher, optional_yield y, const DoutPrefixProvider *dpp);
  static int limit_check(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
			 const std::list<std::string>& user_ids,
			 RGWFormatterFlusher& flusher, optional_yield y,
                         const DoutPrefixProvider *dpp,
			 bool warnings_only = false);
  static int limit_check(rgw::sal::Driver* driver, rgw::sal::Bucket& bucket,
			 RGWFormatterFlusher& flusher, optional_yield y,
                         const DoutPrefixProvider *dpp,
			 bool warnings_only = false);
  // 加载请求指定的桶并持久化新配额。
  static int set_quota(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y);

  static int list_stale_instances(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
				  RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp, optional_yield y);

  static int clear_stale_instances(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
				   RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp, optional_yield y);
  static int fix_lc_shards(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
                           RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp, optional_yield y);
  static int fix_obj_expiry(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state,
			    RGWFormatterFlusher& flusher, const DoutPrefixProvider *dpp, optional_yield y, bool dry_run = false);

  // 应用请求的同步开关，返回值只反映本次配置操作。
  static int sync_bucket(rgw::sal::Driver* driver, RGWBucketAdminOpState& op_state, const DoutPrefixProvider *dpp, optional_yield y, std::string *err_msg = NULL);
};

// 重新关联桶时把入口快照、属性及版本一起交给控制器。
struct rgw_ep_info {
  // 借用调用者准备的入口内容，避免再次读取。
  RGWBucketEntryPoint &ep;
  // 借用随入口写入的属性表。
  std::map<std::string, buffer::list>& attrs;
  // 保存入口写入使用的版本状态，供后续步骤引用。
  RGWObjVersionTracker ep_objv;
  // 构造时仅绑定引用，调用者需保证入口和属性在操作期间有效。
  rgw_ep_info(RGWBucketEntryPoint &ep, std::map<std::string, bufferlist>& attrs)
    : ep(ep), attrs(attrs) {}
};

// 账户目录定位函数接收区域配置和账户标识。
using BucketsObjGetter = rgw_raw_obj (*)(const RGWZoneParams&, std::string_view);
// 用户目录定位通过用户服务的成员函数完成。
using UserBucketsObjGetter = rgw_raw_obj (RGWSI_User::*)(const rgw_user&) const;

// 协调桶名入口、实例元数据、所有者目录和同步策略。
class RGWBucketCtl {
  // 借用区域服务上下文，为入口生成新写版本。
  CephContext *cct;
  // 按账户定位桶目录对象。
  BucketsObjGetter get_buckets_obj;
  // 按用户定位桶目录对象。
  UserBucketsObjGetter get_user_buckets_obj;
  // 根据所有者的实际类型选择对应的目录定位函数。
  rgw_raw_obj get_owner_buckets_obj(RGWSI_User* svc_user,
                                         RGWSI_Zone* svc_zone,
                                         const rgw_owner& owner);

  // 集中保存外部服务指针，控制器不接管这些服务的所有权。
  struct Svc {
    // 提供本区域配置与运行上下文。
    RGWSI_Zone *zone{nullptr};
    // 负责入口、实例和桶统计的存储访问。
    RGWSI_Bucket *bucket{nullptr};
    // 按区域与桶解析数据同步策略。
    RGWSI_Bucket_Sync *bucket_sync{nullptr};
    // 提供写回所有者目录前所需的索引统计。
    RGWSI_BucketIndex *bi{nullptr};
    // 作为用户目录定位成员函数的调用对象。
    RGWSI_User* user = nullptr;
    // 保存构造时传入的数据变更日志服务。
    RGWDataChangesLog *datalog_rados{nullptr};
  } svc;

  // 保存初始化阶段补齐的控制器依赖。
  struct Ctl {
    // 借用用户控制器，构造时尚未绑定。
    RGWUserCtl *user{nullptr};
  } ctl;

public:
  // 注入区域服务及目录定位方法，允许不同桶类型选择各自的目录。
  RGWBucketCtl(RGWSI_Zone *zone_svc,
               RGWSI_Bucket *bucket_svc,
               RGWSI_Bucket_Sync *bucket_sync_svc,
               RGWSI_BucketIndex *bi_svc,
               RGWSI_User* user_svc,
               RGWDataChangesLog *datalog_svc,
               BucketsObjGetter obj_getter_func,
               UserBucketsObjGetter user_buckets_getter_func);

  // 日志服务保存捕获 this 的导出过滤器，回调仍可能执行时控制器必须有效。
  void init(RGWUserCtl *user_ctl,
            RGWDataChangesLog *datalog,
            const DoutPrefixProvider *dpp);

  // 入口参数针对按租户和桶名寻址的元数据对象。
  struct Bucket {
    // 读入口时按需指定额外输出和缓存刷新条件。
    struct GetParams {
      // 接收入口版本，后续改入口时可沿用该版本。
      RGWObjVersionTracker *objv_tracker{nullptr};
      // 可选输出入口对象的修改时间。
      real_time *mtime{nullptr};
      // 可选输出入口属性，独立于实例属性。
      std::map<std::string, bufferlist> *attrs{nullptr};
      // 接收底层缓存项信息，供关联缓存使用。
      rgw_cache_entry_info *cache_info{nullptr};
      // 标记需要重新核实的缓存版本。
      boost::optional<obj_version> refresh_version;

      // 默认只要求入口内容，无附加输出。
      GetParams() {}

      // 指定接收入口读版本的跟踪器。
      GetParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }

      // 提供入口修改时间的输出位置。
      GetParams& set_mtime(ceph::real_time *_mtime) {
        mtime = _mtime;
        return *this;
      }

      // 指定接收入口扩展属性的容器。
      GetParams& set_attrs(std::map<std::string, bufferlist> *_attrs) {
        attrs = _attrs;
        return *this;
      }

      // 传入缓存依赖信息的输出位置。
      GetParams& set_cache_info(rgw_cache_entry_info *_cache_info) {
        cache_info = _cache_info;
        return *this;
      }

      // 复制需刷新的版本，调用者无需保持原引用。
      GetParams& set_refresh_version(const obj_version& _refresh_version) {
        refresh_version = _refresh_version;
        return *this;
      }
    };

    // 指定写入桶名入口时的条件和附加内容。
    struct PutParams {
      // 入口的版本检查及写入状态由调用方提供。
      RGWObjVersionTracker *objv_tracker{nullptr};
      // 入口修改时间可沿用同步来源的时间。
      ceph::real_time mtime;
      // 为真时请求排他创建，默认允许更新。
      bool exclusive{false};
      // 借用写入口时附带的属性表。
      const std::map<std::string, bufferlist> *attrs{nullptr};

      // 默认不要求排他创建或外部版本跟踪。
      PutParams() {}

      // 把入口版本条件交给存储服务。
      PutParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }

      // 覆盖本次写入使用的入口修改时间。
      PutParams& set_mtime(const ceph::real_time& _mtime) {
        mtime = _mtime;
        return *this;
      }

      // 控制是否要求目标入口尚不存在。
      PutParams& set_exclusive(bool _exclusive) {
        exclusive = _exclusive;
        return *this;
      }

      // 绑定本次写入读取的入口属性。
      PutParams& set_attrs(const std::map<std::string, bufferlist> *_attrs) {
        attrs = _attrs;
        return *this;
      }
    };

    // 删除入口时可携带版本条件。
    struct RemoveParams {
      // 用于检测读取后入口被其他写入替换的情况。
      RGWObjVersionTracker *objv_tracker{nullptr};

      // 默认不提供外部入口版本。
      RemoveParams() {}

      // 指定删除入口时检查的版本状态。
      RemoveParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }
    };
  };

  // 实例参数面向带实例号的桶配置对象。
  struct BucketInstance {
    // 读取实例时可同时取回属性、版本和缓存信息。
    struct GetParams {
      // 接收实例修改时间，与入口创建时间分开。
      real_time *mtime{nullptr};
      // 接收实例级属性，包括 ACL 和通知配置。
      std::map<std::string, bufferlist> *attrs{nullptr};
      // 接收实例缓存信息。
      rgw_cache_entry_info *cache_info{nullptr};
      // 缓存命中此版本时要求重新读取实例。
      boost::optional<obj_version> refresh_version;
      // 读取成功后从实例信息复制版本状态到此处。
      RGWObjVersionTracker *objv_tracker{nullptr};

      // 默认不要求额外输出或刷新指定版本。
      GetParams() {}

      // 绑定实例修改时间的输出位置。
      GetParams& set_mtime(ceph::real_time *_mtime) {
        mtime = _mtime;
        return *this;
      }

      // 指定接收实例属性的容器。
      GetParams& set_attrs(std::map<std::string, bufferlist> *_attrs) {
        attrs = _attrs;
        return *this;
      }

      // 选择返回实例的缓存项信息。
      GetParams& set_cache_info(rgw_cache_entry_info *_cache_info) {
        cache_info = _cache_info;
        return *this;
      }

      // 指定需绕过的实例缓存版本。
      GetParams& set_refresh_version(const obj_version& _refresh_version) {
        refresh_version = _refresh_version;
        return *this;
      }

      // 指定实例读成功后接收版本的跟踪器。
      GetParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }
    };

    // 为实例写入提供旧值、创建条件和版本信息。
    struct PutParams {
      // 未赋值表示尚未查旧值，空指针表示已确认不存在，非空指针提供覆盖前的实例。
      std::optional<RGWBucketInfo *> orig_info; /* nullopt: orig_info was not fetched,
                                                   nullptr: orig_info was not found (new bucket instance */
      // 写入时可保留原实例的修改时间。
      ceph::real_time mtime;
      // 排他创建跳过覆盖处理，系统对象后端将 -EEXIST 视为成功，原实例内容保持不变。
      bool exclusive{false};
      // 借用实例写入所需的扩展属性。
      const std::map<std::string, bufferlist> *attrs{nullptr};
      // 提供时先复制到实例信息，缺省沿用实例自带的版本。
      RGWObjVersionTracker *objv_tracker{nullptr};

      // 默认允许覆盖且旧值未知，存储服务可按需补读。
      PutParams() {}

      // 显式传空指针可区分已查无记录和从未查询。
      PutParams& set_orig_info(RGWBucketInfo *pinfo) {
        orig_info = pinfo;
        return *this;
      }

      // 设置实例元数据写入时间。
      PutParams& set_mtime(const ceph::real_time& _mtime) {
        mtime = _mtime;
        return *this;
      }

      // 指定是否只允许创建新实例。
      PutParams& set_exclusive(bool _exclusive) {
        exclusive = _exclusive;
        return *this;
      }

      // 指定随实例内容写入的属性表。
      PutParams& set_attrs(const std::map<std::string, bufferlist> *_attrs) {
        attrs = _attrs;
        return *this;
      }

      // 用外部版本状态替代实例当前的写入条件。
      PutParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }
    };

    // 为实例删除选择版本来源。
    struct RemoveParams {
      // 非空时覆盖实例内已有的版本跟踪器。
      RGWObjVersionTracker *objv_tracker{nullptr};

      // 默认沿用待删除实例的版本信息。
      RemoveParams() {}

      // 显式指定删除实例所用的版本条件。
      RemoveParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
        objv_tracker = _objv_tracker;
        return *this;
      }
    };
  };

  /* bucket entrypoint */
  // 只读取桶名指向的入口，取得实例键后可继续查询实例。
  int read_bucket_entrypoint_info(const rgw_bucket& bucket,
                                  RGWBucketEntryPoint *info,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp,
                                  const Bucket::GetParams& params = {});
  // 写入桶入口，所有者目录需由关联流程另行维护。
  int store_bucket_entrypoint_info(const rgw_bucket& bucket,
                                   RGWBucketEntryPoint& info,
                                   optional_yield y,
                                   const DoutPrefixProvider *dpp,
                                   const Bucket::PutParams& params = {});
  // 按入口键删除映射，实例元数据有独立的删除接口。
  int remove_bucket_entrypoint_info(const rgw_bucket& bucket,
                                    optional_yield y,
                                    const DoutPrefixProvider *dpp,
                                    const Bucket::RemoveParams& params = {});

  /* bucket instance */
  // 按实例键直接读取配置，成功后按需复制实例版本。
  int read_bucket_instance_info(const rgw_bucket& bucket,
                                  RGWBucketInfo *info,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp,
                                  const BucketInstance::GetParams& params = {});
  // 写入实例元数据，旧值用于判断覆盖时的索引和同步变化。
  int store_bucket_instance_info(const rgw_bucket& bucket,
                                 RGWBucketInfo& info,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp,
                                 const BucketInstance::PutParams& params = {});
  // 按实例键和版本请求删除该实例的元数据。
  int remove_bucket_instance_info(const rgw_bucket& bucket,
                                  RGWBucketInfo& info,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp,
                                  const BucketInstance::RemoveParams& params = {});

  /*
   * bucket_id may or may not be provided
   *
   * ep_objv_tracker might not be populated even if provided. Will only be set if entrypoint is read
   * (that is: if bucket_id is empty).
   */
  // 未给实例号时先沿入口解析当前实例，只有这条路径会填充入口版本。
  int read_bucket_info(const rgw_bucket& bucket,
                       RGWBucketInfo *info,
                       optional_yield y,
                       const DoutPrefixProvider *dpp,
                       const BucketInstance::GetParams& params = {},
		       RGWObjVersionTracker *ep_objv_tracker = nullptr);


  // 旧格式桶先拆出独立实例，再带版本写入实例属性。
  int set_bucket_instance_attrs(RGWBucketInfo& bucket_info,
                                std::map<std::string, bufferlist>& attrs,
                                RGWObjVersionTracker *objv_tracker,
                                optional_yield y,
                                const DoutPrefixProvider *dpp);

  /* user/bucket */
  // 先登记所有者目录，默认再写入口，传入快照时可省去入口读取。
  // 添加目录项或写入口失败都按 update_entrypoint=true 尝试解绑，再返回原错误。
  int link_bucket(librados::Rados& rados,
                  const rgw_owner& owner,
                  const rgw_bucket& bucket,
                  ceph::real_time creation_time,
		  optional_yield y,
                  const DoutPrefixProvider *dpp,
                  bool update_entrypoint = true,
                  rgw_ep_info *pinfo = nullptr);

  // 先移除目录项，按需校验入口所有者并清除关联位，目录删除错误仅记日志。
  int unlink_bucket(librados::Rados& rados,
                    const rgw_owner& owner,
                    const rgw_bucket& bucket,
		    optional_yield y,
                    const DoutPrefixProvider *dpp,
                    bool update_entrypoint = true);

  // 批量原地填充统计，系统对象后端成功返回桶数。
  int read_buckets_stats(std::vector<RGWBucketEnt>& buckets,
                         optional_yield y,
                         const DoutPrefixProvider *dpp);

  // 把单桶的修改时间与用量填入结果项。
  int read_bucket_stats(const rgw_bucket& bucket,
                        RGWBucketEnt *result,
                        optional_yield y,
                        const DoutPrefixProvider *dpp);

  /* quota related */
  // 从索引取得用量后写回所有者目录，结果指针可为空。
  int sync_owner_stats(const DoutPrefixProvider *dpp,
                       librados::Rados& rados,
                       const rgw_owner& owner,
                       const RGWBucketInfo& bucket_info,
                       optional_yield y,
                       RGWBucketEnt* pent);

  /* bucket sync */
  // 按给定区域及桶取得共享的同步策略处理器。
  int get_sync_policy_handler(std::optional<rgw_zone_id> zone,
                              std::optional<rgw_bucket> bucket,
			      RGWBucketSyncPolicyHandlerRef *phandler,
			      optional_yield y,
                              const DoutPrefixProvider *dpp);
  // 正值表示允许导出，零表示不导出，负值表示策略查询失败。
  int bucket_exports_data(const rgw_bucket& bucket,
                          optional_yield y,
                          const DoutPrefixProvider *dpp);
  // 查询本地区域的导入方向，调用者应先检查负错误码。
  int bucket_imports_data(const rgw_bucket& bucket,
                          optional_yield y,
                          const DoutPrefixProvider *dpp);

private:
  // 重读旧入口并拆分内嵌实例，已转换时直接成功。
  int convert_old_bucket_info(const rgw_bucket& bucket,
                              optional_yield y,
                              const DoutPrefixProvider *dpp);

  // 先存实例，缺少独立实例对象或显式要求时再以单独版本写入口。
  int do_store_linked_bucket_info(RGWBucketInfo& info,
                                  RGWBucketInfo *orig_info,
                                  bool exclusive, real_time mtime,
                                  obj_version *pep_objv,
                                  std::map<std::string, bufferlist> *pattrs,
                                  bool create_entry_point,
				  optional_yield,
                                  const DoutPrefixProvider *dpp);
};

bool rgw_find_bucket_by_id(const DoutPrefixProvider *dpp, CephContext *cct, rgw::sal::Driver* driver, const std::string& marker,
                           const std::string& bucket_id, rgw_bucket* bucket_out);

