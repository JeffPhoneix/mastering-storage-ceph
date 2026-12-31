// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <optional>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "common/tracer.h"
#include "rgw_cksum.h"
#include "rgw_sal_fwd.h"
#include "rgw_lua.h"
#include "rgw_notify_event_type.h"
#include "rgw_req_context.h"
#include "include/random.h"
#include "include/function2.hpp"

// FIXME: following subclass dependencies
#include "driver/rados/rgw_user.h"
#include "driver/rados/rgw_datalog_notify.h"

struct RGWBucketEnt;
class RGWRESTMgr;
class RGWLC;
struct rgw_user_bucket;
class RGWUsageBatch;
class RGWCoroutinesManagerRegistry;
class RGWBucketSyncPolicyHandler;
using RGWBucketSyncPolicyHandlerRef = std::shared_ptr<RGWBucketSyncPolicyHandler>;
class RGWDataSyncStatusManager;
class RGWSyncModuleInstance;
typedef std::shared_ptr<RGWSyncModuleInstance> RGWSyncModuleInstanceRef;
class RGWCompressionInfo;
struct rgw_pubsub_topics;
struct rgw_pubsub_bucket_topics;
class RGWZonePlacementInfo;
struct rgw_pubsub_topic;
struct RGWOIDCProviderInfo;
struct RGWRoleInfo;
class RGWGetObj_Filter;

// 列举桶内条目时，调用方可按名称指定需要额外核验的对象。
using RGWBucketListNameFilter = std::function<bool (const std::string&)>;


namespace rgw {
  class Aio;
  namespace IAM { struct Policy; }
}

namespace rgw::restore {
  class Restore;
  struct RestoreEntry;
}

namespace rgw::lua {
  class Background;
}

// 读取路径通过回调逐段交付数据，避免调用方一次接收整个对象。
class RGWGetDataCB {
public:
  // 偏移和长度以字节定位本次缓冲区中的有效片段，负返回值可向上传递读取错误。
  virtual int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) = 0;
  RGWGetDataCB() {}
  virtual ~RGWGetDataCB() {}
};

// 用量日志跨页读取时同时保留分片位置和片内进度。
struct RGWUsageIter {
  // 后端返回的续读标记随同迭代器传回下一轮。
  std::string read_iter;
  // 从零开始选择本轮读取的日志索引。
  uint32_t index;

  // 初次遍历没有片内标记，从首个索引起步。
  RGWUsageIter() : index(0) {}
};

/**
 * @struct RGWClusterStat
 * Cluster-wide usage information
 */
// 集群容量与对象数采用不同计量单位。
struct RGWClusterStat {
  /// total device size
  // 总容量按千字节返回。
  uint64_t kb;
  /// total used
  // 已用容量沿用总量的单位。
  uint64_t kb_used;
  /// total available/free
  // 可用容量直接取自后端统计。
  uint64_t kb_avail;
  /// number of objects
  // 对象按个计数，不能与容量相加。
  uint64_t num_objects;
};

/**
 * @defgroup RGWSAL RGW Store Abstraction Layer
 *
 * The Store Abstraction Layer is an API that separates the top layer of RGW that
 * handles client protocols (such as S3 or Swift) from the bottom layer of RGW that
 * interacts with a backing store.  It allows the creation of multiple backing stores
 * that can co-exist with a single RGW instance, and allows the creation of stacking
 * layers of translators that can modify operations as they pass down the stack.
 * Examples of translators might be a cache layer, a duplication layer that copies
 * operations to multiple stores, or a policy layer that sends some operations to one
 * store and some to another.
 *
 * The basic unit of a SAL implementation is the Store.  Whether an actual backing store
 * or a translator, there will be a Store implementation that represents it.  Examples
 * are the RadosStore that communicates via RADOS with a Ceph cluster, and the DBStore
 * that uses a SQL db (such as SQLite3) as a backing store.  There is a singleton
 * instance of each Store.
 *
 * Data within RGW is owned by a User.  The User is the unit of authentication and
 * access control.
 *
 * Data within RGW is stored as an Object.  Each Object is a single chunk of data, owned
 * by a single User, contained within a single Bucket.  It has metadata associated with
 * it, such as size, owner, and so on, and a set of key-value attributes that can
 * contain anything needed by the top half.
 *
 * Data with RGW is organized into Buckets.  Each Bucket is owned by a User, and
 * contains Objects.  There is a single, flat layer of Buckets, there is no hierarchy,
 * and each Object is contained in a single Bucket.
 *
 * Instantiations of SAL classes are done as unique pointers, using std::unique_ptr.
 * Instances of these classes are acquired via getters, and it's up to the caller to
 * manage the lifetime.
 *
 * @note Anything using RGWObjContext is subject to change, as that type will not be
 * used in the final API.
 * @{
 */

/**
 * @file rgw_sal.h
 * @brief Base abstractions and API for SAL
 */

namespace rgw { namespace sal {

/**
 * @addtogroup RGWSAL
 * @{
 */

#define RGW_SAL_VERSION 1

struct MPSerializer;
class GCChain;
class RGWRole;

// 复制对象时指定源属性和请求提供的目标属性如何组合。
enum AttrsMod {
  // 沿用源对象属性。
  ATTRSMOD_NONE    = 0,
  // 以替换方式应用目标属性。
  ATTRSMOD_REPLACE = 1,
  // 合并两侧属性，允许保留未替换的源属性。
  ATTRSMOD_MERGE   = 2
};

// 请求后端记录这次变更，普通 PUT 在完成阶段传入此位。
static constexpr uint32_t FLAG_LOG_OP = 0x0001;
// 指示本次操作抑制版本化处理。
static constexpr uint32_t FLAG_PREVENT_VERSIONING = 0x0002;

// if cannot do all elements of op, do as much as possible (e.g.,
// delete object where head object is missing)
// 即使对象头已缺失，也请求尽量完成仍可执行的删除步骤。
static constexpr uint32_t FLAG_FORCE_OP = 0x0004;
// 跳过逻辑对象头更新，调用方需区分实例变更与当前版本指向。
static constexpr uint32_t FLAG_SKIP_UPDATE_OLH = 0x0008;

// 云端对象恢复状态用于区分尚未恢复、正在处理和最终结果。
enum class RGWRestoreStatus : uint8_t {
  // 尚无恢复状态记录。
  None  = 0,
  // 已有恢复请求在执行，可据此识别重复申请。
  RestoreAlreadyInProgress = 1,
  // 已从云端恢复，保留时长另由恢复类型决定。
  CloudRestored = 2,
  // 恢复未成功，不能据此使用本地副本。
  RestoreFailed = 3
};

std::string_view rgw_restore_status_dump(rgw::sal::RGWRestoreStatus status);

// 恢复方式决定本地副本是否有临时保留期限。
enum class RGWRestoreType : uint8_t {
  // 未指定恢复方式。
  None = 0,
  // 临时副本需结合到期时间使用。
  Temporary = 1,
  // 永久恢复不采用临时副本的到期语义。
  Permanent = 2
};

std::string_view rgw_restore_type_dump(rgw::sal::RGWRestoreType type);

// a simple streaming data processing abstraction
/**
 * @brief A simple streaming data processing abstraction
 */
// 过滤器和后端写入器共用按偏移消费数据的接口。
class DataProcessor {
 public:
  virtual ~DataProcessor() {}

  /**
   * @brief Consume a bufferlist in its entirety at the given object offset.
   *
   * An empty bufferlist is given to request that any buffered data be flushed, though this doesn't
   * wait for completions
   */
  // 偏移以字节计，空缓冲区要求送出缓存数据，此时在途写入仍可能尚未完成。
  virtual int process(bufferlist&& data, uint64_t offset) = 0;
};

/**
 * @brief a data consumer that writes an object in a bucket
 */
// 对象写入在流式处理之外还需要准备和最终提交两个阶段。
class ObjectProcessor : public DataProcessor {
 public:
  /** prepare to start processing object data */
  // 先建立本次写入所需的状态，失败时 PUT 直接退出，不再送入正文。
  virtual int prepare(optional_yield y) = 0;

  // 普通 PUT 传入写入条件和记录操作标志，上传单段时标志为零，两者都可省略取消输出。
  /** complete the operation and make its result visible to clients */
  // 正文刷新后提交校验信息、条件和属性，记账字节数可能与压缩后的存储长度不同。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) = 0;
};

/**
 * @brief A list of buckets
 *
 * This is the result from a bucket listing operation.
 */
// 按所有者列桶时将本页条目和翻页位置一起交回。
struct BucketList {
  /// The list of results, sorted by bucket name
  // 本页包含桶条目，是否附带统计由查询参数决定。
  std::vector<RGWBucketEnt> buckets;
  /// The next marker to resume listing, or empty
  // 非空时用作下次列桶的起始标记。
  std::string next_marker;
};

/// A list of roles
// 角色列表保留当前页的角色信息和继续查询的位置。
struct RoleList {
  /// The list of results, sorted by name
  // 当前页可直接消费角色信息，无需逐个再按名称构造。
  std::vector<RGWRoleInfo> roles;
  /// The next marker to resume listing, or empty
  // 继续同一范围的角色查询时沿用此标记。
  std::string next_marker;
};

/// A list of users
// 账户用户和组成员查询共用这一分页结果。
struct UserList {
  /// The list of results, sorted by name
  // 保存本次命中的用户记录。
  std::vector<RGWUserInfo> users;
  /// The next marker to resume listing, or empty
  // 未列完时交给下一次用户查询。
  std::string next_marker;
};

/// A list of groups
// 账户内的组按页返回。
struct GroupList {
  /// The list of results, sorted by name
  // 当前页存放组信息，成员列表需单独读取。
  std::vector<RGWGroupInfo> groups;
  /// The next marker to resume listing, or empty
  // 续列时保持账户和路径筛选条件不变。
  std::string next_marker;
};

/// A list of topic names
// 主题查询返回名称页，详细配置另行读取。
struct TopicList {
  /// The list of results, sorted by name
  // 这里保存主题名称，不持有消息队列。
  std::vector<std::string> topics;
  /// The next marker to resume listing, or empty
  // 非空游标供同一账户继续列举主题。
  std::string next_marker;
};

/**
 * @brief A factory for DataProcessor instances
 *
 * This factory is used to create DataProcessor instances that can process data
 * in a streaming fashion. It is used by the RGWGetDataCB interface to allow
 * data to be processed as it is read from the backing store.
 * The factory is responsible for passing the read data to the DataProcessor
 * passed through the set_writer() method.
 */
// 复制时把读侧过滤器接到目标写入器，允许途中变换数据。
class DataProcessorFactory {
 public:
  DataProcessorFactory() {}
  virtual ~DataProcessorFactory() {}

  // 绑定下游处理器并根据属性建立转换链，调用方负责维持写入器寿命。
  virtual int set_writer(DataProcessor* writer,
                         Attrs& attrs,
                         const DoutPrefixProvider *dpp,
                         optional_yield y) = 0;
  // 读取源对象时从这个过滤器入口送入数据。
  virtual RGWGetObj_Filter* get_filter() = 0;
  // 据此判断是否需要实际搬运正文。
  virtual bool need_copy_data() = 0;
  // true when the data is decrypted or encrypted
  // 默认将搬运需求作为加解密判断，具体转换可覆盖此行为。
  virtual bool need_crypt() { return need_copy_data(); }
  // 数据处理结束后允许修正属性，默认保留原值。
  virtual void finalize_attrs(Attrs& attrs) { /* default implementation does nothing */ }

  /*
   * Override the accounted size for the bucket index.  Called after
   * finalize_attrs().  Returns the logical object size when the
   * factory knows better than the default heuristic, e.g. after
   * decompressing data whose recompression was a no-op.
   */
  // 属性定稿后再确定桶索引的逻辑字节数，转换层可覆盖推算值。
  virtual uint64_t get_accounted_size(uint64_t default_size) {
    // 没有额外长度信息时沿用调用方估算。
    return default_size;
  }
};

/**
 * @brief Base singleton representing a Store or Filter
 *
 * The Driver is the base abstraction of the SAL layer.  It represents a base storage
 * mechanism, or a intermediate stacking layer.  There is a single instance of a given
 * Driver per RGW, and this Driver mediates all access to it's backing.
 *
 * A Driver contains, loosely, @a User, @a Bucket, and @a Object entities.  The @a Object
 * contains data, and it's associated metadata.  The @a Bucket contains Objects, and
 * metadata about the bucket.  Both Buckets and Objects are owned by a @a User, which is
 * the basic unit of access control.
 *
 * A Driver also has metadata and some global responsibilities.  For example, a driver is
 * responsible for managing the LifeCycle activities for it's data.
 */
// 驱动是请求访问存储的入口，具体后端或外层过滤器决定返回哪种句柄。
class Driver {
  public:
    Driver() {}
    virtual ~Driver() = default;

    /** Post-creation initialization of driver */
    // 接入网关上下文，初始化失败由驱动管理器释放实例。
    virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp) = 0;
    /** Name of this driver provider (e.g., "rados") */
    // 返回当前实现的名称，用于区分驱动类型。
    virtual const std::string get_name() const = 0;
    /** Get cluster unique identifier */
    // 查询后端集群身份，区别于单个网关实例的标识。
    virtual std::string get_cluster_id(const DoutPrefixProvider* dpp,  optional_yield y) = 0;
    /** Get a User from a rgw_user.  Does not query driver for user info, so quick */
    // 从用户标识构造句柄，实际加载用户记录另有接口。
    virtual std::unique_ptr<User> get_user(const rgw_user& u) = 0;
    /** Lookup a User by access key.  Queries driver for user info. */
    // 通过访问密钥反查用户，成功后由调用方接管句柄。
    virtual int get_user_by_access_key(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user) = 0;
    /** Lookup a User by email address.  Queries driver for user info. */
    // 使用邮箱查找用户，账户邮箱另有查询路径。
    virtual int get_user_by_email(const DoutPrefixProvider* dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user) = 0;
    /** Lookup a User by swift username.  Queries driver for user info. */
    // 按 Swift 身份字符串解析对应用户。
    virtual int get_user_by_swift(const DoutPrefixProvider* dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user) = 0;

    /** Lookup RGWAccountInfo by id */
    // 读取账户信息时一并取回属性和后续条件写需要的版本。
    virtual int load_account_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view id,
                                   RGWAccountInfo& info,
                                   Attrs& attrs,
                                   RGWObjVersionTracker& objv) = 0;
    /** Lookup RGWAccountInfo by name */
    // 账户名称的查找范围由租户限定。
    virtual int load_account_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view tenant,
                                     std::string_view name,
                                     RGWAccountInfo& info,
                                     Attrs& attrs,
                                     RGWObjVersionTracker& objv) = 0;
    /** Lookup RGWAccountInfo by email address */
    // 邮箱查询也返回账户版本，供后续修改检查冲突。
    virtual int load_account_by_email(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view email,
                                      RGWAccountInfo& info,
                                      Attrs& attrs,
                                      RGWObjVersionTracker& objv) = 0;
    /** Write or overwrite an account */
    // 独占写用于创建，更新时可传旧信息帮助维护发生变化的查找键。
    virtual int store_account(const DoutPrefixProvider* dpp,
                              optional_yield y, bool exclusive,
                              const RGWAccountInfo& info,
                              const RGWAccountInfo* old_info,
                              const Attrs& attrs,
                              RGWObjVersionTracker& objv) = 0;
    /** Delete an account */
    // 删除时携带已读账户版本，供后端检查并发修改。
    virtual int delete_account(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               const RGWAccountInfo& info,
                               RGWObjVersionTracker& objv) = 0;

    /** Load cumulative bucket storage stats for the given owner */
    // 按用户或账户读汇总统计，分别输出上次同步和更新时间。
    virtual int load_stats(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           const rgw_owner& owner,
                           RGWStorageStats& stats,
                           ceph::real_time& last_synced,
                           ceph::real_time& last_updated) = 0;
    /** Load owner storage stats asynchronously */
    // 提交异步读取时传递计数引用，统计结果由回调交付。
    virtual int load_stats_async(const DoutPrefixProvider* dpp,
                                 const rgw_owner& owner,
                                 boost::intrusive_ptr<ReadStatsCB> cb) = 0;
    /** Recalculate the sum of bucket stats */
    // 重置指定所有者的统计，供重新汇总使用。
    virtual int reset_stats(const DoutPrefixProvider *dpp,
                            optional_yield y,
                            const rgw_owner& owner) = 0;
    /** Finish syncing owner stats by updating last_synced timestamp */
    // 通知后端已完成该所有者的统计刷新。
    virtual int complete_flush_stats(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     const rgw_owner& owner) = 0;

    /** Look up the owner (user or account) for the given email address */
    // 邮箱可解析为用户或账户，返回统一的所有者标识。
    virtual int load_owner_by_email(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view email,
                                    rgw_owner& owner) = 0;

    /** Count the number of roles belonging to the given account. */
    // 按账户统计角色数量，供检查角色数限制。
    virtual int count_account_roles(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    uint32_t& count) = 0;
    /** Return a paginated listing of the account's roles. */
    // 在账户范围内按路径前缀筛选角色，单页不超过请求上限。
    virtual int list_account_roles(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view path_prefix,
                                   std::string_view marker,
                                   uint32_t max_items,
                                   RoleList& listing) = 0;

    /** Load an account's user by username. */
    // 按账户、租户和用户名共同定位账户用户。
    virtual int load_account_user_by_name(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view account_id,
                                          std::string_view tenant,
                                          std::string_view username,
                                          std::unique_ptr<User>* user) = 0;
    /** Count the number of users belonging to the given account. */
    // 查询账户用户总数，无需列出每条记录。
    virtual int count_account_users(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    uint32_t& count) = 0;
    /** Return a paginated listing of the account's users. */
    // 在指定账户和租户下按路径前缀分页读取用户。
    virtual int list_account_users(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view tenant,
                                   std::string_view path_prefix,
                                   std::string_view marker,
                                   uint32_t max_items,
                                   UserList& listing) = 0;

    /// @group Group
    ///@{
    /** Load an account's group by id. */
    // 按组标识取回组属性及后续修改所需版本。
    virtual int load_group_by_id(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view id,
                                 RGWGroupInfo& info, Attrs& attrs,
                                 RGWObjVersionTracker& objv) = 0;
    /** Load an account's group by name. */
    // 同名组由账户标识区分。
    virtual int load_group_by_name(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view name,
                                   RGWGroupInfo& info, Attrs& attrs,
                                   RGWObjVersionTracker& objv) = 0;
    /** Write or overwrite a group. */
    // 保存组信息时可带旧记录，以便更新名称等关联项。
    virtual int store_group(const DoutPrefixProvider* dpp, optional_yield y,
                            const RGWGroupInfo& info, const Attrs& attrs,
                            RGWObjVersionTracker& objv, bool exclusive,
                            const RGWGroupInfo* old_info) = 0;
    /** Remove a group. */
    // 以组记录和版本为依据删除指定组。
    virtual int remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                             const RGWGroupInfo& info,
                             RGWObjVersionTracker& objv) = 0;
    /** Return a paginated listing of the group's users. */
    // 从组标识对应的成员集合中分页取用户。
    virtual int list_group_users(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view tenant,
                                 std::string_view id,
                                 std::string_view marker,
                                 uint32_t max_items,
                                 UserList& listing) = 0;
    /** Count the number of groups belonging to the given account. */
    // 取得账户下的组数量用于配额判断。
    virtual int count_account_groups(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view account_id,
                                     uint32_t& count) = 0;
    /** Return a paginated listing of the account's groups. */
    // 按账户和路径前缀列组，游标用于接续同一查询。
    virtual int list_account_groups(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    std::string_view path_prefix,
                                    std::string_view marker,
                                    uint32_t max_items,
                                    GroupList& listing) = 0;
    ///@}

    /** Get a basic Object.  This Object is not looked up, and is incomplete, since is
     * does not have a bucket.  This should only be used when an Object is needed before
     * there is a Bucket, otherwise use the get_object() in the Bucket class. */
    // 仅有对象键时先创建句柄，桶归属可随后绑定。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) = 0;
    /** Get a Bucket by info.  Does not query the driver, just uses the give bucket info. */
    // 已有完整桶信息时可直接包装为驱动对应的桶实例。
    virtual std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i) = 0;
    /** Load a Bucket by key.  Queries driver for bucket info.  On -ENOENT, the
     * bucket must still be allocated to support bucket->create(). */
    // 按键加载桶，返回 -ENOENT 时仍须分配句柄，让调用方能接着创建桶。
    virtual int load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<Bucket>* bucket, optional_yield y) = 0;
    /** List the buckets of a given owner */
    // 在所有者和租户范围内按起止标记列桶，可按需附带统计。
    virtual int list_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& tenant,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, bool need_stats, BucketList& buckets,
			     optional_yield y) = 0;
    /** For multisite, this driver is the zone's master */
    // 判断当前区域是否承担元数据主站职责。
    virtual bool is_meta_master() = 0;
    /** Get zone info for this driver */
    // 借用当前区域配置，调用方不接管其生命周期。
    virtual Zone* get_zone() = 0;
    /** Get a unique ID specific to this zone. */
    // 将给定序号纳入区域标识范围，生成操作可用的唯一字符串。
    virtual std::string zone_unique_id(uint64_t unique_num) = 0;
    /** Get a unique Swift transaction ID specific to this zone */
    // 以区域和序号生成请求使用的事务标识。
    virtual std::string zone_unique_trans_id(const uint64_t unique_num) = 0;
    /** Lookup a zonegroup by ID */
    // 用组标识取得由调用方持有的区域组句柄。
    virtual int get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zonegroup) = 0;
    /** List all zones in all zone groups by ID */
    // 收集区域标识，后续可按标识查询区域详情。
    virtual int list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids) = 0;
    /** Get statistics about the cluster represented by this driver */
    virtual int cluster_stat(RGWClusterStat& stats) = 0;
    /** Get a @a Lifecycle object. Used to manage/run lifecycle transitions */
    // 创建访问生命周期任务记录的后端接口。
    virtual std::unique_ptr<Lifecycle> get_lifecycle(void) = 0;
    /** Get a @a Restore object. Used to manage/run restore objects */
    // 返回恢复任务存储接口，具体执行器由另一入口提供。
    virtual std::unique_ptr<Restore> get_restore(void) = 0;
    /** Reset the temporarily restored objects which are expired */
    // 触发后端处理已到期对象，结果由具体驱动返回。
    virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) = 0;

     /** Get a @a Notification object.  Used to communicate with non-RGW daemons, such as
      * management/tracking software */
    /** RGWOp variant */
    // 请求路径用源对象、目标对象和事件类型构造通知，允许另给对象名。
    virtual std::unique_ptr<Notification> get_notification(rgw::sal::Object* obj, rgw::sal::Object* src_obj, req_state* s,
        rgw::notify::EventType event_type, optional_yield y, const std::string* object_name=nullptr) = 0;
    /** No-req_state variant (e.g., rgwlc) */
    // 没有完整请求状态时由调用方显式提供桶、用户、请求标识及事件列表。
    virtual std::unique_ptr<Notification> get_notification(
        const DoutPrefixProvider* dpp,
        rgw::sal::Object* obj,
        rgw::sal::Object* src_obj,
        const rgw::notify::EventTypeList& event_types,
        rgw::sal::Bucket* _bucket,
        std::string& _user_id,
        std::string& _user_tenant,
        std::string& _req_id,
        optional_yield y) = 0;
    /** Read the topic config entry into @a data and (optionally) @a objv_tracker */
    // 旧格式按租户整批读取主题，可同时取得版本。
    virtual int read_topics(const std::string& tenant, rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** check if the v1 topics object exists */
    // 检查旧版主题记录是否存在，供选择兼容路径。
    virtual int stat_topics_v1(const std::string& tenant, optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** Write @a info and (optionally) @a objv_tracker into the config */
    // 旧格式修改以整组主题为单位，版本跟踪覆盖整个集合。
    virtual int write_topics(const std::string& tenant, const rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** Remove the topic config, optionally a specific version */
    // 移除租户的旧版主题集合，可附带版本条件。
    virtual int remove_topics(const std::string& tenant, RGWObjVersionTracker* objv_tracker,
        optional_yield y,const DoutPrefixProvider *dpp) = 0;
    /** Read the topic config entry into data and (optionally) objv_tracker */
    // 新格式按租户和主题名单独读取配置。
    virtual int read_topic_v2(const std::string& topic_name,
                              const std::string& tenant,
                              rgw_pubsub_topic& topic,
                              RGWObjVersionTracker* objv_tracker,
                              optional_yield y,
                              const DoutPrefixProvider* dpp) = 0;
    /** Write topic info and @a objv_tracker into the config */
    // 单主题写可选择独占创建，后续更新使用该主题的版本。
    virtual int write_topic_v2(const rgw_pubsub_topic& topic, bool exclusive,
                               RGWObjVersionTracker& objv_tracker,
                               optional_yield y,
                               const DoutPrefixProvider* dpp) = 0;
    /** Remove the topic config, optionally a specific version */
    // 删除限定在给定租户的单个主题。
    virtual int remove_topic_v2(const std::string& topic_name,
                                const std::string& tenant,
                                RGWObjVersionTracker& objv_tracker,
                                optional_yield y,
                                const DoutPrefixProvider* dpp) = 0;
    /** Return a paginated listing of the account's topic names */
    // 按账户分页查询主题名称，返回的标记供下一页使用。
    virtual int list_account_topics(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    std::string_view marker,
                                    uint32_t max_items,
                                    TopicList& listing) = 0;

    // TODO: backends should manage persistent topic queues internally on
    // write_topic_v2()/remove_topic_v2()
    // 为持久通知登记主题队列，供后续投递使用。
    virtual int add_persistent_topic(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     const std::string& topic_queue) = 0;
    // 按队列名称撤销持久主题登记。
    virtual int remove_persistent_topic(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        const std::string& topic_queue) = 0;

    /** Update the bucket-topic mapping in the store, if |add_mapping|=true then
     * adding the |bucket_key| |topic| mapping to store, else delete the
     * |bucket_key| |topic| mapping from the store.  The |bucket_key| is
     * in the format |tenant_name + "/" + bucket_name| if tenant is not empty
     * else |bucket_name|*/
    // 根据布尔值添加或移除主题到桶键的反向映射。
    virtual int update_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                            const std::string& bucket_key,
                                            bool add_mapping,
                                            optional_yield y,
                                            const DoutPrefixProvider* dpp) = 0;
    /** Remove the |bucket_key| from bucket-topic mapping in the store, for all
    the topics under |bucket_topics|*/
    // 清理桶通知时从所列各主题中移除同一个桶键。
    virtual int remove_bucket_mapping_from_topics(
        const rgw_pubsub_bucket_topics& bucket_topics,
        const std::string& bucket_key,
        optional_yield y,
        const DoutPrefixProvider* dpp) = 0;
    /** Get the bucket-topic mapping from the backend store. The |bucket_keys|
     * are in the format |tenant_name + "/" + bucket_name| if tenant is not
     * empty else |bucket_name|*/
    // 反查引用此主题的桶，集合按桶键去重。
    virtual int get_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                         std::set<std::string>& bucket_keys,
                                         optional_yield y,
                                         const DoutPrefixProvider* dpp) = 0;
    /** Get access to the lifecycle management thread */
    // 借用执行生命周期规则的服务实例。
    virtual RGWLC* get_rgwlc(void) = 0;
    /** Get access to the tier restore management thread */
    // 借用后台恢复服务，区别于保存任务数据的接口。
    virtual rgw::restore::Restore* get_rgwrestore(void) = 0;   
    /** Get access to the coroutine registry.  Used to create new coroutine managers */
    // 获取驱动持有的协程管理器注册表。
    virtual RGWCoroutinesManagerRegistry* get_cr_registry() = 0;

    /** Log usage data to the driver.  Usage data is things like bytes sent/received and
     * op count */
    // 按用户和桶批量写入已聚合的使用量。
    virtual int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y) = 0;
    /** Log OP data to the driver.  Data is opaque to SAL */
    // 将编码后的操作日志交给指定日志对象。
    virtual int log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl) = 0;
    /** Register this driver to the service map.  Somewhat Rados specific; may be removed*/
    virtual int register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type,
					const std::map<std::string, std::string>& meta) = 0;
    /** Get default quota info.  Used as fallback if a user or bucket has no quota set*/
    // 读取网关可用的全局配额参数。
    virtual void get_quota(RGWQuota& quota) = 0;
    /** Get global rate limit configuration*/
    // 分别返回桶、用户、账户和匿名请求的限速设置。
    virtual void get_ratelimit(RGWRateLimitInfo& bucket_ratelimit, RGWRateLimitInfo& user_ratelimit,
      RGWRateLimitInfo& account_ratelimit, RGWRateLimitInfo& anon_ratelimit) = 0;
    /** Enable or disable a set of bucket.  e.g. if a User is suspended */
    // 统一切换传入各桶的启用状态。
    virtual int set_buckets_enabled(const DoutPrefixProvider* dpp, std::vector<rgw_bucket>& buckets, bool enabled, optional_yield y) = 0;
    /** Get a new request ID */
    // 分配请求序号，供生成带区域信息的请求标识。
    virtual uint64_t get_new_req_id() = 0;
    /** Get a handler for bucket sync policy. */
    // 可按区域和桶限定同步策略，输出共享的策略处理器。
    virtual int get_sync_policy_handler(const DoutPrefixProvider* dpp,
					std::optional<rgw_zone_id> zone,
					std::optional<rgw_bucket> bucket,
					RGWBucketSyncPolicyHandlerRef* phandler,
					optional_yield y) = 0;
    /** Get a status manager for bucket sync */
    // 按源区域查找负责跟踪数据同步进度的管理器。
    virtual RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone) = 0;
    /** Wake up sync threads for bucket metadata sync */
    // 通知元数据同步任务重新检查指定分片。
    virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) = 0;
    /** Wake up sync threads for bucket data sync */
    // 按源区域把分片及对应通知条目交给数据同步任务。
    virtual void wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, boost::container::flat_map<int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids) = 0;
    /** Clear all usage statistics globally */
    // 清除用量记录，范围不限于单个用户。
    virtual int clear_usage(const DoutPrefixProvider *dpp, optional_yield y) = 0;
    /** Get usage statistics for all users and buckets */
    // 在给定时间段内分页汇总用量，截断时保留迭代器继续读取。
    virtual int read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
			       uint32_t max_entries, bool* is_truncated,
			       RGWUsageIter& usage_iter,
			       std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) = 0;
    /** Trim usage log for all users and buckets */
    // 按起止时间裁剪所有用户的用量历史。
    virtual int trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) = 0;
    /** Get a configuration value for the given name */
    // 按配置键读取原始字节，由上层解释内容。
    virtual int get_config_key_val(std::string name, bufferlist* bl) = 0;
    /** Start a metadata listing of the given section */
    // 以元数据分区和起始标记创建遍历句柄。
    virtual int meta_list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void** phandle) = 0;
    /** Get the next key from a metadata list */
    // 从同一遍历位置取至多指定数量的键，截断时可继续。
    virtual int meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle, int max, std::list<std::string>& keys, bool* truncated) = 0;
    /** Complete a metadata listing */
    // 遍历结束或提前退出时释放后端保存的游标状态。
    virtual void meta_list_keys_complete(void* handle) = 0;
    /** Get the marker associated with the current metadata listing */
    // 句柄仍有效时取出当前位置，供下次重新开始遍历。
    virtual std::string meta_get_marker(void* handle) = 0;
    /** Remove a specific metadata key */
    // 按完整元数据键移除对应记录。
    virtual int meta_remove(const DoutPrefixProvider* dpp, std::string& metadata_key, optional_yield y) = 0;
    /** Get an instance of the Sync module for bucket sync */
    // 返回当前同步模块的共享引用，调用方可复用模块实例。
    virtual const RGWSyncModuleInstanceRef& get_sync_module() = 0;
    /** Get the ID of the current host */
    // 取得生成响应所需的主机标识。
    virtual std::string get_host_id() = 0;
    /** Get a Lua script manager for running lua scripts and reloading packages */
    // 使用给定模块路径构造脚本存储管理器。
    virtual std::unique_ptr<LuaManager> get_lua_manager(const std::string& luarocks_path) = 0;
    /** Get an IAM Role by name etc. */
    // 用名称、归属和可选策略参数构造角色，持久化另行执行。
    virtual std::unique_ptr<RGWRole> get_role(std::string name,
					      std::string tenant,
					      rgw_account_id account_id,
					      std::string path="",
					      std::string trust_policy="",
					      std::string description="",
					      std::string max_session_duration_str="",
                std::multimap<std::string,std::string> tags={}) = 0;
    /** Get an IAM Role by ID */
    // 已知角色标识时无需先解析租户内的名称。
    virtual std::unique_ptr<RGWRole> get_role(std::string id) = 0;
    // 将已有角色记录包装为可操作的后端句柄。
    virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) = 0;
    /** Get all IAM Roles optionally filtered by path */
    // 租户级角色查询同样支持路径前缀和分页上限。
    virtual int list_roles(const DoutPrefixProvider *dpp,
			   optional_yield y,
			   const std::string& tenant,
			   const std::string& path_prefix,
			   const std::string& marker,
			   uint32_t max_items,
			   RoleList& listing) = 0;
    // 保存身份提供方配置，独占创建可避免覆盖同一记录。
    virtual int store_oidc_provider(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    const RGWOIDCProviderInfo& info,
                                    bool exclusive,
                                    RGWObjVersionTracker* objv_tracker) = 0;
    // 租户和网址共同定位身份提供方，可取回记录版本。
    virtual int load_oidc_provider(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view tenant,
                                   std::string_view url,
                                   RGWOIDCProviderInfo& info,
                                   RGWObjVersionTracker* objv_tracker) = 0;
    // 从指定租户移除该网址对应的身份提供方。
    virtual int delete_oidc_provider(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view tenant,
                                     std::string_view url) = 0;
    /** Get all Open ID Connector providers, optionally filtered by tenant  */
    // 返回租户下的身份提供方信息集合。
    virtual int get_oidc_providers(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view tenant,
                                   std::vector<RGWOIDCProviderInfo>& providers) = 0;
    /** Get a Writer that appends to an object */
    // 追加写按字节位置校验接续点，并可回传原有记账长度，版本化桶在请求层被拒绝。
    virtual std::unique_ptr<Writer> get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size) = 0;
    /** Get a Writer that atomically writes an entire object */
    // 普通 PUT 选定对象实例后传入尾部放置规则、逻辑头版本和请求标签，此时尚未写正文。
    virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag) = 0;

    /** Get the compression type of a placement rule */
    // 按目标放置规则选择写入链使用的压缩算法。
    virtual const std::string& get_compression_type(const rgw_placement_rule& rule) = 0;
    /** Check to see if this placement rule is valid */
    // 先检查放置规则能否由当前后端满足。
    virtual bool valid_placement(const rgw_placement_rule& rule) = 0;

    /** Load a VectorBucket by key.  Queries driver for vector bucket info.  On -ENOENT, the
     * bucket must still be allocated to support bucket->create(). */
    // 按键加载向量桶，未找到时仍须为后续创建保留桶句柄。
    virtual int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<VectorBucket>* bucket, optional_yield y) = 0;
    /** List the vector buckets of a given owner. "ns" is the namespace of the vector
     * buckets: the ID of the account when the owner is an account, and the tenant
     * of the owner otherwise */
    // 分页列向量桶时，账户使用账户标识作为命名空间，其他所有者使用租户名。
    virtual int list_vector_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& ns,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, BucketList& buckets,
			     optional_yield y) = 0;

    /** Shut down background tasks, to be called while Asio is running. */
    // 需要停止后台任务的实现应在 Asio 仍运行时执行此步，默认无需动作。
    virtual void shutdown(void) { };

    /** Clean up a driver for termination */
    // 驱动管理器在删除实例前调用此入口完成收尾。
    virtual void finalize(void) = 0;

    /** Get the Ceph context associated with this driver.  May be removed. */
    // 借用驱动所在的网关上下文。
    virtual CephContext* ctx(void) = 0;

    /** Register admin APIs unique to this driver */
    virtual void register_admin_apis(RGWRESTMgr* mgr) = 0;
}; // class Driver


/// \brief Ref-counted callback object for User/Bucket read_stats_async().
// 异步统计读取通过侵入式引用计数延长回调对象的寿命。
class ReadStatsCB : public boost::intrusive_ref_counter<ReadStatsCB> {
 public:
  virtual ~ReadStatsCB() {}
  // 先检查完成状态，再使用回调期间借用的统计结果。
  virtual void handle_response(int r, const RGWStorageStats& stats) = 0;
};

/**
 * @brief User abstraction
 *
 * This represents a user.  In general, there will be a @a User associated with an OP
 * (the user performing the OP), and potentially several others acting as owners.
 * Lifetime of a User is a bit tricky , since it must last as long as any Buckets
 * associated with it.  A User has associated metadata, including a set of key/value
 * attributes, and statistics (including usage) about the User.
 */
// 用户句柄保存身份、属性和版本，修改缓存后需另行写回。
class User {
  public:
    User() {}
    virtual ~User() = default;

    /** Clone a copy of this user.  Used when modification is necessary of the copy */
    // 复制用户句柄，供另一处理路径独立持有。
    virtual std::unique_ptr<User> clone() = 0;

    /** Get the display name for this User */
    // 返回可修改的显示名，身份查找仍使用用户标识。
    virtual std::string& get_display_name() = 0;
    /** Get the tenant name for this User */
    // 租户限定用户标识的归属范围。
    virtual const std::string& get_tenant() = 0;
    /** Set the tenant name for this User */
    // 更新当前句柄中的租户部分。
    virtual void set_tenant(std::string& _t) = 0;
    /** Get the namespace for this User */
    // 读取用户标识内的命名空间。
    virtual const std::string& get_ns() = 0;
    /** Set the namespace for this User */
    // 为当前用户设置命名空间以区分同名身份。
    virtual void set_ns(std::string& _ns) = 0;
    /** Clear the namespace for this User */
    // 去掉命名空间后按无命名空间的身份使用。
    virtual void clear_ns() = 0;
    /** Get the full ID for this User */
    // 完整标识包含租户和命名空间信息。
    virtual const rgw_user& get_id() const = 0;
    /** Get the type of this User */
    // 读取用户类别，供调用方区分身份来源。
    virtual uint32_t get_type() const = 0;
    /** Get the maximum number of buckets allowed for this User */
    // 建桶前查询用户允许持有的桶数上限。
    virtual int32_t get_max_buckets() const = 0;
    /** Set the maximum number of buckets allowed for this User */
    // 修改缓存中的桶数限制，需写回用户记录才持久生效。
    virtual void set_max_buckets(int32_t _max_buckets) = 0;
    /** Set quota info */
    // 通用存储实现从配额中取容量与对象数上限。
    virtual void set_info(RGWQuotaInfo& _quota) = 0;
    /** Get the capabilities for this User */
    // 取得能力集合，供调用方校验操作权限。
    virtual const RGWUserCaps& get_caps() const = 0;
    /** Get the version tracker for this User */
    // 后续条件写复用读取用户时记录的版本。
    virtual RGWObjVersionTracker& get_version_tracker() = 0;
    /** Get the cached attributes for this User */
    // 引用当前缓存的属性表，访问本身不触发加载。
    virtual Attrs& get_attrs() = 0;
    /** Set the cached attributes fro this User */
    // 替换句柄内的用户属性，持久合并另有接口。
    virtual void set_attrs(Attrs& _attrs) = 0;
    /** Check if a User is empty */
    // 通用实现按用户标识是否为空判断。
    virtual bool empty() const = 0;
    /** Check if a User pointer is empty */
    // 先短路空指针，再查询具体用户是否为空。
    static bool empty(const User* u) { return (!u || u->empty()); }
    /** Check if a User unique_pointer is empty */
    // 检查独占句柄时不转移其所有权。
    static bool empty(const std::unique_ptr<User>& u) { return (!u || u->empty()); }
    /** Read the User attributes from the backing Store */
    // 从后端取得用户属性，失败时检查返回码。
    virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Set the attributes in attrs, leaving any other existing attrs set, and
     * write them to the backing store; a merge operation */
    // 合并指定属性并写回，保留未被覆盖的键。
    virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y) = 0;
    /** Read detailed usage stats for this User from the backing store */
    // 按用户和时间范围读取用量，截断时用同一迭代器续读。
    virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			   uint64_t end_epoch, uint32_t max_entries,
			   bool* is_truncated, RGWUsageIter& usage_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) = 0;
    /** Trim User usage stats to the given epoch range */
    // 只裁剪当前用户在指定时段内的用量记录。
    virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) = 0;

    /** Load this User from the backing store.  requires ID to be set, fills all other fields. */
    // 通过已设置的用户标识加载完整记录。
    virtual int load_user(const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Store this User to the backing store */
    // 独占模式要求新建用户，更新路径可携带旧用户信息。
    virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info = nullptr) = 0;
    /** Remove this User from the backing store */
    // 从后端移除句柄对应的用户记录。
    virtual int remove_user(const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Verify multi-factor authentication for this user */
    // 返回码表示调用状态，验证是否通过另看布尔输出。
    virtual int verify_mfa(const std::string& mfa_str, bool* verified, const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Return a paginated listing of the user's groups. */
    // 按当前用户的成员关系分页列出所属组。
    virtual int list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                            std::string_view marker, uint32_t max_items,
                            GroupList& listing) = 0;

    /* dang temporary; will be removed when User is complete */
    // 可修改引用用于组装待写回的用户信息。
    virtual RGWUserInfo& get_info() = 0;
    // 只读访问复用当前用户快照。
    virtual const RGWUserInfo& get_info() const = 0;

    /** Print the User to @a out */
    virtual void print(std::ostream& out) const = 0;

    friend inline std::ostream& operator<<(std::ostream& out, const User& u) {
      u.print(out);
      return out;
    }

    friend inline std::ostream& operator<<(std::ostream& out, const User* u) {
      if (!u)
	out << "<NULL>";
      else
	u->print(out);
      return out;
    }

    friend inline std::ostream& operator<<(std::ostream& out, const std::unique_ptr<User>& p) {
      out << p.get();
      return out;
    }
};

/**
 * @brief Bucket abstraction
 *
 * This represents a bucket.  A bucket is a container for objects.  It is owned by a user, and has
 * it's own set of metadata, including a set of key/value attributes.  A bucket may not contain
 * other buckets, only objects.  Buckets have Access Control Lists (ACLs) that control what users
 * can access the contents of the bucket, and in what ways.
 */
// 桶句柄连接桶配置、对象定位和索引列举，构造对象句柄不要求先列桶。
class Bucket {
  public:

    /**
     * @brief Parameters for a bucket list operation
     */
    // 一次列举同时限定键范围、命名空间和索引分片。
    struct ListParams {
      // 只选取匹配此前缀的对象名。
      std::string prefix;
      // 分隔符把同一层级下的后代合并成公共前缀。
      std::string delim;
      // 从上一页留下的对象键继续，版本列表还需保留实例信息。
      rgw_obj_key marker;
      // 限定遍历终点，避免继续扫描后续键。
      rgw_obj_key end_marker;
      // 内部命名空间可隔离分段等特殊条目。
      std::string ns;
      // 默认只接受指定命名空间内的条目。
      bool enforce_ns{true};
      // 允许按访问规则进一步筛选列举结果。
      rgw::AccessListFilter access_list_filter{};
      // 命中的名字要求后端额外核实条目状态。
      RGWBucketListNameFilter force_check_filter;
      // 默认不展开同一对象名的历史版本。
      bool list_versions{false};
      // 允许无序时后端可省去全局有序合并。
      bool allow_unordered{false};
      // 默认不指定单个分片，定向扫描时传入分片编号。
      int shard_id{RGW_NO_SHARD};

      friend std::ostream& operator<<(std::ostream& out, const ListParams& p) {
	out << "rgw::sal::Bucket::ListParams{ prefix=\"" << p.prefix <<
	  "\", delim=\"" << p.delim <<
	  "\", marker=\"" << p.marker <<
	  "\", end_marker=\"" << p.end_marker <<
	  "\", ns=\"" << p.ns <<
	  "\", enforce_ns=" << p.enforce_ns <<
	  ", list_versions=" << p.list_versions <<
	  ", allow_unordered=" << p.allow_unordered <<
	  ", shard_id=" << p.shard_id <<
	  " }";
	return out;
      }
    };
    /**
     * @brief Results from a bucket list operation
     */
    // 列举结果把具体条目和分隔符归并出的前缀分开。
    struct ListResults {
      // 索引条目携带键和摘要信息，正文需另走对象读取。
      std::vector<rgw_bucket_dir_entry> objs;
      // 公共前缀按字符串去重，一个前缀可代表多个对象。
      std::map<std::string, bool> common_prefixes;
      // 截断意味着当前页没有覆盖剩余的全部范围。
      bool is_truncated{false};
      // RADOS 列举成功后还会用此键更新输入游标，续列时无需从最后一个显示名称推算。
      rgw_obj_key next_marker;
    };

    Bucket() = default;
    virtual ~Bucket() = default;

    /** Get an @a Object belonging to this bucket */
    // 将对象键绑定到本桶，尚未读取对象头或验证存在性。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& key) = 0;
    /** List the contents of this bucket */
    // RADOS 从桶索引列举名字，正文写出和索引条目完成更新是两个阶段。
    virtual int list(const DoutPrefixProvider* dpp, ListParams&, int, ListResults&, optional_yield y) = 0;
    /** Get the cached attributes associated with this bucket */
    // 直接访问桶句柄已缓存的属性。
    virtual Attrs& get_attrs(void) = 0;
    /** Set the cached attributes on this bucket */
    // 替换本地属性集合，持久合并使用专门的写回接口。
    virtual int set_attrs(Attrs a) = 0;
    /** Remove this bucket from the backing store */
    // 删除桶时由调用方决定是否同时删除子对象。
    virtual int remove(const DoutPrefixProvider* dpp, bool delete_children, optional_yield y) = 0;
    /** Remove this bucket, bypassing garbage collection.  May be removed */
    // 绕过垃圾回收直接删除时指定并发上限及是否维持索引一致。
    virtual int remove_bypass_gc(int concurrent_max, bool
				 keep_index_consistent,
				 optional_yield y, const
				 DoutPrefixProvider *dpp) = 0;
    /** Get then ACL for this bucket */
    // 取得桶级访问策略供权限判断。
    virtual RGWAccessControlPolicy& get_acl(void) = 0;
    /** Set the ACL for this bucket */
    // 将新桶策略交给后端保存。
    virtual int set_acl(const DoutPrefixProvider* dpp, RGWAccessControlPolicy& acl, optional_yield y) = 0;

    /// Input parameters for create().
    // 创建桶时将归属、放置与初始索引布局一起传入。
    struct CreateParams {
      // 所有者可以是用户或账户。
      rgw_owner owner;
      // 区域组标识限定可选的放置目标。
      std::string zonegroup_id;
      // 桶的放置规则为后续对象写入提供默认目标。
      rgw_placement_rule placement_rule;
      // zone placement is optional on buckets created for another zonegroup
      // 可借用已解析的区域放置信息，未提供时为空。
      const RGWZonePlacementInfo* zone_placement = nullptr;
      // 初始访问策略随桶一起建立。
      RGWAccessControlPolicy policy;
      // 保存建桶时附带的扩展属性。
      Attrs attrs;
      // 对象锁需显式启用，默认关闭。
      bool obj_lock_enabled = false;
      // 桶标记用于区分底层对象，不是列表翻页游标。
      std::string marker;
      // 实例标识用于区分同名桶的不同实例。
      std::string bucket_id;
      // 可指定 Swift 存放旧版本的目标位置。
      std::optional<std::string> swift_ver_location;
      // 未提供时不在这里指定桶级配额。
      std::optional<RGWQuotaInfo> quota;
      // 可传入原始创建时间，避免重建时丢失时间信息。
      std::optional<ceph::real_time> creation_time;
      // 索引类型决定桶采用哪种目录组织方式。
      std::optional<rgw::BucketIndexType> index_type;
      // 显式分片数与未指定分片数可区分。
      std::optional<uint32_t> index_shards;
    };

    /// Create this bucket in the backing store.
    // 按上述参数创建桶，检查返回码后再使用创建结果。
    virtual int create(const DoutPrefixProvider* dpp,
                       const CreateParams& params,
                       optional_yield y) = 0;

    /** Load this bucket from the backing store.  Requires the key to be set, fills other fields. */
    // 为已有桶句柄从后端加载桶信息。
    virtual int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Read the bucket stats from the backing Store, synchronous */
    // 按指定代的索引布局和分片读取分类统计，可同时取版本和同步进度。
    virtual int read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			   const bucket_index_layout_generation& idx_layout,
			   int shard_id, std::string* bucket_ver, std::string* master_ver,
			   std::map<RGWObjCategory, RGWStorageStats>& stats,
			   std::string* max_marker = nullptr,
			   bool* syncstopped = nullptr) = 0;
    /** Read the bucket stats from the backing Store, asynchronous */
    // 异步读同样固定布局代和分片，最终结果交给计数引用持有的回调。
    virtual int read_stats_async(const DoutPrefixProvider *dpp,
				 const bucket_index_layout_generation& idx_layout,
				 int shard_id, boost::intrusive_ptr<ReadStatsCB> cb) = 0;
    /** Sync this bucket's stats to the owning user's stats in the backing store */
    // 将桶统计同步到所有者汇总，可提供已有桶条目。
    virtual int sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                                 RGWBucketEnt* optional_ent) = 0;
    /** Check if this bucket needs resharding, and schedule it if it does */
    // 依据对象数量判断是否需要调度重分片，调度返回不代表迁移完成。
    virtual int check_bucket_shards(const DoutPrefixProvider* dpp,
                                    uint64_t num_objs, optional_yield y) = 0;
    /** Change the owner of this bucket in the backing store.  Current owner must be set.  Does not
     * change ownership of the objects in the bucket. */
    // 已知原所有者时变更桶归属，桶内对象的归属不会随之逐个改写。
    virtual int chown(const DoutPrefixProvider* dpp,
                      const rgw_owner& new_owner,
                      const std::string& new_owner_name,
                      optional_yield y) = 0;
    /** Store the cached bucket info into the backing store */
    // 将缓存的桶信息连同修改时间写回，独占参数控制是否允许覆盖。
    virtual int put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time mtime, optional_yield y) = 0;
    /** Get the owner of this bucket */
    // 读取桶的归属标识，供配额和权限路径使用。
    virtual const rgw_owner& get_owner() const = 0;
    /** Check in the backing store if this bucket is empty */
    // 查询存储中是否还有对象，与句柄自身是否为空分开判断。
    virtual int check_empty(const DoutPrefixProvider* dpp, optional_yield y) = 0;
    /** Check if the given size fits within the quota */
    // 按对象字节数检查配额，可选择仅检查容量限制。
    virtual int check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size, optional_yield y, bool check_size_only = false) = 0;
    /** Set the attributes in attrs, leaving any other existing attrs set, and
     * write them to the backing store; a merge operation */
    // 写回新增和替换的属性，同时保留其余桶属性。
    virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y) = 0;
    /** Try to refresh the cached bucket info from the backing store.  Used in
     * read-modify-update loop. */
    // 读改写发生竞争时尝试刷新桶信息，以便基于新状态重算。
    virtual int try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y) = 0;
    /** Read usage information about this bucket from the backing store */
    // 按桶读取时段内的用量，迭代器保留跨页进度。
    virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
			   bool* is_truncated, RGWUsageIter& usage_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) = 0;
    /** Trim the usage information to the given epoch range */
    // 只裁剪本桶指定时间范围内的用量。
    virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) = 0;
    /** Remove objects from the bucket index of this bucket.  May be removed from API */
    // 从目录解除指定索引键，不能据此推断所有底层数据已删除。
    virtual int remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink) = 0;
    /** Check the state of the bucket index, and get stats from it.  May be removed from API */
    virtual int check_index(const DoutPrefixProvider *dpp, optional_yield y,
                            std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                            std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) = 0;
    /** Rebuild the bucket index.  May be removed from API */
    // 请求后端重建桶索引，具体支持程度由驱动决定。
    virtual int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y) = 0;
    /** Set a timeout on the check_index() call.  May be removed from API */
    // 设置索引待处理操作标签的超时时间。
    virtual int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout) = 0;
    /** Remove this specific bucket instance from the backing store.  May be removed from API */
    // 清理指定桶实例，目标由当前句柄确定。
    virtual int purge_instance(const DoutPrefixProvider* dpp, optional_yield y) = 0;

    /** Check if this instantiation is empty */
    // 判断桶句柄是否缺少有效标识，不能代替存储层判空。
    virtual bool empty() const = 0;
    /** Get the cached name of this bucket */
    // 读取租户范围内使用的桶名。
    virtual const std::string& get_name() const = 0;
    /** Get the cached tenant of this bucket */
    // 桶名相同时还需租户信息定位。
    virtual const std::string& get_tenant() const = 0;
    /** Get the cached marker of this bucket */
    // 返回桶自身标记，区别于对象列表的续读键。
    virtual const std::string& get_marker() const = 0;
    /** Get the cached ID of this bucket */
    // 同名桶重建后可通过实例标识区分。
    virtual const std::string& get_bucket_id() const = 0;
    /** Get the cached placement rule of this bucket */
    // 取得后续对象默认使用的放置规则。
    virtual rgw_placement_rule& get_placement_rule() = 0;
    /** Get the cached creation time of this bucket */
    // 保留桶最初创建的时间点。
    virtual ceph::real_time& get_creation_time() = 0;
    /** Get the cached modification time of this bucket */
    // 返回桶元数据最近的修改时间。
    virtual ceph::real_time& get_modification_time() = 0;
    /** Get the cached version of this bucket */
    // 访问桶元数据版本，区别于桶内对象版本。
    virtual obj_version& get_version() = 0;
    /** Set the cached version of this bucket */
    // 以给定版本更新句柄中的版本信息。
    virtual void set_version(obj_version &ver) = 0;
    /** Check if this bucket is versioned */
    // 已暂停版本控制的桶仍可属于版本化桶，追加写使用这一判断。
    virtual bool versioned() = 0;
    /** Check if this bucket has versioning enabled */
    // 普通 PUT 依据当前是否启用版本控制决定生成实例名还是清除实例。
    virtual bool versioning_enabled() = 0;

    /** Check if a Bucket pointer is empty */
    // 未绑定桶指针时直接判空，避免继续解引用。
    static bool empty(const Bucket* b) { return (!b || b->empty()); }
    /** Check if a Bucket unique pointer is empty */
    // 对独占指针同时检查句柄存在性和桶标识。
    static bool empty(const std::unique_ptr<Bucket>& b) { return (!b || b->empty()); }
    /** Clone a copy of this bucket.  Used when modification is necessary of the copy */
    // 创建另一个可独立持有的桶句柄。
    virtual std::unique_ptr<Bucket> clone() = 0;

    /** Create a multipart upload in this bucket */
    // 同一对象可有多次上传，提供上传标识才能定位特定会话。
    virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid,
				std::optional<std::string> upload_id=std::nullopt,
				ACLOwner owner={}, ceph::real_time mtime=real_clock::now()) = 0;
    /** List multipart uploads currently in this bucket */
    // 按前缀和分隔符列举未完成上传，截断时由标记续列。
    virtual int list_multiparts(const DoutPrefixProvider *dpp,
				const std::string& prefix,
				std::string& marker,
				const std::string& delim,
				const int& max_uploads,
				std::vector<std::unique_ptr<MultipartUpload>>& uploads,
				std::map<std::string, bool> *common_prefixes,
				bool *is_truncated, optional_yield y) = 0;
    /** Abort multipart uploads in a bucket */
    // 请求中止本桶的分段上传，清理由具体后端执行。
    virtual int abort_multiparts(const DoutPrefixProvider* dpp,
				 CephContext* cct, optional_yield y) = 0;

    /** Read the bucket notification config into @a notifications with and (optionally) @a objv_tracker */
    // 读取本桶订阅的主题及配置版本。
    virtual int read_topics(rgw_pubsub_bucket_topics& notifications, 
        RGWObjVersionTracker* objv_tracker, optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** Write @a notifications with (optionally) @a objv_tracker into the bucket notification config */
    // 保存桶通知关系，可通过版本跟踪防止覆盖并发修改。
    virtual int write_topics(const rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** Remove the bucket notification config with (optionally) @a objv_tracker */
    // 清除桶的通知配置，主题自身由驱动级接口管理。
    virtual int remove_topics(RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) = 0;

    /** Read the name of the pending bucket logging object name */
    // 按前缀查找当前日志对象名，版本供轮换时使用。
    virtual int get_logging_object_name(std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) = 0;
    /** Update the name of the pending bucket logging object name */
    // 更新前缀对应的日志对象名，并指明是否新建。
    virtual int set_logging_object_name(const std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        bool new_obj,
        RGWObjVersionTracker* objv_tracker) = 0;
    /** Remove the object holding the name of the pending bucket logging object */
    // 移除前缀到日志对象名的映射，日志内容另行管理。
    virtual int remove_logging_object_name(const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) = 0;
    /** Move the pending bucket logging object into the bucket
     if "last_committed" is not null, it will be set to the name of the last committed object
     if async is true, write the entry to the commit lists to be processed by the BucketLoggingManager
     * */
    // 异步模式把提交任务交给后台管理器，可另取上次已提交的名称。
    virtual int commit_logging_object(const std::string& obj_name, optional_yield y,
	const DoutPrefixProvider *dpp, const std::string& prefix,
	std::string* last_committed, bool async) = 0;
    //** Remove the pending bucket logging object */
    // 按名称和前缀移除对应日志对象。
    virtual int remove_logging_object(const std::string& obj_name, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp) = 0;
    /** Write a record to the pending bucket logging object */
    // 写入单条记录时可选择异步完成，整份日志的提交另有入口。
    virtual int write_logging_object(const std::string& obj_name, const std::string& record, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp, bool async_completion) = 0;
    /** Mark this as a cache request */
    // 标记本桶请求来自缓存路径，供具体实现识别。
    virtual void set_cache_request() = 0;

    /* dang - This is temporary, until the API is completed */
    // 获取含租户、名称和实例信息的桶键。
    virtual rgw_bucket& get_key() = 0;
    // 直接访问已缓存的完整桶信息，修改后需显式写回。
    virtual RGWBucketInfo& get_info() = 0;

    /** Print the User to @a out */
    virtual void print(std::ostream& out) const = 0;

    friend inline std::ostream& operator<<(std::ostream& out, const Bucket& b) {
      b.print(out);
      return out;
    }

    friend inline std::ostream& operator<<(std::ostream& out, const Bucket* b) {
      if (!b)
	out << "<NULL>";
      else
	b->print(out);
      return out;
    }

    friend inline std::ostream& operator<<(std::ostream& out, const std::unique_ptr<Bucket>& p) {
      out << p.get();
      return out;
    }

    // 桶身份是否相同由具体驱动比较。
    virtual bool operator==(const Bucket& b) const = 0;
    // 通过实现提供的不等判断区分桶句柄。
    virtual bool operator!=(const Bucket& b) const = 0;
};

/**
 * @brief Object abstraction
 *
 * This represents an Object.  An Object is the basic unit of data storage.  It
 * represents a blob of data, a set of metadata (such as size, owner, ACLs, etc.) and
 * a set of key/value attributes.  Objects may be versioned.  If a versioned object
 * is written to, a new object with the same name but a different version is created,
 * and the old version of the object is still accessible.  If an unversioned object
 * is written to, it is replaced, and the old data is not accessible.
 */
// 对象句柄把桶与对象键关联到一份缓存状态，读、删和写分别创建操作对象。
class Object {
  public:

    /**
     * @brief Read operation on an Object
     *
     * This represents a Read operation on an Object.  Read operations are optionally
     * asynchronous, using the iterate() API.
     */
    // 一次读取先准备条件和目标实例，再按字节范围取数据。
    struct ReadOp {
      // 指针字段可按需提供，调用方应使所指条件和输出在读取期间有效。
      struct Params {
        // 只在对象晚于指定时间修改时满足条件。
        const ceph::real_time* mod_ptr{nullptr};
        // 要求对象在指定时间后未被修改。
        const ceph::real_time* unmod_ptr{nullptr};
        // 需要比较亚秒差异时才启用高精度时间。
        bool high_precision_time{false};
        // 来源区域短标识参与判别跨区域修改顺序。
        uint32_t mod_zone_id{0};
        // 与修改时间配合使用的归置组版本。
        uint64_t mod_pg_ver{0};
        // 提供时要求实体标签匹配。
        const char* if_match{nullptr};
        // 命中排除条件时不按普通成功读取返回正文。
        const char* if_nomatch{nullptr};
        // 可选输出接收对象实际修改时间。
        ceph::real_time* lastmod{nullptr};
        // 调用方可提供位置接收读取目标对象。
        rgw_obj* target_obj{nullptr}; // XXX dang remove?

        /// If non-null, read data/attributes from the given multipart part.
        // 指定分段号时读取该段的数据和属性。
        int* part_num{nullptr};
        /// If the object is multipart, the total number of multipart
        /// parts is assigned to this output parameter.
        // 对分段对象可返回总段数，未返回与零段有别。
        std::optional<int> parts_count;
        /// partNumber read: the part's plaintext offset and object size, for Content-Range.
        // 该段在完整明文中的起始字节位置用于构造范围响应。
        std::optional<uint64_t> part_ofs;
        // 范围响应的总长度按整个对象的明文字节数计算。
        std::optional<uint64_t> full_obj_size;
      } params;

      virtual ~ReadOp() = default;

      /** Prepare the Read op.  Must be called first */
      // 先解析目标状态并检查读取条件，失败时不应继续读取。
      virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) = 0;

      /** Synchronous read. Read from @a ofs to @a end (inclusive)
       * into @a bl. Length is `end - ofs + 1`. */
      // 读入指定缓冲区，首尾都包含在内，因此相同起止位置请求一个字节。
      virtual int read(int64_t ofs, int64_t end, bufferlist& bl,
		       optional_yield y, const DoutPrefixProvider* dpp) = 0;

      /** Asynchronous read.  Read from @a ofs to @a end (inclusive)
       * calling @a cb on each read chunk. Length is `end - ofs +
       * 1`. */
      // 按块回调交付闭区间数据，调用方需维持回调对象有效。
      virtual int iterate(const DoutPrefixProvider* dpp, int64_t ofs,
			  int64_t end, RGWGetDataCB* cb, optional_yield y) = 0;

      /** Get an attribute by name */
      // 按属性名取原始值，无需请求整段正文。
      virtual int get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y) = 0;
    };

    /**
     * @brief Delete operation on an Object
     *
     * This deletes an Object from the backing store.
     */
    // 删除操作分别携带执行条件和实际命中的版本结果。
    struct DeleteOp {
      // 先设置版本策略、记账归属和可选前置条件，再执行删除。
      struct Params {
        // 桶所有者决定用量和配额计入谁的统计。
        rgw_owner bucket_owner; //< bucket owner for usage/quota accounting
        // 需要创建删除标记时使用该访问策略所有者。
        ACLOwner obj_owner; //< acl owner for delete marker if necessary
        // 桶的版本控制状态影响删除实例还是写入删除标记。
        int versioning_status{0};
        // 区分显式指定空版本与请求未指定版本。
        bool null_verid{false};
        // 逻辑对象头更新使用的版本序号。
        uint64_t olh_epoch{0};
	// 指定删除标记的实例标识，供版本化删除使用。
	std::string marker_version_id;
        // 随删除传给桶索引日志的操作标志。
        uint32_t bilog_flags{0};
        // 可一并解除其他索引键，例如清理分段记录。
        std::list<rgw_obj_index_key>* remove_objs{nullptr};
        // 过期删除可核对原定到期时间，避免误删已变更的对象。
        ceph::real_time expiration_time;
        // 对象在此之后有更新时，未修改条件不成立。
        ceph::real_time unmod_since;
        // 要求对象最后修改时间与所给时间匹配。
        ceph::real_time last_mod_time_match;
        // 携带删除操作指定的修改时间。
        ceph::real_time mtime;
        // 可要求对象字节数相等，显式匹配零长度也有效。
        std::optional<uint64_t> size_match;
        // 条件删除可要求当前实体标签匹配。
        const char *if_match{nullptr};
        // 控制时间条件是否比较亚秒部分。
        bool high_precision_time{false};
        // 跨区域传播时可附带已途经的区域集合。
        rgw_zone_set* zones_trace{nullptr};
	// 标明此次删除属于中止分段上传的清理。
	bool abortmp{false};
	// 中止时需要冲减的分段记账字节总量。
	uint64_t parts_accounted_size{0};
        // 携带版本跟踪器可检测读取后又被修改的上传元数据。
        RGWObjVersionTracker* objv_tracker = nullptr;
      } params;

      // 调用成功后由执行结果决定响应中的版本和标记信息。
      struct Result {
        // 标识删除结果是否涉及删除标记。
        bool delete_marker{false};
	// 返回本次操作对应的版本标识。
	std::string version_id;
      } result;

      virtual ~DeleteOp() = default;

      /** Delete the object */
      // 依据已设置的条件和调用标志执行删除，结果保存在当前操作内。
      virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) = 0;
    };

    Object() {}
    virtual ~Object() = default;

    /** Shortcut synchronous delete call for common deletes */
    // 便捷删除接口可同时传入待移除索引键和版本约束。
    virtual int delete_object(const DoutPrefixProvider* dpp,
			      optional_yield y,
			      uint32_t flags,
			      std::list<rgw_obj_index_key>* remove_objs,
			      RGWObjVersionTracker* objv) = 0;
    /** Copy an this object to another object. */
    // 复制时分别检查源端读取条件与目标覆盖条件，需要转换正文时由工厂连接两端。
    virtual int copy_object(const ACLOwner& owner, const rgw_user& remote_user,
               req_info* info, const rgw_zone_id& source_zone,
               rgw::sal::Object* dest_object, rgw::sal::Bucket* dest_bucket,
               rgw::sal::Bucket* src_bucket,
               const rgw_placement_rule& dest_placement,
               ceph::real_time* src_mtime, ceph::real_time* mtime,
               const ceph::real_time* mod_ptr, const ceph::real_time* unmod_ptr,
               bool high_precision_time,
               const char* if_match, const char* if_nomatch,
               const char* dest_if_match, const char* dest_if_nomatch,
               AttrsMod attrs_mod, bool copy_if_newer, Attrs& attrs,
               RGWObjCategory category, uint64_t olh_epoch,
	       boost::optional<ceph::real_time> delete_at,
               std::string* version_id, std::string* tag, std::string* etag,
               void (*progress_cb)(off_t, void *), void* progress_data,
               DataProcessorFactory* dp_factory,
               const DoutPrefixProvider* dpp, optional_yield y) = 0;

    /** return logging subsystem */
    virtual unsigned get_subsys() { return ceph_subsys_rgw; };
    /** Get the ACL for this object */
    // 读取句柄内的对象访问策略。
    virtual RGWAccessControlPolicy& get_acl(void) = 0;
    /** Set the ACL for this object */
    // 设置当前对象使用的访问策略。
    virtual int set_acl(const RGWAccessControlPolicy& acl) = 0;
    /** Mark further operations on this object as being atomic */
    // 标记后续操作是否需要原子修改保护，调用本身不执行写入。
    virtual void set_atomic(bool atomic) = 0;
    /** Check if this object is atomic */
    // 查询句柄的原子访问要求。
    virtual bool is_atomic() = 0;
    /** Pre-fetch data when reading */
    // 请求在加载对象状态时一并预取数据。
    virtual void set_prefetch_data() = 0;
    /** Check if this object should prefetch */
    // 该标志反映预取请求，不能据此认定正文已全部读取。
    virtual bool is_prefetch_data() = 0;
    /** Mark data as compressed */
    // 记录当前对象使用压缩表示，供后续处理区分长度。
    virtual void set_compressed() = 0;
    /** Check if this object is compressed */
    // 查询当前状态是否已标为压缩。
    virtual bool is_compressed() = 0;
    /** True if this object is a delete marker (newest version is deleted) */
    // 判断所选版本是否为删除标记。
    virtual bool is_delete_marker() = 0;
    /** Check if object is synced */
    // 以对象修改时间为参照判断同步是否完成。
    virtual bool is_sync_completed(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   const ceph::real_time& obj_mtime) = 0;
    /** Invalidate cached info about this object, except atomic, prefetch, and
     * compressed */
    // 作废旧状态以便重新加载，保留原子、预取和压缩标志。
    virtual void invalidate() = 0;

    /** Check to see if this object has an empty key.  This means it's uninitialized */
    // 空键表示句柄尚未初始化，零字节对象仍能有有效键。
    virtual bool empty() const = 0;
    /** Get the name of this object */
    // 返回逻辑名称，版本实例通过单独字段取得。
    virtual const std::string &get_name() const = 0;

    /** Load the object state for this object. */
    // 默认沿逻辑对象头找到当前实例，直接操作逻辑头时可关闭跟随。
    virtual int load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh = true) = 0;
    /** Apply pending olh log entries left by deletes with FLAG_SKIP_UPDATE_OLH */
    // 补做删除时延后的逻辑头日志更新，使当前版本指向反映实例变更。
    virtual int update_olh(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) = 0;
    /** Set attributes for this object from the backing store.  Attrs can be set or
     * deleted.  @note the attribute APIs may be revisited in the future. */
    // 分别传入要设置和删除的属性集，提交给后端处理。
    virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs, Attrs* delattrs, optional_yield y, uint32_t flags) = 0;
    /** Get attributes for this object */
    // 读取属性可能固定当前实例，未启用版本控制的 PUT 因此会先清除实例。
    virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) = 0;
    /** Modify attributes for this object. */
    // 修改单项属性时默认请求记录变更。
    virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val, optional_yield y, const DoutPrefixProvider* dpp,
                                 uint32_t flags = rgw::sal::FLAG_LOG_OP) = 0;
    /** Delete attributes for this object */
    // 按名移除持久属性，无需替换整个属性表。
    virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name, optional_yield y) = 0;
    /** Check to see if this object has expired */
    // 根据当前对象状态判断是否到期。
    virtual bool is_expired() = 0;
    /** Create a randomized instance ID for this object */
    // 版本控制启用且未指定版本时，为本次写入分配随机实例名。
    virtual void gen_rand_obj_instance_name() = 0;
    /** Get a multipart serializer for this object */
    // 从上传元数据对象取得命名锁句柄，完成与中止操作需竞争同一把锁。
    virtual std::unique_ptr<MPSerializer> get_serializer(const DoutPrefixProvider *dpp, optional_yield y,
							 const std::string& lock_name) = 0;
    /** Move the data of an object to new placement storage */
    // 按新放置规则迁移数据，并携带修改时间和逻辑头序号。
    virtual int transition(Bucket* bucket,
			   const rgw_placement_rule& placement_rule,
			   const real_time& mtime,
			   uint64_t olh_epoch,
			   const DoutPrefixProvider* dpp,
			   optional_yield y,
                           uint32_t flags) = 0;
    /** Move an object to the cloud */
    // 转入云层时传递索引条目和云目标集合，调用方指定是否更新对象。
    virtual int transition_to_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   rgw_bucket_dir_entry& o,
			   std::set<std::string>& cloud_targets,
			   CephContext* cct,
			   bool update_object,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) = 0;
    // 从云端恢复时可指定保留天数，还需检查是否仍在进行及返回的字节数。
    virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
		           std::optional<uint64_t> days,
   	 		   bool& in_progress,
			   uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) = 0;
    /** Check to see if two placement rules match */
    // 由后端判断两条放置规则是否匹配，供决定是否迁移数据。
    virtual bool placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2) = 0;
    /** Dump driver-specific object layout info in JSON */
    virtual int dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f) = 0;

  /* A transfer data type describing metadata specific to one part of a
   * completed multipart upload object, following the GetObjectAttributes
   * response syntax for Object::Parts here:
   * https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectAttributes.html */
    // 已完成对象的分段摘要供逐段遍历使用。
    class Part
    {
    public:
      // 分段号标识当前条目，续列时按段号定位。
      int part_number;
      // 记录本段的字节长度。
      uint32_t part_size;
      // 本段校验值与整个对象的校验信息分开记录。
      rgw::cksum::Cksum cksum;
    }; /* Part */

    /* callback function/object used by list_parts */
    // 逐段交付只读摘要，回调通过整数返回处理结果。
    using list_parts_each_t =
      const fu2::unique_function<int(const Part&) const>;
  
    /** If multipart, enumerate (a range [marker..marker+[min(max_parts, parts_count-1)] of) parts of the object */
    // 限量遍历对象的组成分段，截断时以返回的段号继续。
    virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			   int max_parts, int marker, int* next_marker,
			   bool* truncated, list_parts_each_t&& each_func,
			   optional_yield y) = 0;

    /** Get the cached attributes for this object */
    // 可修改引用直接指向句柄内属性缓存。
    virtual Attrs& get_attrs(void) = 0;
    /** Get the (const) cached attributes for this object */
    // 只读访问不触发后端加载。
    virtual const Attrs& get_attrs(void) const = 0;
    /** Set the cached attributes for this object */
    // 整体替换缓存属性，持久更新需走对象属性写接口。
    virtual int set_attrs(Attrs a) = 0;
    /** Check to see if attributes are cached on this object */
    // 区分属性尚未加载与已加载但集合为空。
    virtual bool has_attrs(void) = 0;
    /** Check to see if an attribute exists, and return it's value if it does */
    // 通过布尔结果判断缓存中是否取得指定属性。
    virtual bool get_attr(const std::string& name, bufferlist &dest) = 0;
    /** Get the cached modification time for this object */
    // 返回已加载的对象修改时间。
    virtual ceph::real_time get_mtime(void) const = 0;
    /** Set the cached modification time for this object */
    // 修正本地时间记录，不单独发起后端写入。
    virtual void set_mtime(ceph::real_time&) = 0;
    /** Get the cached size for this object */
    // 读取缓存中的对象长度，单位为字节。
    virtual uint64_t get_size(void) const = 0;
    /** Get the cached accounted size for this object */
    // 配额和索引记账使用逻辑长度，可与压缩后的长度不同。
    virtual uint64_t get_accounted_size(void) const = 0;
    /** Set the cached accounted size for this object */
    // 将已知的逻辑字节数写入对象状态。
    virtual void set_accounted_size(uint64_t) = 0;
    /** Get the cached epoch for this object */
    // 取得当前缓存的对象版本序号。
    virtual uint64_t get_epoch(void) const = 0;
    /** Set the cached epoch for this object */
    // 保存后端返回的版本序号供后续比较。
    virtual void set_epoch(uint64_t) = 0;
    /** Get the cached short zone id for this object */
    // 读取对象状态中的来源区域短标识。
    virtual uint32_t get_short_zone_id(void) const = 0;
    /** Set the cached short zone id for this object */
    // 更新跨区域比较使用的区域标识。
    virtual void set_short_zone_id(uint32_t) = 0;
    /** Get the bucket containing this object */
    // 借用关联桶，未绑定时需先建立归属关系。
    virtual Bucket* get_bucket(void) const = 0;
    /** Set the bucket containing this object */
    // 绑定桶指针，调用方需保持桶句柄有效。
    virtual void set_bucket(Bucket* b) = 0;
    /** Get the sharding hash representation of this object */
    // 取得计算分片位置所用的散列输入。
    virtual std::string get_hash_source(void) = 0;
    /** Set the sharding hash representation of this object */
    // 自定义散列来源可使相关内部对象按同一键分片。
    virtual void set_hash_source(std::string s) = 0;
    /** Build an Object Identifier string for this object */
    // 生成后端定位对象使用的标识字符串。
    virtual std::string get_oid(void) const = 0;
    /** True if this object is stored in the extra data pool */
    // 查询是否按额外数据池的路径定位。
    virtual bool get_in_extra_data(void) = 0;
    /** True if this object exists in the store */
    // 从当前状态判断对象是否存在，使用前需确保状态有效。
    virtual bool exists(void) = 0;
    /** Set the in_extra_data field */
    // 选择是否使用额外数据池。
    virtual void set_in_extra_data(bool i) = 0;
    /** Helper to sanitize object size, offset, and end values */
    // 将后缀和开放范围转换为字节闭区间，非空对象起点越界返回 -ERANGE。
    int range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end);
    /** Set the cached size of this object */
    // 设置句柄中的对象字节数，记账长度另行维护。
    virtual void set_obj_size(uint64_t s) = 0;
    /** Set the cached name of this object */
    // 修改对象名时无需重建整个句柄。
    virtual void set_name(const std::string& n) = 0;
    /** Set the cached key of this object */
    // 用完整键一起指定名称、实例和命名空间。
    virtual void set_key(const rgw_obj_key& k) = 0;
    /** Get an rgw_obj representing this object */
    // 取出结合桶与键的对象描述，供底层操作定位。
    virtual rgw_obj get_obj(void) const = 0;

    /** Restore the previous swift version of this object */
    // Swift 删除当前版本时可尝试恢复旧副本，另看输出判断是否实际恢复。
    virtual int swift_versioning_restore(const ACLOwner& owner,
                                         const rgw_user& remote_user,
                                         bool& restored,
                                         const DoutPrefixProvider* dpp,
                                         optional_yield y) = 0;
    /** Copy the current version of a swift object to the configured destination bucket*/
    // Swift 覆盖前按版本策略复制旧对象。
    virtual int swift_versioning_copy(const ACLOwner& owner,
                                      const rgw_user& remote_user,
				      const DoutPrefixProvider* dpp,
				      optional_yield y) = 0;

    /** Get a new ReadOp for this object */
    // 创建绑定当前对象的读取操作，调用方填写条件后再准备。
    virtual std::unique_ptr<ReadOp> get_read_op() = 0;
    /** Get a new DeleteOp for this object */
    // 获取可分别设置版本条件和读取删除结果的操作句柄。
    virtual std::unique_ptr<DeleteOp> get_delete_op() = 0;

    /// Return stored torrent info or -ENOENT if there isn't any.
    // 获取对象关联的种子元信息并写入输出缓冲区。
    virtual int get_torrent_info(const DoutPrefixProvider* dpp,
                                 optional_yield y, bufferlist& bl) = 0;

    /** Get the version tracker for this object */
    // 后续条件操作可复用对象读取时取得的版本跟踪器。
    virtual RGWObjVersionTracker& get_version_tracker() = 0;

    /** Get the OMAP values matching the given set of keys */
    // 从指定对象的键值映射中批量提取选定键。
    virtual int omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
			      const std::set<std::string>& keys,
			      Attrs* vals) = 0;
    /** Get a single OMAP value matching the given key */
    // 写入单个映射项时可要求承载映射的对象预先存在。
    virtual int omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val,
				    bool must_exist, optional_yield y) = 0;
    /** Change the ownership of this object */
    // 变更当前对象的所有者，桶自身的归属另行处理。
    virtual int chown(const DoutPrefixProvider* dpp,
                      const rgw_owner& new_owner,
                      const std::string& new_owner_name,
                      optional_yield y) = 0;

    /** Check to see if the given object pointer is uninitialized */
    // 先检查指针，再判断对象键是否为空。
    static bool empty(const Object* o) { return (!o || o->empty()); }
    /** Check to see if the given object unique pointer is uninitialized */
    // 检查独占句柄是否已绑定有效对象键。
    static bool empty(const std::unique_ptr<Object>& o) { return (!o || o->empty()); }
    /** Get a unique copy of this object */
    // 复制句柄供独立操作，复制正文需调用对象复制接口。
    virtual std::unique_ptr<Object> clone() = 0;

    // 获取当前对象操作携带的追踪上下文。
    virtual jspan_context& get_trace() = 0;
    // 接收请求传下来的追踪上下文供后端继续使用。
    virtual void set_trace (jspan_context&& _trace_ctx) = 0;

    /* dang - This is temporary, until the API is completed */
    /** Get the key for this object */
    // 直接访问包含版本实例的对象键。
    virtual rgw_obj_key& get_key() = 0;
    /** Set the instance for this object */
    // 将操作固定到指定实例，避免按当前版本重新解析。
    virtual void set_instance(const std::string &i) = 0;
    /** Get the instance for this object */
    // 取出版本标识，写成功后可用于事件通知。
    virtual const std::string &get_instance() const = 0;
    /** Check to see if this object has an instance set */
    // 判断键中是否已经指定实例。
    virtual bool have_instance(void) = 0;
    /** Clear the instance on this object */
    // 取消先前的版本绑定，未启用版本控制的普通 PUT 据此写入空版本。
    virtual void clear_instance() = 0;
    /** Mark this as a cache request */
    // 标识来自缓存请求的对象操作。
    virtual void set_cache_request() = 0;

    /** Print the User to @a out */
    virtual void print(std::ostream& out) const = 0;

    friend inline std::ostream& operator<<(std::ostream& out, const Object& o) {
      o.print(out);
      return out;
    }
    friend inline std::ostream& operator<<(std::ostream& out, const Object* o) {
      if (!o)
	out << "<NULL>";
      else
	o->print(out);
      return out;
    }
    friend inline std::ostream& operator<<(std::ostream& out, const std::unique_ptr<Object>& p) {
      out << p.get();
      return out;
    }
};

/**
 * @brief Abstraction of a single part of a multipart upload
 */
// 上传中的一个已登记分段提供合并前核对所需的信息。
class MultipartPart {
public:
  MultipartPart() = default;
  virtual ~MultipartPart() = default;

  /** Get the part number of this part */
  // 返回客户端选择的分段编号。
  virtual uint32_t get_num() = 0;
  /** Get the size of this part */
  // 按字节取得本段长度，供合并时累计。
  virtual uint64_t get_size() = 0;
  /** Get the etag of this part */
  // 完成上传时用该标签核对客户端提交的段列表。
  virtual const std::string& get_etag() = 0;
  /** Get the modification time of this part */
  // 读取分段最后修改时间以区分上传记录。
  virtual ceph::real_time& get_mtime() = 0;
  /** Get computed (or default/empty) checksum */
  // 仅在该段记录了校验信息时才有值。
  virtual const std::optional<rgw::cksum::Cksum>& get_cksum() = 0;
};

/**
 * @brief Abstraction of a multipart upload
 *
 * This represents a multipart upload.  For large objects, it's inefficient to do a
 * single, long-lived upload of the object.  Instead, protocols such as S3 allow the
 * client to start a multipart upload, and then upload object in smaller parts in
 * parallel.  A MultipartUpload consists of a target bucket, a unique identifier, and a
 * set of upload parts.
 */
// 上传会话把同一上传标识下的各段组织成最终对象。
class MultipartUpload {
public:
  // 按段号保存已处理的前缀集合，清理重试产生的孤段时可据此区分。
  using prefix_map_t = boost::container::flat_map<uint32_t, boost::container::flat_set<std::string>>;

  //object lock
  // 上传初始化时可记录最终对象适用的保留策略。
  std::optional<RGWObjectRetention> obj_retention = std::nullopt;
  // 法律保留状态独立于有期限的保留策略。
  std::optional<RGWObjectLegalHold> obj_legal_hold = std::nullopt;

  // 默认没有指定校验算法，后续分段沿用会话选定的算法。
  rgw::cksum::Type cksum_type = rgw::cksum::Type::none;

  // only a few (currently CRC) checksums are not composite
  // 默认使用组合校验，具体算法可要求整对象校验。
  uint16_t cksum_flags{rgw::cksum::Cksum::FLAG_COMPOSITE};

  MultipartUpload() = default;
  virtual ~MultipartUpload() = default;

  /** Get the name of the object representing this upload in the backing store */
  // 返回保存上传会话信息的元数据名称。
  virtual const std::string& get_meta() const = 0;
  /** Get the name of the target object for this upload */
  // 获取合并后要使用的目标对象键名。
  virtual const std::string& get_key() const = 0;
  /** Get the unique ID of this upload */
  // 用上传标识区分同名对象的并行上传。
  virtual const std::string& get_upload_id() const = 0;
  /** Get the owner of this upload */
  // 取得本次上传记录的所有者。
  virtual const ACLOwner& get_owner() const = 0;
  /** Get the modification time of this upload */
  // 访问会话记录的修改时间。
  virtual ceph::real_time& get_mtime() = 0;

  /** Get all the cached parts that make up this upload */
  // 分段缓存按段号有序组织，每个条目由缓存独占。
  virtual std::map<uint32_t, std::unique_ptr<MultipartPart>>& get_parts() = 0;

  /** Get the trace context of this upload */
  // 关联上传会话与各次分段请求的追踪信息。
  virtual jspan_context& get_trace() = 0;

  /** Get the Object that represents this upload */
  // 返回承载上传状态的元数据对象，竞争完成权时在它上面加锁。
  virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() = 0;

  /** True if this store persists per-part GCM salts; gates AEAD UploadPart salt emission. */
  // 只有明确支持持久保存每段盐值的后端才启用相应加密路径。
  virtual bool supports_crypt_part_salts() const { return false; }

  /** Initialize this upload */
  // 创建会话时记录所有者、目标放置以及后续各段沿用的属性。
  virtual int init(const DoutPrefixProvider* dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs) = 0;
  /** List all the parts of this upload, filling the parts cache */
  // 读取一页分段填充缓存，无法假设有序时可显式选择无序处理。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int max_parts, int marker,
			 int* next_marker, bool* truncated, optional_yield y,
			 bool assume_unsorted = false) = 0;
  /** Abort this upload */
  // 中止会话并请求回收已上传分段，调用方负责与完成操作互斥。
  virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) = 0;
  /** Complete this upload, making it available as a normal object */
  // 按段号核对标签并汇总长度和压缩信息，满足目标写入条件后才能把各段合并成普通对象。
  virtual int complete(const DoutPrefixProvider* dpp,
		       optional_yield y, CephContext* cct,
		       std::map<int, std::string>& part_etags,
		       std::list<rgw_obj_index_key>& remove_objs,
		       uint64_t& accounted_size, bool& compressed,
		       RGWCompressionInfo& cs_info, off_t& ofs,
		       std::string& tag, ACLOwner& owner,
		       uint64_t olh_epoch,
		       rgw::sal::Object* target_obj,
           prefix_map_t& processed_prefixes,
           const char *if_match = nullptr,
           const char *if_nomatch = nullptr) = 0;
  /** Cleanup orphaned parts caused by racing condition involving part upload retry */
  // 元数据删除发生版本冲突时，根据合并时记录的前缀辨认并清理晚到的孤段，再重试删除。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                     CephContext *cct, optional_yield y,
                                     const rgw_obj& obj,
                                     std::list<rgw_obj_index_key>& remove_objs,
                                     prefix_map_t& processed_prefixes) = 0;

  /** Get placement and/or attribute info for this upload */
  // 读取上传时确定的放置规则，若会话即将销毁，调用方须先复制所需规则。
  virtual int get_info(const DoutPrefixProvider *dpp, optional_yield y, rgw_placement_rule** rule, rgw::sal::Attrs* attrs = nullptr) = 0;

  /** Get a Writer to write to a part of this upload */
  // 按上传会话和段号创建单段写入器，完成后仍需独立发起合并。
  virtual std::unique_ptr<Writer> get_writer(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  rgw::sal::Object* obj,
			  const ACLOwner& owner,
			  const rgw_placement_rule *ptail_placement_rule,
			  uint64_t part_num,
			  const std::string& part_num_str) = 0;

  /** Print the Upload to @a out */
  virtual void print(std::ostream& out) const = 0;

  friend inline std::ostream& operator<<(std::ostream& out, const MultipartUpload& u) {
    u.print(out);
    return out;
  }
  friend inline std::ostream& operator<<(std::ostream& out, const MultipartUpload* u) {
    if (!u)
      out << "<NULL>";
    else
      u->print(out);
    return out;
  }
  friend inline std::ostream& operator<<(std::ostream& out, const
				    std::unique_ptr<MultipartUpload>& p) {
    out << p.get();
    return out;
  }
};

/**
 * @brief Interface of a lock/serialization
 */
// 后端锁将竞争同一资源的操作串行化，保护粒度取决于创建句柄时选择的对象和锁名。
class Serializer {
public:
  Serializer() = default;
  virtual ~Serializer() = default;

  /** Try to take the lock for the given amount of time. */
  // 时长指定租约期限，返回负值时调用方不能进入需要持锁的阶段。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) = 0;
  /** Unlock the lock */
  // 主动释放租约，RADOS 分段实现先等续租协程停止以免和解锁竞争。
  virtual int unlock(const DoutPrefixProvider *dpp, optional_yield y)  = 0;

  /** Print the Serializer to @a out */
  virtual void print(std::ostream& out) const = 0;

  friend inline std::ostream& operator<<(std::ostream& out, const Serializer& s) {
    s.print(out);
    return out;
  }
  friend inline std::ostream& operator<<(std::ostream& out, const Serializer* s) {
    if (!s)
      out << "<NULL>";
    else
      s->print(out);
    return out;
  }
};

/** @brief Abstraction of a serializer for multipart uploads
 */
// 完成与中止共用上传元数据锁，仍需用版本检查识别并发写入的分段。
class MPSerializer : public Serializer {
public:
  MPSerializer() = default;
  virtual ~MPSerializer() = default;

  // 元数据对象成功删除时锁随之消失，清除本地记录可避免再次解锁。
  virtual void clear_locked() = 0;
  /** Check to see if locked */
  // 完成请求在响应前检查此标志，仍持锁的失败路径需要显式解锁。
  virtual bool is_locked() = 0;
};

/** @brief Abstraction of a serializer for Lifecycle
 */
// 生命周期处理器用分片锁串行领取桶任务，实际扫描桶前释放锁让其他工作者继续领取。
class LCSerializer : public Serializer {
public:
  LCSerializer() {}
  virtual ~LCSerializer() = default;
};

/** Head of a lifecycle run.  Used for tracking parallel lifecycle runs. */
// 生命周期分片的共享进度由多个工作者在持锁时推进。
struct LCHead {
  // 本轮开始的时间戳以秒计，初始为零。
  time_t start_date = 0;
  // 持久化下一次领取任务所需的遍历位置。
  std::string marker;
  // 记录分片轮转时间以限制重复扫描，零表示尚无轮转记录。
  time_t shard_rollover_date = 0;
};

/** Single entry in a lifecycle run.  Multiple entries can exist processing different
 * buckets. */
// 每项记录一个桶的领取和处理状态。
struct LCEntry {
  // 桶标识用于找到要应用生命周期策略的实例。
  std::string bucket;
  // 开始时间以秒计，工作者用它判断先前处理是否已过期。
  uint64_t start_time = 0;
  // 领取时写为处理中，扫描结束后重新取锁再更新结果。
  uint32_t status = 0;
};

/**
 * @brief Abstraction for lifecycle processing
 *
 * Lifecycle processing loops over the objects in a bucket, applying per-bucket policy
 * to each object.  Examples of policy can be deleting after a certain amount of time,
 * deleting extra versions, changing the storage class, and so on.
 */
// 这里保存分片进度和任务状态，具体规则由生命周期工作者执行。
class Lifecycle {
public:
  Lifecycle() = default;
  virtual ~Lifecycle() = default;

  /** Get an entry matching the given marker */
  // 按分片对象和标记精确读取任务，供核实已有处理状态。
  virtual int get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const std::string& marker,
                        LCEntry& entry) = 0;
  /** Get the entry following the given marker */
  // 从标记之后取下一项，供推进共享游标。
  virtual int get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const std::string& marker,
                             LCEntry& entry) = 0;
  /** Store a modified entry in then backing store */
  // 先写入领取状态和开始时间，失败时不继续发起本桶扫描。
  virtual int set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const LCEntry& entry) = 0;
  /** List all known entries */
  // 在一个分片内从标记处限量读取任务集合。
  virtual int list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                           const std::string& oid, const std::string& marker,
			   uint32_t max_entries,
			   std::vector<LCEntry>& entries) = 0;
  /** Remove an entry from the backing store */
  // 清除分片中不再需要的桶任务记录。
  virtual int rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCEntry& entry) = 0;
  /** Get a head */
  // 领取任务前读取共享进度，避免沿用上次释放锁前的位置。
  virtual int get_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, LCHead& head) = 0;
  /** Store a modified head to the backing store */
  // 把推进后的游标写回，让下一个持锁者从新位置继续。
  virtual int put_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCHead& head) = 0;

  /** Get a serializer for lifecycle */
  // 分片对象和锁名确定竞争范围，持有者标记用于区分不同工作者。
  virtual std::unique_ptr<LCSerializer> get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) = 0;
};

/** @brief Abstraction of a serializer for Restore
 */
// 恢复工作者按队列分片互斥，避免同时裁剪相同的待恢复记录。
class RestoreSerializer : public Serializer {
public:
  RestoreSerializer() {}
  virtual ~RestoreSerializer() = default;
};

/**
 * @brief Abstraction for restore processing
 *
 * The Restore class is designed to manage the restoration of objects
 * from cloud tier storage back into the Ceph cluster. This is particularly used
 * for objects stored in cold storage solutions like AWS Glacier or Tape-based systems,
 * where retrieval operations are asynchronous and can take a significant amount of time.
 */
// 云端恢复可能跨多轮完成，后端保存待检查的任务队列。
class Restore {

public:
  Restore() = default;
  virtual ~Restore() = default;
  // 根据分片数量和对象名初始化恢复队列，后续按下标访问。
  virtual int initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) = 0;  
  /** Add list of restore entries */
  // 批量登记恢复任务，仍在恢复的条目也可重新入队。
  virtual int add_entries(const DoutPrefixProvider* dpp, optional_yield y,
	       int index, const std::vector<rgw::restore::RestoreEntry>& restore_entries) = 0;
  /** List all known entries given a marker */
  // 以分片下标和游标取一页任务，截断时使用输出标记继续。
  virtual int list(const DoutPrefixProvider *dpp, optional_yield y,
	       	   int index,
	           const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) = 0;

  /** Trim restore entries upto the marker */
  // 工作方完成遍历后裁剪到指定标记，未完成恢复的记录另行补回。
  virtual int trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
		 	  int index, const std::string_view& marker) = 0;

  /** Get a serializer for restore processing */
  // 同一分片的遍历、裁剪和重新入队共用租约，工作者退出处理时释放。
  virtual std::unique_ptr<RestoreSerializer> get_serializer(
		  				const std::string& lock_name,
						const std::string& oid,
						const std::string& cookie) = 0;
};
  
/**
 * @brief Abstraction for a Notification event
 *
 * RGW can generate notifications for various events, such as object creation or
 * deletion.
 */
// 事件通知分为写入前预留和成功后发布两个阶段。
class Notification {
protected:
  public:
    Notification() {}

    virtual ~Notification() = default;

    /** Indicate the start of the event associated with this notification */
    // 在提交对象前为匹配的事件预留资源，标签可参与筛选。
    virtual int publish_reserve(const DoutPrefixProvider *dpp, RGWObjTags* obj_tags = nullptr) = 0;
    /** Indicate the successful completion of the event associated with this notification */
    // PUT 成功后携带实际版本和长度发布，通知失败时请求层不会回滚已提交的对象。
    virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
			       const ceph::real_time& mtime, const std::string& etag, const std::string& version) = 0;
};

/**
 * @brief Abstraction for an asynchronous writer
 *
 * Writing is done through a set of filters.  This allows chaining filters to do things
 * like compression and encryption on async writes.  This is the base abstraction for
 * those filters.
 */
// 写入器由请求持有，RADOS 无条件写遇到并发替换时可能返回成功并通过可选输出报告取消。
class Writer : public ObjectProcessor {
public:
  Writer() {}
  virtual ~Writer() = default;

  /** prepare to start processing object data */
  // RADOS 原子写先解析数据池和分块约束，失败就停止接收正文。
  virtual int prepare(optional_yield y) = 0;

  /**
   * Process a buffer. Called multiple times to write different buffers.
   * data.length() == 0 indicates the last call and may be used to flush
   * the data buffers.
   */
  // RADOS 可先保留首块并异步写尾部，空输入只刷新过滤链，目标端写入条件仍待检查。
  virtual int process(bufferlist&& data, uint64_t offset) = 0;

  // RADOS 原子写先等尾部完成，有索引时登记待处理操作，再写入带首块和清单的对象头。
  /** complete the operation and make its result visible to clients */
  // 头写成功后异步提交索引更新，回调遇到重分片忙时交给后台重试，列桶可核实待处理条目。
  // RADOS 头写超时可能最终成功，此时保留尾部和待核实的索引记录，不能按已取消清理。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) = 0;
};


/**
 * @brief Abstraction of a placement tier
 *
 * This abstraction allows access to information about placement tiers,
 * including storage class.
 */
// 放置层策略决定迁移后的本地保留方式及后续读取能否触发恢复。
class PlacementTier {
public:
  virtual ~PlacementTier() = default;

  /** Get the type of this tier */
  // 按层类型识别具体迁移目标。
  virtual const std::string& get_tier_type() = 0;
  /** Is the type of this tier cloud-s3/cloud-s3-glacier */
  // 判断是否适用云端 S3 或归档层路径。
  virtual bool is_tier_type_s3() = 0;
  /** Get the storage class of this tier */
  // 返回与该层对应的存储类别。
  virtual const std::string& get_storage_class() = 0;
  /** Should we retain the head object when transitioning */
  // 迁移后是否保留本地对象头由此策略决定。
  virtual bool retain_head_object() = 0;
  /** Should we retain versioned objects without creating a delete marker */
  // 版本化对象可按策略保留当前版本，避免额外生成删除标记。
  virtual bool retain_current_version() = 0;
  /** Is read_through allowed */
  // 决定读取时能否按需从云端取回数据。
  virtual bool allow_read_through() = 0;
  /** Get read_through restore_days */
  // 按需恢复的本地保留期限以天计。
  virtual uint64_t get_read_through_restore_days() = 0;
  /** Get the placement rule associated with this tier */
};

/**
 * @brief Abstraction of a zone group
 *
 * This class allows access to information about a zonegroup.  It may be the
 * group containing the current zone, or another group.
 */
// 区域组提供成员区域、请求域名和放置目标的查询视图。
class ZoneGroup {
public:
  virtual ~ZoneGroup() = default;
  /** Get the ID of this zonegroup */
  // 取得拓扑引用所用的稳定组标识。
  virtual const std::string& get_id() const = 0;
  /** Get the name of this zonegroup */
  // 返回配置中使用的区域组名称。
  virtual const std::string& get_name() const = 0;
  /** Determine if two zonegroups are the same */
  // 由后端判定给定区域组与当前组的关系。
  virtual int equals(const std::string& other_zonegroup) const = 0;
  /** Check if a placement target (by name) exists in this zonegroup */
  // 校验请求指定的放置目标是否属于本组。
  virtual bool placement_target_exists(std::string& target) const = 0;
  /** Check if this is the master zonegroup */
  // 判断本组是否承担主区域组职责。
  virtual bool is_master_zonegroup() const = 0;
  /** Get the API name of this zonegroup */
  // 取对外接口使用的区域组名称。
  virtual const std::string& get_api_name() const = 0;
  /** Get the list of placement target names for this zone */
  // 将可选放置目标名收集到集合中。
  virtual void get_placement_target_names(std::set<std::string>& names) const = 0;
  /** Get the name of the default placement target for this zone */
  // 未显式指定目标时可查询组内默认放置名。
  virtual const std::string& get_default_placement_name() const = 0;
  /** Get the list of hostnames from this zone */
  // 获取本组用于请求路由的主机名集合。
  virtual int get_hostnames(std::list<std::string>& names) const = 0;
  /** Get the list of hostnames that host s3 websites from this zone */
  // 单独返回用于 S3 静态网站访问的域名。
  virtual int get_s3website_hostnames(std::list<std::string>& names) const = 0;
  /** Get the number of zones in this zonegroup */
  // 查询组内区域数量，无需构造所有区域对象。
  virtual int get_zone_count() const = 0;
  /** Get the placement tier associated with the rule */
  // 按放置规则解析分层策略，成功后由调用方接管返回句柄。
  virtual int get_placement_tier(const rgw_placement_rule& rule, std::unique_ptr<PlacementTier>* tier) = 0;
  /** Get a zone by ID */
  // 已知区域标识时在当前组内定位成员。
  virtual int get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone) = 0;
  /** Get a zone by Name */
  // 只有配置名称时可按名解析区域。
  virtual int get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone) = 0;
  /** List zones in zone group by ID */
  // 列出本组成员标识以便逐个读取详情。
  virtual int list_zones(std::list<std::string>& zone_ids) = 0;
  /** Clone a copy of this zonegroup. */
  // 复制区域组视图供另一调用方持有。
  virtual std::unique_ptr<ZoneGroup> clone() = 0;
};

/**
 * @brief Abstraction of a Zone
 *
 * This abstraction allows access to information about zones.  This can be the zone
 * containing the RGW, or another zone.
 */
// 区域视图供请求判断能否本地写入，并提供同步所需的拓扑信息。
class Zone {
  public:
    virtual ~Zone() = default;

    /** Clone a copy of this zone. */
    // 获取可独立持有的区域句柄。
    virtual std::unique_ptr<Zone> clone() = 0;
    /** Get info about the zonegroup containing this zone */
    // 通过所属组查询此区域可用的放置目标。
    virtual ZoneGroup& get_zonegroup() = 0;
    /** Get the ID of this zone */
    // 取得同步路径使用的区域标识。
    virtual const std::string& get_id() = 0;
    /** Get the name of this zone */
    // 返回区域配置名称，区别于所属区域组名。
    virtual const std::string& get_name() const = 0;
    /** True if this zone is writable */
    // 写入前可据此判断该区域是否接收写请求。
    virtual bool is_writeable() = 0;
    /** Get the URL for the endpoint for redirecting to this zone */
    // 返回值指示是否取得可用的重定向地址。
    virtual bool get_redirect_endpoint(std::string* endpoint) = 0;
    /** Get the current period ID for this zone */
    // 读取区域当前采用的配置周期标识。
    virtual const std::string& get_current_period_id() = 0;
    /** Get thes system access key for this zone */
    // 借用区域间系统请求所用的访问密钥。
    virtual const RGWAccessKey& get_system_key() = 0;
    /** Get the name of the realm containing this zone */
    // 取得所属域的配置名称。
    virtual const std::string& get_realm_name() = 0;
    /** Get the ID of the realm containing this zone */
    // 以域标识关联周期和默认区域设置。
    virtual const std::string& get_realm_id() = 0;
    /** Get the tier type for the zone */
    // 借用区域层类型的字符串视图，使用期间需保持其来源有效。
    virtual const std::string_view get_tier_type() = 0;
    /** Get a handler for zone sync policy. */
    // 获取共享的区域同步策略处理器，供进一步解析桶策略。
    virtual RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() = 0;
};

/**
 * @brief Abstraction of a manager for Lua scripts and packages
 *
 * RGW can load and process Lua scripts.  This will handle loading/storing scripts; adding, deleting, and listing packages
 */
// 脚本管理接口将请求使用的脚本内容与包配置交给存储实现维护。
class LuaManager {
public:
  virtual ~LuaManager() = default;

  /** Get a script named with the given key from the backing store */
  // 按键读取脚本文本，输出由调用方保存。
  virtual int get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script) = 0;
  /** Get a copy of the lua bytecode if it exists, else the script named with the given key from the backing store */
  // 优先取得已有字节码，否则读取源码，调用方还需检查返回状态。
  virtual std::tuple<rgw::lua::LuaCodeType, int> get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) = 0;
  /** Put a script named with the given key to the backing store */
  // 将脚本内容写入指定键供后续请求加载。
  virtual int put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script) = 0;
  /** Delete a script named with the given key from the backing store */
  // 删除该键对应的脚本，其他脚本独立管理。
  virtual int del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) = 0;
  /** Add a lua package */
  // 在包配置中加入指定依赖。
  virtual int add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) = 0;
  /** Remove a lua package */
  // 以包名从受管理的依赖中移除一项。
  virtual int remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) = 0;
  /** List lua packages */
  // 读取当前包集合供脚本环境使用。
  virtual int list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages) = 0;
  /** Reload lua packages */
  // 请求重新加载包配置，使依赖变更进入执行环境。
  virtual int reload_packages(const DoutPrefixProvider* dpp, optional_yield y) = 0;
  /** Get the path to the loarocks install location **/
  // 读取管理器当前使用的 LuaRocks 路径。
  virtual const std::string& luarocks_path() const = 0;
  /** Set the path to the loarocks install location **/
  // 更新后续包操作使用的路径。
  virtual void set_luarocks_path(const std::string& path) = 0;

  // 关联后台脚本执行器，接口接收已有实例的指针。
  virtual void set_lua_background(rgw::lua::Background* background) = 0;
};

// VectorBucket aliases Bucket (rgw_sal_fwd.h). Use Driver::load_vector_bucket()
// to resolve its entrypoint before using the common object interface.

/** @} namespace rgw::sal in group RGWSAL */
} } // namespace rgw::sal

/**
 * @brief A manager for Drivers
 *
 * This will manage the singleton instances of the various drivers.  Drivers come in two
 * varieties: Full and Raw.  A full driver is suitable for use in a radosgw daemon.  It
 * has full access to the cluster, if any.  A raw driver is a stripped down driver, used
 * for admin commands.
 */
// 驱动管理器在网关启动阶段装配存储入口，每次 PUT 复用已选好的驱动。
class DriverManager {
public:
  // 配置分别指定实际存储和可选包装层。
  struct Config {
    /** Name of store to create */
    // 未命中受支持的后端时字符串可为空。
    std::string store_name;
    /** Name of filter to create or "none" */
    // 常规路径用 none 表示直接访问后端，独立模式可保留空串。
    std::string filter_name;
  };

  DriverManager() {}
  /** Get a full driver by service name */
  // 完整启动路径接收已加载的站点配置和各类后台工作开关。
  static rgw::sal::Driver* get_storage(const DoutPrefixProvider* dpp,
				      CephContext* cct,
				      const Config& cfg,
				      boost::asio::io_context& io_context,
				      const rgw::SiteConfig& site_config,
				      bool use_gc_thread,
				      bool use_lc_thread,
				      bool use_restore_thread,
				      bool quota_threads,
				      bool run_sync_thread,
				      bool run_reshard_thread,
				      bool run_notification_thread,
				      bool run_bucket_logging_thread,
				      bool background_tasks,
				      optional_yield y,
              rgw::sal::ConfigStore* cfgstore,
				      bool use_cache = true,
				      bool use_gc = true,
                                      bool admin = false) {
    // 将事件循环和站点配置交给后端，并分别传递工作线程与功能开关。
    rgw::sal::Driver* driver = init_storage_provider(dpp, cct, cfg, io_context,
						   site_config,
						   use_gc_thread,
						   use_lc_thread,
						   use_restore_thread,
						   quota_threads,
						   run_sync_thread,
						   run_reshard_thread,
               run_notification_thread,
				                   run_bucket_logging_thread,
						   // 使用垃圾回收功能和运行回收线程是两个独立选择。
						   use_cache, use_gc,
						   background_tasks, y, cfgstore, admin);
    // 保留初始化失败的空结果，网关启动方据此返回输入输出错误。
    return driver;
  }
  /** Get a stripped down driver by service name */
  // 管理命令可选择只需基础存储服务的原始路径。
  static rgw::sal::Driver* get_raw_storage(const DoutPrefixProvider* dpp,
					  CephContext* cct, const Config& cfg,
					  boost::asio::io_context& io_context,
					  const rgw::SiteConfig& site_config,
            rgw::sal::ConfigStore* cfgstore) {
    // 仍需传递站点上下文，但不接收完整网关的后台线程配置。
    rgw::sal::Driver* driver = init_raw_storage_provider(dpp, cct, cfg,
							 io_context,
							 site_config,
               cfgstore);
    // 原样转交初始化结果，失败时没有可用驱动。
    return driver;
  }
  /** Initialize a new full Driver */
  // 先构造并初始化后端，再按配置包装过滤器，成功时返回最外层指针。
  static rgw::sal::Driver* init_storage_provider(const DoutPrefixProvider* dpp,
						CephContext* cct,
						const Config& cfg,
						boost::asio::io_context& io_context,
						const rgw::SiteConfig& site_config,
						bool use_gc_thread,
						bool use_lc_thread,
						bool use_restore_thread,
						bool quota_threads,
						bool run_sync_thread,
						bool run_reshard_thread,
                                                bool run_notification_thread,
                                                bool run_bucket_logging_thread,
						bool use_metadata_cache,
						bool use_gc, bool background_tasks,
						optional_yield y, rgw::sal::ConfigStore* cfgstore, bool admin);
  /** Initialize a new raw Driver */
  // 创建精简驱动，RADOS 路径不启动完整服务的后台任务。
  static rgw::sal::Driver* init_raw_storage_provider(const DoutPrefixProvider* dpp,
						    CephContext* cct,
						    const Config& cfg,
						    boost::asio::io_context& io_context,
						    const rgw::SiteConfig& site_config,
                rgw::sal::ConfigStore* cfgstore);
  /** Close a Driver when it's no longer needed */
  // 允许传空，非空时先完成驱动收尾再释放实例。
  static void close_storage(rgw::sal::Driver* driver);

  /** Get the config for Drivers */
  // 管理模式会影响缓存后端的选择，配置解析本身不创建连接。
  static Config get_config(bool admin, CephContext* cct);

  /** Create a ConfigStore */
  // 网关先打开此配置源并加载站点，再把站点和配置源传入数据驱动。
  static auto create_config_store(const DoutPrefixProvider* dpp,
                                  std::string_view type)
      -> std::unique_ptr<rgw::sal::ConfigStore>;

};

// RADOS 工厂借用事件循环建立异步客户端，调用方需检查可选结果。
#ifdef WITH_RADOSGW_RADOS
std::optional<neorados::RADOS>
make_neorados(
    CephContext* cct,
    boost::asio::io_context& io_context,
    std::optional<std::string> objecter_admin_socket_name = std::nullopt);
#endif

/** @} */
