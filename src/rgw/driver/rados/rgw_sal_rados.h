// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "include/neorados/RADOS.hpp"

#include <boost/asio/io_context.hpp>

#include "rgw_sal_store.h"
#include "rgw_rados.h"
#include "rgw_notify.h"
#include "rgw_role.h"
#include "rgw_multi.h"
#include "rgw_putobj_processor.h"
#include "services/svc_tier_rados.h"
#include "cls/lock/cls_lock_client.h"

namespace rgw { namespace sal {

// 前置声明上传会话，后面的分段记录将授予它访问内部资料的权限。
class RadosMultipartUpload;

// 旧版按租户聚合主题，用此前缀定位整份主题配置。
extern const std::string pubsub_oid_prefix; // v1 topic metadata prefix
// 桶级通知配置另用中缀区分桶与租户主题对象。
extern const std::string pubsub_bucket_oid_infix;  // v1 notification in-fix

// 将放置目标下某个存储类的分层策略交给迁移和回读路径。
class RadosPlacementTier: public StorePlacementTier {
  // 借用创建此视图的驱动，分层配置本身按值保存。
  RadosStore* store;
  // 复制区域组中的策略，返回的字符串引用随这份副本存活。
  RGWZoneGroupPlacementTier tier;
public:
  // 从已经匹配的分层条目构造，不再按规则查找。
  RadosPlacementTier(RadosStore* _store, const RGWZoneGroupPlacementTier& _tier) : store(_store), tier(_tier) {}
  // 配置随实例销毁，驱动仍由外部管理。
  virtual ~RadosPlacementTier() = default;

  // 返回配置的层类型，供调用方选择迁移实现。
  virtual const std::string& get_tier_type() { return tier.tier_type; }
  // 由配置类型判断该层能否走 S3 分层路径。
  virtual bool is_tier_type_s3() { return (tier.is_tier_type_s3()); }
  // 标识这条策略对应的存储类。
  virtual const std::string& get_storage_class() { return tier.storage_class; }
  // 迁往云端后是否仍在本地保留对象头。
  virtual bool retain_head_object() { return tier.retain_head_object; }
  // 给版本化对象的迁移逻辑提供当前版本保留策略。
  virtual bool retain_current_version() { return tier.retain_current_version; }
  // 指示读取云端对象时能否触发回源恢复。
  virtual bool allow_read_through() { return tier.allow_read_through; }
  // 回源恢复的本地副本按天计保留期。
  virtual uint64_t get_read_through_restore_days() { return tier.read_through_restore_days; }
  // 返回可修改的策略副本，修改不会写回区域组。
  RGWZoneGroupPlacementTier& get_rt() { return tier; }
};

// 区域组保存配置快照，查询具体区域时还会访问驱动的区域服务。
class RadosZoneGroup : public StoreZoneGroup {
  // 区域查找和克隆沿用同一驱动。
  RadosStore* store;
  // 放置目标、成员和域名均从这份只读副本枚举。
  const RGWZoneGroup group;
  // 预留的空串成员，下面的名称访问器直接引用组配置。
  std::string empty;
public:
  // 复制传入的区域组，调用方无需保留原配置对象。
  RadosZoneGroup(RadosStore* _store, const RGWZoneGroup& _group) : store(_store), group(_group) {}
  // 销毁快照时指向其成员的引用一并失效。
  virtual ~RadosZoneGroup() = default;

  // 返回用于关联区域组配置的标识。
  virtual const std::string& get_id() const override { return group.get_id(); };
  // 读取管理名称，协议使用的名称另有入口。
  virtual const std::string& get_name() const override { return group.get_name(); };
  // 沿用底层区域组的匹配规则，直接传回比较结果。
  virtual int equals(const std::string& other_zonegroup) const override {
    return group.equals(other_zonegroup);
  };
  // 只检查目标名是否在表中，存储类还需单独匹配。
  virtual bool placement_target_exists(std::string& target) const override;
  // 从当前快照判断该组是否承担主区域组职责。
  virtual bool is_master_zonegroup() const override {
    return group.is_master_zonegroup();
  };
  // 返回对外 API 使用的区域组名。
  virtual const std::string& get_api_name() const override { return group.api_name; };
  // 把各放置目标的名称加入调用方集合，保留已有项。
  virtual void get_placement_target_names(std::set<std::string>& names) const override;
  // 未指定放置目标时可取默认规则的名称部分。
  virtual const std::string& get_default_placement_name() const override {
    return group.default_placement.name; };
  // 用普通请求的主机名列表覆盖输出。
  virtual int get_hostnames(std::list<std::string>& names) const override {
    names = group.hostnames;
    return 0;
  };
  // 网站访问单独使用网站端点列表，避免混入普通域名。
  virtual int get_s3website_hostnames(std::list<std::string>& names) const override {
    names = group.hostnames_s3website;
    return 0;
  };
  // 按快照成员计数，无需逐个查询区域服务。
  virtual int get_zone_count() const override {
    return group.zones.size();
  }
  // 先查规则名再查存储类，任一级缺失都返回 -ENOENT。
  virtual int get_placement_tier(const rgw_placement_rule& rule, std::unique_ptr<PlacementTier>* tier);
  // 区域服务找到标识后，返回携带本组副本的区域视图。
  virtual int get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone) override;
  // 先把名称解析为标识，解析失败时不构造区域。
  virtual int get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone) override;
  // 将快照中的成员标识追加到输出列表。
  virtual int list_zones(std::list<std::string>& zone_ids) override;
  // 复制组配置并共享驱动，使新视图可独立释放。
  virtual std::unique_ptr<ZoneGroup> clone() override {
    return std::make_unique<RadosZoneGroup>(store, group);
  }
  // 向 RADOS 专用调用方借出只读配置。
  const RGWZoneGroup& get_group() const { return group; }
};

// 本地区域动态查询服务，显式指定的区域则保存成员配置。
class RadosZone : public StoreZone {
  protected:
    // 通过驱动访问本地站点和同步策略。
    RadosStore* store;
    // 每个区域独占自己的区域组视图。
    std::unique_ptr<ZoneGroup> group;
    // 显式查询成员时保存其名称、只读标志和层类型。
    RGWZone rgw_zone;
    // 只有省略成员配置的构造路径才切换到本地服务。
    bool local_zone{false};
  public:
    // 接管区域组并将当前实例绑定到本地区域。
    RadosZone(RadosStore* _store, std::unique_ptr<ZoneGroup> _zg) : store(_store), group(std::move(_zg)), local_zone(true) {}
    // 复制指定成员，即使标识恰好是本地也沿用快照路径。
    RadosZone(RadosStore* _store, std::unique_ptr<ZoneGroup> _zg, RGWZone& z) : store(_store), group(std::move(_zg)), rgw_zone(z) {}
    // 区域销毁时一并释放所持的组视图。
    ~RadosZone() = default;

    // 克隆时保留本地查询与显式成员两种取值方式。
    virtual std::unique_ptr<Zone> clone() override;
    // 借出已接管的区域组，调用方不得释放它。
    virtual ZoneGroup& get_zonegroup() override { return *(group.get()); }
    // 从本地服务或成员快照取得同步路由所用标识。
    virtual const std::string& get_id() override;
    // 依区域来源返回服务名称或快照名称。
    virtual const std::string& get_name() const override;
    // 本地由服务判定，显式成员则取只读标志的反值。
    virtual bool is_writeable() override;
    // 非本地分支只重赋形参指针，返回真也不能据此认定输出字符串已更新。
    virtual bool get_redirect_endpoint(std::string* endpoint) override;
    // 当前配置周期始终取自驱动所在站点。
    virtual const std::string& get_current_period_id() override;
    // 借出本地区域参数中的系统访问密钥。
    virtual const RGWAccessKey& get_system_key() override;
    // 返回本地服务所关联的域名称。
    virtual const std::string& get_realm_name() override;
    // 使用本地服务的域标识定位多站点配置。
    virtual const std::string& get_realm_id() override;
    // 类型视图引用本地服务或成员副本中的字符串。
    virtual const std::string_view get_tier_type() override;
    // 用当前区域标识向服务取得桶同步策略处理器。
    virtual RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override;
};

// 将 SAL 的用户、桶和对象操作接到 RGWRados 及其服务集合。
class RadosStore : public StoreDriver {
  private:
    // 保存异步客户端句柄，写入和续租可使用其事件循环。
    neorados::RADOS neorados;
    // 后续由 setRados 接入，析构时由本驱动释放。
    RGWRados* rados;
    // 用户查询所借用的控制器由初始化路径注入。
    RGWUserCtl* user_ctl;
    // 初始化后持有本地区域，get_zone 仅借出指针。
    std::unique_ptr<RadosZone> zone;
    // 按租户生成旧版主题集合的系统对象名。
    std::string topics_oid(const std::string& tenant) const;

  public:
    // 先接收异步客户端，传统后端允许稍后绑定。
    RadosStore(neorados::RADOS neorados)
      : neorados(neorados), rados(nullptr) {
      // 客户端无效时立即触发断言，无法继续提供异步执行环境。
      ceph_assert(neorados);
    }
    // 释放所接管的后端，服务停机由独立入口负责。
    ~RadosStore() {
      delete rados;
    }

    // 从区域服务复制区域组并建立本地视图，调用前需接好后端。
    virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp) override;
    // 返回供 SAL 识别驱动的固定名称。
    virtual const std::string get_name() const override {
      return "rados";
    }
    // 读取底层集群的 FSID，供上层区分存储集群。
    virtual std::string get_cluster_id(const DoutPrefixProvider* dpp,  optional_yield y) override;
    // 只按用户标识构造句柄，需要完整资料时再加载。
    virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
    // 由访问密钥索引取用户信息、属性和版本。
    virtual int get_user_by_access_key(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user) override;
    // 通过邮箱索引解析用户，账户归属查询另有入口。
    virtual int get_user_by_email(const DoutPrefixProvider* dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user) override;
    // 按 Swift 子用户标识定位所属用户。
    virtual int get_user_by_swift(const DoutPrefixProvider* dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user) override;

    // 由账户标识读出资料、属性及后续条件写所需的版本。
    int load_account_by_id(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view id,
                           RGWAccountInfo& info,
                           Attrs& attrs,
                           RGWObjVersionTracker& objv) override;
    // 账户名称在租户内解析，读取结果仍携带对象版本。
    int load_account_by_name(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view tenant,
                             std::string_view name,
                             RGWAccountInfo& info,
                             Attrs& attrs,
                             RGWObjVersionTracker& objv) override;
    // 从邮箱反查账户并加载其元数据。
    int load_account_by_email(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view email,
                              RGWAccountInfo& info,
                              Attrs& attrs,
                              RGWObjVersionTracker& objv) override;
    // 独占写用于防止覆盖，更新时可传旧资料维护名称和邮箱索引。
    int store_account(const DoutPrefixProvider* dpp,
                      optional_yield y, bool exclusive,
                      const RGWAccountInfo& info,
                      const RGWAccountInfo* old_info,
                      const Attrs& attrs,
                      RGWObjVersionTracker& objv) override;
    // 携带已读版本删除账户，避免无条件覆盖并发变更。
    int delete_account(const DoutPrefixProvider* dpp,
                       optional_yield y,
                       const RGWAccountInfo& info,
                       RGWObjVersionTracker& objv) override;

    // 从所有者的桶目录读取汇总用量及同步、更新时间。
    int load_stats(const DoutPrefixProvider* dpp,
                   optional_yield y,
                   const rgw_owner& owner,
                   RGWStorageStats& stats,
                   ceph::real_time& last_synced,
                   ceph::real_time& last_updated) override;
    // 移交回调引用给异步统计读取，提交返回值不包含统计结果。
    int load_stats_async(const DoutPrefixProvider* dpp,
                         const rgw_owner& owner,
                         boost::intrusive_ptr<ReadStatsCB> cb) override;
    // 清零所有者目录上的汇总统计，供重新累计使用。
    int reset_stats(const DoutPrefixProvider *dpp,
                    optional_yield y,
                    const rgw_owner& owner) override;
    // 记录本轮统计刷新完成，区别于单桶用量更新。
    int complete_flush_stats(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             const rgw_owner& owner) override;

    // 邮箱索引可指向用户或账户，按标识解析所有者类型。
    int load_owner_by_email(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view email,
                            rgw_owner& owner) override;

    // 读取账户角色目录的资源计数。
    int count_account_roles(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view account_id,
                            uint32_t& count) override;
    // 在账户内按角色路径前缀筛选，从游标继续取有限条目。
    int list_account_roles(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view account_id,
                           std::string_view path_prefix,
                           std::string_view marker,
                           uint32_t max_items,
                           RoleList& listing) override;

    // 结合账户、租户和用户名解析账户内用户。
    int load_account_user_by_name(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  std::string_view account_id,
                                  std::string_view tenant,
                                  std::string_view username,
                                  std::unique_ptr<User>* user) override;
    // 从账户用户目录取得人数，供资源限额判断。
    int count_account_users(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view account_id,
                            uint32_t& count) override;
    // 按路径和游标分页加载账户下的用户。
    int list_account_users(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view account_id,
                           std::string_view tenant,
                           std::string_view path_prefix,
                           std::string_view marker,
                           uint32_t max_items,
                           UserList& listing) override;

    // 读取组本体及其属性和并发更新所需的版本。
    int load_group_by_id(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view id,
                         RGWGroupInfo& info, Attrs& attrs,
                         RGWObjVersionTracker& objv) override;
    // 组名以账户为作用域，避免跨账户同名冲突。
    int load_group_by_name(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view account_id,
                           std::string_view name,
                           RGWGroupInfo& info, Attrs& attrs,
                           RGWObjVersionTracker& objv) override;
    // 写组资料时携带旧记录以维护改名前后的索引。
    int store_group(const DoutPrefixProvider* dpp, optional_yield y,
                    const RGWGroupInfo& info, const Attrs& attrs,
                    RGWObjVersionTracker& objv, bool exclusive,
                    const RGWGroupInfo* old_info) override;
    // 用组信息和版本定位待删除的记录。
    int remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                     const RGWGroupInfo& info,
                     RGWObjVersionTracker& objv) override;
    // 从组成员目录分页解析用户，租户用于定位用户资料。
    int list_group_users(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view tenant,
                         std::string_view id,
                         std::string_view marker,
                         uint32_t max_items,
                         UserList& listing) override;
    // 读取账户下的组数，避免枚举全部成员。
    int count_account_groups(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view account_id,
                             uint32_t& count) override;
    // 按路径前缀和起始游标分批列出账户内的组。
    int list_account_groups(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view account_id,
                            std::string_view path_prefix,
                            std::string_view marker,
                            uint32_t max_items,
                            GroupList& listing) override;

    // 此入口只绑定对象键，创建写入器前还需具备桶信息。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
    // 复用已加载的桶资料构造句柄，省去再次读取。
    std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i) override;
    // 按桶标识加载元数据，调用方需先检查返回码再使用桶。
    int load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                    std::unique_ptr<Bucket>* bucket, optional_yield y) override;
    // 在所有者目录中按起止游标分页，可选择是否补读桶统计。
    int list_buckets(const DoutPrefixProvider* dpp,
		     const rgw_owner& owner, const std::string& tenant,
		     const std::string& marker, const std::string& end_marker,
		     uint64_t max, bool need_stats, BucketList& buckets,
		     optional_yield y) override;
    // 判断本站是否负责主元数据写入。
    virtual bool is_meta_master() override;
    // 返回驱动持有的本地区域，初始化前可能为空。
    virtual Zone* get_zone() { return zone.get(); }
    // 将区域信息纳入编号以区分不同区域的操作。
    virtual std::string zone_unique_id(uint64_t unique_num) override;
    // 按请求事务标识格式组合区域信息和序号。
    virtual std::string zone_unique_trans_id(const uint64_t unique_num) override;
    // 根据组标识装载独立的区域组视图。
    virtual int get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zonegroup) override;
    // 枚举区域服务所知的区域标识。
    virtual int list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids) override;
    virtual int cluster_stat(RGWClusterStat& stats) override;
    // 为生命周期调度创建分片进度存储接口。
    virtual std::unique_ptr<Lifecycle> get_lifecycle(void) override;
    // 创建云端恢复任务的队列接口。
    virtual std::unique_ptr<Restore> get_restore(void) override;
    // 驱动对象到期处理，区别于单次读取时判断到期。
    virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) override;
    // 从请求状态和单一事件创建通知预留对象，可覆盖事件中的对象名。
    virtual std::unique_ptr<Notification> get_notification(rgw::sal::Object* obj, rgw::sal::Object* src_obj, req_state* s, rgw::notify::EventType event_type, optional_yield y, const std::string* object_name=nullptr) override;
    // 无请求状态时显式提供桶、用户和请求标识，支持多个事件类型。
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
    // 一次读取租户的旧版主题集合，可同时跟踪版本。
    int read_topics(const std::string& tenant, rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) override;
    // 仅探测旧版主题对象是否存在，供选择元数据格式。
    int stat_topics_v1(const std::string& tenant, optional_yield y, const DoutPrefixProvider *dpp) override;
    // 按版本写回整个旧版集合，避免并发更新互相覆盖。
    int write_topics(const std::string& tenant, const rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
	optional_yield y, const DoutPrefixProvider *dpp) override;
    // 删除该租户的旧版集合对象。
    int remove_topics(const std::string& tenant, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) override;
    // 新版以租户和主题名定位单独的主题记录。
    int read_topic_v2(const std::string& topic_name,
                      const std::string& tenant,
                      rgw_pubsub_topic& topic,
                      RGWObjVersionTracker* objv_tracker,
                      optional_yield y,
                      const DoutPrefixProvider* dpp) override;
    // 写单个主题，独占模式下不允许替换已有记录。
    int write_topic_v2(const rgw_pubsub_topic& topic, bool exclusive,
                       RGWObjVersionTracker& objv_tracker,
                       optional_yield y,
                       const DoutPrefixProvider* dpp) override;
    // 按主题名及已读版本移除新版记录。
    int remove_topic_v2(const std::string& topic_name,
                        const std::string& tenant,
                        RGWObjVersionTracker& objv_tracker,
                        optional_yield y,
                        const DoutPrefixProvider* dpp) override;
    // 从账户主题目录分页取回主题。
    int list_account_topics(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view account_id,
                            std::string_view marker,
                            uint32_t max_items,
                            TopicList& listing) override;
    // 为持久化通知增加队列，供异步投递消费。
    int add_persistent_topic(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             const std::string& topic_queue) override;
    // 注销指定的持久化主题队列。
    int remove_persistent_topic(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                const std::string& topic_queue) override;
    // 按布尔值在主题反向映射中加入或移除桶键。
    int update_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                    const std::string& bucket_key,
                                    bool add_mapping,
                                    optional_yield y,
                                    const DoutPrefixProvider* dpp) override;
    // 遍历桶已配置的主题，清除指回该桶的关联。
    int remove_bucket_mapping_from_topics(
        const rgw_pubsub_bucket_topics& bucket_topics,
        const std::string& bucket_key,
        optional_yield y,
        const DoutPrefixProvider* dpp) override;
    // 从主题反查所有关联桶键。
    int get_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                 std::set<std::string>& bucket_keys,
                                 optional_yield y,
                                 const DoutPrefixProvider* dpp) override;
    // 借用后端运行中的生命周期管理器。
    virtual RGWLC* get_rgwlc(void) override { return rados->get_lc(); }
    // 取得负责执行恢复任务的管理器。
    virtual rgw::restore::Restore* get_rgwrestore(void) override { return rados->get_restore(); }
    // 复用后端维护的协程管理器注册表。
    virtual RGWCoroutinesManagerRegistry* get_cr_registry() override { return rados->get_cr_registry(); }

    // 按用户和桶批量提交请求用量记录。
    virtual int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y) override;
    virtual int log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl) override;
    virtual int register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type,
				const std::map<std::string, std::string>& meta) override;
    // 读取站点默认配额，供请求合并更具体的限制。
    virtual void get_quota(RGWQuota& quota) override;
    // 分别取得桶、用户、账户及匿名请求的默认限流参数。
    virtual void get_ratelimit(RGWRateLimitInfo& bucket_ratelimit, RGWRateLimitInfo& user_ratelimit, RGWRateLimitInfo& account_ratelimit, RGWRateLimitInfo& anon_ratelimit) override;
    // 按开关批量启用或暂停给定桶。
    virtual int set_buckets_enabled(const DoutPrefixProvider* dpp, std::vector<rgw_bucket>& buckets, bool enabled, optional_yield y) override;
    // 由可选区域和桶限定同步策略查找范围。
    virtual int get_sync_policy_handler(const DoutPrefixProvider* dpp,
					std::optional<rgw_zone_id> zone,
					std::optional<rgw_bucket> bucket,
					RGWBucketSyncPolicyHandlerRef* phandler,
					optional_yield y) override;
    // 以源区域为键取得对应的数据同步管理器。
    virtual RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone) override;
    // 唤醒指定元数据分片的处理者，调用返回不代表追平进度。
    virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) override { rados->wakeup_meta_sync_shards(shard_ids); }
    // 将源区域及各分片的变更提示交给同步线程。
    virtual void wakeup_data_sync_shards(const DoutPrefixProvider *dpp, const rgw_zone_id& source_zone, boost::container::flat_map<int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids) override { rados->wakeup_data_sync_shards(dpp, source_zone, shard_ids); }
    // 清理全局用量日志，不删除桶内对象。
    virtual int clear_usage(const DoutPrefixProvider *dpp, optional_yield y) override { return rados->clear_usage(dpp, y); }
    // 按时间范围分页读用量，截断时保留迭代器继续读。
    virtual int read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
			       uint32_t max_entries, bool* is_truncated,
			       RGWUsageIter& usage_iter,
			       std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
    // 按起止时间裁剪所有用户的用量记录。
    virtual int trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
    // 从集群配置键读取二进制值。
    virtual int get_config_key_val(std::string name, bufferlist* bl) override;
    // 按元数据分区和起始标记创建遍历句柄。
    virtual int meta_list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void** phandle) override;
    // 在同一句柄上取下一批键并指示是否仍有后续项。
    virtual int meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle, int max, std::list<std::string>& keys, bool* truncated) override;
    // 结束遍历并释放句柄，提前停止也要收尾。
    virtual void meta_list_keys_complete(void* handle) override;
    // 从尚未释放的句柄提取续读位置。
    virtual std::string meta_get_marker(void* handle) override;
    // 根据包含分区信息的元数据键路由删除操作。
    virtual int meta_remove(const DoutPrefixProvider* dpp, std::string& metadata_key, optional_yield y) override;
    // 借出当前站点已选定的同步模块引用。
    virtual const RGWSyncModuleInstanceRef& get_sync_module() { return rados->get_sync_module(); }
    // 返回本节点标识副本，供请求标记来源。
    virtual std::string get_host_id() { return rados->host_id; }
    // 创建使用指定包路径的 Lua 脚本管理器。
    std::unique_ptr<LuaManager> get_lua_manager(const std::string& luarocks_path) override;
    // 以名称、信任策略和会话期限等构造待保存的角色。
    virtual std::unique_ptr<RGWRole> get_role(std::string name,
					      std::string tenant,
					      rgw_account_id account_id,
					      std::string path="",
					      std::string trust_policy="",
					      std::string description="",
					      std::string max_session_duration_str="",
                std::multimap<std::string,std::string> tags={}) override;
    // 按唯一标识建立角色句柄，资料由后续加载补齐。
    virtual std::unique_ptr<RGWRole> get_role(std::string id) override;
    // 已有完整资料时直接封装角色。
    virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) override;
    // 在租户范围按路径前缀分页列出角色。
    int list_roles(const DoutPrefixProvider *dpp,
                   optional_yield y,
                   const std::string& tenant,
                   const std::string& path_prefix,
                   const std::string& marker,
                   uint32_t max_items,
                   RoleList& listing) override;
    // 保存身份提供者配置，可限制为仅创建并跟踪版本。
    int store_oidc_provider(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            const RGWOIDCProviderInfo& info,
                            bool exclusive,
                            RGWObjVersionTracker* objv_tracker) override;
    // 按租户和提供者地址读取配置及可选版本。
    int load_oidc_provider(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::string_view url,
                           RGWOIDCProviderInfo& info,
                           RGWObjVersionTracker* objv_tracker) override;
    // 从指定租户移除对应地址的身份提供者。
    int delete_oidc_provider(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view tenant,
                             std::string_view url) override;
    // 收集租户已登记的身份提供者资料。
    int get_oidc_providers(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::vector<RGWOIDCProviderInfo>& providers) override;
    // 追加写借用当前计费长度的输出地址，准备阶段按字节核对追加位置。
    virtual std::unique_ptr<Writer> get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size) override;
    // 普通 PUT 从已绑定桶的对象取上下文，以请求标记关联对象头和索引更新。
    virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag) override;
    // 从本地区域的放置配置选择压缩算法。
    virtual const std::string& get_compression_type(const rgw_placement_rule& rule) override;
    // 验证本地放置规则，区域组中存在同名目标还不足以判断。
    virtual bool valid_placement(const rgw_placement_rule& rule) override;
    // 经向量桶专用入口装载桶信息。
    int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<VectorBucket>* bucket, optional_yield y) override;
    // 在独立的向量桶目录中按命名空间和游标分页。
    int list_vector_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& ns,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, BucketList& listing,
			     optional_yield y) override;

    // 阻塞等待数据变更日志服务停机。
    virtual void shutdown(void) override;

    // 已接入后端时调用其收尾流程，后端对象留待析构释放。
    virtual void finalize(void) override;

    // 借用后端上下文读取运行配置。
    virtual CephContext* ctx(void) override { return rados->ctx(); }

    virtual void register_admin_apis(RGWRESTMgr* mgr) override;

    /* Unique to RadosStore */
    // 根据桶布局和对象定位对象头所在池的 I/O 上下文。
    int get_obj_head_ioctx(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj,
			   librados::IoCtx* ioctx);
    // 直接删除物理对象，调用方另行负责逻辑索引的一致性。
    int delete_raw_obj(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, optional_yield y);
    // 按放置规则把逻辑对象映射到池和物理对象名。
    void get_raw_obj(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_raw_obj* raw_obj);
    // 查询物理对象所在池适用的分块字节数。
    int get_raw_chunk_size(const DoutPrefixProvider* dpp, const rgw_raw_obj& obj, uint64_t* chunk_size);

    // 接管后端指针，重复赋值不会自动释放旧后端。
    void setRados(RGWRados * st) { rados = st; }
    // 借出传统后端供各 SAL 适配对象调用。
    RGWRados* getRados(void) { return rados; }
    // 续租等异步任务在客户端的事件循环上调度。
    boost::asio::io_context& get_io_context() { return neorados.get_io_context(); }
    // 借用异步客户端执行 FIFO 等操作。
    neorados::RADOS& get_neorados() { return neorados; }

    // 提供可修改的后端服务集合。
    RGWServices* svc() { return &rados->svc; }
    // 只读路径通过常量视图访问同一组服务。
    const RGWServices* svc() const { return &rados->svc; }
    // 取得封装用户和桶元数据操作的控制器集合。
    RGWCtl* ctl() { return &rados->ctl; }
    // 供常量驱动查询控制器，生命周期依附后端。
    const RGWCtl* ctl() const { return &rados->ctl; }

    // 记录外部用户控制器，不在此转移释放责任。
    void setUserCtl(RGWUserCtl *_ctl) { user_ctl = _ctl; }
};

// 用户句柄把资料、属性和版本跟踪器带入后续更新。
class RadosUser : public StoreUser {
  private:
    // 借用驱动访问用户控制器和用量日志。
    RadosStore* store;

  public:
    // 只给标识时先创建可供加载的用户句柄。
    RadosUser(RadosStore *_st, const rgw_user& _u) : StoreUser(_u), store(_st) { }
    // 从查询结果构造时直接保留用户资料。
    RadosUser(RadosStore *_st, const RGWUserInfo& _i) : StoreUser(_i), store(_st) { }
    // 允许先绑定驱动再填充身份。
    RadosUser(RadosStore *_st) : store(_st) { }
    // 默认复制基类资料并沿用驱动指针。
    RadosUser(RadosUser& _o) = default;

    // 返回可独立修改的用户副本。
    virtual std::unique_ptr<User> clone() override {
      return std::unique_ptr<User>(new RadosUser(*this));
    }
    // 读取属性时同步记录用户对象版本。
    virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 先覆盖同名内存属性，再以非独占模式写回用户。
    virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y) override;
    // 按用户跨桶分页读用量，迭代器保存续读进度。
    virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
			   bool* is_truncated, RGWUsageIter& usage_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
    // 只裁剪该用户在指定时间段的用量。
    virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;

    // 按当前标识补齐用户资料和属性。
    virtual int load_user(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 独占模式用于新建，调用方可接收写入前的资料。
    virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info = nullptr) override;
    // 通过用户控制器移除当前用户记录。
    virtual int remove_user(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 返回码反映验证调用是否成功，认证结论另由输出布尔值给出。
    virtual int verify_mfa(const std::string& mfa_str, bool* verified, const DoutPrefixProvider* dpp, optional_yield y) override;
    // 以当前用户的组关系为范围分页列出所属组。
    int list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                    std::string_view marker, uint32_t max_items,
                    GroupList& listing) override;

    friend class RadosBucket;
};

// 将 SAL 对象状态与按逻辑对象键缓存的 RADOS 状态关联起来。
class RadosObject : public StoreObject {
  private:
    // 驱动须在对象及其派生读写操作存活期间有效。
    RadosStore* store;
    // 保存当前句柄的访问策略，单独赋值不会持久化。
    RGWAccessControlPolicy acls;
    // 加载状态时取得布局清单指针，未取得清单时不能据此枚举分段。
    RGWObjManifest *manifest{nullptr};
    // 供读取、条件写和删除共享按对象缓存的状态。
    RGWObjectCtx* rados_ctx;
    // 标明析构时是否负责释放上下文，复制句柄只借用。
    bool rados_ctx_owned;

  public:

    // 将 SAL 读取条件转交底层读操作，并把解析出的版本回填给源对象。
    struct RadosReadOp : public ReadOp {
    private:
      // 借用源句柄接收属性、大小和修改时间。
      RadosObject* source;
      // 使用源对象的状态缓存，预取标志也由此传入。
      RGWObjectCtx* octx;
      // 按桶信息和对象键构造操作目标，须比引用它的读操作活得久。
      RGWRados::Object op_target;
      // 保留准备阶段解析的状态，供后续区间读复用。
      RGWRados::Object::Read parent_op;

    public:
      // 绑定源对象与上下文，条件检查推迟至准备阶段。
      RadosReadOp(RadosObject *_source, RGWObjectCtx *_rctx);

      // 校验时间和实体标签条件，成功后回填实例及分段范围。
      virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) override;

      /*
       * Both `read` and `iterate` read up through index `end`
       * *inclusive*. The number of bytes that could be returned is
       * `end - ofs + 1`.
       */
      // 把含末字节的区间读入缓冲区，调用方据实际返回长度推进。
      virtual int read(int64_t ofs, int64_t end,
		       bufferlist& bl, optional_yield y,
		       const DoutPrefixProvider* dpp) override;
      // 由回调分批消费指定闭区间的数据，避免一次装下整个对象。
      virtual int iterate(const DoutPrefixProvider* dpp,
			  int64_t ofs, int64_t end,
			  RGWGetDataCB* cb, optional_yield y) override;

        // 在同一读取目标上提取指定属性的原始值。
        virtual int get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y) override;
    };

    // 支持条件删除并向上层返回删除标记和版本标识。
    struct RadosDeleteOp : public DeleteOp {
    private:
      // 从源句柄取得桶、对象键及共享上下文。
      RadosObject* source;
      // 保存删除操作指向的底层对象，避免临时目标提前销毁。
      RGWRados::Object op_target;
      // 汇集版本条件、所有者及需同时移除的索引项。
      RGWRados::Object::Delete parent_op;

    public:
      // 此时只绑定目标，允许调用方随后补充删除条件。
      RadosDeleteOp(RadosObject* _source);

      // 分别传递日志、强制操作和跳过逻辑头更新标志，失败时不回填结果。
      virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;
    };

    // 只绑定键时也独立分配缓存，访问桶布局前须先关联桶。
    RadosObject(RadosStore *_st, const rgw_obj_key& _k)
      : StoreObject(_k),
	store(_st),
        acls(),
	// 新建的上下文由本句柄负责销毁。
	rados_ctx(new RGWObjectCtx(dynamic_cast<Driver*>(store))),
	rados_ctx_owned(true) {
    }
    // 从桶构造的对象可直接向写入器提供桶布局。
    RadosObject(RadosStore *_st, const rgw_obj_key& _k, Bucket* _b)
      : StoreObject(_k, _b),
	store(_st),
        acls(),
	// 每次新建对象都分配上下文，相同键并不自动共享缓存。
	rados_ctx(new RGWObjectCtx(dynamic_cast<Driver*>(store))) ,
	rados_ctx_owned(true) {
    }
    // 复制 SAL 状态和策略，同时保留原对象所用的后端。
    RadosObject(RadosObject& _o) : StoreObject(_o) {
      store = _o.store;
      acls = _o.acls;
      // 清单与上下文均为浅拷贝，副本不能延长底层缓存的寿命。
      manifest = _o.manifest;
      rados_ctx = _o.rados_ctx;
      // 防止两个句柄重复删除同一上下文。
      rados_ctx_owned = false;
    }

    // 只有拥有上下文的实例才释放它。
    virtual ~RadosObject();

    // 对象变化后同步丢弃两层缓存，避免后续读取复用旧状态。
    virtual void invalidate() override {
      // 先清除当前 SAL 句柄缓存的状态。
      StoreObject::invalidate();
      // 再按对象键使共享上下文中的条目失效。
      rados_ctx->invalidate(get_obj());
    }
    // 可显式禁用版本化删除，并携带版本条件和附带移除的索引键。
    virtual int delete_object(const DoutPrefixProvider* dpp,
			      optional_yield y, uint32_t flags,
			      std::list<rgw_obj_index_key>* remove_objs,
			      RGWObjVersionTracker* objv) override;
    // 复制时分别传入源和目标条件，目标放置规则决定新对象的布局。
    virtual int copy_object(const ACLOwner& owner,
               const rgw_user& remote_user,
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
               rgw::sal::DataProcessorFactory* dp_factory,
               const DoutPrefixProvider* dpp, optional_yield y) override;
    // 借出当前句柄中的访问策略供鉴权使用。
    virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
    // 只更新内存策略，返回零不说明对象属性已写入。
    virtual int set_acl(const RGWAccessControlPolicy& acl) override { acls = acl; return 0; }
    // 同时设置两层原子操作标志，供后续写入检查对象是否已变化。
    virtual void set_atomic(bool atomic) override {
      // 先让底层按键查到此次原子操作要求。
      rados_ctx->set_atomic(state.obj, atomic);
      // 保留 SAL 侧标志，加载状态时仍沿用调用方的选择。
      StoreObject::set_atomic(atomic);
    }
    // 请求在读取对象状态时一并预取数据。
    virtual void set_prefetch_data() override {
      // 把预取意图登记到具体对象键上。
      rados_ctx->set_prefetch_data(state.obj);
      // SAL 句柄也记录预取选择，便于后续复用。
      StoreObject::set_prefetch_data();
    }
    // 在两层状态中记录压缩标志，此调用本身不转换数据。
    virtual void set_compressed() override {
      // 通知后端按压缩对象维护状态。
      rados_ctx->set_compressed(state.obj);
      // 同步上层所见的压缩属性。
      StoreObject::set_compressed();
    }

    // 分片日志为空或最早记录晚于对象修改时间才判为已同步，无索引或读取失败返回假。
    bool is_sync_completed(const DoutPrefixProvider* dpp, optional_yield y,
                           const ceph::real_time& obj_mtime) override;
    /* For rgw_admin.cc */
    RGWObjState& get_state() { return state; }
    // 默认跟随逻辑头找当前版本，加载后保留原键和调用方的原子、预取选择。
    virtual int load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh = true) override;
    // 先读取逻辑头自身，再处理待应用的版本变更。
    virtual int update_olh(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;

    /** If multipart, enumerate (a range [marker..marker+[min(max_parts, parts_count-1)] of) parts of the object */
    // 必须先加载清单，缺清单返回 -EINVAL，非分段布局直接结束。
    virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			   int max_parts, int marker, int* next_marker,
			   bool* truncated, list_parts_each_t&& each_func,
			   optional_yield y) override;

    // 分别指定写入和删除的属性集合，日志开关取自操作标志。
    virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs, Attrs* delattrs, optional_yield y, uint32_t flags) override;
    // 读属性成功后固定实际实例，未开启版本控制的 PUT 会再清空实例。
    virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) override;
    // 修改单项属性时默认记录变更日志。
    virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val, optional_yield y, const DoutPrefixProvider* dpp,
                                 uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
    // 按名称移除属性，保留对象正文。
    virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name, optional_yield y) override;
    // 删除时间必须非零且已到期，缺失或无法解码时均返回假。
    virtual bool is_expired() override;
    // 为新版本生成随机实例名，保留逻辑对象名称。
    virtual void gen_rand_obj_instance_name() override;
    // 按所属桶的放置规则解析物理对象地址。
    void get_raw_obj(rgw_raw_obj* raw_obj);
    // 复制出的句柄仍借用原上下文，不能独立释放它。
    virtual std::unique_ptr<Object> clone() override {
      return std::unique_ptr<Object>(new RadosObject(*this));
    }
    // 为上传元数据对象创建指定名称的排他锁封装。
    virtual std::unique_ptr<MPSerializer> get_serializer(const DoutPrefixProvider *dpp, optional_yield y,
							 const std::string& lock_name) override;
    // 按目标规则迁移对象，并传递修改时间和逻辑头版本序号。
    virtual int transition(Bucket* bucket,
			   const rgw_placement_rule& placement_rule,
			   const real_time& mtime,
			   uint64_t olh_epoch,
			   const DoutPrefixProvider* dpp,
			   optional_yield y,
                           uint32_t flags) override;
    // 迁往云层时共享已处理的云端目标集合，由开关决定是否更新对象。
    virtual int transition_to_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   rgw_bucket_dir_entry& o,
			   std::set<std::string>& cloud_targets,
			   CephContext* cct,
			   bool update_object,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override;
    // 用可选天数指定恢复期限，另行返回进度状态和对象大小。
    virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
  		           std::optional<uint64_t> days,
			   bool& in_progress,
			   uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override;
    // 规则相同直接匹配，否则两边都须解析成功且落在同一数据池。
    virtual bool placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2) override;
    virtual int dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f) override;

    /* Swift versioning */
    // 尝试从 Swift 版本桶恢复旧对象，另由布尔值说明是否实际恢复。
    virtual int swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
					 const DoutPrefixProvider* dpp, optional_yield y) override;
    // 覆盖前按 Swift 版本策略备份原对象。
    virtual int swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
				      const DoutPrefixProvider* dpp, optional_yield y) override;

    /* OPs */
    // 为本句柄创建可配置条件和分段号的读取操作。
    virtual std::unique_ptr<ReadOp> get_read_op() override;
    // 创建能返回删除标记和版本信息的删除操作。
    virtual std::unique_ptr<DeleteOp> get_delete_op() override;

    // 将对象的种子元数据读到调用方缓冲区。
    virtual int get_torrent_info(const DoutPrefixProvider* dpp,
                                 optional_yield y, bufferlist& bl) override;

    /* OMAP */
    // 在对象头所在池中按指定物理对象名批量读取 OMAP 键。
    virtual int omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
			      const std::set<std::string>& keys,
			      Attrs* vals) override;
    // 写入单个 OMAP 键，可要求目标预先存在以防误建。
    virtual int omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val,
				    bool must_exist, optional_yield y) override;
    // 更新对象所有者及访问策略中的身份信息。
    virtual int chown(const DoutPrefixProvider* dpp,
                      const rgw_owner& new_owner,
                      const std::string& new_owner_name,
                      optional_yield y) override;

    /* Internal to RadosStore */
    // 查询目标规则允许的最大块字节数，可同时取得对齐要求。
    int get_max_chunk_size(const DoutPrefixProvider* dpp,
			   rgw_placement_rule placement_rule,
			   uint64_t* max_chunk_size,
			   uint64_t* alignment = nullptr);
    // 按池的对齐粒度计算可用的块大小，输入输出均按字节计。
    void get_max_aligned_size(uint64_t size, uint64_t alignment, uint64_t* max_size);
    // 从物理对象地址反解当前句柄所用的逻辑键。
    void raw_obj_to_obj(const rgw_raw_obj& raw_obj);
    // 将云层配置写进本地清单，保留后续恢复所需的目标信息。
    int write_cloud_tier(const DoutPrefixProvider* dpp,
			   optional_yield y,
			   std::optional<uint64_t> olh_epoch,
			   rgw::sal::PlacementTier* tier,
			   bool is_multipart_upload,
			   rgw_placement_rule& target_placement,
			   Object* head_obj);
    // 处理恢复副本到期后的本地对象状态。
    int handle_obj_expiry(const DoutPrefixProvider* dpp, optional_yield y);
    // 由调用方显式传入恢复状态，此声明未约定状态转换顺序。
    int set_cloud_restore_status(const DoutPrefixProvider* dpp,
			         optional_yield y,
		                 RGWRestoreStatus restore_status);
    // 仅借出已有清单，未加载时可能为空。
    RGWObjManifest* get_manifest() { return manifest; }
    // 写入器借用此引用，拥有上下文的句柄须覆盖整个写入过程。
    RGWObjectCtx& get_ctx() { return *rados_ctx; }

  private:
    // 把读操作的属性、长度、修改时间和版本输出绑定到当前状态再准备读取。
    int read_attrs(const DoutPrefixProvider* dpp, RGWRados::Object::Read &read_op, optional_yield y, rgw_obj* target_obj = nullptr);
};

// 将桶实例元数据、所有者目录与桶内对象索引接到不同的后端操作。
class RadosBucket : public StoreBucket {
  protected:
    // 派生的向量桶也通过该驱动选择自己的控制器。
    RadosStore* store;
  private:
    // 缓存桶策略，持久化时编码到桶实例属性中。
    RGWAccessControlPolicy acls;
    // 定位旧版桶通知配置使用的系统对象。
    std::string topics_oid() const;

  public:
    // 允许先创建空句柄，再由创建流程补齐桶资料。
    RadosBucket(RadosStore *_st)
      : store(_st),
        acls() {
    }

    // 仅给出桶标识时仍需加载实例元数据。
    RadosBucket(RadosStore *_st, const rgw_bucket& _b)
      : StoreBucket(_b),
	store(_st),
        acls() {
    }

    // 已有桶信息时直接复制布局和所有者等字段。
    RadosBucket(RadosStore *_st, const RGWBucketInfo& _i)
      : StoreBucket(_i),
	store(_st),
        acls() {
    }

    // 释放句柄与显式删除存储中的桶是分开的操作。
    virtual ~RadosBucket();
    // 返回绑定本桶的对象，写入器据此取得桶信息和对象上下文。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
    // 按桶索引分页列名，遇到待决项可核对对象头，成功才推进游标。
    virtual int list(const DoutPrefixProvider* dpp, ListParams&, int, ListResults&, optional_yield y) override;
    // 由开关决定是否连同子对象一起删除。
    virtual int remove(const DoutPrefixProvider* dpp, bool delete_children, optional_yield y) override;
    // 绕过垃圾回收时显式限制并发量，并选择是否同步维护索引。
    virtual int remove_bypass_gc(int concurrent_max, bool
				 keep_index_consistent,
				 optional_yield y, const
				 DoutPrefixProvider *dpp) override;
    // 读取当前句柄缓存的桶策略。
    virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
    // 先更新内存策略和所有者，再写桶实例，失败时内存已经改变。
    virtual int set_acl(const DoutPrefixProvider* dpp, RGWAccessControlPolicy& acl, optional_yield y) override;
    // 按创建参数建立桶实例及所有者关联。
    int create(const DoutPrefixProvider* dpp, const CreateParams& params,
               optional_yield y) override;
    // 从桶标识解析实例并填充句柄资料。
    virtual int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 按指定布局代次和分片读取分类统计，可附带版本和同步进度。
    virtual int read_stats(const DoutPrefixProvider *dpp, optional_yield y,
                           const bucket_index_layout_generation& idx_layout,
                           int shard_id, std::string* bucket_ver, std::string* master_ver,
                           std::map<RGWObjCategory, RGWStorageStats>& stats,
                           std::string* max_marker = nullptr,
                           bool* syncstopped = nullptr) override;
    // 将统计回调交给后端，提交完成后仍需等待回调取得数据。
    virtual int read_stats_async(const DoutPrefixProvider *dpp,
                                 const bucket_index_layout_generation& idx_layout,
                                 int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx) override;
    // 将单桶用量同步到所有者的桶目录。
    int sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                         RGWBucketEnt* ent) override;
    // 结合预计对象数检查当前索引分片容量。
    int check_bucket_shards(const DoutPrefixProvider* dpp, uint64_t num_objs,
                            optional_yield y) override;
    // 变更桶归属还需调整新旧所有者的桶目录关联。
    virtual int chown(const DoutPrefixProvider* dpp,
                      const rgw_owner& new_owner,
                      const std::string& new_owner_name,
                      optional_yield y) override;
    // 保存实例资料与修改时间，独占写防止替换现有实例。
    virtual int put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time mtime, optional_yield y) override;
    // 无索引的向量桶直接通过，其余桶由后端检查是否为空。
    virtual int check_empty(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 按所有者和桶键检查配额，只查大小时不追加对象数检查。
    virtual int check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size, optional_yield y, bool check_size_only = false) override;
    // 合并到本地属性表后带实例版本写回，失败不会撤销内存合并。
    virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& attrs, optional_yield y) override;
    // 尝试刷新实例和属性，并可返回元数据修改时间。
    virtual int try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y) override;
    // 在本桶范围内按时间和游标分页读取用量。
    virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
			   bool* is_truncated, RGWUsageIter& usage_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
    // 仅裁剪指定时间段的桶用量记录。
    virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
    // 解除给定对象键的索引关联，正文回收需由其他路径安排。
    virtual int remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink) override;
    virtual int check_index(const DoutPrefixProvider *dpp, optional_yield y,
                            std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                            std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) override;
    // 请求后端重建桶索引统计。
    virtual int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y) override;
    // 设置桶索引待决操作标签的超时，供列举时判断能否清理。
    virtual int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout) override;
    // 逐分片删除当前布局的桶索引对象，遇错即停，已删除的分片不会恢复。
    virtual int purge_instance(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 复制当前桶资料并继续借用同一驱动。
    virtual std::unique_ptr<Bucket> clone() override {
      return std::make_unique<RadosBucket>(*this);
    }
    // 由对象名和可选上传标识构造会话，创建元数据还需调用 init。
    virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid,
				std::optional<std::string> upload_id=std::nullopt,
				ACLOwner owner={}, ceph::real_time mtime=real_clock::now()) override;
    // 按前缀和分隔符分页列出在途上传，返回公共前缀及截断标志。
    virtual int list_multiparts(const DoutPrefixProvider *dpp,
				const std::string& prefix,
				std::string& marker,
				const std::string& delim,
				const int& max_uploads,
				std::vector<std::unique_ptr<MultipartUpload>>& uploads,
				std::map<std::string, bool> *common_prefixes,
				bool *is_truncated, optional_yield y) override;
    // 遍历本桶未完成的上传并逐个中止。
    virtual int abort_multiparts(const DoutPrefixProvider* dpp,
				 CephContext* cct, optional_yield y) override;
    // 读取桶级通知绑定及其版本，区别于租户主题定义。
    int read_topics(rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override;
    // 按版本保存该桶的通知规则集合。
    int write_topics(const rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override;
    // 用版本跟踪器限定待移除的通知配置。
    int remove_topics(RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override;
    // 按日志前缀查找当前写入的日志对象名和版本。
    int get_logging_object_name(std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) override;
    // 更新前缀所指向的日志对象，可标明本次为新建。
    int set_logging_object_name(const std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        bool new_obj,
        RGWObjVersionTracker* objv_tracker) override;
    // 删除前缀到日志对象名的记录，日志内容另行处理。
    int remove_logging_object_name(const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) override;
    // 可读取上次提交的日志对象名，异步模式只把本次目标加入待提交列表。
    int commit_logging_object(const std::string& obj_name, optional_yield y,
	const DoutPrefixProvider *dpp, const std::string& prefix,
	std::string* last_committed, bool async) override;
    // 移除指定前缀下的日志对象本体。
    int remove_logging_object(const std::string& obj_name, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp) override;
    // 追加一条日志记录，异步完成时提交返回与最终写入分离。
    int write_logging_object(const std::string& obj_name, const std::string& record, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp, bool async_completion) override;

  private:
    // 将桶记入新所有者目录，可同时按版本更新入口记录。
    int link(const DoutPrefixProvider* dpp, const rgw_owner& new_owner, optional_yield y, bool update_entrypoint = true, RGWObjVersionTracker* objv = nullptr);
    // 从原所有者目录解绑，可选择保留原入口供后续操作。
    int unlink(const DoutPrefixProvider* dpp, const rgw_owner& owner, optional_yield y, bool update_entrypoint = true);
    friend class RadosUser;
};

// Reuse object operations with a separate entrypoint and owner bucket list.
// 向量桶复用对象接口，桶名解析和归属关系走专用目录。
class RadosVectorBucket : public RadosBucket {
  public:
    // 继承普通桶的空句柄、桶键和完整资料构造方式。
    using RadosBucket::RadosBucket; // inherit RadosBucket's constructors
    // 析构只释放句柄，删除向量桶需显式调用移除接口。
    ~RadosVectorBucket() override;

    // 按向量桶规则清理实例和专用目录记录。
    int remove(const DoutPrefixProvider* dpp, bool delete_children, optional_yield y) override;
    // 创建时通过向量桶控制器建立入口和归属。
    int create(const DoutPrefixProvider* dpp, const CreateParams& params,
               optional_yield y) override;
    // 从向量桶入口解析实例，避免命中同名普通桶。
    int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 保留派生类型，使副本仍使用向量桶的元数据路径。
    std::unique_ptr<Bucket> clone() override {
      return std::make_unique<RadosVectorBucket>(*this);
    }
    // 通过向量桶控制器保存实例资料及属性。
    int put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time mtime, optional_yield y) override;
    // 刷新时也按向量桶目录定位实例。
    int try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y) override;
    // Ownership changes must also update the vector entrypoint and owner list.
    // 当前明确拒绝变更所有者，避免只改普通桶目录。
    int chown(const DoutPrefixProvider* dpp, const rgw_owner& new_owner,
              const std::string& new_owner_name, optional_yield y) override { return -ENOTSUP; }

  private:
    // 将实例挂到所有者的向量桶列表，可选更新专用入口。
    int link(const DoutPrefixProvider* dpp, const rgw_owner& new_owner, optional_yield y, bool update_entrypoint = true, RGWObjVersionTracker* objv = nullptr);
    // 解除向量桶目录关联时独立控制是否改写入口。
    int unlink(const DoutPrefixProvider* dpp, const rgw_owner& owner, optional_yield y, bool update_entrypoint = true);
};

// 从上传元数据的单条分段记录提供校验和布局信息。
class RadosMultipartPart : public StoreMultipartPart {
protected:
  // 同时保存物理长度与计费长度，合并时分别累计。
  RGWUploadPartInfo info;

public:
  // 先构造空记录，列举上传分段时再解码填充。
  RadosMultipartPart() = default;
  // 释放记录时一并销毁其中的布局和历史前缀。
  virtual ~RadosMultipartPart() = default;

  // 返回客户端提交合并清单时使用的分段编号。
  virtual uint32_t get_num() { return info.num; }
  // 返回计费字节数，检查非末段最小长度时使用此值。
  virtual uint64_t get_size() { return info.accounted_size; }
  // 完成上传时逐段比对客户端提交的实体标签。
  virtual const std::string& get_etag() { return info.etag; }
  // 借出分段记录的修改时间。
  virtual ceph::real_time& get_mtime() { return info.modified; }
  // 未记录校验和时保留空值，不能当作校验通过。
  virtual const std::optional<rgw::cksum::Cksum>& get_cksum() {
    return info.cksum;
  }

  /* For RadosStore code */
  // 合并时把本段清单追加到最终对象布局。
  RGWObjManifest& get_manifest() { return info.manifest; }
  // 重传同一段可能更换前缀，旧前缀仍需参与回收。
  const std::set<std::string>& get_past_prefixes() const { return info.past_prefixes; }

  // 允许上传会话直接解码并核对分段内部字段。
  friend class RadosMultipartUpload;
};

// 上传会话管理元数据和各段清单，最终对象由会话级完成操作发布。
class RadosMultipartUpload : public StoreMultipartUpload {
  // 借用驱动访问系统对象、桶索引和回收服务。
  RadosStore* store;
  // 从对象键和上传标识派生元数据名与分段名。
  RGWMPObj mp_obj;
  // 保存本次上传的所有者，供列举会话时返回。
  ACLOwner owner;
  // 保存上传记录的修改时间，独立于各段的写入时间。
  ceph::real_time mtime;
  // 缓存会话创建时选定的放置规则，返回指针依赖会话寿命。
  rgw_placement_rule placement;
  // 按分段编号累积最终布局，合并时可复用已有条带。
  RGWObjManifest manifest;
  // 保存解码出的校验设置、保留期和法律保留信息。
  multipart_upload_info upload_information;
  // 缓存上传元数据属性，避免重复读取时覆盖目标对象的属性。
  rgw::sal::Attrs cached_attrs;

public:
  // 绑定所属桶和上传身份，此时尚未创建存储中的上传记录。
  RadosMultipartUpload(RadosStore* _store, Bucket* _bucket, const std::string& oid,
                       std::optional<std::string> upload_id, ACLOwner owner,
                       ceph::real_time _mtime)
      : StoreMultipartUpload(_bucket), store(_store), mp_obj(oid, upload_id),
        owner(owner), mtime(_mtime) {}
  // 释放会话句柄不会中止存储中尚未完成的上传。
  virtual ~RadosMultipartUpload() = default;

  // 返回用于查找上传元数据和加锁的内部对象名。
  virtual const std::string& get_meta() const override { return mp_obj.get_meta(); }
  // 返回合并后客户端访问的对象键名。
  virtual const std::string& get_key() const override { return mp_obj.get_key(); }
  // 以上传标识区分同一键上的并行会话。
  virtual const std::string& get_upload_id() const override { return mp_obj.get_upload_id(); }
  // 返回会话记录所携带的所有者。
  virtual const ACLOwner& get_owner() const override { return owner; }
  // 借出会话时间供列举路径使用。
  virtual ceph::real_time& get_mtime() override { return mtime; }
  // 在分段命名空间中构造元数据对象句柄。
  virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() override;
  // 支持逐段保存加密盐值，合并时按分段顺序记录。
  virtual bool supports_crypt_part_salts() const override { return true; }
  // 独占创建上传元数据，标识碰撞时重新生成，索引计费长度为零。
  virtual int init(const DoutPrefixProvider* dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs) override;
  // 新版有序键可从段号续读，强制无序时改用兼容路径整理分段。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int num_parts, int marker,
			 int* next_marker, bool* truncated, optional_yield y,
			 bool assume_unsorted = false) override;
  // 中止时列出各段安排回收，并处理元数据及相关索引项。
  virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) override;
  // 完成请求在调用前复查续租结果，提交后还要按版本删除上传元数据。
  // 核对段号、实体标签和非末段长度，拼接清单后带目标条件写入最终对象头。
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
           const char *if_nomatch = nullptr) override;
  // 重新列举与合并并发写完的分段，跳过已处理前缀以免回收最终对象引用的数据。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                     CephContext *cct, optional_yield y,
                                     const rgw_obj& obj,
                                     std::list<rgw_obj_index_key>& remove_objs,
                                     prefix_map_t& processed_prefixes) override;
  // 依据所需输出复用缓存，跨会话使用放置规则前须复制其值。
  virtual int get_info(const DoutPrefixProvider *dpp, optional_yield y, rgw_placement_rule** rule, rgw::sal::Attrs* attrs = nullptr) override;
  // 创建单段写入器，数值段号与原始字符串分别适配新旧记录键格式。
  virtual std::unique_ptr<Writer> get_writer(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  rgw::sal::Object* obj,
			  const ACLOwner& owner,
			  const rgw_placement_rule *ptail_placement_rule,
			  uint64_t part_num,
			  const std::string& part_num_str) override;
protected:
  // 对同一段的旧前缀去重，再收集索引键并安排旧条带回收。
  int cleanup_part_history(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           RadosMultipartPart* part,
                           std::list<rgw_obj_index_key>& remove_objs,
                           boost::container::flat_set<std::string>& processed_prefixes);
};

// 完成和中止上传竞争同一元数据对象的租约，进程内互斥量只协调续租退出。
class MPRadosSerializer : public StoreMPSerializer {
  // 续租协程借用请求的上下文提供者，销毁前须等协程结束。
  const DoutPrefixProvider* dpp;
  // 保存请求的让出环境，停止续租时据此选择等待方式。
  optional_yield y; // context of request coroutine/thread
  // 对上传元数据所在池发出加锁、续租和解锁操作。
  librados::IoCtx ioctx;
  // 初次独占加锁不允许续约，后台副本则只能续已有租约。
  ::rados::cls::lock::Lock lock_state;

  // lock renewal state
  // 将续租协程和取消信号投递到同一串行执行器。
  boost::asio::any_io_executor ex; // strand executor for renewal
  // 使用单调时钟度量续租间隔，避免墙上时间调整影响等待。
  using Timer = boost::asio::basic_waitable_timer<ceph::coarse_mono_clock>;
  // 每等待半个租期就尝试续约，失败会清除持锁标志。
  Timer timer;
  // 终止信号只发起取消，协程退出还需完成回调确认。
  boost::asio::cancellation_signal signal;
  // 启停路径和完成回调在此锁下检查或发布续租状态。
  std::mutex mutex;
  // 停止方等待时让出互斥量，完成回调取得锁后才能标记结束并唤醒它。
  ceph::async::async_cond<> cond;
  // 未启动过续租时停止方直接返回，避免等待不存在的回调。
  bool renew_started = false;
  // 完成回调置真表示协程已结束，续约失败退出也会置真。
  bool renew_canceled = false;
  // 初次加锁成功后启动协程，以原租期的半程为续约间隔。
  void start_renewal(ceph::timespan dur);
  // 若仍在运行则发出取消并等待完成，防止解锁后又发生续约。
  void stop_renewal();

public:
  // 从元数据对象解析物理对象名和池，绑定本次竞争的锁名。
  MPRadosSerializer(const DoutPrefixProvider *dpp, optional_yield y,
                    RadosStore* store, RadosObject* obj, const std::string& lock_name);
  // 析构兜底停止续租，本身不会发出远端解锁操作。
  ~MPRadosSerializer() override;

  // 要求上传元数据仍存在，取得排他租约才启动续租。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 先等待续租退出，再对仍存在的元数据对象发出解锁操作。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
};

// 用带持有者标识的对象锁协调多个生命周期工作者。
class LCRadosSerializer : public StoreLCSerializer {
  // 借用后端的生命周期池上下文。
  librados::IoCtx* ioctx;
  // 锁名选定竞争范围，凭据区分持有者。
  ::rados::cls::lock::Lock lock;

public:
  // 绑定进度对象、锁名和本次持有者凭据。
  LCRadosSerializer(RadosStore* store, const std::string& oid, const std::string& lock_name, const std::string& cookie);

  // 按指定租期尝试独占进度对象上的锁。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 要求对象仍存在，避免解锁时重新创建已删除的进度对象。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
};

// 在生命周期池中分别保存分片扫描进度和各桶任务状态。
class RadosLifecycle : public Lifecycle {
  // 通过驱动取得生命周期池及其对象类操作入口。
  RadosStore* store;

public:
  // 先绑定驱动，具体分片由每次操作指定。
  RadosLifecycle(RadosStore* _st) : store(_st) {}

  // 根据分片对象和标记精确查找一条任务。
  virtual int get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const std::string& marker,
                        LCEntry& entry) override;
  // 从给定标记向后取下一条，供扫描器推进。
  virtual int get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const std::string& marker,
                             LCEntry& entry) override;
  // 写回单个桶的生命周期处理状态。
  virtual int set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const LCEntry& entry) override;
  // 限制单页任务数量，便于在分片内分批扫描。
  virtual int list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                           const std::string& oid, const std::string& marker,
			   uint32_t max_entries,
			   std::vector<LCEntry>& entries) override;
  // 从进度对象移除指定任务，不直接删除桶中数据。
  virtual int rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCEntry& entry) override;
  // 读取分片级扫描头以恢复遍历位置。
  virtual int get_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, LCHead& head) override;
  // 保存分片进度，供下一轮扫描接续。
  virtual int put_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCHead& head) override;
  // 为指定分片创建携带持有者凭据的锁句柄。
  virtual std::unique_ptr<LCSerializer> get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) override;
};

// 恢复工作者在恢复池的指定对象上竞争排他租约。
class RadosRestoreSerializer : public StoreRestoreSerializer {
  // 引用后端打开的恢复池，上下文必须比锁句柄长寿。
  librados::IoCtx& ioctx;
  // 保存锁名和凭据，解锁时沿用同一身份。
  ::rados::cls::lock::Lock lock;

public:
  // 将恢复对象名与该工作者的锁凭据绑定。
  RadosRestoreSerializer(RadosStore* store, const std::string& oid, const std::string& lock_name, const std::string& cookie);

  // 设定租期后同步尝试独占锁，此实现不使用让出参数。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 对已存在的恢复对象提交解锁并传回执行结果。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
};

// 将云端对象恢复请求分配到按编号访问的持久队列。
class RadosRestore : public StoreRestore {
  // 借用驱动构造队列及相应的分片锁。
  RadosStore* store;
  // 保留传统恢复池上下文的引用。
  librados::IoCtx& ioctx;
  // 借用异步客户端创建和访问 FIFO。
  neorados::RADOS& r;
  // 保存对应恢复池的异步 I/O 上下文副本。
  neorados::IOContext neo_ioctx;  
  // 每个下标独占一个队列句柄，只有成功初始化的项才可访问。
  std::vector<std::unique_ptr<fifo::FIFO>> fifos;  
  // 初始化时指定的队列数量，决定创建循环的上界。
  int num_objs;
  // 按下标与队列一一对应的存储对象名。
  std::vector<std::string> obj_names;

public:
  // 从驱动取得两套客户端上下文，队列在初始化时创建。
  RadosRestore(RadosStore* _st) ;
  // 析构时也释放已成功建立的部分队列句柄。
  ~RadosRestore() override {
    // 清空本地名称和句柄，不裁剪持久队列里的任务。
    finalize();
  }

  // 依次按名称创建队列，遇错立即返回，之前创建的句柄留待收尾。
  virtual int initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) override;
  // 释放本地队列资源，后续访问须重新初始化。
  void finalize();  

  // 逐条编码后向指定下标的队列批量入队。
  virtual int add_entries(const DoutPrefixProvider* dpp, optional_yield y,
	       int index, const std::vector<rgw::restore::RestoreEntry>& restore_entries) override;
  // 从标记处分页解码恢复请求，同时返回续读标记和截断状态。
  virtual int list(const DoutPrefixProvider *dpp, optional_yield y,
	       	   int index,
	           const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) override;
  // 消费者处理完成后按进度裁剪相应队列。
  virtual int trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
		 	  int index, const std::string_view& marker) override;
  // 按队列对象名和持有者凭据创建恢复锁。
  virtual std::unique_ptr<RestoreSerializer> get_serializer(
	  				       const std::string& lock_name,
					       const std::string& oid,
					       const std::string& cookie) override;
  /** Below routines deal with actual FIFO */
  // 将进度标记交给 FIFO 裁剪，底层异常转换为错误码。
  int trim(const DoutPrefixProvider *dpp, optional_yield y,
		int index, const std::string_view& marker);
  // 接管单条已编码的恢复请求缓冲区。
  int push(const DoutPrefixProvider *dpp, optional_yield y,
		int index, ceph::buffer::list&& bl);
  // 接管一批缓冲区，保留队列内的请求顺序。
  int push(const DoutPrefixProvider *dpp, optional_yield y,
		int index, std::deque<ceph::buffer::list>&& items);
};

// 在对象写入前匹配通知规则并预留资源，成功后再补齐事件内容。
class RadosNotification : public StoreNotification {
  // 驱动提供当前站点的通知配置。
  RadosStore* store;
  /* XXX it feels incorrect to me that rgw::notify::reservation_t is
   * currently RADOS-specific; instead, I think notification types such as
   * reservation_t should be generally visible, whereas the internal
   * notification behavior should be made portable (e.g., notification
   * to non-RADOS message sinks) */
  // 预留与提交共享同一份状态，保存匹配的主题和请求信息。
  rgw::notify::reservation_t res;

  public:
  // 从请求状态构造单事件预留，可指定独立于对象句柄的事件名称。
  RadosNotification(const DoutPrefixProvider* _dpp,
                    RadosStore* _store,
                    Object* _obj,
                    Object* _src_obj,
                    req_state* _s,
                    rgw::notify::EventType _type,
                    optional_yield y,
                    const std::string* object_name)
      // 基类保留源、目标对象与事件类型，供提交时引用。
      : StoreNotification(_obj, _src_obj, {_type}),
        store(_store),
        // 将请求和可选名称交给预留记录，尚未投递通知。
        res(_dpp, _store, _s, _obj, _src_obj, object_name, y) {}

   // 无完整请求状态时由调用方显式提供事件集合和身份信息。
   RadosNotification(const DoutPrefixProvider* _dpp,
                     RadosStore* _store,
                     Object* _obj,
                     Object* _src_obj,
                     const rgw::notify::EventTypeList& _types,
                     rgw::sal::Bucket* _bucket,
                     std::string& _user_id,
                     std::string& _user_tenant,
                     std::string& _req_id,
                     optional_yield y)
       : StoreNotification(_obj, _src_obj, _types),
         store(_store),
         // 绑定桶、用户及请求标识，使后台路径也能构造事件。
         res(_dpp,
             _store,
             _obj,
             _src_obj,
             _bucket,
             _user_id,
             _user_tenant,
             _req_id,
             y) {}

   // 通知句柄释放时一并销毁所持预留状态。
   ~RadosNotification() = default;

    // 借出本次操作的预留记录，供后续阶段复用。
    rgw::notify::reservation_t& get_reservation(void) {
      return res;
    }

    // 按事件类型和可选对象标签筛选主题并申请投递资源。
    virtual int publish_reserve(const DoutPrefixProvider *dpp, RGWObjTags* obj_tags = nullptr) override;
    // 用最终大小、时间、实体标签和版本提交事件，普通 PUT 不因通知失败回滚写入。
    virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
			       const ceph::real_time& mtime, const std::string& etag, const std::string& version) override;
};

// 普通 PUT 经此适配器将正文分条带写入，最后用对象头关联布局并提交桶索引更新。
class RadosAtomicWriter : public StoreWriter {
protected:
  // 通过驱动取得执行对象写入的 RGWRados。
  rgw::sal::RadosStore* store;
  // 独占本次写入的异步限流器，成员顺序使其晚于处理器销毁。
  std::unique_ptr<Aio> aio;
  // 借用目标对象的状态缓存，完成时用它设置对象头的原子写条件。
  RGWObjectCtx& obj_ctx;
  // 处理器缓存可内联的首块，并为其余数据生成条带清单。
  rgw::putobj::AtomicObjectProcessor processor;

public:
  // 接收已选好版本实例的目标，保留请求标记和逻辑头序号用于提交。
  RadosAtomicWriter(const DoutPrefixProvider *dpp,
		    optional_yield y,
		    RGWBucketInfo& bucket_info,
		    RGWObjectCtx& obj_ctx,
		    const rgw_obj& obj,
		    RadosStore* _store, std::unique_ptr<Aio> _aio,
		    const ACLOwner& owner,
		    const rgw_placement_rule *ptail_placement_rule,
		    uint64_t olh_epoch,
		    const std::string& unique_tag,
                    jspan_context& trace) :
			StoreWriter(dpp, y),
			store(_store),
			// 先接管异步队列，后面的处理器只保存借用指针。
			aio(std::move(_aio)),
			obj_ctx(obj_ctx),
			// 将桶布局、尾部放置规则和对象上下文交给同一个处理器。
			processor(&*aio, store->getRados(), bucket_info,
				  ptail_placement_rule, owner, obj_ctx,
				  obj, olh_epoch, unique_tag,
				  // 允许提交对象头时应用桶的默认保留策略。
				  true /* apply_default_retention */,
				  dpp, y, trace)
  {}
  // 底层写入器析构时收齐在途结果，并尝试回收仍在清理集合中的对象。
  ~RadosAtomicWriter() = default;

  // prepare to start processing object data
  // 解析头尾数据池与块对齐，跨池或禁用内联时首块容量为零。
  virtual int prepare(optional_yield y) override;

  // Process a bufferlist
  // 按字节偏移接收数据，空缓冲用于冲刷流水线，返回成功仍可能有在途写。
  virtual int process(bufferlist&& data, uint64_t offset) override;

  // complete the operation and make its result visible to clients
  // 先收齐条带写，再分别传入实际长度和计费长度，有索引的桶在写头前准备索引、写头后异步提交更新。
  // 索引提交返回时回调可能尚未完成，列举遇待决项可核对对象头，版本化路径还可能更新逻辑头。
  // 写头超时保留待决项和可能已被引用的尾部，其他进入取消分支的错误则尝试撤销索引操作。
  // 正常返回时可通过取消标志区分被并发操作抵消的写入，普通 PUT 未传该输出指针。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) override;
};

// 追加写要求已有布局可扩展，新数据提交时需保留原有条带。
class RadosAppendWriter : public StoreWriter {
protected:
  // 借用驱动读取已有对象状态并提交新布局。
  rgw::sal::RadosStore* store;
  // 持有追加数据的异步写队列，供处理器排空后再更新头。
  std::unique_ptr<Aio> aio;
  // 共用原对象上下文，以便按读到的状态执行条件写。
  RGWObjectCtx& obj_ctx;
  // 保存原长度、当前段号和追加清单，合并时分别累计两种长度。
  rgw::putobj::AppendObjectProcessor processor;

public:
  // 传入请求的字节位置和可回填的计费长度地址，后者须一直有效到完成。
  RadosAppendWriter(const DoutPrefixProvider *dpp,
		    optional_yield y,
		    RGWBucketInfo& bucket_info,
		    RGWObjectCtx& obj_ctx,
		    const rgw_obj& obj,
		    RadosStore* _store, std::unique_ptr<Aio> _aio,
		    const ACLOwner& owner,
		    const rgw_placement_rule *ptail_placement_rule,
		    const std::string& unique_tag,
		    uint64_t position,
		    uint64_t *cur_accounted_size,
                    jspan_context& trace) :
			StoreWriter(dpp, y),
			store(_store),
			// 接管限流器，使追加处理器在整个写入期都能使用它。
			aio(std::move(_aio)),
			obj_ctx(obj_ctx),
			// 由处理器核对位置并决定是否保留已有尾部。
			processor(&*aio, store->getRados(), bucket_info,
				  ptail_placement_rule, owner, obj_ctx,
				  obj, unique_tag, position,
				  cur_accounted_size, dpp, y, trace)
  {}
  // 先析构处理器完成在途写收尾，再销毁限流器。
  ~RadosAppendWriter() = default;

  // prepare to start processing object data
  // 新对象只允许从零开始，已有对象须有追加标志、有效追加布局且位置等于计费长度。
  virtual int prepare(optional_yield y) override;

  // Process a bufferlist
  // 偏移针对本次数据流，追加起点由构造时传入的位置另行校验。
  virtual int process(bufferlist&& data, uint64_t offset) override;

  // complete the operation and make its result visible to clients
  // 排空写入后合并清单并更新段号，写头时把新增长度计入原长度。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) override;
};

// 此写入器的完成范围仅为一个上传分段，最终对象由上传会话另行合并。
class RadosMultipartWriter : public StoreWriter {
protected:
  // 从驱动取得写入分段和更新上传元数据的后端。
  rgw::sal::RadosStore* store;
  // 队列由单段写入器持有，首块独占创建需等待结果才能判断冲突。
  std::unique_ptr<Aio> aio;
  // 借用目标上下文，供分段头元数据操作使用。
  RGWObjectCtx& obj_ctx;
  // 保存上传标识和段号，将本段布局登记到上传记录。
  rgw::putobj::MultipartObjectProcessor processor;

public:
  // 为同一对象的不同上传和段号建立各自的处理器。
  RadosMultipartWriter(const DoutPrefixProvider *dpp,
		       optional_yield y, const std::string& upload_id,
		       RGWBucketInfo& bucket_info,
		       RGWObjectCtx& obj_ctx,
		       const rgw_obj& obj,
		       RadosStore* _store, std::unique_ptr<Aio> _aio,
		       const ACLOwner& owner,
		       const rgw_placement_rule *ptail_placement_rule,
		       uint64_t part_num, const std::string& part_num_str, jspan_context& trace) :
			StoreWriter(dpp, y),
			store(_store),
			// 把限流器移入句柄，保证其活到处理器清理结束。
			aio(std::move(_aio)),
			obj_ctx(obj_ctx),
			// 传入数值和文本两种段号，兼容不同版本的上传记录键。
			processor(&*aio, store->getRados(), bucket_info,
				  ptail_placement_rule, owner, obj_ctx,
				  obj, upload_id,
				  part_num, part_num_str, dpp, y, trace)
  {}
  // 收尾时底层先处理在途结果，清理残留条带时最后才删分段头。
  ~RadosMultipartWriter() = default;

  // prepare to start processing object data
  // 按上传标识和段号准备分段头与条带布局。
  virtual int prepare(optional_yield y) override;

  // Process a bufferlist
  // 首块独占创建若重名则改用随机前缀重试，后续数据继续写条带。
  virtual int process(bufferlist&& data, uint64_t offset) override;

  // complete the operation and make its result visible to clients
  // 排空后写分段头，再更新上传元数据的 OMAP，旧集群不支持新操作时回退到直接写键。
  // 登记时元数据已消失则报上传不存在，超时则保留可能已登记的条带。
  virtual int complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags) override;
};

// 管理 Lua 源码、字节码缓存更新和允许加载的包列表。
class RadosLuaManager : public StoreLuaManager {
  // 接收共享包列表上的重载通知，回调完成后向发送方应答。
  class PackagesWatcher : public librados::WatchCtx2, public DoutPrefixProvider {
    // 回调借用管理器，取消监听时须考虑仍在途的回调。
    RadosLuaManager* const parent;
  public:
    // 将监听器固定到创建它的管理器。
    PackagesWatcher(RadosLuaManager* _parent) : 
      parent(_parent) {}
    // 默认析构不主动注销远端监听。
    ~PackagesWatcher() override = default;
    // 将通知编号和监听凭据交给管理器执行重载。
    void handle_notify(uint64_t notify_id, uint64_t cookie,
                   uint64_t notifier_id, bufferlist& bl) override;
    // 忽略旧句柄的错误，只为当前包列表监听重新注册。
    void handle_error(uint64_t cookie, int err) override;
   
    // DoutPrefixProvider iterface
    CephContext* get_cct() const override;
    unsigned get_subsys() const override;
    std::ostream& gen_prefix(std::ostream& out) const override;
  };

  // 每个脚本对象分别注册监听，回调借凭据找回脚本名。
  class ScriptsWatcher : public librados::WatchCtx2, public DoutPrefixProvider {
    // 通过所属管理器访问脚本映射和后台缓存。
    RadosLuaManager* const parent;
  public:
    // 同一个监听器可接收多个脚本的通知。
    ScriptsWatcher(RadosLuaManager* _parent) :
      parent(_parent) {}
    // 监听注销由管理器的显式接口负责。
    ~ScriptsWatcher() override = default;
    // 通知管理器安排缓存更新，回调本身不编译脚本。
    void handle_notify(uint64_t notify_id, uint64_t cookie,
                   uint64_t notifier_id, bufferlist& bl) override;
    // 仍能反查到脚本时请求刷新缓存，并重建该脚本的监听。
    void handle_error(uint64_t cookie, int err) override;

    // DoutPrefixProvider iterface
    CephContext* get_cct() const override;
    unsigned get_subsys() const override;
    std::ostream& gen_prefix(std::ostream& out) const override;
  };

  // 通过固定的驱动指针读写站点系统对象。
  RadosStore* const store;
  // 取区域日志池存放脚本，未配置时脚本访问有空池分支。
  rgw_pool pool;
  // 包列表监听借用生命周期池上下文。
  librados::IoCtx& ioctx;
  // 通过脚本所在池注册各脚本的监听。
  librados::IoCtx ioctx_scripts;
  // 保留包列表回调实例，供底层监听引用。
  PackagesWatcher packages_watcher;
  // 脚本监听共用此回调，具体对象由句柄区分。
  ScriptsWatcher scripts_watcher;
  // 将重载状态按通知编号和监听凭据回送。
  void ack_reload(const DoutPrefixProvider* dpp, uint64_t notify_id, uint64_t cookie, int reload_status);
  // 校验凭据后执行本节点的包重载流程并应答。
  void handle_reload_notify(const DoutPrefixProvider* dpp, optional_yield y, uint64_t notify_id, uint64_t cookie);
  // 向发起脚本变更的节点确认通知处理结果。
  void ack_script_update(const DoutPrefixProvider* dpp, uint64_t notify_id, uint64_t cookie, int reload_status);
  // 反查脚本并通知后台刷新后即应答，不能据此判断字节码已生成。
  void handle_script_update_notify(const DoutPrefixProvider* dpp, optional_yield y, uint64_t notify_id, uint64_t cookie);
  // 源码写入成功后通知该对象的监听者刷新缓存。
  int notify_script_update(const DoutPrefixProvider *dpp, const std::string& script_oid, optional_yield y);
  // 持共享锁按脚本名查找，零表示未登记。
  uint64_t get_watch_handle_for_script(const std::string& script_oid);
  // 回调按句柄反查对象名，映射已删除时返回空串。
  std::string get_script_for_watch_handle(uint64_t handle);

  // 单独保存包列表的监听句柄，零表示无需注销。
  uint64_t watch_handle = 0;
  // 用脚本对象名查找注销监听所需的句柄。
  std::map<std::string, uint64_t> script_watches;
  // 用通知携带的句柄定位需刷新的脚本。
  std::map<uint64_t, std::string> reverse_script_watches;
  // 查询持共享锁，增删两张表持独占锁，远端注册和注销在锁外执行。
  std::shared_mutex watch_mutex;

public:
  // 绑定包路径和两类监听器，配置了脚本池才初始化其上下文。
  RadosLuaManager(RadosStore* _s, const std::string& _luarocks_path);
  // 默认析构不会代替调用方发起取消监听。
  ~RadosLuaManager() override = default;

  // To be used by the radosgw-admin process
  int get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script) override;
  // To be used by the radosgw process
  // 优先返回缓存字节码，未命中则读源码并请求后台更新，监听失败仍可返回源码。
  std::tuple<rgw::lua::LuaCodeType, int> get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) override;
  // 先保存源码再广播更新，通知报错时源码可能已经写入。
  int put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script) override;
  // 删除脚本时把对象已不存在视为成功。
  int del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) override;
  // 将指定包加入允许加载的包集合。
  int add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 从允许列表移除包，运行节点另经重载更新。
  int remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 读取共享允许列表，供重载时选择包。
  int list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages) override;
  // 向监听包列表的节点发送重载通知并收集应答。
  int reload_packages(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 先确保共享列表对象存在，再注册重载监听。
  int watch_reload(const DoutPrefixProvider* dpp);
  // 未登记句柄时直接成功，否则向存储端撤销监听。
  int unwatch_reload(const DoutPrefixProvider* dpp);
  // 后台缓存启用且未查到句柄时注册监听，成功后更新双向映射。
  int watch_script(const DoutPrefixProvider* dpp, const std::string& script_oid);
  // 远端注销成功或已不存在时删除两张表中的对应记录。
  int unwatch_script(const DoutPrefixProvider* dpp, const std::string& script_oid);

};

// 将角色资料的读写接入区域系统对象和元数据日志。
class RadosRole : public RGWRole {
  // 借用驱动选择区域参数及角色存储服务。
  RadosStore* store;
public:
  // 创建角色时把名称、作用域、信任策略及会话限制交给基类保存。
  RadosRole(RadosStore* _store, std::string name,
          std::string tenant,
          rgw_account_id account_id,
          std::string path,
          std::string trust_policy,
          std::string description,
          std::string max_session_duration,
          std::multimap<std::string,std::string> tags)
    : RGWRole(name, tenant, std::move(account_id), path, trust_policy, std::move(description), max_session_duration, tags), store(_store) {}
  // 已知角色标识时可跳过名称解析。
  RadosRole(RadosStore* _store, std::string id) : RGWRole(id), store(_store) {}
  // 用已有角色资料构造句柄，保留其中的版本跟踪信息。
  RadosRole(RadosStore* _store, const RGWRoleInfo& info) : RGWRole(info), store(_store) {}
  // 允许先绑定后端，再填充角色查询条件。
  RadosRole(RadosStore* _store) : store(_store) {}
  // 销毁角色句柄不删除已保存的角色。
  ~RadosRole() = default;

  // 在租户和账户范围内按名称加载，记录修改时间和版本。
  int load_by_name(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 按角色唯一标识直接读取资料和版本。
  int load_by_id(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 带版本保存角色，独占模式用于拒绝同名覆盖。
  int store_info(const DoutPrefixProvider *dpp, bool exclusive, optional_yield y) override;
  // 按租户、账户及名称定位角色，委托底层维护删除记录。
  int delete_obj(const DoutPrefixProvider *dpp, optional_yield y) override;
};

}} // namespace rgw::sal
