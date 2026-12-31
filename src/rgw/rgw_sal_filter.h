// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_sal.h"
#include "rgw_role.h"

namespace rgw { namespace sal {

// 放置层包装器沿用下层的迁移和回读策略。
class FilterPlacementTier : public PlacementTier {
protected:
  // 独占查询所得的放置层，返回的配置引用依赖它存活。
  std::unique_ptr<PlacementTier> next;

public:
  // 接管下层结果，后续查询要求它有效。
  FilterPlacementTier(std::unique_ptr<PlacementTier> _next) : next(std::move(_next)) {}
  // 包装器析构时一并释放放置层。
  virtual ~FilterPlacementTier() = default;

  // 返回下层配置中的分层类型名。
  virtual const std::string& get_tier_type() override { return next->get_tier_type(); }
  // 查询目标是否使用 S3 分层协议。
  virtual bool is_tier_type_s3() { return next->is_tier_type_s3(); }
  // 获取规则实际指向的存储类别。
  virtual const std::string& get_storage_class() override { return next->get_storage_class(); }
  // 迁移后是否保留本地头对象由目标层决定。
  virtual bool retain_head_object() override { return next->retain_head_object(); }
  // 查询迁移策略是否保留当前版本。
  virtual bool retain_current_version() override { return next->retain_current_version(); }
  // 检查读请求能否触发从云端取回。
  virtual bool allow_read_through() { return next->allow_read_through(); }
  // 返回读穿恢复后临时副本的保留天数。
  virtual uint64_t get_read_through_restore_days() { return next->get_read_through_restore_days(); }

  /* Internal to Filters */
  // 仅借出下一层指针供迁移接口使用。
  PlacementTier* get_next() { return next.get(); }
};

// 在区域组边界包装查出的区域和放置层。
class FilterZoneGroup : public ZoneGroup {
protected:
  // 区域组配置由下层句柄持有。
  std::unique_ptr<ZoneGroup> next;

public:
  // 将查询或克隆得到的组交给包装器管理。
  FilterZoneGroup(std::unique_ptr<ZoneGroup> _next) : next(std::move(_next)) {}
  // 释放组句柄后不再能借用其配置引用。
  virtual ~FilterZoneGroup() = default;
  // 取区域组的稳定标识。
  virtual const std::string& get_id() const override
    { return next->get_id(); }
  // 查询区域组的配置名称。
  virtual const std::string& get_name() const override
    { return next->get_name(); }
  // 沿用下层对区域组字符串的匹配规则及返回码。
  virtual int equals(const std::string& other_zonegroup) const override
    { return next->equals(other_zonegroup); }
  // 在组内检查给定的放置目标。
  virtual bool placement_target_exists(std::string& target) const override
    { return next->placement_target_exists(target); }
  // 判断本组是否承担主区域组职责。
  virtual bool is_master_zonegroup() const override
    { return next->is_master_zonegroup(); }
  // 返回对外接口使用的区域组名称。
  virtual const std::string& get_api_name() const override
    { return next->get_api_name(); }
  // 将配置的放置目标名称写入调用方集合。
  virtual void get_placement_target_names(std::set<std::string>& names) const override
    { next->get_placement_target_names(names); }
  // 未显式选择目标时可查询默认放置名。
  virtual const std::string& get_default_placement_name() const override
    { return next->get_default_placement_name(); }
  // 获取本组用于请求路由的主机名。
  virtual int get_hostnames(std::list<std::string>& names) const override
    { return next->get_hostnames(names); }
  // 单独获取静态网站请求使用的主机名。
  virtual int get_s3website_hostnames(std::list<std::string>& names) const override
    { return next->get_s3website_hostnames(names); }
  // 返回本组所含区域数量。
  virtual int get_zone_count() const override
    { return next->get_zone_count(); }
  // 按放置规则查层，仅返回零时替换输出句柄。
  virtual int get_placement_tier(const rgw_placement_rule& rule, std::unique_ptr<PlacementTier>* tier) override;
  // 按区域编号查找，负值时保留原输出。
  virtual int get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone) override;
  // 按名称解析区域，成功时返回带区域组包装的句柄。
  virtual int get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone) override;
  // 枚举结果是区域编号，详情需要另行查找。
  virtual int list_zones(std::list<std::string>& zone_ids) override
    { return next->list_zones(zone_ids); }
  // 克隆后仍通过过滤接口查询区域组。
  virtual std::unique_ptr<ZoneGroup> clone() override {
    // 先由具体实现复制区域组句柄。
    std::unique_ptr<ZoneGroup> nzg = next->clone();
    // 让新包装器独占副本，避免依赖原包装器。
    return std::make_unique<FilterZoneGroup>(std::move(nzg));
  }
};

// 区域包装器同时保存一份可供借用的区域组。
class FilterZone : public Zone {
protected:
  // 下层区域提供身份和运行配置。
  std::unique_ptr<Zone> next;
private:
  // 区域组副本由本区域包装器管理。
  std::unique_ptr<ZoneGroup> group;

public:
  // 接收有效区域后立即准备其所属组。
  FilterZone(std::unique_ptr<Zone> _next) : next(std::move(_next))
  {
    // 克隆借来的组再包装，使返回的组引用具有稳定归属。
    group = std::make_unique<FilterZoneGroup>(next->get_zonegroup().clone());
  }
  // 区域和组的句柄随包装器释放。
  virtual ~FilterZone() = default;

  // 复制区域时也会重新建立所属组包装。
  virtual std::unique_ptr<Zone> clone() override {
    // 由下层决定区域副本如何创建。
    std::unique_ptr<Zone> nz = next->clone();
    // 新区域独立持有刚取得的副本。
    return std::make_unique<FilterZone>(std::move(nz));
  }
  // 返回构造时包装的区域组引用。
  virtual ZoneGroup& get_zonegroup() override {
      return *group.get();
  }
  // 获取当前区域标识供跨区操作使用。
  virtual const std::string& get_id() override {
      return next->get_id();
  }
  // 返回当前区域的配置名称。
  virtual const std::string& get_name() const override {
      return next->get_name();
  }
  // 下层判定本区域能否接受写入。
  virtual bool is_writeable() override {
      return next->is_writeable();
  }
  // 以返回值指示是否提供了重定向端点。
  virtual bool get_redirect_endpoint(std::string* endpoint) override {
      return next->get_redirect_endpoint(endpoint);
  }
  // 查询本区域所用配置周期的标识。
  virtual const std::string& get_current_period_id() override {
      return next->get_current_period_id();
  }
  // 借用区域间请求使用的系统凭据。
  virtual const RGWAccessKey& get_system_key() override {
      return next->get_system_key();
  }
  // 读取区域所属域的名称。
  virtual const std::string& get_realm_name() override {
      return next->get_realm_name();
  }
  // 获取所属域标识供配置关联。
  virtual const std::string& get_realm_id() override {
      return next->get_realm_id();
  }
  // 返回借用的区域分层类型视图。
  virtual const std::string_view get_tier_type() override {
      return next->get_tier_type();
  }
  // 取得本区域的同步策略处理器引用。
  virtual RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override {
    return next->get_sync_policy_handler();
  }
};

// 在驱动边界转换句柄，数据和索引仍由下层存储实现处理。
class FilterDriver : public Driver {
protected:
  // 指向已创建的下一层驱动，此裸指针不负责释放。
  Driver* next;
private:
  // 保存初始化时复制的区域，供请求借用。
  std::unique_ptr<FilterZone> zone;

public:
  // 构造只关联下一层，区域要等初始化后才能使用。
  FilterDriver(Driver* _next) : next(_next) {}
  // 默认析构释放本层区域包装，不删除下层驱动。
  virtual ~FilterDriver() = default;

  // 要求下层已能提供当前区域。
  virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp) override;
  // 名称包含被包装驱动，便于识别过滤层次。
  virtual const std::string get_name() const override;
  // 获取实际存储集群的标识。
  virtual std::string get_cluster_id(const DoutPrefixProvider* dpp,
				     optional_yield y) override;
  // 按用户键创建句柄，加载资料另有接口。
  virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
  // 访问密钥查询返回零时才交付用户，签名校验由认证流程完成。
  virtual int get_user_by_access_key(const DoutPrefixProvider* dpp, const
				     std::string& key, optional_yield y,
				     std::unique_ptr<User>* user) override;
  // 邮箱查找失败不覆盖调用方的用户句柄。
  virtual int get_user_by_email(const DoutPrefixProvider* dpp, const
				std::string& email, optional_yield y,
				std::unique_ptr<User>* user) override;
  // 按 Swift 用户标识查找外层用户句柄。
  virtual int get_user_by_swift(const DoutPrefixProvider* dpp, const
				std::string& user_str, optional_yield y,
				std::unique_ptr<User>* user) override;

  // 按账户编号加载资料、属性和版本。
  int load_account_by_id(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view id,
                         RGWAccountInfo& info,
                         Attrs& attrs,
                         RGWObjVersionTracker& objv) override;
  // 名称查询以租户限定账户范围。
  int load_account_by_name(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::string_view name,
                           RGWAccountInfo& info,
                           Attrs& attrs,
                           RGWObjVersionTracker& objv) override;
  // 邮箱查询同时取得可供条件更新的账户版本。
  int load_account_by_email(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view email,
                            RGWAccountInfo& info,
                            Attrs& attrs,
                            RGWObjVersionTracker& objv) override;
  // 账户写入可要求独占创建，更新时可携带旧资料。
  int store_account(const DoutPrefixProvider* dpp,
                    optional_yield y, bool exclusive,
                    const RGWAccountInfo& info,
                    const RGWAccountInfo* old_info,
                    const Attrs& attrs,
                    RGWObjVersionTracker& objv) override;
  // 删除账户时传入待核对的版本。
  int delete_account(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     const RGWAccountInfo& info,
                     RGWObjVersionTracker& objv) override;

  // 同步读取所有者用量和最近同步、更新时间。
  int load_stats(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 const rgw_owner& owner,
                 RGWStorageStats& stats,
                 ceph::real_time& last_synced,
                 ceph::real_time& last_updated) override;
  // 异步接口交出回调引用，返回码与统计结果分开传递。
  int load_stats_async(const DoutPrefixProvider* dpp,
                       const rgw_owner& owner,
                       boost::intrusive_ptr<ReadStatsCB> cb) override;
  // 仅重置指定所有者的统计。
  int reset_stats(const DoutPrefixProvider *dpp,
                  optional_yield y,
                  const rgw_owner& owner) override;
  // 将统计刷新收尾交给持有统计状态的下层。
  int complete_flush_stats(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           const rgw_owner& owner) override;
  // 邮箱解析为所有者标识，无需构造用户句柄。
  int load_owner_by_email(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view email,
                          rgw_owner& owner) override;
  // 读取指定账户的角色总数。
  int count_account_roles(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view account_id,
                          uint32_t& count) override;
  // 用路径前缀、续查标记和页长限制角色列表。
  int list_account_roles(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view account_id,
                         std::string_view path_prefix,
                         std::string_view marker,
                         uint32_t max_items,
                         RoleList& listing) override;
  // 在账户和租户范围内查找具名用户。
  int load_account_user_by_name(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view account_id,
                                std::string_view tenant,
                                std::string_view username,
                                std::unique_ptr<User>* user) override;
  // 只求用户数时无需枚举整页资料。
  int count_account_users(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view account_id,
                          uint32_t& count) override;
  // 按账户、租户及路径分页读取用户。
  int list_account_users(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view account_id,
                         std::string_view tenant,
                         std::string_view path_prefix,
                         std::string_view marker,
                         uint32_t max_items,
                         UserList& listing) override;

  // 通过组编号读取组资料和版本。
  int load_group_by_id(const DoutPrefixProvider* dpp,
                       optional_yield y,
                       std::string_view id,
                       RGWGroupInfo& info, Attrs& attrs,
                       RGWObjVersionTracker& objv) override;
  // 组名在账户范围内解析。
  int load_group_by_name(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view account_id,
                         std::string_view name,
                         RGWGroupInfo& info, Attrs& attrs,
                         RGWObjVersionTracker& objv) override;
  // 保留独占创建选项和变更前的组信息。
  int store_group(const DoutPrefixProvider* dpp, optional_yield y,
                  const RGWGroupInfo& info, const Attrs& attrs,
                  RGWObjVersionTracker& objv, bool exclusive,
                  const RGWGroupInfo* old_info) override;
  // 按组资料及其版本请求删除。
  int remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                   const RGWGroupInfo& info,
                   RGWObjVersionTracker& objv) override;
  // 分页列出指定租户内的组成员。
  int list_group_users(const DoutPrefixProvider* dpp,
                       optional_yield y,
                       std::string_view tenant,
                       std::string_view id,
                       std::string_view marker,
                       uint32_t max_items,
                       UserList& listing) override;
  // 获取账户下的用户组数量。
  int count_account_groups(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view account_id,
                           uint32_t& count) override;
  // 按路径筛选账户的用户组并支持续查。
  int list_account_groups(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view account_id,
                          std::string_view path_prefix,
                          std::string_view marker,
                          uint32_t max_items,
                          GroupList& listing) override;

  // 仅凭对象键取得包装句柄，尚未关联外层桶。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
  // 根据已有桶资料构造句柄，省去按键加载步骤。
  std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i) override;
  // 加载桶即使失败也可能写回包装器，使用前必须检查返回码。
  int load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                  std::unique_ptr<Bucket>* bucket, optional_yield y) override;
  // 按所有者和租户枚举桶，可选择是否附带统计。
  int list_buckets(const DoutPrefixProvider* dpp,
                   const rgw_owner& owner, const std::string& tenant,
                   const std::string& marker, const std::string& end_marker,
                   uint64_t max, bool need_stats, BucketList& buckets,
                   optional_yield y) override;

  // 判断当前站点是否承担元数据主站职责。
  virtual bool is_meta_master() override;
  // 借出初始化时保存的区域，使用期不能超过驱动。
  virtual Zone* get_zone() override { return zone.get(); }
  // 把给定编号转换为包含区域信息的标识。
  virtual std::string zone_unique_id(uint64_t unique_num) override;
  // 由后端生成事务使用的区域标识串。
  virtual std::string zone_unique_trans_id(const uint64_t unique_num) override;
  // 根据编号加载并包装区域组。
  virtual int get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zonegroup) override;
  // 由驱动列举全部区域编号，无需逐个创建句柄。
  virtual int list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids) override {
    return next->list_all_zones(dpp, zone_ids);
  }
  // 将集群容量等统计写入调用方结构。
  virtual int cluster_stat(RGWClusterStat& stats) override;
  // 返回本层包装的生命周期操作入口。
  virtual std::unique_ptr<Lifecycle> get_lifecycle(void) override;
  // 为云端恢复任务创建独立的操作入口。
  virtual std::unique_ptr<Restore> get_restore(void) override;
  // 按下层的布尔结果报告过期对象处理情况。
  virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) override;

  // 从请求状态构造单个事件的通知，允许另指定对象名。
  virtual std::unique_ptr<Notification> get_notification(rgw::sal::Object* obj,
				 rgw::sal::Object* src_obj, struct req_state* s,
				 rgw::notify::EventType event_type, optional_yield y,
				 const std::string* object_name=nullptr) override;
  // 无请求状态时显式传入事件列表、桶和请求身份。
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

  // 按租户读取旧版主题集合及版本。
  int read_topics(const std::string& tenant, rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
      optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->read_topics(tenant, topics, objv_tracker, y, dpp);
  }
  // 只探测旧版主题集合的状态。
  int stat_topics_v1(const std::string& tenant, optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->stat_topics_v1(tenant, y, dpp);
  }
  // 整体写回旧版主题，保留版本检查参数。
  int write_topics(const std::string& tenant, const rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
      optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->write_topics(tenant, topics, objv_tracker, y, dpp);
  }
  // 移除租户级主题集合，错误原样上返。
  int remove_topics(const std::string& tenant, RGWObjVersionTracker* objv_tracker, 
      optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->remove_topics(tenant, objv_tracker, y, dpp);
  }
  // 新版读取以租户和单个主题名定位。
  int read_topic_v2(const std::string& topic_name,
                    const std::string& tenant,
                    rgw_pubsub_topic& topic,
                    RGWObjVersionTracker* objv_tracker,
                    optional_yield y,
                    const DoutPrefixProvider* dpp) override {
    return next->read_topic_v2(topic_name, tenant, topic, objv_tracker, y, dpp);
  }
  // 新版单主题写入可要求独占创建。
  int write_topic_v2(const rgw_pubsub_topic& topic, bool exclusive,
                     RGWObjVersionTracker& objv_tracker,
                     optional_yield y,
                     const DoutPrefixProvider* dpp) override {
    return next->write_topic_v2(topic, exclusive, objv_tracker, y, dpp);
  }
  // 删除单个主题时使用其版本跟踪器。
  int remove_topic_v2(const std::string& topic_name,
                      const std::string& tenant,
                      RGWObjVersionTracker& objv_tracker,
                      optional_yield y,
                      const DoutPrefixProvider* dpp) override {
    return next->remove_topic_v2(topic_name, tenant, objv_tracker, y, dpp);
  }
  // 从指定标记起分页列举账户主题。
  int list_account_topics(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view account_id,
                          std::string_view marker,
                          uint32_t max_items,
                          TopicList& listing) override {
    return next->list_account_topics(dpp, y, account_id, marker,
                                     max_items, listing);
  }
  // 请求建立持久通知使用的主题队列。
  int add_persistent_topic(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           const std::string& topic_queue) override;
  // 请求移除指定的持久通知队列。
  int remove_persistent_topic(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              const std::string& topic_queue) override;
  // 标志为真时添加桶关联，为假时移除。
  int update_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                  const std::string& bucket_key,
                                  bool add_mapping,
                                  optional_yield y,
                                  const DoutPrefixProvider* dpp) override {
    return next->update_bucket_topic_mapping(topic, bucket_key, add_mapping, y,
                                             dpp);
  }
  // 从给定主题集合批量解除同一个桶的关联。
  int remove_bucket_mapping_from_topics(
      const rgw_pubsub_bucket_topics& bucket_topics,
      const std::string& bucket_key,
      optional_yield y,
      const DoutPrefixProvider* dpp) override {
    return next->remove_bucket_mapping_from_topics(bucket_topics, bucket_key, y,
                                                   dpp);
  }
  // 反查与主题关联的桶键集合。
  int get_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                               std::set<std::string>& bucket_keys,
                               optional_yield y,
                               const DoutPrefixProvider* dpp) override {
    return next->get_bucket_topic_mapping(topic, bucket_keys, y, dpp);
  }
  // 借用后台生命周期服务，与任务存储接口分开。
  virtual RGWLC* get_rgwlc(void) override;
  // 获取实际运行恢复任务的服务指针。
  virtual rgw::restore::Restore* get_rgwrestore(void) override;
  // 共享下层协程管理器注册表。
  virtual RGWCoroutinesManagerRegistry* get_cr_registry() override;

  // 以用户和桶为键批量记录用量。
  virtual int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket,
			RGWUsageBatch>& usage_info, optional_yield y) override;
  // 将操作记录缓冲交给下层日志存储。
  virtual int log_op(const DoutPrefixProvider *dpp, std::string& oid,
		     bufferlist& bl) override;
  // 通过下层发布服务类型及元数据。
  virtual int register_to_service_map(const DoutPrefixProvider *dpp, const
				      std::string& daemon_type,
				      const std::map<std::string,
				      std::string>& meta) override;
  // 读出驱动提供的配额配置。
  virtual void get_quota(RGWQuota& quota) override;
  // 分别取得桶、用户、账户和匿名请求的限速设置。
  virtual void get_ratelimit(
      RGWRateLimitInfo& bucket_ratelimit,
      RGWRateLimitInfo& user_ratelimit,
      RGWRateLimitInfo& account_ratelimit,
      RGWRateLimitInfo& anon_ratelimit) override;
  // 同一启用标志作用于给定的一组桶。
  virtual int set_buckets_enabled(const DoutPrefixProvider* dpp,
				  std::vector<rgw_bucket>& buckets,
				  bool enabled, optional_yield y) override;
  // 从下层取得请求编号，保持原有生成规则。
  virtual uint64_t get_new_req_id() override;
  // 按可选区域和桶限定同步策略的查询范围。
  virtual int get_sync_policy_handler(const DoutPrefixProvider* dpp,
				      std::optional<rgw_zone_id> zone,
				      std::optional<rgw_bucket> bucket,
				      RGWBucketSyncPolicyHandlerRef* phandler,
				      optional_yield y) override;
  // 借用与来源区域对应的数据同步管理器。
  virtual RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone) override;
  // 通知指定元数据分片继续同步，返回时不保证已追平。
  virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) override;
  // 按来源区域唤醒有数据变更的分片。
  virtual void wakeup_data_sync_shards(const DoutPrefixProvider *dpp,
				       const rgw_zone_id& source_zone,
				       boost::container::flat_map<int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids) override;
  // 请求清空用量记录，不限定某个所有者。
  virtual int clear_usage(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 在时间窗口内分页读取全部用量，迭代器保留进度。
  virtual int read_all_usage(const DoutPrefixProvider *dpp,
			     uint64_t start_epoch, uint64_t end_epoch,
			     uint32_t max_entries, bool* is_truncated,
			     RGWUsageIter& usage_iter,
			     std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  // 只裁剪指定时间范围内的用量记录。
  virtual int trim_all_usage(const DoutPrefixProvider *dpp,
			     uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
  // 按配置键读取二进制值。
  virtual int get_config_key_val(std::string name, bufferlist* bl) override;
  // 创建元数据枚举句柄，允许从已有标记继续。
  virtual int meta_list_keys_init(const DoutPrefixProvider *dpp,
				  const std::string& section,
				  const std::string& marker,
				  void** phandle) override;
  // 取下一页并通过截断标志提示是否还有结果。
  virtual int meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle,
				  int max, std::list<std::string>& keys,
				  bool* truncated) override;
  // 枚举结束时将不透明句柄交还创建它的后端。
  virtual void meta_list_keys_complete(void* handle) override;
  // 在释放枚举句柄前读取续查标记。
  virtual std::string meta_get_marker(void* handle) override;
  // 按元数据键发起删除。
  virtual int meta_remove(const DoutPrefixProvider* dpp,
			  std::string& metadata_key, optional_yield y) override;
  // 借用下层已选择的同步模块引用。
  virtual const RGWSyncModuleInstanceRef& get_sync_module() override;
  // 主机身份由实际驱动提供。
  virtual std::string get_host_id() override { return next->get_host_id(); }
  // 按依赖工具路径创建脚本管理器。
  virtual std::unique_ptr<LuaManager> get_lua_manager(const std::string& luarocks_path) override;
  // 用角色名称、归属、信任策略和可选标签构造角色。
  virtual std::unique_ptr<RGWRole> get_role(std::string name,
					    std::string tenant,
					    rgw_account_id account_id,
					    std::string path="",
					    std::string trust_policy="",
					    std::string description="",
					    std::string max_session_duration_str="",
                std::multimap<std::string,std::string> tags={}) override;
  // 已知角色编号时直接按编号获取句柄。
  virtual std::unique_ptr<RGWRole> get_role(std::string id) override;
  // 使用已加载的角色资料构造句柄。
  virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) override;
  // 租户角色列表支持路径筛选与标记续查。
  virtual int list_roles(const DoutPrefixProvider *dpp,
			 optional_yield y,
			 const std::string& tenant,
			 const std::string& path_prefix,
			 const std::string& marker,
			 uint32_t max_items,
			 RoleList& listing) override;
  // 保存身份提供方时保留独占选项和版本检查。
  int store_oidc_provider(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          const RGWOIDCProviderInfo& info,
                          bool exclusive,
                          RGWObjVersionTracker* objv_tracker) override;
  // 在租户内按地址加载身份提供方资料。
  int load_oidc_provider(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view tenant,
                         std::string_view url,
                         RGWOIDCProviderInfo& info,
                         RGWObjVersionTracker* objv_tracker) override;
  // 以租户和地址确定删除目标。
  int delete_oidc_provider(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::string_view url) override;
  // 列举指定租户已配置的身份提供方。
  int get_oidc_providers(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view tenant,
                         std::vector<RGWOIDCProviderInfo>& providers) override;
  // 追加写传入字节位置，原计费长度通过指针回传。
  virtual std::unique_ptr<Writer> get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule
				  *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size) override;
  // 普通写入以实例已选定的对象、尾部放置规则和请求标记创建写入器。
  virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag) override;

  // 按放置规则读取压缩算法配置。
  virtual const std::string& get_compression_type(const rgw_placement_rule& rule) override;
  // 由存储驱动判断目标规则是否可用。
  virtual bool valid_placement(const rgw_placement_rule& rule) override;
  // 向量桶直接使用下层返回的句柄，此处没有普通桶的包装步骤。
  int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                          std::unique_ptr<VectorBucket>* bucket, optional_yield y) override {
    return next->load_vector_bucket(dpp, b, bucket, y);
  }
  // 在指定命名空间内按标记范围分页列出向量桶。
  int list_vector_buckets(const DoutPrefixProvider* dpp,
                           const rgw_owner& owner, const std::string& ns,
                           const std::string& marker, const std::string& end_marker,
                           uint64_t max, BucketList& buckets,
                           optional_yield y) override {
    return next->list_vector_buckets(dpp, owner, ns, marker,
                                     end_marker, max, buckets, y);
  }

  // 停止请求直接传给下一层驱动。
  virtual void shutdown(void) override { next->shutdown(); };

  // 由下一层执行驱动资源收尾。
  virtual void finalize(void) override;

  // 借用存储驱动的运行上下文。
  virtual CephContext* ctx(void) override;

  // 将管理接口的注册交给下层驱动。
  virtual void register_admin_apis(RGWRESTMgr* mgr) override {
      return next->register_admin_apis(mgr);
  }
};

// 用户包装器共享下层的身份和属性状态。
class FilterUser : public User {
protected:
  // 持有具体用户句柄，所有资料引用均借自它。
  std::unique_ptr<User> next;

public:
  // 接管驱动查得或新建的用户。
  FilterUser(std::unique_ptr<User> _next) : next(std::move(_next)) {}
  // 复制时克隆下层用户，避免两个包装器争用所有权。
  FilterUser(FilterUser& u) : next(u.next->clone()) {};
  // 析构只释放用户句柄，不发起删除。
  virtual ~FilterUser() = default;

  // 克隆结果继续提供过滤层的用户接口。
  virtual std::unique_ptr<User> clone() override {
    // 使用复制构造使下层也产生独立句柄。
    return std::make_unique<FilterUser>(*this);
  }
  // 显示名引用可直接修改下层资料。
  virtual std::string& get_display_name() override { return next->get_display_name(); }
  // 获取复合用户键中的租户。
  virtual const std::string& get_tenant() override { return next->get_tenant(); }
  // 设置租户会改变后续用户查找的范围。
  virtual void set_tenant(std::string& _t) override { next->set_tenant(_t); }
  // 读取当前身份所属的命名空间。
  virtual const std::string& get_ns() override { return next->get_ns(); }
  // 将命名空间更新传递到实际用户键。
  virtual void set_ns(std::string& _ns) override { next->set_ns(_ns); }
  // 清除命名空间以解除这一身份限定。
  virtual void clear_ns() override { next->clear_ns(); }
  // 借用包含租户信息的完整用户标识。
  virtual const rgw_user& get_id() const override { return next->get_id(); }
  // 查询下层记录的用户类型码。
  virtual uint32_t get_type() const override { return next->get_type(); }
  // 取得允许创建的桶数上限。
  virtual int32_t get_max_buckets() const override { return next->get_max_buckets(); }
  // 更改用户资料中的建桶限制。
  virtual void set_max_buckets(int32_t _max_buckets) override { return next->set_max_buckets(_max_buckets); }
  // 将用户配额参数交给下层资料实现。
  virtual void set_info(RGWQuotaInfo& _quota) override { return next->set_info(_quota); }
  // 读取授权检查所需的能力集合。
  virtual const RGWUserCaps& get_caps() const override { return next->get_caps(); }
  // 版本检查与实际用户读写共用同一跟踪器。
  virtual RGWObjVersionTracker& get_version_tracker() override {
    return next->get_version_tracker();
  }
  // 借用下层扩展属性表进行编辑。
  virtual Attrs& get_attrs() override { return next->get_attrs(); }
  // 替换句柄中的属性，持久化另有接口。
  virtual void set_attrs(Attrs& _attrs) override { next->set_attrs(_attrs); }
  // 检查用户标识是否为空，不查询存储。
  virtual bool empty() const override { return next->empty(); }
  // 请求加载用户的扩展属性。
  virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 合并变更并写回用户属性，返回后端状态。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs&
				    new_attrs, optional_yield y) override;
  // 在时间范围内分页读取用户用量。
  virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			 uint64_t end_epoch, uint32_t max_entries,
			 bool* is_truncated, RGWUsageIter& usage_iter,
			 std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
  // 按时间区间裁剪当前用户的用量。
  virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			 uint64_t end_epoch, optional_yield y) override;

  // 按已绑定身份载入完整用户资料。
  virtual int load_user(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 可请求独占写入并提供旧资料指针。
  virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y, bool
			 exclusive, RGWUserInfo* old_info = nullptr) override;
  // 删除当前句柄指向的用户记录。
  virtual int remove_user(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 调用状态与多因素验证是否通过分别返回。
  virtual int verify_mfa(const std::string& mfa_str, bool* verified,
			 const DoutPrefixProvider* dpp, optional_yield y) override;
  // 枚举当前用户所属的组并支持续查。
  int list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                  std::string_view marker, uint32_t max_items,
                  GroupList& listing) override;

  // 借用可写资料供上层准备用户变更。
  RGWUserInfo& get_info() override { return next->get_info(); }
  // 只读路径直接查看下层资料。
  const RGWUserInfo& get_info() const override { return next->get_info(); }
  virtual void print(std::ostream& out) const override { return next->print(out); }

  /* Internal to Filters */
  // 过滤器内部借用被包装用户，调用方不可释放。
  User* get_next() { return next.get(); }
};

// 桶包装器将对象与上传句柄重新关联到本层桶。
class FilterBucket : public Bucket {
protected:
  // 实际桶状态及索引操作由下层句柄承载。
  std::unique_ptr<Bucket> next;

public:

  // 接管下层桶，加载成功与否仍须看工厂返回码。
  FilterBucket(std::unique_ptr<Bucket> _next) : next(std::move(_next)) {}
  // 依赖本桶的对象在桶释放后不能再借用它。
  virtual ~FilterBucket() = default;

  // 取得已绑定当前桶的过滤对象。
  virtual std::unique_ptr<Object> get_object(const rgw_obj_key& key) override;
  // 按列举参数取得一页桶条目，区别于直接读取正文。
  virtual int list(const DoutPrefixProvider* dpp, ListParams&, int,
		   ListResults&, optional_yield y) override;
  // 借用桶级扩展属性。
  virtual Attrs& get_attrs(void) override { return next->get_attrs(); }
  // 将属性表传给下层句柄，不保证立即持久化。
  virtual int set_attrs(Attrs a) override { return next->set_attrs(a); }
  // 删除子项开关决定是否请求连同桶内对象一起删除。
  virtual int remove(const DoutPrefixProvider* dpp, bool delete_children,
		     optional_yield y) override;
  // 绕过垃圾回收时显式指定并发上限及是否维持索引一致。
  virtual int remove_bypass_gc(int concurrent_max, bool
			       keep_index_consistent,
			       optional_yield y, const
			       DoutPrefixProvider *dpp) override;
  // 访问下层桶的当前访问控制策略。
  virtual RGWAccessControlPolicy& get_acl(void) override { return next->get_acl(); }
  // 请求存储层设置桶访问控制策略。
  virtual int set_acl(const DoutPrefixProvider* dpp, RGWAccessControlPolicy& acl,
		      optional_yield y) override;

  // 按调用方准备的建桶参数创建桶。
  virtual int create(const DoutPrefixProvider* dpp,
		     const CreateParams& params,
		     optional_yield y) override;
  // 在已有句柄上加载桶资料。
  virtual int load_bucket(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 按索引布局代次和分片读取分类统计及版本。
  virtual int read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			 const bucket_index_layout_generation& idx_layout,
			 int shard_id, std::string* bucket_ver, std::string* master_ver,
			 std::map<RGWObjCategory, RGWStorageStats>& stats,
			 std::string* max_marker = nullptr,
			 bool* syncstopped = nullptr) override;
  // 异步统计通过引用计数回调交付结果。
  virtual int read_stats_async(const DoutPrefixProvider *dpp,
			       const bucket_index_layout_generation& idx_layout,
			       int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx) override;
  // 将桶用量同步到所有者统计。
  int sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                       RGWBucketEnt* ent) override;
  // 按传入对象数检查桶索引分片需求。
  int check_bucket_shards(const DoutPrefixProvider* dpp,
                          uint64_t num_objs, optional_yield y) override;
  // 以新所有者标识和显示名变更桶归属。
  virtual int chown(const DoutPrefixProvider* dpp,
                    const rgw_owner& new_owner,
                    const std::string& new_owner_name,
                    optional_yield y) override;
  // 写回桶资料时指定独占要求和修改时间。
  virtual int put_info(const DoutPrefixProvider* dpp, bool exclusive,
		       ceph::real_time mtime, optional_yield y) override;
  // 借用当前桶所有者的标识。
  virtual const rgw_owner& get_owner() const override;
  // 查询桶内是否有对象，返回值为操作状态。
  virtual int check_empty(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 以对象字节数检查配额，可要求只检查容量。
  virtual int check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota,
			  uint64_t obj_size, optional_yield y,
			  bool check_size_only = false) override;
  // 把新增属性合入桶资料并请求写回。
  virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp,
				    Attrs& new_attrs, optional_yield y) override;
  // 尝试刷新桶信息并传递修改时间指针。
  virtual int try_refresh_info(const DoutPrefixProvider* dpp,
			       ceph::real_time* pmtime, optional_yield y) override;
  // 按时间和分页游标读取桶用量。
  virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			 uint64_t end_epoch, uint32_t max_entries,
			 bool* is_truncated, RGWUsageIter& usage_iter,
			 std::map<rgw_user_bucket,
			 rgw_usage_log_entry>& usage) override;
  // 在当前桶内按时间范围裁剪用量。
  virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			 uint64_t end_epoch, optional_yield y) override;
  // 从桶索引解除指定键的关联，接口不负责删除正文。
  virtual int remove_objs_from_index(const DoutPrefixProvider *dpp,
				     std::list<rgw_obj_index_key>&
				     objs_to_unlink) override;
  virtual int check_index(const DoutPrefixProvider *dpp, optional_yield y,
			  std::map<RGWObjCategory, RGWStorageStats>&
			  existing_stats,
			  std::map<RGWObjCategory, RGWStorageStats>&
			  calculated_stats) override;
  // 请求后端重建当前桶的索引。
  virtual int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 为索引中未完成操作的标记设置超时。
  virtual int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout) override;
  // 清理指定桶实例，目标由当前句柄确定。
  virtual int purge_instance(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 此处判断桶标识是否为空，检查桶内容需另调接口。
  virtual bool empty() const override { return next->empty(); }
  // 借用当前桶的名称。
  virtual const std::string& get_name() const override { return next->get_name(); }
  // 取桶所处租户以区分同名桶。
  virtual const std::string& get_tenant() const override { return next->get_tenant(); }
  // 返回桶自身的标记，区别于分页续查标记。
  virtual const std::string& get_marker() const override { return next->get_marker(); }
  // 返回当前桶实例的编号。
  virtual const std::string& get_bucket_id() const override { return next->get_bucket_id(); }
  // 访问选择写入位置所需的桶放置规则。
  virtual rgw_placement_rule& get_placement_rule() override { return next->get_placement_rule(); }
  // 返回桶创建时间的可写引用。
  virtual ceph::real_time& get_creation_time() override { return next->get_creation_time(); }
  // 访问下层保存的最近修改时间。
  virtual ceph::real_time& get_modification_time() override { return next->get_modification_time(); }
  // 取得桶元数据版本供条件更新使用。
  virtual obj_version& get_version() override { return next->get_version(); }
  // 将版本记录同步给实际桶句柄。
  virtual void set_version(obj_version &ver) override { next->set_version(ver); }
  // 追加路径据此排除版本化桶，包括已暂停的桶。
  virtual bool versioned() override { return next->versioned(); }
  // 普通写入据此决定是否需要分配版本实例。
  virtual bool versioning_enabled() override { return next->versioning_enabled(); }

  // 克隆桶后仍经本层取得对象和上传句柄。
  virtual std::unique_ptr<Bucket> clone() override {
    // 用独立的下层桶副本构造新包装。
    return std::make_unique<FilterBucket>(next->clone());
  }

  // 按对象名及可选上传编号创建分段操作句柄。
  virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid,
				std::optional<std::string> upload_id=std::nullopt,
				ACLOwner owner={}, ceph::real_time mtime=real_clock::now()) override;
  // 分页列举进行中的上传，可同时返回公共前缀。
  virtual int list_multiparts(const DoutPrefixProvider *dpp,
			      const std::string& prefix,
			      std::string& marker,
			      const std::string& delim,
			      const int& max_uploads,
			      std::vector<std::unique_ptr<MultipartUpload>>& uploads,
			      std::map<std::string, bool> *common_prefixes,
			      bool *is_truncated, optional_yield y) override;
  // 请求中止当前桶内的分段上传。
  virtual int abort_multiparts(const DoutPrefixProvider* dpp,
			       CephContext* cct, optional_yield y) override;

  // 读取桶通知配置及对应版本。
  int read_topics(rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker, 
      optional_yield y, const DoutPrefixProvider *dpp) override { 
    return next->read_topics(notifications, objv_tracker, y, dpp); 
  }
  // 写入桶与主题的关联并携带版本条件。
  int write_topics(const rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* obj_tracker, 
      optional_yield y, const DoutPrefixProvider *dpp) override { 
    return next->write_topics(notifications, obj_tracker, y, dpp); 
  }
  // 删除桶通知配置，无需删除主题本身。
  int remove_topics(RGWObjVersionTracker* objv_tracker, 
      optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->remove_topics(objv_tracker, y, dpp);
  }
  // 按前缀查询桶日志当前使用的对象名。
  int get_logging_object_name(std::string& obj_name,
      const std::string& prefix,
      optional_yield y,
      const DoutPrefixProvider *dpp,
      RGWObjVersionTracker* objv_tracker) override {
    return next->get_logging_object_name(obj_name, prefix, y, dpp, objv_tracker);
  }
  // 设置日志目的对象并标明是否为新对象。
  int set_logging_object_name(const std::string& obj_name,
      const std::string& prefix,
      optional_yield y,
      const DoutPrefixProvider *dpp,
      bool new_obj,
      RGWObjVersionTracker* objv_track) override {
    return next->set_logging_object_name(obj_name, prefix, y, dpp, new_obj, objv_track);
  }
  // 移除前缀到日志对象名的映射。
  int remove_logging_object_name(const std::string& prefix,
      optional_yield y,
      const DoutPrefixProvider *dpp,
      RGWObjVersionTracker* objv_tracker) override {
    return next->remove_logging_object_name(prefix, y, dpp, objv_tracker);
  }
  // 允许异步提交日志对象，最近提交名称通过指针传递。
  int commit_logging_object(const std::string& obj_name, optional_yield y, const DoutPrefixProvider *dpp, const std::string& prefix, std::string* last_committed, bool async) override {
    return next->commit_logging_object(obj_name, y, dpp, prefix, last_committed, async);
  }
  // 按对象名及前缀删除日志对象。
  int remove_logging_object(const std::string& obj_name, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp) override {
    return next->remove_logging_object(obj_name, prefix, y, dpp);
  }
  // 写入单条桶日志，是否异步完成由调用者指定。
  int write_logging_object(const std::string& obj_name, const std::string& record, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp, bool async_completion) override {
    return next->write_logging_object(obj_name, record, prefix, y, dpp, async_completion);
  }

  // 直接借用下层的完整桶键。
  virtual rgw_bucket& get_key() override { return next->get_key(); }
  // 返回下层桶资料，包装器没有独立副本。
  virtual RGWBucketInfo& get_info() override { return next->get_info(); }

  // 基础过滤器忽略桶缓存提示，也不继续下传。
  virtual void set_cache_request() override {};

  virtual void print(std::ostream& out) const override { return next->print(out); }

  // 只委托左侧桶进行比较，右侧参数保持原有包装类型。
  virtual bool operator==(const Bucket& b) const override { return next->operator==(b); }
  // 不等判断独立调用下层运算符，未对相等结果取反。
  virtual bool operator!=(const Bucket& b) const override { return next->operator!=(b); }

  // 允许桶列表访问包装器持有的下层桶。
  friend class BucketList;

  /* Internal to Filters */
  // 供过滤层借出实际桶，所有权仍在包装器中。
  Bucket* get_next() { return next.get(); }
};

// 以本层桶维持外部关联，用下层对象执行存储操作。
class FilterObject : public Object {
protected:
  // 独占真正承接读写的对象句柄。
  std::unique_ptr<Object> next;
private:
  // 借用本层桶，按键直接构造时可为空。
  Bucket* bucket{nullptr};

public:

  // 读操作有独立参数，准备和读取阶段回传的字段不同。
  struct FilterReadOp : ReadOp {
    // 保留同一个后端读操作以复用准备结果。
    std::unique_ptr<ReadOp> next;

    // 接管对象工厂返回的读操作。
    FilterReadOp(std::unique_ptr<ReadOp> _next) : next(std::move(_next)) {}
    // 操作销毁时释放其后端读取状态。
    virtual ~FilterReadOp() = default;

    // 准备成功只回填段数、段偏移和完整对象长度。
    virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) override;
    // 按字节范围读入缓冲，保留下层非负返回值。
    virtual int read(int64_t ofs, int64_t end, bufferlist& bl, optional_yield y,
		     const DoutPrefixProvider* dpp) override;
    // 通过调用方回调分批交付指定范围的数据。
    virtual int iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end,
			RGWGetDataCB* cb, optional_yield y) override;
    // 从本次读操作中读取指定属性。
    virtual int get_attr(const DoutPrefixProvider* dpp, const char* name,
			 bufferlist& dest, optional_yield y) override;
  };

  // 删除操作在调用前传入参数，返回时单独复制结果。
  struct FilterDeleteOp : DeleteOp {
    // 持有实际执行版本判断和删除的操作。
    std::unique_ptr<DeleteOp> next;

    // 将删除操作的生命周期绑定到本层句柄。
    FilterDeleteOp(std::unique_ptr<DeleteOp> _next) : next(std::move(_next)) {}
    // 释放操作本身不会再次发起删除。
    virtual ~FilterDeleteOp() = default;

    // 删除结果即使在失败时也会复制，须同时检查返回码。
    virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;
  };

  // 由驱动按键创建时不绑定外层桶。
  FilterObject(std::unique_ptr<Object> _next) : next(std::move(_next)) {}
  // 桶工厂传入本层桶，同时交出已关联下层桶的对象。
  FilterObject(std::unique_ptr<Object> _next, Bucket* _bucket) :
			next(std::move(_next)), bucket(_bucket) {}
  // 复制对象时区分下层对象所有权和外层桶借用关系。
  FilterObject(FilterObject& _o) {
    // 独立克隆对象的后端访问状态。
    next = _o.next->clone();
    // 两个对象仍引用同一个外层桶。
    bucket = _o.bucket;
  }
  // 析构释放对象，不删除借用的桶。
  virtual ~FilterObject() = default;

  // 简化删除接口可携带需解除关联的索引键和版本条件。
  virtual int delete_object(const DoutPrefixProvider* dpp,
			    optional_yield y,
			    uint32_t flags,
			    std::list<rgw_obj_index_key>* remove_objs,
			    RGWObjVersionTracker* objv) override;
  // 复制时分别传递源与目标的条件、属性策略及进度回调。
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
  // 借用下层维护的对象访问控制策略。
  virtual RGWAccessControlPolicy& get_acl(void) override;
  // 设置对象策略并保留下层返回码。
  virtual int set_acl(const RGWAccessControlPolicy& acl) override { return next->set_acl(acl); }
  // 指定后续访问是否需要原子语义。
  virtual void set_atomic(bool atomic) override { return next->set_atomic(atomic); }
  // 查询原子访问要求，不表示已取得互斥锁。
  virtual bool is_atomic() override { return next->is_atomic(); }
  // 请求读取状态时预取正文。
  virtual void set_prefetch_data() override { return next->set_prefetch_data(); }
  // 查询是否启用预取，不说明缓冲是否就绪。
  virtual bool is_prefetch_data() override { return next->is_prefetch_data(); }
  // 将对象标记为压缩数据。
  virtual void set_compressed() override { return next->set_compressed(); }
  // 读取对象当前的压缩状态。
  virtual bool is_compressed() override { return next->is_compressed(); }
  // 判断选中的实例是否为删除标记。
  virtual bool is_delete_marker() override { return next->is_delete_marker(); }
  // 根据给定修改时间检查同步是否完成。
  bool is_sync_completed(const DoutPrefixProvider* dpp, optional_yield y,
                         const ceph::real_time& obj_mtime) override {
    return next->is_sync_completed(dpp, y, obj_mtime);
  }
  // 由下层丢弃可重新加载的对象状态。
  virtual void invalidate() override { return next->invalidate(); }
  // 对象标识判空与对象存在性分开查询。
  virtual bool empty() const override { return next->empty(); }
  // 读取对象名称，不包含桶键。
  virtual const std::string &get_name() const override { return next->get_name(); }

  /** If multipart, enumerate (a range [marker..marker+[min(max_parts, parts_count-1)] of) parts of the object */
  // 按段号范围枚举对象组成部分并逐项交给回调。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int max_parts, int marker, int* next_marker,
			 bool* truncated, list_parts_each_t&& each_func,
			 optional_yield y) override;

  // 默认跟随逻辑头定位当前版本，可显式关闭。
  virtual int load_obj_state(const DoutPrefixProvider *dpp, optional_yield y,
                             bool follow_olh = true) override;
  // 请求后端按操作标志更新逻辑头。
  virtual int update_olh(const DoutPrefixProvider* dpp, optional_yield y,
                         uint32_t flags) override;
  // 一次提交待设置和待删除的属性集合。
  virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
			    Attrs* delattrs, optional_yield y, uint32_t flags) override;
  // 加载对象属性时下层可能同时确定当前版本。
  virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) override;
  // 修改单项属性默认请求记录操作日志。
  virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
			       optional_yield y, const DoutPrefixProvider* dpp,
			       uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
  // 按名称移除对象属性，保留对象本身。
  virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name,
			       optional_yield y) override;
  // 查询后端对对象过期状态的判断。
  virtual bool is_expired() override;
  // 启用版本控制且未指定版本时生成新实例名。
  virtual void gen_rand_obj_instance_name() override;
  // 获取分段操作的锁句柄，互斥从实际加锁后开始。
  virtual std::unique_ptr<MPSerializer> get_serializer(const DoutPrefixProvider *dpp, optional_yield y,
						       const std::string& lock_name) override;
  // 在放置规则间迁移时传递修改时间和逻辑头序号。
  virtual int transition(Bucket* bucket,
			 const rgw_placement_rule& placement_rule,
			 const real_time& mtime,
			 uint64_t olh_epoch,
			 const DoutPrefixProvider* dpp,
			 optional_yield y,
                         uint32_t flags) override;
  // 迁往云端时可指定是否同步更新本地对象。
  virtual int transition_to_cloud(Bucket* bucket,
				  rgw::sal::PlacementTier* tier,
				  rgw_bucket_dir_entry& o,
				  std::set<std::string>& cloud_targets,
				  CephContext* cct,
				  bool update_object,
				  const DoutPrefixProvider* dpp,
				  optional_yield y) override;
    // 云端恢复可给出保留天数，并回传进度标志和字节数。
    virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
		           std::optional<uint64_t> days,
			   bool& in_progress,
			   uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override;
  // 按后端定义比较两个放置规则的实际目标。
  virtual bool placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2) override;
  virtual int dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y,
			      Formatter* f) override;

  // 编辑下层对象属性表，不另建过滤层缓存。
  virtual Attrs& get_attrs(void) override { return next->get_attrs(); };
  // 只读访问当前对象的属性视图。
  virtual const Attrs& get_attrs(void) const override { return next->get_attrs(); };
  // 设置缓存属性与向存储写入属性是不同接口。
  virtual int set_attrs(Attrs a) override { return next->set_attrs(a); };
  // 判断是否已取得属性表，空表也可能已加载。
  virtual bool has_attrs(void) override { return next->has_attrs(); };
  // 仅在下层命中指定属性时取得值。
  virtual bool get_attr(const std::string& name, bufferlist &dest) override { return next->get_attr(name, dest); }
  // 获取当前对象版本的修改时间。
  virtual ceph::real_time get_mtime(void) const override { return next->get_mtime(); };
  // 把修改时间传给下层对象状态。
  virtual void set_mtime(ceph::real_time& mtime) override { return next->set_mtime(mtime); }
  // 取实际数据的字节长度。
  virtual uint64_t get_size(void) const override { return next->get_size(); };
  // 取统计使用的压缩和加密前字节数。
  virtual uint64_t get_accounted_size(void) const override { return next->get_accounted_size(); };
  // 单独设置对象的计费字节数。
  virtual void set_accounted_size(uint64_t size) override { return next->set_accounted_size(size); }
  // 读取下层保存的对象版本序号。
  virtual uint64_t get_epoch(void) const override { return next->get_epoch(); }
  // 将版本序号记入实际对象状态。
  virtual void set_epoch(uint64_t epoch) override { return next->set_epoch(epoch); }
  // 查询数据来源区域的短编号。
  virtual uint32_t get_short_zone_id(void) const override { return next->get_short_zone_id(); }
  // 记录来源区域，供跨区更新使用。
  virtual void set_short_zone_id(uint32_t id) override { return next->set_short_zone_id(id); }
  // 对外返回本层桶，不能用下层桶替代。
  virtual Bucket* get_bucket(void) const override { return bucket; };
  // 重新绑定时同时更新外层引用和下层桶。
  virtual void set_bucket(Bucket* b) override;
  // 读取桶索引分片使用的自定义散列来源。
  virtual std::string get_hash_source(void) override { return next->get_hash_source(); };
  // 修改分片散列输入，不改变对象键名。
  virtual void set_hash_source(std::string s) override { return next->set_hash_source(s); };
  // 取得下层编码后的对象标识。
  virtual std::string get_oid(void) const override { return next->get_oid(); };
  // 查询是否使用额外数据位置。
  virtual bool get_in_extra_data(void) override { return next->get_in_extra_data(); };
  // 查询下层对象状态中的存在性。
  virtual bool exists(void) override { return next->exists(); };
  // 指定是否采用额外数据位置。
  virtual void set_in_extra_data(bool i) override { return next->set_in_extra_data(i); };
  // 将请求范围按对象字节数换算为具体偏移。
  int range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end) {
    return next->range_to_ofs(obj_size, ofs, end);
  };
  // 修改实际数据长度，单位为字节。
  virtual void set_obj_size(uint64_t s) override { return next->set_obj_size(s); };
  // 使用名称接口更新下层对象键。
  virtual void set_name(const std::string& n) override { return next->set_name(n); };
  // 完整替换键时也传递版本信息。
  virtual void set_key(const rgw_obj_key& k) override { return next->set_key(k); };
  // 取得包含桶和键的对象定位副本。
  virtual rgw_obj get_obj(void) const override { return next->get_obj(); };
  // 返回可直接更新的下层对象键。
  virtual rgw_obj_key& get_key() override { return next->get_key(); }
  // 绑定请求指定的版本实例。
  virtual void set_instance(const std::string &i) override { return next->set_instance(i); }
  // 取回当前选中的实例字符串。
  virtual const std::string &get_instance() const override { return next->get_instance(); }
  // 判断键内是否已有版本限定。
  virtual bool have_instance(void) override { return next->have_instance(); }
  // 普通写入未启用版本控制时清除读取遗留的实例。
  virtual void clear_instance() override { return next->clear_instance(); }

  // 从历史版本恢复时另行报告是否实际恢复。
  virtual int swift_versioning_restore(const ACLOwner& owner,
                                       const rgw_user& remote_user,
                                       bool& restored,
                                       const DoutPrefixProvider* dpp,
                                       optional_yield y) override;
  // 请求将当前对象复制到历史版本位置。
  virtual int swift_versioning_copy(const ACLOwner& owner,
                                    const rgw_user& remote_user,
                                    const DoutPrefixProvider* dpp,
                                    optional_yield y) override;

  // 新建带有参数同步逻辑的读操作。
  virtual std::unique_ptr<ReadOp> get_read_op() override;
  // 获取独立的删除操作以设置版本等条件。
  virtual std::unique_ptr<DeleteOp> get_delete_op() override;

  // 将种子元数据读入调用方缓冲。
  virtual int get_torrent_info(const DoutPrefixProvider* dpp,
                               optional_yield y, bufferlist& bl) override;

  // 对象版本检查共用下层跟踪器。
  virtual RGWObjVersionTracker& get_version_tracker() override { return next->get_version_tracker(); }

  // 按给定对象名和键集合批量读取映射值。
  virtual int omap_get_vals_by_keys(const DoutPrefixProvider *dpp,
				    const std::string& oid,
				    const std::set<std::string>& keys,
				    Attrs* vals) override;
  // 写单个映射键时可要求承载对象已存在。
  virtual int omap_set_val_by_key(const DoutPrefixProvider *dpp,
				  const std::string& key, bufferlist& val,
				  bool must_exist, optional_yield y) override;
  // 以所有者标识和名称更新对象归属。
  virtual int chown(const DoutPrefixProvider* dpp,
                    const rgw_owner& new_owner,
                    const std::string& new_owner_name,
                    optional_yield y) override;

  // 克隆对象时保留其与外层桶的关联。
  virtual std::unique_ptr<Object> clone() override {
    // 复制构造会另行克隆被包装对象。
    return std::make_unique<FilterObject>(*this);
  }

  // 复用底层对象的跟踪上下文。
  virtual jspan_context& get_trace() override { return next->get_trace(); }
  // 将跟踪上下文移动到实际执行操作的对象。
  virtual void set_trace (jspan_context&& _trace_ctx) override { next->set_trace(std::move(_trace_ctx)); }
  // 默认过滤对象不响应也不转发缓存请求提示。
  virtual void set_cache_request() override {};

  virtual void print(std::ostream& out) const override { return next->print(out); }

  /* Internal to Filters */
  // 内部调用可借用下层对象，但不能接管其释放。
  Object* get_next() { return next.get(); }
};

// 为已列出的单个上传段提供只读信息及时间引用。
class FilterMultipartPart : public MultipartPart {
protected:
  // 独占从下层段表移动出来的记录。
  std::unique_ptr<MultipartPart> next;

public:
  // 接管该段后仍由原始实现解释元数据。
  FilterMultipartPart(std::unique_ptr<MultipartPart> _next) : next(std::move(_next)) {}
  // 外层段表清空时释放对应的下层段句柄。
  virtual ~FilterMultipartPart() = default;

  // 取得合并时使用的段号。
  virtual uint32_t get_num() override { return next->get_num(); }
  // 返回本段字节数，区别于整对象大小。
  virtual uint64_t get_size() override { return next->get_size(); }
  // 借用上传段的实体标签供合并校验。
  virtual const std::string& get_etag() override { return next->get_etag(); }
  // 保留段记录自己的修改时间。
  virtual ceph::real_time& get_mtime() override { return next->get_mtime(); }
  // 校验和可能缺失，调用方需检查可选值。
  virtual const std::optional<rgw::cksum::Cksum>& get_cksum() override {
    return next->get_cksum();
  }
};

// 分段上传包装器协调元数据、段表和目标对象的层次。
class FilterMultipartUpload : public MultipartUpload {
protected:
  // 持有实际上传会话，段写入器由它创建。
  std::unique_ptr<MultipartUpload> next;
  // 借用外层桶为元数据对象保留正确关联。
  Bucket* bucket;
  // 本层按段号持有最近一次成功列举的段包装。
  std::map<uint32_t, std::unique_ptr<MultipartPart>> parts;

public:
  // 绑定已有上传会话及其外层桶。
  FilterMultipartUpload(std::unique_ptr<MultipartUpload> _next, Bucket* _b) :
    next(std::move(_next)), bucket(_b) {}
  // 析构释放段表和上传句柄，中止需显式请求。
  virtual ~FilterMultipartUpload() = default;

  // 返回记录上传状态的元数据对象名。
  virtual const std::string& get_meta() const override { return next->get_meta(); }
  // 查询上传最终指向的对象键。
  virtual const std::string& get_key() const override { return next->get_key(); }
  // 区分同一对象键上的不同上传会话。
  virtual const std::string& get_upload_id() const override { return next->get_upload_id(); }
  // 取得发起上传时的所有者信息。
  virtual const ACLOwner& get_owner() const override { return next->get_owner(); }
  // 借用上传记录的修改时间。
  virtual ceph::real_time& get_mtime() override { return next->get_mtime(); }

  // 返回外层段表，下一次成功列举会替换内容。
  virtual std::map<uint32_t, std::unique_ptr<MultipartPart>>& get_parts() override { return parts; }

  // 复用上传会话的跟踪上下文。
  virtual jspan_context& get_trace() override { return next->get_trace(); }

  // 创建绑定本层桶的上传元数据对象。
  virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() override;

  // 检查后端是否支持每段使用独立的加密盐值。
  virtual bool supports_crypt_part_salts() const override { return next->supports_crypt_part_salts(); }

  // 初始化上传前同步对象保留、法律保留及校验配置。
  virtual int init(const DoutPrefixProvider* dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs) override;
  // 以段号标记分页读取，可提示下层按无序记录处理。
  virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int num_parts, int marker,
			 int* next_marker, bool* truncated, optional_yield y,
			 bool assume_unsorted = false) override;
  // 中止本次上传并由后端清理相关资源。
  virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) override;
  // 合并上传段时返回计费长度和待移除的索引键，当前实现未转发末尾两个条件参数。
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
  // 利用已处理的前缀识别仍需回收的孤立段。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                     CephContext *cct, optional_yield y,
                                     const rgw_obj& obj,
                                     std::list<rgw_obj_index_key>& remove_objs,
                                     prefix_map_t& processed_prefixes) override;

  // 读取上传放置规则，可同时获取属性并刷新保留策略。
  virtual int get_info(const DoutPrefixProvider *dpp, optional_yield y,
		       rgw_placement_rule** rule,
		       rgw::sal::Attrs* attrs = nullptr) override;

  // 按段号及原始段号字符串创建单段写入器。
  virtual std::unique_ptr<Writer> get_writer(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  rgw::sal::Object* obj,
			  const ACLOwner& owner,
			  const rgw_placement_rule *ptail_placement_rule,
			  uint64_t part_num,
			  const std::string& part_num_str) override;
  virtual void print(std::ostream& out) const override { return next->print(out); }
};

// 包装完成和中止上传共用的互斥句柄。
class FilterMPSerializer : public MPSerializer {
protected:
  // 实际锁及本地持锁记录均由同一下层实例维护。
  std::unique_ptr<MPSerializer> next;

public:
  // 接管锁句柄，构造时尚未申请租约。
  FilterMPSerializer(std::unique_ptr<MPSerializer> _next) : next(std::move(_next)) {}
  // 默认析构未主动调用解锁接口。
  virtual ~FilterMPSerializer() = default;

  // 以指定租期尝试获取上传元数据对象上的锁。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 对仍持有的锁请求后端解锁。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 元数据删除使锁消失后，仅清除持锁记录。
  virtual void clear_locked() override { next->clear_locked(); }
  // 合并前复查持锁位，续租失败时不得继续提交头对象。
  virtual bool is_locked() override { return next->is_locked(); }
  virtual void print(std::ostream& out) const override { return next->print(out); }
};

// 为生命周期任务提供按对象加锁的接口。
class FilterLCSerializer : public LCSerializer {
protected:
  // 保存下层锁实例以配对申请和释放。
  std::unique_ptr<LCSerializer> next;

public:
  // 构造时接收指定任务对象的锁句柄。
  FilterLCSerializer(std::unique_ptr<LCSerializer> _next) : next(std::move(_next)) {}
  // 包装器没有附加的自动解锁步骤。
  virtual ~FilterLCSerializer() = default;

  // 按给定时长尝试取得生命周期任务锁。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 释放先前通过该句柄取得的锁。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
  virtual void print(std::ostream& out) const override { return next->print(out); }
};

// 转交生命周期分片内的桶任务记录和扫描进度。
class FilterLifecycle : public Lifecycle {
protected:
  // 持有实际生命周期任务存储接口。
  std::unique_ptr<Lifecycle> next;

public:

  // 将任务访问和锁工厂绑定到同一后端。
  FilterLifecycle(std::unique_ptr<Lifecycle> _next) : next(std::move(_next)) {}
  // 销毁接口句柄不移除任务记录。
  virtual ~FilterLifecycle() = default;

  // 按任务对象和标记查找对应条目。
  virtual int get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const std::string& marker,
			LCEntry& entry) override;
  // 从给定标记向后取得下一项任务。
  virtual int get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const std::string& marker,
			     LCEntry& entry) override;
  // 将任务状态写入所属生命周期对象。
  virtual int set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const LCEntry& entry) override;
  // 按标记和页长批量列出任务。
  virtual int list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                           const std::string& oid, const std::string& marker,
			   uint32_t max_entries,
			   std::vector<LCEntry>& entries) override;
  // 从指定任务对象中移除一条记录。
  virtual int rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCEntry& entry) override;
  // 读取分片头中的扫描进度。
  virtual int get_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, LCHead& head) override;
  // 将更新后的进度保存到分片头。
  virtual int put_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCHead& head) override;
  // 按锁名、任务对象和持有者标识创建锁句柄。
  virtual std::unique_ptr<LCSerializer> get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) override;
};

// 包装恢复任务分片的互斥操作。
class FilterRestoreSerializer : public RestoreSerializer {

protected:
  // 持有实际管理恢复锁的下层对象。
  std::unique_ptr<RestoreSerializer> next;

public:
  // 接收锁实例，后续申请与释放都使用它。
  FilterRestoreSerializer(std::unique_ptr<RestoreSerializer> _next) : next(std::move(_next)) {}
  // 释放包装器时没有额外解锁调用。
  virtual ~FilterRestoreSerializer() = default;
  // 以给定租期竞争恢复任务锁。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
  // 将释放请求交给原先加锁的实例。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override
 	{ return next->unlock(dpp, y); }
  virtual void print(std::ostream& out) const override { return next->print(out); }
};

// 以分片编号定位云端恢复队列。
class FilterRestore : public Restore {

protected:
  // 保存管理恢复任务的后端接口。
  std::unique_ptr<Restore> next;

public:
  // 接管恢复句柄，队列初始化另行执行。
  FilterRestore(std::unique_ptr<Restore> _next) : next(std::move(_next)) {}
  // 析构只释放句柄，不清空恢复队列。
  ~FilterRestore() override = default;

  // 按指定对象数量初始化并传递分片对象名列表。
  virtual int initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) override;  
  // 将一批恢复条目追加到指定分片。
  virtual int add_entries(const DoutPrefixProvider* dpp, optional_yield y,
	       int index,
	       const std::vector<rgw::restore::RestoreEntry>& restore_entries) override;

  /** List all known entries */
  // 在单个分片内分页列举，输出续查位置和截断状态。
  virtual int list(const DoutPrefixProvider *dpp, optional_yield y,
	       	   int index,
	           const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) override;
  // 按消费标记裁剪该分片已处理的任务。
  virtual int trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
		 	  int index, const std::string_view& marker) override;

  /** Get a serializer for lifecycle */
  // 返回恢复任务专用锁，作用目标由对象名指定。
  virtual std::unique_ptr<RestoreSerializer> get_serializer(
		  		const std::string& lock_name,
				const std::string& oid,
				const std::string& cookie) override;
};
  
// 通知包装器把预留与发布关联到同一操作。
class FilterNotification : public Notification {
protected:
  // 保持下层预留状态直至提交或释放。
  std::unique_ptr<Notification> next;

public:
  // 接管驱动为当前事件创建的通知句柄。
  FilterNotification(std::unique_ptr<Notification> _next) : next(std::move(_next)) {}

  // 未提交的预留资源由下层实现收尾。
  virtual ~FilterNotification() = default;

  // 在写入前按可选标签申请通知资源。
  virtual int publish_reserve(const DoutPrefixProvider *dpp,
			      RGWObjTags* obj_tags = nullptr) override;
  // 写入完成后以实际大小、时间、实体标签及版本发布。
  virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
			     const ceph::real_time& mtime,
			     const std::string& etag,
			     const std::string& version) override;
};

// 普通、追加和单段写入共用准备、传块、完成三步接口。
class FilterWriter : public Writer {
protected:
  // 独占下层写入器，跨多次传块保留其内部进度。
  std::unique_ptr<Writer> next;
  // 借用本层对象，生命周期须覆盖写入器对它的访问。
  Object* obj;
public:
  // 下层写入器与外层对象分别保留，避免混用接口层次。
  FilterWriter(std::unique_ptr<Writer> _next, Object* _obj) :
    next(std::move(_next)), obj(_obj) {}
  // 析构交由下层释放在途资源，不自动替代完成调用。
  virtual ~FilterWriter() = default;

  // 准备失败时上层应停止送入数据。
  virtual int prepare(optional_yield y) { return next->prepare(y); }
  // 交出缓冲链和字节偏移，空缓冲也要传递以冲刷处理链。
  virtual int process(bufferlist&& data, uint64_t offset) override;
  // 按计费字节数完成写入，可单独接收取消状态，超时不能当作头对象一定未写入。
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

// 包装脚本存储与依赖管理操作。
class FilterLuaManager : public LuaManager {
protected:
  // 下层持有脚本和包配置的实际访问接口。
  std::unique_ptr<LuaManager> next;

public:
  // 接管由驱动按依赖路径创建的管理器。
  FilterLuaManager(std::unique_ptr<LuaManager> _next) : next(std::move(_next)) {}
  // 管理器随本层释放，后台对象另由外部管理。
  virtual ~FilterLuaManager() = default;

  // 将指定键的脚本文本读入输出字符串。
  virtual int get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script) override;
  // 返回源码或字节码及对应的操作状态。
  virtual std::tuple<rgw::lua::LuaCodeType, int> get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
                                                                        const std::string& key) override;
  // 按键存储脚本文本，此接口不执行脚本。
  virtual int put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script) override;
  // 按键删除已保存的脚本。
  virtual int del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) override;
  // 将包名加入依赖管理范围。
  virtual int add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 请求移除指定的依赖包。
  virtual int remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
  // 将已登记的包名读入结果集合。
  virtual int list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages) override;
  // 请求后端重新加载已配置的包。
  virtual int reload_packages(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 借用依赖管理工具路径。
  const std::string& luarocks_path() const override;
  // 修改下层管理器后续使用的路径。
  void set_luarocks_path(const std::string& path) override;

  // 传入外部维护的脚本后台执行对象。
  void set_lua_background(rgw::lua::Background* background) override;
};

} } // namespace rgw::sal
