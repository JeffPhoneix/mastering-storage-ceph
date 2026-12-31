// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_sal_store.h"
#include "rgw_role.h"
#include "rgw_lc.h"
#include "rgw_multi.h"

#include "driver/dbstore/common/dbstore.h"
#include "driver/dbstore/dbstore_mgr.h"

namespace rgw { namespace sal {

  // 各类存储句柄通过驱动访问默认数据库。
  class DBStore;

// 生命周期任务使用的锁接口，当前没有跨工作线程的互斥实现。
class LCDBSerializer : public StoreLCSerializer {

public:
  // 不保存对象标识、锁名或持有者凭据。
  LCDBSerializer(DBStore* store, const std::string& oid, const std::string& lock_name, const std::string& cookie) {}

  // 直接返回成功，不等待竞争者也不建立限时租约。
  virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override { return 0; }
  // 未持有数据库锁，解锁也不修改共享状态。
  virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override {
    return 0;
  }
};

// 将生命周期扫描的任务条目和进度头映射到数据库。
class DBLifecycle : public Lifecycle {
  // 借用驱动取得连接，不单独管理连接寿命。
  DBStore* store;

public:
  // 绑定驱动时不启动扫描线程。
  DBLifecycle(DBStore* _st) : store(_st) {}

  // 按对象标识和标记读取任务记录。
  virtual int get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const std::string& marker,
                        LCEntry& entry) override;
  // 供扫描者从当前标记向后取下一条。
  virtual int get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const std::string& marker,
                             LCEntry& entry) override;
  // 保存指定生命周期对象下的任务状态。
  virtual int set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                        const std::string& oid, const LCEntry& entry) override;
  // 按条数上限分页读取任务。
  virtual int list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                           const std::string& oid, const std::string& marker,
			   uint32_t max_entries,
			   std::vector<LCEntry>& entries) override;
  // 只移除任务记录，不删除桶内对象。
  virtual int rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCEntry& entry) override;
  // 读取扫描进度，供处理器决定从何处继续。
  virtual int get_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, LCHead& head) override;
  // 保存进度头与更新单个任务是两个独立调用。
  virtual int put_head(const DoutPrefixProvider* dpp, optional_yield y,
                       const std::string& oid, const LCHead& head) override;
  // 返回的序列化器没有实际锁竞争检测。
  virtual std::unique_ptr<LCSerializer> get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) override;
};

// 为上传流程提供通知接口，当前不向外部投递事件。
class DBNotification : public StoreNotification {
protected:
  public:
 // 将目标、可选来源和事件类型交给公共通知基类。
 DBNotification(Object* _obj,
                Object* _src_obj,
                const rgw::notify::EventTypeList& _types)
     : StoreNotification(_obj, _src_obj, _types) {}
 // 销毁时没有待提交的通知资源。
 ~DBNotification() = default;

 // 预留阶段直接通过，不分配队列空间。
 virtual int publish_reserve(const DoutPrefixProvider *dpp, RGWObjTags* obj_tags = nullptr) override { return 0;}
    // 写入后调用此接口不会产生持久化通知。
    virtual int publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
			       const ceph::real_time& mtime, const std::string& etag, const std::string& version) override { return 0; }
};

  // 用户句柄在基类中保存用户信息、属性及版本。
  class DBUser : public StoreUser {
    private:
      // 用户读写共用所属驱动的数据库。
      DBStore *store;

    public:
      // 只提供用户键时仍需加载完整记录。
      DBUser(DBStore *_st, const rgw_user& _u) : StoreUser(_u), store(_st) { }
      // 已经查得用户资料时直接用它初始化基类。
      DBUser(DBStore *_st, const RGWUserInfo& _i) : StoreUser(_i), store(_st) { }
      // 仅绑定驱动，用户标识需由后续操作提供。
      DBUser(DBStore *_st) : store(_st) { }
      // 复制用户状态时沿用同一驱动。
      DBUser(DBUser& _o) = default;
      // 默认构造未设置驱动，不能直接访问数据库。
      DBUser() {}

      // 返回独立持有的用户副本，不重新查询数据库。
      virtual std::unique_ptr<User> clone() override {
        return std::unique_ptr<User>(new DBUser(*this));
      }
      // 按用户标识同时刷新属性、资料和版本。
      virtual int read_attrs(const DoutPrefixProvider* dpp, optional_yield y) override;
      // 用量明细及截断输出在本驱动中不会填充。
      virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
          bool* is_truncated, RGWUsageIter& usage_iter,
          std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
      // 指定时间区间不会触发用量清理。
      virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;

      /* Placeholders */
      // 同名新属性覆盖缓存值后以非排他方式保存。
      virtual int merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y) override;
      // 将查询结果直接写入当前句柄。
      virtual int load_user(const DoutPrefixProvider* dpp, optional_yield y) override;
      // 将排他标志传给数据库，可选接收旧用户信息。
      virtual int store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info = nullptr) override;
      // 带当前版本跟踪器请求删除用户。
      virtual int remove_user(const DoutPrefixProvider* dpp, optional_yield y) override;
      // 验证输出必须可写，返回零时验证结果仍为假。
      virtual int verify_mfa(const std::string& mfa_str, bool* verified, const DoutPrefixProvider* dpp, optional_yield y) override;
      // 组成员关系查询返回不支持。
      int list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                      std::string_view marker, uint32_t max_items,
                      GroupList& listing) override;

      // 桶实现可直接访问用户包装器的私有成员。
      friend class DBBucket;
  };

  // 桶句柄连接桶信息、对象工厂和桶内列表查询。
  class DBBucket : public StoreBucket {
    private:
      // 桶和由它创建的对象共用该驱动。
      DBStore *store;
      // 保存已设置的访问策略，独立于基类的编码属性。
      RGWAccessControlPolicy acls;

    public:
      // 仅绑定驱动并初始化空策略。
      DBBucket(DBStore *_st)
        : store(_st),
        acls() {
        }

      // 从桶键建立待加载的句柄。
      DBBucket(DBStore *_st, const rgw_bucket& _b)
        : StoreBucket(_b),
        store(_st),
        acls() {
        }

      // 已有桶信息时可绕过按名查询。
      DBBucket(DBStore *_st, const RGWBucketInfo& _i)
        : StoreBucket(_i),
        store(_st),
        acls() {
        }

      // 释放句柄不会调用删桶接口。
      ~DBBucket() { }

      // 生成借用本桶的对象句柄，不验证键是否存在。
      virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
      // 成功时同时更新结果续页键和输入标记。
      virtual int list(const DoutPrefixProvider *dpp, ListParams&, int, ListResults&, optional_yield y) override;
      // 不允许删除子项时先探查含版本的列表，允许时跳过探查。
      virtual int remove(const DoutPrefixProvider *dpp, bool delete_children, optional_yield y) override;
      // 绕过垃圾回收的接口尚未实施并发删除。
      virtual int remove_bypass_gc(int concurrent_max, bool
				   keep_index_consistent,
				   optional_yield y, const
				   DoutPrefixProvider *dpp) override;
      // 返回本地策略引用，修改引用不会自动写库。
      virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
      // 缓存策略并将编码后的策略作为桶属性提交。
      virtual int set_acl(const DoutPrefixProvider *dpp, RGWAccessControlPolicy& acl, optional_yield y) override;
      // 传入创建参数，已有实例可直接返回原桶信息。
      int create(const DoutPrefixProvider* dpp,
                 const CreateParams& params,
                 optional_yield y) override;
      // 通过桶名加载属性、修改时间和桶版本。
      virtual int load_bucket(const DoutPrefixProvider *dpp, optional_yield y) override;
      // 分片统计查询没有填充结果的实现。
      virtual int read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			     const bucket_index_layout_generation& idx_layout,
			     int shard_id,
          std::string *bucket_ver, std::string *master_ver,
          std::map<RGWObjCategory, RGWStorageStats>& stats,
          std::string *max_marker = nullptr,
          bool *syncstopped = nullptr) override;
      // 立即返回且不会调度统计完成回调。
      virtual int read_stats_async(const DoutPrefixProvider *dpp, const bucket_index_layout_generation& idx_layout, int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx) override;
      // 不会向所有者条目同步统计值。
      int sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                           RGWBucketEnt* ent) override;
      // 当前不依据对象总数触发分片调整。
      int check_bucket_shards(const DoutPrefixProvider *dpp,
                              uint64_t num_objs, optional_yield y) override;
      // 只提交新的桶所有者标识。
      virtual int chown(const DoutPrefixProvider* dpp,
                        const rgw_owner& new_owner,
                        const std::string& new_owner_name,
                        optional_yield y) override;
      // 将桶信息、属性及指定修改时间一起交给更新接口。
      virtual int put_info(const DoutPrefixProvider *dpp, bool exclusive, ceph::real_time mtime, optional_yield y) override;
      // 直接返回零，判断非空需查看删除路径的实际列举。
      virtual int check_empty(const DoutPrefixProvider *dpp, optional_yield y) override;
      // 写入大小和仅查大小选项当前都不会触发配额拒绝。
      virtual int check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size, optional_yield y, bool check_size_only = false) override;
      // 先合并内存属性再提交，错误不自动还原缓存。
      virtual int merge_and_store_attrs(const DoutPrefixProvider *dpp, Attrs& attrs, optional_yield y) override;
      // 重新查询桶信息，允许调用方接收修改时间。
      virtual int try_refresh_info(const DoutPrefixProvider *dpp, ceph::real_time *pmtime, optional_yield y) override;
      // 桶级用量没有可供续读的明细页。
      virtual int read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
          bool *is_truncated, RGWUsageIter& usage_iter,
          std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
      // 此接口不裁剪历史用量。
      virtual int trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
      // 没有独立桶索引，此接口也不会删除对象表记录。
      virtual int remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink) override;
      // 不生成现有统计和重算统计的对照结果。
      virtual int check_index(const DoutPrefixProvider *dpp, optional_yield y,
                              std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                              std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) override;
      // 列举依赖对象表，重建入口没有独立索引操作。
      virtual int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y) override;
      // 设置标签超时不会更新任何对象。
      virtual int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout) override;
      // 实例清理请求在此没有实际删除动作。
      virtual int purge_instance(const DoutPrefixProvider *dpp, optional_yield y) override;
      // 复制桶句柄及其缓存，继续借用原驱动。
      virtual std::unique_ptr<Bucket> clone() override {
        return std::make_unique<DBBucket>(*this);
      }
      // 新会话与已有会话共用此入口，上传标识是否有值影响键的解析。
      virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid, std::optional<std::string> upload_id,
				ACLOwner owner={}, ceph::real_time mtime=ceph::real_clock::now()) override;
      // 未实现批量列举，输出列表和截断状态保持不变。
      virtual int list_multiparts(const DoutPrefixProvider *dpp,
				const std::string& prefix,
				std::string& marker,
				const std::string& delim,
				const int& max_uploads,
				std::vector<std::unique_ptr<MultipartUpload>>& uploads,
				std::map<std::string, bool> *common_prefixes,
				bool *is_truncated, optional_yield y) override;
      // 批量中止未调用单次上传的删除路径。
      virtual int abort_multiparts(const DoutPrefixProvider* dpp,
				   CephContext* cct, optional_yield y) override;

      // 驱动可直接访问桶包装器的内部状态。
      friend class DBStore;
  };

  // 将区域组的分层放置配置包装为存储抽象接口。
  class DBPlacementTier: public StorePlacementTier {
    // 保存所属驱动指针，配置查询直接读本地副本。
    DBStore* store;
    // 按值持有层级策略，外部配置变化不会自动同步。
    RGWZoneGroupPlacementTier tier;
  public:
    // 构造时复制传入的层级配置。
    DBPlacementTier(DBStore* _store, const RGWZoneGroupPlacementTier& _tier) : store(_store), tier(_tier) {}
    // 销毁配置副本不影响驱动。
    virtual ~DBPlacementTier() = default;

    // 借出配置中的层级类型名。
    virtual const std::string& get_tier_type() { return tier.tier_type; }
    // 由配置对象判断是否属于 S3 层。
    virtual bool is_tier_type_s3() { return (tier.is_tier_type_s3()); }
    // 返回这一层对应的存储类别。
    virtual const std::string& get_storage_class() { return tier.storage_class; }
    // 指示访问时是否允许回读。
    virtual bool allow_read_through() { return tier.allow_read_through; }
    // 回读恢复的保留期限以天计。
    virtual uint64_t get_read_through_restore_days() { return tier.read_through_restore_days; }
    // 指示迁移后是否保留对象头。
    virtual bool retain_head_object() { return tier.retain_head_object; }
    // 指示迁移策略是否保留当前版本。
    virtual bool retain_current_version() { return tier.retain_current_version; }
    // 返回可修改的内部配置，作用域限于此包装器。
    RGWZoneGroupPlacementTier& get_rt() { return tier; }
  };

  // 包装默认区域组，为上层提供放置目标和站点配置。
  class DBZoneGroup : public StoreZoneGroup {
    // 克隆时复用所属驱动。
    DBStore* store;
    // 独占区域组配置，访问器返回的引用依赖它存活。
    std::unique_ptr<RGWZoneGroup> group;
    // 预留的空字符串，当前访问器未使用。
    std::string empty;
  public:
    // 接管区域组配置，调用方移交所有权。
    DBZoneGroup(DBStore* _store, std::unique_ptr<RGWZoneGroup> _group) : store(_store), group(std::move(_group)) {}
    // 随包装器释放所持区域组。
    virtual ~DBZoneGroup() = default;

    // 返回区域组内部标识。
    virtual const std::string& get_id() const override { return group->get_id(); };
    // 返回配置名称，与外部接口名分别保存。
    virtual const std::string& get_name() const override { return group->get_name(); };
    // 将区域组字符串的匹配规则交给配置对象。
    virtual int equals(const std::string& other_zonegroup) const override {
      return group->equals(other_zonegroup);
    };
    // 按目标映射的键查找放置目标。
    virtual bool placement_target_exists(std::string& target) const override;
    // 读取区域组自身的主站标记。
    virtual bool is_master_zonegroup() const override {
      return group->is_master_zonegroup();
    };
    // 返回对外使用的接口名称。
    virtual const std::string& get_api_name() const override { return group->api_name; };
    // 把配置中的目标名加入已有集合。
    virtual void get_placement_target_names(std::set<std::string>& names) const override;
    // 借出默认放置规则的名称。
    virtual const std::string& get_default_placement_name() const override {
      return group->default_placement.name; };
    // 用常规域名列表替换调用方原有列表。
    virtual int get_hostnames(std::list<std::string>& names) const override {
      names = group->hostnames;
      return 0;
    };
    // 网站访问使用单独的域名配置。
    virtual int get_s3website_hostnames(std::list<std::string>& names) const override {
      names = group->hostnames_s3website;
      return 0;
    };
    // 单区域模型固定报告一个区域。
    virtual int get_zone_count() const override {
      /* currently only 1 zone supported */
      return 1;
    }
    // 即使存在默认放置规则也不提供分层对象。
    virtual int get_placement_tier(const rgw_placement_rule& rule,
				   std::unique_ptr<PlacementTier>* tier) {
      return -1;
    }
    // 不支持按标识解析区域，输出指针保持不变。
    virtual int get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone) override {
      return -1;
    }
    // 按名称查区域同样返回失败。
    virtual int get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone) override {
      return -1;
    }
    // 清空列表后直接成功，固定区域数量不代表这里会列出标识。
    virtual int list_zones(std::list<std::string>& zone_ids) override {
      zone_ids.clear();
      return 0;
    }
    // 克隆时复制配置内容，使两个区域组各自拥有副本。
    virtual std::unique_ptr<ZoneGroup> clone() override {
      std::unique_ptr<RGWZoneGroup>zg = std::make_unique<RGWZoneGroup>(*group.get());
      // 将新副本交给包装器并共享原驱动。
      return std::make_unique<DBZoneGroup>(store, std::move(zg));
    }
  };

  // 在内存构造单区域环境，供数据库驱动回答站点配置查询。
  class DBZone : public StoreZone {
    protected:
      // 用于创建区域组和同驱动的新区域。
      DBStore* store;
	// 持有域名称和标识的来源对象。
	std::unique_ptr<RGWRealm> realm;
	// 默认主区域组由当前区域独占。
	std::unique_ptr<DBZoneGroup> zonegroup;
	// 对外区域配置与内部放置参数分开保存。
	std::unique_ptr<RGWZone> zone_public_config; /* external zone params, e.g., entrypoints, log flags, etc. */
	// 内部参数提供系统密钥、区域身份和放置配置。
	std::unique_ptr<RGWZoneParams> zone_params; /* internal zone params, e.g., rados pools */
	// 当前周期标识取自这个周期对象。
	std::unique_ptr<RGWPeriod> current_period;

    public:
      // 建立默认拓扑，不从持久存储读取多站点配置。
      DBZone(DBStore* _store) : store(_store) {
	// 初始化域及默认区域组的名称和标识。
	realm = std::make_unique<RGWRealm>();
	std::unique_ptr<RGWZoneGroup> rzg = std::make_unique<RGWZoneGroup>("default", "default");
	// 设置对外名称并把唯一区域组标为主组。
	rzg->api_name = "default";
	rzg->is_master = true;
	// 移交组配置后再创建区域的内外参数和周期。
	zonegroup = std::make_unique<DBZoneGroup>(store, std::move(rzg));
	zone_public_config = std::make_unique<RGWZone>();
	zone_params = std::make_unique<RGWZoneParams>();
	current_period = std::make_unique<RGWPeriod>();

        // XXX: only default and STANDARD supported for now
        RGWZonePlacementInfo info;
        RGWZoneStorageClasses sc;
        // 注册标准存储类别，不提供额外数据池或压缩参数。
        sc.set_storage_class("STANDARD", nullptr, nullptr);
        info.storage_classes = sc;
        // 将这份存储类别配置安装到默认放置目标。
        zone_params->placement_pools["default"] = info;
      }
	// 随区域释放各自独占的拓扑对象。
	~DBZone() = default;

      // 克隆会重新构造默认配置，未复制运行期间的更改。
      virtual std::unique_ptr<Zone> clone() override {
	return std::make_unique<DBZone>(store);
      }
      // 借出本区域持有的组对象。
      virtual ZoneGroup& get_zonegroup() override;
      // 提供内部参数只读视图供压缩规则查询。
      const RGWZoneParams& get_rgw_params();
      // 区域标识取自内部参数。
      virtual const std::string& get_id() override;
      // 返回内部配置保存的区域名。
      virtual const std::string& get_name() const override;
      // 默认区域始终报告可写。
      virtual bool is_writeable() override;
      // 不设置重定向端点并返回假。
      virtual bool get_redirect_endpoint(std::string* endpoint) override;
      // 借出当前配置周期的标识。
      virtual const std::string& get_current_period_id() override;
      // 系统密钥的所有权保留在区域参数中。
      virtual const RGWAccessKey& get_system_key() override;
      // 获取当前区域所属域的名称。
      virtual const std::string& get_realm_name() override;
      // 获取所属域的内部标识。
      virtual const std::string& get_realm_id() override;
      // 固定以网关层类型对外报告。
      virtual const std::string_view get_tier_type() override { return "rgw"; }
      // 未提供区域级桶同步策略。
      virtual RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override;
  };

  // 数据库脚本管理接口当前统一报告资源不存在。
  class DBLuaManager : public StoreLuaManager {
    // 保留所属驱动，脚本操作尚未借此访问存储。
    DBStore* store;

    public:
    // 创建管理器不加载脚本或软件包。
    DBLuaManager(DBStore* _s) : store(_s)
    {
    }
    // 销毁时不触发包重载。
    virtual ~DBLuaManager() = default;

    // 按键读取脚本不会填写文本输出。
    /** Get a script named with the given key from the backing store */
    virtual int get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script) override;
    // 返回空代码及缺失状态，调用者需要同时检查状态。
    /** Get a ref to the Lua bytecode if it exists, else the script named with the given key from the backing store */
    virtual std::tuple<rgw::lua::LuaCodeType, int> get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
                                                                          const std::string& key) override;
    // 写脚本不会创建持久记录。
    /** Put a script named with the given key to the backing store */
    virtual int put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script) override;
    // 删除脚本直接报告缺失。
    /** Delete a script named with the given key from the backing store */
    virtual int del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key) override;
    // 添加包名没有写入后端。
    /** Add a lua package */
    virtual int add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
    // 移除包名不会修改包集合。
    /** Remove a lua package */
    virtual int remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name) override;
    // 列举失败时保留原包集合。
    /** List lua packages */
    virtual int list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages) override;
    // 重新加载请求不会触发实际执行。
    /** Reload lua packages */
    virtual int reload_packages(const DoutPrefixProvider* dpp, optional_yield y) override;

  };

  /*
   * For multipart upload, below is the process flow -
   *
   * MultipartUpload::Init - create head object of meta obj (src_obj_name + "." + upload_id)
   *                     [ Meta object stores all the parts upload info]
   * MultipartWriter::process - create all data/tail objects with obj_name same as
   *                        meta obj (so that they can all be identified & deleted
   *                        during abort)
   * MultipartUpload::Abort - Just delete meta obj .. that will indirectly delete all the
   *                     uploads associated with that upload id / meta obj so far.
   * MultipartUpload::Complete - create head object of the original object (if not exists) &
   *                     rename all data/tail objects to orig object name and update
   *                     metadata of the orig object.
   */
  // 将会话清单中的一条分段记录包装成可列举的分段对象。
  class DBMultipartPart : public StoreMultipartPart {
  protected:
    // 按值保存编号、大小、标签及可选校验和。
    RGWUploadPartInfo info; /* XXX: info contains manifest also which is not needed */

  public:
    // 创建后由列表遍历填充分段记录。
    DBMultipartPart() = default;
    // 释放包装器不会移除数据库中的分段。
    virtual ~DBMultipartPart() = default;

    // 完成上传时需读取实际大小和计费大小两个字段。
    virtual RGWUploadPartInfo& get_info() { return info; }
    // 复制清单项，使原列表弹出后仍能使用。
    virtual void set_info(const RGWUploadPartInfo& _info) { info = _info; }
    // 返回上传者指定的段号，供排序和分页使用。
    virtual uint32_t get_num() { return info.num; }
    // 分段大小接口按计费字节数返回，最小尺寸检查也使用该值。
    virtual uint64_t get_size() { return info.accounted_size; }
    // 借出登记时保存的分段标签。
    virtual const std::string& get_etag() { return info.etag; }
    // 引用指向本地记录中的分段修改时间。
    virtual ceph::real_time& get_mtime() { return info.modified; }
    // 未登记独立校验和时返回空可选值。
    virtual const std::optional<rgw::cksum::Cksum>& get_cksum() {
      return info.cksum;
    }
  };

  // 维护最终对象名、上传标识及组合元数据名之间的对应关系。
  class DBMPObj {
    // 保存最终对象的原始名称，允许名称中包含点号。
    std::string oid; // object name
    // 区分同一对象的多次上传。
    std::string upload_id;
    // 会话元数据名由对象名与上传标识拼成。
    std::string meta; // multipart meta object = <oid>.<upload_id>
  public:
    // 空构造等待显式初始化或解析组合名。
    DBMPObj() {}
    // 已知对象名和上传标识时直接组合。
    DBMPObj(const std::string& _oid, const std::string& _upload_id) {
      init(_oid, _upload_id, _upload_id);
    }
    // 可选值缺失时把输入视为完整元数据名。
    DBMPObj(const std::string& _oid, std::optional<std::string> _upload_id) {
      // 即使传入空字符串，只要可选值存在也走显式组合路径。
      if (_upload_id) {
        init(_oid, *_upload_id, *_upload_id);
      } else {
        // 构造函数未向外报告解析失败。
        from_meta(_oid);
      }
    }
    // 两参数入口复用相同的名称生成规则。
    void init(const std::string& _oid, const std::string& _upload_id) {
      init(_oid, _upload_id, _upload_id);
    }
    // 组合只用对象名和上传标识，额外的分段字符串不参与。
    void init(const std::string& _oid, const std::string& _upload_id, const std::string& part_unique_str) {
      // 空对象名会清除上一次保存的全部键。
      if (_oid.empty()) {
        clear();
        return;
      }
      // 保存两段原始值并同步更新组合名。
      oid = _oid;
      upload_id = _upload_id;
      meta = oid + "." + upload_id;
    }
    // 返回会话标识，写入器会复制它。
    const std::string& get_upload_id() const {
      return upload_id;
    }
    // 返回最终对象名，供分段操作选择哈希来源。
    const std::string& get_key() const {
      return oid;
    }
    // 取得上传元数据对象所用的名称。
    const std::string& get_meta() const { return meta; }
    // 从组合名反解会话，分隔规则只看最后一个点。
    bool from_meta(const std::string& meta) {
      int end_pos = meta.length();
      // 从右端查找可保留对象名内部的点号。
      int mid_pos = meta.rfind('.', end_pos - 1); // <key>.<upload_id>
      // 找不到分隔符时直接失败，原字段保持不变。
      if (mid_pos < 0)
        return false;
      // 分隔符左侧作为对象名，右侧作为上传标识。
      oid = meta.substr(0, mid_pos);
      upload_id = meta.substr(mid_pos + 1, end_pos - mid_pos - 1);
      // 重新生成组合名，左侧为空时初始化会清空全部字段。
      init(oid, upload_id, upload_id);
      return true;
    }
    // 一起清空三项，避免留下不匹配的组合键。
    void clear() {
      oid = "";
      meta = "";
      upload_id = "";
    }
  };

  // 管理上传会话的元数据、分段列表和最终主对象提交。
  class DBMultipartUpload : public StoreMultipartUpload {
    // 通过所属驱动取得数据库和头部读取上限。
    DBStore* store;
    // 维护会话记录与最终对象使用的不同名称。
    DBMPObj mp_obj;
    // 保存创建句柄时传入的所有者副本。
    ACLOwner owner;
    // 初始化写元数据时可由底层回填修改时间。
    ceph::real_time mtime;
    // 缓存从元数据头解码的放置规则，空值表示尚需读取。
    rgw_placement_rule placement;

  public:
    // 基类关联所属桶，成员分别保存会话键和调用方提供的资料。
    DBMultipartUpload(DBStore* _store, Bucket* _bucket, const std::string& oid, std::optional<std::string> upload_id, ACLOwner _owner, ceph::real_time _mtime) : StoreMultipartUpload(_bucket), store(_store), mp_obj(oid, upload_id), owner(_owner), mtime(_mtime) {}
    // 销毁句柄不会自动中止上传。
    virtual ~DBMultipartUpload() = default;

    // 返回组合元数据名，尚未包含命名空间参数。
    virtual const std::string& get_meta() const { return mp_obj.get_meta(); }
    // 返回合并完成后使用的对象名。
    virtual const std::string& get_key() const { return mp_obj.get_key(); }
    // 取得区分本次上传的数据标识。
    virtual const std::string& get_upload_id() const { return mp_obj.get_upload_id(); }
    // 借出会话构造时保存的所有者。
    virtual const ACLOwner& get_owner() const override { return owner; }
    // 返回本地会话时间的可修改引用。
    virtual ceph::real_time& get_mtime() { return mtime; }
    // 每次创建一个绑定到分段命名空间的元数据句柄。
    virtual std::unique_ptr<rgw::sal::Object> get_meta_obj() override;
    // 生成上传标识并持久化放置参数及会话属性。
    virtual int init(const DoutPrefixProvider* dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs) override;
    // 从大于标记的段号开始，按编号有序返回限定条数。
    virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			 int num_parts, int marker,
			 int* next_marker, bool* truncated, optional_yield y,
			 bool assume_unsorted = false) override;
    // 请求删除会话元数据，缺失时报告上传不存在。
    virtual int abort(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y) override;
    // 校验段号、标签及大小后写主对象，元数据清理由上层另行发起。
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
  // 不支持清除与完成请求并发产生的孤立分段。
  virtual int cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                     CephContext *cct, optional_yield y,
                                     const rgw_obj& obj,
                                     std::list<rgw_obj_index_key>& remove_objs,
                                     prefix_map_t& processed_prefixes) override;
    // 规则和属性输出均可省略，返回的规则指针借用本会话缓存。
    virtual int get_info(const DoutPrefixProvider *dpp, optional_yield y, rgw_placement_rule** rule, rgw::sal::Attrs* attrs = nullptr) override;
    // 创建只负责一个段号的写入器，单段完成后仍需完成会话。
    virtual std::unique_ptr<Writer> get_writer(const DoutPrefixProvider *dpp,
			  optional_yield y,
			  rgw::sal::Object* obj,
			  const ACLOwner& owner,
			  const rgw_placement_rule *ptail_placement_rule,
			  uint64_t part_num,
			  const std::string& part_num_str) override;
  };

  // 把对象键、所属桶和缓存状态连接到数据库读写操作。
  class DBObject : public StoreObject {
    private:
      // 对象借用所属驱动，不持有独立连接。
      DBStore* store;
      // 对象策略缓存在本地，设置它不会直接更新编码属性。
      RGWAccessControlPolicy acls;

    public:
      // 一次条件读持有独立数据库目标和读取状态。
      struct DBReadOp : public ReadOp {
        private:
          // 借用源句柄，准备成功时回填实例键和对象大小。
          DBObject* source;
          // 保留可选请求上下文，本驱动工厂传入空指针。
          RGWObjectCtx* octx;
          // 目标保存桶和对象定位信息，须比下方读操作存活更久。
          DB::Object op_target;
          // 读操作借用目标，保存准备阶段解析的对象状态。
          DB::Object::Read parent_op;

        public:
          // 用源对象当前绑定的桶和键建立读目标。
          DBReadOp(DBObject *_source, RGWObjectCtx *_octx);

          // 先解析版本并检查条件，再供调用方读取正文。
          virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) override;

	  /*
	   * Both `read` and `iterate` read up through index `end`
	   * *inclusive*. The number of bytes that could be returned is
	   * `end - ofs + 1`.
	   */
	  // 两端均为字节下标，末位置包含在返回范围内。
	  virtual int read(int64_t ofs, int64_t end, bufferlist& bl,
			   optional_yield y,
			   const DoutPrefixProvider* dpp) override;
	  // 将同样的闭区间交由回调逐段消费。
	  virtual int iterate(const DoutPrefixProvider* dpp, int64_t ofs,
			      int64_t end, RGWGetDataCB* cb,
			      optional_yield y) override;

	  // 单个属性不存在与对象不存在有不同错误码。
	  virtual int get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y) override;
      };

      // 删除操作允许上层先填写版本状态和删除条件。
      struct DBDeleteOp : public DeleteOp {
        private:
          // 保存源对象的非拥有指针。
          DBObject* source;
          // 从源句柄提取桶和键，供底层删除使用。
          DB::Object op_target;
          // 持有映射后的删除参数及完成结果。
          DB::Object::Delete parent_op;

        public:
          // 创建操作只绑定目标，尚未发出删除。
          DBDeleteOp(DBObject* _source);

          // 成功后导出底层的删除标记和版本信息。
          virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;
      };

      // 默认构造未绑定数据库驱动。
      DBObject() = default;

      // 仅凭键构造时，访问桶信息前还需关联桶。
      DBObject(DBStore *_st, const rgw_obj_key& _k)
        : StoreObject(_k),
        store(_st),
        acls() {}

      // 由桶创建对象时即可获得完整的桶和键定位信息。
      DBObject(DBStore *_st, const rgw_obj_key& _k, Bucket* _b)
        : StoreObject(_k, _b),
        store(_st),
        acls() {}

      // 复制对象状态时保留原驱动关联。
      DBObject(DBObject& _o) = default;

      virtual unsigned get_subsys() { return ceph_subsys_rgw_dbstore; };
      // 简化入口只下传桶版本状态，不使用外部版本跟踪器。
      virtual int delete_object(const DoutPrefixProvider* dpp,
          optional_yield y,
          uint32_t flags,
          std::list<rgw_obj_index_key>* remove_objs,
          RGWObjVersionTracker* objv) override;
      // 复制尚未搬运正文，加解密及目标条件请求会被拒绝。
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
      // 读出当前对象持有的本地访问策略。
      virtual RGWAccessControlPolicy& get_acl(void) override { return acls; }
      // 只替换缓存策略，持久化需另走属性写入。
      virtual int set_acl(const RGWAccessControlPolicy& acl) override { acls = acl; return 0; }

      // 待写集合可为空指针，删除集合单独传入。
      virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs, Attrs* delattrs, optional_yield y, uint32_t flags) override;

      // 已完成对象的分段枚举不支持，上传中的清单由会话提供。
      /** If multipart, enumerate (a range [marker..marker+[min(max_parts, parts_count-1)] of) parts of the object */
      virtual int list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			   int max_parts, int marker, int* next_marker,
			   bool* truncated, list_parts_each_t&& each_func,
			   optional_yield y) override;

      // 当前始终无法确认跨区域同步已完成。
      bool is_sync_completed(const DoutPrefixProvider* dpp, optional_yield y,
                             const ceph::real_time& obj_mtime) override;
      // 加载状态后保留请求原始对象键及原子和预取标志。
      virtual int load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh = true) override;
      // 通过读准备刷新属性、大小和时间。
      virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) override;
      // 修改单项前先读取现有集合，写回失败时缓存可能已变。
      virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val, optional_yield y, const DoutPrefixProvider* dpp,
	                           uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
      // 只传待删键，不需要调用者提供旧值。
      virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name, optional_yield y) override;
      // 当前不依据对象元数据判定过期。
      virtual bool is_expired() override;
      // 将随机版本实例写入当前对象键。
      virtual void gen_rand_obj_instance_name() override;
      // 复制句柄不产生新的数据库对象记录。
      virtual std::unique_ptr<Object> clone() override {
        return std::unique_ptr<Object>(new DBObject(*this));
      }
      // 返回只维护本地持锁标志的分段序列化器。
      virtual std::unique_ptr<MPSerializer> get_serializer(const DoutPrefixProvider *dpp,
							   optional_yield y,
							   const std::string& lock_name) override;
      // 将目标放置规则交给当前对象所属的数据库。
      virtual int transition(Bucket* bucket,
          const rgw_placement_rule& placement_rule,
          const real_time& mtime,
          uint64_t olh_epoch,
          const DoutPrefixProvider* dpp,
          optional_yield y,
          uint32_t flags) override;
      // 默认单区域下所有放置规则均被视为相同。
      virtual bool placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2) override;
      virtual int dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f) override;

      /* Swift versioning */
      // Swift 恢复入口不填充是否恢复的输出。
      virtual int swift_versioning_restore(const ACLOwner& owner,
          const rgw_user& remote_user, bool& restored,
          const DoutPrefixProvider* dpp, optional_yield y) override;
      // 版本复制入口不生成历史副本。
      virtual int swift_versioning_copy(const ACLOwner& owner,
          const rgw_user& remote_user, const DoutPrefixProvider* dpp,
          optional_yield y) override;

      /* OPs */
      // 创建读操作后仍需调用准备接口。
      virtual std::unique_ptr<ReadOp> get_read_op() override;
      // 创建独立删除操作以接收调用方的条件。
      virtual std::unique_ptr<DeleteOp> get_delete_op() override;

      /* OMAP */
      // 按给定键集合读取对象映射值。
      virtual int omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
          const std::set<std::string>& keys,
          Attrs* vals) override;
      // 写单个映射项时将存在性要求传给数据库。
      virtual int omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val,
          bool must_exist, optional_yield y) override;
      // 此接口不会实际更换对象所有者。
      virtual int chown(const DoutPrefixProvider* dpp,
                        const rgw_owner& new_owner,
                        const std::string& new_owner_name,
                        optional_yield y) override;
    private:
      // 将属性和大小输出绑定到当前状态，可另传目标对象指针。
      int read_attrs(const DoutPrefixProvider* dpp, DB::Object::Read &read_op, optional_yield y, rgw_obj* target_obj = nullptr);
  };

  // 模拟分段上传持锁状态，各实例之间没有共享锁。
  class MPDBSerializer : public StoreMPSerializer {

  public:
    // 不保存锁名和对象，无法按名称协调其他请求。
    MPDBSerializer(const DoutPrefixProvider *dpp, DBStore* store, DBObject* obj, const std::string& lock_name) {}

    // 忽略租期，只把本地持锁标志设为真。
    virtual int try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y) override;
    // 清除本地标志，不向数据库发送解锁请求。
    virtual int unlock(const DoutPrefixProvider* dpp, optional_yield y) override;
  };

  // 普通对象写入器将头部留到完成阶段，尾部按块提前提交。
  class DBAtomicWriter : public StoreWriter {
    protected:
    // 通过驱动取得头部容量和尾块大小限制。
    rgw::sal::DBStore* store;
    // 借用调用方的所有者资料，底层写头另从桶信息取所有者。
    const ACLOwner& owner;
	// 保留可选的尾部放置规则指针，此路径按数据库块大小切分。
	const rgw_placement_rule *ptail_placement_rule;
	// 保存逻辑头时期，本写入器未据此执行版本校验。
	uint64_t olh_epoch;
	// 借用请求标签，数据库对象标识由准备阶段另行决定。
	const std::string& unique_tag;
    // 持有按请求键和桶重新构造的对象句柄。
    DBObject obj;
    // 头部与尾块共享该目标中确定的对象标识。
    DB::Object op_target;
    // 底层写操作借用目标，元数据可指向下方头部缓冲。
    DB::Object::Write parent_op;
    // 自首次输入起累计字节数，包含尚未提交的缓存。
    uint64_t total_data_size = 0; /* for total data being uploaded */
    // 随主对象记录一起写出的正文前缀。
    bufferlist head_data;
    // 跨次调用保存未凑满一个数据库块的尾部字节。
    bufferlist tail_part_data;
    // 当前待写尾块在对象中的字节起点，首次积累时赋值。
    uint64_t tail_part_offset;
    // 尚待写出的尾部字节数，零表示下一块需重新记录起点。
    uint64_t tail_part_size = 0; /* corresponds to each tail part being
                                  written to dbstore */

    public:
    // 调用方须保证所借用的桶与请求资料在使用期间有效。
    DBAtomicWriter(const DoutPrefixProvider *dpp,
	    	    optional_yield y,
		        rgw::sal::Object* obj,
		        DBStore* _store,
    		    const ACLOwner& _owner,
	    	    const rgw_placement_rule *_ptail_placement_rule,
		        uint64_t _olh_epoch,
		        const std::string& _unique_tag);
    // 析构没有隐式冲刷或回滚逻辑。
    ~DBAtomicWriter() = default;

    // prepare to start processing object data
    // 接收首批正文前确定数据库对象标识。
    virtual int prepare(optional_yield y) override;

    // Process a bufferlist
    // 顺序提供正文和字节偏移，结束时传空缓冲冲刷尾块。
    virtual int process(bufferlist&& data, uint64_t offset) override;

    // complete the operation and make its result visible to clients
    // 提交头部和属性并返回写入状态，可选回填取消标志。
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

  // 单段写入器把正文作为数据块保存，再向会话登记分段。
  class DBMultipartWriter : public StoreWriter {
  protected:
    // 借用驱动读取数据库的单块字节上限。
    rgw::sal::DBStore* store;
    // 保存请求所有者引用，分段清单只登记段信息。
    const ACLOwner& owner;
	// 借用尾部放置参数，分段切块仍按数据库上限。
	const rgw_placement_rule *ptail_placement_rule;
	// 此成员未由分段构造函数初始化，当前流程未读取。
	uint64_t olh_epoch;
    // 借用最终对象句柄取得名称和桶信息。
    rgw::sal::Object* head_obj;
    // 复制上传标识，使写入器不依赖会话句柄继续存活。
    std::string upload_id;
    // 以整数保存段号，构造参数为更宽的无符号类型。
    int part_num;
    // 保存组合名称，实际写数据另使用目标和分段后缀。
    std::string oid; /* object->name() + "." + "upload_id" + "." + part_num */
    // 独占用于追加清单记录的上传元数据句柄。
    std::unique_ptr<rgw::sal::Object> meta_obj;
    // 正文目标用最终对象键和上传标识定位。
    DB::Object op_target;
    // 写操作借用正文目标并保存分段后缀。
    DB::Object::Write parent_op;
    // 保留原段号字符串，实际后缀按数值重新生成。
    std::string part_num_str;
    // 只累计本段已接收的字节，登记时也用作计费大小。
    uint64_t total_data_size = 0; /* for total data being uploaded */
    // 分段不内嵌正文前缀，此头部缓冲保持为空。
    bufferlist head_data;
    // 暂存本段未满一块的数据，供下次输入续接。
    bufferlist tail_part_data;
    // 记录缓冲首字节在本段内的偏移。
    uint64_t tail_part_offset;
    // 当前待写字节数为零时不使用旧偏移。
    uint64_t tail_part_size = 0; /* corresponds to each tail part being
                                  written to dbstore */

public:
    // 从上传会话复制标识并取得独立元数据句柄。
    DBMultipartWriter(const DoutPrefixProvider *dpp,
		       optional_yield y, MultipartUpload* upload,
		       rgw::sal::Object* obj,
		       DBStore* _store,
		       const ACLOwner& owner,
		       const rgw_placement_rule *ptail_placement_rule,
		       uint64_t part_num, const std::string& part_num_str);
    // 销毁写入器不会自动登记分段。
    ~DBMultipartWriter() = default;

    // prepare to start processing object data
    // 用上传标识和段号设置数据库分段后缀。
    virtual int prepare(optional_yield y) override;

    // Process a bufferlist
    // 每个分段独立计偏移，空输入提交最后的短块。
    virtual int process(bufferlist&& data, uint64_t offset) override;

    // complete the operation and make its result visible to clients
    // 只更新会话分段清单，最终对象由上传完成接口写入。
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

  // 数据库存储驱动向网关提供用户、桶、对象和写入器工厂。
  class DBStore : public StoreDriver {
    private:
      /* DBStoreManager is used in case multiple
       * connections are needed one for each tenant.
       */
      // 工厂移交的连接管理器由驱动析构时释放。
      DBStoreManager *dbsm;
      /* default db (single connection). If needed
       * multiple db handles (for eg., one for each tenant),
       * use dbsm->getDB(tenant) */
      // 默认连接由管理器提供，常规读写直接使用该指针。
      DB *db;
      // 内嵌默认区域，其引用不能超出驱动寿命。
      DBZone zone;
      // 保存同步模块引用，此实现没有在初始化时装配模块。
      RGWSyncModuleInstanceRef sync_module;
      // 初始化时创建的生命周期处理器，是否启动线程另由开关决定。
      RGWLC* lc;
      // 借用网关运行上下文供生命周期初始化。
      CephContext *cct;
      // 保存初始化调用提供的日志前缀对象。
      const DoutPrefixProvider *dpp;
      // 默认不启动生命周期工作线程。
      bool use_lc_thread;

    public:
      // 构造时只建立默认区域，数据库句柄由工厂随后绑定。
      DBStore(): dbsm(nullptr), zone(this), cct(nullptr), dpp(nullptr),
                 use_lc_thread(false) {}
      // 析构释放连接管理器，句柄集中关闭另见收尾接口。
      ~DBStore() { delete dbsm; }

      // 在初始化前选择是否启动生命周期线程。
      DBStore& set_run_lc_thread(bool _use_lc_thread) {
        use_lc_thread = _use_lc_thread;
        // 返回自身以便工厂接续调用初始化。
        return *this;
      }

      // 初始化后台组件，返回值取自垃圾回收创建操作。
      virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp) override;

      // 驱动名与存储工厂选择数据库分支的配置值对应。
      virtual const std::string get_name() const override {
        return "dbstore";
      }

      // 按用户键创建尚未查询的句柄。
      virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
      // 访问密钥查询成功后移交含属性和版本的用户句柄。
      virtual int get_user_by_access_key(const DoutPrefixProvider *dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user) override;
      // 邮箱查询失败时不替换用户输出。
      virtual int get_user_by_email(const DoutPrefixProvider *dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user) override;
      // 不支持按 Swift 身份查用户。
      virtual int get_user_by_swift(const DoutPrefixProvider *dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user) override;

      // 账户标识查询不会填充资料和版本。
      int load_account_by_id(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view id,
                             RGWAccountInfo& info,
                             Attrs& attrs,
                             RGWObjVersionTracker& objv) override;
      // 不提供按租户及账户名查找的能力。
      int load_account_by_name(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               std::string_view tenant,
                               std::string_view name,
                               RGWAccountInfo& info,
                               Attrs& attrs,
                               RGWObjVersionTracker& objv) override;
      // 邮件解析只接入用户，账户查询返回不支持。
      int load_account_by_email(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view email,
                                RGWAccountInfo& info,
                                Attrs& attrs,
                                RGWObjVersionTracker& objv) override;
      // 无法通过本驱动创建或覆盖账户。
      int store_account(const DoutPrefixProvider* dpp,
                        optional_yield y, bool exclusive,
                        const RGWAccountInfo& info,
                        const RGWAccountInfo* old_info,
                        const Attrs& attrs,
                        RGWObjVersionTracker& objv) override;
      // 账户删除不会进入数据库版本检查。
      int delete_account(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         const RGWAccountInfo& info,
                         RGWObjVersionTracker& objv) override;

      // 同步统计接口未更新统计或时间输出。
      int load_stats(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     const rgw_owner& owner,
                     RGWStorageStats& stats,
                     ceph::real_time& last_synced,
                     ceph::real_time& last_updated) override;
      // 异步查询返回不支持，调用方不会收到完成通知。
      int load_stats_async(const DoutPrefixProvider* dpp,
                           const rgw_owner& owner,
                           boost::intrusive_ptr<ReadStatsCB> cb) override;
      // 所有者统计重置未实现。
      int reset_stats(const DoutPrefixProvider *dpp,
                      optional_yield y,
                      const rgw_owner& owner) override;
      // 刷新完成入口直接通过，未写统计标记。
      int complete_flush_stats(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               const rgw_owner& owner) override;

      // 通过用户邮箱取得用户型所有者标识。
      int load_owner_by_email(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view email,
                              rgw_owner& owner) override;

      // 不提供账户角色数量。
      int count_account_roles(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view account_id,
                              uint32_t& count) override;
      // 不支持账户角色的路径筛选和分页。
      int list_account_roles(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view account_id,
                             std::string_view path_prefix,
                             std::string_view marker,
                             uint32_t max_items,
                             RoleList& listing) override;

      // 不支持账户内按用户名查找。
      int load_account_user_by_name(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    std::string_view tenant,
                                    std::string_view username,
                                    std::unique_ptr<User>* user) override;
      // 无法取得账户用户总数。
      int count_account_users(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view account_id,
                              uint32_t& count) override;
      // 不提供账户用户列表页。
      int list_account_users(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view account_id,
                             std::string_view tenant,
                             std::string_view path_prefix,
                             std::string_view marker,
                             uint32_t max_items,
                             UserList& listing) override;

      // 不支持凭组标识加载组资料。
      int load_group_by_id(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view id,
                           RGWGroupInfo& info, Attrs& attrs,
                           RGWObjVersionTracker& objv) override;
      // 不支持账户内的组名查找。
      int load_group_by_name(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view account_id,
                             std::string_view name,
                             RGWGroupInfo& info, Attrs& attrs,
                             RGWObjVersionTracker& objv) override;
      // 组信息和属性不能通过此入口写入。
      int store_group(const DoutPrefixProvider* dpp, optional_yield y,
                      const RGWGroupInfo& info, const Attrs& attrs,
                      RGWObjVersionTracker& objv, bool exclusive,
                      const RGWGroupInfo* old_info) override;
      // 删除组返回不支持，未改变组记录。
      int remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                       const RGWGroupInfo& info,
                       RGWObjVersionTracker& objv) override;
      // 不提供按组列举成员的结果。
      int list_group_users(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view tenant,
                           std::string_view id,
                           std::string_view marker,
                           uint32_t max_items,
                           UserList& listing) override;
      // 不支持统计账户下的组数。
      int count_account_groups(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               std::string_view account_id,
                               uint32_t& count) override;
      // 不支持按路径获取账户组列表。
      int list_account_groups(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view account_id,
                              std::string_view path_prefix,
                              std::string_view marker,
                              uint32_t max_items,
                              GroupList& listing) override;

      // 按键创建尚未绑定桶的对象句柄。
      virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
      // 集群标识使用固定占位值。
      virtual std::string get_cluster_id(const DoutPrefixProvider* dpp, optional_yield y);
      // 已有桶信息时直接包装为桶句柄。
      std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i) override;
      // 加载失败时也可能已有输出句柄，应检查返回码。
      int load_bucket(const DoutPrefixProvider *dpp, const rgw_bucket& b,
                      std::unique_ptr<Bucket>* bucket, optional_yield y) override;
      // 按所有者列桶，截断且非空时用本页末桶名续查。
      int list_buckets(const DoutPrefixProvider *dpp,
          const rgw_owner& owner, const std::string& tenant,
          const std::string& marker, const std::string& end_marker,
          uint64_t max, bool need_stats, BucketList& buckets, optional_yield y) override;
      // 单区域下驱动始终承担元数据主站角色。
      virtual bool is_meta_master() override;
      // 返回内嵌区域地址，所有权仍属驱动。
      virtual Zone* get_zone() { return &zone; }
      // 传入序号不会生成非空区域标识。
      virtual std::string zone_unique_id(uint64_t unique_num) override;
      // 当前事务标识固定为空串。
      virtual std::string zone_unique_trans_id(const uint64_t unique_num) override;
      // 无论指定何种标识都返回新建的默认主区域组。
      virtual int get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zonegroup) override;
      // 将当前区域标识追加到给定列表。
      virtual int list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids) override;
      // 集群统计未回填容量信息。
      virtual int cluster_stat(RGWClusterStat& stats) override;
      // 创建生命周期任务访问器，与后台处理器分开持有。
      virtual std::unique_ptr<Lifecycle> get_lifecycle(void) override;
      // 不提供对象恢复操作实例。
      virtual std::unique_ptr<Restore> get_restore(void) override;
      // 当前没有实际处理过期对象。
      virtual bool process_expired_objects(const DoutPrefixProvider *dpp, optional_yield y) override;

  // 请求路径将单个事件封装为通知接口。
  virtual std::unique_ptr<Notification> get_notification(
    rgw::sal::Object* obj, rgw::sal::Object* src_obj, req_state* s,
    rgw::notify::EventType event_type, optional_yield y, const std::string* object_name) override;

  // 批量事件路径同样返回无实际投递动作的通知对象。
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

  // 账户主题分页返回不支持。
  int list_account_topics(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          std::string_view account_id,
                          std::string_view marker,
                          uint32_t max_items,
                          TopicList& listing) override;

      // 无法添加持久通知队列。
      int add_persistent_topic(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               const std::string& topic_queue) override;
      // 无法移除持久通知队列。
      int remove_persistent_topic(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  const std::string& topic_queue) override;

      // 借出驱动初始化时创建的生命周期处理器。
      virtual RGWLC* get_rgwlc(void) override;
      // 没有后台恢复处理器可供调度。
      virtual rgw::restore::Restore* get_rgwrestore(void) override { return NULL; }
      // 未提供协程管理器注册表。
      virtual RGWCoroutinesManagerRegistry* get_cr_registry() override { return NULL; }
      // 用量批次不会通过此入口持久化。
      virtual int log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y) override;
      // 操作日志写入当前直接返回成功。
      virtual int log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl) override;
      // 不会向服务映射注册实例。
      virtual int register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type,
          const std::map<std::string, std::string>& meta) override;
      // 各级限速输出沿用调用者原值。
      virtual void get_ratelimit(
          RGWRateLimitInfo& bucket_ratelimit,
          RGWRateLimitInfo& user_ratelimit,
          RGWRateLimitInfo& account_ratelimit,
          RGWRateLimitInfo& anon_ratelimit) override;
      // 该接口不会加载全局配额。
      virtual void get_quota(RGWQuota& quota) override;
    // 逐项尝试切换桶暂停位，返回最后一次失败。
    virtual int set_buckets_enabled(const DoutPrefixProvider *dpp, std::vector<rgw_bucket>& buckets, bool enabled, optional_yield y) override;
      // 成功返回时也未提供同步策略处理器。
      virtual int get_sync_policy_handler(const DoutPrefixProvider *dpp,
          std::optional<rgw_zone_id> zone,
          std::optional<rgw_bucket> bucket,
          RGWBucketSyncPolicyHandlerRef *phandler,
          optional_yield y) override;
      // 没有针对来源区域的数据同步管理器。
      virtual RGWDataSyncStatusManager* get_data_sync_manager(const rgw_zone_id& source_zone) override;
      // 元数据分片唤醒请求不会触发调度。
      virtual void wakeup_meta_sync_shards(std::set<int>& shard_ids) override { return; }
      // 收到数据变更通知时也不唤醒同步任务。
      virtual void wakeup_data_sync_shards(const DoutPrefixProvider *dpp,
					   const rgw_zone_id& source_zone,
					   boost::container::flat_map<
					     int,
					   boost::container::flat_set<rgw_data_notify_entry>>& shard_ids) override { return; }
      // 清空用量入口没有实际删除动作。
      virtual int clear_usage(const DoutPrefixProvider *dpp, optional_yield y) override { return 0; }
      // 全局用量结果和迭代位置均不会更新。
      virtual int read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
          uint32_t max_entries, bool *is_truncated,
          RGWUsageIter& usage_iter,
          std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override;
      // 时间区间裁剪当前不改变用量记录。
      virtual int trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y) override;
      // 配置键读取直接返回不支持。
      virtual int get_config_key_val(std::string name, bufferlist* bl) override;
      // 遍历初始化不会分配元数据句柄。
      virtual int meta_list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void** phandle) override;
      // 下一页接口没有填充键或截断输出。
      virtual int meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle, int max, std::list<std::string>& keys, bool* truncated) override;
      // 结束遍历时没有底层资源回收动作。
      virtual void meta_list_keys_complete(void* handle) override;
      // 没有可恢复的元数据遍历位置。
      virtual std::string meta_get_marker(void *handle) override;
      // 元数据删除入口未移除键值。
      virtual int meta_remove(const DoutPrefixProvider *dpp, std::string& metadata_key, optional_yield y) override;

      // 返回驱动保存的同步模块引用，使用前需确认有实例。
      virtual const RGWSyncModuleInstanceRef& get_sync_module() { return sync_module; }
      // 此驱动不生成主机标识。
      virtual std::string get_host_id() { return ""; }

      // 返回脚本管理占位对象，不会据路径加载包。
      std::unique_ptr<LuaManager> get_lua_manager(const std::string& luarocks_path) override;
      // 按角色描述构造时返回空指针。
      virtual std::unique_ptr<RGWRole> get_role(std::string name,
          std::string tenant,
          rgw_account_id account_id,
          std::string path="",
          std::string trust_policy="",
          std::string description="",
          std::string max_session_duration_str="",
          std::multimap<std::string,std::string> tags={}) override;
      // 角色标识查找没有可返回的实例。
      virtual std::unique_ptr<RGWRole> get_role(std::string id) override;
      // 已有角色信息也不会得到角色包装对象。
      virtual std::unique_ptr<RGWRole> get_role(const RGWRoleInfo& info) override;
      // 列举角色未填写分页结果。
      int list_roles(const DoutPrefixProvider *dpp,
                     optional_yield y,
                     const std::string& tenant,
                     const std::string& path_prefix,
                     const std::string& marker,
                     uint32_t max_items,
                     RoleList& listing) override;
      // 身份提供方配置写入返回不支持。
      int store_oidc_provider(const DoutPrefixProvider *dpp,
                              optional_yield y,
                              const RGWOIDCProviderInfo& info,
                              bool exclusive,
                              RGWObjVersionTracker* objv_tracker) override;
      // 身份提供方读取不返回资料或版本。
      int load_oidc_provider(const DoutPrefixProvider *dpp,
                             optional_yield y,
                             std::string_view tenant,
                             std::string_view url,
                             RGWOIDCProviderInfo& info,
                             RGWObjVersionTracker* objv_tracker) override;
      // 按地址删除身份提供方未实现。
      int delete_oidc_provider(const DoutPrefixProvider *dpp,
                               optional_yield y,
                               std::string_view tenant,
                               std::string_view url) override;
      // 提供方列表接口保留调用方原有内容。
      virtual int get_oidc_providers(const DoutPrefixProvider* dpp,
          optional_yield y,
          std::string_view tenant,
          std::vector<RGWOIDCProviderInfo>& providers) override;
      // 不提供追加写入器，已有计费大小也不会回填。
      virtual std::unique_ptr<Writer> get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size) override;
      // 为普通上传创建独占写入器，调用者依次准备、送入数据、冲刷并完成。
      virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag) override;

      // 从默认区域的放置配置读取压缩类型。
      virtual const std::string& get_compression_type(const rgw_placement_rule& rule) override;
      // 当前放置检查不拒绝任何规则。
      virtual bool valid_placement(const rgw_placement_rule& rule) override;
      // 不支持向量桶加载，普通桶接口另行提供。
      int load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<VectorBucket>* bucket, optional_yield y) override { return -ENOTSUP; }
      // 不支持按命名空间分页列举向量桶。
      int list_vector_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& ns,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, BucketList& buckets,
			     optional_yield y) override { return -ENOTSUP; }

      // 通过管理器集中销毁所有数据库句柄。
      virtual void finalize(void) override;

      // 从已绑定的默认数据库取得上下文，需要工厂先设置连接。
      virtual CephContext *ctx(void) override {
        return db->ctx();
      }

      virtual void register_admin_apis(RGWRESTMgr* mgr) override { };

      /* Unique to DBStore */
      // 接管管理器指针，供终止和析构时使用。
      void setDBStoreManager(DBStoreManager *stm) { dbsm = stm; }
      // 借出管理器，调用方不负责释放。
      DBStoreManager *getDBStoreManager(void) { return dbsm; }

      // 设置常规请求共用的默认数据库句柄。
      void setDB(DB * st) { db = st; }
      // 返回默认连接，未按请求租户重新选择。
      DB *getDB(void) { return db; }

      // 空租户返回默认连接，其他租户只查已有句柄，未命中返回空指针。
      DB *getDB(std::string tenant) { return dbsm->getDB(tenant, false); }
  };

} } // namespace rgw::sal
