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

/**
 * @brief State for a StoreObject
 */
// 保存对象定位信息、访问意图和本次读取所得的状态。
struct RGWObjState {
  // 桶、对象键和实例共同定位访问目标。
  rgw_obj obj;
  // 要求后端按原子访问语义处理该对象。
  bool is_atomic{false};
  // 标记属性是否已装入，空属性表也可能有效。
  bool has_attrs{false};
  // 尚未查询时默认也为假，单看此位无法断言后端缺失。
  bool exists{false};
  // 标识当前版本是否为删除标记。
  bool is_dm{false};
  // 记录对象实际数据长度，单位为字节。
  uint64_t size{0}; //< size of raw object
  // 统计按压缩和加密前的字节数记账。
  uint64_t accounted_size{0}; //< size before compression, encryption
  // 对象修改时间可用于条件请求。
  ceph::real_time mtime;
  // 保存后端返回的对象版本序号。
  uint64_t epoch{0};
  // 头对象的标记用于识别并发替换。
  bufferlist obj_tag;
  // 尾部数据的标记可与头对象标记不同。
  bufferlist tail_tag;
  // 本轮写入用该标记关联索引准备操作。
  std::string write_tag;
  // 标记由本地合成时不能当作后端真实属性比较。
  bool fake_tag{false};
  // 保存影子对象的名称。
  std::string shadow_obj;
  // 标出是否已有可复用的数据缓冲。
  bool has_data{false};
  // 保存随状态读入的正文片段。
  bufferlist data;
  // 控制后续读取是否尝试预取正文。
  bool prefetch_data{false};
  // 标识对象是否为版本化对象的逻辑头。
  bool is_olh{false};
  // 逻辑头的标记用于区分不同代的头记录。
  bufferlist olh_tag;
  // 记录对象属性中的归置组版本。
  uint64_t pg_ver{false};
  // 来源区域短编号与版本信息一起用于区分跨区更新。
  uint32_t zone_short_id{0};
  // 保存当前对象的压缩状态。
  bool compressed{false};

  /* important! don't forget to update copy constructor */

  // 跟踪读到的版本和待写版本，供条件更新使用。
  RGWObjVersionTracker objv_tracker;

  // 属性按名称索引，缓冲链保留原始编码。
  std::map<std::string, ceph::buffer::list> attrset;

  // 新状态尚未确认对象存在或载入属性。
  RGWObjState() {};
  // 此处选择性复制，删除标记、逻辑头标记值、来源区域和属性表仍取默认值。
  RGWObjState(const RGWObjState &rhs) : obj(rhs.obj) {
    // 保留原子访问要求和加载标志，即使属性表未随之复制。
    is_atomic = rhs.is_atomic;
    has_attrs = rhs.has_attrs;
    exists = rhs.exists;
    // 同时保留实际长度和计费长度，避免混用两种口径。
    size = rhs.size;
    accounted_size = rhs.accounted_size;
    mtime = rhs.mtime;
    epoch = rhs.epoch;
    // 头标记非空才复制缓冲链。
    if (rhs.obj_tag.length()) {
      obj_tag = rhs.obj_tag;
    }
    // 尾部标记独立判断，不能由头标记推断。
    if (rhs.tail_tag.length()) {
      tail_tag = rhs.tail_tag;
    }
    // 保留写入标识及标记是否合成的信息。
    write_tag = rhs.write_tag;
    fake_tag = rhs.fake_tag;
    shadow_obj = rhs.shadow_obj;
    // 数据有效位与缓冲长度分别复制，允许有效内容为空。
    has_data = rhs.has_data;
    // 只有缓冲非空时才复制正文片段，预取请求本身不能证明已有数据。
    if (rhs.data.length()) {
      data = rhs.data;
    }
    // 沿用预取意图、逻辑头身份和版本跟踪状态。
    prefetch_data = rhs.prefetch_data;
    is_olh = rhs.is_olh;
    objv_tracker = rhs.objv_tracker;
    pg_ver = rhs.pg_ver;
    compressed = rhs.compressed;
  }

  // 状态释放时由成员自行回收持有的缓冲引用。
  ~RGWObjState() {};

  // 直接查当前属性表，不检查加载标志也不发起读取。
  bool get_attr(std::string name, bufferlist& dest) {
    auto iter = attrset.find(name);
    // 命中才覆盖输出缓冲，空值也算命中。
    if (iter != attrset.end()) {
      dest = iter->second;
      return true;
    }
    // 缺少该键时保留调用方原来的输出。
    return false;
  }
};

namespace rgw { namespace sal {

// 为具体存储驱动提供请求编号和主题操作的默认行为。
class StoreDriver : public Driver {
  public:
    // 基类构造不建立后端连接。
    StoreDriver() {}
    // 经驱动接口释放时继续执行派生类清理。
    virtual ~StoreDriver() = default;

    // 每次随机取一个请求编号，不能依靠编号顺序判断写入先后。
    virtual uint64_t get_new_req_id() override {
      return ceph::util::generate_random_number<uint64_t>();
    }

    // 默认不支持读取租户的旧版主题集合。
    int read_topics(const std::string& tenant, rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) override {return -EOPNOTSUPP;}
    // 检查旧版主题是否存在也可能得到不支持错误。
    int stat_topics_v1(const std::string& tenant, optional_yield y, const DoutPrefixProvider *dpp) override {return -EOPNOTSUPP;}
    // 旧版集合写入默认返回缺失错误，调用者不能据此认定已保存。
    int write_topics(const std::string& tenant, const rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
	optional_yield y, const DoutPrefixProvider *dpp) override {return -ENOENT;}
    // 旧版集合删除同样按未找到返回。
    int remove_topics(const std::string& tenant, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) override {return -ENOENT;}
    // 按租户和主题名单独读取需后端实现。
    int read_topic_v2(const std::string& topic_name,
                      const std::string& tenant,
                      rgw_pubsub_topic& topic,
                      RGWObjVersionTracker* objv_tracker,
                      optional_yield y,
                      const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
    // 默认拒绝新版主题写入，独占标志不会触发创建。
    int write_topic_v2(const rgw_pubsub_topic& topic, bool exclusive,
                       RGWObjVersionTracker& objv_tracker,
                       optional_yield y,
                       const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
    // 默认无法按版本移除单个主题。
    int remove_topic_v2(const std::string& topic_name,
                        const std::string& tenant,
                        RGWObjVersionTracker& objv_tracker,
                        optional_yield y,
                        const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
    // 默认无法根据增删标志维护主题到桶的映射。
    int update_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                    const std::string& bucket_key,
                                    bool add_mapping,
                                    optional_yield y,
                                    const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
    // 批量解除桶关联也需要驱动提供实现。
    int remove_bucket_mapping_from_topics(
        const rgw_pubsub_bucket_topics& bucket_topics,
        const std::string& bucket_key,
        optional_yield y,
        const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
    // 不支持反查时不会填充桶键集合。
    int get_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                 std::set<std::string>& bucket_keys,
                                 optional_yield y,
                                 const DoutPrefixProvider* dpp) override {
      return -EOPNOTSUPP;
    }
};

// 将用户资料、版本和扩展属性保存在同一用户句柄中。
class StoreUser : public User {
  protected:
    // 身份、能力和配额均取自这份用户资料。
    RGWUserInfo info;
    // 用户元数据的条件写入使用独立的版本跟踪器。
    RGWObjVersionTracker objv_tracker;
    // 二进制扩展属性与结构化资料分开保存。
    Attrs attrs;

  public:
    // 空句柄等待后续填入身份。
    StoreUser() : info() {}
    // 仅凭用户键构造时尚未读取完整资料。
    StoreUser(const rgw_user& _u) : info() { info.user_id = _u; }
    // 已有资料时直接复制，属性和版本仍独立初始化。
    StoreUser(const RGWUserInfo& _i) : info(_i) {}
    // 默认复制同时带上资料、属性及版本状态。
    StoreUser(StoreUser& _o) = default;
    // 销毁句柄不删除持久化用户。
    virtual ~StoreUser() = default;

    // 显示名通过可写引用暴露，修改只作用于当前资料。
    virtual std::string& get_display_name() override { return info.display_name; }
    // 租户取自复合用户标识。
    virtual const std::string& get_tenant() override { return info.user_id.tenant; }
    // 更换租户会改变此句柄的用户定位键。
    virtual void set_tenant(std::string& _t) override { info.user_id.tenant = _t; }
    // 命名空间用于区分同租户下的用户身份。
    virtual const std::string& get_ns() override { return info.user_id.ns; }
    // 将命名空间写入当前标识。
    virtual void set_ns(std::string& _ns) override { info.user_id.ns = _ns; }
    // 清除命名空间时保留租户和用户编号。
    virtual void clear_ns() override { info.user_id.ns.clear(); }
    // 返回完整身份，避免仅凭短编号跨租户查找。
    virtual const rgw_user& get_id() const override { return info.user_id; }
    // 读取资料中记录的用户类型。
    virtual uint32_t get_type() const override { return info.type; }
    // 读取用户允许创建的桶数上限。
    virtual int32_t get_max_buckets() const override { return info.max_buckets; }
    // 更新内存中的建桶上限，持久化由后续用户写入负责。
    virtual void set_max_buckets(int32_t _max_buckets) override {
      info.max_buckets = _max_buckets;
    }
    // 管理操作可据此检查用户能力集合。
    virtual const RGWUserCaps& get_caps() const override { return info.caps; }
    // 允许后端读写同一个用户版本跟踪器。
    virtual RGWObjVersionTracker& get_version_tracker() override { return objv_tracker; }
    // 返回可直接更新的用户扩展属性表。
    virtual Attrs& get_attrs() override { return attrs; }
    // 整表替换会丢弃旧表中未提供的键。
    virtual void set_attrs(Attrs& _attrs) override { attrs = _attrs; }
    // 仅依据用户编号判空，租户非空也可视为空用户。
    virtual bool empty() const override { return info.user_id.id.empty(); }
    // 供加载或修改流程直接填充用户资料。
    virtual RGWUserInfo& get_info() override { return info; }
    // 只读调用方借用当前资料，生命周期受句柄限制。
    virtual const RGWUserInfo& get_info() const override { return info; }
    // 仅覆盖用户配额的两个上限，保留启用状态及桶配额。
    virtual void set_info(RGWQuotaInfo& _quota) override {
      // 容量上限按字节复制，不做单位转换。
      info.quota.user_quota.max_size = _quota.max_size;
      // 对象数上限独立于容量限制。
      info.quota.user_quota.max_objects = _quota.max_objects;
    }

    virtual void print(std::ostream& out) const override { out << info.user_id; }

    // 桶实现可直接访问关联用户的受保护资料。
    friend class StoreBucket;
};

// 保存桶实例资料，提供无需访问后端的通用查询。
class StoreBucket : public Bucket {
  protected:
    // 包含桶键、所有者、放置规则和版本控制标志。
    RGWBucketInfo info;
    // 桶级扩展属性与桶内对象的属性分开维护。
    Attrs attrs;
    // 桶元数据版本与对象版本控制开关相互独立。
    obj_version bucket_version;
    // 单独记录桶元数据的修改时间。
    ceph::real_time mtime;

  public:

    // 空桶句柄可在加载时补全信息。
    StoreBucket() = default;
    // 只设置桶键时其余策略字段仍待加载。
    StoreBucket(const rgw_bucket& b) { info.bucket = b; }
    // 从已有资料构造时复制整份桶信息。
    StoreBucket(const RGWBucketInfo& i) : info(i) {}
    // 释放句柄不会移除桶实例。
    virtual ~StoreBucket() = default;

    // 调用者可就地编辑桶的属性缓存。
    virtual Attrs& get_attrs(void) override { return attrs; }
    // 返回零仅表示内存替换完成，未发起持久化。
    virtual int set_attrs(Attrs a) override { attrs = a; return 0; }
    // 返回当前桶的所有者标识。
    virtual const rgw_owner& get_owner() const override { return info.owner; }
    // 桶名为空即视为未指定桶。
    virtual bool empty() const override { return info.bucket.name.empty(); }
    // 返回租户范围内的桶名。
    virtual const std::string& get_name() const override { return info.bucket.name; }
    // 租户参与区分同名桶。
    virtual const std::string& get_tenant() const override { return info.bucket.tenant; }
    // 桶标记供后端构造对象定位信息。
    virtual const std::string& get_marker() const override { return info.bucket.marker; }
    // 实例编号可区分删除后同名重建的桶。
    virtual const std::string& get_bucket_id() const override { return info.bucket.bucket_id; }
    // 提供桶的放置规则供写入路径选择目标。
    virtual rgw_placement_rule& get_placement_rule() override { return info.placement_rule; }
    // 创建时间保存在桶资料内。
    virtual ceph::real_time& get_creation_time() override { return info.creation_time; }
    // 修改时间取自句柄单独维护的时间字段。
    virtual ceph::real_time& get_modification_time() override { return mtime; }
    // 返回可更新的桶元数据版本。
    virtual obj_version& get_version() override { return bucket_version; }
    // 用调用者给定的版本替换本地记录。
    virtual void set_version(obj_version &ver) override { bucket_version = ver; }
    // 暂停版本控制的桶仍可能带有版本化标志，追加写会检查此项。
    virtual bool versioned() override { return info.versioned(); }
    // 只有版本控制已开启且未暂停时普通写入才按启用状态选择新实例。
    virtual bool versioning_enabled() override { return info.versioning_enabled(); }
    // 返回含租户和实例信息的完整桶键。
    virtual rgw_bucket& get_key() override { return info.bucket; }
    // 允许具体驱动就地填充桶策略和标识。
    virtual RGWBucketInfo& get_info() override { return info; }
    virtual void print(std::ostream& out) const override { out << info.bucket; }
    // 相等比较要求实现类型相同且三个身份字段一致。
    virtual bool operator==(const Bucket& b) const override {
      // 实现类型不同直接返回假，避免跨驱动解释桶资料。
      if (typeid(*this) != typeid(b)) {
	return false;
      }
      // 类型相同后按存储桶基类读取对方资料。
      const StoreBucket& sb = dynamic_cast<const StoreBucket&>(b);

      // 同名同租户仍须核对桶实例编号。
      return (info.bucket.tenant == sb.info.bucket.tenant) &&
	     (info.bucket.name == sb.info.bucket.name) &&
	     (info.bucket.bucket_id == sb.info.bucket.bucket_id);
    }
    // 不等运算只对同类型桶比较身份差异。
    virtual bool operator!=(const Bucket& b) const override {
      // 异类桶在这里也返回假，不能用此结果推断相等。
      if (typeid(*this) != typeid(b)) {
	return false;
      }
      // 通过类型检查后才能访问对方的桶键。
      const StoreBucket& sb = dynamic_cast<const StoreBucket&>(b);

      // 三个身份字段中任一不同即判为不等。
      return (info.bucket.tenant != sb.info.bucket.tenant) ||
	     (info.bucket.name != sb.info.bucket.name) ||
	     (info.bucket.bucket_id != sb.info.bucket.bucket_id);
    }

    // 默认读取成功但不填充桶通知配置。
    int read_topics(rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override {return 0;}
    // 默认写入返回成功且不保存主题关联。
    int write_topics(const rgw_pubsub_bucket_topics& notifications, RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override {return 0;}
    // 默认删除不修改版本跟踪器。
    int remove_topics(RGWObjVersionTracker* objv_tracker, 
        optional_yield y, const DoutPrefixProvider *dpp) override {return 0;}
    // 默认查询不写回日志对象名，返回零也可能没有结果。
    int get_logging_object_name(std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) override { return 0; }
    // 默认不记录前缀对应的当前日志对象。
    int set_logging_object_name(const std::string& obj_name,
        const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        bool new_obj,
        RGWObjVersionTracker* objv_tracker) override { return 0; }
    // 默认移除操作不改变日志对象名映射。
    int remove_logging_object_name(const std::string& prefix,
        optional_yield y,
        const DoutPrefixProvider *dpp,
        RGWObjVersionTracker* objv_tracker) override { return 0; }
    // 默认提交不更新最后提交的名称，也不启动异步任务。
    int commit_logging_object(const std::string& obj_name, optional_yield y, const DoutPrefixProvider *dpp, const std::string& prefix, std::string* last_committed, bool async) override { return 0; }
    // 默认删除日志对象直接返回成功。
    int remove_logging_object(const std::string& obj_name, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp) override { return 0; }
    // 默认写日志不保存记录，也没有待等待的异步完成事件。
    int write_logging_object(const std::string& obj_name, const std::string& record, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp, bool async_completion) override {
      return 0;
    }
    // 基类忽略缓存请求提示。
    virtual void set_cache_request() override {};

    // 桶列表可访问桶句柄内部的元数据。
    friend class BucketList;
};

// 在对象句柄内缓存状态，后端负责真正的读写和索引更新。
class StoreObject : public Object {
  protected:
    // 汇集对象键、访问标志和已加载的属性。
    RGWObjState state;
    // 借用所属桶，只有键的句柄可以暂未绑定桶。
    Bucket* bucket = nullptr;
    // 跟踪上下文独立于可失效的对象状态。
    jspan_context trace_ctx{false, false};

  public:
    // 空句柄尚未指定对象键或桶。
    StoreObject() = default;
    // 仅保存对象键，后续可再绑定桶。
    StoreObject(const rgw_obj_key& _k)
    { state.obj.key = _k; }
    // 带桶构造需要有效桶指针，初始化时同时复制桶键。
    StoreObject(const rgw_obj_key& _k, Bucket* _b)
      : bucket(_b)
    { state.obj.init(_b->get_key(), _k); }
    // 默认复制借用同一桶，状态成员遵循其选择性复制规则。
    StoreObject(const StoreObject& _o) = default;

    // 析构时不接管桶的释放。
    virtual ~StoreObject() = default;

    // 设置后续访问的原子性要求，此处没有获取锁。
    virtual void set_atomic(bool atomic) override { state.is_atomic = atomic; }
    // 查询句柄保留的原子访问意图。
    virtual bool is_atomic() override { return state.is_atomic; }
    // 请求后续加载状态时一并预取数据。
    virtual void set_prefetch_data() override { state.prefetch_data = true; }
    // 此位只表示请求预取，已有数据另由数据有效位表示。
    virtual bool is_prefetch_data() override { return state.prefetch_data; }
    // 标记数据经过压缩，不在此处转换正文。
    virtual void set_compressed() override { state.compressed = true; }
    // 查询缓存中的压缩标志。
    virtual bool is_compressed() override { return state.compressed; }
    // 区分删除标记版本与普通数据版本。
    virtual bool is_delete_marker() override { return state.is_dm; }
    // 丢弃旧读取结果，下次访问仍沿用原目标和访问选项。
    virtual void invalidate() override {
      // 先保存对象键及失效后仍需沿用的三个标志。
      rgw_obj obj = state.obj;
      bool is_atomic = state.is_atomic;
      bool prefetch_data = state.prefetch_data;
      bool compressed = state.compressed;

      // 重置存在性、属性、数据缓冲及版本跟踪状态。
      state = RGWObjState();
      // 恢复对象定位和访问意图，避免重新读取时改变行为。
      state.obj = obj;
      state.is_atomic = is_atomic;
      state.prefetch_data = prefetch_data;
      state.compressed = compressed;
    }

    // 按对象标识判空，与后端是否存在该对象无关。
    virtual bool empty() const override { return state.obj.empty(); }
    // 仅取键的名称部分，不附带版本实例。
    virtual const std::string &get_name() const override { return state.obj.key.name; }
    // 可直接编辑属性表，但编辑本身不会设置加载位。
    virtual Attrs& get_attrs(void) override { return state.attrset; }
    // 只读访问返回当前缓存，不触发补读。
    virtual const Attrs& get_attrs(void) const override { return state.attrset; }
    // 整表赋值同时标记有效，即使传入的是空表。
    virtual int set_attrs(Attrs a) override { state.attrset = a; state.has_attrs = true; return 0; }
    // 判断是否已设置属性，不能据此推断特定键存在。
    virtual bool has_attrs(void) override { return state.has_attrs; }
    // 只有缓存有效且键存在时才给调用方写回值。
    virtual bool get_attr(const std::string& name, bufferlist &dest) override {
      // 未加载时直接报未命中，不向存储发起请求。
      if (!has_attrs())
	return false;
      // 在已加载的表内按完整属性名查找。
      auto iter = state.attrset.find(name);
      // 找到键即复制缓冲链，无需检查值长度。
      if (iter != state.attrset.end()) {
        dest = iter->second;
        return true;
      }
      // 已加载但缺少指定键也返回假。
      return false;
    }
    // 读取本地记录的对象修改时间。
    virtual ceph::real_time get_mtime(void) const override { return state.mtime; }
    // 用传入时间更新缓存，不改变后端时间戳。
    virtual void set_mtime(ceph::real_time& mtime) override { state.mtime = mtime; }
    // 返回对象实际长度，单位为字节。
    virtual uint64_t get_size(void) const override { return state.size; }
    // 统计使用压缩和加密前的字节数。
    virtual uint64_t get_accounted_size(void) const override { return state.accounted_size; }
    // 单独设置计费长度，不改写实际长度。
    virtual void set_accounted_size(uint64_t size) override { state.accounted_size = size; }
    // 读取对象状态中的版本序号。
    virtual uint64_t get_epoch(void) const override { return state.epoch; }
    // 保存后端提供的版本序号。
    virtual void set_epoch(uint64_t epoch) override { state.epoch = epoch; }
    // 读取对象来源区域的短编号。
    virtual uint32_t get_short_zone_id(void) const override { return state.zone_short_id; }
    // 把来源区域编号写入当前状态。
    virtual void set_short_zone_id(uint32_t id) override { state.zone_short_id = id; }
    // 返回借用的桶指针，未绑定时可为空。
    virtual Bucket* get_bucket(void) const override { return bucket; }
    // 绑定有效桶时同步替换对象内的桶键，避免两处定位不一致。
    virtual void set_bucket(Bucket* b) override { bucket = b; state.obj.bucket = b->get_key(); }
    // 取出选择桶索引分片时使用的自定义散列输入。
    virtual std::string get_hash_source(void) override { return state.obj.index_hash_source; }
    // 指定散列来源不会重命名对象。
    virtual void set_hash_source(std::string s) override { state.obj.index_hash_source = s; }
    // 由对象键编码存储名称，不能直接用显示名替代。
    virtual std::string get_oid(void) const override { return state.obj.key.get_oid(); }
    // 检查对象是否指定额外数据位置。
    virtual bool get_in_extra_data(void) override { return state.obj.is_in_extra_data(); }
    // 返回缓存的存在位，未加载时也可能为假。
    virtual bool exists(void) override { return state.exists; }
    // 改变后端选取数据位置时使用的标志。
    virtual void set_in_extra_data(bool i) override { state.obj.set_in_extra_data(i); }
    // 按对象字节长度将请求范围换算为起止偏移。
    int range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end);
    // 设置实际字节数，计费长度须另行更新。
    virtual void set_obj_size(uint64_t s) override { state.size = s; }
    // 通过字符串赋值更新对象键。
    virtual void set_name(const std::string& n) override { state.obj.key = n; }
    // 用完整键替换当前目标，包含实例信息。
    virtual void set_key(const rgw_obj_key& k) override { state.obj.key = k; }
    // 返回定位信息副本，调用方修改副本不会改变句柄。
    virtual rgw_obj get_obj(void) const override { return state.obj; }
    // 直接借用可写键，修改会影响后续请求目标。
    virtual rgw_obj_key& get_key() override { return state.obj.key; }
    // 指定访问的对象版本实例。
    virtual void set_instance(const std::string &i) override { state.obj.key.set_instance(i); }
    // 返回当前绑定的版本字符串。
    virtual const std::string &get_instance() const override { return state.obj.key.instance; }
    // 检查键是否显式指定实例。
    virtual bool have_instance(void) override { return state.obj.key.have_instance(); }
    // 清除先前读属性时可能绑定的版本，供未启用版本控制的写入使用。
    virtual void clear_instance() override { state.obj.key.instance.clear(); }
    // 未实现云端迁移的后端向生命周期流程报告失败。
    virtual int transition_to_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   rgw_bucket_dir_entry& o,
			   std::set<std::string>& cloud_targets,
			   CephContext* cct,
			   bool update_object,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override {
      /* Return failure here, so stores which don't transition to cloud will
       * work with lifecycle */
      return -1;
    }
    // 默认恢复失败，不会启动取回任务或填充进度与长度。
    virtual int restore_obj_from_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   CephContext* cct,
		           std::optional<uint64_t> days,
			   bool& in_progress,
			   uint64_t& size,
			   const DoutPrefixProvider* dpp,
			   optional_yield y) override {
      return -1;
    }
    // 默认逻辑头更新直接成功，不能由此推断后端已切换版本。
    virtual int update_olh(const DoutPrefixProvider* dpp, optional_yield y,
                           uint32_t flags) override {
      return 0;
    }
    // 返回对象操作沿用的跟踪上下文。
    jspan_context& get_trace() override { return trace_ctx; }
    // 接管传入的跟踪上下文供后续操作使用。
    void set_trace (jspan_context&& _trace_ctx) override { trace_ctx = std::move(_trace_ctx); }

    // 仅从对象属性缓存中读取种子信息。
    virtual int get_torrent_info(const DoutPrefixProvider* dpp,
                                 optional_yield y, bufferlist& bl) override {
      // 通过虚接口取表，允许派生类提供属性来源。
      const auto& attrs = get_attrs();
      // 命中专用属性才写回二进制内容。
      if (auto i = attrs.find(RGW_ATTR_TORRENT); i != attrs.end()) {
        bl = i->second;
        return 0;
      }
      // 缺少种子属性时保留输出并返回未找到。
      return -ENOENT;
    }

    // 让条件读写共享对象的版本跟踪状态。
    virtual RGWObjVersionTracker& get_version_tracker() override { return state.objv_tracker; }

    // 普通存储对象默认忽略缓存请求标志。
    virtual void set_cache_request() override {};

    virtual void print(std::ostream& out) const override {
      if (bucket)
	out << bucket << ":";
      out << state.obj.key;
    }
};

// 为各后端的单段记录保留共同的定位字段。
class StoreMultipartPart : public MultipartPart {
  protected:
    // 保存该段对应的存储对象标识。
    std::string oid;
public:
  // 默认构造时段对象名为空。
  StoreMultipartPart() = default;
  // 释放段句柄不会主动中止上传。
  virtual ~StoreMultipartPart() = default;
};

// 分段上传句柄拥有已取得的段记录，借用所属桶。
class StoreMultipartUpload : public MultipartUpload {
protected:
  // 上传期间调用方须维持桶句柄有效。
  Bucket* bucket;
  // 以段号为键独占各段句柄，按段号顺序遍历。
  std::map<uint32_t, std::unique_ptr<MultipartPart>> parts;
  // 同一次上传的操作可共享跟踪上下文。
  jspan_context trace_ctx{false, false};
public:
  // 构造仅关联桶，段列表待后续填充。
  StoreMultipartUpload(Bucket* _bucket) : bucket(_bucket) {}
  // 销毁上传句柄时一并释放段表中的句柄。
  virtual ~StoreMultipartUpload() = default;

  // 返回内部段表引用，重新列举后旧元素可能失效。
  virtual std::map<uint32_t, std::unique_ptr<MultipartPart>>& get_parts() override { return parts; }

  // 提供上传级跟踪上下文。
  virtual jspan_context& get_trace() override { return trace_ctx; }

  virtual void print(std::ostream& out) const override {
    out << get_meta();
    if (!get_upload_id().empty())
      out << ":" << get_upload_id();
  }
};

// 记录分段操作的本地持锁状态，实际互斥由后端实现。
class StoreMPSerializer : public MPSerializer {
protected:
  // 续租失败和提交前检查可并发访问此原子位，实际互斥仍依赖后端租约。
  std::atomic<bool> locked;
  // 标识被串行化访问的上传对象。
  std::string oid;
public:
  // 未指定对象时从未持锁状态开始。
  StoreMPSerializer() : locked(false) {}
  // 绑定对象名并不意味着已经取得锁。
  StoreMPSerializer(std::string _oid) : locked(false), oid(_oid) {}
  // 后端若需释放实际锁须自行实现。
  virtual ~StoreMPSerializer() = default;

  // 完成上传删除元数据对象后锁随之消失，此时只需清除本地记录。
  virtual void clear_locked() override {
    // 清零后收尾路径可跳过重复解锁。
    locked = false;
  }
  // 读取本地标志不会向后端核验锁是否仍有效。
  virtual bool is_locked() override { return locked; }

  virtual void print(std::ostream& out) const override { out << oid; }
};

// 生命周期任务由具体后端按对象实施互斥。
class StoreLCSerializer : public LCSerializer {
protected:
  // 保存生命周期锁所针对的对象名。
  std::string oid;
public:
  // 默认实例尚未指定锁目标。
  StoreLCSerializer() {}
  // 仅记录锁目标，获取锁另有操作。
  StoreLCSerializer(std::string _oid) : oid(_oid) {}
  // 释放派生句柄时由具体后端处理锁资源。
  virtual ~StoreLCSerializer() = default;

  virtual void print(std::ostream& out) const override { out << oid; }
};

// 为恢复任务的串行化操作保存对象身份。
class StoreRestoreSerializer : public RestoreSerializer {

protected:
  // 指定恢复任务锁的作用对象。
  std::string oid;

public:
  // 空构造暂不绑定恢复对象。
  StoreRestoreSerializer() {}
  // 按对象名初始化，尚未取得排他访问权。
  StoreRestoreSerializer(std::string _oid) : oid(_oid) {}

  // 基类析构没有显式解锁操作。
  virtual ~StoreRestoreSerializer() = default;
  virtual void print(std::ostream& out) const override { out << oid; }
};

// 恢复任务的读写和调度由具体存储实现。
class StoreRestore : public Restore {

public:
  // 基类创建时不启动恢复任务。
  StoreRestore() = default;
  // 经恢复接口销毁派生实现。
  virtual ~StoreRestore() = default;
};

// 在预留和提交通知之间保存事件涉及的对象。
class StoreNotification : public Notification {
protected:
  // 借用事件目标对象，提交前须保持有效。
  Object* obj;
  // 复制事件可带来源对象，普通写入可空。
  Object* src_obj;
  // 一次操作可能匹配多种通知事件。
  rgw::notify::EventTypeList event_types;

 public:
  // 借用两个对象并接管事件类型列表，构造本身不发布通知。
  StoreNotification(Object* _obj,
                    Object* _src_obj,
                    rgw::notify::EventTypeList _types)
      : obj(_obj), src_obj(_src_obj), event_types(std::move(_types)) {}

  // 具体通知实现负责处理未提交的预留资源。
  virtual ~StoreNotification() = default;
};

// 存储写入器基类仅保留请求上下文的一部分。
class StoreWriter : public Writer {
protected:
  // 借用请求的日志前缀提供者，写入期间应保持有效。
  const DoutPrefixProvider* dpp;

public:
  // 此处仅保存前缀提供者，不保存传入的协程让出参数。
  StoreWriter(const DoutPrefixProvider *_dpp, optional_yield y) : dpp(_dpp) {}
  // 具体写入器负责收尾在途数据。
  virtual ~StoreWriter() = default;

};

// 放置层的配置查询留给后端实现。
class StorePlacementTier : public PlacementTier {
public:
  // 允许通过放置层接口销毁具体配置对象。
  virtual ~StorePlacementTier() = default;
};

// 区域组的查找与放置选择由具体驱动提供。
class StoreZoneGroup : public ZoneGroup {
public:
  // 区域组句柄支持多态释放。
  virtual ~StoreZoneGroup() = default;
};

// 区域配置的存储表示由派生类决定。
class StoreZone : public Zone {
  public:
    // 通过区域接口释放具体区域句柄。
    virtual ~StoreZone() = default;
};

// 在脚本管理器内保留依赖包路径和后台执行入口。
class StoreLuaManager : public LuaManager {
protected:
  // 保存脚本依赖工具所在路径。
  std::string _luarocks_path;
  // 借用后台执行对象，默认构造函数未显式初始化该指针。
  rgw::lua::Background* lua_background;
public:
  // 调用者借用当前路径字符串。
  const std::string& luarocks_path() const override {
    return _luarocks_path;
  }
  // 替换后续依赖管理操作使用的路径。
  void set_luarocks_path(const std::string& path) override {
    _luarocks_path = path;
  }

  // 由外部提供后台执行对象，赋值不转移所有权。
  void set_lua_background(rgw::lua::Background* background) override {
    lua_background = background;
  }

  // 未提供路径时由调用方在使用前配置后台执行对象。
  StoreLuaManager() = default;
  // 指定路径的构造方式明确将后台指针置空。
  StoreLuaManager(const std::string& __luarocks_path) :
    _luarocks_path(__luarocks_path), lua_background(nullptr) {}
  // 管理器基类销毁时不释放外部后台对象。
  virtual ~StoreLuaManager() = default;
};

} } // namespace rgw::sal
