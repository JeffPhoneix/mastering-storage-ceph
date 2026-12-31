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

#include "rgw_sal_filter.h"

namespace rgw { namespace sal {

/* These are helpers for getting 'next' out of an object, handling nullptr */
// 迁移或恢复前只剥去当前这一层放置包装。
static inline PlacementTier* nextPlacementTier(PlacementTier* t)
{
  // 未提供放置层时保留空指针语义。
  if (!t)
    return nullptr;

  // 非空参数必须来自匹配的过滤器，转换结果会被直接解引用。
  return dynamic_cast<FilterPlacementTier*>(t)->get_next();
}

// 把用户包装转回下一层可识别的用户。
static inline User* nextUser(User* t)
{
  // 允许调用方省略用户句柄。
  if (!t)
    return nullptr;

  // 返回借用指针，不转移用户所有权。
  return dynamic_cast<FilterUser*>(t)->get_next();
}

// 桶作为其他操作的输入时还原下一层句柄。
static inline Bucket* nextBucket(Bucket* t)
{
  // 对未绑定桶的对象保留空关联。
  if (!t)
    return nullptr;

  // 非空桶必须是本层桶包装或其派生类。
  return dynamic_cast<FilterBucket*>(t)->get_next();
}

// 写入、复制和通知共用对象解包操作。
static inline Object* nextObject(Object* t)
{
  // 普通写入没有复制源，空来源可直接穿过过滤层。
  if (!t)
    return nullptr;

  // 这里只接受过滤对象，直接传入裸后端对象会使转换结果为空。
  return dynamic_cast<FilterObject*>(t)->get_next();
}

// 用放置规则解析分层策略，供云端迁移等路径使用。
int FilterZoneGroup::get_placement_tier(const rgw_placement_rule& rule,
					std::unique_ptr<PlacementTier>* tier)
{
  // 先用局部句柄接收结果，避免失败时改动外层输出。
  std::unique_ptr<PlacementTier> nt;
  int ret;

  // 在 RADOS 后端先按规则名定位放置目标，再以存储类别查找分层配置。
  ret = next->get_placement_tier(rule, &nt);
  // 任何非零返回码都原样上返，不尝试构造放置包装。
  if (ret != 0)
    return ret;

  // 将下层放置句柄移入本层包装。
  PlacementTier* t = new FilterPlacementTier(std::move(nt));
  // 成功后才释放调用方原有句柄并替换结果。
  tier->reset(t);
  return 0;
}

// 按编号查区域并为其建立本层区域组视图。
int FilterZoneGroup::get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone)
{
  std::unique_ptr<Zone> nz;
  // 让下层在当前组内查找指定编号。
  int ret = next->get_zone_by_id(id, &nz);
  // 仅负值中止，原有输出不受影响。
  if (ret < 0)
    return ret;
  // 构造时还会克隆该区域所属的区域组。
  Zone *z = new FilterZone(std::move(nz));

  // 向调用方交付包装后的区域并统一返回零。
  zone->reset(z);
  return 0;
}

// 按区域名查找，无需调用方先解析编号。
int FilterZoneGroup::get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone)
{
  std::unique_ptr<Zone> nz;
  // 用临时指针接收下层名称查询结果。
  int ret = next->get_zone_by_name(name, &nz);
  // 失败时不解引用尚未取得的区域。
  if (ret < 0)
    return ret;
  // 新包装器接管区域并准备所属组。
  Zone *z = new FilterZone(std::move(nz));

  // 以完整包装替换调用者的旧区域句柄。
  zone->reset(z);
  return 0;
}

// 初始化本层时下层驱动已经就绪。
int FilterDriver::initialize(CephContext *cct, const DoutPrefixProvider *dpp)
{
  // 复制当前区域再包装，避免接管下层借出的区域指针。
  zone = std::make_unique<FilterZone>(next->get_zone()->clone());

  return 0;
}

// 用嵌套名称展示驱动的包装关系。
const std::string FilterDriver::get_name() const
{
  // 保留下层名字，多个过滤层可逐层辨认。
  std::string name = "filter<" + next->get_name() + ">";
  return name;
}

// 过滤器沿用实际存储集群的身份。
std::string FilterDriver::get_cluster_id(const DoutPrefixProvider* dpp,  optional_yield y)
{
  // 查询交给下层，保留请求的协程上下文。
  return next->get_cluster_id(dpp, y);
}

// 创建用户句柄，不在此处验证用户是否存在。
std::unique_ptr<User> FilterDriver::get_user(const rgw_user &u)
{
  // 按完整用户键请求下层实例。
  std::unique_ptr<User> user = next->get_user(u);
  // 包装后交还所有权，使后续加载仍经过本层。
  return std::make_unique<FilterUser>(std::move(user));
}

// 认证流程按访问密钥编号查用户，此处不验证请求签名。
int FilterDriver::get_user_by_access_key(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user)
{
  std::unique_ptr<User> nu;
  int ret;

  // 临时持有下层查到的用户，尚未改动调用者输出。
  ret = next->get_user_by_access_key(dpp, key, y, &nu);
  // 非零结果直接上返，未命中时不能继续包装。
  if (ret != 0)
    return ret;

  // 成功后把实际用户交给过滤对象管理。
  User* u = new FilterUser(std::move(nu));
  // 替换输出使认证流程拿到本层用户接口。
  user->reset(u);
  return 0;
}

// 通过邮箱索引定位用户。
int FilterDriver::get_user_by_email(const DoutPrefixProvider* dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user)
{
  std::unique_ptr<User> nu;
  int ret;

  // 下层将查到的用户写入局部句柄。
  ret = next->get_user_by_email(dpp, email, y, &nu);
  // 邮箱查找未成功时保留旧输出。
  if (ret != 0)
    return ret;

  // 封装查得的用户以承接后续资料访问。
  User* u = new FilterUser(std::move(nu));
  // 将新用户的所有权移交给请求方。
  user->reset(u);
  return 0;
}

// 通过下层的独立身份索引查找用户。
int FilterDriver::get_user_by_swift(const DoutPrefixProvider* dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user)
{
  std::unique_ptr<User> nu;
  int ret;

  // 原样传入身份字符串，由下层解释其组成。
  ret = next->get_user_by_swift(dpp, user_str, y, &nu);
  // 返回非零时不构造用户包装。
  if (ret != 0)
    return ret;

  // 接管下层查得的用户实例。
  User* u = new FilterUser(std::move(nu));
  // 成功才替换外层用户句柄。
  user->reset(u);
  return 0;
}

// 按账户编号取得可用于后续更新的资料。
int FilterDriver::load_account_by_id(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view id,
                                     RGWAccountInfo& info,
                                     Attrs& attrs,
                                     RGWObjVersionTracker& objv)
{
  // 资料、属性和版本由同一次下层读取填充。
  return next->load_account_by_id(dpp, y, id, info, attrs, objv);
}

// 在租户范围内解析账户名。
int FilterDriver::load_account_by_name(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view tenant,
                                       std::string_view name,
                                       RGWAccountInfo& info,
                                       Attrs& attrs,
                                       RGWObjVersionTracker& objv)
{
  // 保留租户约束，避免把同名账户当作同一身份。
  return next->load_account_by_name(dpp, y, tenant, name, info, attrs, objv);
}

// 按邮箱反查账户记录。
int FilterDriver::load_account_by_email(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view email,
                                        RGWAccountInfo& info,
                                        Attrs& attrs,
                                        RGWObjVersionTracker& objv)
{
  // 直接传递输出引用，版本由实际读取方记录。
  return next->load_account_by_email(dpp, y, email, info, attrs, objv);
}

// 把账户创建或更新请求交给存储层。
int FilterDriver::store_account(const DoutPrefixProvider* dpp,
                                optional_yield y, bool exclusive,
                                const RGWAccountInfo& info,
                                const RGWAccountInfo* old_info,
                                const Attrs& attrs,
                                RGWObjVersionTracker& objv)
{
  // 同时传递旧资料和独占要求，索引维护与冲突判断留在下层。
  return next->store_account(dpp, y, exclusive, info, old_info, attrs, objv);
}

// 请求删除给定版本的账户。
int FilterDriver::delete_account(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 const RGWAccountInfo& info,
                                 RGWObjVersionTracker& objv)
{
  // 沿用调用者的版本跟踪器，冲突错误不在本层重试。
  return next->delete_account(dpp, y, info, objv);
}

// 同步取得所有者统计及其时间信息。
int FilterDriver::load_stats(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             const rgw_owner& owner,
                             RGWStorageStats& stats,
                             ceph::real_time& last_synced,
                             ceph::real_time& last_updated)
{
  // 分别回填最近同步和更新时间，调用方可判断数据新旧。
  return next->load_stats(dpp, y, owner, stats, last_synced, last_updated);
}

// 交给下层异步读取该所有者的统计。
int FilterDriver::load_stats_async(const DoutPrefixProvider* dpp,
                                   const rgw_owner& owner,
                                   boost::intrusive_ptr<ReadStatsCB> cb)
{
  // 移交本层持有的回调引用，函数返回值不携带最终统计数据。
  return next->load_stats_async(dpp, owner, std::move(cb));
}

// 请求重置指定所有者的统计状态。
int FilterDriver::reset_stats(const DoutPrefixProvider *dpp,
                              optional_yield y,
                              const rgw_owner& owner)
{
  // 下层负责变更计数，过滤器没有独立统计副本。
  return next->reset_stats(dpp, y, owner);
}

// 转交统计刷新完成步骤。
int FilterDriver::complete_flush_stats(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       const rgw_owner& owner)
{
  // 沿用同一所有者标识定位待收尾的统计。
  return next->complete_flush_stats(dpp, y, owner);
}

// 将邮箱解析成可代表用户或账户的所有者。
int FilterDriver::load_owner_by_email(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view email,
                                      rgw_owner& owner)
{
  // 下层直接填充所有者标识，不创建用户包装器。
  return next->load_owner_by_email(dpp, y, email, owner);
}

// 取得账户范围内的角色计数。
int FilterDriver::count_account_roles(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view account_id,
                                      uint32_t& count)
{
  // 计数经引用返回，整数返回值只报告调用状态。
  return next->count_account_roles(dpp, y, account_id, count);
}

// 分页读取账户下匹配路径的角色。
int FilterDriver::list_account_roles(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view account_id,
                                     std::string_view path_prefix,
                                     std::string_view marker,
                                     uint32_t max_items,
                                     RoleList& listing)
{
  // 原样传递续查标记和页长，由下层维护列表进度。
  return next->list_account_roles(dpp, y, account_id, path_prefix,
                                  marker, max_items, listing);
}

// 在指定账户内按用户名取得用户。
int FilterDriver::load_account_user_by_name(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string_view account_id,
                                            std::string_view tenant,
                                            std::string_view username,
                                            std::unique_ptr<User>* user)
{
  std::unique_ptr<User> nu;
  // 账户、租户和用户名共同限定查找范围。
  int ret = next->load_account_user_by_name(dpp, y, account_id, tenant,
                                            username, &nu);
  // 这里接受所有非负返回值，与按密钥查用户的判断不同。
  if (ret >= 0) {
    // 仅成功时将下层用户移入本层句柄。
    *user = std::make_unique<FilterUser>(std::move(nu));
  }
  // 保留下层返回值，包括可能的正值。
  return ret;
}

// 查询账户中的用户总数。
int FilterDriver::count_account_users(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view account_id,
                                      uint32_t& count)
{
  // 将统计结果写回调用方的计数变量。
  return next->count_account_users(dpp, y, account_id, count);
}

// 获取账户用户的一页资料。
int FilterDriver::list_account_users(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view account_id,
                                     std::string_view tenant,
                                     std::string_view path_prefix,
                                     std::string_view marker,
                                     uint32_t max_items,
                                     UserList& listing)
{
  // 将租户与路径筛选一起下传，列表由下层直接填充。
  return next->list_account_users(dpp, y, account_id, tenant, path_prefix,
                                  marker, max_items, listing);
}

// 按组编号加载用户组。
int FilterDriver::load_group_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view id,
                                   RGWGroupInfo& info, Attrs& attrs,
                                   RGWObjVersionTracker& objv)
{
  // 读取资料时同时保留扩展属性和版本。
  return next->load_group_by_id(dpp, y, id, info, attrs, objv);
}

// 在账户内按组名取得用户组。
int FilterDriver::load_group_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view account_id,
                                     std::string_view name,
                                     RGWGroupInfo& info, Attrs& attrs,
                                     RGWObjVersionTracker& objv)
{
  // 下层以账户限定名称查找范围并写回版本。
  return next->load_group_by_name(dpp, y, account_id, name, info, attrs, objv);
}

// 将组的创建或修改交给实际存储。
int FilterDriver::store_group(const DoutPrefixProvider* dpp, optional_yield y,
                              const RGWGroupInfo& info, const Attrs& attrs,
                              RGWObjVersionTracker& objv, bool exclusive,
                              const RGWGroupInfo* old_info)
{
  // 保留旧资料和独占标志，供下层判定更新条件。
  return next->store_group(dpp, y, info, attrs, objv, exclusive, old_info);
}

// 按当前组资料发起移除。
int FilterDriver::remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                               const RGWGroupInfo& info,
                               RGWObjVersionTracker& objv)
{
  // 下传版本信息，使后端能检测并发变更。
  return next->remove_group(dpp, y, info, objv);
}

// 列出指定组中的一页用户。
int FilterDriver::list_group_users(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view tenant,
                                   std::string_view id,
                                   std::string_view marker,
                                   uint32_t max_items,
                                   UserList& listing)
{
  // 组编号限定成员范围，标记和最大条数控制续查。
  return next->list_group_users(dpp, y, tenant, id, marker, max_items, listing);
}

// 取得账户下的组总数。
int FilterDriver::count_account_groups(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view account_id,
                                       uint32_t& count)
{
  // 只请求计数，无需创建逐组句柄。
  return next->count_account_groups(dpp, y, account_id, count);
}

// 列举账户下符合路径前缀的组。
int FilterDriver::list_account_groups(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view account_id,
                                      std::string_view path_prefix,
                                      std::string_view marker,
                                      uint32_t max_items,
                                      GroupList& listing)
{
  // 下层接收分页边界并负责写回列表。
  return next->list_account_groups(dpp, y, account_id, path_prefix,
                                   marker, max_items, listing);
}

// 从驱动入口按键创建对象，此时没有外层桶参数。
std::unique_ptr<Object> FilterDriver::get_object(const rgw_obj_key& k)
{
  // 先取得能由实际驱动处理的对象。
  std::unique_ptr<Object> o = next->get_object(k);
  // 使用无桶构造方式，后续可再设定所属桶。
  return std::make_unique<FilterObject>(std::move(o));
}

// 根据现有桶资料构造过滤桶。
std::unique_ptr<Bucket> FilterDriver::get_bucket(const RGWBucketInfo& i)
{
  // 直接包装下层工厂结果，无需重新按桶键查询。
  return std::make_unique<FilterBucket>(next->get_bucket(i));
}

// 按桶键加载，返回码与输出指针须分开判断。
int FilterDriver::load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                              std::unique_ptr<Bucket>* bucket, optional_yield y)
{
  std::unique_ptr<Bucket> nb;
  // 保存加载状态，后续包装不会修改该状态。
  const int ret = next->load_bucket(dpp, b, &nb, y);
  // 即使加载失败也会替换输出，下层句柄此时可能为空。
  *bucket = std::make_unique<FilterBucket>(std::move(nb));
  // 调用方须检查该返回码再访问桶。
  return ret;
}

// 按所有者及租户分页枚举桶。
int FilterDriver::list_buckets(const DoutPrefixProvider* dpp,
                               const rgw_owner& owner, const std::string& tenant,
                               const std::string& marker, const std::string& end_marker,
                               uint64_t max, bool need_stats, BucketList &buckets, optional_yield y)
{
  // 传递两端标记和统计开关，本层不追加统计读取。
  return next->list_buckets(dpp, owner, tenant, marker, end_marker,
                            max, need_stats, buckets, y);
}

// 查询元数据主站身份。
bool FilterDriver::is_meta_master()
{
  // 站点角色以底层配置为准。
  return next->is_meta_master();
}

// 生成当前区域范围内的唯一标识。
std::string FilterDriver::zone_unique_id(uint64_t unique_num)
{
  // 给定编号由下层按区域规则编码。
  return next->zone_unique_id(unique_num);
}

// 生成请求使用的事务标识。
std::string FilterDriver::zone_unique_trans_id(uint64_t unique_num)
{
  // 使用独立的事务格式，不复用普通标识生成接口。
  return next->zone_unique_trans_id(unique_num);
}

// 按组编号返回独立的区域组包装。
int FilterDriver::get_zonegroup(const std::string& id,
			       std::unique_ptr<ZoneGroup>* zonegroup)
{
  std::unique_ptr<ZoneGroup> ngz;
  int ret;

  // 先将后端查询结果保存在本地。
  ret = next->get_zonegroup(id, &ngz);
  // 非零即退出，避免覆盖调用方已有的组。
  if (ret != 0)
    return ret;

  // 将组的所有权移交过滤层。
  ZoneGroup* zg = new FilterZoneGroup(std::move(ngz));
  // 交付包装后，区域和分层查询也会经过本层。
  zonegroup->reset(zg);
  return 0;
}

// 请求实际集群的统计信息。
int FilterDriver::cluster_stat(RGWClusterStat& stats)
{
  // 下层直接写入统计结构，不与过滤器状态汇总。
  return next->cluster_stat(stats);
}

// 获取生命周期任务的存储接口。
std::unique_ptr<Lifecycle> FilterDriver::get_lifecycle(void)
{
  // 由后端创建管理任务记录的句柄。
  std::unique_ptr<Lifecycle> lc = next->get_lifecycle();
  // 包装后可继续拦截任务及锁操作。
  return std::make_unique<FilterLifecycle>(std::move(lc));
}

// 触发下层的过期对象处理流程。
bool FilterDriver::process_expired_objects(const DoutPrefixProvider *dpp,
	       			           optional_yield y) {
  // 直接保留下层布尔结果，不按整数错误码转换。
  return next->process_expired_objects(dpp, y);
}

// 创建云端恢复任务的操作入口。
std::unique_ptr<Restore> FilterDriver::get_restore()
{
  // 从驱动取得具体恢复实现。
  std::unique_ptr<Restore> restore = next->get_restore();
  // 交付本层句柄以包装后续任务访问。
  return std::make_unique<FilterRestore>(std::move(restore));
}

// 从请求状态为单个事件构造通知。
std::unique_ptr<Notification> FilterDriver::get_notification(rgw::sal::Object* obj,
				rgw::sal::Object* src_obj, req_state* s,
				rgw::notify::EventType event_type, optional_yield y,
				const std::string* object_name)
{
  // 目标和可空来源各解包一层，另传可选对象名。
  std::unique_ptr<Notification> n = next->get_notification(nextObject(obj),
							   nextObject(src_obj),
							   s, event_type, y,
							   object_name);
  // 保留下层通知状态供预留和提交两步共用。
  return std::make_unique<FilterNotification>(std::move(n));
}

// 没有请求状态对象时用显式身份及事件列表构造通知。
std::unique_ptr<Notification> FilterDriver::get_notification(
    const DoutPrefixProvider* dpp,
    rgw::sal::Object* obj,
    rgw::sal::Object* src_obj,
    const rgw::notify::EventTypeList& event_types,
    rgw::sal::Bucket* _bucket,
    std::string& _user_id,
    std::string& _user_tenant,
    std::string& _req_id,
    optional_yield y) {
  // 将对象和桶解到同一层，保留用户、租户和请求编号。
  std::unique_ptr<Notification> n = next->get_notification(
      dpp, nextObject(obj), nextObject(src_obj), event_types,
      nextBucket(_bucket), _user_id, _user_tenant, _req_id, y);
  // 包装同一次事件集合的通知句柄。
  return std::make_unique<FilterNotification>(std::move(n));
}

// 为持久通知申请主题队列。
int FilterDriver::add_persistent_topic(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       const std::string& topic_queue)
{
  // 队列名原样传递，创建结果由后端返回。
  return next->add_persistent_topic(dpp, y, topic_queue);
}

// 请求撤销指定的持久通知队列。
int FilterDriver::remove_persistent_topic(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          const std::string& topic_queue)
{
  // 本层不自行清空或重建队列。
  return next->remove_persistent_topic(dpp, y, topic_queue);
}

// 获取执行生命周期任务的后台服务。
RGWLC* FilterDriver::get_rgwlc()
{
  // 直接借用服务，区别于独占的任务存储包装。
  return next->get_rgwlc();
}

// 访问负责云端恢复的后台服务。
rgw::restore::Restore* FilterDriver::get_rgwrestore()
{
  // 返回下层维护的服务指针，不转移所有权。
  return next->get_rgwrestore();
}

// 获取驱动共享的协程注册表。
RGWCoroutinesManagerRegistry* FilterDriver::get_cr_registry()
{
  // 本层不重复建立协程管理器。
  return next->get_cr_registry();
}

// 将按用户和桶归集的用量交给下层。
int FilterDriver::log_usage(const DoutPrefixProvider *dpp, std::map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y)
{
    // 保持批次边界，错误交由记录方处理。
    return next->log_usage(dpp, usage_info, y);
}

// 提交已编码的操作日志。
int FilterDriver::log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl)
{
    // 对象标识和缓冲均以引用交给日志实现。
    return next->log_op(dpp, oid, bl);
}

// 登记服务实例的类型和元数据。
int FilterDriver::register_to_service_map(const DoutPrefixProvider *dpp,
					 const std::string& daemon_type,
					 const std::map<std::string, std::string>& meta)
{
  // 注册目标沿用下一层连接的服务映射。
  return next->register_to_service_map(dpp, daemon_type, meta);
}

// 获取请求使用的配额配置。
void FilterDriver::get_quota(RGWQuota& quota)
{
  // 由下层填充配置，本层不执行配额扣减。
  return next->get_quota(quota);
}

// 一并读取不同作用范围的限速参数。
void FilterDriver::get_ratelimit(
    RGWRateLimitInfo& bucket_ratelimit,
    RGWRateLimitInfo& user_ratelimit,
    RGWRateLimitInfo& account_ratelimit,
    RGWRateLimitInfo& anon_ratelimit)
{
  // 保持桶、用户、账户和匿名请求四组输出的顺序。
  return next->get_ratelimit(
      bucket_ratelimit, user_ratelimit, account_ratelimit, anon_ratelimit);
}

// 批量切换桶的启用状态。
int FilterDriver::set_buckets_enabled(const DoutPrefixProvider* dpp,
				     std::vector<rgw_bucket>& buckets, bool enabled, optional_yield y)
{
    // 真值表示启用，假值表示停用，逐桶执行由下层负责。
    return next->set_buckets_enabled(dpp, buckets, enabled, y);
}

// 为新请求取得编号。
uint64_t FilterDriver::get_new_req_id()
{
    // 保留具体驱动的编号生成方式。
    return next->get_new_req_id();
}

// 获取指定范围内的同步策略。
int FilterDriver::get_sync_policy_handler(const DoutPrefixProvider* dpp,
					 std::optional<rgw_zone_id> zone,
					 std::optional<rgw_bucket> bucket,
					 RGWBucketSyncPolicyHandlerRef* phandler,
					 optional_yield y)
{
  // 可选区域和桶均保持原有缺省状态，不在此补默认值。
  return next->get_sync_policy_handler(dpp, zone, bucket, phandler, y);
}

// 取得特定来源区域的数据同步管理器。
RGWDataSyncStatusManager* FilterDriver::get_data_sync_manager(const rgw_zone_id& source_zone)
{
  // 返回借用的管理器，生命周期由下层控制。
  return next->get_data_sync_manager(source_zone);
}

// 唤醒收到变更提示的元数据分片。
void FilterDriver::wakeup_meta_sync_shards(std::set<int>& shard_ids)
{
  // 只转交通知集合，不等待各分片同步完成。
  return next->wakeup_meta_sync_shards(shard_ids);
}

// 通知来源区域对应的数据同步分片。
void FilterDriver::wakeup_data_sync_shards(const DoutPrefixProvider *dpp,
					  const rgw_zone_id& source_zone,
					  boost::container::flat_map<int, boost::container::flat_set<rgw_data_notify_entry>>& shard_ids)
{
  // 保留分片与变更项的关联，实际调度交给下层。
  return next->wakeup_data_sync_shards(dpp, source_zone, shard_ids);
}

// 申请清空全局用量记录。
int FilterDriver::clear_usage(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 下层决定清除范围内的实际存储操作。
  return next->clear_usage(dpp, y);
}

// 分页读取跨用户的用量记录。
int FilterDriver::read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
				uint64_t end_epoch, uint32_t max_entries,
				bool* is_truncated, RGWUsageIter& usage_iter,
				std::map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  // 同时传递时间边界、迭代进度和截断输出，便于接续读取。
  return next->read_all_usage(dpp, start_epoch, end_epoch, max_entries,
			      is_truncated, usage_iter, usage);
}

// 按时间窗口裁剪全局用量。
int FilterDriver::trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
				uint64_t end_epoch, optional_yield y)
{
  // 保留起止时间，由下层解释边界。
  return next->trim_all_usage(dpp, start_epoch, end_epoch, y);
}

// 获取配置键对应的原始值。
int FilterDriver::get_config_key_val(std::string name, bufferlist* bl)
{
  // 将值直接写入调用者提供的缓冲。
  return next->get_config_key_val(name, bl);
}

// 开始一次按元数据分区的枚举。
int FilterDriver::meta_list_keys_init(const DoutPrefixProvider *dpp,
				     const std::string& section,
				     const std::string& marker, void** phandle)
{
  // 由下层分配游标，并按传入标记确定起点。
  return next->meta_list_keys_init(dpp, section, marker, phandle);
}

// 推进已初始化的元数据游标。
int FilterDriver::meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle,
				     int max, std::list<std::string>& keys,
				     bool* truncated)
{
  // 数量上限约束本页，是否还有结果由截断标志说明。
  return next->meta_list_keys_next(dpp, handle, max, keys, truncated);
}

// 结束枚举并归还后端游标。
void FilterDriver::meta_list_keys_complete(void* handle)
{
  // 由创建方释放不透明句柄，本层不再使用。
  next->meta_list_keys_complete(handle);
}

// 读取当前元数据枚举位置。
std::string FilterDriver::meta_get_marker(void* handle)
{
  // 从活跃游标取出可用于下次初始化的标记。
  return next->meta_get_marker(handle);
}

// 依照元数据键请求删除记录。
int FilterDriver::meta_remove(const DoutPrefixProvider* dpp, std::string& metadata_key,
			     optional_yield y)
{
  // 由下层解析键所属的元数据分区。
  return next->meta_remove(dpp, metadata_key, y);
}

// 获取实际驱动正在使用的同步模块。
const RGWSyncModuleInstanceRef& FilterDriver::get_sync_module()
{
  // 直接返回模块引用，不延长其持有者寿命。
  return next->get_sync_module();
}

// 为脚本和依赖包操作建立管理入口。
std::unique_ptr<LuaManager> FilterDriver::get_lua_manager(const std::string& luarocks_path)
{
  // 下层使用指定路径初始化依赖管理环境。
  std::unique_ptr<LuaManager> nm = next->get_lua_manager(luarocks_path);

  // 包装管理器以承接后续脚本和包操作。
  return std::make_unique<FilterLuaManager>(std::move(nm));
}

// 根据角色定义取得角色句柄。
std::unique_ptr<RGWRole> FilterDriver::get_role(std::string name,
					      std::string tenant,
					      rgw_account_id account_id,
					      std::string path,
					      std::string trust_policy,
					      std::string description,
					      std::string max_session_duration_str,
                std::multimap<std::string,std::string> tags)
{
  // 账户与描述可移交，下层直接返回角色实现。
  return next->get_role(name, tenant, std::move(account_id), path, trust_policy, std::move(description), max_session_duration_str, tags);
}

// 用已知角色编号构造角色。
std::unique_ptr<RGWRole> FilterDriver::get_role(std::string id)
{
  // 无需先按名称或路径查找。
  return next->get_role(id);
}

// 从已有角色资料构造句柄。
std::unique_ptr<RGWRole> FilterDriver::get_role(const RGWRoleInfo& info)
{
  // 完整资料直接传给下层角色工厂。
  return next->get_role(info);
}

// 列出租户内的角色。
int FilterDriver::list_roles(const DoutPrefixProvider *dpp,
			     optional_yield y,
			     const std::string& tenant,
			     const std::string& path_prefix,
			     const std::string& marker,
			     uint32_t max_items,
			     RoleList& listing)
{
  // 保留路径前缀以及标记和页长限制。
  return next->list_roles(dpp, y, tenant, path_prefix,
                          marker, max_items, listing);
}

// 保存外部身份提供方配置。
int FilterDriver::store_oidc_provider(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const RGWOIDCProviderInfo& info,
                                      bool exclusive,
                                      RGWObjVersionTracker* objv_tracker)
{
  // 透传独占创建要求及可选版本跟踪器。
  return next->store_oidc_provider(dpp, y, info, exclusive, objv_tracker);
}

// 读取租户指定的身份提供方。
int FilterDriver::load_oidc_provider(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view tenant,
                                     std::string_view url,
                                     RGWOIDCProviderInfo& info,
                                     RGWObjVersionTracker* objv_tracker)
{
  // 由下层按地址定位并返回配置及版本。
  return next->load_oidc_provider(dpp, y, tenant, url, info, objv_tracker);
}

// 移除租户下的指定身份提供方。
int FilterDriver::delete_oidc_provider(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view tenant,
                                       std::string_view url)
{
  // 将租户和地址作为一组删除条件传递。
  return next->delete_oidc_provider(dpp, y, tenant, url);
}

// 列举租户的外部身份提供方。
int FilterDriver::get_oidc_providers(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view tenant,
                                     std::vector<RGWOIDCProviderInfo>& providers)
{
  // 由后端直接填充调用者的结果容器。
  return next->get_oidc_providers(dpp, y, tenant, providers);
}

// 追加路径按指定字节位置创建写入器。
std::unique_ptr<Writer> FilterDriver::get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size)
{
  // 下层接收解包对象及原计费长度输出指针，负责核对追加位置。
  std::unique_ptr<Writer> writer = next->get_append_writer(dpp, y, nextObject(obj),
							   owner, ptail_placement_rule,
							   unique_tag, position,
							   cur_accounted_size);

  // 本层仍关联调用方的对象句柄，便于后续过滤步骤使用。
  return std::make_unique<FilterWriter>(std::move(writer), obj);
}

// 普通整对象写入在实例选择后由这里取得原子写入器。
std::unique_ptr<Writer> FilterDriver::get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag)
{
  // 下层取得真实对象、尾部放置规则、逻辑头序号和请求标记。
  std::unique_ptr<Writer> writer = next->get_atomic_writer(dpp, y, nextObject(obj),
							   owner, ptail_placement_rule,
							   olh_epoch, unique_tag);

  // 交出本层写入器，此时尚未准备数据或提交桶索引。
  return std::make_unique<FilterWriter>(std::move(writer), obj);
}

// 为数据处理链查询目标放置规则的压缩配置。
const std::string& FilterDriver::get_compression_type(const rgw_placement_rule& rule)
{
  // 借用下层返回的算法名，这一步不压缩数据。
  return next->get_compression_type(rule);
}

// 检查目标放置规则是否可用。
bool FilterDriver::valid_placement(const rgw_placement_rule& rule)
{
  // 保留下层判断，不以是否配置云端分层代替有效性检查。
  return next->valid_placement(rule);
}

// 请求下一层完成驱动收尾。
void FilterDriver::finalize(void)
{
  // 这里调用收尾接口，不直接删除裸指针。
  next->finalize();
}

// 访问驱动的公共运行环境。
CephContext* FilterDriver::ctx(void)
{
  // 过滤器与下层共享同一上下文。
  return next->ctx();
}

// 在当前用户句柄上加载属性。
int FilterUser::read_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 读取结果留在下层用户中，属性访问器直接引用该状态。
  return next->read_attrs(dpp, y);
}

// 请求合并并保存用户属性变更。
int FilterUser::merge_and_store_attrs(const DoutPrefixProvider* dpp,
				      Attrs& new_attrs, optional_yield y)
{
  // 将变更表交给持有原属性和版本的用户实现。
  return next->merge_and_store_attrs(dpp, new_attrs, y);
}

// 按用户查询一页桶用量。
int FilterUser::read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			   uint64_t end_epoch, uint32_t max_entries,
			   bool* is_truncated, RGWUsageIter& usage_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  // 传递时间区间和迭代器，调用方依据截断标志继续。
  return next->read_usage(dpp, start_epoch, end_epoch, max_entries,
			  is_truncated, usage_iter, usage);
}

// 裁剪该用户指定时间段的用量。
int FilterUser::trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			   uint64_t end_epoch, optional_yield y)
{
  // 沿用下层用户身份，不调用全局裁剪接口。
  return next->trim_usage(dpp, start_epoch, end_epoch, y);
}

// 按句柄中已有的身份加载用户。
int FilterUser::load_user(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 下层加载状态直接决定后续资料是否可用。
  return next->load_user(dpp, y);
}

// 将当前用户的资料提交给存储。
int FilterUser::store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info)
{
  // 保留独占标志与可空的旧资料指针。
  return next->store_user(dpp, y, exclusive, old_info);
}

// 删除当前用户对应的存储记录。
int FilterUser::remove_user(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 删除错误上返，包装器本身没有被重置。
  return next->remove_user(dpp, y);
}

// 转交用户的多因素验证请求。
int FilterUser::verify_mfa(const std::string& mfa_str, bool* verified,
			   const DoutPrefixProvider* dpp, optional_yield y)
{
  // 返回码表示验证操作状态，是否通过还要读取布尔输出。
  return next->verify_mfa(mfa_str, verified, dpp, y);
}

// 查询当前用户的组关系。
int FilterUser::list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                            std::string_view marker, uint32_t max_items,
                            GroupList& listing)
{
  // 续查标记和条目上限共同限定本次返回范围。
  return next->list_groups(dpp, y, marker, max_items, listing);
}

// 从桶获取对象时分别保留内外两层的桶关系。
std::unique_ptr<Object> FilterBucket::get_object(const rgw_obj_key& k)
{
  // 下层桶按对象键创建其自身可使用的对象。
  std::unique_ptr<Object> o = next->get_object(k);

  // 包装器借用当前桶，使上层取桶时仍经过过滤接口。
  return std::make_unique<FilterObject>(std::move(o), this);
}

// 桶列举从下层取得名字及条目信息。
int FilterBucket::list(const DoutPrefixProvider* dpp, ListParams& params, int max,
		       ListResults& results, optional_yield y)
{
  // 原样传入列举参数，RADOS 遇到待完成的索引项时可核对头对象再决定是否列出。
  return next->list(dpp, params, max, results, y);
}

// 请求删除桶并指定是否同时删除子项。
int FilterBucket::remove(const DoutPrefixProvider* dpp,
			 bool delete_children,
			 optional_yield y)
{
  // 是否允许删除非空桶由下层结合子项开关判断。
  return next->remove(dpp, delete_children, y);
}

// 选择绕过垃圾回收队列的桶删除路径。
int FilterBucket::remove_bypass_gc(int concurrent_max,
				   bool keep_index_consistent,
				   optional_yield y,
				   const DoutPrefixProvider *dpp)
{
  // 并发上限与是否保持索引一致是两个独立约束。
  return next->remove_bypass_gc(concurrent_max, keep_index_consistent, y, dpp);
}

// 将桶访问控制策略交给存储实现。
int FilterBucket::set_acl(const DoutPrefixProvider* dpp,
			  RGWAccessControlPolicy &acl, optional_yield y)
{
  // 下层负责写入及报告失败，本层不缓存另一份策略。
  return next->set_acl(dpp, acl, y);
}

// 通过已有桶句柄发起创建。
int FilterBucket::create(const DoutPrefixProvider* dpp,
                         const CreateParams& params,
                         optional_yield y)
{
  // 直接传递完整建桶参数，实际持久化由下层负责。
  return next->create(dpp, params, y);
}

// 在当前包装器内装载桶资料。
int FilterBucket::load_bucket(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 沿用已有下层桶句柄，外部借用关系不变。
  return next->load_bucket(dpp, y);
}

// 读取特定索引布局下的桶统计。
int FilterBucket::read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			     const bucket_index_layout_generation& idx_layout,
			     int shard_id, std::string* bucket_ver,
			     std::string* master_ver,
			     std::map<RGWObjCategory, RGWStorageStats>& stats,
			     std::string* max_marker, bool* syncstopped)
{
  // 分片与布局代次一起传入，版本、最大标记及同步状态按输出参数回填。
  return next->read_stats(dpp, y, idx_layout, shard_id, bucket_ver, master_ver,
			  stats, max_marker, syncstopped);
}

// 异步请求桶索引统计。
int FilterBucket::read_stats_async(const DoutPrefixProvider *dpp,
				   const bucket_index_layout_generation& idx_layout,
				   int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx)
{
  // 传递引用计数回调供下层完成时使用，当前返回码只反映发起结果。
  return next->read_stats_async(dpp, idx_layout, shard_id, ctx);
}

// 同步当前桶对所有者统计的贡献。
int FilterBucket::sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                                   RGWBucketEnt* ent)
{
  // 保留桶条目指针，让下层处理统计关联。
  return next->sync_owner_stats(dpp, y, ent);
}

// 以调用者提供的对象数量检查分片容量。
int FilterBucket::check_bucket_shards(const DoutPrefixProvider* dpp,
                                      uint64_t num_objs, optional_yield y)
{
  // 实际分片策略由掌握布局的后端判断。
  return next->check_bucket_shards(dpp, num_objs, y);
}

// 更改当前桶的所有者。
int FilterBucket::chown(const DoutPrefixProvider* dpp,
                        const rgw_owner& new_owner,
                        const std::string& new_owner_name,
                        optional_yield y) {
  // 同时传递身份与显示名，避免只替换名称。
  return next->chown(dpp, new_owner, new_owner_name, y);
}

// 将桶元数据写回实际存储。
int FilterBucket::put_info(const DoutPrefixProvider* dpp, bool exclusive,
			   ceph::real_time _mtime, optional_yield y)
{
  // 独占要求和指定修改时间均保留给下层。
  return next->put_info(dpp, exclusive, _mtime, y);
}

// 获取桶的归属身份。
const rgw_owner& FilterBucket::get_owner() const
{
  // 直接借用桶资料中的所有者，避免维护两份状态。
  return next->get_owner();
}

// 检查桶内是否仍有条目。
int FilterBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 保留后端错误码，不能用桶名称是否为空替代检查。
  return next->check_empty(dpp, y);
}

// 写入前核对本次对象对配额的影响。
int FilterBucket::check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota,
			      uint64_t obj_size, optional_yield y,
			      bool check_size_only)
{
  // 以字节数传入对象大小，仅查容量时沿用调用方的开关。
  return next->check_quota(dpp, quota, obj_size, y, check_size_only);
}

// 保存桶属性的增量修改。
int FilterBucket::merge_and_store_attrs(const DoutPrefixProvider* dpp,
					Attrs& new_attrs, optional_yield y)
{
  // 让持有桶版本的下层负责合并与写回。
  return next->merge_and_store_attrs(dpp, new_attrs, y);
}

// 请求刷新已有桶资料。
int FilterBucket::try_refresh_info(const DoutPrefixProvider* dpp,
				   ceph::real_time* pmtime, optional_yield y)
{
  // 传递修改时间指针，不在过滤层自行判断新旧。
  return next->try_refresh_info(dpp, pmtime, y);
}

// 分页读取当前桶的用量记录。
int FilterBucket::read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			     uint64_t end_epoch, uint32_t max_entries,
			     bool* is_truncated, RGWUsageIter& usage_iter,
			     std::map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  // 以时间范围和游标限制本页，截断时调用者可继续。
  return next->read_usage(dpp, start_epoch, end_epoch, max_entries,
			  is_truncated, usage_iter, usage);
}

// 清理桶内指定时期的用量。
int FilterBucket::trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			     uint64_t end_epoch, optional_yield y)
{
  // 清理范围由下层桶和传入的起止时间共同限定。
  return next->trim_usage(dpp, start_epoch, end_epoch, y);
}

// 解除指定对象键在桶索引中的关联。
int FilterBucket::remove_objs_from_index(const DoutPrefixProvider *dpp,
					 std::list<rgw_obj_index_key>& objs_to_unlink)
{
  // 只传入索引键列表，不能把成功返回当成正文已回收。
  return next->remove_objs_from_index(dpp, objs_to_unlink);
}

int FilterBucket::check_index(const DoutPrefixProvider *dpp, optional_yield y,
			      std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
			      std::map<RGWObjCategory, RGWStorageStats>& calculated_stats)
{
  return next->check_index(dpp, y, existing_stats, calculated_stats);
}

// 请求后端重建桶索引。
int FilterBucket::rebuild_index(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 重建由实际持有索引布局的桶执行。
  return next->rebuild_index(dpp, y);
}

// 调整索引待完成标记的超时设置。
int FilterBucket::set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout)
{
  // 将超时值交给索引实现，此处不等待超时发生。
  return next->set_tag_timeout(dpp, y, timeout);
}

// 清理当前桶实例。
int FilterBucket::purge_instance(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 实例选择沿用下层桶标识，不再按名称重新查找。
  return next->purge_instance(dpp, y);
}

// 为新建或已有的分段上传准备句柄。
std::unique_ptr<MultipartUpload> FilterBucket::get_multipart_upload(
				  const std::string& oid,
				  std::optional<std::string> upload_id,
				  ACLOwner owner, ceph::real_time mtime)
{
  // 对象名与可选上传编号用于定位会话，保留所有者和修改时间。
  std::unique_ptr<MultipartUpload> nmu =
    next->get_multipart_upload(oid, upload_id, owner, mtime);

  // 上传包装借用本层桶，以便随后创建元数据对象。
  return std::make_unique<FilterMultipartUpload>(std::move(nmu), this);
}

// 列举桶中尚未完成的上传并包装每条结果。
int FilterBucket::list_multiparts(const DoutPrefixProvider *dpp,
				  const std::string& prefix,
				  std::string& marker,
				  const std::string& delim,
				  const int& max_uploads,
				  std::vector<std::unique_ptr<MultipartUpload>>& uploads,
				  std::map<std::string, bool> *common_prefixes,
				  bool *is_truncated, optional_yield y)
{
  // 先暂存下层句柄，避免把未包装的上传直接暴露给调用者。
  std::vector<std::unique_ptr<MultipartUpload>> nup;
  int ret;

  // 下层负责前缀分组及分页，标记和截断状态直接传回。
  ret = next->list_multiparts(dpp, prefix, marker, delim, max_uploads, nup,
			      common_prefixes, is_truncated, y);
  // 失败时不向外层上传列表追加任何临时结果。
  if (ret < 0)
    return ret;

  // 按下层返回顺序逐项转换本页上传。
  for (auto& ent : nup) {
    // 逐个移交上传所有权，追加到已有列表并关联本层桶。
    uploads.emplace_back(std::make_unique<FilterMultipartUpload>(std::move(ent), this));
  }

  return 0;
}

// 请求批量中止桶内的分段上传。
int FilterBucket::abort_multiparts(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y)
{
  // 由下层枚举并清理会话，本层不复用上一页结果。
  return next->abort_multiparts(dpp, cct, y);
}

// 直接删除对象，可同时指定额外的索引移除项。
int FilterObject::delete_object(const DoutPrefixProvider* dpp,
				optional_yield y,
				uint32_t flags,
				std::list<rgw_obj_index_key>* remove_objs,
				RGWObjVersionTracker* objv)
{
  // 操作标志、待移除键和版本条件一并交给后端。
  return next->delete_object(dpp, y, flags, remove_objs, objv);
}

// 以当前对象为源，跨过滤层发起复制。
int FilterObject::copy_object(const ACLOwner& owner,
			      const rgw_user& remote_user,
			      req_info* info,
			      const rgw_zone_id& source_zone,
			      rgw::sal::Object* dest_object,
			      rgw::sal::Bucket* dest_bucket,
			      rgw::sal::Bucket* src_bucket,
			      const rgw_placement_rule& dest_placement,
			      ceph::real_time* src_mtime,
			      ceph::real_time* mtime,
			      const ceph::real_time* mod_ptr,
			      const ceph::real_time* unmod_ptr,
			      bool high_precision_time,
			      const char* if_match,
			      const char* if_nomatch,
			      const char* dest_if_match,
			      const char* dest_if_nomatch,
			      AttrsMod attrs_mod,
			      bool copy_if_newer,
			      Attrs& attrs,
			      RGWObjCategory category,
			      uint64_t olh_epoch,
			      boost::optional<ceph::real_time> delete_at,
			      std::string* version_id,
			      std::string* tag,
			      std::string* etag,
			      void (*progress_cb)(off_t, void *),
			      void* progress_data,
			      rgw::sal::DataProcessorFactory* dp_factory,
			      const DoutPrefixProvider* dpp,
			      optional_yield y)
{
  // 将目标对象和源、目标桶都解到下一层，分别保留两端的匹配条件及进度回调。
  return next->copy_object(owner, remote_user, info, source_zone,
			   nextObject(dest_object),
			   nextBucket(dest_bucket),
			   nextBucket(src_bucket),
			   dest_placement, src_mtime, mtime,
			   mod_ptr, unmod_ptr, high_precision_time, if_match,
			   if_nomatch, dest_if_match, dest_if_nomatch,
			   attrs_mod, copy_if_newer, attrs,
			   category, olh_epoch, delete_at, version_id, tag,
			   etag, progress_cb, progress_data, dp_factory, dpp, y);
}

// 访问当前对象的权限策略。
RGWAccessControlPolicy& FilterObject::get_acl()
{
  // 返回下层策略引用，修改者与读取者使用同一份对象状态。
  return next->get_acl();
}

// 枚举已形成对象的组成段，区别于列举进行中的上传。
int FilterObject::list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			     int max_parts, int marker, int* next_marker,
			     bool* truncated, list_parts_each_t&& each_func,
			     optional_yield y)
{
  // 将逐段回调移交下层，由它推进段号标记并报告截断。
  return next->list_parts(dpp, cct, max_parts, marker, next_marker,
			  truncated,
			  std::move(each_func),
			  y);
}

// 加载对象状态时允许选择是否解析逻辑头。
int FilterObject::load_obj_state(const DoutPrefixProvider *dpp,
                                 optional_yield y, bool follow_olh) {
  // 关闭跟随时把原始选择传入，过滤层不自行改写版本。
  return next->load_obj_state(dpp, y, follow_olh);
}

// 向后端请求更新版本化对象的逻辑头。
int FilterObject::update_olh(const DoutPrefixProvider* dpp, optional_yield y,
                             uint32_t flags)
{
  // 原样传入操作标志，实际版本切换不在过滤层执行。
  return next->update_olh(dpp, y, flags);
}

// 将属性新增和移除作为同一次更新交给下层。
int FilterObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
				Attrs* delattrs, optional_yield y, uint32_t flags)
{
  // 两个属性集合分别传递，未提供的集合保持为空指针。
  return next->set_obj_attrs(dpp, setattrs, delattrs, y, flags);
}

// 读取对象的存储属性。
int FilterObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp)
{
  // 下层读取可能绑定当前版本，后续写入须按版本策略重新选择实例。
  return next->get_obj_attrs(y, dpp);
}

// 用给定缓冲修改单个属性。
int FilterObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
				   optional_yield y, const DoutPrefixProvider* dpp, uint32_t flags)
{
  // 传递操作标志，是否记录本次变更由下层处理。
  return next->modify_obj_attrs(attr_name, attr_val, y, dpp, flags);
}

// 只请求删除指定名称的属性。
int FilterObject::delete_obj_attrs(const DoutPrefixProvider* dpp,
				   const char* attr_name, optional_yield y)
{
  // 下层按当前对象定位，其他属性不经本层重写。
  return next->delete_obj_attrs(dpp, attr_name, y);
}

// 查询当前对象是否到期。
bool FilterObject::is_expired()
{
  // 到期判断由下层完成，此处没有执行删除。
  return next->is_expired();
}

// 为版本化写入选择随机实例。
void FilterObject::gen_rand_obj_instance_name()
{
  // 直接修改下层对象，使后续写入器看到同一实例。
  return next->gen_rand_obj_instance_name();
}

// 按锁名获取分段上传的串行化句柄。
std::unique_ptr<MPSerializer> FilterObject::get_serializer(const DoutPrefixProvider *dpp, optional_yield y,
							   const std::string& lock_name)
{
  // 下层将锁与当前上传元数据对象关联。
  std::unique_ptr<MPSerializer> s = next->get_serializer(dpp, y, lock_name);
  // 包装后再由调用方申请租约，取得句柄本身不代表持锁。
  return std::make_unique<FilterMPSerializer>(std::move(s));
}

// 将对象迁移到新的放置目标。
int FilterObject::transition(Bucket* bucket,
			     const rgw_placement_rule& placement_rule,
			     const real_time& mtime,
			     uint64_t olh_epoch,
			     const DoutPrefixProvider* dpp,
			     optional_yield y,
                             uint32_t flags)
{
  // 解包所属桶并保留修改时间、逻辑头序号和操作标志。
  return next->transition(nextBucket(bucket), placement_rule, mtime, olh_epoch,
			  dpp, y, flags);
}

// 请求把对象迁移到云端放置层。
int FilterObject::transition_to_cloud(Bucket* bucket,
				      rgw::sal::PlacementTier* tier,
				      rgw_bucket_dir_entry& o,
				      std::set<std::string>& cloud_targets,
				      CephContext* cct,
				      bool update_object,
				      const DoutPrefixProvider* dpp,
				      optional_yield y)
{
  // 同时还原桶和放置层，目标集合与是否更新对象的开关直接传入。
  return next->transition_to_cloud(nextBucket(bucket), nextPlacementTier(tier),
				   o, cloud_targets, cct, update_object, dpp, y);
}

// 请求从云端恢复指定对象。
int FilterObject::restore_obj_from_cloud(Bucket* bucket,
		          rgw::sal::PlacementTier* tier,
		          CephContext* cct,
		          std::optional<uint64_t> days,
			  bool& in_progress,
		          uint64_t& size,
		          const DoutPrefixProvider* dpp,
		          optional_yield y)
{
  // 下层取得实际桶和分层策略，恢复天数可省略，进度与大小通过引用回传。
  return next->restore_obj_from_cloud(nextBucket(bucket), nextPlacementTier(tier),
           cct, days, in_progress, size, dpp, y);
}

// 判断两个放置规则是否对应相同目标。
bool FilterObject::placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2)
{
  // 由后端解释规则，避免只比较存储类别名称。
  return next->placement_rules_match(r1, r2);
}

int FilterObject::dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y,
				  Formatter* f)
{
  return next->dump_obj_layout(dpp, y, f);
}

// 重绑对象时须保持两层桶引用一致。
void FilterObject::set_bucket(Bucket* b)
{
  // 外层保留调用者提供的桶，供后续取桶使用。
  bucket = b;
  // 下层只接收解包后的桶，存储对象绑定时需要可读取桶键的实例。
  next->set_bucket(nextBucket(b));
};

// 请求从历史副本恢复对象。
int FilterObject::swift_versioning_restore(const ACLOwner& owner,
                                           const rgw_user& remote_user,
                                           bool& restored,
                                           const DoutPrefixProvider* dpp,
                                           optional_yield y)
{
  // 恢复动作是否发生由布尔输出说明，返回码另行报告错误。
  return next->swift_versioning_restore(owner, remote_user, restored, dpp, y);
}

// 按历史版本策略复制当前对象。
int FilterObject::swift_versioning_copy(const ACLOwner& owner,
                                        const rgw_user& remote_user,
                                        const DoutPrefixProvider* dpp,
                                        optional_yield y)
{
  // 区分所有者和远端用户身份，复制目标由下层确定。
  return next->swift_versioning_copy(owner, remote_user, dpp, y);
}

// 创建一次独立的对象读取操作。
std::unique_ptr<Object::ReadOp> FilterObject::get_read_op()
{
  // 下层读操作与当前对象关联。
  std::unique_ptr<ReadOp> r = next->get_read_op();
  // 包装后可在准备与读取之间同步参数。
  return std::make_unique<FilterReadOp>(std::move(r));
}

// 创建可单独设置条件的删除操作。
std::unique_ptr<Object::DeleteOp> FilterObject::get_delete_op()
{
  // 先取得绑定当前对象的后端删除实例。
  std::unique_ptr<DeleteOp> d = next->get_delete_op();
  // 用本层操作接收参数并回传删除结果。
  return std::make_unique<FilterDeleteOp>(std::move(d));
}

// 取得对象关联的种子信息。
int FilterObject::get_torrent_info(const DoutPrefixProvider* dpp,
                                   optional_yield y, bufferlist& bl)
{
  // 缓冲由下层填充，缺失错误原样返回。
  return next->get_torrent_info(dpp, y, bl);
}

// 从指定对象的键值映射读取一组键。
int FilterObject::omap_get_vals_by_keys(const DoutPrefixProvider *dpp,
					const std::string& oid,
					const std::set<std::string>& keys,
					Attrs* vals)
{
  // 保留显式对象名，查询结果直接写入输出表。
  return next->omap_get_vals_by_keys(dpp, oid, keys, vals);
}

// 更新对象映射中的单个键。
int FilterObject::omap_set_val_by_key(const DoutPrefixProvider *dpp,
				      const std::string& key, bufferlist& val,
				      bool must_exist, optional_yield y)
{
  // 存在性条件作用于承载映射的对象，实际检查由下层完成。
  return next->omap_set_val_by_key(dpp, key, val, must_exist, y);
}

// 请求更换对象的所有者。
int FilterObject::chown(const DoutPrefixProvider* dpp,
                        const rgw_owner& new_owner,
                        const std::string& new_owner_name,
                        optional_yield y)
{
  // 身份和显示名一起下传，不在本层单独更改访问策略。
  return next->chown(dpp, new_owner, new_owner_name, y);
}

// 准备读取时先传入完整条件，成功后仅取回段定位信息。
int FilterObject::FilterReadOp::prepare(optional_yield y, const DoutPrefixProvider* dpp)
{
  /* Copy params into next */
  // 将外层设置的时间条件、实体标签条件和可选段号交给实际读操作。
  next->params = params;
  // 下层准备过程中可解析指定段和对象版本。
  int ret = next->prepare(y, dpp);
  // 失败时不从未完成的读操作回填段信息。
  if (ret < 0)
    return ret;

  // 段总数用于区分单段响应与完整对象信息。
  params.parts_count = next->params.parts_count;
  // 段起点按完整对象明文中的字节偏移回传，供构造范围响应。
  params.part_ofs = next->params.part_ofs;
  // 保留完整对象长度，避免用选中段的长度代替。
  params.full_obj_size = next->params.full_obj_size;
  return 0;
}

// 通过已准备的读操作读取给定字节范围。
int FilterObject::FilterReadOp::read(int64_t ofs, int64_t end, bufferlist& bl,
				     optional_yield y, const DoutPrefixProvider* dpp)
{
  // 起止偏移均包含在请求范围内，结果直接写入调用方缓冲。
  int ret = next->read(ofs, end, bl, y, dpp);
  // 读取失败时跳过参数回传。
  if (ret < 0)
    return ret;

  /* Copy params out of next */
  // 成功后同步完整参数，区别于准备阶段的选择性回填。
  params = next->params;
  // 非负值可能携带读取长度，不能统一折成零。
  return ret;
}

// 读取本次操作所针对对象的单个属性。
int FilterObject::FilterReadOp::get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y)
{
  // 沿用已创建的读操作，使属性读取与正文选择一致。
  return next->get_attr(dpp, name, dest, y);
}

// 按范围迭代数据并交由上层回调消费。
int FilterObject::FilterReadOp::iterate(const DoutPrefixProvider* dpp, int64_t ofs,
					int64_t end, RGWGetDataCB* cb, optional_yield y)
{
  // 直接传入回调，数据不经本层汇成整块。
  int ret = next->iterate(dpp, ofs, end, cb, y);
  // 出错后停止回填，已经交给回调的片段不会被撤回。
  if (ret < 0)
    return ret;

  /* Copy params out of next */
  // 迭代成功后复制下层最终参数。
  params = next->params;
  return ret;
}

// 在内外两个删除操作间传递输入条件和执行结果。
int FilterObject::FilterDeleteOp::delete_obj(const DoutPrefixProvider* dpp,
					   optional_yield y, uint32_t flags)
{
  /* Copy params into next */
  // 执行前同步版本策略和删除条件。
  next->params = params;
  // 独立保存删除返回码，避免与结果结构混淆。
  int ret = next->delete_obj(dpp, y, flags);
  /* Copy result back */
  // 即使失败也复制结果，调用者仍需先检查返回码。
  result = next->result;
  return ret;
}

// 获取保存上传会话信息的元数据对象。
std::unique_ptr<rgw::sal::Object> FilterMultipartUpload::get_meta_obj()
{
  // 下层根据上传标识确定元数据对象，与最终目标对象分开。
  std::unique_ptr<Object> no = next->get_meta_obj();

  // 绑定本层桶，使后续取锁、读属性和删除仍经过过滤接口。
  return std::make_unique<FilterObject>(std::move(no), bucket);
}

// 初始化前把外层上传策略同步到实际会话。
int FilterMultipartUpload::init(const DoutPrefixProvider *dpp, optional_yield y,
				ACLOwner& owner, rgw_placement_rule& dest_placement,
				rgw::sal::Attrs& attrs)
{
  // 传递法律保留状态，避免下层使用尚未设置的默认值。
  next->obj_legal_hold = obj_legal_hold;
  // 同步对象保留期限与模式。
  next->obj_retention = obj_retention;
  // 告知下层上传使用的校验和类型。
  next->cksum_type = cksum_type;
  // 策略齐备后再用所有者、放置规则和属性初始化上传。
  return next->init(dpp, y, owner, dest_placement, attrs);
}

// 分页取得已上传段，只有成功才更新外层段表。
int FilterMultipartUpload::list_parts(const DoutPrefixProvider *dpp, CephContext *cct,
				      int num_parts, int marker,
				      int *next_marker, bool *truncated, optional_yield y,
				      bool assume_unsorted)
{
  int ret;

  // 页长、段号标记和无序假设决定下层本次枚举范围。
  ret = next->list_parts(dpp, cct, num_parts, marker, next_marker, truncated, y,
			 assume_unsorted);
  // 若列举失败，调用者仍能看到上次成功取得的外层段表。
  if (ret < 0)
    return ret;

  // 成功后先清除上一页，旧段指针从此失效。
  parts.clear();

  // 遍历下层段表，以原段号建立本页索引。
  for (auto& ent : next->get_parts()) {
    // 仅移走段句柄，下层对应键仍在但其独占指针已空。
    parts.emplace(ent.first, std::make_unique<FilterMultipartPart>(std::move(ent.second)));
  }

  return 0;
}

// 中止当前会话并交由下层回收上传段。
int FilterMultipartUpload::abort(const DoutPrefixProvider *dpp, CephContext *cct, optional_yield y)
{
  // 本层不逐段删除，也不把失败改写成成功。
  return next->abort(dpp, cct, y);
}

// 合并指定段并把目标对象转换到下层。
int FilterMultipartUpload::complete(const DoutPrefixProvider *dpp,
				    optional_yield y, CephContext* cct,
				    std::map<int, std::string>& part_etags,
				    std::list<rgw_obj_index_key>& remove_objs,
				    uint64_t& accounted_size, bool& compressed,
				    RGWCompressionInfo& cs_info, off_t& ofs,
				    std::string& tag, ACLOwner& owner,
				    uint64_t olh_epoch,
				    rgw::sal::Object* target_obj,
				    prefix_map_t& processed_prefixes,
            const char *if_match,
            const char *if_nomatch)
{
  // 此处只传到已处理前缀，调用方给出的 if_match 和 if_nomatch 在下一层均回到默认空指针。
  return next->complete(dpp, y, cct, part_etags, remove_objs, accounted_size,
			compressed, cs_info, ofs, tag, owner, olh_epoch,
			nextObject(target_obj), processed_prefixes);
}

// 清理并发上传遗留且未纳入合并的段。
int FilterMultipartUpload::cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                                  CephContext *cct, optional_yield y,
                                                  const rgw_obj& obj,
                                                  std::list<rgw_obj_index_key>& remove_objs,
                                                  prefix_map_t& processed_prefixes)
{
  // 共享已处理的段前缀和待移除索引键，供后续删除元数据时使用。
  return next->cleanup_orphaned_parts(dpp, cct, y, obj, remove_objs, processed_prefixes);
}

// 读取上传配置后，将下层解析出的策略同步回外层。
int FilterMultipartUpload::get_info(const DoutPrefixProvider *dpp,
				    optional_yield y, rgw_placement_rule** rule,
				    rgw::sal::Attrs* attrs)
{
  // 下层填写放置规则和可选属性输出。
  auto ret = next->get_info(dpp, y, rule, attrs);
  // 失败时跳过策略复制，外层原有字段保持不变。
  if (ret < 0) {
    return ret;
  }

  // 恢复初始化上传时记录的法律保留状态。
  this->obj_legal_hold = next->obj_legal_hold;
  // 取回对象保留策略供后续合并使用。
  this->obj_retention = next->obj_retention;
  // 各段校验应沿用本次上传指定的类型。
  this->cksum_type = next->cksum_type;
  return 0;
}

// 为上传中的单个段创建写入器。
std::unique_ptr<Writer> FilterMultipartUpload::get_writer(
				  const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t part_num,
				  const std::string& part_num_str)
{
  std::unique_ptr<Writer> writer;
  // 解包对象并同时保留数值段号和请求中的段号字符串。
  writer = next->get_writer(dpp, y, nextObject(obj), owner,
			    ptail_placement_rule, part_num, part_num_str);

  // 单段写入也使用统一的写入包装，完成一段后仍需另行合并。
  return std::make_unique<FilterWriter>(std::move(writer), obj);
}

// 完成和中止上传会竞争同一元数据对象上的锁。
int FilterMPSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur,
				 optional_yield y)
{
  // RADOS 在元数据对象存在且排他加锁成功后才置位并启动续租，失败由调用者处理。
  return next->try_lock(dpp, dur, y);
}
// 释放本次分段操作取得的互斥锁。
int FilterMPSerializer::unlock(const DoutPrefixProvider* dpp, optional_yield y)
{
  // RADOS 先停止续租并等待协程退出，避免释放锁时仍有续租操作在途。
  return next->unlock(dpp, y);
}

// 尝试独占生命周期任务对象以协调多个处理者。
int FilterLCSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur,
				 optional_yield y)
{
  // 交由后端按指定租期竞争，调用者根据返回码决定能否推进任务。
  return next->try_lock(dpp, dur, y);
}
// 结束生命周期任务的受保护操作。
int FilterLCSerializer::unlock(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 使用原加锁实例释放租约，解锁错误原样返回。
  return next->unlock(dpp, y);
}

// 查询生命周期对象中标记对应的桶任务。
int FilterLifecycle::get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                               const std::string& oid, const std::string& marker,
			       LCEntry& entry)
{
  // 对象名限定任务分片，标记定位其中的条目。
  return next->get_entry(dpp, y, oid, marker, entry);
}

// 沿生命周期扫描标记取得下一条任务。
int FilterLifecycle::get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                                    const std::string& oid, const std::string& marker,
				    LCEntry& entry)
{
  // 由下层决定后继条目，本层不自行拼接标记。
  return next->get_next_entry(dpp, y, oid, marker, entry);
}

// 写入一条生命周期任务状态。
int FilterLifecycle::set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                               const std::string& oid, const LCEntry& entry)
{
  // 指定分片对象及完整条目，保存失败由上层处理。
  return next->set_entry(dpp, y, oid, entry);
}

// 批量枚举单个生命周期分片的任务。
int FilterLifecycle::list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                                  const std::string& oid, const std::string& marker,
				  uint32_t max_entries,
				  std::vector<LCEntry>& entries)
{
  // 标记指定续查位置，条数上限控制本次读取规模。
  return next->list_entries(dpp, y, oid, marker, max_entries, entries);
}

// 移除不再需要的生命周期条目。
int FilterLifecycle::rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCEntry& entry)
{
  // 只向指定分片提交该条目，不清空分片头。
  return next->rm_entry(dpp, y, oid, entry);
}

// 加载当前生命周期分片的扫描状态。
int FilterLifecycle::get_head(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, LCHead& head)
{
  // 读取的是任务头记录，与具体桶条目分开。
  return next->get_head(dpp, y, oid, head);
}

// 保存生命周期扫描进度。
int FilterLifecycle::put_head(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCHead& head)
{
  // 下层按对象名写回分片头，过滤器不额外推进游标。
  return next->put_head(dpp, y, oid, head);
}

// 为生命周期任务对象准备互斥句柄。
std::unique_ptr<LCSerializer> FilterLifecycle::get_serializer(
					      const std::string& lock_name,
					      const std::string& oid,
					      const std::string& cookie)
{
  std::unique_ptr<LCSerializer> ns;
  // 锁名和对象确定竞争范围，持有者标识随请求传入。
  ns = next->get_serializer(lock_name, oid, cookie);

  // 保留同一下层实例供之后成对加锁和解锁。
  return std::make_unique<FilterLCSerializer>(std::move(ns));
}

// 尝试取得恢复队列的处理权。
int FilterRestoreSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur,
				 optional_yield y)
{
  // 竞争失败直接交回恢复调度方，不在本层等待下一轮。
  return next->try_lock(dpp, dur, y);
}

// 为恢复任务对象建立独立锁句柄。
std::unique_ptr<RestoreSerializer> FilterRestore::get_serializer(const std::string& lock_name,
						       const std::string& oid,
						       const std::string& cookie) {
  std::unique_ptr<RestoreSerializer> ns;
  // 将锁名、对象名和持有者标识绑定到实际锁实现。
  ns = next->get_serializer(lock_name, oid, cookie);
  // 新包装器接管锁句柄，本次调用尚未取得锁。
  return std::make_unique<FilterRestoreSerializer>(std::move(ns));
}

// 准备承载恢复队列的分片对象。
int FilterRestore::initialize(const DoutPrefixProvider* dpp, optional_yield y,
		  int n_objs, std::vector<std::string>& obj_names) {
  // 对象数量与名称列表一同交给恢复实现。
  return next->initialize(dpp, y, n_objs, obj_names);
}

// 将待恢复任务按批写入一个分片。
int FilterRestore::add_entries(const DoutPrefixProvider* dpp, optional_yield y,
	       		       int index,
			       const std::vector<rgw::restore::RestoreEntry>& restore_entries) {
  // 保留调用方指定的分片编号，不在过滤器内重新散列。
  return next->add_entries(dpp, y, index, restore_entries);
}

/** List all known entries */
// 按分片和续查标记读取一页恢复任务。
int FilterRestore::list(const DoutPrefixProvider *dpp, optional_yield y,
	       	   int index, const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated) {
  // 输入标记与下一页标记分开传递，是否读完由截断标志说明。
  return next->list(dpp, y, index, marker, out_marker, max_entries,
  		    entries, truncated);
}

// 裁剪已有处理进度的恢复任务。
int FilterRestore::trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
		 	        int index, const std::string_view& marker) {
  // 传递分片和标记边界，避免把其他分片的进度用于本次裁剪。
  return next->trim_entries(dpp, y, index, marker);
}


// 在对象写入前为匹配事件预留发布资源。
int FilterNotification::publish_reserve(const DoutPrefixProvider *dpp,
					RGWObjTags* obj_tags)
{
  // 允许没有对象标签，是否匹配及预留失败由实际通知实现判断。
  return next->publish_reserve(dpp, obj_tags);
}

// 普通写入完成后再以最终对象信息提交事件。
int FilterNotification::publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
				       const ceph::real_time& mtime, const
				       std::string& etag, const std::string& version)
{
  // 通知错误独立返回，普通上传调用者此时不会据此回滚对象写入。
  return next->publish_commit(dpp, size, mtime, etag, version);
}

// 将当前数据块或结尾的空缓冲交给下层处理链。
int FilterWriter::process(bufferlist&& data, uint64_t offset)
{
  // 按原字节偏移移交缓冲，非负返回值不能证明对象名已能从桶索引列出。
  return next->process(std::move(data), offset);
}

// RADOS 原子写先等待在途数据，再准备桶索引、写入头对象并提交索引更新。
int FilterWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  // 计费字节数、匹配条件和可选取消输出原样下传，索引提交成功时异步回调可能尚未执行。
  return next->complete(accounted_size, etag, mtime, set_mtime, attrs, cksum,
			delete_at, if_match, if_nomatch, user_data, zones_trace,
			canceled, rctx, flags);
}

// 按键取得脚本源码。
int FilterLuaManager::get_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key, std::string& script)
{
  // 将内容直接写入输出字符串，不执行脚本。
  return next->get_script(dpp, y, key, script);
}

// 获取下层可提供的脚本表示。
std::tuple<rgw::lua::LuaCodeType, int> FilterLuaManager::get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
				             const std::string& key)
{
  // 同时保留源码或字节码的内容及读取状态。
  return next->get_script_or_bytecode(dpp, y, key);
}

// 保存指定键对应的脚本。
int FilterLuaManager::put_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key, const std::string& script)
{
  // 键与脚本文本直接交给存储层，过滤器不改写内容。
  return next->put_script(dpp, y, key, script);
}

// 按存储键移除脚本。
int FilterLuaManager::del_script(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& key)
{
  // 删除结果来自下层，不触发依赖包变更。
  return next->del_script(dpp, y, key);
}

// 请求将一个包加入脚本依赖。
int FilterLuaManager::add_package(const DoutPrefixProvider* dpp, optional_yield y,
                                 const std::string& package_name)
{
  // 包名解析和登记由实际管理器完成。
  return next->add_package(dpp, y, package_name);
}

// 取消指定包的依赖登记。
int FilterLuaManager::remove_package(const DoutPrefixProvider* dpp, optional_yield y, 
                                    const std::string& package_name)
{
  // 以原包名提交移除请求，失败交给调用者处理。
  return next->remove_package(dpp, y, package_name);
}

// 查询脚本管理器当前维护的依赖集合。
int FilterLuaManager::list_packages(const DoutPrefixProvider* dpp, optional_yield y,
                                   rgw::lua::packages_t& packages)
{
  // 下层直接填充包集合，过滤器不保留副本。
  return next->list_packages(dpp, y, packages);
}

// 请求重新加载脚本依赖。
int FilterLuaManager::reload_packages(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 依赖刷新由持有实际环境的管理器执行。
  return next->reload_packages(dpp, y);
}

// 查看当前依赖工具路径。
const std::string& FilterLuaManager::luarocks_path() const {
  // 引用指向下层字符串，使用时须保持管理器存活。
  return next->luarocks_path();
}

// 更新依赖管理工具所在路径。
void FilterLuaManager::set_luarocks_path(const std::string& path) {
  // 直接修改下层配置，之后读取也从同一实例取得。
  next->set_luarocks_path(path);
}
// 关联外部创建的脚本后台执行对象。
void FilterLuaManager::set_lua_background(rgw::lua::Background* background) {
  // 仅传递指针，过滤器不负责启动或释放该对象。
  next->set_lua_background(background);
}

} } // namespace rgw::sal

extern "C" {

// 驱动管理器选择基础过滤器时通过此入口包装已有驱动。
rgw::sal::Driver* newBaseFilter(rgw::sal::Driver* next)
{
  // 构造仅保存下一层指针，区域副本留到初始化时建立。
  rgw::sal::FilterDriver* driver = new rgw::sal::FilterDriver(next);

  // 返回新驱动供管理器初始化并作为请求的入口。
  return driver;
}

}
