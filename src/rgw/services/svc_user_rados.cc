// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/algorithm/string.hpp>

#include "svc_user.h"
#include "svc_user_rados.h"
#include "svc_mdlog.h"
#include "svc_zone.h"
#include "svc_sys_obj.h"
#include "svc_sys_obj_cache.h"

#include "rgw_user.h"
#include "rgw_account.h"
#include "rgw_bucket.h"
#include "rgw_metadata_lister.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_zone.h"
#include "rgw_rados.h"

#include "driver/rados/account.h"
#include "driver/rados/buckets.h"
#include "driver/rados/group.h"
#include "driver/rados/users.h"

#define dout_subsys ceph_subsys_rgw

#define RGW_BUCKETS_OBJ_SUFFIX ".buckets"
#define RGW_VECTOR_BUCKETS_OBJ_SUFFIX ".vectorbuckets"

using namespace std;

// 先接入服务框架，用户缓存推迟到启动时创建。
RGWSI_User_RADOS::RGWSI_User_RADOS(CephContext *cct): RGWSI_User(cct) {
}

// 成员析构时由智能指针释放用户派生缓存。
RGWSI_User_RADOS::~RGWSI_User_RADOS() {
}

// 绑定用户持久化所需的存储连接和本区域服务。
void RGWSI_User_RADOS::init(librados::Rados* rados_,
                            RGWSI_Zone *_zone_svc,
                            RGWSI_MDLog *mdlog_svc,
                            RGWSI_SysObj *_sysobj_svc,
                            RGWSI_SysObj_Cache *_cache_svc)
{
  // 写入操作通过反向引用复用当前服务的查询和清理接口。
  svc.user = this;
  // 账户与组目录通过驱动的集群连接直接访问。
  rados = rados_;
  // 区域配置决定存储池，元数据日志服务接收主记录完成事件。
  svc.zone = _zone_svc;
  svc.mdlog = mdlog_svc;
  // 系统对象门面负责读写，可选缓存维护派生结果的依赖。
  svc.sysobj = _sysobj_svc;
  svc.cache = _cache_svc;
}

// 为按邮箱或密钥反查得到的用户资料创建进程内缓存。
int RGWSI_User_RADOS::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 服务持有缓存实例，条目按索引池和索引键区分。
  uinfo_cache.reset(new RGWChainedCacheImpl<user_info_cache_entry>);
  // 未配置源缓存时跳过注册，查询仍可访问存储。
  uinfo_cache->init(svc.cache);
  return 0;
}

// 定位用户持有的普通桶目录。
rgw_raw_obj RGWSI_User_RADOS::get_buckets_obj(const rgw_user& user) const
{
  // 在完整用户标识后追加普通桶后缀，避免与主记录同名。
  string oid = user.to_str() + RGW_BUCKETS_OBJ_SUFFIX;
  // 普通桶目录与用户主记录共用用户标识池。
  return rgw_raw_obj(svc.zone->get_zone_params().user_uid_pool, oid);
}

// 单独定位同一用户的向量桶列表。
rgw_raw_obj RGWSI_User_RADOS::get_vector_buckets_obj(const rgw_user& user) const
{
  // 向量桶使用独立后缀，删除用户时要分别清理两种目录。
  string oid = user.to_str() + RGW_VECTOR_BUCKETS_OBJ_SUFFIX;
  // 复用用户标识池，返回的地址只指向目录对象。
  return rgw_raw_obj(svc.zone->get_zone_params().user_uid_pool, oid);
}

// 把用户标识池中的对象名转换为元数据枚举结果。
class UserLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  // 每页返回前过滤同池的普通桶目录。
  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // filter out the user.buckets objects
    // 此谓词只检查普通桶后缀，向量桶后缀不会被它排除。
    constexpr auto filter = [] (const std::string& oid) {
                              return oid.ends_with(RGW_BUCKETS_OBJ_SUFFIX);
                            };
    // 'oids' is mutable so we can move its elements instead of copying
    // 将未被排除的对象名移入输出列表，避免再复制整页字符串。
    std::remove_copy_if(std::make_move_iterator(oids.begin()),
                        std::make_move_iterator(oids.end()),
                        std::back_inserter(keys), filter);
  }
};

// 从指定池游标创建用户元数据枚举器。
int RGWSI_User_RADOS::create_lister(const DoutPrefixProvider* dpp,
                                    const std::string& marker,
                                    std::unique_ptr<RGWMetadataLister>& lister)
{
  // 选择主记录所在的池，避免扫描邮箱或密钥映射。
  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  // 由用户专用枚举器负责过滤同池目录对象。
  auto p = std::make_unique<UserLister>(svc.sysobj->get_pool(pool));
  // 空前缀允许扫描整个池，起点由传入的游标决定。
  int r = p->init(dpp, marker, ""); // empty prefix
  // 初始化失败时局部智能指针释放枚举器。
  if (r < 0) {
    return r;
  }
  // 成功后才将枚举器所有权交给调用者。
  lister = std::move(p);
  return 0;
}

// 根据用户标识读取主记录并核对记录头中的身份。
int RGWSI_User_RADOS::read_user_info(const rgw_user& user,
                               RGWUserInfo *info,
                               RGWObjVersionTracker * const objv_tracker,
                               real_time * const pmtime,
                               rgw_cache_entry_info * const cache_info,
                               map<string, bufferlist> * const pattrs,
                               optional_yield y,
                               const DoutPrefixProvider *dpp)
{
  // 匿名用户在此路径按没有持久化记录处理。
  if(user.id == RGW_USER_ANON_ID) {
    ldpp_dout(dpp, 20) << "RGWSI_User_RADOS::read_user_info(): anonymous user" << dendl;
    return -ENOENT;
  }
  bufferlist bl;
  RGWUID user_id;

  // 在用户标识池中按完整用户字符串定位主记录。
  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  const std::string key = get_meta_key(user);
  // 同一次读取可返回版本、修改时间、属性和缓存代数。
  int ret = rgw_get_system_obj(svc.sysobj, pool, key, bl,
                               objv_tracker, pmtime, y, dpp,
                               pattrs, cache_info);
  // 保留底层读取错误，避免把缺失对象当成损坏编码。
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    // 先读与反向索引共用的用户标识头。
    decode(user_id, iter);
    // 记录头与请求身份不符时拒绝交付其他用户的资料。
    if (rgw_user{user_id.id} != user) {
      ldpp_dout(dpp, -1)  << "ERROR: rgw_get_user_info_by_uid(): user id mismatch: " << user_id.id << " != " << user << dendl;
      return -EIO;
    }
    // 只有标识头时跳过资料解码，仍可沿成功路径返回。
    if (!iter.end()) {
      decode(*info, iter);
    }
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode user info, caught buffer::error" << dendl;
    // 编码损坏统一报告输入输出错误。
    return -EIO;
  }

  return 0;
}

// simple struct and function to help decide whether we need to add/remove
// links to the account users index
// 用账户、路径和显示名判断成员目录项是否发生变化。
struct users_entry {
  // 三个视图都借用用户资料中的字符串，只用于当前比较。
  std::string_view account_id, path, name;
  // 账户标识为空表示无需维护账户成员链接。
  constexpr operator bool() { return !account_id.empty(); }
  // 任一字段不同都需要重新判断旧链接和新链接。
  constexpr auto operator<=>(const users_entry&) const = default;
};

// 从可空的用户快照提取账户目录项。
static users_entry account_users_link(const RGWUserInfo* info) {
  // 只有存在资料且隶属账户时才形成有效目录项。
  if (info && !info->account_id.empty()) {
    return {info->account_id, info->path, info->display_name};
  }
  // 缺少旧快照与没有账户都用空目录项参加比较。
  return {};
}

// 判断指定访问密钥在某一版用户资料中是否启用。
static bool s3_key_active(const RGWUserInfo* info, const std::string& id) {
  // 没有快照时视为不存在已启用的旧键。
  if (!info) {
    return false;
  }
  auto i = info->access_keys.find(id);
  // 只有键存在且启用才需要保留对应的反向映射。
  return i != info->access_keys.end() && i->second.active;
}

// 在独立的 Swift 密钥集合中判断名称是否有效。
static bool swift_key_active(const RGWUserInfo* info, const std::string& id) {
  // 新建用户没有旧资料，所有启用的名称都需检查。
  if (!info) {
    return false;
  }
  auto i = info->swift_keys.find(id);
  // 名称仍在集合中但已停用时也视为无效。
  return i != info->swift_keys.end() && i->second.active;
}

// 将用户写入拆为冲突检查、主记录写入和跨对象索引维护。
class PutOperation
{
  // 借用用户服务的依赖集合，在各阶段复用同一区域配置。
  RGWSI_User_RADOS::Svc& svc;
  // 账户和组成员目录通过这条连接访问。
  librados::Rados& rados;
  // 主记录头和所有新反向映射共用的目标用户标识。
  RGWUID ui;
  // 借用本次要保存的新资料，供编码和差异比较。
  const RGWUserInfo& info;
  // 可空的旧快照决定哪些索引可以保留或必须移除。
  RGWUserInfo *old_info;
  // 调用者的版本跟踪器只用于初始化本次操作的副本。
  RGWObjVersionTracker *objv_tracker;
  // 主记录的目标修改时间，零值由核心层选择当前时间。
  const real_time& mtime;
  // 独占标志同时传给主记录和需要写入的反向映射。
  bool exclusive;
  // 主记录的可选扩展属性，反向映射不复制这些属性。
  map<string, bufferlist> *pattrs;
  // 本次写入独用的版本状态，成功后供完成日志读取。
  RGWObjVersionTracker ot;
  // 索引清理失败时尝试保存的附加说明。
  string err_msg;
  // 将调用方的协程上下文传给各次独立的存储操作。
  optional_yield y;

  // 更新清理错误说明，实际向上层传播的仍是返回码。
  void set_err_msg(string msg) {
    // 当前条件只允许覆盖已有文本，初始为空时不会保存首条说明。
    if (!err_msg.empty()) {
      err_msg = std::move(msg);
    }
  }

public:  
  // 捕获贯穿三个阶段的参数并准备统一的目标标识。
  PutOperation(RGWSI_User_RADOS::Svc& svc,
               librados::Rados& rados,
               const RGWUserInfo& info,
               RGWUserInfo *old_info,
               RGWObjVersionTracker *objv_tracker,
               const real_time& mtime,
               bool exclusive,
               map<string, bufferlist> *pattrs,
               optional_yield y) :
      svc(svc), rados(rados), info(info), old_info(old_info),
      objv_tracker(objv_tracker), mtime(mtime),
      exclusive(exclusive), pattrs(pattrs), y(y) {
    // 使用完整用户字符串，确保反向映射能定位同一主记录。
    ui.id = info.user_id.to_str();
  }

  // 在修改存储前确定写版本并检查新增的有效名称是否被占用。
  int prepare(const DoutPrefixProvider *dpp) {
    // 复制外部版本状态，后续写入推进的是局部跟踪器。
    if (objv_tracker) {
      ot = *objv_tracker;
    }

    // 已指定写版本标签时沿用它，不再生成新版本。
    if (ot.write_version.tag.empty()) {
      // 没有可延续的读版本标签时创建新的写版本。
      if (ot.read_version.tag.empty()) {
        ot.generate_new_write_ver(dpp->get_cct());
      } else {
        // 沿用已有标签并把序号推进一位。
        ot.write_version = ot.read_version;
        ot.write_version.ver++;
      }
    }

    // 只对本次变为有效的 Swift 名称查重。
    for (const auto& [id, key] : info.swift_keys) {
      // 停用名称和旧快照中已经启用的名称无需重新查询。
      if (!key.active || swift_key_active(old_info, id))
        continue;
      /* check if swift mapping exists */
      RGWUserInfo inf;
      // 按名称反查目标用户，预查本身不会锁定该映射。
      int r = svc.user->get_user_info_by_swift(id, &inf, nullptr, nullptr, nullptr, y, dpp);
      // 仅成功查到新旧身份以外的用户才报冲突，查询错误不在此返回。
      if (r >= 0 && inf.user_id != info.user_id &&
          (!old_info || inf.user_id != old_info->user_id)) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, swift id (" << id
          << ") already mapped to another user (" << info.user_id << ")" << dendl;
        return -EEXIST;
      }
    }

    /* check if access keys already exist */
    // 对新资料中的每个访问密钥判断是否需要查重。
    for (const auto& [id, key] : info.access_keys) {
      // 停用的访问密钥不创建反向映射。
      if (!key.active) // new key not active
        continue;
      // 原来已启用的键交给完成阶段判断是否因改名而重写。
      if (s3_key_active(old_info, id)) // old key already active
        continue;
      RGWUserInfo inf;
      // 通过访问密钥索引查出当前指向的用户。
      int r = svc.user->get_user_info_by_access_key(id, &inf, nullptr, nullptr, nullptr, y, dpp);
      // 改名时允许映射仍指向旧身份，只有查明属于第三方才拒绝。
      if (r >= 0 && inf.user_id != info.user_id &&
          (!old_info || inf.user_id != old_info->user_id)) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, access key already mapped to another user" << dendl;
        return -EEXIST;
      }
    }

    // 新资料隶属账户且目录字段变化时才校验显示名。
    if (account_users_link(&info) &&
        account_users_link(&info) != account_users_link(old_info)) {
      // 账户目录以显示名查找成员，空名不能作为有效入口。
      if (info.display_name.empty()) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, display name "
            "can't be empty in an account" << dendl;
        return -EINVAL;
      }

      const RGWZoneParams& zone = svc.zone->get_zone_params();
      // 定位新账户自己的用户目录，限定名称冲突检查的范围。
      const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
      std::string existing_uid;
      // 读取该显示名对应的用户标识，供下一步核对。
      int r = rgwrados::users::get(dpp, y, rados, users,
                                   info.display_name, existing_uid);
      // 仅查到其他用户占用此名时拒绝，读取失败没有在这里中止写入。
      if (r >= 0 && existing_uid != info.user_id.id) {
        ldpp_dout(dpp, 0) << "WARNING: can't store user info, display name "
            "already exists in account" << dendl;
        return -EEXIST;
      }
    }

    return 0;
  }

  // 写入用户主记录，并将该记录的完成状态交给元数据日志服务。
  int put(const DoutPrefixProvider *dpp) {
    bufferlist data_bl;
    // 按读取端约定先编码用户标识，再追加完整资料。
    encode(ui, data_bl);
    encode(info, data_bl);

    // 主记录使用用户标识池和完整用户字符串作为地址。
    const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
    const std::string key = RGWSI_User::get_meta_key(info.user_id);
    // 只给主记录附带本次写版本、修改时间和扩展属性。
    int r = rgw_put_system_obj(dpp, svc.sysobj, pool, key, data_bl,
                               exclusive, &ot, mtime, y, pattrs);
    // 主记录写入失败时不记完成日志，也不进入索引阶段。
    if (r < 0) {
      return r;
    }
    // 日志失败会返回错误，此时主记录已写入而后续索引尚未更新。
    return svc.mdlog->complete_entry(dpp, y, "user", key, &ot);
  }

  // 逐个写入反向映射，再清理旧链接并补齐账户和组成员关系。
  int complete(const DoutPrefixProvider *dpp) {
    int ret;

    bufferlist link_bl;
    // 反向索引正文只编码目标标识，查询完整资料还需再读主记录。
    encode(ui, link_bl);

    // 空邮箱不创建新映射，旧邮箱由后面的清理阶段处理。
    if (!info.user_email.empty()) {
      // only if new index changed
      // 只比较邮箱本身，大小写变化或仅用户改名不会触发这次重写。
      if (!old_info || !boost::iequals(info.user_email, old_info->user_email)) {
        // store as lower case for case-insensitive matching
        std::string oid = info.user_email;
        // 统一转成小写，使查询和删除使用同一个对象名。
        boost::to_lower(oid);
        // 在邮箱池单独写入映射，不复用主记录的版本条件。
        ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_email_pool, oid,
                                 link_bl, exclusive, NULL, real_time(), y);
        // 邮箱映射失败时停止，已成功的主记录写入不会撤销。
        if (ret < 0)
          return ret;
      }
    }

    // 用户标识变化后，即使密钥未变也要把映射指向新身份。
    const bool renamed = old_info && old_info->user_id != info.user_id;
    // 为新资料中有效的访问密钥逐个建立映射。
    for (const auto& [id, key] : info.access_keys) {
      // 失效密钥交给旧索引清理阶段。
      if (!key.active)
        continue;
      // 仍指向同一用户的有效旧键无需重写。
      if (s3_key_active(old_info, id) && !renamed)
        continue;

      // 以密钥标识作为对象名，把用户标识写入密钥池。
      ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_keys_pool, id,
                               link_bl, exclusive, NULL, real_time(), y);
      // 首个失败即终止，之前成功的映射仍然存在。
      if (ret < 0)
        return ret;
    }

    // Swift 名称使用独立的索引池和启用状态。
    for (const auto& [id, key] : info.swift_keys) {
      // 不为停用的 Swift 名称建立入口。
      if (!key.active)
        continue;
      // 只有用户身份未变时才可复用原来的有效映射。
      if (swift_key_active(old_info, id) && !renamed)
        continue;

      // 写入指向当前用户的 Swift 名称映射。
      ret = rgw_put_system_obj(dpp, svc.sysobj, svc.zone->get_zone_params().user_swift_pool, id,
                               link_bl, exclusive, NULL, real_time(), y);
      // 失败时不会继续删除旧索引或添加成员关系。
      if (ret < 0)
        return ret;
    }

    // 需要旧快照才能识别已废弃的映射。
    if (old_info) {
      // 新映射写完后再清理旧入口，避免提前删除仍要复用的键。
      ret = remove_old_indexes(*old_info, info, y, dpp);
      // 清理出错会留下已写的新入口，后续目录更新不会执行。
      if (ret < 0) {
        return ret;
      }
    }

    // 新账户目录项存在且与旧值不同才需要添加。
    if (account_users_link(&info) &&
        account_users_link(&info) != account_users_link(old_info)) {
      // link the user to its account
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      // 取新账户的成员目录作为本次链接目标。
      const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
      // 以非独占方式写入成员资料，条数上限取无符号三十二位最大值。
      ret = rgwrados::users::add(dpp, y, rados, users, info, false,
                                 std::numeric_limits<uint32_t>::max());
      // 此处失败时旧账户链接可能已经删除。
      if (ret < 0) {
        ldpp_dout(dpp, 20) << "WARNING: failed to link user "
            << info.user_id << " to account " << info.account_id
            << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
      ldpp_dout(dpp, 20) << "linked user " << info.user_id
          << " to account " << info.account_id << dendl;
    }

    // 逐个补入新资料中出现的组成员关系。
    for (const auto& group_id : info.group_ids) {
      // 旧快照已有该组时直接保留原链接。
      if (old_info && old_info->group_ids.count(group_id)) {
        continue;
      }
      // link the user to its group
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      // 每个组使用各自的成员目录对象。
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      // 用显示名、路径和用户标识构造组内成员记录。
      ret = rgwrados::users::add(dpp, y, rados, users, info, false,
                                 std::numeric_limits<uint32_t>::max());
      // 某组添加失败不会回滚先前已完成的成员变更。
      if (ret < 0) {
        ldpp_dout(dpp, 20) << "WARNING: failed to link user "
            << info.user_id << " to group " << group_id
            << ": " << cpp_strerror(ret) << dendl;
        return ret;
      }
      ldpp_dout(dpp, 20) << "linked user " << info.user_id
          << " to group " << group_id << dendl;
    }

    return 0;
  }

  // 根据新旧快照撤销已不适用的主记录、反向映射和成员链接。
  int remove_old_indexes(const RGWUserInfo& old_info, const RGWUserInfo& new_info, optional_yield y, const DoutPrefixProvider *dpp) {
    int ret;

    // 旧身份非空且与新身份不同时才删除原用户主记录。
    if (!old_info.user_id.empty() &&
        old_info.user_id != new_info.user_id) {
      // 跨租户改名在清理阶段被拒绝，之前的新记录写入不会自动撤销。
      if (old_info.user_id.tenant != new_info.user_id.tenant) {
        ldpp_dout(dpp, 0) << "ERROR: tenant mismatch: " << old_info.user_id.tenant << " != " << new_info.user_id.tenant << dendl;
        return -EINVAL;
      }
      // 删除旧身份时不传新主记录的版本跟踪器。
      ret = svc.user->remove_uid_index(old_info, nullptr, y, dpp);
      // 旧记录已经缺失可继续清理，其余错误终止后续步骤。
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not remove index for uid " + old_info.user_id.to_str());
        return ret;
      }
    }

    // 旧邮箱非空且忽略大小写后仍有变化才需要删除。
    if (!old_info.user_email.empty() &&
        !boost::iequals(old_info.user_email, new_info.user_email)) {
      // 按旧邮箱的规范化名称移除映射。
      ret = svc.user->remove_email_index(dpp, old_info.user_email, y);
      // 旧邮箱已不存在时仍可继续清理其他键。
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not remove index for email " + old_info.user_email);
        return ret;
      }
    }

    // 从旧集合查找被删除或停用的访问密钥。
    for (const auto& [id, key] : old_info.access_keys) {
      // 仅清理原先启用而新资料中已不再启用的键。
      if (key.active && !s3_key_active(&new_info, id)) {
        // 删除旧密钥指向用户的反向入口。
        ret = svc.user->remove_key_index(dpp, key, y);
        // 忽略已删除的入口，其他错误保留给调用方。
        if (ret < 0 && ret != -ENOENT) {
          set_err_msg("ERROR: could not remove index for key " + id);
          return ret;
        }
      }
    }

    // 对旧 Swift 名称执行同样的有效性比较。
    for (const auto& [id, key] : old_info.swift_keys) {
      // 保留新资料中仍启用的名称，避免删掉改名时刚重写的映射。
      if (key.active && !swift_key_active(&new_info, id)) {
        // 在 Swift 索引池撤销该名称。
        ret = svc.user->remove_swift_name_index(dpp, id, y);
        // 只容忍目标缺失，其他失败阻止后续目录清理。
        if (ret < 0 && ret != -ENOENT) {
          set_err_msg("ERROR: could not remove index for swift_name " + id);
          return ret;
        }
      }
    }

    // 离开账户或账户、路径、显示名变化时撤销旧目录项。
    if (account_users_link(&old_info) &&
        account_users_link(&old_info) != account_users_link(&info)) {
      // unlink the old name from its account
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      // 选择旧账户的目录，不能用新账户替代。
      const auto& users = rgwrados::account::get_users_obj(zone, old_info.account_id);
      // 以旧显示名定位需要移除的成员。
      ret = rgwrados::users::remove(dpp, y, rados, users, old_info.display_name);
      // 旧链接缺失可继续，其余错误会阻止添加新链接。
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not unlink from account " + old_info.account_id);
        return ret;
      }
    }

    // 以旧组集合为起点找出退出的组。
    for (const auto& group_id : old_info.group_ids) {
      // 新资料中仍有该组时保留成员关系。
      if (info.group_ids.count(group_id)) {
        continue;
      }
      // remove from the old group
      const RGWZoneParams& zone = svc.zone->get_zone_params();
      // 定位本轮退出的组所持有的成员目录。
      const auto& users = rgwrados::group::get_users_obj(zone, group_id);
      // 按旧显示名移除组内成员记录。
      ret = rgwrados::users::remove(dpp, y, rados, users, old_info.display_name);
      // 已经退组可继续处理其余组，其他错误立即返回。
      if (ret < 0 && ret != -ENOENT) {
        set_err_msg("ERROR: could not unlink from group " + group_id);
        return ret;
      }
    }

    return 0;
  }

  // 向需要额外说明的调用方借出本次操作保存的文本。
  const string& get_err_msg() {
    return err_msg;
  }
};

// 顺序执行用户保存的三个阶段，任一阶段出错都直接返回。
int RGWSI_User_RADOS::store_user_info(const RGWUserInfo& info,
                                RGWUserInfo *old_info,
                                RGWObjVersionTracker *objv_tracker,
                                const real_time& mtime,
                                bool exclusive,
                                map<string, bufferlist> *attrs,
                                optional_yield y,
                                const DoutPrefixProvider *dpp)
{
  // 本次操作借用新旧资料直到所有同步或协程等待结束。
  PutOperation op(svc, *rados, info, old_info, objv_tracker,
                  mtime, exclusive, attrs, y);

  // 先准备版本并检查名称冲突，尚未写入用户主记录。
  int r = op.prepare(dpp);
  // 预检查失败时没有本次写入产生的索引需要清理。
  if (r < 0) {
    return r;
  }

  // 写入主记录并请求记录完成日志。
  r = op.put(dpp);
  // 即使只有日志失败也跳过索引维护。
  if (r < 0) {
    return r;
  }

  // 最后才逐个维护按名称查找用户所需的入口。
  r = op.complete(dpp);
  // 此处返回失败可能已有部分索引生效，本函数没有跨对象回滚。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 按访问密钥标识删除密钥池里的反向对象。
int RGWSI_User_RADOS::remove_key_index(const DoutPrefixProvider *dpp, 
                                       const RGWAccessKey& access_key,
                                       optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().user_keys_pool, access_key.id);
  // 为密钥映射取得独立的系统对象操作入口。
  auto sysobj = svc.sysobj->get_obj(obj);
  // 将删除结果交给上层决定能否容忍对象缺失。
  return sysobj.wop().remove(dpp, y);
}

// 按与邮箱写入相同的规则定位待删对象。
int RGWSI_User_RADOS::remove_email_index(const DoutPrefixProvider *dpp, 
                                         const string& email,
                                         optional_yield y)
{
  // 未配置邮箱时没有对应的索引需要清理。
  if (email.empty()) {
    return 0;
  }
  std::string oid = email;
  // 规范化大小写以匹配写入时的对象名。
  boost::to_lower(oid);
  rgw_raw_obj obj(svc.zone->get_zone_params().user_email_pool, oid);
  // 取得邮箱池中的映射对象，避免误删用户主记录。
  auto sysobj = svc.sysobj->get_obj(obj);
  // 通过系统对象写接口删除并沿用其缓存失效流程。
  return sysobj.wop().remove(dpp, y);
}

// 仅移除 Swift 名称对应的反向索引。
int RGWSI_User_RADOS::remove_swift_name_index(const DoutPrefixProvider *dpp,
                                              const string& swift_name,
                                              optional_yield y)
{
  rgw_raw_obj obj(svc.zone->get_zone_params().user_swift_pool, swift_name);
  // 以未转换大小写的 Swift 名称取得系统对象。
  auto sysobj = svc.sysobj->get_obj(obj);
  // 删除错误由调用方按清理场景处理。
  return sysobj.wop().remove(dpp, y);
}

// 先清除各查找入口和成员关系，最后才尝试删除用户主记录。
/**
 * delete a user's presence from the RGW system.
 * First remove their bucket ACLs, then delete them
 * from the user and user email pools. This leaves the pools
 * themselves alone, as well as any ACLs embedded in object xattrs.
 */
int RGWSI_User_RADOS::remove_user_info(const RGWUserInfo& info,
                                 RGWObjVersionTracker *objv_tracker,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp)
{
  int ret;

  // 遍历用户持有的访问密钥以撤销可用入口。
  for (const auto& [id, key] : info.access_keys) {
    // 跳过停用键，避免删除无需由该用户维护的映射。
    if (!key.active) {
      continue;
    }
    ldpp_dout(dpp, 10) << "removing key index: " << id << dendl;
    // 在删除主记录之前先撤销按密钥反查的路径。
    ret = remove_key_index(dpp, key, y);
    // 已缺失视为清理完成，其他错误使主记录暂时保留。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << id << " (access key object), should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  }

  // 逐一撤销用户的 Swift 名称映射。
  for (const auto& [id, key] : info.swift_keys) {
    // 只处理仍处于启用状态的名称。
    if (!key.active) {
      continue;
    }
    ldpp_dout(dpp, 10) << "removing swift subuser index: " << id << dendl;
    /* check if swift mapping exists */
    // 直接尝试删除，由返回码判断名称是否已缺失。
    ret = remove_swift_name_index(dpp, id, y);
    // 非缺失错误会阻止后续邮箱和目录删除。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << id << " (swift name object), should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  }

  ldpp_dout(dpp, 10) << "removing email index: " << info.user_email << dendl;
  // 邮箱为空时辅助函数直接返回成功。
  ret = remove_email_index(dpp, info.user_email, y);
  // 邮箱入口不存在也可继续清理用户目录。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: could not remove email index object for "
        << info.user_email << ", should be fixed (err=" << ret << ")" << dendl;
    return ret;
  }

  // 未隶属账户的用户才在此处清理自己的两类桶目录。
  if (info.account_id.empty()) {
    // 根据完整用户标识定位普通桶列表。
    rgw_raw_obj uid_bucks = get_buckets_obj(info.user_id);
    ldpp_dout(dpp, 10) << "removing user buckets index" << dendl;
    // 取得普通桶目录系统对象，操作范围不包含桶内数据。
    auto sysobj = svc.sysobj->get_obj(uid_bucks);
    // 删除的是列表对象，未逐桶执行删除。
    ret = sysobj.wop().remove(dpp, y);
    // 普通桶目录已缺失时仍要检查向量桶目录。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << info.user_id << ":" << uid_bucks << ", should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }

    // 独立定位向量桶目录，不能沿用普通桶的对象名。
    rgw_raw_obj uid_vector_bucks = get_vector_buckets_obj(info.user_id);
    ldpp_dout(dpp, 10) << "removing user vector buckets index" << dendl;
    // 为向量桶目录建立单独的系统对象句柄。
    auto vector_sysobj = svc.sysobj->get_obj(uid_vector_bucks);
    // 通过同一写接口移除向量桶列表。
    ret = vector_sysobj.wop().remove(dpp, y);
    // 非缺失错误阻止继续清理组和主记录。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove " << info.user_id << ":" << uid_vector_bucks << ", should be fixed (err=" << ret << ")" << dendl;
      return ret;
    }
  // 账户成员仅在非根用户时执行按显示名解绑的分支。
  } else if (info.type != TYPE_ROOT) {
    // unlink the name from its account
    const RGWZoneParams& zone = svc.zone->get_zone_params();
    // 取得该用户所属账户的成员目录。
    const auto& users = rgwrados::account::get_users_obj(zone, info.account_id);
    // 从目录移除显示名，保留账户本身。
    ret = rgwrados::users::remove(dpp, y, *rados, users, info.display_name);
    // 此处连目录项不存在也会返回错误，与旧索引清理规则不同。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << info.account_id << ": " << cpp_strerror(ret) << dendl;
      return ret;
    }
  }

  // 无论是否属于账户，都按用户资料中的组逐个解绑。
  for (const auto& group_id : info.group_ids) {
    const RGWZoneParams& zone = svc.zone->get_zone_params();
    // 选取当前组的成员目录。
    const auto& users = rgwrados::group::get_users_obj(zone, group_id);
    // 以用户显示名移除该组的成员链接。
    ret = rgwrados::users::remove(dpp, y, *rados, users, info.display_name);
    // 已无链接时继续下一个组，其他错误中止删除。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from group "
          << group_id << ": " << cpp_strerror(ret) << dendl;
      return ret;
    }
  }

  // 所有关联清理完成后才带调用者版本条件删除主记录。
  ret = remove_uid_index(info, objv_tracker, y, dpp);
  // 这里也容忍缺失，其他错误不会恢复此前已移除的入口。
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  return 0;
}

// 删除用户标识池中的主记录，按实际删除结果决定是否写日志。
int RGWSI_User_RADOS::remove_uid_index(const RGWUserInfo& user_info, RGWObjVersionTracker *objv_tracker,
                                       optional_yield y, const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 10) << "removing user index: " << user_info.user_id << dendl;

  const rgw_pool& pool = svc.zone->get_zone_params().user_uid_pool;
  // 使用与写入时一致的完整用户标识作为元数据键。
  const std::string key = get_meta_key(user_info.user_id);
  // 将可选版本条件传到系统对象删除操作。
  int ret = rgw_delete_system_obj(dpp, svc.sysobj, pool, key, objv_tracker, y);
  // 对象已缺失或版本条件冲突均按成功返回且跳过日志，冲突时对象可能仍在。
  if (ret == -ENOENT || ret  == -ECANCELED) {
    return 0; // success but no mdlog entry
  }
  // 其他删除失败必须传回调用方。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not remove " << user_info.user_id
        << ": " << cpp_strerror(ret) << dendl;
    return ret;
  }

  // 只有删除操作成功才请求记录该用户的完成事件。
  return svc.mdlog->complete_entry(dpp, y, "user", key, objv_tracker);
}

// 读取单个反向索引对象，解出它指向的标识。
static int read_index(const DoutPrefixProvider* dpp, optional_yield y,
                      RGWSI_SysObj* svc_sysobj, const rgw_pool& pool,
                      const std::string& key, ceph::real_time* mtime,
                      RGWUID& uid)
{
  bufferlist bl;
  // 可取索引本身的修改时间，不请求主记录版本或缓存依赖。
  int r = rgw_get_system_obj(svc_sysobj, pool, key, bl,
                             nullptr, mtime, y, dpp);
  // 找不到映射时直接返回，不尝试把索引键当成用户标识。
  if (r < 0) {
    return r;
  }
  try {
    auto iter = bl.cbegin();
    // 读取与写入映射时相同的用户标识编码。
    decode(uid, iter);
  } catch (const buffer::error&) {
    // 损坏的映射不能当作正常的索引未命中。
    return -EIO;
  }
  return 0;
}

// 按索引键查找用户，缓存未命中时先读映射再读主记录。
int RGWSI_User_RADOS::get_user_info_from_index(const string& key,
                                               const rgw_pool& pool,
                                               RGWUserInfo *info,
                                               RGWObjVersionTracker* objv_tracker,
                                               std::map<std::string, bufferlist>* pattrs,
                                               real_time* pmtime, optional_yield y,
                                               const DoutPrefixProvider* dpp)
{
  // 把池名纳入业务键，隔离不同索引池中的同名入口。
  string cache_key = pool.to_str() + "/" + key;

  // 命中派生值时无需再访问映射对象和主记录。
  if (auto e = uinfo_cache->find(cache_key)) {
    *info = e->info;
    // 按需返回主记录版本，供后续条件操作使用。
    if (objv_tracker)
      *objv_tracker = e->objv_tracker;
    // 命中时复制属性，缓存中的副本仍可供其他查询复用。
    if (pattrs)
      *pattrs = e->attrs;
    // 与回源路径一致，返回的是映射对象的修改时间。
    if (pmtime)
      *pmtime = e->mtime;
    return 0;
  }

  user_info_cache_entry e;
  RGWUID uid;

  // 第一次读取只解析目标标识并保留索引时间。
  int ret = read_index(dpp, y, svc.sysobj, pool, key, &e.mtime, uid);
  // 映射读取失败时没有可靠的主记录地址。
  if (ret < 0) {
    return ret;
  }

  // 共享索引可能指向账户，用户查询将这类命中视为没有对应用户。
  if (rgw::account::validate_id(uid.id)) {
    // this index is used for an account, not a user
    return -ENOENT;
  }

  rgw_cache_entry_info cache_info;
  // 第二次读取收集主记录版本、属性和缓存代数，保留原来的索引时间。
  ret = read_user_info(rgw_user{uid.id}, &e.info, &e.objv_tracker,
                       nullptr, &cache_info, &e.attrs, y, dpp);
  // 映射存在也不保证主记录可读，失败时不建立派生缓存。
  if (ret < 0) {
    return ret;
  }

  // 只挂接主记录这一项依赖，代数已变或缓存关闭导致挂接失败也不影响本次返回。
  uinfo_cache->put(dpp, svc.cache, cache_key, &e, { &cache_info });

  // 先完成缓存复制再向调用者交付用户资料。
  *info = e.info;
  // 版本来自第二次读取的主记录。
  if (objv_tracker)
    *objv_tracker = e.objv_tracker;
  // 时间来自第一次读取的索引对象。
  if (pmtime)
    *pmtime = e.mtime;
  ldpp_dout(dpp, 20) << "get_user_info_from_index found " << e.attrs.size() << " xattrs" << dendl;
  // 缓存挂接已结束，可将局部属性表移动给调用方。
  if (pattrs)
    *pattrs = std::move(e.attrs);

  return 0;
}

// 通过规范化的邮箱对象名查找用户。
/**
 * Given an email, finds the user info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_email(const string& email, RGWUserInfo *info,
                                       RGWObjVersionTracker *objv_tracker,
                                       std::map<std::string, bufferlist>* pattrs,
                                       real_time *pmtime, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  std::string oid = email;
  // 与写入和删除路径使用相同的小写规则。
  boost::to_lower(oid);
  // 从邮箱池反查，指向账户的映射不会作为用户返回。
  return get_user_info_from_index(oid, svc.zone->get_zone_params().user_email_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

// 按原始 Swift 名称选择反向映射。
/**
 * Given an swift username, finds the user_info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_swift(const string& swift_name,
                                       RGWUserInfo *info,        /* out */
                                       RGWObjVersionTracker * const objv_tracker,
                                       std::map<std::string, bufferlist>* pattrs,
                                       real_time * const pmtime, optional_yield y,
                                       const DoutPrefixProvider *dpp)
{
  // 在 Swift 专用池中解析用户，避免与同名访问密钥混淆。
  return get_user_info_from_index(swift_name,
                                  svc.zone->get_zone_params().user_swift_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

// 为访问密钥查询提供用户资料，认证层仍需校验凭据。
/**
 * Given an access key, finds the user info associated with it.
 * returns: 0 on success, -ERR# on failure (including nonexistence)
 */
int RGWSI_User_RADOS::get_user_info_by_access_key(const std::string& access_key,
                                            RGWUserInfo *info,
                                            RGWObjVersionTracker* objv_tracker,
                                            std::map<std::string, bufferlist>* pattrs,
                                            real_time *pmtime, optional_yield y,
                                            const DoutPrefixProvider *dpp)
{
  // 用访问密钥标识定位映射，随后按目标标识加载用户。
  return get_user_info_from_index(access_key,
                                  svc.zone->get_zone_params().user_keys_pool,
                                  info, objv_tracker, pattrs, pmtime, y, dpp);
}

// 直接读取邮箱索引，保留调用方区分账户和用户的能力。
int RGWSI_User_RADOS::read_email_index(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view email,
                                       RGWUID& uid)
{
  // 使用与用户邮箱反查相同的区域索引池。
  const rgw_pool& pool = svc.zone->get_zone_params().user_email_pool;
  std::string oid{email};
  // 查找前将调用者借出的邮箱文本复制并转成小写。
  boost::to_lower(oid);
  // 只返回映射中的标识，不读取用户资料或排除账户。
  return read_index(dpp, y, svc.sysobj, pool, oid, nullptr, uid);
}
