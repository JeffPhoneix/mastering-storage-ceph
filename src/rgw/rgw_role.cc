// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <ctime>
#include <regex>
#include <boost/algorithm/string/replace.hpp>

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"
#include "common/ceph_time.h"
#include "rgw_zone.h"

#include "include/types.h"
#include "rgw_string.h"

#include "rgw_common.h"
#include "rgw_role.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 按角色元数据的外部字段名输出记录，IAM 接口另有自己的字段选择。
void RGWRoleInfo::dump(Formatter *f) const
{
  encode_json("RoleId", id , f);
  std::string role_name;
  // 无租户时保持短名，避免多出分隔符。
  if (tenant.empty()) {
    role_name = name;
  } else {
    // 有租户时将其编码进可逆的角色名。
    role_name = tenant + '$' + name;
  }
  encode_json("RoleName", role_name , f);
  encode_json("Path", path, f);
  encode_json("Arn", arn, f);
  encode_json("CreateDate", creation_date, f);
  encode_json("Description", description, f);
  // 分开输出会话时长限制、信任文档与账户归属。
  encode_json("MaxSessionDuration", max_session_duration, f);
  encode_json("AssumeRolePolicyDocument", trust_policy, f);
  encode_json("AccountId", account_id, f);
  // 内联权限表非空时才打开文档数组。
  if (!perm_policy_map.empty()) {
    f->open_array_section("PermissionPolicies");
    // 每个策略名与正文作为同一对象输出。
    for (const auto& it : perm_policy_map) {
      f->open_object_section("Policy");
      encode_json("PolicyName", it.first, f);
      encode_json("PolicyValue", it.second, f);
      f->close_section();
    }
    f->close_section();
  }
  // 托管权限单独列出，避免与内联文档混淆。
  if (!managed_policies.arns.empty()) {
    f->open_array_section("ManagedPermissionPolicies");
    // 每个绑定只输出完整 ARN。
    for (const auto& arn : managed_policies.arns) {
      encode_json("PolicyArn", arn, f);
    }
    f->close_section();
  }
  // 空标签集省略整个字段。
  if (!tags.empty()) {
    f->open_array_section("Tags");
    // 逐项输出以保留重复键对应的多个值。
    for (const auto& it : tags) {
      f->open_object_section("Tag");
      encode_json("Key", it.first, f);
      encode_json("Value", it.second, f);
      f->close_section();
    }
    f->close_section();
  }
}

// 从外部字段还原角色快照及可选集合。
void RGWRoleInfo::decode_json(JSONObj *obj)
{
  // 先读取身份和策略标量，租户前缀稍后拆分。
  JSONDecoder::decode_json("RoleId", id, obj);
  JSONDecoder::decode_json("RoleName", name, obj);
  JSONDecoder::decode_json("Path", path, obj);
  JSONDecoder::decode_json("Arn", arn, obj);
  JSONDecoder::decode_json("CreateDate", creation_date, obj);
  JSONDecoder::decode_json("Description", description, obj);
  JSONDecoder::decode_json("MaxSessionDuration", max_session_duration, obj);
  JSONDecoder::decode_json("AssumeRolePolicyDocument", trust_policy, obj);
  JSONDecoder::decode_json("AccountId", account_id, obj);

  auto tags_iter = obj->find_first("Tags");
  // 仅在存在标签数组时遍历其子项。
  if (!tags_iter.end()) {
    JSONObj* tags_json = *tags_iter;
    auto iter = tags_json->find_first();

    // 每轮独立解码一对键值并追加到多值映射。
    for (; !iter.end(); ++iter) {
      std::string key, val;
      JSONDecoder::decode_json("Key", key, *iter);
      JSONDecoder::decode_json("Value", val, *iter);
      this->tags.emplace(key, val);
    }
  }

  // 内联策略数组缺省时不改动现有策略表。
  if (auto perm_policy_iter = obj->find_first("PermissionPolicies");
      !perm_policy_iter.end()) {
    JSONObj* perm_policies = *perm_policy_iter;
    auto iter = perm_policies->find_first();

    // 按名称插入每份文档，重名时保留已插入项。
    for (; !iter.end(); ++iter) {
      std::string policy_name, policy_val;
      JSONDecoder::decode_json("PolicyName", policy_name, *iter);
      JSONDecoder::decode_json("PolicyValue", policy_val, *iter);
      this->perm_policy_map.emplace(policy_name, policy_val);
    }
  }

  // 托管策略字段存在时从各子项恢复引用。
  if (auto p = obj->find_first("ManagedPermissionPolicies"); !p.end()) {
    // 集合插入使相同 ARN 只保留一份。
    for (auto iter = (*p)->find_first(); !iter.end(); ++iter) {
      std::string arn = (*iter)->get_data();
      this->managed_policies.arns.insert(std::move(arn));
    }
  }

  // 以第一个美元符号为界拆回租户与角色短名。
  if (auto pos = name.find('$'); pos != std::string::npos) {
    tenant = name.substr(0, pos);
    name = name.substr(pos+1);
  }
}

namespace rgw::sal {

// 角色资源名省略区域段，后接账户号或租户。
const string RGWRole::role_arn_prefix = "arn:aws:iam::";

// 将请求字段移入角色快照并补齐创建所需的默认值。
RGWRole::RGWRole(std::string name,
              std::string tenant,
              rgw_account_id account_id,
              std::string path,
              std::string trust_policy,
              std::string description,
              std::string max_session_duration_str,
              std::multimap<std::string,std::string> tags)
{
  // 接管名称、归属、信任文档和标签，暂不写入存储。
  info.name = std::move(name);
  info.account_id = std::move(account_id);
  info.path = std::move(path);
  info.trust_policy = std::move(trust_policy);
  info.tenant = std::move(tenant);
  info.tags = std::move(tags);
  // 根路径保证拼接资源名时角色名前有分隔符。
  if (this->info.path.empty())
    this->info.path = "/";
  // 名称中显式指定的租户优先于独立传入的租户。
  extract_name_tenant(this->info.name);
  info.description = std::move(description);
  // 未指定会话上限时默认一小时。
  if (max_session_duration_str.empty()) {
    info.max_session_duration = SESSION_DURATION_MIN;
  } else {
    // 字符串在此转为秒数，范围由后续校验判断，转换异常未在此捕获。
    info.max_session_duration = std::stoull(max_session_duration_str);
  }
  // 修改时间先置为时钟零点。
  info.mtime = real_time();
}

// 按标识构造的句柄还需要加载才能使用角色策略。
RGWRole::RGWRole(std::string id)
{
  info.id = std::move(id);
}

// 检查角色允许的最长会话时间配置。
bool RGWRole::validate_max_session_duration(const DoutPrefixProvider* dpp)
{
  // 一小时和十二小时两个边界都允许。
  if (info.max_session_duration < SESSION_DURATION_MIN ||
          info.max_session_duration > SESSION_DURATION_MAX) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid session duration, should be between 3600 and 43200 seconds " << dendl;
    return false;
  }
  return true;
}

// 在创建角色之前逐项拒绝无效字段。
bool RGWRole::validate_input(const DoutPrefixProvider* dpp)
{
  // 限制的是拆掉租户后的短名长度。
  if (info.name.length() > MAX_ROLE_NAME_LEN) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid name length " << dendl;
    return false;
  }

  // 路径长度独立计入首尾斜杠。
  if (info.path.length() > MAX_PATH_NAME_LEN) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid path length " << dendl;
    return false;
  }

  // 全串匹配要求至少一个合法名称字符。
  std::regex regex_name("[A-Za-z0-9:=,.@-]+");
  if (! std::regex_match(info.name, regex_name)) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid chars in name " << dendl;
    return false;
  }

  // 允许根路径，其他路径须以斜杠包围非空可见字符。
  std::regex regex_path("(/[!-~]+/)|(/)");
  if (! std::regex_match(info.path,regex_path)) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid chars in path " << dendl;
    return false;
  }

  // 最后检查秒数上限，失败时阻止创建。
  if (!validate_max_session_duration(dpp)) {
    return false;
  }
  return true;
}

// 从限定名提取归属，未提供分隔符则保留构造参数。
void RGWRole::extract_name_tenant(const std::string& str) {
  if (auto pos = str.find('$');
      pos != std::string::npos) {
    // 先读取前缀再改写名称，入参可引用当前名称本身。
    info.tenant = str.substr(0, pos);
    info.name = str.substr(pos+1);
  }
}

// 补齐角色标识、资源名和时间后交由驱动排他创建。
int RGWRole::create(const DoutPrefixProvider *dpp, const std::string& role_id, optional_yield y)
{
  // 参数失败时尚未生成新标识或写入后端。
  if (! validate_input(dpp)) {
    return -EINVAL;
  }

  // 非空参数优先，可沿用主站创建后回传的角色标识。
  if (!role_id.empty()) {
    info.id = role_id;
  }

  // 只有两处均未提供标识时才生成随机标识。
  if (info.id.empty()) {
    /* create unique id */
    uuid_d new_uuid;
    char uuid_str[37];
    // 将随机标识格式化成可供会话引用的字符串。
    new_uuid.generate_random();
    new_uuid.print(uuid_str);
    info.id = uuid_str;
  }

  //arn
  // 账户角色优先采用账户号，无账户时回退到租户。
  std::string_view account = !info.account_id.empty() ? info.account_id : info.tenant;
  // 路径自带分隔符，直接衔接角色类型和短名。
  info.arn = string_cat_reserve(role_arn_prefix, account, ":role", info.path, info.name);

  // 已从主站响应取得创建日期时保留原值。
  if (info.creation_date.empty()) {
    // Creation time
    // 读取实时时钟并转换成秒和微秒。
    real_clock::time_point t = real_clock::now();

    struct timeval tv;
    real_clock::to_timeval(t, tv);

    char buf[30];
    struct tm result;
    // 按 UTC 格式化到秒，再截取微秒的前三位作为毫秒。
    gmtime_r(&tv.tv_sec, &result);
    strftime(buf,30,"%Y-%m-%dT%H:%M:%S", &result);
    sprintf(buf + strlen(buf),".%03dZ",(int)tv.tv_usec/1000);
    info.creation_date.assign(buf, strlen(buf));
  }

  // 排他创建由驱动判定是否冲突，直接返回存储结果。
  constexpr bool exclusive = true;
  return store_info(dpp, exclusive, y);
}

// 在当前快照中以同名替换方式更新内联权限。
void RGWRole::set_perm_policy(const string& policy_name, const string& perm_policy)
{
  info.perm_policy_map[policy_name] = perm_policy;
}

// 生成与角色快照独立的策略名列表。
vector<string> RGWRole::get_role_policy_names()
{
  vector<string> policy_names;
  // 按映射顺序复制只读键，不移除原有策略。
  for (const auto& it : info.perm_policy_map)
  {
    policy_names.push_back(std::move(it.first));
  }

  return policy_names;
}

// 按名称查找内联策略，成功才写输出参数。
int RGWRole::get_role_policy(const DoutPrefixProvider* dpp, const string& policy_name, string& perm_policy)
{
  const auto it = info.perm_policy_map.find(policy_name);
  // 缺少该策略时由上层负责映射协议错误。
  if (it == info.perm_policy_map.end()) {
    ldpp_dout(dpp, 0) << "ERROR: Policy name: " << policy_name << " not found" << dendl;
    return -ENOENT;
  } else {
    perm_policy = it->second;
  }
  return 0;
}

// 仅修改当前快照，删除成功后仍需调用方存储。
int RGWRole::delete_policy(const DoutPrefixProvider* dpp, const string& policy_name)
{
  const auto& it = info.perm_policy_map.find(policy_name);
  // 未命中时返回未找到，其他条目保持不变。
  if (it == info.perm_policy_map.end()) {
    ldpp_dout(dpp, 0) << "ERROR: Policy name: " << policy_name << " not found" << dendl;
    return -ENOENT;
  } else {
    // 从内联策略表擦除精确匹配的条目。
    info.perm_policy_map.erase(it);
  }
  return 0;
}

// 替换扮演角色所需的信任策略，权限策略保持不变。
void RGWRole::update_trust_policy(string& trust_policy)
{
  this->info.trust_policy = trust_policy;
}

// 将请求标签合并到已有角色标签后再检查总量。
int RGWRole::set_tags(const DoutPrefixProvider* dpp, const multimap<string,string>& tags_map)
{
  // 逐对追加，同一键的多个值分别计数。
  for (auto& it : tags_map) {
    this->info.tags.emplace(it.first, it.second);
  }
  // 超过五十项时保留内存改动并报错，标签请求只在成功时写回。
  if (this->info.tags.size() > 50) {
    ldpp_dout(dpp, 0) << "No. of tags is greater than 50" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 通过可选值区分无标签与有标签的快照。
boost::optional<multimap<string,string>> RGWRole::get_tags()
{
  // 空集合返回无值，非空时复制整个映射。
  if(this->info.tags.empty()) {
    return boost::none;
  }
  return this->info.tags;
}

// 以标签键为删除单位更新角色快照。
void RGWRole::erase_tags(const vector<string>& tagKeys)
{
  // 多值映射按键删除会一次清除该键的所有值。
  for (auto& it : tagKeys) {
    this->info.tags.erase(it);
  }
}

// 只更新内存秒数，合法范围需另行验证。
void RGWRole::update_max_session_duration(const std::string& max_session_duration_str)
{
  // 空输入恢复一小时上限。
  if (max_session_duration_str.empty()) {
    info.max_session_duration = SESSION_DURATION_MIN;
  } else {
    // 非空输入按无符号整数转换，异常交给调用方。
    info.max_session_duration = std::stoull(max_session_duration_str);
  }
}

} // namespace rgw::sal
