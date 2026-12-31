// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>

#include "include/encoding.h"
#include "common/async/yield_context.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/ceph_time.h"
#include "rgw_common.h"
#include "rgw_iam_managed_policy.h"

// 保存角色身份、信任关系、权限与存储层版本信息。
struct RGWRoleInfo // TODO: move to rgw_common.h
{
  // 创建后供临时会话引用的角色标识。
  std::string id;
  // 去掉租户前缀的角色短名。
  std::string name;
  // 参与拼接角色资源名的路径，创建时缺省为根路径。
  std::string path;
  // 以账户号或租户为归属的 IAM 资源名。
  std::string arn;
  // 创建时生成的带毫秒 UTC 时间字符串。
  std::string creation_date;
  // STS 判断谁可扮演角色时使用的信任文档。
  std::string trust_policy;
  // map from PolicyName to an inline policy document from PutRolePolicy
  // 按策略名保存角色自身的内联权限文档。
  std::map<std::string, std::string> perm_policy_map;
  // set of managed policy arns from AttachRolePolicy
  // 托管权限只保存引用集合。
  rgw::IAM::ManagedPolicies managed_policies;
  // 兼容名称前带租户的角色及无账户归属的资源名。
  std::string tenant;
  // 随第四版角色记录保存的描述。
  std::string description;
  // 角色允许的会话秒数上限，空记录初值为零。
  uint64_t max_session_duration = 0;
  // 多值映射允许同键标签并存，RADOS 后端将其另存为 tagging 属性。
  std::multimap<std::string,std::string> tags;
  // 跟踪读写版本供后端检测并发更新。
  RGWObjVersionTracker objv_tracker;
  // 存储层修改时间，独立于对外的创建日期。
  ceph::real_time mtime;
  // 非空时优先用作角色 ARN 的账户段。
  rgw_account_id account_id;

  // 允许先构造空记录再由后端填充。
  RGWRoleInfo() = default;

  // 字符串和集合随记录释放。
  ~RGWRoleInfo() = default;

  // 主记录按版本追加字段，标签、对象版本和修改时间不在这段编码中。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 1, bl);
    // 固定前缀保存身份信息和两类原始文档。
    encode(id, bl);
    encode(name, bl);
    encode(path, bl);
    encode(arn, bl);
    encode(creation_date, bl);
    encode(trust_policy, bl);
    encode(perm_policy_map, bl);
    // 后续版本依次附加归属、时长及账户相关字段。
    encode(tenant, bl);
    encode(max_session_duration, bl);
    encode(account_id, bl);
    encode(description, bl);
    encode(managed_policies, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入版本读取可用字段，旧记录中缺少的成员不在此补值。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(id, bl);
    decode(name, bl);
    decode(path, bl);
    decode(arn, bl);
    decode(creation_date, bl);
    decode(trust_policy, bl);
    decode(perm_policy_map, bl);
    // 第二版起单独保存租户。
    if (struct_v >= 2) {
      decode(tenant, bl);
    }
    // 第三版起可恢复会话时长上限。
    if (struct_v >= 3) {
      decode(max_session_duration, bl);
    }
    // 第四版将账户号、描述与托管策略合并到记录尾部。
    if (struct_v >= 4) {
      decode(account_id, bl);
      decode(description, bl);
      decode(managed_policies, bl);
    }
    DECODE_FINISH(bl);
  }

  // 将角色及非空策略和标签集合写入格式化结果。
  void dump(Formatter *f) const;
  // 读取角色字段并拆分名字中的租户前缀。
  void decode_json(JSONObj *obj);
};
// 允许通过通用编码接口读写角色记录。
WRITE_CLASS_ENCODER(RGWRoleInfo)

namespace rgw::sal {

// 将角色的内存操作与具体存储驱动的加载和提交分开。
class RGWRole
{
public:
  // 创建资源名时使用 IAM 服务前缀。
  static const std::string role_arn_prefix;
  // 短名按字符串字节数限制为六十四。
  static constexpr int MAX_ROLE_NAME_LEN = 64;
  // 路径上限包含首尾斜杠。
  static constexpr int MAX_PATH_NAME_LEN = 512;
  // 角色可配置的最短上限也是缺省值，单位为秒。
  static constexpr uint64_t SESSION_DURATION_MIN = 3600; // in seconds
  // 角色会话上限最多十二小时。
  static constexpr uint64_t SESSION_DURATION_MAX = 43200; // in seconds
protected:
  // 当前句柄持有可修改的角色快照。
  RGWRoleInfo info;
public:
  // 检查角色上限是否落在含端点的秒数区间。
  bool validate_max_session_duration(const DoutPrefixProvider* dpp);
  // 创建前校验短名、路径和会话上限。
  bool validate_input(const DoutPrefixProvider* dpp);
  // 名称包含美元符号时用前缀覆盖租户。
  void extract_name_tenant(const std::string& str);

  // 从请求参数构造角色，尚未提交到存储。
  RGWRole(std::string name,
              std::string tenant,
              rgw_account_id account_id,
              std::string path="",
              std::string trust_policy="",
              std::string description="",
              std::string max_session_duration_str="",
              std::multimap<std::string,std::string> tags={});

  // 只设置标识，完整信息由按标识加载补齐。
  explicit RGWRole(std::string id);

  // 复制现有快照和版本状态。
  explicit RGWRole(const RGWRoleInfo& info) : info(info) {}

  // 允许驱动先构造空句柄。
  RGWRole() = default;

  // 支持通过基类指针释放驱动实现。
  virtual ~RGWRole() = default;

  // virtual interface
  // 由驱动按所属范围和名称加载角色。
  virtual int load_by_name(const DoutPrefixProvider *dpp, optional_yield y) = 0;
  // 按稳定标识恢复角色记录。
  virtual int load_by_id(const DoutPrefixProvider *dpp, optional_yield y) = 0;
  // 创建时指定排他写入，更新时由调用方传入非排他模式。
  virtual int store_info(const DoutPrefixProvider *dpp, bool exclusive, optional_yield y) = 0;
  // 由存储实现删除角色对象。
  virtual int delete_obj(const DoutPrefixProvider *dpp, optional_yield y) = 0;

  // 返回供会话令牌引用的角色标识。
  const std::string& get_id() const { return info.id; }
  // 取得不含路径的角色名。
  const std::string& get_name() const { return info.name; }
  // 取得角色所属租户。
  const std::string& get_tenant() const { return info.tenant; }
  // 账户外角色可返回空账户标识。
  const rgw_account_id& get_account_id() const { return info.account_id; }
  // 返回用于资源名的完整路径。
  const std::string& get_path() const { return info.path; }
  // 读取对外展示的原始创建时间。
  const std::string& get_create_date() const { return info.creation_date; }
  // 让 STS 读取决定扮演权限的信任策略。
  const std::string& get_assume_role_policy() const { return info.trust_policy;}
  // 提供校验请求时长所需的秒数上限。
  const uint64_t& get_max_session_duration() const { return info.max_session_duration; }
  // 允许更新路径调整跟踪的对象版本。
  RGWObjVersionTracker& get_objv_tracker() { return info.objv_tracker; }
  // 只读访问当前版本信息。
  const RGWObjVersionTracker& get_objv_tracker() const { return info.objv_tracker; }
  // 取得后端维护的修改时间。
  const real_time& get_mtime() const { return info.mtime; }
  // 直接修改快照后仍需另行提交。
  RGWRoleInfo& get_info() { return info; }

  // 允许沿用外部提供的角色标识。
  void set_id(const std::string& id) { this->info.id = id; }
  // 为后端写入设置修改时间。
  void set_mtime(const real_time& mtime) { this->info.mtime = mtime; }

  // 校验角色并以排他模式提交创建。
  int create(const DoutPrefixProvider *dpp, const std::string &role_id, optional_yield y);
  // 替换内存中的信任文档。
  void update_trust_policy(std::string& trust_policy);
  // 按名字新增或覆盖一份内联权限文档。
  void set_perm_policy(const std::string& policy_name, const std::string& perm_policy);
  // 返回按键排序的内联策略名副本。
  std::vector<std::string> get_role_policy_names();
  // 命中时填充输出文档，缺失时返回未找到。
  int get_role_policy(const DoutPrefixProvider* dpp, const std::string& policy_name, std::string& perm_policy);
  // 从快照移除指定内联策略。
  int delete_policy(const DoutPrefixProvider* dpp, const std::string& policy_name);
  // 追加后检查总数，失败不会撤销内存改动。
  int set_tags(const DoutPrefixProvider* dpp, const std::multimap<std::string,std::string>& tags_map);
  // 有标签时返回副本，空集合返回无值。
  boost::optional<std::multimap<std::string,std::string>> get_tags();
  // 按键移除所有同名标签。
  void erase_tags(const std::vector<std::string>& tagKeys);
  // 解析秒数，空字符串重置为默认上限。
  void update_max_session_duration(const std::string& max_session_duration_str);
};

} // namespace rgw::sal
