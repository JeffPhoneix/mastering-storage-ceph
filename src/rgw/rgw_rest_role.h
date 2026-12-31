// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/optional.hpp>
#include "common/async/yield_context.h"

#include "rgw_arn.h"
#include "rgw_role.h"
#include "rgw_rest.h"

// 角色操作共用资源鉴权和管理能力回退，派生类负责准备资源。
class RGWRestRole : public RGWRESTOp {
  // 构造时固定的 IAM 动作，决定策略需要允许哪一种操作。
  const uint64_t action;
  // 用户权限检查未通过时，用此读写位检查 roles 能力。
  const uint32_t perm;
 protected:
  // 非空时选择账户角色，空值保留传统租户查找路径。
  rgw_account_id account_id;
  // 初始化阶段按实际路径生成的授权目标，列表操作使用集合资源。
  rgw::ARN resource; // must be initialized before verify_permission()
  // 从当前用户能力表检查派生类指定的权限位。
  int check_caps(const RGWUserCaps& caps) override;

  // 将具体动作与后备能力要求绑定到同一个操作对象。
  RGWRestRole(uint64_t action, uint32_t perm) : action(action), perm(perm) {}
 public:
  // 先检查用户对资源的权限，再尝试角色管理能力。
  int verify_permission(optional_yield y) override;
};

// 创建角色时还没有可读取的对象，按请求路径构造鉴权目标。
class RGWCreateRole : public RGWRestRole {
  // 保存原始表单，供非主区请求主区分配角色标识。
  bufferlist bl_post_body;
  // 新角色在所属账户或租户中的名称。
  std::string role_name;
  // 参与 ARN 构造的路径，未指定时使用根目录。
  std::string role_path;
  // 定义哪些主体可以扮演角色的必填文档。
  std::string trust_policy;
  // 创建时写入的描述，按字节检查长度。
  std::string description;
  // 会话时长上限的秒数字符串，交由角色层转换。
  std::string max_session_duration;
  // 初始标签按键值对计数，可保留同名条目。
  std::multimap<std::string, std::string> tags;
public:
  // 留存创建表单并选择创建动作及写能力。
  explicit RGWCreateRole(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamCreateRole, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 校验文档、标签和账户限额，生成待创建资源。
  int init_processing(optional_yield y) override;
  // 在需要时复用主区返回的标识完成本地创建。
  void execute(optional_yield y) override;
  // 供框架标识角色创建请求。
  const char* name() const override { return "create_role"; }
  // 区分创建角色和更新已有角色。
  RGWOpType get_type() override { return RGW_OP_CREATE_ROLE; }
};

// 删除角色本身，主区要求先移除所有权限策略关联。
class RGWDeleteRole : public RGWRestRole {
  // 非主区转发删除时复用原始请求体。
  bufferlist bl_post_body;
  // 限定删除目标的角色名。
  std::string role_name;
  // 持有鉴权时加载的对象及删除所用版本。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 绑定删除动作并保存转发表单。
  explicit RGWDeleteRole(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamDeleteRole, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 加载目标，初始化时缺失即报告角色不存在。
  int init_processing(optional_yield y) override;
  // 主区检查策略依赖并处理删除中的版本竞争。
  void execute(optional_yield y) override;
  // 标识删除整条角色记录的请求。
  const char* name() const override { return "delete_role"; }
  // 向框架报告角色删除类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_ROLE; }
};

// 按名称查询单个角色的基本字段和信任文档。
class RGWGetRole : public RGWRestRole {
  // 查询名称在调用者的账户或租户中解析。
  std::string role_name;
  // 保留已用于鉴权的角色快照供响应读取。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 单查使用读取动作和管理读能力。
  RGWGetRole() : RGWRestRole(rgw::IAM::iamGetRole, RGW_CAP_READ) {}
  // 读回角色路径后生成查询权限的目标。
  int init_processing(optional_yield y) override;
  // 序列化角色快照及本次请求编号。
  void execute(optional_yield y) override;
  // 标识单个角色详情查询。
  const char* name() const override { return "get_role"; }
  // 区分角色详情与策略详情查询。
  RGWOpType get_type() override { return RGW_OP_GET_ROLE; }
};

// 替换角色的扮演信任文档，不修改内联权限策略。
class RGWModifyRoleTrustPolicy : public RGWRestRole {
  // 转发时保留客户端提交的策略原文。
  bufferlist bl_post_body;
  // 选择需要替换信任关系的角色。
  std::string role_name;
  // 来自 PolicyDocument 的新信任文档。
  std::string trust_policy;
  // 每次写冲突后在此对象中重载角色。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 选择信任策略修改动作并保存请求体。
  explicit RGWModifyRoleTrustPolicy(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamModifyRoleTrustPolicy, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 检查文档的 JSON 结构并定位角色。
  int init_processing(optional_yield y) override;
  // 在当前角色版本上替换信任策略并写回。
  void execute(optional_yield y) override;
  // 标识信任关系修改请求。
  const char* name() const override { return "modify_role_trust_policy"; }
  // 区分信任策略更新与权限策略写入。
  RGWOpType get_type() override { return RGW_OP_MODIFY_ROLE_TRUST_POLICY; }
};

// 按账户或传统租户分页读取角色列表。
class RGWListRoles : public RGWRestRole {
  // 交给后端过滤角色路径的前缀。
  std::string path_prefix;
  // 上一页返回的续查标记，首次查询可为空。
  std::string marker;
  // 每页默认请求一百项，显式上限为一千项。
  int max_items = 100;
public:
  // 集合查询使用列举动作与读能力。
  RGWListRoles() : RGWRestRole(rgw::IAM::iamListRoles, RGW_CAP_READ) {}
  // 解析分页条件并建立集合级资源。
  int init_processing(optional_yield y) override;
  // 选择对应的列表后端并返回下一页标记。
  void execute(optional_yield y) override;
  // 标识角色集合查询。
  const char* name() const override { return "list_roles"; }
  // 向框架报告角色分页列举类型。
  RGWOpType get_type() override { return RGW_OP_LIST_ROLES; }
};

// 在角色内部按名称新增或覆盖权限策略。
class RGWPutRolePolicy : public RGWRestRole {
  // 主区转发需要包含完整文档的原始表单。
  bufferlist bl_post_body;
  // 保存这条内联策略的角色名称。
  std::string role_name;
  // 在角色内部选择要写入的映射项。
  std::string policy_name;
  // 经过 IAM 解析检查的权限策略原文。
  std::string perm_policy;
  // 提供策略租户范围及后续写入版本。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 将内联策略写入动作与管理写能力绑定。
  explicit RGWPutRolePolicy(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamPutRolePolicy, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 加载所属角色后按其范围验证策略。
  int init_processing(optional_yield y) override;
  // 在冲突重读后重新设置同名策略。
  void execute(optional_yield y) override;
  // 标识内联策略新增或覆盖请求。
  const char* name() const override { return "put_role_policy"; }
  // 区别于附加托管策略的操作类型。
  RGWOpType get_type() override { return RGW_OP_PUT_ROLE_POLICY; }
};

// 查询某个角色内部保存的具名策略。
class RGWGetRolePolicy : public RGWRestRole {
  // 用来确定授权资源的角色名。
  std::string role_name;
  // 在已授权角色中查找的策略键。
  std::string policy_name;
  // 实现使用同名局部变量接收文档，此成员未参与回包。
  std::string perm_policy;
  // 查询策略的角色快照由操作对象持有。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 按内联策略读取动作选择读能力。
  RGWGetRolePolicy() : RGWRestRole(rgw::IAM::iamGetRolePolicy, RGW_CAP_READ) {}
  // 校验两个名称并加载所属角色。
  int init_processing(optional_yield y) override;
  // 返回文档或策略实体缺失错误。
  void execute(optional_yield y) override;
  // 标识单份内联策略查询。
  const char* name() const override { return "get_role_policy"; }
  // 区分获取策略正文与列举名称。
  RGWOpType get_type() override { return RGW_OP_GET_ROLE_POLICY; }
};

// 仅列出指定角色内联策略的名称。
class RGWListRolePolicies : public RGWRestRole {
  // 待枚举策略的所属角色。
  std::string role_name;
  // 存放生成名称列表所需的角色元数据。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 对角色资源检查策略列举动作或管理读能力。
  RGWListRolePolicies() : RGWRestRole(rgw::IAM::iamListRolePolicies, RGW_CAP_READ) {}
  // 定位角色并准备鉴权所需的路径。
  int init_processing(optional_yield y) override;
  // 从角色快照提取名称并逐项编码。
  void execute(optional_yield y) override;
  // 标识内联策略名称列表请求。
  const char* name() const override { return "list_role_policies"; }
  // 与托管策略关联列表使用不同类型。
  RGWOpType get_type() override { return RGW_OP_LIST_ROLE_POLICIES; }
};

// 从角色中移除一条内联策略，保留角色本身。
class RGWDeleteRolePolicy : public RGWRestRole {
  // 非主区转发时需保留删除表单。
  bufferlist bl_post_body;
  // 要更新的角色记录名称。
  std::string role_name;
  // 待删除的内联策略键。
  std::string policy_name;
  // 持有删除操作每次尝试所依据的角色版本。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 保存原请求并选择内联策略删除动作。
  explicit RGWDeleteRolePolicy(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamDeleteRolePolicy, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 校验目标名称并读取角色。
  int init_processing(optional_yield y) override;
  // 区分主区缺失与转发后本区已同步删除。
  void execute(optional_yield y) override;
  // 标识删除具名内联策略的请求。
  const char* name() const override { return "delete_role_policy"; }
  // 向框架报告策略删除类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_ROLE_POLICY; }
};

// 将请求中的标签追加到指定角色。
class RGWTagRole : public RGWRestRole {
  // 保存带编号标签参数的表单以供转发。
  bufferlist bl_post_body;
  // 标签变更所针对的角色名。
  std::string role_name;
  // 本次提交的键值对，合并后才检查总量。
  std::multimap<std::string, std::string> tags;
  // 持有已有标签和写入所依据的角色版本。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 绑定标签写入动作并保留请求体。
  explicit RGWTagRole(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamTagRole, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 配对标签键值并读取授权目标。
  int init_processing(optional_yield y) override;
  // 合并标签，未超限时写回角色。
  void execute(optional_yield y) override;
  // 标识追加角色标签的请求。
  const char* name() const override { return "tag_role"; }
  // 与移除标签使用不同的操作类型。
  RGWOpType get_type() override { return RGW_OP_TAG_ROLE; }
};

// 读取指定角色的全部标签。
class RGWListRoleTags : public RGWRestRole {
  // 选择要列举标签的角色。
  std::string role_name;
  // 执行时另取可选标签集合，此成员未用于输出。
  std::multimap<std::string, std::string> tags;
  // 角色快照提供标签列表的实际数据。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 绑定列标签动作和管理读能力。
  RGWListRoleTags() : RGWRestRole(rgw::IAM::iamListRoleTags, RGW_CAP_READ) {}
  // 在读取标签前定位角色资源。
  int init_processing(optional_yield y) override;
  // 有标签时逐项输出键值对。
  void execute(optional_yield y) override;
  // 标识角色标签列表请求。
  const char* name() const override { return "list_role_tags"; }
  // 向框架报告标签读取类型。
  RGWOpType get_type() override { return RGW_OP_LIST_ROLE_TAGS; }
};

// 按键移除角色上的标签。
class RGWUntagRole : public RGWRestRole {
  // 原表单供主区解析待删除的标签键。
  bufferlist bl_post_body;
  // 标签移除操作的目标角色。
  std::string role_name;
  // 从参数值中提取的键名列表，重试时再次使用。
  std::vector<std::string> untag;
  // 缓存待删除标签所在的角色记录。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 选择移除标签动作并保留转发内容。
  explicit RGWUntagRole(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamUntagRole, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 收集待删键并加载角色资源。
  int init_processing(optional_yield y) override;
  // 按键移除同名条目并更新角色。
  void execute(optional_yield y) override;
  // 标识角色标签移除请求。
  const char* name() const override { return "untag_role"; }
  // 向框架报告按键删除标签的类型。
  RGWOpType get_type() override { return RGW_OP_UNTAG_ROLE; }
};

// 修改角色描述与会话时长上限。
class RGWUpdateRole : public RGWRestRole {
  // 保存属性更新表单用于主区转发。
  bufferlist bl_post_body;
  // 在调用者范围内定位待更新角色。
  std::string role_name;
  // 未设置时保留旧描述，显式空字符串用于清空。
  boost::optional<std::string> description;
  // 秒数字符串为空时，角色层会重置为最小上限。
  std::string max_session_duration;
  // 持有属性修改和版本重试所需的角色。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 将更新动作与角色管理写能力绑定。
  explicit RGWUpdateRole(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamUpdateRole, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 校验描述长度后加载现有属性。
  int init_processing(optional_yield y) override;
  // 应用变更并在写入前校验会话上限。
  void execute(optional_yield y) override;
  // 标识角色属性更新请求。
  const char* name() const override { return "update_role"; }
  // 区分属性更新与信任文档替换。
  RGWOpType get_type() override { return RGW_OP_UPDATE_ROLE; }
};

// 供 IAM 动作表创建保留表单的托管策略附加操作。
RGWOp* make_iam_attach_role_policy_op(const ceph::bufferlist& post_body);
// 为解除托管策略关联构造独立请求对象。
RGWOp* make_iam_detach_role_policy_op(const ceph::bufferlist& post_body);
// 列举关联只使用角色快照，保留统一工厂签名但忽略请求体。
RGWOp* make_iam_list_attached_role_policies_op(const ceph::bufferlist& unused);
