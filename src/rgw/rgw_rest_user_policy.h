// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_arn.h"
#include "rgw_rest.h"
#include "rgw_user_types.h"
#include "rgw_sal_fwd.h"

// 用户策略操作共用目标用户解析、资源授权和响应收尾。
class RGWRestUserPolicy : public RGWRESTOp {
protected:
  // 派生类同时指定 IAM 动作和管理能力所需的读写位。
  RGWRestUserPolicy(uint64_t action, uint32_t perm);

  // 在目标用户 ARN 上求值的动作编号。
  uint64_t action;
  // 检查请求者的 user-policy 能力时使用的权限掩码。
  uint32_t perm;
  // 从请求所有者取得的账户标识，空值走租户路径。
  rgw_account_id account_id;
  // 本操作持有被修改的用户，调用者仍由请求状态持有。
  std::unique_ptr<rgw::sal::User> user;
  // 初始化时按目标用户实际归属构造授权资源。
  rgw::ARN user_arn;
  // 内联策略表中区分文档的名字。
  std::string policy_name;
  // 请求传入的用户名，非账户路径将校验后的名称解释为用户标识。
  std::string user_name;
  // 写入前待解析的策略原文。
  std::string policy;

  // 派生类校验操作参数后复用用户名校验。
  virtual int get_params();
  // 这里仅声明输入检查，初始化实际调用虚方法 get_params。
  bool validate_input();

public:
  // 鉴权前装载目标用户及其属性。
  int init_processing(optional_yield y) override;
  // 按构造时选定的权限位检查管理能力。
  int check_caps(const RGWUserCaps& caps) override;
  // 结合调用者身份和目标资源决定是否放行。
  int verify_permission(optional_yield y) override;
  // 将执行结果映射到请求状态并结束响应头。
  void send_response() override;
};

// 以策略名为键新增或覆盖用户内联策略。
class RGWPutUserPolicy : public RGWRestUserPolicy {
  // 保留原始表单供元数据主站重新处理。
  bufferlist post_body;
  // 要求策略名和非空文档同时存在。
  int get_params() override;
  // 转发失败时禁止继续本地写入。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
public:
  // 从 IAM 分派器接收请求体并指定写权限。
  RGWPutUserPolicy(const ceph::bufferlist& post_body);
  // 解析策略并在版本冲突后重新合并用户属性。
  void execute(optional_yield y) override;
  // 提供操作的文本名称。
  const char* name() const override { return "put_user_policy"; }
  // 供请求状态记录内联策略写入类型。
  RGWOpType get_type() override { return RGW_OP_PUT_USER_POLICY; }
};

// 从目标用户属性中读取一份具名文档。
class RGWGetUserPolicy : public RGWRestUserPolicy {
  // 先校验策略名再定位用户。
  int get_params() override;
public:
  // 绑定读取单份策略的动作和读能力。
  RGWGetUserPolicy();
  // 找不到指定名称时返回实体不存在。
  void execute(optional_yield y) override;
  // 标识单份策略查询。
  const char* name() const override { return "get_user_policy"; }
  // 将单份查询与枚举动作区分开。
  RGWOpType get_type() override { return RGW_OP_GET_USER_POLICY; }
};

// 按名称顺序分页列出内联策略。
class RGWListUserPolicies : public RGWRestUserPolicy {
  // 下一页包含此名称或其后的第一个名称。
  std::string marker;
  // 未指定页长时最多输出一百项，遍历时递减。
  int max_items = 100;
  // 读取分页边界并校验用户名。
  int get_params() override;
public:
  // 枚举使用独立的 IAM 动作和读能力。
  RGWListUserPolicies();
  // 输出名称和首个未返回项的标记。
  void execute(optional_yield y) override;
  // 提供内联策略列表的操作名。
  const char* name() const override { return "list_user_policies"; }
  // 供分派框架识别列表请求。
  RGWOpType get_type() override { return RGW_OP_LIST_USER_POLICIES; }
};

// 按名称从用户内联策略表移除一项。
class RGWDeleteUserPolicy : public RGWRestUserPolicy {
  // 删除转发也需保留原始请求体。
  bufferlist post_body;
  // 删除仅需目标用户和策略名。
  int get_params() override;
  // 让主站先判定删除结果。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
public:
  // 绑定删除动作及写能力并保存表单。
  RGWDeleteUserPolicy(const ceph::bufferlist& post_body);
  // 按站点角色区分目标缺失时的返回值。
  void execute(optional_yield y) override;
  // 标识内联策略删除请求。
  const char* name() const override { return "delete_user_policy"; }
  // 在请求状态中记录删除操作类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_USER_POLICY; }
};

// 为 IAM 动作表创建持有请求体的托管策略绑定操作。
RGWOp* make_iam_attach_user_policy_op(const ceph::bufferlist& post_body);
// 创建解除用户与托管策略关联的操作。
RGWOp* make_iam_detach_user_policy_op(const ceph::bufferlist& post_body);
// 列表只读取解析后的参数，保留统一工厂签名。
RGWOp* make_iam_list_attached_user_policies_op(const ceph::bufferlist& unused);
