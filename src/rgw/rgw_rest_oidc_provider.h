// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_arn.h"
#include "rgw_rest.h"
#include "rgw_oidc_provider.h"

// 各操作共享策略检查、能力检查和最终回包，具体结果由执行阶段填入格式器。
class RGWRestOIDCProvider : public RGWRESTOp {
  // 策略求值使用派生类指定的 IAM 动作编号。
  const uint64_t action;
  // 能力检查使用读写位掩码，和策略动作分开保存。
  const uint32_t perm;
protected:
  // 单项操作在初始化时构造目标 ARN，列表操作保留默认值。
  rgw::ARN resource; // must be initialized before verify_permission()

  // 仅核对当前用户在提供者类别下的能力位。
  int check_caps(const RGWUserCaps& caps) override;

  // 构造时固定两条授权路径各自需要的权限。
  RGWRestOIDCProvider(uint64_t action, uint32_t perm)
    : action(action), perm(perm) {}
public:
  // 策略未放行时继续尝试用户能力检查。
  int verify_permission(optional_yield y) override;
  // 将执行结果写入请求状态并结束响应头。
  void send_response() override;
};

// 注册一个由账户或租户及网址标识的身份提供者。
class RGWCreateOIDCProvider : public RGWRestOIDCProvider {
  // 非主区需要把创建表单原样交给主区。
  bufferlist bl_post_body;
  // 汇集请求参数和本地生成的 ARN、创建时间，供存储和回包共用。
  RGWOIDCProviderInfo info;
 public:
  // 绑定创建动作及写能力并持有请求体副本。
  explicit
  RGWCreateOIDCProvider(const bufferlist& bl_post_body)
    : RGWRestOIDCProvider(rgw::IAM::iamCreateOIDCProvider, RGW_CAP_WRITE),
      bl_post_body(bl_post_body)
  {
  }

  // 校验网址和列表成员，提前生成鉴权资源。
  int init_processing(optional_yield y) override;
  // 主区转发通过后在本地排他创建。
  void execute(optional_yield y) override;
  // 提供创建操作的内部名称。
  const char* name() const override { return "create_oidc_provider"; }
  // 让请求状态记录创建提供者的操作类型。
  RGWOpType get_type() override { return RGW_OP_CREATE_OIDC_PROVIDER; }
};

// 按请求指定的提供者 ARN 删除本地记录。
class RGWDeleteOIDCProvider : public RGWRestOIDCProvider {
  // 保留供主区执行删除的原始参数。
  bufferlist bl_post_body;
  // 从通过归属校验的 ARN 中截取存储查询所用的网址。
  std::string url;
 public:
  // 删除要求写能力，转发前不能丢弃请求体。
  explicit
  RGWDeleteOIDCProvider(const bufferlist& bl_post_body)
    : RGWRestOIDCProvider(rgw::IAM::iamDeleteOIDCProvider, RGW_CAP_WRITE),
      bl_post_body(bl_post_body)
  {
  }

  // 检查删除目标是否属于当前账户或租户。
  int init_processing(optional_yield y) override;
  // 非主区须先取得转发结果再删除本地记录。
  void execute(optional_yield y) override;
  // 标识删除提供者的请求名称。
  const char* name() const override { return "delete_oidc_provider"; }
  // 将提供者删除与客户端标识移除区分开。
  RGWOpType get_type() override { return RGW_OP_DELETE_OIDC_PROVIDER; }
};

// 读取单个提供者的完整公开配置。
class RGWGetOIDCProvider : public RGWRestOIDCProvider {
  // 与资源的账户字段共同定位提供者。
  std::string url;

public:
  // 查询只要求读能力，无需缓存表单。
  RGWGetOIDCProvider()
    : RGWRestOIDCProvider(rgw::IAM::iamGetOIDCProvider, RGW_CAP_READ)
  {
  }

  // 从指定 ARN 同时取得授权资源和读取键。
  int init_processing(optional_yield y) override;
  // 从本地驱动读取配置并编码查询结果。
  void execute(optional_yield y) override;
  // 供框架识别单项查询名称。
  const char* name() const override { return "get_oidc_provider"; }
  // 标记读取单个提供者的操作。
  RGWOpType get_type() override { return RGW_OP_GET_OIDC_PROVIDER; }
};

// 列举当前身份所属范围内的提供者 ARN。
class RGWListOIDCProviders : public RGWRestOIDCProvider {
public:
  // 绑定列表动作和读能力，不解析单项 ARN。
  RGWListOIDCProviders()
    : RGWRestOIDCProvider(rgw::IAM::iamListOIDCProviders, RGW_CAP_READ) {}

  // 在执行阶段根据认证身份限定枚举范围。
  void execute(optional_yield y) override;
  // 提供批量查询的内部名称。
  const char* name() const override { return "list_oidc_providers"; }
  // 为请求状态标记提供者列表类型。
  RGWOpType get_type() override { return RGW_OP_LIST_OIDC_PROVIDERS; }
};

// 给已有提供者追加一个客户端标识。
class RGWAddClientIdToOIDCProvider : public RGWRestOIDCProvider {
  // 在读取本地记录后用原表单转发追加请求。
  bufferlist bl_post_body;
  // 保存去掉资源类型前缀的提供者网址。
  std::string url;
  // 用请求值精确匹配已有成员，避免重复追加。
  std::string client_id;

public:
  // 追加成员使用独立策略动作和提供者写能力。
  explicit
  RGWAddClientIdToOIDCProvider(const bufferlist& bl_post_body)
    : RGWRestOIDCProvider(
          rgw::IAM::iamAddClientIdToOIDCProvider, RGW_CAP_WRITE),
      bl_post_body(bl_post_body)
  {
  }

  // 解析目标并拒绝空值或过长的客户端标识。
  int init_processing(optional_yield y) override;
  // 已有相同标识时可直接返回成功。
  void execute(optional_yield y) override;
  // 标识增加客户端的内部操作名。
  const char* name() const override { return "add_client_id_to_oidc_provider"; }
  // 区分追加成员与创建提供者的操作类型。
  RGWOpType get_type() override { return RGW_OP_ADD_CLIENTID_TO_OIDC_PROVIDER; }
};

// 从提供者配置中移除一个匹配的客户端标识。
class RGWRemoveClientIdFromOIDCProvider : public RGWRestOIDCProvider {
  // 保存主区执行移除所需的表单内容。
  bufferlist bl_post_body;
  // 读取待修改记录时使用已校验资源的网址部分。
  std::string url;
  // 指定线性查找时要移除的成员值。
  std::string client_id;

public:
  // 移除权限单独求值，能力检查使用写位。
  explicit
  RGWRemoveClientIdFromOIDCProvider(const bufferlist& bl_post_body)
    : RGWRestOIDCProvider(
          rgw::IAM::iamRemoveClientIdFromOIDCProvider, RGW_CAP_WRITE),
      bl_post_body(bl_post_body)
  {
  }

  // 先验证提供者归属，再验证待移除的标识。
  int init_processing(optional_yield y) override;
  // 找到成员才回写，未找到时保留此前结果。
  void execute(optional_yield y) override;
  // 给移除客户端操作提供可读名称。
  const char* name() const override { return "remove_client_id_from_oidc_provider"; }
  // 在请求上下文中标记成员移除操作。
  RGWOpType get_type() override { return RGW_OP_REMOVE_CLIENTID_FROM_OIDC_PROVIDER; }
};

// 用请求提交的整组证书指纹替换原列表。
class RGWUpdateOIDCProviderThumbprint : public RGWRestOIDCProvider {
  // 向主区转发时仍使用替换前保存的请求体。
  bufferlist bl_post_body;
  // 由目标 ARN 得到要更新的记录键。
  std::string url;
  // 暂存校验过的新列表，执行时整体移入提供者信息。
  std::vector<std::string> thumbprints;

public:
  // 选择指纹更新动作和提供者写能力。
  explicit
  RGWUpdateOIDCProviderThumbprint(const bufferlist& bl_post_body)
    : RGWRestOIDCProvider(
          rgw::IAM::iamUpdateOIDCProviderThumbprint, RGW_CAP_WRITE),
      bl_post_body(bl_post_body)
  {
  }

  // 要求请求中至少出现一个指纹成员。
  int init_processing(optional_yield y) override;
  // 保留其他提供者字段并回写新的指纹列表。
  void execute(optional_yield y) override;
  // 标识实际执行的指纹更新动作。
  const char* name() const override { return "update_oidc_provider_thumbprint"; }
  // 将指纹更新类型写入请求的操作分类。
  RGWOpType get_type() override { return RGW_OP_UPDATE_OIDC_PROVIDER_THUMBPRINT; }
};
