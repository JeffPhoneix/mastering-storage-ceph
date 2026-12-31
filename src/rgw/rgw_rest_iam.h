// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <concepts>

#include "rgw_auth.h"
#include "rgw_auth_filters.h"
#include "rgw_rest.h"
#include "rgw_role.h"
#include "rgw_sal.h"
#include "rgw_xml.h"


class DoutPrefixProvider;
namespace rgw { class SiteConfig; }
struct RGWUserInfo;
struct RGWGroupInfo;

// 校验内联策略名，失败时写入可供请求返回的原因。
bool validate_iam_policy_name(const std::string& name, std::string& err);
// 这里只检查策略资源名是否存在且长度合规。
bool validate_iam_policy_arn(const std::string& arn, std::string& err);
// 校验用户名的长度和允许字符。
bool validate_iam_user_name(const std::string& name, std::string& err);
// 角色名上限沿用存储抽象层的角色定义。
bool validate_iam_role_name(const std::string& name, std::string& err);
// 校验组名并区分缺失、超长与非法字符。
bool validate_iam_group_name(const std::string& name, std::string& err);
// 验证根路径或以斜杠包围的可打印路径。
bool validate_iam_path(const std::string& path, std::string& err);

// 按根用户、账户用户或租户用户的实际归属构造资源名。
std::string iam_user_arn(const RGWUserInfo& info);
// 由账户、组路径和组名生成策略检查使用的资源名。
std::string iam_group_arn(const RGWGroupInfo& info);

// 必要时向元数据主区转发原请求体，成功正文交给已初始化的解析器。
int forward_iam_request_to_master(const DoutPrefixProvider* dpp,
                                  const rgw::SiteConfig& site,
                                  const RGWUserInfo& user,
                                  bufferlist& indata, RGWXMLParser& parser,
                                  const req_info& req, rgw_err& err,
                                  optional_yield y);

/// Perform an atomic read-modify-write operation on the given user metadata.
/// Racing writes are detected here as ECANCELED errors, where we reload the
/// updated user metadata and retry the operation.
// 用户写入冲突后在同一用户对象上重放回调，回调须能重新应用变更。
template <std::invocable<> F>
int retry_raced_user_write(const DoutPrefixProvider* dpp, optional_yield y,
                           rgw::sal::User* u, const F& f)
{
  // 先基于调用者已经加载的用户版本尝试写入。
  int r = f();
  // 只有版本冲突才追加至多十轮重读，其他错误直接结束。
  for (int i = 0; i < 10 && r == -ECANCELED; ++i) {
    // 清空旧版本约束，以便加载并发写入后的状态。
    u->get_version_tracker().clear();
    // 在原对象上恢复用户信息和版本，供回调重新计算。
    r = u->load_user(dpp, y);
    // 读取失败时不在旧状态上再次写入。
    if (r >= 0) {
      r = f();
    }
  }
  // 仍有冲突才映射为并发修改，其余结果照原值交回。
  if (r == -ECANCELED) {
    // map ECANCELED to 409 ConcurrentModification
    return -ERR_CONCURRENT_MODIFICATION;
  }
  return r;
}

/// Perform an atomic read-modify-write operation on the given group metadata.
/// Racing writes are detected here as ECANCELED errors, where we reload the
/// updated group metadata and retry the operation.
// 组更新冲突时必须同时刷新组信息、属性和版本跟踪器。
template <std::invocable<> F>
int retry_raced_group_write(const DoutPrefixProvider* dpp, optional_yield y,
                            rgw::sal::Driver* driver, RGWGroupInfo& info,
                            rgw::sal::Attrs& attrs, RGWObjVersionTracker& objv,
                            const F& f)
{
  // 第一次尝试沿用调用者持有的组快照。
  int r = f();
  // 仅在上一轮报告版本冲突时继续，最多再执行十轮。
  for (int i = 0; i < 10 && r == -ECANCELED; ++i) {
    // 丢弃已被其他写者取代的版本条件。
    objv.clear();
    // 按组编号重读同一组，将新属性和版本一起交给回调。
    r = driver->load_group_by_id(dpp, y, info.id, info, attrs, objv);
    // 加载成功才重放变更，避免用过期属性覆盖新数据。
    if (r >= 0) {
      r = f();
    }
  }
  // 持续冲突转换为客户端可识别的并发修改错误。
  if (r == -ECANCELED) {
    // map ECANCELED to 409 ConcurrentModification
    return -ERR_CONCURRENT_MODIFICATION;
  }
  return r;
}

/// Perform an atomic read-modify-write operation on the given role metadata.
/// Racing writes are detected here as ECANCELED errors, where we reload the
/// updated group metadata and retry the operation.
// 角色元数据写入冲突时按角色编号重新加载再尝试。
template <std::invocable<> F>
int retry_raced_role_write(const DoutPrefixProvider* dpp, optional_yield y,
                           rgw::sal::RGWRole* role, const F& f)
{
  // 先针对当前角色版本执行调用者提供的修改。
  int r = f();
  // 首次尝试之外最多重读十次，成功或其他错误都会结束循环。
  for (int i = 0; i < 10 && r == -ECANCELED; ++i) {
    // 去掉旧角色版本，避免重读受失效条件约束。
    role->get_objv_tracker().clear();
    // 从驱动重新加载该角色，刷新回调所引用的对象。
    r = role->load_by_id(dpp, y);
    // 只有角色仍可加载时才再次应用变更。
    if (r >= 0) {
      r = f();
    }
  }
  // 重试后仍冲突才报告并发修改，其他错误按原值返回。
  if (r == -ECANCELED) {
    // map ECANCELED to 409 ConcurrentModification
    return -ERR_CONCURRENT_MODIFICATION;
  }
  return r;
}

// 处理已被识别为 IAM 的请求，在同一请求状态上完成认证与分派。
class RGWHandler_REST_IAM : public RGWHandler_REST {
  // 借用网关注册表选择 S3 认证策略。
  const rgw::auth::StrategyRegistry& auth_registry;
  // 保存入口已读出的表单正文，供写操作转发到主区。
  bufferlist bl_post_body;
  // 根据请求参数中的动作名创建具体操作。
  RGWOp *op_post() override;

public:

  // 供共享的无桶 POST 入口判断是否由 IAM 接管。
  static bool action_exists(const req_state* s);

  // 保留注册表引用并复制缓冲列表，入口局部变量离开后仍能取正文。
  RGWHandler_REST_IAM(const rgw::auth::StrategyRegistry& auth_registry,
		      bufferlist& bl_post_body)
    : RGWHandler_REST(),
      auth_registry(auth_registry),
      bl_post_body(bl_post_body) {}
  // 随处理器释放所持请求体，注册表仍由网关持有。
  ~RGWHandler_REST_IAM() override = default;

  // 设置协议标志并绑定驱动、请求状态和客户端连接。
  int init(rgw::sal::Driver* driver,
           req_state *s,
           rgw::io::BasicClient *cio) override;
  // 验证请求者身份，操作权限另由具体操作检查。
  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 认证后无需补做桶或对象初始化。
  int postauth_init(optional_yield y) override { return 0; }
};

// 提供直接创建 IAM 处理器的管理器接口。
class RGWRESTMgr_IAM : public RGWRESTMgr {
public:
  // 构造时无需登记各动作的子路径。
  RGWRESTMgr_IAM() = default;
  // 管理器不持有单次请求的正文。
  ~RGWRESTMgr_IAM() override = default;

  // 当前管理器自行接收路径，具体动作由表单参数决定。
  RGWRESTMgr *get_resource_mgr(req_state* const s,
                               const std::string& uri,
                               std::string* const out_uri) override {
    return this;
  }

  // 此入口使用空请求体创建处理器，与 S3 共享入口传入正文的方式不同。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry&,
                               const std::string&) override;
};
