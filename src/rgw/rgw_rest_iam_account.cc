// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_account.h"
#include "rgw_process_env.h"
#include "rgw_rest_iam_account.h"

// 只允许对认证身份所属的账户检查摘要读取权限。
int RGWGetAccountSummary::verify_permission(optional_yield y)
{
  std::string account_id;
  // 从已认证身份确定目标账户，不接受参数指定其他账户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 身份未关联账户时报告方法不适用，区别于策略拒绝。
    return -ERR_METHOD_NOT_ALLOWED;
  }
  // 使用账户根资源名作为策略匹配目标。
  const auto arn = rgw::account::root_arn(account_id);
  // 检查读取账户摘要这一具体动作，允许时才返回成功。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamGetAccountSummary)) {
    return 0;
  }
  // 访问拒绝交给外层权限流程判断是否适用管理员例外。
  return -EACCES;
}

// 按 IAM 映射格式输出一项计数或配额。
void RGWGetAccountSummary::add_entry(const std::string& type, int64_t value)
{
  // 每个条目独立包含键和值，使用有符号数保留负配额。
  s->formatter->open_object_section("entry");
  s->formatter->dump_string("key", type);
  s->formatter->dump_int("value", value);
  s->formatter->close_section();
}

// 在权限检查确认账户存在后收集摘要，最后统一组织响应。
void RGWGetAccountSummary::execute(optional_yield y)
{
  // 驱动按请求用户信息中的账户编号计数。
  const auto& info = s->user->get_info();
  // 限额取自认证身份关联的账户快照。
  const auto& account = s->auth.identity->get_account();
  // 跳过任一计数时对应输出保留初始零值。
  uint32_t users_count = 0;
  uint32_t groups_count = 0;

  // 用户上限为零仍执行统计，只有负值才跳过。
  if (account->max_users >= 0) { 
    // 等待驱动填充账户下的用户数，并把状态留给完成阶段。
    op_ret = driver->count_account_users(this, y, info.account_id, users_count);
    // 计数失败立即结束，尚未输出任何成功响应字段。
    // 外层仍会调用完成钩子，由通用响应函数依据操作返回码输出错误。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to count users for iam account "
          << info.account_id << ": " << op_ret << dendl;
      return;
    }
  }

  // 组计数独立受组上限控制，不随用户计数一同跳过。
  if (account->max_groups >= 0) {
    // 以同一账户编号查询组数。
    op_ret = driver->count_account_groups(this, y, info.account_id, groups_count);
    // 组查询失败时不发送先前已取得的用户数。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to count groups for iam account "
          << info.account_id << ": " << op_ret << dendl;
      return;
    }
  }

  // 所需查询均未报错后再开始构造成功正文。
  s->formatter->open_object_section("GetAccountSummaryResponse");
  s->formatter->open_object_section("GetAccountSummaryResult");
  s->formatter->open_object_section("SummaryMap");
  // 两项计数始终输出，跳过统计时零值不能证明账户为空。
  add_entry("Users", users_count);
  add_entry("Groups", groups_count);
  // 限额直接取自账户配置，与本次查询得到的用量分开。
  add_entry("UsersQuota", account->max_users);
  add_entry("GroupsQuota", account->max_groups);
  // 访问密钥上限按单个用户计，不是全账户密钥总数。
  add_entry("AccessKeysPerUserQuota", account->max_access_keys);
  s->formatter->close_section();
  s->formatter->close_section();
  // 在结果对象之外附带请求元数据，便于与网关日志关联。
  s->formatter->open_object_section("ResponseMetadata");
  // 使用当前请求的事务编号作为响应请求标识。
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}

