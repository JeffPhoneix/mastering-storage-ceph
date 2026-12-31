// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_op.h"
#include "rgw_usage.h"
#include "rgw_rest_usage.h"
#include "rgw_sal.h"

#include "include/str_list.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将管理查询参数转换为用量记录的读取范围。
class RGWOp_Usage_Get : public RGWRESTOp {

public:
  // 筛选条件在执行阶段从请求中取得。
  RGWOp_Usage_Get() {}

  // 读取用量记录需要用量管理读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("usage", RGW_CAP_READ);
  }
  // 按桶或用户定位记录，并选择时间范围和类别。
  void execute(optional_yield y) override;

  // 在操作记录中标识用量查询。
  const char* name() const override { return "get_usage"; }
};

// 组装用量查询条件，指定桶时下游优先按桶读取。
void RGWOp_Usage_Get::execute(optional_yield y) {
  // 用类别名作为集合键，空集合表示不按类别过滤。
  map<std::string, bool> categories;

  string uid_str;
  string bucket_name;
  string tenant;
  // 时间边界以自纪元起的秒数传递。
  uint64_t start, end;
  bool show_entries;
  bool show_summary;

  // 用户标识和桶名可以同时出现，下游优先选择桶。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  // 此租户参数用于限定桶名，用户标识从独立参数解析。
  RESTArgs::get_string(s, "tenant", "", &tenant);
  // 获取用户句柄，未指定用户时也传入空标识。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(rgw_user(uid_str));
  // 未指定桶时保持空指针，使查询走用户路径。
  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 仅在给出桶名时解析实际桶实例。
  if (!bucket_name.empty()) {
    // 这里使用不挂起协程的加载方式，按租户和桶名查找。
    op_ret = driver->load_bucket(this, rgw_bucket(tenant, bucket_name),
                                 &bucket, null_yield);
    // 桶加载失败立即结束，避免扩大为用户范围查询。
    if (op_ret < 0) {
      return;
    }
  }

  // 缺少起点时从纪元开始，这里没有检查日期解析的返回码。
  RESTArgs::get_epoch(s, "start", 0, &start);
  // 缺少终点时使用无符号六十四位最大值。
  RESTArgs::get_epoch(s, "end", (uint64_t)-1, &end);
  // 明细与汇总开关独立，缺省均启用。
  RESTArgs::get_bool(s, "show-entries", true, &show_entries);
  RESTArgs::get_bool(s, "show-summary", true, &show_summary);

  string cat_str;
  // 读取可选的用量类别列表。
  RESTArgs::get_string(s, "categories", cat_str, &cat_str);

  // 未指定类别时保留空集合以匹配全部类别。
  if (!cat_str.empty()) {
    list<string> cat_list;
    list<string>::iterator iter;
    // 按通用字符串列表规则拆出各类别名。
    get_str_list(cat_str, cat_list);
    // 每个名称只占一个映射项，重复名称不会重复计入。
    for (iter = cat_list.begin(); iter != cat_list.end(); ++iter) {
      categories[*iter] = true;
    }
  }

  // 将筛选条件和响应输出器交给用量层，保留分页读取的执行结果。
  op_ret = RGWUsage::show(this, driver, user.get(), bucket.get(), start, end, show_entries, show_summary, &categories, flusher);
}

// 删除选定范围的用量记录，不影响被统计对象的内容。
class RGWOp_Usage_Delete : public RGWRESTOp {

public:
  // 删除范围由每次请求独立确定。
  RGWOp_Usage_Delete() {}

  // 清理记录需要用量管理写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("usage", RGW_CAP_WRITE);
  }
  // 执行前对未限定范围的删除检查额外确认。
  void execute(optional_yield y) override;

  // 在操作记录中区分清理与读取用量。
  const char* name() const override { return "trim_usage"; }
};

// 解析删除范围并拦截未确认的全量清理。
void RGWOp_Usage_Delete::execute(optional_yield y) {
  string uid_str;
  string bucket_name;
  string tenant;
  // 起止时间使用纪元秒，默认值同时参与全量判断。
  uint64_t start, end;

  // 分别读取用户、桶和桶所属租户。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", "", &tenant);
  // 用户句柄还用于判断请求是否限定了用户范围。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(rgw_user(uid_str));
  // 空桶指针让下游选择用户路径。
  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 指定桶名时必须先成功定位该桶。
  if (!bucket_name.empty()) {
    // 按租户加载目标桶，后续清理优先使用这个桶句柄。
    op_ret = driver->load_bucket(this, rgw_bucket(tenant, bucket_name),
                                 &bucket, null_yield);
    // 查桶失败不能退回更宽的用户清理路径。
    if (op_ret < 0) {
      return;
    }
  }

  // 缺省起点为零，日期解析错误未在此检查。
  RESTArgs::get_epoch(s, "start", 0, &start);
  // 缺省终点为最大值，显式传入相同边界也会参与全量判断。
  RESTArgs::get_epoch(s, "end", (uint64_t)-1, &end);

  // 用户和桶均为空且覆盖默认时间范围时，必须另行确认全量删除。
  if (rgw::sal::User::empty(user.get()) &&
      bucket_name.empty() &&
      !start &&
      end == (uint64_t)-1) {
    bool remove_all;
    // 确认开关缺省为假，单独指定租户不能解除全量保护。
    RESTArgs::get_bool(s, "remove-all", false, &remove_all);
    // 未确认时返回参数错误，尚未调用存储层清理。
    if (!remove_all) {
      op_ret = -EINVAL;
      return;
    }
  }

  // 桶句柄优先于用户句柄，将实际清理结果直接返回给请求框架。
  op_ret = RGWUsage::trim(this, driver, user.get(), bucket.get(), start, end, y);
}

// 将 GET 路由到用量读取操作。
RGWOp *RGWHandler_Usage::op_get()
{
  return new RGWOp_Usage_Get;
}

// 将 DELETE 路由到含全量确认检查的清理操作。
RGWOp *RGWHandler_Usage::op_delete()
{
  return new RGWOp_Usage_Delete;
}


