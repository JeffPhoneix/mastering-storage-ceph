// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_ratelimit.h"

#include "rgw_sal.h"
#include "rgw_sal_config.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_zone.h"

// 查询保存的限额配置，不读取运行中令牌桶的余额。
class RGWOp_Ratelimit_Info : public RGWRESTOp {
// 由 REST 公共权限流程传入当前用户的管理能力。
int check_caps(const RGWUserCaps& caps) override {
  // 查询任一作用域都检查 ratelimit 读能力。
  return caps.check_cap("ratelimit", RGW_CAP_READ);
}
  
  // 根据请求范围从资源属性或周期配置取值。
  void execute(optional_yield y) override;

  // 记录查询操作时使用此名称。
  const char* name() const override { return "get_ratelimit_info"; }
};
// 解析查询目标，并在读取成功后直接启动响应。
void RGWOp_Ratelimit_Info::execute(optional_yield y)
{
  ldpp_dout(this, 20) << "" << dendl;
  std::string uid_str;
  std::string ratelimit_scope;
  std::string bucket_name;
  std::string tenant_name;
  // 省略全局开关时只匹配具体资源。
  bool global = false;
  // 用户标识来自查询参数，可以与发起请求的管理员不同。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  // 作用域决定该用用户标识还是桶名定位属性。
  RESTArgs::get_string(s, "ratelimit-scope", ratelimit_scope, &ratelimit_scope);
  // 桶名与租户共同组成驱动查找键。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", tenant_name, &tenant_name);
  // RESTArgs::get_bool default value to true even if global is empty
  bool exists;
  // 单独保留参数是否出现，才能区分省略与显式空值。
  std::string sval = s->info.args.get("global", &exists);
  // 只有显式传入的开关需要严格校验。
  if (exists) {
    // 忽略大小写，但拒绝空串和数字等其他写法。
    if (!boost::iequals(sval,"true") && !boost::iequals(sval,"false")) {
      // 尚未启动输出，完成阶段可以据此发送参数错误。
      op_ret = -EINVAL;
      ldpp_dout(this, 20) << "global is not equal to true or false" << dendl;
      return;
    }
  }
  // 缺省值为假，显式为真时越过两条局部查询路径。
  RESTArgs::get_bool(s, "global", false, &global);

  // 局部桶查询要求桶名非空，租户可为空。
  if (ratelimit_scope == "bucket" && !bucket_name.empty() && !global) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 先加载目标桶及其属性，不能把桶不存在当作未配置限额。
    int r = driver->load_bucket(s, rgw_bucket(tenant_name, bucket_name),
                                &bucket, y);
    // 加载失败时把驱动错误留给统一回包流程。
    if (r != 0) {
      op_ret = r;
      ldpp_dout(this, 0) << "Error on getting bucket info" << dendl;
      return;
    }
    // 属性缺失时保留默认的禁用状态和零限额。
    RGWRateLimitInfo ratelimit_info;
    // 只查桶上的限流属性，不在此叠加全局默认值。
    auto iter = bucket->get_attrs().find(RGW_ATTR_RATELIMIT);
    // 有独立配置才按持久化格式解码。
    if (iter != bucket->get_attrs().end()) {
      try {
        bufferlist& bl = iter->second;
        // 从属性首字节开始读取带版本的限流结构。
        auto biter = bl.cbegin();
        decode(ratelimit_info, biter);
      // 损坏的属性按存储错误返回，避免用默认值掩盖异常。
      } catch (buffer::error& err) {
        ldpp_dout(this, 0) << "Error on decoding ratelimit info from bucket" << dendl;
        op_ret = -EIO;
        return;
      }
    }
    // 到这里已排除读取和解码错误，可以发成功头。
    flusher.start(0);
    s->formatter->open_object_section("bucket_ratelimit");
    // 输出桶自身的配置快照。
    encode_json("bucket_ratelimit", ratelimit_info, s->formatter);
    s->formatter->close_section();
    // 刷出正文后立即结束，避免继续落入参数错误分支。
    flusher.flush();
    return;
  }
  // 局部用户查询必须显式指定目标用户。
  if (ratelimit_scope == "user" && !uid_str.empty() && !global) {
    RGWRateLimitInfo ratelimit_info;
    // 按 RGW 用户标识格式拆解查询中的 uid。
    rgw_user user(uid_str);
    std::unique_ptr<rgw::sal::User> user_sal;
    // 获取句柄后仍需加载用户元数据。
    user_sal = driver->get_user(user);
    // 只有可用的用户句柄才能发起读取。
    if (!rgw::sal::User::empty(user_sal)) {
      op_ret = user_sal->load_user(this, y);
      // 加载失败时保留原错误，不再访问属性。
      if (op_ret) {
        ldpp_dout(this, 0) << "Cannot load user info" << dendl;
        return;
      }
    } else {
      ldpp_dout(this, 0) << "User does not exist" << dendl;
      // 空句柄按用户不存在处理。
      op_ret = -ENOENT;
      return;
    }

    // 从已加载的目标用户读取限流属性。
    auto iter = user_sal->get_attrs().find(RGW_ATTR_RATELIMIT);
    // 没有该属性时仍返回默认构造的用户限额。
    if(iter != user_sal->get_attrs().end()) {
      try {
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        // 用属性中的配置覆盖默认值。
        decode(ratelimit_info, biter);
      // 解码失败时尚未发送响应，可返回 I/O 错误。
      } catch (buffer::error& err) {
        ldpp_dout(this, 0) << "Error on decoding ratelimit info from user" << dendl;
        op_ret = -EIO;
        return;
      }
    }
    // 在序列化用户限额前提交成功状态。
    flusher.start(0);
    s->formatter->open_object_section("user_ratelimit");
    // 这里只返回用户属性，运行时只有启用的用户配置才会覆盖全局用户限额。
    encode_json("user_ratelimit", ratelimit_info, s->formatter);
    s->formatter->close_section();
    // 此处刷出正文后没有提前返回，后面仍会把操作结果置为参数错误。
    flusher.flush();
  }
  // 全局查询不依赖具体桶名、用户标识或作用域。
  if (global) {
    // 由当前区域所属的域定位周期配置。
    std::string realm_id = driver->get_zone()->get_realm_id();
    RGWPeriodConfig period_config;
    // 借用请求环境里的配置存储读取全局策略。
    auto cfgstore = s->penv.cfgstore;
    op_ret = cfgstore->read_period_config(this, y, realm_id, period_config);
    // 配置不存在也继续输出默认值，此处没有清除读取留下的错误码。
    if (op_ret && op_ret != -ENOENT) {
      ldpp_dout(this, 0) << "Error on period config read" << dendl;
      return;
    }
    // 显式以成功状态启动响应，区别于保存在操作中的读取结果。
    flusher.start(0);
    s->formatter->open_object_section("period_config");
    // 同一次查询返回桶、用户、匿名访问和账户四组限额。
    encode_json("bucket_ratelimit", period_config.bucket_ratelimit, s->formatter);
    encode_json("user_ratelimit", period_config.user_ratelimit, s->formatter);
    encode_json("anonymous_ratelimit", period_config.anon_ratelimit, s->formatter);
    encode_json("account_ratelimit", period_config.account_ratelimit, s->formatter);
    s->formatter->close_section();
    // 刷出整组策略后结束全局查询。
    flusher.flush();
    return;
  }
  // 用户查询也会落到这里，已启动的响应不会由公共回包函数重发错误头。
  op_ret = -EINVAL;
  return;
}

// 修改保存的限流策略，写权限与查询权限分开判断。
class RGWOp_Ratelimit_Set : public RGWRESTOp {
  // 公共权限流程按当前请求用户的能力集检查写入资格。
  int check_caps(const RGWUserCaps& caps) override {
    // 所有目标共用 ratelimit 写能力。
    return caps.check_cap("ratelimit", RGW_CAP_WRITE);
  }

  // 先解析参数和处理主区域转发，再写入所选目标。
  void execute(optional_yield y) override;

  // 操作名使用 put 前缀，实际由 POST 方法分派。
  const char* name() const override { return "put_ratelimit_info"; }

  // 每个数值配有存在标志，允许只改部分字段并显式写零。
  void set_ratelimit_info(bool have_max_read_ops, int64_t max_read_ops, bool have_max_write_ops, int64_t max_write_ops,
                          bool have_max_read_bytes, int64_t max_read_bytes, bool have_max_write_bytes, int64_t max_write_bytes,
                          bool have_max_list_ops, int64_t max_list_ops, bool have_max_delete_ops, int64_t max_delete_ops,
                          bool have_enabled, bool enabled, bool& ratelimit_configured, RGWRateLimitInfo& ratelimit_info);
};


  // 在传入的配置上覆盖有效项，已有的配置标志不会在本函数内重置。
  void RGWOp_Ratelimit_Set::set_ratelimit_info(bool have_max_read_ops, int64_t max_read_ops, bool have_max_write_ops, int64_t max_write_ops,
                          bool have_max_read_bytes, int64_t max_read_bytes, bool have_max_write_bytes, int64_t max_write_bytes,
                          bool have_max_list_ops, int64_t max_list_ops, bool have_max_delete_ops, int64_t max_delete_ops,
                          bool have_enabled, bool enabled, bool& ratelimit_configured, RGWRateLimitInfo& ratelimit_info) 
  {
    // 省略读取次数时沿用原值。
    if (have_max_read_ops) {
      // 非负值才计入有效修改，零也可覆盖旧上限。
      if (max_read_ops >= 0) {
        ratelimit_info.max_read_ops = max_read_ops;
        // 标记至少接受了一项，供末尾校验使用。
        ratelimit_configured = true;
      }
    }
    // 写操作次数独立于读取次数配置。
    if (have_max_write_ops) {
      // 负值被忽略，不会使其他有效项失效。
      if (max_write_ops >= 0) {
        ratelimit_info.max_write_ops = max_write_ops;
        ratelimit_configured = true;
      }
    }
    // 读取流量按每个限流周期允许的字节数设置。
    if (have_max_read_bytes) {
      // 允许用零覆盖已有的读取流量限制。
      if (max_read_bytes >= 0) {
        ratelimit_info.max_read_bytes = max_read_bytes;
        ratelimit_configured = true;
      }
    }
    // 写入流量有独立的参数存在标志。
    if (have_max_write_bytes) {
      // 仅非负字节数参与覆盖。
      if (max_write_bytes >= 0) {
        ratelimit_info.max_write_bytes = max_write_bytes;
        ratelimit_configured = true;
      }
    }
    // 列表请求次数可以独立调整。
    if (have_max_list_ops) {
      // 忽略负的列表次数，保留原配置。
      if (max_list_ops >= 0) {
        ratelimit_info.max_list_ops = max_list_ops;
        ratelimit_configured = true;
      }
    }
    // 删除次数使用独立限额。
    if (have_max_delete_ops) {
      // 显式传零也算一次有效的删除限额更新。
      if (max_delete_ops >= 0) {
        ratelimit_info.max_delete_ops = max_delete_ops;
        ratelimit_configured = true;
      }
    }
    // 指定开关即算有效修改，显式关闭也必须写入。
    if (have_enabled) {
      ratelimit_info.enabled = enabled;
      ratelimit_configured = true;
    }
    // 全部省略或仅提供负数时没有可应用的修改。
    if (!ratelimit_configured) {
      ldpp_dout(this, 0) << "No rate limit configuration arguments have been sent" << dendl;
      // 通过操作结果把校验失败传回执行函数。
      op_ret = -EINVAL;
      return;
    }

  }


// 执行限流管理写请求，转发失败时停止本地写入。
void RGWOp_Ratelimit_Set::execute(optional_yield y)
{
  std::string uid_str;
  std::string ratelimit_scope;
  std::string bucket_name;
  std::string tenant_name;
  // 首次用于检查是否有有效修改，读到原配置后再合并一次。
  RGWRateLimitInfo ratelimit_info;
  // 两次应用参数共用这个标志。
  bool ratelimit_configured = false;
  bool enabled = false;
  // 区分显式关闭和未提供开关。
  bool have_enabled = false;
  bool global = false;
  // 次数和字节数以 rgw_ratelimit_interval 指定的秒数为周期，另存标志区分缺项与零。
  int64_t max_read_ops = 0;
  bool have_max_read_ops = false;
  int64_t max_write_ops = 0;
  bool have_max_write_ops = false;
  int64_t max_read_bytes = 0;
  bool have_max_read_bytes = false;
  int64_t max_write_bytes = 0;
  bool have_max_write_bytes = false;
  int64_t max_list_ops = 0;
  bool have_max_list_ops = false;
  int64_t max_delete_ops = 0;
  bool have_max_delete_ops = false;
  // 先取得目标标识和作用域，具体组合在转发之后判断。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "ratelimit-scope", ratelimit_scope, &ratelimit_scope);
  // 桶的租户与桶名分开传递。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", tenant_name, &tenant_name);
  // check there was no -EINVAL coming from get_int64
  // 从读取次数开始累计解析结果，缺项由存在标志区分。
  op_ret = RESTArgs::get_int64(s, "max-read-ops", 0, &max_read_ops, &have_max_read_ops);
  // 按位或保留先前的失败，后续成功不能抹掉错误。
  op_ret |= RESTArgs::get_int64(s, "max-write-ops", 0, &max_write_ops, &have_max_write_ops);
  // 流量参数使用有符号字节数，负值在应用阶段过滤。
  op_ret |= RESTArgs::get_int64(s, "max-read-bytes", 0, &max_read_bytes, &have_max_read_bytes);
  op_ret |= RESTArgs::get_int64(s, "max-write-bytes", 0, &max_write_bytes, &have_max_write_bytes);
  // 列表和删除分别保留是否提供了上限。
  op_ret |= RESTArgs::get_int64(s, "max-list-ops", 0, &max_list_ops, &have_max_list_ops);
  op_ret |= RESTArgs::get_int64(s, "max-delete-ops", 0, &max_delete_ops, &have_max_delete_ops);
  // 任一数值无法解析都在转发前终止。
  if (op_ret) {
    ldpp_dout(this, 0) << "one of the maximum arguments could not be parsed" << dendl;
    return;
  }
  // RESTArgs::get_bool default value to true even if enabled or global are empty
  // 先读取开关原文，避免把空值误作启用。
  std::string sval = s->info.args.get("enabled", &have_enabled);
  // 未指定时不改变原有启用状态。
  if (have_enabled) {
    // 仅接受不区分大小写的布尔字面量。
    if (!boost::iequals(sval,"true") && !boost::iequals(sval,"false")) {
      ldpp_dout(this, 20) << "enabled is not equal to true or false" << dendl;
      op_ret = -EINVAL;
      return;
    }
  }
  // 保留是否显式传入，供后续合并判断。
  RESTArgs::get_bool(s, "enabled", false, &enabled, &have_enabled);
  bool exists;
  // 全局开关决定写周期配置还是资源属性。
  sval = s->info.args.get("global", &exists);
  // 只有显式指定时才需排除空值。
  if (exists) {
    // 非法全局开关不能退回局部写入路径。
    if (!boost::iequals(sval,"true") && !boost::iequals(sval,"false")) {
      ldpp_dout(this, 20) << "global is not equal to true or false" << dendl;
      op_ret = -EINVAL;
      return;
    }
  }
  // 未提供 global 时默认写具体资源。
  RESTArgs::get_bool(s, "global", false, &global, nullptr);

  // forward to master zonegroup
  // 无周期配置或本区就是元数据主区时跳过转发，否则用本区系统密钥签名并附带当前用户标识。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发函数返回负值才阻止本地修改，主区已成功时后续本地写失败也不会回滚主区。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 先在默认对象上验证至少有一项可写，此时尚未读取目标旧值。
  set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                     have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                     have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                     have_enabled, enabled, ratelimit_configured, ratelimit_info);
  // 无有效修改时保留参数错误并退出。
  if (op_ret) {
    return;
  }
  // 局部用户更新需要非空 uid，不能同时选择全局写入。
  if (ratelimit_scope == "user" && !uid_str.empty() && !global) {
    rgw_user user(uid_str);
    std::unique_ptr<rgw::sal::User> user_sal;
    // 用目标用户标识取得存储句柄。
    user_sal = driver->get_user(user);
    // 排除空句柄后再加载原属性。
    if (!rgw::sal::User::empty(user_sal)) {
      op_ret = user_sal->load_user(this, y);
      // 读取失败则停止，避免用默认值覆盖未知配置。
      if (op_ret) {
        ldpp_dout(this, 0) << "Cannot load user info" << dendl;
        return;
      }
    } else {
      ldpp_dout(this, 0) << "User does not exist" << dendl;
      // 缺少有效用户句柄时报告目标不存在。
      op_ret = -ENOENT;
      return;
    }
    // 查找用于保留未指定字段的旧配置。
    auto iter = user_sal->get_attrs().find(RGW_ATTR_RATELIMIT);
    // 属性缺失时沿用首次应用参数得到的值。
    if (iter != user_sal->get_attrs().end()) {
      try {
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        // 旧配置会覆盖预检结果，因此下方必须再次应用请求参数。
        decode(ratelimit_info, biter);
      // 旧属性损坏时拒绝覆盖，返回 I/O 错误。
      } catch (buffer::error& err) {
        ldpp_dout(this, 0) << "Error on decoding ratelimit info from user" << dendl;
        op_ret = -EIO;
        return;
      }
    }
    // 在原有用户限额上只替换请求中有效的项。
    set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                       have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                       have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                       have_enabled, enabled, ratelimit_configured, ratelimit_info);
    bufferlist bl;
    // 将合并结果重新编码为用户属性。
    ratelimit_info.encode(bl);
    rgw::sal::Attrs attr;
    // 本次只提交限流键，其他属性交给驱动合并。
    attr[RGW_ATTR_RATELIMIT] = bl;
    // 以用户属性写入结果作为本地操作结果。
    op_ret = user_sal->merge_and_store_attrs(this, attr, y);
    return;
  }

  // 局部桶更新通过租户和非空桶名定位。
  if (ratelimit_scope == "bucket" && !bucket_name.empty() && !global) {
    ldpp_dout(this, 0) << "getting bucket info" << dendl;
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 加载桶以取得当前属性，避免直接用预检值替换全部限额。
    op_ret = driver->load_bucket(this, rgw_bucket(tenant_name, bucket_name),
                                 &bucket, y);
    // 加载出错时不发起属性写入。
    if (op_ret) {
      ldpp_dout(this, 0) << "Error on getting bucket info" << dendl;
      return;
    }
    // 读取桶级配置作为局部修改的基础。
    auto iter = bucket->get_attrs().find(RGW_ATTR_RATELIMIT);
    // 没有旧值时可直接沿用已通过预检的配置。
    if (iter != bucket->get_attrs().end()) {
      try {
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        // 从持久化结构恢复本次请求未涉及的字段。
        decode(ratelimit_info, biter);
      // 解码异常时停止，防止覆盖损坏的原始属性。
      } catch (buffer::error& err) {
        ldpp_dout(this, 0) << "Error on decoding ratelimit info from bucket" << dendl;
        op_ret = -EIO;
        return;
      }
    }
    bufferlist bl;
    // 在桶的旧配置上重新应用请求项。
    set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                       have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                       have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                       have_enabled, enabled, ratelimit_configured, ratelimit_info);
    // 将完整限额编码到单个桶属性中。
    ratelimit_info.encode(bl);
    rgw::sal::Attrs attr;
    attr[RGW_ATTR_RATELIMIT] = bl;
    // 交给桶句柄合并并保存，以驱动返回值结束本次操作。
    op_ret = bucket->merge_and_store_attrs(this, attr, y);
    return;
  }

  // 其余目标只有全局模式才会访问配置存储。
  auto cfgstore = s->penv.cfgstore;
  // 全局修改按作用域选择一组默认限额。
  if (global) {
    // 用本区域所属域的标识读写同一份周期配置。
    std::string realm_id = driver->get_zone()->get_realm_id();
    RGWPeriodConfig period_config;
    // 先读完整配置以保留其他作用域，RADOS 运行时从区域服务的当前周期取值。
    op_ret = cfgstore->read_period_config(s, y, realm_id, period_config);
    // 允许从不存在的配置开始创建，其他读取错误直接返回。
    if (op_ret && op_ret != -ENOENT) {
      ldpp_dout(this, 0) << "Error on period config read" << dendl;
      return;
    }
    // 桶作用域修改全局桶默认值，无需桶名。
    if (ratelimit_scope == "bucket") {
      ratelimit_info = period_config.bucket_ratelimit;
      // 仅覆盖本次指定的桶限额项。
      set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                         have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                         have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                         have_enabled, enabled, ratelimit_configured, ratelimit_info);
      // 将合并结果放回原周期配置，其余组保持原值。
      period_config.bucket_ratelimit = ratelimit_info;
      // 非独占写入允许新建或覆盖，写入结果替代此前的读取状态。
      op_ret = cfgstore->write_period_config(s, y, false, realm_id, period_config);
      return;
    }
    // 匿名访问使用独立的全局配置项。
    if (ratelimit_scope == "anon") {
      ratelimit_info = period_config.anon_ratelimit;
      // 以原匿名策略为基础应用有效参数。
      set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                         have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                         have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                         have_enabled, enabled, ratelimit_configured, ratelimit_info);
      // 只替换匿名访问对应的部分。
      period_config.anon_ratelimit = ratelimit_info;
      // 保存整个周期配置并返回存储结果。
      op_ret = cfgstore->write_period_config(s, y, false, realm_id, period_config);
      return;
    }
    // 全局用户策略不依赖单个用户的属性。
    if (ratelimit_scope == "user") {
      ratelimit_info = period_config.user_ratelimit;
      // 在用户默认值上保留所有未指定的字段。
      set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                         have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                         have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                         have_enabled, enabled, ratelimit_configured, ratelimit_info);
      // 将更新后的默认值写回用户组。
      period_config.user_ratelimit = ratelimit_info;
      // 写入该域的周期配置后直接结束。
      op_ret = cfgstore->write_period_config(s, y, false, realm_id, period_config);
      return;
    }
    // 账户限额在此接口中只有全局更新路径。
    if (ratelimit_scope == "account") {
      ratelimit_info = period_config.account_ratelimit;
      // 在原账户策略上合并本次修改。
      set_ratelimit_info(have_max_read_ops, max_read_ops, have_max_write_ops, max_write_ops,
                         have_max_read_bytes, max_read_bytes, have_max_write_bytes, max_write_bytes,
                         have_max_list_ops, max_list_ops, have_max_delete_ops, max_delete_ops,
                         have_enabled, enabled, ratelimit_configured, ratelimit_info);
      // 替换账户项后连同其他策略一起保存。
      period_config.account_ratelimit = ratelimit_info;
      // 写入失败直接反映到操作结果，此处没有重试。
      op_ret = cfgstore->write_period_config(s, y, false, realm_id, period_config);
      return;
    }
  }
  // 缺少局部目标或全局作用域不受支持时返回参数错误。
  op_ret = -EINVAL;
  return;
}
// GET 分派给检查读能力的查询操作。
RGWOp* RGWHandler_Ratelimit::op_get()
{
  return new RGWOp_Ratelimit_Info;
}
// POST 分派给检查写能力的修改操作。
RGWOp* RGWHandler_Ratelimit::op_post()
{
  return new RGWOp_Ratelimit_Set;
}
