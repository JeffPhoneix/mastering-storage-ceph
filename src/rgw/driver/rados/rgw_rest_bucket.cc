// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_op.h"
#include "driver/rados/rgw_bucket.h"
#include "rgw_process_env.h"
#include "rgw_rest_bucket.h"
#include "rgw_sal.h"

#include "include/str_list.h"

#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 管理查询既能列出桶名，也能读取指定桶的元数据和索引统计。
class RGWOp_Bucket_Info : public RGWRESTOp {

public:
  // 构造时尚未绑定请求，查询范围在执行时确定。
  RGWOp_Bucket_Info() {}

  // 列出其他用户的桶也按调用者的 buckets 读权限鉴权。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_READ);
  }

  // 将查询条件交给桶管理层，由它分批输出结果。
  void execute(optional_yield y) override;

  // 框架用此名称标识桶信息查询。
  const char* name() const override { return "get_bucket_info"; }
};

// 将单桶查询、所有者列表和全局列表的参数放进同一份请求状态。
void RGWOp_Bucket_Info::execute(optional_yield y)
{
  // 本次操作独占查询条件和下层初始化得到的桶句柄。
  RGWBucketAdminOpState op_state;

  // 分别控制列表是否展开统计，以及是否额外统计对象恢复状态。
  bool fetch_stats;
  bool fetch_restore_stats;

  std::string bucket;

  string uid_str;

  // uid 指定要查询的用户，省略时不自动代入发起请求的管理员。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  // 从用户标识中解析租户，供定位桶和列举所有者名下的桶使用。
  rgw_user uid(uid_str);

  // 非空桶名优先进入单桶统计，即使没有请求 stats 也会返回详情。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  // 列表默认只输出桶名，开启后才逐桶取统计。
  RESTArgs::get_bool(s, "stats", false, &fetch_stats);
  // 恢复统计需要列举对象并读取属性，所有者列表路径固定关闭这一步。
  RESTArgs::get_bool(s, "restore-stats", false, &fetch_restore_stats);

  uint32_t max_entries;
  std::string marker;
  // 上限按桶数计算，零表示未指定上限，参数转换错误在此没有单独处理。
  RESTArgs::get_uint32(s, "max-entries", 0, &max_entries);
  // 所有者列表从该标记续列，全局元数据枚举仍从空标记开始。
  RESTArgs::get_string(s, "marker", marker, &marker);

  // 把总数上限和续列位置一起交给下层，单批读取量由下层控制。
  op_state.max_entries = max_entries;
  op_state.marker = marker;

  // 未指定桶时，有用户就按用户或其所属账户列桶，否则遍历桶元数据。
  op_state.set_user_id(uid);
  op_state.set_bucket_name(bucket);
  // 将普通统计与恢复统计分开传递，避免把两种开销混为一谈。
  op_state.set_fetch_stats(fetch_stats);
  op_state.set_restore_stats(fetch_restore_stats);

  // 单桶统计只在桶属于本区域组且使用普通索引时读取索引计数。
  // 管理层在单桶初始化后启动响应，此后即使统计失败也无法改写已发出的响应头。
  op_ret = RGWBucketAdminOp::info(driver, *s->penv.site, op_state, flusher, y, this);
}

// policy 子资源读取桶或对象的访问控制列表，返回解码后的授权信息。
class RGWOp_Get_Policy : public RGWRESTOp {

public:
  // 创建操作时还不确定要读取哪一级访问控制列表。
  RGWOp_Get_Policy() {}

  // 此处检查管理员读取桶策略的能力，目标对象的授权内容是查询结果。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_READ);
  }

  // 按对象名是否为空选择访问控制属性的来源。
  void execute(optional_yield y) override;

  // 用独立操作名区分策略读取和普通桶查询。
  const char* name() const override { return "get_policy"; }
};

// 解析目标桶和可选对象名，交给管理层读取 RGW_ATTR_ACL。
void RGWOp_Get_Policy::execute(optional_yield y)
{
  // 管理层先按请求状态加载桶，再从桶句柄定位对象或直接查桶属性。
  RGWBucketAdminOpState op_state;

  std::string bucket;
  std::string object;

  // 桶名可带租户前缀，下层初始化时拆分租户与桶名。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  // 即使传入了 object，值为空时下层仍读取桶的访问控制列表。
  RESTArgs::get_string(s, "object", object, &object);

  // 先提供桶的定位信息，非空对象名才会用于构造对象键。
  op_state.set_bucket_name(bucket);
  op_state.set_object(object);

  // 读取或解码失败时保留错误码，只有成功才启动响应并输出策略。
  op_ret = RGWBucketAdminOp::get_policy(driver, op_state, flusher, this, y);
}

class RGWOp_Check_Bucket_Index : public RGWRESTOp {

public:
  RGWOp_Check_Bucket_Index() {}

  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  void execute(optional_yield y) override;

  const char* name() const override { return "check_bucket_index"; }
};

void RGWOp_Check_Bucket_Index::execute(optional_yield y)
{
  std::string bucket;

  bool fix_index;
  bool check_objects;

  RGWBucketAdminOpState op_state;

  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  RESTArgs::get_bool(s, "fix", false, &fix_index);
  RESTArgs::get_bool(s, "check-objects", false, &check_objects);

  op_state.set_bucket_name(bucket);
  op_state.set_fix_index(fix_index);
  op_state.set_check_objects(check_objects);

  op_ret = RGWBucketAdminOp::check_index(driver, op_state, flusher, s->yield, s);
}

// 将已有桶关联到用户或账户，允许同时更改桶名。
class RGWOp_Bucket_Link : public RGWRESTOp {

public:
  // 目标所有者由请求指定，构造操作时不预选调用者。
  RGWOp_Bucket_Link() {}

  // 关联会修改桶所有者和访问控制列表，需要桶管理写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 在需要时先转发给元数据主站，再执行本地关联。
  void execute(optional_yield y) override;

  // 将关联操作标记为 link_bucket，便于与解除关联区分。
  const char* name() const override { return "link_bucket"; }
};

// 收集原桶、目标所有者和可选的新名称，按主站在先的顺序执行。
void RGWOp_Bucket_Link::execute(optional_yield y)
{
  std::string uid_str;
  std::string bucket;
  std::string bucket_id;
  std::string new_bucket_name;

  RGWBucketAdminOpState op_state;

  // uid 表示目标用户，与稍后用于转发的请求身份分开。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  // 非空账户标识优先于用户标识，两者都没有时下层拒绝关联。
  RESTArgs::get_string(s, "account-id", op_state.account_id, &op_state.account_id);
  // 原桶名与可选实例标识一起定位要修改的桶。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  RESTArgs::get_string(s, "bucket-id", bucket_id, &bucket_id);
  // 新名称可带租户前缀，留空时不指定新桶名。
  RESTArgs::get_string(s, "new-bucket-name", new_bucket_name, &new_bucket_name);

  // 将用户标识解析为包含租户的结构，供下层加载用户信息。
  rgw_user uid(uid_str);
  op_state.set_user_id(uid);
  // 分开保存原名、实例标识和新名，下层会核对指定的实例标识。
  op_state.set_bucket_name(bucket);
  op_state.set_bucket_id(bucket_id);
  op_state.set_new_bucket_name(new_bucket_name);

  // 以当前请求用户身份转发原请求，单站点或元数据主站直接返回成功。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发失败就保留错误并退出，避免继续改动本地所有者关系。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 本地先解除旧关联再写桶信息并建立新关联，后续失败时此处不回滚已完成的步骤。
  op_ret = RGWBucketAdminOp::link(driver, op_state, s, y);
}

// 解除桶与指定所有者的关联，桶内对象不在此处删除。
class RGWOp_Bucket_Unlink : public RGWRESTOp {

public:
  // 创建解除关联操作时无需预先打开桶。
  RGWOp_Bucket_Unlink() {}

  // 修改所有者的桶列表需要 buckets 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 转发成功或无需转发后才解除本地关联。
  void execute(optional_yield y) override;

  // 框架据此区分解除关联与删除桶。
  const char* name() const override { return "unlink_bucket"; }
};

// 从请求中确定要移除哪位所有者名下的桶记录。
void RGWOp_Bucket_Unlink::execute(optional_yield y)
{
  std::string uid_str;
  std::string bucket;

  RGWBucketAdminOpState op_state;

  // 解析目标用户及其租户，供管理层定位所有者和桶。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 同时指定用户和账户时，下层优先从账户的桶列表解除关联。
  RESTArgs::get_string(s, "account-id", op_state.account_id, &op_state.account_id);
  // 桶名用于加载现有桶，缺少目标所有者时下层返回参数错误。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);

  // 与直接写入状态的账户标识一起保留用户和桶的定位信息。
  op_state.set_user_id(uid);
  op_state.set_bucket_name(bucket);

  // 转发沿用发起者身份和原始参数，主站本身无需再次转发。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 主站转发返回负值时停止，本地桶列表尚未在此路径修改。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 下层调用桶控制器解除关联，直接向响应阶段传递结果。
  op_ret = RGWBucketAdminOp::unlink(driver, op_state, s, y);
}

// 删除指定租户下的桶，普通删除与绕过垃圾回收的清理路径共用此入口。
class RGWOp_Bucket_Remove : public RGWRESTOp {

public:
  // 是否清理子对象由请求参数决定，构造时不启动删除。
  RGWOp_Bucket_Remove() {}

  // 整桶删除要求调用者具有桶管理写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 将删除选项传给管理层并转换桶不存在的错误码。
  void execute(optional_yield y) override;

  // 为整桶删除提供与单对象删除不同的操作名。
  const char* name() const override { return "remove_bucket"; }
};

// 解析删除范围和转发来源，交给管理层核对桶所属区域组。
void RGWOp_Bucket_Remove::execute(optional_yield y)
{
  std::string bucket_name, tenant;
  bool delete_children, bypass_gc;

  // 管理层直接用租户和桶名构造查找键，二者在此分别读取。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", tenant, &tenant);
  // 普通删除默认不清空非空桶，显式请求后才允许删除子对象。
  RESTArgs::get_bool(s, "purge-objects", false, &delete_children);
  // 绕过垃圾回收会选用独立的清理接口，该接口不接收前一个开关。
  RESTArgs::get_bool(s, "bypass-gc", false, &bypass_gc);

  RGWBucketAdminOpState op_state;
  // 保存桶的定位信息及普通删除路径使用的清空选项。
  op_state.set_bucket_name(bucket_name);
  op_state.set_tenant(tenant);
  op_state.set_delete_children(delete_children);

  // Check if the request is being forwarded by looking for the "rgwx-zonegroup" argument
  // As this is an admin endpoint, checking by system_request is not sufficient
  // 下层仅对未转发的请求检查桶是否属于当前区域组。
  const bool is_forwarded = s->info.args.exists(RGW_SYS_PARAM_PREFIX "zonegroup");

  // 管理层先处理主站转发，随后按 bypass_gc 选择删除方式，传入的 true 要求绕过回收时维护索引。
  op_ret = RGWBucketAdminOp::remove_bucket(driver, *s->penv.site, op_state, y, s, bypass_gc, true, is_forwarded);
  // 将下层返回的 ENOENT 统一映射为桶不存在，其余错误保持原值。
  if (op_ret == -ENOENT) {
    op_ret = -ERR_NO_SUCH_BUCKET;
  }
}

// 修改单个桶实例的配额，支持请求体和查询参数两种输入。
class RGWOp_Set_Bucket_Quota : public RGWRESTOp {

public:
  // 构造阶段不加载旧配额，只有查询参数路径需要它作为默认值。
  RGWOp_Set_Bucket_Quota() {}

  // 修改配额需要调用者的桶管理写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 解析输入后把完整配额交给管理层写入桶实例。
  void execute(optional_yield y) override;

  // 使用独立操作名标识桶级配额修改。
  const char* name() const override { return "set_bucket_quota"; }
};

// 配额 JSON 请求体的读取上限为 1024 字节。
#define QUOTA_INPUT_MAX_LEN 1024

// 先检查定位参数，再决定从请求体解码还是按查询参数修改原配额。
void RGWOp_Set_Bucket_Quota::execute(optional_yield y)
{
  bool uid_arg_existed = false;
  std::string uid_str;
  // 额外记录 uid 是否出现，以区分缺少参数和显式传入空值。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str, &uid_arg_existed);
  // 缺少 uid 就拒绝请求，不使用管理员自己的租户补齐。
  if (! uid_arg_existed) {
    op_ret = -EINVAL;
    return;
  }
  // 参数路径会用解析出的租户查找目标桶。
  rgw_user uid(uid_str);
  bool bucket_arg_existed = false;
  std::string bucket_name;
  // 同样单独检查 bucket 参数是否出现，此处不判断内容是否为空。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name, &bucket_arg_existed);
  // 未指定桶时不能将这次更新当作用户级配额修改。
  if (! bucket_arg_existed) {
    op_ret = -EINVAL;
    return;
  }

  bool use_http_params;

  // 已知请求体长度为正时优先解码 JSON，不与查询参数合并。
  if (s->content_length > 0) {
    use_http_params = false;
  } else {
    // 没有正长度也可能有分块正文，需要再看传输编码。
    const char *encoding = s->info.env->get("HTTP_TRANSFER_ENCODING");
    // 只有编码值恰为小写 chunked 才先尝试读取未知长度的正文。
    use_http_params = (!encoding || strcmp(encoding, "chunked") != 0);
  }
  RGWQuotaInfo quota;
  // 两条输入路径共用 quota，成功解码后直接跳过旧配额合并。
  if (!use_http_params) {
    bool empty;
    // 限长读取并解码，空正文通过独立标志与读取失败或 JSON 错误区分。
    op_ret = get_json_input(driver->ctx(), s, quota, QUOTA_INPUT_MAX_LEN, &empty);
    // 只有读到零字节的错误允许回退，其他错误保留在 op_ret 中。
    if (op_ret < 0) {
      if (!empty)
        return;
      /* was probably chunked input, but no content provided, configure via http params */
      // 空正文时改读查询参数，后续加载桶的结果会覆盖空输入错误。
      use_http_params = true;
    }
  }
  // 参数模式先取现值，避免省略某项时把该项清零。
  if (use_http_params) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 使用 uid 的租户和请求桶名经 SAL 加载桶，本地句柄持有旧配额。
    op_ret = driver->load_bucket(s, rgw_bucket(uid.tenant, bucket_name),
                                 &bucket, s->yield);
    // 无法取得原配额就停止，避免以默认构造的值覆盖桶配置。
    if (op_ret < 0) {
      return;
    }
    // 旧配额指针只在桶句柄存活的这个分支内使用。
    RGWQuotaInfo *old_quota = &bucket->get_info().quota;
    // 将原字节上限换算成 KiB，供兼容参数缺省时使用。
    int64_t old_max_size_kb = rgw_rounded_kb(old_quota->max_size);
    int64_t max_size_kb;
    bool has_max_size_kb = false;
    // 对象数和字节上限分别沿用旧值，这里没有检查整数解析的返回码。
    RESTArgs::get_int64(s, "max-objects", old_quota->max_objects, &quota.max_objects);
    RESTArgs::get_int64(s, "max-size", old_quota->max_size, &quota.max_size);
    // 单独记录 KiB 参数是否出现，避免仅因换算取整就改变原字节上限。
    RESTArgs::get_int64(s, "max-size-kb", old_max_size_kb, &max_size_kb, &has_max_size_kb);
    // 同时传入两种大小时，以 max-size-kb 乘 1024 后的字节数为准。
    if (has_max_size_kb)
      quota.max_size = max_size_kb * 1024;
    // 是否启用独立于限额数值，未传时保留原开关。
    RESTArgs::get_bool(s, "enabled", old_quota->enabled, &quota.enabled);
  }

  RGWBucketAdminOpState op_state;
  // 将两种输入得到的配额复制进管理状态，并附上用户和桶名。
  op_state.set_user_id(uid);
  op_state.set_bucket_name(bucket_name);
  op_state.set_quota(quota);

  // 管理层重新初始化桶并用 put_info 写桶实例，先前读到旧值不代表更新已成功。
  op_ret = RGWBucketAdminOp::set_quota(driver, op_state, s, y);
}

// 修改桶的数据同步开关，操作完成只反映配置写入结果。
class RGWOp_Sync_Bucket : public RGWRESTOp {

public:
  // 构造操作时不启动对象复制任务。
  RGWOp_Sync_Bucket() {}

  // 切换桶同步状态需要桶管理写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 将期望的同步状态传给管理层，由其检查当前站点角色。
  void execute(optional_yield y) override;

  // 以 sync_bucket 标识此次同步配置变更。
  const char* name() const override { return "sync_bucket"; }
};

// 将请求中的正向同步开关交给下层，后者更新桶的禁用标志。
void RGWOp_Sync_Bucket::execute(optional_yield y)
{
  std::string bucket;
  std::string tenant;
  bool sync_bucket;

  RGWBucketAdminOpState op_state;
  // 桶名和租户共同定位要修改同步状态的桶。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  RESTArgs::get_string(s, "tenant", tenant, &tenant);
  // 缺省为开启，传入 false 或 0 可请求禁用同步。
  RESTArgs::get_bool(s, "sync", true, &sync_bucket);

  // 租户写入操作状态的用户标识，供桶初始化时解析。
  op_state.set_bucket_name(bucket);
  op_state.set_tenant(tenant);
  // 保存请求期望的状态，下层开启同步时会清除禁用位。
  op_state.set_sync_bucket(sync_bucket);

  // 非元数据主站返回参数错误，主站写入桶信息后也不等待对象复制完成。
  op_ret = RGWBucketAdminOp::sync_bucket(driver, op_state, s, y);
}

// 管理端按对象名删除单个对象，保留桶及其所有者关联。
class RGWOp_Object_Remove: public RGWRESTOp {

public:
  // 对象句柄由下层加载桶后取得，构造时只创建请求操作。
  RGWOp_Object_Remove() {}

  // 此管理接口以 buckets 写权限授权单对象删除。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_WRITE);
  }

  // 只提交桶和对象名，具体删除语义由存储层按桶版本状态决定。
  void execute(optional_yield y) override;

  // 用单独的操作名区分对象删除与整桶清理。
  const char* name() const override { return "remove_object"; }
};

// 从普通参数取回对象名，子资源登记只用于选择操作。
void RGWOp_Object_Remove::execute(optional_yield y)
{
  std::string bucket;
  std::string object;

  RGWBucketAdminOpState op_state;

  // 先确定所属桶，再读取对象键，此处没有单独传入版本号。
  RESTArgs::get_string(s, "bucket", bucket, &bucket);
  RESTArgs::get_string(s, "object", object, &object);

  // 下层根据桶名初始化句柄，再用对象名构造删除键。
  op_state.set_bucket_name(bucket);
  op_state.set_object(object);

  // 普通删除若在操作对象时超时，RADOS 会保留待决索引项，供后续列举时核对。
  // 经 SAL 删除对象，版本桶可能只建立删除标记，成功不表示旧版本正文已清除。
  op_ret = RGWBucketAdminOp::remove_object(driver, op_state, s, y);
}


// 根据解析器登记的管理子资源分派 GET，普通参数仍可供操作读取。
RGWOp *RGWHandler_Bucket::op_get()
{

  // 解析器只登记首个管理子资源，查询对象授权时应让 policy 先于 object 出现。
  if (s->info.args.sub_resource_exists("policy"))
    return new RGWOp_Get_Policy;

  if (s->info.args.sub_resource_exists("index"))
    return new RGWOp_Check_Bucket_Index;

  // 未选中上述入口时查询桶信息，单独提供 object 不会读取对象正文。
  return new RGWOp_Bucket_Info;
}

// 管理路径的 PUT 选择桶配置或关联操作，不进入对象上传流程。
RGWOp *RGWHandler_Bucket::op_put()
{
  // 登记了 quota 时按单桶配额请求解析正文或参数。
  if (s->info.args.sub_resource_exists("quota"))
    return new RGWOp_Set_Bucket_Quota;

  // 登记了 sync 时只调整桶的数据同步配置。
  if (s->info.args.sub_resource_exists("sync"))
    return new RGWOp_Sync_Bucket;
  
  // 无匹配子资源时把已有桶关联到指定用户或账户。
  return new RGWOp_Bucket_Link;
}

// POST 固定解除桶关联，不根据对象名切换到删除操作。
RGWOp *RGWHandler_Bucket::op_post()
{
  return new RGWOp_Bucket_Unlink;
}

// DELETE 的删除范围由已登记的子资源决定。
RGWOp *RGWHandler_Bucket::op_delete()
{
  // 这里检查的是 object 子资源是否存在，对象名的内容留给执行阶段读取。
  if (s->info.args.sub_resource_exists("object"))
    return new RGWOp_Object_Remove;

  // 未登记 object 时进入整桶删除，是否清空子对象另由删除选项决定。
  return new RGWOp_Bucket_Remove;
}
