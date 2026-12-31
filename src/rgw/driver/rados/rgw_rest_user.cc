// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/ceph_json.h"

#include "rgw_op.h"
#include "rgw_user.h"
#include "rgw_process_env.h"
#include "rgw_rest_user.h"
#include "rgw_sal.h"

#include "include/str_list.h"
#include "include/ceph_assert.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"
#include "rgw_zone.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 非主区创建或修改用户时，从主区响应提取本地更新所需的密钥和创建时间。
int fetch_access_keys_from_master(const DoutPrefixProvider* dpp, req_state* s,
                                  std::map<std::string, RGWAccessKey>& keys,
                                  ceph::real_time& create_date,
                                  optional_yield y)
{
  // 空缓冲区作为转发请求体，响应由转发函数解析到独立的 JSON 树。
  bufferlist data;
  JSONParser jp;
  // 用调用者身份转发原请求，目标用户仍由请求参数指定，等待期间可沿用请求的让出上下文。
  int ret = rgw_forward_request_to_master(dpp, *s->penv.site, s->user->get_id(),
                                          &data, &jp, s->info, s->err, y);
  // 转发、远端状态或响应解析出错时直接返回，两个输出参数均未写入。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "forward_request_to_master returned ret=" << ret << dendl;
    return ret;
  }

  RGWUserInfo ui;
  // 按用户信息格式解码主区的应答，只向调用方交付所需字段。
  ui.decode_json(&jp);
  // 移交 S3 密钥表，Swift 密钥保存在另一个字段中。
  keys = std::move(ui.access_keys);
  // 取用户创建时间，避免以本地收到应答的时间代替。
  create_date = ui.create_date;
  return 0;
}

// 列表操作枚举用户元数据的键，结果中的键代表用户 ID。
class RGWOp_User_List : public RGWRESTOp {

public:
  // 分页状态在执行时按请求建立。
  RGWOp_User_List() {}

  // 枚举用户需要 users 读权限，仅能查看脱敏详情的权限不足以列举用户。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_READ);
  }

  // 将本页结果通过请求的输出器返回。
  void execute(optional_yield y) override;

  // 框架用此名称区分列表和单用户查询。
  const char* name() const override { return "list_user"; }
};

// 将 REST 分页参数交给用户元数据枚举接口。
void RGWOp_User_List::execute(optional_yield y)
{
  // 以当前驱动创建本次操作状态，分页游标不跨请求保留。
  RGWUserAdminOpState op_state(driver);

  uint32_t max_entries;
  std::string marker;
  // 缺省请求一千个用户，下游也会把更大的请求量限制为一千。
  RESTArgs::get_uint32(s, "max-entries", 1000, &max_entries);
  // 未传游标时从头开始，续页则使用上次截断时返回的标记。
  RESTArgs::get_string(s, "marker", marker, &marker);

  // 将页大小和起点一起传入，便于下游按剩余名额继续取键。
  op_state.max_entries = max_entries;
  op_state.marker = marker;
  // 下游枚举用户元数据并输出分页结果，若已启动响应，框架不会再按返回码重发响应头。
  op_ret = RGWUserAdminOp_User::list(this, driver, op_state, flusher);
}

// 查询单个用户时分别决定能否读取详情和能否展示密钥。
class RGWOp_User_Info : public RGWRESTOp {

public:
  // 创建操作时尚未决定响应是否包含凭据。
  RGWOp_User_Info() {}

  // 允许持有受限读权限的调用者进入详情查询。
  int check_caps(const RGWUserCaps& caps) override {
    int r = caps.check_cap("user-info-without-keys", RGW_CAP_READ);
    // 受限权限检查成功即可放行，密钥展示另行判断。
    if (r == 0) {
      return r;
    }
    // 缺少受限权限时还可凭完整的用户读权限通过。
    return caps.check_cap("users", RGW_CAP_READ);
  }

  // 执行时按请求选择查询条件、统计信息和密钥可见范围。
  void execute(optional_yield y) override;

  // 将详情查询标识为独立的管理操作。
  const char* name() const override { return "get_user_info"; }
};

// 按用户 ID 或访问密钥查找用户，再按调用者权限裁剪输出。
void RGWOp_User_Info::execute(optional_yield y)
{
  RGWUserAdminOpState op_state(driver);
  // 记录本次请求的系统身份，供下方决定是否展示凭据。
  op_state.set_system(s->system_request);

  std::string uid_str, access_key_str;
  bool fetch_stats;
  bool sync_stats;
  // 默认隐藏密钥，只有明确满足放行条件才开启。
  bool dump_keys = false;

  // 两个条件可以同时给出，下游优先按用户 ID 查找，未命中才尝试密钥。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "access-key", access_key_str, &access_key_str);

  // if uid was not supplied in rest argument, error out now, otherwise we'll
  // end up initializing anonymous user, for which keys.init will eventually
  // return -EACESS
  // 只有两个定位条件都为空才拒绝，单独提供访问密钥也有效。
  if (uid_str.empty() && access_key_str.empty()){
    op_ret=-EINVAL;
    return;
  }

  // 将可能带有租户前缀的字符串拆成用户标识。
  rgw_user uid(uid_str);

  // stats 决定是否加载并返回用量统计。
  RESTArgs::get_bool(s, "stats", false, &fetch_stats);

  // sync 独立控制是否先同步统计，即使未要求输出统计也能触发。
  RESTArgs::get_bool(s, "sync", false, &sync_stats);

  // 把查找条件和两项统计开关交给同一次用户查询。
  op_state.set_user_id(uid);
  op_state.set_access_key(access_key_str);
  op_state.set_fetch_stats(fetch_stats);
  op_state.set_sync_stats(sync_stats);

  // dump_keys is false if user-info-without-keys is 'read' and
  // the user is not the system user or an admin user
  // 重新检查调用者的完整读权限，不能仅凭详情查询获准就输出密钥。
  int keys_perm = s->user->get_info().caps.check_cap("users", RGW_CAP_READ);
  // 完整读权限、系统请求或管理员身份中任一成立即可展示密钥。
  if (keys_perm == 0 || op_state.system || s->auth.identity->is_admin()) {
    dump_keys = true;
    ldpp_dout(s, 20) << "dump_keys is set to true" << dendl;
  }

  // 下游核实用户存在后按需同步和读取统计，最后按展示开关编码用户信息。
  op_ret = RGWUserAdminOp_User::info(s, driver, op_state, flusher, dump_keys, y);
}

// 用户创建操作可一并指定账户归属、初始密钥和放置规则。
class RGWOp_User_Create : public RGWRESTOp {

public:
  // 新用户的默认值在执行时从请求和当前配置取得。
  RGWOp_User_Create() {}

  // 创建身份需要 users 写权限，设置系统身份还要额外检查。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将创建参数整理为用户管理层可接受的操作状态。
  void execute(optional_yield y) override;

  // 框架通过此名称标识用户创建请求。
  const char* name() const override { return "create_user"; }
};

// 先校验创建选项，再协调主区生成的身份信息与本地写入。
void RGWOp_User_Create::execute(optional_yield y)
{
  std::string uid_str;
  std::string display_name;
  std::string email;
  std::string access_key;
  std::string secret_key;
  std::string key_type_str;
  std::string caps;
  std::string tenant_name;
  std::string op_mask_str;
  std::string default_placement_str;
  std::string placement_tags_str;
  std::string default_storage_class_str;

  bool gen_key;
  bool suspended;
  bool system;
  bool account_root = false;
  bool exclusive;

  int32_t max_buckets;
  // 未指定桶数上限时以当前配置为基准，单位为桶。
  const int32_t default_max_buckets =
    s->cct->_conf.get_val<int64_t>("rgw_user_max_buckets");

  // 操作状态保存待创建的用户及显式指定的属性。
  RGWUserAdminOpState op_state(driver);

  // 先解析复合用户 ID，独立的租户参数稍后可覆盖其中的租户。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 显示名和邮箱属于新用户资料，与发起请求者的身份分开。
  RESTArgs::get_string(s, "display-name", display_name, &display_name);
  RESTArgs::get_string(s, "email", email, &email);
  // 访问密钥标识与秘密值可分别提供，缺失部分由生成开关控制。
  RESTArgs::get_string(s, "access-key", access_key, &access_key);
  RESTArgs::get_string(s, "secret-key", secret_key, &secret_key);
  // 密钥类型决定后续使用 S3 或 Swift 凭据。
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);
  // 这里读取拟授予新用户的管理权限。
  RESTArgs::get_string(s, "user-caps", caps, &caps);
  // 独立租户名为空时保留用户 ID 携带的租户。
  RESTArgs::get_string(s, "tenant", tenant_name, &tenant_name);
  // 创建默认请求生成缺失的密钥材料。
  RESTArgs::get_bool(s, "generate-key", true, &gen_key);
  // 暂停状态和桶数上限分别控制用户可用性与可建桶数量。
  RESTArgs::get_bool(s, "suspended", false, &suspended);
  RESTArgs::get_int32(s, "max-buckets", default_max_buckets, &max_buckets);
  // 系统用户、账户根用户和排他创建是三个独立选项。
  RESTArgs::get_bool(s, "system", false, &system);
  RESTArgs::get_bool(s, "account-root", false, &account_root);
  RESTArgs::get_bool(s, "exclusive", false, &exclusive);
  // 操作掩码限制允许执行的操作，与管理权限列表分开解析。
  RESTArgs::get_string(s, "op-mask", op_mask_str, &op_mask_str);
  // 放置目标与存储类别构成一条规则，标签另行拆分。
  RESTArgs::get_string(s, "default-placement", default_placement_str, &default_placement_str);
  RESTArgs::get_string(s, "default-storage-class", default_storage_class_str, &default_storage_class_str);
  RESTArgs::get_string(s, "placement-tags", placement_tags_str, &placement_tags_str);
  // 将所属账户及账户内路径直接写入操作状态。
  RESTArgs::get_string(s, "account-id", "", &op_state.account_id);
  RESTArgs::get_string(s, "path", "", &op_state.path);

  // 非系统调用者请求创建系统用户时，在转发和写入前返回参数错误。
  if (!s->user->get_info().system && system) {
    ldpp_dout(this, 0) << "cannot set system flag by non-system user" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 仅用非空的独立租户名覆盖原标识。
  if (!tenant_name.empty()) {
    uid.tenant = tenant_name;
  }

  // TODO: validate required args are passed in. (for eg. uid and display_name here)
  // 将最终用户标识、资料和管理权限绑定到同一条待建记录。
  op_state.set_user_id(uid);
  op_state.set_display_name(display_name);
  op_state.set_user_email(email);
  op_state.set_caps(caps);
  // 非空凭据会标记密钥操作，并分别关闭对应部分的自动生成。
  op_state.set_access_key(access_key);
  op_state.set_secret_key(secret_key);

  // 未给出操作列表时保留管理层默认掩码。
  if (!op_mask_str.empty()) {
    uint32_t op_mask;
    // 把文本操作列表转换为权限位，供用户记录保存。
    int ret = rgw_parse_op_type_list(op_mask_str, &op_mask);
    // 解析失败统一返回参数错误，避免应用不完整的掩码。
    if (ret < 0) {
      ldpp_dout(this, 0) << "failed to parse op_mask: " << ret << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 将解析结果标记为显式指定，即使掩码为零也有意义。
    op_state.set_op_mask(op_mask);
  }

  // 省略类型时不调用设置器，未知的非空值则显式传入未定义类型。
  if (!key_type_str.empty()) {
    int32_t key_type = KEY_TYPE_UNDEFINED;
    // 仅精确匹配小写协议名才选择对应的密钥表。
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;

    // 记录类型值并标明请求已指定类型。
    op_state.set_key_type(key_type);
  }

  // 与配置相同的桶数不另设覆盖值。
  if (max_buckets != default_max_buckets) {
    // 所有负数归并为禁止创建桶的哨兵值，零值保持原样。
    if (max_buckets < 0) {
      max_buckets = -1;
    }
    // 将归一化后的桶数限制标为已指定。
    op_state.set_max_buckets(max_buckets);
  }
  // 仅在参数出现时记录暂停选择，显式的假值也要传递。
  if (s->info.args.exists("suspended"))
    op_state.set_suspension(suspended);

  // 将通过身份检查的系统标志写给目标用户。
  if (s->info.args.exists("system"))
    op_state.set_system(system);

  // 只有请求明确给出时才指定账户根身份。
  if (s->info.args.exists("account-root"))
    op_state.set_account_root(account_root);

  // 将显式排他选项保存在请求状态中。
  if (s->info.args.exists("exclusive"))
    op_state.set_exclusive(exclusive);

  // 只有提供放置目标才构建规则，单独传存储类别不会进入此分支。
  if (!default_placement_str.empty()) {
    rgw_placement_rule target_rule;
    target_rule.name = default_placement_str;
    // 非空存储类别进一步限定该目标。
    if (!default_storage_class_str.empty()){
      target_rule.storage_class = default_storage_class_str;
    }
    // 由当前驱动检验目标与类别的组合，无效时在创建前拒绝。
    if (!driver->valid_placement(target_rule)) {
      ldpp_dout(this, 0) << "NOTICE: invalid dest placement: " << target_rule.to_str() << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 校验通过后才将规则作为用户默认放置位置。
    op_state.set_default_placement(target_rule);
  }

  // 放置标签独立于默认目标，空字符串不会设置标签列表。
  if (!placement_tags_str.empty()) {
    list<string> placement_tags_list;
    // 按逗号拆成各个标签，供管理层保存。
    get_str_list(placement_tags_str, ",", placement_tags_list);
    op_state.set_placement_tags(placement_tags_list);
  }

  // 非元数据主区先请求主区执行创建，避免两地分别生成凭据。
  if (!s->penv.site->is_meta_master()) {
    // 为回填主区的用户创建时间准备存储位置。
    op_state.create_date.emplace();
    // 通过原请求取得主区应答中的访问密钥表和用户创建时间。
    op_ret = fetch_access_keys_from_master(this, s, op_state.op_access_keys,
                                           *op_state.create_date, y);
    // 取回失败便停止本地创建，此处没有撤销远端操作的步骤。
    if (op_ret < 0) {
      return;
    }
    // set_generate_key() is not set if keys have already been fetched from master zone
    // 即使主区返回空密钥表，也关闭本地自动生成请求。
    gen_key = false;
  }

  // 仍需生成时只为未提供的访问标识或秘密值设置生成标志。
  if (gen_key) {
    op_state.set_generate_key();
  }

  // 管理层新增用户时先写用户主记录，再维护邮箱和密钥反查索引，后一步失败时主记录可能已写入。
  op_ret = RGWUserAdminOp_User::create(s, driver, op_state, flusher, y);
}

// 用户修改操作按参数是否出现区分保留原值与显式更新。
class RGWOp_User_Modify : public RGWRESTOp {

public:
  // 本次修改的字段集合在解析请求时确定。
  RGWOp_User_Modify() {}

  // 更新用户属性需要调用者具有 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将用户资料和可选的密钥变更合并为一次修改请求。
  void execute(optional_yield y) override;

  // 框架用此名称区分修改与创建。
  const char* name() const override { return "modify_user"; }
};

// 收集修改项，完成本地校验后再协调主区和本地用户记录。
void RGWOp_User_Modify::execute(optional_yield y)
{
  std::string uid_str;
  std::string display_name;
  std::string email;
  std::string access_key;
  std::string secret_key;
  std::string key_type_str;
  std::string op_mask_str;
  std::string default_placement_str;
  std::string placement_tags_str;
  std::string default_storage_class_str;

  bool gen_key;
  bool suspended;
  bool system;
  bool account_root = false;
  // 邮箱和桶数另存参数存在标志，避免缺省值被当成修改指令。
  bool email_set;
  bool quota_set;
  int32_t max_buckets;

  // 为本次修改建立独立状态，未指定的属性由管理层保留。
  RGWUserAdminOpState op_state(driver);

  // 从用户 ID 解析修改目标及其租户。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 显示名按非空值更新，邮箱还要区分省略与主动清空。
  RESTArgs::get_string(s, "display-name", display_name, &display_name);
  RESTArgs::get_string(s, "email", email, &email, &email_set);
  // 允许在修改用户时一并提交密钥材料。
  RESTArgs::get_string(s, "access-key", access_key, &access_key);
  RESTArgs::get_string(s, "secret-key", secret_key, &secret_key);
  // 修改默认不生成密钥，只有明确要求时才补齐缺项。
  RESTArgs::get_bool(s, "generate-key", false, &gen_key);
  // 暂停参数的默认假值稍后还要配合参数是否存在来解释。
  RESTArgs::get_bool(s, "suspended", false, &suspended);
  // 这里的存在标志专指桶数上限，与容量配额无关。
  RESTArgs::get_int32(s, "max-buckets", RGW_DEFAULT_MAX_BUCKETS, &max_buckets, &quota_set);
  // 密钥类型独立于是否请求生成密钥。
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);

  // 分别取得系统身份与账户根身份的目标值。
  RESTArgs::get_bool(s, "system", false, &system);
  RESTArgs::get_bool(s, "account-root", false, &account_root);
  // 操作掩码以列表传入，转换成功后才写入状态。
  RESTArgs::get_string(s, "op-mask", op_mask_str, &op_mask_str);
  // 放置目标、存储类别和标签分别接收，随后组合校验。
  RESTArgs::get_string(s, "default-placement", default_placement_str, &default_placement_str);
  RESTArgs::get_string(s, "default-storage-class", default_storage_class_str, &default_storage_class_str);
  RESTArgs::get_string(s, "placement-tags", placement_tags_str, &placement_tags_str);
  // 账户标识和路径直接传入用户管理层。
  RESTArgs::get_string(s, "account-id", "", &op_state.account_id);
  RESTArgs::get_string(s, "path", "", &op_state.path);

  // 这里拦截非系统调用者将系统标志设为真的请求，显式假值不触发此判断。
  if (!s->user->get_info().system && system) {
    ldpp_dout(this, 0) << "cannot set system flag by non-system user" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 指定用户并交由设置器忽略空显示名。
  op_state.set_user_id(uid);
  op_state.set_display_name(display_name);

  // 省略邮箱时保留旧值，显式空串则标记为清空。
  if (email_set)
    op_state.set_user_email(email);

  // 只有非空的标识或秘密值才会触发相应的密钥变更。
  op_state.set_access_key(access_key);
  op_state.set_secret_key(secret_key);

  // 即使给出的桶数等于默认值，只要显式传入也会更新。
  if (quota_set) {
    // 将负数统一为禁止建桶的值，零与负数分开处理。
    if (max_buckets < 0 ) {
      max_buckets = -1;
    }
    // 标记本次修改包含桶数限制。
    op_state.set_max_buckets(max_buckets);
  }

  // 非空协议名才设置类型，无法识别时仍会标记为已指定。
  if (!key_type_str.empty()) {
    int32_t key_type = KEY_TYPE_UNDEFINED;
    // 按小写协议名选择 Swift 或 S3 密钥表。
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;

    // 将识别结果传给后续密钥操作。
    op_state.set_key_type(key_type);
  }

  // 省略操作列表时不覆盖原有操作掩码。
  if (!op_mask_str.empty()) {
    uint32_t op_mask;
    // 首次解析失败即返回参数错误，后续身份标志不会提交。
    if (rgw_parse_op_type_list(op_mask_str, &op_mask) < 0) {
        ldpp_dout(this, 0) << "failed to parse op_mask" << dendl;
        op_ret = -EINVAL;
        return;
    }   
    // 将操作位集标记为本次修改项。
    op_state.set_op_mask(op_mask);
  }

  // 显式传假可解除暂停，省略参数则不触发暂停状态变更。
  if (s->info.args.exists("suspended"))
    op_state.set_suspension(suspended);

  // 仅显式请求才修改系统身份。
  if (s->info.args.exists("system"))
    op_state.set_system(system);

  // 账户根身份也需区分未指定与设为假。
  if (s->info.args.exists("account-root"))
    op_state.set_account_root(account_root);

  // 此处再次解析同一份操作列表，成功后覆盖前面设置的同一字段。
  if (!op_mask_str.empty()) {
    uint32_t op_mask;
    int ret = rgw_parse_op_type_list(op_mask_str, &op_mask);
    // 第二次解析若报错也会在转发前终止。
    if (ret < 0) {
      ldpp_dout(this, 0) << "failed to parse op_mask: " << ret << dendl;
      op_ret = -EINVAL;
      return;
    }
    op_state.set_op_mask(op_mask);
  }

  // 修改默认放置规则必须给出目标名，仅传存储类别不会更新。
  if (!default_placement_str.empty()) {
    rgw_placement_rule target_rule;
    target_rule.name = default_placement_str;
    // 有类别时将其与新目标一并验证。
    if (!default_storage_class_str.empty()){
      target_rule.storage_class = default_storage_class_str;
    }
    // 驱动不接受该组合时返回参数错误，用户记录尚未提交。
    if (!driver->valid_placement(target_rule)) {
      ldpp_dout(this, 0) << "NOTICE: invalid dest placement: " << target_rule.to_str() << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 记录已通过驱动校验的默认规则。
    op_state.set_default_placement(target_rule);
  }

  // 空标签串不会标记标签更新，不能借此清空原列表。
  if (!placement_tags_str.empty()) {
    list<string> placement_tags_list;
    // 以逗号为分隔符构造待写入的标签列表。
    get_str_list(placement_tags_str, ",", placement_tags_list);
    op_state.set_placement_tags(placement_tags_list);
  }
  
  // 非主区先转发修改，待主区给出更新后的用户资料再继续。
  if (!s->penv.site->is_meta_master()) {
    // 创建时间取自主区的用户记录，不能用本次修改时间代替。
    op_state.create_date.emplace();
    // 取回的非空密钥表会在用户更新时覆盖本地访问密钥表。
    op_ret = fetch_access_keys_from_master(this, s, op_state.op_access_keys,
                                           *op_state.create_date, y);
    // 转发或解析失败时跳过本地修改，不在此处回滚主区。
    if (op_ret < 0) {
      return;
    }
    // set_generate_key() is not set if keys have already been fetched from master zone
    // 关闭生成开关，避免本地再生成另一套密钥。
    gen_key = false;
  }

  // 只为仍需生成且未显式提供的密钥部分设置生成标志。
  if (gen_key) {
    op_state.set_generate_key();
  }

  // 管理层保存修改后输出用户资料，本地失败会返回错误，此处不会撤销主区已完成的修改。
  op_ret = RGWUserAdminOp_User::modify(s, driver, op_state, flusher, y);
}

// 删除用户时由独立参数决定是否允许连同其桶一起清理。
class RGWOp_User_Remove : public RGWRESTOp {

public:
  // 删除范围留到执行时从当前请求读取。
  RGWOp_User_Remove() {}

  // 删除用户属于 users 写操作。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将目标用户与清理选项一起交给删除流程。
  void execute(optional_yield y) override;

  // 框架据此区分删除用户与移除其子资源。
  const char* name() const override { return "remove_user"; }
};

// 先协调元数据主区，再执行本地用户删除。
void RGWOp_User_Remove::execute(optional_yield y)
{
  std::string uid_str;
  bool purge_data;

  RGWUserAdminOpState op_state(driver);

  // 从查询参数取得待删用户，转发时使用的调用者身份另取自请求状态。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 默认不允许清理数据，下游发现用户仍有桶时会拒绝删除。
  RESTArgs::get_bool(s, "purge-data", false, &purge_data);

  // FIXME: no double checking
  // 只在标识非空时写入状态，此处没有对空标识直接报错。
  if (!uid.empty())
    op_state.set_user_id(uid);

  // 将清理选择传给管理层检查普通桶和向量桶。
  op_state.set_purge_data(purge_data);

  // 单站点或主区直接通过，其他区域先转发且无需解析成功响应体。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发失败时不启动本地桶清理。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 本地删除结果决定操作状态，已在主区执行的删除不会在这里撤销。
  op_ret = RGWUserAdminOp_User::remove(s, driver, op_state, flusher, s->yield);
}

// 子用户创建可同时设置访问权限并请求生成凭据。
class RGWOp_Subuser_Create : public RGWRESTOp {

public:
  // 子用户名与所属用户由执行阶段绑定。
  RGWOp_Subuser_Create() {}

  // 在父用户记录中新增子用户需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将子用户属性与可选凭据交给同一次新增操作。
  void execute(optional_yield y) override;

  // 此名称标识新增子用户的管理请求。
  const char* name() const override { return "create_subuser"; }
};

// 组装子用户权限与密钥选项，转发成功后才更新本地父用户。
void RGWOp_Subuser_Create::execute(optional_yield y)
{
  std::string uid_str;
  std::string subuser;
  std::string secret_key;
  std::string access_key;
  std::string perm_str;
  std::string key_type_str;

  // 本入口没有启用自动生成子用户名，名称取自请求。
  bool gen_subuser = false; // FIXME placeholder
  bool gen_secret;
  bool gen_access;

  uint32_t perm_mask = 0;
  // 子用户默认使用 Swift 凭据。
  int32_t key_type = KEY_TYPE_SWIFT;

  RGWUserAdminOpState op_state(driver);

  // 先取得父用户，后续带前缀的子用户名还可指定所属用户。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 子用户名、访问标识和秘密值分别传入，不能把子用户名当成秘密值。
  RESTArgs::get_string(s, "subuser", subuser, &subuser);
  RESTArgs::get_string(s, "access-key", access_key, &access_key);
  RESTArgs::get_string(s, "secret-key", secret_key, &secret_key);
  // access 表示子用户的数据访问权限，密钥协议由另一个参数选择。
  RESTArgs::get_string(s, "access", perm_str, &perm_str);
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);
  // 秘密值与访问标识各有独立的生成开关，默认都关闭。
  RESTArgs::get_bool(s, "generate-secret", false, &gen_secret);
  RESTArgs::get_bool(s, "gen-access-key", false, &gen_access);
  
  // 空权限串映射为无权限，未知串映射为无效掩码。
  perm_mask = rgw_str_to_perm(perm_str.c_str());
  // 即使掩码为零也会标为已指定。
  op_state.set_perm(perm_mask);

  // 先设置父用户，再解析子用户名中可选的用户前缀。
  op_state.set_user_id(uid);
  op_state.set_subuser(subuser);
  // 先接收显式密钥材料，后面再应用独立的生成请求。
  op_state.set_access_key(access_key);
  op_state.set_secret_key(secret_key);
  // 传入固定的假值，保留请求给出的子用户名。
  op_state.set_generate_subuser(gen_subuser);

  // 请求生成访问标识时显式开启密钥操作。
  if (gen_access)
    op_state.set_gen_access();

  // 请求生成秘密值时单独置位，无需同时生成访问标识。
  if (gen_secret)
    op_state.set_gen_secret();

  // 省略或无法识别协议名时都沿用初始的 Swift 类型。
  if (!key_type_str.empty()) {
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    // 只有明确指定小写 s3 才切换为 S3 凭据。
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;
  }
  // 将最终协议类型标为已指定。
  op_state.set_key_type(key_type);

  // 按调用者身份转发，此路径不从主区响应取回密钥表。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发出错立即返回，避免继续修改本地父用户。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 管理层在父用户中添加子用户，成功后输出子用户列表。
  op_ret = RGWUserAdminOp_Subuser::create(s, driver, op_state, flusher, y);
}

// 子用户修改支持调整访问掩码和秘密值。
class RGWOp_Subuser_Modify : public RGWRESTOp {

public:
  // 修改目标在执行时由父用户及子用户名确定。
  RGWOp_Subuser_Modify() {}

  // 更新子用户同样会改写父用户记录，需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将权限与可选的秘密值更新交给子用户管理层。
  void execute(optional_yield y) override;

  // 此名称标识对子用户的修改。
  const char* name() const override { return "modify_subuser"; }
};

// 为已有子用户选择权限和凭据类型，再将变更交给管理层。
void RGWOp_Subuser_Modify::execute(optional_yield y)
{
  std::string uid_str;
  std::string subuser;
  std::string secret_key;
  std::string key_type_str;
  std::string perm_str;

  RGWUserAdminOpState op_state(driver);

  uint32_t perm_mask;
  // 请求未给出有效协议时以 Swift 为初值。
  int32_t key_type = KEY_TYPE_SWIFT;

  bool gen_secret;

  // 解析待修改子用户所在的用户标识。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 读取子用户名和新秘密值，此入口没有单独读取访问密钥标识。
  RESTArgs::get_string(s, "subuser", subuser, &subuser);
  RESTArgs::get_string(s, "secret-key", secret_key, &secret_key);
  // 访问权限、密钥协议和生成秘密值的选择彼此独立。
  RESTArgs::get_string(s, "access", perm_str, &perm_str);
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);
  RESTArgs::get_bool(s, "generate-secret", false, &gen_secret);

  // 未提供 access 时空串转为无权限，下面仍会标为已指定。
  perm_mask = rgw_str_to_perm(perm_str.c_str());
  op_state.set_perm(perm_mask);

  // 先绑定用户，再让复合子用户名中的前缀参与确定父用户。
  op_state.set_user_id(uid);
  op_state.set_subuser(subuser);

  // 空秘密值不触发显式替换。
  if (!secret_key.empty())
    op_state.set_secret_key(secret_key);

  // 即使没有提供秘密值，也可要求生成新的秘密值。
  if (gen_secret)
    op_state.set_gen_secret();

  // 非空类型按协议名匹配，未知值保留 Swift 初值。
  if (!key_type_str.empty()) {
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    // 只有小写 s3 会改变默认协议。
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;
  }
  // 将所选密钥类型传给子用户更新流程。
  op_state.set_key_type(key_type);

  // 先协调主区修改，成功响应无需解码为用户信息。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发失败即保留错误码并跳过本地更新。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 本地修改完成后由管理层输出子用户列表。
  op_ret = RGWUserAdminOp_Subuser::modify(s, driver, op_state, flusher, y);
}

// 删除子用户的请求可携带关联密钥清理选项。
class RGWOp_Subuser_Remove : public RGWRESTOp {

public:
  // 清理选项在解析参数时确定默认值。
  RGWOp_Subuser_Remove() {}

  // 从用户资料中删除子用户需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将父用户和子用户组合为删除目标。
  void execute(optional_yield y) override;

  // 框架用此名称区分子用户删除与密钥删除。
  const char* name() const override { return "remove_subuser"; }
};

// 收集删除目标和清理意图，再按主区、本地的顺序执行。
void RGWOp_Subuser_Remove::execute(optional_yield y)
{
  std::string uid_str;
  std::string subuser;
  bool purge_keys;

  RGWUserAdminOpState op_state(driver);

  // 解析父用户标识，随后再处理子用户名中可能携带的前缀。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 子用户名用于定位父用户记录中的具体条目。
  RESTArgs::get_string(s, "subuser", subuser, &subuser);
  // 缺省请求清理关联密钥。
  RESTArgs::get_bool(s, "purge-keys", true, &purge_keys);

  // 先写父用户，再解析子用户名以支持带用户前缀的形式。
  op_state.set_user_id(uid);
  op_state.set_subuser(subuser);

  // 此处仅记录清理意图，下游删除子用户时即使传假也会尝试清理关联密钥。
  if (purge_keys)
    op_state.set_purge_keys();

  // 将删除请求转给主区，不需要用响应体填充本地状态。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发出错时不再移除本地子用户。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 下游先尝试删除关联密钥，再移除子用户条目并保存父用户。
  op_ret = RGWUserAdminOp_Subuser::remove(s, driver, op_state, flusher, y);
}

// 密钥创建入口也允许管理层按已有密钥执行修改。
class RGWOp_Key_Create : public RGWRESTOp {

public:
  // 密钥生成与启用选项在执行阶段确定。
  RGWOp_Key_Create() {}

  // 管理用户凭据需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 按用户、子用户和协议选择密钥操作。
  void execute(optional_yield y) override;

  // 框架以此名称标识凭据创建请求。
  const char* name() const override { return "create_access_key"; }
};

// 收集显式密钥材料、生成选项和启用状态后交给密钥管理层。
void RGWOp_Key_Create::execute(optional_yield y)
{
  std::string uid_str;
  std::string subuser;
  std::string access_key;
  std::string secret_key;
  std::string key_type_str;

  // 默认补齐缺少的凭据部分，启用状态另有参数存在标志。
  bool gen_key = true;
  bool active = true;
  bool active_specified = false;

  RGWUserAdminOpState op_state(driver);

  // 读取凭据所属用户，后续还可通过子用户名限定归属。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 分别取得子用户、访问标识及秘密值，允许只提供部分材料。
  RESTArgs::get_string(s, "subuser", subuser, &subuser);
  RESTArgs::get_string(s, "access-key", access_key, &access_key);
  RESTArgs::get_string(s, "secret-key", secret_key, &secret_key);
  // 密钥协议决定管理层操作哪一类密钥。
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);
  // 未传生成开关时沿用开启的初值。
  RESTArgs::get_bool(s, "generate-key", gen_key, &gen_key);
  // 另外记录 active 是否出现，避免缺省真值覆盖已有状态。
  RESTArgs::get_bool(s, "active", active, &active, &active_specified);

  // 先绑定用户，再解析子用户名内可选的父用户前缀。
  op_state.set_user_id(uid);
  op_state.set_subuser(subuser);
  // 将非空凭据写入状态，供生成逻辑判断哪些部分仍缺失。
  op_state.set_access_key(access_key);
  op_state.set_secret_key(secret_key);
  // 仅显式给出启用状态时才设置可选值，假值也会保留。
  if (active_specified) {
    op_state.access_key_active = active;
  }

  // 生成请求只对尚未提供的标识和秘密值置位。
  if (gen_key)
    op_state.set_generate_key();

  // 未给协议时留给管理层判断，非空未知值则传入未定义类型。
  if (!key_type_str.empty()) {
    int32_t key_type = KEY_TYPE_UNDEFINED;
    // 精确匹配小写协议名以选择 Swift 或 S3 密钥。
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;

    // 标记本次操作显式指定了密钥类型。
    op_state.set_key_type(key_type);
  }

  // 密钥管理层可新增或修改凭据，用户记录中的停用密钥不会因此获得有效的访问标识反查索引。
  op_ret = RGWUserAdminOp_Key::create(s, driver, op_state, flusher, y);
}

// 移除单个凭据时保留所属用户及其余资料。
class RGWOp_Key_Remove : public RGWRESTOp {

public:
  // 创建操作实例时尚未选择待删密钥。
  RGWOp_Key_Remove() {}

  // 撤销访问密钥需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将密钥定位条件交给用户的密钥集合处理。
  void execute(optional_yield y) override;

  // 框架用此名称区别密钥撤销和用户删除。
  const char* name() const override { return "remove_access_key"; }
};

// 按所属用户、子用户名及访问标识选择要移除的凭据。
void RGWOp_Key_Remove::execute(optional_yield y)
{
  std::string uid_str;
  std::string subuser;
  std::string access_key;
  std::string key_type_str;

  RGWUserAdminOpState op_state(driver);

  // 解析密钥所属用户的标识。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // Swift 可用子用户名构造键名，S3 通过访问标识选键。
  RESTArgs::get_string(s, "subuser", subuser, &subuser);
  RESTArgs::get_string(s, "access-key", access_key, &access_key);
  // 协议名用于限定查找的密钥类型。
  RESTArgs::get_string(s, "key-type", key_type_str, &key_type_str);

  // 按用户、子用户、访问标识的顺序填充定位条件。
  op_state.set_user_id(uid);
  op_state.set_subuser(subuser);
  op_state.set_access_key(access_key);

  // 只有非空类型才会标为显式指定。
  if (!key_type_str.empty()) {
    int32_t key_type = KEY_TYPE_UNDEFINED;
    // 小写协议名以外的值保留未定义类型，此处没有直接拒绝。
    if (key_type_str.compare("swift") == 0)
      key_type = KEY_TYPE_SWIFT;
    else if (key_type_str.compare("s3") == 0)
      key_type = KEY_TYPE_S3;

    // 将协议判断结果传给密钥管理层。
    op_state.set_key_type(key_type);
  }

  // 直接由管理层查找现有用户并删除密钥，此入口没有先转发主区。
  op_ret = RGWUserAdminOp_Key::remove(s, driver, op_state, flusher, y);
}

// 授予用户额外的管理权限，权限内容由请求中的列表指定。
class RGWOp_Caps_Add : public RGWRESTOp {

public:
  // 待授予的权限在执行时解析。
  RGWOp_Caps_Add() {}

  // 检查调用者能否管理用户，与被授予的权限内容分开。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将权限增量交给目标用户的权限集合。
  void execute(optional_yield y) override;

  // 此名称标识授予管理权限的操作。
  const char* name() const override { return "add_user_caps"; }
};

// 转发授权请求成功后再合并本地权限。
void RGWOp_Caps_Add::execute(optional_yield y)
{
  std::string uid_str;
  std::string caps;

  RGWUserAdminOpState op_state(driver);

  // 解析被授权用户，转发身份仍取自调用者。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 读取待添加的管理权限表达式。
  RESTArgs::get_string(s, "user-caps", caps, &caps);

  // 在目标用户的操作状态中保存非空权限表达式。
  op_state.set_user_id(uid);
  op_state.set_caps(caps);

  // 先让元数据主区处理授权，成功时无需取回应答字段。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发出错时保留失败状态，不在本地授予权限。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 管理层合并并保存权限，随后输出更新后的权限集合。
  op_ret = RGWUserAdminOp_Caps::add(s, driver, op_state, flusher, y);
}

// 从用户现有管理权限中撤销指定的权限位。
class RGWOp_Caps_Remove : public RGWRESTOp {

public:
  // 撤销范围由当前请求给出。
  RGWOp_Caps_Remove() {}

  // 撤销目标用户的管理权限也要求调用者具有 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 将要移除的权限列表传给管理层。
  void execute(optional_yield y) override;

  // 此名称用于区分撤销权限与授予权限。
  const char* name() const override { return "remove_user_caps"; }
};

// 以请求给出的权限表达式限定撤销范围。
void RGWOp_Caps_Remove::execute(optional_yield y)
{
  std::string uid_str;
  std::string caps;

  RGWUserAdminOpState op_state(driver);

  // 解析权限所属的目标用户。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  rgw_user uid(uid_str);

  // 获取待撤销的权限项，实际解析和移除由管理层完成。
  RESTArgs::get_string(s, "user-caps", caps, &caps);

  // 将目标与权限表达式绑定到同一操作。
  op_state.set_user_id(uid);
  op_state.set_caps(caps);

  // 主区先处理撤权请求，本地无需从响应中恢复权限列表。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         nullptr, nullptr, s->info, s->err, y);
  // 转发失败时跳过本地撤权。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }
  // 本地移除指定权限并保存用户，成功后输出剩余权限。
  op_ret = RGWUserAdminOp_Caps::remove(s, driver, op_state, flusher, y);
}

// 在一个 JSON 对象中承载用户总配额和该用户的每桶配额。
struct UserQuotas {
  // 两套限制分开保存，分别约束用户总量和单桶用量。
  RGWQuota quota;

  // 接收双配额请求体时从默认构造的值开始解码。
  UserQuotas() {}

  // 查询两套配额时从已加载的用户资料复制相应字段。
  explicit UserQuotas(RGWUserInfo& info){
    // 每桶限制与用户总量限制分别取值，避免混用作用范围。
    quota.bucket_quota = info.quota.bucket_quota;
    quota.user_quota = info.quota.user_quota;
  }

  // 在外层响应对象内分别输出两种作用范围。
  void dump(Formatter *f) const {
    // 先输出每桶配额，再输出用户总配额。
    encode_json("bucket_quota", quota.bucket_quota, f);
    encode_json("user_quota", quota.user_quota, f);
  }
  // 未选择单一类型的写请求按这两个字段解码。
  void decode_json(JSONObj *obj) {
    // 两个字段独立填充，此路径没有先载入旧配额作为缺省值。
    JSONDecoder::decode_json("bucket_quota", quota.bucket_quota, obj);
    JSONDecoder::decode_json("user_quota", quota.user_quota, obj);
  }
};

// 查询用户记录保存的配额配置，不读取实际用量。
class RGWOp_Quota_Info : public RGWRESTOp {

public:
  // 在执行时根据查询参数选择输出范围。
  RGWOp_Quota_Info() {}

  // 查询配额要求完整的 users 读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_READ);
  }

  // 用户存在且资料读取成功后才开始输出配额。
  void execute(optional_yield y) override;

  // 将配额查询与用户资料查询区分开。
  const char* name() const override { return "get_quota_info"; }
};


// 校验用户与配额类型，按指定范围组织响应。
void RGWOp_Quota_Info::execute(optional_yield y)
{
  // 操作状态既传入用户标识，也接收查找是否命中的结果。
  RGWUserAdminOpState op_state(driver);

  std::string uid_str;
  std::string quota_type;

  // 用户 ID 决定查找目标，类型参数仅控制输出范围。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "quota-type", quota_type, &quota_type);

  // 缺少用户 ID 时直接报参数错误，此入口不支持按密钥查找。
  if (uid_str.empty()) {
    op_ret = -EINVAL;
    return;
  }

  // 将带租户信息的用户字符串转成管理层标识。
  rgw_user uid(uid_str);

  // 空类型选择两套配额，非空时仅接受 bucket 或 user。
  bool show_all = quota_type.empty();
  bool show_bucket = show_all || (quota_type == "bucket");
  bool show_user = show_all || (quota_type == "user");

  // 未匹配已知范围时在读取用户前拒绝请求。
  if (!(show_all || show_bucket || show_user)) {
    op_ret = -EINVAL;
    return;
  }

  // 将校验过的查询目标交给用户初始化流程。
  op_state.set_user_id(uid);

  RGWUser user;
  // 通过当前驱动查找用户并填充操作状态。
  op_ret = user.init(s, driver, op_state, y);
  // 初始化出错时保留原错误，尚未开始发送成功响应。
  if (op_ret < 0)
    return;

  // 初始化成功仍可能没有匹配的用户，此时返回用户不存在。
  if (!op_state.has_existing_user()) {
    op_ret = -ERR_NO_SUCH_USER;
    return;
  }

  RGWUserInfo info;
  string err_msg;
  // 取得用户资料快照，供后续选择配额字段。
  op_ret = user.info(info, &err_msg);
  // 资料读取失败时不能用默认配额构造成功结果。
  if (op_ret < 0)
    return;

  // 所有读取成功后才开始成功响应。
  flusher.start(0);
  // 查询全部时在同一个外层对象中封装两套限制。
  if (show_all) {
    UserQuotas quotas(info);
    encode_json("quota", quotas, s->formatter);
  // 仅查询用户总量时直接输出该项。
  } else if (show_user) {
    encode_json("user_quota", info.quota.user_quota, s->formatter);
  } else {
    // 经前面的类型校验，剩余分支只可能是每桶限制。
    encode_json("bucket_quota", info.quota.bucket_quota, s->formatter);
  }

  // 将已编码的配额交给响应输出器。
  flusher.flush();
}

// 配额设置支持 JSON 请求体和单一范围的查询参数更新。
class RGWOp_Quota_Set : public RGWRESTOp {

public:
  // 输入方式由执行时的请求长度和传输编码决定。
  RGWOp_Quota_Set() {}

  // 改写用户记录中的配额需要 users 写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("users", RGW_CAP_WRITE);
  }

  // 解码所选限制并通过用户修改流程保存。
  void execute(optional_yield y) override;

  // 此名称标识写配额请求。
  const char* name() const override { return "set_quota_info"; }
};

/**
 * set quota
 *
 * two different ways to set the quota info: as json struct in the message body or via http params.
 *
 * as json:
 *
 * PUT /admin/user?uid=<uid>[&quota-type=<type>]
 *
 * whereas quota-type is optional and is either user, or bucket
 *
 * if quota-type is not specified then we expect to get a structure that contains both quotas,
 * otherwise we'll only get the relevant configuration.
 *
 * E.g., if quota type not specified:
 * {
 *    "user_quota" : {
 *      "max_size_kb" : 4096,
 *      "max_objects" : -1,
 *      "enabled" : false
 *    },
 *    "bucket_quota" : {
 *      "max_size_kb" : 1024,
 *      "max_objects" : -1,
 *      "enabled" : true
 *    }
 * }
 *
 *
 * or if quota type is specified:
 * {
 *   "max_size_kb" : 4096,
 *   "max_objects" : -1,
 *   "enabled" : false
 * }
 *
 * Another option is not to pass any body and set the following http params:
 *
 *
 * max-size-kb=<size>
 * max-objects=<max objects>
 * enabled[={true,false}]
 *
 * all params are optionals and default to the current settings. With this type of configuration the
 * quota-type param is mandatory.
 *
 */

// 先确定配额范围和输入来源，最后统一提交到已有用户记录。
void RGWOp_Quota_Set::execute(optional_yield y)
{
  // 用同一操作状态承载查找结果和待写入的配额。
  RGWUserAdminOpState op_state(driver);

  std::string uid_str;
  std::string quota_type;

  // 用户标识用于加载记录，类型还决定请求体的 JSON 结构。
  RESTArgs::get_string(s, "uid", uid_str, &uid_str);
  RESTArgs::get_string(s, "quota-type", quota_type, &quota_type);

  // 未指定用户不能更新配额，读取请求体前即返回参数错误。
  if (uid_str.empty()) {
    op_ret = -EINVAL;
    return;
  }

  // 解析用户标识中的租户和用户名。
  rgw_user uid(uid_str);

  // 空类型表示同时更新两套限制，此时两个单项标志也都为真。
  bool set_all = quota_type.empty();
  bool set_bucket = set_all || (quota_type == "bucket");
  bool set_user = set_all || (quota_type == "user");

  // 未识别的非空类型不会回退为更新全部。
  if (!(set_all || set_bucket || set_user)) {
    ldpp_dout(this, 20) << "invalid quota type" << dendl;
    op_ret = -EINVAL;
    return;
  }

  bool use_http_params;

  // 已知请求体长度大于零时优先尝试 JSON 输入。
  if (s->content_length > 0) {
    use_http_params = false;
  } else {
    // 没有正长度时仍需检查传输编码，分块请求可能带有正文。
    const char *encoding = s->info.env->get("HTTP_TRANSFER_ENCODING");
    // 只有精确匹配 chunked 才继续走读取正文的路径。
    use_http_params = (!encoding || strcmp(encoding, "chunked") != 0);
  }

  // 查询参数只描述一套限制，未指定类型时不能据此同时更新两套。
  if (use_http_params && set_all) {
    ldpp_dout(this, 20) << "quota type was not specified, can't set all quotas via http headers" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 在读取配额内容前先确定需要修改的用户。
  op_state.set_user_id(uid);

  RGWUser user;
  // 初始化用户以取得现有资料和后续保存所需的版本信息。
  op_ret = user.init(s, driver, op_state, y);
  // 初始化失败时直接保留底层错误。
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "failed initializing user info: " << op_ret << dendl;
    return;
  }

  // 初始化未命中时返回用户不存在，设置配额不会隐式创建用户。
  if (!op_state.has_existing_user()) {
    op_ret = -ERR_NO_SUCH_USER;
    return;
  }

#define QUOTA_INPUT_MAX_LEN 1024
  // 双配额只能从复合 JSON 读取，请求体上限为 1024 字节。
  if (set_all) {
    UserQuotas quotas;

    // 此处不接收空输入标志，空正文和解码失败都会直接终止。
    if ((op_ret = get_json_input(driver->ctx(), s, quotas, QUOTA_INPUT_MAX_LEN, NULL)) < 0) {
      ldpp_dout(this, 20) << "failed to retrieve input" << dendl;
      return;
    }

    // 分别标记两套配额待更新，最后通过一次用户修改提交。
    op_state.set_user_quota(quotas.quota.user_quota);
    op_state.set_bucket_quota(quotas.quota.bucket_quota);
  } else {
    // 单项输入直接填充一份配额结构，稍后再决定写入哪个字段。
    RGWQuotaInfo quota;

    // 有正文或采用分块传输时先按单项 JSON 解码。
    if (!use_http_params) {
      bool empty;
      // 记录读取结果是否确实为空，区分空正文和损坏的 JSON。
      op_ret = get_json_input(driver->ctx(), s, quota, QUOTA_INPUT_MAX_LEN, &empty);
      // 只有读取成功但长度为零导致的错误允许回退。
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "failed to retrieve input" << dendl;
        // 非空非法正文或读取错误直接返回，不能用查询参数掩盖错误。
        if (!empty)
          return;

        /* was probably chunked input, but no content provided, configure via http params */
        // 空正文改走单项参数路径，后续读取用户资料会重新设置返回码。
        use_http_params = true;
      }
    }

    // 参数更新先取旧配额，以便省略的限制沿用原值。
    if (use_http_params) {
      RGWUserInfo info;
      string err_msg;
      // 从已初始化的用户读取当前配额快照。
      op_ret = user.info(info, &err_msg);
      // 无法取得旧配置时停止，避免以默认值覆盖未指定的字段。
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "failed to get user info: " << op_ret << dendl;
        return;
      }
      RGWQuotaInfo *old_quota;
      // 选取与更新范围一致的旧值，不能用用户总量填补每桶限制。
      if (set_user) {
        old_quota = &info.quota.user_quota;
      } else {
        old_quota = &info.quota.bucket_quota;
      }

      // 对象数量按个计，缺省沿用原上限。
      RESTArgs::get_int64(s, "max-objects", old_quota->max_objects, &quota.max_objects);
      // max-size 直接按字节读取，没有给出时先保留旧字节数。
      RESTArgs::get_int64(s, "max-size", old_quota->max_size, &quota.max_size);
      int64_t max_size_kb;
      bool has_max_size_kb = false;
      // 单独记录是否给出 KiB 参数，显式零值也能覆盖字节参数。
      RESTArgs::get_int64(s, "max-size-kb", 0, &max_size_kb, &has_max_size_kb);
      // 同时指定两种单位时以后读取的 KiB 值为准。
      if (has_max_size_kb) {
        // 每 KiB 按 1024 字节换算后写入统一的容量字段。
        quota.max_size = max_size_kb * 1024;
      }
      // 未指定启用开关时保持原状态，修改上限本身不会自动开启配额。
      RESTArgs::get_bool(s, "enabled", old_quota->enabled, &quota.enabled);
    }

    // 单项更新只标记指定范围，另一套配额不参与替换。
    if (set_user) {
      op_state.set_user_quota(quota);
    } else {
      // 此分支修改用户记录中的每桶限制，无需按桶名查找。
      op_state.set_bucket_quota(quota);
    }
  }

  string err;
  // 直接调用用户修改流程保存已标记的配额，并沿用本次请求的让出上下文。
  op_ret = user.modify(s, op_state, y, &err);
  // 保存失败时保留错误码供框架应答，此处不自动重试。
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "failed updating user info: " << op_ret << ": " << err << dendl;
    return;
  }
}

// GET 依次检查配额和列表子资源，未匹配时查询用户详情。
RGWOp *RGWHandler_User::op_get()
{
  // 配额优先，即使还带有列表标记也会先返回配额操作。
  if (s->info.args.sub_resource_exists("quota"))
    return new RGWOp_Quota_Info;

  // 列表请求按游标枚举用户，不要求指定单个用户。
  if (s->info.args.sub_resource_exists("list"))
    return new RGWOp_User_List;

  // 普通查询由详情操作自行检查用户 ID 或访问密钥。
  return new RGWOp_User_Info;
}

// 管理端点的 PUT 按首个匹配的子资源选择操作。
RGWOp *RGWHandler_User::op_put()
{
  // 子用户创建优先于同一请求中的其他子资源。
  if (s->info.args.sub_resource_exists("subuser"))
    return new RGWOp_Subuser_Create;

  // 单独管理密钥时无需进入创建用户流程。
  if (s->info.args.sub_resource_exists("key"))
    return new RGWOp_Key_Create;

  // 权限子资源用 PUT 表示追加管理权限。
  if (s->info.args.sub_resource_exists("caps"))
    return new RGWOp_Caps_Add;

  // 配额子资源选择更新已有用户的限制。
  if (s->info.args.sub_resource_exists("quota"))
    return new RGWOp_Quota_Set;

  // 未匹配上述子资源时创建用户，不进入对象正文写入路径。
  return new RGWOp_User_Create;
}

// POST 只为子用户提供专门的修改入口。
RGWOp *RGWHandler_User::op_post()
{
  // 命中子用户时修改其权限或凭据。
  if (s->info.args.sub_resource_exists("subuser"))
    return new RGWOp_Subuser_Modify;

  // 其余 POST 均交给用户属性修改操作。
  return new RGWOp_User_Modify;
}

// DELETE 先按顺序识别可单独删除的子资源。
RGWOp *RGWHandler_User::op_delete()
{
  // 子用户删除可能一并清理其关联密钥。
  if (s->info.args.sub_resource_exists("subuser"))
    return new RGWOp_Subuser_Remove;

  // 密钥分支只针对凭据，保留用户。
  if (s->info.args.sub_resource_exists("key"))
    return new RGWOp_Key_Remove;

  // 权限分支撤销指定管理权限。
  if (s->info.args.sub_resource_exists("caps"))
    return new RGWOp_Caps_Remove;

  // 未命中这三个分支时进入用户删除，数据清理由删除参数决定。
  return new RGWOp_User_Remove;
}

