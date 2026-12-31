// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_user.h"
#include "common/errno.h"


#include "rgw_account.h"
#include "rgw_bucket.h"
#include "rgw_metadata.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_metadata_lister.h"
#endif
#include "rgw_quota.h"
#include "rgw_rest_iam.h" // validate_iam_user_name()

#include "services/svc_user.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

extern void op_type_to_str(uint32_t mask, char *buf, int len);

// 删除失败时只有 Swift 单独命名，其余类型在错误文本中都显示为 s3。
static string key_type_to_str(int key_type) {
  switch (key_type) {
    case KEY_TYPE_SWIFT:
      return "swift";
      break;

    default:
      return "s3";
      break;
  }
}

// 调用者可省略错误文本，空消息也不会覆盖已有说明。
static void set_err_msg(std::string *sink, std::string msg)
{
  if (sink && !msg.empty())
    *sink = msg;
}

/*
 * Dump either the full user info or a subset to a formatter.
 *
 * NOTE: It is the caller's responsibility to ensure that the
 * formatter is flushed at the correct time.
 */

// 管理响应按子用户名列出权限，刷新时机由外层接口决定。
static void dump_subusers_info(Formatter *f, RGWUserInfo &info)
{
  map<string, RGWSubUser>::iterator uiter;

  f->open_array_section("subusers");
  // 每个子用户都要带上所属用户的完整标识，单独的短名只在该用户内有效。
  for (uiter = info.subusers.begin(); uiter != info.subusers.end(); ++uiter) {
    RGWSubUser& u = uiter->second;
    f->open_object_section("user");
    string s;
    info.user_id.to_str(s);
    f->dump_format("id", "%s:%s", s.c_str(), u.name.c_str());
    char buf[256];
    // 将子用户权限位转成管理接口的权限文本。
    rgw_perm_to_str(u.perm_mask, buf, sizeof(buf));
    f->dump_string("permissions", buf);
    f->close_section();
  }
  f->close_section();
}

// 返回用户的整张 S3 密钥表，调用者须先决定是否允许输出密钥。
static void dump_access_keys_info(Formatter *f, RGWUserInfo &info)
{
  map<string, RGWAccessKey>::iterator kiter;
  f->open_array_section("keys");
  for (kiter = info.access_keys.begin(); kiter != info.access_keys.end(); ++kiter) {
    RGWAccessKey& k = kiter->second;
    // 只有绑定子用户的凭据才在用户标识后追加冒号和短名。
    const char *sep = (k.subuser.empty() ? "" : ":");
    const char *subuser = (k.subuser.empty() ? "" : k.subuser.c_str());
    f->open_object_section("key");
    string s;
    info.user_id.to_str(s);
    f->dump_format("user", "%s%s%s", s.c_str(), sep, subuser);
    // 同时输出访问标识、秘密值和启用状态，停用项也保留在列表中。
    f->dump_string("access_key", k.id);
    f->dump_string("secret_key", k.key);
    f->dump_bool("active", k.active);
    f->close_section();
  }
  f->close_section();
}

// Swift 响应由用户和子用户名组合出登录名，不另列 S3 访问标识。
static void dump_swift_keys_info(Formatter *f, RGWUserInfo &info)
{
  map<string, RGWAccessKey>::iterator kiter;
  f->open_array_section("swift_keys");
  // 遍历 Swift 表而非 S3 表，分别返回每条凭据的秘密值和状态。
  for (kiter = info.swift_keys.begin(); kiter != info.swift_keys.end(); ++kiter) {
    RGWAccessKey& k = kiter->second;
    const char *sep = (k.subuser.empty() ? "" : ":");
    const char *subuser = (k.subuser.empty() ? "" : k.subuser.c_str());
    f->open_object_section("key");
    string s;
    info.user_id.to_str(s);
    f->dump_format("user", "%s%s%s", s.c_str(), sep, subuser);
    f->dump_string("secret_key", k.key);
    f->dump_bool("active", k.active);
    f->close_section();
  }
  f->close_section();
}

// 组装管理接口用户详情，密钥可见性和用量统计由调用者分别传入。
static void dump_user_info(Formatter *f, RGWUserInfo &info,
                           bool dump_keys, RGWStorageStats *stats = NULL)
{
  f->open_object_section("user_info");
  encode_json("full_user_id", info.user_id, f);
  encode_json("tenant", info.user_id.tenant, f);
  // 无命名空间时省略该字段，完整标识仍单独返回。
  if (!info.user_id.ns.empty()) {
    encode_json("namespace", info.user_id.ns, f);
  }
  encode_json("user_id", info.user_id.id, f);
  encode_json("display_name", info.display_name, f);
  encode_json("email", info.user_email, f);
  encode_json("suspended", (int)info.suspended, f);
  encode_json("max_buckets", (int)info.max_buckets, f);

  // 子用户权限列表不受密钥输出开关控制。
  dump_subusers_info(f, info);

  // 这个开关只控制 S3 和 Swift 两组凭据，后面的临时链接密钥单独输出。
  if (dump_keys) {
    dump_access_keys_info(f, info);
    dump_swift_keys_info(f, info);
  }

  encode_json("caps", info.caps, f);

  char buf[256];
  op_type_to_str(info.op_mask, buf, sizeof(buf));
  encode_json("op_mask", (const char *)buf, f);
  encode_json("system", (bool)info.system, f);
  encode_json("admin", (bool)info.admin, f);
  encode_json("default_placement", info.default_placement.name, f);
  encode_json("default_storage_class", info.default_placement.storage_class, f);
  encode_json("placement_tags", info.placement_tags, f);
  encode_json("bucket_quota", info.quota.bucket_quota, f);
  encode_json("user_quota", info.quota.user_quota, f);
  encode_json("temp_url_keys", info.temp_url_keys, f);

  std::string_view user_source_type;
  // 身份来源决定返回的类型名，未知枚举按无来源处理。
  switch ((RGWIdentityType)info.type) {
  case TYPE_RGW:
    user_source_type = "rgw";
    break;
  case TYPE_KEYSTONE:
    user_source_type = "keystone";
    break;
  case TYPE_LDAP:
    user_source_type = "ldap";
    break;
  case TYPE_NONE:
    user_source_type = "none";
    break;
  case TYPE_ROOT:
    user_source_type = "root";
    break;
  default:
    user_source_type = "none";
    break;
  }
  encode_json("type", user_source_type, f);
  encode_json("mfa_ids", info.mfa_ids, f);
  encode_json("account_id", info.account_id, f);
  encode_json("path", info.path, f);
  encode_json("create_date", info.create_date, f);
  encode_json("tags", info.tags, f);
  encode_json("group_ids", info.group_ids, f);
  // 只有调用方传入统计结果才附带用量。
  if (stats) {
    encode_json("stats", *stats, f);
  }
  f->close_section();
}

// 在创建用户前按初始化命中的索引区分冲突原因。
static int user_add_helper(RGWUserAdminOpState& op_state, std::string *err_msg)
{
  int ret = 0;
  const rgw_user& uid = op_state.get_user_id();
  std::string user_email = op_state.get_user_email();
  std::string display_name = op_state.get_display_name();

  // fail if the user exists already
  // 已命中用户时不能继续用创建参数覆盖其资料。
  if (op_state.has_existing_user()) {
    // 邮箱反查命中时报告邮箱占用。
    if (op_state.found_by_email) {
      set_err_msg(err_msg, "email: " + user_email +
          " is the email address of an existing user");
      ret = -ERR_EMAIL_EXIST;
    // 两种凭据反查命中都归为密钥冲突。
    } else if (op_state.found_by_key) {
      set_err_msg(err_msg, "duplicate key provided");
      ret = -ERR_KEY_EXIST;
    } else {
      // 直接按用户标识命中时由上层把已存在错误映射为用户冲突。
      set_err_msg(err_msg, "user: " + uid.to_str() + " exists");
      ret = -EEXIST;
    }
    return ret;
  }

  // fail if the user_info has already been populated
  // 即使未命中存储，也拒绝覆盖请求内已组装的用户。
  if (op_state.is_populated()) {
    set_err_msg(err_msg, "cannot overwrite already populated user");
    return -EEXIST;
  }

  // fail if the display name was not included
  // 新用户必须提供显示名，修改时则允许省略。
  if (display_name.empty()) {
    set_err_msg(err_msg, "no display name specified");
    return -EINVAL;
  }

  return ret;
}

// 保存所属用户的借用指针，绑定存储时会重建密钥池。
RGWAccessKeyPool::RGWAccessKeyPool(RGWUser* usr)
{
  // 没有所属用户就保持禁用，无法回写密钥。
  if (!usr) {
    return;
  }

  user = usr;

  driver = user->get_driver();
}

// 绑定请求所持的两张密钥表，后续增删直接改变待保存的用户。
int RGWAccessKeyPool::init(RGWUserAdminOpState& op_state)
{
  // 尚未解析用户身份时禁止操作密钥。
  if (!op_state.is_initialized()) {
    keys_allowed = false;
    return -EINVAL;
  }

  const rgw_user& uid = op_state.get_user_id();
  // 匿名占位用户不能持有可管理的凭据。
  if (uid == rgw_user(RGW_USER_ANON_ID)) {
    keys_allowed = false;
    return -EINVAL;
  }

  // 两个指针都指向同一份用户资料中的成员。
  swift_keys = op_state.get_swift_keys();
  access_keys = op_state.get_access_keys();

  keys_allowed = true;

  return 0;
}

// 先取得匿名用户句柄作为请求容器，此时尚未读取目标用户。
RGWUserAdminOpState::RGWUserAdminOpState(rgw::sal::Driver* driver)
{
  user = driver->get_user(rgw_user(RGW_USER_ANON_ID));
}

// 把请求指定的身份写入容器，空标识保留原值。
void RGWUserAdminOpState::set_user_id(const rgw_user& id)
{
  if (id.empty())
    return;

  user->get_info().user_id = id;
}

// 接受子用户短名或带用户前缀的组合名。
void RGWUserAdminOpState::set_subuser(std::string& _subuser)
{
  // 空参数不会标记本次请求指定了子用户。
  if (_subuser.empty())
    return;

  // 只在第一个冒号处分割，余下内容整体作为短名。
  size_t pos = _subuser.find(":");
  if (pos != string::npos) {
    rgw_user tmp_id;
    // 按用户标识语法解析前缀，以识别显式租户。
    tmp_id.from_str(_subuser.substr(0, pos));
    // 前缀不带租户时只替换本地标识，保留已有租户和命名空间。
    if (tmp_id.tenant.empty()) {
      user->get_info().user_id.id = tmp_id.id;
    } else {
      // 带租户时采用前缀解析出的完整身份。
      user->get_info().user_id = tmp_id;
    }
    subuser = _subuser.substr(pos+1);
  } else {
    // 没有前缀就沿用当前用户。
    subuser = _subuser;
  }

  // 即便冒号后为空也会标记已指定，短名有效性留给操作检查。
  subuser_specified = true;
}

// 替换句柄内的用户资料，属性和版本由另外的接口同步。
void RGWUserAdminOpState::set_user_info(RGWUserInfo& user_info)
{
  user->get_info() = user_info;
}

// 把传入的跟踪器复制到用户句柄，供下一次用户存储操作使用。
void RGWUserAdminOpState::set_user_version_tracker(RGWObjVersionTracker& objv_tracker)
{
  user->get_version_tracker() = objv_tracker;
}

// 把加载到的扩展属性复制到请求持有的用户句柄。
void RGWUserAdminOpState::set_attrs(rgw::sal::Attrs& attrs)
{
  user->get_attrs() = attrs;
}

// 按值返回属性，修改副本不会自动写回句柄。
rgw::sal::Attrs RGWUserAdminOpState::get_attrs() {
  return user->get_attrs();
}

// 从当前句柄读取身份，反查命中后可能与最初输入不同。
const rgw_user& RGWUserAdminOpState::get_user_id()
{
  return user->get_id();
}

// 暴露可修改的用户资料，持久化仍需调用用户更新接口。
RGWUserInfo& RGWUserAdminOpState::get_user_info()
{
  return user->get_info();
}

// 借出按组合登录名查找的 Swift 表。
map<std::string, RGWAccessKey>* RGWUserAdminOpState::get_swift_keys()
{
  return &user->get_info().swift_keys;
}

// 借出按访问标识查找的 S3 表。
map<std::string, RGWAccessKey>* RGWUserAdminOpState::get_access_keys()
{
  return &user->get_info().access_keys;
}

// 子用户池通过该指针原地维护短名到权限记录的映射。
map<std::string, RGWSubUser>* RGWUserAdminOpState::get_subusers()
{
  return &user->get_info().subusers;
}

// 能力池直接修改用户资料内的管理权限集合。
RGWUserCaps *RGWUserAdminOpState::get_caps_obj()
{
  return &user->get_info().caps;
}

// 用完整用户标识和子用户短名构造 Swift 凭据的查找键。
std::string RGWUserAdminOpState::build_default_swift_kid()
{
  // 缺少任一部分就无法构造有效登录名。
  if (user->get_id().empty() || subuser.empty())
    return "";

  std::string kid;
  // 先序列化用户身份，避免丢失租户前缀。
  user->get_id().to_str(kid);
  kid.append(":");
  kid.append(subuser);

  return kid;
}

// 生成带用户前缀的候选子用户名，此处不检查重名。
std::string RGWUserAdminOpState::generate_subuser() {
  // 没有父用户就无法生成前缀。
  if (user->get_id().empty())
    return "";

  std::string generated_subuser;
  user->get_id().to_str(generated_subuser);
  std::string rand_suffix;

  // 缓冲区比随机后缀多一个字节，用于字符串终止符。
  int sub_buf_size = RAND_SUBUSER_LEN + 1;
  char sub_buf[RAND_SUBUSER_LEN + 1];

  // 随机部分使用大写字母和数字。
  gen_rand_alphanumeric_upper(g_ceph_context, sub_buf, sub_buf_size);

  rand_suffix = sub_buf;
  // 后缀为空时不覆盖请求内的子用户名。
  if (rand_suffix.empty())
    return "";

  // 结果直接拼接到用户标识后，同时留在请求中供后续操作使用。
  generated_subuser.append(rand_suffix);
  subuser = generated_subuser;

  return generated_subuser;
}

/*
 * Do a fairly exhaustive search for an existing key matching the parameters
 * given. Also handles the case where no key type was specified and updates
 * the operation state if needed.
 */

// 只查当前用户的内存副本，跨用户冲突另由驱动查询。
bool RGWAccessKeyPool::check_existing_key(RGWUserAdminOpState& op_state)
{
  bool existing_key = false;

  int key_type = op_state.get_key_type();
  std::string kid = op_state.get_access_key();
  std::map<std::string, RGWAccessKey>::iterator kiter;
  // 同时准备显式访问标识和由子用户名推导的 Swift 登录名。
  std::string swift_kid = op_state.build_default_swift_kid();

  RGWUserInfo dup_info;

  // 两者都为空时直接返回，未执行末尾的存在标记回写。
  if (kid.empty() && swift_kid.empty())
    return false;

  switch (key_type) {
  case KEY_TYPE_SWIFT:
    // 指定 Swift 时以组合名为准，即使请求另传了访问标识。
    kiter = swift_keys->find(swift_kid);

    existing_key = (kiter != swift_keys->end());
    // 命中后把规范登录名写回，删除时可直接按它定位。
    if (existing_key)
      op_state.set_access_key(swift_kid);

    break;
  case KEY_TYPE_S3:
    // 指定 S3 时不回退到同名 Swift 凭据。
    kiter = access_keys->find(kid);
    existing_key = (kiter != access_keys->end());

    break;
  default:
    // 未识别的类型先尝试 S3，命中后固定后续操作的类型。
    kiter = access_keys->find(kid);

    existing_key = (kiter != access_keys->end());
    if (existing_key) {
      op_state.set_key_type(KEY_TYPE_S3);
      break;
    }

    // 再把原始输入当作完整的 Swift 登录名查找。
    kiter = swift_keys->find(kid);

    existing_key = (kiter != swift_keys->end());
    if (existing_key) {
      op_state.set_key_type(KEY_TYPE_SWIFT);
      break;
    }

    // handle the case where the access key was not provided in user:key format
    // 无法推导组合名时不再尝试第三次查找。
    if (swift_kid.empty())
      return false;

    // 最后尝试从用户和子用户名构造的登录名。
    kiter = swift_keys->find(swift_kid);

    existing_key = (kiter != swift_keys->end());
    // 命中推导值时需同时修正标识与协议。
    if (existing_key) {
      op_state.set_access_key(swift_kid);
      op_state.set_key_type(KEY_TYPE_SWIFT);
    }
  }

  // 正常走完查找后，增删分支共享这次命中结果。
  op_state.set_existing_key(existing_key);

  return existing_key;
}

// 为增加和删除统一解析密钥类型并记录本用户是否已有该键。
int RGWAccessKeyPool::check_op(RGWUserAdminOpState& op_state,
     std::string *err_msg)
{
  RGWUserInfo dup_info;

  // 只有已加载或已组装的资料才能接收密钥修改。
  if (!op_state.is_populated()) {
    set_err_msg(err_msg, "user info was not populated");
    return -EINVAL;
  }

  // 初始化未授权该用户使用密钥时拒绝操作。
  if (!keys_allowed) {
    set_err_msg(err_msg, "keys not allowed for this user");
    return -EACCES;
  }

  int32_t key_type = op_state.get_key_type();

  // if a key type wasn't specified
  // 负值表示尚未选协议，有子用户时默认 Swift，否则默认 S3。
  if (key_type < 0) {
      if (op_state.has_subuser()) {
        key_type = KEY_TYPE_SWIFT;
      } else {
        key_type = KEY_TYPE_S3;
      }
  }

  // 将默认选择回写，以便执行和响应阶段使用同一张表。
  op_state.set_key_type(key_type);

  /* see if the access key was specified */
  // S3 只有在请求自动生成标识时才允许省略访问标识。
  if (key_type == KEY_TYPE_S3 && !op_state.will_gen_access() && 
      op_state.get_access_key().empty()) {
    set_err_msg(err_msg, "empty access key");
    return -ERR_INVALID_ACCESS_KEY;
  }

  // don't check for secret key because we may be doing a removal

  // 命中还会置位独立的冲突标记，供后续创建子用户检查。
  if (check_existing_key(op_state)) {
    op_state.set_access_key_exist();
  }
  return 0;
}

// Generate a new random key
// 补齐新凭据并插入用户内存表，真正保存由外层决定。
int RGWAccessKeyPool::generate_key(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state,
				   optional_yield y, std::string *err_msg)
{
  std::string id;
  std::string key;

  RGWAccessKey new_key;
  std::unique_ptr<rgw::sal::User> duplicate_check;

  int key_type = op_state.get_key_type();
  bool gen_access = op_state.will_gen_access();
  bool gen_secret = op_state.will_gen_secret();

  // 未成功绑定密钥池时不可向用户添加凭据。
  if (!keys_allowed) {
    set_err_msg(err_msg, "access keys not allowed for this user");
    return -EACCES;
  }

  // 已知键应走修改分支，不能在这里重复创建。
  if (op_state.has_existing_key()) {
    set_err_msg(err_msg, "cannot create existing key");
    return -ERR_KEY_EXIST;
  }

  // 只在不生成访问标识时采用请求传入的值。
  if (!gen_access) {
    id = op_state.get_access_key();
  }

  // 显式标识还要跨用户查重，这两处只把查询成功视为冲突。
  if (!id.empty()) {
    switch (key_type) {
    case KEY_TYPE_SWIFT:
      // 按 Swift 登录名查找已有归属。
      if (driver->get_user_by_swift(dpp, id, y, &duplicate_check) >= 0) {
        set_err_msg(err_msg, "existing swift key in RGW system:" + id);
        return -ERR_KEY_EXIST;
      }
      break;
    case KEY_TYPE_S3:
      // 按 S3 访问标识查找已有归属。
      if (driver->get_user_by_access_key(dpp, id, y, &duplicate_check) >= 0) {
        set_err_msg(err_msg, "existing S3 key in RGW system:" + id);
        return -ERR_KEY_EXIST;
      }
    }
  }

  //key's subuser
  // 同一请求可以同时携带用户和子用户信息。
  if (op_state.has_subuser()) {
    //create user and subuser at the same time, user's s3 key should not be set this
    // 上下文默认的 S3 密钥归主用户，显式类型或 Swift 才绑定子用户。
    if (!op_state.key_type_setbycontext || (key_type == KEY_TYPE_SWIFT)) {
      new_key.subuser = op_state.get_subuser();
    }
  }

  //Secret key
  // 不生成秘密值时必须由请求提供非空值。
  if (!gen_secret) {
    if (op_state.get_secret_key().empty()) {
      set_err_msg(err_msg, "empty secret key");
      return -ERR_INVALID_SECRET_KEY;
    }

    key = op_state.get_secret_key();
  } else {
    // 用网关随机源补齐秘密值，独立于访问标识的生成选择。
    rgw_generate_secret_key(dpp->get_cct(), key);
  }

  // Generate the access key
  // 只有 S3 随机生成访问标识，生成器负责重新选择已占用的候选值。
  if (key_type == KEY_TYPE_S3 && gen_access) {
    int r = rgw_generate_access_key(dpp, y, driver, id);
    // 将生成或查重失败统一映射为无效访问标识。
    if (r < 0) {
      set_err_msg(err_msg, "failed to generate s3 access key");
      return -ERR_INVALID_ACCESS_KEY;
    }
  }

  // Swift 最终使用组合名，覆盖先前取得的显式标识。
  if (key_type == KEY_TYPE_SWIFT) {
    id = op_state.build_default_swift_kid();
    // 缺少用户或子用户名时拒绝插入空键。
    if (id.empty()) {
      set_err_msg(err_msg, "empty swift access key");
      return -ERR_INVALID_ACCESS_KEY;
    }

    // check that the access key doesn't exist
    // 按最终组合名再查一次，先前检查的输入可能与它不同。
    if (driver->get_user_by_swift(dpp, id, y, &duplicate_check) >= 0) {
      set_err_msg(err_msg, "cannot create existing swift key");
      return -ERR_KEY_EXIST;
    }
  }

  // finally create the new key
  // 记录内的标识与映射键保持一致。
  new_key.id = id;
  new_key.key = key;

  // 优先沿用请求携带的创建时间，否则取本地实时时钟。
  if (op_state.create_date) {
    new_key.create_date = *op_state.create_date;
  } else {
    new_key.create_date = ceph::real_clock::now();
  }

  // 新凭据沿用默认启用状态，只有修改已有凭据时才读取 access_key_active。
  if (key_type == KEY_TYPE_S3) {
    access_keys->emplace(id, new_key);
  } else if (key_type == KEY_TYPE_SWIFT) {
    swift_keys->emplace(id, new_key);
  }

  return 0;
}

// modify an existing key
// 按协议重建或复制已有凭据，再应用本次提供的修改。
int RGWAccessKeyPool::modify_key(RGWUserAdminOpState& op_state, std::string *err_msg)
{
  std::string id;
  std::string key = op_state.get_secret_key();
  int key_type = op_state.get_key_type();

  switch (key_type) {
  case KEY_TYPE_S3:
    // S3 修改必须明确指出待替换的访问标识。
    id = op_state.get_access_key();
    if (id.empty()) {
      set_err_msg(err_msg, "no access key specified");
      return -ERR_INVALID_ACCESS_KEY;
    }
    break;
  case KEY_TYPE_SWIFT:
    // Swift 修改从子用户名重新构造键，不能仅靠单独的访问标识。
    id = op_state.build_default_swift_kid();
    if (id.empty()) {
      set_err_msg(err_msg, "no subuser specified");
      return -EINVAL;
    }
    break;
  default:
    // 未识别的协议无法确定写回哪张表。
    set_err_msg(err_msg, "invalid key type");
    return -ERR_INVALID_KEY_TYPE;
  }

  // 预查未命中时拒绝把修改变成创建。
  if (!op_state.has_existing_key()) {
    set_err_msg(err_msg, "key does not exist");
    return -ERR_INVALID_ACCESS_KEY;
  }

  RGWAccessKey modify_key;
  map<std::string, RGWAccessKey>::iterator kiter;
  // Swift 从默认启用的空记录重建，未传入的秘密值和创建时间都不会从旧记录继承。
  if (key_type == KEY_TYPE_SWIFT) {
    modify_key.id = id;
    modify_key.subuser = op_state.get_subuser();
  } else if (key_type == KEY_TYPE_S3) {
    // S3 命中后先复制旧记录，未修改的字段得以保留。
    kiter = access_keys->find(id);
    if (kiter != access_keys->end()) {
      modify_key = kiter->second;
    }
  }

  // 请求重新生成时以随机秘密值覆盖传入值。
  if (op_state.will_gen_secret()) {
    char secret_key_buf[SECRET_KEY_LEN + 1];
    int key_buf_size = sizeof(secret_key_buf);
    // 传入包含终止符空间的缓冲区长度。
    gen_rand_alphanumeric_plain(g_ceph_context, secret_key_buf, key_buf_size);
    key = secret_key_buf;
  }

  // 空输入不赋值，只有已复制旧记录的分支能据此保留旧秘密值。
  if (!key.empty()) {
    // update the access key with the new secret key
    modify_key.key = key;
  }
  // 判断可选值是否存在，显式传入假也会停用凭据。
  if (op_state.access_key_active) {
    modify_key.active = *op_state.access_key_active;
  }
  // 仅在请求提供时间时覆盖当前记录的创建时间。
  if (op_state.create_date) {
    modify_key.create_date = *op_state.create_date;
  }

  // 将组装好的整条凭据覆盖到所选协议表。
  if (key_type == KEY_TYPE_S3) {
    (*access_keys)[id] = modify_key;
  } else if (key_type == KEY_TYPE_SWIFT) {
    (*swift_keys)[id] = modify_key;
  }

  return 0;
}

// 增加接口根据预查结果选择新建或更新。
int RGWAccessKeyPool::execute_add(const DoutPrefixProvider *dpp, 
                                  RGWUserAdminOpState& op_state,
				  std::string *err_msg, bool defer_user_update,
				  optional_yield y)
{
  int ret = 0;

  std::string subprocess_msg;
  int key_op = GENERATE_KEY;

  // set the op
  // 当前用户已持有此键时转为修改，避免重复插入。
  if (op_state.has_existing_key())
    key_op = MODIFY_KEY;

  switch (key_op) {
  case GENERATE_KEY:
    // 新键需要完成跨用户查重和缺失字段生成。
    ret = generate_key(dpp, op_state, y, &subprocess_msg);
    break;
  case MODIFY_KEY:
    // 已有键沿用其访问标识，只修改凭据记录。
    ret = modify_key(op_state, &subprocess_msg);
    break;
  }

  // 凭据组装失败时保留具体原因并跳过用户写入。
  if (ret < 0) {
    set_err_msg(err_msg, subprocess_msg);
    return ret;
  }

  // store the updated info
  // 延后保存只改请求内的密钥表，不会排队写入，外层还须调用用户更新接口。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  // 保存失败直接上报，内存表的修改不会在此撤销。
  if (ret < 0)
    return ret;

  return 0;
}

// 独立添加密钥时要求本次调用完成用户保存。
int RGWAccessKeyPool::add(const DoutPrefixProvider *dpp, 
                          RGWUserAdminOpState& op_state, optional_yield y,
			  std::string *err_msg)
{
  return add(dpp, op_state, err_msg, false, y);
}

// 内部入口允许用户或子用户操作合并保存凭据。
int RGWAccessKeyPool::add(const DoutPrefixProvider *dpp, 
                          RGWUserAdminOpState& op_state, std::string *err_msg,
			  bool defer_user_update, optional_yield y)
{
  int ret;
  std::string subprocess_msg;

  // 先解析协议并查找旧键，参数错误在改表前返回。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse request, " + subprocess_msg);
    return ret;
  }

  // 将是否延后保存传到执行层，并区分执行错误与参数错误。
  ret = execute_add(dpp, op_state, &subprocess_msg, defer_user_update, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to add access key, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 从指定协议表中删除一条已确认存在的凭据。
int RGWAccessKeyPool::execute_remove(const DoutPrefixProvider *dpp, 
                                     RGWUserAdminOpState& op_state,
				     std::string *err_msg,
				     bool defer_user_update,
				     optional_yield y)
{
  int ret = 0;

  int key_type = op_state.get_key_type();
  std::string id = op_state.get_access_key();
  map<std::string, RGWAccessKey>::iterator kiter;
  map<std::string, RGWAccessKey> *keys_map;

  // 预查未命中按无效访问标识返回，不视为幂等删除。
  if (!op_state.has_existing_key()) {
    set_err_msg(err_msg, "unable to find access key,  with key type: " +
                             key_type_to_str(key_type));
    return -ERR_INVALID_ACCESS_KEY;
  }

  // 根据预查确定的类型选择容器，未知类型直接失败。
  if (key_type == KEY_TYPE_S3) {
    keys_map = access_keys;
  } else if (key_type == KEY_TYPE_SWIFT) {
    keys_map = swift_keys;
  } else {
    keys_map = NULL;
    set_err_msg(err_msg, "invalid access key");
    return -ERR_INVALID_ACCESS_KEY;
  }

  // 在实际擦除前按回写的标识复查，防止使用无效迭代器。
  kiter = keys_map->find(id);
  if (kiter == keys_map->end()) {
    set_err_msg(err_msg, "key not found");
    return -ERR_INVALID_ACCESS_KEY;
  }

  // 先改内存表，反查索引由用户存储服务根据新旧资料维护。
  keys_map->erase(kiter);

  // 独立删除要等用户更新返回，延后保存时仅完成内存修改。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 对外删除接口不推迟用户保存。
int RGWAccessKeyPool::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
			     std::string *err_msg)
{
  return remove(dpp, op_state, err_msg, false, y);
}

// 先定位凭据，再按调用方要求选择保存时机。
int RGWAccessKeyPool::remove(const DoutPrefixProvider *dpp, 
                             RGWUserAdminOpState& op_state,
			     std::string *err_msg, bool defer_user_update,
			     optional_yield y)
{
  int ret;

  std::string subprocess_msg;

  // 复用增删检查，删除无需提供秘密值。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse request, " + subprocess_msg);
    return ret;
  }

  // 执行阶段的查找或写回错误附带删除上下文返回。
  ret = execute_remove(dpp, op_state, &subprocess_msg, defer_user_update, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to remove access key, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// remove all keys associated with a subuser
// 从父用户的两种凭据表中清除指定子用户的所有关联。
int RGWAccessKeyPool::remove_subuser_keys(const DoutPrefixProvider *dpp, 
                                          RGWUserAdminOpState& op_state,
					  std::string *err_msg,
					  bool defer_user_update,
					  optional_yield y)
{
  int ret = 0;

  // 缺少用户资料时无法安全定位关联键。
  if (!op_state.is_populated()) {
    set_err_msg(err_msg, "user info was not populated");
    return -EINVAL;
  }

  // 未指定子用户时不能按空名称匹配主用户凭据。
  if (!op_state.has_subuser()) {
    set_err_msg(err_msg, "no subuser specified");
    return -EINVAL;
  }

  // 构造唯一的 Swift 登录名，失败则两张表都不改。
  std::string swift_kid = op_state.build_default_swift_kid();
  if (swift_kid.empty()) {
    set_err_msg(err_msg, "empty swift access key");
    return -EINVAL;
  }

  map<std::string, RGWAccessKey>::iterator kiter;
  map<std::string, RGWAccessKey> *keys_map;

  // a subuser can have at most one swift key
  keys_map = swift_keys;
  // Swift 只需定位一个组合键，未命中仍继续检查 S3。
  kiter = keys_map->find(swift_kid);
  if (kiter != keys_map->end()) {
    keys_map->erase(kiter);
  }

  // a subuser may have multiple s3 key pairs
  std::string subuser_str = op_state.get_subuser();
  keys_map = access_keys;
  // 复制用户资料作为遍历快照，删除原表元素不会使快照迭代器失效。
  RGWUserInfo user_info = op_state.get_user_info();
  auto user_kiter = user_info.access_keys.begin();
  // 遍历全部 S3 凭据，同一子用户可拥有多个访问标识。
  for (; user_kiter != user_info.access_keys.end(); ++user_kiter) {
    // 仅凭据记录中的子用户名相符才从原表按标识删除。
    if (user_kiter->second.subuser == subuser_str) {
      kiter = keys_map->find(user_kiter->first);
      if (kiter != keys_map->end()) {
        keys_map->erase(kiter);
      }
    }
  }

  // 子用户删除会推迟保存，让凭据和子用户记录一并写回。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 子用户池借用父用户，保存时通过父用户提交整份资料。
RGWSubUserPool::RGWSubUserPool(RGWUser *usr)
{
  // 空父指针使池保持未绑定状态。
  if (!usr) {
    return;
  }

  user = usr;

  subusers_allowed = true;
  driver = user->get_driver();
}

// 验证请求身份后绑定当前用户的子用户表。
int RGWSubUserPool::init(RGWUserAdminOpState& op_state)
{
  // 初始化尚未完成时关闭子用户操作并报告参数错误。
  if (!op_state.is_initialized()) {
    subusers_allowed = false;
    return -EINVAL;
  }

  const rgw_user& uid = op_state.get_user_id();
  // 匿名身份不允许建立子用户，返回访问拒绝。
  if (uid == rgw_user(RGW_USER_ANON_ID)) {
    subusers_allowed = false;
    return -EACCES;
  }

  // 借用请求内的映射，绑定失败时不能继续操作。
  subuser_map = op_state.get_subusers();
  if (subuser_map == NULL) {
    subusers_allowed = false;
    return -EINVAL;
  }

  subusers_allowed = true;

  return 0;
}

// 只在已绑定的表里按短名判断子用户是否存在。
bool RGWSubUserPool::exists(std::string subuser)
{
  // 空短名不会被视为已有子用户。
  if (subuser.empty())
    return false;

  // 尚未绑定时按未命中返回，避免解引用空指针。
  if (!subuser_map)
    return false;

  // 命中当前用户的短名即可，无需再查存储。
  if (subuser_map->count(subuser))
    return true;

  return false;
}

// 核对子用户参数，补齐默认凭据协议并缓存短名查找结果。
int RGWSubUserPool::check_op(RGWUserAdminOpState& op_state,
        std::string *err_msg)
{
  bool existing = false;
  std::string subuser = op_state.get_subuser();

  // 父用户资料未就绪时没有可修改的子用户集合。
  if (!op_state.is_populated()) {
    set_err_msg(err_msg, "user info was not populated");
    return -EINVAL;
  }

  // 池被禁用时与参数缺失区分，返回访问拒绝。
  if (!subusers_allowed) {
    set_err_msg(err_msg, "subusers not allowed for this user");
    return -EACCES;
  }

  // 允许生成名称时放过空输入，此处本身不生成名称。
  if (subuser.empty() && !op_state.will_gen_subuser()) {
    set_err_msg(err_msg, "empty subuser name");
    return -EINVAL;
  }

  // 非法权限掩码与明确不给权限的零值不同。
  if (op_state.get_subuser_perm() == RGW_PERM_INVALID) {
    set_err_msg(err_msg, "invalid subuser access");
    return -EINVAL;
  }

  //set key type when it not set or set by context
  // 允许子用户上下文把父用户推导的默认 S3 改为 Swift，保留显式选择。
  if ((op_state.get_key_type() < 0) || op_state.key_type_setbycontext) {
    op_state.set_key_type(KEY_TYPE_SWIFT);
    op_state.key_type_setbycontext = true;
  }

  // check if the subuser exists
  // 非空短名才查表，结果供修改和删除判断。
  if (!subuser.empty())
    existing = exists(subuser);

  op_state.set_existing_subuser(existing);

  return 0;
}

// 先准备关联凭据，再把子用户记录加入父用户资料。
int RGWSubUserPool::execute_add(const DoutPrefixProvider *dpp, 
                                RGWUserAdminOpState& op_state,
				std::string *err_msg, bool defer_user_update,
				optional_yield y)
{
  int ret = 0;
  std::string subprocess_msg;

  RGWSubUser subuser;
  std::pair<std::string, RGWSubUser> subuser_pair;
  std::string subuser_str = op_state.get_subuser();

  // 子用户表以短名为键，不使用带用户前缀的 Swift 登录名。
  subuser_pair.first = subuser_str;

  // assumes key should be created
  // 只有请求包含密钥操作才进入凭据池。
  if (op_state.has_key_op()) {
    // 推迟写回，避免子用户记录尚未加入就单独保存凭据。
    ret = user->keys.add(dpp, op_state, &subprocess_msg, true, y);
    // 凭据失败时不插入子用户。
    if (ret < 0) {
      set_err_msg(err_msg, "unable to create subuser key, " + subprocess_msg);
      return ret;
    }
  }

  // create the subuser
  subuser.name = subuser_str;

  // 省略权限时沿用新记录的默认权限。
  if (op_state.has_subuser_perm())
    subuser.perm_mask = op_state.get_subuser_perm();

  // insert the subuser into user info
  subuser_pair.second = subuser;
  // 同名插入不会替换原记录，这里没有检查插入结果。
  subuser_map->insert(subuser_pair);

  // attempt to save the subuser
  // 独立创建时一次保存子用户及刚才修改的凭据。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 管理接口单独创建子用户，返回前请求写回父用户。
int RGWSubUserPool::add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
			std::string *err_msg)
{
  return add(dpp, op_state, err_msg, false, y);
}

// 为子用户补齐缺少的凭据参数后再执行插入。
int RGWSubUserPool::add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_user_update, optional_yield y)
{
  std::string subprocess_msg;
  int ret;
  // 先记住校验前的协议，下面据此决定是否生成 S3 标识。
  int32_t key_type = op_state.get_key_type();

  // 参数检查会设置上下文默认协议和子用户存在标记。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse request, " + subprocess_msg);
    return ret;
  }

  // 此处拒绝此前标记为已有的密钥，检查对象是凭据而非短名。
  if (op_state.get_access_key_exist()) {
    set_err_msg(err_msg, "cannot create existing key");
    return -ERR_KEY_EXIST;
  }

  // 原类型为 S3 且未传标识时启用随机生成。
  if (key_type == KEY_TYPE_S3 && op_state.get_access_key().empty()) {
    op_state.set_gen_access();
  }

  // 没有秘密值时自动开启密钥操作并生成秘密值。
  if (op_state.get_secret_key().empty()) {
    op_state.set_gen_secret();
  }

  // 凭据与子用户共用外层指定的保存时机。
  ret = execute_add(dpp, op_state, &subprocess_msg, defer_user_update, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to create subuser, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 删除子用户时一并尝试清理其 Swift 和 S3 凭据。
int RGWSubUserPool::execute_remove(const DoutPrefixProvider *dpp, 
                                   RGWUserAdminOpState& op_state,
				   std::string *err_msg, bool defer_user_update,
				   optional_yield y)
{
  int ret = 0;
  std::string subprocess_msg;

  std::string subuser_str = op_state.get_subuser();

  map<std::string, RGWSubUser>::iterator siter;
  // 用当前短名取得待删除位置，未命中则保留其他记录。
  siter = subuser_map->find(subuser_str);
  if (siter == subuser_map->end()){
    set_err_msg(err_msg, "subuser not found: " + subuser_str);
    return -ERR_NO_SUCH_SUBUSER;
  }
  // 还要求预查已确认存在，两处失败都返回子用户不存在。
  if (!op_state.has_existing_subuser()) {
    set_err_msg(err_msg, "subuser not found: " + subuser_str);
    return -ERR_NO_SUCH_SUBUSER;
  }

  // always purge all associate keys
  // 无条件请求清理关联密钥并延后保存，这里未检查清理返回码。
  user->keys.remove_subuser_keys(dpp, op_state, &subprocess_msg, true, y);

  // remove the subuser from the user info
  // 凭据清理返回后从父用户映射移除短名。
  subuser_map->erase(siter);

  // attempt to save the subuser
  // 非延后模式只提交一次，返回值反映父用户写入结果。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 独立移除子用户时同时保存父用户。
int RGWSubUserPool::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
			   std::string *err_msg)
{
  return remove(dpp, op_state, err_msg, false, y);
}

// 删除入口将参数检查错误与实际移除错误分开报告。
int RGWSubUserPool::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
			   bool defer_user_update, optional_yield y)
{
  std::string subprocess_msg;
  int ret;

  // 先确认父用户可用并记下目标短名是否存在。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse request, " + subprocess_msg);
    return ret;
  }

  // 由执行层清理关联凭据并决定是否立即保存。
  ret = execute_remove(dpp, op_state, &subprocess_msg, defer_user_update, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to remove subuser, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 以既有子用户记录为基础选择性修改权限和凭据。
int RGWSubUserPool::execute_modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_user_update, optional_yield y)
{
  int ret = 0;
  std::string subprocess_msg;
  std::map<std::string, RGWSubUser>::iterator siter;
  std::pair<std::string, RGWSubUser> subuser_pair;

  std::string subuser_str = op_state.get_subuser();
  RGWSubUser subuser;

  // 未命中时不允许通过修改接口创建子用户。
  if (!op_state.has_existing_subuser()) {
    set_err_msg(err_msg, "subuser does not exist");
    return -ERR_NO_SUCH_SUBUSER;
  }

  subuser_pair.first = subuser_str;

  // 依赖预查命中，从同一张表复制原权限。
  siter = subuser_map->find(subuser_str);
  subuser = siter->second;

  // 只改权限时跳过凭据操作。
  if (op_state.has_key_op()) {
    // 先在父用户内存中增加或更新凭据，失败则不替换子用户。
    ret = user->keys.add(dpp, op_state, &subprocess_msg, true, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to create subuser keys, " + subprocess_msg);
      return ret;
    }
  }

  // 显式权限可覆盖为零，省略则保留原值。
  if (op_state.has_subuser_perm())
    subuser.perm_mask = op_state.get_subuser_perm();

  subuser_pair.second = subuser;

  // 用同一短名替换旧记录，保留未改动字段。
  subuser_map->erase(siter);
  subuser_map->insert(subuser_pair);

  // attempt to save the subuser
  // 立即保存时把权限和密钥变更合并到一次用户更新。
  if (!defer_user_update)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 对外修改接口等待父用户保存结果。
int RGWSubUserPool::modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg)
{
  return RGWSubUserPool::modify(dpp, op_state, y, err_msg, false);
}

// 内部修改入口允许把父用户写入交给外层。
int RGWSubUserPool::modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg, bool defer_user_update)
{
  std::string subprocess_msg;
  int ret;

  RGWSubUser subuser;

  // 校验权限并记录短名命中状态，供执行层取旧值。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse request, " + subprocess_msg);
    return ret;
  }

  // 传递保存选项，失败时补充子用户修改上下文。
  ret = execute_modify(dpp, op_state, &subprocess_msg, defer_user_update, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to modify subuser, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 管理能力池借用父用户以便写回权限变更。
RGWUserCapPool::RGWUserCapPool(RGWUser *usr)
{
  // 没有父用户时保留禁用状态。
  if (!usr) {
    return;
  }
  user = usr;
  caps_allowed = true;
}

// 将能力操作绑定到请求内的用户管理权限集合。
int RGWUserCapPool::init(RGWUserAdminOpState& op_state)
{
  // 用户查找尚未执行时拒绝绑定。
  if (!op_state.is_initialized()) {
    caps_allowed = false;
    return -EINVAL;
  }

  const rgw_user& uid = op_state.get_user_id();
  // 匿名用户不允许增删管理能力。
  if (uid == rgw_user(RGW_USER_ANON_ID)) {
    caps_allowed = false;
    return -EACCES;
  }

  // 获取实际权限集合，缺少目标时报告能力无效。
  caps = op_state.get_caps_obj();
  if (!caps) {
    caps_allowed = false;
    return -ERR_INVALID_CAP;
  }

  caps_allowed = true;

  return 0;
}

// 独立授权在返回前提交用户更新。
int RGWUserCapPool::add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
			std::string *err_msg)
{
  return add(dpp, op_state, err_msg, false, y);
}

// 将请求中的能力描述合并进已有管理权限。
int RGWUserCapPool::add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
			bool defer_save, optional_yield y)
{
  int ret = 0;
  std::string caps_str = op_state.get_caps();

  // 用户资料未就绪时无法保留已有授权。
  if (!op_state.is_populated()) {
    set_err_msg(err_msg, "user info was not populated");
    return -EINVAL;
  }

  // 已禁用的能力池不能通过传入合法描述绕过限制。
  if (!caps_allowed) {
    set_err_msg(err_msg, "caps not allowed for this user");
    return -EACCES;
  }

  // 空描述没有可授予的能力，返回能力参数错误。
  if (caps_str.empty()) {
    set_err_msg(err_msg, "empty user caps");
    return -ERR_INVALID_CAP;
  }

  // 由权限集合解析描述并增加相应权限位。
  int r = caps->add_from_string(caps_str);
  // 解析失败时向上传递原错误，不调用用户保存。
  if (r < 0) {
    set_err_msg(err_msg, "unable to add caps: " + caps_str);
    return r;
  }

  // 创建用户时延后保存，独立授权则立即写回。
  if (!defer_save)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 独立撤销能力时要求写回变更后的用户资料。
int RGWUserCapPool::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
			   std::string *err_msg)
{
  return remove(dpp, op_state, err_msg, false, y);
}

// 按请求描述从用户的管理权限中撤销指定能力。
int RGWUserCapPool::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
			   bool defer_save, optional_yield y)
{
  int ret = 0;

  std::string caps_str = op_state.get_caps();

  // 没有可用的用户资料时拒绝撤权。
  if (!op_state.is_populated()) {
    set_err_msg(err_msg, "user info was not populated");
    return -EINVAL;
  }

  // 匿名等受限身份在解析能力前就会被拒绝。
  if (!caps_allowed) {
    set_err_msg(err_msg, "caps not allowed for this user");
    return -EACCES;
  }

  // 空描述不能用来清空全部能力。
  if (caps_str.empty()) {
    set_err_msg(err_msg, "empty user caps");
    return -ERR_INVALID_CAP;
  }

  // 由能力集合解析要撤销的权限，失败时跳过保存。
  int r = caps->remove_from_string(caps_str);
  if (r < 0) {
    set_err_msg(err_msg, "unable to remove caps: " + caps_str);
    return r;
  }

  // 根据外层约定决定是否立即持久化剩余权限。
  if (!defer_save)
    ret = user->update(dpp, op_state, err_msg, y);

  if (ret < 0)
    return ret;

  return 0;
}

// 三个成员池共享这个用户对象，初始资料只作占位。
RGWUser::RGWUser() : caps(this), keys(this), subusers(this)
{
  init_default();
}

// 完整初始化依次重置快照、接入驱动、查找用户并绑定成员。
int RGWUser::init(const DoutPrefixProvider *dpp, rgw::sal::Driver* _driver,
		  RGWUserAdminOpState& op_state, optional_yield y)
{
  // 清除上次操作留下的快照有效标记。
  init_default();
  // 驱动初始化失败时不能继续查找用户。
  int ret = init_storage(_driver);
  if (ret < 0)
    return ret;

  // 按请求提供的身份线索填充用户和版本。
  ret = init(dpp, op_state, y);
  if (ret < 0)
    return ret;

  return 0;
}

// 把本地身份恢复为匿名占位，并使旧快照失效。
void RGWUser::init_default()
{
  // use anonymous user info as a placeholder
  // 匿名资料用于初始状态，不能据此认定读到了用户。
  rgw_get_anon_user(old_info);
  user_id = RGW_USER_ANON_ID;

  clear_populated();
}

// 接入存储驱动并重建依赖父用户的操作池。
int RGWUser::init_storage(rgw::sal::Driver* _driver)
{
  // 空驱动无法提供用户查询和保存接口。
  if (!_driver) {
    return -EINVAL;
  }

  driver = _driver;

  // 切换驱动后不能沿用原存储上的有效快照。
  clear_populated();

  /* API wrappers */
  // 重新构造后密钥池可取得当前驱动，具体映射仍待绑定。
  keys = RGWAccessKeyPool(this);
  caps = RGWUserCapPool(this);
  subusers = RGWSubUserPool(this);

  return 0;
}

// 按标识、唯一邮箱和凭据顺序查找用户，未命中也可为创建操作初始化。
int RGWUser::init(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y)
{
  bool found = false;
  std::string swift_user;
  // 在反查改写请求资料之前保留请求中的目标身份。
  user_id = op_state.get_user_id();
  std::string user_email = op_state.get_user_email();
  std::string access_key = op_state.get_access_key();
  std::string subuser = op_state.get_subuser();

  int key_type = op_state.get_key_type();
  // 显式 Swift 标识只用于 Swift 查询，避免再走 S3 反查。
  if (key_type == KEY_TYPE_SWIFT) {
    swift_user = op_state.get_access_key();
    access_key.clear();
  }

  std::unique_ptr<rgw::sal::User> user;

  // 本轮查找开始时旧快照不再有效。
  clear_populated();

  // 缺少用户标识时尝试从尚带前缀的子用户名恢复。
  if (user_id.empty() && !subuser.empty()) {
    size_t pos = subuser.find(':');
    // 仅在存在分隔符时回填父用户标识。
    if (pos != string::npos) {
      user_id = subuser.substr(0, pos);
      op_state.set_user_id(user_id);
    }
  }

  // 跳过空标识和匿名占位，优先直接加载指定用户。
  if (!user_id.empty() && user_id != rgw_user(RGW_USER_ANON_ID)) {
    // 驱动先构造句柄，随后加载才能判断是否命中。
    user = driver->get_user(user_id);
    // 这里将所有负返回值都折算为未命中，后续仍可能尝试其他索引。
    found = (user->load_user(dpp, y) >= 0);
    op_state.found_by_uid = found;
  }
  // 只有配置要求邮箱唯一时才用邮箱反查用户。
  if (driver->ctx()->_conf.get_val<bool>("rgw_user_unique_email")) {
    // 已按标识命中时不再用邮箱切换目标。
    if (!user_email.empty() && !found) {
      found = (driver->get_user_by_email(dpp, user_email, y, &user) >= 0);
      op_state.found_by_email = found;
    }
  }
  // 前面未命中时按 Swift 登录名反查，并记录密钥冲突来源。
  if (!swift_user.empty() && !found) {
    found = (driver->get_user_by_swift(dpp, swift_user, y, &user) >= 0);
    op_state.found_by_key = found;
  }
  // 最后尝试 S3 访问标识，查询结果同样折算为布尔值。
  if (!access_key.empty() && !found) {
    found = (driver->get_user_by_access_key(dpp, access_key, y, &user) >= 0);
    op_state.found_by_key = found;
  }
  
  // 是否找到存量用户与初始化是否完成分开记录。
  op_state.set_existing_user(found);
  if (found) {
    // 把临时句柄的属性和用户资料复制到请求持有的长期句柄。
    op_state.set_attrs(user->get_attrs());
    op_state.set_user_info(user->get_info());
    op_state.set_populated();
    // 请求和 SAL 句柄都保留读到的版本，后续更新可据此检查冲突。
    op_state.objv = user->get_version_tracker();
    op_state.set_user_version_tracker(user->get_version_tracker());

    // 单独保存修改前的资料，供服务层比较索引变化。
    old_info = user->get_info();
    set_populated();

    // 只补全空标识，非空输入保留给后面的身份一致性检查。
    if (user_id.empty()) {
      user_id = user->get_id();
    }
  }
  // 未命中时也标记已初始化，允许创建流程继续。
  op_state.set_initialized();

  // this may have been called by a helper object
  // 将各池绑定到请求副本，绑定失败仍会使初始化返回错误。
  int ret = init_members(op_state);
  if (ret < 0)
    return ret;

  return 0;
}

// 依次绑定三个成员池，遇到首个失败便停止。
int RGWUser::init_members(RGWUserAdminOpState& op_state)
{
  int ret = 0;

  // 先检查身份是否允许管理密钥。
  ret = keys.init(op_state);
  if (ret < 0)
    return ret;

  // 绑定子用户表，使关联密钥与权限修改作用于同一用户。
  ret = subusers.init(op_state);
  if (ret < 0)
    return ret;

  // 最后取得该用户的管理能力集合。
  ret = caps.init(op_state);
  if (ret < 0)
    return ret;

  return 0;
}

// 将请求中累积的修改交给 SAL 保存，成功后才推进本地快照。
int RGWUser::update(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
		    optional_yield y)
{
  int ret;
  std::string subprocess_msg;
  // 借用请求持有的句柄，其属性和版本随用户资料一起交给驱动。
  rgw::sal::User* user = op_state.get_user();

  // 没有存储驱动时不能把内存修改视作保存成功。
  if (!driver) {
    set_err_msg(err_msg, "couldn't initialize storage");
    return -EINVAL;
  }

  // if op_state.op_access_keys is not empty most recent keys have been fetched from master zone
  // 主区域返回非空 S3 表时整表替换本地结果，空表不会触发替换。
  if(!op_state.op_access_keys.empty()) {
    auto user_access_keys = op_state.get_access_keys();
    *(user_access_keys) = op_state.op_access_keys;
  }

  // 有旧快照才传指针，RADOS 据此比较索引，DAOS 读到已有用户时还会回填旧值。
  RGWUserInfo *pold_info = (is_populated() ? &old_info : nullptr);

  // 非排他写入用户元数据，RADOS 后端先写用户主记录再维护身份索引。
  ret = user->store_user(dpp, y, false, pold_info);
  // 检查返回码前就复制句柄跟踪器，RADOS 写入使用内部副本，不能据此认定版本已推进。
  op_state.objv = user->get_version_tracker();
  op_state.set_user_version_tracker(user->get_version_tracker());

  // RADOS 写完主记录后，元数据日志或身份索引仍可能报错，这里既不回滚也不重试。
  if (ret < 0) {
    set_err_msg(err_msg, "unable to store user info");
    return ret;
  }

  // 只有服务返回成功才用当前资料替换旧快照。
  old_info = user->get_info();
  set_populated();

  return 0;
}

// 用户级变更共用身份检查，并在未显式选择时采用 S3 凭据。
int RGWUser::check_op(RGWUserAdminOpState& op_state, std::string *err_msg)
{
  int ret = 0;
  const rgw_user& uid = op_state.get_user_id();

  // 默认匿名身份不能成为用户管理操作的目标。
  if (uid == rgw_user(RGW_USER_ANON_ID)) {
    set_err_msg(err_msg, "unable to perform operations on the anonymous user");
    return -EINVAL;
  }

  // 已有快照时拒绝反查结果与原目标不一致的请求。
  if (is_populated() && user_id != uid) {
    set_err_msg(err_msg, "user id mismatch, operation id: " + uid.to_str()
            + " does not match: " + user_id.to_str());

    return -EINVAL;
  }

  // 校验租户字符并保留专用错误码。
  ret = rgw_validate_tenant_name(uid.tenant);
  if (ret) {
    set_err_msg(err_msg,
		"invalid tenant only alphanumeric and _ characters are allowed");
    return ret;
  }

  //set key type when it not set or set by context
  // 未指定协议或此前由上下文推导时，切回用户级默认值。
  if ((op_state.get_key_type() < 0) || op_state.key_type_setbycontext) {
    op_state.set_key_type(KEY_TYPE_S3);
    op_state.key_type_setbycontext = true;
  }

  return 0;
}

// update swift_keys with new user id
// 改名时以新用户标识重建 Swift 表的映射键及记录内标识。
static void rename_swift_keys(const rgw_user& user,
                              std::map<std::string, RGWAccessKey>& keys)
{
  std::string user_id;
  // 保留新身份的租户等组成部分。
  user.to_str(user_id);

  // 移出原表后重建，避免遍历时修改同一映射的键。
  auto modify_keys = std::move(keys);
  keys = {};
  // 每个旧凭据保留子用户名和秘密值，只替换登录名前缀。
  for ([[maybe_unused]] auto& [k, key] : modify_keys) {
    std::string id = user_id + ":" + key.subuser;
    key.id = id;
    keys[id] = std::move(key);
  }
}

// 同租户改名先占用新标识，再迁移桶，最后写完整用户资料。
int RGWUser::execute_rename(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y)
{
  int ret;
  bool populated = op_state.is_populated();

  // 既无命中记录也无可用资料时无法确定改名来源。
  if (!op_state.has_existing_user() && !populated) {
    set_err_msg(err_msg, "user not found");
    return -ENOENT;
  }

  // 已知用户存在但资料未填充时重新初始化。
  if (!populated) {
    ret = init(dpp, op_state, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to retrieve user info");
      return ret;
    }
  }

  // 分别构造源和目标句柄，用于比较租户及指定桶归属。
  std::unique_ptr<rgw::sal::User> old_user = driver->get_user(op_state.get_user_info().user_id);
  std::unique_ptr<rgw::sal::User> new_user = driver->get_user(op_state.get_new_uid());
  // 跨租户迁移在写入目标占位记录前被拒绝。
  if (old_user->get_tenant() != new_user->get_tenant()) {
    set_err_msg(err_msg, "users have to be under the same tenant namespace "
                + old_user->get_tenant() + " != " + new_user->get_tenant());
    return -EINVAL;
  }

  // create a stub user and write only the uid index and buckets object
  std::unique_ptr<rgw::sal::User> user;
  // 另建目标句柄，后续从它复制版本跟踪器。
  user = driver->get_user(new_user->get_id());

  // 默认排他创建，只有明确允许覆盖才关闭排他选项。
  const bool exclusive = !op_state.get_overwrite_new_user(); // overwrite if requested

  // 先写入目标占位用户，此后迁移出错不会在本函数撤销占位。
  ret = user->store_user(dpp, y, exclusive);
  // 名称冲突单独报告，其他存储错误同样阻止迁移。
  if (ret == -EEXIST) {
    set_err_msg(err_msg, "user name given by --new-uid already exists");
    return ret;
  }
  if (ret < 0) {
    set_err_msg(err_msg, "unable to store new user info");
    return ret;
  }

  RGWAccessControlPolicy policy_instance;
  // 用新所有者标识和源句柄的显示名构造桶的默认访问策略。
  policy_instance.create_default(new_user->get_id(), old_user->get_display_name());

  //unlink and link buckets to new user
  // 配置限制每页桶数，不限制本次改名涉及的桶总数。
  size_t max_entries = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;

  rgw::sal::BucketList listing;
  do {
    // 按源用户的续列标记分批读桶目录，不请求用量统计。
    ret = driver->list_buckets(dpp, old_user->get_id(), old_user->get_tenant(),
                               listing.next_marker, "", max_entries, false,
                               listing, y);
    // 列举失败时保留已经完成的迁移并返回。
    if (ret < 0) {
      set_err_msg(err_msg, "unable to list user buckets");
      return ret;
    }

    // 对本页每个桶分别加载、写访问策略和更改归属。
    for (const auto& ent : listing.buckets) {
      std::unique_ptr<rgw::sal::Bucket> bucket;
      // 从目录条目加载具体桶实例，后续操作需要桶句柄。
      ret = driver->load_bucket(dpp, ent.bucket, &bucket, y);
      if (ret < 0) {
        set_err_msg(err_msg, "failed to fetch bucket info for bucket=" + bucket->get_name());
        return ret;
      }

      // 先应用默认访问策略，失败则不继续更改该桶及对象的归属。
      ret = bucket->set_acl(dpp, policy_instance, y);
      if (ret < 0) {
        set_err_msg(err_msg, "failed to set acl on bucket " + bucket->get_name());
        return ret;
      }

      // 从空标记开始迁移桶归属，强制桶所有者模式会跳过逐对象访问策略更新。
      ret = rgw_chown_bucket_and_objects(driver, bucket.get(),
					 new_user->get_id(),
					 new_user->get_display_name(),
					 std::string(), nullptr, dpp, y);
      // 归属修改失败不会恢复此前写入的访问策略。
      if (ret < 0) {
        set_err_msg(err_msg, "failed to run bucket chown" + cpp_strerror(-ret));
        return ret;
      }
    }

  // 只有源用户目录仍返回标记才读取下一页。
  } while (!listing.next_marker.empty());

  // update the 'stub user' with all of the other fields and rewrite all of the
  // associated index objects
  RGWUserInfo& user_info = op_state.get_user_info();
  // 保留源用户其余字段，把待保存身份切换到新标识。
  user_info.user_id = new_user->get_id();
  // 改用目标句柄的版本跟踪器，不再沿用源用户的读取版本。
  op_state.objv = user->get_version_tracker();
  op_state.set_user_version_tracker(user->get_version_tracker());

  // Swift 登录名含用户前缀，必须随改名一起更新。
  rename_swift_keys(new_user->get_id(), user_info.swift_keys);

  // RADOS 改名会重写启用的凭据索引，邮箱未变时则跳过邮箱索引写入。
  return update(dpp, op_state, err_msg, y);
}

// when setting RGWUserInfo::account_id, verify that the account metadata
// exists and matches the user's tenant
// 加入账户前同时验证账户可读取且租户相同。
static int validate_account_tenant(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   rgw::sal::Driver* driver,
                                   std::string_view account_id,
                                   std::string_view tenant,
                                   std::string& err)
{
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 按账户标识读取实际租户，读取错误原样返回。
  int r = driver->load_account_by_id(dpp, y, account_id, info, attrs, objv);
  if (r < 0) {
    err = "Failed to load account by id";
    return r;
  }
  // 即使账户存在也不能接收其他租户的用户。
  if (info.tenant != tenant) {
    err = "User tenant does not match account tenant";
    return -EINVAL;
  }
  return 0;
}

// 尝试把单个桶转给账户，桶实例版本冲突时重新加载。
static int adopt_user_bucket(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             rgw::sal::Driver* driver,
                             const rgw_bucket& bucketid,
                             const rgw_owner& new_owner,
                             const std::string& new_owner_name) {
  // retry in case of racing writes to the bucket instance metadata
  // 次数上限包含第一次尝试。
  static constexpr auto max_retries = 10;
  int tries = 0;
  int r = 0;

  do {
    ldpp_dout(dpp, 1) << "adopting bucket " << bucketid << "..." << dendl;

    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 每轮重新取得桶实例，避免继续提交冲突前的版本。
    r = driver->load_bucket(dpp, bucketid, &bucket, y);
    // 加载失败直接退出，不进入下方更改归属的重试判断。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to load bucket " << bucketid
          << ": " << cpp_strerror(r) << dendl;
      return r;
    }

    // 只调用桶级归属变更接口，用户改名另有逐对象迁移路径。
    r = bucket->chown(dpp, new_owner, new_owner_name, y);
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to chown bucket " << bucketid
          << ": " << cpp_strerror(r) << dendl;
    }
    ++tries;
  // 仅更改归属返回取消错误且总尝试不足十次时重试。
  } while (r == -ECANCELED && tries < max_retries);

  // 成功、其他错误或耗尽次数都返回最后一次结果。
  return r;
}

// 分页接管用户的普通桶，已转移的桶不会因后续失败自动回退。
static int adopt_user_buckets(const DoutPrefixProvider* dpp, optional_yield y,
                              rgw::sal::Driver* driver, const rgw_user& user,
                              const rgw_account_id& account_id,
                              const std::string& account_name) {
  // 每页按配置限制桶数，迁移无需查询用量。
  const size_t max_chunk = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;
  constexpr bool need_stats = false;

  ldpp_dout(dpp, 1) << "adopting all buckets owned by " << user
      << " into account " << account_id << dendl;

  rgw::sal::BucketList listing;
  do {
    // 按原用户及租户继续列举，列举错误直接终止。
    int r = driver->list_buckets(dpp, user, user.tenant, listing.next_marker,
                                 "", max_chunk, need_stats, listing, y);
    if (r < 0) {
      return r;
    }

    // 本页逐桶转交给同一账户，使用账户名作为新所有者名称。
    for (const auto& ent : listing.buckets) {
      r = adopt_user_bucket(dpp, y, driver, ent.bucket, account_id,
                            account_name);
      // 加载或更改归属返回 -ENOENT 都跳过该桶，其他错误终止迁移。
      if (r < 0 && r != -ENOENT) {
        return r;
      }
    }
  // 目录没有下一页标记时结束接管。
  } while (!listing.next_marker.empty());

  return 0;
}

// 从创建参数和网关默认值构造新资料，最后连同凭据和能力一起保存。
int RGWUser::execute_add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
			 optional_yield y)
{
  const rgw_user& uid = op_state.get_user_id();
  std::string user_email = op_state.get_user_email();
  std::string display_name = op_state.get_display_name();

  // set the user info
  RGWUserInfo user_info;
  // 保存目标身份并先按本地用户初始化，账户根身份稍后判定。
  user_id = uid;
  user_info.user_id = user_id;
  user_info.display_name = display_name;
  user_info.type = TYPE_RGW;

  // user/tenant must not look like a valid account id
  // 用户标识不能与账户标识同形，否则按所有者反查时会混淆。
  if (rgw::account::validate_id(uid.id)) {
    set_err_msg(err_msg, "uid must not be formatted as an account id");
    return -EINVAL;
  }
  // 租户名也不能占用账户标识的格式。
  if (rgw::account::validate_id(uid.tenant)) {
    set_err_msg(err_msg, "tenant must not be formatted as an account id");
    return -EINVAL;
  }

  // 只有提供非空邮箱时才建立邮箱字段。
  if (!user_email.empty())
    user_info.user_email = user_email;

  CephContext *cct = driver->ctx();
  // 显式桶数上限优先，即使值为零也不回退到配置。
  if (op_state.max_buckets_specified) {
    user_info.max_buckets = op_state.get_max_buckets();
  } else {
    // 未提供时读取网关配置中的用户桶数上限。
    user_info.max_buckets =
      cct->_conf.get_val<int64_t>("rgw_user_max_buckets");
  }

  // 新建时直接采用请求的停用、管理员和系统身份初值。
  user_info.suspended = op_state.get_suspension_status();
  user_info.admin = op_state.admin;
  user_info.system = op_state.system;

  // 未提供操作掩码时保留用户资料自身的默认权限。
  if (op_state.op_mask_specified)
    user_info.op_mask = op_state.get_op_mask();

  // 单桶配额可独立覆盖网关默认值。
  if (op_state.has_bucket_quota()) {
    user_info.quota.bucket_quota = op_state.get_bucket_quota();
  } else {
    // 仅对未指定单桶配额的用户应用配置。
    rgw_apply_default_bucket_quota(user_info.quota.bucket_quota, cct->_conf);
  }

  // 请求可一次提供多个临时链接签名密钥。
  if (op_state.temp_url_key_specified) {
    map<int, string>::iterator iter;
    // 按原槽号复制，避免改变已有的密钥编号约定。
    for (iter = op_state.temp_url_keys.begin();
         iter != op_state.temp_url_keys.end(); ++iter) {
      user_info.temp_url_keys[iter->first] = iter->second;
    }
  }

  // 用户总配额与单桶配额分别决定是否使用默认值。
  if (op_state.has_user_quota()) {
    user_info.quota.user_quota = op_state.get_user_quota();
  } else {
    // 从配置补齐用户范围的容量和对象数限制。
    rgw_apply_default_user_quota(user_info.quota.user_quota, cct->_conf);
  }

  // 显式放置规则包含默认放置目标和存储类别。
  if (op_state.default_placement_specified) {
    user_info.default_placement = op_state.default_placement;
  }

  // 放置标签可独立于默认规则指定。
  if (op_state.placement_tags_specified) {
    user_info.placement_tags = op_state.placement_tags;
  }

  // 仅在指定所属账户时执行账户格式和租户检查。
  if (!op_state.account_id.empty()) {
    // 格式无效时无需访问账户存储。
    if (!rgw::account::validate_id(op_state.account_id, err_msg)) {
      return -EINVAL;
    }
    // tenant must match account.tenant
    std::string err;
    // 核实目标账户存在且与新用户同租户。
    int ret = validate_account_tenant(dpp, y, driver, op_state.account_id,
                                      user_info.user_id.tenant, err);
    if (ret < 0) {
      set_err_msg(err_msg, err);
      return ret;
    }
    // 两项检查通过才写入账户归属。
    user_info.account_id = op_state.account_id;
  }

  // 根用户要求同时提供有效账户。
  if (op_state.account_root) {
    if (user_info.account_id.empty()) {
      set_err_msg(err_msg, "account-root user must belong to an account");
      return -EINVAL;
    }
    // 将初始的本地身份类型改为账户根身份。
    user_info.type = TYPE_ROOT;
  }

  // 账户内的用户还需满足 IAM 对名称的约束。
  if (!user_info.account_id.empty()) {
    // validate user name according to iam api
    std::string err;
    // 校验的是显示名，用户标识的格式已在前面检查。
    if (!validate_iam_user_name(user_info.display_name, err)) {
      set_err_msg(err_msg, err);
      return -EINVAL;
    }
  }

  // 省略 IAM 路径时使用根路径。
  if (!op_state.path.empty()) {
    user_info.path = op_state.path;
  } else {
    user_info.path = "/";
  }

  // 可沿用外部提供的创建时间，否则取当前实时时间。
  if (op_state.create_date) {
    user_info.create_date = *op_state.create_date;
  } else {
    user_info.create_date = ceph::real_clock::now();
  }

  // update the request
  // 先填充请求以允许成员池修改，此处尚未写入存储。
  op_state.set_user_info(user_info);
  op_state.set_populated();

  // update the helper objects
  // 将各池绑定到新资料，任何绑定错误都阻止后续写入。
  int ret = init_members(op_state);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to initialize user");
    return ret;
  }

  // see if we need to add an access key
  std::string subprocess_msg;
  // 密钥和能力只改请求中的副本，统一交给末尾的更新操作。
  bool defer_user_update = true;
  // 没有凭据参数或生成请求时允许创建无密钥用户。
  if (op_state.has_key_op()) {
    // 补齐并插入凭据，失败时不继续授予管理能力。
    ret = keys.add(dpp, op_state, &subprocess_msg, defer_user_update, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to create access key, " + subprocess_msg);
      return ret;
    }
  }

  // see if we need to add some caps
  // 只有显式指定能力时才解析授权字符串。
  if (op_state.has_caps_op()) {
    // 授权失败会跳过最终写入，之前生成的凭据仍留在请求内。
    ret = caps.add(dpp, op_state, &subprocess_msg, defer_user_update, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to add user capabilities, " + subprocess_msg);
      return ret;
    }
  }

  // 提交整份用户资料，存储服务的错误直接返回。
  ret = update(dpp, op_state, err_msg, y);
  if (ret < 0)
    return ret;

  return 0;
}

// 创建入口先区分已有用户冲突，再检查身份并执行写入。
int RGWUser::add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg)
{
  std::string subprocess_msg;
  // 按查找来源检查重复用户，并要求提供显示名。
  int ret = user_add_helper(op_state, &subprocess_msg);
  if (ret != 0) {
    set_err_msg(err_msg, "unable to parse parameters, " + subprocess_msg);
    return ret;
  }

  // 排除匿名身份和非法租户，同时确定默认凭据类型。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse parameters, " + subprocess_msg);
    return ret;
  }

  // 只有两轮检查都通过才构造并保存新用户。
  ret = execute_add(dpp, op_state, &subprocess_msg, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to create user, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 改名入口在迁移前验证源用户身份。
int RGWUser::rename(RGWUserAdminOpState& op_state, optional_yield y, const DoutPrefixProvider *dpp, std::string *err_msg)
{
  std::string subprocess_msg;
  int ret;

  // 先阻止身份不匹配的请求占用目标名称。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse parameters, " + subprocess_msg);
    return ret;
  }

  // 迁移的具体错误连同改名上下文返回，不重新执行已完成步骤。
  ret = execute_rename(dpp, op_state, &subprocess_msg, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to rename user, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 删除用户前分别清理向量桶和普通桶，两类目录都通过后才删除身份。
int RGWUser::execute_remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y)
{
  int ret;

  // 清理开关决定遇到非空桶目录时是拒绝还是连同内容删除。
  bool purge_data = op_state.will_purge_data();
  rgw::sal::User* user = op_state.get_user();

  // 未找到存量用户时不尝试列桶。
  if (!op_state.has_existing_user()) {
    set_err_msg(err_msg, "user does not exist");
    return -ENOENT;
  }

  // 该上限控制每次列举的桶数，两个目录各自分页。
  size_t max_buckets = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;

  rgw::sal::BucketList vector_listing;
  do {
    // 先遍历用户的向量桶目录，使用它自己的续列标记。
    ret = driver->list_vector_buckets(dpp, user->get_id(), user->get_tenant(),
                                      vector_listing.next_marker, string(),
                                      max_buckets, vector_listing, y);
    // 驱动不支持向量桶时仅跳过该阶段，仍须检查普通桶。
    if (ret == -ENOTSUP) {
      // backend has no vector-bucket support (ex: dbstore)
      break;
    }
    // 其他列举错误不能当作空目录。
    if (ret < 0) {
      set_err_msg(err_msg, "unable to list user vector buckets");
      return ret;
    }

    // 未授权清理时只要存在向量桶就拒绝删除用户。
    if (!vector_listing.buckets.empty() && !purge_data) {
      set_err_msg(err_msg, "must specify purge data to remove user with vector buckets");
      return -EEXIST; // change to code that maps to 409: conflict
    }

    // 依次打开本页向量桶，任一失败都终止后续清理。
    for (const auto& ent : vector_listing.buckets) {
      std::unique_ptr<rgw::sal::VectorBucket> vector_bucket;
      // 从目录条目加载可执行删除的向量桶句柄。
      ret = driver->load_vector_bucket(dpp, ent.bucket, &vector_bucket, y);
      if (ret < 0) {
        set_err_msg(err_msg, "unable to load vector bucket " + ent.bucket.name);
        return ret;
      }

      // 允许连同子项删除，失败时不恢复先前已清理的桶。
      ret = vector_bucket->remove(dpp, true, y);
      if (ret < 0) {
        set_err_msg(err_msg, "unable to delete user vector bucket data");
        return ret;
      }
    }
  // 下一页存在时继续清理向量桶。
  } while (!vector_listing.next_marker.empty());

  rgw::sal::BucketList listing;
  do {
    // 普通桶从独立的空标记开始列举，省去统计读取。
    ret = driver->list_buckets(dpp, user->get_id(), user->get_tenant(),
                               listing.next_marker, string(),
                               max_buckets, false, listing, y);
    // 无法列出普通桶时保留用户记录并返回错误。
    if (ret < 0) {
      set_err_msg(err_msg, "unable to list user buckets");
      return ret;
    }

    // 即使桶内没有对象，只要仍有桶也必须显式允许清理。
    if (!listing.buckets.empty() && !purge_data) {
      set_err_msg(err_msg, "must specify purge data to remove user with buckets");
      return -EEXIST; // change to code that maps to 409: conflict
    }

    // 对每个目录条目分别加载桶实例再删除。
    for (const auto& ent : listing.buckets) {
      std::unique_ptr<rgw::sal::Bucket> bucket;
      // 加载失败时跳过剩余桶和用户删除。
      ret = driver->load_bucket(dpp, ent.bucket, &bucket, y);
      if (ret < 0) {
        set_err_msg(err_msg, "unable to load bucket " + ent.bucket.name);
        return ret;
      }

      // 允许删除桶内数据，任何负返回值都会中止本次操作。
      ret = bucket->remove(dpp, true, y);
      if (ret < 0) {
        set_err_msg(err_msg, "unable to delete user data");
        return ret;
      }
    }
  // 遍历完普通桶的所有分页才可继续。
  } while (!listing.next_marker.empty());

  // 交由用户服务清理身份索引和用户主记录。
  ret = user->remove_user(dpp, y);
  // 此时桶清理已经执行，用户删除失败不会恢复这些桶。
  if (ret < 0) {
    set_err_msg(err_msg, "unable to remove user from RADOS");
    return ret;
  }

  // 删除接口返回成功就作废两份快照，RADOS 删除主记录时遇到版本冲突也会返回成功。
  op_state.clear_populated();
  clear_populated();

  return 0;
}

// 删除入口在可能清理数据之前检查用户身份。
int RGWUser::remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg)
{
  std::string subprocess_msg;
  int ret;

  // 身份或租户不合法时不会进入桶清理阶段。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse parameters, " + subprocess_msg);
    return ret;
  }

  // 执行清理并保留下层返回码，供管理接口映射。
  ret = execute_remove(dpp, op_state, &subprocess_msg, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to remove user, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 在旧快照上按请求覆盖字段，桶状态或归属变更先于最终用户写入。
int RGWUser::execute_modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y)
{
  bool populated = op_state.is_populated();
  int ret = 0;
  std::string subprocess_msg;
  std::string op_email = op_state.get_user_email();
  std::string display_name = op_state.get_display_name();

  RGWUserInfo user_info;
  std::unique_ptr<rgw::sal::User> duplicate_check;

  // ensure that the user info has been populated or is populate-able
  // 未命中用户且没有已填充资料时不能执行修改。
  if (!op_state.has_existing_user() && !populated) {
    set_err_msg(err_msg, "user not found");
    return -ENOENT;
  }

  // if the user hasn't already been populated...attempt to
  // 只知道用户存在时先重新查找并绑定成员池。
  if (!populated) {
    ret = init(dpp, op_state, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to retrieve user info");
      return ret;
    }
  }

  // ensure that we can modify the user's attributes
  // 即使请求提供了资料，也禁止修改本地匿名占位用户。
  if (user_id == rgw_user(RGW_USER_ANON_ID)) {
    set_err_msg(err_msg, "unable to modify anonymous user's info");
    return -EACCES;
  }

  // 从原资料复制，未指定字段保持不变，旧快照留给索引比较。
  user_info = old_info;

  std::string old_email = old_info.user_email;
  // 非空邮箱表示设置或保留，显式空值另走清除分支。
  if (!op_email.empty()) {
    // make sure we are not adding a duplicate email
    // 地址发生变化才需要按新地址查重。
    if (old_email != op_email) {
      // 向驱动反查新邮箱，负返回值在此不会中止修改。
      ret = driver->get_user_by_email(dpp, op_email, y, &duplicate_check);
      // 只有成功找到其他用户才报邮箱冲突。
      if (ret >= 0 && duplicate_check->get_id() != user_id) {
        set_err_msg(err_msg, "cannot add duplicate email");
        return -ERR_EMAIL_EXIST;
      }
    }
    user_info.user_email = op_email;
  // 显式空串清除邮箱，省略参数则保留旧邮箱。
  } else if (op_email.empty() && op_state.user_email_specified) {
    ldpp_dout(dpp, 10) << "removing email index: " << user_info.user_email << dendl;
    /* will be physically removed later when calling update() */
    // 当前只清除副本字段，旧邮箱索引到保存时才由后端移除。
    user_info.user_email.clear();
  }

  // update the remaining user info
  // 显示名不接受通过空字符串清除。
  if (!display_name.empty())
    user_info.display_name = display_name;

  // 桶数上限可显式改为零，不能仅按数值判断。
  if (op_state.max_buckets_specified)
    user_info.max_buckets = op_state.get_max_buckets();

  // 管理员标志支持显式撤销。
  if (op_state.admin_specified)
    user_info.admin = op_state.admin;

  // 系统身份与管理员身份分开修改。
  if (op_state.system_specified)
    user_info.system = op_state.system;

  // 临时链接签名密钥采用按槽更新。
  if (op_state.temp_url_key_specified) {
    map<int, string>::iterator iter;
    // 只覆盖本次给出的槽，其他槽沿用旧值。
    for (iter = op_state.temp_url_keys.begin();
         iter != op_state.temp_url_keys.end(); ++iter) {
      user_info.temp_url_keys[iter->first] = iter->second;
    }
  }

  // 显式操作掩码整体替换原来的用户操作权限。
  if (op_state.op_mask_specified)
    user_info.op_mask = op_state.get_op_mask();

  // 单桶配额更新不会顺带改变用户总配额。
  if (op_state.has_bucket_quota())
    user_info.quota.bucket_quota = op_state.get_bucket_quota();

  // 用户总配额按请求整体替换。
  if (op_state.has_user_quota())
    user_info.quota.user_quota = op_state.get_user_quota();

  // 停用和恢复都要把状态传播到用户名下的普通桶。
  if (op_state.has_suspension_op()) {
    __u8 suspended = op_state.get_suspension_status();
    user_info.suspended = suspended;


    // 空标识无法确定应操作的桶目录。
    if (user_id.empty()) {
      set_err_msg(err_msg, "empty user id passed...aborting");
      return -EINVAL;
    }
    // 用当前身份取得列举所需的用户标识和租户。
    std::unique_ptr<rgw::sal::User> user = driver->get_user(user_id);

    // 分页大小按桶数计算，限制单次传给驱动的桶集合。
    size_t max_buckets = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;

    rgw::sal::BucketList listing;
    do {
      // 续列时只读桶目录，失败则不提交用户字段变更。
      ret = driver->list_buckets(dpp, user->get_id(), user->get_tenant(),
                                 listing.next_marker, string(),
                                 max_buckets, false, listing, y);
      if (ret < 0) {
        set_err_msg(err_msg, "could not get buckets for uid:  " + user_id.to_str());
        return ret;
      }

      std::vector<rgw_bucket> bucket_names;
      // 收集本页所有桶标识，移出后不再使用对应条目。
      for (auto& ent : listing.buckets) {
        bucket_names.push_back(std::move(ent.bucket));
      }

      // 驱动接收启用标志，必须将用户的停用值取反。
      ret = driver->set_buckets_enabled(dpp, bucket_names, !suspended, y);
      // 批量修改失败时不撤销此前各页已生效的桶状态。
      if (ret < 0) {
        set_err_msg(err_msg, "failed to modify bucket");
        return ret;
      }

    // 有下一页时继续传播同一启停状态。
    } while (!listing.next_marker.empty());
  }

  // 显式提供空集合也会清除原来的多因素认证标识。
  if (op_state.mfa_ids_specified) {
    user_info.mfa_ids = op_state.mfa_ids;
  }

  // 只在指定时替换默认放置规则。
  if (op_state.default_placement_specified) {
    user_info.default_placement = op_state.default_placement;
  }

  // 放置标签按整组替换，允许传空列表清除。
  if (op_state.placement_tags_specified) {
    user_info.placement_tags = op_state.placement_tags;
  }

  // 省略或传空账户标识都不会解除原有归属。
  if (!op_state.account_id.empty()) {
    // 格式不合法时不读取账户资料。
    if (!rgw::account::validate_id(op_state.account_id, err_msg)) {
      return -EINVAL;
    }
    // 目标与现有账户相同则无需迁移桶。
    if (user_info.account_id != op_state.account_id) {
      // allow users to migrate into an account, but don't allow them to leave
      // 只允许未加入账户的用户迁入，禁止在账户之间转移。
      if (!user_info.account_id.empty()) {
        set_err_msg(err_msg, "users cannot be moved out of their account");
        return -EINVAL;
      }
      // 此时仅更改副本，尚未保存到账户用户索引。
      user_info.account_id = op_state.account_id;

      // tenant must match new account.tenant
      std::string err;
      // 在转移桶之前确认目标账户和用户租户一致。
      ret = validate_account_tenant(dpp, y, driver, op_state.account_id,
                                    user_info.user_id.tenant, err);
      if (ret < 0) {
        set_err_msg(err_msg, err);
        return ret;
      }
      RGWAccountInfo account_info;
      rgw::sal::Attrs attrs;
      RGWObjVersionTracker objv;
      // 再次读取账户以取得变更桶归属所需的账户名称。
      int r = driver->load_account_by_id(dpp, y, op_state.account_id,
                                         account_info,
                                         attrs, objv);
      // 第二次加载失败直接返回，局部错误描述没有写到输出参数。
      if (r < 0) {
        err = "Failed to load account by id";
        return r;
      }
      // change account on user's buckets
      // 先转移用户名下的桶，再提交用户的账户字段。
      ret = adopt_user_buckets(dpp, y, driver, user_info.user_id,
                               user_info.account_id, account_info.name);
      // 中途失败时已经转移的桶不会随用户副本一起撤销。
      if (ret < 0) {
        set_err_msg(err_msg, "failed to change ownership of user's buckets");
        return ret;
      }
    }
  }

  // 显式修改根身份才重设用户类型。
  if (op_state.account_root_specified) {
    // 允许取消根身份，授予根身份则必须已有账户。
    if (op_state.account_root && user_info.account_id.empty()) {
      set_err_msg(err_msg, "account-root user must belong to an account");
      return -EINVAL;
    }
    // 取消根身份时将类型设为普通本地用户。
    user_info.type = op_state.account_root ? TYPE_ROOT : TYPE_RGW;
  }

  // 已属于账户的用户即使未迁移也要校验最终显示名。
  if (!user_info.account_id.empty()) {
    // validate user name according to iam api
    std::string err;
    // 名称检查发生在桶迁移之后，失败不能推断桶未变动。
    if (!validate_iam_user_name(user_info.display_name, err)) {
      set_err_msg(err_msg, err);
      return -EINVAL;
    }
  }

  // 空路径保留旧值，与创建时默认根路径的行为不同。
  if (!op_state.path.empty()) {
    user_info.path = op_state.path;
  }

  // 请求提供创建时间时允许覆盖原时间。
  if (op_state.create_date) {
    user_info.create_date = *op_state.create_date;
  }

  // 先把合并后的副本交回请求，后续密钥变更才不会被覆盖。
  op_state.set_user_info(user_info);

  // if we're supposed to modify keys, do so
  // 不涉及密钥时直接保存其他字段。
  if (op_state.has_key_op()) {
    // 延后凭据池写入，失败则跳过最终用户更新。
    ret = keys.add(dpp, op_state, &subprocess_msg, true, y);
    if (ret < 0) {
      set_err_msg(err_msg, "unable to create or modify keys, " + subprocess_msg);
      return ret;
    }
  }

  // 将用户字段和凭据一同交给驱动，先前的桶操作不在这次写入内。
  ret = update(dpp, op_state, err_msg, y);
  if (ret < 0)
    return ret;

  return 0;
}

// 用户修改入口分开报告请求校验和执行错误。
int RGWUser::modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg)
{
  std::string subprocess_msg;
  int ret;

  // 校验目标与旧快照对应并确定用户级默认协议。
  ret = check_op(op_state, &subprocess_msg);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to parse parameters, " + subprocess_msg);
    return ret;
  }

  // 由执行层合并参数，桶操作或用户保存失败都向上传递。
  ret = execute_modify(dpp, op_state, &subprocess_msg, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to modify user, " + subprocess_msg);
    return ret;
  }

  return 0;
}

// 按请求重新初始化并复制资料，初始化成功本身不保证找到存量用户。
int RGWUser::info(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, RGWUserInfo& fetched_info,
		  optional_yield y, std::string *err_msg)
{
  // 重新查找可能通过邮箱或凭据解析出实际身份。
  int ret = init(dpp, op_state, y);
  if (ret < 0) {
    set_err_msg(err_msg, "unable to fetch user info");
    return ret;
  }

  // 返回请求里的当前副本，调用者另查存在标志判断是否命中。
  fetched_info = op_state.get_user_info();

  return 0;
}

// 仅读取最近加载或保存成功的快照，不再次访问存储。
int RGWUser::info(RGWUserInfo& fetched_info, std::string *err_msg)
{
  // 快照无效时不允许把占位资料当作查询结果。
  if (!is_populated()) {
    set_err_msg(err_msg, "no user info saved");
    return -EINVAL;
  }

  // 按值复制，使响应不受后续请求内修改影响。
  fetched_info = old_info;

  return 0;
}

// 分页列出用户元数据键，与用户桶目录及桶内对象列表分开。
int RGWUser::list(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher)
{
  Formatter *formatter = flusher.get_formatter();
  void *handle = nullptr;
  std::string metadata_key = "user";
  // 每次管理请求最多返回一千个用户标识。
  if (op_state.max_entries > 1000) {
    op_state.max_entries = 1000;
  }

  // 用请求标记打开用户元数据枚举句柄，失败时尚未开始响应。
  int ret = driver->meta_list_keys_init(dpp, metadata_key, op_state.marker, &handle);
  if (ret < 0) {
    return ret;
  }

  bool truncated = false;
  uint64_t count = 0;
  uint64_t left = 0;
  // 取下一批之前已启动响应，后续读取可能仍然出错。
  flusher.start(0);

  // open the result object section
  formatter->open_object_section("result");

  // open the user id list array section
  formatter->open_array_section("keys");
  // 同一响应可合并多批结果，累计数量跨轮保留。
  do {
    std::list<std::string> keys;
    // 每轮取数前按累计输出量计算剩余额度。
    left = op_state.max_entries - count;
    // 通过同一句柄推进游标，并取得后端是否截断的标志。
    ret = driver->meta_list_keys_next(dpp, handle, left, keys, &truncated);
    // 忽略条目不存在，其他错误直接退出，未经过末尾的句柄释放。
    if (ret < 0 && ret != -ENOENT) {
      return ret;
    } if (ret != -ENOENT) {
      // 只有实际返回的用户键才计入本次响应数量。
      for (std::list<std::string>::iterator iter = keys.begin(); iter != keys.end(); ++iter) {
      formatter->dump_string("key", *iter);
        ++count;
      }
    }
  // 判断使用取数前的剩余额度，刚好填满且截断时可能再请求零条。
  } while (truncated && left > 0);
  // close user id list section
  formatter->close_section();

  formatter->dump_bool("truncated", truncated);
  formatter->dump_int("count", count);
  // 截断时必须在释放句柄前取得下一次请求的起点。
  if (truncated) {
    formatter->dump_string("marker", driver->meta_get_marker(handle));
  }

  // close result object section
  formatter->close_section();

  // 正常路径释放枚举状态，之后不能再读取游标。
  driver->meta_list_keys_complete(handle);

  // 完成枚举后刷新用户列表响应。
  flusher.flush();
  return 0;
}

// 列举用户只依赖存储驱动，无需定位单个用户。
int RGWUserAdminOp_User::list(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, RGWUserAdminOpState& op_state,
                  RGWFormatterFlusher& flusher)
{
  RGWUser user;

  // 绑定驱动失败时不打开元数据枚举句柄。
  int ret = user.init_storage(driver);
  if (ret < 0)
    return ret;

  // 由列表实现管理分页和响应刷新。
  ret = user.list(dpp, op_state, flusher);
  if (ret < 0)
    return ret;

  return 0;
}

// 查询既有用户，可独立请求同步统计、返回用量及显示凭据。
int RGWUserAdminOp_User::info(const DoutPrefixProvider *dpp,
			      rgw::sal::Driver* driver, RGWUserAdminOpState& op_state,
			      RGWFormatterFlusher& flusher,
                              bool dump_keys,
			      optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  std::unique_ptr<rgw::sal::User> ruser;

  // 根据请求中的标识或反查条件加载用户。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 初始化允许未命中，查询接口必须另行返回用户不存在。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 取已加载的快照，避免为组织响应再次读取存储。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  // 用实际命中的身份取得统计查询所需的租户。
  ruser = driver->get_user(info.user_id);

  rgw_owner owner = info.user_id;
  // 账户成员的用量归账户所有，不能按个人标识汇总。
  if (!info.account_id.empty()) {
    ldpp_dout(dpp, 4) << "Reading stats for user account "
        << info.account_id << dendl;
    owner = info.account_id;
  }

  // 同步开关独立于输出开关，即使不返回统计也可请求刷新。
  if (op_state.sync_stats) {
    // 同步函数会跳过加载失败的桶，只有向上传递的错误才阻止读取汇总。
    ret = rgw_sync_all_stats(dpp, y, driver, owner, ruser->get_tenant());
    if (ret < 0) {
      return ret;
    }
  }

  RGWStorageStats stats;
  RGWStorageStats *arg_stats = NULL;
  // 仅请求返回用量时读取统计记录。
  if (op_state.fetch_stats) {
    ceph::real_time last_synced; // ignored
    ceph::real_time last_updated; // ignored
    // 此响应仅需要用量，忽略最后同步和更新时间。
    int ret = driver->load_stats(dpp, y, owner, stats,
                                 last_synced, last_updated);
    // 缺少统计记录不等于用户不存在，其他读取错误仍须上报。
    if (ret < 0 && ret != -ENOENT) {
      return ret;
    }

    // 即便未找到统计记录也传递统计结构，区别于未要求统计。
    arg_stats = &stats;
  }

  // 无格式化器时只执行查询及可能的同步。
  if (formatter) {
    flusher.start(0);

    // 由上层传入的开关决定是否输出两种访问凭据。
    dump_user_info(formatter, info, dump_keys, arg_stats);
    flusher.flush();
  }

  return 0;
}

// 管理接口创建用户并从已保存快照返回详情。
int RGWUserAdminOp_User::create(const DoutPrefixProvider *dpp,
				rgw::sal::Driver* driver,
				RGWUserAdminOpState& op_state,
				RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 初始化收集冲突来源，未找到用户对创建是正常情况。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  Formatter *formatter = flusher.get_formatter();

  // 执行用户、密钥和能力的合并保存。
  ret = user.add(dpp, op_state, y, NULL);
  if (ret < 0) {
    // 仅将通用已存在错误转换成用户冲突，保留邮箱和密钥专用错误。
    if (ret == -EEXIST)
      ret = -ERR_USER_EXIST;
    return ret;
  }

  // 保存成功后直接取新快照，包含本次生成的密钥。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 创建响应启用凭据输出，调用者可取得新生成的秘密值。
    dump_user_info(formatter, info, true);
    flusher.flush();
  }

  return 0;
}

// 管理接口修改用户后返回更新过的资料。
int RGWUserAdminOp_User::modify(const DoutPrefixProvider *dpp,
				rgw::sal::Driver* driver,
				RGWUserAdminOpState& op_state,
				RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 加载旧值和版本供字段合并及用户写入使用。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;
  Formatter *formatter = flusher.get_formatter();

  // 实际修改可能在写用户之前更改桶状态。
  ret = user.modify(dpp, op_state, y, NULL);
  if (ret < 0) {
    // 此处对修改返回的条目不存在统一映射为用户不存在。
    if (ret == -ENOENT)
      ret = -ERR_NO_SUCH_USER;
    return ret;
  }

  // 成功后读取更新阶段保存的本地快照。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 与创建接口一样，修改响应包含凭据。
    dump_user_info(formatter, info, true);
    flusher.flush();
  }

  return 0;
}

// 删除用户只返回执行状态，不再读取已失效的资料。
int RGWUserAdminOp_User::remove(const DoutPrefixProvider *dpp,
				rgw::sal::Driver* driver, RGWUserAdminOpState& op_state,
				RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 加载待删用户及其版本，供后端删除主记录时使用。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;


  // 清理范围由请求中的数据清除开关决定。
  ret = user.remove(dpp, op_state, y, NULL);

  // 删除路径传回的条目不存在统一转换为管理接口错误。
  if (ret == -ENOENT)
    ret = -ERR_NO_SUCH_USER;
  return ret;
}

// 在既有用户下创建子用户并返回更新后的权限列表。
int RGWUserAdminOp_Subuser::create(const DoutPrefixProvider *dpp,
				   rgw::sal::Driver* driver,
				   RGWUserAdminOpState& op_state,
				   RGWFormatterFlusher& flusher,
				   optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 解析父用户并绑定子用户池和密钥池。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 父用户不存在时不能单独建立子用户记录。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 由子用户池合并保存关联凭据和权限。
  ret = user.subusers.add(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  // 使用提交后的父用户快照生成响应。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 返回全部子用户的权限，不在该列表中输出秘密值。
    dump_subusers_info(formatter, info);
    flusher.flush();
  }

  return 0;
}

// 修改已有子用户并返回父用户当前的子用户集合。
int RGWUserAdminOp_Subuser::modify(const DoutPrefixProvider *dpp,
				   rgw::sal::Driver* driver, RGWUserAdminOpState& op_state,
				   RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 加载包含原权限和凭据的父用户记录。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 先区分父用户不存在，子用户缺失由成员池报告。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 修改权限时可同时更新凭据，失败则不输出成功结果。
  ret = user.subusers.modify(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  // 取回已保存的用户快照，避免输出请求的局部字段。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;
 
  if (formatter) {
    flusher.start(0);

    // 用完整子用户列表反映本次权限变更。
    dump_subusers_info(formatter, info);
    flusher.flush();
  }

  return 0;
}

// 删除子用户后只向管理请求返回状态码。
int RGWUserAdminOp_Subuser::remove(const DoutPrefixProvider *dpp,
				   rgw::sal::Driver* driver,
				   RGWUserAdminOpState& op_state,
				   RGWFormatterFlusher& flusher,
				   optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 先加载父用户，确定待清理凭据所在的两张表。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;


  // 未命中父用户时不进入子用户删除。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  // 通过父用户一次保存短名及关联凭据的删除结果。
  ret = user.subusers.remove(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  return 0;
}

// 管理接口按协议添加或修改密钥，并返回该协议下的全部凭据。
int RGWUserAdminOp_Key::create(const DoutPrefixProvider *dpp,
			       rgw::sal::Driver* driver, RGWUserAdminOpState& op_state,
			       RGWFormatterFlusher& flusher,
			       optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 解析密钥所属的用户并取得可修改的资料。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 不允许仅凭密钥参数创建父用户。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 预查命中已有密钥时该入口也可能执行修改。
  ret = user.keys.add(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  // 读取保存结果以取得最终的访问标识和秘密值。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 使用校验后回填的协议决定返回哪张表。
    int key_type = op_state.get_key_type();

    // Swift 响应使用组合登录名，S3 响应另含访问标识。
    if (key_type == KEY_TYPE_SWIFT)
      dump_swift_keys_info(formatter, info);

    else if (key_type == KEY_TYPE_S3)
      dump_access_keys_info(formatter, info);

    flusher.flush();
  }

  return 0;
}

// 删除单条凭据后不返回其他密钥。
int RGWUserAdminOp_Key::remove(const DoutPrefixProvider *dpp,
			       rgw::sal::Driver* driver,
			       RGWUserAdminOpState& op_state,
			       RGWFormatterFlusher& flusher,
			       optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 加载凭据表及父用户版本。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 无父用户时直接返回用户错误，区别于单条凭据不存在。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;


  // 密钥池负责定位协议表并写回删除结果。
  ret = user.keys.remove(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  return 0;
}

// 增加管理能力并返回合并后的授权集合。
int RGWUserAdminOp_Caps::add(const DoutPrefixProvider *dpp,
			     rgw::sal::Driver* driver,
			     RGWUserAdminOpState& op_state,
			     RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 读取用户现有能力以便增量授权。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 未找到用户时禁止生成孤立授权。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 解析能力描述并立即保存用户，失败则停止。
  ret = user.caps.add(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  // 从保存后的快照提取完整权限集合。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 响应只列管理能力，不附带用户凭据。
    info.caps.dump(formatter);
    flusher.flush();
  }

  return 0;
}


// 撤销指定管理能力并返回剩余授权。
int RGWUserAdminOp_Caps::remove(const DoutPrefixProvider *dpp,
				rgw::sal::Driver* driver,
				RGWUserAdminOpState& op_state,
				RGWFormatterFlusher& flusher, optional_yield y)
{
  RGWUserInfo info;
  RGWUser user;
  // 加载撤权对象的当前能力集合。
  int ret = user.init(dpp, driver, op_state, y);
  if (ret < 0)
    return ret;

  // 父用户未命中时不执行权限删除。
  if (!op_state.has_existing_user())
    return -ERR_NO_SUCH_USER;

  Formatter *formatter = flusher.get_formatter();

  // 从用户资料移除指定权限并提交。
  ret = user.caps.remove(dpp, op_state, y, NULL);
  if (ret < 0)
    return ret;

  // 使用提交后的快照返回仍然有效的能力。
  ret = user.info(info, NULL);
  if (ret < 0)
    return ret;

  if (formatter) {
    flusher.start(0);

    // 只输出剩余授权集合。
    info.caps.dump(formatter);
    flusher.flush();
  }

  return 0;
}

// 用户元数据传输结构将用户字段与扩展属性分开保存。
struct RGWUserCompleteInfo {
  // 用户主记录包含身份、凭据、权限和配额等字段。
  RGWUserInfo info;
  // 扩展属性按名称保存二进制值。
  std::map<std::string, bufferlist> attrs;
  // 区分输入未携带属性与显式携带空属性表。
  bool has_attrs{false};

  // 导出元数据时同时编码用户字段和属性表。
  void dump(Formatter * const f) const {
    info.dump(f);
    encode_json("attrs", attrs, f);
  }

  // 从同一元数据对象解码用户资料及可选属性。
  void decode_json(JSONObj *obj) {
    decode_json_obj(info, obj);
    // 保存字段是否出现，决定后续写入是否传递属性指针。
    has_attrs = JSONDecoder::decode_json("attrs", attrs, obj);
  }
};

// 把用户资料封装成带版本号和修改时间的通用元数据对象。
class RGWUserMetadataObject : public RGWMetadataObject {
  // 按值持有完整内容，不借用读取时的局部变量。
  RGWUserCompleteInfo uci;
public:
  // 基类保存版本与时间，派生类复制用户内容。
  RGWUserMetadataObject(const RGWUserCompleteInfo& uci,
                        const obj_version& v, ceph::real_time m)
    : RGWMetadataObject(v, m), uci(uci) {}

  // 通用元数据导出委托完整用户结构编码。
  void dump(Formatter *f) const override {
    uci.dump(f);
  }

  // 写入处理器借用对象内的资料，按属性是否出现选择写入参数。
  RGWUserCompleteInfo& get_uci() {
    return uci;
  }
};

// 下方用户元数据处理器仅在旧记录不存在时按新建处理，其他读取错误直接返回。
// 写入前校验属性，未提供属性时传空指针，服务成功后才返回已应用。
// 删除前先取用户资料以定位关联索引，通用变更接口不执行回调并返回不支持。
// 列举初始化成功后由句柄接管枚举器，取页和读取标记只借用它，结束接口负责释放。
#ifdef WITH_RADOSGW_RADOS
class RGWUserMetadataHandler : public RGWMetadataHandler {
  RGWSI_User *svc_user{nullptr};
 public:
  explicit RGWUserMetadataHandler(RGWSI_User* svc_user)
    : svc_user(svc_user) {}

  string get_type() override { return "user"; }

  RGWMetadataObject *get_meta_obj(JSONObj *jo, const obj_version& objv,
                                  const ceph::real_time& mtime) override {
    RGWUserCompleteInfo uci;

    try {
      decode_json_obj(uci, jo);
    } catch (JSONDecoder::err& e) {
      return nullptr;
    }

    return new RGWUserMetadataObject(uci, objv, mtime);
  }

  int get(std::string& entry, RGWMetadataObject** obj, optional_yield y,
          const DoutPrefixProvider *dpp) override;
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv_tracker,
          optional_yield y, const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override;
  int remove(std::string& entry, RGWObjVersionTracker& objv_tracker,
             optional_yield y, const DoutPrefixProvider *dpp) override;

  int mutate(const std::string& entry, const ceph::real_time& mtime,
             RGWObjVersionTracker* objv_tracker, optional_yield y,
             const DoutPrefixProvider* dpp, RGWMDLogStatus op_type,
             std::function<int()> f) override;

  int list_keys_init(const DoutPrefixProvider* dpp, const std::string& marker,
                     void** phandle) override;
  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override;
  void list_keys_complete(void *handle) override;
  std::string get_marker(void *handle) override;
};

int RGWUserMetadataHandler::get(std::string& entry, RGWMetadataObject **obj,
                                optional_yield y, const DoutPrefixProvider *dpp)
{
  RGWUserCompleteInfo uci;
  RGWObjVersionTracker objv_tracker;
  real_time mtime;

  rgw_user user = RGWSI_User::user_from_meta_key(entry);

  int ret = svc_user->read_user_info(user, &uci.info, &objv_tracker,
                                     &mtime, nullptr, &uci.attrs,
                                     y, dpp);
  if (ret < 0) {
    return ret;
  }

  *obj = new RGWUserMetadataObject(uci, objv_tracker.read_version, mtime);
  return 0;
}

int RGWUserMetadataHandler::put(std::string& entry, RGWMetadataObject *obj,
                                RGWObjVersionTracker& objv_tracker,
                                optional_yield y, const DoutPrefixProvider *dpp,
                                RGWMDLogSyncType type, bool from_remote_zone)
{
  const rgw_user user = RGWSI_User::user_from_meta_key(entry);

  // read existing user info
  std::optional old = RGWUserCompleteInfo{};
  int ret = svc_user->read_user_info(user, &old->info, &objv_tracker,
                                     nullptr, nullptr, &old->attrs, y, dpp);
  if (ret == -ENOENT) {
    old = std::nullopt;
  } else if (ret < 0) {
    return ret;
  }
  RGWUserInfo* pold_info = (old ? &old->info : nullptr);

  // store the updated user info
  auto newobj = static_cast<RGWUserMetadataObject*>(obj);
  RGWUserCompleteInfo& uci = newobj->get_uci();
  if (!rgw_metadata_attrs_valid(dpp, uci.attrs)) {
    return -EINVAL;
  }
  auto pattrs = (uci.has_attrs ? &uci.attrs : nullptr);
  auto mtime = obj->get_mtime();

  ret = svc_user->store_user_info(uci.info, pold_info, &objv_tracker,
                                  mtime, false, pattrs, y, dpp);
  if (ret < 0) {
    return ret;
  }

  return STATUS_APPLIED;
}

int RGWUserMetadataHandler::remove(std::string& entry, RGWObjVersionTracker& objv_tracker,
                                   optional_yield y, const DoutPrefixProvider *dpp)
{
  RGWUserInfo info;

  rgw_user user = RGWSI_User::user_from_meta_key(entry);

  int ret = svc_user->read_user_info(user, &info, nullptr,
                                     nullptr, nullptr, nullptr,
                                     y, dpp);
  if (ret < 0) {
    return ret;
  }

  return svc_user->remove_user_info(info, &objv_tracker, y, dpp);
};

int RGWUserMetadataHandler::mutate(const std::string& entry, const ceph::real_time& mtime,
                                   RGWObjVersionTracker* objv_tracker, optional_yield y,
                                   const DoutPrefixProvider* dpp, RGWMDLogStatus op_type,
                                   std::function<int()> f)
{
  return -ENOTSUP; // unused
}

int RGWUserMetadataHandler::list_keys_init(const DoutPrefixProvider* dpp,
                                           const std::string& marker,
                                           void** phandle)
{
  std::unique_ptr<RGWMetadataLister> lister;
  int ret = svc_user->create_lister(dpp, marker, lister);
  if (ret < 0) {
    return ret;
  }
  *phandle = lister.release(); // release ownership
  return 0;
}

int RGWUserMetadataHandler::list_keys_next(const DoutPrefixProvider* dpp,
                                           void* handle, int max,
                                           std::list<std::string>& keys,
                                           bool* truncated)
{
  auto lister = static_cast<RGWMetadataLister*>(handle);
  return lister->get_next(dpp, max, keys, truncated);
}

void RGWUserMetadataHandler::list_keys_complete(void *handle)
{
  delete static_cast<RGWMetadataLister*>(handle);
}

std::string RGWUserMetadataHandler::get_marker(void *handle)
{
  auto lister = static_cast<RGWMetadataLister*>(handle);
  return lister->get_marker();
}
#endif

// 控制器借用区域与用户服务，桶控制器在后续初始化时接入。
RGWUserCtl::RGWUserCtl(RGWSI_Zone *zone_svc, RGWSI_User *user_svc)
{
  svc.zone = zone_svc;
  svc.user = user_svc;
}

// 为可选参数提供只读访问，缺省时在包装对象内部构造默认值。
template <class T>
class optional_default
{
  // 借用外部可选值，使用其内容期间源对象须保持有效。
  const std::optional<T>& opt;
  // 仅在输入缺失时持有内部默认对象。
  std::optional<T> def;
  // 两个访问运算符都指向构造时选中的对象。
  const T *p;
public:
  // 在构造时选择访问目标，后续解引用无需再次判断。
  optional_default(const std::optional<T>& _o) : opt(_o) {
    // 有值时直接引用原对象，避免复制。
    if (opt) {
      p = &(*opt);
    } else {
      // 无值时由内部存储负责默认对象的生命周期。
      def = T();
      p = &(*def);
    }
  }

  // 允许通过指针语法只读访问选定对象的成员。
  const T *operator->() {
    return p;
  }

  // 返回同一目标的常量引用，不转移所有权。
  const T& operator*() {
    return *p;
  }
};

// 通过用户标识读取主记录，可同时请求版本、时间、缓存信息和属性。
int RGWUserCtl::get_info_by_uid(const DoutPrefixProvider *dpp, 
                                const rgw_user& uid,
                                RGWUserInfo *info,
                                optional_yield y,
                                const GetParams& params)

{
  // 所有可选输出都由调用者提供存储，直接传回服务的读取状态。
  return svc.user->read_user_info(uid,
                                  info,
                                  params.objv_tracker,
                                  params.mtime,
                                  params.cache_info,
                                  params.attrs,
                                  y,
                                  dpp);
}

// 按邮箱索引反查用户，索引归账户时用户服务返回未找到。
int RGWUserCtl::get_info_by_email(const DoutPrefixProvider *dpp, 
                                  const string& email,
                                  RGWUserInfo *info,
                                  optional_yield y,
                                  const GetParams& params)
{
  // 服务层负责统一邮箱大小写，反查接口不传出缓存依赖信息。
  return svc.user->get_user_info_by_email(email,
                                          info,
                                          params.objv_tracker,
                                          params.attrs,
                                          params.mtime,
                                          y,
                                          dpp);
}

// 按 Swift 组合登录名查找所属用户及其属性。
int RGWUserCtl::get_info_by_swift(const DoutPrefixProvider *dpp, 
                                  const string& swift_name,
                                  RGWUserInfo *info,
                                  optional_yield y,
                                  const GetParams& params)
{
  // 使用独立的 Swift 名称索引，保持调用方传入的完整登录名。
  return svc.user->get_user_info_by_swift(swift_name,
                                          info,
                                          params.objv_tracker,
                                          params.attrs,
                                          params.mtime,
                                          y,
                                          dpp);
}

// 为 RADOS 驱动的 S3 访问标识查询返回用户资料。
int RGWUserCtl::get_info_by_access_key(const DoutPrefixProvider *dpp, 
                                       const string& access_key,
                                       RGWUserInfo *info,
                                       optional_yield y,
                                       const GetParams& params)
{
  // 缓存未命中时先查访问标识对应的用户，再读主记录，签名 PUT 还需由 S3 本地认证核对密钥和签名。
  return svc.user->get_user_info_by_access_key(access_key,
                                               info,
                                               params.objv_tracker,
                                               params.attrs,
                                               params.mtime,
                                               y,
                                               dpp);
}

// 只向调用者返回属性和可选版本，内部复用完整用户读取路径。
int RGWUserCtl::get_attrs_by_uid(const DoutPrefixProvider *dpp, 
                                 const rgw_user& user_id,
                                 map<string, bufferlist> *pattrs,
                                 optional_yield y,
                                 RGWObjVersionTracker *objv_tracker)
{
  // 用局部对象接收调用者不需要的用户主体。
  RGWUserInfo user_info;

  // 将属性与版本输出绑定到同一次按标识读取。
  return get_info_by_uid(dpp, user_id, &user_info, y, RGWUserCtl::GetParams()
                         .set_attrs(pattrs)
                         .set_objv_tracker(objv_tracker));
}

// 把用户主记录、旧快照和写入约束一起交给用户服务。
int RGWUserCtl::store_info(const DoutPrefixProvider *dpp, 
                           const RGWUserInfo& info, optional_yield y,
                           const PutParams& params)
{
  // 旧快照用于比较身份索引，版本用于约束主记录写入，两者用途不同。
  return svc.user->store_user_info(info,
                                   params.old_info,
                                   params.objv_tracker,
                                   params.mtime,
                                   params.exclusive,
                                   params.attrs,
                                   y,
                                   dpp);
}

// 按用户资料删除身份索引和用户记录，桶内数据清理由上层另行执行。
int RGWUserCtl::remove_info(const DoutPrefixProvider *dpp, 
                            const RGWUserInfo& info, optional_yield y,
                            const RemoveParams& params)

{
  // 版本约束用于最后删除用户主记录，若发生冲突，服务不会恢复先前移除的反查索引。
  return svc.user->remove_user_info(info, params.objv_tracker, y, dpp);
}

// 下方工厂把处理器所有权交给调用者，处理器仅借用用户服务。
#ifdef WITH_RADOSGW_RADOS
auto create_user_metadata_handler(RGWSI_User *user_svc)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<RGWUserMetadataHandler>(user_svc);
}
#endif

void rgw_user::dump(Formatter *f) const
{
  ::encode_json("user", *this, f);
}

