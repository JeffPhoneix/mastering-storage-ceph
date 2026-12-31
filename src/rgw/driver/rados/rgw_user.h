// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <boost/algorithm/string.hpp>
#include "include/ceph_assert.h"

#include "include/types.h"
#include "rgw_common.h"
#include "rgw_tools.h"

#include "rgw_string.h"

#include "common/Formatter.h"
#include "rgw_formats.h"
#include "rgw_sal_fwd.h"

// 未认证请求和管理状态初始化共用的匿名标识。
#define RGW_USER_ANON_ID "anonymous"

// 生成秘密值的字符数，不含末尾终止符。
constexpr auto SECRET_KEY_LEN=40;
// 随机 S3 访问标识的字符数，不含末尾终止符。
constexpr auto PUBLIC_ID_LEN=20;
// 随机子用户名在用户标识后追加的字符数。
constexpr auto RAND_SUBUSER_LEN=5;

// S3 XML 响应使用的命名空间标识。
constexpr auto XMLNS_AWS_S3 = "http://s3.amazonaws.com/doc/2006-03-01/";

class RGWUserCtl;
class RGWBucketCtl;
class RGWUserBuckets;
class RGWMetadataHandler;
class RGWSI_User;

// generate a random secret access key of SECRET_KEY_LEN=40
// 用网关随机源生成秘密值，结果写入调用者提供的字符串。
void rgw_generate_secret_key(CephContext* cct,
                             std::string& secret_key);

// generate a unique random access key id of PUBLIC_ID_LEN=20
// 通过驱动反查随机访问标识，仅在确认未占用后交付候选值。
int rgw_generate_access_key(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            rgw::sal::Driver* driver,
                            std::string& access_key_id);

/**
 * A string wrapper that includes encode/decode functions for easily accessing
 * a UID in all forms. In some objects, this may refer to an account id instead
 * of a user.
 */
// 用户反查索引中的可编码标识，具体指向用户还是账户由读取端判定。
struct RGWUID
{
  // 保存序列化后的完整身份字符串，不包含用户资料。
  std::string id;
  // 将标识按字符串编码追加到索引对象内容。
  void encode(bufferlist& bl) const {
    using ceph::encode;
    encode(id, bl);
  }
  // 从当前位置读回字符串并推进解码迭代器。
  void decode(bufferlist::const_iterator& bl) {
    using ceph::decode;
    decode(id, bl);
  }
  // 对外以用户标识字段展示保存的原值。
  void dump(Formatter *f) const {
    f->dump_string("user_id", id);
  }
  static std::list<RGWUID> generate_test_instances() {
    std::list<RGWUID> o;
    o.emplace_back();
    o.emplace_back();
    o.back().id = "test:tester";
    return o;
  }
};
WRITE_CLASS_ENCODER(RGWUID)

/** Entry for bucket metadata collection */
// 用户桶目录中单个桶的用量快照，汇总表以桶名为键。
struct bucket_meta_entry {
  // 桶目录记录的总字节数。
  size_t size;
  // 按存储计量规则向上取整后的字节数。
  size_t size_rounded;
  // 桶的创建时间，区别于统计刷新时间。
  ceph::real_time creation_time;
  // 目录条目记录的对象数量。
  uint64_t count;
};

// 按所有者分页同步用量，加载失败的桶会被跳过，汇总刷新成功也可能缺少这些桶的最新用量。
int rgw_sync_all_stats(const DoutPrefixProvider *dpp,
                       optional_yield y, rgw::sal::Driver* driver,
                       const rgw_owner& owner, const std::string& tenant);
// 从用户桶目录收集按桶名组织的用量，不主动逐桶同步。
extern int rgw_user_get_all_buckets_stats(const DoutPrefixProvider *dpp,
  rgw::sal::Driver* driver, rgw::sal::User* user,
  std::map<std::string, bucket_meta_entry>& buckets_usage_map, optional_yield y);

/**
 * Get the anonymous (ie, unauthenticated) user info.
 */
// 初始化匿名身份的基本资料，用作未认证身份或查找前占位。
extern void rgw_get_anon_user(RGWUserInfo& info);

// 将权限位写入指定字节容量的缓冲区，零掩码显示无权限。
extern void rgw_perm_to_str(uint32_t mask, char *buf, int len);
// 将子用户权限文本转为掩码，空串表示无权限，未知文本返回非法标志。
extern uint32_t rgw_str_to_perm(const char *str);

// 租户只允许字母、数字和下划线，空租户也能通过。
extern int rgw_validate_tenant_name(const std::string& t);

// 凭据协议决定查找和更新哪一张用户密钥表。
enum ObjectKeyType {
  // Swift 使用用户和子用户名组成的登录名。
  KEY_TYPE_SWIFT,
  // S3 使用独立的访问标识。
  KEY_TYPE_S3,
  // 显式未识别的枚举值有别于请求初始的负值。
  KEY_TYPE_UNDEFINED
};

// 密钥添加入口依据当前用户是否已持有该键选择操作。
enum RGWKeyPoolOp {
  // 新记录需要补齐标识和秘密值。
  GENERATE_KEY,
  // 已有记录沿用原访问标识。
  MODIFY_KEY
};

// 区分可用于定位用户的几种身份线索。
enum RGWUserId {
  // 直接用用户标识读取主记录。
  RGW_USER_ID,
  // 通过 Swift 登录名解析用户。
  RGW_SWIFT_USERNAME,
  // 通过邮箱反查所属身份。
  RGW_USER_EMAIL,
  // 通过 S3 访问标识定位凭据所属用户。
  RGW_ACCESS_KEY,
};

/*
 * An RGWUser class along with supporting classes created
 * to support the creation of an RESTful administrative API
 */
// 一次管理请求共享的输入、查找结果和待写用户副本。
struct RGWUserAdminOpState {
  // user attributes
  // 请求独占 SAL 用户句柄，成员池借用其中的映射和能力集合。
  std::unique_ptr<rgw::sal::User> user;
  // 既可用作唯一邮箱查找条件，也可作为修改后的邮箱值。
  std::string user_email;
  // 创建必填的显示名，账户用户还受 IAM 名称约束。
  std::string display_name;
  // 改名操作的目标身份，旧身份仍由用户句柄提供。
  rgw_user new_user_id;
  // 默认禁止覆盖同名目标，开启后占位写入不要求排他。
  bool overwrite_new_user = false;
  // 以用户为所有者建桶时负值不限、零禁止创建，账户名下的桶另查账户上限。
  int32_t max_buckets{RGW_DEFAULT_MAX_BUCKETS};
  // 非零表示停用，传播到桶时需取反为启用标志。
  __u8 suspended{0};
  // 管理员身份标志，独立于下方管理能力集合。
  __u8 admin{0};
  // 系统用户标志，修改时可单独撤销。
  __u8 system{0};
  // 账户根身份请求值，启用前必须已有账户归属。
  __u8 account_root{0};
  // 请求携带的排他选项，改名占位另由覆盖开关决定。
  __u8 exclusive{0};
  // 是否在用户详情中返回所有者用量。
  __u8 fetch_stats{0};
  // 是否在查询详情时先同步各桶用量。
  __u8 sync_stats{0};
  // 待解析的管理能力描述，实际权限存放在用户资料内。
  std::string caps;
  // 请求保存的用户对象版本副本，写入还使用句柄自身的版本跟踪器。
  RGWObjVersionTracker objv;
  // 用户允许的操作类别掩码，与子用户访问权限分开。
  uint32_t op_mask{0};
  // 临时链接签名密钥按整数槽号更新。
  std::map<int, std::string> temp_url_keys;
  // 目标账户标识，空值不会解除当前账户归属。
  std::string account_id;
  // 用户的 IAM 路径，创建时省略则使用根路径。
  std::string path;
  // 可沿用元数据主区域给出的创建时间，缺省时新记录取本地时间。
  std::optional<ceph::real_time> create_date;

  // subuser attributes
  // 去除可选父用户前缀后的子用户短名。
  std::string subuser;
  // 子用户权限位，默认无权限与非法权限分开表示。
  uint32_t perm_mask{RGW_PERM_NONE};

  // key_attributes
  // 用于反查或写入的访问标识，Swift 命中后可改为组合名。
  std::string id; // access key
  // 请求提供的秘密值，可由生成选项替代。
  std::string key; // secret key
  // access keys fetched for a user in the middle of an op
  // 主区域返回的 S3 凭据表，非空时在保存前整体采用。
  std::map<std::string, RGWAccessKey> op_access_keys;
  // 负值表示等待上下文选择默认凭据协议。
  int32_t key_type{-1};
  // 密钥检查命中后置位，后续创建子用户可据此拒绝冲突。
  bool access_key_exist = false;
  // 未设置表示没有启停指令，显式假值可用于停用已有密钥。
  std::optional<bool> access_key_active;

  // 多因素认证设备标识集合，修改时支持整体清空。
  std::set<std::string> mfa_ids;

  // operation attributes
  // 初始化是否从存储查到了用户。
  bool existing_user{false};
  // 本地密钥查找结果，用于选择新增或修改。
  bool existing_key{false};
  // 子用户预查是否在父用户表中命中短名。
  bool existing_subuser{false};
  // 独立的邮箱存在标记，按邮箱命中的来源另记。
  bool existing_email{false};
  // 调用者是否提供过非空子用户参数。
  bool subuser_specified{false};
  // 要求生成新的秘密值。
  bool gen_secret{false};
  // 要求生成 S3 访问标识。
  bool gen_access{false};
  // 允许子用户检查接受待生成的空短名。
  bool gen_subuser{false};
  // 已通过访问标识设置接口提供非空值。
  bool id_specified{false};
  // 已提供非空秘密值，停止自动生成该部分。
  bool key_specified{false};
  // 类型设置接口已调用，默认推导也会置位。
  bool type_specified{false};
  // 标明协议由上下文推导，切换用户与子用户操作时可重新选择。
  bool key_type_setbycontext{false};   // key type set by user or subuser context
  // 删除用户时允许一并删除名下桶和内容。
  bool purge_data{false};
  // 请求清除关联凭据，删除子用户的实现会无条件尝试清理。
  bool purge_keys{false};
  // 标记已提供非空显示名。
  bool display_name_specified{false};
  // 区分省略邮箱与显式传空以删除邮箱。
  bool user_email_specified{false};
  // 为真时桶数上限覆盖配置或已有值。
  bool max_buckets_specified{false};
  // 区分保持原权限与显式设置为无权限。
  bool perm_specified{false};
  // 允许显式零掩码覆盖原操作范围。
  bool op_mask_specified{false};
  // 有非空能力描述需要在创建时合并。
  bool caps_specified{false};
  // 请求修改启停状态，恢复用户时同样置位。
  bool suspension_op{false};
  // 允许区分不改管理员身份和撤销身份。
  bool admin_specified{false};
  // 系统用户标志是否参与本次修改。
  bool system_specified{false};
  // 是否按请求重新选择根用户或普通本地用户类型。
  bool account_root_specified{false};
  // 外层据此决定是否进入密钥池。
  bool key_op{false};
  // 临时链接密钥表中有待覆盖的槽。
  bool temp_url_key_specified{false};
  // 直接按用户标识加载成功。
  bool found_by_uid{false};
  // 按唯一邮箱反查命中，用于报告邮箱冲突。
  bool found_by_email{false};
  // 通过 Swift 或 S3 凭据命中，用于报告密钥冲突。
  bool found_by_key{false};
  // 为真时即使设备列表为空也要替换旧集合。
  bool mfa_ids_specified{false};
 
  // req parameters
  // 请求内已有可供成员池修改的资料，新建时可早于存储成功。
  bool populated{false};
  // 身份查找阶段已执行，不能据此断定用户存在。
  bool initialized{false};
  // 预留的密钥参数检查标志，实际增删入口仍调用校验。
  bool key_params_checked{false};
  // 子用户参数检查状态位，不能代替短名命中结果。
  bool subuser_params_checked{false};
  // 用户参数检查状态位，与存储查找是否成功分开。
  bool user_params_checked{false};

  // 标明提供了单桶配额，避免套用网关默认值。
  bool bucket_quota_specified{false};
  // 标明提供了用户总配额，可以独立于单桶配额更新。
  bool user_quota_specified{false};
  // 请求携带单桶限速设置，不表示已经写入。
  bool bucket_ratelimit_specified{false};
  // 请求携带用户限速设置，与配额标志独立。
  bool user_ratelimit_specified{false};

  // 两种范围的配额共用请求容器，分别按指定标志取用。
  RGWQuota quota;
  // 暂存用户维度的速率限制。
  RGWRateLimitInfo user_ratelimit;
  // 暂存桶维度的速率限制。
  RGWRateLimitInfo bucket_ratelimit;

  // req parameters for listing user
  // 续列用户元数据的起点，空串从头开始。
  std::string marker{""};
  // 单次管理响应的用户数上限，执行时最多取一千条。
  uint32_t max_entries{1000};
  // 用户默认放置目标及存储类别。
  rgw_placement_rule default_placement; // user default placement
  // 仅在显式指定时替换原放置规则。
  bool default_placement_specified{false};

  // 用户放置标签列表，修改时整组替换。
  std::list<std::string> placement_tags;  // user default placement_tags
  // 区分省略标签和提交空列表。
  bool placement_tags_specified{false};

  // 提供访问标识后开启凭据操作并取消该部分的自动生成。
  void set_access_key(const std::string& access_key) {
    // 忽略空输入，保留已有生成选项。
    if (access_key.empty())
      return;

    id = access_key;
    id_specified = true;
    gen_access = false;
    key_op = true;
  }

  // 显式秘密值优先于之前设置的秘密值生成请求。
  void set_secret_key(const std::string& secret_key) {
    // 空值不代表要求清空原秘密值。
    if (secret_key.empty())
      return;

    key = secret_key;
    key_specified = true;
    gen_secret = false;
    key_op = true;
  }

  // 设置目标用户身份，空输入保留当前句柄身份。
  void set_user_id(const rgw_user& id);

  // 单独记录改名目标，不提前修改源用户。
  void set_new_user_id(const rgw_user& id) {
    // 空目标不会覆盖已有改名参数。
    if (id.empty())
      return;

    new_user_id = id;
  }
  // 控制改名能否以非排他方式写入目标占位记录。
  void set_overwrite_new_user(bool b) {
    overwrite_new_user = b;
  }

  // 空邮箱也标记为已指定，以允许删除旧邮箱。
  void set_user_email(const std::string& email) {
    user_email = email;
    user_email_specified = true;
  }

  // 显示名只接受非空更新。
  void set_display_name(const std::string& name) {
    // 空值保留旧显示名及原指定状态。
    if (name.empty())
      return;

    display_name = name;
    display_name_specified = true;
  }

  // 解析可选用户前缀并保存子用户短名。
  void set_subuser(std::string& _subuser);

  // 记录待增删的能力描述，空输入不触发能力操作。
  void set_caps(const std::string& _caps) {
    // 空描述不会清空用户的现有能力。
    if (_caps.empty())
      return;

    caps = _caps;
    caps_specified = true;
  }

  // 明确指定子用户权限，零值同样有效。
  void set_perm(uint32_t perm) {
    perm_mask = perm;
    perm_specified = true;
  }

  // 记录用户操作类别而非子用户权限位。
  void set_op_mask(uint32_t mask) {
    op_mask = mask;
    op_mask_specified = true;
  }

  // 同一槽号重复设置时以后一次的值为准。
  void set_temp_url_key(const std::string& key, int index) {
    temp_url_keys[index] = key;
    temp_url_key_specified = true;
  }

  // 记录选定协议，是否由上下文推导由调用方另行标记。
  void set_key_type(int32_t type) {
    key_type = type;
    type_specified = true;
  }

  // 保留曾经命中密钥的事实供创建子用户检查。
  void set_access_key_exist() {
    access_key_exist = true;
  }

  // 仅登记已有凭据的启停选项，单独调用不会置位 key_op。
  void set_access_key_active(bool active) {
    access_key_active = active;
  }

  // 登记停用或恢复请求，两种取值都会触发桶状态传播。
  void set_suspension(__u8 is_suspended) {
    suspended = is_suspended;
    suspension_op = true;
  }

  // 指定是否授予管理员身份，假值表示撤销。
  void set_admin(__u8 is_admin) {
    admin = is_admin;
    admin_specified = true;
  }

  // 独立指定系统用户状态。
  void set_system(__u8 is_system) {
    system = is_system;
    system_specified = true;
  }

  // 明确指定账户根身份，归属检查由执行阶段完成。
  void set_account_root(__u8 is_account_root) {
    account_root = is_account_root;
    account_root_specified = true;
  }

  // 保存请求排他选项，不改变目标覆盖开关。
  void set_exclusive(__u8 is_exclusive) {
    exclusive = is_exclusive;
  }

  // 选择是否读取并输出所有者用量。
  void set_fetch_stats(__u8 is_fetch_stats) {
    fetch_stats = is_fetch_stats;
  }

  // 选择是否先执行用量同步，不隐含输出统计。
  void set_sync_stats(__u8 is_sync_stats) {
    sync_stats = is_sync_stats;
  }

  // 将完整用户资料复制到请求持有的 SAL 句柄。
  void set_user_info(RGWUserInfo& user_info);

  // 同步句柄上的版本，供存储服务进行条件写入。
  void set_user_version_tracker(RGWObjVersionTracker& objv_tracker);

  // 设置桶数量上限并保留显式零值。
  void set_max_buckets(int32_t mb) {
    max_buckets = mb;
    max_buckets_specified = true;
  }

  // 返回当前扩展属性的副本。
  rgw::sal::Attrs get_attrs();

  // 用传入属性表替换句柄中的扩展属性。
  void set_attrs(rgw::sal::Attrs& attrs);

  // 要求生成访问标识并启用密钥处理。
  void set_gen_access() {
    gen_access = true;
    key_op = true;
  }

  // 单独请求生成秘密值也会进入凭据池。
  void set_gen_secret() {
    gen_secret = true;
    key_op = true;
  }

  // 仅对缺失的凭据部分请求自动生成。
  void set_generate_key() {
    // 已提供标识时保留原标识。
    if (id.empty())
      gen_access = true;
    // 缺少秘密值时独立请求生成。
    if (key.empty())
      gen_secret = true;
    key_op = true;
  }

  // 取消两个生成选项，仍保留密钥操作标志。
  void clear_generate_key() {
    gen_access = false;
    gen_secret = false;
  }

  // 请求清理凭据并标明本次涉及密钥。
  void set_purge_keys() {
    purge_keys = true;
    key_op = true;
  }

  // 将单桶配额作为显式值交给用户创建或修改。
  void set_bucket_quota(RGWQuotaInfo& quotas) {
    quota.bucket_quota = quotas;
    bucket_quota_specified = true;
  }

  // 将用户总配额与单桶配额分开登记。
  void set_user_quota(RGWQuotaInfo& quotas) {
    quota.user_quota = quotas;
    user_quota_specified = true;
  }

  // 保存单桶限速参数及其指定状态。
  void set_bucket_ratelimit(RGWRateLimitInfo& ratelimit) {
    bucket_ratelimit = ratelimit;
    bucket_ratelimit_specified = true;
  }

  // 保存用户级限速参数，不改桶级设置。
  void set_user_ratelimit(RGWRateLimitInfo& ratelimit) {
    user_ratelimit = ratelimit;
    user_ratelimit_specified = true;
  }

  // 按整组登记多因素认证标识，空集合可用于清除。
  void set_mfa_ids(const std::set<std::string>& ids) {
    mfa_ids = ids;
    mfa_ids_specified = true;
  }

  // 为用户指定默认放置规则。
  void set_default_placement(const rgw_placement_rule& _placement) {
    default_placement = _placement;
    default_placement_specified = true;
  }

  // 明确替换放置标签，包括替换为空列表。
  void set_placement_tags(const std::list<std::string>& _tags) {
    placement_tags = _tags;
    placement_tags_specified = true;
  }

  // 判断请求是否已有可修改资料，不能作为写入完成信号。
  bool is_populated() { return populated; }
  // 判断是否走过查找阶段，未命中也可完成初始化。
  bool is_initialized() { return initialized; }
  // 查询身份解析是否找到了存量用户。
  bool has_existing_user() { return existing_user; }
  // 判断添加凭据应走修改还是新建。
  bool has_existing_key() { return existing_key; }
  // 修改和删除子用户前读取短名预查结果。
  bool has_existing_subuser() { return existing_subuser; }
  // 读取单独登记的邮箱存在状态。
  bool has_existing_email() { return existing_email; }
  // 判断请求是否给过子用户参数，供默认协议选择。
  bool has_subuser() { return subuser_specified; }
  // 用户和子用户的组合操作据此决定是否同时处理凭据。
  bool has_key_op() { return key_op; }
  // 判断创建用户时是否还要解析管理能力。
  bool has_caps_op() { return caps_specified; }
  // 判断是否要把用户启停状态传播给各桶。
  bool has_suspension_op() { return suspension_op; }
  // 判断请求是否显式指定了子用户权限，零值也算指定。
  bool has_subuser_perm() { return perm_specified; }
  // 判断是否给出用户操作范围。
  bool has_op_mask() { return op_mask_specified; }
  // 判断 S3 标识能否由生成器补齐。
  bool will_gen_access() { return gen_access; }
  // 判断是否需要替换或生成秘密值。
  bool will_gen_secret() { return gen_secret; }
  // 检查空短名是否允许留待生成。
  bool will_gen_subuser() { return gen_subuser; }
  // 返回请求的密钥清理意图，子用户删除有独立的清理路径。
  bool will_purge_keys() { return purge_keys; }
  // 无此许可时用户仍有桶就拒绝删除。
  bool will_purge_data() { return purge_data; }
  // 返回与短名检查共用的生成选项。
  bool will_generate_subuser() { return gen_subuser; }
  // 判断单桶配额应取请求值还是沿用默认或旧值。
  bool has_bucket_quota() { return bucket_quota_specified; }
  // 判断是否覆盖用户级总配额。
  bool has_user_quota() { return user_quota_specified; }
  // 允许成员池访问已加载或刚构造的请求资料。
  void set_populated() { populated = true; }
  // 删除成功后使请求副本失效。
  void clear_populated() { populated = false; }
  // 标记身份查找已执行，允许各成员池绑定。
  void set_initialized() { initialized = true; }
  // 保存驱动查询是否命中用户。
  void set_existing_user(bool flag) { existing_user = flag; }
  // 记录当前凭据是否已在用户表中。
  void set_existing_key(bool flag) { existing_key = flag; }
  // 记录当前子用户名预查结果。
  void set_existing_subuser(bool flag) { existing_subuser = flag; }
  // 独立登记邮箱存在与否，不影响查找来源。
  void set_existing_email(bool flag) { existing_email = flag; }
  // 决定删除用户时是否允许清理其数据。
  void set_purge_data(bool flag) { purge_data = flag; }
  // 设置短名生成意图，调用本身不会生成名称。
  void set_generate_subuser(bool flag) { gen_subuser = flag; }
  // 返回停用值，传给桶启用接口时需取反。
  __u8 get_suspension_status() { return suspended; }
  // 读取当前协议，负值仍需按上下文解析。
  int32_t get_key_type() {return key_type; }
  // 读取先前密钥命中后保持的冲突标志。
  bool get_access_key_exist() {return access_key_exist; }
  // 读取子用户访问权限位，调用方另查是否显式指定。
  uint32_t get_subuser_perm() { return perm_mask; }
  // 返回请求中的桶数限制，未指定时创建流程另取配置。
  int32_t get_max_buckets() { return max_buckets; }
  // 返回用户级操作掩码。
  uint32_t get_op_mask() { return op_mask; }
  // 借出单桶配额，直接修改引用不会置位指定标志。
  RGWQuotaInfo& get_bucket_quota() { return quota.bucket_quota; }
  // 借出用户总配额，是否应用由独立标志决定。
  RGWQuotaInfo& get_user_quota() { return quota.user_quota; }
  // 返回请求内的设备集合引用。
  std::set<std::string>& get_mfa_ids() { return mfa_ids; }

  // 借用用户句柄，所有权仍在请求内。
  rgw::sal::User* get_user() { return user.get(); }
  // 返回句柄当前身份的引用。
  const rgw_user& get_user_id();
  // 返回解析后的子用户短名副本。
  std::string get_subuser() { return subuser; }
  // 返回访问标识，Swift 查找可将其改写为组合名。
  std::string get_access_key() { return id; }
  // 取请求提供的秘密值，自动生成结果另存入用户资料。
  std::string get_secret_key() { return key; }
  // 读取待解析的能力字符串。
  std::string get_caps() { return caps; }
  // 读取输入邮箱而非旧快照中的地址。
  std::string get_user_email() { return user_email; }
  // 读取请求显示名以决定是否覆盖原值。
  std::string get_display_name() { return display_name; }
  // 借出改名目标，当前用户标识尚不受影响。
  rgw_user& get_new_uid() { return new_user_id; }
  // 允许覆盖时目标占位写入会关闭排他选项。
  bool get_overwrite_new_user() const { return overwrite_new_user; }
  // 借出本次请求涉及的临时链接密钥槽。
  std::map<int, std::string>& get_temp_url_keys() { return temp_url_keys; }

  // 返回可原地修改的用户资料，需经保存才持久化。
  RGWUserInfo&  get_user_info();

  // 借出 Swift 登录名对应的凭据表。
  std::map<std::string, RGWAccessKey>* get_swift_keys();
  // 借出 S3 访问标识对应的凭据表。
  std::map<std::string, RGWAccessKey>* get_access_keys();
  // 借出短名对应的子用户记录表。
  std::map<std::string, RGWSubUser>* get_subusers();

  // 借出父用户的管理能力集合。
  RGWUserCaps* get_caps_obj();

  // 构造 Swift 登录名，用户或短名缺失时返回空串。
  std::string build_default_swift_kid();

  // 拼接随机后缀并保存候选短名，不负责唯一性查重。
  std::string generate_subuser();

  // 通过驱动构造匿名占位句柄，实际查找在用户初始化中进行。
  RGWUserAdminOpState(rgw::sal::Driver* driver);
};

class RGWUser;

// 在同一用户副本内维护 S3 与 Swift 凭据，支持延后保存。
class RGWAccessKeyPool
{
  // 借用父用户以提交修改，池本身不拥有存储句柄。
  RGWUser *user{nullptr};

  // 按忽略大小写的文本保存类型映射，实际查找分支使用请求枚举。
  std::map<std::string, int, ltstr_nocase> key_type_map;
  // 池内保留的用户标识，当前初始化直接检查请求身份。
  rgw_user user_id;
  // 借用父用户绑定的驱动，用于跨用户查重。
  rgw::sal::Driver* driver{nullptr};

  // 指向用户资料内以组合登录名为键的 Swift 表。
  std::map<std::string, RGWAccessKey> *swift_keys{nullptr};
  // 指向用户资料内以访问标识为键的 S3 表。
  std::map<std::string, RGWAccessKey> *access_keys{nullptr};

  // we don't want to allow keys for the anonymous user or a null user
  // 默认禁用，已初始化的非匿名用户成功绑定后才允许操作。
  bool keys_allowed{false};

private:
  // 保留的创建接口声明，当前新增路径调用下方的生成函数。
  int create_key(RGWUserAdminOpState& op_state, std::string *err_msg = NULL);
  // 补齐新凭据并检查跨用户冲突，仅修改内存表。
  int generate_key(const DoutPrefixProvider *dpp, 
                   RGWUserAdminOpState& op_state, optional_yield y,
		   std::string *err_msg = NULL);
  // 按已确认存在的访问标识替换凭据记录。
  int modify_key(RGWUserAdminOpState& op_state, std::string *err_msg = NULL);

  // 所属用户检查接口声明，实际生成路径通过驱动反查。
  int check_key_owner(RGWUserAdminOpState& op_state);
  // 在用户内查找旧键，必要时回填协议和组合标识。
  bool check_existing_key(RGWUserAdminOpState& op_state);
  // 检查用户状态并解析协议，删除时不强求秘密值。
  int check_op(RGWUserAdminOpState& op_state, std::string *err_msg = NULL);

  /* API Contract Fulfilment */
  // 根据命中结果选择新增或修改，延后时由外层写用户。
  int execute_add(const DoutPrefixProvider *dpp, 
                  RGWUserAdminOpState& op_state, std::string *err_msg,
		  bool defer_save, optional_yield y);
  // 从选定的协议表移除凭据，支持与其他修改合并保存。
  int execute_remove(const DoutPrefixProvider *dpp, 
                     RGWUserAdminOpState& op_state, std::string *err_msg,
		     bool defer_save, optional_yield y);
  // 清除指定子用户的一个 Swift 登录名和所有关联 S3 凭据。
  int remove_subuser_keys(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
			  bool defer_save, optional_yield y);

  // 供组合操作校验并添加凭据，可跳过本层保存。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save,
	  optional_yield y);
  // 内部删除入口允许推迟父用户更新。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
	     bool defer_save, optional_yield y);
public:
  // 绑定父用户，实际凭据表在初始化阶段取得。
  explicit RGWAccessKeyPool(RGWUser* usr);

  // 从请求借用两张表，拒绝匿名或未初始化身份。
  int init(RGWUserAdminOpState& op_state);

  /* API Contracted Methods */
  // 独立添加或修改凭据，成功路径包含用户更新。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
	  std::string *err_msg = NULL);
  // 独立移除凭据，未命中返回无效访问标识。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
	     std::string *err_msg = NULL);

  // 允许父用户将密钥操作纳入整份用户资料的写入。
  friend class RGWUser;
  // 允许子用户操作延后保存及清理全部关联凭据。
  friend class RGWSubUserPool;
};

// 管理父用户下的短名、访问权限及其关联凭据。
class RGWSubUserPool
{
  // 借用父用户以访问其密钥池并提交整份用户资料。
  RGWUser *user{nullptr};

  // 保留的身份字段，操作实际通过请求取得父用户身份。
  rgw_user user_id;
  // 构造时取得父用户的驱动指针。
  rgw::sal::Driver* driver{nullptr};
  // 绑定失败或匿名身份会关闭子用户操作。
  bool subusers_allowed{false};

  // 借用父用户资料中以短名为键的映射。
  std::map<std::string, RGWSubUser> *subuser_map{nullptr};

private:
  // 校验短名和权限，推导默认协议并记录子用户是否存在。
  int check_op(RGWUserAdminOpState& op_state, std::string *err_msg = NULL);

  /* API Contract Fulfillment */
  // 先准备凭据再插入短名，按需合并保存。
  int execute_add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save, optional_yield y);
  // 移除短名并尝试清理其全部凭据。
  int execute_remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save, optional_yield y);
  // 基于原记录选择性替换权限并处理密钥请求。
  int execute_modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save, optional_yield y);

  // 内部创建可将用户写入留给调用者。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save,
	  optional_yield y);
  // 内部删除先校验目标，再按指定时机写回。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save, optional_yield y);
  // 内部修改允许仅更新请求中的父用户副本。
  int modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg, bool defer_save);
public:
  // 关联父用户以便共用凭据和保存入口。
  explicit RGWSubUserPool(RGWUser *user);

  // 空短名或尚未绑定映射时返回未命中。
  bool exists(std::string subuser);
  // 绑定非匿名用户资料中的子用户表。
  int init(RGWUserAdminOpState& op_state);

  /* API contracted methods */
  // 独立创建时补齐缺失的密钥参数并保存父用户。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
	  std::string *err_msg = NULL);
  // 删除指定子用户并提交父用户变更。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);
  // 修改已有短名的权限或凭据并提交。
  int modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);

  // 父用户可调用带延后保存参数的内部接口。
  friend class RGWUser;
};

// 管理用户的网关管理能力，与对象访问权限分开。
class RGWUserCapPool
{
  // 借用当前用户资料中的管理能力集合。
  RGWUserCaps *caps{nullptr};
  // 身份或能力集合检查失败时阻止增删。
  bool caps_allowed{false};
  // 通过所属用户提交权限变更。
  RGWUser *user{nullptr};

private:
  // 解析并合并授权，组合创建时可推迟写入。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save,
	  optional_yield y);
  // 按描述撤销指定权限，可由外层统一提交。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, bool defer_save,
	     optional_yield y);

public:
  // 从父用户取得提交入口，能力集合稍后绑定。
  explicit RGWUserCapPool(RGWUser *user);

  // 要求请求已初始化且目标为非匿名用户。
  int init(RGWUserAdminOpState& op_state);

  /* API contracted methods */
  // 独立授权会把变更后的集合写回用户。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y,
	  std::string *err_msg = NULL);
  // 独立撤权返回权限解析或用户保存的错误。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);

  // 用户创建时可直接调用延后保存的能力接口。
  friend class RGWUser;
};

// 协调用户管理操作，用旧快照和请求中的待写副本驱动索引更新。
class RGWUser
{

private:
  // 修改前的用户资料供字段合并和索引比较，保存成功后换成新资料。
  RGWUserInfo old_info;
  // 借用 SAL 驱动执行用户查询、桶迁移和删除。
  rgw::sal::Driver* driver{nullptr};

  // 保留本次操作的目标身份，用于核对反查得到的用户。
  rgw_user user_id;
  // 表示本地旧快照可用，与请求内资料已填充的标志不同。
  bool info_stored{false};

  // 读到用户或保存成功后才允许复用快照。
  void set_populated() { info_stored = true; }
  // 切换存储、重新查找或成功删除后使快照失效。
  void clear_populated() { info_stored = false; }
  // 决定保存时能否传入旧资料。
  bool is_populated() { return info_stored; }

  // 拒绝匿名身份、目标不符或非法租户，并确定默认协议。
  int check_op(RGWUserAdminOpState&  req, std::string *err_msg);
  // 保存请求持有的用户，成功后更新本地快照。
  int update(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y);

  // 成员清理接口声明，当前存储初始化直接重建成员池。
  void clear_members();
  // 恢复匿名占位身份并作废旧快照。
  void init_default();

  /* API Contract Fulfillment */
  // 合并创建参数、默认配额、凭据和管理能力后写入。
  int execute_add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg,
		  optional_yield y);
  // 分页检查或清理两类桶，最后移除用户记录。
  int execute_remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state,
                    std::string *err_msg, optional_yield y);
  // 在旧快照上合并请求，并按需传播桶状态或转移归属。
  int execute_modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y);
  // 同租户内写目标占位、迁移桶并更新身份索引。
  int execute_rename(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, std::string *err_msg, optional_yield y);

public:
  // 构造成员池和匿名占位资料，尚未接入存储。
  RGWUser();

  // 指定驱动并解析请求身份，是否命中用户另查请求标志。
  int init(const DoutPrefixProvider *dpp, rgw::sal::Driver* storage, RGWUserAdminOpState& op_state,
	   optional_yield y);

  // 只绑定驱动并重建成员池，列举用户无需进一步加载。
  int init_storage(rgw::sal::Driver* storage);
  // 使用已绑定的驱动按请求条件查找用户。
  int init(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y);
  // 将密钥、子用户和能力池绑定到当前请求副本。
  int init_members(RGWUserAdminOpState& op_state);

  // 返回借用的驱动指针，绑定前可为空。
  rgw::sal::Driver* get_driver() { return driver; }

  /* API Contracted Members */
  // 与用户共同保存的管理能力操作入口。
  RGWUserCapPool caps;
  // 在请求副本中维护凭据的操作入口。
  RGWAccessKeyPool keys;
  // 负责短名和关联凭据的操作入口。
  RGWSubUserPool subusers;

  /* API Contracted Methods */
  // 创建用户，已有身份或缺少显示名时拒绝写入。
  int add(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);

  // 按请求决定能否清理名下数据并删除用户。
  int remove(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);

  // 改名可能已部分迁移桶，失败不提供整体回滚。
  int rename(RGWUserAdminOpState& op_state, optional_yield y, const DoutPrefixProvider *dpp, std::string *err_msg = NULL);

  /* remove an already populated RGWUser */
  // 仅声明的无请求删除重载，管理接口使用带请求的版本。
  int remove(std::string *err_msg = NULL);

  // 选择性修改用户资料及关联的桶状态。
  int modify(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, optional_yield y, std::string *err_msg = NULL);

  /* retrieve info from an existing user in the RGW system */
  // 重新初始化后复制请求资料，调用者另查用户存在标志。
  int info(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, RGWUserInfo& fetched_info, optional_yield y,
	   std::string *err_msg = NULL);

  /* info from an already populated RGWUser */
  // 仅读取本地有效快照，未加载或已失效时返回参数错误。
  int info (RGWUserInfo& fetched_info, std::string *err_msg = NULL);

  /* list the existing users */
  // 按标记列举用户元数据键并刷新分页响应。
  int list(const DoutPrefixProvider *dpp, RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher);

  // 凭据池可在独立操作后调用私有保存入口。
  friend class RGWAccessKeyPool;
  // 子用户池可合并保存权限和关联凭据。
  friend class RGWSubUserPool;
  // 能力池通过同一保存入口提交授权或撤权。
  friend class RGWUserCapPool;
};

/* Wrappers for admin API functionality */

// 将用户管理请求转交用户对象并转换管理接口错误和响应。
class RGWUserAdminOp_User
{
public:
  // 仅绑定存储，按用户元数据游标返回标识列表。
  static int list(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
                  RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher);

  // 查询存量用户，调用者决定是否展示凭据，统计选项由请求控制。
  static int info(const DoutPrefixProvider *dpp,
		  rgw::sal::Driver* driver,
                  RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		  bool dump_keys, optional_yield y);

  // 创建并返回已保存的用户详情，包含生成的凭据。
  static int create(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);

  // 更新后返回完整用户详情，未找到时转换为用户专用错误。
  static int modify(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher, optional_yield y);

  // 删除用户后只返回状态，不再生成用户详情。
  static int remove(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
                  RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher, optional_yield y);
};

// 管理已存在父用户下的子用户，创建和修改返回权限列表。
class RGWUserAdminOp_Subuser
{
public:
  // 为父用户添加短名及凭据，父用户不存在时拒绝。
  static int create(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);

  // 修改指定短名的权限或凭据并返回当前子用户列表。
  static int modify(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);

  // 删除短名和关联凭据，成功时无需输出列表。
  static int remove(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);
};

// 将管理请求接到用户密钥池，区分父用户缺失和凭据错误。
class RGWUserAdminOp_Key
{
public:
  // 添加或更新凭据并返回该协议下的密钥集合。
  static int create(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);

  // 删除单条凭据，只返回操作结果。
  static int remove(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);
};

// 管理接口按增量修改能力，响应返回完整的剩余集合。
class RGWUserAdminOp_Caps
{
public:
  // 为已有用户增加指定管理能力。
  static int add(const DoutPrefixProvider *dpp,
		 rgw::sal::Driver* driver,
		 RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		 optional_yield y);

  // 撤销指定能力，保留其他授权。
  static int remove(const DoutPrefixProvider *dpp,
		    rgw::sal::Driver* driver,
		    RGWUserAdminOpState& op_state, RGWFormatterFlusher& flusher,
		    optional_yield y);
};

// RADOS 用户控制器把 SAL 的可选参数转交用户服务。
class RGWUserCtl
{
  // 聚合控制器借用的区域和用户服务。
  struct Svc {
    // 区域服务由构造方提供，生命周期由外部管理。
    RGWSI_Zone *zone{nullptr};
    // 承接用户主记录和身份反查索引的读写。
    RGWSI_User *user{nullptr};
  // 构造时填入的服务指针集合。
  } svc;

  // 与用户控制器协作的其他控制器由初始化阶段接入。
  struct Ctl {
    // 借用桶控制器，接入之前指针为空。
    RGWBucketCtl *bucket{nullptr};
  // 保存后续注入的控制器引用。
  } ctl;

public:
  // 仅记录服务指针，不接管服务所有权。
  RGWUserCtl(RGWSI_Zone *zone_svc, RGWSI_User *user_svc);

  // 两个控制器就绪后再建立到桶控制器的引用。
  void init(RGWBucketCtl *bucket_ctl) {
    ctl.bucket = bucket_ctl;
  }

  // 返回当前绑定的桶控制器，初始化前可能为空。
  RGWBucketCtl *get_bucket_ctl() {
    return ctl.bucket;
  }

  // 按需接收用户读取结果，所有输出存储由调用者持有。
  struct GetParams {
    // 接收用户主记录的版本，供后续条件写入使用。
    RGWObjVersionTracker *objv_tracker{nullptr};
    // 接收修改时间，RADOS 反查路径返回的是索引时间。
    ceph::real_time *mtime{nullptr};
    // 直接按用户标识读取时可收集缓存依赖，反查入口不转交此项。
    rgw_cache_entry_info *cache_info{nullptr};
    // 接收用户对象上的扩展属性。
    std::map<std::string, bufferlist> *attrs{nullptr};

    // 默认只请求用户资料，不要求任何附加输出。
    GetParams() {}

    // 指定版本输出位置并允许继续链式选择其他输出。
    GetParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
      objv_tracker = _objv_tracker;
      return *this;
    }

    // 让查询同时返回修改时间。
    GetParams& set_mtime(ceph::real_time *_mtime) {
      mtime = _mtime;
      return *this;
    }

    // 为主记录查询提供缓存依赖的接收位置。
    GetParams& set_cache_info(rgw_cache_entry_info *_cache_info) {
      cache_info = _cache_info;
      return *this;
    }

    // 需要策略等扩展属性时传入结果表。
    GetParams& set_attrs(std::map<std::string, bufferlist> *_attrs) {
      attrs = _attrs;
      return *this;
    }
  };

  // 把用户写入约束和辅助资料组合为一次服务调用的参数。
  struct PutParams {
    // 可选的原资料指针，用于比较并清理旧身份索引。
    RGWUserInfo *old_info{nullptr};
    // 提供主记录的版本约束，RADOS 写入操作会复制这份跟踪器。
    RGWObjVersionTracker *objv_tracker{nullptr};
    // 写入使用的实时时间值，可由元数据同步方提供。
    ceph::real_time mtime;
    // 默认允许更新，排他创建时已有目标会引发冲突。
    bool exclusive{false};
    // 可选扩展属性表，指针由调用方持有。
    std::map<std::string, bufferlist> *attrs{nullptr};

    // 默认不提供旧资料、版本和属性，采用非排他写入。
    PutParams() {}

    // 指定与新资料做比较的旧快照，首次创建可传空。
    PutParams& set_old_info(RGWUserInfo *_info) {
      old_info = _info;
      return *this;
    }

    // 让写入沿用用户句柄的版本跟踪器。
    PutParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
      objv_tracker = _objv_tracker;
      return *this;
    }

    // 复制指定修改时间，不借用调用者的时间对象。
    PutParams& set_mtime(const ceph::real_time& _mtime) {
      mtime = _mtime;
      return *this;
    }

    // 设置是否要求目标不存在，改名默认启用。
    PutParams& set_exclusive(bool _exclusive) {
      exclusive = _exclusive;
      return *this;
    }

    // 传递与主记录一同写入的扩展属性。
    PutParams& set_attrs(std::map<std::string, bufferlist> *_attrs) {
      attrs = _attrs;
      return *this;
    }
  };

  // 删除用户主记录时可附加版本约束。
  struct RemoveParams {
    // 指向调用者持有的版本跟踪器，未提供时为空。
    RGWObjVersionTracker *objv_tracker{nullptr};

    // 默认不额外指定删除版本。
    RemoveParams() {}

    // 将删除与先前加载的用户版本关联。
    RemoveParams& set_objv_tracker(RGWObjVersionTracker *_objv_tracker) {
      objv_tracker = _objv_tracker;
      return *this;
    }
  };

  // 直接按用户标识读取资料，可请求全部附加输出。
  int get_info_by_uid(const DoutPrefixProvider *dpp, 
                      const rgw_user& uid, RGWUserInfo *info,
                      optional_yield y, const GetParams& params = {});
  // 通过邮箱反查用户，可返回版本、属性和索引时间。
  int get_info_by_email(const DoutPrefixProvider *dpp, 
                        const std::string& email, RGWUserInfo *info,
                        optional_yield y, const GetParams& params = {});
  // 通过 Swift 登录名定位用户，失败由服务返回。
  int get_info_by_swift(const DoutPrefixProvider *dpp, 
                        const std::string& swift_name, RGWUserInfo *info,
                        optional_yield y, const GetParams& params = {});
  // 按 S3 访问标识取得用户，签名验证由认证层另行完成。
  int get_info_by_access_key(const DoutPrefixProvider *dpp, 
                             const std::string& access_key, RGWUserInfo *info,
                             optional_yield y, const GetParams& params = {});

  // 只取扩展属性和可选版本，用户资料在内部接收。
  int get_attrs_by_uid(const DoutPrefixProvider *dpp, 
                       const rgw_user& user_id,
                       std::map<std::string, bufferlist> *attrs,
                       optional_yield y,
                       RGWObjVersionTracker *objv_tracker = nullptr);

  // 保存用户元数据并维护身份反查索引，不涉及桶内对象名。
  int store_info(const DoutPrefixProvider *dpp, 
                 const RGWUserInfo& info, optional_yield y,
                 const PutParams& params = {});
  // 先清关联索引再删主记录，主记录缺失或版本冲突均按成功处理。
  int remove_info(const DoutPrefixProvider *dpp, 
                  const RGWUserInfo& info, optional_yield y,
                  const RemoveParams& params = {});
};

// user metadata handler factory
// 创建用户元数据处理器并移交所有权，传入的服务须保持有效。
auto create_user_metadata_handler(RGWSI_User *user_svc)
    -> std::unique_ptr<RGWMetadataHandler>;
