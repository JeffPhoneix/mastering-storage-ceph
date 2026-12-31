// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <ctime>
#include <regex>
#include <boost/format.hpp>
#include <boost/algorithm/string/replace.hpp>

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"
#include "common/ceph_time.h"
#include "auth/Crypto.h"
#include "include/ceph_fs.h"
#include "common/iso_8601.h"

#include "include/types.h"
#include "rgw_string.h"

#include "rgw_account.h"
#include "rgw_b64.h"
#include "rgw_common.h"
#include "rgw_role.h"
#include "driver/rados/rgw_user.h"
#include "rgw_iam_policy.h"
#include "rgw_sts.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace STS {

// 将已签发的临时凭证写入 STS 成功响应。
void Credentials::dump(Formatter *f) const
{
  // 访问标识和密钥用于签名，会话令牌随后续请求一并提交。
  encode_json("AccessKeyId", accessKeyId , f);
  encode_json("Expiration", expiration , f);
  encode_json("SecretAccessKey", secretAccessKey , f);
  encode_json("SessionToken", sessionToken , f);
}

// 为用户或角色会话生成临时密钥对并封装可恢复的授权信息。
int Credentials::generateCredentials(const DoutPrefixProvider *dpp,
                          CephContext* cct,
                          const uint64_t& duration,
                          const boost::optional<std::string>& policy,
                          const boost::optional<std::string>& roleId,
                          const boost::optional<std::string>& role_session,
                          const boost::optional<std::vector<std::string>>& token_claims,
                          const boost::optional<std::vector<std::pair<std::string,std::string>>>& session_princ_tags,
                          boost::optional<rgw_user> user,
                          rgw::auth::Identity* identity)
{
  uuid_d accessKey, secretKey;
  // 两个缓冲区都为字符串结束符多留一字节。
  char accessKeyId_str[MAX_ACCESS_KEY_LEN + 1], secretAccessKey_str[MAX_SECRET_KEY_LEN + 1];

  //AccessKeyId
  // 为本次会话生成独立访问标识。
  gen_rand_alphanumeric_plain(cct, accessKeyId_str, sizeof(accessKeyId_str));
  accessKeyId = accessKeyId_str;

  //SecretAccessKey
  // 生成后续请求签名使用的临时密钥。
  gen_rand_alphanumeric_upper(cct, secretAccessKey_str, sizeof(secretAccessKey_str));
  secretAccessKey = secretAccessKey_str;

  //Expiration
  // 从同一时刻推算签发时间和按秒计的到期时间。
  real_clock::time_point t = real_clock::now();
  real_clock::time_point exp = t + std::chrono::seconds(duration);
  // 将到期时间转为后续认证可解析的绝对时间字符串。
  expiration = ceph::to_iso_8601(exp);

  //Session Token - Encrypt using AES
  // 缺少服务端配置密钥时停止签发，即使临时密钥对已经生成。
  if (cct->_conf->rgw_sts_key.empty()) {
    ldpp_dout(dpp, 1) << "ERROR: rgw sts key not set" << dendl;
    return -EINVAL;
  }

  string error;
  int ret;
  // 签发和后续 S3 解密共用同一配置解析入口。
  auto keyhandler = secret_to_handler(cct, cct->_conf->rgw_sts_key, error);
  // 无法构造处理器时按配置无效退出。
  if (! keyhandler) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid rgw sts key; " << error << dendl;
    return -EINVAL;
  }
  // 原始密钥回退可能成功，清除首次解码遗留的错误信息。
  error.clear();
  //Storing policy and roleId as part of token, so that they can be extracted
  // from the token itself for policy evaluation.
  SessionToken token;
  //authentication info
  // 将对外凭证和时间写进载荷，使认证端能恢复签名材料。
  token.access_key_id = accessKeyId;
  token.secret_access_key = secretAccessKey;
  token.expiration = expiration;
  token.issued_at = ceph::to_iso_8601(t);

  //Authorization info
  // 未提供会话策略时显式保存空文本。
  if (policy)
    token.policy = *policy;
  else
    token.policy = {};

  // 角色会话携带稳定标识，普通用户会话留空。
  if (roleId)
    token.roleId = *roleId;
  else
    token.roleId = {};

  // 有用户标识时复制该身份，否则构造空用户。
  if (user)
    token.user = *user;
  else {
    rgw_user u({}, {}, {});
    token.user = u;
  }

  // 仅外部身份路径传入签发者、受众和主体声明。
  if (token_claims) {
    token.token_claims = std::move(*token_claims);
  }

  // 用户会话继承已认证身份的账户名、权限位和身份类型。
  if (identity) {
    token.acct_name = identity->get_acct_name();
    token.perm_mask = identity->get_perm_mask();
    token.is_admin = identity->is_admin();
    token.acct_type = identity->get_identity_type();
  } else {
    // 角色会话不继承发起者的管理员标志和权限掩码。
    token.acct_name = {};
    token.perm_mask = 0;
    token.is_admin = 0;
    token.acct_type = TYPE_ROLE;
    // 此分支要求调用方已提供角色会话名。
    token.role_session = role_session.get();
  }

  // 存在主体标签时将其随授权上下文一起封装。
  if (session_princ_tags) {
    token.principal_tags = std::move(*session_princ_tags);
  }
  buffer::list input, enc_output;
  // 先按版本编码整个会话载荷，再交给密钥处理器。
  encode(token, input);

  // 用途编号十四与 S3 端解密一致，失败时直接返回底层错误。
  if (ret = keyhandler->encrypt_ext(cct, 14, input, enc_output, &error); ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: Encrypting session token returned an error !" << dendl;
    return ret;
  }

  bufferlist encoded_op;
  // 只对加密结果做传输编码，再补结束符以构造返回字符串。
  enc_output.encode_base64(encoded_op);
  encoded_op.append('\0');
  sessionToken = encoded_op.c_str();

  return ret;
}

// 输出角色会话的资源名和组合标识。
void AssumedRoleUser::dump(Formatter *f) const
{
  encode_json("Arn", arn , f);
  encode_json("AssumeRoleId", assumeRoleId , f);
}

// 从 IAM 角色标识派生 STS 会话身份，不访问存储。
int AssumedRoleUser::generateAssumedRoleUser(CephContext* cct,
                                              rgw::sal::Driver* driver,
                                              const string& roleId,
                                              const rgw::ARN& roleArn,
                                              const string& roleSessionName)
{
  // 在资源名副本上替换首个角色类型并追加会话名。
  string resource = std::move(roleArn.resource);
  boost::replace_first(resource, "role", "assumed-role");
  resource.append("/");
  resource.append(roleSessionName);
  
  // 使用 STS 服务和原资源的账户段构造会话 ARN。
  rgw::ARN assumed_role_arn(rgw::Partition::aws,
                                  rgw::Service::sts,
                                  "", roleArn.account, resource);
  arn = assumed_role_arn.to_string();

  //Assumeroleid = roleid:rolesessionname
  // 组合标识以稳定角色标识为前缀，后接请求指定的会话名。
  assumeRoleId = roleId + ":" + roleSessionName;

  return 0;
}

// 收集公共请求字段并推迟报告时长转换错误。
AssumeRoleRequestBase::AssumeRoleRequestBase( CephContext* cct,
                                              const string& duration,
                                              const string& iamPolicy,
                                              const string& roleArn,
                                              const string& roleSessionName)
  : cct(cct), iamPolicy(iamPolicy), roleArn(roleArn), roleSessionName(roleSessionName)
{
  // 最短会话时间来自配置，最长时间需要加载角色后才能确定。
  MIN_DURATION_IN_SECS = cct->_conf->rgw_sts_min_session_duration;
  // 未指定时长时采用一小时，仍需通过上下限检查。
  if (duration.empty()) {
    this->duration = DEFAULT_DURATION_IN_SECS;
  } else {
    // 严格按十进制解析，并保存错误文本供后续判断。
    this->duration = strict_strtoll(duration.c_str(), 10, &this->err_msg);
  }
}

// 两种扮演请求在填入角色上限后共用此校验。
int AssumeRoleRequestBase::validate_input(const DoutPrefixProvider *dpp) const
{
  // 转换错误文本非空表示时长解析失败。
  if (!err_msg.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: error message is empty !" << dendl;
    return -EINVAL;
  }

  // 请求秒数必须同时满足网关最小值和角色最大值。
  if (duration < MIN_DURATION_IN_SECS ||
          duration > MAX_DURATION_IN_SECS) {
    ldpp_dout(dpp, 0) << "ERROR: Incorrect value of duration: " << duration << dendl;
    return -EINVAL;
  }

  // 空策略跳过长度检查，非空策略超限返回专用错误。
  if (! iamPolicy.empty() &&
          (iamPolicy.size() < MIN_POLICY_SIZE || iamPolicy.size() > MAX_POLICY_SIZE)) {
    ldpp_dout(dpp, 0) << "ERROR: Incorrect size of iamPolicy: " << iamPolicy.size() << dendl;
    return -ERR_PACKED_POLICY_TOO_LARGE;
  }

  // 此处只限制非空 ARN 的长度，资源结构由解析路径判断。
  if (! roleArn.empty() &&
          (roleArn.size() < MIN_ROLE_ARN_SIZE || roleArn.size() > MAX_ROLE_ARN_SIZE)) {
    ldpp_dout(dpp, 0) << "ERROR: Incorrect size of roleArn: " << roleArn.size() << dendl;
    return -EINVAL;
  }

  // 仅对已提供的会话名执行长度和字符集检查。
  if (! roleSessionName.empty()) {
    // 超出两到六十四字节范围时拒绝。
    if (roleSessionName.size() < MIN_ROLE_SESSION_SIZE || roleSessionName.size() > MAX_ROLE_SESSION_SIZE) {
      ldpp_dout(dpp, 0) << "ERROR: Either role session name is empty or role session size is incorrect: " << roleSessionName.size() << dendl;
      return -EINVAL;
    }

    // 整个名称都必须匹配允许的字符集合。
    std::regex regex_roleSession("[A-Za-z0-9_=,.@-]+");
    if (! std::regex_match(roleSessionName, regex_roleSession)) {
      ldpp_dout(dpp, 0) << "ERROR: Role session name is incorrect: " << roleSessionName << dendl;
      return -EINVAL;
    }
  }

  return 0;
}

// 外部身份请求额外检查提供方标识。
int AssumeRoleWithWebIdentityRequest::validate_input(const DoutPrefixProvider *dpp) const
{
  // 缺省提供方时跳过专有长度检查。
  if (! providerId.empty()) {
    // 非空值须满足提供方标识的上下限。
    if (providerId.length() < MIN_PROVIDER_ID_LEN ||
          providerId.length() > MAX_PROVIDER_ID_LEN) {
      ldpp_dout(dpp, 0) << "ERROR: Either provider id is empty or provider id length is incorrect: " << providerId.length() << dendl;
      return -EINVAL;
    }
  }
  // 继续检查会话秒数、策略和角色参数。
  return AssumeRoleRequestBase::validate_input(dpp);
}

// 检查普通角色请求附加字段的格式。
int AssumeRoleRequest::validate_input(const DoutPrefixProvider *dpp) const
{
  // 未提供外部标识时无需检查其长度和字符。
  if (! externalId.empty()) {
    // 长度不合要求时直接返回参数错误。
    if (externalId.length() < MIN_EXTERNAL_ID_LEN ||
          externalId.length() > MAX_EXTERNAL_ID_LEN) {
      ldpp_dout(dpp, 0) << "ERROR: Either external id is empty or external id length is incorrect: " << externalId.length() << dendl;
      return -EINVAL;
    }

    // 全串匹配允许外部标识使用斜杠和冒号。
    std::regex regex_externalId("[A-Za-z0-9_=,.@:/-]+");
    if (! std::regex_match(externalId, regex_externalId)) {
      ldpp_dout(dpp, 0) << "ERROR: Invalid external Id: " << externalId << dendl;
      return -EINVAL;
    }
  }
  // 仅在传入认证设备标识时校验。
  if (! serialNumber.empty()){
    // 设备标识长度独立于外部标识。
    if (serialNumber.size() < MIN_SERIAL_NUMBER_SIZE || serialNumber.size() > MAX_SERIAL_NUMBER_SIZE) {
      ldpp_dout(dpp, 0) << "Either serial number is empty or serial number length is incorrect: " << serialNumber.size() << dendl;
      return -EINVAL;
    }

    // 拒绝包含允许集合以外字符的设备标识。
    std::regex regex_serialNumber("[A-Za-z0-9_=/:,.@-]+");
    if (! std::regex_match(serialNumber, regex_serialNumber)) {
      ldpp_dout(dpp, 0) << "Incorrect serial number: " << serialNumber << dendl;
      return -EINVAL;
    }
  }
  // 非空验证码只检查长度，此处不执行多因素认证。
  if (! tokenCode.empty() && tokenCode.size() != TOKEN_CODE_SIZE) {
    ldpp_dout(dpp, 0) << "Either token code is empty or token code size is invalid: " << tokenCode.size() << dendl;
    return -EINVAL;
  }

  // 专有字段通过后仍须满足角色的会话约束。
  return AssumeRoleRequestBase::validate_input(dpp);
}

// 按 ARN 查找角色并核实路径，成功后由当前服务持有结果。
std::tuple<int, rgw::sal::RGWRole*> STSService::getRoleInfo(const DoutPrefixProvider *dpp,
                                                 const string& arn,
						 optional_yield y)
{
  // 仅在资源名可解析时访问角色存储。
  if (auto r_arn = rgw::ARN::parse(arn); r_arn) {
    // 取最后一个斜杠之后的短名用于名称索引。
    auto pos = r_arn->resource.find_last_of('/');
    string roleName = r_arn->resource.substr(pos + 1);
    // 先把账户段当作租户，再识别正式账户号。
    string tenant = r_arn->account;

    rgw_account_id account;
    // 符合账户号格式时切换到账号查找并清空租户参数。
    if (rgw::account::validate_id(tenant)) {
      account = std::move(tenant);
      tenant.clear();
    }

    // 先用局部句柄加载，路径通过前不替换服务中的角色。
    std::unique_ptr<rgw::sal::RGWRole> role = driver->get_role(roleName, tenant, account);
    // 按名字加载失败时禁止返回未初始化的角色。
    if (int ret = role->load_by_name(dpp, y); ret < 0) {
      // 仅把未找到转换为 STS 角色错误，其他存储错误保持原值。
      if (ret == -ENOENT) {
        ldpp_dout(dpp, 0) << "Role doesn't exist: " << roleName << dendl;
        ret = -ERR_NO_ROLE_FOUND;
      }
      return make_tuple(ret, nullptr);
    } else {
      // 用首尾斜杠界定资源名中的角色路径。
      auto path_pos = r_arn->resource.find('/');
      string path;
      // 两个位置相同时按根路径处理。
      if (path_pos == pos) {
        path = "/";
      } else {
        // 保留路径两侧斜杠以匹配存储中的格式。
        path = r_arn->resource.substr(path_pos, ((pos - path_pos) + 1));
      }
      string r_path = role->get_path();
      // 名字命中但路径不同仍拒绝访问。
      if (path != r_path) {
        ldpp_dout(dpp, 0) << "Invalid Role ARN: Path in ARN does not match with the role path: " << path << " " << r_path << dendl;
        return make_tuple(-EACCES, nullptr);
      }
      // 服务接管成功加载的对象，返回指针只供借用。
      this->role = std::move(role);
      return make_tuple(0, this->role.get());
    }
  } else {
    ldpp_dout(dpp, 0) << "Invalid role arn: " << arn << dendl;
    // ARN 解析失败时返回参数错误和空指针。
    return make_tuple(-EINVAL, nullptr);
  }
}

// 使用 Web 身份权限检查时加载的角色签发会话。
AssumeRoleWithWebIdentityResponse STSService::assumeRoleWithWebIdentity(const DoutPrefixProvider *dpp, AssumeRoleWithWebIdentityRequest& req)
{
  AssumeRoleWithWebIdentityResponse response;
  // 在可能提前返回之前初始化策略占比。
  response.assumeRoleResp.packedPolicySize = 0;
  std::vector<string> token_claims;

  // 仅当请求未给提供方时才用签发者填充响应字段。
  if (req.getProviderId().empty()) {
    response.providerId = req.getIss();
  }
  // 受众和主体直接取自已解析的外部声明。
  response.aud = req.getAud();
  response.sub = req.getSub();

  // 按声明名和值拼接三条记录，交由令牌携带。
  token_claims.emplace_back(string("iss") + ":" + req.getIss());
  token_claims.emplace_back(string("aud") + ":" + req.getAud());
  token_claims.emplace_back(string("sub") + ":" + req.getSub());

  //Get the role info which is being assumed
  // 再解析请求资源名以生成会话 ARN，此处不重新查询角色。
  boost::optional<rgw::ARN> r_arn = rgw::ARN::parse(req.getRoleARN());
  // 解析失败通过内嵌的角色响应返回。
  if (r_arn == boost::none) {
    ldpp_dout(dpp, 0) << "Error in parsing role arn: " << req.getRoleARN() << dendl;
    response.assumeRoleResp.retCode = -EINVAL;
    return response;
  }

  // 依赖同一服务在权限检查阶段已成功保存角色。
  string roleId = role->get_id();
  uint64_t roleMaxSessionDuration = role->get_max_session_duration();
  // 先设置该角色的最长秒数，校验才能判断请求是否越界。
  req.setMaxDuration(roleMaxSessionDuration);

  //Validate input
  // 校验失败保留具体状态，不再生成用户或凭证。
  response.assumeRoleResp.retCode = req.validate_input(dpp);
  if (response.assumeRoleResp.retCode < 0) {
    return response;
  }

  //Calculate PackedPolicySize
  string policy = req.getPolicy();
  // 先做整数除法再乘一百，未满上限的文档得到零。
  response.assumeRoleResp.packedPolicySize = (policy.size() / req.getMaxPolicySize()) * 100;

  //Generate Assumed Role User
  // 用已加载的角色标识和请求会话名生成响应身份。
  response.assumeRoleResp.retCode = response.assumeRoleResp.user.generateAssumedRoleUser(cct,
                                                                                          driver,
                                                                                          roleId,
                                                                                          r_arn.get(),
                                                                                          req.getRoleSessionName());
  // 身份生成失败时不再签发临时密钥。
  if (response.assumeRoleResp.retCode < 0) {
    return response;
  }

  //Generate Credentials
  //Role and Policy provide the authorization info, user id and applier info are not needed
  // 传入用户标识、外部声明和标签，空身份指针选择角色授权分支。
  response.assumeRoleResp.retCode = response.assumeRoleResp.creds.generateCredentials(dpp, cct, req.getDuration(),
                                                                                      req.getPolicy(), roleId,
                                                                                      req.getRoleSessionName(),
                                                                                      token_claims,
                                                                                      req.getPrincipalTags(),
                                                                                      user_id, nullptr);
  // 凭证生成出错时把错误留给 REST 层，避免输出部分结果。
  if (response.assumeRoleResp.retCode < 0) {
    return response;
  }

  // 完成所有步骤后统一报告成功。
  response.assumeRoleResp.retCode = 0;
  return response;
}

// 普通角色扮演在授权之后再次查询目标角色。
AssumeRoleResponse STSService::assumeRole(const DoutPrefixProvider *dpp, 
                                          AssumeRoleRequest& req,
					  optional_yield y)
{
  AssumeRoleResponse response;
  response.packedPolicySize = 0;

  // 重新按请求 ARN 加载，校验路径并更新服务持有的快照。
  auto [ret, r] = getRoleInfo(dpp, req.getRoleARN(), y);
  // 查询失败时不使用此前缓存的角色。
  if (ret < 0) {
    response.retCode = ret;
    return response;
  }

  // 上一步已成功解析相同的 ARN，这里取其结构构造会话身份。
  boost::optional<rgw::ARN> r_arn = rgw::ARN::parse(req.getRoleARN());

  // 从本轮加载结果取得稳定标识和时长上限。
  string roleId = r->get_id();
  uint64_t roleMaxSessionDuration = r->get_max_session_duration();
  req.setMaxDuration(roleMaxSessionDuration);

  //Validate input
  // 传入角色上限后校验附加参数及会话限制。
  response.retCode = req.validate_input(dpp);
  // 任何校验错误都在生成凭证之前返回。
  if (response.retCode < 0) {
    return response;
  }

  //Calculate PackedPolicySize
  string policy = req.getPolicy();
  // 按整数商计算占比，不足最大字节数时结果为零。
  response.packedPolicySize = (policy.size() / req.getMaxPolicySize()) * 100;

  //Generate Assumed Role User
  // 先生成返回给调用者的扮演身份。
  response.retCode = response.user.generateAssumedRoleUser(cct, driver, roleId, r_arn.get(), req.getRoleSessionName());
  // 失败时保留状态并跳过凭证生成。
  if (response.retCode < 0) {
    return response;
  }

  //Generate Credentials
  //Role and Policy provide the authorization info, user id and applier info are not needed
  // 角色分支带入用户标识和会话名，省略外部声明及主体标签。
  response.retCode = response.creds.generateCredentials(dpp, cct, req.getDuration(),
                                              req.getPolicy(), roleId,
                                              req.getRoleSessionName(),
                                              boost::none,
                                              boost::none,
                                              user_id, nullptr);
  // 签发失败时由上层按状态码决定错误响应。
  if (response.retCode < 0) {
    return response;
  }

  // 成功后返回身份、凭证及策略占比。
  response.retCode = 0;
  return response;
}

// 构造用户会话请求，时长范围由 REST 参数阶段检查。
GetSessionTokenRequest::GetSessionTokenRequest(const string& duration, const string& serialNumber, const string& tokenCode)
{
  // 未指定时长时按一小时计算。
  if (duration.empty()) {
    this->duration = DEFAULT_DURATION_IN_SECS;
  } else {
    // 显式时长转换为无符号秒数，转换异常未在本函数捕获。
    this->duration = stoull(duration);
  }
  // 保存设备信息，下面的签发调用只读取请求时长。
  this->serialNumber = serialNumber;
  this->tokenCode = tokenCode;
}

// 直接依据当前已认证用户生成会话，无需查找角色。
GetSessionTokenResponse STSService::getSessionToken(const DoutPrefixProvider *dpp, GetSessionTokenRequest& req)
{
  int ret;
  Credentials cred;

  //Generate Credentials
  // 省略角色和策略等可选字段，传入身份以复制当前权限信息。
  if (ret = cred.generateCredentials(dpp, cct,
                                      req.getDuration(),
                                      boost::none,
                                      boost::none,
                                      boost::none,
                                      boost::none,
                                      boost::none,
                                      user_id,
                                      identity); ret < 0) {
    // 返回值仍含凭证对象，调用者须先检查错误码。
    return make_tuple(ret, cred);
  }

  // 零状态表示临时凭证已生成。
  return make_tuple(0, cred);
}

// 暴露密钥对象内部的处理器引用，供配置解析结果移交。
class ExposedCryptoKey : public CryptoKey {// XXX do better fix
public:
  // 返回共享指针本身的引用，使调用方可以交换所有权。
  std::shared_ptr<CryptoKeyHandler> & get_key_handler() {
    return ckh;
  }
};

// 优先解析序列化密钥，指定解码异常时尝试兼容原始字节配置。
std::shared_ptr<CryptoKeyHandler> secret_to_handler(CephContext* cct,
  const std::string &secret, std::string &error)
{
  std::shared_ptr<CryptoKeyHandler> r;
  CryptoKey key;
  bool good = false;
  try {
    // 先按 Base64 包装的密钥对象解码。
    key.decode_base64(secret);
    good = true;
  // 输入截断时保留失败原因并继续尝试原始格式。
  } catch (const ceph::buffer::end_of_buffer& e) {
    error = "decode failed; end of buffer";
  // 格式错误也允许进入兼容路径。
  } catch (const ceph::buffer::malformed_input& e) {
    error = "decode failed; maiformed input";
  }
  // 密钥对象解码成功后直接取出处理器。
  if (good) {
    ExposedCryptoKey *ep = (ExposedCryptoKey*)& key;
    // 交换共享指针，使返回值在局部密钥销毁后仍持有处理器。
    r.swap(ep->get_key_handler());
  } else {
    std::shared_ptr<CryptoHandler> cryptohandler;
    int len = secret.length();
    int ret;
    // 兼容路径按原始字符串字节数选择处理器。
    switch(len) {
    // 十六字节配置使用 AES 处理器。
    case 16:
      cryptohandler = cct->get_crypto_manager()->get_handler(CEPH_CRYPTO_AES);
      break;
    // 三十二字节配置选择 AES256KRB5 处理器。
    case 32:
      cryptohandler = cct->get_crypto_manager()->get_handler(CEPH_CRYPTO_AES256KRB5);
      break;
    default:
      ;
    }
    // 没有匹配处理器时保留解码错误并返回空指针。
    if (!cryptohandler) {
      // fail invalid length (return decode failed)
    } else {
      // 保留指定字节长度交给所选实现验证。
      buffer::ptr bp(secret.c_str(), len);
      ret = cryptohandler->validate_secret(bp);
      // 原始密钥未通过验证时更新错误原因。
      if (ret < 0) {
        error = "invalid secret";
      } else {
        // 验证通过才创建处理器并交由共享指针管理。
        r.reset(cryptohandler->get_key_handler(bp, error));
      }
    }
  }
  // 调用者通过指针是否为空判定成功，回退成功时错误文本可能仍有旧值。
  return r;
}
}
