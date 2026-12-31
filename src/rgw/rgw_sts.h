// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_role.h"
#include "rgw_auth.h"
#include "rgw_web_idp.h"

namespace STS {

// 两种角色请求共用会话时长、策略及资源名校验。
class AssumeRoleRequestBase {
protected:
  // 非空会话策略的最小字节数。
  static constexpr uint64_t MIN_POLICY_SIZE = 1;
  // 策略长度上限也用作响应中占比的分母。
  static constexpr uint64_t MAX_POLICY_SIZE = 2048;
  // 未传时长时默认一小时。
  static constexpr uint64_t DEFAULT_DURATION_IN_SECS = 3600;
  // 非空角色资源名至少两个字节。
  static constexpr uint64_t MIN_ROLE_ARN_SIZE = 2;
  // 限制角色资源名的总字节数。
  static constexpr uint64_t MAX_ROLE_ARN_SIZE = 2048;
  // 非空会话名至少两个字节。
  static constexpr uint64_t MIN_ROLE_SESSION_SIZE = 2;
  // 会话名最多六十四字节。
  static constexpr uint64_t MAX_ROLE_SESSION_SIZE = 64;
  // 构造时从网关配置读取最短秒数。
  uint64_t MIN_DURATION_IN_SECS;
  // 必须在校验前从已加载角色填入最长秒数。
  uint64_t MAX_DURATION_IN_SECS;
  // 借用网关上下文读取会话配置。
  CephContext* cct;
  // 请求的有效期，单位为秒。
  uint64_t duration;
  // 保存十进制时长解析错误供校验阶段拒绝。
  std::string err_msg;
  // 随令牌传递的会话限制策略。
  std::string iamPolicy;
  // 指定待扮演角色的完整 ARN。
  std::string roleArn;
  // 用于区分同一角色的不同会话。
  std::string roleSessionName;
public:
  // 复制请求字段并解析时长，角色上限稍后设置。
  AssumeRoleRequestBase(CephContext* cct,
                        const std::string& duration,
                        const std::string& iamPolicy,
                        const std::string& roleArn,
                        const std::string& roleSessionName);
  // 提供角色查找所用的资源名。
  const std::string& getRoleARN() const { return roleArn; }
  // 提供拼接会话身份的名称。
  const std::string& getRoleSessionName() const { return roleSessionName; }
  // 从基类取得实际传入的策略原文。
  const std::string& getPolicy() const {return iamPolicy; }
  // 返回计算策略占比的固定字节上限。
  static const uint64_t& getMaxPolicySize() { return MAX_POLICY_SIZE; }
  // 按目标角色更新本次请求的时长上限。
  void setMaxDuration(const uint64_t& maxDuration) { MAX_DURATION_IN_SECS = maxDuration; }
  // 提供生成到期时间所需的秒数。
  const uint64_t& getDuration() const { return duration; }
  // 拒绝转换失败、超出时限或格式不符的请求。
  int validate_input(const DoutPrefixProvider *dpp) const;
};

// 携带外部身份声明和会话标签的角色请求。
class AssumeRoleWithWebIdentityRequest : public AssumeRoleRequestBase {
  // 显式提供的身份提供方标识至少四字节。
  static constexpr uint64_t MIN_PROVIDER_ID_LEN = 4;
  // 提供方标识最多两千零四十八字节。
  static constexpr uint64_t MAX_PROVIDER_ID_LEN = 2048;
  // 可选提供方参数，缺省时响应取签发者。
  std::string providerId;
  // 此同名成员未由下方构造器赋值，策略访问器读取基类成员。
  std::string iamPolicy;
  // 外部令牌的签发者声明。
  std::string iss;
  // 外部身份的主体标识。
  std::string sub;
  // 外部令牌面向的受众。
  std::string aud;
  // 权限检查后传给会话令牌的主体标签。
  std::vector<std::pair<std::string,std::string>> session_princ_tags;
public:
  // 将通用策略交给基类，另存外部声明和标签。
  AssumeRoleWithWebIdentityRequest( CephContext* cct,
                      const std::string& duration,
                      const std::string& providerId,
                      const std::string& iamPolicy,
                      const std::string& roleArn,
                      const std::string& roleSessionName,
                      const std::string& iss,
                      const std::string& sub,
                      const std::string& aud,
                      std::vector<std::pair<std::string,std::string>> session_princ_tags)
    : AssumeRoleRequestBase(cct, duration, iamPolicy, roleArn, roleSessionName),
      providerId(providerId), iss(iss), sub(sub), aud(aud), session_princ_tags(session_princ_tags) {}
  // 判断请求是否显式指定提供方。
  const std::string& getProviderId() const { return providerId; }
  // 提供令牌签发者及缺省提供方值。
  const std::string& getIss() const { return iss; }
  // 返回写入响应和声明集合的受众。
  const std::string& getAud() const { return aud; }
  // 返回写入会话的主体标识。
  const std::string& getSub() const { return sub; }
  // 借用请求保存的标签列表供签发时复制。
  const std::vector<std::pair<std::string,std::string>>& getPrincipalTags() const { return session_princ_tags; }
  // 先验证可选提供方长度，再做公共检查。
  int validate_input(const DoutPrefixProvider *dpp) const;
};

// 普通角色请求另带外部标识和可选的多因素认证字段。
class AssumeRoleRequest : public AssumeRoleRequestBase {
  // 非空外部标识的最小字节数。
  static constexpr uint64_t MIN_EXTERNAL_ID_LEN = 2;
  // 外部标识长度上限，含端点。
  static constexpr uint64_t MAX_EXTERNAL_ID_LEN = 1224;
  // 非空设备序列号至少九字节。
  static constexpr uint64_t MIN_SERIAL_NUMBER_SIZE = 9;
  // 设备序列号最多二百五十六字节。
  static constexpr uint64_t MAX_SERIAL_NUMBER_SIZE = 256;
  // 提供验证码时只在这里限定六字节长度。
  static constexpr uint64_t TOKEN_CODE_SIZE = 6;
  // 用于扮演角色请求的外部标识。
  std::string externalId;
  // 请求中的认证设备序列号。
  std::string serialNumber;
  // 请求提供的临时验证码文本。
  std::string tokenCode;
public:
  // 保存专有字段并委托基类解析会话公共参数。
  AssumeRoleRequest(CephContext* cct,
                    const std::string& duration,
                    const std::string& externalId,
                    const std::string& iamPolicy,
                    const std::string& roleArn,
                    const std::string& roleSessionName,
                    const std::string& serialNumber,
                    const std::string& tokenCode)
    : AssumeRoleRequestBase(cct, duration, iamPolicy, roleArn, roleSessionName),
      externalId(externalId), serialNumber(serialNumber), tokenCode(tokenCode){}
  // 检查可选字段的格式和公共参数。
  int validate_input(const DoutPrefixProvider *dpp) const;
};

// 为当前身份申请临时凭证，无需目标角色。
class GetSessionTokenRequest {
protected:
  // REST 层检查显式时长时使用的最低秒数。
  static constexpr uint64_t MIN_DURATION_IN_SECS = 900;
  // 缺省有效期为三千六百秒。
  static constexpr uint64_t DEFAULT_DURATION_IN_SECS = 3600;
  // 供签发逻辑计算过期时间的秒数。
  uint64_t duration;
  // 保存传入的认证设备编号。
  std::string serialNumber;
  // 保存传入的验证码，本类不核验其真伪。
  std::string tokenCode;

public:
  // 解析可选时长并保存设备信息。
  GetSessionTokenRequest(const std::string& duration, const std::string& serialNumber, const std::string& tokenCode);

  // 返回签发用户会话所用的时长。
  const uint64_t& getDuration() const { return duration; }
  // 将最低时长提供给协议参数检查。
  static const uint64_t& getMinDuration() { return MIN_DURATION_IN_SECS; }
};

// 封装响应中代表本次扮演会话的身份。
class AssumedRoleUser {
  // 使用 STS 服务名的会话资源标识。
  std::string arn;
  // 由角色标识和会话名组合的标识。
  std::string assumeRoleId;
public:
  // 从角色资源和会话名构造外部身份，不创建持久用户。
  int generateAssumedRoleUser( CephContext* cct,
                                rgw::sal::Driver* driver,
                                const std::string& roleId,
                                const rgw::ARN& roleArn,
                                const std::string& roleSessionName);
  // 返回已生成的会话 ARN。
  const std::string& getARN() const { return arn; }
  // 返回角色标识与会话名的组合。
  const std::string& getAssumeRoleId() const { return assumeRoleId; }
  // 输出扮演者身份字段供 REST 回包。
  void dump(Formatter *f) const;
};

// 加密前的会话载荷，后续 S3 请求解密后据此恢复身份。
struct SessionToken {
  // 与临时请求访问标识对应。
  std::string access_key_id;
  // 后续请求验证签名所需的临时密钥。
  std::string secret_access_key;
  // 用于拒绝过期请求的绝对时间。
  std::string expiration;
  // 限制该次会话权限的策略文本。
  std::string policy;
  // 凭此标识重新加载角色及其当前权限。
  std::string roleId;
  // 签发时带入的用户标识。
  rgw_user user;
  // 用户会话从已认证身份取得的账户名。
  std::string acct_name;
  // 用户身份的权限掩码，角色分支置零。
  uint32_t perm_mask;
  // 记录用户身份的管理员标志。
  bool is_admin;
  // 区分角色与其他身份类型。
  uint32_t acct_type;
  // 角色会话名称，第二版加入。
  std::string role_session;
  // 外部身份声明列表，第三版加入。
  std::vector<std::string> token_claims;
  // 以统一时间格式保存的签发时刻。
  std::string issued_at;
  // 随会话传递的主体标签键值对。
  std::vector<std::pair<std::string,std::string>> principal_tags;

  // 空构造后由签发或解码路径填充标量字段。
  SessionToken() {}

  // 按第五版布局编码，实际加密由凭证生成器负责。
  void encode(bufferlist& bl) const {
    ENCODE_START(5, 1, bl);
    // 固定前缀依次保存临时凭证、授权参数和身份属性。
    encode(access_key_id, bl);
    encode(secret_access_key, bl);
    encode(expiration, bl);
    encode(policy, bl);
    encode(roleId, bl);
    encode(user, bl);
    encode(acct_name, bl);
    encode(perm_mask, bl);
    encode(is_admin, bl);
    encode(acct_type, bl);
    // 尾部字段按引入版本顺序追加。
    encode(role_session, bl);
    encode(token_claims, bl);
    encode(issued_at, bl);
    encode(principal_tags, bl);
    ENCODE_FINISH(bl);
  }

  // 解密后依据版本恢复各代令牌包含的字段。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(5, bl);
    decode(access_key_id, bl);
    decode(secret_access_key, bl);
    decode(expiration, bl);
    decode(policy, bl);
    decode(roleId, bl);
    decode(user, bl);
    decode(acct_name, bl);
    decode(perm_mask, bl);
    decode(is_admin, bl);
    decode(acct_type, bl);
    // 第二版开始携带角色会话名。
    if (struct_v >= 2) {
      decode(role_session, bl);
    }
    // 第三版增加外部令牌声明。
    if (struct_v >= 3) {
      decode(token_claims, bl);
    }
    // 第四版可以恢复签发时刻。
    if (struct_v >= 4) {
      decode(issued_at, bl);
    }
    // 第五版增加会话主体标签。
    if (struct_v >= 5) {
      decode(principal_tags, bl);
    }
    DECODE_FINISH(bl);
  }
};
// 注册会话载荷的通用二进制编解码入口。
WRITE_CLASS_ENCODER(SessionToken)

// 组织一次签发返回给客户端的四个凭证字段。
class Credentials {
  // 临时访问标识长度，不含结尾空字符。
  static constexpr int MAX_ACCESS_KEY_LEN = 20;
  // 临时密钥长度，不含结尾空字符。
  static constexpr int MAX_SECRET_KEY_LEN = 40;
  // 请求签名使用的临时访问标识。
  std::string accessKeyId;
  // 与令牌内部一致的到期时间。
  std::string expiration;
  // 供客户端计算请求签名的临时密钥。
  std::string secretAccessKey;
  // 加密载荷经 Base64 编码后的文本。
  std::string sessionToken;
public:
  // 身份指针为空时走角色分支，调用者必须同时提供会话名。
  int generateCredentials(const DoutPrefixProvider *dpp,
                          CephContext* cct,
                          const uint64_t& duration,
                          const boost::optional<std::string>& policy,
                          const boost::optional<std::string>& roleId,
                          const boost::optional<std::string>& role_session,
                          const boost::optional<std::vector<std::string>>& token_claims,
                          const boost::optional<std::vector<std::pair<std::string,std::string>>>& session_princ_tags,
                          boost::optional<rgw_user> user,
                          rgw::auth::Identity* identity);
  // 取得临时访问标识的只读引用。
  const std::string& getAccessKeyId() const { return accessKeyId; }
  // 提供绝对到期时间。
  const std::string& getExpiration() const { return expiration; }
  // 提供签发结果中的临时密钥。
  const std::string& getSecretAccessKey() const { return secretAccessKey; }
  // 取得后续请求需携带的会话令牌。
  const std::string& getSessionToken() const { return sessionToken; }
  // 供成功响应输出整套临时凭证。
  void dump(Formatter *f) const;
};

// 普通扮演请求的返回值，也被外部身份响应复用。
struct AssumeRoleResponse {
  // REST 层先检查此状态再输出其他字段。
  int retCode;
  // 对外可见的角色会话身份。
  AssumedRoleUser user;
  // 仅签发成功时可用的凭证。
  Credentials creds;
  // 根据策略字节数计算的整数百分比。
  uint64_t packedPolicySize;
};

// 在角色签发结果外补充身份提供方信息。
struct AssumeRoleWithWebIdentityResponse {
  // 内嵌结果携带实际状态码。
  AssumeRoleResponse assumeRoleResp;
  // 从外部令牌复制的受众。
  std::string aud;
  // 请求未指定提供方时填入签发者。
  std::string providerId;
  // 外部令牌中的主体。
  std::string sub;
};

// 沿用普通角色响应的结构类型。
using AssumeRoleResponse = struct AssumeRoleResponse ;
// 用户会话按状态码、凭证的顺序返回。
using GetSessionTokenResponse = std::tuple<int, Credentials>;
// 外部身份接口返回包含普通角色结果的结构。
using AssumeRoleWithWebIdentityResponse = struct AssumeRoleWithWebIdentityResponse;

// 请求期间连接角色查找、权限检查与凭证签发。
class STSService {
  // 借用上下文获取签发配置。
  CephContext* cct;
  // 借用存储驱动解析角色。
  rgw::sal::Driver* driver;
  // 保存发起请求的用户标识副本。
  rgw_user user_id;
  // 独占最近成功加载的角色，供后续执行阶段使用。
  std::unique_ptr<rgw::sal::RGWRole> role;
  // 借用当前认证身份用于用户会话。
  rgw::auth::Identity* identity;
public:
  // REST 操作可先占位，再赋入带请求上下文的服务对象。
  STSService() = default;
  // 绑定当前请求依赖，不接管驱动或认证身份。
  STSService(CephContext* cct, rgw::sal::Driver* driver, rgw_user user_id,
	     rgw::auth::Identity* identity)
    : cct(cct), driver(driver), user_id(user_id), identity(identity) {}
  // 成功返回角色借用指针，重新加载成功或服务销毁后失效。
  std::tuple<int, rgw::sal::RGWRole*> getRoleInfo(const DoutPrefixProvider *dpp, const std::string& arn, optional_yield y);
  // 普通扮演在执行阶段重新按资源名加载角色。
  AssumeRoleResponse assumeRole(const DoutPrefixProvider *dpp, AssumeRoleRequest& req, optional_yield y);
  // 用当前身份签发用户会话并返回状态。
  GetSessionTokenResponse getSessionToken(const DoutPrefixProvider *dpp, GetSessionTokenRequest& req);
  // 依赖权限检查阶段已保存的角色。
  AssumeRoleWithWebIdentityResponse assumeRoleWithWebIdentity(const DoutPrefixProvider *dpp, AssumeRoleWithWebIdentityRequest& req);
};

// 在签发和验证两端按同一规则解析配置密钥，失败返回空指针。
std::shared_ptr<CryptoKeyHandler> secret_to_handler(CephContext* cct, const std::string &secret, std::string &error);
}
