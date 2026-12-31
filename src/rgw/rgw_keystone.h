// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <string_view>
#include <type_traits>
#include <utility>

#include <boost/optional.hpp>

#include "rgw_common.h"
#include "rgw_http_client.h"
#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "global/global_init.h"


// 只按前缀识别需要缩短缓存键的令牌。
bool rgw_is_pki_token(const std::string& token);
// 将普通令牌原文或 PKI 令牌的摘要写入输出参数。
void rgw_get_token_id(const std::string& token, std::string& token_id);
// 按值返回同一种缓存键，便于认证引擎直接查表。
static inline std::string rgw_get_token_id(const std::string& token)
{
  std::string token_id;
  // 委托输出参数版本，确保查找与入缓存使用相同规则。
  rgw_get_token_id(token, token_id);

  return token_id;
}

namespace rgw {
namespace keystone {

// 抽象签发请求依赖的服务地址和管理员凭据来源。
class Config {
protected:
  // 通过派生配置提供实际取值。
  Config() = default;
  // 受保护的析构函数限制调用者通过接口释放配置。
  virtual ~Config() = default;

public:
  // 返回可直接拼接版本路径的基址，空串表示未配置。
  virtual std::string get_endpoint_url() const noexcept = 0;

  // 借用管理员登录名，视图依赖配置存储。
  virtual std::string_view get_admin_user() const noexcept = 0;
  // 按值返回密码，允许实现从文件临时读取。
  virtual std::string get_admin_password() const noexcept = 0;
  // 兼容未指定项目名的旧租户配置。
  virtual std::string_view get_admin_tenant() const noexcept = 0;
  // 提供签发令牌时优先采用的项目名。
  virtual std::string_view get_admin_project() const noexcept = 0;
  // 提供限定用户名与项目名的域。
  virtual std::string_view get_admin_domain() const noexcept = 0;
};

// 将全局 Ceph 配置适配为 Keystone 签发参数。
class CephCtxConfig : public Config {
protected:
  // 构造受限，由共享实例入口管理对象。
  CephCtxConfig() = default;
  // 共享配置随静态实例销毁。
  virtual ~CephCtxConfig() = default;

  // 保存没有密码来源时的空返回值。
  const static std::string empty;

public:
  // 首次访问时创建进程内共享的配置适配器。
  static CephCtxConfig& get_instance() {
    static CephCtxConfig instance;
    return instance;
  }

  // 首次取值后复用已补齐路径分隔符的地址。
  std::string get_endpoint_url() const noexcept override;

  // 直接引用全局配置中的管理员用户名。
  std::string_view get_admin_user() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_user;
  }

  // 配置了密码文件时优先使用文件内容。
  std::string get_admin_password() const noexcept override;

  // 提供项目名为空时的备用租户名。
  std::string_view get_admin_tenant() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_tenant;
  }

  // 返回项目范围首选名称，允许留空。
  std::string_view get_admin_project() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_project;
  }

  // 读取管理员用户与项目共用的域名。
  std::string_view get_admin_domain() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_domain;
  }
};


// 令牌响应的结构化副本由服务和缓存共同使用。
class TokenEnvelope;
// 服务可通过调用者传入的缓存复用管理员凭据。
class TokenCache;

// 封装向 Keystone 申请令牌和提取响应头的接口。
class Service {
public:
  // 在通用 HTTP 收发器上保留签发令牌所在的响应头。
  class RGWKeystoneHTTPTransceiver : public RGWHTTPTransceiver {
  public:
    // 将正文写入调用方缓冲区，并沿用 Keystone 的 TLS 校验选项。
    RGWKeystoneHTTPTransceiver(CephContext * const cct,
                               const std::string& method,
                               const RGWEndpoint& endpoint,
                               bufferlist * const token_body_bl)
      : RGWHTTPTransceiver(cct, method, endpoint, token_body_bl,
                           cct->_conf->rgw_keystone_verify_ssl,
                           { "X-Subject-Token" }) {
    }

    // 返回响应头值的引用，调用方在收发器存活期间取用。
    const header_value_t& get_subject_token() const {
      try {
        // 令牌值由专用响应头携带，与 JSON 身份字段分开读取。
        return get_header_value("X-Subject-Token");
      // 缺少头部时返回静态空值，避免把查找异常传给解析方。
      } catch (std::out_of_range&) {
        static header_value_t empty_val;
        return empty_val;
      }
    }
  };

  // 验证已有令牌也使用相同的传输配置。
  typedef RGWKeystoneHTTPTransceiver RGWValidateKeystoneToken;
  // 管理员签发请求需要从响应中提取新令牌。
  typedef RGWKeystoneHTTPTransceiver RGWGetKeystoneAdminToken;

  // 优先复用管理员凭据，调用方在每次尝试前将命中标志初始化为假。
  static int get_admin_token(const DoutPrefixProvider *dpp,
                             TokenCache& token_cache,
                             const Config& config,
                             optional_yield y,
                             std::string& token,
                             bool& token_cached);
  // 直接请求签发并填充令牌对象，缓存更新由外层决定。
  static int issue_admin_token_request(const DoutPrefixProvider *dpp,
                                       const Config& config,
                                       optional_yield y,
                                       TokenEnvelope& token);
  // 为密钥服务调用返回可放入认证头的原始令牌。
  static int get_keystone_barbican_token(const DoutPrefixProvider *dpp,
                                         optional_yield y,
                                         std::string& token);
};


// 保存一次认证返回的身份范围、期限和本地角色判定。
class TokenEnvelope {
public:
  // 域用于区分不同命名空间中的同名用户或项目。
  class Domain {
  public:
    // 保留日志关联所需的域标识。
    std::string id;
    // 域的可读名称受日志名称开关控制。
    std::string name;
    // 解码域对象时要求编号和名称同时存在。
    void decode_json(JSONObj *obj);
  };
  // 项目界定远端身份所代表的租户范围。
  class Project {
  public:
    // 项目所属域可能与用户域不同。
    Domain domain;
    // 项目标识用于构造远端账户身份。
    std::string id;
    // 项目名称供身份展示和可选范围日志使用。
    std::string name;
    // 读取必需的项目字段及可选域。
    void decode_json(JSONObj *obj);
  };

  // 将令牌原文与绝对失效时刻保存在一起。
  class Token {
  public:
    // 默认截止时间为纪元起点，尚未解码时不可作为有效缓存命中。
    Token() : expires(0) { }
    // 保存可用于请求的原始令牌，可能不同于表键。
    std::string id;
    // 记录自 Unix 纪元起的 UTC 秒数。
    time_t expires;
    // 支持含 id 和 expires 的独立对象格式。
    void decode_json(JSONObj *obj);
  };

  // 角色同时保留服务端名称与本地计算的身份标志。
  class Role {
  public:
    // 未执行本地角色匹配前不赋予特殊身份。
    Role() : is_admin(false), is_system_reader(false) { }
    // 拷贝缓存快照时一并保留已算出的两个标志。
    Role(const Role &r) {
      id = r.id;
      name = r.name;
      is_admin = r.is_admin;
      is_system_reader = r.is_system_reader;
    }
    // 响应可省略的角色编号。
    std::string id;
    // 本地配置模式实际匹配的角色名。
    std::string name;
    // 记录是否匹配管理员角色列表。
    bool is_admin;
    // 独立标记系统读者身份，不单独决定准入。
    bool is_system_reader;
    // 只解码服务端字段，身份标志待本地更新。
    void decode_json(JSONObj *obj);
  };

  // 记录实际登录主体，与项目身份区分。
  class User {
  public:
    // 用户标识可用于关联同一用户的请求。
    std::string id;
    // 登录名可随用户信息写入操作日志。
    std::string name;
    // 令牌所附的用户域，缺省时保留空字段。
    Domain domain;
    // 用户编号和名称为必需字段。
    void decode_json(JSONObj *obj);
  };

  // 保留使用应用凭据认证时返回的元数据。
  class ApplicationCredential {
  public:
    // 初值为假，解码时仍要求响应明确提供限制状态。
    ApplicationCredential() : restricted(false) { }
    // 标记本次认证所用的具体凭据。
    std::string id;
    // 凭据显示名随日志名称开关选择性复制。
    std::string name;
    // 保存签发方给出的受限状态。
    bool restricted;
    // 解析凭据元数据，不读取凭据秘密。
    void decode_json(JSONObj *obj);
  };

  // 缓存检查此成员的截止时间。
  Token token;
  // 远端账户映射所依据的授权范围。
  Project project;
  // 在项目内发起请求的用户。
  User user;
  // 保留全部角色，供服务角色筛选与权限计算分别使用。
  std::list<Role> roles;
  /* Permission tier for the token, computed once
  * in update_roles(): the most permissive accepted
  * role wins.
  * - nullopt: token holds no accepted role.
  * - RGW_PERM_NONE: implicit-deny
  * - READ|READ-ACP: project-reader
  * - FULL_CONTROL: plain or admin
  */
  // 是否有值决定准入，具体数值限制权限。
  std::optional<uint32_t> perm_tier;
  // 令牌可能没有应用凭据上下文。
  std::optional<ApplicationCredential> app_cred;

  // 解码 v3 正文，令牌值由外层单独补入。
  void decode(JSONObj* obj);

public:
  /* We really need the default ctor because of the internals of TokenCache. */
  // 允许缓存先构造空表项再填充快照。
  TokenEnvelope() = default;

  // 服务令牌允许延长缓存时由认证引擎重设绝对截止秒。
  void set_expires(time_t expires) { token.expires = expires; }
  // 提供可与当前时间直接比较的到期秒数。
  time_t get_expires() const { return token.expires; }
  // 域标识取自项目一侧。
  const std::string& get_domain_id() const {return project.domain.id;};
  // 返回项目所属域名的借用引用。
  const std::string& get_domain_name() const {return project.domain.name;};
  // 提供构造租户身份所用的项目编号。
  const std::string& get_project_id() const {return project.id;};
  // 读取与项目编号对应的名称。
  const std::string& get_project_name() const {return project.name;};
  // 返回实际用户编号，区别于授权项目编号。
  const std::string& get_user_id() const {return user.id;};
  // 借用用户显示名供上层复制。
  const std::string& get_user_name() const {return user.name;};
  // 判断是否至少一个角色名匹配传入的通配模式。
  bool has_role(const std::string& r) const;
  // 返回可用于权限检查的掩码，未准入时也为零。
  uint32_t effective_perm_mask() const;
  // 只检查档位是否存在，零权限仍算已准入。
  bool admitted() const { return perm_tier.has_value(); }
  // 使用当前墙钟判断缓存是否还能复用。
  bool expired() const {
    const uint64_t now = ceph_clock_now().sec();
    // 相等即过期，比较时兼顾有符号的到期时间。
    return std::cmp_greater_equal(now, get_expires());
  }
  // 从调用者给出的令牌和响应正文构建身份，解码失败返回负值。
  int parse(const DoutPrefixProvider *dpp,
            const std::string& token_str,
            ceph::buffer::list& bl /* in */);
  // 按五类配置模式重算角色标志和整枚令牌的最高权限。
  void update_roles(const std::vector<std::string> & plain,
                    const std::vector<std::string> & admin,
                    const std::vector<std::string> & system_reader,
                    const std::vector<std::string> & project_reader,
                    const std::vector<std::string> & implicit_deny);
};


// 在进程内按配置类型共享两套令牌索引和最近访问顺序。
class TokenCache {
  // 每个索引项同时持有身份快照和对应的链表位置。
  struct token_entry {
    // 按值保存，外部令牌对象销毁后仍能命中。
    TokenEnvelope token;
    // 使查找和替换能直接摘除旧节点。
    std::list<std::string>::iterator lru_iter;
  };

  // 析构开始时置位，可独立于表锁读取。
  std::atomic<bool> down_flag = { false };
  // 持有上下文引用，供缓存初始化读取配置。
  const boost::intrusive_ptr<CephContext> cct;

  // 指向普通表中最近登记的管理员键，记录可能已淘汰。
  std::string admin_token_id;
  // 指向普通表中的 Barbican 凭据，不单设容量。
  std::string barbican_token_id;
  // 用户、管理员和 Barbican 令牌共用的索引。
  std::map<std::string, token_entry> tokens;
  // 服务令牌单独索引，命中只供服务身份校验路径使用。
  std::map<std::string, token_entry> service_tokens;
  // 普通表最近使用的键在头部，尾部优先淘汰。
  std::list<std::string> tokens_lru;
  // 服务表按自身访问顺序淘汰。
  std::list<std::string> service_tokens_lru;

  // 同时保护两套表、链表及专用键，查找提序也要独占。
  ceph::mutex lock = ceph::make_mutex("rgw::keystone::TokenCache");

  // 每张表的最大条目数，零表示插入后随即淘汰。
  const size_t max;

  // 容量取自构造时的全局配置，后续查找不重新取值。
  explicit TokenCache(const rgw::keystone::Config& config)
    : cct(g_ceph_context),
      max(cct->_conf->rgw_keystone_token_cache_size) {
  }

  // 析构时发布关闭标志，未在这里等待其他调用结束。
  ~TokenCache() {
    down_flag = true;
  }

public:
  // 缓存包含指向自身链表的迭代器，禁止按值复制。
  TokenCache(const TokenCache&) = delete;
  // 禁止赋值替换正在共享的缓存状态。
  void operator=(const TokenCache&) = delete;

  // 每种配置类型对应独立的函数局部静态实例。
  template<class ConfigT>
  static TokenCache& get_instance() {
    // 编译期要求配置实现满足 Keystone 配置基类约束。
    static_assert(std::is_base_of<rgw::keystone::Config, ConfigT>::value,
                  "ConfigT must be a subclass of rgw::keystone::Config");

    /* In C++11 this is thread safe. */
    static TokenCache instance(ConfigT::get_instance());
    return instance;
  }

  // 普通表命中且未过期时才填充输出对象。
  bool find(const std::string& token_id, TokenEnvelope& token);
  // 服务表使用独立的键空间和过期检查。
  bool find_service(const std::string& token_id, TokenEnvelope& token);
  // 将普通表未命中表示为空，避免调用者误用默认令牌。
  boost::optional<TokenEnvelope> find(const std::string& token_id) {
    TokenEnvelope token_envlp;
    // 成功时交出脱离锁保护范围仍可使用的副本。
    if (find(token_id, token_envlp)) {
      return token_envlp;
    }
    return boost::none;
  }
  // 以可选值返回服务令牌查找结果。
  boost::optional<TokenEnvelope> find_service(const std::string& token_id) {
    TokenEnvelope token_envlp;
    // 找不到或已过期时不返回身份快照。
    if (find_service(token_id, token_envlp)) {
      return token_envlp;
    }
    return boost::none;
  }
  // 根据当前管理员键查找可复用的凭据。
  bool find_admin(TokenEnvelope& token);
  // 按密钥服务专用键查普通表。
  bool find_barbican(TokenEnvelope& token);
  // 写入普通令牌并刷新其访问顺序。
  void add(const std::string& token_id, const TokenEnvelope& token);
  // 服务令牌只占用服务表名额。
  void add_service(const std::string& token_id, const TokenEnvelope& token);
  // 更新管理员键并缓存对应身份。
  void add_admin(const TokenEnvelope& token);
  // 将 Barbican 专用键指向本次签发结果。
  void add_barbican(const TokenEnvelope& token);
  // 从普通表移除指定键，重复调用允许记录已不存在。
  void invalidate(const DoutPrefixProvider *dpp, const std::string& token_id);
  // 清除当前管理员记录供认证方重新申请。
  void invalidate_admin(const DoutPrefixProvider *dpp);
  // 读取缓存是否已开始析构。
  bool going_down() const;
private:
  // 调用者持锁并传入相互对应的表和淘汰链表。
  void add_locked(const std::string& token_id, const TokenEnvelope& token,
                  std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru);
  // 命中会提序，过期会删除，因此调用者须持同一把锁。
  bool find_locked(const std::string& token_id, TokenEnvelope& token,
                   std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru);
};


// 统一管理员和 Barbican 两种密码请求的输出接口。
class TokenRequestBase {
public:
  // 允许通过请求基类销毁具体序列化器。
  virtual ~TokenRequestBase() = default;
  // 将认证方法、用户和项目范围写入调用者的格式化器。
  virtual void dump(Formatter* f) const = 0;
};

// 从配置接口生成管理员签发正文。
class AdminTokenRequest : public TokenRequestBase {
  // 借用配置直到请求序列化完成。
  const Config& conf;

public:
  // 初始化时只保存引用，实际密码在输出时取得。
  explicit AdminTokenRequest(const Config& conf)
     : conf(conf) {
   }
  // 选择管理员项目名或兼容的租户名。
  void dump(Formatter *f) const override;
};


// 生成专供 Barbican 使用的令牌请求。
class BarbicanTokenRequest : public TokenRequestBase {
  // 借用上下文以访问密钥服务专用配置。
  CephContext *cct;

public:
  // 构造时不发起网络请求。
  explicit BarbicanTokenRequest(CephContext * const _cct)
    : cct(_cct) {
  }
  // 输出 Barbican 用户与项目的密码认证信息。
  void dump(Formatter *f) const override;
};


}; /* namespace keystone */
}; /* namespace rgw */
