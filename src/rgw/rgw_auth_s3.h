// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <array>
#include <boost/algorithm/string/predicate.hpp>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>

#include <boost/algorithm/string.hpp>
#include <boost/container/static_vector.hpp>
#include <boost/container/flat_map.hpp>

#include "common/sstring.hh"
#include "rgw_common.h"
#include "rgw_rest_s3.h"
#include "rgw_auth.h"
#include "rgw_auth_filters.h"
#include "rgw_auth_keystone.h"


namespace rgw {
namespace auth {
namespace s3 {

// 头部认证允许请求时间相对网关时钟前后各偏差十五分钟。
static constexpr auto RGW_AUTH_GRACE = std::chrono::minutes{15};

// returns true if the request time is within RGW_AUTH_GRACE of the current time
// 输入为纪元秒，偏差恰好等于容差时仍返回真。
bool is_time_skew_ok(time_t t);

// 为临时凭证认证提供本地用户、远程身份和角色三种身份应用方式。
class STSAuthStrategy : public rgw::auth::Strategy,
                        public rgw::auth::RemoteApplier::Factory,
                        public rgw::auth::LocalApplier::Factory,
                        public rgw::auth::RoleApplier::Factory {
  // 认证成功后由结果对象接管身份应用器。
  typedef rgw::auth::IdentityApplier::aplptr_t aplptr_t;
  // 借用存储驱动以加载身份资料并支持系统请求。
  rgw::sal::Driver* driver;
  // 远程身份映射沿用注册表传入的隐式租户配置。
  const rgw::auth::ImplicitTenants& implicit_tenant_context;

  // 策略持有引擎实例，是否加入认证顺序由配置决定。
  STSEngine  sts_engine;

  // 根据令牌关联的外部身份和 ACL 规则构造远程应用器。
  aplptr_t create_apl_remote(CephContext* const cct,
                             const req_state* const s,
                             rgw::auth::RemoteApplier::acl_strategy_t&& acl_alg,
                             const rgw::auth::RemoteApplier::AuthInfo &info) const override {
    // 在远程身份外包装系统请求处理，后续由策略写入请求状态。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      // 将 ACL 算法移入应用器，租户映射选用 S3 规则。
      rgw::auth::RemoteApplier(cct, driver, std::move(acl_alg), info,
			       implicit_tenant_context,
                               rgw::auth::ImplicitTenants::IMPLICIT_TENANTS_S3));
    // 将包装后的对象移交给统一身份接口管理。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

  // 将临时凭证关联的本地用户及其权限材料交给本地应用器。
  aplptr_t create_apl_local(CephContext* const cct,
                            const req_state* const s,
                            std::unique_ptr<rgw::sal::User> user,
                            std::optional<RGWAccountInfo> account,
                            std::vector<IAM::Policy> policies,
                            const std::string& subuser,
                            const std::optional<uint32_t>& perm_mask,
                            const std::string& access_key_id,
                            bool is_impersonating) const override {
    // 系统请求包装层同时接收是否代行身份的标记。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      // 转移用户、账户和策略，保留子用户及可选权限掩码的约束。
      LocalApplier(cct, std::move(user), std::move(account), std::move(policies),
                   subuser, perm_mask, access_key_id), is_impersonating);
    // 返回可由认证结果独占的身份对象。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

  // 为代入角色的会话绑定角色资料和令牌属性。
  aplptr_t create_apl_role(CephContext* const cct,
                            const req_state* const s,
                            RoleApplier::Role role,
                            RoleApplier::TokenAttrs token_attrs,
                            bool is_impersonating) const override {
    // 在系统请求包装层保留代行标志，角色应用器接管两份会话资料。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      rgw::auth::RoleApplier(cct, driver, std::move(role), std::move(token_attrs)), is_impersonating);
    // 将角色身份交给统一的请求状态应用流程。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

public:
  // 将三种身份工厂接入同一临时凭证引擎。
  STSAuthStrategy(CephContext* const cct,
                       rgw::sal::Driver* driver,
                       const rgw::auth::ImplicitTenants& implicit_tenant_context,
                       AWSEngine::VersionAbstractor* const ver_abstractor)
    : driver(driver),
      implicit_tenant_context(implicit_tenant_context),
      // 复用外层的签名版本解析器，令牌对应的身份类型决定回调哪个工厂。
      sts_engine(cct, driver, *ver_abstractor,
                  static_cast<rgw::auth::LocalApplier::Factory*>(this),
                  static_cast<rgw::auth::RemoteApplier::Factory*>(this),
                  static_cast<rgw::auth::RoleApplier::Factory*>(this)) {
      // 未启用 STS 时保持子策略为空，外层不会登记它。
      if (cct->_conf->rgw_s3_auth_use_sts) {
        // 引擎授权成功即结束本层认证。
        add_engine(Control::SUFFICIENT, sts_engine);
      }
    }

  // 返回策略框架识别临时凭证分支所用的名称。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::STSAuthStrategy";
  }
};

// 组合外部身份服务，并统一把成功结果映射为远程身份。
class ExternalAuthStrategy : public rgw::auth::Strategy,
                             public rgw::auth::RemoteApplier::Factory {
  // 工厂通过统一指针交出包装后的远程应用器。
  typedef rgw::auth::IdentityApplier::aplptr_t aplptr_t;
  // 外部身份关联的本地账户仍需通过存储驱动处理。
  rgw::sal::Driver* driver;
  // 借用 S3 隐式租户配置供远程用户映射。
  const rgw::auth::ImplicitTenants& implicit_tenant_context;

  // 从 Ceph 上下文取得 Keystone 服务配置。
  using keystone_config_t = rgw::keystone::CephCtxConfig;
  // 为 Keystone 引擎提供共享的令牌缓存。
  using keystone_cache_t = rgw::keystone::TokenCache;
  // 访问密钥材料使用独立于令牌的缓存。
  using secret_cache_t = rgw::auth::keystone::SecretCache;
  // 用 Keystone 的 EC2 认证接口处理 AWS 凭证。
  using EC2Engine = rgw::auth::keystone::EC2Engine;

  // 只有配置启用且服务地址存在时才构造该引擎。
  boost::optional <EC2Engine> keystone_engine;
  // LDAP 引擎先构造，再按其有效性决定是否参与认证。
  LDAPEngine ldap_engine;

  // 把外部服务确认的用户信息转换为请求可使用的远程身份。
  aplptr_t create_apl_remote(CephContext* const cct,
                             const req_state* const s,
                             rgw::auth::RemoteApplier::acl_strategy_t&& acl_alg,
                             const rgw::auth::RemoteApplier::AuthInfo &info) const override {
    // 远程身份也需要经过系统请求包装层。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      // 接管外部 ACL 规则并使用 S3 的隐式租户映射。
      rgw::auth::RemoteApplier(cct, driver, std::move(acl_alg),
                               info, implicit_tenant_context,
                               rgw::auth::ImplicitTenants::IMPLICIT_TENANTS_S3));
    /* TODO(rzarzynski): replace with static_ptr. */
    // 返回包装后的应用器，具体账户加载由策略执行。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

public:
  // 根据服务配置和引擎有效性决定外部认证尝试顺序。
  ExternalAuthStrategy(CephContext* const cct,
                       rgw::sal::Driver* driver,
                       const rgw::auth::ImplicitTenants& implicit_tenant_context,
                       AWSEngine::VersionAbstractor* const ver_abstractor)
    : driver(driver),
      implicit_tenant_context(implicit_tenant_context),
      // LDAP 复用传入的请求解析器和当前远程身份工厂。
      ldap_engine(cct, driver, *ver_abstractor,
                  static_cast<rgw::auth::RemoteApplier::Factory*>(this)) {

    // 同时要求开启 Keystone 认证并配置服务地址。
    if (cct->_conf->rgw_s3_auth_use_keystone &&
        ! cct->_conf->rgw_keystone_url.empty()) {

      // 就地创建引擎，传入共享配置、令牌缓存和密钥缓存。
      keystone_engine.emplace(cct, ver_abstractor,
                              static_cast<rgw::auth::RemoteApplier::Factory*>(this),
                              keystone_config_t::get_instance(),
                              keystone_cache_t::get_instance<keystone_config_t>(),
			      secret_cache_t::get_instance());
      // Keystone 先登记，成功时无需继续尝试 LDAP。
      add_engine(Control::SUFFICIENT, *keystone_engine);

    }

    // 只有可用的 LDAP 引擎才加入策略。
    if (ldap_engine.valid()) {
      add_engine(Control::SUFFICIENT, ldap_engine);
    }
  }

  // 外部策略沿用此固定名称，实际版本由传入的解析器选择。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::AWSv2ExternalAuthStrategy";
  }
};


// 以请求解析器区分普通请求、兼容请求和浏览器上传，默认不尝试匿名身份。
template <class AbstractorT,
          bool AllowAnonAccessT = false>
class AWSAuthStrategy : public rgw::auth::Strategy,
                        public rgw::auth::LocalApplier::Factory {
  // 本地和匿名引擎都通过统一接口移交身份。
  typedef rgw::auth::IdentityApplier::aplptr_t aplptr_t;

  // 编译期要求解析器提供 AWS 引擎所需的版本抽象接口。
  static_assert(std::is_base_of<rgw::auth::s3::AWSEngine::VersionAbstractor,
                                AbstractorT>::value,
                "AbstractorT must be a subclass of rgw::auth::s3::VersionAbstractor");

  // 驱动由外部持有，供本地认证及系统请求包装使用。
  rgw::sal::Driver* driver;
  // 解析器先于引用它的各个引擎构造，随策略一起存活。
  AbstractorT ver_abstractor;

  // 匿名分支是否登记取决于模板参数。
  S3AnonymousEngine anonymous_engine;
  // 外部子策略内部管理 Keystone 和 LDAP 的顺序。
  ExternalAuthStrategy external_engines;
  // 临时凭证子策略可因配置关闭而为空。
  STSAuthStrategy sts_engine;
  // 本地引擎通过存储驱动查找访问密钥所属的用户。
  LocalEngine local_engine;

  // 为本地认证结果构造可写入请求上下文的身份应用器。
  aplptr_t create_apl_local(CephContext* const cct,
                            const req_state* const s,
                            std::unique_ptr<rgw::sal::User> user,
                            std::optional<RGWAccountInfo> account,
                            std::vector<IAM::Policy> policies,
                            const std::string& subuser,
                            const std::optional<uint32_t>& perm_mask,
                            const std::string& access_key_id,
                            bool is_impersonating) const override {
    // 包装层使用原请求和代行标志解释系统请求。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      // 用户、账户及策略转移给本地应用器，权限掩码可由调用方指定。
      LocalApplier(cct, std::move(user), std::move(account), std::move(policies),
                   subuser, perm_mask, access_key_id), is_impersonating);
    /* TODO(rzarzynski): replace with static_ptr. */
    // 将应用器所有权交给认证结果，稍后才加载账户信息。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

public:
  // 按配置名称引用策略成员，映射自身不拥有引擎。
  using engine_map_t = std::map <std::string, std::reference_wrapper<const Engine>>;
  // 按指定次序登记可用引擎，并为配置末项选择失败处理方式。
  void add_engines(const std::vector <std::string>& auth_order,
		   engine_map_t eng_map)
  {
    // 普通项成功即停止，返回拒绝访问的 DENIED 状态时可继续。
    auto ctrl_flag = Control::SUFFICIENT;
    // 遍历配置顺序，未启用的名称不会产生引擎调用。
    for (const auto &eng : auth_order) {
      // fallback to the last engine, in case of multiple engines, since ctrl
      // flag is sufficient for others, error from earlier engine is returned
      // 判断的是配置向量的末项和可用映射的大小，末项未启用时不会向前补位。
      if (&eng == &auth_order.back() && eng_map.size() > 1) {
        // 后备项成功可取代先前结果，失败时保留先前的错误。
        ctrl_flag = Control::FALLBACK;
      }
      // 只登记在可用映射中实际找到的引擎。
      if (const auto kv = eng_map.find(eng);
          kv != eng_map.end()) {
        add_engine(ctrl_flag, kv->second);
      }
    }
  }

  // 读取认证顺序，任一名称无效时整组回退到默认次序。
  auto parse_auth_order(CephContext* const cct)
  {
    std::vector <std::string> result;

    // 这里仅识别三个具名后端，匿名分支在列表之外单独登记。
    const std::set <std::string_view> allowed_auth = { "sts", "external", "local" };
    // 默认依次尝试临时凭证、外部服务和本地账户。
    std::vector <std::string> default_order = { "sts", "external", "local" };
    // supplied strings may contain a space, so let's bypass that
    // 按逗号或空格切分配置，合并连续分隔符。
    boost::split(result, cct->_conf->rgw_s3_auth_order,
		 boost::is_any_of(", "), boost::token_compress_on);

    // 任何未识别的项都会放弃整份自定义顺序。
    if (std::any_of(result.begin(), result.end(),
		    [allowed_auth](std::string_view s)
		    { return allowed_auth.find(s) == allowed_auth.end();})){
      return default_order;
    }
    // 合法列表照原顺序使用，不补上省略的后端。
    return result;
  }

  // 先构造策略成员，再从可用后端中按配置选择认证链。
  AWSAuthStrategy(CephContext* const cct,
                  const rgw::auth::ImplicitTenants& implicit_tenant_context,
                  rgw::sal::Driver* driver)
    : driver(driver),
      // 各后端共享同一个请求版本解析器。
      ver_abstractor(cct),
      // 匿名用户通过当前策略的本地身份工厂创建。
      anonymous_engine(cct,
                       static_cast<rgw::auth::LocalApplier::Factory*>(this)),
      // 外部服务和临时凭证分支共用驱动与租户上下文。
      external_engines(cct, driver, implicit_tenant_context, &ver_abstractor),
      sts_engine(cct, driver, implicit_tenant_context, &ver_abstractor),
      // 本地引擎回调当前策略来构造用户身份。
      local_engine(cct, driver, ver_abstractor,
                   static_cast<rgw::auth::LocalApplier::Factory*>(this)) {
    /* The anonymous auth. */
    // 主策略允许匿名尝试时在具名后端之前登记它。
    if (AllowAnonAccessT) {
      add_engine(Control::SUFFICIENT, anonymous_engine);
    }

    // 先确定配置次序，再按实际启用情况建立可用映射。
    auto auth_order = parse_auth_order(cct);
    engine_map_t engine_map;

    /* STS Auth*/
    // 关闭临时凭证认证时不向外层暴露空策略。
    if (! sts_engine.is_empty()) {
      engine_map.insert(std::make_pair("sts", std::cref(sts_engine)));
    }

    /* The external auth. */
    // 至少有一个可用的外部引擎才登记外部策略。
    if (! external_engines.is_empty()) {
      engine_map.insert(std::make_pair("external", std::cref(external_engines)));
    }
    /* The local auth. */
    // 本地认证是否可用由 RADOS 认证开关决定。
    if (cct->_conf->rgw_s3_auth_use_rados) {
      engine_map.insert(std::make_pair("local", std::cref(local_engine)));
    }

    // 最终登记顺序取自配置向量，不依赖映射的键排序。
    add_engines(auth_order, engine_map);
  }

  // 返回不同请求解析器实例共用的策略名称。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::AWSAuthStrategy";
  }
}; /* AWSAuthstrategy */

// 以输入过滤器逐块解码正文，并在操作读完后完成余下的签名检查。
class AWSv4ComplMulti : public rgw::auth::Completer,
                        public rgw::io::DecoratedRestfulClient<rgw::io::RestfulClient*>,
                        public std::enable_shared_from_this<AWSv4ComplMulti> {

  // 通过装饰器访问下层原始字节流。
  using io_base_t = rgw::io::DecoratedRestfulClient<rgw::io::RestfulClient*>;
  // 请求级派生密钥按二进制摘要保存。
  using signing_key_t = sha256_digest_t;

  // 尾部映射以头名排序，键和值都借用完成阶段的缓冲区。
  using trailer_map_t = boost::container::flat_map<std::string_view, std::string_view>;

  // 借用当前请求，读取配置和写入尾部属性时使用。
  const req_state* const s;

  // 分块签名沿用请求头或查询参数中保存的日期文本。
  const std::string_view date;
  // 作用域视图借用请求存储，必须覆盖整个正文读取过程。
  const std::string_view credential_scope;
  // 模式位由认证数据构造阶段根据正文标记组合。
  const uint32_t flags;
  // 各分块及尾部共用这份派生密钥副本。
  const signing_key_t signing_key;

  // 描述当前块在原始传输流中的位置和声明的签名。
  class ChunkMeta {
    // 数据起点以原始流首字节为零，计入此前所有头部开销。
    size_t data_offset_in_stream = 0;
    // 长度只含本块正文，单位为字节。
    size_t data_length = 0;
    // 复制签名，避免解析缓冲区移除块头后视图失效。
    std::string signature;
    // 保留创建该块时传入的模式位。
    uint32_t flags{FLAG_NONE};
    // 初始占位块编号为零，每次解析下一块递增。
    uint32_t cnt;

    // 保存从实际块头解析出的边界和签名。
    ChunkMeta(const size_t data_starts_in_stream,
              const size_t data_length,
              const std::string_view signature,
	      uint32_t _flags,
	      uint32_t _cnt)
      : data_offset_in_stream(data_starts_in_stream),
        data_length(data_length),
        signature(std::string(signature)),
	flags(_flags),
	cnt(_cnt)
    {}

    // 初始占位块只有种子签名和模式信息，数据起点及长度沿用零值。
    explicit ChunkMeta(const std::string_view& signature, uint32_t _flags,
		       uint32_t _cnt)
      : signature(std::string(signature)), flags(_flags), cnt(_cnt)
    {}

  public:
    // 一个签名由 64 个十六进制字符表示。
    static constexpr size_t SIG_SIZE = 64;

    /* Let's suppose the data length fields can't exceed uint64_t. */
    // 按十六位十六进制长度、签名字段和两侧换行预留最大头部字节数。
    static constexpr size_t META_MAX_SIZE = \
      sarrlen("\r\nffffffffffffffff;chunk-signature=") + SIG_SIZE + sarrlen("\r\n");

    /* The metadata size of for the last, empty chunk. */
    // 以单个零表示块长时，带签名的终止块头占用这些字节。
    static constexpr size_t META_MIN_SIZE = \
      sarrlen("0;chunk-signature=") + SIG_SIZE + sarrlen("\r\n");

    /* Detect whether a given stream_pos fits in boundaries of a chunk. */
    // 到达或越过当前段尾时返回真，读取方据此切换元数据。
    bool is_new_chunk_in_stream(size_t stream_pos) const;

    /* Get the remaining data size. */
    // 根据当前流位置给出可取量，再由读取方按输出容量截断。
    size_t get_data_size(size_t stream_pos) const;

    // 借用当前块持有的签名，切换块前完成比对。
    const std::string& get_signature() const {
      return signature;
    }

    // 返回原始流中的数据起点，零值用于识别初始状态。
    size_t get_offset() { return data_offset_in_stream; }

    /* Factory: create an object representing metadata of first, initial chunk
     * in a stream. */
    // 构造首个占位状态，使第一次读取立即进入块头解析。
    static ChunkMeta create_first(const std::string_view& seed_signature,
				  uint32_t flags,
				  uint32_t cnt) {
      return ChunkMeta(seed_signature, flags, cnt);
    }

    /* Factory: parse a block of META_MAX_SIZE bytes and creates an object
     * representing non-first chunk in a stream. As the process is sequential
     * and depends on the previous chunk, caller must pass it. */
    // 依赖前块终点推算新偏移，返回值同时告知缓冲区要移除的字节数。
    static std::pair<ChunkMeta, size_t> create_next(CephContext* cct,
                                                    ChunkMeta&& prev,
                                                    const char* metabuf,
                                                    size_t metabuf_len,
						    uint32_t flags);
  // 当前块状态跨多次正文读取保留，遇到新块时整体替换。
  } chunk_meta;

  // 从预读区交付数据后记录的剩余字节数，供尾部拼接使用。
  uint16_t lf_bytes;
  // 下层累计返回的原始字节数，包括预读和分块头。
  size_t stream_pos;
  // 固定容量的预读区同时容纳块头和提前读取的正文。
  boost::container::static_vector<char, ChunkMeta::META_MAX_SIZE> parsing_buf;
  // 可选视图指向请求声明的尾部字段名列表。
  boost::optional<std::string_view> x_amz_trailer;
  // 当前块的增量摘要，切换签名块时结束并重新打开。
  ceph::crypto::SHA256* sha256_hash;
  // 初值为请求签名，之后保存上一块通过校验的签名。
  std::string prev_chunk_signature;

  // 返回真表示不匹配，匹配成功才推进前驱签名。
  bool is_signature_mismatched();
  // 将当前块正文摘要和前驱签名合并计算预期值。
  std::string calc_chunk_signature(const std::string& payload_hash) const;

  // 区分本轮交付的数据量与数据在原始流中的位置。
  struct ReceiveChunkResult {
    // 写入上层缓冲区的正文字节数。
    size_t received;
    // 本轮所在块的数据起点，包含前序传输开销。
    size_t data_offset_in_stream;

    // 将交付量与块起点一起返回给读取循环。
    ReceiveChunkResult(size_t x, size_t y)
      : received(x), data_offset_in_stream(y)
    {}
  }; /* ReceiveChunkResult */

  // 从仍存活的请求取得网关上下文。
  inline CephContext* cct() const {
    return s->cct;
  }

  // 只有设置尾部签名位才要求尾部携带匹配的签名。
  inline bool expect_trailer_signature() const {
    return flags & AWSv4ComplMulti::FLAG_TRAILER_SIGNATURE;
  }

  // 把已转换成环境名称的尾部字段补入请求环境。
  inline void put_prop(const std::string_view k, const std::string_view v) {
    /* assume the caller will mangle the key name, if required */
    // 通过请求持有的环境映射向后续处理阶段传递字段。
    auto& map = const_cast<env_map_t&>(s->info.env->get_map());
    // 插入时复制名称和值，已有同名键不会被覆盖。
    map.insert(env_map_t::value_type(k, v));
  }

  // 提取声明的尾部字段并推进剩余视图，映射只在尾部缓冲有效时使用。
  inline void extract_trailing_headers(std::string_view x_amz_trailer,
				       std::string_view& mut_sv_trailer,
				       trailer_map_t& trailer_map);

  // 用终止块签名和规范尾部头行生成预期签名。
  std::string calc_v4_trailer_signature(const trailer_map_t& trailer_map,
					const std::string_view last_chunk_sig);

  // 最多交付一个块内的指定字节数，底层返回零时设置结束标志。
  ReceiveChunkResult recv_chunk(char* buf, size_t max, uint32_t rc_cnt, bool& eof);

  public:

  // 初始状态不附加任何可选流式特征。
  static constexpr uint32_t FLAG_NONE =              0x00;
  // 记录正文模式声明了尾部校验和。
  static constexpr uint32_t FLAG_TRAILING_CHECKSUM = 0x01;
  // 标记正文采用未签名模式，与具体分块格式分开记录。
  static constexpr uint32_t FLAG_UNSIGNED_PAYLOAD =  0x02;
  // 设置此位时块头不要求签名，也跳过逐块签名比对。
  static constexpr uint32_t FLAG_UNSIGNED_CHUNKED =  0x04;
  // 设置此位时收尾必须检查尾部签名存在且相等。
  static constexpr uint32_t FLAG_TRAILER_SIGNATURE = 0x08;

  /* We need the constructor to be public because of the std::make_shared that
   * is employed by the create() method. */
  // 为单个请求初始化分块读取游标、签名链和摘要状态。
  AWSv4ComplMulti(const req_state* const s,
                  std::string_view date,
                  std::string_view credential_scope,
                  std::string_view seed_signature,
		  uint32_t _flags,
                  const signing_key_t& signing_key)
    // 下层客户端在加入过滤链时连接，构造阶段尚未读取正文。
    : io_base_t(nullptr),
      s(s),
      date(std::move(date)),
      credential_scope(std::move(credential_scope)),
      flags(_flags),
      signing_key(signing_key),

      /* The evolving state. */
      // 用请求签名建立零长度起始状态，首个实际块由读取逻辑解析。
      chunk_meta(ChunkMeta::create_first(
		   seed_signature, flags, 0 /* first call in cycle */)),
      // 尚未读取原始流，也没有需要留给尾部的预读字节。
      lf_bytes(0),
      stream_pos(0),
      // 为当前请求单独打开增量摘要流。
      sha256_hash(calc_hash_sha256_open_stream()),
      // 复制种子签名，后续每块验证成功再更新。
      prev_chunk_signature(std::move(seed_signature))
  {
    // 查找请求提前声明的尾部字段列表。
    auto cksum = s->info.env->get("HTTP_X_AMZ_TRAILER");
    // 只有头存在时才保存借用的文本视图。
    if (!! cksum) {
      x_amz_trailer = std::string_view(cksum, std::strlen(cksum));
    }
  } /* AWSv4ComplMulti */

  // 无论正常结束还是读取中途抛错，都要释放仍打开的摘要流。
  ~AWSv4ComplMulti() {
    if (sha256_hash) {
      // 关闭最后一次重启后留下的上下文，析构时不再使用摘要结果。
      calc_hash_sha256_close_stream(&sha256_hash);
    }
  }

  /* rgw::io::DecoratedRestfulClient. */
  // 读取并去掉分块元数据，向上层返回实际正文字节数。
  size_t recv_body(char* buf, size_t max) override;

  /* rgw::auth::Completer. */
  // 按解码后长度调整请求，并把当前对象装入输入链。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s_rw) override;
  // 完成时检查剩余数据与尾部，调用方需处理假值和输入异常。
  bool complete() override;

  /* Factories. */
  // 使用认证引擎提供的可选密钥创建校验器，缺少密钥时抛错。
  static cmplptr_t create(const req_state* s,
                          std::string_view date,
                          std::string_view credential_scope,
                          std::string_view seed_signature,
			  uint32_t flags,
                          const boost::optional<std::string>& secret_key);

};

// 普通签名正文跨多次读取累计一个摘要，读完后统一比对。
class AWSv4ComplSingle : public rgw::auth::Completer,
                         public rgw::io::DecoratedRestfulClient<rgw::io::RestfulClient*>,
                         public std::enable_shared_from_this<AWSv4ComplSingle> {
  // 复用下层的读取接口，保留原有的正文分段方式。
  using io_base_t = rgw::io::DecoratedRestfulClient<rgw::io::RestfulClient*>;

  // 借用网关上下文报告摘要不符。
  CephContext* const cct;
  // 预期摘要由请求环境或常量持有，校验器不负责释放。
  const char* const expected_request_payload_hash;
  // 增量摘要由本对象管理，关闭后指针置空。
  ceph::crypto::SHA256* sha256_hash = nullptr;

public:
  /* Defined in rgw_auth_s3.cc because of get_v4_exp_payload_hash(). We need
   * the constructor to be public because of the std::make_shared employed by
   * the create() method. */
  // 创建时保存声明值，稍后才从输入链读取正文。
  explicit AWSv4ComplSingle(const req_state* const s);

  // 请求提前终止时也要回收未完成的摘要上下文。
  ~AWSv4ComplSingle() {
    // 正常完成已关闭摘要流时跳过清理。
    if (sha256_hash) {
      calc_hash_sha256_close_stream(&sha256_hash);
    }
  }

  /* rgw::io::DecoratedRestfulClient. */
  // 仅对实际收到的正文更新摘要，保持下层返回长度。
  size_t recv_body(char* buf, size_t max) override;

  /* rgw::auth::Completer. */
  // 将共享校验器接入请求读取路径。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s_rw) override;
  // 结束摘要流并返回整份正文是否符合声明。
  bool complete() override;

  /* Factories. */
  // 工厂与分块模式共用签名，单段校验无需再次派生密钥。
  static cmplptr_t create(const req_state* s,
                          const boost::optional<std::string>&);

};

} /* namespace s3 */
} /* namespace auth */
} /* namespace rgw */

// 将调用方准备好的字段按 V2 格式写入输出串，空字段仍保留对应行。
void rgw_create_s3_canonical_header(
  const DoutPrefixProvider *dpp,
  const char *method,
  const char *content_md5,
  const char *content_type,
  const char *date,
  const meta_map_t& meta_map,
  const meta_map_t& qs_map,
  const char *request_uri,
  const std::map<std::string, std::string>& sub_resources,
  std::string& dest_str);
// 从请求提取 V2 字段，查询模式使用过期参数且不回填头部时间。
bool rgw_create_s3_canonical_header(const DoutPrefixProvider *dpp,
                                    RGWOpType op_type,
                                    const req_info& info,
                                    utime_t *header_time,       /* out */
                                    std::string& dest,          /* out */
                                    bool qsr);
// 将成功标志、待签名串和时间打包，调用方应先判断成功标志。
static inline std::tuple<bool, std::string, utime_t>
rgw_create_s3_canonical_header(const DoutPrefixProvider *dpp, RGWOpType op_type, const req_info& info, const bool qsr) {
  std::string dest;
  utime_t header_time;

  // 委托请求重载完成校验，只有头部认证会解析日期到输出时间。
  const bool ok = rgw_create_s3_canonical_header(dpp, op_type, info, &header_time, dest, qsr);
  return std::make_tuple(ok, dest, header_time);
}

namespace rgw {
namespace auth {
namespace s3 {

// 认证头和查询参数据此标识 V4 请求签名算法。
static constexpr char AWS4_HMAC_SHA256_STR[] = "AWS4-HMAC-SHA256";
// 分块签名使用独立的正文算法标记。
static constexpr char AWS4_HMAC_SHA256_PAYLOAD_STR[] = "AWS4-HMAC-SHA256-PAYLOAD";

// 空正文的固定摘要也参与终止块的签名计算。
static constexpr char AWS4_EMPTY_PAYLOAD_HASH[] = \
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// 该字面量代表未签名正文，不能按空正文摘要解释。
static constexpr char AWS4_UNSIGNED_PAYLOAD_HASH[] = "UNSIGNED-PAYLOAD";

// 普通流式签名模式要求逐块携带签名。
static constexpr char AWS4_STREAMING_PAYLOAD_HASH[] = \
  "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

/* trailing header forms */
// 这种流式格式省去分块签名，但仍携带尾部字段。
static constexpr char AWS4_STREAMING_UNSIGNED_PAYLOAD_TRAILER[] = \
  "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

// 此格式既签署数据块，也要求验证尾部签名。
static constexpr char AWS4_STREAMING_HMAC_SHA256_PAYLOAD_TRAILER[] = \
  "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

// 判定共用认证入口的操作是否按非 S3 方式取得正文摘要。
bool is_non_s3_op(RGWOpType op_type);

// 按凭证来源解析 V4 字段，输出视图依赖原请求存储，失败返回负错误码。
int parse_v4_credentials(const req_info& info,                     /* in */
			 std::string_view& access_key_id,        /* out */
			 std::string_view& credential_scope,     /* out */
			 std::string_view& signedheaders,        /* out */
			 std::string_view& signature,            /* out */
			 std::string_view& date,                 /* out */
			 std::string_view& session_token,        /* out */
			 const bool using_qs,                    /* in  */
                         const DoutPrefixProvider *dpp);         /* in */

// 用 UTC 日期、区域和服务名生成主动签名的作用域。
string gen_v4_scope(const ceph::real_time& timestamp,
                    const string& region,
                    const string& service);

// 判断单个字节是否需要百分号转义，路径和查询参数对斜杠的要求不同。
static inline bool char_needs_aws4_escaping(const char c, bool encode_slash)
{
  // ASCII 字母与数字直接保留。
  if ((c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9')) {
    return false;
  }

  // 这四种非保留标点也可原样写入规范串。
  switch (c) {
    case '-':
    case '_':
    case '.':
    case '~':
      return false;
  }

  // 只有调用方允许保留路径分隔符时才放过斜杠。
  if (c == '/' && !encode_slash)
    return false;

  // 其余字节一律交给转义函数。
  return true;
}

// 按字节生成 AWS 规范 URI 编码。
static inline std::string aws4_uri_encode(const std::string& src, bool encode_slash)
{
  std::string result;

  // 逐字节判断，避免把多字节文本整体当成一个转义单位。
  for (const std::string::value_type c : src) {
    if (char_needs_aws4_escaping(c, encode_slash)) {
      // 将需编码的字节写成百分号转义序列。
      rgw_uri_escape_char(c, result);
    } else {
      // 无需转义的字节保持原样。
      result.push_back(c);
    }
  }

  return result;
}

// 将已有 URL 编码还原后按签名场景重新编码。
static inline std::string aws4_uri_recode(const std::string_view& src, bool encode_slash)
{
  // 先解码已有转义，避免直接对百分号再编码一层。
  std::string decoded = url_decode(src);
  return aws4_uri_encode(decoded, encode_slash);
}

// 验签使用请求中为 V4 保存的路径，保留对象键中的路径层次。
static inline std::string get_v4_canonical_uri(const req_info& info) {
  /* The code should normalize according to RFC 3986 but S3 does NOT do path
   * normalization that SigV4 typically does. This code follows the same
   * approach that boto library. See auth.py:canonical_uri(...). */

  // 关闭斜杠转义，不折叠路径中的重复分隔符。
  std::string canonical_uri = aws4_uri_recode(info.request_uri_aws4, false);

  // 空路径用根路径参与签名。
  if (canonical_uri.empty()) {
    canonical_uri = "/";
  } else {
    // 对重编码结果中仍存在的加号执行空格编码替换。
    boost::replace_all(canonical_uri, "+", "%20");
  }

  return canonical_uri;
}

// 主动签名时从待发请求的普通路径构造规范 URI。
static inline std::string gen_v4_canonical_uri(const req_info& info) {
  /* The code should normalize according to RFC 3986 but S3 does NOT do path
   * normalization that SigV4 typically does. This code follows the same
   * approach that boto library. See auth.py:canonical_uri(...). */

  // 与验签共用重编码规则，输入取自 request_uri。
  std::string canonical_uri = aws4_uri_recode(info.request_uri, false);

  // 未指定路径时仍需生成根路径这一段。
  if (canonical_uri.empty()) {
    canonical_uri = "/";
  } else {
    // 非空路径沿用同一加号替换规则。
    boost::replace_all(canonical_uri, "+", "%20");
  }

  return canonical_uri;
}

// 为已完整持有的正文计算一次性摘要文本。
static inline const string calc_v4_payload_hash(const string& payload)
{
  // 创建临时摘要流，生命周期只覆盖本次调用。
  ceph::crypto::SHA256* sha256_hash = calc_hash_sha256_open_stream();
  // 按实际字节数更新，正文内的空字符不会截断输入。
  calc_hash_sha256_update_stream(sha256_hash, payload.c_str(), payload.length());
  // 完成计算并释放上下文，返回十六进制摘要。
  const auto payload_hash = calc_hash_sha256_close_stream(&sha256_hash);
  return payload_hash;
}

// 在读取正文前取得客户端声明的摘要或传输模式。
static inline const char* get_v4_exp_payload_hash(const req_info& info)
{
  /* In AWSv4 the hash of real, transferred payload IS NOT necessary to form
   * a Canonical Request, and thus verify a Signature. x-amz-content-sha256
   * header lets get the information very early -- before seeing first byte
   * of HTTP body. As a consequence, we can decouple Signature verification
   * from payload's fingerprint check. */
  // 返回值指向环境中的头值或静态常量。
  const char *expected_request_payload_hash = \
    info.env->get("HTTP_X_AMZ_CONTENT_SHA256");

  // 缺头时直接使用未签名标记，此函数本身不区分认证来源。
  if (!expected_request_payload_hash) {
    /* An HTTP client MUST send x-amz-content-sha256. The single exception
     * is the case of using the Query Parameters where "UNSIGNED-PAYLOAD"
     * literals are used for crafting Canonical Request:
     *
     *  You don't include a payload hash in the Canonical Request, because
     *  when you create a presigned URL, you don't know the payload content
     *  because the URL is used to upload an arbitrary payload. Instead, you
     *  use a constant string UNSIGNED-PAYLOAD. */
    expected_request_payload_hash = AWS4_UNSIGNED_PAYLOAD_HASH;
  }

  return expected_request_payload_hash;
}

// 仅识别普通未签名标记，排除带尾部的流式形式。
static inline bool is_traditional_v4_unsigned_payload(const char* const exp_payload_hash)
{
  return boost::equals(exp_payload_hash, AWS4_UNSIGNED_PAYLOAD_HASH);
}

// 精确识别无分块签名且带尾部的传输模式。
static inline bool is_v4_payload_unsigned_chunked(const char* const exp_payload_hash)
{
  return boost::equals(exp_payload_hash, AWS4_STREAMING_UNSIGNED_PAYLOAD_TRAILER);
}

// 按子串判断正文是否未签名，涵盖普通和流式标记。
static inline bool is_v4_payload_unsigned(const char* const exp_payload_hash)
{
  return boost::contains(exp_payload_hash, "UNSIGNED-PAYLOAD");
}

// 根据后缀判断正文模式是否声明了尾部字段。
static inline bool have_checksum_trailer(const char* const exp_payload_hash)
{
  return boost::algorithm::ends_with(exp_payload_hash, "TRAILER");
}

// 只有完整匹配带签名尾部的模式才要求尾部验签。
static inline bool expect_trailer_signature(const char* const exp_payload_hash)
{
  return boost::equals(exp_payload_hash, AWS4_STREAMING_HMAC_SHA256_PAYLOAD_TRAILER);
}

// 结合长度和传输编码判断是否可按空正文处理。
static inline bool is_v4_payload_empty(const req_state* const s)
{
  /* from rfc2616 - 4.3 Message Body
   *
   * "The presence of a message-body in a request is signaled by the inclusion
   * of a Content-Length or Transfer-Encoding header field in the request's
   * message-headers." */
  // 有传输编码时，即便已知长度为零也不能直接推断无数据。
  return s->content_length == 0 &&
         s->info.env->get("HTTP_TRANSFER_ENCODING") == nullptr;
}

// 通过模式前缀区分流式正文与单段正文。
static inline bool is_v4_payload_streamed(const char* const exp_payload_hash)
{
  return boost::algorithm::starts_with(exp_payload_hash, "STREAMING-");
}

// 从原始查询重建验签参数，查询认证时排除客户端签名本身。
std::string get_v4_canonical_qs(const req_info& info, bool using_qs);

// 主动签名合并普通和系统参数，非 S3 路径另行使用正文摘要。
std::string gen_v4_canonical_qs(const req_info& info, bool is_non_s3_op);

// 根据签名头列表重建规范行，兼容开关只影响查询认证的主机端口。
boost::optional<std::string>
get_v4_canonical_headers(CephContext* cct,
                         const req_info& info,
                         const std::string_view& signedheaders,
                         bool using_qs,
                         bool force_boto2_compat);

// 主动签名同时生成头行和对应的分号分隔头名列表。
std::string gen_v4_canonical_headers(const req_info& info,
                                     const std::map<std::string, std::string>& extra_headers,
                                     string *signed_hdrs);

// 按协议顺序计算规范请求摘要，最后一段可以是正文模式标记。
extern sha256_digest_t
get_v4_canon_req_hash(CephContext* cct,
                      const std::string_view& http_verb,
                      const std::string& canonical_uri,
                      const std::string& canonical_qs,
                      const std::string& canonical_hdrs,
                      const std::string_view& signed_hdrs,
                      const std::string_view& request_payload_hash,
                      const DoutPrefixProvider *dpp);

// 将规范请求摘要转换为带日期和作用域的 V4 待签名文本。
AWSEngine::VersionAbstractor::string_to_sign_t
get_v4_string_to_sign(CephContext* cct,
                      const std::string_view& algorithm,
                      const std::string_view& request_date,
                      const std::string_view& credential_scope,
                      const sha256_digest_t& canonreq_hash,
                      const DoutPrefixProvider *dpp);

// 返回由访问密钥和作用域派生出的 V4 十六进制签名。
extern AWSEngine::VersionAbstractor::server_signature_t
get_v4_signature(const std::string_view& credential_scope,
                 CephContext* const cct,
                 const std::string_view& secret_key,
                 const AWSEngine::VersionAbstractor::string_to_sign_t& string_to_sign,
                 const DoutPrefixProvider *dpp);

// 返回 V2 的 Base64 签名，密钥为空或编码失败时抛出错误。
extern AWSEngine::VersionAbstractor::server_signature_t
get_v2_signature(CephContext*,
                 const std::string& secret_key,
                 const AWSEngine::VersionAbstractor::string_to_sign_t& string_to_sign);

// 预检签名取目标方法，其余请求使用原方法。
std::string get_canonical_method(const DoutPrefixProvider *dpp, RGWOpType op_type, const req_info& info);

void get_aws_version_and_auth_type(const req_state* s, string& aws_version, string& auth_type);
} /* namespace s3 */
} /* namespace auth */
} /* namespace rgw */
