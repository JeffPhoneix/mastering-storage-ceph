// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/S3Stream.h"
#include "common/armor.h"
#include "common/ceph_crypto.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ReadResult.h"
#include "librbd/migration/HttpClient.h"
#include "librbd/migration/HttpProcessorInterface.h"
#include <boost/beast/http.hpp>

#include <fmt/chrono.h>
#include <fmt/format.h>

#include <time.h>

namespace librbd {
namespace migration {

// 对象请求不带正文，签名使用请求行和头字段。
using HttpRequest = boost::beast::http::request<boost::beast::http::empty_body>;

namespace {

// 指向待迁移对象的地址字段。
const std::string URL_KEY {"url"};
// 访问标识既可直接给出也可引用集群配置。
const std::string ACCESS_KEY {"access_key"};
// 签名密钥独立于访问标识解析。
const std::string SECRET_KEY {"secret_key"};

} // anonymous namespace

// 适配 HTTP 客户端的发送前回调，使其能使用当前流的凭据。
template <typename I>
struct S3Stream<I>::HttpProcessor : public HttpProcessorInterface {
  // 所属流持有这个处理器，此处只保留反向引用。
  S3Stream* s3stream;

  // 在客户端建立前绑定负责认证的流。
  HttpProcessor(S3Stream* s3stream) : s3stream(s3stream) {
  }

  // 直接修改即将发送的请求，日期与签名使用同一份内容。
  void process_request(EmptyRequest& request) override {
    s3stream->process_request(request);
  }
};

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::S3Stream: " << this \
                           << " " << __func__ << ": "

// 保存连接环境，同时准备可交给客户端借用的处理器。
template <typename I>
S3Stream<I>::S3Stream(I* image_ctx, const json_spirit::mObject& json_object)
  : m_image_ctx(image_ctx), m_cct(image_ctx->cct),
    m_asio_engine(image_ctx->asio_engine), m_json_object(json_object),
    m_http_processor(std::make_unique<HttpProcessor>(this)) {
}

// 默认释放独占成员，显式关闭的完成通知由 close 提供。
template <typename I>
S3Stream<I>::~S3Stream() {
}

// 先解析所需参数，再让 HTTP 客户端建立连接。
template <typename I>
void S3Stream<I>::open(Context* on_finish) {
  auto& url_value = m_json_object[URL_KEY];
  // 地址缺失或不是字符串时直接报告参数错误。
  if (url_value.type() != json_spirit::str_type) {
    lderr(m_cct) << "failed to locate '" << URL_KEY << "' key" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  auto& access_key = m_json_object[ACCESS_KEY];
  // 访问标识必须以字符串给出，配置引用也遵循此规则。
  if (access_key.type() != json_spirit::str_type) {
    lderr(m_cct) << "failed to locate '" << ACCESS_KEY << "' key" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  auto& secret_key = m_json_object[SECRET_KEY];
  // 签名密钥类型不符时还没有创建连接。
  if (secret_key.type() != json_spirit::str_type) {
    lderr(m_cct) << "failed to locate '" << SECRET_KEY << "' key" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 将地址留给 HTTP 客户端进一步解析。
  m_url = url_value.get_str();

  // 通过源镜像的元数据连接访问集群配置。
  librados::Rados rados(m_image_ctx->md_ctx);
  int r = 0;
  m_access_key = access_key.get_str();
  // 只有配置引用才需要查询，否则直接使用原字符串。
  if (util::is_config_key_uri(m_access_key)) {
    // 成功后用配置值覆盖访问标识中的引用。
    r = util::get_config_key(rados, m_access_key, &m_access_key);
    // 查找失败保留底层错误，不再继续建立连接。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve access key from config: "
                   << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }
  }

  m_secret_key = secret_key.get_str();
  // 密钥是否来自集群配置与访问标识的来源相互独立。
  if (util::is_config_key_uri(m_secret_key)) {
    // 将引用解析为随后计算认证码所需的密钥。
    r = util::get_config_key(rados, m_secret_key, &m_secret_key);
    // 取密钥失败就终止打开，避免把引用本身用于认证。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve secret key from config: "
                   << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }
  }

  ldout(m_cct, 10) << "url=" << m_url << ", "
                   << "access_key=" << m_access_key << dendl;

  // 两项凭据就绪后才创建对象客户端。
  m_http_client.reset(HttpClient<I>::create(m_image_ctx, m_url));
  // 在发起请求前安装处理器，客户端只保存借用指针。
  m_http_client->set_http_processor(m_http_processor.get());
  // 将打开的最终通知交给客户端连接流程。
  m_http_client->open(on_finish);
}

// 根据打开实际到达的阶段决定是否需要关闭连接。
template <typename I>
void S3Stream<I>::close(Context* on_finish) {
  ldout(m_cct, 10) << dendl;

  // 配置校验或解析阶段失败时没有客户端可关闭。
  if (!m_http_client) {
    on_finish->complete(0);
    return;
  }

  // 已创建客户端时等待它完成关闭并报告结果。
  m_http_client->close(on_finish);
}

// 复用 HTTP 客户端对对象长度的查询。
template <typename I>
void S3Stream<I>::get_size(uint64_t* size, Context* on_finish) {
  ldout(m_cct, 10) << dendl;

  // 由客户端写回字节数并完成调用方的回调。
  m_http_client->get_size(size, on_finish);
}

// 把多段物理字节读交给 HTTP 客户端调度。
template <typename I>
void S3Stream<I>::read(io::Extents&& byte_extents, bufferlist* data,
                       Context* on_finish) {
  ldout(m_cct, 20) << "byte_extents=" << byte_extents << dendl;

  // 移交区间列表，输出缓冲由请求方保留到回调。
  m_http_client->read(std::move(byte_extents), data, on_finish);
}

// 为本次空正文请求填写时间和 S3 认证信息。
template <typename I>
void S3Stream<I>::process_request(HttpRequest& http_request) {
  ldout(m_cct, 20) << dendl;

  // format RFC 1123 date/time
  // 每次处理请求时重新取得当前时间。
  auto time = ceph::real_clock::to_time_t(ceph::real_clock::now());
  struct tm timeInfo;
  // 使用调用栈内的结构保存 UTC 时间。
  gmtime_r(&time, &timeInfo);

  // 请求头与下方待签名内容共用相同的日期文本。
  std::string date = fmt::format("{:%a, %d %b %Y %H:%M:%S %z}", timeInfo);
  http_request.set(boost::beast::http::field::date, date);

  // note: we don't support S3 subresources
  // 直接取已设置的请求目标，不单独整理子资源参数。
  std::string canonicalized_resource = std::string(http_request.target());

  // 方法后为内容摘要和内容类型各留一个空行，再接日期和资源。
  std::string string_to_sign = fmt::format(
    "{}\n\n\n{}\n{}",
    std::string(boost::beast::http::to_string(http_request.method())),
    date, canonicalized_resource);

  // create HMAC-SHA1 signature from secret key + string-to-sign
  sha1_digest_t digest;
  // 用实际密钥字节数初始化认证码计算。
  ceph::crypto::HMACSHA1 hmac(
    reinterpret_cast<const unsigned char*>(m_secret_key.data()),
    m_secret_key.size());
  // 只输入拼好的签名文本，不包含字符串结尾的空字符。
  hmac.Update(reinterpret_cast<const unsigned char*>(string_to_sign.data()),
              string_to_sign.size());
  // 将二进制结果交给后面的文本编码步骤。
  hmac.Final(reinterpret_cast<unsigned char*>(digest.v));

  // base64 encode the result
  char buf[64];
  // 限定输出容量并编码完整摘要，返回值给出有效字符数。
  int r = ceph_armor(std::begin(buf), std::begin(buf) + sizeof(buf),
                     reinterpret_cast<const char *>(digest.v),
                     reinterpret_cast<const char *>(digest.v + digest.SIZE));
  // 此处编码失败会终止进程，没有异步错误回调。
  if (r < 0) {
    ceph_abort("ceph_armor failed");
  }

  // store the access-key + signature in the HTTP authorization header
  // 只截取编码器写出的字符，不依赖缓冲末尾有终止符。
  std::string signature = std::string(std::begin(buf), std::begin(buf) + r);
  std::string authorization = fmt::format("AWS {}:{}", m_access_key, signature);
  // 将访问标识和签名写回待发送的同一请求。
  http_request.set(boost::beast::http::field::authorization, authorization);

  ldout(m_cct, 20) << "string_to_sign=" << string_to_sign << ", "
                   << "authorization=" << authorization << dendl;
}

// 只按请求范围构造保守的分配结果，无需访问对象内容。
template <typename I>
void S3Stream<I>::list_sparse_extents(io::Extents&& byte_extents,
                                      io::SparseExtents* sparse_extents,
                                      Context* on_finish) {
  // no sparseness information -- list the full range as DATA
  // 逐段保留原始对象字节偏移和长度。
  for (auto [byte_offset, byte_length] : byte_extents) {
    // 即使内容全零，也没有分配信息可据以声明空洞。
    sparse_extents->insert(byte_offset, byte_length,
                           {io::SPARSE_EXTENT_STATE_DATA, byte_length});
  }
  // 所有区间已在本地填好，直接完成查询。
  on_finish->complete(0);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::S3Stream<librbd::ImageCtx>;
