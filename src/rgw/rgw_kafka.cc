// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_kafka.h"
#include "rgw_url.h"
#include <librdkafka/rdkafka.h>
#include "include/ceph_assert.h"
#include <sstream>
#include <cstring>
#include <unordered_map>
#include <string>
#include <vector>
#include <shared_mutex> // for std::shared_lock
#include <thread>
#include <atomic>
#include <mutex>
#include <boost/algorithm/string.hpp>
#include <boost/functional/hash.hpp>
#include <boost/lockfree/queue.hpp>
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "include/utime.h"

#define dout_subsys ceph_subsys_rgw_notification

// this is the inverse of rd_kafka_errno2err
// see: https://github.com/confluentinc/librdkafka/blob/master/src/rdkafka.c
// 将交付报告转成正 errno，返回给通知端点时再取负。
inline int rd_kafka_err2errno(rd_kafka_resp_err_t err) {
  // 成功报告无需转换。
  if (err == 0) return 0;
  switch (err) {
    // 参数无效与配置冲突分别对应参数错误和资源忙。
    case RD_KAFKA_RESP_ERR__INVALID_ARG:
    return EINVAL;
  case RD_KAFKA_RESP_ERR__CONFLICT:
    return EBUSY;
  // 主题不存在和分区未知保留不同的错误码。
  case RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC:
    return ENOENT;
  case RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION:
    return ESRCH;
  // 请求超时与单条消息过期对等待方都表现为超时。
  case RD_KAFKA_RESP_ERR__TIMED_OUT:
  case RD_KAFKA_RESP_ERR__MSG_TIMED_OUT:
    return ETIMEDOUT;
  // 单条消息过大与生产者队列耗尽需要区分。
  case RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE:
    return EMSGSIZE;
  case RD_KAFKA_RESP_ERR__QUEUE_FULL:
    return ENOBUFS;                                                                                                                                                                                                                           
  // 未列出的库错误统一折算为输入输出失败。
  default:
    return EIO;
  }
}

namespace rgw::kafka {

// 连接自身的收尾原因独立于单条消息的交付结果。
enum Status {
  // 管理器退出时用于结束仍在等待的确认。
  STATUS_CONNECTION_CLOSED = -0x1002,
  // 空闲回收时标记被淘汰的连接。
  STATUS_CONNECTION_IDLE   = -0x1006,
  // 配置对象尚未分配成功，无法创建生产者。
  STATUS_CONF_ALLOC_FAILED = -0x2001,
};

// convert int status to string - both RGW and librdkafka values
// 先识别管理器自定义状态，再交给库解释其余数值。
inline std::string status_to_string(int s) {
  switch (s) {
    case STATUS_CONNECTION_CLOSED:
      return "Kafka connection closed";
    case STATUS_CONF_ALLOC_FAILED:
      return "Kafka configuration allocation failed";
    case STATUS_CONNECTION_IDLE:
      return "Kafka connection idle";
    // 这里按库枚举解释，不能据此反推出所有负 errno 的含义。
    default:
      return std::string(rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(s)));
  }
}

// 将端点解析得到的参数固化为连接表和消息队列都能持有的键。
connection_id_t::connection_id_t(
    const std::string& _broker,
    const std::string& _user,
    const std::string& _password,
    const boost::optional<const std::string&>& _ca_location,
    const boost::optional<const std::string&>& _ca_cert,
    const boost::optional<const std::string&>& _mechanism,
    bool _ssl,
    bool _verify_ssl,
    const boost::optional<const std::string&>& _ssl_certificate,
    const boost::optional<const std::string&>& _ssl_key,
    const boost::optional<const std::string&>& _ssl_key_password,
    const boost::optional<const std::string&>& _kerberos_service_name,
    const boost::optional<const std::string&>& _kerberos_principal,
    const boost::optional<const std::string&>& _kerberos_keytab
  )
    : broker(_broker), user(_user), password(_password), ssl(_ssl),
      verify_ssl(_verify_ssl) {

  // 缺省可选项保留空串，键中不再区分缺省和显式空串。
  if (_ca_location.has_value()) {
    ca_location = _ca_location.get();
  }
  // 即使给出路径也保留内联证书以区分信任配置。
  if (_ca_cert.has_value()) {
    ca_cert = _ca_cert.get();
  }
  // 保留机制原文，后续判定 GSSAPI 时才忽略大小写。
  if (_mechanism.has_value()) {
    mechanism = _mechanism.get();
  }
  // 客户端证书位置变化时需要另建连接。
  if (_ssl_certificate.has_value()) {
    ssl_certificate = _ssl_certificate.get();
  }
  // 将配套私钥的位置也纳入复用条件。
  if (_ssl_key.has_value()) {
    ssl_key = _ssl_key.get();
  }
  // 加密私钥的解锁口令随标识复制。
  if (_ssl_key_password.has_value()) {
    ssl_key_password = _ssl_key_password.get();
  }
  // 记录合并主题属性与全局配置后的服务名。
  if (_kerberos_service_name.has_value()) {
    kerberos_service_name = _kerberos_service_name.get();
  }
  // 不同认证主体不能共享同一生产者。
  if (_kerberos_principal.has_value()) {
    kerberos_principal = _kerberos_principal.get();
  }
  // 密钥表路径也是 Kerberos 连接身份的一部分。
  if (_kerberos_keytab.has_value()) {
    kerberos_keytab = _kerberos_keytab.get();
  }
}

// equality operator and hasher functor are needed
// so that connection_id_t could be used as key in unordered_map
// 逐项核对地址、凭据和验证策略，避免同一地址下串用不同安全配置。
bool operator==(const connection_id_t& lhs, const connection_id_t& rhs) {
  return lhs.broker == rhs.broker && lhs.user == rhs.user &&
         lhs.password == rhs.password && lhs.ca_location == rhs.ca_location &&
         lhs.ca_cert == rhs.ca_cert &&
         lhs.mechanism == rhs.mechanism && lhs.ssl == rhs.ssl &&
         lhs.verify_ssl == rhs.verify_ssl &&
         lhs.ssl_certificate == rhs.ssl_certificate &&
         lhs.ssl_key == rhs.ssl_key &&
         lhs.ssl_key_password == rhs.ssl_key_password &&
         lhs.kerberos_service_name == rhs.kerberos_service_name &&
         lhs.kerberos_principal == rhs.kerberos_principal &&
         lhs.kerberos_keytab == rhs.kerberos_keytab;
}

// 无序表按连接标识分桶，碰撞时仍须比较完整标识。
struct connection_id_hasher {
  // 组合与相等判断对应的字段，主题名称留给连接内部查找。
  std::size_t operator()(const connection_id_t& k) const {
    std::size_t h = 0;
    boost::hash_combine(h, k.broker);
    boost::hash_combine(h, k.user);
    boost::hash_combine(h, k.password);
    boost::hash_combine(h, k.ca_location);
    boost::hash_combine(h, k.ca_cert);
    boost::hash_combine(h, k.mechanism);
    boost::hash_combine(h, k.ssl);
    boost::hash_combine(h, k.verify_ssl);
    boost::hash_combine(h, k.ssl_certificate);
    boost::hash_combine(h, k.ssl_key);
    boost::hash_combine(h, k.ssl_key_password);
    boost::hash_combine(h, k.kerberos_service_name);
    boost::hash_combine(h, k.kerberos_principal);
    boost::hash_combine(h, k.kerberos_keytab);
    return h;
  }
};

// 仅拼接可识别连接的部分参数，省略密码和私钥口令。
std::string to_string(const connection_id_t& id) {
  std::ostringstream ss;
  ss << id.broker;
  if (!id.user.empty()) {
    ss << ":" << id.user;
  }
  if (!id.mechanism.empty()) {
    ss << " mechanism=" << id.mechanism;
  }
  if (!id.kerberos_service_name.empty()) {
    ss << " service=" << id.kerberos_service_name;
  }
  if (!id.kerberos_principal.empty()) {
    ss << " principal=" << id.kerberos_principal;
  }
  if (!id.kerberos_keytab.empty()) {
    ss << " keytab=" << id.kerberos_keytab;
  }
  return ss.str();
}

// convert int status to errno - both RGW and librdkafka values
// 将连接收尾原因和库错误统一为回调接受的非正值。
inline int status_to_errno(int s) {
  if (s == 0) return 0;
  switch (s) {
    // 主动关闭和空闲淘汰都无法再等待正常交付。
    case STATUS_CONNECTION_CLOSED:
      return -EIO;
    // 分配配置对象失败单独报告内存不足。
    case STATUS_CONF_ALLOC_FAILED:
      return -ENOMEM;
    case STATUS_CONNECTION_IDLE:
      return -EIO;
    default:
      // 库错误映射得到正值，在此转换为网关约定。
      return -rd_kafka_err2errno(static_cast<rd_kafka_resp_err_t>(s));
  }
}

// struct for holding the callback and its tag in the callback list
// 登记单个等待者，使乱序交付报告能按标签匹配。
struct reply_callback_with_tag_t {
  // 标签只在所属生产者的回调表内查找。
  uint64_t tag;
  // 保存通知端点传来的完成函数。
  reply_callback_t cb;
  
  // 登记时复制标签值，库持有的标签指针另行释放。
  reply_callback_with_tag_t(uint64_t _tag, reply_callback_t _cb) : tag(_tag), cb(_cb) {}
  
  // 允许按报告携带的整数直接查找登记项。
  bool operator==(uint64_t rhs) {
    return tag == rhs;
  }
};

// 每个连接独立维护尚未完成的确认。
typedef std::vector<reply_callback_with_tag_t> CallbackList;



// 连接对象同时保存生产者、主题句柄和此生产者的待确认消息。
struct connection_t {
  // 空指针表示尚未创建或已清理。
  rd_kafka_t* producer = nullptr;

  // 用库提供的销毁函数管理主题引用。
  struct rd_kafka_topic_deleter {
    // 主题从缓存移除时释放本地句柄。
    void operator()(rd_kafka_topic_t* topic) {
      rd_kafka_topic_destroy(topic);
    }
  };
  // 将句柄寿命绑定到所在连接的主题表。
  using topic_ptr = std::unique_ptr<rd_kafka_topic_t, rd_kafka_topic_deleter>;
  // 同名主题仅在同一生产者下复用。
  std::map<std::string, topic_ptr> topics;

  // 仅有回调的消息分配标签，从一开始递增。
  uint64_t delivery_tag = 1;
  // 零表示尚无连接错误，关闭时也用于给遗留回调定因。
  int status = 0;
  // 借用网关上下文读取超时和批量配置。
  CephContext* const cct;
  // 成功提交且未超限的回调留到交付报告或销毁时完成。
  CallbackList callbacks;
  // 引导地址用于发现集群中的其他代理。
  const std::string broker;
  // 决定是否为传输协议加上 TLS。
  const bool use_ssl;
  // 独立控制对代理证书的验证。
  const bool verify_ssl;
  // 未指定内联证书时使用的信任根路径。
  const boost::optional<std::string> ca_location;
  // 可直接交给库的 PEM 信任根。
  const boost::optional<std::string> ca_cert;
  // 非 GSSAPI 模式下非空用户名启用口令认证。
  const std::string user;
  // 与生效用户名配套的 SASL 密码。
  const std::string password;
  // 保留是否设置机制，以便区分默认 PLAIN 与显式选择。
  const boost::optional<std::string> mechanism;
  // 普通 TLS 分支加载的客户端证书位置。
  const boost::optional<std::string> ssl_certificate;
  // 与证书匹配的私钥文件位置。
  const boost::optional<std::string> ssl_key;
  // 可选的私钥文件解密口令。
  const boost::optional<std::string> ssl_key_password;
  // 目标服务对应的 Kerberos 名称。
  const boost::optional<std::string> kerberos_service_name;
  // 本地使用的 Kerberos 主体名称。
  const boost::optional<std::string> kerberos_principal;
  // 获取票据所用的密钥表位置。
  const boost::optional<std::string> kerberos_keytab;
  // 创建时起算，工作线程每次找到待发送连接时刷新。
  utime_t timestamp = ceph_clock_now();

  // cleanup of all internal connection resource
  // the object can still remain, and internal connection
  // resources created again on successful reconnection
  // 释放生产者关联资源，同时结束未被刷新操作完成的等待。
  void destroy() {
    // 创建失败或已经清理时无需再进入库。
    if (!producer) {
      // no producer, nothing to destroy
      return;
    }
    // wait for 500ms to try and handle pending callbacks
    // 最多等待五百毫秒，期间交付回调可从列表移除已完成项。
    rd_kafka_flush(producer, 500);
    // destroy all topics
    // 在生产者仍有效时释放各主题引用。
    topics.clear();
    // destroy producer
    // 销毁后不再通过该生产者收取交付报告。
    rd_kafka_destroy(producer);
    producer = nullptr;
    // fire all remaining callbacks (if not fired by rd_kafka_flush)
    // 只遍历刷新后剩下的回调，统一使用连接级状态。
    std::for_each(callbacks.begin(), callbacks.end(), [this](auto& cb_tag) {
        ldout(cct, 1) << "Kafka destroy: invoking callback with tag: "
                       << cb_tag.tag << " for: " << broker
                       << " with status: " << status_to_string(status) << dendl;
        // 唤醒仍等候此次发送结果的通知端点。
        cb_tag.cb(status_to_errno(status));
      });
    // 清空已通知的等待者并重置下次分配的标签。
    callbacks.clear();
    delivery_tag = 1;
    ldout(cct, 20) << "Kafka destroy: complete for: " << broker << dendl;
  }

  // ctor for setting immutable values
  // 保存配置副本，生产者创建过程无需再访问端点参数。
  connection_t(CephContext* _cct, const std::string& _broker, bool _use_ssl, bool _verify_ssl,
          const boost::optional<const std::string&>& _ca_location,
          const boost::optional<const std::string&>& _ca_cert,
          const std::string& _user, const std::string& _password, const boost::optional<const std::string&>& _mechanism,
          const boost::optional<const std::string&>& _ssl_certificate,
          const boost::optional<const std::string&>& _ssl_key,
          const boost::optional<const std::string&>& _ssl_key_password,
          const boost::optional<const std::string&>& _kerberos_service_name,
          const boost::optional<const std::string&>& _kerberos_principal,
          const boost::optional<const std::string&>& _kerberos_keytab) :
      cct(_cct), broker(_broker), use_ssl(_use_ssl), verify_ssl(_verify_ssl), ca_location(_ca_location), ca_cert(_ca_cert),
      user(_user), password(_password), mechanism(_mechanism),
      ssl_certificate(_ssl_certificate), ssl_key(_ssl_key), ssl_key_password(_ssl_key_password),
      kerberos_service_name(_kerberos_service_name), kerberos_principal(_kerberos_principal), kerberos_keytab(_kerberos_keytab) {}                                                                                                                                                        

  // dtor also destroys the internals
  // 连接表移除条目时也走同一套刷新和回调收尾流程。
  ~connection_t() {
    destroy();
  }
};

// 轮询或刷新触发交付报告，用连接指针和消息标签两级定位等待者。
void message_callback(rd_kafka_t* rk, const rd_kafka_message_t* rkmessage, void* opaque) {
  ceph_assert(opaque);

  // 全局不透明指针指向创建该生产者的连接。
  const auto conn = reinterpret_cast<connection_t*>(opaque);
  const auto result = rkmessage->err;

  if (rkmessage->err == 0) {
      ldout(conn->cct, 20) << "Kafka run: ack received with result=" << 
        rd_kafka_err2str(result) << dendl;
  } else {
    ldout(conn->cct, 1) << "Kafka run: nack received with result="
                        << rd_kafka_err2str(result)
                        << " for broker: " << conn->broker << dendl;
  }

  // 无确认模式没有逐条标签，报告到此为止。
  if (!rkmessage->_private) {
    ldout(conn->cct, 20) << "Kafka run: n/ack received without a callback" << dendl;
    return;  
  }

  // 取回提交时分配的标签，消息本身仍归库管理。
  const auto tag = reinterpret_cast<uint64_t*>(rkmessage->_private);
  const auto& callbacks_end = conn->callbacks.end();
  const auto& callbacks_begin = conn->callbacks.begin();
  // 按值查找允许报告顺序与发送顺序不同。
  const auto tag_it = std::find(callbacks_begin, callbacks_end, *tag);
  // 只有登记成功的等待者才能收到本次结果。
  if (tag_it != callbacks_end) {
      ldout(conn->cct, 20) << "Kafka run: n/ack received, invoking callback with tag=" << 
          *tag << dendl;
      // 先传递成功或负错误码，再移除登记项以免销毁时重复通知。
      tag_it->cb(-rd_kafka_err2errno(result));
      conn->callbacks.erase(tag_it);
  } else {
    // 回调表满时可能已经向上层报告忙，此时无需再次通知。
    // TODO add counter for acks with no callback
    ldout(conn->cct, 10) << "Kafka run: unsolicited n/ack received with tag=" << 
        *tag << dendl;
  }
  // 无论是否命中登记项，都回收这条报告携带的标签。
  delete tag;
  // rkmessage is destroyed automatically by librdkafka
}

void log_callback(const rd_kafka_t* rk, int level, const char *fac, const char *buf) {
  ceph_assert(rd_kafka_opaque(rk));
  
  const auto conn = reinterpret_cast<connection_t*>(rd_kafka_opaque(rk));
  if (level <= 3)
    ldout(conn->cct, 1) << "RDKAFKA-" << level << "-" << fac << ": " << rd_kafka_name(rk) << ": " << buf << dendl;
  else if (level <= 5)
    ldout(conn->cct, 2) << "RDKAFKA-" << level << "-" << fac << ": " << rd_kafka_name(rk) << ": " << buf << dendl;
  else if (level <= 6)
    ldout(conn->cct, 10) << "RDKAFKA-" << level << "-" << fac << ": " << rd_kafka_name(rk) << ": " << buf << dendl;
  else
    ldout(conn->cct, 20) << "RDKAFKA-" << level << "-" << fac << ": " << rd_kafka_name(rk) << ": " << buf << dendl;
}

void poll_err_callback(rd_kafka_t *rk, int err, const char *reason, void *opaque) {
  const auto conn = reinterpret_cast<connection_t*>(rd_kafka_opaque(rk));
  ldout(conn->cct, 10) << "Kafka run: poll error(" << err << "): " << reason << dendl;
}

// 连接表独占连接对象，删除表项会触发生产者清理。
using connection_t_ptr = std::unique_ptr<connection_t>;

// utility function to create a producer, when the connection object already exists
// 根据连接快照配置本地生产者，返回成功时尚未验证远端可达性。
bool new_producer(connection_t* conn) {
  // reset all status codes
  // 新建前清除旧状态并要求没有存活的生产者。
  conn->status = 0;
  ceph_assert(!conn->producer);

  auto kafka_conf_deleter = [](rd_kafka_conf_t* conf) {rd_kafka_conf_destroy(conf);};

  // 配置交出前由局部指针负责回收，设置失败也能释放。
  std::unique_ptr<rd_kafka_conf_t, decltype(kafka_conf_deleter)> conf(rd_kafka_conf_new(), kafka_conf_deleter);
  // 申请失败时记录内部状态，跳过所有库配置。
  if (!conf) {
    ldout(conn->cct, 1) << "Kafka connect: failed to allocate configuration" << dendl;
    conn->status = STATUS_CONF_ALLOC_FAILED;
    return false;
  }

  char errstr[512] = {0};

  // Kerberos 独立选择认证参数，不依赖用户名是否为空。
  const bool is_gssapi = conn->mechanism && boost::iequals(*conn->mechanism, "GSSAPI");

  // set message timeout
  // according to documentation, value of zero will expire the message based on retries.
  // however, testing with librdkafka v1.6.1 did not expire the message in that case. hence, a value of zero is changed to 1ms
  constexpr std::uint64_t min_message_timeout = 1;
  // 毫秒超时至少为一，避免零值下消息长时间不失效。
  const auto message_timeout = std::max(min_message_timeout, conn->cct->_conf->rgw_kafka_message_timeout);
  const auto batch_size = conn->cct->_conf->rgw_kafka_max_batch_size;
  ldout(conn->cct, 1) << "Kafka connect: broker=" << conn->broker
      << " use_ssl=" << conn->use_ssl
      << " user=" << conn->user
      << " message_timeout=" << message_timeout
      << " batch_size=" << batch_size << dendl;

  // 任一配置项被库拒绝都转入同一个失败出口。
  if (rd_kafka_conf_set(conf.get(), "message.timeout.ms", 
        std::to_string(message_timeout).c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;

  // 正值同时约束批次和消息字节数，零值沿用库默认设置。
  if (batch_size > 0) {
    if (rd_kafka_conf_set(conf.get(), "batch.size",
        std::to_string(batch_size).c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    if (rd_kafka_conf_set(conf.get(), "message.max.bytes",
        std::to_string(batch_size).c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
  }
  // get list of brokers based on the bootstrap broker
  // 将合并后的引导地址列表交给生产者。
  if (rd_kafka_conf_set(conf.get(), "bootstrap.servers", conn->broker.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;

  // GSSAPI 优先于普通口令分支，是否加密由传输开关决定。
  if (is_gssapi) {
    const char* security_protocol = conn->use_ssl ? "SASL_SSL" : "SASL_PLAINTEXT";
    if (rd_kafka_conf_set(conf.get(), "security.protocol", security_protocol, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(conf.get(), "sasl.mechanism", "GSSAPI", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    ldout(conn->cct, 20) << "Kafka connect: configured GSSAPI SASL" << dendl;

    // 仅覆盖明确提供的服务名，其余交给库选择。
    if (conn->kerberos_service_name) {
      if (rd_kafka_conf_set(conf.get(), "sasl.kerberos.service.name", conn->kerberos_service_name->c_str(), errstr, 
                            sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    }
    // 指定本地身份时将其传给 Kerberos。
    if (conn->kerberos_principal) {
      if (rd_kafka_conf_set(conf.get(), "sasl.kerberos.principal", conn->kerberos_principal->c_str(), errstr, 
                            sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    }
    // 有密钥表时配置文件位置，否则保留票据缓存方式。
    if (conn->kerberos_keytab) {
      if (rd_kafka_conf_set(conf.get(), "sasl.kerberos.keytab", conn->kerberos_keytab->c_str(), errstr,
                            sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    } else {
      ldout(conn->cct, 20) << "Kafka connect: GSSAPI without keytab; using ticket cache" << dendl;
    }
  } else if (conn->use_ssl) {
    // TLS 下提供用户名才附加 SASL 口令认证。
    if (!conn->user.empty()) {
      // use SSL+SASL
      if (rd_kafka_conf_set(conf.get(), "security.protocol", "SASL_SSL", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
          rd_kafka_conf_set(conf.get(), "sasl.username", conn->user.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
          rd_kafka_conf_set(conf.get(), "sasl.password", conn->password.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured SSL+SASL security" << dendl;

      // 显式机制优先，缺省时按 PLAIN 配置用户名和口令。
      if (conn->mechanism) {
        if (rd_kafka_conf_set(conf.get(), "sasl.mechanism", conn->mechanism->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
        ldout(conn->cct, 20) << "Kafka connect: successfully configured SASL mechanism" << dendl;
      } else {
        if (rd_kafka_conf_set(conf.get(), "sasl.mechanism", "PLAIN", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
        ldout(conn->cct, 20) << "Kafka connect: using default SASL mechanism" << dendl;
      }

    } else {
      // use only SSL
      // 没有用户名时只设置 TLS 协议。
      if (rd_kafka_conf_set(conf.get(), "security.protocol", "SSL", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured SSL security" << dendl;
    }
    // 内联信任根优先，路径次之，两者都缺省时沿用库配置。
    if (conn->ca_cert) {
      if (rd_kafka_conf_set(conf.get(), "ssl.ca.pem", conn->ca_cert->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured CA cert (PEM)" << dendl;
    } else if (conn->ca_location) {
      if (rd_kafka_conf_set(conf.get(), "ssl.ca.location", conn->ca_location->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured CA location" << dendl;
    } else {
      ldout(conn->cct, 20) << "Kafka connect: using default CA location" << dendl;
    }
    // 即使开启 TLS，对端证书校验仍由独立参数决定。
    if (rd_kafka_conf_set(conf.get(), "enable.ssl.certificate.verification",
                          conn->verify_ssl ? "true" : "false",
                          errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
      goto conf_error;
    }
    // 普通 TLS 分支按端点配置加载客户端身份证书。
    if (conn->ssl_certificate) {
      if (rd_kafka_conf_set(conf.get(), "ssl.certificate.location", conn->ssl_certificate->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured client certificate location" << dendl;
    }
    // 将配套私钥的位置传给库。
    if (conn->ssl_key) {
      if (rd_kafka_conf_set(conf.get(), "ssl.key.location", conn->ssl_key->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured client key location" << dendl;
    }
    // 仅在提供口令时配置私钥解锁参数。
    if (conn->ssl_key_password) {
      if (rd_kafka_conf_set(conf.get(), "ssl.key.password", conn->ssl_key_password->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured client key password" << dendl;
    }
    // Note: when librdkafka.1.0 is available the following line could be uncommented instead of the callback setting call
    // if (rd_kafka_conf_set(conn->conf, "enable.ssl.certificate.verification", "0", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;

    ldout(conn->cct, 20) << "Kafka connect: successfully configured security" << dendl;
  } else if (!conn->user.empty()) {
    // use SASL+PLAINTEXT
    // 进入明文口令分支前，连接入口已检查网关是否允许。
    if (rd_kafka_conf_set(conf.get(), "security.protocol", "SASL_PLAINTEXT", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(conf.get(), "sasl.username", conn->user.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(conf.get(), "sasl.password", conn->password.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
    ldout(conn->cct, 20) << "Kafka connect: successfully configured SASL_PLAINTEXT" << dendl;

    // 明文传输也可显式选择 SASL 机制，未指定则使用 PLAIN。
    if (conn->mechanism) {
      if (rd_kafka_conf_set(conf.get(), "sasl.mechanism", conn->mechanism->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured SASL mechanism" << dendl;
    } else {
      if (rd_kafka_conf_set(conf.get(), "sasl.mechanism", "PLAIN", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: using default SASL mechanism" << dendl;
    }
  }

  // GSSAPI 跳过了普通 TLS 分支，需单独应用信任配置。
  if (is_gssapi && conn->use_ssl) {
    // 同时提供两种来源时仍优先采用内联证书。
    if (conn->ca_cert) {
      if (rd_kafka_conf_set(conf.get(), "ssl.ca.pem", conn->ca_cert->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured CA cert (PEM)" << dendl;
    } else if (conn->ca_location) {
      if (rd_kafka_conf_set(conf.get(), "ssl.ca.location", conn->ca_location->c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
      ldout(conn->cct, 20) << "Kafka connect: successfully configured CA location" << dendl;
    } else {
      ldout(conn->cct, 20) << "Kafka connect: using default CA location" << dendl;
    }
    // 将端点的证书验证策略同步给加密的 Kerberos 连接。
    if (rd_kafka_conf_set(conf.get(), "enable.ssl.certificate.verification", conn->verify_ssl ? "true" : "false", errstr,
                          sizeof(errstr)) != RD_KAFKA_CONF_OK) goto conf_error;
  }

  // set the global callback for delivery success/fail
  // 生产者共用一个交付入口，实际完成函数由消息标签选择。
  rd_kafka_conf_set_dr_msg_cb(conf.get(), message_callback);
  // set the global opaque pointer to be the connection itself
  // 回调据此找到当前连接的等待列表。
  rd_kafka_conf_set_opaque(conf.get(), conn);
  // redirect kafka logs to RGW
  rd_kafka_conf_set_log_cb(conf.get(), log_callback);
  // define poll callback to allow reconnect
  // 该错误回调只记录轮询错误，不会逐项完成等待者。
  rd_kafka_conf_set_error_cb(conf.get(), poll_err_callback);
  // create the producer and move conf ownership to it
  // 交出配置指针后，局部智能指针不再负责释放。
  conn->producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf.release(), errstr, sizeof(errstr));
  // 创建失败时保留库错误，调用方不会插入连接表。
  if (!conn->producer) {
    conn->status = rd_kafka_last_error();
    ldout(conn->cct, 1) << "Kafka connect: failed to create producer: " << errstr << dendl;
    return false;
  }
  ldout(conn->cct, 20) << "Kafka connect: successfully created new producer" << dendl;
  {
    // set log level of producer
    const auto log_level = conn->cct->_conf->subsys.get_log_level(ceph_subsys_rgw);
    if (log_level <= 1)
      rd_kafka_set_log_level(conn->producer, 3);
    else if (log_level <= 2)
      rd_kafka_set_log_level(conn->producer, 5);
    else if (log_level <= 10)
      rd_kafka_set_log_level(conn->producer, 6);
    else
      rd_kafka_set_log_level(conn->producer, 7);
  }

  // 此处只确认本地句柄创建成功。
  return true;

conf_error:
  // 记录库的最近错误并让上层放弃本次建连。
  conn->status = rd_kafka_last_error();
  ldout(conn->cct, 1) << "Kafka connect: configuration failed: " << errstr << dendl;
  return false;
}

// struct used for holding messages in the message queue
// 封装跨线程发送所需的副本，避免排队期间借用端点的临时数据。
struct message_wrapper_t {
  // 工作线程出队时重新按标识查找连接。
  connection_id_t conn_id;
  // 主题名用于选取该连接下的本地句柄。
  std::string topic;
  // 保存通知端点序列化的事件内容。
  std::string message;
  // 空函数表示调用方只关心入队结果。
  const reply_callback_t cb;

  // 将消息和等待者复制到同一个队列元素中。
  message_wrapper_t(const connection_id_t& _conn_id,
                    const std::string& _topic,
                    const std::string& _message,
                    reply_callback_t _cb)
      : conn_id(_conn_id), topic(_topic), message(_message), cb(_cb) {}
};

// 复用范围由完整连接标识决定，每项独占一个生产者对象。
typedef std::
    unordered_map<connection_id_t, connection_t_ptr, connection_id_hasher>
        ConnectionList;
// 固定容量队列只传递指针，元素由消费方释放。
typedef boost::lockfree::queue<message_wrapper_t*, boost::lockfree::fixed_sized<true>> MessageQueue;

// 多个通知端点共享入队入口，由一个工作线程提交并轮询。
class Manager {
public:
  // 限制可同时保留的不同连接标识数。
  const size_t max_connections;
  // 每个生产者分别检查回调表容量。
  const size_t max_inflight;
  // 本地队列按消息条数限流。
  const size_t max_queue;
private:
  // 连接插入和空闲删除时分别增减，供外部独立读取。
  std::atomic<size_t> connection_count;
  // 请求工作线程退出的普通布尔标志，线程结束还需等待 join。
  bool stopped;
  // 轮询实际使用循环内读取的配置，此成员未参与计时。
  int read_timeout_ms;
  // 建连路径插入，工作线程按标识发送并淘汰空闲项。
  ConnectionList connections;
  // 入队成功后消息指针由管理器接管。
  MessageQueue messages;
  // 累计成功移交的消息条数。
  std::atomic<size_t> queued;
  // 按消费批次累计，包含出队后发送失败的消息。
  std::atomic<size_t> dequeued;
  // 工作线程通过此上下文动态读取轮询间隔。
  CephContext* const cct;
  // 串行化建连与删除表项，发送查找和回调表修改没有全程持此锁。
  mutable std::mutex connections_lock;
  // 后台线程驱动交付报告和空闲回收。
  std::thread runner;

  // TODO use rd_kafka_produce_batch for better performance
  // 出队后将消息交给库，无法提交时直接结束本次等待。
  void publish_internal(message_wrapper_t* message) {
    // 接管裸指针，使每条提前返回路径都能释放消息副本。
    const std::unique_ptr<message_wrapper_t> msg_deleter(message);
    // 队列不持有连接引用，消费时连接可能已被淘汰。
    const auto conn_it = connections.find(message->conn_id);
    if (conn_it == connections.end()) {
      ldout(cct, 1) << "Kafka publish: connection was deleted while message was in the queue" << dendl;
      // 仅确认模式有等待者需要接收连接关闭错误。
      if (message->cb) {
        message->cb(status_to_errno(STATUS_CONNECTION_CLOSED));
      }
      return;
    }
    auto& conn = conn_it->second;

    // 按尝试发送的时间刷新空闲计时，即使后续提交失败也已刷新。
    conn->timestamp = ceph_clock_now(); 

    ceph_assert(conn->producer);
    // 已有连接错误时不再尝试创建主题或提交消息。
    if (conn->status != 0) {
      // connection had an issue while message was in the queue
      // TODO add error stats
      ldout(conn->cct, 1) << "Kafka publish: producer was closed while message was in the queue. with status: " << status_to_string(conn->status) << dendl;
      // 将连接状态转成等待方认识的负错误码。
      if (message->cb) {
        message->cb(status_to_errno(conn->status));
      }
      return;
    }

    // create a new topic unless it was already created
    // 先查当前生产者的主题缓存。
    auto topic_it = conn->topics.find(message->topic);
    if (topic_it == conn->topics.end()) {
      // 未命中才申请本地主题句柄，此处不确认远端主题存在。
      connection_t::topic_ptr topic(rd_kafka_topic_new(conn->producer, message->topic.c_str(), nullptr));
      if (!topic) {
        // 立即保存库错误，失败的句柄不会写入缓存。
        const auto err = rd_kafka_last_error();
        ldout(conn->cct, 1) << "Kafka publish: failed to create topic: " << message->topic << " error: " 
          << rd_kafka_err2str(err) << "(" << err << ")" << dendl;
        // 通知等待者创建失败，本条消息没有后续交付报告。
        if (message->cb) {
          message->cb(-rd_kafka_err2errno(err));
        }
        return;
      }
      // 将新句柄交给连接持有，后续同名发送直接复用。
      topic_it = conn->topics.emplace(message->topic, std::move(topic)).first;
      ldout(conn->cct, 20) << "Kafka publish: successfully created topic: " << message->topic << dendl;
    } else {
        ldout(conn->cct, 20) << "Kafka publish: reused existing topic: " << message->topic << dendl;
    }

    // 只有需要确认时才分配独立标签，供库在报告中原样带回。
    const auto tag = (message->cb == nullptr ? nullptr : new uint64_t(conn->delivery_tag++));
    // 由库选择分区并复制载荷，函数返回后可销毁队列元素。
    const auto rc = rd_kafka_produce(
            topic_it->second.get(),
            // TODO: non builtin partitioning
            RD_KAFKA_PARTITION_UA,
            // make a copy of the payload
            // so it is safe to pass the pointer from the string
            RD_KAFKA_MSG_F_COPY,
            message->message.data(),
            message->message.length(),
            // optional key and its length
            nullptr, 
            0,
            // opaque data: tag, used in the global callback
            // in order to invoke the real callback
            // null if no callback exists
            tag);
    // 同步拒绝意味着库没有接管此次投递。
    if (rc == -1) {
      const auto err = rd_kafka_last_error();
      ldout(conn->cct, 1) << "Kafka publish: failed to produce for topic: "
                          << message->topic
                          << ". with error: " << rd_kafka_err2str(err) << dendl;
      // immediatly invoke callback on error if needed
      // 此时直接回报错误，无需等待轮询。
      if (message->cb) {
        message->cb(-rd_kafka_err2errno(err));
      }
      // 没有交付报告负责释放标签，由当前线程回收。
      delete tag;
      return;
    }
   
    // 库已接受消息，此时才检查能否继续跟踪确认。
    if (tag) {
      auto const q_len = conn->callbacks.size();
      // 上限按当前连接的待回调条数计算。
      if (q_len < max_inflight) {
        ldout(conn->cct, 20)
            << "Kafka publish (with callback, tag=" << *tag
            << "): OK. Queue has: " << q_len + 1 << " callbacks" << dendl;
        // 复制标签值和完成函数，消息包装释放后仍可通知。
        conn->callbacks.emplace_back(*tag, message->cb);
      } else {
        // immediately invoke callback with error - this is not a connection error
        ldout(conn->cct, 1) << "Kafka publish (with callback): failed with error: callback queue full" << dendl;
        // 报忙不会撤销已提交的消息，后续报告只负责回收标签。
        message->cb(-EBUSY);
        // tag will be deleted when the global callback is invoked
      }
    } else {
        ldout(conn->cct, 20) << "Kafka publish (no callback): OK" << dendl;
    }
    // coverity[leaked_storage:SUPPRESS]
  }

  // 每轮先消费本地发送队列，再轮询各个仍活跃的生产者。
  void run() noexcept {
    ceph_pthread_setname("kafka_manager");
    // 停止标志在轮次之间检查，不中断当前批次。
    while (!stopped) {

      // publish all messages in the queue
      auto reply_count = 0U;
      // 逐条交给发送路径，返回值统计消费量而非成功投递量。
      const auto send_count = messages.consume_all([this](auto message){this->publish_internal(message);});
      // 整批处理结束后才更新出队总数。
      dequeued += send_count;
      ConnectionList::iterator conn_it;
      ConnectionList::const_iterator end_it;
      {
        // thread safe access to the connection list
        // once the iterators are fetched they are guaranteed to remain valid
        // 与建连和删除共用锁取得迭代器，后续轮询在锁外进行。
        std::lock_guard lock(connections_lock);
        conn_it = connections.begin();
        end_it = connections.end();
      }

      // 每轮重新读取毫秒间隔，各连接分别使用这个等待上限。
      const auto read_timeout = cct->_conf->rgw_kafka_sleep_timeout;
      // loop over all connections to read acks
      // 删除分支直接取得后继，正常轮询后才手动前移。
      for (;conn_it != end_it;) {
        
        auto& conn = conn_it->second;

        // Checking the connection idleness
        // 以最近活动时间的整秒部分加空闲秒数为截止点。
        if(conn->timestamp.sec() + conn->cct->_conf->rgw_kafka_connection_idle < ceph_clock_now()) {
          ldout(conn->cct, 20) << "kafka run: deleting a connection that was idle for: " << 
            conn->cct->_conf->rgw_kafka_connection_idle << " seconds. last activity was at: " << conn->timestamp << dendl;
          // 重新加锁后标记淘汰原因，删除时析构会完成剩余回调。
          std::lock_guard lock(connections_lock);
          conn->status = STATUS_CONNECTION_IDLE;
          // 使用删除返回的后继，避免再访问已销毁的连接。
          conn_it = connections.erase(conn_it);
          --connection_count; \
          continue;
        }

        // 轮询驱动交付回调，返回的事件数用于判断是否需要休眠。
        reply_count += rd_kafka_poll(conn->producer, read_timeout);

        // just increment the iterator
        ++conn_it;
      }
      // sleep if no messages were received or published across all connection
      // 既没消费消息也没处理事件时才额外休眠三倍轮询间隔。
      if (send_count == 0 && reply_count == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(read_timeout*3));
        // TODO: add exponential backoff to sleep time
      }
    }
  }

  // used in the dtor for message cleanup
  // 停机时直接释放未消费的包装，不调用其中的完成函数。
  static void delete_message(const message_wrapper_t* message) {
    delete message;
  }

public:
  // 初始化有界队列和连接表后启动消费线程。
  Manager(size_t _max_connections,
      size_t _max_inflight,
      size_t _max_queue, 
      CephContext* _cct) : 
    max_connections(_max_connections),
    max_inflight(_max_inflight),
    max_queue(_max_queue),
    connection_count(0),
    stopped(false),
    connections(_max_connections),
    messages(max_queue),
    queued(0),
    dequeued(0),
    cct(_cct),
    runner(&Manager::run, this) {
      // The hashmap has "max connections" as the initial number of buckets, 
      // and allows for 10 collisions per bucket before rehash.
      // This is to prevent rehashing so that iterators are not invalidated 
      // when a new connection is added.
      // 提高整体装载因子以减少插入时重哈希导致的迭代器失效。
      connections.max_load_factor(10.0);
  }

  // non copyable
  // 管理器独占工作线程和队列内的消息，禁止复制。
  Manager(const Manager&) = delete;
  const Manager& operator=(const Manager&) = delete;

  // stop the main thread
  // 只设置停止标志，等待线程退出由析构路径负责。
  void stop() {
    stopped = true;
  }

  // connect to a broker, or reuse an existing connection if already connected
  // 合并通知主题与地址中的安全参数，按最终标识复用或创建连接。
  bool connect(connection_id_t& conn_id,
               const std::string& url,
               bool use_ssl,
               bool verify_ssl,
               boost::optional<const std::string&> ca_location,
               boost::optional<const std::string&> ca_cert,
               boost::optional<const std::string&> mechanism,
               boost::optional<const std::string&> topic_user_name,
               boost::optional<const std::string&> topic_password,
               boost::optional<const std::string&> brokers,
               boost::optional<const std::string&> ssl_certificate,
               boost::optional<const std::string&> ssl_key,
               boost::optional<const std::string&> ssl_key_password,
               boost::optional<const std::string&> topic_kerberos_service_name,
               boost::optional<const std::string&> topic_kerberos_principal,
               boost::optional<const std::string&> topic_kerberos_keytab) {
    // 已请求停止时拒绝新增端点。
    if (stopped) {
      ldout(cct, 1) << "Kafka connect: manager is stopped" << dendl;
      return false;
    }

    std::string user;
    std::string password;
    std::string broker_list;
    // 拆出引导地址和可选凭据，地址无法解析时不进入连接表。
    if (!parse_url_authority(url, broker_list, user, password)) {
      // TODO: increment counter
      ldout(cct, 1) << "Kafka connect: URL parsing failed" << dendl;
      return false;
    }

    // check if username/password was already supplied via topic attributes
    // and if also provided as part of the endpoint URL issue a warning
    // 主题属性逐项覆盖地址中的用户名和密码。
    if (topic_user_name.has_value()) {
      if (!user.empty()) {
        ldout(cct, 5) << "Kafka connect: username provided via both topic attributes and endpoint URL: using topic attributes" << dendl;
      }
      user = topic_user_name.get();
    }
    // 密码单独覆盖，是否成对在合并后检查。
    if (topic_password.has_value()) {
      if (!password.empty()) {
        ldout(cct, 5) << "Kafka connect: password provided via both topic attributes and endpoint URL: using topic attributes" << dendl;
      }
      password = topic_password.get();
    }

    // 忽略机制名称大小写选择认证路径。
    const bool is_gssapi = mechanism.has_value() && boost::iequals(mechanism.get(), "GSSAPI");

    // 使用 Kerberos 时清除普通凭据，避免其影响连接复用。
    if (is_gssapi) {
      if (!user.empty() || !password.empty()) {
        ldout(cct, 5) << "Kafka connect: user/password provided with GSSAPI; ignoring" << dendl;
      }
      user.clear();
      password.clear();
    } else {
      // 非 Kerberos 模式允许均为空，拒绝只提供其中一项。
      if (user.empty() != password.empty()) {
        ldout(cct, 1) << "Kafka connect: user and password must be provided together" << dendl;
        return false;
      }

      // 携带口令又未加密时，必须显式允许通知凭据明文传输。
      if (!user.empty() && !use_ssl && !g_conf().get_val<bool>("rgw_allow_notification_secrets_in_cleartext")) {
        ldout(cct, 1) << "Kafka connect: user/password are only allowed over secure connection" << dendl;
        return false;
      }
    }
    
    // ssl_certificate and ssl_key must both be provided for mTLS
    // 按参数是否出现检查证书与私钥配对，此检查本身不会开启 TLS。
    if (ssl_certificate.has_value() != ssl_key.has_value()) {
      ldout(cct, 1) << "Kafka connect: both ssl_certificate and ssl_key must be provided for mTLS (got only "
                    << (ssl_certificate.has_value() ? "ssl_certificate" : "ssl_key") << ")" << dendl;
      return false;
    }
    
    boost::optional<const std::string&> kerberos_service_name;
    boost::optional<const std::string&> kerberos_principal;
    boost::optional<const std::string&> kerberos_keytab;

    // 仅在 Kerberos 模式下收集服务、主体和密钥表。
    if (is_gssapi) {
      // 主题服务名优先，未指定才考虑非空的全局配置。
      if (topic_kerberos_service_name.has_value()) {
        kerberos_service_name = topic_kerberos_service_name;
      } else if (!cct->_conf->rgw_kafka_sasl_kerberos_service_name.empty()) {
        kerberos_service_name = boost::optional<const std::string&>(cct->_conf->rgw_kafka_sasl_kerberos_service_name);
      }
      // 主体没有在此处使用全局回退值。
      if (topic_kerberos_principal.has_value()) {
        kerberos_principal = topic_kerberos_principal;
      }
      // 密钥表未指定时保持缺省状态。
      if (topic_kerberos_keytab.has_value()) {
        kerberos_keytab = topic_kerberos_keytab;
      }
    }
    

    // 将附加代理接到端点地址后，顺序也会影响连接键。
    if (brokers.has_value()) {
      broker_list.append(",");
      broker_list.append(brokers.get());
    }

    // 先固化最终参数，缩短查表前占用互斥锁的时间。
    connection_id_t tmp_id(broker_list, user, password, ca_location, ca_cert, mechanism,
                           use_ssl, verify_ssl, ssl_certificate, ssl_key, ssl_key_password,
                           kerberos_service_name, kerberos_principal, kerberos_keytab);
    // 将查重、容量检查和插入放在同一临界区，与空闲删除互斥。
    std::lock_guard lock(connections_lock);
    const auto it = connections.find(tmp_id);
    // note that ssl vs. non-ssl connection to the same host are two separate connections
    // 命中只返回标识，不探测生产者状态，也不刷新最近发送时间。
    if (it != connections.end()) {
      // connection found - return even if non-ok
      ldout(cct, 20) << "Kafka connect: connection found: " << to_string(tmp_id)
                     << dendl;
      conn_id = std::move(tmp_id);
      return true;
    }

    // connection not found, creating a new one
    // 仅新增连接消耗名额，达到上限时仍可复用已有项。
    if (connection_count >= max_connections) {
      // TODO: increment counter
      ldout(cct, 1) << "Kafka connect: max connections exceeded" << dendl;
      return false;
    }

    // 连接对象独立保存配置，创建失败时由局部指针清理。
    auto conn = std::make_unique<connection_t>(cct, broker_list, use_ssl, verify_ssl, ca_location, ca_cert, user, password,
                                               mechanism, ssl_certificate, ssl_key, ssl_key_password,
                                               kerberos_service_name, kerberos_principal, kerberos_keytab);
    // 生产者创建失败则不计数，也不向调用者交出新标识。
    if (!new_producer(conn.get())) {
      ldout(cct, 10) << "Kafka connect: producer creation failed in new connection" << dendl;
      return false;
    }
    // 成功后增加连接数并把对象所有权转给连接表。
    ++connection_count;
    connections.emplace(tmp_id, std::move(conn));

    ldout(cct, 10) << "Kafka connect: new connection is created: "
                   << to_string(tmp_id)
                   << " . Total connections: " << connection_count << dendl;
    // 表内已保存键副本，临时键可移交给通知端点。
    conn_id = std::move(tmp_id);
    return true;
  }

  // TODO publish with confirm is needed in "none" case as well, cb should be invoked publish is ok (no ack)
  // 无确认路径仅将事件副本放入本地队列。
  int publish(const connection_id_t& conn_id,
              const std::string& topic,
              const std::string& message) {
    // 已停止时没有线程继续消费，直接拒绝提交。
    if (stopped) {
      return -ESRCH;
    }
    // 空回调使工作线程跳过标签分配。
    auto message_wrapper =
        std::make_unique<message_wrapper_t>(conn_id, topic, message, nullptr);
    // 只有队列接受指针后才能释放局部所有权并记账。
    if (messages.push(message_wrapper.get())) {
      std::ignore = message_wrapper.release();
      ++queued;
      return 0;
    }
    // 队列已满，局部指针销毁未移交的消息。
    return -EBUSY;
  }

  // 确认路径把等待者与事件一起排队，返回值只报告本次入队。
  int publish_with_confirm(const connection_id_t& conn_id,
                           const std::string& topic,
                           const std::string& message,
                           reply_callback_t cb) {
    // 停机拒绝时由调用方自行结束等待。
    if (stopped) {
      return -ESRCH;
    }
    // 保存回调副本，供异步提交失败或交付报告使用。
    auto message_wrapper =
        std::make_unique<message_wrapper_t>(conn_id, topic, message, cb);
    // 入队成功才由消费线程接管消息。
    if (messages.push(message_wrapper.get())) {
      std::ignore = message_wrapper.release();
      ++queued;
      return 0;
    }
    // 未入队时没有任何异步回调会唤醒调用方。
    return -EBUSY;
  }

  // dtor wait for thread to stop
  // then connection are cleaned-up
  // 先等待消费线程退出，再分别清理排队消息与已提交的确认。
  ~Manager() {
    stopped = true;
    // 等当前发送和轮询循环结束，避免清理时仍在消费。
    runner.join();
    // 剩余队列元素直接删除，未进入连接的回调表。
    messages.consume_all(delete_message);
    // 预设关闭状态，随后连接析构可据此通知刷新后仍未完成的回调。
    std::for_each(connections.begin(), connections.end(), [](auto& conn_pair) {
        conn_pair.second->status = STATUS_CONNECTION_CLOSED;
      });
  }

  // get the number of connections
  // 原子读取连接计数，无需遍历连接表。
  size_t get_connection_count() const {
    return connection_count;
  }
  
  // get the number of in-flight messages
  // 按已登记回调汇总在途量，无确认消息不计入。
  size_t get_inflight() const {
    size_t sum = 0;
    // 锁住表结构以防遍历期间增删连接，回调增删并未使用这把锁。
    std::lock_guard lock(connections_lock);
    std::for_each(connections.begin(), connections.end(), [&sum](auto& conn_pair) {
        sum += conn_pair.second->callbacks.size();
      });
    return sum;
  }

  // running counter of the queued messages
  // 入队总数不会因消费而递减。
  size_t get_queued() const {
    return queued;
  }

  // running counter of the dequeued messages
  // 出队总数在每批消费完成后更新。
  size_t get_dequeued() const {
    return dequeued;
  }
};

// singleton manager
// note that the manager itself is not a singleton, and multiple instances may co-exist
// 全局入口共用的管理器由通知子系统初始化和销毁。
static Manager* s_manager = nullptr;
// 独占锁保护实例更替，共享锁使转发期间实例存活。
static std::shared_mutex s_manager_mutex;

// 默认最多保留二百五十六个连接。
static const size_t MAX_CONNECTIONS_DEFAULT = 256;
// 单个连接默认允许八千一百九十二条待确认记录。
static const size_t MAX_INFLIGHT_DEFAULT = 8192; 
// 管理器本地队列默认容纳八千一百九十二条消息。
static const size_t MAX_QUEUE_DEFAULT = 8192;

// 在通知子系统启动时安装唯一的全局实例。
bool init(CephContext* cct) {
  // 独占锁阻止其他初始化、关闭和调用转发同时访问指针。
  std::unique_lock lock(s_manager_mutex);
  // 重复初始化不能替换运行中的线程。
  if (s_manager) {
    return false;
  }
  // TODO: take conf from CephContext
  // 采用固定上限创建管理器并启动轮询。
  s_manager = new Manager(MAX_CONNECTIONS_DEFAULT, MAX_INFLIGHT_DEFAULT, MAX_QUEUE_DEFAULT, cct);
  return true;
}

// 在独占访问下停止并释放共享管理器。
void shutdown() {
  // 等已进入的共享调用返回后才销毁实例。
  std::unique_lock lock(s_manager_mutex);
  delete s_manager;
  // 清空指针使后续调用识别未初始化状态。
  s_manager = nullptr;
}

// 把通知端点的地址和安全选项转交给共享管理器。
bool connect(connection_id_t& conn_id,
             const std::string& url,
             bool use_ssl,
             bool verify_ssl,
             boost::optional<const std::string&> ca_location,
             boost::optional<const std::string&> ca_cert,
             boost::optional<const std::string&> mechanism,
             boost::optional<const std::string&> user_name,
             boost::optional<const std::string&> password,
             boost::optional<const std::string&> brokers,
             boost::optional<const std::string&> ssl_certificate,
             boost::optional<const std::string&> ssl_key,
             boost::optional<const std::string&> ssl_key_password,
             boost::optional<const std::string&> kerberos_service_name,
             boost::optional<const std::string&> kerberos_principal,
             boost::optional<const std::string&> kerberos_keytab) {
  // 共享锁覆盖建连全过程，内部再用连接表锁协调并发建连。
  std::shared_lock lock(s_manager_mutex);
  // 管理器缺失时端点构造会收到失败结果。
  if (!s_manager) return false;
  return s_manager->connect(conn_id, url, use_ssl, verify_ssl, ca_location, ca_cert,
                            mechanism, user_name, password, brokers,
                            ssl_certificate, ssl_key, ssl_key_password,
                            kerberos_service_name, kerberos_principal, kerberos_keytab);
}

// 无确认入口在共享锁内完成本地入队。
int publish(const connection_id_t& conn_id,
            const std::string& topic,
            const std::string& message) {
  std::shared_lock lock(s_manager_mutex);
  // 没有可用管理器时直接向通知端点返回负值。
  if (!s_manager) return -ESRCH;
  return s_manager->publish(conn_id, topic, message);
}

// 确认入口只在提交期间持有共享锁，等待发生在调用方。
int publish_with_confirm(const connection_id_t& conn_id,
                         const std::string& topic,
                         const std::string& message,
                         reply_callback_t cb) {
  std::shared_lock lock(s_manager_mutex);
  // 管理器不可用时回调没有被接管。
  if (!s_manager) return -ESRCH;
  return s_manager->publish_with_confirm(conn_id, topic, message, cb);
}

// 持共享锁读取当前实例的连接数，实例缺失按零计。
size_t get_connection_count() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_connection_count();
}
  
// 在实例存活期间汇总连接回调，内部再取得连接表锁。
size_t get_inflight() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_inflight();
}

// 读取当前实例的入队累计值，关闭后返回零。
size_t get_queued() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_queued();
}

// 读取当前实例的消费累计值，关闭后返回零。
size_t get_dequeued() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_dequeued();
}

// 共享锁下查询连接容量，未初始化时报告默认值。
size_t get_max_connections() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_CONNECTIONS_DEFAULT;
  return s_manager->max_connections;
}

// 查询每连接回调上限，实例不存在时沿用默认上限。
size_t get_max_inflight() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_INFLIGHT_DEFAULT;
  return s_manager->max_inflight;
}

// 查询全局队列容量，实例不存在时仍返回默认容量。
size_t get_max_queue() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_QUEUE_DEFAULT;
  return s_manager->max_queue;
}

} // namespace kafka

