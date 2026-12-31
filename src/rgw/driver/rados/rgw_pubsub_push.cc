// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_pubsub_push.h"
#include <shared_mutex> // for std::shared_lock
#include <string>
#include <sstream>
#include <algorithm>
#include <curl/curl.h>
#include "common/Formatter.h"
#include "common/iso_8601.h"
#include "common/JSONFormatter.h"
#include "common/async/completion.h"
#include "common/async/yield_waiter.h"
#include "common/async/waiter.h"
#include "rgw_asio_thread.h"
#include "rgw_common.h"
#include "rgw_data_sync.h"
#include "rgw_pubsub.h"
#include "acconfig.h"
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
#include "rgw_amqp.h"
#endif
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
#include "rgw_kafka.h"
#endif
//#include <boost/asio/yield.hpp>
#include <boost/algorithm/string.hpp>
#include <functional>
#include "rgw_perf_counters.h"

#define dout_subsys ceph_subsys_rgw_notification

using namespace rgw;

// 各协议共用事件封装，单条通知也按数组发送。
template<typename EventType>
std::string json_format_pubsub_event(const EventType& event) {
  std::stringstream ss;
  JSONFormatter f(false);
  {
    // 通过作用域控制外层对象与内部数组的闭合顺序。
    Formatter::ObjectSection s(f, EventType::json_type_plural);
    {
      // 用事件类型约定的复数名称作为数组字段。
      Formatter::ArraySection s(f, EventType::json_type_plural);
      // 将完整事件作为匿名数组元素写入。
      encode_json("", event, &f);
    }
  }
  // 两层容器闭合后再取出可发送的正文。
  f.flush(ss);
  return ss.str();
}
  
// 区分缺失的选项和无法解析的显式布尔值。
bool get_bool(const RGWHTTPArgs& args, const std::string& name, bool default_value) {
  bool value;
  bool exists;
  // 非法输入转为配置异常，避免静默采用默认值。
  if (args.get_bool(name.c_str(), &value, &exists) == -EINVAL) {
    throw RGWPubSubEndpoint::configuration_error("invalid boolean value for " + name);
  }
  // 只有缺少参数时才采用调用方传入的默认值。
  if (!exists) {
    return default_value;
  }
  return value;
}

// 各 HTTP 端点共用通知服务持有的请求管理器。
static std::unique_ptr<RGWHTTPManager> s_http_manager;
// 发送方持共享锁直到等待结束，启停方持独占锁更换管理器。
static std::shared_mutex s_http_manager_mutex;
// 原子计数允许多个持共享锁的发送方同时登记在途请求。
static std::atomic<unsigned> s_http_manager_inflight(0);

// 将一条桶事件封装成发往订阅地址的 POST 请求。
class RGWPubSubHTTPEndpoint : public RGWPubSubEndpoint {
private:
  // 借用上下文以便每次发送时读取限流和超时配置。
  CephContext* const cct;
  // 保存完整目标地址，保留原协议和路径。
  const std::string endpoint;
  // 用同一整数类型容纳两种预设和三位状态码。
  typedef unsigned ack_level_t;
  // 确认级别只在构造时校验，发送时尚未据此判断响应。
  ack_level_t ack_level; // TODO: not used for now
  // 证书校验默认开启，订阅参数可显式关闭。
  const bool verify_ssl;
  // 启用时额外发送事件头，正文仍用原事件格式。
  const bool cloudevents;
  // 零表示接受任意响应的配置。
  static const ack_level_t ACK_LEVEL_ANY = 0;
  // 一表示要求非错误响应的配置，与三位状态码分开。
  static const ack_level_t ACK_LEVEL_NON_ERROR = 1;

public:
  // 创建端点时解析布尔选项和确认级别。
  RGWPubSubHTTPEndpoint(const std::string& _endpoint, const RGWHTTPArgs& args, CephContext* _cct) : 
    cct(_cct), endpoint(_endpoint), verify_ssl(get_bool(args, "verify-ssl", true)), cloudevents(get_bool(args, "cloudevents", false)) 
  {
    bool exists;
    // 存在标志用于区分缺省与显式字符串。
    const auto& str_ack_level = args.get("http-ack-level", &exists);
    // 缺省时沿用任意响应模式。
    if (!exists || str_ack_level == "any") {
      // "any" is default
      ack_level = ACK_LEVEL_ANY;
    // 非错误模式只在此保存对应标志。
    } else if (str_ack_level == "non-error") {
      ack_level = ACK_LEVEL_NON_ERROR;
    } else {
      // 其余输入按十进制前缀转换，没有检查整串是否全为数字。
      ack_level = std::atoi(str_ack_level.c_str());
      // 转换结果必须在一百到五百九十九之间。
      if (ack_level < 100 || ack_level >= 600) {
        throw configuration_error("HTTP/S: invalid http-ack-level: " + str_ack_level);
      }
    }
  }

  // 提交并等待本次推送，栈上的请求及响应缓冲区在等待期间保持有效。
  int send(const DoutPrefixProvider* dpp, const rgw_pubsub_s3_event& event,
           optional_yield y) override {
    // 共享锁跨越整个等待过程，阻止关闭方提前释放管理器。
    std::shared_lock lock(s_http_manager_mutex);
    // 管理器不存在时拒绝请求，不计入在途数。
    if (!s_http_manager) {
      ldout(cct, 1) << "ERROR: send failed. http endpoint manager not running" << dendl;
      return -ESRCH;
    }
    // 每次读取最新配置，零表示不限制并发。
    const auto max_inflight = cct->_conf->rgw_http_notif_max_inflight;
    // 检查与递增分开，并发发送者可能同时通过检查而超过上限。
    if (max_inflight != 0 &&
        s_http_manager_inflight >= max_inflight) {
      ldout(cct, 1) << "ERROR: send failed. http endpoint manager busy. in-flight requests: " <<
        s_http_manager_inflight << " >= " << max_inflight << dendl;
      return -EBUSY;
    }
    // 响应缓冲区先于请求创建，寿命覆盖请求析构。
    bufferlist read_bl;
    // 将订阅端的证书校验策略应用于本次连接。
    RGWPostHTTPData request(cct, "POST", endpoint, &read_bl, verify_ssl);
    // 连接超时以秒计，单独限制建立连接的时间。
    request.set_req_connect_timeout(cct->_conf->rgw_http_notif_connection_timeout);
    // 总超时同样以秒计，包含连接时间，零表示不设总时限。
    request.set_req_timeout(cct->_conf->rgw_http_notif_message_timeout);
    // 先生成正文，后面按实际字节数声明发送长度。
    const auto post_data = json_format_pubsub_event(event);
    // 二进制绑定模式把事件上下文放在请求头。
    if (cloudevents) {
      // following: https://github.com/cloudevents/spec/blob/v1.0.1/http-protocol-binding.md
      // using "Binary Content Mode"
      // 以事件名和发生时刻填充类型与时间。
      request.append_header("ce-specversion", "1.0");
      request.append_header("ce-type", "com.amazonaws." + event.eventName);
      request.append_header("ce-time", to_iso_8601(event.eventTime)); 
      // default output of iso8601 is also RFC3339 compatible
      // 组合两个请求标识，再用区域和桶限定来源。
      request.append_header("ce-id", event.x_amz_request_id + "." + event.x_amz_id_2);
      request.append_header("ce-source", event.eventSource + "." + event.awsRegion + "." + event.bucket_name);
      // 用对象键标识该来源下的事件主体。
      request.append_header("ce-subject", event.object_key);
    }
    // 将正文及其字节数交给请求并声明 JSON 类型。
    request.set_post_data(post_data);
    request.set_send_length(post_data.length());
    request.append_header("Content-Type", "application/json");
    // 提交前先登记在途，提交失败也会走下方扣减。
    ++s_http_manager_inflight;
    if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_pending);
    // 管理器接收栈上请求的地址，接收成功后仍须等待完成。
    auto rc = s_http_manager->add_request(&request);
    // 若提交失败则没有待等的请求，保留原错误。
    if (rc == 0) {
      // 有协程时可让出执行权，恢复后取得完成结果。
      rc = request.wait(dpp, y);
    }
    // 两条路径都归还在途名额并更新待发送计数。
    --s_http_manager_inflight;
    if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
    // TODO: use read_bl to process return code and handle according to ack level
    // 直接返回提交或等待结果，未按确认级别重新解释响应。
    return rc;
  }

  std::string to_str() const override {
    std::string str("HTTP/S Endpoint");
    str += "\nURI: " + endpoint;
    str += (verify_ssl ? "\nverify SSL" : "\ndon't verify SSL");
    return str;
  }
};

// 可选的 AMQP 端点要求交换机名，以主题为路由键，代理确认和可路由模式共用确认回调。
// 未指定确认级别时等待代理确认，选择无确认时只检查发布返回值。
// 带协程时延后提交并挂起，确认回调或提交失败分支负责完成栈上的等待者。
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
class RGWPubSubAMQPEndpoint : public RGWPubSubEndpoint {
private:
  enum class ack_level_t {
    None,
    Broker,
    Routable
  };
  const std::string endpoint;
  const std::string topic;
  const std::string exchange;
  ack_level_t ack_level;
  amqp::connection_id_t conn_id;

  bool get_verify_ssl(const RGWHTTPArgs& args) {
    bool exists;
    auto str_verify_ssl = args.get("verify-ssl", &exists);
    if (!exists) {
      // verify server certificate by default
      return true;
    }
    boost::algorithm::to_lower(str_verify_ssl);
    if (str_verify_ssl == "true") {
      return true;
    }
    if (str_verify_ssl == "false") {
      return false;
    }
    throw configuration_error("'verify-ssl' must be true/false, not: " + str_verify_ssl);
  }

  std::string get_exchange(const RGWHTTPArgs& args) {
    bool exists;
    const auto exchange = args.get("amqp-exchange", &exists);
    if (!exists) {
      throw configuration_error("AMQP: missing amqp-exchange");
    }
    return exchange;
  }

  ack_level_t get_ack_level(const RGWHTTPArgs& args) {
    bool exists;
    const auto& str_ack_level = args.get("amqp-ack-level", &exists);
    if (!exists || str_ack_level == "broker") {
      // "broker" is default
      return ack_level_t::Broker;
    }
    if (str_ack_level == "none") {
      return ack_level_t::None;
    }
    if (str_ack_level == "routable") {
      return ack_level_t::Routable;
    }
    throw configuration_error("AMQP: invalid amqp-ack-level: " + str_ack_level);
  }
  
public:
  RGWPubSubAMQPEndpoint(const std::string& _endpoint,
      const std::string& _topic,
      const RGWHTTPArgs& args) : 
        endpoint(_endpoint), 
        topic(_topic),
        exchange(get_exchange(args)),
        ack_level(get_ack_level(args)) {
    if (!amqp::connect(conn_id, endpoint, exchange, (ack_level == ack_level_t::Broker), get_verify_ssl(args), args.get_optional("ca-location"))) {
      throw configuration_error("AMQP: failed to create connection for topic: " + topic);
    }
  }

  int send(const DoutPrefixProvider* dpp, const rgw_pubsub_s3_event& event, optional_yield y) override {
    if (ack_level == ack_level_t::None) {
      if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_pending);
      const auto rc = amqp::publish(conn_id, topic, json_format_pubsub_event(event));
      if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
      if (rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
      return rc;
    } else {
      // TODO: currently broker and routable are the same - this will require different flags but the same mechanism
      if (y) {
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_pending);
        auto& yield = y.get_yield_context();
        ceph::async::yield_waiter<int> w;
        boost::asio::defer(yield.get_executor(),[&w, &event, this]() {
          const auto rc = amqp::publish_with_confirm(
              conn_id, topic, json_format_pubsub_event(event),
              [&w](int r) {w.complete(boost::system::error_code{}, r);});
          if (rc < 0) {
            // failed to publish, does not wait for reply
            w.complete(boost::system::error_code{}, rc);
          }
        });
        const auto rc = w.async_wait(yield);
        if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
        if (rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return rc;
      }
      ceph::async::waiter<int> w;
      const auto rc = amqp::publish_with_confirm(
            conn_id, topic, json_format_pubsub_event(event),
            [&w](int r) {w(r);});
      if (rc < 0) {
        // failed to publish, does not wait for reply
        if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return rc;
      }
      const auto wait_rc = w.wait();
      if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
      if (wait_rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
      return wait_rc;
    }
  }

  std::string to_str() const override {
    std::string str("AMQP(0.9.1) Endpoint");
    str += "\nURI: " + endpoint;
    str += "\nTopic: " + topic;
    str += "\nExchange: " + exchange;
    return str;
  }
};

static const std::string AMQP_0_9_1("0-9-1");
static const std::string AMQP_1_0("1-0");
static const std::string AMQP_SCHEMA("amqp");
#endif	// ifdef WITH_RADOSGW_AMQP_ENDPOINT

// 可选的 Kafka 端点按主题发布，默认等待代理确认，关闭确认后只返回发布结果。
// 两种消息协议都把确认结果交给等待者，提交失败时不会继续等代理回复。
// 无协程时先检查发布是否成功，再阻塞到确认回调交回结果。
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
class RGWPubSubKafkaEndpoint : public RGWPubSubEndpoint {
private:
  enum class ack_level_t {
    None,
    Broker,
  };
  const std::string topic;
  const ack_level_t ack_level;
  kafka::connection_id_t conn_id;

  ack_level_t get_ack_level(const RGWHTTPArgs& args) {
    bool exists;
    const auto& str_ack_level = args.get("kafka-ack-level", &exists);
    if (!exists || str_ack_level == "broker") {
      // "broker" is default
      return ack_level_t::Broker;
    }
    if (str_ack_level == "none") {
      return ack_level_t::None;
    }
    throw configuration_error("Kafka: invalid kafka-ack-level: " + str_ack_level);
  }

public:
  RGWPubSubKafkaEndpoint(const std::string& _endpoint,
      const std::string& _topic,
      const RGWHTTPArgs& args) : 
        topic(_topic),
        ack_level(get_ack_level(args)) {
   if (!kafka::connect(
           conn_id, _endpoint, get_bool(args, "use-ssl", false),
           get_bool(args, "verify-ssl", true),
           args.get_optional("ca-location"),
           args.get_optional("ca-cert"),
           args.get_optional("mechanism"),
           args.get_optional("user-name"),
           args.get_optional("password"),
           args.get_optional("kafka-brokers"),
           args.get_optional("ssl-certificate-location"),
           args.get_optional("ssl-key-location"),
           args.get_optional("ssl-key-password"),
           args.get_optional("sasl-kerberos-service-name"),
           args.get_optional("sasl-kerberos-principal"),
           args.get_optional("sasl-kerberos-keytab"))) {
     throw configuration_error("Kafka: failed to create connection for topic: " +
                               topic);
   }
 }

  int send(const DoutPrefixProvider* dpp, const rgw_pubsub_s3_event& event,
           optional_yield y) override {
    if (ack_level == ack_level_t::None) {
      if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_pending);
      const auto rc = kafka::publish(conn_id, topic, json_format_pubsub_event(event));
      if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
      if (rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
      return rc;
    } else {
      if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_pending);
      if (y) {
        auto& yield = y.get_yield_context();
        ceph::async::yield_waiter<int> w;
        boost::asio::defer(yield.get_executor(),[&w, &event, this]() {
          const auto rc = kafka::publish_with_confirm(
              conn_id, topic, json_format_pubsub_event(event),
              [&w](int r) {w.complete(boost::system::error_code{}, r);});
          if (rc < 0) {
            // failed to publish, does not wait for reply
            w.complete(boost::system::error_code{}, rc);
          }
        });
        const auto rc = w.async_wait(yield);
        if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
        if (rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return rc;
      }
      ceph::async::waiter<int> w;
      const auto rc = kafka::publish_with_confirm(
            conn_id, topic, json_format_pubsub_event(event),
            [&w](int r) {w(r);});
      if (rc < 0) {
        // failed to publish, does not wait for reply
        if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return rc;
      }
      const auto wait_rc = w.wait();
      if (perfcounter) perfcounter->dec(l_rgw_pubsub_push_pending);
      if (wait_rc < 0 && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
      return wait_rc;
    }
  }

  std::string to_str() const override {
    std::string str("Kafka Endpoint");
    str += "\nBroker: " + to_string(conn_id);
    str += "\nTopic: " + topic;
    return str;
  }
};

static const std::string KAFKA_SCHEMA("kafka");
#endif	// ifdef WITH_RADOSGW_KAFKA_ENDPOINT

// HTTP 与 HTTPS 共用推送实现，由原地址决定传输方式。
static const std::string WEBHOOK_SCHEMA("webhook");
// 未识别和未编入的协议共用未知标记。
static const std::string UNKNOWN_SCHEMA("unknown");
// 空地址另作标记，工厂同样不会为它创建端点。
static const std::string NO_SCHEMA("");

// 按首个冒号前的协议名返回具有静态寿命的分类字符串。
const std::string& get_schema(const std::string& endpoint) {
  // 空地址无需继续解析。
  if (endpoint.empty()) {
    return NO_SCHEMA; 
  }
  // 只找协议分隔符，不拆分后面的主机和端口。
  const auto pos = endpoint.find(':');
  // 非空地址缺少分隔符时归入未知协议。
  if (pos == std::string::npos) {
    return UNKNOWN_SCHEMA;
  }
  const auto& schema = endpoint.substr(0,pos);
  // 协议名按原文匹配，可选协议只在编入后才参与分类。
  if (schema == "http" || schema == "https") {
    return WEBHOOK_SCHEMA;
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
  } else if (schema == "amqp" || schema == "amqps") {
    return AMQP_SCHEMA;
#endif
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
  } else if (schema == "kafka") {
    return KAFKA_SCHEMA;
#endif
  }
  return UNKNOWN_SCHEMA;
}

// 工厂把新端点交给调用者独占，消息协议还使用主题作为投递目标。
RGWPubSubEndpoint::Ptr RGWPubSubEndpoint::create(const std::string& endpoint, 
    const std::string& topic, 
    const RGWHTTPArgs& args,
    CephContext* cct) {
  // 先确定协议，避免把未知地址提交给 HTTP 客户端。
  const auto& schema = get_schema(endpoint);
  // 两种网页协议均需传入原地址和网关上下文。
  if (schema == WEBHOOK_SCHEMA) {
    return std::make_unique<RGWPubSubHTTPEndpoint>(endpoint, args, cct);
// 可选分支中 AMQP 默认采用 0-9-1 版，显式指定 1-0 或未知版本会抛出异常。
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
  } else if (schema == AMQP_SCHEMA) {
    bool exists;
    std::string version = args.get("amqp-version", &exists);
    if (!exists) {
      version = AMQP_0_9_1;
    }
    if (version == AMQP_0_9_1) {
      return std::make_unique<RGWPubSubAMQPEndpoint>(endpoint, topic, args);
    } else if (version == AMQP_1_0) {
      throw configuration_error("AMQP: v1.0 not supported");
      return nullptr;
    } else {
      throw configuration_error("AMQP: unknown version: " + version);
      return nullptr;
    }
#endif
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
  } else if (schema == KAFKA_SCHEMA) {
      return std::make_unique<RGWPubSubKafkaEndpoint>(endpoint, topic, args);
#endif
  }

  // 空地址和未识别协议最终都通过配置异常通知调用方。
  throw configuration_error("unknown schema for topic: " + topic);
  return nullptr;
}

// 串行启动共享管理器，重复初始化也会报告失败。
bool init_http_manager(CephContext* cct) {
  // 独占锁阻止发送方在启动过程中取得管理器。
  std::unique_lock lock(s_http_manager_mutex);
  // 保留已有实例，避免替换正在使用的管理器。
  if (s_http_manager) return false;
  s_http_manager = std::make_unique<RGWHTTPManager>(cct);
  // 启动失败返回假，此处没有清空刚保存的指针。
  return (s_http_manager->start() == 0);
}

// 等持有共享锁的发送调用退出后再停止管理器。
void shutdown_http_manager() {
  // 独占期间新发送无法进入，先前请求已结束等待。
  std::unique_lock lock(s_http_manager_mutex);
  // 未创建或已关闭时无需重复停止。
  if (s_http_manager) {
    // 先停止再释放实例，使后来的发送能识别关闭状态。
    s_http_manager->stop();
    s_http_manager.reset();
  }
}

// 按编译选项依次启动消息端点，任一步失败即返回且不在此回滚前序启动。
bool RGWPubSubEndpoint::init_all(CephContext* cct) {
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
  if (!amqp::init(cct)) {
    ldout(cct, 1) << "ERROR: failed to init amqp endpoint manager" << dendl;
    return false;
  }
#endif
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
  if (!kafka::init(cct)) {
    ldout(cct, 1) << "ERROR: failed to init kafka endpoint manager" << dendl;
    return false;
  }
#endif
  // 最后启动 HTTP 管理器，失败也会使整体初始化失败。
  if (!init_http_manager(cct)) {
    ldout(cct, 1) << "ERROR: failed to init http endpoint manager" << dendl;
    return false;
  }
  return true;
}

// 先关闭已编入的消息协议管理器，再释放 HTTP 请求管理器。
void RGWPubSubEndpoint::shutdown_all() {
#ifdef WITH_RADOSGW_AMQP_ENDPOINT
  amqp::shutdown();
#endif
#ifdef WITH_RADOSGW_KAFKA_ENDPOINT
  kafka::shutdown();
#endif
  shutdown_http_manager();
}
