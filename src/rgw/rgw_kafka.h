// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <functional>
#include <boost/optional.hpp>

#include "include/common_fwd.h"

namespace rgw::kafka {

// the reply callback is expected to get an integer parameter
// indicating the result, and not to return anything
// 确认模式下用零或负 errno 唤醒通知端点的等待者。
typedef std::function<void(int)> reply_callback_t;

// initialize the kafka manager
// 通知子系统启动时创建共享管理器，已有实例时返回假。
bool init(CephContext* cct);

// shutdown the kafka manager
// 停止轮询并销毁连接，退出前还在本地队列的消息会被丢弃。
void shutdown();

// key class for the connection list
// 主题不参与连接标识，同一组地址和安全参数可以服务多个主题。
struct connection_id_t {
  // 端点地址在前，附加引导地址按原顺序拼接。
  std::string broker;
  // 主题属性可覆盖地址中的用户名。
  std::string user;
  // 口令变化会阻止复用旧生产者。
  std::string password;
  // 文件系统中的信任根位置。
  std::string ca_location;
  // 直接提供的 PEM 内容优先于路径。
  std::string ca_cert;
  // SASL 机制决定是否改走 Kerberos。
  std::string mechanism;
  // 客户端证书文件与私钥文件须成对指定。
  std::string ssl_certificate;
  // 客户端本地私钥路径。
  std::string ssl_key;
  // 解锁客户端私钥的口令。
  std::string ssl_key_password;
  // 服务名称可从网关配置补齐。
  std::string kerberos_service_name;
  // 发起 Kerberos 认证的主体。
  std::string kerberos_principal;
  // 未提供密钥表时走票据缓存路径。
  std::string kerberos_keytab;
  // 默认不开启传输加密。
  bool ssl = false;
  // 启用 TLS 时默认验证对端证书。
  bool verify_ssl = true;
  // 通知端点先持有空标识，连接成功后再填入。
  connection_id_t() = default;
  // 复制调用方借出的可选字符串，供后续异步查表。
  connection_id_t(const std::string& _broker,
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
                  const boost::optional<const std::string&>& _kerberos_keytab);
};

// 连接摘要省略口令，不能用作复用键。
std::string to_string(const connection_id_t& id);

// connect to a kafka endpoint
// 成功表示已取得本地连接标识，远端认证结果仍可能在发送时才体现。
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
             boost::optional<const std::string&> kerberos_keytab);

// publish a message over a connection that was already created
// 返回零仅表示进入管理器队列，后续投递错误没有回调接收。
int publish(const connection_id_t& conn_id,
            const std::string& topic,
            const std::string& message);

// publish a message over a connection that was already created
// and pass a callback that will be invoked (async) when broker confirms
// receiving the message
// 入队失败直接返回负值，调用方此时不应等待回调。
int publish_with_confirm(const connection_id_t& conn_id,
                         const std::string& topic,
                         const std::string& message,
                         reply_callback_t cb);

// convert the integer status returned from the "publish" function to a string
// 按内部状态或库错误码解释数值，未对负 errno 做逆转换。
std::string status_to_string(int s);

// number of connections
// 返回当前管理器记录的连接数，未初始化时为零。
size_t get_connection_count();

// return the number of messages that were sent
// to broker, but were not yet acked/nacked/timedout
// 汇总已登记的回调数，不含无需确认的消息。
size_t get_inflight();

// running counter of successfully queued messages
// 统计本实例历次成功入队的消息数。
size_t get_queued();

// running counter of dequeued messages
// 出队计数也包括发送前就失败的消息。
size_t get_dequeued();

// number of maximum allowed connections
// 连接上限按不同连接标识计数。
size_t get_max_connections();

// number of maximum allowed inflight messages
// 每个连接分别限制待确认回调数。
size_t get_max_inflight();

// maximum number of messages in the queue
// 所有连接共用一个按消息条数限长的队列。
size_t get_max_queue();

}

