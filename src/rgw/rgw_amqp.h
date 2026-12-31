// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <functional>
#include <boost/optional.hpp>

#include "include/common_fwd.h"

struct amqp_connection_info;

namespace rgw::amqp {

// the reply callback is expected to get an integer parameter
// indicating the result, and not to return anything
// 入队成功后的发送或确认结果通过整数回调交给通知等待方。
typedef std::function<void(int)> reply_callback_t;

// initialize the amqp manager
// 创建进程共享的发布管理器，已有实例时返回假。
bool init(CephContext* cct);

// shutdown the amqp manager
// 等待后台线程退出并释放连接，残留在发送队列中的消息会被删除。
void shutdown();

// key class for the connection list
// 发布队列只保存连接标识，后台出队时再查找对应连接。
struct connection_id_t {
  // 主机名参与连接复用比较。
  std::string host;
  // 实际端口由地址解析器填入，默认构造时为零。
  int port = 0;
  // 虚拟主机区分同一服务端内的不同命名空间。
  std::string vhost;
  // 交换器属于连接键，消息主题另作路由键。
  std::string exchange;
  // 保存地址的加密标志，但相等判断和哈希都未包含它。
  bool ssl = false;
  // 调用方先创建空标识，再由连接入口写回结果。
  connection_id_t() = default;
  // 复制地址解析结果，避免引用调用结束后销毁的地址缓存。
  connection_id_t(const amqp_connection_info& info, const std::string& _exchange);
};

// 生成含协议、端点和交换器的文本，不带登录凭据。
std::string to_string(const connection_id_t& id);

// connect to an amqp endpoint
// 成功表示已取得连接表中的标识，首次握手失败也可交给后台重连。
bool connect(connection_id_t& conn_id, const std::string& url, const std::string& exchange, bool mandatory_delivery, bool verify_ssl,
        boost::optional<const std::string&> ca_location);

// publish a message over a connection that was already created
// 无确认发布只返回本地入队结果，调用者收不到后续发送错误。
int publish(const connection_id_t& conn_id,
    const std::string& topic,
    const std::string& message);

// publish a message over a connection that was already created
// and pass a callback that will be invoked (async) when broker confirms
// receiving the message
// 非空回调选择确认通道，入队失败时调用方应直接处理返回码而不等待回调。
int publish_with_confirm(const connection_id_t& conn_id, 
    const std::string& topic,
    const std::string& message,
    reply_callback_t cb);

// convert the integer status returned from the "publish" function to a string
std::string status_to_string(int s);

// number of connections
size_t get_connection_count();
  
// return the number of messages that were sent
// to broker, but were not yet acked/nacked/timedout
size_t get_inflight();

// running counter of successfully queued messages
size_t get_queued();

// running counter of dequeued messages
size_t get_dequeued();

// number of maximum allowed connections
size_t get_max_connections();

// number of maximum allowed inflight messages
size_t get_max_inflight();

// maximum number of messages in the queue
size_t get_max_queue();

}

