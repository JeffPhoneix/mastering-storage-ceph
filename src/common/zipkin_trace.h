// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef COMMON_ZIPKIN_TRACE_H
#define COMMON_ZIPKIN_TRACE_H

#include "acconfig.h"
#include "include/encoding.h"

#ifdef WITH_BLKIN

// 启用 BLKIN 时由外部库提供端点、跨度和标识结构，消息编解码仍使用下方公共实现。
#include <ztracer.hpp>

#else // !WITH_BLKIN

// add stubs for noop Trace and Endpoint

// match the "real" struct
// 未链接 BLKIN 也要保留三个标识，以便消费对端消息中的固定字段。
struct blkin_trace_info {
    // 同一条追踪共享的标识，Message 解码时用零判断发送方没有传入追踪。
    int64_t trace_id;
    // 标识发送方的当前跨度，接收端可据此创建子跨度。
    int64_t span_id;
    // 记录发送方当前跨度的父标识，随前两个标识一起传输。
    int64_t parent_span_id;
};

namespace ZTracer
{
// 占位初始化返回成功，不启动任何追踪设施。
static inline int ztrace_init() { return 0; }

// 保留消息端点的配置接口，不持有名称、地址或端口。
class Endpoint {
 public:
  // 仅按服务名构造时不保留字符指针。
  Endpoint(const char *name) {}
  // 显式指定网络地址时同样不创建网络资源。
  Endpoint(const char *ip, int port, const char *name) {}

  // 地址变更无需复制到占位端点。
  void copy_ip(const std::string &newip) {}
  // 名称更新不延长输入字符串的生命周期。
  void copy_name(const std::string &newname) {}
  // 复制地址的调用不会读取来源端点。
  void copy_address_from(const Endpoint *endpoint) {}
  // 共享地址的调用也不会持有来源端点。
  void share_address_from(const Endpoint *endpoint) {}
  // 端口更新不会触发绑定或连接。
  void set_port(int p) {}
};

// 允许消息和请求对象照常嵌入追踪成员，禁用时不产生记录。
class Trace {
 public:
  // 默认构造的消息没有可传播的跨度。
  Trace() {}
  // 以本地父对象构造时不建立引用关系。
  Trace(const char *name, const Endpoint *ep, const Trace *parent = NULL) {}
  // 从消息标识构造时忽略是否派生子跨度的选择。
  Trace(const char *name, const Endpoint *ep,
        const blkin_trace_info *i, bool child=false) {}

  // 显式查询与条件判断都报告没有有效追踪。
  bool valid() const { return false; }
  operator bool() const { return false; }

  // 本地初始化返回零只表示调用完成，不能据此认定已有跨度。
  int init(const char *name, const Endpoint *ep, const Trace *parent = NULL) {
    return 0;
  }
  // 接收远端标识也返回零，但不保存标识或创建子跨度。
  int init(const char *name, const Endpoint *ep,
           const blkin_trace_info *i, bool child=false) {
    return 0;
  }

  // 后续改名不会在占位对象中分配字符串。
  void copy_name(const std::string &newname) {}

  // 返回空指针让 Message::encode_trace 用三个零值填满消息中的标识字段。
  const blkin_trace_info* get_info() const { return NULL; }
  // 即使调用方提供标识，占位实现也不会把它转发给下一跳。
  void set_info(const blkin_trace_info *i) {}

  // 默认端点的文本和整数属性均不写入追踪记录。
  void keyval(const char *key, const char *val) const {}
  void keyval(const char *key, int64_t val) const {}
  // 指定端点的两种属性调用也不保存值或端点引用。
  void keyval(const char *key, const char *val, const Endpoint *ep) const {}
  void keyval(const char *key, int64_t val, const Endpoint *ep) const {}

  // 忽略当前端点的事件，无需缓存事件名。
  void event(const char *event) const {}
  // 指定来源端点时同样不会提交事件。
  void event(const char *event, const Endpoint *ep) const {}
};
} // namespace ZTrace

#endif // !WITH_BLKIN

// 按协议顺序逐个编码三个有符号六十四位标识，共占二十四字节，不写结构体填充。
static inline void encode(const blkin_trace_info& b, ceph::buffer::list& bl)
{
  using ceph::encode;
  // 先写整条追踪的标识，没有追踪时也保留该字段。
  encode(b.trace_id, bl);
  // 再写发送端跨度，接收方续接时可定位当前处理阶段。
  encode(b.span_id, bl);
  // 最后写父跨度标识，v9 的 MOSDOp 紧接着写入独立的 OpenTelemetry 上下文。
  encode(b.parent_span_id, bl);
}

// 两种构建都按固定顺序读完三个标识，保持下一字段的迭代器位置一致。
static inline void decode(blkin_trace_info& b, ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  // 先取追踪标识，值为零也不能提前结束解码。
  decode(b.trace_id, p);
  // 继续读取当前跨度及其父标识，输入不足时由底层解码向上传播异常。
  decode(b.span_id, p);
  decode(b.parent_span_id, p);
}



#endif // COMMON_ZIPKIN_TRACE_H
