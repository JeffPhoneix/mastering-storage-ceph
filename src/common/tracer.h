// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "acconfig.h"
#include "include/buffer.h"

#ifdef HAVE_JAEGER
#include "opentelemetry/trace/provider.h"

// 请求通过跨度记录一个处理阶段的属性和事件。
using jspan = opentelemetry::trace::Span;
// 共享句柄允许请求对象与处理阶段共同持有跨度。
using jspan_ptr = opentelemetry::nostd::shared_ptr<jspan>;
// 消息只传递可复制的上下文，不传递本地跨度对象。
using jspan_context = opentelemetry::trace::SpanContext;
// 事件字段沿用 SDK 支持的属性值类型。
using jspan_attribute = opentelemetry::common::AttributeValue;

namespace tracing {

// 追踪标识在消息中固定占十六字节，同一条追踪的各跨度共享它。
static constexpr int TraceIdkSize = 16;
// 跨度标识占八字节，用于指定下一跳的父跨度。
static constexpr int SpanIdkSize = 8;
// 两种标识都不带长度前缀，编译时核对 SDK 宽度与协议约定一致。
static_assert(TraceIdkSize == opentelemetry::trace::TraceId::kSize);
static_assert(SpanIdkSize == opentelemetry::trace::SpanId::kSize);

// 把服务级初始化、请求级追踪选择和父子跨度创建集中在同一接口。
class Tracer {
 private:
  // 显式关闭请求追踪时，仍可按操作名向该追踪器请求占位跨度。
  const static opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> noop_tracer;
  // 多个禁用或无父跨度的调用共用此句柄。
  const static jspan_ptr noop_span;
  // 借用服务上下文读取当前配置，使用期间由调用方维持其生命周期。
  CephContext* cct = nullptr;;
  // 首次初始化后持有服务追踪器，后续调用沿用该实例。
  opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> tracer;

 public:

  // 默认构造只准备空状态，服务启动时还需调用 init。
  Tracer() = default;

  // 在分派请求前安装服务追踪器，重复调用不会重新配置已有导出器。
  void init(CephContext* _cct, opentelemetry::nostd::string_view service_name);

  // 返回当前配置开关，不能据此判断某个跨度是否正在记录。
  bool is_enabled() const;
  // creates and returns a new span with `trace_name`
  // this span represents a trace, since it has no parent.
  // 按当前开关创建请求跨度，关闭时返回共享占位对象。
  jspan_ptr start_trace(opentelemetry::nostd::string_view trace_name);

  // creates and returns a new span with `trace_name`
  // if false is given to `trace_is_enabled` param, noop span will be returned
  // 调用方可单独指定本次请求是否追踪，传假时仍返回可调用的句柄。
  jspan_ptr start_trace(opentelemetry::nostd::string_view trace_name, bool trace_is_enabled);

  // creates and returns a new span with `span_name` which parent span is `parent_span'
  // 本地父跨度须存在且正在记录，同时要求当前配置允许追踪。
  jspan_ptr add_span(opentelemetry::nostd::string_view span_name, const jspan_ptr& parent_span);
  // creates and return a new span with `span_name`
  // the span is added to the trace which it's context is `parent_ctx`.
  // parent_ctx contains the required information of the trace.
  // 传入有效上下文即可请求创建子跨度，此路径不额外检查配置开关。
  jspan_ptr add_span(opentelemetry::nostd::string_view span_name, const jspan_context& parent_ctx);

};

// 追加版本化上下文，当前格式与特性位 f 无关。
void encode(const jspan_context& span_ctx, bufferlist& bl, uint64_t f = 0);
// 按结构长度推进迭代器，无效标记不会清除传入对象已有的状态。
void decode(jspan_context& span_ctx, bufferlist::const_iterator& bl);

} // namespace tracing


#else  // !HAVE_JAEGER

#include <string_view>

// 无 SDK 时用占位属性接收调用方原有的键值参数。
class Value {
 public:
  // 接受不同类型的值，构造完成后不保存属性内容。
  template <typename T> Value(T val) {}
};

// 保持事件字段列表的元素类型可用。
using jspan_attribute = Value;

namespace opentelemetry {
inline namespace v1 {
namespace trace {
// 提供与消息成员初始化方式兼容的空上下文。
class SpanContext {
public:
  // 默认构造不分配追踪标识。
  SpanContext() = default;
  // 接收采样和远端标志以兼容消息构造，两者均不保存。
  SpanContext(bool sampled_flag, bool is_remote) {}
  // 始终报告无效，接收方不会据此续接远端跨度。
  bool IsValid() const { return false;}
};
} // namespace trace
} // namespace v1
} // namespace opentelemetry

// 让消息编解码接口在两种构建下使用同一个类型名。
using jspan_context = opentelemetry::v1::trace::SpanContext;

// 占位跨度保留业务调用接口，所有记录操作均无副作用。
class jspan {
  // 内嵌一个始终无效的上下文，供向下游传递时取值。
  jspan_context _ctx;
public:
  // 允许调用方直接设置任意类型的属性，不保存键和值。
  template <typename T>
  void SetAttribute(std::string_view key, const T& value) const noexcept {}
  // 忽略只有名称的事件。
  void AddEvent(std::string_view) {}
  // 接受就地列出的事件字段，不持有列表中的引用。
  void AddEvent(std::string_view, std::initializer_list<std::pair<std::string_view, jspan_attribute>> fields) {}
  // 兼容由调用方提供字段容器的事件接口。
  template <typename T> void AddEvent(std::string_view name, const T& fields = {}) {}
  // 按值返回无效上下文，下游无需维持当前跨度的生命周期。
  jspan_context GetContext() const { return _ctx; }
  // 业务阶段改名不会产生追踪数据。
  void UpdateName(std::string_view) {}
  // 让依赖记录状态的分支跳过额外工作。
  bool IsRecording() { return false; }
};

// 用内嵌对象模拟指针接口，即使布尔判断为假也可直接访问成员。
class jspan_ptr {
  // 对象随句柄一起销毁，取出的地址不能比句柄存活更久。
  jspan span;
public:
  // 解引用得到内部对象，常量句柄仅提供只读引用。
  jspan& operator*() { return span; }
  const jspan& operator*() const { return span; }
  // 箭头访问直接指向内嵌对象，调用方无需先分配跨度。
  jspan* operator->() { return &span; }
  const jspan* operator->() const { return &span; }
  // 布尔值表示没有真实跨度，与 get 返回的地址是否为空无关。
  operator bool() const { return false; }
  // 借出内部地址，调用方不能单独释放它。
  jspan* get() { return &span; }
  const jspan* get() const { return &span; }
};

namespace tracing {

// 无 SDK 的服务沿用相同调用路径，不创建导出器。
struct Tracer {
  // 初始化不保留服务名或上下文指针。
  void init(CephContext* _cct, std::string_view service_name) {}
  // 运行时配置不能启用未编入的记录能力。
  bool is_enabled() const { return false; }
  // 无论请求是否指定启用，都返回可直接访问的占位句柄。
  jspan_ptr start_trace(std::string_view, bool enabled = true) { return {}; }
  // 从本地父句柄派生时不持有父对象。
  jspan_ptr add_span(std::string_view, const jspan_ptr&) { return {}; }
  // 从消息上下文派生时同样不建立追踪关系。
  jspan_ptr add_span(std::string_view span_name, const jspan_context& parent_ctx) { return {}; }
};

// 仍写入无效标记和结构头，使支持追踪的对端能读出该字段。
void encode(const jspan_context& span_ctx, bufferlist& bl, uint64_t f = 0);
// 消费整个结构的字节范围，让后续字段从正确位置继续解码。
void decode(jspan_context& span_ctx, bufferlist::const_iterator& bl);

} // namespace tracing

#endif // !HAVE_JAEGER
