// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "tracer.h"
#include "common/debug.h"
#include "include/encoding.h"

#ifdef HAVE_JAEGER
#include "opentelemetry/sdk/trace/batch_span_processor.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/exporters/otlp/otlp_grpc_exporter.h"

#define dout_subsys ceph_subsys_trace
#undef dout_prefix
#define dout_prefix (*_dout << "otel_tracing: ")

namespace tracing {

// 在安装服务的导出器之前，从当时的全局提供者取得禁用追踪时使用的对象。
const opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> Tracer::noop_tracer = opentelemetry::trace::Provider::GetTracerProvider()->GetTracer("no-op", OPENTELEMETRY_SDK_VERSION);
// 预先创建可共享的占位跨度，让未记录的请求也能直接调用跨度接口。
const jspan_ptr Tracer::noop_span = noop_tracer->StartSpan("noop");

using bufferlist = ceph::buffer::list;

// 为服务安装批量导出器，并保存后续创建请求跨度所需的追踪器。
void Tracer::init(CephContext* _cct, opentelemetry::nostd::string_view service_name) {
  // 启动阶段必须提供有效的配置上下文，后续查询开关会直接解引用它。
  ceph_assert(_cct);
  // 只借用上下文，每次初始化都会更新此指针。
  cct = _cct;
  // 已有追踪器时沿用原服务名和导出地址，此处没有锁来串行化并发初始化。
  if (!tracer) {
    ldout(cct, 3) << "tracer was not loaded, initializing tracing" << dendl;
    opentelemetry::exporter::otlp::OtlpGrpcExporterOptions exporter_options;
    // 首次初始化时读取 OTLP 的 gRPC 目标地址，后续修改配置不会在此重建连接。
    exporter_options.endpoint = cct->_conf.get_val<std::string>("jaeger_agent");
    // 批量大小和调度间隔沿用 SDK 的默认设置。
    const opentelemetry::sdk::trace::BatchSpanProcessorOptions processor_options;
    // 把服务名写入资源属性，使接收端能区分 OSD 和 RGW 产生的跨度。
    const auto resource = opentelemetry::sdk::resource::Resource::Create(std::move(opentelemetry::sdk::resource::ResourceAttributes{{"service.name", service_name}}));
    // 先由独占指针持有导出器，下一步交给批处理器管理。
    auto otlp_exporter = std::unique_ptr<opentelemetry::sdk::trace::SpanExporter>(new opentelemetry::exporter::otlp::OtlpGrpcExporter(exporter_options));
    // Create a processor that batches spans before exporting - improves performance by reducing network calls
    // 移交导出器所有权，跨度结束后由处理器批量发送，创建跨度时不等待远端确认。
    auto processor = std::unique_ptr<opentelemetry::sdk::trace::SpanProcessor>(new opentelemetry::sdk::trace::BatchSpanProcessor(std::move(otlp_exporter), processor_options));
    // Create the provider (associated with the resource which includes the passed in service name)
    // 提供者接管处理器，同时关联本服务的资源信息。
    const auto provider = opentelemetry::nostd::shared_ptr<opentelemetry::trace::TracerProvider>(new opentelemetry::sdk::trace::TracerProvider(std::move(processor), resource));
    // 替换进程全局提供者，其他随后查询全局提供者的组件也会看到它。
    opentelemetry::trace::Provider::SetTracerProvider(provider);
    // 实例持有取得的追踪器，后续创建跨度无需再次查找全局提供者。
    tracer = provider->GetTracer(service_name, OPENTELEMETRY_SDK_VERSION);
  }
}

// OSD 收到无有效父上下文的请求时，按当前配置决定是否发起追踪。
jspan_ptr Tracer::start_trace(opentelemetry::nostd::string_view trace_name) {
  // 即使配置关闭，也必须先初始化供查询的上下文。
  ceph_assert(cct);
  // 只在配置允许时使用服务追踪器。
  if (is_enabled()) {
    // 启用路径依赖初始化已成功取得追踪器。
    ceph_assert(tracer);
    ldout(cct, 20) << "start trace for " << trace_name << " " << dendl;
    // 不显式指定父上下文，将新跨度的共享句柄交给请求持有。
    return tracer->StartSpan(trace_name);
  }
  // 关闭时直接复用静态占位跨度。
  return noop_span;
}

// RGW 可把请求级决定传入此重载，沿用请求处理阶段已确定的开关。
jspan_ptr Tracer::start_trace(opentelemetry::nostd::string_view trace_name, bool trace_is_enabled) {
  // 显式传入开关也要求初始化，日志仍会使用配置上下文。
  ceph_assert(cct);
  ldout(cct, 20) << "start trace enabled " << trace_is_enabled << " " << dendl;
  // 以调用方传入的布尔值为准，此处不再读取全局开关。
  if (trace_is_enabled) {
    ceph_assert(tracer);
    ldout(cct, 20) << "start trace for " << trace_name << " " << dendl;
    // 按请求操作名创建跨度，供调用方继续附加事务标识等属性。
    return tracer->StartSpan(trace_name);
  }
  // 关闭时仍把本次名称传给占位追踪器，不直接返回静态跨度。
  return noop_tracer->StartSpan(trace_name);
}

// 在本地父跨度下记录后续处理阶段，例如 OSD 请求入队。
jspan_ptr Tracer::add_span(opentelemetry::nostd::string_view span_name, const jspan_ptr& parent_span) {
  // 先检查当前开关和父句柄，再询问父跨度是否仍在记录，避免对空句柄取上下文。
  if (is_enabled() && parent_span && parent_span->IsRecording()) {
    opentelemetry::trace::StartSpanOptions span_opts;
    // 只传递父跨度的上下文，父句柄的所有权仍在调用方。
    span_opts.parent = parent_span->GetContext();
    ldout(cct, 20) << "adding span " << span_name << " " << dendl;
    // 把带有父子关系的新跨度交回当前处理阶段。
    return tracer->StartSpan(span_name, span_opts);
  }
  // 任一条件不满足就返回占位跨度，不另起一条追踪。
  return noop_span;
}

// 接收端用消息携带的父上下文续接发送端的追踪。
jspan_ptr Tracer::add_span(opentelemetry::nostd::string_view span_name, const jspan_context& parent_ctx) {
  // 此重载只判断上下文是否有效，不重复检查本地开关或父跨度的记录状态。
  if (parent_ctx.IsValid()) {
    // 有效上下文要求服务启动时已初始化追踪器。
    ceph_assert(tracer);
    opentelemetry::trace::StartSpanOptions span_opts;
    // 把收到的标识和采样标志一起设为父上下文。
    span_opts.parent = parent_ctx;
    ldout(cct, 20) << "adding span " << span_name << " " << dendl;
    // 由 SDK 依据该父上下文创建本地子跨度。
    return tracer->StartSpan(span_name, span_opts);
  }
  // 上下文无效时本函数不主动创建根跨度，另起追踪由上层决定。
  return noop_span;
}

// 每次查询都从借用的 CephContext 读取当前开关。
bool Tracer::is_enabled() const {
  return cct->_conf->jaeger_tracing_enable;
}

// 把可跨进程传递的上下文追加到消息缓冲区，参数 f 不参与本版布局选择。
void encode(const jspan_context& span_ctx, bufferlist& bl, uint64_t f) {
  // 写入版本和最低兼容版本，预留长度供没有追踪支持的接收端跳读。
  ENCODE_START(1, 1, bl);
  using namespace opentelemetry;
  using namespace trace;
  auto is_valid = span_ctx.IsValid();
  // 有效位总是写入，无效时它就是本版的全部正文。
  encode(is_valid, bl);
  if (is_valid) {
    // 按原始字节追加十六字节追踪标识，临时视图无需终止符，也不写长度前缀。
    encode_nohead(std::string_view(reinterpret_cast<const char*>(span_ctx.trace_id().Id().data()), TraceIdkSize), bl);
    // 紧接着追加八字节跨度标识，使接收端能确定直接父跨度。
    encode_nohead(std::string_view(reinterpret_cast<const char*>(span_ctx.span_id().Id().data()), SpanIdkSize), bl);
    // 最后写入一个字节的追踪标志，保留发送端的采样信息。
    encode(span_ctx.trace_flags().flags(), bl);
  }
  // 回填实际正文长度，下一消息字段从该结构末尾开始。
  ENCODE_FINISH(bl);
}

// 从消息迭代器恢复远端上下文，供 OSD 在分派请求时选择父跨度。
void decode(jspan_context& span_ctx, bufferlist::const_iterator& bl) {
  using namespace opentelemetry;
  using namespace trace;
  // 先校验兼容版本和声明长度，异常向消息解码方传播。
  DECODE_START(1, bl);
  bool is_valid;
  decode(is_valid, bl);
  // 无效时不覆盖目标对象，普通新消息依赖成员初始状态表示没有父上下文。
  if (is_valid) {
    std::array<uint8_t, TraceIdkSize> trace_id;
    std::array<uint8_t, SpanIdkSize> span_id;
    uint8_t flags;
    // 按发送顺序读入定长数组和标志，三个字段读全后才赋给目标。
    decode(trace_id, bl);
    decode(span_id, bl);
    decode(flags, bl);
    // 用读出的值构造标识，末尾的 true 表示上下文来自远端。
    span_ctx = SpanContext(
      TraceId(nostd::span<uint8_t, TraceIdkSize>(trace_id)),
      SpanId(nostd::span<uint8_t, SpanIdkSize>(span_id)),
      TraceFlags(flags),
      true);
  }
  // 跳过声明范围内未识别的尾部，读取越过结构末尾则抛出异常。
  DECODE_FINISH(bl);
}

} // namespace tracing

#else  // !HAVE_JAEGER

namespace tracing {

// 未编入追踪支持时仍写出相同版本的结构，保持后续消息字段的位置可解析。
void encode(const jspan_context& span_ctx, bufferlist& bl, uint64_t f) {
  ENCODE_START(1, 1, bl);
  // jaeger is missing, set "is_valid" to false.
  // 始终声明没有可传递的父上下文，省去两个标识和标志字节。
  bool is_valid = false;
  encode(is_valid, bl);
  ENCODE_FINISH(bl);
}

// 无追踪支持的接收端也必须消费发送端写入的完整结构。
void decode(jspan_context& span_ctx, bufferlist::const_iterator& bl) {
  // 以 254 作为可接受的兼容版本上限，仍校验消息中声明的长度。
  DECODE_START(254, bl);
  // jaeger is missing, consume the buffer but do not decode it.
  // 按结构末尾推进迭代器，不读取标识，也不改写占位上下文。
  DECODE_FINISH(bl);
}

} // namespace tracing

#endif // !HAVE_JAEGER
