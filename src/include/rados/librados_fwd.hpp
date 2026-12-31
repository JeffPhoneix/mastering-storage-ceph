#ifndef __LIBRADOS_FWD_HPP
#define __LIBRADOS_FWD_HPP

// 异步写可借用调用方的跟踪信息初始化请求跟踪记录。
struct blkin_trace_info;

namespace opentelemetry {
inline namespace v1 {
namespace trace {

// 由 OpenTelemetry 定义跨调用传递的跟踪上下文。
class SpanContext;

} // namespace trace
} // inline namespace v1
} // namespace opentelemetry

// 接口别名固定引用 v1 的上下文类型。
using jspan_context = opentelemetry::v1::trace::SpanContext;

namespace libradosstriper {

// 条带层把逻辑文件区间映射到多个 RADOS 对象。
class RadosStriper;

} // namespace libradosstriper

namespace librados {
// 内联命名空间保留版本化符号，调用方仍可直接使用 librados 下的类型。
inline namespace v14_2_0 {

// 异步写提交返回零只表示请求已交给 Objecter，最终状态从完成对象读取。
// 等待用户回调结束还要检查回调指针是否已清空。
class AioCompletion;
// 按存储池保存命名空间和快照选择，异步写还按此上下文跟踪在途序号。
class IoCtx;
// 封装迭代器当前项的对象名、定位键和命名空间。
class ListObject;
// 推进对象枚举并在当前批次耗尽时继续取数。
class NObjectIterator;
// 记录枚举边界，供分段遍历或从上次位置继续。
class ObjectCursor;
// 批量列举以值的形式交付每个对象的三项标识。
class ObjectItem;
// 聚合同一对象上的子操作，提交时一起交给对象存储客户端。
class ObjectOperation;
// 接收单个类方法的返回码和输出缓冲区，整笔请求另有完成状态。
class ObjectOperationCompletion;
// 组织读取、查询属性等子操作及其结果接收位置。
class ObjectReadOperation;
// 组织修改对象的子操作，提交时使用写快照上下文。
class ObjectWriteOperation;
// 指定巡检结果查询所针对的归置组。
class PlacementGroup;
// 交付异步建池或删池的结果。
class PoolAsyncCompletion;
// 管理集群连接并为指定存储池创建操作上下文。
class Rados;
// 旧版监听接口只把操作码、版本和消息体交给通知回调。
class WatchCtx;
// 分别接收带通知编号的消息和监听出错事件。
class WatchCtx2;

} // inline namespace v14_2_0
} // namespace librados

#endif // __LIBRADOS_FWD_HPP
