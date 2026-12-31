// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/common/type_helpers.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_activation_blocker.h"

namespace crimson::osd {

// 在已知 PG 上执行内部生成的对象操作，例如监视超时后的解绑。
class InternalClientRequest : public PhasedOperationT<InternalClientRequest> {
public:
  // 调用者提供当前主分片，省去网络消息定位阶段。
  explicit InternalClientRequest(Ref<PG> pg);
  // 对象销毁时释放仍持有的排序上下文和 PG 引用。
  ~InternalClientRequest();

  // imposed by `ShardService::start_operation<T>(...)`.
  // 返回本次尝试的结束信号，中断和系统错误也可正常返回，调用者不能据此断定已写入。
  seastar::future<> start();

protected:
  // 派生类提供与实际操作一致的目标，供恢复和选取对象流水线使用。
  virtual const hobject_t& get_target_oid() const = 0;
  // 提供执行器需要的连接、请求身份和时间等消息外参数。
  virtual PG::do_osd_ops_params_t get_do_osd_ops_params() const = 0;
  // 在目标可恢复后生成供执行器使用的子操作组。
  virtual std::vector<OSDOp> create_osd_ops() = 0;

  // 允许派生类从同一 PG 取得构造参数所需的映射版本。
  const PG& get_pg() const {
    return *pg;
  }

private:
  friend OperationT<InternalClientRequest>;

  // 将本地生成的操作和收到的客户端消息分开登记。
  static constexpr OperationTypeCode type =
    OperationTypeCode::internal_client_request;

  void print(std::ostream &) const final;
  void dump_detail(Formatter *f) const final;

  // 暴露同一 PG 的请求流水线，本实现直接进入对象阶段。
  CommonPGPipeline& client_pp();

  // 在启动区间内完成恢复、加锁、提交和复制等待。
  InternalClientRequest::interruptible_future<> with_interruption();
  // 保留以对象上下文和操作组为参数的声明，本文件实现直接在协程中执行。
  InternalClientRequest::interruptible_future<> do_process(
    crimson::osd::ObjectContextRef obc,
    std::vector<OSDOp> &osd_ops);

  // 保活调用方选定的 PG，无需跨核重新定位。
  Ref<PG> pg;
  // 构造时记录映射版本，供启动后的中断检查使用。
  epoch_t start_epoch;
  // 从生成的子操作推导访问属性，决定对象锁模式。
  OpInfo op_info;
  // 延长对象排序上下文寿命，使中断清理仍可退出原阶段。
  std::optional<ObjectContextLoader::Orderer> obc_orderer;
  // 同一内部请求只维护一套阶段句柄。
  PipelineHandle handle;

public:
  // 阶段辅助函数通过此接口取得本次执行的句柄。
  PipelineHandle& get_handle() { return handle; }

  // 记录对象处理和等待复制阶段，没有网络回复阶段。
  std::tuple<
    StartEvent,
    CommonOBCPipeline::Process::BlockingEvent,
    CommonOBCPipeline::WaitRepop::BlockingEvent,
    CompletionEvent
  > tracking_events;
};

} // namespace crimson::osd

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::InternalClientRequest> : fmt::ostream_formatter {};
#endif
