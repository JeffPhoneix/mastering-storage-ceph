// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>

#include <seastar/core/lowres_clock.hh>
#include <seastar/core/shared_mutex.hh>

#include "crimson/common/operation.h"
#include "crimson/osd/osd_operation.h"

namespace crimson::os::seastore {

// 同一写流水线上的事务按阶段交接执行权，阶段准入与设备写完成分别等待。
struct WritePipeline {
  // 普通提交先独占核算预计用量，直接提交可跳过该阶段。
  struct ReserveProjectedUsage : OrderedExclusivePhaseT<ReserveProjectedUsage> {
    constexpr static auto type_name = "WritePipeline::reserve_projected_usage";
  } reserve_projected_usage;
  // 日志外写入和逻辑映射更新在无序阶段进行。
  struct OolWritesAndLBAUpdates : UnorderedStageT<OolWritesAndLBAUpdates> {
    constexpr static auto type_name = "UnorderedStage::ool_writes_and_update_lba_stage";
  } ool_writes_and_lba_updates;
  // 独占准备阶段串行整理缓存变化并生成日志记录。
  struct Prepare : OrderedExclusivePhaseT<Prepare> {
    constexpr static auto type_name = "WritePipeline::prepare_phase";
  } prepare;
  // 进入时排队取锁但可并发等待设备结果，转入收尾前才等待锁到手。
  struct DeviceSubmission : OrderedConcurrentPhaseT<DeviceSubmission> {
    constexpr static auto type_name = "WritePipeline::device_submission_phase";
  } device_submission;
  // 按序独占更新已提交位置并执行日志完成回调。
  struct Finalize : OrderedExclusivePhaseT<Finalize> {
    constexpr static auto type_name = "WritePipeline::finalize_phase";
  } finalize;

  // 为各阶段保留对应的阻塞事件类型，供操作进入阶段时选取。
  using  BlockingEvents = std::tuple<
    ReserveProjectedUsage::BlockingEvent,
    OolWritesAndLBAUpdates::BlockingEvent,
    Prepare::BlockingEvent,
    DeviceSubmission::BlockingEvent,
    Finalize::BlockingEvent
  >;
};

/**
 * PlaceholderOperation
 *
 * Once seastore is more complete, I expect to update the externally
 * facing interfaces to permit passing the osd level operation through.
 * Until then (and for tests likely permanently) we'll use this unregistered
 * placeholder for the pipeline phases necessary for journal correctness.
 */
// 没有外部操作对象时仍用占位操作承载真实的流水线状态。
class PlaceholderOperation : public crimson::osd::PhasedOperationT<PlaceholderOperation> {
public:
  // 占位类型只满足操作接口，不注册为实际请求类型。
  constexpr static auto type = 0U;
  constexpr static auto type_name =
    "crimson::os::seastore::PlaceholderOperation";

  // 每次创建独立操作，避免不同事务共享退出屏障。
  static PlaceholderOperation::IRef create() {
    return IRef{new PlaceholderOperation()};
  }

  // 持有当前阶段的退出屏障，跨异步等待维持顺序。
  PipelineHandle handle;
  // 进入阶段时从本操作的事件元组取出相应记录。
  WritePipeline::BlockingEvents tracking_events;

  // 返回原句柄，保证连续切换操作同一个屏障。
  PipelineHandle& get_handle() {
    return handle;
  }
private:
  void dump_detail(ceph::Formatter *f) const final {}
  void print(std::ostream &) const final {}
};

// 通过统一接口让事务无需知道持有流水线句柄的具体操作类型。
struct OperationProxy {
  // 代理持有操作引用，防止异步切换期间句柄被销毁。
  OperationRef op;
  // 接收调用方交来的操作引用并保存到代理。
  OperationProxy(OperationRef op) : op(std::move(op)) {}

  // 等待预计用量核算阶段准入。
  virtual seastar::future<> enter(WritePipeline::ReserveProjectedUsage&) = 0;
  // 进入日志外写入阶段后即可交还上一阶段的执行权。
  virtual seastar::future<> enter(WritePipeline::OolWritesAndLBAUpdates&) = 0;
  // 等待独占生成日志记录的机会。
  virtual seastar::future<> enter(WritePipeline::Prepare&) = 0;
  // 进入并发阶段后仍须单独等待日志提交结果。
  virtual seastar::future<> enter(WritePipeline::DeviceSubmission&) = 0;
  // 等待前序操作通过屏障后才能独占收尾。
  virtual seastar::future<> enter(WritePipeline::Finalize&) = 0;

  // 放弃当前屏障，供失败或析构清理使用。
  virtual void exit() = 0;
  // 正常结束需等当前退出屏障满足后再释放。
  virtual seastar::future<> complete() = 0;

  // 允许通过代理基类销毁具体操作适配器。
  virtual ~OperationProxy() = default;
};

// 在编译期绑定具体操作的阶段入口和句柄。
template <typename OpT>
struct OperationProxyT : OperationProxy {
  // 构造时以具体操作引用约束后续向下转换。
  OperationProxyT(typename OpT::IRef op) : OperationProxy(op) {}

  // 恢复操作类型以便调用其阶段模板。
  OpT* that() {
    return static_cast<OpT*>(op.get());
  }
  // 只读访问保持原操作的常量限定。
  const OpT* that() const {
    return static_cast<const OpT*>(op.get());
  }

  // 由原操作跟踪预计用量阶段的排队等待。
  seastar::future<> enter(WritePipeline::ReserveProjectedUsage& s) final {
    return that()->enter_stage(s);
  }
  // 把无序阶段的准入结果交回提交协程。
  seastar::future<> enter(WritePipeline::OolWritesAndLBAUpdates& s) final {
    return that()->enter_stage(s);
  }
  // 由操作句柄接管准备阶段的独占屏障。
  seastar::future<> enter(WritePipeline::Prepare& s) final {
    return that()->enter_stage(s);
  }
  // 通过同一操作记录并发提交阶段的顺序。
  seastar::future<> enter(WritePipeline::DeviceSubmission& s) final {
    return that()->enter_stage(s);
  }
  // 收尾准入沿用提交阶段建立的顺序。
  seastar::future<> enter(WritePipeline::Finalize& s) final {
    return that()->enter_stage(s);
  }

  // 调用方不等屏障，并发阶段尚在排队的锁仍由屏障析构路径在获锁后释放。
  void exit() final {
    return that()->handle.exit();
  }
  // 将正常退出的等待结果交还事务提交方。
  seastar::future<> complete() final {
    return that()->handle.complete();
  }
};

// 事务携带可移动的排序句柄，日志层借用它继续切换阶段。
struct OrderingHandle {
  // we can easily optimize this dynalloc out as all concretes are
  // supposed to have exactly the same size.
  // 独占代理确保移动后只有新句柄控制该操作。
  std::unique_ptr<OperationProxy> op;

  // in the future we might add further constructors / template to type
  // erasure while extracting the location of tracking events.
  // 接管已适配具体请求类型的代理。
  OrderingHandle(std::unique_ptr<OperationProxy> op) : op(std::move(op)) {}
  // 转移代理时保留操作内部已经获得的阶段状态。
  OrderingHandle(OrderingHandle &&other)
    : op(std::move(other.op)) {}

  // 按阶段类型分派，返回的异步结果表示已获准进入。
  template <typename T>
  seastar::future<> enter(T &t) {
    return op->enter(t);
  }

  // 事务销毁时丢弃尚未完成的阶段，不触发日志完成回调。
  void exit() {
    op->exit();
  }

  // 提交成功后等待最后一道屏障，不再进入新阶段。
  seastar::future<> complete() {
    return op->complete();
  }
};

// 为缺少上层操作的事务构造可正常参与排序的句柄。
inline OrderingHandle get_dummy_ordering_handle() {
  // 让占位操作与真实操作复用相同的阶段转发路径。
  using PlaceholderOpProxy = OperationProxyT<PlaceholderOperation>;
  // 将新操作连同代理一起交给返回的句柄。
  return OrderingHandle{
    std::make_unique<PlaceholderOpProxy>(PlaceholderOperation::create())};
}

} // namespace crimson::os::seastore

namespace crimson {
  template <>
  struct EventBackendRegistry<os::seastore::PlaceholderOperation> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
} // namespace crimson

