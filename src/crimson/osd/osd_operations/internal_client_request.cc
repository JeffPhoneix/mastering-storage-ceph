// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <seastar/core/future.hh>

#include "crimson/osd/osd_operations/internal_client_request.h"
#include "osd/object_state_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::InternalClientRequest> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

SET_SUBSYS(osd);

namespace crimson::osd {

// 在主分片捕获起始映射版本，随后按该版本检测区间变化。
InternalClientRequest::InternalClientRequest(Ref<PG> pg)
  : pg(pg), start_epoch(pg->get_osdmap_epoch())
{
  assert(bool(this->pg));
  // 内部操作依赖主分片发起恢复和提交。
  assert(this->pg->is_primary());
}

InternalClientRequest::~InternalClientRequest()
{
  LOG_PREFIX(InternalClientRequest::~InternalClientRequest);
  DEBUGI("{}: destroying", *this);
}

void InternalClientRequest::print(std::ostream &) const
{
}

void InternalClientRequest::dump_detail(Formatter *f) const
{
}

// 返回普通请求使用的 PG 流水线，下面的内部执行直接按对象排队。
CommonPGPipeline& InternalClientRequest::client_pp()
{
  return pg->request_pg_pipeline;
}

// 在已激活的 PG 上执行一次内部请求，资源由协程局部对象托管。
InternalClientRequest::interruptible_future<>
InternalClientRequest::with_interruption()
{
  LOG_PREFIX(InternalClientRequest::with_interruption);
  // 此入口要求调用方已经确认激活，不在这里排队等激活。
  assert(pg->is_active());

  // 按派生类指定的目标选择与外部请求共享的对象流水线。
  obc_orderer = pg->obc_loader.get_obc_orderer(get_target_oid());
  // 管理器在退出时释放加载过程中取得的对象锁。
  auto obc_manager = pg->obc_loader.get_obc_manager(
    *obc_orderer,
    get_target_oid());

  // acquire throttle BEFORE entering exclusive obc_pp.process stage
  // consistent with ClientRequest pattern -- orderer preserves ordering
  // 以成本一、优先级和所有者均为零申请前台槽，避免持有独占阶段等待配额。
  auto throttle = co_await interruptor::make_interruptible(
    pg->shard_services.get_throttle(
      scheduler::params_t{
        1,
        0,
        0,
        SchedulerClass::client},
      scheduler::throttle_level_t::foreground));

  // 取得配额后再进入对象处理阶段。
  co_await enter_stage<interruptor>(obc_orderer->obc_pp().process);

  // 内部恢复使用默认请求标识，仍复用 PG 对同一对象的在途恢复。
  bool unfound = co_await pg->do_recover_missing(
    get_target_oid(), osd_reqid_t());

  // 若找不到恢复来源则取消本次内部操作，不挂入客户端等待队列。
  if (unfound) {
    throw std::system_error(
      std::make_error_code(std::errc::operation_canceled),
      fmt::format("{} is unfound, drop it!", get_target_oid()));
  }

  DEBUGI("{}: generating ops", *this);

  // 恢复检查通过后才生成子操作，例如按监视标识解绑。
  auto osd_ops = create_osd_ops();

  DEBUGI("InternalClientRequest: got {} OSDOps to execute",
	 std::size(osd_ops));
  // 结合当前 PG 和映射解析访问属性，内部生成的操作必须合法。
  [[maybe_unused]] const int ret = op_info.set_from_op(
    std::as_const(osd_ops), pg->get_pgid().pgid, *pg->get_osdmap());
  assert(ret == 0);

  // 根据读写组合选择锁模式，加载错误按内部不变量失败处理。
  co_await pg->obc_loader.load_and_lock(
    obc_manager, pg->get_lock_type(op_info)
  ).handle_error_interruptible(
    crimson::ct_error::assert_all("{} {} {} error when loading {}",
      std::cref(*pg), FNAME, std::cref(*this), get_target_oid())
  );

  // 由派生类补齐没有网络消息可供读取的执行参数。
  auto params = get_do_osd_ops_params();
  // 用参数中的连接和空快照上下文构造执行器。
  OpsExecuter ox(
    pg, obc_manager.get_obc(), op_info, params, params.get_connection(),
    SnapContext{});
  // 执行生成的操作组，类型化业务错误在这里被视为非预期。
  co_await pg->run_executer(
    ox, obc_manager.get_obc(), op_info, osd_ops
  ).handle_error_interruptible(
    crimson::ct_error::assert_all("{} {} {}: got unexpected error {}",
      std::cref(*pg), FNAME, std::cref(*this), get_target_oid())
  );

  // 执行器仍在协程帧内，完成链可能通过它执行解绑监视等后续动作。
  auto [submitted, completed] = co_await pg->submit_executer(
    std::move(ox), osd_ops);

  // 先等提交阶段释放 PG 提交锁，复制写等发送汇合，纠删码写启动读改写即可。
  co_await std::move(submitted);

  // 进入对象复制等待阶段后再等全部完成。
  co_await enter_stage<interruptor>(obc_orderer->obc_pp().wait_repop);

  // 等后端和执行器的后续动作结束，监视超时的断开通知由外层调用者另发。
  co_await std::move(completed);

  DEBUGDPP("{}: complete", *pg, *this);
  // 正常退出阶段后由协程析构局部配额和锁管理器。
  co_await interruptor::make_interruptible(handle.complete());
  // throttle destructs here
  co_return;
}

// 启动一次可中断执行，所有退出路径最终都清理阶段句柄。
seastar::future<> InternalClientRequest::start()
{
  track_event<StartEvent>();
  LOG_PREFIX(InternalClientRequest::start);
  DEBUGI("{}: in repeat", *this);

  // 使用构造时的版本，避免忽略构造至启动间的区间变化。
  return interruptor::with_interruption([this]() mutable {
    return with_interruption();
  // 中断转成正常结束，不像外部请求那样登记重排。
  }, [](std::exception_ptr eptr) {
    return seastar::now();
  }, pg, start_epoch).then([this] {
    track_event<CompletionEvent>();
  // 单独吸收系统错误，包括目标没有恢复来源触发的取消。
  }).handle_exception_type([](std::system_error &error) {
    logger().debug("error {}, message: {}", error.code(), error.what());
    return seastar::now();
  }).finally([this] {
    logger().debug("{}: exit", *this);
    // 提前退出也要释放所占阶段，避免阻挡同对象后继。
    return handle.complete();
  });
}

} // namespace crimson::osd

