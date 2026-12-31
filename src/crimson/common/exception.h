// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <exception>
#include <seastar/core/future.hh>
#include <seastar/core/future-util.hh>

#include "crimson/common/log.h"
#include "crimson/common/interruptible_future.h"

namespace crimson::common {

// 用共同基类表示执行环境变化引起的中断，具体处理按派生类型区分。
class interruption : public std::exception
{};

// 停止服务时用此异常唤醒需要放弃后续工作的调用链。
class system_shutdown_exception final : public interruption{
public:
  // 向异常消费者说明当前操作因关停而退出。
  const char* what() const noexcept final {
    return "system shutting down";
  }
};

// PG 区间变化使原执行上下文失效，异常同时携带主副本身份。
class actingset_changed final : public interruption {
public:
  // 检测方传入当时是否仍为主副本，实际重排或取消由 PG 在区间切换时决定。
  actingset_changed(bool sp) : still_primary(sp) {}
  // 供通用异常处理路径区分区间变更和服务关停。
  const char* what() const noexcept final {
    return "acting set changed";
  }
  // 查询中断发生时的判断，不会重新读取当前 PG 状态。
  bool is_primary() const {
    return still_primary;
  }
private:
  // 保存创建异常时的角色快照，跨异步传递后仍保持原值。
  const bool still_primary;
};

// 仅把关停导致的跳过视为正常结束。
template<typename Func, typename... Args>
inline seastar::future<> handle_system_shutdown(Func&& func, Args&&... args)
{
  // 把调用时直接抛出的异常和返回结果中的异常送往同一个处理器。
  return seastar::futurize_invoke(std::forward<Func>(func),
				  std::forward<Args>(args)...)
  .handle_exception([](std::exception_ptr eptr) {
    // 精确匹配关停类型，其他中断仍须由各自的上层处理。
    if (*eptr.__cxa_exception_type() ==
	typeid(crimson::common::system_shutdown_exception)) {
	crimson::get_logger(ceph_subsys_osd).debug(
	    "operation skipped, system shutdown");
	// 关停已使操作无须继续，向等待方交付成功的空结果。
	return seastar::now();
    }
    // 保留原异常类型，避免吞掉区间变化或业务失败。
    std::rethrow_exception(eptr);
  });
}

}
