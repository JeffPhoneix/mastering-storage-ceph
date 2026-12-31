// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/gate.hh>
#include <seastar/core/future.hh>
#include <seastar/core/future-util.hh>
#include <type_traits>
#include <vector>

#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "include/ceph_assert.h"

namespace crimson::common {

// 每个实例只在所属分片统计在途任务，关闭时可等待这些任务退出。
class Gated {
 public:
  // 默认把构造所在的分片作为派发和关闭的执行位置。
  Gated() : sid(seastar::this_shard_id()) {}
  // 显式指定归属只记录编号，调用方仍须自行切换到该分片。
  Gated(const seastar::shard_id sid) : sid(sid) {}
  // 禁止复制在途计数，避免同一批任务出现两个关闭入口。
  Gated(const Gated&) = delete;
  Gated& operator=(const Gated&) = delete;
  // 允许移动构造，但不能用移动赋值覆盖已有的门。
  Gated(Gated&&) = default;
  Gated& operator=(Gated&&) = delete;
  // 析构不会异步等待，持有者应先等关闭完成。
  virtual ~Gated() = default;
  
  static seastar::logger& gated_logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }

  // 后台调用丢弃等待句柄，任务仍由门跟踪。
  template <typename Func, typename T>
  inline void dispatch_in_background(const char* what, T& who, Func&& func) {
    // 在调用任务前发现分片不匹配，避免跨分片修改计数。
    ceph_assert(seastar::this_shard_id() == sid);
    (void) dispatch(what, who, std::forward<Func>(func));
  }

  // 为无返回值的任务统一接收停机与关门异常。
  template <typename Func, typename T>
  inline seastar::future<> dispatch(const char* what, T& who, Func&& func) {
    // 直接派发也要校验归属，因为调用者可以绕过后台入口。
    ceph_assert(seastar::this_shard_id() == sid);
    // 门打开时才执行回调，计数持续到回调返回的 future 完成。
    return seastar::with_gate(pending_dispatch, std::forward<Func>(func)
    // 异常处理借用对象和操作名，调用方须让两者活到处理结束。
    ).handle_exception([what, &who] (std::exception_ptr eptr) {
      // 系统停机导致的跳过属于预期退出，直接结束异常处理。
      if (*eptr.__cxa_exception_type() == typeid(system_shutdown_exception)) {
	gated_logger().debug(
	    "{}, {} skipped, system shutdown", who, what);
	return;
      }
      // 重新抛出以提取标准异常的说明，非标准异常会继续向外传播。
      try {
	std::rethrow_exception(eptr);
      } catch (std::exception& e) {
	gated_logger().error(
          "{} dispatch() {} caught exception: {}", who, what, e.what());
      }
      // 调试断言只接受关门异常，关闭断言后此处不会重新抛出已捕获的标准异常。
      assert(*eptr.__cxa_exception_type()
	== typeid(seastar::gate_closed_exception));
    });
  }

  // 仅跟踪任务寿命，把返回值和失败交给等待方。
  template <typename Func>
  auto simple_dispatch(const char* what, Func&& func) {
    // 即使不安装异常处理器，也只能进入本分片的门。
    ceph_assert(seastar::this_shard_id() == sid);
    return seastar::with_gate(pending_dispatch, std::forward<Func>(func));
  }

  // 从本分片停止接纳新任务，返回值就绪时原有持有者已全部退出。
  seastar::future<> close() {
    ceph_assert(seastar::this_shard_id() == sid);
    return pending_dispatch.close();
  }

  // 已开始关闭时即为真，此时仍可能有任务在运行。
  bool is_closed() const {
    return pending_dispatch.is_closed();
  }

  // 供跨分片关闭方确定应把操作提交到哪里。
  seastar::shard_id get_shard_id() const {
    return sid;
  }
 private:
  // 门记录尚未退出的任务，多个任务可以同时在途。
  seastar::gate pending_dispatch;
  // 固定归属使派发和关闭都在同一个反应器上修改门状态。
  const seastar::shard_id sid;
};

// gate_per_shard is a class that provides a gate for each shard.
// It was introduced to provide a way to have gate for each shard
// in a seastar application since gates are not supposed to be shared
// across shards. ( https://tracker.ceph.com/issues/64332 )
// 按执行分片分别计数，统一关闭时再汇合各分片的结果。
class gate_per_shard {
 public:
  // 先固定槽位数量，远端构造期间无需扩容。
  gate_per_shard() : gates(seastar::this_smp_shard_count()) {
    // 收集每次跨分片初始化的完成信号。
    std::vector<seastar::future<>> futures;
    // 每个分片只写与自身编号对应的槽位。
    for (unsigned shard = 0; shard < seastar::this_smp_shard_count(); ++shard) {
      // 按值捕获本轮编号，避免远端运行时循环已前进。
      futures.push_back(seastar::smp::submit_to(shard, [this, shard] {
        // 在目标分片构造才能让默认构造函数记录正确归属。
        gates[shard] = std::make_unique<Gated>();
      }));
    }
    // 等全部槽位可用才结束构造，任一初始化失败由等待点抛出。
    seastar::when_all_succeed(futures.begin(), futures.end()).get();
  }
  //explicit gate_per_shard(size_t shard_count) : gates(shard_count) {}
  // 每个门由容器独占，整组只能转移所有权。
  gate_per_shard(const gate_per_shard&) = delete;
  gate_per_shard& operator=(const gate_per_shard&) = delete;
  gate_per_shard(gate_per_shard&&) = default;
  gate_per_shard& operator=(gate_per_shard&&) = default;
  // 默认析构不代替调用方等待所有分片关门。
  ~gate_per_shard() = default;

  // 后台路径同样由当前分片接收，调用者无需逐项保存完成信号。
  template <typename Func, typename T>
  inline void dispatch_in_background(const char* what, T& who, Func&& func) {
    (void) dispatch(what, who, std::forward<Func>(func));
  }

  // 以调用位置选择门，业务对象对应的目标分片须由外层决定。
  template <typename Func, typename T>
  inline auto dispatch(const char* what, T& who, Func&& func) {
    return gates[seastar::this_shard_id()]->dispatch(what, who, std::forward<Func>(func));
  }

  // 选中本地门后保留任务自身的结果和异常。
  template <typename Func>
  auto simple_dispatch(const char* what, Func&& func) {
    return gates[seastar::this_shard_id()]->simple_dispatch(what, std::forward<Func>(func));
  }

  // 这里只能看见当前分片是否开始关闭。
  bool is_closed() const {
    return gates[seastar::this_shard_id()]->is_closed();
  }

  // 并发请求各分片关闭，返回的 future 汇总各自的排空结果。
  seastar::future<> close_all() {
    // 检查所有运行分片都有对应槽位，避免遗漏在途任务。
    ceph_assert(gates.size() == seastar::this_smp_shard_count());
    // 逐门创建关闭任务，各分片不必依次等待。
    return seastar::parallel_for_each(gates.begin(), gates.end(), [] (std::unique_ptr<Gated>& gate_ptr) {
      // 仅将裸指针传到所属分片，容器须存活到所有关闭任务结束。
      return seastar::smp::submit_to(gate_ptr->get_shard_id(), [gate = gate_ptr.get()] {
        // 把排空信号返回给跨分片调用方，使汇合点覆盖实际等待时间。
        return gate->close();
      });
    });
  }

 private:
  // 下标是执行分片编号，各槽独占一个门。
  std::vector<std::unique_ptr<Gated>> gates;
};

} // namespace crimson::common
