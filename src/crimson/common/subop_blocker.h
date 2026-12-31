// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_op_util.h"
#include "crimson/osd/osd_operation.h"

namespace crimson::osd {

// 子操作等待沿用 OSD 的 I/O 中断条件，便于 PG 状态变化时结束本次等待。
using interruptor =
  ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;

// bases on 998cb8c141bb89aafae298a9d5e130fbd78fe5f2
// 快照裁剪先启动多个对象子操作，再通过此对象集中等待。
template <typename T>
struct SubOpBlocker : crimson::BlockerT<SubOpBlocker<T>> {
  // 阻塞类型名由 BlockerT 的统一接口读取。
  static constexpr const char* type_name = "CompoundOpBlocker";

  // 第一项持有操作本身，第二项是只能移交一次的完成结果。
  using id_done_t = std::pair<crimson::OperationRef, T>;

  void dump_detail(Formatter *f) const final {
    f->open_array_section("dependent_operations");
    {
      for (const auto &kv : subops) {
        f->dump_unsigned("op_id", kv.first->get_id());
      }
    }
    f->close_section();
  }

  // 把已经启动的子操作与对应的完成结果一起登记。
  template <class... Args>
  void emplace_back(Args&&... args) {
      // 原样转发以接管只能移动的 future，登记动作本身不等待。
      subops.emplace_back(std::forward<Args>(args)...);
  };

  // 按登记顺序消费结果，允许在等待链中响应 I/O 中断。
  T interruptible_wait_completion() {
    // 逐个等待已经发起的工作，不能由遍历顺序推断子操作串行启动。
    return interruptor::do_for_each(subops, [](auto&& kv) {
      // 只移走完成结果，操作引用仍留在容器中。
      return std::move(kv.second);
    });
  }

  // 普通路径交给 Seastar 遍历，不额外套用上述中断条件。
  T wait_completion() {
    // 前一个等待成功后才取下一个结果，失败沿返回链传播。
    return seastar::do_for_each(subops, [](auto&& kv) {
      // 同一批结果已被移动后不能再交给另一种等待接口消费。
      return std::move(kv.second);
    });
  }

private:
  // 遍历期间须保持容器和迭代器有效，持有的引用随元素销毁而释放。
  std::vector<id_done_t> subops;
};

} // namespace crimson::osd
