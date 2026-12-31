// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <list>
#include <utility>

#include "crimson/osd/scheduler/scheduler.h"

namespace crimson::osd::scheduler {

// A FIFO within one QoS domain. Separate level queues let dependencies
// bypass blocked work without scanning its backlog or splitting its QoS
// budget. The oldest eligible head competes with the other QoS domains.
// 同一调度组按依赖层分链存放，由所在分片同步选取可获槽位的队头。
class LevelQueue {
public:
  // 节点留在链表中，供调度器引用，直到出队、撤销或停机清空。
  struct Entry {
    // 持有等待者的唤醒承诺，摘下节点时随请求移交。
    item_t item;
    // 记录入队时的实时时钟秒数，重新参与标签计算时沿用。
    double arrival;
    // 各层共用顺序号，数值越小越靠前，避免依赖时钟精度判先后。
    int64_t order;
    // 仅在可取消的排队期间持有订阅，销毁节点即解除订阅。
    seastar::optimized_optional<seastar::abort_source::subscription> subscription;
  };
  // 链表插入不使其他迭代器失效，取消回调可直达自己的节点。
  using iterator = std::list<Entry>::iterator;

private:
  // 层枚举值直接作下标，末尾的 count 只给出链表数量。
  std::array<std::list<Entry>, std::to_underlying(throttle_level_t::count)> items;
  // 头插先递减，新插入者排在此前所有头插项之前。
  int64_t first = 0;
  // 尾插从零开始分配递增序号，与头插的负数区间分开。
  int64_t last = 0;
  // 汇总所有层的等待数，受限层的节点也计入。
  size_t count = 0;

public:
  // 按请求的依赖层入队，返回可绑定取消订阅的位置。
  iterator push(item_t &&item, bool front = false) {
    // 移动请求前先选定其所属链表。
    auto &queue = items[std::to_underlying(item.level)];
    // 在首次排队时记下时间和跨层次序，此时还没有取消订阅。
    Entry entry{std::move(item), crimson::dmclock::get_time(),
                front ? --first : last++, {}};
    // 链表首尾与序号方向保持一致，使每层只需检查首项。
    auto position = queue.insert(front ? queue.begin() : queue.end(),
                                 std::move(entry));
    // 插入成功后才把节点计入组内总数。
    ++count;
    // 调用方用该位置安装回调，无须按请求内容搜索。
    return position;
  }

  // The subscription belongs to the queue entry. Dequeue unregisters it
  // before granting a slot, so cancellation cannot withdraw admitted work.
  template <typename F>
  // 安装单项撤销逻辑，调用返回时节点可能已被同步移除。
  void make_abortable(iterator entry, F &&cancel) {
    // 未提供中止源的请求无需注册单项取消回调。
    if (auto *abort = entry->item.abort) {
      // 中止已发生时直接撤销，避免等待不会再次发出的通知。
      if (abort->abort_requested()) {
        cancel();
      } else {
        // 把撤销动作移交给该节点订阅的中止通知。
        entry->subscription = abort->subscribe(
          [cancel = std::forward<F>(cancel)]() mutable noexcept {
            // Removing the entry also destroys this subscription.
            // 先移到栈上，避免删节点时连正在执行的回调对象一起销毁。
            auto callback = std::move(cancel);
            // 回调负责撤下调度索引、摘除节点并通知等待者。
            callback();
          });
      }
    }
  }

  // 按迭代器移出任意位置的请求，供取消和正常出队共用。
  item_t erase(iterator entry) {
    // 从还未移动的请求读取层号，确保迭代器交回原链表。
    auto &queue = items[std::to_underlying(entry->item.level)];
    // 保留唤醒承诺及取消动作，让调用方决定如何完成等待。
    auto item = std::move(entry->item);
    // 销毁订阅后，中止源不能再通过该节点撤销请求。
    queue.erase(entry);
    // 只有摘除最后一个等待项才允许外层删除整组。
    --count;
    return item;
  }

  // 在可准入的层中借用序号最小的队头，不改变排队状态。
  Entry *front(throttle_level_t max_level) {
    // 即使高层仍有积压，允许范围内全空也返回空指针。
    Entry *next = nullptr;
    // 限流器给出含上界的连续层范围，从叶子层开始逐层检查。
    for (size_t level = 0; level <= std::to_underlying(max_level); ++level) {
      auto &queue = items[level];
      // 仅用非空层的首项比较次序，低层号本身不享有排序优先权。
      if (!queue.empty() && (!next || queue.front().order < next->order)) {
        // 保存节点地址，供调用方判断候选是否变化或直接出队。
        next = &queue.front();
      }
    }
    return next;
  }

  // 只接受仍处于所属层队首的候选节点。
  item_t pop(Entry *entry) {
    // 按候选自身的层定位链表，不能用本轮准入上限代替。
    auto &queue = items[std::to_underlying(entry->item.level)];
    // 若候选已被头插项取代，禁止误删新的队首。
    ceph_assert(&queue.front() == entry);
    // 复用摘除路径，在交出请求前解除取消订阅。
    return erase(queue.begin());
  }

  // 停机时统一失败所有等待项，限流器另行清零待处理计数。
  void abort(std::exception_ptr error) {
    // 停机不受准入上限约束，连暂时无法执行的层也要清空。
    for (auto &queue : items) {
      for (auto &entry : queue) {
        // 直接用停机异常完成等待，不调用单项取消的计数回调。
        entry.item.wake.set_exception(error);
      }
      // 通知完本层等待者后销毁节点及其订阅。
      queue.clear();
    }
    // 各层均已清空，重置总数即可，后续序号仍可继续递增。
    count = 0;
  }

  // 外层据此判断能否移除该调度组。
  bool empty() const { return count == 0; }
  // 返回各层实际积压的请求总数。
  size_t size() const { return count; }
};

}
