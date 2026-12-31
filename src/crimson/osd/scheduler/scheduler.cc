// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <ostream>

#include <seastar/core/print.hh>

#include "crimson/osd/scheduler/scheduler.h"
#include "crimson/osd/scheduler/level_queue.h"
#include "crimson/osd/scheduler/mclock_scheduler.h"
#include "common/WeightedPriorityQueue.h"
#include "common/mclock_common.h"

namespace crimson::osd::scheduler {

/**
 * Implements Scheduler in terms of OpQueue
 *
 * Keep one eligible head per priority and owner in WPQ. Dependency levels
 * share that owner's turn, rather than becoming extra weighted clients.
 */
// 每组在 WPQ 中只占一个轮转位置，组内再按本轮可开放的层选请求。
class ClassedOpQueueScheduler final : public Scheduler {
  // 严格优先的最低业务类别，在构造时确定。
  const SchedulerClass cutoff;
  // 三个字段共同决定哪些请求共享一条分层等待队列。
  struct QueueKey {
    // 区分严格优先和普通加权两条选择路径。
    bool strict;
    // 严格队列按此值排序，普通队列用它参与加权抽取。
    unsigned priority;
    // 同一优先级下按归属方轮转，防止积压量直接变成轮转份额。
    client_t owner;

    // 映射按全部字段比较，只有三者相同才复用队列。
    auto operator<=>(const QueueKey&) const = default;
  };
  // 映射拥有实际请求，节点地址可供 WPQ 借用到该组移除为止。
  std::map<QueueKey, LevelQueue> waiting;
  // 外层队列保存组指针，出队或撤销最后一项时须同步移除索引。
  WeightedPriorityQueue<LevelQueue*, QueueKey> queue;

  // 配置中的类别优先级以无符号六十四位整数读取。
  using priority_t = uint64_t;
  // 用 Crimson 类别序号索引，直接采用消息优先级的 immediate 不占表项。
  std::array<
    priority_t,
    static_cast<size_t>(SchedulerClass::immediate)
  > priority_map = {
    // Placeholder, gets replaced with configured values
    0, 0, 0
  };

  // 把分界配置转换为类别阈值，供每次构造分组键时比较。
  static SchedulerClass get_io_prio_cut(ConfigProxy &conf) {
    // 随机模式只在构造时选择一次，避免同一请求出入队时分组不同。
    if (conf.get_val<std::string>("osd_op_queue_cut_off") == "debug_random") {
      srand(time(NULL));
      // 两种候选阈值的差别在于复制操作是否也走严格队列。
      return (rand() % 2 < 1) ?
        SchedulerClass::repop : SchedulerClass::immediate;
    // 高分界只让 immediate 进入严格队列。
    } else if (conf.get_val<std::string>("osd_op_queue_cut_off") == "high") {
      return SchedulerClass::immediate;
    // 其余配置从 repop 开始实行严格优先。
    } else {
      return SchedulerClass::repop;
    }
  }

  // 按 Crimson 枚举顺序比较，恰好达到阈值也走严格队列。
  bool use_strict(SchedulerClass kl) const {
    return static_cast<uint8_t>(kl) >= static_cast<uint8_t>(cutoff);
  }

  // 查表取得非 immediate 类别的配置优先级。
  priority_t get_priority(SchedulerClass kl) const {
    // 拒绝用表外的 immediate 或无效序号访问数组。
    ceph_assert(static_cast<size_t>(kl) <
		static_cast<size_t>(SchedulerClass::immediate));
    return priority_map[static_cast<size_t>(kl)];
  }

public:
  // 初始化 WPQ 并固定本实例的类别映射，使出队时能重建原键。
  template <typename... Args>
  ClassedOpQueueScheduler(ConfigProxy &conf, Args&&... args) :
    // 先确定严格队列覆盖的类别范围。
    cutoff(get_io_prio_cut(conf)),
    // 把工厂提供的队列构造参数转交给底层实现。
    queue(std::forward<Args>(args)...)
  {
    // 尽力而为的后台操作使用巡检优先级。
    priority_map[
      static_cast<size_t>(SchedulerClass::background_best_effort)
    ] = conf.get_val<uint64_t>("osd_scrub_priority");
    // 后台恢复使用独立的恢复优先级。
    priority_map[
      static_cast<size_t>(SchedulerClass::background_recovery)
    ] = conf.get_val<uint64_t>("osd_recovery_op_priority");
    // 客户端请求按配置统一定权。
    priority_map[
      static_cast<size_t>(SchedulerClass::client)
    ] = conf.get_val<uint64_t>("osd_client_op_priority");
    // 复制沿用客户端优先级，是否分到严格队列仍由分界决定。
    priority_map[
      static_cast<size_t>(SchedulerClass::repop)
    ] = conf.get_val<uint64_t>("osd_client_op_priority");
  }

private:
  // 由入队和出队共用同一套规则，按请求参数重建等待组键。
  QueueKey queue_key(const params_t &params) const {
    return {
      // 先按类别选严格或加权路径。
      .strict = use_strict(params.klass),
      // 只有 immediate 保留消息优先级，其他类别读取配置表。
      .priority = params.klass == SchedulerClass::immediate
        ? params.priority : static_cast<unsigned>(get_priority(params.klass)),
      // 保留归属方以区分优先级相同的轮转参与者。
      .owner = params.owner,
    };
  }

  // 把非空组登记到 WPQ，首次入队和取走一项后续排都走这里。
  void enqueue_queue(const QueueKey &key, LevelQueue *pending) {
    // 严格组按优先级竞争，无需提交成本。
    if (key.strict) {
      queue.enqueue_strict(key, key.priority, std::move(pending));
    } else {
      // 登记时取全层队头的成本，实际抽取时还会按可准入层重新查询。
      auto cost = pending->front(throttle_level_t::foreground)->item.get_cost();
      // 加权队列只持有组指针，请求仍由等待映射拥有。
      queue.enqueue(key, key.priority, cost, std::move(pending));
    }
  }

  // 把请求放入对应组，再安装可同步触发的撤销回调。
  void enqueue(item_t &&item, bool front) {
    // 移动请求之前先用其调度参数查找或创建分组。
    auto [it, inserted] = waiting.try_emplace(queue_key(item.params));
    // 头插只改变组内次序，不增加该组在 WPQ 中的轮转位置。
    auto entry = it->second.push(std::move(item), front);
    // 仅新组需要登记，已有组的指针仍指向同一条分层队列。
    if (inserted) {
      // 先建立索引，使立即发生的取消也能按正常路径撤销。
      enqueue_queue(it->first, &it->second);
    }
    // 捕获组和节点的位置，允许中止源直接撤销非队首项。
    it->second.make_abortable(entry, [this, it, entry]() noexcept {
      // 移出请求并解除订阅，保留其承诺直到索引清理完毕。
      auto item = it->second.erase(entry);
      // 组内还有其他请求时保留原来的轮转位置。
      if (it->second.empty()) {
        // 先撤下 WPQ 借用的指针，再销毁它所指向的组。
        queue.remove_by_class(it->first);
        waiting.erase(it);
      }
      // 通知限流器扣减待处理数，并让槽位申请收到中止异常。
      item.cancel();
    });
  }

public:
  // 正常申请追加到同组同层的尾部。
  void enqueue(item_t &&item) final {
    enqueue(std::move(item), false);
  }

  // 将请求提前到组内可选位置，仍服从组间调度。
  void enqueue_front(item_t &&item) final {
    enqueue(std::move(item), true);
  }

  // 受限组仍留在映射里，暂时选不出请求时队列也可能非空。
  bool empty() const final {
    return waiting.empty();
  }

  // 在允许层中先选严格组，再由普通组按优先级和成本竞争。
  WorkItem dequeue(throttle_level_t max_level) final {
    // 底层用回调探查各组，探查期间不移除任何等待节点。
    auto next = queue.dequeue_eligible([max_level](LevelQueue *pending)
        -> std::optional<unsigned> {
      // 从当前可选层取最早的请求，其成本可能不同于登记时的队头成本。
      if (auto *candidate = pending->front(max_level)) {
        return candidate->item.get_cost();
      }
      // 本组没有可运行的请求，跳过它并保留其轮转资格。
      return std::nullopt;
    });
    // 两条路径都未选中时让限流器等待下一次状态变化。
    if (!next) {
      return std::monostate{};
    }
    // WPQ 已移除选中组的索引，实际请求仍在组内。
    auto *pending = *next;
    // 本分片两次查看之间没有挂起点，可按同一上限取出刚选中的队头。
    auto item = pending->pop(pending->front(max_level));
    // 重新构造键以删除空组或登记下一轮。
    auto key = queue_key(item.params);
    // 最后一个请求移出后，组已没有需要保留的节点。
    if (pending->empty()) {
      waiting.erase(key);
    } else {
      // 组内仍有积压，重新登记一次以参加后续轮转。
      enqueue_queue(key, pending);
    }
    // 交给限流器记入在途并兑现准入承诺。
    return item;
  }

  // 停机时同时清理 WPQ 索引和各组等待者。
  void abort(std::exception_ptr error) final {
    // 遍历全部组，包括当前没有可准入层的组。
    for (auto &[key, pending] : waiting) {
      // 在释放组之前移除外部指针。
      queue.remove_by_class(key);
      // 将同一停机异常传给组内每个槽位申请。
      pending.abort(error);
    }
    // 所有索引撤下后统一销毁空组。
    waiting.clear();
  }

  void dump(ceph::Formatter &f) const final {
    return queue.dump(&f);
  }

  void print(std::ostream &out) const final {
    out << "ClassedOpQueueScheduler(queue=";
    queue.print(out);
    out << ", cutoff=" << cutoff << ")";
  }

  // 等待项由显式停机路径清退，析构仅释放成员。
  ~ClassedOpQueueScheduler() final {};
};

// 由分片限流器初始化时调用，按配置选择一套调度策略。
SchedulerRef make_scheduler(CephContext *cct, ConfigProxy &conf, int whoami, uint32_t nshards, int sid,
                            bool is_rotational, bool perf_cnt)
{
  // 读取本次创建使用的队列类型。
  const std::string _type = conf.get_val<std::string>("osd_op_queue");
  const std::string *type = &_type;
  // 随机模式在实例创建时从两种策略中选定一种。
  if (*type == "debug_random") {
    static const std::string index_lookup[] = { "mclock_scheduler",
						"wpq" };
    srand(time(NULL));
    unsigned which = rand() % (sizeof(index_lookup) / sizeof(index_lookup[0]));
    // 后续分派使用选中的静态字符串，原配置保持不变。
    type = &index_lookup[which];
  }

  // WPQ 从配置读取类别优先级和底层构造参数。
  if (*type == "wpq" ) {
    // default is 'wpq'
    return std::make_unique<ClassedOpQueueScheduler>(
	conf,
	conf.get_val<uint64_t>("osd_op_pq_max_tokens_per_priority"),
	conf->osd_op_pq_min_cost
      );
  // mClock 根据设备类型和分片总数折算容量，并记录当前分片与 OSD 标识。
  } else if (*type == "mclock_scheduler") {
    return std::make_unique<mClockScheduler>(cct, whoami, nshards, sid, is_rotational, perf_cnt);
  } else {
    // 未知名称触发断言，避免静默换用另一种调度策略。
    ceph_assert("Invalid choice of wq" == 0);
    return std::unique_ptr<mClockScheduler>();
  }
}

std::ostream &operator<<(std::ostream &lhs, const Scheduler &rhs) {
  rhs.print(lhs);
  return lhs;
}

}
