// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <set>
#include <vector>
#include <boost/core/demangle.hpp>
#include <boost/intrusive/list.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/shared_mutex.hh>
#include <seastar/core/future.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/future-util.hh>

#include "include/ceph_assert.h"
#include "include/utime.h"
#include "common/Clock.h"
#include "common/Formatter.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/common/log.h"

namespace ceph {
  class Formatter;
}

namespace crimson {

// 登记链表把钩子嵌在操作内，操作析构时自动摘链，登记本身不增加引用。
using registry_hook_t = boost::intrusive::list_member_hook<
  boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;

class Operation;
class Blocker;


namespace detail {
void dump_time_event(const char* name,
		     const utime_t& timestamp,
		     ceph::Formatter* f);
void dump_blocking_event(const char* name,
			 const utime_t& timestamp,
			 const Blocker* blocker,
			 ceph::Formatter* f);
} // namespace detail

/**
 * Provides an interface for dumping diagnostic information about
 * why a particular op is not making progress.
 */
class Blocker {
public:
  void dump(ceph::Formatter *f) const;
  virtual ~Blocker() = default;

private:
  virtual void dump_detail(ceph::Formatter *f) const = 0;
  virtual const char *get_type_name() const = 0;
};

// the main template. by default an operation has no extenral
// event handler (the empty tuple). specializing the template
// allows to define backends on per-operation-type manner.
// NOTE: basically this could be a function but C++ disallows
// differentiating return type among specializations.
// 具体操作需特化事件接收器列表，即使不需要外部接收器也要显式给出空元组。
template <class T>
struct EventBackendRegistry {
  // 让缺失特化的错误延迟到实际使用该操作类型时报告。
  template <typename...> static constexpr bool always_false = false;

  // 主模板被实例化到此处会触发编译期检查。
  static std::tuple<> get_backends() {
    static_assert(always_false<T>, "Registry specialization not found");
    return {};
  }
};

// 事件以具体派生类型分派，让同一操作的不同阶段选中各自的处理函数。
template <class T>
struct Event {
  // 还原可修改的派生事件，以便内部接收器写入本次状态。
  T* that() {
    return static_cast<T*>(this);
  }
  // 只读访问保留事件的常量限定。
  const T* that() const {
    return static_cast<const T*>(this);
  }

  // 每次触发先更新事件自身，再依登记顺序通知外部接收器。
  template <class OpT, class... Args>
  void trigger(OpT&& op, Args&&... args) {
    // 内部状态先写好，后续接收器看到的是本次触发的时间和依赖。
    that()->internal_backend.handle(*that(),
                                    std::forward<OpT>(op),
                                    std::forward<Args>(args)...);
    // let's call `handle()` for concrete event type from each single
    // of our backends. the order in the registry matters.
    // 用去掉引用及常量限定的操作类型选择接收器元组。
    std::apply([&, //args=std::forward_as_tuple(std::forward<Args>(args)...),
		this] (auto... backend) {
      // 逗号折叠按元组次序调用，多个接收器共用同一组转发实参。
      (..., backend.handle(*that(),
                           std::forward<OpT>(op),
                           std::forward<Args>(args)...));
    }, EventBackendRegistry<std::decay_t<OpT>>::get_backends());
  }
};


// simplest event type for recording things like beginning or end
// of TrackableOperation's life.
// 用具体事件类型区分操作开始、完成等时刻。
template <class T>
struct TimeEvent : Event<T> {
  // 规定时间事件接收器同时取得事件和所属操作。
  struct Backend {
    // `T` is passed solely to let implementations to discriminate
    // basing on the type-of-event.
    // 具体类型参与分派，即使接收器只需读取操作本身。
    virtual void handle(T&, const Operation&) = 0;
  };

  // for the sake of dumping ops-in-flight.
  // 时间保存在事件对象内，即使没有外部接收器也会更新。
  struct InternalBackend final : Backend {
    // 重复触发会用本次墙钟时间覆盖先前记录。
    void handle(T&, const Operation&) override {
      timestamp = ceph_clock_now();
    }
    // 保存绝对时间点，不能直接当作阶段耗时。
    utime_t timestamp;
  } internal_backend;

  void dump(ceph::Formatter *f) const {
    auto demangled_name = boost::core::demangle(typeid(T).name());
    detail::dump_time_event(
      demangled_name.c_str(),
      internal_backend.timestamp, f);
  }

  // 将最近记录的时间点交给需要计算间隔的调用方。
  auto get_timestamp() const {
    return internal_backend.timestamp;
  }
};


// 同一阻塞源可同时关联多个操作的等待事件，双方通过链表和反向指针解除关联。
template <typename T>
class BlockerT : public Blocker {
public:
  // 事件由等待方保存，内嵌节点只在确实发生等待时挂入阻塞源。
  struct BlockingEvent : Event<BlockingEvent>,
                         boost::intrusive::list_base_hook<> {
    // 聚合等待借此找到事件对应的具体阻塞源类型。
    using Blocker = std::decay_t<T>;

    // 并发阶段允许先做工作，离开时若还需排队则单独记录开始等待的时刻。
    struct ExitBarrierEvent : TimeEvent<ExitBarrierEvent> {
    } exit_barrier_event;

    // 阻塞事件接收器还需知道哪个具体对象阻止操作继续。
    struct Backend {
      // `T` is based solely to let implementations to discriminate
      // basing on the type-of-event.
      // 同一阶段类型的不同实例通过最后一个参数区分。
      virtual void handle(BlockingEvent&, const Operation&, const T&) = 0;
    };

    // 内部记录把本次等待的起点和阻塞对象关联起来。
    struct InternalBackend : Backend {
      // 在触发时建立借用关系，完成或阻塞源先销毁时解除。
      void handle(BlockingEvent&,
                  const Operation&,
                  const T& blocker) override {
        // 记录真正发现结果尚未就绪的时刻。
        this->timestamp = ceph_clock_now();
        // 只借用阻塞源，不让追踪关系延长其生命周期。
        this->blocker = &blocker;
      }

      // 保存本次开始等待的绝对时间。
      utime_t timestamp;
      // 活跃等待指向对应阻塞源，解除关联后由清理路径置空。
      const T* blocker;
    } internal_backend;

    // we don't want to make any BlockerT to be aware and coupled with
    // an operation. to not templatize an entire path from an op to
    // a blocker, type erasuring is used.
    // 擦除操作类型，让只知道阻塞源的调用方也能登记等待。
    struct TriggerI {
      // 保存调用方事件的引用，临时触发器本身无需活到异步结束。
      TriggerI(BlockingEvent& event) : event(event) {}

      // 包装已有的异步结果，保持原来的成功值或异常传播。
      template <class FutureT>
      auto maybe_record_blocking(FutureT&& fut, T& blocker) {
        // 已就绪的结果即使是异常也不需要挂入等待链表。
        if (!fut.available()) {
	  // a full blown call via vtable. that's the cost for templatization
	  // avoidance. anyway, most of the things actually have the type
	  // knowledge.
	  // 只有确实需要挂起时才通过虚函数绑定具体操作。
	  record_blocking(blocker);
	  // 成功或异常都要取消登记，不能只在成功回调中摘链。
	  return std::forward<FutureT>(fut).finally(
	    // 直接借用事件和阻塞源，回调不捕获可能已销毁的触发器。
	    [&event=this->event, &blocker] () mutable {
	    // beware trigger instance may be already dead when this
	    // is executed!
	    // 等待结束时根据事件中的反向指针判断是否仍需摘链。
	    record_unblocking(event, blocker);
	  });
	}
	// 就绪路径原样交还结果，不创建额外的等待记录。
	return std::forward<FutureT>(fut);
      }
      // 允许通过擦除类型后的接口销毁派生触发器。
      virtual ~TriggerI() = default;
    protected:
      // it's for the sake of erasing the OpT type
      // 派生类负责把具体操作和阻塞源一起交给事件。
      virtual void record_blocking(T& blocker) = 0;

      // 静态收尾只依赖事件登记信息，无需访问原触发器。
      static void record_unblocking(BlockingEvent& event, T& blocker) {
        // 阻塞源若已析构，会先清空反向指针并解除链表关系。
        if (event.internal_backend.blocker) {
          // 仍有关联时必须是最初登记的实例，防止从其他链表摘除。
          assert(event.internal_backend.blocker == &blocker);
          // 借助嵌入节点移除本次等待，不扫描其他操作。
          blocker.delete_event(event);
        }
	// 清除反向引用，已结束的等待不再指向原阻塞源。
	event.internal_backend.blocker = nullptr;
      }

      // 借用的事件必须存活到 finally 完成。
      BlockingEvent& event;
    };

    // 保留操作具体类型时可直接调用派生实现，省去虚分派。
    template <class OpT>
    struct Trigger : TriggerI {
      // 将该操作的事件槽和操作本身绑定到一次触发。
      Trigger(BlockingEvent& event, const OpT& op) : TriggerI(event), op(op) {}

      // 已知类型的路径保持与擦除类型路径相同的登记和清理条件。
      template <class FutureT>
      auto maybe_record_blocking(FutureT&& fut, T& blocker) {
        // 只跟踪当前尚未就绪的阶段进入结果。
        if (!fut.available()) {
	  // no need for the dynamic dispatch! if we're lucky, a compiler
	  // should collapse all these abstractions into a bunch of movs.
	  // 显式指定当前实现，直接触发事件并挂链。
	  this->Trigger::record_blocking(blocker);
	  // 结束回调在成功和异常两种情况下都会执行。
	  return std::forward<FutureT>(fut).finally(
	    [&event=this->event, &blocker] () mutable {
	    // 若阻塞源已主动断开事件，此处无需再次操作链表。
	    Trigger::record_unblocking(event, blocker);
	  });
	}
	// 立即完成的进入请求无需等待清理回调。
	return std::forward<FutureT>(fut);
      }

      // 独占阶段从操作引用中取出编号，供解锁时核对持有者。
      const OpT &get_op() { return op; }

      // 退出等待与进入等待分开记录，返回值仍是原来的退出结果。
      template <class FutureT>
      decltype(auto) maybe_record_exit_barrier(FutureT&& fut) {
        // 已经轮到当前操作时不额外记录退出阻塞。
        if (!fut.available()) {
	  // 这里只记录开始等待的时间，不提前释放顺序锁。
	  this->event.exit_barrier_event.trigger(this->op);
	}
	return std::forward<FutureT>(fut);
      }

    protected:
      // 为尚未完成的等待建立双向关联。
      void record_blocking(T& blocker) override {
	// 先让内部接收器记下阻塞对象和时间，再把事件挂入对象的链表。
	this->event.trigger(op, blocker);
        // 挂链后阻塞源析构时才能找到并清理这次等待。
        blocker.add_event(this->event);
      }

      // 操作由外层异步流程保活，触发器本身只持有常量引用。
      const OpT& op;

    };

    void dump(ceph::Formatter *f) const {
      auto demangled_name = boost::core::demangle(typeid(T).name());
      detail::dump_blocking_event(
	demangled_name.c_str(),
	internal_backend.timestamp,
	internal_backend.blocker,
	f);
      exit_barrier_event.dump(f);
    }
  };

  // 阻塞源可能比等待回调先析构，此时由源端主动断开所有关联。
  virtual ~BlockerT() {
    // 逐个清除仍挂起事件的反向指针，避免晚到的回调访问已释放对象。
    for (auto &event : event_list) {
      event.internal_backend.blocker = nullptr;
    }
    // 释放全部链表挂钩，事件存储仍归各自的操作所有。
    event_list.clear();
  }
  // 将具体阻塞源附加到调用方提供的等待结果，统一决定是否登记。
  template <class TriggerT, class... Args>
  decltype(auto) track_blocking(TriggerT&& trigger, Args&&... args) {
    // 由触发器按结果是否就绪选择直接返回或安装清理回调。
    return std::forward<TriggerT>(trigger).maybe_record_blocking(
      std::forward<Args>(args)..., *(static_cast<T*>(this)));
  }

private:
  const char *get_type_name() const final {
    return static_cast<const T*>(this)->type_name;
  }
  // 侵入式链表直接串起操作中的等待节点，不复制事件。
  using event_list_t = boost::intrusive::list<BlockingEvent>;
  // 每个阻塞源实例单独维护尚未结束的等待。
  event_list_t event_list;
  // 一次等待只能把自己的节点挂入一个阻塞源。
  void add_event(BlockingEvent& event) {
    event_list.push_back(event);
  }
  // 完成时按节点定位并摘链，不销毁操作内的事件。
  void delete_event(BlockingEvent& event) {
    event_list.erase(event_list_t::s_iterator_to(event));
  }
};

// 恢复操作可能同时等待多个对象，每个等待都需要独立的事件节点。
template <class T>
struct AggregateBlockingEvent {
  // 向恢复路径暴露统一接口，隐藏发起操作的具体类型。
  struct TriggerI {
  protected:
    // 容器把一个子事件的存续期与其触发器绑定。
    struct TriggerContainerI {
      // 借出本次等待的触发器供通用登记逻辑使用。
      virtual typename T::TriggerI& get_trigger() = 0;
      // 经基类释放时也要执行具体容器的摘除动作。
      virtual ~TriggerContainerI() = default;
    };
    // 每次等待独占一个容器，完成后自动销毁。
    using TriggerContainerIRef = std::unique_ptr<TriggerContainerI>;
    // 具体操作类型决定如何为新子事件构造触发器。
    virtual TriggerContainerIRef create_part_trigger() = 0;

  public:
    // 为每份异步结果分配单独记录，多个并发等待互不覆盖。
    template <class FutureT>
    auto maybe_record_blocking(FutureT&& fut,
			       typename T::Blocker& blocker) {
      // AggregateBlockingEvent is supposed to be used on relatively cold
      // paths (recovery), so we don't need to worry about the dynamic
      // polymothps / dynamic memory's overhead.
      // 即使传入结果已经就绪也先创建子事件容器。
      auto tcont = create_part_trigger();
      // 复用单事件流程，确保解除阻塞源关联先于释放子事件。
      return tcont->get_trigger().maybe_record_blocking(
	std::move(fut), blocker
      // 把容器移入最终回调，使成功和失败路径都能在等待结束后销毁它。
      ).finally([tcont=std::move(tcont)] {});
    }

    // 允许通过统一接口释放聚合触发器。
    virtual ~TriggerI() = default;
  };

  // 具体触发器保留聚合事件与操作的对应关系。
  template <class OpT>
  struct Trigger final : TriggerI {
    // 两个引用都由外层操作管理，创建子事件时再使用。
    Trigger(AggregateBlockingEvent& event, const OpT& op)
      : event(event), op(op) {}

    // 每个容器只管理聚合列表中的一个稳定节点。
    class TriggerContainer final : public TriggerI::TriggerContainerI {
      // 借用聚合事件以便结束时从原列表删除节点。
      AggregateBlockingEvent& event;
      // 保存本次插入位置，其他等待先结束也不改变它。
      typename std::list<T>::iterator iter;
      // 具体触发器绑定该节点和发起操作。
      typename T::template Trigger<OpT> trigger;

      // 以统一接口返回容器内的触发器，所有权仍留在容器。
      typename T::TriggerI &get_trigger() final {
	return trigger;
      }

    public:
      // 先创建子事件再构造引用它的触发器。
      TriggerContainer(AggregateBlockingEvent& _event, const OpT& op) :
	event(_event),
	// 从列表尾部插入，其他活跃子事件的地址保持稳定。
	iter(event.events.emplace(event.events.end())),
	trigger(*iter, op) {}

      // 最终回调释放容器时只清除本次等待的节点。
      ~TriggerContainer() final {
	event.events.erase(iter);
      }
    };

  protected:
    // 新容器接管新节点的清理职责，聚合触发器无需保存容器。
    typename TriggerI::TriggerContainerIRef create_part_trigger() final {
      return std::make_unique<TriggerContainer>(event, op);
    }

  private:
    // 所有子等待共享同一个聚合列表。
    AggregateBlockingEvent& event;
    // 新建子触发器时复用发起操作的引用。
    const OpT& op;
  };

private:
  // 链表保存各次尚未清理的事件，独立擦除不会挪动其他元素。
  std::list<T> events;
  // 只授权具体触发器管理内部事件列表。
  template <class OpT>
  friend class Trigger;
};

/**
 * Common base for all crimson-osd operations.  Mainly provides
 * an interface for registering ops in flight and dumping
 * diagnostic information.
 */
// 操作由侵入式引用计数保活，登记位置与实际持有者可以分别变化。
class Operation : public boost::intrusive_ref_counter<Operation> {
 public:
  // 操作编号用六十四位保存，跨分片移交时沿用原编号。
  using id_t = uint64_t;
  // 保留最大值表示独占阶段暂时没有持有者。
  static constexpr id_t NULL_ID = std::numeric_limits<uint64_t>::max();
  // 返回首次登记分配的编号，不能据此判断当前执行分片。
  id_t get_id() const {
    return id;
  }

  // 基类默认不触发可追踪操作专有的起始事件。
  static constexpr bool is_trackable = false;

  // 类型编号直接用于选择登记链表，必须落在注册表数组范围内。
  virtual unsigned get_type() const = 0;
  virtual const char *get_type_name() const = 0;
  virtual void print(std::ostream &) const = 0;

  void dump(ceph::Formatter *f) const;
  void dump_brief(ceph::Formatter *f) const;
  // 最后一个引用销毁派生操作时，成员钩子会自动脱离登记表。
  virtual ~Operation() = default;

 private:
  virtual void dump_detail(ceph::Formatter *f) const = 0;

  // 同一钩子只能挂在一个表中，跨分片前必须先从源表摘下。
  registry_hook_t registry_hook;

  // 构造后先置零，首次登记时才分配实际编号。
  id_t id = 0;
  // 由登记表写入新编号，单纯迁移不会再次调用。
  void set_id(id_t in_id) {
    id = in_id;
  }

  // 允许登记接口及其具体实现维护私有钩子和编号。
  friend class OperationRegistryI;
  template <size_t>
  friend class OperationRegistryT;
};
// 异步回调可持有此引用，使操作在调用栈退出后仍然存活。
using OperationRef = boost::intrusive_ptr<Operation>;

std::ostream &operator<<(std::ostream &, const Operation &op);

/// logs the dump of an operation that a shutdown is waiting for
void log_pending_operation(const Operation &op);

/**
 * Maintains a set of lists of all active ops.
 */
// 每个登记表跟踪本地操作，停止流程等全部类型的链表排空。
class OperationRegistryI {
  // 以操作内的成员钩子连接链表，链表自身不拥有操作。
  using op_list_member_option = boost::intrusive::member_hook<
    Operation,
    registry_hook_t,
    &Operation::registry_hook
    >;

  friend class Operation;
  // 低精度定时器在本分片轮询排空状态。
  seastar::timer<seastar::lowres_clock> shutdown_timer;
  // 停止调用者等待此承诺，由观察到全部列表为空的回调兑现。
  seastar::promise<> shutdown;

  /// a stop() still waiting names the operations it waits for after
  /// this long...
  // 首次等待五秒后才报告仍在途的操作。
  static constexpr std::chrono::seconds first_pending_report{5};
  /// ...and again at this interval
  // 此后每隔三十秒报告一次，报告周期与轮询周期不同。
  static constexpr std::chrono::seconds pending_report_interval{30};

protected:
  // 新操作由具体登记表选取链表并分配编号。
  virtual void do_register(Operation *op) = 0;
  // 只有所有类型都已排空才能结束等待。
  virtual bool registries_empty() const = 0;
  // 派生类先释放自身保留的操作引用，再进入轮询。
  virtual void do_stop() = 0;
  /// logs the operations still registered (up to a limit)
  virtual void log_pending_ops() const = 0;

public:
  // 自动摘链无需通知容器更新计数，因此关闭常数时间大小统计。
  using op_list = boost::intrusive::list<
    Operation,
    op_list_member_option,
    boost::intrusive::constant_time_size<false>>;

  // 在发起分片创建操作，返回持有对象寿命的引用。
  template <typename T, typename... Args>
  auto create_operation(Args&&... args) {
    // 先取得强引用，避免非持有式登记表成为唯一存放位置。
    boost::intrusive_ptr<T> op = new T(std::forward<Args>(args)...);
    // 登记完成后调用方才能读取有效编号。
    do_register(&*op);
    return op;
  }

  // 启动异步排空，等待期间登记表自身必须继续存活。
  seastar::future<> stop() {
    crimson::get_logger(ceph_subsys_osd).info("OperationRegistryI::{}", __func__);
    // OSD 的实现先释放历史请求引用，让相应操作可以自动摘链。
    do_stop();
    // 回调保留下次报告时间，每次轮询都重新检查实际链表。
    shutdown_timer.set_callback(
      [this,
       next_report = seastar::lowres_clock::now() + first_pending_report]()
      mutable {
      // 只以链表全空为完成条件，等待超时仅用于报告。
      if (registries_empty()) {
	// 兑现停止结果并取消周期定时器，避免下次回调重复兑现。
	shutdown.set_value();
	shutdown_timer.cancel();
	return;
      }
      // still waiting: name the operations it is waiting for
      // 仍有在途操作时按独立的报告周期限制日志频率。
      if (const auto now = seastar::lowres_clock::now(); now >= next_report) {
        log_pending_ops();
        // 从本次实际报告时间起计算下一轮，避免积压后连续报告。
        next_report = now + pending_report_interval;
      }
    });
    // 每一百毫秒检查一次，即使调用时已空也由定时回调完成。
    shutdown_timer.arm_periodic(
      std::chrono::milliseconds(100/*TODO: use option instead*/));
    // 向上层交出排空结果，启动定时器本身不代表停止完成。
    return shutdown.get_future();
  }
};


// 按操作类型分表，同一登记表的不同类型共用编号序列。
template <size_t NUM_REGISTRIES>
class OperationRegistryT : public OperationRegistryI {
  // 计数器在构造时按来源分片设置初值。
  Operation::id_t next_id = 0;
  // 数组下标对应具体操作的类型编号。
  std::array<
    op_list,
    NUM_REGISTRIES
  > registries;

protected:
  // 首次登记既要挂链也要分配新编号。
  void do_register(Operation *op) final {
    // 类型直接用于数组下标，这里没有运行时范围检查。
    const auto op_type = op->get_type();
    // 挂入本类型的在途链表，操作仍由调用方的引用保活。
    registries[op_type].push_back(*op);
    // 先递增再写入，首个操作使用构造初值加一。
    op->set_id(++next_id);
  }

  // 逐表检查，遇到任意非空链表就不能完成停止。
  bool registries_empty() const final {
    return std::all_of(registries.begin(),
		       registries.end(),
		       [](auto& opl) {
			 // 单表排空只检查是否还有节点，不依赖引用计数的具体数值。
			 return opl.empty();
		       });
  }

  void log_pending_ops() const final {
    LOG_PREFIX(OperationRegistryI::stop);
    constexpr size_t max_logged = 32;
    size_t total = 0;
    for (const auto& opl : registries) {
      total += std::distance(opl.begin(), opl.end());
    }
    SUBWARN(osd, "still waiting for {} operations", total);
    size_t logged = 0;
    for (const auto& opl : registries) {
      for (const auto& op : opl) {
        if (logged++ == max_logged) {
          return;
        }
        log_pending_operation(op);
      }
    }
  }

protected:
  // 用当前分片号初始化计数起点，移位宽度取决于此处未限定的 id_t。
  OperationRegistryT(core_id_t core)
    // Use core to initialize upper 8 bits of counters to ensure that
    // ids generated by different cores are disjoint
    : next_id(static_cast<id_t>(core) <<
	      (std::numeric_limits<id_t>::digits - 8))
  {}

  // 只读访问固定类型的列表，越界索引在编译期拒绝。
  template <size_t REGISTRY_INDEX>
  const op_list& get_registry() const {
    static_assert(
      REGISTRY_INDEX < std::tuple_size<decltype(registries)>::value);
    return registries[REGISTRY_INDEX];
  }

  // 可写访问同样校验索引，供派生类维护历史请求等列表。
  template <size_t REGISTRY_INDEX>
  op_list& get_registry() {
    static_assert(
      REGISTRY_INDEX < std::tuple_size<decltype(registries)>::value);
    return registries[REGISTRY_INDEX];
  }

public:
  /// Iterate over live ops
  // 对本登记表中的存活操作逐一同步调用访问函数。
  template <typename F>
  void for_each_op(F &&f) const {
    // 先按类型再按链表顺序遍历，不能据此推断跨类型的到达顺序。
    for (const auto &registry: registries) {
      for (const auto &op: registry) {
	// 回调只借用当前操作，遍历期间须避免使迭代器失效。
	std::invoke(f, op);
      }
    }
  }

  /// Removes op from registry
  // 跨分片移交前从源表摘链，移动中的强引用继续保活操作。
  void remove_from_registry(Operation &op) {
    const auto op_type = op.get_type();
    // 通过嵌入钩子定位节点，调用方须确保它确实在本表。
    registries[op_type].erase(op_list::s_iterator_to(op));
  }

  /// Adds op to registry
  // 目标分片接管已经编号的操作，跳过首次登记的编号分配。
  void add_to_registry(Operation &op) {
    const auto op_type = op.get_type();
    // 复用已从源表摘下的钩子，保持原操作编号。
    registries[op_type].push_back(op);
  }
};

// 每个阶段返回一个退出屏障，将等待轮次和最终释放资源分开。
class PipelineExitBarrierI {
public:
  // 只有一个所有者负责最终释放，切换阶段时转移所有权。
  using Ref = std::unique_ptr<PipelineExitBarrierI>;

  /// Waits for exit barrier
  // 空结果表示无需异步等待，有值时须等其完成才能销毁屏障。
  virtual std::optional<seastar::future<>> wait() = 0;

  /// Releases pipeline resources.
  /// If wait() has been called,
  /// must release after the wait future is resolved.
  // 具体阶段在析构中释放资源，调用过 wait 后不能提前销毁。
  virtual ~PipelineExitBarrierI() {}
};

// 流水线阶段同时可作为阻塞源，调试构建记录创建分片供进入和退出时核对。
template <class T>
class PipelineStageIT : public BlockerT<T> {
public:
#ifndef NDEBUG
  const core_id_t core = seastar::this_shard_id();
#endif
};

// 一次流水线执行持有一个句柄，跨阶段时旧屏障随进入流程一起移交。
class PipelineHandle {
  // 当前阶段的唯一退出凭据，首次进入或完成移交后可为空。
  PipelineExitBarrierI::Ref barrier;

  // 未持有阶段时无需等待，否则由具体阶段决定退出条件。
  std::optional<seastar::future<>> wait_barrier() {
    return barrier ? barrier->wait() : std::nullopt;
  }

  // 前一阶段已满足退出条件，此时仍保留旧屏障以约束后继的进入顺序。
  template <typename OpT, typename T>
  std::optional<seastar::future<>>
  do_enter_maybe_sync(
      T &stage,
      typename T::BlockingEvent::template Trigger<OpT>&& t,
      PipelineExitBarrierI::Ref&& moved_barrier) {
    // 旧屏障必须已经移出成员，防止新旧资源在同一位置被覆盖。
    assert(!barrier);
    // 独占阶段须异步获取锁，进入成功后才能安装新屏障。
    if constexpr (!T::is_enter_sync) {
      // 先发起进入，再根据结果是否就绪登记本次阻塞。
      auto fut = t.maybe_record_blocking(stage.enter(t), stage);
      return std::move(fut
      // 捕获旧屏障直到新阶段进入结束，失败时闭包销毁也会释放旧资源。
      ).then([this, t=std::move(t),
              moved_barrier=std::move(moved_barrier)](auto &&barrier_ref) {
        // destruct moved_barrier and unlock after entered
        // 等待期间不能再用同一把句柄并发进入其他阶段。
        assert(!barrier);
        // 把新阶段的释放责任交给句柄，旧屏障由当前回调持有至结束。
        barrier = std::move(barrier_ref);
        return seastar::now();
      });
    } else {
      // 同步阶段先登记进入顺序，无需等待阶段内工作结束。
      auto barrier_ref = stage.enter(t);
      // destruct moved_barrier and unlock after entered
      // 新屏障安装后，旧屏障随外层持有者退出作用域而释放。
      barrier = std::move(barrier_ref);
      // 空结果向调用方表明这条进入路径未产生异步等待。
      return std::nullopt;
    }
  }

  // 切换阶段前先取得旧阶段的退出条件，再把旧屏障交给后续流程。
  template <typename OpT, typename T>
  std::optional<seastar::future<>>
  enter_maybe_sync(T &stage, typename T::BlockingEvent::template Trigger<OpT>&& t) {
    // 阶段的锁和等待队列属于创建它的分片，不能直接带到另一核操作。
    assert(stage.core == seastar::this_shard_id());
    // 必须先取等待结果，再移走持有该结果的屏障。
    auto wait_fut = wait_barrier();
    // 将释放责任从成员转到局部变量，后续可继续移入回调。
    auto moved_barrier = std::move(barrier);
    barrier.reset();
    // 有退出 future 时，即使新阶段能同步进入，也要先串接旧阶段的等待。
    if (wait_fut.has_value()) {
      return wait_fut.value(
      // 回调借用句柄和目标阶段，二者都需存活到进入流程结束。
      ).then([this, &stage, t=std::move(t),
              moved_barrier=std::move(moved_barrier)]() mutable {
        // 等轮到本操作离开旧阶段后才能尝试进入目标阶段。
        auto ret = do_enter_maybe_sync<OpT, T>(
            stage, std::move(t), std::move(moved_barrier));
        // 异步进入要把拿锁结果继续交给外层等待者。
        if constexpr (!T::is_enter_sync) {
          return std::move(ret.value());
        } else {
          // 同步进入应已安装屏障，在异步回调中用就绪结果表示成功。
          assert(ret == std::nullopt);
          return seastar::now();
        }
      });
    } else {
      // 无需等待旧阶段时直接尝试进入，保留目标阶段的同步返回能力。
      return do_enter_maybe_sync<OpT, T>(
          stage, std::move(t), std::move(moved_barrier));
    }
  }

public:
  // 空句柄尚未占用任何阶段。
  PipelineHandle() = default;

  // 禁止复制退出凭据，避免同一次进入出现两个释放者。
  PipelineHandle(const PipelineHandle&) = delete;
  // 移动构造连同尚未释放的阶段一起接管。
  PipelineHandle(PipelineHandle&&) = default;
  // 赋值同样不能复制屏障所有权。
  PipelineHandle &operator=(const PipelineHandle&) = delete;
  // 移动赋值会释放目标原有的屏障，调用方须先满足其退出约束。
  PipelineHandle &operator=(PipelineHandle&&) = default;

  /**
   * Returns a future which unblocks when the handle has entered the passed
   * OrderedPipelinePhase.  If already in a phase, enter will also release
   * that phase after placing itself in the queue for the next one to preserve
   * ordering.
   */
  // 统一向异步调用方返回进入结果，完成只表示已进入目标阶段。
  template <typename OpT, typename T>
  seastar::future<>
  enter(T &stage, typename T::BlockingEvent::template Trigger<OpT>&& t) {
    // 将触发器移交给实际切换流程，用于关联等待事件。
    auto ret = enter_maybe_sync<OpT, T>(stage, std::move(t));
    // 旧阶段等待或新阶段异步拿锁都会产生需向上传递的结果。
    if (ret.has_value()) {
      return std::move(ret.value());
    } else {
      // 两步均同步完成时无需再调度等待。
      return seastar::now();
    }
  }

  /**
   * Synchronously leaves the previous stage and enters the next stage.
   * Required for the use case which needs ordering upon entering an
   * ordered concurrent phase.
   */
  // 需要立刻排定顺序的调用点要求整个切换过程都能同步完成。
  template <typename OpT, typename T>
  void
  enter_sync(T &stage, typename T::BlockingEvent::template Trigger<OpT>&& t) {
    // 编译期排除必须等待进入锁的阶段。
    static_assert(T::is_enter_sync);
    // 即便新阶段支持同步进入，前一阶段也可能还有退出条件。
    auto ret = enter_maybe_sync<OpT, T>(stage, std::move(t));
    // Expect that barrier->wait() (leaving the previous stage)
    // also returns nullopt, see enter_maybe_sync() above
    // 运行时确认旧阶段也没有返回等待结果，不能丢下未完成的切换。
    ceph_assert(!ret.has_value());
  }

  /**
   * Completes pending exit barrier without entering a new one.
   */
  // 正常收尾等待最后一个阶段允许退出，不再申请下一阶段。
  seastar::future<> complete() {
    // 若为有序并发阶段，取出进入时就已排队的锁请求。
    auto ret = wait_barrier();
    // 先移出退出凭据，后续再次完成空句柄时不会重复等待。
    auto moved_barrier = std::move(barrier);
    barrier.reset();
    // 有退出结果时必须连同屏障一起保留到等待结束。
    if (ret) {
      return std::move(ret.value()
      // 空回调通过捕获维持屏障寿命，回调释放时才执行对应解锁。
      ).then([moved_barrier=std::move(moved_barrier)] {
        // destruct moved_barrier and unlock after wait()
      });
    } else {
      // 没有待等的屏障时直接完成，局部凭据随作用域结束释放。
      return seastar::now();
    }
  }

  /**
   * Exits current phase, skips exit barrier, should only be used for op
   * failure.  Permitting the handle to be destructed as the same effect.
   */
  // 失败时直接放弃当前屏障，尚在排队的并发阶段由其析构路径延后解锁。
  void exit() {
    barrier.reset();
  }

};

/**
 * Ensures that at most one op may consider itself in the phase at a time.
 * Ops will see enter() unblock in the order in which they tried to enter
 * the phase.  entering (though not necessarily waiting for the future to
 * resolve) a new phase prior to exiting the previous one will ensure that
 * the op ordering is preserved.
 */
// 独占阶段把等待放在入口，同一实例中同时只有一个操作能执行阶段内工作。
template <class T>
class OrderedExclusivePhaseT : public PipelineStageIT<T> {
  void dump_detail(ceph::Formatter *f) const final {
    f->dump_unsigned("waiting", waiting);
    if (held_by != Operation::NULL_ID) {
      f->dump_unsigned("held_by_operation_id", held_by);
    }
  }

  // 取得独占锁后创建退出凭据，销毁时归还该阶段的锁。
  class ExitBarrier final : public PipelineExitBarrierI {
    // 借用加锁的具体阶段，阶段需活到凭据销毁。
    OrderedExclusivePhaseT *phase;
    // 保存持锁操作编号，用于退出时核对释放者。
    Operation::id_t op_id;
  public:
    // 将这次授予的锁和操作编号绑定，后续无需借用操作本身。
    ExitBarrier(OrderedExclusivePhaseT &phase, Operation::id_t id)
      : phase(&phase), op_id(id) {}

    // 进入前已取得独占权，退出时无需再次排队。
    std::optional<seastar::future<>> wait() final {
      return std::nullopt;
    }

    // 析构是实际解锁点，单独调用 wait 不会释放锁。
    ~ExitBarrier() final {
      assert(phase);
      // 调试构建检查归还锁的分片与创建阶段的分片一致。
      assert(phase->core == seastar::this_shard_id());
      // 使用进入时保存的编号释放对应阶段。
      phase->exit(op_id);
    }
  };

  // 先清理旧持有者再解锁，下一位获锁者才可登记自己的编号。
  void exit(Operation::id_t op_id) {
    // 清除时同时校验这次释放对应当前持有者。
    clear_held_by(op_id);
    // 允许同阶段排队的后继操作获取独占权。
    mutex.unlock();
  }

public:
  // 入口返回异步结果，即使本次锁可立即取得也走同一接口。
  static constexpr bool is_enter_sync = false;

  // 使用互斥锁的独占模式串行化同一阶段的操作。
  template <class TriggerT>
  seastar::future<PipelineExitBarrierI::Ref> enter(TriggerT& t) {
    // 先登记申请，再排队，已获锁的持有者不计入等待数。
    waiting++;
    // 回调只捕获操作编号，排队期间不用保留对临时触发器的引用。
    return mutex.lock().then([this, op_id=t.get_op().get_id()] {
      // 每次成功获锁都必须对应一次尚未扣除的申请。
      ceph_assert_always(waiting > 0);
      // 从等待状态转为持锁状态后才交出退出凭据。
      --waiting;
      // 登记当前持有者，后续释放须使用同一编号。
      set_held_by(op_id);
      // 将解锁责任移交给调用方持有的屏障。
      return PipelineExitBarrierI::Ref(new ExitBarrier{*this, op_id});
    });
  }

private:
  // 新持有者只能在上一位清空编号后登记。
  void set_held_by(Operation::id_t id) {
    // 即使关闭普通调试断言，也要检查不存在第二个持有者。
    ceph_assert_always(held_by == Operation::NULL_ID);
    held_by = id;
  }

  // 释放前确认编号匹配，避免一个操作替另一个操作解锁。
  void clear_held_by(Operation::id_t id) {
    ceph_assert_always(held_by == id);
    // 恢复空闲标记后才能让下一次加锁完成。
    held_by = Operation::NULL_ID;
  }

  // 统计已申请但尚未进入成功回调的操作数。
  unsigned waiting = 0;
  // 每个阶段实例各有一把锁，仅使用独占接口，不串行化其他实例。
  seastar::shared_mutex mutex;
  // 最大编号作为空闲标记，持锁期间保存实际操作编号。
  Operation::id_t held_by = Operation::NULL_ID;
};

/**
 * Permits multiple ops to inhabit the stage concurrently, but ensures that
 * they will proceed to the next stage in the order in which they called
 * enter.
 */
// 并发阶段在进入时排定退出次序，各操作无需等前驱离开就能开始工作。
template <class T>
class OrderedConcurrentPhaseT : public PipelineStageIT<T> {
private:
  void dump_detail(ceph::Formatter *f) const final {}

  // 屏障持有进入时发起的锁请求，直到调用方准备进入下一阶段。
  template <class TriggerT>
  class ExitBarrier final : public PipelineExitBarrierI {
    // 借用原阶段，延迟解锁的回调也要访问其互斥锁。
    OrderedConcurrentPhaseT *phase;
    // 有值表示尚未取走锁请求，不能据此判断锁是否已就绪。
    std::optional<seastar::future<>> barrier;
    // 复制触发器以便稍后记录退出等待，所引用的事件和操作仍由外层保活。
    TriggerT trigger;
  public:
    // 将阶段、锁请求和本次操作的事件关联到同一屏障。
    ExitBarrier(
      OrderedConcurrentPhaseT &phase,
      seastar::future<> &&barrier,
      TriggerT& trigger) : phase(&phase), barrier(std::move(barrier)), trigger(trigger) {}

    // 退出时只允许取走一次锁请求，拿到锁才轮到本操作继续。
    std::optional<seastar::future<>> wait() final {
      assert(phase);
      // 已取走的结果不能再次等待。
      assert(barrier);
      // 移出原先排队的 future，避免在退出时重新排队改变次序。
      auto ret = std::move(*barrier);
      // 清空槽位使析构路径知道等待责任已交给调用方。
      barrier = std::nullopt;
      // 若前驱尚未释放则记录退出等待起点，并返回同一份拿锁结果。
      return trigger.maybe_record_exit_barrier(std::move(ret));
    }

    // 根据等待结果是否已被取走选择解锁时机。
    ~ExitBarrier() final {
      assert(phase);
      // 锁请求只能在所属分片完成交接。
      assert(phase->core == seastar::this_shard_id());
      // 未调用 wait 就放弃阶段时，先前的排队请求仍然存在。
      if (barrier) {
        // wait() hasn't been called

        // FIXME: should not discard future,
        // it's discouraged by seastar and may cause shutdown issues.
        // 将解锁接到原锁请求之后，析构本身不等待这个后续任务。
        std::ignore = std::move(*barrier
        ).then([phase=this->phase] {
          // 必须等到实际获得锁才能归还，否则会误放前驱的锁。
          phase->mutex.unlock();
        });
      } else {
        // wait() has been called, must unlock
        // after the wait() future is resolved.
        // 已取走结果的路径依赖外层等到获锁才销毁屏障，此时可直接解锁。
        phase->mutex.unlock();
      }
    }
  };

public:
  // 同步进入只要求当场发起排队，不要求立即轮到退出。
  static constexpr bool is_enter_sync = true;

  // 阶段内的异步工作可重叠，下一阶段的进入顺序由这里的拿锁顺序决定。
  template <class TriggerT>
  PipelineExitBarrierI::Ref enter(TriggerT& t) {
    // 立即发起独占锁请求，把尚未等待的结果放入屏障返回。
    return std::make_unique<ExitBarrier<TriggerT>>(*this, mutex.lock(), t);
  }

private:
  // 互斥锁约束各操作离开的次序，不包围整个阶段的业务执行。
  seastar::shared_mutex mutex;
};

/**
 * Imposes no ordering or exclusivity at all.  Ops enter without constraint and
 * may exit in any order.  Useful mainly for informational purposes between
 * stages with constraints.
 */
// 无序阶段不限制同时进入的数量，也不规定离开顺序。
template <class T>
class UnorderedStageT : public PipelineStageIT<T> {
  void dump_detail(ceph::Formatter *f) const final {}

  // 使用空屏障适配统一的阶段切换接口。
  class ExitBarrier final : public PipelineExitBarrierI {
  public:
    // 构造时无需持有锁或排队结果。
    ExitBarrier() = default;

    // 离开时没有前驱需要等待。
    std::optional<seastar::future<>> wait() final {
      return std::nullopt;
    }

    // 空屏障销毁时不用唤醒其他操作。
    ~ExitBarrier() final {}
  };

public:
  // 目标阶段自身可同步进入，旧阶段的退出要求仍由句柄检查。
  static constexpr bool is_enter_sync = true;

  // 进入只创建统一接口所需的凭据，不触发锁等待。
  template <class TriggerT>
  PipelineExitBarrierI::Ref enter(TriggerT&) {
    return std::make_unique<ExitBarrier>();
  }
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::Operation> : fmt::ostream_formatter {};
#endif
