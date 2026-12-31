// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#ifdef _ASSERT_H
#define NEED_ASSERT_H
#pragma push_macro("_ASSERT_H")
#endif

#include <boost/asio/coroutine.hpp>
#include <boost/intrusive_ptr.hpp>

#ifdef NEED_ASSERT_H
#pragma pop_macro("_ASSERT_H")
#endif

#include "include/utime.h"
#include "common/RefCountedObj.h"
#include "common/debug.h"
#include "common/Timer.h"
#include "common/admin_socket.h"

#include "rgw_common.h"
#include "rgw_http_client_types.h"

#include <boost/asio/coroutine.hpp>

#include <atomic>

// 默认最多容纳一百个实际输入输出等待，定时等待另计。
#define RGW_ASYNC_OPS_MGR_WINDOW 100

class RGWCoroutinesStack;
class RGWCoroutinesManager;
class RGWAioCompletionNotifier;

// 汇集异步回调和定时事件，让调度循环在自己的线程恢复协程。
class RGWCompletionManager : public RefCountedObject {
  friend class RGWCoroutinesManager;

  // 定时器借用的网关上下文。
  CephContext *cct;

  // 队列只传送恢复所需的标识和目标，操作结果仍由请求持有。
  struct io_completion {
    // 编号与通道掩码共同描述到达的事件。
    rgw_io_id io_id;
    // 调度路径传入栈地址，此处不增加栈引用。
    void *user_info;
  };
  // 按到达次序保存尚未被调度循环领取的事件。
  std::list<io_completion> complete_reqs;
  // 用于查询重复标识，当前入队实现没有同步插入集合项。
  std::set<rgw_io_id> complete_reqs_set;
  // 侵入式指针使登记期间的通知器保持存活。
  using NotifierRef = boost::intrusive_ptr<RGWAioCompletionNotifier>;
  // 关闭时逐一撤销仍登记的回调资格。
  std::set<NotifierRef> cns;

  // 同步通知器集合、完成队列和定时登记，定时回调也使用此锁。
  ceph::mutex lock = ceph::make_mutex("RGWCompletionManager::lock");
  // 队列入项和关闭都会通知阻塞消费者复查条件。
  ceph::condition_variable cond;

  // 到期后在上述锁内按键唤醒登记项。
  SafeTimer timer;

  // 空队列上的阻塞读取见到关闭标志后返回取消。
  std::atomic<bool> going_down = { false };

  // 从唤醒键映射到完成记录的用户指针，栈等待时二者均为栈地址。
  std::map<void *, void *> waiters;

  // 定时器持有的回调只保存管理器和查找键。
  class WaitContext;

protected:
  // 持锁消费当前登记，键不存在时无动作。
  void _wakeup(void *opaque);
  // 持锁摘除可选通知器并发布完成事件。
  void _complete(RGWAioCompletionNotifier *cn, const rgw_io_id& io_id, void *user_info);
public:
  // 构造时以队列锁初始化并启动定时器。
  explicit RGWCompletionManager(CephContext *_cct);
  // 销毁前取消剩余事件并停止定时器。
  virtual ~RGWCompletionManager() override;

  // 供外部线程加锁投递，直接事件允许通知器为空。
  void complete(RGWAioCompletionNotifier *cn, const rgw_io_id& io_id, void *user_info);
  // 阻塞取队首，关闭且无可取记录时返回取消错误。
  int get_next(io_completion *io);
  // 仅尝试一次，空队列返回假且不填写输出。
  bool try_get_next(io_completion *io);

  // 禁用仍登记的回调并通知等待线程退出。
  void go_down();

  /*
   * wait for interval length to complete user_info
   */
  // 以唯一在表键登记相对延时和到期时应交回的目标。
  void wait_interval(void *opaque, const utime_t& interval, void *user_info);
  // 按同一键提前投递完成，不取消已经安装的定时事件。
  void wakeup(void *opaque);

  // 保存通知器引用供关闭时撤销。
  void register_completion_notifier(RGWAioCompletionNotifier *cn);
  // 移除集合持有的引用，回调本身另有生命周期。
  void unregister_completion_notifier(RGWAioCompletionNotifier *cn);
};

/* a single use librados aio completion notifier that hooks into the RGWCompletionManager */
// 将一次 librados 完成转换成调度事件，关闭可阻止尚未领取的投递。
class RGWAioCompletionNotifier : public RefCountedObject {
  // 具体请求借此对象提交操作并读取实际结果。
  librados::AioCompletion *c;
  // 回调取得投递资格后临时增持管理器引用。
  RGWCompletionManager *completion_mgr;
  // 创建通知器时分配的操作编号和通道位。
  rgw_io_id io_id;
  // 原样交回调度器的目标栈地址。
  void *user_data;
  // 串行化回调领取、关闭撤销和析构对注册状态的访问。
  ceph::mutex lock = ceph::make_mutex("RGWAioCompletionNotifier");
  // 为真时仍允许一次回调领取投递资格。
  bool registered;

public:
  // 创建完成对象并安装回调，加入管理器集合由工厂负责。
  RGWAioCompletionNotifier(RGWCompletionManager *_mgr, const rgw_io_id& _io_id, void *_user_data);
  // 释放 librados 资源，并在仍登记时请求管理器摘除。
  virtual ~RGWAioCompletionNotifier() override {
    // 放下通知器持有的完成对象引用。
    c->release();
    // 在通知器锁内决定是否需要访问管理器。
    lock.lock();
    bool need_unregister = registered;
    // 需要跨锁访问时先保住管理器生命周期。
    if (registered) {
      completion_mgr->get();
    }
    // 先撤销资格再解锁，避免拿着通知器锁反向获取管理器锁。
    registered = false;
    lock.unlock();
    // 仅仍有登记时才执行集合摘除并放下临时引用。
    if (need_unregister) {
      completion_mgr->unregister_completion_notifier(this);
      completion_mgr->put();
    }
  }

  // 返回借用的完成对象供异步提交及结果读取。
  librados::AioCompletion *completion() {
    return c;
  }

  // 管理器关闭时只撤销资格，迟到回调仍需释放自身引用。
  void unregister() {
    // 与回调争用同一把锁决定哪一方先改变注册状态。
    std::lock_guard l{lock};
    // 已经撤销或已经领取的通知无需再次处理。
    if (!registered) {
      return;
    }
    registered = false;
  }

  // 一次性回调先决定能否投递，再在锁外接触完成队列。
  void cb() {
    lock.lock();
    // 已被关闭路径撤销时跳过入队。
    if (!registered) {
      // 先释放锁再放下回调引用，最后一次释放可能触发析构。
      lock.unlock();
      put();
      return;
    }
    // 在撤销本次资格之前临时持有管理器。
    completion_mgr->get();
    registered = false;
    // 关闭路径按管理器锁再通知器锁的顺序进入，此处先解锁以免反向嵌套。
    lock.unlock();
    // 交出标识和目标后，完成队列负责唤醒调度线程。
    completion_mgr->complete(this, io_id, user_data);
    // 投递完毕先释放管理器，再释放回调自身的引用。
    completion_mgr->put();
    put();
  }
};

// completion notifier with opaque payload (ie a reference-counted pointer)
// 让额外资源随通知器存活，适用于异步期间需保留的引用。
template <typename T>
class RGWAioCompletionNotifierWith : public RGWAioCompletionNotifier {
  // 载荷由通知器按值持有，析构时一起释放。
  T value;
public:
  // 将载荷移动进成员，完成投递仍走基类回调。
  RGWAioCompletionNotifierWith(RGWCompletionManager *mgr,
                               const rgw_io_id& io_id, void *user_data,
                               T value)
    : RGWAioCompletionNotifier(mgr, io_id, user_data), value(std::move(value))
  {}
};

// 每轮运行共享的调度环境，包含当前活动目标和就绪队列。
struct RGWCoroutinesEnv {
  // 对应管理器活动栈表中的一次运行。
  uint64_t run_context;
  // 派生栈和获取完成队列时使用的调度器。
  RGWCoroutinesManager *manager;
  // 借用运行函数的局部队列，调度时追加到尾部。
  std::list<RGWCoroutinesStack *> *scheduled_stacks;
  // 每次推进前更新为即将执行的栈。
  RGWCoroutinesStack *stack;

  // 运行上下文建立前各指针均未绑定。
  RGWCoroutinesEnv() : run_context(0), manager(NULL), scheduled_stacks(NULL), stack(NULL) {}
};

// 帧的运行状态独立于业务返回码，两个终态都触发退栈。
enum RGWCoroutineState {
  // 失败时另以返回码保存具体原因。
  RGWCoroutine_Error = -2,
  // 正常结束后把控制权交还调用帧。
  RGWCoroutine_Done  = -1,
  // 让出但尚未结束时继续保持运行态。
  RGWCoroutine_Run   =  0,
};

// 跟踪由帧或整个栈负责回收的子任务。
struct rgw_spawned_stacks {
  // 每个条目对应一份尚未释放的收集引用。
  std::vector<RGWCoroutinesStack *> entries;

  // 新的收集者初始没有待回收子栈。
  rgw_spawned_stacks() {}

  // 只记录地址，额外引用由派生路径取得。
  void add_pending(RGWCoroutinesStack *s) {
    entries.push_back(s);
  }

  // 退栈时把待收集责任转交给上一帧或整个栈。
  void inherit(rgw_spawned_stacks *source) {
    // 按原登记次序追加，不重复增加引用。
    for (auto* entry : source->entries) {
      add_pending(entry);
    }
    // 移交后清空来源，避免析构时重复释放。
    source->entries.clear();
  }
};



// 一个调用帧保存可恢复位置、返回码及自己派生的子任务。
class RGWCoroutine : public RefCountedObject, public boost::asio::coroutine {
  friend class RGWCoroutinesStack;

  struct StatusItem {
    utime_t timestamp;
    std::string status;

    StatusItem(utime_t& t, const std::string& s) : timestamp(t), status(s) {}

    void dump(Formatter *f) const;
  };

#define MAX_COROUTINE_HISTORY 10

  struct Status {
    CephContext *cct;
    ceph::shared_mutex lock =
      ceph::make_shared_mutex("RGWCoroutine::Status::lock");
    int max_history;

    utime_t timestamp;
    std::stringstream status;

    explicit Status(CephContext *_cct) : cct(_cct), max_history(MAX_COROUTINE_HISTORY) {}

    std::deque<StatusItem> history;

    std::stringstream& set_status();
  } status;

  std::stringstream description;

protected:
  // 让出宏用成员记录表达式结果，恢复时据此决定是否再试。
  bool _yield_ret;

  // 子任务收集拥有独立恢复状态，可嵌套在主协程的让出流程中。
  struct {
    // 保存收集循环的暂停位置。
    boost::asio::coroutine cr;
    // 过滤回调首次返回负值后阻止再次调用。
    bool should_exit{false};
    // 保留过滤回调要求父协程返回的错误。
    int ret{0};

    // 每次开始新的收集过程前清除前一轮的恢复点和错误。
    void init() {
      cr = boost::asio::coroutine();
      should_exit = false;
      ret = 0;
    }
  } drain_status;

  // 派生请求使用的网关上下文。
  CephContext *cct;

  // 首次执行时由承载当前帧的栈绑定。
  RGWCoroutinesStack *stack;
  // 接收同栈调用结果，也保存本帧终态的返回值。
  int retcode;
  // 仅进入成功或错误终态后才可卸下当前帧。
  int state;

  // 保存尚待本帧收集或向调用者移交的子栈。
  rgw_spawned_stacks spawned;

  std::stringstream error_stream;

  // 同时设置终态和返回值，使调度判断与上层取值对应。
  int set_state(int s, int ret = 0) {
    retcode = ret;
    state = s;
    return ret;
  }
  // 将具体错误保留下来并结束本帧。
  int set_cr_error(int ret) {
    return set_state(RGWCoroutine_Error, ret);
  }
  // 以零返回码正常结束当前帧。
  int set_cr_done() {
    return set_state(RGWCoroutine_Done, 0);
  }
  // 阻塞标志属于整个栈，未绑定栈时不做修改。
  void set_io_blocked(bool flag);

  void reset_description() {
    description.str(std::string());
  }

  std::stringstream& set_description() {
    return description;
  }
  std::stringstream& set_status() {
    return status.set_status();
  }

  std::stringstream& set_status(const std::string& s) {
    std::stringstream& status = set_status();
    status << s;
    return status;
  }

  // 栈通过包装入口推进一次，默认转发到派生实现。
  virtual int operate_wrapper(const DoutPrefixProvider *dpp) {
    return operate(dpp);
  }
public:
  // 构造时帧可运行但尚未绑定栈。
  RGWCoroutine(CephContext *_cct) : status(_cct), _yield_ret(false), cct(_cct), stack(NULL), retcode(0), state(RGWCoroutine_Run) {}
  // 若待收集子栈未被移交，析构时释放其引用。
  virtual ~RGWCoroutine() override;

  // 派生实现运行到下一次让出或终态，未结束时不能返回负值。
  virtual int operate(const DoutPrefixProvider *dpp) = 0;

  // 正常结束和失败都会触发退栈。
  bool is_done() { return (state == RGWCoroutine_Done || state == RGWCoroutine_Error); }
  // 仅错误终态使栈记录失败标志。
  bool is_error() { return (state == RGWCoroutine_Error); }

  std::stringstream& log_error() { return error_stream; }
  std::string error_str() {
    return error_stream.str();
  }

  // 被调帧退栈时写回结果，不改变调用者的运行态。
  void set_retcode(int r) {
    retcode = r;
  }

  // 供调用帧或单栈运行入口读取已保存的结果。
  int get_ret_status() {
    return retcode;
  }

  // 在原栈压入被调帧，传空指针则将结果置零。
  void call(RGWCoroutine *op); /* call at the same stack we're in */
  // 派生独立子栈，等待参数为真时阻塞本栈直到该依赖解除。
  RGWCoroutinesStack *spawn(RGWCoroutine *op, bool wait); /* execute on a different stack */
  // 批量回收至首个错误，返回真表示错误后还有未扫描的条目。
  bool collect(int *ret, RGWCoroutinesStack *skip_stack, uint64_t *stack_id = nullptr); /* returns true if needs to be called again */
  // 找到并回收一项才返回真，输出地址不附带新引用。
  bool collect_next(int *ret, RGWCoroutinesStack **collected_stack = NULL); /* returns true if found a stack to collect */

  // 登记可提前唤醒的相对时间等待。
  int wait(const utime_t& interval);
  // 收集到不超过指定数量，可跳过特定子栈，达到阈值才返回真。
  bool drain_children(int num_cr_left,
                      RGWCoroutinesStack *skip_stack = nullptr,
                      std::optional<std::function<void(uint64_t stack_id, int ret)> > cb = std::nullopt); /* returns true if needed to be called again,
                                                                                                             cb will be called on completion of every
                                                                                                             completion. */
  // 回调可用负值要求退出，外层宏在收集结束后传播该错误。
  bool drain_children(int num_cr_left,
                      std::optional<std::function<int(uint64_t stack_id, int ret)> > cb); /* returns true if needed to be called again,
                                                                                             cb will be called on every completion, can filter errors.
                                                                                             A negative return value from cb means that current cr
                                                                                             will need to exit */
  // 按当前栈的登记键尝试结束定时等待。
  void wakeup();
  // 解除原有休眠时触发排队，区别于定时唤醒。
  void set_sleeping(bool flag); /* put in sleep, or wakeup from sleep */

  // 包含已经完成但尚未收集的子栈。
  size_t num_spawned() {
    return spawned.entries.size();
  }

  // 有子栈且全部未完成时才登记等待任一子栈。
  void wait_for_child();

  virtual std::string to_str() const;

  // 返回当前承载栈，首次执行前可能为空。
  RGWCoroutinesStack *get_stack() const {
    return stack;
  }

  // 仅在绑定栈之后借用本次运行环境。
  RGWCoroutinesEnv *get_env() const;

  void dump(Formatter *f) const;

  // 提交前设置异步提供者的目标栈并请求分配默认编号。
  void init_new_io(RGWIOProvider *io_provider); /* only links the default io id */

  // 默认等待使用负编号，可由任意到达的事件解除。
  int io_block(int ret = 0) {
    return io_block(ret, -1);
  }
  // 指定编号而不限制通道，未挂起时返回零。
  int io_block(int ret, int64_t io_id);
  // 先消费缓存命中，未命中时才记录阻塞目标。
  int io_block(int ret, const rgw_io_id& io_id);
  // 无显式标识时投递默认构造的零编号事件。
  void io_complete() {
    io_complete(rgw_io_id{});
  }
  // 把指定标识交给所属栈，由调度器决定何时恢复。
  void io_complete(const rgw_io_id& io_id);
};

std::ostream& operator<<(std::ostream& out, const RGWCoroutine& cr);

// 每次求值都让出一次，恢复后检查保存在帧中的布尔结果。
#define yield_until_true(x)     \
do {                            \
  do {                          \
    yield _yield_ret = x;       \
  } while (!_yield_ret);        \
  _yield_ret = false;           \
} while (0)

// 清除旧收集状态并等到没有待收集子栈。
#define drain_all() \
  drain_status.init(); \
  yield_until_true(drain_children(0))

// 允许最多留下指定数量的子栈。
#define drain_all_but(n) \
  drain_status.init(); \
  yield_until_true(drain_children(n))

// 保留指定栈并以一个剩余条目为停止阈值。
#define drain_all_but_stack(stack) \
  drain_status.init(); \
  yield_until_true(drain_children(1, stack))

// 收集其他子栈时把批次结果交给观察回调。
#define drain_all_but_stack_cb(stack, cb) \
  drain_status.init(); \
  yield_until_true(drain_children(1, stack, cb))

// 收集结束后检查回调保存的退出请求并传播错误。
#define drain_with_cb(n, cb) \
  drain_status.init(); \
  yield_until_true(drain_children(n, cb)); \
  if (drain_status.should_exit) { \
    return set_cr_error(drain_status.ret); \
  }

// 使用可筛选错误的回调收集全部子栈。
#define drain_all_cb(cb) \
  drain_with_cb(0, cb)

// 先派生一个不阻塞父栈的任务，再通过收集限制待处理数量。
#define yield_spawn_window(cr, n, cb) \
  do { \
    spawn(cr, false); \
    drain_with_cb(n, cb); /* this is guaranteed to yield */ \
  } while (0)



// 消费协程在队列为空时可休眠，由生产方追加数据后唤醒。
template <class T>
class RGWConsumerCR : public RGWCoroutine {
  // 按接收次序保存未消费项，容器本身没有独立的同步锁。
  std::list<T> product;

public:
  // 创建尚未接收数据的消费者帧。
  explicit RGWConsumerCR(CephContext *_cct) : RGWCoroutine(_cct) {}

  // 有积压数据时无需等待下一次投递。
  bool has_product() {
    return !product.empty();
  }

  // 仅在检查到空队列时设置栈的休眠标志。
  void wait_for_product() {
    if (!has_product()) {
      set_sleeping(true);
    }
  }

  // 尝试取走队首一项，调用者提供可写输出。
  bool consume(T *p) {
    // 没有数据时返回假并保持输出不变。
    if (product.empty()) {
      return false;
    }
    // 先复制到输出再从队列移除。
    *p = product.front();
    product.pop_front();
    return true;
  }

  // 追加一项，允许生产者暂缓唤醒以便批量投递。
  void receive(const T& p, bool wakeup = true);
  // 接管整个输入列表的节点，默认解除消费者休眠。
  void receive(std::list<T>& l, bool wakeup = true);
};

// 一个栈按顺序执行同栈调用帧，并作为阻塞、唤醒和调度单位。
class RGWCoroutinesStack : public RefCountedObject {
  friend class RGWCoroutine;
  friend class RGWCoroutinesManager;

  // 栈及其子操作借用的网关上下文。
  CephContext *cct;

  // 构造时用管理器分配的编号替换初始负值。
  int64_t id{-1};

  // 分配栈及创建完成通知器的管理器。
  RGWCoroutinesManager *ops_mgr;

  // 按调用顺序持有尚未退出的帧。
  std::list<RGWCoroutine *> ops;
  // 指向当前帧，空栈或根帧退出后位于尾后。
  std::list<RGWCoroutine *>::iterator pos;

  // 记录栈直接派生或从根帧继承的子任务。
  rgw_spawned_stacks spawned;

  // 当前栈必须等待这些依赖栈退出。
  std::set<RGWCoroutinesStack *> blocked_by_stack;
  // 反向记录哪些栈等待本栈，以便退出时逐一解除依赖。
  std::set<RGWCoroutinesStack *> blocking_stacks;

  // 按操作编号合并暂时无法唤醒当前等待的通道位。
  std::map<int64_t, rgw_io_id> io_finish_ids;
  // 下一条完成事件需要对照的目标编号和通道。
  rgw_io_id io_blocked_id;

  // 根帧退出时置位，子栈收集据此判断能否取结果。
  bool done_flag;
  // 保存最近一次执行帧是否以错误结束。
  bool error_flag;
  // 当前是否通过完成队列等待，包括定时等待。
  bool blocked_flag;
  // 消费者等场景可主动休眠，解除时触发调度。
  bool sleep_flag;
  // 区分纯延时和实际输入输出，前者不计入并发窗口。
  bool interval_wait_flag;

  // 排队和执行期间保持置位，防止重复追加就绪节点。
  bool is_scheduled;

  // 等待任一子任务结束，与等待指定栈的集合分开记录。
  bool is_waiting_for_child;

  // 根帧退出后供收集者读取的栈级结果。
  int retcode;

  // 记录无需阻塞而连续重新排队的次数，阻塞时归零。
  uint64_t run_count;

protected:
  // 首次运行后借用调度循环的环境。
  RGWCoroutinesEnv *env;
  // 派生时指向发起栈，结束时用于通知等待子任务的父栈。
  RGWCoroutinesStack *parent;

  // 发起帧为空时由整个栈接手子任务的收集责任。
  RGWCoroutinesStack *spawn(RGWCoroutine *source_op, RGWCoroutine *next_op, bool wait);
  // 从发起方的列表批量收集，保留未结束或显式跳过的条目。
  bool collect(RGWCoroutine *op, int *ret, RGWCoroutinesStack *skip_stack, uint64_t *stack_id); /* returns true if needs to be called again */
  // 从指定收集者的列表移除首个完成项并释放收集引用。
  bool collect_next(RGWCoroutine *op, int *ret, RGWCoroutinesStack **collected_stack); /* returns true if found a stack to collect */
public:
  // 创建独立调度单位，可稍后再压入首帧。
  RGWCoroutinesStack(CephContext *_cct, RGWCoroutinesManager *_ops_mgr, RGWCoroutine *start = NULL);
  // 释放残留调用帧和栈级待收集引用。
  virtual ~RGWCoroutinesStack() override;

  // 收集回调可用该编号识别子栈。
  int64_t get_id() const {
    return id;
  }

  // 推进当前帧一次，根帧结束时传播结果。
  int operate(const DoutPrefixProvider *dpp, RGWCoroutinesEnv *env);

  // 收集者只在根帧退出后取栈级终值。
  bool is_done() {
    return done_flag;
  }
  // 供调度器识别刚刚执行的错误帧。
  bool is_error() {
    return error_flag;
  }
  // 尚有任一指定依赖未解除时都不能因栈完成而恢复。
  bool is_blocked_by_stack() {
    return !blocked_by_stack.empty();
  }
  // 调整输入输出阻塞标志，等待计数由调度循环维护。
  void set_io_blocked(bool flag) {
    blocked_flag = flag;
  }
  // 指定下一次解除阻塞时要核对的事件。
  void set_io_blocked_id(const rgw_io_id& io_id) {
    io_blocked_id = io_id;
  }
  // 即使残留阻塞标志，完成的栈也不再占窗口。
  bool is_io_blocked() {
    return blocked_flag && !done_flag;
  }
  // 负编号接受任意事件，否则要求编号相同且两端通道按位或非零。
  bool can_io_unblock(const rgw_io_id& io_id) {
    return ((io_blocked_id.id < 0) ||
            io_blocked_id.intersects(io_id));
  }
  // 不满足当前等待时缓存事件并返回假。
  bool try_io_unblock(const rgw_io_id& io_id);
  // 按编号和通道交集检查缓存，命中时无需再次阻塞。
  bool consume_io_finish(const rgw_io_id& io_id);
  // 标明本次阻塞由定时等待引起。
  void set_interval_wait(bool flag) {
    interval_wait_flag = flag;
  }
  // 调度器据此额外维护定时等待数。
  bool is_interval_waiting() {
    return interval_wait_flag;
  }
  // 只在从休眠转为清醒时重新调度。
  void set_sleeping(bool flag) {
    // 先保留旧状态与新状态之间的变化，再覆盖休眠标志。
    bool wakeup = sleep_flag & !flag;
    sleep_flag = flag;
    // 重复设置清醒状态不会再次入队。
    if (wakeup) {
      schedule();
    }
  }
  // 休眠期间不能靠普通轮转继续运行。
  bool is_sleeping() {
    return sleep_flag;
  }
  // 由调度器在入队和推进结束时维护标记。
  void set_is_scheduled(bool flag) {
    is_scheduled = flag;
  }

  // 任一等待原因仍成立时都不能走普通续跑分支。
  bool is_blocked() {
    return is_blocked_by_stack() || is_sleeping() ||
          is_io_blocked() || waiting_for_child() ;
  }

  // 从锁外请求调度，由管理器取得写锁。
  void schedule();
  // 已持管理器写锁时直接进入内部排队路径。
  void _schedule();

  // 读取完成时保存的根帧结果。
  int get_ret_status() {
    return retcode;
  }

  std::string error_str();

  // 同栈压入下一帧，当前帧暂停到被调帧退出。
  void call(RGWCoroutine *next_op);
  // 由栈直接持有新派生任务的收集引用。
  RGWCoroutinesStack *spawn(RGWCoroutine *next_op, bool wait);
  // 向上一帧传递结果与子任务，根帧退出则结束整个栈。
  int unwind(int retcode);

  // 将本栈地址登记为延时等待键及完成目标。
  int wait(const utime_t& interval);
  // 尝试提前投递仍在表中的定时等待。
  void wakeup();
  // 没有指定操作时使用默认标识完成。
  void io_complete() {
    io_complete(rgw_io_id{});
  }
  // 按给定标识投递针对本栈的通知。
  void io_complete(const rgw_io_id& io_id);

  // 从栈级列表收集，不遍历仍在运行的帧各自持有的列表。
  bool collect(int *ret, RGWCoroutinesStack *skip_stack, uint64_t *stack_id); /* returns true if needs to be called again */

  // 按取消错误逐帧退出并释放调度引用。
  void cancel();

  // 为本栈建立一次性异步通知器。
  RGWAioCompletionNotifier *create_completion_notifier();
  // 额外载荷可延长异步操作所依赖资源的生命周期。
  template <typename T>
  RGWAioCompletionNotifier *create_completion_notifier(T value);
  // 借用本栈所属管理器的完成队列。
  RGWCompletionManager *get_completion_mgr();

  // 同时登记正向依赖与反向等待者，退出时两端一并解除。
  void set_blocked_by(RGWCoroutinesStack *s) {
    blocked_by_stack.insert(s);
    // 依赖栈完成时通过反向集合找到当前栈。
    s->blocking_stacks.insert(this);
  }

  // 父栈设置等待标记，子栈完成路径负责清除。
  void set_wait_for_child(bool flag) {
    is_waiting_for_child = flag;
  }

  // 子栈退出时据此判断是否需要安排父栈运行。
  bool waiting_for_child() {
    return is_waiting_for_child;
  }

  // 每次移除一个反向依赖，返回假表示没有更多等待者。
  bool unblock_stack(RGWCoroutinesStack **s);

  // 返回栈上次推进时绑定的运行环境。
  RGWCoroutinesEnv *get_env() const { return env; }

  void dump(Formatter *f) const;

  // 设置完成时回传的栈地址，再由提供者判断是否需要取新编号。
  void init_new_io(RGWIOProvider *io_provider);
};

// 批量投递通过移动列表节点保留原有顺序。
template <class T>
void RGWConsumerCR<T>::receive(std::list<T>& l, bool wakeup)
{
  // 将输入列表拼到队尾，原列表随之清空。
  product.splice(product.end(), l);
  // 整批可见后再按需解除休眠。
  if (wakeup) {
    set_sleeping(false);
  }
}


// 单项投递复制输入，调用者仍保有原对象。
template <class T>
void RGWConsumerCR<T>::receive(const T& p, bool wakeup)
{
  // 先入队再唤醒，消费者恢复时已有可取数据。
  product.push_back(p);
  // 暂缓唤醒时只积累数据，等待后续显式触发。
  if (wakeup) {
    set_sleeping(false);
  }
}

class RGWCoroutinesManagerRegistry : public RefCountedObject, public AdminSocketHook {
  CephContext *cct;

  std::set<RGWCoroutinesManager *> managers;
  ceph::shared_mutex lock =
    ceph::make_shared_mutex("RGWCoroutinesRegistry::lock");

  std::string admin_command;

public:
  explicit RGWCoroutinesManagerRegistry(CephContext *_cct) : cct(_cct) {}
  virtual ~RGWCoroutinesManagerRegistry() override;

  void add(RGWCoroutinesManager *mgr);
  void remove(RGWCoroutinesManager *mgr);

  int hook_to_admin_command(const std::string& command);
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& ss,
	   bufferlist& out) override;

  void dump(Formatter *f) const;
};

// 维护每轮运行的活动栈并把完成队列中的事件转为调度机会。
class RGWCoroutinesManager {
  // 创建完成管理器和新栈时共享的上下文。
  CephContext *cct;
  // 跨线程发布停止请求，调度循环及阻塞返回路径都会检查。
  std::atomic<bool> going_down = { false };

  // 原子分配运行编号，区分各次调用的活动集合。
  std::atomic<int64_t> run_context_count = { 0 };
  // 按运行编号跟踪尚未退出的栈，过滤已经失效的完成目标。
  std::map<uint64_t, std::set<RGWCoroutinesStack *> > run_contexts;

  // 一次性通知器使用的编号序列。
  std::atomic<int64_t> max_io_id = { 0 };
  // 子任务收集使用独立的栈编号序列。
  std::atomic<uint64_t> max_stack_id = { 0 };

  // 写锁保护运行上下文、就绪队列及排队标志，业务执行和阻塞等待时释放。
  mutable ceph::shared_mutex lock =
    ceph::make_shared_mutex("RGWCoroutinesManager::lock");

  // 异步提供者使用自己的编号分配器，与通知器计数器分开。
  RGWIOIDProvider io_id_provider;

  // 在写锁内验证目标、抵扣等待计数并按需重新排队。
  void handle_unblocked_stack(std::set<RGWCoroutinesStack *>& context_stacks, std::list<RGWCoroutinesStack *>& scheduled_stacks,
                              RGWCompletionManager::io_completion& io, int *waiting_count, int *interval_wait_count);
protected:
  // 管理器持有一份完成队列引用，回调可另取临时引用。
  RGWCompletionManager *completion_mgr;
  // 可选注册表在管理器构造和析构时成对登记与移除。
  RGWCoroutinesManagerRegistry *cr_registry;

  // 实际输入输出阻塞栈数达到该阈值时暂停调度并等待完成。
  int ops_window;

  std::string id;

  // 声明接收通知器指针的释放接口，实际回调路径自行放下引用。
  void put_completion_notifier(RGWAioCompletionNotifier *cn);
public:
  // 创建独立完成管理器并设置默认并发窗口。
  RGWCoroutinesManager(CephContext *_cct, RGWCoroutinesManagerRegistry *_cr_registry) : cct(_cct),
                                                                                        cr_registry(_cr_registry), ops_window(RGW_ASYNC_OPS_MGR_WINDOW) {
    // 运行循环和通知器共享同一个完成管理器。
    completion_mgr = new RGWCompletionManager(cct);
    // 仅在提供注册表时登记当前实例。
    if (cr_registry) {
      cr_registry->add(this);
    }
  }
  // 析构前发出停止请求并释放完成队列引用。
  virtual ~RGWCoroutinesManager();

  // 轮转输入栈及其派生任务，退出时取消仍属本轮的栈。
  int run(const DoutPrefixProvider *dpp, std::list<RGWCoroutinesStack *>& ops);
  // 运行单帧根任务，调度无错时取该帧的最终结果。
  int run(const DoutPrefixProvider *dpp, RGWCoroutine *op);
  // 停止可由其他线程请求，实际撤栈由运行循环负责。
  void stop() {
    bool expected = false;
    // 只有首次把停止状态改为真者才负责关闭完成等待。
    if (going_down.compare_exchange_strong(expected, true)) {
      // 唤醒可能正在阻塞取事件的调度线程。
      completion_mgr->go_down();
    }
  }

  virtual void report_error(RGWCoroutinesStack *op);

  // 给目标栈分配独立编号并登记一次性通知器。
  RGWAioCompletionNotifier *create_completion_notifier(RGWCoroutinesStack *stack);
  // 将调用者载荷一并保留到通知器销毁。
  template <typename T>
  RGWAioCompletionNotifier *create_completion_notifier(RGWCoroutinesStack *stack, T value);
  // 返回供栈登记等待或投递完成的借用指针。
  RGWCompletionManager *get_completion_mgr() { return completion_mgr; }

  // 供未持锁的调用者请求栈入队。
  void schedule(RGWCoroutinesEnv *env, RGWCoroutinesStack *stack);
  // 供持有写锁的调度路径直接更新队列和活动集合。
  void _schedule(RGWCoroutinesEnv *env, RGWCoroutinesStack *stack);
  // 创建尚无调用帧且未入队的栈。
  RGWCoroutinesStack *allocate_stack();

  // 递增取得本管理器内的通知器操作编号。
  int64_t get_next_io_id();
  // 按创建次序分配可供回收时识别的栈编号。
  uint64_t get_next_stack_id();

  // 通过协程改变所属栈的休眠状态。
  void set_sleeping(RGWCoroutine *cr, bool flag);
  // 让目标协程向完成队列转交事件。
  void io_complete(RGWCoroutine *cr, const rgw_io_id& io_id);

  virtual std::string get_id();
  void dump(Formatter *f) const;

  // 异步提供者的原编号为零时可从此分配器取新号。
  RGWIOIDProvider& get_io_id_provider() {
    return io_id_provider;
  }
};

// 创建同时持有额外资源的回调并登记到关闭路径。
template <typename T>
RGWAioCompletionNotifier *RGWCoroutinesManager::create_completion_notifier(RGWCoroutinesStack *stack, T value)
{
  // 通知器使用新操作编号及全通道掩码。
  rgw_io_id io_id{get_next_io_id(), -1};
  // 栈地址只作调度目标，额外载荷则移动给通知器持有。
  RGWAioCompletionNotifier *cn = new RGWAioCompletionNotifierWith<T>(completion_mgr, io_id, (void *)stack, std::move(value));
  // 注册后管理器也持有通知器引用，可在关闭时撤销投递。
  completion_mgr->register_completion_notifier(cn);
  return cn;
}

// 栈把自身设为目标并把载荷所有权转交给管理器工厂。
template <typename T>
RGWAioCompletionNotifier *RGWCoroutinesStack::create_completion_notifier(T value)
{
  return ops_mgr->create_completion_notifier(this, std::move(value));
}

// 为一次异步请求封装跨轮初始化、提交、完成检查和清理。
class RGWSimpleCoroutine : public RGWCoroutine {
  // 记录是否已主动执行清理钩子，供析构阶段检查。
  bool called_cleanup;
  // 循环上限包含首次提交，只有完成阶段的内部错误触发重发判断。
  const int max_eio_retries;

  // 当前尝试从零编号，跨让出点保存。
  int tries{0};
  // 保存具体请求的完成结果，供恢复后判断能否重试。
  int op_ret{0};

  // 按阶段驱动请求，成功时等待剩余子栈并清理。
  int operate(const DoutPrefixProvider *dpp) override;

  // 准备失败直接进入错误终态。
  int state_init();
  // 同步提交失败立即清理，成功则挂起等待通知。
  int state_send_request(const DoutPrefixProvider *dpp);
  // 提取实际结果，把内部错误留给外层尝试循环。
  int state_request_complete();
  // 执行最终收尾，失败时不再进入重试循环。
  int state_all_complete();

  // 在对象仍完整时记录并调用清理钩子。
  void call_cleanup();

public:
  // 默认只发送一次，不额外重试。
  RGWSimpleCoroutine(CephContext *_cct) : RGWCoroutine(_cct), called_cleanup(false), max_eio_retries(1) {}
  // 指定尝试总次数，零会跳过发送循环。
  RGWSimpleCoroutine(CephContext *_cct, const int _max_eio_retries) : RGWCoroutine(_cct), called_cleanup(false), max_eio_retries(_max_eio_retries) {}
  // 未显式清理时基类析构只能调用本层清理实现。
  virtual ~RGWSimpleCoroutine() override;

  // 派生类可在首次提交前准备请求资源。
  virtual int init() { return 0; }
  // 提交具体异步请求，非负值表示随后需要等待完成。
  virtual int send_request(const DoutPrefixProvider *dpp) = 0;
  // 恢复后读取实际操作结果，负值交由状态机区分。
  virtual int request_complete() = 0;
  // 完成检查成功后可追加最终处理。
  virtual int finish() { return 0; }
  // 派生类在正常完成或显式失败时释放请求资源。
  virtual void request_cleanup() {}
};
