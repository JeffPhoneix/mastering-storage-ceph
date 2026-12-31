// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/Context.h"
#include "common/ceph_json.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "rgw_coroutine.h"
#include "rgw_asio_thread.h"

// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"

#include <boost/asio/yield.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context

using namespace std;

// 用定时器回调把到期事件转成调度器可消费的完成项。
class RGWCompletionManager::WaitContext : public Context {
  // 借用拥有定时器的管理器，析构阶段会先关闭定时器。
  RGWCompletionManager *manager;
  // 仅携带查表键，实际唤醒目标在登记表中保存。
  void *opaque;
public:
  // 登记时固定管理器和本次查找使用的键。
  WaitContext(RGWCompletionManager *_cm, void *_opaque) : manager(_cm), opaque(_opaque) {}
  // 默认安全回调已持有管理器传给定时器的锁。
  void finish(int r) override {
    // 直接进入持锁版本，避免重复获取同一互斥锁。
    manager->_wakeup(opaque);
  }
};

// 让定时器和完成队列共用互斥锁，串行化到期与主动唤醒。
RGWCompletionManager::RGWCompletionManager(CephContext *_cct) : cct(_cct),
                                            timer(cct, lock)
{
  // 在接收定时等待前启动定时器。
  timer.init();
}

// 销毁等待表前停止可能访问本管理器的回调。
RGWCompletionManager::~RGWCompletionManager()
{
  // 与到期回调互斥地撤销未触发事件。
  std::lock_guard l{lock};
  timer.cancel_all_events();
  // 结束定时器线程，避免其继续借用管理器。
  timer.shutdown();
}

// 外部完成通知通过加锁入口与定时唤醒汇入同一队列。
void RGWCompletionManager::complete(RGWAioCompletionNotifier *cn, const rgw_io_id& io_id, void *user_info)
{
  // 将移除通知器、查重和入队放在同一临界区。
  std::lock_guard l{lock};
  _complete(cn, io_id, user_info);
}

// 将一次性通知器纳入关闭时可撤销的集合。
void RGWCompletionManager::register_completion_notifier(RGWAioCompletionNotifier *cn)
{
  // 与完成摘除及关闭遍历互斥。
  std::lock_guard l{lock};
  // 非空通知器入集合后由侵入式指针额外持有引用。
  if (cn) {
    cns.insert(cn);
  }
}

// 从管理器的跟踪集合中移除指定通知器。
void RGWCompletionManager::unregister_completion_notifier(RGWAioCompletionNotifier *cn)
{
  // 持队列锁修改集合，避免关闭路径同时遍历。
  std::lock_guard l{lock};
  // 空指针没有对应的注册引用。
  if (cn) {
    cns.erase(cn);
  }
}

// 调用者已持锁，此处只投递标识和目标，不读取底层操作结果。
void RGWCompletionManager::_complete(RGWAioCompletionNotifier *cn, const rgw_io_id& io_id, void *user_info)
{
  // 定时器和直接通知没有需要摘除的通知器。
  if (cn) {
    // 回调自身仍持有引用，先释放集合对通知器的引用。
    cns.erase(cn);
  }

  // 此处检查集合，但本文件入队时未向集合插入标识，不能据此假定已去重。
  if (complete_reqs_set.find(io_id) != complete_reqs_set.end()) {
    /* already have completion for this io_id, don't allow multiple completions for it */
    return;
  }
  // 按到达顺序排队，目标指针由调度器在活动栈集合中核对。
  complete_reqs.push_back(io_completion{io_id, user_info});
  // 队列已有可见项后通知等待者重新争用锁。
  cond.notify_all();
}

// 调度窗口已满或没有就绪栈时阻塞取得下一条完成记录。
int RGWCompletionManager::get_next(io_completion *io)
{
  // 等待期间需要释放队列锁，让生产者能够追加完成项。
  std::unique_lock l{lock};
  // 多个等待者可能同时醒来，每次重新持锁都要复查队列。
  while (complete_reqs.empty()) {
    // 只有空队列才检查关闭标志，已有记录仍能先取出。
    if (going_down) {
      return -ECANCELED;
    }
    // 原子释放锁并等待通知，返回时重新获得该锁。
    cond.wait(l);
  }
  // 在移除队首前复制标识和目标，调用者拿到独立记录。
  *io = complete_reqs.front();
  // 与弹出队首一起清理该标识可能存在的集合项。
  complete_reqs_set.erase(io->io_id);
  complete_reqs.pop_front();
  // 零仅表示取到通知，业务返回值仍由协程读取。
  return 0;
}

// 调度循环每推进一次栈就用非阻塞方式排空当前通知。
bool RGWCompletionManager::try_get_next(io_completion *io)
{
  // 锁覆盖检查和弹出，防止另一消费者取走同一项。
  std::lock_guard l{lock};
  // 空队列立即返回假，不区分关闭和暂时无事件。
  if (complete_reqs.empty()) {
    return false;
  }
  // 复制队首后同步清除索引和队列节点。
  *io = complete_reqs.front();
  complete_reqs_set.erase(io->io_id);
  complete_reqs.pop_front();
  return true;
}

// 关闭通知入口时撤销尚未领取投递资格的回调并唤醒消费者。
void RGWCompletionManager::go_down()
{
  // 持管理器锁稳定集合，再逐个进入通知器自己的锁。
  std::lock_guard l{lock};
  // 逐个关闭注册标志，注册集合在这里没有被清空。
  for (auto cn : cns) {
    cn->unregister();
  }
  // 先发布关闭状态，再让空队列上的等待者返回取消。
  going_down = true;
  cond.notify_all();
}

// 登记相对时间等待，主动唤醒与到期回调共用一个键。
void RGWCompletionManager::wait_interval(void *opaque, const utime_t& interval, void *user_info)
{
  // 锁住查重、登记和定时事件安装，避免中途被主动唤醒。
  std::lock_guard l{lock};
  // 同一键同一时刻只能对应一个在表的等待者。
  ceph_assert(waiters.find(opaque) == waiters.end());
  // 保存完成记录要携带的目标，允许它与查找键不同。
  waiters[opaque] = user_info;
  // 定时器接管回调对象，到期后按键查询当时的登记。
  timer.add_event_after(interval, new WaitContext(this, opaque));
}

// 非定时器线程主动结束等待时先获取共享的队列锁。
void RGWCompletionManager::wakeup(void *opaque)
{
  std::lock_guard l{lock};
  _wakeup(opaque);
}

// 两条唤醒路径都只消费当前仍存在的登记。
void RGWCompletionManager::_wakeup(void *opaque)
{
  // 主动唤醒未取消旧定时事件，旧回调只按键查找且不区分登记轮次。
  map<void *, void *>::iterator iter = waiters.find(opaque);
  // 键已移除且未重新登记时，迟到的回调不再产生通知。
  if (iter != waiters.end()) {
    void *user_id = iter->second;
    // 先移除登记，再在同一临界区发布唤醒。
    waiters.erase(iter);
    // 用编号零和全通道掩码表示这条定时完成。
    _complete(NULL, rgw_io_id{0, -1} /* no IO id */, user_id);
  }
}

// 释放本帧尚未收集也未移交的子栈引用。
RGWCoroutine::~RGWCoroutine() {
  for (auto stack : spawned.entries) {
    stack->put();
  }
}

// 在启动异步操作前绑定完成通知的目标和编号。
void RGWCoroutine::init_new_io(RGWIOProvider *io_provider)
{
  // 必须已挂到运行栈才能访问调度器的编号分配器。
  ceph_assert(stack); // if there's no stack, io_provider won't be uninitialized
  stack->init_new_io(io_provider);
}

// 阻塞针对整个调用栈，尚未绑定时无状态可改。
void RGWCoroutine::set_io_blocked(bool flag) {
  if (stack) {
    stack->set_io_blocked(flag);
  }
}

// 休眠不占用实际输入输出窗口，解除休眠可触发重新排队。
void RGWCoroutine::set_sleeping(bool flag) {
  if (stack) {
    stack->set_sleeping(flag);
  }
}

// 仅指定编号时用全位掩码接受该编号的通道。
int RGWCoroutine::io_block(int ret, int64_t io_id) {
  return io_block(ret, rgw_io_id{io_id, -1});
}

// 在挂起前先检查之前因等待目标不同而缓存的完成。
int RGWCoroutine::io_block(int ret, const rgw_io_id& io_id) {
  // 没有运行栈时不建立等待，直接返回零。
  if (!stack) {
    return 0;
  }
  // 提前到达的匹配完成可免去本轮阻塞。
  if (stack->consume_io_finish(io_id)) {
    return 0;
  }
  // 未命中才设置阻塞标志并保存下一次要匹配的标识。
  set_io_blocked(true);
  stack->set_io_blocked_id(io_id);
  // 把本轮让出执行时的返回值交回栈。
  return ret;
}

// 已绑定的协程通过所属栈投递事件，回调线程不直接运行协程。
void RGWCoroutine::io_complete(const rgw_io_id& io_id) {
  if (stack) {
    stack->io_complete(io_id);
  }
}

void RGWCoroutine::StatusItem::dump(Formatter *f) const {
  ::encode_json("timestamp", timestamp, f);
  ::encode_json("status", status, f);
}

stringstream& RGWCoroutine::Status::set_status()
{
  std::unique_lock l{lock};
  string s = status.str();
  status.str(string());
  if (!timestamp.is_zero()) {
    history.push_back(StatusItem(timestamp, s));
  }
  if (history.size() > (size_t)max_history) {
    history.pop_front();
  }
  timestamp = ceph_clock_now();

  return status;
}

// 先通知调度和完成等待退出，再放下管理器持有的引用。
RGWCoroutinesManager::~RGWCoroutinesManager() {
  stop();
  // 已取得临时引用的回调可在此后完成自己的释放。
  completion_mgr->put();
  // 只对创建时提供了注册表的管理器解除登记。
  if (cr_registry) {
    cr_registry->remove(this);
  }
}

// 原子递增生成通知器编号，首个编号从一开始。
int64_t RGWCoroutinesManager::get_next_io_id()
{
  return (int64_t)++max_io_id;
}

// 栈编号独立分配，收集者可用它关联子任务结果。
uint64_t RGWCoroutinesManager::get_next_stack_id() {
  return (uint64_t)++max_stack_id;
}

// 创建未入队且没有等待依赖的栈，可选地放入首帧。
RGWCoroutinesStack::RGWCoroutinesStack(CephContext *_cct, RGWCoroutinesManager *_ops_mgr, RGWCoroutine *start) : cct(_cct), ops_mgr(_ops_mgr),
                                                                                                         done_flag(false), error_flag(false), blocked_flag(false),
                                                                                                         sleep_flag(false), interval_wait_flag(false), is_scheduled(false), is_waiting_for_child(false),
													 retcode(0), run_count(0),
													 env(NULL), parent(NULL)
{
  // 从所属管理器取得收集子栈时使用的编号。
  id = ops_mgr->get_next_stack_id();
  // 未提供首帧时由后续调用填充空栈。
  if (start) {
    ops.push_back(start);
  }
  // 空栈时当前位置等于尾后迭代器。
  pos = ops.begin();
}

// 分别释放未退栈的协程和已移交给栈的子任务引用。
RGWCoroutinesStack::~RGWCoroutinesStack()
{
  // 对仍驻留的每一帧放下一次引用。
  for (auto op : ops) {
    op->put();
  }

  // 根帧退出时可能留下尚未收集的子栈。
  for (auto stack : spawned.entries) {
    stack->put();
  }
}

// 一次只推进当前帧，是否退栈取决于协程终态。
int RGWCoroutinesStack::operate(const DoutPrefixProvider *dpp, RGWCoroutinesEnv *_env)
{
  // 绑定本次运行环境，供帧内派生任务和投递通知使用。
  env = _env;
  RGWCoroutine *op = *pos;
  // 当前帧从这里取得所属栈的回指。
  op->stack = this;
  ldpp_dout(dpp, 20) << *op << ": operate()" << dendl;
  // 执行到下一次让出或终态，期间可能压入新帧。
  int r = op->operate_wrapper(dpp);
  if (r < 0) {
    ldpp_dout(dpp, 20) << *op << ": operate() returned r=" << r << dendl;
  }

  // 错误标志取自刚执行的帧，不能单凭返回值推断终态。
  error_flag = op->is_error();

  // 正常和错误终态都要把结果及未收集任务交给上一层。
  if (op->is_done()) {
    int op_retcode = r;
    // 内层退栈将结果写入调用帧，只有根帧退出才向外返回该值。
    r = unwind(op_retcode);
    // 子栈引用已转交，可以释放退出帧。
    op->put();
    // 最后一帧退出后整个栈才算完成。
    done_flag = (pos == ops.end());
    // 完成栈不再计入等待窗口。
    blocked_flag &= !done_flag;
    // 保存根帧结果供父栈稍后收集。
    if (done_flag) {
      retcode = op_retcode;
    }
    return r;
  }

  /* should r ever be negative at this point? */
  // 仍需继续运行的帧不能带着负值让出。
  ceph_assert(r >= 0);

  return 0;
}

string RGWCoroutinesStack::error_str()
{
  if (pos != ops.end()) {
    return (*pos)->error_str();
  }
  return string();
}

// 同栈调用把下一帧放到末尾，原帧保留到被调帧退出。
void RGWCoroutinesStack::call(RGWCoroutine *next_op) {
  // 空操作不会改变当前帧位置。
  if (!next_op) {
    return;
  }
  // 栈接管传入帧，退栈时负责释放。
  ops.push_back(next_op);
  // 已有帧则前移到刚追加的被调帧，空栈则从首帧开始。
  if (pos != ops.end()) {
    ++pos;
  } else {
    pos = ops.begin();
  }
}

// 未持调度锁时通过管理器公开入口排队。
void RGWCoroutinesStack::schedule()
{
  env->manager->schedule(env, this);
}

// 已持有管理器写锁的调度循环走内部入口。
void RGWCoroutinesStack::_schedule()
{
  env->manager->_schedule(env, this);
}

// 新栈独立调度，发起方保留后续收集其结果的引用。
RGWCoroutinesStack *RGWCoroutinesStack::spawn(RGWCoroutine *source_op, RGWCoroutine *op, bool wait)
{
  // 没有子操作时不建立依赖关系。
  if (!op) {
    return NULL;
  }

  // 由具体帧发起时归该帧收集，否则归整个栈。
  rgw_spawned_stacks *s = (source_op ? &source_op->spawned : &spawned);

  // 在同一管理器下分配子栈并登记到待收集列表。
  RGWCoroutinesStack *stack = env->manager->allocate_stack();
  s->add_pending(stack);
  // 子栈结束时可通过父指针唤醒等待任一子任务的调用方。
  stack->parent = this;

  // 分开持有调度和收集引用，调度结束后仍能读取返回值。
  stack->get(); /* we'll need to collect the stack */
  // 装入首帧后才让子栈进入当前运行环境。
  stack->call(op);

  // 子栈进入就绪队列和活动集合。
  env->manager->schedule(env, stack);

  // 要求等待时才建立针对这个子栈的双向依赖。
  if (wait) {
    set_blocked_by(stack);
  }

  return stack;
}

// 无具体发起帧的子任务直接挂到栈级列表。
RGWCoroutinesStack *RGWCoroutinesStack::spawn(RGWCoroutine *op, bool wait)
{
  return spawn(NULL, op, wait);
}

// 把定时等待纳入完成队列，同时标记它不占实际传输窗口。
int RGWCoroutinesStack::wait(const utime_t& interval)
{
  // 使用当前运行环境的完成管理器接收到期事件。
  RGWCompletionManager *completion_mgr = env->manager->get_completion_mgr();
  // 栈地址同时充当主动唤醒的查找键和调度目标。
  completion_mgr->wait_interval((void *)this, interval, (void *)this);
  // 让调度循环暂停本栈并单独统计定时等待。
  set_io_blocked(true);
  set_interval_wait(true);
  return 0;
}

// 提前结束当前栈的定时等待，恢复仍由调度循环完成。
void RGWCoroutinesStack::wakeup()
{
  RGWCompletionManager *completion_mgr = env->manager->get_completion_mgr();
  // 用登记时的同一栈地址查找等待者。
  completion_mgr->wakeup((void *)this);
}

// 将指定事件连同本栈地址放入完成队列。
void RGWCoroutinesStack::io_complete(const rgw_io_id& io_id)
{
  RGWCompletionManager *completion_mgr = env->manager->get_completion_mgr();
  // 直接投递时没有需要从集合移除的通知器。
  completion_mgr->complete(nullptr, io_id, (void *)this);
}

// 退掉当前帧，未回收的子栈跟随调用关系转交。
int RGWCoroutinesStack::unwind(int retcode)
{
  // 在改变当前位置前记下退出帧持有的子任务。
  rgw_spawned_stacks *src_spawned = &(*pos)->spawned;

  // 根帧没有调用者，剩余子任务改由栈持有。
  if (pos == ops.begin()) {
    ldout(cct, 15) << "stack " << (void *)this << " end" << dendl;
    spawned.inherit(src_spawned);
    // 清空帧列表并以尾后位置标记栈已结束。
    ops.clear();
    pos = ops.end();
    return retcode;
  }

  // 先退回调用帧再移除末尾的被调帧。
  --pos;
  ops.pop_back();
  RGWCoroutine *op = *pos;
  // 由调用帧决定如何解释被调帧的错误。
  op->set_retcode(retcode);
  // 转交子栈后向调度循环返回零，让调用帧继续运行。
  op->spawned.inherit(src_spawned);
  return 0;
}

// 调度退出时逐帧撤销，跳过正常的协程恢复过程。
void RGWCoroutinesStack::cancel()
{
  // 从最内层开始退栈，逐层转交尚未收集的子任务。
  while (!ops.empty()) {
    RGWCoroutine *op = *pos;
    // 先传递取消结果，再释放退出的协程。
    unwind(-ECANCELED);
    op->put();
  }
  // 所有帧均已卸下，释放运行上下文持有的栈引用。
  put();
}

// 批量回收已结束的子栈，遇到首个负结果时保留后续条目。
bool RGWCoroutinesStack::collect(RGWCoroutine *op, int *ret, RGWCoroutinesStack *skip_stack, uint64_t *stack_id) /* returns true if needs to be called again */
{
  bool need_retry = false;
  // 按发起方选择帧级或栈级的子任务列表。
  rgw_spawned_stacks *s = (op ? &op->spawned : &spawned);
  // 未收集到错误时输出零，另建列表保留未回收项。
  *ret = 0;
  vector<RGWCoroutinesStack *> new_list;

  // 按登记顺序扫描，每次仅释放符合条件的已完成项。
  for (vector<RGWCoroutinesStack *>::iterator iter = s->entries.begin(); iter != s->entries.end(); ++iter) {
    RGWCoroutinesStack *stack = *iter;
    // 指定保留的子栈即使完成也不取走，仍运行的子栈同样留待以后。
    if (stack == skip_stack || !stack->is_done()) {
      new_list.push_back(stack);
      if (!stack->is_done()) {
        ldout(cct, 20) << "collect(): s=" << (void *)this << " stack=" << (void *)stack << " is still running" << dendl;
      } else if (stack == skip_stack) {
        ldout(cct, 20) << "collect(): s=" << (void *)this << " stack=" << (void *)stack << " explicitly skipping stack" << dendl;
      }
      continue;
    }
    // 每次回收都会覆盖输出编号，因此一次扫描最多带回最后一个编号。
    if (stack_id) {
      *stack_id = stack->get_id();
    }
    // 在放下收集引用之前读取子栈终值。
    int r = stack->get_ret_status();
    stack->put();
    // 首个负值终止本轮，防止后面的完成覆盖该错误。
    if (r < 0) {
      *ret = r;
      ldout(cct, 20) << "collect(): s=" << (void *)this << " stack=" << (void *)stack << " encountered error (r=" << r << "), skipping next stacks" << dendl;
      // 余下条目原样保留，下次收集从保留列表重新扫描。
      new_list.insert(new_list.end(), ++iter, s->entries.end());
      // 返回真表示错误之后仍有未扫描项，不能用来判断是否还有运行中的子栈。
      need_retry = (iter != s->entries.end());
      break;
    }

    ldout(cct, 20) << "collect(): s=" << (void *)this << " stack=" << (void *)stack << " is complete" << dendl;
  }

  // 用保留项替换原列表，已释放引用的项不再出现。
  s->entries.swap(new_list);
  return need_retry;
}

// 每次最多回收一个已完成子栈，用布尔值区分未找到与成功回收。
bool RGWCoroutinesStack::collect_next(RGWCoroutine *op, int *ret, RGWCoroutinesStack **collected_stack) /* returns true if found a stack to collect */
{
  // 从指定帧或整个栈的待收集项中选取。
  rgw_spawned_stacks *s = (op ? &op->spawned : &spawned);
  *ret = 0;

  // 先清空可选输出，查找失败时不遗留旧地址。
  if (collected_stack) {
    *collected_stack = NULL;
  }

  // 从列表头查找第一个已完成项，跳过所有运行中条目。
  for (vector<RGWCoroutinesStack *>::iterator iter = s->entries.begin(); iter != s->entries.end(); ++iter) {
    RGWCoroutinesStack *stack = *iter;
    if (!stack->is_done()) {
      continue;
    }
    // 仅负结果需要覆盖初始的零值。
    int r = stack->get_ret_status();
    if (r < 0) {
      *ret = r;
    }

    // 输出只复制地址，不给调用者增加持有引用。
    if (collected_stack) {
      *collected_stack = stack;
    }
    // 若这是最后一个引用，输出地址之后不能再解引用。
    stack->put();

    // 从待收集列表移除并立即返回，避免继续使用失效迭代器。
    s->entries.erase(iter);
    return true;
  }

  // 本轮没有已完成的子任务可取。
  return false;
}

// 栈级批量收集只处理直接挂在栈上的条目。
bool RGWCoroutinesStack::collect(int *ret, RGWCoroutinesStack *skip_stack, uint64_t  *stack_id) /* returns true if needs to be called again */
{
  return collect(NULL, ret, skip_stack, stack_id);
}

// 由 librados 传回创建完成对象时保存的通知器地址。
static void _aio_completion_notifier_cb(librados::completion_t cb, void *arg)
{
  // 进入一次性回调领取投递资格，结果由恢复后的操作读取。
  (static_cast<RGWAioCompletionNotifier *>(arg))->cb();
}

// 记录完成标识和目标，构造时允许一次回调投递。
RGWAioCompletionNotifier::RGWAioCompletionNotifier(RGWCompletionManager *_mgr, const rgw_io_id& _io_id, void *_user_data) : completion_mgr(_mgr),
                                                                         io_id(_io_id),
                                                                         user_data(_user_data), registered(true) {
  // 将自身作为回调参数交给 librados，此时尚未提交具体操作。
  c = librados::Rados::aio_create_completion(this, _aio_completion_notifier_cb);
}

// 为本栈创建回调，完成时通过栈地址找到调度目标。
RGWAioCompletionNotifier *RGWCoroutinesStack::create_completion_notifier()
{
  return ops_mgr->create_completion_notifier(this);
}

// 从所属调度器借用完成队列，栈不单独管理其生命周期。
RGWCompletionManager *RGWCoroutinesStack::get_completion_mgr()
{
  return ops_mgr->get_completion_mgr();
}

// 每次解除一个等待者对本栈的依赖，是否可运行由调度器复查。
bool RGWCoroutinesStack::unblock_stack(RGWCoroutinesStack **s)
{
  // 没有等待者时结束外层解除循环。
  if (blocking_stacks.empty()) {
    return false;
  }

  // 选取一个等待栈并同时移除依赖的两端记录。
  set<RGWCoroutinesStack *>::iterator iter = blocking_stacks.begin();
  *s = *iter;
  blocking_stacks.erase(iter);
  // 等待者可能还依赖其他栈，这里只去掉当前栈。
  (*s)->blocked_by_stack.erase(this);

  return true;
}

void RGWCoroutinesManager::report_error(RGWCoroutinesStack *op)
{
  if (!op) {
    return;
  }
  string err = op->error_str();
  if (err.empty()) {
    return;
  }
  lderr(cct) << "ERROR: failed operation: " << op->error_str() << dendl;
}

void RGWCoroutinesStack::dump(Formatter *f) const {
  stringstream ss;
  ss << (void *)this;
  ::encode_json("stack", ss.str(), f);
  ::encode_json("run_count", run_count, f);
  f->open_array_section("ops");
  for (auto& i : ops) {
    encode_json("op", *i, f);
  }
  f->close_section();
}

// 为异步提供者绑定回传栈地址，再尝试分配默认操作编号。
void RGWCoroutinesStack::init_new_io(RGWIOProvider *io_provider)
{
  // 完成记录中的用户指针会被还原为当前栈。
  io_provider->set_io_user_info((void *)this);
  // 提供者仅在原编号为零时取新号，默认负编号不会因这次调用变成正数。
  io_provider->assign_io(env->manager->get_io_id_provider());
}

// 当前等待无法接收的事件先缓存，供后续挂起前查询。
bool RGWCoroutinesStack::try_io_unblock(const rgw_io_id& io_id)
{
  // 按等待编号和通道条件判断能否立即恢复。
  if (!can_io_unblock(io_id)) {
    // 按编号聚合提前到达的完成，同一编号只占一项。
    auto p = io_finish_ids.emplace(io_id.id, io_id);
    auto& iter = p.first;
    bool inserted = p.second;
    // 已有同编号完成时合并通道位，保留先到的通道。
    if (!inserted) { /* could not insert, entry already existed, add channel to completion mask */
      iter->second.channels |= io_id.channels;
    }
    // 缓存后暂不解除当前阻塞，也不扣减等待计数。
    return false;
  }

  // 能匹配时由调度器继续清除等待标志。
  return true;
}

// 挂起前按指定编号查找曾经缓存的通道完成。
bool RGWCoroutinesStack::consume_io_finish(const rgw_io_id& io_id)
{
  // 这里精确查找编号，负编号不会遍历全部缓存。
  auto iter = io_finish_ids.find(io_id.id);
  // 缓存中没有该操作，调用者仍需建立等待。
  if (iter == io_finish_ids.end()) {
    return false;
  }
  // 复制通道位图，在局部变量上计算本次匹配后的余量。
  int finish_mask = iter->second.channels;
  // 至少有一个共同通道才算消费命中。
  bool found = (finish_mask & io_id.channels) != 0;

  // 从局部副本扣除命中位，仍有余位时此处未把新掩码写回映射。
  finish_mask &= ~(finish_mask & io_id.channels);

  // 只有余量为零才删除整个编号的缓存。
  if (finish_mask == 0) {
    io_finish_ids.erase(iter);
  }
  return found;
}


// 在调度写锁下把一条完成记录转换成栈状态和等待计数的变化。
void RGWCoroutinesManager::handle_unblocked_stack(set<RGWCoroutinesStack *>& context_stacks, list<RGWCoroutinesStack *>& scheduled_stacks,
                                                  RGWCompletionManager::io_completion& io, int *blocked_count, int *interval_wait_count)
{
  // 活动集合、队列及排队标志须在同一写锁下更新。
  ceph_assert(ceph_mutex_is_wlocked(lock));
  // 用户指针只作查找键，先核对当前上下文再访问栈。
  RGWCoroutinesStack *stack = static_cast<RGWCoroutinesStack *>(io.user_info);
  // 已退出或不属于本轮运行的栈不在此恢复。
  if (context_stacks.find(stack) == context_stacks.end()) {
    return;
  }
  // 非当前等待目标的完成留在栈内，不改变本轮等待计数。
  if (!stack->try_io_unblock(io.io_id)) {
    return;
  }
  // 仅对仍处于输入输出阻塞的栈抵扣一次计数。
  if (stack->is_io_blocked()) {
    --(*blocked_count);
    // 解除普通阻塞后还需核销可能存在的定时等待。
    stack->set_io_blocked(false);
    // 定时等待同时计入两项，恢复时同步扣除。
    if (stack->is_interval_waiting()) {
      --(*interval_wait_count);
    }
  }
  // 清掉定时标志，下一轮可重新判断等待类型。
  stack->set_interval_wait(false);
  // 未结束的栈才有下一次执行机会。
  if (!stack->is_done()) {
    // 已排队时不重复追加，避免一次恢复产生多个就绪节点。
    if (!stack->is_scheduled) {
      scheduled_stacks.push_back(stack);
      stack->set_is_scheduled(true);
    }
  } else {
    // 已完成则先从活动集合摘除，再放下调度引用。
    context_stacks.erase(stack);
    stack->put();
  }
}

// 对锁外发起的调度请求先取得管理器写锁。
void RGWCoroutinesManager::schedule(RGWCoroutinesEnv *env, RGWCoroutinesStack *stack)
{
  // 防止并发追加就绪节点和更新活动集合时相互覆盖。
  std::unique_lock wl{lock};
  _schedule(env, stack);
}

// 已持写锁时直接登记，避免调度循环递归取锁。
void RGWCoroutinesManager::_schedule(RGWCoroutinesEnv *env, RGWCoroutinesStack *stack)
{
  ceph_assert(ceph_mutex_is_wlocked(lock));
  // 检查排队标志与追加操作不可分开，否则同一栈可能重复入队。
  if (!stack->is_scheduled) {
    env->scheduled_stacks->push_back(stack);
    stack->set_is_scheduled(true);
  }
  // 即便已经排队也确保当前上下文的活动集合包含该栈。
  set<RGWCoroutinesStack *>& context_stacks = run_contexts[env->run_context];
  context_stacks.insert(stack);
}

// 由协程把休眠请求转给实际承载它的栈。
void RGWCoroutinesManager::set_sleeping(RGWCoroutine *cr, bool flag)
{
  cr->set_sleeping(flag);
}

// 通过协程所属栈把完成标识交给完成管理器。
void RGWCoroutinesManager::io_complete(RGWCoroutine *cr, const rgw_io_id& io_id)
{
  cr->io_complete(io_id);
}

// 在本次运行的活动集合中轮转就绪栈，并在无进展或达到窗口时等待通知。
int RGWCoroutinesManager::run(const DoutPrefixProvider *dpp, list<RGWCoroutinesStack *>& stacks)
{
  maybe_warn_about_blocking(dpp);

  int ret = 0;
  // 总阻塞数包含定时等待，限制并发时再扣除后者。
  int blocked_count = 0;
  int interval_wait_count = 0;
  bool canceled = false; // set on going_down
  // 环境借用本轮的局部就绪队列，只在运行期间有效。
  RGWCoroutinesEnv env;
  bool op_not_blocked;

  // 为本次运行分配独立编号，供新派生的栈加入同一上下文。
  uint64_t run_context = ++run_context_count;

  // 持写锁建立活动集合并初始化就绪队列。
  lock.lock();
  set<RGWCoroutinesStack *>& context_stacks = run_contexts[run_context];
  list<RGWCoroutinesStack *> scheduled_stacks;
  // 输入栈先登记为活动，再按输入次序排队并标记。
  for (auto& st : stacks) {
    context_stacks.insert(st);
    scheduled_stacks.push_back(st);
    st->set_is_scheduled(true);
  }
  // 后续帧通过这份环境访问同一管理器和队列。
  env.run_context = run_context;
  env.manager = this;
  env.scheduled_stacks = &scheduled_stacks;

  // 每轮推进一个就绪栈，停止标志会阻止下一轮执行。
  for (list<RGWCoroutinesStack *>::iterator iter = scheduled_stacks.begin(); iter != scheduled_stacks.end() && !going_down;) {
    RGWCompletionManager::io_completion io;
    RGWCoroutinesStack *stack = *iter;
    // 弹出队首前先保存下一位置，避免迭代器随节点失效。
    ++iter;
    scheduled_stacks.pop_front();

    // 旧队列项可能对应已完成的栈，查不到时跳过解引用。
    if (context_stacks.find(stack) == context_stacks.end()) {
      /* stack was probably schedule more than once due to IO, but was since complete */
      goto next;
    }
    // 将当前执行目标公开给本次运行的协程。
    env.stack = stack;

    // 执行业务代码前释放写锁，允许帧内派生任务重新获取调度锁。
    lock.unlock();

    // 推进到让出或退栈，返回后再统一处理等待和完成。
    ret = stack->operate(dpp, &env);

    // 重新持锁后才能调整就绪标记和活动集合。
    lock.lock();

    // 本轮执行结束，后续分支可以重新安排该栈。
    stack->set_is_scheduled(false);
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "stack->operate() returned ret=" << ret << dendl;
    }

    if (stack->is_error()) {
      report_error(stack);
    }

    // 默认本轮不能立即续跑，仅无阻塞的未完成栈例外。
    op_not_blocked = false;

    // 输入输出等待优先记账，交由完成队列恢复。
    if (stack->is_io_blocked()) {
      ldout(cct, 20) << __func__ << ":" << " stack=" << (void *)stack << " is io blocked" << dendl;
      // 定时等待另计一份，限流时从总数中减去。
      if (stack->is_interval_waiting()) {
        interval_wait_count++;
      }
      blocked_count++;
    // 依赖其他栈、等待子任务或休眠时不自行入队。
    } else if (stack->is_blocked()) {
      /* do nothing, we'll re-add the stack when the blocking stack is done,
       * or when we're awaken
       */
      ldout(cct, 20) << __func__ << ":" << " stack=" << (void *)stack << " is_blocked_by_stack()=" << stack->is_blocked_by_stack()
	             << " is_sleeping=" << stack->is_sleeping() << " waiting_for_child()=" << stack->waiting_for_child() << dendl;
    // 栈结束后先通知依赖方，最后释放自己的调度引用。
    } else if (stack->is_done()) {
      ldout(cct, 20) << __func__ << ":" << " stack=" << (void *)stack << " is done" << dendl;
      RGWCoroutinesStack *s;
      // 逐个取出直接依赖本栈的等待者并解除双向关系。
      while (stack->unblock_stack(&s)) {
	// 其余栈依赖也已解除且尚未结束才继续处理。
	if (!s->is_blocked_by_stack() && !s->is_done()) {
	  // 等待者仍受输入输出阻塞时计入等待而不直接排队。
	  if (s->is_io_blocked()) {
            // 此处分支读取的是刚结束栈的定时标志，和上行检查的等待者不同。
            if (stack->is_interval_waiting()) {
              interval_wait_count++;
            }
	    blocked_count++;
	  } else {
	    // 已持调度锁，直接把可恢复的等待者加入队尾。
	    s->_schedule();
	  }
	}
      }
      // 等待任一子任务的父栈通过独立标志唤醒。
      if (stack->parent && stack->parent->waiting_for_child()) {
        // 先撤销等待标记，再让父栈恢复收集结果。
        stack->parent->set_wait_for_child(false);
        stack->parent->_schedule();
      }
      // 先取消活动资格，防止后续完成再访问已释放的栈。
      context_stacks.erase(stack);
      stack->put();
      // 清空局部指针，避免后面的计数重置访问已释放对象。
      stack = NULL;
    } else {
      // 未完成且未阻塞时轮转到队尾，给其他栈执行机会。
      op_not_blocked = true;
      stack->run_count++;
      stack->_schedule();
    }

    // 阻塞打断连续运行计数，已释放的栈跳过更新。
    if (!op_not_blocked && stack) {
      stack->run_count = 0;
    }

    // 先非阻塞取尽已到达的通知，避免在仍有完成可用时进入等待。
    while (completion_mgr->try_get_next(&io)) {
      // 每条通知都需重新核对栈归属和当前等待标识。
      handle_unblocked_stack(context_stacks, scheduled_stacks, io, &blocked_count, &interval_wait_count);
    }

    /*
     * only account blocked operations that are not in interval_wait, these are stacks that
     * were put on a wait without any real IO operations. While we mark these as io_blocked,
     * these aren't really waiting for IOs
     */
    // 实际输入输出等待达到窗口时暂停推进其他栈。
    while (blocked_count - interval_wait_count >= ops_window) {
      // 阻塞取通知期间放开调度写锁，取到后重新加锁更新状态。
      lock.unlock();
      ret = completion_mgr->get_next(&io);
      lock.lock();
      if (ret < 0) {
       ldout(cct, 5) << "completion_mgr.get_next() returned ret=" << ret << dendl;
      }
      // Without this check, `get_next` will error with -ECANCELED and this loop will never exit.
      // 关闭会让空队列立即返回取消，必须跳出以免反复空转。
      if (going_down) {
        ldout(cct, 5) << __func__ << "(): was stopped, exiting" << dendl;
        ret = -ECANCELED;
        // 记住取消原因，后续退出主循环并统一撤销剩余栈。
        canceled = true;
        break;
      }
      // 消费完成后再用更新的计数判断窗口是否已腾出。
      handle_unblocked_stack(context_stacks, scheduled_stacks, io,
                             &blocked_count, &interval_wait_count);
    }

next:
    // 没有就绪栈但仍有等待时，定时事件同样能驱动下一轮。
    while (scheduled_stacks.empty() && blocked_count > 0) {
      // 等待完成管理器时不占用调度锁。
      lock.unlock();
      ret = completion_mgr->get_next(&io);
      lock.lock();
      if (ret < 0) {
        ldout(cct, 5) << "completion_mgr.get_next() returned ret=" << ret << dendl;
      }
      // 重新持锁后先检查关闭，避免用取消返回时未填充的记录。
      if (going_down) {
	ldout(cct, 5) << __func__ << "(): was stopped, exiting" << dendl;
	ret = -ECANCELED;
        canceled = true;
        break;
      }
      // 到达的事件可能只进入缓存，未产生就绪栈时继续等待。
      handle_unblocked_stack(context_stacks, scheduled_stacks, io, &blocked_count, &interval_wait_count);
      // 新节点可能追加到原先的空队列，重新取得首位置。
      iter = scheduled_stacks.begin();
    }
    // 取消路径直接转入剩余栈的统一收尾。
    if (canceled) {
      break;
    }

    // 到达原有队尾后从更新过的队首继续轮转。
    if (iter == scheduled_stacks.end()) {
      iter = scheduled_stacks.begin();
    }
  }

  // 非关闭状态下没有可运行或可等事件却仍有活动栈，视为死锁。
  if (!context_stacks.empty() && !going_down) {
    JSONFormatter formatter(true);
    formatter.open_array_section("context_stacks");
    for (auto& s : context_stacks) {
      ::encode_json("entry", *s, &formatter);
    }
    formatter.close_section();
    lderr(cct) << __func__ << "(): ERROR: deadlock detected, dumping remaining coroutines:\n";
    formatter.flush(*_dout);
    *_dout << dendl;
    ceph_assert(context_stacks.empty() || going_down); // assert on deadlock
  }

  // 退出时逐个撤销残留栈，释放本次运行持有的引用。
  for (auto stack : context_stacks) {
    ldout(cct, 20) << "clearing stack on run() exit: stack=" << (void *)stack << " nref=" << stack->get_nref() << dendl;
    stack->cancel();
  }
  // 清除上下文索引后才能释放保护它的写锁。
  run_contexts.erase(run_context);
  lock.unlock();

  return ret;
}

// 单个根协程也通过栈列表执行，额外保留引用以读取最终结果。
int RGWCoroutinesManager::run(const DoutPrefixProvider *dpp, RGWCoroutine *op)
{
  // 空操作不创建运行上下文。
  if (!op) {
    return 0;
  }
  list<RGWCoroutinesStack *> stacks;
  // 创建空栈后将根协程压入作为首帧。
  RGWCoroutinesStack *stack = allocate_stack();
  // 根帧退栈会释放一次引用，另留一次供运行结束后读取。
  op->get();
  stack->call(op);

  stacks.push_back(stack);

  // 复用多栈调度循环，先检查调度返回值。
  int r = run(dpp, stacks);
  // 调度失败时保留其错误，不再以协程结果覆盖。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "run(stacks) returned r=" << r << dendl;
  } else {
    // 调度未报错时取根协程自身保存的返回码。
    r = op->get_ret_status();
  }
  // 读取结束后释放额外保留的根协程引用。
  op->put();

  return r;
}

// 为一次异步操作创建带目标栈的通知器。
RGWAioCompletionNotifier *RGWCoroutinesManager::create_completion_notifier(RGWCoroutinesStack *stack)
{
  // 新编号配全通道掩码，完成后由等待条件决定是否恢复。
  rgw_io_id io_id{get_next_io_id(), -1};
  // 回调只携带栈地址，栈是否仍活动由调度循环核对。
  RGWAioCompletionNotifier *cn = new RGWAioCompletionNotifier(completion_mgr, io_id, (void *)stack);
  // 先登记到可撤销集合，再交给调用者提交操作。
  completion_mgr->register_completion_notifier(cn);
  return cn;
}

void RGWCoroutinesManager::dump(Formatter *f) const {
  std::shared_lock rl{lock};

  f->open_array_section("run_contexts");
  for (auto& i : run_contexts) {
    f->open_object_section("context");
    ::encode_json("id", i.first, f);
    f->open_array_section("entries");
    for (auto& s : i.second) {
      ::encode_json("entry", *s, f);
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
}

// 仅分配关联本管理器的空栈，压帧和排队由调用者完成。
RGWCoroutinesStack *RGWCoroutinesManager::allocate_stack() {
  return new RGWCoroutinesStack(cct, this);
}

string RGWCoroutinesManager::get_id()
{
  if (!id.empty()) {
    return id;
  }
  stringstream ss;
  ss << (void *)this;
  return ss.str();
}

void RGWCoroutinesManagerRegistry::add(RGWCoroutinesManager *mgr)
{
  std::unique_lock wl{lock};
  if (managers.find(mgr) == managers.end()) {
    managers.insert(mgr);
    get();
  }
}

void RGWCoroutinesManagerRegistry::remove(RGWCoroutinesManager *mgr)
{
  std::unique_lock wl{lock};
  if (managers.find(mgr) != managers.end()) {
    managers.erase(mgr);
    put();
  }
}

RGWCoroutinesManagerRegistry::~RGWCoroutinesManagerRegistry()
{
  AdminSocket *admin_socket = cct->get_admin_socket();
  if (!admin_command.empty()) {
    admin_socket->unregister_commands(this);
  }
}

int RGWCoroutinesManagerRegistry::hook_to_admin_command(const string& command)
{
  AdminSocket *admin_socket = cct->get_admin_socket();
  if (!admin_command.empty()) {
    admin_socket->unregister_commands(this);
  }
  admin_command = command;
  int r = admin_socket->register_command(admin_command, this,
				     "dump current coroutines stack state");
  if (r < 0) {
    lderr(cct) << "ERROR: fail to register admin socket command (r=" << r << ")" << dendl;
    return r;
  }
  return 0;
}

int RGWCoroutinesManagerRegistry::call(std::string_view command,
				       const cmdmap_t& cmdmap,
				       const bufferlist&,
				       Formatter *f,
				       std::ostream& ss,
				       bufferlist& out) {
  std::shared_lock rl{lock};
  ::encode_json("cr_managers", *this, f);
  return 0;
}

void RGWCoroutinesManagerRegistry::dump(Formatter *f) const {
  f->open_array_section("coroutine_managers");
  for (auto m : managers) {
    ::encode_json("entry", *m, f);
  }
  f->close_section();
}

// 将被调协程压入同一栈，结果在退栈时写回当前帧。
void RGWCoroutine::call(RGWCoroutine *op)
{
  // 有实际操作才改变栈顶。
  if (op) {
    stack->call(op);
  } else {
    // the call()er expects this to set a retcode
    // 空操作按成功返回，覆盖先前调用留下的结果。
    retcode = 0;
  }
}

// 以当前帧为收集者派生独立栈，等待选项决定是否建立依赖。
RGWCoroutinesStack *RGWCoroutine::spawn(RGWCoroutine *op, bool wait)
{
  return stack->spawn(this, op, wait);
}

// 只扫描当前帧拥有的子栈，可保留指定栈并输出最后回收的编号。
bool RGWCoroutine::collect(int *ret, RGWCoroutinesStack *skip_stack, uint64_t *stack_id) /* returns true if needs to be called again */
{
  return stack->collect(this, ret, skip_stack, stack_id);
}

// 尝试从当前帧的子任务中取走一个已完成项。
bool RGWCoroutine::collect_next(int *ret, RGWCoroutinesStack **collected_stack) /* returns true if found a stack to collect */
{
  return stack->collect_next(this, ret, collected_stack);
}

// 将相对等待交给栈登记，调用者仍需让出执行。
int RGWCoroutine::wait(const utime_t& interval)
{
  return stack->wait(interval);
}

// 只有确实需要下一次子栈完成通知时才挂起父栈。
void RGWCoroutine::wait_for_child()
{
  /* should only wait for child if there is a child that is not done yet, and no complete children */
  // 没有子栈就不会再有相应唤醒事件。
  if (spawned.entries.empty()) {
    return;
  }
  // 逐一查看待收集项，只要已有完成就可直接安排收集。
  for (vector<RGWCoroutinesStack *>::iterator iter = spawned.entries.begin(); iter != spawned.entries.end(); ++iter) {
    if ((*iter)->is_done()) {
      return;
    }
  }
  // 所有子任务都未结束，下一次子栈退出将清除此标记。
  stack->set_wait_for_child(true);
}

string RGWCoroutine::to_str() const
{
  return typeid(*this).name();
}

ostream& operator<<(ostream& out, const RGWCoroutine& cr)
{
  out << "cr:s=" << (void *)cr.get_stack() << ":op=" << (void *)&cr << ":" << typeid(cr).name();
  return out;
}

// 将待收集数量降到指定阈值，可跳过一个保留栈。
bool RGWCoroutine::drain_children(int num_cr_left,
                                  RGWCoroutinesStack *skip_stack,
                                  std::optional<std::function<void(uint64_t stack_id, int ret)> > cb)
{
  bool done = false;
  // 保留数量不能为负，后续要与无符号容器长度比较。
  ceph_assert(num_cr_left >= 0);
  // 显式保留一个子栈时至少要给它留下一个名额。
  if (num_cr_left == 0 && skip_stack) {
    num_cr_left = 1;
  }
  // 使用独立于主协程的恢复位置，跨多轮让出继续收集。
  reenter(&drain_status.cr) {
    // 只在数量超过阈值时启动扫描，一次可能回收多个完成项。
    while (num_spawned() > (size_t)num_cr_left) {
      // 先让出执行，若已有完成则无需真正挂起父栈。
      yield wait_for_child();
      int ret;
      uint64_t stack_id;
      bool again = false;
      do {
        // 批量扫描在首个错误处停下，返回值指示是否还有未扫描的尾部。
        again = collect(&ret, skip_stack, &stack_id);
        // 此重载记录子任务错误，继续回收其他任务。
        if (ret < 0) {
            ldout(cct, 10) << "collect() returned ret=" << ret << dendl;
            /* we should have reported this error */
            log_error() << "ERROR: collect() returned error (ret=" << ret << ")";
        }
        // 回调按收集调用触发，只有实际回收过条目时编号才被赋值。
        if (cb) {
          (*cb)(stack_id, ret);
        }
      } while (again);
    }
    // 达到保留阈值后返回真，外层宏才结束反复让出。
    done = true;
  }
  return done;
}

// 允许回调筛选收集结果，并通过持久状态通知外层协程退出。
bool RGWCoroutine::drain_children(int num_cr_left,
                                  std::optional<std::function<int(uint64_t stack_id, int ret)> > cb)
{
  bool done = false;
  // 用非负阈值控制本轮允许保留的子栈数量。
  ceph_assert(num_cr_left >= 0);

  // 跨让出保存收集进度，避免从主协程入口重新开始。
  reenter(&drain_status.cr) {
    // 每次恢复后按当前调用的阈值决定是否还要等子任务。
    while (num_spawned() > (size_t)num_cr_left) {
      // 任一子栈完成即可继续，已有完成项时只让出一次。
      yield wait_for_child();
      int ret;
      uint64_t stack_id;
      bool again = false;
      do {
        // 不跳过指定栈，批次遇错后按返回标志继续扫描尾部。
        again = collect(&ret, nullptr, &stack_id);
        // 先记录原始错误，是否终止父任务由回调结果决定。
        if (ret < 0) {
          ldout(cct, 10) << "collect() returned ret=" << ret << dendl;
          /* we should have reported this error */
          log_error() << "ERROR: collect() returned error (ret=" << ret << ")";
        }
        // 首次要求退出后不再调用过滤回调，以保留最初的错误。
        if (cb && !drain_status.should_exit) {
          // 传入本次扫描最后回收的编号及结果，扫描未回收时编号未赋值。
          int r = (*cb)(stack_id, ret);
          // 回调负值触发退出请求，非负值允许继续。
          if (r < 0) {
            // 退出标志和错误码跨让出保留，供外层宏读取。
            drain_status.ret = r;
            drain_status.should_exit = true;
            // 将本次调用的局部保留数改为零，重新进入函数时参数会再次传入。
            num_cr_left = 0; /* need to drain all */
          }
        }
      } while (again);
    }
    // 达到当前阈值后通知外层检查是否需要以错误结束。
    done = true;
  }
  return done;
}

// 已挂栈时才可按栈地址主动唤醒定时等待。
void RGWCoroutine::wakeup()
{
  if (stack) {
    stack->wakeup();
  }
}

// 从当前调用栈借用本次调度环境。
RGWCoroutinesEnv *RGWCoroutine::get_env() const
{
  return stack->get_env();
}

void RGWCoroutine::dump(Formatter *f) const {
  if (!description.str().empty()) {
    encode_json("description", description.str(), f);
  }
  encode_json("type", to_str(), f);
  if (!spawned.entries.empty()) {
    f->open_array_section("spawned");
    for (auto& i : spawned.entries) {
      char buf[32];
      snprintf(buf, sizeof(buf), "%p", (void *)i);
      encode_json("stack", string(buf), f);
    }
    f->close_section();
  }
  if (!status.history.empty()) {
    encode_json("history", status.history, f);
  }

  if (!status.status.str().empty()) {
    f->open_object_section("status");
    encode_json("status", status.status.str(), f);
    encode_json("timestamp", status.timestamp, f);
    f->close_section();
  }
}

// 正常路径未显式清理时在基类析构阶段调用本层清理实现。
RGWSimpleCoroutine::~RGWSimpleCoroutine()
{
  // 析构期间的虚调用不会再分派到已析构的派生类。
  if (!called_cleanup) {
    request_cleanup();
  }
}

// 在协程仍存活时调用派生类的请求清理钩子。
void RGWSimpleCoroutine::call_cleanup()
{
  // 先记下已调用状态，避免基类析构再次进入清理分支。
  called_cleanup = true;
  request_cleanup();
}

// 按初始化、提交、取结果、收尾的顺序推进，每个阶段都可让出执行。
int RGWSimpleCoroutine::operate(const DoutPrefixProvider *dpp)
{
  int ret = 0;
  // 从上轮让出点恢复，跨轮结果保存在成员中。
  reenter(this) {
    // 初始化只执行一次，重试从发送阶段开始。
    yield return state_init();

    // 上限包含首次发送，默认值一表示没有额外尝试。
    for (tries = 0; tries < max_eio_retries; tries++) {
      // 提交成功后栈等待完成通知，提交失败直接到错误终态。
      yield return state_send_request(dpp);
      // 恢复后由具体操作读取真实结果，供下一轮判断。
      yield return state_request_complete();

      // 仅完成阶段返回内部错误且还有次数时才重新发送。
      if (op_ret == -ERR_INTERNAL_ERROR && tries < max_eio_retries - 1) {
        ldout(cct, 20) << "request IO error. retries=" << tries << dendl;
        continue;
      // 最后一次仍失败时清理请求并把保存的错误交给调用帧。
      } else if (op_ret < 0) {
        call_cleanup();
        return set_state(RGWCoroutine_Error, op_ret);
      }
      // 成功后跳过剩余尝试。
      break;
    }

    // 先运行请求收尾钩子，若它失败则不会进入后续成功路径。
    yield return state_all_complete();
    // 等待并回收剩余子任务后才清理请求。
    drain_all();
    call_cleanup();
    // 所有成功阶段结束后设置终态，允许栈弹出本帧。
    return set_state(RGWCoroutine_Done, ret);
  }
  return 0;
}

// 运行派生类的前置准备，失败时无需等待异步事件。
int RGWSimpleCoroutine::state_init()
{
  // 在进入尝试循环前准备共享的请求状态。
  int ret = init();
  // 初始化失败也可能已经取得资源，先清理再标记错误。
  if (ret < 0) {
    call_cleanup();
    return set_state(RGWCoroutine_Error, ret);
  }
  return 0;
}

// 将同步提交失败与成功提交后的等待分开处理。
int RGWSimpleCoroutine::state_send_request(const DoutPrefixProvider *dpp)
{
  // 由派生类建立回调并发起具体操作。
  int ret = send_request(dpp);
  // 提交阶段的负值直接结束，不能依赖之后还有完成通知。
  if (ret < 0) {
    call_cleanup();
    return set_state(RGWCoroutine_Error, ret);
  }
  // 提交成功仅表示可等待，实际结果由恢复阶段读取。
  return io_block(0);
}

// 完成事件驱动结果检查，将可重试错误留给外层循环决策。
int RGWSimpleCoroutine::state_request_complete()
{
  // 保存结果以跨过下一次让出，通知本身不带业务返回码。
  op_ret = request_complete();
  // 除内部错误外的负值在此清理并终止，包括普通的 -EIO。
  if (op_ret < 0 && op_ret != -ERR_INTERNAL_ERROR) {
    call_cleanup();
    return set_state(RGWCoroutine_Error, op_ret);
  }
  // 暂未进入终态时返回零，内部错误仍保存在成员中。
  return 0;
}

// 请求成功后执行派生类的最终处理。
int RGWSimpleCoroutine::state_all_complete()
{
  // 收尾返回值独立于此前提交和完成阶段的状态。
  int ret = finish();
  // 收尾失败不再重发已完成的请求，清理后回传错误。
  if (ret < 0) {
    call_cleanup();
    return set_state(RGWCoroutine_Error, ret);
  }
  return 0;
}


