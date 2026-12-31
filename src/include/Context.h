// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_CONTEXT_H
#define CEPH_CONTEXT_H

#include "common/dout.h"

#include <functional>
#include <list>
#include <memory>

#ifdef DEBUG_GATHER
#include <set>
#endif

#include <boost/function.hpp>
#include <boost/system/error_code.hpp>

#include "common/error_code.h"

#include "include/ceph_assert.h"
#include "common/ceph_mutex.h"

#ifdef DEBUG_GATHER
#include "include/container_ios.h"
#endif

#define mydout(cct, v) lgeneric_subdout(cct, context, v)

/*
 * GenContext - abstract callback class
 */
// 泛型回调把结果类型交给调用方选择，正常完成一次便销毁自身。
template <typename T>
class GenContext {
  // 禁止复制和赋值，避免同一份完成责任落到多个对象上。
  GenContext(const GenContext& other);
  const GenContext& operator=(const GenContext& other);

 protected:
  // 派生类在对象仍存活时接收结果。
  virtual void finish(T t) = 0;

 public:
  // 创建尚未接收结果的回调。
  GenContext() {}
  // 经基类指针释放时也要析构派生类持有的资源。
  virtual ~GenContext() {}       // we want a virtual destructor!!!

  // 调用方交出回调后不能再访问它。
  template <typename C>
  void complete(C &&t) {
    // 保留实参的值类别，让结果可以移动到接收方。
    finish(std::forward<C>(t));
    // 只有 finish 正常返回才执行自删除。
    delete this;
  }

  // 适配带参数的可调用接口，异常不能越过此入口。
  template <typename C>
  void operator()(C &&t) noexcept {
    complete(std::forward<C>(t));
  }

  // 结果类型可默认构造时才提供无参调用形式。
  template<typename U = T>
  auto operator()() noexcept
    -> typename std::enable_if<std::is_default_constructible<U>::value,
			       void>::type {
    // 用值初始化的结果走同一完成路径。
    complete(T{});
  }


  // 返回借用引用，复制包装器不会延长回调寿命。
  std::reference_wrapper<GenContext> func() {
    return std::ref(*this);
  }
};

// 独占指针负责未交付时的清理，调用自删除入口前应先释放所有权。
template <typename T>
using GenContextURef = std::unique_ptr<GenContext<T> >;

/*
 * Context - abstract callback class
 */
class Finisher;
// 整数结果回调允许派生类改写完成时的加锁和销毁方式。
class Context {
  // 不允许通过复制或赋值重复持有一次性回调的状态。
  Context(const Context& other);
  const Context& operator=(const Context& other);

 protected:
  // 由派生类决定如何消费成功值或负错误码。
  virtual void finish(int r) = 0;

  // variant of finish that is safe to call "synchronously."  override should
  // return true.
  // 默认拒绝在当前调用环境中同步执行。
  virtual bool sync_finish(int r) {
    return false;
  }

 public:
  // 构造本身不会调度任何工作。
  Context() {}
  // 允许取消方通过基类指针释放派生对象。
  virtual ~Context() {}       // we want a virtual destructor!!!
  // 基类直接在调用线程执行，返回后原指针失效。
  virtual void complete(int r) {
    // 先交付结果，让派生类仍能访问成员。
    finish(r);
    // 收回回调对象及其持有的资源。
    delete this;
  }
  // 返回值表示是否已消费回调，与操作结果的正负无关。
  virtual bool sync_complete(int r) {
    // 只有派生类确认已同步处理，才在此释放对象。
    if (sync_finish(r)) {
      delete this;
      return true;
    }
    // 未处理时仍由调用方安排后续完成。
    return false;
  }
  // 把错误类别转换为 Ceph 整数结果，再分派到虚函数。
  void complete(boost::system::error_code ec) {
    complete(ceph::from_error_code(ec));
  }
  // 供传递错误码的异步接口直接调用。
  void operator()(boost::system::error_code ec) noexcept {
    complete(ec);
  }

  // 无参调用按成功完成。
  void operator()() noexcept {
    complete({});
  }

  // 按引用适配可调用接口，完成后所有副本都失效。
  std::reference_wrapper<Context> func() {
    return std::ref(*this);
  }
};

/**
 * Simple context holding a single object
 */
// 借助回调的生命周期保存一个对象。
template<class T>
class ContainerContext : public Context {
  // 按模板实参保存值或引用，引用不会延长原对象寿命。
  T obj;
public:
  // 从传入的左值初始化成员。
  ContainerContext(T &obj) : obj(obj) {}
  // 忽略状态，成员清理由随后发生的析构承担。
  void finish(int r) override {}
};
// 从实参推导存储类型，传入左值时可能保留引用。
template <typename T>
ContainerContext<T> *make_container_context(T &&t) {
  return new ContainerContext<T>(std::forward<T>(t));
}

// 转发完成结果期间让附带的值仍然有效。
template <class T>
struct Wrapper : public Context {
  // 可选的下一层回调，仅在正常执行 finish 时转交结果。
  Context *to_run;
  // 附带成员随外层回调一起析构。
  T val;
  // 同时记录接收方和需要保留的值。
  Wrapper(Context *to_run, T val) : to_run(to_run), val(val) {}
  // 在外层自删除之前调用内层完成入口。
  void finish(int r) override {
    // 空指针表示只需维持附带成员的生命周期。
    if (to_run)
      to_run->complete(r);
  }
};
// 用对象析构作为一次成功通知的触发点。
struct RunOnDelete {
  // 保存待通知的回调，允许为空。
  Context *to_run;
  // 构造时只登记，尚不触发完成。
  RunOnDelete(Context *to_run) : to_run(to_run) {}
  // 析构所在的线程负责发出通知。
  ~RunOnDelete() {
    // 有接收方时固定传零，不传递其他操作的错误。
    if (to_run)
      to_run->complete(0);
  }
};
// 共享持有时由最后一次释放触发析构。
typedef std::shared_ptr<RunOnDelete> RunOnDeleteRef;

// 把接受整数或无参数的函数对象接入统一完成接口。
template <typename T>
class LambdaContext : public Context {
public:
  // 转发闭包，让捕获的状态随回调保存。
  LambdaContext(T &&t) : t(std::forward<T>(t)) {}
  // 根据可调用签名在编译期选择传参方式。
  void finish(int r) override {
    // 同时支持两种签名时优先传入实际结果。
    if constexpr (std::is_invocable_v<T, int>)
      t(r);
    else
      // 无参闭包无法从此调用获知失败原因。
      t();
  }
private:
  // 保存完成时要执行的函数对象或其引用。
  T t;
};

// 在堆上构造适合由 complete 自行释放的闭包回调。
template <typename T>
LambdaContext<T> *make_lambda_context(T &&t) {
  return new LambdaContext<T>(std::move(t));
}

// 将指定类型的完成值转交给闭包。
template <typename F, typename T>
struct LambdaGenContext : GenContext<T> {
  // 保存接收泛型结果的可调用对象。
  F f;
  // 按闭包类型转发初始化，保留其捕获状态。
  LambdaGenContext(F &&f) : f(std::forward<F>(f)) {}
  // 按结果类型转发，允许接收方取得值的所有权。
  void finish(T t) override {
    f(std::forward<T>(t));
  }
};
// 返回独占句柄，未交付的闭包能随句柄一起释放。
template <typename T, typename F>
GenContextURef<T> make_gen_lambda_context(F &&f) {
  return GenContextURef<T>(new LambdaGenContext<F, T>(std::move(f)));
}

/*
 * finish and destroy a list of Contexts
 */
// 按原容器顺序完成进入函数时已有的这一批回调。
template<class C>
inline void finish_contexts(CephContext *cct, C& finished, int result = 0)
{
  // 空批次无需建立临时容器。
  if (finished.empty())
    return;

  C ls;
  // 先移出整批指针，回调重入时追加的项目留给下次处理。
  ls.swap(finished); // swap out of place to avoid weird loops

  if (cct)
    mydout(cct,10) << ls.size() << " contexts to finish with " << result << dendl;
  // 逐一消费本地批次，每个指针都必须仍可完成。
  for (Context* c : ls) {
    if (cct)
      mydout(cct,10) << "---- " << c << dendl;
    // 所有接收方得到同一个结果，完成后不再访问该对象。
    c->complete(result);
  }
}

// 需要提供完成对象但无需业务动作时使用。
class C_NoopContext : public Context {
public:
  // 丢弃结果，仍沿用基类的自删除路径。
  void finish(int r) override { }
};


// 在调用方指定的互斥锁内完成被包装的回调。
struct C_Lock : public Context {
  // 借用保护下游共享状态的锁，它必须活到解锁之后。
  ceph::mutex *lock;
  // 持有尚未完成的对象，空值表示没有待办回调。
  Context *fin;
  // 绑定锁与接收方，构造时不占锁。
  C_Lock(ceph::mutex *l, Context *c) : lock(l), fin(c) {}
  // 外层被直接销毁时清理尚未转交的回调。
  ~C_Lock() override {
    // 取消路径只删除对象，不调用其完成逻辑。
    delete fin;
  }
  // 把加锁范围限制在下游完成和清空指针期间。
  void finish(int r) override {
    // 没有接收方时也无需访问锁。
    if (fin) {
      // 与使用同一把锁的状态修改互斥，下游不得再次获取这把非递归锁。
      std::lock_guard l{*lock};
      // 持锁交付结果，下游可能立即删除自己。
      fin->complete(r);
      // 清空已消费的指针，避免外层析构重复释放。
      fin = NULL;
    }
  }
};

/*
 * C_Contexts - set of Contexts
 *
 * ContextType must be an ancestor class of ContextInstanceType, or the same class.
 * ContextInstanceType must be default-constructable.
 */
// 把多个接收方合为一个完成入口，向每个成员分发相同结果。
template <class ContextType, class ContextInstanceType, class Container = std::list<ContextType *>>
class C_ContextsBase : public ContextInstanceType {
public:
  // 可空的日志上下文，不参与回调调度。
  CephContext *cct;
  // 保存已接管但尚未分发的回调指针。
  Container contexts;

  // 从空批次开始，记录完成时使用的上下文。
  C_ContextsBase(CephContext *cct_)
    : cct(cct_)
  {
  }
  // 未完成就销毁批次时取消剩余成员。
  ~C_ContextsBase() override {
    // 只遍历尚未被移出分发的对象，直接释放而不通知。
    for (auto c : contexts) {
      delete c;
    }
  }
  // 追加一个由批次负责完成或销毁的对象。
  void add(ContextType* c) {
    contexts.push_back(c);
  }
  // 接管来源容器中的全部指针，保留已有成员的顺序。
  void take(Container& ls) {
    Container c;
    // 先把来源置空，明确后续由本批次清理。
    c.swap(ls);
    // 标准链表可以直接把节点接到末尾。
    if constexpr (std::is_same_v<Container, std::list<ContextType *>>) {
      contexts.splice(contexts.end(), c);
    } else {
      // 其他容器按顺序追加指针，临时容器销毁不删除所指对象。
      contexts.insert(contexts.end(), c.begin(), c.end());
    }
  }
  // 批次外壳跳过中间基类的定制完成动作。
  void complete(int r) override {
    // Neuter any ContextInstanceType custom complete(), because although
    // I want to look like it, I don't actually want to run its code.
    // 显式调用基类仍会虚分派到本批次的 finish。
    Context::complete(r);
  }
  // 分发前移空成员容器，析构时不会再删除已完成的指针。
  void finish(int r) override {
    finish_contexts(cct, contexts, r);
  }
  // 查询当前是否还有待分发的成员。
  bool empty() { return contexts.empty(); }

  // 将一组回调收拢为至多一个可交付指针。
  template<class C>
  static ContextType *list_to_context(C& cs) {
    // 空输入没有需要调用的接收方。
    if (cs.size() == 0) {
      return 0;
    // 只有一个对象时直接转移原指针，省去外壳。
    } else if (cs.size() == 1) {
      ContextType *c = cs.front();
      // 清掉来源中的记录，防止再次分发。
      cs.clear();
      return c;
    } else {
      // 多个接收方共用一个新批次，无需提供日志上下文。
      C_ContextsBase<ContextType, ContextInstanceType> *c(new C_ContextsBase<ContextType, ContextInstanceType>(0));
      // 将整组指针交给新建的外壳。
      c->take(cs);
      return c;
    }
  }
};

// 普通整数回调使用默认链表保存批次。
typedef C_ContextsBase<Context, Context> C_Contexts;

/*
 * C_Gather
 *
 * ContextType must be an ancestor class of ContextInstanceType, or the same class.
 * ContextInstanceType must be default-constructable.
 *
 * BUG:? only reports error from last sub to have an error return
 */
// 汇合多个子回调，只有激活且待完成数归零才通知最终接收方。
template <class ContextType, class ContextInstanceType>
class C_GatherBase {
private:
  // 借用创建方的上下文记录汇合过程。
  CephContext *cct;
  // 零表示尚无失败，正返回值不会成为汇合结果。
  int result = 0;
  // 最终接收方可稍后设置，收尾时只交付一次。
  ContextType *onfinish;
#ifdef DEBUG_GATHER
  std::set<ContextType*> waitfor;
#endif
  // 累计创建数只增不减，用于区分从未提交和已经完成。
  uint64_t sub_created_count = 0;
  // 尚未回报的子项数，正常完成和直接析构都会扣减。
  uint64_t sub_existing_count = 0;
  // 创建、激活和子项回报共用此锁，避免两个线程同时判定自己负责收尾。
  mutable ceph::recursive_mutex lock =
    ceph::make_recursive_mutex("C_GatherBase::lock"); // disable lockdep
  // 激活后禁止追加子项，之前即使计数归零也必须等待。
  bool activated = false;

  // 在同一临界区内扣减计数、记录错误并判断能否收尾。
  void sub_finish(ContextType* sub, int r) {
    // 与创建方登记子项及关闭登记的操作串行化。
    lock.lock();
#ifdef DEBUG_GATHER
    ceph_assert(waitfor.count(sub));
    waitfor.erase(sub);
#endif
    // 每个子对象仅在首次回报时扣减一次。
    --sub_existing_count;
    mydout(cct,10) << "C_GatherBase " << this << ".sub_finish(r=" << r << ") " << sub
#ifdef DEBUG_GATHER
		    << " (remaining " << waitfor << ")"
#endif
		    << dendl;
    // 只保留按持锁回报顺序遇到的首个负值，后续错误不会覆盖它。
    if (r < 0 && result == 0)
      result = r;
    // 尚未激活就交给激活者复查，仍有子项则等最后一项。
    if ((activated == false) || (sub_existing_count != 0)) {
      // 等待条件未满足时释放锁，让其他路径继续登记或回报。
      lock.unlock();
      return;
    }
    // 先解锁再执行外部回调，防止销毁仍被持有的锁。
    lock.unlock();
    // 此路径是激活后最后一个回报者，调用后汇合对象失效。
    delete_me();
  }

  // 由满足两个收尾条件的唯一线程调用。
  void delete_me() {
    // 未指定最终回调时仍需释放汇合对象。
    if (onfinish) {
      // 直接调用接收方，是否另行排队取决于其实现。
      onfinish->complete(result);
      onfinish = 0;
    }
    // 此后构建器中保存的地址也不能再解引用。
    delete this;
  }

  // 每个子对象代表一次尚未结清的回报。
  class C_GatherSub : public ContextInstanceType {
    // 非空表示析构前还欠汇合器一次通知。
    C_GatherBase *gather;
  public:
    // 将子项关联到登记它的汇合器。
    C_GatherSub(C_GatherBase *g) : gather(g) {}
    // 子项只负责记账，把定制完成逻辑留给最终接收方。
    void complete(int r) override {
      // Cancel any customized complete() functionality
      // from the Context subclass we're templated for,
      // we only want to hit that in onfinish, not at each
      // sub finish.  e.g. MDSInternalContext.
      // 通过基类执行本子项的 finish 并删除子项。
      Context::complete(r);
    }
    // 把实际结果交给汇合器，最后一次回报可能使其自毁。
    void finish(int r) override {
      gather->sub_finish(this, r);
      // 断开关联，随后的析构不再扣减计数。
      gather = 0;
    }
    // 直接删除未完成的子项也要解除等待。
    ~C_GatherSub() override {
      // 只有未回报过的子项才补报零，不会自动产生取消错误。
      if (gather)
	gather->sub_finish(this, 0);
    }
  };

public:
  // 允许先创建汇合器再补设接收方。
  C_GatherBase(CephContext *cct_, ContextType *onfinish_)
    : cct(cct_), onfinish(onfinish_)
  {
    mydout(cct,10) << "C_GatherBase " << this << ".new" << dendl;
  }
  // 最终通知已由收尾路径负责，析构不重复触发。
  ~C_GatherBase() {
    mydout(cct,10) << "C_GatherBase " << this << ".delete" << dendl;
  }
  // 在激活前补设唯一的最终回调。
  void set_finisher(ContextType *onfinish_) {
    // 与子项回报和激活共用锁，避免并发修改接收方。
    std::lock_guard l{lock};
    // 已有接收方时禁止覆盖其完成责任。
    ceph_assert(!onfinish);
    onfinish = onfinish_;
  }
  // 关闭登记，并检查是否所有子项都已提前完成。
  void activate() {
    // 在锁内与最后一个回报者决定由哪一方通知。
    lock.lock();
    // 同一批次只允许激活一次。
    ceph_assert(activated == false);
    // 先发布激活状态，使后续回报者可以负责收尾。
    activated = true;
    // 还有未完成项时释放锁并返回，不在创建线程等待。
    if (sub_existing_count != 0) {
      lock.unlock();
      return;
    }
    // 已无未完成项，解锁后可以立即执行最终回调。
    lock.unlock();
    delete_me();
  }
  // 为一项即将提交的工作登记一次完成责任。
  ContextType *new_sub() {
    // 将计数更新与激活检查放在同一把锁内。
    std::lock_guard l{lock};
    // 激活后汇合器随时可能被最后一个回报者销毁。
    ceph_assert(activated == false);
    // 同时增加历史总量和当前待完成量。
    sub_created_count++;
    sub_existing_count++;
    // 子对象持有回报地址，交付后由接收方完成或删除。
    ContextType *s = new C_GatherSub(this);
#ifdef DEBUG_GATHER
    waitfor.insert(s);
#endif
    mydout(cct,10) << "C_GatherBase " << this << ".new_sub is " << sub_created_count << " " << s << dendl;
    return s;
  }

  // 持锁读取剩余量，返回后其他线程仍可能继续回报。
  inline int get_sub_existing_count() const {
    std::lock_guard l{lock};
    return sub_existing_count;
  }

  // 持锁读取累计登记数，已完成项也包括在内。
  inline int get_sub_created_count() const {
    std::lock_guard l{lock};
    return sub_created_count;
  }
};

/*
 * The C_GatherBuilder remembers each C_Context created by
 * C_GatherBuilder.new_sub() in a C_Gather.  When a C_Context created
 * by new_sub() is complete(), C_Gather forgets about it.  When
 * C_GatherBuilder notices that there are no C_Context left in
 * C_Gather, it calls complete() on the C_Context provided as the
 * second argument of the constructor (finisher).
 *
 * How to use C_GatherBuilder:
 *
 * 1. Create a C_GatherBuilder on the stack
 * 2. Call gather_bld.new_sub() as many times as you want to create new subs
 *    It is safe to call this 0 times, or 100, or anything in between.
 * 3. If you didn't supply a finisher in the C_GatherBuilder constructor,
 *    set one with gather_bld.set_finisher(my_finisher)
 * 4. Call gather_bld.activate()
 *
 * Example:
 *
 * C_SaferCond all_done;
 * C_GatherBuilder gb(g_ceph_context, all_done);
 * j.submit_entry(1, first, 0, gb.new_sub()); // add a C_Context to C_Gather
 * j.submit_entry(2, first, 0, gb.new_sub()); // add a C_Context to C_Gather
 * gb.activate(); // consume C_Context as soon as they complete()
 * all_done.wait(); // all_done is complete() after all new_sub() are complete()
 *
 * The finisher may be called at any point after step 4, including immediately
 * from the activate() function.
 * The finisher will never be called before activate().
 *
 * Note: Currently, subs must be manually freed by the caller (for some reason.)
 */
// 栈上构建器延迟创建汇合器，激活后由汇合器独立收尾。
template <class ContextType, class GatherType>
class C_GatherBuilderBase
{
public:
  // 尚未决定完成动作时先创建空构建器。
  C_GatherBuilderBase(CephContext *cct_)
    : cct(cct_), c_gather(NULL), finisher(NULL), activated(false)
  {
  }
  // 预存最终接收方，首次登记时再交给汇合器。
  C_GatherBuilderBase(CephContext *cct_, ContextType *finisher_)
    : cct(cct_), c_gather(NULL), finisher(finisher_), activated(false)
  {
  }
  // 析构只检查移交状态，不等待在途子项。
  ~C_GatherBuilderBase() {
    // 只要创建过子项就必须显式激活，即使子项已全部回报。
    if (c_gather) {
      ceph_assert(activated); // Don't forget to activate your C_Gather!
    }
    else {
      // 从未创建子项时直接删除预存回调，不调用 complete。
      delete finisher;
    }
  }
  // 首次登记时分配汇合器，之后的子项共用同一计数。
  ContextType *new_sub() {
    // 只有首次创建才需要转交预存的最终接收方。
    if (!c_gather) {
      c_gather = new GatherType(cct, finisher);
    }
    // 返回给具体异步操作，由它负责交回结果。
    return c_gather->new_sub();
  }
  // 在所有子项登记完毕后调用，可能同步触发最终通知。
  void activate() {
    // 零子项直接返回，不会以成功状态通知接收方。
    if (!c_gather)
      return;
    // 创建过子项就必须先提供最终接收方。
    ceph_assert(finisher != NULL);
    // 先记录已移交，下一句可能使汇合器立即自毁。
    activated = true;
    // 激活后不得通过缓存的指针再次查询汇合器。
    c_gather->activate();
  }
  // 可以在首次登记前后设置最终回调，应在激活前完成。
  void set_finisher(ContextType *finisher_) {
    // 保存指针供首次创建或激活前检查使用。
    finisher = finisher_;
    // 已创建汇合器时还需把接收方登记到实际收尾者。
    if (c_gather)
      c_gather->set_finisher(finisher);
  }
  // 只借出内部地址，不延长汇合器寿命。
  GatherType *get() const {
    return c_gather;
  }
  // 仅表明曾经创建子项，无法判断现在还有多少项在途。
  bool has_subs() const {
    return (c_gather != NULL);
  }
  // 在移交之前查询累计登记数。
  int num_subs_created() {
    // 激活后指针可能悬空，禁止再访问计数。
    ceph_assert(!activated);
    // 尚未分配汇合器意味着从未登记。
    if (c_gather == NULL)
      return 0;
    return c_gather->get_sub_created_count();
  }
  // 在移交之前查询尚未回报的子项数。
  int num_subs_remaining() {
    // 只允许在汇合器仍由构建阶段保活时读取。
    ceph_assert(!activated);
    // 从未登记时也没有在途子项。
    if (c_gather == NULL)
      return 0;
    return c_gather->get_sub_existing_count();
  }

private:
  // 首次分配汇合器时传入的上下文。
  CephContext *cct;
  // 初始为空，移交后只保留曾经创建过的标记意义。
  GatherType *c_gather;
  // 首次登记前由构建器负责清理，之后由汇合器负责通知。
  ContextType *finisher;
  // 记录是否已履行激活责任，不表示最终回调已执行。
  bool activated;
};

// 使用普通整数回调作为子项和最终接收方。
typedef C_GatherBase<Context, Context> C_Gather;
// 为普通回调提供按需分配的栈上构建入口。
typedef C_GatherBuilderBase<Context, C_Gather > C_GatherBuilder;

// 让调用方按需取得具体类型的回调对象。
template <class ContextType>
class ContextFactory {
public:
  // 经工厂基类指针销毁时释放派生类资源。
  virtual ~ContextFactory() {}
  // 具体实现决定每次构造哪一种接收方。
  virtual ContextType *build() = 0;
};

// 把裸指针交给一次性闭包，未调用就销毁闭包时自动清理。
inline auto lambdafy(Context *c) {
  // 独占捕获避免多个闭包副本同时拥有回调。
  return [fin = std::unique_ptr<Context>(c)]
    (boost::system::error_code ec) mutable {
	   // 先解除独占所有权，再将转换后的结果交给可能自删除的对象。
	   fin.release()->complete(ceph::from_error_code(ec));
	 };
}


#undef mydout

#endif
