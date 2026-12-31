// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/Context.h"

/**
 * The Continuation interface is designed to help easily create multi-step
 * operations that share data without having to pass it around or create
 * custom Context classes for each step. To write a Continuation:
 * 1) create a child class with a function for each stage.
 * 2) Put all your shared data members into the class.
 * 3) In the constructor, register each function stage with set_callback().
 * 4) Whenever you need to provide a Context callback that activates the next
 * stage, call get_callback(stage_number). If you need to proceed to another
 * stage immediately, call immediate(stage, retcode) and return its result.
 *
 * To use a class:
 * 1) Construct the child class on the heap.
 * 2) Call begin().
 * 3) The destructor will be called once one of your functions returns true to
 * indicate it is done.
 *
 * Please note that while you can skip stages and get multiple Callback
 * objects at once, you *cannot* have any stage report that the Continuation
 * is completed while any other stage Callbacks are outstanding. It's best to
 * be serial unless you want to maintain your own metadata about which stages
 * are still pending.
 *
 * In fact, there are only two situations in which a stage should return
 * true while others are running:
 * 1) A Callback was issued and completed in the same thread,
 * 2) you called immediate(stage) and it is returning true.
 */

// 由堆上的同一对象保存多阶段共享数据，阶段执行和回调登记需由外部串行化。
class Continuation {
  // 集合包含已发出未返回和正在执行的阶段，同一阶段号不能表示多个并行回调。
  std::set<int> stages_in_flight;
  // 记录尚未退栈的阶段，避免内层同步完成时提前销毁外层对象。
  std::set<int> stages_processing;
  // 保存最终通知的返回码，与传给某一步的结果分开。
  int rval;
  // 默认收尾路径要完成的上下文，传空的派生类需自行实现收尾。
  Context *on_finish;
  // 记住内层已报告结束，即使外层随后返回假也不会漏掉收尾。
  bool reported_done;

  // 把一次 Context 完成通知转交给预先指定的阶段。
  class Callback : public Context {
    // 只借用宿主指针，因此宿主报告结束时不能遗留待触发的回调。
    Continuation *continuation;
    // 固定回调到达后要执行的阶段号。
    int stage_to_activate;
  public:
    // 在交给异步操作之前绑定宿主和下一阶段。
    Callback(Continuation *c, int stage) :
      continuation(c),
      stage_to_activate(stage) {}
    // Context 完成时转传本步结果，调用返回时宿主可能已经自毁。
    void finish(int r) override {
      continuation->continue_function(r, stage_to_activate);
    }
  };

protected:
  // 阶段成员函数接收上一步结果，返回真表示整项操作可以结束。
  typedef bool (Continuation::*stagePtr)(int r);
  /**
   * Continue immediately to the given stage. It will be executed
   * immediately, in the given thread.
   * @pre You are in a callback function.
   * @param stage The stage to execute
   * @param r The return code that will be provided to the next stage
   */
  // 在当前线程嵌套执行指定阶段，把结束标志交回外层。
  bool immediate(int stage, int r) {
    // 目标不能已有待回调的操作，也不能正在调用栈中执行。
    ceph_assert(!stages_in_flight.count(stage));
    ceph_assert(!stages_processing.count(stage));
    // 同步路径也登记两套集合，使嵌套调用遵守相同的退出条件。
    stages_in_flight.insert(stage);
    stages_processing.insert(stage);
    // 只执行本步，统一收尾留到外层回调退出。
    return _continue_function(r, stage);
  }

  /**
   * Obtain a Context * that when complete()ed calls back into the given stage.
   * @pre You are in a callback function.
   * @param stage The stage this Context should activate
   */
  // 先登记待执行阶段，再把一次性上下文交给异步完成方。
  Context *get_callback(int stage) {
    // 集合不会累计同号次数，调用方须避免重复发放同一阶段。
    stages_in_flight.insert(stage);
    // 正常调用 Context::complete 后由上下文自身释放这个包装对象。
    return new Callback(this, stage);
  }

  /**
   * Set the return code that is passed to the finally-activated Context.
   * @param new_rval The return code to use.
   */
  // 显式保存最终结果，阶段入参不会自动覆盖它。
  void set_rval(int new_rval) { rval = new_rval; }
  // 允许派生类在自定义收尾时取回最终结果。
  int get_rval() { return rval; }

  /**
   * Register member functions as associated with a given stage. Start
   * your stage IDs at 0 and make that one the setup phase.
   * @pre There are no other functions associated with the stage.
   * @param stage The stage to associate this function with
   * @param func The function to use
   */
  // 把阶段号绑定到派生类的成员函数。
  void set_callback(int stage, stagePtr func) {
    // 重复注册会改变已发出回调的目标，因此要求该编号尚未绑定。
    ceph_assert(callbacks.find(stage) == callbacks.end());
    callbacks[stage] = func;
  }
  
  /**
   * Called when the Continuation is done, as determined by a stage returning
   * true and us having finished all the currently-processing ones.
   */
   // 默认收尾要求构造时提供有效的完成上下文。
   virtual void _done() {
     // 先转交最终返回码，再清空可能已被 complete 释放的指针。
     on_finish->complete(rval);
     on_finish = NULL;
     return;
   }

private:
  // 按阶段号保存成员函数，实际执行对象始终是当前宿主。
  std::map<int, Continuation::stagePtr> callbacks;

  // 检查回调资格，执行阶段函数，并在函数返回后撤销本次登记。
  bool _continue_function(int r, int n) {
    // 只有先前登记过的阶段才可进入，并且必须已有对应函数。
    std::set<int>::iterator in_flight_iter = stages_in_flight.find(n);
    ceph_assert(in_flight_iter != stages_in_flight.end());
    ceph_assert(callbacks.count(n));
    // 在调用前取出成员函数指针，后续由当前对象执行。
    stagePtr p = callbacks[n];

    // 异步回调此时进入执行集合，同步路径复用已插入的项。
    [[maybe_unused]] auto [processing_iter, inserted] =
      stages_processing.insert(n);

    // 调用过程中可能同步进入其他阶段，不能在内层释放宿主。
    bool done = (this->*p)(r);
    // 只记录肯定的结束信号，保留更深层调用已经设置的标志。
    if (done)
      reported_done = true;

    // 本步退栈时先撤销执行标记，再解除在途记录。
    stages_processing.erase(processing_iter);
    stages_in_flight.erase(in_flight_iter);
    return done;
  }

  // 在回调边界判断是否已经可以通知调用方并释放整个对象。
  void continue_function(int r, int stage) {
    // 执行本阶段并清掉它的两项登记后再检查剩余阶段。
    bool done = _continue_function(r, stage);

    // 本步报告结束时，其余在途阶段只能是尚未退栈的外层调用。
    assert (!done ||
            stages_in_flight.size() == stages_processing.size());

    // 只有已收到结束信号且最外层也退出，才允许执行最终通知。
    if ((done || reported_done) && stages_processing.empty()) {
      // 先由虚函数完成业务收尾，派生类可在此释放持有的资源。
      _done();
      // 宿主自行销毁，调用者不能在同步完成后继续使用原指针。
      delete this;
    }
  }



public:
  /**
   * Construct a new Continuation object. Call this from your child class,
   * obviously.
   *
   * @Param c The Context which should be complete()ed when this Continuation
   * is done.
   */
  // 初始结果为成功，只有阶段主动报告完成才进入收尾。
  Continuation(Context *c) :
    rval(0), on_finish(c), reported_done(false) {}
  /**
   * Clean up.
   */
  // 析构时确认没有尚待默认路径完成的上下文。
  virtual ~Continuation() { ceph_assert(on_finish == NULL); }
  /**
   * Begin running the Continuation.
   */
  // 以成功码同步启动第零阶段，若立即完成则返回前对象已释放。
  void begin() { stages_in_flight.insert(0); continue_function(0, 0); }
};
