// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#ifndef CEPH_ASYNC_COMPLETION_H
#define CEPH_ASYNC_COMPLETION_H

#include <memory>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/defer.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/recycling_allocator.hpp>
#include <boost/asio/post.hpp>

#include "bind_handler.h"
#include "forward_handler.h"

namespace ceph::async {

/**
 * Abstract completion handler interface for use with boost::asio.
 *
 * Memory management is performed using the Handler's 'associated allocator',
 * which carries the additional requirement that its memory be released before
 * the Handler is invoked. This allows memory allocated for one asynchronous
 * operation to be reused in its continuation. Because of this requirement, any
 * calls to invoke the completion must first release ownership of it. To enforce
 * this, the static functions defer()/dispatch()/post() take the completion by
 * rvalue-reference to std::unique_ptr<Completion>, i.e. std::move(completion).
 *
 * Handlers may also have an 'associated executor', so the calls to defer(),
 * dispatch(), and post() are forwarded to that executor. If there is no
 * associated executor (which is generally the case unless one was bound with
 * boost::asio::bind_executor()), the executor passed to Completion::create()
 * is used as a default.
 *
 * Example use:
 *
 *   // declare a Completion type with Signature = void(int, string)
 *   using MyCompletion = ceph::async::Completion<void(int, string)>;
 *
 *   // create a completion with the given callback:
 *   std::unique_ptr<MyCompletion> c;
 *   c = MyCompletion::create(ex, [] (int a, const string& b) {});
 *
 *   // bind arguments to the callback and post to its associated executor:
 *   MyCompletion::post(std::move(c), 5, "hello");
 *
 *
 * Additional user data may be stored along with the Completion to take
 * advantage of the handler allocator optimization. This is accomplished by
 * specifying its type in the template parameter T. For example, the type
 * Completion<void(), int> contains a public member variable 'int user_data'.
 * Any additional arguments to Completion::create() will be forwarded to type
 * T's constructor.
 *
 * If the AsBase<T> type tag is used, as in Completion<void(), AsBase<T>>,
 * the Completion will inherit from T instead of declaring it as a member
 * variable.
 *
 * When invoking the completion handler via defer(), dispatch(), or post(),
 * care must be taken when passing arguments that refer to user data, because
 * its memory is destroyed prior to invocation. In such cases, the user data
 * should be moved/copied out of the Completion first.
 */
// 以完成签名和随操作保存的数据为接口，隐藏具体处理器及执行器类型。
template <typename Signature, typename T = void>
class Completion;


/// type tag for UserData
// 标记希望通过继承直接暴露的操作状态。
template <typename T> struct AsBase {};

namespace detail {

/// optional user data to be stored with the Completion
// 普通状态作为成员嵌在完成对象中，共用一次分配。
template <typename T>
struct UserData {
  // 异步发起方可在此保存读缓冲和完成句柄等跨回调资源。
  T user_data;
  // 原位构造状态，避免先生成完整的临时操作对象。
  template <typename ...Args>
  UserData(Args&& ...args)
    : user_data(std::forward<Args>(args)...)
  {}
};
// AsBase specialization inherits from T
// 选择 AsBase 时通过基类接口访问操作数据。
template <typename T>
struct UserData<AsBase<T>> : public T {
  // 把工厂的附加参数转交给状态基类。
  template <typename ...Args>
  UserData(Args&& ...args)
    : T(std::forward<Args>(args)...)
  {}
};
// void specialization
// 无附加数据时无需为结果设置成员。
template <>
class UserData<void> {};

} // namespace detail


// template specialization to pull the Signature's args apart
// 固定回调参数类型，使不同处理器能通过同一种独占指针交接。
template <typename T, typename ...Args>
class Completion<void(Args...), T> : public detail::UserData<T> {
 protected:
  // internal interfaces for type-erasure on the Handler/Executor. uses
  // tuple<Args...> to provide perfect forwarding because you can't make
  // virtual function templates
  // 销毁完成对象后按延续工作投递元组中的结果。
  virtual void destroy_defer(std::tuple<Args...>&& args) = 0;
  // 释放操作存储后允许在关联执行器上直接调用处理器。
  virtual void destroy_dispatch(std::tuple<Args...>&& args) = 0;
  // 释放操作存储后排队交付，避免在发起栈上回调。
  virtual void destroy_post(std::tuple<Args...>&& args) = 0;
  // 放弃操作时只销毁资源，不发送完成通知。
  virtual void destroy() = 0;

  // constructor is protected, use create(). any constructor arguments are
  // forwarded to UserData
  // 仅由具体实现初始化随操作保存的数据。
  template <typename ...TArgs>
  Completion(TArgs&& ...args)
    : detail::UserData<T>(std::forward<TArgs>(args)...)
  {}
 public:
  // 允许经公共接口析构具体完成对象。
  virtual ~Completion() = default;

  // use the virtual destroy() interface on delete. this allows the derived
  // class to manage its memory using Handler allocators, without having to use
  // a custom Deleter for std::unique_ptr<>
  // 将内存回收交给了解关联分配器的实现。
  static void operator delete(void *p) {
    static_cast<Completion*>(p)->destroy();
  }

  /// completion factory function that uses the handler's associated allocator.
  /// any additional arguments are forwared to T's constructor
  // 用处理器的分配器创建对象，传入的执行器也是默认完成位置。
  template <typename Executor1, typename Handler, typename ...TArgs>
  static std::unique_ptr<Completion>
  create(const Executor1& ex1, Handler&& handler, TArgs&& ...args);

  /// take ownership of the completion, bind any arguments to the completion
  /// handler, then defer() it on its associated executor
  // 消费独占指针并按后续工作调度结果。
  template <typename ...Args2>
  static void defer(std::unique_ptr<Completion>&& c, Args2&&...args);

  /// take ownership of the completion, bind any arguments to the completion
  /// handler, then dispatch() it on its associated executor
  // 转交所有权后，处理器可能在本次调用返回前执行。
  template <typename ...Args2>
  static void dispatch(std::unique_ptr<Completion>&& c, Args2&&...args);

  /// take ownership of the completion, bind any arguments to the completion
  /// handler, then post() it to its associated executor
  // 消费完成对象并异步投递，适合发起阶段立即发现的错误。
  template <typename ...Args2>
  static void post(std::unique_ptr<Completion>&& c, Args2&&...args);
};

namespace detail {

// concrete Completion that knows how to invoke the completion handler. this
// observes all of the 'Requirements on asynchronous operations' specified by
// the C++ Networking TS
// 具体实现同时管理操作状态、回调和两端的工作守卫。
template <typename Executor1, typename Handler, typename T, typename ...Args>
class CompletionImpl final : public Completion<void(Args...), T> {
  // use Handler's associated executor (or Executor1 by default) for callbacks
  // 优先选择处理器绑定的执行器，未绑定时回退到发起端。
  using Executor2 = boost::asio::associated_executor_t<Handler, Executor1>;
  // maintain work on both executors
  // 保持发起端有未完成工作。
  using Work1 = boost::asio::executor_work_guard<Executor1>;
  // 保持接收回调的执行器在等待期间也有工作。
  using Work2 = boost::asio::executor_work_guard<Executor2>;
  // 交付时一起移出，避免释放对象到投递之间出现空闲窗口。
  std::pair<Work1, Work2> work;
  // 持有最终处理器，也是查询回收分配器的依据。
  Handler handler;

  // use Handler's associated allocator
  // 未定制分配策略时使用 Asio 的回收分配器。
  using DefaultAlloc = boost::asio::recycling_allocator<void>;
  // 解析处理器实际关联的分配器类型。
  using Alloc2 = boost::asio::associated_allocator_t<Handler, DefaultAlloc>;
  // 借助分配器特征转换元素类型。
  using Traits2 = std::allocator_traits<Alloc2>;
  // 以完整实现对象为分配单位，包含用户状态和两个守卫。
  using RebindAlloc2 = typename Traits2::template rebind_alloc<CompletionImpl>;
  // 用同一组特征完成构造失败回收和正常销毁。
  using RebindTraits2 = std::allocator_traits<RebindAlloc2>;

  // placement new for the handler allocator
  // 每次为一个具体完成对象申请存储。
  static void* operator new(size_t, RebindAlloc2 alloc2) {
    return RebindTraits2::allocate(alloc2, 1);
  }
  // placement delete for when the constructor throws during placement new
  // 若定位构造抛出异常，用传入的分配器退还尚未构造成功的存储。
  static void operator delete(void *p, RebindAlloc2 alloc2) {
    RebindTraits2::deallocate(alloc2, static_cast<CompletionImpl*>(p), 1);
  }

  // 将回调、目标执行器和结果打包成可独立于原对象运行的任务。
  static auto bind_and_forward(const Executor2& ex, Handler&& h,
                               std::tuple<Args...>&& args) {
    // 外层转发使任务即使被当作左值调用也能移出参数。
    return forward_handler(CompletionHandler{
        // 显式绑定完成端，保留发起端提供的后备执行器。
        boost::asio::bind_executor(ex, std::move(h)), std::move(args)});
  }

  // 先拆出延续任务，再回收完成对象并延迟投递。
  void destroy_defer(std::tuple<Args...>&& args) override {
    // 将两端工作守卫保留到 defer 返回。
    auto w = std::move(work);
    // 从第二个守卫取回最终执行器。
    auto ex2 = w.second.get_executor();
    // 必须在移走处理器之前取得其分配器。
    RebindAlloc2 alloc2 = boost::asio::get_associated_allocator(handler, DefaultAlloc{});
    // 移出回调和实参，使后续任务无需访问 this。
    auto f = bind_and_forward(ex2, std::move(handler), std::move(args));
    // 析构随操作保存的状态和已移空的成员。
    RebindTraits2::destroy(alloc2, this);
    // 交还一个对象的存储，此后只能使用局部变量。
    RebindTraits2::deallocate(alloc2, this, 1);
    // 按任务绑定的执行器提交延续工作。
    boost::asio::defer(std::move(f));
  }
  // 准备可内联执行的回调，重入之前先归还原操作的内存。
  void destroy_dispatch(std::tuple<Args...>&& args) override {
    // 把工作跟踪延长到本次分派结束。
    auto w = std::move(work);
    // 选用接收结果的一端。
    auto ex2 = w.second.get_executor();
    // 保存与创建时匹配的分配器。
    RebindAlloc2 alloc2 = boost::asio::get_associated_allocator(handler, DefaultAlloc{});
    // 把结果从即将销毁的操作状态中分离。
    auto f = bind_and_forward(ex2, std::move(handler), std::move(args));
    // 析构用户数据，回调不能再借用其中的成员。
    RebindTraits2::destroy(alloc2, this);
    // 先释放存储，允许内联回调发起的新操作复用它。
    RebindTraits2::deallocate(alloc2, this, 1);
    // 执行器允许时直接调用，否则转交执行器排队。
    boost::asio::dispatch(std::move(f));
  }
  // 将完成通知排队，常用于异步发起立即返回错误的分支。
  void destroy_post(std::tuple<Args...>&& args) override {
    // 投递前不能让任一端的工作守卫提前析构。
    auto w = std::move(work);
    // 即使发起失败也沿用处理器的关联执行器。
    auto ex2 = w.second.get_executor();
    // 从仍然有效的处理器取得回收策略。
    RebindAlloc2 alloc2 = boost::asio::get_associated_allocator(handler, DefaultAlloc{});
    // 将错误码和结果等实参转入独立任务。
    auto f = bind_and_forward(ex2, std::move(handler), std::move(args));
    // 释放未移走的业务资源。
    RebindTraits2::destroy(alloc2, this);
    // 在排队之前归还原对象占用的存储。
    RebindTraits2::deallocate(alloc2, this, 1);
    // 由完成端稍后调用处理器。
    boost::asio::post(std::move(f));
  }
  // 独占指针未经交付就销毁时走静默回收路径。
  void destroy() override {
    // 趁处理器尚在取得正确的分配器。
    RebindAlloc2 alloc2 = boost::asio::get_associated_allocator(handler, DefaultAlloc{});
    // 同步销毁处理器、工作守卫和用户状态。
    RebindTraits2::destroy(alloc2, this);
    // 将这一块存储归还原分配器。
    RebindTraits2::deallocate(alloc2, this, 1);
  }

  // constructor is private, use create(). extra constructor arguments are
  // forwarded to UserData
  // 在移动处理器之前建立两端工作跟踪。
  template <typename ...TArgs>
  CompletionImpl(const Executor1& ex1, Handler&& handler, TArgs&& ...args)
    : Completion<void(Args...), T>(std::forward<TArgs>(args)...),
      // 查询处理器关联执行器时以 ex1 为后备。
      work(ex1, boost::asio::make_work_guard(handler, ex1)),
      // 最后才接管处理器本身。
      handler(std::move(handler))
  {}

 public:
  // 工厂返回独占所有权，未交给异步回调时由指针负责回收。
  template <typename ...TArgs>
  static auto create(const Executor1& ex, Handler&& handler, TArgs&& ...args) {
    // 在构造对象前就用处理器选择内存来源。
    auto alloc2 = boost::asio::get_associated_allocator(handler, DefaultAlloc{});
    // 用具体类型指针守住刚构造的对象。
    using Ptr = std::unique_ptr<CompletionImpl>;
    // 将同一个分配器传给定位分配入口。
    return Ptr{new (alloc2) CompletionImpl(ex, std::move(handler),
                                           std::forward<TArgs>(args)...)};
  }

  // C++20 destroying delete.
  // When this overload is selected by `delete ptr`, the compiler does NOT call
  // ~CompletionImpl(). We must do the full teardown here. We route through
  // destroy() so that:
  //  - the completion’s custom lifecycle (defer/dispatch/post) is honored,
  //  - the object’s destructor is invoked, and
  //  - deallocation is performed using the matching allocator (RebindAlloc2).
  // Keep this function noexcept; destroy() is responsible for both destruction
  // and allocator-aware deallocation.
  // 选中销毁式删除时由实现负责调用析构并归还存储。
  static void operator delete(CompletionImpl* ptr, std::destroying_delete_t) noexcept {
    ptr->destroy();
  }
};

} // namespace detail


// 从具体执行器和处理器推导实现，再以公共接口交还所有权。
template <typename T, typename ...Args>
template <typename Executor1, typename Handler, typename ...TArgs>
std::unique_ptr<Completion<void(Args...), T>>
Completion<void(Args...), T>::create(const Executor1& ex,
                                     Handler&& handler, TArgs&& ...args)
{
  // 只有构造阶段需知道全部模板实参。
  using Impl = detail::CompletionImpl<Executor1, Handler, T, Args...>;
  // 保持处理器和用户数据构造参数的转发语义。
  return Impl::create(ex, std::forward<Handler>(handler),
                      std::forward<TArgs>(args)...);
}

// 将可变参数收拢为虚接口约定的延续任务实参。
template <typename T, typename ...Args>
template <typename ...Args2>
void Completion<void(Args...), T>::defer(std::unique_ptr<Completion>&& ptr,
                                         Args2&& ...args)
{
  // 解除独占指针的默认删除责任，后续由具体实现自毁。
  auto c = ptr.release();
  // 在销毁前打包结果，交付时无需再访问原数据。
  c->destroy_defer(std::make_tuple(std::forward<Args2>(args)...));
}

// 接受已经完成的操作并转交可立即执行的回调。
template <typename T, typename ...Args>
template <typename ...Args2>
void Completion<void(Args...), T>::dispatch(std::unique_ptr<Completion>&& ptr,
                                            Args2&& ...args)
{
  // 取出唯一指针，避免内联回调结束后再次删除。
  auto c = ptr.release();
  // 用元组跨过类型擦除边界，由具体实现释放后分派。
  c->destroy_dispatch(std::make_tuple(std::forward<Args2>(args)...));
}

// 将完成结果交给只排队的实现入口。
template <typename T, typename ...Args>
template <typename ...Args2>
void Completion<void(Args...), T>::post(std::unique_ptr<Completion>&& ptr,
                                        Args2&& ...args)
{
  // 释放指针所有权后由 destroy_post 负责销毁。
  auto c = ptr.release();
  // 打包调用方传来的结果，随后才可回收原对象。
  c->destroy_post(std::make_tuple(std::forward<Args2>(args)...));
}


/// completion factory function that uses the handler's associated allocator.
/// any additional arguments are forwared to T's constructor
// 允许只指定签名和用户状态，由实参推导执行器与处理器。
template <typename Signature, typename T, typename Executor1,
          typename Handler, typename ...TArgs>
std::unique_ptr<Completion<Signature, T>>
create_completion(const Executor1& ex, Handler&& handler, TArgs&& ...args)
{
  // 统一走关联分配器工厂。
  return Completion<Signature, T>::create(ex, std::forward<Handler>(handler),
                                          std::forward<TArgs>(args)...);
}

/// take ownership of the completion, bind any arguments to the completion
/// handler, then defer() it on its associated executor
// 从独占指针推导完成签名并转交延续任务。
template <typename Signature, typename T, typename ...Args>
void defer(std::unique_ptr<Completion<Signature, T>>&& ptr, Args&& ...args)
{
  // 将唯一交付权连同实参转入静态入口。
  Completion<Signature, T>::defer(std::move(ptr), std::forward<Args>(args)...);
}

/// take ownership of the completion, bind any arguments to the completion
/// handler, then dispatch() it on its associated executor
// 为持有完成指针的回调提供可内联的分派入口。
template <typename Signature, typename T, typename ...Args>
void dispatch(std::unique_ptr<Completion<Signature, T>>&& ptr, Args&& ...args)
{
  // 后续不得再用原指针访问随操作保存的结果。
  Completion<Signature, T>::dispatch(std::move(ptr), std::forward<Args>(args)...);
}

/// take ownership of the completion, bind any arguments to the completion
/// handler, then post() it to its associated executor
// 让发起方通过独占指针排队交付结果。
template <typename Signature, typename T, typename ...Args>
void post(std::unique_ptr<Completion<Signature, T>>&& ptr, Args&& ...args)
{
  // 保留可移动实参直到具体实现接管。
  Completion<Signature, T>::post(std::move(ptr), std::forward<Args>(args)...);
}

} // namespace ceph::async

#endif // CEPH_ASYNC_COMPLETION_H
