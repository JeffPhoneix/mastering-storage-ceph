// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef _MSG_ASYNC_PROTOCOL_
#define _MSG_ASYNC_PROTOCOL_

#include "auth/Auth.h"
#include "common/ceph_time.h"
#include "include/buffer.h"
#include "include/msgr.h"
#include "msg/MessageRef.h"

/*
 * Continuation Helper Classes
 */

#include <memory>
#include <tuple>

class AsyncConnection;

// 每个续体表示协议下一步可调用的成员函数，返回值决定是否继续同步推进。
template <class C>
class Ct {
public:
  // 允许经续体基类指针析构具体实现。
  virtual ~Ct() {}
  // 在指定协议实例上执行一步，返回空指针时结束本轮调用链。
  virtual Ct<C> *call(C *foo) const = 0;
};

// 将成员函数与下一次调用所需的参数保存在可复用的续体中。
template <class C, typename... Args>
class CtFun : public Ct<C> {
private:
  // 成员函数接收展开后的参数并返回下一步续体。
  using fn_t = Ct<C> *(C::*)(Args...);
  // 固定要执行的协议方法，实际实例在调用时传入。
  fn_t _f;
  // 每次设置都会覆盖旧参数，同一续体不能保存两组待处理结果。
  std::tuple<Args...> _params;

  // 用编译期下标序列还原参数顺序。
  template <std::size_t... Is>
  inline Ct<C> *_call(C *foo, std::index_sequence<Is...>) const {
    // 将元组逐项展开，在当前协议实例上执行目标成员函数。
    return (foo->*_f)(std::get<Is>(_params)...);
  }

public:
  // 构造时只绑定方法，读写结果由后续步骤填入。
  CtFun(fn_t f) : _f(f) {}

  // 在同步返回或异步回调恢复时写入本次调用参数。
  inline void setParams(Args... args) { _params = std::make_tuple(args...); }
  // 根据参数个数生成下标，无参续体也可沿用此路径。
  inline Ct<C> *call(C *foo) const override {
    return _call(foo, std::index_sequence_for<Args...>());
  }
};

// 以节点专用释放器管理接收缓冲，异步读取期间由续体维持其生命周期。
using rx_buffer_t =
  std::unique_ptr<ceph::buffer::ptr_node, ceph::buffer::ptr_node::disposer>;

// 为需要移动接收节点的协议方法单独保存缓冲和结果。
template <class C>
class CtRxNode : public Ct<C> {
  // 接收方法通过右值引用取得节点，并按整数结果判断读取状态。
  using fn_t = Ct<C> *(C::*)(rx_buffer_t&&, int r);
  // 保存处理当前接收阶段的协议成员函数。
  fn_t _f;

public:
  // 即使通过常量接口调用也允许把节点作为右值交给下一步。
  mutable rx_buffer_t node;
  // 保存连接层读取结果，零表示读满，负值表示出错。
  int r;

  // 先确定处理方法，读取时再关联具体节点。
  CtRxNode(fn_t f) : _f(f) {}
  // 将独占节点和本次读取结果一起交给续体保存。
  void setParams(rx_buffer_t &&node, int r) {
    // 移入后原持有方不再拥有该节点。
    this->node = std::move(node);
    this->r = r;
  }
  // 调用处理方法时允许其接管节点，避免复制接收内容。
  inline Ct<C> *call(C *foo) const override {
    return (foo->*_f)(std::move(node), r);
  }
};

// 无参续体用于无需携带读写结果的状态转换。
template <class C> using CONTINUATION_TYPE = CtFun<C>;
// 写续体接收连接层的完成状态。
template <class C> using CONTINUATION_TX_TYPE = CtFun<C, int>;
// 普通读续体保存借用的缓冲地址和读取结果。
template <class C> using CONTINUATION_RX_TYPE = CtFun<C, char*, int>;
// 节点读续体可把缓冲所有权移交给帧处理方法。
template <class C> using CONTINUATION_RXBPTR_TYPE = CtRxNode<C>;

// 为协议方法声明一个绑定该方法的续体成员，后续通过名称复用。
#define CONTINUATION_DECL(C, F, ...)                    \
  CtFun<C, ##__VA_ARGS__> F##_cont { (&C::F) };

// 取出协议实例内与方法同名对应的续体对象。
#define CONTINUATION(F) F##_cont
// 先设置本次参数再返回成员地址，调用者可据此继续循环。
#define CONTINUE(F, ...) (F##_cont.setParams(__VA_ARGS__), &F##_cont)

// 反复执行返回的下一步，空指针也可能表示等异步读写完成后再恢复。
#define CONTINUATION_RUN(CT)                                      \
  {                                                               \
    Ct<std::remove_reference<decltype(*this)>::type> *_cont = &CT;\
    do {                                                          \
      _cont = _cont->call(this);                                  \
    } while (_cont);                                              \
  }

// 声明接收裸缓冲地址和状态码的读取步骤。
#define READ_HANDLER_CONTINUATION_DECL(C, F) \
  CONTINUATION_DECL(C, F, char *, int)

// 声明可移动接收节点的读取步骤。
#define READ_BPTR_HANDLER_CONTINUATION_DECL(C, F) \
  CtRxNode<C> F##_cont { (&C::F) };

// 声明只需写入结果的发送步骤。
#define WRITE_HANDLER_CONTINUATION_DECL(C, F) CONTINUATION_DECL(C, F, int)

//////////////////////////////////////////////////////////////////////

class AsyncMessenger;

// 连接通过统一接口驱动不同版本的握手、消息队列和故障恢复。
class Protocol {
public:
  // 记录构造时选定的协议版本，连接据此区分版本一和版本二。
  const int proto_type;
protected:
  // 借用所属连接执行读写、安排回调并访问连接锁。
  AsyncConnection *connection;
  // 关联该连接的消息器，供协议访问会话策略和消息分派入口。
  AsyncMessenger *messenger;
  // 沿所属消息器取得共享配置上下文。
  CephContext *cct;
public:
  // 共享当前认证元数据，协议重置安全状态时可替换该对象。
  std::shared_ptr<AuthConnectionMeta> auth_meta;

public:
  // 绑定连接及其消息器，创建初始认证状态。
  Protocol(int type, AsyncConnection *connection);
  // 允许连接通过协议基类指针释放具体状态机。
  virtual ~Protocol();

  // prepare protocol for connecting to peer
  // 准备主动端握手状态，传输层建连由连接循环推进。
  virtual void connect() = 0;
  // prepare protocol for accepting peer connections
  // 设置被动端握手起点，接入成功后仍需协商协议。
  virtual void accept() = 0;
  // true -> protocol is ready for sending messages
  // 查询协议是否允许发送消息，单凭套接字连通无法判定。
  virtual bool is_connected() = 0;
  // shutdown connection
  // 请求排空后关闭，写处理器继续检查待发和待确认队列。
  virtual void shutdown() = 0;
  // stop connection
  // 停止状态机并执行连接清理，故障路径也可直接调用。
  virtual void stop() = 0;
  // signal and handle connection failure
  // 将传输失败交给协议按当前状态和会话策略决定停止、待机或重连。
  virtual void fault() = 0;
  // send message
  // 接管消息引用进入发送路径，返回时可能仍在本地排队。
  virtual void send_message(MessageRef&& m) = 0;
  // send keepalive
  // 请求协议发送保活信息，不代表已收到对端响应。
  virtual void send_keepalive() = 0;

  // 从当前状态推进握手或接收流程，读不满时可挂起续体。
  virtual void read_event() = 0;
  // 处理发送队列或继续写出积压字节，也可由外部任务主动触发。
  virtual void write_event() = 0;
  // 在写锁保护下检查协议待发队列及连接层未写完的字节。
  virtual bool is_queued() = 0;

  // 持写锁检查已发待确认队列，允许丢失的连接可不保留此队列。
  virtual bool sent_queue_empty() const = 0;
  // true if messages are awaiting acknowledgement and none has been
  // acknowledged for longer than `limit`
  // 基类默认不报告停滞，版本二另查待确认消息和距上次确认进展的时长。
  virtual bool is_stalled(ceph::coarse_mono_time now, ceph::timespan limit) {
    return false;
  }

  virtual void dump(Formatter *f) = 0;

  // 返回当前认证元数据中的连接模式，协议版本另由类型字段标识。
  int get_con_mode() const {
    return auth_meta->con_mode;
  }
};

#endif /* _MSG_ASYNC_PROTOCOL_ */
