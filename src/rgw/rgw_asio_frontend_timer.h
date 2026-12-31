#pragma once

#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/intrusive_ptr.hpp>

#include "common/ceph_time.h"

namespace rgw {

// a WaitHandler that closes a stream if the timeout expires
// 为一次定时等待保存目标流，到期后中断其底层传输。
template <typename Stream>
struct timeout_handler {
  // this handler may outlive the timer/stream, so we need to hold a reference
  // to keep the stream alive
  // 持有连接引用，取消通知晚于协程退出时仍能安全销毁回调。
  boost::intrusive_ptr<Stream> stream;

  // 把本轮等待的引用移入回调对象。
  explicit timeout_handler(boost::intrusive_ptr<Stream> stream) noexcept
      : stream(std::move(stream)) {}

  // 根据等待完成码区分真实到期和已取消的等待。
  void operator()(boost::system::error_code ec) {
    // 取消或其他等待错误都不应在此中断连接。
    if (!ec) { // wait was not canceled
      boost::system::error_code ec_ignored;
      // 先取消套接字上仍在等待的异步操作。
      stream->get_socket().cancel();
      // 双向停用阻止后续读写，忽略停用本身的错误。
      stream->get_socket().shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec_ignored);
    }
  }
};

// a timeout timer for stream operations
// 把同一个超时长度用于连接上的多次独立操作。
template <typename Clock, typename Executor, typename Stream>
class basic_timeout_timer {
 public:
  // 前端选用单调时钟，按经过的时间判断超时。
  using clock_type = Clock;
  // 等待长度采用所选时钟的时长类型。
  using duration = typename clock_type::duration;
  // 由连接协程提供执行器，使到期回调与协程串行执行。
  using executor_type = Executor;

  // 保存时长和连接引用，构造时尚未排队等待。
  explicit basic_timeout_timer(const executor_type& ex, duration dur,
                               boost::intrusive_ptr<Stream> stream)
      : timer(ex), dur(dur), stream(std::move(stream))
  {}

  // 禁止复制同一定时器的等待状态。
  basic_timeout_timer(const basic_timeout_timer&) = delete;
  // 禁止通过赋值替换正在管理的定时器。
  basic_timeout_timer& operator=(const basic_timeout_timer&) = delete;

  // 从本次操作开始重新计时，先前消耗的时间不结转。
  void start() {
    // 非正时长禁用超时，不注册回调。
    if (dur.count() > 0) {
      // 根据本轮调用时刻计算新的截止时间。
      timer.expires_after(dur);
      // 向执行器提交持有连接引用的到期处理器。
      timer.async_wait(timeout_handler{stream});
    }
  }

  // 操作返回后撤销尚未完成的等待，已到期的回调仍可能执行。
  void cancel() {
    // 禁用计时时没有对应的等待要撤销。
    if (dur.count() > 0) {
      // 取消的是定时等待，套接字只在真正到期时被停用。
      timer.cancel();
    }
  }

 private:
  // 让等待实现同时使用指定的时钟和执行器。
  using Timer = boost::asio::basic_waitable_timer<clock_type,
        boost::asio::wait_traits<clock_type>, executor_type>;
  // 每个连接复用一个定时器，操作之间重新设定期限。
  Timer timer;
  // 保存每次启动采用的相对时长。
  duration dur;
  // 每次排队时再复制一份引用交给回调。
  boost::intrusive_ptr<Stream> stream;
};

} // namespace rgw
