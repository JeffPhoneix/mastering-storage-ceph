#pragma once

#include <mutex>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core/flat_static_buffer.hpp>
#include <boost/intrusive/list.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

namespace rgw::asio {

// 连接持有底层 TCP 套接字，TLS 流也借用这一层。
using tcp = boost::asio::ip::tcp;

// 每条连接预留 65536 字节，同时限制可配置的最大请求头。
static constexpr size_t parse_buffer_size = 65536;
// 固定容量读缓冲可保留超出当前报文边界的预读字节。
using parse_buffer = boost::beast::flat_static_buffer<parse_buffer_size>;

// timeout support requires that connections are reference-counted, because the
// timeout_handler can outlive the coroutine
// 链表钩子负责登记，协程及异步回调各自持有引用维持连接寿命。
struct Connection : boost::intrusive::list_base_hook<>,
                    boost::intrusive_ref_counter<Connection>
{
  // 从监听器移入已接收的套接字，供明文流或 TLS 包装使用。
  tcp::socket socket;
  // 同一连接的多轮请求共享预读数据，各轮解析器单独创建。
  parse_buffer buffer;
  // executor of the handle_connection coroutine's strand. used so that close()
  // from outside the strand (e.g. frontend pause) serializes with coroutine
  // operations on the socket instead of racing the reactor
  // 保存连接协程的串行执行器，外部关闭也经它调度。
  boost::asio::any_io_executor strand;
  // 同时接管套接字和与该协程对应的执行器。
  Connection(tcp::socket&& socket,
             boost::asio::any_io_executor strand) noexcept
      : socket(std::move(socket)), strand(std::move(strand)) {}

  // 允许其他执行上下文请求关闭，返回时关闭动作可能仍在排队。
  void close() {
    // 捕获强引用，确保协程先退出也能安全访问套接字。
    boost::asio::dispatch(strand, [c = boost::intrusive_ptr<Connection>{this}] {
      boost::system::error_code ec;
      // 直接关闭描述符，错误留在回调内。
      c->socket.close(ec);
    });
  }

  // 超时处理器通过统一接口取得要取消的底层套接字。
  tcp::socket& get_socket() { return socket; }
};

// 记录已进入连接协程且尚未退出的连接，供暂停和停机遍历。
class ConnectionList {
  // 侵入式链表使用连接自身的钩子，不增加引用计数。
  using List = boost::intrusive::list<Connection>;
  // 所有监听端的活跃连接汇入同一张表。
  List connections;
  // 互斥量保护链表结构和计数，套接字操作由各自的串行执行器协调。
  mutable std::mutex mutex;

  // 连接协程退出时撤销登记，允许已脱链的对象直接返回。
  void remove(Connection& c) {
    // 与新增及批量遍历互斥，防止遍历中删除当前节点。
    std::lock_guard lock{mutex};
    // 在锁内检查钩子状态，只有仍在表中的节点才能按迭代器删除。
    if (c.is_linked()) {
      connections.erase(List::s_iterator_to(c));
    }
  }
 public:
  // 将登记时长绑定到协程局部对象的作用域。
  class Guard {
    // 借用前端持有的登记表，表须覆盖守卫的生命周期。
    ConnectionList *list;
    // 借用协程持有的连接，守卫应先于连接引用析构。
    Connection *conn;
   public:
    // 记住退出时需要解除的表与节点对应关系。
    Guard(ConnectionList *list, Connection *conn) : list(list), conn(conn) {}
    // 正常返回和提前退出都会移除登记。
    ~Guard() { list->remove(*conn); }
  };
  // 返回必须保留的守卫，临时守卫立即析构就会撤销登记。
  [[nodiscard]] Guard add(Connection& conn) {
    // 加锁后插入，避免批量关闭读到尚未接好的节点。
    std::lock_guard lock{mutex};
    // 将活跃连接追加到前端的遍历范围。
    connections.push_back(conn);
    // 交回解除登记的责任，连接所有权仍在协程。
    return Guard{this, &conn};
  }
  // 返回取锁期间的连接数快照。
  size_t size() const {
    // 与登记和撤销共用同一把锁，读完即可释放。
    std::lock_guard lock{mutex};
    return connections.size();
  }
  // 对当前登记的连接发起双向停用，节点由各自的守卫移除。
  void close() {
    // 持锁遍历并取得强引用，防止协程退出时同时摘链。
    std::lock_guard lock{mutex};
    // 每个节点分别提交取消动作，不等待所有协程退出。
    for (auto& conn : connections) {
      // dispatch operations to the connection's strand so it serializes with
      // the handle_connection coroutine.
      // 串行执行器可立即执行或排队，捕获的引用覆盖这段等待。
      boost::asio::dispatch(
	  conn.strand, [c = boost::intrusive_ptr<Connection>{&conn}] {
	    boost::system::error_code ec;
	    // cancel pending reactor operations which delivers operation_aborted
	    // to completion handlers and then shutdown the transport so any
	    // subsequent I/O attempts fail immediately.
	    // 先取消正在等待的操作，让相应完成回调收到取消结果。
	    c->socket.cancel(ec);
	    // 再停用两个方向，使之后发起的读写也无法继续。
	    c->socket.shutdown(tcp::socket::shutdown_both, ec);
	  });
    }
  }
};
} // namespace rgw::asio
