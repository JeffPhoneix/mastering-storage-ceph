// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/asio/error.hpp>
#include <boost/asio/placeholders.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>
#include <boost/bind/bind.hpp>
#include "CacheClient.h"
#include "common/Cond.h"
#include "common/version.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::CacheClient: " << this << " " \
                           << __func__ << ": "

namespace ceph {
namespace immutable_obj_cache {

  // 初始化未注册的连接，套接字事件线程稍后由调用方启动。
  CacheClient::CacheClient(const std::string& file, CephContext* ceph_ctx)
    : m_cct(ceph_ctx), m_io_service_work(m_io_service.get_executor()),
      m_dm_socket(m_io_service), m_ep(stream_protocol::endpoint(file)),
      m_io_thread(nullptr), m_session_work(false), m_writing(false),
      m_reading(false), m_sequence_id(0) {
    // 配置值只控制回复处理线程数，不含套接字线程。
    m_worker_thread_num =
      m_cct->_conf.get_val<uint64_t>(
        "immutable_object_cache_client_dedicated_thread_num");

    // 零线程模式省去独立事件循环及其保活对象。
    if (m_worker_thread_num != 0) {
      m_worker = new boost::asio::io_context();
      // 在启动线程前保持队列活跃，避免空队列让线程立即退出。
      m_worker_io_service_work = new boost::asio::executor_work_guard<boost::asio::io_context::executor_type>(m_worker->get_executor());
      // 各线程从同一队列领取回调，完成顺序可能与收包顺序不同。
      for (uint64_t i = 0; i < m_worker_thread_num; i++) {
        std::thread* thd = new std::thread([this](){m_worker->run();});
        // 保留线程指针供停止时逐个回收。
        m_worker_threads.push_back(thd);
      }
    }
    // 预留注册阶段同步读取的固定帧头。
    m_bp_header = buffer::create(get_header_size());
  }

  // 重建会话时由旧客户端析构路径停止线程。
  CacheClient::~CacheClient() {
    stop();
  }

  // 让连接回调能在发起连接的线程等待期间继续运行。
  void CacheClient::run() {
     m_io_thread.reset(new std::thread([this](){m_io_service.run(); }));
  }

  // 返回当前可用性快照，后续收发仍可能失败。
  bool CacheClient::is_session_work() {
    return m_session_work.load() == true;
  }

  // 先撤销对外可用状态，再停止两组事件循环。
  int CacheClient::stop() {
    m_session_work.store(false);
    // 停止分派事件并不逐项完成在途表中的请求。
    m_io_service.stop();

    // 未调用 run 时没有套接字线程可等待。
    if (m_io_thread != nullptr) {
      m_io_thread->join();
    }
    // 只有启用专用队列时才存在以下资源。
    if (m_worker_thread_num != 0) {
      m_worker->stop();
      // 等待正在执行的回调退出后释放线程对象。
      for (auto thd : m_worker_threads) {
        thd->join();
        delete thd;
      }
      // 保活对象引用执行器，先于工作队列销毁。
      delete m_worker_io_service_work;
      delete m_worker;
    }
    return 0;
  }

  // close domain socket
  // 让后续对象读绕过本连接，再关闭本地描述符。
  void CacheClient::close() {
    m_session_work.store(false);
    boost::system::error_code close_ec;
    m_dm_socket.close(close_ec);
    // 关闭错误只记录，不在此处重连。
    if (close_ec) {
       ldout(m_cct, 20) << "close: " << close_ec.message() << dendl;
    }
  }

  // sync connect
  // 将异步建连包装为阻塞等待，结果只反映连接阶段。
  int CacheClient::connect() {
    int ret = -1;
    C_SaferCond cond;
    // 栈上条件量和结果由等待者保留到回调通知。
    Context* on_finish = new LambdaContext([&cond, &ret](int err) {
      ret = err;
      // 先写回返回码再唤醒等待者。
      cond.complete(err);
    });

    // 复用异步入口，依赖已运行的事件线程推进。
    connect(on_finish);
    cond.wait();

    return ret;
  }

  // async connect
  // 将连接完成通知移交给套接字事件循环。
  void CacheClient::connect(Context* on_finish) {
    m_dm_socket.async_connect(m_ep,
      boost::bind(&CacheClient::handle_connect, this,
                  on_finish, boost::asio::placeholders::error));
  }

  // 建连成功只通知上层发起注册，此时会话仍不可用于查询。
  void CacheClient::handle_connect(Context* on_finish,
                                   const boost::system::error_code& err) {
    // 失败时先处理套接字，再用统一负值结束连接回调。
    if (err) {
      ldout(m_cct, 20) << "fails to connect to cache server. error : "
                       << err.message() << dendl;
      // 连接错误走专门分支，此时尚无注册成功的会话。
      fault(ASIO_ERROR_CONNECT, err);
      on_finish->complete(-1);
      return;
    }

    ldout(m_cct, 20) << "successfully connected to cache server." << dendl;
    // 父缓存分派层在这个回调中同步交换注册消息。
    on_finish->complete(0);
  }

  // 以池、命名空间、快照和对象名查询路径，具体读区间由调用方保留。
  void CacheClient::lookup_object(std::string pool_nspace, uint64_t pool_id,
                                  uint64_t snap_id, uint64_t object_size,
                                  std::string oid,
                                  CacheGenContextURef&& on_finish) {
    ldout(m_cct, 20) << dendl;
    // 偏移和长度均填零，另传布局对象字节数供守护进程限流。
    ObjectCacheRequest* req = new ObjectCacheReadData(RBDSC_READ,
                                    ++m_sequence_id, 0, 0, pool_id,
                                    snap_id, object_size, oid, pool_nspace);
    // 将回调留在本地原请求中，编码只发送协议字段。
    req->process_msg = std::move(on_finish);
    req->encode();

    {
      // 在同一临界区追加帧并登记回调，防止写线程先取走未登记的请求。
      std::lock_guard locker{m_lock};
      m_outcoming_bl.append(req->get_payload_bufferlist());
      // 序号重复会覆盖尚未交付的回调。
      ceph_assert(m_seq_to_req.find(req->seq) == m_seq_to_req.end());
      m_seq_to_req[req->seq] = req;
    }

    // try to send message to server.
    // 已有写操作时由其完成回调接走新追加的数据。
    try_send();

    // try to receive ack from server.
    // 即使本次未启动写操作，也检查接收链是否已启动。
    try_receive();
  }

  // 尝试启动写链，原子读取和置位是两个独立操作。
  void CacheClient::try_send() {
    ldout(m_cct, 20) << dendl;
    // 观察到写链忙时保留队列内容，等待写完成回调检查。
    if (!m_writing.load()) {
      m_writing.store(true);
      send_message();
    }
  }

  // 将当前积压合为一次异步写，后续请求可以继续入队。
  void CacheClient::send_message() {
    ldout(m_cct, 20) << dendl;
    bufferlist bl;
    {
      // 锁内交换缓冲区，锁外提交套接字操作。
      std::lock_guard locker{m_lock};
      bl.swap(m_outcoming_bl);
      ceph_assert(m_outcoming_bl.length() == 0);
    }

    // send bytes as many as possible.
    // 要求写满本批字节，完成回调按值保留缓冲区。
    boost::asio::async_write(m_dm_socket,
        boost::asio::buffer(bl.c_str(), bl.length()),
        boost::asio::transfer_exactly(bl.length()),
        [this, bl](const boost::system::error_code& err, size_t cb) {
        // 短写与显式错误都交给写故障分支，不重发部分帧。
        if (err || cb != bl.length()) {
           fault(ASIO_ERROR_WRITE, err);
           return;
        }

        ceph_assert(cb == bl.length());

        {
	  // 与查询入队共用锁，使检查空队列和撤销写标志一起完成。
	  std::lock_guard locker{m_lock};
           // 无新增字节才允许下一次查询重新启动写链。
           if (m_outcoming_bl.length() == 0) {
             m_writing.store(false);
             return;
           }
        }

        // still have left bytes, continue to send.
        // 释放队列锁后再取下一批，避免重复获取同一把锁。
        send_message();
    });
    // 提交写后即可等回复，无须等待本批写完成。
    try_receive();
  }

  // 查询入队和提交写都会尝试启动接收，检查与置位分开执行。
  void CacheClient::try_receive() {
    ldout(m_cct, 20) << dendl;
    // 已经等待读取时沿用原接收链。
    if (!m_reading.load()) {
      m_reading.store(true);
      receive_message();
    }
  }

  // 每轮接收从帧头开始，调用者需先标记正在读取。
  void CacheClient::receive_message() {
    ldout(m_cct, 20) << dendl;
    ceph_assert(m_reading.load());
    read_reply_header();
  }

  // 为本帧单独保存头部，绑定到异步读完成回调。
  void CacheClient::read_reply_header() {
    ldout(m_cct, 20) << dendl;
    /* create new head buffer for every reply */
    bufferptr bp_head(buffer::create(get_header_size()));
    auto raw_ptr = bp_head.c_str();

    // 流式套接字可能分次返回，凑齐整个头部再解释长度。
    boost::asio::async_read(m_dm_socket,
      boost::asio::buffer(raw_ptr, get_header_size()),
      boost::asio::transfer_exactly(get_header_size()),
      boost::bind(&CacheClient::handle_reply_header,
                  this, bp_head,
                  boost::asio::placeholders::error,
                  boost::asio::placeholders::bytes_transferred));
  }

  // 校验帧头后把两个缓冲区交给正文读取阶段。
  void CacheClient::handle_reply_header(bufferptr bp_head,
         const boost::system::error_code& ec,
         size_t bytes_transferred) {
    ldout(m_cct, 20) << dendl;
    // 头部不全时不能确定下一帧边界，按读故障收尾。
    if (ec || bytes_transferred != get_header_size()) {
      fault(ASIO_ERROR_READ, ec);
      return;
    }

    ceph_assert(bytes_transferred == bp_head.length());

    // 长度字段只计正文，单位为字节。
    uint32_t data_len = get_data_len(bp_head.c_str());

    // 按对端声明的长度分配，保留头部供完整解码。
    bufferptr bp_data(buffer::create(data_len));
    read_reply_data(std::move(bp_head), std::move(bp_data), data_len);
  }

  // 用回调持有两段存储，使异步操作期间正文地址保持有效。
  void CacheClient::read_reply_data(bufferptr&& bp_head,
                                    bufferptr&& bp_data,
                                    const uint64_t data_len) {
    ldout(m_cct, 20) << dendl;
    // 在移动缓冲区之前取出套接字写入地址。
    auto raw_ptr = bp_data.c_str();
    boost::asio::async_read(m_dm_socket, boost::asio::buffer(raw_ptr, data_len),
      boost::asio::transfer_exactly(data_len),
      boost::bind(&CacheClient::handle_reply_data,
                  this, std::move(bp_head), std::move(bp_data), data_len,
                  boost::asio::placeholders::error,
                  boost::asio::placeholders::bytes_transferred));
  }

  // 解码一条回复并按序号交付，再判断接收链是否继续。
  void CacheClient::handle_reply_data(bufferptr bp_head,
                                      bufferptr bp_data,
                                      const uint64_t data_len,
                                      const boost::system::error_code& ec,
                                      size_t bytes_transferred) {
    ldout(m_cct, 20) << dendl;
    // 正文短读也传入写错误类型，已注册时会进入写故障断言。
    if (ec || bytes_transferred != data_len) {
      fault(ASIO_ERROR_WRITE, ec);
      return;
    }
    ceph_assert(bp_data.length() == data_len);

    bufferlist data_buffer;
    // 解码器需要从版本头开始读取，按原顺序拼回两段。
    data_buffer.append(std::move(bp_head));
    data_buffer.append(std::move(bp_data));

    // 解码生成独立消息，随后释放临时帧引用。
    ObjectCacheRequest* reply = decode_object_cache_request(data_buffer);
    data_buffer.clear();
    ceph_assert(data_buffer.length() == 0);

    // 处理函数接管回复，可能把实际回调交给专用线程。
    process(reply, reply->seq);

    {
      // 与新请求入队互斥，同时检查在途表和待发长度。
      std::lock_guard locker{m_lock};
      // 仅在请求表为空且仍有待发字节时清除读取标志，两者都空不会进入此分支。
      if (m_seq_to_req.size() == 0 && m_outcoming_bl.length()) {
        m_reading.store(false);
        return;
      }
    }
    // 会话仍可用就继续等待下一帧，即便当前没有待匹配的请求。
    if (is_session_work()) {
      receive_message();
    }
  }

  // 先摘除序号再交付回复，避免故障清理再次处理同一请求。
  void CacheClient::process(ObjectCacheRequest* reply, uint64_t seq_id) {
    ldout(m_cct, 20) << dendl;
    ObjectCacheRequest* current_request = nullptr;
    {
      // 查找与移除共用临界区，离开后由完成闭包持有原请求。
      std::lock_guard locker{m_lock};
      // 未知或重复回复会触发断言，不能按到达次序猜测接收方。
      ceph_assert(m_seq_to_req.find(seq_id) != m_seq_to_req.end());
      current_request = m_seq_to_req[seq_id];
      m_seq_to_req.erase(seq_id);
    }

    ceph_assert(current_request != nullptr);
    // 闭包同时保留请求与回复，执行期间无需持有请求表锁。
    auto process_reply = new LambdaContext([current_request, reply]
      (bool dedicated) {
       if (dedicated) {
         // dedicated thrad to execute this context.
       }
       // 交出一次性回调的所有权，回调返回后两个消息指针都将失效。
       current_request->process_msg.release()->complete(reply);
       delete current_request;
       delete reply;
    });

    // 配置专用线程时只在此排队，套接字线程可继续收包。
    if (m_worker_thread_num != 0) {
      boost::asio::post(*m_worker, [process_reply]() {
        process_reply->complete(true);
      });
    } else {
      // 零线程模式在当前线程执行，返回后才能继续接收。
      process_reply->complete(false);
    }
  }

  // if there is one request fails, just execute fault, then shutdown RO.
  // 区分注册前连接失败与工作会话中断，只有部分错误能走到回退通知。
  void CacheClient::fault(const int err_type,
                          const boost::system::error_code& ec) {
    ldout(m_cct, 20) << "fault." << ec.message() << dendl;

    // 建连失败时尚未开放查询，清理描述符后交由连接回调报告。
    if (err_type == ASIO_ERROR_CONNECT) {
       ceph_assert(!m_session_work.load());
       if (ec == boost::asio::error::connection_refused) {
         ldout(m_cct, 20) << "Connecting RO daenmon fails : "<< ec.message()
                        << ". Immutable-object-cache daemon is down ? "
                        << "Data will be read from ceph cluster " << dendl;
       } else {
         ldout(m_cct, 20) << "Connecting RO daemon fails : "
                        << ec.message() << dendl;
       }

       // 只关闭已经打开的描述符，关闭失败也不在这里重试。
       if (m_dm_socket.is_open()) {
         // Set to indicate what error occurred, if any.
         // Note that, even if the function indicates an error,
         // the underlying descriptor is closed.
         boost::system::error_code close_ec;
         m_dm_socket.close(close_ec);
         if (close_ec) {
           ldout(m_cct, 20) << "close: " << close_ec.message() << dendl;
         }
      }
      return;
    }

    // 已失效或尚未注册时直接返回，不重复遍历请求表。
    if (!m_session_work.load()) {
      return;
    }

    /* when current session don't work, ASIO will don't receive any new request from hook.
     * On the other hand, for pending request of ASIO, cancle these request,
     * then call their callback. these request which are cancled by this method,
     * will be re-dispatched to RADOS layer.
     * make sure just have one thread to modify execute below code. */
    // 先让后续对象读绕过缓存，再处理本次故障。
    m_session_work.store(false);

    // 显式的不完整消息错误触发断言。
    if (err_type == ASIO_ERROR_MSG_INCOMPLETE) {
       ldout(m_cct, 20) << "ASIO In-complete message." << ec.message() << dendl;
       ceph_assert(0);
    }

    // 普通读错误继续向下关闭连接并通知在途请求。
    if (err_type == ASIO_ERROR_READ) {
       ldout(m_cct, 20) << "ASIO async read fails : " << ec.message() << dendl;
    }

    // 已注册会话的写故障会断言，不能假定所有错误都能回退。
    if (err_type == ASIO_ERROR_WRITE) {
       ldout(m_cct, 20) << "ASIO asyn write fails : " << ec.message() << dendl;
       // CacheClient should not occur this error.
       ceph_assert(0);
    }

    // currently, for any asio error, just shutdown RO.
    // 关闭连接以终止这条字节流上的后续收发。
    close();

    /* all pending request, which have entered into ASIO,
     * will be re-dispatched to RADOS.*/
    {
      // 持锁遍历仍未匹配的请求，回调在此锁内同步执行。
      std::lock_guard locker{m_lock};
      for (auto it : m_seq_to_req) {
        // 直接把原请求标为回源，让父缓存分派层继续向下读。
        it.second->type = RBDSC_READ_RADOS;
        it.second->process_msg->complete(it.second);
      }
      // 清空映射只移除指针，此处没有正常回复路径的显式请求删除。
      m_seq_to_req.clear();
    }

    ldout(m_cct, 20) << "Because ASIO domain socket fails, just shutdown RO.\
                       Later all reading will be re-dispatched RADOS layer"
                       << ec.message() << dendl;
  }

  // TODO : re-implement this method
  // 在套接字上同步完成注册握手，区分传输返回值与注册回调结果。
  int CacheClient::register_client(Context* on_finish) {
    // 携带客户端版本，让服务端选择对象不存在时的应答形式。
    ObjectCacheRequest* reg_req = new ObjectCacheRegData(RBDSC_REGISTER,
                                                         m_sequence_id++,
                                                         ceph_version_to_str());
    // 注册帧单独编码发送，不进入查询序号表。
    reg_req->encode();

    bufferlist bl;
    bl.append(reg_req->get_payload_bufferlist());

    uint64_t ret;
    boost::system::error_code ec;

    // 先写完整注册帧，再开始等待确认。
    ret = boost::asio::write(m_dm_socket,
      boost::asio::buffer(bl.c_str(), bl.length()), ec);

    // 写失败直接返回，未调用完成回调，也未走下方请求释放。
    if (ec || ret != bl.length()) {
      fault(ASIO_ERROR_WRITE, ec);
      return -1;
    }
    // 同步写已结束，可以释放注册请求。
    delete reg_req;

    // 复用构造时分配的头部缓冲区读取确认帧。
    ret = boost::asio::read(m_dm_socket,
      boost::asio::buffer(m_bp_header.c_str(), get_header_size()), ec);
    // 头部读取失败直接返回负值，调用方不会收到注册回调。
    if (ec || ret != get_header_size()) {
      fault(ASIO_ERROR_READ, ec);
      return -1;
    }

    // 依据头部长度为确认消息的公共字段分配空间。
    uint64_t data_len = get_data_len(m_bp_header.c_str());
    bufferptr bp_data(buffer::create(data_len));

    // 同步读足正文后才能判定消息类型。
    ret = boost::asio::read(m_dm_socket, boost::asio::buffer(bp_data.c_str(),
                            data_len), ec);
    // 正文不完整同样跳过完成回调。
    if (ec || ret != data_len) {
      fault(ASIO_ERROR_READ, ec);
      return -1;
    }

    bufferlist data_buffer;
    // 拼接版本头与正文后复用通用解码器。
    data_buffer.append(m_bp_header);
    data_buffer.append(std::move(bp_data));
    ObjectCacheRequest* req = decode_object_cache_request(data_buffer);
    // 此处按消息类型确认注册，没有另行比对序号。
    if (req->type == RBDSC_REGISTER_REPLY) {
      // 在通知上层前开放查询，使回调能观察到可用状态。
      m_session_work.store(true);
      on_finish->complete(0);
    } else {
      // 收到其他类型时通过回调报告失败，函数本身仍返回零。
      on_finish->complete(-1);
    }

    // 回调只接收整数结果，回复对象由这里回收。
    delete req;
    return 0;
  }

}  // namespace immutable_obj_cache
}  // namespace ceph
