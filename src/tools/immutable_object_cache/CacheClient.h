// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_CACHE_CLIENT_H
#define CEPH_CACHE_CACHE_CLIENT_H

#include <atomic>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/algorithm/string.hpp>

#include "include/ceph_assert.h"
#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "Types.h"
#include "SocketCommon.h"


namespace ceph {
namespace immutable_obj_cache {

using boost::asio::local::stream_protocol;

// 为父镜像对象读维护一条本地域套接字连接，按序号交还查询结果。
class CacheClient {
 public:
  // 保存守护进程端点并按配置建立可选的回调线程池。
  CacheClient(const std::string& file, CephContext* ceph_ctx);
  // 析构时停止事件循环并等待线程退出。
  ~CacheClient();
  // 启动处理连接与收发事件的线程。
  void run();
  // 只有收到注册确认后才向对象分派层报告可用。
  bool is_session_work();
  // 关闭套接字并撤销可用标志。
  void close();
  // 停止线程，调用方不能据此认定所有查询已回调。
  int stop();
  // 同步等待连接结果，需另有线程驱动事件循环。
  int connect();
  // 异步建连后由调用方接续注册。
  void connect(Context* on_finish);
  // 接管查询回调，返回的消息指针仅供回调期间使用。
  void lookup_object(std::string pool_nspace, uint64_t pool_id,
                     uint64_t snap_id, uint64_t object_size, std::string oid,
                     CacheGenContextURef&& on_finish);
  // 同步交换注册帧，传输失败直接返回负值。
  int register_client(Context* on_finish);

 private:
  // 取走一批待发字节，写完再检查新积压。
  void send_message();
  // 写链空闲时发起首批写入。
  void try_send();
  // 按连接阶段和错误类型决定关闭、回退或断言。
  void fault(const int err_type, const boost::system::error_code& err);
  // 把连接结果转换成上层完成码。
  void handle_connect(Context* on_finish, const boost::system::error_code& err);
  // 接收链尚未启动时开始等回复。
  void try_receive();
  // 在已设置读取标志的前提下启动一帧读取。
  void receive_message();
  // 取出匹配序号的请求并安排执行其回调。
  void process(ObjectCacheRequest* reply, uint64_t seq_id);
  // 先读固定长度的编码头。
  void read_reply_header();
  // 头部完整后据其声明的字节数分配正文。
  void handle_reply_header(bufferptr bp_head,
                           const boost::system::error_code& ec,
                           size_t bytes_transferred);
  // 跨异步读取保留头部和正文缓冲区。
  void read_reply_data(bufferptr&& bp_head, bufferptr&& bp_data,
                       const uint64_t data_len);
  // 拼回完整帧并决定是否继续接收。
  void handle_reply_data(bufferptr bp_head, bufferptr bp_data,
                        const uint64_t data_len,
                        const boost::system::error_code& ec,
                        size_t bytes_transferred);

 private:
  // 借用镜像上下文提供的配置和日志环境。
  CephContext* m_cct;
  // 连接、套接字读写回调共用此事件循环。
  boost::asio::io_context m_io_service;
  // 暂无请求时仍维持事件循环运行。
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type> m_io_service_work;
  // 注册与后续查询共用同一条字节流。
  stream_protocol::socket m_dm_socket;
  // 由配置的套接字文件路径构造服务端地址。
  stream_protocol::endpoint m_ep;
  // run 启动后由 stop 等待此线程退出。
  std::shared_ptr<std::thread> m_io_thread;
  // 对象读分派层跨线程检查的注册可用标志。
  std::atomic<bool> m_session_work;

  // 零表示直接在套接字回调中交付查询结果。
  uint64_t m_worker_thread_num;
  // 仅配置专用线程时创建的回调队列。
  boost::asio::io_context* m_worker;
  // 保存各个执行线程，停止时逐一等待并释放。
  std::vector<std::thread*> m_worker_threads;
  // 防止工作线程在首个回复入队前退出。
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>* m_worker_io_service_work;

  // 标识是否已有批量写在推进。
  std::atomic<bool> m_writing;
  // 标识是否已启动连续读帧流程。
  std::atomic<bool> m_reading;
  // 注册与查询共用的连接内序号计数器。
  std::atomic<uint64_t> m_sequence_id;
  // 串行化待发字节的交接与在途请求表的增删。
  ceph::mutex m_lock =
    ceph::make_mutex("ceph::cache::cacheclient::m_lock");
  // 以序号保留原请求及其完成回调，允许按回复序号匹配。
  std::map<uint64_t, ObjectCacheRequest*> m_seq_to_req;
  // 累积尚未交给异步写操作的编码帧。
  bufferlist m_outcoming_bl;
  // 专供同步注册读取回复头，普通查询另行分配。
  bufferptr m_bp_header;
};

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif  // CEPH_CACHE_CACHE_CLIENT_H
