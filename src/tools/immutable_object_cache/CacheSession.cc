// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/asio/error.hpp>
#include <boost/asio/placeholders.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>
#include <boost/bind/bind.hpp>
#include "common/debug.h"
#include "common/ceph_context.h"
#include "CacheSession.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::CacheSession: " << this << " " \
                           << __func__ << ": "


namespace ceph {
namespace immutable_obj_cache {

// 用监听器的事件循环建立会话，缓存该连接专用的处理入口。
CacheSession::CacheSession(io_context& io_service,
                           ProcessMsg processmsg,
                           CephContext* cct)
    : m_dm_socket(io_service),
      m_server_process_msg(processmsg), m_cct(cct) {
  // 按协议固定头长分配一次，后续请求串行复用。
  m_bp_header = buffer::create(get_header_size());
}

// 会话引用耗尽后关闭仍打开的描述符。
CacheSession::~CacheSession() {
  close();
}

// 监听器直接向这个套接字接入新连接。
stream_protocol::socket& CacheSession::socket() {
  return m_dm_socket;
}

// 复制注册信息，避免请求释放后版本字符串失效。
void CacheSession::set_client_version(const std::string &version) {
  m_client_version = version;
}

// 控制器以版本是否为空选择对象缺失时的路径表示。
const std::string &CacheSession::client_version() const {
  return m_client_version;
}

// 关闭本连接，已关闭的套接字无需再次操作。
void CacheSession::close() {
  if (m_dm_socket.is_open()) {
    boost::system::error_code close_ec;
    // 用错误码接收关闭结果，失败只记录日志。
    m_dm_socket.close(close_ec);
    if (close_ec) {
       ldout(m_cct, 20) << "close: " << close_ec.message() << dendl;
    }
  }
}

// 接入后先等待完整帧头，不预设首帧的消息类型。
void CacheSession::start() {
  read_request_header();
}

// 读取固定前缀，回调持有会话以保留套接字及成员缓冲区。
void CacheSession::read_request_header() {
  ldout(m_cct, 20) << dendl;
  // 字节流可能拆包，按头部长度累计读取。
  boost::asio::async_read(m_dm_socket,
    boost::asio::buffer(m_bp_header.c_str(), get_header_size()),
    boost::asio::transfer_exactly(get_header_size()),
    boost::bind(&CacheSession::handle_request_header,
     shared_from_this(), boost::asio::placeholders::error,
     boost::asio::placeholders::bytes_transferred));
}

// 只有帧头完整才可解释正文长度。
void CacheSession::handle_request_header(const boost::system::error_code& err,
                                         size_t bytes_transferred) {
  ldout(m_cct, 20) << dendl;
  // 头部短读或出错后不再续读下一帧。
  if (err || bytes_transferred != get_header_size()) {
    fault(err);
    return;
  }

  // 长度字段已经排除头部本身。
  read_request_data(get_data_len(m_bp_header.c_str()));
}

// 为本帧申请正文空间并把存储引用交给异步回调。
void CacheSession::read_request_data(uint64_t data_len) {
  ldout(m_cct, 20) << dendl;
  bufferptr bp_data(buffer::create(data_len));
  // 读取长度以对端声明的字节数为准。
  boost::asio::async_read(m_dm_socket,
    boost::asio::buffer(bp_data.c_str(), bp_data.length()),
    boost::asio::transfer_exactly(data_len),
    boost::bind(&CacheSession::handle_request_data,
      shared_from_this(), bp_data, data_len,
      boost::asio::placeholders::error,
      boost::asio::placeholders::bytes_transferred));
}

// 完整请求在本轮读回调中分派和释放。
void CacheSession::handle_request_data(bufferptr bp, uint64_t data_len,
                                      const boost::system::error_code& err,
                                      size_t bytes_transferred) {
  ldout(m_cct, 20) << dendl;
  // 缺少正文字节时终止接收链，避免提交残缺请求。
  if (err || bytes_transferred != data_len) {
    fault(err);
    return;
  }

  bufferlist bl_data;

  // 还原带版本头的完整编码帧，正文移入临时列表。
  bl_data.append(m_bp_header);
  bl_data.append(std::move(bp));

  // 按消息类型构造具体请求对象。
  ObjectCacheRequest* req = decode_object_cache_request(bl_data);

  // 控制器同步查表并提交回复，后台填充不持有这个请求。
  process(req);
  // 控制器返回后即可删除请求，异步写另持编码字节。
  delete req;
  // 不等回复写完就读取下一帧。
  read_request_header();
}

// 传出当前会话，让控制器将应答送回原连接。
void CacheSession::process(ObjectCacheRequest* req) {
  ldout(m_cct, 20) << dendl;
  m_server_process_msg(this, req);
}

// 将回复转换为独立字节流，调用返回时写操作可能仍在进行。
void CacheSession::send(ObjectCacheRequest* reply) {
  ldout(m_cct, 20) << dendl;
  bufferlist bl;
  // 先编码再把载荷引用移交给发送缓冲区。
  reply->encode();
  bl.append(reply->get_payload_bufferlist());
  // bl owns the encoded payload; free reply here so it can't leak if the
  // handler is dropped on teardown.
  delete reply;

  // 写回调按值保存字节列表，仅以裸指针引用会话。
  boost::asio::async_write(m_dm_socket,
        boost::asio::buffer(bl.c_str(), bl.length()),
        boost::asio::transfer_exactly(bl.length()),
        [this, bl](const boost::system::error_code& err,
          size_t bytes_transferred) {
          // 短写与写错误只进入故障记录，不重新发送。
          if (err || bytes_transferred != bl.length()) {
            fault(err);
            return;
          }
        });
}

// 此处只记录错误，连接寿命仍由持有会话的引用决定。
void CacheSession::fault(const boost::system::error_code& ec) {
  ldout(m_cct, 20) << "session fault : " << ec.message() << dendl;
}

}  // namespace immutable_obj_cache
}  // namespace ceph
