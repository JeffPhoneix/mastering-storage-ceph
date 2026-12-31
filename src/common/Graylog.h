// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_LOG_GRAYLOG_H
#define __CEPH_LOG_GRAYLOG_H

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/udp.hpp>
#include <boost/iostreams/filtering_stream.hpp>
#include <boost/iostreams/filter/zlib.hpp>

#include "include/ceph_assert.h"  // boost clobbers this

#include <sstream>

struct uuid_d;
class LogEntry;

namespace ceph {

class Formatter;

namespace logging {

class Entry;
class SubsystemMap;

// Graylog logging backend: Convert log datastructures (LogEntry, Entry) to
// GELF (http://www.graylog2.org/resources/gelf/specification) and send it
// to a GELF UDP receiver

// 两类日志共用可复用的编码和压缩状态，同一实例的调用需由外层串行化。
class Graylog
{
 public:

  /**
   * Create Graylog with SubsystemMap. log_entry will resolve the subsystem
   * id to string. Logging will not be ready until set_destination is called
   * @param s SubsystemMap
   * @param logger Value for key "_logger" in GELF
   */
  // 进程日志借用子系统表以补充可读名称。
  Graylog(const SubsystemMap * const s, const std::string &logger);

  /**
   * Create Graylog without SubsystemMap. Logging will not be ready
   * until set_destination is called
   * @param logger Value for key "_logger" in GELF
   */
  // 集群日志无需子系统表，仍需另设接收地址。
  explicit Graylog(const std::string &logger);
  // 由成员析构释放编码器、流和网络上下文。
  virtual ~Graylog();

  // 设置消息标注的来源主机，要求名称非空。
  void set_hostname(const std::string& host);
  // 保存集群标识的文本副本。
  void set_fsid(const uuid_d& fsid);

  // 同步解析目的端点，失败后暂停发送直到重新设置成功。
  void set_destination(const std::string& host, int port);

  // 在调用期读取进程日志正文和线程信息。
  void log_entry(const Entry& e);
  // 借用集群日志指针，把发送端身份和通道附到消息中。
  void log_log_entry(LogEntry const * const e);

  // 允许通道或日志后端共享发送器的所有权。
  typedef std::shared_ptr<Graylog> Ref;

 private:
  // 可空的子系统名称表，非空时由创建者维护寿命。
  SubsystemMap const * const m_subs;

  // 初始禁止发送，仅在目的地址解析成功后开启。
  bool m_log_dst_valid = false;

  // 记录产生日志的主机，与远端接收地址分开。
  std::string m_hostname;
  // 文本化的集群标识，供每条日志复用。
  std::string m_fsid;
  // 区分进程日志和集群日志的来源标签。
  std::string m_logger;

  // 缓存首个解析结果，发送前还需检查有效标志。
  boost::asio::ip::udp::endpoint m_endpoint;
  // 为同步解析器和每次发送的局部套接字提供执行上下文。
  boost::asio::io_context m_io_service;

  // 独占整条消息的结构化编码器。
  std::unique_ptr<Formatter> m_formatter;
  // 单独编码集群日志的实体身份与地址。
  std::unique_ptr<Formatter> m_formatter_section;
  // 暂存来源字段的文本，随后作为字符串写进外层消息。
  std::stringstream m_ostream_section;
  // 保存一条消息压缩后的完整二进制内容。
  std::stringstream m_ostream_compressed;
  // 将格式化输出依次送入压缩器和二进制流。
  boost::iostreams::filtering_ostream m_ostream;
  // 每次组装过滤链时加入此压缩器。
  boost::iostreams::zlib_compressor m_compressor;

};

}
}

#endif
