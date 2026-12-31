// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Graylog.h"

#include <iostream> // for std::cerr

#include "common/Formatter.h"
#include "common/LogEntry.h"
#include "include/uuid.h"
#include "log/Entry.h"
#include "log/SubsystemMap.h"

using std::cerr;

namespace ceph::logging {

// 初始化可复用的编码状态，构造阶段尚未解析远端地址。
Graylog::Graylog(const SubsystemMap * const s, const std::string &logger)
    : m_subs(s),
      m_logger(std::move(logger)),
      // 压缩结果可能含零字节，按二进制数据保留。
      m_ostream_compressed(std::stringstream::in |
                           std::stringstream::out |
                           std::stringstream::binary)
{
  // 主编码器负责外层消息，另一个编码器隔离来源字段的输出状态。
  m_formatter = std::unique_ptr<Formatter>(Formatter::create("json"));
  m_formatter_section = std::unique_ptr<Formatter>(Formatter::create("json"));
}

// 集群日志路径没有子系统编号到名称的映射需求。
Graylog::Graylog(const std::string &logger)
  : Graylog(nullptr, logger)
{}

// 套接字只在发送调用内存在，其余资源由成员自行析构。
Graylog::~Graylog()
{
}

// 将接收主机和端口同步解析为后续数据报使用的端点。
void Graylog::set_destination(const std::string& host, int port)
{
  try {
    // 解析器只在本次设置期间借用网络上下文。
    boost::asio::ip::udp::resolver resolver(m_io_service);
    // 选择首个结果，不在发送失败后轮换到其他地址。
    m_endpoint = *resolver.resolve(host, std::to_string(port)).cbegin();
    // 取得端点后才允许两个日志入口开始编码。
    m_log_dst_valid = true;
  } catch (boost::system::system_error const& e) {
    cerr << "Error resolving graylog destination: " << e.what() << std::endl;
    // 重新解析失败也会禁用旧地址，后续日志直接跳过。
    m_log_dst_valid = false;
  }
}

// 复制消息中的来源主机名。
void Graylog::set_hostname(const std::string& host)
{
  // 不接受空的来源标签。
  assert(!host.empty());
  m_hostname = host;
}

// 将二进制集群标识一次转换成后续消息可复用的字符串。
void Graylog::set_fsid(const uuid_d& fsid)
{
  // 局部缓冲容纳带分隔符的标识和末尾空字符。
  std::vector<char> buf(40);
  fsid.print(&buf[0]);
  // 复制文本后局部字符数组即可释放。
  m_fsid = std::string(&buf[0]);
}

// 把进程日志编码成一份压缩数据报并同步发出。
void Graylog::log_entry(const Entry& e)
{
  // 端点不可用时既不编码也不积压待重发消息。
  if (m_log_dst_valid) {
    // 在原条目存活期间借用正文视图。
    auto s = e.strv();

    // 以独立对象承载这一条日志的固定字段。
    m_formatter->open_object_section("");
    m_formatter->dump_string("version", "1.1");
    m_formatter->dump_string("host", m_hostname);
    m_formatter->dump_string("short_message", s);
    m_formatter->dump_string("_app", "ceph");
    // 将日志时钟转为秒和微秒，再合并成带小数的秒数。
    auto t = ceph::logging::log_clock::to_timeval(e.m_stamp);
    m_formatter->dump_float("timestamp", t.tv_sec + (t.tv_usec / 1000000.0));
    // 记录产生条目的线程和原始调试级别。
    m_formatter->dump_unsigned("_thread", (uint64_t)e.m_thread);
    m_formatter->dump_int("_level", e.m_prio);
    // 有映射表才补充名称，后面的数字编号始终保留。
    if (m_subs != NULL)
    m_formatter->dump_string("_subsys_name", m_subs->get_name(e.m_subsys));
    m_formatter->dump_int("_subsys_id", e.m_subsys);
    m_formatter->dump_string("_fsid", m_fsid);
    m_formatter->dump_string("_logger", m_logger);
    m_formatter->close_section();

    // 清除旧流状态并丢弃上次压缩字节，两步作用不同。
    m_ostream_compressed.clear();
    m_ostream_compressed.str("");

    // 移除旧过滤链，再按压缩器、输出缓冲的顺序连接。
    m_ostream.reset();

    m_ostream.push(m_compressor);
    m_ostream.push(m_ostream_compressed);

    // 将整条消息及换行送入压缩链。
    m_formatter->flush(m_ostream);
    m_ostream << std::endl;

    // 关闭过滤链写完压缩尾部，之后才能取完整数据报。
    m_ostream.reset();

    try {
      // 局部套接字按端点协议打开，离开作用域时自动关闭。
      boost::asio::ip::udp::socket socket(m_io_service);
      socket.open(m_endpoint.protocol());
      // 同步发送期间临时字符串仍有效，返回只说明本地发送调用完成。
      socket.send_to(boost::asio::buffer(m_ostream_compressed.str()), m_endpoint);
    // 网络异常仅报告到标准错误，本条不重试也不清除端点。
    } catch (boost::system::system_error const& e) {
      cerr << "Error sending graylog message: " << e.what() << std::endl;
    }
  }
}

// 将通道传来的集群条目连同来源快照封装为单个数据报。
void Graylog::log_log_entry(LogEntry const * const e)
{
  // 未配置成功时直接跳过，不保存借来的条目地址。
  if (m_log_dst_valid) {
    m_formatter->open_object_section("");
    m_formatter->dump_string("version", "1.1");
    m_formatter->dump_string("host", m_hostname);
    m_formatter->dump_string("short_message", e->msg);
    // 将时间戳中的微秒部分换算为小数秒。
    m_formatter->dump_float("timestamp", e->stamp.sec() + (e->stamp.usec() / 1000000.0));
    m_formatter->dump_string("_app", "ceph");

    // 配置实体名单独输出，数字身份与地址另行组合。
    m_formatter->dump_string("name", e->name.to_str());

    // 在辅助编码器中写入通信实体，避免改变外层字段结构。
    m_formatter_section->open_object_section("rank");
    e->rank.dump(m_formatter_section.get());
    m_formatter_section->close_section();

    // 接着写入同一来源的地址向量。
    m_formatter_section->open_object_section("addrs");
    e->addrs.dump(m_formatter_section.get());
    m_formatter_section->close_section();

    // 清掉上次来源文本，防止相邻条目的地址混在一起。
    m_ostream_section.clear();
    m_ostream_section.str("");
    // 先取出辅助编码结果，再作为单个字符串字段写入主对象。
    m_formatter_section->flush(m_ostream_section);
    m_formatter->dump_string("_who", m_ostream_section.str());

    // 保留发送端序号、级别和通道，便于与监视器日志关联。
    m_formatter->dump_int("_seq", e->seq);
    m_formatter->dump_string("_prio", clog_type_to_string(e->prio));
    m_formatter->dump_string("_channel", e->channel);
    m_formatter->dump_string("_fsid", m_fsid);
    m_formatter->dump_string("_logger", m_logger);
    m_formatter->close_section();

    // 重置二进制流的状态和内容，每条日志从空缓冲开始。
    m_ostream_compressed.clear();
    m_ostream_compressed.str("");

    // 断开上一条消息的过滤链。
    m_ostream.reset();

    // 重新接好压缩器和接收压缩字节的流。
    m_ostream.push(m_compressor);
    m_ostream.push(m_ostream_compressed);

    // 将本条完整对象送入压缩流并补上行尾。
    m_formatter->flush(m_ostream);
    m_ostream << std::endl;

    // 结束当前压缩流，令末尾字节在取缓冲内容前写完。
    m_ostream.reset();

    try {
      // 每条消息使用局部套接字，成功或抛出异常都会离开其作用域。
      boost::asio::ip::udp::socket socket(m_io_service);
      socket.open(m_endpoint.protocol());
      // str() 返回临时副本，缓冲视图只借用到同步发送结束，接收端无需回执。
      socket.send_to(boost::asio::buffer(m_ostream_compressed.str()), m_endpoint);
    // 只报告本次套接字错误，下一条仍用原端点，当前数据报不入重试队列。
    } catch (boost::system::system_error const& e) {
      cerr << "Error sending graylog message: " << e.what() << std::endl;
    }
  }
}

} // name ceph::logging
