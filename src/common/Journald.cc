// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Journald.h"

#include <fcntl.h>
#include <iterator>
#include <memory>
#include <string>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <syslog.h>
#include <unistd.h>

#include <iostream> // for std::cerr

#include <boost/endian/conversion.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include "include/ceph_assert.h"
#include "common/LogEntry.h"
#include "log/Entry.h"
#include "log/SubsystemMap.h"
#include "msg/msg_fmt.h"

namespace ceph::logging {

namespace {
// 把集群日志数据报和文件描述符都发往同一个本机日志套接字。
const struct sockaddr_un sockaddr = {
  AF_UNIX,
  "/run/systemd/journal/socket",
};

// 通过 Unix 套接字的辅助数据发送承载日志的文件描述符。
ssize_t sendmsg_fd(int transport_fd, int fd)
{
  // 控制区只容纳一个描述符及其控制消息头。
  constexpr size_t control_len = CMSG_LEN(sizeof(int));
  char control[control_len];
  // 正文已经写入文件，这次消息不再附带普通数据向量。
  struct msghdr mh = {
    (struct sockaddr*)&sockaddr, // msg_name
    sizeof(sockaddr),            // msg_namelen
    nullptr,                     // msg_iov
    0,                           // msg_iovlen
    &control,                    // msg_control
    control_len,                 // msg_controllen
  };
  // 发送前要求传输套接字有效。
  ceph_assert(transport_fd >= 0);

  // 在首个控制头中声明要传递文件引用。
  struct cmsghdr *cmsg = CMSG_FIRSTHDR(&mh);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(int));
  // 把本进程的描述符放入控制数据，由内核为接收端传递引用。
  *reinterpret_cast<int *>(CMSG_DATA(cmsg)) = fd;

  // 返回系统调用结果，由外层统一关闭本地文件描述符。
  return sendmsg(transport_fd, &mh, MSG_NOSIGNAL);
}

char map_prio(short ceph_prio)
{
  if (ceph_prio < 0)
    return LOG_ERR;
  if (ceph_prio == 0)
    return LOG_WARNING;
  if (ceph_prio < 5)
    return LOG_NOTICE;
  if (ceph_prio < 10)
    return LOG_INFO;
  return LOG_DEBUG;
}
}

namespace detail {
// 将进程标识、动态字段、借用的正文和结束换行组织成四段。
class EntryEncoderBase {
 public:
  // 预置末尾换行，其余三个向量分别在构造和逐条编码时绑定。
  EntryEncoderBase():
    m_msg_vec {
     {}, {}, {}, { (char *)"\n", 1 },
    }
  {
    // 用进程短名构造可跨多条记录复用的标识字段。
    std::string id = program_invocation_short_name;
    // 逐字符替换换行，防止进程名提前结束字段。
    for (auto& c : id) {
      if (c == '\n')
        c = '_';
    }
    // 先生成完整标识再保存数据地址，后续发送期间保持字符串稳定。
    static_segment = "SYSLOG_IDENTIFIER=" + id + "\n";
    m_msg_vec[0].iov_base = static_segment.data();
    m_msg_vec[0].iov_len = static_segment.size();
  }

  // 向量指向对象内部存储，直接复制会让副本继续引用原对象。
  EntryEncoderBase(const EntryEncoderBase&) = delete; // we have self-referencing pointers

  // 向客户端提供数组首地址，后续编码只更新数组内的元素。
  constexpr struct iovec *iovec() { return this->m_msg_vec; }
  // 消息头需要向量个数，不能传入数组占用的字节数。
  constexpr std::size_t iovec_len()
  {
    return sizeof(m_msg_vec) / sizeof(m_msg_vec[0]);
  }

 private:
  // 四个向量只描述各段地址和长度，不接管日志正文。
  struct iovec m_msg_vec[4];
  // 为首段提供与编码器同寿命的存储。
  std::string static_segment;

 protected:
  // 复用动态元数据缓冲，每次扩容后需重新绑定向量。
  fmt::memory_buffer meta_buf;

  // 第二段容纳字段文本和紧随其后的正文长度。
  struct iovec &meta_vec() { return m_msg_vec[1]; }
  // 第三段直接指向当前记录的消息字节。
  struct iovec &msg_vec() { return m_msg_vec[2]; }
};

class EntryEncoder : public EntryEncoderBase {
 public:
  void encode(const Entry& e, const SubsystemMap *s)
  {
    meta_buf.clear();
    fmt::format_to(std::back_inserter(meta_buf),
      R"(PRIORITY={:d}
CEPH_SUBSYS={}
TIMESTAMP={}
CEPH_PRIO={}
THREAD={:016x}
MESSAGE
)",
      map_prio(e.m_prio),
      s->get_name(e.m_subsys),
      e.m_stamp.time_since_epoch().count().count,
      e.m_prio,
      e.m_thread);

    uint64_t msg_len = boost::endian::native_to_little<uint64_t>(e.size());
    meta_buf.resize(meta_buf.size() + sizeof(msg_len));
    memcpy(meta_buf.end() - sizeof(msg_len), &msg_len, sizeof(msg_len));

    meta_vec().iov_base = meta_buf.data();
    meta_vec().iov_len = meta_buf.size();

    msg_vec().iov_base = (void *)e.strv().data();
    msg_vec().iov_len = e.size();
  }
};

// 将监视器收到的集群日志编码为带来源、序号和频道的记录。
class LogEntryEncoder : public EntryEncoderBase {
 public:
  // 重建当前记录的动态字段并借用正文，调用方需在下一次编码前完成发送。
  void encode(const LogEntry& le)
  {
    // 清空上一条记录留下的字段，保留缓冲供本次写入。
    meta_buf.clear();
    // 按日志协议逐行编码元数据，以单独的 MESSAGE 字段名引出二进制正文。
    fmt::format_to(std::back_inserter(meta_buf),
      R"(PRIORITY={:d}
TIMESTAMP={}
CEPH_NAME={}
CEPH_RANK={}
CEPH_SEQ={}
CEPH_CHANNEL={}
MESSAGE
)",
      // 将集群优先级映射为系统日志级别，时间戳按纳秒传递。
      clog_type_to_syslog_level(le.prio),
      le.stamp.to_nsec(),
      le.name.to_str(),
      le.rank,
      le.seq,
      le.channel);

    // 以小端八字节表示正文长度，正文中的换行不会被当成字段分隔符。
    uint64_t msg_len = boost::endian::native_to_little<uint64_t>(le.msg.size());
    // 在元数据尾部追加长度字段，大小不含记录末尾的换行。
    meta_buf.resize(meta_buf.size() + sizeof(msg_len));
    *(reinterpret_cast<uint64_t*>(meta_buf.end()) - 1) = msg_len;

    // 扩容可能改变地址，完成写入后再更新第二段的指针和长度。
    meta_vec().iov_base = meta_buf.data();
    meta_vec().iov_len = meta_buf.size();

    // 正文直接引用传入字符串，按实际字节数发送，不附加终止空字符。
    msg_vec().iov_base = (void *)le.msg.data();
    msg_vec().iov_len = le.msg.size();
  }
};

// 记录本客户端为大消息选择的临时文件创建方式。
enum class JournaldClient::MemFileMode {
  // 优先创建可在写完后禁止修改的匿名内存文件。
  MEMFD_CREATE,
  // 其次尝试在共享内存目录直接创建无名文件。
  OPEN_TMPFILE,
  // 最后尝试创建具名文件后立即移除目录项。
  OPEN_UNLINK,  
};

// 文件系统回退路径使用共享内存目录。
constexpr const char *mem_file_dir = "/dev/shm";

// 构造期间探测一次文件创建方式，之后每次回退按选定模式重新打开。
void JournaldClient::detect_mem_file_mode()
{
  // 先探测允许添加封印且执行新程序时关闭的内存文件。
  int memfd = memfd_create("ceph-journald", MFD_ALLOW_SEALING | MFD_CLOEXEC);
  // 探测成功只保存模式，立即关闭探测用描述符。
  if (memfd >= 0) {
    mem_file_mode = MemFileMode::MEMFD_CREATE;
    close(memfd);
    return;
  }
  // 首选方式不可用时尝试目录下的匿名临时文件。
  memfd = open(mem_file_dir, O_TMPFILE | O_EXCL | O_CLOEXEC, S_IRUSR | S_IWUSR);
  // 第二种方式成功也只保留选择结果，释放探测文件。
  if (memfd >= 0) {
    mem_file_mode = MemFileMode::OPEN_TMPFILE;
    close(memfd);
    return;
  }
  // 前两种探测均失败时留到实际发送再尝试具名临时文件。
  mem_file_mode = MemFileMode::OPEN_UNLINK;
}

// 为当前这一条日志创建文件，返回的有效描述符由发送路径负责关闭。
int JournaldClient::open_mem_file()
{
  // 只尝试已选模式，本次打开失败不会重新探测其他模式。
  switch (mem_file_mode) {
  case MemFileMode::MEMFD_CREATE:
    // 允许写完日志后为此文件添加不可修改的封印。
    return memfd_create("ceph-journald", MFD_ALLOW_SEALING | MFD_CLOEXEC);
  case MemFileMode::OPEN_TMPFILE:
    // 用与探测时相同的目录和标志请求无名文件。
    return open(mem_file_dir, O_TMPFILE | O_EXCL | O_CLOEXEC, S_IRUSR | S_IWUSR);
  case MemFileMode::OPEN_UNLINK:
    // 每次调用提供新的可写模板，供 mkostemp 填入唯一名称。
    char mem_file_template[] = "/dev/shm/ceph-journald-XXXXXX";
    int fd = mkostemp(mem_file_template, O_CLOEXEC);
    // 尝试移除目录项，成功后仍可通过打开的描述符访问文件。
    unlink(mem_file_template);
    return fd;
  }
  // 模式不在枚举列出的三种情况内时中止。
  ceph_abort("Unexpected mem_file_mode");
}

// 固定消息目的地址并建立供各条记录复用的数据报套接字。
JournaldClient::JournaldClient() :
  m_msghdr({
    (struct sockaddr*)&sockaddr, // msg_name
    sizeof(sockaddr),            // msg_namelen
  })
{
  // 套接字在执行新程序时自动关闭，避免跨程序继承。
  fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
  // 这里断言描述符严格大于零，创建失败不会转换为单条发送错误。
  ceph_assertf(fd > 0, "socket creation failed: %s", strerror(errno));

  // 尝试将发送缓冲设为两兆字节，设置结果未在这里检查。
  int sendbuf = 2 * 1024 * 1024;
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sendbuf, sizeof(sendbuf));

  // 提前选择超出数据报容量时的备用传输方式。
  detect_mem_file_mode();
}

// 客户端销毁时关闭长期持有的传输套接字。
JournaldClient::~JournaldClient()
{
  close(fd);
}

// 先直接发送向量，仅在消息过大或缓冲不足时改传文件。
int JournaldClient::send()
{
  // 同步提交当前向量，成功只说明发送调用已接受消息。
  int ret = sendmsg(fd, &m_msghdr, MSG_NOSIGNAL);
  if (ret >= 0)
    return 0;

  /* Fail silently if the journal is not available */
  // 日志套接字不存在时静默返回失败，不创建备用文件。
  if (errno == ENOENT)
    return -1;

  // 除消息过大、缓冲不足外的错误直接报告并结束。
  if (errno != EMSGSIZE && errno != ENOBUFS) {
    std::cerr << "Failed to send log to journald: " << strerror(errno) << std::endl;
    return -1;
  }
  /* Message doesn't fit... Let's dump the data in a memfd and
   * just pass a file descriptor of it to the other side.
   */
  // 为本次回退单独打开文件，原有向量仍指向当前记录。
  int buffer_fd = open_mem_file();
  // 打开失败时没有可关闭的文件，直接返回负一。
  if (buffer_fd < 0) {
    std::cerr << "Failed to open buffer_fd while sending log to journald: " << strerror(errno) << std::endl;
    return -1;
  }

  // 按原顺序一次写入各段，此处只检查负返回值，未补写短写部分。
  ret = writev(buffer_fd, m_msghdr.msg_iov, m_msghdr.msg_iovlen);
  // 写入报错后不再传递文件，转到统一关闭路径。
  if (ret < 0) {
    std::cerr << "Failed to write to buffer_fd while sending log to journald: " << strerror(errno) << std::endl;
    goto err_close_buffer_fd;
  }

  // 只有可加封印的内存文件才在传递之前锁定内容和大小。
  if (mem_file_mode == MemFileMode::MEMFD_CREATE) {
    ret = fcntl(buffer_fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_WRITE | F_SEAL_SEAL);
    // 加封失败也要关闭本次文件，避免传出仍可改写的内容。
    if (ret) {
      std::cerr << "Failed to seal buffer_fd while sending log to journald: " << strerror(errno) << std::endl;
      goto err_close_buffer_fd;
    }
  }
  
  // 改用控制消息传递已写入的文件引用。
  ret = sendmsg_fd(fd, buffer_fd);
  // 传递失败时保留关闭责任，不会再次尝试数据报正文。
  if (ret < 0) {
    /* Fail silently if the journal is not available */
    // 接收端已消失时跳过报错输出，仍执行文件清理。
    if (errno == ENOENT)
      goto err_close_buffer_fd;

    std::cerr << "Failed to send fd while sending log to journald: " << strerror(errno) << std::endl;
    goto err_close_buffer_fd;
  }
  // 发送成功后内核已接管传递中的引用，本地可立即关闭。
  close(buffer_fd);
  return 0;

// 文件打开后的各条失败路径都在这里关闭一次并返回负一。
err_close_buffer_fd:
  close(buffer_fd);
  return -1;
}

} // namespace ceph::logging::detail

JournaldLogger::JournaldLogger(const SubsystemMap *s) :
  m_entry_encoder(std::make_unique<detail::EntryEncoder>()),
  m_subs(s)
{
  client.m_msghdr.msg_iov = m_entry_encoder->iovec();
  client.m_msghdr.msg_iovlen = m_entry_encoder->iovec_len();
}

JournaldLogger::~JournaldLogger() = default;

int JournaldLogger::log_entry(const Entry& e)
{
  m_entry_encoder->encode(e, m_subs);
  return client.send();
}

// 集群日志器独占编码器，构造时把四段向量绑定到客户端消息头。
JournaldClusterLogger::JournaldClusterLogger() :
  m_log_entry_encoder(std::make_unique<detail::LogEntryEncoder>())
{
  // 保存稳定的数组地址和元素数，逐条发送时只需更新段内容。
  client.m_msghdr.msg_iov = m_log_entry_encoder->iovec();
  client.m_msghdr.msg_iovlen = m_log_entry_encoder->iovec_len();
}

// 随日志器销毁编码器和客户端，由各成员回收缓冲及套接字。
JournaldClusterLogger::~JournaldClusterLogger() = default;

// 同步编码并发送一条监视器日志，共用同一实例的调用需串行进行。
int JournaldClusterLogger::log_log_entry(const LogEntry &le)
{
  // 更新借用当前正文的向量后立即发送，返回值不表示日志已持久化。
  m_log_entry_encoder->encode(le);
  return client.send();
}

}
