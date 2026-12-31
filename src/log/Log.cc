// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Log.h"

#include "common/errno.h"
#include "common/safe_io.h"
#include "common/Graylog.h"
#include "common/Journald.h"
#include "common/valgrind.h"

#include "include/ceph_assert.h"
#include "include/compat.h"
#include "include/on_exit.h"
#include "include/uuid.h"

#include "Entry.h"
#include "LogClock.h"
#include "SubsystemMap.h"

#include <boost/container/vector.hpp>

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <syslog.h>

#include <algorithm>
#include <atomic>
#include <iostream>
#include <set>

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>

// 文件缓冲追加完整行后超过 65536 字节才提前写出。
#define MAX_LOG_BUF 65536

namespace ceph {
namespace logging {

// 集中保存各日志实例登记的进程退出回调。
static OnExitManager exit_callbacks;

// Static hook for getting log prefix (set by tests).
// Atomic because the log thread reads it while test fixtures set and clear it.
static std::atomic<Log::prefix_hook_t> prefix_hook = nullptr;

// 退出时通过间接指针确认日志器是否仍可使用。
static void log_on_exit(void *p)
{
  // 回调参数指向单独分配的指针槽，日志器析构时会把槽值清零。
  Log *l = *(Log **)p;
  // 仅对尚未析构的实例补做一次批量刷新。
  if (l)
    l->flush();
  // 无论实例是否还在，都由回调回收指针槽。
  delete (Log **)p;// Delete allocated pointer (not Log object, the pointer only!)
}

void Log::set_prefix_hook(prefix_hook_t hook)
{
  prefix_hook.store(hook);
}

// 借用子系统配置并建立默认容量的历史环，此时尚未启动线程。
Log::Log(const SubsystemMap *s)
  : m_indirect_this(nullptr),
    m_subs(s),
    m_recent(DEFAULT_MAX_RECENT)
{
  // 预留常用批量写入空间，单条长消息仍可触发扩容。
  m_log_buf.reserve(MAX_LOG_BUF);
  // 在第一次输出前检查默认标准错误描述符的类型。
  _configure_stderr();
}

// 日志器销毁前先让已登记的退出回调失去访问入口。
Log::~Log()
{
  // 仅在注册过退出刷新时才有指针槽需要清空。
  if (m_indirect_this) {
    *m_indirect_this = nullptr;
  }

  // 后台线程必须已由外部停止，否则仍可能访问即将销毁的成员。
  ceph_assert(!is_started());
  // 只关闭日志器自行打开的文件，借用的标准错误描述符留给调用方。
  if (m_fd >= 0) {
    // 关闭操作被信号中断时重试。
    VOID_TEMP_FAILURE_RETRY(::close(m_fd));
    m_fd = -1;
  }
}

// 非 Windows 平台先取消管道标记，查询描述符失败时保留普通流路径。
void Log::_configure_stderr()
{
#ifndef _WIN32
  stderr_is_fifo = false;
  struct stat info;
  if (int rc = fstat(m_fd_stderr, &info); rc == -1) {
    std::cerr << "failed to stat stderr: " << cpp_strerror(errno) << std::endl;
    return;
  }

  /* Writes of at most PIPE_BUF bytes to a FIFO are atomic, so
   * Log::_log_stderr() writes in such chunks to keep e.g. buggy container
   * runtimes from reading torn log lines, as long as a line fits in
   * PIPE_BUF bytes. See write/pwrite in IEEE Std 1003.1-2017.
   *
   * This isn't required on Windows.
   */
  stderr_is_fifo = S_ISFIFO(info.st_mode);
#endif // !_WIN32
}


// 按配置切换共享采样函数，已入队条目的时间戳保持不变。
///
void Log::set_coarse_timestamps(bool coarse) {
  // 此锁串行化本实例的刷新和配置操作，生产者取时间时并不持有它。
  std::scoped_lock lock(m_flush_mutex);
  // 启用粗粒度时后续文本时间只显示三位小数。
  if (coarse)
    Entry::clock().coarsen();
  else
    // 关闭粗粒度后恢复微秒显示。
    Entry::clock().refine();
}

// 登记一次退出刷新，退出与实例析构须由外部保证不并发。
void Log::set_flush_on_exit()
{
  // 串行检查和建立指针槽，避免同一实例重复登记。
  std::scoped_lock lock(m_flush_mutex);
  // Make sure we flush on shutdown.  We do this by deliberately
  // leaking an indirect pointer to ourselves (on_exit() can't
  // unregister a callback).  This is not racy only becuase we
  // assume that exit() won't race with ~Log().
  // 已有指针槽即表示回调已注册。
  if (m_indirect_this == NULL) {
    // 让回调持有可独立存活的槽，实例提前销毁时仍可判断是否跳过。
    m_indirect_this = new (Log*)(this);
    // 回调接管槽的释放责任，日志器本身仍由原调用方管理。
    exit_callbacks.add_callback(log_on_exit, m_indirect_this);
  }
}

// 改变后续提交检查的条数阈值，已有等待者仍需等通知。
void Log::set_max_new(std::size_t n)
{
  // 与提交方检查队列长度使用同一把锁。
  std::scoped_lock lock(m_queue_mutex);
  m_max_new = n;
}

// 调整可供回放的历史条数。
void Log::set_max_recent(std::size_t n)
{
  // 排除刷新期间向环中移动条目的操作。
  std::scoped_lock lock(m_flush_mutex);
  // 缩容时从环尾裁掉超出新容量的元素。
  m_recent.set_capacity(n);
}

// 记录下一次打开的目标路径，当前描述符暂时保持不变。
void Log::set_log_file(std::string_view fn)
{
  // 防止重开文件时读到正在替换的路径。
  std::scoped_lock lock(m_flush_mutex);
  m_log_file = fn;
}

// 复制标准错误专用前缀，传入视图可在返回后失效。
void Log::set_log_stderr_prefix(std::string_view p)
{
  // 与输出整批文本互斥，避免一批中途替换前缀。
  std::scoped_lock lock(m_flush_mutex);
  m_log_stderr_prefix = p;
}

// 在同一临界区内关闭旧文件并切换到新路径。
void Log::reopen_log_file()
{
  // 等当前批次写完再关闭描述符，避免写入已复用的编号。
  std::scoped_lock lock(m_flush_mutex);
  // 线程未启动时保留路径，由线程入口再尝试打开。
  if (!is_started()) {
    return;
  }
  // 标出重开操作所在的线程，供信号处理路径识别重入。
  m_flush_mutex_holder.store(pthread_self(), std::memory_order_relaxed);
  // 先释放旧文件，后续打开失败也不会回退到旧描述符。
  if (m_fd >= 0) {
    VOID_TEMP_FAILURE_RETRY(::close(m_fd));
    // 空路径时保持文件输出关闭。
    m_fd = -1;
  }
  // 只有非空路径才尝试创建或打开文件。
  if (m_log_file.length()) {
    // 追加写保留原内容，打开失败时负描述符使后续批次跳过文件。
    m_fd = ::open(m_log_file.c_str(), O_CREAT|O_WRONLY|O_APPEND|O_CLOEXEC, 0644);
    // 重开时仅在保存的属主或属组非零且打开成功时调整归属。
    if (m_fd >= 0 && (m_uid || m_gid)) {
      // 修改归属失败只报告错误，保留已打开的文件继续输出。
      if (::fchown(m_fd, m_uid, m_gid) < 0) {
	// 在格式化错误信息前保存系统错误码。
	int e = errno;
	std::cerr << "failed to chown " << m_log_file << ": " << cpp_strerror(e)
	     << std::endl;
      }
    }
  }
  // 离开重开路径前清除线程标记，作用域结束再释放锁。
  m_flush_mutex_holder.store(0, std::memory_order_relaxed);
}

// 直接修改当前文件归属，不更新重开时检查的两个成员。
void Log::chown_log_file(uid_t uid, gid_t gid)
{
  // 防止修改归属期间描述符被关闭或替换。
  std::scoped_lock lock(m_flush_mutex);
  // 文件未打开时跳过，本次参数不会留待重试。
  if (m_fd >= 0) {
    // 在已打开的文件上修改归属，避免重新按路径寻找文件。
    int r = ::fchown(m_fd, uid, gid);
    // 失败只向标准错误报告，不改变文件输出状态。
    if (r < 0) {
      r = -errno;
      std::cerr << "failed to chown " << m_log_file << ": " << cpp_strerror(r)
	   << std::endl;
    }
  }
}

// 一次更新系统日志的两项阈值。
void Log::set_syslog_level(int log, int crash)
{
  // 与批量分发共用刷新锁，避免在批次中途改级别。
  std::scoped_lock lock(m_flush_mutex);
  m_syslog_log = log;
  m_syslog_crash = crash;
}

// 更新标准错误输出级别，普通条目也按第二项筛选。
void Log::set_stderr_level(int log, int crash)
{
  // 刷新锁使本次更新与正在进行的标准错误输出互斥。
  std::scoped_lock lock(m_flush_mutex);
  m_stderr_log = log;
  m_stderr_crash = crash;
}

// 设置远端分发阈值，后端的创建和停用另行控制。
void Log::set_graylog_level(int log, int crash)
{
  // 在批次之间同时替换两个级别。
  std::scoped_lock lock(m_flush_mutex);
  m_graylog_log = log;
  m_graylog_crash = crash;
}

// 按需建立远端调试日志发送对象。
void Log::start_graylog(const std::string& host,
			const uuid_d& fsid)
{
  // 初始化完成前阻止刷新线程取用该对象。
  std::scoped_lock lock(m_flush_mutex);
  // 已经启动时保留现有实例及其配置。
  if (! m_graylog.get()) {
    // 传入子系统表供编码名称，并标记为调试日志来源。
    m_graylog = std::make_shared<Graylog>(m_subs, "dlog");
    // 写入产生日志的主机名，接收地址另由配置方设置。
    m_graylog->set_hostname(host);
    // 附带集群标识以区分不同集群的记录。
    m_graylog->set_fsid(fsid);
  }
}


// 停止后续批次向当前远端对象分发。
void Log::stop_graylog()
{
  // 等正在发送的批次结束后再撤销本实例的共享引用。
  std::scoped_lock lock(m_flush_mutex);
  m_graylog.reset();
}

// 保存本地日志服务的两项过滤级别。
void Log::set_journald_level(int log, int crash)
{
  // 刷新锁将级别变更与本批次的筛选隔开。
  std::scoped_lock lock(m_flush_mutex);
  m_journald_log = log;
  m_journald_crash = crash;
}

// 首次启用时为本地日志服务创建独占客户端。
void Log::start_journald_logger()
{
  // 在刷新锁内检查并创建，避免发送期间替换客户端。
  std::scoped_lock lock(m_flush_mutex);
  // 重复启用时继续复用原有客户端。
  if (!m_journald) {
    // 编码条目时需要借用子系统表解析名称。
    m_journald = std::make_unique<JournaldLogger>(m_subs);
  }
}

// 停用本地日志服务并释放客户端资源。
void Log::stop_journald_logger()
{
  // 等本批次结束后再销毁可能正在引用条目正文的编码器。
  std::scoped_lock lock(m_flush_mutex);
  m_journald.reset();
}

// 生产者在此交出日志内容，返回时无需等待后台写出。
void Log::submit_entry(Entry&& e)
{
  // 把容量判断和追加放在同一临界区，避免多个生产者同时占用余量。
  std::unique_lock lock(m_queue_mutex);
  // 标记提交线程供信号路径查询，条件等待会临时释放实际的锁。
  m_queue_mutex_holder.store(pthread_self(), std::memory_order_relaxed);

  if (unlikely(m_inject_segv))
    *(volatile int *)(0) = 0xdead;

  // wait for flush to catch up
  // 后台线程已启动且已有条数严格超过阈值时才等待，等于阈值仍可追加。
  while (is_started() &&
	 m_new.size() > m_max_new) {
    // 停止期间允许继续追加，避免生产者等待即将退出的消费者。
    if (m_stop) break; // force addition
    // 等待时释放队列锁，重新持锁后复查线程状态和队列长度。
    m_cond_loggers.wait(lock);
  }

  // 参数的静态类型是基类，具体条目在这里复制头部和正文，不接管生产者的流。
  m_new.emplace_back(std::move(e));
  // 追加完成才通知消费者，消费者取得队列锁后才能取走条目。
  m_cond_flusher.notify_all();
  // 清除提交路径的线程标记，随后由局部锁释放队列。
  m_queue_mutex_holder.store(0, std::memory_order_relaxed);
}

// 同步取走当前新队列并分发，交换后到达的记录留给下次刷新。
void Log::flush()
{
  // 先取刷新锁，防止显式刷新与后台线程同时使用批次缓冲。
  std::scoped_lock lock1(m_flush_mutex);
  // 在整个批次处理期间标记当前刷新线程。
  m_flush_mutex_holder.store(pthread_self(), std::memory_order_relaxed);

  {
    // 仅在交换队列时嵌套持有队列锁，输出期间生产者可继续追加。
    std::scoped_lock lock2(m_queue_mutex);
    m_queue_mutex_holder.store(pthread_self(), std::memory_order_relaxed);
    // 上一批必须已清空，否则交换会把旧记录送回生产队列。
    assert(m_flush.empty());
    // 交换向量的存储，生产者接手空向量并复用其容量。
    m_flush.swap(m_new);
    // 队列已有空间即可唤醒生产者，此时还未开始写出本批。
    m_cond_loggers.notify_all();
    // 结束队列操作的标记，外层刷新锁仍然持有。
    m_queue_mutex_holder.store(0, std::memory_order_relaxed);
  }

  // 走普通级别筛选并清空批次，慢速输出只占用刷新锁。
  _flush(m_flush, false);
  // 批次处理结束，清除刷新线程标记。
  m_flush_mutex_holder.store(0, std::memory_order_relaxed);
}

// 尝试写完整段文件数据，连续相同的错误只报告一次。
void Log::_log_safe_write(std::string_view sv)
{
  // 文件未打开时直接放弃这段文件输出。
  if (m_fd < 0)
    return;
  // 按字节处理短写并重试信号中断，全部写完返回零，其他错误返回负错误码。
  int r = safe_write(m_fd, sv.data(), sv.size());
  // 只有结果变化才更新报告状态。
  if (r != m_fd_last_error) {
    // 从错误恢复到成功时静默复位，下一次相同错误仍会报告。
    if (r < 0)
      std::cerr << "problem writing to " << m_log_file
           << ": " << cpp_strerror(r)
           << std::endl;
    // 记录最近结果，已写出的前缀不会因后续失败而回滚。
    m_fd_last_error = r;
  }
}

// 替换借用描述符时没有取得刷新锁，调用方需安排切换时机。
void Log::set_stderr_fd(int fd)
{
  m_fd_stderr = fd;
  // 重新判断新描述符是否应走管道写入路径。
  _configure_stderr();
}

// 将标准错误前缀与当前行一起输出，管道路径限制每次写入的长度。
void Log::_log_stderr(std::string_view strv)
{
  // 只有探测为管道时才直接写入配置的描述符。
  if (stderr_is_fifo) {
    auto& prefix = m_log_stderr_prefix;
    // 计算待发送的总字节数，换行已由上层附在正文末尾。
    size_t const len = prefix.size() + strv.size();
    // 常见短行使用内联空间，超长行可扩容后分块发送。
    boost::container::small_vector<char, PIPE_BUF> buf;
    // 额外的零字节只留在本地缓冲，不计入写入长度。
    buf.resize(len+1, '\0');
    // 先拼成连续字节，避免短行的前缀和正文被其他写者隔开。
    memcpy(buf.data(), prefix.c_str(), prefix.size());
    memcpy(buf.data()+prefix.size(), strv.data(), strv.size());

    char const* const start = buf.data();
    // 游标始终指向尚未确认写出的第一个字节。
    char const* current = start;
    // 每轮从剩余内容切出一块，直至整行发送完毕。
    while ((size_t)(current-start) < len) {
      // 单次最多请求管道原子写上限，超长行的不同块间仍可能插入其他写入。
      auto chunk = std::min<ssize_t>(PIPE_BUF, len-(ssize_t)(current-start));
      // 内层循环保留当前块的位置和长度，暂时不可写时重试同一块。
      while (1) {
        // 直接写管道，返回值决定本轮能推进多少字节。
        ssize_t rc = write(m_fd_stderr, current, chunk);
        // 成功写完整块后回到外层计算下一块长度。
        if (rc == chunk) {
          current += chunk;
          break;
        // 防御性处理短写，只跳过实际写出的部分。
        } else if (rc > 0) {
          /* According to IEEE Std 1003.1-2017, this cannot happen:
           *
           * Write requests to a pipe or FIFO shall be handled in the same way as a regular file with the following exceptions:
           * ...
           *   If the O_NONBLOCK flag is set ...
           *   ...
           *     A write request for {PIPE_BUF} or fewer bytes shall have the
           *     following effect: if there is sufficient space available in
           *     the pipe, write() shall transfer all the data and return the
           *     number of bytes requested. Otherwise, write() shall transfer
           *     no data and return -1 with errno set to [EAGAIN].
           *
           * In any case, handle misbehavior gracefully by incrementing current.
           */
          current += rc;
          break;
        // 仅在系统调用返回负一时检查错误码。
        } else if (rc == -1) {
          // 非阻塞管道暂时没有空间时等待可写，避免连续空转。
          if (errno == EAGAIN) {
            struct pollfd pfd[1];
            pfd[0].fd = m_fd_stderr;
            // 只关心该描述符何时可继续写入。
            pfd[0].events = POLLOUT;
            // 无限等待期间仍持有刷新锁，返回后重新尝试写入。
            poll(pfd, 1, -1);
            /* ignore errors / success, just retry the write */
          // 信号中断未推进游标，直接重试当前块。
          } else if (errno == EINTR) {
            continue;
          } else {
            /* some other kind of error, no point logging if stderr writes fail */
            // 其他错误放弃本行剩余字节，避免向同一失败通道递归报错。
            return;
          }
        }
      }
    }
  } else {
    // 非管道路径直接使用标准错误流，不向自定义描述符调用写操作。
    fmt::print(std::cerr, "{}{}", m_log_stderr_prefix, strv);
  }
}

// 写出文件缓冲中的有效范围并保留分配供后续批次复用。
void Log::_flush_logbuf()
{
  // 没有积累文件字节时无需发起写入。
  if (m_log_buf.size()) {
    // 同步借用缓冲，写入返回后才可改变其有效范围。
    _log_safe_write(std::string_view(m_log_buf.data(), m_log_buf.size()));
    // 即使写入失败也不保留未写尾部，后续批次不会自动重放。
    m_log_buf.resize(0);
  }
}

// 在刷新锁内按队列顺序分发，所有后端用完正文后才把条目移入历史环。
void Log::_flush(EntryVector& t, bool crash)
{
  // 整批共用一个单调时间点，作为线程名最近出现的时刻。
  auto now = mono_clock::now();
  long len = 0;
  // 空批次直接返回，也不会触发线程名过期扫描。
  if (t.empty()) {
    // 批次间不应遗留上次尚未处理的文件字节。
    assert(m_log_buf.empty());
    return;
  }
  // 回放时以批次条数初始化倒计数，用于生成相对序号。
  if (crash) {
    len = t.size();
  }
  // 每轮先借用条目数据，完成所有同步消费后再转移所有权。
  for (auto& e : t) {
    // 取生产时保存的级别、时间、子系统和线程，避免误用刷新线程现场。
    auto prio = e.m_prio;
    auto stamp = e.m_stamp;
    auto sub = e.m_subsys;
    auto thread = e.m_thread;
    // 此视图仅在本轮移动条目前有效。
    auto str = e.strv();

    // 普通刷新按当前子系统输出级别筛选，回放则绕过这层限制。
    bool should_log = crash || m_subs->get_log_level(sub) >= prio;
    // 文件输出还要求已成功打开描述符。
    bool do_fd = m_fd >= 0 && should_log;
    // 以下四个后端在普通刷新和回放时都比较各自的回放阈值。
    bool do_syslog = m_syslog_crash >= prio && should_log;
    // 标准错误独立筛选，文件关闭时也可输出。
    bool do_stderr = m_stderr_crash >= prio && should_log;
    // 远端级别通过后仍需检查发送对象是否存在。
    bool do_graylog2 = m_graylog_crash >= prio && should_log;
    // 本地日志服务同样先检查级别，再检查客户端。
    bool do_journald = m_journald_crash >= prio && should_log;

    // 仅文本后端需要拼接时间、线程和正文，结构化后端直接读取条目。
    if (do_fd || do_syslog || do_stderr) {
      // 记住此前积累的文件字节数，本行从其末尾开始。
      const std::size_t cur = m_log_buf.size();
      // 单独累计本行已用字节，供各段格式化时定位。
      std::size_t used = 0;
      // 正文以外预留八十字节给序号、时间、线程、级别和行尾。
      const std::size_t allocated = e.size() + 80;
      // 扩展可写范围后再取指针，以免扩容使旧地址失效。
      m_log_buf.resize(cur + allocated);

      char* const start = m_log_buf.data();
      // 本行起点紧接本批已积累的字节，单行输出时跳过前面待写的行。
      char* pos = start + cur;

      // 仅回放文本增加相对序号，每格式化一行先递减一次。
      if (crash) {
        used += (std::size_t)snprintf(pos + used, allocated - used, "%6ld> ", -(--len));
      }
      // 按采样时的精度输出时间，后续字段覆盖格式化留下的终止符。
      used += (std::size_t)append_time(stamp, pos + used, allocated - used);
      
      // In tests, replace thread ID with custom prefix (e.g., "osd.X" or "harness")
      // Load once: the hook may be cleared between a check and a call.
      const auto hook = prefix_hook.load();
      const char* prefix = hook ? hook() : nullptr;
      if (prefix) {
        used += (std::size_t)snprintf(pos + used, allocated - used, " %s %2d ", prefix, prio);
      } else {
        used += (std::size_t)snprintf(pos + used, allocated - used, " %lx %2d ", (unsigned long)thread, prio);
      }
      
      // 按原始长度复制正文，内嵌零字节不会截断这次复制。
      memcpy(pos + used, str.data(), str.size());
      used += str.size();
      // 为按字符串读取的系统日志临时补上终止符。
      pos[used] = '\0';
      // 此处检查已用长度和换行空间，前面的格式化依赖预留空间足够。
      ceph_assert((used + 1 /* '\n' */) < allocated);

      // 系统日志在追加换行前消费本行，遇到正文中的零字节会提前终止。
      if (do_syslog) {
        syslog(LOG_USER|LOG_INFO, "%s", pos);
      }

      /* now add newline */
      // 用换行替换临时终止符，后续两个后端按显式长度消费。
      pos[used++] = '\n';

      // 标准错误只接收本行，避免重复发送缓冲内的旧行。
      if (do_stderr) {
        _log_stderr(std::string_view(pos, used));
      }

      // 写文件时收回本行未用空间，保留此前积累的全部行。
      if (do_fd) {
        m_log_buf.resize(cur + used);
      } else {
        // 只有其他文本后端使用时，当前行消费完即可清空。
        m_log_buf.resize(0);
      }

      // 在完整行边界检查字节数，等于阈值时继续累积。
      if (m_log_buf.size() > MAX_LOG_BUF) {
        // 提前写出可限制长批次的缓冲占用，下一行从头开始累积。
        _flush_logbuf();
      }
    }

    // 远端对象可在批次之间停用，级别通过后还要确认引用有效。
    if (do_graylog2 && m_graylog) {
      // 由远端后端读取原始正文和元数据，目的地址有效时才编码发送。
      m_graylog->log_entry(e);
    }

    // 本地日志服务只有在客户端已创建时才可接收条目。
    if (do_journald && m_journald) {
      // 编码器借用正文完成本次发送，返回码不参与队列重试。
      m_journald->log_entry(e);
    }

    {
      // 即使本条未输出也按线程标识查找名称环，初次出现时分配固定容量。
      auto [it, _] = m_recent_thread_names.try_emplace(e.m_thread, now, DEFAULT_MAX_THREAD_NAMES);
      // 取出该线程的最近处理时间和名称历史。
      auto& [t, names] = it->second;
      // 只比较最新名称，连续同名记录不重复占用槽位。
      if (names.size() == 0 || names.front() != e.m_thread_name.data()) {
        // 新名称放在环首，满时淘汰最旧名称。
        names.push_front(e.m_thread_name.data());
      }
      // 同名记录也刷新活动时间，回放同样会延长保留时间。
      t = now;
    }

    // 所有条目都尝试进入历史环，满时覆盖最旧记录，容量为零时不保留。
    m_recent.push_back(std::move(e));
  }
  // 销毁批次内移交后的条目，向量容量留给下一次交换。
  t.clear();

  // 每个非空批次完成后检查所有已知线程，移除长期未出现的名称记录。
  for (auto it = m_recent_thread_names.begin(); it != m_recent_thread_names.end(); ) {
    auto t = it->second.first;
    // 以单调时间差衡量闲置时长，避免墙上时间跳变。
    auto since = now - t;
    // 严格超过二十四小时才淘汰，恰好一天仍保留。
    if (since > std::chrono::seconds(60*60*24)) {
      // 删除后直接使用返回的后继位置，避免跳过相邻过期项。
      it = m_recent_thread_names.erase(it);
    } else {
      // 未过期则保留名称环并继续检查下一线程。
      ++it;
    }
  }

  // 写出本批剩余的文件字节，此处没有请求文件持久化。
  _flush_logbuf();
}

void Log::_log_message(std::string_view s, bool crash)
{
  if (m_fd >= 0) {
    std::string b = fmt::format("{}\n", s);
    int r = safe_write(m_fd, b.data(), b.size());
    if (r < 0)
      std::cerr << "problem writing to " << m_log_file << ": " << cpp_strerror(r) << std::endl;
  }
  if ((crash ? m_syslog_crash : m_syslog_log) >= 0) {
    syslog(LOG_USER|LOG_INFO, "%.*s", static_cast<int>(s.size()), s.data());
  }

  if ((crash ? m_stderr_crash : m_stderr_log) >= 0) {
    std::cerr << s << std::endl;
  }
}

template<typename T>
static uint64_t tid_to_int(T tid)
{
  if constexpr (std::is_pointer_v<T>) {
    return reinterpret_cast<std::uintptr_t>(tid);
  } else {
    return tid;
  }
}

void Log::dump_recent()
{
  std::scoped_lock lock1(m_flush_mutex);
  m_flush_mutex_holder.store(pthread_self(), std::memory_order_relaxed);

  {
    std::scoped_lock lock2(m_queue_mutex);
    m_queue_mutex_holder.store(pthread_self(), std::memory_order_relaxed);
    assert(m_flush.empty());
    m_flush.swap(m_new);
    m_queue_mutex_holder.store(0, std::memory_order_relaxed);
  }

  _flush(m_flush, false);

  _log_message("--- begin dump of recent events ---", true);
  {
    EntryVector t;
    t.insert(t.end(), std::make_move_iterator(m_recent.begin()), std::make_move_iterator(m_recent.end()));
    m_recent.clear();
    _flush(t, true);
  }

  _log_message("--- logging levels ---", true);
  for (const auto& p : m_subs->m_subsys) {
    _log_message(fmt::format("  {:2d}/{:2d} {}",
			     p.log_level, p.gather_level, p.name), true);
  }
  _log_message(fmt::format("  {:2d}/{:2d} (syslog threshold)",
			   m_syslog_log, m_syslog_crash), true);
  _log_message(fmt::format("  {:2d}/{:2d} (stderr threshold)",
			   m_stderr_log, m_stderr_crash), true);

  _log_message("--- pthread ID / name mapping for recent threads ---", true);
  for (const auto& [tid, t_names] : m_recent_thread_names)
  {
    [[maybe_unused]] auto [t, names] = t_names;
    // we want the ID to be printed in the same format as we use for a log entry.
    // The reason is easier grepping.
    auto msg = fmt::format("  {:x} / {}",
      tid_to_int(tid),
      fmt::join(names, ", "));
    _log_message(msg, true);
  }

  _log_message(fmt::format("  max_recent {:9}", m_recent.capacity()), true);
  _log_message(fmt::format("  max_new    {:9}", m_max_new), true);
  _log_message(fmt::format("  log_file {}", m_log_file), true);

  _log_message("--- end dump of recent events ---", true);

  assert(m_log_buf.empty());

  m_flush_mutex_holder.store(0, std::memory_order_relaxed);
}

// 启动单个消费者，启动前积累的记录留在新队列中。
void Log::start()
{
  // 已有线程标识时禁止重复启动。
  ceph_assert(!is_started());
  {
    // 与提交方检查停止标志共用队列锁。
    std::scoped_lock lock(m_queue_mutex);
    // 重启时撤销上次停止请求，使新线程可以进入等待循环。
    m_stop = false;
  }
  // 释放队列锁后创建线程，由其入口自行打开日志文件。
  create("log");
}

// 先发布停止请求并唤醒两类等待者，再同步等待线程收尾。
void Log::stop()
{
  // 没有已启动线程时直接返回，不主动处理启动前的队列。
  if (is_started()) {
    {
      // 将停止标志更新与等待条件检查放在同一把队列锁下。
      std::scoped_lock lock(m_queue_mutex);
      // 后台线程看到此标志后跳出主循环，生产者也不再因容量等待。
      m_stop = true;
      // 唤醒可能正在等待新条目的唯一消费者。
      m_cond_flusher.notify_one();
      // 放行所有因队列过长而等待的提交者。
      m_cond_loggers.notify_all();
    }
    // 放开队列锁后再等待，否则后台线程无法取走最后一批。
    join();
  }
}

// 后台线程在持锁检查队列和解锁执行刷新之间切换。
void *Log::entry()
{
  // 按启动前保存的路径打开文件，失败不妨碍处理其他后端。
  reopen_log_file();
  {
    // 队列锁覆盖停止判断和空队列检查，等待时可临时释放。
    std::unique_lock lock(m_queue_mutex);
    // 记录进入队列检查路径的线程标识。
    m_queue_mutex_holder.store(pthread_self(), std::memory_order_relaxed);
    // 每次重新持锁都先检查停止请求，退出后另做一次刷新。
    while (!m_stop) {
      // 只要有待处理记录就立即刷新，避免错过此前的通知。
      if (!m_new.empty()) {
        // 在主动释放队列锁前清除本线程的标记。
        m_queue_mutex_holder.store(0, std::memory_order_relaxed);
        // 刷新要先取刷新锁再取队列锁，不能带着队列锁调用。
        lock.unlock();
        // 其他线程也可能先取走批次，因此这里允许空刷新。
        flush();
        // 重新取得队列锁才能观察输出期间到达的新条目。
        lock.lock();
        // 恢复队列路径标记后从循环顶部重新判断。
        m_queue_mutex_holder.store(pthread_self(), std::memory_order_relaxed);
        continue;
      }

      // 空队列时释放锁并等待提交或停止通知，唤醒后持锁复查条件。
      m_cond_flusher.wait(lock);
    }
    // 离开循环时清除标记，退出作用域后释放队列锁。
    m_queue_mutex_holder.store(0, std::memory_order_relaxed);
  }
  // 只处理这次交换前已入队的记录，之后并发提交的条目不在本次收尾范围内。
  flush();
  return NULL;
}

bool Log::is_inside_log_lock()
{
  return
    pthread_self() == m_queue_mutex_holder.load(std::memory_order_relaxed) ||
    pthread_self() == m_flush_mutex_holder.load(std::memory_order_relaxed);
}

void Log::inject_segv()
{
  m_inject_segv = true;
}

void Log::reset_segv()
{
  m_inject_segv = false;
}

} // ceph::logging::
} // ceph::
