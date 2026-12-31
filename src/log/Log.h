// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_LOG_LOG_H
#define __CEPH_LOG_LOG_H

#include <boost/circular_buffer.hpp>

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <string_view>

#include "common/Thread.h"
#include "common/ceph_time.h"
#include "common/likely.h"

#include "log/Entry.h"

#include <unistd.h>

struct uuid_d;

namespace ceph {
namespace logging {

class Graylog;
class JournaldLogger;
class SubsystemMap;

// 生产线程提交日志副本，后台线程或显式刷新调用者串行分发整批记录。
class Log : private Thread
{
public:
  // 向外暴露底层线程是否已有标识，停止后由等待线程退出的操作清除。
  using Thread::is_started;
  using prefix_hook_t = const char* (*)();

  // 子系统表由调用方持有，须覆盖日志器使用它的整个期间。
  Log(const SubsystemMap *s);
  // 析构前须先停止后台线程，析构只收回文件等剩余资源。
  ~Log() override;

  // 注册退出时的补充刷新，同一实例只登记一次。
  void set_flush_on_exit();

  // 选择后续条目的时间来源，所有日志实例共用该时钟。
  void set_coarse_timestamps(bool coarse);
  // 按条数设置入队前的等待阈值。
  void set_max_new(std::size_t n);
  // 按条数调整历史环容量，零容量不保留历史。
  void set_max_recent(std::size_t n);
  // 复制目标路径，打开文件需另行触发重开。
  void set_log_file(std::string_view fn);
  // 运行期间关闭旧文件，再按当前路径追加打开。
  void reopen_log_file();
  // 仅调整已打开文件的属主和属组。
  void chown_log_file(uid_t uid, gid_t gid);
  // 设置标准错误输出专用的逐条前缀。
  void set_log_stderr_prefix(std::string_view p);
  // 借用描述符探测管道类型，调用方负责其寿命和切换时机。
  void set_stderr_fd(int fd);

  // 同步处理本次交换取走的记录，不承诺文件持久化。
  void flush();

  void dump_recent();

  // 分别保存系统日志的普通和回放阈值，条目分发使用后者。
  void set_syslog_level(int log, int crash);
  // 设置标准错误的两项阈值，条目按第二项筛选。
  void set_stderr_level(int log, int crash);
  // 设置远端日志阈值，发送还要求后端实例存在。
  void set_graylog_level(int log, int crash);

  // 首次启用时为远端记录附加主机名和集群标识。
  void start_graylog(const std::string& host,
		     const uuid_d& fsid);
  // 撤销日志器持有的远端引用，外部共享引用仍可存活。
  void stop_graylog();

  // 配置系统日志服务的级别，条目分发比较第二项。
  void set_journald_level(int log, int crash);

  // 按需创建复用子系统表的本地日志客户端。
  void start_journald_logger();
  // 在刷新锁内销毁独占的客户端。
  void stop_journald_logger();

  // 配置方取得共享引用后可更新目的地址，读取成员本身未加锁。
  std::shared_ptr<Graylog> graylog() { return m_graylog; }

  // 在返回前取得正文副本，队列繁忙时调用线程可能等待。
  void submit_entry(Entry&& e);

  // 创建后台线程，由线程入口负责首次打开文件。
  void start();
  // 唤醒消费者和等待中的生产者，再等待后台线程退出。
  void stop();

  /// true if the log lock is held by our thread
  bool is_inside_log_lock();

  /// induce a segv on the next log event
  void inject_segv();
  void reset_segv();

  /**
   * Set a hook to get the log prefix (replaces thread ID in log output).
   *
   * @note Designed for unit test harnesses. May be set or cleared while the
   *       log thread is running.
   */
  static void set_prefix_hook(prefix_hook_t hook);

protected:
  // 两个向量轮换承接新记录和正在输出的批次。
  using EntryVector = std::vector<ConcreteEntry>;

  // 消费整批并清空向量，回放模式放宽子系统筛选。
  virtual void _flush(EntryVector& q, bool crash);

private:
  // 历史环满后新记录覆盖最早保留的条目。
  using EntryRing = boost::circular_buffer<ConcreteEntry>;
  // 以单调时钟计算线程名闲置时长，避开系统校时影响。
  using mono_clock = ceph::coarse_mono_clock;
  // 保存某个线程最近一次被批处理看到的时间点。
  using mono_time = ceph::coarse_mono_time;

  // 每个线程标识对应最近处理时间和按新到旧排列的名称环。
  using RecentThreadNames = std::map<pthread_t, std::pair<mono_time, boost::circular_buffer<std::string> > >;

  // 默认在已有记录超过一百条后才阻塞运行中的生产者。
  static const std::size_t DEFAULT_MAX_NEW = 100;
  // 历史容量按记录数计，长正文占用的字节数另计。
  static const std::size_t DEFAULT_MAX_RECENT = 10000;
  // 每个线程标识最多保留四个近期名称，连续同名只占一个槽位。
  static constexpr std::size_t DEFAULT_MAX_THREAD_NAMES = 4;

  // 退出回调拥有这个间接指针，日志器先析构时只清空其指向。
  Log **m_indirect_this;

  // 借用配置中的子系统表，刷新时读取最新输出阈值。
  const SubsystemMap *m_subs;

  // 保护新队列、停止标志及生产者对等待阈值的检查。
  std::mutex m_queue_mutex;
  // 串行化整批输出、历史更新和文件重开，需要两把锁时先取此锁。
  std::mutex m_flush_mutex;
  // 交换走新队列或请求停止时唤醒受阻生产者。
  std::condition_variable m_cond_loggers;
  // 新条目入队和停止请求都能唤醒后台消费者。
  std::condition_variable m_cond_flusher;

  // read lock-free by is_inside_log_lock() from the fatal signal handler;
  // relaxed, they are only compared against pthread_self()
  static_assert(std::atomic<pthread_t>::is_always_lock_free,
                "is_inside_log_lock() reads these from a signal handler");
  // 记录部分队列临界区的线程标识，条件等待期间可能与实际持锁者不同。
  std::atomic<pthread_t> m_queue_mutex_holder;
  // 标记刷新或重开所在的线程，零表示该路径已清除标记。
  std::atomic<pthread_t> m_flush_mutex_holder;

  // 在刷新锁内更新各线程的名称和最近活动时间。
  RecentThreadNames m_recent_thread_names; // protected by m_flush_mutex
  // 生产者在队列锁内追加，交换后可立即接收下一批。
  EntryVector m_new;    ///< new entries
  // 包括仅采集而未向任何后端输出的条目。
  EntryRing m_recent; ///< recent (less new) entries we've already written at low detail
  // 刷新锁持有期间独占该批次，清空后保留向量容量。
  EntryVector m_flush; ///< entries to be flushed (here to optimize heap allocations)

  // 存放下次重开使用的路径，空路径关闭文件输出。
  std::string m_log_file;
  // 日志器拥有的文件描述符，负值表示文件输出不可用。
  int m_fd = -1;
  // 重开时检查的用户编号，直接修改当前文件属主不会回填此字段。
  uid_t m_uid = 0;
  // 与用户编号同为零时重开跳过属主调整。
  gid_t m_gid = 0;

  // 管道写入使用该借用描述符，默认指向标准错误。
  int m_fd_stderr = STDERR_FILENO;

  // 保存上次文件写入结果，成功归零后同类错误可再次报告。
  int m_fd_last_error = 0;  ///< last error we say writing to fd (if any)

  // 两项分别记录常规和回放配置，普通条目也比较第二项。
  int m_syslog_log = -2, m_syslog_crash = -2;
  // 默认允许级别为 -1 的条目写到标准错误。
  int m_stderr_log = -1, m_stderr_crash = -1;
  // 默认阈值低于常规日志级别，启用远端还需配置目的地址。
  int m_graylog_log = -3, m_graylog_crash = -3;
  // 本地日志服务有独立阈值和客户端开关。
  int m_journald_log = -3, m_journald_crash = -3;

  // 只在写标准错误时附加，不计入文件正文。
  std::string m_log_stderr_prefix;
  // 描述符类型决定使用管道分块写还是标准错误流。
  bool stderr_is_fifo = false;

  // 配置方和刷新路径可共享远端发送对象。
  std::shared_ptr<Graylog> m_graylog;
  // 日志器独占本地日志服务客户端。
  std::unique_ptr<JournaldLogger> m_journald;

  // 文本后端共用的字节缓冲，文件路径可跨多条累积。
  std::vector<char> m_log_buf;

  // 队列锁内发布停止请求，后台线程据此退出等待循环。
  bool m_stop = false;

  // 以入队前已有条数判断是否等待，等于此值仍可追加。
  std::size_t m_max_new = DEFAULT_MAX_NEW;

  bool m_inject_segv = false;

  // 负责打开文件、等待新批次和退出前的最后一次刷新。
  void *entry() override;

  // 按视图长度写文件，只在错误变化时报告。
  void _log_safe_write(std::string_view sv);
  // 尝试写出积累的文件字节，无论成败都清空有效范围。
  void _flush_logbuf();
  void _log_message(std::string_view s, bool crash);
  // 探测标准错误描述符是否需要按管道方式写入。
  void _configure_stderr();
  // 为整条文本添加专用前缀，管道路径按原子写上限拆分。
  void _log_stderr(std::string_view strv);



};

}
}

#endif
