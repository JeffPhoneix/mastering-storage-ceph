// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMMON_JOURNALD_H
#define CEPH_COMMON_JOURNALD_H

#include "acconfig.h"
#include <memory>
#include <sys/types.h>
#include <sys/socket.h>

// 监视器传入集群日志记录，正文只需在同步编码和发送期间有效。
struct LogEntry;

namespace ceph::logging {

// 本地日志条目与监视器转发的集群日志条目使用不同的编码入口。
class Entry;
class SubsystemMap;

// 启用系统日志支持时，集群日志器独占编码器，客户端借用其向量并持有发送套接字。
#ifdef WITH_SYSTEMD

namespace detail {

class EntryEncoder;
class LogEntryEncoder;

class JournaldClient {
 public:
  JournaldClient();
  ~JournaldClient();
  int send();
  struct msghdr m_msghdr;
 private:
  int fd;

  enum class MemFileMode;
  MemFileMode mem_file_mode;

  void detect_mem_file_mode();
  int open_mem_file();
};
}

/**
 * Logger to send local logs to journald
 * 
 * local logs means @code dout(0) << ... @endcode and similars
 * 
 * @see JournaldClusterLogger
 */
class JournaldLogger {
 public:
  JournaldLogger(const SubsystemMap *s);
  ~JournaldLogger();

  /**
   * @returns 0 if log entry is successfully sent, -1 otherwise.
   */
  int log_entry(const Entry &e);

 private:
  detail::JournaldClient client;

  std::unique_ptr<detail::EntryEncoder> m_entry_encoder;

  const SubsystemMap * m_subs;
};

/**
 * Logger to send cluster log received by MON to journald
 * 
 * @see JournaldLogger
 */
class JournaldClusterLogger {
 public:
  JournaldClusterLogger();
  ~JournaldClusterLogger();

  /**
   * @returns 0 if log entry is successfully sent, -1 otherwise.
   */
  int log_log_entry(const LogEntry &le);

 private:
  detail::JournaldClient client;

  std::unique_ptr<detail::LogEntryEncoder> m_log_entry_encoder;
};

#else  // WITH_SYSTEMD

class JournaldLogger {
public:
  JournaldLogger(const SubsystemMap *) {}
  int log_entry(const Entry &) {
    return 0;
  }
};

class JournaldClusterLogger {
public:
  int log_log_entry(const LogEntry &le) {
    return 0;
  }
};

#endif // WITH_SYSTEMD

// 未启用系统日志支持时两个空实现都返回零，单凭返回值无法确认消息已送出。
} // ceph::logging

#endif
