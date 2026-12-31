// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/admin_socket.h"

#include <poll.h>
#include <signal.h>
#include <sys/un.h>

#ifndef WIN32
#include <time.h>
#else
typedef void* timer_t;
#endif

#include <iomanip>
#include <optional>
#include <sstream>

#include <stdlib.h>

#include "common/admin_socket_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/JSONFormatterFile.h"
#include "common/safe_io.h"
#include "common/Thread.h"
#include "common/version.h"
#include "common/ceph_mutex.h"

#ifndef WITH_CRIMSON
#include "common/Cond.h"
#endif

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"

#include "include/buffer.h"
// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"
#include "include/compat.h"
#include "include/sock_compat.h"
#include "fmt/format.h"

#ifdef _WIN32
#include "include/util.h" // for get_windows_version()
#endif

#define dout_subsys ceph_subsys_asok
#undef dout_prefix
#define dout_prefix *_dout << "asok(" << (void*)m_cct << ") "

using namespace std::literals;

using std::ostringstream;
using std::string;
using std::stringstream;

using namespace TOPNSPC::common;

using ceph::bufferlist;
using ceph::cref_t;
using ceph::Formatter;


/*
 * UNIX domain sockets created by an application persist even after that
 * application closes, unless they're explicitly unlinked. This is because the
 * directory containing the socket keeps a reference to the socket.
 *
 * This code makes things a little nicer by unlinking those dead sockets when
 * the application exits normally.
 */

// 复用原参数重试被信号打断的系统调用，其余错误交给调用点决定是否忽略。
template<typename F, typename... Args>
inline int retry_sys_call(F f, Args... args) {
  int r;
  do {
    r = f(args...);
  } while (r < 0 && errno == EINTR);
  return r;
};


// 所有实例共用这把锁，防止退出遍历与单个实例增删路径交错。
static std::mutex cleanup_lock;
// 保存路径副本，关闭描述符后仍可据此删除目录项。
static std::vector<std::string> cleanup_files;
// 首次登记后置位，后续实例共用一个进程退出回调。
static bool cleanup_atexit = false;

// 正常关闭只清理本实例此前登记的路径。
static void remove_cleanup_file(std::string_view file) {
  // 查找、删除目录项和移除登记在同一临界区内完成。
  std::unique_lock l(cleanup_lock);

  // 未登记的路径直接跳过，避免对任意传入路径执行删除。
  if (auto i = std::find(cleanup_files.cbegin(), cleanup_files.cend(), file);
      i != cleanup_files.cend()) {
    // 使用登记的字符串取得带结束符的路径。
    retry_sys_call(::unlink, i->c_str());
    // 即使删除失败也移除记录，退出回调不会再凭这一项重试。
    cleanup_files.erase(i);
  }
}

// 进程退出时集中清理尚未由各实例撤销的路径。
void remove_all_cleanup_files() {
  // 遍历期间阻止其他线程修改存放路径的向量。
  std::unique_lock l(cleanup_lock);
  // 逐项尝试删除，单个失败不阻断余下路径的清理。
  for (const auto& s : cleanup_files) {
    retry_sys_call(::unlink, s.c_str());
  }
  // 释放所有登记字符串，不保留失败项。
  cleanup_files.clear();
}

// 把已开始监听的路径纳入进程退出清理范围。
static void add_cleanup_file(std::string file) {
  // 路径追加和首次登记判断共用一把锁，避免并发重复注册。
  std::unique_lock l(cleanup_lock);
  // 移入路径副本，使其不依赖管理套接字对象的寿命。
  cleanup_files.push_back(std::move(file));
  // 仅首个实例尝试安装退出回调，后续不检查注册结果。
  if (!cleanup_atexit) {
    atexit(remove_all_cleanup_files);
    cleanup_atexit = true;
  }
}

// 默认适配器在当前线程同步执行命令并立即交付结果。
void AdminSocketHook::call_async(
    std::string_view command,
    const cmdmap_t& cmdmap,
    ceph::Formatter *f,
    const ceph::buffer::list& inbl,
    asok_finisher on_finish) {
  // by default, call the synchronous handler and then finish
  // 原始输出和错误流只在本次调用期间存在。
  ceph::buffer::list out;
  std::ostringstream errss;
  // 把输入缓冲和格式化器借给具体处理器，保留其返回码。
  int r = call(command, cmdmap, inbl, f, errss, out);
  // 错误文本来自临时字符串，回调若要延用须复制，输出缓冲则可移走。
  on_finish(r, errss.str(), out);
}

// 构造只记录借用的上下文，创建监听端交给初始化阶段。
AdminSocket::AdminSocket(CephContext *cct)
  : m_cct(cct)
{}

// 成员销毁前先请求管理线程退出并撤销登记。
AdminSocket::~AdminSocket()
{
  shutdown();
}

/*
 * This thread listens on the UNIX domain socket for incoming connections.
 * It only handles one connection at a time at the moment. All I/O is nonblocking,
 * so that we can implement sensible timeouts. [TODO: make all I/O nonblocking]
 *
 * This thread also listens to m_wakeup_rd_fd. If there is any data sent to this
 * pipe, the thread wakes up.  If m_shutdown is set, the thread terminates
 * itself gracefully, allowing the AdminSocketConfigObs class to join() it.
 */

// 创建独立于监听连接的唤醒通道，供消息入队和关闭共用。
std::string AdminSocket::create_wakeup_pipe(int *pipe_rd, int *pipe_wr)
{
  // 普通平台创建非阻塞管道，Windows 使用成对套接字。
  int pipefd[2];
  #ifdef _WIN32
  if (win_socketpair(pipefd) < 0) {
  #else
  if (pipe_cloexec(pipefd, O_NONBLOCK) < 0) {
  #endif
    // 创建失败时保留平台错误，两个输出参数都不改动。
    int e = ceph_sock_errno();
    ostringstream oss;
    oss << "AdminSocket::create_wakeup_pipe error: " << cpp_strerror(e);
    return oss.str();
  }
  
  // 读端交给轮询线程，写端留给投递者和关闭方。
  *pipe_rd = pipefd[0];
  *pipe_wr = pipefd[1];
  return "";
}

// 关闭方已设置退出标志，这里负责唤醒并等待监听线程。
std::string AdminSocket::destroy_wakeup_pipe()
{
  // Send a byte to the wakeup pipe that the thread is listening to
  char buf[1] = { 0x0 };
  // 轮询没有超时，需要主动写入才能唤醒空闲线程。
  int ret = safe_send(m_wakeup_wr_fd, buf, sizeof(buf));

  // Close write end
  // 无论写入结果如何都关闭写端，负值防止再次进入关闭流程。
  retry_sys_call(::compat_closesocket, m_wakeup_wr_fd);
  m_wakeup_wr_fd = -1;

  // 写入失败会在等待线程和关闭读端之前返回，调用方仅记录错误。
  if (ret != 0) {
    ostringstream oss;
    oss << "AdminSocket::destroy_shutdown_pipe error: failed to write"
      "to thread shutdown pipe: error " << ret;
    return oss.str();
  }

  // 等待线程停止访问读端和监听端，正在处理的本地请求可能延迟退出。
  th.join();

  // Close read end. Doing this before join() blocks the listenter and prevents
  // joining.
  // 线程退出后再释放读端，避免轮询仍引用已关闭的描述符。
  retry_sys_call(::compat_closesocket, m_wakeup_rd_fd);
  m_wakeup_rd_fd = -1;

  return "";
}

// 建立本地监听端，地址冲突时先用协议探活决定是否重绑。
std::string AdminSocket::bind_and_listen(const std::string &sock_path, int *fd)
{
  ldout(m_cct, 5) << "bind_and_listen " << sock_path << dendl;

  struct sockaddr_un address;
  // 路径字段还须容纳末尾的零字节，超长时拒绝截断绑定。
  if (sock_path.size() > sizeof(address.sun_path) - 1) {
    ostringstream oss;
    oss << "AdminSocket::bind_and_listen: "
	<< "The UNIX domain socket path " << sock_path << " is too long! The "
	<< "maximum length on this system is "
	<< (sizeof(address.sun_path) - 1);
    return oss.str();
  }
  // 创建面向连接的本地字节流，成功前由本函数负责回收。
  int sock_fd = socket_cloexec(PF_UNIX, SOCK_STREAM, 0);
  // 套接字创建失败时没有路径需要撤销。
  if (sock_fd < 0) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "AdminSocket::bind_and_listen: "
	<< "failed to create socket: " << cpp_strerror(err);
    return oss.str();
  }
  // FIPS zeroization audit 20191115: this memset is fine.
  // 清零地址结构后填入地址族和已检查长度的路径。
  memset(&address, 0, sizeof(struct sockaddr_un));
  address.sun_family = AF_UNIX;
  snprintf(address.sun_path, sizeof(address.sun_path),
	   "%s", sock_path.c_str());
  // 首次绑定失败后只对地址占用尝试恢复。
  if (::bind(sock_fd, (struct sockaddr*)&address,
	   sizeof(struct sockaddr_un)) != 0) {
    int err = ceph_sock_errno();
    // 旧进程退出后可能留下同名目录项，仅靠绑定错误无法判断存活。
    if (err == EADDRINUSE) {
      AdminSocketClient client(sock_path);
      bool ok;
      // 此处只使用探活布尔值，通信失败也会进入清理分支。
      client.ping(&ok);
      // 收到单字节应答时保留现有路径并报告已存在。
      if (ok) {
	ldout(m_cct, 20) << "socket " << sock_path << " is in use" << dendl;
	err = EEXIST;
      } else {
	ldout(m_cct, 20) << "unlink stale file " << sock_path << dendl;
	// 探活未通过就尝试删除旧路径，删除结果不单独返回。
	retry_sys_call(::unlink, sock_path.c_str());
	// 在同一个套接字上仅再绑定一次，以这次结果决定是否继续。
	if (::bind(sock_fd, (struct sockaddr*)&address,
		 sizeof(struct sockaddr_un)) == 0) {
	  err = 0;
	} else {
	  // 覆盖首次占用错误，让调用者看到重绑失败的原因。
	  err = ceph_sock_errno();
	}
      }
    }
    // 仍未绑定时关闭本地描述符，不再删除可能属于别人的路径。
    if (err != 0) {
      ostringstream oss;
      oss << "AdminSocket::bind_and_listen: "
	  << "failed to bind the UNIX domain socket to '" << sock_path
	  << "': " << cpp_strerror(err);
      close(sock_fd);
      return oss.str();
    }
  }
  // 请求长度为五的待连接队列，管理线程仍逐条处理连接。
  if (listen(sock_fd, 5) != 0) {
    int err = ceph_sock_errno();
    ostringstream oss;
    oss << "AdminSocket::bind_and_listen: "
	  << "failed to listen to socket: " << cpp_strerror(err);
    // 已绑定却未能监听，须同时回收描述符和目录项。
    close(sock_fd);
    retry_sys_call(::unlink, sock_path.c_str());
    return oss.str();
  }
  // 只有监听成功后才把描述符交给初始化流程。
  *fd = sock_fd;
  return "";
}

// 单个管理线程串行接收本地连接并分批取出远端命令。
void AdminSocket::entry() noexcept
{
  ldout(m_cct, 5) << "entry start" << dendl;
  // 每轮重新准备两个轮询项，避免沿用上一轮的就绪位。
  while (true) {
    struct pollfd fds[2];
    // FIPS zeroization audit 20191115: this memset is fine.
    memset(fds, 0, sizeof(fds));
    // 第一项监听新连接，已接受的连接在处理函数内单独读写。
    fds[0].fd = m_sock_fd;
    fds[0].events = POLLIN | POLLRDBAND;
    // 第二项汇合队列通知和退出通知。
    fds[1].fd = m_wakeup_rd_fd;
    fds[1].events = POLLIN | POLLRDBAND;

    ldout(m_cct,20) << __func__ << " waiting" << dendl;
    // 无限期等待任一描述符就绪，没有定时扫描队列的逻辑。
    int ret = poll(fds, 2, -1);
    if (ret < 0) {
      int err = ceph_sock_errno();
      // 信号中断后重建轮询项，其他轮询错误直接结束线程。
      if (err == EINTR) {
	continue;
      }
      lderr(m_cct) << "AdminSocket: poll(2) error: '"
		   << cpp_strerror(err) << dendl;
      return;
    }
    ldout(m_cct,20) << __func__ << " awake" << dendl;

    // 两端同时可读时先处理一条本地请求，阻塞等待也会推迟队列处理。
    if (fds[0].revents & POLLIN) {
      // Send out some data
      do_accept();
    }
    // 唤醒字节没有命令编号，实际工作量以队列为准。
    if (fds[1].revents & POLLIN) {
      // read off one byte
      char buf;
      // 一轮只消耗一个字节，队列可能在上次唤醒时已经取空。
      auto s = safe_recv(m_wakeup_rd_fd, &buf, 1);
      if (s == -1) {
        int e = ceph_sock_errno();
        ldout(m_cct, 5) << "AdminSocket: (ignoring) read(2) error: '"
		        << cpp_strerror(e) << dendl;
      }
      // 即使读取通知出错也检查两条消息队列。
      do_tell_queue();
    }
    // 本轮分发后才检查独立的停止标志，消息内容由队列锁同步。
    if (m_shutdown.load(std::memory_order_relaxed)) {
      // Parent wants us to shut down
      return;
    }
  }
  ldout(m_cct, 5) << "entry exit" << dendl;
}

// 根据已绑定路径调整文件属主，失败只记录错误。
void AdminSocket::chown(uid_t uid, gid_t gid)
{
  // 尚未取得监听描述符时不操作路径。
  if (m_sock_fd >= 0) {
    int r = ::chown(m_path.c_str(), uid, gid);
    if (r < 0) {
      r = -errno;
      lderr(m_cct) << "AdminSocket: failed to chown socket: "
		   << cpp_strerror(r) << dendl;
    }
  }
}

// 将配置的访问模式应用到套接字文件。
void AdminSocket::chmod(mode_t mode)
{
  // 没有监听端时跳过，修改失败也不关闭现有服务。
  if (m_sock_fd >= 0) {
    int r = ::chmod(m_path.c_str(), mode);
    if (r < 0) {
      r = -errno;
      lderr(m_cct) << "AdminSocket: failed to chmod socket: "
                   << cpp_strerror(r) << dendl;
    }
  }
}

// 接受一个连接，读取单条命令并在回送结果后关闭。
void AdminSocket::do_accept()
{
  struct sockaddr_un address;
  socklen_t address_length = sizeof(address);
  ldout(m_cct, 30) << "AdminSocket: calling accept" << dendl;
  // 单次连接使用独立描述符，监听端留给下一轮轮询。
  int connection_fd = accept_cloexec(m_sock_fd, (struct sockaddr*) &address,
			     &address_length);
  // 接受失败只结束本轮，外层线程仍可继续监听。
  if (connection_fd < 0) {
    int err = ceph_sock_errno();
    lderr(m_cct) << "AdminSocket: do_accept error: '"
			   << cpp_strerror(err) << dendl;
    return;
  }
  ldout(m_cct, 30) << "AdminSocket: finished accept" << dendl;

  // 固定缓冲共容纳一千零二十四字节，文本结束符也占一字节。
  char cmd[1024];
  unsigned pos = 0;
  string c;
  // 逐字节读取，直到识别完整的旧请求或文本结束符。
  while (1) {
    int ret = safe_recv(connection_fd, &cmd[pos], 1);
    // 对端提前关闭或读取失败都丢弃半条请求并关闭连接。
    if (ret <= 0) {
      if (ret < 0) {
        lderr(m_cct) << "AdminSocket: error reading request code: "
		     << cpp_strerror(ret) << dendl;
      }
      retry_sys_call(::compat_closesocket, connection_fd);
      return;
    }
    // 首字节为零时等待旧协议的四个字节收齐。
    if (cmd[0] == '\0') {
      // old protocol: __be32
      // 下标三对应最后一个字节，实际只用这个字节选择命令。
      if (pos == 3 && cmd[0] == '\0') {
	switch (cmd[3]) {
	case 0:
	  c = "0";
	  break;
	case 1:
	  c = "perfcounters_dump";
	  break;
	case 2:
	  c = "perfcounters_schema";
	  break;
	// 未识别的旧编号转成占位前缀，交给统一的匹配流程。
	default:
	  c = "foo";
	  break;
	}
	//wrap command with new protocol
	// 包成带前缀的对象，使新旧请求复用同一解析入口。
	c = "{\"prefix\": \"" + c + "\"}";
	break;
      }
    } else {
      // new protocol: null or \n terminated string
      // 新协议允许换行或零字节结束，统一改成字符串结束符再复制。
      if (cmd[pos] == '\n' || cmd[pos] == '\0') {
	cmd[pos] = '\0';
	c = cmd;
	break;
      }
    }
    // 下一写入位置越界前中止，不把截断命令交给处理器。
    if (++pos >= sizeof(cmd)) {
      lderr(m_cct) << "AdminSocket: error reading request too long" << dendl;
      retry_sys_call(::compat_closesocket, connection_fd);
      return;
    }
  }

  // 本地协议只提供命令文本，没有远端消息附带的输入数据。
  std::vector<std::string> cmdvec = { c };
  bufferlist empty, out;
  ostringstream err;
  // 阻塞等待完成回调交出正文和错误信息后才能计算帧长。
  int rval = execute_command(cmdvec, empty /* inbl */, err, &out);

  // Unfortunately, the asok wire protocol does not let us pass an error code,
  // and many asok command implementations return helpful error strings.  So,
  // let's prepend an error string to the output if there is an error code.
  // 负状态转为正文前缀，后面仍保留处理器已经产生的输出。
  if (rval < 0) {
    ostringstream ss;
    ss << "ERROR: " << cpp_strerror(rval) << "\n";
    ss << err.str() << "\n";
    bufferlist o;
    // 先写错误说明，再把原输出的缓冲段接到末尾。
    o.append(ss.str());
    o.claim_append(out);
    // 原输出已被移空，将组合后的段链交还给发送缓冲。
    out.claim_append(o);
  }
  // 帧头是网络字节序的四字节正文长度，不含帧头自身。
  uint32_t len = htonl(out.length());
  // 先发完整长度，客户端据此为正文分配空间。
  int ret = safe_send(connection_fd, &len, sizeof(len));
  // 长度发送失败时跳过正文，避免对端在缺少边界时继续解帧。
  if (ret < 0) {
    lderr(m_cct) << "AdminSocket: error writing response length "
		 << cpp_strerror(ret) << dendl;
  } else {
    // 直接从缓冲链发送正文，失败后不在此连接上重发。
    int r = out.send_fd(connection_fd);
    if (r < 0) {
      lderr(m_cct) << "AdminSocket: error writing response payload "
		   << cpp_strerror(ret) << dendl;
    }
  }
  // 无论发送是否完整都关闭本次连接。
  retry_sys_call(::compat_closesocket, connection_fd);
}

// 把两条共享队列换成本地批次，再交给同一命令分发器。
void AdminSocket::do_tell_queue()
{
  ldout(m_cct,10) << __func__ << dendl;
  std::list<cref_t<MCommand>> q;
  std::list<cref_t<MMonCommand>> lq;
  {
    // 与投递方共用队列锁，两次交换期间不能插入新消息。
    std::lock_guard l(tell_lock);
    // 交换链表保留消息引用，新到请求留在共享队列等待下一轮。
    q.swap(tell_queue);
    lq.swap(tell_legacy_queue);
  }
  // 先按普通队列顺序发起调用，延后完成的应答可能乱序。
  for (auto& m : q) {
    bufferlist outbl;
    // 将命令文本和消息数据分别作为参数表来源和输入缓冲。
    execute_command(
      m->cmd,
      m->get_data(),
      // 按值捕获消息引用，使回调在本地批次销毁后仍能找到原连接。
      [m](int r, std::string_view err, bufferlist& outbl) {
	// 普通应答单独携带状态和错误文本，事务号用于关联原请求。
	auto reply = new MCommandReply(r, err);
	reply->set_tid(m->get_tid());
	// 应答共享输出缓冲段，普通构建随后把消息交给原连接发送。
	reply->set_data(outbl);
#ifdef WITH_CRIMSON
        // TODO: crimson: handle asok commmand from alien thread
#else
	m->get_connection()->send_message(reply);
#endif
      });
  }
  // 普通批次发起完毕后再分发兼容请求，不等待前一批回调。
  for (auto& m : lq) {
    bufferlist outbl;
    // 兼容请求同样传入原始数据，保留消息引用到应答构造完毕。
    execute_command(
      m->cmd,
      m->get_data(),
      [m](int r, std::string_view err, bufferlist& outbl) {
	// 旧协议的确认消息还需回填原命令向量。
	auto reply = new MMonCommandAck(m->cmd, r, err, 0);
	// 沿用原事务号并共享输出缓冲，普通构建通过请求连接交给消息层。
	reply->set_tid(m->get_tid());
	reply->set_data(outbl);
#ifdef WITH_CRIMSON
        // TODO: crimson: handle asok commmand from alien thread
#else
	m->get_connection()->send_message(reply);
#endif
      });
  }
}

// 普通构建将回调接口转成阻塞调用，Crimson 分支直接报告未实现。
int AdminSocket::execute_command(
  const std::vector<std::string>& cmd,
  const bufferlist& inbl,
  std::ostream& errss,
  bufferlist *outbl)
{
#ifdef WITH_CRIMSON
   // TODO: crimson: blocking execute_command() in alien thread
  return -ENOSYS;
#else
  // 本次调用独享完成标志和返回码，回调既可当场执行也可跨线程执行。
  bool done = false;
  int rval = 0;
  ceph::mutex mylock = ceph::make_mutex("admin_socket::excute_command::mylock");
  ceph::condition_variable mycond;
  // 完成对象借用栈上状态，等待结束前这些引用始终有效。
  C_SafeCond fin(mylock, mycond, &done, &rval);
  // 提交时不持等待锁，允许同步处理器当场调用完成函数。
  execute_command(
    cmd,
    inbl,
    [&errss, outbl, &fin](int r, std::string_view err, bufferlist& out) {
      // 先复制短期错误文本并移走输出缓冲，再发布完成状态。
      errss << err;
      *outbl = std::move(out);
      // 直接调用栈对象的结束方法，在锁内写回状态、置位并通知等待者。
      fin.finish(r);
    });
  {
    // 与完成方共用局部锁，不占用注册表或消息队列的锁。
    std::unique_lock l{mylock};
    // 等待时释放锁，重新持锁后检查谓词，兼容提前完成和虚假唤醒。
    mycond.wait(l, [&done] { return done;});
  }
  // 观察到完成标志后才返回，此时输出也已移交。
  return rval;
#endif
}

// 解析请求并选择处理器，所有正常返回路径都通过完成函数交付结果。
void AdminSocket::execute_command(
  const std::vector<std::string>& cmdvec,
  const bufferlist& inbl,
  asok_finisher on_finish)
{
  // 参数表和前缀属于本次调用，延后处理的实现须保存需要的内容。
  cmdmap_t cmdmap;
  string format;
  stringstream errss;
  bufferlist empty;
  ldout(m_cct,10) << __func__ << " cmdvec='" << cmdvec << "'" << dendl;
  // 命令向量无法解析时立即以空正文结束，不再查找处理器。
  if (!cmdmap_from_json(cmdvec, &cmdmap, errss)) {
    ldout(m_cct, 0) << "AdminSocket: " << errss.str() << dendl;
    return on_finish(-EINVAL, "invalid json", empty);
  }
  string prefix;
  try {
    // 缺键时取值函数返回假并保留空串，字段类型不符才抛异常。
    cmd_getval(cmdmap, "format", format);
    cmd_getval(cmdmap, "prefix", prefix);
  } catch (const bad_cmd_get& e) {
    // 捕获类型错误后立即回调，避免用部分解析的命令继续执行。
    return on_finish(-EINVAL, "invalid json, missing format and/or prefix",
		     empty);
  }

  ldout(m_cct, 20) << __func__ << ": format is " << format << " prefix is " << prefix << dendl;

  string output;
  try {
    // 文件输出为可选项，缺省时走内存格式化路径。
    cmd_getval(cmdmap, "output-file", output);
    if (!output.empty()) {
      ldout(m_cct, 20) << __func__ << ": output file is " << output << dendl;
    }
  } catch (const bad_cmd_get& e) {
    // 文件参数类型错误也按未指定文件处理。
    output = "";
  }

  // 特殊取值要求先按配置模板创建唯一文件。
  if (output == ":tmp:") {
    auto path = m_cct->_conf.get_val<std::string>("tmp_file_template");
    // 创建成功后模板已被改写为实际路径。
    if (int fd = mkstemp(path.data()); fd >= 0) {
      // 只保留路径，后面由文件格式化器重新打开。
      close(fd);
      output = path;
      ldout(m_cct, 20) << __func__ << ": output file created in tmp_dir is " << output << dendl;
    } else {
      // 创建失败直接交付负错误码，不退回内存输出。
      return on_finish(-errno, "temporary output file could not be opened", empty);
    }
  }

  Formatter* f;
  // 非空路径选择文件输出，此时临时文件可能已经创建。
  if (!output.empty()) {
    // 文件模式只接受两种显式指定的 JSON 格式。
    if (!(format == "json" || format == "json-pretty")) {
      return on_finish(-EINVAL, "unsupported format for --output-file", empty);
    }
    ldout(m_cct, 10) << __func__ << ": opening file for json output: " << output << dendl;
    bool pretty = (format == "json-pretty");
    // 文件流以截断模式打开，此时尚未验证命令是否存在。
    auto* jff = new JSONFormatterFile(output, pretty);
    auto&& of = jff->get_ofstream();
    // 打开失败先销毁格式化器，再向调用方报告输入输出错误。
    if (!of.is_open()) {
      delete jff;
      return on_finish(-EIO, "output file could not be opened", empty);
    }
    f = jff;
  } else {
    // 内存模式对空格式和未知格式均提供美化的 JSON 作为后备。
    f = Formatter::create(format, "json-pretty", "json-pretty");
  }

  // 按前缀找候选，再按完整参数描述筛选。
  auto [retval, hook] = find_matched_hook(prefix, cmdmap);
  switch (retval) {
  // 无此键和参数不符都向外返回负的参数错误，文本区分原因。
  case ENOENT:
    lderr(m_cct) << "AdminSocket: request '" << cmdvec
		 << "' not defined" << dendl;
    // 尚未移交给回调，匹配失败由当前分支释放格式化器。
    delete f;
    return on_finish(-EINVAL, "unknown command prefix "s + prefix, empty);
  case EINVAL:
    // 所有候选校验失败时同样回收已经创建的输出对象。
    delete f;
    return on_finish(-EINVAL, "invalid command json", empty);
  default:
    assert(retval == 0);
  }

  // 查表锁已释放，OSD 等实现可把完成函数继续交给下层处理器。
  hook->call_async(
    prefix, cmdmap, f, inbl,
    // 按值保留路径和完成函数，格式化器由这个回调负责释放。
    [f, output, on_finish, m_cct=m_cct](int r, std::string_view err, bufferlist& out) {
      // handle either existing output in bufferlist *or* via formatter
      ldout(m_cct, 10) << __func__ << ": command completed with result " << r << dendl;
      // 文件模式即使命令失败也生成含状态和文件位置的应答。
      if (auto* jff = dynamic_cast<JSONFormatterFile*>(f); jff != nullptr) {
        ldout(m_cct, 25) << __func__ << ": flushing file" << dendl;
        // 把待写内容刷入文件流，后续长度取自流位置。
        jff->flush();
        // 另建内存格式化器编码回执，文件正文留在目标路径。
        auto* outf = new JSONFormatter(true);
        outf->open_object_section("result");
        outf->dump_string("path", output);
        outf->dump_int("result", r);
        // 处理器直接写出的字节作为回执字段保留。
        outf->dump_string("output", out.to_str());
        outf->dump_int("len", jff->get_len());
        outf->close_section();
        CachedStackStringStream css;
        // 先将回执导入局部流，再销毁临时格式化器。
        outf->flush(*css);
        delete outf;
        // 用回执替换原输出，避免重复附带同一份数据。
        out.clear();
        out.append(css->strv());
      } else if (r >= 0 && out.length() == 0) {
        ldout(m_cct, 25) << __func__ << ": out is empty, dumping formatter" << dendl;
        // 仅当命令成功且没有直接输出时才从内存格式化器取正文。
        f->flush(out);
      }
      // 在上层取得结果前释放格式化器，文件流也在此关闭。
      delete f;
      // 把最终缓冲交给本地等待者或远端应答构造函数。
      on_finish(r, err, out);
    });

  // 这里等待的是调用返回，异步处理器的完成回调此时可能尚未执行。
  std::unique_lock l(lock);
  // 在注册表锁内清除占用标志，再唤醒所有等待注销的线程。
  in_hook = false;
  in_hook_cond.notify_all();
}

// 区分前缀不存在和同一前缀下没有合法参数组合两种失败。
std::pair<int, AdminSocketHook*>
AdminSocket::find_matched_hook(std::string& prefix,
			       const cmdmap_t& cmdmap)
{
  // 把查找和标记占用放在一起，避免注销方在两步之间移除处理器。
  std::unique_lock l(lock);
  // Drop lock after done with the lookup to avoid cycles in cases where the
  // hook takes the same lock that was held during calls to
  // register/unregister, and set in_hook to allow unregister to wait for us
  // before removing this hook.
  // 只遍历键与整个前缀相等的范围，不逐词缩短前缀。
  auto [hooks_begin, hooks_end] = hooks.equal_range(prefix);
  // 空范围表示没有此命令，返回正错误码供分发器转换。
  if (hooks_begin == hooks_end) {
    return {ENOENT, nullptr};
  }
  // make sure one of the registered commands with this prefix validates.
  stringstream errss;
  // 同一前缀可登记多个参数形式，按表内次序逐一校验。
  for (auto hook = hooks_begin; hook != hooks_end; ++hook) {
    // 首个通过校验的描述决定本次使用哪个处理器。
    if (validate_cmd(hook->second.desc, cmdmap, errss)) {
      // 释放锁前置位，使注销方等到调用返回后再移除登记。
      in_hook = true;
      return {0, hook->second.hook};
    }
  }
  // 存在同名项但全部校验失败，不返回任何借用指针。
  return {EINVAL, nullptr};
}

// 接收普通消息引用并通知管理线程，投递方不等待执行结果。
void AdminSocket::queue_tell_command(cref_t<MCommand> m)
{
  ldout(m_cct,10) << __func__ << " " << *m << dendl;
  // 加锁后先移入引用再通知，管理线程取批次时使用同一把锁。
  std::lock_guard l(tell_lock);
  tell_queue.push_back(std::move(m));
  // 通知不携带请求内容，写入失败也不会撤销入队。
  wakeup();
}
// 单独保留旧监视器消息类型，以便构造兼容应答。
void AdminSocket::queue_tell_command(cref_t<MMonCommand> m)
{
  ldout(m_cct,10) << __func__ << " " << *m << dendl;
  // 与普通消息共用锁和唤醒通道，只把引用放入兼容队列。
  std::lock_guard l(tell_lock);
  tell_legacy_queue.push_back(std::move(m));
  wakeup();
}

// 从命令描述提取查找键并登记处理器及参数语法。
int AdminSocket::register_command(std::string_view cmddesc,
				  AdminSocketHook *hook,
				  std::string_view help)
{
  int ret;
  // 锁覆盖查重和插入，避免并发注册在两步之间改变候选集。
  std::unique_lock l(lock);
  // 固定命令词组成键，参数规则仍保存在完整描述中。
  string prefix = cmddesc_get_prefix(cmddesc);
  auto i = hooks.find(prefix);
  // 这里只比较查找命中的一项，没有扫描全部同名前缀。
  if (i != hooks.cend() &&
      i->second.desc == cmddesc) {
    ldout(m_cct, 5) << "register_command " << prefix
		    << " cmddesc " << cmddesc << " hook " << hook
		    << " EEXIST" << dendl;
    ret = -EEXIST;
  } else {
    ldout(m_cct, 5) << "register_command " << prefix << " hook " << hook
		    << dendl;
    // 用已有位置作插入提示，直接构造持有描述副本的表项。
    hooks.emplace_hint(i,
		       std::piecewise_construct,
		       std::forward_as_tuple(prefix),
		       std::forward_as_tuple(hook, cmddesc, help));
    ret = 0;
  }
  return ret;
}

// 按处理器地址撤销所有前缀，处理器对象仍由原持有者释放。
void AdminSocket::unregister_commands(const AdminSocketHook *hook)
{
  // 遍历和删除与注册、匹配互斥，等待占用结束时临时放锁。
  std::unique_lock l(lock);
  auto i = hooks.begin();
  // 同一处理器可服务多个命令，找到一个后仍需继续遍历。
  while (i != hooks.end()) {
    // 只移除指针相同的登记，保留其他处理器的同名项。
    if (i->second.hook == hook) {
      ldout(m_cct, 5) << __func__ << " " << i->first << dendl;

      // If we are currently processing a command, wait for it to
      // complete in case it referenced the hook that we are
      // unregistering.
      // 等待时释放锁供调用方清标志，唤醒后重新持锁检查全局占用位。
      in_hook_cond.wait(l, [this]() { return !in_hook; });
      // 先取得下一位置再删除当前项，避免沿失效迭代器继续扫描。
      hooks.erase(i++);
    } else {
      i++;
    }
  }
}

// 探活依赖版本处理器直接返回协议字节。
class VersionHook : public AdminSocketHook {
public:
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    // 零号命令绕开结构化输出，使客户端能按一字节长度识别应答。
    if (command == "0"sv) {
      out.append(CEPH_ADMIN_SOCK_VERSION);
    } else {
      f->open_object_section("version");
      if (command == "version") {
	f->dump_string("version", ceph_version_to_str());
	f->dump_string("release", ceph_release_to_str());
	f->dump_string("release_type", ceph_release_type());
      } else if (command == "git_version") {
	f->dump_string("git_version", git_version_to_str());
      }
      ostringstream ss;
      f->close_section();
    }
    return 0;
  }
};

class HelpHook : public AdminSocketHook {
  AdminSocket *m_as;
public:
  explicit HelpHook(AdminSocket *as) : m_as(as) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    f->open_object_section("help");
    for (const auto& [command, info] : m_as->hooks) {
      if (info.help.length())
	f->dump_string(command.c_str(), info.help);
    }
    f->close_section();
    return 0;
  }
};

class GetdescsHook : public AdminSocketHook {
  AdminSocket *m_as;
public:
  explicit GetdescsHook(AdminSocket *as) : m_as(as) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    int cmdnum = 0;
    f->open_object_section("command_descriptions");
    for (const auto& [command, info] : m_as->hooks) {
      // GCC 8 actually has [[maybe_unused]] on a structured binding
      // do what you'd expect. GCC 7 does not.
      (void)command;
      ostringstream secname;
      secname << "cmd" << std::setfill('0') << std::setw(3) << cmdnum;
      dump_cmd_and_help_to_json(f,
                                CEPH_FEATURES_ALL,
				secname.str().c_str(),
				info.desc,
				info.help);
      cmdnum++;
    }
    f->close_section(); // command_descriptions
    return 0;
  }
};

// Define a macro to simplify adding signals to the map
#define ADD_SIGNAL(signalName)                 \
  {                                            \
    ((const char*)#signalName) + 3, signalName \
  }

static const std::map<std::string, int> known_signals = {
  // the following 6 signals are recognized in windows according to
  // https://learn.microsoft.com/en-us/cpp/c-runtime-library/reference/raise?view=msvc-170
  ADD_SIGNAL(SIGABRT),
  ADD_SIGNAL(SIGFPE),
  ADD_SIGNAL(SIGILL),
  ADD_SIGNAL(SIGINT),
  ADD_SIGNAL(SIGSEGV),
  ADD_SIGNAL(SIGTERM),
#ifndef WIN32
  ADD_SIGNAL(SIGTRAP),
  ADD_SIGNAL(SIGHUP),
  ADD_SIGNAL(SIGBUS),
  ADD_SIGNAL(SIGQUIT),
  ADD_SIGNAL(SIGKILL),
  ADD_SIGNAL(SIGUSR1),
  ADD_SIGNAL(SIGUSR2),
  ADD_SIGNAL(SIGPIPE),
  ADD_SIGNAL(SIGALRM),
  ADD_SIGNAL(SIGCHLD),
  ADD_SIGNAL(SIGCONT),
  ADD_SIGNAL(SIGSTOP),
  ADD_SIGNAL(SIGTSTP),
  ADD_SIGNAL(SIGTTIN),
  ADD_SIGNAL(SIGTTOU),
#endif
  // Add more signals as needed...
};

#undef ADD_SIGNAL

static std::string strsignal_compat(int signal) {
#ifndef WIN32
  return strsignal(signal);
#else
  switch (signal) {
    case SIGABRT: return "SIGABRT";
    case SIGFPE: return "SIGFPE";
    case SIGILL: return "SIGILL";
    case SIGINT: return "SIGINT";
    case SIGSEGV: return "SIGSEGV";
    case SIGTERM: return "SIGTERM";
    default: return fmt::format("Signal #{}", signal);
  }
#endif
}

class RaiseHook: public AdminSocketHook {
  using clock = ceph::coarse_mono_clock;
  struct Killer {
    CephContext* m_cct;
    std::optional<timer_t> timer_id;
    int signal;
    clock::time_point due;

    Killer(CephContext* cct, timer_t id, int sig, clock::time_point d)
        : m_cct(cct), timer_id(id), signal(sig), due(d) {}

    Killer(Killer&& o) noexcept {
      *this = std::move(o);
    }

    void release() noexcept {
#ifndef WIN32
      if (timer_id) {
        timer_delete(*timer_id);
        timer_id = std::nullopt;
      }
#endif
    }

    Killer& operator=(Killer&& o) noexcept {
      if (this == &o) {
        return *this;
      }
      release();
      m_cct = o.m_cct;
      timer_id = o.timer_id;
      signal = o.signal;
      due = o.due;
      o.timer_id = std::nullopt;
      return *this;
    }
    Killer(const Killer&) = delete;
    Killer& operator=(const Killer&) = delete;

    ~Killer() {
      release();
    }

    std::string describe()
    {
      using std::chrono::duration_cast;
      using std::chrono::seconds;
      auto remaining = (due - clock::now());
      return fmt::format(
        "pending signal ({}) due in {}",
        strsignal_compat(signal),
        duration_cast<seconds>(remaining).count());
    }

    bool cancel()
    {
#ifndef WIN32
      struct itimerspec zero = {};
      struct itimerspec prev = {};
      if (timer_settime(*timer_id, 0, &zero, &prev) < 0) {
        ldout(m_cct, 5) << __func__ << " timer_settime failed: " << strerror(errno) << dendl;
        return false;
      }
      return prev.it_value.tv_sec > 0 || prev.it_value.tv_nsec > 0;
#endif
      return false;
    }

    static std::optional<Killer> arm(CephContext* m_cct, int signal_to_send, double delay)
    {
#ifndef WIN32
      struct sigevent sev = {};
      sev.sigev_notify = SIGEV_SIGNAL;
      sev.sigev_signo = signal_to_send;

      timer_t timer_id;
      if (timer_create(CLOCK_MONOTONIC, &sev, &timer_id) < 0) {
        ldout(m_cct, 5) << __func__ << " timer_create failed: " << strerror(errno) << dendl;
        return std::nullopt;
      }

      auto span = ceph::make_timespan(delay);
      auto sec = std::chrono::floor<std::chrono::seconds>(span);
      struct itimerspec spec = {};
      spec.it_value.tv_sec  = sec.count();
      spec.it_value.tv_nsec = std::chrono::duration_cast<std::chrono::nanoseconds>(span - sec).count();

      if (timer_settime(timer_id, 0, &spec, nullptr) < 0) {
        ldout(m_cct, 5) << __func__ << " timer_settime failed: " << strerror(errno) << dendl;
        timer_delete(timer_id);
        return std::nullopt;
      }

      return Killer{m_cct, timer_id, signal_to_send, clock::now() + span};
#endif
      return std::nullopt;
    }
  };

  CephContext* m_cct;
  std::optional<Killer> killer;

  int parse_signal(std::string&& sigdesc, Formatter* f, std::ostream& errss)
  {
    int result = 0;
    std::transform(sigdesc.begin(), sigdesc.end(), sigdesc.begin(),
        [](unsigned char c) { return std::toupper(c); });
    if (0 == sigdesc.find("-")) {
      sigdesc.erase(0, 1);
    }
    if (0 == sigdesc.find("SIG")) {
      sigdesc.erase(0, 3);
    }

    if (sigdesc == "L") {
      f->open_object_section("known_signals");
      for (auto& [name, num] : known_signals) {
        f->dump_int(name, num);
      }
      f->close_section();
    } else {
      try {
        result = std::stoi(sigdesc);
        if (result < 1 || result > 64) {
          errss << "signal number should be an integer in the range [1..64]" << std::endl;
          return -EINVAL;
        }
      } catch (const std::invalid_argument&) {
        auto sig_it = known_signals.find(sigdesc);
        if (sig_it == known_signals.end()) {
          errss << "unknown signal name; use -l to see recognized names" << std::endl;
          return -EINVAL;
        }
        result = sig_it->second;
      }
    }
    return result;
  }

public:
  RaiseHook(CephContext* cct) : m_cct(cct) { }
  static const char* get_cmddesc()
  {
    return "raise "
           "name=signal,type=CephString,req=false "
           "name=cancel,type=CephBool,req=false "
           "name=after,type=CephFloat,range=0.0,req=false ";
  }

  static const char* get_help()
  {
    return "deliver the <signal> to the daemon process, optionally delaying <after> seconds; "
           "when --after is used, a POSIX timer is armed to deliver the signal, "
           "allowing scheduling to a stopped daemon; it's possible to --cancel a pending signal delivery. "
           "<signal> can be in the forms '9', '-9', 'kill', '-KILL'. Use `raise -l` to list known signal names.";
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
      const bufferlist&,
      Formatter* f,
      std::ostream& errss,
      bufferlist& out) override
  {
    using std::endl;
    string sigdesc;
    bool cancel = cmd_getval_or<bool>(cmdmap, "cancel", false);
    int signal_to_send = 0;

    if (cmd_getval(cmdmap, "signal", sigdesc)) {
      signal_to_send = parse_signal(std::move(sigdesc), f, errss);
      if (signal_to_send < 0) {
        return signal_to_send;
      }
    } else if (!cancel) {
      errss << "signal name or number is required" << endl;
      return -EINVAL;
    }

    if (cancel) {
      if (killer) {
        if (signal_to_send == 0 || signal_to_send == killer->signal) {
          if (killer->cancel()) {
            errss << "cancelled " << killer->describe() << endl;
            return 0;
          }
          killer = std::nullopt;
        }
        if (signal_to_send) {
          errss << "signal " << signal_to_send << " is not pending" << endl;
        }
      } else {
        errss << "no pending signal" << endl;
      }
      return 1;
    }

    if (!signal_to_send) {
      return 0;
    }

    double delay = 0;
    if (cmd_getval(cmdmap, "after", delay)) {
      #ifdef WIN32
        errss << "'--after' functionality is unsupported on Windows" << endl;
        return -ENOTSUP;
      #endif
      if (killer) {
        if (killer->cancel()) {
          errss << "cancelled " << killer->describe() << endl;
        }
      }

      killer = Killer::arm(m_cct, signal_to_send, delay);

      if (killer) {
        errss << "scheduled " << killer->describe() << endl;
        ldout(m_cct, 20) << __func__ << "scheduled " << killer->describe() << dendl;
      } else {
        errss << "couldn't arm the signal timer" << std::endl;
        return -EAGAIN;
      }
    } else {
      ldout(m_cct, 20) << __func__ << "raising "
                      << " (" << strsignal_compat(signal_to_send) << ")" << dendl;
      // raise the signal immediately
      int status = raise(signal_to_send);

      if (0 == status) {
        errss << "raised signal "
              << " (" << strsignal_compat(signal_to_send) << ")" << endl;
      } else {
        errss << "couldn't raise signal "
              << " (" << strsignal_compat(signal_to_send) << ")."
              << " Error: " << strerror(errno) << endl;

        ldout(m_cct, 5) << __func__ << "couldn't raise signal "
                << " (" << strsignal_compat(signal_to_send) << ")."
                << " Error: " << strerror(errno) << dendl;

        return 1;
      }
    }

    return 0;
  }
};

// 准备唤醒端和监听端，注册内置命令后才启动线程。
bool AdminSocket::init(const std::string& path)
{
  // Windows 分支先检查系统是否达到本地域套接字所需的最低版本。
  ldout(m_cct, 5) << "init " << path << dendl;

  #ifdef _WIN32
  OSVERSIONINFOEXW ver = {0};
  ver.dwOSVersionInfoSize = sizeof(ver);
  get_windows_version(&ver);

  if (std::tie(ver.dwMajorVersion, ver.dwMinorVersion, ver.dwBuildNumber) <
      std::make_tuple(10, 0, 17063)) {
    ldout(m_cct, 5) << "Unix sockets require Windows 10.0.17063 or later. "
                    << "The admin socket will not be available." << dendl;
    return false;
  }
  #endif

  /* Set up things for the new thread */
  std::string err;
  int pipe_rd = -1, pipe_wr = -1;
  // 先把唤醒通道保存在局部变量中，便于后续失败时回收。
  err = create_wakeup_pipe(&pipe_rd, &pipe_wr);
  // 通道创建失败则不绑定路径，也不启动线程。
  if (!err.empty()) {
    lderr(m_cct) << "AdminSocketConfigObs::init: error: " << err << dendl;
    return false;
  }
  int sock_fd;
  // 监听建立过程中可能探活并重绑遗留路径。
  err = bind_and_listen(path, &sock_fd);
  if (!err.empty()) {
    lderr(m_cct) << "AdminSocketConfigObs::init: failed: " << err << dendl;
    // 尚未启动线程，绑定或监听失败可以直接关闭两个局部端点。
    close(pipe_rd);
    close(pipe_wr);
    return false;
  }

  /* Create new thread */
  // 两项准备都成功后，将描述符和路径交给对象管理。
  m_sock_fd = sock_fd;
  m_wakeup_rd_fd = pipe_rd;
  m_wakeup_wr_fd = pipe_wr;
  m_path = path;

  // 由成员持有处理器，注册表只保存指向它的借用指针。
  version_hook = std::make_unique<VersionHook>();
  // 空帮助文本隐藏探活入口，地址冲突检测仍能按零号命令调用。
  register_command("0", version_hook.get(), "");
  register_command("version", version_hook.get(), "get ceph version");
  register_command("git_version", version_hook.get(),
		   "get git sha1");
  help_hook = std::make_unique<HelpHook>(this);
  register_command("help", help_hook.get(),
		   "list available commands");
  getdescs_hook = std::make_unique<GetdescsHook>(this);
  register_command("get_command_descriptions",
		   getdescs_hook.get(), "list available commands");

  raise_hook = std::make_unique<RaiseHook>(m_cct);
  register_command(
      RaiseHook::get_cmddesc(),
      raise_hook.get(),
      RaiseHook::get_help());

  // 线程入口依赖前面发布的描述符和注册表。
  th = make_named_thread("admin_socket", &AdminSocket::entry, this);
  // 记录成功监听的路径，供正常退出时补做目录清理。
  add_cleanup_file(m_path.c_str());
  return true;
}

// 先停止轮询，再回收监听资源及内置处理器。
void AdminSocket::shutdown()
{
  // Under normal operation this is unlikely to occur.  However for some unit
  // tests, some object members are not initialized and so cannot be deleted
  // without fault.
  // 写端未建立或已关闭时跳过整套关闭流程。
  if (m_wakeup_wr_fd < 0)
    return;

  ldout(m_cct, 5) << "shutdown" << dendl;
  // 先置退出标志再唤醒，线程处理完本轮事件后检查它。
  m_shutdown.store(true, std::memory_order_relaxed);

  // 正常路径在此等待管理线程结束，写入失败则提前返回错误。
  auto err = destroy_wakeup_pipe();
  // 出错后仅记录并继续清理，此分支没有补做线程等待。
  if (!err.empty()) {
    lderr(m_cct) << "AdminSocket::shutdown: error: " << err << dendl;
  }

  // 关闭监听描述符后仍须单独删除文件系统中的路径。
  retry_sys_call(::compat_closesocket, m_sock_fd);

  // 先撤销共享版本处理器的全部登记，再释放其所有权。
  unregister_commands(version_hook.get());
  version_hook.reset();

  unregister_commands(help_hook.get());
  help_hook.reset();

  unregister_commands(getdescs_hook.get());
  getdescs_hook.reset();

  unregister_commands(raise_hook.get());
  raise_hook.reset();

  // 在清空成员路径之前按原值查找并撤销退出登记。
  remove_cleanup_file(m_path);
  m_path.clear();
}

// 入队后向轮询线程发送提示，队列本身保留消息所有权。
void AdminSocket::wakeup()
{
  // Send a byte to the wakeup pipe that the thread is listening to
  char buf[1] = { 0x0 };
  int r = safe_send(m_wakeup_wr_fd, buf, sizeof(buf));
  // 忽略写入结果，因此函数返回不表示管理线程已经取走消息。
  (void)r;
}
