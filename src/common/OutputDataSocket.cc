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

#include "common/OutputDataSocket.h"

#include <poll.h>
#include <sys/un.h>
#include <unistd.h>

#include "common/errno.h"
#include "common/debug.h"
#include "common/safe_io.h"
#include "include/compat.h"
#include "include/sock_compat.h"

// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"

#include <sstream>

#define dout_subsys ceph_subsys_asok
#undef dout_prefix
#define dout_prefix *_dout << "asok(" << (void*)m_cct << ") "

using std::ostringstream;

/*
 * UNIX domain sockets created by an application persist even after that
 * application closes, unless they're explicitly unlinked. This is because the
 * directory containing the socket keeps a reference to the socket.
 *
 * This code makes things a little nicer by unlinking those dead sockets when
 * the application exits normally.
 */
// 进程内各实例共用一把锁，避免退出遍历与单个套接字注销交错。
static pthread_mutex_t cleanup_lock = PTHREAD_MUTEX_INITIALIZER;
// 表中持有路径副本，实例清空自身路径后副本仍可独立释放。
static std::vector <const char*> cleanup_files;
// 在同一把锁内判断是否已经尝试注册退出回调。
static bool cleanup_atexit = false;

// 正常停机时解除路径并撤销对应的退出清理记录。
static void remove_cleanup_file(const char *file)
{
  // 把解除目录项和删表放在一起，防止退出回调同时释放副本。
  pthread_mutex_lock(&cleanup_lock);
  // 即使登记副本失败也尝试删除路径，忽略最终错误。
  VOID_TEMP_FAILURE_RETRY(unlink(file));
  // 逐项按路径内容查找，调用方传入的是实例自己的字符串。
  for (std::vector <const char*>::iterator i = cleanup_files.begin();
       i != cleanup_files.end(); ++i) {
    // 只移除首个匹配项，擦除后不再使用失效的迭代器。
    if (strcmp(file, *i) == 0) {
      // 与登记时的 strdup 配对释放。
      free((void*)*i);
      cleanup_files.erase(i);
      break;
    }
  }
  pthread_mutex_unlock(&cleanup_lock);
}

// 进程正常退出时扫尾仍在表中的套接字路径。
static void remove_all_cleanup_files()
{
  // 独占登记表直到所有指针都已移除。
  pthread_mutex_lock(&cleanup_lock);
  // 每个路径独立尝试删除，单项失败也继续释放其余副本。
  for (std::vector <const char*>::iterator i = cleanup_files.begin();
       i != cleanup_files.end(); ++i) {
    VOID_TEMP_FAILURE_RETRY(unlink(*i));
    free((void*)*i);
  }
  // 清除已经释放的指针，再允许其他清理操作访问表。
  cleanup_files.clear();
  pthread_mutex_unlock(&cleanup_lock);
}

// 为尚未显式停机的实例登记退出清理。
static void add_cleanup_file(const char *file)
{
  // 复制调用方的路径，使登记表不依赖字符串的存储位置。
  char *fname = strdup(file);
  // 分配失败仅跳过登记，已启动的监听仍然有效。
  if (!fname)
    return;
  // 持锁追加副本并检查全局回调状态，避免并发重复注册。
  pthread_mutex_lock(&cleanup_lock);
  cleanup_files.push_back(fname);
  if (!cleanup_atexit) {
    // 回调一次遍历所有实例，此处未检查注册返回值。
    atexit(remove_all_cleanup_files);
    cleanup_atexit = true;
  }
  pthread_mutex_unlock(&cleanup_lock);
}


// 从空队列和无效描述符起步，构造时尚未创建线程。
OutputDataSocket::OutputDataSocket(CephContext *cct, uint64_t _backlog)
  : m_cct(cct),
    data_max_backlog(_backlog),
    m_sock_fd(-1),
    m_shutdown_rd_fd(-1),
    m_shutdown_wr_fd(-1),
    going_down(false),
    data_size(0),
    skipped(0)
{
}

// 析构复用显式停机路径，写端状态决定是否还需发送退出信号。
OutputDataSocket::~OutputDataSocket()
{
  shutdown();
}

/*
 * This thread listens on the UNIX domain socket for incoming connections.
 * It only handles one connection at a time at the moment. All I/O is nonblocking,
 * so that we can implement sensible timeouts. [TODO: make all I/O nonblocking]
 *
 * This thread also listens to m_shutdown_rd_fd. If there is any data sent to this
 * pipe, the thread terminates itself gracefully, allowing the
 * OutputDataSocketConfigObs class to join() it.
 */

#define PFL_SUCCESS ((void*)(intptr_t)0)
#define PFL_FAIL ((void*)(intptr_t)1)

// 创建执行新程序时自动关闭的管道，以便从外部唤醒轮询。
std::string OutputDataSocket::create_shutdown_pipe(int *pipe_rd, int *pipe_wr)
{
  int pipefd[2];
  // 创建失败保留错误原因，不改写调用方的两个输出参数。
  if (pipe_cloexec(pipefd, 0) < 0) {
    int e = errno;
    ostringstream oss;
    oss << "OutputDataSocket::create_shutdown_pipe error: " << cpp_strerror(e);
    return oss.str();
  }
  
  // 读端交给轮询线程，写端留给停机方。
  *pipe_rd = pipefd[0];
  *pipe_wr = pipefd[1];
  return "";
}

// 创建本地流套接字，绑定文件系统路径后才开始监听。
std::string OutputDataSocket::bind_and_listen(const std::string &sock_path, int *fd)
{
  ldout(m_cct, 5) << "bind_and_listen " << sock_path << dendl;

  struct sockaddr_un address;
  // 给路径结尾的空字符留一字节，避免截断后绑定到别处。
  if (sock_path.size() > sizeof(address.sun_path) - 1) {
    ostringstream oss;
    oss << "OutputDataSocket::bind_and_listen: "
	<< "The UNIX domain socket path " << sock_path << " is too long! The "
	<< "maximum length on this system is "
	<< (sizeof(address.sun_path) - 1);
    return oss.str();
  }
  // 监听描述符不应由后续执行的新程序继承。
  int sock_fd = socket_cloexec(PF_UNIX, SOCK_STREAM, 0);
  // 创建失败尚无描述符需要回收。
  if (sock_fd < 0) {
    int err = errno;
    ostringstream oss;
    oss << "OutputDataSocket::bind_and_listen: "
	<< "failed to create socket: " << cpp_strerror(err);
    return oss.str();
  }
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&address, 0, sizeof(struct sockaddr_un));
  address.sun_family = AF_UNIX;
  snprintf(address.sun_path, sizeof(address.sun_path),
	   "%s", sock_path.c_str());
  // 首次绑定失败后按错误码决定是否重试。
  if (::bind(sock_fd, (struct sockaddr*)&address,
	   sizeof(struct sockaddr_un)) != 0) {
    int err = errno;
    // 地址占用时直接删除同名路径，未探测原监听者是否仍存活。
    if (err == EADDRINUSE) {
      // The old UNIX domain socket must still be there.
      // Let's unlink it and try again.
      VOID_TEMP_FAILURE_RETRY(unlink(sock_path.c_str()));
      // 只重试一次，以第二次绑定结果决定是否继续监听。
      if (::bind(sock_fd, (struct sockaddr*)&address,
	       sizeof(struct sockaddr_un)) == 0) {
	err = 0;
      }
      else {
	err = errno;
      }
    }
    // 绑定未成功时只关闭本次创建的套接字。
    if (err != 0) {
      ostringstream oss;
      oss << "OutputDataSocket::bind_and_listen: "
	  << "failed to bind the UNIX domain socket to '" << sock_path
	  << "': " << cpp_strerror(err);
      close(sock_fd);
      return oss.str();
    }
  }
  // 五是待接收连接的队列参数，与正文积压上限独立。
  if (listen(sock_fd, 5) != 0) {
    int err = errno;
    ostringstream oss;
    oss << "OutputDataSocket::bind_and_listen: "
	  << "failed to listen to socket: " << cpp_strerror(err);
    // 绑定已创建路径，监听失败需同时关闭描述符和删除路径。
    close(sock_fd);
    VOID_TEMP_FAILURE_RETRY(unlink(sock_path.c_str()));
    return oss.str();
  }
  // 至此才把监听描述符交给初始化流程。
  *fd = sock_fd;
  return "";
}

// 轮询线程在单个连接处理结束后才会回到下一轮监听。
void* OutputDataSocket::entry()
{
  ldout(m_cct, 5) << "entry start" << dendl;
  // 每轮重建两个事件槽，分别观察监听端和退出管道。
  while (true) {
    struct pollfd fds[2];
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(fds, 0, sizeof(fds));
    fds[0].fd = m_sock_fd;
    fds[0].events = POLLIN | POLLRDBAND;
    fds[1].fd = m_shutdown_rd_fd;
    fds[1].events = POLLIN | POLLRDBAND;

    // 无限等待任一端就绪，空闲时无需周期性检查队列。
    int ret = poll(fds, 2, -1);
    if (ret < 0) {
      int err = errno;
      // 信号中断时重新轮询，其他错误终止线程。
      if (err == EINTR) {
	continue;
      }
      lderr(m_cct) << "OutputDataSocket: poll(2) error: '"
		   << cpp_strerror(err) << dendl;
      return PFL_FAIL;
    }

    // 同轮两端都可读时先同步处理连接。
    if (fds[0].revents & POLLIN) {
      // Send out some data
      do_accept();
    }
    // 退出字节只用于唤醒，看到可读事件即可返回。
    if (fds[1].revents & POLLIN) {
      // Parent wants us to shut down
      return PFL_SUCCESS;
    }
  }
  ldout(m_cct, 5) << "entry exit" << dendl;

  return PFL_SUCCESS; // unreachable
}


// 接收一名读者并负责在处理返回后关闭连接。
bool OutputDataSocket::do_accept()
{
  struct sockaddr_un address;
  socklen_t address_length = sizeof(address);
  ldout(m_cct, 30) << "OutputDataSocket: calling accept" << dendl;
  // 为该读者取得独立的流描述符。
  int connection_fd = accept_cloexec(m_sock_fd, (struct sockaddr*) &address,
			     &address_length);
  // 接收失败由外层继续轮询，无连接需要关闭。
  if (connection_fd < 0) {
    int err = errno;
    lderr(m_cct) << "OutputDataSocket: do_accept error: '"
			   << cpp_strerror(err) << dendl;
    return false;
  }
  ldout(m_cct, 30) << "OutputDataSocket: finished accept" << dendl;

  // 连接处理可能等待多批数据，返回后统一释放描述符。
  handle_connection(connection_fd);
  close_connection(connection_fd);

  // 成功路径也返回布尔假，外层并不据此判断连接结果。
  return 0;
}

// 为新连接先发送专有前缀，再转入共享队列消费。
void OutputDataSocket::handle_connection(int fd)
{
  ceph::buffer::list bl;

  // 持队列锁调用派生类填充前缀，实际写入前释放锁。
  m_lock.lock();
  init_connection(bl);
  m_lock.unlock();

  // 空前缀直接进入积压数据发送阶段。
  if (bl.length()) {
    /* need to special case the connection init buffer output, as it needs
     * to be dumped before any data, including older data that was sent
     * before the connection was established, or before we identified
     * older connection was broken
     */
    // 按实际长度写出前缀，短写会续写，返回负值时尚未取走共享队列。
    int ret = safe_write(fd, bl.c_str(), bl.length());
    if (ret < 0) {
      return;
    }
  }

  // 首批无需等待通知，建连前可能已有积压记录。
  int ret = dump_data(fd);
  // 写失败时由上层关闭连接，余项已在发送函数内回填。
  if (ret < 0)
    return;

  // 后续每次被唤醒都重新检查停机状态，再尝试发送一批。
  do {
    {
      std::unique_lock l(m_lock);
      // 这里没有检查队列，若入队通知早于等待，新记录可能留到下次唤醒。
      if (!going_down) {
	// 等待时释放队列锁，返回时重新持锁。
	cond.wait(l);
      }
      // 停机优先退出，不保证排空剩余记录。
      if (going_down) {
	break;
      }
    }
    // 释放锁后再进入会自行取锁的发送函数。
    ret = dump_data(fd);
  } while (ret >= 0);
}

// 整批移出后在锁外写流，失败时按记录边界恢复待发数据。
int OutputDataSocket::dump_data(int fd)
{
  // 与追加方互斥，确保移交批次与清零字节数同时生效。
  m_lock.lock();
  auto l = std::move(data);
  data.clear();
  data_size = 0;
  // 写入可能阻塞，此后生产者可向新的空队列追加。
  m_lock.unlock();

  // 沿本地批次顺序发送，迭代器同时标明失败时的恢复起点。
  for (auto iter = l.begin(); iter != l.end(); ++iter) {
    ceph::buffer::list& bl = *iter;
    // 正文跨多个非空片段时 c_str 会重建连续缓冲，写入仍按显式字节数。
    int ret = safe_write(fd, bl.c_str(), bl.length());
    // 正文写完才单独写分隔符，分隔符失败也会让整条记录重新入队。
    if (ret >= 0) {
      ret = safe_write(fd, delim.c_str(), delim.length());
    }
    // 任一写入失败都保留当前项，即使对端已收到部分字节。
    if (ret < 0) {
      // 重新加锁，把余项接到写入期间新增记录的后面。
      std::scoped_lock lock(m_lock);
      // 回填绕过入队上限，逐条恢复正文的字节账。
      for (; iter != l.end(); ++iter) {
        ceph::buffer::list& bl = *iter;
	data.push_back(bl);
	data_size += bl.length();
      }
      // 返回原写错误，局部批次析构后队列仍持有回填的缓冲链。
      return ret;
    }
  }

  return 0;
}

// 连接结束只关闭本次流，监听端仍可接收下一名读者。
void OutputDataSocket::close_connection(int fd)
{
  VOID_TEMP_FAILURE_RETRY(close(fd));
}

// 先备齐退出通道和监听端，再发布给后台线程。
bool OutputDataSocket::init(const std::string &path)
{
  ldout(m_cct, 5) << "init " << path << dendl;

  /* Set up things for the new thread */
  std::string err;
  int pipe_rd = -1, pipe_wr = -1;
  // 退出管道失败时不能启动需要外部唤醒的线程。
  err = create_shutdown_pipe(&pipe_rd, &pipe_wr);
  if (!err.empty()) {
    lderr(m_cct) << "OutputDataSocketConfigObs::init: error: " << err << dendl;
    return false;
  }
  int sock_fd;
  // 管道已就绪，接下来建立可供读者连接的路径。
  err = bind_and_listen(path, &sock_fd);
  if (!err.empty()) {
    lderr(m_cct) << "OutputDataSocketConfigObs::init: failed: " << err << dendl;
    // 监听未建立，回收尚未移交给实例的管道两端。
    close(pipe_rd);
    close(pipe_wr);
    return false;
  }

  /* Create new thread */
  // 先写齐线程入口读取的描述符及清理所需路径。
  m_sock_fd = sock_fd;
  m_shutdown_rd_fd = pipe_rd;
  m_shutdown_wr_fd = pipe_wr;
  m_path = path;
  // 启动后线程即可接收连接，无需等第一条记录入队。
  create("out_data_socket");
  // 正常退出时为仍未停机的实例清理路径。
  add_cleanup_file(m_path.c_str());
  return true;
}

// 分别唤醒连接内的条件等待和连接外的轮询。
void OutputDataSocket::shutdown()
{
  // 持锁先发布停机状态，再通知可能正在等数据的线程。
  m_lock.lock();
  going_down = true;
  cond.notify_all();
  m_lock.unlock();

  // 未初始化成功或写端已关闭时跳过管道通知。
  if (m_shutdown_wr_fd < 0)
    return;

  ldout(m_cct, 5) << "shutdown" << dendl;

  // Send a byte to the shutdown pipe that the thread is listening to
  char buf[1] = { 0x0 };
  // 写入退出字节后关闭写端，后续停机调用不再写入。
  int ret = safe_write(m_shutdown_wr_fd, buf, sizeof(buf));
  VOID_TEMP_FAILURE_RETRY(close(m_shutdown_wr_fd));
  m_shutdown_wr_fd = -1;

  // 只有写入成功才等待线程返回，写失败路径跳过等待。
  if (ret == 0) {
    join();
  } else {
    lderr(m_cct) << "OutputDataSocket::shutdown: failed to write "
      "to thread shutdown pipe: error " << ret << dendl;
  }

  // 两条路径都注销并删除路径，此处未显式关闭监听端和管道读端。
  remove_cleanup_file(m_path.c_str());
  m_path.clear();
}

// 生产者按正文大小决定是否保留整条记录。
void OutputDataSocket::append_output(ceph::buffer::list& bl)
{
  // 把容量判断和追加放在同一临界区，避免并发生产者重复使用余量。
  std::lock_guard l(m_lock);

  // 恰好达到上限仍可入队，超过时不阻塞生产者。
  if (data_size + bl.length() > data_max_backlog) {
    // 首次丢弃及随后每累计一百次丢弃输出一次提示。
    if (skipped % 100 == 0) {
      ldout(m_cct, 0) << "dropping data output, max backlog reached (skipped=="
		      << skipped << ")"
		      << dendl;
      skipped = 1;
    } else
      ++skipped;

    // 即使拒收这条记录也唤醒消费者处理已有积压。
    cond.notify_all();
    return;
  }

  // 复制缓冲链并保留底层数据引用，调用方仍持有原链。
  data.push_back(bl);
  data_size += bl.length();
  // 更新字节数后通知正在等待的连接线程。
  cond.notify_all();
}
