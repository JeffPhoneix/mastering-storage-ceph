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

#include "common/debug.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "global/pidfile.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#if defined(__FreeBSD__)
#include <sys/param.h>
#endif

#include "include/compat.h"

using std::string;

//
// derr can be used for functions exclusively called from pidfile_write
//
// cerr must be used for functions called by pidfile_remove because
// logging is not functional when it is called. cerr output is lost
// when the caller is daemonized but it will show if not (-f)
//
#define dout_context g_ceph_context
#define dout_prefix *_dout
#define dout_subsys ceph_subsys_

// 把写入时的文件身份保留到退出，以便清理前核对路径是否已被替换。
struct pidfh {
  // 描述符跨越写入和退出两个阶段，负一表示尚未打开。
  int pf_fd;
  // 持有路径副本，退出时无需再访问配置对象。
  string pf_path;
  // 设备号限定文件系统，单独比较索引节点号不足以识别文件。
  dev_t pf_dev;
  // 记录打开对象的索引节点号，供稍后与路径查询结果比对。
  ino_t pf_ino;

  // 初始空状态允许打开失败后直接析构。
  pidfh() {
    reset();
  }
  // 析构尝试清理文件，但不向调用者传递清理错误。
  ~pidfh() {
    remove();
  }

  // 写入前要求路径和描述符同时有效。
  bool is_open() const {
    return !pf_path.empty() && pf_fd != -1;
  }
  // 只清空记录，已打开的描述符须由调用路径自行关闭。
  void reset() {
    pf_fd = -1;
    pf_path.clear();
    pf_dev = 0;
    pf_ino = 0;
  }
  // 按当前路径核实打开时保存的设备号和索引节点号。
  int verify();
  // 先核对文件身份，再核对文件里的进程号。
  int remove();
  // 复制路径并取得写入资格，此阶段保留旧内容。
  int open(std::string_view pid_file);
  // 用当前进程号替换原来的文本。
  int write();
};

// 进程只维护一个句柄，显式清理和退出回调共享此指针。
static pidfh *pfh = nullptr;

// 校验只反映查询时的路径指向，不能把后续删除变成原子操作。
int pidfh::verify() {
  // check that the file we opened still is the same
  // 没有打开记录就无法确定待删对象。
  if (pf_fd == -1)
    return -EINVAL;
  struct stat st;
  // 重新查询路径，文件已消失等错误按负错误码返回。
  if (stat(pf_path.c_str(), &st) == -1)
    return -errno;
  // 任一标识改变都按旧记录失效处理，避免删除替换文件。
  if (st.st_dev != pf_dev || st.st_ino != pf_ino)
    return -ESTALE;
  return 0;
}

// 退出时尽量保留已被其他进程接管的路径。
int pidfh::remove()
{
  // 未打开或已重置的句柄无需访问文件系统。
  if (pf_path.empty())
    return 0;

  int ret;
  // 身份不符或无法核实时放弃删除，但仍释放持有的描述符。
  if ((ret = verify()) < 0) {
    if (pf_fd != -1) {
      ::close(pf_fd);
      reset();
    }
    return ret;
  }

  // seek to the beginning of the file before reading
  // 写入后偏移在末尾，必须回到零才能读出进程号。
  ret = ::lseek(pf_fd, 0, SEEK_SET);
  // 定位失败直接返回，这条路径没有关闭描述符。
  if (ret < 0) {
    std::cerr << __func__ << " lseek failed "
	      << cpp_strerror(errno) << std::endl;
    return -errno;
  }

  // check that the pid file still has our pid in it
  char buf[32];
  // 普通进程号文本短于缓冲区，预先填零便于随后按字符串解析。
  memset(buf, 0, sizeof(buf));
  // 遇中断继续读取，直到读满、到达文件末尾或遇到其他错误。
  ssize_t res = safe_read(pf_fd, buf, sizeof(buf));
  // 此处已关闭描述符并释放记录锁，后续比较和删除不再持锁。
  ::close(pf_fd);
  // 读取失败时保留文件并传回读取错误。
  if (res < 0) {
    std::cerr << __func__ << " safe_read failed "
	      << cpp_strerror(-res) << std::endl;
    return res;
  }

  // 按写入时的十进制格式解析开头的进程号。
  int a = atoi(buf);
  // 即使文件身份相同，内容已换成其他进程号也拒绝删除。
  if (a != getpid()) {
    std::cerr << __func__ << " the pid found in the file is "
	      << a << " which is different from getpid() "
	      << getpid() << std::endl;
    return -EDOM;
  }
  // 两项核对通过后才按路径解除目录项。
  ret = ::unlink(pf_path.c_str());
  // 删除失败时返回错误，不再重试。
  if (ret < 0) {
    std::cerr << __func__ << " unlink " << pf_path.c_str() << " failed "
	      << cpp_strerror(errno) << std::endl;
    return -errno;
  }
  // 删除成功才把句柄恢复为空状态。
  reset();
  return 0;
}

// 先打开并记录文件身份，再争取写锁，避免竞争失败者截断文件。
int pidfh::open(std::string_view pid_file)
{
  // 将视图复制到句柄中，供退出时再次按路径访问。
  pf_path = pid_file;

  int fd;
  // 读写打开便于退出时回读，创建时申请模式 0644，执行新程序时关闭。
  fd = ::open(pf_path.c_str(), O_CREAT|O_RDWR|O_CLOEXEC, 0644);
  // 打开失败先保存错误码，清空路径以免析构时误删。
  if (fd < 0) {
    int err = errno;
    derr << __func__ << ": failed to open pid file '"
	 << pf_path << "': " << cpp_strerror(err) << dendl;
    reset();
    return -err;
  }
  struct stat st;
  // 从打开的描述符取得身份，查询失败就关闭并撤销本次打开。
  if (fstat(fd, &st) == -1) {
    int err = errno;
    derr << __func__ << ": failed to fstat pid file '"
	 << pf_path << "': " << cpp_strerror(err) << dendl;
    ::close(fd);
    reset();
    return -err;
  }

  // 在加锁前保存描述符及其身份，供写入和清理共用。
  pf_fd = fd;
  pf_dev = st.st_dev;
  pf_ino = st.st_ino;

  // 非 Windows 平台从偏移零到文件末尾申请非阻塞写锁，长度零也覆盖后续扩展。
  // EAGAIN 或 EACCES 按锁冲突报告，所有加锁失败都关闭句柄并重置，不等待重试。
  // Default Windows file share flags prevent other processes from writing
  // to this file.
  #ifndef _WIN32
  struct flock l;
  l.l_type = F_WRLCK;
  l.l_whence = SEEK_SET;
  l.l_start = 0;
  l.l_len = 0;
  
  int r = ::fcntl(pf_fd, F_SETLK, &l);
  if (r < 0) {
    if (errno == EAGAIN || errno == EACCES) {
      derr << __func__ << ": failed to lock pidfile "
	   << pf_path << " because another process locked it" 
	   << "': " << cpp_strerror(errno) << dendl;
    } else {
      derr << __func__ << ": failed to lock pidfile "
	   << pf_path << "': " << cpp_strerror(errno) << dendl;
    }
    const auto lock_errno = errno;
    ::close(pf_fd);
    reset();
    return -lock_errno;
  }
  #endif
  return 0;
}

// 取得写入资格后才清空原文件，并保留描述符直到清理。
int pidfh::write()
{
  // 空句柄直接返回成功，不产生任何文件内容。
  if (!is_open())
    return 0;

  char buf[32];
  // 以十进制进程号加换行编码，写入长度不含末尾空字符。
  int len = snprintf(buf, sizeof(buf), "%d\n", getpid());
  // 截断旧内容以免短进程号后残留旧数字，失败则交上层清理。
  if (::ftruncate(pf_fd, 0) < 0) {
    int err = errno;
    derr << __func__ << ": failed to ftruncate the pid file '"
	 << pf_path << "': " << cpp_strerror(err) << dendl;
    return -err;
  }
  // 补写短写并重试被中断的写入，这里没有请求同步落盘。
  ssize_t res = safe_write(pf_fd, buf, len);
  // 写入失败可能已留下部分文本，外层仍按正常规则核对后清理。
  if (res < 0) {
    derr << __func__ << ": failed to write to pid file '"
	 << pf_path << "': " << cpp_strerror(-res) << dendl;
    return res;
  }
  return 0;
}

// 显式清理后清空全局指针，后续退出回调可再次进入。
void pidfile_remove()
{
  // 由析构执行文件核对和删除，清理结果不会向外传播。
  if (pfh != nullptr)
    delete pfh;
  pfh = nullptr;
}

// 为最终提供服务的进程登记退出清理并写入进程号。
int pidfile_write(std::string_view pid_file)
{
  // 空配置不创建句柄，也不登记退出回调。
  if (pid_file.empty()) {
    dout(0) << __func__ << ": ignore empty --pid-file" << dendl;
    return 0;
  }

  // 前台写入与后台子进程写入应只走其中一条路径。
  ceph_assert(pfh == nullptr);

  // 先分配全局句柄，使退出回调能找到当前文件。
  pfh = new pidfh();
  // 登记失败返回负的参数错误，此时尚未打开文件，已分配的句柄仍在。
  if (atexit(pidfile_remove)) {
    derr << __func__ << ": failed to set pidfile_remove function "
	 << "to run at exit." << dendl;
    return -EINVAL;
  }

  // 打开或加锁失败时销毁空句柄，并将错误交还启动流程。
  int r = pfh->open(pid_file);
  if (r != 0) {
    pidfile_remove();
    return r;
  }

  // 写入失败同样销毁句柄，此时析构还会尝试核对文件内容。
  r = pfh->write();
  if (r != 0) {
    pidfile_remove();
    return r;
  }

  // 成功后保留句柄，供显式移除或正常退出时使用。
  return 0;
}
