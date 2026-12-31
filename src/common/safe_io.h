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

#ifndef CEPH_SAFE_IO
#define CEPH_SAFE_IO

#include "common/compiler_extensions.h"
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

  /*
   * Safe functions wrapping the raw read() and write() libc functions.
   * These retry on EINTR, and on error return -errno instead of returning
   * -1 and setting errno).
   *
   * On Windows, only recv/send work with sockets.
   */
  // 从当前文件位置最多读取 count 字节，遇到文件末尾返回已读数，描述符仍由调用者持有。
  ssize_t safe_read(int fd, void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 循环写完 count 字节返回零，负错误码不表示此前写入的字节已撤回。
  ssize_t safe_write(int fd, const void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 接收到流结束时可返回短计数，Windows 套接字还会重试暂时不可用的操作。
  ssize_t safe_recv(int fd, void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 发送完缓冲区返回零，接收端是否已消费数据需由上层协议确认。
  ssize_t safe_send(int fd, const void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 从指定字节偏移开始读取，返回实际字节数，短读后从相应偏移继续。
  ssize_t safe_pread(int fd, void *buf, size_t count, off_t offset)
      WARN_UNUSED_RESULT;
  // 从指定字节偏移开始写完缓冲区，成功返回零，调用者仍负责同步和关闭。
  ssize_t safe_pwrite(int fd, const void *buf, size_t count, off_t offset)
      WARN_UNUSED_RESULT;
  // 启用 splice 时由内核按两端偏移和标志搬运，偏移指针为空时使用相应描述符的当前位置。
  // 普通搬运遇到暂时不可用会返回累计字节数，严格版本将不足 len 字节映射为负的 EDOM。
#ifdef CEPH_HAVE_SPLICE
  /*
   * Similar to the above (non-exact version) and below (exact version).
   * See splice(2) for parameter descriptions.
   */
  ssize_t safe_splice(int fd_in, off_t *off_in, int fd_out, off_t *off_out,
		      size_t len, unsigned int flags)
    WARN_UNUSED_RESULT;
  ssize_t safe_splice_exact(int fd_in, off_t *off_in, int fd_out,
			    off_t *off_out, size_t len, unsigned int flags)
    WARN_UNUSED_RESULT;
#endif

  /*
   * Same as the above functions, but return -EDOM unless exactly the requested
   * number of bytes can be read.
   */
  // 读满固定长度才返回零，提前到达文件末尾返回负的 EDOM，底层错误原样传递。
  ssize_t safe_read_exact(int fd, void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 适合定长消息字段，流提前结束时缓冲区可能已经收到部分数据。
  ssize_t safe_recv_exact(int fd, void *buf, size_t count)
      WARN_UNUSED_RESULT;
  // 指定偏移处必须读满 count 字节，返回零表示完整，负值表示失败。
  ssize_t safe_pread_exact(int fd, void *buf, size_t count, off_t offset)
      WARN_UNUSED_RESULT;


  /*
   * Safe functions to read and write an entire file.
   */
  // 在 base 目录下以固定临时名写入 vallen 字节再替换目标，同名写入需由调用方协调。
  // mode 用于创建临时文件，返回负值时目标也可能已替换但目录同步未完成。
  int safe_write_file(const char *base, const char *file,
		      const char *val, size_t vallen,
		      unsigned mode);
  // 读取 base 下指定文件的至多 vallen 字节，按返回长度消费，缓冲区不自动补零。
  int safe_read_file(const char *base, const char *file,
		     char *val, size_t vallen);

#ifdef __cplusplus
}
#endif

#endif
