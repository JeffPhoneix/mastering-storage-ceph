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

#include "common/safe_io.h"
#include "include/compat.h"

#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/socket.h>

// 从调用者的描述符顺序读取，直到读满请求的字节数、遇到文件末尾或发生不可重试的错误。
ssize_t safe_read(int fd, void *buf, size_t count)
{
	// 记录已放入缓冲区的字节数，零长度请求直接返回零。
	size_t cnt = 0;

	// 短读后继续填充剩余空间，单次读到部分字节不代表文件结束。
	while (cnt < count) {
		// 缓冲指针已随前几轮前移，本轮只请求尚缺的字节。
		ssize_t r = read(fd, buf, count - cnt);
		if (r <= 0) {
			// 返回零表示到达末尾，保留此前各轮累计的有效长度。
			if (r == 0) {
				// EOF
				return cnt;
			}
			// 被信号打断且本轮未交付字节时，按原位置和剩余长度重试。
			if (errno == EINTR)
				continue;
			// 其他错误覆盖累计计数，已经填入的缓冲区前缀不会撤销。
			return -errno;
		}
		// 按实际读取量同时推进计数和字节指针，防止下一轮覆盖已读数据。
		cnt += r;
		buf = (char *)buf + r;
	}
	return cnt;
}

// Windows 的 safe_recv 用套接字接口逐段接收，流结束返回累计长度，套接字错误先转换为本地错误码。
// 该分支对 EAGAIN 和 EINTR 都原地重试，其他平台复用 safe_read，只对 EINTR 重试。
#ifdef _WIN32
// "read" doesn't work with Windows sockets.
ssize_t safe_recv(int fd, void *buf, size_t count)
{
  size_t cnt = 0;

  while (cnt < count) {
    ssize_t r = recv(fd, (SOCKOPT_VAL_TYPE)buf, count - cnt, 0);
    if (r <= 0) {
      if (r == 0) {
        // EOF
        return cnt;
      }
      int err = ceph_sock_errno();
      if (err == EAGAIN || err == EINTR) {
        continue;
      }
      return -err;
    }
    cnt += r;
    buf = (char *)buf + r;
  }
  return cnt;
}
#else
ssize_t safe_recv(int fd, void *buf, size_t count)
{
  // We'll use "safe_read" so that this can work with any type of
  // file descriptor.
  return safe_read(fd, buf, count);
}
#endif /* _WIN32 */

// 将顺序读取的字节计数转换成定长记录的完成状态。
ssize_t safe_read_exact(int fd, void *buf, size_t count)
{
        // 由普通读取循环消化短读和信号中断。
        ssize_t ret = safe_read(fd, buf, count);
	// 先保留底层负错误码，避免转成无符号长度后误报记录不完整。
	if (ret < 0)
		return ret;
	// 提前结束时已读前缀仍留在缓冲区，调用者不能按完整记录解析。
	if ((size_t)ret != count)
		return -EDOM;
	// 完整读取以零表示成功，包括请求零字节的情况。
	return 0;
}

// 要求接收完整字段，流提前关闭时拒绝把半个字段交给上层解析。
ssize_t safe_recv_exact(int fd, void *buf, size_t count)
{
        // 由平台对应的接收实现决定哪些错误可以重试。
        ssize_t ret = safe_recv(fd, buf, count);
  // 接收错误直接上送，保留与正常流结束的区别。
  if (ret < 0)
    return ret;
  // 非负短计数说明仍缺字节，已消费的流数据不会自动退回。
  if ((size_t)ret != count)
    return -EDOM;
  // 返回零时调用者才可使用整个字段。
  return 0;
}

// 从源缓冲区顺序写到描述符，全部交给底层后返回零。
ssize_t safe_write(int fd, const void *buf, size_t count)
{
	// count 表示尚待写出的字节数，循环依赖非空写入取得进展或报错。
	while (count > 0) {
		// 每次只提交前几轮尚未写出的后缀。
		ssize_t r = write(fd, buf, count);
		if (r < 0) {
			// 本次写入被中断时保持原指针和剩余长度重试。
			if (errno == EINTR)
				continue;
			// 返回首个不可重试的错误，此前写入的前缀可能已对外可见。
			return -errno;
		}
		// 短写时同步扣减剩余字节并移过已写前缀，避免重复写入。
		count -= r;
		buf = (char *)buf + r;
	}
	// 写完只说明系统调用已接受数据，持久化由上层另行同步。
	return 0;
}

// Windows 的 safe_send 按实际发送字节数推进缓冲区，转换套接字错误后重试 EINTR 和 EAGAIN。
// 其他平台委托 safe_write，暂时不可写会直接返回负错误码。
#ifdef _WIN32
ssize_t safe_send(int fd, const void *buf, size_t count)
{
  while (count > 0) {
    ssize_t r = send(fd, (SOCKOPT_VAL_TYPE)buf, count, 0);
    if (r < 0) {
      int err = ceph_sock_errno();
      if (err == EINTR || err == EAGAIN) {
        continue;
      }
      return -err;
    }
    count -= r;
    buf = (char *)buf + r;
  }
  return 0;
}
#else
ssize_t safe_send(int fd, const void *buf, size_t count)
{
  return safe_write(fd, buf, count);
}
#endif /* _WIN32 */

// 按显式文件偏移读取，让每轮定位独立于描述符的顺序读写位置。
ssize_t safe_pread(int fd, void *buf, size_t count, off_t offset)
{
	// 用累计字节数同时定位文件区间和目标缓冲区中的下一字节。
	size_t cnt = 0;
	char *b = (char*)buf;

	// 持续读取指定区间，前几轮短读不会改变原始基准偏移。
	while (cnt < count) {
		// 文件和内存都跳过已完成的前缀，只读取剩余字节。
		ssize_t r = pread(fd, b + cnt, count - cnt, offset + cnt);
		if (r <= 0) {
			// 到达文件末尾时按实际取得的长度返回。
			if (r == 0) {
				// EOF
				return cnt;
			}
			// 信号中断时计数未变，可在相同偏移重新读取。
			if (errno == EINTR)
				continue;
			// 定位或读取失败时直接报告错误，已填充字节仍留在调用方缓冲区。
			return -errno;
		}

		// 只有正的读取结果才推进下一次定位。
		cnt += r;
	}
	return cnt;
}

// 检查指定偏移处的整个字节区间是否都能读出。
ssize_t safe_pread_exact(int fd, void *buf, size_t count, off_t offset)
{
	// 让定位读取循环负责跨多次系统调用拼满目标缓冲区。
	ssize_t ret = safe_pread(fd, buf, count, offset);
	// 先传递底层错误，保留失败原因。
	if (ret < 0)
		return ret;
	// 文件在请求区间结束前已读尽时报告长度不足。
	if ((size_t)ret != count)
		return -EDOM;
	// 成功状态为零，调用者已知有效长度就是 count。
	return 0;
}

// 按指定字节偏移写入，短写后从已完成区间的末端继续。
ssize_t safe_pwrite(int fd, const void *buf, size_t count, off_t offset)
{
	// 只要仍有数据就继续提交，非空请求若持续返回零则无法推进。
	while (count > 0) {
		// 本轮偏移对应缓冲区当前首字节。
		ssize_t r = pwrite(fd, buf, count, offset);
		if (r < 0) {
			// 被中断时尚未更新偏移和长度，重试同一段即可。
			if (errno == EINTR)
				continue;
			// 后续失败不会回滚先前已写入的文件区间。
			return -errno;
		}
		// 剩余量和源指针按实际写入量同步调整。
		count -= r;
		buf = (char *)buf + r;
		// 文件偏移也要前移相同字节数，避免短写后覆盖上一段。
		offset += r;
	}
	// 全部写入后返回零，此处没有同步文件或关闭描述符。
	return 0;
}

// safe_splice 将两端偏移指针和标志直接传给内核，每轮仅搬运剩余字节，偏移由系统调用更新。
// 遇到 EINTR 重试，遇到 EOF 或 EAGAIN 返回累计量，其他错误直接返回负错误码。
// safe_splice_exact 保留底层错误，传输完整返回零，因 EAGAIN 提前停止也会返回负的 EDOM。
#ifdef CEPH_HAVE_SPLICE
ssize_t safe_splice(int fd_in, off_t *off_in, int fd_out, off_t *off_out,
		    size_t len, unsigned int flags)
{
  size_t cnt = 0;

  while (cnt < len) {
    ssize_t r = splice(fd_in, off_in, fd_out, off_out, len - cnt, flags);
    if (r <= 0) {
      if (r == 0) {
	// EOF
	return cnt;
      }
      if (errno == EINTR)
	continue;
      if (errno == EAGAIN)
	break;
      return -errno;
    }
    cnt += r;
  }
  return cnt;
}

ssize_t safe_splice_exact(int fd_in, off_t *off_in, int fd_out,
			  off_t *off_out, size_t len, unsigned int flags)
{
  ssize_t ret = safe_splice(fd_in, off_in, fd_out, off_out, len, flags);
  if (ret < 0)
    return ret;
  if ((size_t)ret != len)
    return -EDOM;
  return 0;
}
#endif

// 先写同目录临时文件并同步，再替换元数据文件并同步目录项。
int safe_write_file(const char *base, const char *file,
		    const char *val, size_t vallen,
		    unsigned mode)
{
  int ret;
  // 两个路径缓冲区各有固定容量，调用方应为临时名后缀和终止符留出空间。
  char fn[PATH_MAX];
  char tmp[PATH_MAX];
  int fd;

  // does the file already have correct content?
  // 只探读旧文件的前八十字节，避免为常见的小元数据重复写盘。
  char oldval[80];
  // 读取失败也会继续尝试写入，例如首次创建时目标尚不存在。
  ret = safe_read_file(base, file, oldval, sizeof(oldval));
  // 长度相同才比较内容，恰好读满八十字节时无法排除旧文件还有后缀。
  if (ret == (int)vallen && memcmp(oldval, val, vallen) == 0)
    return 0;  // yes.

  // 分别生成目标和临时路径，这里没有检查格式化结果是否被截断。
  snprintf(fn, sizeof(fn), "%s/%s", base, file);
  snprintf(tmp, sizeof(tmp), "%s/%s.tmp", base, file);
  // 固定临时名会被截断重写，同名并发写入没有独立的临时空间。
  fd = open(tmp, O_WRONLY|O_CREAT|O_TRUNC|O_BINARY, mode);
  // 打开失败时尚未取得描述符，直接报告创建阶段的错误。
  if (fd < 0) {
    ret = errno;
    return -ret;
  }
  // 必须写完全部字节才能进入同步和替换阶段。
  ret = safe_write(fd, val, vallen);
  // 写入失败只关闭描述符并保留写错误，此分支可能留下部分写入的临时文件。
  if (ret) {
    VOID_TEMP_FAILURE_RETRY(close(fd));
    return ret;
  }

  // 在更换目标名称前先要求临时文件内容完成同步。
  ret = fsync(fd);
  // 关闭操作可能改变 errno，先保存同步失败的原因。
  if (ret < 0) ret = -errno;
  // 关闭时按宏重试中断，忽略关闭结果以保留前一步状态。
  VOID_TEMP_FAILURE_RETRY(close(fd));
  // 内容同步失败时放弃替换，尝试清理临时名并返回原错误。
  if (ret < 0) {
    unlink(tmp);
    return ret;
  }
  // 改名成功后通过目标名称即可看到新文件，目录项尚待同步。
  ret = rename(tmp, fn);
  // 改名失败先记录错误，再尝试删除尚未发布的临时文件。
  if (ret < 0) {
    ret = -errno;
    unlink(tmp);
    return ret;
  }

  // 重新打开父目录，为刚才的名称替换执行目录同步。
  fd = open(base, O_RDONLY|O_BINARY);
  // 此时目标已经替换，打开目录失败也不会回滚改名。
  if (fd < 0) {
    ret = -errno;
    return ret;
  }
  // 目录同步结果决定本次替换能否报告同步成功。
  ret = fsync(fd);
  // 在释放目录描述符前保存错误，避免关闭操作覆盖原因。
  if (ret < 0) ret = -errno;
  VOID_TEMP_FAILURE_RETRY(close(fd));

  // 即使这里报告失败，新内容也可能已可见，重试可能命中开头的内容比较。
  return ret;
}

// 将文件内容读入调用者提供的有限缓冲区，自行关闭本次打开的描述符。
int safe_read_file(const char *base, const char *file,
		   char *val, size_t vallen)
{
  char fn[PATH_MAX];
  int fd, len;

  // 拼接目录和文件名，路径需连同终止符一起放入固定缓冲区。
  snprintf(fn, sizeof(fn), "%s/%s", base, file);
  // 以二进制方式只读打开，保留原始字节供上层按长度比较。
  fd = open(fn, O_RDONLY|O_BINARY);
  // 打开失败没有描述符需要回收，直接返回负错误码。
  if (fd < 0) {
    return -errno;
  }
  // 最多读取给定容量，读满并不能证明已到文件末尾。
  len = safe_read(fd, val, vallen);
  // 读取失败仍须关闭文件，返回已保存的读错误。
  if (len < 0) {
    VOID_TEMP_FAILURE_RETRY(close(fd));
    return len;
  }
  // close sometimes returns errors, but only after write()
  // 成功和短读都在返回前关闭描述符，关闭结果不替换字节数。
  VOID_TEMP_FAILURE_RETRY(close(fd));

  // 返回实际长度，不追加字符串终止符，尾部空白由元数据读取方自行裁去。
  return len;
}
