// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>

#ifdef __linux__
#include <linux/falloc.h>
#endif

#include "FS.h"

#include "acconfig.h"

#ifdef HAVE_LIBXFS
#include "XFS.h"
#endif

#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/mount.h>
#else
#include <sys/vfs.h>
#endif
#include "include/compat.h"

// ---------------

// 只有编入 XFS 支持且类型魔数匹配时才启用专用分配提示。
FS *FS::create(uint64_t f_type)
{
  switch (f_type) {
#ifdef HAVE_LIBXFS
  case XFS_SUPER_MAGIC:
    return new XFS;
#endif
  default:
    // 未匹配的类型仍可使用通用句柄和清零接口。
    return new FS;
  }
}

// 用已打开文件所在的文件系统选择实现，无需再按路径查找。
FS *FS::create_by_fd(int fd)
{
  struct statfs st;
  // 这里未检查查询结果，失败时没有可靠的类型魔数可供分派。
  ::fstatfs(fd, &st);
  return create(st.f_type);
}

// ---------------

// 通用实现接受提示但不修改文件属性，也不预分配空间。
int FS::set_alloc_hint(int fd, uint64_t hint)
{
  return 0;  // no-op
}

// 支持句柄时，get_handle 以空路径和 AT_EMPTY_PATH 指向 fd 本身。
// 调用前填入载荷容量，成功后只复制头部和实际载荷，保留内嵌零字节并舍弃挂载编号。
// open_handle 先拒绝不足一个头部的输入，再将声明的载荷长度与整个字符串长度比较。
// 后一检查未扣除头部，调用者仍需传入完整句柄，并用 mount_fd 指定所属文件系统。
// 两个系统调用失败时均返回负 errno，未编入句柄支持时两个接口均返回 -EOPNOTSUPP。
#ifdef HAVE_NAME_TO_HANDLE_AT
int FS::get_handle(int fd, std::string *h)
{
  char buf[sizeof(struct file_handle) + MAX_HANDLE_SZ];
  struct file_handle *fh = (struct file_handle *)buf;
  int mount_id;

  fh->handle_bytes = MAX_HANDLE_SZ;
  int r = name_to_handle_at(fd, "", fh, &mount_id, AT_EMPTY_PATH);
  if (r < 0) {
    return -errno;
  }
  *h = std::string(buf, fh->handle_bytes + sizeof(struct file_handle));
  return 0;
}

int FS::open_handle(int mount_fd, const std::string& h, int flags)
{
  if (h.length() < sizeof(struct file_handle)) {
    return -EINVAL;
  }
  struct file_handle *fh = (struct file_handle *)h.data();
  if (fh->handle_bytes > h.length()) {
    return -ERANGE;
  }
  int fd = open_by_handle_at(mount_fd, fh, flags);
  if (fd < 0)
    return -errno;
  return fd;
}

#else // HAVE_NAME_TO_HANDLE_AT

int FS::get_handle(int fd, std::string *h)
{
  return -EOPNOTSUPP;
}

int FS::open_handle(int mount_fd, const std::string& h, int flags)
{
  return -EOPNOTSUPP;
}

#endif // HAVE_NAME_TO_HANDLE_AT

// 通用复制入口尚未实现，调用者无法通过返回错误码切换到其他复制方式。
int FS::copy_file_range(int to_fd, uint64_t to_offset,
			int from_fd,
			uint64_t from_offset, uint64_t from_len)
{
  ceph_abort_msg("write me");
}

// 优先保留文件大小并打洞，无法使用打洞接口时再从指定位置写零。
int FS::zero(int fd, uint64_t offset, uint64_t length)
{
  int r;

  /*

    From the fallocate(2) man page:

       Specifying the FALLOC_FL_PUNCH_HOLE flag (available since Linux 2.6.38)
       in mode deallocates space (i.e., creates a  hole)  in  the  byte  range
       starting  at offset and continuing for len bytes.  Within the specified
       range, partial filesystem  blocks  are  zeroed,  and  whole  filesystem
       blocks  are removed from the file.  After a successful call, subsequent
       reads from this range will return zeroes.

       The FALLOC_FL_PUNCH_HOLE flag must be ORed with FALLOC_FL_KEEP_SIZE  in
       mode;  in  other words, even when punching off the end of the file, the
       file size (as reported by stat(2)) does not change.

       Not all  filesystems  support  FALLOC_FL_PUNCH_HOLE;  if  a  filesystem
       doesn't  support the operation, an error is returned.  The operation is
       supported on at least the following filesystems:

       *  XFS (since Linux 2.6.38)

       *  ext4 (since Linux 3.0)

       *  Btrfs (since Linux 3.7)

       *  tmpfs (since Linux 3.5)

   So: we only do this is PUNCH_HOLE *and* KEEP_SIZE are defined.

  */
  // 打洞成功和除 -EOPNOTSUPP 外的错误都直接返回，避免重复写入或掩盖原错误。
#if !defined(__APPLE__) && !defined(__FreeBSD__)
# ifdef CEPH_HAVE_FALLOCATE
#  ifdef FALLOC_FL_KEEP_SIZE
  // first try fallocate
  r = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, length);
  if (r < 0) {
    r = -errno;
  }
  if (r != -EOPNOTSUPP) {
    goto out;  // a real error
  }
  // if that failed (-EOPNOTSUPP), fall back to writing zeros.
#  endif
# endif
#endif

  {
    // fall back to writing zeros
    ceph::bufferlist bl;
    // 一次构造整段零数据，append_zero 的 unsigned 参数限制了可表示的字节数。
    bl.append_zero(length);
    // 后续写入依赖共享文件位置，调用者需避免其他操作在定位与写入之间移动它。
    r = ::lseek64(fd, offset, SEEK_SET);
    // 定位结果已存入 int，大偏移可能被截窄后误判为失败。
    if (r < 0) {
      // 定位失败时停止，避免在原位置写零。
      r = -errno;
      goto out;
    }
    // write_fd 会续写短写留下的部分，最终报错时不会撤销已经写入的前缀。
    r = bl.write_fd(fd);
  }

 out:
  // 返回本次文件操作的结果，此处没有同步刷盘或事务完成通知。
  return r;
}

// ---------------

