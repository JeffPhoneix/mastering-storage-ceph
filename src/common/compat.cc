// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/compat.h"
#include "include/sock_compat.h"
#include "common/safe_io.h"

#include <cstdio>
#include <sstream>

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include "acconfig.h"
#ifdef HAVE_MEMSET_S
# define __STDC_WANT_LIB_EXT1__ 1
#endif
#include <string.h>
#include <thread>
#ifndef _WIN32
#include <sys/mount.h>
#else
#include <stdlib.h>
#endif
#include <sys/param.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#if defined(__linux__) 
#include <sys/vfs.h>
#endif

// The type-value for a ZFS FS in fstatfs.
#define FS_ZFS_TYPE 0xde

// On FreeBSD, ZFS fallocate always fails since it is considered impossible to
// reserve space on a COW filesystem. posix_fallocate() returns EINVAL
// Linux in this case already emulates the reservation in glibc
// In which case it is allocated manually, and still that is not a real guarantee
// that a full buffer is allocated on disk, since it could be compressed.
// To prevent this the written buffer needs to be loaded with random data.
// 通过实际覆盖指定字节区间模拟预分配，文件位置也会随写入改变。
int manual_fallocate(int fd, off_t offset, off_t len) {
  // 从文件起点定位到目标偏移，失败时返回正的系统错误码。
  int r = lseek(fd, offset, SEEK_SET);
  if (r == -1)
    return errno;
  // 在栈上复用一块128 KiB的写入缓冲区。
  char data[1024*128];
  // TODO: compressing filesystems would require random data
  // FIPS zeroization audit 20191115: this memset is not security related.
  // 重复填充同一字节，可压缩文件系统上的物理占用可能更少。
  memset(data, 0x42, sizeof(data));
  // 按块推进相对字节偏移，长度为零时不发起写入。
  for (off_t off = 0; off < len; off += sizeof(data)) {
    // 最后一块不足缓冲区大小时只写剩余字节。
    if (off + static_cast<off_t>(sizeof(data)) > len)
      r = safe_write(fd, data, len - off);
    else
      // 完整块由安全写接口循环补足短写。
      r = safe_write(fd, data, sizeof(data));
    // 安全写接口返回负错误码，此判断只匹配负一，其他负值可能被忽略。
    if (r == -1) {
      return errno;
    }
  }
  return 0;
}

// 非 Windows 路径直接比较文件系统类型，未检查查询是否成功，Windows 固定返回假。
int on_zfs(int basedir_fd) {
  #ifndef _WIN32
  struct statfs basefs;
  (void)fstatfs(basedir_fd, &basefs);
  return (basefs.f_type == FS_ZFS_TYPE);
  #else
  return 0;
  #endif
}

// 按平台选择预分配方式，调用方以零表示成功、正错误码表示失败。
int ceph_posix_fallocate(int fd, off_t offset, off_t len) {
  // Return 0 if oke, otherwise errno > 0

// 有标准接口时仅对识别出的 ZFS 改用写入模拟，其余文件直接请求预分配。
#ifdef HAVE_POSIX_FALLOCATE
  if (on_zfs(fd)) {
    return manual_fallocate(fd, offset, len);
  } else {
    return posix_fallocate(fd, offset, len);
  }
#elif defined(__APPLE__)
  fstore_t store;
  store.fst_flags = F_ALLOCATECONTIG;
  store.fst_posmode = F_PEOFPOSMODE;
  store.fst_offset = offset;
  store.fst_length = len;

  int ret = fcntl(fd, F_PREALLOCATE, &store);
  if (ret == -1) {
    ret = errno;
  }
  return ret;
#else
  return manual_fallocate(fd, offset, len);
#endif
} 

// 创建管道时优先原子设置执行时关闭标记，只有原子接口同时接收附加标志。
int pipe_cloexec(int pipefd[2], int flags)
{
// 回退路径逐端设置标志，任一端失败都关闭两端并恢复原错误号。
#if defined(HAVE_PIPE2)
  return pipe2(pipefd, O_CLOEXEC | flags);
#else
  if (pipe(pipefd) == -1)
    return -1;

#  ifdef _WIN32
  return 0;
#  else
  /*
   * The old-fashioned, race-condition prone way that we have to fall
   * back on if pipe2 does not exist.
   */
  if (fcntl(pipefd[0], F_SETFD, FD_CLOEXEC) < 0) {
    goto fail;
  }

  if (fcntl(pipefd[1], F_SETFD, FD_CLOEXEC) < 0) {
    goto fail;
  }

  return 0;

fail:
  int save_errno = errno;
  VOID_TEMP_FAILURE_RETRY(close(pipefd[0]));
  VOID_TEMP_FAILURE_RETRY(close(pipefd[1]));
  return (errno = save_errno, -1);
#  endif
#endif
}


// 创建套接字时优先同时禁止跨执行继承，返回的新描述符归调用方。
int socket_cloexec(int domain, int type, int protocol)
{
// 非原子设置失败时关闭新套接字并保留原错误号，Windows 回退直接返回描述符。
#ifdef SOCK_CLOEXEC
  return socket(domain, type|SOCK_CLOEXEC, protocol);
#else
  int fd = socket(domain, type, protocol);
  if (fd == -1)
    return -1;

#  ifdef _WIN32
  return fd;
#  else
  if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0)
    goto fail;
  return fd;
fail:
  int save_errno = errno;
  VOID_TEMP_FAILURE_RETRY(close(fd));
  return (errno = save_errno, -1);
#  endif
#endif
}

// 成对创建本地通信端点，回退设置失败时两端一起关闭并恢复错误号。
int socketpair_cloexec(int domain, int type, int protocol, int sv[2])
{
// 缺少原子接口的 Windows 分支直接返回负的不支持错误码。
#ifdef SOCK_CLOEXEC
  return socketpair(domain, type|SOCK_CLOEXEC, protocol, sv);
#elif _WIN32
  /* TODO */
  return -ENOTSUP;
#else
  int rc = socketpair(domain, type, protocol, sv);
  if (rc == -1)
    return -1;

  #ifndef _WIN32
  if (fcntl(sv[0], F_SETFD, FD_CLOEXEC) < 0)
    goto fail;

  if (fcntl(sv[1], F_SETFD, FD_CLOEXEC) < 0)
    goto fail;
  #endif

  return 0;
fail:
  int save_errno = errno;
  VOID_TEMP_FAILURE_RETRY(close(sv[0]));
  VOID_TEMP_FAILURE_RETRY(close(sv[1]));
  return (errno = save_errno, -1);
#endif
}

// 接收连接时只给新描述符设置执行时关闭标记，监听套接字仍由调用方管理。
int accept_cloexec(int sockfd, struct sockaddr* addr, socklen_t* addrlen)
{
// 回退路径设置失败只关闭刚接收的连接，保留设置操作的错误号。
#ifdef HAVE_ACCEPT4
  return accept4(sockfd, addr, addrlen, SOCK_CLOEXEC);
#else
  int fd = accept(sockfd, addr, addrlen);
  if (fd == -1)
    return -1;

#  ifdef _WIN32
  return fd;
#  else
  if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0)
    goto fail;

  return fd;
fail:
  int save_errno = errno;
  VOID_TEMP_FAILURE_RETRY(close(fd));
  return (errno = save_errno, -1);
#  endif
#endif
}

// 此处的 FreeBSD 亲和性兼容实现直接报告成功，没有修改线程绑定。
#if defined(__FreeBSD__)
int sched_setaffinity(pid_t pid, size_t cpusetsize,
                      cpu_set_t *mask)
{
  return 0;
}
#endif

// 调用方应使用返回的错误文本指针，部分平台可能返回传入缓冲区以外的地址。
char *ceph_strerror_r(int errnum, char *buf, size_t buflen)
{
// 整数返回型接口失败时在给定字节容量内写入带错误号的替代文本。
#ifdef _WIN32
  strerror_s(buf, buflen, errnum);
  return buf;
#elif defined(STRERROR_R_CHAR_P)
  return strerror_r(errnum, buf, buflen);
#else
  if (strerror_r(errnum, buf, buflen)) {
    snprintf(buf, buflen, "Unknown error %d", errnum);
  }
  return buf;
#endif
}

// 清零长度和目标容量都以字节计，调用方须保证清零范围落在目标内。
int ceph_memzero_s(void *dest, size_t destsz, size_t count) {
// 只有标准安全接口接收目标容量并透传状态，其他分支按指定长度清零后返回零。
#ifdef HAVE_MEMSET_S
    return memset_s(dest, destsz, 0, count);
#elif defined(_WIN32)
    SecureZeroMemory(dest, count);
#else
    explicit_bzero(dest, count);
#endif
    return 0;
}

// Windows 兼容层用系统句柄实现文件操作，所有者变更接口仅报告成功。
// 对齐分配通过输出指针交付内存，失败返回错误号，时间解析失败返回空指针。
// 管道使用64 KiB缓冲并禁止继承，随机数兼容接口复用运行库生成器。
// 文件刷新先转换句柄，转换或刷新失败均返回负一。
// 定位读写把字节偏移拆成高低两部分，成功返回实际字节数，读到文件末尾允许返回零。
// 向量读写按段累加实际字节数，短传输即停止，出错则直接返回该段的负值。
// 启动时先按需安排线程局部存储槽，再初始化网络库，初始化失败直接退出。
// 回环套接字配对通过临时监听端连接和接收，失败清理后恢复网络错误号。
// 地址占用时每轮等待两秒，配对最多尝试十五次，其他错误直接结束。
// 环境变量已有值且禁止覆盖时直接成功，用户和组标识兼容接口固定返回零。
// 两个平台分支都以字节为单位返回系统页大小。
#ifdef _WIN32

#include <iomanip>
#include <ctime>

// chown is not available on Windows. Plus, changing file owners is not
// a common practice on Windows.
int chown(const char *path, uid_t owner, gid_t group) {
  return 0;
}

int fchown(int fd, uid_t owner, gid_t group) {
  return 0;
}

int lchown(const char *path, uid_t owner, gid_t group) {
  return 0;
}

int posix_memalign(void **memptr, size_t alignment, size_t size) {
  *memptr = _aligned_malloc(size, alignment);
  return *memptr ? 0 : errno;
}

char *strptime(const char *s, const char *format, struct tm *tm) {
  std::istringstream input(s);
  input.imbue(std::locale(setlocale(LC_ALL, nullptr)));
  input >> std::get_time(tm, format);
  if (input.fail()) {
    return nullptr;
  }
  return (char*)(s + input.tellg());
}

int pipe(int pipefd[2]) {
  // We'll use the same pipe size as Linux (64kb).
  return _pipe(pipefd, 0x10000, O_NOINHERIT);
}

// lrand48 is not available on Windows. We'll generate a pseudo-random
// value in the 0 - 2^31 range by calling rand twice.
long int lrand48(void) {
  long int val;
  val = (long int) rand();
  val <<= 16;
  val += (long int) rand();
  return val;
}

int random() {
  return rand();
}

int fsync(int fd) {
  HANDLE handle = (HANDLE*)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE)
    return -1;
  if (!FlushFileBuffers(handle))
    return -1;
  return 0;
}

ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset) {
  DWORD bytes_written = 0;

  HANDLE handle = (HANDLE*)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE)
    return -1;

  OVERLAPPED overlapped = { 0 };
  ULARGE_INTEGER offsetUnion;
  offsetUnion.QuadPart = offset;

  overlapped.Offset = offsetUnion.LowPart;
  overlapped.OffsetHigh = offsetUnion.HighPart;

  if (!WriteFile(handle, buf, count, &bytes_written, &overlapped))
    // we may consider mapping error codes, although that may
    // not be exhaustive.
    return -1;

  return bytes_written;
}

ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
  DWORD bytes_read = 0;

  HANDLE handle = (HANDLE*)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE)
    return -1;

  OVERLAPPED overlapped = { 0 };
  ULARGE_INTEGER offsetUnion;
  offsetUnion.QuadPart = offset;

  overlapped.Offset = offsetUnion.LowPart;
  overlapped.OffsetHigh = offsetUnion.HighPart;

  if (!ReadFile(handle, buf, count, &bytes_read, &overlapped)) {
    if (GetLastError() != ERROR_HANDLE_EOF)
      return -1;
  }

  return bytes_read;
}

ssize_t preadv(int fd, const struct iovec *iov, int iov_cnt) {
  ssize_t read = 0;

  for (int i = 0; i < iov_cnt; i++) {
    int r = ::read(fd, iov[i].iov_base, iov[i].iov_len);
    if (r < 0)
      return r;
    read += r;
    if ((unsigned)r < iov[i].iov_len)
      break;
  }

  return read;
}

ssize_t writev(int fd, const struct iovec *iov, int iov_cnt) {
  ssize_t written = 0;

  for (int i = 0; i < iov_cnt; i++) {
    int r = ::write(fd, iov[i].iov_base, iov[i].iov_len);
    if (r < 0)
      return r;
    written += r;
    if ((unsigned)r < iov[i].iov_len)
      break;
  }

  return written;
}

int &alloc_tls() {
  static __thread int tlsvar;
  tlsvar++;
  return tlsvar;
}

void apply_tls_workaround() {
  // Workaround for the following Mingw bugs:
  // https://sourceforge.net/p/mingw-w64/bugs/727/
  // https://sourceforge.net/p/mingw-w64/bugs/527/
  // https://sourceforge.net/p/mingw-w64/bugs/445/
  // https://gcc.gnu.org/bugzilla/attachment.cgi?id=41382
  pthread_key_t key;
  pthread_key_create(&key, nullptr);
  // Use a TLS slot for emutls
  alloc_tls();
  // Free up a slot that can now be used for c++ destructors
  pthread_key_delete(key);
}

CEPH_CONSTRUCTOR(ceph_windows_init) {
  // This will run at startup time before invoking main().
  WSADATA wsaData;
  int error;

  #ifdef __MINGW32__
  apply_tls_workaround();
  #endif

  error = WSAStartup(MAKEWORD(2, 2), &wsaData);
  if (error != 0) {
    fprintf(stderr, "WSAStartup failed: %d", WSAGetLastError());
    exit(error);
  }
}

int _win_socketpair(int socks[2])
{
  union {
     struct sockaddr_in inaddr;
     struct sockaddr addr;
  } a;
  SOCKET listener;
  int e;
  socklen_t addrlen = sizeof(a.inaddr);
  int reuse = 1;

  if (socks == 0) {
    WSASetLastError(WSAEINVAL);
    return -1;
  }

  listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (listener == INVALID_SOCKET) {
    return -1;
  }

  memset(&a, 0, sizeof(a));
  a.inaddr.sin_family = AF_INET;
  a.inaddr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.inaddr.sin_port = 0;

  socks[0] = socks[1] = -1;
  SOCKET s[2] = { INVALID_SOCKET, INVALID_SOCKET };

  do {
    if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR,
           (char*) &reuse, (socklen_t) sizeof(reuse)) == -1)
      break;
    if (bind(listener, &a.addr, sizeof(a.inaddr)) == SOCKET_ERROR)
      break;
    if (getsockname(listener, &a.addr, &addrlen) == SOCKET_ERROR)
      break;
    if (listen(listener, 1) == SOCKET_ERROR)
      break;
    s[0] = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s[0] == INVALID_SOCKET)
      break;
    if (connect(s[0], &a.addr, sizeof(a.inaddr)) == SOCKET_ERROR)
      break;
    s[1] = accept(listener, NULL, NULL);
    if (s[1] == INVALID_SOCKET)
      break;

    closesocket(listener);

    // The Windows socket API is mostly compatible with the Berkeley
    // API, with a few exceptions. The Windows socket functions use
    // SOCKET instead of int. The issue is that on x64 systems,
    // SOCKET uses 64b while int uses 32b. There's been much debate
    // whether casting a Windows socket to an int is safe or not.
    // Worth noting that Windows kernel objects use 32b. For now,
    // we're just adding a check.
    //
    // Ideally, we should update ceph to use the right type but this
    // can be quite difficult, especially considering that there are
    // a significant number of functions that accept both sockets and
    // file descriptors.
    if (s[0] >> 32 || s[1] >> 32) {
      WSASetLastError(WSAENAMETOOLONG);
      break;
    }

    socks[0] = s[0];
    socks[1] = s[1];

    return 0;

  } while (0);

  e = WSAGetLastError();
  closesocket(listener);
  closesocket(s[0]);
  closesocket(s[1]);
  WSASetLastError(e);
  return -1;
}

int win_socketpair(int socks[2]) {
  int r = 0;
  for (int i = 0; i < 15; i++) {
    r = _win_socketpair(socks);
    if (r && WSAGetLastError() == WSAEADDRINUSE) {
      sleep(2);
      continue;
    }
    else {
      break;
    }
  }
  return r;
}

unsigned get_page_size() {
  SYSTEM_INFO system_info;
  GetSystemInfo(&system_info);
  return system_info.dwPageSize;
}

int setenv(const char *name, const char *value, int overwrite) {
  if (!overwrite && getenv(name)) {
    return 0;
  }
  return _putenv_s(name, value);
}

int geteuid()
{
  return 0;
}

int getegid()
{
  return 0;
}

int getuid()
{
  return 0;
}

int getgid()
{
  return 0;
}

#else

unsigned get_page_size() {
  return sysconf(_SC_PAGESIZE);
}

#endif /* _WIN32 */


// 每个线程单独缓存名称，零初始化使首字节可表示尚无缓存。
static thread_local char cached_thread_name[256]{};

// 先记录当前线程请求的名称，再尝试调用平台命名接口。
int ceph_pthread_setname(char const* name)
{
  // 最多保存二百五十五字节，末字节保留初始零值，即使系统设置失败也不回滚。
  strncpy(cached_thread_name, name, sizeof cached_thread_name - 1);
// 不支持原生命名的分支仍返回成功，此时只能从本地缓存读回名称。
#if defined(_WIN32) && defined(__clang__) && \
    !defined(_LIBCPP_HAS_THREAD_API_PTHREAD)
  // In this case, llvm doesn't use the pthread api for std::thread.
  // We cannot use native_handle() with the pthread api, nor can we pass
  // it to Windows API functions.
  return 0;
#elif defined(HAVE_PTHREAD_SETNAME_NP)
  #if defined(__APPLE__)
      return pthread_setname_np(name);
  #else
      return pthread_setname_np(pthread_self(), name);
  #endif
#elif defined(HAVE_PTHREAD_SET_NAME_NP)
  pthread_set_name_np(pthread_self(), name);          \
  return 0;
#else
  return 0;
#endif
}

// 获取当前线程名称，调用方应提供至少一个字节以容纳结束符。
int ceph_pthread_getname(char* name, size_t len)
{
  // 缓存非空时优先返回本线程保存的名称，不再查询系统。
  if (cached_thread_name[0]) {
    // 命中缓存且容量为零时跳过写入并返回成功。
    if (len > 0) {
      strncpy(name, cached_thread_name, len);
      // 源名称过长时强制在目标缓冲区末尾截断。
      name[len-1] = 0;
    }
    return 0;
  } else {
// 系统查询成功后缓存并复制名称，该分支直接写末字节，失败则透传错误码。
#if defined(_WIN32) && defined(__clang__) && \
    !defined(_LIBCPP_HAS_THREAD_API_PTHREAD)
    if (len > 0) {
      strcpy(name, "");
    }
    return 0;
#elif defined(HAVE_PTHREAD_GETNAME_NP) || defined(HAVE_PTHREAD_GET_NAME_NP)
#  if defined(HAVE_PTHREAD_GETNAME_NP)
    int rc = pthread_getname_np(pthread_self(), cached_thread_name, sizeof cached_thread_name);
#  else
    int rc = pthread_get_name_np(pthread_self(), cached_thread_name, sizeof cached_thread_name);
#  endif
    if (rc == 0) {
      strncpy(name, cached_thread_name, len);
      name[len-1] = 0;
      return 0;
    } else {
      return rc;
    }
#else
    if (len > 0) {
      strcpy(name, "");
    }
    return 0;
#endif
  }
}
