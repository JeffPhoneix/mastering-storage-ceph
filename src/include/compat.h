/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 Stanislav Sedov <stas@FreeBSD.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_COMPAT_H
#define CEPH_COMPAT_H

#include "acconfig.h"
#include <sys/types.h>
#include <errno.h>
#include <stdlib.h>
#include <unistd.h>

// Linux 直接使用原有的进程文件系统路径，FreeBSD 分支在路径前补兼容目录。
#if defined(__linux__)
#define PROCPREFIX
#endif

#include <fcntl.h>
// KernelDevice 请求非阻塞写锁，缺少 F_OFD_SETLK 时退回进程级记录锁，关闭同一文件的其他描述符也可能释放锁。
#ifndef F_OFD_SETLK
#define F_OFD_SETLK F_SETLK 
#endif 

#include <sys/stat.h>

// Windows 的文件接口适配在此引入，后面的套接字适配另有独立入口。
#ifdef _WIN32
#include "include/win32/fs_compat.h"
#endif

// 访问权限掩码只含属主、属组和其他用户的读写执行位。
#ifndef ACCESSPERMS
#define ACCESSPERMS (S_IRWXU|S_IRWXG|S_IRWXO)
#endif

// 保留完整权限时还要带上设置身份位和粘滞位。
#ifndef ALLPERMS
#define ALLPERMS (S_ISUID|S_ISGID|S_ISVTX|S_IRWXU|S_IRWXG|S_IRWXO)
#endif

// FreeBSD 缺少分批发送提示时忽略该标志，缺少数据同步标志时改用完整同步。
// 线程亲和性接口沿用本机处理器集合，掩码大小按字节传入。
#if defined(__FreeBSD__)

// FreeBSD supports Linux procfs with its compatibility module
// And all compatibility stuff is standard mounted on this 
#define PROCPREFIX "/compat/linux"

#ifndef MSG_MORE
#define MSG_MORE 0
#endif

#ifndef O_DSYNC
#define O_DSYNC O_SYNC
#endif

/* And include the extra required include file */
#include <pthread_np.h>

#include <sys/param.h>
#include <sys/cpuset.h>
#define cpu_set_t cpuset_t
int sched_setaffinity(pid_t pid, size_t cpusetsize,
                      cpu_set_t *mask);

#endif /* __FreeBSD__ */

// 苹果平台只在此声明处理器集合类型，使用指针无需知道布局。
#if defined(__APPLE__)
struct cpu_set_t;
#endif

// 苹果和 FreeBSD 将扩展属性不存在统一映射为 ENOATTR，便于上层识别缺项。
// 粗粒度时钟优先取对应的快速时钟，回退时仍区分单调时间与实时时间。
// 缺失的错误号和仅创建扩展属性的标志在这一分支补齐。
#if defined(__APPLE__) || defined(__FreeBSD__)
/* Make sure that ENODATA is defined in the correct way */
#ifdef ENODATA
#if (ENODATA == 9919)
// #warning ENODATA already defined to be 9919, redefining to fix
// Silencing this warning because it fires at all files where compat.h
// is included after boost files.
//
// This value stems from the definition in the boost library
// And when this case occurs it is due to the fact that boost files
// are included before this file. Redefinition might not help in this
// case since already parsed code has evaluated to the wrong value.
// This would warrrant for d definition that would actually be evaluated
// at the location of usage and report a possible conflict.
// This is left up to a future improvement
#elif (ENODATA != 87)
// #warning ENODATA already defined to a value different from 87 (ENOATRR), refining to fix
#endif
#undef ENODATA
#endif
#define ENODATA ENOATTR

// Fix clock accuracy
#if !defined(CLOCK_MONOTONIC_COARSE)
#if defined(CLOCK_MONOTONIC_FAST)
#define CLOCK_MONOTONIC_COARSE CLOCK_MONOTONIC_FAST
#else
#define CLOCK_MONOTONIC_COARSE CLOCK_MONOTONIC
#endif
#endif
#if !defined(CLOCK_REALTIME_COARSE)
#if defined(CLOCK_REALTIME_FAST)
#define CLOCK_REALTIME_COARSE CLOCK_REALTIME_FAST
#else
#define CLOCK_REALTIME_COARSE CLOCK_REALTIME
#endif
#endif

/* get PATH_MAX */
#include <limits.h>

#ifndef EUCLEAN
#define EUCLEAN 117
#endif
#ifndef EREMOTEIO
#define EREMOTEIO 121
#endif
#ifndef EKEYREJECTED
#define EKEYREJECTED 129
#endif
#ifndef XATTR_CREATE
#define XATTR_CREATE 1
#endif

#endif /* __APPLE__ */

// 主机名上限优先沿用系统常量，两种名称都缺失时取 255。
#ifndef HOST_NAME_MAX
#ifdef MAXHOSTNAMELEN 
#define HOST_NAME_MAX MAXHOSTNAMELEN 
#else
#define HOST_NAME_MAX 255
#endif
#endif /* HOST_NAME_MAX */

// 缺少大文件或同步标志时用零占位，不能据此认定系统执行了同步写。
/* O_LARGEFILE and O_RSYNC are not defined/required on OSX/FreeBSD */
#ifndef O_LARGEFILE
#define O_LARGEFILE 0
#endif
#ifndef O_SYNC
#define O_SYNC 0
#endif
#ifndef O_RSYNC
#define O_RSYNC O_SYNC
#endif

// 缺少重启错误码时把它映射为中断错误，调用方无法再区分两者。
/* Could be relevant for other platforms */
#ifndef ERESTART
#define ERESTART EINTR
#endif

// 只在返回负一且 errno 为 EINTR 时重新求值，部分读写的正返回值仍交给调用方。
#ifndef TEMP_FAILURE_RETRY
#define TEMP_FAILURE_RETRY(expression) ({     \
  __typeof(expression) __result;              \
  do {                                        \
    __result = (expression);                  \
  } while (__result == -1 && errno == EINTR); \
  __result; })
#endif

// 丢弃最终结果的版本仍会重试中断，适用于无需上报返回值的清理调用。
#ifdef __cplusplus
# define VOID_TEMP_FAILURE_RETRY(expression) \
   static_cast<void>(TEMP_FAILURE_RETRY(expression))
#else
# define VOID_TEMP_FAILURE_RETRY(expression) \
   do { (void)TEMP_FAILURE_RETRY(expression); } while (0)
#endif

// FreeBSD 和苹果平台沿用本机文件偏移接口，偏移量和定位基准原样传入。
#if defined(__FreeBSD__) || defined(__APPLE__)
#define lseek64(fd, offset, whence) lseek(fd, offset, whence)
#endif

#if defined(__sun) || defined(_AIX)
#define LOG_AUTHPRIV    (10<<3)
#define LOG_FTP         (11<<3)
#define __STRING(x)     "x"
#endif

// 从文件模式的类型位提取目录项类型，屏蔽低位权限信息。
#if defined(__sun) || defined(_AIX) || defined(_WIN32)
#define IFTODT(mode)   (((mode) & 0170000) >> 12)
#endif

// AIX 用本机非阻塞标志表达单次消息操作不等待。
#if defined(_AIX)
#define MSG_DONTWAIT MSG_NONBLOCK
#endif

// 不支持向指定线程发信号时直接返回负 ENOTSUP，目标线程不会收到信号。
#define pthread_kill_unsupported_helper(thread, signal) ({ \
  int __i = -ENOTSUP;                                      \
  __i; })

// Windows 上使用非 pthread 线程后端的 Clang 构建不能把原生句柄传给 pthread_kill。
#if defined(_WIN32) && defined(__clang__) && \
    !defined(_LIBCPP_HAS_THREAD_API_PTHREAD)
  #define ceph_pthread_kill pthread_kill_unsupported_helper
#else
  #define ceph_pthread_kill pthread_kill
#endif

// 从指定字节偏移预分配 len 字节，BlueStore 将正错误号取负后上报，手工回退路径会实际写入文件。
int ceph_posix_fallocate(int fd, off_t offset, off_t len);

#ifdef __cplusplus
extern "C" {
#endif

// 读取当前线程名称时优先使用线程本地缓存，缓冲长度须为终止符留出空间。
int ceph_pthread_getname(char* name, size_t size);
// 先缓存当前线程的名称再尝试设置系统线程名，缓存命中不能证明系统调用成功。
int ceph_pthread_setname(const char* name);

// 返回读写两端，只有 pipe2 路径同时应用附加标志，逐端设置关闭标志失败时关闭两端并恢复 errno。
int pipe_cloexec(int pipefd[2], int flags);
// 使用返回指针读取错误文本，某些平台返回的地址可能不同于传入的缓冲区。
char *ceph_strerror_r(int errnum, char *buf, size_t buflen);
// 返回系统内存页的字节数，供调用方计算对齐边界。
unsigned get_page_size();

// 清除敏感缓冲中的 count 字节，调用者须确保不超过 destsz，部分平台只使用 count。
int ceph_memzero_s(void *dest, size_t destsz, size_t count);

#ifdef __cplusplus
}
#endif

// Windows 的处理器集合用一个机器字容纳位图，向量缓冲项则分别记录借用地址和字节数。
// Windows 的 writev 逐项累计字节数，短写即停止，后续项失败时即使前面已有进展也返回负值。
// 定位读写把字节偏移拆成高低两部分，读到文件末尾可返回零，刷盘另由 fsync 请求。
// Windows 事件循环用回环套接字对传递唤醒信号，创建时遇到地址占用会等待两秒再试，最多尝试十五次。
// 归还套接字时 Windows 走 closesocket，其他平台按普通描述符关闭。
// 对齐分配的缓冲必须由 aligned_free 配对释放，Windows 调用专用释放函数，其他平台调用 free。
// Windows 上更改文件属主的兼容实现直接返回成功，不能把它当作权限已变更的依据。
#if defined(_WIN32)

#include "include/win32/winsock_compat.h"

#include <windows.h>
#include <time.h>

#include "include/win32/win32_errno.h"

// There are a few name collisions between Windows headers and Ceph.
// Updating Ceph definitions would be the prefferable fix in order to avoid
// confussion, unless it requires too many changes, in which case we're going
// to redefine Windows values by adding the "WIN32_" prefix.
#define WIN32_DELETE 0x00010000L
#undef DELETE

#define WIN32_ERROR 0
#undef ERROR

#ifndef uint
typedef unsigned int uint;
#endif

typedef _sigset_t sigset_t;

typedef unsigned int blksize_t;
typedef unsigned __int64 blkcnt_t;
typedef unsigned short nlink_t;

typedef long long loff_t;

#define CPU_SETSIZE (sizeof(size_t)*8)

typedef union
{
  char cpuset[CPU_SETSIZE/8];
  size_t _align;
} cpu_set_t;

struct iovec {
  void *iov_base;
  size_t iov_len;
};

#define SHUT_RD SD_RECEIVE
#define SHUT_WR SD_SEND
#define SHUT_RDWR SD_BOTH

#ifndef SIGINT
#define SIGINT 2
#endif

#ifndef SIGKILL
#define SIGKILL 9
#endif

#define IOV_MAX 1024

#ifdef __cplusplus
extern "C" {
#endif

ssize_t readv(int fd, const struct iovec *iov, int iov_cnt);
ssize_t writev(int fd, const struct iovec *iov, int iov_cnt);

int fsync(int fd);
ssize_t pread(int fd, void *buf, size_t count, off_t offset);
ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset);

long int lrand48(void);
int random();

int pipe(int pipefd[2]);

int posix_memalign(void **memptr, size_t alignment, size_t size);

char *strptime(const char *s, const char *format, struct tm *tm);

int chown(const char *path, uid_t owner, gid_t group);
int fchown(int fd, uid_t owner, gid_t group);
int lchown(const char *path, uid_t owner, gid_t group);
int setenv(const char *name, const char *value, int overwrite);

int geteuid();
int getegid();
int getuid();
int getgid();

#define unsetenv(name) _putenv_s(name, "")

int win_socketpair(int socks[2]);

#ifdef __MINGW32__
extern _CRTIMP errno_t __cdecl _putenv_s(const char *_Name,const char *_Value);

#endif // __MINGW32__

#ifdef __cplusplus
}
#endif

#define compat_closesocket closesocket
// Use "aligned_free" when freeing memory allocated using posix_memalign or
// _aligned_malloc. Using "free" will crash.
static inline void aligned_free(void* ptr) {
  _aligned_free(ptr);
}

// O_CLOEXEC is not defined on Windows. Since handles aren't inherited
// with subprocesses unless explicitly requested, we'll define this
// flag as a no-op.
#define O_CLOEXEC 0
#define SOCKOPT_VAL_TYPE char*

#define DEV_NULL "nul"

#else /* WIN32 */

#define SOCKOPT_VAL_TYPE void*

static inline void aligned_free(void* ptr) {
  free(ptr);
}
static inline int compat_closesocket(int fildes) {
  return close(fildes);
}

#define DEV_NULL "/dev/null"

#endif /* WIN32 */

// Windows 套接字初始化借此在主函数前执行，注册方式由编译器决定。
/* Supplies code to be run at startup time before invoking main().
 * Use as:
 *
 *     CEPH_CONSTRUCTOR(my_constructor) {
 *         ...some code...
 *     }
 */
#ifdef _MSC_VER
#pragma section(".CRT$XCU",read)
#define CEPH_CONSTRUCTOR(f) \
  static void __cdecl f(void); \
  __declspec(allocate(".CRT$XCU")) static void (__cdecl*f##_)(void) = f; \
  static void __cdecl f(void)
#else
#define CEPH_CONSTRUCTOR(f) \
  static void f(void) __attribute__((constructor)); \
  static void f(void)
#endif

// 套接字失败后立即取错误号，Windows 先转换网络错误码，异步网络栈再按负值约定上报。
/* This should only be used with the socket API. */
static inline int ceph_sock_errno() {
#ifdef _WIN32
  return wsae_to_errno(WSAGetLastError());
#else
  return errno;
#endif
}

// 二进制文件在不区分文本模式的平台无需额外打开标志。
// Needed on Windows when handling binary files. Without it, line
// endings will be replaced and certain characters can be treated as
// EOF.
#ifndef O_BINARY
#define O_BINARY 0
#endif

#endif /* !CEPH_COMPAT_H */
