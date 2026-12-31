#ifndef CEPH_STAT_H
#define CEPH_STAT_H

#include <acconfig.h>

#include <sys/stat.h>

/*
 * Access time-related `struct stat` members.
 *
 * Note that for each of the stat member get/set functions below, setting a
 * high-res value (stat_set_*_nsec) on a platform without high-res support is
 * a no-op.
 */

// 客户端分别写整秒和秒内纳秒，mtime 对应内容修改，atime 对应访问，ctime 对应状态变更。
// 按平台选用 st_mtim 或 st_mtimespec 一组字段，缺少两者时读纳秒返回零，写入被忽略。
#ifdef HAVE_STAT_ST_MTIM_TV_NSEC

static inline uint32_t stat_get_mtime_nsec(struct stat *st)
{
  return st->st_mtim.tv_nsec;
}

static inline void stat_set_mtime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_mtim.tv_nsec = nsec;
}

static inline uint32_t stat_get_atime_nsec(struct stat *st)
{
  return st->st_atim.tv_nsec;
}

static inline void stat_set_atime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_atim.tv_nsec = nsec;
}

static inline uint32_t stat_get_ctime_nsec(struct stat *st)
{
  return st->st_ctim.tv_nsec;
}

static inline void stat_set_ctime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_ctim.tv_nsec = nsec;
}

#elif defined(HAVE_STAT_ST_MTIMESPEC_TV_NSEC)

static inline uint32_t stat_get_mtime_nsec(struct stat *st)
{
  return st->st_mtimespec.tv_nsec;
}

static inline void stat_set_mtime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_mtimespec.tv_nsec = nsec;
}

static inline uint32_t stat_get_atime_nsec(struct stat *st)
{
  return st->st_atimespec.tv_nsec;
}

static inline void stat_set_atime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_atimespec.tv_nsec = nsec;
}

static inline uint32_t stat_get_ctime_nsec(struct stat *st)
{
  return st->st_ctimespec.tv_nsec;
}

static inline void stat_set_ctime_nsec(struct stat *st, uint32_t nsec)
{
  st->st_ctimespec.tv_nsec = nsec;
}

#else

static inline uint32_t stat_get_mtime_nsec(struct stat *st)
{
  return 0;
}

static inline void stat_set_mtime_nsec(struct stat *st, uint32_t nsec)
{
}

static inline uint32_t stat_get_atime_nsec(struct stat *st)
{
  return 0;
}

static inline void stat_set_atime_nsec(struct stat *st, uint32_t nsec)
{
}

static inline uint32_t stat_get_ctime_nsec(struct stat *st)
{
  return 0;
}

static inline void stat_set_ctime_nsec(struct stat *st, uint32_t nsec)
{
}

#endif

/*
 * Access second-resolution `struct stat` members.
 */

// 只取内容修改时间的整秒，返回范围受无符号三十二位限制。
static inline uint32_t stat_get_mtime_sec(struct stat *st)
{
  return st->st_mtime;
}

// 写入修改时间整秒，纳秒部分由配套接口单独填写。
static inline void stat_set_mtime_sec(struct stat *st, uint32_t sec)
{
  st->st_mtime = sec;
}

// 读取最近访问的整秒部分，不合并纳秒。
static inline uint32_t stat_get_atime_sec(struct stat *st)
{
  return st->st_atime;
}

// 把客户端记录的访问秒数填入系统属性。
static inline void stat_set_atime_sec(struct stat *st, uint32_t sec)
{
  st->st_atime = sec;
}

// 读取文件状态变更的秒数，不能据此推断创建时间。
static inline uint32_t stat_get_ctime_sec(struct stat *st)
{
  return st->st_ctime;
}

// 客户端选定状态变更时间后在此写入整秒。
static inline void stat_set_ctime_sec(struct stat *st, uint32_t sec)
{
  st->st_ctime = sec;
}

#endif
