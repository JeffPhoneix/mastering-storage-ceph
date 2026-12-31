// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_STATLITE_H
#define CEPH_STATLITE_H

extern "C" {

#include <time.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>
#include <dirent.h>

#include "include/compat.h"

// 固定属性始终位于掩码之前，读取其余属性前须检查对应有效位。
struct statlite {
  // 设备号和 inode 号合起来标识文件。
  dev_t         st_dev;      /* device */
  // 同一文件系统中的硬链接可共享此编号。
  ino_t         st_ino;      /* inode */
  // 同时保存文件类型和权限位。
  mode_t        st_mode;     /* protection */
  // 记录指向该 inode 的硬链接数。
  nlink_t       st_nlink;    /* number of hard links */
  // 文件所有者的用户编号。
  uid_t         st_uid;      /* user ID of owner */
  // 文件所属组的编号。
  gid_t         st_gid;      /* group ID of owner */
  // 设备文件所代表的设备号，与承载文件的设备号分开。
  dev_t         st_rdev;     /* device type (if inode device)*/
  // 各位独立标记可选属性，字段值为零也可能有效。
  unsigned long st_litemask; /* bit mask for optional fields */
  /***************************************************************/
  /**** Remaining fields are optional according to st_litemask ***/
  // 以字节表示逻辑长度，不能从分配块数直接推得。
  off_t         st_size;     /* total size, in bytes         */
  // 文件系统建议的输入输出块大小，单位为字节。
  blksize_t     st_blksize;  /* blocksize for filesystem I/O */
  // 已分配的块数，稀疏文件的空洞不必占用对应空间。
  blkcnt_t      st_blocks;   /* number of blocks allocated   */
  // 最近访问时间，分存整秒和纳秒。
  struct timespec st_atim;            /* Time of last access.  */
  // 最近一次内容修改时间。
  struct timespec st_mtim;            /* Time of last modification.  */
  // 最近一次文件状态变更时间。
  struct timespec st_ctim;            /* Time of last status change.  */
  //time_t        st_atime;    /* time of last access          */
  //time_t        st_mtime;    /* time of last modification    */
  //time_t        st_ctime;    /* time of last change          */
}; 

// 六个位依次对应上方六个可选字段，可组合请求。
#define S_STATLITE_SIZE     1
#define S_STATLITE_BLKSIZE  2
#define S_STATLITE_BLOCKS   4
#define S_STATLITE_ATIME    8
#define S_STATLITE_MTIME    16
#define S_STATLITE_CTIME    32

// 按位或返回增加请求位后的掩码，调用方需自行保存结果。
#define S_REQUIRESIZE(m)      (m | S_STATLITE_SIZE)
#define S_REQUIREBLKSIZE(m)   (m | S_STATLITE_BLKSIZE)
#define S_REQUIREBLOCKS(m)    (m | S_STATLITE_BLOCKS)
#define S_REQUIREATIME(m)     (m | S_STATLITE_ATIME)
#define S_REQUIREMTIME(m)     (m | S_STATLITE_MTIME)
#define S_REQUIRECTIME(m)     (m | S_STATLITE_CTIME)

// 按位与返回对应位的值，非零即有效，结果可能大于一。
#define S_ISVALIDSIZE(m)      (m & S_STATLITE_SIZE)
#define S_ISVALIDBLKSIZE(m)   (m & S_STATLITE_BLKSIZE)
#define S_ISVALIDBLOCKS(m)    (m & S_STATLITE_BLOCKS)
#define S_ISVALIDATIME(m)     (m & S_STATLITE_ATIME)
#define S_ISVALIDMTIME(m)     (m & S_STATLITE_MTIME)
#define S_ISVALIDCTIME(m)     (m & S_STATLITE_CTIME)


// readdirplus etc.

// 完整目录项把名称信息和属性读取结果分开保存。
struct dirent_plus {
 // 目录记录本身包含条目名。
 struct dirent     d_dirent;  /* dirent struct for this entry */
 // 属性查询成功时读取完整的系统属性。
 struct stat       d_stat;    /* attributes for this entry */
 // 零表示属性可用，非零记录此项的查询错误。
 int               d_stat_err;/* errno for d_stat, or 0 */
};
// 精简目录项还需通过掩码判断各可选属性是否可读。
struct dirent_lite {
 // 即使属性读取失败，目录记录与错误码仍分开存放。
 struct dirent     d_dirent;  /* dirent struct for this entry */
 // 属性查询成功后再检查内部的有效位。
 struct statlite   d_stat;    /* attributes for this entry */
 // 此错误码只描述当前条目的属性查询。
 int               d_stat_err;/* errno for d_stat, or 0 */
};

}
#endif
