// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * convert RGW commands to file commands
 *
 * Copyright (C) 2015 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef RADOS_RGW_FILE_H
#define RADOS_RGW_FILE_H

#include <sys/stat.h>
#include <sys/types.h>
#include <stdint.h>
#include <stdbool.h>

#include "librgw.h"

#ifdef __cplusplus
extern "C" {
#endif

// 文件接口的版本随调用签名演进，独立于 librgw 的初始化接口。
#define LIBRGW_FILE_VER_MAJOR 1
#define LIBRGW_FILE_VER_MINOR 2
#define LIBRGW_FILE_VER_EXTRA 1 /* version number needs to advance to
				 * match change in rgw_raddir2 signature */

// 把三段版本合并成可在编译时比较的整数。
#define LIBRGW_FILE_VERSION(maj, min, extra) ((maj << 16) + (min << 8) + extra)
#define LIBRGW_FILE_VERSION_CODE LIBRGW_FILE_VERSION(LIBRGW_FILE_VER_MAJOR, LIBRGW_FILE_VER_MINOR, LIBRGW_FILE_VER_EXTRA)

/*
 * object types
 */
// 句柄类型决定可执行的操作，查找时也可用类型提示缩小范围。
enum rgw_fh_type {
  // 没有指定类型时仍需通过查找判定。
  RGW_FS_TYPE_NIL = 0,
  // 普通文件才能进入打开和数据读写路径。
  RGW_FS_TYPE_FILE,
  // 目录可作为名称查找或列举的父句柄。
  RGW_FS_TYPE_DIRECTORY,
  // 符号链接通过专用接口读取目标路径。
  RGW_FS_TYPE_SYMBOLIC_LINK,
};

/*
 * dynamic allocated handle to support nfs handle
 */

/* content-addressable hash */
// 按桶和对象两部分定位缓存句柄，失效通知也携带同一对键。
struct rgw_fh_hk {
  // 桶侧哈希用于区分不同命名范围。
  uint64_t bucket;
  // 对象侧哈希还用于选择句柄缓存分区。
  uint64_t object;
};

// 对外暴露可查找的键，同时保留进程内访问所需的私有指针。
struct rgw_file_handle
{
  /* content-addressable hash */
  // 按键重查时传递这两个数值即可。
  struct rgw_fh_hk fh_hk;
  // 由库反查内部 RGWFileHandle，不能跨进程复用此地址。
  void *fh_private; /* librgw private data */
  /* object type */
  // 实际类型供打开、遍历和读链接等操作检查。
  enum rgw_fh_type fh_type;
};

// 每次成功挂载都返回独立的文件系统视图。
struct rgw_fs
{
  // 指回创建该挂载所用的共享网关上下文。
  librgw_t rgw;
  // 文件操作通过它取得本次挂载的 RGWLibFS。
  void *fs_private;
  // 相对名称查找从挂载根句柄开始。
  struct rgw_file_handle* root_fh;
};


/* XXX mount info hypothetical--emulate Unix, support at least
 * UUID-length fsid */
// 当前实现把集群用量投影为文件系统统计，部分字段只提供占位值。
struct rgw_statvfs {
    // 当前报告的块大小为 1 MiB，即 2 的 20 次方字节。
    uint64_t  f_bsize;    /* file system block size */
    // 总量和空闲量都以 1 MiB 为单位计数。
    uint64_t  f_frsize;   /* fragment size */
    // 集群总 KiB 数右移十位，舍去不足一块的余量。
    uint64_t     f_blocks;   /* size of fs in f_frsize units */
    // 由集群可用容量换算空闲块数。
    uint64_t     f_bfree;    /* # free blocks */
    // 当前与空闲块数相同，没有另扣用户预留量。
    uint64_t     f_bavail;   /* # free blocks for unprivileged users */
    // 以集群对象数近似文件数。
    uint64_t     f_files;    /* # inodes */
    // 无符号最大值表示未提供可用 inode 计数。
    uint64_t     f_ffree;    /* # free inodes */
    // 当前 rgw_statfs 未填充此字段，调用方不能依赖其值。
    uint64_t     f_favail;   /* # free inodes for unprivileged users */
    // 两个槽位都写入同一个挂载标识。
    uint64_t     f_fsid[2];     /* file system ID */
    // 当前固定填零，不反映调用方传入的挂载选项。
    uint64_t     f_flag;     /* mount flags */
    // 当前报告上限为 4096，创建对象还须通过对象名校验。
    uint64_t     f_namemax;  /* maximum filename length */
};


// 仅向非空输出指针写入对应版本分量。
void rgwfile_version(int *major, int *minor, int *extra);

/*
  lookup object by name (POSIX style)
*/
#define RGW_LOOKUP_FLAG_NONE    0x0000
// 非根目录查找未命中时允许创建缓存句柄，持久化空文件另走 rgw_create。
#define RGW_LOOKUP_FLAG_CREATE  0x0001
// 来自列举回调的查询可在快速属性模式下复用已知信息。
#define RGW_LOOKUP_FLAG_RCB     0x0002 /* readdir callback hint */
// 向查找路径提示目标是目录或普通文件。
#define RGW_LOOKUP_FLAG_DIR     0x0004
#define RGW_LOOKUP_FLAG_FILE    0x0008

// 仅提取类型提示，排除创建和回调来源标志。
#define RGW_LOOKUP_TYPE_FLAGS \
  (RGW_LOOKUP_FLAG_DIR|RGW_LOOKUP_FLAG_FILE)

// 根下按桶查询，桶内按对象路径查询，父句柄无效或非目录返回 -EINVAL。
// 根下查询斜杠或双点直接返回根句柄，不增加引用。
int rgw_lookup(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *parent_fh, const char *path,
	      struct rgw_file_handle **fh,
	      struct stat *st, uint32_t mask, uint32_t flags);

/*
  lookup object by handle (NFS style)
*/
// 用先前保存的双字段键查找句柄，未命中返回 -ENOENT。
int rgw_lookup_handle(struct rgw_fs *rgw_fs, struct rgw_fh_hk *fh_hk,
		      struct rgw_file_handle **fh, uint32_t flags);

/*
 * release file handle
 */
#define RGW_FH_RELE_FLAG_NONE   0x0000

// 归还调用方持有的一次引用，正在进行的写请求应由关闭路径收尾。
int rgw_fh_rele(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		uint32_t flags);

/*
 attach rgw namespace
*/
#define RGW_MOUNT_FLAG_NONE     0x0000

// 以斜杠为根验证用户和密钥，授权失败销毁新建视图并返回 -EINVAL。
int rgw_mount(librgw_t rgw, const char *uid, const char *key,
	      const char *secret, struct rgw_fs **rgw_fs,
	      uint32_t flags);

// 允许指定挂载根，传入空字符串时回退到斜杠，授权成功后才交付挂载。
int rgw_mount2(librgw_t rgw, const char *uid, const char *key,
               const char *secret, const char *root, struct rgw_fs **rgw_fs,
               uint32_t flags);

/*
 register invalidate callbacks
*/
#define RGW_REG_INVALIDATE_FLAG_NONE    0x0000

// 失效时把注册者的参数和受影响句柄的键按值传回。
typedef void (*rgw_fh_callback_t)(void *handle, struct rgw_fh_hk fh_hk);

// 每个挂载保存一组回调和参数，参数指向的对象须在回调期间有效。
int rgw_register_invalidate(struct rgw_fs *rgw_fs, rgw_fh_callback_t cb,
			    void *arg, uint32_t flags);

/*
 detach rgw namespace
*/
#define RGW_UMOUNT_FLAG_NONE    0x0000

// 关闭挂载时排空句柄缓存并注销该视图，随后归还文件系统引用。
int rgw_umount(struct rgw_fs *rgw_fs, uint32_t flags);


/*
  get filesystem attributes
*/
#define RGW_STATFS_FLAG_NONE     0x0000

// 查询集群整体容量，后端请求失败时直接返回错误，不能读取输出。
int rgw_statfs(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *parent_fh,
	       struct rgw_statvfs *vfs_st,
	       uint32_t flags);


/* XXX (get|set)attr mask bits */
// 按位选择从 stat 采用的权限、属主和属组字段。
#define RGW_SETATTR_MODE   1
#define RGW_SETATTR_UID    2
#define RGW_SETATTR_GID    4
// 按位选择修改时间、访问时间、文件字节数和状态变更时间。
#define RGW_SETATTR_MTIME  8
#define RGW_SETATTR_ATIME 16
#define RGW_SETATTR_SIZE  32
#define RGW_SETATTR_CTIME 64

/*
  create file
*/
#define RGW_CREATE_FLAG_NONE     0x0000

// 在桶内创建空对象并返回文件句柄，根下直接建文件返回 -EINVAL，重名返回 -EEXIST。
int rgw_create(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
	       const char *name, struct stat *st, uint32_t mask,
	       struct rgw_file_handle **fh, uint32_t posix_flags,
	       uint32_t flags);

/*
  create a symbolic link
 */
#define RGW_CREATELINK_FLAG_NONE     0x0000
// 用 name 命名链接并保存 link_path，已存在同名条目时拒绝覆盖。
int rgw_symlink(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
               const char *name, const char *link_path, struct stat *st, 
               uint32_t mask, struct rgw_file_handle **fh, uint32_t posix_flags,
               uint32_t flags);

/*
  create a new directory
*/
#define RGW_MKDIR_FLAG_NONE      0x0000

// 根下建目录对应建桶，桶内则写入代表目录的对象。
int rgw_mkdir(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *parent_fh,
	      const char *name, struct stat *st, uint32_t mask,
	      struct rgw_file_handle **fh, uint32_t flags);

/*
  rename object
*/
#define RGW_RENAME_FLAG_NONE      0x0000

// 先复制到新名称再删除源对象，删除失败时目标可能已经存在。
int rgw_rename(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *olddir, const char* old_name,
	       struct rgw_file_handle *newdir, const char* new_name,
	       uint32_t flags);

/*
  remove file or directory
*/
#define RGW_UNLINK_FLAG_NONE      0x0000

// 由父句柄和名称定位待删除项，删除对象与归还句柄引用分开执行。
int rgw_unlink(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *parent_fh, const char* path,
	       uint32_t flags);

/*
    read  directory content
*/
// 逐项接收名称和续读位置，属性指针可为空，使用前应核对有效字段掩码。
typedef int (*rgw_readdir_cb)(const char *name, void *arg, uint64_t offset,
			       struct stat *st, uint32_t mask,
			       uint32_t flags);

#define RGW_READDIR_FLAG_NONE      0x0000
// 首轮列举额外回调单点和双点目录项，位置分别为一和二。
#define RGW_READDIR_FLAG_DOTDOT    0x0001 /* send dot names */

// 从位置零开始列举，用返回的目录位置继续，是否到末尾由 eof 指示。
int rgw_readdir(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *parent_fh, uint64_t *offset,
		rgw_readdir_cb rcb, void *cb_arg, bool *eof,
		uint32_t flags);

/* enumeration continuing from name */
// 按名称续读，首次传空指针时可请求附加单点和双点目录项。
int rgw_readdir2(struct rgw_fs *rgw_fs,
		 struct rgw_file_handle *parent_fh, const char *name,
		 rgw_readdir_cb rcb, void *cb_arg, bool *eof,
		 uint32_t flags);

/* project offset of dirent name */
#define RGW_DIRENT_OFFSET_FLAG_NONE 0x0000

// 按名称哈希生成目录位置，不能按字节偏移做加法，非目录返回 -EINVAL。
int rgw_dirent_offset(struct rgw_fs *rgw_fs,
		      struct rgw_file_handle *parent_fh,
		      const char *name, int64_t *offset,
		      uint32_t flags);

/*
   get unix attributes for object
*/
#define RGW_GETATTR_FLAG_NONE      0x0000

// 从句柄状态填充 stat，普通文件已删除时返回 -ESTALE。
int rgw_getattr(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *fh, struct stat *st,
		uint32_t flags);

/*
   set unix attributes for object
*/
#define RGW_SETATTR_FLAG_NONE      0x0000

// 在句柄锁内按掩码更新并保存属性，桶视为不可修改并直接返回成功。
// 写属性遇到 -ENOENT 时尝试创建占位对象，最终保存失败返回 -EIO。
int rgw_setattr(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *fh, struct stat *st,
		uint32_t mask, uint32_t flags);

/*
   truncate file
*/
#define RGW_TRUNCATE_FLAG_NONE     0x0000

// 当前实现直接返回零，未按 size 改变文件长度。
int rgw_truncate(struct rgw_fs *rgw_fs,
		 struct rgw_file_handle *fh, uint64_t size,
		 uint32_t flags);

/*
   open file
*/
#define RGW_OPEN_FLAG_NONE         0x0000
// 此标志不能代替创建请求，打开路径只检查已有文件句柄。
#define RGW_OPEN_FLAG_CREATE       0x0001
// 两个名称共用同一位，无状态写可借助定时器关闭文件。
#define RGW_OPEN_FLAG_V3           0x0002 /* ops have v3 semantics */
#define RGW_OPEN_FLAG_STATELESS    0x0002 /* alias it */

// 实际传入待打开的文件句柄，锁内只允许一次打开，重复打开返回 -EPERM。
int rgw_open(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
	     uint32_t posix_flags, uint32_t flags);

/*
   close file
*/

#define RGW_CLOSE_FLAG_NONE        0x0000
// 指定此位后即使写收尾报错也会归还一次句柄引用。
#define RGW_CLOSE_FLAG_RELE        0x0001
  
// 持句柄锁结束在途写并清除打开状态，调用方还须检查最终返回码。
int rgw_close(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
	      uint32_t flags);

/*
   read data from file
*/
#define RGW_READ_FLAG_NONE 0x0000

// 按字节偏移和长度读取普通文件，成功才更新访问时间并写回实际字节数。
int rgw_read(struct rgw_fs *rgw_fs,
	     struct rgw_file_handle *fh, uint64_t offset,
	     size_t length, size_t *bytes_read, void *buffer,
	     uint32_t flags);

/*
   read symbolic link
*/
#define RGW_READLINK_FLAG_NONE 0x0000

// 按字节范围读取链接内容，类型错误返回 -EINVAL，已删除返回 -ESTALE。
int rgw_readlink(struct rgw_fs *rgw_fs,
	     struct rgw_file_handle *fh, uint64_t offset,
	     size_t length, size_t *bytes_read, void *buffer,
	     uint32_t flags);

/*
   write data to file
*/
#define RGW_WRITE_FLAG_NONE      0x0000

// 普通写需先打开，无状态写可自动打开，新写请求必须从偏移零开始。
// 句柄锁使续写与关闭互斥，分块顺序错误或配额检查失败会丢弃写请求并返回 -EIO。
// 无状态写定时器持有额外引用，到期调用关闭后再归还引用。
// 成功时 bytes_written 包含已跳过的重叠前缀，整笔写仍待关闭或定时器收尾。
int rgw_write(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *fh, uint64_t offset,
	      size_t length, size_t *bytes_written, void *buffer,
	      uint32_t flags);

// 以下标志描述向量缓冲方式，当前向量读写入口均未执行缓冲移交。
#define RGW_UIO_NONE    0x0000
#define RGW_UIO_GIFT    0x0001
#define RGW_UIO_FREE    0x0002
#define RGW_UIO_BUFQ    0x0004

// 先声明向量请求，便于释放回调引用整组缓冲区。
struct rgw_uio;
// 回调签名允许携带请求和释放标志，当前读入口不会安装此回调。
typedef void (*rgw_uio_release)(struct rgw_uio *, uint32_t);

/* buffer vector descriptors */
// 一项描述一段连续内存，多个片段可组成一次向量请求。
struct rgw_vio {
  // 为单段缓冲的私有状态保留指针槽。
  void *vio_p1;
  // 为单段附加的调用方信息保留位置。
  void *vio_u1;
  // 指向该段数据的首字节。
  void *vio_base;
  // 以字节计量当前段，区别于请求中的段数。
  int32_t vio_len;
};
  
// 向量请求把文件位置、总长度和各段描述集中传递。
struct rgw_uio {
  // 预留整组缓冲区的释放入口。
  rgw_uio_release uio_rele;
  // 供库关联底层缓冲区管理对象。
  void *uio_p1;
  // 为调用方附加的请求上下文保留位置。
  void *uio_u1;
  // 文件内的起始字节位置。
  uint64_t uio_offset;
  // 向量读设计用此字段传入请求字节数并写回读取长度。
  uint64_t uio_resid;
  // 描述符数组中的有效项数。
  uint32_t uio_cnt;
  // 预留向量级缓冲管理标志。
  uint32_t uio_flags;
  // 指向各段描述符，不能将此指针直接当作数据地址。
  struct rgw_vio *uio_vio; /* appended vectors */
};

// 让 C 调用方可直接用类型别名声明请求。
typedef struct rgw_uio rgw_uio;

// 当前向量读直接返回零，没有填充输出向量或实际读取长度。
int rgw_readv(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *fh, rgw_uio *uio, uint32_t flags);

// 当前向量写直接返回 -ENOTSUP，不接收缓冲区所有权。
int rgw_writev(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *fh, rgw_uio *uio, uint32_t flags);

/*
   sync written data
*/
#define RGW_FSYNC_FLAG_NONE        0x0000

// 当前实现直接返回零，不触发写请求收尾或持久化等待。
int rgw_fsync(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
	      uint32_t flags);

/*
   NFS commit operation
*/

#define RGW_COMMIT_FLAG_NONE        0x0000

// 当前 COMMIT 对任意字节范围均返回零，实际结束写请求要等关闭或无状态写定时器。
int rgw_commit(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
	       uint64_t offset, uint64_t length, uint32_t flags);

/*
  extended attributes
 */
// 属性名和值都通过指针加字节长度传递。
typedef struct rgw_xattrstr
{
  // 回调中的数据借自本次请求，需长期使用时应在回调内复制。
  char *val;
  // 按有效字节数取值，允许内容包含零字节。
  uint32_t len;
} rgw_xattrstr;

// 一项同时携带属性名和对应的二进制值。
typedef struct rgw_xattr
{
  // 查询和删除都按此名称匹配。
  rgw_xattrstr key;
  // 仅列举名称时值指针为空且长度为零。
  rgw_xattrstr val;
} rgw_xattr;

// 批量请求和逐项回调共用这一列表布局。
typedef struct rgw_xattrlist
{
  // 指向调用期间有效的属性数组。
  rgw_xattr *xattrs;
  // 以元素个数限定遍历范围。
  uint32_t xattr_cnt;
} rgw_xattrlist;

#define RGW_GETXATTR_FLAG_NONE      0x0000

// 查询和列举均逐项回调，只有列举路径检查返回值中的停止位。
typedef int (*rgw_getxattr_cb)(rgw_xattrlist *attrs, void *arg,
			       uint32_t flags);

// 按给定名称查询，跳过无值的条目，根和桶不接受此请求。
int rgw_getxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		  rgw_xattrlist *attrs, rgw_getxattr_cb cb, void *cb_arg,
		  uint32_t flags);

#define RGW_LSXATTR_FLAG_NONE       0x0000
// 从列举回调返回此位可提前结束遍历。
#define RGW_LSXATTR_FLAG_STOP       0x0001

// 仅列举可见属性名，当前不会按 filter_prefix 筛选。
int rgw_lsxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		 rgw_xattrstr *filter_prefix /* unimplemented for now */,
		 rgw_getxattr_cb cb, void *cb_arg, uint32_t flags);

#define RGW_SETXATTR_FLAG_NONE      0x0000

// 跳过空键和受保护的公开属性，筛选后没有可写项则返回 -EINVAL。
int rgw_setxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		 rgw_xattrlist *attrs, uint32_t flags);

#define RGW_RMXATTR_FLAG_NONE       0x0000

// 按非空键批量删除属性，不使用值字段，没有有效键时返回 -EINVAL。
int rgw_rmxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		 rgw_xattrlist *attrs, uint32_t flags);

#ifdef __cplusplus
}
#endif

#endif /* RADOS_RGW_FILE_H */
