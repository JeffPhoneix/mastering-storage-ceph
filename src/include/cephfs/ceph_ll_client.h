// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * scalable distributed file system
 *
 * Copyright (C) Jeff Layton <jlayton@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_CEPH_LL_CLIENT_H
#define CEPH_CEPH_LL_CLIENT_H
#include <stdint.h>

#ifdef _WIN32
#include "include/win32/fs_compat.h"
#endif

// Fh 表示一次打开，缓存则用 inode 号和快照号组成的 vinodeno_t 区分同一文件的不同视图。
#ifdef __cplusplus
extern "C" {

class Fh;

struct inodeno_t;
struct vinodeno_t;
typedef struct vinodeno_t vinodeno;

#else /* __cplusplus */

typedef struct Fh Fh;

typedef struct inodeno_t {
  uint64_t val;
} inodeno_t;

typedef struct _snapid_t {
  uint64_t val;
} snapid_t;

typedef struct vinodeno_t {
  inodeno_t ino;
  snapid_t snapid;
} vinodeno_t;

#endif /* __cplusplus */

/*
 * Heavily borrowed from David Howells' draft statx patchset.
 *
 * Since the xstat patches are still a work in progress, we borrow its data
 * structures and #defines to implement ceph_getattrx. Once the xstat stuff
 * has been merged we should drop this and switch over to using that instead.
 */
// Client 先把 want 转为所需能力，再按能力组填表，调用者应根据返回掩码取值。
struct ceph_statx {
	// 同组字段可能一起返回，未标记的字段即使清零也不能据此判断实际属性。
	uint32_t	stx_mask;
	// 建议传输粒度取条带单元与 4096 字节中的较大值。
	uint32_t	stx_blksize;
	// 已解除链接的目录计零，仍有父目录项时按两个基本链接加直接子目录数计算。
	uint32_t	stx_nlink;
	// 文件所有者的用户号由共享认证属性能力覆盖。
	uint32_t	stx_uid;
	// 这里记录文件所属组，调用者的附加组另由 UserPerm 提供。
	uint32_t	stx_gid;
	// 文件类型位始终可读，完整权限位须检查 CEPH_STATX_MODE。
	uint16_t	stx_mode;
	// 开启替代编号时返回映射后的 inode 号。
	uint64_t	stx_ino;
	// 普通文件取有效字节长度，目录可按配置报告递归字节数或条目数。
	uint64_t	stx_size;
	// 普通文件按原始大小向上折算为 512 字节块，目录固定报一块。
	uint64_t	stx_blocks;
	// 客户端把快照号放在设备号位置，供调用者区分不同视图。
	dev_t		stx_dev;
	// 特殊文件代表的设备号与上面的快照标识各自独立。
	dev_t		stx_rdev;
	// 访问时间随文件共享属性一起填入。
	struct timespec	stx_atime;
	// 状态变更时间取 inode 的 ctime 与 mtime 中较晚者。
	struct timespec	stx_ctime;
	// 修改时间来自文件属性组，即使未请求完整变更信息也可能返回。
	struct timespec	stx_mtime;
	// 创建时间随所有者和权限一起返回，基本属性集合未显式请求此位。
	struct timespec	stx_btime;
	// 各组共享能力齐备时填入 change_attr，供比较两次观察间的变化。
	uint64_t	stx_version;
};

// 查询与回填共用这些位，更新属性另用 CEPH_SETATTR 系列掩码。
#define CEPH_STATX_MODE		0x00000001U     /* Want/got stx_mode */
#define CEPH_STATX_NLINK	0x00000002U     /* Want/got stx_nlink */
#define CEPH_STATX_UID		0x00000004U     /* Want/got stx_uid */
#define CEPH_STATX_GID		0x00000008U     /* Want/got stx_gid */
#define CEPH_STATX_RDEV		0x00000010U     /* Want/got stx_rdev */
#define CEPH_STATX_ATIME	0x00000020U     /* Want/got stx_atime */
#define CEPH_STATX_MTIME	0x00000040U     /* Want/got stx_mtime */
#define CEPH_STATX_CTIME	0x00000080U     /* Want/got stx_ctime */
#define CEPH_STATX_INO		0x00000100U     /* Want/got stx_ino */
#define CEPH_STATX_SIZE		0x00000200U     /* Want/got stx_size */
#define CEPH_STATX_BLOCKS	0x00000400U     /* Want/got stx_blocks */
#define CEPH_STATX_BASIC_STATS	0x000007ffU     /* The stuff in the normal stat struct */
#define CEPH_STATX_BTIME	0x00000800U     /* Want/got stx_btime */
#define CEPH_STATX_VERSION	0x00001000U     /* Want/got stx_version */
#define CEPH_STATX_ALL_STATS	0x00001fffU     /* All supported stats */

/*
 * Compatibility macros until these defines make their way into glibc
 */
// 指定不刷新属性时，Client 以零能力掩码查询，再从本地 inode 填入各组字段。
#ifndef AT_STATX_DONT_SYNC
#define AT_STATX_SYNC_TYPE	0x6000
#define AT_STATX_SYNC_AS_STAT	0x0000
#define AT_STATX_FORCE_SYNC	0x2000
#define AT_STATX_DONT_SYNC	0x4000 /* Don't sync attributes with the server */
#endif

/*
 * This is deprecated and just for backwards compatibility.
 * Please use AT_STATX_DONT_SYNC instead.
 */
#define AT_NO_ATTR_SYNC		AT_STATX_DONT_SYNC /* Deprecated */

/*
 * The statx interfaces only allow these flags. In order to allow us to add
 * others in the future, we disallow setting any that aren't recognized.
 */
// 仅有兼容宏不代表接口接受该标志，普通 statx 会拒绝掩码外的位。
#define CEPH_REQ_FLAG_MASK		(AT_SYMLINK_NOFOLLOW|AT_STATX_DONT_SYNC)
#if defined(__linux__) && defined(AT_EMPTY_PATH)
#define CEPH_AT_EMPTY_PATH		(CEPH_REQ_FLAG_MASK|AT_EMPTY_PATH)
#endif

// 保持文件长度和对指定字节区间打洞分别由两个模式位控制。
/* fallocate mode flags */
#ifndef FALLOC_FL_KEEP_SIZE
#define FALLOC_FL_KEEP_SIZE 0x01
#endif
#ifndef FALLOC_FL_PUNCH_HOLE
#define FALLOC_FL_PUNCH_HOLE 0x02
#endif

/** ceph_deleg_cb_t: Delegation recalls
 *
 * Called when there is an outstanding Delegation and there is conflicting
 * access, either locally or via cap activity.
 * @fh: open filehandle
 * @priv: private info registered when delegation was acquired
 */
// 收到召回后应用应尽快归还该打开句柄的委托，耗时工作留到回调之外。
typedef void (*ceph_deleg_cb_t)(Fh *fh, void *priv);

/**
 * client_ino_callback_t: Inode data/metadata invalidation
 *
 * Called when the client wants to invalidate the cached data for a range
 * in the file.
 * @handle: client callback handle
 * @ino: vino of inode to be invalidated
 * @off: starting offset of content to be invalidated
 * @len: length of region to invalidate
 */
// 用包含快照号的标识定位缓存，偏移和长度按文件字节计。
typedef void (*client_ino_callback_t)(void *handle, vinodeno_t ino,
	      int64_t off, int64_t len);

/**
 * client_dentry_callback_t: Dentry invalidation
 *
 * Called when the client wants to purge a dentry from its cache.
 * @handle: client callback handle
 * @dirino: vino of directory that contains dentry to be invalidate
 * @ino: vino of inode attached to dentry to be invalidated
 * @name: name of dentry to be invalidated
 * @len: length of @name
 */
// 同一 inode 可有多个名字，失效时要按父目录和指定长度的名字找到目录项。
typedef void (*client_dentry_callback_t)(void *handle, vinodeno_t dirino,
					 vinodeno_t ino, const char *name,
					 size_t len);

/**
 * client_remount_callback_t: Remount entire fs
 *
 * Called when the client needs to purge the dentry cache and the application
 * doesn't have a way to purge an individual dentry. Mostly used for ceph-fuse
 * on older kernels.
 * @handle: client callback handle
 */

// 无法逐项失效时可通过重新挂载清理应用侧目录项缓存。
typedef int (*client_remount_callback_t)(void *handle);

/**
 * client_switch_interrupt_callback_t: Lock request interrupted
 *
 * Called before file lock request to set the interrupt handler while waiting
 * After the wait, called with "data" set to NULL pointer.
 * @handle: client callback handle
 * @data: opaque data passed to interrupt before call, NULL pointer after.
 */
// 等锁前安装中断上下文，等待结束传空指针撤下，避免后续中断指向旧请求。
typedef void (*client_switch_interrupt_callback_t)(void *handle, void *data);

/**
 * client_umask_callback_t: Fetch umask of actor
 *
 * Called when the client needs the umask of the requestor.
 * @handle: client callback handle
 */
// 创建时从请求发起方取得权限屏蔽位。
typedef mode_t (*client_umask_callback_t)(void *handle);

/**
 * client_ino_release_t: Request that application release Inode references
 *
 * Called when the MDS wants to trim caps and Inode records.
 * @handle: client callback handle
 * @ino: vino of Inode being released
 */
// 应用释放所持引用后，客户端才有机会回收仍被这些引用固定的 inode。
typedef void (*client_ino_release_t)(void *handle, vinodeno_t ino);

/*
 * The handle is an opaque value that gets passed to some callbacks. Any fields
 * set to NULL will be left alone. There is no way to unregister callbacks.
 */
// 初始化客户端后、开始挂载前注册，非空回调会安装到该客户端实例。
struct ceph_client_callback_args {
  // 传入参数表就会覆盖共享上下文，即使表内所有函数指针都为空。
  void *handle;
  // 注册后启动异步队列，通知应用失效文件缓存。
  client_ino_callback_t ino_cb;
  // 目录项失效有独立队列，不能依赖它与文件失效通知的先后顺序。
  client_dentry_callback_t dentry_cb;
  // 文件锁等待期间通过此入口切换中断处理器。
  client_switch_interrupt_callback_t switch_intr_cb;
  // 设置此项会启动执行重新挂载请求的工作线程。
  client_remount_callback_t remount_cb;
  // 客户端保存取掩码的函数，具体值在请求时取得。
  client_umask_callback_t umask_cb;
  // 通过独立队列请求应用归还 inode 引用，区别于仅清除缓存内容。
  client_ino_release_t ino_release_cb;
};

#ifdef __cplusplus
}
#endif

#endif /* CEPH_STATX_H */

