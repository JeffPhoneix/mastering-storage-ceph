// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sys/file.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

#if defined(__linux__)
#include <libgen.h>
#include <sys/vfs.h>
#include <sys/xattr.h>
#include <linux/magic.h>
#endif

// ceph
#include "common/debug.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "include/types.h"
#include "Client.h"
#include "Fh.h"
#include "ioctl.h"
#include "fscrypt_uapi.h"
#include "FSCrypt.h"
#include "Inode.h"
#include "Dir.h"
#include "common/config.h"
#include "include/ceph_assert.h"
#include "include/cephfs/ceph_ll_client.h"
#include "include/ceph_fuse.h"

#include "fuse_ll.h"
#include <fuse_lowlevel.h>

#include <unordered_map>

#define dout_context g_ceph_context

// 自行编码时低 48 位取 inode 号，高 16 位存该 inode 范围内的快照标签。
#define FINO_INO(x) ((x) & ((1ull<<48)-1ull))
#define FINO_STAG(x) ((x) >> 48)
// 合成时直接按位或，要求传入的 inode 号没有占用标签位。
#define MAKE_FINO(i,s) ((i) | ((int64_t)(s) << 48))
// 标签递增后按 16 位回绕，普通视图和快照目录各占一个固定值。
#define STAG_MASK 0xffff
#define G_NOSNAP_STAG   0 // for all CEPH_NOSNAP
#define G_SNAPDIR_STAG  1 // for all CEPH_SNAPDIR

// 内部设备号低 20 位存次设备号，与返回给内核的分段编码不同。
#define MINORBITS	20
#define MINORMASK	((1U << MINORBITS) - 1)

// 先按内部布局拆分主次设备号，反向转换时再按相同边界合并。
#define MAJOR(dev)	((unsigned int) ((dev) >> MINORBITS))
#define MINOR(dev)	((unsigned int) ((dev) & MINORMASK))
#define MKDEV(ma,mi)	(((ma) << MINORBITS) | (mi))

// Linux 用文件系统类型和非空的 ceph.client_id 属性共同识别已有挂载。
#if defined(__linux__)
#ifndef FUSE_SUPER_MAGIC
#define FUSE_SUPER_MAGIC 0x65735546
#endif

#define _CEPH_CLIENT_ID	"ceph.client_id"
#endif

/*
 * The dedicated struct for snapid <-> stag map for each ceph
 * inode, and the stag is a number in range [2, 0xffff], and
 * the stag number 0 is reserved for CEPH_NOSNAP and 1 is
 * reserved for CEPH_SNAPDIR.
 */
// 同一文件在不同快照中要有不同的内核节点号，各文件独立分配标签。
struct ceph_fuse_fake_inode_stag {
  // 回答查询和发送失效通知时按快照编号复用标签。
  std::unordered_map<uint64_t, int> snap_stag_map;  // <snapid, stagid>
  // 内核带回节点号时按标签还原快照，也据此判断候选标签是否占用。
  std::unordered_map<int, uint64_t> stag_snap_map; // <stagid, snapid>
  // 游标初值为一，首次预增后跳过两个保留值。
  int last_stag = 1;
};

using namespace std;

// 表的两端均取正错误号，客户端被列入阻止名单时向内核报告连接已关闭。
static const std::unordered_map<int, int> cephfs_errno_to_system_errno = {
  {EBLOCKLISTED,    ESHUTDOWN},
  {EPERM,           EPERM},
  {ESTALE,          ESTALE},
  {ENOSPC,          ENOSPC},
  {ETIMEDOUT,       ETIMEDOUT},
  {EIO,             EIO},
  {ENOTCONN,        ENOTCONN},
  {EEXIST,          EEXIST},
  {EINTR,           EINTR},
  {EINVAL,          EINVAL},
  {EBADF,           EBADF},
  {EROFS,           EROFS},
  {EAGAIN,          EAGAIN},
  {EACCES,          EACCES},
  {ELOOP,           ELOOP},
  {EISDIR,          EISDIR},
  {ENOENT,          ENOENT},
  {ENOTDIR,         ENOTDIR},
  {ENAMETOOLONG,    ENAMETOOLONG},
  {EBUSY,           EBUSY},
  {EDQUOT,          EDQUOT},
  {EFBIG,           EFBIG},
  {ERANGE,          ERANGE},
  {ENXIO,           ENXIO},
  {ECANCELED,       ECANCELED},
  {ENODATA,         ENODATA},
  {EOPNOTSUPP,      EOPNOTSUPP},
  {EXDEV,           EXDEV},
  {ENOMEM,          ENOMEM},
  {ENOTRECOVERABLE, ENOTRECOVERABLE},
  {ENOSYS,          ENOSYS},
  {ENOTEMPTY,       ENOTEMPTY},
  {EDEADLK,         EDEADLK},
  {EDOM,            EDOM},
  {EMLINK,          EMLINK},
  {ETIME,           ETIME},
  // 过旧的快照上下文在此边界统一报告为输入输出错误。
  {EOLDSNAPC,       EIO}, // forcing to EIO for
#if defined(ENOKEY)
  {ENOKEY,          ENOKEY}
#endif
};

/* Requirements:
 * cephfs_errno >= 0
 */
// 把调用点已取正的 CephFS 状态转换为 FUSE 可回复的系统错误号。
static int get_sys_errno(int cephfs_errno)
{
  // 只返回状态的操作也经过此处，零表示成功。
  if (cephfs_errno == 0)
    return 0;

  // 显式列出的错误按映射返回，避免向内核透传未知的内部编号。
  auto it = cephfs_errno_to_system_errno.find(cephfs_errno);
  if (it != cephfs_errno_to_system_errno.end())
    return it->second;
  // 未命中映射时保留失败语义，统一返回通用错误。
  return EIO;
}

// 将内部设备号转成查询属性和目录项回复所用的设备编号。
static uint32_t new_encode_dev(dev_t dev)
{
	unsigned major = MAJOR(dev);
	unsigned minor = MINOR(dev);
	// 次设备号低八位留在原处，高位移到十二位主设备号之后。
	return (minor & 0xff) | (major << 8) | ((minor & ~0xff) << 12);
}

// 从创建设备节点的请求中恢复 Client 使用的连续主次设备号。
static dev_t new_decode_dev(uint32_t dev)
{
	unsigned major = (dev & 0xfff00) >> 8;
	// 拼回分处主设备号两侧的次设备号字段。
	unsigned minor = (dev & 0xff) | ((dev >> 12) & 0xfff00);
	return MKDEV(major, minor);
}

// 每个会话把此对象作为用户数据，在请求、失效通知和挂载收尾之间共享。
class CephFuse::Handle {
public:
  // 保存外部客户端及后台进程的成功通知通道。
  Handle(Client *c, int fd);
  // 析构只释放参数，运行期资源由 finalize 显式清理。
  ~Handle();

  // 准备参数、线程局部键和 Client 回调，尚未连接内核挂载点。
  int init(int argc, const char *argv[]);
  // 检查本地路径并将会话接入内核。
  int start();
  // 运行所选的单线程或多线程请求循环。
  int loop();
  // 按版本拆除会话及其通道，最后撤销线程局部键。
  void finalize();

  // 从内核节点号恢复快照视图，自建映射缺失时返回 CEPH_MAXSNAP。
  uint64_t fino_snap(uint64_t fino);
  // 为属性回复和反向失效通知生成一致的内核节点号。
  uint64_t make_fake_ino(inodeno_t ino, snapid_t snapid);
  // 按内核节点号取得低层引用，找不到时由具体请求决定是否补查。
  Inode * iget(fuse_ino_t fino);
  // 交还本次操作临时持有的一份低层引用。
  void iput(Inode *in);

  // 非零时由连接初始化回调通知等待的父进程。
  int fd_on_success;
  // 借用主流程管理的客户端，生命周期覆盖会话回调。
  Client *client;

  // 会话创建前为空，启动失败时用于判断已取得哪些资源。
  struct fuse_session *se = nullptr;
// 第三版用 opts 保存路径和线程参数并单存连接选项，旧版分别保存通道与挂载路径。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  struct fuse_cmdline_opts opts;
  struct fuse_conn_info_opts *conn_opts;
#else
  struct fuse_chan *ch = nullptr;
  char *mountpoint = nullptr;
#endif

  // 串行化快照标签查询、回收和双向更新，防止并发查找与失效通知看到半次替换。
  ceph::mutex stag_lock = ceph::make_mutex("fuse_ll.cc stag_lock");

  // a map of <ceph ino, fino stag/snapid map>
  // 外层按 Ceph inode 号隔离标签空间，内层两个方向的索引共用上面的锁。
  std::unordered_map<uint64_t, struct ceph_fuse_fake_inode_stag> g_fino_maps;

  // 每个工作线程分别记录正在分派的请求，避免并发回调串用身份。
  pthread_key_t fuse_req_key = 0;
  // 进入请求处理时覆盖本线程上一次留下的指针。
  void set_fuse_req(fuse_req_t);
  // 供同线程的中断注册和权限掩码回调取回当前请求。
  fuse_req_t get_fuse_req();

  // 保存解析后留给会话创建的参数，由析构函数释放。
  struct fuse_args args;
};

// 挂载前探测路径是否已有 Ceph FUSE 实例，非 Linux 分支直接返回未检出。
#if defined(__linux__)
static int already_fuse_mounted(const char *path, bool &already_mounted)
{
  struct statx path_statx;
  struct statx parent_statx;
  char path_copy[PATH_MAX] = {0};
  char *parent_path = NULL;
  int err = 0;

  // 探测结果和系统调用错误分开传递，只有明确命中才置真。
  already_mounted = false;

  // dirname 可能改写参数，用副本求父路径以保留原路径供后续查询。
  strncpy(path_copy, path, sizeof(path_copy)-1);
  parent_path = dirname(path_copy);

  // get stat information for original path
  // 不要求同步远端属性，查询失败时保存正错误号交给启动流程。
  if (-1 == statx(AT_FDCWD, path, AT_STATX_DONT_SYNC, STATX_INO, &path_statx)) {
    err = errno;
    derr << "fuse_ll: already_fuse_mounted: statx(" << path << ") failed with error "
      << cpp_strerror(err) << dendl;
    return err;
  }

  // if path isn't directory, then it can't be a mountpoint.
  // 目标缺少目录类型位时直接拒绝挂载。
  if (!(path_statx.stx_mode & S_IFDIR)) {
    err = EINVAL;
    derr << "fuse_ll: already_fuse_mounted: "
      << path << " is not a directory" << dendl;
    return err;
  }

  // get stat information for parent path
  // 父路径的设备号和 inode 是判定挂载边界的参照，查询失败也停止启动。
  if (-1 == statx(AT_FDCWD, parent_path, AT_STATX_DONT_SYNC, STATX_INO, &parent_statx)) {
    err = errno;
    derr << "fuse_ll: already_fuse_mounted: statx(" << parent_path << ") failed with error "
      << cpp_strerror(err) << dendl;
    return err;
  }

  // if original path and parent have different device ids,
  // then the path is a mount point
  // or, if they refer to the same path, then it's probably
  // the root directory '/' and therefore path is a mountpoint
  // 跨设备或与父路径指向同一节点时才继续核对文件系统类型。
  if( path_statx.stx_dev_major != parent_statx.stx_dev_major ||
      path_statx.stx_dev_minor != parent_statx.stx_dev_minor ||
      ( path_statx.stx_dev_major == parent_statx.stx_dev_major &&
	path_statx.stx_dev_minor == parent_statx.stx_dev_minor &&
	path_statx.stx_ino == parent_statx.stx_ino
      )
    ) {
    struct statfs path_statfs;
    // 文件系统信息读取失败时无法完成探测，不能按未挂载继续。
    if (-1 == statfs(path, &path_statfs)) {
      err = errno;
      derr << "fuse_ll: already_fuse_mounted: statfs(" << path << ") failed with error "
        << cpp_strerror(err) << dendl;
      return err;
    }

    // 其他类型的挂载不进入 Ceph 客户端标识检查。
    if(FUSE_SUPER_MAGIC == path_statfs.f_type) {
      // if getxattr returns positive length means value exist for ceph.client_id
      // then ceph fuse is already mounted on path
      char client_id[128] = {0};
      // 只有读到非空标识才算命中，属性为空或读取失败都保持未检出。
      if (getxattr(path, _CEPH_CLIENT_ID, &client_id, sizeof(client_id)) > 0) {
	already_mounted = true;
	derr << path << " already mounted by " << client_id << dendl;
      }
    }
  }

  // 返回探测状态，由 start 将命中结果另行转成 EBUSY。
  return err;
}
#else // non-linux platforms
static int already_fuse_mounted(const char *path, bool &already_mounted)
{
  already_mounted = false;
  return 0;
}
#endif

// 分两次读取请求进程的补充组，返回组数或负错误号。
static int getgroups(fuse_req_t req, gid_t **sgids)
{
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
  ceph_assert(sgids);
  // 先询问组数，避免为每个请求固定分配最大组表。
  int c = fuse_req_getgroups(req, 0, NULL);
  // 首次查询失败时还没有需要移交的数组。
  if (c < 0) {
    return c;
  }
  // 没有补充组时保留请求上下文中的主组即可。
  if (c == 0) {
    return 0;
  }

  // 按组数分配数组，内存不足通过负错误号通知上层。
  gid_t *gids = new (std::nothrow) gid_t[c];
  if (!gids) {
    return -get_sys_errno(ENOMEM);
  }
  // 第二次查询才填入实际组号，失败时由本函数回收数组。
  c = fuse_req_getgroups(req, c, gids);
  if (c < 0) {
    delete[] gids;
  } else {
    // 成功时将数组交给调用者，正计数时由 UserPerm 接管。
    *sgids = gids;
  }
  return c;
#endif
  // 缺少查询接口的旧版本按未实现报告。
  return -get_sys_errno(ENOSYS);
}

// 按挂载配置补全请求身份，取组失败时仍以原有身份继续。
static void get_fuse_groups(UserPerm& perms, fuse_req_t req)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)fuse_req_userdata(req);
  // 仅启用补充组查询的挂载需要额外访问请求进程的组信息。
  if (cfuse->client->cct->_conf.get_val<bool>("fuse_set_user_groups")) {
    gid_t *gids = NULL;
    // 接收组数组及实际计数，零表示无需扩展身份。
    int count = getgroups(req, &gids);

    if (count > 0) {
      // 正计数时交由权限对象管理，析构时释放数组。
      perms.init_gids(gids, count);
    // 查询错误只记录，不在此处提前回复请求。
    } else if (count < 0) {
      derr << __func__ << ": getgroups failed: " << cpp_strerror(-count)
	   << dendl;
    }
  }
}


// 从会话用户数据恢复挂载实例，并建立本线程的回调上下文。
static CephFuse::Handle *fuse_ll_req_prepare(fuse_req_t req)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)fuse_req_userdata(req);
  // 在调用 Client 前登记请求，以便它同步回调获取掩码或注册中断。
  cfuse->set_fuse_req(req);
  return cfuse;
}

// 在给定父目录中查找一个名称，成功后为内核保留子项引用。
static void fuse_ll_lookup(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  // 先绑定当前请求，再从内核上下文取得发起者身份。
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct fuse_entry_param fe;
  // 优先在客户端缓存中取得父目录的临时引用。
  Inode *i2, *i1 = cfuse->iget(parent); // see below
  int r;
  // 用请求进程的用户和主组初始化权限，再按配置补充组列表。
  UserPerm perms(ctx->uid, ctx->gid);
  get_fuse_groups(perms, req);

  // 缓存没有父节点时，此入口允许按编号补查。
  if (!i1)
  {
    // 原样传入父编号，lookup_ino 按非快照视图构造查询。
    r = cfuse->client->lookup_ino(parent, perms, &i1);
    // 父目录补查失败就结束请求，此时尚无子项可返回。
    if (r < 0) {
      fuse_reply_err(req, get_sys_errno(-r));
      return;
    }
  }

  // 清零使目录项和属性的有效期均为零，后续路径访问需要重新验证。
  memset(&fe, 0, sizeof(fe));
  // Client 按策略检查搜索权，目录缓存无法满足时再由元数据请求向 MDS 查找。
  r = cfuse->client->ll_lookup(i1, name, &fe.attr, &i2, perms);
  // 成功路径已填充属性并为子节点增加一份低层引用。
  if (r >= 0) {
    // 用属性中的 inode 和快照编号生成内核节点号，设备节点另行转换设备号。
    fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
    fe.attr.st_rdev = new_encode_dev(fe.attr.st_rdev);
    // 将子项身份和属性一并交给内核，后续由 forget 归还查找引用。
    fuse_reply_entry(req, &fe);
  } else {
    // 查找失败只传递错误号，不发布未填充的目录项。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // XXX NB, we dont iput(i2) because FUSE will do so in a matching
  // fuse_ll_forget()
  // 父目录只在本次查询期间使用，两种结果都要交还。
  cfuse->iput(i1);
}

// 合并归还内核遗忘的查找次数和本次定位 inode 新增的引用。
// fuse3 has changed forget function signature
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
static void fuse_ll_forget(fuse_req_t req, fuse_ino_t ino,
			   uint64_t nlookup)
#else
static void fuse_ll_forget(fuse_req_t req, fuse_ino_t ino,
			   long unsigned nlookup)
#endif
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  // 再次按节点号取引用，因此存在时要在内核给出的计数上加一。
  Inode *in = cfuse->iget(ino);
  if (in)
    cfuse->client->ll_forget(in, nlookup+1);
  // 即使节点已不在缓存，遗忘请求也只结束上下文而不发送普通应答。
  fuse_reply_none(req);
}

// 按节点号读取属性，无需依赖已打开的文件句柄。
static void fuse_ll_getattr(fuse_req_t req, fuse_ino_t ino,
			    struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct stat stbuf;
  UserPerm perms(ctx->uid, ctx->gid);
  // 无法还原节点时直接返回无效参数，此路径不补查父目录。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 按当前请求补充身份，供属性获取时使用。
  get_fuse_groups(perms, req);

  (void) fi; // XXX

  // 由 Client 根据已有能力和缓存决定是否刷新属性。
  int r = cfuse->client->ll_getattr(in, &stbuf, perms);
  if (r == 0) {
    // 成功时将快照视图编码进返回的 inode 号并转换设备编号。
    stbuf.st_ino = cfuse->make_fake_ino(stbuf.st_ino, stbuf.st_dev);
    stbuf.st_rdev = new_encode_dev(stbuf.st_rdev);
    // 属性有效期为零，不能据此认为 Client 自身也禁用了缓存。
    fuse_reply_attr(req, &stbuf, 0);
  } else
    fuse_reply_err(req, get_sys_errno(-r));


  // 查询成功和失败都不再需要本次取得的引用。
  cfuse->iput(in); // iput required
}

// 只修改内核显式选中的属性，并返回 Client 回填的结果。
static void fuse_ll_setattr(fuse_req_t req, fuse_ino_t ino, struct stat *attr,
			    int to_set, struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  // 先固定待修改节点，缺失时不能对空对象执行属性更新。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 按请求组身份进行后续属性修改检查。
  get_fuse_groups(perms, req);

  // 从空掩码开始逐项转换，未指定的属性即使在结构中有值也不提交。
  int mask = 0;
  if (to_set & FUSE_SET_ATTR_MODE) mask |= CEPH_SETATTR_MODE;
  if (to_set & FUSE_SET_ATTR_UID) mask |= CEPH_SETATTR_UID;
  if (to_set & FUSE_SET_ATTR_GID) mask |= CEPH_SETATTR_GID;
  // 分开标记修改时间、访问时间和以字节计的文件大小。
  if (to_set & FUSE_SET_ATTR_MTIME) mask |= CEPH_SETATTR_MTIME;
  if (to_set & FUSE_SET_ATTR_ATIME) mask |= CEPH_SETATTR_ATIME;
  if (to_set & FUSE_SET_ATTR_SIZE) mask |= CEPH_SETATTR_SIZE;
// 支持时另传取当前时间的标志，以区别于请求给出的具体时间戳。
#if !defined(__APPLE__)
  if (to_set & FUSE_SET_ATTR_MTIME_NOW) mask |= CEPH_SETATTR_MTIME_NOW;
  if (to_set & FUSE_SET_ATTR_ATIME_NOW) mask |= CEPH_SETATTR_ATIME_NOW;
#endif

  // 模式、属主、时间和截断请求共用一次低层属性更新入口。
  int r = cfuse->client->ll_setattr(in, attr, mask, perms);
  // 成功时返回更新后的属性且有效期为零，失败时仅回复转换后的错误。
  if (r == 0)
    fuse_reply_attr(req, attr, 0);
  else
    fuse_reply_err(req, get_sys_errno(-r));

  // 更新结果已交给内核，此处归还目标引用。
  cfuse->iput(in); // iput required
}

// XATTRS

// 按名称写入扩展属性，二进制值的边界由字节数给出。
static void fuse_ll_setxattr(fuse_req_t req, fuse_ino_t ino, const char *name,
			     const char *value, size_t size, 
			     int flags
#if defined(__APPLE__)
			     ,uint32_t pos
#endif
  )
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  // 先确认目标仍可引用，找不到时不发起属性写入。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 将补充组纳入属性权限检查所用的请求身份。
  get_fuse_groups(perms, req);

  // 透传创建或替换标志，访问 ACL 与模式位的协调由 Client 负责。
  int r = cfuse->client->ll_setxattr(in, name, value, size, flags, perms);
  // 写入只返回状态，零和取正后的错误共用一条回复路径。
  fuse_reply_err(req, get_sys_errno(-r));

  // 属性写入不产生新的查找引用，交还本次取得的节点。
  cfuse->iput(in); // iput required
}

// 按内核给出的容量查询扩展属性名列表或其所需空间。
static void fuse_ll_listxattr(fuse_req_t req, fuse_ino_t ino, size_t size)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  // 缓冲区容量以字节计，零容量用于探测长度。
  char buf[size];
  UserPerm perms(ctx->uid, ctx->gid);
  Inode *in = cfuse->iget(ino);
  // 缺少节点时不能把查询失败当成空列表。
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 让列表查询使用调用者的完整组身份。
  get_fuse_groups(perms, req);

  // 返回值表示名称列表占用的总字节数或负错误号。
  int r = cfuse->client->ll_listxattr(in, buf, size, perms);
  // 探测成功只回长度，有缓冲区时仅发送实际写入的字节。
  if (size == 0 && r >= 0)
    fuse_reply_xattr(req, r);
  else if (r >= 0) 
    fuse_reply_buf(req, buf, r);
  else
    // 容量不足等错误直接报告，不能把截断的名称列表当作成功结果。
    fuse_reply_err(req, get_sys_errno(-r));

  // 两种查询模式都只临时持有 inode。
  cfuse->iput(in); // iput required
}

// 读取单个扩展属性，区分查询长度与读取实际内容。
static void fuse_ll_getxattr(fuse_req_t req, fuse_ino_t ino, const char *name,
			     size_t size
#if defined(__APPLE__)
			     ,uint32_t position
#endif
  )
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  char buf[size];
  UserPerm perms(ctx->uid, ctx->gid);
  // 无法解析内核节点号时返回参数错误，尚未查询属性是否存在。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 补齐传给单属性读取接口的请求身份。
  get_fuse_groups(perms, req);

  // 由 Client 按名称取值，允许属性内容含零字节。
  int r = cfuse->client->ll_getxattr(in, name, buf, size, perms);
  // 只有成功的零容量查询才使用长度回复。
  if (size == 0 && r >= 0)
    fuse_reply_xattr(req, r);
  else if (r >= 0)
    // 返回实际值长度，不能按字符串结束符裁剪属性。
    fuse_reply_buf(req, buf, r);
  else
    // 未找到属性等错误即使发生在探测阶段也要告知内核。
    fuse_reply_err(req, get_sys_errno(-r));

  // 回复后释放节点，栈上缓冲区不跨请求保留。
  cfuse->iput(in); // iput required
}

// 通过独立的删除接口移除属性，写入空值具有不同语义。
static void fuse_ll_removexattr(fuse_req_t req, fuse_ino_t ino,
				const char *name)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  Inode *in = cfuse->iget(ino);
  // 目标节点缺失时直接结束，不尝试按属性名查找文件。
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 补充组参与后续删除权限检查。
  get_fuse_groups(perms, req);

  // 把名称和调用身份交给 Client，直接按操作状态应答。
  int r = cfuse->client->ll_removexattr(in, name, perms);
  fuse_reply_err(req, get_sys_errno(-r));

  // 删除的是属性，本次 inode 引用仍须交还。
  cfuse->iput(in); // iput required
}

// 建立可跨多次目录读取复用的遍历句柄。
static void fuse_ll_opendir(fuse_req_t req, fuse_ino_t ino,
			    struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  void *dirp;
  // 先按目录节点号取临时引用，失败时不产生遍历状态。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 将请求的补充组一并传给目录打开路径。
  get_fuse_groups(perms, req);

  // 按打开标志取得目录游标，只有成功时输出指针才可使用。
  int r = cfuse->client->ll_opendir(in, fi->flags, (dir_result_t **)&dirp,
				    perms);
  if (r >= 0) {
    // 把游标作为不透明值交给内核，后续读取和关闭都从 fh 恢复它。
    fi->fh = (uint64_t)dirp;
    fuse_reply_open(req, fi);
  } else {
    // 打开失败时只回复错误，不能发布未初始化的游标。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // 遍历句柄与临时节点引用分别管理，后者在本次请求结束时归还。
  cfuse->iput(in); // iput required
}

// 读取符号链接保存的目标文本，不继续解析目标路径。
static void fuse_ll_readlink(fuse_req_t req, fuse_ino_t ino)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  char buf[PATH_MAX + 1];  // leave room for a null terminator
  UserPerm perms(ctx->uid, ctx->gid);
  Inode *in = cfuse->iget(ino);
  // 找不到链接节点时无需分配额外的目标引用。
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 以请求进程身份读取链接，给字符串结束符留出一个字节。
  get_fuse_groups(perms, req);
  int r = cfuse->client->ll_readlink(in, buf, sizeof(buf) - 1, perms);
  if (r >= 0) {
    // Client 返回的是字节数，传给字符串回复接口前要补终止符。
    buf[r] = '\0';
    fuse_reply_readlink(req, buf);
  } else {
    // 负返回值只能作为错误号，不能用作缓冲区下标。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // 目标文本已回复，归还链接节点引用。
  cfuse->iput(in); // iput required
}

// 在父目录下创建指定类型的节点，并把新目录项交给内核。
static void fuse_ll_mknod(fuse_req_t req, fuse_ino_t parent, const char *name,
			  mode_t mode, dev_t rdev)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct fuse_entry_param fe;
  UserPerm perms(ctx->uid, ctx->gid);
  // 固定创建位置，父目录缺失时直接拒绝请求。
  Inode *i2, *i1 = cfuse->iget(parent);
  if (!i1) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 补充调用者所属组，供父目录权限检查使用。
  get_fuse_groups(perms, req);

  // 新目录项和属性均不设置额外的内核缓存时长。
  memset(&fe, 0, sizeof(fe));

  // 先把请求中的设备编号还原到 Client 格式，再提交名称和类型。
  int r = cfuse->client->ll_mknod(i1, name, mode, new_decode_dev(rdev),
				  &fe.attr, &i2, perms);
  if (r == 0) {
    // 用实际创建结果生成节点号，设备号在回复前转换回内核格式。
    fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
    fe.attr.st_rdev = new_encode_dev(fe.attr.st_rdev);
    fuse_reply_entry(req, &fe);
  } else {
    // 创建失败没有可交给内核的子项，只回复错误状态。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // XXX NB, we dont iput(i2) because FUSE will do so in a matching
  // fuse_ll_forget()
  // 子项留给后续遗忘请求，父目录在这里归还。
  cfuse->iput(i1); // iput required
}

// 创建普通目录或快照，按配置在快照创建前同步挂载点。
static void fuse_ll_mkdir(fuse_req_t req, fuse_ino_t parent, const char *name,
			  mode_t mode)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  Inode *i2, *i1;
  struct fuse_entry_param fe;

  // 清空回复中的缓存期限，再按请求身份准备创建所需权限。
  memset(&fe, 0, sizeof(fe));
  UserPerm perm(ctx->uid, ctx->gid);
  get_fuse_groups(perm, req);
// 支持 syncfs 时，仅快照目录下的多线程挂载且显式启用同步才执行预刷新。
#ifdef HAVE_SYS_SYNCFS
  auto fuse_multithreaded = cfuse->client->cct->_conf.get_val<bool>(
    "fuse_multithreaded");
  auto fuse_syncfs_on_mksnap = cfuse->client->cct->_conf.get_val<bool>(
    "fuse_syncfs_on_mksnap");
  // 同步自身挂载可能产生新请求，需要其他工作线程继续服务。
  if (cfuse->fino_snap(parent) == CEPH_SNAPDIR &&
      fuse_multithreaded && fuse_syncfs_on_mksnap) {
    int err = 0;
// 用当前版本保存的本地路径打开挂载目录，取得同步整个文件系统所需的描述符。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
    int fd = ::open(cfuse->opts.mountpoint, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
#else
    int fd = ::open(cfuse->mountpoint, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
#endif
    // 打开失败保存系统错误，避免向无效描述符发起同步。
    if (fd < 0) {
      err = errno;
    } else {
      // 在请求创建快照之前等待同步返回，失败时先保留错误再关闭目录。
      int r = ::syncfs(fd);
      if (r < 0)
	err = errno;
      ::close(fd);
    }
    // 打开或同步任一步失败都直接回复系统错误，不再调用 ll_mkdir。
    if (err) {
      fuse_reply_err(req, err);
      return;
    }
  }
#endif

  // 预同步结束后再获取父目录引用，避免跨同步持有它。
  i1 = cfuse->iget(parent);
  if (!i1) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // Client 根据父目录视图区分普通目录创建和快照创建。
  int r = cfuse->client->ll_mkdir(i1, name, mode, &fe.attr, &i2, perm);
  if (r == 0) {
    // 成功后从新节点属性生成包含视图信息的目录项回复。
    fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
    fe.attr.st_rdev = new_encode_dev(fe.attr.st_rdev);
    fuse_reply_entry(req, &fe);
  } else {
    // 失败时不发布新目录项，已做的预同步不会撤销。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // XXX NB, we dont iput(i2) because FUSE will do so in a matching
  // fuse_ll_forget()
  // 仅交还父目录，创建所得子项引用留给内核。
  cfuse->iput(i1); // iput required
}

// 按父目录和名称删除链接，已打开句柄的生命周期由 release 管理。
static void fuse_ll_unlink(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perm(ctx->uid, ctx->gid);
  // 固定父目录，缺失时无法解释相对名称。
  Inode *in = cfuse->iget(parent);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 用请求者的组集合检查删除所需权限。
  get_fuse_groups(perm, req);

  // 交由 Client 解析待删名称，返回值直接决定请求状态。
  int r = cfuse->client->ll_unlink(in, name, perm);
  fuse_reply_err(req, get_sys_errno(-r));

  // 此处只释放父目录引用，不代替内核遗忘被删节点。
  cfuse->iput(in); // iput required
}

// 删除指定父目录下的目录项，由 Client 判定普通目录或快照语义。
static void fuse_ll_rmdir(fuse_req_t req, fuse_ino_t parent, const char *name)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  // 父节点无法还原时不执行目录删除。
  Inode *in = cfuse->iget(parent);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 为目录修改操作补充请求组信息。
  get_fuse_groups(perms, req);

  // 使用目录删除接口，非空等失败原因按错误表返回。
  int r = cfuse->client->ll_rmdir(in, name, perms);
  fuse_reply_err(req, get_sys_errno(-r));

  // 目录删除即使失败也要归还父节点。
  cfuse->iput(in); // iput required
}

// 将调用者给出的目标文本保存到新建的符号链接中。
static void fuse_ll_symlink(fuse_req_t req, const char *existing,
			    fuse_ino_t parent, const char *name)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct fuse_entry_param fe;
  UserPerm perms(ctx->uid, ctx->gid);
  // 需要定位的是新链接所在目录，目标路径无需预先存在。
  Inode *i2, *i1 = cfuse->iget(parent);
  if (!i1) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 创建链接使用发起者的身份和组列表。
  get_fuse_groups(perms, req);

  // 保持新链接目录项与属性的超时值为零。
  memset(&fe, 0, sizeof(fe));

  // 将新名称和目标文本调整为 Client 所需的参数顺序。
  int r = cfuse->client->ll_symlink(i1, name, existing, &fe.attr, &i2, perms);
  if (r == 0) {
    // 根据链接自身的属性构造回复，避免误用目标节点标识。
    fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
    fe.attr.st_rdev = new_encode_dev(fe.attr.st_rdev);
    fuse_reply_entry(req, &fe);
  } else {
    // 创建错误只返回状态，不发布链接属性。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // XXX NB, we dont iput(i2) because FUSE will do so in a matching
  // fuse_ll_forget()
  // 成功时子项的查找引用随目录项保留，本次只归还父目录。
  cfuse->iput(i1); // iput required
}

// 同时定位旧、新父目录后改名，第三版传入非零扩展标志时提前拒绝。
static void fuse_ll_rename(fuse_req_t req, fuse_ino_t parent, const char *name,
			   fuse_ino_t newparent, const char *newname
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                           , unsigned int flags
#endif
                           )
{
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  // cephfs does not support renameat2 flavors; follow same logic as done in
  // kclient's ceph_rename()
  if (flags) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }
#endif

  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perm(ctx->uid, ctx->gid);
  // 分别获取两端引用，即使在同一目录内改名也执行两次获取。
  Inode *in = cfuse->iget(parent);
  Inode *nin = cfuse->iget(newparent);
  // 任一端缺失就返回，此分支没有交还另一端可能已取得的引用。
  if (!in || !nin) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 两端的权限判定使用同一个请求身份。
  get_fuse_groups(perm, req);

  // 将两个目录和名称对一次性交给 Client，避免拆成独立删除与创建。
  int r = cfuse->client->ll_rename(in, name, nin, newname, perm);
  fuse_reply_err(req, get_sys_errno(-r));

  // 进入改名调用后无论结果如何都配对归还两份引用。
  cfuse->iput(in); // iputs required
  cfuse->iput(nin);
}

// 给已有 inode 增加名称，并为内核构造包含最新属性的目录项。
static void fuse_ll_link(fuse_req_t req, fuse_ino_t ino, fuse_ino_t newparent,
			 const char *newname)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct fuse_entry_param fe;
  // 分别固定源文件和新名称所在目录。
  Inode *in = cfuse->iget(ino);
  Inode *nin = cfuse->iget(newparent);
  // 任一节点缺失时直接返回，未走到后面的引用清理。
  if (!in || !nin) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 初始化零超时目录项，并准备创建和回读属性共用的身份。
  memset(&fe, 0, sizeof(fe));
  UserPerm perm(ctx->uid, ctx->gid);
  get_fuse_groups(perm, req);

  /*
   * Note that we could successfully link, but then fail the subsequent
   * getattr and return an error. Perhaps we should ignore getattr errors,
   * but then how do we tell FUSE that the attrs are bogus?
   */
  // 先创建硬链接，只有这一步成功才有新目录项可报告。
  int r = cfuse->client->ll_link(in, nin, newname, perm);
  if (r == 0) {
    // 再读源节点的更新属性，此步失败不会撤销已经建立的链接。
    r = cfuse->client->ll_getattr(in, &fe.attr, perm);
    if (r == 0) {
      // 两步都成功才回复新名称对应的节点号和设备属性。
      fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
      fe.attr.st_rdev = new_encode_dev(fe.attr.st_rdev);
      fuse_reply_entry(req, &fe);
    }
  }

  // 任一步失败都没有向内核交付新引用，需要回收源节点引用。
  if (r != 0) {
    /*
     * Many ll operations in libcephfs return an extra inode reference, but
     * ll_link currently does not. Still, FUSE needs one for the new dentry,
     * so we commandeer the reference taken earlier when ll_link is successful.
     * On error however, we must put that reference.
     */
    // 未能交付目录项时归还源引用，成功时这份引用由新目录项的 forget 回收。
    cfuse->iput(in);
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // 新父目录始终只是本次操作的定位依据。
  cfuse->iput(nin);
}

// 打开已有节点，成功后将 Client 文件句柄和内核页缓存策略一起返回。
static void fuse_ll_open(fuse_req_t req, fuse_ino_t ino,
			 struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  Fh *fh = NULL;
  UserPerm perms(ctx->uid, ctx->gid);
  // 找不到目标时直接报错，不会生成可供后续读写的句柄。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 打开时收集请求者组信息，后续读写通过文件句柄关联打开身份。
  get_fuse_groups(perms, req);

  // 透传打开标志，由 Client 检查访问条件并建立 Fh。
  int r = cfuse->client->ll_open(in, fi->flags, &fh, perms);
  if (r == 0) {
    // 内核只保存指针的数值，直到 release 才由 Client 回收句柄。
    fi->fh = (uint64_t)fh;
// 支持时优先用 direct_io 绕过内核页缓存，否则启用失效回调时允许跨打开保留缓存。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
    auto fuse_disable_pagecache = cfuse->client->cct->_conf.get_val<bool>(
      "fuse_disable_pagecache");
    auto fuse_use_invalidate_cb = cfuse->client->cct->_conf.get_val<bool>(
      "fuse_use_invalidate_cb");
    // 此处的直接读写标志只交给 FUSE，不会修改传给 ll_open 的打开标志。
    if (fuse_disable_pagecache)
      fi->direct_io = 1;
    else if (fuse_use_invalidate_cb)
      fi->keep_cache = 1;
#endif
    // 内核从这次回复取得后续读写所用的 fh。
    fuse_reply_open(req, fi);
  } else {
    // 打开失败不交付句柄，错误由统一映射转换。
    fuse_reply_err(req, get_sys_errno(-r));
  }

  // 打开句柄有自己的生命周期，无需继续持有本次 iget 的引用。
  cfuse->iput(in); // iput required
}

// 从已打开文件读取指定字节范围，尽量直接以分段缓冲区应答。
static void fuse_ll_read(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
			 struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  // 从内核回传值恢复打开时的句柄，读结果由本地缓冲链持有。
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);
  bufferlist bl;
  // 按字节偏移和长度读取，缓存读由 ObjectCacher 按文件布局拆出对象区间。
  int r = cfuse->client->ll_read(fh, off, size, &bl);
  // 非负结果包括短读和文件末尾，按实际缓冲链组织回复。
  if (r >= 0) {
    vector<iovec> iov;
    size_t len;
    struct fuse_bufvec *bufv;

    // 分段数超出向量接口上限时先合并数据，减少描述符数量。
    if (bl.get_num_buffers() > IOV_MAX)
      bl.rebuild();

    // 导出引用原有数据的向量，回复结束前必须保持缓冲链有效。
    bl.prepare_iov(&iov);
    // 结构自身已有一个缓冲槽，只为其余描述符追加空间。
    len = sizeof(struct fuse_bufvec) + sizeof(struct fuse_buf) * (iov.size() - 1);
    // 仅分配描述符数组，分配失败仍可用已有向量应答。
    bufv = (struct fuse_bufvec *)calloc(1, len);
    if (bufv) {
      int i = 0;
      // 按原顺序记录每段的地址和字节数，避免逐段复制文件内容。
      bufv->count = iov.size();
      for (auto &v: iov) {
        bufv->buf[i].mem = v.iov_base;
        bufv->buf[i++].size = v.iov_len;
      }
      // 请求允许移动缓冲区，实际传输方式取决于连接能力。
      fuse_reply_data(req, bufv, FUSE_BUF_SPLICE_MOVE);
      // 回复返回后只释放描述符，并立即结束以免再走备用回复。
      free(bufv);
      return;
    }
    // 分配失败时在向量头部留出协议头位置，再走向量回复接口。
    iov.insert(iov.begin(), {0}); // the first one is reserved for fuse_out_header
    fuse_reply_iov(req, &iov[0], iov.size());
  } else
    // 读取错误不发送缓冲链中的内容。
    fuse_reply_err(req, get_sys_errno(-r));
}

// 向已打开文件写入指定字节范围，按实际接受的长度应答。
static void fuse_ll_write(fuse_req_t req, fuse_ino_t ino, const char *buf,
			   size_t size, off_t off, struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  // 使用打开时保存的文件句柄，写入位置取自本次请求。
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);
  // Client 复制输入字节，启用对象缓存并取得缓冲或延迟读写能力时可走缓冲写路径。
  int r = cfuse->client->ll_write(fh, off, size, buf);
  // 非负值表示已接受的字节数，缓存写回时才由 ObjecterWriteback 向 Objecter 提交对象操作。
  if (r >= 0)
    // 按实际写入量而非请求长度应答，此时不保证所有对象已经提交。
    fuse_reply_write(req, r);
  else
    // 写入失败只返回系统错误，不将负值解释成长度。
    fuse_reply_err(req, get_sys_errno(-r));
}

// 在关闭描述符时报告该文件句柄上记录的异步错误。
static void fuse_ll_flush(fuse_req_t req, fuse_ino_t ino,
			  struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);
  // ll_flush 取走挂起错误，不在这里等待数据写回或释放句柄。
  int r = cfuse->client->ll_flush(fh);
  fuse_reply_err(req, get_sys_errno(-r));
}

// 可用时注册控制请求，先排除兼容模式，再按命令号区分布局和加密操作。
#ifdef FUSE_IOCTL_COMPAT
static void fuse_ll_ioctl(fuse_req_t req, fuse_ino_t ino,
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 5)
                          unsigned int cmd,
#else
                          int cmd,
#endif
                          void *_arg, struct fuse_file_info *fi,
			  unsigned flags, const void *in_buf, size_t in_bufsz, size_t out_bufsz)
{
  // 从当前请求取得挂载实例及发起者身份，密钥增删使用该用户编号。
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);

  // 不处理兼容进程的参数布局，直接报告未实现。
  if (flags & FUSE_IOCTL_COMPAT) {
    fuse_reply_err(req, ENOSYS);
    return;
  }

  // 统一命令号的有符号差异，未接入的命令走默认错误分支。
  switch (static_cast<unsigned>(cmd)) {
    // 读取文件布局参数，不执行文件偏移到具体对象或 OSD 的映射。
    case CEPH_IOC_GET_LAYOUT: {
      file_layout_t layout;
      struct ceph_ioctl_layout l;
      Fh *fh = (Fh*)fi->fh;
      // Client 在自身锁内复制句柄关联 inode 的当前布局。
      cfuse->client->ll_file_layout(fh, &layout);
      // 条带单元和对象大小以字节计，条带数表示一轮跨越的对象数。
      l.stripe_unit = layout.stripe_unit;
      l.stripe_count = layout.stripe_count;
      l.object_size = layout.object_size;
      // 数据池只返回编号，保留字段在本分支没有赋值。
      l.data_pool = layout.pool_id;
      // 按固定接口结构大小应答，查询没有额外的对象读写。
      fuse_reply_ioctl(req, 0, &l, sizeof(struct ceph_ioctl_layout));
    }
    break;
// Linux 还按命令区分策略读写和密钥管理，其他平台直接进入默认分支。
#if defined(__linux__)
    case FS_IOC_GET_ENCRYPTION_POLICY_EX_RESTRICTED:
    case FS_IOC_GET_ENCRYPTION_POLICY_EX: {
      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": in_bufsz=" << in_bufsz << " out_bufsz=" << out_bufsz << dendl;

      struct fscrypt_get_policy_ex_arg out_arg;
      // 这里比较的是策略联合体大小，最终回复还包含策略长度字段。
      if (out_bufsz < sizeof(out_arg.policy)) {
        fuse_reply_err(req, ERANGE);
        break;
      }

      // 经打开句柄取得目标节点，检查它是否已有加密上下文。
      Fh *fh = (Fh*)fi->fh;
      Inode *in = fh->inode.get();

      if (in->is_fscrypt_enabled()) {

        // 将现有上下文转换成第二版策略，转换失败则结束本分支。
        int r = cfuse->client->ll_get_fscrypt_policy_v2(in, &out_arg.policy.v2);

        if (r < 0) {
          // 此处直接传递负返回值，与下方将错误取正的路径不同。
          fuse_reply_err(req, r);
	  break;
        }

        // 在回复中标明策略区大小，再返回整个结果结构。
        out_arg.policy_size = sizeof(out_arg.policy);

        fuse_reply_ioctl(req, 0, &out_arg, sizeof(out_arg));
        break;
      }

      // 未启用加密时没有可返回的策略。
      fuse_reply_err(req, ENODATA);
    }
    break;
    case FS_IOC_ADD_ENCRYPTION_KEY64:
    case FS_IOC_ADD_ENCRYPTION_KEY: {
      // 两种添加命令都要求输入至少容纳固定参数头。
      if (!in_buf
          || in_bufsz < sizeof(fscrypt_add_key_arg)) {
        fuse_reply_err(req, EFAULT);
        break;
      }

      auto arg = (fscrypt_add_key_arg *)in_buf;

      generic_dout(10) << __FILE__ << ":" << __LINE__ << dendl;

      // 只接受按标识符引用的密钥规格，其他类型报告不支持。
      if (arg->key_spec.type != FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER) {
        fuse_reply_err(req, ENOTSUP);
        break;
      }

      // 内联密钥还需验证头部之后的字节数足以覆盖声明长度。
      if (arg->key_id == 0 &&
          in_bufsz < sizeof(*arg) + arg->raw_size) {
        generic_dout(0) << __FILE__ << ":" << __LINE__ << ": in_bufsz=" << in_bufsz << " too short, expected=" << sizeof(*arg) + arg->raw_size << dendl;
        fuse_reply_err(req, ERANGE);
        break;
      }

      char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
      // 将密钥字节和请求用户交给客户端密钥库，成功时取回标识符。
      int r = cfuse->client->add_fscrypt_key((const char *)arg->raw, arg->raw_size, keyid, ctx->uid);
      if (r < 0) {
        generic_dout(0) << __FILE__ << ":" << __LINE__ << ": failed to create a new key: r=" << r << dendl;
        // 创建失败仅回复错误，不能返回尚未生成的标识符。
        fuse_reply_err(req, -r);
        break;
      }

      // 将标识符填入固定参数头，回复长度不包括尾随的密钥数据。
      memcpy(&arg->key_spec.u.identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);
      fuse_reply_ioctl(req, 0, arg, sizeof(*arg));
      break;
    }
    break;
    case FS_IOC_REMOVE_ENCRYPTION_KEY: {
      // 移除请求缺少完整参数头时不能读取密钥规格。
      if (!in_buf
          || in_bufsz < sizeof(fscrypt_remove_key_arg)) {
        fuse_reply_err(req, EFAULT);
        break;
      }

      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": FS_IOC_REMOVE_ENCRYPTION_KEY ioctl buffer:\n" << fscrypt_hex_str(in_buf, in_bufsz) << dendl;

      auto arg = (fscrypt_remove_key_arg *)in_buf;
      // 移除与添加使用相同的标识符类型约束。
      if (arg->key_spec.type != FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER) {
        fuse_reply_err(req, ENOTSUP);
        break;
      }

      ceph_fscrypt_key_identifier kid;
      // 先验证规格能否构造客户端标识符，失败时不改变密钥库。
      int r = kid.init(arg->key_spec);
      if (r < 0) {
        fuse_reply_err(req, -r);
        break;
      }

      // 按请求用户提交移除操作，由 Client 更新参数中的移除状态。
      r = cfuse->client->remove_fscrypt_key(arg, ctx->uid);
      if (r < 0) {
        fuse_reply_err(req, -r);
        break;
      }

      // 成功时返回带状态的参数结构，供调用者区分移除结果。
      fuse_reply_ioctl(req, 0, arg, sizeof(*arg));
      break;
    }
    case FS_IOC_SET_ENCRYPTION_POLICY:
    case FS_IOC_SET_ENCRYPTION_POLICY_RESTRICTED: {
      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": FS_IOC_SET_ENCRYPTION_POLICY arg=" << (void *)_arg << " in_buf=" << (void *)in_buf << dendl;
      // 设置策略必须有内核转交的输入数据，缺失时报告无效参数。
      if (!in_buf) {
        generic_dout(0) << __FILE__ << ":" << __LINE__ << ": ioctl buffer <none>" << dendl;
        fuse_reply_err(req, EINVAL);
        break;
      }

      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": ioctl buffer:\n" << fscrypt_hex_str(in_buf, in_bufsz) << dendl;

      auto arg = (fscrypt_policy_arg *)in_buf;
      // 在访问版本和策略字段前检查输入是否容纳策略区。
      if (in_bufsz < sizeof(arg->policy)) {
        fuse_reply_err(req, ERANGE);
        break;
      }

      // 版本字段为零代表旧版策略，这里明确报告不支持。
      if (arg->policy.v1.version == 0) {
        fuse_reply_err(req, ENOTSUP);
        break;
      }

      // 除第二版外的其他未知版本按无效参数处理。
      if (arg->policy.v1.version != 2) {
        fuse_reply_err(req, EINVAL);
        break;
      }

      // 通过版本检查后才能按第二版结构解释同一块输入。
      auto& policy = arg->policy.v2;

      Fh *fh = (Fh*)fi->fh;
      Inode *in = fh->inode.get();
      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": XXXX ioctl ino=" << in->ino << dendl;

      // 将策略应用于打开句柄指向的节点，失败时返回取正后的错误号。
      int r = cfuse->client->ll_set_fscrypt_policy_v2(in, policy);
      if (r < 0) {
        fuse_reply_err(req, -r);
        break;
      }

      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": set fscrypt policy: success" << dendl;

      // 设置成功只需返回状态，不附加输出数据。
      fuse_reply_ioctl(req, 0, nullptr, 0);
      break;
    }
    break;
    case FS_IOC_GET_ENCRYPTION_KEY_STATUS: {
      // 状态查询要求输入长度与固定结构完全一致。
      if (!in_buf ||
        in_bufsz != sizeof(fscrypt_get_key_status_arg)) {
        generic_dout(10) << __FILE__ << ":" << __LINE__ << ": ioctl buffer <none>" << dendl;
        fuse_reply_err(req, EINVAL);
        break;
      }

      generic_dout(10) << __FILE__ << ":" << __LINE__ << ": FS_IOC_GET_ENCRYPTION_KEY_STATUS ioctl buffer:\n" << fscrypt_hex_str(in_buf, in_bufsz) << dendl;

      auto arg = (fscrypt_get_key_status_arg *)in_buf;
      // 密钥状态同样只支持按标识符查询。
      if (arg->key_spec.type != FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER) {
        fuse_reply_err(req, ENOTSUP);
        break;
      }

      // 由客户端密钥库填回存在状态和用户数，未找到也可作为正常状态返回。
      int r = cfuse->client->get_fscrypt_key_status(arg);
      if (r < 0) {
        // 此错误回复之后没有提前退出，控制流仍会到达下方回复。
        fuse_reply_err(req, get_sys_errno(-r));
      }

      // 将填回的状态结构交给内核，此处没有再次判断查询结果。
      fuse_reply_ioctl(req, 0, arg, sizeof(*arg));
    }
    break;
#endif
    default:
      // 包括未实现的布局设置和位置查询在内，未知命令均返回无效参数。
      fuse_reply_err(req, EINVAL);
  }
}
#endif

// 支持范围分配时按原模式、文件字节偏移和长度转交打开句柄。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 9)

static void fuse_ll_fallocate(fuse_req_t req, fuse_ino_t ino, int mode,
                              off_t offset, off_t length,
                              struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = (Fh*)fi->fh;
  // 由 Client 解释分配模式，操作只需向内核返回成功或失败。
  int r = cfuse->client->ll_fallocate(fh, mode, offset, length);
  fuse_reply_err(req, get_sys_errno(-r));
}

#endif

// 在内核释放打开实例时结束文件句柄的生命周期。
static void fuse_ll_release(fuse_req_t req, fuse_ino_t ino,
			    struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);
  // Client 从未关闭集合移除句柄并执行释放，回调此后不再访问它。
  int r = cfuse->client->ll_release(fh);
  fuse_reply_err(req, get_sys_errno(-r));
}

// 同步文件数据，是否同时等待元数据由内核的 datasync 决定。
static void fuse_ll_fsync(fuse_req_t req, fuse_ino_t ino, int datasync,
			  struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);
  // 非零仅要求同步数据，完整同步还会按需等待脏能力和未安全完成的元数据请求。
  int r = cfuse->client->ll_fsync(fh, datasync);
  // 启用对象缓存时 Client 会释放客户端锁等待写回，重新取锁并返回后这里才应答。
  fuse_reply_err(req, get_sys_errno(-r));
}

// 单次目录读取共享一个打包上下文，回调逐项推进已用空间。
struct readdir_context {
  // 原请求提供会话用户数据和目录项编码上下文。
  fuse_req_t req;
  // 由外层读取函数分配并在回复后释放，回调只借用。
  char *buf;
  // 内核本次接受的最大字节数。
  size_t size;
  // 已经完整写入的字节数，与目录遍历位置分开维护。
  size_t pos; /* in buf */
  // 当前目录的快照视图，用于合成返回的节点号。
  uint64_t snap;
};

/*
 * return 0 on success, -1 if out of space
 */
// 把一条目录记录编码进剩余空间，放不下时通知遍历方停止。
static int fuse_ll_add_dirent(void *p, struct dirent *de,
			      struct ceph_statx *stx, off_t next_off,
			      Inode *in)
{
  struct readdir_context *c = (struct readdir_context *)p;
  // 从本次读取请求找回相同的节点号映射表。
  CephFuse::Handle *cfuse = (CephFuse::Handle *)fuse_req_userdata(c->req);

  struct stat st;
  // 用目录视图和条目编号合成节点号，再补入类型和设备信息。
  st.st_ino = cfuse->make_fake_ino(stx->stx_ino, c->snap);
  st.st_mode = stx->stx_mode;
  st.st_rdev = new_encode_dev(stx->stx_rdev);

  // 只向编码函数开放尚未用于完整记录的空间。
  size_t room = c->size - c->pos;
  // 将下一条的目录位置写入记录，供后续请求续读。
  size_t entrysize = fuse_add_direntry(c->req, c->buf + c->pos, room,
				       de->d_name, &st, next_off);
  // 返回值是记录所需字节数，空间不足时保持已写位置不变。
  if (entrysize > room)
    return -ENOSPC;

  /* success */
  // 只在整条放得下时推进回复长度。
  c->pos += entrysize;
  return 0;
}

// 按内核给出的目录位置续读，最多返回指定容量内的完整记录。
static void fuse_ll_readdir(fuse_req_t req, fuse_ino_t ino, size_t size,
			    off_t off, struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);

  // 恢复 opendir 留下的目录游标，并按请求位置重新定位。
  dir_result_t *dirp = reinterpret_cast<dir_result_t*>(fi->fh);
  cfuse->client->seekdir(dirp, off);

  struct readdir_context rc;
  rc.req = req;
  // 先解析目录所属快照，未知标签不能用来合成子项编号。
  rc.snap = cfuse->fino_snap(ino);
  if (rc.snap == CEPH_MAXSNAP) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }
  // 按请求字节数准备本轮输出，已写长度从零开始。
  rc.buf = new char[size];
  rc.size = size;
  rc.pos = 0;

  // 同步遍历时把栈上上下文借给每次目录项回调。
  int r = cfuse->client->readdir_r_cb(dirp, fuse_ll_add_dirent, &rc);
  // 缓冲区满也返回已经打包的部分，内核可按末项携带的位置继续。
  if (r == 0 || r == -ENOSPC)  /* ignore ENOSPC from our callback */
    fuse_reply_buf(req, rc.buf, rc.pos);
  else
    // 其他遍历失败只回复错误，不交付部分记录。
    fuse_reply_err(req, get_sys_errno(-r));
  // 无论哪种应答，返回后都可释放本轮缓冲区。
  delete[] rc.buf;
}

// 结束目录遍历，把打开时保存的游标交还 Client。
static void fuse_ll_releasedir(fuse_req_t req, fuse_ino_t ino,
			       struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  dir_result_t *dirp = reinterpret_cast<dir_result_t*>(fi->fh);
  // 此处忽略低层关闭返回值，向内核固定回复成功。
  cfuse->client->ll_releasedir(dirp);
  fuse_reply_err(req, 0);
}

// 同步目录句柄关联的 inode，目录路径不区分仅数据同步。
static void fuse_ll_fsyncdir(fuse_req_t req, fuse_ino_t ino, int datasync,
			     struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  dir_result_t *dirp = reinterpret_cast<dir_result_t*>(fi->fh);
  // ll_fsyncdir 按完整同步等待目录元数据，再将状态交给内核。
  int r = cfuse->client->ll_fsyncdir(dirp);
  fuse_reply_err(req, get_sys_errno(-r));
}

// 对内核送来的权限探测按请求者身份检查目标节点。
static void fuse_ll_access(fuse_req_t req, fuse_ino_t ino, int mask)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  // 节点无法解析时报告无效参数，不能当成权限不足。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 补充组会影响属组和具名组是否匹配。
  get_fuse_groups(perms, req);

  // Client 先处理特权身份，符合条件时检查访问 ACL，没有适用属性再检查模式位。
  int r = cfuse->client->inode_permission(in, perms, mask);
  fuse_reply_err(req, get_sys_errno(-r));
  // 权限探测不创建句柄，应答后即归还引用。
  cfuse->iput(in);
}

// 合并创建和打开操作，一次回复同时移交目录项引用与文件句柄。
static void fuse_ll_create(fuse_req_t req, fuse_ino_t parent, const char *name,
			   mode_t mode, struct fuse_file_info *fi)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  struct fuse_entry_param fe;
  Fh *fh = NULL;
  UserPerm perms(ctx->uid, ctx->gid);
  // 父节点必须先能定位，否则无法按名称创建子项。
  Inode *i1 = cfuse->iget(parent), *i2;
  if (!i1) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 创建权限取自请求身份，默认 ACL 的继承由 Client 决定。
  get_fuse_groups(perms, req);

  // 初始化目录项及属性超时，避免内核沿用未设置的期限。
  memset(&fe, 0, sizeof(fe));

  // pass &i2 for the created inode so that ll_create takes an initial ll_ref
  // 同时请求属性、子节点和打开句柄，Client 为非空的节点输出参数另取引用。
  int r = cfuse->client->ll_create(i1, name, mode, fi->flags, &fe.attr, &i2,
				   &fh, perms);
  if (r == 0) {
    // 成功时分别保存打开实例和内核节点号，二者由不同请求释放。
    fi->fh = (uint64_t)fh;
    fe.ino = cfuse->make_fake_ino(fe.attr.st_ino, fe.attr.st_dev);
// 与单独打开一致，禁止页缓存优先于使用失效通知保留缓存。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
    auto fuse_disable_pagecache = cfuse->client->cct->_conf.get_val<bool>(
      "fuse_disable_pagecache");
    auto fuse_use_invalidate_cb = cfuse->client->cct->_conf.get_val<bool>(
      "fuse_use_invalidate_cb");
    if (fuse_disable_pagecache)
      fi->direct_io = 1;
    else if (fuse_use_invalidate_cb)
      fi->keep_cache = 1;
#endif
    // 一次发送两类结果，之后 release 关闭句柄，forget 归还查找引用。
    fuse_reply_create(req, &fe, fi);
  } else
    // 低层操作失败时只报告错误，不向内核交付未完成的创建结果。
    fuse_reply_err(req, get_sys_errno(-r));
  // XXX NB, we dont iput(i2) because FUSE will do so in a matching
  // fuse_ll_forget()
  // 父节点不随新文件移交，必须在本次请求中释放。
  cfuse->iput(i1); // iput required
}

// 以请求指定的节点为起点取得文件系统空间统计。
static void fuse_ll_statfs(fuse_req_t req, fuse_ino_t ino)
{
  struct statvfs stbuf;
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  UserPerm perms(ctx->uid, ctx->gid);
  // 先解析统计所针对的节点，无法定位时返回参数错误。
  Inode *in = cfuse->iget(ino);
  if (!in) {
    fuse_reply_err(req, get_sys_errno(EINVAL));
    return;
  }

  // 将调用者的组信息一并传给文件系统统计路径。
  get_fuse_groups(perms, req);

  // Client 按节点和身份生成统计数据，仅在成功时发送完整结构。
  int r = cfuse->client->ll_statfs(in, &stbuf, perms);
  if (r == 0)
    fuse_reply_statfs(req, &stbuf);
  else
    fuse_reply_err(req, get_sys_errno(-r));

  // 统计结果不持有节点，回复后结束本次引用。
  cfuse->iput(in); // iput required
}

// 查询指定字节区间的冲突锁，不在查询时申请新锁。
static void fuse_ll_getlk(fuse_req_t req, fuse_ino_t ino,
			  struct fuse_file_info *fi, struct flock *lock)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);

  // 使用内核给出的锁所有者区分持锁者，由 Client 原地填写查询结果。
  int r = cfuse->client->ll_getlk(fh, lock, fi->lock_owner);
  // 查询成功才返回锁结构，是否冲突由结构中的锁类型表达。
  if (r == 0)
    fuse_reply_lock(req, lock);
  else
    fuse_reply_err(req, get_sys_errno(-r));
}

// 处理记录锁的设置和解除，按请求决定是否允许等待。
static void fuse_ll_setlk(fuse_req_t req, fuse_ino_t ino,
		          struct fuse_file_info *fi, struct flock *lock, int sleep)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = reinterpret_cast<Fh*>(fi->fh);

  // must use multithread if operation may block
  auto fuse_multithreaded = cfuse->client->cct->_conf.get_val<bool>(
    "fuse_multithreaded");
  // 单线程等待冲突锁会挡住后续解锁请求，因此只放行非阻塞操作或解锁。
  if (!fuse_multithreaded && sleep && lock->l_type != F_UNLCK) {
    fuse_reply_err(req, EDEADLK);
    return;
  }

  // 将区间、所有者和等待标志交给 Client，阻塞请求可在等待期间注册中断。
  int r = cfuse->client->ll_setlk(fh, lock, fi->lock_owner, sleep);
  fuse_reply_err(req, get_sys_errno(-r));
}

// 将内核中断转交给正在等待文件锁的元数据请求。
static void fuse_ll_interrupt(fuse_req_t req, void* data)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  // Client 为中断任务另取请求引用并排队，最终结果仍由原锁请求回复。
  cfuse->client->ll_interrupt(data);
}

// 在可能阻塞的锁请求进入和退出等待时切换中断回调。
static void switch_interrupt_cb(void *handle, void* data)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)handle;
  // 从当前线程取出发起锁操作的请求，避免把中断挂到别的并发请求上。
  fuse_req_t req = cfuse->get_fuse_req();

  // 非空数据是 Client 保留的 MetaRequest，回调据此找到待中断操作。
  if (data)
    fuse_req_interrupt_func(req, fuse_ll_interrupt, data);
  else
    // 等待结束先撤销注册，Client 随后才能放掉注册期间持有的引用。
    fuse_req_interrupt_func(req, NULL, NULL);
}

// 支持整文件锁时同样保留内核提供的锁所有者，并限制单线程阻塞。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 9)
static void fuse_ll_flock(fuse_req_t req, fuse_ino_t ino,
		          struct fuse_file_info *fi, int cmd)
{
  CephFuse::Handle *cfuse = fuse_ll_req_prepare(req);
  Fh *fh = (Fh*)fi->fh;

  // must use multithread if operation may block
  auto fuse_multithreaded = cfuse->client->cct->_conf.get_val<bool>(
    "fuse_multithreaded");
  // 没有非阻塞或解锁标志时可能等待，单线程在提交给 Client 前拒绝。
  if (!fuse_multithreaded && !(cmd & (LOCK_NB | LOCK_UN))) {
    fuse_reply_err(req, EDEADLK);
    return;
  }

  // 原样传递整文件锁命令，结果通过状态回复返回。
  int r = cfuse->client->ll_flock(fh, cmd, fi->lock_owner);
  fuse_reply_err(req, get_sys_errno(-r));
}
#endif

// 非苹果平台可从当前请求读取创建掩码，供没有默认 ACL 的创建路径使用。
#if !defined(__APPLE__)
static mode_t umask_cb(void *handle)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)handle;
  // 掩码属于请求进程，必须沿分派线程找回对应上下文。
  fuse_req_t req = cfuse->get_fuse_req();
  const struct fuse_ctx *ctx = fuse_req_ctx(req);
  return ctx->umask;
}
#endif

// 接收 Client 异步投递的失效范围，通知内核丢弃对应节点的缓存。
static void ino_invalidate_cb(void *handle, vinodeno_t vino, int64_t off,
			      int64_t len)
{
// 支持通知的版本透传字节偏移和长度，Client 用偏移与长度均为零表示整文件。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
  CephFuse::Handle *cfuse = (CephFuse::Handle *)handle;
  // 复用查找时的快照编码，避免让同一 inode 的其他视图失效。
  fuse_ino_t fino = cfuse->make_fake_ino(vino.ino, vino.snapid);
// 第三版向会话发送通知，旧版使用挂载通道，此处不等待后续重新读取。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  fuse_lowlevel_notify_inval_inode(cfuse->se, fino, off, len);
#else
  fuse_lowlevel_notify_inval_inode(cfuse->ch, fino, off, len);
#endif
#endif
}

// 按父目录视图和名称使内核目录项失效，名称长度以字节计。
static void dentry_invalidate_cb(void *handle, vinodeno_t dirino,
				 vinodeno_t ino, const char *name, size_t len)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)handle;
  // 先恢复内核见过的父节点号，再根据接口能力选择删除或按名称失效。
  fuse_ino_t fdirino = cfuse->make_fake_ino(dirino.ino, dirino.snapid);
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 9)
  fuse_ino_t fino = 0;
  // 已知子节点时一并编码，未知时保留零作为子节点号。
  if (ino.ino != inodeno_t())
    fino = cfuse->make_fake_ino(ino.ino, ino.snapid);
// 删除通知携带父子两端的编号，第三版通过会话发送，旧版通过通道发送。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  fuse_lowlevel_notify_delete(cfuse->se, fdirino, fino, name, len);
#else
  fuse_lowlevel_notify_delete(cfuse->ch, fdirino, fino, name, len);
#endif
#elif FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
  fuse_lowlevel_notify_inval_entry(cfuse->ch, fdirino, name, len);
#endif
}

// 通过重新挂载促使内核清理未使用的目录项，返回外部操作状态。
static int remount_cb(void *handle)
{
  // used for trimming kernel dcache. when remounting a file system, linux kernel
  // trims all unused dentries in the file system
  char cmd[128+PATH_MAX];
  CephFuse::Handle *cfuse = (CephFuse::Handle *)handle;
  // 按当前版本持有的本地挂载路径构造重新挂载参数。
  snprintf(cmd, sizeof(cmd), "LIBMOUNT_FSTAB=/dev/null LIBMOUNT_FORCE_MOUNT2=always mount -i -o remount %s",
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                  cfuse->opts.mountpoint);
#else
                  cfuse->mountpoint);
#endif
  // 等待外部操作返回，调用失败的负一直接保留。
  int r = system(cmd);
  if (r != 0 && r != -1) {
    // 对其他非零状态提取退出码，交给 Client 判断重新挂载结果。
    r = WEXITSTATUS(r);
  }

  return r;
}

// 在内核初始化连接时协商能力，并在此阶段通知等待启动的父进程。
static void do_init(void *data, fuse_conn_info *conn)
{
  CephFuse::Handle *cfuse = (CephFuse::Handle *)data;
  Client *client = cfuse->client;

// 第三版先应用命令行解析出的连接选项，再叠加下面的能力请求。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  fuse_apply_conn_info_opts(cfuse->conn_opts, conn);
#endif

  generic_dout(10) << __FILE__ << ":" << __LINE__ << ": conn proto ver " << conn->proto_major << ":" << conn->proto_minor << dendl;

  // 只有内核声明支持时才请求移动缓冲区，供读回复使用。
  if(conn->capable & FUSE_CAP_SPLICE_MOVE)
    conn->want |= FUSE_CAP_SPLICE_MOVE;

  // 目录上的控制请求也需要内核先提供对应能力。
  if(conn->capable & FUSE_CAP_IOCTL_DIR)
    conn->want |= FUSE_CAP_IOCTL_DIR;

// 若用户态负责权限且启用 ACL，则在支持时请求内核保留未应用掩码的创建模式。
#if !defined(__APPLE__)
  if (!client->get_fuse_default_permissions() && client->ll_handle_umask()) {
    // apply umask in userspace if posix acl is enabled
    // 让 Client 先判断能否继承默认 ACL，再决定是否应用请求掩码。
    if(conn->capable & FUSE_CAP_DONT_MASK)
      conn->want |= FUSE_CAP_DONT_MASK;
  }
  // 支持导出时请求处理导出路径需要的特殊目录查找。
  if(conn->capable & FUSE_CAP_EXPORT_SUPPORT)
    conn->want |= FUSE_CAP_EXPORT_SUPPORT;
#endif

  // 仅有启动通知描述符的实例需要唤醒等待的父进程。
  if (cfuse->fd_on_success) {
    //cout << "fuse init signaling on fd " << fd_on_success << std::endl;
    // see Preforker::daemonize(), ceph-fuse's parent process expects a `-1`
    // from a daemonized child process.
    // 按父进程协议写入全一的四字节成功标记，此处的负一不代表启动错误。
    uint32_t r = -1;
    int err = safe_write(cfuse->fd_on_success, &r, sizeof(r));
    // 无法送达就绪标志时直接中止，避免继续作为已成功通知的后台实例运行。
    if (err) {
      derr << "fuse_ll: do_init: safe_write failed with error "
	   << cpp_strerror(err) << dendl;
      ceph_abort();
    }
    //cout << "fuse init done signaling on fd " << fd_on_success << std::endl;

    // close stdout, etc.
    // 通知完成后关闭继承的三个标准描述符。
    ::close(0);
    ::close(1);
    ::close(2);
  }
}

// 新建会话时传入这张低层操作表，内核请求经相应入口回到同一个挂载实例。
const static struct fuse_lowlevel_ops fuse_ll_oper = {
 init: do_init,
 // 未注册销毁回调，会话资源由主流程显式清理。
 destroy: 0,
 // 查找和遗忘配对管理节点引用，属性读取和修改各自重新定位节点。
 lookup: fuse_ll_lookup,
 forget: fuse_ll_forget,
 getattr: fuse_ll_getattr,
 setattr: fuse_ll_setattr,
 readlink: fuse_ll_readlink,
 // 名称空间操作以父目录和名称为主，链接操作还要处理源节点。
 mknod: fuse_ll_mknod,
 mkdir: fuse_ll_mkdir,
 unlink: fuse_ll_unlink,
 rmdir: fuse_ll_rmdir,
 symlink: fuse_ll_symlink,
 rename: fuse_ll_rename,
 link: fuse_ll_link,
 // 打开生成句柄，读写、错误提取、关闭和同步分别使用独立入口。
 open: fuse_ll_open,
 read: fuse_ll_read,
 write: fuse_ll_write,
 flush: fuse_ll_flush,
 release: fuse_ll_release,
 fsync: fuse_ll_fsync,
 // 目录句柄保存遍历位置，不能按普通文件的 Fh 解释。
 opendir: fuse_ll_opendir,
 readdir: fuse_ll_readdir,
 releasedir: fuse_ll_releasedir,
 fsyncdir: fuse_ll_fsyncdir,
 statfs: fuse_ll_statfs,
 // 属性值和名称列表共用长度探测约定，设置与删除则分别分派。
 setxattr: fuse_ll_setxattr,
 getxattr: fuse_ll_getxattr,
 listxattr: fuse_ll_listxattr,
 removexattr: fuse_ll_removexattr,
 // 权限探测只返回状态，创建还要返回目录项与打开实例。
 access: fuse_ll_access,
 create: fuse_ll_create,
 // 记录锁查询与修改分开，阻塞限制仅在修改入口检查。
 getlk: fuse_ll_getlk,
 setlk: fuse_ll_setlk,
 // 本层没有设备块映射回调，布局查询通过可选的控制命令提供。
 bmap: 0,
// 控制请求需同时满足接口版本和编译期支持条件。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8)
#ifdef FUSE_IOCTL_COMPAT
 ioctl: fuse_ll_ioctl,
#else
 ioctl: 0,
#endif
 poll: 0,
#endif
// 支持相应版本时接入整文件锁和范围分配，写入仍走普通缓冲区入口。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 9)
 write_buf: 0,
 retrieve_reply: 0,
 forget_multi: 0,
 flock: fuse_ll_flock,
#endif
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 9)
 fallocate: fuse_ll_fallocate
#endif
};


// 保存外部依赖，并将尚未解析的参数结构初始化为空。
CephFuse::Handle::Handle(Client *c, int fd) :
  fd_on_success(fd),
  client(c)
{
  // 让尚未完成参数解析的实例也能交给参数释放接口。
  memset(&args, 0, sizeof(args));
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  memset(&opts, 0, sizeof(opts));
#endif
}

// 回收 libfuse 管理的参数副本，原始指针数组在解析阶段单独释放。
CephFuse::Handle::~Handle()
{
  fuse_opt_free_args(&args);
}

// 按启动时已取得的资源拆除会话，最后删除线程局部请求键。
void CephFuse::Handle::finalize()
{
// 第三版按会话撤销信号处理、卸载和销毁，再释放解析得到的选项与路径。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  // 本地启动可能在会话创建前失败，只有已建会话才执行拆除。
  if (se) {
    fuse_remove_signal_handlers(se);
    fuse_session_unmount(se);
    fuse_session_destroy(se);
  }
  // 连接选项和挂载路径早于会话分配，清理不依赖会话是否存在。
  if (conn_opts)
    free(conn_opts);
  if (opts.mountpoint)
    free(opts.mountpoint);
#else
  // 旧版会话和通道分别判断，通道可能已挂载而会话创建失败。
  if (se)
    fuse_remove_signal_handlers(se);
  // 先解除通道与会话的关联，再销毁会话并用原路径卸载通道。
  if (ch)
    fuse_session_remove_chan(ch);
  if (se)
    fuse_session_destroy(se);
  if (ch)
    fuse_unmount(mountpoint, ch);
#endif

  // 请求循环结束后撤销线程局部键，键中借用的请求不由这里释放。
  pthread_key_delete(fuse_req_key);
}

// 把 Ceph 配置和原始参数组合为挂载选项，并在 Client 挂载前接好回调。
int CephFuse::Handle::init(int argc, const char *argv[])
{

  // 为每个分派线程保留独立的请求槽，借用指针无需线程退出析构函数。
  int r = pthread_key_create(&fuse_req_key, NULL);
  // 键创建失败直接返回线程库错误号，尚未开始解析参数。
  if (r) {
    derr << "pthread_key_create failed." << dendl;
    return r;
  }

  // set up fuse argc/argv
  int newargc = 0;
  // 为额外的挂载选项预留指针槽，分配失败返回内存不足。
  const char **newargv = (const char **) malloc((argc + 17) * sizeof(char *));
  if(!newargv)
    return ENOMEM;

  // 保留程序名并强制前台运行，进程后台化已由外层管理。
  newargv[newargc++] = argv[0];
  newargv[newargc++] = "-f";  // stay in foreground

  // 分开读取其他用户能否访问挂载点和内核是否执行默认权限检查。
  auto fuse_allow_other = client->cct->_conf.get_val<bool>(
    "fuse_allow_other");
  auto fuse_default_permissions = client->cct->_conf.get_val<bool>(
    "fuse_default_permissions");
// 旧版另有大写入开关，Linux 上还可按配置指定单次写入字节上限。
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  auto fuse_big_writes = client->cct->_conf.get_val<bool>(
    "fuse_big_writes");
#endif
  auto fuse_max_write = client->cct->_conf.get_val<Option::size_t>(
    "fuse_max_write");
  // 决定是否请求打开与截断合并执行。
  auto fuse_atomic_o_trunc = client->cct->_conf.get_val<bool>(
    "fuse_atomic_o_trunc");
  // 从设备读、向设备写以及移动缓冲区的选项分别控制。
  auto fuse_splice_read = client->cct->_conf.get_val<bool>(
    "fuse_splice_read");
  auto fuse_splice_write = client->cct->_conf.get_val<bool>(
    "fuse_splice_write");
  auto fuse_splice_move = client->cct->_conf.get_val<bool>(
    "fuse_splice_move");
  auto fuse_debug = client->cct->_conf.get_val<bool>(
    "fuse_debug");

  // 允许其他用户进入挂载点不等于授予文件访问权限。
  if (fuse_allow_other) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "allow_other";
  }
  // 加入此选项后由内核进行默认权限检查，Client 据此选择本地检查策略。
  if (fuse_default_permissions) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "default_permissions";
  }
// Linux 专属参数按开关追加，未指定最大写入量时保留库的默认设置。
#if defined(__linux__)
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  if (fuse_big_writes) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "big_writes";
  }
#endif
  // 仅正值生成以字节为单位的最大写入选项。
  if (fuse_max_write > 0) {
    char strsplice[65];
    newargv[newargc++] = "-o";
    sprintf(strsplice, "max_write=%zu", (size_t)fuse_max_write);
    newargv[newargc++] = strsplice;
  }
  // 请求把截断语义随打开标志传递，避免分成两次独立请求。
  if (fuse_atomic_o_trunc) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "atomic_o_trunc";
  }
  // 按各自配置加入读、写和移动选项，实际能力还取决于连接协商。
  if (fuse_splice_read) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "splice_read";
  }
  if (fuse_splice_write) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "splice_write";
  }
  if (fuse_splice_move) {
    newargv[newargc++] = "-o";
    newargv[newargc++] = "splice_move";
  }
#endif
  if (fuse_debug)
    newargv[newargc++] = "-d";

  // 跳过已放在首位的程序名，依次追加原始挂载路径和其他用户参数。
  for (int argctr = 1; argctr < argc; argctr++)
    newargv[newargc++] = argv[argctr];

  derr << "init, newargv = " << newargv << " newargc=" << newargc << dendl;
  // 先用初始化宏包装临时数组，再保存到会话参数成员。
  struct fuse_args a = FUSE_ARGS_INIT(newargc, (char**)newargv);
  args = a;  // Roundabout construction b/c FUSE_ARGS_INIT is for initialization not assignment

// 命令行解析从参数中提取挂载路径，第三版和旧版的输出位置不同。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  if (fuse_parse_cmdline(&args, &opts) == -1) {
#else
  if (fuse_parse_cmdline(&args, &mountpoint, NULL, NULL) == -1) {
#endif
    derr << "fuse_parse_cmdline failed." << dendl;
    // 解析失败时分别清理库接管的参数与自行分配的指针数组。
    fuse_opt_free_args(&args);
    free(newargv);
    return EINVAL;
  }

// 第三版继续分离连接选项，留给初始化握手应用，失败时同样释放两份参数。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  derr << "init, args.argv = " << args.argv << " args.argc=" << args.argc << dendl;
  conn_opts = fuse_parse_conn_info_opts(&args);
  if (!conn_opts) {
    derr << "fuse_parse_conn_info_opts failed" << dendl;
    fuse_opt_free_args(&args);
    free(newargv);
    return EINVAL;
  }
#endif

  // 确认库已经持有独立参数后，才能释放临时指针数组。
  ceph_assert(args.allocated);  // Checking fuse has realloc'd args so we can free newargv
  free(newargv);

  // 回调表只在注册时传递，Client 保存函数指针和长期存活的挂载实例。
  struct ceph_client_callback_args cb_args = {
    handle: this,
    // 仅按配置注册节点失效回调，目录项通知不受此开关控制。
    ino_cb: client->cct->_conf.get_val<bool>("fuse_use_invalidate_cb") ?
      ino_invalidate_cb : NULL,
    dentry_cb: dentry_invalidate_cb,
    // 锁等待通过此回调临时绑定中断，平台支持时另提供重挂载和掩码查询。
    switch_intr_cb: switch_interrupt_cb,
#if defined(__linux__)
    remount_cb: remount_cb,
#endif
#if !defined(__APPLE__)
    umask_cb: umask_cb,
#endif
  };
  // 注册会启动相应的异步处理线程，Client 已进入挂载流程时会拒绝注册。
  r = client->ll_register_callbacks2(&cb_args);
  // 注册失败原样返回，不进入本地会话创建阶段。
  if (r) {
    derr << "registering callbacks failed: " << r << dendl;
    return r;
  }

  return 0;
}

// 在远端文件系统已由 Client 挂载后建立本地 FUSE 连接。
int CephFuse::Handle::start()
{
  // 从对应版本的挂载参数取本地路径，探测错误与已挂载状态分别判断。
  bool is_mounted = false;
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  int err = already_fuse_mounted(opts.mountpoint, is_mounted);
#else
  int err = already_fuse_mounted(mountpoint, is_mounted);
#endif
  // 探测本身失败时保留具体系统错误，不继续创建会话。
  if (err) {
    return err;
  }

  // 明确发现已有实例时返回忙，防止覆盖该挂载点。
  if (is_mounted) {
    return EBUSY;
  }

// 第三版先创建会话，旧版先挂载通道再创建会话，两者都把当前实例作为请求用户数据。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  se = fuse_session_new(&args, &fuse_ll_oper, sizeof(fuse_ll_oper), this);
  // 创建会话失败返回 EDOM，调用方负责进入公共卸载路径。
  if (!se) {
    derr << "fuse_session_new failed" << dendl;
    return EDOM;
  }
#else
  // 旧版挂载失败没有可用通道，先于会话创建返回输入输出错误。
  ch = fuse_mount(mountpoint, &args);
  if (!ch) {
    derr << "fuse_mount(mountpoint=" << mountpoint << ") failed." << dendl;
    return EIO;
  }

  // 已挂载的通道留在成员中，即使这一步失败也能由 finalize 卸载。
  se = fuse_lowlevel_new(&args, &fuse_ll_oper, sizeof(fuse_ll_oper), this);
  if (!se) {
    derr << "fuse_lowlevel_new failed" << dendl;
    return EDOM;
  }
#endif

  // 先恢复终止和中断信号的默认处理，再由 libfuse 接管会话退出。
  signal(SIGTERM, SIG_DFL);
  signal(SIGINT, SIG_DFL);
  // 信号处理安装失败时停止启动，已取得资源由外层收尾。
  if (fuse_set_signal_handlers(se) == -1) {
    derr << "fuse_set_signal_handlers failed" << dendl;
    return ENOSYS;
  }

// 第三版此时才挂载，失败返回 ENOSYS，旧版只需把已挂载通道加入会话。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  if (fuse_session_mount(se, opts.mountpoint) != 0) {
    derr << "fuse_session_mount failed" << dendl;
    return ENOSYS;
  }
#else
  fuse_session_add_chan(se, ch);
#endif

  // 本地连接建立后才可进入请求循环，父进程就绪信号仍由 do_init 发出。
  return 0;
}

// 根据挂载配置和库版本运行请求分派循环，将退出结果交回主流程。
int CephFuse::Handle::loop()
{
  auto fuse_multithreaded = client->cct->_conf.get_val<bool>(
    "fuse_multithreaded");
  // 多线程模式允许其他工作线程在锁等待或快照预同步期间继续响应。
  if (fuse_multithreaded) {
// 新版用独立配置对象传入描述符复制策略、空闲线程数和线程总上限。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 12)
    {
      struct fuse_loop_config *conf = fuse_loop_cfg_create();
      // 配置分配失败触发断言，不能继续设置线程参数。
      ceph_assert(conf != nullptr);

      fuse_loop_cfg_set_clone_fd(conf, opts.clone_fd);
      fuse_loop_cfg_set_idle_threads(conf, opts.max_idle_threads);
      fuse_loop_cfg_set_max_threads(conf, opts.max_threads);

      // 循环运行期间配置对象保持有效，返回后先释放配置再传出结果。
      int r = fuse_session_loop_mt(se, conf);

      fuse_loop_cfg_destroy(conf);
      return r;
    }
#elif FUSE_VERSION >= FUSE_MAKE_VERSION(3, 1)
    {
      // 此版本使用栈上的配置，只设置是否复制描述符和最大空闲线程数。
      struct fuse_loop_config conf = {
        clone_fd: opts.clone_fd,
        max_idle_threads: opts.max_idle_threads
      };
      return fuse_session_loop_mt(se, &conf);
    }
#elif FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
    // 第三版早期接口只单独接收复制描述符选项。
    return fuse_session_loop_mt(se, opts.clone_fd);
#else
    // 旧版多线程循环直接使用会话，无独立线程配置参数。
    return fuse_session_loop_mt(se);
#endif
  } else {
    // 单线程循环逐个处理请求，阻塞锁操作因此在入口受限。
    return fuse_session_loop(se);
  }
}

// 由内核节点号解出快照视图，供节点查找和目录遍历使用。
uint64_t CephFuse::Handle::fino_snap(uint64_t fino)
{
  // 挂载根使用内核约定的固定编号，按普通视图解释。
  if (fino == FUSE_ROOT_ID)
    return CEPH_NOSNAP;

  // 如果编号由 Client 生成，就通过它维护的映射取回快照。
  if (client->use_faked_inos()) {
    vinodeno_t vino  = client->map_faked_ino(fino);
    return vino.snapid;
  } else {
    // 在同一把锁内检查外层表和反向索引，避免查询途中标签被其他线程回收。
    std::lock_guard l(stag_lock);
    // 取高十六位标签，普通视图与快照目录无需查表。
    uint64_t stag = FINO_STAG(fino);
    if (stag == 0)
      return CEPH_NOSNAP;
    else if (stag == 1)
      return CEPH_SNAPDIR;

    // 其余标签只在低四十八位标识的 inode 内有意义。
    inodeno_t ino = FINO_INO(fino);

    // does the fino_maps for the ino exist ?
    // 未创建过该文件的映射时返回无效标记，不能默认落到普通视图。
    if (!g_fino_maps.count(ino))
      return CEPH_MAXSNAP;

    auto &fino_maps = g_fino_maps[ino];

    // does the stagid <--> snapid map exist ?
    // 文件已有标签表也可能缺少当前标签，不能用下标隐式创建映射。
    if (!fino_maps.stag_snap_map.count(stag))
      return CEPH_MAXSNAP;

    // get the snapid
    // 确认命中后在锁内复制快照编号，返回时自动解锁。
    return fino_maps.stag_snap_map[stag];
  }
}

// 将内核节点号转换为 Client 缓存中的低层 inode 引用。
Inode * CephFuse::Handle::iget(fuse_ino_t fino)
{
  // 内核根号始终指向本次挂载的根，即使挂载的是 CephFS 子目录。
  if (fino == FUSE_ROOT_ID)
    return client->get_root();

  // Client 自行分配编号时由对应重载完成反查和引用获取。
  if (client->use_faked_inos()) {
    return client->ll_get_inode((ino_t)fino);
  } else {
    // 自建编号先还原快照，映射缺失时不能继续查 inode 缓存。
    uint64_t snap = fino_snap(fino);
    if (snap == CEPH_MAXSNAP)
      return NULL;
    // 组合真实编号与快照，避免同一文件的不同视图命中同一缓存项。
    vinodeno_t vino(FINO_INO(fino), snap);
    // Client 在自身锁内查表并对命中项取引用，未命中时返回空指针。
    return client->ll_get_inode(vino);
  }
}

// 将一份临时低层引用交回 Client，由其处理根节点和末次引用的特殊规则。
void CephFuse::Handle::iput(Inode *in)
{
  client->ll_put(in);
}

// 为普通文件、快照目录和历史视图生成内核使用的节点号。
uint64_t CephFuse::Handle::make_fake_ino(inodeno_t ino, snapid_t snapid)
{
  // Client 已经替换过编号时只需把挂载根换成内核约定值。
  if (client->use_faked_inos()) {
    // already faked by libcephfs
    if (ino == client->get_root_ino())
      return FUSE_ROOT_ID;

    return ino;
  } else {
    // 自行编码时仅普通视图的挂载根使用固定根号，历史视图仍需标签。
    if (snapid == CEPH_NOSNAP && ino == client->get_root_ino())
      return FUSE_ROOT_ID;

    int stag;
    // 两个特殊视图直接使用保留值，避免为常见节点分配映射表。
    if (snapid == CEPH_NOSNAP) {
      stag = G_NOSNAP_STAG;
    } else if (snapid == CEPH_SNAPDIR) {
      stag = G_SNAPDIR_STAG;
    } else {
      // 在同一临界区内查重、选取标签和更新两个索引，防止并发分配重复标签。
      std::lock_guard l(stag_lock);
      // 首次遇到该文件的历史视图时才建立它的标签表。
      auto &fino_maps = g_fino_maps[ino]; // will insert it anyway if not exists

      // already exist ?
      // 同一快照再次出现必须沿用原标签，确保通知与查找指向相同节点。
      if (fino_maps.snap_stag_map.count(snapid)) {
        inodeno_t fino = MAKE_FINO(ino, fino_maps.snap_stag_map[snapid]);
        return fino;
      }

      // create a new snapid <--> stagid map
      // 记录本轮起点，从上次位置的下一项开始尝试，回绕到起点即停止。
      int first = fino_maps.last_stag & STAG_MASK;
      stag =  (++fino_maps.last_stag) & STAG_MASK;
      // 每轮只考察一个十六位候选值，跳过保留值后继续向前寻找。
      for (; stag != first; stag = (++fino_maps.last_stag) & STAG_MASK) {
        // stag 0 is reserved for CEPH_NOSNAP and 1 for CEPH_SNAPDIR
        if (stag == 0 || stag == 1)
          continue;

        // the new stag is not used ?
        // 反向表未占用时可直接建立一对映射，随后退出搜索。
        if (!fino_maps.stag_snap_map.count(stag)) {
          fino_maps.snap_stag_map[snapid] = stag;
          fino_maps.stag_snap_map[stag] = snapid;
          break;
        }

        // the stag is already used by a snpaid,
        // try to free it
        // 已占用标签先找出旧快照，不能仅凭当前 inode 的使用情况决定回收。
        auto _snapid = fino_maps.stag_snap_map[stag];
        // 持标签锁进入 Client，再取客户端锁查询该快照下仍持有低层引用的节点数。
        if (!client->ll_get_snap_ref(_snapid)) {
          // 计数为零才删除旧正向记录，并将两个方向同时改指新快照。
          fino_maps.snap_stag_map.erase(_snapid);
          fino_maps.snap_stag_map[snapid] = stag;
          fino_maps.stag_snap_map[stag] = snapid;
          break;
        }
      }
      // 扫描回到起点仍未找到可用标签时中止进程，避免混淆两个视图。
      if (stag == first) {
        /*
         * It shouldn't be here because the max snapshots for each
         * directory is 4_K, and here we have around 64_K, which is
         * from 0xffff - 2, stags could be used for each directory.
         *
         * More detail please see mds 'mds_max_snaps_per_dir' option.
         */
        ceph_abort_msg("run out of stag");
      }
    }

    // 固定标签和新分配标签最终使用相同的高低位布局。
    inodeno_t fino = MAKE_FINO(ino, stag);
    //cout << "make_fake_ino " << ino << "." << snapid << " -> " << fino << std::endl;
    return fino;
  }
}

// 将当前请求借给本线程内同步发生的 Client 回调，不增加请求引用。
void CephFuse::Handle::set_fuse_req(fuse_req_t req)
{
  pthread_setspecific(fuse_req_key, (void*)req);
}

// 取回本线程最近登记的指针，只能在对应请求仍然有效时使用。
fuse_req_t CephFuse::Handle::get_fuse_req()
{
  return (fuse_req_t) pthread_getspecific(fuse_req_key);
}


// 为挂载分配私有状态，并让 Client 按 FUSE 路径选择权限检查策略。
CephFuse::CephFuse(Client *c, int fd) : _handle(new CephFuse::Handle(c, fd))
{
  c->set_is_fuse();
}

// 删除挂载私有状态，外部 Client 仍由主流程销毁。
CephFuse::~CephFuse()
{
  delete _handle;
}

// 将启动参数交给私有实例处理，返回解析或回调注册结果。
int CephFuse::init(int argc, const char *argv[])
{
  return _handle->init(argc, argv);
}

// 委托私有实例连接本地挂载点，调用者按非零结果进入清理。
int CephFuse::start()
{
  return _handle->start();
}

// 在调用线程等待会话循环退出，保留底层返回值。
int CephFuse::loop()
{
  return _handle->loop();
}

// 由主流程在 Client 卸载后调用，释放本地会话资源。
void CephFuse::finalize()
{
  return _handle->finalize();
}

// 返回本地挂载点的字符串副本，供主流程登记客户端元数据。
std::string CephFuse::get_mount_point() const
{
// 按库版本选取保存路径的位置，先检查指针再构造字符串。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  if (_handle->opts.mountpoint) {
    return _handle->opts.mountpoint;
#else
  if (_handle->mountpoint) {
    return _handle->mountpoint;
#endif
  } else {
    // 尚无可用路径时用空串表示，避免从空指针构造字符串。
    return "";
  }
}
