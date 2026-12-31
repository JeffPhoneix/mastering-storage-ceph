// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#define HAVE_IOCTL_IN_SYS_IOCTL_H
#include <libzfs.h>
#include "ZFS.h"

// 直接沿用库的类型值，使外部传入的类型掩码可直接转换为 zfs_type_t。
const int ZFS::TYPE_FILESYSTEM 	= ZFS_TYPE_FILESYSTEM;
const int ZFS::TYPE_SNAPSHOT	= ZFS_TYPE_SNAPSHOT;
const int ZFS::TYPE_VOLUME	= ZFS_TYPE_VOLUME;
const int ZFS::TYPE_DATASET	= ZFS_TYPE_DATASET;

// 仅在取得库上下文后调用配对的清理函数。
ZFS::~ZFS()
{
  if (g_zfs)
    ::libzfs_fini((libzfs_handle_t*)g_zfs);
}

// 保存后续按名称或路径操作共用的库上下文。
int ZFS::init()
{
  // 直接覆盖成员，已成功初始化的实例重复调用会丢失原上下文。
  g_zfs = ::libzfs_init();
  // 库以空指针报告失败，这里统一映射到固定错误码。
  return g_zfs ? 0 : -EINVAL;
}

// 用类型掩码限制按名称打开的对象，保留库返回的空指针以便调用者判错。
ZFS::Handle *ZFS::open(const char *n, int t)
{
  return (ZFS::Handle*)::zfs_open((libzfs_handle_t*)g_zfs, n, (zfs_type_t)t);
}

// 将不透明句柄还原为库句柄释放，不销毁底层数据集。
void ZFS::close(ZFS::Handle *h)
{
  ::zfs_close((zfs_handle_t*)h);
}

// 直接借用库维护的名称字符串，不为调用者分配副本。
const char *ZFS::get_name(ZFS::Handle *h)
{
  return ::zfs_get_name((zfs_handle_t*)h);
}

// 交由库解析路径所属的数据集，并按传入类型筛选结果。
ZFS::Handle *ZFS::path_to_zhandle(const char *p, int t)
{
  return ::zfs_path_to_zhandle((libzfs_handle_t*)g_zfs, (char *)p, (zfs_type_t)t);
}

// 创建时传空属性表，直接返回库状态，后续需要句柄时另行打开。
int ZFS::create(const char *n, int t)
{
  return ::zfs_create((libzfs_handle_t*)g_zfs, n, (zfs_type_t)t, NULL);
}

// 将递归开关转换为库的布尔类型，不为快照附加属性。
int ZFS::snapshot(const char *n, bool r)
{
  return ::zfs_snapshot((libzfs_handle_t*)g_zfs, n, (boolean_t)r, NULL);
}

// 分别传入待恢复的数据集和目标快照，强制卸载选项由调用者决定。
int ZFS::rollback(ZFS::Handle *h, ZFS::Handle *snap, bool f)
{
  return ::zfs_rollback((zfs_handle_t*)h, (zfs_handle_t*)snap, (boolean_t)f);
}

// 将延迟销毁选项交给库，允许延迟时请求成功不代表空间已回收。
int ZFS::destroy_snaps(ZFS::Handle *h, const char *n, bool d)
{
  return ::zfs_destroy_snaps((zfs_handle_t*)h, (char *)n, (boolean_t)d);
}

// 挂载状态由返回值给出，挂载点通过调用者提供的输出参数传回。
bool ZFS::is_mounted(ZFS::Handle *h, char **p)
{
  return (bool)::zfs_is_mounted((zfs_handle_t*)h, p);
}

// 对已打开的数据集应用挂载选项和标志，直接向上返回挂载结果。
int ZFS::mount(ZFS::Handle *h, const char *o, int f)
{
  return ::zfs_mount((zfs_handle_t*)h, o, f);
}

// 卸载接口的字符串参数指定挂载点，卸载失败时直接返回库错误。
int ZFS::umount(ZFS::Handle *h, const char *o, int f)
{
  return ::zfs_unmount((zfs_handle_t*)h, o, f);
}

// 由库排序并逐个调用回调，透传上下文和遍历结果，不在此收集快照。
int ZFS::iter_snapshots_sorted(ZFS::Handle *h, ZFS::iter_func f, void *d)
{
  return ::zfs_iter_snapshots_sorted((zfs_handle_t*)h, (zfs_iter_f)f, d);
}
