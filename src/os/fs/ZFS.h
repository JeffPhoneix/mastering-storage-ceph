// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_ZFS_H
#define CEPH_ZFS_H

// Simple wrapper to hide libzfs.h. (it conflicts with standard linux headers)
// 独立封装 libzfs 的数据集和快照操作，对外隐藏库的具体类型。
class ZFS {
  // 实例持有库上下文，空指针表示尚未初始化或初始化失败。
  void *g_zfs;
public:

  // 匹配可作为文件系统挂载的数据集。
  static const int TYPE_FILESYSTEM;
  // 匹配数据集在某一时点的快照。
  static const int TYPE_SNAPSHOT;
  // 匹配以块设备形式提供的卷。
  static const int TYPE_VOLUME;
  // 存储池类型在此声明，配套实现文件未提供该常量的定义。
  static const int TYPE_POOL;
  // 允许按库定义的数据集类型集合查找，无需限定为单一类型。
  static const int TYPE_DATASET;

  // 数据集句柄与实例持有的库上下文分别管理。
  typedef void Handle;
  // 每轮接收当前快照句柄和调用者的上下文，返回非零可停止遍历。
  typedef int (*iter_func)(Handle *, void *);

  // 返回句柄关联的名称，关闭句柄后仍需使用时应提前复制。
  static const char *get_name(Handle *);

  // 构造时暂不打开库，调用者通过 init 的返回值判断能否继续。
  ZFS() : g_zfs(NULL) {}
  // 析构只释放库上下文，已打开的数据集句柄需另行关闭。
  ~ZFS();
  // 使用依赖库上下文的接口前初始化一次，失败返回 -EINVAL。
  int init();
  // 按名称和允许的类型打开数据集，失败返回空指针。
  Handle *open(const char *, int);
  // 释放单个句柄，后续不能再通过它访问数据集。
  void close(Handle *);
  // 从路径查找符合类型限制的数据集，成功取得的句柄也需关闭。
  Handle *path_to_zhandle(const char *, int);
  // 按名称和类型创建数据集，不附加自定义属性。
  int create(const char *, int);
  // 按完整快照名创建快照，布尔值为真时递归包含子数据集。
  int snapshot(const char *, bool);
  // 将第一个句柄对应的数据集回滚到第二个句柄指定的快照，末参控制强制卸载。
  int rollback(Handle *, Handle *, bool);
  // 按快照名请求销毁，末参为真时允许延迟销毁。
  int destroy_snaps(Handle *, const char *, bool);
  // 按库提供的顺序遍历快照，第三个参数原样传给回调。
  int iter_snapshots_sorted(Handle *, iter_func, void *);
  // 挂载时把选项字符串与标志位分别传给库。
  int mount(Handle *, const char *, int);
  // 按挂载点和卸载标志解除挂载，句柄仍由调用者管理。
  int umount(Handle *, const char *, int);
  // 查询是否已挂载，可通过第二个参数接收挂载点路径。
  bool is_mounted(Handle *, char **);
};

#endif
