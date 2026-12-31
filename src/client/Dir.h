#ifndef CEPH_CLIENT_DIR_H
#define CEPH_CLIENT_DIR_H

#include <string>
#include <unordered_map>
#include <vector>

class Dentry;
struct Inode;

// 一个已打开的目录缓存同时维护按名查找和顺序遍历两种视图。
class Dir {
 public:
  // 指回目录自身的 inode，打开缓存时由 open_dir 另行固定它。
  Inode    *parent_inode;  // my inode
  // 名称索引也收录尚未关联目标 inode 的目录项。
  std::unordered_map<std::string, Dentry*> dentries;
  // 统计索引中目标为空的项，关联和解除关联时同步调整。
  unsigned num_null_dentries = 0;

  // 按读目录顺序保存指针，复用前还要核对目录完整性和顺序。
  std::vector<Dentry*> readdir_cache;

  // 绑定所属 inode，实际条目随查找或遍历逐步填入。
  explicit Dir(Inode* in) { parent_inode = in; }

  // 只有名称索引彻底清空才返回真，负目录项也会阻止关闭缓存。
  bool is_empty() {  return dentries.empty(); }
};

#endif
