// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_INODE_BACKTRACE_H
#define CEPH_INODE_BACKTRACE_H

#include <list>
#include <iosfwd>
#include <string>
#include <string_view>
#include <vector>

#include "include/buffer.h" // for ceph::buffer::list
#include "include/fs_types.h" // for inodeno_t
#include "include/types.h" // for version_t

namespace ceph {
  class Formatter;
}

/** metadata backpointers **/

/*
 * - inode_backpointer_t is just the _pointer_ portion; it doesn't
 *   tell us who we point _from_.
 *
 * - it _does_ include a version of the source object, so we can look
 *   at two different pointers (from the same inode) and tell which is
 *   newer.
 */
// 一跳从子 inode 指向它在父目录中的名字，子 inode 号由链中位置确定。
struct inode_backpointer_t {
  // 旧格式解码先在向量末尾构造空项，再逐字段填入。
  inode_backpointer_t() {}
  // 构造时复制目录项名称，回溯可独立于原目录项保存。
  inode_backpointer_t(inodeno_t i, std::string_view d, version_t v) : dirino(i), dname(d), version(v) {}

  // 向缓冲区追加一条自带版本头的反向指针。
  void encode(ceph::buffer::list& bl) const;
  // 从当前游标读取带版本头的一跳并推进游标。
  void decode(ceph::buffer::list::const_iterator &bl);
  // 仅供第 3 版回溯逐项读取无头的旧记录。
  void decode_old(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<inode_backpointer_t> generate_test_instances();

  // 这一跳的父目录号也是下一跳的子 inode 号。
  inodeno_t dirino;    // containing directory ino
  // 在该父目录中定位子 inode 的单个名字。
  std::string dname;        // linking dentry name
  // 构链时取子 inode 的版本，首跳取目标文件或目录自身的版本。
  version_t version = 0;   // child's version at time of backpointer creation
};
// 让祖先向量的通用编解码按元素调用上述接口。
WRITE_CLASS_ENCODER(inode_backpointer_t)

// 按 inode 打开时用首跳判重，只有父目录、版本和名字都相同才算重复。
inline bool operator==(const inode_backpointer_t& l, const inode_backpointer_t& r) {
	return l.dirino == r.dirino && l.version == r.version && l.dname == r.dname;
}

std::ostream& operator<<(std::ostream& out, const inode_backpointer_t& ib);

/*
 * inode_backtrace_t is a complete ancestor backtraces for a given inode.
 * we include who _we_ are, so that the backtrace can stand alone (as, say,
 * an xattr on an object).
 */
// 对象的 parent 属性把目标 inode、祖先链和迁池信息保存在一起。
struct inode_backtrace_t {
  // 新对象从空链和未知池开始，便于读取缺少池信息的旧属性。
  inode_backtrace_t() {}

  // 将完整回溯追加到缓冲区，供对象写操作设置扩展属性。
  void encode(ceph::buffer::list& bl) const;
  // 旧格式可能保留原字段，读取独立属性时宜传入新构造的回溯对象。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<inode_backtrace_t> generate_test_instances();

  /**
   * Compare two backtraces *for the same inode*.
   * @pre The backtraces are for the same inode
   *
   * @param other The backtrace to compare ourselves with
   * @param equivalent A bool pointer which will be set to true if
   * the other backtrace is equivalent to our own (has the same dentries)
   * @param divergent A bool pointer which will be set to true if
   * the backtraces have differing entries without versions supporting them
   *
   * @returns 1 if we are newer than the other, 0 if equal, -1 if older
   */
  // 调用方须传入两个可写标志位，返回零也可能只表示没有可比较的层级。
  int compare(const inode_backtrace_t& other,
               bool *equivalent, bool *divergent) const;

  // 仅清除两组变长记录，复用时仍保留起点 inode 和当前池号。
  void clear() {
    ancestors.clear();
    old_pools.clear();
  }

  // 第一跳从这个 inode 出发，调用 compare 前由调用方核对起点。
  inodeno_t ino;       // my ino
  // 下标零记录直接父目录，之后沿主目录项逐级向上。
  std::vector<inode_backpointer_t> ancestors;
  // 当前回溯所在的目标池号，读到 -1 时沿用本次查询的池。
  int64_t pool = -1;
  // 构链时排除当前池，避免迁回原池后把自身列为旧池。
  std::vector<int64_t> old_pools;
};
// 供对象属性的写入和读取路径直接编解码整个回溯。
WRITE_CLASS_ENCODER(inode_backtrace_t)

std::ostream& operator<<(std::ostream& out, const inode_backtrace_t& it);

// 完整相等还要求起点、池号及两个向量的长度、顺序和每个元素都相同。
inline bool operator==(const inode_backtrace_t& l,
                       const inode_backtrace_t& r) {
  return l.ino == r.ino &&
      l.pool == r.pool &&
      l.old_pools == r.old_pools &&
      l.ancestors == r.ancestors;
}

#endif
