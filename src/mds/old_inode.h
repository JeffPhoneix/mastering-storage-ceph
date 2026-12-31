// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- 
// vim: ts=8 sw=2 smarttab
#ifndef CEPH_OLD_INODE_H
#define CEPH_OLD_INODE_H

#include <list>
#include <memory> // for std::allocator
#include <string>

#include "include/cephfs/types.h" // for inode_t
#include "include/encoding.h"
#include "include/object.h" // for snapid_t

// 写时复制保留一段快照共用的 inode 版本，区间上界由外层映射的键保存。
template<template<typename> class Allocator = std::allocator>
struct old_inode_t {
  // 可见区间包含此下界，按上界找到候选后仍须排除区间空隙。
  snapid_t first;
  // 保存分离时的元数据，历史版本的客户端写范围会按快照边界裁剪。
  inode_t<Allocator> inode;
  // 同期扩展属性随旧版本保存，避免快照读取当前属性。
  xattr_map<Allocator> xattrs;

  // 将区间起点、历史 inode 和扩展属性作为一条版本记录编码。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 解码后扩展属性值使用独立缓冲区。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<old_inode_t> generate_test_instances();
};

// These methods may be moved back to mdstypes.cc when we have pmr
// 历史记录沿用调用方指定的 inode 编码特性。
template<template<typename> class Allocator>
void old_inode_t<Allocator>::encode(ceph::buffer::list& bl, uint64_t features) const
{
  // 第二版封装要求读取方至少理解第二版布局。
  ENCODE_START(2, 2, bl);
  // 只写起点，终点随外层快照映射编码。
  encode(first, bl);
  // 将特性掩码传给嵌套 inode 以选择兼容格式。
  encode(inode, bl, features);
  // 扩展属性紧随所属版本，不能与当前 inode 的属性混用。
  encode(xattrs, bl);
  ENCODE_FINISH(bl);
}

// 兼容旧封装，按写入顺序还原一个快照区间的内容。
template<template<typename> class Allocator>
void old_inode_t<Allocator>::decode(ceph::buffer::list::const_iterator& bl)
{
  // 识别历史版本头并为带长度的记录限定读取边界。
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 先恢复可见下界，再读取此区间共享的元数据。
  decode(first, bl);
  decode(inode, bl);
  // 深拷贝每个属性值，避免小属性长期占用整段输入缓冲区。
  decode_noshare<Allocator>(xattrs, bl);
  // 检查记录边界并越过本版未消费的尾部字段。
  DECODE_FINISH(bl);
}

template<template<typename> class Allocator>
void old_inode_t<Allocator>::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("first", first);
  inode.dump(f);
  f->open_object_section("xattrs");
  for (const auto &p : xattrs) {
    std::string v(p.second.c_str(), p.second.length());
    f->dump_string(p.first.c_str(), v);
  }
  f->close_section();
}

template<template<typename> class Allocator>
auto old_inode_t<Allocator>::generate_test_instances() -> std::list<old_inode_t<Allocator>>
{
  std::list<old_inode_t<Allocator>> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().first = 2;
  std::list<inode_t<Allocator>> ils = inode_t<Allocator>::generate_test_instances();
  ls.back().inode = ils.back();
  ls.back().xattrs["user.foo"] = ceph::buffer::copy("asdf", 4);
  ls.back().xattrs["user.unprintable"] = ceph::buffer::copy("\000\001\002", 3);
  return ls;
}

// 供外层容器逐项写出旧版本并向内传递编码特性。
template<template<typename> class Allocator>
inline void encode(const old_inode_t<Allocator> &c, ::ceph::buffer::list &bl, uint64_t features)
{
  ENCODE_DUMP_PRE();
  c.encode(bl, features);
  ENCODE_DUMP_POST(cl);
}
// 供容器从当前位置恢复一个旧版本并推进迭代器。
template<template<typename> class Allocator>
inline void decode(old_inode_t<Allocator> &c, ::ceph::buffer::list::const_iterator &p)
{
  c.decode(p);
}

#endif
