// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_INCLUDE_BTREE_MAP_H
#define CEPH_INCLUDE_BTREE_MAP_H

#include "include/cpp-btree/btree.h"
#include "include/cpp-btree/btree_map.h"
#include "include/ceph_assert.h"   // cpp-btree uses system assert, blech
#include "include/encoding.h"

// 顺序追加条目数和键值对，缓冲中不保存树节点布局。
template<class T, class U>
inline void encode(const btree::btree_map<T,U>& m, ceph::buffer::list& bl)
{
  using ceph::encode;
  // 计数占三十二位，调用方须确保条目总数可表示。
  __u32 n = (__u32)(m.size());
  // 先写条目数，让接收端知道需读取多少对。
  encode(n, bl);
  // 按树的键序遍历，每轮写入一项。
  for (typename btree::btree_map<T,U>::const_iterator p = m.begin(); p != m.end(); ++p) {
    // 先写键，解码端据此确定值的落点。
    encode(p->first, bl);
    // 紧接着写值，两者之间没有额外的容器头。
    encode(p->second, bl);
  }
}
// 需要按特性选择编码时，键和值共用传入的特性位。
template<class T, class U>
inline void encode(const btree::btree_map<T,U>& m, ceph::buffer::list& bl, uint64_t features)
{
  using ceph::encode;
  // 特性不改变条目数的宽度。
  __u32 n = (__u32)(m.size());
  encode(n, bl);
  // 逐项写入，容器本身不另存特性位。
  for (typename btree::btree_map<T,U>::const_iterator p = m.begin(); p != m.end(); ++p) {
    // 键的编码也可能依赖特性，不能只传给值。
    encode(p->first, bl, features);
    // 对应的值沿用同一组特性。
    encode(p->second, bl, features);
  }
}
// 从当前位置读出一张表，迭代器随字段读取向前移动。
template<class T, class U>
inline void decode(btree::btree_map<T,U>& m, ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  __u32 n;
  // 成功读到数量后才会替换旧内容。
  decode(n, p);
  // 清表后逐项填充，后续解码异常不会回滚旧表。
  m.clear();
  // 即使出现重复键也按头部数量消费键值对。
  while (n--) {
    T k;
    // 先解出键，才能查找或创建目标槽位。
    decode(k, p);
    // 重复键复用已有槽位，值解码失败时新键可能已经插入。
    decode(m[k], p);
  }
}
// 外层已记录数量时只追加键值对。
template<class T, class U>
inline void encode_nohead(const btree::btree_map<T,U>& m, ceph::buffer::list& bl)
{
  using ceph::encode;
  // 按与带头编码相同的顺序逐项输出。
  for (typename btree::btree_map<T,U>::const_iterator p = m.begin(); p != m.end(); ++p) {
    // 每个键后面立即跟随它对应的值。
    encode(p->first, bl);
    encode(p->second, bl);
  }
}
// 外层须传入非负条目数，迭代器应已指向第一个键。
template<class T, class U>
inline void decode_nohead(int n, btree::btree_map<T,U>& m, ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  // 即使传入零项也会丢弃原表。
  m.clear();
  // 按外层计数读取，无法靠缓冲末尾区分下一字段。
  while (n--) {
    T k;
    // 从当前位置恢复本项的键。
    decode(k, p);
    // 直接向表内解码，异常可能留下部分结果。
    decode(m[k], p);
  }
}

#endif
