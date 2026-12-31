// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <map>
#include <string>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "include/buffer.h"

namespace crimson::os {

// 对象引用计数不提供线程同步，分片内操作直接访问页表。
struct Object : public boost::intrusive_ref_counter<
  Object,
  boost::thread_unsafe_counter>
{
  // 数据和元数据接口都用缓冲链承载可分段的字节序列。
  using bufferlist = ceph::bufferlist;

  // object data in fixed-size pages, overwritten in place; a missing page
  // reads as zeros, and bytes past size are always zero
  // 每页 64 KiB，字节偏移除以页长得到页号。
  static constexpr uint64_t DATA_PAGE_SIZE = 64 << 10;
  // 只登记已分配的页，页表副本可以共享底层缓冲区。
  std::map<uint64_t, ceph::bufferptr> pages; // page index -> page
  // 逻辑末尾的字节偏移，初始为零，扩展时允许没有对应页。
  uint64_t size = 0;
  // use transparent comparator for better performance, see
  // https://en.cppreference.com/w/cpp/utility/functional/less_void
  // 对象扩展属性按名称索引，可用字符串视图直接查询。
  std::map<std::string,bufferlist,std::less<>> xattr;
  // 有序键值的头部可独立读写，清空整个映射时一起清除。
  bufferlist omap_header;
  // 键的排序决定范围删除和回调遍历的边界。
  std::map<std::string,bufferlist> omap;

  // 持有对象引用可使其在索引移除后继续存活。
  typedef boost::intrusive_ptr<Object> Ref;

  // 空对象起初无需分配数据页。
  Object() = default;

  // interface for object data
  // 返回逻辑字节数，供读取裁剪和容量记账。
  size_t get_size() const;
  // 按指定字节数返回页切片或零，调用方负责裁剪到对象末尾。
  ceph::bufferlist read(uint64_t offset, uint64_t len) const;
  // 从字节偏移处覆盖缓冲链涉及的范围，保留其余数据。
  int write(uint64_t offset, const bufferlist &bl);
  // 按源和目标字节偏移复制数据，元数据由分片另行复制。
  int clone(Object *src, uint64_t srcoff, uint64_t len,
	     uint64_t dstoff);
  // 把参数作为新的逻辑字节数，缩短时清理被截去的数据。
  int truncate(uint64_t offset);

  // 将逻辑内容及元数据写成与页分布无关的记录。
  void encode(bufferlist& bl) const;
  // 从连续逻辑数据重新分页，并按编码顺序恢复元数据。
  void decode(bufferlist::const_iterator& p);

private:
  // 以页号取得独占可写缓冲区，必要时分配或复制整页。
  ceph::bufferptr& get_writable_page(uint64_t idx);
  // 从指定字节位置清零所在页的剩余部分，跳过空洞。
  void zero_tail(uint64_t from);
};
// 分片通过此别名在一次操作中保留对象。
using ObjectRef = boost::intrusive_ptr<Object>;

}
