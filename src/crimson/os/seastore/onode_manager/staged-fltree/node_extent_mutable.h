// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstring>

#include "fwd.h"

#pragma once

namespace crimson::os::seastore::onode {

/**
 * NodeExtentMutable
 *
 * A thin wrapper of NodeExtent to make sure that only the newly allocated
 * or the duplicated NodeExtent is mutable, and the memory modifications are
 * safe within the extent range.
 */
// 写视图不拥有缓冲区，调用者必须保持对应节点版本存活。
class NodeExtentMutable {
 public:
  // 按目标指针写入互不重叠的字节，源区间由调用者保证可读。
  void copy_in_absolute(void* dst, const void* src, extent_len_t len) {
    // 只允许覆盖当前视图内的目标范围。
    assert(is_safe(dst, len));
    std::memcpy(dst, src, len);
  }
  // 按对象实际占用的字节复制，调用者负责传入布局所需的表示。
  template <typename T>
  void copy_in_absolute(void* dst, const T& src) {
    copy_in_absolute(dst, &src, sizeof(T));
  }

  // 按当前视图内的字节偏移写入并返回落点。
  const void* copy_in_relative(
      extent_len_t dst_offset, const void* src, extent_len_t len) {
    // 子视图从自身起点计算，不能再次叠加节点内偏移。
    auto dst = get_write() + dst_offset;
    copy_in_absolute(dst, src, len);
    return dst;
  }
  // 以类型大小确定写入长度，返回缓冲区中对应的只读指针。
  template <typename T>
  const T* copy_in_relative(
      extent_len_t dst_offset, const T& src) {
    auto dst = copy_in_relative(dst_offset, &src, sizeof(T));
    return static_cast<const T*>(dst);
  }

  // 在同一视图内按有符号字节距离搬移，负值向低地址移动。
  void shift_absolute(const void* src, extent_len_t len, int offset) {
    // 源和目标都必须完全落在视图内。
    assert(is_safe(src, len));
    char* to = (char*)src + offset;
    assert(is_safe(to, len));
    // 非空区间可能互相覆盖，移动时需保留尚未复制的源字节。
    if (len != 0) {
      std::memmove(to, src, len);
    }
  }
  // 将源偏移换成指针后沿用同一套移动边界检查。
  void shift_relative(extent_len_t src_offset, extent_len_t len, int offset) {
    shift_absolute(get_write() + src_offset, len, offset);
  }

  // 填充范围受当前视图限制，切到载荷子视图后不能覆盖值头。
  void set_absolute(void* dst, int value, extent_len_t len) {
    assert(is_safe(dst, len));
    std::memset(dst, value, len);
  }
  // 以视图起点为基准定位待填充区。
  void set_relative(extent_len_t dst_offset, int value, extent_len_t len) {
    auto dst = get_write() + dst_offset;
    set_absolute(dst, value, len);
  }

  // 对已经原地修改的对象核实整个对象都在允许范围内。
  template <typename T>
  void validate_inplace_update(const T& updated) {
    assert(is_safe(&updated, sizeof(T)));
  }

  // 读写指针指向同一份内存，读取可立即看到本次修改。
  const char* get_read() const { return p_start; }
  // 直接写入时调用方自行控制范围。
  char* get_write() { return p_start; }
  // 返回视图字节数，只有整节点才受节点尺寸约束。
  extent_len_t get_length() const {
#ifndef NDEBUG
    if (node_offset == 0) {
      assert(is_valid_node_size(length));
    }
#endif
    return length;
  }
  // 返回相对整节点的偏移，供值重放计算载荷逻辑地址。
  node_offset_t get_node_offset() const { return node_offset; }

  // 从整节点切出非零偏移的子视图，用于限制值更新范围。
  NodeExtentMutable get_mutable_absolute(const void* dst, node_offset_t len) const {
    // 禁止在子视图上再次切片，否则相对偏移会丢失外层基址。
    assert(node_offset == 0);
    assert(is_safe(dst, len));
    // 起点偏移零保留给整节点。
    assert((const char*)dst != get_read());
    // 只复制视图描述，父视图仍指向完整节点。
    auto ret = *this;
    node_offset_t offset = (const char*)dst - get_read();
    assert(offset != 0);
    // 将读写基址和可访问长度都收窄到目标区间。
    ret.p_start += offset;
    ret.length = len;
    // 单独保留相对节点的字节距离，供地址换算使用。
    ret.node_offset = offset;
    return ret;
  }
  // 由节点内偏移定位子区间，复用绝对地址的检查。
  NodeExtentMutable get_mutable_relative(
      node_offset_t offset, node_offset_t len) const {
    return get_mutable_absolute(get_read() + offset, len);
  }

 private:
  // 只有节点区间能直接用底层缓冲区构造完整视图。
  NodeExtentMutable(char* p_start, extent_len_t length)
    : p_start{p_start}, length{length} {}
  // 按左闭右开区间检查，末端恰好相接也合法。
  bool is_safe(const void* src, extent_len_t len) const {
    return ((const char*)src >= p_start) &&
           ((const char*)src + len <= p_start + length);
  }

  // 借用的当前视图首字节，可能位于节点内部。
  char* p_start;
  // 当前视图覆盖的字节数。
  extent_len_t length;
  // 零表示整节点，非零表示子视图起点相对节点的字节数。
  node_offset_t node_offset = 0;

  friend class NodeExtent;
};

}
