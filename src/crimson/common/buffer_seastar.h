// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/temporary_buffer.hh>
#include "include/buffer.h"
#include "common/error_code.h"

namespace details {

// 用半开区间表示连续缓冲区，模板参数决定游标能否写入。
template<bool is_const>
class buffer_iterator_impl {
public:
  // 只读实例只暴露指向常量字节的指针。
  using pointer = std::conditional_t<is_const, const char*, char *>;
  // 借用源区间，迭代期间由调用方维持其有效性。
  buffer_iterator_impl(pointer first, const char* last)
    : pos(first), end_ptr(last)
  {}
  // 返回前移前的地址，供解码器按字节消费当前字段。
  pointer get_pos_add(size_t n) {
    auto r = pos;
    // 先推进再检查，越界抛出后不会恢复原游标。
    pos += n;
    // 刚好到尾端合法，超过尾端才报告缓冲区不足。
    if (pos > end_ptr) {
      throw buffer::end_of_buffer{};
    }
    return r;
  }
  // 查看下一字节的位置而不消费数据。
  pointer get() const {
    return pos;
  }
protected:
  // 记录下一次取数的起点。
  pointer pos;
  // 尾后地址只用于边界判断。
  const char* end_ptr;
};
} // namespace details

// 可写迭代器同时提供顺序访问和共享原缓冲区前缀两种操作。
class seastar_buffer_iterator : details::buffer_iterator_impl<false> {
  // 复用可写游标的越界检查。
  using parent = details::buffer_iterator_impl<false>;
  // 共享操作要求源对象是按字节存储的临时缓冲区。
  using temporary_buffer = seastar::temporary_buffer<char>;
public:
  // 从整段可写范围开始遍历，同时借用原对象供后续共享。
  seastar_buffer_iterator(temporary_buffer& b)
    : parent(b.get_write(), b.end()), buf(b)
  {}
  using parent::pointer;
  using parent::get_pos_add;
  using parent::get;
  // 返回原缓冲区前缀的共享视图，长度以字节计，游标不变。
  ceph::buffer::ptr get_ptr(size_t len);

private:
  // keep the reference to buf around, so it can be "shared" by get_ptr()
  // 这里只借用对象，直到调用共享操作时才取得独立引用。
  temporary_buffer& buf;
};

// 只读迭代器按游标复制切片，不保留可共享的缓冲区对象。
class const_seastar_buffer_iterator : details::buffer_iterator_impl<true> {
  // 通过只读基类限制对原始字节的访问。
  using parent = details::buffer_iterator_impl<true>;
  // 输入对象提供连续字节区的起止地址。
  using temporary_buffer = seastar::temporary_buffer<char>;
public:
  // 借用地址区间，源内存须覆盖后续所有取数操作。
  const_seastar_buffer_iterator(temporary_buffer& b)
    : parent(b.get_write(), b.end())
  {}
  using parent::pointer;
  using parent::get_pos_add;
  using parent::get;
  // 从当前位置复制指定字节数，越界时沿用基类异常。
  ceph::buffer::ptr get_ptr(size_t len);
};
