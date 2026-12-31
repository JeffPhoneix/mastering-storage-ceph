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

#ifndef CEPH_OBJECT_H
#define CEPH_OBJECT_H

#include <cstdint>
#include <iosfwd>
#include <list>
#include <string>
#include <string>
#include <string_view>

#include <fmt/compile.h>
#include <fmt/format.h>

#include "include/rados.h"

#include "hash.h"
#include "encoding.h"
#include "ceph_hash.h"

namespace ceph { class Formatter; }

// 单独保存对象名，同名对象还可以分属不同池或命名空间。
struct object_t {
  // 实例拥有名称字节，允许按显式长度保存内嵌零字符。
  std::string name;

  // 默认空名也可作为解码目标。
  object_t() {}
  // 字符指针构造只复制到首个零字符。
  // cppcheck-suppress noExplicitConstructor
  object_t(const char *s) : name(s) {}
  // 从已有字符串复制完整长度，原字符串仍可独立使用。
  // cppcheck-suppress noExplicitConstructor
  object_t(const std::string& s) : name(s) {}
  // 临时字符串可移交其存储。
  object_t(std::string&& s) : name(std::move(s)) {}
  // 按视图长度复制，构造完成后不再借用原始内存。
  object_t(std::string_view s) : name(s) {}

  // 排序和相等判断都只取决于名称。
  auto operator<=>(const object_t&) const noexcept = default;

  // 与另一个对象交换名称及其存储。
  void swap(object_t& o) {
    name.swap(o.name);
  }
  // 复用实例时清空逻辑长度，容量可能保留。
  void clear() {
    name.clear();
  }

  // 将带长度的名称追加到已有缓冲链末尾。
  void encode(ceph::buffer::list &bl) const;
  // 读一个名称并推进调用方的迭代器。
  void decode(ceph::buffer::list::const_iterator &bl);

  void dump(ceph::Formatter *f) const;

  static std::list<object_t> generate_test_instances();
};
// 通用编码入口转发给对象自身的读写方法。
WRITE_CLASS_ENCODER(object_t)

std::ostream& operator<<(std::ostream& out, const object_t& o);

namespace std {
// 为本地无序容器提供与名称相等关系配套的散列。
template<> struct hash<object_t> {
  // 显式传入名称长度，避免在中间的零字节处停止。
  size_t operator()(const object_t& r) const {
    //static hash<string> H;
    //return H(r.name);
    // 这里固定使用 Linux 算法，不能据此推断存储池选择的放置算法。
    return ceph_str_hash_linux(r.name.c_str(), r.name.length());
  }
};
} // namespace std


// 把文件或目录的编号组合转换为底层对象名。
struct file_object_t {
  // 前项为索引节点号，后项可为文件对象序号或目录分片编码。
  uint64_t ino, bno;
  // 两个编号各最多占十六个十六进制字符，加上点和终止符共需三十四字节。
  mutable char buf[34];

  // 只保存编号，首次请求字符串时才格式化。
  file_object_t(uint64_t i=0, uint64_t b=0) : ino(i), bno(b) {
    // 空首字节标记缓存尚未填充。
    buf[0] = 0;
  }
  
  // 常量调用也可能写缓存，同一实例的并发首次访问需要外部同步。
  const char *c_str() const;

  // 转换后名称由结果对象持有，可安全存入异步删除队列。
  operator object_t() {
    // 构造时复制缓存内容，不向外传递临时对象的指针。
    return object_t(c_str());
  }
};


// ---------------------------
// snaps

// 统一封装真实快照号与当前版本、快照目录等特殊值。
struct snapid_t {
  // 按无符号六十四位保存协议值。
  uint64_t val;
  // 默认零与表示当前版本的特殊值不同。
  // cppcheck-suppress noExplicitConstructor
  constexpr snapid_t(uint64_t v=0) : val(v) {}
  // 累加会改写原值并按值返回更新结果。
  snapid_t operator+=(snapid_t o) { val += o.val; return *this; }
  // 前置递增也返回副本，不跳过保留编号。
  snapid_t operator++() { ++val; return *this; }
  // 允许直接参与协议常量比较和整数散列。
  constexpr operator uint64_t() const { return val; }
};

// 普通编码只写一个小端六十四位整数。
inline void encode(snapid_t i, ceph::buffer::list &bl) {
  using ceph::encode;
  encode(i.val, bl);
}
// 按同一固定宽度读取，不额外识别特殊值。
inline void decode(snapid_t &i, ceph::buffer::list::const_iterator &p) {
  using ceph::decode;
  decode(i.val, p);
}

// 连续缓冲编码也沿用相同的整数表示。
template<>
struct denc_traits<snapid_t> {
  // 允许通用编码器选择此类型的专用实现。
  static constexpr bool supported = true;
  // 快照号布局不依赖对端特性。
  static constexpr bool featured = false;
  // 固定宽度允许预先计算编码上界。
  static constexpr bool bounded = true;
  // 此特化使用连续内存迭代器读写。
  static constexpr bool need_contiguous = true;
  // 将一个整数所需空间累加到已有预算。
  static void bound_encode(const snapid_t& o, size_t& p) {
    denc(o.val, p);
  }
  // 在预留的连续区域顺序写入快照号。
  static void encode(const snapid_t &o, ceph::buffer::list::contiguous_appender& p) {
    denc(o.val, p);
  }
  // 从当前位置读取整数并推进游标。
  static void decode(snapid_t& o, ceph::buffer::ptr::const_iterator &p) {
    denc(o.val, p);
  }
};

std::ostream& operator<<(std::ostream& out, const snapid_t& s);

namespace fmt {
template <>
struct formatter<snapid_t> {

  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  auto format(const snapid_t& snp, format_context& ctx) const -> format_context::iterator;
};
} // namespace fmt

// 缓存按对象名和快照号共同区分同名对象的不同版本。
struct sobject_t {
  // 保存不含快照后缀的名称。
  object_t oid;
  // 指定名称对应的版本。
  snapid_t snap;

  // 默认空名配零号，尚未指定当前版本。
  sobject_t() : snap(0) {}
  // 将传入的名称和版本一起保存。
  sobject_t(object_t o, snapid_t s) : oid(o), snap(s) {}

  // 按声明顺序先比较名称，同名再比较快照。
  auto operator<=>(const sobject_t&) const noexcept = default;

  // 两部分必须一起交换，才能保持名称和版本配对。
  void swap(sobject_t& o) {
    oid.swap(o.oid);
    // 暂存旧编号，避免第二次赋值丢失原版本。
    snapid_t t = snap;
    snap = o.snap;
    o.snap = t;
  }

  // 顺序拼接名称与版本，没有额外的外层长度。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    // 先写可变长名称，让读取方能定位后续整数。
    encode(oid, bl);
    // 名称后紧跟固定宽度的快照号。
    encode(snap, bl);
  }
  // 按写入顺序就地恢复，两个字段不会一起回滚。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    // 先消费名称及其长度前缀。
    decode(oid, bl);
    // 此处输入不足时名称可能已经更新。
    decode(snap, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<sobject_t> generate_test_instances();
};
// 让通用容器编码复用上述字段顺序。
WRITE_CLASS_ENCODER(sobject_t)

std::ostream& operator<<(std::ostream& out, const sobject_t &o);

namespace std {
// 复合键的两个分量都参与选桶。
template<> struct hash<sobject_t> {
  // 两个静态函数对象没有每次调用共享的累积状态。
  size_t operator()(const sobject_t &r) const {
    static hash<object_t> H;
    static rjhash<uint64_t> I;
    // 异或只给出散列值，冲突时仍须比较两个字段。
    return H(r.oid) ^ I(r.snap);
  }
};
} // namespace std

#endif
