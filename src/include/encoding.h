// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_ENCODING_H
#define CEPH_ENCODING_H

#include <concepts>
#include <set>
#include <map>
#include <deque>
#include <vector>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <array>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <list>
#include <memory>
#include <utility>

#include <boost/container/small_vector.hpp>
#include <boost/optional/optional_io.hpp>
#include <boost/tuple/tuple.hpp>

#ifdef ENCODE_DUMP_PATH
#include <climits>
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#endif

#include "common/ceph_time.h"

#include "include/compat.h"
#include "include/int_types.h"

#include "common/convenience.h"
#include "common/container_concepts.h"

#include "byteorder.h"
#include "buffer.h"

// pull in the new-style encoding so that we get the denc_traits<> definition.
#include "denc.h"

#include "assert.h"

using namespace ceph;

namespace ceph {

/*
 * Notes on feature encoding:
 *
 * - The default encode() methods have a features argument with a default parameter
 *   (which goes to zero).
 * - Normal classes will use WRITE_CLASS_ENCODER, with that features=0 default.
 * - Classes that _require_ features will use WRITE_CLASS_ENCODER_FEATURES, which
 *   does not define the default.  Any caller must explicitly pass it in.
 * - STL container macros have two encode variants: one with a features arg, and one
 *   without.
 *
 * The result:
 * - A feature encode() method will fail to compile if a value is not
 *   passed in.
 * - The feature varianet of the STL templates will be used when the feature arg is
 *   provided.  It will be passed through to any template arg types, but it will be
 *   ignored when not needed.
 */

// --------------------------------------
// base types

// 原样追加对象表示，调用方须保证字段布局和字节序已经符合协议。
template<class T>
inline void encode_raw(const T& t, bufferlist& bl)
{
  bl.append((char*)&t, sizeof(t));
}
// 从当前位置跨段复制固定字节数，输入不足时抛出异常且不回退游标。
template<class T>
inline void decode_raw(T& t, bufferlist::const_iterator &p)
{
  p.copy(sizeof(t), (char*)&t);
}

// 为可直接传输的类型生成读写重载，特性位不参与字节转换。
#define WRITE_RAW_ENCODER(type)						\
  inline void encode(const type &v, ::ceph::bufferlist& bl, uint64_t features=0) { ::ceph::encode_raw(v, bl); } \
  inline void decode(type &v, ::ceph::bufferlist::const_iterator& p) { ::ceph::decode_raw(v, p); }

// 单字节整数没有端序差异，已转换的小端包装类型也可直接复制。
WRITE_RAW_ENCODER(__u8)
#ifndef _CHAR_IS_SIGNED
WRITE_RAW_ENCODER(__s8)
#endif
WRITE_RAW_ENCODER(char)
WRITE_RAW_ENCODER(ceph_le64)
WRITE_RAW_ENCODER(ceph_le32)
WRITE_RAW_ENCODER(ceph_le16)

// 将布尔值规范为一个字节的零或一，避免依赖本机布尔类型布局。
inline void encode(const bool &v, bufferlist& bl) {
  __u8 vv = v;
  encode_raw(vv, bl);
}
// 先读完整的标志字节再改写目标，任意非零值都转换为真。
inline void decode(bool &v, bufferlist::const_iterator& p) {
  __u8 vv;
  decode_raw(vv, p);
  v = vv;
}


// -----------------------------------
// int types

// 同宽整数先赋给小端包装类型再写出，读取时通过反向赋值恢复主机序。
#define WRITE_INTTYPE_ENCODER(type, etype)				\
  inline void encode(type v, ::ceph::bufferlist& bl, uint64_t features=0) { \
    ceph_##etype e;					                \
    e = v;                                                              \
    ::ceph::encode_raw(e, bl);						\
  }									\
  inline void decode(type &v, ::ceph::bufferlist::const_iterator& p) {	\
    ceph_##etype e;							\
    ::ceph::decode_raw(e, p);						\
    v = e;								\
  }

// 同位宽的有符号和无符号值使用相同的小端字段宽度。
WRITE_INTTYPE_ENCODER(uint64_t, le64)
WRITE_INTTYPE_ENCODER(int64_t, le64)
WRITE_INTTYPE_ENCODER(uint32_t, le32)
WRITE_INTTYPE_ENCODER(int32_t, le32)
WRITE_INTTYPE_ENCODER(uint16_t, le16)
WRITE_INTTYPE_ENCODER(int16_t, le16)

// -----------------------------------
// float types
//
// NOTE: The following code assumes all supported platforms use IEEE binary32
// as float and IEEE binary64 as double floating-point format.  The assumption
// is verified by the assertions below.
//
// Under this assumption, we can use raw encoding of floating-point types
// on little-endian machines, but we still need to perform a byte swap
// on big-endian machines to ensure cross-architecture compatibility.
// To achieve that, we bit-cast the values as integers first, which are
// byte-swapped via the ceph_le types as above. The extra conversions
// are optimized away on little-endian machines by the compiler.
// 按位保留浮点表示再借同宽整数调整端序，避免数值转换丢失小数或特殊值。
#define WRITE_FLTTYPE_ENCODER(type, itype, etype)			\
  static_assert(sizeof(type) == sizeof(itype));				\
  static_assert(std::numeric_limits<type>::is_iec559,			\
	      "floating-point type not using IEEE754 format");		\
  inline void encode(type v, ::ceph::bufferlist& bl, uint64_t features=0) { \
    ceph_##etype e;							\
    e = std::bit_cast<itype>(v);					\
    ::ceph::encode_raw(e, bl);						\
  }									\
  inline void decode(type &v, ::ceph::bufferlist::const_iterator& p) {	\
    ceph_##etype e;							\
    ::ceph::decode_raw(e, p);						\
    itype raw = e;							\
    v = std::bit_cast<type>(raw);					\
  }

WRITE_FLTTYPE_ENCODER(float, uint32_t, le32)
WRITE_FLTTYPE_ENCODER(double, uint64_t, le64)

// see denc.h for ENCODE_DUMP_PATH discussion and definition.
#ifdef ENCODE_DUMP_PATH
# define ENCODE_DUMP_PRE()			\
  unsigned pre_off = bl.length()
# define ENCODE_DUMP_POST(cl)						\
  do {									\
    static int i = 0;							\
    i++;								\
    int bits = 0;							\
    for (unsigned t = i; t; bits++)					\
      t &= t - 1;							\
    if (bits > 2)							\
      break;								\
    char fn[PATH_MAX];							\
    snprintf(fn, sizeof(fn), ENCODE_STRINGIFY(ENCODE_DUMP_PATH) "/%s__%d.%x", #cl, getpid(), i++); \
    int fd = ::open(fn, O_WRONLY|O_TRUNC|O_CREAT|O_CLOEXEC|O_BINARY, 0644);		\
    if (fd >= 0) {							\
      ::ceph::bufferlist sub;						\
      sub.substr_of(bl, pre_off, bl.length() - pre_off);		\
      sub.write_fd(fd);							\
      ::close(fd);							\
    }									\
  } while (0)
#else
# define ENCODE_DUMP_PRE()
# define ENCODE_DUMP_POST(cl)
#endif


// 普通类只把缓冲链交给成员编码器，即使上层传入特性也会忽略。
#define WRITE_CLASS_ENCODER(cl)						\
  inline void encode(const cl& c, ::ceph::buffer::list &bl, uint64_t features=0) { \
    ENCODE_DUMP_PRE(); c.encode(bl); ENCODE_DUMP_POST(cl); }		\
  inline void decode(cl &c, ::ceph::bufferlist::const_iterator &p) { c.decode(p); }

// 在类作用域内提供成员重载，读写仍由传入对象自身实现。
#define WRITE_CLASS_MEMBER_ENCODER(cl)					\
  inline void encode(const cl &c, ::ceph::bufferlist &bl) const {	\
    ENCODE_DUMP_PRE(); c.encode(bl); ENCODE_DUMP_POST(cl); }		\
  inline void decode(cl &c, ::ceph::bufferlist::const_iterator &p) { c.decode(p); }

// 布局等格式依赖协商结果，调用方必须显式传入特性掩码。
#define WRITE_CLASS_ENCODER_FEATURES(cl)				\
  inline void encode(const cl &c, ::ceph::bufferlist &bl, uint64_t features) { \
    ENCODE_DUMP_PRE(); c.encode(bl, features); ENCODE_DUMP_POST(cl); }	\
  inline void decode(cl &c, ::ceph::bufferlist::const_iterator &p) { c.decode(p); }

// 允许省略掩码时仍调用带特性的成员函数，缺省按零处理。
#define WRITE_CLASS_ENCODER_OPTIONAL_FEATURES(cl)				\
  inline void encode(const cl &c, ::ceph::bufferlist &bl, uint64_t features = 0) { \
    ENCODE_DUMP_PRE(); c.encode(bl, features); ENCODE_DUMP_POST(cl); }	\
  inline void decode(cl &c, ::ceph::bufferlist::const_iterator &p) { c.decode(p); }

// 用协议规定的整数类型承载本地值，收窄前须由调用方保证范围。
template<typename Int>
inline void encode_assign(const auto& t, ::ceph::bufferlist& bl, uint64_t features=0)
{
  Int i = static_cast<Int>(t);
  ::encode(i, bl);
}

// 按约定整数宽度读完再转回目标类型，不检查枚举取值是否合法。
template<typename Int>
inline void decode_assign(auto& t, ::ceph::bufferlist::const_iterator& p)
{
  Int i;
  ::decode(i, p);
  t = static_cast<std::remove_reference_t<decltype(t)>>(i);
}

namespace encoding_detail {

// 容器项数和字节长度共用四字节前缀，超出 32 位的部分会被截掉。
inline void encode_count(size_t n, bufferlist& bl)
{
  // Legacy container/string lengths are stored as 32-bit values on the wire.
  encode(static_cast<__u32>(n), bl);
}

// 只消费计数字段，后续元素或字节是否齐全由实际读取路径判断。
inline __u32 decode_count(bufferlist::const_iterator& p)
{
  __u32 n;
  decode(n, p);
  return n;
}

// 追加裸数据时跳过空区间，零长度无需访问数据指针。
inline void append_bytes(const void *data, size_t len, bufferlist& bl)
{
  if (len)
    bl.append(static_cast<const char *>(data), len);
}

// 先记录字节数再写原始内容，空值仍占用长度前缀。
inline void encode_bytes(const void *data, size_t len, bufferlist& bl)
{
  encode_count(len, bl);
  append_bytes(data, len, bl);
}

} // namespace encoding_detail

// 视图按显式长度写入，内部空字符也属于有效数据。
inline void encode(std::string_view s, bufferlist& bl, uint64_t features=0)
{
  encoding_detail::encode_bytes(s.data(), s.length(), bl);
}
// 借用字符串的连续内存生成视图，和直接编码视图保持相同格式。
inline void encode(const std::string& s, bufferlist& bl, uint64_t features=0)
{
  return encode(std::string_view(s), bl, features);
}
// 取出字节长度后按覆盖语义恢复字符串。
inline void decode(std::string& s, bufferlist::const_iterator& p)
{
  const auto len = encoding_detail::decode_count(p);
  // 迭代器向字符串尾部追加，须先移除旧内容，读到一半失败时可能留下前缀。
  s.clear();
  p.copy(len, s);
}

// 外层已经记录字节数时只追加视图内容。
inline void encode_nohead(std::string_view s, bufferlist& bl)
{
  encoding_detail::append_bytes(s.data(), s.length(), bl);
}
// 转成视图后沿用无长度格式，末尾不额外写终止符。
inline void encode_nohead(const std::string& s, bufferlist& bl)
{
  encode_nohead(std::string_view(s), bl);
}
// 由外层提供字节数，游标从正文首字节开始。
inline void decode_nohead(unsigned len, std::string& s, bufferlist::const_iterator& p)
{
  s.clear();
  p.copy(len, s);
}

// const char* (encode only, string compatible)
// 字符指针须指向以零结尾的串，首个零之后的数据不会写入。
inline void encode(const char *s, bufferlist& bl)
{
  encode(std::string_view(s), bl);
}

// opaque byte vectors
// 每个元素正好一个字节，可把整个向量作为连续数据写出。
inline void encode(std::vector<uint8_t>& v, bufferlist& bl)
{
  encoding_detail::encode_bytes(v.data(), v.size(), bl);
}

// 向量先按前缀调整大小，再将各段数据拷入连续存储。
inline void decode(std::vector<uint8_t>& v, bufferlist::const_iterator& p)
{
  const auto len = encoding_detail::decode_count(p);
  // 分配发生在核实正文是否完整之前，读取失败不会还原旧大小。
  v.resize(len);
  p.copy(len, (char *)v.data());
}

// -----------------------------
// buffers

// bufferptr (encapsulated)
// 单段缓冲按可见区间的长度封装，底层分配的其他字节不会写出。
inline void encode(const buffer::ptr& bp, bufferlist& bl)
{
  const auto len = bp.length();
  encoding_detail::encode_count(len, bl);
  // 非空时追加持有同一底层存储的引用，源指针仍可使用。
  if (len)
    bl.append(bp);
}
// 目标要求连续内存，先用临时链收齐指定范围再决定能否复用。
inline void decode(buffer::ptr& bp, bufferlist::const_iterator& p)
{
  const auto len = encoding_detail::decode_count(p);

  bufferlist s;
  // 逐段引用切片并推进游标，输入不足时临时链析构，原目标尚未改写。
  p.copy(len, s);

  // Return without assignment:
  // 零长度只消费长度头，复用已有指针时仍保留它原先指向的数据。
  if (!len) {
    return;
  }

  // ...if the buffer::list contains only a single buffer, we
  // re-use it:
  // 相邻切片可能已合并，只要结果剩一段就能直接让目标持有该段。
  if (1 == s.get_num_buffers()) {
    bp = s.front();
    return;
  }

  // ...flatten the buffer::list:
  // 跨段时先取得连续视图再复制出独立缓冲，临时链退出作用域后即可释放。
  bp = buffer::copy(s.c_str(), s.length());
}

// bufferlist (encapsulated)
// 以所有分段的总字节数封装，接收方无需知道发送端如何分段。
inline void encode(const bufferlist& s, bufferlist& bl)
{
  encoding_detail::encode_count(s.length(), bl);
  // 追加新链节点共享底层数据，源链仍保留内容供再次编码。
  bl.append(s);
}
// 仅在调用方放弃源链内容时使用转移式编码。
inline void encode_destructively(bufferlist& s, bufferlist& bl)
{
  encoding_detail::encode_count(s.length(), bl);
  // 长度已记下，此时可把节点接到目标链末尾并清空源链。
  bl.claim_append(s);
}
// MClientReply 连续读取跟踪、附加和快照数据，每次只取当前长度指定的字节。
inline void decode(bufferlist& s, bufferlist::const_iterator& p)
{
  const auto len = encoding_detail::decode_count(p);
  // 即使长度为零也释放目标原有的节点引用。
  s.clear();
  // 分段追加期间若遇到输入末尾，目标可能只含部分数据，异常交给上层处理。
  p.copy(len, s);
}

// 无头形式只追加链内容，边界由外层协议维护。
inline void encode_nohead(const bufferlist& s, bufferlist& bl)
{
  bl.append(s);
}
// 用外层给出的字节数替换整条目标链，不再取长度头。
inline void decode_nohead(unsigned len, bufferlist& s, bufferlist::const_iterator& p)
{
  s.clear();
  p.copy(len, s);
}

// Time, since the templates are defined in std::chrono. The default encodings
// for time_point and duration are backward-compatible with utime_t, but
// truncate seconds to 32 bits so are not guaranteed to round-trip.

// 兼容旧时间戳的布局，先由时钟按自身纪元换算为秒和纳秒。
template<clock_with_timespec Clock, typename Duration>
void encode(const std::chrono::time_point<Clock, Duration>& t,
	    ceph::bufferlist &bl) {
  auto ts = Clock::to_timespec(t);
  // A 32 bit count of seconds causes me vast unhappiness.
  // 秒数收窄为无符号 32 位，负值或超范围时间不能靠解码还原。
  uint32_t s = ts.tv_sec;
  uint32_t ns = ts.tv_nsec;
  // 整秒在前，秒内纳秒数在后，两者各占四字节。
  encode(s, bl);
  encode(ns, bl);
}

// 收发双方须约定同一时钟纪元，例如监视器信息从第六版起按实时时钟读取加入时间。
template<clock_with_timespec Clock, typename Duration>
void decode(std::chrono::time_point<Clock, Duration>& t,
	    bufferlist::const_iterator& p) {
  uint32_t s;
  uint32_t ns;
  // 两个字段都读完才构造本机时间，第二次读取失败时目标时间点保持原值。
  decode(s, p);
  decode(ns, p);
  struct timespec ts = {
    static_cast<time_t>(s),
    static_cast<long int>(ns)};

  // 交由时钟解释秒和纳秒，先前截掉的秒数高位无法恢复。
  t = Clock::from_timespec(ts);
}

// 时间间隔用两个有符号字段表达，允许表示负的整秒和余数。
template<std::integral Rep, typename Period>
void encode(const std::chrono::duration<Rep, Period>& d,
	    ceph::bufferlist &bl) {
  using namespace std::chrono;
  // 向零截取整秒，纳秒取余保留不足一秒部分的符号。
  int32_t s = duration_cast<seconds>(d).count();
  int32_t ns = (duration_cast<nanoseconds>(d) % seconds(1)).count();
  encode(s, bl);
  encode(ns, bl);
}

// 先恢复有符号的秒和纳秒，再相加赋给目标时长。
template<std::integral Rep, typename Period>
void decode(std::chrono::duration<Rep, Period>& d,
	    bufferlist::const_iterator& p) {
  int32_t s;
  int32_t ns;
  decode(s, p);
  decode(ns, p);
  d = std::chrono::seconds(s) + std::chrono::nanoseconds(ns);
}

// Provide encodings for chrono::time_point and duration that use
// the underlying representation so are guaranteed to round-trip.

// 直接编码原始计数以保留精度，计数类型和每个刻度的周期由双方约定。
template <std::integral Rep, typename Period>
void round_trip_encode(const std::chrono::duration<Rep, Period>& d,
                       ceph::bufferlist &bl) {
  const Rep r = d.count();
  encode(r, bl);
}

// 按相同整数类型取回计数，再套用目标周期，无需拆分秒和纳秒。
template <std::integral Rep, typename Period>
void round_trip_decode(std::chrono::duration<Rep, Period>& d,
                       bufferlist::const_iterator& p) {
  Rep r;
  decode(r, p);
  d = std::chrono::duration<Rep, Period>(r);
}

// 时间点按距本时钟纪元的原始时长编码，省去旧格式的秒数截断。
template <typename Clock, typename Duration>
void round_trip_encode(const std::chrono::time_point<Clock, Duration>& t,
                       ceph::bufferlist &bl) {
  round_trip_encode(t.time_since_epoch(), bl);
}

// 读回约定周期的时长，以目标时钟的纪元为起点构造时间点。
template <typename Clock, typename Duration>
void round_trip_decode(std::chrono::time_point<Clock, Duration>& t,
                       bufferlist::const_iterator& p) {
  Duration dur;
  round_trip_decode(dur, p);
  t = std::chrono::time_point<Clock, Duration>(dur);
}

// STL container types and helper Concepts:
namespace encoding_detail {

// 只要任一成员缺少直接编码支持，就启用对应的传统容器重载。
template<typename... TraitsT>
concept needs_legacy_encoding = (not TraitsT::supported || ...);

// 同时验证键值能构成条目且容器接受移动插入，用于选择解码策略。
template<typename MapT>
concept map_emplaces_key_value =
  std::constructible_from<typename MapT::value_type,
                          typename MapT::key_type,
                          typename MapT::mapped_type> &&
  requires(MapT& m, typename MapT::key_type& k,
           typename MapT::mapped_type& v) {
    m.emplace(std::move(k), std::move(v));
  };

// 可选值固定先写存在标志，空值不带正文。
template<typename OptionalT>
void encode_optional(const OptionalT& p, bufferlist& bl);

// 特性只传给存在的值，标志格式不变。
template<typename OptionalT>
void encode_optional(const OptionalT& p, bufferlist& bl, uint64_t features);

// 先在临时对象里解码，成功后由调用方替换原可选值。
template<typename T>
std::optional<T> decode_optional(bufferlist::const_iterator& p);

// 按输入计数同步调用回调，每轮由回调推进同一个游标。
template<typename FnT>
void for_each_count(unsigned n, FnT&& fn);

// "nohead" as in just the elements, without the container length:
// (i.e.: [x][x][x] rather than [sz][x][x][x], like encode_range())
// 已知元素数时仅写迭代范围内的元素。
template<typename RangeT>
void encode_range_nohead(const RangeT& r, bufferlist& bl);

// 无头序列仍将协商结果传给各个成员。
template<typename RangeT>
void encode_range_nohead(const RangeT& r, bufferlist& bl, uint64_t features);

// 目标范围已有的槽位数决定读取次数。
template<typename RangeT, typename IteratorT>
void decode_range_nohead(RangeT& r, IteratorT& p);

// 可变序列先写元素个数，随后按迭代顺序编码。
template<typename RangeT>
void encode_range(const RangeT& r, bufferlist& bl);

// 带特性的序列仍使用相同的计数前缀。
template<typename RangeT>
void encode_range(const RangeT& r, bufferlist& bl, uint64_t features);

// 按外部元素数调整目标大小并就地填充。
template<typename ContainerT, typename IteratorT>
void decode_by_resize_nohead(unsigned len, ContainerT& c,
                             IteratorT& p);

// 从流中取得元素个数后再调整序列大小。
template<typename ContainerT>
void decode_by_resize(ContainerT& c, bufferlist::const_iterator& p);

// 按指定次数在尾部构造元素，适用于链表等顺序容器。
template<typename ContainerT, typename IteratorT>
void decode_by_emplace_back(unsigned len, ContainerT& c,
                            IteratorT& p);

// 带头形式先读计数，再按原顺序追加。
template<typename ContainerT>
void decode_by_emplace_back(ContainerT& c, bufferlist::const_iterator& p);

// 替换容器内容前清空旧值，支持预留空间时按输入项数准备容量。
template<typename ContainerT>
void clear_and_reserve(ContainerT& c, size_t n);

// 无头集合按指定项数读取，最终大小取决于容器是否允许重复。
template<typename ContainerT, typename IteratorT>
void decode_by_insert(unsigned len, ContainerT& c,
                      IteratorT& p);

// 有头集合从前缀取得插入尝试次数。
template<typename ContainerT>
void decode_by_insert(ContainerT& c, bufferlist::const_iterator& p);

// 指针序列传输所指对象的值，进程内指针地址不会写出。
template<typename RangeT>
void encode_shared_ptr_range(const RangeT& r, bufferlist& bl);

// 按同一特性集编码实际对象和空指针对应的默认对象。
template<typename RangeT>
void encode_shared_ptr_range(const RangeT& r, bufferlist& bl,
                             uint64_t features);

// 首次遇到空指针时缓存默认值的编码，供本次遍历重复使用。
template<typename ValueT, typename EncodeFnT>
void append_cached_default_encoding(std::optional<std::string>& bytes,
                                    bufferlist& bl,
                                    EncodeFnT&& encode_value);

// 用传入的编码函数统一写出指针序列中的各个位置。
template<typename RangeT, typename EncodeFnT>
void encode_shared_ptr_range_with(const RangeT& r, bufferlist& bl,
                                  EncodeFnT&& encode_value);

// 每个位置都重新分配对象，无法恢复原有的共享关系。
template<typename ContainerT>
void decode_shared_ptr_sequence(ContainerT& c,
                                bufferlist::const_iterator& p);

// 成员按先左后右的顺序占用同一输入流。
template<typename PairT>
void decode_pair_members(PairT& item, bufferlist::const_iterator& p);

// 映射省略计数时仍逐项交替写键和值。
template<typename MapT>
void encode_pair_range_nohead(const MapT& m, bufferlist& bl);

// 无头映射把特性同时传给键和值的编码器。
template<typename MapT>
void encode_pair_range_nohead(const MapT& m, bufferlist& bl,
                              uint64_t features);

// 映射头记录键值对数，每对只计一次。
template<typename MapT>
void encode_pair_range(const MapT& m, bufferlist& bl);

// 特性影响成员编码，键值对数仍由容器大小给出。
template<typename MapT>
void encode_pair_range(const MapT& m, bufferlist& bl, uint64_t features);

// 下标路径直接把值读到键对应的槽位，可改写已有值。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_subscript(unsigned n, MapT& m,
                                     IteratorT& p);

// 先读完整键值再插入，唯一键容器保留已存在的条目。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_emplace(unsigned n, MapT& m,
                                   IteratorT& p);

// 无法移动整个值时先试插键，重复键的正文仍须消费。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_try_emplace(unsigned n, MapT& m,
                                       IteratorT& p);

// 保留旧映射时优先使用整对插入。
template<typename MapT, typename IteratorT>
requires map_emplaces_key_value<MapT>
void decode_map_entries_no_clear(unsigned n, MapT& m, IteratorT& p);

// 不能整对插入时通过尝试加键区分新旧条目。
template<typename MapT, typename IteratorT>
requires (!map_emplaces_key_value<MapT> &&
          ceph::concepts::has_try_emplace_key<MapT>)
void decode_map_entries_no_clear(unsigned n, MapT& m, IteratorT& p);

// 常规解码在上层清空后优先移动插入键值对。
template<typename MapT, typename IteratorT>
requires map_emplaces_key_value<MapT>
void decode_map_entries(unsigned n, MapT& m, IteratorT& p);

// 缺少整对构造能力时允许通过下标就地解码。
template<typename MapT, typename IteratorT>
requires (!map_emplaces_key_value<MapT> &&
          ceph::concepts::has_subscript_operator<MapT>)
void decode_map_entries(unsigned n, MapT& m, IteratorT& p);

// 显式选择下标策略并按外部计数重建映射。
template<typename MapT>
void decode_map_by_subscript(unsigned n, MapT& m,
                             bufferlist::const_iterator& p);

// 从前缀获取条目数后走下标路径。
template<typename MapT>
void decode_map_by_subscript(MapT& m, bufferlist::const_iterator& p);

// 接受外部条目数，按映射支持的操作选择插入方式。
template<typename MapT>
void decode_map(unsigned n, MapT& m, bufferlist::const_iterator& p);

// 带头入口负责从游标取出键值对总数。
template<typename MapT>
void decode_map(MapT& m, bufferlist::const_iterator& p);

} // namespace encoding_detail

// boost optional
// Boost 可选值与标准库可选值共用存在标志和正文格式。
template<typename T>
inline void encode(const boost::optional<T> &p, bufferlist &bl)
{
  encoding_detail::encode_optional(p, bl);
}

// 需要特性协商的成员通过此重载取得掩码。
template<typename T>
inline void encode(const boost::optional<T> &p, bufferlist &bl,
                   uint64_t features)
{
  encoding_detail::encode_optional(p, bl, features);
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpragmas"
#pragma GCC diagnostic ignored "-Wuninitialized"
// 先解码到临时可选值，正文读取抛错时不会提前清掉原值。
template<typename T>
inline void decode(boost::optional<T> &p, bufferlist::const_iterator &bp)
{
  auto decoded = encoding_detail::decode_optional<T>(bp);
  // 有值时移动到 Boost 包装中并立即返回，避免落入清空分支。
  if (decoded) {
    p = std::move(*decoded);
    return;
  }

  // 缺失标志会清空可选值，例如管理器收到缺失的任务状态时会跳过更新，空映射则参与更新。
  p.reset();
}

// std optional
// 标准库包装只贡献一个标志字节，有值时紧跟实际成员。
template<typename T>
inline void encode(const std::optional<T> &p, bufferlist &bl)
{
  encoding_detail::encode_optional(p, bl);
}

// 保持存在标志不变，交由成员选择与特性匹配的布局。
template<typename T>
inline void encode(const std::optional<T> &p, bufferlist &bl,
                   uint64_t features)
{
  encoding_detail::encode_optional(p, bl, features);
}

// 将临时结果整体赋回，缺失标志也会覆盖原先存在的值。
template<typename T>
inline void decode(std::optional<T> &p, bufferlist::const_iterator &bp)
{
  p = encoding_detail::decode_optional<T>(bp);
}
#pragma GCC diagnostic pop

// std::tuple
// 元组按声明顺序逐字段写出，字段数由类型约定。
template<typename... Ts>
inline void encode(const std::tuple<Ts...> &t, bufferlist& bl)
{
  ceph::for_each(t, [&bl](const auto& e) {
    encode(e, bl);
  });
}
// 各字段共用游标，后续字段失败时先前字段已经更新。
template<typename... Ts>
inline void decode(std::tuple<Ts...> &t, bufferlist::const_iterator &bp)
{
  ceph::for_each(t, [&bp](auto& e) {
    decode(e, bp);
  });
}

// triple boost::tuple
// 三元组固定按下标零到二写出，无需元素个数。
template<class A, class B, class C>
inline void encode(const boost::tuple<A, B, C> &t, bufferlist& bl)
{
  encode(boost::get<0>(t), bl);
  encode(boost::get<1>(t), bl);
  encode(boost::get<2>(t), bl);
}
// 依次填入三个成员，各成员解码器决定消费的字节数。
template<class A, class B, class C>
inline void decode(boost::tuple<A, B, C> &t, bufferlist::const_iterator &bp)
{
  decode(boost::get<0>(t), bp);
  decode(boost::get<1>(t), bp);
  decode(boost::get<2>(t), bp);
}

// std::pair<A, B>
// 任一成员需要传统编码时，两个成员都收到同一特性掩码。
template<class A, class B,
	 typename a_traits = denc_traits<A>, typename b_traits = denc_traits<B>>
requires encoding_detail::needs_legacy_encoding<a_traits, b_traits>
inline void encode(const std::pair<A,B> &p, bufferlist &bl, uint64_t features)
{
  encode(p.first, bl, features);
  encode(p.second, bl, features);
}
// 无显式特性时先写第一项再写第二项，二者之间没有分隔符。
template<class A, class B,
	 typename a_traits = denc_traits<A>, typename b_traits = denc_traits<B>>
requires encoding_detail::needs_legacy_encoding<a_traits, b_traits>
inline void encode(const std::pair<A,B> &p, bufferlist &bl)
{
  encode(p.first, bl);
  encode(p.second, bl);
}
// 按成员顺序就地读取，第二项从第一项结束处开始。
template<class A, class B,
	 typename a_traits = denc_traits<A>, typename b_traits = denc_traits<B>>
requires encoding_detail::needs_legacy_encoding<a_traits, b_traits>
inline void decode(std::pair<A,B> &pa, bufferlist::const_iterator &p)
{
  encoding_detail::decode_pair_members(pa, p);
}

// std::list<T>
// 链表只记录节点数和按顺序排列的值，链接关系由接收端重建。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::list<T, Alloc>& ls, bufferlist& bl)
{
  encoding_detail::encode_range(ls, bl);
}
// 每个链表元素独立按传入的特性选择格式。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::list<T,Alloc>& ls, bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_range(ls, bl, features);
}

// 先读节点数，再从空表开始逐个尾插并填值。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(std::list<T,Alloc>& ls, bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_emplace_back(ls, p);
}

// std::list<std::shared_ptr<T>>
// 指针链表中的空位置以默认对象占位，保持元素数不变。
template<class T, class Alloc>
inline void encode(const std::list<std::shared_ptr<T>, Alloc>& ls,
                   bufferlist& bl)
{
  encoding_detail::encode_shared_ptr_range(ls, bl);
}
// 默认占位对象和实际对象都按协商特性写出。
template<class T, class Alloc>
inline void encode(const std::list<std::shared_ptr<T>, Alloc>& ls,
                   bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_shared_ptr_range(ls, bl, features);
}
// 每项解码为新的共享对象，原先的空指针也会得到实例。
template<class T, class Alloc>
inline void decode(std::list<std::shared_ptr<T>, Alloc>& ls,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_shared_ptr_sequence(ls, p);
}

// std::set<T>
// 按比较器确定的顺序写出集合大小和元素。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::set<T,Comp,Alloc>& s, bufferlist& bl)
{
  encoding_detail::encode_range(s, bl);
}
// 逐项读完再插入集合，重复值也会消耗输入。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(std::set<T,Comp,Alloc>& s, bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(s, p);
}

// 省掉集合大小时，外层须另行传递元素数。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode_nohead(const std::set<T,Comp,Alloc>& s, bufferlist& bl)
{
  encoding_detail::encode_range_nohead(s, bl);
}
// 按外部给定的次数读取，不能按去重后的集合大小判断结束。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode_nohead(unsigned len, std::set<T,Comp,Alloc>& s,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(len, s, p);
}

// boost::container::flat_set<T>
// 扁平集合沿用有序元素序列，内部容量不进入编码。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const boost::container::flat_set<T, Comp, Alloc>& s,
                   bufferlist& bl)
{
  encoding_detail::encode_range(s, bl);
}
// 根据计数预留容量，再逐个插入已读出的值。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(boost::container::flat_set<T, Comp, Alloc>& s,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(s, p);
}

// 外层已知项数时仅输出扁平集合的有序元素。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode_nohead(const boost::container::flat_set<T, Comp, Alloc>& s,
                          bufferlist& bl)
{
  encoding_detail::encode_range_nohead(s, bl);
}
// 传入的是待消费的元素个数，单个元素仍可占用可变字节数。
template<class T, class Comp, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode_nohead(unsigned len,
                          boost::container::flat_set<T, Comp, Alloc>& s,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(len, s, p);
}

// multiset
// 多重集合按实际出现次数写出相同的键。
template<class T, class Comp, class Alloc>
inline void encode(const std::multiset<T,Comp,Alloc>& s, bufferlist& bl)
{
  encoding_detail::encode_range(s, bl);
}
// 通过多重集合自身的插入规则保留重复成员。
template<class T, class Comp, class Alloc>
inline void decode(std::multiset<T,Comp,Alloc>& s, bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(s, p);
}

// 向量头记录元素数，每个成员按同一组特性编码。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::vector<T,Alloc>& v, bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_range(v, bl, features);
}
// 只写有效元素，预留容量和分配器状态均留在本地。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::vector<T,Alloc>& v, bufferlist& bl)
{
  encoding_detail::encode_range(v, bl);
}
// 先调整向量大小，再按下标顺序填充各位置。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(std::vector<T,Alloc>& v, bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_resize(v, p);
}

// 无头向量从首个元素开始写，不额外追加长度。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode_nohead(const std::vector<T,Alloc>& v, bufferlist& bl)
{
  encoding_detail::encode_range_nohead(v, bl);
}
// 用外层项数决定向量大小，零项会移除原有元素。
template<class T, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode_nohead(unsigned len, std::vector<T,Alloc>& v,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_resize_nohead(len, v, p);
}

// small vector
// 内联容量不参与协议，特性只影响所存的元素。
template<class T, std::size_t N, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const boost::container::small_vector<T,N,Alloc>& v,
                   bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_range(v, bl, features);
}
// 小向量与普通向量共用计数和按序排列的正文。
template<class T, std::size_t N, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const boost::container::small_vector<T,N,Alloc>& v,
                   bufferlist& bl)
{
  encoding_detail::encode_range(v, bl);
}
// 按实际项数调整大小，是否使用内联空间由容器决定。
template<class T, std::size_t N, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(boost::container::small_vector<T,N,Alloc>& v,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_resize(v, p);
}

// 省略项数时仍只编码实际存在的元素。
template<class T, std::size_t N, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode_nohead(const boost::container::small_vector<T,N,Alloc>& v,
                          bufferlist& bl)
{
  encoding_detail::encode_range_nohead(v, bl);
}
// 按外层项数创建槽位，内联容量不能用作读取次数。
template<class T, std::size_t N, class Alloc, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode_nohead(unsigned len,
                          boost::container::small_vector<T,N,Alloc>& v,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_resize_nohead(len, v, p);
}


// vector (shared_ptr)
// 指针向量按值编码，特性也用于首次生成空位置的默认字节。
template<class T, class Alloc>
inline void encode(const std::vector<std::shared_ptr<T>,Alloc>& v,
                   bufferlist& bl,
                   uint64_t features)
{
  encoding_detail::encode_shared_ptr_range(v, bl, features);
}
// 逐个保留向量位置，共享同一对象的多个位置分别写出。
template<class T, class Alloc>
inline void encode(const std::vector<std::shared_ptr<T>,Alloc>& v,
                   bufferlist& bl)
{
  encoding_detail::encode_shared_ptr_range(v, bl);
}
// 每项读取成功才把新指针移入向量。
template<class T, class Alloc>
inline void decode(std::vector<std::shared_ptr<T>,Alloc>& v,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_shared_ptr_sequence(v, p);
}

// map
// 按键的排序顺序编码条目数和每对键值。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode(const std::map<T,U,Comp,Alloc>& m, bufferlist& bl)
{
  encoding_detail::encode_pair_range(m, bl);
}
// 键和值都可能依赖协议版本，因此向两者转发特性。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode(const std::map<T,U,Comp,Alloc>& m, bufferlist& bl,
                   uint64_t features)
{
  encoding_detail::encode_pair_range(m, bl, features);
}
// 先清除旧映射，能整对插入时重复键保留首次插入的值。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void decode(std::map<T,U,Comp,Alloc>& m, bufferlist::const_iterator& p)
{
  encoding_detail::decode_map(m, p);
}

// Compatibility helper for callers that intentionally manage clearing:
// actual deprecation is a separate public-header compatibility decision.
// Duplicate decoded keys intentionally preserve the existing mapped value for
// std::map.
// 将输入并入已有映射，重复键仍读完整个值以对齐后续字段。
template<class T, class U, class Comp, class Alloc>
inline void decode_noclear(std::map<T,U,Comp,Alloc>& m,
                           bufferlist::const_iterator& p)
{
  encoding_detail::decode_map_entries_no_clear(
    encoding_detail::decode_count(p), m, p);
}
// 已知条目数时直接从首个键开始编码。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode_nohead(const std::map<T,U,Comp,Alloc>& m, bufferlist& bl)
{
  encoding_detail::encode_pair_range_nohead(m, bl);
}
// 省略映射计数不会取消键和值各自的特性协商。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode_nohead(const std::map<T,U,Comp,Alloc>& m,
                          bufferlist& bl,
                          uint64_t features)
{
  encoding_detail::encode_pair_range_nohead(m, bl, features);
}
// 按外部键值对数重建映射，仍会清空原内容。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void decode_nohead(unsigned n, std::map<T,U,Comp,Alloc>& m,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_map(n, m, p);
}

// boost::container::flat-map
// 扁平映射只传有序键值对，不传连续存储的容量。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode(const boost::container::flat_map<T,U,Comp,Alloc>& m,
                   bufferlist& bl)
{
  encoding_detail::encode_pair_range(m, bl);
}
// 协商结果作用于每对中的两个成员，条目数编码不变。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode(const boost::container::flat_map<T,U,Comp,Alloc>& m,
                   bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_pair_range(m, bl, features);
}
// 扁平映射固定走下标路径，重复键会再次解码到同一槽位。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void decode(boost::container::flat_map<T,U,Comp,Alloc>& m,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_map_by_subscript(m, p);
}

// Compatibility-only: no production callers were found in-tree. Do not add new
// callers unless preserving the destination's current entries is necessary.
// Actual deprecation is a separate public-header compatibility decision.
// Duplicate decoded keys intentionally replace the existing mapped value for
// boost::container::flat_map.
// 兼容入口保留未出现的旧键，已存在的键则接收新值。
template<class T, class U, class Comp, class Alloc>
[[maybe_unused]] inline void decode_noclear(
  boost::container::flat_map<T,U,Comp,Alloc>& m,
  bufferlist::const_iterator& p)
{
  const auto n = encoding_detail::decode_count(p);
  // 按所有输入键都可能是新键预留空间，避免逐项扩容。
  m.reserve(m.size() + n);
  encoding_detail::decode_map_entries_by_subscript(n, m, p);
}
// 不写计数时依旧保持键在前、值在后的交替顺序。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode_nohead(const boost::container::flat_map<T,U,Comp,Alloc>& m,
                          bufferlist& bl)
{
  encoding_detail::encode_pair_range_nohead(m, bl);
}
// 外层提供条目边界，成员自身仍按指定特性写出。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void encode_nohead(const boost::container::flat_map<T,U,Comp,Alloc>& m,
                          bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_pair_range_nohead(m, bl, features);
}
// 以外部给出的条目数清空并重建扁平映射。
template<class T, class U, class Comp, class Alloc,
	 typename t_traits = denc_traits<T>, typename u_traits = denc_traits<U>>
requires encoding_detail::needs_legacy_encoding<t_traits, u_traits>
inline void decode_nohead(unsigned n,
                          boost::container::flat_map<T,U,Comp,Alloc>& m,
                          bufferlist::const_iterator& p)
{
  encoding_detail::decode_map_by_subscript(n, m, p);
}

// multimap
// 多重映射的长度包括所有同键条目。
template<class T, class U, class Comp, class Alloc>
inline void encode(const std::multimap<T,U,Comp,Alloc>& m, bufferlist& bl)
{
  encoding_detail::encode_pair_range(m, bl);
}
// 逐条插入以保留同一键下的多个值。
template<class T, class U, class Comp, class Alloc>
inline void decode(std::multimap<T,U,Comp,Alloc>& m,
                   bufferlist::const_iterator& p)
{
  // 读计数之前已清空旧映射，连长度头都读不到时也不会恢复。
  m.clear();

  // 每轮先恢复键，再为这一条记录取得独立的值槽位。
  encoding_detail::for_each_count(encoding_detail::decode_count(p), [&m, &p] {
    auto tu = std::pair<T, U> {};
    decode(tu.first, p);
    // 插入后才就地读取值，异常时当前节点可能已经留在映射中。
    auto it = m.insert(std::move(tu));
    decode(it->second, p);
  });
}

// std::unordered_map
// 哈希映射按当前迭代顺序写出，特性不约束键的排列顺序。
template<class T, class U, class Hash, class Pred, class Alloc>
inline void encode(const std::unordered_map<T,U,Hash,Pred,Alloc>& m,
                   bufferlist& bl,
                   uint64_t features)
{
  encoding_detail::encode_pair_range(m, bl, features);
}
// 只记录条目数和键值对，接收方自行组织哈希桶。
template<class T, class U, class Hash, class Pred, class Alloc>
inline void encode(const std::unordered_map<T,U,Hash,Pred,Alloc>& m,
                   bufferlist& bl)
{
  encoding_detail::encode_pair_range(m, bl);
}
// 按条目数预留容量并重建哈希映射，唯一键插入会忽略重复项。
template<class T, class U, class Hash, class Pred, class Alloc>
inline void decode(std::unordered_map<T,U,Hash,Pred,Alloc>& m,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_map(m, p);
}

// std::unordered_set
// 哈希集合的迭代顺序可能变化，相同成员未必生成相同字节序列。
template<class T, class Hash, class Pred, class Alloc>
inline void encode(const std::unordered_set<T,Hash,Pred,Alloc>& m,
                   bufferlist& bl)
{
  encoding_detail::encode_range(m, bl);
}
// 读完每个值后再按目标哈希和判等规则插入。
template<class T, class Hash, class Pred, class Alloc>
inline void decode(std::unordered_set<T,Hash,Pred,Alloc>& m,
                   bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_insert(m, p);
}

// deque
// 双端队列从队首到队尾逐项传递特性。
template<class T, class Alloc>
inline void encode(const std::deque<T,Alloc>& ls, bufferlist& bl,
                   uint64_t features)
{
  encoding_detail::encode_range(ls, bl, features);
}
// 队列分块方式不影响编码，只保留项数与顺序。
template<class T, class Alloc>
inline void encode(const std::deque<T,Alloc>& ls, bufferlist& bl)
{
  encoding_detail::encode_range(ls, bl);
}
// 从空队列开始依次在尾部构造并解码元素，恢复发送时的先后顺序。
template<class T, class Alloc>
inline void decode(std::deque<T,Alloc>& ls, bufferlist::const_iterator& p)
{
  encoding_detail::decode_by_emplace_back(ls, p);
}

// std::array<T, N>
// 数组的长度由类型固定，只需把特性传给各元素。
template<class T, size_t N, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::array<T, N>& v, bufferlist& bl, uint64_t features)
{
  encoding_detail::encode_range_nohead(v, bl, features);
}
// 固定数组直接写出全部槽位，省略动态容器的计数。
template<class T, size_t N, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void encode(const std::array<T, N>& v, bufferlist& bl)
{
  encoding_detail::encode_range_nohead(v, bl);
}
// 读取次数完全取决于目标数组长度，收发双方必须约定相同的元素数。
template<class T, size_t N, typename traits = denc_traits<T>>
requires encoding_detail::needs_legacy_encoding<traits>
inline void decode(std::array<T, N>& v, bufferlist::const_iterator& p)
{
  encoding_detail::decode_range_nohead(v, p);
}

namespace encoding_detail {

// 对两种可选值统一写入单字节存在标志。
template<typename OptionalT>
void encode_optional(const OptionalT& p, bufferlist& bl)
{
  __u8 present = static_cast<bool>(p);
  encode(present, bl);
  // 缺失时字段到此结束，紧随其后的是下一个字段。
  if (!p) {
    return;
  }

  // 存在时直接追加成员自身的编码，不再包一层长度。
  encode(*p, bl);
}

// 带特性的可选值仍先写固定格式的存在标志。
template<typename OptionalT>
void encode_optional(const OptionalT& p, bufferlist& bl, uint64_t features)
{
  __u8 present = static_cast<bool>(p);
  encode(present, bl);
  // 没有成员时无需调用可能依赖特性位的编码器。
  if (!p) {
    return;
  }

  // 将外层协商结果传给实际值，保留其版本选择。
  encode(*p, bl, features);
}

// 从标志区分没有值和有一个默认值这两种状态。
template<typename T>
std::optional<T> decode_optional(bufferlist::const_iterator& p)
{
  __u8 present;
  decode(present, p);
  // 只有零表示缺失，其他字节均会触发正文读取。
  if (!present) {
    return std::nullopt;
  }

  // 先填充临时值，成员读取异常会向外传播且游标不回退。
  T value{};
  decode(value, p);
  return value;
}

// 以输入声明的次数驱动读取，零次时不调用回调。
template<typename FnT>
void for_each_count(unsigned n, FnT&& fn)
{
  // 回调同步执行，抛出异常会中止剩余各轮。
  for (auto i = 0u; i < n; ++i) {
    fn();
  }
}

// 每轮只追加一个元素，顺序由源范围决定。
template<typename RangeT>
void encode_range_nohead(const RangeT& r, bufferlist& bl)
{
  for (const auto& item : r) {
    encode(item, bl);
  }
}

// 遍历整个范围时向各层编码器传递同一掩码。
template<typename RangeT>
void encode_range_nohead(const RangeT& r, bufferlist& bl, uint64_t features)
{
  for (const auto& item : r) {
    encode(item, bl, features);
  }
}

// 按已有槽位逐一覆盖，读取失败时前面已写入的元素不会回滚。
template<typename RangeT, typename IteratorT>
void decode_range_nohead(RangeT& r, IteratorT& p)
{
  for (auto& item : r) {
    decode(item, p);
  }
}

// 将元素个数与元素正文分开写入，空范围也有计数头。
template<typename RangeT>
void encode_range(const RangeT& r, bufferlist& bl)
{
  encode_count(r.size(), bl);
  encode_range_nohead(r, bl);
}

// 写完固定宽度计数，再选择带特性的逐项编码。
template<typename RangeT>
void encode_range(const RangeT& r, bufferlist& bl, uint64_t features)
{
  encode_count(r.size(), bl);
  encode_range_nohead(r, bl, features);
}

// 兼容既能预留空间又只能逐节点分配的容器。
template<typename ContainerT>
void reserve_if_possible(ContainerT& c, size_t n)
{
  // 在编译期检查容量接口，预留本身不会构造元素。
  if constexpr (requires { c.reserve(n); }) {
    c.reserve(n);
  }
}

// 替换内容时先销毁旧元素，再为新条目准备空间。
template<typename ContainerT>
void clear_and_reserve(ContainerT& c, size_t n)
{
  c.clear();
  reserve_if_possible(c, n);
}

// 传入的长度以元素计，调整大小后已有槽位可能被复用。
template<typename ContainerT, typename IteratorT>
void decode_by_resize_nohead(unsigned len, ContainerT& c,
                             IteratorT& p)
{
  c.resize(len);
  // 按调整后的范围直接读入，出错时容器已经具有目标大小。
  decode_range_nohead(c, p);
}

// 先消费长度前缀，成功后才改变目标大小。
template<typename ContainerT>
void decode_by_resize(ContainerT& c, bufferlist::const_iterator& p)
{
  decode_by_resize_nohead(decode_count(p), c, p);
}

// 顺序容器先清空再追加，避免把新记录接到旧内容后。
template<typename ContainerT, typename IteratorT>
void decode_by_emplace_back(unsigned len, ContainerT& c,
                            IteratorT& p)
{
  clear_and_reserve(c, len);

  // 每轮先构造尾元素再填充，失败时未读完的尾元素仍在容器中。
  for_each_count(len, [&c, &p] {
    c.emplace_back();
    decode(c.back(), p);
  });
}

// 从长度头决定需要追加多少个节点。
template<typename ContainerT>
void decode_by_emplace_back(ContainerT& c, bufferlist::const_iterator& p)
{
  decode_by_emplace_back(decode_count(p), c, p);
}

// 集合必须先得到完整元素才能按键排序或散列。
template<typename ContainerT, typename IteratorT>
void decode_by_insert(unsigned len, ContainerT& c,
                      IteratorT& p)
{
  clear_and_reserve(c, len);

  // 每个输入值都要读取，即使容器随后拒绝重复键。
  for_each_count(len, [&c, &p] {
    typename ContainerT::value_type v;
    decode(v, p);
    // 值已完整解码，此时才交给容器决定插入位置。
    c.insert(std::move(v));
  });
}

// 以输入项数驱动集合重建，避免因去重而读取过多元素。
template<typename ContainerT>
void decode_by_insert(ContainerT& c, bufferlist::const_iterator& p)
{
  decode_by_insert(decode_count(p), c, p);
}

// 把无特性编码封装为回调，供真实对象和默认对象共用。
template<typename RangeT>
void encode_shared_ptr_range(const RangeT& r, bufferlist& bl)
{
  encode_shared_ptr_range_with(r, bl, [](const auto& value, auto& out) {
    encode(value, out);
  });
}

// 按值捕获特性掩码，本次遍历中所有占位对象使用相同布局。
template<typename RangeT>
void encode_shared_ptr_range(const RangeT& r, bufferlist& bl,
                             uint64_t features)
{
  encode_shared_ptr_range_with(r, bl, [features](const auto& value, auto& out) {
    encode(value, out, features);
  });
}

// 惰性生成默认对象的字节，避免为每个空位置重新编码。
template<typename ValueT, typename EncodeFnT>
void append_cached_default_encoding(std::optional<std::string>& bytes,
                                    bufferlist& bl,
                                    EncodeFnT&& encode_value)
{
  // 以可选值的存在性区分未生成和已生成的零字节编码。
  if (!bytes) {
    auto tmp = bufferlist {};
    // 在临时链中完整写出默认值，再保存连续字节供后续复用。
    encode_value(ValueT {}, tmp);
    bytes = tmp.to_str();
  }

  // 缓存中已是最终表示，直接追加以免再写字符串长度。
  bl.append(std::string_view { *bytes });
}

// 每个指针位置都贡献一个对象编码，不记录独立的空指针标志。
template<typename RangeT, typename EncodeFnT>
void encode_shared_ptr_range_with(const RangeT& r, bufferlist& bl,
                                  EncodeFnT&& encode_value)
{
  using value_type = typename RangeT::value_type::element_type;

  // 总数包含空位置，接收端将按这个数目分配对象。
  encode_count(r.size(), bl);

  // 缓存仅属于本次调用，不与另一组特性或另一次编码共享。
  auto null_bytes = std::optional<std::string> {};

  // 逐位置选择实际对象或默认值，两条路径恰好写一项。
  for (const auto& ref : r) {
    // 非空时直接解引用编码，随后跳过默认值路径。
    if (ref) {
      encode_value(*ref, bl);
      continue;
    }

    // 空指针复用默认对象字节，接收方无法区分二者。
    append_cached_default_encoding<value_type>(null_bytes, bl, encode_value);
  }
}

// 按值重建指针序列，原对象身份和引用计数不随协议传输。
template<typename ContainerT>
void decode_shared_ptr_sequence(ContainerT& c,
                                bufferlist::const_iterator& p)
{
  const auto n = decode_count(p);
  // 计数读取成功后释放旧序列持有的引用，并按需预留容量。
  clear_and_reserve(c, n);

  // 每轮局部指针独立持有新对象，解码失败时自动释放本轮引用。
  for_each_count(n, [&c, &p] {
    auto ref = std::make_shared<typename ContainerT::value_type::element_type>();
    decode(*ref, p);
    // 读取成功才移交给容器，之前完成的元素在后续失败时仍保留。
    c.emplace_back(std::move(ref));
  });
}

// 复用同一游标连续读两项，第二项失败不会撤销第一项。
template<typename PairT>
void decode_pair_members(PairT& item, bufferlist::const_iterator& p)
{
  decode(item.first, p);
  decode(item.second, p);
}

// 无头映射每轮写一个键及其紧随的值。
template<typename MapT>
void encode_pair_range_nohead(const MapT& m, bufferlist& bl)
{
  for (const auto& item : m) {
    encode(item.first, bl);
    encode(item.second, bl);
  }
}

// 按同一特性集编码键和值，遍历顺序仍由映射决定。
template<typename MapT>
void encode_pair_range_nohead(const MapT& m, bufferlist& bl,
                              uint64_t features)
{
  for (const auto& item : m) {
    encode(item.first, bl, features);
    encode(item.second, bl, features);
  }
}

// 先写键值对总数，再复用无头写法。
template<typename MapT>
void encode_pair_range(const MapT& m, bufferlist& bl)
{
  encode_count(m.size(), bl);
  encode_pair_range_nohead(m, bl);
}

// 计数始终独立于特性，后续各对按协商格式编码。
template<typename MapT>
void encode_pair_range(const MapT& m, bufferlist& bl, uint64_t features)
{
  encode_count(m.size(), bl);
  encode_pair_range_nohead(m, bl, features);
}

// Decodes n kv entries into containers that support operator[]:
// 下标访问为新键创建默认值，已有键则复用原有对象。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_subscript(unsigned n, MapT& m,
                                     IteratorT& p)
{
  // 每轮先取键决定目标位置，再读值覆盖该位置。
  for_each_count(n, [&m, &p] {
    typename MapT::key_type k;
    decode(k, p);
    // 如果值的读取失败，新增的键可能已经可见。
    decode(m[std::move(k)], p);
  });
}

// 整对插入让本轮的键和值都读完后才修改映射。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_emplace(unsigned n, MapT& m,
                                   IteratorT& p)
{
  // 每轮都消费完整的键值对，重复键也不能略过值的读取。
  for_each_count(n, [&m, &p] {
    typename MapT::key_type k;
    typename MapT::mapped_type v;
    decode(k, p);
    decode(v, p);
    // 唯一键容器拒绝重复插入时旧值保持不变。
    m.emplace(std::move(k), std::move(v));
  });
}

// Decide between encoding associative containers by operator[] or by
// emplace():
// 值不能整对移动插入时先用键取得槽位，保持已有条目。
template<typename MapT, typename IteratorT>
void decode_map_entries_by_try_emplace(unsigned n, MapT& m,
                                       IteratorT& p)
{
  // 逐键判断本轮的值应写入容器还是读入临时对象。
  for_each_count(n, [&m, &p] {
    typename MapT::key_type k;
    decode(k, p);
    // Preserve an existing mapped value, but still consume the encoded value.
    auto [it, inserted] = m.try_emplace(std::move(k));
    // 只有新键才在槽位中解码，返回只结束当前回调。
    if (inserted) {
      decode(it->second, p);
      return;
    }

    // 重复键也要把值读完丢弃，否则下一轮会把该值误作键。
    typename MapT::mapped_type discarded;
    decode(discarded, p);
  });
}

// 保留旧条目时，支持整对构造的映射直接尝试插入。
template<typename MapT, typename IteratorT>
requires map_emplaces_key_value<MapT>
void decode_map_entries_no_clear(unsigned n, MapT& m, IteratorT& p)
{
  decode_map_entries_by_emplace(n, m, p);
}

// 无法整对插入时改用按键试插，避免下标覆盖旧值。
template<typename MapT, typename IteratorT>
requires (!map_emplaces_key_value<MapT> &&
          ceph::concepts::has_try_emplace_key<MapT>)
void decode_map_entries_no_clear(unsigned n, MapT& m, IteratorT& p)
{
  decode_map_entries_by_try_emplace(n, m, p);
}

// 常规路径在外层清空后优先选择整对插入。
template<typename MapT, typename IteratorT>
requires map_emplaces_key_value<MapT>
void decode_map_entries(unsigned n, MapT& m, IteratorT& p)
{
  decode_map_entries_by_emplace(n, m, p);
}

// 不能整对构造但提供下标时，允许在目标槽位直接填值。
template<typename MapT, typename IteratorT>
requires (!map_emplaces_key_value<MapT> &&
          ceph::concepts::has_subscript_operator<MapT>)
void decode_map_entries(unsigned n, MapT& m, IteratorT& p)
{
  decode_map_entries_by_subscript(n, m, p);
}

// 指定条目数的下标路径先清空映射，再按键定位每个值。
template<typename MapT>
void decode_map_by_subscript(unsigned n, MapT& m,
                             bufferlist::const_iterator& p)
{
  clear_and_reserve(m, n);
  decode_map_entries_by_subscript(n, m, p);
}

// 先解出条目数，随后复用按下标重建的实现。
template<typename MapT>
void decode_map_by_subscript(MapT& m, bufferlist::const_iterator& p)
{
  decode_map_by_subscript(decode_count(p), m, p);
}

// 清空和准备容量只执行一次，具体插入策略按类型分派。
template<typename MapT>
void decode_map(unsigned n, MapT& m, bufferlist::const_iterator& p)
{
  clear_and_reserve(m, n);
  decode_map_entries(n, m, p);
}

// 带头入口先读键值对数，读取失败时尚未清空旧映射。
template<typename MapT>
void decode_map(MapT& m, bufferlist::const_iterator& p)
{
  decode_map(decode_count(p), m, p);
}

} // namespace encoding_detail

// full bl decoder
// 整链入口只适用于恰好装有一个对象的输入。
template<class T>
inline void decode(T &o, const bufferlist& bl)
{
  auto p = bl.begin();
  decode(o, p);
  // 多余字节触发断言，连续读取多个字段应由调用方维护迭代器。
  ceph_assert(p.end());
}
}

/*
 * guards
 */

// 预留六字节结构头后才记录起始长度，使后续长度只覆盖正文。
/**
 * start encoding block
 *
 * @param v current (code) version of the encoding
 * @param compat oldest code version that can decode it
 * @param bl bufferlist to encode to
 *
 */
#define ENCODE_START(v, compat, bl)			     \
  __u8 struct_v = v;                                         \
  __u8 struct_compat = compat;		                     \
  ceph_le32 struct_len;				             \
  auto filler = (bl).append_hole(			     \
    ::ceph::encoding_detail::struct_header_len());	     \
  const auto starting_bl_len = (bl).length();		     \
  using ::ceph::encode;					     \
  do {

// 正文完成后回填预留区域，允许根据实际写出的字段调整最低兼容版本。
/**
 * finish encoding block
 *
 * @param bl bufferlist we were encoding to
 * @param new_struct_compat struct-compat value to use
 */
#define ENCODE_FINISH_NEW_COMPAT(bl, new_struct_compat)      \
  } while (false);                                           \
  ::ceph::encoding_detail::finish_encode_struct(              \
    filler, struct_v, struct_compat, struct_len,              \
    new_struct_compat, (bl), starting_bl_len);

// 传零保留开始时声明的最低兼容版本。
#define ENCODE_FINISH(bl) ENCODE_FINISH_NEW_COMPAT(bl, 0)

// 读端已不支持过旧格式时报告最低可读版本。
#define DECODE_ERR_OLDVERSION(func, v, compatv)				\
  (std::string(func) + " no longer understands old encoding version " #v \
   " < " + std::to_string(compatv))

// 区分写端的结构版本和它要求的最低解码版本，便于判断能否兼容。
#define DECODE_ERR_NO_COMPAT(func, code_v, v, compatv)					\
  ("Decoder at '" + std::string(func) + "' v=" + std::to_string(code_v) +		\
  " cannot decode v=" + std::to_string(v) + " minimal_decoder=" + std::to_string(compatv))

// 声明长度超出输入和字段越过结构末尾都属于边界错误。
#define DECODE_ERR_PAST(func) \
  (std::string(func) + " decode past end of struct encoding")

namespace ceph::encoding_detail {

// Fixed size of the versioned encode/decode wrapper header.
// 两个单字节版本号加四字节小端长度，预留时不计本机结构填充。
inline constexpr auto struct_header_len() noexcept
{
  return sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32);
}

// 解码后的头部按主机整数保存，各字段分别从流中读取。
struct struct_header final {
  // 写端使用的结构版本决定后续哪些字段存在。
  __u8 v = 0;
  // 最低可读版本用于拒绝无法解释正文的旧读端。
  __u8 compat = 0;
  // 正文字节数从头部之后开始计算。
  __u32 len = 0;
};

// Read the encoded version, compatibility version, and payload length.
// 顺序读取三个字段，返回时游标已在正文开头。
template<typename IteratorT>
struct_header read_struct_header(IteratorT& bl)
{
  using ::ceph::decode;

  struct_header header;
  decode(header.v, bl);
  decode(header.compat, bl);
  decode(header.len, bl);

  return header;
}

// Reject payloads that require a newer decoder than this code provides.
// 是否能读由最低兼容版本决定，写端版本更高仍可能兼容。
inline void check_decode_compat(__u8 code_v, __u8 struct_v,
                                __u8 struct_compat,
                                const char *func)
{
  // 本地版本低于写端要求时立即抛错，不再按旧布局解释正文。
  if (struct_compat > code_v) {
    throw ::ceph::buffer::malformed_input(
      DECODE_ERR_NO_COMPAT(func, code_v, struct_v, struct_compat));
  }
}

// Compute the payload end offset after checking that the body is present.
// 先与剩余字节数比较，再把相对长度换成绝对结束位置。
template<typename IteratorT>
unsigned checked_struct_end(IteratorT& bl, __u32 struct_len,
                            const char *func)
{
  // 正文不完整时在读取成员前拒绝该结构。
  if (struct_len > bl.get_remaining()) {
    throw ::ceph::buffer::malformed_input(DECODE_ERR_PAST(func));
  }

  // 终点指向正文之后的首字节，供收尾时校验和跳过扩展字段。
  return bl.get_off() + struct_len;
}

// DECODE_START path: read and validate the standard wrapper header.
// 读取标准头并把版本信息留给调用处的字段分支。
template<typename VersionT, typename IteratorT>
unsigned decode_struct_start(__u8 code_v, VersionT& struct_v,
                             __u8& struct_compat, __u32& struct_len,
                             IteratorT& bl, const char *func)
{
  // 先消费整个头部，后续兼容性检查失败也不会倒退游标。
  const auto header = read_struct_header(bl);
  struct_v = header.v;
  struct_compat = header.compat;
  struct_len = header.len;

  // 版本允许读取后再验证正文字节是否齐全。
  check_decode_compat(code_v, struct_v, struct_compat, func);
  return checked_struct_end(bl, struct_len, func);
}

// Legacy decode path: read only the wrapper fields present in this version.
// 旧格式按各字段首次出现的版本决定需要读取的头部长度。
template<typename VersionT, typename IteratorT>
unsigned decode_legacy_struct_start(__u8 code_v, VersionT& struct_v,
                                    __u8 compat_v, __u8 len_v,
                                    unsigned skip_v, IteratorT& bl,
                                    const char *func)
{
  using ::ceph::decode;

  // 首字节提供版本号，后续头字段可能根本不存在。
  decode(struct_v, bl);

  // 达到兼容字段引入版本才读最低版本，以免误消费正文。
  if (compat_v <= struct_v) {
    __u8 struct_compat;
    decode(struct_compat, bl);
    check_decode_compat(code_v, struct_v, struct_compat, func);
  }

  // 旧版使用宽版本号且尚无兼容字段时，跳过版本号剩余的高位字节。
  if (skip_v && compat_v > struct_v) {
    // 跳过前检查输入是否完整，连旧版本号都不全时直接报错。
    if (skip_v > bl.get_remaining()) {
      throw ::ceph::buffer::malformed_input(DECODE_ERR_PAST(func));
    }

    bl += skip_v;
  }

  // 更早的格式没有长度，返回零让收尾逻辑放弃自动定位。
  if (len_v > struct_v) {
    return 0;
  }

  __u32 struct_len;
  // 长度字段存在时沿用标准边界检查，防止把缺失正文当作未知尾部。
  decode(struct_len, bl);
  return checked_struct_end(bl, struct_len, func);
}

// ENCODE_FINISH path: patch version, compatibility, and payload length.
// 通过预留位置依次回填两个版本号和实际正文长度。
template<typename FillerT>
void finish_encode_struct(FillerT& filler, __u8 struct_v,
                          __u8& struct_compat, ceph_le32& struct_len,
                          __u8 new_struct_compat, const bufferlist& bl,
                          size_t starting_bl_len)
{
  // 非零覆盖值才会替换初始兼容版本，传零无法将已有版本降为零。
  if (new_struct_compat) {
    struct_compat = new_struct_compat;
  }

  // 扣除写正文前的总长度，差值须能装入四字节小端字段。
  struct_len = static_cast<__u32>(bl.length() - starting_bl_len);
  // 按读端取头的顺序连续填充，正文无需搬移。
  filler.copy_in(sizeof(struct_v),
                 reinterpret_cast<const char *>(&struct_v));
  filler.copy_in(sizeof(struct_compat),
                 reinterpret_cast<const char *>(&struct_compat));
  filler.copy_in(sizeof(struct_len),
                 reinterpret_cast<const char *>(&struct_len));
}

// DECODE_FINISH path: reject overread and skip unread trailing fields.
// 收尾以绝对终点核对字段读取量，允许追加向后兼容的字段。
template<typename IteratorT>
void finish_decode_struct(IteratorT& bl, unsigned struct_end,
                          const char *func)
{
  // 零表示旧格式没有可用边界，不能推算要跳过多少字节。
  if (!struct_end) {
    return;
  }

  // 即使底层链还有数据，跨过当前结构的终点也属于格式错误。
  if (struct_end < bl.get_off()) {
    throw ::ceph::buffer::malformed_input(DECODE_ERR_PAST(func));
  }

  // 有未识别的尾部时只跳到当前结构末尾，让外层继续读取。
  if (struct_end > bl.get_off()) {
    bl += struct_end - bl.get_off();
  }
}

// Preserve an unknown encoded payload, including its wrapper header.
// 对未知结构仅验证长度并保留完整封装，无需理解成员版本。
template<typename PayloadT, typename IteratorT>
void decode_unknown(PayloadT& payload, IteratorT& bl, const char *func)
{
  const auto header = read_struct_header(bl);
  // 在丢弃旧内容前先确认输入足够容纳整个未知正文。
  checked_struct_end(bl, header.len, func);

  payload.clear();

  using ::ceph::encode;

  // 头部已从输入中消费，先按原顺序重新写入目标。
  encode(header.v, payload);
  encode(header.compat, payload);
  encode(header.len, payload);
  // 追加原正文并推进输入，避免再套一层缓冲长度。
  bl.copy(header.len, payload);
}

} // namespace ceph::encoding_detail

// 额外限制允许读取的最旧结构版本，防止进入已经删除的兼容路径。
/**
 * check for very old encoding
 *
 * If the encoded data is older than oldestv, raise an exception.
 *
 * @param oldestv oldest version of the code we can successfully decode.
 */
#define DECODE_OLDEST(oldestv)						\
  if (oldestv > struct_v)						\
    throw ::ceph::buffer::malformed_input(DECODE_ERR_OLDVERSION(__PRETTY_FUNCTION__, v, oldestv));

// 保留结构版本供成员判断，并记住终点交给配对的结束宏。
/**
 * start a decoding block
 *
 * @param v current version of the encoding that the code supports/encodes
 * @param bl bufferlist::iterator for the encoded data
 */
#define DECODE_START(_v, bl)						\
  StructVChecker<_v> struct_v;						\
  __u8 struct_compat;							\
  __u32 struct_len;							\
  using ::ceph::decode;							\
  unsigned struct_end = ::ceph::encoding_detail::decode_struct_start( \
    _v, struct_v.v, struct_compat, struct_len, bl, __PRETTY_FUNCTION__); \
  do {

// 此入口只改用普通版本字节，运行时仍校验最低版本和正文边界。
#define DECODE_START_UNCHECKED(v, bl)					\
  __u8 struct_v, struct_compat;						\
  __u32 struct_len;							\
  using ::ceph::decode;							\
  unsigned struct_end = ::ceph::encoding_detail::decode_struct_start( \
    v, struct_v, struct_compat, struct_len, bl, __PRETTY_FUNCTION__); \
  do {

// 为无法解释的结构保存头和正文，调用方可继续读取后续结构。
#define DECODE_UNKNOWN(payload, bl)					\
  do {                                                                  \
    ::ceph::encoding_detail::decode_unknown(                           \
      payload, bl, __PRETTY_FUNCTION__);                               \
  } while (0)

/* The checked and unchecked legacy wrappers intentionally differ only in the
 * local struct_v type. Keep shared behavior in decode_legacy_struct_start(). */
// 旧版宽版本号路径把多出的字节数交给公共头部读取函数。
#define __DECODE_START_LEGACY_COMPAT_LEN(_v, compatv, lenv, skip_v, bl)	\
  using ::ceph::decode;							\
  StructVChecker<_v> struct_v;						\
  unsigned struct_end = ::ceph::encoding_detail::decode_legacy_struct_start( \
    _v, struct_v.v, compatv, lenv, skip_v, bl, __PRETTY_FUNCTION__);	\
  do {

/**
 * start a decoding block with legacy support for older encoding schemes
 *
 * The old encoding schemes has a __u8 struct_v only, or lacked either
 * the compat version or length.  Skip those fields conditionally.
 *
 * Most of the time, v, compatv, and lenv will all match the version
 * where the structure was switched over to the new macros.
 *
 * @param v current version of the encoding that the code supports/encodes
 * @param compatv oldest version that includes a __u8 compat version field
 * @param lenv oldest version that includes a __u32 length wrapper
 * @param bl bufferlist::iterator containing the encoded data
 */

// 单字节旧版本号无需跳过高位，兼容字段和长度字段分别按版本判断。
#define DECODE_START_LEGACY_COMPAT_LEN(v, compatv, lenv, bl)		\
  using ::ceph::decode;							\
  __u8 struct_v;							\
  unsigned struct_end = ::ceph::encoding_detail::decode_legacy_struct_start( \
    v, struct_v, compatv, lenv, 0, bl, __PRETTY_FUNCTION__);		\
  do {

// 旧版四字节版本号已读低字节，缺少兼容字段时另跳过三字节。
/**
 * start a decoding block with legacy support for older encoding schemes
 *
 * This version of the macro assumes the legacy encoding had a 32 bit
 * version
 *
 * The old encoding schemes has a __u8 struct_v only, or lacked either
 * the compat version or length.  Skip those fields conditionally.
 *
 * Most of the time, v, compatv, and lenv will all match the version
 * where the structure was switched over to the new macros.
 *
 * @param v current version of the encoding that the code supports/encodes
 * @param compatv oldest version that includes a __u8 compat version field
 * @param lenv oldest version that includes a __u32 length wrapper
 * @param bl bufferlist::iterator containing the encoded data
 */
#define DECODE_START_LEGACY_COMPAT_LEN_32(v, compatv, lenv, bl)		\
  __DECODE_START_LEGACY_COMPAT_LEN(v, compatv, lenv, 3u, bl)

// 旧版两字节版本号只剩一个高字节需要跳过。
#define DECODE_START_LEGACY_COMPAT_LEN_16(v, compatv, lenv, bl)		\
  __DECODE_START_LEGACY_COMPAT_LEN(v, compatv, lenv, 1u, bl)

// 正常离开字段读取块后检查终点，越界抛错，未读完则跨过余下字段。
/**
 * finish decode block
 *
 * @param bl bufferlist::iterator we were decoding from
 */
#define DECODE_FINISH(bl)						\
  } while (false);							\
  ::ceph::encoding_detail::finish_decode_struct(		\
    bl, struct_end, __PRETTY_FUNCTION__);

namespace ceph {

/*
 * Encoders/decoders to read from current offset in a file handle and
 * encode/decode the data according to argument types.
 */
// 从描述符当前位置读取带长度的字符串，调用方仍负责关闭描述符。
inline ssize_t decode_file(int fd, std::string &str)
{
  bufferlist bl;
  __u32 len = 0;
  // 先只读四字节前缀，短读或读取错误未在此处直接转换成返回码。
  bl.read_fd(fd, sizeof(len));
  // 使用独立游标取长度，原前缀仍保留在链首。
  decode(len, bl);
  // 正文追加到前缀后，再从链首按完整字符串格式解码。
  bl.read_fd(fd, len);
  decode(str, bl);
  // 成功返回包含长度头的总字节数，解码异常不会恢复文件偏移。
  return bl.length();
}

// 从文件恢复连续缓冲，沿用单段复用和空长度不赋值的约定。
inline ssize_t decode_file(int fd, bufferptr &bp)
{
  bufferlist bl;
  __u32 len = 0;
  // 先读出正文长度以确定第二次读取的字节数。
  bl.read_fd(fd, sizeof(len));
  decode(len, bl);
  // 读取结果追加在原头部之后，缺少的字节由随后的解码发现。
  bl.read_fd(fd, len);
  // 游标重新指向长度头，让通用指针解码器消费整个字段。
  auto bli = std::cbegin(bl);

  decode(bp, bli);
  // 返回已收集的总字节数，描述符保持打开。
  return bl.length();
}
}

#endif
