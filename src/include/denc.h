// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Allen Samuels <allen.samuels@sandisk.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// If you #include "include/encoding.h" you get the old-style *and*
// the new-style definitions.  (The old-style needs denc_traits<> in
// order to disable the container helpers when new-style traits are
// present.)

// You can also just #include "include/denc.h" and get only the
// new-style helpers.  The eventual goal is to drop the legacy
// definitions.

#ifndef _ENC_DEC_H
#define _ENC_DEC_H

#include <array>
#include <bit>
#include <cstring>
#include <concepts>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <vector>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>
#include <boost/container/small_vector.hpp>
#include <boost/optional.hpp>

#include "include/cpp_lib_backport.h"
#include "include/compat.h"
#include "include/int_types.h"
#include "include/scope_guard.h"

#include "buffer.h"
#include "byteorder.h"

#include "common/container_concepts.h"
#include "common/convenience.h"
#include "common/error_code.h"
#include "common/likely.h"
#include "ceph_release.h"
#include "include/rados.h"

// 每种类型通过特化声明能否参与估长、写入和读取。
template<typename T, typename=void>
struct denc_traits {
  // 默认不提供实现，避免任意对象直接进入通用编解码。
  static constexpr bool supported = false;
  // 标记编解码入口是否接收协商特性位。
  static constexpr bool featured = false;
  // 有统一大小上界时容器可用一个样本推算全部元素的预留量。
  static constexpr bool bounded = false;
  // 默认要求连续输入，能直接消费分段链的特化才可放宽。
  static constexpr bool need_contiguous = true;
};

// 供容器约束在编译期检查元素是否具备编码支持。
template<typename T>
inline constexpr bool denc_supported = denc_traits<T>::supported;


// hack for debug only; FIXME
//#include <iostream>
//using std::cout;

// Define this to compile in a dump of all encoded objects to disk to
// populate ceph-object-corpus.  Note that there is an almost
// identical implementation in encoding.h, but you only need to define
// ENCODE_DUMP_PATH here.
//
// See src/test/encoding/generate-corpus-objects.sh.
//
//#define ENCODE_DUMP_PATH /tmp/something

#ifdef ENCODE_DUMP_PATH
# include <cstdio>
# include <sys/types.h>
# include <sys/stat.h>
# include <fcntl.h>

# define ENCODE_STR(x) #x
# define ENCODE_STRINGIFY(x) ENCODE_STR(x)

template<typename T>
class DencDumper {
public:
  DencDumper(const char* name,
	     const ceph::bufferlist::contiguous_appender& appender)
    : name{name},
      appender{appender},
      bl_offset{appender.bl.length()},
      space_offset{space_size()},
      start{appender.get_pos()}
  {}
  ~DencDumper() {
    if (do_sample()) {
      dump();
    }
  }
private:
  static bool do_sample() {
    // this hackery with bits below is just to get a semi-reasonable
    // distribution across time.  it is somewhat exponential but not
    // quite.
    i++;
    int bits = 0;
    for (unsigned t = i; t; bits++)
      t &= t - 1;
    return bits <= 2;
  }
  size_t space_size() const {
    return appender.get_logical_offset() - appender.get_out_of_band_offset();
  }
  void dump() const {
    char fn[PATH_MAX];
    ::snprintf(fn, sizeof(fn),
	       ENCODE_STRINGIFY(ENCODE_DUMP_PATH) "/%s__%d.%x", name,
	       getpid(), i++);
    int fd = ::open(fn, O_WRONLY|O_TRUNC|O_CREAT|O_CLOEXEC|O_BINARY, 0644);
    if (fd < 0) {
      return;
    }
    auto close_fd = make_scope_guard([fd] { ::close(fd); });
    if (auto bl_delta = appender.bl.length() - bl_offset; bl_delta > 0) {
      ceph::bufferlist dump_bl;
      appender.bl.begin(bl_offset + space_offset).copy(bl_delta - space_offset, dump_bl);
      const size_t space_len = space_size();
      dump_bl.append(appender.get_pos() - space_len, space_len);
      dump_bl.write_fd(fd);
    } else {
      size_t len = appender.get_pos() - start;
      [[maybe_unused]] int r = ::write(fd, start, len);
    }
  }
  const char* name;
  const ceph::bufferlist::contiguous_appender& appender;
  const size_t bl_offset;
  const size_t space_offset;
  const char* start;
  static int i;
};

template<typename T> int DencDumper<T>::i = 0;

# define DENC_DUMP_PRE(Type)						\
  DencDumper<Type> _denc_dumper{#Type, p};
#else
# define DENC_DUMP_PRE(Type)
#endif


/*

  top level level functions look like so
  ======================================

    inline void denc(const T& o, size_t& p, uint64_t features=0);
    inline void denc(const T& o, ceph::buffer::list::contiguous_appender& p,
                     uint64_t features=0);
    inline void denc(T& o, ceph::buffer::ptr::const_iterator& p, uint64_t features=0);

  or (for featured objects)

    inline void denc(const T& o, size_t& p, uint64_t features);
    inline void denc(const T& o, ceph::buffer::list::contiguous_appender& p,
                     uint64_t features);
    inline void denc(T& o, ceph::buffer::ptr::const_iterator& p, uint64_t features);

  - These are symmetrical, so that they can be used from the magic DENC
  method of writing the bound_encode/encode/decode methods all in one go;
  they differ only in the type of p.

  - These are automatically fabricated via a template that calls into
  the denc_traits<> methods (see below), provided denc_traits<T>::supported
  is defined and true.  They never need to be written explicitly.


  static denc_traits<> definitions look like so
  =============================================

    template<>
    struct denc_traits<T> {
      static constexpr bool supported = true;
      static constexpr bool bounded = false;
      static constexpr bool featured = false;
      static constexpr bool need_contiguous = true;
      static void bound_encode(const T &o, size_t& p, uint64_t f=0);
      static void encode(const T &o, ceph::buffer::list::contiguous_appender& p,
		         uint64_t f=0);
      static void decode(T& o, ceph::buffer::ptr::const_iterator &p, uint64_t f=0);
    };

  or (for featured objects)

    template<>
    struct denc_traits<T> {
      static constexpr bool supported = true;
      static constexpr bool bounded = false;
      static constexpr bool featured = true;
      static constexpr bool need_contiguous = true;
      static void bound_encode(const T &o, size_t& p, uint64_t f);
      static void encode(const T &o, ceph::buffer::list::contiguous_appender& p,
		         uint64_t f);
      static void decode(T& o, ceph::buffer::ptr::const_iterator &p, uint64_t f=0);
    };

  - denc_traits<T> is normally declared via the WRITE_CLASS_DENC(type) macro,
  which is used in place of the old-style WRITE_CLASS_ENCODER(type) macro.
  There are _FEATURED and _BOUNDED variants.  The class traits simply call
  into class methods of the same name (see below).

  - denc_traits<T> can also be written explicitly for some type to indicate
  how it should be encoded.  This is the "source of truth" for how a type
  is encoded.

  - denc_traits<T> are declared for the base integer types, string, ceph::buffer::ptr,
  and ceph::buffer::list base types.

  - denc_traits<std::foo<T>>-like traits are declared for standard container
  types.


  class methods look like so
  ==========================

    void bound_encode(size_t& p) const;
    void encode(ceph::buffer::list::contiguous_appender& p) const;
    void decode(ceph::buffer::ptr::const_iterator &p);

  or (for featured objects)

    void bound_encode(size_t& p, uint64_t f) const;
    void encode(ceph::buffer::list::contiguous_appender& p, uint64_t f) const;
    void decode(ceph::buffer::ptr::const_iterator &p);

  - These are normally invoked by the denc_traits<> methods that are
  declared via WRITE_CLASS_DENC, although you can also invoke them explicitly
  in your code.

  - These methods are optimised for contiguous buffer, but denc() will try
    rebuild a contigous one if the decoded ceph::buffer::list is segmented. If you are
    concerned about the cost, you might want to define yet another method:

    void decode(ceph::buffer::list::iterator &p);

  - These can be defined either explicitly (as above), or can be "magically"
  defined all in one go using the DENC macro and DENC_{START,FINISH} helpers
  (which work like the legacy {ENCODE,DECODE}_{START,FINISH} macros):

    class foo_t {
      ...
      DENC(foo_t, v, p) {
        DENC_START(1, 1, p);
        denc(v.foo, p);
        denc(v.bar, p);
        denc(v.baz, p);
        DENC_FINISH(p);
      }
      ...
    };
    WRITE_CLASS_DENC(foo_t)

  */

// ---------------------------------------------------------------------
// raw types
namespace _denc {
// 判断类型是否属于允许直接使用的表示集合。
template<typename T, typename... U>
concept is_any_of = (std::same_as<T, U> || ...);

// 枚举按底层整数分类，普通类型保持自身以避免实例化无效的枚举查询。
template<typename T>
using underlying_type_t = typename std::conditional_t<
  std::is_enum_v<T>,
  std::underlying_type<T>,
  std::type_identity<T>>::type;
}

// 以推进后返回只读字节地址的能力区分连续读游标和写入器。
template<class It>
concept is_const_iterator = requires(It& it, size_t n) {
  { it.get_pos_add(n) } -> std::same_as<const char*>;
};

// 从连续输入取一个对象宽度的只读引用，底层游标负责越界检查。
template<typename T, is_const_iterator It>
const T& get_pos_add(It& i) {
  return *reinterpret_cast<const T*>(i.get_pos_add(sizeof(T)));
}

// 写入器在预留区推进一个对象宽度，调用者须已按上界分配。
template<typename T, class It>
requires (!is_const_iterator<It>)
T& get_pos_add(It& i) {
  return *reinterpret_cast<T*>(i.get_pos_add(sizeof(T)));
}

// 只对线上表示无需再换序的类型开放直接读写，单字节候选还受平台条件限制。
template<typename T>
requires _denc::is_any_of<_denc::underlying_type_t<T>,
		          ceph_le64, ceph_le32, ceph_le16, uint8_t
#ifndef _CHAR_IS_SIGNED
		          , int8_t
#endif
			  >
struct denc_traits<T> {
  // 这些表示可直接复制，格式与协商特性无关。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  // 每个值有固定宽度，也允许从多段拼出这个宽度。
  static constexpr bool bounded = true;
  static constexpr bool need_contiguous = false;
  // 按类型自身宽度累计所需字节。
  static void bound_encode(const T &o, size_t& p, uint64_t f=0) {
    p += sizeof(T);
  }
  // 可写游标直接接收已经符合协议表示的值。
  template<class It>
  requires (!is_const_iterator<It>)
  static void encode(const T &o, It& p, uint64_t f=0) {
    get_pos_add<T>(p) = o;
  }
  // 连续读取在取得完整宽度后才赋给目标。
  template<is_const_iterator It>
  static void decode(T& o, It& p, uint64_t f=0) {
    o = get_pos_add<T>(p);
  }
  // 分段读取把字节直接拼入目标对象，失败可能已覆盖部分表示。
  static void decode(T& o, ceph::buffer::list::const_iterator &p) {
    p.copy(sizeof(T), reinterpret_cast<char*>(&o));
  }
};


// -----------------------------------------------------------------------
// integer types

// itype == internal type
// otype == external type, i.e., the type on the wire

// NOTE: the overload resolution ensures that the legacy encode/decode methods
// defined for int types is preferred to the ones  defined using the specialized
// template, and hence get selected. This machinery prevents these these from
// getting glued into the legacy encode/decode methods; the overhead of setting
// up a contiguous_appender etc is likely to be slower.
namespace _denc {

// 将主机类型映射到线上类型，布尔量固定使用一个字节。
template<typename T>
using ExtType_t = std::conditional_t<
  std::same_as<T, bool>,
  uint8_t,
  std::conditional_t<
    // 同宽的有符号和无符号整数共用小端表示。
    _denc::is_any_of<T, int16_t, uint16_t>,
    ceph_le16,
    std::conditional_t<
      _denc::is_any_of<T, int32_t, uint32_t>,
      ceph_le32,
      std::conditional_t<
        // 未列出的类型落入空类型，排除下面的转换特化。
        _denc::is_any_of<T, int64_t, uint64_t>,
        ceph_le64,
        void>>>>;
} // namespace _denc

// 只有能映射到外部表示的主机类型才使用本组转换。
template<typename T>
requires (!std::is_void_v<_denc::ExtType_t<T>>)
struct denc_traits<T>
{
  // 支持固定格式数值，无需协商特性。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  // 固定宽度可预估，跨节点时允许先收集完整外部表示。
  static constexpr bool bounded = true;
  static constexpr bool need_contiguous = false;
  // 保留线上类型供估长和读写使用同一宽度。
  using etype = _denc::ExtType_t<T>;
  // 以线上类型计长，避免依赖主机对象布局。
  static void bound_encode(const T &o, size_t& p, uint64_t f=0) {
    p += sizeof(etype);
  }
  // 写入外部类型时通过赋值完成主机序到小端的转换。
  template<class It>
  requires (!is_const_iterator<It>)
  static void encode(const T &o, It& p, uint64_t f=0) {
    get_pos_add<etype>(p) = o;
  }
  // 按外部类型读取后再转换回目的数值。
  template<is_const_iterator It>
  static void decode(T& o, It &p, uint64_t f=0) {
    o = get_pos_add<etype>(p);
  }
  // 跨段时先收齐线上表示，再赋给调用方的对象。
  static void decode(T& o, ceph::buffer::list::const_iterator &p) {
    etype e;
    // 字节不足会在复制时抛出，尚未执行后面的数值转换。
    p.copy(sizeof(etype), reinterpret_cast<char*>(&e));
    o = e;
  }
};

namespace _denc {

// Maximum bytes needed when each byte carries seven payload bits.
// 每个编码字节承载七位数据，按原类型位数向上取整得到上界。
template<typename T>
inline constexpr size_t varint_bound =
  (sizeof(_denc::underlying_type_t<T>) * 8 + 6) / 7;

// 从最低七位开始输出，输入须能通过反复右移收敛到零。
template<typename T, class It>
inline void encode_varint(T v, It& p)
{
  // Low 7 bits are payload; high bit means another byte follows.
  // 先取首组负载，再判断高位是否需要后续字节。
  uint8_t byte = v & 0x7f;
  v >>= 7;
  // 仍有高位时给当前组置续传位并准备下一组。
  while (v) {
    byte |= 0x80;
    get_pos_add<__u8>(p) = byte;
    // 每轮右移七位，下一字节重新从未编码的最低位取数。
    byte = (v & 0x7f);
    v >>= 7;
  }
  // 最后一组不置高位，零值也写一个字节。
  get_pos_add<__u8>(p) = byte;
}

// 按低组在前的顺序恢复整数，输入组数须适合目标位宽。
template<typename T, is_const_iterator It>
inline T decode_varint(It& p)
{
  // 先用无符号底层类型累积，最后再转为调用方要求的类型。
  using U = std::make_unsigned_t<_denc::underlying_type_t<T>>;
  // 首字节的低七位无需移位即可作为初值。
  auto byte = get_pos_add<__u8>(p);
  U v = byte & 0x7f;
  int shift = 7;
  // 续传位为一才继续取数，缺少终止字节会触发游标的边界检查。
  while (byte & 0x80) {
    byte = get_pos_add<__u8>(p);
    // Reassemble subsequent 7-bit payload groups above the previous ones.
    // 跳过标志位，把每组负载放到前面已消费的七位组之上。
    v |= static_cast<U>(byte & 0x7f) << shift;
    shift += 7;
  }
  // 完成所有组的拼接后再交付结果。
  return static_cast<T>(v);
}

// 按四位一组统计可省略的低位零，零值单独约定为零组。
inline unsigned low_zero_nibbles(uint64_t v)
{
  auto nibbles = v ? std::countr_zero(v) / 4 : 0u;
  // The lowz encoding reserves only two bits for this count.
  // 两位计数最多记录三组，多余的零仍留在数值中。
  return nibbles > 3 ? 3 : nibbles;
}

// 以无符号数保存绝对值，避免直接对最小有符号数取负。
inline uint64_t signed_magnitude(int64_t v)
{
  // Avoid negating INT64_MIN in the signed domain.
  // 负数先向零靠近一位，转为无符号后再补回这一位。
  return v < 0 ?
    static_cast<uint64_t>(-(v + 1)) + 1 :
    static_cast<uint64_t>(v);
}

// 依据独立的符号标记恢复正负，幅值须适合目标表示。
inline int64_t apply_signed_magnitude(uint64_t magnitude, bool negative)
{
  return negative ? -static_cast<int64_t>(magnitude) :
    static_cast<int64_t>(magnitude);
}

// 左移幅值为最低位腾出符号位，调用者要留意可表示范围。
inline uint64_t pack_signed_varint(int64_t v)
{
  // Low bit carries the sign; upper bits carry the magnitude.
  return (signed_magnitude(v) << 1) | static_cast<uint64_t>(v < 0);
}

// 去掉最低位取得幅值，再用该位决定符号。
inline int64_t unpack_signed_varint(uint64_t v)
{
  return apply_signed_magnitude(v >> 1, v & 1);
}

// 将成组的低位零换成两位计数，适合按块对齐的长度。
inline uint64_t pack_lowz_varint(uint64_t v)
{
  const auto lowznib = low_zero_nibbles(v);
  // Low two bits carry the stripped zero-nibble count.
  // 先去掉零组再给计数腾位，高位必须能装入剩余空间。
  return (v >> (lowznib * 4) << 2) | lowznib;
}

// 从最低两位取回组数，按每组四位恢复原来的量级。
inline uint64_t unpack_lowz_varint(uint64_t v)
{
  const auto lowznib = v & 3;
  return (v >> 2) << (lowznib * 4);
}

// 有符号压缩先对幅值计数，符号不参与尾零判断。
inline uint64_t pack_signed_lowz_varint(int64_t v)
{
  const auto magnitude = signed_magnitude(v);
  const auto lowznib = low_zero_nibbles(magnitude);
  // Bit 0 carries sign; bits 1-2 carry the stripped zero-nibble count.
  // 低三位依次容纳一位符号和两位组数，其余保存缩短的幅值。
  return ((magnitude >> (lowznib * 4)) << 3) |
    (static_cast<uint64_t>(lowznib) << 1) |
    static_cast<uint64_t>(v < 0);
}

// 还原有符号压缩值时先补回幅值中的零位。
inline int64_t unpack_signed_lowz_varint(uint64_t v)
{
  // 掩掉最低符号位后提取组数，再去除全部三位标记。
  const auto lowznib = (v & 6) >> 1;
  const auto magnitude = (v >> 3) << (lowznib * 4);
  // 最后才按原符号决定正负。
  return apply_signed_magnitude(magnitude, v & 1);
}

} // namespace _denc

// Variable-length integer encodings, with signed and low-zero variants.
// 估长取类型的最坏字节数，实际输出可更短。
template<typename T>
inline void denc_varint(T v, size_t& p) {
  p += _denc::varint_bound<T>;
}

// 连续写入时按有效七位组数推进。
template<typename T>
inline void denc_varint(T v, ceph::buffer::list::contiguous_appender& p) {
  _denc::encode_varint(v, p);
}

// 完整读到终止组后才覆盖目标数值。
template<typename T>
inline void denc_varint(T& v, ceph::buffer::ptr::const_iterator& p) {
  v = _denc::decode_varint<T>(p);
}


// signed varint encoding
//
// low bit = 1 = negative, 0 = positive
// high bit of every byte indicates whether another byte follows.
// 带符号估长使用打包后无符号类型的上界。
inline void denc_signed_varint(int64_t v, size_t& p) {
  denc_varint(_denc::pack_signed_varint(v), p);
}
// 先将符号移至最低位，避免对负数不断算术右移。
template<class It>
requires (!is_const_iterator<It>)
void denc_signed_varint(int64_t v, It& p) {
  denc_varint(_denc::pack_signed_varint(v), p);
}

// 用足够宽的中间量接收变长表示，再拆出符号和幅值。
template<typename T, is_const_iterator It>
inline void denc_signed_varint(T& v, It& p)
{
  uint64_t i = 0;
  // 读完整个无符号码后再恢复有符号结果。
  denc_varint(i, p);
  v = _denc::unpack_signed_varint(i);
}

// varint and lowz (low-zero) encoding:
//
// first(low) 2 bits = how many low zero bits (nibbles)
// high bit of each byte = another byte follows
// (so, 5 bits data in first byte, 7 bits data thereafter)
// 尾零压缩的预留量按打包后的整数类型计算。
inline void denc_varint_lowz(uint64_t v, size_t& p) {
  denc_varint(_denc::pack_lowz_varint(v), p);
}
// 把省略的零组计数和有效数值一起写成变长整数。
inline void denc_varint_lowz(uint64_t v,
			     ceph::buffer::list::contiguous_appender& p) {
  denc_varint(_denc::pack_lowz_varint(v), p);
}

// 先读取压缩整数，再按计数补回低位零。
template<typename T>
inline void denc_varint_lowz(T& v, ceph::buffer::ptr::const_iterator& p)
{
  uint64_t i = 0;
  // 中间表示包含组数，不能直接作为长度交给调用方。
  denc_varint(i, p);
  v = _denc::unpack_lowz_varint(i);
}

// signed varint + lowz encoding
//
// first low bit = 1 for negative, 0 for positive
// next 2 bits = how many low zero bits (nibbles)
// high bit of each byte = another byte follows
// (so, 4 bits data in first byte, 7 bits data thereafter)
// 同时携带符号和零组数时仍按无符号中间类型估长。
inline void denc_signed_varint_lowz(int64_t v, size_t& p) {
  denc_varint(_denc::pack_signed_lowz_varint(v), p);
}
// 写入前将符号与尾零组数合入同一个整数。
template<class It>
requires (!is_const_iterator<It>)
inline void denc_signed_varint_lowz(int64_t v, It& p) {
  denc_varint(_denc::pack_signed_lowz_varint(v), p);
}

// 解码时先收齐变长负载再恢复带符号数值。
template<typename T, is_const_iterator It>
inline void denc_signed_varint_lowz(T& v, It& p)
{
  uint64_t i = 0;
  // 用宽整数暂存标记，拆除标记后才赋给目标类型。
  denc_varint(i, p);
  v = _denc::unpack_signed_lowz_varint(i);
}


// LBA
//
// first 1-3 bits = how many low zero bits
//     *0 = 12 (common 4 K alignment case)
//    *01 = 16
//   *011 = 20
//   *111 = byte
// then 28-30 bits of data
// then last bit = another byte follows
// high bit of each subsequent byte = another byte follows
// 首字最少承载二十八位数据，剩余最多三十六位需要六个续字节。
inline void denc_lba(uint64_t v, size_t& p) {
  p += sizeof(v) + 2;
}

// 物理区间偏移优先把常见对齐信息压进四字节首字。
template<class It>
requires (!is_const_iterator<It>)
inline void denc_lba(uint64_t v, It& p) {
  // 以四位为一组检查低位零，零地址走未压缩分支。
  int low_zero_nibbles = v ? std::countr_zero(v) / 4 : 0;
  int pos;
  uint32_t word;
  // 以十二个低位零为最低压缩门槛。
  int t = low_zero_nibbles - 3;
  // 不足十二位时保留完整地址，低三位写入全一标记。
  if (t < 0) {
    pos = 3;
    word = 0x7;
  // 三至五组零分别省略十二、十六或二十位，标记占一至三位。
  } else if (t < 3) {
    v >>= (low_zero_nibbles * 4);
    // 标记越长，首字能容纳的有效地址位越少。
    pos = t + 1;
    word = (1 << t) - 1;
  } else {
    // 更多尾零也只省略二十位，与五组零共用标记。
    v >>= 20;
    pos = 3;
    word = 0x3;
  }
  // 最高位留作续传标志，低端标记之后填入地址低位。
  word |= (v << pos) & 0x7fffffff;
  // 移除首字已承载的地址部分，检查是否还有高位。
  v >>= 31 - pos;
  // 四字节可装下时写出小端首字并立即结束。
  if (!v) {
    *(ceph_le32*)p.get_pos_add(sizeof(uint32_t)) = word;
    return;
  }
  // 高位未尽则置首字最高位，通知读端继续消费字节。
  word |= 0x80000000;
  *(ceph_le32*)p.get_pos_add(sizeof(uint32_t)) = word;
  // 余下地址改按每字节七位的方式输出。
  uint8_t byte = v & 0x7f;
  v >>= 7;
  // 每轮先标记还有后续组，再写出当前低七位。
  while (v) {
    byte |= 0x80;
    *(__u8*)p.get_pos_add(1) = byte;
    byte = (v & 0x7f);
    v >>= 7;
  }
  // 以不带续传标志的最后一组收尾。
  *(__u8*)p.get_pos_add(1) = byte;
}

// 先恢复小端首字，再按低端标记确定省略位数和续字节起始位。
template<is_const_iterator It>
inline void denc_lba(uint64_t& v, It& p) {
  uint32_t word = *(ceph_le32*)p.get_pos_add(sizeof(uint32_t));
  int shift = 0;
  // 标记是变宽前缀，低三位中可能还含有效地址位。
  switch (word & 7) {
  // 最低位为零即省略十二位，另两位仍属于地址。
  case 0:
  case 2:
  case 4:
  case 6:
    v = (uint64_t)(word & 0x7ffffffe) << (12 - 1);
    // 首字已给出三十位地址，加上省略的十二位后从第四十二位续接。
    shift = 12 + 30;
    break;
  // 低两位为二进制 01 时补十六个零，首字含二十九位地址。
  case 1:
  case 5:
    v = (uint64_t)(word & 0x7ffffffc) << (16 - 2);
    shift = 16 + 29;
    break;
  // 低三位为三时补二十个零，首字含二十八位地址。
  case 3:
    v = (uint64_t)(word & 0x7ffffff8) << (20 - 3);
    shift = 20 + 28;
    break;
  // 全一标记只需移除三位前缀，不补低位零。
  case 7:
    v = (uint64_t)(word & 0x7ffffff8) >> 3;
    shift = 28;
  }
  // 用首字最高位启动与后续字节相同的续传判断。
  uint8_t byte = word >> 24;
  // 只有上一组仍置续传位时才取下一字节。
  while (byte & 0x80) {
    byte = *(__u8*)p.get_pos_add(1);
    // 续字节的七位负载接在已恢复位之上，输入须符合地址宽度。
    v |= (uint64_t)(byte & 0x7f) << shift;
    shift += 7;
  }
}


// ---------------------------------------------------------------------
// denc top-level methods that call into denc_traits<T> methods

// 以大小计数器作为第二实参时只累计预留上界。
template<typename T, typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported> denc(
  const T& o,
  size_t& p,
  uint64_t f=0)
{
  // 需要协商的类型须按实际特性估长，避免与写出字段不一致。
  if constexpr (traits::featured) {
    traits::bound_encode(o, p, f);
  } else {
    // 固定协议的估长入口无需接收特性位。
    traits::bound_encode(o, p);
  }
}

// 可写游标选择编码入口，未支持的类型不参与重载匹配。
template<typename T, class It, typename traits=denc_traits<T>>
requires traits::supported && (!is_const_iterator<It>)
inline void
denc(const T& o,
     It& p,
     uint64_t features=0)
{
  // 协商类型把同一组特性传给实际写入方法。
  if constexpr (traits::featured) {
    traits::encode(o, p, features);
  } else {
    // 其余类型直接按自身固定规则写出。
    traits::encode(o, p);
  }
}

// 连续只读游标选择解码入口，目标由引用接收。
template<typename T, is_const_iterator It, typename traits=denc_traits<T>>
requires traits::supported
inline void
denc(T& o,
     It& p,
     uint64_t features=0)
{
  // 只有声明依赖特性的解码器才接收显式特性参数。
  if constexpr (traits::featured) {
    traits::decode(o, p, features);
  } else {
    // 常规解码从当前位置读起并推进同一游标。
    traits::decode(o, p);
  }
}

namespace _denc {
// 探测对象自身是否已有直接消费链表游标的成员方法。
template<typename T>
concept has_legacy_decode = requires(
  T& v,
  ceph::buffer::list::const_iterator& p) {
    v.decode(p);
  };

// Prefer an explicit legacy member decode; otherwise use non-contiguous traits.
// 默认没有分段解码入口，须先准备连续区。
template<typename T, bool = has_legacy_decode<T>, typename = void>
struct has_legacy_denc : std::false_type {};

// 已有链表解码成员时优先转给对象自身。
template<typename T>
struct has_legacy_denc<T, true> : std::true_type {
  static void decode(T& v, ceph::buffer::list::const_iterator& p) {
    v.decode(p);
  }
};

// 没有成员方法但特化允许分段时，改用特化提供的链表读取方法。
template<typename T>
struct has_legacy_denc<
  T,
  false,
  std::enable_if_t<!denc_traits<T>::need_contiguous>> : std::true_type {
  static void decode(T& v, ceph::buffer::list::const_iterator& p) {
    denc_traits<T>::decode(v, p);
  }
};
}

// 只有类型受支持且存在分段入口时，才接受链表游标直接分派。
template<typename T,
	 typename traits=denc_traits<T>,
	 typename has_legacy_denc=_denc::has_legacy_denc<T>>
inline std::enable_if_t<traits::supported &&
			has_legacy_denc::value> denc(
  T& o,
  ceph::buffer::list::const_iterator& p)
{
  // 在原游标上解码，异常前已经消费的字节不会自动退回。
  has_legacy_denc::decode(o, p);
}

// ---------------------------------------------------------------------
// base types and containers

//
// std::string
//
// 字符串按四字节长度和原始内容传输，不编码分配器或终止符。
template<typename A>
struct denc_traits<std::basic_string<char,std::char_traits<char>,A>> {
private:
  // 保留目标字符串的分配器类型，以便选择跨段复制接口。
  using value_type = std::basic_string<char,std::char_traits<char>,A>;

public:
  // 字符串无需协商特性，实际字节数随内容变化且可跨段读取。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  static constexpr bool bounded = false;
  static constexpr bool need_contiguous = false;

  // 上界包括长度字段和所有字符，内嵌零也计入长度。
  static void bound_encode(const value_type& s, size_t& p, uint64_t f=0) {
    p += sizeof(uint32_t) + s.size();
  }
  // 写出时长度必须能用三十二位无符号数表示。
  template<class It>
  static void encode(const value_type& s,
		     It& p,
                     uint64_t f=0) {
    // 先写小端长度，读端据此界定紧随的字符区。
    denc((uint32_t)s.size(), p);
    // 直接复制完整字符区，不对内容做字符集转换。
    memcpy(p.get_pos_add(s.size()), s.data(), s.size());
  }
  // 连续输入先消费长度，再按无头格式取内容。
  template<class It>
  static void decode(value_type& s,
		     It& p,
		     uint64_t f=0) {
    uint32_t len;
    // 读出的长度以字节为单位，不是字符编码的码点数。
    denc(len, p);
    decode_nohead(len, s, p);
  }
  // 链表输入的长度字段本身也允许跨片段。
  static void decode(value_type& s, ceph::buffer::list::const_iterator& p)
  {
    uint32_t len;
    // 把长度交给链表专用路径以避免合并全部输入。
    denc(len, p);
    decode_nohead(len, s, p);
  }
  // 已知长度时覆盖原字符串，无需再消费长度头。
  template<class It>
  static void decode_nohead(size_t len, value_type& s, It& p) {
    // 先清空旧值，后续取数失败也不会恢复旧内容。
    s.clear();
    // 非空才取连续地址并复制，空串无需推进。
    if (len) {
      s.append(p.get_pos_add(len), len);
    }
  }
  // 分段输入按分配器类型选择写入字符串的方式。
  static void decode_nohead(size_t len, value_type& s,
                            ceph::buffer::list::const_iterator& p) {
    // 长度为零时直接清空，不访问输入地址。
    if (len) {
      // 标准字符串的复制接口会追加，必须先移除旧内容。
      if constexpr (std::is_same_v<value_type, std::string>) {
        s.clear();
        p.copy(len, s);
      } else {
        // 其他分配器先扩到目标大小，再按裸地址填入各段。
        s.resize(len);
        p.copy(len, s.data());
      }
    } else {
      // 空内容也要覆盖原来的非空值。
      s.clear();
    }
  }
  // 外层已提供长度时只写字符区。
  template<class It>
  requires (!is_const_iterator<It>)
  static void
  encode_nohead(const value_type& s, It& p) {
    auto len = s.length();
    // 先取得对应宽度的目标地址，随后一次复制所有字符。
    maybe_inline_memcpy(p.get_pos_add(len), s.data(), len, 16);
  }
};

//
// ceph::buffer::ptr
//
// 单段视图只编码可见范围，原分配的偏移和容量不会传输。
template<>
struct denc_traits<ceph::buffer::ptr> {
  // 格式独立于协商特性，长度可变且有链表解码入口。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  static constexpr bool bounded = false;
  static constexpr bool need_contiguous = false;
  // 即便写入时共享原片段，估长仍按完整负载加长度头计算。
  static void bound_encode(const ceph::buffer::ptr& v, size_t& p, uint64_t f=0) {
    p += sizeof(uint32_t) + v.length();
  }
  // 把片段如何落入目标链交给写入器的深浅复制策略。
  template <class It>
  requires (!is_const_iterator<It>)
  static void
  encode(const ceph::buffer::ptr& v, It& p, uint64_t f=0) {
    // 长度头声明随后应消费的字节数。
    denc((uint32_t)v.length(), p);
    // 默认写入器可直接挂接这份视图。
    p.append(v);
  }
  // 连续游标取得指定长度的视图，是否复制由游标策略决定。
  template <is_const_iterator It>
  static void
  decode(ceph::buffer::ptr& v, It& p, uint64_t f=0) {
    uint32_t len;
    // 先消费长度再取区间，取区间失败时目标尚未赋值。
    denc(len, p);
    v = p.get_ptr(len);
  }
  // 分段输入先将所需范围收集到临时链，最终必须交付单段。
  static void decode(ceph::buffer::ptr& v, ceph::buffer::list::const_iterator& p) {
    uint32_t len;
    // 由长度字段限定临时链范围，后续字段留在原链。
    denc(len, p);
    ceph::buffer::list s;
    // 可以先共享输入切片，无需逐字节复制。
    p.copy(len, s);
    // 这里长度为零时跳过赋值，复用的目标视图会保留旧值。
    if (len) {
      // 临时链只有一个节点时直接共享它的底层引用。
      if (s.get_num_buffers() == 1)
	v = s.front();
      else
	// 多节点先通过连续地址接口合并，再复制到独立分配。
	v = ceph::buffer::copy(s.c_str(), s.length());
    }
  }
};

//
// ceph::buffer::list
//
// 字节链的传输格式只保存总字节数和内容，节点边界不会保留。
template<>
struct denc_traits<ceph::buffer::list> {
  // 总长由实例决定，既可从连续区读取也可直接跨段解析。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  static constexpr bool bounded = false;
  static constexpr bool need_contiguous = false;
  // 估长按总字节数加一个长度头，与节点数量无关。
  static void bound_encode(const ceph::buffer::list& v, size_t& p, uint64_t f=0) {
    p += sizeof(uint32_t) + v.length();
  }
  // 写出一个总长后交由追加器处理整个链。
  static void encode(const ceph::buffer::list& v, ceph::buffer::list::contiguous_appender& p,
	      uint64_t f=0) {
    // 先写总字节数，不能换成节点个数。
    denc((uint32_t)v.length(), p);
    // 允许共享所有数据段，避免逐段复制大负载。
    p.append(v);
  }
  // 连续输入可用一个区间构造结果链。
  static void decode(ceph::buffer::list& v, ceph::buffer::ptr::const_iterator& p, uint64_t f=0) {
    uint32_t len = 0;
    // 成功取得长度后才丢弃旧链。
    denc(len, p);
    v.clear();
    // 取数失败时旧链已经清空，零长度视图不会作为普通节点挂入。
    v.push_back(p.get_ptr(len));
  }
  // 分段输入直接截取各段，不要求结果合并。
  static void decode(ceph::buffer::list& v, ceph::buffer::list::const_iterator& p) {
    uint32_t len;
    // 长度头消费完后重置目标，以免复制接口追加到旧内容。
    denc(len, p);
    v.clear();
    // 跨段复制中途失败时目标可能已有部分切片。
    p.copy(len, v);
  }
  // 无头编码只追加内容，长度须由外层协议提供。
  static void encode_nohead(const ceph::buffer::list& v,
			    ceph::buffer::list::contiguous_appender& p) {
    p.append(v);
  }
  // 已知字节数时先清空目标，非零才从连续输入取片段。
  static void decode_nohead(size_t len, ceph::buffer::list& v,
			    ceph::buffer::ptr::const_iterator& p) {
    v.clear();
    // 空负载不创建节点，也不移动输入位置。
    if (len) {
      v.append(p.get_ptr(len));
    }
  }
  // 链表无头路径直接按外层给出的字节数截取。
  static void decode_nohead(size_t len, ceph::buffer::list& v,
			    ceph::buffer::list::const_iterator& p) {
    // 清空后按源节点顺序追加，保留可共享的底层数据。
    v.clear();
    p.copy(len, v);
  }
};

//
// std::pair<A, B>
//
// 二元组按先键后值的顺序编码，检查键类型时允许去掉常量限定。
template<typename A, typename B>
struct denc_traits<
  std::pair<A, B>,
  std::enable_if_t<denc_supported<std::remove_const_t<A>> && denc_supported<B>>> {
  // 分别读取两个成员的特性，决定整个二元组能采用的路径。
  typedef denc_traits<A> a_traits;
  typedef denc_traits<B> b_traits;

  // 两个成员均受支持才进入该特化。
  static constexpr bool supported = true;
  // 任一成员依赖协商特性，估长与写出就要接收特性位。
  static constexpr bool featured = a_traits::featured || b_traits::featured ;
  // 两个成员都能给出统一上界才可按样本估算。
  static constexpr bool bounded = a_traits::bounded && b_traits::bounded;
  // 任一成员要求连续输入都会限制整个二元组。
  static constexpr bool need_contiguous = (a_traits::need_contiguous ||
					   b_traits::need_contiguous);

  // 累加两项所需空间，二元组本身没有长度头。
  static void bound_encode(const std::pair<A,B>& v, size_t& p, uint64_t f = 0) {
    // 有特性依赖时按相同协商结果依次估计两个字段。
    if constexpr (featured) {
      denc(v.first, p, f);
      denc(v.second, p, f);
    } else {
      // 无需协商时两个字段直接累计到同一个计数器。
      denc(v.first, p);
      denc(v.second, p);
    }
  }

  // 实际写入必须保持与估长、解码相同的成员顺序。
  static void encode(const std::pair<A,B>& v, ceph::buffer::list::contiguous_appender& p,
		     uint64_t f = 0) {
    // 传递特性位后由各成员自己的分派决定是否使用。
    if constexpr (featured) {
      denc(v.first, p, f);
      denc(v.second, p, f);
    } else {
      // 常规路径将第二项紧接第一项写出。
      denc(v.first, p);
      denc(v.second, p);
    }
  }

  // 连续解码依次填入两项，第二项失败不会撤销第一项。
  static void decode(std::pair<A,B>& v, ceph::buffer::ptr::const_iterator& p, uint64_t f=0) {
    // 为适配映射的键类型去掉常量限定，调用方须确保写入目标合法。
    denc(const_cast<std::remove_const_t<A>&>(v.first), p, f);
    denc(v.second, p, f);
  }
  // 两项都能跨段时才提供链表解码重载。
  template<typename AA=A>
  static std::enable_if_t<!!sizeof(AA) && !need_contiguous>
  decode(std::pair<A,B>& v, ceph::buffer::list::const_iterator& p,
	 uint64_t f = 0) {
    // 直接共用链游标读取两项，此路径未向下转发特性参数。
    denc(const_cast<std::remove_const_t<AA>&>(v.first), p);
    denc(v.second, p);
  }
};

namespace _denc {
  // Shared container codec; Details supplies reserve and insertion policy.
  // 变长容器共用计数头和元素循环，具体容器提供预留及插入规则。
  template<typename Container, typename Details>
  struct container_base {
  private:
    // 将容器类型与逐项编解码的值类型分离。
    using container = Container;
    using T = typename Details::T;

  public:
    // 元素特化决定是否传特性位和是否允许分段读取。
    using traits = denc_traits<T>;

    // 外层特化已检查元素支持情况。
    static constexpr bool supported = true;
    static constexpr bool featured = traits::featured;
    // 即便每项定长，元素个数也会改变整个容器的编码长度。
    static constexpr bool bounded = false;
    // 元素要求连续输入时，容器也需先准备连续区。
    static constexpr bool need_contiguous = traits::need_contiguous;

    // 估长先计入四字节元素个数，空容器仅占此头。
    template<typename U=T>
    static void bound_encode(const container& s, size_t& p, uint64_t f = 0) {
      p += sizeof(uint32_t);
      // 统一上界允许只检查首项，两种标准库分支都先排除空容器。
      if constexpr (traits::bounded) {
#if _GLIBCXX_USE_CXX11_ABI
        // intensionally not calling container's empty() method to not prohibit
        // compiler from optimizing the check if it and the ::size() operate on
        // different memory (observed when std::list::empty() works on pointers,
        // not the size field).
        if (const auto elem_num = s.size(); elem_num > 0) {
#else
        if (!s.empty()) {
	  const auto elem_num = s.size();
#endif
          // STL containers use weird element types like std::pair<const K, V>;
          // cast to something we have denc_traits for.
          // 单独累计一个元素的上界，避免将头部一并乘以数量。
          size_t elem_size = 0;
          // 依赖特性的元素须用本次协商结果计算样本。
          if constexpr (traits::featured) {
            denc(static_cast<const T&>(*s.begin()), elem_size, f);
          } else {
            // 不依赖特性时直接按首个元素的类型估计。
            denc(static_cast<const T&>(*s.begin()), elem_size);
          }
          // 将单项上界扩展到全部元素后加回原计数。
          p += elem_size * elem_num;
        }
      } else {
        // 上界随值变化时逐项累计，无法用首项代替其余项。
        for (const T& e : s) {
          // 每一项均使用实际编码时的特性选择。
          if constexpr (traits::featured) {
            denc(e, p, f);
          } else {
            // 普通元素只向计数器追加自身所需空间。
            denc(e, p);
          }
        }
      }
    }

    // 先写元素个数，随后只写各元素的编码。
    template<typename U=T>
    static void encode(const container& s,
		       ceph::buffer::list::contiguous_appender& p,
		       uint64_t f = 0) {
      // 元素数量必须能用三十二位表示，这里没有写负载字节数。
      denc((uint32_t)s.size(), p);
      // 需要协商时将特性传给无头写入循环。
      if constexpr (traits::featured) {
        encode_nohead(s, p, f);
      } else {
        // 其余容器复用默认参数，避免重复写入计数。
        encode_nohead(s, p);
      }
    }
    // 连续解码从计数头取得需要构造的元素数。
    static void decode(container& s, ceph::buffer::ptr::const_iterator& p,
		       uint64_t f = 0) {
      uint32_t num;
      // 先消费计数，成功后才进入清空和插入流程。
      denc(num, p);
      decode_nohead(num, s, p, f);
    }
    // 元素能跨段读取时无需把整个容器拉成连续内存。
    template<typename U=T>
    static std::enable_if_t<!!sizeof(U) && !need_contiguous>
    decode(container& s, ceph::buffer::list::const_iterator& p) {
      uint32_t num;
      // 从原链消费计数，后续元素共用同一位置。
      denc(num, p);
      decode_nohead(num, s, p);
    }

    // nohead
    // 无头格式由外层给出数量，元素仍按容器遍历顺序编码。
    static void encode_nohead(const container& s, ceph::buffer::list::contiguous_appender& p,
			      uint64_t f = 0) {
      // 按顺序逐项写入，不插入额外的分隔字节。
      for (const T& e : s) {
        // 依赖特性时每次都传入同一组协商位。
        if constexpr (traits::featured) {
          denc(e, p, f);
        } else {
          // 固定格式直接使用元素自己的编码入口。
          denc(e, p);
        }
      }
    }
    // 按指定数量重建容器，异常不会恢复原容器。
    static void decode_nohead(size_t num, container& s,
			      ceph::buffer::ptr::const_iterator& p,
			      uint64_t f=0) {
      // 清除旧值后按元素数申请容量，尚未验证每个元素的内容。
      s.clear();
      Details::reserve(s, num);
      // 每轮在临时对象中解码一个值，计数按输入元素递减。
      while (num--) {
	T t;
	// 当前元素读全后才移动插入，失败时保留先前已插入的项。
	denc(t, p, f);
	Details::insert(s, std::move(t));
      }
    }
    // 链表无头解码只为支持分段的元素启用。
    template<typename U=T>
    static std::enable_if_t<!!sizeof(U) && !need_contiguous>
    decode_nohead(size_t num, container& s,
		  ceph::buffer::list::const_iterator& p) {
      // 在消费元素前清空并尝试预留，零个元素得到空容器。
      s.clear();
      Details::reserve(s, num);
      // 迭代次数取决于声明数量，即便集合合并重复项也须消费全部输入。
      while (num--) {
	T t;
	// 通过链表入口读完当前值，然后移交给目标容器。
	denc(t, p);
	Details::insert(s, std::move(t));
      }
    }
  };

  // 统一取得元素类型并按容器能力选择是否预留容量。
  template<typename Container>
  struct container_details_base {
    // 使用容器实际值类型，映射的一个元素包含键和值。
    using T = typename Container::value_type;
    // 参数表示元素个数，不能用编码字节数代替。
    static void reserve(Container& c, size_t s) {
      // 只有提供容量预留接口的容器才提前申请空间。
      if constexpr (ceph::concepts::has_reserve<Container>) {
        c.reserve(s);
      }
    }
  };

  // 顺序容器用尾插保留输入顺序。
  template<typename Container>
  struct pushback_details : public container_details_base<Container> {
    // 将解出的临时值转发给尾部构造，避免额外复制。
    template<typename ...Args>
    static void insert(Container& c, Args&& ...args) {
      c.emplace_back(std::forward<Args>(args)...);
    }
  };
}

// 链表逐项尾插，无需预留连续容量。
template<typename T, typename ...Ts>
struct denc_traits<
  std::list<T, Ts...>,
  typename std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::container_base<
      std::list<T, Ts...>,
      _denc::pushback_details<std::list<T, Ts...>>> {};

// 向量可按计数预留容量，再顺序构造元素。
template<typename T, typename ...Ts>
struct denc_traits<
  std::vector<T, Ts...>,
  typename std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::container_base<
      std::vector<T, Ts...>,
      _denc::pushback_details<std::vector<T, Ts...>>> {};

// 小向量的内联容量不写入协议，仍使用相同的元素计数头。
template<typename T, std::size_t N, typename ...Ts>
struct denc_traits<
  boost::container::small_vector<T, N, Ts...>,
  typename std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::container_base<
      boost::container::small_vector<T, N, Ts...>,
      _denc::pushback_details<
        boost::container::small_vector<T, N, Ts...>>> {};

namespace _denc {
  // 有序集合和映射使用带位置提示的关联插入。
  template<typename Container>
  struct setlike_details : public container_details_base<Container> {
    // 一个解码单元对应容器的一个值。
    using T = typename Container::value_type;
    // 以末端提示顺序输入，实际位置和重复键处理仍由容器决定。
    template<typename ...Args>
    static void insert(Container& c, Args&& ...args) {
      c.emplace_hint(c.cend(), std::forward<Args>(args)...);
    }
  };
}

// 标准集合按键插入，重复输入不一定增加结果大小。
template<typename T, typename ...Ts>
struct denc_traits<
  std::set<T, Ts...>,
  std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::container_base<
      std::set<T, Ts...>,
      _denc::setlike_details<std::set<T, Ts...>>> {};

// 扁平集合沿用有序插入策略，内部布局不改变传输格式。
template<typename T, typename ...Ts>
struct denc_traits<
  boost::container::flat_set<T, Ts...>,
  std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::container_base<
      boost::container::flat_set<T, Ts...>,
      _denc::setlike_details<boost::container::flat_set<T, Ts...>>> {};

namespace _denc {
  // Maps use the same hinted emplacement path as sets.
  // 映射把键值对作为一个元素复用集合插入规则。
  template<typename Container>
  using maplike_details = setlike_details<Container>;
}

// 标准映射要求键和值都能编码，计数按键值对计算。
template<typename A, typename B, typename ...Ts>
struct denc_traits<
  std::map<A, B, Ts...>,
  std::enable_if_t<denc_traits<A>::supported &&
		   denc_traits<B>::supported>>
  : public _denc::container_base<
      std::map<A, B, Ts...>,
      _denc::maplike_details<std::map<A, B, Ts...>>> {};

// 扁平映射同样逐对写入，与内部连续存储布局无关。
template<typename A, typename B, typename ...Ts>
struct denc_traits<
  boost::container::flat_map<A, B, Ts...>,
  std::enable_if_t<denc_traits<A>::supported &&
		   denc_traits<B>::supported>>
  : public _denc::container_base<
      boost::container::flat_map<A, B, Ts...>,
      _denc::maplike_details<boost::container::flat_map<A, B, Ts...>>> {};

// 固定数组的元素数由类型提供，线上不另写计数。
template<typename T, size_t N>
struct denc_traits<
  std::array<T, N>,
  std::enable_if_t<denc_traits<T>::supported>> {
private:
  // 保留编译期长度供估长与逐项遍历使用。
  using container = std::array<T, N>;
public:
  // 数组的特性约束直接取自元素。
  using traits = denc_traits<T>;

  // 进入该特化时元素已有编解码支持。
  static constexpr bool supported = true;
  static constexpr bool featured = traits::featured;
  // 元素数量固定，因此有无统一上界只取决于元素类型。
  static constexpr bool bounded = traits::bounded;
  // 若单项需要连续区，整个数组也使用连续解码入口。
  static constexpr bool need_contiguous = traits::need_contiguous;

  // 数组只累计元素本身的编码大小。
  static void bound_encode(const container& s, size_t& p, uint64_t f = 0) {
    // 可统一估计时取一个元素作样本。
    if constexpr (traits::bounded) {
      // 依赖特性的分支在读取首项之前专门排除空数组。
      if constexpr (traits::featured) {
        if (!s.empty()) {
          size_t elem_size = 0;
          // 以协商结果估计单项，再乘以实际元素数。
          denc(*s.begin(), elem_size, f);
          p += elem_size * s.size();
        }
      } else {
        // 此分支直接取首项作为样本，未对零长度数组单独判空。
        size_t elem_size = 0;
        denc(*s.begin(), elem_size);
        // 固定项数在编译时已知，不再加计数头。
        p += elem_size * N;
      }
    } else {
      // 变长元素必须逐项求和，数组长度固定也不能省去遍历。
      for (const auto& e : s) {
        // 需要协商的项使用传入的特性位计算大小。
        if constexpr (traits::featured) {
          denc(e, p, f);
        } else {
          // 其他项按自身内容累计上界。
          denc(e, p);
        }
      }
    }
  }

  // 遍历所有数组元素，写入顺序就是下标顺序。
  static void encode(const container& s, ceph::buffer::list::contiguous_appender& p,
		     uint64_t f = 0) {
    for (const auto& e : s) {
      // 有特性依赖时按估长所用的同一特性写出。
      if constexpr (traits::featured) {
        denc(e, p, f);
      } else {
        // 无需协商时直接追加当前项。
        denc(e, p);
      }
    }
  }
  // 从连续输入依次更新所有槽位，异常时先前槽位已改变。
  static void decode(container& s, ceph::buffer::ptr::const_iterator& p,
		     uint64_t f = 0) {
    for (auto& e : s)
      denc(e, p, f);
  }
  // 元素允许分段时按固定项数直接从链表解码。
  template<typename U=T>
  static std::enable_if_t<!!sizeof(U) &&
			  !need_contiguous>
  decode(container& s, ceph::buffer::list::const_iterator& p) {
    // 每次消费一个元素的完整表示，无需寻找数组结束标志。
    for (auto& e : s) {
      denc(e, p);
    }
  }
};

// 元组仅在所有成员都可编码时参与分派，线上顺序由类型参数决定。
template<typename... Ts>
struct denc_traits<
  std::tuple<Ts...>,
  std::enable_if_t<(denc_traits<Ts>::supported && ...)>> {

private:
  // 显式排除没有任何字段的元组。
  static_assert(sizeof...(Ts) > 0,
		"Zero-length tuples are not supported.");
  // 用完整元组类型约束各个重载的选择。
  using container = std::tuple<Ts...>;

public:

  // 成员的支持条件已由特化入口检查。
  static constexpr bool supported = true;
  // 有一个成员依赖协商特性就启用带特性的估长和写入。
  static constexpr bool featured = (denc_traits<Ts>::featured || ...);
  // 只有全部成员都有统一上界时才能复用单个元组的估值。
  static constexpr bool bounded = (denc_traits<Ts>::bounded && ...);
  // 任一字段需要连续输入就不能直接从链表解整个元组。
  static constexpr bool need_contiguous =
      (denc_traits<Ts>::need_contiguous || ...);

  // 对含特性字段的元组，逐成员累计同一个预留量。
  template<typename U = container>
  static std::enable_if_t<denc_traits<U>::featured>
  bound_encode(const container& s, size_t& p, uint64_t f) {
    // 遍历时保留特性位，计数器按引用跨字段更新。
    ceph::for_each(s, [&p, f] (const auto& e) {
	// 去除引用和常量限定后判断当前字段是否需要协商参数。
	if constexpr (denc_traits<std::decay_t<decltype(e)>>::featured) {
	  denc(e, p, f);
	} else {
	  // 固定格式字段只贡献自身的编码大小。
	  denc(e, p);
	}
      });
  }
  // 全部字段都与协商无关时省去特性参数。
  template<typename U = container>
  static std::enable_if_t<!denc_traits<U>::featured>
  bound_encode(const container& s, size_t& p) {
    // 各成员直接累加，元组没有额外计数头。
    ceph::for_each(s, [&p] (const auto& e) {
	denc(e, p);
      });
  }

  // 带特性写入保持与估长相同的遍历次序和选择条件。
  template<typename U = container>
  static std::enable_if_t<denc_traits<U>::featured>
  encode(const container& s, ceph::buffer::list::contiguous_appender& p,
	 uint64_t f) {
    // 所有成员共用同一个写入器，前一字段末尾就是后一字段起点。
    ceph::for_each(s, [&p, f] (const auto& e) {
	// 仅向声明有特性依赖的成员转交协商结果。
	if constexpr (denc_traits<std::decay_t<decltype(e)>>::featured) {
	  denc(e, p, f);
	} else {
	  // 普通字段使用默认编码入口。
	  denc(e, p);
	}
      });
  }
  // 无特性元组直接依次写出各成员。
  template<typename U = container>
  static std::enable_if_t<!denc_traits<U>::featured>
  encode(const container& s, ceph::buffer::list::contiguous_appender& p) {
    // 对每个成员调用其自身的编码规则，不复制元组对象表示。
    ceph::for_each(s, [&p] (const auto& e) {
	denc(e, p);
      });
  }

  // 连续解码按声明顺序更新成员，此处没有向成员转发传入的特性位。
  static void decode(container& s, ceph::buffer::ptr::const_iterator& p,
		     uint64_t f = 0) {
    // 闭包只捕获游标，成员解码采用各自默认参数。
    ceph::for_each(s, [&p] (auto& e) {
	denc(e, p);
      });
  }

  // 所有成员都支持跨段时才启用链表入口。
  template<typename U = container>
  static std::enable_if_t<!denc_traits<U>::need_contiguous>
  decode(container& s, ceph::buffer::list::const_iterator& p, uint64_t f = 0) {
    // 共用原链游标，先前成员读取成功后位置已经前移。
    ceph::for_each(s, [&p] (auto& e) {
	denc(e, p);
      });
  }
};

namespace _denc {
  // 两种可选值共用存在标志及按需出现的单个负载。
  template<typename Optional, typename T>
  struct optional_base {
    // 由负载类型决定特性依赖和连续读取要求。
    using traits = denc_traits<T>;

    // 负载已具备编码支持，外层只增加存在标志。
    static constexpr bool supported = true;
    static constexpr bool featured = traits::featured;
    // 有值与无值的长度不同，估长须查看实际状态。
    static constexpr bool bounded = false;
    // 即使当前为空，入口选择仍依据负载类型的连续性要求。
    static constexpr bool need_contiguous = traits::need_contiguous;

    // 先为存在标志预留空间，再根据实际状态估算负载。
    static void bound_encode(const Optional& v, size_t& p, uint64_t f = 0) {
      p += sizeof(bool);
      // 只有已构造的值才贡献负载字节。
      if (v) {
        denc(*v, p, f);
      }
    }

    // 有头格式先写存在标志，再交给无头路径决定是否写值。
    static void encode(const Optional& v,
                       ceph::buffer::list::contiguous_appender& p,
                       uint64_t f = 0) {
      // 布尔标志为真时读端必须继续消费一个对象。
      denc((bool)v, p);
      // 只向内部负载传递协商特性。
      encode_nohead(v, p, f);
    }

    // 连续输入先读取标志，后续处理与外部提供标志的情况相同。
    static void decode(Optional& v, ceph::buffer::ptr::const_iterator& p,
                       uint64_t f = 0) {
      bool x;
      // 标志读取失败时尚未改动原可选值。
      denc(x, p, f);
      decode_nohead(x, v, p, f);
    }

    // 仅当负载本身支持分段时才能就地消费链游标。
    static void decode(Optional& v, ceph::buffer::list::const_iterator& p)
    requires (!need_contiguous)
    {
      bool x;
      // 从链中读出的布尔值决定是否有负载。
      denc(x, p);
      // 有值时先构造目标再解码，异常可能留下部分填充的对象。
      if (x) {
        v = T{};
        denc(*v, p);
        // 成功解码后立即返回，避免落入清空路径。
        return;
      }

      // 输入明确缺失时释放原来持有的值。
      v.reset();
    }

    // 外层已表示是否存在时只需写出负载。
    static void encode_nohead(const Optional& v,
                              ceph::buffer::list::contiguous_appender& p,
                              uint64_t f = 0) {
      // 无值时不写字节，存在时沿用负载自己的格式。
      if (v) {
        denc(*v, p, f);
      }
    }

    // 从调用方接收存在标志，无需再从输入读取。
    static void decode_nohead(bool present, Optional& v,
                              ceph::buffer::ptr::const_iterator& p,
                              uint64_t f = 0) {
      // 标志为真才构造默认对象并从当前位置解码。
      if (present) {
        v = T{};
        denc(*v, p, f);
        // 保留刚解出的值，退出前不执行重置。
        return;
      }

      // 标志为假时清掉旧值，游标保持不变。
      v.reset();
    }
  };
}

//
// boost::optional<T>
//
// 为可编码负载的 Boost 可选类型接入共用格式。
template<typename T>
struct denc_traits<
  boost::optional<T>,
  std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::optional_base<boost::optional<T>, T> {};

// 空值常量仅提供估长和写出，接收方按可选类型读取。
template<>
struct denc_traits<boost::none_t> {
  // 空值格式固定，与负载类型和协商特性均无关。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  static constexpr bool bounded = true;
  static constexpr bool need_contiguous = false;

  // 只为存在标志计长。
  static void bound_encode(const boost::none_t& v, size_t& p) {
    p += sizeof(bool);
  }

  // 写入假标志，后面不跟任何负载。
  static void encode(const boost::none_t& v,
		     ceph::buffer::list::contiguous_appender& p) {
    denc(false, p);
  }
};

//
// std::optional<T>
//
// 标准库可选值沿用同一存在标志和负载顺序。
template<typename T>
struct denc_traits<
  std::optional<T>,
  std::enable_if_t<denc_traits<T>::supported>>
  : public _denc::optional_base<std::optional<T>, T> {};

// 标准库空值常量可直接作为缺失字段写出。
template<>
struct denc_traits<std::nullopt_t> {
  // 缺失标记具有固定大小，无需协商参数。
  static constexpr bool supported = true;
  static constexpr bool featured = false;
  static constexpr bool bounded = true;
  static constexpr bool need_contiguous = false;

  // 估长与不含负载的可选值保持一致。
  static void bound_encode(const std::nullopt_t& v, size_t& p) {
    p += sizeof(bool);
  }

  // 只写表示不存在的布尔值，下一字节属于后续字段。
  static void encode(const std::nullopt_t& v,
		     ceph::buffer::list::contiguous_appender& p) {
    denc(false, p);
  }
};

// ----------------------------------------------------------------------
// class helpers

// Write denc_traits<> for a class that defines bound_encode/encode/decode
// methods.

// 普通类默认逐实例估长，声明后由特化转调类成员。
#define WRITE_CLASS_DENC(T) _DECLARE_CLASS_DENC(T, false)
// 仅当任一实例的估值可覆盖同类型其他实例时才声明统一上界。
#define WRITE_CLASS_DENC_BOUNDED(T) _DECLARE_CLASS_DENC(T, true)
// 根据是否已有链表解码入口确定连续性要求，三种操作分别转给类方法。
#define _DECLARE_CLASS_DENC(T, b)					\
  template<> struct denc_traits<T> {					\
    static constexpr bool supported = true;				\
    static constexpr bool featured = false;				\
    static constexpr bool bounded = b;					\
    static constexpr bool need_contiguous = !_denc::has_legacy_denc<T>::value;\
    static void bound_encode(const T& v, size_t& p, uint64_t f=0) {	\
      v.bound_encode(p);						\
    }									\
    static void encode(const T& v, ::ceph::buffer::list::contiguous_appender& p, \
		       uint64_t f=0) {					\
      v.encode(p);							\
    }									\
    static void decode(T& v, ::ceph::buffer::ptr::const_iterator& p, uint64_t f=0) { \
      v.decode(p);							\
    }									\
  };

// 依赖协商特性的类须在估长和写出时传入同一组特性。
#define WRITE_CLASS_DENC_FEATURED(T) _DECLARE_CLASS_DENC_FEATURED(T, false)
// 同一特性组合下可复用样本上界时使用这个变体。
#define WRITE_CLASS_DENC_FEATURED_BOUNDED(T) _DECLARE_CLASS_DENC_FEATURED(T, true)
// 将特性参数传入类的三个方法，解码入口缺省使用零。
#define _DECLARE_CLASS_DENC_FEATURED(T, b)				\
  template<> struct denc_traits<T> {					\
    static constexpr bool supported = true;				\
    static constexpr bool featured = true;				\
    static constexpr bool bounded = b;					\
    static constexpr bool need_contiguous = !_denc::has_legacy_denc<T>::value;\
    static void bound_encode(const T& v, size_t& p, uint64_t f) {	\
      v.bound_encode(p, f);						\
    }									\
    static void encode(const T& v, ::ceph::buffer::list::contiguous_appender& p, \
		       uint64_t f) {					\
      v.encode(p, f);							\
    }									\
    static void decode(T& v, ::ceph::buffer::ptr::const_iterator& p, uint64_t f=0) { \
      v.decode(p, f);							\
    }									\
  };

// ----------------------------------------------------------------------
// encoded_sizeof_wrapper

namespace ceph {

// 有统一上界且可默认构造时，无需业务实例即可估算空间。
template <typename T, typename traits=denc_traits<T>>
constexpr std::enable_if_t<traits::supported && traits::bounded, size_t>
encoded_sizeof_bounded() {
  size_t p = 0;
  // 以默认对象作样本，得到的是预留上界。
  traits::bound_encode(T(), p);
  return p;
}

// 按传入实例估算所需字节，要求存在无需显式特性位的估长入口。
template <typename T, typename traits=denc_traits<T>>
std::enable_if_t<traits::supported, size_t>
encoded_sizeof(const T &t) {
  size_t p = 0;
  // 从零开始累计，不包含目标链已有内容。
  traits::bound_encode(t, p);
  return p;
}

} // namespace ceph


// ----------------------------------------------------------------------
// encode/decode wrappers

// These glue the new-style denc world into old-style calls to encode
// and decode by calling into denc_traits<> methods (when present).

namespace ceph {
// 让普通编码接口接入先估长再写入的路径，忽略兼容签名中的特性参数。
template<typename T, typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported && !traits::featured> encode(
  const T& o,
  ceph::buffer::list& bl,
  uint64_t features_unused=0)
{
  size_t len = 0;
  // 先取得本对象的上界，预留后不再对每个字段单独扩容。
  traits::bound_encode(o, len);
  // 取得写入器，离开作用域时按实际推进量更新链长。
  auto a = bl.get_contiguous_appender(len);
  // 按特化规则写入，估算多出的空间不会计作负载。
  traits::encode(o, a);
}

// 协商格式要求调用者显式提供特性位。
template<typename T, typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported && traits::featured> encode(
  const T& o, ::ceph::buffer::list& bl,
  uint64_t features)
{
  size_t len = 0;
  // 两遍使用相同特性，避免写入额外字段时超过预留范围。
  traits::bound_encode(o, len, features);
  // 为本次协商出的格式预留空间，再按该格式写出。
  auto a = bl.get_contiguous_appender(len);
  traits::encode(o, a, features);
}

// 可分段解码的类型仍会按剩余量和底层分配选择读取方式。
template<typename T,
	 typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported && !traits::need_contiguous> decode(
  T& o,
  ::ceph::buffer::list::const_iterator& p)
{
  // 已在链尾时无法取得当前节点，直接报告输入不足。
  if (p.end())
    throw ::ceph::buffer::end_of_buffer();
  const auto& bl = p.get_bl();
  // 剩余字节覆盖当前对象及其后所有字段，尚不知道对象实际长度。
  const auto remaining = bl.length() - p.get_off();
  // it is expensive to rebuild a contigous buffer and drop it, so avoid this.
  // 当前段和末段分属不同分配且剩余超过一页时才直接从链中读。
  if (!p.is_pointing_same_raw(bl.back()) && remaining > CEPH_PAGE_SIZE) {
    // 此路径直接推进原游标，解析失败可能已消费部分输入。
    traits::decode(o, p);
  } else {
    // ensure we get a contigous buffer... until the end of the
    // ceph::buffer::list.  we don't really know how much we'll need here,
    // unfortunately.  hopefully it is already contiguous and we're just
    // bumping the raw ref and initializing the ptr tmp fields.
    // 其余情况先构造连续视图，同属一个底层分配也不保证只有一段。
    ceph::buffer::ptr tmp;
    // 用副本取得剩余区间，避免预取时一并消费后续对象。
    auto t = p;
    // 当前片段放不下全部余量时仍会分配并复制。
    t.copy_shallow(remaining, tmp);
    auto cp = std::cbegin(tmp);
    // 连续游标解析失败时原游标未推进，但目标对象可能已经改变。
    traits::decode(o, cp);
    // 成功后只提交本对象实际消耗的字节。
    p += cp.get_offset();
  }
}

// 要求连续输入的类型不使用大于一页时直接跨段读取的分支。
template<typename T,
	 typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported && traits::need_contiguous> decode(
  T& o,
  ceph::buffer::list::const_iterator& p)
{
  // 链尾没有可用输入，在准备临时视图前抛出异常。
  if (p.end())
    throw ceph::buffer::end_of_buffer();
  // ensure we get a contigous buffer... until the end of the
  // ceph::buffer::list.  we don't really know how much we'll need here,
  // unfortunately.  hopefully it is already contiguous and we're just
  // bumping the raw ref and initializing the ptr tmp fields.
  // 临时视图负责在解析期间持有共享或新分配的数据。
  ceph::buffer::ptr tmp;
  auto t = p;
  // 尚不知对象边界，先从副本取到整个链尾。
  t.copy_shallow(p.get_bl().length() - p.get_off(), tmp);
  auto cp = std::cbegin(tmp);
  // 解析使用局部位置，只有正常返回才更新外层位置。
  traits::decode(o, cp);
  // 后续字段仍从实际解析终点开始读取。
  p += cp.get_offset();
}

// nohead variants
// 无头写出用于外层已经携带长度或个数的协议。
template<typename T, typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported &&
			!traits::featured> encode_nohead(
  const T& o,
  ceph::buffer::list& bl)
{
  size_t len = 0;
  // 借用含头格式的上界预留，可能比实际所需略大。
  traits::bound_encode(o, len);
  auto a = bl.get_contiguous_appender(len);
  // 只写负载，写入器析构时按实际写入量结算。
  traits::encode_nohead(o, a);
}

// 无头读取以外部给定数量为准，单位由目标类型决定。
template<typename T, typename traits=denc_traits<T>>
inline std::enable_if_t<traits::supported && !traits::featured> decode_nohead(
  size_t num,
  T& o,
  ceph::buffer::list::const_iterator& p)
{
  // 数量为零时直接返回，既不检查链尾也不清空旧目标。
  if (!num)
    return;
  // 非零请求在链尾立即失败。
  if (p.end())
    throw ceph::buffer::end_of_buffer();
  // 必须连续时先在游标副本上准备临时区间。
  if constexpr (traits::need_contiguous) {
    ceph::buffer::ptr tmp;
    auto t = p;
    // 有统一上界时按单元素估值乘以数量取数，要求输入实际有这么多字节。
    if constexpr (denc_traits<typename T::value_type>::bounded) {
      size_t element_size = 0;
      typename T::value_type v;
      // 用样本取得单项上界，样本的值不应影响此上界。
      denc_traits<typename T::value_type>::bound_encode(v, element_size);
      // 当前段容纳不了估算范围时会复制，范围过大可能提前触发边界异常。
      t.copy_shallow(num * element_size, tmp);
    } else {
      // 变长元素无法从数量推算终点，只能先取得全部剩余数据。
      t.copy_shallow(p.get_bl().length() - p.get_off(), tmp);
    }
    // 连续游标独立记录真正消费的字节量。
    auto cp = std::cbegin(tmp);
    // 传入的数量直接控制读取，不再从流中取头。
    traits::decode_nohead(num, o, cp);
    // 只有成功返回后才同步原游标。
    p += cp.get_offset();
  } else {
    // 支持分段时直接操作原位置，失败不会统一回滚。
    traits::decode_nohead(num, o, p);
  }
}
}


// ----------------------------------------------------------------
// DENC

// These are some class methods we need to do the version and length
// wrappers for DENC_{START,FINISH} for inter-version
// interoperability.

// 将本地版本、输入版本和对端最低要求一并带入格式异常。
[[maybe_unused]] static void denc_compat_throw(
  const char* _pretty_function_, uint8_t code_v,
  uint8_t struct_v, uint8_t struct_compat) {
  throw ::ceph::buffer::malformed_input("Decoder at '" + std::string(_pretty_function_) +
    "' v=" + std::to_string(code_v)+ " cannot decode v=" + std::to_string(struct_v) +
    " minimal_decoder=" + std::to_string(struct_compat));
}

namespace ceph::denc_detail {

// Fixed size of the DENC wrapper header written by DENC_START:
// 版本头固定六字节，负载长度不包含这六字节。
inline constexpr auto struct_header_len() noexcept
{
  return    sizeof(__u8)      // 1 byte: encoded struct version
          + sizeof(__u8)      // 1 byte: oldest decoder version accepted
          + sizeof(uint32_t); // 4 bytes: payload length following header
}

// Bound-size pass: account for the fixed DENC header without writing it:
// The unused parameters are an artifact of the DENC_HELPERS macros.
// 估长阶段只加一次版本头，字段长度由随后各次调用累加。
inline void start(size_t& p, __u8 *, __u8 *, char **, uint32_t *)
{
  p += struct_header_len();
}

// Bound-size pass: all body sizing already happened, so nothing is patched:
// 估长结束无需回填，也不能再累计一次头部。
inline void finish(size_t&, char **, uint32_t *) {}

// Encode pass: write version/compat and reserve space for payload length:
// 写出版本信息并保存长度回填地址与外接数据基线。
inline void start(::ceph::buffer::list::contiguous_appender& p,
		  __u8 *struct_v, __u8 *struct_compat,
		  char **len_pos, uint32_t *start_oob_off)
{
  // 先写当前格式版本，再写能理解此格式的最低解码版本。
  ::denc(*struct_v, p);
  ::denc(*struct_compat, p);
  // 跳过四字节长度槽，等全部字段写完才知道实际负载量。
  *len_pos = p.get_pos_add(sizeof(uint32_t));
  // 保存进入本结构时已有的外接长度，防止嵌套结构重复计数。
  *start_oob_off = p.get_out_of_band_offset();
}

// Encode pass: patch the reserved length, including out-of-band bytes:
// 编码结束时同时统计直接写入和共享挂接的字节。
inline void finish(::ceph::buffer::list::contiguous_appender& p,
		   char **len_pos, uint32_t *start_oob_off)
{
  // 回填值使用四字节小端表示，负载长度须能在该宽度内表示。
  ceph_le32 struct_len;
  // 从指针差中扣除长度槽，再加本结构新增的外接字节。
  struct_len = p.get_pos() - *len_pos - sizeof(uint32_t) +
    p.get_out_of_band_offset() - *start_oob_off;
  // 原位写回长度，不推进当前写入位置。
  std::memcpy(*len_pos, &struct_len, sizeof(struct_len));
}

// Decode pass: read and validate the header before decoding body fields:
// 解码先核对最低版本要求，再记录负载长度与起点。
inline void start(::ceph::buffer::ptr::const_iterator& p,
		  __u8 *struct_v, __u8 *struct_compat,
		  char **start_pos, uint32_t *struct_len,
		  const char *func)
{
  // 输入版本会覆盖版本变量，先保留本地解码器支持的版本。
  const auto code_v = *struct_v;
  // 依次读实际格式版本和最低兼容版本，二者用途不同。
  ::denc(*struct_v, p);
  ::denc(*struct_compat, p);
  // 只有最低要求超过本地能力才拒绝，更高的格式版本本身可以兼容。
  if (unlikely(code_v < *struct_compat)) {
    // 此时已读两个版本字节，尚未消费长度字段。
    ::denc_compat_throw(func, code_v, *struct_v, *struct_compat);
  }
  // 读取负载长度后以当前地址为起点，末界在结束阶段核对。
  ::denc(*struct_len, p);
  *start_pos = const_cast<char *>(p.get_pos());
}

// Decode pass: reject overread and skip unread fields from newer encoders:
// 已知字段读完后，将实际位置与头部声明的结构边界比较。
inline void finish(::ceph::buffer::ptr::const_iterator& p,
		   char **start_pos, uint32_t *struct_len,
		   const char *func)
{
  // 保存当前位置并按负载起点计算期望的下一对象位置。
  const auto pos = p.get_pos();
  const auto end = *start_pos + *struct_len;
  // 已超出声明范围表示字段布局与长度冲突，不能向后退回掩盖错误。
  if (pos > end) {
    throw ::ceph::buffer::malformed_input(func);
  }
  // 旧读端可跳过未识别的尾部字段，恰好读完则无需移动。
  if (pos < end) {
    // 跳过时仍经过游标边界检查，实际输入过短会抛出异常。
    p += end - pos;
  }
}

} // namespace ceph::denc_detail

// compile-time  checker for struct_v to detect mismatch of declared
// decoder version with actually implemented blocks like "struct_v < 100".
// it addresses the common problem of forgetting to bump the version up
// in decoder's `DECODE_START` (or `DENC_START`) when adding a new
// schema revision.
// 用声明的最高版本约束字段判断中的比较常量。
template <__u8 MaxV>
struct StructVChecker
{
  // 将参与版本比较的字面量包装成编译期可检查的值。
  struct CheckingWrapper {
    consteval CheckingWrapper(__u8 c) : c(c) {
      // 阈值超过声明版本时在编译期指出可能遗漏的版本更新。
      consteval_assert(
        c <= MaxV,
	"checking against higher version than declared in DECODE_START");
    }
    // 保存已通过检查的比较阈值。
    __u8 c;
  };
  // we want the implicit conversion to take place but with lower
  // rank than the CheckingWrapper-conversion during struct_v cmps.
  // 需要普通整数的场合可取得实际版本字节。
  template<class T=void> operator __u8() {
    return v;
  }
  // need the wrapper as the operator cannot be consteval; otherwise
  // it couldn't have accessed the non-constexpr `v`.
  // 顺序比较先检查常量上界，再与当前版本比较。
  auto operator<=>(CheckingWrapper c) {
    return v <=> c.c;
  }
  // 相等判断也经由受检查的阈值类型。
  auto operator==(CheckingWrapper c) {
    return v == c.c;
  }
  // 不等判断保留相同的编译期限制。
  auto operator!=(CheckingWrapper c) {
    return v != c.c;
  }
  // 编码时保存声明版本，解码开始后保存读到的版本。
  __u8 v;
};

// 按计数器、写入器和读游标生成三套起止入口，共用前面的版本头实现。
#define DENC_HELPERS							\
  /* bound_encode */							\
  static void _denc_start(size_t& p,					\
			  __u8 *struct_v,				\
			  __u8 *struct_compat,				\
			  char **len_pos, uint32_t *start_oob_off) {	\
    ::ceph::denc_detail::start(p, struct_v, struct_compat, len_pos,	\
			       start_oob_off);				\
  }									\
  static void _denc_finish(size_t& p,					\
			   char **len_pos, uint32_t *start_oob_off) {	\
    ::ceph::denc_detail::finish(p, len_pos, start_oob_off);		\
  }									\
  /* encode */								\
  static void _denc_start(::ceph::buffer::list::contiguous_appender& p,	\
			  __u8 *struct_v,				\
			  __u8 *struct_compat,				\
			  char **len_pos,				\
			  uint32_t *start_oob_off) {			\
    ::ceph::denc_detail::start(p, struct_v, struct_compat, len_pos,	\
			       start_oob_off);				\
  }									\
  static void _denc_finish(::ceph::buffer::list::contiguous_appender& p, \
			   char **len_pos,				\
			   uint32_t *start_oob_off) {			\
    ::ceph::denc_detail::finish(p, len_pos, start_oob_off);		\
  }									\
  /* decode */								\
  static void _denc_start(::ceph::buffer::ptr::const_iterator& p,	\
			  __u8 *struct_v,				\
			  __u8 *struct_compat,				\
			  char **start_pos,				\
			  uint32_t *struct_len) {			\
    ::ceph::denc_detail::start(p, struct_v, struct_compat, start_pos,	\
			       struct_len, __PRETTY_FUNCTION__);		\
  }									\
  static void _denc_finish(::ceph::buffer::ptr::const_iterator& p,	\
			   char **start_pos,				\
			   uint32_t *struct_len) {			\
    ::ceph::denc_detail::finish(p, start_pos, struct_len,		\
				__PRETTY_FUNCTION__);			\
  }

// Helpers for versioning the encoding.  These correspond to the
// {ENCODE,DECODE}_{START,FINISH} macros.

// DENC_START interface suggests it is checking compatibility,
// but the feature was unimplemented until SQUID.
// FIXME @Adam Kupczyk to review ^
// Due to -2 compatibility rule we cannot bump up compat until U____ release.
// SQUID=19 T____=20 U____=21

// 开始结构时保留版本比较检查，并在指定发行版之前约束兼容版本为一。
#define DENC_START(_v, compat, p)					\
  StructVChecker<_v> struct_v{_v};					\
  __u8 struct_compat = compat;						\
  char *_denc_pchar;							\
  uint32_t _denc_u32;							\
  static_assert(CEPH_RELEASE >= (CEPH_RELEASE_SQUID /*19*/ + 2) || compat == 1);	\
  _denc_start(p, &struct_v.v, &struct_compat, &_denc_pchar, &_denc_u32);	\
  do {

// the variant for seldom-used cases when we manually select encoding version
// 直接使用版本字节，省略比较常量检查，仍有发行版限制和读端兼容核对。
#define DENC_START_UNCHECKED(_v, compat, p)				\
  __u8 struct_v = _v; 							\
  __u8 struct_compat = compat;						\
  char *_denc_pchar;							\
  uint32_t _denc_u32;							\
  static_assert(CEPH_RELEASE >= (CEPH_RELEASE_SQUID /*19*/ + 2) || compat == 1);	\
  _denc_start(p, &struct_v, &struct_compat, &_denc_pchar, &_denc_u32);	\
  do {

// For the only type that is with compat 2: unittest.
// 兼容版本为二的既有格式使用独立的发行版约束。
#define DENC_START_COMPAT_2(_v, compat, p)				\
  StructVChecker<_v> struct_v{_v};					\
  __u8 struct_compat = compat;						\
  char *_denc_pchar;							\
  uint32_t _denc_u32;							\
  static_assert(CEPH_RELEASE >= (CEPH_RELEASE_SQUID /*19*/ + 2) || compat == 2);	\
  _denc_start(p, &struct_v.v, &struct_compat, &_denc_pchar, &_denc_u32);	\
  do {

// This variant is unsafe, because older versions will not even catch incompatibility.
// The ability to decode must be verified by other means,
// 跳过发行版静态约束，当前读端仍会调用通用的版本头检查。
#define DENC_START_UNSAFE(v, compat, p)				\
  __u8 struct_v = v;							\
  __u8 struct_compat = compat;						\
  char *_denc_pchar;							\
  uint32_t _denc_u32;							\
  _denc_start(p, &struct_v, &struct_compat, &_denc_pchar, &_denc_u32);	\
  do {

// For osd_reqid_t which cannot be upgraded at all.
// We used it to communicate with clients and now we cannot safely upgrade.
// 请求标识的最低兼容版本固定为二，不随发行版放宽。
#define DENC_START_OSD_REQID(_v, compat, p)				\
  StructVChecker<_v> struct_v{_v};					\
  __u8 struct_compat = compat;						\
  char *_denc_pchar;							\
  uint32_t _denc_u32;							\
  static_assert(compat == 2, "osd_reqid_t cannot be upgraded");		\
  _denc_start(p, &struct_v.v, &struct_compat, &_denc_pchar, &_denc_u32);	\
  do {

// 结束字段块后按游标类型执行空操作、长度回填或边界核验。
#define DENC_FINISH(p)							\
  } while (false);							\
  _denc_finish(p, &_denc_pchar, &_denc_u32);

// ----------------------------------------------------------------------

// Helpers for writing a unified bound_encode/encode/decode
// implementation that won't screw up buffer size estimations.

// 让估长、编码和解码共用一份字段顺序，由第二个参数类型选择操作。
#define DENC(Type, v, p)						\
  DENC_HELPERS								\
  void bound_encode(size_t& p) const {					\
    _denc_friend(*this, p);						\
  }									\
  void encode(::ceph::buffer::list::contiguous_appender& p) const {	\
    DENC_DUMP_PRE(Type);						\
    _denc_friend(*this, p);						\
  }									\
  void decode(::ceph::buffer::ptr::const_iterator& p) {			\
    _denc_friend(*this, p);						\
  }									\
  template<typename T, typename P>					\
  friend std::enable_if_t<std::is_same_v<T, Type> ||			\
			  std::is_same_v<T, const Type>>		\
  _denc_friend(T& v, P& p)

// 带特性版本将协商位传入共用字段逻辑，读端未指定时使用零。
#define DENC_FEATURED(Type, v, p, f)					\
  DENC_HELPERS								\
  void bound_encode(size_t& p, uint64_t f) const {			\
    _denc_friend(*this, p, f);						\
  }									\
  void encode(::ceph::buffer::list::contiguous_appender& p, uint64_t f) const { \
    DENC_DUMP_PRE(Type);						\
    _denc_friend(*this, p, f);						\
  }									\
  void decode(::ceph::buffer::ptr::const_iterator& p, uint64_t f=0) {	\
    _denc_friend(*this, p, f);						\
  }									\
  template<typename T, typename P>					\
  friend std::enable_if_t<std::is_same_v<T, Type> ||			\
			  std::is_same_v<T, const Type>>			\
  _denc_friend(T& v, P& p, uint64_t f)

#endif
