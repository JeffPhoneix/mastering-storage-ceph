// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <initializer_list>
#include <iterator>
#include <string>

#include <boost/container/flat_set.hpp>
#include <boost/container/flat_map.hpp>

#include "include/encoding.h"
#include "include/rados/cls_traits.hpp"

namespace cls::sem_set {
using namespace std::literals;

// 三个写方法都按解码后的不同键数限批，RGW 也用它作为默认分批大小。
inline constexpr auto max_keys = 1'000u;

namespace buffer = ceph::buffer;

// 递增请求只传逻辑键，每个键的增量固定为一。
struct increment {
  // 有序集合将重复键合并，服务端遍历时每个键只加一次。
  boost::container::flat_set<std::string> keys;

  // 服务端先构造空请求，再从类调用输入填入键集。
  increment() = default;

  // 单键调用也封装成集合，与批量调用使用相同的编码。
  increment(std::string s)
    : keys({std::move(s)}) {}

  // 接收调用方已经去重的整批键。
  increment(decltype(keys) s)
    : keys(std::move(s)) {}

  // 从半开区间收集可转换为字符串的元素，由集合完成去重。
  template<std::input_iterator I>
  increment(I begin, I end)
    requires std::is_convertible_v<typename std::iterator_traits<I>::value_type,
				   std::string>
    : keys(begin, end) {}

  // 把递增请求写入供写操作调用对象类的输入缓冲区。
  void encode(buffer::list& bl) const {
    // 当前格式版本和最低兼容版本都是一，载荷只有键集。
    ENCODE_START(1, 1, bl);
    encode(keys, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按相同版本读取请求，键数限制在解码后检查。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 恢复不带 OMAP 前缀的逻辑键，由服务端统一补前缀。
    decode(keys, bl);
    DECODE_FINISH(bl);
  }
};
// 为递增请求提供通用编码和解码入口。
WRITE_CLASS_ENCODER(increment);

// 扣减请求给整批键指定同一个最小扣减间隔。
struct decrement {
  // 每个不同键最多扣减一次，是否跳过取决于各自的历史时间。
  boost::container::flat_set<std::string> keys;
  // 以纳秒为单位的时长，零表示无需等待，服务端仍会检查时钟回退。
  ceph::timespan grace;

  // 供服务端解码使用，宽限期要从输入读取，不能假定为零。
  decrement() = default;

  // 单键扣减省略宽限期时允许立即再次扣减。
  decrement(std::string s, ceph::timespan grace = 0ns)
    : keys({std::move(s)}), grace(grace) {}

  // 接收整批键和对应时长，RGW 恢复时会显式传入宽限期。
  decrement(decltype(keys) s, ceph::timespan grace = 0ns)
    : keys(std::move(s)), grace(grace) {}

  // 从可转换为字符串的输入区间构造键集，所有键沿用同一时长。
  template<std::input_iterator I>
  decrement(I begin, I end, ceph::timespan grace = 0ns)
    requires std::is_convertible_v<typename std::iterator_traits<I>::value_type,
				   std::string>
    : keys(begin, end), grace(grace) {}

  // 编码扣减参数，让服务端用本地时间判断是否可以扣减。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 协议先写键集，再写相对时长，调用方无需传入绝对时间点。
    encode(keys, bl);
    encode(grace, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序还原这批键及其共同的扣减条件。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keys, bl);
    // 即使宽限期为零，版本一的请求也要包含这个字段。
    decode(grace, bl);
    DECODE_FINISH(bl);
  }
};
// 让客户端与对象类共用扣减请求的序列化实现。
WRITE_CLASS_ENCODER(decrement);

// 重置请求为指定键提供绝对计数，服务端直接覆盖旧状态。
struct reset {
  // 每个逻辑键只对应一个目标值，零也表示写入一条记录。
  std::unordered_map<std::string, std::uint64_t> keys;

  // 服务端用空映射接收请求中解出的键值对。
  reset() = default;

  // 单键构造允许省略计数，此时写零，键仍可被列举。
  reset(std::string s, uint64_t val = 0)
    : keys({{std::move(s), val}}) {}

  // 批量构造保留每个键各自的目标值。
  reset(decltype(keys) s)
    : keys(std::move(s)) {}

  // 这里要求元素可转成字符串，映射构造还要求区间元素能构造键值对。
  template<std::input_iterator I>
  reset(I begin, I end)
    requires std::is_convertible_v<typename I::value_type, std::string>
    : keys(begin, end) {}

  // 按版本一封装重置映射，扣减时间由服务端重新初始化。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 将键与目标值成对传输，接收方无需依赖遍历次序。
    encode(keys, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复待覆盖的映射，服务端随后按键数检查批次大小。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keys, bl);
    DECODE_FINISH(bl);
  }
};
// 将重置请求接入类调用使用的通用编解码接口。
WRITE_CLASS_ENCODER(reset);

// 列举请求描述一页的读取范围，服务端可分多次读取 OMAP。
struct list_op {
  // 本页最多返回的键值对数，零条请求会保留输入游标。
  std::uint64_t count;
  // 第一页传空串，续页传上次返回的逻辑末键，扫描边界由服务端拼接。
  std::string cursor;

  // 把本页限制和起始位置编码到只读类调用的输入中。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 版本一先传条数再传游标，首屏也要编码空字符串。
    encode(count, bl);
    encode(cursor, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端解出本页预算和续读位置后才开始扫描。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(count, bl);
    decode(cursor, bl);
    DECODE_FINISH(bl);
  }
};
// 供读操作封装和对象类解析同一份分页请求。
WRITE_CLASS_ENCODER(list_op);

// 列举响应同时携带本页计数和下次读取所需的游标。
struct list_ret {
  // 按去掉存储前缀的键排序，只公开计数，省略上次扣减时间。
  boost::container::flat_map<std::string, std::uint64_t> kvs;
  // 正常扫描到末尾时置空，仍有后续数据时保存本页末键。
  std::string cursor;

  // 服务端从空页累积各批记录，客户端也用空结果接收解码数据。
  list_ret() = default;

  // 服务端把整页编码到类调用输出，状态码另行返回。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写本页键值对，再写续读位置，空页也保留这两个字段。
    encode(kvs, bl);
    encode(cursor, bl);
    ENCODE_FINISH(bl);
  }

  // neorados 在读操作回调中解出本页，再向调用方交付数据和游标。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(kvs, bl);
    // 取出服务端给出的续读标记，不能只按本页条数推断是否结束。
    decode(cursor, bl);
    DECODE_FINISH(bl);
  }
};
// 让服务端输出和客户端回调共用分页响应格式。
WRITE_CLASS_ENCODER(list_ret);

// 对象类加载注册与客户端调用使用同一个类名。
inline constexpr auto CLASS = "sem_set";
// 递增入口接收键集。
inline constexpr auto INCREMENT = "increment";
// 扣减入口额外接收宽限期。
inline constexpr auto DECREMENT = "decrement";
// 重置入口接收键到计数的映射。
inline constexpr auto RESET = "reset";
// 列举入口返回编码后的结果页。
inline constexpr auto LIST = "list";

// 用类标识把以下方法描述绑定到同一个对象类。
struct ClassId {
  // 注册器和客户端都通过此成员取得协议类名。
  static constexpr auto name = CLASS;
};
namespace method {
// 递增要先查旧计数再写回，因此声明读写权限。
constexpr auto increment = ClsMethod<RdWrTag, ClassId>(INCREMENT);
// 扣减要读取时间并可能覆盖或删除记录。
constexpr auto decrement = ClsMethod<RdWrTag, ClassId>(DECREMENT);
// 重置同样注册为读写方法，当前实现直接覆盖记录。
constexpr auto reset = ClsMethod<RdWrTag, ClassId>(RESET);
// 列举仅声明读权限，可由 neorados 的只读操作调用。
constexpr auto list = ClsMethod<RdTag, ClassId>(LIST);
}

} // namespace cls::sem_set
