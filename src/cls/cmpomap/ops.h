// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include "types.h"
#include "include/encoding.h"
#include "include/rados/cls_traits.hpp"

namespace cls::cmpomap {

// 只读检查请求要求所有参与比较的键同时满足条件。
struct cmp_vals_op {
  // 决定把缓冲区当作字节串还是无符号整数。
  Mode mode;
  // 整批键共用的判断关系，输入值在左。
  Op comparison;
  // 待检查的键和各自的输入值，空表没有需要满足的条件。
  ComparisonMap values;
  // 仅在键不存在时替代右值，未提供则缺键会使检查失败。
  std::optional<ceph::bufferlist> default_value;
};

// 编码全键检查的入参，当前布局不随特性掩码 f 改变。
inline void encode(const cmp_vals_op& o, ceph::bufferlist& bl, uint64_t f=0)
{
  // 结构版本和最低兼容版本均为 1，预留正文长度。
  ENCODE_START(1, 1, bl);
  // 先写操作数类型，再写比较关系。
  encode(o.mode, bl);
  encode(o.comparison, bl);
  // 写入键表后再写可选值，接收端据此区分缺省和显式空值。
  encode(o.values, bl);
  encode(o.default_value, bl);
  // 回填本结构的正文字节数，供解码端定位边界。
  ENCODE_FINISH(bl);
}

// 从当前位置恢复检查条件，缓冲区异常交给类方法转换为参数错误。
inline void decode(cmp_vals_op& o, ceph::bufferlist::const_iterator& bl)
{
  // 检查版本兼容性并确定本次请求的结束位置。
  DECODE_START(1, bl);
  // 按发送顺序读出模式和关系，枚举是否可用留到实际比较时判断。
  decode(o.mode, bl);
  decode(o.comparison, bl);
  // 恢复每个键的左值以及缺键共用的右值。
  decode(o.values, bl);
  decode(o.default_value, bl);
  // 检查是否越界并跳过兼容版本中尚未读取的尾部。
  DECODE_FINISH(bl);
}

// 条件写请求沿用检查字段，命中的输入值会直接成为新值。
struct cmp_set_vals_op {
  // 只影响比较方式，写回时保留输入缓冲区的原始内容。
  Mode mode;
  // 判断候选值与旧值之间应满足的关系。
  Op comparison;
  // 每个键只发送一份值，同时用于比较和更新。
  ComparisonMap values;
  // 缺键时的比较基准，未提供时禁止插入缺失键。
  std::optional<ceph::bufferlist> default_value;
};

// 把条件更新编码为独立的版本化请求，方法名由外层类调用携带。
inline void encode(const cmp_set_vals_op& o, ceph::bufferlist& bl, uint64_t f=0)
{
  // 以版本 1 开始记录更新条件的长度。
  ENCODE_START(1, 1, bl);
  // 先给出全批候选值共用的解释方式和比较关系。
  encode(o.mode, bl);
  encode(o.comparison, bl);
  // 依次写候选键值和缺键基准，无需额外编码写入列表。
  encode(o.values, bl);
  encode(o.default_value, bl);
  // 用实际编码长度标记更新请求的边界。
  ENCODE_FINISH(bl);
}

// 恢复条件写参数，解码完成后服务端才会查询现有键。
inline void decode(cmp_set_vals_op& o, ceph::bufferlist::const_iterator& bl)
{
  // 按版本 1 的兼容要求打开请求体。
  DECODE_START(1, bl);
  // 先取出筛选规则，再读受该规则约束的候选值。
  decode(o.mode, bl);
  decode(o.comparison, bl);
  decode(o.values, bl);
  // 读取可选基准的存在标志及其可能携带的值。
  decode(o.default_value, bl);
  // 将迭代器推进到本结构末尾，读取越界则报错。
  DECODE_FINISH(bl);
}

// 条件删除只检查已有键，协议中没有缺键替代值。
struct cmp_rm_keys_op {
  // 指定比较删除条件时使用的值类型。
  Mode mode;
  // 决定输入与已有值满足何种关系才能删除。
  Op comparison;
  // 键标识删除目标，缓冲区只提供左操作数。
  ComparisonMap values;
};

// 序列化条件删除请求，最后一个字段就是键表。
inline void encode(const cmp_rm_keys_op& o, ceph::bufferlist& bl, uint64_t f=0)
{
  // 为删除参数单独记录版本和长度。
  ENCODE_START(1, 1, bl);
  // 先写共享的比较规则，避免逐键重复传输。
  encode(o.mode, bl);
  encode(o.comparison, bl);
  // 写完目标键和输入值即可封闭请求体。
  encode(o.values, bl);
  ENCODE_FINISH(bl);
}

// 按删除方法的布局解码，不尝试读取可选默认值。
inline void decode(cmp_rm_keys_op& o, ceph::bufferlist::const_iterator& bl)
{
  // 校验删除请求能否由版本 1 的解码器读取。
  DECODE_START(1, bl);
  // 恢复比较规则及其作用的目标键表。
  decode(o.mode, bl);
  decode(o.comparison, bl);
  decode(o.values, bl);
  // 核对已读长度并越过兼容扩展字段。
  DECODE_FINISH(bl);
}

// 用同一个类型把客户端调用和服务端注册绑定到同一对象类。
struct ClassId {
  // 线上类名须与服务端 CLS_NAME 声明一致。
  static constexpr auto name = "cmpomap";
};
// 方法描述符同时提供远端方法名和注册所需的读写标记。
namespace method {
// 纯比较只读，可放进读操作，也可作为写操作的前置检查。
constexpr auto cmp_vals = ClsMethod<RdTag, ClassId>("cmp_vals");
// 条件更新先查旧值再写入，需要同时声明读写权限。
constexpr auto cmp_set_vals = ClsMethod<RdWrTag, ClassId>("cmp_set_vals");
// 删除前也要读值，即使最终没有命中仍按读写方法注册。
constexpr auto cmp_rm_keys = ClsMethod<RdWrTag, ClassId>("cmp_rm_keys");
}

} // namespace cls::cmpomap
