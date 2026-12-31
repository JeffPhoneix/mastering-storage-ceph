// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank <info@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "HitSet.h"
#include "ExplicitHashHitSet.h"
#include "ExplicitObjectHitSet.h"
#include "BloomHitSet.h"
#include "common/Formatter.h"

using std::ostream;
using std::list;
using ceph::Formatter;

// -- HitSet --

// 用已选定的池参数创建尚未封存的活动窗口。
HitSet::HitSet(const HitSet::Params& params)
  : sealed(false)
{
  // 类型由参数实现报告，向下转换依赖它与实际派生类一致。
  switch (params.get_type()) {
  case TYPE_BLOOM:
    {
      // 取出本窗已调整的容量、误报率和种子。
      BloomHitSet::Params *p =
	static_cast<BloomHitSet::Params*>(params.impl.get());
      // 构造时即初始化位表，后续不再依赖参数对象。
      impl.reset(new BloomHitSet(p));
    }
    break;

  case TYPE_EXPLICIT_HASH:
    // 哈希模式从空的整数键集合开始记录。
    impl.reset(new ExplicitHashHitSet(static_cast<ExplicitHashHitSet::Params*>(params.impl.get())));
    break;

  case TYPE_EXPLICIT_OBJECT:
    // 对象模式保留完整标识，以区分哈希相同的访问。
    impl.reset(new ExplicitObjectHitSet(static_cast<ExplicitObjectHitSet::Params*>(params.impl.get())));
    break;

  default:
    // 禁用类型应在主 PG 设置阶段排除，传到这里会走断言分支。
    assert (0 == "unknown HitSet type");
  }
}

// 编码一个可独立识别实现类型的窗口。
void HitSet::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  // 先保存封存状态，读回时无需再执行封存动作。
  encode(sealed, bl);
  // 非空窗口必须先写单字节标签，接收端才能选择载荷解码器。
  if (impl) {
    encode((__u8)impl->get_type(), bl);
    // 具体实现只追加自己的计数和成员表示。
    impl->encode(bl);
  } else {
    // 空容器写入空类型后已无实现载荷。
    encode((__u8)TYPE_NONE, bl);
  }
  ENCODE_FINISH(bl);
}

// 按归档内的类型替换当前实现，解码错误向调用方传播。
void HitSet::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(1, bl);
  // 封存位先于载荷恢复，后续失败不会自动回滚此字段。
  decode(sealed, bl);
  __u8 type;
  // 读取单字节编号后再分配对应的空实现。
  decode(type, bl);
  switch ((impl_type_t)type) {
  case TYPE_EXPLICIT_HASH:
    // 后续载荷是累计次数和哈希值集合。
    impl.reset(new ExplicitHashHitSet);
    break;
  case TYPE_EXPLICIT_OBJECT:
    // 后续集合元素要按完整对象标识读取。
    impl.reset(new ExplicitObjectHitSet);
    break;
  case TYPE_BLOOM:
    // 空过滤器将从载荷取得位表，无需重新估算容量。
    impl.reset(new BloomHitSet);
    break;
  case TYPE_NONE:
    // 显式清除旧实现，避免空归档沿用上次的命中记录。
    impl.reset(NULL);
    break;
  default:
    // 未知类型无法确定载荷布局，立即报告输入格式错误。
    throw ceph::buffer::malformed_input("unrecognized HitMap type");
  }
  // 只有非空类型还需读取具体集合。
  if (impl)
    impl->decode(bl);
  // 核对外层长度并移到本窗口编码的末尾。
  DECODE_FINISH(bl);
}

void HitSet::dump(Formatter *f) const
{
  f->dump_string("type", get_type_name());
  f->dump_string("sealed", sealed ? "yes" : "no");
  if (impl)
    impl->dump(f);
}

list<HitSet> HitSet::generate_test_instances()
{
  list<HitSet> o;
  o.emplace_back();
  o.push_back(HitSet(new BloomHitSet(10, .1, 1)));
  o.back().insert(hobject_t());
  o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
  o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
  o.push_back(HitSet(new ExplicitHashHitSet));
  o.back().insert(hobject_t());
  o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
  o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
  o.push_back(HitSet(new ExplicitObjectHitSet));
  o.back().insert(hobject_t());
  o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
  o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
  return o;
}

// 按持久化格式复制具体配置，主 PG 可在副本上调整窗口参数。
HitSet::Params::Params(const Params& o) noexcept
{
  // 空配置保持默认空指针，无需分配或解码。
  if (o.get_type() != TYPE_NONE) {
    // 先选择同类型接收端，缓冲区内只需传递具体参数。
    create_impl(o.get_type());
    // it's annoying to write virtual operator= methods; use encode/decode
    // instead.
    ceph::buffer::list bl;
    // 编码源配置的附加字段，显式集合在这里不写任何字节。
    o.impl->encode(bl);
    auto p = bl.cbegin();
    // 从首字节恢复到新对象，不共享源配置的指针。
    impl->decode(p);
  } // else we don't need to do anything
}

// 赋值先替换目标实现，再从源读取参数内容。
const HitSet::Params& HitSet::Params::operator=(const Params& o)
{
  // 此处会释放旧参数，自赋值时源也随之变成新建的默认实现。
  create_impl(o.get_type());
  // 空类型已在创建步骤清空目标，不再读取载荷。
  if (o.impl) {
    // it's annoying to write virtual operator= methods; use encode/decode
    // instead.
    ceph::buffer::list bl;
    // 仅复制具体类型的参数，外层标签已用于选择目标。
    o.impl->encode(bl);
    auto p = bl.cbegin();
    // 由新参数对象按同一布局读回字段。
    impl->decode(p);
  }
  return *this;
}

// 保存池的建窗配置，不包含窗口的封存标志和访问数据。
void HitSet::Params::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  // 已配置时先写类型，随后才是该类型的附加参数。
  if (impl) {
    encode((__u8)impl->get_type(), bl);
    impl->encode(bl);
  } else {
    // 未启用命中记录时仅写空类型。
    encode((__u8)TYPE_NONE, bl);
  }
  ENCODE_FINISH(bl);
}

// 将参数类型映射到可接收对应载荷的参数对象。
bool HitSet::Params::create_impl(impl_type_t type)
{
  switch ((impl_type_t)type) {
  case TYPE_EXPLICIT_HASH:
    // 哈希模式无需再读容量等选项。
    impl.reset(new ExplicitHashHitSet::Params);
    break;
  case TYPE_EXPLICIT_OBJECT:
    // 完整对象模式也只有类型信息。
    impl.reset(new ExplicitObjectHitSet::Params);
    break;
  case TYPE_BLOOM:
    // 先分配默认参数，再由解码器填入布隆配置。
    impl.reset(new BloomHitSet::Params);
    break;
  case TYPE_NONE:
    // 空类型是合法的停用配置，需释放原有参数。
    impl.reset(NULL);
    break;
  default:
    // 未识别的编号保留原指针，由解码入口报告失败。
    return false;
  }
  // 已识别类型均返回成功，包括合法的空类型。
  return true;
}

// 恢复池参数时先校验类型，再让对应实现消费载荷。
void HitSet::Params::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(1, bl);
  __u8 type;
  decode(type, bl);
  // 无法创建匹配的参数对象时停止读取，避免按错误类型解释后续字节。
  if (!create_impl((impl_type_t)type))
    throw ceph::buffer::malformed_input("unrecognized HitMap type");
  // 跳过空类型，显式集合则使用基类的空解码操作。
  if (impl)
    impl->decode(bl);
  // 按外层记录的长度结束本组参数的读取。
  DECODE_FINISH(bl);
}

void HitSet::Params::dump(Formatter *f) const
{
  f->dump_string("type", HitSet::get_type_name(get_type()));
  if (impl)
    impl->dump(f);
}

list<HitSet::Params> HitSet::Params::generate_test_instances()
{
  list<HitSet::Params> o;
#define loop_hitset_params(kind) \
{ \
  for (auto& i : kind::Params::generate_test_instances()) \
    o.push_back(Params(&i)); \
}
  o.emplace_back();
  o.push_back(Params(new BloomHitSet::Params));
  loop_hitset_params(BloomHitSet);
  o.push_back(Params(new ExplicitHashHitSet::Params));
  loop_hitset_params(ExplicitHashHitSet);
  o.push_back(Params(new ExplicitObjectHitSet::Params));
  loop_hitset_params(ExplicitObjectHitSet);
  return o;
}

ostream& operator<<(ostream& out, const HitSet::Params& p) {
  out << HitSet::get_type_name(p.get_type());
  if (p.impl) {
    out << "{";
    p.impl->dump_stream(out);
  }
  out << "}";
  return out;
}


void ExplicitHashHitSet::dump(Formatter *f) const {
  f->dump_unsigned("insert_count", count);
  f->open_array_section("hash_set");
  for (auto p = hits.cbegin(); p != hits.cend(); ++p)
    f->dump_unsigned("hash", *p);
  f->close_section();
}

void ExplicitObjectHitSet::dump(Formatter *f) const {
  f->dump_unsigned("insert_count", count);
  f->open_array_section("set");
  for (auto p = hits.cbegin(); p != hits.cend(); ++p) {
    f->open_object_section("object");
    p->dump(f);
    f->close_section();
  }
  f->close_section();
}

void BloomHitSet::Params::dump(Formatter *f) const {
  f->dump_float("false_positive_probability", get_fpp());
  f->dump_int("target_size", target_size);
  f->dump_int("seed", seed);
}

void BloomHitSet::dump(Formatter *f) const {
  f->open_object_section("bloom_filter");
  bloom.dump(f);
  f->close_section();
}
