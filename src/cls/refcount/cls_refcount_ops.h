// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// cls_refcount_get_op 的 tag 标识新增引用，implicit_ref 默认关闭，开启时为缺属性的对象补一份通配引用。
// get 的第 2 版编码在原有两个字段后追加 src_tag，最低兼容版本仍为 1。
// 解码第 1 版请求时不读取源标签，新建请求中的空串表示不指定通配归属。
// cls_refcount_put_op 第 1 版依次编解码释放标签 tag 和 implicit_ref，默认只按键精确匹配。
// 开启 put 的兼容开关后，未命中时还须核对通配归属和释放记录，才能实际移除通配键。
// cls_refcount_set_op 第 1 版只传完整的 refs 列表，默认空列表表示删除对象，解码时保留重复项。
// cls_refcount_read_op 第 1 版只传 implicit_ref，默认关闭时缺属性返回空列表。
// cls_refcount_read_ret 第 1 版用 refs 列表返回所有活动键，空字符串表示通配键，空列表表示没有键。
// obj_refcount 是对象扩展属性的编码单元，默认构造时两个集合和所有者字符串均为空。
// 第 1 版的 refs 按标签索引，写入值为真，服务端按键是否存在判断引用，不累加布尔值。
// 第 2 版追加 retired_refs，记录已释放的请求标签，避免重放误删无主通配键。
// 第 3 版追加 wildcard_owner，非空时仅允许该源标签在精确匹配失败后回退到通配键。
// 当前编码总是写入三个字段，有主时将最低兼容版本升至 3，避免旧解码器忽略归属限制。
// 解码按版本依次读取已有字段，旧格式缺少的字段沿用新建状态的空值。
// ClassId 提供客户端和注册器共用的类名，get、put、set 均声明读写权限，只有 read 声明只读权限。
#ifndef CEPH_CLS_REFCOUNT_OPS_H
#define CEPH_CLS_REFCOUNT_OPS_H

#include "include/types.h"
#include "common/hobject.h"
#include "include/rados/cls_traits.hpp"

struct cls_refcount_get_op {
  std::string tag;
  bool implicit_ref;
  std::string src_tag; // tag the source object's delete will put

  cls_refcount_get_op() : implicit_ref(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(tag, bl);
    encode(implicit_ref, bl);
    encode(src_tag, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(tag, bl);
    decode(implicit_ref, bl);
    if (struct_v >= 2) {
      decode(src_tag, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_refcount_get_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_refcount_get_op)

struct cls_refcount_put_op {
  std::string tag;
  bool implicit_ref; // assume wildcard reference for
                          // objects without a std::set ref

  cls_refcount_put_op() : implicit_ref(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tag, bl);
    encode(implicit_ref, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tag, bl);
    decode(implicit_ref, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_refcount_put_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_refcount_put_op)

struct cls_refcount_set_op {
  std::list<std::string> refs;

  cls_refcount_set_op() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(refs, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(refs, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_refcount_set_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_refcount_set_op)

struct cls_refcount_read_op {
  bool implicit_ref; // assume wildcard reference for
                          // objects without a std::set ref

  cls_refcount_read_op() : implicit_ref(false) {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(implicit_ref, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(implicit_ref, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_refcount_read_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_refcount_read_op)

struct cls_refcount_read_ret {
  std::list<std::string> refs;

  cls_refcount_read_ret() {}

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(refs, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(refs, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_refcount_read_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_refcount_read_ret)

struct obj_refcount {
  std::map<std::string, bool> refs;
  std::set<std::string> retired_refs;
  std::string wildcard_owner; // if set, the only tag whose put may drop the wildcard

  obj_refcount() {}

  void encode(ceph::buffer::list& bl) const {
    // require decoders to recognize v3 when the owner is set
    const uint8_t compat = wildcard_owner.empty() ? 1 : 3;
    ENCODE_START(3, compat, bl);
    encode(refs, bl);
    encode(retired_refs, bl);
    encode(wildcard_owner, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(refs, bl);
    if (struct_v >= 2) {
      decode(retired_refs, bl);
    }
    if (struct_v >= 3) {
      decode(wildcard_owner, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<obj_refcount> generate_test_instances();
};
WRITE_CLASS_ENCODER(obj_refcount)

namespace cls::refcount {
struct ClassId {
  static constexpr auto name = "refcount";
};
namespace method {
constexpr auto get = ClsMethod<RdWrTag, ClassId>("get");
constexpr auto put = ClsMethod<RdWrTag, ClassId>("put");
constexpr auto set = ClsMethod<RdWrTag, ClassId>("set");
constexpr auto read = ClsMethod<RdTag, ClassId>("read");
}
}
#endif
