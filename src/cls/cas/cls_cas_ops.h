// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_CAS_OPS_H
#define CEPH_CLS_CAS_OPS_H

#include "include/types.h"
#include "common/hobject.h"
#include "common/Formatter.h"
#include "cls_cas_types.h"

// 创建或复用请求同时携带记账来源和用于新建分块的完整内容。
struct cls_cas_chunk_create_or_get_ref_op {
  enum {
    // 此位只影响复用已有分块的路径，内容不符时拒绝增加引用。
    FLAG_VERIFY = 1,  // verify content bit-for-bit if chunk already exists
  };

  // 记录引用者的身份，目标分块由外层对象请求指定。
  hobject_t source;
  // 默认零表示复用时跳过内容比对。
  uint64_t flags = 0;
  // 新建时写入这些字节，复用并开启校验时用作比较基准。
  bufferlist data;

  // 默认构造后由发送方填入来源和数据，接收方则从请求解码。
  cls_cas_chunk_create_or_get_ref_op() {}

  // 将三个字段按固定顺序封装为版本一的调用参数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写来源，使服务端能按来源登记引用。
    encode(source, bl);
    // 标志单独编码，关闭校验也保留该字段。
    encode(flags, bl);
    // 最后写入带长度的分块数据。
    encode(data, bl);
    ENCODE_FINISH(bl);
  }

  // 按发送端顺序还原请求，缓冲区异常交给类方法转换为参数错误。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先取出引用来源，再读取决定是否比较内容的标志。
    decode(source, bl);
    decode(flags, bl);
    // 即使未开启校验，新建路径仍需要完整数据。
    decode(data, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_object("source", source);
    f->dump_unsigned("flags", flags);
    f->dump_unsigned("data_len", data.length());
  }
  static std::list<cls_cas_chunk_create_or_get_ref_op> generate_test_instances() {
    std::list<cls_cas_chunk_create_or_get_ref_op> ls;
    ls.emplace_back();
    return ls;
  }
};
// 让通用编解码入口使用创建请求的成员函数。
WRITE_CLASS_ENCODER(cls_cas_chunk_create_or_get_ref_op)


// 增引用请求只标识来源，无法凭此请求补建缺失的分块。
struct cls_cas_chunk_get_ref_op {
  // 同一来源的多次引用分别计数。
  hobject_t source;

  // 发送前填入来源，接收时由解码器恢复。
  cls_cas_chunk_get_ref_op() {}

  // 将来源封装在增引用请求自己的版本头中。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 目标对象已由外层调用指定，此处只写引用者。
    encode(source, bl);
    ENCODE_FINISH(bl);
  }

  // 从版本化参数中恢复本次新增引用的身份。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 使用完整对象标识，保留池号和快照等字段。
    decode(source, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_object("source", source);
  }
  static std::list<cls_cas_chunk_get_ref_op> generate_test_instances() {
    std::list<cls_cas_chunk_get_ref_op> ls;
    ls.emplace_back();
    return ls;
  }
};
// 为增引用请求接入通用编解码入口。
WRITE_CLASS_ENCODER(cls_cas_chunk_get_ref_op)


// 释放和增加的载荷结构相同，具体操作由方法名区分。
struct cls_cas_chunk_put_ref_op {
  // 服务端按引用表当前保留的粒度匹配此来源。
  hobject_t source;

  // 构造空请求后由调用者或解码器提供待释放的来源。
  cls_cas_chunk_put_ref_op() {}

  // 以独立的版本头封装释放参数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 只发送来源，是否删块由服务端扣减后的状态决定。
    encode(source, bl);
    ENCODE_FINISH(bl);
  }

  // 解码要扣减的来源，格式错误由释放方法拒绝。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 按编码时的对象格式恢复查找键。
    decode(source, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("source", source);
  }
  static std::list<cls_cas_chunk_put_ref_op> generate_test_instances() {
    std::list<cls_cas_chunk_put_ref_op> ls;
    ls.emplace_back();
    return ls;
  }
};
// 让客户端和服务端共用释放请求的编解码实现。
WRITE_CLASS_ENCODER(cls_cas_chunk_put_ref_op)

#endif
