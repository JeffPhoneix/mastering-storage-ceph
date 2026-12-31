// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_VERSION_TYPES_H
#define CEPH_CLS_VERSION_TYPES_H

#include <cstdint>
#include <iostream>
#include <list>
#include <string>

#include "common/Formatter.h"
#include "include/encoding.h"
#include "include/types.h"

class JSONObj;


// 对象类用序号和标签共同标识一个版本，供属性存储和条件请求复用。
struct obj_version {
  // 无符号序号按次递增，读不到版本属性时以零表示缺失。
  uint64_t ver = 0;
  // 标签用于区分不同版本序列，显式设置时也允许空串。
  std::string tag;

  // 默认值为零序号和空标签，可作为未初始化版本的比较基准。
  obj_version() = default;
  // 接受调用方提供的完整版本，接管传入的标签字符串。
  obj_version(uint64_t ver, std::string tag)
    : ver(ver), tag(std::move(tag)) {}

  // 属性值和请求中的嵌套版本都使用同一种二进制布局。
  void encode(ceph::buffer::list& bl) const {
    // 当前格式和最低兼容版本均为 1，与对象自身的序号无关。
    ENCODE_START(1, 1, bl);
    // 固定先写序号再写标签，读端依赖这一顺序。
    encode(ver, bl);
    encode(tag, bl);
    ENCODE_FINISH(bl);
  }

  // 从当前位置读出一个完整版本，迭代器随后可继续解码外层字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    // 先校验结构版本和长度，再按写入顺序恢复两个成员。
    DECODE_START(1, bl);
    decode(ver, bl);
    decode(tag, bl);
    DECODE_FINISH(bl);
  }

  // 推进当前序列而保留标签，达到无符号上限后加一会回绕。
  void inc() {
    ver++;
  }

  // 同时清除序号和标签，恢复默认构造状态。
  void clear() {
    ver = 0;
    tag.clear();
  }

  // 判空只看标签，例如 RGW 垃圾回收队列使用的空标签、序号 1 也会判空。
  bool empty() const {
    return tag.empty();
  }

  // 完全相等检查要求传入有效地址，序号相等后还须核对标签。
  bool compare(struct obj_version *v) const {
    return (ver == v->ver &&
            tag.compare(v->tag) == 0);
  }

  // 按值比较与条件检查采用相同的双字段相等规则。
  bool operator==(const struct obj_version& v) const {
    return (ver == v.ver &&
            tag.compare(v.tag) == 0);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_int("ver", ver);
    f->dump_string("tag", tag);
  }

  // 从 JSON 恢复序号和标签，缺少的字段分别取默认值。
  void decode_json(JSONObj *obj);
  static std::list<obj_version> generate_test_instances();
};
// 让通用编解码接口在属性和外层消息中复用上述成员函数。
WRITE_CLASS_ENCODER(obj_version)

inline std::ostream& operator <<(std::ostream& m, const obj_version& v) {
  return m << v.tag << ":" << v.ver;
}

// 枚举值会以整数写入协议，比较方向为当前版本对条件给出的基准。
enum VersionCond {
  // 不施加限制，列表中的其他条件仍须通过。
  VER_COND_NONE =      0,
  // 同时比较序号和标签。
  VER_COND_EQ,  /* equal */
  // 只要求当前序号严格大于基准。
  VER_COND_GT,  /* greater than */
  // 只检查序号下限，允许相等。
  VER_COND_GE,  /* greater or equal */
  // 只要求当前序号严格小于基准。
  VER_COND_LT,  /* less than */
  // 只检查序号上限，允许相等。
  VER_COND_LE,  /* less or equal */
  // 仅检查标签是否相同，忽略序号变化。
  VER_COND_TAG_EQ,
  // 仅当标签不同时通过。
  VER_COND_TAG_NE,
};

// 一条条件独立携带比较基准和规则，列表中的各项可以使用不同基准。
struct obj_version_cond {
  // 此成员是完整版本，具体使用哪些字段取决于比较规则。
  struct obj_version ver;
  // 构造请求时须指定规则，成员本身未给出默认值。
  VersionCond cond;

  // 先写完整基准版本，再写固定宽度的规则编号。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(ver, bl);
    // 统一用 32 位无符号整数传输，避免依赖本地枚举存储宽度。
    uint32_t c = (uint32_t)cond;
    encode(c, bl);
    ENCODE_FINISH(bl);
  }

  // 按条件结构的边界恢复基准版本和比较方式。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先消费嵌套版本，迭代器才指向规则编号。
    decode(ver, bl);
    uint32_t c;
    decode(c, bl);
    // 此处直接转换编号，没有额外的枚举范围校验。
    cond = (VersionCond)c;
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("ver", ver);
    f->dump_unsigned("cond", cond);
  }

  static std::list<obj_version_cond> generate_test_instances() {
    std::list<obj_version_cond> o;
    o.emplace_back();
    o.emplace_back();
    o.back().ver.ver = 1;
    o.back().ver.tag = "foo";
    o.back().cond = VER_COND_EQ;
    return o;
  }
};
// 使条件列表能够逐项调用上述编解码实现。
WRITE_CLASS_ENCODER(obj_version_cond)

#endif
