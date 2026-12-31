// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_VERSION_OPS_H
#define CEPH_CLS_VERSION_OPS_H

#include "cls_version_types.h"
#include "common/ceph_json.h"
#include "include/rados/cls_traits.hpp"

// 显式设置请求携带要覆盖的完整版本，不含旧版本约束。
struct cls_version_set_op {
  // 服务端把此值单独编码为对象扩展属性。
  obj_version objv;

  // 默认构造得到零序号和空标签，客户端发送前可整体替换。
  cls_version_set_op() {}

  // 给版本值增加独立的请求头，区分请求结构与属性内容。
  void encode(ceph::buffer::list& bl) const {
    // 结构版本与最低兼容版本均为 1，结束时回填结构长度。
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按请求边界取出待写版本，解码错误由 set 入口转换为参数错误。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
  }

  static std::list<cls_version_set_op> generate_test_instances() {
    std::list<cls_version_set_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    return o;
  }
};
// 让客户端和服务端通过通用接口编解码设置请求。
WRITE_CLASS_ENCODER(cls_version_set_op)

// 两个递增方法共用这一格式，是否受限取决于条件列表。
struct cls_version_inc_op {
  // 协议保留顶层版本，服务端从对象属性取得递增起点。
  obj_version objv;
  // 每项都必须通过，列表为空时允许直接递增。
  std::list<obj_version_cond> conds;

  // 无条件重载直接编码默认版本和空列表。
  cls_version_inc_op() {}

  // 按固定顺序发送版本和条件，即使列表为空也保留其编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写顶层版本，随后才是带有各自比较基准的条件。
    encode(objv, bl);
    encode(conds, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端解包后只把条件列表交给比较函数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 即使不用顶层版本做判断，也必须先读过它才能定位列表。
    decode(objv, bl);
    decode(conds, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
    encode_json("conds", conds, f);
  }

  static std::list<cls_version_inc_op> generate_test_instances() {
    std::list<cls_version_inc_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    o.back().conds.push_back(obj_version_cond());
    o.back().conds.back().ver.ver = 123;
    o.back().conds.back().ver.tag = "foo";
    o.back().conds.back().cond = VER_COND_GE;
    return o;
  }
};
// 让两个递增方法共用相同的请求编解码入口。
WRITE_CLASS_ENCODER(cls_version_inc_op)

// 独立检查请求只约束操作能否继续，不要求修改版本。
struct cls_version_check_op {
  // 顶层版本随请求传输，单独设置它不会增加任何检查条件。
  obj_version objv;
  // 检查使用各项自带的版本，允许在同一请求中组合序号和标签限制。
  std::list<obj_version_cond> conds;

  // 默认列表为空，调用方需要显式加入要验证的条件。
  cls_version_check_op() {}

  // 检查请求有自己的结构头，内部依次存放版本和条件列表。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    // 列表编码保留各项次序，服务端遇到首个失败项即停止。
    encode(conds, bl);
    ENCODE_FINISH(bl);
  }

  // 解码完整请求后才能区分合法空列表和缺失的列表数据。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 按写入顺序消费顶层版本，再还原用于判断的各项条件。
    decode(objv, bl);
    decode(conds, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
    encode_json("conds", conds, f);
  }

  static std::list<cls_version_check_op> generate_test_instances() {
    std::list<cls_version_check_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    o.back().conds.push_back(obj_version_cond());
    o.back().conds.back().ver.ver = 123;
    o.back().conds.back().ver.tag = "foo";
    o.back().conds.back().cond = VER_COND_GE;
    return o;
  }
};
// 为检查方法提供与客户端请求构造相配套的解码入口。
WRITE_CLASS_ENCODER(cls_version_check_op)

// 读取成功时的响应正文，调用状态由对象操作另行传递。
struct cls_version_read_ret {
  // 保存属性解出的版本，属性缺失时也能携带零版本。
  obj_version objv;

  // 默认构造的空标签使缺失路径只需把序号置零。
  cls_version_read_ret() {}

  // 在属性版本外增加响应结构头，供两种客户端读接口识别。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objv, bl);
    ENCODE_FINISH(bl);
  }

  // 同步接口和完成回调都先按响应边界解出嵌套版本。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objv, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("objv", objv);
  }

  static std::list<cls_version_read_ret> generate_test_instances() {
    std::list<cls_version_read_ret> o;
    o.emplace_back();
    o.emplace_back();
    o.back().objv.ver = 123;
    o.back().objv.tag = "foo";
    return o;
  }
};
// 让服务端编码回包和客户端解码回包使用同一类型。
WRITE_CLASS_ENCODER(cls_version_read_ret)

namespace cls::version {
// 以同一个类型绑定客户端调用和服务端注册所用的类名。
struct ClassId {
  // OSD 依据这个名称查找对象类，再在类内查找方法。
  static constexpr auto name = "version";
};

namespace method {
// 设置允许写属性，客户端需使用写操作承载。
constexpr auto set = ClsMethod<RdWrTag,  ClassId>("set");
// 递增既要读取现值又要写回，因此声明读写权限。
constexpr auto inc = ClsMethod<RdWrTag,  ClassId>("inc");
// 条件递增使用独立方法名，读写权限与普通递增一致。
constexpr auto inc_conds = ClsMethod<RdWrTag,  ClassId>("inc_conds");
// 读取只返回当前版本，不允许缺失时补写。
constexpr auto read = ClsMethod<RdTag,  ClassId>("read");
// 检查只读取版本，可插入读操作或写操作。
constexpr auto check_conds = ClsMethod<RdTag,  ClassId>("check_conds");
}
}

#endif
