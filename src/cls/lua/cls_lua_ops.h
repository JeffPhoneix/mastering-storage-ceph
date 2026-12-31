#ifndef CEPH_CLS_LUA_OPS_H
#define CEPH_CLS_LUA_OPS_H

#include <string>

#include "include/encoding.h"
#include "include/rados/cls_traits.hpp"

// 客户端和二进制入口共用请求布局，响应不套用此结构。
struct cls_lua_eval_op {
  // 每次请求都携带要在新 Lua 状态中执行的代码。
  std::string script;
  // 指向脚本执行后要查找的全局名称，空串表示跳过第二阶段调用。
  std::string handler;
  // 仅此字段会作为处理函数的输入缓冲区传入。
  bufferlist input;

  // 将三个字段写入同一个带长度的版本区段。
  void encode(bufferlist &bl) const {
    // 当前格式和最低兼容版本均为一。
    ENCODE_START(1, 1, bl);
    // 接收端依次按脚本、入口名和二进制负载解码。
    encode(script, bl);
    encode(handler, bl);
    encode(input, bl);
    // 字段写完才能回填区段长度。
    ENCODE_FINISH(bl);
  }

  // 从类调用的输入迭代器还原请求，缓冲区异常交给执行入口转换。
  void decode(bufferlist::const_iterator &bl) {
    // 先校验版本和区段边界，再消费第一版已知字段。
    DECODE_START(1, bl);
    decode(script, bl);
    decode(handler, bl);
    decode(input, bl);
    // 跳过兼容版本可能附加的尾部字段。
    DECODE_FINISH(bl);
  }
};
// 让客户端和对象类通过通用编解码接口使用上述布局。
WRITE_CLASS_ENCODER(cls_lua_eval_op)

namespace cls::lua {
// 用同一类型约束客户端方法描述和服务端注册器所属的对象类。
struct ClassId {
  // 该名称供 OSD 打开对象类，与脚本中的模块名 objclass 分开。
  static constexpr auto name = "lua";
};
namespace method {
// JSON 入口按文本拆出请求，脚本可以调用读写两类子操作。
constexpr auto eval_json = ClsMethod<RdWrTag, ClassId>("eval_json");
// 客户端封装选用此读写入口，要求负载采用上面的 Ceph 编码。
constexpr auto eval_bufferlist = ClsMethod<RdWrTag, ClassId>("eval_bufferlist");
}
}

#endif
