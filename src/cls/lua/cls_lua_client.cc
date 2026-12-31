#include <string>
#include <vector>
#include "include/encoding.h"
#include "include/rados/librados.hpp"  // for IoCtx
#include "cls_lua_client.h"
#include "cls_lua_ops.h"

using std::string;
using std::vector;
using librados::IoCtx;
using librados::bufferlist;

using namespace cls::lua;

namespace cls_lua_client {
  /*
   * Currently the return code and return bufferlist are not wrapped in a
   * protocol that allows object class vs Lua to be distinguished. For
   * instance, -EOPNOTSUPP might refer to cls_lua not being found, but would
   * also be returned when cls_lua is found, but a Lua handler is not found.
   */
  // 把脚本和参数作为一次可读写的对象类调用交给目标对象所在的主 OSD。
  int exec(IoCtx& ioctx, const string& oid, const string& script,
      const string& handler, bufferlist& input, bufferlist& output)
  {
    // 请求结构只封装入参，方法状态和回包另走 librados 的结果通道。
    cls_lua_eval_op op;

    // 服务端先执行脚本，再按名称查找脚本注册的全局函数。
    op.script = script;
    op.handler = handler;
    // 保留输入的二进制内容，不要求调用者提供以零结尾的字符串。
    op.input = input;

    bufferlist inbl;
    // 按服务端 eval_bufferlist 读取的版本和字段顺序生成调用负载。
    encode(op, inbl);

    // 即使脚本只读，方法声明也允许写入，故使用写操作容器。
    librados::ObjectWriteOperation wop;
    // 这个局部变量接收子操作状态，本接口没有单独返回它。
    int rval;
    // 此处只追加类调用并绑定回填地址，尚未发送请求。
    wop.exec(method::eval_bufferlist, inbl, &output, &rval);
    // 同步等待整笔操作完成，未显式请求 RETURNVEC 时实际写入成功也可能没有输出。
    return ioctx.operate(oid, &wop);
  }
}
