#ifndef CLS_LUA_CLIENT_HPP
#define CLS_LUA_CLIENT_HPP
#include <string>

#include "include/rados/librados.hpp"

namespace cls_lua_client {
  // 在指定对象上同步执行脚本，返回整笔操作的状态，输出参数接收实际回传的字节。
  int exec(librados::IoCtx& ioctx, const std::string& oid,
      const std::string& script, const std::string& handler,
      librados::bufferlist& inbl, librados::bufferlist& outbl);
}

#endif
