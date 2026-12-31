#ifndef CEPH_CLS_LUA_H
#define CEPH_CLS_LUA_H

#include <lua.hpp>
#include "include/types.h"

// 脚本未指定有效日志级别时，沿用对象类的默认输出级别。
#define LOG_LEVEL_DEFAULT 10

// 初始化缓冲区元表，并在栈顶留下供脚本调用的模块表。
int luaopen_bufferlist(lua_State *L);

// 按元表校验指定栈位，默认从方法的接收者取得借用指针。
bufferlist *clslua_checkbufferlist(lua_State *L, int pos = 1);
// 压入包装对象，传空指针时由 Lua 管理新缓冲区，否则沿用调用者的生命周期。
bufferlist *clslua_pushbufferlist(lua_State *L, bufferlist *set);

#endif
