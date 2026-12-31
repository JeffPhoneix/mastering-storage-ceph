// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Michael Sevilla <mikesevilla3@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Mantle.h"

#include <lua.hpp>

#include "common/dout.h"

/* Note, by default debug_mds_balancer is 1/5. For debug messages 1<lvl<=5,
 * should_gather (below) will be true; so, debug_mds will be ignored even if
 * set to 20/20. For this reason, some messages may not appear in the log.
 * Increase both debug levels to get expected output!
 */
#define dout_context g_ceph_context
#undef dout_prefix
#define dout_prefix *_dout << "mds.mantle "
#define mantle_dout(lvl) \
  do {\
    auto subsys = ceph_subsys_mds;\
    if ((dout_context)->_conf->subsys.should_gather(ceph_subsys_mds_balancer, lvl)) {\
      subsys = ceph_subsys_mds_balancer;\
    }\
    dout_impl(dout_context, ceph::dout::need_dynamic(subsys), lvl) dout_prefix

#define mantle_dendl dendl; } while (0)


static int dout_wrapper(lua_State *L)
{
  int level = luaL_checkinteger(L, 1);
  lua_concat(L, lua_gettop(L)-1);
  mantle_dout(ceph::dout::need_dynamic(level)) << lua_tostring(L, 2)
					       << mantle_dendl;
  return 0;
}

// 将本轮心跳指标交给脚本，逐项取回迁出额度，实际目录由均衡器另选。
int
Mantle::balance(
    const std::string& script,
    mds_rank_t whoami,
    const std::vector<std::map<std::string, double>>& metrics,
    std::map<mds_rank_t, double>& my_targets)
{
  // 清掉上次调用留下的结果或错误对象，保留已注册的全局库。
  lua_settop(L, 0); /* clear the stack */

  /* load the balancer */
  // 先编译脚本，成功时栈上留下待调用的函数，失败则由上层回退到内置策略。
  if (luaL_loadstring(L, script.c_str())) {
    mantle_dout(0) << "WARNING: mantle could not load balancer: "
            << lua_tostring(L, -1) << mantle_dendl;
    return -EINVAL;
  }

  /* tell the balancer which mds is making the decision */
  // 各节点使用同一份脚本，靠全局变量区分本机要计算的那一行目标。
  lua_pushinteger(L, (lua_Integer)whoami);
  lua_setglobal(L, "whoami");

  /* global mds metrics to hold all dictionaries */
  // 在待执行函数上方构造总表，后续每个子表对应一个 rank。
  lua_newtable(L);

  /* push name of mds (i) and its metrics onto Lua stack */
  // 下标直接沿用 MDS 编号，因此脚本也要读取 mds[0]。
  for (size_t i=0; i < metrics.size(); i++) {
    lua_newtable(L);

    /* push values into this mds's table; setfield assigns key/pops val */
    // 逐项写入命名指标，每次设值后子表重新回到栈顶。
    for (const auto &it : metrics[i]) {
      lua_pushnumber(L, it.second);
      lua_setfield(L, -2, it.first.c_str());
    }

    /* in global mds table at stack[-3], set k=stack[-1] to v=stack[-2] */
    // 把栈顶子表存到总表的整数键 i 下，键由参数提供。
    lua_seti(L, -2, i);
  }

  /* set the name of the global mds table */
  // 发布总表并将其弹出，让待执行函数回到栈顶。
  lua_setglobal(L, "mds");

  // 两个全局变量都已就位，调用前栈中应只剩脚本函数。
  ceph_assert(lua_gettop(L) == 1);
  // 以零参数执行并保留一个结果，受保护调用捕获的脚本错误统一返回负值。
  if (lua_pcall(L, 0, 1, 0) != LUA_OK) {
    mantle_dout(0) << "WARNING: mantle could not execute script: "
            << lua_tostring(L, -1) << mantle_dendl;
    return -EINVAL;
  }

  /* parse response by iterating over Lua stack */
  // 没有返回值时得到 nil，也会在遍历前被拒绝。
  if (lua_istable(L, -1) == 0) {
    mantle_dout(0) << "WARNING: mantle script returned a malformed response" << mantle_dendl;
    return -EINVAL;
  }

  /* fill in return value */
  // 从 nil 开始遍历，每轮只弹出值，保留键供下一次定位。
  for (lua_pushnil(L); lua_next(L, -2); lua_pop(L, 1)) {
    // 键必须是整数，值只需可转为数字，遇到坏条目时此前的写入仍在。
    if (!lua_isinteger(L, -2) || !lua_isnumber(L, -1)) {
      mantle_dout(0) << "WARNING: mantle script returned a malformed response" << mantle_dendl;
      return -EINVAL;
    }
    // 这里转换 rank 并写入额度，目标数量由 MDBalancer 随后检查。
    mds_rank_t rank(lua_tointeger(L, -2));
    my_targets[rank] = lua_tonumber(L, -1);
  }

  // 返回成功只表示结果表已解析完毕。
  return 0;
}

// 为本次均衡建立 Lua 状态并逐个开放所需的标准库。
Mantle::Mantle (void)
{
  /* build lua vm state */
  L = luaL_newstate();
  // 创建失败直接抛出分配异常，尚未进入返回错误码的策略调用。
  if (!L) {
    mantle_dout(0) << "WARNING: mantle could not load Lua state" << mantle_dendl;
    throw std::bad_alloc();
  }

  /* balancer policies can use basic Lua functions */
  // 按清单加载基础函数、协程、字符串、数学、表和 UTF-8 支持。
  static const luaL_Reg loadedlibs[] = {
    {"_G", luaopen_base},
    {LUA_COLIBNAME, luaopen_coroutine},
    {LUA_STRLIBNAME, luaopen_string},
    {LUA_MATHLIBNAME, luaopen_math},
    {LUA_TABLIBNAME, luaopen_table},
    {LUA_UTF8LIBNAME, luaopen_utf8},
    {NULL, NULL}
  };

  const luaL_Reg *lib;
  // 遇到空函数指针结束，逐库注册全局名称并移除栈上的副本。
  for (lib = loadedlibs; lib->func; lib++) {
      luaL_requiref(L, lib->name, lib->func, 1);
      lua_pop(L, 1);  /* remove lib */
  }

  /* setup debugging */
  lua_register(L, "BAL_LOG", dout_wrapper);
}

// 本轮策略对象离开作用域时一并回收 Lua 分配的资源。
Mantle::~Mantle() noexcept {
  if (L)
    lua_close(L);
}
