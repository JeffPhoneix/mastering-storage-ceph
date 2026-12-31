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

#ifndef CEPH_MANTLE_H
#define CEPH_MANTLE_H

#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "include/cephfs/types.h" // for mds_rank_t

struct lua_State;

// 每轮策略计算独占一个 Lua 环境，输出本机向各 rank 迁出的负载额度。
class Mantle {
  public:
    // 建立解释器并注册策略可用的库，分配失败抛出异常。
    Mantle();
    // 释放解释器及策略留在其中的表和函数。
    ~Mantle() noexcept;

    // 按从零开始的 rank 传入指标，出错时调用方须丢弃可能只填了一部分的目标表。
    int balance(
        const std::string& script,
        mds_rank_t whoami,
        const std::vector<std::map<std::string, double>>& metrics,
        std::map<mds_rank_t, double>& my_targets);

  protected:
    // 由当前实例持有，脚本和返回值都通过这个状态的栈传递。
    lua_State *L;
};

#endif
