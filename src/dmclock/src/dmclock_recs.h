// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Copyright (C) 2017 Red Hat Inc.
 *
 * Author: J. Eric Ivancich <ivancich@redhat.com>
 *
 * This is free software; you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License version
 * 2.1, as published by the Free Software Foundation.  See file
 * COPYING.
 */


#pragma once


#include <cstdint>
#include <ostream>
#include <assert.h>


namespace crimson {
  namespace dmclock {
    // 全局成本和清理序号用 64 位累计，避免受单次请求字段宽度限制。
    using Counter = uint64_t;

    // we're abstracting cost to its own type to better allow for
    // future changes; we're assuming that Cost is relatively small
    // and that it would be more efficient to pass-by-value than
    // by-reference.
    // 单项成本由调用方折算为调度单位，标签计算要求它大于零。
    using Cost = uint32_t;

    // 出队阶段决定响应是否占用保留份额，权重阶段只计入总量。
    enum class PhaseType : uint8_t { reservation, priority };

    inline std::ostream& operator<<(std::ostream& out, const PhaseType& phase) {
      out << (PhaseType::reservation == phase ? "reservation" : "priority");
      return out;
    }

    // 随请求提供的历史增量与本次成本分开，服务端计算标签时再相加。
    struct ReqParams {
      // count of all replies since last request
      // 总成本增量用于推进权重和上限标签。
      uint32_t delta;

      // count of reservation replies since last request
      // 保留成本增量只推进保留标签。
      uint32_t rho;

      // 两个增量应取自同一记账窗口。
      ReqParams(uint32_t _delta, uint32_t _rho) :
	delta(_delta),
	rho(_rho)
      {
	// 保留服务是全部服务的子集，构造时用断言检查这一前提。
	assert(rho <= delta);
      }

      // 未提供跨服务器反馈时两个增量均为零，仍会计入请求自身成本。
      ReqParams() :
	ReqParams(0, 0)
      {
	// empty
      }

      // 复制已结算的增量不会再次推进客户端快照。
      ReqParams(const ReqParams& other) :
	delta(other.delta),
	rho(other.rho)
      {
	// empty
      }

      friend std::ostream& operator<<(std::ostream& out, const ReqParams& rp) {
	out << "ReqParams{ delta:" << rp.delta <<
	  ", rho:" << rp.rho << " }";
	return out;
      }
    }; // class ReqParams
  }
}
