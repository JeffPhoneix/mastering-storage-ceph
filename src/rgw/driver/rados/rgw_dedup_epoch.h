// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "rgw_dedup_utils.h"

#include <string>

namespace rgw::dedup {
  // 控制池的轮次对象用这个扩展属性保存整份扫描参数。
  constexpr const char* RGW_DEDUP_ATTR_EPOCH = "rgw.dedup.attr.epoch";
  //===========================================================================

  // 各网关重读同一份轮次记录，按其中的规模划分两阶段任务。
  struct dedup_epoch_t {
    // 每次条件替换都递增，补齐分片数也会改变序号。
    uint32_t serial;
    // 后台据此选择仅估算或在具备支持时执行去重。
    dedup_req_type_t dedup_type;
    // 发布时的墙钟时间，用于判断能否加入以及筛除旧令牌。
    utime_t time;
    // 扫描桶索引的工作分片数，重启时先置零等待成员提议。
    uint32_t num_work_shards = 0;
    // 聚合同类摘要的分片数，和工作分片数一起发布。
    uint32_t num_md5_shards = 0;
  };

  //---------------------------------------------------------------------------
  // 初始化和条件替换共用版本一编码，旧值比较依赖完整字节序列。
  inline void encode(const dedup_epoch_t& o, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 先写序号，再以固定四字节有符号整数保存请求类型。
    encode(o.serial, bl);
    encode(static_cast<int32_t>(o.dedup_type), bl);
    // 时间和两组分片数也参与下一次旧值比较。
    encode(o.time, bl);
    encode(o.num_work_shards, bl);
    encode(o.num_md5_shards, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 从属性恢复轮次，缓冲区解码异常由读取方转换为错误码。
  inline void decode(dedup_epoch_t& o, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    decode(o.serial, bl);
    // 按写入宽度取出枚举值，此处不检查当前构建是否支持该模式。
    int32_t dedup_type;
    decode(dedup_type, bl);
    o.dedup_type = static_cast<dedup_req_type_t> (dedup_type);
    // 后台先依据时间判断轮次，再按两组数量准备令牌。
    decode(o.time, bl);
    decode(o.num_work_shards, bl);
    decode(o.num_md5_shards, bl);
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  inline std::ostream& operator<<(std::ostream &out, const dedup_epoch_t &ep)
  {
    utime_t elapsed = ceph_clock_now() - ep.time;
    out << "EPOCH::Time={" << ep.time.tv.tv_sec <<":"<< ep.time.tv.tv_nsec << "}::";
    out << "Elapsed={" << elapsed.tv.tv_sec <<":"<< elapsed.tv.tv_nsec << "}::";
    out << ep.dedup_type << "::serial=" << ep.serial;
    out << "::num_work_shards=" << ep.num_work_shards;
    out << "::num_md5_shards=" << ep.num_md5_shards;
    return out;
  }

} //namespace rgw::dedup
