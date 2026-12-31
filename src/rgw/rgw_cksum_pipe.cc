// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rgw_cksum_pipe.h"
#include <cstdint>
#include <memory>
#include <string>
#include <fmt/format.h>
#include <boost/algorithm/string.hpp>
#include "rgw_cksum.h"
#include "rgw_common.h"
#include "common/dout.h"
#include "rgw_client_io.h"

namespace rgw::putobj {

  // 为本次上传创建独立的摘要状态，下一处理器仍由调用方管理。
  RGWPutObj_Cksum::RGWPutObj_Cksum(rgw::sal::DataProcessor* next,
				   rgw::cksum::Type _typ,
				   uint16_t _flags,
				   cksum_hdr_t&& _hdr)
    // 记录当前过滤链入口，后续将已计入摘要的数据转交给它。
    : Pipe(next),
      _type(_typ),
      flags(_flags),
      // 用最终选定的算法构造状态，避免各次 process 调用重新初始化。
      dv(rgw::cksum::digest_factory(_type)),
      // 借用变体内的实例，并保存查找期望值所需的头名和算法名。
      _digest(cksum::get_digest(dv)), cksum_hdr(_hdr)
  {}

  // 根据请求环境和分段上传约定决定是否在写入链前端增加校验。
  std::unique_ptr<RGWPutObj_Cksum> RGWPutObj_Cksum::Factory(
    rgw::sal::DataProcessor* next, const RGWEnv& env,
    rgw::cksum::Type override_type,
    uint16_t cksum_flags)
  {
    /* look for matching headers */
    // 先检查请求自身的算法声明、尾部字段声明和校验值头。
    auto algo_header = cksum_algorithm_hdr(env);
    // 找到请求侧算法来源时优先使用它，不回退到上传会话的算法。
    if (algo_header.first) {
      // 头名存在时还需要算法名才能选择摘要实现。
      if (algo_header.second) {
	// 忽略算法名大小写，将未知名称归入 none。
	auto cksum_type = cksum::parse_cksum_type(algo_header.second);
       /* unknown checksum type in header */
       // 只有已知算法能提供 process 所需的非空摘要指针。
       if (cksum_type != rgw::cksum::Type::none) {
         return
           // 沿用分段会话传入的模式标志，把过滤器所有权交给写入操作。
           std::make_unique<RGWPutObj_Cksum>(
		  next, cksum_type, cksum_flags, std::move(algo_header));
       } else {
	 /* unknown checksum type requested */
	 // 未知算法抛出参数异常，写入操作捕获后以负错误码退出。
	 throw rgw::io::Exception(EINVAL, std::system_category());
       }
      }
      /* malformed checksum algorithm header(s) */
      // 有头名却没有算法值也属于参数错误。
      throw rgw::io::Exception(EINVAL, std::system_category());
    }
    /* no checksum header */
    // 请求没有声明算法时，分段上传仍可沿用初始化时记录的算法。
    if (override_type != rgw::cksum::Type::none) {
      /* XXXX safe? do we need to fixup env as well? */
      // 这里只构造查询用的头信息，不向请求环境补写客户端校验值。
      auto algo_header = cksum_algorithm_hdr(override_type);
      return
	// 即使头信息为空，也按会话算法计算本段摘要。
	std::make_unique<RGWPutObj_Cksum>(
	        next, override_type, cksum_flags, std::move(algo_header));
    }
    /* no checksum requested */
    // 两处都没有指定算法，调用方保留原来的过滤链入口。
    return std::unique_ptr<RGWPutObj_Cksum>();
  }

  // 先把当前数据计入摘要，再把缓冲区和逻辑字节偏移传给下游。
  int RGWPutObj_Cksum::process(ceph::buffer::list &&data, uint64_t logical_offset)
  {
    // 按缓冲链顺序遍历，空链刷新时不增加摘要输入。
    for (const auto& ptr : data.buffers()) {
      // 每段只读有效字节，累计顺序由调用次序决定，不按偏移重新排序。
      _digest->Update(reinterpret_cast<const unsigned char*>(ptr.c_str()),
                      ptr.length());
    }
    // 空链也需转发以刷新下游，若下游报错则原样返回，已累计的摘要不会回滚。
    return Pipe::process(std::move(data), logical_offset);
  }

} // namespace rgw::putobj
