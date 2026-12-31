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

#pragma once

#include <cstdint>
#include <utility>
#include <tuple>
#include <cstring>
#include "common/split.h"
#include "rgw_cksum.h"
#include "rgw_cksum_digest.h"
#include "rgw_common.h"
#include "rgw_putobj.h"

namespace rgw::putobj {

  namespace cksum = rgw::cksum;
  // 两个指针分别指向环境键和算法名，均不拥有字符串，空对表示没有映射。
  using cksum_hdr_t = std::pair<const char*, const char*>;

  // 没有请求头时，尝试为上传会话的算法构造 SDK 头信息。
  static inline const cksum_hdr_t cksum_algorithm_hdr(rgw::cksum::Type t) {
    // 这里使用 RGWEnv 的键名形式，返回指针指向静态字符串。
    static constexpr std::string_view hdr =
      "HTTP_X_AMZ_SDK_CHECKSUM_ALGORITHM";
    using rgw::cksum::Type;
    // 按算法选择大写后缀，供 expected 拼出实际校验值的环境键。
    switch (t) {
    case Type::sha256:
      return cksum_hdr_t(hdr.data(), "SHA256");
      break;
    // 普通 CRC32 与 CRC32C 必须查询不同的值头。
    case Type::crc32:
      return cksum_hdr_t(hdr.data(), "CRC32");
      break;
    case Type::crc32c:
      return cksum_hdr_t(hdr.data(), "CRC32C");
      break;
    // 三种 xxHash 各有独立的协议名称。
    case Type::xxhash3:
      return cksum_hdr_t(hdr.data(), "XXHASH3");
      break;
    case Type::xxhash64:
      return cksum_hdr_t(hdr.data(), "XXHASH64");
      break;
    case Type::xxhash128:
      return cksum_hdr_t(hdr.data(), "XXHASH128");
      break;
    case Type::sha1:
      return cksum_hdr_t(hdr.data(), "SHA1");
      break;
    case Type::sha512:
      return cksum_hdr_t(hdr.data(), "SHA512");
      break;
    // 此映射也包含 RGW 支持的 BLAKE3。
    case Type::blake3:
      return cksum_hdr_t(hdr.data(), "BLAKE3");
      break;
    default:
      break;
    };
    // 该重载没有 CRC64NVME 和 MD5 等映射，空对只表示无法据此查值。
    return cksum_hdr_t(nullptr, nullptr);;
  }

  // 按请求头优先级确定算法，返回的是算法名，实际校验值可以稍后才到达。
  static inline const cksum_hdr_t cksum_algorithm_hdr(const RGWEnv& env) {
    /* If the individual checksum value you provide through
       x-amz-checksum-algorithm doesn't match the checksum algorithm
       you set through x-amz-sdk-checksum-algorithm, Amazon S3 ignores
       any provided ChecksumAlgorithm parameter and uses the checksum
       algorithm that matches the provided value in
       x-amz-checksum-algorithm.
       https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
    */
    // 先查显式算法头，再查 SDK 算法头，两者都存在时以前者为准。
    for (const auto hk : {"HTTP_X_AMZ_CHECKSUM_ALGORITHM",
			  "HTTP_X_AMZ_SDK_CHECKSUM_ALGORITHM"}) {
      // 在当前请求环境中查找，缺失才尝试下一个键。
      auto hv = env.get(hk);
      // 只判断指针是否存在，空字符串也会交给后续解析。
      if (hv) {
	return cksum_hdr_t(hk, hv);
      }
    }
    /* look for a trailing checksum */
    // 没有显式算法时，从尾部字段声明预选流式摘要算法。
    auto hv = env.get("HTTP_X_AMZ_TRAILER");
    if (hv) {
      // 一个声明可列出多个尾部字段，按逗号拆分后依次识别。
      auto kv = ceph::split(hv, ",");
      for (auto k = kv.begin(); k != kv.end(); k = std::next(k)) {
	/* a checksum trailer resembles "x-amz-checksum-crc32" and
	 * we need "CRC32", for known checksum types */
	// 从字段名提取算法，跳过无关或无法识别的尾部字段。
	auto type = cksum::parse_cksum_type_hdr(*k);
	// 第一个已知算法即可决定过滤器类型，无需等到读完请求体。
	if (type != cksum::Type::none) {
	  return cksum_hdr_t("HTTP_X_AMZ_CHECKSUM_ALGORITHM",
			     cksum::to_uc_string(type).data());
	}
      }
    }
    /* for requests not sending a trailer, we could just have (golang sdk v2)
     * a checksum header and payload */
    // 最后按描述表顺序查找直接携带校验值的请求头。
    for (const auto& ck_desc : cksum::Cksum::checksums) {
      // 用表中的大写名称构造环境键，避免依赖请求头到达顺序。
      auto aws_hdr_name = fmt::format("HTTP_X_AMZ_CHECKSUM_{}", ck_desc.name_uc);
      auto hv = env.get(aws_hdr_name.c_str());
      // 首个存在的值头决定算法，返回静态表内的名称而非临时键的指针。
      if (hv) {
	return cksum_hdr_t("HTTP_X_AMZ_CHECKSUM_ALGORITHM", ck_desc.name_uc);
      }
    }
    // 所有来源均未命中，交由调用方决定是否使用会话算法。
    return cksum_hdr_t(nullptr, nullptr);
  } /* cksum_algorithm_hdr */

  // 初始化分段上传时，从请求环境提取供后续各段沿用的算法。
  static inline cksum::Type
  multipart_cksum_algo(const RGWEnv& env) {
    /* AWS has shifted to "strong" integrity checking by default,
     * we may define policy in future */
    // 缺少声明时保留 none，表示没有选定校验算法。
    cksum::Type cksum_algo{cksum::Type::none};
    // 与普通上传共用算法来源的优先级。
    auto algo_hdr = rgw::putobj::cksum_algorithm_hdr(env);
    // 有名称才解析，未知名称在此也得到 none。
    if (algo_hdr.second) {
      cksum_algo = rgw::cksum::parse_cksum_type(algo_hdr.second);
    }
    return cksum_algo;
  }

  // 同时返回解码后的摘要和借用请求环境的原文视图，后者保留可能的分段后缀。
  using GetHeaderCksumResult = std::pair<cksum::Cksum, std::string_view>;

  // 先确定算法再按其名称查找值头，缺值时仍可返回已知算法。
  static inline GetHeaderCksumResult get_hdr_cksum(const RGWEnv& env) {
    cksum::Type cksum_type{cksum::Type::none};
    // 从环境中解析算法来源，尚未获取摘要文本。
    auto algo_hdr = cksum_algorithm_hdr(env);
    // 只有同时拿到键名和算法名才拼接值头。
    if (algo_hdr.first) {
      if (algo_hdr.second) {
	cksum_type = cksum::parse_cksum_type(algo_hdr.second);
	// 这里直接使用所获算法名作为后缀。
	auto hk = fmt::format("HTTP_X_AMZ_CHECKSUM_{}", algo_hdr.second);
	auto hv = env.get(hk.c_str());
	// 找到值时保留原文，构造摘要本身不报告解码是否成功。
	if (hv) {
	  return
	    GetHeaderCksumResult(cksum::Cksum(cksum_type, hv,
				   cksum::Cksum::CtorStyle::from_armored),
				 std::string_view(hv, std::strlen(hv)));
	}
      }
    }
    // 空视图表示未取得值，此时不能把摘要数组当作已填充的数据。
    return GetHeaderCksumResult(cksum::Cksum(cksum_type), "");
  } /* get_hdr_cksum */

  /* CompleteMultipartUpload can have a checksum value but unlike
   * PutObject, it won't have a checksum algorithm header, so we
   * need to search for one */
  // 完成分段上传时可只带值头，直接枚举算法寻找客户端声明的结果。
  static inline GetHeaderCksumResult find_hdr_cksum(const RGWEnv& env) {
    // 从 none 的后一项开始，排除无算法标记和末尾计数项。
    for (int16_t ix = int16_t(cksum::Type::none) + 1;
	 ix < uint16_t(cksum::Type::COUNT); ++ix) {
      const auto cksum_type = cksum::Type(ix);
      // 逐一拼出协议值头对应的环境键。
      auto hk = fmt::format("HTTP_X_AMZ_CHECKSUM_{}", to_uc_string(cksum_type));
      auto hv = env.get(hk.c_str());
      // 首个命中即返回，完成操作用原文视图与合并结果比对。
      if (hv) {
	return
	  GetHeaderCksumResult(cksum::Cksum(cksum_type, hv,
				 cksum::Cksum::CtorStyle::from_armored),
			       std::string_view(hv, std::strlen(hv)));
      }
    }
    // 未找到时返回空原文，完成操作可跳过客户端值比对。
    return GetHeaderCksumResult(cksum::Cksum(cksum::Type::none), "");
  } /* find_hdr_cksum */

  // 解析分段校验模式，算法与模式能否搭配由初始化操作另行检查。
  static inline uint16_t
  parse_cksum_flags(cksum::Type t, boost::optional<const std::string &> type_hdr)  {
    uint16_t cksum_flags{0};
    // 显式给出但无法识别的模式保留零标志，不走缺省推导。
    if (type_hdr) {
      // 整对象模式按拼接后的数据定义校验值。
      if (boost::algorithm::iequals(*type_hdr, "full_object")) {
	cksum_flags |= cksum::Cksum::FLAG_FULL_OBJECT;
      }
      // 复合模式按各分段摘要的拼接结果定义校验值。
      if (boost::algorithm::iequals(*type_hdr, "composite")) {
	cksum_flags |= cksum::Cksum::FLAG_COMPOSITE;
      }
    } else {
      /* if the client sent a checksum algorithm header but not a "type" header,
       * we can select the matching type */
      // 只有省略模式头时，才根据算法选择默认模式。
      cksum_flags |= cksum_flags_of(t);
    }
    return cksum_flags;
  } /* parse_cksum_flags */

  // PutObj filter for streaming checksums
  // 上传操作持有此过滤器，在压缩和加密前累计请求数据的摘要。
  class RGWPutObj_Cksum : public rgw::putobj::Pipe {

    // 实际计算算法来自当前请求或分段会话。
    cksum::Type _type;
    // 保存调用方传入的模式位，结束时写入结果。
    uint16_t flags;
    // 每个过滤器独占一份跨数据块累计的算法状态。
    cksum::DigestVariant dv;
    // 借用 dv 内部实例，生命周期随过滤器结束。
    cksum::Digest* _digest;
    // 类型初始为 none，首次收尾后缓存本次计算的结果。
    cksum::Cksum _cksum;
    // 保留算法来源和名称，稍后再从环境查实际值。
    cksum_hdr_t cksum_hdr;

  public:

    // 布尔值只表示文本匹配，结果引用依赖过滤器存活。
    using VerifyResult = std::tuple<bool, const cksum::Cksum&>;

    // 返回空指针表示无需校验，无法解析请求算法时抛出参数异常。
    static std::unique_ptr<RGWPutObj_Cksum> Factory(
      rgw::sal::DataProcessor* next, const RGWEnv&,
      rgw::cksum::Type override_type, uint16_t cksum_flags);

    // 借用下游处理器并绑定算法、模式和查询头信息。
    RGWPutObj_Cksum(rgw::sal::DataProcessor* next, rgw::cksum::Type _type,
		    uint16_t _flags, cksum_hdr_t&& _hdr);
    // 禁止复制，避免内部指针仍指向原过滤器的算法实例。
    RGWPutObj_Cksum(RGWPutObj_Cksum& rhs) = delete;
    // 成员随过滤器销毁，下游处理器由外部管理。
    ~RGWPutObj_Cksum() {}

    // 返回当前数据流实际采用的算法。
    cksum::Type type() { return _type; }
    // 暴露借用的计算接口，调用者不负责释放。
    cksum::Digest* digest() const { return _digest; }
    // 只读取缓存，调用本接口不会触发摘要收尾。
    const cksum::Cksum& cksum() { return _cksum; };

    // 返回算法头信息，供上传操作记录校验结果。
    const cksum_hdr_t& header() const {
      return cksum_hdr;
    }

    // 请求体全部送入后生成一次结果，重复校验可直接读取缓存。
    const cksum::Cksum& finalize() {
      // 将累计状态输出到带算法标识的摘要对象。
      _cksum = finalize_digest(_digest, _type);
      // 这里整体替换构造时的标志，传入零时连默认的版本位也会清除。
      _cksum.flags = flags; // n.b., this may clear the COMPOSITE flag
      return _cksum;
    }

    // 延迟到校验时查询请求环境，才能读到随请求体尾部到达的值。
    const char* expected(const RGWEnv& env) {
      // 缺少算法名时无法确定值头的键。
      if (cksum_hdr.second) {
	// 用算法名定位校验值头，与声明算法的头分开查询。
	auto hk = fmt::format("HTTP_X_AMZ_CHECKSUM_{}", cksum_hdr.second);
	auto hv = env.get(hk.c_str());
	// 直接借用环境中的值，键不存在时返回空指针。
	return hv;
      }
      return nullptr;
    }

    // 比较客户端文本和计算值，同时向操作层交回可写入属性的摘要。
    VerifyResult verify(const RGWEnv& env) {
      // 初次校验才结束计算，已生成结果时避免再次调用底层 Final。
      if (_cksum.type == cksum::Type::none) [[likely]] {
	(void) finalize();
      }
      // 此时再读取期望值，兼容普通请求头和已提取的尾部字段。
      auto hv = expected(env);
      // 对原始摘要做 Base64 编码，与协议中的文本格式对齐。
      auto cv = _cksum.to_armor();
      // 缺值也返回假，PUT 另行放行未提供期望值的情况，POST 直接检查此布尔值。
      return VerifyResult(cksum_hdr.first &&
			  hv && !std::strcmp(hv, cv.c_str()),
			  _cksum);
    }

    // 按到达顺序累计数据，逻辑偏移以字节为单位原样传给下游。
    int process(bufferlist &&data, uint64_t logical_offset) override;

  }; /* RGWPutObj_Cksum */

} // namespace rgw::putobj
