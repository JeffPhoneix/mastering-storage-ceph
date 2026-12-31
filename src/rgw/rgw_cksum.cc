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

#include "rgw_cksum.h"
#include "rgw_cksum_digest.h"
#include <cstdint>
#include <memory>
#include <utility>
#include "rgw_crc_digest.h"

extern "C" {
#include "madler/crc64nvme.h"
#include "madler/crc32iso_hdlc.h"
#include "madler/crc32iscsi.h"
#include "spdk/crc64.h"
} // extern "C"

namespace rgw::cksum {

  // 合并前缀和新分段的 CRC，形参 len1 实际传入右侧分段的数据字节数。
  std::optional<Cksum>
  combine_crc_cksum(const Cksum& ck1, const Cksum& ck2, uintmax_t len1)
  {
    // 默认没有合并结果，失败时保留空值以区别于合法的零值 CRC。
    std::optional<rgw::cksum::Cksum> ck3;
    // 两边必须使用同一 CRC 算法，仅摘要长度相等不足以合并。
    if ((ck1.type != ck2.type) ||
	!ck1.crc()) {
      goto out;
    }

    // 按算法选择整数宽度以及对应的 CRC 合并函数。
    switch(ck1.type) {
    case cksum::Type::crc64nvme:
      {
	/* due to AWS (and other) convention, the at-rest
	 * digest is byteswapped (on LE?);  restore the
	 * defined byte order before combining */
	// 取出前缀的八字节摘要，反转字节顺序供合并函数计算。
	auto cck1 =
	  rgw::digest::byteswap(std::get<uint64_t>(*ck1.get_crc()));
	// 右侧摘要也按相同方式转换，两个输入的先后顺序决定拼接次序。
	auto cck2 =
	  rgw::digest::byteswap(std::get<uint64_t>(*ck2.get_crc()));
	/* madler crcany */
	// 右段长度决定前缀 CRC 要跨过多少字节，无需重读两段数据。
	auto cck3 = crc64nvme_comb(cck1, cck2, len1);
	/* and byteswap */
	// 把合并值转回摘要使用的字节顺序，供下一轮继续合并。
	cck3 = rgw::digest::byteswap(cck3);
	/* convert to a Cksum, no ascii armor */
	// 直接复制八个结果字节，留到生成协议字段时再编码。
	ck3 = Cksum(ck1.type, (char*) &cck3, Cksum::CtorStyle::raw);
      }
      break;
    // 两种四字节 CRC 共用取值和回写步骤。
    case cksum::Type::crc32:
    case cksum::Type::crc32c:
      {
	uint32_t cck3;
	// 按四字节整数读取并反转已累计的前缀。
	auto cck1 =
	  rgw::digest::byteswap(std::get<uint32_t>(*ck1.get_crc()));
	// 新段也从存储形式还原为合并函数的输入。
	auto cck2 =
	  rgw::digest::byteswap(std::get<uint32_t>(*ck2.get_crc()));
	/* madler crcany */
	// 虽然宽度相同，两个算法使用的多项式不同。
	switch (ck1.type) {
	case cksum::Type::crc32:
	  // 普通 CRC32 使用 ISO HDLC 的合并规则。
	  cck3 =  crc32iso_hdlc_comb(cck1, cck2, len1);
	  break;
	case cksum::Type::crc32c:
	  // CRC32C 使用 iSCSI 的合并规则，长度仍取新段的字节数。
	  cck3 =  crc32iscsi_comb(cck1, cck2, len1);
	  break;
	default:
	  // 外层分支已把输入限定为这两种算法。
	  std::unreachable();
	}
        /* and byteswap */
	// 恢复摘要字节顺序，使结果能作为下一轮的左侧输入。
	cck3 = rgw::digest::byteswap(cck3);
	/* convert to a Cksum, no ascii armor */
	// 沿用原算法标识，避免后续把 CRC32C 当作 CRC32。
	ck3 = Cksum(ck1.type, (char*) &cck3, Cksum::CtorStyle::raw);
      }
      break;
    // 未实现合并的算法不生成替代摘要。
    default:
      break;
    };

  out:
    return ck3;
  }

  /* the checksum of the final object is a checksum (of the same type,
   * presumably) of the concatenated checksum bytes of the parts, plus
   * "-<num-parts>.  See
   * https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html#large-object-checksums
   */
  // 复合校验按分段顺序对各段的原始摘要再做一次摘要。
  class DigestCombiner : public Combiner
  {
    // 变体持有本次合并的算法实例和累计状态。
    DigestVariant dv;
    // 指针借用变体中的实例，不能脱离当前合并器使用。
    Digest* digest{nullptr};

  public:
    // 先构造算法实例，再从已就位的变体取得统一接口。
    DigestCombiner(cksum::Type t)
      : Combiner(t),
	dv(digest_factory(t)),
	digest(get_digest(dv))
    {}
    // 每段只贡献固定长度的摘要，原始分段大小不参与计算。
    virtual void append(const Cksum& cksum, uint64_t ignored) {
      // 截取算法规定的有效字节，排除固定数组的剩余空间。
      auto ckr = cksum.raw();
      // 顺序追加二进制摘要，不能把各段的 Base64 文本拼起来计算。
      digest->Update((unsigned char *)ckr.data(), ckr.length());
    }
    // 结束累计并标明复合结果，分段数后缀由调用方另行拼接。
    virtual Cksum final() {
      // 使用构造时选定的算法标记最终摘要。
      auto cksum = finalize_digest(digest, get_type());
      // 同时置合并位和复合位，供 composite() 判断是否需要后缀。
      cksum.flags |= Cksum::COMPOSITE_MASK;
      return cksum;
    }
  }; /* Digest */

  /* the checksum of the final object is an "ordinary" (full object) checksum,
   * synthesized from the CRCs of the component checksums
   */
  // 逐段扩展前缀 CRC，得到按原数据顺序拼接后的整对象校验值。
  class CRCCombiner : public Combiner
  {
    // 保存已接收分段的累计值，首次追加前类型为 none。
    Cksum cksum;
    // 用独立标志区分尚未追加与累计 CRC 恰好为零。
    bool once{false};
  public:
    // 基类记录目标算法，累计值由首段提供。
    CRCCombiner(cksum::Type t)
      : Combiner(t)
    {}
    // 调用方按分段顺序传入已核对算法的摘要和该段的字节数。
    virtual void append(const Cksum& rhs, uint64_t part_size) {
      // 首段本身就是当前完整前缀，无需与空摘要合并。
      if (! once) {
	// save the first part checksum
	// 复制首段结果和标志，不借用分段元数据中的对象。
	cksum = rhs;
	// 后续分段都走增量合并路径。
	once = true;
      } else {
	// combine the next partial checksum into cksum
	// 这里直接解引用，依赖 try_sum_part_cksums 在追加前排除算法不一致的分段。
	cksum = *combine_crc_cksum(cksum, rhs, part_size);
      }
    }
    // 返回累计值，调用方应先追加至少一个分段。
    virtual Cksum final() {
      // 按位追加整对象和合并标志，单段时首段原有的标志也会保留。
      cksum.flags |= Cksum::FULL_OBJECT_MASK;
      return cksum;
    }
  }; /* CRCCombine */

  // 工厂仅按算法分派，传入的模式标志不参与选择。
  std::unique_ptr<Combiner> CombinerFactory(cksum::Type t, uint16_t flags)
  {
    switch(t) {
    // 即使 CRC32 或 CRC32C 请求了复合模式，也会进入整对象合并器。
    case cksum::Type::crc32:
    case cksum::Type::crc32c:
    case cksum::Type::crc64nvme:
      return std::unique_ptr<Combiner>(new CRCCombiner(t));
    default:
      // 其余算法走摘要拼接路径，调用方须预先排除 none。
      return std::unique_ptr<Combiner>(new DigestCombiner(t));
    };
  }

} // namespace rgw::cksum
