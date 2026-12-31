// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <stdint.h>
#include <string>
#include <string_view>
#include <array>
#include <iterator>
#include <tuple>
#include <variant>
#include <boost/algorithm/string.hpp>
#include "fmt/format.h"
#include "common/armor.h"
#include <boost/algorithm/hex.hpp>
#include "rgw_hex.h"
#include "rgw_b64.h"

#include "include/buffer.h"
#include "include/encoding.h"

namespace rgw { namespace cksum {

  // 枚举值既写入对象属性又直接用作描述表下标，已有编号和表项顺序必须对应。
  enum class Type : uint16_t
  {
      none = 0,  /* must be first for initial loop value */
      crc32,     /* !cryptographic, but AWS supports */
      crc32c,    /* !cryptographic, but AWS supports */
      xxhash3,   /* !cryptographic, but strong and very fast & AWS supports */
      sha1,      /* unsafe, but AWS supports */
      sha256,
      sha512,
      blake3,
      crc64nvme,
      md5,       /* unsafe, but AWS supports */
      xxhash64,  /* unsafe, but AWS supports */
      xxhash128, /* unsafe, but AWS supports */
      COUNT      /* must be last for use as a loop condition */
  };

  // 算法能力位与单个校验结果的模式位分开解释，零表示未标记能力。
  static constexpr uint16_t FLAG_NONE =       0x0000;
  // 标记使用 AWS 校验头命名的算法。
  static constexpr uint16_t FLAG_AWS_CKSUM =  0x0001;
  // 标记可按 CRC 数值读取并合并的算法。
  static constexpr uint16_t FLAG_CRC =        0x0002;

  // 描述同一算法在请求、响应和二进制属性中的名称及长度。
  class Desc
  {
  public:
    // 反查名称时返回的算法编号。
    const Type type;
    // 小写名称用于构造响应头后缀。
    const char* name;
    // 大写名称用于请求环境键和 XML 元素名。
    const char* name_uc;
    // 原始摘要的有效字节数，也限定持久化长度。
    const uint16_t digest_size;
    // 为原始摘要的 Base64 文本预留的字节数。
    const uint16_t armored_size;
    // 组合记录协议命名和 CRC 能力。
    const uint16_t flags;

    // 每三个输入字节对应四个字符，整除时此公式仍多留一组。
    constexpr uint16_t to_armored_size(uint16_t sz) {
      return sz / 3 * 4 + 4;
    }

    // 在构造描述表时从原始字节数推导文本空间，避免调用方各自计算。
    constexpr Desc(Type _type, const char* _name, const char* _name_uc,
		   uint16_t _size, uint16_t _flags)
      : type(_type), name(_name), name_uc(_name_uc),
	digest_size(_size),
	armored_size(to_armored_size(digest_size)),
	flags(_flags)
      {}

    // 检查该算法能否按 AWS 校验头命名。
    constexpr bool aws() const {
      return (flags & FLAG_AWS_CKSUM);
    }
  }; /* Desc */

  namespace  ba = boost::algorithm;

  // 把算法、定长存储中的有效摘要和分段模式一起传给对象属性及协议层。
  class Cksum {
  public:
    // 按 Type 编号排列，COUNT 只作上界，不能用作下标。
    static constexpr std::array<Desc, 12> checksums =
    {
      // 无算法项不占摘要字节，供默认构造和名称查找失败时使用。
      Desc(Type::none, "none", "NONE", 0, FLAG_NONE),
      // 两种四字节 CRC 都支持 AWS 命名和数值合并。
      Desc(Type::crc32, "crc32", "CRC32", 4, FLAG_AWS_CKSUM|FLAG_CRC),
      Desc(Type::crc32c, "crc32c", "CRC32C", 4, FLAG_AWS_CKSUM|FLAG_CRC),
      Desc(Type::xxhash3, "xxhash3", "XXHASH3", 8, FLAG_AWS_CKSUM),
      Desc(Type::sha1, "sha1", "SHA1", 20, FLAG_AWS_CKSUM),
      Desc(Type::sha256, "sha256", "SHA256", 32, FLAG_AWS_CKSUM),
      Desc(Type::sha512, "sha512", "SHA512", 64, FLAG_AWS_CKSUM),
      // BLAKE3 有计算实现，但没有 AWS 命名标记。
      Desc(Type::blake3, "blake3", "BLAKE3", 32, FLAG_NONE),
      // CRC64NVME 的八字节宽度决定合并时采用六十四位整数。
      Desc(Type::crc64nvme, "crc64nvme", "CRC64NVME", 8, FLAG_AWS_CKSUM|FLAG_CRC),
      Desc(Type::md5, "md5", "MD5", 16, FLAG_AWS_CKSUM),
      Desc(Type::xxhash64, "xxhash64", "XXHASH64", 8, FLAG_AWS_CKSUM),
      Desc(Type::xxhash128, "xxhash128", "XXHASH128", 16, FLAG_AWS_CKSUM),
    };

    // 最大容量由 SHA512 的六十四字节输出决定。
    static constexpr uint16_t max_digest_size = 64;
    // 所有算法共用固定数组，只有描述表指定的前缀有效。
    using value_type = std::array<unsigned char, max_digest_size>;

    // 结果没有附加标志时使用零，旧版属性解码也会得到零。
    static constexpr uint16_t FLAG_CKSUM_NONE =           0x0000;
    // 结果上的版本位影响分段类型判定，编码结构版本由 encode 单独写入。
    static constexpr uint16_t FLAG_V2 =             0x0001; // struct_v >= 2
    // 记录按分段摘要拼接计算的模式，单个分段也可携带此位。
    static constexpr uint16_t FLAG_COMPOSITE =      0x0002;
    // 记录按整对象数据计算的模式。
    static constexpr uint16_t FLAG_FULL_OBJECT =    0x0004;
    // 标记结果已经过分段合并，区别于只带模式的单段摘要。
    static constexpr uint16_t FLAG_COMBINED =       0x0008;

    // 判定复合结果时要求合并位和复合位同时存在。
    static constexpr uint16_t COMPOSITE_MASK =
      (FLAG_COMBINED|FLAG_COMPOSITE);
    // CRC 合并收尾时同时设置合并位与整对象位。
    static constexpr uint16_t FULL_OBJECT_MASK =
      (FLAG_COMBINED|FLAG_FULL_OBJECT);

    // 决定有效长度、协议名称和可用的合并方法。
    Type type;
    // 保存二进制摘要，不能按以零结尾的字符串读取。
    value_type digest;
    // 随第二版属性保存，供读对象时恢复分段校验的语义。
    uint16_t flags;

    // 调用方必须指明输入是原始字节还是协议中的 Base64 字符串。
    enum class CtorStyle : uint8_t
    {
      raw = 0,
      from_armored,
    };

    // 默认类型 none 也用作上传过滤器尚未生成结果的标记。
    Cksum(Type _type = Type::none)
      : type(_type), flags(FLAG_V2)
    {}

    // 按输入表示填充摘要数组，调用者负责提供符合算法长度的数据。
    Cksum(Type _type, const char* _data, CtorStyle style)
      : type(_type), flags(FLAG_V2)
    {
      // 先查有效字节数，短摘要只使用数组前部。
      const auto& ckd = checksums[uint16_t(type)];
      switch (style) {
      // 文本输入以零结尾，解码目标限定为当前算法的摘要长度。
      case CtorStyle::from_armored:
      // 此处忽略解码返回值，构造成功不能证明客户端校验值匹配。
      (void) ceph_unarmor((char*) digest.begin(),
			  (char*) digest.begin() + ckd.digest_size,
			  _data,
			  _data + std::strlen(_data));
      break;
      // 原始输入可以含零字节，须至少提供描述表规定的长度。
      case CtorStyle::raw:
      default:
	memcpy((char*) digest.data(), (char*) _data, ckd.digest_size);
	break;
      };
    }

    // 取小写算法名，用于拼接 HTTP 字段名。
    const char* type_string() const {
      return (Cksum::checksums[uint16_t(type)]).name;
    }

    // 取大写协议名称，用于拼接 XML 元素名。
    const char* uc_type_string() const {
      return (Cksum::checksums[uint16_t(type)]).name_uc;
    }

    // 根据描述表判断响应是否可使用 AWS 校验头。
    const bool aws() const {
      return (Cksum::checksums[uint16_t(type)]).aws();
    }

    // CRC 能力只说明算法种类，历史分段结果仍可能是复合校验。
    const bool crc() const {
      return (Cksum::checksums[uint16_t(type)]).flags & FLAG_CRC;
    }

    // 读取结果标志中的版本位，以决定是否沿用旧分段语义。
    const bool v2() const {
      return flags & FLAG_V2;
    }

    // 仅有复合模式位的单个分段不能据此添加分段数后缀。
    const bool composite() const {
      /* treating COMPOSITE and FULL_OBJECT as flags has issues,
       * as does not doing it;  note that we cannot rely on crc()
       * to mean !COMPOSITE/FULL_OBJECT, as CRC32 and CRC32C
       * were deployed as digest checksums in 2023 (so we must be
       * prepared to find them on disk) and per AWS can still be
       * constructed as digests.
       *
       * invariant: FLAG_COMPOSITE is a property of /combined checksums/;
       * it propogates through encode/decode, but we expect only
       * logical combination/Combiner to set it */
      // 掩码相等要求两位同时置位，其他标志不影响判断。
      return ((flags & COMPOSITE_MASK) == COMPOSITE_MASK);
    }

    // 为 AWS 算法生成携带校验值的响应头名。
    std::string aws_name() const {
      return fmt::format("x-amz-checksum-{}", type_string());
    }

    // 扩展算法使用 RGW 自己的头名前缀。
    std::string rgw_name() const {
      return fmt::format("x-rgw-checksum-{}", type_string());
    }

    // 根据算法能力选择前缀，避免把扩展算法标为 AWS 算法。
    std::string header_name() const {
      return (aws()) ? aws_name() : rgw_name();
    }

    // 完成分段上传的 XML 响应用大写算法名区分校验元素。
    std::string element_name() const {
      return fmt::format("Checksum{}", uc_type_string());
    }

    // 借用有效摘要字节供复合计算，视图不能比当前对象存活更久。
    std::string_view raw() const {
      const auto& ckd = checksums[uint16_t(type)];
      // 显式指定视图长度，保留摘要内部的零字节。
      return std::string_view((char*) digest.begin(), ckd.digest_size);
    }

    // 直接对原始摘要做 Base64 编码，供上传比对和响应使用。
    std::string to_armor() const {
      std::string hs;
      const auto& ckd = checksums[uint16_t(type)];
      // 预先设置可写字符串长度，返回时沿用这个长度。
      hs.resize(ckd.armored_size);
      // 编码输入只覆盖有效摘要，排除固定数组尾部。
      ceph_armor((char*) hs.data(), (char*) hs.data() + ckd.armored_size,
		 (char*) digest.begin(), (char*) digest.begin() +
		 ckd.digest_size);
      return hs;
    }

    // 将有效字节转换为小写十六进制文本。
    std::string hex() const {
      std::string hs;
      const auto& ckd = checksums[uint16_t(type)];
      // 每字节需要两个字符，预留容量不改变字符串长度。
      hs.reserve(ckd.digest_size * 2 + 1);
      // 以有效长度作为终点，逐字符追加编码结果。
      ba::hex_lower(digest.begin(), digest.begin() + ckd.digest_size,
		    std::back_inserter(hs));
      return hs;
    }

    // 此处编码的是十六进制文本，协议值比对使用直接编码原始字节的 to_armor。
    std::string to_base64() const {
      return rgw::to_base64(hex());
    }

    // 给文本结果加上带花括号的算法名，便于区分相同长度的摘要。
    std::string to_string() const  {
      const auto& ckd = checksums[uint16_t(type)];
      return fmt::format("{{{}}}{}", ckd.name, to_base64());
    }


    // 用不同整数类型保留 CRC 宽度，供合并函数按算法取值。
    using crc_type = std::variant<uint32_t, uint64_t>;

    // 按当前内存字节排列读取 CRC，字节顺序转换留给合并函数。
    std::optional<crc_type> get_crc() const {
      std::optional<crc_type> res;
      const auto& ckd = checksums[uint16_t(type)];
      // 先检查算法能力，避免把同为八字节的 xxHash 当作 CRC。
      if (!crc()) {
	goto out;
      }
      // 按有效字节数决定变体分支，零值 CRC 也能正常返回。
      switch(ckd.digest_size) {
      case 4:
	{
	  uint32_t crc;
	  // 复制到四字节整数，避免对字节数组作未对齐的整数访问。
	  memcpy(&crc, (char*) digest.data(), sizeof(crc));
	  res = crc;
	}
	break;
      case 8:
	{
	  uint64_t crc;
	  // 八字节分支保留 CRC64NVME 的全部位。
	  memcpy(&crc, (char*) digest.data(), sizeof(crc));
	  res = crc;
	}
	break;
      // 未支持的宽度保留空结果。
      default:
	break;
      }
    out:
      return res;
    }

    // 将校验结果追加到属性缓冲链，供 RGW_ATTR_CKSUM 等元数据使用。
    void encode(buffer::list& bl) const {
      const auto& ckd = checksums[uint16_t(type)];
      // 写入第二版结构，最低兼容版本为一。
      ENCODE_START(2, 1, bl);
      // 先存算法编号，再存紧随其后的摘要字节数。
      encode(uint16_t(type), bl);
      encode(ckd.digest_size, bl);
      // 只追加有效二进制内容，分段数后缀属于响应文本。
      bl.append((char*)digest.data(), ckd.digest_size);
      // 第二版在原摘要后追加标志，使旧字段顺序不变。
      encode(flags, bl);
      ENCODE_FINISH(bl);
    }

    // 从属性迭代器恢复校验结果，兼容没有标志字段的旧格式。
    void decode(bufferlist::const_iterator& p) {
      DECODE_START(2, p);
      uint16_t tt;
      // 首个十六位字段是算法编号，随后复用临时变量读取长度。
      decode(tt, p);
      type = cksum::Type(tt);
      // 此处依赖编码端写入不超过数组容量的长度。
      decode(tt, p); /* <= max_digest_size */
      // 按记录中的字节数推进迭代器，下一字段才是标志。
      p.copy(tt, (char*)digest.data());
      // 第一版没有标志，清零使后续读取能按旧版分段规则判断。
      if (struct_v < 2) {
	flags = 0;
      } else {
	// 新格式恢复原有模式位，不按算法重新推断。
	decode(flags, p);
      }
      DECODE_FINISH(p);
    }
  }; /* Cksum */
  // 为包含校验结果的外层结构提供通用编解码入口。
  WRITE_CLASS_ENCODER(Cksum);

  // 可选值为空表示没有校验结果，与持有一个 none 类型对象有别。
  static inline const std::optional<rgw::cksum::Cksum> no_cksum{std::nullopt};

  /* XXX would like std::string view */
  // 从静态描述表借用小写名称，无需构造摘要对象。
  static inline std::string_view to_string(const Type type) {
    const auto& ckd = Cksum::checksums[uint16_t(type)];
    return ckd.name;
  }

  // 返回静态大写名称，供环境键查找和算法响应头使用。
  static inline std::string_view to_uc_string(const Type type) {
    const auto& ckd = Cksum::checksums[uint16_t(type)];
    return ckd.name_uc;
  }

  // 把协议算法名映射回内部编号。
  static inline Type parse_cksum_type(const char* name)
  {
    // 按表逐项比较，大小写差异不影响识别。
    for (const auto& ck : Cksum::checksums) {
      if (boost::iequals(ck.name, name))
	return ck.type;
    }
    // 未知名称与显式 none 共用返回值，由上层决定是否报错。
    return Type::none;
  } /* parse_cksum_type */

  // 分段初始化未指定模式时，根据算法推导默认标志。
  static inline uint16_t cksum_flags_of(Type t) {
    switch(t) {
    // 没有算法时不推导任何校验模式。
    case cksum::Type::none:
      return Cksum::FLAG_CKSUM_NONE;
      break;
    // 三种 CRC 默认选择整对象模式。
    case cksum::Type::crc64nvme:
    case cksum::Type::crc32:
    case cksum::Type::crc32c:
      return Cksum::FLAG_FULL_OBJECT;
      break;
    default:
      break;
    };
    // 其余算法默认对各段摘要做复合计算。
    return Cksum::FLAG_COMPOSITE;
  } /* cksum_flags_of */

  // 从尾部字段声明或表单字段名中提取校验算法。
  static inline Type parse_cksum_type_hdr(const std::string_view hdr_name) {
    auto pos = hdr_name.find("x-amz-checksum-", 0);
    // 未找到小写校验前缀时跳过该字段。
    if (pos == std::string::npos) {
      return Type::none;
    }
    // 排除字面量末尾的零字节，得到后缀起始偏移。
    constexpr int8_t psz = sizeof("x-amz-checksum-") - 1;
    // 只有前缀而没有算法名时返回 none。
    if ((hdr_name.size() - psz) > 0 ) {
      // 这里按固定前缀长度截取，要求规范字段名从首字符开始匹配。
      std::string ck_name{hdr_name.substr(psz)};
      // 将后缀转为以零结尾的字符串，再复用算法名解析。
      return parse_cksum_type(ck_name.c_str());
    }
    return Type::none;
  } /* parse_cksum_type_hdr */

  // 表单策略检查用此判断跳过算法声明和已识别校验值头的缺失条件检查。
  static inline bool is_checksum_hdr(const std::string_view hdr_name) {
    return hdr_name == "x-amz-checksum-algorithm" ||
      parse_cksum_type_hdr(hdr_name) != Type::none;
  } /* is_cksum_hdr */


  // 依次返回兼容性、算法名和模式名，供初始化操作报告不兼容组合。
  using PermittedCksumResult
  = std::tuple<bool, const std::string, const char*>;

  // 检查分段上传的算法与模式组合，具体错误码由 S3 参数解析层决定。
  static inline PermittedCksumResult
  permitted_cksum_algo_and_type(Type type, uint16_t cksum_flags) {
    // 没有启用算法时直接通过，不检查模式。
    if (type == Type::none) {
      return PermittedCksumResult(true, "", "");
    }
    // 只要有复合位就进入此分支，即使还带有其他模式位。
    if (cksum_flags & Cksum::FLAG_COMPOSITE) {
      // CRC64NVME 不允许使用复合模式。
      if (type == Type::crc64nvme) {
	return PermittedCksumResult(false, to_string(type), "COMPOSITE");
      }
      // CRC32 和 CRC32C 在此也可通过复合模式检查。
      return PermittedCksumResult(true, to_string(type), "COMPOSITE");
    }
    /* FULL_OBJECT */
    // 未设置复合位时按整对象模式判断，包括标志为零的情况。
    const auto& ckd = Cksum::checksums[uint16_t(type)];
    // 只有带 CRC 能力的算法能通过整对象模式检查。
    return
      PermittedCksumResult(
	(ckd.flags & cksum::FLAG_CRC), to_string(type), "FULL_OBJECT");
  }

  // 合并同算法 CRC，len2 是第二段数据的字节数，无法合并时返回空值。
  std::optional<Cksum>
  combine_crc_cksum(const Cksum& ck1, const Cksum& ck2, uintmax_t len2);

  /* wrap combine/digest checksums */
  // 完成分段上传时按顺序接收已核验类型的分段摘要，最后输出对象级结果。
  class Combiner
  {
    // 保存上传会话选定的算法，供最终结果标记类型。
    cksum::Type type;
  public:
    // 一个合并器在整个追加过程中使用同一目标算法。
    Combiner(cksum::Type t)
      : type(t) {}

    // 向派生实现提供构造时选定的算法。
    cksum::Type get_type() const { return type; }

    // 每轮传入一段摘要和该段数据字节数，调用者负责顺序与类型一致。
    virtual void append(const Cksum& cksum, uint64_t part_size) = 0;
    // 所有分段追加后返回二进制结果，协议后缀由调用方处理。
    virtual Cksum final() = 0;
    // 工厂返回基类所有权，销毁时一并释放具体合并器的累计状态。
    virtual ~Combiner() {}
  }; /* abstract Combiner */

  /* choose type-correct Combiner */
  // 按算法创建独占合并器，当前实现不依据 flags 切换路径。
  std::unique_ptr<Combiner>
  CombinerFactory(cksum::Type t, uint16_t flags);

  // 首项供调用方判断是否添加复合后缀，次项是协议中的类型名称。
  using ChecksumTypeResult = std::tuple<uint16_t, const char*>;

  // 在读取对象属性时结合是否分段、版本位及合并标志还原响应类型。
  static inline ChecksumTypeResult
  get_checksum_type(const Cksum& cksum, bool is_multipart) {
    /* non-multipart checksum */
    // 非分段对象统一报告整对象校验，无需分段数后缀。
    if (! is_multipart) {
      return ChecksumTypeResult(Cksum::FLAG_CKSUM_NONE, "FULL_OBJECT");
    }
    /* multipart cksum */
    // 带版本位的分段结果才依据合并掩码识别复合模式。
    if (cksum.v2()) [[likely]] {
      // 未同时设置合并位和复合位时按整对象报告。
      if (! cksum.composite()) {
	return ChecksumTypeResult(Cksum::FLAG_CKSUM_NONE, "FULL_OBJECT");
      }
      /* composite */
      /* fall through */
    }
    /* cksum predates the 2025 update that introduced CRC combining,
     * so it's a "composite" checksum regardless of the algorithm */
    // 旧版分段 CRC 也归为复合结果，不能仅凭算法推断为整对象。
    return ChecksumTypeResult(Cksum::FLAG_COMPOSITE, "COMPOSITE");
  } /* get_checksum_type */

  // 读取单段时依据该段保存的模式，不要求出现对象级合并标志。
  static inline ChecksumTypeResult
  get_part_checksum_type(const Cksum& cksum) {
    // 分段自身尚未合并，单独的复合位就足以报告该模式。
    if (cksum.flags & Cksum::FLAG_COMPOSITE) {
      return ChecksumTypeResult(Cksum::FLAG_COMPOSITE, "COMPOSITE");
    } else {
      // 缺少复合位时报告整对象模式。
      return ChecksumTypeResult(Cksum::FLAG_CKSUM_NONE, "FULL_OBJECT");
    }
  } /* get_part_checksum_type */

}} /* namespace */
