// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_OTP_TYPES_H
#define CEPH_CLS_OTP_TYPES_H

#include "include/encoding.h"
#include "include/types.h"


// 此常量声明仓库容量，当前设置方法未按它限制目录大小。
#define CLS_OTP_MAX_REPO_SIZE 100

class JSONObj;
namespace ceph { class Formatter; }

namespace rados {
  namespace cls {
    namespace otp {

      // 配置中的口令算法标记，当前校验入口直接使用时间口令算法。
      enum OTPType {
        // 未知类型占用零值。
        OTP_UNKNOWN = 0,
        // 保留计数型口令的编码值，当前没有对应校验分支。
        OTP_HOTP = 1,  /* unsupported */
        // 时间型口令是新配置的默认选择。
        OTP_TOTP = 2,
      };

      // 标明文本种子应按哪种格式转换为字节。
      enum SeedType {
        // 格式未知时服务端仍尝试十六进制解析。
        OTP_SEED_UNKNOWN = 0,
        // 每对十六进制数字表示一个种子字节。
        OTP_SEED_HEX = 1,
        // 显式选择 Base32 才使用对应解码器。
        OTP_SEED_BASE32 = 2,
      };

      // 同一份配置用于设置请求、实例存储和配置查询回复。
      struct otp_info_t {
        // 算法标志参与序列化，校验方法未据此分派。
        OTPType type{OTP_TOTP};
        // 对象内设备标识，同时用于目录和实例键。
        std::string id;
        // 保留原始种子文本，供配置导出和重新解析。
        std::string seed;
        // 指定文本编码，默认值在解析时走十六进制分支。
        SeedType seed_type{OTP_SEED_UNKNOWN};
        // 二进制种子随实例保存，校验时连同实际字节数交给库。
        ceph::buffer::list seed_bin; /* parsed seed, built automatically by otp_set_op,
                              * not being json encoded/decoded on purpose
                              */
        // 以秒表示时间偏移，计算当前步号时从服务端秒数中减去。
        int32_t time_ofs{0};
        // 每步持续的秒数，零值在校验和历史裁剪时按库默认值解释。
        uint32_t step_size{30}; /* num of seconds foreach otp to test */
        // 传给校验库的相邻步数范围，不控制每步可尝试次数。
        uint32_t window{2}; /* num of otp after/before start otp to test */

        // 直接构造时保留字段初值，后续解码可覆盖这些值。
        otp_info_t() {}

        // 二进制格式同时保存种子文本和解析结果。
        void encode(ceph::buffer::list &bl) const {
          ENCODE_START(1, 1, bl);
          // 将算法编号固定为一个字节，避免依赖枚举的内存宽度。
          encode((uint8_t)type, bl);
          /* if we ever implement anything other than TOTP
           * then we'll need to branch here */
          encode(id, bl);
          encode(seed, bl);
          // 种子格式也占一个字节，紧随其后的是实际种子数据。
          encode((uint8_t)seed_type, bl);
          encode(seed_bin, bl);
          // 末尾依次保存秒偏移、步长秒数和搜索步数。
          encode(time_ofs, bl);
          encode(step_size, bl);
          encode(window, bl);
          ENCODE_FINISH(bl);
        }
        // 从请求、回复或实例值中还原同一种配置布局。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START(1, bl);
          uint8_t t;
          // 先按单字节读取，再转换为算法枚举。
          decode(t, bl);
          type = (OTPType)t;
          decode(id, bl);
          decode(seed, bl);
          uint8_t st;
          // 按线上的单字节表示恢复种子类型。
          decode(st, bl);
          seed_type = (SeedType)st;
          // 直接读取已编码的字节串，设置方法会另行解析文本。
          decode(seed_bin, bl);
          // 时间参数按原值还原，解码阶段允许零步长。
          decode(time_ofs, bl);
          decode(step_size, bl);
          decode(window, bl);
          DECODE_FINISH(bl);
        }
        // 为设备元数据输出文本配置，省略解析得到的二进制副本。
        void dump(ceph::Formatter *f) const;
        // 从元数据恢复配置字段，种子转换由设置方法执行。
        void decode_json(JSONObj *obj);
      };
      WRITE_CLASS_ENCODER(rados::cls::otp::otp_info_t)

      // 业务结论独立于对象类方法的返回码。
      enum OTPCheckResult {
        // 没有可回查的记录，例如记录已过期。
        OTP_CHECK_UNKNOWN = 0,
        // 口令通过验证且步号已前进。
        OTP_CHECK_SUCCESS = 1,
        // 已受理但校验未通过，包括重复使用步号。
        OTP_CHECK_FAIL = 2,
      };

      // 尝试历史和回查回复共用同一条记录格式。
      struct otp_check_t {
        // 查询使用的关联令牌，记录不保存用户输入的口令。
        std::string token;
        // 命中时为尝试时刻，未知结果使用查询时刻。
        ceph::real_time timestamp;
        // 默认未知，实际受理后才写入成功或失败。
        OTPCheckResult result{OTP_CHECK_UNKNOWN};

        // 将令牌和时刻与单字节结论一起保存。
        void encode(ceph::buffer::list &bl) const {
          ENCODE_START(1, 1, bl);
          encode(token, bl);
          encode(timestamp, bl);
          encode((char)result, bl);
          ENCODE_FINISH(bl);
        }
        // 按相同顺序读回历史条目或回复中的记录。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START(1, bl);
          decode(token, bl);
          decode(timestamp, bl);
          uint8_t t;
          // 将单字节状态恢复为业务枚举。
          decode(t, bl);
          result = (OTPCheckResult)t;
          DECODE_FINISH(bl);
        }
      };
      WRITE_CLASS_ENCODER(rados::cls::otp::otp_check_t)

      // 提供整表编码结构，当前对象类实际按目录和实例分键存储。
      struct otp_repo_t {
        // 每个字符串键映射到一份配置，不含实例的校验历史。
        std::map<std::string, otp_info_t> entries;

        // 新建仓库时映射为空。
        otp_repo_t() {}

        // 将全部键和配置作为一个版本段编码。
        void encode(ceph::buffer::list &bl) const {
          ENCODE_START(1, 1, bl);
          encode(entries, bl);
          ENCODE_FINISH(bl);
        }
        // 从整表格式还原映射，不读取对象类的目录键。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START(1, bl);
          decode(entries, bl);
          DECODE_FINISH(bl);
        }
      };
      WRITE_CLASS_ENCODER(rados::cls::otp::otp_repo_t)
    }
  }
}

WRITE_CLASS_ENCODER(rados::cls::otp::otp_info_t)
WRITE_CLASS_ENCODER(rados::cls::otp::otp_check_t)
WRITE_CLASS_ENCODER(rados::cls::otp::otp_repo_t)

#endif
