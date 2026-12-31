// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOCK_TYPES_H
#define CEPH_CLS_LOCK_TYPES_H

#include "include/encoding.h"
#include "include/types.h"
#include "include/utime.h"
#include "msg/msg_types.h"
#include "include/rados/cls_traits.hpp"

/* lock flags */
// 允许创建或续约，已有同一持有者时重新计算期限。
#define LOCK_FLAG_MAY_RENEW 0x1    /* idempotent lock acquire */
// 只允许续约，旧项缺失或已过期时失败，两种续约位互斥。
#define LOCK_FLAG_MUST_RENEW 0x2   /* lock must already be acquired */

// 这些数值以单字节进入请求、属性和查询回复。
enum class ClsLockType {
  // 缺少属性时的默认模式，不能用于申请。
  NONE                = 0,
  // 普通独占只允许一份有效记录，释放后保留对象。
  EXCLUSIVE           = 1,
  // 共享者使用同一标签，各自保存租期。
  SHARED              = 2,
  // 临时独占释放时会删除承载对象，应使用专用对象。
  EXCLUSIVE_EPHEMERAL = 3, /* lock object is removed @ unlock */
};

inline const char *cls_lock_type_str(ClsLockType type)
{
    switch (type) {
      case ClsLockType::NONE:
	return "none";
      case ClsLockType::EXCLUSIVE:
	return "exclusive";
      case ClsLockType::SHARED:
	return "shared";
      case ClsLockType::EXCLUSIVE_EPHEMERAL:
	return "exclusive-ephemeral";
      default:
	return "<unknown>";
    }
}

// 两种独占类型都拒绝与其他持有者共存。
inline bool cls_lock_is_exclusive(ClsLockType type) {
  return ClsLockType::EXCLUSIVE == type || ClsLockType::EXCLUSIVE_EPHEMERAL == type;
}

// 只有临时独占允许在锁耗尽时清理整个对象。
inline bool cls_lock_is_ephemeral(ClsLockType type) {
  return ClsLockType::EXCLUSIVE_EPHEMERAL == type;
}

// 请求只接受三种实际模式，排除 NONE 和未知编码。
inline bool cls_lock_is_valid(ClsLockType type) {
  return ClsLockType::SHARED == type ||
    ClsLockType::EXCLUSIVE == type ||
    ClsLockType::EXCLUSIVE_EPHEMERAL == type;
}

namespace rados {
  namespace cls {
    namespace lock {

      /*
       * locker_id_t: the locker id, needs to be unique in a single lock
       */
      // 持有者表在一个锁名内按实体与凭据联合索引。
      struct locker_id_t {
        // 普通申请取请求来源，强制解锁可指定目标实体。
        entity_name_t locker;   // locker's client name
	// 区分同一实体在同一共享锁下的多份记录。
	std::string cookie;          // locker's cookie.

        // 留给解码器或请求处理路径逐项填充。
        locker_id_t() {}
        // 删除路径用指定实体与凭据构造完整的查找键。
        locker_id_t(entity_name_t& _n, const std::string& _c) : locker(_n), cookie(_c) {}

        // 将联合键按实体在前、凭据在后的顺序编码。
        void encode(ceph::buffer::list &bl) const {
          ENCODE_START(1, 1, bl);
          // 键中无需地址，连接协议的变化不改变索引。
          encode(locker, bl);
          encode(cookie, bl);
          ENCODE_FINISH(bl);
        }
        // 从持有者表的键区恢复两部分身份。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
          // 读完实体后继续读凭据才能区分同一客户端的多条记录。
          decode(locker, bl);
          decode(cookie, bl);
          DECODE_FINISH(bl);
        }

        // 排序同时决定有序表查找时哪些键等价。
        bool operator<(const locker_id_t& rhs) const {
          // 只有实体相同时才按凭据字符串区分先后。
          if (locker == rhs.locker)
            return cookie.compare(rhs.cookie) < 0;
          // 不同实体直接按实体顺序排列，即使凭据相同也分开存放。
          if (locker < rhs.locker)
            return true;
          return false;
        }
        void dump(ceph::Formatter *f) const;
	friend std::ostream& operator<<(std::ostream& out,
					const locker_id_t& data) {
	  out << data.locker;
	  return out;
	}
        static std::list<locker_id_t> generate_test_instances();
      };
      WRITE_CLASS_ENCODER(locker_id_t)

      // 每个持有者单独保存租期和来源信息，换凭据时整体沿用。
      struct locker_info_t
      {
        // 服务端绝对截止时刻，按秒和纳秒表示，零表示永不过期。
        utime_t expiration;  // expiration: non-zero means epoch of locker expiration
        // 申请时保存的来源地址，供查询方识别持有者。
        entity_addr_t addr;  // addr: locker address
	// 由申请方提供的可选说明，不参与冲突检查。
	std::string description;  // description: locker description, may be empty

        // 支持先创建表项再解码或赋值。
        locker_info_t() {}
        // 新申请与续约都使用本次请求的信息构造表值。
        locker_info_t(const utime_t& _e, const entity_addr_t& _a,
                      const std::string& _d) :  expiration(_e), addr(_a), description(_d) {}

        // 特性位用于选择持有者地址的编码格式。
        void encode(ceph::buffer::list &bl, uint64_t features) const {
          ENCODE_START(1, 1, bl);
          // 保存绝对期限，读取时无需重新计算租期起点。
          encode(expiration, bl);
          // 将调用方特性继续传给地址编码器。
          encode(addr, bl, features);
          encode(description, bl);
          ENCODE_FINISH(bl);
        }
        // 读回表值后由服务端按当前时间判断是否保留。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
          // 原样恢复截止时刻，解码本身不会延长租约。
          decode(expiration, bl);
          decode(addr, bl);
          decode(description, bl);
          DECODE_FINISH(bl);
        }
        void dump(ceph::Formatter *f) const;
	friend std::ostream& operator<<(std::ostream& out,
					const locker_info_t& data) {
	  using ceph::operator <<;
	  out << "{addr:" << data.addr << ", exp:";

	  const auto& exp = data.expiration;
	  if (exp.is_zero()) {
	    out << "never}";
	  } else {
	    out << exp.to_real_time() << "}";
	  }

	  return out;
	}
        static std::list<locker_info_t > generate_test_instances();
      };
      WRITE_CLASS_ENCODER_FEATURES(locker_info_t)

      // 一个锁名对应一份属性值，锁名已经包含在属性键内。
      struct lock_info_t {
	// 表中保存每份租约，读出时还需剔除已到期项。
	std::map<locker_id_t, locker_info_t> lockers; // map of lockers
        // 模式由全部持有者共用，表清空后仍可保留上次模式。
        ClsLockType lock_type;                   // lock type (exclusive / shared)
	// 还有有效记录时新申请和续约必须匹配这个标签。
	std::string tag;                              // tag: operations on lock can only succeed with this tag
                                                 //      as long as set of non expired lockers
                                                 //      is bigger than 0.

        // 整表与锁级元数据共同构成一次属性写入的内容。
        void encode(ceph::buffer::list &bl, uint64_t features) const {
          ENCODE_START(1, 1, bl);
          // 特性位经映射值传到每个持有者的地址编码器。
          encode(lockers, bl, features);
          // 固定用一个字节保存模式，避免依赖枚举的内存宽度。
          uint8_t t = (uint8_t)lock_type;
          encode(t, bl);
          encode(tag, bl);
          ENCODE_FINISH(bl);
        }
        // 按持久化顺序解出表、模式和标签。
        void decode(ceph::buffer::list::const_iterator &bl) {
          DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
          // 先恢复所有持有者，后续过滤才知道锁是否仍被占用。
          decode(lockers, bl);
          uint8_t t;
          decode(t, bl);
          // 字节转为枚举不执行请求模式校验。
          lock_type = (ClsLockType)t;
          decode(tag, bl);
          DECODE_FINISH(bl);
        }

        // 属性缺失时以空表、空标签和未指定模式开始。
        lock_info_t() : lock_type(ClsLockType::NONE) {}
        void dump(ceph::Formatter *f) const;
        static std::list<lock_info_t > generate_test_instances();
      };
      WRITE_CLASS_ENCODER_FEATURES(lock_info_t);
    }
  }
}

#endif
