// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <list>
#include <vector>
#include <boost/container/flat_map.hpp>
#include "common/ceph_time.h"
#include "common/Formatter.h"

#include <fmt/format.h>

#include "rgw/rgw_basic_types.h"

#include "include/rados/cls_traits.hpp"

#include "cls_rgw_const.h"

// 删除建议要求从桶索引移除对应键。
#define CEPH_RGW_REMOVE 'r' // value 114
// 更新建议携带用于修正索引的目录项。
#define CEPH_RGW_UPDATE 'u' // value 117
// 建议操作的最高位单独表示是否请求写桶索引日志。
#define CEPH_RGW_DIR_SUGGEST_LOG_OP  0x80
// 取低七位后才能与删除或更新操作码比较。
#define CEPH_RGW_DIR_SUGGEST_OP_MASK 0x7f

// 分片暂时禁止写入时，守卫默认返回此错误码的负值。
#define CLS_RGW_ERR_BUSY_RESHARDING 2300 // also in rgw_common.h, don't change!

// 桶头和全局配置都未指定有效超时时间时，待定标签按此秒数过期。
constexpr uint64_t CEPH_RGW_DEFAULT_TAG_TIMEOUT = 120; // in seconds

class JSONObj;

using ceph::operator <<;

// 跨区同步用区域与可选位置键共同标识已经过的目标。
struct rgw_zone_set_entry {
  // 区域标识是旧格式也能单独表达的部分。
  std::string zone;
  // 同一区域内可用目标桶的键区分不同同步路径。
  std::optional<std::string> location_key;

  // 集合先按区域排序，区域相同才比较位置键。
  bool operator<(const rgw_zone_set_entry& e) const {
    // 区域较小时，无需查看桶键就能确定顺序。
    if (zone < e.zone) {
      return true;
    }
    // 区域较大时直接排在对方之后。
    if (zone > e.zone) {
      return false;
    }
    // 未提供位置键排在已提供的键之前，即使后者是空串。
    return (location_key < e.location_key);
  }

  // 两部分都相同才算同一条同步记录。
  bool operator==(const rgw_zone_set_entry& e) const {
    return zone == e.zone && location_key == e.location_key;
  }

  // 默认构造留给解码器填入区域和位置。
  rgw_zone_set_entry() {}
  // 已有分开的区域与位置时直接保存，避免重新拆串。
  rgw_zone_set_entry(const std::string& _zone,
                     std::optional<std::string> _location_key) : zone(_zone),
                                                                location_key(_location_key) {}
  // 旧式单字符串也沿用与二进制解码相同的拆分规则。
  rgw_zone_set_entry(const std::string& s) {
    from_str(s);
  }

  // 只以首个冒号为界，后续冒号留给位置键。
  void from_str(const std::string& s);
  // 没有位置键时返回纯区域名。
  std::string to_str() const;

  // 在缓冲区追加一个字符串，沿用旧集合的元素布局。
  void encode(ceph::buffer::list &bl) const;
  // 从迭代器读取一个字符串并重建两部分。
  void decode(ceph::buffer::list::const_iterator &bl);

  void dump(ceph::Formatter *f) const;
  // 从条目的 JSON 字段恢复同步目标。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_zone_set_entry)

// 桶索引日志随记录传递这组目标，供下游跳过已同步的位置。
struct rgw_zone_set {
  // 有序集合按区域和位置键去重，不保留访问次序。
  std::set<rgw_zone_set_entry> entries;

  // 直接编码集合，使旧读端仍能按字符串集合读取。
  void encode(ceph::buffer::list &bl) const {
    /* no ENCODE_START, ENCODE_END for backward compatibility */
    ceph::encode(entries, bl);
  }
  // 从当前位置按集合布局读取，元素各自解析可选位置。
  void decode(ceph::buffer::list::const_iterator &bl) {
    /* no DECODE_START, DECODE_END for backward compatibility */
    ceph::decode(entries, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_zone_set> generate_test_instances();
  // 重复插入同一目标不会增加集合大小。
  void insert(const std::string& zone, std::optional<std::string> location_key);
  // 未指定位置时仅匹配同样没有位置键的条目。
  bool exists(const std::string& zone, std::optional<std::string> location_key) const;
};
WRITE_CLASS_ENCODER(rgw_zone_set)

/* backward compatibility, rgw_zone_set needs to encode/decode the same as std::set */
// 对外直接输出集合，保持跨区日志的数组层次。
void encode_json(const char *name, const rgw_zone_set& zs, ceph::Formatter *f);
// 从数组恢复集合，无需额外的包装字段。
void decode_json_obj(rgw_zone_set& zs, JSONObj *obj);


// 桶索引日志把操作阶段与操作种类分开记录。
enum RGWPendingState {
  // 已登记的修改仍待确认。
  CLS_RGW_STATE_PENDING_MODIFY = 0,
  // 普通增量同步只处理已经完成的修改。
  CLS_RGW_STATE_COMPLETE       = 1,
  // 未识别的状态不能当作完成信号。
  CLS_RGW_STATE_UNKNOWN        = 2,
};

// 这些编号按单字节写入桶索引日志，文本名称另行转换。
enum RGWModifyOp {
  // 写入对象对应日志中的 write。
  CLS_RGW_OP_ADD     = 0,
  // 删除对象与解除特定版本的关联使用不同编号。
  CLS_RGW_OP_DEL     = 1,
  // 显式取消或过期的完成请求都可走取消路径。
  CLS_RGW_OP_CANCEL  = 2,
  // 文本无法识别时保留未知操作。
  CLS_RGW_OP_UNKNOWN = 3,
  // 将对象逻辑头指向一个版本。
  CLS_RGW_OP_LINK_OLH        = 4,
  // 新建删除标记也要更新逻辑头。
  CLS_RGW_OP_LINK_OLH_DM     = 5, /* creation of delete marker */
  // 从版本历史中解除指定实例的关联。
  CLS_RGW_OP_UNLINK_INSTANCE = 6,
  // 通知同步端停止继续同步该桶。
  CLS_RGW_OP_SYNCSTOP        = 7,
  // 提示同步端重新同步。
  CLS_RGW_OP_RESYNC          = 8,
};

// 返回桶索引日志使用的稳定操作名。
std::string_view to_string(RGWModifyOp op);
// 按完整名称匹配，未知名称返回专用枚举值。
RGWModifyOp parse_modify_op(std::string_view name);

inline std::ostream& operator<<(std::ostream& out, RGWModifyOp op) {
  return out << to_string(op);
}

// 日志用独立位区分版本操作与空版本标识。
enum RGWBILogFlags {
  // 此位表示应按版本操作解释记录。
  RGW_BILOG_FLAG_VERSIONED_OP = 0x1,
  // 此位显式标记 null 版本，不能只看实例字符串。
  RGW_BILOG_NULL_VERSION = 0X2,
};

// 对象类按请求指定的关系比较修改时间。
enum RGWCheckMTimeType {
  // 要求修改时间相等。
  CLS_RGW_CHECK_TIME_MTIME_EQ = 0,
  // 只接受早于比较时间的对象。
  CLS_RGW_CHECK_TIME_MTIME_LT = 1,
  // 允许修改时间等于上界。
  CLS_RGW_CHECK_TIME_MTIME_LE = 2,
  // 只接受晚于比较时间的对象。
  CLS_RGW_CHECK_TIME_MTIME_GT = 3,
  // 允许修改时间等于下界。
  CLS_RGW_CHECK_TIME_MTIME_GE = 4,
};

// 桶统计按每块 4096 字节折算空间。
#define ROUND_BLOCK_SIZE 4096

// 每个对象的计费字节数单独向上取整后再汇总。
inline uint64_t cls_rgw_get_rounded_size(uint64_t size) {
  // 加上不足一块的最大余量再清除低位，零字节仍计零。
  return (size + ROUND_BLOCK_SIZE - 1) & ~(ROUND_BLOCK_SIZE - 1);
}

/*
 * This takes a std::string that either wholly contains a delimiter or is a
 * path that ends with a delimiter and appends a new character to the
 * end such that when a we request bucket-index entries *after* this,
 * we'll get the next object after the "subdirectory". This works
 * because we append a '\xFF' character, and no valid UTF-8 character
 * can contain that byte, so no valid entries can be skipped.
 */
// 分隔符列举用此前缀上界跳过整个已返回的公共前缀。
inline std::string cls_rgw_after_delim(const std::string& path) {
  // assert: ! path.empty()
  // 有效 UTF-8 后缀不含此字节，因此同前缀的对象都排在游标之前。
  return path + '\xFF';
}

// 准备修改索引时，以操作标签为键保存这条待定记录。
struct rgw_bucket_pending_info {
  // 标识修改所处阶段，初始为待定。
  RGWPendingState state;
  // 修复索引时用登记时间加超时秒数判断标签能否清理。
  ceph::real_time timestamp;
  // 保留原请求的单字节修改类型。
  uint8_t op;

  // 默认操作编号零对应写入，登记时再填入具体操作和时间。
  rgw_bucket_pending_info() : state(CLS_RGW_STATE_PENDING_MODIFY), op(0) {}

  // 将待定状态、登记时间和操作码一起写入目录项。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 2, bl);
    // 固定状态的编码宽度，避免依赖枚举的内存大小。
    uint8_t s = (uint8_t)state;
    encode(s, bl);
    // 时间位于状态与操作码之间，修复路径依赖这一时间。
    encode(timestamp, bl);
    encode(op, bl);
    ENCODE_FINISH(bl);
  }
  // 兼容旧版记录头，按原顺序还原待定信息。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    uint8_t s;
    // 先读单字节编号再转换为状态枚举。
    decode(s, bl);
    state = (RGWPendingState)s;
    // 恢复用于超时判断的时间和原操作类型。
    decode(timestamp, bl);
    decode(op, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // JSON 中状态与操作均以数字表示。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_pending_info> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_pending_info)


// categories of objects stored in a bucket index (b-i) and used to
// differentiate their associated statistics (bucket stats, and in
// some cases user stats)
// 索引按对象用途分别累计条目数和字节数。
enum class RGWObjCategory : uint8_t {
  // 删除标记可使用未分类值。
  None      = 0,  // b-i entries for delete markers; also used in
                  // testing and for default values in default
                  // constructors

  // 普通对象归入主类别。
  Main      = 1,  // b-i entries for standard objs

  // 保留历史编号，避免改变后续类别的解释。
  Shadow    = 2,  // unused, reserved for backward compatibility

  // 分段上传的元数据与各段本身分开计数。
  MultiMeta = 3,  // b-i entries for multipart upload metadata objs

  // 标识已分层到外部云的对象。
  CloudTiered = 4, // b-i entries which are tiered to external cloud

  // 分段上传中各段的头对象归入此类。
  MultiPart = 5,   // b-i entries for multipart upload part head objs
};

// 把分类编号映射为带 rgw 前缀的名称。
std::string_view to_string(RGWObjCategory c);

inline std::ostream& operator<<(std::ostream& out, RGWObjCategory c) {
  return out << to_string(c);
}

// 桶索引在目录项中保存列举和统计所需的对象属性。
struct rgw_bucket_dir_entry_meta {
  // 分类决定更新桶头中的哪一组统计。
  RGWObjCategory category = RGWObjCategory::None;
  // 对象实际大小以字节计，汇入实际大小总量。
  uint64_t size = 0;
  // 对象修改时间用于列举及更新时的时间比较。
  ceph::real_time mtime;
  // 列举时返回的对象实体标签。
  std::string etag;
  // 对象所有者标识与显示名分开存放。
  std::string owner;
  // 列举结果可直接取用所有者显示名。
  std::string owner_display_name;
  // 保存对象的内容类型，旧版记录可能没有此字段。
  std::string content_type;
  // 用于统计和按块取整的字节数，可与实际大小不同。
  uint64_t accounted_size = 0;
  // 随索引项保存的用户数据。
  std::string user_data;
  // 指明该对象所属的存储类别。
  std::string storage_class;
  // 标识对象是否支持追加写入。
  bool appendable = false;
  // 恢复状态以单字节保存，供网关解释。
  uint8_t restore_status = 0; // maps to RGWRestoreStatus enum
  // 恢复副本的到期时刻，不适用时为零。
  ceph::real_time restore_expiry_date; // zero when N/A

  // 按版本八布局追加元数据，兼容版本下限为三。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(8, 3, bl);
    // 先写分类、大小和修改时间这组基础属性。
    encode(category, bl);
    encode(size, bl);
    encode(mtime, bl);
    // 依次保留实体标签、所有者信息和内容类型。
    encode(etag, bl);
    encode(owner, bl);
    encode(owner_display_name, bl);
    encode(content_type, bl);
    // 独立写入计费大小，随后追加用户数据和存储类别。
    encode(accounted_size, bl);
    encode(user_data, bl);
    encode(storage_class, bl);
    // 末尾保存追加能力和成对的恢复属性。
    encode(appendable, bl);
    encode(restore_status, bl);
    encode(restore_expiry_date, bl);
    ENCODE_FINISH(bl);
  }

  // 按记录自身的版本判断哪些扩展字段实际存在。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(8, 3, 3, bl);
    // 先还原各版共有的基础属性与所有者信息。
    decode(category, bl);
    decode(size, bl);
    decode(mtime, bl);
    decode(etag, bl);
    decode(owner, bl);
    decode(owner_display_name, bl);
    // 从版本二开始才有内容类型。
    if (struct_v >= 2)
      decode(content_type, bl);
    // 版本四开始单独记录计费字节数。
    if (struct_v >= 4)
      decode(accounted_size, bl);
    else
      // 较早记录只有一个大小，兼作计费大小。
      accounted_size = size;
    // 版本五追加用户数据。
    if (struct_v >= 5)
      decode(user_data, bl);
    // 版本六才包含存储类别。
    if (struct_v >= 6)
      decode(storage_class, bl);
    // 版本七开始才能从记录读出追加能力。
    if (struct_v >= 7)
      decode(appendable, bl);
    // 版本八同时引入恢复状态和到期时间。
    if (struct_v >= 8) {
      decode(restore_status, bl);
      decode(restore_expiry_date, bl);
    }
    // 按结构长度结束读取，避免把扩展尾部当作下一个字段。
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // 从 JSON 读取对象属性，大小字段各自独立。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_dir_entry_meta> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir_entry_meta)

// 版本号等整数按值选择宽度，小值连长度字节也省去。
template<class T>
void encode_packed_val(T val, ceph::buffer::list& bl)
{
  using ceph::encode;
  // 小于 128 的值直接占一个字节，最高位保持为零。
  if ((uint64_t)val < 0x80) {
    encode((uint8_t)val, bl);
  } else {
    // 最高位为一表示后续另有数值，低位记录其字节数。
    unsigned char c = 0x80;

    // 从 128 到 255 需要前导标记和一个数值字节。
    if ((uint64_t)val < 0x100) {
      c |= 1;
      encode(c, bl);
      encode((uint8_t)val, bl);
    } else if ((uint64_t)val <= 0x10000) {
      // 此处包含 65536，转为十六位无符号数后该边界值会变成零。
      c |= 2;
      encode(c, bl);
      encode((uint16_t)val, bl);
    } else if ((uint64_t)val <= 0x1000000) {
      // 超过上述范围且不大于 2 的 24 次方时写四字节。
      c |= 4;
      encode(c, bl);
      encode((uint32_t)val, bl);
    } else {
      // 更大的数和转成无符号数后的负池号都走八字节分支。
      c |= 8;
      encode(c, bl);
      encode((uint64_t)val, bl);
    }
  }
}

// 从首字节判断数值是否内嵌，否则按标出的固定宽度读取。
template<class T>
void decode_packed_val(T& val, ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  unsigned char c;
  // 只消费首字节即可区分两种布局。
  decode(c, bl);
  // 最高位未置位时首字节就是结果，不再推进迭代器。
  if (c < 0x80) {
    val = c;
    return;
  }

  // 清除标记位后只保留负载长度。
  c &= ~0x80;

  // 按编码宽度读入临时整数，再赋给调用方指定的类型。
  switch (c) {
    // 一个字节的负载仍按无符号数读取。
    case 1:
      {
        uint8_t v;
        decode(v, bl);
        val = v;
      }
      break;
    // 两字节负载只保留编码时写出的十六位。
    case 2:
      {
        uint16_t v;
        decode(v, bl);
        val = v;
      }
      break;
    // 四字节负载按三十二位整数恢复。
    case 4:
      {
        uint32_t v;
        decode(v, bl);
        val = v;
      }
      break;
    // 八字节分支也承载默认池号负一的位模式。
    case 8:
      {
        uint64_t v;
        decode(v, bl);
        val = v;
      }
      break;
    default:
      // 未定义的长度无法确定后续字段边界，直接抛出格式异常。
      throw ceph::buffer::malformed_input();
  }
}

// 完成索引修改时用池号和对象版本共同判断请求是否过期。
struct rgw_bucket_entry_ver {
  // 只有同一池中的版本才参与旧请求比较。
  int64_t pool;
  // 完成请求的版本为零时跳过旧版本判定。
  uint64_t epoch;

  // 负一表示没有已知池号，初始版本为零。
  rgw_bucket_entry_ver() : pool(-1), epoch(0) {}

  // 依次压缩池号和对象版本，两个值各自选择宽度。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode_packed_val(pool, bl);
    encode_packed_val(epoch, bl);
    ENCODE_FINISH(bl);
  }
  // 分别消费两个变长整数，恢复版本比较所需的二元组。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode_packed_val(pool, bl);
    decode_packed_val(epoch, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // 从 JSON 的池号和版本字段重建对象版本。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_entry_ver> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_entry_ver)

// 对象类与网关共用包含名称和实例标识的索引键。
typedef rgw_obj_index_key cls_rgw_obj_key;

inline std::ostream& operator<<(std::ostream& out, const cls_rgw_obj_key& o) {
  out << o.name;
  if (!o.instance.empty()) {
    out << '[' << o.instance << ']';
  }
  return out;
}

// 桶目录项同时保存对象快照、版本标记和未结操作。
struct rgw_bucket_dir_entry {
  /* a versioned object instance */
  // 置位后，是否为当前实例还要看当前版本位。
  static constexpr uint16_t FLAG_VER =                0x1;
  /* the last object instance of a versioned object */
  // 在版本实例中标记当前版本。
  static constexpr uint16_t FLAG_CURRENT =            0x2;
  /* delete marker */
  // 删除标记即便是当前版本也不进入普通对象列表。
  static constexpr uint16_t FLAG_DELETE_MARKER =      0x4;
  /* object is versioned, a placeholder for the plain entry */
  // 普通键上的版本占位项不能作为有效对象列出。
  static constexpr uint16_t FLAG_VER_MARKER =         0x8;
  /* object is a proxy; it is not listed in the bucket index but is a
   * prefix ending with a delimiter, perhaps common to multiple
   * entries; it is only useful when a delimiter is used and
   * represents a "subdirectory" (again, ending in a delimiter) that
   * may contain one or more actual entries/objects */
  // 使用分隔符列举时，以此位标记合并出来的公共前缀。
  static constexpr uint16_t FLAG_COMMON_PREFIX =   0x8000;

  // 名称和实例共同定位逻辑对象版本。
  cls_rgw_obj_key key;
  // 对应数据对象的池号与版本，用于拒绝过期完成请求。
  rgw_bucket_entry_ver ver;
  // 数据对象使用的 RADOS 定位键。
  std::string locator;
  // 准备阶段可以先有目录项而尚未确认对象存在。
  bool exists;
  // 列举属性和增减桶统计的大小均取自这份快照。
  rgw_bucket_dir_entry_meta meta;
  // 完成请求凭操作标签找到并移除对应的待定记录。
  std::multimap<std::string, rgw_bucket_pending_info> pending_map;
  // 记录修改时取得的桶索引头版本，与数据对象版本分开。
  uint64_t index_ver;
  // 保存目录项的操作标签，待定请求另存于映射中。
  std::string tag;
  // 组合表示版本、删除标记、占位和公共前缀等属性。
  uint16_t flags;
  // 用于版本列表排序的逻辑代次。
  uint64_t versioned_epoch;

  // 空项尚未确认存在，也没有任何版本标志。
  rgw_bucket_dir_entry() :
    exists(false), index_ver(0), flags(0), versioned_epoch(0) {}

  // 保留早期目录项的字段顺序，在末尾扩展版本信息。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(8, 3, bl);
    // 旧读端从名称之后的固定位置读取对象版本号。
    encode(key.name, bl);
    encode(ver.epoch, bl);
    // 存在状态、元数据和未结请求一起构成索引快照。
    encode(exists, bl);
    encode(meta, bl);
    encode(pending_map, bl);
    // 定位键之后再写完整版本，其中再次包含对象版本号。
    encode(locator, bl);
    encode(ver, bl);
    // 桶索引版本采用紧凑编码，随后保存标签。
    encode_packed_val(index_ver, bl);
    encode(tag, bl);
    // 实例名、标志和版本排序代次依次追加。
    encode(key.instance, bl);
    encode(flags, bl);
    encode(versioned_epoch, bl);
    ENCODE_FINISH(bl);
  }
  // 从旧布局的公共前缀开始读取，再按版本补齐扩展。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(8, 3, 3, bl);
    // 先取得名称和旧格式也具备的对象版本号。
    decode(key.name, bl);
    decode(ver.epoch, bl);
    // 恢复对象快照及仍需完成或清理的请求。
    decode(exists, bl);
    decode(meta, bl);
    decode(pending_map, bl);
    // 版本二起才有数据定位键。
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    // 版本四起用完整版本覆盖先读到的版本号。
    if (struct_v >= 4) {
      decode(ver, bl);
    } else {
      // 旧记录保留前面读出的版本号，池号设为未知。
      ver.pool = -1;
    }
    // 版本五起同时恢复索引版本和操作标签。
    if (struct_v >= 5) {
      decode_packed_val(index_ver, bl);
      decode(tag, bl);
    }
    // 版本六开始能够区分同名对象的实例。
    if (struct_v >= 6) {
      decode(key.instance, bl);
    }
    // 版本七才在目录项中保存标志位。
    if (struct_v >= 7) {
      decode(flags, bl);
    }
    // 版本八增加用于排序的版本代次。
    if (struct_v >= 8) {
      decode(versioned_epoch, bl);
    }
    DECODE_FINISH(bl);
  }

  // 未设置版本位的条目也按当前项判断。
  bool is_current() const {
    // 版本实例必须同时具备版本位和当前位。
    int test_flags =
      rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT;
    // 普通项直接满足条件，版本项再核对组合掩码。
    return (flags & rgw_bucket_dir_entry::FLAG_VER) == 0 ||
           (flags & test_flags) == test_flags;
  }
  // 删除标记独立于对象是否为当前版本。
  bool is_delete_marker() const {
    return (flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) != 0;
  }
  // 普通列举的可见性只检查当前性与删除标记，不检查存在位。
  bool is_visible() const {
    return is_current() && !is_delete_marker();
  }
  // 有效性只排除普通键上的版本占位项。
  bool is_valid() const {
    return (flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) == 0;
  }
  // 识别由分隔符列举合并出的虚拟目录。
  bool is_common_prefix() const {
    return flags & rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
  }

  void dump(ceph::Formatter *f) const;
  // 从 JSON 重建目录项，未在此接口中读取索引版本。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_dir_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir_entry)

// 迁移索引时用类型决定如何解释原始值以及是否计入统计。
enum class BIIndexType : uint8_t {
  // 未识别的类型没有可依赖的负载布局。
  Invalid        = 0,
  // 普通键也可能承载版本列表项。
  Plain          = 1,
  // 实例键对应具体对象版本。
  Instance       = 2,
  // 逻辑头保存当前指向及待回放日志。
  OLH            = 3,
  // 重分片增量中的删除记录要求移除目标键。
  ReshardDeleted = 4,
};

struct rgw_bucket_category_stats;

// 批量迁移时把索引键、负载类型和已编码的值一起传递。
struct rgw_cls_bi_entry {
  // 类型指导接收端选择内层解码器。
  BIIndexType type = BIIndexType::Invalid;
  // 原始 OMAP 键用于在目标分片写入或删除同一项。
  std::string idx;
  // 内层仍是二进制值，外层解码不会验证其内容。
  ceph::buffer::list data;

  // 先写类型和原始键，再封装原值以便批量传输。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(type, bl);
    encode(idx, bl);
    encode(data, bl);
    ENCODE_FINISH(bl);
  }

  // 只还原外层记录，按需再展开目录项或逻辑头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    uint8_t c;
    // 直接转换单字节编号，此处不检查是否为已知类型。
    decode(c, bl);
    type = (BIIndexType)c;
    // 原始键和值分开恢复，键不必等于对象名。
    decode(idx, bl);
    decode(data, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 按 JSON 类型重编码负载，可选返回用于分片的对象键。
  void decode_json(JSONObj *obj, cls_rgw_obj_key *effective_key = NULL);
  static std::list<rgw_cls_bi_entry> generate_test_instances();
  // 调用方须提供输出空间，仅在返回真时合并本条统计。
  bool get_info(cls_rgw_obj_key *key, RGWObjCategory *category,
		rgw_bucket_category_stats *accounted_stats) const;
};
WRITE_CLASS_ENCODER(rgw_cls_bi_entry)

// 逻辑头日志供本区回放，操作编号与跨区桶日志分别定义。
enum OLHLogOp {
  // 未识别的动作不能解释为建立关联。
  CLS_RGW_OLH_OP_UNKNOWN         = 0,
  // link OLH entry to a specific object version
  // 将逻辑头切换到指定实例。
  CLS_RGW_OLH_OP_LINK_OLH        = 1,
  // deletes OLH object from the data pool and removes OLH entry from the bucket index
  // 对象不再存在时解除逻辑头。
  CLS_RGW_OLH_OP_UNLINK_OLH      = 2, /* object does not exist */
  // remove a specific instance of an object, such as <obj_name>.<obj_version>
  // 只移除指定版本的实例。
  CLS_RGW_OLH_OP_REMOVE_INSTANCE = 3,
  // a stale op to be used to cleanup olh.pending attribute of the olh object
  // 过期操作仍携带清理待定属性所需的信息。
  CLS_RGW_OLH_OP_STALE           = 4,
};

// 每条回放记录描述一次逻辑头变更或实例清理。
struct rgw_bucket_olh_log_entry {
  // 标出该操作所属的逻辑头代次。
  uint64_t epoch;
  // 决定回放时更新指向、移除实例还是清理旧请求。
  OLHLogOp op;
  // Once the OLH Log Entries are processed for a given epoch (by apply_olh_log()) the corresponding olh.pending.*
  // xattrs are removed from the corresponding OLH object (in the data pool). The pending xattrs to be removed
  // are those that match op_tag.
  // 回放后凭操作标签找到数据池中对应的待定扩展属性。
  std::string op_tag;
  // 指定操作涉及的对象名称和版本实例。
  cls_rgw_obj_key key;
  // 标明目标实例是否代表删除标记。
  bool delete_marker;

  // 新记录尚未关联具体操作或删除标记。
  rgw_bucket_olh_log_entry() : epoch(0), op(CLS_RGW_OLH_OP_UNKNOWN), delete_marker(false) {}


  // 将回放顺序、动作及清理所需的标签一起持久化。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 代次之后固定用一个字节保存动作。
    encode(epoch, bl);
    encode((__u8)op, bl);
    // 同一代次中的操作仍可按标签与实例区分。
    encode(op_tag, bl);
    encode(key, bl);
    encode(delete_marker, bl);
    ENCODE_FINISH(bl);
  }
  // 读取一条日志，供逻辑头按代次回放。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(epoch, bl);
    uint8_t c;
    // 还原单字节动作编号，此处不执行动作。
    decode(c, bl);
    op = (OLHLogOp)c;
    // 恢复对应的待定标签、实例键与删除语义。
    decode(op_tag, bl);
    decode(key, bl);
    decode(delete_marker, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_bucket_olh_log_entry> generate_test_instances();
  void dump(ceph::Formatter *f) const;
  // 从文本动作名重建单条回放记录。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_olh_log_entry)

// 对象逻辑头在桶索引中保存当前版本指向和本区待回放日志。
struct rgw_bucket_olh_entry {
  // 指向逻辑头选中的对象实例。
  cls_rgw_obj_key key;
  // 当前指向可能是删除标记。
  bool delete_marker;
  // the epoch represents the latest modification timestamp for the S3 object identified by the key;
  // 记录逻辑头最近一次修改的代次。
  uint64_t epoch;
  // epoch -> op list mapping: stores pending modifications to the S3 object identified by the key;
  // this is basically a per-S3-object WAL whose main purpose is crash safety and idempotency; operations
  // PUT/DELETE that modify S3 object history write to this log first; it is being
  // replayed by the apply_olh_log() on the same zone;
  // usually there's only 1 op per epoch key but more than 1 op would be associated with an epoch in case
  // of versioned DELETE for the current instance: [remove instance, link]
  // 按代次有序保存操作，同一代次可先移除旧实例再链接新实例。
  std::map<uint64_t, std::vector<struct rgw_bucket_olh_log_entry> > pending_log;
  // unique tag for this entry; it remains the same until the entry is deleted (like when versioning
  // is suspended) and then re-created (by re-enabling versioning);
  // 标签标识这一轮逻辑头的生命周期，重建后可与旧头区分。
  std::string tag;
  // 标明逻辑头是否存在。
  bool exists;
  // 记录已进入移除流程但尚待清理的状态。
  bool pending_removal;

  // 新头没有有效指向，也没有待移除请求。
  rgw_bucket_olh_entry() : delete_marker(false), epoch(0), exists(false), pending_removal(false) {}

  // 一并编码当前指向和未完成操作，使后续读取可继续回放。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 先保存实例、删除属性和当前代次。
    encode(key, bl);
    encode(delete_marker, bl);
    encode(epoch, bl);
    // 再保存日志、头标签以及存在和移除状态。
    encode(pending_log, bl);
    encode(tag, bl);
    encode(exists, bl);
    encode(pending_removal, bl);
    ENCODE_FINISH(bl);
  }
  // 从索引值恢复逻辑头快照，日志仍需上层应用。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    // 恢复版本指向及其代次。
    decode(key, bl);
    decode(delete_marker, bl);
    decode(epoch, bl);
    // 恢复各代操作和判断逻辑头是否仍有效所需的状态。
    decode(pending_log, bl);
    decode(tag, bl);
    decode(exists, bl);
    decode(pending_removal, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // 从 JSON 还原逻辑头及嵌套的操作列表。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_olh_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_olh_entry)

// 重分片期间保留已删除对象的键，供回放时选择目标分片。
struct rgw_bucket_deleted_entry {
  // 原目录项已删除，仍可用该键计算分片。
  cls_rgw_obj_key key;
  // 默认留空，读取删除记录时再填入对象键。
  rgw_bucket_deleted_entry() {}
  // 删除记录只需编码键，无需复制被删除的元数据。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }
  // 读回供分片计算使用的对象键。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // 从删除记录的 JSON 中提取目标键。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket_deleted_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_deleted_entry)

// 跨区增量同步通过桶索引日志识别对象变更与同步控制事件。
struct rgw_bi_log_entry {
  // 分片内的日志标识可用作继续列举的游标。
  std::string id;
  // 对象名与实例分别传输。
  std::string object;
  // 指定版本实例，空版本还需结合日志标志判断。
  std::string instance;
  // 保存日志记录携带的操作时间。
  ceph::real_time timestamp;
  // 数据对象的池号和版本与索引版本分别保存。
  rgw_bucket_entry_ver ver;
  // 区分对象修改、逻辑头变更和同步控制操作。
  RGWModifyOp op;
  // 普通变更须已完成才进入增量同步。
  RGWPendingState state;
  // 操作关联的桶索引版本采用紧凑编码。
  uint64_t index_ver;
  // 操作标签与用于翻页的日志标识用途不同。
  std::string tag;
  // 按位标记版本操作和 null 版本。
  uint16_t bilog_flags;
  // 删除标记携带所有者标识供同步端重建。
  std::string owner; /* only being set if it's a delete marker */
  // 同时保留该所有者的显示名。
  std::string owner_display_name; /* only being set if it's a delete marker */
  // 下游按区域与目标桶键检查是否已经同步过。
  rgw_zone_set zones_trace;

  // 默认记录操作未知且尚未完成，版本标志全部清零。
  rgw_bi_log_entry() : op(CLS_RGW_OP_UNKNOWN), state(CLS_RGW_STATE_PENDING_MODIFY), index_ver(0), bilog_flags(0) {}

  // 从版本一的公共字段开始写，后续版本只在尾部追加。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(4, 1, bl);
    // 写入日志定位信息、时间、对象版本和操作标签。
    encode(id, bl);
    encode(object, bl);
    encode(timestamp, bl);
    encode(ver, bl);
    encode(tag, bl);
    // 操作与状态各占一个字节，先操作后状态。
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    c = (uint8_t)state;
    encode(c, bl);
    // 紧凑索引版本是版本一的最后一个字段。
    encode_packed_val(index_ver, bl);
    // 版本二追加实例标识和版本操作标志。
    encode(instance, bl);
    encode(bilog_flags, bl);
    // 版本三追加删除标记的所有者信息。
    encode(owner, bl);
    encode(owner_display_name, bl);
    // 版本四追加跨区同步轨迹。
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }
  // 逐版恢复日志，旧记录没有的尾部字段不会被读取。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(4, bl);
    // 先读取各版共有的标识、对象及操作上下文。
    decode(id, bl);
    decode(object, bl);
    decode(timestamp, bl);
    decode(ver, bl);
    decode(tag, bl);
    uint8_t c;
    // 连续两个字节分别还原操作和阶段。
    decode(c, bl);
    op = (RGWModifyOp)c;
    decode(c, bl);
    state = (RGWPendingState)c;
    // 按首字节标出的宽度消费索引版本。
    decode_packed_val(index_ver, bl);
    // 版本二起才可从日志直接获取实例和版本位。
    if (struct_v >= 2) {
      decode(instance, bl);
      decode(bilog_flags, bl);
    }
    // 版本三起读取所有者标识及显示名。
    if (struct_v >= 3) {
      decode(owner, bl);
      decode(owner_display_name, bl);
    }
    // 版本四起才有可用于同步查重的目标集合。
    if (struct_v >= 4) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }
  // 跨区日志接口以文本操作名和状态名输出记录。
  void dump(ceph::Formatter *f) const;
  // 将远端日志的文本字段转换成同步端使用的枚举和标志。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bi_log_entry> generate_test_instances();

  // 只检查版本操作位，不从实例名推断。
  bool is_versioned() {
    return ((bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP) != 0);
  }

  // 单独判断 null 版本位，允许与版本操作位并存。
  bool is_null_verid() {
    return ((bilog_flags & RGW_BILOG_NULL_VERSION) != 0);
  }

};
WRITE_CLASS_ENCODER(rgw_bi_log_entry)

// 每类对象分别累计计费大小、按块大小、条目数与实际大小。
struct rgw_bucket_category_stats {
  // 汇总各项的计费字节数。
  uint64_t total_size;
  // 先逐项按 4096 字节向上取整再相加。
  uint64_t total_size_rounded;
  // 仅将符合计数条件的目录项纳入桶头总数。
  uint64_t num_entries;
  // 实际字节数取自元数据大小，可受压缩或加密影响。
  uint64_t actual_size{0}; //< account for compression, encryption

  // 从零开始累加，便于为单条迁移记录生成统计增量。
  rgw_bucket_category_stats() : total_size(0), total_size_rounded(0), num_entries(0) {}

  // 版本三在原有三个计数之后追加实际字节数。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(3, 2, bl);
    encode(total_size, bl);
    encode(total_size_rounded, bl);
    encode(num_entries, bl);
    encode(actual_size, bl);
    ENCODE_FINISH(bl);
  }
  // 按记录版本决定能否区分实际大小和计费大小。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
    // 前三个计数在旧记录中也可直接取得。
    decode(total_size, bl);
    decode(total_size_rounded, bl);
    decode(num_entries, bl);
    // 版本三起有单独的实际大小。
    if (struct_v >= 3) {
      decode(actual_size, bl);
    } else {
      // 旧版无法还原差异，以计费总量代替实际大小。
      actual_size = total_size;
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_category_stats> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_category_stats)

// 比较两份统计时，四个计数都必须一致。
inline bool operator==(const rgw_bucket_category_stats& lhs,
                       const rgw_bucket_category_stats& rhs) {
  return lhs.total_size == rhs.total_size
      && lhs.total_size_rounded == rhs.total_size_rounded
      && lhs.num_entries == rhs.num_entries
      && lhs.actual_size == rhs.actual_size;
}
// 任一计数变化都视为统计不同。
inline bool operator!=(const rgw_bucket_category_stats& lhs,
                       const rgw_bucket_category_stats& rhs) {
  return !(lhs == rhs);
}

// 桶索引分片的重分片状态决定写入是否受限。
enum class cls_rgw_reshard_status : uint8_t {
  // 空闲状态不触发重分片写入限制。
  NOT_RESHARDING  = 0,
  // 进行切换时，写入守卫直接返回忙。
  IN_PROGRESS     = 1,
  // 完成标志仍有别于已清空的空闲状态。
  DONE            = 2,
  // 记录增量期间允许写入，直到日志计数达到阈值。
  IN_LOGRECORD    = 3
};
std::ostream& operator<<(std::ostream&, cls_rgw_reshard_status);

inline std::string to_string(const cls_rgw_reshard_status status)
{
  switch (status) {
  case cls_rgw_reshard_status::NOT_RESHARDING:
    return "not-resharding";
  case cls_rgw_reshard_status::IN_LOGRECORD:
    return "in-logrecord";
  case cls_rgw_reshard_status::IN_PROGRESS:
    return "in-progress";
  case cls_rgw_reshard_status::DONE:
    return "done";
  };
  return "Unknown reshard status";
}

// 分片头内保留重分片阶段以及旧版编码所需的占位布局。
struct cls_rgw_bucket_instance_entry {
  using RESHARD_STATUS = cls_rgw_reshard_status;
  
  // 未设置时分片按空闲状态工作。
  cls_rgw_reshard_status reshard_status{RESHARD_STATUS::NOT_RESHARDING};

  // 当前写版本三，恢复旧读端期望的两个字段位置。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    // 阶段按单字节写出。
    encode((uint8_t)reshard_status, bl);
    { // fields removed in v2 but added back as empty in v3
      // 已废弃的实例标识写为空串。
      std::string bucket_instance_id;
      encode(bucket_instance_id, bl);
      // 旧分片数位置用负一填充。
      int32_t num_shards{-1};
      encode(num_shards, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 解码只保存阶段，旧布局中的额外内容读出后丢弃。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    uint8_t s;
    // 读入阶段编号并转换为状态枚举。
    decode(s, bl);
    reshard_status = (cls_rgw_reshard_status)s;
    // 仅版本二省略两个旧字段，其他版本必须消费它们。
    if (struct_v != 2) { // fields removed from v2, added back in v3
      std::string bucket_instance_id;
      decode(bucket_instance_id, bl);
      int32_t num_shards{-1};
      decode(num_shards, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bucket_instance_entry> generate_test_instances();

  // 清除阶段后各类重分片判断均返回假。
  void clear() {
    reshard_status = RESHARD_STATUS::NOT_RESHARDING;
  }

  // 直接替换阶段，调用方负责决定允许的状态迁移。
  void set_status(cls_rgw_reshard_status s) {
    reshard_status = s;
  }

  // 所有非空闲值都返回真，包括已完成状态。
  bool resharding() const {
    return reshard_status != RESHARD_STATUS::NOT_RESHARDING;
  }

  // 只有记录增量阶段才需要同步记录索引变化。
  bool resharding_in_logrecord() const {
    return reshard_status == RESHARD_STATUS::IN_LOGRECORD;
  }

  // 写守卫单独检查此阶段以无条件阻止修改。
  bool resharding_in_progress() const {
    return reshard_status == RESHARD_STATUS::IN_PROGRESS;
  }

  friend std::ostream& operator<<(std::ostream& out, const cls_rgw_bucket_instance_entry& v) {
    out << "instance entry reshard status: " << v.reshard_status;
    return out;
  }
};
WRITE_CLASS_ENCODER(cls_rgw_bucket_instance_entry)

// 按对象类别分组，分片头分别维护各组计数。
using rgw_bucket_dir_stats = std::map<RGWObjCategory, rgw_bucket_category_stats>;

// 桶索引分片的 OMAP 头保存统计、版本和写入控制信息。
struct rgw_bucket_dir_header {
  // 目录项增减按其元数据类别更新对应统计。
  rgw_bucket_dir_stats stats;
  // 待定标签的超时秒数，为零时继续查全局配置。
  uint64_t tag_timeout;
  // 写回分片头前递增，目录项可记录递增前的版本。
  uint64_t ver;
  // 与本分片版本一同编码的主版本字段。
  uint64_t master_ver;
  // 已记录的最大桶日志标识，供确定同步位置。
  std::string max_marker;
  // 嵌入的实例记录提供该分片的重分片状态。
  cls_rgw_bucket_instance_entry new_instance;
  // 置位时抑制普通索引变更的同步日志。
  bool syncstopped;
  // 增量记录阶段累计的操作数，达到阈值后写入受限。
  uint32_t reshardlog_entries;

  // 新分片从零版本和零增量开始，默认允许记录同步日志。
  rgw_bucket_dir_header() : tag_timeout(0), ver(0), master_ver(0), syncstopped(false),
                            reshardlog_entries(0) {}

  // 先写统计和版本信息，再追加分片控制字段。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(8, 2, bl);
    // 保留分类统计和标签超时的旧布局。
    encode(stats, bl);
    encode(tag_timeout, bl);
    // 两个版本号之后保存最大日志标识。
    encode(ver, bl);
    encode(master_ver, bl);
    encode(max_marker, bl);
    // 重分片阶段、停同步标记和增量计数各自独立。
    encode(new_instance, bl);
    encode(syncstopped,bl);
    encode(reshardlog_entries, bl);
    ENCODE_FINISH(bl);
  }
  // 根据分片头版本读取扩展字段，兼容旧桶索引。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(8, 2, 2, bl);
    // 分类统计位于所有扩展字段之前。
    decode(stats, bl);
    // 版本三起支持分片级标签超时。
    if (struct_v > 2) {
      decode(tag_timeout, bl);
    } else {
      // 早期记录使用零值，让修复路径继续查配置。
      tag_timeout = 0;
    }
    // 版本四同时引入分片版本和主版本。
    if (struct_v >= 4) {
      decode(ver, bl);
      decode(master_ver, bl);
    } else {
      // 此处仅将分片版本归零，未给主版本赋值。
      ver = 0;
    }
    // 版本五起读取最大日志标识。
    if (struct_v >= 5) {
      decode(max_marker, bl);
    }
    // 版本六开始保存重分片状态。
    if (struct_v >= 6) {
      decode(new_instance, bl);
    } else {
      // 缺少实例记录时显式恢复为空闲状态。
      new_instance = cls_rgw_bucket_instance_entry();
    }
    // 版本七开始记录是否已停止同步。
    if (struct_v >= 7) {
      decode(syncstopped,bl);
    }
    // 版本八开始持久化重分片增量计数。
    if (struct_v >= 8) {
      decode(reshardlog_entries, bl);
    } else {
      // 旧分片头没有增量计数，按零处理。
      reshardlog_entries = 0;
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_dir_header> generate_test_instances();

  // 向调用方提供包含完成状态在内的非空闲判断。
  bool resharding() const {
    return new_instance.resharding();
  }

  // 索引变更路径据此决定是否另记重分片增量。
  bool resharding_in_logrecord() const {
    return new_instance.resharding_in_logrecord();
  }

  // 供写入守卫判断是否已经进入阻写阶段。
  bool resharding_in_progress() const {
    return new_instance.resharding_in_progress();
  }

};
WRITE_CLASS_ENCODER(rgw_bucket_dir_header)

// 分片列举结果把分片头和本次返回的目录项一起传递。
struct rgw_bucket_dir {
  // 即使本页没有条目，仍可从头部获取统计。
  rgw_bucket_dir_header header;
  // 按索引字符串键有序保存本页条目。
  boost::container::flat_map<std::string, rgw_bucket_dir_entry> m;

  // 先编码分片头，再编码本页键值集合。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 2, bl);
    encode(header, bl);
    encode(m, bl);
    ENCODE_FINISH(bl);
  }
  // 从同一返回缓冲区依次恢复头部和条目。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(header, bl);
    decode(m, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_bucket_dir> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_bucket_dir)

// S3 Select 单独统计处理量与结果量，避免混入通用请求计数。
struct rgw_s3select_usage_data {
  // 查询实际处理的字节数。
  uint64_t bytes_processed;
  // 查询返回的结果字节数。
  uint64_t bytes_returned;

  // 空统计从两个零值开始累计。
  rgw_s3select_usage_data() : bytes_processed(0), bytes_returned(0) {}
  // 已知查询用量时同时传入处理量和返回量。
  rgw_s3select_usage_data(uint64_t processed, uint64_t returned)
    : bytes_processed(processed), bytes_returned(returned) {}

  // 先写处理字节数，再写结果字节数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes_processed, bl);
    encode(bytes_returned, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同次序读取两个独立计数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bytes_processed, bl);
    decode(bytes_returned, bl);
    DECODE_FINISH(bl);
  }

  // 合并多次查询时分别累计输入处理量和输出量。
  void aggregate(const rgw_s3select_usage_data& usage) {
    bytes_processed += usage.bytes_processed;
    bytes_returned += usage.bytes_returned;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<rgw_s3select_usage_data> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_s3select_usage_data)

// 普通用量以网关收发方向统计流量，并区分成功请求。
struct rgw_usage_data {
  // 网关发出的字节数。
  uint64_t bytes_sent;
  // 网关收到的字节数。
  uint64_t bytes_received;
  // 请求总次数，包含失败请求。
  uint64_t ops;
  // 其中成功的请求次数。
  uint64_t successful_ops;

  // 空用量可直接用作分类汇总的初值。
  rgw_usage_data() : bytes_sent(0), bytes_received(0), ops(0), successful_ops(0) {}
  // 只传入流量时不会隐式增加请求次数。
  rgw_usage_data(uint64_t sent, uint64_t received) : bytes_sent(sent), bytes_received(received), ops(0), successful_ops(0) {}

  // 在两个流量值之后分别写总请求数和成功数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bytes_sent, bl);
    encode(bytes_received, bl);
    encode(ops, bl);
    encode(successful_ops, bl);
    ENCODE_FINISH(bl);
  }

  // 读取分类统计时保留两个方向的流量和两种次数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bytes_sent, bl);
    decode(bytes_received, bl);
    decode(ops, bl);
    decode(successful_ops, bl);
    DECODE_FINISH(bl);
  }

  // 分别累加四项计数，成功数由来源提供。
  void aggregate(const rgw_usage_data& usage) {
    bytes_sent += usage.bytes_sent;
    bytes_received += usage.bytes_received;
    ops += usage.ops;
    successful_ops += usage.successful_ops;
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_usage_data> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_usage_data)


// 一条用量记录按时间、计费用户和桶归集各类请求。
struct rgw_usage_log_entry {
  // 记录所属用户，在未指定付款方时也用于构造计费键。
  rgw_user owner;
  // 付款方非空时对象类用它代替所有者生成用量索引。
  rgw_user payer; /* if empty, same as owner */
  // 桶名参与区分同一用户在不同桶上的用量。
  std::string bucket;
  // 统计时段对应的时间戳，单位为秒。
  uint64_t epoch;
  // 保留旧读端可直接获取的四项总量。
  rgw_usage_data total_usage; /* this one is kept for backwards compatibility */
  // 按操作类别保存明细，空键可承载旧版未分类总量。
  std::map<std::string, rgw_usage_data> usage_map;
  // 查询处理量和返回量独立于通用流量统计。
  rgw_s3select_usage_data s3select_usage;

  // 默认记录没有指定时段。
  rgw_usage_log_entry() : epoch(0) {}
  // 未传付款方时保留空值，计费时回退到所有者。
  rgw_usage_log_entry(std::string& o, std::string& b) : owner(o), bucket(b), epoch(0) {}
  // 显式付款方与所有者分别保存，时段另行设置。
  rgw_usage_log_entry(std::string& o, std::string& p, std::string& b) : owner(o), payer(p), bucket(b), epoch(0) {}

  // 保留早期平铺总量的布局，再追加分类、付款方和查询统计。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(4, 1, bl);
    // 用户标识按字符串写入，与旧版用户字段兼容。
    encode(owner.to_str(), bl);
    encode(bucket, bl);
    encode(epoch, bl);
    // 四项总量直接逐个写入，不嵌套用量结构头。
    encode(total_usage.bytes_sent, bl);
    encode(total_usage.bytes_received, bl);
    encode(total_usage.ops, bl);
    encode(total_usage.successful_ops, bl);
    // 分类明细后依次写入付款方字符串和查询计数。
    encode(usage_map, bl);
    encode(payer.to_str(), bl);
    encode(s3select_usage, bl);
    ENCODE_FINISH(bl);
  }


   // 将不同版本的记录还原为可按类别合并的用量。
   void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(4, bl);
    std::string s;
    // 先从字符串恢复所有者，再读取桶名与时段。
    decode(s, bl);
    owner.from_str(s);
    decode(bucket, bl);
    decode(epoch, bl);
    // 旧版公共部分包含完整的四项总量。
    decode(total_usage.bytes_sent, bl);
    decode(total_usage.bytes_received, bl);
    decode(total_usage.ops, bl);
    decode(total_usage.successful_ops, bl);
    // 版本一只有总量，挂到空类别后仍能参与后续聚合。
    if (struct_v < 2) {
      usage_map[""] = total_usage;
    } else {
      // 新版已有明细，不能再把总量作为另一类加进去。
      decode(usage_map, bl);
    }
    // 版本三起解码单独指定的付款方。
    if (struct_v >= 3) {
      std::string p;
      decode(p, bl);
      payer.from_str(p);
    }
    // 版本四才有独立的查询用量。
    if (struct_v >= 4) {
      decode(s3select_usage, bl);
    }
    DECODE_FINISH(bl);
  }

  // 合并一条记录，调用方负责选好聚合范围。
  void aggregate(const rgw_usage_log_entry& e,
		 std::map<std::string, bool> *categories = NULL) {
    // 用所有者是否为空判断是否需要从来源继承身份和时段。
    if (owner.empty()) {
      owner = e.owner;
      bucket = e.bucket;
      epoch = e.epoch;
      payer = e.payer;
    }

    // 遍历来源明细，避免把兼容总量再算一次。
    for (auto iter = e.usage_map.begin(); iter != e.usage_map.end(); ++iter) {
      // 空指针或空表表示全选，否则只看类别键是否存在，不读布尔值。
      if (!categories || !categories->size() || categories->count(iter->first)) {
        // 入选明细同时更新本地分类和兼容总量。
        add_usage(iter->first, iter->second);
      }
    }

    // 查询专用计数独立筛选，仅在全选或包含 s3select 时累加。
    if (!categories || !categories->size() || categories->count("s3select")) {
      // 合并查询处理量和结果量，不增加普通请求次数。
      s3select_usage.aggregate(e.s3select_usage);
    }
  }

  // 按指定类别重新计算通用用量，结果覆盖调用方的原值。
  void sum(rgw_usage_data& usage,
	   std::map<std::string, bool>& categories) const {
    // 先清零输出，即便没有类别命中也会返回零用量。
    usage = rgw_usage_data();
    // 只遍历分类明细，独立的查询字节数不在此处求和。
    for (auto iter = usage_map.begin(); iter != usage_map.end(); ++iter) {
      // 空表接受全部类别，非空表按键是否存在筛选。
      if (!categories.size() || categories.count(iter->first)) {
        // 将命中类别的四项计数并入结果。
        usage.aggregate(iter->second);
      }
    }
  }

  // 添加一笔普通用量时同步维护两种表示。
  void add_usage(const std::string& category, const rgw_usage_data& data) {
    // 首次出现的类别从零开始，已有类别继续累加。
    usage_map[category].aggregate(data);
    // 同一增量再记入旧版读端使用的总量。
    total_usage.aggregate(data);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<rgw_usage_log_entry> generate_test_instances();

};
WRITE_CLASS_ENCODER(rgw_usage_log_entry)

// 用量写请求可一次携带多条记录。
struct rgw_usage_log_info {
  // 对象类逐条查找并合并已有的同键用量。
  std::vector<rgw_usage_log_entry> entries;

  // 将整批记录作为一个向量编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  // 解码向量后由写入路径逐项确定计费键。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const;
  static std::list<rgw_usage_log_info> generate_test_instances();

  // 默认创建空批次，调用方随后填充记录。
  rgw_usage_log_info() {}
};
WRITE_CLASS_ENCODER(rgw_usage_log_info)

// 用量读取结果以用户和桶组成有序分组键。
struct rgw_user_bucket {
  // 用户字符串是排序的第一关键字。
  std::string user;
  // 同一用户下再按桶名区分用量。
  std::string bucket;

  // 默认键留给解码或逐字段填充。
  rgw_user_bucket() {}
  // 直接从两部分构造分组键。
  rgw_user_bucket(const std::string& u, const std::string& b) : user(u), bucket(b) {}

  // 固定按用户、桶名的次序写出复合键。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(user, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复两个独立字符串，无需解析分隔符。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(user, bl);
    decode(bucket, bl);
    DECODE_FINISH(bl);
  }

  // 按用户优先、桶名次之的字典序组织映射。
  bool operator<(const rgw_user_bucket& ub2) const {
    // 先比较用户，大多数跨用户记录无需查看桶名。
    int comp = user.compare(ub2.user);
    // 当前用户排在前面时直接成立。
    if (comp < 0)
      return true;
    // 用户相同时才由桶名决定严格顺序。
    else if (!comp)
      return bucket.compare(ub2.bucket) < 0;

    // 当前用户较大时不可能排在对方之前。
    return false;
  }
  void dump(ceph::Formatter* f) const;
  static std::list<rgw_user_bucket> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_user_bucket)

// 回收操作编号区分对象与桶两种删除目标。
enum cls_rgw_gc_op {
  CLS_RGW_GC_DEL_OBJ,
  CLS_RGW_GC_DEL_BUCKET,
};

// 垃圾回收链上的每个对象都携带独立的存储位置。
struct cls_rgw_obj {
  // 目标对象所在的存储池名称。
  std::string pool;
  // 记录对象名及可选的版本实例。
  cls_rgw_obj_key key;
  // 访问该对象时使用的定位键。
  std::string loc;

  // 默认对象尚未指定回收位置。
  cls_rgw_obj() {}
  // 只指定池和对象键时定位键保持为空。
  cls_rgw_obj(std::string& _p, cls_rgw_obj_key& _k) : pool(_p), key(_k) {}

  // 先写旧布局的池、名称和定位键，再附上完整对象键。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(pool, bl);
    encode(key.name, bl);
    encode(loc, bl);
    // 新读端通过完整键取得旧布局中缺少的实例标识。
    encode(key, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本恢复对象位置，兼容只存名称的旧记录。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 先读取旧格式也具备的三个定位字段。
    decode(pool, bl);
    decode(key.name, bl);
    decode(loc, bl);
    // 版本二起再用完整键覆盖先前读取的对象名。
    if (struct_v >= 2) {
      decode(key, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("pool", pool);
    f->dump_string("oid", key.name);
    f->dump_string("key", loc);
    f->dump_string("instance", key.instance);
  }
  static std::list<cls_rgw_obj> generate_test_instances() {
    std::list<cls_rgw_obj> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().pool = "mypool";
    ls.back().key.name = "myoid";
    ls.back().loc = "mykey";
    return ls;
  }

  // 估算单个对象占用的编码字节数，供发送端按大小拆分回收链。
  size_t estimate_encoded_size() const {
    // 结构头包含版本、兼容版本和长度。
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    constexpr size_t string_overhead = sizeof(__u32); // strings are encoded with 32-bit length prefix
    // 三个独立字符串各计一次长度前缀，完整对象键还需另外计入。
    return start_overhead +
        string_overhead + pool.size() +
        string_overhead + key.name.size() +
        string_overhead + loc.size() +
        key.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_obj)

// 回收链把一组待删除的底层对象交给垃圾回收队列。
struct cls_rgw_obj_chain {
  // 各元素保留自己的池、对象键和定位键。
  std::vector<cls_rgw_obj> objs;

  // 复制调用方提供的定位信息，将新对象追加到链尾。
  void push_obj(const std::string& pool, const cls_rgw_obj_key& key, const std::string& loc) {
    cls_rgw_obj obj;
    // 同时保留完整版本键和独立的定位键。
    obj.pool = pool;
    obj.key = key;
    obj.loc = loc;
    // 将已填好的对象移入向量，链持有自己的副本。
    objs.push_back(std::move(obj));
  }

  // 向量编码保留对象数量和追加顺序。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(objs, bl);
    ENCODE_FINISH(bl);
  }

  // 按元素布局还原整条回收链。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(objs, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->open_array_section("objs");
    for (const auto& o : objs) {
      f->open_object_section("obj");
      o.dump(f);
      f->close_section();
    }
    f->close_section();
  }
  static std::list<cls_rgw_obj_chain> generate_test_instances() {
    std::list<cls_rgw_obj_chain> ls;
    ls.emplace_back();
    return ls;
  }

  // 判断是否还有待提交的回收对象。
  bool empty() {
    return objs.empty();
  }

  // 估算整条链的编码大小，空链也包含结构头和元素数。
  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32);
    // 向量长度字段保存对象个数，自身占四字节。
    constexpr size_t size_overhead = sizeof(__u32); // size of the chain
    size_t chain_overhead = 0;
    // 对象名等字段长度可变，须逐个累计编码开销。
    for (auto& it : objs) {
      chain_overhead += it.estimate_encoded_size();
    }
    // 结构头和向量长度只在整条链上计算一次。
    return (start_overhead + size_overhead + chain_overhead);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_obj_chain)

// 一条垃圾回收任务以标签关联对象链和到期时间。
struct cls_rgw_gc_obj_info
{
  // 标签用于定位回收任务及选择队列分片。
  std::string tag;
  // 任务到期后需要回收的对象集合。
  cls_rgw_obj_chain chain;
  // 保存绝对到期时刻，对象类用当前时间加延迟秒数计算。
  ceph::real_time time;

  // 默认任务的标签和链均为空，入队前由调用方填充。
  cls_rgw_gc_obj_info() {}

  // 在同一条任务记录中写入标签、对象链和到期时刻。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tag, bl);
    encode(chain, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  // 读回任务时保留原到期时间，不重新计算延迟。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tag, bl);
    decode(chain, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("tag", tag);
    f->open_object_section("chain");
    chain.dump(f);
    f->close_section();
    f->dump_stream("time") << time;
  }
  static std::list<cls_rgw_gc_obj_info> generate_test_instances() {
    std::list<cls_rgw_gc_obj_info> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().tag = "footag";
    ceph_timespec ts{ceph_le32(21), ceph_le32(32)};
    ls.back().time = ceph::real_clock::from_ceph_timespec(ts);
    return ls;
  }

  // 拆分回收请求时，除链本身外还要预留任务的固定开销。
  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    // 标签按长度前缀和实际字符串字节数计入。
    constexpr size_t string_overhead = sizeof(__u32); // strings are encoded with 32-bit length prefix
    // 时间的秒和纳秒各占一个三十二位字段。
    constexpr size_t time_overhead = 2 * sizeof(ceph_le32); // time is stored as tv_sec and tv_nsec
    // 叠加结构头、标签、时间和整条链的编码大小。
    return start_overhead + string_overhead + tag.size() +
            time_overhead + chain.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_gc_obj_info)

// 生命周期工作线程通过分片头保存跨次扫描的进度。
struct cls_rgw_lc_obj_head
{
  // 本轮扫描的起始时间，以秒为单位。
  time_t start_date = 0;
  // 保存下一次处理的桶条目标识，空值参与轮次切换判断。
  std::string marker;
  // 上次分片扫描轮转的时间戳，用于限制重复扫描。
  time_t shard_rollover_date = 0;

  // 新分片还没有扫描位置或轮转记录。
  cls_rgw_lc_obj_head() {}

  // 时间统一转为六十四位无符号秒数，避免依赖本机时间类型宽度。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    // 起始时间和游标构成旧版已有的进度信息。
    uint64_t t = start_date;
    encode(t, bl);
    encode(marker, bl);
    // 版本二在游标后追加分片轮转时间。
    t = shard_rollover_date;
    encode(t, bl);
    ENCODE_FINISH(bl);
  }

  // 解码进度时显式处理没有轮转时间的旧分片头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    uint64_t t;
    // 先恢复起始时间和下一个桶的位置。
    decode(t, bl);
    start_date = static_cast<time_t>(t);
    decode(marker, bl);
    // 版本一没有轮转字段，用零表示未记录。
    if (struct_v < 2) {
      shard_rollover_date = 0;
    } else {
      // 新版把持久化的秒数转回本机时间类型。
      decode(t, bl);
      shard_rollover_date = static_cast<time_t>(t);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_lc_obj_head> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_obj_head)

// 生命周期分片中的每个桶独立记录处理进度。
struct cls_rgw_lc_entry {
  // 桶条目标识也可用作分片扫描的游标。
  std::string bucket;
  // 进入处理中状态时记录开始时间，单位为秒。
  uint64_t start_time; // if in_progress
  // 保存生命周期工作线程设置的处理状态码。
  uint32_t status;

  // 新条目尚未记录开始时间，状态码从零开始。
  cls_rgw_lc_entry()
    : start_time(0), status(0) {}

  // 复制条目时连同处理时间和状态一起保留。
  cls_rgw_lc_entry(const cls_rgw_lc_entry& rhs) = default;

  // 根据桶标识、开始秒数和状态构造完整条目。
  cls_rgw_lc_entry(const std::string& b, uint64_t t, uint32_t s)
    : bucket(b), start_time(t), status(s) {};

  // 持久化单桶进度，分片游标另存于头部。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    encode(start_time, bl);
    encode(status, bl);
    ENCODE_FINISH(bl);
  }

  // 读取桶标识及其上一次记录的处理时间和状态。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    decode(start_time, bl);
    decode(status, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<cls_rgw_lc_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_entry);


// used to track the initiator of a reshard entry on the reshard queue (log)
// 队列记录区分管理员发起的任务与动态重分片任务。
enum class cls_rgw_reshard_initiator : uint8_t {
  // 老版本没有发起方字段时使用未知值。
  Unknown = 0,
  // 表示管理员请求的重分片。
  Admin = 1,
  // 表示动态重分片机制生成的任务。
  Dynamic = 2,
};
std::string to_string(cls_rgw_reshard_initiator i);
inline std::ostream& operator<<(std::ostream& out, cls_rgw_reshard_initiator i) {
  return out << to_string(i);
}


// 重分片队列项描述目标桶实例和计划调整的分片数。
struct cls_rgw_reshard_entry
{
  // 记录任务所带的时间戳。
  ceph::real_time time;
  // 租户与桶名共同构成队列键。
  std::string tenant;
  // 同一租户内以桶名定位任务。
  std::string bucket_name;
  // 实例标识保存在值中，不参与队列键生成。
  std::string bucket_id;
  // 记录调整前的分片数。
  uint32_t old_num_shards {0};
  // 指定计划使用的目标分片数。
  uint32_t new_num_shards {0};
  // 缺少来源信息时保留未知值。
  cls_rgw_reshard_initiator initiator {cls_rgw_reshard_initiator::Unknown};

  // 默认任务尚未指定分片数量与发起方。
  cls_rgw_reshard_entry() {}

  // 写入版本三记录，发起方追加在两个分片数之后。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    // 先写时间和桶身份，包含不出现在队列键中的实例标识。
    encode(time, bl);
    encode(tenant, bl);
    encode(bucket_name, bl);
    encode(bucket_id, bl);
    // 原分片数和目标分片数按此顺序保存。
    encode(old_num_shards, bl);
    encode(new_num_shards, bl);
    encode(initiator, bl);
    ENCODE_FINISH(bl);
  }

  // 按队列记录版本跳过废弃字段并补齐缺失的发起方。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    // 先恢复所有版本共有的任务时间和桶身份。
    decode(time, bl);
    decode(tenant, bl);
    decode(bucket_name, bl);
    decode(bucket_id, bl);
    // 版本一在分片数之前还存有新实例标识，必须读过才能对齐。
    if (struct_v < 2) {
      std::string new_instance_id; // removed in v2
      decode(new_instance_id, bl);
    }
    // 读回调整前后的两个分片数。
    decode(old_num_shards, bl);
    decode(new_num_shards, bl);
    // 版本三起可以直接区分任务来源。
    if (struct_v >= 3) {
      decode(initiator, bl);
    } else {
      // 旧记录缺少来源依据，不能推定为管理员发起。
      initiator = cls_rgw_reshard_initiator::Unknown;
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_reshard_entry> generate_test_instances();

  // 由租户和桶名生成队列键，调用方提供可写字符串。
  static void generate_key(const std::string& tenant, const std::string& bucket_name, std::string *key);
  // 使用本条任务的租户和桶名复用同一组键规则。
  void get_key(std::string *key) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_entry)
