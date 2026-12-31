// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_USER_TYPES_H
#define CEPH_CLS_USER_TYPES_H

#include "include/encoding.h"
#include "include/types.h"
#include "include/utime.h"
#include "common/ceph_time.h"

// 桶描述同时用于目录存储和类请求，编码布局需兼容历史 RGW 数据。
/*
 * this needs to be compatible with rgw_bucket, as it replaces it
 */
struct cls_user_bucket {
  // 用户目录直接以桶名为键。
  std::string name;
  // 桶自身的标记，与列表分页用的扫描位置分开保存。
  std::string marker;
  // 桶实例标识，同名桶重新分片后可刷新此值。
  std::string bucket_id;
  // 非空时用放置规则标识替代显式池名。
  std::string placement_id;
  // 未指定规则标识时使用这组显式存储池。
  struct {
    // 保存桶数据所在池的名称。
    std::string data_pool;
    // 保存桶索引所在池，早期版本与数据共用池。
    std::string index_pool;
    // 承载额外数据的池名，旧格式可能没有此字段。
    std::string data_extra_pool;
  } explicit_placement;

  // 根据是否有放置规则选择可被相应版本 RGW 读取的布局。
  void encode(ceph::buffer::list& bl) const {
    /* since new version of this structure is not backward compatible,
     * we have older rgw running against newer osd if we encode it
     * in the new way. Only encode newer version if placement_id is
     * not empty, otherwise keep handling it as before
     */
    // 有规则时只发送规则标识，不再携带三个池名。
    if (!placement_id.empty()) {
      // 第九版要求解码方至少理解第八版布局。
      ENCODE_START(9, 8, bl);
      // 依次保存桶名、桶标记和字符串实例标识。
      encode(name, bl);
      encode(marker, bl);
      encode(bucket_id, bl);
      // 规则标识位于实例标识之后。
      encode(placement_id, bl);
      ENCODE_FINISH(bl);
    } else {
      // 无规则时仍写第七版，保留旧读端预期的字段位置。
      ENCODE_START(7, 3, bl);
      encode(name, bl);
      // 显式数据池紧跟桶名，早于桶标记和实例标识。
      encode(explicit_placement.data_pool, bl);
      encode(marker, bl);
      encode(bucket_id, bl);
      // 索引池和额外数据池则放在实例标识之后。
      encode(explicit_placement.index_pool, bl);
      encode(explicit_placement.data_extra_pool, bl);
      ENCODE_FINISH(bl);
    }
  }
  // 按存量版本恢复桶描述，兼容数值实例号和两种放置布局。
  void decode(ceph::buffer::list::const_iterator& bl) {
    // 允许读取兼容版本为八的第九版记录。
    DECODE_START_LEGACY_COMPAT_LEN(8, 3, 3, bl);
    decode(name, bl);
    // 第八版以前从桶名后直接读取数据池。
    if (struct_v < 8) {
      decode(explicit_placement.data_pool, bl);
    }
    // 第一版没有桶标记和实例标识。
    if (struct_v >= 2) {
      decode(marker, bl);
      // 第二、三版把实例标识存成无符号整数。
      if (struct_v <= 3) {
        uint64_t id;
        // 先按旧宽度读取，避免错位解释后续字段。
        decode(id, bl);
        char buf[16];
        // 在固定长度缓冲区内转为十进制文本，过长的表示会被截断。
        snprintf(buf, sizeof(buf), "%llu", (long long)id);
        bucket_id = buf;
      } else {
        // 从第四版起按字符串读取实例标识。
        decode(bucket_id, bl);
      }
    }
    // 旧布局在实例标识之后补齐其余显式池信息。
    if (struct_v < 8) {
      // 第五版才开始单独存储索引池。
      if (struct_v >= 5) {
        decode(explicit_placement.index_pool, bl);
      } else {
        // 更早的记录用数据池兼作索引池。
        explicit_placement.index_pool = explicit_placement.data_pool;
      }
      // 第七版增加额外数据池，旧版本不消费该字段。
      if (struct_v >= 7) {
        decode(explicit_placement.data_extra_pool, bl);
      }
    } else {
      // 新布局从这里读取放置规则标识。
      decode(placement_id, bl);
      // 仅第八版允许空规则后再附三个显式池名。
      if (struct_v == 8 && placement_id.empty()) {
        decode(explicit_placement.data_pool, bl);
        decode(explicit_placement.index_pool, bl);
        decode(explicit_placement.data_extra_pool, bl);
      }
    }
    // 按记录长度越过未消费的兼容尾部，供外层继续解码。
    DECODE_FINISH(bl);
  }

  // 排序只比较桶名，同名的不同实例在该顺序下等价。
  bool operator<(const cls_user_bucket& b) const {
    return name.compare(b.name) < 0;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_bucket> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_bucket)

// 目录值将桶身份、创建时刻和整桶用量保存在一起。
/*
 * this structure overrides RGWBucketEnt
 */
struct cls_user_bucket_entry {
  // 嵌入完整桶描述，列桶时可直接恢复实例信息。
  cls_user_bucket bucket;
  // 桶内对象用量的字节数。
  size_t size;
  // 按取整口径汇总的字节数，由统计来源提供。
  size_t size_rounded;
  // 桶创建时刻，同名重建时可由添加请求刷新。
  ceph::real_time creation_time;
  // 桶内对象数量，汇总到用户头的条目总数。
  uint64_t count;
  // 标明更新或删除前是否应从用户汇总中扣回本条统计。
  bool user_stats_sync;

  // 新条目从零用量且尚未入账开始，首次添加无需扣旧值。
  cls_user_bucket_entry() : size(0), size_rounded(0), count(0), user_stats_sync(false) {}

  // 保留旧版字段位置，在尾部追加更精确的创建时间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(9, 5, bl);
    // 将平台相关的大小统一按六十四位无符号数编码。
    uint64_t s = size;
    // 旧时间槽使用自纪元起的秒数，写入三十二位字段。
    __u32 mt = ceph::real_clock::to_time_t(creation_time);
    std::string empty_str;  // originally had the bucket name here, but we encode bucket later
    // 旧桶名位置仍占一个空串，实际名称由后面的桶描述携带。
    encode(empty_str, bl);
    // 按历史位置写入字节数、秒级时间和对象数。
    encode(s, bl);
    encode(mt, bl);
    encode(count, bl);
    // 嵌套桶描述自行选择放置布局。
    encode(bucket, bl);
    // 取整字节数也使用与原始字节数相同的固定宽度。
    s = size_rounded;
    encode(s, bl);
    // 入账标志随快照持久化，供下次调整汇总时判断。
    encode(user_stats_sync, bl);
    // 另存完整创建时刻，供第七版及之后的读端使用。
    encode(creation_time, bl);
    //::encode(placement_rule, bl); removed in v9
    ENCODE_FINISH(bl);
  }
  // 从不同年代的目录值恢复当前桶统计结构。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(9, 5, 5, bl);
    __u32 mt;
    uint64_t s;
    std::string empty_str;  // backward compatibility
    // 消费历史桶名槽，保持后续计量字段对齐。
    decode(empty_str, bl);
    // 先读原始字节数和旧的秒级时间槽。
    decode(s, bl);
    decode(mt, bl);
    size = s;
    // 旧版缺少后置创建时间，只能从秒数恢复。
    if (struct_v < 7) {
      creation_time = ceph::real_clock::from_time_t(mt);
    }
    // 第二版起才单独记录对象数。
    if (struct_v >= 2)
      decode(count, bl);
    // 第三版起从嵌套结构恢复桶身份。
    if (struct_v >= 3)
      decode(bucket, bl);
    // 第四版才提供独立的取整字节数。
    if (struct_v >= 4)
      decode(s, bl);
    // 未读到独立值时，临时量仍是原始字节数。
    size_rounded = s;
    // 第六版以前没有入账标志，新构造的条目保留默认假值。
    if (struct_v >= 6)
      decode(user_stats_sync, bl);
    // 第七版起使用尾部完整时间而非前面的秒级副本。
    if (struct_v >= 7)
      decode(creation_time, bl);
    // 第八版独有的放置规则仍须读过，当前结构不再保留它。
    if (struct_v == 8) { // added in v8, removed in v9
      std::string placement_rule;
      decode(placement_rule, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_bucket_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_bucket_entry)

// 用户目录的三项汇总也用作分页重算的统计载体。
struct cls_user_stats {
  // 所有计入桶的对象总数，不是目录中的桶数。
  uint64_t total_entries;
  // 各桶原始用量相加的字节数。
  uint64_t total_bytes;
  // 各桶取整用量相加的字节数。
  uint64_t total_bytes_rounded;

  // 空头与新一页重算结果均从三个零值开始。
  cls_user_stats()
    : total_entries(0),
      total_bytes(0),
      total_bytes_rounded(0) {}

  // 以独立版本封装三项计量，供头部和分页消息复用。
  void encode(ceph::buffer::list& bl) const {
     ENCODE_START(1, 1, bl);
    // 先写对象数，再按原始和取整两种口径写字节数。
    encode(total_entries, bl);
    encode(total_bytes, bl);
    encode(total_bytes_rounded, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序恢复三项同宽计数，避免混淆两种用量。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(total_entries, bl);
    decode(total_bytes, bl);
    decode(total_bytes_rounded, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_stats> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_stats)

// 用户桶目录的 OMAP 头同时保存用量和两个独立时间点。
/*
 * this needs to be compatible with rgw_bucket, as it replaces it
 */
struct cls_user_header {
  // 增量更新按每个桶的旧值和新值调整这份汇总。
  cls_user_stats stats;
  // 完成通知推进此时间，重算构造新头时未继承它。
  ceph::real_time last_stats_sync;     /* last time a full stats sync completed */
  // 批量更新取较晚的请求时间，重算则直接采用请求时间。
  ceph::real_time last_stats_update;   /* last time a stats update was done */

  // 将汇总和两个时间戳一起写入同一份头部。
  void encode(ceph::buffer::list& bl) const {
     ENCODE_START(1, 1, bl);
    // 嵌套统计在前，后面依次是同步完成和更新时刻。
    encode(stats, bl);
    encode(last_stats_sync, bl);
    encode(last_stats_update, bl);
    ENCODE_FINISH(bl);
  }
  // 读取完整头部，使只改一个时间戳的操作能保留其余内容。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(stats, bl);
    // 两个时间字段类型相同，按协议先恢复同步完成时间。
    decode(last_stats_sync, bl);
    decode(last_stats_update, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_header> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_header)

// 账户资源索引使用独立头格式，由目标索引对象区分资源类型。
// omap header for an account index object
struct cls_user_account_header {
  // 该索引中的资源个数，新增时与请求上限比较。
  uint32_t count = 0;

  // 将当前资源计数作为带版本的 OMAP 头保存。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }
  // 恢复数量以便新增检查配额或删除时递减。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(count, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_header> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_header)

// 账户索引值保留完整资源，供点查和按路径列举共用。
// account resource entry
struct cls_user_account_resource {
  // index by name for put/delete
  // 值中保留名称原有拼写，只有 OMAP 键转为小写。
  std::string name;
  // index by path for listing by PathPrefix
  // 路径实际存放在值内，列举先按名称取页再匹配路径。
  std::string path;
  // additional opaque metadata depending on resource type
  // 由 RGW 按资源类型编码，例如用户索引在这里携带用户标识。
  ceph::buffer::list metadata;

  // 将原名、路径和不透明元数据编码为单个索引值。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    encode(path, bl);
    // 保留资源专属编码边界，对象类无需理解其内部字段。
    encode(metadata, bl);
    ENCODE_FINISH(bl);
  }
  // 解开通用字段，元数据仍以缓冲区交由上层解释。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(name, bl);
    decode(path, bl);
    decode(metadata, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource)

void cls_user_gen_test_bucket(cls_user_bucket *bucket, int i);
void cls_user_gen_test_bucket_entry(cls_user_bucket_entry *entry, int i);
void cls_user_gen_test_stats(cls_user_stats *stats);
void cls_user_gen_test_header(cls_user_header *h);
void cls_user_gen_test_resource(cls_user_account_resource& r);

#endif
