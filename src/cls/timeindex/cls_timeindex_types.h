// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_TIMEINDEX_TYPES_H
#define CEPH_CLS_TIMEINDEX_TYPES_H

#include "common/Formatter.h"
#include "include/encoding.h"
#include "include/types.h"
#include "include/utime.h"

class JSONObj;

// 新增和列举共用的记录格式，存入 OMAP 时会拆成主键与载荷。
struct cls_timeindex_entry {
  /* Mandatory timestamp. Will be part of the key. */
  // 写入时按秒和微秒生成排序前缀，列举时从主键解析时间。
  utime_t key_ts;
  /* Not mandatory. The name_ext field, if not empty, will form second
   * part of the key. Also, a non-empty key_ext is unique: when adding
   * an entry with key_ext that already exists, the old entry is
   * removed. */
  // 非空时还用于反向查找旧位置，空串只按时间主键区分记录。
  std::string key_ext;
  /* Become value of OMAP-based mapping. */
  // 业务方编码的原始字节，RGW 在这里存放对象过期提示。
  ceph::buffer::list value;

  // 默认时间为零，扩展名和载荷为空，解码或组装时再填充。
  cls_timeindex_entry() {}

  // 在请求和应答列表中按第一版结构编码单条记录。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先传组成主键的两个字段，随后传独立的业务载荷。
    encode(key_ts, bl);
    encode(key_ext, bl);
    encode(value, bl);
    ENCODE_FINISH(bl);
  }

  // 从传输记录中恢复三个字段，无需解析 OMAP 键字符串。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 按写入顺序取回时间、扩展名和载荷，载荷内部格式留给业务方解释。
    decode(key_ts, bl);
    decode(key_ext, bl);
    decode(value, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_timeindex_entry> generate_test_instances();
};
// 让列表编解码能逐项调用该记录的版本化读写方法。
WRITE_CLASS_ENCODER(cls_timeindex_entry)

#endif /* CEPH_CLS_TIMEINDEX_TYPES_H */
