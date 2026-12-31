// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/* N.B., this header defines fundamental serialized types.  Do not
 * introduce changes or include files which can only be compiled in
 * radosgw or OSD contexts (e.g., rgw_sal.h, rgw_common.h)
 */

#pragma once

// 将非负字节数向上取整为旧格式要求的 KiB 数。
static inline int64_t rgw_rounded_kb(int64_t bytes)
{
  return (bytes + 1023) / 1024;
}

class JSONObj;

// 一份配额同时描述容量和对象数，两项可以分别解除限制。
struct RGWQuotaInfo {
  // 容量按字节保存，负值不限，零仍是有效上限。
  int64_t max_size;
  // 允许的对象总数，负值只关闭数量判断。
  int64_t max_objects;
  // 总开关关闭时即使已配置上限也不参与检查。
  bool enabled;
  /* Do we want to compare with raw, not rounded RGWStorageStats::size (true)
   * or maybe rounded-to-4KiB RGWStorageStats::size_rounded (false)? */
  // 为真时比较未取整的计费字节，否则每个对象按 4 KiB 向上取整。
  bool check_on_raw;

  // 新配额默认关闭，启用后若未另选口径则按取整大小判断。
  RGWQuotaInfo()
    : max_size(-1),
      max_objects(-1),
      enabled(false),
      check_on_raw(false) {
  }

  // 保留旧版字段顺序，在末尾追加精确字节数和比较口径。
  void encode(bufferlist& bl) const {
    // 写入第 3 版记录，兼容能读取第 1 版前缀的解码器。
    ENCODE_START(3, 1, bl);
    // 负上限先对绝对值取整再恢复符号，避免把不限误写成零。
    if (max_size < 0) {
      encode(-rgw_rounded_kb(abs(max_size)), bl);
    } else {
      // 旧读者只能看到向上取整后的 KiB 上限。
      encode(rgw_rounded_kb(max_size), bl);
    }
    // 数量和总开关紧随旧容量字段，各版本位置相同。
    encode(max_objects, bl);
    encode(enabled, bl);
    // 从第 2 版起保留原始字节值以免往返编码损失精度。
    encode(max_size, bl);
    // 第 3 版再记录是否免去逐对象取整。
    encode(check_on_raw, bl);
    ENCODE_FINISH(bl);
  }
  // 根据记录版本选择容量来源，读旧记录时保留现有比较口径。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(3, 1, 1, bl);
    int64_t max_size_kb;
    // 新版也要先消费兼容前缀才能对齐后续字段。
    decode(max_size_kb, bl);
    decode(max_objects, bl);
    decode(enabled, bl);
    // 第 1 版只有 KiB 值，换回字节后负值仍表示不限。
    if (struct_v < 2) {
      max_size = max_size_kb * 1024;
    } else {
      // 精确值优先于前缀中的近似值。
      decode(max_size, bl);
    }
    // 旧版不写此字段，新构造的对象因而沿用默认的取整判断。
    if (struct_v >= 3) {
      decode(check_on_raw, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  static std::list<RGWQuotaInfo> generate_test_instances();
  // 接受字节上限或旧式 KiB 上限的 JSON 配置。
  void decode_json(JSONObj *obj);

};
// 让包含配额的外层记录复用上述版本化编解码。
WRITE_CLASS_ENCODER(RGWQuotaInfo)

// 一次写请求可同时受两个独立范围的配额约束。
struct RGWQuota {
    // 汇总桶所有者名下用量，所有者可以是用户或账户。
    RGWQuotaInfo user_quota;
    // 只用目标桶的统计判断本桶是否超额。
    RGWQuotaInfo bucket_quota;
};
