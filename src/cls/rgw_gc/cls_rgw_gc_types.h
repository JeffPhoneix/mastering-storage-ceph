// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/types.h"
#include <unordered_map>

// 队列头保存延期索引及配额，溢出的标签映射单独存入对象扩展属性。
struct cls_rgw_gc_urgent_data
{
  // 键为对象链标签，值为延期后的绝对时间，严格晚于条目时间才屏蔽该条目。
  std::unordered_map<std::string, ceph::real_time> urgent_data_map;
  // 两处延期记录共用的条数上限，初始化请求的六十四位值在此收窄。
  uint32_t num_urgent_data_entries{0}; // requested by user
  // 头内映射的记账条数，试插超出字节限制时会回退。
  uint32_t num_head_urgent_entries{0}; // actual number of entries in queue head
  // 扩展属性的记账条数，列举和移除只在非零时查询溢出映射。
  uint32_t num_xattr_urgent_entries{0}; // actual number of entries in xattr in case of spill over

  // 按第一版格式生成通用队列头中的延期数据块。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 只嵌入头内映射，扩展属性中的标签不在此重复编码。
    encode(urgent_data_map, bl);
    // 依次保存总配额和两处计数，便于下次更新核对用量。
    encode(num_urgent_data_entries, bl);
    encode(num_head_urgent_entries, bl);
    encode(num_xattr_urgent_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 从队列头的数据块恢复延期筛选依据。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先恢复可直接按标签查询的头内记录。
    decode(urgent_data_map, bl);
    // 再读取配额与计数，此处不访问扩展属性核对实际条数。
    decode(num_urgent_data_entries, bl);
    decode(num_head_urgent_entries, bl);
    decode(num_xattr_urgent_entries, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->open_object_section("urgent_data_map");
    for (auto& i : urgent_data_map) {
      f->dump_string(i.first.c_str(), i.first);
    }
    f->close_section();
    f->dump_unsigned("num_urgent_data_entries", num_urgent_data_entries);
    f->dump_unsigned("num_head_urgent_entries", num_head_urgent_entries);
    f->dump_unsigned("num_xattr_urgent_entries", num_xattr_urgent_entries);
  }
  static std::list<cls_rgw_gc_urgent_data> generate_test_instances() {
    std::list<cls_rgw_gc_urgent_data> o;
    o.emplace_back();
    o.emplace_back();
    o.back().num_urgent_data_entries = 1024;
    o.back().num_head_urgent_entries = 512;
    o.back().num_xattr_urgent_entries = 512;
    return o;
  }
};
// 供队列方法直接编码和解码整块延期元数据。
WRITE_CLASS_ENCODER(cls_rgw_gc_urgent_data)
