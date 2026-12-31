// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/bloom_filter.hpp"
#include "common/Formatter.h"

#include <bit>
#include <numeric>

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::Formatter;

// 命中集封存时根据置位比例决定是否缩小位表。
double bloom_filter::density() const
{
  // TODO: use transform_reduce() in GCC-9 and up
  // 从零开始累计当前表内每个字节的置位数。
  unsigned set = std::accumulate(
    bit_table_.begin(),
    bit_table_.begin() + table_size_,
    0u, [](unsigned set, cell_type cell) {
      // 每个置位只计一次，重复插入同一键不会直接增加密度。
      return set + std::popcount(cell);
    });
  // 用总位数归一化，调用方需提供非空表。
  return (double)set / (table_size_ * sizeof(cell_type) * CHAR_BIT);
}

// 基础格式同时保存位表和解释它所需的散列参数。
void bloom_filter::encode(bufferlist& bl) const
{
  // 写入版本二的封装，最低兼容版本也是二。
  ENCODE_START(2, 2, bl);
  // 固定用六十四位传递盐数，避免直接编码本机长度类型。
  encode((uint64_t)salt_count_, bl);
  // 保留累计插入次数和判断已满所用的目标数量。
  encode((uint64_t)insert_count_, bl);
  encode((uint64_t)target_element_count_, bl);
  // 只传种子供接收端重新生成盐序列。
  encode((uint64_t)random_seed_, bl);
  // 向量编码自带长度，无需另写当前字节数。
  encode(bit_table_, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复基础过滤器，解码异常可能留下部分更新。
void bloom_filter::decode(bufferlist::const_iterator& p)
{
  DECODE_START(2, p);
  uint64_t v;
  // 先读散列轮数，稍后据此生成盐。
  decode(v, p);
  salt_count_ = v;
  // 恢复已插入次数，使归档判断延续编码前的状态。
  decode(v, p);
  insert_count_ = v;
  // 目标容量也用于估算不同键的数量。
  decode(v, p);
  target_element_count_ = v;
  // 生成盐之前必须恢复实际使用的种子。
  decode(v, p);
  random_seed_ = v;
  // 清掉旧盐，防止复用对象时新序列接在旧序列后面。
  salt_.clear();
  // 按盐数和种子重建查询路径。
  generate_unique_salt();
  // 读取实际位表，并以向量长度作为当前字节数。
  decode(bit_table_, p);
  table_size_ = bit_table_.size();
  DECODE_FINISH(p);
}

void bloom_filter::dump(Formatter *f) const
{
  f->dump_unsigned("salt_count", salt_count_);
  f->dump_unsigned("table_size", table_size_);
  f->dump_unsigned("insert_count", insert_count_);
  f->dump_unsigned("target_element_count", target_element_count_);
  f->dump_unsigned("random_seed", random_seed_);

  f->open_array_section("salt_table");
  for (std::vector<bloom_type>::const_iterator i = salt_.begin(); i != salt_.end(); ++i)
    f->dump_unsigned("salt", *i);
  f->close_section();

  f->open_array_section("bit_table");
  for (auto byte : bit_table_) {
    f->dump_unsigned("byte", (unsigned)byte);
  }
  f->close_section();
}

std::list<bloom_filter> bloom_filter::generate_test_instances()
{
  std::list<bloom_filter> ls;
  ls.push_back(bloom_filter(10, .5, 1));
  ls.push_back(bloom_filter(10, .5, 1));
  ls.back().insert("foo");
  ls.back().insert("bar");
  ls.push_back(bloom_filter(50, .5, 1));
  ls.back().insert("foo");
  ls.back().insert("bar");
  ls.back().insert("baz");
  ls.back().insert("boof");
  ls.back().insert("boogggg");
  return ls;
}


// 可压缩格式在基础编码之外另存取模顺序。
void compressible_bloom_filter::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 先嵌入当前位表和基础计数。
  bloom_filter::encode(bl);

  // 历史项数占四字节，包括最初的表长。
  uint32_t s = size_list.size();
  encode(s, bl);
  // 各次表长依原顺序以六十四位字节数写入。
  for (std::vector<size_t>::const_iterator p = size_list.begin();
       p != size_list.end(); ++p)
    encode((uint64_t)*p, bl);

  ENCODE_FINISH(bl);
}

// 解码封存的命中集时同时还原位表和折叠历史。
void compressible_bloom_filter::decode(bufferlist::const_iterator& p)
{
  DECODE_START(2, p);
  // 先恢复基础参数，再读取外层附加的长度序列。
  bloom_filter::decode(p);

  uint32_t s;
  // 按线上项数调整历史向量，覆盖旧的压缩记录。
  decode(s, p);
  size_list.resize(s);
  // 每轮读回一次映射使用的字节数，保留重复取模的先后关系。
  for (unsigned i = 0; i < s; i++) {
    uint64_t v;
    decode(v, p);
    size_list[i] = v;
  }

  DECODE_FINISH(p);
}

void compressible_bloom_filter::dump(Formatter *f) const
{
  bloom_filter::dump(f);

  f->open_array_section("table_sizes");
  for (std::vector<size_t>::const_iterator p = size_list.begin();
       p != size_list.end(); ++p)
    f->dump_unsigned("size", (uint64_t)*p);
  f->close_section();
}

std::list<compressible_bloom_filter> compressible_bloom_filter::generate_test_instances()
{
  std::list<compressible_bloom_filter> ls;
  ls.push_back(compressible_bloom_filter(10, .5, 1));
  ls.push_back(compressible_bloom_filter(10, .5, 1));
  ls.back().insert("foo");
  ls.back().insert("bar");
  ls.push_back(compressible_bloom_filter(50, .5, 1));
  ls.back().insert("foo");
  ls.back().insert("bar");
  ls.back().insert("baz");
  ls.back().insert("boof");
  ls.back().compress(20);
  ls.back().insert("boogggg");
  return ls;
}
