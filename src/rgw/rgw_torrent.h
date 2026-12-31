// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/ceph_crypto.h"
#include "common/dout.h"
#include "common/async/yield_context.h"

#include "rgw_putobj.h"
#include "rgw_sal_fwd.h"

//control characters
// 在现有输出末尾开启字典。
void bencode_dict(bufferlist& bl);
// 追加列表起始符，允许嵌套跟踪器分组。
void bencode_list(bufferlist& bl);
// 关闭当前整数或最内层容器。
void bencode_end(bufferlist& bl);

//key len
// 按字节长度和原文写键，无需字符串终止符。
void bencode_key(std::string_view key, bufferlist& bl);

//single values
// 追加带起止标记的十进制整数。
void bencode(int value, bufferlist& bl);

//single values
// 字符串值沿用键的长度前缀格式。
void bencode(std::string_view str, bufferlist& bl);

//dictionary elements
// 写入键和整数值，数值参数宽度为有符号整型。
void bencode(std::string_view key, int value, bufferlist& bl);

//dictionary elements
// 写入键和字符串值，两者各带自己的字节长度。
void bencode(std::string_view key, std::string_view value, bufferlist& bl);


// read the bencoded torrent file from the given object
// 读取对象保存的种子片段并补入当前配置，读取失败返回负值。
int rgw_read_torrent_file(const DoutPrefixProvider* dpp,
                          rgw::sal::Object* object,
                          ceph::bufferlist &bl,
                          optional_yield y);

// PutObj filter that builds a torrent file during upload
// 上传管线旁路计算分片摘要，原始数据继续向下游传递。
class RGWPutObj_Torrent : public rgw::putobj::Pipe {
  // 对象累计字节数达到此值即停用种子生成。
  size_t max_len = 0;
  // 每个完整分片的目标字节数，由调用方排除零值。
  size_t piece_len = 0;
  // 按上传顺序拼接分片的二进制摘要。
  bufferlist piece_hashes;
  // 已收到的对象字节数，跨多次调用累加。
  size_t len = 0;
  // 当前分片已计入摘要的字节数。
  size_t piece_offset = 0;
  // 已追加的摘要个数，包括结束时的不足一片。
  uint32_t piece_count = 0;
  // 在相邻输入段之间延续当前片的计算。
  ceph::crypto::SHA1 digest;

 public:
  // 绑定下游处理器以及对象和分片的字节限制。
  RGWPutObj_Torrent(rgw::sal::DataProcessor* next,
                    size_t max_len, size_t piece_len);

  // 空输入表示收尾，返回值沿用下游处理结果。
  int process(bufferlist&& data, uint64_t logical_offset) override;

  // after processing is complete, return the bencoded torrent file
  // 收尾后生成对象属性片段，到达大小上限则返回空缓冲。
  bufferlist bencode_torrent(std::string_view filename) const;
};
