// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <map>
#include <string>

#include "include/encoding.h"

namespace ceph { class Formatter; }

// 保存对象标签，普通 PUT 将非空集合编码为对象属性。
class RGWObjTags
{
public:
  // 多重映射保留重复键，遍历顺序由键的排序决定。
  using tag_map_t = std::multimap <std::string, std::string>;

protected:
  // 请求解析和属性解码都写入这份集合。
  tag_map_t tag_map;

  // 受检追加默认允许十项，重复键也计入总数。
  uint32_t max_obj_tags{10};
  // 按字符串字节数限制键长，最多一百二十八字节。
  static constexpr uint32_t max_tag_key_size{128};
  // 值最多二百五十六字节，允许零长度。
  static constexpr uint32_t max_tag_val_size{256};

 public:
  // 普通对象使用默认条数限制。
  RGWObjTags() = default;
  // 其他调用方可为当前集合单独指定上限。
  RGWObjTags(uint32_t max_obj_tags):max_obj_tags(max_obj_tags) {}

  // 普通 PUT 把编码结果放入 RGW_ATTR_TAGS 随属性交给写入器，条数上限不随之保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1,1,bl);
    encode(tag_map, bl);
    ENCODE_FINISH(bl);
  }

  // 优先读取二进制标签，旧文本格式仅在缓冲区解码出错后尝试。
  void decode(bufferlist::const_iterator &bl) {
    // Some older objects may have stored tags as a plain URL-encoded
    // string (e.g. "key=value") rather than binary ENCODE_START format.
    // Try binary decode first, fall back to set_from_string() on failure.
    // 保存当前位置，回退时必须从本属性开头重新读取。
    auto start_pos = bl;
    try {
      DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
      // 按容器格式直接恢复键值对，不走请求头的逐项校验。
      decode(tag_map, bl);
      DECODE_FINISH(bl);
    } catch (buffer::error& e) {
      // Failed binary decode. Try plain-text URL-encoded tag string.
      // 舍弃二进制尝试留下的部分结果，再把迭代器退回起点。
      tag_map.clear();
      bl = start_pos;
      std::string raw;
      try {
        // 旧格式没有长度头，调用方传入的剩余区间都将作为标签文本消费。
        auto remaining = bl.get_remaining();
        if (remaining > 0) {
          bl.copy(remaining, raw);
          // strip trailing null bytes
          // 只剔除尾部填充的零字节，保留正文中的字节。
          while (!raw.empty() && raw.back() == '\0') {
            raw.pop_back();
          }
        }
      } catch (buffer::error&) {
        // 回退读取也失败时抛出最初的二进制解码错误。
        throw e;
      }
      // 空文本或非法标签不能视为恢复成功，异常后集合可能已有部分标签。
      if (raw.empty() || set_from_string(raw) < 0) {
        throw e;
      }
    }
  }

  void dump(Formatter *f) const;
  static std::list<RGWObjTags> generate_test_instances();
  // 复制追加，不校验条数或长度。
  void add_tag(const std::string& key, const std::string& val="");
  // 移动追加，适用于调用方已完成校验的字符串。
  void emplace_tag(std::string&& key, std::string&& val);
  // 校验失败返回标签错误且不插入当前项。
  int check_and_add_tag(const std::string& key, const std::string& val="");
  // 统计实际条目数，同名键不合并。
  size_t count() const {return tag_map.size();}
  // 追加 URL 编码的请求标签，失败时保留已解析的前缀。
  int set_from_string(const std::string& input);
  // 清空内容而保留实例的条数上限。
  void clear() { tag_map.clear(); }
  // 写属性前据此跳过没有标签的对象。
  bool empty() const noexcept { return tag_map.empty(); }
  // 只读遍历时借用内部集合，无需复制键值。
  const tag_map_t& get_tags() const {return tag_map;}
  // 可写引用允许直接修改集合，调用方需自行维护约束。
  tag_map_t& get_tags() {return tag_map;}
};
WRITE_CLASS_ENCODER(RGWObjTags)
