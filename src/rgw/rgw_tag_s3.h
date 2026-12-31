// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>
#include <iostream>
#include <include/types.h>
#include <common/Formatter.h>
#include <expat.h>

#include "rgw_tag.h"
#include "rgw_xml.h"

// 对应一个 Tag 子树，暂存 XML 文本供集合解码后统一检查。
class RGWObjTagEntry_S3
{
  // 保存 Key 元素的内容，空键在写入目标集合时被拒绝。
  std::string key;
  // 保存 Value 元素的内容，元素存在时文本可以为空。
  std::string val;
public:
  // 解码器先构造空条目，再从子元素填充两个字符串。
  RGWObjTagEntry_S3() {}
  // 从现有键值复制一份，条目不依赖传入字符串的寿命。
  RGWObjTagEntry_S3(const std::string &k, const std::string &v):key(k),val(v) {};
  // 两个字符串随条目销毁，访问器返回的引用也随之失效。
  ~RGWObjTagEntry_S3() {}

  // 借用条目中的键，供集合复制到自身的映射中。
  const std::string& get_key () const { return key; }
  // 借用与当前键配对的值，不转移字符串所有权。
  const std::string& get_val () const { return val; }

  // 输出单条标签的两个字段，遇到空键或空值会抛出异常。
  void dump_xml(Formatter *f) const;
  // 要求两个子元素都存在，缺失时向外传播 XML 解码异常。
  void decode_xml(XMLObj *obj);
};

// 复用基类的多重映射保存 TagSet，允许先收集再按用途限制数量。
class RGWObjTagSet_S3: public RGWObjTags
{
public:
  // 按目标集合的上限逐条追加，出错时已追加的条目仍在目标中。
  int rebuild(RGWObjTags& dest);

  // 为当前集合中的每个键值对输出一个 Tag 元素。
  void dump_xml(Formatter *f) const;
  // 允许 TagSet 内没有 Tag，条目数和文本长度留给重建阶段检查。
  void decode_xml(XMLObj *obj);
};

// 对应请求中的 Tagging 外层，封装必需的标签集合。
class RGWObjTagging_S3
{
  // 在请求完成解码后保留各条目，供调用者选择对象或桶的数量上限。
  RGWObjTagSet_S3 tagset;
public:
  // 缺少 TagSet 会抛出异常，空 TagSet 则可正常解码。
  void decode_xml(XMLObj *obj);
  // 调用者提供目标集合，只有重建成功后才应编码标签属性。
  int rebuild(RGWObjTags& dest) {
    // 透传逐项校验的首个错误，便于上层区分非法标签和 XML 结构错误。
    return tagset.rebuild(dest);
  }
};
