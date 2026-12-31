// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <map>
#include <string>
#include <iostream>

#include "include/types.h"

#include "rgw_tag_s3.h"

using namespace std;

// 从当前 Tag 节点读取一对必需字段，结构错误交给请求层转换。
void RGWObjTagEntry_S3::decode_xml(XMLObj *obj) {
  // 必需标志检查 Key 元素是否存在，空文本还会进入后续校验。
  RGWXMLDecoder::decode_xml("Key", key, obj, true);
  // 即使标签没有值也要提供 Value 元素，缺失时解码器抛出异常。
  RGWXMLDecoder::decode_xml("Value", val, obj, true);
}

// 单条输出先编码两个字段，再检查文本是否为空。
void RGWObjTagEntry_S3::dump_xml(Formatter *f) const {
  // 两次编码都发生在检查之前，异常不会撤销已交给格式化器的内容。
  encode_xml("Key", key, f);
  encode_xml("Value", val, f);

  // 空键优先报错，即使值也为空也只会抛出第一个异常。
  if (key.empty()) {
    throw RGWXMLDecoder::err("empty key");
  }

  // 单条输出拒绝空值，集合输出直接编码字段，不经过此检查。
  if (val.empty()) {
    throw RGWXMLDecoder::err("empty val");
  }
}

// 先解码全部 Tag 子节点，再把键值对加入当前集合。
void RGWObjTagSet_S3::decode_xml(XMLObj *obj) {
  // 临时向量保留逐项解码结果，字段缺失时尚未开始修改映射。
  vector<RGWObjTagEntry_S3> entries;

  // 允许 Tag 出现零次，以便表示空标签集。
  bool mandatory{false};
  // 同名子元素分别解码成条目，任一条缺少必需字段都会中断。
  RGWXMLDecoder::decode_xml("Tag", entries, obj, mandatory);

  // 按条目取出成对的键和值，引用只在临时向量存活时使用。
  for (auto& entry : entries) {
    const std::string& key = entry.get_key();
    const std::string& val = entry.get_val();
    // 基类按值插入多重映射，重复键不会覆盖先前条目。
    add_tag(key,val);
  }
}

// 按调用者指定的目标限制重建标签集，对象默认最多十条，桶标签请求传入五十条上限。
int RGWObjTagSet_S3::rebuild(RGWObjTags& dest) {
  int ret;
  // 按映射的键序逐条检查，同名键的每个条目都占一个名额。
  for (const auto &it : tag_map){
    // 目标检查数量、非空键及键值长度上限，键最多一百二十八字节，值最多二百五十六字节。
    ret = dest.check_and_add_tag(it.first, it.second);
    // 首个非法条目终止追加，先前成功插入的条目不会回滚。
    if (ret < 0)
      return ret;
  }
  // 空集合也能成功返回，调用者可继续编码目标集合。
  return 0;
}

// 解析 Tagging 内的集合层，普通对象上传的标签头另走字符串解析。
void RGWObjTagging_S3::decode_xml(XMLObj *obj) {
  // 外层必须包含 TagSet，内部是否有 Tag 由集合解码器判断。
  RGWXMLDecoder::decode_xml("TagSet", tagset, obj, true);
}

// 直接遍历映射输出响应，保留空值和同名键的各个条目。
void RGWObjTagSet_S3::dump_xml(Formatter *f) const {
  // 每个映射项单独输出，空映射不会产生占位标签。
  for (const auto& tag : tag_map){
    // 作用域结束时关闭本轮的 Tag，下一轮从同级元素开始。
    Formatter::ObjectSection os(*f, "Tag");
    // 将同一映射项的键和值写入当前 Tag，避免跨条目配对。
    encode_xml("Key", tag.first, f);
    encode_xml("Value", tag.second, f);
  }
}

