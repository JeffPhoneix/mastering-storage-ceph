// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <map>
#include <string>

#include <common/errno.h>
#include <boost/algorithm/string.hpp>

#include "rgw_tag.h"
#include "rgw_common.h"

using namespace std;

// 直接复制一对标签，同名键会新增一项，调用方负责预先校验。
void RGWObjTags::add_tag(const string& key, const string& val){
  tag_map.emplace(std::make_pair(key,val));
}

// 接管已准备好的键和值，绕过数量和长度检查。
void RGWObjTags::emplace_tag(std::string&& key, std::string&& val){
  tag_map.emplace(std::move(key), std::move(val));
}

// 在追加前按当前容器的容量和字符串字节数校验单项。
int RGWObjTags::check_and_add_tag(const string&key, const string& val){
  // 数量判断只检查恰好达到上限，直接插入的路径需自行维持数量约束。
  if (tag_map.size() == max_obj_tags ||
      key.size() > max_tag_key_size ||
      val.size() > max_tag_val_size ||
      // 键不能为空，值可以为空，长度恰好等于上限仍合法。
      key.size() == 0){
    return -ERR_INVALID_TAG;
  }

  // 所有限制通过后才修改集合，已有同名标签不会被覆盖。
  add_tag(key,val);

  return 0;
}

// 按 S3 标签请求头格式向现有集合追加键值对。
int RGWObjTags::set_from_string(const string& input){
  // 空输入成功返回，保留之前已有的标签。
  if (input.empty()) {
    return 0;
  }
  int ret=0;
  vector <string> kvs;
  // 先按原文中的与号切分，避免把编码后的 %26 误当成分隔符。
  boost::split(kvs, input, boost::is_any_of("&"));
  // 按输入顺序消费每段，连续分隔符产生的空键也会参与校验。
  for (const auto& kv: kvs){
    // 只用第一个等号划分键和值，后续等号留在值中。
    auto p = kv.find("=");
    string key,val;
    if (p != string::npos) {
      // 分别解码后再检查字节长度，编码形式的分隔符此时才还原。
      ret = check_and_add_tag(url_decode(kv.substr(0,p)),
                              url_decode(kv.substr(p+1)));
    } else {
      // 没有等号的片段按只有键、值为空的标签处理。
      ret = check_and_add_tag(url_decode(kv));
    }

    // 首个非法标签中止解析，之前追加的项不会回滚。
    if (ret < 0)
      return ret;
  }
  return ret;
}

void RGWObjTags::dump(Formatter *f) const
{
  f->open_object_section("tagset");
  for (auto& tag: tag_map){
    f->dump_string(tag.first.c_str(), tag.second);
  }
  f->close_section();
}

std::list<RGWObjTags> RGWObjTags::generate_test_instances()
{
  std::list<RGWObjTags> o;
  RGWObjTags r;
  r.add_tag("key1","val1");
  r.add_tag("key2","val2");
  o.push_back(std::move(r));
  o.emplace_back();
  return o;
}

