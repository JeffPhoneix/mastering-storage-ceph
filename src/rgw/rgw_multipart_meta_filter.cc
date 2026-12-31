// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_multipart_meta_filter.h"

// 分段上传的元数据名以此结尾，分段正文另有编号。
const std::string MP_META_SUFFIX = ".meta";

// 从候选元数据名剥去上传标识及后缀，保留原键中已有的点号。
bool MultipartMetaFilter(const std::string& name, std::string& key) {
  // the length of the suffix so we can skip past it
  static const size_t MP_META_SUFFIX_LEN = MP_META_SUFFIX.length();

  size_t len = name.size();

  // make sure there's room for suffix plus at least one more
  // character
  // 后缀之前至少要留一个字节，后面才能从其前一位向左搜索。
  if (len <= MP_META_SUFFIX_LEN)
    return false;

  // 只从最后一个可能匹配的位置开始，跳过键名内部的同名片段。
  size_t pos = name.find(MP_META_SUFFIX, len - MP_META_SUFFIX_LEN);
  // 末尾不符时直接排除，保留调用者原有的输出值。
  if (pos == std::string::npos)
    return false;

  // 从右侧找上传标识前的分隔点，避免截断带扩展名的对象键。
  pos = name.rfind('.', pos - 1);
  // 仅有末尾的 .meta 仍不足以划出上传标识。
  if (pos == std::string::npos)
    return false;

  // 这里只取分隔点左边的内容，形如 a..meta 的名字也会得到键 a。
  key = name.substr(0, pos);

  return true;
}
