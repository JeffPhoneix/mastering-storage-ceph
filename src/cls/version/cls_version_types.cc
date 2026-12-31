// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/version/cls_version_types.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"


// 从 JSON 的两个独立字段恢复对象版本，二进制属性读取走另一个解码入口。
void obj_version::decode_json(JSONObj *obj)
{
  // 序号按无符号整数读取，缺少这个可选字段时重置为零。
  JSONDecoder::decode_json("ver", ver, obj);
  // 缺少标签时取空串，字段格式错误抛出时前面的序号可能已经更新。
  JSONDecoder::decode_json("tag", tag, obj);
}
