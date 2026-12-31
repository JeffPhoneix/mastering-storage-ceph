// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <iostream>
#include <map>

#include "include/types.h"

#include "rgw_xml.h"
#include "rgw_multi.h"
#include "rgw_op.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 单段结束时从子节点提取完成上传所需的段号和实体标签。
bool RGWMultiPart::xml_end(const char *el)
{
  // 只使用本段首次出现的段号和标签节点。
  RGWMultiPartNumber *num_obj = static_cast<RGWMultiPartNumber *>(find_first("PartNumber"));
  RGWMultiETag *etag_obj = static_cast<RGWMultiETag *>(find_first("ETag"));

  // 缺少任一节点都让解析器记录失败。
  if (!num_obj || !etag_obj)
    return false;

  // 从段号节点复制文本，避免改动原节点内容。
  string s = num_obj->get_data();
  // 空段号不能参与清单索引。
  if (s.empty())
    return false;

  // 这里采用宽松整数转换，未验证整串数字或段号范围。
  num = atoi(s.c_str());

  // 标签按原文复制，此处不检查非空或与已上传内容是否一致。
  s = etag_obj->get_data();
  etag = s;

  return true;
}

// 完成清单关闭时将各段整理为按段号索引的映射。
bool RGWMultiCompleteUpload::xml_end(const char *el) {
  // 只遍历名为 Part 的直接子节点。
  XMLObjIter iter = find("Part");
  RGWMultiPart *part = static_cast<RGWMultiPart *>(iter.get_next());
  // 每轮读取一个已完成字段解析的分段。
  while (part) {
    int num = part->get_num();
    string etag = part->get_etag();
    // 相同段号再次出现会覆盖先前标签，原始顺序不会保留。
    parts[num] = etag;
    // 取下一段，耗尽时得到空指针。
    part = static_cast<RGWMultiPart *>(iter.get_next());
  }
  // 即使没有分段也返回成功，操作层会单独拒绝空清单。
  return true;
}

// 派生解析器没有额外拥有的节点资源。
RGWMultiXMLParser::~RGWMultiXMLParser() {}

// 根据区分大小写的元素名创建专用节点。
XMLObj *RGWMultiXMLParser::alloc_obj(const char *el) {
  XMLObj *obj = NULL;
  // CompletedMultipartUpload is incorrect but some versions of some libraries use it, see PR #41700
  // 三种名称都能建清单节点，但完成操作只查前两种，单用 MultipartUpload 会被判为 XML 格式错误。
  if (strcmp(el, "CompleteMultipartUpload") == 0 ||
      strcmp(el, "CompletedMultipartUpload") == 0 ||
      strcmp(el, "MultipartUpload") == 0) {
    // 根节点负责汇总清单，不直接解析段号文本。
    obj = new RGWMultiCompleteUpload();
  } else if (strcmp(el, "Part") == 0) {
    // 段节点在关闭回调中检查必要字段。
    obj = new RGWMultiPart();
  } else if (strcmp(el, "PartNumber") == 0) {
    // 保存数字文本，稍后由父段转换。
    obj = new RGWMultiPartNumber();
  } else if (strcmp(el, "ETag") == 0) {
    // 标签节点保留原始正文。
    obj = new RGWMultiETag();
  }

  // 空指针让基类退回通用节点，不直接判定请求非法。
  return obj;
}

// RADOS 据此前缀尝试按有序键列举，发现段号不连续时改用全量读取重试。
bool is_v2_upload_id(const string& upload_id)
{
  const char *uid = upload_id.c_str();

  // 比较长度扣除字符串终止符，任一前缀匹配即可，后缀允许为空。
  return (strncmp(uid, MULTIPART_UPLOAD_ID_PREFIX, sizeof(MULTIPART_UPLOAD_ID_PREFIX) - 1) == 0) ||
         (strncmp(uid, MULTIPART_UPLOAD_ID_PREFIX_LEGACY, sizeof(MULTIPART_UPLOAD_ID_PREFIX_LEGACY) - 1) == 0);
}

list<RGWUploadPartInfo> RGWUploadPartInfo::generate_test_instances()
{
  list<RGWUploadPartInfo> o;
  RGWUploadPartInfo i;
  i.num = 1;
  i.size = 10 * 1024 * 1024;
  i.etag = "etag";
  o.push_back(std::move(i));
  o.emplace_back();
  return o;
}

void RGWUploadPartInfo::dump(Formatter *f) const
{
  encode_json("num", num, f);
  encode_json("size", size, f);
  encode_json("etag", etag, f);
  utime_t ut(modified);
  encode_json("modified", ut, f);
  encode_json("past_prefixes", past_prefixes, f);
  encode_json("crypt_salt", crypt_salt, f);
}

