// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include "rgw_xml.h"
#include "rgw_obj_types.h"
#include "rgw_compression_types.h"
#include "common/dout.h"
#include "rgw_sal_fwd.h"

#include "driver/rados/rgw_obj_manifest.h" // FIXME: subclass dependency

#define MULTIPART_UPLOAD_ID_PREFIX_LEGACY "2/"
#define MULTIPART_UPLOAD_ID_PREFIX "2~" // must contain a unique char that may not come up in gen_rand_alpha()

// 汇总完成分段上传请求中客户端声明的段号与实体标签。
class RGWMultiCompleteUpload : public XMLObj
{
public:
  // 新建空清单，段号映射在根元素关闭时填充。
  RGWMultiCompleteUpload() {}
  ~RGWMultiCompleteUpload() override {}
  // 根元素关闭时收集已解析的子段，非空检查留给操作层。
  bool xml_end(const char *el) override;

  // 按整数段号排序，同号条目只保留最后写入的标签。
  std::map<int, std::string> parts;
};

// 表示完成清单中的一段，由两个子元素提供匹配信息。
class RGWMultiPart : public XMLObj
{
  // 保留请求中的标签原文，供完成上传时与存储记录比较。
  std::string etag;
  // 段号初始为零，由结束回调解析文本后写入。
  int num;
public:
  RGWMultiPart() : num(0) {}
  ~RGWMultiPart() override {}
  // 两个子元素都存在且段号文本非空才组装该段。
  bool xml_end(const char *el) override;

  // 返回节点内标签的引用，根节点收集时复制其值。
  std::string& get_etag() { return etag; }
  // 提供转换后的整数段号作为映射键。
  int get_num() { return num; }
};

// 保存段号文本，转换规则由父节点统一处理。
class RGWMultiPartNumber : public XMLObj
{
public:
  RGWMultiPartNumber() {}
  ~RGWMultiPartNumber() override {}
};

// 承载客户端提供的实体标签文本。
class RGWMultiETag : public XMLObj
{
public:
  RGWMultiETag() {}
  ~RGWMultiETag() override {}
};

// 为完成上传的根元素、分段及其字段选择解析节点。
class RGWMultiXMLParser : public RGWXMLParser
{
  // 未识别元素返回空指针，交由通用解析器创建普通节点。
  XMLObj *alloc_obj(const char *el) override;
public:
  RGWMultiXMLParser() {}
  // 节点资源由解析器基类统一回收。
  virtual ~RGWMultiXMLParser() override;
};

// 识别以 2~ 或历史形式 2/ 开头的上传标识，不校验后缀。
extern bool is_v2_upload_id(const std::string& upload_id);
