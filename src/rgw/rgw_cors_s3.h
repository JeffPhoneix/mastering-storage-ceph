// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <string>
#include <iosfwd>

#include <include/types.h>
#include <common/XMLFormatter.h>
#include <common/dout.h>
#include "rgw_xml.h"
#include "rgw_cors.h"

// 单条规则兼作 XML 节点，闭合后由配置节点复制规则数据。
class RGWCORSRule_S3 : public RGWCORSRule, public XMLObj
{
  // 借用当前操作的日志前缀，解析失败时可关联请求。
  const DoutPrefixProvider *dpp;
  public:
    // 基类先将方法位清零并把缓存期限置为未指定。
    RGWCORSRule_S3(const DoutPrefixProvider *dpp) : dpp(dpp) {}
    // 子节点由解析器管理，规则无需逐个释放。
    ~RGWCORSRule_S3() override {}
    
    // 任一受检字段非法就向 XML 解析器报告失败。
    bool xml_end(const char *el) override;
    // 将一条规则追加到调用者已打开的配置节。
    void to_xml(XMLFormatter& f);
};

// 在桶级规则列表与 S3 的配置根元素之间转换。
class RGWCORSConfiguration_S3 : public RGWCORSConfiguration, public XMLObj
{
  // 将整份配置的校验信息归入当前操作。
  const DoutPrefixProvider *dpp;
  public:
    // 保存借用的前缀直到根元素闭合。
    RGWCORSConfiguration_S3(const DoutPrefixProvider *dpp) : dpp(dpp) {}
    // 规则列表按值保存，由基类负责销毁。
    ~RGWCORSConfiguration_S3() override {}

    // 至少收集到一条规则才接受配置。
    bool xml_end(const char *el) override;
    // 向输出流写出带 S3 命名空间的完整配置。
    void to_xml(std::ostream& out);
};

// 为 PUT CORS 的 XML 解析器选择各元素的节点类型。
class RGWCORSXMLParser_S3 : public RGWXMLParser
{
  // 将请求日志上下文传给根节点和规则节点。
  const DoutPrefixProvider *dpp;
  // 保存调用方传入的 Ceph 上下文，本类分配节点时未读取它。
  CephContext *cct;

  // 返回的专用节点交给基类托管，空指针让基类使用普通节点。
  XMLObj *alloc_obj(const char *el) override;
public:
  // 两个上下文都由调用方持有。
  explicit RGWCORSXMLParser_S3(const DoutPrefixProvider *_dpp, CephContext *_cct) : dpp(_dpp), cct(_cct) {}
};
