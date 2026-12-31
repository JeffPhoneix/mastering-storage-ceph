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

#include <string.h>
#include <limits.h>

#include <iostream>
#include <map>

#include "common/XMLFormatter.h"
#include "include/types.h"

#include "rgw_cors_s3.h"
#include "driver/rados/rgw_user.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将内部规则展开为 GET CORS 响应中的一个重复元素。
void RGWCORSRule_S3::to_xml(XMLFormatter& f) {

  f.open_object_section("CORSRule");
  /*ID if present*/
  // 未指定标识时省略整个可选元素。
  if (id.length() > 0) {
    f.dump_string("ID", id);
  }
  /*AllowedMethods*/
  // 各方法位独立判断，同一规则可输出多个方法。
  if (allowed_methods & RGW_CORS_GET)
    f.dump_string("AllowedMethod", "GET");
  if (allowed_methods & RGW_CORS_PUT)
    f.dump_string("AllowedMethod", "PUT");
  if (allowed_methods & RGW_CORS_DELETE)
    f.dump_string("AllowedMethod", "DELETE");
  if (allowed_methods & RGW_CORS_HEAD)
    f.dump_string("AllowedMethod", "HEAD");
  if (allowed_methods & RGW_CORS_POST)
    f.dump_string("AllowedMethod", "POST");
  // COPY 在这里也有独立的序列化名称。
  if (allowed_methods & RGW_CORS_COPY)
    f.dump_string("AllowedMethod", "COPY");
  /*AllowedOrigins*/
  // 来源按集合顺序逐项输出，重复的来源已合并。
  for(set<string>::iterator it = allowed_origins.begin(); 
      it != allowed_origins.end(); 
      ++it) {
    string host = *it;
    f.dump_string("AllowedOrigin", host);
  }
  /*AllowedHeader*/
  // 每个允许的请求头模式各占一个元素。
  for(set<string>::iterator it = allowed_hdrs.begin(); 
      it != allowed_hdrs.end(); ++it) {
    f.dump_string("AllowedHeader", *it);
  }
  /*MaxAgeSeconds*/
  // 仅跳过未指定的哨兵值，零秒仍需写出。
  if (max_age != CORS_MAX_AGE_INVALID) {
    f.dump_unsigned("MaxAgeSeconds", max_age);
  }
  /*ExposeHeader*/
  // 可向浏览器暴露的响应头沿用列表顺序。
  for(list<string>::iterator it = exposable_hdrs.begin(); 
      it != exposable_hdrs.end(); ++it) {
    f.dump_string("ExposeHeader", *it);
  }
  f.close_section();
}

// 在规则结束时集中检查各类子节点，失败会使整份 XML 解析失败。
bool RGWCORSRule_S3::xml_end(const char *el) {
  XMLObjIter iter = find("AllowedMethod");
  XMLObj *obj;
  /*Check all the allowedmethods*/
  // 先取首项，缺少方法时会保留初始的零掩码并继续检查来源。
  obj = iter.get_next();
  if (obj) {
    // 遍历同名节点，重复声明同一方法不会增加新的权限位。
    for( ; obj; obj = iter.get_next()) {
      const char *s = obj->get_data().c_str();
      ldpp_dout(dpp, 10) << "RGWCORSRule::xml_end, el : " << el << ", data : " << s << dendl;
      // 方法名忽略大小写，逐项按位并入已有结果。
      if (strcasecmp(s, "GET") == 0) {
        allowed_methods |= RGW_CORS_GET;
      } else if (strcasecmp(s, "POST") == 0) {
        allowed_methods |= RGW_CORS_POST;
      } else if (strcasecmp(s, "DELETE") == 0) {
        allowed_methods |= RGW_CORS_DELETE;
      } else if (strcasecmp(s, "HEAD") == 0) {
        allowed_methods |= RGW_CORS_HEAD;
      } else if (strcasecmp(s, "PUT") == 0) {
        allowed_methods |= RGW_CORS_PUT;
      // 此实现接受 COPY 对应的方法位。
      } else if (strcasecmp(s, "COPY") == 0) {
        allowed_methods |= RGW_CORS_COPY;
      } else {
        // 有方法节点却无法识别其值时拒绝整条规则。
        return false;
      }
    }
  } 
  /*Check the id's len, it should be less than 255*/
  // 可选标识只读取第一个同名元素。
  XMLObj *xml_id = find_first("ID");
  if (xml_id != NULL) {
    string data = xml_id->get_data();
    // 按字节计长，恰好 255 字节仍可接受。
    if (data.length() > 255) {
      ldpp_dout(dpp, 0) << "RGWCORSRule has id of length greater than 255" << dendl;
      return false;
    }
    ldpp_dout(dpp, 10) << "RGWCORRule id : " << data << dendl;  
    id = data;
  }
  /*Check if there is atleast one AllowedOrigin*/
  // 来源是必填项，首项也要参加后面的模式校验。
  iter = find("AllowedOrigin");
  if (!(obj = iter.get_next())) {
    ldpp_dout(dpp, 0) << "RGWCORSRule does not have even one AllowedOrigin" << dendl;
    return false;
  }
  // 逐个检查来源，任何一项无效都会终止解析。
  for( ; obj; obj = iter.get_next()) {
    ldpp_dout(dpp, 10) << "RGWCORSRule - origin : " << obj->get_data() << dendl;
    /*Just take the hostname*/
    // 保留元素全文，此处没有拆分协议、主机或端口。
    string host = obj->get_data();
    // 来源不能为空且至多允许一个星号。
    if (validate_name_string(host) != 0)
      return false;
    // 用集合消除重复来源。
    allowed_origins.insert(allowed_origins.end(), host);
  }
  /*Check of max_age*/
  // 只解析首个预检缓存时长，缺省沿用基类哨兵值。
  iter = find("MaxAgeSeconds");
  if ((obj = iter.get_next())) {
    char *end = NULL;

    // 按十进制读取秒数，结束指针用于检查未消费的字符。
    unsigned long long ull = strtoull(obj->get_data().c_str(), &end, 10);
    // 有残留字符即失败，空串在此检查下会得到零。
    if (*end != '\0') {
      ldpp_dout(dpp, 0) << "RGWCORSRule's MaxAgeSeconds " << obj->get_data() << " is an invalid integer" << dendl;
      return false;
    }
    // 超出 32 位范围时仍接受规则，但将时长记为未指定。
    if (ull >= 0x100000000ull) {
      max_age = CORS_MAX_AGE_INVALID;
    } else  {
      // 最大的 32 位无符号数本身也与哨兵值重合。
      max_age = (uint32_t)ull;
    }
    ldpp_dout(dpp, 10) << "RGWCORSRule : max_age : " << max_age << dendl;
  }
  /*Check and update ExposeHeader*/
  // 暴露给客户端的响应头允许缺省。
  iter = find("ExposeHeader");
  if ((obj = iter.get_next())) {
    for(; obj; obj = iter.get_next()) {
      ldpp_dout(dpp, 10) << "RGWCORSRule - exp_hdr : " << obj->get_data() << dendl;
      // 按出现顺序保留名称，包括重复项。
      exposable_hdrs.push_back(obj->get_data());
    }
  }
  /*Check and update AllowedHeader*/
  // 允许的请求头另用集合保存，供预检匹配。
  iter = find("AllowedHeader");
  if ((obj = iter.get_next())) {
    for(; obj; obj = iter.get_next()) {
      ldpp_dout(dpp, 10) << "RGWCORSRule - allowed_hdr : " << obj->get_data() << dendl;
      string s = obj->get_data();
      // 头名模式与来源共用非空和星号数量限制。
      if (validate_name_string(s) != 0)
         return false;
      // 仅将通过校验的模式加入规则。
      allowed_hdrs.insert(allowed_hdrs.end(), s);
    }
  }
  return true;
}

// 将桶内规则依次写入同一份 S3 配置文档。
void RGWCORSConfiguration_S3::to_xml(ostream& out) {
  XMLFormatter f;
  // 根元素声明 S3 命名空间，子规则共用该上下文。
  f.open_object_section_in_ns("CORSConfiguration", XMLNS_AWS_S3);
  // 沿用规则列表顺序，避免改变来源匹配的优先次序。
  for(list<RGWCORSRule>::iterator it = rules.begin();
      it != rules.end(); ++it) {
    // 复用单条规则的 XML 输出逻辑。
    (static_cast<RGWCORSRule_S3 &>(*it)).to_xml(f);
  }
  f.close_section();
  // 所有元素闭合后才把格式化结果交给调用方。
  f.flush(out);
}

// 根节点闭合时把解析树中的规则转成桶配置值。
bool RGWCORSConfiguration_S3::xml_end(const char *el) {
  XMLObjIter iter = find("CORSRule");
  RGWCORSRule_S3 *obj;
  // 空配置返回失败，外层 PUT 会按 XML 格式错误处理。
  if (!(obj = static_cast<RGWCORSRule_S3 *>(iter.get_next()))) {
    ldpp_dout(dpp, 0) << "CORSConfiguration should have atleast one CORSRule" << dendl;
    return false;
  }
  // 从已经取出的首项开始，依次复制规则的基类部分。
  for(; obj; obj = static_cast<RGWCORSRule_S3 *>(iter.get_next())) {
    // 列表不保留解析器拥有的节点指针。
    rules.push_back(*obj);
  }
  return true;
}

// 标识节点只保存文本，长度由父规则检查。
class CORSRuleID_S3 : public XMLObj {
  public:
    CORSRuleID_S3() {}
    ~CORSRuleID_S3() override {}
};

// 来源节点把模式原文交给父规则。
class CORSRuleAllowedOrigin_S3 : public XMLObj {
  public:
    CORSRuleAllowedOrigin_S3() {}
    ~CORSRuleAllowedOrigin_S3() override {}
};

// 方法节点保留单个方法名，闭合规则时再合并方法位。
class CORSRuleAllowedMethod_S3 : public XMLObj {
  public:
    CORSRuleAllowedMethod_S3() {}
    ~CORSRuleAllowedMethod_S3() override {}
};

// 请求头节点承载允许的名称模式。
class CORSRuleAllowedHeader_S3 : public XMLObj {
  public:
    CORSRuleAllowedHeader_S3() {}
    ~CORSRuleAllowedHeader_S3() override {}
};

// 时长节点保留秒数字符串以便检查尾部字符。
class CORSRuleMaxAgeSeconds_S3 : public XMLObj {
  public:
    CORSRuleMaxAgeSeconds_S3() {}
    ~CORSRuleMaxAgeSeconds_S3() override {}
};

// 响应头节点的文本会按顺序加入暴露列表。
class CORSRuleExposeHeader_S3 : public XMLObj {
  public:
    CORSRuleExposeHeader_S3() {}
    ~CORSRuleExposeHeader_S3() override {}
};

// 按大小写精确匹配 XML 标签，返回由解析器接管的节点。
XMLObj *RGWCORSXMLParser_S3::alloc_obj(const char *el) {
  // 根节点负责汇总规则并拒绝空列表。
  if (strcmp(el, "CORSConfiguration") == 0) {
    return new RGWCORSConfiguration_S3(dpp);
  // 规则节点需要请求上下文来报告字段错误。
  } else if (strcmp(el, "CORSRule") == 0) {
    return new RGWCORSRule_S3(dpp);
  // 以下叶节点共用 XMLObj 的文本收集逻辑。
  } else if (strcmp(el, "ID") == 0) {
    return new CORSRuleID_S3;
  } else if (strcmp(el, "AllowedOrigin") == 0) {
    return new CORSRuleAllowedOrigin_S3;
  } else if (strcmp(el, "AllowedMethod") == 0) {
    return new CORSRuleAllowedMethod_S3;
  } else if (strcmp(el, "AllowedHeader") == 0) {
    return new CORSRuleAllowedHeader_S3;
  } else if (strcmp(el, "MaxAgeSeconds") == 0) {
    return new CORSRuleMaxAgeSeconds_S3;
  } else if (strcmp(el, "ExposeHeader")  == 0) {
    return new CORSRuleExposeHeader_S3;
  }
  // 未识别的名称交给基类创建普通节点，此处不会直接判错。
  return NULL;
}

