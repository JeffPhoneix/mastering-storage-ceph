// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * rgw_crypt_sanitize.cc
 *
 *  Created on: Mar 3, 2017
 *      Author: adam
 */

#include "rgw_common.h"
#include "rgw_crypt_sanitize.h"
#include "boost/algorithm/string/predicate.hpp"

namespace rgw {
namespace crypt_sanitize {
// 请求环境把目标对象的客户密钥头转为带 HTTP 前缀的下划线形式。
const char* HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY = "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
// 复制时源对象的解密密钥另占一个环境项。
const char* HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY = "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
// 元数据表和原始查询文本使用连字符形式的头名。
const char* x_amz_server_side_encryption_customer_key = "x-amz-server-side-encryption-customer-key";
// 复制源也可能通过查询参数携带客户密钥。
const char* x_amz_copy_source_server_side_encryption_customer_key = "x-amz-copy-source-server-side-encryption-customer-key";
// 表单策略用美元符号引用目标密钥字段。
const char* dollar_x_amz_server_side_encryption_customer_key = "$x-amz-server-side-encryption-customer-key";
// 源密钥变量也要按展开前的完整名字匹配。
const char* dollar_x_amz_copy_source_server_side_encryption_customer_key = "$x-amz-copy-source-server-side-encryption-customer-key";
// 各条路径共用固定占位文本，输出长度与原值无关。
const char* suppression_message = "=suppressed due to key presence=";

// 客户端枚举环境项时只过滤即将写入日志的值。
std::ostream& operator<<(std::ostream& out, const env& e) {
  // 关闭抑制时跳过全部检查，直接输出原值。
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs) {
    // 忽略大小写匹配两个完整环境名，避免连带隐藏算法或摘要头。
    if (boost::algorithm::iequals(
        e.name,
        HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY) ||
        boost::algorithm::iequals(
        e.name,
        HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY))
    {
      // 写出占位符后立即返回，避免落入末尾的原值输出。
      out << suppression_message;
      return out;
    }
    // 查询串按原文查找任一头名子串，不拆参数也不做 URL 解码。
    if (boost::algorithm::iequals(e.name, "QUERY_STRING") &&
        (boost::algorithm::ifind_first(
            e.value,
            x_amz_server_side_encryption_customer_key) ||
         boost::algorithm::ifind_first(
            e.value,
            x_amz_copy_source_server_side_encryption_customer_key)))
    {
      // 命中时连同其他查询参数一起隐藏。
      out << suppression_message;
      return out;
    }
  }
  out << e.value;
  return out;
}

// 记录元数据映射时使用规范化后的头名识别敏感值。
std::ostream& operator<<(std::ostream& out, const x_meta_map& x) {
  // 只有开启抑制且键名完整匹配时才替换该项。
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::iequals(x.name, x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::iequals(x.name, x_amz_copy_source_server_side_encryption_customer_key)))
  {
    out << suppression_message;
    return out;
  }
  out << x.value;
  return out;
}

// 策略比较日志依据操作数的原始变量名过滤求值结果。
std::ostream& operator<<(std::ostream& out, const s3_policy& x) {
  // 这里要求带美元符号的变量名，普通字面量不会按内容扫描。
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::iequals(x.name, dollar_x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::iequals(x.name, dollar_x_amz_copy_source_server_side_encryption_customer_key)))
  {
    out << suppression_message;
    return out;
  }
  out << x.value;
  return out;
}

// 签名串可能已经合并多个字段，因此根据请求环境决定是否整串隐藏。
std::ostream& operator<<(std::ostream& out, const auth& x) {
  // 查找失败以空指针表示，任一密钥头存在就抑制，值为空也无需比较。
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (x.s->info.env->get(HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY, nullptr) != nullptr ||
       x.s->info.env->get(HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY, nullptr) != nullptr))
  {
    out << suppression_message;
    return out;
  }
  // 输出选择不修改参与签名计算的原串。
  out << x.value;
  return out;
}

// 对缺少字段边界的日志片段执行整段检查。
std::ostream& operator<<(std::ostream& out, const log_content& x) {
  // 忽略大小写搜索头名，单独出现名字也会触发替换。
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::ifind_first(x.buf, x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::ifind_first(x.buf, x_amz_copy_source_server_side_encryption_customer_key))) {
    out << suppression_message;
    return out;
  }
  // 未触发抑制时按视图长度输出原文。
  out << x.buf;
  return out;
}

}
}
