// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_common.h"

// 回包表以非负内部错误号为键，值依次为 HTTP 状态码和协议错误名。
typedef const std::map<int,const std::pair<int, const char*>> rgw_http_errors;

// 其他协议未命中专用表时也回退到这张表。
extern rgw_http_errors rgw_http_s3_errors;

// Swift 单独解释权限错误，例如将 EPERM 映射到 401。
extern rgw_http_errors rgw_http_swift_errors;

// 令牌服务请求优先检索其专用错误项。
extern rgw_http_errors rgw_http_sts_errors;

// 身份管理请求按协议标志启用此表。
extern rgw_http_errors rgw_http_iam_errors;

// 出站客户端只能根据远端状态归类，无法还原对端的具体内部错误。
static inline int rgw_http_error_to_errno(int http_err)
{
  // 整个成功区间都归零，包括没有响应正文的 204。
  if (http_err >= 200 && http_err <= 299)
    return 0;
  switch (http_err) {
    // 条件读取未修改时保留专门的返回值。
    case 304:
      return -ERR_NOT_MODIFIED;
    // 将请求格式问题归入无效参数。
    case 400:
      return -EINVAL;
    // 认证失败和下方的访问被拒返回不同错误号。
    case 401:
      return -EPERM;
    // 远端明确拒绝访问时返回访问权限错误。
    case 403:
        return -EACCES;
    // 未找到资源时让调用者按缺失处理。
    case 404:
        return -ENOENT;
    // 保留方法不受支持的协议语义。
    case 405:
        return -ERR_METHOD_NOT_ALLOWED;
    // 此处统一把冲突解释为非空，即使对端没有给出冲突原因。
    case 409:
        return -ENOTEMPTY;
    // 服务不可用映射为忙，是否重试由上层决定。
    case 503:
        return -EBUSY;
    // 未列出的状态包括尚未收到响应时的零值，统一返回内部错误。
    default:
        return -ERR_INTERNAL_ERROR;
  }

  return 0; /* unreachable */
}
