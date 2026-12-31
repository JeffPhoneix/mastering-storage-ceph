// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_common.h"

namespace ceph {
  class DNSResolver;
}

// 为网关的主机名匹配提供查询规范名称的入口。
class RGWResolver {
  // 借用进程共享的 DNS 解析器，包装对象不负责释放它。
  DNSResolver *resolver;

public:
  // 销毁网关包装对象时保留底层单例。
  ~RGWResolver();
  // 构造时取得后续查询复用的解析器。
  RGWResolver();
  // 调用方须提供有效的 found 指针，仅在其为真时使用 cname，负返回值表示查询出错。
  int resolve_cname(const std::string& hostname, std::string& cname, bool *found);
};


// 应用启动时创建全局入口，须先于使用别名的请求。
extern void rgw_init_resolver(void);
// 请求停止使用入口后由应用统一释放一次。
extern void rgw_shutdown_resolver(void);
// REST 预处理通过此指针查询未直接匹配托管域的主机名。
extern RGWResolver *rgw_resolver;
