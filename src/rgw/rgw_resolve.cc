// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <sys/types.h>
#include <netinet/in.h>
#include <arpa/nameser.h>
#include <resolv.h>

#include "acconfig.h"

#ifdef HAVE_ARPA_NAMESER_COMPAT_H
#include <arpa/nameser_compat.h>
#endif

#include "rgw_common.h"
#include "rgw_resolve.h"
#include "common/dns_resolve.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 包装层没有独占的 DNS 资源，析构时不删除共享解析器。
RGWResolver::~RGWResolver() {
}

// 每个包装对象都从公共 DNS 模块取得同一解析入口。
RGWResolver::RGWResolver() {
  // 保存借用指针，查询时再传入 Ceph 上下文。
  resolver = DNSResolver::get_instance();
}

// 将请求主机名交给公共解析器，原样传回查询状态和命中标记。
int RGWResolver::resolve_cname(const string& hostname, string& cname, bool *found) {
  // 底层先清除命中标记，返回零也可能没有可用别名。
  return resolver->resolve_cname(g_ceph_context, hostname, &cname, found);
}

// 应用初始化前该全局指针为零，查询路径依赖启动顺序。
RGWResolver *rgw_resolver;


// 在网关启动阶段建立供请求共用的包装对象。
void rgw_init_resolver()
{
  // 直接覆盖全局指针，调用方需避免重复初始化。
  rgw_resolver = new RGWResolver();
}

// 应用关闭时结束包装对象的生命周期。
void rgw_shutdown_resolver()
{
  // 删除后指针未清空，后续不能再次释放或发起解析。
  delete rgw_resolver;
}
