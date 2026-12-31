// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/scope_guard.h"
#include "common/dns_resolve.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_

using namespace std;

namespace ceph {

// 底层查询入口固定失败，不向指定容量的应答缓冲区写入记录。
int ResolvHWrapper::res_query(const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return -1;
}

// 搜索入口同样不产生应答，返回负一表示没有可解析的字节数。
int ResolvHWrapper::res_search(const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return -1;
}

// 解析器销毁时释放其持有的底层查询包装对象。
DNSResolver::~DNSResolver()
{
  delete resolv_h;
}

// 别名查询不可用，失败时既不填别名也不更新是否找到的标志。
int DNSResolver::resolve_cname(CephContext *cct, const string& hostname,
    string *cname, bool *found)
{
  return -ENOTSUP;
}

// 此接口不解析主机地址，调用者不能在失败后使用旧地址作为本次结果。
int DNSResolver::resolve_ip_addr(CephContext *cct, const string& hostname,
    entity_addr_t *addr)
{
  return -ENOTSUP;
}

// 未指定域名时传空串，复用带域名版本的返回约定。
int DNSResolver::resolve_srv_hosts(CephContext *cct, const string& service_name,
    const SRV_Protocol trans_protocol,
    map<string, DNSResolver::Record> *srv_hosts)
{
  return this->resolve_srv_hosts(cct, service_name, trans_protocol, "", srv_hosts);
}

// 指定域名也不支持服务发现，监视器地址表收到错误后不会遍历输出记录。
int DNSResolver::resolve_srv_hosts(CephContext *cct, const string& service_name,
    const SRV_Protocol trans_protocol, const string& domain,
    map<string, DNSResolver::Record> *srv_hosts)
{
  return -ENOTSUP;
}

}
