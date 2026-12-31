// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "dns_resolve.h"

#include <arpa/inet.h>

#include "include/scope_guard.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_

using std::map;
using std::string;

namespace ceph {

// 查询接口按给定名称取记录，搜索接口还会按系统解析器配置尝试搜索域。
// 两组接口都把报文写入调用方缓冲区，带 n 的版本使用本次借出的独立状态。
#ifdef HAVE_RES_NQUERY

int ResolvHWrapper::res_nquery(res_state s, const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return ::res_nquery(s, hostname, cls, type, buf, bufsz);
}

int ResolvHWrapper::res_nsearch(res_state s, const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return ::res_nsearch(s, hostname, cls, type, buf, bufsz);
}

#else

int ResolvHWrapper::res_query(const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return ::res_query(hostname, cls, type, buf, bufsz);
}

int ResolvHWrapper::res_search(const char *hostname, int cls,
    int type, u_char *buf, int bufsz) {
  return ::res_search(hostname, cls, type, buf, bufsz);
}

#endif

// 单例销毁前须结束所有查询，析构只能遍历已归还的状态。
DNSResolver::~DNSResolver()
{
  // 逐个用 res_nclose 释放解析器内部资源，再删除保存状态的结构体。
#ifdef HAVE_RES_NQUERY
  for (auto iter = states.begin(); iter != states.end(); ++iter) {
    struct __res_state *s = *iter;
    res_nclose(s);
    delete s;
  }
#endif
  // 所有空闲状态清理完毕后再释放单例持有的系统调用封装。
  delete resolv_h;
}

// get_state 在锁内取队首并摘链，解锁后只有借用者能操作这份状态。
// 队列为空时先解锁再分配，清零选项后调用 res_ninit，允许其他线程同时归还。
// 初始化失败就删除新对象并返回负的 EINVAL，只有成功时才写出状态指针。
// put_state 在同一把锁下把状态追加到队尾，下一次借用无需重新初始化。
#ifdef HAVE_RES_NQUERY
int DNSResolver::get_state(CephContext *cct, res_state *ps)
{
  lock.lock();
  if (!states.empty()) {
    res_state s = states.front();
    states.pop_front();
    lock.unlock();
    *ps = s;
    return 0;
  }
  lock.unlock();
  struct __res_state *s = new struct __res_state;
  s->options = 0;
  if (res_ninit(s) < 0) {
    delete s;
    lderr(cct) << "ERROR: failed to call res_ninit()" << dendl;
    return -EINVAL;
  }
  *ps = s;
  return 0;
}

void DNSResolver::put_state(res_state s)
{
  std::lock_guard l(lock);
  states.push_back(s);
}
#endif

// 查询主机别名，返回码描述处理结果，RGW 另看 found 决定能否使用输出。
int DNSResolver::resolve_cname(CephContext *cct, const string& hostname,
    string *cname, bool *found)
{
  // 先撤销命中标志，后续任何早退都不会让调用方采用旧的 cname。
  *found = false;

  // 取得独占状态后立即注册退出清理，借用失败直接返回，解析中途退出也会归还。
#ifdef HAVE_RES_NQUERY
  res_state res;
  int r = get_state(cct, &res);
  if (r < 0) {
    return r;
  }
  auto put_state = make_scope_guard([res, this] {
      this->put_state(res);
    });
#endif

#define LARGE_ENOUGH_DNS_BUFSIZE 1024
  // 栈上保存本次查询的原始报文，后续压缩指针都相对报文起点解释。
  unsigned char buf[LARGE_ENOUGH_DNS_BUFSIZE];

#define MAX_FQDN_SIZE 255
  // 为展开后的域名额外留一个字节存放字符串终止符。
  char host[MAX_FQDN_SIZE + 1];
  const char *origname = hostname.c_str();
  unsigned char *pt, *answer;
  unsigned char *answend;
  int len;

  // 只查询原名的互联网类 CNAME，旧接口不支持线程安全时仅在系统调用期间持锁。
#ifdef HAVE_RES_NQUERY
  len = resolv_h->res_nquery(res, origname, ns_c_in, ns_t_cname, buf, sizeof(buf));
#else
  {
# ifndef HAVE_THREAD_SAFE_RES_QUERY
    std::lock_guard l(lock);
# endif
    len = resolv_h->res_query(origname, ns_c_in, ns_t_cname, buf, sizeof(buf));
  }
#endif
  // 系统查询失败也按未命中返回，RGW 仍可沿原主机名继续处理。
  if (len < 0) {
    lderr(cct) << "res_query() failed" << dendl;
    return 0;
  }

  // 跳过固定报头，并在复用 len 前保存按响应长度计算的报文末端。
  answer = buf;
  pt = answer + NS_HFIXEDSZ;
  answend = answer + len;

  /* read query */
  // 问题区名称无法展开时无法定位后面的类型和类别，按参数错误退出。
  if ((len = dn_expand(answer, answend, pt, host, sizeof(host))) < 0) {
    lderr(cct) << "ERROR: dn_expand() failed" << dendl;
    return -EINVAL;
  }
  // 按名称在报文中占用的字节数前进，压缩后的长度可能短于展开文本。
  pt += len;

  // 问题区还需两个各占两字节的字段，截断时停止读取。
  if (pt + 4 > answend) {
    lderr(cct) << "ERROR: bad reply" << dendl;
    return -EIO;
  }

  int type;
  // 按网络字节序读取问题类型并推进游标。
  NS_GET16(type, pt);

  // 此处核对的是回显的问题类型，类型不符就拒绝继续解释答案。
  if (type != ns_t_cname) {
    lderr(cct) << "ERROR: failed response type: type=" << type <<
      " (was expecting " << ns_t_cname << ")" << dendl;
    return -EIO;
  }

  // 略过问题类别后，游标指向第一条答案的属主名。
  pt += NS_INT16SZ; /* class */

  /* read answer */
  // 答案属主名无法展开时按未命中结束，与问题区解码失败的返回值不同。
  if ((len = dn_expand(answer, answend, pt, host, sizeof(host))) < 0) {
    return 0;
  }
  pt += len;
  ldout(cct, 20) << "name=" << host << dendl;

  // 答案的类型、类别、生存时间和数据长度共占十字节。
  if (pt + 10 > answend) {
    lderr(cct) << "ERROR: bad reply" << dendl;
    return -EIO;
  }

  // 读过答案类型但未再次比对，随后跳过其余固定字段到达记录数据。
  NS_GET16(type, pt);
  pt += NS_INT16SZ; /* class */
  pt += NS_INT32SZ; /* ttl */
  pt += NS_INT16SZ; /* size */

  // 用整个报文的边界展开目标名，展开失败时保留未命中状态。
  if ((len = dn_expand(answer, answend, pt, host, sizeof(host))) < 0) {
    return 0;
  }
  ldout(cct, 20) << "cname host=" << host << dendl;
  // 先把栈上的名称复制到调用方字符串，再把结果标为可用。
  *cname = host;

  *found = true;
  return 0;
}


// 单独查地址时由本层管理解析状态，内部重载只借用它完成查询。
int DNSResolver::resolve_ip_addr(CephContext *cct, const string& hostname,
    entity_addr_t *addr) {

  // 支持独立状态时借用失败立即返回，成功则在内部查询返回后归还，旧接口传空指针。
#ifdef HAVE_RES_NQUERY
  res_state res;
  int r = get_state(cct, &res);
  if (r < 0) {
    return r;
  }
  auto put_state = make_scope_guard([res, this] {
      this->put_state(res);
    });
  return this->resolve_ip_addr(cct, &res, hostname, addr);
#else
  return this->resolve_ip_addr(cct, NULL, hostname, addr);
#endif

}

// 将首条答案转换成 Ceph 地址，供单独查址或逐个解析服务目标复用。
int DNSResolver::resolve_ip_addr(CephContext *cct, res_state *res, const string& hostname, 
    entity_addr_t *addr) {

  // 每次查址单独分配报文空间，退出时自动释放，不覆盖外层仍在遍历的服务记录。
  auto nsbuf = std::make_unique<std::array<u_char, NS_MAXMSG>>();
  int len;
  // 根据绑定配置选择 IPv6 的 AAAA 或 IPv4 的 A，本次查询不尝试另一地址族。
  int family = cct->_conf->ms_bind_ipv6 ? AF_INET6 : AF_INET;
  int type = cct->_conf->ms_bind_ipv6 ? ns_t_aaaa : ns_t_a;

  // 独立状态可直接查询，旧接口需要串行时在返回报文后即解锁。
#ifdef HAVE_RES_NQUERY
  len = resolv_h->res_nquery(*res, hostname.c_str(), ns_c_in, type, nsbuf->data(), nsbuf->size());
#else
  {
# ifndef HAVE_THREAD_SAFE_RES_QUERY
    std::lock_guard l(lock);
# endif
    len = resolv_h->res_query(hostname.c_str(), ns_c_in, type, nsbuf->data(), nsbuf->size());
  }
#endif
  // 原样传回解析器的负值，外层服务发现可跳过这个目标。
  if (len < 0) {
    lderr(cct) << "res_query() failed" << dendl;
    return len;
  }
  // 零字节响应无法构成地址，按查址失败返回。
  else if (len == 0) {
    ldout(cct, 20) << "no address found for hostname " << hostname << dendl;
    return -1;
  }

  ns_msg handle;
  // 解析句柄引用本次报文，后续读取依赖初始化成功，此处未检查其返回值。
  ns_initparse(nsbuf->data(), len, &handle);

  // 有报文也可能没有答案，此时不能索引第零条记录。
  if (ns_msg_count(handle, ns_s_an) == 0) {
    ldout(cct, 20) << "no address found for hostname " << hostname << dendl;
    return -1;
  }

  ns_rr rr;
  int r;
  // 只解析首条答案，记录解析出错时不再尝试后续条目。
  if ((r = ns_parserr(&handle, ns_s_an, 0, &rr)) < 0) {
      lderr(cct) << "error while parsing DNS record" << dendl;
      return r;
  }

  char addr_buf[64];
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(addr_buf, 0, sizeof(addr_buf));
  // 按请求的地址族解释二进制数据，这里没有另行筛选答案类型。
  inet_ntop(family, ns_rr_rdata(rr), addr_buf, sizeof(addr_buf));
  // 只有文本能被 Ceph 地址解析器接受才返回成功，服务端口由外层补入。
  if (!addr->parse(addr_buf)) {
      lderr(cct) << "failed to parse address '" << (const char *)ns_rr_rdata(rr) 
        << "'" << dendl;
      return -1;
  }

  return 0;
}

// 未指定域时使用空后缀，让系统搜索配置参与服务发现。
int DNSResolver::resolve_srv_hosts(CephContext *cct, const string& service_name, 
    const SRV_Protocol trans_protocol,
    map<string, DNSResolver::Record> *srv_hosts) {
  return this->resolve_srv_hosts(cct, service_name, trans_protocol, "", srv_hosts);
}

// 将每个可解析的服务目标按短名写入调用方的映射。
int DNSResolver::resolve_srv_hosts(CephContext *cct, const string& service_name, 
    const SRV_Protocol trans_protocol, const string& domain,
    map<string, DNSResolver::Record> *srv_hosts) {

  // 整轮搜索和后续逐目标查址共用一次借用，作用域结束时统一归还。
#ifdef HAVE_RES_NQUERY
  res_state res;
  int r = get_state(cct, &res);
  if (r < 0) {
    return r;
  }
  auto put_state = make_scope_guard([res, this] {
      this->put_state(res);
    });
#endif

  // 外层报文须保留到遍历结束，记录中的名称和数据仍可能引用它。
  auto nsbuf = std::make_unique<std::array<u_char, NS_MAXMSG>>();
  int num_hosts;

  // 生成带下划线的服务和协议标签，只在显式指定域时追加点号和域名。
  string proto_str = srv_protocol_to_str(trans_protocol);
  string query_str = "_"+service_name+"._"+proto_str+(domain.empty() ? ""
      : "."+domain);
  int len;

  // 用搜索接口获取 SRV，必要的互斥只覆盖系统搜索，后续查址可再次取锁。
#ifdef HAVE_RES_NQUERY
  len = resolv_h->res_nsearch(res, query_str.c_str(), ns_c_in, ns_t_srv, nsbuf->data(),
      nsbuf->size());
#else
  {
# ifndef HAVE_THREAD_SAFE_RES_QUERY
    std::lock_guard l(lock);
# endif
    len = resolv_h->res_search(query_str.c_str(), ns_c_in, ns_t_srv, nsbuf->data(),
        nsbuf->size());
  }
#endif
  // 搜索失败向上传递，MonMap 会放弃本轮发现。
  if (len < 0) {
    lderr(cct) << "failed for service " << query_str << dendl;
    return len;
  }
  // 零字节响应按空结果返回，不清空调用方已有条目。
  else if (len == 0) {
    ldout(cct, 20) << "No hosts found for service " << query_str << dendl;
    return 0;
  }

  ns_msg handle;

  // 句柄借用外层缓冲区，此处直接使用初始化后的句柄读取答案数。
  ns_initparse(nsbuf->data(), len, &handle);

  // 答案数决定遍历上限，零条记录也属于正常返回。
  num_hosts = ns_msg_count (handle, ns_s_an);
  if (num_hosts == 0) {
    ldout(cct, 20) << "No hosts found for service " << query_str << dendl;
    return 0;
  }

  ns_rr rr;
  char full_target[NS_MAXDNAME];

  // 逐条处理答案，目标地址不可用只影响当前条目。
  for (int i = 0; i < num_hosts; i++) {
    int r;
    // 记录本身解析失败则中止整轮，先前写入的映射项不会回滚。
    if ((r = ns_parserr(&handle, ns_s_an, i, &rr)) < 0) {
      lderr(cct) << "Error while parsing DNS record" << dendl;
      return r;
    }

    // 从响应中的完整服务名提取搜索实际使用的域，保留协议标签后的点号。
    string full_srv_name = ns_rr_name(rr);
    string protocol = "_" + proto_str;
    string srv_domain = full_srv_name.substr(full_srv_name.find(protocol)
        + protocol.length());

    // 按 SRV 布局依次读取三个网络序的十六位整数，每次前进两字节。
    auto rdata = ns_rr_rdata(rr);
    uint16_t priority = ns_get16(rdata); rdata += NS_INT16SZ;
    uint16_t weight = ns_get16(rdata); rdata += NS_INT16SZ;
    uint16_t port = ns_get16(rdata); rdata += NS_INT16SZ;
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(full_target, 0, sizeof(full_target));
    // 余下数据是目标域名，解压时需要整个外层报文来解释名称引用。
    ns_name_uncompress(ns_msg_base(handle), ns_msg_end(handle),
                       rdata, full_target, sizeof(full_target));

    entity_addr_t addr;
    // 复用外层解析状态同步查址，内部查询不会把状态提前放回池中。
#ifdef HAVE_RES_NQUERY
    r = this->resolve_ip_addr(cct, &res, full_target, &addr);
#else
    r = this->resolve_ip_addr(cct, NULL, full_target, &addr);
#endif

    // 仅查址成功的目标进入结果集，全部跳过时函数仍可返回零。
    if (r == 0) {
      // 地址记录只提供主机地址，监听端口取自当前 SRV 记录。
      addr.set_port(port);
      string target = full_target;
      // 查找域串第一次出现的位置，这里没有要求它恰好位于末尾。
      auto end = target.find(srv_domain);
      // 找不到域串就无法按此规则提取短名，整轮以参数错误结束。
      if (end == target.npos) {
	lderr(cct) << "resolved target not in search domain: "
		   << target << " / " << srv_domain << dendl;
	return -EINVAL;
      }
      // 截取域串之前的名称作为键，相同短名由后处理的记录覆盖。
      target = target.substr(0, end);
      // 连同优先级和权重交给 MonMap，本层不做加权选择。
      (*srv_hosts)[target] = {priority, weight, addr};
    }
  }
  return 0;
}

}
