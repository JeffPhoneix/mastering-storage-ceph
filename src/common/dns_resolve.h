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
#ifndef CEPH_DNS_RESOLVE_H
#define CEPH_DNS_RESOLVE_H

#include <netinet/in.h>
#ifndef _WIN32
#include <resolv.h>
#endif

#include "common/ceph_mutex.h"
#include "msg/msg_types.h"		// for entity_addr_t

#include <list>
#include <map>
#include <string>

namespace ceph {

/**
 * this class is used to facilitate the testing of
 * resolv.h functions.
 */
// 将系统查询和搜索接口集中在同一个多态对象中，结果写到调用方提供的报文区。
class ResolvHWrapper {
  public:
    // 允许持有基类指针的解析器销毁实际封装对象。
    virtual ~ResolvHWrapper() {}

    // query 按名称查询，search 可使用搜索域，带 n 的接口额外接收独立解析状态。
#ifdef HAVE_RES_NQUERY
    virtual int res_nquery(res_state s, const char *hostname, int cls, int type, 
        u_char *buf, int bufsz);

    virtual int res_nsearch(res_state s, const char *hostname, int cls, int type, 
        u_char *buf, int bufsz);
#else
    virtual int res_query(const char *hostname, int cls, int type,
        u_char *buf, int bufsz);

    virtual int res_search(const char *hostname, int cls, int type,
        u_char *buf, int bufsz);
#endif

};


/**
 * @class DNSResolver
 *
 * This is a singleton class that exposes the functionality of DNS querying.
 */
// 监视器发现和网关别名查询共享此入口，各次查询分别保存响应报文。
class DNSResolver {

  public:
    // singleton declaration
    // 首次使用时创建进程内单例，调用方只借用返回的指针。
    static DNSResolver *get_instance()
    {
      static DNSResolver instance;
      return &instance;
    }
    // 禁止复制或赋值，避免两个实例同时接管封装对象和空闲状态。
    DNSResolver(DNSResolver const&) = delete;
    void operator=(DNSResolver const&) = delete;

    // this function is used by the unit test
    static DNSResolver *get_instance(ResolvHWrapper *resolv_wrapper) {
      DNSResolver *resolv = DNSResolver::get_instance();
      delete resolv->resolv_h;
      resolv->resolv_h = resolv_wrapper;
      return resolv;
    }

    // 服务发现使用传输协议生成查询名的第二个标签。
    enum class SRV_Protocol {
      TCP, UDP
    };


    // 每个目标短名对应一条已补全端口的服务记录。
    struct Record {
      // 保留 DNS 给出的优先级，数值越小优先级越高。
      uint16_t priority;
      // 权重用于区分同一优先级内的目标，解析时原样保留。
      uint16_t weight;
      // 按值保存解析结果，报文释放后仍可用于构造监视器地址。
      entity_addr_t addr;
    };

    // 只有 found 为真时 cname 才是本次得到的别名，零返回值也可能表示未找到。
    int resolve_cname(CephContext *cct, const std::string& hostname,
        std::string *cname, bool *found);

    // 按配置选择一个地址族，成功时写出主机地址。
    /**
     * Resolves the address given a hostname.
     *
     * @param hostname the hostname to resolved
     * @param[out] addr the hostname's address
     * @returns 0 on success, negative error code on failure
     */
    int resolve_ip_addr(CephContext *cct, const std::string& hostname,
        entity_addr_t *addr);

    // 未传域名时由解析器搜索服务，零返回值不保证新增目标。
    /**
     * Returns the list of hostnames and addresses that provide a given
     * service configured as DNS SRV records.
     *
     * @param service_name the service name
     * @param trans_protocol the IP protocol used by the service (TCP or UDP)
     * @param[out] srv_hosts the hostname to address map of available hosts
     *             providing the service. If no host exists the map is not
     *             changed.
     * @returns 0 on success, negative error code on failure
     */
    int resolve_srv_hosts(CephContext *cct, const std::string& service_name,
        const SRV_Protocol trans_protocol, std::map<std::string, Record> *srv_hosts);

    // 显式域参与查询名拼接，遇到错误时已写入的目标可能仍在映射中。
    /**
     * Returns the list of hostnames and addresses that provide a given
     * service configured as DNS SRV records.
     *
     * @param service_name the service name
     * @param trans_protocol the IP protocol used by the service (TCP or UDP)
     * @param domain the domain of the service
     * @param[out] srv_hosts the hostname to address map of available hosts
     *             providing the service. If no host exists the map is not
     *             changed.
     * @returns 0 on success, negative error code on failure
     */
    int resolve_srv_hosts(CephContext *cct, const std::string& service_name,
        const SRV_Protocol trans_protocol, const std::string& domain,
        std::map<std::string, Record> *srv_hosts);

  private:
    // 单例负责创建和持有系统解析接口。
    DNSResolver() { resolv_h = new ResolvHWrapper(); }
    // 销毁时释放空闲状态和接口对象，要求在途借用已经结束。
    ~DNSResolver();

    // 独立状态模式下保护空闲链表，旧接口非线程安全时用于串行化系统查询。
    ceph::mutex lock = ceph::make_mutex("DNSResolver::lock");
    // 各查询通过此指针调用系统接口，生命周期由单例管理。
    ResolvHWrapper *resolv_h;
    // states 仅存放空闲指针，get_state 取出或新建，put_state 在查询结束后归还。
#ifdef HAVE_RES_NQUERY
    std::list<res_state> states;

    int get_state(CephContext *cct, res_state *ps);
    void put_state(res_state s);
#endif

    // 内部查址重载允许外层连续解析多个目标，状态仍由外层负责归还。
#ifndef _WIN32
    /* this private function allows to reuse the res_state structure used
     * by other function of this class
     */
    int resolve_ip_addr(CephContext *cct, res_state *res,
        const std::string& hostname, entity_addr_t *addr);
#endif

    // 生成协议标签正文，前导下划线由查询名拼接处统一添加。
    std::string srv_protocol_to_str(SRV_Protocol proto) {
      switch (proto) {
        case SRV_Protocol::TCP:
          return "tcp";
        case SRV_Protocol::UDP:
          return "udp";
      }
      // 未识别的枚举值产生空标签正文，不自动改用 TCP。
      return "";
    }

};

}

#endif

