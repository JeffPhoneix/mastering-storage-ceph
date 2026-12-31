// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_COMMON_PLUGINREGISTRY_H
#define CEPH_COMMON_PLUGINREGISTRY_H

#include <map>
#include <string>
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

extern "C" {
  // 动态库导出版本串，加载方按当前构建版本精确匹配。
  const char *__ceph_plugin_version();
  // 初始化入口在注册表锁内运行，须按传入的类型和名称登记工厂。
  int __ceph_plugin_init(CephContext *cct,
			 const std::string& type,
			 const std::string& name);
}

namespace ceph {

  // 各类插件工厂通过此基类交给注册表统一销毁。
  class Plugin {
  public:
    // 加载成功后保存动态库句柄，析构工厂后才能关闭。
    void *library;
    // 借用创建插件的上下文。
    CephContext *cct;

    // 注册期间句柄暂为空，待加载方回查成功后补入。
    explicit Plugin(CephContext *cct) : library(NULL), cct(cct) {}
    // 允许注册表经基类指针调用派生工厂的析构函数。
    virtual ~Plugin() {}
  };

  // 在同一上下文内按类型和名称复用插件工厂。
  class PluginRegistry {
  public:
    // 从所属上下文读取插件路径并传给初始化入口。
    CephContext *cct;
    // 保护两级索引，按需加载时还覆盖库初始化及回查。
    ceph::mutex lock = ceph::make_mutex("PluginRegistery::lock");
    // 构造时置假，本实现未用它协调并发加载。
    bool loading;
    // 置真时析构跳过工厂销毁和关库，显式移除仍会执行两步。
    bool disable_dlclose;
    // 外层按类型分组，内层以名称映射到已登记工厂。
    std::map<std::string,std::map<std::string,Plugin*> > plugins;

    // 新表默认允许析构时卸载动态库。
    explicit PluginRegistry(CephContext *cct);
    // 外部须先结束对插件的使用，析构不再加锁。
    ~PluginRegistry();

    // 调用方持锁，成功后表接管工厂，重名时保留原项。
    int add(const std::string& type, const std::string& name,
	    Plugin *factory);
    // 持锁移除并卸载，调用者须保证没有继续使用该库的对象。
    int remove(const std::string& type, const std::string& name);
    // 持锁查找已有工厂，缺失时返回空指针。
    Plugin *get(const std::string& type, const std::string& name);
    // 自行加锁并按需加载，返回借用指针，失败返回空。
    Plugin *get_with_load(const std::string& type, const std::string& name);

    // 持锁装载并校验注册结果，返回零或错误码。
    int load(const std::string& type,
	     const std::string& name);
    // 无参预加载入口在此仅有声明。
    int preload();
    // 按类型预加载的入口在此仅有声明。
    int preload(const std::string& type);
  };
}

#endif
