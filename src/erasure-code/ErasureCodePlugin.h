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

#ifndef CEPH_ERASURE_CODE_PLUGIN_H
#define CEPH_ERASURE_CODE_PLUGIN_H

#include <functional>

#include "common/ceph_mutex.h"
#include "ErasureCodeInterface.h"

// 动态库以固定的 C 符号名暴露版本和注册入口，加载器逐个查找。
extern "C" {
  // 返回供加载器与当前 Ceph 构建比较的版本串。
  const char *__erasure_code_version();
  // 入口按传入名称向已加锁的注册表登记工厂，目录可供依赖插件使用。
  int __erasure_code_init(char *plugin_name, char *directory);
}

namespace ceph {

  // 注册表缓存每种插件的工厂，各个配置对应的编解码实例由工厂另行创建。
  class ErasureCodePlugin {
  public:
    // 动态加载成功后由注册表保存库句柄，内建工厂保持为空。
    void *library;

    // 创建工厂时尚未完成动态库的注册核验。
    ErasureCodePlugin() :
      library(0) {}
    // 注册表通过基类指针释放具体工厂，随后才可关闭库。
    virtual ~ErasureCodePlugin() {}

    // 按配置选择算法并初始化实例，成功时把共享引用交给调用方。
    virtual int factory(const std::string &directory,
			ErasureCodeProfile &profile,
                        ErasureCodeInterfaceRef *erasure_code,
			std::ostream *ss) = 0;
  };

  // 进程内按插件名复用工厂，统一管理内建实现和共享库的生命周期。
  class ErasureCodePluginRegistry {
  public:
    // 查找、加载和登记共用此锁，避免并发首次请求重复装入同名插件。
    ceph::mutex lock = ceph::make_mutex("ErasureCodePluginRegistry::lock");
    // 标记按需工厂路径正在加载，直接预加载不设置此标志。
    bool loading = false;
    // 仅控制注册表析构时是否跳过关闭动态库。
    bool disable_dlclose = false;
    // 键是插件名，成功登记后表负责删除对应的工厂对象。
    std::map<std::string,ErasureCodePlugin*> plugins;

    // 动态库初始化回调和请求方通过同一单例交换工厂。
    static ErasureCodePluginRegistry singleton;

    // 默认构造时表为空，内建创建函数单独存放。
    ErasureCodePluginRegistry();
    // 销毁各工厂并按策略释放库句柄。
    ~ErasureCodePluginRegistry();

    // 返回全局注册表本身，取得引用并未取得表锁。
    static ErasureCodePluginRegistry &instance() {
      return singleton;
    }

    // 按名查找或加载插件，锁外创建实例并核对补齐默认值后的配置。
    int factory(const std::string &plugin,
		const std::string &directory,
		ErasureCodeProfile &profile,
		ErasureCodeInterfaceRef *erasure_code,
		std::ostream *ss);

    // 调用者持锁登记，重名时原工厂保留且新指针未被接管。
    int add(const std::string &name, ErasureCodePlugin *plugin);
    // 持锁移除工厂并关闭其动态库，调用方须确保没有仍依赖该库的使用者。
    int remove(const std::string &name);
    // 持锁查询得到借用指针，查不到时返回空指针。
    ErasureCodePlugin *get(const std::string &name);

    // 保存延迟创建内建工厂的函数，注册阶段需与读取该表的加载阶段隔离。
    static int register_builtin(
      const std::string &name,
      std::function<ErasureCodePlugin*()> create);

    // 调用方持锁，成功时输出已经登记的工厂指针。
    int load(const std::string &plugin_name,
	     const std::string &directory,
	     ErasureCodePlugin **plugin,
	     std::ostream *ss);

    // 一次持锁加载名单中的插件，首个错误会终止后续加载。
    int preload(const std::string &plugins,
		const std::string &directory,
		std::ostream *ss);
  };
}

#endif
