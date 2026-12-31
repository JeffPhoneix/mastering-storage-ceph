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

#include <cassert>
#include <errno.h>

#include "ceph_ver.h"
#include "ErasureCodePlugin.h"
#include "common/errno.h"
#include "include/dlfcn_compat.h"
#include "include/str_list.h"
#include "include/ceph_assert.h"

using namespace std;

#define PLUGIN_PREFIX "libec_"
#define PLUGIN_SUFFIX SHARED_LIB_SUFFIX
#define PLUGIN_INIT_FUNCTION "__erasure_code_init"
#define PLUGIN_VERSION_FUNCTION "__erasure_code_version"

namespace ceph {

// 各插件的初始化入口通过这个进程级对象把工厂交还给加载方。
ErasureCodePluginRegistry ErasureCodePluginRegistry::singleton;

// 使用成员初值建立空表，首次使用插件时再创建工厂。
ErasureCodePluginRegistry::ErasureCodePluginRegistry() = default;

// 注册表退出时逐项清理，析构期间要求外部已停止使用这些工厂。
ErasureCodePluginRegistry::~ErasureCodePluginRegistry()
{
  // 遍历已登记的工厂，未实例化的内建创建函数不在此表中。
  for (auto& name_plugin : plugins) {
    auto *plugin = name_plugin.second;
    // 每个成功登记的名字都应指向有效工厂。
    assert(plugin);
    // 删除对象后将无法再从它取得库句柄。
    void *library = plugin->library;
    // 具体析构函数可能位于动态库中，须先销毁对象。
    delete plugin;
    // 内建工厂没有句柄，禁用卸载时也保留动态库。
    if (library && !disable_dlclose) {
      dlclose(library);
    }
  }
}

// 显式撤销一个已登记工厂，缺失时向调用者报告名称不存在。
int ErasureCodePluginRegistry::remove(const std::string &name)
{
  // 调用方须将查表、销毁和摘除置于同一临界区。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 名称不存在时没有可释放的库或工厂。
  if (plugins.find(name) == plugins.end())
    return -ENOENT;
  std::map<std::string,ErasureCodePlugin*>::iterator plugin = plugins.find(name);
  // 暂存句柄，确保工厂析构时其代码仍然可用。
  void *library = plugin->second->library;
  delete plugin->second;
  // 显式移除只判断句柄，析构路径的禁用卸载开关在此不生效。
  if (library) {
    dlclose(library);
  }
  // 完成资源释放后删掉名字，后续请求可重新加载。
  plugins.erase(plugin);
  return 0;
}

// 把插件初始化入口交来的工厂登记到指定名称下。
int ErasureCodePluginRegistry::add(const std::string &name,
                                   ErasureCodePlugin* plugin)
{
  // 初始化回调沿用加载方持有的锁，此处只检查锁状态。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 拒绝重名以免覆盖旧工厂并丢失其库句柄。
  if (plugins.find(name) != plugins.end())
    return -EEXIST;
  // 插入成功后由注册表负责释放该工厂。
  plugins[name] = plugin;
  return 0;
}

// 查找已装入的工厂，缺失时不向表中插入占位项。
ErasureCodePlugin *ErasureCodePluginRegistry::get(const std::string &name)
{
  // 查询与增删共用锁，返回的裸指针不会延长工厂寿命。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 只有命中才使用下标访问，避免无意创建空条目。
  if (plugins.find(name) != plugins.end())
    return plugins[name];
  else
    return 0;
}

// 内建插件先登记创建函数，实际工厂仍由加载路径按需创建。
static std::map<std::string, std::function<ErasureCodePlugin*()>>&
builtin_plugins()
{
  // 函数内静态表在第一次注册或查找时建立。
  static std::map<std::string, std::function<ErasureCodePlugin*()>> reg;
  return reg;
}

// 保存内建插件创建函数，调用处需自行避免与加载并发修改此表。
int ErasureCodePluginRegistry::register_builtin(
  const std::string &name,
  std::function<ErasureCodePlugin*()> create)
{
  // 同名注册会替换创建函数，已经装入的工厂不随之变化。
  builtin_plugins()[name] = std::move(create);
  return 0;
}

// 为一份纠删码配置取得实例，插件装入和实例初始化分两个阶段。
int ErasureCodePluginRegistry::factory(const std::string &plugin_name,
				       const std::string &directory,
				       ErasureCodeProfile &profile,
				       ErasureCodeInterfaceRef *erasure_code,
				       ostream *ss)
{
  ErasureCodePlugin *plugin;
  {
    // 从查表到装入始终持锁，另一请求只能在登记完成或失败后再次查询。
    std::lock_guard l{lock};
    // 相同插件名可复用工厂，即使两次请求的编码参数不同。
    plugin = get(plugin_name);
    // 未命中才进入加载流程，预加载成功的名字直接跳过。
    if (plugin == 0) {
      // 标志只覆盖本次按需装入过程。
      loading = true;
      // 加载成功会通过输出指针返回登记到表里的工厂。
      int r = load(plugin_name, directory, &plugin, ss);
      // 在检查返回码之前撤销标志，失败返回也不会遗留加载状态。
      loading = false;
      // 加载失败直接返回，离开作用域时锁守卫释放表锁。
      if (r != 0)
	return r;
    }
  }

  // 离开表锁后再初始化算法，组合插件可再次请求子插件，期间须保持工厂存活。
  int r = plugin->factory(directory, profile, erasure_code, ss);
  // 初始化失败保留具体插件的错误码，不访问失败实例的配置。
  if (r)
    return r;
  // 比较工厂补齐后的配置与实例快照，防止两者对实际参数的理解不同。
  if (profile != (*erasure_code)->get_profile()) {
    *ss << __func__ << " profile " << profile << " != get_profile() "
	<< (*erasure_code)->get_profile() << std::endl;
    // 此时输出引用可能已赋值，调用者仍应按错误码判定失败。
    return -EINVAL;
  }
  return 0;
}

// 缺少版本入口时提供可用于统一比较和报错的版本串。
static const char *an_older_version() {
  return "an older version";
}

// 优先加载内建工厂，动态库还须通过版本、初始化和按名注册检查。
int ErasureCodePluginRegistry::load(const std::string &plugin_name,
				    const std::string &directory,
				    ErasureCodePlugin **plugin,
				    ostream *ss)
{
  // 加载方持锁直到库句柄绑定完成，避免其他查询看到半初始化的工厂。
  ceph_assert(ceph_mutex_is_locked(lock));

  // 同名内建实现优先，命中后即使登记失败也不再尝试动态库。
  if (auto it = builtin_plugins().find(plugin_name);
      it != builtin_plugins().end()) {
    // 创建工厂并沿用注册表的重名检查。
    int r = add(plugin_name, it->second());
    // 只有登记成功才能把表中对象作为本次加载结果。
    if (r == 0) {
      *plugin = get(plugin_name);
    }
    return r;
  }

  // 由目录、固定前缀、插件名和平台后缀拼出库路径。
  std::string fname = directory + "/" PLUGIN_PREFIX
    + plugin_name + PLUGIN_SUFFIX;
  // 立即解析依赖符号，使缺失依赖在加载阶段暴露。
  void *library = dlopen(fname.c_str(), RTLD_NOW);
  // 打开失败时尚无可关闭的句柄，返回输入输出错误。
  if (!library) {
    *ss << "load dlopen(" << fname << "): " << dlerror();
    return -EIO;
  }

  // 在执行插件初始化代码之前先解析版本入口。
  const char * (*erasure_code_version)() =
    (const char *(*)())dlsym(library, PLUGIN_VERSION_FUNCTION);
  // 旧库缺少版本符号时改用占位函数，避免调用空指针。
  if (erasure_code_version == NULL)
    erasure_code_version = an_older_version;
  // 版本串须和当前构建完全一致，否则关闭本次打开的库并返回版本不匹配错误。
  if (erasure_code_version() != string(CEPH_GIT_NICE_VER)) {
    *ss << "expected plugin " << fname << " version " << CEPH_GIT_NICE_VER
	<< " but it claims to be " << erasure_code_version() << " instead";
    dlclose(library);
    return -EXDEV;
  }

  // 版本通过后才查找负责向单例注册工厂的入口。
  int (*erasure_code_init)(const char *, const char *) =
    (int (*)(const char *, const char *))dlsym(library, PLUGIN_INIT_FUNCTION);
  // 找到入口才可进入插件自己的初始化流程。
  if (erasure_code_init) {
    std::string name = plugin_name;
    // 将请求名和目录传给插件，回调可直接在已持锁的表上调用 add。
    int r = erasure_code_init(name.c_str(), directory.c_str());
    // 初始化报错时关闭本次句柄并原样传回错误，此处没有回滚表项的步骤。
    if (r != 0) {
      *ss << "erasure_code_init(" << plugin_name
	  << "," << directory
	  << "): " << cpp_strerror(r);
      dlclose(library);
      return r;
    }
  // 缺少初始化符号时关闭库并返回找不到入口的错误。
  } else {
    *ss << "load dlsym(" << fname
	<< ", " << PLUGIN_INIT_FUNCTION
	<< "): " << dlerror();
    dlclose(library);
    return -ENOENT;
  }

  // 初始化返回成功仍需按原请求名回查，确认插件确实登记了工厂。
  *plugin = get(plugin_name);
  // 若未登记则关闭库并返回错误，不留下可供调用的输出指针。
  if (*plugin == 0) {
    *ss << "load " << PLUGIN_INIT_FUNCTION << "()"
	<< "did not register " << plugin_name;
    dlclose(library);
    return -EBADF;
  }

  // 从此由注册表通过工厂持有句柄，供移除或析构时释放。
  (*plugin)->library = library;

  *ss << __func__ << ": " << plugin_name << " ";

  return 0;
}

// 按名单顺序预先装入插件，后续创建实例时可直接命中注册表。
int ErasureCodePluginRegistry::preload(const std::string &plugins,
				       const std::string &directory,
				       ostream *ss)
{
  // 整批共享一次加锁，提前返回也由锁守卫释放。
  std::lock_guard l{lock};
  list<string> plugins_list;
  // 将配置字符串拆成依次交给加载器的插件名。
  get_str_list(plugins, plugins_list);
  // 每轮直接加载一个名字，不像按需路径那样先复用已有工厂。
  for (list<string>::iterator i = plugins_list.begin();
       i != plugins_list.end();
       ++i) {
    ErasureCodePlugin *plugin;
    // 预加载只需让工厂留在表内，不创建具体编码实例。
    int r = load(*i, directory, &plugin, ss);
    // 首次失败即停止，先前已登记的工厂仍保留。
    if (r)
      return r;
  }
  return 0;
}
}
