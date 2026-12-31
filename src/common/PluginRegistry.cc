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

#include "PluginRegistry.h"
#include "ceph_ver.h"
#include "common/ceph_context.h"
#include "common/errno.h"
#include "common/debug.h"
#include "include/dlfcn_compat.h"

#define PLUGIN_PREFIX "libceph_"
#define PLUGIN_SUFFIX SHARED_LIB_SUFFIX
#define PLUGIN_INIT_FUNCTION "__ceph_plugin_init"
#define PLUGIN_VERSION_FUNCTION "__ceph_plugin_version"

#define dout_subsys ceph_subsys_context

using std::map;
using std::string;

namespace ceph {

// 建立空注册表，默认在析构时释放动态库引用。
PluginRegistry::PluginRegistry(CephContext *cct) :
  cct(cct),
  loading(false),
  disable_dlclose(false)
{
}

// 上下文收尾时遍历所有类型，调用方需先停止并发访问。
PluginRegistry::~PluginRegistry()
{
  // 禁用卸载时连工厂对象也保留，容器本身仍按成员规则析构。
  if (disable_dlclose)
    return;

  // 逐个类型访问对应的名称表。
  for (std::map<std::string,std::map<std::string, Plugin*> >::iterator i =
	 plugins.begin();
       i != plugins.end();
       ++i) {
    // 每个工厂都保存了加载时取得的库句柄。
    for (std::map<std::string,Plugin*>::iterator j = i->second.begin();
	 j != i->second.end(); ++j) {
      // 先取出句柄，让派生析构代码在库仍加载时执行。
      void *library = j->second->library;
      delete j->second;
      // 工厂销毁后才释放这次加载持有的库引用。
      dlclose(library);
    }
  }
}

// 按完整键移除一个工厂，并清除最后一个名称留下的空分组。
int PluginRegistry::remove(const std::string& type, const std::string& name)
{
  // 复用调用方的锁，销毁与擦除期间其他查找不能进入。
  ceph_assert(ceph_mutex_is_locked(lock));

  std::map<std::string,std::map<std::string,Plugin*> >::iterator i =
    plugins.find(type);
  // 类型不存在时直接报告缺项，不创建空分组。
  if (i == plugins.end())
    return -ENOENT;
  std::map<std::string,Plugin*>::iterator j = i->second.find(name);
  // 类型存在但名称不匹配也返回同一错误。
  if (j == i->second.end())
    return -ENOENT;

  ldout(cct, 1) << __func__ << " " << type << " " << name << dendl;
  // 先保存句柄再销毁工厂，之后才能卸载其实现代码。
  void *library = j->second->library;
  delete j->second;
  dlclose(library);
  // 移除失效指针，其他同类型工厂继续可用。
  i->second.erase(j);
  // 最后一个名称移除后外层类型也不再保留。
  if (i->second.empty())
    plugins.erase(i);

  return 0;
}

// 供插件初始化入口把工厂登记到当前上下文。
int PluginRegistry::add(const std::string& type,
			const std::string& name,
			Plugin* plugin)
{
  // 加载方已经持锁，初始化回调在同一临界区内修改索引。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 仅同类型同名才冲突，拒绝时不接管传入指针。
  if (plugins.count(type) &&
      plugins[type].count(name)) {
    return -EEXIST;
  }
  ldout(cct, 1) << __func__ << " " << type << " " << name
		<< " " << plugin << dendl;
  // 首次登记该类型时一并建立内层映射。
  plugins[type][name] = plugin;
  return 0;
}

// 将查找、缺失时加载和再查找串行化。
Plugin *PluginRegistry::get_with_load(const std::string& type,
          const std::string& name)
{
  // 锁覆盖整个加载过程，避免两个线程同时初始化同一个键。
  std::lock_guard l(lock);
  // 已登记的工厂可直接复用。
  Plugin* ret = get(type, name);
  // 未命中时才尝试打开动态库。
  if (!ret) {
    int err = load(type, name);
    // 初始化成功后从表中获取工厂，加载错误在此统一表现为空指针。
    if (err == 0)
      ret = get(type, name);
  } 
  return ret;
}

// 只查询现有映射，不触发动态加载。
Plugin *PluginRegistry::get(const std::string& type,
			    const std::string& name)
{
  // 要求调用方持锁以稳定两个层级的迭代器。
  ceph_assert(ceph_mutex_is_locked(lock));
  Plugin *ret = 0;

  std::map<std::string,Plugin*>::iterator j;
  std::map<std::string,map<std::string,Plugin*> >::iterator i =
    plugins.find(type);
  // 找不到类型就保留初始空结果。
  if (i == plugins.end()) 
    goto out;
  j = i->second.find(name);
  // 名称缺失同样不修改注册表。
  if (j == i->second.end()) 
    goto out;
  // 返回表内指针，不增加库句柄的引用计数。
  ret = j->second;

 out:
  ldout(cct, 1) << __func__ << " " << type << " " << name
		<< " = " << ret << dendl;
  return ret;
}

// 装载动态库并验证其初始化入口确实登记了目标工厂。
int PluginRegistry::load(const std::string &type,
			 const std::string &name)
{
  // 持锁直到句柄回填，其他查找不会看到登记中的半成品。
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 1) << __func__ << " " << type << " " << name << dendl;

  // 优先按类型子目录和平台共享库后缀拼出文件名。
  std::string fname = cct->_conf.get_val<std::string>("plugin_dir") + "/" + type + "/" + PLUGIN_PREFIX
      + name + PLUGIN_SUFFIX;
  // 打开时立即解析符号，使依赖错误在初始化前暴露。
  void *library = dlopen(fname.c_str(), RTLD_NOW);
  if (!library) {
    // 保存第一次错误，后续动态加载调用会改变错误信息。
    string err1(dlerror());
    // fall back to plugin_dir
    fname = cct->_conf.get_val<std::string>("plugin_dir") + "/" + PLUGIN_PREFIX +
      name + PLUGIN_SUFFIX;
    // 在插件根目录再试一次，仅打开失败触发此回退。
    library = dlopen(fname.c_str(), RTLD_NOW);
    // 两处都无法打开时返回输入输出错误。
    if (!library) {
      lderr(cct) << __func__
		 << " failed dlopen(): \""	<< err1.c_str() 
		 << "\" or \"" << dlerror() << "\""
		 << dendl;
      return -EIO;
    }
  }

  // 先定位版本函数，再决定是否允许执行初始化入口。
  const char * (*code_version)() =
    (const char *(*)())dlsym(library, PLUGIN_VERSION_FUNCTION);
  // 缺版本符号直接返回版本错误，此分支未关闭已打开的句柄。
  if (code_version == NULL) {
    lderr(cct) << __func__ << " code_version == NULL" << dlerror() << dendl;
    return -EXDEV;
  }
  // 要求版本串完全一致，版本不符时释放库引用。
  if (code_version() != string(CEPH_GIT_NICE_VER)) {
    lderr(cct) << __func__ << " plugin " << fname << " version "
	       << code_version() << " != expected "
	       << CEPH_GIT_NICE_VER << dendl;
    dlclose(library);
    return -EXDEV;
  }

  // 按约定签名查找接受上下文、类型和名称的初始化函数。
  int (*code_init)(CephContext *,
		   const std::string& type,
		   const std::string& name) =
    (int (*)(CephContext *,
	     const std::string& type,
	     const std::string& name))dlsym(library, PLUGIN_INIT_FUNCTION);
  if (code_init) {
    // 插件在本线程内回调 add，沿用外层已经持有的锁。
    int r = code_init(cct, type, name);
    // 非零结果原样上报并关闭本次句柄，此处没有撤销登记的步骤。
    if (r != 0) {
      lderr(cct) << __func__ << " " << fname << " "
		 << PLUGIN_INIT_FUNCTION << "(" << cct
		 << "," << type << "," << name << "): " << cpp_strerror(r)
		 << dendl;
      dlclose(library);
      return r;
    }
  // 缺少初始化符号时关闭库并报告入口不存在。
  } else {
    lderr(cct) << __func__ << " " << fname << " dlsym(" << PLUGIN_INIT_FUNCTION
	       << "): " << dlerror() << dendl;
    dlclose(library);
    return -ENOENT;
  }

  // 初始化返回零后仍需按原键查表，确认工厂可供调用者取得。
  Plugin *plugin = get(type, name);
  // 目标键缺失时关闭库并报告注册结果无效。
  if (plugin == 0) {
    lderr(cct) << __func__ << " " << fname << " "
	       << PLUGIN_INIT_FUNCTION << "() "
	       << "did not register plugin type " << type << " name " << name
	       << dendl;
    dlclose(library);
    return -EBADF;
  }

  // 将句柄交给已登记工厂保存，留待移除或注册表析构时释放。
  plugin->library = library;

  ldout(cct, 1) << __func__ << ": " << type << " " << name
		<< " loaded and registered" << dendl;
  return 0;
}
}

/*
int ErasureCodePluginRegistry::preload(const std::string &plugins,
				       const std::string &directory,
				       ostream &ss)
{
  std::lock_guard l(lock);
  list<string> plugins_list;
  get_str_list(plugins, plugins_list);
  for (list<string>::iterator i = plugins_list.begin();
       i != plugins_list.end();
       ++i) {
    ErasureCodePlugin *plugin;
    int r = load(*i, directory, &plugin, ss);
    if (r)
      return r;
  }
  return 0;
}
*/
