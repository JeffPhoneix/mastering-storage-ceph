// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/erasure-code/ErasureCodePlugin.cc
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

#include <errno.h>

#include "ceph_ver.h"
#include "ExtBlkDevPlugin.h"
#include "common/errno.h"
#include "include/dlfcn_compat.h"
#include "include/str_list.h"
#include "include/ceph_assert.h"
#include "common/ceph_context.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_bdev
#define dout_context cct

using namespace std;

namespace ceph {

  namespace extblkdev {


#ifdef __linux__
    // iterate across plugins and determine each capability's reqirement
    // merge requirements into merge_caps set
    // 汇总所有已注册设备插件的许可位，尚未探测具体设备时也要保留各候选插件的需求。
    int get_required_caps(CephContext *cct, cap_t &merge_caps)
    {
      // 临时集合由本函数持有，按引用捕获以便所有退出路径都能释放随后分配的对象。
      cap_t plugin_caps = nullptr;
      auto close_caps_on_return = make_scope_guard([&] {
	if (plugin_caps != nullptr) {
	  cap_free(plugin_caps);
	}
      });

      // plugin-private cap set to populate by a plugin
      // 分配失败时直接返回系统错误，不能把无法查询当成插件无需权限。
      plugin_caps = cap_init();
      if (plugin_caps == nullptr) {
	return -errno;
      }
      // 持锁遍历注册表并调用工厂对象，防止 remove 在使用裸指针期间卸载插件。
      auto registry = cct->get_plugin_registry();
      std::lock_guard l(registry->lock);
      // did we preload any extblkdev type plugins?
      auto ptype = registry->plugins.find("extblkdev");
      // 没有该类型时保留传入集合原状，空需求也算汇总成功。
      if (ptype != registry->plugins.end()) {
	// iterate over all extblkdev plugins
	for (auto& it : ptype->second) {
	  // clear cap set before passing to plugin
	  // 每轮从空集合开始，清空失败就停止，避免把上一插件的位传给下一插件。
	  if (cap_clear(plugin_caps) < 0) {
	    return -errno;
	  }
	  // let plugin populate set with required caps
	  // 注册表按字符串分组，类型不符时无法取得完整需求，必须中止汇总。
	  auto ebdplugin = dynamic_cast<ExtBlkDevPlugin*>(it.second);
	  if (ebdplugin == nullptr) {
	    derr << __func__ << " Is not an extblkdev plugin: " << it.first << dendl;
	    return -ENOENT;
	  }
	  // 由插件声明所需许可位，非零结果原样上交，调用方会跳过裁剪。
	  int rc = ebdplugin->get_required_cap_set(plugin_caps);
	  if (rc != 0)
	    return rc;
	  // iterate over capabilities and check for active bits
	  // 逐位检查到头文件定义的最后一个能力编号，只采纳许可集合中的声明。
	  for (int i = 0; i <= CAP_LAST_CAP; ++i) {
	    cap_flag_value_t val;
	    // 读取失败与未置位含义不同，前者必须返回系统错误。
	    if (cap_get_flag(plugin_caps, i, CAP_PERMITTED, &val) < 0) {
	      return -errno;
	    }
	    // 只追加当前插件要求的位，其他插件已请求的位继续保留。
	    if (val != CAP_CLEAR) {
	      cap_value_t arr[1];
	      arr[0] = i;
	      // set capability in merged set
	      // 每次合入一个编号，失败时已合入的部分由上层连同集合一起丢弃。
	      if (cap_set_flag(merge_caps, CAP_PERMITTED, 1, arr, CAP_SET) < 0) {
		return -errno;
	      }
	    }
	  }
	}
      }
      return 0;
    }

    // trim away all capabilities of this process that are not explicitly set in merge_set
    // 从现有权限中移除插件未请求的能力，无法补授原先缺少的许可位。
    int trim_caps(CephContext *cct, cap_t &merge_caps)
    {
      // 只修改取回的副本，作用域结束时释放它，包括中途读写标志失败的路径。
      cap_t proc_caps = nullptr;
      auto close_caps_on_return = make_scope_guard([&] {
	if (proc_caps != nullptr) {
	  cap_free(proc_caps);
	}
      });
      // 只有发现实际需要删除的许可位才需要提交副本。
      bool changed = false;
      // get process capability set
      // 读取失败时没有可供裁剪的基准，直接按 errno 报错。
      proc_caps = cap_get_proc(); 
      if (proc_caps == nullptr) {
	dout(1) << " cap_get_proc failed with errno: " << errno << dendl;
	return -errno;
      }
      {
	char *cap_str = cap_to_text(proc_caps, 0);
	if (cap_str != nullptr){
	  dout(10) << " cap_get_proc yields: " << cap_str << dendl;
	  cap_free(cap_str);
	}
      }
      // iterate over capabilities
      // 对每个能力先查合并需求，任何查询失败都会在提交前退出。
      for (int i = 0; i <= CAP_LAST_CAP; ++i) {
	cap_flag_value_t val;
	if (cap_get_flag(merge_caps, i, CAP_PERMITTED, &val) < 0) {
	  return -errno;
	}
	// 插件要求保留的能力维持原状，其余能力才需检查当前是否持有。
	if (val == CAP_CLEAR) {
	  if (cap_get_flag(proc_caps, i, CAP_PERMITTED, &val) < 0) {
	    return -errno;
	  }
	  // 当前许可集中本来就没有的位无需改动。
	  if (val != CAP_CLEAR) {
	    // if bit clear in merged set, but set in process set, clear in process set
	    changed = true;
	    cap_value_t arr[1];
	    arr[0] = i;
	    // 移除许可位，阻止后续再从许可集合启用这项能力。
	    if (cap_set_flag(proc_caps, CAP_PERMITTED, 1, arr, CAP_CLEAR) < 0) {
	      return -errno;
	    }
	    // 同步清除对应生效位，任一步失败都不提交只改了一半的副本。
	    if (cap_set_flag(proc_caps, CAP_EFFECTIVE, 1, arr, CAP_CLEAR) < 0) {
	      return -errno;
	    }
	  }
	}
      }
      // apply reduced capability set to process
      // 所有编号都检查完后最多提交一次，无变更时直接成功。
      if (changed) {
	char *cap_str = cap_to_text(proc_caps, 0);
	if (cap_str != nullptr){
	  dout(10) << " new caps for cap_set_proc: " << cap_str << dendl;
	  cap_free(cap_str);
	}
	// 到这里才真正应用裁剪结果，系统拒绝时把错误传回预加载入口。
	if (cap_set_proc(proc_caps) < 0) {
	  dout(1) << " cap_set_proc failed with errno: " << errno << dendl;
	  return -errno;
	}
      }
      return 0;
    }

    // 先收齐所有插件的需求，再据此缩减当前权限。
    int limit_caps(CephContext *cct)
    {
      // 合并集合只在本次裁剪期间使用，成功和失败均由作用域守卫释放。
      cap_t merge_caps = nullptr;
      auto close_caps_on_return = make_scope_guard([&] {
	if (merge_caps != nullptr) {
	  cap_free(merge_caps);
	}
      });
      // collect required caps in merge_caps
      // 从空需求开始，创建失败时不触碰当前权限。
      merge_caps = cap_init();
      if (merge_caps == nullptr) {
	return -errno;
      }
      // 汇总失败时不能用不完整的许可位集合裁剪。
      int rc = get_required_caps(cct, merge_caps);
      if (rc != 0) {
	return rc;
      }
      // 即使没有插件请求权限也要裁剪，此时遍历范围内的现有许可位都会被选中删除。
      return trim_caps(cct, merge_caps);
    }
#endif

    // preload set of extblkdev plugins defined in config
    // 在设备探测前加载配置中的工厂，并缓存首次加载及权限处理的结果。
    int preload(CephContext *cct)
    {
      // 标记跨上下文共享，注册表锁没有覆盖首次进入的检查和置位。
      static bool preload_executed = false;
      // 初值表示结果尚未写回，不能把已进入预加载当成已成功。
      static int preload_result = -1;
      // 重复调用只在读取插件表时加锁，不重新读配置或重试失败的加载。
      if (preload_executed) {
        auto registry = cct->get_plugin_registry();
        std::lock_guard l(registry->lock);
        dout(10) << "plugins preload done, extblkdev plugins ="
          << registry->plugins["extblkdev"].size()
          << " previous_result = " << preload_result << dendl;
        return preload_result;
      }
      // 在加载前就标记已执行，因此后续串行调用也会沿用首次失败码。
      preload_executed = true;
      const auto& conf = cct->_conf;
      // 配置给出插件短名，加载时再拼接注册名所需的前缀。
      string plugins = conf.get_val<std::string>("osd_extblkdev_plugins");
      dout(10) << "starting preload of extblkdev plugins: " << plugins << dendl;

      list<string> plugins_list;
      // 拆分后按配置顺序加载，空列表直接进入平台相关的权限处理。
      get_str_list(plugins, plugins_list);

      auto registry = cct->get_plugin_registry();
      {
	// load 要求调用方持有注册表锁，整批加载结束后先解锁，权限汇总会再次取锁。
	std::lock_guard l(registry->lock);
	for (auto& plg : plugins_list) {
	  dout(10) << "starting load of extblkdev plugin: " << plg << dendl;
	  // 按类型和带前缀的名称加载动态库，并由注册表核对工厂是否已登记。
	  int rc = registry->load("extblkdev", std::string("ebd_") + plg);
	  // 首次失败就停止加载并跳过权限裁剪，此前已注册的工厂仍留在表中。
	  if (rc) {
	    derr << __func__ << " failed preloading extblkdev plugin: " << plg << dendl;
            preload_result = rc;
	    return rc;
	  } else {
	    dout(10) << "successful load of extblkdev plugin: " << plg << dendl;
	  }
	}
      }
      // 仅 Linux 上的非 root 调用者需要裁剪权限，其他情况在加载完成后直接记为成功。
#ifdef __linux__
      // if we are still running as root, we do not need to trim capabilities
      // as we are intended to use the privileges
      if (geteuid() == 0) {
        preload_result = 0;
	return 0;
      }
      // 裁剪失败同样成为预加载的最终结果，已加载的插件不会因此卸载。
      preload_result = limit_caps(cct);
      return preload_result;
#else
      preload_result = 0;
      return 0;
#endif
    }


    // scan extblkdev plugins for support of this device
    // 让已注册工厂依次识别逻辑设备，首个成功者决定后续容量查询使用的实例。
    int detect_device(CephContext *cct,
		      const std::string &logdevname,
		      ExtBlkDevInterfaceRef& ebd_impl)
    {
      // 类型存在但工厂列表为空时，保留未找到设备实现的默认错误。
      int rc = -ENOENT;
      std::string plg_name;
      // 探测和调用工厂期间都持有注册表锁，避免遍历中的工厂被并发移除。
      auto registry = cct->get_plugin_registry();
      std::lock_guard l(registry->lock);
      // 这里只查现有注册项，找不到该类型时不会触发按需加载。
      auto ptype = registry->plugins.find("extblkdev");
      if (ptype == registry->plugins.end()) {
	return -ENOENT;
      }

      // 内层映射按注册名排序，探测先后由键序决定。
      for (auto& it : ptype->second) {

	dout(10) << __func__ << " Trying to detect block device " << logdevname 
		      << " using plugin " << it.first << dendl;
	// 注册项类型错误会立即终止探测，区别于正常工厂返回不支持。
	auto ebdplugin = dynamic_cast<ExtBlkDevPlugin*>(it.second);
	if (ebdplugin == nullptr) {
	  derr << __func__ << " Is not an extblkdev plugin: " << it.first << dendl;
	  return -ENOENT;
	}
	// 工厂失败时继续尝试下一项，全部失败则保留最后一次返回码。
	rc = ebdplugin->factory(logdevname, ebd_impl);
	// 成功时输出引用已经持有实例，停止探测以免被后续工厂替换。
	if (rc == 0) {
	  plg_name = it.first;
	  break;
	}
      }
      if (rc == 0) {
	dout(1) << __func__ << " using plugin " << plg_name << ", volume " << ebd_impl->get_devname()
		      << " maps to " << logdevname << dendl;
      } else {
	dout(10) << __func__ << " no plugin volume maps to " << logdevname << dendl;
      }
      return rc;
    }

    // release device object
    // 关闭设备时只释放这份共享引用，注册表中的工厂仍可供其他设备使用。
    int release_device(ExtBlkDevInterfaceRef& ebd_impl)
    {
      // 空引用无需清理，非空时仅在最后一个持有者释放后才析构实例。
      if (ebd_impl) {
	ebd_impl.reset();
      }
      return 0;
    }

  }
}
