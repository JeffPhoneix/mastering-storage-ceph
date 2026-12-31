#include "acconfig.h"
#include "ceph_ver.h"
#include "CompressionPluginBrotli.h"
#include "common/ceph_context.h"


// 加载器在调用初始化入口前比对 Ceph 构建版本，版本不符就拒绝加载。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// 加载器持有注册表锁调用此入口，注册成功后还会按原来的类型和名称回查。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 从发起加载的上下文取回同一张注册表。
  PluginRegistry *instance = cct->get_plugin_registry();
  // 注册的是工厂，键已存在时原样返回 -EEXIST，保留原有插件。
  return instance->add(type, name, new CompressionPluginBrotli(cct));
}

