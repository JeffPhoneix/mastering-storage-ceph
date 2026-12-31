// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_CACHE_CONTROLLER_H
#define CEPH_CACHE_CACHE_CONTROLLER_H

#include "common/ceph_context.h"
#include "common/WorkQueue.h"
#include "CacheServer.h"
#include "ObjectCacheStore.h"

namespace ceph {
namespace immutable_obj_cache {

// 在本地连接和共享缓存存储之间分派注册及整对象查询。
class CacheController {
 public:
  // 借用进程上下文并保存启动参数指针列表。
  CacheController(CephContext *cct, const std::vector<const char*> &args);
  // 按服务端、存储的顺序释放所拥有的对象。
  ~CacheController();

  // 连接集群并重置本地缓存目录。
  int init();

  // 先停止接入与收发，再关闭存储连接。
  int shutdown();

  // 将终止信号统一转入关闭流程。
  void handle_signal(int sinnum);

  // 绑定配置路径并运行服务端事件循环。
  int run();

  // 同步消费会话借出的请求，将新建回复交还会话。
  void handle_request(CacheSession* session, ObjectCacheRequest* msg);

 private:
  // 运行时才创建，初始化期间可能为空。
  CacheServer *m_cache_server = nullptr;
  // 保存原始命令行指针的副本，本实现未再解析。
  std::vector<const char*> m_args;
  // 从守护进程借用的配置环境。
  CephContext *m_cct;
  // 所有客户端会话共用的对象索引和回源入口。
  ObjectCacheStore *m_object_cache_store = nullptr;
};

}  // namespace immutable_obj_cache
}  // namespace ceph

#endif  // CEPH_CACHE_CACHE_CONTROLLER_H
