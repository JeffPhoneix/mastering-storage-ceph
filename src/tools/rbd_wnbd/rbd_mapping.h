/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "rados_client_cache.h"
#include "rbd_mapping_config.h"
#include "wnbd_handler.h"

// 接收镜像元数据更新，把容量变化同步给已经创建的虚拟磁盘。
class WNBDWatchCtx : public librbd::UpdateWatchCtx
{
private:
  // 借用映射的池上下文，通知处理本身通过镜像查询容量。
  librados::IoCtx &io_ctx;
  // 借用当前磁盘处理器，映射关闭时先撤销监听再销毁它。
  WnbdHandler* handler;
  // 引用已打开的镜像，通知本身不携带新容量。
  librbd::Image &image;
  // 以字节保存初始容量或上次成功同步的容量。
  uint64_t size;
public:
  // 用创建磁盘时的容量建立首次比较基准。
  WNBDWatchCtx(librados::IoCtx& io_ctx, WnbdHandler* handler,
               librbd::Image& image, uint64_t size)
    : io_ctx(io_ctx)
    , handler(handler)
    , image(image)
    , size(size)
  {
  }

  // 借用的镜像与处理器由映射负责关闭。
  ~WNBDWatchCtx() override {}

  // 每次通知重新查询大小，其他元数据变化无需调整磁盘。
  void handle_notify() override
  {
    uint64_t new_size;

    // 查询成功且字节数变化时才要求驱动更新块数。
    if (image.size(&new_size) == 0 && new_size != size &&
        handler->resize(new_size) == 0) {
      // 仅在驱动接受新容量后推进基准，失败后后续通知仍可重试。
      size = new_size;
    }
  }
};

// 监视线程按值交出设备标识和等待结果，回调可移除映射。
typedef std::function<void(std::string devpath, int ret)> disconnect_cbk_t;

// 一份映射持有一个镜像及其磁盘处理器，可与其他映射共用集群连接。
class RbdMapping
{
private:
  // 独立复制参数，轮询写回的磁盘号只更新这份副本。
  Config cfg;
  // We're sharing the rados object across mappings in order to
  // reuse the OSD connections.
  // 借用进程级连接缓存，生命周期需覆盖映射初始化。
  RadosClientCache& client_cache;
  // 持有强引用直到成员销毁，关闭池上下文不会清除此引用。
  std::shared_ptr<librados::Rados> rados;

  // 用于在指定池中打开镜像。
  librbd::RBD rbd;
  // 每个映射独立选择池和命名空间。
  librados::IoCtx io_ctx;
  // 处理器和容量监听共用这个已选择视图的镜像。
  librbd::Image image;
  // 打开后统计的字节数，用于初始化容量监听。
  uint64_t initial_image_size;

  // 初始化末尾分配，关闭时停止调度并删除。
  WnbdHandler* handler = nullptr;
  // 注册成功时由 librbd 写回，撤销监听要传回同一句柄。
  uint64_t watch_handle;
  // 记录已分配的回调对象，分配早于注册成功。
  WNBDWatchCtx* watch_ctx = nullptr;
  // 仅完整保存成功后置位，限制关闭时对临时登记的删除。
  bool saved_cfg_to_registry = false;
  // 前台模式留空，服务模式用它通知调度器清理。
  disconnect_cbk_t disconnect_cbk;

  // 串行化同一映射的多次关闭，覆盖监听撤销和处理器销毁。
  ceph::mutex shutdown_lock = ceph::make_mutex("RbdMapping::ShutdownLock");
  // 仅服务映射启动线程等待驱动断开，回调前自行分离。
  std::thread monitor_thread;

  // 建立镜像访问上下文并准备处理器，尚未启动驱动调度。
  int init();

public:
  // 前台映射由调用线程等待断开。
  RbdMapping(Config& _cfg,
             RadosClientCache& _client_cache)
    : cfg(_cfg)
    , client_cache(_client_cache)
  {}

  // 服务映射持有回调，启动成功后自行监视断开。
  RbdMapping(Config& _cfg,
             RadosClientCache& _client_cache,
             disconnect_cbk_t _disconnect_cbk)
    : cfg(_cfg)
    , client_cache(_client_cache)
    , disconnect_cbk(_disconnect_cbk)
  {}

  // 启动中途失败也由析构触发关闭。
  ~RbdMapping();

  // 启动磁盘、注册监听并保存配置，任一步失败返回负值。
  int start();
  // Wait until the image gets disconnected.
  // 有处理器时返回驱动调度器的等待结果。
  int wait();
  // 先清理临时登记和监听，再释放磁盘与镜像资源。
  void shutdown();
};

// Wait for the mapped disk to become available.
// 按实例名轮询到磁盘可打开，并回填系统分配的磁盘号。
int wait_mapped_disk(Config& cfg);

// 服务按设备名管理多个映射，负责登记、断开清理与批量停止。
class RbdMappingDispatcher
{
private:
  // 将同一个连接缓存传给服务创建的每个映射。
  RadosClientCache& client_cache;

  // 成功启动后按设备名持有映射，断开清理后移除。
  std::map<std::string, std::shared_ptr<RbdMapping>> mappings;
  // 保护表的增删和快照读取，耗时的启动与关闭在锁外执行。
  ceph::mutex map_mutex = ceph::make_mutex("RbdMappingDispatcher::MapMutex");

  // 停止开始后拒绝后续检查到此标志的创建请求。
  std::atomic<bool> stop_requested = false;

  // 等待出错也按设备名尝试清理。
  void disconnect_cbk(std::string devpath, int ret);
  // 在给定毫秒预算内轮询映射表是否清空。
  int wait_for_mappings_removal(int timeout_ms);
  // 复制设备名供锁外并行移除。
  std::vector<std::string> get_mapped_devpaths();
  // 返回取锁时的表项数，供停止路径复查。
  int get_mappings_count();

public:
  // 借用进程缓存，调度器本身不为每台设备预建连接。
  RbdMappingDispatcher(RadosClientCache& _client_cache)
    : client_cache(_client_cache)
  {}

  // 校验设备名和停止状态，成功启动后才加入表。
  int create(Config& cfg);
  // 未登记返回空指针，命中时返回可在锁外持有的强引用。
  std::shared_ptr<RbdMapping> get_mapping(std::string& devpath);
  // 按给定并发数移除设备，软移除共享秒级预算，再单独等待表清空。
  int stop(bool hard_disconnect,
           int soft_disconnect_timeout,
           int worker_count);
};
