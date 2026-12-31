// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
  *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_BLK_NVMEDEVICE
#define CEPH_BLK_NVMEDEVICE

#include <queue>
#include <map>
#include <limits>

// since _Static_assert introduced in c11
#define _Static_assert static_assert


#include "include/interval_set.h"
#include "common/ceph_time.h"
#include "BlockDevice.h"

// 任务按命令选取数据方向，公开的 flush 接口目前不创建任务。
enum class IOCommand {
  // 读完成时还要把有效字节拷回调用方。
  READ_COMMAND,
  // 写提交前先把任务持有的数据装入 DMA 段。
  WRITE_COMMAND,
  // 仅供内部提交分支识别无数据的刷新命令。
  FLUSH_COMMAND
};

// 同一传输标识的打开者共用控制器与命名空间。
class SharedDriverData;
// 提交线程各自维护队列对和空闲缓冲池。
class SharedDriverQueueData;

// 将块设备的字节区间转换为 SPDK 命名空间上的逻辑块命令。
class NVMEDevice : public BlockDevice {
  /**
   * points to pinned, physically contiguous memory region;
   * contains 4KB IDENTIFY structure for controller which is
   * target for CONTROLLER IDENTIFY command during initialization
   */
  // 实际指向管理器登记的共享驱动，设备关闭时只撤销自身登记。
  SharedDriverData *driver;
  // 打开后保存传输地址，用于标识本设备。
  std::string name;

 public:
  // 借出共享驱动指针，尚未打开时初值为空。
  SharedDriverData *get_driver() { return driver; }

  // 保存批次完成回调及其私有参数，控制器在打开时选择。
  NVMEDevice(CephContext* cct, aio_callback_t cb, void *cbpriv);

  // 上层不能依赖此后端支持块设备标签。
  bool supported_bdev_label() override { return false; }

  // 自动识别只查符号链接目标的文件名前缀，连接能力由打开阶段验证。
  static bool support(const std::string& path);

  // 接管待提交链并在调用线程轮询，完成通知可能在返回前发生。
  void aio_submit(IOContext *ioc) override;

  // 整块同步读使用内部上下文，完成后才把结果追加到输出链。
  int read(uint64_t off, uint64_t len, bufferlist *pbl,
           IOContext *ioc,
           bool buffered) override;
  // 先把目标缓冲挂入输出链，调用方须保留它直到批次完成。
  int aio_read(
    uint64_t off,
    uint64_t len,
    bufferlist *pbl,
    IOContext *ioc) override;
  // 异步写会从输入链移走数据，调用方还需提交上下文。
  int aio_write(uint64_t off, bufferlist& bl,
                IOContext *ioc,
                bool buffered,
		int write_hint = WRITE_LIFE_NOT_SET) override;
  // 同步写同样消耗输入链，缓存选项和写寿命提示不改变提交方式。
  int write(uint64_t off, bufferlist& bl, bool buffered, int write_hint = WRITE_LIFE_NOT_SET) override;
  // 返回成功时没有额外发出控制器刷新命令。
  int flush() override;
  // 允许非对齐的字节范围，调用方只需提供原请求长度的空间。
  int read_random(uint64_t off, uint64_t len, char *buf, bool buffered) override;

  // for managing buffered readers/writers
  // 此后端不维护供该接口失效的读写缓存。
  int invalidate_cache(uint64_t off, uint64_t len) override;
  // 从路径所指文件解析传输标识，成功后才能按设备块大小发起读写。
  int open(const std::string& path) override;
  // 从共享驱动注销本实例，调用方应先结束对它的使用。
  void close() override;
  int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) const override;
};

#endif
