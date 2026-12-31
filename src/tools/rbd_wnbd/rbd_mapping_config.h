/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 * Copyright (C) 2023 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <string>

#include <wnbd.h>

// 每个设备标识在本机服务键下对应一个子键。
#define SERVICE_REG_KEY "SYSTEM\\CurrentControlSet\\Services\\rbd-wnbd"

// 启动恢复整批映射的预算以秒计。
#define DEFAULT_SERVICE_START_TIMEOUT 120
// 单盘轮询默认秒数也用于管道客户端等待可用实例。
#define DEFAULT_IMAGE_MAP_TIMEOUT 20
// 批量恢复与停止分别按此默认并发数创建线程池。
#define DEFAULT_SERVICE_THREAD_COUNT 8
// 软移除的默认等待时间以秒计。
#define DEFAULT_SOFT_REMOVE_TIMEOUT 15
// 每个映射的请求和应答线程数分别取此默认值。
#define DEFAULT_IO_WORKER_COUNT 4

// WNBD 的逻辑块为 512 字节，镜像容量和偏移均按此换算。
#define RBD_WNBD_BLKSIZE 512UL

// 命令解析、注册表回读和驱动枚举只填充各自掌握的映射信息。
struct Config {
  // 打开镜像后显式申请独占锁，失败则放弃映射。
  bool exclusive = false;
  // 控制驱动只读位，选择快照也会强制置位。
  bool readonly = false;

  // 与实体名共同区分同一进程中的集群连接。
  std::string cluster_name;
  // 保存带类型的 Ceph 实体名供客户端初始化。
  std::string entity_name;

  // 未显式给池时采用配置中的默认 RBD 池。
  std::string poolname;
  // 创建池上下文后再设置命名空间，空串表示默认空间。
  std::string nsname;
  // 在选定的池和命名空间内按名称打开镜像。
  std::string imgname;
  // 空串沿用当前镜像，非空时打开后切换到指定快照。
  std::string snapname;
  // 驱动实例和注册表共用的标识，与 Windows 分配的磁盘号分开。
  std::string devpath;

  std::string format;
  bool pretty_format = false;

  // 为真时跳过软移除等待。
  bool hard_disconnect = false;
  // 软移除预算以秒计，服务停止时所有设备共用起点。
  int soft_disconnect_timeout = DEFAULT_SOFT_REMOVE_TIMEOUT;
  // 显式卸载可禁用强制回退，批量停止另行固定启用。
  bool hard_disconnect_fallback = true;

  // 服务恢复按此秒数检查任务出队时是否还有时间。
  int service_start_timeout = DEFAULT_SERVICE_START_TIMEOUT;
  // 等待单盘可打开的秒数，调用驱动前转成毫秒。
  int image_map_timeout = DEFAULT_IMAGE_MAP_TIMEOUT;
  // 为真时启动恢复出错会阻止服务继续创建管道。
  bool remap_failure_fatal = false;
  // 允许监视适配器重建事件并重新尝试恢复映射。
  bool adapter_monitoring_enabled = false;

  // TODO: consider moving those fields to a separate structure. Those
  // provide connection information without actually being configurable.
  // The disk number is provided by Windows.
  // 初始负值表示尚未从驱动取得磁盘号。
  int disk_number = -1;
  // 从驱动属性取得映射进程号，用于探测进程是否仍在运行。
  int pid = 0;
  // 由驱动返回的磁盘序列号，注册表恢复不依赖它。
  std::string serial_number;
  // 枚举时要求磁盘号为正且进程仍在运行才置位。
  bool active = false;
  // 只要驱动列出该映射就跳过恢复，即使活动判定为假。
  bool wnbd_mapped = false;
  // 保存不含程序名的命令行，服务重建时重新解析。
  std::string command_line;
  // 记录创建映射的进程所用管理套接字路径。
  std::string admin_sock_path;

  WnbdLogLevel wnbd_log_level = WnbdLogLevelInfo;
  // 每盘由 WNBD 调度器接收请求的线程数。
  int io_req_workers = DEFAULT_IO_WORKER_COUNT;
  // 每盘独立发送应答的线程数。
  int io_reply_workers = DEFAULT_IO_WORKER_COUNT;
  // 限制批量映射和移除的并发数，不控制单盘读写。
  int service_thread_count = DEFAULT_SERVICE_THREAD_COUNT;

  // register the mapping, recreating it when the Ceph service starts.
  // 默认允许重建，临时映射同样会写入注册表。
  bool persistent = true;
};

// 保留显式标识，缺省时按镜像规格拼接。
int construct_devpath_if_missing(Config* cfg);
// 写入设备信息和重放命令，刷新失败也报告错误。
int save_config_to_registry(Config* cfg);
// 按设备标识删除服务登记，驱动移除由调用方另行发起。
int remove_config_from_registry(Config* cfg);
// 子键不存在返回负的 ENOENT，成功打开后逐项读取。
int load_mapping_config_from_registry(std::string devpath, Config* cfg);
