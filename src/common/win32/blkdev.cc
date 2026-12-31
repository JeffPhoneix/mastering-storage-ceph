// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include "common/blkdev.h"

// Windows 未提供从路径反查分区和整盘的实现，失败时两个输出缓冲区均保持原样。
int get_device_by_path(const char *path, char* partition, char* device,
               size_t max)
{
  return -EOPNOTSUPP;
}


// 仅记录调用者提供的描述符，包装对象不负责关闭它。
BlkDev::BlkDev(int f)
  : fd(f)
{}

// 复制设备名供按名称构造的接口使用，此处没有打开设备。
BlkDev::BlkDev(const std::string& devname)
  : devname(devname)
{}

// 无法由描述符取得设备号，调用方不能把原有输出值当作查询结果。
int BlkDev::get_devid(dev_t *id) const
{
  return -EOPNOTSUPP;
}

// Windows 没有这里依赖的 sysfs 目录，启用断言时误入此路径会中止。
const char *BlkDev::sysfsdir() const {
  assert(false);  // Should never be called on Windows
  return "";
}

// 不向给定容量的缓冲区写入设备名，以负错误码表示查询不可用。
int BlkDev::dev(char *dev, size_t max) const
{
  return -EOPNOTSUPP;
}

// 不填充容量输出，调用方须先检查返回值再使用字节数。
int BlkDev::get_size(int64_t *psize) const
{
  return -EOPNOTSUPP;
}

// 能力探测固定关闭丢弃功能，调用者不能据此确认硬件能力。
bool BlkDev::support_discard() const
{
  return false;
}

// 即使直接传入偏移和长度，也不会向底层设备提交丢弃请求。
int BlkDev::discard(int64_t offset, int64_t len) const
{
  return -EOPNOTSUPP;
}

// 固定返回假，不能据此断定介质是固态盘。
bool BlkDev::is_rotational() const
{
  return false;
}

// 型号查询未实现，输出缓冲区不会被清空。
int BlkDev::model(char *model, size_t max) const
{
  return -EOPNOTSUPP;
}

// 无法从设备名取得序列号，失败时保留调用方原缓冲区。
int BlkDev::serial(char *serial, size_t max) const
{
  return -EOPNOTSUPP;
}

// 不从描述符推导分区名，返回值指明该操作不可用。
int BlkDev::partition(char *partition, size_t max) const
{
  return -EOPNOTSUPP;
}

// 整盘名查询失败，上层字符串重载会在赋值前返回。
int BlkDev::wholedisk(char *wd, size_t max) const
{
  return -EOPNOTSUPP;
}

// 不追踪设备映射的父设备，调用方集合中的既有条目仍保留。
void get_dm_parents(const std::string& dev, std::set<std::string> *ls)
{
}

// 不展开分区或映射关系，也不会把输入名作为物理设备补入集合。
void get_raw_devices(const std::string& in,
             std::set<std::string> *ls)
{
}

// 设备标识不可得时返回空串，调用方可另取失败原因。
std::string get_device_id(const std::string& devname,
              std::string *err)
{
  // 仅在调用方提供错误字符串时写入未实现说明。
  if (err) {
    *err = "not implemented";
  }
  return std::string();
}

int block_device_run_smartctl(const char *device, int timeout,
                  std::string *result)
{
  return -EOPNOTSUPP;
}

int block_device_get_metrics(const std::string& devname, int timeout,
                             json_spirit::mValue *result)
{
  return -EOPNOTSUPP;
}

int block_device_run_nvme(const char *device, const char *vendor, int timeout,
            std::string *result)
{
  return -EOPNOTSUPP;
}
