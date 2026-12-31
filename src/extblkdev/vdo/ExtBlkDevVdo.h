// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/common/blkdev.cc
 * Copyright (c) 2015 Hewlett-Packard Development Company, L.P.
 *
 * And also based on the file src/erasure-code/clay/ErasureCodeClay.h
 * Copyright (C) 2018 Indian Institute of Science <office.ece@iisc.ac.in>
 *
 * Author: Myna Vajha <mynaramana@gmail.com>
 *
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_EXT_BLK_DEV_VDO_H
#define CEPH_EXT_BLK_DEV_VDO_H

#include "extblkdev/ExtBlkDevInterface.h"
#include "include/compat.h"

// 将一个逻辑设备映射到首个可访问的 VDO 卷，按需读取该卷的容量统计。
class ExtBlkDevVdo final : public ceph::ExtBlkDevInterface
{
  // 探测成功后作为各次 openat 的基准目录，初值 -1 表示尚无描述符需要关闭。
  int vdo_dir_fd = -1;      ///< fd for vdo sysfs directory
  // 保存命中的 mapper 条目名，供探测方报告实际卷名。
  std::string name;   // name of the underlying vdo device
  // 保留探测起点，即使 VDO 位于下层也不改写为下层设备名。
  std::string logdevname; // name of the top level logical device
  // 借用插件传入的 Ceph 上下文输出块设备日志。
  CephContext *cct;
public:
  // 构造时还没有绑定卷，工厂随后调用 init 进行探测。
  explicit ExtBlkDevVdo(CephContext *cct) : cct(cct) {}
  // 探测失败时由工厂销毁，成功后在最后一个共享引用释放时销毁。
  ~ExtBlkDevVdo(){
    // 描述符零也有效，只有未取得目录时才跳过关闭。
    if(vdo_dir_fd >= 0)
      VOID_TEMP_FAILURE_RETRY(::close(vdo_dir_fd));
  }
  // 只检查指定设备，成功时同时保存卷名和已打开的统计目录。
  int _get_vdo_stats_handle(const std::string& devname);
  // 从顶层向下查找，耗尽候选仍未打开目录时统一返回 -ENOENT。
  int get_vdo_stats_handle();
  // 相对已打开的目录读取单个十进制属性，读取失败与真实零值都返回零。
  int64_t get_vdo_stat(const char *property);
  // 工厂对新实例调用一次，返回零只表示已找到统计目录。
  virtual int init(const std::string& logdevname);
  // 返回实例持有的卷名引用，供调用方与顶层逻辑设备名对照。
  virtual const std::string& get_devname() const {return name;}
  // 成功时按字节填入逻辑和物理容量，必检统计项为零时保持输出不变。
  virtual int get_state(ceph::ExtBlkDevState& state);
  // 采样成功后向调用方的映射写入带设备前缀的 VDO 标记和物理总容量。
  virtual int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm);
  // BlueStore 创建时记录此插件标识，重新打开时用它核对探测结果。
  int get_plugin_id(std::string& id_str) override {
    id_str = "vdo";
    return 0;
  };
};

#endif
