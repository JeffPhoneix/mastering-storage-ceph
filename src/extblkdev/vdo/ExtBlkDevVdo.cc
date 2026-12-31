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
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "ExtBlkDevVdo.h"
#include "common/blkdev.h"
#include "include/stringify.h"
#include "common/debug.h"

#include <dirent.h> // for opendir()
#include <errno.h>

#define dout_subsys ceph_subsys_bdev
#define dout_context cct
#undef dout_prefix
#define dout_prefix *_dout << "vdo(" << this << ") "


// 用 mapper 符号链接反查当前设备的卷名，再以统计目录能否打开判定是否命中。
int ExtBlkDevVdo::_get_vdo_stats_handle(const std::string& devname)
{
  // 即使找到匹配的链接，只要没能打开统计目录，扫描结果仍是未找到。
  int rc = -ENOENT;
  dout(10) << __func__ << " VDO init checking device: " << devname << dendl;

  // we need to go from the raw devname (e.g., dm-4) to the VDO volume name.
  // currently the best way seems to be to look at /dev/mapper/* ...
  // 按链接原文匹配，例如 dm-4 只匹配 ../dm-4，等价的绝对路径也会被跳过。
  std::string expect = std::string("../") + devname;  // expected symlink target
  // 逐项查找指向该内核设备的别名，卷名取自链接所在的目录项。
  DIR *dir = ::opendir("/dev/mapper");
  // 无法开始扫描时把系统错误交给外层，由它决定是否继续查下层设备。
  if (!dir) {
    return -errno;
  }
  struct dirent *de = nullptr;
  // 每轮检查一个别名，读到末尾或读取出错都会结束枚举。
  while ((de = ::readdir(dir))) {
    // 略过点目录及其他以点开头的条目。
    if (de->d_name[0] == '.')
      continue;
    char fn[4096], target[4096];
    // 先拼出链接本身的路径，读取目标时保留相对路径写法。
    snprintf(fn, sizeof(fn), "/dev/mapper/%s", de->d_name);
    int r = readlink(fn, target, sizeof(target));
    // 读取失败或填满缓冲区时无法安全构造完整字符串，继续检查下一项。
    if (r < 0 || r >= (int)sizeof(target))
      continue;
    // readlink 只返回目标字节数，需自行补上字符串结束符。
    target[r] = 0;
    // 只有链接指向当前候选设备，才用这个别名查找 kvdo 导出的统计项。
    if (expect == target) {
      snprintf(fn, sizeof(fn), "/sys/kvdo/%s/statistics", de->d_name);
      // 保留只读目录供后续查询复用，执行新程序时自动关闭该描述符。
      int vdo_fd = ::open(fn, O_RDONLY|O_CLOEXEC);
      // 打开失败仍可尝试其他别名，成功才将卷名和描述符一起交给实例。
      if (vdo_fd >= 0) {
	// 下次读取目录项或关闭目录前，先复制由目录流持有的名称。
	name = de->d_name;
	vdo_dir_fd = vdo_fd;
	// 首个可读卷即确定查询对象，停止扫描以免覆盖已保存的描述符。
	rc = 0;
	break;
      }
    }
  }
  // 命中和遍历结束都释放 mapper 目录流，独立打开的统计目录仍由实例持有。
  closedir(dir);
  return rc;
}

// 先探测顶层设备，未命中时再沿设备映射关系查找承载它的 VDO 卷。
int ExtBlkDevVdo::get_vdo_stats_handle()
{
  // 集合只对尚待检查的设备名去重，已取出的名字仍可能被后续遍历重新加入。
  std::set<std::string> devs = { logdevname };
  // 每轮取出字典序最小的候选，递归加入的设备不按映射深度排序。
  while (!devs.empty()) {
    std::string dev = *devs.begin();
    devs.erase(devs.begin());
    // 本轮只查当前设备的别名，命中后实例已持有对应的统计目录。
    int rc = _get_vdo_stats_handle(dev);
    // 多个底层卷中只采用首个成功结果，不累加各卷容量。
    if (rc == 0) {
      // yay, it's vdo
      return rc;
    }
    // ok, see if there are constituent devices
    // 仅对 dm- 设备展开下层映射，其他候选失败后直接转到集合中的下一项。
    if (dev.find("dm-") == 0) {
      // Linux 实现遍历 sysfs 的 slaves 目录，遇到嵌套的 dm 设备还会递归加入其下层。
      get_dm_parents(dev, &devs);
    }
  }
  // 所有候选均失败时不保留单次扫描的 errno，工厂据此放弃本实例。
  return -ENOENT;
}

// 每次查询重新打开一个 sysfs 属性，从文件起点同步读取当前值。
int64_t ExtBlkDevVdo::get_vdo_stat(const char *property)
{
  // 空读或读取失败时沿用零值，由 get_state 按属性决定是否拒绝本次采样。
  int64_t ret = 0;
  // 以探测时保存的卷目录为基准，各属性使用独立的文件描述符和读偏移。
  int fd = ::openat(vdo_dir_fd, property, O_RDONLY|O_CLOEXEC);
  // 属性打不开时没有临时描述符需要清理，卷目录仍可供下次查询。
  if (fd < 0) {
    return 0;
  }
  char buf[1024];
  // 给十进制文本的结束符留出一个字节。
  int r = ::read(fd, buf, sizeof(buf) - 1);
  // 仅解析实际读到的文本，atoll 不区分无数字前缀与数值零。
  if (r > 0) {
    buf[r] = 0;
    ret = atoll(buf);
  }
  // 无论读取是否成功都关闭本次属性文件，保留实例的目录描述符。
  VOID_TEMP_FAILURE_RETRY(::close(fd));
  return ret;
}


// 将新实例绑定到工厂指定的逻辑设备，统计值留到实际查询时再读取。
int ExtBlkDevVdo::init(const std::string& alogdevname)
{
  // 保存顶层内核设备名，作为本次映射查找的首个候选。
  logdevname = alogdevname;
  // get directory handle for VDO metadata
  return get_vdo_stats_handle();
}


// 分别读取六个属性并换算容量，各项来自顺序读取，不能视为同一时刻的原子快照。
int ExtBlkDevVdo::get_state(ceph::ExtBlkDevState& state)
{
  // 每块的字节数用于统一换算逻辑和物理两组计数。
  int64_t block_size = get_vdo_stat("block_size");
  // 物理总块数包含下方要扣除的管理开销和数据占用。
  int64_t physical_blocks = get_vdo_stat("physical_blocks");
  // 管理开销占用底层空间，即使不承载用户数据也要扣除。
  int64_t overhead_blocks_used = get_vdo_stat("overhead_blocks_used");
  // 物理数据占用按实际使用的底层块计，不能用逻辑已用块数代替。
  int64_t data_blocks_used = get_vdo_stat("data_blocks_used");
  // 逻辑总块数描述卷向上层提供的地址空间。
  int64_t logical_blocks = get_vdo_stat("logical_blocks");
  // 此项不参与下方零值检查，读取失败也会按逻辑已用零块计算。
  int64_t logical_blocks_used = get_vdo_stat("logical_blocks_used");
  // 前五项任一为零都拒绝本次采样，即使数据块实际占用恰好为零。
  if (!block_size
      || !physical_blocks
      || !overhead_blocks_used
      || !data_blocks_used
      || !logical_blocks) {
    dout(1) << __func__ << " VDO sysfs provided zero value for at least one statistic: " << dendl;
    dout(1) << __func__ << " VDO block_size: " << block_size << dendl;
    dout(1) << __func__ << " VDO physical_blocks: " << physical_blocks << dendl;
    dout(1) << __func__ << " VDO overhead_blocks_used: " << overhead_blocks_used << dendl;
    dout(1) << __func__ << " VDO data_blocks_used: " << data_blocks_used << dendl;
    dout(1) << __func__ << " VDO logical_blocks: " << logical_blocks << dendl;
    // 尚未写入 state，BlueStore 本次统计会改用块设备大小并保留分配器空闲量。
    return -1;
  }
  // 从物理总块数扣除两类占用，得到底层剩余块数。
  int64_t avail_blocks =
    physical_blocks - overhead_blocks_used - data_blocks_used;
  // 逻辑余量独立计算，不能据此推断底层还有同样多的物理空间。
  int64_t logical_avail_blocks =
    logical_blocks - logical_blocks_used;
  // 按字节写入逻辑总量和余量，保留卷对上层呈现的容量。
  state.set_logical_total(block_size * logical_blocks);
  state.set_logical_avail(block_size * logical_avail_blocks);
  // 物理总字节数同时供设备元数据和 BlueStore 总容量统计使用。
  state.set_physical_total(block_size * physical_blocks);
  // BlueStore 将物理剩余字节数与分配器空闲量取较小值，此处不改变分配器状态。
  state.set_physical_avail(block_size * avail_blocks);
  return 0;
}

// 为 KernelDevice 补充带设备前缀的卷类型和物理大小。
int ExtBlkDevVdo::collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm)
{
  ceph::ExtBlkDevState state;
  // 元数据只取物理总量，仍需通过整组容量统计的有效性检查。
  int rc = get_state(state);
  // 采样失败时保留调用方已有的映射内容，连 VDO 标记也不写入。
  if(rc != 0){
    return rc;
  }
  // 用同一前缀区分不同设备的 VDO 标记和容量字段。
  (*pm)[prefix + "vdo"] = "true";
  // 以十进制字符串记录物理总字节数，供调用方随其他设备属性一起上报。
  (*pm)[prefix + "vdo_physical_size"] = stringify(state.get_physical_total());
  return 0;
}
