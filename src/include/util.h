// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Inktank Storage, Inc.
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 */
#ifndef CEPH_UTIL_H
#define CEPH_UTIL_H

#include <cstdint>
#include <list>
#include <map>
#include <string>

#include "common/Formatter.h"
#include "include/buffer.h"
#include "include/encoding.h"

// 按一千零二十四逐级换算字节数，舍弃不足一个显示单位的余数。
std::string bytes2str(uint64_t count);

// 记录路径所在文件系统的容量快照，监视器用可用百分比判断空间水位。
struct ceph_data_stats
{
  // 总容量按字节计，作为可用比例的分母。
  uint64_t byte_total;
  // 在 statfs 路径上按总块数减全部空闲块数计算已用字节。
  uint64_t byte_used;
  // 普通调用者可用的字节数可能扣除保留块，与已用量之和未必等于总量。
  uint64_t byte_avail;
  // 整型百分比舍去小数，监视器用小于等于阈值触发告警。
  int avail_percent;

  // 默认全零，调用方需要根据采集返回码区分失败和确实没有可用空间。
  ceph_data_stats() :
    byte_total(0),
    byte_used(0),
    byte_avail(0),
    avail_percent(0)
  { }

  void dump(ceph::Formatter *f) const {
    ceph_assert(f != NULL);
    f->dump_int("total", byte_total);
    f->dump_int("used", byte_used);
    f->dump_int("avail", byte_avail);
    f->dump_int("avail_percent", avail_percent);
  }

  // 将同一次采集的四个数值按版本一的固定顺序追加到缓冲链。
  void encode(ceph::buffer::list &bl) const {
    // 当前版本和最低兼容版本均为一，预留结构长度供结束时回填。
    ENCODE_START(1, 1, bl);
    // 依次保存总量、已用量和可用量，均沿用字节单位。
    encode(byte_total, bl);
    encode(byte_used, bl);
    encode(byte_avail, bl);
    // 另存采集时算出的整数百分比，接收方无需重新计算。
    encode(avail_percent, bl);
    // 按实际写入长度补全结构头。
    ENCODE_FINISH(bl);
  }

  // 按写入次序恢复快照，逐项覆盖成员，异常时先前字段可能已经改变。
  void decode(ceph::buffer::list::const_iterator &p) {
    // 先检查版本兼容性和声明的结构范围。
    DECODE_START(1, p);
    // 前三个字段按原顺序恢复，避免混用物理空闲量和用户可用量。
    decode(byte_total, p);
    decode(byte_used, p);
    decode(byte_avail, p);
    // 读回发送端用于水位判断的百分比。
    decode(avail_percent, p);
    // 检查是否越过声明边界，并跳过兼容新版本追加的尾部字段。
    DECODE_FINISH(p);
  }

  static std::list<ceph_data_stats> generate_test_instances() {
    std::list<ceph_data_stats> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().byte_total = 1024*1024;
    ls.back().byte_used = 512*1024;
    ls.back().byte_avail = 512*1024;
    ls.back().avail_percent = 50;
    return ls;
  }
};
// 采集接口和调用方沿用带后缀的快照类型名。
typedef struct ceph_data_stats ceph_data_stats_t;
// 允许外层消息按普通字段嵌入容量快照。
WRITE_CLASS_ENCODER(ceph_data_stats)

// 按路径查询文件系统，成功返回零，负值表示查询失败，不能把旧快照当作本次结果。
int get_fs_stats(ceph_data_stats_t &stats, const char *path);

// Linux 路径以字节回填上限，特定无限制值映射为零，读取失败返回负值。
/// get memory limit for the current cgroup
int get_cgroup_memory_limit(uint64_t *limit);

/// collect info from @p uname(2), @p /proc/meminfo and @p /proc/cpuinfo
void collect_sys_info(std::map<std::string, std::string> *m, CephContext *cct);

#ifdef _WIN32
/// Retrieve the actual Windows version, regardless of the app manifest.
int get_windows_version(POSVERSIONINFOEXW ver);
#endif

/// dump service ids grouped by their host to the specified formatter
/// @param f formatter for the output
/// @param services a map from hostname to a list of service id hosted by this host
/// @param type the service type of given @p services, for example @p osd or @p mon.
void dump_services(ceph::Formatter* f,
		   const std::map<std::string, std::list<int> >& services,
		   const char* type);
/// dump service names grouped by their host to the specified formatter
/// @param f formatter for the output
/// @param services a map from hostname to a list of service name hosted by this host
/// @param type the service type of given @p services, for example @p osd or @p mon.
void dump_services(ceph::Formatter* f, const std::map<std::string,
		   std::list<std::string> >& services, const char* type);

// 发现控制字符时把整段转为 Base64 并置位 b64，show 决定是否附加编码前缀。
std::string cleanbin(ceph::buffer::list &bl, bool &b64, bool show = false);
// 字符串入口遇到控制字符时总给编码结果加前缀。
std::string cleanbin(std::string &str);

namespace ceph {

/// Read user+system CPU ticks for the current process from /proc/self/stat
bool read_process_cpu_ticks(uint64_t* total, std::string* error = nullptr);

namespace util {

// Returns true if s matches any parameters:
// 与候选字符串逐一精确比较，首次相等即停止，空候选集返回假。
template <typename ...XS>
bool match_str(const std::string& s, const XS& ...xs)
{
 return ((s == xs) || ...);
}

} // namespace util
} // namespace ceph
#endif /* CEPH_UTIL_H */
