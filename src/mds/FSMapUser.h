// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_FSMAPCOMPACT_H
#define CEPH_FSMAPCOMPACT_H

#include <map>
#include <iosfwd>
#include <string>
#include <string_view>

#include "include/encoding.h"
#include "include/cephfs/types.h" // for fs_cluster_id_t
#include "include/types.h" // for epoch_t

namespace ceph { class Formatter; }

// 客户端订阅的精简目录，只提供选择文件系统所需的信息。
class FSMapUser {
public:
  // 每项自带编号，传输时无需再编码映射键。
  struct fs_info_t {
    // 默认构造空项，供监视器填充或解码器恢复。
    fs_info_t() {}
    // 以独立版本封装编号和名称。
    void encode(ceph::buffer::list& bl, uint64_t features) const;
    // 从当前迭代位置读出一个目录项。
    void decode(ceph::buffer::list::const_iterator &bl);
    // 客户端挂载时精确匹配的名称。
    std::string name;
    // 集群内文件系统编号，缺省哨兵表示未指定。
    fs_cluster_id_t cid = FS_CLUSTER_ID_NONE;
  };

  // 新目录从空表和零版本开始。
  FSMapUser() {}

  // 客户端用此版本确认订阅进度。
  epoch_t get_epoch() const { return epoch; }

  // 把挂载名称解析为后续订阅 MDSMap 所需的编号。
  fs_cluster_id_t get_fs_cid(std::string_view name) const {
    // 表按编号排序，按名称查找需要逐项比对。
    for (auto &p : filesystems) {
      if (p.second.name == name)
	// 返回表键，构造方应保持它与条目中的编号一致。
	return p.first;
    }
    // 名称未命中时由客户端返回找不到文件系统的错误。
    return FS_CLUSTER_ID_NONE;
  }

  // 编码完整目录，向条目编码器传递特性掩码。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 用收到的目录整体替换旧索引。
  void decode(ceph::buffer::list::const_iterator& bl);

  void print(std::ostream& out) const;
  void print_summary(ceph::Formatter *f, std::ostream *out) const;

  static std::list<FSMapUser> generate_test_instances();

  // 文件系统编号到可见名称及编号的映射。
  std::map<fs_cluster_id_t, fs_info_t> filesystems;
  // 未指定文件系统的旧客户端所用默认编号，可为空。
  fs_cluster_id_t legacy_client_fscid = FS_CLUSTER_ID_NONE;
  // 继承监视器生成此目录时的全局地图版本。
  epoch_t epoch = 0;
};
WRITE_CLASS_ENCODER_FEATURES(FSMapUser::fs_info_t)
WRITE_CLASS_ENCODER_FEATURES(FSMapUser)

inline std::ostream& operator<<(std::ostream& out, const FSMapUser& m) {
  m.print_summary(NULL, &out);
  return out;
}
#endif
