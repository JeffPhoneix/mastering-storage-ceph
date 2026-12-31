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
 * 
 */
#include <ctype.h>
#include <sstream>
#include "ObjectStore.h"
#include "common/Formatter.h"
#include "common/safe_io.h"

#include "memstore/MemStore.h"
#if defined(WITH_BLUESTORE)
#include "bluestore/BlueStore.h"
#endif

using std::string;

// 根据调用方指定的类型构造后端，挂载由取得实例的一方另行发起。
std::unique_ptr<ObjectStore> ObjectStore::create(
  CephContext *cct,
  const string& type,
  const string& data)
{
  // 内存后端也接收数据目录，构造时沿用调用方的上下文。
  if (type == "memstore") {
    return std::make_unique<MemStore>(cct, data);
  }
// 启用 BlueStore 时，名称 random 也固定选择 BlueStore。
#if defined(WITH_BLUESTORE)
  if (type == "bluestore" || type == "random") {
    return std::make_unique<BlueStore>(cct, data);
  }
#endif
  // 类型未知或所需后端未编入时返回空指针。
  return nullptr;
}

// 兼容仍传入日志路径与标志的调用方。
std::unique_ptr<ObjectStore> ObjectStore::create(
  CephContext *cct,
  const string& type,
  const string& data,
  const string& journal,
  osflagbits_t flags)
{
  // 显式拒绝已移除的 FileStore，防止旧目录被交给其他后端。
  if (type == "filestore") {
    lgeneric_derr(cct) << __func__ << ": FileStore has been deprecated and is no longer supported" << dendl;
    return nullptr;
  }
  // 其余类型只用上下文、类型和数据目录选择实现。
  return create(cct, type, data);
}


// 通过设备标签读取所属 OSD 的标识，探测失败或缺少 BlueStore 支持均报参数无效。
int ObjectStore::probe_block_device_fsid(
  CephContext *cct,
  const string& path,
  uuid_d *fsid)
{
#if defined(WITH_BLUESTORE)
  // first try bluestore -- it has a crc on its header and will fail
  // reliably.
  int r = BlueStore::get_block_device_fsid(cct, path, fsid);
  if (r == 0) {
    lgeneric_dout(cct, 0) << __func__ << " " << path << " is bluestore, "
			  << *fsid << dendl;
    return r;
  } else {
    return -EINVAL;
  }
#else
  return -EINVAL;
#endif
}

// 默认将配置项写入数据目录中的同名文件，独立于集合事务。
int ObjectStore::write_meta(const std::string& key,
			    const std::string& value)
{
  // 在副本末尾补换行，保留调用方传入的原始值。
  string v = value;
  v += "\n";
  // 需要更新时先以 0600 创建临时文件，同步文件后改名替换目标，再同步目录。
  int r = safe_write_file(path.c_str(), key.c_str(),
			  v.c_str(), v.length(), 0600);
  // 透传底层负错误码，若最后同步目录失败，目标文件已被替换。
  if (r < 0)
    return r;
  return 0;
}

// 默认从数据目录读取一个小型文本配置项。
int ObjectStore::read_meta(const std::string& key,
			   std::string *value)
{
  // 最多读取前 4096 字节，超长值只对这段前缀做尾部裁剪。
  char buf[4096];
  int r = safe_read_file(path.c_str(), key.c_str(),
			 buf, sizeof(buf));
  // 读错返回负值，空文件返回零，两种情况都不修改输出字符串。
  if (r <= 0)
    return r;
  // drop trailing newlines
  // 从尾部逐字节剥离空白，开头和中间的空白保留。
  while (r && isspace(buf[r-1])) {
    --r;
  }
  // 只复制裁剪后的有效区间，无需依赖结尾空字符。
  *value = string(buf, r);
  return 0;
}

// 返回配置建议的每批对象数，调用方仍可自行指定枚举上限。
int ObjectStore::get_ideal_list_max()
{
  return cct->_conf->osd_objectstore_ideal_list_max;
}
