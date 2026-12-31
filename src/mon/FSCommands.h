// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat Ltd
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef FS_COMMANDS_H_
#define FS_COMMANDS_H_

#include "MonOpRequest.h"
#include "CommandHandler.h"

#include "include/cephfs/types.h" // for fs_cluster_id_t"

#include <iosfwd>
#include <list>
#include <memory>
#include <string>
#include <variant>

class Filesystem;
class FSMap;
class Monitor;
class OSDMap;
class Paxos;

// 为 MDSMonitor 提供按前缀分派、按文件系统鉴权和修改待提交映射的统一接口。
class FileSystemCommandHandler : protected CommandHandler
{
protected:
  // 保存命令的标准前缀，别名处理器可另行提供匹配字符串。
  std::string prefix;

  // 创建时借用尚未入表的对象，修改已有文件系统时传入其标识。
  using fs_or_fscid = std::variant<Filesystem*, fs_cluster_id_t>;
  // 池的用途决定纠删码和覆盖写所需的检查。
  enum {
    // 元数据池始终禁止使用纠删码。
    POOL_METADATA,
    // 默认数据池使用纠删码还需显式强制确认。
    POOL_DATA_DEFAULT,
    // 附加数据池仍须满足覆盖写要求。
    POOL_DATA_EXTRA,
  };

  // 根据当前 OSDMap 核对池用途，失败原因写入调用方提供的非空输出流。
  /**
   * Return 0 if the pool is suitable for use with CephFS, or
   * in case of errors return a negative error code, and populate
   * the passed ostream with an explanation.
   *
   * @param metadata whether the pool will be for metadata (stricter checks)
   */
  int _check_pool(
      OSDMap &osd_map,
      const int64_t pool_id,
      int type,
      bool force,
      std::ostream *ss,
      bool allow_overlay = false) const;

  // 返回处理器持有的前缀引用，分派和权限例外均按此值判断。
  virtual std::string const &get_prefix() const {return prefix;}

  // 创建与单项设置共用参数校验，负值交由上层区分重试和拒绝。
  int set_val(Monitor *mon, FSMap& fsmap, MonOpRequestRef op, const cmdmap_t& cmdmap, std::ostream &ss, fs_or_fscid fs, std::string var, std::string val);

public:
  // 复制注册时的命令名，使其生命周期与处理器一致。
  FileSystemCommandHandler(const std::string &prefix_)
    : prefix(prefix_)
  {}

  // 允许通过基类接口释放各具体命令处理器。
  virtual ~FileSystemCommandHandler()
  {}

  // 已匹配的命令通过名称与写权限检查时返回一，拒绝时返回负错误码。
  int is_op_allowed(const MonOpRequestRef& op, const FSMap& fsmap,
		    const cmdmap_t& cmdmap, std::ostream &ss) const;

  // 调用方仅在返回零时继续查找，负值会终止分派并回复错误。
  int can_handle(std::string const &prefix_, MonOpRequestRef& op, FSMap& fsmap,
	         const cmdmap_t& cmdmap, std::ostream &ss) const
  {
    // 先匹配前缀，避免用其他命令的参数进行文件系统鉴权。
    if (get_prefix() != prefix_) {
      return 0;
    }

    // 创建目标尚未入表，全局开关也没有单个目标，两者跳过这里的按名称检查。
    if (get_prefix() == "fs new" || get_prefix() == "fs flag set") {
      return 1;
    }

    // 其余命令使用请求会话和本轮待提交映射确定访问范围。
    return is_op_allowed(op, fsmap, cmdmap, ss);
  }

  // 构造 MDSMonitor 持有的处理器列表，跨映射命令借用同一个 Paxos 实例。
  static std::list<std::shared_ptr<FileSystemCommandHandler> > load(Paxos *paxos);

  // 非负结果由 MDSMonitor 等待提交后应答，返回 -EAGAIN 前须已安排原请求重试。
  virtual int handle(
    Monitor *mon,
    FSMap &fsmap,
    MonOpRequestRef op,
    const cmdmap_t& cmdmap,
    std::ostream &ss) = 0;
};


// 故障切换可能延长恢复时，提示调用方显式确认风险。
static constexpr auto errmsg_for_unhealthy_mds = \
  "MDS has one of two health warnings which could extend recovery: "
  "MDS_TRIM or MDS_CACHE_OVERSIZED. MDS failover is not recommended "
  "since it might cause unexpected file system unavailability. If "
  "you wish to proceed, pass --yes-i-really-mean-it";


#endif
