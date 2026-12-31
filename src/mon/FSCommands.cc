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

#include "FSCommands.h"
#include "OSDMonitor.h"
#include "MDSMonitor.h"
#include "MgrStatMonitor.h"
#include "Monitor.h"
#include "Paxos.h"
#include "mds/cephfs_features.h"
#include "mds/FSMap.h"
#include "osd/OSDMap.h"
#include "common/strtol.h" // for strict_strtoll()

#include <boost/optional.hpp>

using TOPNSPC::common::cmd_getval;

using std::list;
using std::make_pair;
using std::pair;
using std::set;
using std::string;
using std::string_view;
using std::vector;
using std::ostream;


// 池占用检查和应用标签更新使用同一个 CephFS 应用名。
static const auto& APP_NAME_CEPHFS = pg_pool_t::APPLICATION_NAME_CEPHFS;

// 管理整个 FSMap 的创建策略，已有文件系统不随开关关闭而移除。
class FlagSetHandler : public FileSystemCommandHandler
{
  public:
  // 注册全局标志命令，分派时无需查找单个文件系统。
  FlagSetHandler()
    : FileSystemCommandHandler("fs flag set")
  {
  }

  // 将支持的标志写入待提交 FSMap，版本编码和订阅通知由 MDSMonitor 负责。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    string flag_name;
    // 用标志名选择解释参数值的规则。
    cmd_getval(cmdmap, "flag_name", flag_name);

    string flag_val;
    // 先保留原始字符串，未知标志无需解析布尔值。
    cmd_getval(cmdmap, "val", flag_val);

    bool sure = false;
    // 此处读取确认参数，但下方开关不以它为生效条件。
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);

    // 当前只接受是否允许创建多个文件系统这一项。
    if (flag_name == "enable_multiple") {
      bool flag_bool = false;
      // 解析失败时原样返回错误，不能把初始值当作关闭请求。
      int r = parse_bool(flag_val, &flag_bool, ss);
      if (r != 0) {
        ss << "Invalid boolean value '" << flag_val << "'";
        return r;
      }

      // 开启时还会记录曾经启用过多文件系统，关闭时保留这段历史。
      fsmap.set_enable_multiple(flag_bool);
      return 0;
    } else {
      // 未知名称按参数错误回复，不触碰全局状态。
      ss << "Unknown flag '" << flag_name << "'";
      return -EINVAL;
    }
  }
};

// 阻止新 MDS 接任，并让目标文件系统当前关联的守护进程退出映射。
class FailHandler : public FileSystemCommandHandler
{
  public:
  // 将整套文件系统的故障处理绑定到 fs fail。
  FailHandler()
    : FileSystemCommandHandler("fs fail")
  {
  }

  // 在同一轮更新中准备禁止加入标志、守护进程移除和必要的地址封禁。
  int handle(
      Monitor* mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream& ss) override
  {
    // 后续逐个移除时可能写入 OSDMap，先满足 fail_mds_gid 的可写前提。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 由 OSDMonitor 等待可写，回调保留原请求并交回 MDSMonitor 重新分派。
      mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      // 上层见此返回值便停止当前处理，暂不发送命令回复。
      return -EAGAIN;
    }

    string fs_name;
    // 必须明确给出目标，不能回退到旧客户端的默认文件系统。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 按名称从待提交映射取出目标，找不到就无法确定需要移除的进程。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "Not found: '" << fs_name << "'";
      return -ENOENT;
    }

    vector<mds_gid_t> mds_gids_to_fail;
    // 先复制该文件系统的全部全局编号，避免随后删除元素使遍历失效。
    for (const auto& p : fsp->get_mds_map().get_mds_info()) {
      mds_gids_to_fail.push_back(p.first);
    }

    bool confirm = false;
    // 只有显式确认才能跳过可能拖慢恢复的健康检查。
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirm);
    // 未确认且目标中有日志裁剪或缓存过大告警时，在修改映射前拒绝。
    if (!confirm &&
	mon->mdsmon()->has_health_warnings({
	  MDS_HEALTH_TRIM, MDS_HEALTH_CACHE_OVERSIZED}, mds_gids_to_fail)) {
      ss << errmsg_for_unhealthy_mds;
      return -EPERM;
    }

    auto f = [](auto&& fs) {
      // 先阻止新的活跃 MDS 加入，避免空出的角色立即被接管。
      fs.get_mds_map().set_flag(CEPH_MDSMAP_NOT_JOINABLE);
    };
    // 即使当前没有守护进程，也要让禁止加入标志随本轮 MDSMap 版本生效。
    fsmap.modify_filesystem(fsp->get_fscid(), std::move(f));

    // 对保存的编号逐一清除角色，普通活跃进程还会被封禁，回放备用进程则不会。
    for (const auto& gid : mds_gids_to_fail) {
      // 移除时按原状态决定角色去向，例如尚在创建的角色会从成员集合撤下。
      mon->mdsmon()->fail_mds_gid(fsmap, gid);
    }
    // 此处按目标列表是否为空决定提议，不检查每次移除是否真的新增封禁。
    if (!mds_gids_to_fail.empty()) {
      // 请求提议待处理的 OSDMap 变更，命令成功仍要等上层提交。
      mon->osdmon()->propose_pending();
    }

    ss << fs_name;
    ss << " marked not joinable; MDS cannot join the cluster. All MDS ranks marked failed.";

    return 0;
  }
};

// 协调新文件系统、两个池的应用标签及初始 MDS 角色分配。
class FsNewHandler : public FileSystemCommandHandler
{
  public:
  // 保存外层监视器传入的 Paxos 引用以核对跨服务批处理状态。
  explicit FsNewHandler(Paxos *paxos)
    : FileSystemCommandHandler("fs new"), m_paxos(paxos)
  {
  }

  // 先校验名称和池，再在局部对象上应用选项，全部通过才登记到 FSMap。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    // 外层 prepare_update 已暂停 Paxos 发起新提案，以便汇集两个服务的修改。
    ceph_assert(m_paxos->is_plugged());

    string metadata_name;
    // 元数据池必须能按名称解析为当前 OSDMap 中的池编号。
    cmd_getval(cmdmap, "metadata", metadata_name);
    int64_t metadata = mon->osdmon()->osdmap.lookup_pg_pool_name(metadata_name);
    // 查找失败时返回池不存在，不为创建文件系统隐式建池。
    if (metadata < 0) {
      ss << "pool '" << metadata_name << "' does not exist";
      return -ENOENT;
    }

    string data_name;
    // 默认数据池也按名称查找，找不到时不能初始化数据池列表。
    cmd_getval(cmdmap, "data", data_name);
    int64_t data = mon->osdmon()->osdmap.lookup_pg_pool_name(data_name);
    if (data < 0) {
      ss << "pool '" << data_name << "' does not exist";
      return -ENOENT;
    }
    // 名称解析成功的零号池仍不能作为这里的默认数据池。
    if (data == 0) {
      ss << "pool '" << data_name << "' has id 0, which CephFS does not allow. Use another pool or recreate it to get a non-zero pool id.";
      return -EINVAL;
    }

    string fs_name;
    // 新名称将同时用于 FSMap 查找和池的应用标签，不能为空。
    cmd_getval(cmdmap, "fs_name", fs_name);
    if (fs_name.empty()) {
        // Ensure fs name is not empty so that we can implement
        // commmands that refer to FS by name in future.
        ss << "Filesystem name may not be empty";
        return -EINVAL;
    }

    // 先识别同名重试，此时尚未校验指定编号或附加设置。
    if (auto* fsp = fsmap.get_filesystem(fs_name); fsp) {
      // 仅比较首个数据池和元数据池，两者一致就直接成功，不重放后续选项。
      if (*(fsp->get_mds_map().get_data_pools().begin()) == data
          && fsp->get_mds_map().get_metadata_pool() == metadata) {
        // Identical FS created already, this is a no-op
        ss << "filesystem '" << fs_name << "' already exists";
        return 0;
      } else {
        // 同名但池组合不同会改变数据归属，拒绝覆盖已有条目。
        ss << "filesystem already exists with name '" << fs_name << "'";
        return -EINVAL;
      }
    }

    bool force = false;
    // 强制参数只放宽特定校验，不能替代下方的池复用许可。
    cmd_getval(cmdmap, "force", force);

    // 从管理器统计读取元数据池对象数，缺少统计时跳过非空检查。
    const pool_stat_t *stat = mon->mgrstatmon()->get_pool_stat(metadata);
    if (stat) {
      int64_t metadata_num_objects = stat->stats.sum.num_objects;
      // 统计显示至少一个对象时，未强制确认就拒绝使用该池。
      if (!force && metadata_num_objects > 0) {
	ss << "pool '" << metadata_name
	   << "' already contains some objects. Use an empty pool instead.";
	return -EINVAL;
      }
    }

    // 只有已有文件系统时才受全局多文件系统开关限制。
    if (fsmap.filesystem_count() > 0
        && !fsmap.get_enable_multiple()) {
      ss << "Creation of multiple filesystems is disabled.  To enable "
            "this experimental feature, use 'ceph fs flag set enable_multiple "
            "true'";
      return -EINVAL;
    }

    bool allow_overlay = false;
    // 单独读取危险复用许可，后续还要将其传给池检查。
    cmd_getval(cmdmap, "allow_dangerous_metadata_overlay", allow_overlay);

    // 逐个核对现有文件系统，包括各自的附加数据池。
    for (const auto& [fscid, fs] : std::as_const(fsmap)) {
      const vector<int64_t> &data_pools = fs.get_mds_map().get_data_pools();
      // 比较数据池列表与候选数据池、元数据池与候选元数据池，按相同用途检查冲突。
      if ((std::find(data_pools.begin(), data_pools.end(), data) != data_pools.end()
	   || fs.get_mds_map().get_metadata_pool() == metadata)
	  && !allow_overlay) {
	ss << "Filesystem '" << fs_name
	   << "' is already using one of the specified RADOS pools. This should ONLY be done in emergencies and after careful reading of the documentation. Pass --allow-dangerous-metadata-overlay to permit this.";
	return -EINVAL;
      }
    }

    // 未指定编号时保留哨兵值，登记阶段由 FSMap 分配新编号。
    int64_t fscid = FS_CLUSTER_ID_NONE;
    if (cmd_getval(cmdmap, "fscid", fscid)) {
      // 手工选择文件系统编号须显式强制确认。
      if (!force) {
        ss << "Pass --force to create a file system with a specific ID";
        return -EINVAL;
      }
      // 即使强制指定，也不能占用已有文件系统的编号。
      if (fsmap.filesystem_exists(fscid)) {
        ss << "filesystem already exists with id '" << fscid << "'";
        return -EINVAL;
      }
    }

    vector<string> fsops_vec;
    // 可选设置以一个引导词和若干键值对传入。
    cmd_getval(cmdmap, "set", fsops_vec);
    if(!fsops_vec.empty()) {
      // 非空参数列表必须从 set 开始，后面的下标才对应键和值。
      if(fsops_vec[0] != "set") {
        ss << "invalid command";
        return -EINVAL;
      }
      // 排除孤立的引导词和缺少末尾值的列表，确保按两项步进时能读取下一项。
      if(fsops_vec.size() % 2 == 0 || fsops_vec.size() < 2) {
      /* since "set" is part of fs options vector, if size of vec is divisble
      by 2, it indicates that the fsops key-value pairs are incomplete e.g.
      ["set", "max_mds", "2"]   # valid
      ["set", "max_mds"]        # invalid 
      */  
        ss << "incomplete list of key-val pairs provided "
           << fsops_vec.size() - 1;
        return -EINVAL;
      }
    }

    // 用前面查到的编号取回两个池，断言名称索引与池表一致。
    pg_pool_t const *data_pool = mon->osdmon()->osdmap.get_pg_pool(data);
    ceph_assert(data_pool != NULL);  // Checked it existed above
    pg_pool_t const *metadata_pool = mon->osdmon()->osdmap.get_pg_pool(metadata);
    ceph_assert(metadata_pool != NULL);  // Checked it existed above

    // 按默认数据池规则检查，失败时保留具体错误码和解释。
    int r = _check_pool(mon->osdmon()->osdmap, data, POOL_DATA_DEFAULT, force, &ss, allow_overlay);
    if (r < 0) {
      return r;
    }

    // 再按更严格的元数据池规则检查，强制模式也不能使用纠删码元数据池。
    r = _check_pool(mon->osdmon()->osdmap, metadata, POOL_METADATA, force, &ss, allow_overlay);
    if (r < 0) {
      return r;
    }
    
    // 两个池都要写标签，等待可写期间不能先登记新文件系统。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 回调重新执行整条创建命令，届时重新检查名称和池占用情况。
      mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      return -EAGAIN;
    }

    bool recover = false;
    // 恢复模式将已有的零号角色标记为失败，并初始禁止加入。
    cmd_getval(cmdmap, "recover", recover);

    // 这里只构造带有池信息的局部对象，尚未分配文件系统编号。
    auto fs = fsmap.create_filesystem(fs_name, metadata, data, mon->get_quorum_con_features(), recover);

    // set fs options
    string set_fsops_info;
    // 跳过引导词，按输入顺序应用设置，后项能读到前项的修改。
    for (size_t i = 1 ; i < fsops_vec.size() ; i+=2) {
      std::ostringstream oss;
      // 传入局部对象地址，让设置逻辑直接修改尚未入表的 MDSMap。
      int ret = set_val(mon, fsmap, op, cmdmap, oss, &fs, fsops_vec[i], fsops_vec[i+1]);
      // 任一选项失败便放弃局部对象，只回传该项说明和错误码。
      if (ret < 0) {
        ss << oss.str();
        return ret;
      }
      if ((i + 2) <= fsops_vec.size()) {
        set_fsops_info.append("; ");
      }
      // 累积成功选项的说明，待登记完成后合入命令回复。
      set_fsops_info.append(oss.str());
    }

    {
      // 将对象移入待提交 FSMap，首个文件系统还会成为旧客户端的默认目标。
      auto& cfs = fsmap.commit_filesystem(fscid, std::move(fs));

      ss << "new fs with metadata pool " << metadata << " and data pool " << data;
      ss << set_fsops_info;

      // 在 OSDMap 增量中覆盖数据池的 data 标签，值为新文件系统名。
      mon->osdmon()->do_application_enable(data,
					   pg_pool_t::APPLICATION_NAME_CEPHFS,
					   "data", fs_name, true);
      // 元数据池使用独立的 metadata 键记录归属。
      mon->osdmon()->do_application_enable(metadata,
					   pg_pool_t::APPLICATION_NAME_CEPHFS,
					   "metadata", fs_name, true);
      // 将元数据池恢复优先级设为五。
      mon->osdmon()->do_set_pool_opt(metadata,
				     pool_opts_t::RECOVERY_PRIORITY,
				     static_cast<int64_t>(5));
      // 为元数据池设置最少十六个归置组。
      mon->osdmon()->do_set_pool_opt(metadata,
				     pool_opts_t::PG_NUM_MIN,
				     static_cast<int64_t>(16));
      // 将自动伸缩偏置设为四倍，影响归置组数量的估算。
      mon->osdmon()->do_set_pool_opt(metadata,
				     pool_opts_t::PG_AUTOSCALE_BIAS,
				     static_cast<double>(4.0));
      // 交给 OSDMonitor 提议池变更，此时不能据此判断 FSMap 已发布。
      mon->osdmon()->propose_pending();

      // 恢复路径跳过下方的新角色分配，保留恢复所需的角色状态。
      if (recover) {
        return 0;
      }

      // assign a standby to all the ranks to avoid health warnings
      // 从零号角色开始，按应用创建选项后的目标数量尝试分配。
      for (int i = 0 ; i < cfs.get_mds_map().get_max_mds() ; ++i) {
        // 每轮用新文件系统编号和当前角色查找可接任的备用进程。
        auto info = fsmap.find_replacement_for({cfs.get_fscid(), i});

        if (info) {
          mon->clog->info() << info->human_name() << " assigned to filesystem "
                            << cfs.get_mds_map().get_fs_name() << " as rank " << i;
          // 将选中的全局编号绑定到该角色，下一轮从剩余候选中选择。
          fsmap.promote(info->global_id, cfs.get_fscid(), i);
        } else {
          // 无人可用就停止分配，保留已建文件系统和已分配的角色。
          break;
        }
      }
    }

    return 0;
  }

private:
  // 借用监视器共享的 Paxos，处理器不负责释放。
  Paxos *m_paxos;
};

// 为已有文件系统提供单项设置入口并检查调整活跃角色数的风险。
class SetHandler : public FileSystemCommandHandler
{
public:
  // 注册已有文件系统的设置命令。
  SetHandler()
    : FileSystemCommandHandler("fs set")
  {}

  // 解析目标和键值，检查健康告警后按文件系统编号委托共用设置逻辑。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    string fs_name;
    // 名称缺失或为空时无法选定修改对象。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 正常分派已由 is_op_allowed 核对目标存在，后面直接取其编号。
    auto* fsp = fsmap.get_filesystem(fs_name);
    string var;
    // 空变量名无法匹配具体设置项。
    if (!cmd_getval(cmdmap, "var", var) || var.empty()) {
      ss << "Invalid variable";
      return -EINVAL;
    }
    string val;
    // 必须提供值，但保留空字符串以支持清除均衡器设置。
    if (!cmd_getval(cmdmap, "val", val)) {
      return -EINVAL;
    }

    bool confirm = false;
    // 读取操作者是否确认在健康异常时调整角色数。
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirm);
    // 调整 max_mds 时检查全局告警，未确认就拒绝，范围不限于目标文件系统。
    if (var == "max_mds" && !confirm && mon->mdsmon()->has_any_health_warning()) {
      ss << "One or more file system health warnings are present. Modifying "
	 << "the file system setting variable \"max_mds\" may not help "
	 << "troubleshoot or recover from these warnings and may further "
	 << "destabilize the system. If you really wish to proceed, run "
	 << "again with --yes-i-really-mean-it";
      return -EPERM;
    }

    // 传编号使已有对象的写入经过 FSMap 的版本维护逻辑。
    return set_val(mon, fsmap, op, cmdmap, ss, fsp->get_fscid(), var, val);
  }
};

// 根据目标是否已入表选择直接修改或由 FSMap 维护版本。
static void modify_filesystem(FSMap& fsmap, auto&& fsv, auto&& fn)
{
  // 创建命令传来的指针只在局部对象存活期间同步使用。
  if (std::holds_alternative<Filesystem*>(fsv)) {
    fn(*std::get<Filesystem*>(fsv));
  // 已有文件系统按编号定位，回调完成后由 FSMap 更新 MDSMap 版本和修改时间。
  } else if (std::holds_alternative<fs_cluster_id_t>(fsv)) {
    fsmap.modify_filesystem(std::get<fs_cluster_id_t>(fsv), std::move(fn));
  } else ceph_assert(0);
}

// 按设置项解释字符串并修改目标，创建和在线设置共用这里的取值限制。
int FileSystemCommandHandler::set_val(Monitor *mon, FSMap& fsmap, MonOpRequestRef op,
            const cmdmap_t& cmdmap, std::ostream &ss, fs_or_fscid fsv,
            std::string var, std::string val)
{
  const Filesystem* fsp;
  // 从局部对象读取创建选项累积的结果。
  if (std::holds_alternative<Filesystem*>(fsv)) {
    fsp = std::get<Filesystem*>(fsv);
  } else {
    // 另一种输入必须是有效编号，读取与写入应指向同一条目。
    ceph_assert(std::holds_alternative<fs_cluster_id_t>(fsv));
    fsp = &fsmap.get_filesystem(std::get<fs_cluster_id_t>(fsv));
  }

  {
    std::string interr;
    // we got a string.  see if it contains an int.
    // 预先按十进制尝试解析，仅要求整数的分支才检查解析错误。
    int64_t n = strict_strtoll(val.c_str(), 10, &interr);
    // 目标是允许的活跃角色数，实际分配由后续调度决定。
    if (var == "max_mds") {
      // NOTE: see also "mds set_max_mds", which can modify the same field.
      // 解析错误直接回传，避免把非法输入视为零。
      if (interr.length()) {
        ss << interr;
	return -EINVAL;
      }

      // 停用应走 down 分支，这里要求至少一个角色。
      if (n <= 0) {
        ss << "You must specify at least one MDS";
        return -EINVAL;
      }

      // 仅在扩容且目标超过一个角色时检查旧快照兼容性。
      if (n > 1 && n > fsp->get_mds_map().get_max_mds()) {
	// 即使当前禁止新快照，曾开放快照且未允许多活快照仍会阻止扩容。
	if (fsp->get_mds_map().was_snaps_ever_allowed() &&
	    !fsp->get_mds_map().allows_multimds_snaps()) {
	  ss << "multi-active MDS is not allowed while there are snapshots possibly created by pre-mimic MDS";
	  return -EINVAL;
	}
      }
      // 拒绝超出系统角色数上限的目标。
      if (n > MAX_MDS) {
        ss << "may not have more than " << MAX_MDS << " MDS ranks";
        return -EINVAL;
      }

      // 同一次修改既解除禁止加入状态，又设置新的角色数上限。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
	// 即便目标数没有增加，执行到这里也会允许 MDS 加入。
	fs.get_mds_map().clear_flag(CEPH_MDSMAP_NOT_JOINABLE);
        fs.get_mds_map().set_max_mds(n);
      });
    } else if (var == "inline_data") {
      bool enable_inline = false;
      // 内联数据开关须解析为布尔值，出错时保持原值。
      int r = parse_bool(val, &enable_inline, ss);
      if (r != 0) {
        return r;
      }

      // 仅开启已弃用的内联数据功能需要额外确认。
      if (enable_inline) {
        bool confirm = false;
        // 此处检查的是带两个 really 的确认参数，普通确认不能放行。
        cmd_getval(cmdmap, "yes_i_really_really_mean_it", confirm);
	if (!confirm) {
	  ss << "Inline data support is deprecated and will be removed in a future release. "
	     << "Add --yes-i-really-really-mean-it if you are certain you want this enabled.";
	  return -EPERM;
	}
	ss << "inline data enabled";

        // 确认后才在目标 MDSMap 中启用内联数据。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
          fs.get_mds_map().set_inline_data_enabled(true);
        });
      } else {
	ss << "inline data disabled";
        // 关闭时直接撤销开关，此处不迁移已存储的数据。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
          fs.get_mds_map().set_inline_data_enabled(false);
        });
      }
    } else if (var == "balancer") {
      // 空值表示撤销指定的元数据均衡器。
      if (val.empty()) {
        ss << "unsetting the metadata load balancer";
      } else {
        ss << "setting the metadata load balancer to " << val;
      }
      // 将原字符串写入映射，清除操作也走相同路径。
      modify_filesystem(fsmap, fsv,
	[val](auto&& fs)
        {
          fs.get_mds_map().set_balancer(val);
        });
      // 整型接口在此返回一，外层仍按非负结果等待提交。
      return true;
    } else if (var == "bal_rank_mask") {
      // 参与均衡的角色掩码不接受空字符串。
      if (val.empty()) {
        ss << "bal_rank_mask may not be empty";
	return -EINVAL;
      }

      // 识别到特殊掩码时跳过常规十六进制解析。
      if (fsp->get_mds_map().check_special_bal_rank_mask(val, MDSMap::BAL_RANK_MASK_TYPE_ANY) == false) {
	string bin_string;
	// 转换结果只用来检查格式和角色位数，失败时透传错误。
	int r = fsp->get_mds_map().hex2bin(val, bin_string, MAX_MDS, ss);
	if (r != 0) {
	  return r;
	}
      }
      ss << "setting the metadata balancer rank mask to " << val;

      // 校验通过后保存原始掩码，保留特殊值的表示。
      modify_filesystem(fsmap, fsv,
	[val](auto&& fs)
        {
          fs.get_mds_map().set_bal_rank_mask(val);
        });
      // 与均衡器名称分支一样，正返回值在创建选项中也算成功。
      return true;
    } else if (var == "max_file_size") {
      // 文件大小上限按整数字节数解释。
      if (interr.length()) {
	ss << var << " requires an integer value";
	return -EINVAL;
      }
      // 小于最小条带单元属于范围错误，与输入格式错误区分。
      if (n < CEPH_MIN_STRIPE_UNIT) {
	ss << var << " must at least " << CEPH_MIN_STRIPE_UNIT;
	return -ERANGE;
      }
      // 将通过下限检查的字节数写入目标文件系统。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
        fs.get_mds_map().set_max_filesize(n);
      });
    } else if (var == "max_xattr_size") {
      // 扩展属性大小也按整数字节数解析。
      if (interr.length()) {
	ss << var << " requires an integer value";
	return -EINVAL;
      }
      // 此处没有单独的非负检查，写入接口接收无符号字节数。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
        fs.get_mds_map().set_max_xattr_size(n);
      });
    } else if (var == "allow_new_snaps") {
      bool enable_snaps = false;
      // 先验证是否允许新建快照，非法布尔值不改变快照策略。
      int r = parse_bool(val, &enable_snaps, ss);
      if (r != 0) {
        return r;
      }

      if (!enable_snaps) {
        // 关闭只清除当前许可，历史记录仍供多活扩容检查。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
          fs.get_mds_map().clear_snaps_allowed();
        });
	ss << "disabled new snapshots";
      } else {
        // 开启时同时记下曾经允许和显式允许快照的标志。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
          fs.get_mds_map().set_snaps_allowed();
        });
	ss << "enabled new snapshots";
      }
    } else if (var == "allow_multimds") {
        // 保留旧命令的提示，活跃角色数仍由 max_mds 控制。
        ss << "Multiple MDS is always enabled. Use the max_mds"
           << " parameter to control the number of active MDSs"
           << " allowed. This command is DEPRECATED and will be"
           << " REMOVED from future releases.";
    } else if (var == "allow_multimds_snaps") {
      bool enable = false;
      // 多活快照许可独立于创建新快照的开关。
      int r = parse_bool(val, &enable, ss);
      if (r != 0) {
        return r;
      }

      string confirm;
      // 无论开启还是关闭都要求匹配 MDS 专用确认字符串。
      if (!cmd_getval(cmdmap, "confirm", confirm) ||
	  confirm != "--yes-i-am-really-a-mds") {
	ss << "Warning! This command is for MDS only. Do not run it manually";
	return -EPERM;
      }

      if (enable) {
	ss << "enabled multimds with snapshot";
        // 写入允许多活快照的标志，后续扩容可据此判断兼容性。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
	  fs.get_mds_map().set_multimds_snaps_allowed();
        });
      } else {
	ss << "disabled multimds with snapshot";
        // 清除当前多活快照许可，保留历史特性位。
        modify_filesystem(fsmap, fsv,
            [](auto&& fs)
        {
	  fs.get_mds_map().clear_multimds_snaps_allowed();
        });
      }
    } else if (var == "allow_dirfrags") {
        // 目录分片已永久开启，旧选项只提供弃用提示。
        ss << "Directory fragmentation is now permanently enabled."
           << " This command is DEPRECATED and will be REMOVED from future releases.";
    } else if (var == "down") {
      bool is_down = false;
      // 解析是否下线，非法输入不能触发角色数调整。
      int r = parse_bool(val, &is_down, ss);
      if (r != 0) {
        return r;
      }

      ss << fsp->get_mds_map().get_fs_name();

      // 请求上线且目标角色数已为正时直接成功，不覆盖现有设置。
      if (!is_down && fsp->get_mds_map().get_max_mds() > 0) {
        ss << " is already online";
        return 0;
      }

      // 通过改变目标角色数请求上下线，这里不逐个移除守护进程。
      modify_filesystem(fsmap, fsv,
          [is_down](auto&& fs)
      {
	if (is_down) {
          // 只有首次从正数降到零才备份，重复下线不能覆盖原上限。
          if (fs.get_mds_map().get_max_mds() > 0) {
	    // 先保存原值再清零，供以后上线时恢复。
	    fs.get_mds_map().set_old_max_mds();
	    fs.get_mds_map().set_max_mds(0);
          } /* else already down! */
	} else {
	  // 重新上线优先恢复先前的角色数，没有备份时至少启用一个。
	  mds_rank_t oldmax = fs.get_mds_map().get_old_max_mds();
	  fs.get_mds_map().set_max_mds(oldmax ? oldmax : 1);
	}
      });

      // 回复描述的是目标状态，实际角色退出或接任还要等待调度。
      if (is_down) {
	ss << " marked down. ";
      } else {
	ss << " marked up, max_mds = " << fsp->get_mds_map().get_max_mds();
      }
    } else if (var == "cluster_down" || var == "joinable") {
      bool joinable = true;
      // 两个选项共用布尔解析，先拒绝无法识别的取值。
      int r = parse_bool(val, &joinable, ss);
      if (r != 0) {
        return r;
      }
      // 旧参数表示禁止加入，需取反才能与 joinable 的含义一致。
      if (var == "cluster_down") {
        joinable = !joinable;
      }

      ss << fsp->get_mds_map().get_fs_name();

      // 只改变新活跃进程的加入许可，保留现有角色数。
      modify_filesystem(fsmap, fsv,
          [joinable](auto&& fs)
      {
	// 映射保存否定标志，允许加入时要清位，禁止时才置位。
	if (joinable) {
	  fs.get_mds_map().clear_flag(CEPH_MDSMAP_NOT_JOINABLE);
	} else {
	  fs.get_mds_map().set_flag(CEPH_MDSMAP_NOT_JOINABLE);
	}
      });

      if (joinable) {
	ss << " marked joinable; MDS may join as newly active.";
      } else {
	ss << " marked not joinable; MDS cannot join as newly active.";
      }

      // 使用旧拼写时在结果中附带迁移提示。
      if (var == "cluster_down") {
        ss << " WARNING: cluster_down flag is deprecated and will be"
           << " removed in a future version. Please use \"joinable\".";
      }
    } else if (var == "standby_count_wanted") {
      // 备用进程期望数必须是整数。
      if (interr.length()) {
       ss << var << " requires an integer value";
       return -EINVAL;
      }
      // 允许明确要求零个备用进程，负数则超出范围。
      if (n < 0) {
       ss << var << " must be non-negative";
       return -ERANGE;
      }
      // 更新期望数量，此处不创建或分配备用进程。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
        fs.get_mds_map().set_standby_count_wanted(n);
      });
    } else if (var == "standby_enable_host_anti_affinity") {
      bool enable = false;
      // 校验备用进程的主机反亲和开关。
      int r = parse_bool(val, &enable, ss);
      if (r != 0) {
        return r;
      }
      // 将主机选择偏好记录到目标映射，供备用进程选择逻辑使用。
      modify_filesystem(fsmap, fsv,
          [enable](auto&& fs)
      {
        fs.get_mds_map().set_standby_enable_host_anti_affinity(enable);
      });
    } else if (var == "session_timeout") {
      // 会话超时参数按整数秒解析。
      if (interr.length()) {
       ss << var << " requires an integer value";
       return -EINVAL;
      }
      // 超时时间短于三十秒时拒绝写入。
      if (n < 30) {
       ss << var << " must be at least 30s";
       return -ERANGE;
      }
      // 按映射字段宽度转为三十二位无符号秒数。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
        fs.get_mds_map().set_session_timeout((uint32_t)n);
      });
    } else if (var == "session_autoclose") {
      // 自动关闭会话的时间单独解析，不能用会话超时值替代。
      if (interr.length()) {
       ss << var << " requires an integer value";
       return -EINVAL;
      }
      // 自动关闭也要求至少三十秒，此处不比较两个时限。
      if (n < 30) {
       ss << var << " must be at least 30s";
       return -ERANGE;
      }
      // 将自动关闭间隔以三十二位无符号秒数保存。
      modify_filesystem(fsmap, fsv,
          [n](auto&& fs)
      {
        fs.get_mds_map().set_session_autoclose((uint32_t)n);
      });
    } else if (var == "allow_standby_replay") {
      bool allow = false;
      // 先确认回放开关有效，避免误撤已有回放进程。
      int r = parse_bool(val, &allow, ss);
      if (r != 0) {
        return r;
      }

      // 仅关闭时需要先移除正在跟随日志的备用进程。
      if (!allow) {
        // 即使最终没有回放进程，也先检查移除接口所需的可写条件。
        if (!mon->osdmon()->is_writeable()) {
          // not allowed to write yet, so retry when we can
          // 交由 MDSMonitor 重试原命令，当前不改角色也不清开关。
          mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
          return -EAGAIN;
        }
        vector<mds_gid_t> to_fail;
        // 遍历该文件系统的进程表，先收集编号再删除，避免遍历失效。
        for (const auto& [gid, info]: fsp->get_mds_map().get_mds_info()) {
          // 只选择处于备用回放状态的进程，保留正在服务的角色。
          if (info.state == MDSMap::STATE_STANDBY_REPLAY) {
            to_fail.push_back(gid);
          }
        }

        // 逐个移除回放进程的映射和心跳记录，这类进程不触发地址封禁。
        for (const auto& gid : to_fail) {
          mon->mdsmon()->fail_mds_gid(fsmap, gid);
        }
        // 只要移除列表非空就请求 OSDMonitor 提议，不依赖封禁返回值。
        if (!to_fail.empty()) {
          mon->osdmon()->propose_pending();
        }
      }

      auto f = [allow](auto&& fs) {
        // 开启允许后续分配回放进程，关闭则在清理完成后撤销许可。
        if (allow) {
          fs.get_mds_map().set_standby_replay_allowed();
        } else {
          fs.get_mds_map().clear_standby_replay_allowed();
        }
      };
      // 将许可写回本次命令对应的局部对象或已有条目。
      modify_filesystem(fsmap, fsv, std::move(f));
    } else if (var == "balance_automate") {
      bool allow = false;
      // 自动均衡开关只接受可解析的布尔值。
      int r = parse_bool(val, &allow, ss);
      if (r != 0) {
        return r;
      }

      auto f = [allow](auto&& fs) {
        // 按请求设置或清除自动均衡标志，保留均衡器名称和角色掩码。
        if (allow) {
          fs.get_mds_map().set_balance_automate();
        } else {
          fs.get_mds_map().clear_balance_automate();
        }
      };
      // 将自动均衡策略纳入目标文件系统的本轮修改。
      modify_filesystem(fsmap, fsv, std::move(f));
    } else if (var == "min_compat_client") {
      // 从发布版本名解析代号，无法识别时拒绝修改客户端要求。
      auto vno = ceph_release_from_name(val.c_str());
      if (!vno) {
	ss << "version " << val << " is not recognized";
	return -EINVAL;
      }
      ss << "WARNING: setting min_compat_client is deprecated"
            " and may not do what you want.\n"
            "The oldest release to set is octopus.\n"
            "Please migrate to `ceph fs required_client_features ...`.";
      // 旧接口按版本重建必需客户端特性集合，可能覆盖逐项配置的特性。
      auto f = [vno](auto&& fs) {
        fs.get_mds_map().set_min_compat_client(vno);
      };
      // 经共用入口写入，创建时也可预置版本要求。
      modify_filesystem(fsmap, fsv, std::move(f));
    } else if (var == "refuse_client_session") {
      bool refuse_session = false;
      // 先解析是否拒绝新会话，非法输入不影响已有准入策略。
      int r = parse_bool(val, &refuse_session, ss);
      if (r != 0) {
        return r;
      }

      if (refuse_session) {
        // 已经拒绝时只返回提示，避免再次触发映射修改。
        if (!(fsp->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION))) {
          // 置位阻止新会话建立，此处不主动断开已有客户端。
          modify_filesystem(fsmap, fsv,
            [](auto&& fs)
          {
            fs.get_mds_map().set_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION);
          });
          ss << "client(s) blocked from establishing new session(s)"; 
        } else {
          ss << "client(s) already blocked from establishing new session(s)";
        }     
      } else {
          // 只有原先禁止新会话才需要清位恢复准入。
          if (fsp->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
            modify_filesystem(fsmap, fsv,
              [](auto&& fs)
            {
              fs.get_mds_map().clear_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION);
            });
            ss << "client(s) allowed to establish new session(s)"; 
          } else {
            ss << "client(s) already allowed to establish new session(s)";
          }
      }
    } else if (var == "refuse_standby_for_another_fs") {
      bool refuse_standby_for_another_fs = false;
      // 校验是否拒用偏好加入其他文件系统的备用进程。
      int r = parse_bool(val, &refuse_standby_for_another_fs, ss);
      if (r != 0) {
        return r;
      }

      if (refuse_standby_for_another_fs) {
        // 已设置限制时保留原映射，重复请求仍然成功。
        if (!(fsp->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS))) {
          // 置位后，选备用进程时排除偏好其他文件系统的候选。
          modify_filesystem(fsmap, fsv,
            [](auto&& fs)
          {
            fs.get_mds_map().set_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS);
          });
          ss << "set to refuse standby for another fs";
        } else {
          ss << "to refuse standby for another fs is already set";
        }
      } else {
          // 只在原限制存在时撤销，允许重新考虑这些候选。
          if (fsp->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS)) {
            modify_filesystem(fsmap, fsv,
              [](auto&& fs)
            {
              fs.get_mds_map().clear_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS);
            });
            ss << "allowed to use standby for another fs";
          } else {
            ss << "to use standby for another fs is already allowed";
          }
      }
    } else {
      // 未识别的键返回参数错误，创建命令也会因此放弃尚未登记的对象。
      ss << "unknown variable " << var;
      return -EINVAL;
    }
  }
  // 未提前返回的有效设置和仅提示弃用的旧选项均返回成功。
  return 0;
}

// 管理单个文件系统的 MDS 兼容与不兼容特性集合。
class CompatSetHandler : public FileSystemCommandHandler
{
  public:
    // 注册修改 MDS 兼容集的命令前缀。
    CompatSetHandler()
      : FileSystemCommandHandler("fs compat")
    {
    }

    // 离线校验特性编号和名称，在副本上完成增删后统一写回。
    int handle(
	Monitor *mon,
	FSMap &fsmap,
	MonOpRequestRef op,
	const cmdmap_t& cmdmap,
	ostream &ss) override
    {
      // 限定操作和目标集合，后面的分支据此排除其他组合。
      static const set<string> subops = {"rm_incompat", "rm_compat", "add_incompat", "add_compat"};

      string fs_name;
      // 要求非空名称以确定修改哪一份兼容集。
      if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
	ss << "Missing filesystem name";
	return -EINVAL;
      }
      // 待提交映射中找不到目标时返回不存在。
      auto* fsp = fsmap.get_filesystem(fs_name);
      if (fsp == nullptr) {
	ss << "Not found: '" << fs_name << "'";
	return -ENOENT;
      }

      string subop;
      // 缺少操作名或不属于支持的四种操作时拒绝。
      if (!cmd_getval(cmdmap, "subop", subop) || subops.count(subop) == 0) {
	ss << "subop `" << subop << "' not recognized. Must be one of: " << subops;
	return -EINVAL;
      }

      int64_t feature;
      // 兼容集使用正特性编号，零也不接受。
      if (!cmd_getval(cmdmap, "feature", feature) || feature <= 0) {
        ss << "Invalid feature";
        return -EINVAL;
      }

      // 只要还有在线角色就返回忙，避免运行期间改变兼容性约束。
      if (fsp->get_mds_map().get_num_up_mds() > 0) {
        ss << "file system must be failed or down; use `ceph fs fail` to bring down";
        return -EBUSY;
      }

      // 先复制整套特性，后面的名称冲突不会留下部分修改。
      CompatSet cs = fsp->get_mds_map().compat;
      if (subop == "rm_compat") {
        // 删除兼容特性只检查兼容集合，缺失时按已删除处理。
        if (cs.compat.contains(feature)) {
          ss << "removed compat feature " << feature;
          // 移除对应编号及其名称。
          cs.compat.remove(feature);
        } else {
          ss << "already removed compat feature " << feature;
        }
      } else if (subop == "rm_incompat") {
        // 不兼容特性独立查找，同编号的兼容项不受影响。
        if (cs.incompat.contains(feature)) {
          ss << "removed incompat feature " << feature;
          // 仅从不兼容集合中撤销该项。
          cs.incompat.remove(feature);
        } else {
          ss << "already removed incompat feature " << feature;
        }
      } else if (subop == "add_compat" || subop == "add_incompat") {
        string feature_str;
        // 新增时必须提供非空描述，供相同编号再次提交时比对。
        if (!cmd_getval(cmdmap, "feature_str", feature_str) || feature_str.empty()) {
          ss << "adding a feature requires a feature string";
          return -EINVAL;
        }
        // 将编号和描述组成待插入的特性项。
        auto f = CompatSet::Feature(feature, feature_str);
        if (subop == "add_compat") {
          // 已有兼容编号时核对名称，同名重试成功，异名返回冲突。
          if (cs.compat.contains(feature)) {
            auto name = cs.compat.get_name(feature);
            if (name == feature_str) {
              ss << "feature already exists";
            } else {
              ss << "feature with differing name `" << name << "' exists";
              return -EEXIST;
            }
          } else {
            // 仅在编号空闲时插入兼容集合。
            cs.compat.insert(f);
            ss << "added compat feature " << f;
          }
        } else if (subop == "add_incompat") {
          // 不兼容集合也禁止借同一编号改写已有名称。
          if (cs.incompat.contains(feature)) {
            auto name = cs.incompat.get_name(feature);
            if (name == feature_str) {
              ss << "feature already exists";
            } else {
              ss << "feature with differing name `" << name << "' exists";
              return -EEXIST;
            }
          } else {
            // 将尚未登记的编号和描述加入不兼容集合。
            cs.incompat.insert(f);
            ss << "added incompat feature " << f;
          }
        } else ceph_assert(0);
      } else ceph_assert(0);

      // 将校验后的副本移入回调，替换目标 MDSMap 的整套兼容信息。
      auto modifyf = [cs = std::move(cs)](auto&& fs) {
        fs.get_mds_map().compat = cs;
      };

      // 即使增删已满足目标状态，仍调用修改入口刷新版本和修改时间。
      fsmap.modify_filesystem(fsp->get_fscid(), std::move(modifyf));
      return 0;
    }
};

// 管理客户端必须支持的特性位，独立于 MDS 自身的兼容集。
class RequiredClientFeaturesHandler : public FileSystemCommandHandler
{
  public:
    // 注册逐项调整客户端准入要求的命令。
    RequiredClientFeaturesHandler()
      : FileSystemCommandHandler("fs required_client_features")
    {
    }

    // 将名称或数字解析为位号，只修改调用方指定的一项要求。
    int handle(
	Monitor *mon,
	FSMap &fsmap,
	MonOpRequestRef op,
	const cmdmap_t& cmdmap,
	ostream &ss) override
    {
      string fs_name;
      // 未指定文件系统就不能选择客户端特性集合。
      if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
	ss << "Missing filesystem name";
	return -EINVAL;
      }
      // 先定位目标，缺失时无需继续解释特性参数。
      auto* fsp = fsmap.get_filesystem(fs_name);
      if (fsp == nullptr) {
	ss << "Not found: '" << fs_name << "'";
	return -ENOENT;
      }
      string subop;
      // 仅支持逐位添加或删除，不接受替换整个集合的操作。
      if (!cmd_getval(cmdmap, "subop", subop) ||
	  (subop != "add" && subop != "rm")) {
	ss << "Must either add or rm a feature; " << subop << " is not recognized";
	return -EINVAL;
      }
      string val;
      // 特性名称和数字编号共用一个非空字符串参数。
      if (!cmd_getval(cmdmap, "val", val) || val.empty()) {
	ss << "Missing feature id/name";
	return -EINVAL;
      }

      // 优先按已知的 CephFS 特性名称解析。
      int feature = cephfs_feature_from_name(val);
      if (feature < 0) {
	string err;
	// 名称未命中才尝试十进制编号，非整数字符串按未知名称拒绝。
	feature = strict_strtol(val.c_str(), 10, &err);
	if (err.length()) {
	  ss << "Invalid feature name: " << val;
	  return -EINVAL;
	}
	// 数字形式允许零号位，但不能超过已定义的最大位号。
	if (feature < 0 || feature > CEPHFS_FEATURE_MAX) {
	  ss << "Invalid feature id: " << feature;
	  return -EINVAL;
	}
      }

      if (subop == "add") {
	bool ret = false;
	// 回调用外部布尔值区分实际新增与重复请求，自身没有返回值。
	fsmap.modify_filesystem(
	    fsp->get_fscid(),
	    [feature, &ret](auto&& fs)
	{
	  // 已要求该位时跳过插入，外层修改入口仍会更新映射版本。
	  if (fs.get_mds_map().get_required_client_features().test(feature))
	    return;
	  // 增加该项要求并记录本次确实发生了变化。
	  fs.get_mds_map().add_required_client_feature(feature);
	  ret = true;
	});
	// 根据是否新增生成提示，两种结果都算成功。
	if (ret) {
	  ss << "added feature '" << cephfs_feature_name(feature) << "' to required_client_features";
	} else {
	  ss << "feature '" << cephfs_feature_name(feature) << "' is already set";
	}
      } else {
	bool ret = false;
	// 删除同样按文件系统编号修改，保留其他必需位。
	fsmap.modify_filesystem(
	    fsp->get_fscid(),
	    [feature, &ret](auto&& fs)
	{
          // 原本没有此要求时直接结束回调。
          if (!fs.get_mds_map().get_required_client_features().test(feature))
            return;
          // 删除已存在的位，并让回复区分首次删除与重复请求。
          fs.get_mds_map().remove_required_client_feature(feature);
          ret = true;
	});
	// 位是否原本存在只影响说明，不影响成功返回码。
	if (ret) {
	  ss << "removed feature '" << cephfs_feature_name(feature) << "' from required_client_features";
	} else {
	  ss << "feature '" << cephfs_feature_name(feature) << "' is already unset";
	}
      }
      return 0;
   }
};


// 将现有 RADOS 池登记为附加数据池，并同步其 CephFS 应用标签。
class AddDataPoolHandler : public FileSystemCommandHandler
{
  public:
  // 为添加数据池命令保留共享 Paxos，以检查外层批处理前提。
  explicit AddDataPoolHandler(Paxos *paxos)
    : FileSystemCommandHandler("fs add_data_pool"), m_paxos(paxos)
  {}

  // 核对池用途和目标后，依次准备池标签与数据池列表的变更。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    // 两份映射需要一起准备，要求上层已暂停 Paxos 发起新提案。
    ceph_assert(m_paxos->is_plugged());

    string poolname;
    // 保留池参数的原始字符串，允许按名称或数字编号指定。
    cmd_getval(cmdmap, "pool", poolname);

    string fs_name;
    // 缺少文件系统名时不能确定池标签的归属。
    if (!cmd_getval(cmdmap, "fs_name", fs_name)
        || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 优先匹配池名，因此纯数字名称也能优先于同值编号。
    int64_t poolid = mon->osdmon()->osdmap.lookup_pg_pool_name(poolname);
    if (poolid < 0) {
      string err;
      // 未命中名称才解析十进制编号，解析失败按找不到池回复。
      poolid = strict_strtol(poolname.c_str(), 10, &err);
      if (err.length()) {
	ss << "pool '" << poolname << "' does not exist";
	return -ENOENT;
      }
    }

    // 按附加池规则检查且不强制覆盖，已有归属标签可能在此先被拒绝。
    int r = _check_pool(mon->osdmon()->osdmap, poolid, POOL_DATA_EXTRA, false, &ss);
    if (r != 0) {
      return r;
    }

    // 再从待提交 FSMap 定位要扩展的数据池列表。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
        ss << "filesystem '" << fs_name << "' does not exist";
        return -ENOENT;
    }

    // no-op when the data_pool already on fs
    // 只有通过前面的池检查，已在列表中的编号才会走到重复成功分支。
    if (fsp->get_mds_map().is_data_pool(poolid)) {
      ss << "data pool " << poolid << " is already on fs " << fs_name;
      return 0;
    }

    // 写入应用标签前必须确认 OSDMonitor 可写。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 原请求在可写后重新分派，当前不向数据池列表追加编号。
      mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      return -EAGAIN;
    }
    // 将文件系统名称写入该池的 CephFS 数据归属键。
    mon->osdmon()->do_application_enable(poolid, APP_NAME_CEPHFS, "data",
					 fs_name, true);
    // 将池增量交给 OSDMonitor 提议，外层仍处于批处理阶段。
    mon->osdmon()->propose_pending();

    // 通过编号更新目标 MDSMap，让数据池列表带上本轮版本。
    fsmap.modify_filesystem(
        fsp->get_fscid(),
        [poolid](auto&&  fs)
    {
      // 追加附加池，保留列表首项作为默认数据池。
      fs.get_mds_map().add_data_pool(poolid);
    });

    ss << "added data pool " << poolid << " to fsmap";

    return 0;
  }

private:
  // 借用外层 Paxos 核对池标签与 FSMap 修改的批处理状态。
  Paxos *m_paxos;
};

// 指定未显式选择文件系统的旧客户端所使用的默认目标。
class SetDefaultHandler : public FileSystemCommandHandler
{
  public:
  // 注册连字符形式的标准命令名。
  SetDefaultHandler()
    : FileSystemCommandHandler("fs set-default")
  {}

  // 将目标名称解析成稳定编号并更新 FSMap 的默认选择。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    string fs_name;
    // 用命令给出的名称查找目标，缺失时保留原默认值。
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
        ss << "filesystem '" << fs_name << "' does not exist";
        return -ENOENT;
    }

    // 仅替换默认编号，不改变各文件系统的名称和数据池。
    fsmap.set_legacy_client_fscid(fsp->get_fscid());
    return 0;
  }
};

// 删除离线文件系统的映射记录并清理仍引用它的角色信息。
class RemoveFilesystemHandler : public FileSystemCommandHandler
{
  public:
  // 注册具有重复删除语义的文件系统移除命令。
  RemoveFilesystemHandler()
    : FileSystemCommandHandler("fs rm")
  {}

  // 先确认目标已离线并得到授权，再撤销默认引用和残留回放进程。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    /* We may need to blocklist ranks. */
    // 后续清理守护进程要求 OSDMonitor 可写，这一检查先于目标查找。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 可写后从头核对目标，重试期间目标可能已被其他请求删除。
      mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      return -EAGAIN;
    }

    // Check caller has correctly named the FS to delete
    // (redundant while there is only one FS, but command
    //  syntax should apply to multi-FS future)
    string fs_name;
    cmd_getval(cmdmap, "fs_name", fs_name);
    // 按名称定位删除对象，条目已不存在时无需再次确认就返回成功。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
        // Consider absence success to make deletes idempotent
        ss << "filesystem '" << fs_name << "' does not exist";
        return 0;
    }

    // Check that no MDS daemons are active
    // 在线角色必须先退出，不能直接丢弃正在服务的映射。
    if (fsp->get_mds_map().get_num_up_mds() > 0) {
      ss << "all MDS daemons must be inactive/failed before removing filesystem. See `ceph fs fail`.";
      return -EINVAL;
    }

    // Check for confirmation flag
    bool sure = false;
    // 现存文件系统必须显式确认，未确认时尚未解除任何引用。
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);
    if (!sure) {
      ss << "this is a DESTRUCTIVE operation and will make data in your filesystem permanently" \
            " inaccessible.  Add --yes-i-really-mean-it if you are sure you wish to continue.";
      return -EPERM;
    }

    // 删除默认目标时清空旧客户端选择，不自动改指其他文件系统。
    if (fsmap.get_legacy_client_fscid() == fsp->get_fscid()) {
      fsmap.set_legacy_client_fscid(FS_CLUSTER_ID_NONE);
    }

    vector<mds_gid_t> to_fail;
    // There may be standby_replay daemons left here
    // 先保存残留进程的编号，随后逐个删除会修改当前遍历的表。
    for (const auto &i : fsp->get_mds_map().get_mds_info()) {
      // 在线角色数已为零，此处要求剩余进程全是备用回放进程。
      ceph_assert(i.second.state == MDSMap::STATE_STANDBY_REPLAY);
      to_fail.push_back(i.first);
    }

    // 逐个清理回放进程的角色、心跳和健康记录。
    for (const auto &gid : to_fail) {
      // Standby replays don't write, so it isn't important to
      // wait for an osdmap propose here: ignore return value.
      mon->mdsmon()->fail_mds_gid(fsmap, gid);
    }
    // 是否请求 OSDMap 提议只看清理列表，不能据此推断存在封禁。
    if (!to_fail.empty()) {
      mon->osdmon()->propose_pending(); /* maybe new blocklists */
    }

    // 删除条目并清除其他进程指向该编号的加入偏好，底层池仍保留。
    fsmap.erase_filesystem(fsp->get_fscid());

    ss << "If there are active snapshot schedules associated with this "
       << "file-system, you might see EIO errors in the mgr logs or at the "
       << "snap-schedule command-line due to the missing file-system. "
       << "However, these errors are transient and will get auto-resolved.";

    return 0;
  }
};

// 为灾难恢复重建已有文件系统的角色状态。
class ResetFilesystemHandler : public FileSystemCommandHandler
{
  public:
  // 注册保留文件系统身份的重置命令。
  ResetFilesystemHandler()
    : FileSystemCommandHandler("fs reset")
  {}

  // 仅在没有在线角色且调用方明确确认时重建映射。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    string fs_name;
    // 必须能按名称找到原条目，才能继承编号、名称和池配置。
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
        ss << "filesystem '" << fs_name << "' does not exist";
        // Unlike fs rm, we consider this case an error
        return -ENOENT;
    }

    // Check that no MDS daemons are active
    // 仍有角色在线时拒绝替换其正在使用的 MDSMap。
    if (fsp->get_mds_map().get_num_up_mds() > 0) {
      ss << "all MDS daemons must be inactive before resetting filesystem: set the cluster_down flag"
            " and use `ceph mds fail` to make this so";
      return -EINVAL;
    }

    // Check for confirmation flag
    bool sure = false;
    // 未明确确认灾难恢复操作时保留原有角色集合。
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);
    if (!sure) {
      ss << "this is a potentially destructive operation, only for use by experts in disaster recovery.  "
        "Add --yes-i-really-mean-it if you are sure you wish to continue.";
      return -EPERM;
    }

    // 保留原编号和池，将零号角色标为已存在但失败，其余历史角色记为已停止。
    fsmap.reset_filesystem(fsp->get_fscid());

    return 0;
  }
};

// 在保留文件系统编号的同时更新名称和池上的 CephFS 归属。
class RenameFilesystemHandler : public FileSystemCommandHandler
{
  public:
  // 注册改名命令并借用外层 Paxos 检查批处理状态。
  explicit RenameFilesystemHandler(Paxos *paxos)
    : FileSystemCommandHandler("fs rename"), m_paxos(paxos)
  {
  }

  // 识别可能已完成的重试，确认离线和会话限制后再改写两类映射。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    // 改名涉及多个池和一份 MDSMap，要求调用方已进入批处理。
    ceph_assert(m_paxos->is_plugged());

    string fs_name;
    // 先按原名获取待改对象，后续以它的编号定位写入。
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);

    string new_fs_name;
    // 在同一份待提交映射中检查目标名，区分重试和名称冲突。
    cmd_getval(cmdmap, "new_fs_name", new_fs_name);
    auto* new_fsp = fsmap.get_filesystem(new_fs_name);

    if (fsp == nullptr) {
        // 原名消失且新名存在时推定可能已经改名，不再重复修改标签。
        if (new_fsp) {
          // make 'fs rename' idempotent
	  ss << "File system may already have been renamed. Desired file system '"
	     << new_fs_name << "' exists.";
	  return 0;
	} else {
	  // 两个名称均不存在时无法确认目标，按原文件系统缺失回复。
	  ss << "File system '" << fs_name << "' does not exist";
	  return -ENOENT;
	}
    }

    // 原对象仍存在时，新名称必须空闲。
    if (new_fsp) {
      ss << "Desired file system name '" << new_fs_name << "' already in use";
      return -EINVAL;
    }

    // 镜像仍启用时拒绝改名，此处不会替用户变更镜像关系。
    if (fsp->get_mirror_info().mirrored) {
      ss << "Mirroring is enabled on file system '"<< fs_name << "'. Disable mirroring on the "
        "file system after ensuring it's OK to do so, and then retry to rename.";
      return -EPERM;
    }

    // Check for confirmation flag
    bool sure = false;
    // 名称变更可能要求客户端重新授权，须显式确认。
    cmd_getval(cmdmap, "yes_i_really_mean_it", sure);
    if (!sure) {
      ss << "this is a potentially disruptive operation, clients' cephx credentials need reauthorized "
        "to access the file system and its pools with the new name. "
        "Add --yes-i-really-mean-it if you are sure you wish to continue.";
      return -EPERM;
    }

    // 在更新池标签前等待 OSDMonitor 可写。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 重试重新解析两个名称，避免沿用等待前的对象指针。
      mon->osdmon()->wait_for_writeable(op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      return -EAGAIN;
    }

    // Check that no MDS daemons is up for this CephFS.
    // 以在线角色数判定是否离线，单独禁止新角色加入不足以通过。
    if (fsp->get_mds_map().get_num_up_mds() > 0) {
      ss << "CephFS '" << fs_name << "' is not offline. Before renaming "
	 << "a CephFS, it must be marked as down. See `ceph fs fail`.";
      return -EPERM;
    }

    // Check that refuse_client_session is set.
    // 还须拒绝客户端新会话，离线本身不能代替这个标志。
    if (!fsp->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
      ss << "CephFS '" << fs_name << "' doesn't refuse clients. Before "
	 << "renaming a CephFS, flag 'refuse_client_session' must be set. "
	 << "See `ceph fs set`.";
      return -EPERM;
    }

    // 遍历默认和附加数据池，把每个 data 标签改成新名称。
    for (const auto p : fsp->get_mds_map().get_data_pools()) {
      mon->osdmon()->do_application_enable(p, APP_NAME_CEPHFS, "data",
					   new_fs_name, true);
    }

    // 元数据池的归属使用 metadata 键，需要单独覆盖。
    mon->osdmon()->do_application_enable(
      fsp->get_mds_map().get_metadata_pool(), APP_NAME_CEPHFS, "metadata",
      new_fs_name, true);
    // 所有池标签准备完毕后统一提议 OSDMap 增量。
    mon->osdmon()->propose_pending();

    auto f = [new_fs_name](auto&& fs) {
                    // 将新名称写入文件系统自己的 MDSMap，保留原有池编号。
                    fs.get_mds_map().set_fs_name(new_fs_name);
             };
    // 仍按原编号修改，文件系统改名不迁移客户端的名称授权。
    fsmap.modify_filesystem(fsp->get_fscid(), std::move(f));

    ss << "File system is renamed. cephx credentials authorized to "
          "old file system name need to be reauthorized to new file "
          "system name.";

    return 0;
  }

private:
  // 只借用共享 Paxos 判断改名时是否处于批处理阶段。
  Paxos *m_paxos;
};

// 交换两套文件系统的名称，可选地连同文件系统编号一起交换。
class SwapFilesystemHandler : public FileSystemCommandHandler
{
  public:
  // 将交换命令与外层用于合并映射变更的 Paxos 关联。
  explicit SwapFilesystemHandler(Paxos *paxos)
    : FileSystemCommandHandler("fs swap"), m_paxos(paxos)
  {
  }

  // 核对两组名称和编号及双方离线条件，再更新池归属和文件系统身份。
  int handle(Monitor *mon, FSMap& fsmap, MonOpRequestRef op,
	     const cmdmap_t& cmdmap, std::ostream &ss) override
  {
    // 要求交换两侧的池变更都在同一轮批处理内准备。
    ceph_assert(m_paxos->is_plugged());

    // Check for confirmation flag
    bool confirmation_flag = false;
    // 交换可能影响按名称授权的客户端，缺少确认时不进入交换流程。
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirmation_flag);
    if (!confirmation_flag) {
      ss << "This is a potentially disruptive operation, client\'s cephx "
	"credentials may need to be reauthorized to access the file systems "
	"and its pools. Add --yes-i-really-mean-it if you are sure you wish "
	"to continue.";
      return -EPERM;
    }

    string fs1_name, fs2_name;
    // 两个预期编号分别初始化为无目标，供后面与实际编号核对。
    int64_t fs1_id = FS_CLUSTER_ID_NONE;
    int64_t fs2_id = FS_CLUSTER_ID_NONE;
    string swap_fscids_flag;
    // 两端各自使用独立的名称参数，不能从通用的 fs_name 字段取值。
    cmd_getval(cmdmap, "fs1_name", fs1_name);
    cmd_getval(cmdmap, "fs2_name", fs2_name);
    // 请求中的编号描述调用方预期的交换前对应关系。
    cmd_getval(cmdmap, "fs1_id", fs1_id);
    cmd_getval(cmdmap, "fs2_id", fs2_id);
    // 可选参数按字符串读取，只有精确匹配 yes 才交换编号。
    cmd_getval(cmdmap, "swap_fscids", swap_fscids_flag);
    // 先按名称分别定位两端，再用编号识别过期请求。
    auto fs1p = fsmap.get_filesystem(fs1_name);
    auto fs2p = fsmap.get_filesystem(fs2_name);

    // Check that CephFSs exists for both given names.
    // 任意一端缺失都不能交换，按缺失的一侧或双方分别报告。
    if (fs1p == nullptr || fs2p == nullptr) {
      if (fs1p == nullptr && fs2p != nullptr) {
	ss << "File system '" << fs1_name << "' doesn\'t exist on this "
	      "Ceph cluster.";
	return -ENOENT;
      } else if (fs1p != nullptr && fs2p == nullptr) {
	ss << "File system '" << fs2_name << "' doesn\'t exist on this "
	      "Ceph cluster.";
	return -ENOENT;
      } else {
	ss << "Neither file system '" << fs1_name << "' nor file "
	      "system '" << fs2_name << "' exists on this Ceph cluster.";
	return -ENOENT;
      }
    }

    // Check that FSCID provided for both CephFSs is correct.
    // 比较两组名称与编号，避免在目标已经变化后盲目再次交换。
    if (fs1_id != fs1p->get_fscid() || fs2_id != fs2p->get_fscid()) {
      // 仅一侧不一致时指出对应的错误编号，拒绝部分匹配。
      if (fs1_id != fs1p->get_fscid() && fs2_id == fs2p->get_fscid()) {
	ss << "FSCID provided for '" << fs1_name << "' is incorrect.";
	return -EINVAL;
      } else if (fs1_id == fs1p->get_fscid() && fs2_id != fs2p->get_fscid()) {
	ss << "FSCID provided for '" << fs2_name << "' is incorrect.";
	return -EINVAL;
      } else if (fs1_id != fs1p->get_fscid() && fs2_id != fs2p->get_fscid()) {
	// 两个编号恰好交叉匹配时视作可能已执行，直接成功以免换回。
	if (fs1_id == fs2p->get_fscid() && fs2_id == fs1p->get_fscid()) {
	  ss << "FSCIDs provided in command arguments are swapped; perhaps "
	     << "`ceph fs swap` has been run before.";
	  return 0;
	} else {
	// 两边都不符且并非交叉对应时，不能认作成功重试。
	ss << "FSCIDs provided for both the CephFSs is incorrect.";
	return -EINVAL;
	}
      }
    }

    // Check that CephFS mirroring for both CephFSs is disabled.
    // 任意一侧启用镜像都阻止交换，错误说明列出需关闭镜像的一方或双方。
    if (fs1p->get_mirror_info().mirrored || fs2p->get_mirror_info().mirrored) {
      if (fs1p->get_mirror_info().mirrored &&
	  !fs2p->get_mirror_info().mirrored) {
	ss << "Mirroring is enabled on file system '"<< fs1_name << "'. "
	   << "Disable mirroring on the file system after ensuring it's OK "
	   << "to do so, and then re-try swapping.";
	return -EPERM;
      } else if (!fs1p->get_mirror_info().mirrored &&
		 fs2p->get_mirror_info().mirrored) {
	ss << "Mirroring is enabled on file system '"<< fs2_name << "'. "
	   << "Disable mirroring on the file system after ensuring it's OK "
	   << "to do so, and then re-try swapping.";
	return -EPERM;
      } else {
	ss << "Mirroring is enabled on file systems '" << fs1_name << "' "
	   << "and '" << fs2_name << "'. Disable mirroring on both the "
	   << "file systems after ensuring it's OK to do so, and then re-try "
	   << "swapping.";
	return -EPERM;
      }
    }

    // 要写入两边池的应用标签，先确保 OSDMonitor 接受更新。
    if (!mon->osdmon()->is_writeable()) {
      // not allowed to write yet, so retry when we can
      // 等待结束后重新分派原请求，再次检查两组名称和编号。
      mon->osdmon()->wait_for_writeable(
	op, new PaxosService::C_RetryMessage(mon->mdsmon(), op));
      return -EAGAIN;
    }

    // Check that both CephFS have been marked as down, IOW has no MDS
    // associated with it.
    // 双方的在线角色数都必须为零，分别指出仍在线的一端或两端。
    if (fs1p->get_mds_map().get_num_up_mds() > 0 ||
        fs2p->get_mds_map().get_num_up_mds() > 0) {
      if (fs1p->get_mds_map().get_num_up_mds() > 0 &&
          fs2p->get_mds_map().get_num_up_mds() == 0) {
	ss << "CephFS '" << fs1_name << "' is not offline. Before swapping "
	   << "CephFS names, both CephFSs should be marked as failed. See "
	   << "`ceph fs fail`.";
	return -EPERM;
      } else if (fs1p->get_mds_map().get_num_up_mds() == 0 &&
		 fs2p->get_mds_map().get_num_up_mds() > 0) {
	ss << "CephFS '" << fs2_name << "' is not offline. Before swapping "
	   << "CephFS names, both CephFSs should be marked as failed. See "
	   << "`ceph fs fail`.";
	return -EPERM;
      } else {
	ss << "CephFSs '" << fs1_name << "' and '" << fs2_name << "' "
	   << "are not offline. Before swapping CephFS names, both CephFSs "
	   << "should be marked as failed. See `ceph fs fail`.";
	return -EPERM;
      }
    }

    // Check that refuse_client_session is set.
    // 两端都要独立拒绝新会话，不能用一侧的标志代替另一侧。
    if (!fs1p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION) ||
	!fs2p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
      // 按缺少标志的组合报告需要调整的目标，拒绝时尚未改动任何池。
      if (!fs1p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION) &&
          fs2p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
	ss << "CephFS '" << fs1_name << "' doesn't refuse clients. Before "
	   << "swapping CephFS names, flag 'refuse_client_session' must be "
	    << "set. See `ceph fs set`.";
	return -EPERM;
      } else if (
          fs1p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION) &&
	  !fs2p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
	ss << "CephFS '" << fs2_name << "' doesn't refuse clients. Before "
	   << "swapping CephFS names, flag 'refuse_client_session' must be "
	    << "set. See `ceph fs set`.";
	return -EPERM;
      } else if (
          !fs1p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION) &&
	  !fs2p->get_mds_map().test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION)) {
	ss << "CephFSs '" << fs1_name << "' and '" << fs2_name << "' do not "
	   << "refuse clients. Before swapping CephFS names, flag "
	   << "'refuse_client_session' must be set. See `ceph fs set`.";
	return -EPERM;
      }
    }

    // Finally, the swap begins.
    // Swap CephFS names on OSD pool application tag
    // 第一套文件系统的所有数据池将随它使用第二个名称。
    for (const auto p : fs1p->get_mds_map().get_data_pools()) {
      mon->osdmon()->do_application_enable(p, APP_NAME_CEPHFS, "data",
					   fs2_name, true);
    }
    // 第一套的元数据池也必须指向第二个名称。
    mon->osdmon()->do_application_enable(
      fs1p->get_mds_map().get_metadata_pool(), APP_NAME_CEPHFS, "metadata",
      fs2_name, true);

    // 反向改写第二套的默认及附加数据池，池本身保持不动。
    for (const auto p : fs2p->get_mds_map().get_data_pools()) {
      mon->osdmon()->do_application_enable(p, APP_NAME_CEPHFS, "data",
					   fs1_name, true);
    }
    // 第二套的元数据归属同步改为第一个名称。
    mon->osdmon()->do_application_enable(
      fs2p->get_mds_map().get_metadata_pool(), APP_NAME_CEPHFS, "metadata",
      fs1_name, true);
    // 汇集双方池标签后只请求一次 OSDMap 提议。
    mon->osdmon()->propose_pending();

    // Now swap CephFS names and, optionally, FSCIDs.
    // 先保存对方名称，按原编号改写第一份 MDSMap。
    auto renamefunc1 = [fs2_name](auto&& fs) {
      fs.get_mds_map().set_fs_name(fs2_name);
    };
    // 此时两个条目会短暂同名，下一步仍须按编号定位。
    fsmap.modify_filesystem(fs1_id, std::move(renamefunc1));
    auto renamefunc2 = [fs1_name](auto&& fs) {
      fs.get_mds_map().set_fs_name(fs1_name);
    };
    // 用原先保存的第一个名称完成反向改名。
    fsmap.modify_filesystem(fs2_id, std::move(renamefunc2));

    // 仅交换名称时，原编号仍跟随原来的池集合。
    if (swap_fscids_flag == "yes") {
      // 再交换条目和内部编号后，名称与编号的配对恢复原样，所指池集合已互换。
      fsmap.swap_fscids(fs1_id, fs2_id);
    }

    ss << "File system names ";
    // 回复按实际执行的分支说明是否也交换了编号。
    if (swap_fscids_flag == "yes") {
      ss << "and FSCIDs ";
    }
    ss << " have been swapped; cephx credentials may need an upgrade.";

    return 0;
  }

private:
  // 借用共享 Paxos 检查双方池标签更新的批处理前提。
  Paxos *m_paxos;
};

// 从文件系统的数据池列表中解除附加池关联，保留底层池。
class RemoveDataPoolHandler : public FileSystemCommandHandler
{
  public:
  // 注册移除数据池关联的命令。
  RemoveDataPoolHandler()
    : FileSystemCommandHandler("fs rm_data_pool")
  {}

  // 解析池编号并保护默认池，将重复移除转换为成功。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    string poolname;
    // 保留池参数的原始文本，供名称和编号两种解析路径使用。
    cmd_getval(cmdmap, "pool", poolname);

    string fs_name;
    // 缺少目标名称时不能确定要修改哪份数据池列表。
    if (!cmd_getval(cmdmap, "fs_name", fs_name)
        || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 先按池名查询 OSDMap，命中时使用名称对应的编号。
    int64_t poolid = mon->osdmon()->osdmap.lookup_pg_pool_name(poolname);
    if (poolid < 0) {
      string err;
      // 名称未命中时接受十进制编号，无需在 OSDMap 中再次查到该池。
      poolid = strict_strtol(poolname.c_str(), 10, &err);
      // 无法解析为编号的未知名称按池不存在回复。
      if (err.length()) {
	ss << "pool '" << poolname << "' does not exist";
        return -ENOENT;
      } else if (poolid < 0) {
        // 能解析但为负的编号属于非法参数。
        ss << "invalid pool id '" << poolid << "'";
        return -EINVAL;
      }
    }

    ceph_assert(poolid >= 0);  // Checked by parsing code above

    // 查找持有数据池列表的文件系统，目标缺失时返回错误。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
        ss << "filesystem '" << fs_name << "' does not exist";
        return -ENOENT;
    }

    // 列表首项承担默认数据布局，禁止通过本命令移除。
    if (fsp->get_mds_map().get_first_data_pool() == poolid) {
      ss << "cannot remove default data pool";
      return -EINVAL;
    }

    int r = 0;
    // 用外部变量接收删除结果，回调本身没有返回值，修改入口仍会刷新版本。
    fsmap.modify_filesystem(fsp->get_fscid(),
        [&r, poolid](auto&& fs)
    {
      // 只从 MDSMap 移除编号，此处没有撤销 OSDMap 的应用标签。
      r = fs.get_mds_map().remove_data_pool(poolid);
    });
    // 仅将池编号已不在列表这一种缺失视为成功。
    if (r == -ENOENT) {
      // It was already removed, succeed in silence
      return 0;
    } else if (r == 0) {
      // We removed it, succeed
      // 实际删除时才在回复中说明移除了哪个池。
      ss << "removed data pool " << poolid << " from fsmap";
      return 0;
    } else {
      // Unexpected error, bubble up
      // 保留底层其他失败的错误码。
      return r;
    }
  }
};

// 用不同的命令前缀复用同一处理器的参数和执行语义。
/**
 * For commands with an alternative prefix
 */
template<typename T>
class AliasHandler : public T
{
  // 保存别名字符串，保证匹配时返回的引用仍有效。
  string alias_prefix;

  public:
  // 先构造原处理器，再单独记录替代名称。
  explicit AliasHandler(const string &new_prefix)
    : T()
  {
    alias_prefix = new_prefix;
  }

  // 分派时用别名参与匹配，原处理器的标准名称保持不变。
  string const &get_prefix() const override {return alias_prefix;}

  // 将待提交映射、请求和回复流原样交给标准命令。
  int handle(
      Monitor *mon,
      FSMap& fsmap,
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      ostream &ss) override
  {
    // 限定基类调用，避免再次进入别名转发。
    return T::handle(mon, fsmap, op, cmdmap, ss);
  }
};

// 在文件系统映射中开启镜像功能。
class MirrorHandlerEnable : public FileSystemCommandHandler
{
public:
  // 注册镜像启用命令。
  MirrorHandlerEnable()
    : FileSystemCommandHandler("fs mirror enable")
  {}

  // 按名称定位目标，只有尚未启用时才更新镜像状态。
  int handle(Monitor *mon,
             FSMap &fsmap, MonOpRequestRef op,
             const cmdmap_t& cmdmap, ostream &ss) override {
    string fs_name;
    // 名称缺失或为空属于参数错误。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 提供了名称但映射中没有目标时返回不存在。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "Filesystem '" << fs_name << "' not found";
      return -ENOENT;
    }

    // 重复开启直接成功，保留原来的对端集合。
    if (fsp->get_mirror_info().is_mirrored()) {
      return 0;
    }

    auto f = [](auto&& fs) {
      // 这里只启用镜像标志，远端信息由添加对端命令另行配置。
      fs.get_mirror_info().enable_mirroring();
    };
    // 通过文件系统修改入口把镜像开关纳入待提交版本。
    fsmap.modify_filesystem(fsp->get_fscid(), std::move(f));

    return 0;
  }
};

// 关闭文件系统镜像并清除其对端配置。
class MirrorHandlerDisable : public FileSystemCommandHandler
{
public:
  // 注册镜像停用命令。
  MirrorHandlerDisable()
    : FileSystemCommandHandler("fs mirror disable")
  {}

  // 在目标仍启用镜像时执行一次关闭操作。
  int handle(Monitor *mon,
             FSMap &fsmap, MonOpRequestRef op,
             const cmdmap_t& cmdmap, ostream &ss) override {
    string fs_name;
    // 必须指定要停用镜像的文件系统。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 目标条目不存在时无法读取其镜像状态。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "Filesystem '" << fs_name << "' not found";
      return -ENOENT;
    }

    // 已经关闭的目标直接成功，不再调用修改入口。
    if (!fsp->get_mirror_info().is_mirrored()) {
      return 0;
    }

    auto f = [](auto&& fs) {
      // 关闭接口同时清空对端集合，重新启用不会自动恢复它们。
      fs.get_mirror_info().disable_mirroring();
    };
    // 将对端清理和开关变化记在同一份文件系统更新中。
    fsmap.modify_filesystem(fsp->get_fscid(), std::move(f));

    return 0;
  }
};

// 为启用镜像的文件系统登记远端集群和文件系统。
class MirrorHandlerAddPeer : public FileSystemCommandHandler
{
public:
  // 注册向镜像配置添加对端的命令。
  MirrorHandlerAddPeer()
    : FileSystemCommandHandler("fs mirror peer_add")
  {}

  // 将远端描述拆为客户端和集群两部分，缺少分隔符时返回空结果。
  boost::optional<pair<string, string>>
  extract_remote_cluster_conf(const string &spec) {
    // 只查找第一个分隔符，后续同类字符会留在集群部分。
    auto pos = spec.find("@");
    if (pos == string_view::npos) {
      return boost::optional<pair<string, string>>();
    }

    // 分别截取两侧文本，此处没有额外检查任一侧是否为空。
    auto client = spec.substr(0, pos);
    auto cluster = spec.substr(pos+1);

    return make_pair(client, cluster);
  }

  // 按唯一标识和远端信息两次去重，格式错误才返回失败。
  bool peer_add(FSMap &fsmap, const Filesystem& fs,
                const cmdmap_t &cmdmap, ostream &ss) {
    string peer_uuid;
    string remote_spec;
    string remote_fs_name;
    // 唯一标识用于后续移除，另外两个参数共同描述远端目标。
    cmd_getval(cmdmap, "uuid", peer_uuid);
    cmd_getval(cmdmap, "remote_cluster_spec", remote_spec);
    cmd_getval(cmdmap, "remote_fs_name", remote_fs_name);

    // verify (and extract) remote cluster specification
    // 先解析远端描述，即使标识已登记也不能跳过格式检查。
    auto remote_conf = extract_remote_cluster_conf(remote_spec);
    if (!remote_conf) {
      ss << "invalid remote cluster spec -- should be <client>@<cluster>";
      // 解析失败由上层转换为参数错误，镜像配置保持原样。
      return false;
    }

    // 相同标识直接按已有对端成功返回，不覆盖旧的远端信息。
    if (fs.get_mirror_info().has_peer(peer_uuid)) {
      ss << "peer already exists";
      return true;
    }
    // 即使标识不同，客户端、集群和远端文件系统都相同也无需再加。
    if (fs.get_mirror_info().has_peer((*remote_conf).first, (*remote_conf).second,
                                 remote_fs_name)) {
      ss << "peer already exists";
      return true;
    }

    auto f = [peer_uuid, remote_conf, remote_fs_name](auto&& fs) {
               // 将标识和解析出的三项远端信息组合成对端记录。
               fs.get_mirror_info().peer_add(peer_uuid, (*remote_conf).first,
                                        (*remote_conf).second, remote_fs_name);
             };
    // 按本地文件系统编号登记记录，此处不发起远端连接。
    fsmap.modify_filesystem(fs.get_fscid(), std::move(f));
    return true;
  }

  // 验证本地镜像已开启，再把添加结果转换为命令返回码。
  int handle(Monitor *mon,
             FSMap &fsmap, MonOpRequestRef op,
             const cmdmap_t& cmdmap, ostream &ss) override {
    string fs_name;
    // 本地文件系统名称必须非空，与远端文件系统参数分开解析。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 先定位本地镜像配置，目标不存在时拒绝登记。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "Filesystem '" << fs_name << "' not found";
      return -ENOENT;
    }

    // 未开启镜像不能借添加对端隐式启用。
    if (!fsp->get_mirror_info().is_mirrored()) {
      ss << "Mirroring not enabled for filesystem '" << fs_name << "'";
      return -EINVAL;
    }

    // 调用去重和写入逻辑，重复对端与实际新增均视为成功。
    auto res = peer_add(fsmap, *fsp, cmdmap, ss);
    if (!res) {
      // 将远端描述解析失败作为参数错误交给分派方。
      return -EINVAL;
    }

    return 0;
  }
};

// 按唯一标识解除本地文件系统与一个镜像对端的关联。
class MirrorHandlerRemovePeer : public FileSystemCommandHandler
{
public:
  // 注册删除镜像对端的命令。
  MirrorHandlerRemovePeer()
    : FileSystemCommandHandler("fs mirror peer_remove")
  {}

  // 仅在标识存在时修改对端集合，重复删除也返回成功。
  bool peer_remove(FSMap &fsmap, const Filesystem& fs,
                   const cmdmap_t &cmdmap, ostream &ss) {
    string peer_uuid;
    // 取出添加对端时登记的唯一标识，无需重新解析远端描述。
    cmd_getval(cmdmap, "uuid", peer_uuid);

    // 未找到时保留提示，但返回真表示期望的缺失状态已满足。
    if (!fs.get_mirror_info().has_peer(peer_uuid)) {
      ss << "cannot find peer with uuid: " << peer_uuid;
      return true;
    }

    auto f = [peer_uuid](auto&& fs) {
               // 从镜像配置中移除指定标识，其他对端和镜像开关保持不变。
               fs.get_mirror_info().peer_remove(peer_uuid);
             };
    // 通过文件系统编号写回对端集合的修改。
    fsmap.modify_filesystem(fs.get_fscid(), std::move(f));
    return true;
  }

  // 先验证本地目标与镜像状态，再处理可重复的对端移除。
  int handle(Monitor *mon,
             FSMap &fsmap, MonOpRequestRef op,
             const cmdmap_t& cmdmap, ostream &ss) override {
    string fs_name;
    // 未给出目标名称时无法确定对端标识所属的集合。
    if (!cmd_getval(cmdmap, "fs_name", fs_name) || fs_name.empty()) {
      ss << "Missing filesystem name";
      return -EINVAL;
    }

    // 文件系统本身不存在仍是错误，只有对端缺失可视为成功。
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "Filesystem '" << fs_name << "' not found";
      return -ENOENT;
    }

    // 即使对端已不存在，也要求本地文件系统仍开启镜像。
    if (!fsp->get_mirror_info().is_mirrored()) {
      ss << "Mirroring not enabled for filesystem '" << fs_name << "'";
      return -EINVAL;
    }

    // 现有移除实现对已删除和刚删除均返回真。
    auto res = peer_remove(fsmap, *fsp, cmdmap, ss);
    if (!res) {
      // 若移除接口报告失败，调用方将其转换为参数错误。
      return -EINVAL;
    }

    return 0;
  }
};

// 创建供 MDSMonitor 顺序匹配的命令处理器列表。
list<std::shared_ptr<FileSystemCommandHandler> >
FileSystemCommandHandler::load(Paxos *paxos)
{
  list<std::shared_ptr<FileSystemCommandHandler> > handlers;

  // 先登记单项设置、整套故障处理和全局开关等映射命令。
  handlers.push_back(std::make_shared<SetHandler>());
  handlers.push_back(std::make_shared<FailHandler>());
  handlers.push_back(std::make_shared<FlagSetHandler>());
  // 分别登记 MDS 兼容集与客户端必需特性，二者操作不同字段。
  handlers.push_back(std::make_shared<CompatSetHandler>());
  handlers.push_back(std::make_shared<RequiredClientFeaturesHandler>());
  // 添加池需写 OSDMap 标签，解除关联只修改文件系统的数据池列表。
  handlers.push_back(std::make_shared<AddDataPoolHandler>(paxos));
  handlers.push_back(std::make_shared<RemoveDataPoolHandler>());
  // 创建命令借用 Paxos 协调新条目与池初始化。
  handlers.push_back(std::make_shared<FsNewHandler>(paxos));
  // 删除与重置分别负责移除条目和保留身份重建角色。
  handlers.push_back(std::make_shared<RemoveFilesystemHandler>());
  handlers.push_back(std::make_shared<ResetFilesystemHandler>());
  // 改名和交换都需要协调文件系统名称与池应用标签。
  handlers.push_back(std::make_shared<RenameFilesystemHandler>(paxos));
  handlers.push_back(std::make_shared<SwapFilesystemHandler>(paxos));

  // 默认文件系统命令同时支持连字符和下划线拼写。
  handlers.push_back(std::make_shared<SetDefaultHandler>());
  handlers.push_back(std::make_shared<AliasHandler<SetDefaultHandler> >(
        "fs set_default"));
  // 镜像开关和对端增删各自匹配独立前缀。
  handlers.push_back(std::make_shared<MirrorHandlerEnable>());
  handlers.push_back(std::make_shared<MirrorHandlerDisable>());
  handlers.push_back(std::make_shared<MirrorHandlerAddPeer>());
  handlers.push_back(std::make_shared<MirrorHandlerRemovePeer>());

  // 返回共享指针列表，由监视器持有并在后续请求间复用。
  return handlers;
}

// 按用途判断池是否可供 CephFS 使用，区分不可绕过的限制和可确认的风险。
int FileSystemCommandHandler::_check_pool(
    OSDMap &osd_map,
    const int64_t pool_id,
    int type,
    bool force,
    ostream *ss,
    bool allow_overlay) const
{
  // 失败或警告都要写入调用方的说明流，因此必须提供有效指针。
  ceph_assert(ss != NULL);

  // 按编号核对当前池表，拒绝仅能解析为数字却不存在的池。
  const pg_pool_t *pool = osd_map.get_pg_pool(pool_id);
  if (!pool) {
    *ss << "pool id '" << pool_id << "' does not exist";
    return -ENOENT;
  }

  // 已有监视器管理的快照时不能接入，强制或复用许可均不放宽此项。
  if (pool->has_snaps()) {
    *ss << "pool(" << pool_id <<") already has mon-managed snaps; "
	   "can't attach pool to fs";
    return -EOPNOTSUPP;
  }

  // 池名用于解释冲突，应用元数据用于辨认已有用途。
  const string& pool_name = osd_map.get_pool_name(pool_id);
  auto app_map = pool->application_metadata;

  // 一般请求需核对现有应用归属，强制或危险复用许可只跳过这一轮检查。
  if (!allow_overlay && !force && !app_map.empty()) {
    // 先查 CephFS 应用项，区分已有文件系统归属和其他应用占用。
    auto app = app_map.find(APP_NAME_CEPHFS);
    if (app != app_map.end()) {
      auto& [app_name, app_metadata] = *app;
      // 优先找数据池标签，缺失时再找元数据池标签。
      auto itr = app_metadata.find("data");
      if (itr == app_metadata.end()) {
	itr = app_metadata.find("metadata");
      }
      // 任一用途键存在就报告占用者，仅有空的 CephFS 应用项不会在这里被拒绝。
      if (itr != app_metadata.end()) {
        auto& [type, filesystem] = *itr;
        *ss << "RADOS pool '" << pool_name << "' is already used by filesystem '"
            << filesystem << "' as a '" << type << "' pool for application '"
            << app_name << "'";
        return -EINVAL;
      }
    } else {
      // 已登记应用却没有 CephFS 项时，普通请求不能接管。
      *ss << "RADOS pool '" << pool_name
          << "' has another non-CephFS application enabled.";
      return -EINVAL;
    }
  }

  // 纠删码池的准入条件同时取决于池用途和覆盖写支持。
  if (pool->is_erasure()) {
    // 元数据池不能使用纠删码，强制参数也无效。
    if (type == POOL_METADATA) {
      *ss << "pool '" << pool_name << "' (id '" << pool_id << "')"
         << " is an erasure-coded pool.  Use of erasure-coded pools"
         << " for CephFS metadata is not permitted";
      return -EINVAL;
    } else if (type == POOL_DATA_DEFAULT && !force) {
      // 默认数据池额外要求强制确认，附加数据池跳过这一项。
      *ss << "pool '" << pool_name << "' (id '" << pool_id << "')"
             " is an erasure-coded pool."
             " Use of an EC pool for the default data pool is discouraged;"
             " see the online CephFS documentation for more information."
             " Use --force to override.";
      return -EINVAL;
    } else if (!pool->allows_ecoverwrites()) {
      // non-overwriteable EC pools are only acceptable with a cache tier overlay
      // 不支持直接覆盖写时，必须有分层配置且读写层都存在。
      if (!pool->has_tiers() || !pool->has_read_tier() || !pool->has_write_tier()) {
        *ss << "pool '" << pool_name << "' (id '" << pool_id << "')"
            << " is an erasure-coded pool, with no overwrite support";
        return -EINVAL;
      }

      // That cache tier overlay must be writeback, not readonly (it's the
      // write operations like modify+truncate we care about support for)
      // 按写层编号查实际缓存模式，单有层编号还不足以支持修改和截断。
      const pg_pool_t *write_tier = osd_map.get_pg_pool(
          pool->write_tier);
      ceph_assert(write_tier != NULL);  // OSDMonitor shouldn't allow DNE tier
      // 转发和只读模式都无法代替底层池完成所需的覆盖写。
      if (write_tier->cache_mode == pg_pool_t::CACHEMODE_FORWARD
          || write_tier->cache_mode == pg_pool_t::CACHEMODE_READONLY) {
        *ss << "EC pool '" << pool_name << "' has a write tier ("
            << osd_map.get_pool_name(pool->write_tier)
            << ") that is configured "
               "to forward writes.  Use a cache mode such as 'writeback' for "
               "CephFS";
        return -EINVAL;
      }
    }
  }

  // 池自身已充当缓存层时不能再直接作为文件系统池。
  if (pool->is_tier()) {
    *ss << " pool '" << pool_name << "' (id '" << pool_id
      << "') is already in use as a cache tier.";
    return -EINVAL;
  }

  // 即使允许危险复用，仅有其他应用的池仍需强制确认才能通过。
  if (!force && !pool->application_metadata.empty() &&
      pool->application_metadata.count(APP_NAME_CEPHFS) == 0) {
    *ss << " pool '" << pool_name << "' (id '" << pool_id
        << "') has a non-CephFS application enabled.";
    return -EINVAL;
  }

  // 数据池开启自动伸缩却未标记为大容量池时只给建议，不阻止使用。
  if (type != POOL_METADATA && pool->pg_autoscale_mode == pg_pool_t::pg_autoscale_mode_t::ON && !pool->has_flag(pg_pool_t::FLAG_BULK)) {
    // TODO: consider issuing an info event in this case
    *ss << "  Pool '" << pool_name << "' (id '" << pool_id
	<< "') has pg autoscale mode 'on' but is not marked as bulk." << std::endl
	<< "  Consider setting the flag by running" << std::endl
	<< "    # ceph osd pool set " << pool_name << " bulk true" << std::endl;
  }

  // Nothing special about this pool, so it is permissible
  return 0;
}

// 区分目标缺失和写权限不足，并为需自行处理缺失的命令保留分派机会。
int FileSystemCommandHandler::is_op_allowed(
    const MonOpRequestRef& op, const FSMap& fsmap, const cmdmap_t& cmdmap,
    ostream &ss) const
{
    string fs_name;
    // 通用检查只读取 fs_name，交换命令的两个名称由其处理器另行解析。
    cmd_getval(cmdmap, "fs_name", fs_name);

    // so that fsmap can filtered and the original copy is untouched.
    // 在副本上按会话可见范围过滤，保留完整待提交映射供后续查找和修改。
    FSMap fsmap_copy = fsmap;
    fsmap_copy.filter(op->get_session()->get_allowed_fs_names());

    // 过滤后未找到目标还可能是访问范围受限，不能立即判为不存在。
    auto* fsp = fsmap_copy.get_filesystem(fs_name);
    if (fsp == nullptr) {
      auto prefix = get_prefix();
      /* let "fs rm" and "fs rename" handle idempotent cases where file systems do not exist */
      // 删除、改名和交换自行判断缺失情况，其他命令仅在原映射也缺失时返回不存在。
      if (!(prefix == "fs rm" || prefix == "fs rename" || prefix == "fs swap") &&
	  fsmap.get_filesystem(fs_name) == nullptr) {
        ss << "Filesystem not found: '" << fs_name << "'";
        return -ENOENT;
      }
    }

    // 上述例外仍需按这里取得的名称检查会话写权限，失败时终止分派。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied: '" << fs_name << "'";
      return -EPERM;
    }

  // 返回一通知 MDSMonitor 执行当前处理器，零会使其继续寻找其他前缀。
  return 1;
}
