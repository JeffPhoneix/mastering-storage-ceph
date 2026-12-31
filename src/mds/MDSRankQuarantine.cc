/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "MDSRank.h"
#include "MDCache.h"
#include "QuarantineManager.h"

#include "mon/MonClient.h"
#include "common/cmdparse.h"
#include "common/errno.h"
#include "common/Formatter.h"
#include "common/JSONFormatter.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "quarantine.mds." << whoami << " <" << __func__ << "> "

#undef dout
#define dout(lvl)                                                        \
  do {                                                                   \
    auto subsys = ceph_subsys_mds;                                       \
    if ((dout_context)->_conf->subsys.should_gather(dout_subsys, lvl)) { \
      subsys = dout_subsys;                                              \
    }                                                                    \
  dout_impl(dout_context, ceph::dout::need_dynamic(subsys), lvl) dout_prefix

#undef dendl
#define dendl \
  dendl_impl; \
  }           \
  while (0)

using TOPNSPC::common::cmd_getval;

// asok command handler
// 将隔离开关交给权威目录请求，命令的最终答复由追踪器负责。
void MDSRank::command_quarantine_dir(const cmdmap_t& cmdmap, asok_finisher on_finish, const unsigned op)
{
  std::string path;
  // 路径用于查找子卷根，登记并发操作时再改用解析出的 inode 号。
  cmd_getval(cmdmap, "path", path);

  // 持有 MDS 锁创建并分派内部请求，使缓存查找和请求登记与其它元数据操作串行。
  std::lock_guard l(mds_lock);
  // AUTH 阶段要求本 rank 对目标有权威，并核对快照域中的子卷根编号。
  MDRequestRef mdr = mdcache->request_start_internal(CEPH_MDS_OP_QUARANTINEDIR_AUTH);
  // 禁止提前应答，保留内部完成路径来接收错误。
  mdr->no_early_reply = true;
  mdr->set_filepath(filepath(path));
  // 同一请求类型承载启用和解除，交给缓存按操作码修改隔离标记。
  mdr->qtine_op = op;
  // 每次命令独享追踪器，尚未取得根 inode 时也能回传失败。
  mdr->qtine_mgr = std::make_shared<QuarantineTracker>();
  auto qtine_mgr = mdr->qtine_mgr;
  // 单独持有共享引用，允许 AUTH 登记成功后清空请求上的追踪器指针。
  mdr->internal_op_finish = new LambdaContext([qtine_mgr](int r) {
    // Internal request forwarding/cancellation can complete the MDRequest
    // before the quarantine tracker runs. Surface those errors to asok.
    // AUTH 成功只表示本阶段结束，负值才需要在这里抢先结束命令。
    if (r < 0) {
      qtine_mgr->complete(r);
    }
  });
  // 先装好回调再分派，路径失败或目标状态已满足时可能立即完成。
  mdr->qtine_mgr->register_callback(
      new LambdaContext([this, qtine_mgr, on_finish=on_finish, op=op](int r) {
	// Unregister tracker now that all work (including replica replies) is done
	// 只有登记成功才写入根编号，竞争失败的请求不能摘掉在途操作。
	auto ino = qtine_mgr->get_qtine_ino();
	if (ino) {
	  // 先从按根索引的表中移除，后续查找不再把工作挂到本次命令。
	  unregister_quarantine_mgr(ino);
	  // 已登记的操作失败时清理内存中的进行标志并唤醒等待者重新检查。
	  if (r < 0) {
	    mdcache->abort_quarantine_op(ino, op);
	  }
	}
	std::string_view op_str{(op == QUARANTINE_ADD ? "enable" : "disable")};
	ceph::bufferlist bl;
	JSONFormatter f(true);
	f.open_object_section("result");
	f.dump_int("return_code", r);
	f.dump_string("operation", op_str);
	if (r) {
	  f.dump_string("status", "failed");
	  f.dump_string("error", cpp_strerror(r));
	} else {
	  f.dump_string("status", "successful");
	}
	f.close_section();
	std::ostringstream oss;
	f.flush(oss);
	bl.append(oss.str());
	// 将追踪器给出的结果码和响应一起交还命令调用方。
	on_finish(r, "", bl);
      }));
  // 交给缓存解析路径，遇到锁等待时由内部请求的重试路径继续。
  mdcache->dispatch_request(mdr);
}

// 按根 inode 争用唯一的隔离操作位置，返回假时调用方报告忙。
bool MDSRank::register_quarantine_mgr(inodeno_t ino, QtineMgrRef qtine_op)
{
  // 查表和占位共用表锁，避免同一根的两个请求同时登记成功。
  std::lock_guard lck(qtine_mutex);
  auto it = qtine_ops.find(ino);
  // 已有记录时还要在追踪器自身的锁下检查工作是否耗尽。
  if (it != qtine_ops.end()) {
    // Previous op's work finished but WORK request hasn't cleaned up yet.
    // Safe to replace since all async work is done.
    // 只有停止接收工作且计数归零才允许复用表项。
    if (it->second->is_complete()) {
      it->second = qtine_op;
      return true;
    }
    // 保留旧追踪器，让在途工作仍能按根找到它。
    return false;  // Active op still running
  }
  // 首次登记后由表持有引用，供异步工作请求查找。
  qtine_ops[ino] = qtine_op;
  return true;
}

// 完成回调按登记时保存的根编号撤销索引。
void MDSRank::unregister_quarantine_mgr(inodeno_t ino)
{
  // 表锁只保护索引，已取出的共享引用仍能延长追踪器寿命。
  std::lock_guard lck(qtine_mutex);
  qtine_ops.erase(ino);
}

// 给后续隔离阶段取回同一根的工作计数和完成回调。
QtineMgrRef MDSRank::get_quarantine_mgr(inodeno_t ino)
{
  // 在表锁内复制共享引用，防止查到记录后被并发注销。
  std::lock_guard lck(qtine_mutex);
  auto it = qtine_ops.find(ino);
  if (it != qtine_ops.end()) {
    return it->second;
  }
  // 未登记或已经收尾时没有可挂接的工作。
  return nullptr;
}

