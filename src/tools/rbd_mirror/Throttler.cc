// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Throttler.h"
#include "common/Formatter.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/container_ios.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::Throttler:: " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace mirror {

// 从指定配置读取初始并发数，同步与删除使用不同实例。
template <typename I>
Throttler<I>::Throttler(CephContext *cct, const std::string &config_key)
  : m_cct(cct), m_config_key(config_key),
    m_lock(ceph::make_mutex(
      librbd::util::unique_lock_name("rbd::mirror::Throttler", this))),
    m_max_concurrent_ops(cct->_conf.get_val<uint64_t>(m_config_key)) {
  dout(20) << m_config_key << "=" << m_max_concurrent_ops << dendl;
  // 初始容量已就绪，再订阅该配置项的动态调整。
  m_cct->_conf.add_observer(this);
}

// 销毁前先切断配置通知，随后检查调用者是否已清理操作。
template <typename I>
Throttler<I>::~Throttler() {
  // 避免在持有队列锁时等待配置回调退出。
  m_cct->_conf.remove_observer(this);

  // 在同一把锁下检查已放行项和等待项都已清空。
  std::lock_guard locker{m_lock};
  // 仍有占用说明尚未归还或清理在途名额。
  ceph_assert(m_inflight_ops.empty());
  // 等待队列必须已处理完，析构不代替调用方通知等待者。
  ceph_assert(m_queue.empty());
}

// 按复合键去重，再决定立即放行还是保留启动回调。
template <typename I>
void Throttler<I>::start_op(const std::string &ns,
                                     const std::string &id_,
                                     Context *on_start) {
  // 同一编号在不同命名空间可各占一个名额。
  Id id{ns, id_};

  dout(20) << "id=" << id << dendl;

  int r = 0;
  {
    // 将去重、检查容量和占位串行化，避免多个申请抢到同一空位。
    std::lock_guard locker{m_lock};

    // 已放行的键再次申请仍返回成功，但不增加在途计数。
    if (m_inflight_ops.count(id) > 0) {
      dout(20) << "duplicate for already started op " << id << dendl;
    // 已排队的键保留原位置，只替换等待通知的对象。
    } else if (m_queued_ops.count(id) > 0) {
      dout(20) << "duplicate for already queued op " << id << dendl;
      // 新回调留在索引中，局部变量改为持有被替换的旧回调。
      std::swap(m_queued_ops[id], on_start);
      // 旧回调收到此错误，实例监听器据此结束旧请求而不再通知启动。
      r = -ENOENT;
    // 不限并发或尚有空位时可直接放行新键。
    } else if (m_max_concurrent_ops == 0 ||
               m_inflight_ops.size() < m_max_concurrent_ops) {
      // 直接放行要求没有更早的等待项，不能绕过队首。
      ceph_assert(m_queue.empty());
      // 先占用名额，解锁后调用者才会收到启动许可。
      m_inflight_ops.insert(id);
      dout(20) << "ready to start op for " << id << " ["
               << m_inflight_ops.size() << "/" << m_max_concurrent_ops << "]"
               << dendl;
    } else {
      // 容量已满，新键追加到所有命名空间共享的队尾。
      m_queue.push_back(id);
      // 新建映射项的空指针换到局部变量，推迟本次回调。
      std::swap(m_queued_ops[id], on_start);
      dout(20) << "op for " << id << " has been queued" << dendl;
    }
  }

  // 锁外仅剩立即放行或被替换的回调，避免重入时再次请求队列锁。
  if (on_start != nullptr) {
    // 返回的是本次准入结果，实际操作仍由回调接收方启动。
    on_start->complete(r);
  }
}

// 尝试从等待队列撤销指定键，已经放行的操作不受影响。
template <typename I>
bool Throttler<I>::cancel_op(const std::string &ns,
                                      const std::string &id_) {
  Id id{ns, id_};

  dout(20) << "id=" << id << dendl;

  Context *on_start = nullptr;
  {
    // 与队首放行互斥，只有仍在索引中的回调才能被取走。
    std::lock_guard locker{m_lock};
    auto it = m_queued_ops.find(id);
    // 命中等待项时同步删除顺序记录和回调索引。
    if (it != m_queued_ops.end()) {
      dout(20) << "canceled queued op for " << id << dendl;
      // 从等待顺序移除该键，防止后续再为它分配名额。
      m_queue.remove(id);
      // 在擦除索引前保留唯一需要通知的回调。
      on_start = it->second;
      m_queued_ops.erase(it);
    }
  }

  // 未找到等待回调时不能据此判断操作是否已完成。
  if (on_start == nullptr) {
    return false;
  }

  // 锁外告知调用者请求在启动前被取消。
  on_start->complete(-ECANCELED);
  return true;
}

// 结束一个请求，并在容量允许时把名额交给队首。
template <typename I>
void Throttler<I>::finish_op(const std::string &ns,
                                      const std::string &id_) {
  Id id{ns, id_};

  dout(20) << "id=" << id << dendl;

  // 请求若还在等待，取消即可，不曾占用在途名额。
  if (cancel_op(ns, id_)) {
    return;
  }

  Context *on_start = nullptr;
  {
    // 取消路径已释放锁，重新持锁后按当前在途集合计算可用容量。
    std::lock_guard locker{m_lock};

    // 按键移除占用，键已被清理时集合大小不变。
    m_inflight_ops.erase(id);

    // 缩容后可能仍无空位，零上限的等待项由调整上限路径一次放行。
    if (m_inflight_ops.size() < m_max_concurrent_ops && !m_queue.empty()) {
      // 每次结束最多取一个最早排队的键。
      auto id = m_queue.front();
      auto it = m_queued_ops.find(id);
      // 队列中的键必须仍有对应启动回调。
      ceph_assert(it != m_queued_ops.end());
      // 在通知前完成名额移交，使并发申请看到正确占用。
      m_inflight_ops.insert(id);
      dout(20) << "ready to start op for " << id << " ["
               << m_inflight_ops.size() << "/" << m_max_concurrent_ops << "]"
               << dendl;
      // 取走回调并从两个等待容器同时摘除该键。
      on_start = it->second;
      m_queued_ops.erase(it);
      m_queue.pop_front();
    }
  }

  // 仅在选中下一项时才需要发出通知。
  if (on_start != nullptr) {
    // 在锁外交付启动许可，允许接收方继续调用限流器。
    on_start->complete(0);
  }
}

// 清除指定命名空间的等待项与在途记录，供失去领导权等路径使用。
template <typename I>
void Throttler<I>::drain(const std::string &ns, int r) {
  dout(20) << "ns=" << ns << dendl;

  // 暂存待结束的回调，在释放队列锁后统一通知。
  std::map<Id, Context *> queued_ops;
  {
    // 一次锁定两个等待容器及在途集合，避免清理中途放行目标项。
    std::lock_guard locker{m_lock};
    // 按复合键遍历等待索引，删除时沿返回的下一项继续。
    for (auto it = m_queued_ops.begin(); it != m_queued_ops.end(); ) {
      // 只选择目标命名空间，其他空间保留原有等待顺序。
      if (it->first.first == ns) {
        // 先保存回调，再移除顺序记录和索引。
        queued_ops[it->first] = it->second;
        m_queue.remove(it->first);
        it = m_queued_ops.erase(it);
      } else {
        // 未命中的条目仍在容器中，手动前进一项。
        it++;
      }
    }
    // 另行检查已经取得启动许可的操作。
    for (auto it = m_inflight_ops.begin(); it != m_inflight_ops.end(); ) {
      // 对目标空间只撤销记账，此处没有取消底层操作的回调。
      if (it->first == ns) {
        dout(20) << "inflight_op " << *it << dendl;
        // 移除在途键后继续扫描，本路径不补发其他空间的等待项。
        it = m_inflight_ops.erase(it);
      } else {
        // 保留其他命名空间已经占用的名额。
        it++;
      }
    }
  }

  // 仅等待项还有启动回调，逐个在锁外结束。
  for (auto &it : queued_ops) {
    dout(20) << "queued_op " << it.first << dendl;
    // 透传调用方指定的结果，例如失去领导权时的过期错误。
    it.second->complete(r);
  }
}

// 应用新并发数，额度增加时可在一次调整中放行多个等待者。
template <typename I>
void Throttler<I>::set_max_concurrent_ops(uint32_t max) {
  dout(20) << "max=" << max << dendl;

  // 按出队顺序暂存本次获得许可的回调。
  std::list<Context *> ops;
  {
    // 在同一临界区更新上限并完成整批名额分配。
    std::lock_guard locker{m_lock};
    // 缩容只影响后续准入，已有操作继续持有名额。
    m_max_concurrent_ops = max;

    // Start waiting ops in the case of available free slots
    // 每轮按最新在途数检查容量，零上限时一直取到队空。
    while ((m_max_concurrent_ops == 0 ||
            m_inflight_ops.size() < m_max_concurrent_ops) &&
           !m_queue.empty()) {
      // 从队首依次取键，先转入在途集合再考虑下一项。
      auto id = m_queue.front();
      m_inflight_ops.insert(id);
      dout(20) << "ready to start op for " << id << " ["
               << m_inflight_ops.size() << "/" << m_max_concurrent_ops << "]"
               << dendl;
      // 用键找到当前有效回调，可能已被重复请求替换。
      auto it = m_queued_ops.find(id);
      // 等待顺序与回调索引必须一一对应。
      ceph_assert(it != m_queued_ops.end());
      // 保存通知后移除两份等待记录，防止再次放行。
      ops.push_back(it->second);
      m_queued_ops.erase(it);
      m_queue.pop_front();
    }
  }

  // 全部名额登记完成后在锁外依次通知启动。
  for (const auto& ctx : ops) {
    ctx->complete(0);
  }
}

template <typename I>
void Throttler<I>::print_status(ceph::Formatter *f) {
  dout(20) << dendl;

  std::lock_guard locker{m_lock};

  f->dump_int("max_parallel_requests", m_max_concurrent_ops);
  f->dump_int("running_requests", m_inflight_ops.size());
  f->dump_int("waiting_requests", m_queue.size());
}

// 仅在本实例对应的并发配置变化时重算容量。
template <typename I>
void Throttler<I>::handle_conf_change(const ConfigProxy& conf,
                                      const std::set<std::string> &changed) {
  // 忽略同批通知中与本限流器无关的配置。
  if (changed.count(m_config_key)) {
    // 读取变更后的值，通过统一入口重新检查等待队列。
    set_max_concurrent_ops(conf.get_val<uint64_t>(m_config_key));
  }
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::Throttler<librbd::ImageCtx>;
