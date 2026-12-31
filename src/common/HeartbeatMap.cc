// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include <utime.h>
#include <signal.h>

#include "HeartbeatMap.h"
#include "ceph_context.h"
#include "common/errno.h"
#include "common/valgrind.h"
#include "debug.h"

#define dout_subsys ceph_subsys_heartbeatmap
#undef dout_prefix
#define dout_prefix *_dout << "heartbeat_map "

using std::chrono::duration_cast;
using std::chrono::seconds;
using std::string;

namespace ceph {

// 初始没有完成过扫描，两项统计都从零开始。
HeartbeatMap::HeartbeatMap(CephContext *cct)
  : m_cct(cct),
    m_unhealthy_workers(0),
    m_total_workers(0)
{
}

// 由工作线程负责注销，析构时检查是否遗留句柄。
HeartbeatMap::~HeartbeatMap()
{
  ceph_assert(m_workers.empty());
}

// 为调用线程创建登记项，退出独占区后扫描方才能看到它。
heartbeat_handle_d *HeartbeatMap::add_worker(string&& name, pthread_t thread_id)
{
  // 与其他增删及共享扫描互斥，直至句柄各字段就绪。
  std::unique_lock locker{m_rwlock};
  ldout(m_cct, 10) << "add_worker '" << name << "'" << dendl;
  // 句柄接管线程名，返回的裸指针只在登记期间有效。
  heartbeat_handle_d *h = new heartbeat_handle_d(std::move(name));
  ANNOTATE_BENIGN_RACE_SIZED(&h->timeout, sizeof(h->timeout),
                             "heartbeat_handle_d timeout");
  ANNOTATE_BENIGN_RACE_SIZED(&h->suicide_timeout, sizeof(h->suicide_timeout),
                             "heartbeat_handle_d suicide_timeout");
  // 从表头插入，不改变已有节点保存的迭代器。
  m_workers.push_front(h);
  // 记住此次插入的位置，允许同名线程分别注销。
  h->list_item = m_workers.begin();
  // 强制终止时要向被监视线程而非扫描线程发信号。
  h->thread_id = thread_id;
  return h;
}

// 工作方停止使用句柄后，将它从后续扫描中移除。
void HeartbeatMap::remove_worker(const heartbeat_handle_d *h)
{
  // 等正在遍历的读者退出，锁本身不会等待无锁续期者。
  std::unique_lock locker{m_rwlock};
  ldout(m_cct, 10) << "remove_worker '" << h->name << "'" << dendl;
  // 先摘除节点，确保表中不留下指向已释放对象的入口。
  m_workers.erase(h->list_item);
  // 此后所有借用该句柄的指针均失效。
  delete h;
}

// 检查两个独立截止点，普通超时只影响返回值。
bool HeartbeatMap::_check(const heartbeat_handle_d *h, const char *who,
			  ceph::coarse_mono_time now)
{
  bool healthy = true;
  // 单独读取原子时间点，零表示停用，恰好等于当前时刻仍未超时。
  if (auto was = h->timeout.load(std::memory_order_relaxed);
      !clock::is_zero(was) && was < now) {
    ldout(m_cct, 1) << who << " '" << h->name << "'"
		    << " had timed out after " << h->grace << dendl;
    // 记下普通超时，继续检查是否已到强制终止时刻。
    healthy = false;
  }
  // 即使普通检查停用，非零的强制终止期限仍独立生效。
  if (auto was = h->suicide_timeout.load(std::memory_order_relaxed);
      !clock::is_zero(was) && was < now) {
    ldout(m_cct, 1) << who << " '" << h->name << "'"
		    << " had suicide timed out after " << h->suicide_grace << dendl;
    // 先向登记的线程发出中止信号，以便在该线程上处理。
    pthread_kill(h->thread_id, SIGABRT);
    // 留出一秒等待信号生效，若进程仍在运行则由检查方中止。
    sleep(1);
    ceph_abort_msg("hit suicide timeout");
  }
  return healthy;
}

// 以同一次采样为起点重设两个期限，续期不需要遍历登记表。
void HeartbeatMap::reset_timeout(heartbeat_handle_d *h,
				 ceph::timespan grace,
				 ceph::timespan suicide_grace)
{
  ldout(m_cct, 20) << "reset_timeout '" << h->name << "' grace " << grace
		   << " suicide " << suicide_grace << dendl;
  const auto now = clock::now();
  // 覆盖前检查上轮是否逾期，普通超时仍可续期，严重超时不会被抹掉。
  _check(h, "reset_timeout", now);

  // 普通宽限为零时截止点就是现在，下一次时钟推进后即可超时。
  h->timeout.store(now + grace, std::memory_order_relaxed);
  // 时长仅供说明，宽松原子写不保证它和截止点被成对观察。
  h->grace = grace;

  // 只有正的强制终止时长才启用第二个期限。
  if (suicide_grace > ceph::timespan::zero()) {
    h->suicide_timeout.store(now + suicide_grace, std::memory_order_relaxed);
  } else {
    // 写入零时间点撤销上次设置的强制终止期限。
    h->suicide_timeout.store(clock::zero(), std::memory_order_relaxed);
  }
  h->suicide_grace = suicide_grace;
}

// 暂停监视但保留句柄，下一次续期可重新启用。
void HeartbeatMap::clear_timeout(heartbeat_handle_d *h)
{
  ldout(m_cct, 20) << "clear_timeout '" << h->name << "'" << dendl;
  auto now = clock::now();
  // 即使即将停用，也不能掩盖已经发生的严重超时。
  _check(h, "clear_timeout", now);
  // 分别撤销两个截止点，并发扫描可能只看到其中一个更新。
  h->timeout.store(clock::zero(), std::memory_order_relaxed);
  h->suicide_timeout.store(clock::zero(), std::memory_order_relaxed);
}

// 按同一采样时刻检查登记表并发布本轮统计。
bool HeartbeatMap::is_healthy()
{
  int unhealthy = 0;
  int total = 0;
  // 遍历期间阻止注销释放句柄，工作线程仍能更新各自的期限。
  m_rwlock.lock_shared();
  // 固定比较基准，避免靠后的节点因遍历耗时而被额外判迟。
  auto now = ceph::coarse_mono_clock::now();
  if (m_cct->_conf->heartbeat_inject_failure) {
    ldout(m_cct, 0) << "is_healthy injecting failure for next " << m_cct->_conf->heartbeat_inject_failure << " seconds" << dendl;
    m_inject_unhealthy_until = now + std::chrono::seconds(m_cct->_conf->heartbeat_inject_failure);
    m_cct->_conf.set_val("heartbeat_inject_failure", "0");
  }

  bool healthy = true;
  if (now < m_inject_unhealthy_until) {
    auto sec = std::chrono::duration_cast<std::chrono::seconds>(m_inject_unhealthy_until - now).count();
    ldout(m_cct, 0) << "is_healthy = false, injected failure for next "
                    << sec << " seconds" << dendl;
    healthy = false;
  }

  // 即使总体已不健康也继续遍历，以统计全部超时并检查强制终止期限。
  for (auto p = m_workers.begin();
       p != m_workers.end();
       ++p) {
    heartbeat_handle_d *h = *p;
    // 单个普通超时即否决本轮健康状态，每个句柄最多计一次。
    if (!_check(h, "is_healthy", now)) {
      healthy = false;
      unhealthy++;
    }
    // 未启用计时的线程也计入登记总数。
    total++;
  }
  // 不再访问节点后允许增删，随后发布的统计可能已落后于登记表。
  m_rwlock.unlock_shared();

  // 两个原子计数分别写入，读者不能假定取到同一轮的数值。
  m_unhealthy_workers = unhealthy;
  m_total_workers = total;

  ldout(m_cct, 20) << "is_healthy = " << (healthy ? "healthy" : "NOT HEALTHY")
    << ", total workers: " << total << ", number of unhealthy: " << unhealthy << dendl;
  return healthy;
}

// 直接返回已经发布的超时数，避免为查询重新遍历。
int HeartbeatMap::get_unhealthy_workers() const
{
  return m_unhealthy_workers;
}

// 读取最近发布的登记数，不对当前链表取锁。
int HeartbeatMap::get_total_workers() const
{
  return m_total_workers;
}

// 服务线程通过文件时间向外部观察者报告进展。
void HeartbeatMap::check_touch_file()
{
  string path = m_cct->_conf->heartbeat_file;
  // 路径为空时连健康扫描也跳过，检查失败则保留原时间。
  if (path.length() && is_healthy()) {
    // 文件不存在时创建，已有内容不截断，执行新程序时关闭描述符。
    int fd = ::open(path.c_str(), O_WRONLY|O_CREAT|O_CLOEXEC, 0644);
    // 只有打开成功才尝试按路径刷新时间。
    if (fd >= 0) {
      // 即使更新时间失败也关闭描述符，这里不向调用者返回错误。
      ::utime(path.c_str(), NULL);
      ::close(fd);
    } else {
      // 打开失败只记日志，后续周期仍可重试。
      ldout(m_cct, 0) << "unable to touch " << path << ": "
                     << cpp_strerror(errno) << dendl;
    }
  }
}

}
