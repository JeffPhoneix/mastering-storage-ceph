// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2008-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "lockdep.h"
#include "common/BackTrace.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/valgrind.h"

#include <algorithm> // for std::for_each()
#include <bitset>
#include <map>
#include <string>
#include <vector>
#include <unordered_map>

/******* Constants **********/
#define lockdep_dout(v) lsubdout(g_lockdep_ceph_ctx, lockdep, v)
#define BACKTRACE_SKIP 2

/******* Globals **********/
// 运行时开关供各调试锁判断是否需要进入依赖表。
bool g_lockdep;
// 静态清理期间关闭跟踪入口。
struct lockdep_stopper_t {
  // disable lockdep when this module destructs.
  // 析构时阻止后续锁操作再按启用状态登记。
  ~lockdep_stopper_t() {
    g_lockdep = 0;
  }
};


// 用原生互斥锁串行修改全局图与线程持有表，避免跟踪自身取锁。
static pthread_mutex_t lockdep_mutex = PTHREAD_MUTEX_INITIALIZER;
// 借用首个启用跟踪的上下文读取配置。
static CephContext *g_lockdep_ceph_ctx = NULL;
// 依靠静态对象析构撤销运行时开关。
static lockdep_stopper_t lockdep_stopper;
// 锁组名称映射到图节点，同名对象共用编号。
static std::unordered_map<std::string, int> lock_ids;
// 注销时由编号反查并移除名称。
static std::map<int, std::string> lock_names;
// 每个编号尚未注销的注册次数。
static std::map<int, int> lock_refs;
// 每行可表示的目标编号总数，也是分配上限。
static constexpr size_t MAX_LOCKS = 128 * 1024;   // increase me as needed
// 置位表示可以分配，领取编号时清位。
static std::bitset<MAX_LOCKS> free_ids; // bit set = free
// 按线程和组编号记录当前持有关系，空指针表示未采集栈。
static std::unordered_map<pthread_t, std::map<int, ceph::BackTrace*>> held;
// 初始只为部分编号分配出边行。
static constexpr size_t NR_LOCKS = 4096; // the initial number of locks
// 行号代表先持有的锁，列号代表随后请求的锁。
static std::vector<std::bitset<MAX_LOCKS>> follows(NR_LOCKS); // follows[a][b] means b taken after a
// 与依赖边对应的可选栈记录，随边一起清理。
static std::vector<std::map<int,ceph::BackTrace *>> follows_bt(NR_LOCKS);
// upper bound of lock id
// 已分配过的最高编号加一，遍历时作为排他上界。
unsigned current_maxid;
// 优先复用最近归还的编号，负一表示没有候选。
int last_freed_id = -1;
// 避免再次启用跟踪时把已分配编号全标为空闲。
static bool free_ids_inited;

// 只有上下文有效时才读取全局调用栈采集选项。
static bool lockdep_force_backtrace()
{
  return (g_lockdep_ceph_ctx != NULL &&
          g_lockdep_ceph_ctx->_conf->lockdep_force_backtrace);
}

/******* Functions **********/
// 在全局锁下绑定跟踪上下文并首次初始化可用编号。
void lockdep_register_ceph_context(CephContext *cct)
{
  static_assert((MAX_LOCKS > 0) && (MAX_LOCKS % 8 == 0),                   
    "lockdep's MAX_LOCKS needs to be divisible by 8 to operate correctly.");
  // 与注销和各线程登记互斥，防止重复初始化编号池。
  pthread_mutex_lock(&lockdep_mutex);
  // 已有上下文时忽略后来者，不替换当前配置来源。
  if (g_lockdep_ceph_ctx == NULL) {
    ANNOTATE_BENIGN_RACE_SIZED(&g_lockdep_ceph_ctx, sizeof(g_lockdep_ceph_ctx),
                               "lockdep cct");
    ANNOTATE_BENIGN_RACE_SIZED(&g_lockdep, sizeof(g_lockdep),
                               "lockdep enabled");
    // 同一临界区内启用跟踪并保存上下文。
    g_lockdep = true;
    g_lockdep_ceph_ctx = cct;
    lockdep_dout(1) << "lockdep start" << dendl;
    // 首次启用时才把全部位标为可分配。
    if (!free_ids_inited) {
      free_ids_inited = true;
      // FIPS zeroization audit 20191115: this memset is not security related.
      free_ids.set();
    }
  }
  pthread_mutex_unlock(&lockdep_mutex);
}

// 仅当前登记的上下文可以停用跟踪并清理历史依赖。
void lockdep_unregister_ceph_context(CephContext *cct)
{
  pthread_mutex_lock(&lockdep_mutex);
  // 其他上下文销毁时保留现有登记。
  if (cct == g_lockdep_ceph_ctx) {
    lockdep_dout(1) << "lockdep stop" << dendl;
    // this cct is going away; shut it down!
    // 先关闭入口并解除借用，再清理图中的记录。
    g_lockdep = false;
    g_lockdep_ceph_ctx = NULL;

    // blow away all of our state, too, in case it starts up again.
    // 遍历编号上界内的源和目标，释放边所持有的调用栈。
    for (unsigned i = 0; i < current_maxid; ++i) {
      for (unsigned j = 0; j < current_maxid; ++j) {
        delete follows_bt[i][j];
      }
    }

    // 清空线程持有表和双向名称映射，此处未重置编号位图与引用表。
    held.clear();
    lock_names.clear();
    lock_ids.clear();
    // 清除各源节点的出边，防止旧锁序参与后续查环。
    std::for_each(follows.begin(), std::next(follows.begin(), current_maxid),
                  [](auto& follow) { follow.reset(); });
    // 栈对象已释放，再丢弃对应的指针映射。
    std::for_each(follows_bt.begin(), std::next(follows_bt.begin(), current_maxid),
                  [](auto& follow_bt) { follow_bt = {}; });
  }
  pthread_mutex_unlock(&lockdep_mutex);
}

int lockdep_dump_locks()
{
  pthread_mutex_lock(&lockdep_mutex);
  if (!g_lockdep)
    goto out;

  for (auto p = held.begin(); p != held.end(); ++p) {
    lockdep_dout(0) << "--- thread " << p->first << " ---" << dendl;
    for (auto q = p->second.begin();
	 q != p->second.end();
	 ++q) {
      lockdep_dout(0) << "  * " << lock_names[q->first] << "\n";
      if (q->second)
	*_dout << *(q->second);
      *_dout << dendl;
    }
  }
out:
  pthread_mutex_unlock(&lockdep_mutex);
  return 0;
}

// 在全局锁内领取一个空闲编号，耗尽时返回负一。
int lockdep_get_free_id(void)
{
  // if there's id known to be freed lately, reuse it
  // 最近归还的候选仍须通过位图验证。
  if (last_freed_id >= 0 &&
      free_ids.test(last_freed_id)) {
    int tmp = last_freed_id;
    // 消费缓存并清除空闲位，避免重复发放。
    last_freed_id = -1;
    free_ids.reset(tmp);
    lockdep_dout(1) << "lockdep reusing last freed id " << tmp << dendl;
    return tmp;
  }
  
  // walk through entire array and locate nonzero char, then find
  // actual bit.
  // 缓存未命中时从低位开始查找第一个可用编号。
  for (size_t i = 0; i < free_ids.size(); ++i) {
    if (free_ids.test(i)) {
      // 先占用该位再交给注册方。
      free_ids.reset(i);
      return i;
    }
  }
  
  // not found
  lockdep_dout(0) << "failing miserably..." << dendl;
  // 调用者会把编号耗尽视为不可恢复的错误。
  return -1;
}

// 已持全局锁的内部注册入口，同名锁共享一个图节点。
static int _lockdep_register(const char *name)
{
  int id = -1;

  // 跟踪停用时保留未登记状态。
  if (!g_lockdep)
    return id;
  auto p = lock_ids.find(name);
  // 只有新名称才消耗编号。
  if (p == lock_ids.end()) {
    id = lockdep_get_free_id();
    // 无可用编号时终止，不能用负下标继续建图。
    if (id < 0) {
      lockdep_dout(0) << "ERROR OUT OF IDS .. have 0"
		      << " max " << MAX_LOCKS << dendl;
      for (auto& p : lock_names) {
	lockdep_dout(0) << "  lock " << p.first << " " << p.second << dendl;
      }
      ceph_abort();
    }
    // 新编号超出此前范围时推进遍历上界。
    if (current_maxid <= (unsigned)id) {
      current_maxid = (unsigned)id + 1;
      // 达到现有行数时同时扩展出边和栈表。
      if (current_maxid == follows.size()) {
        follows.resize(current_maxid + 1);
        follows_bt.resize(current_maxid + 1);
      }
    }
    // 同时维护按名称查编号和按编号查名称的映射。
    lock_ids[name] = id;
    lock_names[id] = name;
    lockdep_dout(10) << "registered '" << name << "' as " << id << dendl;
  } else {
    // 同名实例复用历史依赖。
    id = p->second;
    lockdep_dout(20) << "had '" << name << "' as " << id << dendl;
  }

  // 新建与复用两条路径都要增加注册引用。
  ++lock_refs[id];

  return id;
}

// 对外注册入口负责把查找、分配和引用计数串行化。
int lockdep_register(const char *name)
{
  int id;

  pthread_mutex_lock(&lockdep_mutex);
  id = _lockdep_register(name);
  pthread_mutex_unlock(&lockdep_mutex);
  return id;
}

// 释放一个实例的注册引用，最后一个实例离开时清理依赖。
void lockdep_unregister(int id)
{
  // 没有成功登记的实例不占用编号。
  if (id < 0) {
    return;
  }

  // 归还编号与新注册互斥，避免新组继承尚未清理的边。
  pthread_mutex_lock(&lockdep_mutex);

  std::string name;
  auto p = lock_names.find(id);
  if (p == lock_names.end())
    name = "unknown" ;
  else
    name = p->second;

  int &refs = lock_refs[id];
  // 仍有同名实例使用时保留节点及依赖。
  if (--refs == 0) {
    // 名称仍存在时才按节点清除历史关系。
    if (p != lock_names.end()) {
      // reset dependency ordering
      // 先一次性移除本节点指向其他节点的边。
      follows[id].reset();
      // 逐个清理两个方向的栈和其他节点指向本节点的边。
      for (unsigned i=0; i<current_maxid; ++i) {
        delete follows_bt[id][i];
        // 释放后置空，遍历到自身时同一槽位也不会重复释放。
        follows_bt[id][i] = NULL;

        delete follows_bt[i][id];
        follows_bt[i][id] = NULL;
        follows[i].reset(id);
      }

      lockdep_dout(10) << "unregistered '" << name << "' from " << id << dendl;
      // 在编号重新可用前删除双向名称记录。
      lock_ids.erase(p->second);
      lock_names.erase(id);
    }
    // 移除引用项并将空闲编号缓存给下一次注册。
    lock_refs.erase(id);
    free_ids.set(id);
    last_freed_id = id;
  } else if (g_lockdep) {
    lockdep_dout(20) << "have " << refs << " of '" << name << "' " <<
			"from " << id << dendl;
  }
  pthread_mutex_unlock(&lockdep_mutex);
}


// does b follow a?
// 判定已有图中能否从起点沿历史取锁顺序到达目标。
static bool does_follow(int a, int b)
{
  // 先检查直接依赖，命中即可结束搜索。
  if (follows[a].test(b)) {
    lockdep_dout(0) << "\n";
    *_dout << "------------------------------------" << "\n";
    *_dout << "existing dependency " << lock_names[a] << " (" << a << ") -> "
           << lock_names[b] << " (" << b << ") at:\n";
    if (follows_bt[a][b]) {
      follows_bt[a][b]->print(*_dout);
    }
    *_dout << dendl;
    return true;
  }

  // 遍历起点的直接后继，递归查找通向目标的路径。
  for (unsigned i=0; i<current_maxid; i++) {
    // 只沿已有边深入，依赖插边前查环来保持图无环。
    if (follows[a].test(i) &&
	does_follow(i, b)) {
      lockdep_dout(0) << "existing intermediate dependency " << lock_names[a]
          << " (" << a << ") -> " << lock_names[i] << " (" << i << ") at:\n";
      if (follows_bt[a][i]) {
        follows_bt[a][i]->print(*_dout);
      }
      *_dout << dendl;
      return true;
    }
  }

  // 所有后继均不可达，加入反向边不会因此闭环。
  return false;
}

// 在阻塞前检查当前线程每个已持组与目标组的顺序。
int lockdep_will_lock(const char *name, int id, bool force_backtrace,
		      bool recursive)
{
  pthread_t p = pthread_self();

  // 查反向路径和插入新边必须串行，避免相反顺序同时通过。
  pthread_mutex_lock(&lockdep_mutex);
  // 等锁期间跟踪可能已关闭，放锁后原样返回编号。
  if (!g_lockdep) {
    pthread_mutex_unlock(&lockdep_mutex);
    return id;
  }

  // 对启用跟踪之前创建的锁按需补登记。
  if (id < 0)
    id = _lockdep_register(name);

  lockdep_dout(20) << "_will_lock " << name << " (" << id << ")" << dendl;

  // check dependency graph
  // 取当前线程的持有集合，其他线程的历史顺序已体现在全局图中。
  auto& m = held[p];
  for (auto p = m.begin(); p != m.end(); ++p) {
    // 同组请求单独检查递归，不能添加指向自身的边。
    if (p->first == id) {
      // 未允许递归时再次请求同组会终止进程。
      if (!recursive) {
	lockdep_dout(0) << "\n";
	*_dout << "recursive lock of " << name << " (" << id << ")\n";
	auto bt = new ceph::ClibBackTrace(BACKTRACE_SKIP);
	bt->print(*_dout);
	if (p->second) {
	  *_dout << "\npreviously locked at\n";
	  p->second->print(*_dout);
	}
	delete bt;
	*_dout << dendl;
	ceph_abort();
      }
    // 已知顺序无需重复搜索，只有新边才可能产生新环。
    } else if (!follows[p->first].test(id)) {
      // new dependency

      // did we just create a cycle?
      // 若目标已能到达持有组，新边将闭环，不能继续等待原生锁。
      if (does_follow(id, p->first)) {
        auto bt = new ceph::ClibBackTrace(BACKTRACE_SKIP);
	lockdep_dout(0) << "new dependency " << lock_names[p->first]
		<< " (" << p->first << ") -> " << name << " (" << id << ")"
		<< " creates a cycle at\n";
	bt->print(*_dout);
	*_dout << dendl;

	lockdep_dout(0) << "btw, i am holding these locks:" << dendl;
	for (auto q = m.begin(); q != m.end(); ++q) {
	  lockdep_dout(0) << "  " << lock_names[q->first] << " (" << q->first << ")" << dendl;
	  if (q->second) {
	    lockdep_dout(0) << " ";
	    q->second->print(*_dout);
	    *_dout << dendl;
	  }
	}

	lockdep_dout(0) << "\n" << dendl;

	// don't add this dependency, or we'll get aMutex. cycle in the graph, and
	// does_follow() won't terminate.

	// 检出环立即终止，没有释放业务锁再重试的路径。
	ceph_abort();  // actually, we should just die here.
      } else {
	ceph::BackTrace* bt = NULL;
        // 实例请求或全局配置任一开启才为新边保存调用栈。
        if (force_backtrace || lockdep_force_backtrace()) {
          bt = new ceph::ClibBackTrace(BACKTRACE_SKIP);
        }
        // 查环通过才登记从已持组到请求组的有向边。
        follows[p->first].set(id);
        follows_bt[p->first][id] = bt;
	lockdep_dout(10) << lock_names[p->first] << " -> " << name << " at" << dendl;
	//bt->print(*_dout);
      }
    }
  }
  // 离开依赖表临界区后调用方才真正尝试原生锁。
  pthread_mutex_unlock(&lockdep_mutex);
  return id;
}

// 成功取得原生锁后登记持有关系，区别于此前的请求顺序。
int lockdep_locked(const char *name, int id, bool force_backtrace)
{
  pthread_t p = pthread_self();

  pthread_mutex_lock(&lockdep_mutex);
  // 跟踪已关闭时走统一放锁出口。
  if (!g_lockdep)
    goto out;
  // 非阻塞尝试可能未调用取锁前钩子，此处也支持补登记。
  if (id < 0)
    id = _lockdep_register(name);

  lockdep_dout(20) << "_locked " << name << dendl;
  // 持有记录的栈与历史依赖边的栈分别管理。
  if (force_backtrace || lockdep_force_backtrace())
    held[p][id] = new ceph::ClibBackTrace(BACKTRACE_SKIP);
  else
    // 即使不采集栈也须保留键，供下一次取锁检查。
    held[p][id] = 0;
out:
  pthread_mutex_unlock(&lockdep_mutex);
  return id;
}

// 解锁时仅撤销当前持有关系，历史顺序保留到组注销。
int lockdep_will_unlock(const char *name, int id)
{
  pthread_t p = pthread_self();

  // 跟踪启用前取得的锁可能还没有编号。
  if (id < 0) {
    //id = lockdep_register(name);
    ceph_assert(id == -1);
    return id;
  }

  pthread_mutex_lock(&lockdep_mutex);
  // 关闭后不再访问线程持有记录。
  if (!g_lockdep)
    goto out;
  lockdep_dout(20) << "_will_unlock " << name << dendl;

  // don't assert.. lockdep may be enabled at any point in time
  //assert(held.count(p));
  //assert(held[p].count(id));

  // 允许缺少配对记录，释放可选栈后删除该组的持有键。
  delete held[p][id];
  held[p].erase(id);
out:
  pthread_mutex_unlock(&lockdep_mutex);
  return id;
}


