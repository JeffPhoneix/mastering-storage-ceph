// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "MDSCacheObject.h"
#include "MDSContext.h"
#include "common/Formatter.h"

std::string_view MDSCacheObject::generic_pin_name(int p) const {
  switch (p) {
    case PIN_REPLICATED: return "replicated";
    case PIN_DIRTY: return "dirty";
    case PIN_LOCK: return "lock";
    case PIN_REQUEST: return "request";
    case PIN_WAITER: return "waiter";
    case PIN_DIRTYSCATTERED: return "dirtyscattered";
    case PIN_AUTHPIN: return "authpin";
    case PIN_PTRWAITER: return "ptrwaiter";
    case PIN_TEMPEXPORTING: return "tempexporting";
    case PIN_CLIENTLEASE: return "clientlease";
    case PIN_DISCOVERBASE: return "discoverbase";
    case PIN_SCRUBQUEUE: return "scrubqueue";
    default: ceph_abort(); return std::string_view();
  }
}

// 在当前调用栈完成这批等待，MDSContext::complete 要求调用线程持有对应的 mds_lock。
void MDSCacheObject::finish_waiting(waitmask_t mask, int result) {
  // 单独保存本轮回调，重试请求时新登记的等待留给下一次通知。
  MDSContext::vec finished;
  // 先从对象摘下整批匹配项，避免回调重入时再次取到同一项。
  take_waiting(mask, finished);
  // 逐个调用 complete(result)，具体回调决定如何使用结果或重新分派请求。
  finish_contexts(g_ceph_context, finished, result);
}

void MDSCacheObject::dump(ceph::Formatter *f) const
{
  f->dump_bool("is_auth", is_auth());

  // Fields only meaningful for auth
  f->open_object_section("auth_state");
  {
    f->open_object_section("replicas");
    for (const auto &it : get_replicas()) {
      CachedStackStringStream css;
      *css << it.first;
      f->dump_int(css->strv(), it.second);
    }
    f->close_section();
  }
  f->close_section(); // auth_state

  // Fields only meaningful for replica
  f->open_object_section("replica_state");
  {
    f->open_array_section("authority");
    f->dump_int("first", authority().first);
    f->dump_int("second", authority().second);
    f->close_section();
    f->dump_unsigned("replica_nonce", get_replica_nonce());
  }
  f->close_section();  // replica_state

  f->dump_int("auth_pins", auth_pins);
  f->dump_bool("is_frozen", is_frozen());
  f->dump_bool("is_freezing", is_freezing());

#ifdef MDS_REF_SET
    f->open_object_section("pins");
    for(const auto& p : ref_map) {
      f->dump_int(pin_name(p.first), p.second);
    }
    f->close_section();
#endif
    f->dump_int("nref", ref);
}

/*
 * Use this in subclasses when printing their specialized
 * states too.
 */
void MDSCacheObject::dump_states(ceph::Formatter *f) const
{
  if (state_test(STATE_AUTH)) f->dump_string("state", "auth");
  if (state_test(STATE_DIRTY)) f->dump_string("state", "dirty");
  if (state_test(STATE_NOTIFYREF)) f->dump_string("state", "notifyref");
  if (state_test(STATE_REJOINING)) f->dump_string("state", "rejoining");
  if (state_test(STATE_REJOINUNDEF))
    f->dump_string("state", "rejoinundef");
}

// 只探测是否有等待者关心本次事件，保留原队列和引用。
bool MDSCacheObject::is_waiter_for(waitmask_t mask) {
  // 队列按顺序号索引，事件位存放在每条记录中。
  for ([[maybe_unused]] auto& [seq, waiter] : waiting) {
    // 例如同时等待读和稳定状态时，只查询读事件也能命中。
    if ((waiter.mask & mask).any()) {
      return true;
    }
  }
  // 空队列和所有事件位均不相交时都无需唤醒。
  return false;
}

// 按队列次序把命中的回调追加给调用方，由调用方安排完成时机。
void MDSCacheObject::take_waiting(waitmask_t mask, MDSContext::vec& ls) {
  // 原本为空时没有对应的 PIN_WAITER 可释放。
  if (waiting.empty()) {
    return;
  }
  // 顺序号与事件无关，命中后仍须检查后面的记录。
  for (auto it = waiting.begin(); it != waiting.end(); ) {
    auto& waiter = it->second;
    // 任一事件到达就摘下整条记录，其余事件随后到达也不会重复完成它。
    if ((waiter.mask & mask).any()) {
      // 先交出回调指针，再删除持有它的队列项。
      ls.push_back(waiter.c);
      // erase 返回下一条尚未检查的记录。
      it = waiting.erase(it);
    } else {
      // 未命中项保留原顺序号，继续等自己的事件。
      ++it;
    }
  }
  // 只有取走最后一项才撤销整条队列共用的引用。
  if (waiting.empty()) {
    put(PIN_WAITER);
    // 释放空容器的内部存储，已移入 ls 的回调仍由调用方负责。
    waiting.clear(); // free internal map
  }
}

// 所有对象共用序号来源，首次有序登记先递增到一，零留给普通等待。
uint64_t MDSCacheObject::last_wait_seq = 0;
