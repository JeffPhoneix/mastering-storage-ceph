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



#ifndef CEPH_LRU_H
#define CEPH_LRU_H

#include <math.h>
#include <stdint.h>

#include "common/config.h"
#include "xlist.h"

// 缓存对象自带一个链表节点，同一时刻只能挂在一个队列中。
class LRUObject {
public:
  // 让链表节点直接指回所属对象，移动节点无需另行分配。
  LRUObject() : lru_link(this) {}
  // 对象先于缓存销毁时负责自行摘链。
  virtual ~LRUObject();

  // pin/unpin item in cache
  // 固定只记录有无，客户端目录项在持有客户端锁且引用数升至二时调用。
  void lru_pin();
  // 解除固定后，已被扫描跳过的对象要重新参与淘汰。
  void lru_unpin();
  // 此处只看固定标记，不能据此判断对象是否仍在缓存中。
  bool lru_is_expireable() const { return !lru_pinned; }

  friend class LRU;
private:
  // 空指针表示尚未入队或已经摘链。
  class LRU *lru{};
  // 三段队列共用这个节点，所在链表决定对象当前的位置。
  xlist<LRUObject *>::item lru_link;
  // 离队时仍保留固定状态，重新插入时会重新计数。
  bool lru_pinned = false;
};

// 调用方负责串行化链表和计数变更，缓存本身不持有对象的释放权。
class LRU {
public:
  // 总数包含暂时无法淘汰的尾部对象。
  uint64_t lru_get_size() const { return lru_get_top()+lru_get_bot()+lru_get_pintail(); }
  // 热段长度也可能包含尚未扫描到的固定对象。
  uint64_t lru_get_top() const { return top.size(); }
  // 冷段尾部是首次查找淘汰候选的位置。
  uint64_t lru_get_bot() const{ return bottom.size(); }
  // 这里只统计已被扫描移出的固定对象。
  uint64_t lru_get_pintail() const { return pintail.size(); }
  // 固定总数覆盖三段，计算分界时从总数扣除。
  uint64_t lru_get_num_pinned() const { return num_pinned; }

  // 将目标比例限制在零到一之间，下一次调整时才实际移动节点。
  void lru_set_midpoint(double f) { midpoint = fmin(1.0, fmax(0.0, f)); }
  
  // 逐项解除归属，保留对象本身及其固定标记。
  void lru_clear() {
    // 摘链可能触发重新平衡，因此每轮重新取队首。
    while (!top.empty()) {
      lru_remove(top.front());
    }
    // 继续清理分界以下的剩余节点。
    while (!bottom.empty()) {
      lru_remove(bottom.front());
    }
    // 已隔离的固定节点也必须清掉，才能结清计数。
    while (!pintail.empty()) {
      lru_remove(pintail.front());
    }
    // 三段均为空时不应再有属于本缓存的固定项。
    ceph_assert(num_pinned == 0);
  }

  // insert at top of lru
  // 新近访问的对象先放到热段最前端。
  void lru_insert_top(LRUObject *o) {
    // 已挂链对象必须走移动路径，否则会重复计入固定总数。
    ceph_assert(!o->lru);
    // 建立反向关联，供对象自行固定或析构时找到缓存。
    o->lru = this;
    top.push_front(&o->lru_link);
    // 入队前就可能已固定，此时补记一次。
    if (o->lru_pinned) num_pinned++;
    // 按新的可淘汰数量重新确定分界。
    adjust();
  }

  // insert at mid point in lru
  // 从冷段头部插入，使对象排在热段之后、原冷段之前。
  void lru_insert_mid(LRUObject *o) {
    // 只接受尚未归属任何缓存的对象。
    ceph_assert(!o->lru);
    o->lru = this;
    bottom.push_front(&o->lru_link);
    // 已固定对象计入总长，但不扩大可淘汰基数。
    if (o->lru_pinned) num_pinned++;
    adjust();
  }

  // insert at bottom of lru
  // 将新对象置于冷段末端，优先接受淘汰检查。
  void lru_insert_bot(LRUObject *o) {
    // 已入队的对象应通过尾部触碰操作移位。
    ceph_assert(!o->lru);
    o->lru = this;
    bottom.push_back(&o->lru_link);
    // 先算入已有的固定标记，再按可淘汰数量平衡。
    if (o->lru_pinned) num_pinned++;
    adjust();
  }

  // remove an item
  // 摘下并返回原对象，重连时调用方可以把跳过的目录项重新插入。
  LRUObject *lru_remove(LRUObject *o) {
    // 已经离队就直接返回，避免重复扣减。
    if (!o->lru) return o;
    auto list = o->lru_link.get_list();
    // 验证节点确实属于当前缓存的三段之一。
    ceph_assert(list == &top || list == &bottom || list == &pintail);
    // 先脱离实际链表，再结清固定计数并撤销反向关联。
    o->lru_link.remove_myself();
    if (o->lru_pinned) num_pinned--;
    o->lru = nullptr;
    // 重新平衡时总长和固定数都已排除此对象。
    adjust();
    return o;
  }

  // touch item -- move to head of lru
  // 普通访问把对象提升到热段头部，也接受首次入队。
  bool lru_touch(LRUObject *o) {
    // 新对象需同时建立归属并登记固定状态。
    if (!o->lru) {
      lru_insert_top(o);
    } else {
      // 已在队内时只允许在本缓存内部迁移。
      ceph_assert(o->lru == this);
      auto list = o->lru_link.get_list();
      ceph_assert(list == &top || list == &bottom || list == &pintail);
      // 移动原节点而不改变固定总数，即使它原本在隔离队列中。
      top.push_front(&o->lru_link);
      adjust();
    }
    return true;
  }

  // touch item -- move to midpoint (unless already higher)
  // 只把冷对象提升到分界，避免降低已有热对象的优先级。
  bool lru_midtouch(LRUObject *o) {
    // 新对象直接按中点插入规则登记。
    if (!o->lru) {
      lru_insert_mid(o);
    } else {
      ceph_assert(o->lru == this);
      auto list = o->lru_link.get_list();
      ceph_assert(list == &top || list == &bottom || list == &pintail);
      // 已在热段时保持原位，返回假表示没有执行提升。
      if (list == &top) return false;
      // 冷段或隔离队列中的原节点移到冷段头部。
      bottom.push_front(&o->lru_link);
      adjust();
    }
    return true;
  }

  // touch item -- move to bottom
  // 将对象放到优先淘汰的位置，解除尾部固定时也走这里。
  bool lru_bottouch(LRUObject *o) {
    // 尚未关联缓存时需要完整执行插入。
    if (!o->lru) {
      lru_insert_bot(o);
    } else {
      ceph_assert(o->lru == this);
      auto list = o->lru_link.get_list();
      ceph_assert(list == &top || list == &bottom || list == &pintail);
      // 复用已有节点移到队尾，不再次登记固定数。
      bottom.push_back(&o->lru_link);
      adjust();
    }
    return true;
  }

  // 让此前跳过的对象重新参与排序，保持各自的固定标记。
  void lru_touch_entire_pintail() {
    // promote entire pintail to the top lru
    // 每次从隔离队首摘一个，接到热段末尾。
    while (pintail.size() > 0) {
      top.push_back(&pintail.front()->lru_link);
      // 每次接入后立即平衡，刚移入的对象仍可能降到冷段。
      adjust();
    }
  }

  // expire -- expire a single item
  // 查找只返回仍挂链的候选，扫描过程中会改变固定节点的位置。
  LRUObject *lru_get_next_expire() {
    // 先应用最新分界比例，再从较冷的一段开始。
    adjust();
    // look through tail of bot
    // 自冷段尾部向前找，连续固定项逐个转移到隔离队列。
    while (bottom.size()) {
      LRUObject *p = bottom.back();
      // 找到可淘汰项就停，调用方此时仍能通过原链表访问它。
      if (!p->lru_pinned) return p;

      // move to pintail
      // 移走固定项后下一轮才会看到更靠前的节点。
      pintail.push_front(&p->lru_link);
    }

    // ok, try head then
    // 冷段耗尽后按相同规则从热段末尾继续。
    while (top.size()) {
      LRUObject *p = top.back();
      // 即使对象位于热段，只要没有固定也可成为候选。
      if (!p->lru_pinned) return p;

      // move to pintail
      // 已检查的固定项不再占据下一次扫描的起点。
      pintail.push_front(&p->lru_link);
    }
    
    // no luck!
    // 全部固定时也会返回空指针，此时缓存总长可能非零。
    return NULL;
  }
  
  // 与仅查找不同，这个入口在返回前就解除候选的缓存归属。
  LRUObject *lru_expire() {
    LRUObject *p = lru_get_next_expire();
    // 找不到候选就不做摘链，调用方可结束本轮回收。
    if (p) 
      return lru_remove(p);
    return NULL;
  }

protected:
  // adjust top/bot balance, as necessary
  // 通过移动分界两侧相邻节点调整长度，保留整体先后顺序。
  void adjust() {
    // 当前热段长度按实际节点数计算，包含其中的固定项。
    uint64_t toplen = top.size();
    // 目标热段长度按未固定总数乘比例后截去小数。
    uint64_t topwant = (midpoint * (double)(lru_get_size() - num_pinned));
    /* move items from below midpoint (bottom) to top: move midpoint forward */
    // 热段不足时从冷段头部依次补到热段尾部。
    for (uint64_t i = toplen; i < topwant; i++) {
      top.push_back(&bottom.front()->lru_link);
    }
    /* or: move items from above midpoint (top) to bottom: move midpoint backwards */
    // 热段过长时反向移动，隔离队列不参与平衡。
    for (uint64_t i = toplen; i > topwant; i--) {
      bottom.push_front(&top.back()->lru_link);
    }
  }

  // 仅统计仍属于本缓存且已固定的对象。
  uint64_t num_pinned = 0;
  // 默认以未固定对象数的六成作为热段目标。
  double midpoint = 0.6;

  friend class LRUObject;
private:
  // 侵入式链表只链接对象内已有的节点。
  using LRUList = xlist<LRUObject*>;
  // 依次保存热段、冷段及扫描时跳过的固定对象。
  LRUList top, bottom, pintail;
};

// 析构时若仍归属缓存，须在内嵌节点失效前完成摘链。
inline LRUObject::~LRUObject() {
  if (lru) {
    lru->lru_remove(this);
  }
}

// 对尚未入队的对象仅设置标记，入队时再计数。
inline void LRUObject::lru_pin() {
  // 只有已入队且首次固定才改变缓存统计。
  if (lru && !lru_pinned) {
    lru->num_pinned++;
  }
  lru_pinned = true;
}

// 解除固定可能使原先隔离的对象成为下一次淘汰候选。
inline void LRUObject::lru_unpin() {
  // 重复解除或已离队时都不能扣减缓存计数。
  if (lru && lru_pinned) {
    lru->num_pinned--;

    // move from pintail -> bot
    // 只有隔离项需要移回冷段，其他对象保留当前位置。
    if (lru_link.get_list() == &lru->pintail) {
      // 重排前已扣减固定总数，计算热段目标时会把刚解除固定的对象计入基数。
      lru->lru_bottouch(this);
    }
  }
  // 无论是否入队都清除标记，后续重新插入也保持可淘汰。
  lru_pinned = false;
}

#endif
