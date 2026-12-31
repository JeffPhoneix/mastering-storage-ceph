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

#ifndef OP_QUEUE_H
#define OP_QUEUE_H

#include "include/msgr.h"
#include "osd/osd_types.h"

#include <list>
#include <functional>

namespace ceph {
  class Formatter;
}

/**
 * Abstract class for all Op Queues
 *
 * In order to provide optimized code, be sure to declare all
 * virtual functions as final in the derived class.
 */

// 队列接收可移动的任务 T，键 K 决定同级轮转和批量撤销的范围，调用方负责串行访问。
template <typename T, typename K>
class OpQueue {
public:
  // Ops of this class should be deleted immediately. If out isn't
  // nullptr then items should be added to the front in
  // front-to-back order. The typical strategy is to visit items in
  // the queue in *reverse* order and to use *push_front* to insert
  // them into out.
  // 只撤下仍在排队的同键任务，传入输出链表可接管它们并归还外部配额。
  virtual void remove_by_class(K k, std::list<T> *out) = 0;

  // Enqueue op in the back of the strict queue
  // 严格队列先于普通任务获选，同级同键的新任务排在末尾。
  virtual void enqueue_strict(K cl, unsigned priority, T &&item) = 0;

  // Enqueue op in the front of the strict queue
  // 在指定严格级别的本键队首插入，仍须等待该键轮到。
  virtual void enqueue_strict_front(K cl, unsigned priority, T &&item) = 0;

  // Enqueue op in the back of the regular queue
  // 普通任务同时提供优先级与调度成本，具体实现决定如何计费。
  virtual void enqueue(K cl, unsigned priority, unsigned cost, T &&item) = 0;

  // Enqueue the op in the front of the regular queue
  // 重新排到同键普通任务之前，保留参与成本调度所需的参数。
  virtual void enqueue_front(
    K cl, unsigned priority, unsigned cost, T &&item) = 0;

  // Returns if the queue is empty
  // 两种队列都排空才可让消费者进入等待。
  virtual bool empty() const = 0;

  // Return an op to be dispatch
  // 调用前须确认非空，取回任务后由消费者执行或丢弃。
  virtual T dequeue() = 0;

  // Formatted output of the queue
  virtual void dump(ceph::Formatter *f) const = 0;

  // Human readable brief description of queue and relevant parameters
  virtual void print(std::ostream &f) const = 0;

  // Get the type of OpQueue implementation
  // 返回具体调度策略的枚举，供上层区分实现。
  virtual op_queue_type_t get_type() const = 0;

  // Don't leak resources on destruction
  // 经接口指针销毁时也要释放派生队列中尚未取出的节点。
  virtual ~OpQueue() {};
};

#endif
