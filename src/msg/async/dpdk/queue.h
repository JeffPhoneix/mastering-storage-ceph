/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_MSG_DPDK_QUEUE_H_
#define CEPH_MSG_DPDK_QUEUE_H_

#include <queue>

#include "circular_buffer.h"

// 以元素个数限制先进先出队列，调用者自行协调并发访问。
template <typename T>
class queue {
  // 环形缓冲负责存储，队列适配器只暴露队首取出和队尾插入。
  std::queue<T, circular_buffer<T>> _q;
  // 逻辑容量独立于底层已分配空间，零表示任何元素都不能入队。
  size_t _max;

 public:
  // 构造时只记录上限，不按该数目预建元素。
  explicit queue(size_t size): _max(size) {}

  // Push an item.
  //
  // Returns false if the queue was full and the item was not pushed.
  // 容量不足返回假，此时传入对象还未被移动。
  bool push(T&& a);

  // pops an item.
  // 取出并移交队首元素，调用前必须确认队列非空。
  T pop();

  // Consumes items from the queue, passing them to @func, until @func
  // returns false or the queue it empty
  //
  // Returns false if func returned false.
  // 声明按队首顺序消费的接口，回调返回假表示提前停止。
  template <typename Func>
  bool consume(Func&& func);

  // Returns true when the queue is empty.
  // 用于在取队首前排除空队列。
  bool empty() const;

  // Returns true when the queue is full.
  // 判断当前元素数是否已经达到逻辑容量。
  bool full() const;

  // 返回当前元素个数，不能据此推算底层占用字节数。
  size_t size() const { return _q.size(); }

  // Destroy any items in the queue
  // 丢弃所有未消费元素，保留原有容量上限。
  void clear() {
    // 每次弹出并析构一个队首对象，直到队列为空。
    while (!_q.empty()) {
      _q.pop();
    }
  }
};

// 尝试在容量允许时接管一个元素。
template <typename T>
inline bool queue<T>::push(T&& data) {
  // 检查通过后才移动实参，满队列不会覆盖旧元素。
  if (_q.size() < _max) {
    // 先把新对象放到队尾，再执行通知步骤。
    _q.push(std::move(data));
    // 每次成功插入都会调用这个通知入口，本文件未给出其定义。
    notify_not_empty();
    return true;
  } else {
    // 失败时由调用者决定重试或丢弃该对象。
    return false;
  }
}

// 从非空队列移走最早插入的元素。
template <typename T>
inline T queue<T>::pop() {
  // 先移出内容，以免弹出后队首引用失效。
  T data = std::move(_q.front());
  // 销毁移出后的槽内对象并腾出一个名额。
  _q.pop();
  return data;
}

// 直接查询底层队列，空与满在容量为零时可同时成立。
template <typename T>
inline bool queue<T>::empty() const {
  return _q.empty();
}

// 按元素数与构造时上限比较，底层能扩容也不会提高此上限。
template <typename T>
inline bool queue<T>::full() const {
  return _q.size() == _max;
}

#endif /* CEPH_MSG_DPDK_QUEUE_H_ */
