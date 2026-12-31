// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_FUTURE_H
#define CEPH_JOURNAL_FUTURE_H

#include <iosfwd>
#include <string>

#include "include/ceph_assert.h"
#include "include/int_types.h"
#include "common/ref.h"

class Context;

namespace journal {

class FutureImpl;

// 追加操作的共享句柄，完成条件同时覆盖本条写入和前序追加。
class Future {
public:
  // 默认句柄为空，绑定实现后才能等待或查询结果。
  Future();
  // 副本观察同一次追加的结果。
  Future(const Future&);
  // 用另一次追加的共享状态替换当前引用。
  Future& operator=(const Future&);
  // 转移所持引用，移出后可用有效性接口检查。
  Future(Future&&);
  // 释放旧引用并接管来源句柄的状态。
  Future& operator=(Future&&);
  // 由记录器包装已接入前序链的实现对象。
  Future(ceph::ref_t<FutureImpl> future_impl);
  // 丢弃句柄本身不会触发刷写。
  ~Future();

  // 只检查是否绑定实现，不能据此判断写入完成。
  bool is_valid() const {
    return bool(m_future_impl);
  }

  // 主动请求刷写至本条，允许不提供完成回调。
  void flush(Context *on_safe);
  // 仅登记非空回调，已经完成时可在返回前调用。
  void wait(Context *on_safe);

  // 两路结果均已到达即为完成，失败也算完成。
  bool is_complete() const;
  // 只能在完成后读取本条与前序合并的返回码。
  int get_return_value() const;

private:
  // 日志器通过内部实现取得提交编号。
  friend class Journaler;
  friend std::ostream& operator<<(std::ostream&, const Future&);

  // 借出引用供日志器把追加结果关联到提交进度。
  const auto& get_future_impl() const {
    return m_future_impl;
  }

  // 共享引用使多个观察者无需复制回调队列。
  ceph::ref_t<FutureImpl> m_future_impl;
};

std::ostream &operator<<(std::ostream &os, const Future &future);

} // namespace journal

using journal::operator<<;

#endif // CEPH_JOURNAL_FUTURE_H
