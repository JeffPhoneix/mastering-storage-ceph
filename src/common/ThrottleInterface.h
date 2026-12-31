// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>

// 抽象资源占用与归还，数量单位由调用方统一约定。
class ThrottleInterface {
public:
  // 允许经接口指针销毁具体限流器。
  virtual ~ThrottleInterface() {}
  /**
   * take the specified number of slots from the stock regardless the throttling
   * @param c number of slots to take
   * @returns the total number of taken slots
   */
  // 无需等待额度即可记入占用，具体实现可在禁用限流时跳过记账。
  virtual int64_t take(int64_t c = 1) = 0;
  /**
   * put slots back to the stock
   * @param c number of slots to return
   * @returns number of requests being hold after this
   */
  // 按取得时相同的单位归还，返回值语义须结合实现的禁用路径。
  virtual int64_t put(int64_t c = 1) = 0;
};
