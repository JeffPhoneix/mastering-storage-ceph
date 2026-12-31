// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "include/rados/librados.hpp"
#include "client.h"
#include "ops.h"

namespace cls::cmpomap {

// 在调用方的复合操作中追加一项要求所有键都通过的检查。
int cmp_vals(librados::ObjectOperation& op,
             Mode mode, Op comparison, ComparisonMap values,
             std::optional<ceph::bufferlist> default_value)
{
  // 只限制本次比较的键数，恰好达到上限仍可追加。
  if (values.size() > max_keys) {
    // 此时尚未修改 op，调用方应停止依赖本次检查的后续写入。
    return -E2BIG;
  }
  // 组装只读方法的请求体，比较发生在对象所在的 OSD。
  cmp_vals_op call;
  // 指定整批输入和右值的解释方式。
  call.mode = mode;
  // 固定输入在左的比较关系，服务端对每个键复用。
  call.comparison = comparison;
  // 移交按值接收的键表，保留每个键对应的左操作数。
  call.values = std::move(values);
  // 保留默认值是否存在的区别，空缓冲区也可以是显式默认值。
  call.default_value = std::move(default_value);

  bufferlist in;
  // 把检查条件按服务端读取顺序编码为方法入参。
  encode(call, in);
  // 只追加类调用，调用方还需提交 op 并检查执行结果。
  op.exec(method::cmp_vals, in);
  // 此处无法得知服务端是否会返回 -ECANCELED。
  return 0;
}

// 在写操作中追加按键筛选的更新，比较值同时充当候选新值。
int cmp_set_vals(librados::ObjectWriteOperation& op,
                 Mode mode, Op comparison, ComparisonMap values,
                 std::optional<ceph::bufferlist> default_value)
{
  // 按候选键总数检查上限，此时还不知道哪些键会通过。
  if (values.size() > max_keys) {
    // 超限时不追加任何候选键。
    return -E2BIG;
  }
  // 条件更新与只读检查各有独立的请求类型。
  cmp_set_vals_op call;
  // 选择字节比较或整数比较，写回时仍沿用原始输入。
  call.mode = mode;
  // 例如 GT 要求候选值严格大于右值。
  call.comparison = comparison;
  // 键表同时携带筛选条件和写回内容，无需另传新值表。
  call.values = std::move(values);
  // 缺键时用此值作比较基准，未提供则跳过该键。
  call.default_value = std::move(default_value);

  bufferlist in;
  // 把候选值和可选基准一起交给对象类。
  encode(call, in);
  // 将读旧值再筛选写入的步骤封装在同一次类调用中。
  op.exec(method::cmp_set_vals, in);
  // 返回零只确认追加成功，无法据此统计实际更新数。
  return 0;
}

// 追加条件删除，让服务端按执行时读到的值判断哪些键可删。
int cmp_rm_keys(librados::ObjectWriteOperation& op,
                Mode mode, Op comparison, ComparisonMap values)
{
  // 即使某些键可能不存在，它们仍占用本次请求的键数额度。
  if (values.size() > max_keys) {
    // 超限直接返回，原有写操作中不会加入删除指令。
    return -E2BIG;
  }
  // 删除请求只携带目标键及比较条件，没有缺键默认值。
  cmp_rm_keys_op call;
  // 指定如何解释输入和已存值。
  call.mode = mode;
  // 例如 GTE 允许删除时间戳等于或早于输入的记录。
  call.comparison = comparison;
  // 每项的值仅供比较，命中后只需删除对应键。
  call.values = std::move(values);

  bufferlist in;
  // 将删除条件编码到本次调用的输入缓冲区。
  encode(call, in);
  // 调用方提交写操作后，OSD 才会读取并筛选这些键。
  op.exec(method::cmp_rm_keys, in);
  // 追加成功不提供删除数量，也不代表事务已完成。
  return 0;
}

} // namespace cls::cmpomap
