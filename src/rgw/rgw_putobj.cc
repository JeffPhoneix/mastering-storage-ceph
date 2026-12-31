// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_putobj.h"

namespace rgw::putobj {

// 从上次留下的尾部开始拼块，整块立即下传，只有显式刷新才送出短块。
int ChunkProcessor::process(bufferlist&& data, uint64_t offset)
{
  // 新输入紧接缓存的尾部，回推起点前先排除无符号减法下溢。
  ceph_assert(offset >= chunk.length());
  // offset 指向新数据的首字节，拼成的第一块还要覆盖之前暂存的字节。
  uint64_t position = offset - chunk.length();

  // 必须在接管输入前识别刷新请求，转移数据后原缓冲也会变空。
  const bool flush = (data.length() == 0);
  if (flush) {
    // 恰好按整块结束时只需向下游传递一次刷新信号。
    if (chunk.length() > 0) {
      // 尾块从回推得到的位置写起，避免在已接收的数据末端留下空洞。
      int r = Pipe::process(std::move(chunk), position);
      // 尾块转交失败就停止，不能再用后续刷新的结果覆盖错误。
      if (r < 0) {
        return r;
      }
    }
    // 刷新位置仍是全部输入的末端，RADOS 写入器在后续 drain 时才等齐在途写。
    return Pipe::process({}, offset);
  }
  // 把新输入的缓冲段接到上次余量之后，保持流内字节顺序。
  chunk.claim_append(data);

  // write each full chunk
  // 每轮消耗一个完整块，剩余不足一块的字节留给下一次输入。
  while (chunk.length() >= chunk_size) {
    bufferlist bl;
    // 从队首摘出本轮要交给下游的部分，未发送的后缀仍由本级持有。
    chunk.splice(0, chunk_size, &bl);

    // RADOS 写入器按条带内位置选择从零整写或按偏移续写。
    int r = Pipe::process(std::move(bl), position);
    // 已摘出的块不会放回缓存，返回错误时此前的写也可能仍在进行。
    if (r < 0) {
      return r;
    }
    // 下一块紧接刚交出的整块，与本次输入原来的起点无关。
    position += chunk_size;
  }
  // 即使本次只积攒了一个短块，输入也已全部接收。
  return 0;
}


// 先填完当前条带并刷新旧目标，再让生成器为剩余正文切换写入目标。
int StripeProcessor::process(bufferlist&& data, uint64_t offset)
{
  // 换算条带内偏移前检查下界，上界依赖上游按顺序连续送入数据。
  ceph_assert(offset >= bounds.first);

  // 空输入只结束当前缓冲，即便已经写到边界也无需生成新条带。
  const bool flush = (data.length() == 0);
  if (flush) {
    // 下游分块器按条带内的结束位置回推最后一个短块的起点。
    return Pipe::process({}, offset - bounds.first);
  }

  // 以字节计的剩余容量可以为零，例如原子写已在上层单独收齐头块。
  auto max = bounds.second - offset;
  // 只有放不下全部输入才换带，恰好填满时等下一批正文到来再切换。
  while (data.length() > max) {
    // 已在边界上时跳过切片，避免将零长切片误当作额外的刷新请求。
    if (max > 0) {
      bufferlist bl;
      // 只取能填满当前条带的前缀，跨界的后缀留在 data 中。
      data.splice(0, max, &bl);

      // 旧目标仍有效，按条带内偏移把前缀交给当前分块器。
      int r = Pipe::process(std::move(bl), offset - bounds.first);
      // 前缀处理失败时停止推进，后缀不能越过失败位置继续写入。
      if (r < 0) {
        return r;
      }
      // 流内偏移现在既是旧条带末端，也是未处理后缀的起点。
      offset += max;
    }

    // flush the current chunk
    // 生成器会替换分块器并改写目标，必须先把旧条带的短块交给旧目标。
    int r = Pipe::process({}, offset - bounds.first);
    // 刷新失败时不再推进清单，已交出的异步写由外层写入器收尾。
    if (r < 0) {
      return r;
    }
    // generate the next stripe
    uint64_t stripe_size;
    // 传入流内绝对位置，RADOS 实现据此推进清单并按新目标池重设块长。
    r = gen->next(offset, &stripe_size);
    // 生成器内部可能已推进清单，失败后直接上报，不在本级重试。
    if (r < 0) {
      return r;
    }
    // 尚有正文待写，新条带容量为零会让循环反复换带而无法消耗输入。
    ceph_assert(stripe_size > 0);

    // 仅在生成成功后更新区间，使后缀首字节在新条带内的偏移归零。
    bounds.first = offset;
    bounds.second = offset + stripe_size;

    // 新条带尚未接收数据，下一轮可使用它的全部容量。
    max = stripe_size;
  }

  // 防止把切分后耗尽的输入当作刷新信号，正常跨界时严格大于的条件会保留后缀。
  if (data.length() == 0) { // don't flush the chunk here
    return 0;
  }
  // 余下数据可全部放入当前条带，是否攒够整块由下游决定。
  return Pipe::process(std::move(data), offset - bounds.first);
}

} // namespace rgw::putobj
