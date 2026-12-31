// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/*
 * This header file contains types required to integrate boost coroutines into
 * the OSD backend.
 *
 * - yield_token_t (pull_type): Is used by a coroutine to suspend execution (yield)
 * while waiting for an I/O operation to complete.
 * - resume_token_t (push_type): Is used by the completion callback to resume execution
 * once the I/O operations are complete.
 */

#pragma once
#include <memory>
#include <boost/coroutine2/all.hpp>

// 协程体借用此端交还控制权，恢复后从 yield 调用的下一句继续执行。
using yield_token_t = boost::coroutines2::coroutine<void>::pull_type;
// PrimaryLogPG 持有此端，首次调用进入协程，后续调用唤醒已挂起的协程。
using resume_token_t = boost::coroutines2::coroutine<void>::push_type;

// 允许 EC 优化且含 CALL 的请求在 do_op 中取得这对句柄，供后端同步读使用。
struct CoroHandles {
  // 引用指向协程栈，正常结束或 PG 停止协程时都要先清掉请求上的句柄。
  yield_token_t& yield;
  // EC 读回调仅在读者已挂起且能取得强引用时恢复，避免迟到的回调重入已销毁的协程。
  std::weak_ptr<resume_token_t> resume;
};

// 启动和读完成唤醒都按值接收有效的强引用，允许协程在本次调用中释放 PG 持有的那一份。
/**
 * Resume a coroutine through a reference of our own.
 *
 * A coroutine that finishes drops its owner's reference from inside its
 * own body (PrimaryLogPG::on_coroutine_complete()). When that is the
 * last reference, the push_coroutine is destroyed while its coroutine
 * still runs. Boost then cannot unwind the coroutine: it stays suspended
 * at its final jump back, and its stack (128 KiB) is never freed, one
 * stack for every coroutine op. Holding a reference across the resume
 * makes the last release happen here, on the caller's stack, which
 * unwinds the finished coroutine and frees its stack.
 */
inline void resume_coroutine(std::shared_ptr<resume_token_t> token)
{
  // 返回时可能只是再次挂起，正常路径由 on_coroutine_complete 将等待该协程的请求重新入队。
  (*token)();
}
