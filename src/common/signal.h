// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_SIGNAL_H
#define CEPH_COMMON_SIGNAL_H

#include <signal.h>
#include <sys/types.h>

#include <string>

// Returns a string showing the set of blocked signals for the calling thread.
// Other threads may have a different set (this is per-thread thing).
extern std::string signal_mask_to_str();

// Block a list of signals. If siglist == NULL, blocks all signals.
// If not, the list is terminated with a 0 element.
//
// On success, stores the old set of blocked signals in
// old_sigset. On failure, stores an invalid set of blocked signals in
// old_sigset.
// 在调用线程原掩码上追加屏蔽项，空指针选全部可屏蔽信号，首项为零的列表则不追加任何项。
extern void block_signals(const int *siglist, sigset_t *old_sigset);

// Restore the set of blocked signals. Will not restore an invalid set of
// blocked signals.
// 传入先前保存的完整掩码，恢复创建线程一方的状态不会改变新线程继承的副本。
extern void restore_sigset(const sigset_t *old_sigset);

// Unblock all signals. On success, stores the old set of blocked signals in
// old_sigset. On failure, stores an invalid set of blocked signals in
// old_sigset.
// 重新执行程序前解除调用线程的屏蔽，传空指针表示无需保存旧掩码。
extern void unblock_all_signals(sigset_t *old_sigset);

// Returns the path of the running executable, without the " (deleted)" marker
// the kernel appends once it is unlinked, so that a respawn execs whatever is
// at that path now rather than the image it is running. buff_length must not
// be zero.
// On success, returns the length of the path. On failure, or if the path does
// not fit, returns -1.
// 调用方提供非零字节容量，成功长度不含末尾空字符，返回负值时应另选路径。
extern ssize_t get_respawn_exe_path(char *path, size_t buff_length);

#endif
