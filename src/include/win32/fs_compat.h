/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// Those definitions allow handling information coming from Ceph and should
// not be passed to Windows functions.

#pragma once

// CephFS 在模式的文件类型位中用这个值标识符号链接。
#define S_IFLNK   0120000

// 先用 S_IFMT 去掉权限等无关位，避免同一类型因权限不同而比较失败。
#define S_ISTYPE(m, TYPE) ((m & S_IFMT) == TYPE)
// 判断传入的模式是否属于链接本身，调用前若已跟随链接，看到的将是目标类型。
#define S_ISLNK(m)  S_ISTYPE(m, S_IFLNK)
// may_hardlink 检查普通文件时，设置用户身份位会阻止非特权且非所有者的调用者创建硬链接。
#define S_ISUID     04000
// 同一检查中，设置组身份位须与组执行位同时置位才会触发这项限制。
#define S_ISGID     02000
// 目录置此位时，客户端对非特权删除者额外核对目录和目标的所有者。
#define S_ISVTX     01000

// Client::_flock 把共享和独占请求分别转换成整文件读锁和写锁，交给 MDS 仲裁。
#define LOCK_SH    1
#define LOCK_EX    2
// 此位可与锁操作组合，客户端先据此关闭阻塞等待，再剥离该位识别操作。
#define LOCK_NB    4
// 解锁沿用原文件句柄和锁所有者，转换为 F_UNLCK 发出。
#define LOCK_UN    8
// 以下强制锁及读写标志仅补齐常量，_flock 的操作分支不接受这些值，会返回 -EINVAL。
#define LOCK_MAND  32
#define LOCK_READ  64
#define LOCK_WRITE 128
#define LOCK_RW    192

// 让按目录定位的属性操作保留路径末尾的链接，中间分量仍可展开。
#define AT_SYMLINK_NOFOLLOW 0x100
// unlinkat 据此选择删除目录的路径，rmdir 也通过该标志复用入口。
#define AT_REMOVEDIR        0x200

// 一次路径遍历累计遇到的符号链接数超过此值时，客户端返回 -ELOOP。
#define MAXSYMLINKS  65000

// 打开请求用此位要求目标为目录，供客户端将本地打开标志转换为 Ceph 请求标志。
#define O_DIRECTORY 0200000
// 禁止打开时跟随末尾链接，Windows 分支遇到这样的链接会返回 -ELOOP。
#define O_NOFOLLOW  0400000

// 设置扩展属性时分别转为 Ceph 请求位，创建要求属性尚不存在，替换要求属性已经存在。
#define XATTR_CREATE  1
#define XATTR_REPLACE 2

// 保存 CephFS 权限检查使用的数值用户标识和组标识，不承担 Windows 安全标识符的转换。
typedef unsigned int uid_t;
typedef unsigned int gid_t;
