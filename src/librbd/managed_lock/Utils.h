// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_UTILS_H
#define CEPH_LIBRBD_MANAGED_LOCK_UTILS_H

#include "include/int_types.h"
#include <string>

namespace librbd {
namespace managed_lock {
namespace util {

// 返回取锁、查锁和更新 cookie 共用的内部标签常量引用。
const std::string &get_watcher_lock_tag();

// 从锁 cookie 提取观察句柄，只有返回真时才可使用输出值。
bool decode_lock_cookie(const std::string &tag, uint64_t *handle);
// 用已注册的非零观察句柄生成写入对象锁的 cookie。
std::string encode_lock_cookie(uint64_t watch_handle);

} // namespace util
} // namespace managed_lock
} // namespace librbd

#endif // CEPH_LIBRBD_MANAGED_LOCK_UTILS_H
