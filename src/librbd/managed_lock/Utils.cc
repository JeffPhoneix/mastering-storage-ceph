// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/ceph_assert.h"
#include "librbd/managed_lock/Utils.h"
#include <sstream>

namespace librbd {
namespace managed_lock {
namespace util {

namespace {

// 每个持有者的 cookie 用此前缀标明句柄的编码方式。
const std::string WATCHER_LOCK_COOKIE_PREFIX = "auto";
// 同一把锁的持有者共用此标签，以便识别内部锁。
const std::string WATCHER_LOCK_TAG("internal");

} // anonymous namespace

// 向构造锁操作和校验查询结果的代码提供同一个标签。
const std::string &get_watcher_lock_tag() {
  return WATCHER_LOCK_TAG;
}

// 参数 tag 实际传入的是持有者的 cookie，按空白分隔读取前缀和数值。
bool decode_lock_cookie(const std::string &tag, uint64_t *handle) {
  std::string prefix;
  std::istringstream ss(tag);
  // 读取失败或前缀不符都拒绝识别，即使句柄已被写入也不能采用。
  if (!(ss >> prefix >> *handle) || prefix != WATCHER_LOCK_COOKIE_PREFIX) {
    return false;
  }
  // 此处未检查流尾或非零约束，带尾随文本的数值也可能通过。
  return true;
}

// 将当前观察注册与对象锁关联，供其他客户端从锁记录找回观察句柄。
std::string encode_lock_cookie(uint64_t watch_handle) {
  // 零表示尚无有效注册，调用方须先等观察者注册完成。
  ceph_assert(watch_handle != 0);
  std::ostringstream ss;
  // 前缀和十进制句柄之间写一个空格，与流式解码对应。
  ss << WATCHER_LOCK_COOKIE_PREFIX << " " << watch_handle;
  return ss.str();
}

} // namespace util
} // namespace managed_lock
} // namespace librbd


