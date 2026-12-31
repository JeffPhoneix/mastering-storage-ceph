// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/Utils.h"
#include "include/Context.h"
#include "include/stringify.h"

namespace journal {
namespace utils {

// 为读、写和裁剪生成一致的日志数据对象名。
std::string get_object_name(const std::string &prefix, uint64_t number) {
  // 前缀已包含分隔符，直接拼接绝对对象号。
  return prefix + stringify(number);
}

// 给同类实例使用的锁附加实例地址以区分名称。
std::string unique_lock_name(const std::string &name, void *address) {
  // 地址只用于标识锁实例，不改变锁的互斥范围。
  return name + " (" + stringify(address) + ")";
}

// 将底层异步结果转发给创建完成句柄时绑定的上下文。
void rados_ctx_callback(rados_completion_t c, void *arg) {
  // 用户参数必须指向仍存活的完成目标。
  Context *comp = reinterpret_cast<Context *>(arg);
  // 取实际操作结果完成通知，完成后上下文可能自行销毁。
  comp->complete(rados_aio_get_return_value(c));
}

} // namespace utils
} // namespace journal
