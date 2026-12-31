// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "log.h"

// 按 Ceph 子系统枚举的声明顺序展开名称，默认项使用 none，数组下标必须与枚举一致。
static std::array<seastar::logger, ceph_subsys_get_num()> loggers{
#define SUBSYS(name, log_level, gather_level) \
  seastar::logger(#name),
#define DEFAULT_SUBSYS(log_level, gather_level) \
  seastar::logger("none"),
  #include "common/subsys.h"
#undef SUBSYS
#undef DEFAULT_SUBSYS
};

namespace crimson {
// 所有调用点按子系统号复用已构造的 Seastar 日志器。
seastar::logger& get_logger(int subsys) {
  // 这里只断言上界，调用方仍须传入非负的有效编号。
  assert(subsys < ceph_subsys_max);
  return loggers[subsys];
}
}
