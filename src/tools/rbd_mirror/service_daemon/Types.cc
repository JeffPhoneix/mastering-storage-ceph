// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/service_daemon/Types.h"
#include <iostream>

namespace rbd {
namespace mirror {
namespace service_daemon {

// ServiceDaemon 通过 stringify 调用此重载，将告警级别写成 JSON 中的文本值。
std::ostream& operator<<(std::ostream& os, const CalloutLevel& callout_level) {
  // 只为列出的级别写入名称，未匹配的值不会追加任何字符。
  switch (callout_level) {
  case CALLOUT_LEVEL_INFO:
    os << "info";
    break;
  case CALLOUT_LEVEL_WARNING:
    os << "warning";
    break;
  case CALLOUT_LEVEL_ERROR:
    os << "error";
    break;
  }
  return os;
}

} // namespace service_daemon
} // namespace mirror
} // namespace rbd

