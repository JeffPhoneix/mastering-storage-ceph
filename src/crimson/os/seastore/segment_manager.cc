// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/segment_manager.h"
#include "crimson/os/seastore/segment_manager/block.h"
#include "crimson/os/seastore/logging.h"

#ifdef HAVE_ZNS
#include "crimson/os/seastore/segment_manager/zbd.h"
#endif


namespace crimson::os::seastore {

std::ostream& operator<<(std::ostream &out, Segment::segment_state_t s)
{
  using state_t = Segment::segment_state_t;
  switch (s) {
  case state_t::EMPTY:
    return out << "EMPTY";
  case state_t::OPEN:
    return out << "OPEN";
  case state_t::CLOSED:
    return out << "CLOSED";
  default:
    return out << "INVALID_SEGMENT_STATE!";
  }
}

// 在已经选定分段布局后，根据编译支持和介质类型实例化管理器。
seastar::future<crimson::os::seastore::SegmentManagerRef>
SegmentManager::get_segment_manager(
  const std::string& device,
  device_type_t dtype,
  device_id_t id)
{
  // 两种实现共用相同的设备入口解析规则。
  const std::string device_path = normalize_device_path(device);
// 编入分区支持且介质为 ZBD 时提前返回专用实现，保留原设备号。
#ifdef HAVE_ZNS
  if (dtype == device_type_t::ZBD) {
    co_return std::make_unique<segment_manager::zbd::ZBDSegmentManager>(
      device_path, dtype, id);
  }
#endif
  // 其余情况构造普通块分段管理器，实际传输驱动留到打开时选择。
  co_return std::make_unique<segment_manager::block::BlockSegmentManager>(
      device_path, dtype, id);
}
} // namespace crimson::os::seastore
