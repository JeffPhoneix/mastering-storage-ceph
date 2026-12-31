// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <boost/iterator/counting_iterator.hpp>
#include <seastar/core/future.hh>

#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"

#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/osd/exceptions.h"
#include "device.h"

namespace crimson::os::seastore {

using std::vector;

// 可写段用分片内非线程安全引用计数共享，引用寿命与段状态分开管理。
class Segment : public boost::intrusive_ref_counter<
  Segment,
  boost::thread_unsafe_counter>{
public:

  // 记录物理段能否分配或继续写入，关闭后仍可能保存有效数据。
  enum class segment_state_t : uint8_t {
    // 空段可供后续分配。
    EMPTY = 0,
    // 打开后按段内写指针约束接收写入。
    OPEN = 1,
    // 关闭后停止追加，仍需显式释放才能重新分配。
    CLOSED = 2
  };

  // 返回同时包含设备号和设备内编号的物理段标识。
  /**
   * get_segment_id
   */
  virtual segment_id_t get_segment_id() const = 0;

  // 返回下一次允许写入的最小段内字节偏移，不代表已提交位置。
  /**
   * min next write location
   */
  virtual segment_off_t get_write_ptr() const = 0;

  // 返回该段可写字节上限，分区设备须考虑实际容量。
  /**
   * max capacity
   */
  virtual segment_off_t get_write_capacity() const = 0;

  // 封段时可报告设备故障、无效请求或段不存在。
  /**
   * close
   *
   * Closes segment for writes.  Won't complete until
   * outstanding writes to this segment are complete.
   */
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent>;
  // 等待封段操作结束，成功不表示段内数据已回收。
  virtual close_ertr::future<> close() = 0;


  // 写接口区分地址或对齐错误、段已关闭、容量不足及介质故障。
  /**
   * write
   *
   * @param offset offset of write, must be aligned to <> and >= write pointer, advances
   *               write pointer
   * @param bl     buffer to write, will be padded if not aligned
  */
  using write_ertr = crimson::errorator<
    crimson::ct_error::input_output_error, // media error or corruption
    crimson::ct_error::invarg,             // if offset is < write pointer or misaligned
    crimson::ct_error::ebadf,              // segment closed
    crimson::ct_error::enospc              // write exceeds segment size
    >;
  // 按段内字节偏移写入，普通块实现要求长度已对齐并在提交前推进写指针。
  virtual write_ertr::future<> write(
    segment_off_t offset, ceph::bufferlist bl) = 0;

  // 严格顺序写设备需要推进到目标偏移，普通块实现可直接完成。
  /**
   * advance_wp
   *
   * advance the segment write pointer,
   * needed when writing at wp is strictly implemented. ex: ZBD backed segments
   * @param offset: advance write pointer till the given offset
   */
  virtual write_ertr::future<> advance_wp(
    segment_off_t offset) = 0;

  // 最后一个引用释放时销毁对象，封段由显式关闭负责。
  virtual ~Segment() {}
};
// 异步写入方可用引用保持段对象存活。
using SegmentRef = boost::intrusive_ptr<Segment>;

std::ostream& operator<<(std::ostream& out, Segment::segment_state_t);

// 物理地址对象占用的字节数，区别于设备块大小。
constexpr size_t PADDR_SIZE = sizeof(paddr_t);
class SegmentManager;

// 设备工厂把具体管理器的所有权交给调用方。
using SegmentManagerRef = std::unique_ptr<SegmentManager>;

// 在通用设备读接口上增加按段分配、打开和回收能力。
class SegmentManager : public Device {
public:
  // 将路径、介质与编号传给设备基类，几何参数由具体实现加载。
  SegmentManager(
    const std::string &path,
    device_type_t dtype,
    device_id_t id)
    : Device(path, dtype, id) {}
  // 所有分段管理器都向事务管理器报告同一后端类型。
  backend_type_t get_backend_type() const final {
    return backend_type_t::SEGMENTED;
  }

  // 开段除介质故障外还可能拒绝非法或不存在的段。
  using open_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent>;
  // 按物理段号取得写入句柄，区别于设备级挂载。
  virtual open_ertr::future<SegmentRef> open(segment_id_t id) = 0;

  // 释放时保留地址、状态检查与设备写回错误。
  using release_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent>;
  // 整段不再需要时交还后端，等待设备状态变更完成。
  virtual release_ertr::future<> release(segment_id_t id) = 0;

  /* Methods for discovering device geometry, segmentid set, etc */
  // 返回段内可用字节数，分区设备使用段容量而非物理区跨度。
  virtual segment_off_t get_segment_size() const = 0;
  // 默认按当前分片的可用容量折算段数。
  virtual device_segment_id_t get_num_segments() const {
    // 容量必须恰好容纳整数段，防止尾部不足一段仍被寻址。
    ceph_assert(get_available_size() % get_segment_size() == 0);
    return ((device_segment_id_t)(get_available_size() / get_segment_size()));
  }

  // 允许释放派生管理器持有的实例资源。
  virtual ~SegmentManager() {}

  // 选择分段介质实现，调用者仍需启动并格式化或挂载设备。
  static seastar::future<SegmentManagerRef>
  get_segment_manager(
    const std::string &device,
    device_type_t dtype,
    device_id_t id);
};

}
