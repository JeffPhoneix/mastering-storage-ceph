// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "crimson/os/seastore/seastore_types.h"
#include "include/buffer_fwd.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/transaction.h"

#include "crimson/common/layout.h"
#include "include/buffer.h"
#include "crimson/os/seastore/device.h"

namespace crimson::os::seastore {

// 描述一次多区间分配结果中的一段连续空间。
struct alloc_paddr_result {
  // 起点携带设备编号和该设备内的字节偏移。
  paddr_t start;
  // 此连续区间的字节长度，多个结果的长度之和对应请求量。
  extent_len_t len;
};

// 描述分配器对区间的占用判断，详细跟踪时还能识别预留状态。
enum class rbm_extent_state_t {
  // 空闲区间可供新的分配请求选用。
  FREE,		// not allocated
  // 已从空闲空间取出，但事务尚未完成分配确认。
  RESERVED,	// extent is reserved by alloc_new_extent, but is not persistent
  // 分配已确认，关闭详细跟踪时未单独识别的预留区也可能归入此类。
  ALLOCATED,	// extent is persistent
};

class Device;
// 去掉设备号后在单台设备内使用的绝对字节偏移。
using rbm_abs_addr = uint64_t;
// 零是设备地址空间原点，可分配数据区还需避开保留区域。
constexpr rbm_abs_addr RBM_START_ADDRESS = 0;
// 按物理区间管理随机块分配、提交确认及空间归还。
class RandomBlockManager {
public:

  // 读取可报告设备故障、无效参数、地址缺失或范围越界。
  using read_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent,
    crimson::ct_error::erange>;
  // 按目标缓冲区的长度读取，调用方保留目标到完成。
  virtual read_ertr::future<> read(paddr_t addr, bufferptr &buffer) = 0;

  // 写入还能区分无效句柄与空间不足，供调用方识别失败阶段。
  using write_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::ebadf,
    crimson::ct_error::enospc,
    crimson::ct_error::erange
    >;
  // 按值接收源缓冲区，具体实现核对分片范围后移交设备。
  virtual write_ertr::future<> write(paddr_t addr, bufferptr buf) = 0;

  // 打开时使用设备布局初始化分配器，错误通过异步结果传递。
  using open_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent>;
  // 使管理器具备为当前分片分配区间的条件。
  virtual open_ertr::future<> open() = 0;

  // 关闭时保留无效请求和设备 I/O 失败两种结果。
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg>;
  // 具体实现结束分配器使用后等待设备关闭。
  virtual close_ertr::future<> close() = 0;

  // 异步分配结果可区分容量不足、参数错误和 I/O 失败。
  using allocate_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enospc
    >;
  // 单区间异步结果只携带起点，下面的同步接口直接返回地址。
  using allocate_ret = allocate_ertr::future<paddr_t>;
  // allocator, return start addr of allocated blocks
  // 请求连续的指定字节数，块管理器找不到满足条件的区间时返回空地址。
  virtual paddr_t alloc_extent(size_t size) = 0;

  // 多区间请求分别保存各个连续片段的地址和长度。
  using allocate_ret_bare = std::list<alloc_paddr_result>;
  // 需要异步交付时用同一分配错误集合包装结果列表。
  using allo_extents_ret = allocate_ertr::future<allocate_ret_bare>;
  // 按提示位置尝试凑足请求字节数，块管理器以空列表表示失败。
  virtual allocate_ret_bare alloc_extents(size_t size, paddr_t hint) = 0;

  // 恢复已有分配时将对应字节范围从可用空间中扣除。
  virtual void mark_space_used(paddr_t paddr, size_t len) = 0;
  // 归还指定物理区间，更新的是分配器状态，不要求擦除介质。
  virtual void mark_space_free(paddr_t paddr, size_t len) = 0;

  // 事务确认分配后结束预留跟踪，区间仍保持占用。
  virtual void complete_allocation(paddr_t addr, size_t size) = 0;

  // 返回当前分片数据区的总字节数，排除前面的日志区域。
  virtual size_t get_size() const = 0;
  // 以字节给出分配和读写使用的块粒度。
  virtual extent_len_t get_block_size() const = 0;
  // 返回可用块数，换算空闲字节数时还须乘块大小。
  virtual uint64_t get_free_blocks() const = 0;
  // 回收器用设备号匹配物理地址和管理器。
  virtual device_id_t get_device_id() const = 0;
  // 借用所属设备的存储身份信息。
  virtual const seastore_meta_t &get_meta() const = 0;
  // 返回底层设备的非拥有指针，管理器不转交设备所有权。
  virtual Device* get_device() = 0;
  // 返回可分配数据区起点，供回收路径排除前面的日志区。
  virtual paddr_t get_start() = 0;
  // 查询给定字节范围的状态，能否识别预留取决于分配器跟踪模式。
  virtual rbm_extent_state_t get_extent_state(paddr_t addr, size_t size) = 0;
  // 返回分片预留的日志字节数。
  virtual size_t get_journal_size() const = 0;
  // 由持有基类指针的设备组销毁具体管理器。
  virtual ~RandomBlockManager() {}
#ifdef UNIT_TESTS_BUILT
  virtual void prefill_fragmented_device() = 0;
#endif
};
// 加入设备组时移交管理器的独占所有权。
using RandomBlockManagerRef = std::unique_ptr<RandomBlockManager>;

// 在已选定目标设备后提取随机块地址中的设备内偏移。
inline rbm_abs_addr convert_paddr_to_abs_addr(const paddr_t& paddr) {
  // 输入须是块地址，不能用段内偏移替代。
  const blk_paddr_t& blk_addr = paddr.as_blk_paddr();
  return blk_addr.get_device_off();
}

// 将分配器返回的字节偏移和设备号重新组合成可路由的物理地址。
inline paddr_t convert_abs_addr_to_paddr(rbm_abs_addr addr, device_id_t d_id) {
  return paddr_t::make_blk_paddr(d_id, addr);
}

namespace random_block_device {
  class RBMDevice;
}

// 依据介质类型构造随机块设备并将外部编号映射到对应编号范围。
seastar::future<std::unique_ptr<random_block_device::RBMDevice>> 
get_rb_device(const std::string &device, device_type_t dtype, device_id_t id);

std::ostream &operator<<(std::ostream &out, const rbm_extent_state_t &state);
}

