// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/segment_manager.h"
#include "crimson/os/seastore/record_scanner.h"

namespace crimson::os::seastore {

// 用设备号路由段操作，并为日志重放和回收扫描提供分段读取。
class SegmentManagerGroup : public RecordScanner {
public:
  // 建组时先分配可按设备号直接访问的槽位。
  SegmentManagerGroup() {
    // 未注册的设备保留空指针，组不拥有具体设备。
    segment_managers.resize(DEVICE_ID_MAX, nullptr);
  }

  // 借出已登记的编号集合，供调用方建立设备到段提供者的映射。
  const std::set<device_id_t>& get_device_ids() const {
    return device_ids;
  }

  // 按设备号顺序返回非拥有指针列表，不包含空槽。
  std::vector<SegmentManager*> get_segment_managers() const {
    // 调用时必须已有至少一个管理器。
    assert(device_ids.size());
    std::vector<SegmentManager*> ret;
    // 只遍历已登记的设备号，允许编号不连续。
    for (auto& device_id : device_ids) {
      auto segment_manager = segment_managers[device_id];
      // 交付前检查槽位与管理器自身编号一致。
      assert(segment_manager->get_device_id() == device_id);
      ret.emplace_back(segment_manager);
    }
    return ret;
  }

  // 注册已有设备实例，生命周期由外层设备所有者维持。
  void add_segment_manager(SegmentManager* segment_manager) {
    auto device_id = segment_manager->get_device_id();
    // 禁止同一编号覆盖已有路由。
    ceph_assert(!has_device(device_id));
    // 首个设备确立介质类型，以后加入的设备必须相同。
    if (!device_ids.empty()) {
      auto existing_id = *device_ids.begin();
      // 这里只比较介质类型，块长和段长一致性由组的使用前提保证。
      ceph_assert(segment_managers[existing_id]->get_device_type()
                  == segment_manager->get_device_type());
    }
    // 同步更新直接索引和枚举集合。
    segment_managers[device_id] = segment_manager;
    device_ids.insert(device_id);
  }

  // 清空借用关系并恢复空槽，原设备实例不会在此销毁。
  void reset() {
    segment_managers.clear();
    segment_managers.resize(DEVICE_ID_MAX, nullptr);
    device_ids.clear();
  }

  // 以最小设备号对应的块字节数作为组内对齐粒度。
  /**
   * get device info
   *
   * Assume all segment managers share the same following information.
   */
  extent_len_t get_block_size() const {
    assert(device_ids.size());
    return segment_managers[*device_ids.begin()]->get_block_size();
  }

  // 借首个成员的分配器取得适合该组传输方式的缓冲区。
  ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(
    size_t len) const {
    assert(device_ids.size());
    return segment_managers[*device_ids.begin()]->alloc_io_buffer(len);
  }

  // 非空组以首个成员的段字节数作为公共段长。
  segment_off_t get_segment_size() const {
    assert(device_ids.size());
    return segment_managers[*device_ids.begin()]->get_segment_size();
  }

  // 返回首个设备持有的存储元数据引用。
  const seastore_meta_t &get_meta() const {
    assert(device_ids.size());
    return segment_managers[*device_ids.begin()]->get_meta();
  }

  // 按段头编码长度上界向上取整，保证读取覆盖完整块。
  std::size_t get_rounded_header_length() const {
    return p2roundup(
      ceph::encoded_sizeof_bounded<segment_header_t>(),
      (std::size_t)get_block_size());
  }

  // 段尾单独按编码上界留整块空间，用于从段末反推起点。
  std::size_t get_rounded_tail_length() const {
    return p2roundup(
      ceph::encoded_sizeof_bounded<segment_tail_t>(),
      (std::size_t)get_block_size());
  }

  // 区分段不存在、无可解码内容及实际读取失败。
  using read_segment_header_ertr = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::enodata,
    crimson::ct_error::input_output_error
    >;
  // 成功时携带段头，调用方可依据段类型过滤。
  using read_segment_header_ret = read_segment_header_ertr::future<
    segment_header_t>;
  // 读取段首，保留物理段号供调用方核对。
  read_segment_header_ret read_segment_header(segment_id_t segment);

  // 段尾沿用段头错误分类，成功载荷改为封段信息。
  using read_segment_tail_ertr = read_segment_header_ertr;
  using read_segment_tail_ret = read_segment_tail_ertr::future<
    segment_tail_t>;
  // 从段末读取封段信息，未正常封段时可能没有可用结果。
  read_segment_tail_ret  read_segment_tail(segment_id_t segment);

  /*
   * read journal segment headers
   */
  // 枚举会跳过不存在或无法解码的头，只向外传播 I/O 故障。
  using find_journal_segment_headers_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 每项配对实际物理位置和盘上声明，便于后续检查与排序。
  using find_journal_segment_headers_ret_bare = std::vector<
    std::pair<segment_id_t, segment_header_t>>;
  using find_journal_segment_headers_ret = find_journal_segment_headers_ertr::future<
    find_journal_segment_headers_ret_bare>;
  // 跨设备收集日志段头，返回顺序不代表写入先后。
  find_journal_segment_headers_ret find_journal_segment_headers();

  // 透传具体管理器的开段错误。
  using open_ertr = SegmentManager::open_ertr;
  // 为选定段取得可写引用，先确认所属设备已登记。
  open_ertr::future<SegmentRef> open(segment_id_t id) {
    assert(has_device(id.device_id()));
    // 路由时保留完整段号供设备验证。
    return segment_managers[id.device_id()]->open(id);
  }

  // 整段释放与普通区间用量更新是两个步骤。
  using release_ertr = SegmentManager::release_ertr;
  // 回收器完成迁移后按段号请求归还整段。
  release_ertr::future<> release_segment(segment_id_t id) {
    assert(has_device(id.device_id()));
    // 返回底层释放结果，调用者等待成功后再更新空段统计。
    return segment_managers[id.device_id()]->release(id);
  }

private:
  // 先排除保留编号，再用集合判断该设备是否已加入。
  bool has_device(device_id_t id) const {
    assert(id <= DEVICE_ID_MAX_VALID);
    return device_ids.count(id) >= 1;
  }

  // 首次从零扫描时跳过段头，并设置游标的块大小。
  void initialize_cursor(scan_valid_records_cursor &cursor) final;

  // 按物理地址中的设备号读取指定字节范围。
  read_ret read(paddr_t start, size_t len) final;

  // 分段扫描不额外拒绝组头中的序列，段标识仍由通用扫描器检查。
  bool is_record_segment_seq_invalid(scan_valid_records_cursor &cursor,
    record_group_header_t &header) final {
    return false;
  }

  // 用目标设备的段长作为段内结束偏移。
  int64_t get_segment_end_offset(paddr_t addr) final {
    auto& seg_addr = addr.as_seg_paddr();
    // 从完整段号提取设备号，使用实际目标管理器的几何信息。
    auto& segment_manager = *segment_managers[seg_addr.get_segment_id().device_id()];
    return static_cast<int64_t>(segment_manager.get_segment_size());
  }

  // 设备号直接映射到外部持有的分段管理器。
  std::vector<SegmentManager*> segment_managers;
  // 有序集合只保留已注册的编号，兼作非空槽清单。
  std::set<device_id_t> device_ids;
};

// 组对象独占管理路由表，表内设备仍由外部持有。
using SegmentManagerGroupRef = std::unique_ptr<SegmentManagerGroup>;

} // namespace crimson::os::seastore
