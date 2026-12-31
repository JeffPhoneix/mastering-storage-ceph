// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <limits>

#include "include/buffer.h"

#include "test/crimson/seastore/test_block.h" // TODO

#include "crimson/os/seastore/laddr_interval_set.h"
#include "crimson/os/seastore/onode.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/logical_child_node.h"

namespace crimson::os::seastore {

// 一次块内覆盖既供事务内读取，也可编码进日志供重放。
struct block_delta_t {
  // 从数据区间起点计算的字节偏移。
  uint64_t offset = 0;
  // 重放时从载荷复制的字节数。
  extent_len_t len = 0;
  // 持有本次写入的内容，允许同一块累积多次更新。
  bufferlist bl;

  // 按版本一编码，重放端依次取回位置、长度和内容。
  DENC(block_delta_t, v, p) {
    DENC_START(1, 1, p);
    // 先记录覆盖范围，再记录相应的字节串。
    denc(v.offset, p);
    denc(v.len, p);
    denc(v.bl, p);
    DENC_FINISH(p);
  }
};

// 把待应用的覆盖和已合成的事务内副本分开保存。
class overwrite_buf_t {
public:
  // 初始状态既没有增量也没有私有副本。
  overwrite_buf_t() = default;
  // 已合成副本即使耗尽增量也仍代表修改后的视图。
  bool is_empty() const {
    return changes.empty() && !has_cached_bptr();
  }
  // 判断读取是否已经触发整块复制。
  bool has_cached_bptr() const {
    return ptr.has_value();
  }
  // 按到达顺序追加，重叠部分以后一次写入为准。
  void add(const block_delta_t &b) {
    changes.push_back(b);
  }
  // 将积累的覆盖写入指定缓冲区，调用时必须有待应用项。
  void apply_changes_to(bufferptr &b) const {
    assert(!changes.empty());
    // 每轮按块内偏移写入该项完整载荷。
    for (auto p : changes) {
      auto iter = p.bl.cbegin();
      iter.copy(p.bl.length(), b.c_str() + p.offset);
    }
    // 已应用的项从本地队列移除，日志增量另存。
    changes.clear();
  }
  // 只读访问也要先合成当前事务能看到的最新字节。
  const bufferptr &get_cached_bptr(const bufferptr &_ptr) const {
    apply_changes_to_cache(_ptr);
    return *ptr;
  }
  // 可写访问返回同一份已合成副本。
  bufferptr &get_cached_bptr(const bufferptr &_ptr) {
    apply_changes_to_cache(_ptr);
    return *ptr;
  }
  // 提交准备阶段接管副本，先把剩余覆盖合入其中。
  bufferptr &&move_cached_bptr() {
    assert(has_cached_bptr());
    // 读取副本会清空队列，若此后未追加覆盖，下面的调用会触及非空断言。
    apply_changes_to(*ptr);
    return std::move(*ptr);
  }
private:
  // 延迟到首次访问修改后内容时才复制底层缓冲区。
  void apply_changes_to_cache(const bufferptr &_ptr) const {
    assert(!is_empty());
    // 已有副本时不能再从旧块复制，否则会丢失此前覆盖。
    if (!has_cached_bptr()) {
      ptr = ceph::buffer::copy(_ptr.c_str(), _ptr.length());
    }
    // 只把上次读取之后积累的增量叠加到副本。
    if (!changes.empty()) {
      apply_changes_to(*ptr);
    }
  }
  // 保存尚未合入本地视图的覆盖，读取时也可消费。
  mutable std::vector<block_delta_t> changes = {};
  // 初始为空，首次合成后跨后续读取保留。
  mutable std::optional<ceph::bufferptr> ptr = std::nullopt;
};

// 目标区间打洞期间保留源映射和两边的寻址依据。
struct clone_range_t {
  // 源起点所在的映射，可能同时包含不参与克隆的前缀。
  LBAMapping first_src_mapping;
  // 用源预留基址把对象内偏移换成逻辑地址。
  laddr_t src_base = L_ADDR_NULL;
  // 目标基址与源基址分别定位同一对象内偏移。
  laddr_t dest_base = L_ADDR_NULL;
  // 记录源和目标共用的原始字节偏移。
  extent_len_t offset = 0;
  // 记录含首尾零碎部分的原始字节数。
  extent_len_t len = 0;
  // 目标树变更可能使原游标过期，等待刷新成功后再替换。
  base_iertr::future<> refresh() {
    first_src_mapping = co_await first_src_mapping.refresh();
  }
};
std::ostream& operator<<(std::ostream &out, const clone_range_t &);

// 同时跟踪尚待覆盖的精确字节范围和向外对齐的映射范围。
struct overwrite_range_t {
  // 待处理的实际字节数，边缘已完成时随之缩小。
  objaddr_t unaligned_len = 0;
  // 包含起点，允许落在块内部。
  laddr_offset_t unaligned_begin;
  // 排他终点，保留块内偏移供尾部拼接。
  laddr_offset_t unaligned_end;
  // 向下取整到块边界，作为打洞起点。
  laddr_t aligned_begin = L_ADDR_NULL;
  // 向上取整到块边界，作为打洞终点。
  laddr_t aligned_end = L_ADDR_NULL;
  // 对齐区间的字节跨度，可能大于实际写入量。
  objaddr_t aligned_len = 0;
  // 只有范围克隆需要在目标改动期间保留源定位信息。
  std::optional<clone_range_t> clonerange_info;
  // 普通写和置零从精确边界推导需要替换的完整块范围。
  overwrite_range_t(
    objaddr_t unaligned_len,
    laddr_offset_t unaligned_begin,
    laddr_offset_t unaligned_end,
    extent_len_t block_size)
    : unaligned_len(unaligned_len),
      unaligned_begin(unaligned_begin),
      unaligned_end(unaligned_end),
      // 两端分别向外取整，首尾多出的字节需从旧映射保留。
      aligned_begin(unaligned_begin.get_aligned_laddr(block_size)),
      aligned_end(unaligned_end.get_roundup_laddr(block_size)),
      aligned_len(
	aligned_end.template get_byte_distance<
	  extent_len_t>(aligned_begin))
  {}
  // 范围克隆也按目标块对齐，同时接管源映射上下文。
  overwrite_range_t(
    objaddr_t unaligned_len,
    laddr_offset_t unaligned_begin,
    laddr_offset_t unaligned_end,
    extent_len_t block_size,
    clone_range_t &&clonerange_info)
    : unaligned_len(unaligned_len),
      unaligned_begin(unaligned_begin),
      unaligned_end(unaligned_end),
      aligned_begin(unaligned_begin.get_aligned_laddr(block_size)),
      aligned_end(unaligned_end.get_roundup_laddr(block_size)),
      aligned_len(
	aligned_end.template get_byte_distance<
	  extent_len_t>(aligned_begin)),
      // 源偏移和长度保留原值，供后面提取完整块。
      clonerange_info(std::move(clonerange_info))
  {}

  // 精确两端相遇即无剩余字节可写。
  bool is_empty() const {
    return unaligned_begin == unaligned_end;
  }
  // 两个边界都被同一映射覆盖时可一次处理，允许右端相等。
  bool is_range_in_mapping(
    const LBAMapping &mapping) const
  {
    return unaligned_begin >= mapping.get_key() &&
       unaligned_end <= mapping.get_key() + mapping.get_length();
  }
  // 首字节已对齐时无需保留同块旧前缀。
  bool is_begin_aligned(size_t alignment) const {
    return unaligned_begin.is_aligned(alignment);
  }
  // 排他终点已对齐时无需读取同块旧后缀。
  bool is_end_aligned(size_t alignment) const {
    return unaligned_end.is_aligned(alignment);
  }
#ifndef NDEBUG
  bool is_begin_in_mapping(const LBAMapping &mapping) const {
    return unaligned_begin > mapping.get_key() &&
      unaligned_begin < mapping.get_key() + mapping.get_length();
  }
  bool is_end_in_mapping(const LBAMapping &mapping) const {
    return unaligned_end > mapping.get_key() &&
      unaligned_end < mapping.get_key() + mapping.get_length();
  }
#endif
  // 合并左侧待提交映射时将替换起点扩到映射开头。
  void expand_begin(laddr_t new_begin) {
    assert(new_begin <= aligned_begin);
    // 精确长度增加读回的前缀长度。
    unaligned_len += new_begin.template get_byte_distance<
      extent_len_t>(unaligned_begin);
    // 对齐长度只增加原来对齐范围之外的部分。
    aligned_len += new_begin.template get_byte_distance<
      extent_len_t>(aligned_begin);
    // 新边界本身已对齐，两种起点在此重合。
    aligned_begin = new_begin;
    unaligned_begin = laddr_offset_t{new_begin};
  }
  // 合并右侧剩余内容时把终点扩到映射末尾。
  void expand_end(laddr_t new_end) {
    assert(new_end >= aligned_end);
    // 按实际尾部和原对齐尾部分别计算增量。
    unaligned_len += new_end.template get_byte_distance<
      extent_len_t>(unaligned_end);
    aligned_len += new_end.template get_byte_distance<
      extent_len_t>(aligned_end);
    // 扩展后两种终点都落在映射边界。
    aligned_end = new_end;
    unaligned_end = laddr_offset_t{new_end};
  }
  // 左侧已完成覆盖，下一段从该映射末端开始。
  void shrink_begin(laddr_t new_begin) {
    assert(new_begin >= aligned_begin);
    // 分别扣除实际消耗和对齐范围内消耗的字节数。
    unaligned_len -= new_begin.template get_byte_distance<
      extent_len_t>(unaligned_begin);
    aligned_len -= new_begin.template get_byte_distance<
      extent_len_t>(aligned_begin);
    // 后续内部映射删除从新的左界开始。
    aligned_begin = new_begin;
    unaligned_begin = laddr_offset_t{new_begin};
  }
  // 右侧已完成覆盖，剩余部分止于该映射起点。
  void shrink_end(laddr_t new_end) {
    assert(new_end <= aligned_end);
    // 实际尾段与对齐尾段可能相差不足一块。
    unaligned_len -= new_end.template get_byte_distance<
      extent_len_t>(unaligned_end);
    aligned_len -= new_end.template get_byte_distance<
      extent_len_t>(aligned_end);
    // 让两种终点都排除已完成的右映射。
    aligned_end = new_end;
    unaligned_end = laddr_offset_t{new_end};
  }
};
std::ostream& operator<<(std::ostream &, const overwrite_range_t &);

// |<-headbl->|<-head_padding->|<--------bl------->|<-tail_padding->|<-tailbl->|
// |----------4KB--------------|-------------------|----------4KB--------------|
//            |------------------overwrite_range--------------------|
// 分开保存目标旧字节、克隆源的边缘字节和普通写载荷。
struct data_t {
  // 保留目标首块中写入起点之前的旧内容。
  std::optional<bufferlist> headbl;
  // 克隆源从起点到下一个块边界的内容。
  std::optional<bufferlist> head_padding;
  // 有值时按普通载荷写入，缺省时还要结合操作类型区分置零和克隆。
  std::optional<bufferlist> bl;
  // 保留目标末块中排他终点之后的旧内容。
  std::optional<bufferlist> tailbl;
  // 克隆源末块中位于请求内的部分。
  std::optional<bufferlist> tail_padding;
  // 范围克隆先建空容器，再异步填充两端。
  data_t() = default;
  // 普通写直接接管载荷，置零传入空可选值。
  data_t(std::optional<bufferlist> &&_bl) : bl(std::move(_bl)) {}
  // 将目标旧前缀和克隆源首段拼成完整首块。
  void merge_head(extent_len_t block_size) {
    assert(head_padding.has_value());
    // 有旧内容时按目标在前、源在后的顺序追加。
    if (headbl) {
      headbl->append(*head_padding);
    } else {
      headbl = bufferlist{};
      // 未保存旧前缀时以零填满源首段之前的空间。
      headbl->append_zero(block_size - head_padding->length());
      headbl->append(*head_padding);
    }
    // 清掉已消费的源首段，避免重复写入。
    head_padding.reset();
  }
  // 末块按源尾段在前、目标旧后缀在后的顺序拼接。
  void merge_tail(extent_len_t block_size) {
    assert(tail_padding.has_value());
    // 有旧后缀就接回原内容。
    if (tailbl) {
      tail_padding->append(*tailbl);
    } else {
      // 否则将源尾段之后的空位补零。
      tail_padding->append_zero(block_size - tail_padding->length());
    }
    // 将合成块移交尾部写入路径并取消独立填充标记。
    tailbl = std::move(tail_padding);
    tail_padding.reset();
  }
};
std::ostream& operator<<(std::ostream &out, const data_t &data);

// 按位选择需要保留旧数据的边缘。
enum edge_t : uint8_t {
  // 两端均无需读取。
  NONE = 0x0,
  // 只处理左侧前缀。
  LEFT = 0x1,
  // 只处理右侧后缀。
  RIGHT = 0x2,
  // 两端同属一个映射时可以同时读取。
  BOTH = 0x3
};
std::ostream& operator<<(std::ostream &out, const edge_t &edge);

// 对象逻辑数据区间同时支持整块写和日志增量重放。
struct ObjectDataBlock : crimson::os::seastore::LogicalChildNode {
  // 持有类型明确的缓存区间引用。
  using Ref = TCachedExtentRef<ObjectDataBlock>;

  // 记录提交所需的有序增量，独立于本地读视图。
  std::vector<block_delta_t> delta = {};

  // 汇总被覆盖的块内字节区间，重叠写入取并集。
  interval_set<extent_len_t> modified_region;

  // to provide the local modified view during transaction
  // 让本事务读取能看到尚未合入底层块的更新。
  overwrite_buf_t cached_overwrites;

  // 接管读取或分配得到的数据缓冲区。
  explicit ObjectDataBlock(ceph::bufferptr &&ptr)
    : LogicalChildNode(std::move(ptr)) {}
  // 创建共享底层内容的版本时继承已修改范围，待写增量单独累积。
  explicit ObjectDataBlock(const ObjectDataBlock &other, share_buffer_t s)
    : LogicalChildNode(other, s), modified_region(other.modified_region) {}
  // 以指定字节长度创建逻辑数据区间。
  explicit ObjectDataBlock(extent_len_t length)
    : LogicalChildNode(length) {}

  // 事务取可写版本时先共享缓冲区，推迟完整数据复制。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    return CachedExtentRef(new ObjectDataBlock(*this, share_buffer_t{}));
  };

  // 缓存按此类型识别对象内容区间。
  static constexpr extent_types_t TYPE = extent_types_t::OBJECT_DATA_BLOCK;
  // 通过基类访问时也能按对象数据块分派。
  extent_types_t get_type() const final {
    return TYPE;
  }

  // 对已有区间的事务版本记录一次块内覆盖。
  void overwrite(extent_len_t offset, bufferlist bl) {
    // 只允许对处于变更中的版本追加增量。
    assert(is_mutation_pending() || is_exist_mutation_pending());
    // 从载荷取得实际字节数，保持编码长度与内容一致。
    block_delta_t b {offset, bl.length(), bl};
    // 本地队列服务于同一事务的后续读取。
    cached_overwrites.add(b);
    // 另留一份给日志编码，读取不会把它耗掉。
    delta.push_back(b);
    // 合并修改区间供后续提取写入范围。
    modified_region.union_insert(offset, bl.length());
  }

  // 导出本轮所有增量的有序编码。
  ceph::bufferlist get_delta() final;

  // 重放时按编码顺序恢复块内容与修改区间。
  void apply_delta(const ceph::bufferlist &bl) final;

  // 返回覆盖全部修改的最小连续区间，随机块后端原位重写时再向外对齐。
  std::optional<modified_region_t> get_modified_region() final {
    // 未记录修改时没有可报告的范围。
    if (modified_region.empty()) {
      return std::nullopt;
    }
    // 以最早起点和最晚终点之差给出字节长度。
    return modified_region_t{modified_region.range_start(),
      modified_region.range_end() - modified_region.range_start()};
  }

  // 仅重置范围统计，不清除待提交的增量。
  void clear_modified_region() final {
    modified_region.clear();
  }

  // 缓存取走日志增量后才合入本地修改，新读者仍需等待日志提交完成。
  void prepare_commit(Transaction &t) final {
    // 重写事务跳过这条普通增量合并路径。
    if (is_rewrite_transaction(t.get_src())) {
      return;
    }
    // 有变更时本地队列或已合成副本至少存在一个。
    if (has_mutation()) {
      ceph_assert(!cached_overwrites.is_empty());
      // 已经为读操作复制过数据时直接接管该副本。
      if (cached_overwrites.has_cached_bptr()) {
        set_bptr(cached_overwrites.move_cached_bptr());
      } else {
        // The optimized path to minimize data copy
        // 未生成副本时直接更新底层缓冲区，避免再复制整块。
        cached_overwrites.apply_changes_to(CachedExtent::get_bptr());
      }
    } else {
      // 无变更的区间不应留有私有覆盖视图。
      assert(cached_overwrites.is_empty());
    }
  }

  // 增量写入通知到达后清掉本轮日志记录。
  void logical_on_delta_write() final {
    delta.clear();
  }

  // 可写读取按是否存在本地覆盖选择返回的缓冲区。
  bufferptr &get_bptr() override {
    // 没有私有状态时直接返回底层块。
    if (cached_overwrites.is_empty()) {
      return CachedExtent::get_bptr();
    } else {
      // 有覆盖时先合成事务内版本，避免读到旧值。
      return cached_overwrites.get_cached_bptr(CachedExtent::get_bptr());
    }
  }

  // 常量访问遵循同样的事务内可见性。
  const bufferptr &get_bptr() const override {
    // 无覆盖的只读请求不触发数据复制。
    if (cached_overwrites.is_empty()) {
      return CachedExtent::get_bptr();
    } else {
      // 私有视图允许在只读访问时延迟物化。
      return cached_overwrites.get_cached_bptr(CachedExtent::get_bptr());
    }
  }
};
// 异步读写用带类型的引用保留缓存块。
using ObjectDataBlockRef = TCachedExtentRef<ObjectDataBlock>;

// 把对象内字节操作翻译成当前事务中的逻辑映射和数据块变更。
class ObjectDataHandler {
public:
  // 构造时取得对象上限及增量覆盖的字节阈值。
  ObjectDataHandler(uint32_t mos) : max_object_size(mos),
    delta_based_overwrite_max_extent_size(
      crimson::common::get_conf<Option::size_t>("seastore_data_delta_based_overwrite"_ckey)) {}

  // 复制上下文不会延长事务或节点的寿命，调用方须持有它们直到异步操作结束。
  // 分片写批次先预留空间再取得写入门闩，提交期间后台写事务也要等它释放，读事务无需取闩。
  struct context_t {
    // 映射查询、区间分配和移除都经同一管理器。
    TransactionManager &tm;
    // 同一操作链共享事务内修改。
    Transaction &t;
    // 普通操作的目标节点，双对象操作时为源节点。
    Onode &onode;
    // 克隆、写时复制和改名才需要另一个目标节点。
    Onode *d_onode = nullptr; // The desination node in case of clone
  };

  using touch_iertr = base_iertr;
  using touch_ret = touch_iertr::future<>;
  // 确保存在逻辑预留区，不要求写入用户内容。
  touch_ret touch(context_t ctx);

  /// Writes bl to [offset, offset + bl.length())
  using write_iertr = base_iertr;
  using write_ret = write_iertr::future<>;
  // 从对象内字节偏移开始写，调用者负责维护可见大小和输入寿命。
  write_ret write(
    context_t ctx,
    objaddr_t offset,
    const bufferlist &bl);

  using zero_iertr = base_iertr;
  using zero_ret = zero_iertr::future<>;
  // 将指定字节区间置零，完整块可用零预留表示。
  zero_ret zero(
    context_t ctx,
    objaddr_t offset,
    extent_len_t len);

  /// Reads data in [offset, offset + len)
  using read_iertr = base_iertr;
  using read_ret = read_iertr::future<bufferlist>;
  // 调用者先裁剪到对象大小，结果按逻辑顺序拼接。
  read_ret read(
    context_t ctx,
    objaddr_t offset,
    extent_len_t len);

  /// sparse read data, get range interval in [offset, offset + len)
  using fiemap_iertr = base_iertr;
  using fiemap_ret = fiemap_iertr::future<std::map<uint64_t, uint64_t>>;
  // 跳过零预留，按对象内字节偏移返回各段连续数据的字节数。
  fiemap_ret fiemap(
    context_t ctx,
    objaddr_t offset,
    extent_len_t len);

  /// Clears data past offset
  using truncate_iertr = base_iertr;
  using truncate_ret = truncate_iertr::future<>;
  // 处理新终点以后的数据，可见长度由分片另行维护。
  truncate_ret truncate(
    context_t ctx,
    objaddr_t offset);

  /// Clears data and reservation
  using clear_iertr = base_iertr;
  using clear_ret = clear_iertr::future<>;
  // 当前实现从零偏移裁剪，仍走保留逻辑地址的零覆盖路径。
  clear_ret clear(context_t ctx);

  /// Clone data of an Onode
  /// Note that the clone always assume that ctx.onode
  /// is a snap onode, so, for OP_CLONE, the caller of
  /// this method should swap the layout of the onode
  /// and the dest_onode first.
  using clone_iertr = base_iertr;
  using clone_ret = clone_iertr::future<>;
  // 分片处理 OP_CLONE 时先交换布局，快照持有原映射，HEAD 作为这里的目标接收新映射。
  clone_ret clone(context_t ctx);

  /// Clone the object so that the later modification
  /// won't be seen by other objects sharing the same
  /// direct lba mappings.
  // 临时节点持有旧布局，映射迁移成功后分片还要用旧布局重定位真实节点的元数据根。
  clone_ret copy_on_write(context_t ctx);

  /// Clone the specified range from the src object
  /// to the dest object
  // 当前要求源和目标字节偏移相同，零碎边缘单独读取。
  clone_ret clone_range(
    context_t ctx,
    extent_len_t srcoff,
    extent_len_t len,
    extent_len_t destoff);

  using rename_iertr = base_iertr;
  using rename_ret = rename_iertr::future<>;
  // 将源数据和同版本的元数据映射迁移到目标前缀。
  rename_ret rename(context_t ctx);
private:
  /// Updates region [_offset, _offset + bl.length) to bl
  // 从已定位的首条映射开始，空载荷在此入口表示置零。
  write_ret overwrite(
    context_t ctx,
    laddr_t data_base,
    objaddr_t offset,
    extent_len_t len,
    std::optional<bufferlist> &&bl,
    LBAMapping first_mapping);

  /**
   * do_clone
   *
   * Clone lba mappings from object_data to d_object_data.
   * object_data must belong to ctx.onode, and d_object_data must belong to ctx.d_onode
   * This implementation is asymmetric and optimizes for (but does not require) the case
   * that source is not further mutated.
   */
  // 为目标预留不同版本的地址，最后一参决定克隆时是否更新引用计数。
  clone_ret do_clone(
    context_t ctx,
    object_data_t &object_data,
    object_data_t &d_object_data,
    LBAMapping first_mapping,
    bool updateref);

  /// Ensures object_data reserved region is prepared
  // 只有新建预留区才返回首条映射，已有预留区时需按偏移另查。
  write_iertr::future<std::optional<LBAMapping>>
  prepare_data_reservation(
    context_t ctx,
    Onode &onode,
    object_data_t &object_data,
    extent_len_t size);

  /// Trims data past size
  // 从给定对象内字节位置一直置零到预留区末尾。
  clear_ret trim_data_reservation(
    context_t ctx,
    object_data_t &object_data,
    extent_len_t size);

  // 此处仅声明按映射列表克隆的接口，整对象克隆由 do_clone 调用事务管理器完成。
  clone_ret clone_extents(
    context_t ctx,
    object_data_t &object_data,
    lba_mapping_list_t &pins,
    laddr_t data_base);

  // 操作类型参与判断稳定映射能否使用增量覆盖。
  enum op_type_t : uint8_t {
    // 普通写携带具体字节。
    OVERWRITE,
    // 置零可以直接建立零预留。
    ZERO,
    // 显式裁剪策略与置零一样排除稳定映射增量写。
    TRIM,
    // 范围克隆在打洞后还需处理源映射。
    OP_CLONERANGE
  };
  // 边缘策略决定保留旧映射还是切开重建。
  enum edge_handle_policy_t : uint8_t {
    // 在已有块上记录重叠字节的修改。
    DELTA_BASED_PUNCH,
    // 直接写入本事务新建的块。
    MERGE_INPLACE,
    // 保留覆盖范围之外的映射片段。
    REMAP
  };

  // 按映射状态、操作和对齐后的重叠字节数选择处理方式。
  edge_handle_policy_t get_edge_handle_policy(
    const LBAMapping &edge_mapping,
    laddr_t start,
    extent_len_t len,
    op_type_t op_type) const
  {
#ifndef NDEBUG
    laddr_interval_set_t range;
    range.insert(edge_mapping.get_key(), edge_mapping.get_length());
    assert(range.contains(start, len));
#endif

    //XXX: may need to adjust once object data partial write is available.
    // 待提交的直接映射先按块状态分流，即使阈值为零也可能继续追加增量。
    if (edge_mapping.is_pending()) {
      // TODO: all LBAMapping::is_XXX_pending() methods search the parent
      //       lba nodes, which consumes cpu. Fortunately, this branch happens
      //       mostly in the recovery case, which is relatively rare compared
      //       to normal IO processing.
      // 新分配的块已有可写缓冲区，可以直接合入。
      if (edge_mapping.is_initial_pending()) {
	return edge_handle_policy_t::MERGE_INPLACE;
      } else {
	// 已处于修改中的旧块继续追加增量。
	return edge_handle_policy_t::DELTA_BASED_PUNCH;
      }
    }

    // TODO: allow TRIM to do delta based overwrites. We forbid it
    // 	     now because it violate unit tests.
    // 稳定映射遇到裁剪、置零、超阈值、零预留或间接引用时重新映射。
    if (op_type == op_type_t::TRIM ||
	op_type == op_type_t::ZERO ||
	len > delta_based_overwrite_max_extent_size ||
	edge_mapping.is_zero_reserved() ||
	edge_mapping.is_indirect()) {
      return edge_handle_policy_t::REMAP;
    }

    // 对齐后的交叠长度等于阈值仍可写增量，上面的操作类型检查也未排除范围克隆。
    return edge_handle_policy_t::DELTA_BASED_PUNCH;
  }

  // 在直接映射上记录块内偏移和载荷，缺省载荷按给定长度补零。
  write_ret delta_based_overwrite(
    context_t ctx,
    extent_len_t offset,
    extent_len_t len,
    LBAMapping mapping,
    std::optional<bufferlist> data);

  // read the padding edge data into data.headbl/data.tailbl
  // 仅取块对齐额外覆盖的旧字节，按边缘位分别保存。
  read_iertr::future<> read_unaligned_edge_data(
    context_t ctx,
    const overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping &mapping,
    edge_t edge);

  // read the pending edge mapping's data into data.headbl/data.tailbl,
  // remove the mapping and expand the overwrite_range; basically, this
  // is equivalent to merge the current overwrite range with the pending
  // edge mapping
  // 把待提交映射未覆盖的部分读回，并将重建范围扩到映射边界。
  read_iertr::future<> merge_pending_edge(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping &mapping,
    edge_t edge);

  // cut the overlapped part of data.bl, apply it to the
  // edge_maping as a mutation and shrink the overwrite_range.
  // 从载荷切出交叠部分记入增量，返回剩余范围的定位游标。
  base_iertr::future<LBAMapping> delta_based_edge_overwrite(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t& data,
    LBAMapping edge_mapping,
    edge_t edge);

  // drop the overlapped part of the edge mapping
  // 按对齐边界裁切映射，必要时先保留块内旧字节。
  base_iertr::future<LBAMapping> do_remap_based_edge_punch(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping edge_mapping,
    edge_t edge);

  // merge the overwrite data with that of the edge_mapping,
  // remove the edge_mapping and expand the overwrite_range.
  // 先合并待提交边缘再移除旧映射，区别于直接改写新块的路径。
  base_iertr::future<LBAMapping> do_merge_based_edge_punch(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping edge_mapping,
    edge_t edge);

  // punch the edge mapping following the edge_handle_policy_t.
  // Specifically:
  // 1. edge_handle_policy_t::DELTA_BASED_PUNCH: cut the overlapped part
  //    of data.bl, apply it to the edge_maping as a mutation and shrink
  //    the overwrite_range.
  // 2. edge_handle_policy_t::MERGE_PENDING: merge the overwrite data with
  //    that of the edge_mapping, remove the edge_mapping and expand the
  //    overwrite_range.
  // 3. edge_handle_policy_t::REMAP: drop the overlapped part of the edge mapping
  // 对跨映射覆盖的一端选择策略，交还下一步可用的映射位置。
  base_iertr::future<LBAMapping>
  punch_mapping_on_edge(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping edge_mapping,
    edge_t edge,
    op_type_t op_type);

  // The first step in a multi-mapping-hole-punching scenario: remap the
  // left mapping if it crosses the left edge of the hole's range
  // 左界正好落在映射起点时交给内部批量删除。
  base_iertr::future<LBAMapping> punch_left_mapping(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &overwrite_data,
    LBAMapping left_mapping,
    op_type_t op_type);

  // The second step in a multi-mapping-hole-punching scenario: remove
  // all the mappings that are strictly inside the hole's range
  // 移除完全被覆盖的映射，跨越精确右界的映射留给下一步。
  base_iertr::future<LBAMapping> punch_inner_mappings(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    LBAMapping mapping /*the first inner mapping*/);

  // The last step in the multi-mapping-hole-punching scenario: remap
  // the right mapping if it crosses the right edge of the hole's range
  // 如果游标已越过右界就无须再裁切。
  base_iertr::future<LBAMapping> punch_right_mapping(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &overwrite_data,
    LBAMapping right_mapping,
    op_type_t op_type);

  // punch the hole whose range is within a single pending mapping
  // 同一待提交映射的两端都保留后才能移除原映射。
  base_iertr::future<LBAMapping> punch_hole_in_pending_mapping(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping mapping);

  // handle the overwrite the range of which is within a single lba mapping.
  // 单映射可选择增量、原位合入或打洞后重建。
  write_ret handle_single_mapping_overwrite(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping mapping,
    op_type_t op_type);

  // handle overwrites whose ranges cross multiple lba mappings.
  // 跨映射先处理两端和内部映射，再填充剩余区间。
  write_ret handle_multi_mapping_overwrite(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping mapping,
    op_type_t op_type);

  // punch a lba hole that crosses multiple lba mappings.
  // 串联左、内、右三个阶段，克隆时还要刷新源游标。
  base_iertr::future<LBAMapping> punch_multi_mapping_hole(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping left_mapping,
    op_type_t op_type);

  // merge the data of the range on which the current overwrite and
  // the pending edge mapping overlaps into the corresponding pending
  // extent
  // 只合入与新块交叠的载荷并收缩剩余覆盖范围。
  base_iertr::future<LBAMapping> merge_into_pending_edge(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping edge_mapping,
    edge_t edge);

  // merge the data of the current overwrite into
  // the pending mapping's extent
  // 将完全位于一个新块中的修改直接复制到该块。
  write_ret merge_into_mapping(
    context_t ctx,
    overwrite_range_t &overwrite_range,
    data_t &data,
    LBAMapping edge_mapping);

  // 读取克隆源未对齐的边缘，同块短请求可直接得到全部载荷。
  read_iertr::future<> read_edge_for_clone_range(
    context_t ctx,
    object_data_t &object_data,
    extent_len_t offset,
    extent_len_t len,
    data_t &data);

private:
  /**
   * max_object_size
   *
   * For now, we allocate a fixed region of laddr space of size max_object_size
   * for any object.  In the future, once we have the ability to remap logical
   * mappings (necessary for clone), we'll add the ability to grow and shrink
   * these regions and remove this assumption.
   */
  // 每个对象一次预留的逻辑字节数，独立于实际物理占用。
  const uint32_t max_object_size = 0;
  // 默认阈值为零，稳定映射的正长度覆盖走重映射，策略函数本身不检查设备类型。
  extent_len_t delta_based_overwrite_max_extent_size = 0; // enable only if rbm is used
};

}

WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::block_delta_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::ObjectDataBlock> : fmt::ostream_formatter {};
#endif
