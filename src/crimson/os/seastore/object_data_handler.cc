// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <utility>
#include <functional>

#include <fmt/ostream.h>

#include "crimson/common/log.h"

#include "crimson/os/seastore/object_data_handler.h"

// declared ahead of the logging functions below so the consteval {fmt}
// check can see them at the call sites.
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::overwrite_range_t>
  : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::data_t>
  : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::edge_t>
  : fmt::ostream_formatter {};
#endif

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore_odata);
  }
}

SET_SUBSYS(seastore_odata);

namespace crimson::os::seastore {
#define assert_aligned(x) ceph_assert(((x)%ctx.tm.get_block_size()) == 0)

// 下方辅助函数借用同一事务上下文，映射操作沿用写入错误通道。
using context_t = ObjectDataHandler::context_t;
using get_iertr = ObjectDataHandler::write_iertr;

// 将当前块积累的覆盖按原顺序导出为日志载荷。
ceph::bufferlist ObjectDataBlock::get_delta() {
  ceph::bufferlist bl;
  // 编码整个向量，保留重叠写入的先后关系。
  encode(delta, bl);
  return bl;
}

// 重放使用日志中的增量恢复数据块及其修改范围。
void ObjectDataBlock::apply_delta(const ceph::bufferlist &bl) {
  auto biter = bl.begin();
  decltype(delta) deltas;
  // 解码到临时列表，避免把重放内容再当成待提交增量。
  decode(deltas, biter);
  // 每条从自身载荷起点复制，后写覆盖先写的重叠部分。
  for (auto &&d : deltas) {
    auto iter = d.bl.cbegin();
    // 偏移相对于当前块，复制长度以记录中的字节数为准。
    iter.copy(d.len, get_bptr().c_str() + d.offset);
    // 重建修改范围，供后续按区间处理脏数据。
    modified_region.union_insert(d.offset, d.len);
  }
}

} // namespace crimson::os::seastore

namespace crimson::os::seastore {

// 协程用局部对象持有解码后的预留描述，离开作用域时检查变化。
struct guarded_object_data_t {
  // 保留事务与所属节点的引用供析构回写。
  context_t ctx;
  // 按值保存可独立修改的预留信息。
  object_data_t object_data;
  // 析构时按修改标记决定是否写入事务，不在此提交。
  ~guarded_object_data_t() {
    // 单纯读取不会触发节点变更。
    if (object_data.must_update()) {
      // 将新的预留描述交还原节点的可写布局。
      ctx.onode.update_object_data(ctx.t, object_data);
    }
  }
};

// 从当前节点布局建立作用域内的数据描述副本。
guarded_object_data_t guard_object_data(context_t ctx)
{
  return guarded_object_data_t{ctx, ctx.onode.get_layout().object_data.get()};
}

// 单对象异步操作完成后才检查是否需要更新布局。
template <typename F>
auto with_object_data(
  ObjectDataHandler::context_t ctx,
  F &&f)
{
  // do_with 持有解码值和回调直到续接结束，回调捕获的外部引用仍由调用方保活。
  return seastar::do_with(
    ctx.onode.get_layout().object_data.get(),
    std::forward<F>(f),
    [ctx](auto &object_data, auto &f) {
      // 回调通过引用修改描述，失败时跳过后面的成功续接。
      return std::invoke(f, object_data
      ).si_then([ctx, &object_data] {
	// 只有基址或预留信息要求更新才修改对象树记录。
	if (object_data.must_update()) {
	  // 将变化记入同一事务，后续操作可继续访问。
	  ctx.onode.update_object_data(ctx.t, object_data);
	}
	return seastar::now();
      });
    });
}

// 双对象操作分别保留源和目标描述，避免把目标位置写回源。
template <typename F>
auto with_objects_data(
  ObjectDataHandler::context_t ctx,
  F &&f)
{
  // 必须先由调用者提供目标节点。
  ceph_assert(ctx.d_onode);
  // 两份描述和操作本身共同跨越异步等待。
  return seastar::do_with(
    ctx.onode.get_layout().object_data.get(),
    ctx.d_onode->get_layout().object_data.get(),
    std::forward<F>(f),
    [ctx](auto &object_data, auto &d_object_data, auto &f) {
      // 等待映射操作成功后再分别检查两端。
      return std::invoke(f, object_data, d_object_data
      ).si_then([ctx, &object_data, &d_object_data] {
	// 源描述可能保持不变，独立检查其修改标记。
	if (object_data.must_update()) {
	  ctx.onode.update_object_data(ctx.t, object_data);
	}
	// 即使源未变，目标也可能刚获得新预留区。
	if (d_object_data.must_update()) {
	  // 目标描述写入目标节点，使用同一笔事务。
	  ctx.d_onode->update_object_data(ctx.t, d_object_data);
	}
	return seastar::now();
      });
    });
}

// 确保对象拥有固定大小的逻辑预留区，并区分新建与复用。
ObjectDataHandler::write_iertr::future<std::optional<LBAMapping>>
ObjectDataHandler::prepare_data_reservation(
  context_t ctx,
  Onode &onode,
  object_data_t &object_data,
  extent_len_t size)
{
  LOG_PREFIX(ObjectDataHandler::prepare_data_reservation);
  // 请求所需的字节终点不能超过每对象上限。
  ceph_assert(size <= max_object_size);
  // 已有预留区时只验证固定长度，不重新申请地址。
  if (!object_data.is_null()) {
    ceph_assert(object_data.get_reserved_data_len() == max_object_size);
    DEBUGT("reservation present: {}~0x{:x}",
           ctx.t,
           object_data.get_reserved_data_base(),
           object_data.get_reserved_data_len());
    // 返回空可选值，提醒调用者从现有映射中定位本次起点。
    return write_iertr::make_ready_future<std::optional<LBAMapping>>();
  } else {
    // 首次预留优先沿用已有根的版本前缀，再查同胞标识，两者都没有才生成初始提示。
    auto hint = onode.get_data_hint();
    DEBUGT("reserving: {}~0x{:x}",
           ctx.t, hint, max_object_size);
    // 一次预留整个逻辑范围，尚未写入的部分用零映射表示。
    return ctx.tm.reserve_region(
      ctx.t,
      hint,
      max_object_size,
      extent_types_t::OBJECT_DATA_BLOCK
    ).si_then([max_object_size=max_object_size, &object_data](auto pin) {
      // 校验分配结果覆盖完整对象容量。
      ceph_assert(pin.get_length() == max_object_size);
      // 记录实际取得的地址和长度，外层成功续接负责写回节点。
      object_data.update_reserved(
	pin.get_key(),
	pin.get_length());
      // 新映射覆盖整个对象，调用者可直接用它开始覆盖。
      return std::make_optional<LBAMapping>(std::move(pin));
    }).handle_error_interruptible(
      // 此路径将逻辑预留空间不足视为断言失败，其余声明内错误上交。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      write_iertr::pass_further{}
    );
  }
}

// 在单条映射内读取精确字节片段，用于补齐首尾或取克隆源数据。
ObjectDataHandler::read_iertr::future<std::optional<bufferlist>> read_mapping(
  ObjectDataHandler::context_t ctx,
  LBAMapping read_pos,
  extent_len_t unaligned_offset,
  extent_len_t unaligned_len,
  bool for_zero /* whether this is for zero overwrite*/)
{
  LOG_PREFIX(ObjectDataHandler::read_mapping);
  TRACET("{}~{} {} zero?{}",
    ctx.t, unaligned_offset, unaligned_len, read_pos, for_zero);
  // 调用者应先排除无须保留字节的边缘。
  assert(unaligned_len != 0);
  // 零预留没有需要读取的物理数据块。
  if (read_pos.is_zero_reserved()) {
    // 允许省略零片段时用空值表示，后面可直接保留零预留。
    if (for_zero) {
      // if we are doing zero overwrite and the current read_pos
      // is already a zero-reserved one, don't add any data to it
      return ObjectDataHandler::read_iertr::make_ready_future<
	std::optional<bufferlist>>();
    } else {
      bufferlist bl;
      // 要求实际载荷时生成等长零串，供普通写或克隆拼接。
      bl.append_zero(unaligned_len);
      return ObjectDataHandler::read_iertr::make_ready_future<
	std::optional<bufferlist>>(std::move(bl));
    }
  } else {
    // 向下对齐映射内起点，向上对齐末端以覆盖请求。
    auto aligned_offset = p2align(unaligned_offset, ctx.tm.get_block_size());
    auto aligned_len =
      p2roundup(unaligned_offset + unaligned_len,
		ctx.tm.get_block_size()) - aligned_offset;
    // 只请求包住该片段的完整块。
    return ctx.tm.read_pin<ObjectDataBlock>(
      ctx.t, read_pos, aligned_offset, aligned_len
    ).si_then([unaligned_offset, unaligned_len, aligned_offset, aligned_len]
	      (auto maybe_indirect_left_extent) {
      // 通过读取结果取映射对应的范围，兼容间接映射的偏移。
      auto read_bl = maybe_indirect_left_extent.get_range(
	aligned_offset, aligned_len);
      ceph::bufferlist prepend_bl;
      // 去掉对齐读多出的前后字节，仅交回指定片段。
      prepend_bl.substr_of(
	read_bl, unaligned_offset - aligned_offset, unaligned_len);
      return ObjectDataHandler::read_iertr::make_ready_future<
	std::optional<bufferlist>>(std::move(prepend_bl));
    });
  }
}

std::ostream& operator<<(
  std::ostream &out, const clone_range_t &clonerange_info)
{
  return out << "clone_range_t{"
    << "first_src_mapping=" << clonerange_info.first_src_mapping
    << ", src_base=" << std::hex << clonerange_info.src_base << std::dec
    << ", dest_base=" << std::hex << clonerange_info.dest_base << std::dec
    << ", offset=" << std::hex << clonerange_info.offset << std::dec
    << ", len=" << std::hex << clonerange_info.len << std::dec
    << "}";
}

std::ostream& operator<<(
  std::ostream &out, const overwrite_range_t &overwrite_range) {
  out << "overwrite_range_t{" << std::hex
      << "unaligned_len=0x" << overwrite_range.unaligned_len
      << ", unaligned_begin=0x" << overwrite_range.unaligned_begin
      << ", aligned_begin=0x" << overwrite_range.aligned_begin
      << ", unaligned_end=0x" << overwrite_range.unaligned_end
      << ", aligned_end=0x" << overwrite_range.aligned_end
      << ", aligned_len=0x" << overwrite_range.aligned_len << std::dec;
  if (overwrite_range.clonerange_info) {
    out << ", clonerange_info=" << *overwrite_range.clonerange_info;
  }
  return out << "}";
}

std::ostream& operator<<(std::ostream &out, const data_t &data) {
  return out << "data_t{" << std::hex
    << "headbl=0x" << (data.headbl ? data.headbl->length() : 0)
    << ", head_padding=0x" << (data.head_padding 
				? data.head_padding->length() : 0)
    << ", bl=0x" << (data.bl ? data.bl->length() : 0)
    << ", tailbl=0x" << (data.tailbl ? data.tailbl->length() : 0)
    << ", tail_padding=0x" << (data.tail_padding 
				? data.tail_padding->length() : 0)
    << std::dec << "}";
}

// 在旧数据块的事务版本上添加覆盖，不拆分逻辑映射。
ObjectDataHandler::write_ret
ObjectDataHandler::delta_based_overwrite(
  context_t ctx,
  extent_len_t unaligned_offset,
  extent_len_t unaligned_len,
  LBAMapping overwrite_mapping,
  std::optional<bufferlist> data)
{
  LOG_PREFIX(ObjectDataHandler::delta_based_overwrite);
  DEBUGT("0x{:x}~0x{:x} {} zero={}",
    ctx.t, unaligned_offset, unaligned_len, overwrite_mapping, !data.has_value());
  // delta based overwrite
  // 先取得映射对应的数据块，后续修改需要其事务版本。
  auto maybe_indirect_extent = co_await ctx.tm.read_pin<ObjectDataBlock>(
    ctx.t,
    overwrite_mapping
  ).handle_error_interruptible(
    // 透传基础错误，其他不符合此路径前提的错误触发断言。
    base_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "ObjectDataHandler::do_remapping hit invalid error"
    )
  );
  // 间接映射不能在这里直接改动共享底层块。
  assert(!maybe_indirect_extent.is_indirect());
  // 通过事务管理器取得可修改的版本，避免改动其他读者的视图。
  auto extent = ctx.tm.get_mutable_extent(ctx.t, maybe_indirect_extent.extent);
  bufferlist bl;
  // 有载荷时保留实际写入内容。
  if (data) {
    bl.append(*data);
  } else {
    // 缺省载荷在增量中必须展开成确切的零字节。
    bl.append_zero(unaligned_len);
  }
  // 恢复具体块类型后才能同时登记本地覆盖与日志增量。
  auto odblock = extent->template cast<ObjectDataBlock>();
  // 这里只登记精确字节，缓存准备日志记录时才通过 get_delta() 取走编码结果。
  odblock->overwrite(unaligned_offset, std::move(bl));
}

// 置零按尾块、中间零预留、首块的顺序从右向左填洞。
ObjectDataHandler::write_ret do_zero(
  context_t ctx,
  LBAMapping zero_pos,
  const overwrite_range_t &overwrite_range,
  data_t &data)
{
  // 真实载荷已在上层分流，这里只剩需保留的边缘。
  assert(!data.bl);
  auto fut = TransactionManager::get_pin_iertr::make_ready_future<
    std::optional<LBAMapping>>();
  // 尾部存在旧后缀时，要为它单独保留一个真实块。
  if (data.tailbl) {
    assert(data.tailbl->length() < ctx.tm.get_block_size());
    // 旧后缀靠右放置，在前面补足请求覆盖的零字节。
    data.tailbl->prepend_zero(
      ctx.tm.get_block_size() - data.tailbl->length());
    // 固定分配最后一块，使用打洞返回的右邻映射定位。
    auto extents = co_await ctx.tm.alloc_data_extents<ObjectDataBlock>(
      ctx.t,
      laddr_hint_t::create_as_fixed(
        (overwrite_range.aligned_end - ctx.tm.get_block_size()).checked_to_laddr()),
      ctx.tm.get_block_size(),
      std::move(zero_pos)
    ).handle_error_interruptible(
      // 预留范围内的固定位置分配不应报告空间不足。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    ).handle_error_interruptible(
      // 只允许写接口声明的错误继续传出。
      ObjectDataHandler::write_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
    // 单块分配必须恰好返回一个区间。
    assert(extents.size() == 1);
    auto &extent = extents.back();
    auto iter = data.tailbl->cbegin();
    // 将补齐的尾块内容写入新分配的缓冲区。
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
    // 重新取得尾块映射，作为接下来向左插入的右邻。
    zero_pos = co_await ctx.tm.get_pin(ctx.t, *extent
    ).handle_error_interruptible(
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    ).handle_error_interruptible(
      // 新块必须可定位，未纳入写错误集合的失败按异常处理。
      ObjectDataHandler::write_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
  }

  // 有实际首块时跳过它，从下一块开始建立零预留。
  auto laddr =
    (overwrite_range.aligned_begin +
     (data.headbl ? ctx.tm.get_block_size() : 0)
    ).checked_to_laddr();
  // 已写入的实际尾块也要排除在零预留之外。
  auto end =
    (overwrite_range.aligned_end -
     (data.tailbl ? ctx.tm.get_block_size() : 0)
    ).checked_to_laddr();
  // 两个边缘间的字节跨度才是纯零范围。
  auto len = end.get_byte_distance<extent_len_t>(laddr);
  // 两端相接时不能再插入零长度映射。
  if (len != 0) {
    // 中间只登记逻辑零区间，把新映射作为首块的右邻。
    zero_pos = co_await ctx.tm.reserve_region(
      ctx.t, std::move(zero_pos), laddr, len,
      extent_types_t::OBJECT_DATA_BLOCK
    ).handle_error_interruptible(
      // 预留空间不足会触发断言，允许的事务错误仍向上传递。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    ).handle_error_interruptible(
      ObjectDataHandler::write_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
  }

  // 有旧前缀时最后填充首块。
  if (data.headbl) {
    assert(data.headbl->length() < ctx.tm.get_block_size());
    // 前缀保持在块首，剩余字节全部置零。
    data.headbl->append_zero(
      ctx.tm.get_block_size() - data.headbl->length());
    // 从对齐起点分配一块，插入刚确定的右邻之前。
    auto extents = co_await ctx.tm.alloc_data_extents<ObjectDataBlock>(
	ctx.t,
	laddr_hint_t::create_as_fixed(overwrite_range.aligned_begin),
	ctx.tm.get_block_size(),
	std::move(zero_pos)
    ).handle_error_interruptible(
      // 分配空间不足属于预期外失败，其余错误收窄到写接口。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    ).handle_error_interruptible(
      ObjectDataHandler::write_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
    // 确认首块只有一个缓冲区可接收完整内容。
    assert(extents.size() == 1);
    auto &extent = extents.back();
    auto iter = data.headbl->cbegin();
    // 拷入前缀和补零内容后，本次填洞结束。
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
  }
  co_return;
}

// 克隆区间的零碎边缘写成新块，完整块交给事务管理器克隆。
ObjectDataHandler::clone_ret do_clonerange(
  context_t ctx,
  LBAMapping write_pos,
  overwrite_range_t &overwrite_range,
  data_t &data)
{
  LOG_PREFIX(ObjectDataHandler::do_clonerange);
  // 目标打洞可能改变映射树，使用源游标前先刷新。
  co_await overwrite_range.clonerange_info->refresh();
  DEBUGT("{} {} write_pos={}", ctx.t, overwrite_range, data, write_pos);
  ceph_assert(overwrite_range.clonerange_info.has_value());
  // 插入位置必须已在目标范围之后或指向树尾。
  assert(write_pos.is_end() ||
    write_pos.get_key() >= overwrite_range.aligned_end);
  // 未由目标边缘处理消耗的源首段需要单独写入。
  if (data.head_padding.has_value()) {
    // merge data.headbl and data.head_padding, and write the merged data
    // into the first 4KB region of the aligned cloned range
    assert(data.head_padding->length() < ctx.tm.get_block_size());
    // 将克隆源首段接在目标旧前缀或补零之后。
    data.merge_head(ctx.tm.get_block_size());
    // 为拼好的首块分配固定逻辑位置。
    auto extents = co_await ctx.tm.alloc_data_extents<ObjectDataBlock>(
      ctx.t,
      laddr_hint_t::create_as_fixed(overwrite_range.aligned_begin),
      ctx.tm.get_block_size(),
      std::move(write_pos)
    ).handle_error_interruptible(
      // 目标范围已腾空，空间不足在这里视为异常。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    );
    assert(extents.size() == 1);
    auto &extent = extents.back();
    // 确认首块落在预定地址，避免数据相对目标偏移错位。
    assert(overwrite_range.aligned_begin == extent->get_laddr());
    auto iter = data.headbl->cbegin();
    // 复制完整首块，后续整块克隆跳过这部分。
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
    // 重新查找新首块对应的映射。
    auto mapping = co_await ctx.tm.get_pin(ctx.t, *extent
    ).handle_error_interruptible(
      // 刚分配的首块缺失会触发不存在错误断言。
      crimson::ct_error::enoent::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    );
    // 取首块的后继作为中间区间的插入位置。
    write_pos = co_await mapping.next().handle_error_interruptible(
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    );
  }
  // clone the src mappings
  // 首块插入后再次刷新源位置，避免继续使用旧树游标。
  co_await overwrite_range.clonerange_info->refresh();
  // 保留原始源范围，随后只抽取其中完整的块。
  auto src = overwrite_range.clonerange_info->first_src_mapping;
  auto offset = overwrite_range.clonerange_info->offset;
  auto len = overwrite_range.clonerange_info->len;
  auto src_base = overwrite_range.clonerange_info->src_base;
  auto dest_base = overwrite_range.clonerange_info->dest_base;
  // 首端向上、尾端向下取整，排除已经单独处理的边缘。
  auto aligned_off = p2roundup(offset, ctx.tm.get_block_size());
  auto aligned_len =
    p2align(offset + len, ctx.tm.get_block_size()) - aligned_off;
  // 若首段恰好耗尽源映射，整块克隆应从下一条开始。
  if (!is_aligned(offset, ctx.tm.get_block_size()) &&
      src_base + aligned_off == src.get_end()) {
    // the first mapping of the src range ends exactly at the rounded up
    // begin, we need to push the first mapping one step further in this
    // case
    // 前进一条使源游标覆盖首个完整块。
    src = co_await src.next();
  }
  // 以相同对象内偏移克隆中间区间，需要共享时更新引用计数。
  auto cr_ret = co_await ctx.tm.clone_range(
    ctx.t, src_base, dest_base, aligned_off, aligned_len,
    std::move(write_pos), std::move(src), true);
  // 仅实际共享了直接映射才要求源在后续修改前分离。
  if (cr_ret.shared_direct_mapping) {
    // 标志写回源节点，目标通过新映射访问内容。
    ctx.onode.set_need_cow(ctx.t);
  }
  // 接管克隆后的后继游标，供尾块插入。
  write_pos = std::move(cr_ret.next_mapping);
  // 仍有源末段时再补齐最后一个目标块。
  if (data.tail_padding.has_value()) {
    // merge data.tailbl and data.tail_padding, and write the merged data
    // into the last 4KB region of the aligned cloned range
    assert(data.tail_padding->length() < ctx.tm.get_block_size());
    // 源末段之后接目标旧后缀，缺失部分补零。
    data.merge_tail(ctx.tm.get_block_size());
    // 在排他终点前一块固定分配，避免覆盖中间的克隆映射。
    auto extents = co_await ctx.tm.alloc_data_extents<ObjectDataBlock>(
      ctx.t,
      laddr_hint_t::create_as_fixed(
	(overwrite_range.aligned_end - ctx.tm.get_block_size()
	 ).checked_to_laddr()),
      ctx.tm.get_block_size(),
      std::move(write_pos)
    ).handle_error_interruptible(
      // 该位置应已腾空，保留允许向上传递的事务错误。
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      TransactionManager::get_pin_iertr::pass_further{}
    );
    assert(extents.size() == 1);
    auto &extent = extents.back();
    // 检查新尾块起点与目标对齐终点恰好相差一块。
    assert((overwrite_range.aligned_end - ctx.tm.get_block_size()
      ).checked_to_laddr() == extent->get_laddr());
    auto iter = data.tailbl->cbegin();
    // 写入拼接好的末块，完成克隆的字节复制部分。
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
  }
}


// 为打洞后的对齐范围分配数据区间并依次填充。
ObjectDataHandler::write_ret do_write(
  context_t ctx,
  LBAMapping write_pos,
  const overwrite_range_t &overwrite_range,
  data_t &data)
{
  // 此入口必须持有实际载荷，纯零预留另行处理。
  assert(data.bl);
  // 按固定逻辑起点和对齐跨度申请，结果可能拆成多个区间。
  return ctx.tm.alloc_data_extents<ObjectDataBlock>(
    ctx.t,
    laddr_hint_t::create_as_fixed(overwrite_range.aligned_begin),
    overwrite_range.aligned_end.template get_byte_distance<
      extent_len_t>(overwrite_range.aligned_begin),
    std::move(write_pos)
  ).si_then([&overwrite_range, &data](auto extents) {
    // 跟踪下一段预期地址和还未填入的总字节数。
    auto off = overwrite_range.aligned_begin;
    auto left = overwrite_range.aligned_end.template get_byte_distance<
      extent_len_t>(overwrite_range.aligned_begin);
    bufferlist _bl;
    // 先接回目标旧前缀，使缓冲区从对齐起点开始。
    if (data.headbl) {
      _bl.append(*data.headbl);
    }
    // 中段为本次真正写入的数据。
    _bl.append(*data.bl);
    // 最后补回未被覆盖的旧后缀。
    if (data.tailbl) {
      _bl.append(*data.tailbl);
    }
    auto iter = _bl.cbegin();
    // 拼接长度必须与整个分配跨度一致。
    assert(_bl.length() == left);
    // 按分配顺序连续消费同一个迭代器，每轮填满一个区间。
    for (auto &extent : extents) {
      // 防止当前区间索取的字节数超过剩余载荷。
      ceph_assert(left >= extent->get_length());
      if (extent->get_laddr() != off) {
	logger().debug(
	  "object_data_handler::do_insertions alloc got addr {},"
	  " should have been {}",
	  extent->get_laddr(),
	  off);
      }
      // 从上轮停止处继续复制，跨区间不重复读首段。
      iter.copy(extent->get_length(), extent->get_bptr().c_str());
      // 以实际分配长度推进逻辑位置并扣减剩余量。
      off = (off + extent->get_length()).checked_to_laddr();
      left -= extent->get_length();
    }
    // 所有区间已填充，外层事务仍需提交。
    return ObjectDataHandler::write_iertr::now();
  }).handle_error_interruptible(
    // 固定分配的空间不足触发断言，写接口内的错误继续传递。
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    ObjectDataHandler::write_iertr::pass_further{}
  );
}

std::ostream& operator<<(std::ostream &out, const edge_t &edge) {
  out << "edge_t{";
  switch (edge) {
  case edge_t::NONE:
    out << "NONE";
    break;
  case edge_t::LEFT:
    out << "LEFT";
    break;
  case edge_t::RIGHT:
    out << "RIGHT";
    break;
  case edge_t::BOTH:
    out << "BOTH";
    break;
  default:
    ceph_abort();
  }
  return out << "}";
}

// read the padding edge data into data.headbl/data.tailbl, note that
// the method doesn't expand the overwrite range, as the aligned boundaries
// are not affected, expands only happens in the merge_pending_edge method.
// 为重新映射保留请求之外、但与请求落在同一块内的旧内容。
ObjectDataHandler::read_iertr::future<>
ObjectDataHandler::read_unaligned_edge_data(
  context_t ctx,
  const overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping &read_pos,
  edge_t edge)
{
  // 至少有一端未对齐才需要补读。
  assert(edge != edge_t::NONE);
  LOG_PREFIX(ObjectDataHandler::read_unaligned_edge_data);
  DEBUGT("{} {} {} edge={}", ctx.t, overwrite_range, data, read_pos, edge);
  // 收集已经发起的读操作，最后统一等待。
  std::vector<ObjectDataHandler::read_iertr::future<>> futs;
  // 左位表示对齐起点与实际起点之间存在旧前缀。
  if (edge & edge_t::LEFT) {
    // 先将对齐起点换成映射内偏移。
    auto unaligned_off = read_pos.get_key().template get_byte_distance<
      extent_len_t>(overwrite_range.aligned_begin);
    // 前缀长度只覆盖对齐额外纳入的字节。
    auto unaligned_length =
      overwrite_range.unaligned_begin.template get_byte_distance<
	extent_len_t>(overwrite_range.aligned_begin);
    // 缺少普通载荷时允许零预留返回空片段。
    futs.emplace_back(read_mapping(
      ctx, read_pos, unaligned_off, unaligned_length, !data.bl
    ).si_then([&data](auto bl) {
      // 保存目标旧前缀，后面接在实际载荷之前。
      data.headbl = std::move(bl);
    }));
  }

  // 右位独立判断，因此同一映射可同时补读两端。
  if (edge & edge_t::RIGHT) {
    // 从精确排他终点在映射内的位置开始取后缀。
    auto unaligned_off =
      overwrite_range.unaligned_end.template get_byte_distance<
	extent_len_t>(read_pos.get_key());
    // 后缀止于向上取整得到的块边界。
    auto unaligned_length =
      overwrite_range.aligned_end.template get_byte_distance<
	extent_len_t>(overwrite_range.unaligned_end);
    // 发起尾部读取，使用与左侧相同的零片段规则。
    futs.emplace_back(read_mapping(
	ctx, read_pos, unaligned_off, unaligned_length, !data.bl
    ).si_then([&data](auto bl) {
      // 尾部结果写入单独槽位，不依赖两次读取的完成顺序。
      data.tailbl = std::move(bl);
    }));
  }

  // TODO: when_all_succeed should be utilized here, however, it doesn't
  // 	   actually work with interruptible errorated futures for now.
  // 等待所有边缘数据就绪后，调用者才可切开原映射。
  return trans_intr::parallel_for_each(
    futs, [](auto &fut) { return std::move(fut); });
}

// read the pending edge mapping's data into data.headbl/data.tailbl,
// remove the mapping and expand the overwrite_range; basically, this
// is equivalent to merge the current overwrite range with the pending
// edge mapping
//
// Note that this method should only be called when the overwrite handle
// policy is MERGE_PENDING.
// 将待提交映射中请求未触及的整段内容并入重建范围。
ObjectDataHandler::read_iertr::future<>
ObjectDataHandler::merge_pending_edge(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping &edge_mapping,
  edge_t edge)
{
  assert(edge != edge_t::NONE);
  // 此处预期整条待提交映射将被替换。
  assert(edge_mapping.is_pending());
  std::vector<ObjectDataHandler::read_iertr::future<>> futs;
  // 选择左侧时保留从映射起点到实际写入起点的全部内容。
  if (edge & edge_t::LEFT) {
    auto unaligned_length = edge_mapping.get_key().template get_byte_distance<
      extent_len_t>(overwrite_range.unaligned_begin);
    // 起点重合时没有前缀可读，也无须扩展。
    if (unaligned_length != 0) {
      // 先把剩余覆盖范围向左扩到原映射起点。
      overwrite_range.expand_begin(edge_mapping.get_key());
      // 从映射内零偏移取回原前缀。
      futs.emplace_back(read_mapping(
	ctx, edge_mapping, 0, unaligned_length, !data.bl
      ).si_then([&data](auto bl) {
	// 交给后续重建路径作为新数据的前导部分。
	data.headbl = std::move(bl);
      }));
    }
  }

  // 右侧独立计算，双端模式下左侧扩展不改变右界。
  if (edge & edge_t::RIGHT) {
    // 定位请求结束处相对于映射起点的字节偏移。
    auto unaligned_offset = overwrite_range.unaligned_end.template get_byte_distance<
      extent_len_t>(edge_mapping.get_key());
    // 用映射总长减去偏移，得到完整旧后缀长度。
    auto len = edge_mapping.get_length() - unaligned_offset;
    // 只有确实存在旧后缀时才扩大重建范围。
    if (len != 0) {
      auto end = (edge_mapping.get_key() + edge_mapping.get_length()
	).checked_to_laddr();
      // 新终点包括原映射的全部尾部。
      overwrite_range.expand_end(end);
      // 按扩展之前算好的偏移读取，避免把尾段漏掉。
      futs.emplace_back(read_mapping(
	ctx, edge_mapping, unaligned_offset, len, !data.bl
      ).si_then([&data](auto bl) {
	// 将旧后缀留给后面的整段重建。
	data.tailbl = std::move(bl);
      }));
    }
  }

  // TODO: when_all_succeed should be utilized here, however, it doesn't
  // 	   actually work with interruptible errorated futures for now.
  // 所需片段都读完后才允许移除旧映射。
  return trans_intr::parallel_for_each(
    futs, [](auto &fut) { return std::move(fut); });
}

// 从跨映射写入中剥离一端，用增量在该端完成覆盖。
base_iertr::future<LBAMapping>
ObjectDataHandler::delta_based_edge_overwrite(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t& data,
  LBAMapping edge_mapping,
  edge_t edge)
{
  LOG_PREFIX(ObjectDataHandler::do_delta_based_edge_push);
  DEBUGT("{} {} {} {}", ctx.t, overwrite_range, data, edge_mapping, edge);
  // 没有普通载荷时保持空值，由增量写路径补零。
  std::optional<bufferlist> bl = std::nullopt;
  // 每次只消耗一侧，双端同映射由单映射路径处理。
  assert(edge != edge_t::BOTH);
  assert(edge != edge_t::NONE);
  // 检查实际起点或终点严格落在选中的边缘映射内。
  if (edge == edge_t::LEFT) {
    assert(overwrite_range.is_begin_in_mapping(edge_mapping));
  } else {
    assert(overwrite_range.is_end_in_mapping(edge_mapping));
  }
  // 有输入数据时必须同步裁剪载荷和待处理范围。
  if (data.bl) {
    // 左端取到映射末尾，右端从映射开头取到请求终点。
    extent_len_t unaligned_len =
      (edge == edge_t::LEFT)
	? overwrite_range.unaligned_begin.template get_byte_distance<
	    extent_len_t>(edge_mapping.get_key() + edge_mapping.get_length())
	: overwrite_range.unaligned_end.template get_byte_distance<
	    extent_len_t>(edge_mapping.get_key());
    // 在输入缓冲区中，左端从头取，右端从末尾倒推。
    extent_len_t unaligned_offset =
      (edge == edge_t::LEFT) ? 0 : data.bl->length() - unaligned_len;
    assert(unaligned_offset + unaligned_len <= data.bl->length());
    bl = std::make_optional<bufferlist>();
    // 单独保留要交给本次增量写的字节。
    bl->substr_of(*data.bl, unaligned_offset, unaligned_len);
    bufferlist t_bl;
    // 消耗前段后保留余下的后段。
    if (edge == edge_t::LEFT) {
      t_bl.substr_of(*data.bl, unaligned_len, data.bl->length() - unaligned_len);
    } else {
      // 消耗后段时只留下它之前的载荷。
      t_bl.substr_of(*data.bl, 0, unaligned_offset);
    }
    // 余下数据继续参与中间区间的处理。
    data.bl = std::move(t_bl);
  }
  // 换算到目标块内坐标，右边缘从该映射首字节开始。
  extent_len_t unaligned_overlapped_offset =
    (edge == edge_t::LEFT)
      ? overwrite_range.unaligned_begin.template get_byte_distance<
	  extent_len_t>(edge_mapping.get_key())
      : 0;
  // 即使没有输入载荷也需要精确的交叠长度来生成零增量。
  extent_len_t unaligned_overlapped_len =
    (edge == edge_t::LEFT)
      ? overwrite_range.unaligned_begin.template get_byte_distance<
	  extent_len_t>(edge_mapping.get_key() + edge_mapping.get_length())
      : overwrite_range.unaligned_end.template get_byte_distance<
	  extent_len_t>(edge_mapping.get_key());
  // 把交叠部分记入原映射对应的事务版本。
  return delta_based_overwrite(
    ctx,
    unaligned_overlapped_offset,
    unaligned_overlapped_len,
    edge_mapping, std::move(bl)
  ).si_then([edge_mapping, &overwrite_range, edge]() mutable {
    // 增量成功后才能从剩余请求中排除已处理的一端。
    if (edge == edge_t::LEFT) {
      auto new_begin = edge_mapping.get_key() + edge_mapping.get_length();
      // 左界前移到该映射末端，防止内部删除再碰这条记录。
      overwrite_range.shrink_begin(new_begin.checked_to_laddr());
      // 返回下一条可能完全落入覆盖范围的映射。
      return edge_mapping.next();
    } else {
      auto new_end = edge_mapping.get_key();
      // 右界退到当前映射起点。
      overwrite_range.shrink_end(new_end);
      // 保留右侧映射本身作为填洞时的右邻。
      return base_iertr::make_ready_future<
	LBAMapping>(std::move(edge_mapping));
    }
  });
}

// 请求整体位于本事务新建块内时直接更新该块的缓冲区。
ObjectDataHandler::write_ret
ObjectDataHandler::merge_into_mapping(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping edge_mapping)
{
  LOG_PREFIX(ObjectDataHandler::merge_into_mapping);
  DEBUGT("{} {} {}", ctx.t, overwrite_range, data, edge_mapping);
  // 该分支不能让写入越过单个映射的边界。
  assert(overwrite_range.is_range_in_mapping(edge_mapping));
  // 取得已关联的事务内数据块，无须另建增量版本。
  return ctx.tm.read_pin<ObjectDataBlock>(ctx.t, edge_mapping
  ).si_then([&overwrite_range, &data, edge_mapping](auto maybe_indirect_extent) {
    // 必须是直接指向初次待提交区间的映射。
    assert(!maybe_indirect_extent.is_indirect());
    assert(maybe_indirect_extent.extent);
    assert(maybe_indirect_extent.extent->is_initial_pending());
    // 用实际起点减映射起点得到块内写入偏移。
    auto offset = overwrite_range.unaligned_begin.template get_byte_distance<
      extent_len_t>(edge_mapping.get_key());
    bufferlist bl;
    // 有载荷时只复制请求给出的内容。
    if (data.bl) {
      bl.append(*data.bl);
    } else {
      // 无载荷时按实际请求长度生成零字节。
      bl.append_zero(overwrite_range.unaligned_len);
    }
    auto iter = bl.cbegin();
    // 直接访问初次待提交块，不改动映射结构。
    auto &ptr = maybe_indirect_extent.extent->get_bptr();
    // 仅覆盖目标字节，块中两侧旧内容自然保留。
    iter.copy(bl.length(), ptr.c_str() + offset);
  });
}

// 把跨映射请求的一端写进本事务新块，并交回剩余范围的游标。
base_iertr::future<LBAMapping>
ObjectDataHandler::merge_into_pending_edge(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping edge_mapping,
  edge_t edge)
{
  LOG_PREFIX(ObjectDataHandler::merge_into_pending_edge);
  DEBUGT("{} {} {} {}", ctx.t, overwrite_range, data, edge_mapping, edge);
  bufferlist bl;
  // 只允许处理单侧交叠且对应区间必须刚分配。
  assert(edge != edge_t::BOTH);
  assert(edge != edge_t::NONE);
  assert(edge_mapping.is_initial_pending());
  // 根据左右方向检查实际边界确在映射内部。
  if (edge == edge_t::LEFT) {
    assert(overwrite_range.is_begin_in_mapping(edge_mapping));
  } else {
    assert(overwrite_range.is_end_in_mapping(edge_mapping));
  }
  // 计算这一侧可在原块内完成的实际字节数。
  extent_len_t unaligned_len =
    (edge == edge_t::LEFT)
      ? overwrite_range.unaligned_begin.template get_byte_distance<
	  extent_len_t>(edge_mapping.get_key() + edge_mapping.get_length())
      : overwrite_range.unaligned_end.template get_byte_distance<
	  extent_len_t>(edge_mapping.get_key());
  // 普通写从载荷相应的一端提取数据。
  if (data.bl) {
    // 左侧从零开始，右侧按交叠长度倒推切片起点。
    extent_len_t unaligned_offset =
      (edge == edge_t::LEFT) ? 0 : data.bl->length() - unaligned_len;
    assert(unaligned_offset + unaligned_len <= data.bl->length());
    // 切出本次将要复制进新块的片段。
    bl.substr_of(*data.bl, unaligned_offset, unaligned_len);
    bufferlist t_bl;
    // 左端消耗输入前段，剩余载荷从交叠末尾开始。
    if (edge == edge_t::LEFT) {
      t_bl.substr_of(*data.bl, unaligned_len, data.bl->length() - unaligned_len);
    } else {
      // 右端消耗输入尾段，剩余载荷止于切片起点。
      t_bl.substr_of(*data.bl, 0, unaligned_offset);
    }
    // 让后续中段写入只看到未处理部分。
    data.bl = std::move(t_bl);
  // 没有普通载荷时，左侧可直接使用克隆源的首段。
  } else if (edge == edge_t::LEFT && data.head_padding.has_value()) {
    assert(!data.headbl);
    // 转移后清掉标记，后续克隆不得再分配同一首块。
    bl = std::move(*data.head_padding);
    data.head_padding.reset();
  // 右侧同样优先消费克隆源末段。
  } else if (edge == edge_t::RIGHT && data.tail_padding.has_value()) {
    assert(!data.tailbl);
    // 将源末段移交本次原位写入并撤销待拼接状态。
    bl = std::move(*data.tail_padding);
    data.tail_padding.reset();
  } else {
    // 既没有普通数据也没有对应源片段时按交叠长度补零。
    bl.append_zero(unaligned_len);
  }
  // 等待映射对应的块就绪，续接按值持有待写片段。
  return ctx.tm.read_pin<ObjectDataBlock>(ctx.t, edge_mapping
  ).si_then([bl=std::move(bl), &overwrite_range, edge_mapping, edge]
	    (auto maybe_indirect_extent) mutable {
    // 核实读回的是直接关联的新块，才能原位修改。
    assert(!maybe_indirect_extent.is_indirect());
    assert(maybe_indirect_extent.extent);
    assert(maybe_indirect_extent.extent->is_initial_pending());
    // 左侧从实际请求起点开始，右侧从映射开头开始。
    extent_len_t offset =
      (edge == edge_t::LEFT)
	? overwrite_range.unaligned_begin.template get_byte_distance<
	    extent_len_t>(edge_mapping.get_key())
	: 0;
    auto iter = bl.cbegin();
    auto &ptr = maybe_indirect_extent.extent->get_bptr();
    // 只把选出的片段复制到新块内。
    iter.copy(bl.length(), ptr.c_str() + offset);
    // 左端写完后下一条映射才可能属于内部范围。
    if (edge == edge_t::LEFT) {
      auto new_begin = edge_mapping.get_key() + edge_mapping.get_length();
      // 从剩余请求排除已原位完成的左段。
      overwrite_range.shrink_begin(new_begin.checked_to_laddr());
      // 将后继交给内部删除阶段。
      return edge_mapping.next();
    } else {
      auto new_end = edge_mapping.get_key();
      // 已处理右段从剩余范围中扣除。
      overwrite_range.shrink_end(new_end);
      // 当前右映射未移除，填洞时可继续用它定位。
      return base_iertr::make_ready_future<
	LBAMapping>(std::move(edge_mapping));
    }
  });
}

// 该辅助函数会扩大范围并替换整条映射，当前 MERGE_INPLACE 分支走 merge_into_pending_edge。
base_iertr::future<LBAMapping>
ObjectDataHandler::do_merge_based_edge_punch(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping edge_mapping,
  edge_t edge)
{
  LOG_PREFIX(ObjectDataHandler::do_merge_based_edge_push);
  DEBUGT("{} {} {} {}", ctx.t, overwrite_range, data, edge_mapping, edge);
  // 仅接收事务内尚未提交的映射。
  assert(edge_mapping.is_pending());
  // 异步保留未覆盖的旧字节，读取失败时不会进入删除续接。
  return merge_pending_edge(ctx, overwrite_range, data, edge_mapping, edge
  ).si_then([edge_mapping, ctx] {
    // 旧内容已有去处后移除整条记录，并交回后继位置。
    return ctx.tm.remove(ctx.t, std::move(edge_mapping));
  }).handle_error_interruptible(
    // 透传事务基础错误，其他失败视为违反映射前提。
    base_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error")
  );
}

// 通过切分或删除映射腾出对齐范围，块内旧字节另行保留。
base_iertr::future<LBAMapping>
ObjectDataHandler::do_remap_based_edge_punch(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping edge_mapping,
  edge_t edge)
{
  LOG_PREFIX(ObjectDataHandler::do_remap_based_edge_push);
  DEBUGT("{} {} {} {}", ctx.t, overwrite_range, data, edge_mapping, edge);
  // 左侧检查请求起点，右侧检查排他终点。
  if (edge & edge_t::LEFT) {
    assert(overwrite_range.is_begin_in_mapping(edge_mapping));
  } else {
    assert(edge & edge_t::RIGHT);
    assert(overwrite_range.is_end_in_mapping(edge_mapping));
  }

  // 对齐边缘可直接进入切分续接，无须额外读块。
  auto fut = base_iertr::now();
  // 只检查本轮处理的那一端是否有块内残留。
  if (((edge & edge_t::LEFT) &&
	!overwrite_range.is_begin_aligned(ctx.tm.get_block_size())) ||
      ((edge & edge_t::RIGHT) &&
	!overwrite_range.is_end_aligned(ctx.tm.get_block_size()))) {
    // if the overwrite range is not aligned,
    // we need to read the padding data first.
    // 在裁切映射前取得残留字节，避免切完后失去读取位置。
    fut = read_unaligned_edge_data(
      ctx, overwrite_range, data, edge_mapping, edge);
  }
  // 读取成功后才能修改原映射。
  return fut.si_then([ctx, edge_mapping, &overwrite_range, edge] {
    // 左侧要保留的是覆盖范围之前的完整块。
    if (edge == edge_t::LEFT) {
      // 对齐起点仍在映射内部时才有完整左段可留。
      if (overwrite_range.aligned_begin > edge_mapping.get_key()) {
	// 将 keep_left 设为真，只保留切点之前的映射。
	return ctx.tm.cut_mapping<ObjectDataBlock>(
	  ctx.t, overwrite_range.aligned_begin, std::move(edge_mapping), true
	).si_then([](auto mapping) {
	  // 从保留下来的左段前进到下一条待检查记录。
	  return mapping.next();
	});
      } else {
	// this branch happens when:
	// "overwrite.aligned_begin == edge_mapping.get_key() &&
	//  overwrite.unaligned_begin > edge_mapping.get_key()"
	// 对齐后整条都在洞内，原样交给内部批量删除。
	return base_iertr::make_ready_future<
	  LBAMapping>(std::move(edge_mapping));
      }
    } else {
      assert(edge == edge_t::RIGHT);
      // 右界未到映射末端时还有完整右段需要保留。
      if (overwrite_range.aligned_end <
		edge_mapping.get_key() + edge_mapping.get_length()) {
	// 将 keep_left 设为假，保留下来的右段就是填洞右邻。
	return ctx.tm.cut_mapping<ObjectDataBlock>(
	  ctx.t, overwrite_range.aligned_end, std::move(edge_mapping), false);
      } else {
	// this branch happens when overwrite.aligned_end is equal to
	// the end of the edge_mapping while overwrite.unaligned_end is
	// less than that of the edge_mapping.
	// 对齐终点抵达映射末端，直接移除并返回后继。
	return ctx.tm.remove(ctx.t, std::move(edge_mapping)
	).handle_error_interruptible(
	  // 仅向上保留基础错误，其他删除失败触发断言。
	  base_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected error")
	);
      }
    }
  });
}

// punch the edge mapping following the edge_handle_policy_t.
// Specifically:
// 1. edge_handle_policy_t::DELTA_BASED_PUNCH: cut the overlapped part
//    of data.bl, apply it to the edge_maping as a mutation and shrink
//    the overwrite_range.
// 2. edge_handle_policy_t::MERGE_PENDING: merge the overwrite data with
//    that of the edge_mapping, remove the edge_mapping and expand the
//    overwrite_range.
// 3. edge_handle_policy_t::REMAP: drop the overlapped part of the edge mapping
// 以单侧对齐交集的大小选择增量、原位写或重新映射。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_mapping_on_edge(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping edge_mapping,
  edge_t edge,
  op_type_t op_type)
{
  assert(edge != edge_t::NONE);
  LOG_PREFIX(ObjectDataHandler::punch_mapping_on_edge);
  DEBUGT("{}, {}, {}, {}", ctx.t, overwrite_range, data, edge_mapping, edge);
  // 双端覆盖由单映射路径处理，这里要求当前游标仍可用。
  ceph_assert(edge != edge_t::BOTH);
  assert(edge_mapping.is_viewable());

  // 保存边缘映射范围，后面只对交集进行策略判断。
  auto edge_key = edge_mapping.get_key();
  auto edge_length = edge_mapping.get_length();
  // 左侧从对齐起点算，右侧从映射本身的起点算。
  laddr_t aligned_overlapped_start =
    (edge == edge_t::LEFT)
      ? overwrite_range.aligned_begin
      : edge_key;
  // 交集长度按整块计算，可能大于用户实际写入的字节数。
  extent_len_t aligned_overlapped_len =
    (edge == edge_t::LEFT)
      ? overwrite_range.aligned_begin.template get_byte_distance<
	  extent_len_t>(edge_key + edge_length)
      : overwrite_range.aligned_end.template get_byte_distance<
	  extent_len_t>(edge_key);
  // 把操作类型和本端交集一同交给策略判断。
  auto ehpolicy = get_edge_handle_policy(
    edge_mapping,
    aligned_overlapped_start,
    aligned_overlapped_len,
    op_type);
  switch (ehpolicy) {
  case edge_handle_policy_t::DELTA_BASED_PUNCH:
    // 增量路径保留映射，扣除已记入增量的载荷。
    return delta_based_edge_overwrite(
      ctx, overwrite_range, data, std::move(edge_mapping), edge);
  case edge_handle_policy_t::MERGE_INPLACE:
    // 新块直接吸收边缘数据，后续只需填剩余部分。
    return merge_into_pending_edge(
      ctx, overwrite_range, data, std::move(edge_mapping), edge);
  case edge_handle_policy_t::REMAP:
    // 重新映射时先保留旧字节，再腾出完整块位置。
    return do_remap_based_edge_punch(
      ctx, overwrite_range, data, std::move(edge_mapping), edge);
  default:
    // 未定义策略没有安全的后继游标，立即终止。
    ceph_abort_msg("unexpected edge handling policy");
  }
}

// The first step in a multi-mapping-hole-punching scenario: remap the
// left mapping if it crosses the left edge of the hole's range
// 判断首条映射是否需要单独保留左侧。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_left_mapping(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &overwrite_data,
  LBAMapping left_mapping,
  op_type_t op_type)
{
  // 实际起点严格晚于映射起点时才有未覆盖前缀。
  if (overwrite_range.unaligned_begin > left_mapping.get_key()) {
    // left_mapping crosses the left edge
    assert(overwrite_range.unaligned_begin <
      left_mapping.get_key() + left_mapping.get_length());
    // 由左侧策略决定是缩短请求还是切开原映射。
    return punch_mapping_on_edge(
      ctx, overwrite_range, overwrite_data,
      std::move(left_mapping), edge_t::LEFT, op_type);
  }
  // 请求从映射开头开始，整条交给下一阶段检查。
  return base_iertr::make_ready_future<
    LBAMapping>(std::move(left_mapping));
}

// The second step in a multi-mapping-hole-punching scenario: remove
// all the mappings that are strictly inside the hole's range
// 从左侧返回的位置批量移除完全覆盖的映射。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_inner_mappings(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  LBAMapping first_mapping)
{
  // 左端用对齐位置，右端仍用精确终点，保留跨右界的记录。
  auto unaligned_len = overwrite_range.unaligned_end.template get_byte_distance<
    extent_len_t>(overwrite_range.aligned_begin);
  // 默认参数允许移除直接映射并级联处理间接引用，返回首条未删记录。
  return ctx.tm.remove_mappings_in_range(
    ctx.t, overwrite_range.aligned_begin,
    unaligned_len, std::move(first_mapping), {});
}

// The last step in the multi-mapping-hole-punching scenario: remap
// the right mapping if it crosses the right edge of the hole's range
// 判断内部删除留下的首条记录是否跨越右界。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_right_mapping(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &overwrite_data,
  LBAMapping right_mapping,
  op_type_t op_type)
{
  // 树尾或右邻已在对齐终点之外时，直接沿用当前插入位置。
  if (right_mapping.is_end() ||
      overwrite_range.aligned_end <= right_mapping.get_key()) {
    return base_iertr::make_ready_future<
      LBAMapping>(std::move(right_mapping));
  }
  // 仍有交叠才对右侧应用边缘策略。
  return punch_mapping_on_edge(
    ctx, overwrite_range, overwrite_data,
    std::move(right_mapping), edge_t::RIGHT, op_type);
}

// punch the hole whose range is within a single pending mapping
// 该辅助函数保留两端后移除整条映射，当前单映射覆盖对新块直接调用 merge_into_mapping。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_hole_in_pending_mapping(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping mapping)
{
  // 两端读回共用原映射，等待全部成功再删除。
  return merge_pending_edge(ctx, overwrite_range, data, mapping, edge_t::BOTH
  ).si_then([ctx, mapping=std::move(mapping)]() mutable {
    // 用移除后的后继定位将要重建的范围。
    return ctx.tm.remove(ctx.t, std::move(mapping));
  }).handle_error_interruptible(
    // 保留基础错误，已定位映射的意外缺失违反前提。
    base_iertr::pass_further{},
    crimson::ct_error::assert_all("impossible")
  );
}

// 跨映射打洞按左端、内部、右端依次推进，每步消费上一步的游标。
base_iertr::future<LBAMapping>
ObjectDataHandler::punch_multi_mapping_hole(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping left_mapping,
  op_type_t op_type)
{
  // 左端可能改变剩余范围起点或留下待批量删除的首条映射。
  auto mapping = co_await punch_left_mapping(
    ctx, overwrite_range, data, std::move(left_mapping), op_type);
  // 克隆源和目标使用同一映射树，左端变更后要更新源游标。
  if (overwrite_range.clonerange_info.has_value()) {
    co_await overwrite_range.clonerange_info->refresh();
  }
  // 只删除当前剩余范围完整覆盖的记录。
  mapping = co_await punch_inner_mappings(
    ctx, overwrite_range, std::move(mapping));
  // 批量删除也可能使源游标失效，进入右端前再刷新。
  if (overwrite_range.clonerange_info.has_value()) {
    co_await overwrite_range.clonerange_info->refresh();
  }
  // 最后处理可能跨界的右映射。
  mapping = co_await punch_right_mapping(
      ctx, overwrite_range, data, std::move(mapping), op_type);
  // 将洞右边第一条保留记录或树尾交给填充阶段。
  co_return mapping;
}

// 单映射覆盖先判断能否保留原映射，只有重建路径需要后续填洞。
ObjectDataHandler::write_ret
ObjectDataHandler::handle_single_mapping_overwrite(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping mapping,
  op_type_t op_type)
{
  // 用整个对齐范围选择策略，阈值比较包含块内额外字节。
  auto ehpolicy = get_edge_handle_policy(
    mapping,
    overwrite_range.aligned_begin,
    overwrite_range.aligned_len,
    op_type);
  // 保存打洞成功后的填充操作，位置由映射修改结果提供。
  auto do_overwrite = [ctx, &overwrite_range, &data, op_type](auto pos) {
    // 若已无剩余字节，直接结束以免分配空区间。
    if (overwrite_range.is_empty()) {
      // the overwrite is completed in the previous steps,
      // this can happen if delta based overwrites are involved.
      return write_iertr::now();
    }
    // 对齐后只有一块且要保留旧内容时，首尾不能各自分配一块。
    if (overwrite_range.aligned_end.template get_byte_distance<
	  extent_len_t>(overwrite_range.aligned_begin) == ctx.tm.get_block_size()
	&& (data.headbl || data.tailbl)) {
      // the range to zero is within a block
      bufferlist bl;
      // 先放入目标块未被覆盖的前缀。
      if (data.headbl) {
	bl.append(*data.headbl);
      }
      // 无实际载荷时在旧字节之间补足请求长度的零。
      if (!data.bl) {
	bl.append_zero(overwrite_range.unaligned_len);
      } else {
	// 有实际载荷则将它接在旧前缀之后。
	bl.append(*data.bl);
      }
      // 最后接回请求终点之后的旧内容。
      if (data.tailbl) {
	bl.append(*data.tailbl);
      }
      // 拼接完成后清空两端，避免普通写再次附加。
      data.headbl.reset();
      data.tailbl.reset();
      data.bl = std::move(bl);
    }
    // 完整载荷可直接按对齐区间写入，包括刚刚拼好的单块。
    if (data.bl) {
      return do_write(ctx, std::move(pos), overwrite_range, data);
    } else {
      // 无普通载荷时还要看是否持有克隆源，不能一概置零。
      if (op_type == op_type_t::OP_CLONERANGE) {
	return do_clonerange(ctx, std::move(pos), overwrite_range, data);
      } else {
	// 剩余置零请求由零预留和必要的边缘块完成。
	return do_zero(ctx, std::move(pos), overwrite_range, data);
      }
    }
  };

  // 只有重新映射分支会使用上面的填洞操作。
  switch (ehpolicy) {
  case edge_handle_policy_t::DELTA_BASED_PUNCH:
    {
      // 增量写只取请求的精确偏移，不能覆盖同块内的其他字节。
      auto unaligned_offset = mapping.get_key().template get_byte_distance<
	extent_len_t>(overwrite_range.unaligned_begin);
      auto unaligned_len = overwrite_range.unaligned_len;
      // 在原块上记录增量后即可返回。
      return delta_based_overwrite(
	ctx, unaligned_offset, unaligned_len, std::move(mapping), data.bl);
    }
  case edge_handle_policy_t::MERGE_INPLACE:
    {
      // 初次待提交的块直接修改自身内容，无须先移除映射。
      return merge_into_mapping(
	ctx, overwrite_range, data, std::move(mapping));
    }
  case edge_handle_policy_t::REMAP:
    {
      // 重新映射前检查能否直接替换一个完整数据块。
      const auto block_size = ctx.tm.get_block_size();
      // 要求有载荷且两端对齐，实际覆盖恰好一个块。
      if (data.bl.has_value() &&
          overwrite_range.is_begin_aligned(block_size) &&
          overwrite_range.is_end_aligned(block_size) &&
          overwrite_range.aligned_len == block_size &&
          // 只接受真实、稳定、未克隆且没有影子值的映射。
          mapping.is_real() &&
          !mapping.is_pending() &&
          !mapping.is_clone() &&
          !mapping.has_shadow_val() &&
          // 映射的起点和长度还必须与请求完全重合。
          mapping.get_key() == overwrite_range.aligned_begin &&
          mapping.get_length() == overwrite_range.aligned_len) {
        // 直接替换成功后无需再打洞，调用者只等待完成状态。
        return ctx.tm.replace_data_extent<ObjectDataBlock>(
          ctx.t, std::move(mapping), *data.bl
        ).discard_result();
      }
      auto fut = base_iertr::now();
      // 普通重建用位标记收集需要补读的两端。
      edge_t edge =  edge_t::NONE;
      // 起点不齐要保留首块前缀。
      if (!overwrite_range.is_begin_aligned(ctx.tm.get_block_size())) {
	edge = static_cast<edge_t>(edge | edge_t::LEFT);
      }
      // 终点不齐要保留末块后缀，两端可同时置位。
      if (!overwrite_range.is_end_aligned(ctx.tm.get_block_size())) {
	edge = static_cast<edge_t>(edge | edge_t::RIGHT);
      }
      // 完全对齐时跳过旧数据读取。
      if (edge != edge_t::NONE) {
	// 原映射仍有效时取出两端旧字节。
	fut = read_unaligned_edge_data(
	  ctx, overwrite_range, data, mapping, edge);
      }
      // 补读成功后才允许对映射打洞。
      return fut.si_then([ctx, &overwrite_range, mapping] {
	// 按对齐范围打洞，保留原映射中位于洞外的完整块。
	return ctx.tm.punch_hole_in_mapping<ObjectDataBlock>(
	  ctx.t, overwrite_range.aligned_begin,
	  overwrite_range.aligned_len, std::move(mapping));
      }).si_then([do_overwrite=std::move(do_overwrite)](auto pos) {
	// 将打洞返回的右邻交给先前保存的填充操作。
	return do_overwrite(std::move(pos));
      });
    }
  default:
    // 未识别策略无法决定如何保护旧内容。
    ceph_abort_msg("unexpected edge handling policy");
  }
}

// 跨映射覆盖先打洞，再依据两端处理后的剩余范围选取写入方式。
ObjectDataHandler::write_ret
ObjectDataHandler::handle_multi_mapping_overwrite(
  context_t ctx,
  overwrite_range_t &overwrite_range,
  data_t &data,
  LBAMapping first_mapping,
  op_type_t op_type)
{
  // 串行完成左右边缘处理和内部删除，续接取得洞的右邻。
  return punch_multi_mapping_hole(
    ctx, overwrite_range, data, std::move(first_mapping), op_type
  ).si_then([ctx, &overwrite_range, &data, op_type](auto pos) {
    // 两端可能已经吸收全部写入，此时不再产生新映射。
    if (overwrite_range.is_empty()) {
      // the overwrite is completed in the previous steps,
      // this can happen if delta based overwrites are involved.
      return write_iertr::now();
    }
    // 处理两端后若只剩一个带旧字节的块，必须一次合成。
    if (overwrite_range.aligned_end.template get_byte_distance<
	  extent_len_t>(overwrite_range.aligned_begin) == ctx.tm.get_block_size()
	&& (data.headbl || data.tailbl)) {
      // the range to zero is within a block
      bufferlist bl;
      // 先接上未被边缘策略消费的目标前缀。
      if (data.headbl) {
	bl.append(*data.headbl);
      }
      // 无载荷时为剩余实际范围补零。
      if (!data.bl) {
	bl.append_zero(overwrite_range.unaligned_len);
      } else {
	// 有载荷时只使用已经裁去边缘的中段。
	bl.append(*data.bl);
      }
      // 将目标后缀放在合成块末尾。
      if (data.tailbl) {
	bl.append(*data.tailbl);
      }
      // 已合并的前后缀不再作为独立片段传下去。
      data.headbl.reset();
      data.tailbl.reset();
      data.bl = std::move(bl);
    }
    // 实际字节已齐备时为剩余区间分配并写入数据块。
    if (data.bl) {
      return do_write(ctx, std::move(pos), overwrite_range, data);
    } else {
      // 无载荷的范围克隆仍需从源映射建立目标内容。
      if (op_type == op_type_t::OP_CLONERANGE) {
	return do_clonerange(ctx, std::move(pos), overwrite_range, data);
      } else {
	// 其余无载荷区间按置零路径填洞。
	return do_zero(ctx, std::move(pos), overwrite_range, data);
      }
    }
  });
}

// 把对象内覆盖转换为逻辑区间，交由单映射或跨映射路径完成。
ObjectDataHandler::write_ret ObjectDataHandler::overwrite(
  context_t ctx,
  laddr_t data_base,
  objaddr_t offset,
  extent_len_t len,
  std::optional<bufferlist> &&bl,
  LBAMapping first_mapping)
{
  LOG_PREFIX(ObjectDataHandler::overwrite);
  // 有载荷时它必须恰好覆盖调用方声明的字节数。
  assert(!bl.has_value() || bl->length() == len);
  // 以预留基址为原点保留块内偏移，终点不包含在请求内。
  auto unaligned_begin = data_base + offset;
  auto unaligned_end = data_base + offset + len;
  // 传入映射必须从首个对齐块或更早位置开始。
  assert(first_mapping.get_key() <= unaligned_begin.get_aligned_laddr(
    ctx.tm.get_block_size()));
  DEBUGT(
    "data_base={}, offset=0x{:x}, len=0x{:x}, "
    "aligned_begin={}, aligned_end={}",
    ctx.t, data_base, offset, len,
    unaligned_begin.get_aligned_laddr(ctx.tm.get_block_size()),
    unaligned_end.get_roundup_laddr(ctx.tm.get_block_size()));
  // 让剩余数据和可变边界存活到整个异步写链结束。
  return seastar::do_with(
    data_t{std::move(bl)},
    // 同时构造精确范围与按设备块大小向外取整的范围。
    overwrite_range_t{
      len,
      unaligned_begin,
      unaligned_end,
      ctx.tm.get_block_size()},
    // 首映射随回调移交，只由选中的分支消费。
    [first_mapping=std::move(first_mapping),
    this, ctx](auto &data, auto &overwrite_range) {
    // 精确终点仍在首映射范围内时无需遍历后继。
    if (overwrite_range.is_range_in_mapping(first_mapping)) {
      // 在这个入口有载荷表示写入，空值表示置零。
      return handle_single_mapping_overwrite(
	ctx, overwrite_range, data, std::move(first_mapping),
	data.bl.has_value() ? op_type_t::OVERWRITE : op_type_t::ZERO);
    } else {
      // 跨界时首条映射作为左侧起点，处理过程可调整剩余范围。
      return handle_multi_mapping_overwrite(
	ctx, overwrite_range, data, std::move(first_mapping),
	data.bl.has_value() ? op_type_t::OVERWRITE : op_type_t::ZERO);
    }
  });
}

// 范围克隆先提取源中无法按完整块共享的字节。
ObjectDataHandler::read_iertr::future<>
ObjectDataHandler::read_edge_for_clone_range(
  context_t ctx,
  object_data_t &object_data,
  extent_len_t offset,
  extent_len_t len,
  data_t &data)
{
  LOG_PREFIX(ObjectDataHandler::read_edge_for_clone_range);
  // 源偏移从源对象的预留基址计算。
  auto base = object_data.get_reserved_data_base();
  TRACET("object_data: {}~{} range: {}~{}",
    ctx.t, base, object_data.get_reserved_data_len(), offset, len);
  auto block_size = ctx.tm.get_block_size();
  // 两端都已对齐时不需要为源边缘发起读取。
  if (is_aligned(offset, block_size) &&
      is_aligned(offset + len, block_size)) {
    return read_iertr::now();
  }
  // 分别保存两端异步读取，统一等待后才能修改目标。
  std::vector<
    TransactionManager::get_pin_iertr::future<>> read_paddings;
  // 计算源的精确起止位置，再向下取整定位各自所在块。
  auto begin = base + offset;
  auto end = base + offset + len;
  auto aligned_offset = begin.get_aligned_laddr(block_size);
  auto aligned_end = end.get_aligned_laddr(block_size);
  // 两个位置落在同一块内时，整段都可作为普通写载荷。
  if (aligned_offset == aligned_end) {
    // the cloned range is strictly within the same block, read the
    // data from src and put it in data.bl. The clone range is effectively
    // turned into an overwrite
    // 按块起点找到包含它的映射，映射本身可能更早开始。
    return ctx.tm.get_containing_pin(ctx.t, aligned_offset
    ).si_then([begin, ctx, len](auto read_pos) {
      // 将实际起点换算成映射内字节偏移。
      auto unaligned_offset = begin.template get_byte_distance<
	extent_len_t>(read_pos.get_key());
      // 关闭零片段省略选项，使零预留也能提供完整载荷。
      return read_mapping(
	ctx, std::move(read_pos),
	unaligned_offset, len, false);
    }).si_then([&data](auto bl) {
      // 保存全部请求内容，后续直接走普通数据写入。
      data.bl = std::move(bl);
    }).handle_error_interruptible(
      // 只传递读接口错误，预留区内找不到映射属于异常。
      read_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
  }
  // 起点未对齐时单取首块中属于请求的后半段。
  if (!begin.is_aligned(block_size)) {
    // read the data of data.head_padding
    read_paddings.emplace_back(
      // 找到首块的源映射，再按映射起点计算片段偏移。
      ctx.tm.get_containing_pin(ctx.t, aligned_offset
      ).si_then([begin, ctx, block_size](auto read_pos) {
	auto unaligned_offset = begin.template get_byte_distance<
	  extent_len_t>(read_pos.get_key());
	// 取到下一个块边界，不能把中间可克隆的完整块读进来。
	auto rounded_begin = begin.get_roundup_laddr(block_size);
	auto len = rounded_begin.template get_byte_distance<
	  extent_len_t>(begin);
	// 需要明确的源字节，遇到零预留也要生成相应零串。
	return read_mapping(
	  ctx, std::move(read_pos),
	  unaligned_offset, len, false);
      }).si_then([&data](auto head_padding) {
	// 暂存源首段，稍后与目标旧前缀拼接。
	data.head_padding = std::move(head_padding);
      })
    );
  }
  // 排他终点未对齐时另取末块开头的一段。
  if (!end.is_aligned(block_size)) {
    // read the data of data.tail_padding
    read_paddings.emplace_back(
      // 从末块对齐起点定位映射。
      ctx.tm.get_containing_pin(ctx.t, aligned_end
      ).si_then([aligned_end, end, ctx](auto read_pos) {
	// 求出末块起点在映射中的位置以及到实际终点的长度。
	auto aligned_offset = aligned_end.template get_byte_distance<
	    extent_len_t>(read_pos.get_key());
	auto len = end.template get_byte_distance<
	  extent_len_t>(aligned_end);
	// 读取末块内请求覆盖的前缀。
	return read_mapping(
	  ctx, std::move(read_pos),
	  aligned_offset, len, false);
      }).si_then([&data](auto tail_padding) {
	// 将源尾段与目标的旧后缀分开保存。
	data.tail_padding = std::move(tail_padding);
      })
    );
  }
  // TODO: when_all_succeed should be utilized here, however, it doesn't
  //       actually work with interruptible errorated futures for now.
  // 等两侧异步读取都完成再把控制权交回克隆流程。
  return trans_intr::parallel_for_each(
    read_paddings, [](auto &fut) { return std::move(fut); }
  ).handle_error_interruptible(
    // 映射查询的额外错误在已预留范围内不应出现。
    read_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error")
  );
}

// 按相同对象内偏移把源区间覆盖到另一节点。
ObjectDataHandler::clone_ret ObjectDataHandler::clone_range(
  context_t ctx,
  extent_len_t srcoff,
  extent_len_t len,
  extent_len_t destoff)
{
  LOG_PREFIX(ObjectDataHandler::clone_range);
  // 双对象上下文必须持有目标节点。
  ceph_assert(ctx.d_onode);
  DEBUGT("{}->{}, {}~{}",
    ctx.t,
    ctx.onode.get_hobj(),
    ctx.d_onode->get_hobj(),
    srcoff, len);
  // doesn't support inconsistent range clone yet
  // 当前实现只支持等偏移克隆，后续两端统一使用源偏移。
  ceph_assert(srcoff == destoff);
  // 在异步链结束前保留源、目标预留描述。
  return with_objects_data(
    ctx,
    [ctx, this, srcoff, len](auto &object_data, auto &d_object_data)
    -> clone_ret {
    // 源必须已经有可用于查找映射的地址范围。
    ceph_assert(!object_data.is_null());
    data_t data;
    // 为目标准备与源预留容量相容的逻辑范围。
    auto dest_mapping = co_await prepare_data_reservation(
      ctx, *ctx.d_onode, d_object_data, object_data.get_reserved_data_len());
    // 没有返回新映射表示目标先前已有预留区。
    if (!dest_mapping) {
      auto d_base = d_object_data.get_reserved_data_base();
      // 从目标基址加共用偏移后向下对齐到首块。
      auto laddr = (d_base + srcoff).get_aligned_laddr(
	ctx.tm.get_block_size());
      // 旧预留区可能已分段，要定位真正包含目标起点的映射。
      dest_mapping = co_await ctx.tm.get_containing_pin(ctx.t, laddr
      ).handle_error_interruptible(
	clone_iertr::pass_further{},
	// 已预留位置缺失映射违反覆盖前提。
	crimson::ct_error::assert_all("unexpected enoent")
      );
    }
    // For unaligned range cloning, we need to read data.head_padding
    // and data.tail_padding from the src range, and later write into
    // the dest range with data.headbl and data.tailbl.
    // 先保存源的非整块内容，再开始改变目标映射。
    co_await read_edge_for_clone_range(
      ctx, object_data, srcoff, len, data);
    // 源映射必须按源基址定位，不能复用目标地址。
    auto base = object_data.get_reserved_data_base();
    auto begin = base + srcoff;
    auto block_size = ctx.tm.get_block_size();
    // 取得源起点所在记录，交给后续克隆及游标刷新。
    auto src_mapping = co_await ctx.tm.get_containing_pin(
      ctx.t, begin.get_aligned_laddr(block_size)
    ).handle_error_interruptible(
      clone_iertr::pass_further{},
      // 读取源边缘后仍应能找到对应映射。
      crimson::ct_error::assert_all("unexpected enoent")
    );
    // 目标打洞与补写都按目标的逻辑位置计算。
    auto d_base = d_object_data.get_reserved_data_base();
    auto unaligned_begin = d_base + srcoff;
    auto unaligned_end = unaligned_begin + len;
    // 将源游标和原始范围附在可变的目标覆盖范围上。
    auto overwrite_range = overwrite_range_t{
      len,
      unaligned_begin,
      unaligned_end,
      ctx.tm.get_block_size(),
      clone_range_t{std::move(src_mapping), base, d_base, srcoff, len}};
    // 按目标映射是否完整容纳请求选择打洞方式。
    if (overwrite_range.is_range_in_mapping(*dest_mapping)) {
      // 仅打洞后仍无普通载荷时才按克隆类型调用 do_clonerange，增量分支只消费 data.bl。
      co_await handle_single_mapping_overwrite(
	ctx, overwrite_range, data, std::move(*dest_mapping),
	op_type_t::OP_CLONERANGE);
    } else {
      // 跨映射路径在修改目标树期间还会刷新源位置。
      co_await handle_multi_mapping_overwrite(
	ctx, overwrite_range, data, std::move(*dest_mapping),
	op_type_t::OP_CLONERANGE);
    }
  });
}

// 置零复用覆盖流程，以空载荷表达没有用户数据要复制。
ObjectDataHandler::zero_ret ObjectDataHandler::zero(
  context_t ctx,
  objaddr_t offset,
  extent_len_t len)
{
  // 预留描述由外层持有，成功后按需写回对象节点。
  return with_object_data(
    ctx,
    [this, ctx, offset, len](auto &object_data) {
      LOG_PREFIX(ObjectDataHandler::zero);
      DEBUGT("zero to 0x{:x}~0x{:x}, object_data: {}~0x{:x}, is_null {}",
             ctx.t,
             offset,
             len,
             object_data.get_reserved_data_base(),
             object_data.get_reserved_data_len(),
             object_data.is_null());
      // 用向上取整的请求终点核对容量，必要时新建零预留。
      return prepare_data_reservation(
	ctx,
	ctx.onode,
	object_data,
	p2roundup(offset + len, ctx.tm.get_block_size())
      ).si_then([this, ctx, offset, len, &object_data](auto mapping) {
	// 后续定位使用真实预留地址。
	auto data_base = object_data.get_reserved_data_base();
	// 新建时返回的单条映射已经覆盖整个对象。
	if (mapping) {
	  // 直接以该映射和空载荷进入置零路径。
	  return overwrite(
	    ctx, data_base, offset, len,
	    std::nullopt, std::move(*mapping));
	}
	// 已有预留区时先换算实际逻辑起点。
	laddr_offset_t l_start = data_base + offset;
	// 查找覆盖首块的现有记录，允许其起点早于请求。
	return ctx.tm.get_containing_pin(
	  ctx.t, l_start.get_aligned_laddr(ctx.tm.get_block_size())
	).si_then([this, ctx, data_base, offset, len](auto pin) {
	  // 以查到的映射开始覆盖，保留请求外的旧字节。
	  return overwrite(
	    ctx, data_base, offset, len,
	    std::nullopt, std::move(pin));
	}).handle_error_interruptible(
	  write_iertr::pass_further{},
	  // 预留范围应连续有映射，缺键不能当作零数据吞掉。
	  crimson::ct_error::assert_all("unexpected enoent")
	);
      });
    });
}

// 为触碰到的对象建立预留描述，不写入实际数据。
ObjectDataHandler::touch_ret
ObjectDataHandler::touch(context_t ctx)
{
  // 通过单对象包装在成功时回写新取得的地址。
  return with_object_data(ctx, [this, ctx](auto &obj_data) {
    // 只需要确保容量，后续没有覆盖操作消费返回的映射。
    return prepare_data_reservation(
      ctx, ctx.onode, obj_data, max_object_size
    ).discard_result();
  });
}

// 分片已检查对象大小并按需分离共享映射，这里负责预留地址并写入数据。
ObjectDataHandler::write_ret ObjectDataHandler::write(
  context_t ctx,
  objaddr_t offset,
  const bufferlist &bl)
{
  // 分片的 _write 用 do_with 持有输入和处理器，下面的续接可跨越预留与查找借用两者。
  return with_object_data(
    ctx,
    [this, ctx, offset, &bl](auto &object_data) {
      LOG_PREFIX(ObjectDataHandler::write);
      DEBUGT("writing to 0x{:x}~0x{:x}, object_data: {}~0x{:x}, is_null {}",
             ctx.t,
             offset,
	     bl.length(),
	     object_data.get_reserved_data_base(),
	     object_data.get_reserved_data_len(),
             object_data.is_null());
      // 将写入末端向上取整作为容量要求，实际写入仍按原长度。
      return prepare_data_reservation(
	ctx,
	ctx.onode,
	object_data,
	p2roundup(offset + bl.length(), ctx.tm.get_block_size())
      ).si_then([this, ctx, offset, &object_data, &bl]
		(auto mapping) -> write_ret {
	// 从更新后的描述取得本次写入使用的逻辑基址。
	auto data_base = object_data.get_reserved_data_base();
	// 首次预留直接提供覆盖全部容量的零映射。
	if (mapping) {
	  // 将载荷副本和新映射一起移交，省去再次查询。
	  return overwrite(
	    ctx, data_base, offset, bl.length(),
	    bufferlist(bl), std::move(*mapping));
	}
	// 复用已有预留时，起点可能落在多条映射中的任意一条。
	laddr_offset_t l_start = data_base + offset;
	// 按首个对齐块查包含关系，无须请求起点恰好是映射键。
	return ctx.tm.get_containing_pin(
	  ctx.t, l_start.get_aligned_laddr(ctx.tm.get_block_size())
	).si_then([this, ctx, offset, data_base, &bl](auto pin) {
	  // 把现有映射和未对齐的原始偏移一起交给覆盖路径。
	  return overwrite(
	    ctx, data_base, offset, bl.length(),
	    bufferlist(bl), std::move(pin));
	}).handle_error_interruptible(
	  write_iertr::pass_further{},
	  // 已预留范围缺少映射按不变量失败处理。
	  crimson::ct_error::assert_all("unexpected enoent")
	);
      });
    });
}

// 从新终点到预留区末尾置零，保留对象的逻辑基址。
ObjectDataHandler::clear_ret ObjectDataHandler::trim_data_reservation(
  context_t ctx, object_data_t &object_data, extent_len_t size)
{
  LOG_PREFIX(ObjectDataHandler::trim_data_reservation);
  DEBUGT("{}~0x{:x}, 0x{:x}",
    ctx.t, object_data.get_reserved_data_base(),
    object_data.get_reserved_data_len(), size);
  // 裁剪只适用于已有预留且新终点未越界的对象。
  ceph_assert(!object_data.is_null());
  ceph_assert(size <= object_data.get_reserved_data_len());
  auto data_base = object_data.get_reserved_data_base();
  // 保留新终点的块内位置，便于保存截断块中的前缀。
  auto unaligned_begin = data_base + size;
  // 从截断点所在整块定位首条映射。
  return ctx.tm.get_containing_pin(
    ctx.t, unaligned_begin.get_aligned_laddr(ctx.tm.get_block_size())
  ).si_then([ctx, data_base, size, this,
	    unaligned_begin, &object_data](auto mapping) {
    std::ignore = unaligned_begin;
    // 找到的映射必须真正包含精确截断点。
    assert(mapping.get_key() <= unaligned_begin &&
      mapping.get_key() + mapping.get_length() > unaligned_begin);
    // 清理长度按预留容量计算，不受原可见大小限制。
    auto data_len = object_data.get_reserved_data_len();
    // 空载荷使后续选择置零策略，未直接删除预留描述。
    return overwrite(
      ctx, data_base, size, data_len - size,
      std::nullopt, std::move(mapping));
  }).handle_error_interruptible(
    clear_iertr::pass_further{},
    // 找不到截断点所在记录属于意外错误。
    crimson::ct_error::assert_all("unexpected enoent")
  );
}

// 批量读取对齐的数据块，再按对象请求的精确字节范围组装结果。
ObjectDataHandler::read_ret ObjectDataHandler::read(
  context_t ctx,
  objaddr_t obj_offset,
  extent_len_t len)
{
  LOG_PREFIX(ObjectDataHandler::read);
  // 每条映射同时记录底层对齐读参数和返回给上层的切片。
  struct read_t : TransactionManager::read_pin_t<ObjectDataBlock> {
    // 从对齐读取结果开头还要跳过的字节数。
    extent_len_t unaligned_start_offset = 0;
    // 本条映射实际贡献给调用者的字节数。
    extent_len_t unaligned_len = 0;
    // 基类接管映射和对齐范围，派生字段保留裁剪依据。
    read_t(
      LBAMapping mapping,
      extent_len_t aligned_off,
      extent_len_t aligned_len,
      extent_len_t unaligned_start_offset,
      extent_len_t unaligned_len)
      : read_pin_t(std::move(mapping), aligned_off, aligned_len),
	unaligned_start_offset(unaligned_start_offset),
	unaligned_len(unaligned_len) {}
  };
  // 结果和待读列表都随协程跨越批量读取。
  auto ret = bufferlist();
  auto rpins = std::vector<read_t>();
  // 保持对象预留信息在本次读取期间有效。
  auto guarded_obj_data = guard_object_data(ctx);
  auto &object_data = guarded_obj_data.object_data;
  DEBUGT("reading {}~0x{:x}",
	 ctx.t,
	 object_data.get_reserved_data_base(),
	 object_data.get_reserved_data_len());
  /* Assumption: callers ensure that onode size is <= reserved
   * size and that len is adjusted here prior to call */
  // 上层已按对象大小裁剪，这里要求请求非空且完全落在预留区内。
  ceph_assert(!object_data.is_null());
  ceph_assert((obj_offset + len) <= object_data.get_reserved_data_len());
  ceph_assert(len > 0);
  // 从对象内偏移换算出精确逻辑起点和排他终点。
  laddr_offset_t l_start =
    object_data.get_reserved_data_base() + obj_offset;
  laddr_offset_t l_end = l_start + len;
  // 首块向下、末端向上取整，查找覆盖整个请求的映射。
  laddr_t aligned_start = l_start.get_aligned_laddr(
    ctx.tm.get_block_size());
  loffset_t aligned_length =
      l_end.get_roundup_laddr(ctx.tm.get_block_size()).get_byte_distance<
	loffset_t>(aligned_start);
  // 一次取回对齐区间内的映射，包含表示空洞的零预留。
  auto _pins = co_await ctx.tm.get_pins(
    ctx.t,
    aligned_start,
    aligned_length);
  // offset~len falls within reserved region and len > 0
  // 至少一条记录覆盖首字节，映射起点允许更早。
  ceph_assert(_pins.size() >= 1);
  ceph_assert(_pins.front().get_key() <= l_start);
  // 用当前位置跟踪下一次尚未读取的逻辑字节。
  auto l_current = l_start;
  // 依逻辑顺序为每条相交映射构造一项读取计划。
  for (auto &pin : _pins) {
    auto pin_start = pin.get_key();
    extent_len_t read_start;
    extent_len_t read_start_aligned;
    // 首映射可能有一段数据位于请求之前。
    if (l_current == l_start) { // first pin may skip head
      ceph_assert(l_current.get_aligned_laddr(
	ctx.tm.get_block_size()) >= pin_start);
      // 实际读取偏移从映射起点计算。
      read_start = l_current.template
	get_byte_distance<extent_len_t>(pin_start);
      // 底层读取需从完整块边界开始。
      read_start_aligned = p2align(read_start, ctx.tm.get_block_size());
    } else { // non-first pin must match start
      assert(l_current > l_start);
      // 后续记录必须无缝衔接，空洞也应有零预留记录。
      ceph_assert(l_current == pin_start);
      // 非首映射从头开始，两个偏移都为零。
      read_start = 0;
      read_start_aligned = 0;
    }

    // 每条参与的映射都应与剩余请求有非空交集。
    ceph_assert(l_current < l_end);
    auto pin_len = pin.get_length();
    assert(pin_len > 0);
    // 用映射长度取得排他终点。
    laddr_offset_t pin_end = pin_start + pin_len;
    assert(l_current < pin_end);
    // 最后一条只读到请求终点，不能把后续内容交给调用者。
    laddr_offset_t l_current_end = std::min(pin_end, l_end);
    extent_len_t read_len =
      l_current_end.get_byte_distance<extent_len_t>(l_current);

    // 零预留只占结果中的位置，无须向设备读取数据。
    if (pin.is_zero_reserved()) {
      DEBUGT("got {}~0x{:x} from zero-pin {}~0x{:x}",
	ctx.t,
	l_current,
	read_len,
	pin_start,
	pin_len);
      // 先推进逻辑位置，再登记仅保留输出长度的占位项。
      l_current = l_current_end;
      rpins.emplace_back(pin, 0, 0, 0, read_len);
      // 跳过真实映射的对齐读取计算。
      continue;
    }

    // non-zero pin
    // 普通数据将本段终点向上补齐到完整块。
    laddr_t l_current_end_aligned =
      l_current_end.get_roundup_laddr(ctx.tm.get_block_size());
    extent_len_t read_len_aligned =
      l_current_end_aligned.get_byte_distance<extent_len_t>(pin_start);
    // 扣除跳过的对齐前缀，得到实际向底层索取的长度。
    read_len_aligned -= read_start_aligned;
    // 记录返回缓冲区中仍需跳过的块内前缀。
    extent_len_t unalign_start_offset = read_start - read_start_aligned;
    DEBUGT("reading {}~0x{:x} from pin {}~0x{:x}",
      ctx.t,
      l_current,
      read_len,
      pin_start,
      pin_len);

    // 顺序保存每个读请求，避免按异步完成顺序拼接。
    rpins.emplace_back(
      pin, read_start_aligned, read_len_aligned,
      unalign_start_offset, read_len);
    // 下一条从本段实际终点继续。
    l_current = l_current_end;
  }
  // 等待各映射并行读取，事务管理器跳过零预留并补全间接映射。
  co_await ctx.tm.read_pins<ObjectDataBlock>(ctx.t, rpins
  ).handle_error_interruptible(
    // 允许的读取失败向上传递，失败时不组装部分结果。
    read_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "ObjectDataHandler::read hit invalid error"
    )
  );
  // 用对象前缀汇总此次读取涉及的设备层级。
  auto prefix = l_start.get_laddr().get_object_prefix();
  // 初始假设没有访问非冷设备，零预留不会改变该判断。
  bool all_cold = true;
  // 按读取计划原顺序消费结果。
  for (auto &pin : rpins) {
    // 零预留直接补齐所需零字节，没有数据块结果可取。
    if (pin.mapping.is_zero_reserved()) {
      ret.append_zero(pin.unaligned_len);
      continue;
    }
    // 取出已完成的读取结果，通过映射视图还原对应区间。
    auto maybe_indirect_extent = pin.get_result();
    auto aligned_bl = maybe_indirect_extent.get_range(
	pin.partial_off, pin.partial_len);
    // 实际需要的长度较短时丢弃对齐引入的额外字节。
    if (pin.unaligned_len < pin.partial_len) {
      ceph::bufferlist unaligned_bl;
      // 从先前记录的块内起点截出精确片段。
      unaligned_bl.substr_of(
	  aligned_bl, pin.unaligned_start_offset, pin.unaligned_len);
      // 将裁剪结果接到此前各映射的内容之后。
      ret.append(std::move(unaligned_bl));
    } else {
      // 等长意味着没有额外前缀，可以直接转移整段。
      assert(pin.unaligned_len == pin.partial_len);
      assert(pin.unaligned_start_offset == 0);
      ret.append(std::move(aligned_bl));
    }
    DEBUGT("got extent: {}", ctx.t, *maybe_indirect_extent.extent);
    // 按底层区间的物理地址判断设备层级。
    auto paddr = maybe_indirect_extent.extent->get_paddr();
    // 任一真实块来自非冷设备都会清除此标志。
    all_cold &= ctx.tm.is_cold_device(paddr.get_device_id());

    // 只有绝对物理地址才按设备计入本事务的冷热命中次数。
    if (paddr.is_absolute()) {
      ctx.tm.update_read_ratio(ctx.t, paddr.get_device_id());
    }

  }
  // 至少访问一个非冷块才更新对象前缀的读热度。
  if (!all_cold) {
    assert(ctx.tm.is_prefix_cached(prefix));
    // 通知逻辑桶本次读取命中了该对象。
    ctx.tm.update_logical_bucket_for_read(prefix);
  }
  // 全部命中冷层时也汇总计数，零预留没有贡献设备命中。
  ctx.tm.submit_read_ratio(ctx.t);
  // 前面的切片已按逻辑地址拼好，返回值不包含对齐扩读的字节。
  co_return std::move(ret);
}

// 从映射计算对象中的有效数据段，不读取块内容。
ObjectDataHandler::fiemap_ret ObjectDataHandler::fiemap(
  context_t ctx,
  objaddr_t obj_offset,
  extent_len_t len)
{
  // 用有序表跨异步查询累积对象内起点和长度。
  return seastar::do_with(
    std::map<uint64_t, uint64_t>(),
    [ctx, obj_offset, len](auto &ret) {
    // 在当前对象预留描述有效期间完成映射遍历。
    return with_object_data(
      ctx,
      [ctx, obj_offset, len, &ret](const auto &object_data) {
      LOG_PREFIX(ObjectDataHandler::fiemap);
      DEBUGT(
	"0x{:x}~0x{:x}, reservation {}~0x{:x}",
        ctx.t,
        obj_offset,
        len,
        object_data.get_reserved_data_base(),
        object_data.get_reserved_data_len());
      /* Assumption: callers ensure that onode size is <= reserved
       * size and that len is adjusted here prior to call */
      // 与普通读取一样，要求上层已将非空请求裁到有效范围。
      ceph_assert(!object_data.is_null());
      ceph_assert((obj_offset + len) <= object_data.get_reserved_data_len());
      ceph_assert(len > 0);
      // 先记录精确边界，随后按块扩展查找范围。
      laddr_offset_t l_start =
        object_data.get_reserved_data_base() + obj_offset;
      laddr_offset_t l_end = l_start + len;
      // 只对映射查询向外取整，返回给上层时仍按原边界裁剪。
      laddr_t aligned_start = l_start.get_aligned_laddr(
	ctx.tm.get_block_size());
      loffset_t aligned_length =
	  l_end.get_roundup_laddr(ctx.tm.get_block_size()).get_byte_distance<
	    loffset_t>(aligned_start);
      // 查询整个对齐区间，零预留也会出现在结果中。
      return ctx.tm.get_pins(
        ctx.t,
	aligned_start,
	aligned_length
      ).si_then([l_start, len, &object_data, &ret](auto &&pins) {
	// 预留范围应从请求首字节起就有映射覆盖。
	ceph_assert(pins.size() >= 1);
        ceph_assert(pins.front().get_key() <= l_start);
	// 跟踪上一个有效数据段的排他终点，用来识别连续区间。
	auto off = l_start;
	// 按地址递增遍历，空洞不写入结果也不推进有效段的终点。
	for (auto &&i: pins) {
	  // 只排除零预留，实际内容碰巧全零的数据块仍算有效段。
	  if (!i.is_zero_reserved()) {
	    // 取映射与原始请求的交集，排除对齐多查到的字节。
	    laddr_offset_t ret_left = std::max(laddr_offset_t(i.get_key(), 0), l_start);
	    laddr_offset_t ret_right = std::min(
	      i.get_key() + i.get_length(),
	      l_start + len);
	    // 每条有效映射至少要贡献一个字节。
	    assert(ret_right > ret_left);
	    // 新段紧接上一个有效段时直接增加末项长度。
	    if (off == ret_left && !ret.empty()) {
	      ret.rbegin()->second += ret_right.get_byte_distance<uint64_t>(ret_left);
	    } else {
	      // 首个有效段或跨过空洞时新建一项。
	      ret.emplace(
		std::make_pair(
		  // 键为相对对象预留基址的偏移，值为交集字节数。
		  ret_left.get_byte_distance<uint64_t>(
		    object_data.get_reserved_data_base()),
		  ret_right.get_byte_distance<uint64_t>(ret_left)
		));
	    }
	    // 保存最新终点，下一轮据此判断能否合并。
	    off = ret_right;
	  }
	}
      });
    }).si_then([&ret] {
      // 所有映射处理完后移交有序区间表。
      return std::move(ret);
    });
  });
}

// 按新终点与预留容量的关系决定清尾、建预留区或直接完成。
ObjectDataHandler::truncate_ret ObjectDataHandler::truncate(
  context_t ctx,
  objaddr_t offset)
{
  // 成功时由包装函数同步可能新建的预留描述。
  return with_object_data(
    ctx,
    [this, ctx, offset](auto &object_data) {
      LOG_PREFIX(ObjectDataHandler::truncate);
      DEBUGT("truncating {}~0x{:x} offset: 0x{:x}",
	     ctx.t,
	     object_data.get_reserved_data_base(),
	     object_data.get_reserved_data_len(),
	     offset);
      // 新终点落在预留区内时，将后续内容恢复为零。
      if (offset < object_data.get_reserved_data_len()) {
	return trim_data_reservation(ctx, object_data, offset);
      // 超出现有预留长度时按新终点检查所需容量。
      } else if (offset > object_data.get_reserved_data_len()) {
	// 此处只需建立预留区，无须继续使用首次分配返回的映射。
	return prepare_data_reservation(
	  ctx,
	  ctx.onode,
	  object_data,
	  p2roundup(offset, ctx.tm.get_block_size())).discard_result();
      } else {
	// 恰好位于预留末端时没有尾部可清理。
	return truncate_iertr::now();
      }
    });
}

// 清空已有数据沿用从对象开头裁剪的路径。
ObjectDataHandler::clear_ret ObjectDataHandler::clear(
  context_t ctx)
{
  // 保持节点和预留描述与本次事务关联。
  return with_object_data(
    ctx,
    [this, ctx](auto &object_data) {
      LOG_PREFIX(ObjectDataHandler::clear);
      DEBUGT("clearing: {}~{}",
	     ctx.t,
	     object_data.get_reserved_data_base(),
	     object_data.get_reserved_data_len());
      // 从未预留过地址的对象无数据可清，直接成功。
      if (object_data.is_null()) {
	return clear_iertr::now();
      }
      // 从零开始覆盖整个预留区，这里没有把节点基址清为空地址。
      return trim_data_reservation(ctx, object_data, 0);
    });
}

// 修改共享直接映射的对象前，把临时节点中的旧布局分离到真实节点。
ObjectDataHandler::clone_ret
ObjectDataHandler::copy_on_write(
  context_t ctx)
{
  LOG_PREFIX(ObjectDataHandler::copy_on_write);
  // 源保存旧描述，目标已由上层暂时移出数据与元数据根。
  return with_objects_data(
    ctx,
    [FNAME, ctx, this](auto &object_data, auto &d_object_data) -> clone_ret
  {
    // 按旧预留基址取得首映射，克隆和清理都需要这个位置。
    auto mapping = co_await ctx.tm.get_pin(
      ctx.t, object_data.get_reserved_data_base()
    ).handle_error_interruptible(
      clone_iertr::pass_further{},
      // 已标记共享的源应能找到首条映射。
      crimson::ct_error::assert_all("unexpected enoent")
    );
    // 迁移现有引用时关闭计数更新，避免像新增快照那样额外增加引用。
    co_await do_clone(ctx, object_data, d_object_data, mapping, false);
    DEBUGT("{} -> {}",
      ctx.t,
      object_data.get_reserved_data_base(),
      d_object_data.get_reserved_data_base());
    // 保存原范围供清理和同版本元数据查找。
    auto old_base = object_data.get_reserved_data_base();
    auto old_len = object_data.get_reserved_data_len();
    // 真实节点仍应带有触发本次分离的标志。
    assert(ctx.d_onode->need_cow());
    // 此时只清除事务内标志，旧映射清理和元数据迁移成功后分片才继续写入。
    ctx.d_onode->unset_need_cow(ctx.t);
    // 跳过所有真实直接映射，只删间接记录而不递减其目标引用，零预留仍按普通路径移除。
    co_await ctx.tm.remove_mappings_in_range(
      ctx.t, old_base, old_len, std::move(mapping), {false, true}
    ).handle_error_interruptible(
      clone_iertr::pass_further{},
      // 旧范围内缺失预期映射属于异常，成功时无需使用后继。
      crimson::ct_error::assert_all("unexpected enoent")
    ).discard_result();

    // 在旧版本的元数据地址范围从第零块开始搜索。
    auto old_md_start = old_base.with_metadata().with_offset_by_blocks(0);
    // 取不小于起点的首条记录，元数据区允许为空。
    auto md_mapping = co_await ctx.tm.lower_bound_pin(ctx.t, old_md_start);
    // 若已到树尾或进入另一个版本，就没有归属本版本的元数据要搬。
    if (md_mapping.is_end() ||
	md_mapping.get_key().get_clone_prefix() !=
	old_md_start.get_clone_prefix()) {
      co_return;
    }
    // 从新数据基址派生同一版本的元数据前缀。
    auto new_prefix = d_object_data
	.get_reserved_data_base()
	.get_clone_prefix()
	.with_metadata();
    // 在目标元数据区定位插入位置。
    auto md_dst_mapping = co_await ctx.tm.lower_bound_pin(ctx.t, new_prefix);
    // 连同间接映射一起迁移，上层随后更新对象的元数据根。
    co_await ctx.tm.move_region(
      ctx.t, md_mapping, md_dst_mapping, new_prefix, true);
  });
}

// 整对象克隆先为目标选择新的版本地址，再用源映射替换目标零预留。
ObjectDataHandler::clone_ret
ObjectDataHandler::do_clone(
  context_t ctx,
  object_data_t &object_data,
  object_data_t &d_object_data,
  LBAMapping first_mapping,
  bool updateref)
{
  LOG_PREFIX(ObjectDataHandler::do_clone);
  // 调用方必须先腾空目标的数据描述。
  assert(d_object_data.is_null());
  // 以源预留容量为复制跨度，包含尚未写入的零区间。
  auto old_base = object_data.get_reserved_data_base();
  auto old_len = object_data.get_reserved_data_len();
  // 目标尚无预留，成功时应获得新的完整零映射。
  auto mapping = co_await prepare_data_reservation(
    ctx, *ctx.d_onode, d_object_data, old_len);
  ceph_assert(mapping.has_value());
  // 要求同一对象前缀下的不同版本，避免源和目标地址重合。
  assert(old_base.get_object_prefix() == mapping->get_key().get_object_prefix());
  assert(old_base.get_clone_prefix() != mapping->get_key().get_clone_prefix());
  DEBUGT("new obj reserve_data_base: {}, len 0x{:x}",
    ctx.t,
    d_object_data.get_reserved_data_base(),
    d_object_data.get_reserved_data_len());
  // 移除刚取得的占位映射，保留其后继供克隆插入。
  auto pos = co_await ctx.tm.remove(ctx.t, std::move(*mapping)
  ).handle_error_interruptible(
    clone_iertr::pass_further{},
    // 刚分配的占位映射不应在同一事务中消失。
    crimson::ct_error::assert_all("unexpected enoent")
  );
  // 使用新预留的实际地址和完整长度。
  auto base = d_object_data.get_reserved_data_base();
  auto len = d_object_data.get_reserved_data_len();
  // 从零偏移克隆全部映射，引用是否新增由此次操作的目的决定。
  auto cr_ret = co_await ctx.tm.clone_range(
    ctx.t, old_base, base, 0, len, std::move(pos),
    std::move(first_mapping), updateref);
  // 只有共享了直接映射，源才需要防止将来的写入影响其他版本。
  if (cr_ret.shared_direct_mapping) {
    // 普通克隆在源上置位，写时复制使用的临时源会忽略这次设置。
    ctx.onode.set_need_cow(ctx.t);
  }
}

// 普通克隆为目标增加一份对源内容的引用。
ObjectDataHandler::clone_ret ObjectDataHandler::clone(
  context_t ctx)
{
  // 两个对象的预留描述一起跨越异步查找和克隆。
  return with_objects_data(
    ctx,
    [ctx, this](auto &object_data, auto &d_object_data) {
    // 目标不得带有需要另行清理的旧预留区。
    ceph_assert(d_object_data.is_null());
    // 源没有数据地址时目标也保持为空。
    if (object_data.is_null()) {
      return clone_iertr::now();
    }
    // 从源预留起点查找克隆所需的第一条记录。
    return ctx.tm.get_pin(ctx.t, object_data.get_reserved_data_base()
    ).si_then([this, &object_data, &d_object_data, ctx](auto mapping) {
      ceph_assert(ctx.d_onode);
      // 启用引用计数更新，记录此次克隆新增的共享关系。
      return do_clone(ctx, object_data, d_object_data, std::move(mapping), true);
    }).handle_error_interruptible(
      clone_iertr::pass_further{},
      // 已有预留却没有首映射时不能静默克隆为空对象。
      crimson::ct_error::assert_all("unexpected enoent")
    );
  });
}

// 改名时先迁移数据映射，再把同版本的元数据移到目标前缀。
ObjectDataHandler::rename_ret
ObjectDataHandler::rename(context_t ctx)
{
  // 临时源允许把间接映射本身一并迁移。
  bool move_indirect = true;
  // 普通源跨对象迁移时需复制间接映射对应的内容。
  if (!ctx.onode.get_hobj().is_temp()) {
    // we are moving an object in a logical pool
    // to another object, we should copy the content
    // of indirect mappings to the new location
    // instead of moving indirect mappings directly
    // 禁止直接移动间接记录，让事务管理器改走内容复制路径。
    move_indirect = false;
  }
  // 保持两个预留描述直到数据与元数据迁移结束。
  return with_objects_data(
    ctx,
    [ctx, this, move_indirect](object_data_t &src, object_data_t &dst)
    -> rename_ret {
    // 源应已有数据范围，目标必须尚未占用逻辑地址。
    ceph_assert(!src.is_null());
    ceph_assert(dst.is_null());
    // 按目标身份分配新预留，从返回的占位映射取得目标位置。
    auto dst_mapping = co_await prepare_data_reservation(
      ctx, *ctx.d_onode, dst, src.get_reserved_data_len());
    assert(dst_mapping);
    // 通过源基址找到迁移起点。
    auto src_mapping = co_await ctx.tm.get_pin(
      ctx.t, src.get_reserved_data_base()
    ).handle_error_interruptible(
      rename_iertr::pass_further{},
      // 源预留的首条记录应存在，额外的查找错误视为异常。
      crimson::ct_error::assert_all("invalid error")
    );
    // 先记住目标地址，移除占位后游标将指向后继。
    auto dst_prefix = dst_mapping->get_key();
    // 为迁入的映射腾出目标区间。
    dst_mapping = co_await ctx.tm.remove(
      ctx.t, std::move(*dst_mapping)
    ).handle_error_interruptible(
      rename_iertr::pass_further{},
      // 目标刚刚预留，移除失败只允许传递基础事务错误。
      crimson::ct_error::assert_all("invalid error")
    );
    // 目标删除可能改变源所在树节点，移动前重新取得有效游标。
    src_mapping = co_await src_mapping.refresh();
    // 把源数据迁往目标地址，间接记录的处理取决于源是否为临时对象。
    co_await ctx.tm.move_region(
      ctx.t,
      std::move(src_mapping),
      std::move(*dst_mapping),
      dst_prefix,
      move_indirect);

    // 切换到源版本的元数据空间，从其首块开始搜索。
    auto old_md_start = src.get_reserved_data_base()
      .with_metadata()
      .with_offset_by_blocks(0);
    // 查找首条可能属于该版本的元数据映射。
    auto md_mapping = co_await ctx.tm.lower_bound_pin(ctx.t, old_md_start);
    // 找不到或已跨版本时结束，不能继续移动相邻对象的元数据。
    if (md_mapping.is_end() ||
	md_mapping.get_key().get_clone_prefix() !=
	old_md_start.get_clone_prefix()) {
      co_return;
    }
    // 从目标数据位置派生目标元数据前缀，保持两者版本一致。
    auto new_prefix = dst
	.get_reserved_data_base()
	.get_clone_prefix()
	.with_metadata();
    // 取得目标元数据范围的插入位置。
    auto md_dst_mapping = co_await ctx.tm.lower_bound_pin(ctx.t, new_prefix);
    // 沿用数据迁移的间接映射策略，等待元数据移动完成再返回。
    co_await ctx.tm.move_region(
      ctx.t,
      md_mapping,
      md_dst_mapping,
      new_prefix,
      move_indirect);
  });
}

} // namespace crimson::os::seastore

