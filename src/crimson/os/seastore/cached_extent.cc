// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/transaction.h"

#include "crimson/common/log.h"

#include "crimson/os/seastore/btree/fixed_kv_node.h"
#include "crimson/os/seastore/lba_mapping.h"
#include "crimson/os/seastore/logical_child_node.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore_tm);
  }
}

namespace crimson::os::seastore {

#ifdef DEBUG_CACHED_EXTENT_REF

void intrusive_ptr_add_ref(CachedExtent *ptr)
{
  intrusive_ptr_add_ref(
    static_cast<boost::intrusive_ref_counter<
    CachedExtent,
    boost::thread_unsafe_counter>*>(ptr));
    logger().debug("intrusive_ptr_add_ref: {}", *ptr);
}

void intrusive_ptr_release(CachedExtent *ptr)
{
  logger().debug("intrusive_ptr_release: {}", *ptr);
  intrusive_ptr_release(
    static_cast<boost::intrusive_ref_counter<
    CachedExtent,
    boost::thread_unsafe_counter>*>(ptr));
}

#endif

std::ostream &operator<<(std::ostream &out, CachedExtent::extent_state_t state)
{
  switch (state) {
  case CachedExtent::extent_state_t::INITIAL_WRITE_PENDING:
    return out << "INITIAL_WRITE_PENDING";
  case CachedExtent::extent_state_t::MUTATION_PENDING:
    return out << "MUTATION_PENDING";
  case CachedExtent::extent_state_t::CLEAN:
    return out << "CLEAN";
  case CachedExtent::extent_state_t::DIRTY:
    return out << "DIRTY";
  case CachedExtent::extent_state_t::EXIST_CLEAN:
    return out << "EXIST_CLEAN";
  case CachedExtent::extent_state_t::EXIST_MUTATION_PENDING:
    return out << "EXIST_MUTATION_PENDING";
  case CachedExtent::extent_state_t::INVALID:
    return out << "INVALID";
  default:
    return out << "UNKNOWN";
  }
}

std::ostream &operator<<(std::ostream &out, const extent_pin_state_t &s) {
  switch (s) {
  case extent_pin_state_t::Fresh:
    return out << "Fresh";
  case extent_pin_state_t::PendingPromote:
    return out << "PendingPromote";
  case extent_pin_state_t::Promoting:
    return out << "Promoting";
  case extent_pin_state_t::WarmIn:
    return out << "WarmIn";
  case extent_pin_state_t::Hot:
    return out << "Hot";
  case extent_pin_state_t::Max:
    return out << "Max";
  default:
    __builtin_unreachable();
    return out;
  }
}

std::ostream &operator<<(std::ostream &out, const CachedExtent &ext)
{
  return ext.print(out);
}

// 视图借用所属事务，挂在集合中时由事务编号确定位置。
trans_spec_view_t::trans_spec_view_t(
  Transaction &t) : t(&t) {}

// 两个视图按事务编号排序，空指针统一按零比较。
bool trans_spec_view_t::cmp_t::operator()(
  const trans_spec_view_t &lhs,
  const trans_spec_view_t &rhs) const
{
  transaction_id_t l = ((lhs.t == nullptr) ? 0 : lhs.t->get_trans_id());
  transaction_id_t r = ((rhs.t == nullptr) ? 0 : rhs.t->get_trans_id());
  return l < r;
}

// 用裸编号查集合时，左侧无需构造临时视图。
bool trans_spec_view_t::cmp_t::operator()(
  const transaction_id_t &lhs,
  const trans_spec_view_t &rhs) const
{
  transaction_id_t r = ((rhs.t == nullptr) ? 0 : rhs.t->get_trans_id());
  return lhs < r;
}

// 反向比较沿用相同的空值约定，让两种查找方向判等一致。
bool trans_spec_view_t::cmp_t::operator()(
  const trans_spec_view_t &lhs,
  const transaction_id_t &rhs) const
{
  transaction_id_t l = ((lhs.t == nullptr) ? 0 : lhs.t->get_trans_id());
  return l < rhs;
}

// 物理索引不持有引用，最后一个持有者释放对象时需主动摘除节点。
CachedExtent::~CachedExtent()
{
  // 已经被替换或移出的旧实例没有所属索引。
  if (parent_index) {
    assert(is_linked_to_index());
    // 通过索引删除才能同时扣减覆盖字节数。
    parent_index->erase(*this);
  }
}
// 为事务选择候选版本，调用者仍须检查返回实例是否已失效。
CachedExtent* CachedExtent::maybe_get_transactional_view(Transaction &t) {
  // 弱事务直接沿用传入实例，跳过私有副本与退休记录查询。
  if (t.is_weak()) {
    return this;
  }

  auto tid = t.get_trans_id();
  // 传入的若已是待提交版本，只允许所属事务直接使用。
  if (is_pending()) {
    ceph_assert(is_pending_in_trans(tid));
    return this;
  }

  // 从共享版本查找时，优先返回当前事务自己的写副本。
  if (!mutation_pending_extents.empty()) {
    // 用事务编号定位，其他事务的改动不会遮住本次读取。
    auto it = mutation_pending_extents.find(tid, trans_spec_view_t::cmp_t());
    if (it != mutation_pending_extents.end()) {
      // 此集合挂的是修改副本自身的基类节点，可以转回区间对象。
      return (CachedExtent*)&(*it);
    }
  }

  // 只有未找到写副本时才检查这笔事务是否已淘汰旧映射。
  if (!retired_transactions.empty()) {
    auto it = retired_transactions.find(tid, trans_spec_view_t::cmp_t());
    if (it != retired_transactions.end()) {
      // 当前事务已退休该区间，不能再回退到共享实例。
      return nullptr;
    }
  }

  // 其他事务的退休记录不影响本次查找。
  return this;
}

// 同时核对待提交状态和所属编号，单凭编号相同不能判定私有版本。
bool CachedExtent::is_pending_in_trans(transaction_id_t id) const {
  // 没有关联事务时沿用视图比较器的零值约定。
  auto trans_id = ((t == nullptr) ? 0 : t->get_trans_id());
  return is_pending() && trans_id == id;
}

std::ostream &CachedExtent::print(std::ostream &out) const {
  std::string prior_poffset_str = prior_poffset
    ? fmt::format("{}", *prior_poffset)
    : "nullopt";
  out << "CachedExtent(addr=" << this
      << ", type=" << get_type()
      << ", trans=" << ((t == nullptr) ? 0 : t->get_trans_id())
      << ", version=" << version
      << ", dirty_from=" << dirty_from
      << ", modify_time=" << sea_time_point_printer_t{modify_time}
      << ", paddr=" << get_paddr()
      << ", prior_paddr=" << prior_poffset_str
      << std::hex << ", length=0x" << get_length()
      << ", loaded=0x" << get_loaded_length() << std::dec
      << ", state=" << state
      << ", pin_state=" << pin_state
      << ", last_committed_crc=" << last_committed_crc
      << ", refcount=" << use_count()
      << ", user_hint=" << user_hint
      << ", write_policy=" << write_policy
      << ", rewrite_gen=" << rewrite_gen_printer_t{rewrite_generation}
      << ", pending_io=";
  if (is_pending_io()) {
    out << io_wait->from_state;
  } else {
    out << "N/A";
  }
  if (is_valid() && is_fully_loaded() && !is_stable_clean_pending()) {
    print_detail(out);
  }
  return out << ")";
}

std::ostream &LogicalCachedExtent::print_detail(std::ostream &out) const
{
  out << ", laddr=" << laddr
      << ", seen=" << seen_by_users;
  return print_detail_l(out);
}

// 先撤销版本的有效性和可查找性，再让派生类清理关联关系。
void CachedExtent::set_invalid(Transaction &t) {
  state = extent_state_t::INVALID;
  // 修改副本可能仍挂在旧版本的事务视图集合中。
  if (trans_view_hook.is_linked()) {
    // 摘链后即使还有引用，后续查询也不会再选中这个副本。
    trans_view_hook.unlink();
  }
  // 回调观察到的状态已经是失效，仍可借助当前事务清理派生状态。
  on_invalidated(t);
}

// 检查手中这个实例能否继续使用，并区分被副本替代与被退休两种原因。
std::pair<bool, CachedExtent::viewable_state_t>
CachedExtent::is_viewable_by_trans(Transaction &t) {
  // 已失效实例不属于可见性判定的输入范围。
  ceph_assert(is_valid());

  auto trans_id = t.get_trans_id();
  // 待提交实例只对所属事务可见，无需再查共享版本的反向链接。
  if (is_pending()) {
    ceph_assert(is_pending_in_trans(trans_id));
    return std::make_pair(true, viewable_state_t::pending);
  }

  // shared by multiple transactions
  // 共享实例必须先等待读写完成，才可据此判断事务可见性。
  assert(is_stable_ready());

  auto cmp = trans_spec_view_t::cmp_t();
  // 当前事务已有修改副本，调用者持有的稳定版已过时。
  if (mutation_pending_extents.find(trans_id, cmp) !=
      mutation_pending_extents.end()) {
    return std::make_pair(false, viewable_state_t::stable_become_pending);
  }

  // 当前事务已撤销原区间，即使缓存仍持有稳定版也不可用。
  if (retired_transactions.find(trans_id, cmp) !=
      retired_transactions.end()) {
    // 用事务自己的退休集合交叉核对地址和长度。
    assert(t.is_stable_extent_retired(get_paddr(), get_length()));
    return std::make_pair(false, viewable_state_t::stable_become_retired);
  }

  // 没有私有替代或退休记录，稳定版仍是本事务的有效视图。
  return std::make_pair(true, viewable_state_t::stable);
}

std::ostream &operator<<(
  std::ostream &out,
  CachedExtent::viewable_state_t state)
{
  switch(state) {
  case CachedExtent::viewable_state_t::stable:
    return out << "stable";
  case CachedExtent::viewable_state_t::pending:
    return out << "pending";
  case CachedExtent::viewable_state_t::stable_become_retired:
    return out << "stable_become_retired";
  case CachedExtent::viewable_state_t::stable_become_pending:
    return out << "stable_become_pending";
  default:
    __builtin_unreachable();
  }
}

// 判断请求的整个半开字节区间是否已被同一段缓冲覆盖。
bool BufferSpace::is_range_loaded(extent_len_t offset, extent_len_t length) const
{
  assert(length > 0);
  // 找到首个起点大于请求起点的段，只有它的前驱可能覆盖请求。
  auto i = buffer_map.upper_bound(offset);
  // 没有前驱意味着请求开头就缺少缓冲。
  if (i == buffer_map.begin()) {
    return false;
  }
  // 回退到起点不晚于请求的最后一段。
  --i;
  auto& [i_offset, i_bl] = *i;
  assert(offset >= i_offset);
  assert(i_bl.length() > 0);
  // 相邻段在插入时已合并，越过段尾就必定存在空洞。
  if (offset + length > i_offset + i_bl.length()) {
    return false;
  } else {
    return true;
  }
}

// 从已确认连续覆盖请求的段中截取共享底层存储的子链。
ceph::bufferlist BufferSpace::get_buffer(extent_len_t offset, extent_len_t length) const
{
  assert(length > 0);
  // 按起点找前驱，调用者须先保证范围已覆盖。
  auto i = buffer_map.upper_bound(offset);
  assert(i != buffer_map.begin());
  --i;
  auto& [i_offset, i_bl] = *i;
  assert(offset >= i_offset);
  assert(i_bl.length() > 0);
  // 不能跨过空洞去拼接另一个段。
  assert(offset + length <= i_offset + i_bl.length());
  ceph::bufferlist res;
  // 将区间内的字节偏移换算为这条缓冲链内的偏移。
  res.substr_of(i_bl, offset - i_offset, length);
  return res;
}

// 为请求缺失的字节分配缓冲并合并相邻段，只返回还要从设备读取的范围。
load_ranges_t BufferSpace::load_ranges(extent_len_t offset, extent_len_t length)
{
  assert(length > 0);
  // 返回清单和区间表共享新缓冲，设备读取会直接填入这些位置。
  load_ranges_t ret;
  // 保留第一个严格靠右的段，后续每轮只需向右扫描。
  auto next = buffer_map.upper_bound(offset);

  // must be assigned for the main-loop
  // 左侧合并目标在准备阶段选定，后续扩展时保持其起点不变。
  map_t::iterator previous;
  // 游标以区间首字节为原点，指向尚未处理的后缀。
  extent_len_t range_offset;
  // 剩余字节数同时包含未读空洞和可能已缓存的部分。
  extent_len_t range_length;

  // returns whether to proceed main-loop or not
  // 空洞已经补齐时，把相接的右段整体并入左链并判断是否还需向右查找。
  auto f_merge_next_check_hole = [this, &next, &range_offset, &range_length](
      ceph::bufferlist& previous_bl,
      extent_len_t hole_length,
      extent_len_t next_offset,
      const ceph::bufferlist& next_bl) {
    // 先扣掉刚分配的空洞，避免把它算进右段覆盖量。
    range_length -= hole_length;
    // 保留右段超出请求末尾的部分，原有缓存不能因局部读取被截短。
    previous_bl.append(next_bl);
    // 请求末尾落在右段内或恰好到段尾时，本次补齐结束。
    if (range_length <= next_bl.length()) {
      // "next" end includes or beyonds the range
      // 左链已持有缓冲引用，可以删除右段的旧索引项。
      buffer_map.erase(next);
      return false;
    } else {
      // 跳过右段已有字节，下一轮从它的末尾开始。
      range_offset = next_offset + next_bl.length();
      range_length -= next_bl.length();
      // erase next should destruct next_bl
      // 删除后原段引用失效，改用返回的后继迭代器。
      next = buffer_map.erase(next);
      return true;
    }
  };

  // returns whether to proceed main-loop or not
  // 左边无可接续的段时，从请求起点建立新的合并目标。
  auto f_prepare_without_merge_previous = [
      this, offset, length,
      &ret, &previous, &next, &range_length,
      &f_merge_next_check_hole]() {
    // 右侧也没有缓存，整个请求只需一次分配。
    if (next == buffer_map.end()) {
      // "next" reaches end,
      // range has no "next" to merge
      // 将新段插入表尾，同时登记待读范围。
      create_hole_insert_map(ret, offset, length, next);
      return false;
    }
    // "next" is valid
    auto& [n_offset, n_bl] = *next;
    // next is from upper_bound()
    assert(offset < n_offset);
    // 到右段起点的距离决定是否能一次连通两段。
    extent_len_t hole_length = n_offset - offset;
    // 请求严格止于右段之前才单独建段，恰好相接仍需合并。
    if (length < hole_length) {
      // "next" is beyond the range end,
      // range has no "next" to merge
      // 仅分配请求长度，保留请求末尾到右段之间的空洞。
      create_hole_insert_map(ret, offset, length, next);
      return false;
    }
    // length >= hole_length
    // insert hole as "previous"
    // 先把右段之前缺失的前缀插入，作为后续扩展的左链。
    previous = create_hole_insert_map(ret, offset, hole_length, next);
    auto& p_bl = previous->second;
    // 合并助手会自行扣减前缀长度，这里从完整请求长度算起。
    range_length = length;
    // 如果右段已经覆盖剩余请求，调用方可直接交回清单。
    return f_merge_next_check_hole(p_bl, hole_length, n_offset, n_bl);
  };

  /*
   * prepare main-loop
   */
  // 表为空或所有段都在请求右侧时，不能回退迭代器。
  if (next == buffer_map.begin()) {
    // "previous" is invalid
    // 准备阶段已覆盖请求就结束，否则继续扩展新建的左链。
    if (!f_prepare_without_merge_previous()) {
      return ret;
    }
  } else {
    // "previous" is valid
    // 仅最近的前驱可能与请求相接或重叠。
    previous = std::prev(next);
    auto& [p_offset, p_bl] = *previous;
    assert(offset >= p_offset);
    extent_len_t p_end = p_offset + p_bl.length();
    // 起点恰在段尾也可直接追加，无需新建索引项。
    if (offset <= p_end) {
      // "previous" is adjacent or overlaps the range
      range_offset = p_end;
      // 调用者应先排除完全命中，至少还要补一个字节。
      assert(offset + length > p_end);
      // 扣除前驱已有的前缀，仅扫描段尾之后的请求。
      range_length = offset + length - p_end;
      // start the main-loop (merge "previous")
    } else {
      // "previous" is not adjacent to the range
      // range and buffer_map should not overlap
      assert(offset > p_end);
      // 左侧隔着未请求的空洞，另起一段以免误标这片空洞。
      if (!f_prepare_without_merge_previous()) {
        return ret;
      }
    }
  }

  /*
   * main-loop: merge the range with "previous" and look at "next"
   *
   * "previous": the previous buffer_map entry, must be valid, must be mergable
   * "next": the next buffer_map entry, maybe end, maybe mergable
   * range_offset/length: the current range right after "previous"
   */
  // 进入循环时，左链末尾必须与剩余请求起点重合。
  assert(std::next(previous) == next);
  auto& [p_offset, p_bl] = *previous;
  assert(range_offset == p_offset + p_bl.length());
  assert(range_length > 0);
  // 逐段向右补洞，每合并一个右段就从索引中移除它。
  while (next != buffer_map.end()) {
    auto& [n_offset, n_bl] = *next;
    assert(range_offset < n_offset);
    // 两段之间的正间距就是本轮可能要读的字节数。
    extent_len_t hole_length = n_offset - range_offset;
    // 剩余请求够不到右段时，退出循环统一补尾部。
    if (range_length < hole_length) {
      // "next" offset is beyond the range end
      break;
    }
    // range_length >= hole_length
    // 为整个间隙建立读目标，随后才能直接拼接右段。
    create_hole_append_bl(ret, p_bl, range_offset, hole_length);
    // 合并后若请求已覆盖完，避免再追加零长度缓冲。
    if (!f_merge_next_check_hole(p_bl, hole_length, n_offset, n_bl)) {
      return ret;
    }
    // 继续循环时，右邻必须已经前移到下一个未合并的段。
    assert(std::next(previous) == next);
    assert(range_offset == p_offset + p_bl.length());
    assert(range_length > 0);
  }
  // range has no "next" to merge:
  // 1. "next" reaches end
  // 2. "next" offset is beyond the range end
  // 只补剩余请求，不能把到下一段之间未请求的字节算作已加载。
  create_hole_append_bl(ret, p_bl, range_offset, range_length);
  return ret;
}

// 全区间覆盖后收拢成一个对齐缓冲，供整块访问和后续读入使用。
ceph::bufferptr BufferSpace::to_full_ptr(extent_len_t length)
{
  assert(length > 0);
  // 相邻段应已全部合并，唯一一段必须从偏移零开始。
  assert(buffer_map.size() == 1);
  auto it = buffer_map.begin();
  auto& [i_off, i_buf] = *it;
  assert(i_off == 0);
  // 链中存储不连续时才重新分配并复制，连续时直接复用。
  if (!i_buf.is_contiguous()) {
    // Rebuild into a single page-aligned (DMA-capable under SPDK) buffer;
    // also see create_extent_ptr_rand().
    bufferlist new_bl;
    // 新缓冲与直接整块读使用相同的对齐分配方式。
    new_bl.append(ceph::bufferptr(alloc_dma_or_page_aligned(length)));
    // 将原有数据一并保留，未读空洞稍后由设备填充。
    i_buf.begin().copy(length, new_bl.c_str());
    i_buf = std::move(new_bl);
  }
  assert(i_buf.get_num_buffers() == 1);
  // 先取得独立缓冲引用，再清空分段索引。
  ceph::bufferptr ptr(i_buf.front());
  assert(ptr.is_page_aligned());
  assert(ptr.length() == length);
  // 整块引用接管存储，调用方还需重定位本次待读切片。
  buffer_map.clear();
  return ptr;
}

}
