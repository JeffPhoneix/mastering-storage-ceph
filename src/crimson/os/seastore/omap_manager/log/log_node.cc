// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#include <algorithm>
#include <string>
#include <vector>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "log_node.h"

namespace crimson::os::seastore::log_manager{

// 按记录顺序直接修改节点布局，重放时不再生成新的事务增量。
void delta_t::replay(LogKVNodeLayout &l) {
  // 追加会推进尾项位置并增加物理条目数。
  if (op == op_t::APPEND) {
    l._append(key, val);
    return;
  // 同链改链只替换指向较旧节点的逻辑地址。
  } else if (op == op_t::ADD_PREV) {
    l.set_prev_node(prev);
  // 同一个地址字段也承载主链头保存的 dup 入口。
  } else if (op == op_t::ADD_DUP_ADDR) {
    l.set_dup_head(prev);
  // 重置会清掉两个地址，保留的链接由后续地址增量恢复。
  } else if (op == op_t::INIT) {
    // as LogNode::set_init_vars() applies it
    l.init_vars();
  // 删除记录携带当时的整张位图，按顺序覆盖才能保留此前的删除。
  } else if (op == op_t::REMOVE) {
    d_bitmap_t bitmap;
    auto biter = val.cbegin();
    // 从值部分解码位图，再转为节点内的小端布局。
    ceph::decode(bitmap, biter);
    l._set_d_bitmap(bitmap);
  // 覆盖复用末项起点，重放不能额外增加条目。
  } else if (op == op_t::OVERWRITE) {
    l._overwrite(key, val);
  }
}

// 分片写入新分配的节点，序号随节点整块保存。
void LogNode::append_multi_block_kv(Transaction &t, const std::string &key,
  const ceph::bufferlist &val, const uint16_t idx) {
  // 普通追加增量没有分片序号，禁止走已有节点的增量路径。
  assert(!maybe_get_delta_buffer());
  _append_multi_block_kv(key, val, idx);
}

// A changed LogNode has its own buffer (see the copy constructor), so each
// change below goes into the buffer at once; while the node is changed in a
// transaction, it is also recorded for the journal.

// 在当前事务的节点版本上追加普通键值。
void LogNode::append_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  // 只有修改既有节点才需把键值记入待提交增量。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_append(key, val);
  }
  // 立即写入布局，使同一事务后续追加能看到新的尾部位置。
  append(key, val);
}

// 调用方已确认末项可复用，覆盖时沿用原槽位的删除位。
void LogNode::overwrite_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  // 记录覆盖操作，让恢复时也从末项起点写入。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_overwrite(key, val);
  }
  // 同步更新当前副本的末项头和值。
  overwrite(key, val);
}

// 新建链头或绕过空节点时更新指向较旧节点的链接。
void LogNode::set_prev_addr(laddr_t l) {
  // 已有节点的改链必须能随事务记录重放。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_prev_addr(l);
  }
  // 将逻辑地址写入当前节点头，空地址表示已到链尾。
  set_prev_node(l);
}

// 在主链头保存另一条链的入口。
void LogNode::set_dup_head_addr(laddr_t l) {
  // 用独立操作码区分 dup 入口变更和同链前驱变更。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_dup_head_addr(l);
  }
  // 后续通过主根查找 dup 键时即可读到新地址。
  set_dup_head(l);
}

// 链头删空后重用原地址，调用方负责恢复仍有效的链接。
void LogNode::set_init_vars() {
  // 重置增量需排在恢复地址的增量之前。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_init();
  }
  // 归零计数、偏移和删除位，同时清空两个逻辑地址。
  init_vars();
}

// 把编码后的删除位图同时用于事务记录和当前节点。
void LogNode::append_remove(ceph::bufferlist bl) {
  // 对已有节点保留位图快照，重放无需按键再次扫描。
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_remove(bl);
  }
  d_bitmap_t bitmap;
  auto biter = bl.cbegin();
  // 解码并写回整张图，本事务下一次删除从这份状态继续。
  decode(bitmap, biter);
  _set_d_bitmap(bitmap);
}

// 只检查已分配槽位，零条目节点也满足可移除条件。
bool LogNode::is_removable() {
  return get_d_bitmap().is_all_set(get_size());
}

// 按从零开始的物理序号标记闭区间，保留范围外原有的删除位。
void LogNode::set_cur_bitmap(uint32_t begin, uint32_t end) {
  d_bitmap_t bitmap = get_d_bitmap();
  // 两端相等时只标记一个槽位。
  bitmap.set_bitmap_range(begin, end);
  bufferlist bl;
  // 把修改后的完整位图编码为 REMOVE 的值。
  encode(bitmap, bl);
  // 通过统一入口同步当前布局与待重放内容。
  append_remove(bl);
}

// 区间扫描已合并所有命中位，整批只提交一次位图。
void LogNode::set_bitmap(d_bitmap_t map) {
  bufferlist bl;
  encode(map, bl);
  // 与逐项删除共用位图写回路径。
  append_remove(bl);
}

// 将本节点范围内的存活条目合入跨节点共享的有序表。
void LogNode::list(const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs) {
  // 缺省下界从空串开始，是否限制上界另由 last 是否有值决定。
  std::string_view s = first ? std::string_view(*first) : std::string_view{""};
  std::string_view e = last ? std::string_view(*last) : std::string_view{};
  // 先跳过删除位，再比较实际键，避免已删除分片参与拼接。
  for_each_live_entry([&](const auto& ent, uint32_t index) -> bool {
    const auto k = ent.get_key();
    // 两端均可命中，显式空字符串上界与缺省上界含义不同。
    if (k >= s && (!last || k <= e)) {
      // 序号零表示单块值，直接赋值会替换表中同名结果。
      if (ent.get_chunk_idx() == 0) {
	// This is not multi block kv pair
	kvs[k] = ent.get_val();
      } else {
	// 链从新到旧，当前读到的分片应放在已收集字节之前。
	bufferlist head = ent.get_val();
	auto it = kvs.find(k);
	// 只有已有后半段时才需把它移接到当前分片之后。
	if (it != kvs.end()) {
	  head.claim_append(kvs[k]);
	}
	// 重新保存拼接结果供下一轮更早的分片使用。
	kvs[k] = std::move(head);
      }
    }
    // 继续检查同一节点里可能跟在分片后的普通键。
    return false;
  });
}

// 在一个节点内查找存活值，返回已就绪的可中断结果。
LogNode::get_value_ret LogNode::get_value(const std::string &key, copy_t c)
{
  bufferlist bl;
  bool found = false;
  // 用键视图逐项比较，命中前无需复制值。
  for_each_live_entry([&](const auto& ent, uint32_t index) -> bool {
    const auto k = ent.get_key_view();
    if (k == key) {
      // 删除探测选择 bufferptr 构造路径，该构造仍会复制原始字节。
      if (c == copy_t::SHALLOW) {
	bl = ent.get_val_shallow();
      } else {
	// 默认路径按值长度直接追加到返回缓冲区。
	bl = ent.get_val();
      }
      found = true;
      /* If key is time-series log,
       * duplicate does not exist. In this case, return latest one */
      // 日志键按唯一性假设首个命中即停，其他键继续扫描并保留末次命中。
      if (is_log_key(k)) {
	found = true;
	return true;
      }
    }
    return false;
  });
  // 独立的命中标志使零字节值也能返回有效结果。
  if (bl.length() > 0 || found) {
    return get_value_ret(
      interruptible::ready_future_marker{},
      std::move(bl));
  }

  // 未命中才交给管理器继续查较旧节点。
  return get_value_ret(
    interruptible::ready_future_marker{},
    std::nullopt);
}

// 按物理槽位遍历所有同名项，包括已经标记过的旧副本。
bool LogNode::remove_entry(std::string_view key)
{
  auto iter = iter_begin();
  uint32_t index = 0;
  bool removed = false;
  // 迭代器按字节移动，位图下标则每个条目只加一。
  while(iter != iter_end()) {
    if (iter->get_key_view() == key) {
      // 单项闭区间只改变当前序号对应的删除位。
      set_cur_bitmap(index, index);
      // Duplicate keys may exist if the old entry was removed.
      removed = true;
    }
    index++;
    iter++;
  };
  // 返回是否见过同名物理项，重复置位也算命中。
  return removed;
}

// 无法覆盖末尾 _fastinfo 时先让旧值失效。
void LogNode::remove_last_entry()
{
  const uint32_t size = get_size();
  // 非空才可把条目数减一转换成末项下标。
  assert(size > 0);
  set_cur_bitmap(size - 1, size - 1);
}

// 判断存活日志键是否全小于下界，供范围删除提前结束。
bool LogNode::log_less_than(std::string_view str) const
{
  // 无条目时无法据此断定更老节点也在范围外。
  if (get_size() == 0) {
    return false;
  }
  // the live log keys of a node are in order, so a live last key is enough
  d_bitmap_t bitmap = get_d_bitmap();
  std::string_view last_key = iter_rbegin()->get_key_view();
  // 末项是有效日志时可利用顺序直接比较最大日志键。
  if (!bitmap.is_set(get_size() - 1) && is_log_key(last_key)) {
    return last_key < str;
  }
  // 未遇到任何存活日志键时保持为假。
  bool all_less = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    // 跳过混排的元数据键，它们不能代表日志顺序。
    if (!is_log_key(key)) {
      return false;
    }
    all_less = key < str;
    // 发现一个达到下界的日志键就能否定提前终止条件。
    return !all_less;
  });
  return all_less;
}

// 用首个存活日志键判断本节点的日志是否全部超过上界。
bool LogNode::log_has_larger_than(std::string_view str) const
{
  // return true if the first live log entry > str
  bool larger = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    // 忽略普通元数据，继续寻找最小的存活日志键。
    if (!is_log_key(key)) {
      return false;
    }
    // 首个日志键即可决定是否跳过本节点，仍需检查更旧节点。
    larger = key > str;
    return true;
  });
  return larger;
}

// 检查物理末项是否可由新日志覆盖。
bool LogNode::can_ow()
{
  // The newest entry must be a live _fastinfo: overwriting a removed one
  // would leave the new entry removed.
  const uint32_t size = get_size();
  // 空节点没有末项，已删除槽位也不能直接复用。
  if (size == 0 || get_d_bitmap().is_set(size - 1)) {
    return false;
  }
  // 只有仍存活的 _fastinfo 满足覆盖约定。
  return is_ow_key(get_last_key());
}

// 计算新旧完整条目的字节差，新条目更短时结果为负。
int LogKVNodeLayout::_ow_gap_from_last_entry(const size_t key, const size_t val)
{
  iterator iter(this, get_last_pos());
  auto last = iter->get_node_key();
  // 只有确认旧末项为 _fastinfo 才可把它的空间抵扣掉。
  assert(iter->get_key() == get_ow_key());
  return get_entry_size(key, val) 
    - get_entry_size(last.key_len, last.val_len);
}


// 两键写入路径分别估算覆盖、普通追加和追加 _fastinfo 的空间需求。
bool LogNode::expect_overflow(const std::string &key,
  size_t vsize, bool can_ow) {
  size_t ksize = key.size();
  // 覆盖沿用原位图下标，即使位图已满也只需检查增长字节数。
  if (can_ow) { 
    // Reserve only the additional space required by the overwrite.
    int gap = ow_gap_from_last_entry(ksize, vsize);
    // 仅当正的增长量超过尾部空闲字节时才需要换头。
    return gap > 0 && free_space() < static_cast<size_t>(gap);
  // 新增槽位必须能用删除位图表示，字节够用也可能溢出。
  } else if (get_size() + 1 > d_bitmap_t::MAX_ENTRY) {
    return true;
  // 追加 _fastinfo 时再预估一条同样大小的记录，必要时提前换头。
  } else if (is_ow_key(key) && !can_ow) {
    // guess there is enough space to store further entry in this node.
    // this makes sure that the last entry of this node is non-ow entry,
    // leading to reducing garbage collection for _fastinfo
    size_t next_expected_size = get_entry_size(ksize, vsize);
    return free_space() < get_entry_size(ksize, vsize) + next_expected_size;
  }
  // 普通追加只比较一个完整条目所需的字节数。
  return free_space() < get_entry_size(ksize, vsize);
}

// The space an overwrite of the newest entry (the _fastinfo) by an entry of
// this size needs in addition to the entry it replaces; 0 if it needs none.
// 覆盖后若变短，无需额外预留尾部空间。
int LogNode::ow_gap_from_last_entry(const size_t key, const size_t val) {
  return std::max(_ow_gap_from_last_entry(key, val), 0);
}

// 在物理条目中预查区间交集，这里不排除已置删除位的键。
LogNode::range_t LogNode::has_between(const std::optional<std::string>& start,
  const std::optional<std::string>& end) {
  // 调用方必须提供下界，空节点直接判为无交集。
  assert(start);
  if (get_size() == 0) {
    return range_t::NO_BETWEEN;
  }
  std::string_view s(*start);
  // 上界缺省时只比较下界，给定时两端均包含。
  auto in_range = [&](std::string_view k) {
    return k >= s && (!end || k <= std::string_view(*end));
  };
  
  // The newest entry is the one the loop below reaches last, so test it up
  // front: trimming the most recent keys is the common case and this answers
  // it without a scan.
  // 末项命中就可请求可写副本，无需扫描更早条目。
  if (in_range(get_last_key())) {
    return range_t::HAS_BETWEEN;
  }
  // 末项未命中时仍须逐项查找，混排的普通键未必有序。
  for (auto iter = iter_begin(); iter != iter_end(); ++iter) {
    if (in_range(iter->get_key())) {
      return range_t::HAS_BETWEEN;
    }
  }
  // 所有物理键都在区间外，本节点无需修改。
  return range_t::NO_BETWEEN;
}

}
