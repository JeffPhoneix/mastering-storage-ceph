// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "sub_items_stage.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_mutable.h"

namespace crimson::os::seastore::onode {

// 在内部节点已有的键尾数组中插入一条子节点映射。
template <IsFullKey Key>
const laddr_packed_t* internal_sub_items_t::insert_at(
    NodeExtentMutable& mut, const internal_sub_items_t& sub_items,
    const Key& key, const laddr_t& value,
    index_t index, node_offset_t size, const char* p_left_bound)
{
  // 允许在末尾追加，调用方预留的字节数必须恰好是一项。
  assert(index <= sub_items.keys());
  assert(size == estimate_insert(key, value));
  // 从节点已用区左界一起搬移，避免覆盖本组左侧的其他内容。
  const char* p_shift_start = p_left_bound;
  // 反向数组中前 index 项保持原位，其左界就是插入空隙的右端。
  const char* p_shift_end = reinterpret_cast<const char*>(
      sub_items.p_first_item + 1 - index);
  // 向低地址移动一个记录宽度，源和目标允许重叠。
  mut.shift_absolute(p_shift_start, p_shift_end - p_shift_start, -(int)size);

  // 空隙左端放键尾，后接按小端格式保存的逻辑地址。
  auto p_insert = const_cast<char*>(p_shift_end) - size;
  auto item = internal_sub_item_t{
    snap_gen_t::from_key(key), laddr_packed_t{laddr_le_t{value}}};
  // 将整项复制到可写节点，不能返回栈上临时记录的成员地址。
  mut.copy_in_absolute(p_insert, item);
  // 向调用方交出节点内实际写入的地址字段。
  return &reinterpret_cast<internal_sub_item_t*>(p_insert)->value;
}
// 内部节点既接收节点中的键视图，也接收对象形式的键。
#define IA_TEMPLATE(Key)                                                    \
  template const laddr_packed_t* internal_sub_items_t::insert_at<Key>(      \
    NodeExtentMutable&, const internal_sub_items_t&, const Key&,            \
    const laddr_t&, index_t, node_offset_t, const char*)
IA_TEMPLATE(key_view_t);
IA_TEMPLATE(key_hobj_t);

// 定长组没有本地计数，裁剪只向上层报告需缩短的长度。
node_offset_t internal_sub_items_t::trim_until(
    NodeExtentMutable& mut, internal_sub_items_t& items, index_t index)
{
  // 保留数为零时应由上层裁掉整组。
  assert(index != 0);
  auto keys = items.keys();
  assert(index <= keys);
  // 下标也是保留项数，等于原项数时缩减量为零。
  size_t ret = sizeof(internal_sub_item_t) * (keys - index);
  // 缩减量须小于可写节点的总字节数。
  assert(ret < mut.get_length());
  return ret;
}

// 删除定长映射，将低地址侧的已用数据右移填洞。
node_offset_t internal_sub_items_t::erase_at(
    NodeExtentMutable& mut, const internal_sub_items_t& sub_items,
    index_t index, const char* p_left_bound)
{
  // 删除必须命中实际记录，不能使用尾后下标。
  assert(index < sub_items.keys());
  node_offset_t erase_size = sizeof(internal_sub_item_t);
  // 搬移范围由节点已用区左界延伸到被删项起点。
  const char* p_shift_start = p_left_bound;
  const char* p_shift_end = reinterpret_cast<const char*>(
      sub_items.p_first_item - index);
  // 向高地址移动一项，较小下标的记录无需移动。
  mut.shift_absolute(p_shift_start, p_shift_end - p_shift_start, erase_size);
  // 上层据此缩短包含该数组的区间。
  return erase_size;
}

// 把来源数组的一段连续记录原样追加到目标左侧。
template <KeyT KT>
void internal_sub_items_t::Appender<KT>::append(
    const internal_sub_items_t& src, index_t from, index_t items)
{
  // 从尾后位置开始时只能选择空段。
  assert(from <= src.keys());
  // 空段不消耗目标空间，也无需解引用来源。
  if (items == 0) {
    return;
  }
  // 非空片段的首项和最后一项都须落在来源数组内。
  assert(from < src.keys());
  assert(from + items <= src.keys());
  // 先按项数换算字节，再从目标右端向左预留。
  node_offset_t size = sizeof(internal_sub_item_t) * items;
  p_append -= size;
  // 从片段最大下标对应的低地址开始整块复制，保留反向排列。
  p_mut->copy_in_absolute(p_append, src.p_first_item + 1 - from - items, size);
}

// 追加一个新子节点映射，并同步返回目标字段位置。
template <KeyT KT>
void internal_sub_items_t::Appender<KT>::append(
    const full_key_t<KT>& key, const laddr_t& value,
    const laddr_packed_t*& p_value)
{
  // 向低地址预留一条完整记录。
  p_append -= sizeof(internal_sub_item_t);
  // 只取完整键的快照号和代次，地址按节点格式打包。
  auto item = internal_sub_item_t{
    snap_gen_t::from_key(key), laddr_packed_t{laddr_le_t{value}}};
  // 先写入节点，再让输出指针指向这份副本。
  p_mut->copy_in_absolute(p_append, item);
  p_value = &reinterpret_cast<internal_sub_item_t*>(p_append)->value;
}

// 在变长叶子组中分别为新数据和新偏移槽腾出空间。
template <IsFullKey Key>
const value_header_t* leaf_sub_items_t::insert_at(
    NodeExtentMutable& mut, const leaf_sub_items_t& sub_items,
    const Key& key, const value_config_t& value,
    index_t index, node_offset_t size, const char* p_left_bound)
{
  // 允许尾后追加，预留量必须同时包含数据和一个偏移槽。
  assert(index <= sub_items.keys());
  assert(size == estimate_insert(key, value));
  // a. [... item(index)] << size
  // 从已用区左界到插入点整体左移，涵盖所有下标不小于插入点的旧项。
  const char* p_shift_start = p_left_bound;
  const char* p_shift_end = sub_items.get_item_end(index);
  // 第一次移动让出全部新增字节，稍后再把其中一个槽宽转到表内。
  mut.shift_absolute(p_shift_start, p_shift_end - p_shift_start, -(int)size);

  // b. insert item
  // 新记录从空隙低地址端开始，先放值再放键尾。
  auto p_insert = const_cast<char*>(p_shift_end - size);
  auto p_value = reinterpret_cast<value_header_t*>(p_insert);
  // 按配置写入值头并清零载荷。
  p_value->initiate(mut, value);
  // 跨过值头及载荷后写入快照号和代次。
  p_insert += value.allocation_size();
  mut.copy_in_absolute(p_insert, snap_gen_t::from_key(key));
  // 键尾右侧应恰好剩下一个偏移槽宽度。
  assert(p_insert + sizeof(snap_gen_t) + sizeof(node_offset_t) == p_shift_end);

  // c. compensate affected offsets
  // 累计偏移只计数据区字节，不包含表自身的增长。
  auto item_size = value.allocation_size() + sizeof(snap_gen_t);
  // 旧表尚未移动，先给插入点及其后的每个旧偏移加上新项长度。
  for (auto i = index; i < sub_items.keys(); ++i) {
    const node_offset_packed_t& offset_i = sub_items.get_offset(i);
    // 把修正值写回原槽，下一步连同槽一起移动。
    mut.copy_in_absolute((void*)&offset_i, node_offset_t(offset_i.value + item_size));
  }

  // d. [item(index-1) ... item(0) ... offset(index)] <<< sizeof(node_offset_t)
  // 首插时以计数前的表尾为界，其他位置以逻辑前一槽的起点为界。
  const char* p_offset = (index == 0 ?
                          (const char*)&sub_items.get_offset(0) + sizeof(node_offset_t) :
                          (const char*)&sub_items.get_offset(index - 1));
  // 将前缀数据和已修正的偏移槽一起左移，填满键尾右侧的空隙。
  p_shift_start = p_shift_end;
  p_shift_end = p_offset;
  // 这次只移一个槽宽，在表中空出新下标。
  mut.shift_absolute(p_shift_start, p_shift_end - p_shift_start, -(int)sizeof(node_offset_t));

  // e. insert offset
  // 前一项的累计长度仍可原位读取，首插时前缀长度为零。
  node_offset_t offset_to_item_start = item_size + sub_items.get_offset_to_end(index);
  // 在刚腾出的偏移槽写入新项左端到数据区右端的距离。
  mut.copy_in_absolute(
      const_cast<char*>(p_shift_end) - sizeof(node_offset_t), offset_to_item_start);

  // f. update num_sub_keys
  // 表和数据都就位后才改键数，之前的循环使用旧项数。
  mut.copy_in_absolute((void*)sub_items.p_num_keys, num_keys_t(sub_items.keys() + 1));

  // 第二次移动没有触及新值，直接返回初始化时的值头位置。
  return p_value;
}
// 叶子原地插入在这里为对象形式的键生成实例。
template const value_header_t* leaf_sub_items_t::insert_at<key_hobj_t>(
    NodeExtentMutable&, const leaf_sub_items_t&, const key_hobj_t&,
    const value_config_t&, index_t, node_offset_t, const char*);

// 裁掉高下标后缀并收紧偏移表，保留项的相对距离不变。
node_offset_t leaf_sub_items_t::trim_until(
    NodeExtentMutable& mut, leaf_sub_items_t& items, index_t index)
{
  // 上层负责整组裁剪，这里至少留一项。
  assert(index != 0);
  auto keys = items.keys();
  assert(index <= keys);
  // 全部保留时既不搬移也不改计数。
  if (index == keys) {
    return 0;
  }
  // 在改计数前按旧表确定被裁项数和数据区原左界。
  index_t trim_items = keys - index;
  const char* p_items_start = items.p_start();
  // 保留的数据位于裁剪点右端与第零项右端之间。
  const char* p_shift_start = items.get_item_end(index);
  const char* p_shift_end = items.get_item_end(0);
  // 移除的偏移槽在表的低地址侧，正好可容纳右移的数据。
  size_t size_trim_offsets = sizeof(node_offset_t) * trim_items;
  // 整段保留数据与偏移基址等距右移，无需逐槽修正。
  mut.shift_absolute(p_shift_start, p_shift_end - p_shift_start,
                     size_trim_offsets);
  // 计数缩短后重新构造视图即可定位新的数据区右端。
  mut.copy_in_absolute((void*)items.p_num_keys, num_keys_t(index));
  // 返回废弃的槽宽总和与低地址侧被裁数据长度之和。
  size_t ret = size_trim_offsets + (p_shift_start - p_items_start);
  // 合计缩减量须在当前节点长度以内。
  assert(ret < mut.get_length());
  return ret;
}

// 删除叶子项时先合拢偏移表，再把低地址侧数据移到新边界。
node_offset_t leaf_sub_items_t::erase_at(
    NodeExtentMutable& mut, const leaf_sub_items_t& sub_items,
    index_t index, const char* p_left_bound)
{
  // 必须有对应的键值和偏移槽才能执行局部删除。
  assert(sub_items.keys() > 0);
  assert(index < sub_items.keys());
  // 先按旧偏移表取出被删项的完整字节区间。
  auto p_item_start = sub_items.get_item_start(index);
  auto p_item_end = sub_items.get_item_end(index);
  assert(p_item_start < p_item_end);
  // 区分数据长度和总缩减量，只有后者包含偏移槽。
  node_offset_t item_erase_size = p_item_end - p_item_start;
  node_offset_t erase_size = item_erase_size + sizeof(node_offset_t);
  // 被删槽的低地址边界也是下一步移位的右端。
  auto p_offset_end = (const char*)&sub_items.get_offset(index);

  // a. compensate affected offset[n] ... offset[index+1]
  // 只有逻辑后缀的累计长度包含被删数据。
  for (auto i = index + 1; i < sub_items.keys(); ++i) {
    const node_offset_packed_t& offset_i = sub_items.get_offset(i);
    // 先从旧槽中扣除数据长度，表宽变化由整体移位消化。
    mut.copy_in_absolute((void*)&offset_i, node_offset_t(offset_i.value - item_erase_size));
  }

  // b. kv[index-1] ... kv[0] ... offset[index+1] >> sizeof(node_offset_t)
  // 前缀数据与后缀偏移槽同步右移一槽，覆盖被删槽。
  mut.shift_absolute(p_item_end, p_offset_end - p_item_end, sizeof(node_offset_t));

  // c. ... kv[n] ... kv[index+1] >> item_erase_size
  // 左侧数据需跨过被删项和偏移槽两部分空间，才能与前缀相接。
  mut.shift_absolute(p_left_bound, p_item_start - p_left_bound, erase_size);

  // d. update num_keys
  // 写回剩余项数，旧视图缓存的数据右端随表长变化而失效。
  mut.copy_in_absolute((void*)sub_items.p_num_keys, num_keys_t(sub_items.keys() - 1));

  // 上层按总缩减量调整外层区间。
  return erase_size;
}

// 两种完整键表示都可用于构造内部节点的追加器。
template class internal_sub_items_t::Appender<KeyT::VIEW>;
template class internal_sub_items_t::Appender<KeyT::HOBJ>;

// helper type for the visitor
// 将片段和新键的处理函数组合成一个访问器。
template<class... Ts> struct overloaded : Ts... { using Ts::operator()...; };
// explicit deduction guide
// 由传入的各个处理函数推导访问器的模板参数。
template<class... Ts> overloaded(Ts...) -> overloaded<Ts...>;

// 根据目标是否已有内容，选择暂存片段或直接合并整组。
template <KeyT KT>
void leaf_sub_items_t::Appender<KT>::append(
    const leaf_sub_items_t& src, index_t from, index_t items)
{
  // 新建组尚不知偏移表长度，先登记片段。
  if (p_append) {
    // append from empty
    assert(cnt <= APPENDER_LIMIT);
    // 允许从尾后位置请求空段。
    assert(from <= src.keys());
    // 跳过空段，避免占用操作槽或绑定无用的来源。
    if (items == 0) {
      return;
    }
    // 后续片段只存下标，必须能在首次保存的同一视图中解释。
    if (op_src) {
      assert(*op_src == src);
    } else {
      // 首个非空片段确定收尾时读取的来源布局。
      op_src = src;
    }
    // 核对非空片段的起点和右侧开区间端点。
    assert(from < src.keys());
    assert(from + items <= src.keys());
    // 每段占一个槽，写入时计数必须严格小于数组容量。
    appends[cnt] = range_items_t{from, items};
    ++cnt;
  } else {
    // append from existing
    // 续写要求已有目标，并且此前没有合入过来源组。
    assert(op_dst.has_value());
    assert(!p_appended);
    // 只接受从下标零开始的整组非空数据。
    assert(from == 0);
    assert(items);
    assert(items == src.keys());

    // 先读取旧键数和最后一个累计偏移，后者就是目标原数据长度。
    num_keys_t num_keys = op_dst->keys();
    node_offset_t compensate = op_dst->get_offset(num_keys - 1).value;
    // 在改写计数前保存旧数据两端，避免按新项数访问尚未扩展的表。
    const char* p_items_start = op_dst->p_start();
    const char* p_items_end = op_dst->p_items_end;

    // update dst num_keys
    // 两组共用目标的计数字段，来源计数无需复制。
    num_keys += items;
    p_mut->copy_in_absolute((char*)op_dst->p_num_keys, num_keys);

    // shift dst items
    // 旧数据整体左移，为新增的全部偏移槽让位。
    std::size_t src_offsets_size = sizeof(node_offset_t) * items;
    // 旧项与数据区右端一起移动，原有偏移值继续有效。
    p_mut->shift_absolute(p_items_start,
                          p_items_end - p_items_start,
                          -(int)src_offsets_size);

    // fill offsets from src
    node_offset_t offset;
    // 从原表左界向低地址逐槽扩展。
    char* p_cur_offset = const_cast<char*>(p_items_end);
    // 来源从第零项开始，每项累计偏移都要加上目标原数据长度。
    for (auto i = from; i < from + items; ++i) {
      offset = src.get_offset(i).value + compensate;
      // 先退一个槽宽再写入，保持第零槽在最高地址。
      p_cur_offset -= sizeof(node_offset_t);
      p_mut->copy_in_absolute(p_cur_offset, offset);
    }

    // fill items from src
    // 按来源的尾后边界和首项右端截取纯数据区。
    auto p_src_items_start = src.get_item_end(from + items);
    std::size_t src_items_size = src.get_item_end(from) - p_src_items_start;
    // 从目标旧左界扣除新增表宽和数据长度，得到合并后的左界。
    p_appended = const_cast<char*>(p_items_start) - src_offsets_size - src_items_size;
    // 整块复制来源值和键尾，收尾时无需再次搬移。
    p_mut->copy_in_absolute(p_appended, p_src_items_start, src_items_size);
  }
}

// 返回续写结果，或按计数、偏移表、数据的顺序完成新组。
template <KeyT KT>
char* leaf_sub_items_t::Appender<KT>::wrap()
{
  // 已有目标在追加时就已完成复制，必须能取到新的左界。
  if (op_dst.has_value()) {
    // append from existing
    assert(p_appended);
    return p_appended;
  }
  // append from empty
  // 新建组从调用方给出的右端开始向左写入。
  assert(p_append);
  auto p_cur = p_append;
  num_keys_t num_keys = 0;
  // 第一遍统计实际键数，片段贡献多项，新键只贡献一项。
  for (auto i = 0u; i < cnt; ++i) {
    auto& a = appends[i];
    std::visit(overloaded {
      [&] (const range_items_t& arg) { num_keys += arg.items; },
      [&] (const kv_item_t& arg) { ++num_keys; }
    }, a);
  }
  // 不生成空组，在最高地址处写入总键数。
  assert(num_keys);
  p_cur -= sizeof(num_keys_t);
  p_mut->copy_in_absolute(p_cur, num_keys);

  // 累计长度从数据区右端的零距离开始计算。
  node_offset_t last_offset = 0;
  // 第二遍按登记顺序生成偏移表，跨片段延续累计长度。
  for (auto i = 0u; i < cnt; ++i) {
    auto& a = appends[i];
    std::visit(overloaded {
      [&] (const range_items_t& arg) {
        // 用目标已写长度替换来源片段之前的长度，差值可以为负。
        int compensate = (last_offset - op_src->get_offset_to_end(arg.from));
        node_offset_t offset = last_offset; // set in the loop; append() skips empty ranges
        // 逐项平移来源偏移，使片段内部各项长度保持不变。
        for (auto i = arg.from; i < arg.from + arg.items; ++i) {
          offset = op_src->get_offset(i).value + compensate;
          // 从高地址向低地址依次写入新槽。
          p_cur -= sizeof(node_offset_t);
          p_mut->copy_in_absolute(p_cur, offset);
        }
        // 用片段最后一个累计偏移作为下一段的起点。
        last_offset = offset;
      },
      [&] (const kv_item_t& arg) {
        // 新项按键尾和值的完整分配长度推进累计偏移。
        last_offset += sizeof(snap_gen_t) + arg.value_config.allocation_size();
        p_cur -= sizeof(node_offset_t);
        // 把新项的累计长度写到与登记顺序对应的槽。
        p_mut->copy_in_absolute(p_cur, last_offset);
      }
    }, a);
  }

  // 第三遍从表的左界起按相同顺序写数据，确保逐项对应。
  for (auto i = 0u; i < cnt; ++i) {
    auto& a = appends[i];
    std::visit(overloaded {
      [&] (const range_items_t& arg) {
        // 用片段两端的逻辑边界求出连续数据起点和字节长度。
        auto _p_start = op_src->get_item_end(arg.from + arg.items);
        size_t _len = op_src->get_item_end(arg.from) - _p_start;
        // 向左预留整段，一次复制已有值和键尾。
        p_cur -= _len;
        p_mut->copy_in_absolute(p_cur, _p_start, _len);
      },
      [&] (const kv_item_t& arg) {
        // 登记新键时必须已保存可回填的输出变量。
        assert(pp_value);
        // 从高地址向左写，先放键尾再在其左侧分配值。
        p_cur -= sizeof(snap_gen_t);
        p_mut->copy_in_absolute(p_cur, snap_gen_t::from_key(*arg.p_key));
        // 值区域包含头部和配置指定的载荷。
        p_cur -= arg.value_config.allocation_size();
        auto p_value = reinterpret_cast<value_header_t*>(p_cur);
        // 完成值头初始化和载荷清零后再交出节点内指针。
        p_value->initiate(*p_mut, arg.value_config);
        *pp_value = p_value;
      }
    }, a);
  }
  // 最终写指针就是上层封装本组所需的左边界。
  return p_cur;
}

// 为键视图和对象键分别实例化叶子追加器。
template class leaf_sub_items_t::Appender<KeyT::VIEW>;
template class leaf_sub_items_t::Appender<KeyT::HOBJ>;

}
