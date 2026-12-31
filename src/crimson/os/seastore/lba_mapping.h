// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/logical_child_node.h"

class transaction_manager_test_t;
class btree_lba_manager_test;
class tm_single_device_intergrity_check_test_t;
class tm_single_device_test_t;
class tm_multi_device_test_t;
class tm_multi_tier_device_test_t;
class tm_random_block_device_test_t;

namespace crimson::os::seastore {

namespace lba {
class BtreeLBAManager;
}

// 封装一次逻辑区间查询，间接项可先用于遍历，解析出直接项后才能定位底层数据。
class LBAMapping {
  // 引用计数让映射副本和异步操作共同持有游标。
  using LBACursorRef = lba::LBACursorRef;
  // 游标记录逻辑键、叶槽和检查可见性所需的事务上下文。
  using LBACursor = lba::LBACursor;
  // 接管两种游标，按各自在映射链中的位置校验条目类型。
  LBAMapping(LBACursorRef direct, LBACursorRef indirect)
    : direct_cursor(std::move(direct)),
      indirect_cursor(std::move(indirect))
  {
    // 直接侧可暂缺或表示树尾，但不能继续指向另一个逻辑键。
    assert(!is_linked_direct() || !direct_cursor->is_indirect());
    // 间接侧一旦存在就必须是带逻辑地址值的有效条目。
    assert(!indirect_cursor || indirect_cursor->is_indirect());
    // if the mapping is indirect, it mustn't be at the end
    // 已解析的间接映射必须找到实际目标，空地址不能充当目标基址。
    if (is_indirect() && is_linked_direct()) {
      assert(!direct_cursor->is_end()
	    && direct_cursor->get_laddr() != L_ADDR_NULL);
    }
  }

public:
  // 遍历时允许 direct 为空，解析目标后可同时传入两个游标。
  static LBAMapping create_indirect(
    LBACursorRef direct, LBACursorRef indirect) {
    return LBAMapping(std::move(direct), std::move(indirect));
  }

  // 单游标承载直接条目或树尾，间接条目必须保留自己的查询键。
  static LBAMapping create_direct(LBACursorRef direct) {
    assert(!direct->is_indirect());
    return LBAMapping(std::move(direct), nullptr);
  }

  // 禁止默认构造无定位信息的映射，复制共享游标，移动转交引用。
  LBAMapping() = delete;
  LBAMapping(const LBAMapping &) = default;
  LBAMapping(LBAMapping &&) = default;
  LBAMapping &operator=(const LBAMapping &) = default;
  LBAMapping &operator=(LBAMapping &&) = default;
  ~LBAMapping() = default;

  // whether the removal of this mapping would cause
  // other mappings to be removed.
  //
  // Note that this should only be called on complete
  // indirect mappings
  // 仅对已解析的间接项预判删除是否会连带移除目标直接项。
  bool would_cascade_remove() const {
    assert(is_indirect());
    assert(is_complete_indirect());
    // 直接条目只剩这一份映射引用时，再减一就会归零。
    return direct_cursor->get_refcount() == 1;
  }

  // whether the mapping corresponds to a pending extent
  // 边界写只对数据仍可修改的直接项走待提交分支，间接项直接排除。
  bool is_pending() const {
    return !is_indirect() && !is_data_stable();
  }

  // whether the mapping corresponds to an initial pending extent
  // 边界写据此决定能否把修改原地并入尚待首次写出的区间。
  bool is_initial_pending() const;

  // 只检查直接游标是否存在，树尾也满足此条件。
  bool is_linked_direct() const {
    return (bool)direct_cursor;
  }

  // 扫描到树尾时必须停止，之后不能再取条目长度或物理地址。
  bool is_end() const {
    // if the mapping is at the end, it can't be indirect and
    // the physical cursor must be L_ADDR_NULL
    return !is_indirect() && direct_cursor->is_end();
  }

  // 以查询侧游标判定间接映射，补齐直接游标后仍保留这一身份。
  bool is_indirect() const {
    assert(!is_null());
    return (bool)indirect_cursor;
  }

  // 检查叶版本、槽位和事务可见性，供刷新路径判断能否复用现有定位。
  bool is_viewable() const {
    assert(!is_null());
    // 完整间接映射的查询侧和目标侧可能分别失效。
    if (is_complete_indirect()) {
      return indirect_cursor->is_viewable() && direct_cursor->is_viewable();
    }
    // 尚未解析目标时只检查查询侧，可见性不要求映射完整。
    if (is_indirect()) {
      return indirect_cursor->is_viewable();
    }
    // 直接映射只依赖自身所在的叶。
    return direct_cursor->is_viewable();
  }

  // For reserved mappings, the return values are
  // undefined although it won't crash
  // 对非预留项查询区间是否可跨事务共享，不能据此推断 I/O 已完成。
  bool is_stable() const;
  // 只问数据是否不可变，元数据尚待提交的 EXIST_CLEAN 也满足条件。
  bool is_data_stable() const;
  // 用直接项的映射引用数识别仍被共享的目标区间。
  bool is_clone() const {
    assert(!is_null());
    // 间接项用自身的偏移和长度描述共享关系，此标志始终为假。
    if (is_indirect()) {
      return false;
    }
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    // 这里统计树中记录的引用，与内存中有多少个游标副本无关。
    return direct_cursor->get_refcount() > 1;
  }
  // 零地址标记已预留的逻辑范围，读取时无需访问数据块。
  bool is_zero_reserved() const {
    return !is_indirect() && get_val().is_zero();
  }
  // true if the mapping corresponds to real data
  // 只认物理地址非零的直接项，间接项即使已解析也返回假。
  bool is_real() const {
    return !is_indirect() && !get_val().is_zero();
  }

  // 返回查询区间的字节数，供调用方限制局部读写范围。
  extent_len_t get_length() const {
    assert(!is_null());
    // 重映射后间接项可能只覆盖目标区间的一部分。
    if (is_indirect()) {
      assert(!indirect_cursor->is_end());
      return indirect_cursor->get_length();
    }
    assert(!direct_cursor->is_end());
    // 直接查询覆盖该条目记录的完整长度。
    return direct_cursor->get_length();
  }

  // 直接条目用 P_ADDR_NULL 表示没有影子物理地址。
  bool has_shadow_val() const {
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    return direct_cursor->has_shadow_paddr();
  }

  // 调用前须确认存在影子地址，底层游标会断言该条件。
  paddr_t get_shadow_val() const {
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    return direct_cursor->get_shadow_paddr();
  }

  // 校验和取自目标直接项，间接子范围没有在此单独计算校验和。
  checksum_t get_checksum() const {
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    return direct_cursor->get_checksum();
  }

  // 返回遍历和范围比较使用的逻辑起点。
  laddr_t get_key() const {
    assert(!is_null());
    // 间接查询保留调用方所见的键，目标基址由 get_intermediate_base 提供。
    if (is_indirect()) {
      return indirect_cursor->get_laddr();
    }
    return direct_cursor->get_laddr();
  }

  // 起点加字节长度得到半开区间的右界，转换时检查逻辑地址对齐。
  laddr_t get_end() const {
    return (get_key() + get_length()).checked_to_laddr();
  }

   // An lba pin may be indirect, see comments in lba/btree_lba_manager.h
  // 从间接条目的值还原目标范围内的起点，无需先找到目标叶。
  laddr_t get_intermediate_key() const {
    assert(is_indirect());
    assert(!indirect_cursor->is_end());
    return indirect_cursor->get_intermediate_key();
  }
  // 直接条目的键是计算子范围偏移的基准。
  laddr_t get_intermediate_base() const {
    assert(is_linked_direct());
    return direct_cursor->get_laddr();
  }
  // 返回目标直接项的完整字节长度，供子范围越界检查使用。
  extent_len_t get_intermediate_length() const {
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    return direct_cursor->get_length();
  }
  // The start offset of the indirect cursor related to direct cursor
  // 读间接项时将此字节偏移加到请求内偏移，得到直接区间内的位置。
  extent_len_t get_intermediate_offset() const {
    assert(is_indirect());
    // 子范围起点不得早于直接项，避免计算出负距离。
    assert(get_intermediate_base() <= get_intermediate_key());
    // 普通池还校验子范围右界，临时池跳过这一项断言。
    if (likely(!hobject_t::is_temp_pool(get_key().get_pool()))) {
      assert(get_intermediate_key() + get_length() <=
             get_intermediate_base() + get_intermediate_length());
    }
    // 两端都在目标地址空间内，不能用查询侧的逻辑键参与相减。
    return get_intermediate_base().get_byte_distance<
      extent_len_t>(get_intermediate_key());
  }

  // 即使尚未解析目标，也能从间接条目获知区间类型。
  extent_types_t get_extent_type() const {
    // 两侧描述同一份底层数据，类型必须一致。
    if (direct_cursor && indirect_cursor) {
      assert(direct_cursor->get_extent_type()
             == indirect_cursor->get_extent_type());
    }
    // 已有目标时优先采用直接条目记录的类型。
    if (direct_cursor) {
      return direct_cursor->get_extent_type();
    } else if (indirect_cursor) {
      return indirect_cursor->get_extent_type();
    } else {
      // 双游标都缺失违反映射约束，直接终止，不能按未知类型继续。
      ceph_abort("invalid LBAMapping");
      return extent_types_t::NONE;
    }
  }

  // 用同一事务的直接叶槽取得子节点异步结果或可供挂接的空槽位置。
  get_child_ret_t<lba::LBALeafNode, LogicalChildNode>
  get_logical_extent(Transaction &t) const;

  // 声明按事务查看逻辑子节点的同步接口，返回类型只携带节点引用。
  LogicalChildNodeRef peek_logical_extent(Transaction &t) const;

  // [[deprecated]]
  //TODO: should be changed to return future<> once all calls
  //	  to refresh are through co_await. We return LBAMapping
  //	  for now to avoid mandating the callers to make sure
  //	  the life of the lba mapping survives the refresh.
  // 异步操作自行保留游标引用，成功后交回映射副本。
  base_iertr::future<LBAMapping> refresh();

  // once the deprecated refresh is removed we can rename this to refresh
  // 原地刷新已有游标，调用方须让当前对象存活到等待结束。
  base_iertr::future<> co_refresh();

  // 从查询键前进到下一项，遇到间接项时延后解析其目标。
  base_iertr::future<LBAMapping> next();

private:
  friend class LBAManager;
  friend lba::BtreeLBAManager;
  friend class TransactionManager;
  friend class ::transaction_manager_test_t;
  friend class ::btree_lba_manager_test;
  friend class ::tm_single_device_intergrity_check_test_t;
  friend class ::tm_single_device_test_t;
  friend class ::tm_multi_device_test_t;
  friend class ::tm_multi_tier_device_test_t;
  friend class ::tm_random_block_device_test_t;
  friend std::ostream &operator<<(std::ostream&, const LBAMapping&);

  // 由直接游标结合父叶地址解析物理地址，树尾不可取值。
  paddr_t get_val() const {
    assert(is_linked_direct());
    assert(!direct_cursor->is_end());
    return direct_cursor->get_paddr();
  }

  // 借用查询侧游标定位遍历起点，间接查询优先使用别名。
  LBACursor& get_effective_cursor() {
    if (is_indirect()) {
      return *indirect_cursor;
    }
    return *direct_cursor;
  }

  // 交给后续树操作时复制查询侧引用，使其可独立于映射对象存活。
  LBACursorRef get_effective_cursor_ref() {
    if (is_indirect()) {
      return indirect_cursor;
    }
    return direct_cursor;
  }

  // 两侧都没有游标就无法定位，树尾仍持有直接游标。
  bool is_null() const {
    return !direct_cursor && !indirect_cursor;
  }

  // 间接项与其直接目标同时在手，才能把子范围换算到目标区间。
  bool is_complete_indirect() const {
    assert(!is_null());
    return (bool)indirect_cursor && (bool)direct_cursor;
  }

  // 只有单独持有间接游标时，事务管理器还需追查目标。
  bool is_complete() const {
    return !is_indirect() || is_complete_indirect();
  }

  // To support cloning, there are two kinds of lba mappings:
  //    1. direct lba mapping: the pladdr in the value of which is the paddr of
  //       the corresponding extent;
  //    2. indirect lba mapping: the pladdr in the value of which is an laddr pointing
  //       to the direct lba mapping that's pointing to the actual paddr of the
  //       extent being searched;
  //
  // Accordingly, LBAMapping may also work under two modes: indirect or direct
  //    1. LBAMappings that come from quering an indirect lba mapping in the lba tree
  //       are indirect;
  //    2. LBAMappings that come from quering a direct lba mapping in the lba tree
  //       are direct.
  //
  // For direct LBAMappings, there are two important properties:
  //    1. key: the laddr of the lba mapping being queried;
  //    2. paddr: the paddr recorded in the value of the lba mapping being queried.
  // For indirect LBAMappings, LBAMapping has three important properties:
  //    1. key: the laddr key of the lba entry being queried;
  //    2. intermediate_key: the laddr within the scope of the direct lba mapping
  //       that the current indirect lba mapping points to; although an indirect mapping
  //       points to the start of the direct lba mapping, it may change to other
  //       laddr after remap
  //    3. intermediate_base: the laddr key of the direct lba mapping, intermediate_key
  //       and intermediate_base should be the same when doing cloning
  //    4. intermediate_offset: intermediate_key - intermediate_base
  //    5. intermediate_length: the length of the actual direct lba mapping
  //    6. paddr: the paddr recorded in the direct lba mapping pointed to by the
  //       indirect lba mapping being queried;
  //
  // NOTE THAT, for direct LBAMappings, their intermediate_keys are the same as
  // their keys.
  // 持有物理映射或树尾的位置，间接项尚未解析时为空。
  LBACursorRef direct_cursor;
  // 保存间接查询的原始键和子范围，直接查询时为空。
  LBACursorRef indirect_cursor;
};

std::ostream &operator<<(std::ostream &out, const LBAMapping &rhs);
// 按加入顺序保存多条映射，每项各自持有对应的游标引用。
using lba_mapping_list_t = std::list<LBAMapping>;

std::ostream &operator<<(std::ostream &out, const lba_mapping_list_t &rhs);

} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::LBAMapping> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::lba_mapping_list_t> : fmt::ostream_formatter {};
#endif
