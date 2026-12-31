// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/logical_child_node.h"

namespace crimson::os::seastore::collection_manager {
// 块内编码使用有序映射，键为可序列化的集合标识，值含分裂位数和 onode 树根。
using base_coll_map_t = std::map<denc_coll_t, coll_value_t>;
// 为内存操作和日志回放提供一致的集合键转换。
struct coll_map_t : base_coll_map_t {
  // 返回迭代器和插入标志，便于容量不足时精确撤销新项。
  auto insert(coll_t coll, coll_value_t value) {
    // 已有同名集合时保留原值。
    return emplace(
      std::make_pair(denc_coll_t{coll}, value)
    );
  }

  // 整体赋值会在键缺失时新建条目，调用者负责确认更新目标。
  void update(coll_t coll, coll_value_t value) {
    (*this)[denc_coll_t{coll}] = value;
  }

  // 按键删除，缺失时不报告错误。
  void remove(coll_t coll) {
    erase(denc_coll_t{coll});
  }
};

// 一条增量描述单个集合的变更，不含集合表所在块的地址。
struct delta_t {
  // 操作码随增量编码，回放依赖这些枚举值的顺序。
  enum class op_t : uint_fast8_t {
    // 创建时只插入空缺的键。
    INSERT,
    // 更新时以记录中的完整值为准。
    UPDATE,
    // 删除时忽略值字段。
    REMOVE,
    // 默认状态用于标识尚未指定操作的记录。
    INVALID
  } op = op_t::INVALID;

  // 每条记录都用此键定位目标集合。
  denc_coll_t coll;
  // 插入和更新携带完整值，删除也保留默认值以沿用同一编码布局。
  coll_value_t value;

  // 版本一依次编解码操作码、集合键和集合值。
  DENC(delta_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.op, p);
    denc(v.coll, p);
    denc(v.value, p);
    DENC_FINISH(p);
  }

  // 在调用方提供的解码表上执行一次操作。
  void replay(coll_map_t &l) const;
};
}
WRITE_CLASS_DENC(crimson::os::seastore::collection_manager::delta_t)

namespace crimson::os::seastore::collection_manager {
// 汇集同一节点写副本上尚未取走的增量。
class delta_buffer_t {
  // 保留追加次序，同一集合的多次修改不能交换顺序。
  std::vector<delta_t> buffer;
public:
  // 复制节点和提取日志时都要检查是否还有待编码操作。
  bool empty() const {
    return buffer.empty();
  }

  // 保存插入时的值，后续更新另记一条。
  void insert(coll_t coll, coll_value_t value) {
    buffer.push_back(delta_t{delta_t::op_t::INSERT, denc_coll_t(coll), value});
  }
  // 追加替换后的整条集合信息。
  void update(coll_t coll, coll_value_t value) {
    buffer.push_back(delta_t{delta_t::op_t::UPDATE, denc_coll_t(coll), value});
  }
  // 以默认值补齐删除记录，回放只取键。
  void remove(coll_t coll) {
    buffer.push_back(delta_t{delta_t::op_t::REMOVE, denc_coll_t(coll), {}});
  }
  // 在已有映射上累积应用整批变更。
  void replay(coll_map_t &l) {
    // 每一步都以上一步留下的表为输入。
    for (auto &i: buffer) {
      i.replay(l);
    }
  }

  // 编码完成后丢弃已移交的操作，避免下次重复发送。
  void clear() { buffer.clear(); }

  // 整批按向量编码，保留操作数及顺序。
  DENC(delta_buffer_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.buffer, p);
    DENC_FINISH(p);
  }
};
}
WRITE_CLASS_DENC(crimson::os::seastore::collection_manager::delta_buffer_t)

namespace crimson::os::seastore::collection_manager {

// 一个逻辑元数据块容纳整张集合表，容量不足时整体迁移。
struct FlatCollectionNode : CollectionNode {
  // 类型化缓存引用让异步调用在使用节点期间保持其存活。
  using FlatCollectionNodeRef = TCachedExtentRef<FlatCollectionNode>;

  // 接管已有的块缓冲区，干净读完成后再解码。
  explicit FlatCollectionNode(ceph::bufferptr &&ptr)
    : CollectionNode(std::move(ptr)) {}
  // 按字节长度构造节点，解码表初始为空。
  explicit FlatCollectionNode(extent_len_t length)
    : CollectionNode(length) {}
  // 写副本继承原表并独立积累增量，不复制原节点的操作队列。
  explicit FlatCollectionNode(const FlatCollectionNode &other)
    : CollectionNode(other),
      decoded(other.decoded) {}

  // 用集合块类型标识该逻辑元数据节点。
  static constexpr extent_types_t type = extent_types_t::COLL_BLOCK;

  // 当前节点版本的查询视图，修改后须同步到块缓冲区。
  coll_map_t decoded;
  // 仅保存本节点待提取的操作，不包含基线表。
  delta_buffer_t delta_buffer;

  // 缓存写时复制时为事务建立独立的集合表。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    // 源节点不能带有尚未取走的增量。
    assert(delta_buffer.empty());
    // 返回受缓存引用管理的新实例，原节点仍可供其他读者使用。
    return CachedExtentRef(new FlatCollectionNode(*this));
  }
  // 仅在 MUTATION_PENDING 状态提供增量队列，新分配块直接保存完整编码。
  delta_buffer_t *maybe_get_delta_buffer() {
    return is_mutation_pending() ? &delta_buffer : nullptr;
  }

  // 返回节点内的值引用，调用者须保证键存在且引用使用期间条目仍有效。
  const coll_value_t &get_value(coll_t cid) const final {
    // 用与插入时相同的编码键查找集合。
    auto it = decoded.find(denc_coll_t{cid});
    // 缺失属于调用前提被破坏，不能当作空树根返回。
    ceph_assert(it != decoded.end());
    return it->second;
  }

  // 允许集合不存在的路径先探测，再决定是否读取树根。
  bool contains(coll_t cid) const final {
    return decoded.find(denc_coll_t{cid}) != decoded.end();
  }

  // 枚举沿用管理器的可中断读错误类型。
  using list_iertr = CollectionManager::list_iertr;
  // 异步结果持有集合标识与集合信息的值副本。
  using list_ret = CollectionManager::list_ret;
  // 列出当前版本中的全部集合，包含根地址尚为空的条目。
  list_ret list();


  // 将容量不足作为可恢复的插入结果交给管理器。
  enum class create_result_t : uint8_t {
    // 当前块已容纳新条目。
    SUCCESS,
    // 已撤销试插，须扩容后重新创建。
    OVERFLOW
  };
  // 创建沿用管理器的错误通道，溢出走正常结果通道。
  using create_iertr = CollectionManager::create_iertr;
  // 节点层额外返回容量判断，管理器消化后才向上层报告完成。
  using create_ret = create_iertr::future<create_result_t>;
  // 在指定事务内插入一个此前不存在的集合。
  create_ret create(coll_context_t cc, coll_t coll, coll_value_t value);

  // 删除沿用管理器读取集合块时的错误类型。
  using remove_iertr = CollectionManager::remove_iertr;
  // 删除完成不返回被删条目或命中标志。
  using remove_ret = CollectionManager::remove_ret;
  // 只删除集合表项，不负责释放对应的 onode 树。
  remove_ret remove(coll_context_t cc, coll_t coll);

  // 更新与管理器共享事务读错误通道。
  using update_iertr = CollectionManager::update_iertr;
  // 返回完成信号，调用者不从中取得旧值。
  using update_ret = CollectionManager::update_ret;
  // 必要时获取写副本，再替换集合的两个字段。
  update_ret update(coll_context_t cc, coll_t coll, coll_value_t value);

  // 同步回填树根时要求调用方已持有可写节点。
  void update_value(coll_context_t cc, coll_t coll, coll_value_t value) final;


  // 从干净块恢复基线映射，供查询或后续增量回放使用。
  void on_clean_read() final {
    bufferlist bl;
    // 将块缓冲区接入解码器需要的字节序列。
    bl.append(get_bptr());
    auto iter = bl.cbegin();
    // 从块首按有序映射的编码布局恢复键值对。
    decode((base_coll_map_t&)decoded, iter);
  }

  // A rewrite copies only the buffer and never runs on_clean_read(),
  // so carry the decoded map over from the prior.
  // 重写只搬运块字节，因此还要从原节点接续内存查询视图。
  void do_on_rewrite(Transaction &t, LogicalCachedExtent &extent) final {
    // 目标应为新节点，不能覆盖已有集合修改。
    assert(decoded.empty());
    // 重写保持集合内容不变，直接复制原表即可。
    decoded = static_cast<FlatCollectionNode&>(extent).decoded;
  }

  // 将当前映射完整编码回固定长度的块。
  void copy_to_node() {
    bufferlist bl;
    // 只编码映射内容，操作队列另走日志增量路径。
    encode((base_coll_map_t&)decoded, bl);
    auto iter = bl.begin();
    // 按编码字节数确定复制范围，不能用内存对象大小代替。
    auto size = encoded_sizeof((base_coll_map_t&)decoded);
    // 调用方须先解决溢出，此处不会自动扩容。
    assert(size <= get_bptr().length());
    // 先清空整块，避免删除后尾部残留旧条目字节。
    get_bptr().zero();
    // 从块首写入有效编码，剩余部分保持为零。
    iter.copy(size, get_bptr().c_str());

  }

  // 缓存准备日志记录时取走这个写副本积累的操作。
  ceph::bufferlist get_delta() final {
    ceph::bufferlist bl;
    // FIXME: FlatCollectionNodes are always first mutated and
    // 	      then checked whether they have enough space,
    // 	      and if not, new ones will be created and the
    // 	      mutation_pending ones are left untouched.
    //
    // 	      The above order should be reversed, nodes should
    // 	      be mutated only if there are enough space for new
    // 	      entries.
    // 仅取得写副本却试插失败时可能没有操作，此时返回空字节串。
    if (!delta_buffer.empty()) {
      // 将操作序列编码到即将交给缓存的缓冲区。
      encode(delta_buffer, bl);
      // 编码后即清空队列，此时日志尚未提交。
      delta_buffer.clear();
    }
    return bl;
  }

  // 在已有基线表上回放一批增量，再统一刷新节点字节。
  void apply_delta(const ceph::bufferlist &bl) final {
    // 回放入口要求有实际的增量内容。
    assert(bl.length());
    // 使用局部队列，避免把恢复出的操作作为新修改再次提交。
    delta_buffer_t buffer;
    auto bptr = bl.begin();
    // 从记录起点解出完整的操作序列。
    decode(buffer, bptr);
    // 按原事务的修改次序更新内存表。
    buffer.replay(decoded);
    // 全部操作完成后只需重新编码一次。
    copy_to_node();
  }

  // 模板按此类型将集合节点与其他逻辑块区分开。
  static constexpr extent_types_t TYPE = extent_types_t::COLL_BLOCK;
  // 通过缓存基类访问时也返回相同的集合块类型。
  extent_types_t get_type() const final {
    return TYPE;
  }

  std::ostream &print_detail_l(std::ostream &out) const final;
};
// 管理器使用该别名在异步读取完成后传递具体节点。
using FlatCollectionNodeRef = FlatCollectionNode::FlatCollectionNodeRef;
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::collection_manager::FlatCollectionNode> : fmt::ostream_formatter {};
#endif
