// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>

#include "include/buffer.h"
#include "crimson/common/type_helpers.h"

#include "fwd.h"
#include "node_extent_mutable.h"

namespace crimson::os::seastore::onode {

// value size up to 64 KiB
// 长度以字节计，载荷加上值头后的总长也须能用这 16 位表示。
using value_size_t = uint16_t;
// 值头用一个字节区分载荷布局，重放时据此选择记录器。
enum class value_magic_t : uint8_t {
  // 生产树用此标记识别 FLTreeOnode 的字段增量。
  ONODE = 0x52,
  TEST_UNBOUND,
  TEST_BOUNDED,
  TEST_EXTENDED,
};
inline std::ostream& operator<<(std::ostream& os, const value_magic_t& magic) {
  switch (magic) {
  case value_magic_t::ONODE:
    return os << "ONODE";
  case value_magic_t::TEST_UNBOUND:
    return os << "TEST_UNBOUND";
  case value_magic_t::TEST_BOUNDED:
    return os << "TEST_BOUNDED";
  case value_magic_t::TEST_EXTENDED:
    return os << "TEST_EXTENDED";
  default:
    return os << "UNKNOWN(" << magic << ")";
  }
}

/**
 * value_config_t
 *
 * Parameters to create a value.
 */
// 插入时用这两个字段确定值的布局，重放插入时也只需还原这份配置。
struct value_config_t {
  // 写入值头的类型必须与树构造器约定一致。
  value_magic_t magic;
  // 仅统计紧跟值头的载荷字节数。
  value_size_t payload_size;

  // 供叶节点在实际写值前计算需要腾出的总字节数。
  value_size_t allocation_size() const;

  // 插入增量按类型、载荷长度的顺序编码，初始载荷由节点自行清零。
  void encode(ceph::bufferlist& encoded) const {
    ceph::encode(magic, encoded);
    ceph::encode(payload_size, encoded);
  }

  // 顺序消费同一迭代器，使后续节点操作从配置末尾继续解码。
  static value_config_t decode(ceph::bufferlist::const_iterator& delta) {
    value_magic_t magic;
    ceph::decode(magic, delta);
    value_size_t payload_size;
    ceph::decode(payload_size, delta);
    return {magic, payload_size};
  }
};
inline std::ostream& operator<<(std::ostream& os, const value_config_t& conf) {
  return os << "ValueConf(" << conf.magic
            << ", " << conf.payload_size << "B)";
}

/**
 * value_header_t
 *
 * The header structure in value layout.
 *
 * Value layout:
 *
 * # <- alloc size -> #
 * # header | payload #
 */
// 紧凑值头直接嵌在叶节点中，字段之间不留对齐填充。
struct value_header_t {
  // 回放值内操作时先读此标记，才能解释后续字段操作码。
  value_magic_t magic;
  // 从值头末尾开始计数，限定读写视图的字节范围。
  value_size_t payload_size;

  // 只比较布局信息，载荷内容可以不同。
  bool operator==(const value_header_t& rhs) const {
    return (magic == rhs.magic && payload_size == rhs.payload_size);
  }
  // 类型或长度任一不同即判为不同的值头。
  bool operator!=(const value_header_t& rhs) const {
    return !(*this == rhs);
  }

  // 已存在的值按头中记载的实际长度计算叶内占用。
  value_size_t allocation_size() const {
    return payload_size + sizeof(value_header_t);
  }

  // 按字节越过整个值头，返回节点内的只读地址。
  const char* get_payload() const {
    return reinterpret_cast<const char*>(this) + sizeof(value_header_t);
  }

  // 从整节点切出不含值头的可写范围，保留相对节点起点的偏移供增量编码。
  NodeExtentMutable get_payload_mutable(NodeExtentMutable& node) const {
    return node.get_mutable_absolute(get_payload(), payload_size);
  }

  // 可写版本同样从值头末尾开始，不为具体载荷类型补齐地址。
  char* get_payload() {
    return reinterpret_cast<char*>(this) + sizeof(value_header_t);
  }

  // 调用方已为值腾出空间，插入与重放都从相同的全零载荷开始。
  void initiate(NodeExtentMutable& mut, const value_config_t& config) {
    value_header_t header{config.magic, config.payload_size};
    // 先将类型和长度一并写入当前节点的目标位置。
    mut.copy_in_absolute(this, header);
    // 清零范围只覆盖新载荷，不能覆盖刚写入的值头或相邻记录。
    mut.set_absolute(get_payload(), 0, config.payload_size);
  }

  // 值尚未构造时也按同一紧凑布局估算空间。
  static value_size_t estimate_allocation_size(value_size_t payload_size) {
    return payload_size + sizeof(value_header_t);
  }
} __attribute__((packed));
inline std::ostream& operator<<(std::ostream& os, const value_header_t& header) {
  return os << "Value(" << header.magic
            << ", " << header.payload_size << "B)";
}

// 让插入容量估算与实际值头的尺寸保持一致。
inline value_size_t value_config_t::allocation_size() const {
  return value_header_t::estimate_allocation_size(payload_size);
}

/**
 * ValueDeltaRecorder
 *
 * An abstracted class to handle user-defined value delta encode, decode and
 * replay.
 */
// 节点记录器处理操作顺序，派生类负责单个值内部的字段编码与重放。
class ValueDeltaRecorder {
 public:
  // 节点通过基类独占指针销毁具体记录器。
  virtual ~ValueDeltaRecorder() = default;
  // 记录器绑定所属节点的缓冲区，禁止复制、移动或重新赋值。
  ValueDeltaRecorder(const ValueDeltaRecorder&) = delete;
  ValueDeltaRecorder(ValueDeltaRecorder&&) = delete;
  ValueDeltaRecorder& operator=(const ValueDeltaRecorder&) = delete;
  ValueDeltaRecorder& operator=(ValueDeltaRecorder&&) = delete;

  /// Returns the value header magic for validation purpose.
  // 构造和复用记录器时都要核对其支持的值类型。
  virtual value_magic_t get_header_magic() const = 0;

  /// Called by DeltaRecorderT to apply user-defined value delta.
  // 从已越过节点前缀的迭代器读一次更新，另两个参数给出载荷视图及其逻辑地址偏移。
  virtual void apply_value_delta(ceph::bufferlist::const_iterator&,
                                 NodeExtentMutable&,
                                 laddr_offset_t) = 0;

 protected:
  // 借用节点记录器的输出，保持结构操作与字段更新的原始次序。
  ValueDeltaRecorder(ceph::bufferlist& encoded) : encoded{encoded} {}

  /// Get the delta buffer to encode user-defined value delta.
  // 每次调用都会先追加更新操作码和值头偏移，再交给派生类写字段。
  ceph::bufferlist& get_encoded(NodeExtentMutable&);

 private:
  // 缓冲区由外层 DeltaRecorder 持有，提取节点增量时整体移出。
  ceph::bufferlist& encoded;
};

/**
 * tree_conf_t
 *
 * Hard limits and compile-time configurations.
 */
// 同一棵树的插入、读取和分裂检查共用这组布局约束。
struct tree_conf_t {
  // 全树使用同一种值布局。
  value_magic_t value_magic;
  // 命名空间字符串的最大字节数。
  string_size_t max_ns_size;
  // 对象名的最大字节数，与命名空间分别计长。
  string_size_t max_oid_size;
  // 单条叶记录的载荷上限，另计紧凑值头。
  value_size_t max_value_payload_size;
  // 存放子节点逻辑地址的内部节点总字节数。
  extent_len_t internal_node_size;
  // 存放实际值的叶节点总字节数。
  extent_len_t leaf_node_size;
  // 默认检查最长键和最大值在分裂时能否容纳。
  bool do_split_check = true;
};

class tree_cursor_t;
/**
 * Value
 *
 * Value is a stateless view of the underlying value header and payload content
 * stored in a tree leaf node, with the support to implement user-defined value
 * deltas and to extend and trim the underlying payload data (not implemented
 * yet).
 *
 * In the current implementation, we don't guarantee any alignment for value
 * payload due to unaligned node layout and the according merge and split
 * operations.
 */
// 值视图通过游标访问叶内字节，节点布局改变后须重新取址。
class Value {
 public:
  // 派生视图析构时一并释放所持游标引用。
  virtual ~Value();
  // 复制共享游标，移动转交引用，两者都不复制叶内数据。
  Value(const Value&) = default;
  Value(Value&&) = default;
  // 已绑定的节点管理器和构造器引用不能通过赋值改绑。
  Value& operator=(const Value&) = delete;
  Value& operator=(Value&&) = delete;

  /// Returns whether the Value is still tracked in tree.
  // 要求仍持有游标，可用于判断对应条目是否已被删除。
  bool is_tracked() const;

  /// Invalidate the Value before submitting transaction.
  // 解除本视图对游标的引用后，不能再经此视图访问树。
  void invalidate();

  /// Returns the value payload size.
  // 从当前值头取得不含头部的字节数。
  value_size_t get_payload_size() const {
    // 条目被删除后无法再定位值头。
    assert(is_tracked());
    return read_value_header()->payload_size;
  }

  // 为新对象生成逻辑地址提示，块大小按字节计，真值选择元数据。
  laddr_hint_t init_hint(
    extent_len_t block_size,
    bool is_metadata) const;
  // 沿用本地对象编号，为克隆选择新的克隆编号候选。
  laddr_hint_t generate_clone_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const;
  // 用兄弟对象编号生成临时对象提示，保留初始克隆编号。
  laddr_hint_t generate_temp_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const;


  // 比较游标引用身份，两个已清空引用的视图也会相等。
  bool operator==(const Value& v) const { return p_cursor == v.p_cursor; }
  // 引用不同即可判为不等，无须读取载荷。
  bool operator!=(const Value& v) const { return !(*this == v); }

 protected:
  // 具体值类型由树提供访问节点的依赖和非尾后游标。
  Value(NodeExtentManager&, const ValueBuilder&, Ref<tree_cursor_t>&);

  /// Extends the payload size.
  // 参数为追加字节数，当前叶节点尚未实现扩容。
  eagain_ifuture<> extend(Transaction&, value_size_t extend_size);

  /// Trim and shrink the payload.
  // 参数为删减字节数，须保留非空载荷，当前叶节点尚未实现缩容。
  eagain_ifuture<> trim(Transaction&, value_size_t trim_size);

  /// Get the permission to mutate the payload with the optional value recorder.
  // 派生类按自己的布局和记录器类型取得事务内的写入口。
  template <typename PayloadT, typename ValueDeltaRecorderT>
  std::pair<NodeExtentMutable&, ValueDeltaRecorderT*>
  prepare_mutate_payload(Transaction& t) {
    // 先确认条目仍在树中，再检查载荷至少能放下目标结构。
    assert(is_tracked());
    assert(sizeof(PayloadT) <= get_payload_size());

    // 准备写入可能复制节点，必须在此后重新读取地址做比较。
    auto value_mutable = do_prepare_mutate_payload(t);
    // 写视图起点应与当前读视图一致，防止仍指向旧副本。
    assert(value_mutable.first.get_write() ==
           const_cast<const Value*>(this)->template read_payload<char>());
    // 写入范围必须恰好覆盖整个载荷，排除值头和相邻条目。
    assert(value_mutable.first.get_length() == get_payload_size());
    // 调用者须选用与树匹配的派生记录器，新建节点的空指针原样传回。
    return {value_mutable.first,
            static_cast<ValueDeltaRecorderT*>(value_mutable.second)};
  }

  /// Get the latest payload pointer for read.
  // 返回借用的节点内地址，节点搬移或复制后应再次调用。
  template <typename PayloadT>
  const PayloadT* read_payload() const {
    // 已脱离叶节点的游标无法刷新读地址。
    assert(is_tracked());
    // see Value documentation
    // 叶内记录可从任意字节开始，只允许按单字节对齐的类型解释。
    static_assert(alignof(PayloadT) == 1);
    // 允许只读载荷前部，但结构不能跨过载荷末尾。
    assert(sizeof(PayloadT) <= get_payload_size());
    // 从最新值头越过头部后直接读取，不另建对象副本。
    return reinterpret_cast<const PayloadT*>(read_value_header()->get_payload());
  }

 private:
  // 通过游标校验值类型与长度上限，取回最新值头。
  const value_header_t* read_value_header() const;
  // 将调用方的事务与这棵树的节点访问和布局规则一起传给游标。
  context_t get_context(Transaction& t) {
    return {nm, vb, t};
  }

  // 借用游标缓存的载荷视图及节点提供的可选记录器。
  std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
  do_prepare_mutate_payload(Transaction&);

  // 树持有的节点区间管理器，负责事务中的节点访问。
  NodeExtentManager& nm;
  // 同一树的构造器提供值类型、大小限制和记录器工厂。
  const ValueBuilder& vb;
  // 视图持有游标引用，树分裂或合并时由游标跟踪位置变化。
  Ref<tree_cursor_t> p_cursor;

  // 允许树实现访问视图内部的游标。
  template <typename ValueImpl>
  friend class Btree;
};

/**
 * ValueBuilder
 *
 * For tree nodes to build values without the need to depend on the actual
 * implementation.
 */
// 节点层通过此接口获得布局限制和增量记录器，无需知道具体值类型。
struct ValueBuilder {
  // 指定新值头的类型，也用于读取时校验。
  virtual value_magic_t get_header_magic() const = 0;
  // 限制键中命名空间所占字节数。
  virtual string_size_t get_max_ns_size() const = 0;
  // 限制键中对象名所占字节数。
  virtual string_size_t get_max_oid_size() const = 0;
  // 返回叶节点单个载荷的最大字节数。
  virtual value_size_t get_max_value_payload_size() const = 0;
  // 返回内部节点的分配字节数。
  virtual extent_len_t get_internal_node_size() const = 0;
  // 返回叶节点的分配字节数。
  virtual extent_len_t get_leaf_node_size() const = 0;
  // 将记录器所有权交给节点，输出缓冲区仍由节点记录器持有。
  virtual std::unique_ptr<ValueDeltaRecorder>
  build_value_recorder(ceph::bufferlist&) const = 0;
};

/**
 * ValueBuilderImpl
 *
 * The concrete ValueBuilder implementation in Btree.
 */
// 用具体值类型的静态配置统一实现节点层接口。
template <typename ValueImpl>
struct ValueBuilderImpl final : public ValueBuilder {
  // 建树时即验证配置，避免等到实际分裂才发现容量不足。
  ValueBuilderImpl() {
    validate_tree_config(ValueImpl::TREE_CONF);
  }

  // 值头和记录器使用同一个类型标记。
  value_magic_t get_header_magic() const {
    return ValueImpl::TREE_CONF.value_magic;
  }
  // 取出分裂估算所用的命名空间长度上限。
  string_size_t get_max_ns_size() const override {
    return ValueImpl::TREE_CONF.max_ns_size;
  }
  // 对象名按独立上限校验。
  string_size_t get_max_oid_size() const override {
    return ValueImpl::TREE_CONF.max_oid_size;
  }
  // 读取值头时以此检查载荷长度。
  value_size_t get_max_value_payload_size() const override {
    return ValueImpl::TREE_CONF.max_value_payload_size;
  }
  // 为存子节点地址的层级选取节点大小。
  extent_len_t get_internal_node_size() const override {
    return ValueImpl::TREE_CONF.internal_node_size;
  }
  // 为存放实际值的层级选取节点大小。
  extent_len_t get_leaf_node_size() const override {
    return ValueImpl::TREE_CONF.leaf_node_size;
  }

  // 正常写入时已知具体值类型，可直接构造配套记录器。
  std::unique_ptr<ValueDeltaRecorder>
  build_value_recorder(ceph::bufferlist& encoded) const override {
    // 让字段增量直接追加到节点的编码缓冲区。
    std::unique_ptr<ValueDeltaRecorder> ret =
      std::make_unique<typename ValueImpl::Recorder>(encoded);
    // 交给节点前确认记录器支持当前树的值类型。
    assert(ret->get_header_magic() == get_header_magic());
    return ret;
  }

  // 用游标对应的对象标识和树依赖构造具体视图。
  ValueImpl build_value(const hobject_t &hobj,
			NodeExtentManager& nm,
                        const ValueBuilder& vb,
                        Ref<tree_cursor_t>& p_cursor) const {
    // 外部传入的构造器必须与模板选定的值布局相符。
    assert(vb.get_header_magic() == get_header_magic());
    // 共享现有游标，后续读写沿该游标定位叶内记录。
    return ValueImpl(hobj, nm, vb, p_cursor);
  }
};

// 配置违反编码或容量约束时以断言终止构造。
void validate_tree_config(const tree_conf_t& conf);

/**
 * Get the value recorder by type (the magic value) when the ValueBuilder is
 * unavailable.
 */
// 供脱离树实例的重放路径使用，无法识别的标记返回空指针。
std::unique_ptr<ValueDeltaRecorder>
build_value_recorder_by_type(ceph::bufferlist& encoded, const value_magic_t& magic);

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::onode::value_config_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::onode::value_header_t> : fmt::ostream_formatter {};
#endif
