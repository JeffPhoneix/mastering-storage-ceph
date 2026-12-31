// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <memory>
#include <utility>

#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/onode_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/value.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/tree.h"

namespace crimson::os::seastore::onode {

// 写时复制期间用独立副本保存旧布局，供数据复制和元数据迁移读取。
struct FakeOnode final : Onode {
  // 按值接收旧布局，原树项随后清空根也不影响副本。
  FakeOnode(const hobject_t &hobj, onode_layout_t layout)
      : Onode(hobj), layout(layout) {}

  // 保存根和数据区描述符的快照，不复制它们指向的区间内容。
  onode_layout_t layout{};

  // 副本没有树游标，不能用对象键初始化分配提示。
  laddr_hint_t init_hint(extent_len_t block_size, bool is_metadata) const final {
    ceph_abort("impossible");
    return LADDR_HINT_NULL;
  }
  // 克隆分配应使用真实目标，误向副本申请提示会终止进程。
  laddr_hint_t generate_clone_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    ceph_abort("impossible");
    return LADDR_HINT_NULL;
  }

  // 临时对象的分配同样依赖树键，副本不支持此路径。
  laddr_hint_t generate_temp_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    ceph_abort("impossible");
    return LADDR_HINT_NULL;
  }

  // 副本只受引用计数管理，不经历树项删除状态。
  bool is_alive() const final { return true; }
  // 只读访问迁移前的布局，返回引用随副本存活。
  const onode_layout_t &get_layout() const final {
    return layout;
  }
  // 禁止通过迁移源修改对象大小，副本无法记录树增量。
  void update_onode_size(Transaction &, uint32_t) final {
    ceph_abort("impossible");
  }
  // 旧键值根只供定位源树，不能回写到副本。
  void update_omap_root(Transaction &, omap_root_t &root) final {
    ceph_abort("impossible");
  }
  // 扩展属性的新根必须写入实际目标。
  void update_xattr_root(Transaction &, omap_root_t &root) final {
    ceph_abort("impossible");
  }
  // 数据迁移不能改写副本保存的旧预留区。
  void update_object_data(Transaction &, object_data_t &data) final {
    ceph_abort("impossible");
  }
  // 副本不接受内联对象信息更新。
  void update_object_info(Transaction &, ceph::bufferlist &) final {
    ceph_abort("impossible");
  }
  // 副本不接受内联快照集合更新。
  void update_snapset(Transaction &, ceph::bufferlist &) final {
    ceph_abort("impossible");
  }
  // 禁止清除源副本中的对象信息。
  void clear_object_info(Transaction &) final { ceph_abort("impossible"); }
  // 禁止清除源副本中的快照集合。
  void clear_snapset(Transaction &) final { ceph_abort("impossible"); }
  // 副本不参与下一轮写时复制，置位请求不会改变保存的布局。
  void set_need_cow(Transaction &) final {}
  // 解除标志的调用也被忽略，原标志仍可从副本读出。
  void unset_need_cow(Transaction &) final {}
  // 交换需要两端都有可写树值，副本不能参与。
  void swap_layout(Transaction &, Onode &o) final { ceph_abort("impossible"); }
  // 禁止再次从迁移源拆出另一份布局。
  boost::intrusive_ptr<Onode> offload_data_and_md(Transaction &t) final {
    ceph_abort("impossible");
    return nullptr;
  }
};

// 把上层对象身份与叶节点值视图绑定，布局读写由游标定位。
struct FLTreeOnode final : Onode, Value {
  // 树配置限定键和值的字节容量，并分别指定内部节点和叶节点大小。
  static constexpr tree_conf_t TREE_CONF = {
    // 重放时凭该标记选择本类型的值增量解析器。
    value_magic_t::ONODE,
    // 命名空间长度上限按字节计。
    256,        // max_ns_size
                //   same to option osd_max_object_namespace_len
    // 对象名的字节上限参与节点最小容量校验。
    2048,       // max_oid_size
                //   same to option osd_max_object_name_len
    // 载荷上限允许容纳完整布局，实际插入只申请布局所需字节。
    1200,       // max_value_payload_size
                //   see crimson::os::seastore::onode_layout_t
    // 内部节点按 8 KiB 容纳分隔键和子节点地址。
    8192,       // internal_node_size
                //   see the formula in validate_tree_config
    // 叶节点还需容纳对象布局，配置为 16 KiB。
    16384       // leaf_node_size
                //   see the formula in validate_tree_config
  };

  // 仅跟踪当前句柄是否已交给删除路径，状态不写入盘上布局。
  enum class status_t {
    // 新构造的句柄允许访问树值。
    ALIVE,
    // 标记后禁止再经该句柄取得布局。
    DELETED
  // 默认从可访问状态开始，删除时单向切换。
  } status = status_t::ALIVE;

  // 沿用基类的移动构造规则传递身份和值视图。
  FLTreeOnode(FLTreeOnode&&) = default;
  // 禁止移动赋值覆盖已有句柄的树值绑定。
  FLTreeOnode& operator=(FLTreeOnode&&) = delete;

  // 复制构造沿用值视图的复制语义，不在树中插入新键。
  FLTreeOnode(const FLTreeOnode&) = default;
  // 禁止用另一对象直接替换已有句柄。
  FLTreeOnode& operator=(const FLTreeOnode&) = delete;

  // 对象标识交给上层接口，剩余参数转交树值构造函数。
  template <typename... T>
  FLTreeOnode(const hobject_t &hobj, T&&... args)
    : Onode(hobj),
      Value(std::forward<T>(args)...) {}

  // 将字段修改嵌入节点增量流，重放时按同一组操作码还原布局。
  struct Recorder : public ValueDeltaRecorder {
    // 操作码以单字节写入增量，枚举顺序决定已有记录的解释。
    enum class delta_op_t : uint8_t {
      // 覆盖对象的逻辑字节数。
      UPDATE_ONODE_SIZE,
      // 覆盖普通键值或日志的共用根。
      UPDATE_OMAP_ROOT,
      // 覆盖独立的扩展属性根。
      UPDATE_XATTR_ROOT,
      // 覆盖预留数据区的起址和长度。
      UPDATE_OBJECT_DATA,
      // 携带定长对象信息槽及有效长度。
      UPDATE_OBJECT_INFO,
      // 携带定长快照集合槽及有效长度。
      UPDATE_SNAPSET,
      // 按原长度清除内联对象信息。
      CLEAR_OBJECT_INFO,
      // 按原长度清除内联快照集合。
      CLEAR_SNAPSET,
      // 用默认构造重建整个布局。
      CREATE_DEFAULT,
      // 记录修改映射前需要写时复制。
      SET_NEED_COW,
      // 记录后续修改不再要求该次复制。
      UNSET_NEED_COW
    };
    // 借用所属节点的编码缓冲区，保持值操作与结构操作的先后顺序。
    Recorder(bufferlist &bl) : ValueDeltaRecorder(bl) {}

    // 向节点层声明此记录器对应的值头类型。
    value_magic_t get_header_magic() const final {
      return TREE_CONF.value_magic;
    }

    // 从流中消费一条字段更新，目标载荷已由节点重放器定位。
    void apply_value_delta(
      ceph::bufferlist::const_iterator &bliter,
      NodeExtentMutable &value,
      laddr_offset_t value_addr_offset) final;

    // 调用前须先修改载荷，编码器读取的是更新后的值。
    void encode_update(NodeExtentMutable &payload_mut, delta_op_t op);
  };

  // 即使树删除尚未完成，已标记的句柄也应报告失效。
  bool is_alive() const {
    return status != status_t::DELETED;
  }
  // 按游标当前位置读取布局，调用方不应跨节点搬移保存裸引用。
  const onode_layout_t &get_layout() const final {
    // 删除后树项可能已被移走，不能继续解释原位置。
    assert(status != status_t::DELETED);
    return *read_payload<onode_layout_t>();
  }

  // 集中取得事务的可写值视图，并把可选的增量记录器交给字段更新函数。
  template <typename layout_func_t>
  void with_mutable_layout(
    Transaction &t,
    layout_func_t &&layout_func) {
    // 阻止已移交删除的句柄重新取得写权限。
    assert(status != status_t::DELETED);
    // 通过游标准备可写叶节点，新分配的节点可以没有记录器。
    auto p = prepare_mutate_payload<
      onode_layout_t,
      Recorder>(t);
    // 同步传入载荷和记录器，让回调先写字段再按需编码。
    layout_func(p.first, p.second);
  }

  // 交换双方必须都是本树实现的句柄，才能按同一布局修改。
  void swap_layout(Transaction &t, Onode &onode) final {
    _swap_layout(t, static_cast<FLTreeOnode&>(onode));
  }

  // 在写时复制前保留旧映射入口，同时从真实树项摘下数据和两棵元数据树。
  boost::intrusive_ptr<Onode> offload_data_and_md(Transaction & t) final {
    assert(status != status_t::DELETED);
    // 清空任何字段之前先复制，异步迁移仍要通过副本找到原区间。
    auto fake_onode = new FakeOnode(hobj, get_layout());
    // 空地址与零长度共同表示尚未预留数据区。
    object_data_t data{L_ADDR_NULL, 0};
    // 把空描述符写回事务视图，旧区间仍可经副本访问。
    update_object_data(t, data);
    // 复用一个空根描述符，写入各槽之前先匹配其类型。
    omap_root_t root;
    root.type = omap_type_t::OMAP;
    // 清空普通键值与日志共用的根槽。
    update_omap_root(t, root);
    root.type = omap_type_t::XATTR;
    // 单独清空扩展属性根，保留对象大小和内联字段。
    update_xattr_root(t, root);
    // 此处只改变局部变量，后面没有第三次根更新。
    root.type = omap_type_t::LOG;
    // 把旧布局交给调用方持有，直至数据和元数据迁移结束。
    return fake_onode;
  }

  // 只交换数据预留区和两个树根，身份、大小、内联属性及复制标志留在原处。
  void _swap_layout(Transaction &t, FLTreeOnode &other) {
    // 双方都必须仍能经游标访问各自的叶节点。
    assert(status != status_t::DELETED);
    assert(other.status != status_t::DELETED);
    // 先取得本端的可写载荷及其节点对应的记录器。
    auto [payload_mut, recorder] = prepare_mutate_payload<
      onode_layout_t, Recorder>(t);
    auto &mlayout = *reinterpret_cast<onode_layout_t*>(
      payload_mut.get_write());
    // 在相同事务中准备另一端，两端是否需要增量可不同。
    auto [o_payload_mut, o_recorder] = other.prepare_mutate_payload<
      onode_layout_t, Recorder>(t);
    auto &o_mlayout = *reinterpret_cast<onode_layout_t*>(
      o_payload_mut.get_write());
    // 交换数据区描述符即可改变映射入口，无需搬运对象字节。
    std::swap(mlayout.object_data, o_mlayout.object_data);
    // 普通键值根随数据区交换。
    std::swap(mlayout.omap_root, o_mlayout.omap_root);
    // 扩展属性树也随同迁移，避免仍引用原对象的树。
    std::swap(mlayout.xattr_root, o_mlayout.xattr_root);
    // 本端需要增量时，分别编码交换后落在本端的三个字段。
    if (recorder) {
      recorder->encode_update(
	payload_mut, Recorder::delta_op_t::UPDATE_OBJECT_DATA);
      // 补记本端接收的普通键值根。
      recorder->encode_update(
	payload_mut, Recorder::delta_op_t::UPDATE_OMAP_ROOT);
      // 补记本端接收的扩展属性根。
      recorder->encode_update(
	payload_mut, Recorder::delta_op_t::UPDATE_XATTR_ROOT);
    }
    // 独立检查对端记录器，不能从本端的节点状态推断。
    if (o_recorder) {
      // 用对端载荷定位对端的数据区更新。
      o_recorder->encode_update(
	o_payload_mut, Recorder::delta_op_t::UPDATE_OBJECT_DATA);
      // 将对端的新键值根写入其节点增量。
      o_recorder->encode_update(
	o_payload_mut, Recorder::delta_op_t::UPDATE_OMAP_ROOT);
      // 最后记录对端的扩展属性根，使两端重放后与交换结果一致。
      o_recorder->encode_update(
	o_payload_mut, Recorder::delta_op_t::UPDATE_XATTR_ROOT);
    }
  }

  // 仅对刚插入的新值初始化布局，已有值不能走此路径。
  void create_default_layout(Transaction &t) {
    with_mutable_layout(
      t,
      [](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
	  payload_mut.get_write());
        // 默认构造同时建立正确的根类型、空数据区和零长度内联槽。
	mlayout = onode_layout_t{};
        // 需要增量时只记录初始化操作，重放端会执行相同构造。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::CREATE_DEFAULT);
	}
    });
  }

  // 标明下次修改前需把共享映射复制到新的逻辑范围。
  void set_need_cow(Transaction &t) final {
    with_mutable_layout(
      t,
      [](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 这里只置位，实际复制由上层写路径触发。
	mlayout.need_cow = true;
        // 已有节点还要记录置位后的字段，供恢复时判断。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::SET_NEED_COW);
	}
    });
  }

  // 解除后续修改前的写时复制要求。
  void unset_need_cow(Transaction &t) final {
    with_mutable_layout(
      t,
      [](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 清除标志本身不会释放原有映射。
	mlayout.need_cow = false;
        // 有记录器时保存清除结果，避免重放后沿用旧标志。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UNSET_NEED_COW);
	}
    });
  }

  // 按字节更新对象逻辑大小，数据区预留长度单独维护。
  void update_onode_size(Transaction &t, uint32_t size) final {
    with_mutable_layout(
      t,
      [size](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 向紧凑布局的四字节小端字段写入新大小。
	mlayout.size = size;
        // 节点采用增量更新时只需记录大小字段。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_ONODE_SIZE);
	}
    });
  }

  // 将键值树的新根同步回对象布局。
  void update_omap_root(Transaction &t, omap_root_t &oroot) final {
    // 普通键值和日志共用此槽，扩展属性必须走独立入口。
    assert(oroot.get_type() == omap_type_t::OMAP ||
	  oroot.get_type() == omap_type_t::LOG);
    with_mutable_layout(
      t,
      [&oroot](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 把根地址、深度和类型转换为盘上表示，分配提示不入盘。
	mlayout.omap_root.update(oroot);
        // 根更新后再编码，保证重放能定位新树。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_OMAP_ROOT);
	}
    });
  }

  // 将扩展属性树的根写入独立槽。
  void update_xattr_root(Transaction &t, omap_root_t &xroot) final {
    // 拒绝把普通键值或日志根误写到扩展属性位置。
    assert(xroot.get_type() == omap_type_t::XATTR);
    with_mutable_layout(
      t,
      [&xroot](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
	  payload_mut.get_write());
        // 同步根地址、深度及类型，包括树清空后的空根。
	mlayout.xattr_root.update(xroot);
        // 有增量记录器时仅追加扩展属性根的变化。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_XATTR_ROOT);
	}
    });
  }

  // 把数据处理层维护的逻辑预留区写回树值。
  void update_object_data(Transaction &t, object_data_t &odata) final {
    with_mutable_layout(
      t,
      [&odata](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 同步逻辑基址和预留字节数，不能用对象大小替代后者。
	mlayout.object_data.update(odata);
        // 需要增量时将这两个字段作为一个描述符保存。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_OBJECT_DATA);
	}
    });
  }

  // 调用方须保证编码后的对象信息能放入内联槽，过长的属性另存扩展属性树。
  void update_object_info(Transaction &t, ceph::bufferlist &oi_bl) final {
    with_mutable_layout(
      t,
      [&oi_bl](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 按输入字节数复制，最后一个参数是内联优化阈值，不负责截断。
	maybe_inline_memcpy(
	  &mlayout.oi[0],
	  oi_bl.c_str(),
	  oi_bl.length(),
	  onode_layout_t::MAX_OI_LENGTH);
        // 以本次长度界定有效前缀，短值覆盖后不读取旧尾部。
	mlayout.oi_size = oi_bl.length();
        // 待内容和长度都就绪后再编码完整槽及长度。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_OBJECT_INFO);
	}
    });
  }

  // 对象信息移出内联槽或被删除时清除旧副本。
  void clear_object_info(Transaction &t) final {
    with_mutable_layout(
      t, [](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 先按旧长度擦除有效字节，否则长度归零后会丢失范围。
	memset(&mlayout.oi[0], 0, mlayout.oi_size);
        // 零长度表示没有内联对象信息。
	mlayout.oi_size = 0;
        // 清除增量不带内容，重放依赖之前的长度。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::CLEAR_OBJECT_INFO);
	}
    });
  }

  // 写入已确认能放进快照集合槽的编码值。
  void update_snapset(Transaction &t, ceph::bufferlist &ss_bl) final {
    with_mutable_layout(
      t,
      [&ss_bl](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 实际复制量取自输入，末参虽为对象信息阈值，调用方仍须满足快照集合容量限制。
	maybe_inline_memcpy(
	  &mlayout.ss[0],
	  ss_bl.c_str(),
	  ss_bl.length(),
	  onode_layout_t::MAX_OI_LENGTH);
        // 用实际字节数标出有效快照集合，忽略槽尾残留。
	mlayout.ss_size = ss_bl.length();
        // 增量编码采用快照集合自己的槽宽并附上新长度。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::UPDATE_SNAPSET);
	}
    });
  }

  // 在快照集合删除或转存扩展属性树时取消内联表示。
  void clear_snapset(Transaction &t) final {
    with_mutable_layout(
      t,
      [](NodeExtentMutable &payload_mut, Recorder *recorder) {
	auto &mlayout = *reinterpret_cast<onode_layout_t*>(
          payload_mut.get_write());
        // 仅擦除旧快照集合占用的有效范围。
	memset(&mlayout.ss[0], 0, mlayout.ss_size);
        // 清空长度使后续查找不再采用内联值。
	mlayout.ss_size = 0;
        // 需要重放时只追加清除操作码。
	if (recorder) {
	  recorder->encode_update(
	    payload_mut, Recorder::delta_op_t::CLEAR_SNAPSET);
	}
    });
  }

  // 在异步删键前先使本句柄失效，实际删键由管理器发起。
  void mark_delete() {
    // 重复标记说明调用方再次使用了已删除句柄。
    assert(status != status_t::DELETED);
    status = status_t::DELETED;
  }

  // 没有现成前缀或兄弟编号时，从树键生成首次分配提示。
  laddr_hint_t init_hint(
    extent_len_t block_size,
    bool is_metadata) const final {
    // 按块字节数生成提示，真值选择元数据，假值选择对象数据。
    return Value::init_hint(block_size, is_metadata);
  }
  // 用同一对象的本地编号生成克隆分配提示。
  laddr_hint_t generate_clone_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    // 保留块大小与数据类别，让树键决定克隆地址范围。
    return Value::generate_clone_hint(object_id, block_size, is_metadata);
  }
  // 临时对象沿用给定对象编号，但由临时对象规则生成地址提示。
  laddr_hint_t generate_temp_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    // 转交树键区分临时对象的元数据区和数据区。
    return Value::generate_temp_hint(
      object_id, block_size, is_metadata);
  }

  // 销毁句柄只释放其持有的视图，不删除持久树项。
  ~FLTreeOnode() final {}
};

// 以对象布局和对应记录器实例化分阶段键树。
using OnodeTree = Btree<FLTreeOnode>;

// 读取管理器构造时使用的 SeaStore 配置。
using crimson::common::get_conf;

// 为每个集合管理一棵对象索引树，所有操作沿用调用方事务。
class FLTreeOnodeManager : public crimson::os::seastore::OnodeManager {
  // 借用分片的事务管理器，为各树提供共享逻辑地址空间。
  TransactionManager &tm;
  // 借用集合管理器定位普通集合的持久树根。
  CollectionManager &collection_manager;

  // 缓存配置的默认对象预留字节数，本类构造后未据此分配区间。
  uint32_t default_data_reservation = 0;

  // One onode tree per collection, all on the one shared LBA.
  //
  // Each tree's root is durable via its collection's coll_info_t (meta is the one
  // exception, see root_t::meta_onode_root).
  // In-memory helper to represent the durable tree.
  // 按集合独占内存树实例，表中存在实例不能证明持久根已创建。
  std::map<coll_t, std::unique_ptr<OnodeTree>> trees;

  // Read-only onode ops (contains_onode/get_onode/list_onodes) can race
  // ahead of their collection's create_collection transaction op. The tree
  // lookups find nothing then: get_super() checks that the collection
  // exists while it reads the root address from the collection node.
  // Such a lookup leaves a tree object with no root in trees;
  // create_tree() uses it, and remove_tree() erases it.
  // 按需取得集合的树实例，实际读取根时才检查集合状态。
  OnodeTree &tree_for(const coll_t &cid) {
    auto it = trees.find(cid);
    // 首次访问只建立内存入口，允许查询先于集合创建到达。
    if (it == trees.end()) {
      // 为该集合绑定 SeaStore 节点管理器，后续读写经同一事务管理器完成。
      it = trees.emplace_hint(it, cid, std::make_unique<OnodeTree>(
        NodeExtentManager::create_seastore(tm, cid, collection_manager)));
    }
    // 返回由映射持有的树，移除该集合后不能再沿用此引用。
    return *it->second;
  }

public:
  // 管理器依赖分片提供的两个服务，二者须覆盖树实例的使用期。
  FLTreeOnodeManager(
    TransactionManager &tm,
    CollectionManager &collection_manager) :
    tm(tm), collection_manager(collection_manager),
    // 将最大对象大小配置读入预留量字段，不改变树节点大小。
    default_data_reservation(
      get_conf<uint64_t>("seastore_default_max_object_size"))
  {}

  // 格式化时单独为没有普通集合记录的元数据集合建立空根。
  mkfs_ret mkfs(Transaction &t) {
    // meta need no CollectionManager entry, create empty root on mkfs.
    return tree_for(coll_t::meta()).mkfs(t);
  }

  // 创建普通集合时在同一事务中初始化根，可复用查询留下的树实例。
  create_tree_ret create_tree(Transaction &t, coll_t cid) final {
    return tree_for(cid).mkfs(t);
  }

  // 只移除内存索引入口，持久根和区间回收由其他路径处理。
  void remove_tree(coll_t cid) final {
    trees.erase(cid);
  }

  // 按完整键返回存在性，不为缺失对象创建树项。
  contains_onode_ret contains_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) final;

  // 返回已有树项的引用，缺失通过 ENOENT 交给上层。
  get_onode_ret get_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) final;

  // 已有键保留布局，新键在本事务初始化并尝试获取兄弟编号。
  get_or_create_onode_ret get_or_create_onode(
    Transaction &trans,
    const coll_t &cid,
    const ghobject_t &hoid) final;

  // 按输入顺序返回引用，任一项失败则不交付部分向量。
  get_or_create_onodes_ret get_or_create_onodes(
    Transaction &trans,
    const coll_t &cid,
    const std::vector<ghobject_t> &hoids) final;

  // 传入本集合的存活句柄，调用后即使仍持有引用也不能再读写它。
  erase_onode_ret erase_onode(
    Transaction &trans,
    const coll_t &cid,
    OnodeRef &onode) final;

  // 从含起点到不含终点按键序取至多指定个数，同时返回续查位置。
  list_onodes_ret list_onodes(
    Transaction &trans,
    const coll_t cid,
    const ghobject_t start,
    const ghobject_t end,
    uint64_t limit) final;

  // 管理器销毁时释放各集合的内存树。
  ~FLTreeOnodeManager();
};
// 用独占指针管理分片内的具体管理器实例。
using FLTreeOnodeManagerRef = std::unique_ptr<FLTreeOnodeManager>;

}
