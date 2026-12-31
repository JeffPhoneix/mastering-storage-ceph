// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "common/hobject.h"
#include "include/byteorder.h"
#include "seastore_types.h"

namespace crimson::os::seastore {

// 紧凑布局随对象树记录保存，内联属性和外部逻辑地址共用这一份记录。
struct onode_layout_t {
  // Encoded size of a full object_info_t (soid included); encode_no_oid() is
  // not used by the OSD. RBD data objects encode to 281-297 bytes
  // (~259 bytes + object name). Longer OIs fall back to the xattr omap tree.
  // 对象信息编码超过此字节容量时转存扩展属性树。
  static constexpr int MAX_OI_LENGTH = 320;
  // We might want to move the ss field out of onode_layout_t.
  // The reason is that ss_attr may grow to relative large, as
  // its clone_overlap may grow to a large size, if applications
  // set objects to a relative large size(for the purpose of reducing
  // the number of objects per OSD, so that all objects' metadata
  // can be cached in memory) and do many modifications between
  // snapshots.
  // TODO: implement flexible-sized onode value to store inline ss_attr
  // effectively.
  // The expected decode size of SnapSet when there's no snapshot
  // 快照集合预留固定字节数，长值需要外部存储。
  static constexpr int MAX_SS_LENGTH = 35;

  // 对象对外可见的字节长度，与逻辑预留长度分开维护。
  ceph_le32 size{0};
  // 内联对象信息的有效字节数，清除时归零。
  ceph_le32 oi_size{0};
  // 内联快照集合的有效字节数。
  ceph_le32 ss_size{0};
  // 普通键值和日志类型共用这个根槽。
  omap_root_le_t omap_root;
  // 扩展属性拥有独立根，避免与用户键混排。
  omap_root_le_t xattr_root;

  // 保存对象数据预留区的逻辑基址和长度。
  object_data_le_t object_data;

  // 只按有效长度读取对象信息，剩余容量不参与解码。
  char oi[MAX_OI_LENGTH] = {0};
  // 保存能够放进布局的快照集合编码。
  char ss[MAX_SS_LENGTH] = {0};
  /**
    * needs_cow
    *
    * If true, all lba mappings for onode must be cloned
    * to a new range prior to mutation. See ObjectDataHandler::copy_on_write,
    * do_clone, do_clonerange
    */
  // 共享直接映射后置位，后续改写前由分片检查是否要先分离。
  bool need_cow = false;

  // 新对象先区分两个根的类型，实际地址可稍后分配。
  onode_layout_t() : omap_root(omap_type_t::OMAP),
    xattr_root(omap_type_t::XATTR) {}

  // 按用途选择持久化根槽，调用者得到布局内的引用。
  const omap_root_le_t& get_root(omap_type_t type) const {
    // 扩展属性单独寻址。
    if (type == omap_type_t::XATTR) {
      return xattr_root;
    } else {
      // 其余只接受日志或普通键值，两者共享根字段。
      assert(type == omap_type_t::LOG || type == omap_type_t::OMAP);
      return omap_root;
    }
  }
} __attribute__((packed));

class Transaction;

/**
 * Onode
 *
 * Interface manipulated by seastore.  OnodeManager implementations should
 * return objects derived from this interface with layout referencing
 * internal representation of onode_layout_t.
 */
// 分片内多个操作可持有同一节点，引用计数本身不提供跨线程同步。
class Onode : public boost::intrusive_ref_counter<
  Onode,
  boost::thread_unsafe_counter>
{
protected:
  // 尚无已分配前缀或同胞标识时，由具体树生成首次分配提示。
  virtual laddr_hint_t init_hint(
    extent_len_t block_size,
    bool is_metadata) const = 0;
  // 以同一对象的本地标识生成另一个版本的分配提示。
  virtual laddr_hint_t generate_clone_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const = 0;
  // 临时对象使用独立的提示生成规则。
  virtual laddr_hint_t generate_temp_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const = 0;
  // 优先沿用已有逻辑地址的版本前缀，再考虑同一对象的其他版本。
  laddr_hint_t get_hint(extent_len_t block_size, bool is_metadata) const {
    // 对齐粒度不得小于逻辑地址的基本单位。
    assert(block_size >= laddr_t::UNIT_SIZE);
    // 从已分配的树根或数据预留区恢复前缀。
    auto prefix = get_clone_prefix();
    // 已定址的对象不能因再次分配而更换版本前缀。
    if (prefix) {
      // 在相同前缀下区分元数据与对象内容的地址范围。
      if (is_metadata) {
        return laddr_hint_t::create_object_md_hint(*prefix, block_size);
      } else {
        return laddr_hint_t::create_object_data_hint(*prefix, block_size);
      }
    // 自身尚无地址时，同胞标识可确定对象所属的地址范围。
    } else if (sibling_object_id) {
      // 临时对象与通常的快照克隆分开选择地址。
      if (get_hobj().is_temp()) {
        return generate_temp_hint(
          *sibling_object_id, block_size, is_metadata);
      } else {
        // 普通克隆沿用同胞的对象标识，另选版本位置。
        return generate_clone_hint(
          *sibling_object_id, block_size, is_metadata);
      }
    } else {
      // 没有任何已有位置可参考时走首次分配。
      return init_hint(block_size, is_metadata);
    }
  }
  // 调用前必须已有前缀，复制时只取其中的本地对象标识。
  laddr_hint_t get_clone_hint(extent_len_t block_size, bool is_metadata) const {
    return generate_clone_hint(
      get_clone_prefix()->get_local_object_id(), block_size, is_metadata);
  }
  // 对象身份在交换布局时保持不变。
  const hobject_t hobj;
  // 尚未分配自身地址的节点可暂存从同胞查到的标识。
  std::optional<local_object_id_t> sibling_object_id;

public:
  // 构造时复制身份，避免依赖调用方键的生命周期。
  explicit Onode(const hobject_t &hobj) : hobj(hobj) {}

  // 已删除的树记录可能仍有引用，访问布局前要区分这两种状态。
  virtual bool is_alive() const = 0;
  // 借用具体实现的布局，修改须经带事务的更新接口。
  virtual const onode_layout_t &get_layout() const = 0;
  // 最后一个引用释放时销毁派生节点。
  virtual ~Onode() = default;

  // 返回节点固定的对象身份。
  const hobject_t &get_hobj() const {
    return hobj;
  }
  // 判断是否为当前头版本，供克隆选择源和目标。
  bool is_head() const {
    return hobj.is_head();
  }
  // 根据对象标识识别快照版本。
  bool is_snap() const {
    return hobj.is_snap();
  }
  // 查询持久化标志，决定改写前是否需要分离共享映射。
  bool need_cow() const {
    return get_layout().need_cow;
  }
  // 在事务中记录新的可见字节数。
  virtual void update_onode_size(Transaction&, uint32_t) = 0;
  // 键值树根分裂或迁移后更新对应根槽。
  virtual void update_omap_root(Transaction&, omap_root_t&) = 0;
  // 将扩展属性树的新位置记回对象。
  virtual void update_xattr_root(Transaction&, omap_root_t&) = 0;
  // 预留区新建、迁移或清空后回写数据描述。
  virtual void update_object_data(Transaction&, object_data_t&) = 0;
  // 写入能内联的对象信息及其有效长度。
  virtual void update_object_info(Transaction&, ceph::bufferlist&) = 0;
  // 写入能内联的快照集合及其有效长度。
  virtual void update_snapset(Transaction&, ceph::bufferlist&) = 0;
  // 使原内联对象信息失效，外部属性另行处理。
  virtual void clear_object_info(Transaction&) = 0;
  // 清除内联快照集合的有效长度。
  virtual void clear_snapset(Transaction&) = 0;
  // 克隆产生共享直接映射时标记其持有者。
  virtual void set_need_cow(Transaction&) = 0;
  // 新数据映射建好后即可在事务内清除标志，此时旧地址清理和元数据迁移仍未完成。
  virtual void unset_need_cow(Transaction&) = 0;
  // 在同一事务中交换两份布局，两个对象键仍留在各自节点。
  virtual void swap_layout(Transaction&, Onode&) = 0;
  // FLTree 把旧布局复制到临时节点，清空原节点的数据描述和两个根，保留大小和写时复制标志。
  virtual boost::intrusive_ptr<Onode> offload_data_and_md(Transaction&) = 0;

  // 为对象树外的元数据申请按指定字节粒度对齐的位置。
  laddr_hint_t get_metadata_hint(uint64_t block_size = laddr_t::UNIT_SIZE) const {
    return get_hint(block_size, /*is_metadata*/true);
  }
  // 数据预留区使用对象数据范围内的提示。
  laddr_hint_t get_data_hint(uint64_t block_size = laddr_t::UNIT_SIZE) const {
    return get_hint(block_size, /*is_metadata*/false);
  }
  // 为分离后的元数据生成新版本地址提示。
  laddr_hint_t get_metadata_clone_hint(uint64_t block_size = laddr_t::UNIT_SIZE) const {
    return get_clone_hint(block_size, /*is_metadata*/true);
  }
  // 为复制的数据预留区生成新版本地址提示。
  laddr_hint_t get_data_clone_hint(uint64_t block_size = laddr_t::UNIT_SIZE) const {
    return get_clone_hint(block_size, /*is_metadata*/false);
  }
  // 通过当前有效布局找到所需的根槽。
  const omap_root_le_t& get_root(omap_type_t type) const {
    return get_layout().get_root(type);
  }
  // 任一非空地址都可提供版本前缀，已有的多个地址必须相互一致。
  std::optional<laddr_t> get_clone_prefix() const {
    std::optional<laddr_t> prefix = std::nullopt;

    const auto &layout = get_layout();
    // 只提取存量地址，无须为读取根提供分配提示。
    auto omap_root = layout.omap_root.get(LADDR_HINT_NULL);
    // 优先从普通键值或日志树取前缀。
    if (!omap_root.is_null()) {
      prefix.emplace(omap_root.addr.get_clone_prefix());
    }

    // 再检查独立的扩展属性树。
    auto xattr_root = layout.xattr_root.get(LADDR_HINT_NULL);
    if (!xattr_root.is_null()) {
      auto laddr = xattr_root.addr.get_clone_prefix();
      // 两个根都有地址时必须归属同一版本。
      if (prefix) {
        ceph_assert(*prefix == laddr);
      } else {
        // 首个有效地址也可能来自扩展属性树。
        prefix.emplace(laddr);
      }
    }

    // 最后检查对象数据，纯数据对象也可恢复前缀。
    auto obj_data = layout.object_data.get();
    if (!obj_data.is_null()) {
      auto laddr = obj_data.get_reserved_data_base().get_clone_prefix();
      // 数据预留区须与此前发现的元数据前缀一致。
      if (prefix) {
        ceph_assert(*prefix == laddr);
      } else {
        // 两棵树都为空时用数据基址确定版本。
        prefix.emplace(laddr);
      }
    }

    // 三处都没有分配地址时返回空值。
    return prefix;
  }
  // 从版本前缀进一步提取多个版本共用的对象前缀。
  std::optional<laddr_t> get_object_prefix() const {
    auto prefix = get_clone_prefix();
    // 只有已有地址时才能推导所属对象范围。
    if (prefix) {
      return prefix->get_object_prefix();
    }
    return std::nullopt;
  }
  // 仅在尚未设置同胞标识时接收候选值。
  bool maybe_set_sibling_object_id(local_object_id_t id) {
    // 已有标识时保留原值并报告未设置。
    if (sibling_object_id) {
      return false;
    }
    // 首次记录后返回真，供调用者区分是否改变状态。
    set_sibling_object_id(id);
    return true;
  }
  // 直接设置允许重复给出同一个标识，禁止改指另一个对象。
  void set_sibling_object_id(local_object_id_t id) {
    assert(!sibling_object_id || *sibling_object_id == id);
    sibling_object_id = id;
  }
  // should only be used for unittest
  void reset_sibling_object_id() {
    sibling_object_id.reset();
  }
  friend std::ostream& operator<<(std::ostream &out, const Onode &rhs);
};


std::ostream& operator<<(std::ostream &out, const Onode &rhs);
// 异步操作用侵入式引用保持节点存活，删除状态仍由节点判断。
using OnodeRef = boost::intrusive_ptr<Onode>;
}

#if FMT_VERSION >= 90000
template<> struct fmt::formatter<crimson::os::seastore::Onode> : fmt::ostream_formatter {};
#endif
