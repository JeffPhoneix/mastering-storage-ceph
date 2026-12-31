// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore::omap_manager {

// 节点头只记录层级，键域由父路由或根哨兵恢复。
struct omap_node_meta_t {
  // 零为默认值，有效叶节点从一开始向上计层。
  depth_t depth = 0;

  // 同层拆分不会抬高两个新节点，增高只发生在新建根时。
  std::pair<omap_node_meta_t, omap_node_meta_t> split_into() const {
    return std::make_pair(
      omap_node_meta_t{depth},
      omap_node_meta_t{depth});
  }

  // 两个兄弟合成一个节点后仍在原层。
  static omap_node_meta_t merge_from(
    const omap_node_meta_t &lhs, const omap_node_meta_t &rhs) {
    // 深度不同意味着两边的路由语义不一致，不能直接拼接。
    assert(lhs.depth == rhs.depth);
    return omap_node_meta_t{lhs.depth};
  }

  // 重分配只改变分界位置，左右输出各保留原深度。
  static std::pair<omap_node_meta_t, omap_node_meta_t>
  rebalance(const omap_node_meta_t &lhs, const omap_node_meta_t &rhs) {
    // 先核对同层前提，再用左侧深度构造两份节点头。
    assert(lhs.depth == rhs.depth);
    return std::make_pair(
      omap_node_meta_t{lhs.depth},
      omap_node_meta_t{lhs.depth});
  }
};

// 区间内的节点头按小端表示，供布局直接读写。
struct omap_node_meta_le_t {
  // 空头的深度也按小端初始化。
  depth_le_t depth = init_depth_le(0);

  // 默认构造供尚未填入层级的布局使用。
  omap_node_meta_le_t() = default;
  // 同格式复制无需再次转换字节序。
  omap_node_meta_le_t(const omap_node_meta_le_t &) = default;
  // 从内存元数据生成可写入节点头的深度字段。
  explicit omap_node_meta_le_t(const omap_node_meta_t &val)
    : depth(init_depth_le(val.depth)) {}

  // 读取节点头时还原为参与树高运算的本机值。
  operator omap_node_meta_t() const {
    return omap_node_meta_t{ depth };
  }
};

// 内部槽将变长分隔键的位置与子节点的逻辑地址关联。
struct omap_inner_key_t {
  // 从内部块末尾向前量到键起点的字节数。
  uint16_t key_off = 0;
  // 分隔键的字节长度，最左哨兵可以为空。
  uint16_t key_len = 0;
  // 子地址的偏移字段以块计，与根地址的前缀组合使用。
  laddr_block_offset_t block_offset = 0;

  // 提供零初始化的路由描述，填充后才用于寻址。
  omap_inner_key_t() = default;
  // 键的位置和长度按字节传入，子地址偏移按块传入。
  omap_inner_key_t(uint16_t off, uint16_t len, laddr_block_offset_t offset)
  : key_off(off), key_len(len), block_offset(offset) {}

  // 比较槽描述的三个字段，不读取分隔键正文。
  inline bool operator==(const omap_inner_key_t b) const {
    return key_off == b.key_off && key_len == b.key_len && block_offset == b.block_offset;
  }
  // 任一位置、长度或子地址字段改变都使描述不同。
  inline bool operator!=(const omap_inner_key_t b) const {
    return key_off != b.key_off || key_len != b.key_len || block_offset != b.block_offset;
  }
  // 版本一按键偏移、键长、子块偏移的顺序编解码描述。
  DENC(omap_inner_key_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.key_off, p);
    denc(v.key_len, p);
    denc(v.block_offset, p);
    DENC_FINISH(p);
  }
};

// 内部节点的定长槽数组以小端格式直接放在块内。
struct omap_inner_key_le_t {
  // 十六位字节偏移从块尾反向定位分隔键。
  ceph_le16 key_off{0};
  // 键长界定从该位置读取的字节数。
  ceph_le16 key_len{0};
  // 保存子节点块偏移，不在每个槽中重复地址前缀。
  laddr_block_offset_le_t block_offset{0};

  // 未填充的槽沿用各字段的零值。
  omap_inner_key_le_t() = default;
  // 复制另一块中的同格式描述时保留小端表示。
  omap_inner_key_le_t(const omap_inner_key_le_t &) = default;
  // 把内存路由字段分别装入对应的小端字段。
  explicit omap_inner_key_le_t(const omap_inner_key_t &key)
    : key_off(key.key_off),
      key_len(key.key_len),
      block_offset(key.block_offset) {}

  // 转回本机整数后才能用于指针运算和地址组合。
  operator omap_inner_key_t() const {
    return omap_inner_key_t{uint16_t(key_off), uint16_t(key_len), laddr_block_offset_t(block_offset)};
  }

  // 原位改写槽时一并更新键的位置、长度与子地址。
  omap_inner_key_le_t& operator=(omap_inner_key_t key) {
    key_off = key.key_off;
    key_len = key.key_len;
    block_offset = laddr_block_offset_le_t(key.block_offset);
    return *this;
  }

  // 比较小端槽内容时也要核对子块偏移。
  inline bool operator==(const omap_inner_key_le_t b) const {
    return key_off == b.key_off && key_len == b.key_len && block_offset == b.block_offset;
  }
};

// 叶槽记录连续存放的键和值所需的定位信息。
struct omap_leaf_key_t {
  // 从叶块末尾回退到键起点的累计字节数，包含本项的键和值。
  uint16_t key_off = 0;
  // 键占用的字节数也决定紧随其后的值从哪里开始。
  uint16_t key_len = 0;
  // 值按实际字节数读取，允许包含零字节。
  uint16_t val_len = 0;

  // 空描述的长度和偏移均从零开始。
  omap_leaf_key_t() = default;
  // 由布局给出反向偏移以及键、值各自的字节数。
  omap_leaf_key_t(uint16_t k_off, uint16_t k_len, uint16_t v_len)
  : key_off(k_off), key_len(k_len), val_len(v_len) {}

  // 相等只说明位置和两个长度一致，不比较实际载荷。
  inline bool operator==(const omap_leaf_key_t b) const {
    return key_off == b.key_off && key_len == b.key_len &&
           val_len == b.val_len;
  }
  // 等长值换内容时槽描述可以保持不变。
  inline bool operator!=(const omap_leaf_key_t b) const {
    return key_off != b.key_off || key_len != b.key_len ||
           val_len != b.val_len;
  }

  // 版本一仅编码叶槽的三个尺寸字段，键值正文另存。
  DENC(omap_leaf_key_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.key_off, p);
    denc(v.key_len, p);
    denc(v.val_len, p);
    DENC_FINISH(p);
  }
};

// 叶块前部的定长描述采用三个小端十六位字段。
struct omap_leaf_key_le_t {
  // 到块尾的距离用于找到变长记录的起点。
  ceph_le16 key_off{0};
  // 小端键长用于划分键和值。
  ceph_le16 key_len{0};
  // 小端值长给出需要取出的二进制载荷大小。
  ceph_le16 val_len{0};

  // 默认零值用于尚未填充的叶槽。
  omap_leaf_key_le_t() = default;
  // 同格式槽可以直接复制三个字段。
  omap_leaf_key_le_t(const omap_leaf_key_le_t &) = default;
  // 从本机描述生成写入叶块的定长槽。
  explicit omap_leaf_key_le_t(const omap_leaf_key_t &key)
    : key_off(key.key_off),
      key_len(key.key_len),
      val_len(key.val_len) {}

  // 提取本机字节计数供布局定位键值和计算空间。
  operator omap_leaf_key_t() const {
    return omap_leaf_key_t{uint16_t(key_off), uint16_t(key_len),
                           uint16_t(val_len)};
  }

  // 移动变长记录后可用更新的位置和长度覆盖原槽。
  omap_leaf_key_le_t& operator=(omap_leaf_key_t key) {
    key_off = key.key_off;
    key_len = key.key_len;
    val_len = key.val_len;
    return *this;
  }

  // 只比较定长部分，键和值本身不在这个结构中。
  inline bool operator==(const omap_leaf_key_le_t b) const {
    return key_off == b.key_off && key_len == b.key_len &&
           val_len == b.val_len;
  }
};

}
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::omap_manager::omap_inner_key_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::omap_manager::omap_leaf_key_t)
