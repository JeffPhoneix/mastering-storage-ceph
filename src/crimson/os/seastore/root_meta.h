// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/logical_child_node.h"

namespace crimson::os::seastore {

// 根块用逻辑地址指向此区，事务管理器在其中维护全局元数据。
struct RootMetaBlock : LogicalChildNode {
  // 一次编码整张字符串键值表，更新单键也要保留其他键。
  using meta_t = std::map<std::string, std::string>;
  // 用带类型的缓存引用跨越异步读写步骤。
  using Ref = TCachedExtentRef<RootMetaBlock>;
  // 初始化时分配的整个逻辑区占用字节数。
  static constexpr size_t SIZE = 4096;
  // 表的编码和日志增量只占块首的固定字节窗口。
  static constexpr int MAX_META_LENGTH = 1024;

  // 接管已有缓冲区，沿用逻辑区的缓存管理。
  explicit RootMetaBlock(ceph::bufferptr &&ptr)
    : LogicalChildNode(std::move(ptr)) {}
  // 按给定字节长度建立逻辑区，供后续加载。
  explicit RootMetaBlock(extent_len_t length)
    : LogicalChildNode(length) {}
  // 写时复制沿用基类的区内容复制规则。
  RootMetaBlock(const RootMetaBlock &rhs)
    : LogicalChildNode(rhs) {}

  // 返回独立可写副本，让事务在替换旧版本前修改元数据。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    return CachedExtentRef(new RootMetaBlock(*this));
  }

  // 缓存按此类型标记分配或恢复根元数据区。
  static constexpr extent_types_t TYPE = extent_types_t::ROOT_META;
  // 经基类访问时也返回相同的区类型。
  extent_types_t get_type() const final {
    return extent_types_t::ROOT_META;
  }

  /// dumps root meta as delta
  // 日志记录整个元数据窗口，重放无需逐键合并。
  ceph::bufferlist get_delta() final {
    ceph::bufferlist bl;
    // 从偏移零截取固定前缀，连同未用的填充字节一起提交。
    ceph::buffer::ptr bptr(get_bptr(), 0, MAX_META_LENGTH);
    // 把切片交给缓冲链持有。
    bl.append(bptr);
    return bl;
  }

  /// overwrites root
  // 重放时只覆盖块首窗口，保留块内其余字节。
  void apply_delta(const ceph::bufferlist &_bl) final
  {
    // 拒绝截短或超出窗口的增量。
    assert(_bl.length() == MAX_META_LENGTH);
    // 在局部副本上合并分片，使首段可供一次连续复制。
    ceph::bufferlist bl = _bl;
    bl.rebuild();
    // 从块首恢复提交时的完整窗口。
    get_bptr().copy_in(0, MAX_META_LENGTH, bl.front().c_str());
  }

  // 从逻辑区首部解码出独立的键值表。
  meta_t get_meta() const {
    bufferlist bl;
    bl.append(get_bptr());
    meta_t ret;
    // 解码器按表自身的编码读取，尾部填充不属于键值。
    auto iter = bl.cbegin();
    decode(ret, iter);
    return ret;
  }

  // 用整张新表替换旧内容，先在块外完成编码和长度检查。
  void set_meta(const meta_t &m) {
    ceph::bufferlist bl;
    // 容量检查包含编码后的键值和长度等开销。
    encode(m, bl);
    // 超过固定增量窗口会触发断言，不能截断后写入。
    ceph_assert(bl.length() <= MAX_META_LENGTH);
    // 合并缓冲链后才能从首段连续读取全部编码。
    bl.rebuild();
    // 先清空旧窗口，避免新表较短时把旧尾部带进下次增量。
    get_bptr().zero(0, MAX_META_LENGTH);
    // 只拷贝实际编码字节，剩余前缀保持为零。
    get_bptr().copy_in(0, bl.length(), bl.front().c_str());
  }

};
// 供事务管理器持有具体类型的根元数据区。
using RootMetaBlockRef = RootMetaBlock::Ref;

} // crimson::os::seastore


#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::RootMetaBlock>
  : fmt::ostream_formatter {};
#endif
