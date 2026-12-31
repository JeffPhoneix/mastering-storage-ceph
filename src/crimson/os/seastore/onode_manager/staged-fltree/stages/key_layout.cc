// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "key_layout.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_mutable.h"

namespace crimson::os::seastore::onode {

// 在节点内逆向编码普通字符串，返回时游标指向首字节。
void string_key_view_t::append_str(
    NodeExtentMutable& mut, std::string_view str, char*& p_append)
{
  // 截窄为长度字段前排除两个保留标记。
  assert(is_valid_size(str.length()));
  // 先从右端为长度留位，读取方从这里反向解析。
  p_append -= sizeof(string_size_t);
  string_size_t len = str.length();
  // 写入实际字节数，空串也保留长度字段。
  mut.copy_in_absolute(p_append, len);
  // 按原始长度退到正文起点，无需存储结尾空字符。
  p_append -= len;
  // 通过可写节点复制正文，允许内容中含零字节。
  mut.copy_in_absolute(p_append, str.data(), len);
}

// 边界键只写一个标记，命名空间和对象名共用它。
void string_key_view_t::append_dedup(
    NodeExtentMutable& mut, const Type& dedup_type, char*& p_append)
{
  // 两种边界占用相同的长度字段宽度。
  p_append -= sizeof(string_size_t);
  // 下界按专用保留值编码，与零长度的普通串区分。
  if (dedup_type == Type::MIN) {
    mut.copy_in_absolute(p_append, MARKER_MIN);
  // 上界使用另一个保留值，比较时排在普通串之后。
  } else if (dedup_type == Type::MAX) {
    mut.copy_in_absolute(p_append, MARKER_MAX);
  } else {
    // 普通字符串必须走带正文的写入路径，误用直接终止。
    ceph_abort_msg("impossible path");
  }
}

}
