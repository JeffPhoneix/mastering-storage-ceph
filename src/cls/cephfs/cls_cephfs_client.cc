// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "cls_cephfs_client.h"

#include "include/buffer.h"
#include "include/object.h" // for object_t
#include "include/rados/librados.hpp"
#include "mds/CInode.h"

using ceph::bufferlist;
using ceph::decode;

using namespace cls::cephfs;

// 零号对象上的复合属性同时保存最高编号和那个对象的实际长度。
#define XATTR_CEILING "scan_ceiling"
// 独立保存所有对象中最晚的修改时间。
#define XATTR_MAX_MTIME "scan_max_mtime"
// 独立保存最大对象长度，供恢复时估计布局。
#define XATTR_MAX_SIZE "scan_max_size"
// 额外数据池编号由普通属性写操作维护，不参与类方法的大小比较。
#define XATTR_POOL_ID "scan_pool_id"

// 把当前数据对象的一次统计结果同步汇入主数据池中同一文件的零号对象。
int ClsCephFSClient::accumulate_inode_metadata(
  librados::IoCtx &ctx,
  inodeno_t inode_no,
  const uint64_t obj_index,
  const uint64_t obj_size,
  const int64_t obj_pool_id,
  const time_t mtime)
{
  // 将对象编号、字节数、秒级修改时间与服务端要更新的三个属性名一起传递。
  AccumulateArgs args(
      obj_index,
      obj_size,
      mtime,
      XATTR_CEILING,
      XATTR_MAX_MTIME,
      XATTR_MAX_SIZE);

  // Generate 0th object name, where we will accumulate sizes/mtimes
  // 用 inode 编号和零分片生成统一的汇总位置，即使观测来自其他池也写到这里。
  object_t zeroth_object = InodeStore::get_object_name(inode_no, frag_t(), "");

  // Construct a librados operation invoking our class method
  // 将类调用与可选的池号写入组合成同一个对象写请求。
  librados::ObjectWriteOperation op;
  bufferlist inbl;
  // 按服务端识别的版本和字段顺序编码输入。
  args.encode(inbl);
  // 这里只向操作追加类调用，汇总值留在属性中，无需接收方法输出。
  op.exec(method::accumulate_inode_metadata, inbl);

  // 主池对象传入负一，此时保留先前记录的额外池号。
  if (obj_pool_id != -1) {
    bufferlist bl;
    // 池号按有符号整数编码，与读取端的字段类型一致。
    encode(obj_pool_id, bl);
    // 直接覆盖池号，不要求它来自编号最高或长度最大的对象。
    op.setxattr(XATTR_POOL_ID, bl);
  }

  // Execute op
  // 通过传入的池上下文同步提交整个请求，向扫描端返回操作状态。
  return ctx.operate(zeroth_object.name, &op);
}

// 清除扫描阶段写入的临时属性，供后续扫描重新累积。
int ClsCephFSClient::delete_inode_accumulate_result(
    librados::IoCtx &ctx,
    const std::string &oid)
{
  librados::ObjectWriteOperation op;

  // Remove xattrs from object
  //
  // 将末端记录、最大字节数和最新时间的删除放入同一写请求。
  op.rmxattr(XATTR_CEILING);
  op.rmxattr(XATTR_MAX_SIZE);
  op.rmxattr(XATTR_MAX_MTIME);
  // 仅扫描主池时可能从未写过池号，最后单独安排这项删除。
  op.rmxattr(XATTR_POOL_ID);
  // 允许失败的标志只作用于紧邻的池号删除，不会覆盖前三项。
  op.set_op_flags2(librados::OP_FAILOK);

  // 同步执行清理并返回整体状态，调用方仍可据此报告失败。
  return (ctx.operate(oid, &op));
}

// 一次读取零号对象上的扫描结果和恢复 inode 所需的可选元数据。
int ClsCephFSClient::fetch_inode_accumulate_result(
  librados::IoCtx &ctx,
  const std::string &oid,
  inode_backtrace_t *backtrace,
  file_layout_t *layout,
  std::string *symlink,
  AccumulateResult *result)
{
  // 调用方提供输出存储，布局和链接目标在对应属性非空时也会被解引用。
  ceph_assert(backtrace != NULL);
  ceph_assert(result != NULL);

  // 每项读取分别接收内容和状态，统一等复合读完成后再解码。
  librados::ObjectReadOperation op;

  int scan_ceiling_r = 0;
  bufferlist scan_ceiling_bl;
  // 最高编号及其长度必须成对取得，读取失败会中止后续子操作。
  op.getxattr(XATTR_CEILING, &scan_ceiling_bl, &scan_ceiling_r);

  int scan_max_size_r = 0;
  bufferlist scan_max_size_bl;
  // 最大字节数是独立的必读项，不能从末端记录推导。
  op.getxattr(XATTR_MAX_SIZE, &scan_max_size_bl, &scan_max_size_r);

  int scan_max_mtime_r = 0;
  bufferlist scan_max_mtime_bl;
  // 读取恢复文件时间所需的最后一项必读属性。
  op.getxattr(XATTR_MAX_MTIME, &scan_max_mtime_bl, &scan_max_mtime_r);

  int scan_pool_id_r = 0;
  bufferlist scan_pool_id_bl;
  // 只有扫描到额外数据池时客户端才会附写池号。
  op.getxattr(XATTR_POOL_ID, &scan_pool_id_bl, &scan_pool_id_r);
  // 容许缺少池号，后续仍可读取原有的文件元数据。
  op.set_op_flags2(librados::OP_FAILOK);

  int parent_r = 0;
  bufferlist parent_bl;
  // 从父目录属性恢复 inode 到祖先目录的回溯路径。
  op.getxattr("parent", &parent_bl, &parent_r);
  // 允许没有回溯信息，扫描端可根据祖先列表是否为空另作处理。
  op.set_op_flags2(librados::OP_FAILOK);

  int layout_r = 0;
  bufferlist layout_bl;
  // 优先取回文件原有布局，供扫描端核对推断结果。
  op.getxattr("layout", &layout_bl, &layout_r);
  // 布局缺失时允许沿用调用方预设的布局。
  op.set_op_flags2(librados::OP_FAILOK);

  int symlink_r = 0;
  bufferlist symlink_bl;
  // 尝试取得符号链接保存的目标路径。
  op.getxattr("symlink", &symlink_bl, &symlink_r);
  // 普通文件可以没有链接目标，不能因此使整次读取失败。
  op.set_op_flags2(librados::OP_FAILOK);

  bufferlist op_bl;
  // 同步执行已排好的各项读取，内容分别写入各自的缓冲。
  int r = ctx.operate(oid, &op, &op_bl);
  // 整体读取失败时直接返回底层错误，不把缺失的必读项当作零值。
  if (r < 0) {
    return r;
  }

  // Load scan_ceiling
  try {
    auto scan_ceiling_bl_iter = scan_ceiling_bl.cbegin();
    ObjCeiling ceiling;
    // 先将复合记录解到局部变量，成功后再向调用方交付成对的编号和长度。
    ceiling.decode(scan_ceiling_bl_iter);
    result->ceiling_obj_index = ceiling.id;
    result->ceiling_obj_size = ceiling.size;
  } catch (const ceph::buffer::error &err) {
    //dout(4) << "Invalid ceiling attr on '" << oid << "'" << dendl;
    // 末端记录无法解析时停止恢复，不能据此计算文件大小。
    return -EINVAL;
  }

  // Load scan_max_size
  try {
    auto scan_max_size_bl_iter = scan_max_size_bl.cbegin();
    // 读取所有对象的最大字节数，可能大于刚读出的末端长度。
    decode(result->max_obj_size, scan_max_size_bl_iter);
  } catch (const ceph::buffer::error &err) {
    //dout(4) << "Invalid size attr on '" << oid << "'" << dendl;
    // 此时末端记录已填入，返回错误不会撤销此前的输出。
    return -EINVAL;
  }

  // Load scan_pool_id
  // 按实际返回的内容决定是否解码，空缓冲不会重置调用方已有的池号。
  if (scan_pool_id_bl.length()) {
    try {
      auto scan_pool_id_bl_iter = scan_pool_id_bl.cbegin();
      // 取回额外数据池编号，扫描端可据此打开对应池读取布局。
      decode(result->obj_pool_id, scan_pool_id_bl_iter);
    } catch (const ceph::buffer::error &err) {
      //dout(4) << "Invalid pool_id attr on '" << oid << "'" << dendl;
      // 非空池号无法解码时报告参数错误，避免按默认池继续恢复。
      return -EINVAL;
    }
  }

  // Load scan_max_mtime
  try {
    auto scan_max_mtime_bl_iter = scan_max_mtime_bl.cbegin();
    // 恢复文件修改时间时采用所有对象中最晚的秒值。
    decode(result->max_mtime, scan_max_mtime_bl_iter);
  } catch (const ceph::buffer::error &err) {
    //dout(4) << "Invalid mtime attr on '" << oid << "'" << dendl;
    // 时间编码无效时，先前填入的长度和池号仍留在结果中。
    return -EINVAL;
  }

  // Deserialize backtrace
  // 没有父目录内容时保持调用方的回溯结构不变。
  if (parent_bl.length()) {
    try {
      auto q = parent_bl.cbegin();
      // 把已有的祖先链交给扫描端定位待恢复的目录项。
      backtrace->decode(q);
    } catch (ceph::buffer::error &e) {
      //dout(4) << "Corrupt backtrace on '" << oid << "': " << e << dendl;
      // 允许缺少回溯属性，但已返回的回溯内容损坏会使整个读取失败。
      return -EINVAL;
    }
  }

  // Deserialize layout
  // 仅在有布局内容时才尝试覆盖调用方提供的默认布局。
  if (layout_bl.length()) {
    try {
      auto q = layout_bl.cbegin();
      // 解出原布局的条带和对象大小等信息，供后续估算文件长度。
      decode(*layout, q);
    } catch (ceph::buffer::error &e) {
      // 布局内容损坏时返回错误，不在这里猜测替代布局。
      return -EINVAL;
    }
  }

  // Deserialize symlink
  // 缺少链接属性时保留调用方原有的目标字符串。
  if (symlink_bl.length()) {
    try {
      auto q = symlink_bl.cbegin();
      // 按字符串编码提取符号链接目标。
      decode(*symlink, q);
    } catch (ceph::buffer::error &e) {
      // 链接目标解码失败也会使此前读出的整组结果不可当作成功使用。
      return -EINVAL;
    }
  }

  // 必读项和所有非空可选项都已解码，扫描端可以开始恢复 inode。
  return 0;
}

// 为对象列举构造过滤器描述，实际筛选在接收列举请求的 PG 上执行。
void ClsCephFSClient::build_tag_filter(
          const std::string &scrub_tag,
          bufferlist *out_bl)
{
  // 调用方持有输出缓冲，下面两段编码会依次追加到其末尾。
  ceph_assert(out_bl != NULL);

  // Leading part of bl is un-versioned string naming the filter
  // PG 先解出这个名称，按点号拆分类名与工厂名。
  encode(std::string("cephfs.inode_tag"), *out_bl);

  // Filter-specific part of the bl: in our case this is a versioned structure
  InodeTagFilterArgs args;
  // 空标签保留所有名称匹配的候选，非空标签指定要跳过的巡检批次。
  args.scrub_tag = scrub_tag;
  // 紧接名称写入版本化参数，供过滤器初始化时从同一游标继续读取。
  args.encode(*out_bl);
}
