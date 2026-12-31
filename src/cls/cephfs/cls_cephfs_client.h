// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdint>
#include <string>

#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "mds/mdstypes.h"
#include "cls_cephfs.h"
#include "cls_cephfs_types.h"

// 读取零号对象的父目录属性时由调用方提供回溯信息的存储空间。
struct inode_backtrace_t;
// 累积请求的编码结构由客户端与对象类共享。
class AccumulateArgs;

// 封装 CephFS 扫描阶段对零号对象的汇总、读回、清理和列举筛选。
class ClsCephFSClient
{
  public:
  // 向指定池的零号对象同步累积编号、字节数和秒级修改时间，来源池为负一时不写池号。
  static int accumulate_inode_metadata(
      librados::IoCtx &ctx,
      inodeno_t inode_no,
      const uint64_t obj_index,
      const uint64_t obj_size,
      const int64_t obj_pool_id,
      const time_t mtime);

  // 读取汇总和可选元数据，调用方应提供有效且已初始化的输出，失败时可能已有部分字段被写入。
  static int fetch_inode_accumulate_result(
      librados::IoCtx &ctx,
      const std::string &oid,
      inode_backtrace_t *backtrace,
      file_layout_t *layout,
      std::string *symlink,
      AccumulateResult *result);

  // 从指定对象删除四个扫描属性，保留对象本身和原有的文件元数据。
  static int delete_inode_accumulate_result(
      librados::IoCtx &ctx,
      const std::string &oid);

  // 向输出缓冲追加列举条件，空标签只筛零号对象，非空标签还会排除同标签对象。
  static void build_tag_filter(
      const std::string &scrub_tag,
      ceph::buffer::list *out_bl);
};
