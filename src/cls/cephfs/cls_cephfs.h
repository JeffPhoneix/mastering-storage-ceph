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

#include "include/encoding.h"
#include "cls_cephfs_types.h"

/**
 * Value class for the xattr we'll use to accumulate
 * the highest object seen for a given inode
 */
// 把扫描到的最高对象编号及其对应长度保存在同一个扩展属性中。
class ObjCeiling {
  public:
    // 文件内从零开始的对象编号，决定两条记录的先后。
    uint64_t id;
    // 该编号对应对象的实际字节数，可能小于其他对象的长度。
    uint64_t size;

    // 提供解码前的零值占位，编号零本身也是有效编号。
    ObjCeiling()
      : id(0), size(0)
    {}

    // 从同一次对象观测中取得编号和长度，避免跨对象拼接。
    ObjCeiling(uint64_t id_, uint64_t size_)
      : id(id_), size(size_)
    {}

    // 只按编号决定是否替换，重复扫描同一编号不会刷新这里的长度。
    bool operator >(ObjCeiling const &rhs) const
    {
      return id > rhs.id;
    }

    // 按版本一写入最高编号记录，供后续扫描直接从属性读回。
    void encode(ceph::buffer::list &bl) const
    {
      ENCODE_START(1, 1, bl);
      // 先写排序用的编号，再写与该编号绑定的长度。
      encode(id, bl);
      encode(size, bl);
      // 回填结构长度，使解码端能确定本条记录的边界。
      ENCODE_FINISH(bl);
    }

    // 按写入顺序恢复编号和长度，解码错误交给读属性的一方处理。
    void decode(ceph::buffer::list::const_iterator &p)
    {
      // 校验版本兼容性并取得结构边界。
      DECODE_START(1, p);
      decode(id, p);
      decode(size, p);
      // 将游标推进到结构末尾，便于累积方法检查结构外的残留数据。
      DECODE_FINISH(p);
    }
};
// 让通用比较模板能通过自由函数编解码最高编号记录。
WRITE_CLASS_ENCODER(ObjCeiling)

// 描述一次累积调用，目标零号对象由外层请求指定，参数只携带观测值和属性名。
class AccumulateArgs
{
public:
  // 从被扫描对象名解析出的文件内编号，单位是对象而非字节。
  uint64_t obj_index;
  // 被扫描对象的实际字节数，同时参与末端记录和最大长度比较。
  uint64_t obj_size;
  // 对象修改时间按秒传输，使用固定宽度以免依赖本机时间类型。
  int64_t mtime;
  // 保存最高编号和对应长度的复合属性名。
  std::string obj_xattr_name;
  // 保存所有已扫描对象中最晚修改时间的属性名。
  std::string mtime_xattr_name;
  // 保存单个对象最大字节数的属性名。
  std::string obj_size_xattr_name;

  // 客户端将一次对象统计结果与三个目标属性名复制到请求中。
  AccumulateArgs(
      uint64_t obj_index_,
      uint64_t obj_size_,
      time_t mtime_,
      const std::string &obj_xattr_name_,
      const std::string &mtime_xattr_name_,
      const std::string &obj_size_xattr_name_)
   : obj_index(obj_index_),
     obj_size(obj_size_),
     mtime(mtime_),
     obj_xattr_name(obj_xattr_name_),
     mtime_xattr_name(mtime_xattr_name_),
     obj_size_xattr_name(obj_size_xattr_name_)
  {}

  // 服务端先创建空参数，再从请求缓冲逐项填充。
  AccumulateArgs()
    : obj_index(0), obj_size(0), mtime(0)
  {}

  // 版本一的线格式先放三个属性名，再放三个数值，与成员声明顺序不同。
  void encode(ceph::buffer::list &bl) const
  {
    ENCODE_START(1, 1, bl);
    // 属性名依次指定末端记录、最新时间和最大长度的写入位置。
    encode(obj_xattr_name, bl);
    encode(mtime_xattr_name, bl);
    encode(obj_size_xattr_name, bl);
    // 观测值依次为对象编号、字节数和修改时间。
    encode(obj_index, bl);
    encode(obj_size, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按客户端的线格式还原本次比较所需的全部输入。
  void decode(ceph::buffer::list::const_iterator &bl)
  {
    DECODE_START(1, bl);
    // 先取得三项结果各自的目标属性名。
    decode(obj_xattr_name, bl);
    decode(mtime_xattr_name, bl);
    decode(obj_size_xattr_name, bl);
    // 再读取同一对象的统计值，修改时间位于末尾。
    decode(obj_index, bl);
    decode(obj_size, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
};

// 列举过滤器的专用参数，外层的类名和过滤器名由列举协议单独传递。
class InodeTagFilterArgs
{
  public:
    // 排除带有该标签的对象，空串表示不按标签排除。
    std::string scrub_tag;

  // 在过滤器名称之后追加带版本的标签参数。
  void encode(ceph::buffer::list &bl) const
  {
    ENCODE_START(1, 1, bl);
    encode(scrub_tag, bl);
    ENCODE_FINISH(bl);
  }

  // 从 PG 读取过滤器名称后留下的游标恢复标签。
  void decode(ceph::buffer::list::const_iterator &bl)
  {
    DECODE_START(1, bl);
    decode(scrub_tag, bl);
    DECODE_FINISH(bl);
  }
};

// 客户端从多个扩展属性拼装的扫描结果，供 inode 恢复阶段推断布局和文件大小。
class AccumulateResult
{
public:
  // Index of the highest-indexed object seen
  // 非条带化布局下用此编号乘以布局对象大小，得到末端对象的起始偏移。
  uint64_t ceiling_obj_index;
  // Size of the highest-index object seen
  // 末端对象实际占用的字节数，用于补足最后一段文件长度。
  uint64_t ceiling_obj_size;
  // Largest object seen
  // 扫描到的最大对象字节数，用于校验或推断布局对象大小。
  uint64_t max_obj_size;
  // Non-default object pool id seen
  // 额外数据池的编号，保留负一时扫描端使用主数据池。
  int64_t obj_pool_id;
  // Highest mtime seen
  // 所有已扫描对象中最晚的修改时间，单位为秒。
  int64_t   max_mtime;

  // 新结果以零初始化统计量，缺少可选池属性时保留默认池标记。
  AccumulateResult()
    : ceiling_obj_index(0), ceiling_obj_size(0), max_obj_size(0),
      obj_pool_id(-1), max_mtime(0)
  {}
};

