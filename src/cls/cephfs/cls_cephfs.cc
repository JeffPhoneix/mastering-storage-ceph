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


#include <string>
#include <errno.h>

#include "objclass/objclass.h"
#include "osd/osd_types.h"

#include "cls_cephfs.h"

// 导出 cephfs 对象类的版本和名称，供 OSD 加载时识别。
CLS_VER(1,0)
CLS_NAME(cephfs)

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

std::ostream &operator<<(std::ostream &out, const ObjCeiling &in)
{
  out << "id: " << in.id << " size: " << in.size;
  return out;
}


/**
 * Set a named xattr to a given value, if and only if the xattr
 * is not already set to a greater value.
 *
 * If the xattr is missing, then it is set to the input integer.
 *
 * @param xattr_name: name of xattr to compare against and set
 * @param input_val: candidate new value, of encode()'able type
 * @returns 0 on success (irrespective of whether our new value
 *          was used) else an error code
 */
// 按属性类型比较本次扫描值与零号对象上的记录，缺失或编码损坏时用本次值重建。
template <typename A>
static int set_if_greater(cls_method_context_t hctx,
    const std::string &xattr_name, const A input_val)
{
  bufferlist existing_val_bl;

  // 只有确认需要更新时才向当前对象事务追加写操作。
  bool set_val = false;
  // 沿调用方的操作上下文读取同一对象，读取失败时输出缓冲仍为空。
  int r = cls_cxx_getxattr(hctx, xattr_name.c_str(), &existing_val_bl);
  // 空缓冲也触发写入，因此即使读错误不是对象不存在，也可能继续尝试写属性。
  if (r == -ENOENT || existing_val_bl.length() == 0) {
    set_val = true;
  // 仅在成功读到非空内容时才有旧值可比较。
  } else if (r >= 0) {
    auto existing_p = existing_val_bl.cbegin();
    try {
      A existing_val;
      // 用候选值的类型解码旧记录，避免把整数和复合记录按字节排序。
      decode(existing_val, existing_p);
      // 解码后若属性还有多余字节，就放弃这个比较基准。
      if (!existing_p.end()) {
        // Trailing junk?  Consider it invalid and overwrite
        set_val = true;
      } else {
        // Valid existing value, do comparison
        // 严格大于才更新，最高对象编号相同时即使长度改变也保留原记录。
        set_val = input_val > existing_val;
      }
    // 旧值截断等解码异常只使该属性失效，允许本次扫描修复它。
    } catch (const ceph::buffer::error &err) {
      // Corrupt or empty existing value, overwrite it
      set_val = true;
    }
  } else {
    // 只有非空缓冲伴随其他负返回码时才会从这里传回读错误。
    return r;
  }

  // Conditionally set the new xattr
  // 跳过未变化的属性，减少本轮累积产生的写操作。
  if (set_val) {
    bufferlist set_bl;
    // 按读回端约定编码整个候选值，最高编号与对应长度一起写入。
    encode(input_val, set_bl);
    // 将设置属性的结果交回外层方法，事务由外层对象请求统一提交。
    return cls_cxx_setxattr(hctx, xattr_name.c_str(), &set_bl);
  } else {
    // 保留有效旧值也算本次比较成功。
    return 0;
  }
}

// 将一个数据对象的观测值合入零号对象的三个属性，方法本身只返回状态码。
static int accumulate_inode_metadata(cls_method_context_t hctx,
    bufferlist *in, bufferlist *out)
{
  // 类方法分派会提供输入和输出缓冲，本方法不向输出缓冲写入汇总值。
  ceph_assert(in != NULL);
  ceph_assert(out != NULL);

  int r = 0;

  // Decode `in`
  auto q = in->cbegin();
  AccumulateArgs args;
  try {
    // 先完整解析属性名和观测值，再开始修改当前对象。
    args.decode(q);
  } catch (const ceph::buffer::error &err) {
    // 请求编码无效时尚未向事务追加任何属性写入。
    return -EINVAL;
  }

  // 把编号和字节数配成一条记录，供后续推算文件末端。
  ObjCeiling ceiling(args.obj_index, args.obj_size);
  // 先按对象编号选出末端对象，不能用最大的对象长度替代它的长度。
  r = set_if_greater(hctx, args.obj_xattr_name, ceiling);
  // 首项失败就结束类调用，不再尝试更新时间和最大长度。
  if (r < 0) {
    return r;
  }

  // 所有对象都参与修改时间比较，编号较小的对象也可能最近才写过。
  r = set_if_greater(hctx, args.mtime_xattr_name, args.mtime);
  // 将错误交给外层写请求，前面追加的修改尚未独立提交。
  if (r < 0) {
    return r;
  }

  // 单独记录最大字节数，供扫描端推断布局中的对象大小。
  r = set_if_greater(hctx, args.obj_size_xattr_name, args.obj_size);
  // 最后一项失败也要使整个累积方法返回失败。
  if (r < 0) {
    return r;
  }

  // 三个比较均已完成，调用方需另行读取属性取得结果。
  return 0;
}

// I want to select objects that have a name ending 00000000
// and an xattr (scrub_tag) not equal to a specific value.
// This is so special case that we can't really pretend it's
// generic, so just fess up and call this the cephfs filter.
// 在 PG 列举时筛出零号对象候选，并按需排除已带指定巡检标签的对象。
class PGLSCephFSFilter : public PGLSFilter {
protected:
  // 保存本次列举要排除的标签，空串表示只检查对象名。
  std::string scrub_tag;
public:
  // 通用列举代码已消费过滤器名称，从当前游标开始读取专用参数。
  int init(bufferlist::const_iterator& params) override {
    try {
      InodeTagFilterArgs args;
      // 按客户端写入的版本结构解码，参数损坏时不能退化为无条件列举。
      args.decode(params);
      // 复制标签以便同一过滤器在逐对象判断时复用。
      scrub_tag = args.scrub_tag;
    } catch (ceph::buffer::error &e) {
      // 让 PG 在开始筛选对象前拒绝无效的过滤请求。
      return -EINVAL;
    }

    // 没有排除标签时，清空基类属性名即可让 PG 跳过属性读取。
    if (scrub_tag.empty()) {
      xattr = "";
    } else {
      // PG 直接从后端取属性，需要使用带内部下划线前缀的名称。
      xattr = "_scrub_tag";
    }

    // 初始化成功后，PG 可用同一组条件检查本次列举的各个对象。
    return 0;
  }

  // 实例由 PG 持有的智能指针释放，无需另行清理标签。
  ~PGLSCephFSFilter() override {}
  // 缺少属性时仍让对象进入名称判断，其他后端读取错误由 PG 先行排除。
  bool reject_empty_xattr() const override { return false; }
  // 返回真表示保留该对象，属性内容由 PG 按初始化时选定的名称提供。
  bool filter(const hobject_t& obj,
              const bufferlist& xattr_data) const override;
};

// 先检查固定后缀，再排除能解码出相同标签的候选对象。
bool PGLSCephFSFilter::filter(const hobject_t &obj,
                              const bufferlist& xattr_data) const
{
  // CephFS 零号对象名以点号和八个零结尾。
  const std::string need_ending = ".00000000";
  const std::string &obj_name = obj.oid.name;

  // 名称过短不可能匹配，提前返回也避免无符号减法下溢。
  if (obj_name.length() < need_ending.length()) {
    return false;
  }

  // 仅比较末尾这一段，前缀能否解析为 inode 编号仍由扫描端检查。
  const bool match = obj_name.compare (obj_name.length() - need_ending.length(), need_ending.length(), need_ending) == 0;
  // 非零号对象不参与此阶段的 inode 恢复。
  if (!match) {
    return false;
  }

  // 只有指定了标签且读到非空内容时，才有可能确认对象已经处理过。
  if (!scrub_tag.empty() && xattr_data.length() > 0) {
    std::string tag_ondisk;
    auto q = xattr_data.cbegin();
    try {
      // 按 Ceph 字符串编码读取标签，不能直接把属性缓冲当作裸文本。
      decode(tag_ondisk, q);
      // 标签相同才从本次列举结果中剔除。
      if (tag_ondisk == scrub_tag)
	return false;
    // 标签损坏无法证明对象已处理，保留候选让扫描端继续检查。
    } catch (const ceph::buffer::error &err) {
    }
  }

  // 名称匹配且未确认标签相同的对象进入结果集。
  return true;
}

// 为每次创建过滤器的请求分配独立状态，所有权交给 PG。
PGLSFilter *inode_tag_filter()
{
  return new PGLSCephFSFilter();
}

/**
 * initialize class
 *
 * We do two things here: we register the new class, and then register
 * all of the class's methods.
 */
// 加载对象类时分别注册对象写方法和列举过滤器工厂。
CLS_INIT(cephfs)
{
  // this log message, at level 0, will always appear in the ceph-osd
  // log file.
  CLS_LOG(0, "loading cephfs");

  // 类句柄标识两个注册入口共同所属的 cephfs 类。
  cls_handle_t h_class;
  // 接收注册器返回的方法句柄。
  cls_method_handle_t h_accumulate_inode_metadata;

  using namespace ::cls::cephfs;
  // 用客户端共享的类名建立分派入口。
  cls_register(ClassId::name, &h_class);

  // 将类型化方法描述绑定到刚注册的类句柄。
  ClassRegistrar<ClassId> cls(h_class);

  // 注册读写方法，允许同一次调用先取旧属性再写入候选值。
  cls.register_cxx_method(method::accumulate_inode_metadata,
                          accumulate_inode_metadata, &h_accumulate_inode_metadata);

  // A PGLS filter
  // 列举请求按点号拆开 cephfs.inode_tag 后，用后半段查找此工厂。
  cls_register_cxx_filter(h_class, "inode_tag", inode_tag_filter);
}

