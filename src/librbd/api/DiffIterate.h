// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_DIFF_ITERATE_H
#define CEPH_LIBRBD_API_DIFF_ITERATE_H

#include "include/int_types.h"
#include "common/bit_vector.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <utility>

namespace librbd {

class ImageCtx;

namespace api {

// 对比起始快照与镜像当前选定的版本，逐段报告数据变化。
template <typename ImageCtxT = librbd::ImageCtx>
class DiffIterate {
public:
  // 回调接收镜像字节偏移、长度、数据存在标志和用户参数，负值表示中止意图。
  typedef int (*Callback)(uint64_t, size_t, int, void *);

  // 起始编号零表示从空镜像比较，整对象模式允许使用对象映射加速。
  static int diff_iterate(ImageCtxT *ictx, uint64_t from_snap_id,
                          uint64_t off, uint64_t len, bool include_parent,
                          bool whole_object,
		          int (*cb)(uint64_t, size_t, int, void *),
		          void *arg);

private:
  // 借用打开的镜像，遍历结束前须保持有效。
  ImageCtxT &m_image_ctx;
  // 非零起点必须能在镜像快照表中找到。
  uint64_t m_from_snap_id;
  // 数据区内的起始字节位置。
  uint64_t m_offset;
  // 已按当前数据区裁剪的字节数。
  uint64_t m_length;
  // 从空镜像比较时是否纳入继承的父数据。
  bool m_include_parent;
  // 允许按对象粒度报告变化，仍限于请求范围。
  bool m_whole_object;
  // 接收合并后区间的调用者函数。
  Callback m_callback;
  // 原样传回回调，父镜像递归时指向区间集合。
  void *m_callback_arg;

  // 保存本轮参数，父镜像递归可直接构造并执行子遍历。
  DiffIterate(ImageCtxT &image_ctx, uint64_t from_snap_id,
	      uint64_t off, uint64_t len,
	      bool include_parent, bool whole_object, Callback callback,
	      void *callback_arg)
    : m_image_ctx(image_ctx),
      m_from_snap_id(from_snap_id), m_offset(off),
      m_length(len), m_include_parent(include_parent),
      m_whole_object(whole_object), m_callback(callback),
      m_callback_arg(callback_arg)
  {
  }

  // 返回覆盖请求的对象编号半开区间，要求长度非零。
  std::pair<uint64_t, uint64_t> calc_object_diff_range();

  // 选择对象映射或逐段快照查询，等待已发工作结束后返回。
  int execute();
};

} // namespace api
} // namespace librbd

// 实现文件集中实例化常规镜像版本。
extern template class librbd::api::DiffIterate<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_DIFF_ITERATE_H
