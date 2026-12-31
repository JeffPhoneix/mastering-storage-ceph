// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_GROUP_H
#define CEPH_LIBRBD_API_GROUP_H

#include "include/rbd/librbd.hpp"
#include "include/rados/librados_fwd.hpp"
#include <string>
#include <vector>

namespace librbd {

// 前置声明供组接口指定默认镜像上下文，具体实现放在源文件。
struct ImageCtx;

namespace api {

// 组接口协调组目录、组头与各成员镜像，调用返回前汇总各阶段结果。
template <typename ImageCtxT = librbd::ImageCtx>
struct Group {

  // 以指定名称登记组并排他创建组头，建头失败时尝试撤销登记。
  static int create(librados::IoCtx& io_ctx, const char *group_name);
  // 依次清理组快照、成员关联、组头和目录项，中途失败可能已完成部分删除。
  static int remove(librados::IoCtx& io_ctx, const char *group_name);
  // 将当前池和命名空间中的组名按页追加到输出，目录不存在按空目录处理。
  static int list(librados::IoCtx& io_ctx, std::vector<std::string> *names);
  // 按当前组名查询稳定的组标识，改名不改变该标识。
  static int get_id(librados::IoCtx& io_ctx, const char *group_name,
                    std::string *group_id);
  // 在同一组目录内更名，保留原组头和镜像侧引用。
  static int rename(librados::IoCtx& io_ctx, const char *src_group_name,
                    const char *dest_group_name);

  // 允许跨池添加同一命名空间的镜像，成功时两端引用均已写入。
  static int image_add(librados::IoCtx& group_ioctx, const char *group_name,
		       librados::IoCtx& image_ioctx, const char *image_name);
  // 按名称解析组和镜像后解除关联，要求双方命名空间相同。
  static int image_remove(librados::IoCtx& group_ioctx, const char *group_name,
		          librados::IoCtx& image_ioctx, const char *image_name);
  // 已知镜像标识时无需查镜像目录，调用方需提供对应的镜像池上下文。
  static int image_remove_by_id(librados::IoCtx& group_ioctx,
                                const char *group_name,
                                librados::IoCtx& image_ioctx,
                                const char *image_id);
  // 追加成员当前名称、池号和挂接状态，包含未完成的关联。
  static int image_list(librados::IoCtx& group_ioctx, const char *group_name,
		        std::vector<group_image_info_t> *images);

  // 从打开的镜像反查所属组，未入组时成功返回无效池号和空名称。
  static int image_get_group(ImageCtxT *ictx, group_info_t *group_info);

  // 按标志选择静默策略，成员快照号齐全并写回组头后才算创建完成。
  static int snap_create(librados::IoCtx& group_ioctx,
                         const char *group_name, const char *snap_name,
                         uint32_t flags);
  // 允许按名称清理未完成的组快照，成员快照已缺失时仍可继续。
  static int snap_remove(librados::IoCtx& group_ioctx,
                         const char *group_name, const char *snap_name);
  // 只改组快照的对外名称，保留成员快照的内部名称和标识。
  static int snap_rename(librados::IoCtx& group_ioctx, const char *group_name,
                         const char *old_snap_name, const char *new_snap_name);
  // 可尝试按创建顺序列出快照，严格模式要求排序成功，转换完毕后替换输出。
  static int snap_list(librados::IoCtx& group_ioctx, const char *group_name,
                       bool try_to_sort, bool fail_if_not_sorted,
                       std::vector<group_snap_info2_t> *snaps);
  // 查询指定组快照及成员明细，成员镜像名从各自池的当前目录解析。
  static int snap_get_info(librados::IoCtx& group_ioctx,
                           const char *group_name, const char *snap_name,
                           group_snap_info2_t* group_snap);
  // 仅对完整且成员匹配的快照执行回滚，各镜像共用进度接收者，可能部分成功。
  static int snap_rollback(librados::IoCtx& group_ioctx,
                           const char *group_name, const char *snap_name,
                           ProgressContext& pctx);

};

} // namespace api
} // namespace librbd

// 默认实例由实现文件统一生成，引用此头文件的编译单元直接使用该实例。
extern template class librbd::api::Group<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_GROUP_H
