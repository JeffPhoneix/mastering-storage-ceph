// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_CLONE_REQUEST_H
#define CEPH_LIBRBD_IMAGE_CLONE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "common/config_fwd.h"
#include "librbd/internal.h"
#include "include/rbd/librbd.hpp"

class Context;

using librados::IoCtx;

namespace librbd {

namespace asio { struct ContextWQ; }

namespace image {

// 协调父快照校验、子镜像创建和双向登记，最终通知后自行释放。
template <typename ImageCtxT = ImageCtx>
class CloneRequest {
public:
  // 工厂只分配请求，调用方须维持配置、两端池上下文和队列至完成。
  static CloneRequest *create(
      ConfigProxy& config, IoCtx& parent_io_ctx,
      const std::string& parent_image_id,
      const std::string& parent_snap_name,
      const cls::rbd::SnapshotNamespace& parent_snap_namespace,
      uint64_t parent_snap_id,
      IoCtx &c_ioctx, const std::string &c_name,
      const std::string &c_id, ImageOptions c_options,
      cls::rbd::MirrorImageMode mirror_image_mode,
      const std::string &non_primary_global_image_id,
      const std::string &primary_mirror_uuid,
      asio::ContextWQ *op_work_queue, Context *on_finish) {
    return new CloneRequest(config, parent_io_ctx, parent_image_id,
                            parent_snap_name, parent_snap_namespace,
                            parent_snap_id, c_ioctx, c_name, c_id, c_options,
                            mirror_image_mode, non_primary_global_image_id,
                            primary_mirror_uuid, op_work_queue, on_finish);
  }

  // 父快照按名称与命名空间或按编号指定，两种方式互斥。
  CloneRequest(ConfigProxy& config, IoCtx& parent_io_ctx,
               const std::string& parent_image_id,
               const std::string& parent_snap_name,
               const cls::rbd::SnapshotNamespace& parent_snap_namespace,
               uint64_t parent_snap_id,
               IoCtx &c_ioctx, const std::string &c_name,
               const std::string &c_id, ImageOptions c_options,
               cls::rbd::MirrorImageMode mirror_image_mode,
               const std::string &non_primary_global_image_id,
               const std::string &primary_mirror_uuid,
               asio::ContextWQ *op_work_queue, Context *on_finish);

  // 启动一次克隆，本地校验失败也会调用完成回调。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN PARENT
   *    |
   *    v
   * VALIDATE CHILD                    <finish>
   *    |                                 ^
   *    v                                 |
   * CREATE CHILD * * * * * * * * * > CLOSE PARENT
   *    |                                 ^
   *    v                                 |
   * OPEN CHILD * * * * * * * * * * > REMOVE CHILD
   *    |                                 ^
   *    v                                 |
   * ATTACH PARENT  * * * * * * * * > CLOSE CHILD
   *    |                               ^
   *    v                               *
   * ATTACH CHILD * * * * * * * * * * * *
   *    |                               *
   *    v                               *
   * COPY META DATA * * * * * * * * * * ^
   *    |                               *
   *    v (skip if not needed)          *
   * GET MIRROR MODE  * * * * * * * * * ^
   *    |                               *
   *    v (skip if not needed)          *
   * SET MIRROR ENABLED * * * * * * * * *
   *    |
   *    v
   * CLOSE CHILD
   *    |
   *    v
   * CLOSE PARENT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用已应用目标池覆盖项的配置，供协议选择和创建共用。
  ConfigProxy& m_config;
  // 父端池及其命名空间决定快照所在位置。
  IoCtx &m_parent_io_ctx;
  // 源镜像按稳定编号打开，不依赖当前名称。
  std::string m_parent_image_id;
  // 名称为空表示调用方已给出有效编号。
  std::string m_parent_snap_name;
  // 按名称查找时用于区分同名的不同类型快照。
  cls::rbd::SnapshotNamespace m_parent_snap_namespace;
  // 初值可为无快照哨兵，打开成功后保存实际编号。
  uint64_t m_parent_snap_id;
  // 只读父上下文由状态机在打开失败或关闭时释放。
  ImageCtxT *m_parent_image_ctx;

  // 目标端上下文用于探测旧头、创建和失败回收。
  IoCtx &m_ioctx;
  // 子镜像名称用于目录登记和可写打开。
  std::string m_name;
  // 调用者选定的子编号也用于失败后的定向移除。
  std::string m_id;
  // 保存创建选项，后续补入继承的布局和特性。
  ImageOptions m_opts;
  // 打开父端后组合出的完整引用，供写入子头。
  cls::rbd::ParentImageSpec m_pspec;
  // 子端可写上下文仅在打开成功到关闭期间可用。
  ImageCtxT *m_imctx;
  // 池策略对象缺失时按未启用复制处理。
  cls::rbd::MirrorMode m_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 单镜像复制模式可由显式选项或池级策略决定。
  cls::rbd::MirrorImageMode m_mirror_image_mode;
  // 非空表示正在创建已有全局编号的非主副本。
  const std::string m_non_primary_global_image_id;
  // 标识主端镜像站点，交给创建请求初始化日志。
  const std::string m_primary_mirror_uuid;
  // 内部移除使用空进度接收器，寿命覆盖整个回滚。
  NoOpProgressContext m_no_op;
  // 借给创建和移除子请求调度异步工作。
  asio::ContextWQ *m_op_work_queue;
  // 最终结果接收者，完成后请求自行销毁。
  Context *m_on_finish;

  // 目标端提供本次请求的日志上下文。
  CephContext *m_cct;
  // 克隆关系默认使用二代协议，与镜像自身格式分开选择。
  uint64_t m_clone_format = 2;
  // 仅未显式指定特性集合时从父端取值。
  bool m_use_p_features;
  // 校验后的子端基础特性，创建阶段还会应用增删选项。
  uint64_t m_features;
  // 串行复用的旧头探测与池策略读取缓冲区。
  bufferlist m_out_bl;
  // 父快照的字节数，同时作为子容量和初始重叠长度。
  uint64_t m_size;
  // 零表示尚无错误，跨关闭和移除回调保留失败原因。
  int m_r_saved = 0;

  // 拒绝不支持的格式、特性和跨命名空间组合。
  void validate_options();

  // 打开选定快照并跳过祖先链。
  void open_parent();
  // 把按名称打开的结果转换为固定父引用。
  void handle_open_parent(int r);

  // 取得快照容量并核对分层与保护条件。
  void validate_parent();

  // 检查子端特性并探测同名旧镜像。
  void validate_child();
  // 仅旧头缺失时转入创建。
  void handle_validate_child(int r);

  // 继承缺省布局并延迟启用镜像复制。
  void create_child();
  // 创建成功后继续打开，编号冲突单独返回。
  void handle_create_child(int r);

  // 获取写入父引用所需的子端上下文。
  void open_child();
  // 打开失败时绕过关闭直接尝试移除。
  void handle_open_child(int r);

  // 在子头记录父快照及共享范围。
  void attach_parent();
  // 父引用成功后才登记反向关系。
  void handle_attach_parent(int r);

  // 选择对应协议登记子镜像。
  void attach_child();
  // 登记完成后才能开始复制元数据。
  void handle_attach_child(int r);

  // 从父端复制镜像键值元数据。
  void copy_metadata();
  // 复制失败时经关闭路径回收子镜像。
  void handle_copy_metadata(int r);

  // 优先处理显式复制要求，再按需查询池策略。
  void get_mirror_mode();
  // 解码策略并决定是否自动启用日志复制。
  void handle_get_mirror_mode(int r);

  // 以新建镜像的干净状态启用复制。
  void enable_mirror();
  // 保存启用错误并结束子端操作。
  void handle_enable_mirror(int r);

  // 关闭已打开的子上下文。
  void close_child();
  // 合并关闭结果，决定保留或删除新镜像。
  void handle_close_child(int r);

  // 按名称和编号尝试撤销失败的克隆。
  void remove_child();
  // 保留原错误并继续关闭父端。
  void handle_remove_child(int r);

  // 释放本次打开的父快照。
  void close_parent();
  // 仅在此前无错时回传父端关闭错误。
  void handle_close_parent(int r);

  // 向调用者交付一次结果并销毁请求。
  void complete(int r);
};

} //namespace image
} //namespace librbd

extern template class librbd::image::CloneRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_CLONE_REQUEST_H
