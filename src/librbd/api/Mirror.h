// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_API_MIRROR_H
#define LIBRBD_API_MIRROR_H

#include "include/rbd/librbd.hpp"
#include <map>
#include <string>
#include <vector>

// 异步接口通过此回调交还最终结果。
struct Context;

namespace librbd {

// 默认操作已打开的块设备镜像。
struct ImageCtx;
// 按镜像 ID 查询时由调用方提供后续异步工作的队列。
namespace asio { struct ContextWQ; }

namespace api {

// 汇集站点、池与单镜像的复制配置和状态接口，实际重放由后台服务执行。
template <typename ImageCtxT = librbd::ImageCtx>
struct Mirror {
  // 对端连接属性按名称保存字符串值，包括监视器地址和认证密钥。
  typedef std::map<std::string, std::string> Attributes;
  // 以本地镜像 ID 索引各站点的状态，跨站点全局 ID 存在记录内。
  typedef std::map<std::string, mirror_image_global_status_t>
    IdToMirrorImageGlobalStatus;
  // 每个状态对应归入该状态的镜像数量。
  typedef std::map<mirror_image_status_state_t, int> MirrorImageStatusStates;

  // 读取集群站点名，未配置时使用集群 FSID。
  static int site_name_get(librados::Rados& rados, std::string* name);
  // 写入集群级站点名，空串清除显式配置。
  static int site_name_set(librados::Rados& rados, const std::string& name);

  // 查询当前命名空间采用的镜像管理策略。
  static int mode_get(librados::IoCtx& io_ctx, rbd_mirror_mode_t *mirror_mode);
  // 切换策略可能逐个启停镜像，中途失败时已完成的修改会保留。
  static int mode_set(librados::IoCtx& io_ctx, rbd_mirror_mode_t mirror_mode);

  // 未设置映射或服务端不支持查询时返回本地命名空间名。
  static int remote_namespace_get(librados::IoCtx& io_ctx,
                                  std::string* remote_namespace);
  // 为当前命名空间设置复制所用的远端命名空间。
  static int remote_namespace_set(librados::IoCtx& io_ctx,
                                  const std::string& remote_namespace);

  // 同步读取池默认命名空间中的镜像 UUID，缺失或为空时返回错误。
  static int uuid_get(librados::IoCtx& io_ctx, std::string* mirror_uuid);
  // 输出字符串须保持有效直到 UUID 查询回调结束。
  static void uuid_get(librados::IoCtx& io_ctx, std::string* mirror_uuid,
                       Context* on_finish);

  // 为已初始化镜像配置的池导出含连接凭据的引导令牌。
  static int peer_bootstrap_create(librados::IoCtx& io_ctx, std::string* token);
  // 仅接受接收或双向导入，双向时还要在远端登记本站。
  static int peer_bootstrap_import(librados::IoCtx& io_ctx,
                                   rbd_mirror_peer_direction_t direction,
                                   const std::string& token);

  // 创建对端记录，成功时返回本池为该记录分配的 UUID。
  static int peer_site_add(librados::IoCtx& io_ctx, std::string *uuid,
                           mirror_peer_direction_t direction,
                           const std::string &site_name,
                           const std::string &client_name);
  // 删除对端配置，并逐命名空间解除镜像快照中的对端引用。
  static int peer_site_remove(librados::IoCtx& io_ctx, const std::string &uuid);
  // 用当前对端列表替换输出，记录缺失时得到空列表。
  static int peer_site_list(librados::IoCtx& io_ctx,
                            std::vector<mirror_peer_site_t> *peers);
  // 按对端 UUID 更换访问所用的客户端名。
  static int peer_site_set_client(librados::IoCtx& io_ctx,
                                  const std::string &uuid,
                                  const std::string &client_name);
  // 修改对端站点名，保留原记录的 UUID。
  static int peer_site_set_name(librados::IoCtx& io_ctx,
                                const std::string &uuid,
                                const std::string &site_name);
  // 从本地视角更新该对端的复制方向。
  static int peer_site_set_direction(librados::IoCtx& io_ctx,
                                     const std::string &uuid,
                                     mirror_peer_direction_t direction);
  // 从监视器读取独立于对端记录的连接属性，缺失返回 ENOENT。
  static int peer_site_get_attributes(librados::IoCtx& io_ctx,
                                      const std::string &uuid,
                                      Attributes* attributes);
  // 用整组属性覆盖已有对端的连接配置。
  static int peer_site_set_attributes(librados::IoCtx& io_ctx,
                                      const std::string &uuid,
                                      const Attributes& attributes);

  // 按本地镜像 ID 分页追加站点状态，批量结果的主角色字段仅为占位。
  static int image_global_status_list(librados::IoCtx& io_ctx,
                                      const std::string &start_id, size_t max,
                                      IdToMirrorImageGlobalStatus *images);

  // 按当前命名空间汇总状态，池级对端信息取自默认命名空间。
  static int image_status_summary(librados::IoCtx& io_ctx,
                                  MirrorImageStatusStates *states);
  // 从指定镜像 ID 之后列出镜像与后台实例编号的对应关系。
  static int image_instance_id_list(librados::IoCtx& io_ctx,
                                    const std::string &start_image_id,
                                    size_t max,
                                    std::map<std::string, std::string> *ids);

  // 可传空指针取消模式过滤，最多返回 max 条通过筛选且查询成功的记录。
  static int image_info_list(
      librados::IoCtx& io_ctx, mirror_image_mode_t *mode_filter,
      const std::string &start_id, size_t max,
      std::map<std::string, std::pair<mirror_image_mode_t,
                                      mirror_image_info_t>> *entries);

  // 为单个镜像启用日志或快照复制，批量启用时可放宽同池父镜像检查。
  static int image_enable(ImageCtxT *ictx, mirror_image_mode_t mode,
                          bool relax_same_pool_parent_check);
  // 停用复制时可强制处理非主镜像，仍须检查子镜像依赖。
  static int image_disable(ImageCtxT *ictx, bool force);
  // 同步等待晋升结果，强制选项交给角色切换请求判断。
  static int image_promote(ImageCtxT *ictx, bool force);
  // 异步晋升在恢复非主只读检查后才回调。
  static void image_promote(ImageCtxT *ictx, bool force, Context *on_finish);
  // 等待本地降级结束，远端晋升另行发起。
  static int image_demote(ImageCtxT *ictx);
  // 异步降级经统一清理路径报告刷新或降级结果。
  static void image_demote(ImageCtxT *ictx, Context *on_finish);
  // 为已启用且未判为主的镜像登记重同步请求，重建由后台执行。
  static int image_resync(ImageCtxT *ictx);
  // 查询全局标识、启停状态和主角色，未启用也可成功返回状态。
  static int image_get_info(ImageCtxT *ictx,
                            mirror_image_info_t *mirror_image_info);
  // 使用已打开的镜像异步查询，结果写入后才通知成功。
  static void image_get_info(ImageCtxT *ictx,
                             mirror_image_info_t *mirror_image_info,
                             Context *on_finish);
  // 直接按本地 ID 等待角色查询，无需调用者先打开镜像。
  static int image_get_info(librados::IoCtx& io_ctx,
                            asio::ContextWQ *op_work_queue,
                            const std::string &image_id,
                            mirror_image_info_t *mirror_image_info);
  // 通过指定工作队列按 ID 查询，输出对象须存活至回调。
  static void image_get_info(librados::IoCtx& io_ctx,
                             asio::ContextWQ *op_work_queue,
                             const std::string &image_id,
                             mirror_image_info_t *mirror_image_info,
                             Context *on_finish);
  // 同步查询镜像复制方式，已禁用时返回 EINVAL。
  static int image_get_mode(ImageCtxT *ictx, mirror_image_mode_t *mode);
  // 异步查询成功时才写入日志或快照模式。
  static void image_get_mode(ImageCtxT *ictx, mirror_image_mode_t *mode,
                             Context *on_finish);
  // 等待镜像信息和站点状态一起返回。
  static int image_get_global_status(ImageCtxT *ictx,
                                     mirror_image_global_status_t *status);
  // 异步查询会在成功路径上替换输出中的站点列表。
  static void image_get_global_status(ImageCtxT *ictx,
                                      mirror_image_global_status_t *status,
                                      Context *on_finish);
  // 返回负责该镜像的实例编号，记录过期和缺失均向上传递。
  static int image_get_instance_id(ImageCtxT *ictx, std::string *instance_id);

  // 等待本地主镜像快照创建请求结束，可选接收快照 ID。
  static int image_snapshot_create(ImageCtxT *ictx, uint32_t flags,
                                   uint64_t *snap_id);
  // 异步创建镜像快照，回调不等待对端复制该快照。
  static void image_snapshot_create(ImageCtxT *ictx, uint32_t flags,
                                    uint64_t *snap_id, Context *on_finish);
};

} // namespace api
} // namespace librbd

// 默认镜像上下文的模板实现由源文件统一实例化。
extern template class librbd::api::Mirror<librbd::ImageCtx>;

#endif // LIBRBD_API_MIRROR_H
