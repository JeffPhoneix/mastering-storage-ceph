// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_MIGRATION_H
#define CEPH_LIBRBD_API_MIGRATION_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "include/rbd/librbd.hpp"
#include "cls/rbd/cls_rbd_types.h"

#include <vector>

namespace librbd {

class ImageCtx;

namespace api {

// 通过两端镜像头中的迁移记录衔接准备、执行和收尾。
template <typename ImageCtxT = librbd::ImageCtx>
class Migration {
public:
  // 准备本地迁移，目标名留空时沿用源名，选项会补入默认值。
  static int prepare(librados::IoCtx& io_ctx, const std::string &image_name,
                     librados::IoCtx& dest_io_ctx,
                     const std::string &dest_image_name, ImageOptions& opts);
  // 按源描述准备导入，目标必须有明确名称和有效池连接。
  static int prepare_import(const std::string& source_spec,
                            librados::IoCtx& dest_io_ctx,
                            const std::string &dest_image_name,
                            ImageOptions& opts);
  // 从已准备或执行中状态启动对象迁移并转发进度。
  static int execute(librados::IoCtx& io_ctx, const std::string &image_name,
                     ProgressContext &prog_ctx);
  // 尝试撤销迁移，普通迁移还需恢复原镜像的目录和子引用。
  static int abort(librados::IoCtx& io_ctx, const std::string &image_name,
                   ProgressContext &prog_ctx);
  // 只允许提交执行完毕的迁移，导入时保留外部数据源。
  static int commit(librados::IoCtx& io_ctx, const std::string &image_name,
                    ProgressContext &prog_ctx);
  // 从迁移记录还原两端身份和当前阶段说明。
  static int status(librados::IoCtx& io_ctx, const std::string &image_name,
                    image_migration_status_t *status);

  // 返回已有源描述或按旧记录中的原生镜像标识构造描述。
  static int get_source_spec(ImageCtxT* image_ctx, std::string* source_spec);

private:
  // 使用目标镜像的进程上下文获取配置和记录错误。
  CephContext* m_cct;
  // 普通迁移指向源镜像，导入在准备后可没有独立源上下文。
  ImageCtx* m_src_image_ctx;
  // 目标上下文在打开或移交删除时可能被清空。
  ImageCtx* m_dst_image_ctx;
  // 独立复制目标元数据池连接，供创建和写迁移头使用。
  librados::IoCtx m_dst_io_ctx;
  // 保存目标目录名，允许与源名相同。
  std::string m_dst_image_name;
  // 预分配目标 ID，使源端能在建镜像前记录去向。
  std::string m_dst_image_id;
  // 按目标 ID 推导的新版头对象名。
  std::string m_dst_header_oid;
  // 借用本次调用的创建选项，迁移专用项由本层消费。
  ImageOptions &m_image_options;
  // 为真时不从原父快照克隆目标。
  bool m_flatten;
  // 记录原同步启用情况，目标选项可显式要求启用。
  bool m_mirroring;
  // 保存收尾时传入同步启用请求的模式。
  cls::rbd::MirrorImageMode m_mirror_image_mode;
  // 借用调用方进度接口，准备和查询入口传空。
  ProgressContext *m_prog_ctx;

  // 源头记录指向目标，构造时由目标身份反向生成。
  cls::rbd::MigrationSpec m_src_migration_spec;
  // 目标头记录指向源，另存快照映射和重叠字节数。
  cls::rbd::MigrationSpec m_dst_migration_spec;

  // 从目标上下文及迁移记录恢复单次操作需要的参数。
  Migration(ImageCtx* src_image_ctx, ImageCtx* dst_image_ctx,
            const cls::rbd::MigrationSpec& dst_migration_spec,
            ImageOptions& opts, ProgressContext *prog_ctx);

  // 校验源快照并隐藏源名，随后建立目标。
  int prepare();
  // 导入直接准备目标，跳过隐藏本地源名的步骤。
  int prepare_import();
  // 在执行中和执行完毕两次状态更新之间迁移对象。
  int execute();
  // 回拷当前版本、修复子引用并清理目标。
  int abort();
  // 去除目标迁移记录后清理本地源并恢复同步。
  int commit();
  // 将内部阶段映射到公开状态，未列举的阶段返回未知。
  int status(image_migration_status_t *status);

  // 更新单个镜像头，镜像角色用于标识错误发生在哪一端。
  int set_state(ImageCtxT* image_ctx, const std::string& image_description,
                cls::rbd::MigrationState state,
                const std::string &description);
  // 依次更新存在的源端和目标端，两次写入各自可能失败。
  int set_state(cls::rbd::MigrationState state, const std::string &description);

  // 枚举并检查全部源快照，发现非用户类型即拒绝。
  int list_src_snaps(ImageCtxT* image_ctx,
                     std::vector<librbd::snap_info_t> *snaps);
  // 核实已有克隆依赖可由目标特性承接。
  int validate_src_snaps(ImageCtxT* image_ctx);
  // 停用同步前记下是否已启用及相应模式。
  int disable_mirroring(ImageCtxT* image_ctx, bool *was_enabled,
                        cls::rbd::MirrorImageMode *mirror_image_mode);
  // 结合当前池策略和先前启用情况决定是否恢复同步。
  int enable_mirroring(ImageCtxT* image_ctx, bool was_enabled,
                       cls::rbd::MirrorImageMode mirror_image_mode);
  // 在源头写入目标位置并通知观察者。
  int set_src_migration(ImageCtxT* image_ctx);
  // 按源格式隐藏目录入口，保留迁移期间的数据。
  int unlink_src_image(ImageCtxT* image_ctx);
  // 撤销时按原格式恢复源名称。
  int relink_src_image(ImageCtxT* image_ctx);
  // 创建或克隆目标，并接管传入上下文的关闭职责。
  int create_dst_image(ImageCtxT** image_ctx);
  // 移出所在组并保留组信息，无组时返回 ENOENT。
  int remove_group(ImageCtxT* image_ctx, group_info_t *group_info);
  // 使用保存的组信息重新加入，无组时直接成功。
  int add_group(ImageCtxT* image_ctx, group_info_t &group_info);
  // 先移除原成员再添加新成员，两步之间可能失败。
  int update_group(ImageCtxT *from_image_ctx, ImageCtxT *to_image_ctx);
  // 清除镜像头中的迁移记录，容许记录已不存在。
  int remove_migration(ImageCtxT* image_ctx);
  // 逐快照重连子镜像，撤销时还检查仅原父端可见的子项。
  int relink_children(ImageCtxT *from_image_ctx, ImageCtxT *to_image_ctx);
  // 先删源快照再移交镜像删除，移交后清空调用方指针。
  int remove_src_image(ImageCtxT** image_ctx);

  // 旧格式的源记录接口声明，当前准备流程统一调用 set_src_migration。
  int v1_set_src_migration(ImageCtxT* image_ctx);
  // 新格式的源记录接口声明，当前写入路径未按格式拆分。
  int v2_set_src_migration(ImageCtxT* image_ctx);
  // 从旧格式目录移除源名。
  int v1_unlink_src_image(ImageCtxT* image_ctx);
  // 释放已持有的独占锁后以迁移来源移入回收站。
  int v2_unlink_src_image(ImageCtxT* image_ctx);
  // 将源名写回旧格式目录。
  int v1_relink_src_image(ImageCtxT* image_ctx);
  // 仅从迁移来源的回收站条目恢复原名。
  int v2_relink_src_image(ImageCtxT* image_ctx);

  // 先核对子端记录的父快照，再按需调整父端的子列表。
  int relink_child(ImageCtxT *from_image_ctx, ImageCtxT *to_image_ctx,
                   const librbd::snap_info_t &src_snap,
                   const librbd::linked_image_spec_t &child_image,
                   bool migration_abort, bool reattach_child);

  // 将第一个镜像的当前版本回拷给第二个镜像，返回复制结果。
  int revert_data(ImageCtxT* src_image_ctx, ImageCtxT* dst_image_ctx,
                  ProgressContext *prog_ctx);
};

} // namespace api
} // namespace librbd

extern template class librbd::api::Migration<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_MIGRATION_H
