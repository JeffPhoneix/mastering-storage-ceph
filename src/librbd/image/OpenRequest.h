// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_OPEN_REQUEST_H
#define CEPH_LIBRBD_IMAGE_OPEN_REQUEST_H

#include "include/buffer.h"
#include <map>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 从镜像标识准备布局、缓存和快照视图，失败时先关闭已初始化的部分。
template <typename ImageCtxT = ImageCtx>
class OpenRequest {
public:
  // 状态机交入镜像上下文和打开标志，最终回调接收打开结果。
  static OpenRequest *create(ImageCtxT *image_ctx, uint64_t flags,
                             Context *on_finish) {
    return new OpenRequest(image_ctx, flags, on_finish);
  }

  // 启动格式探测，后续步骤由异步应答串接。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    | (v1)
   *    |-----> V1_DETECT_HEADER
   *    |           |
   *    |           \-------------------------------\
   *    | (v2)                                      |
   *    \-----> V2_DETECT_HEADER                    |
   *                |                               |
   *                v                               |
   *            V2_GET_ID|NAME                      |
   *                |                               |
   *                v (skip if have name)           |
   *            V2_GET_NAME_FROM_TRASH              |
   *                |                               |
   *                v                               |
   *            V2_GET_INITIAL_METADATA             |
   *                |                               |
   *                v                               |
   *            V2_GET_STRIPE_UNIT_COUNT (skip if   |
   *                |                     disabled) |
   *                v                               |
   *            V2_GET_CREATE_TIMESTAMP             |
   *                |                               |
   *                v                               |
   *            V2_GET_ACCESS_MODIFY_TIMESTAMP      |
   *                |                               |
   *                v                               |
   *            V2_GET_DATA_POOL --------------> REFRESH
   *                                                |
   *                                                v
   *                                             INIT_PLUGIN_REGISTRY
   *                                                |
   *                                                v
   *                                             INIT_CACHE
   *                                                |
   *                                                v
   *                                             REGISTER_WATCH (skip if
   *                                                |            read-only)
   *                                                v
   *                                             SET_SNAP (skip if no snap)
   *                                                |
   *                                                v
   *                                             <finish>
   *                                                ^
   *     (on error)                                 |
   *    * * * * * * > CLOSE ------------------------/
   *
   * @endverbatim
   */

  // 将位标志拆成格式选择、迁移处理和父链打开策略。
  OpenRequest(ImageCtxT *image_ctx, uint64_t flags, Context *on_finish);

  // 各阶段逐步填充并最终交还状态机的镜像上下文。
  ImageCtxT *m_image_ctx;
  // 为真时刷新跳过打开父镜像，适用于只处理本层的管理操作。
  bool m_skip_open_parent_image;
  // 返回非空完成对象时，状态回调适配器负责通知并销毁请求。
  Context *m_on_finish;

  // 串行复用的元数据读取应答，每次提交前清空。
  bufferlist m_out_bl;
  // 打开失败时保留原始负值，防止被关闭结果覆盖。
  int m_error_result;

  // 按名称检查旧格式头对象。
  void send_v1_detect_header();
  // 探测成功后设置旧格式配置并进入公共刷新。
  Context *handle_v1_detect_header(int *result);

  // 按名称探测新版编号对象，已有编号时改为查名称。
  void send_v2_detect_header();
  // 仅编号对象缺失时允许退回旧格式探测。
  Context *handle_v2_detect_header(int *result);

  // 从名称对应的对象取出镜像编号。
  void send_v2_get_id();
  // 解码编号以便定位新版头对象。
  Context *handle_v2_get_id(int *result);

  // 用现有镜像编号反查目录中的名称。
  void send_v2_get_name();
  // 区分目录缺项与其他查询失败。
  Context *handle_v2_get_name(int *result);

  // 在回收站中继续按编号寻找镜像名。
  void send_v2_get_name_from_trash();
  // 解析回收站条目，确定能否继续读取镜像头。
  Context *handle_v2_get_name_from_trash(int *result);

  // 合并查询头部大小、对象前缀及特性。
  void send_v2_get_initial_metadata();
  // 解析对象布局所需字段，决定是否另读条带参数。
  Context *handle_v2_get_initial_metadata(int *result);

  // 读取自定义条带单元和每组对象数。
  void send_v2_get_stripe_unit_count();
  // 接受特定兼容错误，让布局初始化补用默认值。
  Context *handle_v2_get_stripe_unit_count(int *result);

  // 单独查询镜像创建时间。
  void send_v2_get_create_timestamp();
  // 允许服务端不支持创建时间查询。
  Context *handle_v2_get_create_timestamp(int *result);

  // 一次读取访问时间和修改时间。
  void send_v2_get_access_modify_timestamp();
  // 按操作顺序解码两个时间字段。
  Context *handle_v2_get_access_modify_timestamp(int *result);

  // 查询数据对象是否位于独立池。
  void send_v2_get_data_pool();
  // 建立数据访问上下文并固定对象布局。
  Context *handle_v2_get_data_pool(int *result);

  // 初始化公共组件后刷新镜像可变状态。
  void send_refresh();
  // 确认刷新成功才能使用更新后的插件配置。
  Context *handle_refresh(int *result);

  // 根据镜像配置初始化插件注册表。
  void send_init_plugin_registry();
  // 插件成功就绪后才配置对象缓存。
  Context* handle_init_plugin_registry(int *result);

  // 选择对象分发层的缓存策略和预读参数。
  Context *send_init_cache(int *result);

  // 根据用户只读标志决定是否注册镜像监听。
  Context *send_register_watch(int *result);
  // 注册成功后才允许进入快照选择。
  Context *handle_register_watch(int *result);

  // 将打开时指定的编号或名称解析为目标视图。
  Context *send_set_snap(int *result);
  // 目标快照切换成功后才能结束打开。
  Context *handle_set_snap(int *result);

  // 视图确定后按配置安装调度器并返回外层回调。
  Context *finalize(int r);

  // 保存打开错误并借用正常关闭流程回收资源。
  void send_close_image(int error_result);
  // 恢复打开阶段的原始错误，交还状态机。
  Context *handle_close_image(int *result);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::OpenRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_OPEN_REQUEST_H
