// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/OpenRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ConfigWatcher.h"
#include "librbd/ImageCtx.h"
#include "librbd/PluginRegistry.h"
#include "librbd/Utils.h"
#include "librbd/cache/ObjectCacherObjectDispatch.h"
#include "librbd/cache/WriteAroundObjectDispatch.h"
#include "librbd/image/CloseRequest.h"
#include "librbd/image/RefreshRequest.h"
#include "librbd/image/SetSnapRequest.h"
#include "librbd/io/SimpleSchedulerObjectDispatch.h"
#include <boost/algorithm/string/predicate.hpp>
#include "include/ceph_assert.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::OpenRequest: "

namespace librbd {
namespace image {

using util::create_context_callback;
using util::create_rados_callback;

// 保存打开选项，跳过父链的标志稍后传入刷新请求。
template <typename I>
OpenRequest<I>::OpenRequest(I *image_ctx, uint64_t flags,
                            Context *on_finish)
  : m_image_ctx(image_ctx),
    m_skip_open_parent_image(flags & OPEN_FLAG_SKIP_OPEN_PARENT),
    m_on_finish(on_finish), m_error_result(0) {
  // 显式要求旧格式时直接按名称探测旧头。
  if ((flags & OPEN_FLAG_OLD_FORMAT) != 0) {
    m_image_ctx->old_format = true;
  }
  // 忽略迁移的选项保存在镜像上下文，供后续刷新使用。
  if ((flags & OPEN_FLAG_IGNORE_MIGRATING) != 0) {
    m_image_ctx->ignore_migrating = true;
  }
}

// 根据已有格式信息选择第一步探测。
template <typename I>
void OpenRequest<I>::send() {
  // 未强制旧格式时优先走新版名称或编号查找。
  if (m_image_ctx->old_format) {
    send_v1_detect_header();
  } else {
    send_v2_detect_header();
  }
}

// 只检查旧格式头是否存在，不在探测阶段读取完整头部。
template <typename I>
void OpenRequest<I>::send_v1_detect_header() {
  librados::ObjectReadOperation op;
  // 不需要对象大小或时间，只使用操作状态。
  op.stat(NULL, NULL, NULL);

  using klass = OpenRequest<I>;
  // 将异步探测结果交给旧格式处理函数。
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_v1_detect_header>(this);
  // 重用缓冲前清除上次探测数据。
  m_out_bl.clear();
  // 旧头对象名直接来自镜像名，无需查询编号。
  m_image_ctx->md_ctx.aio_operate(util::old_header_name(m_image_ctx->name),
                                 comp, &op, &m_out_bl);
  // 释放提交方引用，完成回调仍负责推进。
  comp->release();
}

// 旧头是按名称探测的最后候选，失败后进入关闭流程。
template <typename I>
Context *OpenRequest<I>::handle_v1_detect_header(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 缺失与其他错误都保留原值，区别只在日志。
  if (*result < 0) {
    if (*result != -ENOENT) {
      lderr(cct) << "failed to stat image header: " << cpp_strerror(*result)
                 << dendl;
    }
    // 即使初始化尚未完成也通过统一关闭路径回退。
    send_close_image(*result);
  } else {
    ldout(cct, 1) << "RBD image format 1 is deprecated. "
                  << "Please copy this image to image format 2." << dendl;

    // 记录格式和头对象名，后续刷新据此选择旧头读取逻辑。
    m_image_ctx->old_format = true;
    m_image_ctx->header_oid = util::old_header_name(m_image_ctx->name);
    // 以空覆盖表恢复全局配置，旧路径无需读取新版配置键。
    m_image_ctx->apply_metadata({}, true);

    // 进入两种格式共用的镜像初始化和刷新阶段。
    send_refresh();
  }
  // 下一阶段已经接管请求，返回空指针阻止适配器提前完成。
  return nullptr;
}

// 按调用方提供的是名称还是编号选择查找方向。
template <typename I>
void OpenRequest<I>::send_v2_detect_header() {
  // 未知编号时先探测名称对应的新版编号对象。
  if (m_image_ctx->id.empty()) {
    CephContext *cct = m_image_ctx->cct;
    ldout(cct, 10) << this << " " << __func__ << dendl;

    librados::ObjectReadOperation op;
    // 仅探测存在性，以便将对象缺失与后续解码失败区分开。
    op.stat(NULL, NULL, NULL);

    using klass = OpenRequest<I>;
    librados::AioCompletion *comp =
      create_rados_callback<klass, &klass::handle_v2_detect_header>(this);
    m_out_bl.clear();
    // 在元数据池检查编号对象，实际镜像头要等拿到编号才能定位。
    m_image_ctx->md_ctx.aio_operate(util::id_obj_name(m_image_ctx->name),
                                   comp, &op, &m_out_bl);
    // 本地句柄可释放，探测结果由状态回调消费。
    comp->release();
  } else {
    // 已知编号时直接反查名称，允许找到已移出目录的镜像。
    send_v2_get_name();
  }
}

// 仅将新版编号对象缺失解释为可能使用旧格式。
template <typename I>
Context *OpenRequest<I>::handle_v2_detect_header(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 按同一个镜像名继续检查旧头对象。
  if (*result == -ENOENT) {
    send_v1_detect_header();
  // 其他错误不能证明格式不匹配，应原样回退。
  } else if (*result < 0) {
    lderr(cct) << "failed to stat v2 image header: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
  } else {
    // 此时确定走新版路径，接下来读取实际编号。
    m_image_ctx->old_format = false;
    send_v2_get_id();
  }
  return nullptr;
}

// 读取已经探测到的名称映射对象。
template <typename I>
void OpenRequest<I>::send_v2_get_id() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 请求编码在对象内容中的稳定镜像编号。
  cls_client::get_id_start(&op);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_v2_get_id>(this);
  // 丢弃探测应答，给编号解码准备独立的读取结果。
  m_out_bl.clear();
  // 提交按名称查编号的读取，由回调区分读取与解码结果。
  m_image_ctx->md_ctx.aio_operate(util::id_obj_name(m_image_ctx->name),
                                  comp, &op, &m_out_bl);
  comp->release();
}

// 将镜像编号保存到上下文，后续按编号构造头对象名。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_id(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 只有读取成功才从应答提取编号。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    // 让解码返回值参与下面的统一错误处理。
    *result = cls_client::get_id_finish(&it, &m_image_ctx->id);
  }
  // 此处即使对象消失也不再尝试旧格式。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve image id: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
  } else {
    // 编号已知，可读取布局和特性。
    send_v2_get_initial_metadata();
  }
  return nullptr;
}

// 从镜像目录反查当前编号对应的镜像名。
template <typename I>
void OpenRequest<I>::send_v2_get_name() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 以调用方已有的编号为查询键，避免依赖名称映射对象。
  cls_client::dir_get_name_start(&op, m_image_ctx->id);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_name>(this);
  m_out_bl.clear();
  // 查询当前元数据命名空间中的目录，回调接收原始条目。
  m_image_ctx->md_ctx.aio_operate(RBD_DIRECTORY, comp, &op, &m_out_bl);
  comp->release();
}

// 对目录未命中保留回收站查找机会。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_name(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 读取成功后将目录中的名称写回镜像上下文。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::dir_get_name_finish(&it, &m_image_ctx->name);
  }
  // 非缺失错误不能通过查询回收站消除。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to retrieve name: "
               << cpp_strerror(*result) << dendl;
    send_close_image(*result);
  // 目录缺项时编号仍可能在回收站中有效。
  } else if (*result == -ENOENT) {
    // image does not exist in directory, look in the trash bin
    ldout(cct, 10) << "image id " << m_image_ctx->id << " does not exist in "
                   << "rbd directory, searching in rbd trash..." << dendl;
    // 使用同一编号继续查询，不回退旧格式。
    send_v2_get_name_from_trash();
  } else {
    // 名称和编号已齐备，两种查找方向在读取头部时汇合。
    send_v2_get_initial_metadata();
  }
  return nullptr;
}

// 按编号读取回收站中的原始镜像信息。
template <typename I>
void OpenRequest<I>::send_v2_get_name_from_trash() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 获取完整回收站条目以提取原镜像名。
  cls_client::trash_get_start(&op, m_image_ctx->id);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_name_from_trash>(this);
  m_out_bl.clear();
  // 查询元数据池回收站对象，结果交由专用解码回调。
  m_image_ctx->md_ctx.aio_operate(RBD_TRASH, comp, &op, &m_out_bl);
  comp->release();
}

// 将回收站查询结果转换为按编号打开所需的名称或错误。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_name_from_trash(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  cls::rbd::TrashImageSpec trash_spec;
  // 读取成功后才尝试解码回收站条目。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    // 保存解码状态，提取的名称仅在本轮成功后用于继续打开。
    *result = cls_client::trash_get_finish(&it, &trash_spec);
    m_image_ctx->name = trash_spec.name;
  }
  // 任一读取或解码错误都会进入关闭路径。
  if (*result < 0) {
    // 目录未命中且服务端没有回收站接口时统一返回镜像不存在。
    if (*result == -EOPNOTSUPP) {
      *result = -ENOENT;
    }
    // 缺失与其他失败只在诊断级别上区分。
    if (*result == -ENOENT) {
      ldout(cct, 5) << "failed to retrieve name for image id "
                    << m_image_ctx->id << dendl;
    } else {
      lderr(cct) << "failed to retrieve name from trash: "
                 << cpp_strerror(*result) << dendl;
    }
    // 带着转换后的错误回收打开过程中的资源。
    send_close_image(*result);
  } else {
    // 已从回收站补齐名称，仍按原编号读取头对象。
    send_v2_get_initial_metadata();
  }

  return nullptr;
}

// 将布局准备所需的三个查询合并到同一次头对象读取。
template <typename I>
void OpenRequest<I>::send_v2_get_initial_metadata() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 按编号打开也在这里统一标记为新版格式。
  m_image_ctx->old_format = false;
  // 以稳定编号定位头对象，避免依赖镜像名称。
  m_image_ctx->header_oid = util::header_name(m_image_ctx->id);

  librados::ObjectReadOperation op;
  // 查询当前头部大小及对象大小指数，此时尚未切换快照。
  cls_client::get_size_start(&op, CEPH_NOSNAP);
  // 取得后续生成数据对象名所需的前缀。
  cls_client::get_object_prefix_start(&op);
  // 按只读口径查询特性以判断条带布局，这个参数不设置镜像的打开模式。
  cls_client::get_features_start(&op, true);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_initial_metadata>(this);
  // 清空上次查名或查编号的响应，复合结果将按顺序解码。
  m_out_bl.clear();
  // 三项查询共用一次异步完成通知。
  m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                  &m_out_bl);
  comp->release();
}

// 用同一游标按提交顺序解析复合应答，首个失败阻止继续解码。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_initial_metadata(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  auto it = m_out_bl.cbegin();
  // 只在读取未失败时解析大小字段。
  if (*result >= 0) {
    uint64_t size;
    // 此处暂存镜像大小，只保留对象大小指数，对象字节数为二的该次幂。
    *result = cls_client::get_size_finish(&it, &size, &m_image_ctx->order);
  }

  // 前一项成功后游标才位于对象前缀开头。
  if (*result >= 0) {
    *result = cls_client::get_object_prefix_finish(&it,
                                                   &m_image_ctx->object_prefix);
  }

  // 最后读取特性位，此处不保留单独返回的不兼容位集合。
  if (*result >= 0) {
    uint64_t incompatible_features;
    *result = cls_client::get_features_finish(&it, &m_image_ctx->features,
                                              &incompatible_features);
  }

  // 任何一项失败都会使布局信息不完整，必须停止打开。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve initial metadata: "
               << cpp_strerror(*result) << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 仅启用新版条带特性时再读条带单元字节数和条带数。
  if (m_image_ctx->test_features(RBD_FEATURE_STRIPINGV2)) {
    send_v2_get_stripe_unit_count();
  } else {
    // 未启用时跳过查询，稍后由布局初始化补齐默认参数。
    send_v2_get_create_timestamp();
  }

  return nullptr;
}

// 向新版镜像头查询自定义条带布局。
template <typename I>
void OpenRequest<I>::send_v2_get_stripe_unit_count() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 同一次查询返回每个条带单元的长度和轮转对象数。
  cls_client::get_stripe_unit_count_start(&op);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_stripe_unit_count>(this);
  m_out_bl.clear();
  // 提交读取，等待参数返回后再决定能否沿用默认布局。
  m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                  &m_out_bl);
  comp->release();
}

// 保存条带配置，并处理允许省略参数的兼容情况。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_stripe_unit_count(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 读取成功后再向镜像上下文写入两个布局字段。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::get_stripe_unit_count_finish(
      &it, &m_image_ctx->stripe_unit, &m_image_ctx->stripe_count);
  }

  // 仅这两个错误可忽略，参数为零时布局初始化会使用单对象条带。
  if (*result == -ENOEXEC || *result == -EINVAL) {
    *result = 0;
  }

  // 其余失败无法在此恢复，关闭后报告原错误。
  if (*result < 0) {
    lderr(cct) << "failed to read striping metadata: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 条带参数就绪或允许缺省时继续查询创建时间。
  send_v2_get_create_timestamp();
  return nullptr;
}

// 将创建时间与后续访问和修改时间分开读取。
template <typename I>
void OpenRequest<I>::send_v2_get_create_timestamp() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 只请求创建时间，便于单独处理不支持该方法的应答。
  cls_client::get_create_timestamp_start(&op);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_create_timestamp>(this);
  m_out_bl.clear();
  // 对头对象发起异步读取，时间值在回调中解码。
  m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                  &m_out_bl);
  comp->release();
}

// 将创建时间写入镜像上下文，允许旧服务端缺少该方法。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_create_timestamp(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 仅在读取成功时消费创建时间应答。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::get_create_timestamp_finish(&it,
        &m_image_ctx->create_timestamp);
  }
  // 不支持查询时保留原值，其他错误终止打开。
  if (*result < 0 && *result != -EOPNOTSUPP) {
    lderr(cct) << "failed to retrieve create_timestamp: "
               << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 即使创建时间不可得，也单独尝试读取另外两个时间。
  send_v2_get_access_modify_timestamp();
  return nullptr;
}

// 将访问时间和修改时间合并为一次异步读取。
template <typename I>
void OpenRequest<I>::send_v2_get_access_modify_timestamp() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 先请求访问时间，解码顺序必须与这里一致。
  cls_client::get_access_timestamp_start(&op);
  // 将修改时间追加到同一头对象操作中。
  cls_client::get_modify_timestamp_start(&op);
  //TODO: merge w/ create timestamp query after luminous EOLed

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_access_modify_timestamp>(this);
  m_out_bl.clear();
  // 两个时间共用一份响应和一个完成回调。
  m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                  &m_out_bl);
  comp->release();
}

// 按字段顺序更新访问时间和修改时间。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_access_modify_timestamp(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 成功取得复合应答后从起点解析访问时间。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::get_access_timestamp_finish(&it,
        &m_image_ctx->access_timestamp);
    // 首项解码成功才能继续沿用该游标读取修改时间。
    if (*result == 0) 
      *result = cls_client::get_modify_timestamp_finish(&it,
        &m_image_ctx->modify_timestamp);
  }
  // 缺少时间接口可以继续，其他错误需回收镜像。
  if (*result < 0 && *result != -EOPNOTSUPP) {
    lderr(cct) << "failed to retrieve access/modify_timestamp: "
               << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 时间字段处理完毕，接下来确定数据对象的目标池。
  send_v2_get_data_pool();
  return nullptr;
}

// 从元数据池中的头对象读取数据池编号。
template <typename I>
void OpenRequest<I>::send_v2_get_data_pool() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 请求独立数据池配置，不能由头对象所在池直接推断。
  cls_client::get_data_pool_start(&op);

  using klass = OpenRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_data_pool>(this);
  m_out_bl.clear();
  // 仍使用元数据上下文提交，数据上下文尚待确定。
  m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                  &m_out_bl);
  comp->release();
}

// 确定数据池和条带布局，允许数据池已删除的镜像继续打开。
template <typename I>
Context *OpenRequest<I>::handle_v2_get_data_pool(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 负一表示没有指定独立数据池。
  int64_t data_pool_id = -1;
  // 获取成功才从应答中提取池编号。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::get_data_pool_finish(&it, &data_pool_id);
  // 不支持该查询时保留哨兵值，沿用元数据池。
  } else if (*result == -EOPNOTSUPP) {
    *result = 0;
  }

  // 其他查询或解码失败不能当作未配置数据池。
  if (*result < 0) {
    lderr(cct) << "failed to read data pool: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 只有指定独立池时才需要重新建立数据访问上下文。
  if (data_pool_id != -1) {
    // 沿用元数据连接并按指定池编号创建数据上下文。
    *result = util::create_ioctx(m_image_ctx->md_ctx, "data pool", data_pool_id,
                                 {}, &m_image_ctx->data_ctx);
    // 单独区分数据池已经消失和其他打开错误。
    if (*result < 0) {
      // 非缺失错误立即进入统一关闭流程。
      if (*result != -ENOENT) {
        send_close_image(*result);
        return nullptr;
      }
      // 缺失时关闭原数据上下文，避免误向元数据池读写并让缓存初始化跳过。
      m_image_ctx->data_ctx.close();
    } else {
      // 切换成功后同步重建供对象请求使用的数据访问上下文。
      m_image_ctx->rebuild_data_io_context();
    }
  } else {
    // 未配置独立池时以元数据池编号初始化布局。
    data_pool_id = m_image_ctx->md_ctx.get_id();
  }

  // 根据对象大小、条带单元和条带数确定后续镜像区间到对象的映射。
  m_image_ctx->init_layout(data_pool_id);
  // 布局准备完成后再读取可变状态。
  send_refresh();
  return nullptr;
}

// 两种格式从这里共用配置监听和镜像刷新流程。
template <typename I>
void OpenRequest<I>::send_refresh() {
  // 初始化镜像本地组件，为监听和后续请求准备上下文。
  m_image_ctx->init();

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 创建并启用配置监听器，失败回退时由关闭流程注销。
  m_image_ctx->config_watcher = ConfigWatcher<I>::create(*m_image_ctx);
  m_image_ctx->config_watcher->init();

  using klass = OpenRequest<I>;
  // 当前没有在获取独占锁，是否继续打开父镜像由打开标志决定。
  RefreshRequest<I> *req = RefreshRequest<I>::create(
    *m_image_ctx, false, m_skip_open_parent_image,
    create_context_callback<klass, &klass::handle_refresh>(this));
  // 等待刷新应用元数据，不能提前按旧配置创建缓存。
  req->send();
}

// 检查镜像可变状态是否已成功载入。
template <typename I>
Context *OpenRequest<I>::handle_refresh(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 刷新失败时关闭已建立的组件，保留原始失败原因。
  if (*result < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 插件列表要从刷新后的配置读取。
  send_init_plugin_registry();
  return nullptr;
}

// 按当前镜像配置初始化插件注册表。
template <typename I>
void OpenRequest<I>::send_init_plugin_registry() {
  CephContext *cct = m_image_ctx->cct;

  // 读取此镜像实际生效的插件列表。
  auto plugins = m_image_ctx->config.template get_val<std::string>(
    "rbd_plugins");
  ldout(cct, 10) << __func__ << ": plugins=" << plugins << dendl;

  auto ctx = create_context_callback<
    OpenRequest<I>, &OpenRequest<I>::handle_init_plugin_registry>(this);
  // 插件初始化完成后才进入缓存选择。
  m_image_ctx->plugin_registry->init(plugins, ctx);
}

// 串接插件初始化与缓存及监听配置。
template <typename I>
Context* OpenRequest<I>::handle_init_plugin_registry(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 插件失败时不能让部分初始化的镜像对外可用。
  if (*result < 0) {
    lderr(cct) << "failed to initialize plugin registry: "
               << cpp_strerror(*result) << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 向上传递后续同步返回的完成对象，异步等待时返回空。
  return send_init_cache(result);
}

// 根据镜像角色和数据池可用性决定是否注册对象缓存层。
template <typename I>
Context *OpenRequest<I>::send_init_cache(int *result) {
  // 关闭缓存、作为其他镜像的父镜像或数据上下文无效时均跳过。
  if (!m_image_ctx->cache || m_image_ctx->child != nullptr ||
      !m_image_ctx->data_ctx.is_valid()) {
    // 跳过缓存仍需判断是否监听镜像更新。
    return send_register_watch(result);
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 脏数据限额按字节计，具体用途取决于选用的缓存策略。
  size_t max_dirty = m_image_ctx->config.template get_val<Option::size_t>(
    "rbd_cache_max_dirty");
  // 此开关允许首次用户刷新前先按直写方式工作。
  auto writethrough_until_flush = m_image_ctx->config.template get_val<bool>(
    "rbd_cache_writethrough_until_flush");
  // 读取策略名称，决定向对象分发器注册哪种实现。
  auto cache_policy = m_image_ctx->config.template get_val<std::string>(
    "rbd_cache_policy");
  // 绕写策略使用在途写入额度管理，不建立用于预读的对象缓存。
  if (cache_policy == "writearound") {
    auto cache = cache::WriteAroundObjectDispatch<I>::create(
      m_image_ctx, max_dirty, writethrough_until_flush);
    // 初始化时把绕写层注册到对象分发器。
    cache->init();

    // 将预读上限置零，避免在没有对象缓存时发起预读。
    m_image_ctx->readahead.set_max_readahead_size(0);
  // 直写和回写共用对象缓存实现，差别在于是否允许积累脏数据。
  } else if (cache_policy == "writethrough" || cache_policy == "writeback") {
    // 直写强制将脏数据预算清零，回写沿用配置值。
    if (cache_policy == "writethrough") {
      max_dirty = 0;
    }

    // 将预算和首次刷新前的写入策略一起交给对象缓存。
    auto cache = cache::ObjectCacherObjectDispatch<I>::create(
      m_image_ctx, max_dirty, writethrough_until_flush);
    // 初始化对象缓存并将其注册到对象分发路径。
    cache->init();

    // readahead requires the object cacher cache
    // 以请求次数配置触发预读的门槛。
    m_image_ctx->readahead.set_trigger_requests(
      m_image_ctx->config.template get_val<uint64_t>("rbd_readahead_trigger_requests"));
    // 以字节数限制单次预读规模。
    m_image_ctx->readahead.set_max_readahead_size(
      m_image_ctx->config.template get_val<Option::size_t>("rbd_readahead_max_bytes"));
  }
  // 缓存选择结束后统一处理镜像监听注册。
  return send_register_watch(result);
}

// 按用户指定的只读标志决定是否跳过镜像监听。
template <typename I>
Context *OpenRequest<I>::send_register_watch(int *result) {
  // 这里只检查用户只读位，不能用全部只读原因替代。
  if ((m_image_ctx->read_only_flags & IMAGE_READ_ONLY_FLAG_USER) != 0U) {
    // 无需注册时直接选择打开视图。
    return send_set_snap(result);
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  using klass = OpenRequest<I>;
  // 建立注册结果回调，避免监听尚未就绪就报告打开成功。
  Context *ctx = create_context_callback<
    klass, &klass::handle_register_watch>(this);
  // 异步注册后返回空，下一步由注册回调驱动。
  m_image_ctx->register_watch(ctx);
  return nullptr;
}

// 检查镜像监听是否成功注册。
template <typename I>
Context *OpenRequest<I>::handle_register_watch(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 权限不足单独记录，也必须关闭镜像并返回错误。
  if (*result == -EPERM) {
    ldout(cct, 5) << "user does not have write permission" << dendl;
    send_close_image(*result);
    return nullptr;
  // 其他注册失败同样终止打开。
  } else if (*result < 0) {
    lderr(cct) << "failed to register watch: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 已具备监听能力，继续解析目标快照。
  return send_set_snap(result);
}

// 优先使用打开时给出的快照编号，否则按命名空间和名称查找。
template <typename I>
Context *OpenRequest<I>::send_set_snap(int *result) {
  // 名称为空且没有指定编号时保持当前头部视图。
  if (m_image_ctx->snap_name.empty() &&
      m_image_ctx->open_snap_id == CEPH_NOSNAP) {
    // 无需切换快照，直接将成功状态交给最终初始化。
    *result = 0;
    return finalize(*result);
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 以无快照哨兵为初值，交换后清除上下文的一次性打开参数。
  uint64_t snap_id = CEPH_NOSNAP;
  std::swap(m_image_ctx->open_snap_id, snap_id);
  // 只有未提供编号时才查当前快照表。
  if (snap_id == CEPH_NOSNAP) {
    // 共享镜像锁保护名称到编号的映射，避免与刷新替换快照表交错。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    // 命名空间与名称一起确定快照，不能只按名称匹配。
    snap_id = m_image_ctx->get_snap_id(m_image_ctx->snap_namespace,
                                       m_image_ctx->snap_name);
  }
  // 已要求快照但仍未得到编号时，不能静默改为打开头部。
  if (snap_id == CEPH_NOSNAP) {
    lderr(cct) << "failed to find snapshot " << m_image_ctx->snap_name << dendl;
    // 释放读锁后以快照不存在为由关闭镜像。
    send_close_image(-ENOENT);
    return nullptr;
  }

  using klass = OpenRequest<I>;
  // 交给切换请求协调快照视图及相应的父镜像状态。
  SetSnapRequest<I> *req = SetSnapRequest<I>::create(
    *m_image_ctx, snap_id,
    create_context_callback<klass, &klass::handle_set_snap>(this));
  // 等切换完成再判断是否启用调度器。
  req->send();
  return nullptr;
}

// 以目标快照切换结果决定打开是否完成。
template <typename I>
Context *OpenRequest<I>::handle_set_snap(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 切换失败必须回收先前注册的监听和分发层。
  if (*result < 0) {
    lderr(cct) << "failed to set image snapshot: " << cpp_strerror(*result)
               << dendl;
    send_close_image(*result);
    return nullptr;
  }

  // 目标视图已经生效，可以按实际只读状态做最终配置。
  return finalize(*result);
}

// 在成功打开的最终视图上选择对象请求调度策略。
template <typename I>
Context *OpenRequest<I>::finalize(int r) {
  // 只有成功路径才允许安装新的分发层。
  if (r == 0) {
    // 在最终镜像配置中读取调度器名称。
    auto io_scheduler_cfg =
      m_image_ctx->config.template get_val<std::string>("rbd_io_scheduler");

    // 仅对可写且指定简单调度器的镜像安装此层。
    if (io_scheduler_cfg == "simple" && !m_image_ctx->read_only) {
      auto io_scheduler =
        io::SimpleSchedulerObjectDispatch<I>::create(m_image_ctx);
      // 将调度器接入对象分发路径。
      io_scheduler->init();
    }
  }

  // 返回非空回调，由状态回调适配器通知外层并销毁打开请求。
  return m_on_finish;
}

// 打开失败时复用关闭请求，清理已经建立的部分资源。
template <typename I>
void OpenRequest<I>::send_close_image(int error_result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 先保存打开错误，避免清理应答覆盖最初原因。
  m_error_result = error_result;

  using klass = OpenRequest<I>;
  // 等关闭全部结束后再向镜像状态机报告失败。
  Context *ctx = create_context_callback<klass, &klass::handle_close_image>(
    this);
  // 直接创建关闭请求，镜像状态机此时仍在打开过程中。
  CloseRequest<I> *req = CloseRequest<I>::create(m_image_ctx, ctx);
  req->send();
}

// 在关闭应答中恢复原始打开失败原因。
template <typename I>
Context *OpenRequest<I>::handle_close_image(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 清理本身失败也只在这里记录。
  if (*result < 0) {
    lderr(cct) << "failed to close image: " << cpp_strerror(*result) << dendl;
  }
  // 已保存的打开错误优先于关闭返回值。
  if (m_error_result < 0) {
    *result = m_error_result;
  }
  // 由适配器完成外层回调并释放打开请求。
  return m_on_finish;
}

} // namespace image
} // namespace librbd

template class librbd::image::OpenRequest<librbd::ImageCtx>;
