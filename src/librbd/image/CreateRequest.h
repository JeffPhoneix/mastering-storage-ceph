// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_CREATE_REQUEST_H
#define CEPH_LIBRBD_IMAGE_CREATE_REQUEST_H

#include "common/config_fwd.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ImageCtx.h"

class Context;

using librados::IoCtx;

namespace journal { class Journaler; }

namespace librbd {

namespace asio { struct ContextWQ; }

namespace image {

// 管理格式二镜像从目录占名到可选复制启用的创建过程。
template <typename ImageCtxT = ImageCtx>
class CreateRequest {
public:
  // 返回待启动请求，配置和操作队列须在异步期间保持有效。
  static CreateRequest *create(const ConfigProxy& config, IoCtx &ioctx,
                               const std::string &image_name,
                               const std::string &image_id, uint64_t size,
                               const ImageOptions &image_options,
                               uint32_t create_flags,
                               cls::rbd::MirrorImageMode mirror_image_mode,
                               const std::string &non_primary_global_image_id,
                               const std::string &primary_mirror_uuid,
                               asio::ContextWQ *op_work_queue,
                               Context *on_finish) {
    return new CreateRequest(config, ioctx, image_name, image_id, size,
                             image_options, create_flags,
                             mirror_image_mode, non_primary_global_image_id,
                             primary_mirror_uuid, op_work_queue, on_finish);
  }

  // 检查对象大小指数是否合法，越界返回定义域错误。
  static int validate_order(CephContext *cct, uint8_t order);

  // 启动后由请求负责通知结果和释放自身。
  void send();

private:
  /**
   * @verbatim
   *
   *                                  <start> . . . . > . . . . .
   *                                     |                      .
   *                                     v                      .
   *                               VALIDATE DATA POOL           v (pool validation
   *                                     |                      .  disabled)
   *                                     v                      .
   * (error: bottom up)         ADD IMAGE TO DIRECTORY  < . . . .
   *  _______<_______                    |
   * |               |                   v
   * |               |            CREATE ID OBJECT
   * |               |               /   |
   * |      REMOVE FROM DIR <-------/    v
   * |               |           NEGOTIATE FEATURES (when using default features)
   * |               |                   |
   * |               |                   v         (stripingv2 disabled)
   * |               |              CREATE IMAGE. . . . > . . . .
   * v               |               /   |                      .
   * |      REMOVE ID OBJ <---------/    v                      .
   * |               |          SET STRIPE UNIT COUNT           .
   * |               |               /   |  \ . . . . . > . . . .
   * |      REMOVE HEADER OBJ<------/    v                     /. (object-map
   * |               |\           OBJECT MAP RESIZE . . < . . * v  disabled)
   * |               | \              /  |  \ . . . . . > . . . .
   * |               |  *<-----------/   v                     /. (journaling
   * |               |             FETCH MIRROR MODE. . < . . * v  disabled)
   * |               |                /   |                     .
   * |     REMOVE OBJECT MAP<--------/    v                     .
   * |               |\             JOURNAL CREATE              .
   * |               | \               /  |                     .
   * v               |  *<------------/   v                     .
   * |               |           MIRROR IMAGE ENABLE            .
   * |               |                /   |                     .
   * |        JOURNAL REMOVE*<-------/    |                     .
   * |                                    v                     .
   * |_____________>___________________<finish> . . . . < . . . .
   *
   * @endverbatim
   */

  // 复制池上下文并把创建选项转换成各阶段需要的参数。
  CreateRequest(const ConfigProxy& config, IoCtx &ioctx,
                const std::string &image_name,
                const std::string &image_id, uint64_t size,
                const ImageOptions &image_options,
                uint32_t create_flags,
                cls::rbd::MirrorImageMode mirror_image_mode,
                const std::string &non_primary_global_image_id,
                const std::string &primary_mirror_uuid,
                asio::ContextWQ *op_work_queue, Context *on_finish);

  // 借用已合并池覆盖项的配置，读取默认值和验证开关。
  const ConfigProxy& m_config;
  // 元数据池句柄用于写目录、镜像头和对象映射。
  IoCtx m_io_ctx;
  // 实际数据池的验证上下文，可能与元数据池共用底层句柄。
  IoCtx m_data_io_ctx;
  // 目录名称也决定编号对象的名称。
  std::string m_image_name;
  // 稳定编号用于定位头、映射和日志。
  std::string m_image_id;
  // 逻辑容量以字节计，创建时不预分配所有数据对象。
  uint64_t m_size;
  // 对象字节数为二的该次幂，零触发配置回退。
  uint8_t m_order = 0;
  // 创建特性掩码，默认集合还可能因协商而缩减。
  uint64_t m_features = 0;
  // 每个条带单元的字节数，与条带数同时为零表示默认布局。
  uint64_t m_stripe_unit = 0;
  // 一组条带跨越的对象数。
  uint64_t m_stripe_count = 0;
  // 日志对象大小指数，独立于镜像数据对象大小。
  uint8_t m_journal_order = 0;
  // 日志写入在一组内分散到的对象数。
  uint8_t m_journal_splay_width = 0;
  // 日志数据所在池名，由日志子请求解析。
  std::string m_journal_pool;
  // 独立数据池名称，同池时清空。
  std::string m_data_pool;
  // 写入镜像头的数据池编号，负一表示没有独立数据池。
  int64_t m_data_pool_id = -1;
  // 控制强制启用、跳过或按池策略启用复制。
  uint32_t m_create_flags;
  // 单镜像复制方式也影响初始日志标签的归属。
  cls::rbd::MirrorImageMode m_mirror_image_mode;
  // 非空时标识非主副本所属的全局镜像。
  const std::string m_non_primary_global_image_id;
  // 日志模式非主副本使用的远端主站点标识。
  const std::string m_primary_mirror_uuid;
  // 只对取自配置的特性集合尝试能力协商。
  bool m_negotiate_features = false;

  // 借给按编号启用复制的请求调度工作。
  asio::ContextWQ *m_op_work_queue;
  // 请求销毁后接收创建结果的回调。
  Context *m_on_finish;

  // 从元数据池取出的日志及队列上下文。
  CephContext *m_cct;
  // 跨异步清理保存最初的创建错误。
  int m_r_saved = 0;  // used to return actual error after cleanup
  // 展开默认值后的布局，供映射容量检查和项数计算共用。
  file_layout_t m_layout;
  // 依次缓存按名称生成的编号对象名及按编号生成的头和映射对象名。
  std::string m_id_obj, m_header_obj, m_objmap_name;

  // 特性协商与复制模式查询分阶段复用的返回缓冲区。
  bufferlist m_outbl;
  // 池级复制策略，未查询或配置缺失时保持禁用。
  cls::rbd::MirrorMode m_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 本类声明的复制信息记录，当前创建路径没有读写该成员。
  cls::rbd::MirrorImage m_mirror_image_internal;

  // 选择数据池并按需检查池能力。
  void validate_data_pool();
  // 探测通过才允许登记目录。
  void handle_validate_data_pool(int r);

  // 在目标命名空间登记名称和编号。
  void add_image_to_directory();
  // 目录冲突直接返回，成功才创建编号对象。
  void handle_add_image_to_directory(int r);

  // 排他建立按名称查询编号的对象。
  void create_id_object();
  // 写入失败只撤销目录项。
  void handle_create_id_object(int r);

  // 按需要向服务端查询支持的特性。
  void negotiate_features();
  // 查询成功时裁剪默认集合，失败则沿用原值。
  void handle_negotiate_features(int r);

  // 生成数据前缀并初始化镜像头。
  void create_image();
  // 单独报告编号冲突，普通错误从编号对象回滚。
  void handle_create_image(int r);

  // 仅为非默认布局写入条带参数。
  void set_stripe_unit_count();
  // 条带更新失败时撤销镜像头。
  void handle_set_stripe_unit_count(int r);

  // 按布局初始化当前版本的对象映射。
  void object_map_resize();
  // 映射就绪后转入日志和复制阶段。
  void handle_object_map_resize(int r);

  // 为日志镜像读取池级复制策略。
  void fetch_mirror_mode();
  // 区分策略缺失与读取或解码失败。
  void handle_fetch_mirror_mode(int r);

  // 创建日志并初始化标签和镜像客户端。
  void journal_create();
  // 日志失败从映射回滚，成功才检查复制开关。
  void handle_journal_create(int r);

  // 按标志和池策略决定是否启用镜像复制。
  void mirror_image_enable();
  // 启用失败时倒序撤销已建资源。
  void handle_mirror_image_enable(int r);

  // 释放请求后交付最终状态。
  void complete(int r);

  // cleanup
  // 尝试移除已创建的日志。
  void journal_remove();
  // 日志清理失败仍继续回收映射。
  void handle_journal_remove(int r);

  // 跳过未开启的对象映射。
  void remove_object_map();
  // 映射清理结束后转向头对象。
  void handle_remove_object_map(int r);

  // 删除本次创建的镜像头。
  void remove_header_object();
  // 保留原错误并继续清除编号对象。
  void handle_remove_header_object(int r);

  // 移除名称到编号的直接查询入口。
  void remove_id_object();
  // 编号清理结束后撤销目录登记。
  void handle_remove_id_object(int r);

  // 按名称与编号配对删除目录项。
  void remove_from_dir();
  // 忽略回滚错误并返回创建失败原因。
  void handle_remove_from_dir(int r);

};

} //namespace image
} //namespace librbd

extern template class librbd::image::CreateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_CREATE_REQUEST_H
