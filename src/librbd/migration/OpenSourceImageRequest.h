// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_OPEN_SOURCE_IMAGE_REQUEST_H
#define CEPH_LIBRBD_MIGRATION_OPEN_SOURCE_IMAGE_REQUEST_H

#include "include/rados/librados_fwd.hpp"
#include "librbd/Types.h"
#include "json_spirit/json_spirit.h"
#include <map>
#include <memory>

struct Context;

namespace librbd {

struct ImageCtx;

namespace migration {

struct FormatInterface;

// 将迁移描述转换成可供目标镜像读取的源镜像，完成后请求自行释放。
template <typename ImageCtxT>
class OpenSourceImageRequest {
public:
  // 返回尚未启动的请求，两个输出槽需存活到最终回调。
  static OpenSourceImageRequest* create(librados::IoCtx& dst_io_ctx,
                                        ImageCtxT* destination_image_ctx,
                                        uint64_t src_snap_id,
                                        const MigrationInfo &migration_info,
                                        ImageCtxT** src_image_ctx,
                                        librados::Rados** src_rados,
                                        Context* on_finish) {
    return new OpenSourceImageRequest(dst_io_ctx, destination_image_ctx,
                                      src_snap_id, migration_info,
                                      src_image_ctx, src_rados, on_finish);
  }

  // 保存目标侧资源和源视图选择，目标镜像本身可以为空。
  OpenSourceImageRequest(librados::IoCtx& dst_io_ctx,
                         ImageCtxT* destination_image_ctx,
                         uint64_t src_snap_id,
                         const MigrationInfo &migration_info,
                         ImageCtxT** src_image_ctx,
                         librados::Rados** src_rados,
                         Context* on_finish);

  // 解析来源并选择原生打开或外部格式初始化。
  void send();

private:
  /**
   * @verbatim
   *
   *                  <start>
   *                     |
   *                     v
   *             PARSE_SOURCE_SPEC
   *   (native)          |          (raw or qcow)
   *     /--------------/ \-------------------\
   *     |                                    |
   *     v                                    v
   * OPEN_NATIVE          * * * * * * * * OPEN_FORMAT
   *     |               *                    |
   *     |               *                    v
   *     |               * * * * * * * GET_IMAGE_SIZE
   *     |               *                    |
   *     |               v                    v
   *     |          CLOSE_IMAGE < * * * GET_SNAPSHOTS
   *     |               |                    |
   *     |/--------------/--------------------/
   *     |
   *     v
   *  <finish>
   *
   * @endverbatim
   */

  // 按源快照编号排序，便于从最大编号开始填充快照列表。
  typedef std::map<uint64_t, SnapInfo> SnapInfos;

  // 取自目标池，原生打开失败时用它选择本地收尾线程。
  CephContext* m_cct;
  // 借用目标池连接来创建同集群源或占位镜像。
  librados::IoCtx& m_dst_io_ctx;
  // 可空的子镜像指针，有值时还提供父镜像读策略。
  ImageCtxT* m_dst_image_ctx;
  // 目标视图对应的源快照编号，头部用 CEPH_NOSNAP 表示。
  uint64_t m_src_snap_id;
  // 复制迁移信息，兼容未保存来源描述的旧记录。
  MigrationInfo m_migration_info;
  // 成功交付只读源镜像，失败清空此槽。
  ImageCtxT** m_src_image_ctx;
  // 只有独立连接源集群时才交出需另行释放的客户端。
  librados::Rados** m_src_rados;
  // 等分派层已注册或失败路径收尾后通知上层。
  Context* m_on_finish;

  // 非原生格式暂由请求持有，成功时转交分派层。
  std::unique_ptr<FormatInterface> m_format;

  // 外部格式返回的头部逻辑大小，单位为字节。
  uint64_t m_image_size = 0;
  // 暂存查询结果，避免异步查询期间一直持有镜像锁。
  SnapInfos m_snap_infos;

  // 根据是否仅导入来决定快照要求及旧格式标志。
  void open_native(const json_spirit::mObject& source_spec_object,
                   bool import_only);
  // 接收镜像状态机的打开结果，失败时安排释放源连接。
  void handle_open_native(int r);

  // 为外部格式建立只读占位镜像和默认布局。
  void open_format(const json_spirit::mObject& source_spec_object);
  // 只有格式成功打开才开始查询大小。
  void handle_open_format(int r);

  // 请求当前头部大小，快照各自的大小由快照表提供。
  void get_image_size();
  // 在镜像写锁内发布大小后再查询快照。
  void handle_get_image_size(int r);

  // 向格式层索取完整快照元数据。
  void get_snapshots();
  // 重建索引并选定后续读取使用的快照。
  void handle_get_snapshots(int r);

  // 等待占位镜像关闭，保留触发清理的原始错误。
  void close_image(int r);

  // 在返回源镜像前安装迁移分派层。
  void register_image_dispatch();

  // 统一发布结果并结束请求生命周期。
  void finish(int r);

};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::OpenSourceImageRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_OPEN_SOURCE_IMAGE_REQUEST_H
