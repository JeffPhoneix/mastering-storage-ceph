// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_REMOVE_REQUEST_H
#define CEPH_LIBRBD_IMAGE_REMOVE_REQUEST_H

#include "include/rados/librados.hpp"
#include "librbd/ImageCtx.h"
#include "librbd/image/TypeTraits.h"
#include "common/Timer.h"

#include <list>

class Context;

namespace librbd {

class ProgressContext;

namespace image {

// 负责清空数据、解除父子关系并按镜像格式回收元数据。
template<typename ImageCtxT = ImageCtx>
class RemoveRequest {
private:
  // mock unit testing support
  typedef ::librbd::image::TypeTraits<ImageCtxT> TypeTraits;
  typedef typename TypeTraits::ContextWQ ContextWQ;
public:
  // 按名称或编号定位待删镜像，编号非空时优先用于打开。
  static RemoveRequest *create(librados::IoCtx &ioctx,
                               const std::string &image_name,
                               const std::string &image_id,
                               bool force, bool from_trash_remove,
                               ProgressContext &prog_ctx,
                               ContextWQ *op_work_queue,
                               Context *on_finish) {
    return new RemoveRequest(ioctx, image_name, image_id, force,
                             from_trash_remove, prog_ctx, op_work_queue,
                             on_finish);
  }

  // 接管已打开的镜像，预检失败时也会发起关闭。
  static RemoveRequest *create(librados::IoCtx &ioctx, ImageCtxT *image_ctx,
                               bool force, bool from_trash_remove,
                               ProgressContext &prog_ctx,
                               ContextWQ *op_work_queue,
                               Context *on_finish) {
    return new RemoveRequest(ioctx, image_ctx, force, from_trash_remove,
                             prog_ctx, op_work_queue, on_finish);
  }

  // 启动删除，调用者须保持池、进度接收器和队列有效至完成。
  void send();

private:
  /**
   * @verbatim
   *
   *                                  <start>
   *                                     |
   *                                     v
   *       (skip if already opened) OPEN IMAGE------------------\
   *                                     |                      |
   *                                     v                      |
   *                              PRE REMOVE IMAGE * * *        |
   *                                     |             *        |
   *                                     v             *        |
   *    (skip if invalid data pool) TRIM IMAGE * * * * *        |
   *                                     |             *        |
   *                                     v             *        |
   *                                DETACH CHILD       *        |
   *                                     |             *        |
   *                                     v             *        v
   *                               CLOSE IMAGE < * * * *        |
   *                                     |                      |
   *                               error v                      |
   * /------<--------\              REMOVE HEADER<--------------/
   * |               |                /  |
   * |               |-------<-------/   |
   * |               |                   v
   * |               |              REMOVE JOURNAL
   * |               |                /  |
   * |               |-------<-------/   |
   * |               |                   v
   * v               ^          REMOVE OBJECTMAP
   * |               |                /  |
   * |               |-------<-------/   |
   * |               |                   v
   * |               |    REMOVE MIRROR IMAGE
   * |               |                /  |
   * |               |-------<-------/   |
   * |               |                   v
   * |               |            REMOVE ID OBJECT
   * |               |                /  |
   * |               |-------<-------/   |
   * |               |                   v
   * |               |              REMOVE IMAGE
   * |               |                /  |
   * |               \-------<-------/   |
   * |                                   v
   * \------------------>------------<finish>
   *
   * @endverbatim
   */

  // 保存查找条件，打开前暂时无法确定格式。
  RemoveRequest(librados::IoCtx &ioctx, const std::string &image_name,
                const std::string &image_id, bool force, bool from_trash_remove,
                ProgressContext &prog_ctx, ContextWQ *op_work_queue,
                Context *on_finish);

  // 缓存已打开镜像的标识，以便关闭后继续删除对象。
  RemoveRequest(librados::IoCtx &ioctx, ImageCtxT *image_ctx, bool force,
                bool from_trash_remove, ProgressContext &prog_ctx,
                ContextWQ *op_work_queue, Context *on_finish);

  // 借用元数据池上下文，关闭镜像后仍用于目录和对象操作。
  librados::IoCtx &m_ioctx;
  // 名称用于旧目录和新格式编号对象，可由目录反查补齐。
  std::string m_image_name;
  // 新格式编号用于定位镜像头、日志、映射和复制记录。
  std::string m_image_id;
  // 成功打开后由本请求负责关闭，关闭回调清空指针。
  ImageCtxT *m_image_ctx = nullptr;
  // 传给预检及停用复制请求，影响取锁失败和非主副本处理。
  bool m_force;
  // 从回收站删除时跳过已经撤销的编号对象和目录项。
  bool m_from_trash_remove;
  // 将数据裁剪进度传递给调用方。
  ProgressContext &m_prog_ctx;
  // 借用工作队列执行同步的旧目录操作。
  ContextWQ *m_op_work_queue;
  // 最终删除状态的接收者。
  Context *m_on_finish;

  // 关闭镜像后仍需用于获取日志队列。
  CephContext *m_cct;
  // 缓存头对象名，打开失败时可按新格式编号推导。
  std::string m_header_oid;
  // 已知旧格式或成功移除旧目录项时为真。
  bool m_old_format = false;
  // 尚未成功打开时保留未知状态，允许从旧目录回退到新目录。
  bool m_unknown_format = true;

  // 当前实现由解除子关系的请求自行定位父池，此成员未参与。
  librados::IoCtx m_parent_io_ctx;

  // 实际取锁由预检请求承担，本成员未保存该锁。
  decltype(m_image_ctx->exclusive_lock) m_exclusive_lock = nullptr;

  // 跨关闭保存传入的操作结果，首次删头失败也会写入此处。
  int m_ret_val = 0;
  // 接收目录查询返回的名称或编号。
  bufferlist m_out_bl;
  // 监听者筛选在预检请求中完成，此列表未参与判断。
  std::list<obj_watch_t> m_watchers;

  // 待清理快照由预检请求另存，本表未参与遍历。
  std::map<uint64_t, SnapInfo> m_snap_infos;

  // 复用已有上下文或按标识打开当前版本。
  void open_image();
  // 打开成功缓存标识，缺失时仍尝试清理残留。
  void handle_open_image(int r);

  // 按编号移除日志及镜像客户端。
  void send_journal_remove();
  // 日志不存在不妨碍继续回收映射。
  void handle_journal_remove(int r);

  // 请求删除当前版本对象映射。
  void send_object_map_remove();
  // 映射处理完毕才清理复制记录。
  void handle_object_map_remove(int r);

  // 在池级配置对象中移除单镜像记录。
  void mirror_image_remove();
  // 按是否来自回收站决定还需不需要清理名称。
  void handle_mirror_image_remove(int r);

  // 先检查锁、快照、监听者及组关系。
  void pre_remove_image();
  // 将子引用错误转换为非空，数据池不可用时跳过裁剪。
  void handle_pre_remove_image(int r);

  // 将逻辑字节范围从原容量裁剪到零。
  void trim_image();
  // 裁剪失败经关闭返回，成功按格式分流。
  void handle_trim_image(int r);

  // 按父关系版本撤销子镜像登记。
  void detach_child();
  // 解除成功后才能停用复制。
  void handle_detach_child(int r);

  // 在上下文仍打开时停用镜像复制。
  void send_disable_mirror();
  // 兼容不支持停用的服务端并复查本地快照表。
  void handle_disable_mirror(int r);

  // 保存传入状态后交给镜像状态机关闭。
  void send_close_image(int r);
  // 根据关闭前保存的状态决定是否开始删除头。
  void handle_send_close_image(int r);

  // 对成功打开过的镜像先按缓存名称删除头。
  void remove_header();
  // 首次删头后仍进入格式分流。
  void handle_remove_header(int r);

  // 新格式路径按缓存或推导出的对象名再次确保头已移除。
  void remove_header_v2();
  // 头不存在也可继续回收日志。
  void handle_remove_header_v2(int r);

  // 已知新格式直接处理，未知格式先尝试旧目录。
  void remove_image();

  // 将旧目录同步删除排入工作队列。
  void remove_v1_image();
  // 已知旧格式直接回报，未知格式失败后尝试新格式。
  void handle_remove_v1_image(int r);

  // 按需补齐新格式清理所需的标识。
  void remove_v2_image();

  // 由目录按名称查询编号。
  void dir_get_image_id();
  // 编号查询缺失时仍尝试后续清理。
  void handle_dir_get_image_id(int r);

  // 由目录按编号反查名称。
  void dir_get_image_name();
  // 允许已从目录移走的镜像继续按编号删除。
  void handle_dir_get_image_name(int r);

  // 普通删除还需清除名称对应的编号对象。
  void remove_id_object();
  // 编号对象已缺失时仍尝试撤销目录。
  void handle_remove_id_object(int r);

  // 按名称和编号移除新格式目录项。
  void dir_remove_image();
  // 目录状态原样交付，包括目录项缺失。
  void handle_dir_remove_image(int r);

  // 完成回调后销毁删除请求。
  void finish(int r);
};

} // namespace image
} // namespace librbd

extern template class librbd::image::RemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_REMOVE_REQUEST_H
