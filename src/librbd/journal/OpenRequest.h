// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_OPEN_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_OPEN_REQUEST_H

#include "common/ceph_mutex.h"
#include "include/int_types.h"
#include "librbd/journal/TypeTraits.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace journal {

struct ImageClientMeta;
struct TagData;

// 从镜像客户端记录恢复所属类别和最新日志标签。
template <typename ImageCtxT = ImageCtx>
class OpenRequest {
public:
  // 使用外层提供的日志实例类型。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;

  // 调用方须保持输出指针及其保护锁有效直到回调。
  static OpenRequest* create(ImageCtxT *image_ctx, Journaler *journaler,
                             ceph::mutex *lock, journal::ImageClientMeta *client_meta,
                             uint64_t *tag_tid, journal::TagData *tag_data,
                             Context *on_finish) {
    return new OpenRequest(image_ctx, journaler, lock, client_meta, tag_tid,
                           tag_data, on_finish);
  }

  // 借用日志实例，关闭责任仍在外层。
  OpenRequest(ImageCtxT *image_ctx, Journaler *journaler, ceph::mutex *lock,
              journal::ImageClientMeta *client_meta, uint64_t *tag_tid,
              journal::TagData *tag_data, Context *on_finish);

  // 发起初始化，完成查询后自行释放。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   *  INIT
   *    |
   *    v
   * GET_TAGS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */


  // 通过镜像操作队列接收异步结果。
  ImageCtxT *m_image_ctx;
  // 打开后供恢复或角色切换继续使用。
  Journaler *m_journaler;
  // 同步写入外层的客户端及标签输出。
  ceph::mutex *m_lock;
  // 初始化阶段即可填入的镜像客户端元数据。
  journal::ImageClientMeta *m_client_meta;
  // 接收最新标签事务编号。
  uint64_t *m_tag_tid;
  // 接收对应的所有者和前驱，须在成功后使用。
  journal::TagData *m_tag_data;
  // 返回初始化、校验或标签查询结果。
  Context *m_on_finish;

  // 缓存解出的类别，供锁外查询。
  uint64_t m_tag_class = 0;

  // 初始化日志元数据缓存。
  void send_init();
  // 校验客户端记录的编码及类型。
  void handle_init(int r);

  // 按镜像客户端类别获取标签集合。
  void send_get_tags();
  // 接收查询及末项解码结果。
  void handle_get_tags(int r);

  // 通知持有日志实例的外层。
  void finish(int r);

};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::OpenRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_OPEN_REQUEST_H
