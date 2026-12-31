// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_WRITE_IMAGE_STATE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_WRITE_IMAGE_STATE_REQUEST_H

#include "librbd/mirror/snapshot/Types.h"

#include <map>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 把一份镜像快照的元数据状态分片写入元数据池，逐个等待写入结果。
template <typename ImageCtxT = librbd::ImageCtx>
class WriteImageStateRequest {
public:
  // 为指定快照分配一次性请求，发送后由请求自行释放。
  static WriteImageStateRequest *create(ImageCtxT *image_ctx, uint64_t snap_id,
                                        const ImageState &image_state,
                                        Context *on_finish) {
    return new WriteImageStateRequest(image_ctx, snap_id, image_state,
                                      on_finish);
  }

  // 构造时复制并编码输入状态，后续写入不再借用调用者的状态引用。
  WriteImageStateRequest(ImageCtxT *image_ctx, uint64_t snap_id,
                         const ImageState &image_state, Context *on_finish);

  // 从最高序号开始写入，包含对象总数的零号对象最后写。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * WRITE_OBJECT (repeat for
   *    |          every object)
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用镜像上下文取得对象命名所需的镜像标识和元数据池连接。
  ImageCtxT *m_image_ctx;
  // 所有状态分片所属的快照编号。
  uint64_t m_snap_id;
  // 保存镜像名称、特性、快照信息和元数据等状态的副本。
  ImageState m_image_state;
  // 在首个写错误或全部分片写完时接收结果。
  Context *m_on_finish;

  // 按头部在前、状态正文在后的顺序保存完整编码字节串。
  bufferlist m_bl;

  // 由默认对象阶数确定的每个分片的字节上限。
  const size_t m_object_size;
  // 构造时为对象总数，每次提交前递减为当前对象下标，也等于尚未提交的对象数。
  size_t m_object_count = 0;

  // 按递减下标截取并覆盖一个完整的状态对象。
  void write_object();
  // 当前写成功后才能提交下一片，遇错停止。
  void handle_write_object(int r);

  // 将结果交给调用者后释放请求及其编码缓冲区。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::WriteImageStateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_WRITE_IMAGE_STATE_REQUEST_H
