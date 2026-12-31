// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_EVENT_PREPROCESSOR_H
#define RBD_MIRROR_IMAGE_REPLAYER_EVENT_PREPROCESSOR_H

#include "include/int_types.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include <map>
#include <string>

struct Context;
namespace journal { class Journaler; }
namespace librbd {
class ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

// 为一条待回放事件校正快照编号，并清理失效的跨端映射。
template <typename ImageCtxT = librbd::ImageCtx>
class EventPreprocessor {
public:
  // 通过远端日志客户端保存映射变化。
  using Journaler = typename librbd::journal::TypeTraits<ImageCtxT>::Journaler;
  // 已解码的事件允许原地替换快照编号。
  using EventEntry = librbd::journal::EventEntry;
  // 对端注册记录是快照映射的共享来源。
  using MirrorPeerClientMeta = librbd::journal::MirrorPeerClientMeta;

  // 回放器创建并复用处理器，各事件必须串行进入。
  static EventPreprocessor *create(ImageCtxT &local_image_ctx,
                                   Journaler &remote_journaler,
                                   const std::string &local_mirror_uuid,
                                   MirrorPeerClientMeta *client_meta,
                                   librbd::asio::ContextWQ *work_queue) {
    return new EventPreprocessor(local_image_ctx, remote_journaler,
                                 local_mirror_uuid, client_meta, work_queue);
  }

  // 事件回调排空后才能释放处理器。
  static void destroy(EventPreprocessor* processor) {
    delete processor;
  }

  // 借用两端句柄和工作队列，不自行打开映像。
  EventPreprocessor(ImageCtxT &local_image_ctx, Journaler &remote_journaler,
                    const std::string &local_mirror_uuid,
                    MirrorPeerClientMeta *client_meta,
                    librbd::asio::ContextWQ *work_queue);
  // 销毁时检查没有待完成的预处理。
  ~EventPreprocessor();

  // 在副本上探测是否需要清理，也识别必须改写的重命名事件。
  bool is_required(const EventEntry &event_entry);
  // 事件存储由调用方保留到完成通知，失败时不可继续应用事件。
  void preprocess(EventEntry *event_entry, Context *on_finish);

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v (skip if not required)
   * REFRESH_IMAGE
   *    |
   *    v (skip if not required)
   * PREPROCESS_EVENT
   *    |
   *    v (skip if not required)
   * UPDATE_CLIENT
   *
   * @endverbatim
   */

  // 键是远端快照编号，值是同一快照在本地的编号。
  typedef std::map<uint64_t, uint64_t> SnapSeqs;

  // 按事件变体选择是否需要改写载荷。
  class PreprocessEventVisitor {
  public:
    // 借用本轮处理器访问候选映射。
    EventPreprocessor *event_preprocessor;

    // 将访问器绑定到当前事件的处理上下文。
    PreprocessEventVisitor(EventPreprocessor *event_preprocessor)
      : event_preprocessor(event_preprocessor) {
    }

    // 其他事件保持原样，仍允许保存公共清理结果。
    template <typename T>
    inline int operator()(T&) const {
      return 0;
    }
    // 重命名需要把源快照转换到本地编号空间。
    inline int operator()(librbd::journal::SnapRenameEvent &event) const {
      return event_preprocessor->preprocess_snap_rename(event);
    }
  };

  // 刷新后从本地映像读取快照信息和名称索引。
  ImageCtxT &m_local_image_ctx;
  // 通过远端日志更新本端注册数据。
  Journaler &m_remote_journaler;
  // 保存本端站点身份，当前映射查找不使用它。
  std::string m_local_mirror_uuid;
  // 指向状态构造器中的共享客户端元数据。
  MirrorPeerClientMeta *m_client_meta;
  // 将最终通知排回镜像工作队列。
  librbd::asio::ContextWQ *m_work_queue;

  // 单条事件独占下列暂存区，此标志用于检查重入。
  bool m_in_progress = false;
  // 当前借用的可写事件，空闲时为空。
  EventEntry *m_event_entry = nullptr;
  // 完成时移交给工作队列的回调。
  Context *m_on_finish = nullptr;

  // 本轮增删均在副本上进行，远端确认后才发布。
  SnapSeqs m_snap_seqs;
  // 删除旧映射或新增映射都会触发写回。
  bool m_snap_seqs_updated = false;

  // 移除本地快照已消失的记录，返回是否有删除。
  bool prune_snap_map(SnapSeqs *snap_seqs);

  // 请求更新本地快照目录。
  void refresh_image();
  // 仅在刷新成功后改写事件。
  void handle_refresh_image(int r);

  // 先清理旧映射再分派具体事件。
  void preprocess_event();
  // 优先按编号匹配，未命中时按用户快照原名补建映射。
  int preprocess_snap_rename(librbd::journal::SnapRenameEvent &event);

  // 映射未变时直接完成，否则更新远端客户端。
  void update_client();
  // 写回失败时保留原共享映射。
  void handle_update_client(int r);

  // 释放本轮占用并异步报告结果。
  void finish(int r);

};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::EventPreprocessor<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_EVENT_PREPROCESSOR_H
