// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_PREPARE_REPLAY_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_PREPARE_REPLAY_REQUEST_H

#include "include/int_types.h"
#include "cls/journal/cls_journal_types.h"
#include "librbd/journal/Types.h"
#include "librbd/mirror/Types.h"
#include "tools/rbd_mirror/BaseRequest.h"
#include <list>
#include <string>

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

class ProgressContext;

namespace image_replayer {
namespace journal {

template <typename> class StateBuilder;

// 在引导阶段判断能否接续远端日志，或应先处理映像同步。
template <typename ImageCtxT>
class PrepareReplayRequest : public BaseRequest {
public:
  // 两个输出由引导层持有，完成时结合返回码选择下一步。
  static PrepareReplayRequest* create(
      const std::string& local_mirror_uuid,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>* state_builder,
      bool* resync_requested,
      bool* syncing,
      Context* on_finish) {
    return new PrepareReplayRequest(
      local_mirror_uuid, progress_ctx, state_builder, resync_requested,
      syncing, on_finish);
  }

  // 保存站点身份和输出地址，请求结束时由基类通知并释放自身。
  PrepareReplayRequest(
      const std::string& local_mirror_uuid,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>* state_builder,
      bool* resync_requested,
      bool* syncing,
      Context* on_finish)
    : BaseRequest(on_finish),
      m_local_mirror_uuid(local_mirror_uuid),
      m_progress_ctx(progress_ctx),
      m_state_builder(state_builder),
      m_resync_requested(resync_requested),
      m_syncing(syncing) {
  }

  // 先检查本地绑定，再按需异步读取远端标签链。
  void send() override;

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UPDATE_CLIENT_STATE
   *    |
   *    v
   * GET_REMOTE_TAG_CLASS
   *    |
   *    v
   * GET_REMOTE_TAGS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 远端同一标签类别下待核对的历史记录。
  typedef std::list<cls::journal::Tag> Tags;

  // 从远端视角识别由本端发起的降级。
  std::string m_local_mirror_uuid;
  // 可空的引导进度观察者。
  ProgressContext* m_progress_ctx;
  // 提供本地日志和远端客户端绑定，在异步检查期间保持有效。
  StateBuilder<ImageCtxT>* m_state_builder;
  // 输出本地日志是否已要求重新同步。
  bool* m_resync_requested;
  // 输出是否应继续未完成的基础复制。
  bool* m_syncing;

  // 本地最新标签编号用于标识检查起点，跨端比较使用前驱编号。
  uint64_t m_local_tag_tid = 0;
  // 保存本地标签归属和前驱，释放映像锁后仍可检查。
  librbd::journal::TagData m_local_tag_data;

  // 从远端映像客户端取得的标签类别，查询前的零值仅用于初始化。
  uint64_t m_remote_tag_class = 0;
  // 保存远端返回的候选标签，按返回顺序查找接续关系。
  Tags m_remote_tags;
  // 接收远端映像自身的注册记录，区别于镜像对端记录。
  cls::journal::Client m_client;

  // 仅在同步标志与本地归属不符时修正远端阶段。
  void update_client_state();
  // 确认修正后再检查远端历史。
  void handle_update_client_state(int r);

  // 查询远端映像客户端以确定标签类别。
  void get_remote_tag_class();
  // 校验注册数据类型并提取类别。
  void handle_get_remote_tag_class(int r);

  // 拉取该类别的标签供连续性检查。
  void get_remote_tags();
  // 判断正常接续、降级后重连或分脑。
  void handle_get_remote_tags(int r);

  // 将异步步骤名称交给引导进度观察者。
  void update_progress(const std::string& description);

};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::PrepareReplayRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_PREPARE_REPLAY_REQUEST_H
