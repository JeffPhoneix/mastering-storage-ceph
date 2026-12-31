// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_REPLAY_STATUS_FORMATTER_H
#define RBD_MIRROR_IMAGE_REPLAYER_REPLAY_STATUS_FORMATTER_H

#include "include/Context.h"
#include "common/ceph_mutex.h"
#include "cls/journal/cls_journal_types.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include "tools/rbd_mirror/image_replayer/TimeRollingMean.h"

namespace journal { class Journaler; }
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

// 从日志客户端缓存估算复制落后量，缺失的标签由异步查询补齐。
template <typename ImageCtxT = librbd::ImageCtx>
class ReplayStatusFormatter {
public:
  // 查询位置和标签共用回放器的远端日志接口。
  typedef typename librbd::journal::TypeTraits<ImageCtxT>::Journaler Journaler;

  // 为一个本端站点建立独立的状态查询缓存。
  static ReplayStatusFormatter* create(Journaler *journaler,
				       const std::string &mirror_uuid) {
    return new ReplayStatusFormatter(journaler, mirror_uuid);
  }

  // 等待在途查询结束后由回放器释放。
  static void destroy(ReplayStatusFormatter* formatter) {
    delete formatter;
  }

  // 绑定远端日志及本端注册标识。
  ReplayStatusFormatter(Journaler *journaler, const std::string &mirror_uuid);

  // 每次允许继续取事件时传入本条编码长度，单位为字节。
  void handle_entry_processed(uint32_t bytes);

  // 返回真表示描述已填好，返回假须结合回调区分补查与请求冲突。
  bool get_or_send_update(std::string *description, Context *on_finish);

private:
  // 借用远端日志句柄读取两个客户端的提交位置。
  Journaler *m_journaler;
  // 本端站点标识也是远端登记的镜像客户端键。
  std::string m_mirror_uuid;
  // 保护查询回调槽位，避免并发请求覆盖同一组计算字段。
  ceph::mutex m_lock;
  // 非空表示已有请求占用缓存，补查完成时取走回调。
  Context *m_on_finish = nullptr;
  // 远端映像客户端提交位置列表的首项。
  cls::journal::ObjectPosition m_master_position;
  // 本端镜像客户端提交位置列表的首项。
  cls::journal::ObjectPosition m_mirror_position;
  // 通过标签前驱链估算的落后条目数。
  int64_t m_entries_behind_master = 0;
  // 当前异步查询返回的原始标签。
  cls::journal::Tag m_tag;
  // 按远端标签编号缓存解码后的前驱信息。
  std::map<uint64_t, librbd::journal::TagData> m_tag_cache;

  // 按秒统计已处理的编码字节数。
  TimeRollingMean m_bytes_per_second;
  // 按秒统计可继续取下一条的事件数。
  TimeRollingMean m_entries_per_second;

  // 返回假时已启动补查，当前估算值尚不可用。
  bool calculate_behind_master_or_send_update();
  // 从较新标签沿前驱回溯到镜像位置或已缓存的部分。
  void send_update_tag_cache(uint64_t master_tag_tid, uint64_t mirror_tag_tid);
  // 缓存本轮结果并决定是否还要查询前驱。
  void handle_update_tag_cache(uint64_t master_tag_tid, uint64_t mirror_tag_tid,
			       int r);
  // 用位置和滚动速率生成上层状态描述。
  void format(std::string *description);
};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::ReplayStatusFormatter<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_REPLAY_STATUS_FORMATTER_H
