// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PrepareReplayRequest.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "tools/rbd_mirror/ProgressContext.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "PrepareReplayRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

using librbd::util::create_context_callback;

// 先排除目标身份冲突，再区分重新同步、继续复制和检查日志历史。
template <typename I>
void PrepareReplayRequest<I>::send() {
  // 每次启动都清除两项输出，避免沿用前次引导的决定。
  *m_resync_requested = false;
  *m_syncing = false;

  // 远端登记的目标编号必须对应当前打开的本地映像。
  if (m_state_builder->local_image_id !=
        m_state_builder->remote_client_meta.image_id) {
    // somehow our local image has a different image id than the image id
    // registered in the remote image
    derr << "split-brain detected: local_image_id="
         << m_state_builder->local_image_id << ", "
         << "registered local_image_id="
         << m_state_builder->remote_client_meta.image_id << dendl;
    // 以分脑错误结束，禁止在另一份目标上沿用已有进度。
    finish(-EEXIST);
    return;
  }

  // 持映像共享锁检查日志指针并读取标签，防止其间日志被换出。
  std::shared_lock image_locker(m_state_builder->local_image_ctx->image_lock);
  // 本地没有日志接口就无法建立外部回放。
  if (m_state_builder->local_image_ctx->journal == nullptr) {
    // 解锁后才调用可能关闭映像的完成路径。
    image_locker.unlock();

    derr << "local image does not support journaling" << dendl;
    finish(-EINVAL);
    return;
  }

  // 读取本地日志中明确提出的重同步要求。
  int r = m_state_builder->local_image_ctx->journal->is_resync_requested(
    m_resync_requested);
  // 查询失败不能当作未请求重同步，释放锁后返回原错误。
  if (r < 0) {
    image_locker.unlock();

    derr << "failed to check if a resync was requested" << dendl;
    finish(r);
    return;
  }

  // 保存当前标签编号、归属和前驱供后续跨端比对。
  m_local_tag_tid = m_state_builder->local_image_ctx->journal->get_tag_tid();
  m_local_tag_data = m_state_builder->local_image_ctx->journal->get_tag_data();
  dout(10) << "local tag=" << m_local_tag_tid << ", "
           << "local tag data=" << m_local_tag_data << dendl;
  // 远端异步访问期间不占用本地映像锁。
  image_locker.unlock();

  // 重同步优先，由上层读取输出并结束本轮引导。
  if (*m_resync_requested) {
    finish(0);
    return;
  // 同步中标志还需本地标签指向这个远端，才能继续原复制。
  } else if (m_state_builder->remote_client_meta.state ==
               librbd::journal::MIRROR_PEER_STATE_SYNCING &&
             m_local_tag_data.mirror_uuid ==
               m_state_builder->remote_mirror_uuid) {
    // if the initial sync hasn't completed, we cannot replay
    // 成功返回并提示引导层进入映像同步，此时不检查标签链。
    *m_syncing = true;
    finish(0);
    return;
  }

  // 其余情形先处理可能过时的同步标志。
  update_client_state();
}

// 仅修正仍标为同步中、但本地标签已脱离原远端的记录。
template <typename I>
void PrepareReplayRequest<I>::update_client_state() {
  // 无需修正时直接查询映像自己的日志类别。
  if (m_state_builder->remote_client_meta.state !=
        librbd::journal::MIRROR_PEER_STATE_SYNCING ||
      m_local_tag_data.mirror_uuid == m_state_builder->remote_mirror_uuid) {
    get_remote_tag_class();
    return;
  }

  // our local image is not primary, is flagged as syncing on the remote side,
  // but is no longer tied to the remote -- this implies we were forced
  // promoted and then demoted at some point
  dout(15) << dendl;
  // 报告正在修正注册状态，尚未判定历史可接续。
  update_progress("UPDATE_CLIENT_STATE");

  // 在副本上切换阶段，保留原编号和快照映射。
  auto client_meta = m_state_builder->remote_client_meta;
  client_meta.state = librbd::journal::MIRROR_PEER_STATE_REPLAYING;

  // 按镜像对端客户端类型封装更新内容。
  librbd::journal::ClientData client_data(client_meta);
  bufferlist data_bl;
  encode(client_data, data_bl);

  auto ctx = create_context_callback<
    PrepareReplayRequest<I>,
    &PrepareReplayRequest<I>::handle_update_client_state>(this);
  // 远端确认前不改共享记录，避免缓存先行切换。
  m_state_builder->remote_journaler->update_client(data_bl, ctx);
}

// 更新成功才向本地发布阶段变化并继续检查。
template <typename I>
void PrepareReplayRequest<I>::handle_update_client_state(int r) {
  dout(15) << "r=" << r << dendl;
  // 写入失败则停止引导，不依据未确认的阶段继续查询。
  if (r < 0) {
    derr << "failed to update client: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 将已确认的回放阶段写回共享记录。
  m_state_builder->remote_client_meta.state =
    librbd::journal::MIRROR_PEER_STATE_REPLAYING;
  // 切换阶段本身不足以证明两端历史一致。
  get_remote_tag_class();
}

// 从远端映像客户端查找承载映像操作的标签类别。
template <typename I>
void PrepareReplayRequest<I>::get_remote_tag_class() {
  dout(10) << dendl;
  update_progress("GET_REMOTE_TAG_CLASS");

  auto ctx = create_context_callback<
    PrepareReplayRequest<I>,
    &PrepareReplayRequest<I>::handle_get_remote_tag_class>(this);
  // 使用映像保留的客户端标识，不能用本端站点标识代替。
  m_state_builder->remote_journaler->get_client(
    librbd::Journal<>::IMAGE_CLIENT_ID, &m_client, ctx);
}

// 区分读取失败、编码损坏和客户端类型不符。
template <typename I>
void PrepareReplayRequest<I>::handle_get_remote_tag_class(int r) {
  dout(10) << "r=" << r << dendl;

  // 取不到注册记录时没有可靠的标签查询范围。
  if (r < 0) {
    derr << "failed to retrieve remote client: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 先解码带类型的客户端容器，再读取映像专属字段。
  librbd::journal::ClientData client_data;
  auto it = m_client.data.cbegin();
  try {
    decode(client_data, it);
  // 字节流无法解析时返回消息损坏错误。
  } catch (const buffer::error &err) {
    derr << "failed to decode remote client meta data: " << err.what()
         << dendl;
    finish(-EBADMSG);
    return;
  }

  // 只有映像客户端元数据携带所需的标签类别。
  librbd::journal::ImageClientMeta *client_meta =
    std::get_if<librbd::journal::ImageClientMeta>(&client_data.client_meta);
  // 能解码但类型不符时按无效注册处理。
  if (client_meta == nullptr) {
    derr << "unknown remote client registration" << dendl;
    finish(-EINVAL);
    return;
  }

  // 复制类别值，避免在异步阶段引用局部解码对象。
  m_remote_tag_class = client_meta->tag_class;
  dout(10) << "remote tag class=" << m_remote_tag_class << dendl;

  // 使用已验证的类别查询历史。
  get_remote_tags();
}

// 获取远端映像标签集合，留给回调检查前驱关系。
template <typename I>
void PrepareReplayRequest<I>::get_remote_tags() {
  dout(10) << dendl;
  update_progress("GET_REMOTE_TAGS");

  auto ctx = create_context_callback<
    PrepareReplayRequest<I>,
    &PrepareReplayRequest<I>::handle_get_remote_tags>(this);
  // 结果存放在请求成员中，直到异步读取完成。
  m_state_builder->remote_journaler->get_tags(m_remote_tag_class,
                                              &m_remote_tags, ctx);
}

// 检查本地最近一代能否直接接续，或能否经降级和提升重新连接。
template <typename I>
void PrepareReplayRequest<I>::handle_get_remote_tags(int r) {
  dout(10) << "r=" << r << dendl;

  // 读取失败直接透传，不能据此判为分脑。
  if (r < 0) {
    derr << "failed to retrieve remote tags: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // At this point, the local image was existing, non-primary, and replaying;
  // and the remote image is primary.  Attempt to link the local image's most
  // recent tag to the remote image's tag chain.
  // 此标志只表示至少解码过一个候选，不表示找到了主标签。
  bool remote_tag_data_valid = false;
  librbd::journal::TagData remote_tag_data;
  // 可选编号记录已匹配的远端降级标签，空值表示暂无线索。
  boost::optional<uint64_t> remote_orphan_tag_tid =
    boost::make_optional<uint64_t>(false, 0U);
  // 只有后续提升明确引用候选降级时才允许孤立标签重连。
  bool reconnect_orphan = false;

  // decode the remote tags
  // 按返回顺序扫描，跨轮保留降级候选供下一次比较。
  for (auto &remote_tag : m_remote_tags) {
    // 前驱提交有效且属于该远端时才可按编号跳过更早历史。
    if (m_local_tag_data.predecessor.commit_valid &&
        m_local_tag_data.predecessor.mirror_uuid ==
          m_state_builder->remote_mirror_uuid &&
        m_local_tag_data.predecessor.tag_tid > remote_tag.tid) {
      dout(10) << "skipping processed predecessor remote tag "
               << remote_tag.tid << dendl;
      continue;
    }

    // 解码当前标签的归属和前驱，不读取已跳过的旧记录。
    try {
      auto it = remote_tag.data.cbegin();
      decode(remote_tag_data, it);
      // 即使下方继续跳过非主标签，已解码标志也会保留。
      remote_tag_data_valid = true;
    // 候选无法解码时停止检查，避免跨越未知的历史变化。
    } catch (const buffer::error &err) {
      derr << "failed to decode remote tag " << remote_tag.tid << ": "
           << err.what() << dendl;
      finish(-EBADMSG);
      return;
    }

    dout(10) << "decoded remote tag " << remote_tag.tid << ": "
             << remote_tag_data << dendl;

    // 没有有效前驱时寻找远端以自身为主的初始标签。
    if (!m_local_tag_data.predecessor.commit_valid) {
      // newly synced local image (no predecessor) replays from the first tag
      // 这里的本地标记是从远端日志的视角解释的。
      if (remote_tag_data.mirror_uuid != librbd::Journal<>::LOCAL_MIRROR_UUID) {
        dout(10) << "skipping non-primary remote tag" << dendl;
        continue;
      }

      dout(10) << "using initial primary remote tag" << dendl;
      // 找到初始主标签即可结束扫描，仍要经过末尾归属判断。
      break;
    }

    // 本地最新标签为孤立状态时，尝试拼接降级和后续提升。
    if (m_local_tag_data.mirror_uuid == librbd::Journal<>::ORPHAN_MIRROR_UUID) {
      // demotion last available local epoch

      // 两端都记录降级且前驱编号一致后，还要比对前驱的站点身份。
      if (remote_tag_data.mirror_uuid == m_local_tag_data.mirror_uuid &&
          remote_tag_data.predecessor.commit_valid &&
          remote_tag_data.predecessor.tag_tid ==
            m_local_tag_data.predecessor.tag_tid) {
        // demotion matches remote epoch

        // 本地自称原主，远端则用本端站点标识记录同一前驱。
        if (remote_tag_data.predecessor.mirror_uuid == m_local_mirror_uuid &&
            m_local_tag_data.predecessor.mirror_uuid ==
              librbd::Journal<>::LOCAL_MIRROR_UUID) {
          // local demoted and remote has matching event
          dout(10) << "found matching local demotion tag" << dendl;
          // 记下远端降级编号，供其后提升标签引用。
          remote_orphan_tag_tid = remote_tag.tid;
          continue;
        }

        // 反向核对远端曾是原主、本地记录其降级的情况。
        if (m_local_tag_data.predecessor.mirror_uuid ==
              m_state_builder->remote_mirror_uuid &&
            remote_tag_data.predecessor.mirror_uuid ==
              librbd::Journal<>::LOCAL_MIRROR_UUID) {
          // remote demoted and local has matching event
          dout(10) << "found matching remote demotion tag" << dendl;
          // 两种降级方向都需要后继提升作为重连证据。
          remote_orphan_tag_tid = remote_tag.tid;
          continue;
        }
      }

      // 远端提升必须从已匹配的孤立标签接续，且前驱提交有效。
      if (remote_tag_data.mirror_uuid == librbd::Journal<>::LOCAL_MIRROR_UUID &&
          remote_tag_data.predecessor.mirror_uuid ==
            librbd::Journal<>::ORPHAN_MIRROR_UUID &&
          remote_tag_data.predecessor.commit_valid && remote_orphan_tag_tid &&
          remote_tag_data.predecessor.tag_tid == *remote_orphan_tag_tid) {
        // remote promotion tag chained to remote/local demotion tag
        dout(10) << "found chained remote promotion tag" << dendl;
        // 已形成降级到提升的链，可以结束扫描。
        reconnect_orphan = true;
        break;
      }

      // promotion must follow demotion
      // 中间出现不匹配的标签就放弃旧候选，防止跨代误连。
      remote_orphan_tag_tid = boost::none;
    }
  }

  // 常规路径只要求存在已解码标签且本地仍指向该远端。
  if (remote_tag_data_valid &&
      m_local_tag_data.mirror_uuid == m_state_builder->remote_mirror_uuid) {
    dout(10) << "local image is in clean replay state" << dendl;
  // 本地已孤立时可凭匹配的降级和提升链恢复接续。
  } else if (reconnect_orphan) {
    dout(10) << "remote image was demoted/promoted" << dendl;
  } else {
    derr << "split-brain detected -- skipping image replay" << dendl;
    // 两种依据都不成立时以分脑错误阻止回放。
    finish(-EEXIST);
    return;
  }

  // 通知引导层检查通过，实际回放仍由上层启动。
  finish(0);
}

// 报告准备阶段，不推进任何事件提交位置。
template <typename I>
void PrepareReplayRequest<I>::update_progress(const std::string &description) {
  dout(10) << description << dendl;

  // 缺省观察者时不发送阶段通知。
  if (m_progress_ctx != nullptr) {
    m_progress_ctx->update_progress(description);
  }
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::PrepareReplayRequest<librbd::ImageCtx>;
