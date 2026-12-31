// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/pool_watcher/RefreshImagesRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"
#include <map>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::pool_watcher::RefreshImagesRequest " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {
namespace pool_watcher {

// 每页最多返回 1024 个镜像条目，满页时还需再查一次才能判断是否读完。
static const uint32_t MAX_RETURN = 1024;

using librbd::util::create_rados_callback;

// 从目录开头重新枚举，上一轮失败时留下的部分结果不能混入本轮。
template <typename I>
void RefreshImagesRequest<I>::send() {
  m_image_ids->clear();
  // 只有首轮从这里发起，后续页由前一页的完成回调串行提交。
  mirror_image_list();
}

// 在所观察池的镜像目录对象上提交一页只读查询。
template <typename I>
void RefreshImagesRequest<I>::mirror_image_list() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 将排他起点和条目上限编码进对象类调用，此时尚未发出请求。
  librbd::cls_client::mirror_image_list_start(&op, m_start_after, MAX_RETURN);

  // 上一页已解码到独立的映射中，可以复用请求持有的应答缓冲区。
  m_out_bl.clear();
  // 让完成回调把本页的实际读结果交回当前请求。
  librados::AioCompletion *aio_comp = create_rados_callback<
    RefreshImagesRequest<I>,
    &RefreshImagesRequest<I>::handle_mirror_image_list>(this);
  // 读取的是镜像登记信息，返回的数据写入跨回调存活的缓冲区。
  int r = m_remote_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  // 这里只断言异步提交成功，目录不存在等读错误由回调判定。
  ceph_assert(r == 0);
  // 释放提交方持有的完成对象引用，在途操作仍能触发回调。
  aio_comp->release();
}

// 将本页并入候选清单，按服务端返回的条目数决定续读或结束。
template <typename I>
void RefreshImagesRequest<I>::handle_mirror_image_list(int r) {
  dout(10) << "r=" << r << dendl;

  // 服务端按池内镜像 ID 排序，映射值是跨池识别同一镜像的全局 ID。
  std::map<std::string, std::string> ids;
  // 只有读成功才有可解码的应答，读失败时保留原错误码。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    // 应答格式损坏会返回 -EBADMSG，不能把解码出的部分条目当作末页。
    r = librbd::cls_client::mirror_image_list_finish(&it, &ids);
  }

  // 目录不存在按空页收尾，若此前已有成功页则保留其条目。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to list mirrored images: " << cpp_strerror(r) << dendl;
    // 将错误交给 PoolWatcher 决定是否整轮重试，失败页不并入清单。
    finish(r);
    return;
  }

  // store as global -> local image ids
  // 逐项交换键值顺序，供观察者按全局 ID 查找并比较池内 ID。
  for (auto &id : ids) {
    // 集合只按全局 ID 判重，重复插入不会覆盖已收录的池内 ID。
    m_image_ids->emplace(id.second, id.first);
  }

  // 用本页原始条目数判断是否满页，累计集合的大小受跨页去重影响。
  if (ids.size() == MAX_RETURN) {
    // 下一页从本页最大的池内 ID 之后开始，不能用全局 ID 推进游标。
    m_start_after = ids.rbegin()->first;
    // 后续页接管完成通知，本次回调不能再结束请求。
    mirror_image_list();
    return;
  }

  // 短页或空页结束枚举，由观察者决定是否采纳本轮清单。
  finish(0);
}

// 成功和失败都只在停止翻页后通知调用方一次。
template <typename I>
void RefreshImagesRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  // 回调可以立即移走调用方持有的清单，此后请求不再访问它。
  m_on_finish->complete(r);
  // 已无后续页需要本请求的游标和缓冲区。
  delete this;
}

} // namespace pool_watcher
} // namespace mirror
} // namespace rbd

// 在此生成生产环境使用的 ImageCtx 版本，供观察者链接。
template class rbd::mirror::pool_watcher::RefreshImagesRequest<librbd::ImageCtx>;
