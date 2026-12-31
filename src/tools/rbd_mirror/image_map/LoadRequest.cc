// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"

#include "librbd/Utils.h"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"

#include "UpdateRequest.h"
#include "LoadRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_map::LoadRequest: "   \
                           << this << " " << __func__

namespace rbd {
namespace mirror {
namespace image_map {

// 两种列表每页最多取 1024 条，恰好满页时还需再读一次才能确认结束。
static const uint32_t MAX_RETURN = 1024;

using librbd::util::create_rados_callback;
using librbd::util::create_context_callback;

// 保存调用方的输出表，后续各页和清理阶段共用同一份结果。
template<typename I>
LoadRequest<I>::LoadRequest(librados::IoCtx &ioctx,
                            std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping,
                            Context *on_finish)
  : m_ioctx(ioctx),
    m_image_mapping(image_mapping),
    m_on_finish(on_finish) {
}

// 从领导者对象恢复归属，随后用镜像目录核对这些记录。
template<typename I>
void LoadRequest<I>::send() {
  dout(20) << dendl;

  // 先收集已有映射，目录里的新增镜像不在这里分配。
  image_map_list();
}

// 按全局镜像 ID 顺序请求一页持久化映射。
template<typename I>
void LoadRequest<I>::image_map_list() {
  dout(20) << dendl;

  librados::ObjectReadOperation op;
  // 首次游标为空，续读时排除上一满页的最后一个键。
  librbd::cls_client::mirror_image_map_list_start(&op, m_start_after, MAX_RETURN);

  // 将读完成结果交给映射页回调，届时才能解析返回缓冲区。
  librados::AioCompletion *aio_comp = create_rados_callback<
    LoadRequest, &LoadRequest::handle_image_map_list>(this);

  // 清除上一页字节，避免解码时再次读到旧页。
  m_out_bl.clear();
  // 向领导者对象提交读操作，零返回值只确认提交成功。
  int r = m_ioctx.aio_operate(RBD_MIRROR_LEADER, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  // 释放提交方持有的引用，异步操作仍可触发回调。
  aio_comp->release();
}

// 合并本页映射，根据本页条数决定继续翻页还是转查目录。
template<typename I>
void LoadRequest<I>::handle_image_map_list(int r) {
  dout(20) << ": r=" << r << dendl;

  // 用独立容器接收本页，累计条数不能用于判断是否满页。
  std::map<std::string, cls::rbd::MirrorImageMap> image_mapping;
  // 读成功后才解析，解码错误也沿用下方的失败出口。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_image_map_list_finish(&it, &image_mapping);
  }

  // 映射读取失败时连对象不存在也上报，调用方不会安装部分结果。
  if (r < 0) {
    derr << ": failed to get image map: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 按全局 ID 累积各页，已存在的键保留原值。
  m_image_mapping->insert(image_mapping.begin(), image_mapping.end());

  // 满页只能说明可能还有数据，下一页从最大键之后开始。
  if (image_mapping.size() == MAX_RETURN) {
    m_start_after = image_mapping.rbegin()->first;
    // 发出续读后由新回调接管，当前回调不能提前核对目录。
    image_map_list();
    return;
  }

  // 此处未重置游标，曾读满一页时会把全局 ID 带入本地 ID 查询。
  mirror_image_list();
}

// 从镜像目录获取本地 ID 到全局 ID 的对应关系。
template<typename I>
void LoadRequest<I>::mirror_image_list() {
  dout(20) << dendl;

  librados::ObjectReadOperation op;
  // 目录按本地 ID 排序，沿用非空映射游标可能跳过排序靠前的有效镜像。
  librbd::cls_client::mirror_image_list_start(&op, m_start_after, MAX_RETURN);

  // 上页已解析完毕，可复用请求持有的返回缓冲区。
  m_out_bl.clear();
  // 将目录页交给专用回调，按与映射页不同的格式解码。
  librados::AioCompletion *aio_comp = create_rados_callback<
    LoadRequest<I>,
    &LoadRequest<I>::handle_mirror_image_list>(this);
  // 读取镜像目录对象，实际读结果由完成回调接收。
  int r = m_ioctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  // 提交后放弃本地完成句柄引用，无需同步等待目录返回。
  aio_comp->release();
}

// 累积目录返回的全局 ID，直到收到不足一页的结果。
template<typename I>
void LoadRequest<I>::handle_mirror_image_list(int r) {
  dout(20) << ": r=" << r << dendl;

  // 每项的键用于翻页，值用于同持久化映射比对。
  std::map<std::string, std::string> ids;
  // 只解码成功返回的目录页，失败时本页保持为空。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_image_list_finish(&it, &ids);
  }

  // 目录不存在按空页收尾，其他错误终止加载以免依据残缺目录删除映射。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to list mirrored images: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 跨页对全局 ID 去重，同一全局 ID 只需一次存在性判断。
  for (auto &id : ids) {
    m_global_image_ids.emplace(id.second);
  }

  // 满页时用最大本地 ID 续读，不能用对应的全局 ID 翻页。
  if (ids.size() == MAX_RETURN) {
    m_start_after = ids.rbegin()->first;
    // 等后续页完成再清理，避免把尚未读到的镜像判为失效。
    mirror_image_list();
    return;
  }

  // 末页也已计入集合，现在以实际收集到的 ID 为准筛选映射。
  cleanup_image_map();
}

// 同步裁剪输出表，并等待持久化删除完成后再报告加载结果。
template<typename I>
void LoadRequest<I>::cleanup_image_map() {
  dout(20) << dendl;

  std::set<std::string> map_removals;

  auto it = m_image_mapping->begin();
  // 逐条核对已有归属，目录中没有对应映射的镜像不会在此补入。
  while (it != m_image_mapping->end()) {
    // 目录中出现过的全局 ID 保留原实例和映射时间。
    if (m_global_image_ids.count(it->first) > 0) {
      ++it;
      continue;
    }
    // 先保存待删键，再从输出表擦除并接着检查下一项。
    map_removals.emplace(it->first);
    it = m_image_mapping->erase(it);
  }

  // 无失效记录时无需写领导者对象，可直接结束加载。
  if (map_removals.size() == 0) {
    finish(0);
    return;
  }

  // 让删除请求的最终结果决定本次加载是否成功。
  auto ctx = create_context_callback<
     LoadRequest<I>,
     &LoadRequest<I>::finish>(this);
  // 只提交删除集合，写失败也不会把已删项放回内存表。
  image_map::UpdateRequest<I> *req = image_map::UpdateRequest<I>::create(
    m_ioctx, {}, std::move(map_removals), ctx);
  // 后续由更新请求调用完成入口，本次加载在此保持存活。
  req->send();
}

// 将唯一的最终结果交回持有输出表的上下文。
template<typename I>
void LoadRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  // 回调可能销毁输出表，之后只释放请求自身。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image_map
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_map::LoadRequest<librbd::ImageCtx>;
