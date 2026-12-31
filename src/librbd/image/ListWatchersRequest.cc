// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ListWatchersRequest.h"
#include "common/RWLock.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/container_ios.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Utils.h"

#include <algorithm>
#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::ListWatchersRequest: " << this \
                           << " " << __func__ << ": "

static std::ostream& operator<<(std::ostream& os, const obj_watch_t& watch) {
  os << "{addr=" << watch.addr << ", "
     << "watcher_id=" << watch.watcher_id << ", "
     << "cookie=" << watch.cookie << "}";
  return os;
}

namespace librbd {
namespace image {

using librados::IoCtx;
using util::create_rados_callback;

// 保存借用的输出列表和查询范围，检查过滤条件是否自洽。
template<typename I>
ListWatchersRequest<I>::ListWatchersRequest(I &image_ctx, int flags,
                                            std::list<obj_watch_t> *watchers,
                                            Context *on_finish)
  : m_image_ctx(image_ctx), m_flags(flags), m_watchers(watchers),
    m_on_finish(on_finish), m_cct(m_image_ctx.cct) {
  // 排除复制实例和仅保留复制实例不能同时指定。
  ceph_assert((m_flags & LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES) == 0 ||
              (m_flags & LIST_WATCHERS_MIRROR_INSTANCES_ONLY) == 0);
}

// 启动查询，所有输出都来自镜像头的监听记录。
template<typename I>
void ListWatchersRequest<I>::send() {
  ldout(m_cct, 20) << dendl;

  // 先取得候选集合，再决定是否值得查询复制实例。
  list_image_watchers();
}

// 在元数据池异步枚举镜像头上的监听者。
template<typename I>
void ListWatchersRequest<I>::list_image_watchers() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 让子操作分别填写记录列表和自身返回码。
  op.list_watchers(&m_object_watchers, &m_ret_val);

  using klass = ListWatchersRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_list_image_watchers>(this);

  // 将读取提交给当前镜像头，完成回调接管结果判断。
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid,
                                         rados_completion, &op, &m_out_bl);
  // 这里只确认成功提交，释放本地句柄引用不会取消请求。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 先判定候选集合是否可信，再决定是否补查。
template<typename I>
void ListWatchersRequest<I>::handle_list_image_watchers(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 整体成功仍可能有子操作错误，整体失败时保留外层错误。
  if (r == 0 && m_ret_val < 0) {
    r = m_ret_val;
  }
  // 头查询失败不能当作无人监听，删除预检查依赖此错误。
  if (r < 0) {
    lderr(m_cct) << "error listing image watchers: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  ldout(m_cct, 20) << "object_watchers=" << m_object_watchers << dendl;
  // 候选记录已就绪，进入可选的地址比对阶段。
  list_mirror_watchers();
}

// 按过滤要求补充复制配置对象的监听地址。
template<typename I>
void ListWatchersRequest<I>::list_mirror_watchers() {
  // 没有候选或只需过滤自身时省去第二次读取。
  if ((m_object_watchers.empty()) ||
      (m_flags & (LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES |
                  LIST_WATCHERS_MIRROR_INSTANCES_ONLY)) == 0) {
    finish(0);
    return;
  }

  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 另存复制监听记录，避免覆盖镜像头候选集。
  op.list_watchers(&m_mirror_watchers, &m_ret_val);

  using klass = ListWatchersRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_list_mirror_watchers>(this);
  // 清除上次响应，两个列表仍分别保留。
  m_out_bl.clear();
  // 在相同元数据上下文中读取复制配置对象，两次查询并非原子快照。
  int r = m_image_ctx.md_ctx.aio_operate(RBD_MIRRORING, rados_completion,
                                         &op, &m_out_bl);
  // 只检查入队结果，读取状态由第二个回调处理。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 辅助查询失败不会使镜像头查询整体失败。
template<typename I>
void ListWatchersRequest<I>::handle_list_mirror_watchers(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 外层成功时才采用监听子操作的错误。
  if (r == 0 && m_ret_val < 0) {
    r = m_ret_val;
  }
  // 配置对象缺失无需告警，其余错误也只记录日志。
  if (r < 0 && r != -ENOENT) {
    ldout(m_cct, 1) << "error listing mirror watchers: " << cpp_strerror(r)
                    << dendl;
  }

  ldout(m_cct, 20) << "mirror_watchers=" << m_mirror_watchers << dendl;
  // 始终以成功进入筛选，辅助列表为空时不会匹配任何复制地址。
  finish(0);
}

// 按本地句柄和复制地址逐条筛选，保留候选顺序。
template<typename I>
void ListWatchersRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 头查询成功才清空旧输出，失败时不污染调用方列表。
  if (r == 0) {
    m_watchers->clear();

    // 没有候选就无需访问本地监听器。
    if (m_object_watchers.size() > 0) {
      // 共享持有所有权锁读取本地监听器，锁的作用域覆盖本次遍历。
      std::shared_lock owner_locker{m_image_ctx.owner_lock};
      // 未安装监听器时以零作为比较用的句柄。
      uint64_t watch_handle = m_image_ctx.image_watcher != nullptr ?
        m_image_ctx.image_watcher->get_watch_handle() : 0;

      // 每轮只决定当前镜像头记录是否写入输出。
      for (auto &w : m_object_watchers) {
        // 仅调用者要求排除自身时才检查注册标记。
        if ((m_flags & LIST_WATCHERS_FILTER_OUT_MY_INSTANCE) != 0) {
          // 与本地句柄相同就跳过，不按整个客户端地址排除自身。
          if (w.cookie == watch_handle) {
            ldout(m_cct, 20) << "filtering out my instance: " << w << dendl;
            continue;
          }
        }
        // 在复制监听列表中寻找首个同地址记录，两类对象的注册标记可以不同。
        auto it = std::find_if(m_mirror_watchers.begin(),
                               m_mirror_watchers.end(),
                               [w] (obj_watch_t &watcher) {
                                 // 按地址字段容量限制比较长度。
                                 return (strncmp(w.addr, watcher.addr,
                                                 sizeof(w.addr)) == 0);
                               });
        // 排除模式下只丢弃找到匹配地址的候选。
        if ((m_flags & LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES) != 0) {
          if (it != m_mirror_watchers.end()) {
            ldout(m_cct, 20) << "filtering out mirror instance: " << w << dendl;
            continue;
          }
        } else if ((m_flags & LIST_WATCHERS_MIRROR_INSTANCES_ONLY) != 0) {
          // 仅保留模式下找不到地址就跳过，辅助列表为空时输出也为空。
          if (it == m_mirror_watchers.end()) {
            ldout(m_cct, 20) << "filtering out non-mirror instance: " << w
                             << dendl;
            continue;
          }
        }
        // 通过全部条件才将记录复制给调用方。
        m_watchers->push_back(w);
      }
    }
  }

  // 离开共享锁作用域后再回调，允许上层继续获取镜像锁。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::ListWatchersRequest<librbd::ImageCtx>;
