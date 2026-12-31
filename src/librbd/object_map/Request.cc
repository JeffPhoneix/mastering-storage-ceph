// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/Request.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/RWLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/object_map/InvalidateRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::Request: "

namespace librbd {
namespace object_map {

// 根据当前阶段决定是否由 AsyncRequest 过滤结果并结束请求。
bool Request::should_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " should_complete: r=" << r << dendl;

  switch (m_state)
  {
  // 先区分原始映射写入与失败后发出的标志更新。
  case STATE_REQUEST:
    // 配置禁止超时失效时，保留超时给上层判断，不访问映射内容。
    if (r == -ETIMEDOUT &&
        !cct->_conf.get_val<bool>("rbd_invalidate_object_map_on_timeout")) {
      // 切换阶段以免原始请求的返回码过滤器吞掉超时。
      m_state = STATE_TIMEOUT;
      return true;
    // 其他写入失败不能再据此更新本地位图。
    } else if (r < 0) {
      lderr(cct) << "failed to update object map: " << cpp_strerror(r)
		 << dendl;
      // 是否还要等待回调取决于目标版本当前的失效位。
      return invalidate();
    }

    // 写入成功才允许派生类把同一变更应用到内存。
    finish_request();
    return true;

  // 此时收到的是失效结果，即使失败也不递归发起失效。
  case STATE_INVALIDATE:
    ldout(cct, 20) << "INVALIDATE" << dendl;
    if (r < 0) {
      lderr(cct) << "failed to invalidate object map: " << cpp_strerror(r)
		 << dendl;
    }
    // 结束等待，过滤器将保留这次标志更新的返回码。
    return true;

  // 超时是直接结束的状态，不应再收到回调。
  default:
    lderr(cct) << "invalid state: " << m_state << dendl;
    ceph_abort();
    break;
  }
  return false;
}

// 先查本地标志，避免对已不可用的映射重复发起补救写入。
bool Request::invalidate() {
  bool flags_set;
  // 该重载自行取得镜像读锁，检查指定版本而非当前选中的版本。
  int r = m_image_ctx.test_flags(m_snap_id, RBD_FLAG_OBJECT_MAP_INVALID,
                                 &flags_set);
  // 快照已消失或已标无效时维持原阶段，最终过滤掉原写错误。
  if (r < 0 || flags_set) {
    return true;
  }

  // 在发出子请求前记录阶段，后续回调将按失效结果解释。
  m_state = STATE_INVALIDATE;

  // 先共享锁定所有权上下文，再独占镜像元数据以复查和修改标志。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::unique_lock image_locker{m_image_ctx.image_lock};
  // 强制模式跳过 HEAD 的持锁者判断，完成后重新进入本请求。
  InvalidateRequest<> *req = new InvalidateRequest<>(m_image_ctx, m_snap_id,
                                                     true,
                                                     create_callback_context());
  // 只在锁内启动，子请求即使本地结束也会排队回调。
  req->send();
  // 保留父请求直到失效完成，退出作用域即释放两把锁。
  return false;
}

} // namespace object_map
} // namespace librbd
