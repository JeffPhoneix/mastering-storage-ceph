// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/ValidatePoolRequest.h"
#include "include/rados/librados.hpp"
#include "include/ceph_assert.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::ValidatePoolRequest: " \
                           << __func__ << ": "

namespace librbd {
namespace image {

namespace {

// 完整匹配此内容即可复用之前的覆盖写验证结果。
const std::string OVERWRITE_VALIDATED("overwrite validated");
// 中间标记只表明自管理快照编号已成功分配过。
const std::string VALIDATE("validate");

} // anonymous namespace

using util::create_rados_callback;
using util::create_context_callback;
using util::create_async_context_callback;

// 准备池级探测句柄，隔离对调用方命名空间的修改。
template <typename I>
ValidatePoolRequest<I>::ValidatePoolRequest(librados::IoCtx& io_ctx,
                                            Context *on_finish)
    : m_cct(reinterpret_cast<CephContext*>(io_ctx.cct())),
      m_on_finish(on_finish) {
    // validation should occur in default namespace
    // 复制后切到默认命名空间，使不同镜像共用同一验证对象。
    m_io_ctx.dup(io_ctx);
    m_io_ctx.set_namespace("");
  }

// 从已保存的进度启动验证。
template <typename I>
void ValidatePoolRequest<I>::send() {
  // 优先读取标记以避免反复分配池快照编号。
  read_rbd_info();
}

// 异步读取整个验证对象供回调比对。
template <typename I>
void ValidatePoolRequest<I>::read_rbd_info() {
  ldout(m_cct, 5) << dendl;

  // 由读完成回调决定是否需要实际探测。
  auto comp = create_rados_callback<
    ValidatePoolRequest<I>,
    &ValidatePoolRequest<I>::handle_read_rbd_info>(this);

  librados::ObjectReadOperation op;
  // 从字节偏移零读取到末尾，长度零在这里表示读到对象尾。
  op.read(0, 0, nullptr, nullptr);

  // 清空响应缓冲后把它交给异步读填充。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(RBD_INFO, comp, &op, &m_out_bl);
  // 提交成功后释放本地句柄引用，读取状态稍后送达。
  ceph_assert(r == 0);
  comp->release();
}

// 只复用精确匹配的验证标记，陌生内容仍走完整探测。
template <typename I>
void ValidatePoolRequest<I>::handle_read_rbd_info(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 读成功后构造两种标记的字节串进行完整比较。
  if (r >= 0) {
    bufferlist validated_bl;
    validated_bl.append(OVERWRITE_VALIDATED);

    bufferlist validate_bl;
    validate_bl.append(VALIDATE);

    // 已经写过完成标记，直接向上层报告成功。
    if (m_out_bl.contents_equal(validated_bl)) {
      // already validated pool
      finish(0);
      return;
    // 只有中间标记时从覆盖写恢复，不再申请临时快照。
    } else if (m_out_bl.contents_equal(validate_bl)) {
      // implies snapshot was already successfully created
      overwrite_rbd_info();
      return;
    }
  // 对象缺失允许首次验证，其余读取错误直接上报。
  } else if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to read RBD info: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 未识别到可复用进度，先验证自管理快照支持。
  create_snapshot();
}

// 通过分配真实编号检查池是否允许自管理快照。
template <typename I>
void ValidatePoolRequest<I>::create_snapshot() {
  ldout(m_cct, 5) << dendl;

  // allocate a self-managed snapshot id if this a new pool to force
  // self-managed snapshot mode
  auto comp = create_rados_callback<
    ValidatePoolRequest<I>,
    &ValidatePoolRequest<I>::handle_create_snapshot>(this);
  // 异步操作把编号写入请求成员，供后续清理使用。
  m_io_ctx.aio_selfmanaged_snap_create(&m_snap_id, comp);
  comp->release();
}

// 只有分配成功才承担删除临时快照的责任。
template <typename I>
void ValidatePoolRequest<I>::handle_create_snapshot(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 参数错误在此提示池的快照模式不满足要求。
  if (r == -EINVAL) {
    lderr(m_cct) << "pool not configured for self-managed RBD snapshot support"
                 << dendl;
    finish(r);
    return;
  // 其他分配错误原样返回，此时没有有效编号可删。
  } else if (r < 0) {
    lderr(m_cct) << "failed to allocate self-managed snapshot: "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 先尝试记录已通过的快照探测，再释放编号。
  write_rbd_info();
}

// 在同一次对象操作内排他创建并写入中间标记。
template <typename I>
void ValidatePoolRequest<I>::write_rbd_info() {
  ldout(m_cct, 5) << dendl;

  bufferlist bl;
  // 初写只记录快照能力，覆盖能力仍需另一次写验证。
  bl.append(VALIDATE);

  librados::ObjectWriteOperation op;
  // 已有对象会返回已存在，避免覆盖并发写入的完成标记。
  op.create(true);
  op.write(0, bl);

  auto comp = create_rados_callback<
    ValidatePoolRequest<I>,
    &ValidatePoolRequest<I>::handle_write_rbd_info>(this);
  // 提交到池级验证对象，回调负责衔接快照清理。
  int r = m_io_ctx.aio_operate(RBD_INFO, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 区分可继续的创建竞争和必须在清理后返回的写失败。
template <typename I>
void ValidatePoolRequest<I>::handle_write_rbd_info(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 池拒绝该写操作时统一按不满足配置要求报告。
  if (r == -EOPNOTSUPP) {
    lderr(m_cct) << "pool missing required overwrite support" << dendl;
    m_ret_val = -EINVAL;
  // 已存在也可继续尝试覆盖，其他错误保留原码。
  } else if (r < 0 && r != -EEXIST) {
    lderr(m_cct) << "failed to write RBD info: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  // 无论初写是否成功，都尝试归还先前分配的编号。
  remove_snapshot();
}

// 发起与本次分配对应的快照删除。
template <typename I>
void ValidatePoolRequest<I>::remove_snapshot() {
  ldout(m_cct, 5) << dendl;

  auto comp = create_rados_callback<
    ValidatePoolRequest<I>,
    &ValidatePoolRequest<I>::handle_remove_snapshot>(this);
  // 只删除成员中记录的编号，完成后再判断初写结果。
  m_io_ctx.aio_selfmanaged_snap_remove(m_snap_id, comp);
  comp->release();
}

// 清理错误不改变验证结论，也不触发重复删除。
template <typename I>
void ValidatePoolRequest<I>::handle_remove_snapshot(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 删除失败可能留下临时快照，此处仅记录。
  if (r < 0) {
    // not a fatal error
    lderr(m_cct) << "failed to remove validation snapshot: " << cpp_strerror(r)
                 << dendl;
  }

  // 初写失败优先返回保存的错误，跳过覆盖探测。
  if (m_ret_val < 0) {
    finish(m_ret_val);
    return;
  }

  // 初写成功或对象已存在时继续验证覆盖写。
  overwrite_rbd_info();
}

// 用比中间标记更长的内容覆盖对象开头。
template <typename I>
void ValidatePoolRequest<I>::overwrite_rbd_info() {
  ldout(m_cct, 5) << dendl;

  bufferlist bl;
  bl.append(OVERWRITE_VALIDATED);

  librados::ObjectWriteOperation op;
  // 从字节零普通写入，若旧内容更长则不会截去尾部。
  op.write(0, bl);

  auto comp = create_rados_callback<
    ValidatePoolRequest<I>,
    &ValidatePoolRequest<I>::handle_overwrite_rbd_info>(this);
  // 以异步写的完成结果判定覆盖能力，提交成功尚不能下结论。
  int r = m_io_ctx.aio_operate(RBD_INFO, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 把覆盖写结果转换成创建流程可用的验证结论。
template <typename I>
void ValidatePoolRequest<I>::handle_overwrite_rbd_info(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 不支持覆盖写时向调用者返回无效配置。
  if (r == -EOPNOTSUPP) {
    lderr(m_cct) << "pool missing required overwrite support" << dendl;
    finish(-EINVAL);
    return;
  // 其余写失败保留原错误，后续请求可重新读取进度。
  } else if (r < 0) {
    lderr(m_cct) << "failed to validate overwrite support: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 完成标记写成功后才报告本次覆盖探测通过。
  finish(0);
}

// 统一结束验证并释放请求持有的资源。
template <typename I>
void ValidatePoolRequest<I>::finish(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;
  // 先交付最终状态，再销毁承载回调参数的请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::ValidatePoolRequest<librbd::ImageCtx>;
