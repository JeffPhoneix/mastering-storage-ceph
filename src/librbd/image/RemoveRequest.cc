// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/RemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/internal.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/image/DetachChildRequest.h"
#include "librbd/image/PreRemoveRequest.h"
#include "librbd/journal/RemoveRequest.h"
#include "librbd/journal/TypeTraits.h"
#include "librbd/mirror/DisableRequest.h"
#include "librbd/operation/TrimRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::RemoveRequest: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace image {

using librados::IoCtx;
using util::create_context_callback;
using util::create_async_context_callback;
using util::create_rados_callback;

// 保存调用方提供的定位信息，实际格式和头对象名留待打开时确定。
template<typename I>
RemoveRequest<I>::RemoveRequest(IoCtx &ioctx, const std::string &image_name,
                                const std::string &image_id, bool force,
                                bool from_trash_remove,
                                ProgressContext &prog_ctx,
                                ContextWQ *op_work_queue, Context *on_finish)
  : m_ioctx(ioctx), m_image_name(image_name), m_image_id(image_id),
    m_force(force), m_from_trash_remove(from_trash_remove),
    m_prog_ctx(prog_ctx), m_op_work_queue(op_work_queue),
    m_on_finish(on_finish) {
  // 从借用的池上下文取得环境，即使打开失败也能继续清理。
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
}

// 接管已打开的上下文，预存关闭后还要使用的名称、编号和格式。
template<typename I>
RemoveRequest<I>::RemoveRequest(IoCtx &ioctx, I *image_ctx, bool force,
                                bool from_trash_remove,
                                ProgressContext &prog_ctx,
                                ContextWQ *op_work_queue, Context *on_finish)
  : m_ioctx(ioctx), m_image_name(image_ctx->name), m_image_id(image_ctx->id),
    m_image_ctx(image_ctx), m_force(force),
    m_from_trash_remove(from_trash_remove), m_prog_ctx(prog_ctx),
    m_op_work_queue(op_work_queue), m_on_finish(on_finish),
    m_cct(image_ctx->cct), m_header_oid(image_ctx->header_oid),
    m_old_format(image_ctx->old_format), m_unknown_format(false) {
}

// 从确认可用的镜像上下文开始删除。
template<typename I>
void RemoveRequest<I>::send() {
  ldout(m_cct, 20) << dendl;

  // 两种构造方式在打开阶段汇合。
  open_image();
}

// 优先复用调用方移交的镜像，否则按编号或名称打开。
template<typename I>
void RemoveRequest<I>::open_image() {
  // 已有上下文时跳过重复打开，仍必须执行删除检查。
  if (m_image_ctx != nullptr) {
    pre_remove_image();
    return;
  }

  // 有编号就不依赖名称，打开可写的当前版本而非快照。
  m_image_ctx = I::create(m_image_id.empty() ? m_image_name : "", m_image_id,
                          nullptr, m_ioctx, false);

  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  // 打开结果决定能否访问数据和快照表。
  Context *ctx = create_context_callback<klass, &klass::handle_open_image>(
    this);

  // 删除只需本层元数据和父引用，无需递归打开父链。
  m_image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT, ctx);
}

// 区分无法打开与镜像已经缺失，后者仍可能留下目录或附属对象。
template<typename I>
void RemoveRequest<I>::handle_open_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 打开失败时状态机已销毁上下文，不能再关闭它。
  if (r < 0) {
    m_image_ctx = nullptr;

    // 除不存在以外的错误都不足以证明可以绕过预检。
    if (r != -ENOENT) {
      lderr(m_cct) << "error opening image: " << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }

    // 保持格式未知，从目录尝试继续回收残留元数据。
    remove_image();
    return;
  }

  // 用打开结果补齐两种标识和头对象名，避免关闭后访问失效上下文。
  m_image_id = m_image_ctx->id;
  m_image_name = m_image_ctx->name;
  m_header_oid = m_image_ctx->header_oid;
  // 记录已确认的格式，后续旧目录出错时据此决定能否回退。
  m_old_format = m_image_ctx->old_format;
  m_unknown_format = false;

  // 具备上下文后先检查是否允许删除。
  pre_remove_image();
}

// 把独占锁申请、快照筛选和占用检查委托给预检请求。
template<typename I>
void RemoveRequest<I>::pre_remove_image() {
  ldout(m_cct, 5) << dendl;

  auto ctx = create_context_callback<
    RemoveRequest<I>, &RemoveRequest<I>::handle_pre_remove_image>(this);
  // 强制标志交给预检决定取锁失败后能否继续。
  auto req = PreRemoveRequest<I>::create(m_image_ctx, m_force, ctx);
  // 预检可能实际删除回收站快照，必须等其完成再裁剪。
  req->send();
}

// 将预检结果转换为删除接口语义，并选择数据处理路径。
template<typename I>
void RemoveRequest<I>::handle_pre_remove_image(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 检查失败也要关闭镜像，以便释放已经取得的独占锁。
  if (r < 0) {
    // 回收站快照仍有子引用时，对外报告镜像非空。
    if (r == -ECHILD) {
      r = -ENOTEMPTY;
    }
    // 保存检查错误，关闭后不再删除头。
    send_close_image(r);
    return;
  }

  // 数据池上下文不可用时不能裁剪，仍尝试解除父子登记。
  if (!m_image_ctx->data_ctx.is_valid()) {
    detach_child();
    return;
  }

  // 数据池可用时先清空本镜像的数据对象。
  trim_image();
}

// 从当前容量裁剪到零，完成后再处理父引用。
template<typename I>
void RemoveRequest<I>::trim_image() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  // 将完成处理转交工作队列，避免沿用裁剪调用栈的持锁环境。
  Context *ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      klass, &klass::handle_trim_image>(this));

  // 共享持有本地所有权锁启动裁剪，有对象映射时下游另行断言镜像独占锁归本端。
  std::shared_lock owner_lock{m_image_ctx->owner_lock};
  // 传入原始字节数、零目标长度和调用者的进度接收器。
  auto req = librbd::operation::TrimRequest<I>::create(
    *m_image_ctx, ctx, m_image_ctx->size, 0, m_prog_ctx);
  // 裁剪请求在删除前将已有映射项标为待处理，删除后再改为不存在。
  req->send();
}

// 只有裁剪成功才能继续解除依赖关系。
template<typename I>
void RemoveRequest<I>::handle_trim_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 部分对象可能已删除，出错后关闭并返回，不回填已删数据。
  if (r < 0) {
    lderr(m_cct) << "failed to remove some object(s): "
                 << cpp_strerror(r) << dendl;
    send_close_image(r);
    return;
  }

  // 旧格式没有新格式的父子登记和复制清理阶段。
  if (m_old_format) {
    send_close_image(r);
    return;
  }

  // 新格式在关闭前还要撤销父端保存的子引用。
  detach_child();
}

// 使用当前上下文中的父信息解除反向登记。
template<typename I>
void RemoveRequest<I>::detach_child() {
  ldout(m_cct, 20) << dendl;

  auto ctx = create_context_callback<
    RemoveRequest<I>, &RemoveRequest<I>::handle_detach_child>(this);
  // 子请求从最早快照或当前版本取父引用，无父时可直接完成。
  auto req = DetachChildRequest<I>::create(*m_image_ctx, ctx);
  // 等待相应克隆协议的索引更新结果。
  req->send();
}

// 解除失败时保留镜像头以便后续处理。
template<typename I>
void RemoveRequest<I>::handle_detach_child(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 父端更新失败也必须经关闭释放本地资源。
  if (r < 0) {
    lderr(m_cct) << "failed to detach child from parent: "
                 << cpp_strerror(r) << dendl;
    send_close_image(r);
    return;
  }

  // 解除成功后趁上下文仍可用停用复制。
  send_disable_mirror();
}

// 在释放镜像上下文之前处理复制角色和相关快照。
template<typename I>
void RemoveRequest<I>::send_disable_mirror() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_disable_mirror>(this);

  // 强制模式允许停用非主副本，同时关闭子请求的移除选项，后续还会单独清理复制记录。
  mirror::DisableRequest<I> *req =
    mirror::DisableRequest<I>::create(m_image_ctx, m_force, !m_force, ctx);
  // 等复制子请求处理完毕再复查快照表。
  req->send();
}

// 归一化停用结果并在关闭前再次读取剩余快照。
template<typename I>
void RemoveRequest<I>::handle_disable_mirror(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 服务端不支持该接口时按无需停用处理。
  if (r == -EOPNOTSUPP) {
    r = 0;
  } else if (r < 0) {
    // 其他错误保留在局部返回码中，稍后传入关闭入口。
    lderr(m_cct) << "error disabling image mirroring: "
                 << cpp_strerror(r) << dendl;
  }

  // one last chance to ensure all snapshots have been deleted
  // 共享持锁读取本地快照表，避免与快照清理对表的修改交错。
  m_image_ctx->image_lock.lock_shared();
  // 预检忽略过复制快照，此处检查所有剩余记录。
  if (!m_image_ctx->snap_info.empty()) {
    ldout(m_cct, 5) << "image has snapshots - not removing" << dendl;
    // 此处只写成员，下面传入关闭入口的局部返回码没有改变。
    m_ret_val = -ENOTEMPTY;
  }
  // 在进入状态机关闭流程前释放镜像读锁。
  m_image_ctx->image_lock.unlock_shared();

  // 关闭入口会用传入值覆盖刚才记录的非空错误。
  send_close_image(r);
}

// 统一保存关闭前的操作结果，并异步释放镜像资源。
template<typename I>
void RemoveRequest<I>::send_close_image(int r) {
  ldout(m_cct, 20) << dendl;

  // 无条件覆盖此前成员值，后续是否删头取决于本次传入的状态。
  m_ret_val = r;
  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_send_close_image>(this);

  // 关闭流程在释放独占锁前刷新在途读写并取消在途请求，回调时上下文已释放。
  m_image_ctx->state->close(ctx);
}

// 关闭自身的错误只记录日志，之前的操作状态决定下一步。
template<typename I>
void RemoveRequest<I>::handle_send_close_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 关闭报错不会单独阻止后续元数据清理。
  if (r < 0) {
    lderr(m_cct) << "error encountered while closing image: "
                 << cpp_strerror(r) << dendl;
  }

  // 状态机已释放镜像，后续只能使用缓存标识和外部池上下文。
  m_image_ctx = nullptr;
  // 预检、裁剪、解除登记或停用复制失败时到此终止。
  if (m_ret_val < 0) {
    r = m_ret_val;
    finish(r);
    return;
  }

  // 先按打开时取得的准确对象名删除头。
  remove_header();
}

// 对曾经打开的镜像提交第一次头对象移除。
template<typename I>
void RemoveRequest<I>::remove_header() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_remove_header>(this);
  // 使用关闭前缓存的对象名，兼容两种头命名方式。
  int r = m_ioctx.aio_remove(m_header_oid, rados_completion);
  // 零仅表示已提交，随后释放本地完成句柄引用。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 首次删头失败仍进入按格式清理的路径。
template<typename I>
void RemoveRequest<I>::handle_remove_header(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 头已缺失视为可继续，其他错误记入成员但此处不直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error removing header: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  // 新格式会再次尝试删头，旧格式则进入目录移除。
  remove_image();
}

// 为新格式统一处理正常删除和打开时头已缺失的情况。
template<typename I>
void RemoveRequest<I>::remove_header_v2() {
  ldout(m_cct, 20) << dendl;

  // 没有打开结果可复用时根据镜像编号构造头对象名。
  if (m_header_oid.empty()) {
    m_header_oid = util::header_name(m_image_id);
  }

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_remove_header_v2>(this);
  // 正常路径可能已删除过一次，回调容忍对象不存在。
  int r = m_ioctx.aio_remove(m_header_oid, rados_completion);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 新格式必须确认头已删除或缺失后才能继续。
template<typename I>
void RemoveRequest<I>::handle_remove_header_v2(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 此次删头的其他错误直接结束请求，保留剩余附属对象。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error removing header: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 即使没有成功打开过镜像，也按编号尝试清理日志。
  send_journal_remove();
}

// 关闭上下文后仍可通过镜像编号移除日志。
template<typename I>
void RemoveRequest<I>::send_journal_remove() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_journal_remove>(this);

  typename journal::TypeTraits<I>::ContextWQ* context_wq;
  // 从集群环境取得日志专用工作队列。
  Journal<I>::get_work_queue(m_cct, &context_wq);

  // 传入镜像客户端标识，由日志请求负责注销和移除。
  journal::RemoveRequest<I> *req = journal::RemoveRequest<I>::create(
    m_ioctx, m_image_id, Journal<>::IMAGE_CLIENT_ID, context_wq, ctx);
  // 等日志请求完成后再清除对象映射。
  req->send();
}

// 允许镜像从未启用日志或此前已经删掉日志。
template<typename I>
void RemoveRequest<I>::handle_journal_remove(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 除缺失外的删除错误会阻断后续回收。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to remove image journal: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  } else {
    r = 0;
  }

  // 日志已处理，继续移除当前版本的映射。
  send_object_map_remove();
}

// 无需重新打开镜像即可按编号删除对象映射。
template<typename I>
void RemoveRequest<I>::send_object_map_remove() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_object_map_remove>(this);

  // 映射接口使用无快照标识生成当前版本的对象名。
  int r = ObjectMap<>::aio_remove(m_ioctx,
				  m_image_id,
                                  rados_completion);
  // 提交成功后交给映射删除回调判断是否继续。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 依据映射删除状态决定能否清理复制记录。
template<typename I>
void RemoveRequest<I>::handle_object_map_remove(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 此处返回的是映射错误，映射不存在则允许继续。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to remove image journal: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  } else {
    r = 0;
  }

  // 映射已移除或原本未启用，转向池级复制记录。
  mirror_image_remove();
}

// 清除池级复制配置中与镜像编号对应的记录。
template<typename I>
void RemoveRequest<I>::mirror_image_remove() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectWriteOperation op;
  // 只移除该镜像的条目，保留其他镜像共用的配置对象。
  cls_client::mirror_image_remove(&op, m_image_id);

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_mirror_image_remove>(this);
  // 将变更提交到元数据池的复制配置对象。
  int r = m_ioctx.aio_operate(RBD_MIRRORING, rados_completion, &op);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 处理复制记录缺失和回收站已撤销名称两种情况。
template<typename I>
void RemoveRequest<I>::handle_mirror_image_remove(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 记录不存在或服务端不支持时可继续，其他失败原样返回。
  if (r < 0 && r != -ENOENT && r != -EOPNOTSUPP) {
    lderr(m_cct) << "failed to remove mirror image state: "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 回收站路径不再触碰原名称，避免影响同名新镜像。
  if (m_from_trash_remove) {
    // both the id object and the directory entry have been removed in
    // a previous call to trash_move.
    finish(0);
    return;
  }

  // 普通删除仍需移除按名称查找编号的入口。
  remove_id_object();
}

// 根据打开时确认的格式或未知状态选择目录清理方式。
template<typename I>
void RemoveRequest<I>::remove_image() {
  ldout(m_cct, 20) << dendl;

  // 未知格式与旧格式都先尝试旧目录，只有前者允许失败后回退。
  if (m_old_format || m_unknown_format) {
    remove_v1_image();
  } else {
    // 已确认新格式时直接按编号清理附属对象。
    remove_v2_image();
  }
}

// 通过工作队列执行同步旧目录删除，避免阻塞当前回调。
template<typename I>
void RemoveRequest<I>::remove_v1_image() {
  ldout(m_cct, 20) << dendl;

  // 延迟到工作线程按镜像名删除旧目录键。
  Context *ctx = new LambdaContext([this] (int r) {
      r = tmap_rm(m_ioctx, m_image_name);
      // 以实际删除结果决定是否还要尝试新格式。
      handle_remove_v1_image(r);
    });

  // 入队只触发任务，最终结果由队列中的函数回传。
  m_op_work_queue->queue(ctx, 0);
}

// 判定旧目录操作能否作为整次删除的结果。
template<typename I>
void RemoveRequest<I>::handle_remove_v1_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 旧目录成功删除该名称时按旧格式处理。
  m_old_format = (r == 0);
  // 已确定旧格式时即使出错也不尝试新格式。
  if (r == 0 || (r < 0 && !m_unknown_format)) {
    if (r < 0 && r != -ENOENT) {
      lderr(m_cct) << "error removing image from v1 directory: "
                   << cpp_strerror(r) << dendl;
    }

    // 直接上报旧目录结果，此处不再读取首次删头保存的错误。
    m_on_finish->complete(r);
    delete this;
    return;
  }

  // 未知格式的旧目录尝试失败后转入新格式路径。
  if (!m_old_format) {
    remove_v2_image();
  }
}

// 补齐缺失标识，再按新格式回收头和附属对象。
template<typename I>
void RemoveRequest<I>::remove_v2_image() {
  ldout(m_cct, 20) << dendl;

  // 只有名称时先正向查询镜像编号。
  if (m_image_id.empty()) {
    dir_get_image_id();
    return;
  } else if (m_image_name.empty()) {
    // 只有编号时反查名称，回收站镜像可能已无目录项。
    dir_get_image_name();
    return;
  }

  // 标识齐全即可进入统一的新格式删头步骤。
  remove_header_v2();
  return;
}

// 按名称查询新格式目录中的编号。
template<typename I>
void RemoveRequest<I>::dir_get_image_id() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 编号用于构造头、日志和对象映射的名称。
  librbd::cls_client::dir_get_id_start(&op, m_image_name);

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_dir_get_image_id>(this);
  // 清空响应后异步读目录，回调负责解码。
  m_out_bl.clear();
  int r = m_ioctx.aio_operate(RBD_DIRECTORY, rados_completion, &op, &m_out_bl);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 编号查询允许目录已缺失，其他错误无法继续。
template<typename I>
void RemoveRequest<I>::handle_dir_get_image_id(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 非缺失错误直接交付，不用不可信的查询结果删头。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error fetching image id: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 只有成功响应才包含可解码的镜像编号。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    // 将解出的编号保存在请求中，供后续各阶段复用。
    r = librbd::cls_client::dir_get_id_finish(&iter, &m_image_id);
    // 解码失败时终止，避免按损坏的标识清理。
    if (r < 0) {
      finish(r);
      return;
    }
  }

  // 目录项缺失时也会到这里，此时编号可能仍为空。
  remove_header_v2();
}

// 按稳定编号反查镜像的目录名称。
template<typename I>
void RemoveRequest<I>::dir_get_image_name() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 获取后续普通删除所需的编号对象名称依据。
  librbd::cls_client::dir_get_name_start(&op, m_image_id);

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_dir_get_image_name>(this);
  // 复用响应缓冲区异步查询目录反向索引。
  m_out_bl.clear();
  int r = m_ioctx.aio_operate(RBD_DIRECTORY, rados_completion, &op, &m_out_bl);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 反查不到名称仍可用已有编号删除头。
template<typename I>
void RemoveRequest<I>::handle_dir_get_image_name(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 除目录项缺失外的错误均提前返回。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error fetching image name: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 查询成功时才尝试读取编码名称。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    // 保存查得的名称，后续移除编号对象时使用。
    r = librbd::cls_client::dir_get_name_finish(&iter, &m_image_name);
    // 无法解码名称时不能继续按名称清理。
    if (r < 0) {
      finish(r);
      return;
    }
  }

  // 即使名称仍为空，已知编号也可用于删除头。
  remove_header_v2();
}

// 普通删除在撤销目录前先移除编号对象。
template<typename I>
void RemoveRequest<I>::remove_id_object() {
  ldout(m_cct, 20) << dendl;

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_remove_id_object>(this);
  // 由名称构造编号对象名，在元数据池提交删除。
  int r = m_ioctx.aio_remove(util::id_obj_name(m_image_name), rados_completion);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 已经没有编号对象也需要继续检查目录。
template<typename I>
void RemoveRequest<I>::handle_remove_id_object(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 除缺失外的错误直接返回，目录项暂时保留。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error removing id object: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 编号对象已处理，最后移除目录索引。
  dir_remove_image();
}

// 以名称和编号配对删除新格式目录中的双向记录。
template<typename I>
void RemoveRequest<I>::dir_remove_image() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectWriteOperation op;
  // 由对象类核对对应关系，避免撤销不匹配的目录项。
  librbd::cls_client::dir_remove_image(&op, m_image_name, m_image_id);

  using klass = RemoveRequest<I>;
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_dir_remove_image>(this);
  // 目录更新完成后才向普通删除的调用方返回。
  int r = m_ioctx.aio_operate(RBD_DIRECTORY, rados_completion, &op);
  ceph_assert(r == 0);
  rados_completion->release();
}

// 最后一次目录操作决定普通新格式删除的返回值。
template<typename I>
void RemoveRequest<I>::handle_dir_remove_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 目录项缺失仅免于报错日志，返回码仍然保留。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error removing image from v2 directory: "
                 << cpp_strerror(r) << dendl;
  }

  // 原样传递目录结果，包括条目不存在的情况。
  finish(r);
}

// 对汇合到此处的路径通知一次并销毁请求。
template<typename I>
void RemoveRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 回调可能唤醒同步调用方或继续克隆回滚，随后不再访问借用资源。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::RemoveRequest<librbd::ImageCtx>;
