// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/dout.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "librbd/Utils.h"
#include "common/Timer.h"
#include "journal/Settings.h"
#include "librbd/journal/CreateRequest.h"
#include "librbd/journal/RemoveRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Journal::CreateRequest: "

namespace librbd {

using util::create_context_callback;

namespace journal {

// 保存异步建日志所需的布局和身份，头对象始终由传入的池上下文定位。
template<typename I>
CreateRequest<I>::CreateRequest(IoCtx &ioctx, const std::string &imageid,
                                uint8_t order, uint8_t splay_width,
                                const std::string &object_pool,
                                uint64_t tag_class, TagData &tag_data,
                                const std::string &client_id,
                                ContextWQ *op_work_queue,
                                Context *on_finish)
  : m_ioctx(ioctx), m_image_id(imageid), m_order(order),
    m_splay_width(splay_width), m_object_pool(object_pool),
    m_tag_class(tag_class), m_tag_data(tag_data), m_image_client_id(client_id),
    m_op_work_queue(op_work_queue), m_on_finish(on_finish) {
  // 保留池所属的集群上下文，稍后据此查找共享计时器。
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
}

// 在分配日志实例前排除本层能识别的非法布局。
template<typename I>
void CreateRequest<I>::send() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 本层允许指数到 64，底层 Journaler::create 仍会拒绝大于 26 的值。
  if (m_order > 64 || m_order < 12) {
    lderr(m_cct) << "order must be in the range [12, 64]" << dendl;
    // 此时尚未触碰日志头，可直接报告范围错误。
    complete(-EDOM);
    return;
  }
  // 轮写宽度为零时没有可接收条目的对象。
  if (m_splay_width == 0) {
    complete(-EINVAL);
    return;
  }

  // 初检通过再解析数据池。
  get_pool_id();
}

// 只为显式指定的数据池打开临时上下文。
template<typename I>
void CreateRequest<I>::get_pool_id() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 空池名保留编号 -1，让底层复用日志头所在池。
  if (m_object_pool.empty()) {
    create_journal();
    return;
  }

  // 从元数据上下文取得同一集群的连接。
  librados::Rados rados(m_ioctx);
  IoCtx data_ioctx;
  // 按名称打开已有池以查询编号。
  int r = rados.ioctx_create(m_object_pool.c_str(), data_ioctx);
  // 打开失败不能回退到默认池，也无需删除日志。
  if (r != 0) {
    lderr(m_cct) << "failed to create journal: "
                 << "error opening journal object pool '" << m_object_pool
                 << "': " << cpp_strerror(r) << dendl;
    complete(r);
    return;
  }
  // 临时上下文沿用镜像命名空间。
  data_ioctx.set_namespace(m_ioctx.get_namespace());

  // 仅保留数字编号，临时上下文可随本函数退出。
  m_pool_id = data_ioctx.get_id();
  // 仍通过原元数据上下文创建头。
  create_journal();
}

// 建立短期日志实例并提交不可变布局。
template<typename I>
void CreateRequest<I>::create_journal() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 共享计时器和对应互斥锁须配对传入。
  ImageCtx::get_timer_instance(m_cct, &m_timer, &m_timer_lock);
  // 镜像标识定位头对象，客户端标识用于后续注册。
  m_journaler = new Journaler(m_op_work_queue, m_timer, m_timer_lock, m_ioctx,
                              m_image_id, m_image_client_id, {}, nullptr);

  using klass = CreateRequest<I>;
  // 将头创建结果交给下一阶段，底层参数检查也可能同步回调。
  Context *ctx = create_context_callback<klass, &klass::handle_create_journal>(this);

  // 此步尚未建立打开路径所需的客户端记录。
  m_journaler->create(m_order, m_splay_width, m_pool_id, ctx);
}

// 根据头创建结果选择分配标签或关闭后尝试清理。
template<typename I>
Context *CreateRequest<I>::handle_create_journal(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 所有负值都走回滚路径，这里不区分头是否实际写入。
  if (*result < 0) {
    lderr(m_cct) << "failed to create journal: " << cpp_strerror(*result) << dendl;
    shut_down_journaler(*result);
    return nullptr;
  }

  // 在已建的头上分配首个标签。
  allocate_journal_tag();
  return nullptr;
}

// 编码首个日志时期的所有权信息。
template<typename I>
void CreateRequest<I>::allocate_journal_tag() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_journal_tag>(this);

  // 直接采用上层选定的本地或远端身份。
  encode(m_tag_data, m_bl);
  // 接收实际类别，不能把申请新类别的哨兵值写进客户端记录。
  m_journaler->allocate_tag(m_tag_class, m_bl, &m_tag, ctx);
}

// 确认标签已分配才允许客户端引用它。
template<typename I>
Context *CreateRequest<I>::handle_journal_tag(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 分配失败可能留下头对象，保存错误并关闭。
  if (*result < 0) {
    lderr(m_cct) << "failed to allocate tag: " << cpp_strerror(*result) << dendl;
    shut_down_journaler(*result);
    return nullptr;
  }

  // 后续由注册回调推进，当前回调不完成上层。
  register_client();
  return nullptr;
}

// 按打开时所需的变体格式登记镜像客户端。
template<typename I>
void CreateRequest<I>::register_client() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 清除标签字节，避免两种编码串接。
  m_bl.clear();
  // 将实际类别写入镜像客户端元数据，供打开时筛选标签。
  encode(ClientData{ImageClientMeta{m_tag.tag_class}}, m_bl);

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_register_client>(this);

  // 注册身份取自构造日志实例时传入的客户端标识。
  m_journaler->register_client(m_bl, ctx);
}

// 以注册结果结束创建阶段。
template<typename I>
Context *CreateRequest<I>::handle_register_client(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 此处失败时头和首个标签可能都已存在。
  if (*result < 0) {
    lderr(m_cct) << "failed to register client: " << cpp_strerror(*result) << dendl;
  }

  // 成功也要先关闭临时实例再通知上层。
  shut_down_journaler(*result);
  return nullptr;
}

// 将创建结果与即将收到的关闭结果分开保存。
template<typename I>
void CreateRequest<I>::shut_down_journaler(int r) {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 回滚后仍须返回原创建错误。
  m_r_saved = r;

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_journaler_shutdown>(this);

  // 等关闭回调到达再释放日志实例。
  m_journaler->shut_down(ctx);
}

// 关闭失败只记日志，是否删除由创建结果决定。
template<typename I>
Context *CreateRequest<I>::handle_journaler_shutdown(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  if (*result < 0) {
    lderr(m_cct) << "failed to shut down journaler: " << cpp_strerror(*result) << dendl;
  }

  // 在可能重新打开同一日志前释放旧实例。
  delete m_journaler;

  // 注册成功时不因关闭报错而删除日志。
  if (!m_r_saved) {
    complete(0);
    return nullptr;
  }

  // there was an error during journal creation, so we rollback
  // what ever was done. the easiest way to do this is to invoke
  // journal remove state machine, although it's not the most
  // cleanest approach when it comes to redundancy, but that's
  // ok during the failure path.
  // 等删除回调到达再交回上层。
  remove_journal();
  return nullptr;
}

// 复用正常删除流程处理各阶段可能留下的日志。
template<typename I>
void CreateRequest<I>::remove_journal() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_remove_journal>(this);

  // 用同一池、镜像及客户端标识重新定位日志。
  RemoveRequest<I> *req = RemoveRequest<I>::create(
    m_ioctx, m_image_id, m_image_client_id, m_op_work_queue, ctx);
  // 删除请求自行释放，结果回到本请求。
  req->send();
}

// 清理失败也保留最初的失败原因。
template<typename I>
Context *CreateRequest<I>::handle_remove_journal(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 删除失败可能留下日志，本层不再重试。
  if (*result < 0) {
    lderr(m_cct) << "error cleaning up journal after creation failed: "
                 << cpp_strerror(*result) << dendl;
  }

  // 回滚成功不能覆盖创建错误。
  complete(m_r_saved);
  return nullptr;
}

// 汇合参数校验、建成和回滚三条返回路径。
template<typename I>
void CreateRequest<I>::complete(int r) {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  if (r == 0) {
    ldout(m_cct, 20) << "done." << dendl;
  }

  // 先交付结果，再释放请求持有的编码和标签数据。
  m_on_finish->complete(r);
  delete this;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::CreateRequest<librbd::ImageCtx>;
