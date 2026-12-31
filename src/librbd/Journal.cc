// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/Journal.h"
#include "include/rados/librados.hpp"
#include "common/AsyncOpTracker.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "cls/journal/cls_journal_types.h"
#include "journal/Journaler.h"
#include "journal/Policy.h"
#include "journal/ReplayEntry.h"
#include "journal/Settings.h"
#include "journal/Utils.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/journal/CreateRequest.h"
#include "librbd/journal/DemoteRequest.h"
#include "librbd/journal/ObjectDispatch.h"
#include "librbd/journal/OpenRequest.h"
#include "librbd/journal/RemoveRequest.h"
#include "librbd/journal/ResetRequest.h"
#include "librbd/journal/Replay.h"
#include "librbd/journal/PromoteRequest.h"

#include <boost/scope_exit.hpp>
#include <utility>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Journal: "

namespace librbd {

using util::create_async_context_callback;
using util::create_context_callback;
using journal::util::C_DecodeTag;
using journal::util::C_DecodeTags;
using io::Extents;

namespace {

// TODO: once journaler is 100% async and converted to ASIO, remove separate
// threads and reuse librbd's AsioEngine
// 每个集群上下文共用一个单线程日志池，与镜像的异步操作队列分开。
class ThreadPoolSingleton : public ThreadPool {
public:
  // 由线程池持有，供底层日志器和元数据通知排队。
  ContextWQ *work_queue;

  // 绑定单个工作线程，并用镜像操作超时配置监测队列。
  explicit ThreadPoolSingleton(CephContext *cct)
    : ThreadPool(cct, "librbd::Journal", "tp_librbd_journ", 1),
      work_queue(new ContextWQ("librbd::journal::work_queue",
                               ceph::make_timespan(
                                 cct->_conf.get_val<uint64_t>("rbd_op_thread_timeout")),
                               this)) {
    // 队列绑定完成后启动消费者。
    start();
  }
  // 等待队列排空后才拆除队列和线程。
  ~ThreadPoolSingleton() override {
    // 保持工作线程运行，直到已有任务全部处理完。
    work_queue->drain();
    delete work_queue;

    // 队列已释放，此时停止线程池。
    stop();
  }
};

// 用临时日志器异步判断最新标签是否归本地所有。
template <typename I>
struct C_IsTagOwner : public Context {
  // 借用定位日志元数据的池上下文。
  librados::IoCtx &io_ctx;
  // 保存镜像标识副本，供跨回调查询使用。
  std::string image_id;
  // 仅查询成功才写入调用方提供的布尔值。
  bool *is_tag_owner;
  // 在镜像操作队列交付结果并清理临时日志器。
  asio::ContextWQ *op_work_queue;
  // 最终接收查询结果码的上下文。
  Context *on_finish;

  // 沿池上下文取得集群环境。
  CephContext *cct = nullptr;
  // 单独分配，移交给排队的回调销毁。
  Journaler *journaler;
  // 暂存日志头中的镜像客户端记录。
  cls::journal::Client client;
  // 解码后提供查找标签所需的类别。
  journal::ImageClientMeta client_meta;
  // 保存选中标签的事务号，初始尚无记录。
  uint64_t tag_tid = 0;
  // 用解码出的镜像站点标识判断归属。
  journal::TagData tag_data;

  // 创建独立的查询环境，无需镜像已打开日志。
  C_IsTagOwner(librados::IoCtx &io_ctx, const std::string &image_id,
               bool *is_tag_owner, asio::ContextWQ *op_work_queue,
               Context *on_finish)
    : io_ctx(io_ctx), image_id(image_id), is_tag_owner(is_tag_owner),
      op_work_queue(op_work_queue), on_finish(on_finish),
      cct(reinterpret_cast<CephContext*>(io_ctx.cct())),
      journaler(new Journaler(io_ctx, image_id, Journal<>::IMAGE_CLIENT_ID,
                              {}, nullptr)) {
  }

  // 将归属判断与临时日志器的清理转到不同阶段。
  void finish(int r) override {
    ldout(cct, 20) << this << " C_IsTagOwner::" << __func__ << ": r=" << r
		   << dendl;
    // 查询失败时不改写布尔输出。
    if (r < 0) {
      lderr(cct) << this << " C_IsTagOwner::" << __func__ << ": "
                 << "failed to get tag owner: " << cpp_strerror(r) << dendl;
    } else {
      // 只有本地专用标识才表示本地持有标签。
      *is_tag_owner = (tag_data.mirror_uuid == Journal<>::LOCAL_MIRROR_UUID);
    }

    // 复制两个指针，排队的闭包不再依赖当前上下文。
    Journaler *journaler = this->journaler;
    Context *on_finish = this->on_finish;
    auto ctx = new LambdaContext(
      [journaler, on_finish](int r) {
	// 先通知查询方，再释放临时日志器。
	on_finish->complete(r);
	delete journaler;
      });
    // 将原始结果转到镜像操作队列，离开日志回调栈。
    op_work_queue->queue(ctx, r);
  }
};

// 查询实际站点标识，保留本地、远端和孤立状态的差别。
struct C_GetTagOwner : public Context {
  // 成功时写入调用方提供的字符串。
  std::string *mirror_uuid;
  // 负责通知归属查询已经结束。
  Context *on_finish;

  // 内嵌临时日志器，随查询上下文销毁。
  Journaler journaler;
  // 保存查询得到的原始客户端记录。
  cls::journal::Client client;
  // 存放用于筛选标签的客户端元数据。
  journal::ImageClientMeta client_meta;
  // 与解码后的标签内容配套的编号。
  uint64_t tag_tid = 0;
  // 当前站点标识从该标签数据中提取。
  journal::TagData tag_data;

  // 使用镜像客户端身份读取指定镜像的日志。
  C_GetTagOwner(librados::IoCtx &io_ctx, const std::string &image_id,
                std::string *mirror_uuid, Context *on_finish)
    : mirror_uuid(mirror_uuid), on_finish(on_finish),
      journaler(io_ctx, image_id, Journal<>::IMAGE_CLIENT_ID, {}, nullptr) {
  }

  // 成功才发布站点标识，失败只返回错误码。
  virtual void finish(int r) {
    if (r >= 0) {
      *mirror_uuid = tag_data.mirror_uuid;
    }
    // 写完输出后唤醒查询方。
    on_finish->complete(r);
  }
};

// 先读取镜像客户端的标签类别，再按类别查询标签。
template <typename J>
struct GetTagsRequest {
  // 解码标签时使用的集群环境。
  CephContext *cct;
  // 借用外层查询持有的日志器。
  J *journaler;
  // 底层读取客户端记录的输出位置。
  cls::journal::Client *client;
  // 保存通过类型检查的镜像元数据。
  journal::ImageClientMeta *client_meta;
  // 接收标签解码器选中的事务号。
  uint64_t *tag_tid;
  // 接收该编号对应的归属与前驱信息。
  journal::TagData *tag_data;
  // 两阶段共享的唯一完成出口。
  Context *on_finish;

  // 标签解码器发布编号和内容时使用的请求私有锁。
  ceph::mutex lock = ceph::make_mutex("lock");

  // 绑定外层提供的结果存储，查询期间这些地址必须有效。
  GetTagsRequest(CephContext *cct, J *journaler, cls::journal::Client *client,
                 journal::ImageClientMeta *client_meta, uint64_t *tag_tid,
                 journal::TagData *tag_data, Context *on_finish)
    : cct(cct), journaler(journaler), client(client), client_meta(client_meta),
      tag_tid(tag_tid), tag_data(tag_data), on_finish(on_finish) {
  }

  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_CLIENT * * * * * * * * * * * *
   *    |                             *
   *    v                             *
   * GET_TAGS * * * * * * * * * * * * * (error)
   *    |                             *
   *    v                             *
   * <finish> * * * * * * * * * * * * *
   *
   * @endverbatim
   */

  // 从读取客户端开始，不能预设标签类别。
  void send() {
    send_get_client();
  }

  // 异步读取本地镜像客户端的注册信息。
  void send_get_client() {
    ldout(cct, 20) << __func__ << dendl;

    // 读取回调负责校验记录并启动标签查询。
    auto ctx = new LambdaContext(
      [this](int r) {
        handle_get_client(r);
      });
    // 以镜像客户端标识选择记录，结果直接写入外层缓冲。
    journaler->get_client(Journal<ImageCtx>::IMAGE_CLIENT_ID, client, ctx);
  }

  // 解码并验证客户端类型，避免按错误类别查询。
  void handle_get_client(int r) {
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    // 客户端读取失败时直接结束两阶段请求。
    if (r < 0) {
      complete(r);
      return;
    }

    librbd::journal::ClientData client_data;
    auto bl_it = client->data.cbegin();
    try {
      // 将不透明的客户端数据解析为带类型的记录。
      decode(client_data, bl_it);
    // 编码损坏时以消息格式错误结束。
    } catch (const buffer::error &err) {
      lderr(cct) << this << " OpenJournalerRequest::" << __func__ << ": "
                 << "failed to decode client data" << dendl;
      complete(-EBADMSG);
      return;
    }

    // 从变体中取镜像客户端专有字段。
    journal::ImageClientMeta *image_client_meta =
      std::get_if<journal::ImageClientMeta>(&client_data.client_meta);
    // 可解码但类型不符时返回参数错误。
    if (image_client_meta == nullptr) {
      lderr(cct) << this << " OpenJournalerRequest::" << __func__ << ": "
                 << "failed to get client meta" << dendl;
      complete(-EINVAL);
      return;
    }
    // 复制结果，避免后续异步引用局部解码对象。
    *client_meta = *image_client_meta;

    // 已取得标签类别，可以发起第二次读取。
    send_get_tags();
  }

  // 在对应类别中查找标签并通过解码回调发布结果。
  void send_get_tags() {
    ldout(cct, 20) << __func__ << dendl;

    // 将解码后的结果交还本请求收尾。
    auto ctx = new LambdaContext(
      [this](int r) {
        handle_get_tags(r);
      });
    // 解码器持有原始标签列表，并在私有锁下填写输出。
    C_DecodeTags *tags_ctx = new C_DecodeTags(cct, &lock, tag_tid, tag_data,
                                              ctx);
    // 查询范围限定为镜像客户端记录的类别。
    journaler->get_tags(client_meta->tag_class, &tags_ctx->tags, tags_ctx);
  }

  // 标签读取或解码错误原样传回外层。
  void handle_get_tags(int r) {
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    complete(r);
  }

  // 先通知持有输出的外层上下文，再释放查询对象。
  void complete(int r) {
    on_finish->complete(r);
    delete this;
  }
};

// 为两种归属查询共用同一套客户端校验和标签读取流程。
template <typename J>
void get_tags(CephContext *cct, J *journaler,
              cls::journal::Client *client,
              journal::ImageClientMeta *client_meta,
              uint64_t *tag_tid, journal::TagData *tag_data,
              Context *on_finish) {
  ldout(cct, 20) << __func__ << dendl;

  // 查询状态跨两次异步读取保存，由最终完成路径删除。
  GetTagsRequest<J> *req =
    new GetTagsRequest<J>(cct, journaler, client, client_meta, tag_tid,
                          tag_data, on_finish);
  // 发送后调用方通过回调取结果。
  req->send();
}

// 将站点和前驱编码为标签，提供等待分配结束的同步封装。
template <typename J>
int allocate_journaler_tag(CephContext *cct, J *journaler,
                           uint64_t tag_class,
                           const journal::TagPredecessor &predecessor,
                           const std::string &mirror_uuid,
                           cls::journal::Tag *new_tag) {
  journal::TagData tag_data;
  // 新标签同时描述归属及其与上一段历史的衔接点。
  tag_data.mirror_uuid = mirror_uuid;
  tag_data.predecessor = predecessor;

  bufferlist tag_bl;
  // 把两项信息编码成底层分配接口接受的载荷。
  encode(tag_data, tag_bl);

  C_SaferCond allocate_tag_ctx;
  // 指定类别并让底层填写分配出的完整标签。
  journaler->allocate_tag(tag_class, tag_bl, new_tag, &allocate_tag_ctx);

  // 等待分配结束，使栈上完成条件在回调前保持有效。
  int r = allocate_tag_ctx.wait();
  // 底层失败时原样返回错误，不能使用输出标签。
  if (r < 0) {
    lderr(cct) << __func__ << ": "
               << "failed to allocate tag: " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

} // anonymous namespace

// client id for local image
// 空客户端编号用于读取本地镜像的注册记录。
template <typename I>
const std::string Journal<I>::IMAGE_CLIENT_ID("");

// mirror uuid to use for local images
// 在标签归属字段中，空字符串表示本地站点。
template <typename I>
const std::string Journal<I>::LOCAL_MIRROR_UUID("");

// mirror uuid to use for orphaned (demoted) images
// 降级后用专用标识区分无主与本地所有。
template <typename I>
const std::string Journal<I>::ORPHAN_MIRROR_UUID("<orphan>");

template <typename I>
std::ostream &operator<<(std::ostream &os,
                         const typename Journal<I>::State &state) {
  switch (state) {
  case Journal<I>::STATE_UNINITIALIZED:
    os << "Uninitialized";
    break;
  case Journal<I>::STATE_INITIALIZING:
    os << "Initializing";
    break;
  case Journal<I>::STATE_REPLAYING:
    os << "Replaying";
    break;
  case Journal<I>::STATE_FLUSHING_RESTART:
    os << "FlushingRestart";
    break;
  case Journal<I>::STATE_RESTARTING_REPLAY:
    os << "RestartingReplay";
    break;
  case Journal<I>::STATE_FLUSHING_REPLAY:
    os << "FlushingReplay";
    break;
  case Journal<I>::STATE_READY:
    os << "Ready";
    break;
  case Journal<I>::STATE_STOPPING:
    os << "Stopping";
    break;
  case Journal<I>::STATE_CLOSING:
    os << "Closing";
    break;
  case Journal<I>::STATE_CLOSED:
    os << "Closed";
    break;
  default:
    os << "Unknown (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}


// 将底层元数据变更转交日志工作队列，避免在通知栈内刷新。
template <typename I>
void Journal<I>::MetadataListener::handle_update(::journal::JournalMetadata *) {
  auto ctx = new LambdaContext([this](int r) {
    journal->handle_metadata_updated();
  });
  // 入队只触发后续检查，不携带新标签内容。
  journal->m_work_queue->queue(ctx, 0);
}


// 按集群上下文查找或首次创建日志工作线程。
template <typename I>
void Journal<I>::get_work_queue(CephContext *cct, ContextWQ **work_queue) {
  auto thread_pool_singleton =
    &cct->lookup_or_create_singleton_object<ThreadPoolSingleton>(
      "librbd::journal::thread_pool", false, cct);
  // 借出共享队列，单个镜像不负责释放。
  *work_queue = thread_pool_singleton->work_queue;
}

// 构造时只准备调度资源，打开时才创建底层日志器。
template <typename I>
Journal<I>::Journal(I &image_ctx)
  : RefCountedObject(image_ctx.cct),
    m_image_ctx(image_ctx), m_journaler(NULL),
    // 未打开状态尚无可用的重放或追加通道。
    m_state(STATE_UNINITIALIZED),
    m_error_result(0), m_replay_handler(this), m_close_pending(false),
    // 事件编号从零起步，分配时先递增。
    m_event_tid(0),
    m_blocking_writes(false), m_journal_replay(NULL),
    m_metadata_listener(this) {

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << ": ictx=" << &m_image_ctx << dendl;

  // 取得专用日志队列，与镜像操作回调分开调度。
  get_work_queue(cct, &m_work_queue);
  // 同时借用共享定时器和与之配套的锁。
  ImageCtx::get_timer_instance(cct, &m_timer, &m_timer_lock);
}

// 析构要求状态机已收尾，不能靠析构发起异步关闭。
template <typename I>
Journal<I>::~Journal() {
  // 在获取状态锁之前排空队列，让待运行回调能够取得该锁。
  if (m_work_queue != nullptr) {
    m_work_queue->drain();
  }

  // 持锁核对状态、底层对象和所有等待者都已清理。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_UNINITIALIZED || m_state == STATE_CLOSED);
  ceph_assert(m_journaler == NULL);
  ceph_assert(m_journal_replay == NULL);
  ceph_assert(m_wait_for_state_contexts.empty());
}

// 只允许启用日志的可写当前版本使用镜像日志。
template <typename I>
bool Journal<I>::is_journal_supported(I &image_ctx) {
  // 调用方持镜像锁，使特性和快照选择来自同一视图。
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));
  return ((image_ctx.features & RBD_FEATURE_JOURNALING) &&
          !image_ctx.read_only && image_ctx.snap_id == CEPH_NOSNAP);
}

// 同步创建日志，初始标签归本地镜像所有。
template <typename I>
int Journal<I>::create(librados::IoCtx &io_ctx, const std::string &image_id,
                       uint8_t order, uint8_t splay_width,
                       const std::string &object_pool) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 5) << __func__ << ": image=" << image_id << dendl;

  ContextWQ *work_queue;
  // 让创建子请求使用集群共享的日志队列。
  get_work_queue(cct, &work_queue);

  C_SaferCond cond;
  // 初始标签指定本地站点，不需要远端前驱。
  journal::TagData tag_data(LOCAL_MIRROR_UUID);
  // 将对象大小阶数、分散宽度和目标池交给新标签类别的创建请求。
  journal::CreateRequest<I> *req = journal::CreateRequest<I>::create(
    io_ctx, image_id, order, splay_width, object_pool, cls::journal::Tag::TAG_CLASS_NEW,
    tag_data, IMAGE_CLIENT_ID, work_queue, &cond);
  // 启动异步创建，结果写入栈上的完成条件。
  req->send();

  // 等待子请求实际结束并透传错误。
  return cond.wait();
}

// 按镜像标识同步删除日志。
template <typename I>
int Journal<I>::remove(librados::IoCtx &io_ctx, const std::string &image_id) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 5) << __func__ << ": image=" << image_id << dendl;

  ContextWQ *work_queue;
  // 删除过程也借用共享日志工作队列。
  get_work_queue(cct, &work_queue);

  C_SaferCond cond;
  // 用镜像客户端身份创建删除请求。
  journal::RemoveRequest<I> *req = journal::RemoveRequest<I>::create(
    io_ctx, image_id, IMAGE_CLIENT_ID, work_queue, &cond);
  // 发出删除后等待回调，避免提前释放完成条件。
  req->send();

  return cond.wait();
}

// 将重置流程交给子请求，并同步返回结果。
template <typename I>
int Journal<I>::reset(librados::IoCtx &io_ctx, const std::string &image_id) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 5) << __func__ << ": image=" << image_id << dendl;

  ContextWQ *work_queue;
  // 取得驱动重置步骤的共享工作队列。
  get_work_queue(cct, &work_queue);

  C_SaferCond cond;
  // 为重置指定镜像客户端和本地站点标识。
  auto req = journal::ResetRequest<I>::create(io_ctx, image_id, IMAGE_CLIENT_ID,
                                              Journal<>::LOCAL_MIRROR_UUID,
                                              work_queue, &cond);
  // 等待异步重置结束再向调用方返回。
  req->send();

  return cond.wait();
}

// 从已打开镜像提取元数据池、镜像编号和结果队列。
template <typename I>
void Journal<I>::is_tag_owner(I *image_ctx, bool *owner,
                              Context *on_finish) {
  Journal<I>::is_tag_owner(image_ctx->md_ctx, image_ctx->id, owner,
                           image_ctx->op_work_queue, on_finish);
}

// 即使没有常驻日志实例，也能通过临时查询判断本地归属。
template <typename I>
void Journal<I>::is_tag_owner(librados::IoCtx& io_ctx, std::string& image_id,
                              bool *is_tag_owner,
                              asio::ContextWQ *op_work_queue,
                              Context *on_finish) {
  CephContext *cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << __func__ << dendl;

  // 外层上下文持有查询需要的日志器和解码缓冲。
  C_IsTagOwner<I> *is_tag_owner_ctx =  new C_IsTagOwner<I>(
    io_ctx, image_id, is_tag_owner, op_work_queue, on_finish);
  // 两阶段查询完成后再比较站点标识。
  get_tags(cct, is_tag_owner_ctx->journaler, &is_tag_owner_ctx->client,
	   &is_tag_owner_ctx->client_meta, &is_tag_owner_ctx->tag_tid,
	   &is_tag_owner_ctx->tag_data, is_tag_owner_ctx);
}

// 异步返回实际标签所有者，保留远端站点编号。
template <typename I>
void Journal<I>::get_tag_owner(IoCtx& io_ctx, std::string& image_id,
                               std::string *mirror_uuid,
                               asio::ContextWQ *op_work_queue,
                               Context *on_finish) {
  CephContext *cct = static_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << __func__ << dendl;

  // 将输出字符串地址绑定到临时查询上下文。
  auto ctx = new C_GetTagOwner(io_ctx, image_id, mirror_uuid, on_finish);
  // 包装最终通知，使读取结束后在操作队列发布结果。
  get_tags(cct, &ctx->journaler, &ctx->client, &ctx->client_meta, &ctx->tag_tid,
           &ctx->tag_data, create_async_context_callback(op_work_queue, ctx));
}

// 在镜像客户端元数据中持久化重新同步请求。
template <typename I>
int Journal<I>::request_resync(I *image_ctx) {
  CephContext *cct = image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 临时打开指定镜像日志，不借用当前追加实例。
  Journaler journaler(image_ctx->md_ctx, image_ctx->id, IMAGE_CLIENT_ID, {},
                      nullptr);

  // 局部锁供打开请求更新客户端和标签输出。
  ceph::mutex lock = ceph::make_mutex("lock");
  journal::ImageClientMeta client_meta;
  uint64_t tag_tid;
  journal::TagData tag_data;

  C_SaferCond open_ctx;
  // 先取得原客户端元数据，变更时保留其他字段。
  auto open_req = journal::OpenRequest<I>::create(image_ctx, &journaler, &lock,
                                                  &client_meta, &tag_tid,
                                                  &tag_data, &open_ctx);
  // 发送后等待打开结果，期间保留栈上输出。
  open_req->send();

  // 安排退出清理，打开或更新出错时同样关闭临时日志器。
  BOOST_SCOPE_EXIT_ALL(&journaler) {
    journaler.shut_down();
  };

  // 打开完成后才能使用解码的客户端信息。
  int r = open_ctx.wait();
  // 打开失败时不写回任何标记。
  if (r < 0) {
    return r;
  }

  // 仅设置请求标记，实际数据同步由消费方启动。
  client_meta.resync_requested = true;

  // 保持原有客户端类型封装并重新编码。
  journal::ClientData client_data(client_meta);
  bufferlist client_data_bl;
  encode(client_data, client_data_bl);

  C_SaferCond update_client_ctx;
  // 将更新后的完整客户端记录写回日志。
  journaler.update_client(client_data_bl, &update_client_ctx);

  // 等待更新确认，不能以发送成功代替标记写入成功。
  r = update_client_ctx.wait();
  // 写回失败向调用方返回底层错误。
  if (r < 0) {
    lderr(cct) << __func__ << ": "
               << "failed to update client: " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 发起非强制提升，能否接管由提升请求判断。
template <typename I>
void Journal<I>::promote(I *image_ctx, Context *on_finish) {
  CephContext *cct = image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 关闭强制选项并将最终回调交给子请求。
  auto promote_req = journal::PromoteRequest<I>::create(image_ctx, false,
                                                        on_finish);
  // 提升异步进行，返回时未必已切换角色。
  promote_req->send();
}

// 将放弃主角色的步骤交给降级请求。
template <typename I>
void Journal<I>::demote(I *image_ctx, Context *on_finish) {
  CephContext *cct = image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 子请求借用当前镜像并负责最终通知。
  auto req = journal::DemoteRequest<I>::create(*image_ctx, on_finish);
  // 发出后通过回调报告降级结果。
  req->send();
}

// 在状态锁下读取瞬时就绪状态，追加策略另行判断。
template <typename I>
bool Journal<I>::is_journal_ready() const {
  std::lock_guard locker{m_lock};
  return (m_state == STATE_READY);
}

// 为未持状态锁的调用方提供重放状态查询。
template <typename I>
bool Journal<I>::is_journal_replaying() const {
  std::lock_guard locker{m_lock};
  return is_journal_replaying(m_lock);
}

// 已持锁时将重放、排空和重建阶段一起视为重放中。
template <typename I>
bool Journal<I>::is_journal_replaying(const ceph::mutex &) const {
  // 要求沿用调用方的状态锁，避免递归加锁。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  return (m_state == STATE_REPLAYING ||
          m_state == STATE_FLUSHING_REPLAY ||
          m_state == STATE_FLUSHING_RESTART ||
          m_state == STATE_RESTARTING_REPLAY);
}

// 同时核对日志状态与镜像策略，决定写请求是否生成事件。
template <typename I>
bool Journal<I>::is_journal_appending() const {
  // 外层镜像锁稳定策略，内层日志锁保护状态读取。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  std::lock_guard locker{m_lock};
  // 即使日志就绪，禁用追加的策略仍会阻止记账。
  return (m_state == STATE_READY &&
          !m_image_ctx.get_journal_policy()->append_disabled());
}

// 等候日志到达稳定状态，实际通知经镜像队列执行。
template <typename I>
void Journal<I>::wait_for_journal_ready(Context *on_ready) {
  // 先包装回调，避免在状态锁内直接调用外部代码。
  on_ready = create_async_context_callback(m_image_ctx, on_ready);

  // 将检查和登记放在同一临界区，避免错过就绪转换。
  std::lock_guard locker{m_lock};
  // 已就绪时直接提交保存的状态结果。
  if (m_state == STATE_READY) {
    on_ready->complete(m_error_result);
  } else {
    // 过渡中由下一次进入就绪或关闭状态的路径唤醒。
    wait_for_steady_state(on_ready);
  }
}

// 安装对象分发层并启动日志打开与历史重放。
template <typename I>
void Journal<I>::open(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 让完成适配器持有日志引用，覆盖异步打开期间。
  on_finish = create_context_callback<Context>(on_finish, this);

  // 将外部通知移出状态锁所在的回调栈。
  on_finish = create_async_context_callback(m_image_ctx, on_finish);

  // inject our handler into the object dispatcher chain
  // 对象请求随后可凭日志事务号等待记录或报告区间完成。
  m_image_ctx.io_object_dispatcher->register_dispatch(
    journal::ObjectDispatch<I>::create(&m_image_ctx, this));

  // 在状态锁下串行登记打开等待者和启动初始化。
  std::lock_guard locker{m_lock};
  // 只能从尚未初始化的实例开始首次打开。
  ceph_assert(m_state == STATE_UNINITIALIZED);
  // 先登记，避免漏掉打开错误导致的关闭通知。
  wait_for_steady_state(on_finish);
  // 创建底层日志器，重放收尾后才有机会转入就绪。
  create_journaler();
}

// 先通知监听者，最终在日志停止后卸下对象分发层。
template <typename I>
void Journal<I>::close(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 延长日志寿命直到分发层退出并完成外部通知。
  on_finish = create_context_callback<Context>(on_finish, this);

  // 将对象层清理挂到状态机完成之后。
  on_finish = new LambdaContext([this, on_finish](int r) {
      // remove our handler from object dispatcher chain - preserve error
      // 捕获日志结果，卸载层的返回值不覆盖它。
      auto ctx = new LambdaContext([on_finish, r](int _) {
          on_finish->complete(r);
        });
      // 等日志层退出后才能交付关闭结果。
      m_image_ctx.io_object_dispatcher->shut_down_dispatch(
        io::OBJECT_DISPATCH_LAYER_JOURNAL, ctx);
    });
  // 将卸载动作转到镜像操作队列，避免持状态锁调用分发器。
  on_finish = create_async_context_callback(m_image_ctx, on_finish);

  // 使用可释放的状态锁，以便等待并在锁外通知。
  std::unique_lock locker{m_lock};
  // 若刷新正在使用监听者快照，等待它归还通知权。
  m_listener_cond.wait(locker, [this] { return !m_listener_notify; });

  // 复制集合并标记通知中，移除者必须等本轮结束。
  Listeners listeners(m_listeners);
  m_listener_notify = true;
  // 锁外逐一通知关闭，避免监听者回调占用状态锁。
  locker.unlock();
  for (auto listener : listeners) {
    listener->handle_close();
  }

  // 重取锁再清除通知标记，唤醒移除者及其他通知者。
  locker.lock();
  m_listener_notify = false;
  m_listener_cond.notify_all();

  // 尚未启动的日志不能走关闭流程。
  ceph_assert(m_state != STATE_UNINITIALIZED);
  // 已关闭时沿用保存的结果，仍经包装回调拆除分发层。
  if (m_state == STATE_CLOSED) {
    on_finish->complete(m_error_result);
    return;
  }

  // 就绪时主动停止追加，其他过渡阶段由已有回调收尾。
  if (m_state == STATE_READY) {
    stop_recording();
  }

  // 留下延迟关闭标记，重放排空后优先关闭。
  m_close_pending = true;
  // 在同一把锁下登记等待者，直到状态机进入稳态。
  wait_for_steady_state(on_finish);
}

// 对已打开实例直接读取缓存标签，无需另发查询。
template <typename I>
bool Journal<I>::is_tag_owner() const {
  // 在状态锁下判断归属，避免与标签刷新交错。
  std::lock_guard locker{m_lock};
  return is_tag_owner(m_lock);
}

// 已持锁时按站点标识区分本地和远端或无主标签。
template <typename I>
bool Journal<I>::is_tag_owner(const ceph::mutex &) const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  return (m_tag_data.mirror_uuid == LOCAL_MIRROR_UUID);
}

// 在锁内复制当前标签编号，返回后可能继续更新。
template <typename I>
uint64_t Journal<I>::get_tag_tid() const {
  std::lock_guard locker{m_lock};
  return m_tag_tid;
}

// 在锁内复制标签内容，调用方不借用可变内部对象。
template <typename I>
journal::TagData Journal<I>::get_tag_data() const {
  std::lock_guard locker{m_lock};
  return m_tag_data;
}

// 为本地新标签寻找可衔接的上一提交位置。
template <typename I>
void Journal<I>::allocate_local_tag(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  journal::TagPredecessor predecessor;
  // 前驱也属于本地，位置缺失时保留默认无效标记。
  predecessor.mirror_uuid = LOCAL_MIRROR_UUID;
  {
    // 在同一把锁下核实所有者并读取客户端缓存。
    std::lock_guard locker{m_lock};
    // 仅当前已持有标签的本地实例能走这条快捷路径。
    ceph_assert(m_journaler != nullptr && is_tag_owner(m_lock));

    cls::journal::Client client;
    // 从镜像客户端缓存中提取已提交位置。
    int r = m_journaler->get_cached_client(IMAGE_CLIENT_ID, &client);
    // 查询失败不能构造可靠前驱，经操作队列返回错误。
    if (r < 0) {
      lderr(cct) << this << " " << __func__ << ": "
                 << "failed to retrieve client: " << cpp_strerror(r) << dendl;
      m_image_ctx.op_work_queue->queue(on_finish, r);
      return;
    }

    // since we are primary, populate the predecessor with our known commit
    // position
    ceph_assert(m_tag_data.mirror_uuid == LOCAL_MIRROR_UUID);
    // 有记录时才声明前驱提交点有效。
    if (!client.commit_position.object_positions.empty()) {
      // 取位置列表首项，成对保存标签号与条目号。
      auto position = client.commit_position.object_positions.front();
      predecessor.commit_valid = true;
      predecessor.tag_tid = position.tag_tid;
      predecessor.entry_tid = position.entry_tid;
    }
  }

  // 离开状态锁后调用会自行取锁的分配接口。
  allocate_tag(LOCAL_MIRROR_UUID, predecessor, on_finish);
}

// 编码归属和历史衔接点，异步分配同类新标签。
template <typename I>
void Journal<I>::allocate_tag(const std::string &mirror_uuid,
                              const journal::TagPredecessor &predecessor,
                              Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ":  mirror_uuid=" << mirror_uuid
                 << dendl;

  // 状态锁稳定日志器及其标签类别。
  std::lock_guard locker{m_lock};
  ceph_assert(m_journaler != nullptr);

  journal::TagData tag_data;
  // 站点可以来自调用方，不限于本地。
  tag_data.mirror_uuid = mirror_uuid;
  tag_data.predecessor = predecessor;

  bufferlist tag_bl;
  // 将新归属和前驱位置一起写进标签载荷。
  encode(tag_data, tag_bl);

  // 分配完成后由解码器在同一锁下更新缓存并通知调用方。
  C_DecodeTag *decode_tag_ctx = new C_DecodeTag(cct, &m_lock, &m_tag_tid,
                                                &m_tag_data, on_finish);
  // 在当前类别内申请新编号，由底层填充原始标签。
  m_journaler->allocate_tag(m_tag_class, tag_bl, &decode_tag_ctx->tag,
                            decode_tag_ctx);
}

// 请求持久化已提交的位置，回调接收刷新结果。
template <typename I>
void Journal<I>::flush_commit_position(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 持锁取得有效日志器并发起刷新，完成通知可稍后到达。
  std::lock_guard locker{m_lock};
  ceph_assert(m_journaler != nullptr);
  m_journaler->flush_commit_position(on_finish);
}

// 首次用户刷新可将日志对象从直写切换到批量追加。
template <typename I>
void Journal<I>::user_flushed() {
  // 就绪时原子交换标记，只有首次观察到假值者继续检查配置。
  if (m_state == STATE_READY && !m_user_flushed.exchange(true) &&
      m_image_ctx.config.template get_val<bool>("rbd_journal_object_writethrough_until_flush")) {
    // 获取状态锁以排除与停止追加同时修改批量参数。
    std::lock_guard locker{m_lock};
    // 首次检查后可能开始关闭，必须在锁内复查。
    if (m_state == STATE_READY) {
      CephContext *cct = m_image_ctx.cct;
      ldout(cct, 5) << this << " " << __func__ << dendl;

      ceph_assert(m_journaler != nullptr);
      // 按条目数、累计字节数和等待秒数设置批量刷新阈值。
      m_journaler->set_append_batch_options(
        m_image_ctx.config.template get_val<uint64_t>("rbd_journal_object_flush_interval"),
        m_image_ctx.config.template get_val<Option::size_t>("rbd_journal_object_flush_bytes"),
        m_image_ctx.config.template get_val<double>("rbd_journal_object_flush_age"));
    } else {
      // 若已离开就绪状态，恢复标记以允许后续刷新再次尝试。
      m_user_flushed = false;
    }
  }
}

// 按日志单条载荷上限拆分一个镜像字节区间。
template <typename I>
void Journal<I>::add_write_event_entries(uint64_t offset, size_t length,
                                         const bufferlist &bl,
                                         uint64_t buffer_offset,
                                         Bufferlists *bufferlists) {
  // 单条容量必须在固定编码开销之外还能容纳写数据。
  ceph_assert(m_max_append_size > journal::AioWriteEvent::get_fixed_size());
  // 扣除事件固定部分，得到每片可写的最大字节数。
  const uint64_t max_write_data_size =
    m_max_append_size - journal::AioWriteEvent::get_fixed_size();

  // ensure that the write event fits within the journal entry
  // 剩余长度和片内进度都以当前镜像区间为基准。
  uint64_t bytes_remaining = length;
  uint64_t event_offset = 0;
  // 逐片编码直到本区间耗尽，零长度输入也会进入一次。
  do {
    // 尾片仅取剩余字节，不能越过本区间边界。
    uint64_t event_length = std::min(bytes_remaining, max_write_data_size);

    bufferlist event_bl;
    // 缓冲位置叠加前面各区间已消耗的字节数。
    event_bl.substr_of(bl, buffer_offset + event_offset, event_length);
    // 重放地址则以本区间的镜像偏移为基准。
    journal::EventEntry event_entry(journal::AioWriteEvent(offset + event_offset,
                                                           event_length,
                                                           event_bl),
                                    ceph_clock_now());

    // 每片单独编码，后面仍以同一事务号追踪。
    bufferlists->emplace_back();
    encode(event_entry, bufferlists->back());

    // 两个游标按本片实际字节数同步推进。
    event_offset += event_length;
    bytes_remaining -= event_length;
  } while (bytes_remaining > 0);
}

// 把多个镜像区间对应的连续输入缓冲编码为一组日志条目。
template <typename I>
uint64_t Journal<I>::append_write_event(const Extents &image_extents,
                                        const bufferlist &bl,
                                        bool flush_entry) {
  Bufferlists bufferlists;
  // 输入缓冲从零开始，不能用可能不连续的镜像地址索引。
  uint64_t buffer_offset = 0;
  // 按调用方给定的区间顺序切分写数据。
  for (auto &extent : image_extents) {
    // 同一个镜像区间仍可生成多条日志记录。
    add_write_event_entries(extent.first, extent.second, bl, buffer_offset,
                            &bufferlists);

    // 下一区间紧接当前区间的数据，跳过的是缓冲字节数。
    buffer_offset += extent.second;
  }

  // 用原镜像区间跟踪完成情况，日志切片不改变对象完成边界。
  return append_io_events(journal::EVENT_TYPE_AIO_WRITE, bufferlists,
                          image_extents, flush_entry, 0);
}

// 重复写只记录模式和覆盖长度，无需展开全部字节。
template <typename I>
uint64_t Journal<I>::append_write_same_event(const Extents &image_extents,
                                             const bufferlist &bl,
                                             bool flush_entry) {
  Bufferlists bufferlists;
  // 每段都从同一模式缓冲构造独立事件。
  for (auto &extent : image_extents) {
    journal::EventEntry event_entry(
      journal::AioWriteSameEvent(extent.first, extent.second, bl),
      ceph_clock_now());

    // 按区间顺序保存编码结果。
    bufferlists.emplace_back();
    encode(event_entry, bufferlists.back());
  }

  // 全部重复写条目共用一个待完成区间集合。
  return append_io_events(journal::EVENT_TYPE_AIO_WRITESAME, bufferlists,
                          image_extents, flush_entry, 0);
}

// 为丢弃操作保留镜像范围及以字节表示的处理粒度。
template <typename I>
uint64_t Journal<I>::append_discard_event(const Extents &image_extents,
                                          uint32_t discard_granularity_bytes,
                                          bool flush_entry) {
  Bufferlists bufferlists;
  // 每个区间独立记录，以便重放时恢复相同的丢弃参数。
  for (auto &extent : image_extents) {
    journal::EventEntry event_entry(
      journal::AioDiscardEvent(extent.first, extent.second,
                               discard_granularity_bytes),
      ceph_clock_now());

    // 一段一条编码，不携带被丢弃的数据。
    bufferlists.emplace_back();
    encode(event_entry, bufferlists.back());
  }

  // 将所有丢弃范围交给同一事务汇总。
  return append_io_events(journal::EVENT_TYPE_AIO_DISCARD, bufferlists,
                          image_extents, flush_entry, 0);
}

// 将比较值与待写值按相同边界成对编码。
template <typename I>
uint64_t Journal<I>::append_compare_and_write_event(uint64_t offset,
                                                    size_t length,
                                                    const bufferlist &cmp_bl,
                                                    const bufferlist &write_bl,
                                                    bool flush_entry) {
  // 预留比较写事件的固定头部空间。
  ceph_assert(
    m_max_append_size > journal::AioCompareAndWriteEvent::get_fixed_size());
  uint64_t max_compare_and_write_data_size =
    m_max_append_size - journal::AioCompareAndWriteEvent::get_fixed_size();
  // we need double the size because we store cmp and write buffers
  // 两份等长缓冲共享剩余容量，每份最多占一半。
  max_compare_and_write_data_size /= 2;

  // ensure that the compare and write event fits within the journal entry
  Bufferlists bufferlists;
  uint64_t bytes_remaining = length;
  uint64_t event_offset = 0;
  // 同步推进两份数据，直到覆盖整个比较范围。
  do {
    // 尾片按剩余字节截短，保持两份切片长度相等。
    uint64_t event_length = std::min(bytes_remaining,
                                     max_compare_and_write_data_size);

    bufferlist event_cmp_bl;
    // 提取此片期望看到的原数据。
    event_cmp_bl.substr_of(cmp_bl, event_offset, event_length);
    bufferlist event_write_bl;
    // 在相同位置提取比较成功后应写入的新数据。
    event_write_bl.substr_of(write_bl, event_offset, event_length);
    // 镜像偏移按单份数据进度推进，不能加两倍。
    journal::EventEntry event_entry(
      journal::AioCompareAndWriteEvent(offset + event_offset,
                                       event_length,
                                       event_cmp_bl,
                                       event_write_bl),
      ceph_clock_now());

    // 每个条目同时保留比较和写入所需的两份数据。
    bufferlists.emplace_back();
    encode(event_entry, bufferlists.back());

    // 按镜像覆盖字节数推进下一片。
    event_offset += event_length;
    bytes_remaining -= event_length;
  } while (bytes_remaining > 0);

  // 比较不匹配无需重放，仅在日志记账时将该错误视作已处理。
  return append_io_events(journal::EVENT_TYPE_AIO_COMPARE_AND_WRITE,
                          bufferlists, {{offset, length}}, flush_entry,
                          -EILSEQ);
}

// 给单条通用事件补入时间戳并复用批量登记路径。
template <typename I>
uint64_t Journal<I>::append_io_event(journal::EventEntry &&event_entry,
                                     uint64_t offset, size_t length,
                                     bool flush_entry, int filter_ret_val) {
  bufferlist bl;
  // 以追加时刻覆盖事件时间戳，再序列化。
  event_entry.timestamp = ceph_clock_now();
  encode(event_entry, bl);
  // 保留调用方指定的范围及可过滤错误，刷新事件可使用零长度。
  return append_io_events(event_entry.get_event_type(), {bl},
                          {{offset, length}}, flush_entry, filter_ret_val);
}

// 将一次镜像操作的多条日志绑定到一个非零事务号。
template <typename I>
uint64_t Journal<I>::append_io_events(journal::EventType event_type,
                                      const Bufferlists &bufferlists,
                                      const Extents &image_extents,
                                      bool flush_entry, int filter_ret_val) {
  // 后续依赖最后一个完成句柄，条目集合不能为空。
  ceph_assert(!bufferlists.empty());

  uint64_t tid;
  {
    // 在状态锁内确认仍可追加并独占分配事务号。
    std::lock_guard locker{m_lock};
    ceph_assert(m_state == STATE_READY);

    // 从一开始递增，零保留给未记日志的对象请求。
    tid = ++m_event_tid;
    ceph_assert(tid != 0);
  }

  Futures futures;
  // 依次追加每个编码片，保留全部句柄供提交位置记账。
  for (auto &bl : bufferlists) {
    // 最终检查编码后的字节数没有超过底层上限。
    ceph_assert(bl.length() <= m_max_append_size);
    // 追加返回跟踪句柄，此时尚未确认日志写入成功。
    futures.push_back(m_journaler->append(m_tag_tid, bl));
  }

  {
    // 事件锁保护事务表，避免完成回调观察到部分初始化记录。
    std::lock_guard event_locker{m_event_lock};
    // 同时登记日志句柄、镜像区间和可忽略的结果码。
    m_events[tid] = Event(futures, image_extents, filter_ret_val);
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "event=" << event_type << ", "
                 << "image_extents=" << image_extents << ", "
                 << "flush=" << flush_entry << ", tid=" << tid << dendl;

  // 先发布事件再挂接异步通知，使回调能按编号查表。
  Context *on_safe = create_async_context_callback(
    m_image_ctx, new C_IOEventSafe(this, tid));
  // 调用方要求主动刷新时推动最后一条及其前序记录写出。
  if (flush_entry) {
    futures.back().flush(on_safe);
  } else {
    // 否则仅等待已有追加流程完成，不主动打断批处理。
    futures.back().wait(on_safe);
  }

  // 返回编号供对象分发层关联，写入结果稍后到达。
  return tid;
}

// 对无需分段扣减的事件一次报告整个操作结果。
template <typename I>
void Journal<I>::commit_io_event(uint64_t tid, int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": tid=" << tid << ", "
                 "r=" << r << dendl;

  // 与日志完成回调互斥查表和收尾。
  std::lock_guard event_locker{m_event_lock};
  typename Events::iterator it = m_events.find(tid);
  // 已移除的事务无需再次记账。
  if (it == m_events.end()) {
    return;
  }
  // 使用整笔结果与日志写入状态汇合。
  complete_event(it, r);
}

// 按镜像字节区间汇总可能乱序或重叠的对象完成通知。
template <typename I>
void Journal<I>::commit_io_event_extent(uint64_t tid, uint64_t offset,
                                        uint64_t length, int r) {
  // 空范围不能用于扣减，整笔事件另走完整提交入口。
  ceph_assert(length > 0);

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": tid=" << tid << ", "
                 << "offset=" << offset << ", "
                 << "length=" << length << ", "
                 << "r=" << r << dendl;

  // 在同一事件锁内保留首错、扣减范围并判断是否完成。
  std::lock_guard event_locker{m_event_lock};
  typename Events::iterator it = m_events.find(tid);
  // 迟到通知若已找不到事务就直接忽略。
  if (it == m_events.end()) {
    return;
  }

  Event &event = it->second;
  // 首个负值保留到最后一个区间完成，后续成功不能覆盖它。
  if (event.ret_val == 0 && r < 0) {
    event.ret_val = r;
  }

  ExtentInterval extent;
  // 将本次报告的起点和字节数转换成区间集合。
  extent.insert(offset, length);

  ExtentInterval intersect;
  // 只取仍待完成的交集，防止重复报告扣除已完成部分。
  intersect.intersection_of(extent, event.pending_extents);

  // 从本事务剩余范围里移走交集。
  event.pending_extents.subtract(intersect);
  // 仍有未覆盖字节时保留事件和首错，等待其他对象。
  if (!event.pending_extents.empty()) {
    ldout(cct, 20) << this << " " << __func__ << ": "
                   << "pending extents: " << event.pending_extents << dendl;
    return;
  }
  // 最后一个区间使用累计结果完成数据侧记账。
  complete_event(it, event.ret_val);
}

// 记录管理操作的开始事件，暂存句柄等结束记录配对。
template <typename I>
void Journal<I>::append_op_event(uint64_t op_tid,
                                 journal::EventEntry &&event_entry,
                                 Context *on_safe) {
  // 调用方须持有镜像所有权锁，稳定操作依赖的日志实例。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  bufferlist bl;
  // 记录管理操作开始的时间并编码。
  event_entry.timestamp = ceph_clock_now();
  encode(event_entry, bl);

  Future future;
  {
    // 状态锁串行保护当前标签和未配对的开始记录。
    std::lock_guard locker{m_lock};
    ceph_assert(m_state == STATE_READY);

    // 先提交开始记录到追加队列，尚不推进其提交位置。
    future = m_journaler->append(m_tag_tid, bl);

    // delay committing op event to ensure consistent replay
    // 每个操作号只允许一个尚未配对的开始句柄。
    ceph_assert(m_op_futures.count(op_tid) == 0);
    // 跨阶段保存句柄，直到结束事件到达。
    m_op_futures[op_tid] = future;
  }

  // 最终通知转入镜像操作队列。
  on_safe = create_async_context_callback(m_image_ctx, on_safe);
  // 此包装没有转发开始条目的刷新结果，下一步使用位置刷新结果。
  on_safe = new LambdaContext([this, on_safe](int r) {
      // ensure all committed IO before this op is committed
      // 刷出先前已提交的操作位置，再放行后续管理步骤。
      m_journaler->flush_commit_position(on_safe);
    });
  // 主动写出开始条目，完成后才触发位置刷新。
  future.flush(on_safe);

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "op_tid=" << op_tid << ", "
                 << "event=" << event_entry.get_event_type() << dendl;
}

// 用原操作号和业务结果生成配对的结束记录。
template <typename I>
void Journal<I>::commit_op_event(uint64_t op_tid, int r, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": op_tid=" << op_tid << ", "
                 << "r=" << r << dendl;

  // 把业务返回码写入载荷，与后续日志写入结果区分。
  journal::EventEntry event_entry((journal::OpFinishEvent(op_tid, r)),
                                  ceph_clock_now());

  bufferlist bl;
  // 序列化结束事件用于追加。
  encode(event_entry, bl);

  Future op_start_future;
  Future op_finish_future;
  {
    // 持状态锁取走开始句柄并追加结束记录。
    std::lock_guard locker{m_lock};
    ceph_assert(m_state == STATE_READY);

    // ready to commit op event
    // 结束时必须能按相同操作号找到开始记录。
    auto it = m_op_futures.find(op_tid);
    ceph_assert(it != m_op_futures.end());
    op_start_future = it->second;
    // 从待配对表移除，后续由完成上下文持有两个句柄。
    m_op_futures.erase(it);

    // 在当前标签下追加操作结果。
    op_finish_future = m_journaler->append(m_tag_tid, bl);
  }

  // 主动刷新结束记录，再到镜像队列合并开始和结束的提交。
  op_finish_future.flush(create_async_context_callback(
    m_image_ctx, new C_OpEventSafe(this, op_tid, op_start_future,
                                   op_finish_future, on_safe)));
}

// 将管理操作的恢复时机交给重放器协调。
template <typename I>
void Journal<I>::replay_op_ready(uint64_t op_tid, Context *on_resume) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": op_tid=" << op_tid << dendl;

  {
    // 在状态锁下确认重放器仍存在并传入恢复回调。
    std::lock_guard locker{m_lock};
    ceph_assert(m_journal_replay != nullptr);
    m_journal_replay->replay_op_ready(op_tid, on_resume);
  }
}

// 为对象分发登记日志结果通知，必要时主动刷新。
template <typename I>
void Journal<I>::flush_event(uint64_t tid, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": tid=" << tid << ", "
                 << "on_safe=" << on_safe << dendl;

  // 由回调适配器保留日志对象引用直到通知结束。
  on_safe = create_context_callback<Context>(on_safe, this);

  Future future;
  {
    // 在事件锁下原子判断结果是否已到达并登记等待者。
    std::lock_guard event_locker{m_event_lock};
    future = wait_event(m_lock, tid, on_safe);
  }

  // 只有仍在等待的事件才有可刷新的尾句柄。
  if (future.is_valid()) {
    // 离开事件锁后催促写出，结果通知已在表中登记。
    future.flush(nullptr);
  }
}

// 被动等待日志结果，不改变底层批量刷新时机。
template <typename I>
void Journal<I>::wait_event(uint64_t tid, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": tid=" << tid << ", "
                 << "on_safe=" << on_safe << dendl;

  // 等待期间由通知上下文维持日志引用。
  on_safe = create_context_callback<Context>(on_safe, this);

  // 持事件锁完成查表和登记，不需要使用返回的刷新句柄。
  std::lock_guard event_locker{m_event_lock};
  wait_event(m_lock, tid, on_safe);
}

// 根据日志侧是否已结束，选择补发结果或排队等待。
template <typename I>
typename Journal<I>::Future Journal<I>::wait_event(ceph::mutex &lock, uint64_t tid,
                                                   Context *on_safe) {
  // 真正保护事务表的是事件锁，传入的锁形参未参与查表。
  ceph_assert(ceph_mutex_is_locked(m_event_lock));
  CephContext *cct = m_image_ctx.cct;

  typename Events::iterator it = m_events.find(tid);
  // 等待必须在事务撤销之前登记，缺失记录违反调用约定。
  ceph_assert(it != m_events.end());

  Event &event = it->second;
  // 已收到日志回调也可能是写入失败，需读取保存的结果。
  if (event.safe) {
    // journal entry already safe
    ldout(cct, 20) << this << " " << __func__ << ": "
                   << "journal entry already safe" << dendl;
    // 即使结果已知也排入镜像队列，避免在事件锁内执行调用方代码。
    m_image_ctx.op_work_queue->queue(on_safe, event.ret_val);
    // 空句柄告诉主动刷新方无须再催写。
    return Future();
  }

  // 未完成时保留异步包装，待日志回调统一通知。
  event.on_safe_contexts.push_back(create_async_context_callback(m_image_ctx,
                                                                 on_safe));
  // 尾句柄供主动刷新路径在锁外使用。
  return event.futures.back();
}

// 先停本地追加，再将重放器借给外部事件源。
template <typename I>
void Journal<I>::start_external_replay(journal::Replay<I> **journal_replay,
                                       Context *on_start) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 在状态锁下确认日志就绪且当前没有其他重放器。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_READY);
  ceph_assert(m_journal_replay == nullptr);

  // 最终启动通知和停止追加的回调都经镜像操作队列。
  on_start = util::create_async_context_callback(m_image_ctx, on_start);
  // 捕获输出地址，只有停止追加完成后才能填写。
  on_start = new LambdaContext(
    [this, journal_replay, on_start](int r) {
      handle_start_external_replay(r, journal_replay, on_start);
    });

  // safely flush all in-flight events before starting external replay
  // 停止并排空此前追加的事件，避免与外部重放混用。
  m_journaler->stop_append(util::create_async_context_callback(m_image_ctx,
                                                               on_start));
}

// 根据停止追加的结果恢复本地记录或发布外部重放器。
template <typename I>
void Journal<I>::handle_start_external_replay(int r,
                                              journal::Replay<I> **journal_replay,
                                              Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 重取状态锁，确认异步等待期间仍满足切换前提。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_READY);
  ceph_assert(m_journal_replay == nullptr);

  // 停止失败时不能交出重放器。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to stop recording: " << cpp_strerror(r) << dendl;
    // 清空输出，避免外部继续使用无效指针。
    *journal_replay = nullptr;

    // get back to a sane-state
    // 重新开启本地追加，再将原错误交给调用方。
    start_append();
    on_finish->complete(r);
    return;
  }

  // 转入重放状态后才构造供外部使用的处理器。
  transition_state(STATE_REPLAYING, 0);
  m_journal_replay = journal::Replay<I>::create(m_image_ctx);
  // 输出借用指针，生命周期截至停止外部重放。
  *journal_replay = m_journal_replay;
  // 指针已发布，可以通知外部开始投递。
  on_finish->complete(0);
}

// 结束外部重放，按待关闭标志选择销毁或恢复追加。
template <typename I>
void Journal<I>::stop_external_replay() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 状态锁保护重放器指针和延迟关闭决定。
  std::lock_guard locker{m_lock};
  ceph_assert(m_journal_replay != nullptr);
  ceph_assert(m_state == STATE_REPLAYING);

  // 外部已停止使用该对象，此处释放并清空指针。
  delete m_journal_replay;
  m_journal_replay = nullptr;

  // 已有人请求关闭时跳过重新启动追加。
  if (m_close_pending) {
    destroy_journaler(0);
    return;
  }

  // 否则恢复本地追加并进入就绪状态。
  start_append();
}

// 首次打开与重放重建共用底层日志器的初始化流程。
template <typename I>
void Journal<I>::create_journaler() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 状态锁下只允许从初始状态或旧实例已释放的重启阶段进入。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_state == STATE_UNINITIALIZED || m_state == STATE_RESTARTING_REPLAY);
  ceph_assert(m_journaler == NULL);

  // 先进入初始化状态，使等待者继续等候重放结果。
  transition_state(STATE_INITIALIZING, 0);
  ::journal::Settings settings;
  // 从镜像配置读取提交位置刷新间隔，单位为秒。
  settings.commit_interval =
    m_image_ctx.config.template get_val<double>("rbd_journal_commit_age");
  // 日志载荷大小按字节限制，实际追加上限待打开后查询。
  settings.max_payload_bytes =
    m_image_ctx.config.template get_val<Option::size_t>("rbd_journal_max_payload_bytes");
  // 限制底层可并行使用的日志对象集合数。
  settings.max_concurrent_object_sets =
    m_image_ctx.config.template get_val<uint64_t>("rbd_journal_max_concurrent_object_sets");
  // TODO: a configurable filter to exclude certain peers from being
  // disconnected.
  // 将本地镜像客户端排除在因落后而断开的名单之外。
  settings.ignored_laggy_clients = {IMAGE_CLIENT_ID};

  // 使用共享工作队列、定时器和元数据池构造日志器。
  m_journaler = new Journaler(m_work_queue, m_timer, m_timer_lock,
			      m_image_ctx.md_ctx, m_image_ctx.id,
			      IMAGE_CLIENT_ID, settings, nullptr);
  // 打开前接入元数据变化通知，实际处理时再检查状态。
  m_journaler->add_listener(&m_metadata_listener);

  // 将打开结果转入镜像操作队列后推进状态机。
  Context *ctx = create_async_context_callback(
    m_image_ctx, create_context_callback<
      Journal<I>, &Journal<I>::handle_open>(this));
  // 打开请求在指定锁下填写客户端信息和当前标签。
  auto open_req = journal::OpenRequest<I>::create(&m_image_ctx, m_journaler,
                                                  &m_lock, &m_client_meta,
                                                  &m_tag_tid, &m_tag_data, ctx);
  // 异步启动，后续由打开回调决定重放或销毁。
  open_req->send();
}

// 关闭底层实例前撤下监听并等待已跟踪的异步操作。
template <typename I>
void Journal<I>::destroy_journaler(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  // 调用方持状态锁，防止其他路径同时拆除重放器。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 释放已结束的重放处理器，未进入重放时指针可为空。
  delete m_journal_replay;
  m_journal_replay = NULL;

  // 停止接收新的底层元数据变更。
  m_journaler->remove_listener(&m_metadata_listener);

  // 进入关闭过渡态并保存触发关闭的错误。
  transition_state(STATE_CLOSING, r);

  // 底层关闭结束后由镜像操作队列释放实例。
  Context *ctx = create_async_context_callback(
    m_image_ctx, create_context_callback<
      Journal<I>, &Journal<I>::handle_journal_destroyed>(this));
  // 将真正的关闭动作放到在途操作排空之后。
  ctx = new LambdaContext(
    [this, ctx](int r) {
      // 异步回来重新取状态锁，保护对底层实例的访问。
      std::lock_guard locker{m_lock};
      m_journaler->shut_down(ctx);
    });
  // 先切回镜像队列，即使无在途操作也避免当前栈重入。
  ctx = create_async_context_callback(m_image_ctx, ctx);
  // 等重放提交与标签刷新等已登记工作结束再执行关闭。
  m_async_journal_op_tracker.wait_for_ops(ctx);
}

// 重放失败后关闭旧日志器，销毁回调将重新发起打开。
template <typename I>
void Journal<I>::recreate_journaler(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  // 仅在持锁且重放已进入排空阶段时允许重建。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_state == STATE_FLUSHING_RESTART ||
              m_state == STATE_FLUSHING_REPLAY);

  // 清除旧重放器，避免新一轮复用旧处理状态。
  delete m_journal_replay;
  m_journal_replay = NULL;

  // 解除旧日志器的通知来源。
  m_journaler->remove_listener(&m_metadata_listener);

  // 以重启状态区分此次关闭和最终关闭。
  transition_state(STATE_RESTARTING_REPLAY, r);
  // 底层关闭后复用销毁回调，由状态决定是否重建。
  m_journaler->shut_down(create_async_context_callback(
    m_image_ctx, create_context_callback<
      Journal<I>, &Journal<I>::handle_journal_destroyed>(this)));
}

// 在事件锁内汇合数据侧结果和日志侧回调。
template <typename I>
void Journal<I>::complete_event(typename Events::iterator it, int r) {
  // 此处可能删除迭代器对应的事务，调用方必须持事件锁。
  ceph_assert(ceph_mutex_is_locked(m_event_lock));
  ceph_assert(m_state == STATE_READY);

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": tid=" << it->first << " "
                 << "r=" << r << dendl;

  Event &event = it->second;
  // 只过滤与事件约定完全一致的负值，例如比较不匹配。
  if (r < 0 && r == event.filter_ret_val) {
    // ignore allowed error codes
    r = 0;
  }
  // 其他数据错误不能把已记录的操作标记为提交。
  if (r < 0) {
    // event recorded to journal but failed to update disk, we cannot
    // commit this IO event. this event must be replayed.
    // 真实写入失败要求日志回调已经到达，未提交记录留待重放。
    ceph_assert(event.safe);
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to commit IO to disk, replay required: "
               << cpp_strerror(r) << dendl;
  }

  // 标明数据侧已结束，即使其区间是被后写覆盖而消去的。
  event.committed_io = true;
  // 日志结果未到时保留事件，由日志回调完成另一半。
  if (event.safe) {
    // 数据成功或命中过滤条件才报告这些日志记录已提交。
    if (r >= 0) {
      // 逐条提交同一事务的所有编码片，不能只处理尾片。
      for (auto &future : event.futures) {
        m_journaler->committed(future);
      }
    }
    // 删除内存跟踪项不等于将失败的数据写入标为已提交。
    m_events.erase(it);
  }
}

// 启动本地追加并在配置完成后发布就绪状态。
template <typename I>
void Journal<I>::start_append() {
  // 调用方持状态锁，保证追加启动与状态发布连续。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 按配置限制每个日志对象并行追加的数量。
  m_journaler->start_append(
    m_image_ctx.config.template get_val<uint64_t>("rbd_journal_object_max_in_flight_appends"));
  // 不要求首次刷新前直写时，从启动起就启用批量策略。
  if (!m_image_ctx.config.template get_val<bool>("rbd_journal_object_writethrough_until_flush")) {
    // 以条目数、字节数和时间共同控制批量写出。
    m_journaler->set_append_batch_options(
      m_image_ctx.config.template get_val<uint64_t>("rbd_journal_object_flush_interval"),
      m_image_ctx.config.template get_val<Option::size_t>("rbd_journal_object_flush_bytes"),
      m_image_ctx.config.template get_val<double>("rbd_journal_object_flush_age"));
  }

  // 进入稳态，唤醒等待打开或恢复追加的请求。
  transition_state(STATE_READY, 0);
}

// 打开成功后建立重放环境，尚不能直接接受新写入。
template <typename I>
void Journal<I>::handle_open(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  // 在状态锁下核实这是初始化阶段的回调。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_INITIALIZING);

  // 打开失败时保留错误，走完整销毁流程后再通知。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to initialize journal: " << cpp_strerror(r)
               << dendl;
    destroy_journaler(r);
    return;
  }

  // 从镜像客户端元数据取得后续分配和查询使用的标签类别。
  m_tag_class = m_client_meta.tag_class;
  // 缓存底层允许的单条字节数，供写入切片使用。
  m_max_append_size = m_journaler->get_max_append_size();
  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "tag_class=" << m_tag_class << ", "
                 << "max_append_size=" << m_max_append_size << dendl;

  // 先发布重放状态，后续可用通知才能取出条目。
  transition_state(STATE_REPLAYING, 0);
  // 创建负责解码并应用事件的镜像重放器。
  m_journal_replay = journal::Replay<I>::create(m_image_ctx);
  // 启动底层读取，由处理器分别接收可读和结束信号。
  m_journaler->start_replay(&m_replay_handler);
}

// 每次从底层取一条记录，下一次取件由就绪回调驱动。
template <typename I>
void Journal<I>::handle_replay_ready() {
  CephContext *cct = m_image_ctx.cct;
  ReplayEntry replay_entry;
  {
    // 在状态锁内协调停止重放、出队和处理标记。
    std::lock_guard locker{m_lock};
    // 已转入排空或重启时丢弃迟到的可读通知。
    if (m_state != STATE_REPLAYING) {
      return;
    }

    ldout(cct, 20) << this << " " << __func__ << dendl;
    // 暂时取不到条目时返回，不能据此判定重放结束。
    if (!m_journaler->try_pop_front(&replay_entry)) {
      return;
    }

    // only one entry should be in-flight at a time
    // 上一条必须已允许继续取件，但其提交回调可能尚未返回。
    ceph_assert(!m_processing_entry);
    // 占用取件位置，直到处理器再次报告就绪。
    m_processing_entry = true;
  }

  // 在锁外登记异步处理，安全回调负责归还计数。
  m_async_journal_op_tracker.start_op();

  // 保留原始条目身份，另取数据缓冲供解码。
  bufferlist data = replay_entry.get_data();
  auto it = data.cbegin();

  journal::EventEntry event_entry;
  // 把日志载荷还原成镜像事件。
  int r = m_journal_replay->decode(&it, &event_entry);
  // 解码失败没有可执行事件，直接转入失败收尾。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to decode journal event entry" << dendl;
    // 沿用重放失败处理，避免将损坏条目标为已提交。
    handle_replay_process_safe(replay_entry, r);
    return;
  }

  // 就绪回调只允许继续读取下一条。
  Context *on_ready = create_context_callback<
    Journal<I>, &Journal<I>::handle_replay_process_ready>(this);
  // 提交回调接管原条目，成功时用它推进提交位置。
  Context *on_commit = new C_ReplayProcessSafe(this, std::move(replay_entry));
  // 将两种通知分别交给重放器，允许应用与取件进度分离。
  m_journal_replay->process(event_entry, on_ready, on_commit);
}

// 底层读取结束后，按停读、关闭重放器、排空和刷新位置的顺序收尾。
template <typename I>
void Journal<I>::handle_replay_complete(int r) {
  CephContext *cct = m_image_ctx.cct;

  // 正常读完时等待剩余操作，读取失败时请求取消。
  bool cancel_ops = false;
  {
    // 在状态锁内选定本轮收尾方向，避免并发错误重复停读。
    std::lock_guard locker{m_lock};
    // 若其他失败路径已开始排空则不再启动第二条收尾链。
    if (m_state != STATE_REPLAYING) {
      return;
    }

    ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;
    // 读取错误要求取消未完工作并准备重建。
    if (r < 0) {
      cancel_ops = true;
      transition_state(STATE_FLUSHING_RESTART, r);
    } else {
      // state might change back to FLUSHING_RESTART on flush error
      // 正常读完先排空，迟到的应用错误仍可将状态改成重启。
      transition_state(STATE_FLUSHING_REPLAY, 0);
    }
  }

  // 从最终决策反向组装回调，位置刷新结果不直接决定该分支。
  Context *ctx = new LambdaContext([this, cct](int r) {
      ldout(cct, 20) << this << " handle_replay_complete: "
                     << "handle shut down replay" << dendl;

      State state;
      {
	// 位置刷新结束后重新持锁读取状态，纳入排空期间的失败。
	std::lock_guard locker{m_lock};
        ceph_assert(m_state == STATE_FLUSHING_RESTART ||
                    m_state == STATE_FLUSHING_REPLAY);
        state = m_state;
      }

      // 按最新状态分流，重启入口这里接收固定零值。
      if (state == STATE_FLUSHING_RESTART) {
        handle_flushing_restart(0);
      } else {
        // 正常排空入口还会在锁内复查是否需重启。
        handle_flushing_replay();
      }
    });
  // 排空后请求刷出已提交位置，缩小下一次重放范围。
  ctx = new LambdaContext([this, ctx](int r) {
      // ensure the commit position is flushed to disk
      m_journaler->flush_commit_position(ctx);
    });
  // 通过镜像操作队列执行位置刷新步骤。
  ctx = create_async_context_callback(m_image_ctx, ctx);
  ctx = new LambdaContext([this, ctx](int r) {
      // 等已登记操作归还计数，避免漏掉尚未报告的提交。
      m_async_journal_op_tracker.wait_for_ops(ctx);
    });
  ctx = new LambdaContext([this, cct, cancel_ops, ctx](int r) {
      ldout(cct, 20) << this << " handle_replay_complete: "
                     << "shut down replay" << dendl;
      // 停读回调先关闭镜像重放器，按读取结果决定是否取消。
      m_journal_replay->shut_down(cancel_ops, ctx);
    });

  // 从停止底层读取开始执行上述回调链。
  m_journaler->stop_replay(ctx);
}

// 处理器允许下一条进入时释放取件位置。
template <typename I>
void Journal<I>::handle_replay_process_ready(int r) {
  // journal::Replay is ready for more events -- attempt to pop another
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 此通知只表示可以继续，业务失败另走提交回调。
  ceph_assert(r == 0);
  {
    // 在状态锁内清除本条占用，和下一次出队检查配对。
    std::lock_guard locker{m_lock};
    ceph_assert(m_processing_entry);
    m_processing_entry = false;
  }
  // 锁外重新尝试取件，入口会再次检查重放状态。
  handle_replay_ready();
}

// 处理单条应用结果，成功提交，失败触发或合并一次重启。
template <typename I>
void Journal<I>::handle_replay_process_safe(ReplayEntry replay_entry, int r) {
  CephContext *cct = m_image_ctx.cct;

  // 持锁区分仍在读取和已经排空中的回调。
  std::unique_lock locker{m_lock};
  ceph_assert(m_state == STATE_REPLAYING ||
              m_state == STATE_FLUSHING_RESTART ||
              m_state == STATE_FLUSHING_REPLAY);

  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;
  // 应用失败时不能向底层报告该条已提交。
  if (r < 0) {
    // 取消同样进入失败分支，只省略普通错误输出。
    if (r != -ECANCELED) {
      lderr(cct) << this << " " << __func__ << ": "
                 << "failed to commit journal event to disk: "
                 << cpp_strerror(r) << dendl;
    }

    // 若仍在读取，由首个失败者启动停止流程。
    if (m_state == STATE_REPLAYING) {
      // abort the replay if we have an error
      // 先标记准备重启，阻止后续可读通知继续出队。
      transition_state(STATE_FLUSHING_RESTART, r);
      // 锁外发起异步停止，回调会重新取得状态锁。
      locker.unlock();

      // stop replay, shut down, and restart
      // 最后交由重启入口判断是否已收到关闭请求。
      Context* ctx = create_context_callback<
        Journal<I>, &Journal<I>::handle_flushing_restart>(this);
      ctx = new LambdaContext([this, ctx](int r) {
          // ensure the commit position is flushed to disk
          // 关闭重放器后刷出成功条目的提交位置。
          m_journaler->flush_commit_position(ctx);
        });
      ctx = new LambdaContext([this, cct, ctx](int r) {
          ldout(cct, 20) << this << " handle_replay_process_safe: "
                         << "shut down replay" << dendl;
          {
	    // 在回调中重新确认本次仍处于失败排空阶段。
	    std::lock_guard locker{m_lock};
            ceph_assert(m_state == STATE_FLUSHING_RESTART);
          }

          // 要求取消尚未完成的重放操作。
          m_journal_replay->shut_down(true, ctx);
        });
      // 停读启动失败收尾链，其余失败者无需重复停止。
      m_journaler->stop_replay(ctx);
      // 本条不会走公共尾部，单独归还在途计数。
      m_async_journal_op_tracker.finish_op();
      return;
    // 已正常读完时复用排空链，仅改变最终决策。
    } else if (m_state == STATE_FLUSHING_REPLAY) {
      // end-of-replay flush in-progress -- we need to restart replay
      // 让已有排空回调看到重启要求。
      transition_state(STATE_FLUSHING_RESTART, r);
      // 先释放状态锁，再结束本条跟踪，等待者可能随即继续。
      locker.unlock();
      m_async_journal_op_tracker.finish_op();
      return;
    }
  } else {
    // only commit the entry if written successfully
    // 只有应用成功时才确认这条重放记录。
    m_journaler->committed(replay_entry);
  }
  // 已在重启中的失败也走此出口，解锁后配平计数。
  locker.unlock();
  m_async_journal_op_tracker.finish_op();
}

// 失败排空完成后决定重建还是响应关闭请求。
template <typename I>
void Journal<I>::handle_flushing_restart(int r) {
  // 在状态锁下读取延迟关闭标记并执行唯一的后续转换。
  std::lock_guard locker{m_lock};

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 入口要求排空结果为零，先前的重放错误另存在状态机中。
  ceph_assert(r == 0);
  ceph_assert(m_state == STATE_FLUSHING_RESTART);
  // 关闭优先于重试，避免为即将关闭的镜像再开日志。
  if (m_close_pending) {
    destroy_journaler(r);
    return;
  }

  // 无关闭请求时重建底层日志器并重新读取。
  recreate_journaler(r);
}

// 正常排空后复查迟到的错误，再决定能否恢复追加。
template <typename I>
void Journal<I>::handle_flushing_replay() {
  // 用状态锁将最后一次检查和释放重放器串联起来。
  std::lock_guard locker{m_lock};

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  ceph_assert(m_state == STATE_FLUSHING_REPLAY ||
              m_state == STATE_FLUSHING_RESTART);
  // 收到关闭请求时无论是否需要重试都直接销毁。
  if (m_close_pending) {
    destroy_journaler(0);
    return;
  // 排空期间出现失败则重开日志，不发布就绪。
  } else if (m_state == STATE_FLUSHING_RESTART) {
    // failed to replay one-or-more events -- restart
    recreate_journaler(0);
    return;
  }

  // 确认成功后释放仅重放阶段使用的处理器。
  delete m_journal_replay;
  m_journal_replay = NULL;

  // 清除前一轮可恢复错误，让等待者看到本轮成功。
  m_error_result = 0;
  // 开始接收新的日志追加。
  start_append();
}

// 停止追加回调负责衔接底层关闭。
template <typename I>
void Journal<I>::handle_recording_stopped(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  // 重取锁检查停止状态，避免在其他阶段销毁。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_STOPPING);

  // 把停止追加的错误带入关闭状态机。
  destroy_journaler(r);
}

// 底层关闭完成后释放旧实例，按关闭原因选择下一步。
template <typename I>
void Journal<I>::handle_journal_destroyed(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  // 关闭失败也必须清理旧实例，后续按当前状态分流。
  if (r < 0) {
    lderr(cct) << this << " " << __func__
               << "error detected while closing journal: " << cpp_strerror(r)
               << dendl;
  }

  // 状态锁内释放并清空指针，满足再次创建的前提。
  std::lock_guard locker{m_lock};
  delete m_journaler;
  m_journaler = nullptr;

  ceph_assert(m_state == STATE_CLOSING || m_state == STATE_RESTARTING_REPLAY);
  // 重放重启沿用原等待队列，继续初始化新实例。
  if (m_state == STATE_RESTARTING_REPLAY) {
    create_journaler();
    return;
  }

  // 最终关闭进入稳态，通知尚在等待的调用方。
  transition_state(STATE_CLOSED, r);
}

// 日志追加结果到达后，汇合提前结束的数据侧并唤醒等待者。
template <typename I>
void Journal<I>::handle_io_event_safe(int r, uint64_t tid) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << ", "
                 << "tid=" << tid << dendl;

  // journal will be flushed before closing
  // 停止追加期间仍可收到最后一批写入结果。
  ceph_assert(m_state == STATE_READY || m_state == STATE_STOPPING);
  // 失败也继续走查表和通知路径，不能让等待者悬挂。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to commit IO event: "  << cpp_strerror(r) << dendl;
  }

  // 准备局部列表以便锁外通知对象分发和缓存路径。
  Contexts on_safe_contexts;
  {
    // 与区间完成、覆盖和新等待者登记互斥。
    std::lock_guard event_locker{m_event_lock};
    typename Events::iterator it = m_events.find(tid);
    // 即使数据侧已提前结束，也必须保留记录直到此次回调。
    ceph_assert(it != m_events.end());

    Event &event = it->second;
    // 取走现有等待者，锁外只通知这一批。
    on_safe_contexts.swap(event.on_safe_contexts);

    // 日志失败使数据无法下发，或旧数据已被覆盖，无需再等正常写入。
    if (r < 0 || event.committed_io) {
      // failed journal write so IO won't be sent -- or IO extent was
      // overwritten by future IO operations so this was a no-op IO event
      // 保存本次日志结果，供稍后来登记的等待者读取。
      event.ret_val = r;
      // 对这两种情况逐条向日志器结清追加句柄。
      for (auto &future : event.futures) {
        m_journaler->committed(future);
      }
    }

    // 数据侧也已结束时现在即可删除跟踪记录。
    if (event.committed_io) {
      m_events.erase(it);
    } else {
      // 此标志表示回调已到达，日志失败时仍需结合返回码判断。
      event.safe = true;
    }
  }

  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "completing tid=" << tid << dendl;

  // alert the cache about the journal event status
  // 锁外遍历已移出的等待者，允许它们继续对象分发或错误收尾。
  for (Contexts::iterator it = on_safe_contexts.begin();
       it != on_safe_contexts.end(); ++it) {
    // 向本批等待者传递日志结果，数据写入完成另行汇总。
    (*it)->complete(r);
  }
}

// 管理操作结束条目收到刷新通知后成对提交两条记录。
template <typename I>
void Journal<I>::handle_op_event_safe(int r, uint64_t tid,
                                      const Future &op_start_future,
                                      const Future &op_finish_future,
                                      Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << ", "
                 << "tid=" << tid << dendl;

  // journal will be flushed before closing
  // 停止追加期间仍需接收已发出的管理操作回调。
  ceph_assert(m_state == STATE_READY || m_state == STATE_STOPPING);
  // 刷新失败会记录错误，此处分支没有提前返回。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to commit op event: "  << cpp_strerror(r) << dendl;
  }

  // 按开始、结束顺序将两个句柄交给底层提交跟踪。
  m_journaler->committed(op_start_future);
  m_journaler->committed(op_finish_future);

  // reduce the replay window after committing an op event
  // 最终回调接收提交位置刷新结果，不直接接收本函数入参。
  m_journaler->flush_commit_position(on_safe);
}

// 从可追加状态切入停止阶段，等待底层排空在途追加。
template <typename I>
void Journal<I>::stop_recording() {
  // 持状态锁核实底层实例有效且仍处于就绪状态。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_journaler != NULL);

  ceph_assert(m_state == STATE_READY);
  // 先改变状态，使后续追加资格检查不再通过。
  transition_state(STATE_STOPPING, 0);

  // 排空结果转入镜像操作队列，再进入销毁阶段。
  m_journaler->stop_append(util::create_async_context_callback(
    m_image_ctx, create_context_callback<
      Journal<I>, &Journal<I>::handle_recording_stopped>(this)));
}

// 统一更新日志状态、首个错误和稳态等待队列。
template <typename I>
void Journal<I>::transition_state(State state, int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": new state=" << state << dendl;
  // 转换和等待者登记使用同一把锁，避免遗漏唤醒。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  m_state = state;

  // 只记录首个负值，后续清理成功不覆盖原始错误。
  if (m_error_result == 0 && r < 0) {
    m_error_result = r;
  }

  // 仅就绪和关闭才批量释放等待者。
  if (is_steady_state()) {
    // 移出本轮回调并清空成员队列，避免重复完成。
    auto wait_for_state_contexts(std::move(m_wait_for_state_contexts));
    m_wait_for_state_contexts.clear();

    // 这里仍持状态锁，外部回调由登记时的异步包装转出。
    for (auto ctx : wait_for_state_contexts) {
      ctx->complete(m_error_result);
    }
  }
}

// 判定当前是否已到达可以交付等待结果的状态。
template <typename I>
bool Journal<I>::is_steady_state() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  switch (m_state) {
  // 就绪与关闭都结束等待，等待者还需检查结果码。
  case STATE_READY:
  case STATE_CLOSED:
    return true;
  // 初始化、重放、重启和关闭过程都要继续等待。
  case STATE_UNINITIALIZED:
  case STATE_INITIALIZING:
  case STATE_REPLAYING:
  case STATE_FLUSHING_RESTART:
  case STATE_RESTARTING_REPLAY:
  case STATE_FLUSHING_REPLAY:
  case STATE_STOPPING:
  case STATE_CLOSING:
    break;
  }
  return false;
}

// 在过渡期间登记一次稳态通知。
template <typename I>
void Journal<I>::wait_for_steady_state(Context *on_state) {
  // 调用者必须在同一把锁内完成状态判断与登记。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 已在稳态时不能依赖未来还有一次状态转换。
  ceph_assert(!is_steady_state());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": on_state=" << on_state
                 << dendl;
  // 保留回调，直到下次就绪或关闭时统一完成。
  m_wait_for_state_contexts.push_back(on_state);
}

// 在状态锁下查询缓存中的重新同步请求标志。
template <typename I>
int Journal<I>::is_resync_requested(bool *do_resync) {
  std::lock_guard l{m_lock};
  return check_resync_requested(do_resync);
}

// 读取并校验客户端记录，成功后才修改布尔输出。
template <typename I>
int Journal<I>::check_resync_requested(bool *do_resync) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 沿用调用者的状态锁，保证日志器在读取期间有效。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 输出地址必须有效，返回码单独表示查询是否成功。
  ceph_assert(do_resync != nullptr);

  cls::journal::Client client;
  // 从本地镜像客户端缓存读取，未发起远端刷新。
  int r = m_journaler->get_cached_client(IMAGE_CLIENT_ID, &client);
  // 缓存查询失败时不能把结果当作未请求同步。
  if (r < 0) {
     lderr(cct) << this << " " << __func__ << ": "
                << "failed to retrieve client: " << cpp_strerror(r) << dendl;
     return r;
  }

  librbd::journal::ClientData client_data;
  auto bl_it = client.data.cbegin();
  try {
    // 按日志客户端数据格式解码载荷。
    decode(client_data, bl_it);
  // 此查询把损坏的编码映射为参数错误。
  } catch (const buffer::error &err) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to decode client data: " << err.what() << dendl;
    return -EINVAL;
  }

  // 校验变体确实包含镜像元数据。
  journal::ImageClientMeta *image_client_meta =
    std::get_if<journal::ImageClientMeta>(&client_data.client_meta);
  // 类型不匹配时不读取同步标志。
  if (image_client_meta == nullptr) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to access image client meta struct" << dendl;
    return -EINVAL;
  }

  // 输出实际请求状态，零返回码只表示读取成功。
  *do_resync = image_client_meta->resync_requested;

  return 0;
}

// 每次标签刷新独立保存候选结果，并参与异步排空计数。
struct C_RefreshTags : public Context {
  // 借用日志器关闭时等待的操作跟踪器。
  AsyncOpTracker &async_op_tracker;
  // 解码完毕后调用，负责核对刷新轮次。
  Context *on_finish = nullptr;

  // 保护本轮解码输出，不占用日志状态锁。
  ceph::mutex lock =
    ceph::make_mutex("librbd::Journal::C_RefreshTags::lock");
  // 本轮取得的候选标签编号。
  uint64_t tag_tid = 0;
  // 与候选编号配套的站点及前驱信息。
  journal::TagData tag_data;

  // 从创建上下文开始计入在途刷新。
  explicit C_RefreshTags(AsyncOpTracker &async_op_tracker)
    : async_op_tracker(async_op_tracker) {
    async_op_tracker.start_op();
  }
  // 析构才归还计数，使通知执行时间也计入排空。
  ~C_RefreshTags() override {
     async_op_tracker.finish_op();
  }

  // 候选数据仍存活时将解码结果传给发布步骤。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 收到元数据变更后，仅为需要通知的非本地所有者刷新标签。
template <typename I>
void Journal<I>::handle_metadata_updated() {
  CephContext *cct = m_image_ctx.cct;
  // 同一状态锁下检查阶段、归属和监听集合，并分配刷新轮次。
  std::lock_guard locker{m_lock};

  // 仅就绪或重放相关阶段接受这类更新。
  if (m_state != STATE_READY && !is_journal_replaying(m_lock)) {
    return;
  // 已是本地所有者时不走被提升检测。
  } else if (is_tag_owner(m_lock)) {
    ldout(cct, 20) << this << " " << __func__ << ": primary image" << dendl;
    return;
  // 无人接收通知时跳过底层查询。
  } else if (m_listeners.empty()) {
    ldout(cct, 20) << this << " " << __func__ << ": no listeners" << dendl;
    return;
  }

  // 为新读取分配递增轮次，使迟到结果可以识别自身已过期。
  uint64_t refresh_sequence = ++m_refresh_sequence;
  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "refresh_sequence=" << refresh_sequence << dendl;

  // pull the most recent tags from the journal, decode, and
  // update the internal tag state
  // 在发送查询前登记在途操作，关闭路径据此等待。
  C_RefreshTags *refresh_ctx = new C_RefreshTags(m_async_journal_op_tracker);
  // 将本轮序号与私有候选结果绑定，交给发布回调判断。
  refresh_ctx->on_finish = new LambdaContext(
    [this, refresh_sequence, refresh_ctx](int r) {
      handle_refresh_metadata(refresh_sequence, refresh_ctx->tag_tid,
                              refresh_ctx->tag_data, r);
    });
  // 先在独立缓冲中解码，避免旧请求直接改写当前标签。
  C_DecodeTags *decode_tags_ctx = new C_DecodeTags(
      cct, &refresh_ctx->lock, &refresh_ctx->tag_tid,
      &refresh_ctx->tag_data, refresh_ctx);
  // 从当前编号前一位开始查询以覆盖当前标签，零值不再递减。
  m_journaler->get_tags(m_tag_tid == 0 ? 0 : m_tag_tid - 1, m_tag_class,
                        &decode_tags_ctx->tags, decode_tags_ctx);
}

// 筛掉过期刷新，发布较新标签并在锁外通知角色或同步变化。
template <typename I>
void Journal<I>::handle_refresh_metadata(uint64_t refresh_sequence,
                                         uint64_t tag_tid,
                                         journal::TagData tag_data, int r) {
  CephContext *cct = m_image_ctx.cct;
  // 重新获取状态锁，核对读取期间发生的状态变化。
  std::unique_lock locker{m_lock};

  // 读取或解码失败时保留旧标签。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to refresh metadata: "
               << cpp_strerror(r) << dendl;
    return;
  // 返回时已离开允许刷新阶段则丢弃候选结果。
  } else if (m_state != STATE_READY && !is_journal_replaying(m_lock)) {
    return;
  // 只接受最新发起的查询，避免慢回调覆盖新一轮结果。
  } else if (refresh_sequence != m_refresh_sequence) {
    // another, more up-to-date refresh is in-flight
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "refresh_sequence=" << refresh_sequence << ", "
                 << "tag_tid=" << tag_tid << ", "
                 << "tag_data=" << tag_data << dendl;
  // 等待上一轮通知结束，等待期间会暂时释放状态锁。
  m_listener_cond.wait(locker, [this] { return !m_listener_notify; });

  // 先保存原有归属，用于识别从非本地到本地的变化。
  bool was_tag_owner = is_tag_owner(m_lock);
  // 仅严格更新的标签才能同时替换编号和内容。
  if (m_tag_tid < tag_tid) {
    m_tag_tid = tag_tid;
    m_tag_data = tag_data;
  }
  // 只有新获得本地归属时才触发提升通知。
  bool promoted_to_primary = (!was_tag_owner && is_tag_owner(m_lock));

  bool resync_requested = false;
  // 即使标签没有变化，也需检查客户端重新同步标志。
  r = check_resync_requested(&resync_requested);
  // 读取失败时停止通知，之前已更新的标签不回退。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to check if a resync was requested" << dendl;
    return;
  }

  // 复制监听者集合，后续新增者不参与本轮。
  Listeners listeners(m_listeners);
  // 标记通知进行中，使移除路径等待快照使用结束。
  m_listener_notify = true;
  // 锁外调用监听者，避免长时间占用状态锁。
  locker.unlock();

  // 本轮同时满足两种条件时优先通知提升。
  if (promoted_to_primary) {
    // 逐一告知快照中的监听者本地已成为主站点。
    for (auto listener : listeners) {
      listener->handle_promoted();
    }
  // 没有提升且请求重新同步时才发送同步通知。
  } else if (resync_requested) {
    // 将同步请求传递给本轮全部监听者。
    for (auto listener : listeners) {
      listener->handle_resync();
    }
  }

  // 重新取锁清除占用标记，再唤醒移除或下一轮通知。
  locker.lock();
  m_listener_notify = false;
  m_listener_cond.notify_all();
}

// 持锁将监听指针加入集合，同一指针重复登记会合并。
template <typename I>
void Journal<I>::add_listener(journal::Listener *listener) {
  std::lock_guard locker{m_lock};
  m_listeners.insert(listener);
}

// 等当前通知不再借用监听者指针后再移除。
template <typename I>
void Journal<I>::remove_listener(journal::Listener *listener) {
  // 使用可释放的锁，使通知结束路径能重新取锁。
  std::unique_lock locker{m_lock};
  // 循环检查通知标记，确保快照不再使用待移除指针。
  m_listener_cond.wait(locker, [this] { return !m_listener_notify; });
  // 在锁内删除，后续通知快照不再包含它。
  m_listeners.erase(listener);
}

} // namespace librbd

#ifndef TEST_F
template class librbd::Journal<librbd::ImageCtx>;
#endif
