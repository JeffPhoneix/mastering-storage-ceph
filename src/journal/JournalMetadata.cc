// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/JournalMetadata.h"
#include "journal/Utils.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "cls/journal/cls_journal_client.h"
#include <functional>
#include <set>

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "JournalMetadata: " << this << " "

namespace journal {

using namespace cls::journal;

namespace {

// 单次客户端查询把请求参数、返回缓冲和调用者回调保留到解码结束。
struct C_GetClient : public Context {
  // 查询日志使用宿主的进程环境。
  CephContext *cct;
  // 借用日志头所在池的操作上下文。
  librados::IoCtx &ioctx;
  // 在异步读取期间引用宿主保存的头对象名。
  const std::string &oid;
  // 关闭路径通过此跟踪器等待查询结束。
  AsyncOpTracker &async_op_tracker;
  // 复制目标客户端标识，允许查询调用者以外的记录。
  std::string client_id;
  // 调用者提供的客户端输出地址。
  cls::journal::Client *client;
  // 同时接收读取和解码错误的完成回调。
  Context *on_finish;

  // 保存对象类返回的编码记录。
  bufferlist out_bl;

  // 将请求输入和输出地址绑定到同一个异步上下文。
  C_GetClient(CephContext *cct, librados::IoCtx &ioctx, const std::string &oid,
              AsyncOpTracker &async_op_tracker, const std::string &client_id,
              cls::journal::Client *client, Context *on_finish)
    : cct(cct), ioctx(ioctx), oid(oid), async_op_tracker(async_op_tracker),
      client_id(client_id), client(client), on_finish(on_finish) {
    // 提交前先登记，避免关闭先于结果处理结束。
    async_op_tracker.start_op();
  }
  // 整次查询销毁时解除跟踪。
  ~C_GetClient() override {
    async_op_tracker.finish_op();
  }

  // 从客户端标识开始一次独立查询。
  virtual void send() {
    send_get_client();
  }

  // 在日志头上构造按键读取并指定解码入口。
  void send_get_client() {
    ldout(cct, 20) << "C_GetClient: " << __func__ << dendl;

    librados::ObjectReadOperation op;
    // 查询指定客户端的完整记录，包含其提交位置。
    client::get_client_start(&op, client_id);

    // 将异步读结果路由回仍持有输出缓冲的请求。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_GetClient, &C_GetClient::handle_get_client>);

    // 零返回只说明已受理，实际读结果由回调接收。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    // 提交后释放本地完成对象引用。
    comp->release();
  }

  // 读取成功才尝试解释返回缓冲。
  void handle_get_client(int r) {
    ldout(cct, 20) << "C_GetClient: " << __func__ << ": r=" << r << dendl;

    // 读取错误直接传递，不用解码结果覆盖。
    if (r == 0) {
      auto it = out_bl.cbegin();
      // 把解码状态作为最终查询结果。
      r = client::get_client_finish(&it, client);
    }
    // 进入完成回调并结束该请求的生命周期。
    complete(r);
  }

  // 在解除跟踪前通知结果接收者。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 标签分配分为读候选号、竞争创建和回读三个阶段。
struct C_AllocateTag : public Context {
  // 记录各阶段返回码所用的进程环境。
  CephContext *cct;
  // 多轮请求共用日志头所在池。
  librados::IoCtx &ioctx;
  // 保证候选号读取和创建针对同一日志头。
  const std::string &oid;
  // 重试期间持续占用同一个在途计数。
  AsyncOpTracker &async_op_tracker;
  // 上层请求的标签类别，创建重试时保持不变。
  uint64_t tag_class;
  // 暂存数据和候选号，成功后替换为完整标签。
  Tag *tag;
  // 仅在整个分配流程结束后通知一次。
  Context *on_finish;

  // 读候选号和读完整标签复用此返回缓冲。
  bufferlist out_bl;

  // 保存跨多次异步调用仍需使用的分配参数。
  C_AllocateTag(CephContext *cct, librados::IoCtx &ioctx,
                const std::string &oid, AsyncOpTracker &async_op_tracker,
                uint64_t tag_class, const bufferlist &data, Tag *tag,
                Context *on_finish)
    : cct(cct), ioctx(ioctx), oid(oid), async_op_tracker(async_op_tracker),
      tag_class(tag_class), tag(tag), on_finish(on_finish) {
    // 一次登记覆盖可能多轮的编号竞争。
    async_op_tracker.start_op();
    // 先复制私有数据，后续重试只需更换编号。
    tag->data = data;
  }
  // 终态回调结束才允许关闭继续。
  ~C_AllocateTag() override {
    async_op_tracker.finish_op();
  }

  // 首次分配和编号过期后的重试使用同一读取流程。
  void send() {
    send_get_next_tag_tid();
  }

  // 读取候选编号本身不会独占该编号。
  void send_get_next_tag_tid() {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << dendl;

    librados::ObjectReadOperation op;
    // 从日志头查询下一可创建标签号。
    client::get_next_tag_tid_start(&op);

    // 异步结果进入候选号解码阶段。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_AllocateTag, &C_AllocateTag::handle_get_next_tag_tid>);

    // 重试前清掉上一轮输出，确保从新结果起点解码。
    out_bl.clear();
    // 请求受理后只保留异步路径需要的完成对象引用。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    comp->release();
  }

  // 取得有效候选号才继续创建。
  void handle_get_next_tag_tid(int r) {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << ": r=" << r << dendl;

    // 底层读取成功后再解析编号到调用者的标签对象。
    if (r == 0) {
      auto iter = out_bl.cbegin();
      r = client::get_next_tag_tid_finish(&iter, &tag->tid);
    }
    // 查询或解码失败均终止分配。
    if (r < 0) {
      complete(r);
      return;
    }
    // 用本轮读到的编号尝试创建，冲突由写入结果判断。
    send_tag_create();
  }

  // 将候选号、类别和私有数据作为一次对象类写操作提交。
  void send_tag_create() {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << dendl;

    librados::ObjectWriteOperation op;
    // 由服务端检查候选号是否仍可用。
    client::tag_create(&op, tag->tid, tag_class, tag->data);

    // 写入结果交给能识别编号竞争的回调。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_AllocateTag, &C_AllocateTag::handle_tag_create>);

    // 这里只确认创建请求送出，尚不能向上层返回标签。
    int r = ioctx.aio_operate(oid, comp, &op);
    ceph_assert(r == 0);
    comp->release();
  }

  // 区分可重试的候选号过期和其他创建失败。
  void handle_tag_create(int r) {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << ": r=" << r << dendl;

    // 其他写者已推进编号时重新读取，不能原样重发旧编号。
    if (r == -ESTALE) {
      send_get_next_tag_tid();
      return;
    // 其余错误直接结束，避免把任意失败当作竞争。
    } else if (r < 0) {
      complete(r);
      return;
    }

    // 创建成功后仍需回读服务端最终保存的标签。
    send_get_tag();
  }

  // 用刚刚创建成功的编号查询实际标签内容。
  void send_get_tag() {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << dendl;

    librados::ObjectReadOperation op;
    // 回读按编号定位，无需再次分配。
    client::get_tag_start(&op, tag->tid);

    // 将读回结果交给最终输出阶段。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_AllocateTag, &C_AllocateTag::handle_get_tag>);

    // 丢弃候选号响应，下一次解码期望的是完整标签。
    out_bl.clear();
    // 读回失败时创建可能已经生效。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    comp->release();
  }

  // 先解码到临时对象，避免部分解码覆盖输出。
  void handle_get_tag(int r) {
    ldout(cct, 20) << "C_AllocateTag: " << __func__ << ": r=" << r << dendl;

    // 读失败时保留底层错误，不重新创建标签。
    if (r == 0) {
      auto iter = out_bl.cbegin();

      cls::journal::Tag journal_tag;
      // 由对象类客户端还原实际类别及标签数据。
      r = client::get_tag_finish(&iter, &journal_tag);
      // 仅完整解码成功才替换先前保存的候选号和数据。
      if (r == 0) {
        *tag = journal_tag;
      }
    }
    // 以读回或解码结果结束整个请求。
    complete(r);
  }

  // 把最终结果交给外层的更新通知逻辑。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 已知编号时直接读取标签，不经过创建流程。
struct C_GetTag : public Context {
  // 借用宿主的进程环境。
  CephContext *cct;
  // 指向保存标签的日志头所在池。
  librados::IoCtx &ioctx;
  // 异步请求使用的日志头对象名。
  const std::string &oid;
  // 让关闭流程等待解码结束。
  AsyncOpTracker &async_op_tracker;
  // 精确指定要取回的标签号。
  uint64_t tag_tid;
  // 调用者保留到完成时的输出对象。
  JournalMetadata::Tag *tag;
  // 用于交付单次查询结果。
  Context *on_finish;

  // 持有异步返回字节直到解码。
  bufferlist out_bl;

  // 固定标签号和输出位置，避免依赖调用栈上的参数。
  C_GetTag(CephContext *cct, librados::IoCtx &ioctx, const std::string &oid,
           AsyncOpTracker &async_op_tracker, uint64_t tag_tid,
           JournalMetadata::Tag *tag, Context *on_finish)
    : cct(cct), ioctx(ioctx), oid(oid), async_op_tracker(async_op_tracker),
      tag_tid(tag_tid), tag(tag), on_finish(on_finish) {
    // 从请求建立起覆盖异步读取。
    async_op_tracker.start_op();
  }
  // 请求回调结束时撤销登记。
  ~C_GetTag() override {
    async_op_tracker.finish_op();
  }

  // 启动按编号读取。
  void send() {
    send_get_tag();
  }

  // 将标签查询编码进一次日志头读操作。
  void send_get_tag() {
    librados::ObjectReadOperation op;
    // 按标签号查询，区别于按类别分页列举。
    client::get_tag_start(&op, tag_tid);

    // 完成对象保存返回该请求的入口。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_GetTag, &C_GetTag::handle_get_tag>);

    // 提交读取后释放本地完成引用，结果仍写入成员缓冲。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    comp->release();
  }

  // 将对象类响应还原到调用者的标签。
  void handle_get_tag(int r) {
    // 读取失败时跳过解码并原样传错。
    if (r == 0) {
      auto iter = out_bl.cbegin();
      // 解码失败也通过同一完成路径报告。
      r = client::get_tag_finish(&iter, tag);
    }
    complete(r);
  }

  // 将单个标签的最终状态交还调用方。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 分页读取客户端可见的标签，跨页保留游标与筛选条件。
struct C_GetTags : public Context {
  // 复用宿主的进程环境。
  CephContext *cct;
  // 每一页都从同一池读取。
  librados::IoCtx &ioctx;
  // 分页期间固定日志头对象。
  const std::string &oid;
  // 服务端据此选择当前客户端可见的标签。
  const std::string &client_id;
  // 一次登记覆盖全部分页请求。
  AsyncOpTracker &async_op_tracker;
  // 非零时从该编号之后继续，零表示未设置下界。
  uint64_t start_after_tag_tid;
  // 未指定类别时不限制标签类别。
  boost::optional<uint64_t> tag_class;
  // 调用者的累积列表，后页失败时前页结果仍在。
  JournalMetadata::Tags *tags;
  // 最后一页或首个错误才触发的回调。
  Context *on_finish;

  // 每页最多取六十四个标签，满页须继续查询。
  const uint64_t MAX_RETURN = 64;
  // 每次发起下一页前清空原始响应。
  bufferlist out_bl;

  // 保存分页起点和过滤条件，后续仅改变游标。
  C_GetTags(CephContext *cct, librados::IoCtx &ioctx, const std::string &oid,
            const std::string &client_id, AsyncOpTracker &async_op_tracker,
            uint64_t start_after_tag_tid,
            const boost::optional<uint64_t> &tag_class,
            JournalMetadata::Tags *tags, Context *on_finish)
    : cct(cct), ioctx(ioctx), oid(oid), client_id(client_id),
      async_op_tracker(async_op_tracker),
      start_after_tag_tid(start_after_tag_tid), tag_class(tag_class),
      tags(tags), on_finish(on_finish) {
    // 分页间不释放在途计数，防止关闭中途越过请求。
    async_op_tracker.start_op();
  }
  // 整个列举请求销毁时归还计数。
  ~C_GetTags() override {
    async_op_tracker.finish_op();
  }

  // 从调用者给出的游标读取第一页。
  void send() {
    send_tag_list();
  }

  // 使用本轮游标发起一次有数量上限的查询。
  void send_tag_list() {
    librados::ObjectReadOperation op;
    // 每一页都传入相同的客户端标识和可选类别。
    client::tag_list_start(&op, start_after_tag_tid, MAX_RETURN, client_id,
                           tag_class);

    // 回调根据实际返回条数决定是否继续。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_GetTags, &C_GetTags::handle_tag_list>);

    // 已解码页保存在输出列表中，原始缓冲可复用。
    out_bl.clear();
    // 发出本页读取并把响应保留到回调。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    comp->release();
  }

  // 成功页按编号依次并入结果，满页时继续异步读取。
  void handle_tag_list(int r) {
    // 读失败时结束分页并保留已有结果。
    if (r == 0) {
      std::set<cls::journal::Tag> journal_tags;
      auto iter = out_bl.cbegin();
      // 先解码成有序集合再推进游标。
      r = client::tag_list_finish(&iter, &journal_tags);
      // 解码失败不能使用不完整的页继续查询。
      if (r == 0) {
        // 逐条追加，最后一个编号成为下一页的起点。
        for (auto &journal_tag : journal_tags) {
          tags->push_back(journal_tag);
          start_after_tag_tid = journal_tag.tid;
        }

        // 满页无法判断是否到尾，恰好整页时还会再读一次。
        if (journal_tags.size() == MAX_RETURN) {
          send_tag_list();
          // 下一页接管完成责任，本轮不能提前通知。
          return;
        }
      }
    }
    // 短页、空页或错误均在此结束。
    complete(r);
  }

  // 对全部页面只交付一次最终状态。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 此包装可顺序通知两个等待者，当前刷写实现另用回调队列收尾。
struct C_FlushCommitPosition : public Context {
  // 可选的原位置回调。
  Context *commit_position_ctx;
  // 在原位置回调之后执行的等待者。
  Context *on_finish;

  // 绑定两个接收同一结果的回调。
  C_FlushCommitPosition(Context *commit_position_ctx, Context *on_finish)
    : commit_position_ctx(commit_position_ctx), on_finish(on_finish) {
  }
  // 先通知位置所属请求，再通知外部等待者。
  void finish(int r) override {
    // 没有原位置回调时仍要结束显式等待。
    if (commit_position_ctx != nullptr) {
      commit_position_ctx->complete(r);
    }
    on_finish->complete(r);
  }
};

// 通过查找更晚的可见标签判断回放中的标签是否过期。
struct C_AssertActiveTag : public Context {
  // 用于记录活动标签查询结果。
  CephContext *cct;
  // 读取日志头所需的池上下文。
  librados::IoCtx &ioctx;
  // 指向当前日志的标签集合。
  const std::string &oid;
  // 使在途的活动性判断纳入关闭等待。
  AsyncOpTracker &async_op_tracker;
  // 按发起回放的客户端限定可见范围。
  std::string client_id;
  // 与返回集合最大编号比较的候选标签。
  uint64_t tag_tid;
  // 回放器通过此回调区分过期和读取失败。
  Context *on_finish;

  // 保存有限数量的标签查询结果。
  bufferlist out_bl;

  // 固定本次要验证的客户端和标签号。
  C_AssertActiveTag(CephContext *cct, librados::IoCtx &ioctx,
                    const std::string &oid, AsyncOpTracker &async_op_tracker,
                    const std::string &client_id, uint64_t tag_tid,
                    Context *on_finish)
    : cct(cct), ioctx(ioctx), oid(oid), async_op_tracker(async_op_tracker),
      client_id(client_id), tag_tid(tag_tid), on_finish(on_finish) {
    // 异步检查发起前登记在途操作。
    async_op_tracker.start_op();
  }
  // 回放器接收结果后才释放计数。
  ~C_AssertActiveTag() override {
    async_op_tracker.finish_op();
  }

  // 最多取两条以兼容零游标可能返回标签零本身的情况。
  void send() {
    ldout(cct, 20) << "C_AssertActiveTag: " << __func__ << dendl;

    librados::ObjectReadOperation op;
    // 不限类别，只关心客户端能否看到更新编号。
    client::tag_list_start(&op, tag_tid, 2, client_id, boost::none);

    // 把查询结果交给最大编号比较逻辑。
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      this, &utils::rados_state_callback<
        C_AssertActiveTag, &C_AssertActiveTag::handle_send>);

    // 提交成功后等待异步响应，不能根据提交结果判断过期。
    int r = ioctx.aio_operate(oid, comp, &op, &out_bl);
    ceph_assert(r == 0);
    comp->release();
  }

  // 仅在查询和解码成功后才判断新旧关系。
  void handle_send(int r) {
    ldout(cct, 20) << "C_AssertActiveTag: " << __func__ << ": r=" << r << dendl;

    std::set<cls::journal::Tag> tags;
    // 读取错误直接留给回放器处理。
    if (r == 0) {
      auto it = out_bl.cbegin();
      // 还原有序集合以便从末尾取最大编号。
      r = client::tag_list_finish(&it, &tags);
    }

    // NOTE: since 0 is treated as an uninitialized list filter, we need to
    // load to entries and look at the last tid
    // 空集合或只看到自身都不能证明过期，必须有严格更大的编号。
    if (r == 0 && !tags.empty() && tags.rbegin()->tid > tag_tid) {
      r = -ESTALE;
    }
    complete(r);
  }

  // 将过期、查询出错或未发现更新交给回放器。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

} // anonymous namespace

// 绑定日志头、客户端和外部异步设施，监听上下文随实例存活。
JournalMetadata::JournalMetadata(ContextWQ *work_queue, SafeTimer *timer,
                                 ceph::mutex *timer_lock, librados::IoCtx &ioctx,
                                 const std::string &oid,
                                 const std::string &client_id,
                                 const Settings &settings)
    : m_oid(oid),
      m_client_id(client_id), m_settings(settings),
      m_work_queue(work_queue), m_timer(timer), m_timer_lock(timer_lock),
      m_watch_ctx(this)
{
  // 复制池操作上下文，使本实例单独持有日志头访问环境。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext*>(m_ioctx.cct());
}

// 在状态锁内检查关闭路径已清除初始化标志。
JournalMetadata::~JournalMetadata() {
  std::lock_guard locker{m_lock};
  ceph_assert(!m_initialized);
}

// 先建立监听，再依次读取布局和可变状态。
void JournalMetadata::init(Context *on_finish) {
  {
    // 锁内占用初始化状态，防止重复启动。
    std::lock_guard locker{m_lock};
    ceph_assert(!m_initialized);
    m_initialized = true;
  }

  // chain the init sequence (reverse order)
  // 最终回调交由工作队列派发，避免在底层监听回调中直接完成。
  on_finish = utils::create_async_context_callback(
    this, on_finish);
  // 布局读取与监听失败都汇入同一初始化收尾入口。
  on_finish = new C_ImmutableMetadata(this, on_finish);
  on_finish = new LambdaContext([this, on_finish](int r) {
      // 监听未建立时清空句柄并跳过后续元数据查询。
      if (r < 0) {
        lderr(m_cct) << __func__ << ": failed to watch journal"
                     << cpp_strerror(r) << dendl;
	// 与关闭路径互斥清理无效句柄。
	std::lock_guard locker{m_lock};
        m_watch_handle = 0;
        on_finish->complete(r);
        return;
      }

      // 监听成功后读取只需初始化一次的布局字段。
      get_immutable_metadata(&m_order, &m_splay_width, &m_pool_id, on_finish);
    });

  // 将监听建立结果交给上面组装的回调链。
  librados::AioCompletion *comp = librados::Rados::aio_create_completion(
    on_finish, utils::rados_ctx_callback);
  // 监听句柄供后续注销使用，受理成功不代表监听已建立。
  int r = m_ioctx.aio_watch(m_oid, comp, &m_watch_handle, &m_watch_ctx);
  ceph_assert(r == 0);
  // 本地引用释放后由异步完成路径继续。
  comp->release();
}

// 依次注销监听、刷写位置、排空监听回调并等待跟踪中的操作。
void JournalMetadata::shut_down(Context *on_finish) {

  ldout(m_cct, 20) << __func__ << dendl;

  uint64_t watch_handle = 0;
  {
    // 锁内取走原句柄并清除运行标志，重连任务以此判断是否退出。
    std::lock_guard locker{m_lock};
    m_initialized = false;
    std::swap(watch_handle, m_watch_handle);
  }

  // chain the shut down sequence (reverse order)
  // 最终关闭通知切回工作队列。
  on_finish = utils::create_async_context_callback(
    this, on_finish);
  on_finish = new LambdaContext([this, on_finish](int r) {
      ldout(m_cct, 20) << "shut_down: waiting for ops" << dendl;
      // 监听回调排空后再等它们可能发起的元数据操作。
      m_async_op_tracker.wait_for_ops(on_finish);
    });
  on_finish = new LambdaContext([this, on_finish](int r) {
      ldout(m_cct, 20) << "shut_down: flushing watch" << dendl;
      librados::Rados rados(m_ioctx);
      librados::AioCompletion *comp = librados::Rados::aio_create_completion(
        on_finish, utils::rados_ctx_callback);
      // 位置刷写阶段结束后等待已排队的监听回调退出。
      r = rados.aio_watch_flush(comp);
      ceph_assert(r == 0);
      comp->release();
    });
  on_finish = new LambdaContext([this, on_finish](int r) {
      // 即使注销失败也继续刷写，前一阶段错误未在这里透传。
      flush_commit_position(on_finish);
    });
  // 只有取得有效句柄才向底层发送注销请求。
  if (watch_handle != 0) {
    librados::AioCompletion *comp = librados::Rados::aio_create_completion(
      on_finish, utils::rados_ctx_callback);
    // 注销完成后进入位置刷写阶段。
    int r = m_ioctx.aio_unwatch(watch_handle, comp);
    ceph_assert(r == 0);
    comp->release();
  } else {
    // 没有监听也不能跳过其余关闭步骤。
    on_finish->complete(0);
  }
}

// 从日志头直接读取对象布局到调用者提供的地址。
void JournalMetadata::get_immutable_metadata(uint8_t *order,
					     uint8_t *splay_width,
					     int64_t *pool_id,
					     Context *on_finish) {
  client::get_immutable_metadata(m_ioctx, m_oid, order, splay_width, pool_id,
				 on_finish);
}

// 读取会随写入、裁剪和客户端变动而变化的字段。
void JournalMetadata::get_mutable_metadata(uint64_t *minimum_set,
					   uint64_t *active_set,
					   RegisteredClients *clients,
					   Context *on_finish) {
  client::get_mutable_metadata(m_ioctx, m_oid, minimum_set, active_set, clients,
			       on_finish);
}

// 以本实例标识创建客户端记录并在成功后广播。
void JournalMetadata::register_client(const bufferlist &data,
				      Context *on_finish) {
  ldout(m_cct, 10) << __func__ << ": " << m_client_id << dendl;
  librados::ObjectWriteOperation op;
  // 注册数据由上层定义，此处不解释其内容。
  client::client_register(&op, m_client_id, data);

  // 写失败直接通知调用者，成功则转交广播阶段。
  C_NotifyUpdate *ctx = new C_NotifyUpdate(this, on_finish);

  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, 
                                           utils::rados_ctx_callback);
  // 提交到日志头所在池，实际结果由完成对象接收。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 更新客户端私有数据，保留独立维护的提交位置。
void JournalMetadata::update_client(const bufferlist &data,
				    Context *on_finish) {
  ldout(m_cct, 10) << __func__ << ": " << m_client_id << dendl;
  librados::ObjectWriteOperation op;
  // 仅针对本实例对应客户端的数据字段构造写操作。
  client::client_update_data(&op, m_client_id, data);

  // 成功后通知其他观察者重读客户端集合。
  C_NotifyUpdate *ctx = new C_NotifyUpdate(this, on_finish);

  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);
  // 请求受理后由异步回调交付更新结果。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 注销当前客户端并通知其他实例刷新注册集合。
void JournalMetadata::unregister_client(Context *on_finish) {
  // 空标识不能经过此接口注销。
  ceph_assert(!m_client_id.empty());

  ldout(m_cct, 10) << __func__ << ": " << m_client_id << dendl;
  librados::ObjectWriteOperation op;
  // 以当前客户端键移除注册记录。
  client::client_unregister(&op, m_client_id);

  // 注销失败时不广播变更。
  C_NotifyUpdate *ctx = new C_NotifyUpdate(this, on_finish);

  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);
  // 提交后释放完成对象的本地引用，等待异步结果。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 分配完成并成功回读后再广播新标签。
void JournalMetadata::allocate_tag(uint64_t tag_class, const bufferlist &data,
                                   Tag *tag, Context *on_finish) {
  // 把更新通知包在完整分配流程之外，重试不会重复通知。
  on_finish = new C_NotifyUpdate(this, on_finish);
  C_AllocateTag *ctx = new C_AllocateTag(m_cct, m_ioctx, m_oid,
                                         m_async_op_tracker, tag_class,
                                         data, tag, on_finish);
  // 启动读取候选号的第一阶段。
  ctx->send();
}

// 按给定标识直读客户端，绕过最近一次刷新缓存。
void JournalMetadata::get_client(const std::string &client_id,
                                 cls::journal::Client *client,
                                 Context *on_finish) {
  C_GetClient *ctx = new C_GetClient(m_cct, m_ioctx, m_oid, m_async_op_tracker,
                                     client_id, client, on_finish);
  // 请求上下文接管读取和解码期间的在途计数。
  ctx->send();
}

// 按编号获取单个标签并把结果交给调用者。
void JournalMetadata::get_tag(uint64_t tag_tid, Tag *tag, Context *on_finish) {
  C_GetTag *ctx = new C_GetTag(m_cct, m_ioctx, m_oid, m_async_op_tracker,
                               tag_tid, tag, on_finish);
  // 发起异步查询，输出地址须保持有效。
  ctx->send();
}

// 为当前客户端列举指定范围内的标签。
void JournalMetadata::get_tags(uint64_t start_after_tag_tid,
                               const boost::optional<uint64_t> &tag_class,
                               Tags *tags, Context *on_finish) {
  C_GetTags *ctx = new C_GetTags(m_cct, m_ioctx, m_oid, m_client_id,
                                 m_async_op_tracker, start_after_tag_tid,
                                 tag_class, tags, on_finish);
  // 从起始游标发送第一页，后续页由请求自行驱动。
  ctx->send();
}

// 登记监听者前等待所有锁外遍历退出。
void JournalMetadata::add_listener(JournalMetadataListener *listener) {
  std::unique_lock locker{m_lock};
  // 等待时释放元数据锁，唤醒后重新检查通知计数。
  m_update_cond.wait(locker, [this] {
    return m_update_notifications <= 0;
  });
  // 在锁内追加，下一次通知才能看到此监听者。
  m_listeners.push_back(listener);
}

// 等到现有通知不再使用该指针后才允许移除。
void JournalMetadata::remove_listener(JournalMetadataListener *listener) {
  std::unique_lock locker{m_lock};
  // 条件等待释放锁，让通知线程能重新加锁并递减计数。
  m_update_cond.wait(locker, [this] {
    return m_update_notifications <= 0;
  });
  // 移除该地址的所有登记，所有权仍归注册方。
  m_listeners.remove(listener);
}

// 裁剪结束后异步推进日志头中的最小保留集合。
void JournalMetadata::set_minimum_set(uint64_t object_set) {
  // 把检查、发起写入和更新缓存放在同一临界区，避免并发回退。
  std::lock_guard locker{m_lock};

  ldout(m_cct, 20) << __func__ << ": current=" << m_minimum_set
                   << ", new=" << object_set << dendl;
  // 旧请求或相同下界无需重复写入。
  if (m_minimum_set >= object_set) {
    return;
  }

  librados::ObjectWriteOperation op;
  // 以对象集合为单位更新下界，同组各条带共用一个编号。
  client::set_minimum_set(&op, object_set);

  // 成功后仅广播变化，此接口没有上层写入回调。
  C_NotifyUpdate *ctx = new C_NotifyUpdate(this);
  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);
  // 受理后释放本地完成引用，实际写入仍在进行。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();

  // 先更新本地视图，此处没有异步失败回滚。
  m_minimum_set = object_set;
}

// 同步调用者等待异步推进活动集合的最终通知。
int JournalMetadata::set_active_set(uint64_t object_set) {
  C_SaferCond ctx;
  set_active_set(object_set, &ctx);
  // 异步入口退出时已释放元数据锁，回调可继续推进。
  return ctx.wait();
}

// 为新一组日志对象发布活动集合编号。
void JournalMetadata::set_active_set(uint64_t object_set, Context *on_finish) {
  // 串行比较和更新缓存，避免旧集合覆盖并发推进。
  std::lock_guard locker{m_lock};

  ldout(m_cct, 20) << __func__ << ": current=" << m_active_set
                   << ", new=" << object_set << dendl;
  // 本地值已覆盖目标时也按异步约定排队完成。
  if (m_active_set >= object_set) {
    m_work_queue->queue(on_finish, 0);
    return;
  }

  librados::ObjectWriteOperation op;
  // 将新集合号写入日志头供其他日志器发现。
  client::set_active_set(&op, object_set);

  // 广播完成或写失败后再交还上层回调。
  C_NotifyUpdate *ctx = new C_NotifyUpdate(this, on_finish);
  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);
  // 这里只检查异步提交是否被受理。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();

  // 缓存在写回之前即可见，不能用它证明服务端写成功。
  m_active_set = object_set;
}

// 请求服务端检查当前客户端是否已经能看到后继标签。
void JournalMetadata::assert_active_tag(uint64_t tag_tid, Context *on_finish) {
  // 在元数据锁内构造并送出检查，实际判断在异步回调中完成。
  std::lock_guard locker{m_lock};

  C_AssertActiveTag *ctx = new C_AssertActiveTag(m_cct, m_ioctx, m_oid,
                                                 m_async_op_tracker,
                                                 m_client_id, tag_tid,
                                                 on_finish);
  // 从候选标签附近查询至多两条记录。
  ctx->send();
}

// 同步等待位置刷写链收尾，此接口丢弃返回码。
void JournalMetadata::flush_commit_position() {
  ldout(m_cct, 20) << __func__ << dendl;

  C_SaferCond ctx;
  flush_commit_position(&ctx);
  ctx.wait();
}

// 将定时写回提前，并把显式等待者并入在途批次。
void JournalMetadata::flush_commit_position(Context *on_safe) {
  ldout(m_cct, 20) << __func__ << dendl;

  // 同时保护定时事件和待写回调，避免定时触发与显式刷写重复提交。
  std::scoped_lock locker{*m_timer_lock, m_lock};
  // 既无待写位置也无在途批次时不用发送对象操作。
  if (m_commit_position_ctx == nullptr && m_flush_commits_in_progress == 0) {
    // nothing to flush
    // 有等待者也通过队列完成，避免持锁回调。
    if (on_safe != nullptr) {
      m_work_queue->queue(on_safe, 0);
    }
    return;
  }

  // 空回调只要求发送，不参加完成等待。
  if (on_safe != nullptr) {
    m_flush_commit_position_ctxs.push_back(on_safe);
  }
  // 仅有在途批次时由最后结束的批次通知刚登记的等待者。
  if (m_commit_position_ctx == nullptr) {
    return;
  }

  // 先撤销定时事件，再在同一对锁下接管提交。
  cancel_commit_task();
  // 立即发送最新合并位置，后续推进可以安排下一批。
  handle_commit_position_task();
}

// 回放跳过或交付条目后，防止新追加复用已见序号。
void JournalMetadata::reserve_entry_tid(uint64_t tag_tid, uint64_t entry_tid) {
  // 与序号分配共用锁，避免恢复进度覆盖更大的下一序号。
  std::lock_guard locker{m_lock};
  uint64_t &allocated_entry_tid = m_allocated_entry_tids[tag_tid];
  // 只有当前游标未越过该条目才推进到它的后一个序号。
  if (allocated_entry_tid <= entry_tid) {
    allocated_entry_tid = entry_tid + 1;
  }
}

// 回放器用上一次记录的序号检查同标签内是否出现缺口。
bool JournalMetadata::get_last_allocated_entry_tid(uint64_t tag_tid,
                                                   uint64_t *entry_tid) const {
  // 在同一把锁下查表并换算，避免读到更新中的游标。
  std::lock_guard locker{m_lock};

  AllocatedEntryTids::const_iterator it = m_allocated_entry_tids.find(tag_tid);
  // 首次遇到该标签时没有已知前驱。
  if (it == m_allocated_entry_tids.end()) {
    return false;
  }

  // 表内保存下一可用值，因此须减一才能得到上次序号。
  ceph_assert(it->second > 0);
  *entry_tid = it->second - 1;
  return true;
}

// 监听和布局读取都成功后才加载可变状态。
void JournalMetadata::handle_immutable_metadata(int r, Context *on_init) {
  // 任一前置阶段失败即把错误交给初始化等待者。
  if (r < 0) {
    lderr(m_cct) << "failed to initialize immutable metadata: "
                 << cpp_strerror(r) << dendl;
    on_init->complete(r);
    return;
  }

  ldout(m_cct, 10) << "initialized immutable metadata" << dendl;
  // 首次刷新还要确认本客户端已注册。
  refresh(on_init);
}

// 每次触发都发起读取，等待者在重叠的刷新全部结束后统一完成。
void JournalMetadata::refresh(Context *on_complete) {
  ldout(m_cct, 10) << "refreshing mutable metadata" << dendl;

  {
    // 在发出读取前一起登记回调和计数，避免另一批提前取走等待者。
    std::lock_guard locker{m_lock};
    // 监听触发的刷新可不要求单独通知。
    if (on_complete != nullptr) {
      m_refresh_ctxs.push_back(on_complete);
    }
    ++m_refreshes_in_progress;
  }

  // 各次读取独占输出对象，避免在合并前互相覆盖。
  auto refresh = new C_Refresh(this);
  // 把三类可变字段读入本次刷新上下文。
  get_mutable_metadata(&refresh->minimum_set, &refresh->active_set,
		       &refresh->registered_clients, refresh);
}

// 合并有效快照，随后在锁外通知监听者和本批等待者。
void JournalMetadata::handle_refresh_complete(C_Refresh *refresh, int r) {
  ldout(m_cct, 10) << "refreshed mutable metadata: r=" << r << dendl;

  // 从核对客户端到发布缓存保持互斥。
  m_lock.lock();
  // 读取失败不替换缓存，但仍须结算在途刷新。
  if (r == 0) {
    Client client(m_client_id, bufferlist());
    RegisteredClients::iterator it = refresh->registered_clients.find(client);
    // 必须在本次快照中找到当前客户端才能采用它。
    if (it != refresh->registered_clients.end()) {
      // 已断开仍发布记录，监听者可以观察到状态变化。
      if (it->state == cls::journal::CLIENT_STATE_DISCONNECTED) {
	ldout(m_cct, 0) << "client flagged disconnected: " << m_client_id
			<< dendl;
      }
      // 集合编号取较大值，防止旧响应回退本地已推进的边界。
      m_minimum_set = std::max(m_minimum_set, refresh->minimum_set);
      m_active_set = std::max(m_active_set, refresh->active_set);
      // 客户端列表整份替换，自身记录取自同一份响应。
      m_registered_clients = refresh->registered_clients;
      m_client = *it;

      // 解锁前增加通知计数，使增删监听者的线程等待本轮遍历。
      ++m_update_notifications;
      m_lock.unlock();
      // 逐个在锁外通知，允许监听者重新查询缓存。
      for (Listeners::iterator it = m_listeners.begin();
           it != m_listeners.end(); ++it) {
        (*it)->handle_update(this);
      }
      // 重新持锁后结算本轮遍历，期间可能又有刷新开始通知。
      m_lock.lock();
      // 只有最后一批退出才能允许修改列表。
      if (--m_update_notifications == 0) {
        m_update_cond.notify_all();
      }
    } else {
      lderr(m_cct) << "failed to locate client: " << m_client_id << dendl;
      // 未注册时返回找不到客户端，保留先前缓存。
      r = -ENOENT;
    }
  }

  Contexts refresh_ctxs;
  ceph_assert(m_refreshes_in_progress > 0);
  --m_refreshes_in_progress;
  // 仅最后结束的刷新接管全部等待者。
  if (m_refreshes_in_progress == 0) {
    std::swap(refresh_ctxs, m_refresh_ctxs);
  }
  m_lock.unlock();

  // 在锁外统一交付最后一轮的结果，之前各轮错误未汇总。
  for (auto ctx : refresh_ctxs) {
    ctx->complete(r);
  }
}

// 显式刷写接管已排定的延迟任务。
void JournalMetadata::cancel_commit_task() {
  ldout(m_cct, 20) << __func__ << dendl;

  // 定时锁阻止事件同时触发，元数据锁保护任务和对应位置回调。
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_commit_position_ctx != nullptr);
  ceph_assert(m_commit_position_task_ctx != nullptr);
  // 撤销事件后清空句柄，位置回调留给立即提交路径。
  m_timer->cancel_event(m_commit_position_task_ctx);
  m_commit_position_task_ctx = NULL;
}

// 把提交间隔内推进的多个位置合并到一次写操作。
void JournalMetadata::schedule_commit_task() {
  ldout(m_cct, 20) << __func__ << dendl;

  // 调用方同时持有两把锁，确保等待写回的位置已有对应回调。
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_commit_position_ctx != nullptr);
  // 已有定时事件时只替换位置，不向后推迟截止时间。
  if (m_commit_position_task_ctx == nullptr) {
    m_commit_position_task_ctx =
      // 按设置的秒数延迟，任务触发时才读取最新位置。
      m_timer->add_event_after(m_settings.commit_interval,
			       new C_CommitPositionTask(this));
  }
}

// 定时到期和显式刷写共用同一条位置提交链。
void JournalMetadata::handle_commit_position_task() {
  // 两把锁使摘取事件、回调和生成写请求对应同一批位置。
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ldout(m_cct, 20) << __func__ << ": "
                   << "client_id=" << m_client_id << ", "
                   << "commit_position=" << m_commit_position << dendl;

  // 先清空任务和待写回调槽，允许后续进度独立排期。
  m_commit_position_task_ctx = nullptr;
  Context* commit_position_ctx = nullptr;
  std::swap(commit_position_ctx, m_commit_position_ctx);

  // 跟踪器负责关闭等待，批次计数负责显式刷写等待。
  m_async_op_tracker.start_op();
  ++m_flush_commits_in_progress;

  // 从最后的收尾步骤向前组装回调链。
  Context* ctx = new LambdaContext([this, commit_position_ctx](int r) {
      Contexts flush_commit_position_ctxs;
      // 在锁内减少在途批次，避免多个完成者重复取走等待队列。
      m_lock.lock();
      ceph_assert(m_flush_commits_in_progress > 0);
      --m_flush_commits_in_progress;
      // 仍有其他批次时把显式等待者留给最后一个完成者。
      if (m_flush_commits_in_progress == 0) {
        std::swap(flush_commit_position_ctxs, m_flush_commit_position_ctxs);
      }
      m_lock.unlock();

      // 此处固定返回成功，不能从位置回调反推出底层写入结果。
      commit_position_ctx->complete(0);
      // 锁外依次结束显式等待，允许回调再次发起刷写。
      for (auto ctx : flush_commit_position_ctxs) {
        ctx->complete(0);
      }
      // 等外部回调返回后才结束本批的关闭跟踪。
      m_async_op_tracker.finish_op();
    });
  // 主动刷新成功才广播，失败也会进入上面的收尾回调。
  ctx = new C_NotifyUpdate(this, ctx);
  ctx = new LambdaContext([this, ctx](int r) {
      // manually kick of a refresh in case the notification is missed
      // and ignore the next notification that we are about to send
      // 在锁内预留一次跳过通知的计数，避免主动刷新后重复读取。
      m_lock.lock();
      ++m_ignore_watch_notifies;
      m_lock.unlock();

      // 不依赖广播回送，直接从日志头重读状态。
      refresh(ctx);
    });
  ctx = new LambdaContext([this, ctx](int r) {
      // 此处未检查位置写入返回码，失败也会进入落后客户端检查。
      schedule_laggy_clients_disconnect(ctx);
    });

  librados::ObjectWriteOperation op;
  // 将当前客户端各条带的合并位置编码进日志头写操作。
  client::client_commit(&op, m_client_id, m_commit_position);

  auto comp = librados::Rados::aio_create_completion(ctx,                                                     utils::rados_ctx_callback);
  // 异步受理后由回调链继续，送出请求不等于位置已持久化。
  int r = m_ioctx.aio_operate(m_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 通过共享定时器延迟重建监听。
void JournalMetadata::schedule_watch_reset() {
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  // 一秒后重试，任务自身纳入关闭等待。
  m_timer->add_event_after(1, new C_WatchReset(this));
}

// 定时任务到期后重建监听并补读断连期间的变化。
void JournalMetadata::handle_watch_reset() {
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  // 已开始关闭时停止重试，不再登记新监听。
  if (!m_initialized) {
    return;
  }

  // 重新订阅原日志头，成功时取得新句柄。
  int r = m_ioctx.watch2(m_oid, &m_watch_handle, &m_watch_ctx);
  // 重建失败按原因记录，以下分支最终都会再次排期。
  if (r < 0) {
    if (r == -ENOENT) {
      ldout(m_cct, 5) << __func__ << ": journal header not found" << dendl;
    } else if (r == -EBLOCKLISTED) {
      ldout(m_cct, 5) << __func__ << ": client blocklisted" << dendl;
    } else {
      lderr(m_cct) << __func__ << ": failed to watch journal: "
                   << cpp_strerror(r) << dendl;
    }
    // 即使本次重建返回对象不存在也会继续重试。
    schedule_watch_reset();
  } else {
    ldout(m_cct, 10) << __func__ << ": reset journal watch" << dendl;
    // 监听恢复后主动重读，补上断连期间错过的通知。
    refresh(NULL);
  }
}

// 收到变更提示先应答，再决定是否需要刷新缓存。
void JournalMetadata::handle_watch_notify(uint64_t notify_id, uint64_t cookie) {
  ldout(m_cct, 10) << "journal header updated" << dendl;

  bufferlist bl;
  // 按通知号和监听句柄应答，发送者无需等本地刷新结束。
  m_ioctx.notify_ack(m_oid, notify_id, cookie, bl);

  {
    // 与主动刷新路径互斥消费忽略计数。
    std::lock_guard locker{m_lock};
    // 只按次数跳过通知，不核对发送者身份。
    if (m_ignore_watch_notifies > 0) {
      --m_ignore_watch_notifies;
      return;
    }
  }

  // 没有可抵扣的主动刷新时重新查询日志头。
  refresh(NULL);
}

// 监听出错后清除旧订阅，按运行状态判断是否延迟重建。
void JournalMetadata::handle_watch_error(int err) {
  if (err == -ENOTCONN) {
    ldout(m_cct, 5) << "journal watch error: header removed" << dendl;
  } else if (err == -EBLOCKLISTED) {
    lderr(m_cct) << "journal watch error: client blocklisted" << dendl;
  } else {
    lderr(m_cct) << "journal watch error: " << cpp_strerror(err) << dendl;
  }

  // 同时保护旧句柄清理和新定时任务登记。
  std::scoped_lock locker{*m_timer_lock, m_lock};

  // release old watch on error
  // 关闭路径可能已取走句柄，避免再次注销。
  if (m_watch_handle != 0) {
    // 注销后清零，重建成功前没有有效订阅。
    m_ioctx.unwatch2(m_watch_handle);
    m_watch_handle = 0;
  }

  // 初次监听错误为对象不存在或已开始关闭时不安排重建。
  if (m_initialized && err != -ENOENT) {
    schedule_watch_reset();
  }
}

// 为一次交付分配本地提交顺序并保存它的实际日志位置。
uint64_t JournalMetadata::allocate_commit_tid(uint64_t object_num,
                                              uint64_t tag_tid,
                                              uint64_t entry_tid) {
  // 锁内同时递增和插表，确保确认路径看不到缺失的位置。
  std::lock_guard locker{m_lock};
  // 从一开始编号，零留作尚无提交的初值。
  uint64_t commit_tid = ++m_commit_tid;
  // 新记录先处于未确认状态，等待上层完成对应操作。
  m_pending_commit_tids[commit_tid] = CommitEntry(object_num, tag_tid,
                                                  entry_tid);

  ldout(m_cct, 20) << "allocated commit tid: commit_tid=" << commit_tid << " ["
                   << "object_num=" << object_num << ", "
                   << "tag_tid=" << tag_tid << ", "
                   << "entry_tid=" << entry_tid << "]"
                   << dendl;
  return commit_tid;
}

// 对象装不下条目时修正尚未提交的目标位置。
void JournalMetadata::overflow_commit_tid(uint64_t commit_tid,
                                          uint64_t object_num) {
  // 与连续提交移除表项互斥，避免更新已消费的位置。
  std::lock_guard locker{m_lock};

  auto it = m_pending_commit_tids.find(commit_tid);
  // 只允许仍待提交的条目向编号更大的对象迁移。
  ceph_assert(it != m_pending_commit_tids.end());
  ceph_assert(it->second.object_num < object_num);

  ldout(m_cct, 20) << __func__ << ": "
                   << "commit_tid=" << commit_tid << ", "
                   << "old_object_num=" << it->second.object_num << ", "
                   << "new_object_num=" << object_num << dendl;
  // 保持提交号、标签和条目序号不变。
  it->second.object_num = object_num;
}

// 从待提交表取回一次交付的三个定位字段。
void JournalMetadata::get_commit_entry(uint64_t commit_tid,
                                       uint64_t *object_num,
                                       uint64_t *tag_tid, uint64_t *entry_tid) {
  // 在锁内复制整组位置，避免溢出迁移或确认移除穿插。
  std::lock_guard locker{m_lock};

  auto it = m_pending_commit_tids.find(commit_tid);
  // 连续进度已消费的记录不能再查询。
  ceph_assert(it != m_pending_commit_tids.end());

  *object_num = it->second.object_num;
  *tag_tid = it->second.tag_tid;
  *entry_tid = it->second.entry_tid;
}

// 将乱序确认折叠为连续进度，再按条带保留最新位置。
void JournalMetadata::committed(uint64_t commit_tid,
                                const CreateContext &create_context) {
  ldout(m_cct, 20) << "committed tid=" << commit_tid << dendl;

  ObjectSetPosition commit_position;
  Context *stale_ctx = nullptr;
  {
    // 同时保护待提交表和延迟写回事件，避免推进与刷写交错。
    std::scoped_lock locker{*m_timer_lock, m_lock};
    // 已触发过进度推进的旧编号不能再次用来确认。
    ceph_assert(commit_tid > m_commit_position_tid);

    // 优先继承本地合并结果，避免丢失尚未回读的新位置。
    if (!m_commit_position.object_positions.empty()) {
      // in-flight commit position update
      commit_position = m_commit_position;
    } else {
      // safe commit position
      // 首次推进从客户端上次保存的各条带位置继续。
      commit_position = m_client.commit_position;
    }

    // 只接受先前分配且尚未从待提交表移除的编号。
    CommitTids::iterator it = m_pending_commit_tids.find(commit_tid);
    ceph_assert(it != m_pending_commit_tids.end());

    CommitEntry &commit_entry = it->second;
    // 先单独标记本次确认，不直接跳到该编号。
    commit_entry.committed = true;

    bool update_commit_position = false;
    // 每轮只检查最早剩余的一项，可顺便消费此前已确认的后继。
    while (!m_pending_commit_tids.empty()) {
      CommitTids::iterator it = m_pending_commit_tids.begin();
      CommitEntry &commit_entry = it->second;
      // 首个未完成项会阻挡其后所有位置，留待补齐后再推进。
      if (!commit_entry.committed) {
        break;
      }

      // 头插使最近完成的连续位置排在最前，便于按条带去重。
      commit_position.object_positions.emplace_front(
        commit_entry.object_num, commit_entry.tag_tid,
        commit_entry.entry_tid);
      // 并入位置后移除表项，之后不能再按提交号查询它。
      m_pending_commit_tids.erase(it);
      update_commit_position = true;
    }

    // 只填入乱序确认而未越过队首时不创建回调或定时任务。
    if (!update_commit_position) {
      return;
    }

    // prune the position to have one position per splay offset
    std::set<uint8_t> in_use_splay_offsets;
    ObjectPositions::iterator ob_it = commit_position.object_positions.begin();
    // 从新到旧扫描，跨集合的同一条带也只保留一个位置。
    while (ob_it != commit_position.object_positions.end()) {
      // 绝对对象号对条带宽度取余得到组内槽位。
      uint8_t splay_offset = ob_it->object_number % m_splay_width;
      // 重复槽位说明前面已有更新位置，删除后从返回的迭代器继续。
      if (!in_use_splay_offsets.insert(splay_offset).second) {
        ob_it = commit_position.object_positions.erase(ob_it);
      } else {
        // 首次出现的槽位保留，继续检查下一项。
        ++ob_it;
      }
    }

    // 保存即将被替换的旧回调，待解锁后再报告过期。
    stale_ctx = m_commit_position_ctx;
    // 只有此次真正推进位置才创建新的批次回调。
    m_commit_position_ctx = create_context();
    m_commit_position = commit_position;
    // 记录触发推进的编号，可能同时消费了编号更大的已确认后继。
    m_commit_position_tid = commit_tid;

    ldout(m_cct, 20) << "updated commit position: " << commit_position << ", "
                     << "on_safe=" << m_commit_position_ctx << dendl;
    // 复用已有延迟事件，让它提交刚更新的进度。
    schedule_commit_task();
  }


  // 仅尚未送出的旧批次会被新进度取代。
  if (stale_ctx != nullptr) {
    ldout(m_cct, 20) << "canceling stale commit: on_safe=" << stale_ctx
                     << dendl;
    // 锁外报告旧回调已过期，合并的位置仍由新批次负责。
    stale_ctx->complete(-ESTALE);
  }
}

// 同步发送空载荷通知，观察者自行重读日志头。
void JournalMetadata::notify_update() {
  ldout(m_cct, 10) << "notifying journal header update" << dendl;

  bufferlist bl;
  // 超时参数为五千毫秒，此接口不向调用者返回通知结果。
  m_ioctx.notify2(m_oid, bl, 5000, NULL);
}

// 异步广播变更并跟踪到通知回调结束。
void JournalMetadata::async_notify_update(Context *on_safe) {
  ldout(m_cct, 10) << "async notifying journal header update" << dendl;

  // 包装可选等待者，将底层通知结果与外部完成分开。
  C_AioNotify *ctx = new C_AioNotify(this, on_safe);
  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);

  bufferlist bl;
  // 空载荷只作更新提示，等待应答的超时为五千毫秒。
  int r = m_ioctx.aio_notify(m_oid, comp, bl, 5000, NULL);
  ceph_assert(r == 0);

  // 提交成功后释放本地引用，通知结果稍后到达。
  comp->release();
}

// 用条件回调把在途计数清零转换为同步等待。
void JournalMetadata::wait_for_ops() {
  C_SaferCond ctx;
  // 先登记等待者，再阻塞调用线程直到跟踪器回调。
  m_async_op_tracker.wait_for_ops(&ctx);
  ctx.wait();
}

// 底层通知结果仅在这里记录，不触发重发。
void JournalMetadata::handle_notified(int r) {
  ldout(m_cct, 10) << "notified journal header update: r=" << r << dendl;
}

// 依据缓存中的集合差距，串行标记超过保留限制的客户端。
void JournalMetadata::schedule_laggy_clients_disconnect(Context *on_finish) {
  ldout(m_cct, 20) << __func__ << dendl;
  // 非正限制表示不按落后距离断开客户端。
  if (m_settings.max_concurrent_object_sets <= 0) {
    on_finish->complete(0);
    return;
  }

  Context *ctx = on_finish;
  {
    // 在锁内依据同一份客户端列表和活动集合构造操作链。
    std::lock_guard locker{m_lock};
    // 逐个核对注册客户端，只为需要断开的记录增加写操作。
    for (auto &c : m_registered_clients) {
      // 已断开、自身以及配置为豁免的客户端均跳过。
      if (c.state == cls::journal::CLIENT_STATE_DISCONNECTED ||
          c.id == m_client_id ||
          m_settings.ignored_laggy_clients.count(c.id) > 0) {
        continue;
      }
      const std::string &client_id = c.id;
      // 没有提交位置时按第零组估算进度。
      uint64_t object_set = 0;
      // 位置列表首项代表最近推进的位置。
      if (!c.commit_position.object_positions.empty()) {
        auto &position = *(c.commit_position.object_positions.begin());
        // 用绝对对象号除以条带宽度换算为集合编号。
        object_set = position.object_number / m_splay_width;
      }

      // 刚好等于允许差距时仍保留，严格超过才安排断开。
      if (m_active_set > object_set + m_settings.max_concurrent_object_sets) {
        ldout(m_cct, 1) << __func__ << ": " << client_id
                        << ": scheduling disconnect" << dendl;

        // 复制客户端标识并串接上一回调，前一写入失败也会继续。
        ctx = new LambdaContext([this, client_id, ctx](int r1) {
            ldout(m_cct, 10) << __func__ << ": " << client_id
                             << ": flagging disconnected" << dendl;

            librados::ObjectWriteOperation op;
            // 只更新注册状态，保留该客户端记录和提交位置。
            client::client_update_state(
              &op, client_id, cls::journal::CLIENT_STATE_DISCONNECTED);

            // 写入返回时启动链中下一项，最后进入主动刷新。
            auto comp = librados::Rados::aio_create_completion(
              ctx, utils::rados_ctx_callback);
            // 断开操作异步发往日志头，受理后释放本地完成引用。
            int r = m_ioctx.aio_operate(m_oid, comp, &op);
            ceph_assert(r == 0);
            comp->release();
          });
      }
    }
  }

  if (ctx == on_finish) {
    ldout(m_cct, 20) << __func__ << ": no laggy clients to disconnect" << dendl;
  }
  // 解锁后启动反向串接的请求链，无候选时直接通知后续阶段。
  ctx->complete(0);
}

std::ostream &operator<<(std::ostream &os,
			 const JournalMetadata::RegisteredClients &clients) {
  os << "[";
  for (JournalMetadata::RegisteredClients::const_iterator c = clients.begin();
       c != clients.end(); ++c) {
    os << (c == clients.begin() ? "" : ", " ) << *c;
  }
  os << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os,
			 const JournalMetadata &jm) {
  std::lock_guard locker{jm.m_lock};
  os << "[oid=" << jm.m_oid << ", "
     << "initialized=" << jm.m_initialized << ", "
     << "order=" << (int)jm.m_order << ", "
     << "splay_width=" << (int)jm.m_splay_width << ", "
     << "pool_id=" << jm.m_pool_id << ", "
     << "minimum_set=" << jm.m_minimum_set << ", "
     << "active_set=" << jm.m_active_set << ", "
     << "client_id=" << jm.m_client_id << ", "
     << "commit_tid=" << jm.m_commit_tid << ", "
     << "commit_interval=" << jm.m_settings.commit_interval << ", "
     << "commit_position=" << jm.m_commit_position << ", "
     << "registered_clients=" << jm.m_registered_clients << "]";
  return os;
}

} // namespace journal
