// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/Journaler.h"
#include "include/stringify.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "journal/Entry.h"
#include "journal/FutureImpl.h"
#include "journal/JournalMetadata.h"
#include "journal/JournalPlayer.h"
#include "journal/JournalRecorder.h"
#include "journal/JournalTrimmer.h"
#include "journal/ReplayEntry.h"
#include "journal/ReplayHandler.h"
#include "cls/journal/cls_journal_client.h"
#include "cls/journal/cls_journal_types.h"
#include "Utils.h"

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "Journaler: " << this << " "

namespace journal {

namespace {

// 头对象只需在头所在池内按日志标识区分。
static const std::string JOURNAL_HEADER_PREFIX = "journal.";
// 数据对象还需区分来源头池及具体对象号。
static const std::string JOURNAL_OBJECT_PREFIX = "journal_data.";

} // anonymous namespace

using namespace cls::journal;
using utils::rados_ctx_callback;

// 生成供创建、探测和移除共用的头对象名。
std::string Journaler::header_oid(const std::string &journal_id) {
  return JOURNAL_HEADER_PREFIX + journal_id;
}

// 将头池号纳入前缀，多个头池可以指向同一数据池。
std::string Journaler::object_oid_prefix(int pool_id,
					 const std::string &journal_id) {
  // 尾部分隔符后由对象命名函数追加绝对编号。
  return JOURNAL_OBJECT_PREFIX + stringify(pool_id) + "." + journal_id + ".";
}

// 为没有外部工作队列的使用者建立独立执行环境。
Journaler::Threads::Threads(CephContext *cct) {
  // 以一个工作线程处理该队列上的后续通知。
  thread_pool = new ThreadPool(cct, "Journaler::thread_pool", "tp_journal", 1);
  thread_pool->start();

  // 队列使用六十秒的超时参数并绑定刚启动的线程池。
  work_queue = new ContextWQ("Journaler::work_queue",
                             ceph::make_timespan(60),
                             thread_pool);

  // 计时器执行事件时持配套锁，调用者用同一把锁取消事件。
  timer = new SafeTimer(cct, timer_lock, true);
  timer->init();
}

// 按任务来源到执行线程的顺序释放自有资源。
Journaler::Threads::~Threads() {
  {
    // 与定时事件互斥地停止调度，避免销毁队列后仍有新任务进入。
    std::lock_guard timer_locker{timer_lock};
    timer->shutdown();
  }
  delete timer;
  timer = nullptr;

  // 在工作线程仍可运行时排空队列，随后才能删除队列。
  work_queue->drain();
  delete work_queue;
  work_queue = nullptr;

  // 队列已退出后停止并释放自有线程池。
  thread_pool->stop();
  delete thread_pool;
  thread_pool = nullptr;
}

// 自建线程模式下把执行资源与日志实例绑定。
Journaler::Journaler(librados::IoCtx &header_ioctx,
                     const std::string &journal_id,
                     const std::string &client_id, const Settings &settings,
                     CacheManagerHandler *cache_manager_handler)
    : m_threads(new Threads(reinterpret_cast<CephContext*>(header_ioctx.cct()))),
      m_client_id(client_id), m_cache_manager_handler(cache_manager_handler) {
  // 将自有计时器和对应锁一起交给元数据层。
  set_up(m_threads->work_queue, m_threads->timer, &m_threads->timer_lock,
         header_ioctx, journal_id, settings);
}

// 外部执行环境模式下只借用资源，不创建自有线程组。
Journaler::Journaler(ContextWQ *work_queue, SafeTimer *timer,
                     ceph::mutex *timer_lock, librados::IoCtx &header_ioctx,
		     const std::string &journal_id,
		     const std::string &client_id, const Settings &settings,
                     CacheManagerHandler *cache_manager_handler)
    : m_client_id(client_id), m_cache_manager_handler(cache_manager_handler) {
  // 复用调用方队列，关闭本实例时不会销毁这些外部资源。
  set_up(work_queue, timer, timer_lock, header_ioctx, journal_id,
         settings);
}

// 确定头与数据的寻址方式，并建立该客户端的元数据入口。
void Journaler::set_up(ContextWQ *work_queue, SafeTimer *timer,
                       ceph::mutex *timer_lock, librados::IoCtx &header_ioctx,
                       const std::string &journal_id,
                       const Settings &settings) {
  // 复制头池句柄，使后续操作独立于传入句柄。
  m_header_ioctx.dup(header_ioctx);
  m_cct = reinterpret_cast<CephContext *>(m_header_ioctx.cct());

  // 先确定头名，再用头池号构造跨池可辨识的数据前缀。
  m_header_oid = header_oid(journal_id);
  m_object_oid_prefix = object_oid_prefix(m_header_ioctx.get_id(), journal_id);

  // 注入回调队列、定时资源、客户端身份和提交策略。
  m_metadata = ceph::make_ref<JournalMetadata>(work_queue, timer, timer_lock,
                                   m_header_ioctx, m_header_oid, m_client_id,
                                   settings);
}

// 析构只处理仍由实例拥有的资源，并校验各会话已退出。
Journaler::~Journaler() {
  // 正常异步关闭会移走元数据，未移走时须核对状态。
  if (m_metadata != nullptr) {
    ceph_assert(!m_metadata->is_initialized());
    // 从未调用初始化也可能提交过注册等元数据操作。
    if (!m_initialized) {
      // never initialized -- ensure any in-flight ops are complete
      // since we wouldn't expect shut_down to be invoked
      // 等这些操作结束再放弃元数据引用。
      m_metadata->wait_for_ops();
    }
    m_metadata.reset();
  }
  // 回收、回放和追加均应由各自的关闭路径提前移出。
  ceph_assert(m_trimmer == nullptr);
  ceph_assert(m_player == nullptr);
  ceph_assert(m_recorder == nullptr);

  // 借用外部资源时此指针为空。
  delete m_threads;
  m_threads = nullptr;
}

// 只探测头是否存在，不扫描数据对象。
void Journaler::exists(Context *on_finish) const {
  librados::ObjectReadOperation op;
  // 不需要大小或修改时间，只消费操作状态。
  op.stat(nullptr, nullptr, nullptr);

  // 用通用适配器将实际结果返回给调用方。
  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(on_finish, rados_ctx_callback);
  int r = m_header_ioctx.aio_operate(m_header_oid, comp, &op, nullptr);
  // 投递成功后释放调用方引用，存在性仍由异步结果决定。
  ceph_assert(r == 0);
  comp->release();
}

// 启动元数据初始化，完成后再按布局选择数据池。
void Journaler::init(Context *on_init) {
  // 此时仅标记已经发起，失败也不会恢复为未尝试。
  m_initialized = true;
  // 包装回调负责衔接数据池打开并传播错误。
  m_metadata->init(new C_InitJournaler(this, on_init));
}

// 按已读出的数据池编号选择复用头池或另开句柄。
int Journaler::init_complete() {
  int64_t pool_id = m_metadata->get_pool_id();

  // 负编号表示沿用头池，显式指定同一池也可直接复制。
  if (pool_id < 0 || pool_id == m_header_ioctx.get_id()) {
    ldout(m_cct, 20) << "using image pool for journal data" << dendl;
    m_data_ioctx.dup(m_header_ioctx);
  } else {
    ldout(m_cct, 20) << "using pool id=" << pool_id << " for journal data"
		     << dendl;
    // 复用头句柄关联的集群连接，按数字编号打开另一个池。
    librados::Rados rados(m_header_ioctx);
    int r = rados.ioctx_create2(pool_id, m_data_ioctx);
    // 打开失败就返回原错误，不创建缺少数据池的回收器。
    if (r < 0) {
      // 池不存在时额外报告配置指向的池号。
      if (r == -ENOENT) {
	ldout(m_cct, 1) << "pool id=" << pool_id << " no longer exists"
			<< dendl;
      }
      return r;
    }
  }
  // 数据句柄有效后才允许监听提交位置并删除旧对象。
  m_trimmer = new JournalTrimmer(m_data_ioctx, m_object_oid_prefix,
                                 m_metadata);
  return 0;
}

// 用条件回调将异步关闭包装成阻塞等待。
void Journaler::shut_down() {
  C_SaferCond ctx;
  // 先交给同一关闭路径，完成通知到达后解除等待。
  shut_down(&ctx);
  ctx.wait();
}

// 按回收器、元数据的次序排空，调用者须先停读写。
void Journaler::shut_down(Context *on_finish) {
  // 禁止播放器和追加器继续使用即将移交的元数据。
  ceph_assert(m_player == nullptr);
  ceph_assert(m_recorder == nullptr);

  // 移走成员引用，让后续回调独立持有元数据。
  auto metadata = std::move(m_metadata);
  ceph_assert(metadata);

  // 最外层捕获引用直到通知结束，忽略内部状态并报告成功。
  on_finish = new LambdaContext([metadata, on_finish](int r) {
      on_finish->complete(0);
    });

  JournalTrimmer *trimmer = nullptr;
  // 摘下回收器，避免实例继续通过成员访问它。
  std::swap(trimmer, m_trimmer);
  // 初始化未建立回收器时可直接关闭元数据。
  if (!trimmer) {
    metadata->shut_down(on_finish);
    return;
  }

  // 有回收器时等待其异步工作排空后才释放并关闭元数据。
  on_finish = new LambdaContext([trimmer, metadata, on_finish](int r) {
      delete trimmer;
      metadata->shut_down(on_finish);
    });
  // 从回收器开始执行上述逆序构造的通知链。
  trimmer->shut_down(on_finish);
}

// 返回元数据层状态，区别于本实例已经发起初始化的标志。
bool Journaler::is_initialized() const {
  return m_metadata->is_initialized();
}

// 请求布局的三个固定参数，结果写入调用方提供的存储。
void Journaler::get_immutable_metadata(uint8_t *order, uint8_t *splay_width,
				       int64_t *pool_id, Context *on_finish) {
  m_metadata->get_immutable_metadata(order, splay_width, pool_id, on_finish);
}

// 获取随写入和确认变化的组边界与客户端记录。
void Journaler::get_mutable_metadata(uint64_t *minimum_set,
				     uint64_t *active_set,
				     RegisteredClients *clients,
				     Context *on_finish) {
  m_metadata->get_mutable_metadata(minimum_set, active_set, clients, on_finish);
}

// 校验布局后在日志头上一次提交创建操作。
void Journaler::create(uint8_t order, uint8_t splay_width,
                      int64_t pool_id, Context *on_finish) {
  // 对象字节数为二的阶数次方，允许的容量范围是 4 KiB 至 64 MiB。
  if (order > 26 || order < 12) {
    lderr(m_cct) << "order must be in the range [12, 26]" << dendl;
    // 阶数越界直接完成并返回，不向集群投递请求。
    on_finish->complete(-EDOM);
    return;
  }
  // 分条选择要按宽度取模，零宽度在本地拒绝。
  if (splay_width == 0) {
    on_finish->complete(-EINVAL);
    return;
  }

  ldout(m_cct, 5) << "creating new journal: " << m_header_oid << dendl;

  librados::ObjectWriteOperation op;
  // 将布局参数编码为日志对象类的创建操作。
  client::create(&op, order, splay_width, pool_id);

  // 用回调接收服务端创建结果，投递成功不保证新建成功。
  librados::AioCompletion *comp =
    librados::Rados::aio_create_completion(on_finish, rados_ctx_callback);
  int r = m_header_ioctx.aio_operate(m_header_oid, comp, &op);
  ceph_assert(r == 0);
  // 交回本地完成句柄引用，后续由异步请求持有。
  comp->release();
}

// 按停元数据、删数据、删头的执行顺序逆向组装回调。
void Journaler::remove(bool force, Context *on_finish) {
  // chain journal removal (reverse order)
  // 此层未检查数据删除返回值，即使收到错误也继续删头。
  on_finish = new LambdaContext([this, on_finish](int r) {
      librados::AioCompletion *comp = librados::Rados::aio_create_completion(
        on_finish, utils::rados_ctx_callback);
      // 最终调用方得到的是头对象删除结果。
      r = m_header_ioctx.aio_remove(m_header_oid, comp);
      ceph_assert(r == 0);
      comp->release();
    });

  // 元数据关闭结果也未在这里拦截，强制参数只传给数据清空。
  on_finish = new LambdaContext([this, force, on_finish](int r) {
      m_trimmer->remove_objects(force, on_finish);
    });

  // 先停元数据活动，完成通知再进入数据删除阶段。
  m_metadata->shut_down(on_finish);
}

// 请求提前写出已确认的客户端位置，不能代替追加刷写。
void Journaler::flush_commit_position(Context *on_safe) {
  m_metadata->flush_commit_position(on_safe);
}

// 将监听器登记到共享元数据的更新分发路径。
void Journaler::add_listener(JournalMetadataListener *listener) {
  m_metadata->add_listener(listener);
}

// 从同一元数据实例注销通知接收者。
void Journaler::remove_listener(JournalMetadataListener *listener) {
  m_metadata->remove_listener(listener);
}

// 同步注册沿用异步接口并返回其实际结果。
int Journaler::register_client(const bufferlist &data) {
  C_SaferCond cond;
  // 栈上条件对象保留到注册回调唤醒等待方。
  register_client(data, &cond);
  return cond.wait();
}

// 同步注销等待当前客户端的移除结果。
int Journaler::unregister_client() {
  C_SaferCond cond;
  // 使用同一异步注销路径，避免另行修改本地注册表。
  unregister_client(&cond);
  return cond.wait();
}

// 将注册数据与元数据层绑定的客户端身份一并登记。
void Journaler::register_client(const bufferlist &data, Context *on_finish) {
  return m_metadata->register_client(data, on_finish);
}

// 只更新当前客户端的业务数据，完成状态由元数据层传回。
void Journaler::update_client(const bufferlist &data, Context *on_finish) {
  return m_metadata->update_client(data, on_finish);
}

// 请求删除当前身份对应的注册项。
void Journaler::unregister_client(Context *on_finish) {
  return m_metadata->unregister_client(on_finish);
}

// 按调用者指定的身份异步查询日志头。
void Journaler::get_client(const std::string &client_id,
                           cls::journal::Client *client,
                           Context *on_finish) {
  m_metadata->get_client(client_id, client, on_finish);
}

// 在本地缓存快照中查找客户端，不发起远端读取。
int Journaler::get_cached_client(const std::string &client_id,
                                 cls::journal::Client *client) {
  RegisteredClients clients;
  // 复制注册集合后再查找，避免跨更新持有内部迭代器。
  m_metadata->get_registered_clients(&clients);

  auto it = clients.find({client_id, {}});
  // 未命中只说明当前快照无此项，输出保持原值。
  if (it == clients.end()) {
    return -ENOENT;
  }

  // 向调用者复制完整记录，包括状态和提交位置。
  *client = *it;
  return 0;
}

// 未指定类别时用特殊值请求创建新标签类别。
void Journaler::allocate_tag(const bufferlist &data, cls::journal::Tag *tag,
                             Context *on_finish) {
  m_metadata->allocate_tag(cls::journal::Tag::TAG_CLASS_NEW, data, tag,
                           on_finish);
}

// 指定类别时直接传递类别和业务载荷。
void Journaler::allocate_tag(uint64_t tag_class, const bufferlist &data,
                             cls::journal::Tag *tag, Context *on_finish) {
  m_metadata->allocate_tag(tag_class, data, tag, on_finish);
}

// 按序号异步读取标签，供上层解释条目所属阶段。
void Journaler::get_tag(uint64_t tag_tid, Tag *tag, Context *on_finish) {
  m_metadata->get_tag(tag_tid, tag, on_finish);
}

// 无显式游标时以零作为列表请求的初始参数。
void Journaler::get_tags(uint64_t tag_class, Tags *tags, Context *on_finish) {
  m_metadata->get_tags(0, tag_class, tags, on_finish);
}

// 带上次标签序号继续按类别枚举。
void Journaler::get_tags(uint64_t start_after_tag_tid, uint64_t tag_class,
                         Tags *tags, Context *on_finish) {
  m_metadata->get_tags(start_after_tag_tid, tag_class, tags, on_finish);
}

// 普通回放只启动预取，读到当前末尾后由播放器报告结束。
void Journaler::start_replay(ReplayHandler* replay_handler) {
  // 将上层通知接口接到新播放器后再开始读取。
  create_player(replay_handler);
  m_player->prefetch();
}

// 实时回放在预取后继续轮询后续追加。
void Journaler::start_live_replay(ReplayHandler* replay_handler,
                                  double interval) {
  create_player(replay_handler);
  // 将秒数间隔交给播放器，具体轮次可能要求立即重读。
  m_player->prefetch_and_watch(interval);
}

// 从分条合并后的队列取出一条可回放数据。
bool Journaler::try_pop_front(ReplayEntry *replay_entry,
			      uint64_t *tag_tid) {
  // 取数要求当前回放会话仍归此实例持有。
  ceph_assert(m_player != nullptr);

  Entry entry;
  uint64_t commit_tid;
  // 暂无可交付条目时不改输出，不能仅凭此认定回放结束。
  if (!m_player->try_pop_front(&entry, &commit_tid)) {
    return false;
  }

  // 将业务载荷与本次分配的提交序号一起交给上层。
  *replay_entry = ReplayEntry(entry.get_data(), commit_tid);
  // 需要跟踪标签切换的调用者才接收标签序号。
  if (tag_tid != nullptr) {
    *tag_tid = entry.get_tag_tid();
  }
  return true;
}

// 阻塞等待播放器关闭回调。
void Journaler::stop_replay() {
  C_SaferCond ctx;
  // 同步入口复用异步停止对播放器的所有权移交。
  stop_replay(&ctx);
  ctx.wait();
}

// 停止接受新取数，并将播放器寿命延长到异步关闭结束。
void Journaler::stop_replay(Context *on_finish) {
  // 移出后成员立即为空，局部裸指针只用于发起关闭。
  auto player = std::move(m_player);
  auto* playerp = player.get();

  // 闭包持有播放器并将实际关闭状态传给上层。
  auto f = [player=std::move(player), on_finish](int r) {
      on_finish->complete(r);
    };
  on_finish = new LambdaContext(std::move(f));
  // 关闭路径接管包含所有权的回调。
  playerp->shut_down(on_finish);
}

// 以回放时分配的提交序号报告应用已完成。
void Journaler::committed(const ReplayEntry &replay_entry) {
  m_trimmer->committed(replay_entry.get_commit_tid());
}

// 写入侧从追加凭据取回本地提交序号。
void Journaler::committed(const Future &future) {
  auto& future_impl = future.get_future_impl();
  // 与回放侧共用连续提交位置的推进逻辑。
  m_trimmer->committed(future_impl->get_commit_tid());
}

// 在数据池已就绪时创建唯一的追加协调者。
void Journaler::start_append(uint64_t max_in_flight_appends) {
  ceph_assert(m_recorder == nullptr);

  // TODO verify active object set >= current replay object set

  // 在途批数参数会传给各个分条记录器。
  m_recorder = std::make_unique<JournalRecorder>(m_data_ioctx, m_object_oid_prefix,
				   m_metadata, max_in_flight_appends);
}

// 把批量参数同时应用于当前对象和换组后新建的对象。
void Journaler::set_append_batch_options(int flush_interval,
                                         uint64_t flush_bytes,
                                         double flush_age) {
  // 未启动追加时没有可以接收设置的记录器。
  ceph_assert(m_recorder != nullptr);
  m_recorder->set_append_batch_options(flush_interval, flush_bytes, flush_age);
}

// 停止追加并将记录器交给刷写完成回调持有。
void Journaler::stop_append(Context *on_safe) {
  // 先移出成员，保留强所有权直到关闭路径收尾。
  auto recorder = std::move(m_recorder);
  ceph_assert(recorder);

  auto* recorderp = recorder.get();
  // 将刷写状态原样返回，回调退出后才释放捕获的记录器。
  on_safe = new LambdaContext([recorder=std::move(recorder), on_safe](int r) {
      on_safe->complete(r);
    });
  // 发起各分条刷写，必要时继续等待组号推进。
  recorderp->shut_down(on_safe);
}

// 计算单条业务载荷可用的字节数。
uint64_t Journaler::get_max_append_size() const {
  // 从额定对象长度扣除条目固定编码开销。
  uint64_t max_payload_size = m_metadata->get_object_size() -
                              Entry::get_fixed_size();
  // 正的配置上限只会进一步缩小可用空间。
  if (m_metadata->get_settings().max_payload_bytes > 0) {
    max_payload_size = std::min(max_payload_size,
				m_metadata->get_settings().max_payload_bytes);
  }
  return max_payload_size;
}

// 将标签和原始载荷交给追加器分配序号并编码。
Future Journaler::append(uint64_t tag_tid, const bufferlist &payload_bl) {
  return m_recorder->append(tag_tid, payload_bl);
}

// 催写追加数据，完成状态由各分条等待结果汇合而成。
void Journaler::flush_append(Context *on_safe) {
  m_recorder->flush(on_safe);
}

// 两种回放方式都使用同一数据池与客户端元数据。
void Journaler::create_player(ReplayHandler* replay_handler) {
  // 同一实例同时只维护一个播放器。
  ceph_assert(m_player == nullptr);
  // 传入上层通知目标及可选缓存管理器，读取预算由播放器决定。
  m_player = std::make_unique<JournalPlayer>(m_data_ioctx, m_object_oid_prefix, m_metadata,
                               replay_handler, m_cache_manager_handler);
}

// 从现有元数据直接复制布局，无需再次访问头对象。
void Journaler::get_metadata(uint8_t *order, uint8_t *splay_width,
			     int64_t *pool_id) {
  ceph_assert(m_metadata != nullptr);

  // 分别返回对象阶数、分条宽度和配置的数据池编号。
  *order = m_metadata->get_order();
  *splay_width = m_metadata->get_splay_width();
  *pool_id = m_metadata->get_pool_id();
}

std::ostream &operator<<(std::ostream &os,
			 const Journaler &journaler) {
  os << "[metadata=";
  if (journaler.m_metadata) {
    os << *journaler.m_metadata;
  } else {
    os << "NULL";
  }
  os << "]";
  return os;
}

} // namespace journal
