// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#include "Watch.h"
#include "PG.h"

#include "common/debug.h"
#include "include/types.h"
#include "messages/MWatchNotify.h"

#include <map>

#include "OSD.h"
#include "PrimaryLogPG.h"
#include "Session.h"

#include "common/config.h"

#define dout_context osd->cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

using std::list;
using std::make_pair;
using std::pair;
using std::ostream;
using std::set;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 回调可能已出队并正在等业务锁，撤销方仍要能使它失效。
struct CancelableContext : public Context {
  // 由具体回调在通知锁或 PG 锁下记录撤销状态。
  virtual void cancel() = 0;
};


static ostream& _prefix(
  std::ostream* _dout,
  Notify *notify) {
  return notify->gen_dbg_prefix(*_dout);
}

// 保存发起方、载荷和对象用户版本，等主 PG 登记参与者后再计时。
Notify::Notify(
  ConnectionRef client,
  uint64_t client_gid,
  bufferlist &payload,
  uint32_t timeout,
  uint64_t cookie,
  uint64_t notify_id,
  uint64_t version,
  OSDService *osd)
  // 保持发起连接可供异步完成路径使用。
  : client(client),
    client_gid(client_gid),
    // 初始既未完成也未放弃，到期标志只由超时路径设置。
    complete(false),
    discarded(false),
    timed_out(false),
    // 保留原始载荷，断连订阅恢复后仍可重发。
    payload(payload),
    timeout(timeout),
    // 将发起方 cookie、通知编号和用户版本固定在同一次通知上。
    cookie(cookie),
    notify_id(notify_id),
    version(version),
    osd(osd),
    // 初始化前没有需要撤销的计时事件。
    cb(nullptr) {}

// 建立可同时交给多个订阅和定时器的共享通知。
NotifyRef Notify::makeNotifyRef(
  ConnectionRef client,
  uint64_t client_gid,
  bufferlist &payload,
  uint32_t timeout,
  uint64_t cookie,
  uint64_t notify_id,
  uint64_t version,
  OSDService *osd) {
  // 用同一份共享所有权管理新实例。
  NotifyRef ret(
    new Notify(
      client, client_gid,
      payload, timeout,
      cookie, notify_id,
      version, osd));
  // 先有共享指针才能保存不会造成自引用循环的弱指针。
  ret->set_self(ret);
  return ret;
}

// 定时器到期后切换到通知锁，与回执和撤销竞争最终处理权。
class NotifyTimeoutCB : public CancelableContext {
  // 即使订阅已清空，回调执行期间通知仍须存活。
  NotifyRef notif;
  // 撤销方和到期方都在通知锁内访问此标志。
  bool canceled; // protected by notif lock
public:
  // 新事件持有通知引用，初始允许执行超时处理。
  explicit NotifyTimeoutCB(NotifyRef notif) : notif(notif), canceled(false) {}
  // 定时器持锁调用此函数，返回前必须恢复定时器锁。
  void finish(int) override {
    // 注册和撤销按通知锁再到定时器锁的顺序执行，这里先解锁避免反向等待。
    notif->osd->watch_lock.unlock();
    // 取得通知锁后才能判断换锁期间是否已有回执完成通知。
    notif->lock.lock();
    // 未被撤销才交给会自行释放通知锁的超时路径。
    if (!canceled)
      notif->do_timeout(); // drops lock
    // 已撤销时只释放本次取得的锁，不再发完成消息。
    else
      notif->lock.unlock();
    // 恢复定时器调用回调前的持锁约定。
    notif->osd->watch_lock.lock();
  }
  // 即使定时器已取走事件，也能让等锁中的回调跳过处理。
  void cancel() override {
    // 调用方须与到期路径使用同一把通知锁。
    ceph_assert(ceph_mutex_is_locked(notif->lock));
    canceled = true;
  }
};

// 到期时先向发起方汇报结果，再逐个清除订阅中的在途记录。
void Notify::do_timeout()
{
  // 进入时由到期回调持有通知锁。
  ceph_assert(ceph_mutex_is_locked(lock));
  dout(10) << "timeout" << dendl;
  // 当前事件已经出队，完成路径无需再向定时器撤销它。
  cb = nullptr;
  // 放弃或已完成的通知不能重复应答，早退也须交还锁。
  if (is_discarded()) {
    lock.unlock();
    return;
  }

  // 先标记到期，让仍有等待者的通知也能生成超时结果。
  timed_out = true;         // we will send the client an error code
  // 在移出等待集合之前编码遗漏名单。
  maybe_complete_notify();
  // 到期分支必须已把完成消息交给连接。
  ceph_assert(complete);
  set<WatchRef> _watchers;
  // 将剩余订阅的强引用移到局部集合，供解锁后逐个清理。
  _watchers.swap(watchers);
  // 回执沿 PG 锁再取通知锁，这里不能持通知锁反向等待 PG。
  lock.unlock();

  // 只访问到期时尚未回执的订阅。
  for (auto i = _watchers.begin(); i != _watchers.end(); ++i) {
    // 为本轮清理保留所属 PG，直至解锁。
    boost::intrusive_ptr<PrimaryLogPG> pg((*i)->get_pg());
    // 在 PG 锁下与断连、重连和回执串行修改订阅表。
    pg->lock();
    // 换锁期间订阅可能已被删除，此时在途表已清空。
    if (!(*i)->is_discarded()) {
      // 从仍有效的订阅移除该编号，防止重连时再补发。
      (*i)->cancel_notify(self.lock());
    }
    // 每个订阅处理完即归还它所属的 PG 锁。
    pg->unlock();
  }
}

// 在通知锁内为整次通知安排一个超时事件。
void Notify::register_cb()
{
  ceph_assert(ceph_mutex_is_locked(lock));
  {
    // 取定时器锁保护事件队列，通知锁仍保护回调指针。
    std::lock_guard l{osd->watch_lock};
    // 回调取得强引用，使等待期间通知不会提前销毁。
    cb = new NotifyTimeoutCB(self.lock());
    // 按秒登记，定时器停止时会删除传入的回调并返回空。
    if (!osd->watch_timer.add_event_after(timeout, cb)) {
      // 排队失败后不能再通过旧地址撤销事件。
      cb = nullptr;
    }
  }
}

// 停止计时，同时覆盖回调已出队但尚未取得通知锁的情况。
void Notify::unregister_cb()
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 已到期、未登记或先前撤销时无需重复操作。
  if (!cb)
    return;
  // 先使回调失效，随后再尝试从定时器队列删除。
  cb->cancel();
  {
    // 持定时器锁才能检查并移除仍在队列中的事件。
    std::lock_guard l{osd->watch_lock};
    // 事件已出队时定时器找不到它，由回调自己检查撤销标志。
    osd->watch_timer.cancel_event(cb);
    // 无论事件是否仍在队列中，都不再保留它的地址。
    cb = nullptr;
  }
}

// 登记本次通知需要等待的一个订阅。
void Notify::start_watcher(WatchRef watch)
{
  // 在通知锁下更新集合，使完成判断看到一致的参与者。
  std::lock_guard l(lock);
  dout(10) << "start_watcher" << dendl;
  // 以订阅实例为单位等待，断连但已登记的订阅也占一项。
  watchers.insert(watch);
}

// 将单个订阅从等待集合转入有回执的结果集合。
void Notify::complete_watcher(WatchRef watch, bufferlist& reply_bl)
{
  // 从检查终态到决定是否应答都与超时处理互斥。
  std::lock_guard l(lock);
  dout(10) << "complete_watcher" << dendl;
  // 超时后订阅侧可能尚未清表，迟到回执不能改写已发送结果。
  if (is_discarded())
    return;
  // 有效回执必须来自本次仍在等待的订阅。
  ceph_assert(watchers.count(watch));
  // 先消除这一项等待，再判定是否已经收齐。
  watchers.erase(watch);
  // 用订阅者身份和订阅 cookie 标识回执，保留其返回载荷。
  notify_replies.insert(make_pair(make_pair(watch->get_watcher_gid(),
					    watch->get_cookie()),
				  reply_bl));
  // 最后一份回执到达时立即向发起方汇报。
  maybe_complete_notify();
}

// 订阅注销或到期时结束对它的等待，不增加回执记录。
void Notify::complete_watcher_remove(WatchRef watch)
{
  // 与到期路径串行决定该订阅是否还应列入遗漏名单。
  std::lock_guard l(lock);
  dout(10) << __func__ << dendl;
  // 通知已经结束时，移除订阅无需再改变结果。
  if (is_discarded())
    return;
  // 只有实际参与者才应从等待集合退出。
  ceph_assert(watchers.count(watch));
  // 退出者从此也不会出现在超时遗漏名单中。
  watchers.erase(watch);
  // 若退出的是最后一项，其他订阅的已有回执即可构成结果。
  maybe_complete_notify();
}

// 在通知锁内把已收回执和仍未响应的订阅编码到同一条完成消息。
void Notify::maybe_complete_notify()
{
  dout(10) << "maybe_complete_notify -- "
	   << watchers.size()
	   << " in progress watchers " << dendl;
  // 尚有人等待且未到期时继续收集，空集合也涵盖无人订阅的情况。
  if (watchers.empty() || timed_out) {
    // prepare reply
    bufferlist bl;
    // 客户端先解码已确认的订阅及各自返回的内容。
    encode(notify_replies, bl);
    vector<pair<uint64_t,uint64_t>> missed;
    // 按剩余等待数为遗漏名单预留空间。
    missed.reserve(watchers.size());
    // 遍历此刻仍未退出且没有回执的订阅。
    for (auto& watcher : watchers) {
      // 遗漏项沿用回执的身份组合，方便发起方对应具体订阅。
      missed.emplace_back(watcher->get_watcher_gid(),
                          watcher->get_cookie());
    }
    // 在回执之后追加遗漏列表，全部完成时也编码空列表。
    encode(missed, bl);

    bufferlist empty;
    // 用发起方 cookie 和原用户版本构造完成事件，普通载荷留空。
    auto* const reply = new MWatchNotify(
      cookie,
      version,
      notify_id,
      CEPH_WATCH_EVENT_NOTIFY_COMPLETE,
      empty,
      client_gid);
    // 汇总结果放入消息数据段，区别于下发给订阅者的原始载荷。
    reply->set_data(bl);
    // 超时错误和已收集的部分回执可以同时返回。
    if (timed_out)
      reply->return_code = -ETIMEDOUT;
    // 将完成事件交给发起连接发送，此时尚无对端收取确认。
    client->send_message(reply);
    // 正常收齐时撤销计时，到期路径已经清空回调指针。
    unregister_cb();

    // 在释放通知锁前封住后续回执和移除路径。
    complete = true;
  }
}

// PG 放弃旧区间时终止整个通知，不发送成功或超时结果。
void Notify::discard()
{
  // 与正在到达的回执和定时器回调互斥。
  std::lock_guard l(lock);
  // 先设置终态，让迟到回调忽略已放弃的通知。
  discarded = true;
  // 撤销可能继续持有通知的定时事件。
  unregister_cb();
  // 解除通知对所有参与订阅的强引用。
  watchers.clear();
}

// 主 PG 遍历完订阅表后才启动本次通知的完成检查。
void Notify::init()
{
  // 持锁完成注册和首次检查，防止到期回调插入两者之间。
  std::lock_guard l(lock);
  // 按本次通知的期限开始等待回执。
  register_cb();
  // 无订阅参与时无需等定时器触发。
  maybe_complete_notify();
}

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, watch.get())

static ostream& _prefix(
  std::ostream* _dout,
  Watch *watch) {
  return watch->gen_dbg_prefix(*_dout);
}

// 订阅到期要回到所属 PG，由主 PG 决定能否修改持久订阅表。
class HandleWatchTimeout : public CancelableContext {
  // 等待定时器和 PG 锁期间都要保留订阅。
  WatchRef watch;
public:
  // 取消标志在 PG 锁下与到期处理同步。
  bool canceled; // protected by watch->pg->lock
  // 为本轮订阅期限建立独立的撤销状态。
  explicit HandleWatchTimeout(WatchRef watch) : watch(watch), canceled(false) {}
  // 刷新期限或移除订阅时使旧回调失效。
  void cancel() override {
    canceled = true;
  }
  // 此类自行接管 complete 和销毁时机，不能走默认 finish 路径。
  void finish(int) override { ceph_abort(); /* not used */ }
  // 覆盖默认完成流程，确保回调持有的订阅引用在 PG 锁内释放。
  void complete(int) override {
    // 先取出服务指针，销毁回调后还要恢复定时器锁。
    OSDService *osd(watch->osd);
    ldout(osd->cct, 10) << "HandleWatchTimeout" << dendl;
    // 独立持有 PG，防止删除回调时连同最后一个订阅引用一起释放它。
    boost::intrusive_ptr<PrimaryLogPG> pg(watch->pg);
    // 订阅刷新会在 PG 锁内取定时器锁，这里先释放定时器锁再换锁。
    osd->watch_lock.unlock();
    // 等待 PG 锁期间订阅可能已被撤销或丢弃。
    pg->lock();
    // 在判断撤销状态前清空回调槽，后续处理可以登记延迟回调。
    watch->cb = nullptr;
    // 只对仍有效且本轮未被撤销的订阅启动过期处理。
    if (!watch->is_discarded() && !canceled)
      // PG 会检查活跃状态和对象存在性，必要时等恢复或 scrub 解除写阻塞后再试。
      watch->pg->handle_watch_timeout(watch);
    // 在 PG 锁内销毁回调，释放它持有的 Watch 引用。
    delete this; // ~Watch requires pg lock!
    // 此后只能依靠局部保存的 PG 和服务指针收尾。
    pg->unlock();
    // 把定时器锁交还给事件循环。
    osd->watch_lock.lock();
  }
};

// 对象降级、回填或 scrub 阻止删除订阅时，由 PG 的等待队列接续超时处理。
class HandleDelayedWatchTimeout : public CancelableContext {
  // 等待阻塞解除期间通过强引用保留订阅实例。
  WatchRef watch;
public:
  // 即使延迟队列仍持有回调，也可标记它不再执行。
  bool canceled;
  // 每次延迟重试都使用新的回调实例。
  explicit HandleDelayedWatchTimeout(WatchRef watch) : watch(watch), canceled(false) {}
  // 撤销只置位，回调的释放仍由持有它的队列负责。
  void cancel() override {
    canceled = true;
  }
  // PG 唤醒延迟回调时已经持锁，无需从定时器锁切换。
  void finish(int) override {
    OSDService *osd(watch->osd);
    dout(10) << "HandleWatchTimeoutDelayed" << dendl;
    // 持 PG 锁才能检查订阅是否仍有效并重新提交删除。
    ceph_assert(watch->pg->is_locked());
    // 清空槽位使再次遇阻时可生成下一轮延迟回调。
    watch->cb = nullptr;
    // 等待期间已清理或撤销的订阅无需重试。
    if (!watch->is_discarded() && !canceled)
      // 重新检查 PG 和对象状态，阻塞解除并不保证立即可以删除。
      watch->pg->handle_watch_timeout(watch);
  }
};

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

std::ostream& Watch::gen_dbg_prefix(std::ostream& out) {
  return pg->gen_prefix(out) << " -- Watch("
      << make_pair(cookie, entity) << ") ";
}

// 用主 PG 提供的订阅信息建立内存状态，连接和定时器稍后绑定。
Watch::Watch(
  PrimaryLogPG *pg,
  OSDService *osd,
  ObjectContextRef obc,
  uint32_t timeout,
  uint64_t cookie,
  entity_name_t entity,
  const entity_addr_t &addr)
  // 初始没有计时事件，恢复订阅时可直接按断连处理。
  : cb(NULL),
    osd(osd),
    // 保留 PG 和对象上下文，使异步回调能定位这份订阅。
    pg(pg),
    obc(obc),
    // 保存订阅期限、对象内标识和创建时的对端地址。
    timeout(timeout),
    cookie(cookie),
    addr(addr),
    // 连接协商前按不发送心跳处理。
    will_ping(false),
    entity(entity),
    discarded(false) {
  dout(10) << "Watch()" << dendl;
}

// 析构只核验清理结果，解除相互引用必须在此前完成。
Watch::~Watch() {
  dout(10) << "~Watch" << dendl;
  // users must have called remove() or discard() prior to this point
  // 仍持有对象或连接表明订阅没有完整退出。
  ceph_assert(!obc);
  ceph_assert(!is_connected());
}

// 生成交给恢复或 scrub 等待队列的回调，供后续重新检查过期条件。
Context *Watch::get_delayed_cb()
{
  // 当前到期事件必须已摘除，避免覆盖尚可撤销的回调。
  ceph_assert(!cb);
  // 订阅保留撤销入口，延迟回调反向持有订阅。
  cb = new HandleDelayedWatchTimeout(self.lock());
  // 由调用方把回调交给实际阻塞该对象的队列。
  return cb;
}

// 在 PG 锁保护的订阅上刷新期限，并串行修改定时器队列。
void Watch::register_cb()
{
  // 取得定时器锁后再替换队列中的旧事件。
  std::lock_guard l(osd->watch_lock);
  // 原回调也可能在延迟队列中，需先标记撤销。
  if (cb) {
    dout(15) << "re-registering callback, timeout: " << timeout << dendl;
    // 旧事件即使已经出队，也应在拿到 PG 锁后跳过过期处理。
    cb->cancel();
    // 仅仍在定时器中的事件会在此删除。
    osd->watch_timer.cancel_event(cb);
  } else {
    dout(15) << "registering callback, timeout: " << timeout << dendl;
  }
  // 新回调持有订阅，计时从本次注册重新开始。
  cb = new HandleWatchTimeout(self.lock());
  // 按秒登记失败时定时器已删除回调，不能留下失效指针。
  if (!osd->watch_timer.add_event_after(timeout, cb)) {
    cb = nullptr;
  }
}

// 撤销订阅计时或使延迟处理失效。
void Watch::unregister_cb()
{
  dout(15) << "unregister_cb" << dendl;
  // 没有可撤销回调时直接返回。
  if (!cb)
    return;
  dout(15) << "actually registered, cancelling" << dendl;
  // 先阻止已经出队或仍在 PG 等待队列中的回调执行删除。
  cb->cancel();
  {
    // 定时器队列的删除操作由专用锁保护。
    std::lock_guard l(osd->watch_lock);
    // 延迟回调不在定时器中，届时依靠撤销标记退出。
    osd->watch_timer.cancel_event(cb); // harmless if not registered with timer
  }
  // 解除订阅对旧回调地址的记录。
  cb = nullptr;
}

// 主 PG 确认订阅有效后传入当前心跳时间。
void Watch::got_ping(utime_t t)
{
  // 保留时间供投递通知时独立检查是否过期。
  last_ping = t;
  // 只有仍保存连接时才为这次心跳重置有效期。
  if (is_connected()) {
    // 替换旧到期事件，重新等待完整的超时秒数。
    register_cb();
  }
}

// 绑定连接、补发未确认通知，并按客户端心跳能力安排到期处理。
void Watch::connect(ConnectionRef con, bool _will_ping)
{
  // 重复绑定同一连接时不重复补发，也不刷新期限。
  if (is_connected(con.get())) {
    dout(10) << __func__ << " con " << con << " - already connected" << dendl;
    return;
  }
  dout(10) << __func__ << " con " << con << dendl;
  // 后续投递改用新连接，并保存本次声明的心跳能力。
  conn = con;
  will_ping = _will_ping;
  // 会话可能在连接重置时已被摘除。
  auto priv = con->get_priv();
  // 只有仍有会话才能登记断连跟踪并补发消息。
  if (priv) {
    auto sessionref = static_cast<Session*>(priv.get());
    // 把当前订阅加入会话集合，使连接重置能找到它。
    sessionref->wstate.addWatch(self.lock());
    // 登记完成即可释放临时会话引用。
    priv.reset();
    // 遍历尚未确认且未被超时清理的通知。
    for (auto i = in_progress_notifies.begin();
	 i != in_progress_notifies.end();
	 ++i) {
      // 沿新连接复用原通知编号，等待原有回执条件满足。
      send_notify(i->second);
    }
  }
  // 支持心跳的订阅从建立连接时就开始计算有效期。
  if (will_ping) {
    // 在首次心跳之前用本次连接时间作为新鲜度基准。
    last_ping = ceph_clock_now();
    // 即使未取得会话，心跳模式也会启动到期检查。
    register_cb();
  } else {
    // 非心跳客户端再查一次会话，防止绑定途中已经断开。
    if (!con->get_priv()) {
      // if session is already nullptr
      // !will_ping should also register WatchTimeout
      // 已无会话可负责断连通知，清掉连接并主动安排过期。
      conn = ConnectionRef();
      // 从发现会话消失时开始等待重连。
      register_cb();
    } else {
      // 在线的旧客户端依赖断连事件启动计时，先撤销旧期限。
      unregister_cb();
    }
  }
}

// 只断开投递路径，保留订阅及在途通知以供重连。
void Watch::disconnect()
{
  dout(10) << "disconnect (con was " << conn << ")" << dendl;
  // 立即停止通过原连接投递消息。
  conn = ConnectionRef();
  // 心跳模式沿用原有期限，只有非心跳模式从断开时开始计时。
  if (!will_ping)
    register_cb();
}

// PG 放弃订阅时连同它参与的整次通知一起放弃。
void Watch::discard()
{
  dout(10) << "discard" << dendl;
  // 遍历本订阅持有的全部在途通知。
  for (auto i = in_progress_notifies.begin();
       i != in_progress_notifies.end();
       ++i) {
    // 取消该通知对所有订阅的等待，不合成单个订阅的回执。
    i->second->discard();
  }
  // 各通知已停止汇总，现在可解除本地关联。
  discard_state();
}

// 正常移除和放弃共用的清理步骤，调用前须处理完对各通知的影响。
void Watch::discard_state()
{
  // 持 PG 锁阻止重连、心跳和超时同时改动本订阅。
  ceph_assert(pg->is_locked());
  // 清理只能执行一次，进入时必须仍持有对象上下文。
  ceph_assert(!discarded);
  ceph_assert(obc);
  // 释放本订阅对通知的引用，后续不能再补发。
  in_progress_notifies.clear();
  // 撤销可能仍会进入 PG 的到期处理。
  unregister_cb();
  // 标为失效，使等锁中的重置和超时路径跳过该订阅。
  discarded = true;
  // 仍有连接时还要解除会话侧的持有关系。
  if (is_connected()) {
    // 会话可能已被连接重置路径摘走。
    if (auto priv = conn->get_priv(); priv) {
      auto session = static_cast<Session*>(priv.get());
      // 从会话集合删除本订阅，避免未来重置时再次断开。
      session->wstate.removeWatch(self.lock());
    }
    // 即使会话已消失也要释放连接。
    conn = ConnectionRef();
  }
  // 最后断开订阅指回对象上下文的强引用。
  obc = ObjectContextRef();
}

// 供异步路径在取得 PG 锁后判断订阅能否继续使用。
bool Watch::is_discarded() const
{
  return discarded;
}

// 注销或过期时让本订阅退出各次通知，其他订阅仍可正常回执。
void Watch::remove(bool send_disconnect)
{
  dout(10) << "remove" << dendl;
  // 仅调用方要求告知且仍有连接时才发送断开事件。
  if (send_disconnect && is_connected()) {
    bufferlist empty;
    // 断开事件用订阅 cookie 定位，版本和通知编号均填零。
    MWatchNotify *reply(new MWatchNotify(cookie, 0, 0,
					 CEPH_WATCH_EVENT_DISCONNECT, empty));
    // 在清空连接之前把事件交给发送路径。
    conn->send_message(reply);
  }
  // 逐个通知本订阅退出，遍历期间保留本地在途表。
  for (auto i = in_progress_notifies.begin();
       i != in_progress_notifies.end();
       ++i) {
    // 移除等待项可能立即完成一次通知，但不会添加空回执。
    i->second->complete_watcher_remove(self.lock());
  }
  // 所有通知处理完后再清除本地引用和计时。
  discard_state();
}

// 在投递前建立双向等待关系，使断连重发与回执使用同一编号。
void Watch::start_notify(NotifyRef notif)
{
  // 同一订阅不能重复登记同一通知，重发直接走发送函数。
  ceph_assert(in_progress_notifies.find(notif->notify_id) ==
	 in_progress_notifies.end());
  // 仅要求心跳的客户端需要在投递前检查最近心跳。
  if (will_ping) {
    // 用当前时间减去订阅超时秒数得到最早有效时间。
    utime_t cutoff = ceph_clock_now();
    cutoff.sec_ref() -= timeout;
    // 严格早于界限才视为过期，等于界限仍会登记。
    if (last_ping < cutoff) {
      dout(10) << __func__ << " " << notif->notify_id
	       << " last_ping " << last_ping << " < cutoff " << cutoff
	       << ", disconnecting" << dendl;
      // 先断开并直接退出，本次通知不会把它列入等待或遗漏名单。
      disconnect();
      return;
    }
  }
  dout(10) << "start_notify " << notif->notify_id << dendl;
  // 即使暂时没有连接，仍登记在途通知以便重连补发。
  in_progress_notifies[notif->notify_id] = notif;
  // 通知侧也要记住该订阅，确保收到回执前不会提前完成。
  notif->start_watcher(self.lock());
  // 有连接才立即发消息，断连时仅保留双向记录。
  if (is_connected())
    send_notify(notif);
}

// 通知已经按超时完成，只需清除订阅侧的补发记录。
void Watch::cancel_notify(NotifyRef notif)
{
  dout(10) << "cancel_notify " << notif->notify_id << dendl;
  // 按编号删除，若迟到回执已经清除该项则无事可做。
  in_progress_notifies.erase(notif->notify_id);
}

// 首次投递和重连补发共用原通知的载荷与身份。
void Watch::send_notify(NotifyRef notif)
{
  dout(10) << "send_notify" << dendl;
  // 消息用本订阅的 cookie 路由，并附带通知的用户版本、编号和发起方身份。
  MWatchNotify *notify_msg = new MWatchNotify(
    cookie,
    notif->version,
    notif->notify_id,
    CEPH_WATCH_EVENT_NOTIFY,
    notif->payload,
    notif->client_gid);
  // 交给连接发送后仍保留在途记录，直至回执、超时或订阅退出。
  conn->send_message(notify_msg);
}

// 主 PG 已筛选实体及可选的订阅 cookie，此处再按通知编号匹配。
void Watch::notify_ack(uint64_t notify_id, bufferlist& reply_bl)
{
  dout(10) << "notify_ack" << dendl;
  // 查询本订阅仍在等待的通知，避免跨通知串用回执。
  auto i = in_progress_notifies.find(notify_id);
  // 重复或已清理的编号直接忽略。
  if (i != in_progress_notifies.end()) {
    // 先让通知汇总内容，它可能已超时并拒绝这份迟到回执。
    i->second->complete_watcher(self.lock(), reply_bl);
    // 即使通知已结束也要清掉本地项，避免重连补发或重复计入。
    in_progress_notifies.erase(i);
  }
}

// 为新注册或从对象元数据恢复的订阅建立共享所有权。
WatchRef Watch::makeWatchRef(
  PrimaryLogPG *pg, OSDService *osd,
  ObjectContextRef obc, uint32_t timeout, uint64_t cookie, entity_name_t entity, const entity_addr_t& addr)
{
  // 初始持有对象和 PG，尚未加入会话集合。
  WatchRef ret(new Watch(pg, osd, obc, timeout, cookie, entity, addr));
  // 在连接登记或创建回调之前绑定弱引用。
  ret->set_self(ret);
  return ret;
}

// 会话登记当前连接上的订阅，供后续重置时批量摘取。
void WatchConState::addWatch(WatchRef watch)
{
  // 会话集合可包含不同 PG 的订阅，需要独立于单个 PG 的锁。
  std::lock_guard l(lock);
  // 同一订阅实例在集合中只保留一份。
  watches.insert(watch);
}

// 订阅退出时解除会话对它的引用。
void WatchConState::removeWatch(WatchRef watch)
{
  // 与重置时的整批移交互斥。
  std::lock_guard l(lock);
  // 如果重置已摘走该项，删除空缺项不会影响移交后的集合。
  watches.erase(watch);
}

// 连接重置时先摘出订阅，再回到各自的 PG 核对绑定关系。
void WatchConState::reset(Connection *con)
{
  // 局部集合保留订阅引用，确保释放会话锁后仍可访问。
  set<WatchRef> _watches;
  {
    // 会话锁只覆盖整批移交，不跨越随后各次 PG 加锁。
    std::lock_guard l(lock);
    // 交换后新登记的订阅留在会话中，不混入本轮遍历。
    _watches.swap(watches);
  }
  // 逐项处理本轮摘出的订阅，它们可能分属不同 PG。
  for (set<WatchRef>::iterator i = _watches.begin();
       i != _watches.end();
       ++i) {
    // 保留当前订阅的 PG 引用直到本轮解锁。
    boost::intrusive_ptr<PrimaryLogPG> pg((*i)->get_pg());
    // 绑定路径持 PG 锁再取会话锁，这里已先释放会话锁。
    pg->lock();
    // 移交后可能已完成注销，不能重新启动它的计时器。
    if (!(*i)->is_discarded()) {
      // 只断开仍指向旧连接的订阅，保护换锁期间建立的新连接。
      if ((*i)->is_connected(con)) {
	// 保留未回执通知，按原心跳模式决定是否启动断连计时。
	(*i)->disconnect();
      } else {
	lgeneric_derr(cct) << __func__ << " not still connected to " << (*i) << dendl;
      }
    }
    // 释放当前 PG 锁后再访问下一项。
    pg->unlock();
  }
}
