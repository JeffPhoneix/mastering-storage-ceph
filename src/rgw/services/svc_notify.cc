// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/random.h"
#include "include/container_ios.h"
#include "include/Context.h"
#include "common/async/spawn_throttle.h"
#include "common/errno.h"
#include "common/error_code.h"

#include "rgw_cache.h"
#include "svc_notify.h"
#include "svc_zone.h"

#include "rgw_zone.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 兼容模式直接用此前缀作对象名，常规模式再拼接编号。
static string notify_oid_prefix = "notify";

// 一个监听器绑定一个控制对象，同时接收消息和连接故障回调。
class RGWWatcher : public DoutPrefixProvider , public librados::WatchCtx2 {
  // 借用服务上下文，供回调期间记录错误。
  CephContext *cct;
  // 所属服务持有监听器，并负责协调缓存开关及恢复任务。
  RGWSI_Notify *svc;
  // 编号同时对应监听器数组下标和活跃集合的键。
  int index;
  // 持有控制对象引用，用于注册、注销和回复通知。
  rgw_rados_ref obj;
  // 注册成功后由底层回填，注销时必须使用同一句柄。
  uint64_t watch_handle;
  // 记录是否已尝试注销，失败路径也会置位。
  bool unregister_done{false};
  // 统计重建期间的失败次数，此实现成功后也未清零。
  uint64_t retries = 0;

  // 将重建工作转交后台线程，避免在监听错误回调中等待回调排空。
  class C_ReinitWatch : public Context {
    // 借用数组元素地址，关停必须先等待队列排空。
    RGWWatcher *watcher;
    public:
      // 排队时只保存待恢复的监听器指针。
      explicit C_ReinitWatch(RGWWatcher *_watcher) : watcher(_watcher) {}
      // 后台任务执行时直接驱动重建，不使用队列传来的结果码。
      void finish(int r) override {
        // 重新注册可能阻塞，因此在后台线程执行。
        watcher->reinit();
      }
  };

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override {
    return out << "rgw watcher librados: ";
  }

public:
  // 接管对象引用，注册前句柄占位值为零。
  RGWWatcher(CephContext *_cct, RGWSI_Notify *s, int i, rgw_rados_ref o)
    : cct(_cct), svc(s), index(i), obj(std::move(o)), watch_handle(0) {}

  // 启动时用于创建控制对象，广播时用于取得发送目标。
  rgw_rados_ref& get_obj() { return obj; }

  // 接收控制对象通知，调用缓存层后向发送方应答。
  void handle_notify(uint64_t notify_id,
		     uint64_t cookie,
		     uint64_t notifier_id,
		     bufferlist& bl) override {
    ldpp_dout(this, 10) << "RGWWatcher::handle_notify() "
                   << " notify_id " << notify_id
                   << " cookie " << cookie
                   << " notifier " << notifier_id
                   << " bl.length()=" << bl.length() << dendl;

    if (unlikely(svc->inject_notify_timeout_probability == 1) ||
	(svc->inject_notify_timeout_probability > 0 &&
         (svc->inject_notify_timeout_probability >
	  ceph::util::generate_random_number(0.0, 1.0)))) {
      ldpp_dout(this, 0)
	<< "RGWWatcher::handle_notify() dropping notification! "
	<< "If this isn't what you want, set "
	<< "rgw_inject_notify_timeout_probability to zero!" << dendl;
      return;
    }

    // 此处忽略缓存回调的返回码，解码失败也会继续发送应答。
    svc->watch_cb(this, notify_id, cookie, notifier_id, bl);

    // 空应答只确认通知已到达这条处理路径。
    bufferlist reply_bl; // empty reply payload
    // 用通知编号和本次监听的标识配对回复。
    obj.notify_ack(notify_id, cookie, reply_bl);
  }
  // 监听失效后先关闭可能漏收更新的缓存，再安排重新注册。
  void handle_error(uint64_t cookie, int err) override {
    ldpp_dout(this, -1) << "RGWWatcher::handle_error cookie " << cookie
			<< " err " << cpp_strerror(err) << dendl;
    // 立即移出活跃集合，不能等后台恢复后再处理失联窗口。
    svc->remove_watcher(index);
    // 服务队列接管恢复任务，任务本身只借用当前监听器。
    svc->schedule_context(new C_ReinitWatch(this));
  }

  // 重建时优先处理旧句柄，再尝试在同一对象上重新监听。
  void reinit() {
    // 累计失败次数严格大于一百才终止进程。
    if (retries > 100) {
      lderr(cct) << "ERROR: Looping in attempt to reinit watch. Halting."
		 << dendl;
      abort();
    }
    // 若本轮已尝试过注销，就直接进入重新注册。
    if(!unregister_done) {
      // 后台线程以阻塞方式撤销旧监听并等待回调排空。
      int ret = unregister_watch(null_yield);
      // 注销错误会影响是否继续重建。
      if (ret < 0) {
        ldout(cct, 0) << "ERROR: unregister_watch() returned ret=" << ret << dendl;
	// 注销路径返回 -ENOENT 时直接结束本任务，跳过下方重新注册。
	if (-2 == ret) {
	  // Going down there is no such watch.
	  return;
	} else {
	  // 其余注销错误会再排一次任务，本次仍会向下尝试注册。
	  ++retries;
	  // 新任务与当前恢复共享同一个监听器及失败计数。
	  svc->schedule_context(new C_ReinitWatch(this));
	}
      }
    }
    // 尝试获取新句柄，成功后重新加入活跃集合。
    int ret = register_watch(null_yield);
    // 注册失败时保持未就绪状态并排队重试。
    if (ret < 0) {
      ldout(cct, 0) << "ERROR: register_watch() returned ret=" << ret << dendl;
      // 每次注册失败单独累计，可能与本轮注销失败同时计数。
      ++retries;
      // 通过后台队列重试，避免递归调用重建函数。
      svc->schedule_context(new C_ReinitWatch(this));
      return;
    }
  }

  // 注销当前句柄，成功后同步修改服务的活跃集合。
  int unregister_watch(optional_yield y) {
    // 撤销监听和等待回调由服务统一完成。
    int r = svc->unwatch(this, obj, watch_handle, y);
    // 此标志记录已发起注销，即使下方返回错误也不会回退。
    unregister_done = true;
    // 出错时不在此处改动活跃集合。
    if (r < 0) {
      return r;
    }
    // 错误回调可能已移除该编号，重复移除由集合逻辑处理。
    svc->remove_watcher(index);
    return 0;
  }

  // 在对象上注册当前回调实例，等待成功后才公布可用。
  int register_watch(optional_yield y) {
    // 底层保存回调地址并写出后续注销需要的句柄。
    int r = obj.watch(this, &watch_handle, this, y);
    // 注册失败不计入已就绪数量。
    if (r < 0) {
      return r;
    }
    // 最后一个编号就绪时服务会通知缓存层恢复使用。
    svc->add_watcher(index);
    // 新句柄尚未注销，下次出错需要重新执行注销步骤。
    unregister_done = false;
    return 0;
  }
};

// 创建通知服务和用于延后重建的后台执行器。
RGWSI_Notify::RGWSI_Notify(CephContext *cct)
  : RGWServiceInstance(cct), finisher(cct)
{
}
// 析构时确保不会留下引用监听器的恢复任务。
RGWSI_Notify::~RGWSI_Notify()
{
  // 关停入口会检查此前是否已完成清理。
  shutdown();
}

// 按控制对象下标生成同一区域内约定的对象名。
string RGWSI_Notify::get_control_oid(int i)
{
  return fmt::format("{}.{}", notify_oid_prefix, i);
}

// do not call pick_obj_control before init_watch
// 根据规范化的缓存键选择发送通知的控制对象。
rgw_rados_ref RGWSI_Notify::pick_control_obj(const string& key)
{
  // 各网关使用同一散列算法定位相同键。
  uint32_t r = ceph_str_hash_linux(key.c_str(), key.size());

  // 初始化后监听数量至少为一，取模结果直接作为数组下标。
  int i = r % num_watchers;
  // 返回对象引用的副本供本次广播使用。
  return watchers[i].get_obj();
}

// 为所有控制对象创建稳定的回调实例并限流注册。
int RGWSI_Notify::init_watch(const DoutPrefixProvider *dpp,
                             boost::asio::yield_context yield)
{
  // 配置决定控制对象数量，同时影响缓存键到对象的映射。
  num_watchers = cct->_conf->rgw_num_control_oids;

  // 仅零值选择没有数字后缀的旧对象名。
  bool compat_oid = (num_watchers == 0);

  // 非正数量都收敛为单个监听器，避免取模时除零。
  if (num_watchers <= 0)
    num_watchers = 1;

  // 配置限制在途控制对象任务数。
  const size_t max_aio = cct->_conf.get_val<int64_t>("rgw_max_control_aio");
  // 子任务出错时请求取消同批其他任务。
  auto throttle = ceph::async::spawn_throttle{
      yield, max_aio, ceph::async::cancel_on_error::all};
  // 提前预留全部容量，防止追加元素使已捕获的监听器引用失效。
  watchers.reserve(num_watchers);

  // 每个下标构造一个对象引用及对应的监听器。
  for (int i=0; i < num_watchers; i++) {
    string notify_oid;

    // 常规模式使用带编号的独立对象。
    if (!compat_oid) {
      notify_oid = get_control_oid(i);
    } else {
      // 兼容模式仍监听旧网关使用的单一对象。
      notify_oid = notify_oid_prefix;
    }

    rgw_rados_ref notify_obj;
    // 从控制池取得可用于创建、监听和应答的对象引用。
    int r = rgw_get_rados_ref(dpp, rados, { control_pool, notify_oid },
			      &notify_obj);
    // 无法定位对象时中止初始化，前面的任务可能已经启动。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: notify_obj.open() returned r=" << r << dendl;
      return r;
    }
    // 对象引用移入数组，后续子协程按引用使用这个固定元素。
    auto& watcher = watchers.emplace_back(cct, this, i, std::move(notify_obj));

    try {
      // 把同一对象的创建和注册放入同一个限流任务，保持先后顺序。
      throttle.spawn([dpp, &watcher] (boost::asio::yield_context yield) {
            // create the object if it doesn't exist
            librados::ObjectWriteOperation op;
            // 非独占创建允许多个网关共享已存在的控制对象。
            op.create(false);

            // 等待创建操作结束，再向该对象注册。
            int r = watcher.get_obj().operate(dpp, std::move(op), yield);
            // 对象已经存在也可继续，其他错误转为异常通知调度器。
            if (r < 0 && r != -EEXIST) {
              ldpp_dout(dpp, 0) << "ERROR: notify_obj.operate() returned r=" << r << dendl;
              throw boost::system::system_error(ceph::to_error_code(r));
            }

            // 只有控制对象可用后才注册监听。
            r = watcher.register_watch(yield);
            // 注册失败通过异常交给限流器，不能视为该编号就绪。
            if (r < 0) {
              throw boost::system::system_error(ceph::to_error_code(r));
            }
          });
    // 派发期间观察到的异常转回网关错误码。
    } catch (const boost::system::system_error& e) {
      return ceph::from_error_code(e.code());
    }
  } // for num_watchers

  try {
    // 等待最后一批任务完成，提交结束时仍可能有注册在途。
    throttle.wait();
  // 等待时才暴露的错误也要传给启动入口。
  } catch (const boost::system::system_error& e) {
    return ceph::from_error_code(e.code());
  }

  return 0;
}

// 关停阶段仅注销仍登记为活跃的监听器。
void RGWSI_Notify::finalize_watch(boost::asio::yield_context yield)
{
  // 注销也受控制对象并发数限制。
  const size_t max_aio = cct->_conf.get_val<int64_t>("rgw_max_control_aio");
  auto throttle = ceph::async::spawn_throttle{
      yield, max_aio, ceph::async::cancel_on_error::all};
  // 按初始化时的编号范围检查，未成功注册的编号可能没有数组元素。
  for (int i = 0; i < num_watchers; i++) {
    // 此处直接检查集合，未像运行期增删那样获取监听锁。
    if (!watchers_set.contains(i)) {
      continue;
    }
    // 每个任务借用数组中的监听器，等待结束前不能销毁数组。
    throttle.spawn([&watcher = watchers[i]] (boost::asio::yield_context yield) {
          // 忽略单次注销的整数错误码，其余任务仍继续。
          std::ignore = watcher.unregister_watch(yield);
        });
  }
  // 等待已派发注销任务全部退出。
  throttle.wait();
}

// 先取得区域配置，再启动恢复线程和控制对象监听。
int RGWSI_Notify::do_start(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 区域初始化期间可能反向触发缓存广播，此时监听数仍为零。
  int r = zone_svc->start(y, dpp);
  // 区域启动失败时尚未启动后台执行器。
  if (r < 0) {
    return r;
  }

  // 控制池参数依赖已启动的区域服务。
  assert(zone_svc->is_started()); /* otherwise there's an ordering problem */

  // 先使恢复队列可用，再允许底层触发监听错误回调。
  finisher.start();

  inject_notify_timeout_probability =
    cct->_conf.get_val<double>("rgw_inject_notify_timeout_probability");
  // 重试上限只计首次通知之后的失效广播次数。
  max_notify_retries = cct->_conf.get_val<uint64_t>("rgw_max_notify_retries");

  // 区域就绪后固定本服务使用的控制池。
  control_pool = zone_svc->get_zone_params().control_pool;

  int ret = 0;

  // if we're not running in a coroutine, spawn one
  // 同步入口需要局部事件循环来驱动异步注册。
  if (!y) {
    boost::asio::io_context context;
    // 将初始化过程包装成协程，返回码由完成处理器接收。
    boost::asio::spawn(context,
        [this, dpp] (boost::asio::yield_context yield) {
          // 所有监听任务都在该协程中安排并等待。
          return init_watch(dpp, yield);
        },
        [&ret] (std::exception_ptr eptr, int result) {
          // 异常沿事件循环传播，正常返回才写入结果变量。
          if (eptr) {
            std::rethrow_exception(eptr);
          } else {
            ret = result;
          }
        });
    // 持续驱动事件循环直至初始化和完成回调结束。
    context.run();
  } else {
    // 已在协程中时直接借用现有执行上下文。
    ret = init_watch(dpp, y.get_yield_context());
  }
  // 任一初始化错误都会传给服务启动者。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to initialize watch: " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  return 0;
}

// 关停依次处理底层监听、后台恢复任务和本地回调对象。
void RGWSI_Notify::shutdown()
{
  // 显式关闭后析构再次进入时无需重复注销。
  if (finalized) {
    return;
  }

  // we're not running in a coroutine, so spawn one
  // 用局部事件循环驱动需要协程上下文的注销流程。
  boost::asio::io_context context;
  boost::asio::spawn(context,
      [this] (boost::asio::yield_context yield) {
        // 在监听器数组仍有效时完成注销批次。
        finalize_watch(yield);
      },
      [] (std::exception_ptr eptr) {
        // 协程异常重新抛给运行事件循环的线程。
        if (eptr) std::rethrow_exception(eptr);
      });
  // 等本地注销流程结束，再检查并发排队的重建任务。
  context.run();

  // wait for any racing C_ReinitWatch calls on the finisher thread
  // before destroying the RGWWatchers
  // 恢复任务借用监听器裸指针，释放数组前必须等其执行完。
  finisher.wait_for_empty();
  // 队列排空后停止后台线程。
  finisher.stop();

  // 此处销毁监听器，排空恢复队列后没有再次检查重建期间新注册的句柄。
  watchers.clear();

  // 记录本次关停已走完，供后续重复调用检查。
  finalized = true;
}

// 先撤销指定监听，再等待连接中已有的监听回调完成。
int RGWSI_Notify::unwatch(const DoutPrefixProvider* dpp, rgw_rados_ref& obj,
                          uint64_t handle, optional_yield y)
{
  // 用注册返回的句柄选择需要解除的监听。
  int r = obj.unwatch(dpp, handle, y);
  // 注销失败直接返回，未进入回调排空步骤。
  if (r < 0) {
    ldout(cct, 0) << "ERROR: rados->unwatch2() returned r=" << r << dendl;
    return r;
  }
  // 等待已进入底层队列的监听回调退出。
  r = rados->watch_flush();
  // 即使注销已成功，排空失败仍需向上报告。
  if (r < 0) {
    ldout(cct, 0) << "ERROR: rados->watch_flush() returned r=" << r << dendl;
    return r;
  }
  return 0;
}

// 把成功注册的编号计入缓存可用性判断。
void RGWSI_Notify::add_watcher(int i)
{
  ldout(cct, 20) << "add_watcher() i=" << i << dendl;
  // 独占锁覆盖插入、完整性检查及回调，防止并发移除后误启缓存。
  std::unique_lock l{watchers_lock};
  // 集合按编号去重，同一监听重复登记不会多计。
  watchers_set.insert(i);
  // 只有所有控制对象都能接收通知才允许使用缓存。
  if (watchers_set.size() ==  (size_t)num_watchers) {
    ldout(cct, 2) << "all " << num_watchers << " watchers are set, enabling cache" << dendl;
    // 已持独占锁，直接调用不再取锁的内部入口。
    _set_enabled(true);
  }
}

// 从完整监听集合首次失去成员时禁用缓存。
void RGWSI_Notify::remove_watcher(int i)
{
  ldout(cct, 20) << "remove_watcher() i=" << i << dendl;
  // 与注册路径互斥，避免检查旧数量时另一线程补回监听。
  std::unique_lock l{watchers_lock};
  // 保存移除前的数量，区分首次失联和重复报告。
  size_t orig_size = watchers_set.size();
  // 仅删除指定编号，未登记的编号不会改变集合大小。
  watchers_set.erase(i);
  // 只有从完整变为缺失才触发关闭，重复注销不再清空缓存。
  if (orig_size == (size_t)num_watchers &&
      watchers_set.size() < orig_size) { /* actually removed */
    ldout(cct, 2) << "removed watcher, disabling cache" << dendl;
    // 持锁通知缓存层禁用并清除可能漏过更新的内容。
    _set_enabled(false);
  }
}

// 将消息同步转交给当前注册的缓存回调。
int RGWSI_Notify::watch_cb(const DoutPrefixProvider *dpp,
                           uint64_t notify_id,
                           uint64_t cookie,
                           uint64_t notifier_id,
                           bufferlist& bl)
{
  // 共享锁覆盖回调执行，允许并发派发并阻止中途替换回调。
  std::shared_lock l{watchers_lock};
  // 缓存服务可能尚未登记，此时没有本地消费者。
  if (cb) {
    // 将原始标识和载荷一起传递，返回值只反映本地处理结果。
    return cb->watch_cb(dpp, notify_id, cookie, notifier_id, bl);
  }
  // 没有回调也按成功返回，外层仍会应答。
  return 0;
}

// 为未持锁调用者提供缓存状态切换入口。
void RGWSI_Notify::set_enabled(bool status)
{
  // 与监听增删和回调注册串行化。
  std::unique_lock l{watchers_lock};
  // 在锁内同步内部状态与缓存实现。
  _set_enabled(status);
}

// 调用者须持独占锁，避免在注册路径递归获取同一把锁。
void RGWSI_Notify::_set_enabled(bool status)
{
  // 即使回调尚未注册也保存状态，供稍后登记时补发。
  enabled = status;
  // 只有已注册消费者才需要立即收到开关变化。
  if (cb) {
    // 缓存实现关闭时会使已有条目失效。
    cb->set_enabled(status);
  }
}

// 将系统对象的缓存变化广播给监听同一控制对象的网关。
int RGWSI_Notify::distribute(const DoutPrefixProvider *dpp, const string& key,
			     const RGWCacheNotifyInfo& cni,
                             optional_yield y)
{
  /* The RGW uses the control pool to store the watch notify objects.
    The precedence in RGWSI_Notify::do_start is to call to zone_svc->start and later to init_watch().
    The first time, RGW starts in the cluster, the RGW will try to create zone and zonegroup system object.
    In that case RGW will try to distribute the cache before it ran init_watch,
    which will lead to division by 0 in pick_obj_control (num_watchers is 0).
  */
  // 监听数初始化前跳过本次发送，避免启动期间按零取模。
  if (num_watchers > 0) {
    // 同一个缓存键稳定映射到同一个控制对象。
    auto notify_obj = pick_control_obj(key);

    ldpp_dout(dpp, 10) << "distributing notification oid=" << notify_obj.obj
		       << " cni=" << cni << dendl;
    // 交由发送逻辑处理超时和失效重试。
    return robust_notify(dpp, notify_obj, cni, y);
  }
  // 初始化前返回成功不表示通知已经发出。
  return 0;
}

namespace librados {

static std::ostream& operator<<(std::ostream& out, const notify_timeout_t& t)
{
  return out << t.notifier_id << ':' << t.cookie;
}

} // namespace librados

using timeout_vector = std::vector<librados::notify_timeout_t>;

static timeout_vector decode_timeouts(const bufferlist& bl)
{
  using ceph::decode;
  auto p = bl.begin();

  // decode and discard the acks
  uint32_t num_acks;
  decode(num_acks, p);
  for (auto i = 0u; i < num_acks; ++i) {
    std::pair<uint64_t, uint64_t> id;
    decode(id, p);
    // discard the payload
    uint32_t blen;
    decode(blen, p);
    p += blen;
  }

  // decode and return the timeouts
  uint32_t num_timeouts;
  decode(num_timeouts, p);

  timeout_vector timeouts;
  for (auto i = 0u; i < num_timeouts; ++i) {
    std::pair<uint64_t, uint64_t> id;
    decode(id, p);
    timeouts.push_back({id.first, id.second});
  }
  return timeouts;
}

// 首次广播原始缓存操作，超时后仅重发失效指令。
int RGWSI_Notify::robust_notify(const DoutPrefixProvider *dpp,
                                rgw_rados_ref& notify_obj,
				const RGWCacheNotifyInfo& cni,
                                optional_yield y)
{
  // 请求载荷与应答缓冲分开，后者用于识别未响应监听器。
  bufferlist bl, rbl;
  // 编码原始操作及其对象信息。
  encode(cni, bl);

  // First, try to send, without being fancy about it.
  // 超时参数以毫秒计，此处传零并等待底层返回通知结果。
  auto r = notify_obj.notify(dpp, bl, 0, &rbl, y);

  if (r < 0) {
    timeout_vector timeouts;
    try {
      timeouts = decode_timeouts(rbl);
    } catch (const buffer::error& e) {
      ldpp_dout(dpp, 0) << "robust_notify failed to decode notify response: "
          << e.what() << dendl;
    }

    ldpp_dout(dpp, 1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		      << " Watchers " << timeouts << " did not respond."
		      << " Notify failed on object " << cni.obj << ": "
		      << cpp_strerror(-r) << dendl;
  }

  // If we timed out, get serious.
  // 只有超时触发补发，其他错误保留原返回码。
  if (r == -ETIMEDOUT) {
    RGWCacheNotifyInfo info;
    // 部分监听器可能已应用更新，改发失效可避免重放过期内容。
    info.op = INVALIDATE_OBJ;
    // 保留原对象身份，不复制原先的缓存数据。
    info.obj = cni.obj;
    bufferlist retrybl;
    // 对重试指令只编码一次，供各轮复用。
    encode(info, retrybl);

    // 初次发送不占重试次数，成功或转为其他错误都会终止循环。
    for (auto tries = 0u;
	 r == -ETIMEDOUT && tries < max_notify_retries;
	 ++tries) {
      ldpp_dout(dpp, 1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			<< " Invalidating obj=" << info.obj << " tries="
			<< tries << dendl;
      // 仍向同一控制对象广播，先前已应答的监听器也可能再次收到。
      r = notify_obj.notify(dpp, retrybl, 0, &rbl, y);
      if (r < 0) {
        timeout_vector timeouts;
        try {
          timeouts = decode_timeouts(rbl);
        } catch (const buffer::error& e) {
          ldpp_dout(dpp, 0) << "robust_notify failed to decode notify response: "
              << e.what() << dendl;
        }

	ldpp_dout(dpp, 1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			  << " Watchers " << timeouts << " did not respond."
			  << " Invalidation attempt " << tries << " failed: "
			  << cpp_strerror(-r) << dendl;
      }
    }
  }
  // 返回最后一次广播结果，空应答不携带缓存回调的错误，无法据此确认各端均已失效。
  return r;
}

// 登记缓存层持有的回调，并补发此前已经形成的可用状态。
void RGWSI_Notify::register_watch_cb(CB *_cb)
{
  // 独占锁等待正在使用旧指针的共享读者退出。
  std::unique_lock l{watchers_lock};
  // 仅替换借用指针，回调对象仍由外部管理。
  cb = _cb;
  // 在同一临界区交付当前开关，防止错过并发监听变化。
  _set_enabled(enabled);
}

// 将故障恢复从底层监听回调移交给后台线程。
void RGWSI_Notify::schedule_context(Context *c)
{
  // 执行器接管任务对象，关停时会等待这些任务排空。
  finisher.queue(c);
}
