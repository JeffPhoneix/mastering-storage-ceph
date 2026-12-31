// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <signal.h>

#include <boost/range/adaptor/map.hpp>

#include "common/Formatter.h"
#include "common/PriorityCache.h"
#include "common/admin_socket.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/intarith.h" // for p2roundup()
#include "journal/Types.h"
#include "librbd/ImageCtx.h"
#include "perfglue/heap_profiler.h"
#include "Mirror.h"
#include "PoolMetaCache.h"
#include "ServiceDaemon.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror

using std::list;
using std::map;
using std::set;
using std::string;
using std::unique_ptr;
using std::vector;

using librados::Rados;
using librados::IoCtx;
using librbd::mirror_peer_t;

namespace rbd {
namespace mirror {

namespace {

class MirrorAdminSocketCommand {
public:
  virtual ~MirrorAdminSocketCommand() {}
  virtual int call(Formatter *f) = 0;
};

class StatusCommand : public MirrorAdminSocketCommand {
public:
  explicit StatusCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->print_status(f);
    return 0;
  }

private:
  Mirror *mirror;
};

class StartCommand : public MirrorAdminSocketCommand {
public:
  explicit StartCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->start();
    return 0;
  }

private:
  Mirror *mirror;
};

class StopCommand : public MirrorAdminSocketCommand {
public:
  explicit StopCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->stop();
    return 0;
  }

private:
  Mirror *mirror;
};

class RestartCommand : public MirrorAdminSocketCommand {
public:
  explicit RestartCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->restart();
    return 0;
  }

private:
  Mirror *mirror;
};

class FlushCommand : public MirrorAdminSocketCommand {
public:
  explicit FlushCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->flush();
    return 0;
  }

private:
  Mirror *mirror;
};

class LeaderReleaseCommand : public MirrorAdminSocketCommand {
public:
  explicit LeaderReleaseCommand(Mirror *mirror) : mirror(mirror) {}

  int call(Formatter *f) override {
    mirror->release_leader();
    return 0;
  }

private:
  Mirror *mirror;
};

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::PriCache: " << this << " " \
                           << m_name << " " << __func__ << ": "

// 将单个日志缓存的预算分为基础和额外两部分，分别参与优先级分配。
struct PriCache : public PriorityCache::PriCache {
  // 用注册名关联管理器条目和日志读取器。
  std::string m_name;
  // 基础部分最多申请注册时给出的最小字节数。
  int64_t m_base_cache_max_size;
  // 额外部分最多申请上下限之间的差额。
  int64_t m_extra_cache_max_size;

  // 基础部分从第十级开始，每轮分配后逐级提升。
  PriorityCache::Priority m_base_cache_pri = PriorityCache::Priority::PRI10;
  // 额外部分始终留在第十级。
  PriorityCache::Priority m_extra_cache_pri = PriorityCache::Priority::PRI10;
  // 当前分配给基础部分的字节数，初始尚无配额。
  int64_t m_base_cache_bytes = 0;
  // 基础额度之外已经分配的字节数。
  int64_t m_extra_cache_bytes = 0;
  // 最近一次按 4096 字节向上对齐的提交值。
  int64_t m_committed_bytes = 0;
  // 供优先级管理器读写的缓存比例，初始为零。
  double m_cache_ratio = 0;

  // 把注册时的字节上下限拆成两段申请额度。
  PriCache(const std::string &name, uint64_t min_size, uint64_t max_size)
    : m_name(name), m_base_cache_max_size(min_size),
      m_extra_cache_max_size(max_size - min_size) {
    // 上限不得低于下限，否则额外额度的无符号减法会回绕。
    ceph_assert(max_size >= min_size);
  }

  // 每轮平衡后只提高基础额度的优先级。
  void prioritize() {
    // 数值零已是最高优先级，不能再递减。
    if (m_base_cache_pri == PriorityCache::Priority::PRI0) {
      return;
    }
    auto pri = static_cast<uint8_t>(m_base_cache_pri);
    // 减小一级让基础请求在下一轮更早参与分配。
    m_base_cache_pri = static_cast<PriorityCache::Priority>(--pri);

    dout(30) << m_base_cache_pri << dendl;
  }

  // 按管理器正在询问的优先级返回希望分配的字节数。
  int64_t request_cache_bytes(PriorityCache::Priority pri,
                              uint64_t total_cache) const override {
    int64_t cache_bytes = 0;

    // 命中基础优先级时请求整个基础上限。
    if (pri == m_base_cache_pri) {
      cache_bytes += m_base_cache_max_size;
    }
    // 两段初始优先级相同，因此要独立判断并累加额外请求。
    if (pri == m_extra_cache_pri) {
      cache_bytes += m_extra_cache_max_size;
    }

    dout(30) << cache_bytes << dendl;

    return cache_bytes;
  }

  // 按优先级汇总实际分配值，供管理器核算。
  int64_t get_cache_bytes(PriorityCache::Priority pri) const override {
    int64_t cache_bytes = 0;

    // 仅计入本级的基础份额。
    if (pri == m_base_cache_pri) {
      cache_bytes += m_base_cache_bytes;
    }
    // 同级时也要计入已经分配的额外份额。
    if (pri == m_extra_cache_pri) {
      cache_bytes += m_extra_cache_bytes;
    }

    dout(30) << "pri=" << pri << " " << cache_bytes << dendl;

    return cache_bytes;
  }

  // 返回两段现有配额之和，平衡后用它通知日志读取器。
  int64_t get_cache_bytes() const override {
    auto cache_bytes = m_base_cache_bytes + m_extra_cache_bytes;

    dout(30) << m_base_cache_bytes << "+" << m_extra_cache_bytes << "="
             << cache_bytes << dendl;

    return cache_bytes;
  }

  // 以本次给定的字节数覆盖指定优先级的配额。
  void set_cache_bytes(PriorityCache::Priority pri, int64_t bytes) override {
    // 配额不能为负，无关优先级只接受零值。
    ceph_assert(bytes >= 0);
    ceph_assert(pri == m_base_cache_pri || pri == m_extra_cache_pri ||
                bytes == 0);

    dout(30) << "pri=" << pri << " " << bytes << dendl;

    // 两段同级时先满足基础额度，最多取基础上限。
    if (pri == m_base_cache_pri) {
      m_base_cache_bytes = std::min(m_base_cache_max_size, bytes);
      // 从本次预算中扣掉基础已用部分，避免重复分配。
      bytes -= std::min(m_base_cache_bytes, bytes);
    }

    // 仅在额外部分也属于本级时接收剩余预算。
    if (pri == m_extra_cache_pri) {
      m_extra_cache_bytes = bytes;
    }
  }

  // 在现有配额上增配，基础部分只接收尚缺的字节。
  void add_cache_bytes(PriorityCache::Priority pri, int64_t bytes) override {
    // 增量必须非负且指定本缓存参与的优先级。
    ceph_assert(bytes >= 0);
    ceph_assert(pri == m_base_cache_pri || pri == m_extra_cache_pri);

    dout(30) << "pri=" << pri << " " << bytes << dendl;

    // 基础部分已满时本轮可追加量为零。
    if (pri == m_base_cache_pri) {
      ceph_assert(m_base_cache_bytes <= m_base_cache_max_size);

      // 取剩余容量与本次增量的较小值，余量留给同级额外部分。
      auto chunk = std::min(m_base_cache_max_size - m_base_cache_bytes, bytes);
      m_base_cache_bytes += chunk;
      bytes -= chunk;
    }

    // 两段不同级时只向匹配的部分累加。
    if (pri == m_extra_cache_pri) {
      m_extra_cache_bytes += bytes;
    }
  }

  // 将当前总配额向上对齐到 4096 字节后记录为提交值。
  int64_t commit_cache_size(uint64_t total_cache) override {
    m_committed_bytes = p2roundup<int64_t>(get_cache_bytes(), 4096);

    dout(30) << m_committed_bytes << dendl;

    return m_committed_bytes;
  }

  // 返回上次提交值，后续分配变化需再次提交才反映在此。
  int64_t get_committed_size() const override {
    dout(30) << m_committed_bytes << dendl;

    return m_committed_bytes;
  }

  // 读取管理器为此缓存保存的比例。
  double get_cache_ratio() const override {
    dout(30) << m_cache_ratio << dendl;

    return m_cache_ratio;
  }

  // 保存比例供后续查询，此处不直接修改字节额度。
  void set_cache_ratio(double ratio) override {
    dout(30) << m_cache_ratio << dendl;

    m_cache_ratio = ratio;
  }

  // 日志缓存不按时间分桶，因此无需滚动历史区间。
  void shift_bins() override {
  }

  // 该实现不导入其他缓存的分桶统计。
  void import_bins(const std::vector<uint64_t> &intervals) override {
  }

  // 基础和额外两段额度不依赖区间边界。
  void set_bins(PriorityCache::Priority pri, uint64_t end_interval) override {
  }

  // 没有分桶数据，查询任意优先级均返回零。
  uint64_t get_bins(PriorityCache::Priority pri) const override {
    return 0;
  }

  // 返回注册时用于识别该缓存的名字。
  std::string get_cache_name() const override {
    return m_name;
  }
};

} // anonymous namespace

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::Mirror: " << this << " " \
                           << __func__ << ": "

class MirrorAdminSocketHook : public AdminSocketHook {
public:
  MirrorAdminSocketHook(CephContext *cct, Mirror *mirror) :
    admin_socket(cct->get_admin_socket()) {
    std::string command;
    int r;

    command = "rbd mirror status";
    r = admin_socket->register_command(command, this,
				       "get status for rbd mirror");
    if (r == 0) {
      commands[command] = new StatusCommand(mirror);
    }

    command = "rbd mirror start";
    r = admin_socket->register_command(command, this,
				       "start rbd mirror");
    if (r == 0) {
      commands[command] = new StartCommand(mirror);
    }

    command = "rbd mirror stop";
    r = admin_socket->register_command(command, this,
				       "stop rbd mirror");
    if (r == 0) {
      commands[command] = new StopCommand(mirror);
    }

    command = "rbd mirror restart";
    r = admin_socket->register_command(command, this,
				       "restart rbd mirror");
    if (r == 0) {
      commands[command] = new RestartCommand(mirror);
    }

    command = "rbd mirror flush";
    r = admin_socket->register_command(command, this,
				       "flush rbd mirror");
    if (r == 0) {
      commands[command] = new FlushCommand(mirror);
    }

    command = "rbd mirror leader release";
    r = admin_socket->register_command(command, this,
				       "release rbd mirror leader");
    if (r == 0) {
      commands[command] = new LeaderReleaseCommand(mirror);
    }
  }

  ~MirrorAdminSocketHook() override {
    (void)admin_socket->unregister_commands(this);
    for (Commands::const_iterator i = commands.begin(); i != commands.end();
	 ++i) {
      delete i->second;
    }
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    Commands::const_iterator i = commands.find(command);
    ceph_assert(i != commands.end());
    return i->second->call(f);
  }

private:
  typedef std::map<std::string, MirrorAdminSocketCommand*, std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

// 在共享的优先级管理器与各日志读取器的配额回调之间协调预算。
class CacheManagerHandler : public journal::CacheManagerHandler {
public:
  // 按进程内存配置决定是否启用动态平衡。
  CacheManagerHandler(CephContext *cct)
    : m_cct(cct) {

    // 关闭自动调节时保留空管理器，注册时直接分配上限。
    if (!m_cct->_conf.get_val<bool>("rbd_mirror_memory_autotune")) {
      return;
    }

    // 基础内存用于估算非缓存开销，单位为字节。
    uint64_t base = m_cct->_conf.get_val<Option::size_t>(
        "rbd_mirror_memory_base");
    // 按预期碎片比例从进程目标中预留空间。
    double fragmentation = m_cct->_conf.get_val<double>(
        "rbd_mirror_memory_expected_fragmentation");
    uint64_t target = m_cct->_conf.get_val<Option::size_t>(
        "rbd_mirror_memory_target");
    // 最小缓存预算也是剩余内存不足时使用的上限。
    uint64_t min = m_cct->_conf.get_val<Option::size_t>(
        "rbd_mirror_memory_cache_min");
    uint64_t max = min;

    // When setting the maximum amount of memory to use for cache, first
    // assume some base amount of memory for the daemon and then fudge in
    // some overhead for fragmentation that scales with cache usage.
    // 扣除碎片预留后再与基础开销和最低预算比较。
    uint64_t ltarget = (1.0 - fragmentation) * target;
    // 只有剩余空间高于最低预算时才扩大缓存上限。
    if (ltarget > base + min) {
      max = ltarget - base;
    }

    // 两项期限均从当前时刻起算，首次循环即可检查。
    m_next_balance = ceph_clock_now();
    m_next_resize = ceph_clock_now();

    // 把缓存上下限和进程总目标分别传给优先级管理器。
    m_cache_manager = std::make_unique<PriorityCache::Manager>(
      m_cct, min, max, target, false);
  }

  // 析构时日志读取器应已全部撤销注册。
  ~CacheManagerHandler() {
    // 在注册表锁内验证不存在仍依赖回调的缓存项。
    std::lock_guard locker{m_lock};

    ceph_assert(m_caches.empty());
  }

  // 日志读取器注册自己的字节范围和预算变化回调。
  void register_cache(const std::string &cache_name,
                      uint64_t min_size, uint64_t max_size,
                      journal::CacheRebalanceHandler* handler) override {
    // 未启用自动调节时一次性通知最大额度，无需保留回调。
    if (!m_cache_manager) {
      handler->handle_cache_rebalanced(max_size);
      return;
    }

    dout(20) << cache_name << " min_size=" << min_size << " max_size="
             << max_size << " handler=" << handler << dendl;

    // 与注销和平衡互斥，确保管理器和本地表同时看到新条目。
    std::lock_guard locker{m_lock};

    // 保存优先级缓存以及对应的读取器回调。
    auto p = m_caches.insert(
        {cache_name, {cache_name, min_size, max_size, handler}});
    // 重名注册会混淆回调归属，要求插入成功。
    ceph_assert(p.second == true);

    // 将同一个缓存对象加入分配器，并提前下次平衡时间。
    m_cache_manager->insert(cache_name, p.first->second.pri_cache, false);
    m_next_balance = ceph_clock_now();
  }

  // 日志读取器退出前按名撤销预算回调。
  void unregister_cache(const std::string &cache_name) override {
    // 固定额度模式没有保存任何注册项。
    if (!m_cache_manager) {
      return;
    }

    dout(20) << cache_name << dendl;

    // 在平衡遍历结束后才能移除该回调。
    std::lock_guard locker{m_lock};

    // 启用调节时每次注销必须对应一个已注册的名字。
    auto it = m_caches.find(cache_name);
    ceph_assert(it != m_caches.end());

    // 先从分配器移除，再释放本地条目并要求重新平衡。
    m_cache_manager->erase(cache_name);
    m_caches.erase(it);
    m_next_balance = ceph_clock_now();
  }

  // 主循环分别按两个截止时间检查配额分配和总内存调节。
  void run_cache_manager() {
    // 固定额度模式无需周期工作。
    if (!m_cache_manager) {
      return;
    }

    // 注册表锁覆盖分配及回调，防止读取器注销后仍被访问。
    std::lock_guard locker{m_lock};

    // Before we trim, check and see if it's time to rebalance/resize.
    // 两种间隔均以秒计，非正值停用相应分支。
    auto autotune_interval = m_cct->_conf.get_val<double>(
        "rbd_mirror_memory_cache_autotune_interval");
    auto resize_interval = m_cct->_conf.get_val<double>(
        "rbd_mirror_memory_cache_resize_interval");

    utime_t now = ceph_clock_now();

    // 到达分配期限且启用平衡时才重算各缓存预算。
    if (autotune_interval > 0 && m_next_balance <= now) {
      dout(20) << "balance" << dendl;
      // 先统一分配，再逐个通知，避免本轮受到后续提级影响。
      m_cache_manager->balance();

      // 每个注册项都对应一个可接收新配额的日志读取器。
      for (auto &it : m_caches) {
        auto pri_cache = static_cast<PriCache *>(it.second.pri_cache.get());
        // 取两段实际分配之和，此处使用未经提交对齐的字节数。
        auto new_cache_bytes = pri_cache->get_cache_bytes();
        // 日志读取器据此调整预取额度。
        it.second.handler->handle_cache_rebalanced(new_cache_bytes);
        // 本轮通知完成后提升基础部分下一轮的优先级。
        pri_cache->prioritize();
      }

      // 从平衡结束时刻计算下一次截止时间。
      m_next_balance = ceph_clock_now();
      m_next_balance += autotune_interval;
    }

    // 总内存调节独立计时，要求当前时刻已超过期限。
    if (resize_interval > 0 && m_next_resize < now) {
      // 仅在使用相应内存分配器时执行调节。
      if (ceph_using_tcmalloc()) {
        dout(20) << "tune memory" << dendl;
        m_cache_manager->tune_memory();
      }

      // 即使本次未调用调节，也推进下一次检查时间。
      m_next_resize = ceph_clock_now();
      m_next_resize += resize_interval;
    }
  }

private:
  // 将分配器持有的缓存和读取器提供的回调配对保存。
  struct Cache {
    // 与优先级管理器共享同一个配额对象。
    std::shared_ptr<PriorityCache::PriCache> pri_cache;
    // 借用读取器回调，注销后不再使用。
    journal::CacheRebalanceHandler *handler;

    // 根据注册范围创建两段配额，保留对应的接收者。
    Cache(const std::string name, uint64_t min_size, uint64_t max_size,
          journal::CacheRebalanceHandler *handler)
      : pri_cache(new PriCache(name, min_size, max_size)), handler(handler) {
    }
  };

  // 读取进程级内存调节配置。
  CephContext *m_cct;

  // 保护注册表、配额管理器和两个调度期限。
  mutable ceph::mutex m_lock =
    ceph::make_mutex("rbd::mirror::CacheManagerHandler");
  // 为空表示关闭动态预算分配。
  std::unique_ptr<PriorityCache::Manager> m_cache_manager;
  // 以缓存名定位一组配额及其通知对象。
  std::map<std::string, Cache> m_caches;

  // 下一次可重新分配各读取器预算的绝对时间。
  utime_t m_next_balance;
  // 下一次检查进程内存调节的绝对时间。
  utime_t m_next_resize;
};

// 准备进程级共享资源，池重放器等首次配置刷新时再创建。
Mirror::Mirror(CephContext *cct, const std::vector<const char*> &args) :
  m_cct(cct),
  m_args(args),
  // 此时只有本地连接句柄，初始化阶段才连接集群。
  m_local(new librados::Rados()),
  // 各池的日志读取器共用一份内存预算。
  m_cache_manager_handler(new CacheManagerHandler(cct)),
  // 复用同一份池元数据缓存，避免每个重放器各自持有。
  m_pool_meta_cache(new PoolMetaCache(cct)),
  m_asok_hook(new MirrorAdminSocketHook(cct, this)) {
  dout(10) << "args=" << args << dendl;
}

// 在成员自动析构前移除对外调用入口。
Mirror::~Mirror()
{
  delete m_asok_hook;
}

// 信号处理与主循环共用互斥量，终止请求通过条件变量唤醒。
void Mirror::handle_signal(int signum)
{
  dout(20) << signum << dendl;

  // 与池表变更和主循环等待互斥，避免遍历已释放的对象。
  std::lock_guard l{m_lock};

  switch (signum) {
  case SIGHUP:
    for (auto &it : m_pool_replayers) {
      it.second->reopen_logs();
    }
    g_ceph_context->reopen_logs();
    break;

  case SIGINT:
  case SIGTERM:
    // 两类终止信号都要求进程退出，区别于可恢复的手动暂停。
    m_stopping = true;
    // 唤醒正在等待下一轮检查的主循环。
    m_cond.notify_all();
    break;

  default:
    ceph_abort_msgf("unexpected signal %d", signum);
  }
}

// 先建立本地连接和共享执行环境，再允许发现池配置。
int Mirror::init()
{
  // 复用已有进程上下文初始化本地客户端。
  int r = m_local->init_with_context(m_cct);
  // 句柄初始化失败时尚不能连接集群。
  if (r < 0) {
    derr << "could not initialize rados handle" << dendl;
    return r;
  }

  // 连接本地集群以读取配置并注册服务。
  r = m_local->connect();
  // 连接失败直接返回，避免用无效连接创建共享资源。
  if (r < 0) {
    derr << "error connecting to local cluster" << dendl;
    return r;
  }

  // 在进程上下文中取得或创建所有池共用的线程设施。
  m_threads = &(m_cct->lookup_or_create_singleton_object<
    Threads<librbd::ImageCtx>>("rbd_mirror::threads", false, m_local));
  // 服务登记与后续池重放器使用同一组共享线程。
  m_service_daemon.reset(new ServiceDaemon<>(m_cct, m_local, m_threads));

  // 等服务注册成功后再建立配置观察者。
  r = m_service_daemon->init();
  // 注册失败原样返回，主循环所需的观察者尚未创建。
  if (r < 0) {
    derr << "error registering service daemon: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 将主锁传给观察者，使配置发布与读取使用同一把锁。
  m_local_cluster_watcher.reset(new ClusterWatcher(m_local, m_lock,
                                                   m_service_daemon.get()));
  return r;
}

// 周期读取本地配置，按需调整池重放器并驱动缓存管理。
void Mirror::run()
{
  dout(20) << "enter" << dendl;

  using namespace std::chrono_literals;
  // 将首次刷新期限设为当前时间，启动即可发现池。
  utime_t next_refresh_pools = ceph_clock_now();

  // 退出标志可由信号路径在循环等待期间设置。
  while (!m_stopping) {
    utime_t now = ceph_clock_now();
    // 仅期限到达的轮次读取集群配置。
    bool refresh_pools = next_refresh_pools <= now;
    if (refresh_pools) {
      // 观察者自行加主锁发布结果，因此在外层取锁之前调用。
      m_local_cluster_watcher->refresh_pools();
      // 从读取结束时重新计算刷新期限，配置单位为秒。
      next_refresh_pools = ceph_clock_now();
      next_refresh_pools += m_cct->_conf.get_val<uint64_t>(
          "rbd_mirror_pool_replayers_refresh_interval");
    }
    // 持主锁读取同一轮配置并保护池表不被控制请求并发修改。
    std::unique_lock l{m_lock};
    // 手动暂停仍允许发现配置，但跳过池表调整和缓存管理。
    if (!m_manual_stop) {
      // 仅本轮刷新过配置时才应用对端表和站点名。
      if (refresh_pools) {
        update_pool_replayers(m_local_cluster_watcher->get_pool_peers(),
                              m_local_cluster_watcher->get_site_name());
      }
      // 每轮都给缓存管理器检查自身期限的机会。
      m_cache_manager_handler->run_cache_manager();
    }
    // 等待最多一秒，期间释放主锁供信号和控制操作进入。
    m_cond.wait_for(l, 1s);
  }

  // stop all pool replayers in parallel
  // 退出时固定池表，逐个请求后台线程停止。
  std::lock_guard locker{m_lock};
  for (auto &pool_replayer : m_pool_replayers) {
    // 假值表示请求池线程退出，此处不逐池等待退出完成。
    pool_replayer.second->stop(false);
  }
  dout(20) << "return" << dendl;
}

void Mirror::print_status(Formatter *f)
{
  dout(20) << "enter" << dendl;

  std::lock_guard l{m_lock};

  if (m_stopping) {
    return;
  }

  f->open_object_section("mirror_status");
  f->open_array_section("pool_replayers");
  for (auto &pool_replayer : m_pool_replayers) {
    pool_replayer.second->print_status(f);
  }
  f->close_section();
  f->close_section();
}

// 解除手动暂停并恢复已有池的重放。
void Mirror::start()
{
  dout(20) << "enter" << dendl;
  // 在主锁内同步更新暂停标志和当前各池状态。
  std::lock_guard l{m_lock};

  // 进程退出已开始时禁止重新启动。
  if (m_stopping) {
    return;
  }

  // 允许主循环在下次刷新时继续应用配置。
  m_manual_stop = false;

  // 对已有池逐个转发启动请求，新池由配置刷新发现。
  for (auto &pool_replayer : m_pool_replayers) {
    pool_replayer.second->start();
  }
}

// 暂停各池重放，同时保留进程和池配置。
void Mirror::stop()
{
  dout(20) << "enter" << dendl;
  // 与主循环更新池表互斥，避免只暂停部分池。
  std::lock_guard l{m_lock};

  // 退出请求优先，不能再切入手动暂停流程。
  if (m_stopping) {
    return;
  }

  // 阻止主循环在暂停期间创建或重启池重放器。
  m_manual_stop = true;

  for (auto &pool_replayer : m_pool_replayers) {
    // 真值表示手动停止命名空间重放，保留池线程。
    pool_replayer.second->stop(true);
  }
}

// 解除暂停并请求各池重新启动重放。
void Mirror::restart()
{
  dout(20) << "enter" << dendl;
  // 在同一临界区恢复主循环调度并遍历已有池。
  std::lock_guard l{m_lock};

  // 退出期间不再向池下发重启请求。
  if (m_stopping) {
    return;
  }

  // 重启同时恢复后续配置应用。
  m_manual_stop = false;

  // 对每个已有组合沿用池对象自身的重启流程。
  for (auto &pool_replayer : m_pool_replayers) {
    pool_replayer.second->restart();
  }
}

// 将刷新请求转交给仍在工作的池重放器。
void Mirror::flush()
{
  dout(20) << "enter" << dendl;
  // 在主锁下检查运行条件并固定目标集合。
  std::lock_guard l{m_lock};

  // 退出或手动暂停时均不向下转发。
  if (m_stopping || m_manual_stop) {
    return;
  }

  // 逐池触发刷新，镜像级处理由下层负责。
  for (auto &pool_replayer : m_pool_replayers) {
    pool_replayer.second->flush();
  }
}

// 请求各池主动让位，不改变手动暂停标志。
void Mirror::release_leader()
{
  dout(20) << "enter" << dendl;
  // 主锁防止遍历期间配置刷新移除池对象。
  std::lock_guard l{m_lock};

  // 退出时让正常关闭路径负责释放领导权。
  if (m_stopping) {
    return;
  }

  // 每个池自行判断当前是否有可释放的领导职责。
  for (auto &pool_replayer : m_pool_replayers) {
    pool_replayer.second->release_leader();
  }
}

// 先清理失效配置，再为当前每个池与对端组合恢复或创建重放器。
void Mirror::update_pool_replayers(const PoolPeers &pool_peers,
                                   const std::string& site_name)
{
  dout(20) << "enter" << dendl;
  // 调用者须持主锁，确保两轮遍历之间配置和池表不会被替换。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // remove stale pool replayers before creating new pool replayers
  // 删除时使用擦除返回的下一个位置，保留时手动前移。
  for (auto it = m_pool_replayers.begin(); it != m_pool_replayers.end();) {
    auto &peer = it->first.second;
    // 先按本地池编号确认该池仍有镜像对端。
    auto pool_peer_it = pool_peers.find(it->first.first);
    if (pool_peer_it != pool_peers.end()) {
      // look up this pool replayer's peer by UUID
      // 对端集合按标识查找，找到后仍需核对连接参数。
      auto peer_it = pool_peer_it->second.find(peer);
      if (peer_it != pool_peer_it->second.end()) {
        // keep this pool replayer only if its peer is a full match
        // otherwise, the pool replayer should be recreated since the
        // peer was updated
        // 集群名、客户端名、监视器地址或密钥变化都会使旧对象失效。
        if (*peer_it == peer) {
          ++it;
          continue;
        }
      }
    }
    dout(20) << "removing pool replayer for " << peer << dendl;
    // TODO: make async
    // 池消失、对端移除或参数变化时先同步关闭旧对象。
    it->second->shut_down();
    // 擦除释放旧对象，为下一轮按最新参数创建腾出位置。
    it = m_pool_replayers.erase(it);
  }

  // 按最新池配置遍历每个对端，补齐缺失的组合。
  for (auto &kv : pool_peers) {
    for (auto &peer : kv.second) {
      // 将池编号与完整对端配置组合为运行表的键。
      PoolPeer pool_peer(kv.first, peer);

      auto pool_replayers_it = m_pool_replayers.find(pool_peer);
      // 已有对象优先复用，按顺序检查需要重新初始化的原因。
      if (pool_replayers_it != m_pool_replayers.end()) {
        auto& pool_replayer = pool_replayers_it->second;
        // 只有新旧名称均非空且不同时才因站点改名重启。
        if (!m_site_name.empty() && !site_name.empty() &&
            m_site_name != site_name) {
          dout(0) << "restarting pool replayer for " << peer << " due to "
                  << "updated site name" << dendl;
          // TODO: make async
          // 先关闭旧站点上下文，再以当前名称重新初始化。
          pool_replayer->shut_down();
          pool_replayer->init(site_name);
        // 被封禁的连接需要通过重新初始化替换。
        } else if (pool_replayer->is_blocklisted()) {
          derr << "restarting blocklisted pool replayer for " << peer << dendl;
          // TODO: make async
          // 结束旧连接上的工作后重新建立池重放环境。
          pool_replayer->shut_down();
          pool_replayer->init(site_name);
        // 池线程未启动或已在停止时也走恢复路径。
        } else if (!pool_replayer->is_running()) {
          derr << "restarting failed pool replayer for " << peer << dendl;
          // TODO: make async
          // 清理失败启动留下的资源，再尝试初始化。
          pool_replayer->shut_down();
          pool_replayer->init(site_name);
        }
      } else {
        dout(20) << "starting pool replayer for " << peer << dendl;
        // 新组合共享线程、服务登记和缓存，独立持有池与对端配置。
        unique_ptr<PoolReplayer<>> pool_replayer(
            new PoolReplayer<>(m_threads, m_service_daemon.get(),
                               m_cache_manager_handler.get(),
                               m_pool_meta_cache.get(), kv.first, peer,
                               m_args));

        // TODO: make async
        // 先用本轮站点名启动，再把对象交给池表管理。
        pool_replayer->init(site_name);
        // 即使启动未成功也保留对象，下轮可通过运行状态重试。
        m_pool_replayers.emplace(pool_peer, std::move(pool_replayer));
      }
    }

    // TODO currently only support a single peer
  }

  // 所有组合比较完旧名称后才统一更新基准。
  m_site_name = site_name;
}

} // namespace mirror
} // namespace rbd
