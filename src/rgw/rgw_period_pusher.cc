// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <map>
#include <thread>

#include "rgw_period_pusher.h"
#include "rgw_cr_rest.h"
#include "rgw_zone.h"
#include "rgw_sal.h"
#include "rgw_sal_config.h"
#include "rgw_sal_rados.h"

#include "services/svc_zone.h"

#include "common/errno.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw period pusher: ")

/// A coroutine to post the period over the given connection.
// 把周期编码为请求正文，调用点不要求反序列化响应对象。
using PushCR = RGWPostRESTResourceCR<RGWPeriod, int>;

/// A coroutine that calls PushCR, and retries with backoff until success.
// 每个目标独立重试同一快照，慢目标不会阻止其他目标发起请求。
class PushAndRetryCR : public RGWCoroutine {
  // 借用父协程连接表的键，既可能是区域标识，也可能是区域组标识。
  const std::string& zone;
  // 借用该目标的连接，具体端点由连接在发送时选择。
  RGWRESTConn *const conn;
  // 同批次的请求共用线程持有的网络管理器。
  RGWHTTPManager *const http;
  // 借用父协程持有的周期，所有重试都发送同一版本。
  RGWPeriod& period;
  // 保存十进制版本串，供每次构造查询参数时取字符指针。
  const std::string epoch; //< epoch string for params
  // 本轮失败后要等待的秒数，跨协程挂起点保留。
  double timeout; //< current interval between retries
  // 限制翻倍后下一轮的等待秒数，首次等待直接取初始配置。
  const double timeout_max; //< maximum interval between retries
  // 从零累计本轮失败的子协程次数，不记录已访问的端点集合。
  uint32_t counter; //< number of failures since backoff increased

 public:
  // 创建目标任务时固定版本和退避参数，各目标独立计数。
  PushAndRetryCR(CephContext* cct, const std::string& zone, RGWRESTConn* conn,
                 RGWHTTPManager* http, RGWPeriod& period)
    : RGWCoroutine(cct), zone(zone), conn(conn), http(http), period(period),
      epoch(std::to_string(period.get_epoch())),
      timeout(cct->_conf->rgw_period_push_interval),
      timeout_max(cct->_conf->rgw_period_push_interval_max),
      counter(0)
  {}

  // 由调度器反复进入，直至该目标成功或整个批次停止。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 对一个目标串行发起周期推送，按失败次数决定立即重试还是定时等待。
int PushAndRetryCR::operate(const DoutPrefixProvider *dpp)
{
  // 从上次让出的位置继续，避免恢复时重复提交在途请求。
  reenter(this) {
    // 外层没有重试次数上限，也不区分不同的非零返回码。
    for (;;) {
      // 交给子协程执行一次推送，恢复后再检查它的最终状态。
      yield {
        ldpp_dout(dpp, 10) << "pushing period " << period.get_id()
            << " to " << zone << dendl;
        // initialize the http params
        // 周期标识与周期内版本一起传递，两个空指针标记参数表末尾。
        rgw_http_param_pair params[] = {
          { "period", period.get_id().c_str() },
          { "epoch", epoch.c_str() },
          { nullptr, nullptr }
        };
        // 构造时复制参数并编码周期，最后的空指针表示只关心请求结果。
        call(new PushCR(cct, conn, http, "/admin/realm/period",
                        params, period, nullptr));
      }

      // stop on success
      // 子协程完成且状态为零才停止，提交异步请求本身还不算成功。
      if (get_ret_status() == 0) {
        ldpp_dout(dpp, 10) << "push to " << zone << " succeeded" << dendl;
        // 只结束当前目标，其他目标的重试由父协程继续等待。
        return set_cr_done();
      }

      // try each endpoint in the connection before waiting
      // 按连接端点数划分一轮，失败次数不足时立即再试，不保证每次都换到不同地址。
      if (++counter < conn->get_endpoint_count())
        continue;
      // 达到本轮阈值后清零，下一轮重新累计失败次数。
      counter = 0;

      // wait with exponential backoff up to timeout_max
      // 只挂起当前任务，同批次其他目标仍可继续收发。
      yield {
        utime_t dur;
        // 把当前秒数转换为协程定时等待所需的时间间隔。
        dur.set_from_double(timeout);

        ldpp_dout(dpp, 10) << "waiting " << dur << "s for retry.." << dendl;
        // 先用当前间隔登记唤醒，再为下轮计算退避值。
        wait(dur);

        // 连续失败时每轮翻倍，达到上限后按上限重复等待。
        timeout *= 2;
        // 只裁剪下次使用的间隔，不改变已经登记的等待。
        if (timeout > timeout_max)
          timeout = timeout_max;
      }
    }
  }
  return 0;
}

/**
 * PushAllCR is a coroutine that sends the period over all of the given
 * connections, retrying until they are all marked as completed.
 */
// 父协程持有整批资源，派生各目标任务后统一等待回收。
class PushAllCR : public RGWCoroutine {
  // 借用线程创建的网络管理器，把请求完成事件送回同一调度器。
  RGWHTTPManager *const http;
  // 保留一份周期快照，供所有目标引用到批次结束。
  RGWPeriod period; //< period object to push
  // 按区域或区域组标识保存连接，子任务借用表内键和值。
  std::map<std::string, RGWRESTConn> conns; //< zones that need the period

 public:
  // 接管通知处理阶段构造的快照和连接表，使其跨线程存活。
  PushAllCR(CephContext* cct, RGWHTTPManager* http, RGWPeriod&& period,
            std::map<std::string, RGWRESTConn>&& conns)
    : RGWCoroutine(cct), http(http),
      period(std::move(period)),
      conns(std::move(conns))
  {}

  // 派发全部目标后等到子任务都退出才报告正常完成。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 将一份配置并发推给所有选中目标，分别维护重试进度。
int PushAllCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // spawn a coroutine to push the period over each connection
    // 在本次让出前派生整批任务，不按目标逐个等待网络应答。
    yield {
      ldpp_dout(dpp, 4) << "sending " << conns.size() << " periods" << dendl;
      // 每个连接对应一个独立任务，同一连接的多个端点共用重试计数。
      for (auto& c : conns)
        // 传入假值使父协程不在派生时等待，后续目标可立即启动。
        spawn(new PushAndRetryCR(cct, c.first, &c.second, http, period), false);
    }
    // wait for all to complete
    // 反复让出并收集子任务，仍有目标退避时整批不会正常结束。
    drain_all();
    // 全部子任务收回后才向调度器报告批次结束。
    return set_cr_done();
  }
  return 0;
}

/// A background thread to run the PushAllCR coroutine and exit.
// 为一个周期批次独立运行协程和网络请求，销毁时负责停止和回收。
class RGWPeriodPusher::CRThread : public DoutPrefixProvider {
  // 借用进程上下文初始化本批次的管理器。
  CephContext* cct;
  // 调度父子协程，并提供网络完成事件的接收队列。
  RGWCoroutinesManager coroutines;
  // 网络管理器把完成事件交回本批次的协程调度器。
  RGWHTTPManager http;
  // 线程对象保留父协程引用，维持快照和连接表的生命周期。
  boost::intrusive_ptr<PushAllCR> push_all;
  // 工作线程运行调度循环，即使自行结束也须回收线程句柄。
  std::thread thread;

 public:
  // 先把完成队列接到网络管理器，再将快照和连接移交父协程。
  CRThread(CephContext* cct, RGWPeriod&& period,
           std::map<std::string, RGWRESTConn>&& conns)
    : cct(cct), coroutines(cct, NULL),
      http(cct, coroutines.get_completion_mgr()),
      push_all(new PushAllCR(cct, &http, std::move(period), std::move(conns)))
  {
    // 先启动网络管理器，工作线程一启动就可能提交请求。
    http.start();
    // must spawn the CR thread after start
    // 线程捕获当前对象地址，析构必须等调度循环退出才能释放成员。
    thread = std::thread([this]() noexcept { coroutines.run(this, push_all.get()); });
  }
  // 批次被替换或推送器退出时，主动终止可能无限重试的任务。
  ~CRThread()
  {
    // 先请求协程调度器停止，解除对后续完成事件的等待。
    coroutines.stop();
    // 停止本批次的网络处理，再等待使用这些成员的线程退出。
    http.stop();
    // 即使调度循环已经自然结束，仍需回收可汇合的线程。
    if (thread.joinable())
      thread.join();
  }

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw period pusher CR thread: "; }
};


// 启动时从本站点当前周期尝试补推，后续变更再由监听回调接收。
RGWPeriodPusher::RGWPeriodPusher(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
				 rgw::sal::ConfigStore* cfgstore, optional_yield y)
  : cct(driver->ctx()), driver(driver)
{
  // 通过驱动取得本地身份和当前配置引用。
  rgw::sal::Zone* zone = driver->get_zone();
  // 从本地区域取所属领域标识，读取周期失败时也用它定位出错的领域。
  auto& realm_id = zone->get_realm_id();
  // 未加入领域时跳过首次读取和线程创建。
  if (realm_id.empty()) // no realm configuration
    return;

  // always send out the current period on startup
  RGWPeriod period;
  // 按当前周期标识读取最新版本，不指定历史版本，沿用调用方的让出方式。
  auto r = cfgstore->read_period(dpp, y, zone->get_current_period_id(), std::nullopt, period);
  // 读取失败只放弃本次补推，实例仍可处理后续通知。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "failed to load period for realm " << realm_id << dendl;
    return;
  }

  // 启动补推也遵守内部处理函数的持锁要求。
  std::lock_guard<std::mutex> lock(mutex);
  // 将读到的快照送入与实时通知相同的版本和拓扑筛选流程。
  handle_notify(std::move(period));
}

// destructor is here because CRThread is incomplete in the header
// 在完整线程类型可见处析构，由独占指针触发停止与汇合。
RGWPeriodPusher::~RGWPeriodPusher() = default;

// 分发器已读走事件类型，此处从共享游标取出紧随其后的周期。
void RGWPeriodPusher::handle_notify(RGWRealmNotify type,
                                    bufferlist::const_iterator& p)
{
  // decode the period
  RGWZonesNeedPeriod info;
  try {
    // 成功解码会推进游标，使分发器能继续读取后面的重载标记。
    decode(info, p);
  } catch (buffer::error& e) {
    // 载荷损坏时放弃本次推送，不更新版本或排队，也不回滚游标。
    lderr(cct) << "Failed to decode the period: " << e.what() << dendl;
    return;
  }

  // 解码后再持锁，让暂停检查与入队或直接处理成为一次不可分割的选择。
  std::lock_guard<std::mutex> lock(mutex);

  // we can't process this notification without access to our current realm
  // configuration. queue it until resume()
  // 暂停期间无法查询本地身份，先保留完整快照。
  if (driver == nullptr) {
    // 将快照移入进程内队列，等新驱动就绪后再判断是否过期。
    pending_periods.emplace_back(std::move(info));
    return;
  }

  // 驱动可用时持锁筛选并启动批次，避免与恢复重放交错。
  handle_notify(std::move(info));
}

// expects the caller to hold a lock on mutex
// 按版本、主区域职责和端点配置依次筛选，只有形成新批次才替换旧任务。
void RGWPeriodPusher::handle_notify(RGWZonesNeedPeriod&& period)
{
  // 领域代次优先，旧代次即使周期内版本更高也丢弃。
  if (period.get_realm_epoch() < realm_epoch) {
    ldout(cct, 10) << "period's realm epoch " << period.get_realm_epoch()
        << " is not newer than current realm epoch " << realm_epoch
        << ", discarding update" << dendl;
    return;
  }
  // 同代次只接收严格更高的周期版本，新代次允许版本号重新从小值开始。
  if (period.get_realm_epoch() == realm_epoch &&
      period.get_epoch() <= period_epoch) {
    ldout(cct, 10) << "period epoch " << period.get_epoch() << " is not newer "
        "than current epoch " << period_epoch << ", discarding update" << dendl;
    return;
  }

  // find our zonegroup in the new period
  // 以收到的周期映射判断职责和目标，驱动只提供本地身份等连接信息。
  auto& zonegroups = period.get_map().zonegroups;
  // 用本地区域组标识查找新拓扑中的对应条目。
  auto i = zonegroups.find(driver->get_zone()->get_zonegroup().get_id());
  // 缺少本组时无法判定推送职责，保留原批次和版本记录。
  if (i == zonegroups.end()) {
    lderr(cct) << "The new period does not contain my zonegroup!" << dendl;
    return;
  }
  // 后续主区域判断与组内枚举都使用新快照中的区域组。
  auto& my_zonegroup = i->second;

  // if we're not a master zone, we're not responsible for pushing any updates
  // 只有新配置指定的组内主区域负责向下分发，普通区域直接返回。
  if (my_zonegroup.master_zone != driver->get_zone()->get_id())
    return;

  // construct a map of the zones that need this period. the map uses the same
  // keys/ordering as the zone[group] map, so we can use a hint for insertions
  // 跨组与组内连接共用一张表，相同标识只能保留一个条目。
  std::map<std::string, RGWRESTConn> conns;
  // 从表尾开始提示插入位置，后续沿用上一次返回的迭代器。
  auto hint = conns.end();

  // are we the master zonegroup in this period?
  // 仅主区域组的主区域跨组推送，其他组的主区域只负责本组。
  if (period.get_map().master_zonegroup == driver->get_zone()->get_zonegroup().get_id()) {
    // update other zonegroup endpoints
    // 逐组检查对外端点，每个远端组至多建立一个连接。
    for (auto& zg : zonegroups) {
      auto& zonegroup = zg.second;
      // 本组成员由下方逐区域处理，跳过指回本组的入口。
      if (zonegroup.get_id() == driver->get_zone()->get_zonegroup().get_id())
        continue;
      // 没有组级端点就跳过，不在这里展开该组的成员。
      if (zonegroup.endpoints.empty())
        continue;

      // 用目标组的端点和接口名构造连接，并从本地驱动复制签名凭据和组标识。
      hint = conns.emplace_hint(
          hint, std::piecewise_construct,
          std::forward_as_tuple(zonegroup.get_id()),
          std::forward_as_tuple(cct, driver, zonegroup.get_id(), zonegroup.endpoints, zonegroup.api_name));
    }
  }

  // update other zone endpoints
  // 所有组内主区域都要遍历本组成员，包括主区域组的主区域。
  for (auto& z : my_zonegroup.zones) {
    auto& zone = z.second;
    // 用本地区域标识排除自身，避免把收到的周期再发回本地。
    if (zone.id == driver->get_zone()->get_id())
      continue;
    // 未公布端点的成员不加入重试任务。
    if (zone.endpoints.empty())
      continue;

    // 以成员标识建连接，端点取自该成员，接口名沿用所属区域组。
    hint = conns.emplace_hint(
        hint, std::piecewise_construct,
        std::forward_as_tuple(zone.id),
        std::forward_as_tuple(cct, driver, zone.id, zone.endpoints, my_zonegroup.api_name));
  }

  // 没有目标时不推进版本记录，也不会停止此前的发送线程。
  if (conns.empty()) {
    ldout(cct, 4) << "No zones to update" << dendl;
    return;
  }

  // 在网络请求完成前就记下本批次的领域代次，用于过滤重复通知。
  realm_epoch = period.get_realm_epoch();
  // 配套记录周期内版本，这两个值均不表示远端已经应用配置。
  period_epoch = period.get_epoch();

  ldout(cct, 4) << "Zone master pushing period " << period.get_id()
      << " epoch " << period_epoch << " to "
      << conns.size() << " other zones" << dendl;

  // spawn a new coroutine thread, destroying the previous one
  // 先构造并启动新线程，再由重置操作停止和回收旧线程，两批可能短暂重叠。
  cr_thread.reset(new CRThread(cct, std::move(period), std::move(conns)));
}

// 重载开始时切断新通知对旧驱动的访问，已构造的连接仍由原批次持有。
void RGWPeriodPusher::pause()
{
  ldout(cct, 4) << "paused for realm update" << dendl;
  // 等正在筛选的通知完成连接构造，再切换到排队状态。
  std::lock_guard<std::mutex> lock(mutex);
  // 仅清空借用指针，不在此处关闭驱动或终止推送线程。
  driver = nullptr;
}

// 重载完成后绑定替代驱动，并按原入队顺序重新处理积压快照。
void RGWPeriodPusher::resume(rgw::sal::Driver* driver)
{
  // 持锁覆盖整个重放过程，新到通知须等队列清空后才能参与筛选。
  std::lock_guard<std::mutex> lock(mutex);
  // 先安装新驱动，重放时据此查找本地身份并取得连接凭据。
  this->driver = driver;

  ldout(cct, 4) << "resume with " << pending_periods.size()
      << " periods pending" << dendl;

  // process notification queue
  // 逐项应用版本检查，较新的有效批次可取代刚启动的旧批次。
  for (auto& info : pending_periods) {
    // 直接调用持锁版本，避免再次解码或重复获取同一把锁。
    handle_notify(std::move(info));
  }
  // 所有条目已被移交或判定跳过，无须等网络完成即可清空队列。
  pending_periods.clear();
}
