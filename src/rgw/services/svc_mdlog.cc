// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <fmt/format.h>

#include "svc_mdlog.h"
#include "svc_zone.h"
#include "svc_sys_obj.h"

#include "driver/rados/rgw_tools.h"
#include "rgw_mdlog.h"
#include "rgw_coroutine.h"
#include "rgw_cr_rados.h"

#include "rgw/rgw_zone.h"

#include "common/errno.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 协程复制这组服务指针，实际服务仍由外层持有。
using Svc = RGWSI_MDLog::Svc;
// 游标以域纪元定位周期，失效时还能携带错误码。
using Cursor = RGWPeriodHistory::Cursor;

// 构造时记录同步开关和配置存储，当前周期要等区域服务就绪。
RGWSI_MDLog::RGWSI_MDLog(CephContext *cct, bool _run_sync, rgw::sal::ConfigStore* _cfgstore) : RGWServiceInstance(cct),
              run_sync(_run_sync), cfgstore(_cfgstore) {
}

// 默认成员析构顺序使历史链先于它借用的拉取器释放。
RGWSI_MDLog::~RGWSI_MDLog() {
}

// 将元数据日志的同步调用和后台协程绑定到同一组服务。
int RGWSI_MDLog::init(librados::Rados* rados_, RGWSI_Zone *_zone_svc,
		      RGWSI_SysObj *_sysobj_svc, RGWSI_Cls *_cls_svc,
		      RGWAsyncRadosProcessor* async_processor_)
{
  // 区域服务给出周期和池，系统对象服务负责读写历史。
  svc.zone = _zone_svc;
  svc.sysobj = _sysobj_svc;
  // 让持有服务集合的协程能回查本实例的周期链。
  svc.mdlog = this;
  // 保留外部连接及构造各周期日志所需的对象类服务。
  rados = rados_;
  svc.cls = _cls_svc;
  // 后台历史读写通过该处理器排队。
  async_processor = async_processor_;

  return 0;
}

// 建立当前写日志和内存周期链，按同步需求准备最早保留位置。
int RGWSI_MDLog::do_start(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 以本区域已经选定的周期作为起点。
  auto& current_period = svc.zone->get_current_period();

  // 固定后续变更要写入的日志实例。
  current_log = get_log(current_period.get_id());

  // 先创建拉取器，使周期链在整个使用期间都能借用它。
  period_puller.reset(new RGWPeriodPuller(svc.zone, svc.sysobj));
  // 以内存中的当前周期建立初始历史。
  period_history.reset(new RGWPeriodHistory(cct, period_puller.get(),
                                            current_period));

  // 同时允许后台同步且区域需要同步时才访问持久化历史。
  if (run_sync &&
      svc.zone->need_to_sync()) {
    // initialize the log period history
    // 此处未检查返回游标，历史初始化失败不会改变下方启动返回值。
    svc.mdlog->init_oldest_log_period(y, dpp, cfgstore);
  }
  return 0;
}

// 同步读取回收边界，区分缺失、空对象与解码损坏。
int RGWSI_MDLog::read_history(RGWMetadataLogHistory *state,
                              RGWObjVersionTracker *objv_tracker,
			      optional_yield y,
                              const DoutPrefixProvider *dpp) const
{
  // 历史边界使用日志池中的固定对象，独立于各周期日志分片。
  auto& pool = svc.zone->get_zone_params().log_pool;
  const auto& oid = RGWMetadataLogHistory::oid;
  bufferlist bl;
  // 若调用者提供版本跟踪器，同时取回后续条件写所需的版本。
  int ret = rgw_get_system_obj(svc.sysobj, pool, oid, bl, objv_tracker, nullptr, y, dpp);
  // 保留对象不存在等底层错误，由初始化入口决定是否创建。
  if (ret < 0) {
    return ret;
  }
  // 零字节对象不能提供有效周期，先尝试移除。
  if (bl.length() == 0) {
    /* bad history object, remove it */
    rgw_raw_obj obj(pool, oid);
    // 按刚读取的地址获取写操作句柄。
    auto sysobj = svc.sysobj->get_obj(obj);
    // 此次删除没有绑定上面的读版本。
    ret = sysobj.wop().remove(dpp, y);
    // 删除失败直接上报，不能假定对象已经消失。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: meta history is empty, but cannot remove it (" << cpp_strerror(-ret) << ")" << dendl;
      return ret;
    }
    // 删除成功后按对象缺失交给初始化路径重建。
    return -ENOENT;
  }
  try {
    auto p = bl.cbegin();
    // 还原最早周期标识及对应的域纪元。
    state->decode(p);
  // 非空但编码损坏时返回输入输出错误，不删除原对象。
  } catch (buffer::error& e) {
    ldpp_dout(dpp, 1) << "failed to decode the mdlog history: "
        << e.what() << dendl;
    return -EIO;
  }
  return 0;
}

// 将最早保留周期写入区域共享的历史对象。
int RGWSI_MDLog::write_history(const DoutPrefixProvider *dpp, 
                               const RGWMetadataLogHistory& state,
                               RGWObjVersionTracker *objv_tracker,
                               optional_yield y, bool exclusive)
{
  bufferlist bl;
  // 把周期标识和域纪元编码到同一份载荷中。
  state.encode(bl);

  // 与读取路径使用同一池和固定对象名。
  auto& pool = svc.zone->get_zone_params().log_pool;
  const auto& oid = RGWMetadataLogHistory::oid;
  // 透传独占创建标志及版本条件，交由调用者区分竞争与故障。
  return rgw_put_system_obj(dpp, svc.sysobj, pool, oid, bl,
                            exclusive, objv_tracker, real_time{}, y);
}

namespace mdlog {

// 协程中的历史位置同样以域纪元为坐标。
using Cursor = RGWPeriodHistory::Cursor;

namespace {
// 将后台系统对象读取封装成协程的提交、完成和清理三个阶段。
template <class T>
class SysObjReadCR : public RGWSimpleCoroutine {
  // 析构时报告清理异常所需的外部上下文。
  const DoutPrefixProvider *dpp;
  // 工作队列负责真正发起读取。
  RGWAsyncRadosProcessor *async_rados;
  // 由请求借用的系统对象访问服务。
  RGWSI_SysObj *svc;

  // 复制对象地址，避免引用提交阶段的局部变量。
  rgw_raw_obj obj;
  // 结果存放在父协程提供的空间，须跨越异步等待。
  T *result;
  /// on ENOENT, call handle_data() with an empty object instead of failing
  // 控制对象缺失能否转换为默认值，历史读取显式关闭此选项。
  const bool empty_on_enoent;
  // 可选的版本输入输出指针，后台请求使用自己的副本。
  RGWObjVersionTracker *objv_tracker;
  // 协程持有待清理的请求引用，空值表示无需再释放。
  RGWAsyncGetSystemObj *req{nullptr};

public:
  // 绑定读取目标和结果位置，构造阶段尚未排队。
  SysObjReadCR(const DoutPrefixProvider *_dpp, 
	       RGWAsyncRadosProcessor *_async_rados, RGWSI_SysObj *_svc,
	       const rgw_raw_obj& _obj,
	       T *_result, bool empty_on_enoent = true,
	       RGWObjVersionTracker *objv_tracker = nullptr)
    : RGWSimpleCoroutine(_svc->ctx()), dpp(_dpp), async_rados(_async_rados), svc(_svc),
      obj(_obj), result(_result),
      empty_on_enoent(empty_on_enoent), objv_tracker(objv_tracker) {}

  // 正常收尾前若协程被销毁，仍需撤下请求的通知引用。
  ~SysObjReadCR() override {
    try {
      // 复用可重复调用的清理路径。
      request_cleanup();
    // 析构期间捕获引用计数异常并留下诊断信息。
    } catch (const boost::container::length_error_t& e) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": reference counted object mismatched, \"" << e.what() <<
	"\"" << dendl;
    }
  }

  // 清理解除协程与通知器的关联，不取消已提交的底层读取。
  void request_cleanup() override {
    // 提交前或已经清理时无需操作。
    if (req) {
      // finish 与完成路径在同一把锁下争用通知器，先清理就撤下通知，随后释放协程持有的请求引用。
      req->finish();
      // 置空后析构不会二次释放。
      req = NULL;
    }
  }

  // 为当前协程栈注册完成通知并提交后台读。
  int send_request(const DoutPrefixProvider *dpp) {
    // 只请求对象内容和版本，不读取属性或原始属性。
    req = new RGWAsyncGetSystemObj(dpp, this, stack->create_completion_notifier(), svc,
				   objv_tracker, obj, false, false);
    // 正常入队会额外持有请求引用，入口已检测到关停时则直接通知 -ECANCELED。
    async_rados->queue(req);
    return 0;
  }

  // 收到通知后取得请求状态并解码到父协程的结果位置。
  int request_complete() {
    // 以后台执行结果为准，先保存原始返回码。
    int ret = req->get_ret_status();
    retcode = ret;
    // 只有允许缺失的调用才以默认构造结果继续。
    if (ret == -ENOENT && empty_on_enoent) {
      *result = T();
    } else {
      // 历史对象缺失会在这里作为错误返回。
      if (ret < 0) {
	return ret;
      }
      // 成功读取后先回传版本，即使后续解码仍可能失败。
      if (objv_tracker) { // copy the updated version
	*objv_tracker = req->objv_tracker;
      }
      try {
	auto iter = req->bl.cbegin();
	// 异步读到零字节时交付默认值，区别于同步 read_history 删除空对象的路径。
	if (iter.end()) {
	  // allow successful reads with empty buffers. ReadSyncStatus
	  // coroutines depend on this to be able to read without
	  // locking, because the cls lock from InitSyncStatus will
	  // create an empty object if it didn't exist
	  *result = T();
	} else {
	  // 非空载荷按调用者指定的类型解码。
	  decode(*result, iter);
	}
      // 编码损坏时终止处理，不调用后续数据钩子。
      } catch (buffer::error& err) {
	return -EIO;
      }
    }
    // 将正常解码或默认构造的结果交给扩展处理。
    return handle_data(*result);
  }

  // 默认钩子不改变读取结果，父协程自行解释状态。
  virtual int handle_data(T& data) {
    return 0;
  }
};

// 在排队前固定待写快照，后台写完后回传版本与状态。
template <class T>
class SysObjWriteCR : public RGWSimpleCoroutine {
  // 借用日志上下文供异常清理使用。
  const DoutPrefixProvider *dpp;
  // 后台写入任务的接收队列。
  RGWAsyncRadosProcessor *async_rados;
  // 请求借用该服务取得系统对象写句柄。
  RGWSI_SysObj *svc;
  // 暂存构造时编码的快照，提交时移交请求。
  bufferlist bl;
  // 按值持有目标池和对象名。
  rgw_raw_obj obj;
  // 可选跟踪器带入读版本并接收请求结束时的版本。
  RGWObjVersionTracker *objv_tracker;
  // 为真时要求对象不存在，更新历史时默认允许已有对象。
  bool exclusive;
  // 保留写请求引用直到协程清理。
  RGWAsyncPutSystemObj *req{nullptr};

public:
  // 固定写入位置、版本条件和创建方式。
  SysObjWriteCR(const DoutPrefixProvider *_dpp, 
		RGWAsyncRadosProcessor *_async_rados, RGWSI_SysObj *_svc,
		const rgw_raw_obj& _obj, const T& _data,
		RGWObjVersionTracker *objv_tracker = nullptr,
		bool exclusive = false)
    : RGWSimpleCoroutine(_svc->ctx()), dpp(_dpp), async_rados(_async_rados),
      svc(_svc), obj(_obj), objv_tracker(objv_tracker), exclusive(exclusive) {
    // 立即编码使调用方的原始状态无需保留到异步执行时。
    encode(_data, bl);
  }

  // 即使提前退出，也要解除未完成请求与协程通知器的关联。
  ~SysObjWriteCR() override {
    try {
      // 正常路径已经释放的请求会被跳过。
      request_cleanup();
    // 避免引用计数异常从析构函数继续传播。
    } catch (const boost::container::length_error_t& e) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
	": reference counted object mismatched, \"" << e.what() <<
	"\"" << dendl;
    }
  }

  // 释放写请求的协程侧引用并阻止重复收尾。
  void request_cleanup() override {
    // 只清理已经建立且仍由本协程持有的请求。
    if (req) {
      // 在请求锁下撤下未触发的通知器，释放本方引用不会取消队列持有的写请求。
      req->finish();
      // 标记清理完成，供析构路径复查。
      req = NULL;
    }
  }

  // 建立完成通知并将写入缓冲区交给异步请求。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 请求复制版本条件并接管编码内容，不能再依赖原缓冲区重发。
    req = new RGWAsyncPutSystemObj(dpp, this, stack->create_completion_notifier(),
			           svc, objv_tracker, obj, exclusive, std::move(bl));
    // 入队后等待通知，处理器关闭也可直接完成为取消。
    async_rados->queue(req);
    return 0;
  }

  // 后台写结束后将执行状态传给上层历史协程。
  int request_complete() override {
    // 版本回填先于状态返回，仍须检查写入是否成功。
    if (objv_tracker) { // copy the updated version
      *objv_tracker = req->objv_tracker;
    }
    // 返回实际写入结果，包括条件不匹配导致的取消。
    return req->get_ret_status();
  }
};
}

/// read the mdlog history and use it to initialize the given cursor
// 读取磁盘历史并在现有周期链上定位最早保留位置。
class ReadHistoryCR : public RGWCoroutine {
  // 保留构造时传入的日志上下文。
  const DoutPrefixProvider *dpp;
  // 按值保存服务指针集合以跨越协程挂起点。
  Svc svc;
  // 父协程提供的游标输出，查询历史成功后才可使用。
  Cursor *cursor;
  // 将此次读版本交给后续推进操作。
  RGWObjVersionTracker *objv_tracker;
  // 异步读取的解码目标，随父协程跨挂起点存活。
  RGWMetadataLogHistory state;
  // 用于调度读取历史对象的后台任务。
  RGWAsyncRadosProcessor *async_processor;

 public:
  // 绑定父协程的输出位置，不在构造阶段发起读取。
  ReadHistoryCR(const DoutPrefixProvider *dpp, 
                const Svc& svc,
                Cursor *cursor,
                RGWObjVersionTracker *objv_tracker,
		RGWAsyncRadosProcessor* async_processor)
    : RGWCoroutine(svc.zone->ctx()), dpp(dpp), svc(svc),
      cursor(cursor),
      objv_tracker(objv_tracker),
      async_processor(async_processor)
  {}

  // 先等待子协程读完，再将持久化纪元转换为游标。
  int operate(const DoutPrefixProvider *dpp) {
    reenter(this) {
      yield {
        // 从区域日志池定位共享历史对象。
        rgw_raw_obj obj{svc.zone->get_zone_params().log_pool,
                        RGWMetadataLogHistory::oid};
        // 禁止把缺失历史解释成默认的零纪元。
        constexpr bool empty_on_enoent = false;

        using ReadCR = SysObjReadCR<RGWMetadataLogHistory>;
        // 由子协程填充成员状态和调用方版本跟踪器。
        call(new ReadCR(dpp, async_processor, svc.sysobj, obj,
                        &state, empty_on_enoent, objv_tracker));
      }
      // 读取或解码失败时不再查询内存历史。
      if (retcode < 0) {
        ldpp_dout(dpp, 1) << "failed to read mdlog history: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      // 使用域纪元查找位置，磁盘中的周期标识在此只用于记录日志。
      *cursor = svc.mdlog->period_history->lookup(state.oldest_realm_epoch);
      // 找不到对应周期时把游标自身的错误交给回收方。
      if (!*cursor) {
        return set_cr_error(cursor->get_error());
      }

      ldpp_dout(dpp, 10) << "read mdlog history with oldest period id="
          << state.oldest_period_id << " realm_epoch="
          << state.oldest_realm_epoch << dendl;
      // 有效游标和读取版本均已交付，父协程可以继续。
      return set_cr_done();
    }
    return 0;
  }
};

/// write the given cursor to the mdlog history
// 将下一保留周期的游标转换为可持久化的边界。
class WriteHistoryCR : public RGWCoroutine {
  // 保存创建协程时的日志上下文指针。
  const DoutPrefixProvider *dpp;
  // 复制依赖指针，供恢复执行时定位区域服务。
  Svc svc;
  // 按值固定目标游标，调用者移动自己的游标不会改变写入内容。
  Cursor cursor;
  // 与前一次读取共用版本跟踪器，检测并发更新。
  RGWObjVersionTracker *objv;
  // 保存将要一起写入的周期标识和域纪元。
  RGWMetadataLogHistory state;
  // 负责执行系统对象写入的后台处理器。
  RGWAsyncRadosProcessor *async_processor;

 public:
  // 将目标位置与写入条件绑定到同一协程。
  WriteHistoryCR(const DoutPrefixProvider *dpp, 
                 Svc& svc,
                 const Cursor& cursor,
                 RGWObjVersionTracker *objv,
		 RGWAsyncRadosProcessor* async_processor)
    : RGWCoroutine(svc.zone->ctx()), dpp(dpp), svc(svc),
      cursor(cursor), objv(objv),
      async_processor(async_processor)
  {}

  // 编码游标对应的周期并等待条件写的真实结果。
  int operate(const DoutPrefixProvider *dpp) {
    reenter(this) {
      // 从同一个游标取得周期标识和域纪元，避免边界错配。
      state.oldest_period_id = cursor.get_period().get_id();
      state.oldest_realm_epoch = cursor.get_epoch();

      yield {
        // 与读协程定位同一历史对象。
        rgw_raw_obj obj{svc.zone->get_zone_params().log_pool,
                        RGWMetadataLogHistory::oid};

        using WriteCR = SysObjWriteCR<RGWMetadataLogHistory>;
        // 传入读版本进行普通更新，避免并发推进后覆盖新状态。
        call(new WriteCR(dpp, async_processor, svc.sysobj, obj, state, objv));
      }
      // 版本冲突或存储故障都由调用者处理，此处不强制重写。
      if (retcode < 0) {
        ldpp_dout(dpp, 1) << "failed to write mdlog history: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }

      ldpp_dout(dpp, 10) << "wrote mdlog history with oldest period id="
          << state.oldest_period_id << " realm_epoch="
          << state.oldest_realm_epoch << dendl;
      // 子协程报告写入成功后才结束历史更新。
      return set_cr_done();
    }
    return 0;
  }
};

/// update the mdlog history to reflect trimmed logs
// 上层已清理日志分片，这里只负责推进历史起点。
class TrimHistoryCR : public RGWCoroutine {
  // 保留外部提供的协程日志上下文。
  const DoutPrefixProvider *dpp;
  // 使用同一组服务重读并更新历史对象。
  Svc svc;
  // 记录已清理的周期，比较时用它而非下一周期。
  const Cursor cursor; //< cursor to trimmed period
  // 前后两次操作共享版本条件，在读写间检测其他网关的修改。
  RGWObjVersionTracker *objv; //< to prevent racing updates
  // 保存应成为新起点的后继位置。
  Cursor next; //< target cursor for oldest log period
  // 重读磁盘后得到的实际起点，可能已被其他回收者推进。
  Cursor existing; //< existing cursor read from disk
  // 读写子协程共用后台处理器。
  RGWAsyncRadosProcessor* async_processor;

 public:
  // 复制已回收位置，调用方须确保周期链中存在后继。
  TrimHistoryCR(const DoutPrefixProvider *dpp, const Svc& svc, Cursor cursor,
		RGWObjVersionTracker *objv,
		RGWAsyncRadosProcessor* async_processor)
    : RGWCoroutine(svc.zone->ctx()), dpp(dpp), svc(svc),
      cursor(cursor), objv(objv), next(cursor),
      async_processor(async_processor) {
    // 只移动副本，原位置留作过期判断。
    next.next(); // advance past cursor
  }

  // 此处重读纪元并校验对象版本，周期性回收任务的锁由外层管理。
  int operate(const DoutPrefixProvider *dpp) {
    reenter(this) {
      // read an existing history, and write the new history if it's newer
      // 沿用清理前的版本跟踪器重读历史，底层版本检查可能在比较纪元之前就失败。
      yield call(new ReadHistoryCR(dpp, svc, &existing, objv, async_processor));
      // 无法确定已有起点时不提交覆盖。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      // reject older trims with ECANCELED
      // 仅拒绝落后于现有起点的请求，不要求两者相等，逐周期清理由外层循环保证。
      if (cursor.get_epoch() < existing.get_epoch()) {
        ldpp_dout(dpp, 4) << "found oldest log epoch=" << existing.get_epoch()
            << ", rejecting trim at epoch=" << cursor.get_epoch() << dendl;
        // 外层 PurgePeriodLogsCR 仅把 -ENOENT 当作竞争已结束，-ECANCELED 仍按错误上报。
        return set_cr_error(-ECANCELED);
      }
      // overwrite with updated history
      // 以重读版本为条件保存后继，读后发生的竞争仍可被检测。
      yield call(new WriteHistoryCR(dpp, svc, next, objv, async_processor));
      // 写入失败不撤回上层已经执行的分片清理。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      // 历史更新成功后上层才能记录本轮回收进度。
      return set_cr_done();
    }
    return 0;
  }
};

} // mdlog namespace

// traverse all the way back to the beginning of the period history, and
// return a cursor to the first period in a fully attached history
// 沿前驱逐步扩展当前周期链，寻找可访问的最早位置。
Cursor RGWSI_MDLog::find_oldest_period(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  // 从当前周期开始，优先复用内存中已连接的历史。
  auto cursor = period_history->get_current();

  // 每轮向较早的域纪元移动一步。
  while (cursor) {
    // advance to the period's predecessor
    // 仅在内存链缺少前一项时才查询前驱标识。
    if (!cursor.has_prev()) {
      auto& predecessor = cursor.get_period().get_predecessor();
      // 前驱标识为空才表明确实抵达首个周期。
      if (predecessor.empty()) {
        // this is the first period, so our logs must start here
        ldpp_dout(dpp, 10) << "find_oldest_period returning first "
            "period " << cursor.get_period().get_id() << dendl;
        return cursor;
      }
      // pull the predecessor and add it to our history
      RGWPeriod period;
      // 先查本地配置，非主区域缺失时可向元数据主区域拉取。
      int r = period_puller->pull(dpp, predecessor, period, y, cfgstore);
      // 拉取失败时返回当前仍有效的位置，未必是整个域的首个周期。
      if (r < 0) {
        return cursor;
      }
      // 将取得的前驱插入内存链，并确认能连接当前历史。
      auto prev = period_history->insert(std::move(period));
      // 插入未得到有效游标时传播该游标的错误。
      if (!prev) {
        return prev;
      }
      ldpp_dout(dpp, 20) << "find_oldest_period advancing to "
          "predecessor period " << predecessor << dendl;
      // 前驱已接入后才能安全地把当前游标向前移动。
      ceph_assert(cursor.has_prev());
    }
    // 复用或补齐前驱后统一递减纪元。
    cursor.prev();
  }
  ldpp_dout(dpp, 10) << "find_oldest_period returning empty cursor" << dendl;
  return cursor;
}

// 初始化持久化起点，区分首次创建与已有历史的修复。
Cursor RGWSI_MDLog::init_oldest_log_period(optional_yield y, const DoutPrefixProvider *dpp, rgw::sal::ConfigStore* cfgstore)
{
  // read the mdlog history
  RGWMetadataLogHistory state;
  RGWObjVersionTracker objv;
  // 保留历史对象版本，修复时防止覆盖其他网关的并发推进。
  int ret = read_history(&state, &objv, y, dpp);

  // 对象不存在或空对象已被移除时进入首次创建。
  if (ret == -ENOENT) {
    // initialize the mdlog history and write it
    ldpp_dout(dpp, 10) << "initializing mdlog history" << dendl;
    // 追溯能够连接到当前周期的最早位置。
    auto cursor = find_oldest_period(dpp, y, cfgstore);
    // 无效游标不能用于构造初始历史。
    if (!cursor) {
      return cursor;
    }
    // write the initial history
    // 从同一位置取得持久化需要的两个字段。
    state.oldest_realm_epoch = cursor.get_epoch();
    state.oldest_period_id = cursor.get_period().get_id();

    // 独占创建使同时启动的多个网关不会互相覆盖。
    constexpr bool exclusive = true; // don't overwrite
    // 将初始边界写入共享历史对象。
    int ret = write_history(dpp, state, &objv, y, exclusive);
    // 其他网关先创建也视为可继续，其他错误包装为失败游标。
    if (ret < 0 && ret != -EEXIST) {
      ldpp_dout(dpp, 1) << "failed to write mdlog history: "
          << cpp_strerror(ret) << dendl;
      return Cursor{ret};
    }
    // 即使创建竞争失败也返回本地推导的游标，没有重读胜者的值。
    return cursor;
  // 非缺失类读错误不能当作未初始化处理。
  } else if (ret < 0) {
    ldpp_dout(dpp, 1) << "failed to read mdlog history: "
        << cpp_strerror(ret) << dendl;
    return Cursor{ret};
  }

  // if it's already in the history, return it
  // 已有历史优先按磁盘纪元在内存链上定位。
  auto cursor = period_history->lookup(state.oldest_realm_epoch);
  // 查询不到时改为重新推导并尝试修复。
  if (!cursor) {
    // 此分支直接使用追溯结果，未像首次创建那样再次检查游标。
    cursor = find_oldest_period(dpp, y, cfgstore);
    state.oldest_realm_epoch = cursor.get_epoch();
    state.oldest_period_id = cursor.get_period().get_id();
    ldpp_dout(dpp, 10) << "rewriting mdlog history" << dendl;
    // 使用原读取版本更新现有对象，不再独占创建。
    ret = write_history(dpp, state, &objv, y);
    // 并发修改导致的取消被容忍，其他失败返回错误游标。
    if (ret < 0 && ret != -ECANCELED) {
      ldpp_dout(dpp, 1) << "failed to write mdlog history: "
          << cpp_strerror(ret) << dendl;
      return Cursor{ret};
    }
  }
  // 这里返回本地位置，发生竞争时不保证等于最新磁盘起点。
  return cursor;
}

// 同步查询已有边界，既不补齐缺失周期也不创建新历史。
Cursor RGWSI_MDLog::read_oldest_log_period(optional_yield y, const DoutPrefixProvider *dpp) const
{
  RGWMetadataLogHistory state;
  // 只读调用不需要保留供条件更新使用的版本。
  int ret = read_history(&state, nullptr, y, dpp);
  // 将历史读取失败保存在返回游标中。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "failed to read mdlog history: "
        << cpp_strerror(ret) << dendl;
    return Cursor{ret};
  }

  ldpp_dout(dpp, 10) << "read mdlog history with oldest period id="
      << state.oldest_period_id << " realm_epoch="
      << state.oldest_realm_epoch << dendl;

  // 仅按域纪元查询已连接的周期链。
  return period_history->lookup(state.oldest_realm_epoch);
}

// 创建异步历史读取协程，由调用者安排执行并接收输出。
RGWCoroutine* RGWSI_MDLog::read_oldest_log_period_cr(const DoutPrefixProvider *dpp, 
        Cursor *period, RGWObjVersionTracker *objv) const
{
  // 新协程借用父协程提供的游标与版本空间。
  return new mdlog::ReadHistoryCR(dpp, svc, period, objv, async_processor);
}

// 为已完成分片删除的周期构造边界推进协程。
RGWCoroutine* RGWSI_MDLog::trim_log_period_cr(const DoutPrefixProvider *dpp, 
        Cursor period, RGWObjVersionTracker *objv) const
{
  // 返回协程对象时尚未重读或写回历史。
  return new mdlog::TrimHistoryCR(dpp, svc, period, objv, async_processor);
}

// 按周期标识复用日志实例，访问旧周期不改变当前写目标。
RGWMetadataLog* RGWSI_MDLog::get_log(const std::string& period)
{
  // construct the period's log in place if it doesn't exist
  // 直接在映射内构造日志并绑定区域与对象类服务。
  auto insert = md_logs.emplace(std::piecewise_construct,
                                std::forward_as_tuple(period),
                                std::forward_as_tuple(cct, svc.zone, svc.cls, period));
  // 键已存在时返回原实例的地址，所有权仍在服务端。
  return &insert.first->second;
}

// 将变更载荷送往启动时选定的当前周期日志。
int RGWSI_MDLog::add_entry(const DoutPrefixProvider *dpp, const string& hash_key, const string& section, const string& key, bufferlist& bl, optional_yield y)
{
  // 需要先由启动流程绑定当前日志。
  ceph_assert(current_log); // must have called init()
  // 区域无需记账时下层直接返回零，否则先标记分片有变更再追加时间日志。
  return current_log->add_entry(dpp, hash_key, section, key, bl, y);
}

// 为已完成的元数据操作构造包含可选版本信息的日志。
int RGWSI_MDLog::complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                                const std::string& section, const std::string& key,
                                const RGWObjVersionTracker* objv)
{
  RGWMetadataLogData entry;
  // 提供跟踪器时记录读写两端版本，缺省时保留默认值。
  if (objv) {
    entry.read_version = objv->read_version;
    entry.write_version = objv->write_version;
  }
  // 状态描述元数据操作完成，不代表远端已经重放。
  entry.status = MDLOG_STATUS_COMPLETE;

  bufferlist bl;
  // 将状态和版本一起编码为日志载荷。
  encode(entry, bl);

  // 用分区名和条目键组合散列输入，使同一元数据键稳定选片。
  const std::string hash_key = fmt::format("{}:{}", section, key);
  // 保留原分区和键供读取端识别，向上返回追加结果。
  return add_entry(dpp, hash_key, section, key, bl, y);
}

// 查询指定散列键在当前周期对应的日志分片。
int RGWSI_MDLog::get_shard_id(const string& hash_key, int *shard_id)
{
  // 启动前尚无可用于选片的日志实例。
  ceph_assert(current_log); // must have called init()
  // 复用日志写入路径的分片算法，避免查询与写入落到不同片。
  return current_log->get_shard_id(hash_key, shard_id);
}

// 按标识加载周期配置，是否接入内存链由上层决定。
int RGWSI_MDLog::pull_period(const DoutPrefixProvider *dpp, const std::string& period_id, RGWPeriod& period,
			     optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  // 委托拉取器完成本地查找和必要的远端补取。
  return period_puller->pull(dpp, period_id, period, y, cfgstore);
}

