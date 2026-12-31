// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/compat.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_coroutine.h"
#include "rgw_cr_rados.h"
#include "rgw_sync_counters.h"
#include "rgw_bucket.h"
#include "rgw_datalog_notify.h"
#include "rgw_cr_rest.h"
#include "rgw_rest_conn.h"
#include "rgw_rados.h"
#include "rgw_data_sync.h"

#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"
#include "services/svc_sys_obj.h"
#include "services/svc_cls.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/rgw/cls_rgw_client.h"

#include <boost/asio/yield.hpp>
#include <boost/container/flat_set.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 线程池持锁调用入队钩子，停机检查和队尾插入都在本次调用内完成。
bool RGWAsyncRadosProcessor::RGWWQ::_enqueue(RGWAsyncRadosRequest *req) {
  // 等待限流名额期间可能已开始停机，此时拒绝接管请求。
  if (processor->is_going_down()) {
    return false;
  }
  // 队列另持一个引用，协程提前清理也不会释放尚待执行的请求。
  req->get();
  // 从队尾加入，工作线程按入队次序取走，完成顺序仍可不同。
  processor->m_req_queue.push_back(req);
  dout(20) << "enqueued request req=" << hex << req << dec << dendl;
  _dump_queue();
  return true;
}

// 排空逻辑借此检查待取队列，已出队的工作由线程池另行跟踪。
bool RGWAsyncRadosProcessor::RGWWQ::_empty() {
  return processor->m_req_queue.empty();
}

// 工作线程在池锁内领取下一项，返回后才在锁外执行业务。
RGWAsyncRadosRequest *RGWAsyncRadosProcessor::RGWWQ::_dequeue() {
  // 没有待取请求时让线程池继续检查其他工作。
  if (processor->m_req_queue.empty())
    return NULL;
  // 先保存队首指针，再移除槽位，把队列引用交给执行方。
  RGWAsyncRadosRequest *req = processor->m_req_queue.front();
  processor->m_req_queue.pop_front();
  dout(20) << "dequeued request req=" << hex << req << dec << dendl;
  _dump_queue();
  return req;
}

// 在工作线程上执行阻塞调用，直到请求返回才归还限流名额。
void RGWAsyncRadosProcessor::RGWWQ::_process(RGWAsyncRadosRequest *req, ThreadPool::TPHandle& handle) {
  // 工作队列为下层调用提供日志上下文。
  processor->handle_request(this, req);
  // 正常返回和业务报错都消耗并归还一个名额。
  processor->req_throttle.put(1);
}

void RGWAsyncRadosProcessor::RGWWQ::_dump_queue() {
  if (!g_conf()->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    return;
  }
  deque<RGWAsyncRadosRequest *>::iterator iter;
  if (processor->m_req_queue.empty()) {
    dout(20) << "RGWWQ: empty" << dendl;
    return;
  }
  dout(20) << "RGWWQ:" << dendl;
  for (iter = processor->m_req_queue.begin(); iter != processor->m_req_queue.end(); ++iter) {
    dout(20) << "req: " << hex << *iter << dec << dendl;
  }
}

// 按指定并发数建池，排队和执行中的请求共用两倍线程数的限额。
RGWAsyncRadosProcessor::RGWAsyncRadosProcessor(CephContext *_cct, int num_threads)
  : cct(_cct), m_tp(cct, "RGWAsyncRadosProcessor::m_tp", "rados_async", num_threads),
    req_throttle(_cct, "rgw_async_rados_ops", num_threads * 2),
    req_wq(this,
	   ceph::make_timespan(g_conf()->rgw_op_thread_timeout),
	   ceph::make_timespan(g_conf()->rgw_op_thread_suicide_timeout),
	   &m_tp) {
}

// 队列已在构造时关联线程池，此时启动消费者。
void RGWAsyncRadosProcessor::start() {
  m_tp.start();
}

// 先挡住新请求，再等待已接收的工作退出。
void RGWAsyncRadosProcessor::stop() {
  // 原子标记供提交入口和持池锁的入队钩子分别检查。
  going_down = true;
  // 排空等待涵盖正在执行的请求，不能只看双端队列是否为空。
  m_tp.drain(&req_wq);
  // 停止工作线程后才可直接遍历队列。
  m_tp.stop();
  // 如仍有遗留项，只归还队列引用，不再执行其存储操作。
  for (auto iter = m_req_queue.begin(); iter != m_req_queue.end(); ++iter) {
    (*iter)->put();
  }
}

// 执行请求并释放从队首接手的引用。
void RGWAsyncRadosProcessor::handle_request(const DoutPrefixProvider *dpp, RGWAsyncRadosRequest *req) {
  // 请求内部先保存结果，再尝试通知仍在等待的协程。
  req->send_request(dpp);
  // 回调可能已让协程释放自身引用，此后不再访问请求。
  req->put();
}

// 协程先申请一个在途名额，再把阻塞工作交给线程池。
void RGWAsyncRadosProcessor::queue(RGWAsyncRadosRequest *req) {
  // 已知正在停机时无需等待名额，也不会取得队列引用。
  if (is_going_down()) {
    // 走同一完成通知路径，让等待方读到取消错误。
    req->complete_immediate(-ECANCELED);
    return;
  }
  // 名额用尽会阻塞提交者，返回后停机状态可能已经改变。
  req_throttle.get(1);
  // 此处未检查入队返回值，二次检查拒绝时不会走工作线程的归还路径。
  req_wq.queue(req);
}

// 在工作线程同步读取系统对象，解码及缺失处理留给调用协程。
int RGWAsyncGetSystemObj::_send_request(const DoutPrefixProvider *dpp)
{
  // 只需正文时传空指针，避免要求服务回填属性表。
  map<string, bufferlist> *pattrs = want_attrs ? &attrs : nullptr;

  // 用池和原始对象名取得系统对象服务的操作入口。
  auto sysobj = svc_sysobj->get_obj(obj);
  // 将版本跟踪和属性选项绑定到本次读取，正文保存在请求内。
  return sysobj.rop()
               .set_objv_tracker(&objv_tracker)
               .set_attrs(pattrs)
	       .set_raw_attrs(raw_attrs)
               .read(dpp, &bl, null_yield);
}

// 保存读取选项和对象副本，使排队期间不依赖临时对象。
RGWAsyncGetSystemObj::RGWAsyncGetSystemObj(const DoutPrefixProvider *_dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn, RGWSI_SysObj *_svc,
                       RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
                       bool want_attrs, bool raw_attrs)
  : RGWAsyncRadosRequest(caller, cn), dpp(_dpp), svc_sysobj(_svc),
    obj(_obj), want_attrs(want_attrs), raw_attrs(raw_attrs)
{
  // 有版本条件时复制到请求，调用者须在完成后取回更新的版本。
  if (_objv_tracker) {
    objv_tracker = *_objv_tracker;
  }
}

// 直接向目标池提交扩展属性读取，不读取对象正文。
int RGWSimpleRadosReadAttrsCR::send_request(const DoutPrefixProvider *dpp)
{
  // 先解析池和定位键，取得属性查询所需的上下文。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 解析失败直接返回，协程框架无需等待完成通知。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret="
			 << r << dendl;
    return r;
  }

  set_status() << "sending request";

  librados::ObjectReadOperation op;
  // 需要跟踪版本时将版本操作与属性读取合并提交。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_read(&op);
  }

  // 仅在要求原始属性且有接收方时直接写入调用方的表。
  if (raw_attrs && pattrs) {
    op.getxattrs(pattrs, nullptr);
  } else {
    // 其他情况暂存全部属性，过滤推迟到完成阶段。
    op.getxattrs(&unfiltered_attrs, nullptr);
  }

  // 先关联协程栈，再提交读取，以便完成事件能唤醒等待方。
  cn = stack->create_completion_notifier();
  return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op,
				      nullptr);
}

// 读取最终状态并按调用方要求筛选网关属性。
int RGWSimpleRadosReadAttrsCR::request_complete()
{
  int ret = cn->completion()->get_return_value();
  set_status() << "request complete; ret=" << ret;
  // 过滤分支只检查输出选项，即使填了结果也须先核对返回码。
  if (!raw_attrs && pattrs) {
    rgw_filter_attrset(unfiltered_attrs, RGW_ATTR_PREFIX, pattrs);
  }
  return ret;
}

// 经系统对象服务写入正文，供元数据日志等内部状态使用。
int RGWAsyncPutSystemObj::_send_request(const DoutPrefixProvider *dpp)
{
  // 以原始对象定位写入目标，此处没有用户桶索引操作。
  auto sysobj = svc->get_obj(obj);
  // 将版本和独占创建条件交给系统对象服务，工作线程等待写入返回。
  return sysobj.wop()
               .set_objv_tracker(&objv_tracker)
               .set_exclusive(exclusive)
               .write_data(dpp, bl, null_yield);
}

// 接收待写缓冲区的所有权，避免异步执行时再访问调用方的数据变量。
RGWAsyncPutSystemObj::RGWAsyncPutSystemObj(const DoutPrefixProvider *_dpp, 
                     RGWCoroutine *caller, 
                     RGWAioCompletionNotifier *cn,
                     RGWSI_SysObj *_svc,
                     RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
                     bool _exclusive, bufferlist _bl)
  : RGWAsyncRadosRequest(caller, cn), dpp(_dpp), svc(_svc),
    obj(_obj), exclusive(_exclusive), bl(std::move(_bl))
{
  // 有跟踪器才沿用上次读写的版本条件。
  if (_objv_tracker) {
    objv_tracker = *_objv_tracker;
  }
}

// 只把属性集合交给系统对象服务，不提交正文替换。
int RGWAsyncPutSystemObjAttrs::_send_request(const DoutPrefixProvider *dpp)
{
  // 获取与属性目标对应的系统对象句柄。
  auto sysobj = svc->get_obj(obj);
  // 将版本、独占选项和属性交给服务的属性写接口。
  return sysobj.wop()
               .set_objv_tracker(&objv_tracker)
               .set_exclusive(exclusive)
               .set_attrs(attrs)
               .write_attrs(dpp, null_yield);
}

// 移入属性表，供工作线程在协程挂起期间使用。
RGWAsyncPutSystemObjAttrs::RGWAsyncPutSystemObjAttrs(const DoutPrefixProvider *_dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn,
                     RGWSI_SysObj *_svc,
                     RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
                     map<string, bufferlist> _attrs, bool exclusive)
  : RGWAsyncRadosRequest(caller, cn), dpp(_dpp), svc(_svc),
    obj(_obj), attrs(std::move(_attrs)), exclusive(exclusive)
{
  // 保留调用方给出的版本快照，不直接改动外部跟踪器。
  if (_objv_tracker) {
    objv_tracker = *_objv_tracker;
  }
}


// 以条数设定批量窗口，初始没有待交付的键。
RGWOmapAppend::RGWOmapAppend(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store, const rgw_raw_obj& _obj,
                             uint64_t _window_size)
                      : RGWConsumerCR<string>(_store->ctx()), async_rados(_async_rados),
                        store(_store), obj(_obj), going_down(false), num_pending_entries(0), window_size(_window_size), total_entries(0)
{
}

// 复制本批键值，允许追加协程在创建子协程后清空原表。
RGWRadosSetOmapKeysCR::RGWRadosSetOmapKeysCR(rgw::sal::RadosStore* _store,
                      const rgw_raw_obj& _obj,
                      map<string, bufferlist>& _entries) : RGWSimpleCoroutine(_store->ctx()),
                                                store(_store),
                                                entries(_entries),
                                                obj(_obj), cn(NULL)
{
  stringstream& s = set_description();
  s << "set omap keys dest=" << obj << " keys=[" << s.str() << "]";
  for (auto i = entries.begin(); i != entries.end(); ++i) {
    if (i != entries.begin()) {
      s << ", ";
    }
    s << i->first;
  }
  s << "]";
}

// 把本批键值合入单个对象的 OMAP。
int RGWRadosSetOmapKeysCR::send_request(const DoutPrefixProvider *dpp)
{
  // 解析保存这批键的对象和池上下文。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 打开失败时直接结束，避免在无效上下文上提交。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "sending request";

  librados::ObjectWriteOperation op;
  // 同名键的值会被本批覆盖，未列出的键保留。
  op.omap_set(entries);

  // 将写完成事件绑定到发起批处理的协程栈。
  cn = stack->create_completion_notifier();
  // 返回提交状态，批次结果要等完成通知。
  return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
}

// 将整批 OMAP 写入结果交回追加协程。
int RGWRadosSetOmapKeysCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 保存本页的起点、条数上限和共享输出区。
RGWRadosGetOmapKeysCR::RGWRadosGetOmapKeysCR(rgw::sal::RadosStore* _store,
                      const rgw_raw_obj& _obj,
                      const string& _marker,
                      int _max_entries,
                      ResultPtr _result)
  : RGWSimpleCoroutine(_store->ctx()), store(_store), obj(_obj),
    marker(_marker), max_entries(_max_entries),
    result(std::move(_result))
{
  // 回调要写入键集合和续页标志，调用方必须预先分配结果。
  ceph_assert(result); // must be allocated
  set_description() << "get omap keys dest=" << obj << " marker=" << marker;
}

// 异步列出游标之后的一页键，不取对应值。
int RGWRadosGetOmapKeysCR::send_request(const DoutPrefixProvider *dpp) {
  // 把已解析的引用也保存在共享结果内。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &result->ref);
  // 定位失败时没有可供续读的页面。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "send request";

  librados::ObjectReadOperation op;
  // 游标本身不重复返回，是否还有下一页由服务端回填。
  op.omap_get_keys2(marker, max_entries, &result->entries, &result->more, nullptr);

  // 通知器持有结果，避免等待协程提前退出后输出区失效。
  cn = stack->create_completion_notifier(result);
  // 提交后需等完成事件才能使用键集合。
  return result->ref.ioctx.aio_operate(result->ref.obj.oid, cn->completion(), &op, NULL);
}

// 返回列键操作的最终状态，分页标志另存于结果中。
int RGWRadosGetOmapKeysCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 固定本页键值查询的边界并接管共享结果指针。
RGWRadosGetOmapValsCR::RGWRadosGetOmapValsCR(rgw::sal::RadosStore* _store,
                      const rgw_raw_obj& _obj,
                      const string& _marker,
                      int _max_entries,
                      ResultPtr _result)
  : RGWSimpleCoroutine(_store->ctx()), store(_store), obj(_obj),
    marker(_marker), max_entries(_max_entries),
    result(std::move(_result))
{
  // 异步读取会直接写入结果成员，空指针不符合接口约定。
  ceph_assert(result); // must be allocated
  set_description() << "get omap keys dest=" << obj << " marker=" << marker;
}

// 在目标对象上发起一页键值读取。
int RGWRadosGetOmapValsCR::send_request(const DoutPrefixProvider *dpp) {
  // 将池上下文与异步回填的键值表放在同一结果内。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &result->ref);
  // 找不到目标引用时直接报告错误。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "send request";

  librados::ObjectReadOperation op;
  // 从指定键之后读取至多指定条数，同时取得续页标志。
  op.omap_get_vals2(marker, max_entries, &result->entries, &result->more, nullptr);

  // 让完成通知器延长输出映射的生命期。
  cn = stack->create_completion_notifier(result);
  // 提交返回后由协程框架等待实际读结果。
  return result->ref.ioctx.aio_operate(result->ref.obj.oid, cn->completion(), &op, NULL);
}

// 把读页错误交给上层，避免把失败当成空页。
int RGWRadosGetOmapValsCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 复制待删除键集合，异步执行不再借用来源容器。
RGWRadosRemoveOmapKeysCR::RGWRadosRemoveOmapKeysCR(rgw::sal::RadosStore* _store,
                      const rgw_raw_obj& _obj,
                      const set<string>& _keys) : RGWSimpleCoroutine(_store->ctx()),
                                                store(_store),
                                                keys(_keys),
                                                obj(_obj), cn(NULL)
{
  set_description() << "remove omap keys dest=" << obj << " keys=" << keys;
}

// 仅删除指定 OMAP 键，保留承载它们的对象。
int RGWRadosRemoveOmapKeysCR::send_request(const DoutPrefixProvider *dpp) {
  // 由原始对象取得删除操作所需的池上下文。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 定位失败时无需注册完成通知。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "send request";

  librados::ObjectWriteOperation op;
  // 把整组删除放进同一次对象写操作。
  op.omap_rm_keys(keys);

  // 创建能将完成事件送回当前栈的通知器。
  cn = stack->create_completion_notifier();
  // 此处只报告请求能否提交。
  return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
}

// 从完成对象取出实际删键结果。
int RGWRadosRemoveOmapKeysCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 保存原始对象地址与可选版本约束，延迟到发送时打开池。
RGWRadosRemoveCR::RGWRadosRemoveCR(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                                   RGWObjVersionTracker* objv_tracker)
  : RGWSimpleCoroutine(store->ctx()),
    store(store), obj(obj), objv_tracker(objv_tracker)
{
  set_description() << "remove dest=" << obj;
}

// 删除整个原始对象，此路径不维护用户桶的名字索引。
int RGWRadosRemoveCR::send_request(const DoutPrefixProvider *dpp)
{
  // 从驱动取得集群连接句柄。
  auto rados = store->getRados()->get_rados_handle();
  // 为原始对象指定的池初始化操作上下文。
  int r = rgw_init_ioctx(dpp, rados, obj.pool, ioctx);
  // 打不开池时保留底层错误，不继续按对象名删除。
  if (r < 0) {
    lderr(cct) << "ERROR: failed to open pool (" << obj.pool.name << ") ret=" << r << dendl;
    return r;
  }
  // 沿用原始对象的定位键，确保请求路由到对应位置。
  ioctx.locator_set_key(obj.loc);

  set_status() << "send request";

  librados::ObjectWriteOperation op;
  // 有跟踪器时让版本检查和移除在同一操作内执行。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }
  // 版本条件不通过时不会执行后面的删除。
  op.remove();

  // 将异步删除关联到当前协程的完成事件。
  cn = stack->create_completion_notifier();
  return ioctx.aio_operate(obj.oid, cn->completion(), &op);
}

// 把对象缺失或版本冲突等错误原样返回。
int RGWRadosRemoveCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 接管已打开的池上下文，并复制可能短命的对象名视图。
RGWRadosRemoveOidCR::RGWRadosRemoveOidCR(rgw::sal::RadosStore* store,
					 librados::IoCtx&& ioctx,
					 std::string_view oid,
					 RGWObjVersionTracker* objv_tracker)
  : RGWSimpleCoroutine(store->ctx()), ioctx(std::move(ioctx)),
    oid(std::string(oid)), objv_tracker(objv_tracker)
{
  set_description() << "remove dest=" << oid;
}

// 从已定位的对象引用中一并取走上下文和对象名。
RGWRadosRemoveOidCR::RGWRadosRemoveOidCR(rgw::sal::RadosStore* store,
					 rgw_rados_ref obj,
					 RGWObjVersionTracker* objv_tracker)
  : RGWSimpleCoroutine(store->ctx()),
    ioctx(std::move(obj.ioctx)),
    oid(std::move(obj.obj.oid)),
    objv_tracker(objv_tracker)
{
  set_description() << "remove dest=" << oid;
}

// 使用调用者已有的路由信息提交整对象删除。
int RGWRadosRemoveOidCR::send_request(const DoutPrefixProvider *dpp)
{
  librados::ObjectWriteOperation op;
  // 按需把版本条件放在删除之前，防止误删已更新的对象。
  if (objv_tracker) {
    objv_tracker->prepare_op_for_write(&op);
  }
  // 只删除当前上下文内指定的对象。
  op.remove();

  // 注册完成事件后直接向已有池上下文提交。
  cn = stack->create_completion_notifier();
  return ioctx.aio_operate(oid, cn->completion(), &op);
}

// 读取删除的实际结果，交给上层决定如何对待缺失。
int RGWRadosRemoveOidCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 固定锁所在对象、锁名、持有凭据和以秒计的租期。
RGWSimpleRadosLockCR::RGWSimpleRadosLockCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
  const rgw_raw_obj& _obj,
  const string& _lock_name,
  const string& _cookie,
                      uint32_t _duration) : RGWSimpleCoroutine(_store->ctx()),
			     async_rados(_async_rados),
			     store(_store),
			     lock_name(_lock_name),
			     cookie(_cookie),
           duration(_duration),
			     obj(_obj)
{
  set_description() << "rados lock dest=" << obj << " lock=" << lock_name << " cookie=" << cookie << " duration=" << duration;
}

// 此路径直接使用异步操作，清理协程不等于释放远端锁。
void RGWSimpleRadosLockCR::request_cleanup()
{
}

// 通过对象类申请排他锁，同一持有者可沿用凭据续租。
int RGWSimpleRadosLockCR::send_request(const DoutPrefixProvider *dpp)
{
  // 先定位承载这把锁的原始对象。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 定位失败时还没有向对象类申请租约。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "sending request";

  // 同一对象上的不同锁名各自标识一把锁。
  rados::cls::lock::Lock l(lock_name);
  // 租期参数是整秒，纳秒部分置零。
  utime_t dur(duration, 0);
  l.set_duration(dur);
  // 续租和解锁必须携带相同的持有凭据。
  l.set_cookie(cookie);
  // 允许首次获取和已有持有者续期共用此操作。
  l.set_may_renew(true);

  librados::ObjectWriteOperation op;
  // 将排他请求编码到对象写操作，由存储端裁决竞争。
  l.lock_exclusive(&op);

  // 先绑定通知器，再提交给承载锁的对象。
  cn = stack->create_completion_notifier();
  return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
}

// 获取或续租是否成功取决于完成值。
int RGWSimpleRadosLockCR::request_complete()
{
  int r = cn->completion()->get_return_value();
  set_status() << "request complete; ret=" << r;
  return r;
}

// 记录与加锁时一致的对象、锁名和凭据。
RGWSimpleRadosUnlockCR::RGWSimpleRadosUnlockCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                      const rgw_raw_obj& _obj,
                      const string& _lock_name,
                      const string& _cookie) : RGWSimpleCoroutine(_store->ctx()),
                                                async_rados(_async_rados),
                                                store(_store),
                                                lock_name(_lock_name),
                                                cookie(_cookie),
                                                obj(_obj)
{
  set_description() << "rados unlock dest=" << obj << " lock=" << lock_name << " cookie=" << cookie;
}

// 解锁走直接异步调用，没有工作队列请求需要解绑。
void RGWSimpleRadosUnlockCR::request_cleanup()
{
}

// 按持有者凭据请求释放指定对象上的锁。
int RGWSimpleRadosUnlockCR::send_request(const DoutPrefixProvider *dpp)
{
  // 重新解析锁对象的池和定位信息。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 打开失败时远端尚未收到解锁请求。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "sending request";

  // 锁名定位租约，凭据用于匹配持有者。
  rados::cls::lock::Lock l(lock_name);
  l.set_cookie(cookie);

  librados::ObjectWriteOperation op;
  // 将释放动作编码到对象类调用中。
  l.unlock(&op);

  // 通过协程栈接收解锁完成事件。
  cn = stack->create_completion_notifier();
  return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
}

// 将存储端的解锁状态交还租约协程。
int RGWSimpleRadosUnlockCR::request_complete()
{
  int r = cn->completion()->get_return_value();
  set_status() << "request complete; ret=" << r;
  return r;
}

// 消费分片键并按不同键的数量凑批，等待每次写入返回。
int RGWOmapAppend::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    // 每轮先检查生产者是否已结束，再决定是否等待输入。
    for (;;) {
      // 退出条件只看消费队列和结束标志，不检查去重表内是否还有键。
      if (!has_product() && going_down) {
        set_status() << "going down";
        break;
      }
      set_status() << "waiting for product";
      // 没有可消费项时挂起，接收新批次或结束请求会唤醒协程。
      yield wait_for_product();
      yield {
        string entry;
        // 依次取走队首键，剩余输入留给下一轮。
        while (consume(&entry)) {
          set_status() << "adding entry: " << entry;
          // 空值只占一个键位，同批重复键在映射中合并。
          entries[entry] = bufferlist();
          // 达到不同键的上限就停止取键。
          if (entries.size() >= window_size) {
            break;
          }
        }
        // 已进入收尾时这一批即使不足窗口也提交。
        if (entries.size() >= window_size || going_down) {
          set_status() << "flushing to omap";
          // 子协程复制当前映射并负责异步写入。
          call(new RGWRadosSetOmapKeysCR(store, obj, entries));
          // 副本已交出，可清空本地批次，尚不能据此认定写入成功。
          entries.clear();
        }
      }
      // 子协程返回错误时停止消费，这里不重放已清空的批次。
      if (get_ret_status() < 0) {
        ldout(cct, 0) << "ERROR: failed to store entries in omap" << dendl;
        return set_state(RGWCoroutine_Error);
      }
    }
    /* done with coroutine */
    // 退出消费循环后通知父协程本分片已结束。
    return set_state(RGWCoroutine_Done);
  }
  return 0;
}

// 把暂存链表拼接到消费队列并唤醒消费者。
void RGWOmapAppend::flush_pending() {
  receive(pending_entries);
  // 只重置尚未移交的条数，累计接收量保持不变。
  num_pending_entries = 0;
}

// 接受一个待追加键，返回值只说明消费者能否接收。
bool RGWOmapAppend::append(const string& s) {
  // 消费协程已结束时拒绝继续积压输入。
  if (is_done()) {
    return false;
  }
  // 每次接受都计数，包括之后会合并的重复键。
  ++total_entries;
  // 暂存在生产端，凑够窗口再唤醒消费者。
  pending_entries.push_back(s);
  // 生产端按输入次数触发移交，和消费端的去重计数可能不同。
  if (++num_pending_entries >= (int)window_size) {
    flush_pending();
  }
  return true;
}

// 请求结束并移交尾批，调用者仍需等待子协程退出。
bool RGWOmapAppend::finish() {
  // 让消费者下次处理时允许提交不足一批的键。
  going_down = true;
  // 把尚未达到窗口的输入也送入消费队列。
  flush_pending();
  // 即使没有新键也要让睡眠中的消费者检查结束条件。
  set_sleeping(false);
  // 返回时只检查协程是否尚未结束。
  return (!is_done());
}

// 根据是否给出实例标识选择精确读取或从桶名解析。
int RGWAsyncGetBucketInstanceInfo::_send_request(const DoutPrefixProvider *dpp)
{
  int r;
  // 已指定实例时避免经桶入口转到另一个实例。
  if (!bucket.bucket_id.empty()) {
    // 直接读取该实例的桶信息和属性。
    r = store->getRados()->get_bucket_instance_info(bucket, bucket_info, nullptr, &attrs, null_yield, dpp);
  } else {
    // 仅有桶名时由桶控制器解析当前实例并带回属性。
    r = store->ctl()->bucket->read_bucket_info(bucket, &bucket_info, null_yield, dpp,
                                               RGWBucketCtl::BucketInstance::GetParams().set_attrs(&attrs));
  }
  // 任一路径失败都保留原错误，输出不能作为成功快照使用。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get bucket instance info for "
        << bucket << dendl;
    return r;
  }

  return 0;
}

// TODO: add vector bucket support
// 写入桶实例元数据，独占标志和修改时间随请求传入。
int RGWAsyncPutBucketInstanceInfo::_send_request(const DoutPrefixProvider *dpp)
{
  // 将实例信息与属性一并交给驱动，并提供桶控制器。
  auto r = store->getRados()->put_bucket_instance_info(bucket_info, exclusive,
						       mtime, attrs, dpp, null_yield, store->ctl()->bucket);
  // 写入失败由等待协程处理，当前请求不改为覆盖写。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to put bucket instance info for "
		      << bucket_info.bucket << dendl;
    return r;
  }

  return 0;
}

// 通过桶控制器移除指定实例的元数据。
int RGWAsyncRemoveBucketInstanceInfo::_send_request(const DoutPrefixProvider *dpp)
{
  // 同时传入桶标识和实例信息，此处没有遍历桶内对象。
  auto r = store->ctl()->bucket->remove_bucket_instance_info(bucket, bucket_info,
						       null_yield, dpp);
  // 删除失败时将底层错误交回发起方。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to remove bucket instance info for "
		      << bucket_info.bucket << dendl;
    return r;
  }
  return 0;
}

// 固定索引布局代次和分片号，提取分片内部使用的日志游标。
RGWRadosBILogTrimCR::RGWRadosBILogTrimCR(
  const DoutPrefixProvider *dpp,
  rgw::sal::RadosStore* store,
  const RGWBucketInfo& bucket_info,
  int shard_id,
  const rgw::bucket_index_layout_generation& generation,
  const std::string& start_marker,
  const std::string& end_marker)
  : RGWSimpleCoroutine(store->ctx()), bucket_info(bucket_info),
    shard_id(shard_id), generation(generation), bs(store->getRados()),
    start_marker(BucketIndexShardsManager::get_shard_marker(start_marker)),
    end_marker(BucketIndexShardsManager::get_shard_marker(end_marker))
{
}

// 裁剪指定分片的桶索引变更日志，保留对象名对应的索引项。
int RGWRadosBILogTrimCR::send_request(const DoutPrefixProvider *dpp)
{
  // 按给定代次打开分片，避免重分片后误用当前布局。
  int r = bs.init(dpp, bucket_info, generation, shard_id, null_yield);
  // 分片初始化失败时尚未发送裁剪命令。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: bucket shard init failed ret=" << r << dendl;
    return r;
  }

  bufferlist in;
  cls_rgw_bi_log_trim_op call;
  // 移入起止游标，服务端从起点之后删到指定终点为止。
  call.start_marker = std::move(start_marker);
  call.end_marker = std::move(end_marker);
  // 将范围编码为桶索引对象类的输入。
  encode(call, in);

  librados::ObjectWriteOperation op;
  // 要求分片已存在，防止清理操作重新创建旧分片。
  op.assert_exists();
  // 只调用日志裁剪方法，删除整个旧分片另有路径。
  op.exec(cls::rgw::method::bi_log_trim, in);

  // 把本分片的完成事件注册到协程栈。
  cn = stack->create_completion_notifier();
  // 在刚定位的桶索引对象上异步执行。
  return bs.bucket_obj.aio_operate(cn->completion(), &op);
}

// 原样回传裁剪结果，包括范围内无记录时的错误码。
int RGWRadosBILogTrimCR::request_complete()
{
  int r = cn->completion()->get_return_value();
  set_status() << "request complete; ret=" << r;
  return r;
}

// 同步操作返回成功后尝试发布事件，通知失败不会回滚对象。
void send_sync_notification(const DoutPrefixProvider* dpp,
                            rgw::sal::RadosStore* store,
                            rgw::sal::Bucket* bucket,
                            rgw::sal::Object* obj,
                            const rgw::sal::Attrs& attrs,
                            uint64_t obj_size,
                            const rgw::notify::EventTypeList& event_types) {
  // send notification that object was successfully synced
  // 后台同步没有前端请求，使用固定的用户和请求标识。
  std::string user_id = "rgw sync";
  std::string req_id = "0";

  RGWObjTags obj_tags;
  // 从本次对象属性提取供通知规则匹配的标签。
  auto iter = attrs.find(RGW_ATTR_TAGS);
  // 未带标签时沿用空集合。
  if (iter != attrs.end()) {
    try {
      auto it = iter->second.cbegin();
      // 按网关保存的二进制格式解码。
      obj_tags.decode(it);
    // 标签损坏只记日志，仍会尝试预留通知。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << "ERROR: " << __func__
                        << ": caught buffer::error couldn't decode TagSet "
                        << dendl;
    }
  }
  // bucket attrs are required for notification and since its not loaded,
  // reload the bucket
  // 重新加载桶以取得匹配事件所需的桶属性。
  int r = bucket->load_bucket(dpp, null_yield);
  // 加载失败仅放弃本次通知。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to load bucket attrs for bucket:"
                      << bucket->get_name() << " with error ret= " << r
                      << " . Not sending notification" << dendl;
    return;
  }
  // 用目标桶、对象和租户构造此次发布的预留上下文。
  rgw::notify::reservation_t notify_res(dpp, store, obj, nullptr, bucket,
                                        user_id, bucket->get_tenant(), req_id,
                                        null_yield);
  // 按事件类型及对象标签匹配规则并预留发布资源。
  int ret = rgw::notify::publish_reserve(dpp, *store->svc()->site, event_types,
                                         notify_res, &obj_tags);
  // 预留失败不进入提交阶段，原同步结果保持不变。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: reserving notification failed, with error: "
                      << ret << dendl;
  } else {
    std::string etag;
    // 事件优先携带已有的实体标签，缺失时保留空字符串。
    const auto iter = attrs.find(RGW_ATTR_ETAG);
    // 找到实体标签才从二进制属性取出字符串。
    if (iter != attrs.end()) {
      etag = iter->second.to_str();
    }
    // 用对象字节数、当前时间和版本实例提交预留事件。
    ret =
        rgw::notify::publish_commit(obj, obj_size, ceph::real_clock::now(),
                                    etag, obj->get_instance(), notify_res, dpp);
    // 提交失败只记录错误，不向复制请求返回新的错误码。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: publishing notification failed, with error: "
                        << ret << dendl;
    }
  }
}

// 在后台拉取远端对象，由驱动完成目标对象写入和桶索引更新。
int RGWAsyncFetchRemoteObj::_send_request(const DoutPrefixProvider *dpp)
{
  // 为这次拉取单独缓存对象状态，供驱动在并发写冲突时重新检查。
  RGWObjectCtx obj_ctx(store);

  char buf[16];
  snprintf(buf, sizeof(buf), ".%lld", (long long)store->getRados()->instance_id());
  rgw::sal::Attrs attrs;

  // 按源桶和源版本键读取，目标键可以采用不同的实例表示。
  rgw_obj src_obj(src_bucket, key);

  // 用目标桶信息构造本地对象，未指定映射时沿用源键。
  rgw::sal::RadosBucket dest_bucket(store, dest_bucket_info);
  rgw::sal::RadosObject dest_obj(store, dest_key.value_or(key), &dest_bucket);

  rgw_obj stat_dest_obj;

  // 不跟随逻辑头时，比较目标端实际写入的键。
  if (!stat_follow_olh) {
    stat_dest_obj = dest_obj.get_obj();
  } else {
    // 跟随逻辑头时以源对象标识作为状态查询参数。
    stat_dest_obj = src_obj;
  }

  std::string etag;

  // 未赋值表示没有回填传输量，已赋值的零字节仍算一次传输。
  std::optional<uint64_t> bytes_transferred;
  // 工作线程同步等待驱动返回，协程通过请求通知恢复。
  const req_context rctx{dpp, null_yield, nullptr};
  // 驱动在写入对象头后异步提交桶索引更新，不能凭正文传完或拉取返回就断定名字已可列出。
  int r = store->getRados()->fetch_remote_obj(obj_ctx,
                       NULL, /* uid */
                       user_id ? &*user_id : nullptr, /* replication uid */
                       NULL, /* req_info */
                       source_zone,
                       dest_obj.get_obj(),
                       src_obj,
                       dest_bucket_info, /* dest */
                       nullptr, /* source */
                       dest_placement_rule,
                       nullptr, /* real_time* src_mtime, */
                       NULL, /* real_time* mtime, */
                       NULL, /* const real_time* mod_ptr, */
                       NULL, /* const real_time* unmod_ptr, */
                       false, /* high precision time */
                       NULL, /* const char *if_match, */
                       NULL, /* const char *if_nomatch, */
                       NULL, /* const char *dest_if_match, */
                       NULL, /* const char *dest_if_nomatch, */
                       RGWRados::ATTRSMOD_NONE,
                       copy_if_newer,
                       attrs,
                       RGWObjCategory::Main,
                       versioned_epoch,
                       real_time(), /* delete_at */
                       NULL, /* string *ptag, */
                       &etag, /* string *petag, */
                       NULL, /* void (*progress_cb)(off_t, void *), */
                       NULL, /* void *progress_data*); */
                       rctx,
                       filter.get(),
                       stat_follow_olh,
                       stat_dest_obj,
                       source_trace_entry,
                       &zones_trace,
                       &bytes_transferred,
                       keep_tags);

  // 失败时跳过创建事件，把原错误交还同步协程。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "store->fetch_remote_obj() returned r=" << r << dendl;
    if (counters) {
      counters->inc(sync_counters::l_fetch_err, 1);
    }
  } else {
      // r >= 0
      // 按可选值是否存在决定发事件，未修改路径可能只更新逻辑头。
      if (bytes_transferred) {
        // 用目标对象及拉取所得属性发布同步与复制两类创建事件。
        send_sync_notification(
            dpp, store, &dest_bucket, &dest_obj, attrs, *bytes_transferred,
            {rgw::notify::ObjectSyncedCreate, rgw::notify::ReplicationCreate});
      }

      if (counters) {
        if (bytes_transferred) {
          counters->inc(sync_counters::l_fetch, *bytes_transferred);
        } else {
          counters->inc(sync_counters::l_fetch_not_modified);
        }
      }
  }
  // 通知结果不覆盖驱动返回值。
  return r;
}

// 只查询远端对象状态，供同步规则判断是否需要进一步拉取。
int RGWAsyncStatRemoteObj::_send_request(const DoutPrefixProvider *dpp)
{
  // 本次探测独立使用对象上下文。
  RGWObjectCtx obj_ctx(store);

  char buf[16];
  snprintf(buf, sizeof(buf), ".%lld", (long long)store->getRados()->instance_id());


  // 将源桶、对象名和版本实例组合为查询目标。
  rgw_obj src_obj(src_bucket, key);

  // 请求高精度修改时间并直接回填调用方提供的大小、属性和响应头。
  int r = store->getRados()->stat_remote_obj(dpp,
                       obj_ctx,
                       nullptr, /* user_id */
                       nullptr, /* req_info */
                       source_zone,
                       src_obj,
                       nullptr, /* source */
                       pmtime, /* real_time* src_mtime, */
                       psize, /* uint64_t * */
                       nullptr, /* const real_time* mod_ptr, */
                       nullptr, /* const real_time* unmod_ptr, */
                       true, /* high precision time */
                       nullptr, /* const char *if_match, */
                       nullptr, /* const char *if_nomatch, */
                       pattrs,
                       pheaders,
                       nullptr,
                       nullptr, /* string *ptag, */
                       petag, null_yield); /* string *petag, */

  // 远端查询错误直接上交，不把失败当成空对象。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "store->stat_remote_obj() returned r=" << r << dendl;
  }
  return r;
}


// 重放远端删除或删除标记，先核实本地状态和复制权限。
int RGWAsyncRemoveObj::_send_request(const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 0) << __func__ << "(): deleting obj=" << obj << dendl;

  // 启用原子修改语义，使后续删除可结合已读状态检查竞争。
  obj->set_atomic(true);

  // 先加载目标状态，后续时间、标签和访问策略判断均依赖它。
  int ret = obj->load_obj_state(dpp, null_yield);
  // 状态获取失败时不继续执行删除。
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ << "(): load_obj_state() obj=" << obj << " returned ret=" << ret << dendl;
    return ret;
  }

  /* has there been any racing object write? */
  // 仅在带时间条件且目标严格更新时成功跳过，相等仍继续。
  if (del_if_older && (obj->get_mtime() > timestamp)) {
    ldpp_dout(dpp, 20) << __func__ << "(): skipping object removal obj=" << obj << " (obj mtime=" << obj->get_mtime() << ", request timestamp=" << timestamp << ")" << dendl;
    return 0;
  }

  RGWObjTags obj_tags;
  bufferlist bl_tag;
  // 若有对象标签，先还原供同步管道匹配的键值。
  if (obj->get_attr(RGW_ATTR_TAGS, bl_tag)) {
    auto bliter = bl_tag.cbegin();
    try {
      // 对象标签参与删除授权前的规则选择。
      obj_tags.decode(bliter);
    // 无法还原标签时不能按无标签对象继续匹配。
    } catch (buffer::error &err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": caught buffer::error couldn't decode TagSet " << dendl;
      return -EIO;
    }
  }

  rgw_sync_pipe_params params;
  // 用对象键和标签重新选取当前适用的同步参数。
  if (!sync_pipe.info.handler.find_obj_params(obj->get_key(),
                                              obj_tags.get_tags(),
                                              &params)) {
    // 没有匹配规则时报告前置条件失败，尚未调用删除。
    return -ERR_PRECONDITION_FAILED;
  }

  // 仅用户模式需要按复制用户校验目标桶权限。
  if (params.mode == rgw_sync_pipe_params::MODE_USER) {
    std::optional<RGWUserPermHandler> user_perms;
    RGWUserPermHandler::Bucket dest_bucket_perms;

    // 用户模式缺少身份时拒绝执行，避免降级为系统权限。
    if (!params.user.has_value()) {
      ldpp_dout(dpp, 20) << "ERROR: " << __func__ << ": user level sync but user param not set" << dendl;
      return -EPERM;
    }
    // 以规则指定的身份构造权限处理器。
    user_perms.emplace(dpp, store, dpp->get_cct(), *params.user);

    // 加载用户权限，初始化失败时保留底层错误。
    ret = user_perms->init();
    // 身份初始化失败即终止，不能跳过后续桶权限检查继续删除。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": failed to init user perms for uid=" << *params.user << " ret=" << ret << dendl;
      return ret;
    }

    // 结合目标桶信息和桶属性建立桶级权限上下文。
    ret = user_perms->init_bucket(sync_pipe.dest_bucket_info, sync_pipe.dest_bucket_attrs, &dest_bucket_perms);
    // 桶权限未就绪时不能继续判断复制删除权限。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": failed to init bucket perms for uid=" << *params.user << " bucket=" << bucket->get_key() << " ret=" << ret << dendl;
      return ret;
    }

    // 对当前对象键检查复制删除动作，拒绝时返回权限错误。
    if (!dest_bucket_perms.verify_bucket_permission(obj->get_key(), rgw::IAM::s3ReplicateDelete)) {
      ldpp_dout(dpp, 20) << "ERROR: " << __func__ << ": user does not have permission to delete object" << dendl;
      return -EPERM;
    }
  }

  /* decode policy */
  RGWAccessControlPolicy policy;
  bufferlist bl;
  // 存在访问控制属性时先读取其中的所有者信息。
  if (obj->get_attr(RGW_ATTR_ACL, bl)) {
    auto bliter = bl.cbegin();
    try {
      // 将持久化策略还原为访问控制对象。
      policy.decode(bliter);
    // 策略损坏直接终止，不带着未解析的策略执行删除。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
      return -EIO;
    }
  }

  // 从目标对象取得存储抽象层的删除操作，交由驱动维护版本和索引。
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();

  // 桶所有者取自目标桶，对象所有者字段稍后还会被请求参数覆盖。
  del_op->params.bucket_owner = bucket->get_info().owner;
  del_op->params.obj_owner = policy.get_owner();
  // 有时间条件时继续传给驱动，覆盖首次检查之后的竞争窗口。
  if (del_if_older) {
    del_op->params.unmod_since = timestamp;
  }
  // 需要版本语义时在桶现有状态上补入版本标志。
  if (versioned) {
    del_op->params.versioning_status = BUCKET_VERSIONED | bucket->get_info().versioning_status();
  }

  // 传递逻辑头代次和源删除标记实例，以便在目标端重放版本变化。
  del_op->params.olh_epoch = versioned_epoch;
  del_op->params.marker_version_id = marker_version_id;
  // 即使来源没有提供所有者，这两项也会用请求保存的字符串覆盖。
  del_op->params.obj_owner.id = rgw_user(owner);
  del_op->params.obj_owner.display_name = owner_display_name;
  // 沿用源事件时间并启用高精度比较。
  del_op->params.mtime = timestamp;
  del_op->params.high_precision_time = true;
  // 传递已经过的区域集合，供后续同步识别传播路径。
  del_op->params.zones_trace = &zones_trace;
  // 此处显式关闭空版本标识选项。
  del_op->params.null_verid = false;

  // 同步执行删除并启用操作日志，最终结果由存储驱动返回。
  ret = del_op->delete_obj(dpp, null_yield, true);
  // 删除失败不发送成功事件。
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ << "(): delete_obj() obj=" << obj << " returned ret=" << ret << dendl;
  } else {
    // 使用目标对象的属性和大小发布两类删除事件。
    send_sync_notification(
        dpp, store, bucket.get(), obj.get(), obj->get_attrs(),
        obj->get_size(),
        {rgw::notify::ObjectSyncedDelete, rgw::notify::ReplicationDelete});
  }
  return ret;
}

// 循环申请或续期排他租约，正常退出时显式解锁。
int RGWContinuousLeaseCR::operate(const DoutPrefixProvider *dpp)
{
  // 强制中止在恢复协程前检查，直接结束而不走下方解锁流程。
  if (aborted) {
    // 唤醒等待首次加锁结果的调用方，避免其一直休眠。
    caller->set_sleeping(false);
    return set_cr_done();
  }
  reenter(this) {
    // 以单调时钟记录首次尝试的起点，避免系统时间调整影响间隔。
    last_renew_try_time = ceph::coarse_mono_clock::now();
    // 正常停机在循环边界生效，已发出的锁请求仍需返回。
    while (!going_down) {
      // 单独记录此次加锁开始时间，跨挂起点计算耗时。
      current_time = ceph::coarse_mono_clock::now();
      // 复用对象、锁名和凭据，首次申请与后续续租共用同一子协程。
      yield call(new RGWSimpleRadosLockCR(async_rados, store, obj, lock_name, cookie, interval));
      if (latency) {
	      auto elapsed = ceph::coarse_mono_clock::now() - current_time;
	      latency->add_latency(elapsed);
	      if (counters) {
	        counters->tinc(sync_counters::l_lock, elapsed);
	      }
      }
      // 用此次返回时间检查两轮之间经过的总时间。
      current_time = ceph::coarse_mono_clock::now();
      // 超过按整秒计算的九成阈值只告警，不直接判定失锁。
      if (current_time - last_renew_try_time > interval_tolerance) {
        // renewal should happen between 50%-90% of interval
        ldout(store->ctx(), 1) << *this << ": WARNING: did not renew lock " << obj << ":" << lock_name << ": within 90\% of interval. " << 
          (current_time - last_renew_try_time) << " > " << interval_tolerance << dendl;
      }
      // 更新本地判断租期是否过长未刷新的时间基准。
      last_renew_try_time = current_time;

      // 先解除调用方睡眠，当前协程交回控制权后它才会继续。
      caller->set_sleeping(false); /* will only be relevant when we return, that's why we can do it early */
      // 首次获取或续期失败都要撤销本地持锁状态并返回错误。
      if (retcode < 0) {
        set_locked(false);
        ldout(store->ctx(), 20) << *this << ": couldn't lock " << obj << ":" << lock_name << ": retcode=" << retcode << dendl;
        return set_state(RGWCoroutine_Error, retcode);
      }
      ldout(store->ctx(), 20) << *this << ": successfully locked " << obj << ":" << lock_name << dendl;
      // 只有收到非负结果后才允许调用者按持锁状态继续。
      set_locked(true);
      // 等待半个租期的整秒数，再尝试续期。
      yield wait(utime_t(interval / 2, 0));
    }
    // 先停止对外报告持锁，再等待远端释放。
    set_locked(false); /* moot at this point anyway */
    current_time = ceph::coarse_mono_clock::now();
    // 用同一凭据解锁，避免释放其他持有者的租约。
    yield call(new RGWSimpleRadosUnlockCR(async_rados, store, obj, lock_name, cookie));
    if (latency) {
      auto elapsed = ceph::coarse_mono_clock::now() - current_time;
      latency->add_latency(elapsed);
      if (counters) {
        counters->tinc(sync_counters::l_lock, elapsed);
      }
    }
    // 此处进入完成态，没有像加锁失败那样转入错误态。
    return set_state(RGWCoroutine_Done);
  }
  return 0;
}

// 将单条日志复制进批量追加接口使用的容器。
RGWRadosTimelogAddCR::RGWRadosTimelogAddCR(const DoutPrefixProvider *_dpp, rgw::sal::RadosStore* _store, const string& _oid,
                      const cls::log::entry& entry) : RGWSimpleCoroutine(_store->ctx()),
                                                dpp(_dpp),
                                                store(_store),
                                                oid(_oid), cn(NULL)
{
  stringstream& s = set_description();
  s << "timelog add entry oid=" <<  oid << "entry={id=" << entry.id << ", section=" << entry.section << ", name=" << entry.name << "}";
  // 保留条目副本，避免提交时依赖调用者的临时参数。
  entries.push_back(entry);
}

// 通过对象类服务异步追加时间日志。
int RGWRadosTimelogAddCR::send_request(const DoutPrefixProvider *dpp)
{
  set_status() << "sending request";

  // 将服务的完成对象关联到当前协程栈。
  cn = stack->create_completion_notifier();
  // 将日志对象名和条目批次交给时间日志服务。
  return store->svc()->cls->timelog.add(dpp, oid, entries, cn->completion(), true, null_yield);
}

// 读取追加结果并交回写日志的协程。
int RGWRadosTimelogAddCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}

// 保存日志对象和按时间或游标指定的裁剪范围。
RGWRadosTimelogTrimCR::RGWRadosTimelogTrimCR(const DoutPrefixProvider *dpp,
                                             rgw::sal::RadosStore* store,
                                             const std::string& oid,
                                             const real_time& start_time,
                                             const real_time& end_time,
                                             const std::string& from_marker,
                                             const std::string& to_marker)
  : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store), oid(oid),
    start_time(start_time), end_time(end_time),
    from_marker(from_marker), to_marker(to_marker)
{
  set_description() << "timelog trim oid=" <<  oid
      << " start_time=" << start_time << " end_time=" << end_time
      << " from_marker=" << from_marker << " to_marker=" << to_marker;
}

// 以保存的边界异步请求时间日志裁剪。
int RGWRadosTimelogTrimCR::send_request(const DoutPrefixProvider *dpp)
{
  set_status() << "sending request";

  // 注册通知器，让服务完成后恢复当前协程。
  cn = stack->create_completion_notifier();
  // 同时传递两组边界，具体选择由时间日志服务解释。
  return store->svc()->cls->timelog.trim(dpp, oid, start_time, end_time, from_marker,
                                      to_marker, cn->completion(),
                                      null_yield);
}

// 保留存储端返回值，派生类还要区分范围已空的情形。
int RGWRadosTimelogTrimCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}


// 从日志起点裁剪至指定游标，时间参数均留为默认值。
RGWSyncLogTrimCR::RGWSyncLogTrimCR(const DoutPrefixProvider *dpp,
                                   rgw::sal::RadosStore* store, const std::string& oid,
                                   const std::string& to_marker,
                                   std::string *last_trim_marker)
  : RGWRadosTimelogTrimCR(dpp, store, oid, real_time{}, real_time{},
                          std::string{}, to_marker),
    cct(store->ctx()), last_trim_marker(last_trim_marker)
{
}

// 仅当服务报告该范围已无数据时确认裁剪进度。
int RGWSyncLogTrimCR::request_complete()
{
  // 先获取基础裁剪操作的实际完成值。
  int r = RGWRadosTimelogTrimCR::request_complete();
  // 普通成功和其他错误均原样返回，不在这里推进游标。
  if (r != -ENODATA) {
    return r;
  }
  // nothing left to trim, update last_trim_marker
  // 只向前记录真实游标，代表全部范围的哨兵不能成为持久进度。
  if (*last_trim_marker < to_marker && to_marker != max_marker) {
    *last_trim_marker = to_marker;
  }
  // 范围已空视为本次同步日志清理成功。
  return 0;
}


// 先映射到原始对象，再查询其状态，返回的是该对象的统计值。
int RGWAsyncStatObj::_send_request(const DoutPrefixProvider *dpp)
{
  rgw_raw_obj raw_obj;
  // 映射读取请求自身的桶放置规则，构造器未复制传入的桶信息。
  store->getRados()->obj_to_raw(bucket_info.placement_rule, obj, &raw_obj);
  // 按需回填字节数、修改时间、版本序号及跟踪器。
  return store->getRados()->raw_obj_stat(dpp, raw_obj, psize, pmtime, pepoch,
                             nullptr, nullptr, objv_tracker, null_yield);
}

// 协程保存桶信息和逻辑对象，输出位置由调用方提供。
RGWStatObjCR::RGWStatObjCR(const DoutPrefixProvider *dpp,
                           RGWAsyncRadosProcessor *async_rados, rgw::sal::RadosStore* store,
                           const RGWBucketInfo& _bucket_info, const rgw_obj& obj, uint64_t *psize,
                           real_time* pmtime, uint64_t *pepoch,
                           RGWObjVersionTracker *objv_tracker)
  : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store), async_rados(async_rados),
    bucket_info(_bucket_info), obj(obj), psize(psize), pmtime(pmtime), pepoch(pepoch),
    objv_tracker(objv_tracker)
{
}

// 完成或析构时撤下统计请求的通知并释放协程引用。
void RGWStatObjCR::request_cleanup()
{
  // 只有已创建且尚未清理的请求才需要结束。
  if (req) {
    req->finish();
    // 清空指针以便析构路径可再次进入。
    req = NULL;
  }
}

// 建立带完成通知的后台统计请求。
int RGWStatObjCR::send_request(const DoutPrefixProvider *dpp)
{
  // 将输出指针转交工作线程，调用者需保持其有效。
  req = new RGWAsyncStatObj(dpp, this, stack->create_completion_notifier(),
                            store, bucket_info, obj, psize, pmtime, pepoch, objv_tracker);
  // 入队后由完成通知驱动下一阶段。
  async_rados->queue(req);
  return 0;
}

// 调用方读取统计字段前应先检查工作线程的返回码。
int RGWStatObjCR::request_complete()
{
  return req->get_ret_status();
}

// 保存通知载荷及毫秒超时，响应缓冲区仍由调用方管理。
RGWRadosNotifyCR::RGWRadosNotifyCR(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                                   bufferlist& request, uint64_t timeout_ms,
                                   bufferlist *response)
  : RGWSimpleCoroutine(store->ctx()), store(store), obj(obj),
    request(request), timeout_ms(timeout_ms), response(response)
{
  set_description() << "notify dest=" << obj;
}

// 向监视该原始对象的客户端发送异步通知。
int RGWRadosNotifyCR::send_request(const DoutPrefixProvider *dpp)
{
  // 解析被监视对象的池和定位键。
  int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
  // 定位失败时没有通知发出。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret=" << r << dendl;
    return r;
  }

  set_status() << "sending request";

  // 将通知结束事件绑定到协程栈。
  cn = stack->create_completion_notifier();
  // 传入毫秒等待上限和接收应答数据的缓冲区。
  return ref.ioctx.aio_notify(ref.obj.oid, cn->completion(), request,
                              timeout_ms, response);
}

// 读取通知最终状态，超时等错误由调用者判断。
int RGWRadosNotifyCR::request_complete()
{
  int r = cn->completion()->get_return_value();

  set_status() << "request complete; ret=" << r;

  return r;
}


// 向对端发送数据日志分片变化提示，优先使用新版编码。
int RGWDataPostNotifyCR::operate(const DoutPrefixProvider* dpp)
{
  reenter(this) {
    using PostNotify2 = RGWPostRESTResourceCR<bc::flat_map<int, bc::flat_set<rgw_data_notify_entry>>, int>;
    yield {
      // 带上源区域和新版通知参数，方便对端按来源唤醒同步。
      rgw_http_param_pair pairs[] = { { "type", "data" },
                                      { "notify2", NULL },
                                      { "source-zone", source_zone },
                                      { NULL, NULL } };
      // 发送分片到变更集合的映射并等待管理接口应答。
      call(new PostNotify2(store->ctx(), conn, &http_manager, "/admin/log", pairs, shards, nullptr));
    }
    // 仅对端明确拒绝该方法时回退一次，其他错误不触发旧版重发。
    if (retcode == -ERR_METHOD_NOT_ALLOWED) {
      using PostNotify1 = RGWPostRESTResourceCR<rgw_data_notify_v1_encoder, int>;
      yield {
        rgw_http_param_pair pairs[] = { { "type", "data" },
                                        { "notify", NULL },
                                        { "source-zone", source_zone },
                                        { NULL, NULL } };
        // 将同一组分片变更转换成旧协议能识别的载荷。
        auto encoder = rgw_data_notify_v1_encoder{shards};
        // 改用旧版通知参数再次请求相同的日志接口。
        call(new PostNotify1(store->ctx(), conn, &http_manager, "/admin/log", pairs, encoder, nullptr));
      }
    }
    // 传播最后一次请求的失败状态。
    if (retcode < 0) {
      return set_cr_error(retcode);
    }
    // 对端已接受通知，这里不等待实际对象复制。
    return set_cr_done();
  }
  return 0;
}
  
// 接管待查区域列表，借用调用方预先分配的结果数组。
RGWStatRemoteBucketCR::RGWStatRemoteBucketCR(const DoutPrefixProvider *dpp,
				    rgw::sal::RadosStore* const store,
            const rgw_zone_id source_zone,
            const rgw_bucket& bucket,
            RGWHTTPManager* http,
            std::vector<rgw_zone_id> zids,
            std::vector<bucket_unordered_list_result>& peer_result)
      : RGWCoroutine(store->ctx()), dpp(dpp), store(store),
      source_zone(source_zone), bucket(bucket), http(http),
      zids(std::move(zids)), peer_result(peer_result) {}
  
// 并发探测各对端桶是否有版本条目，判空由上层完成。
int RGWStatRemoteBucketCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    yield {
      // 每个实际发出的子请求使用独立结果槽，发出后不能扩容。
      auto result = peer_result.begin();
      // 按给定区域顺序查找可用连接。
      for (auto& zid : zids) {
        // 从区域服务取得连接映射，按当前区域标识查找。
        auto& zone_conn_map = store->getRados()->svc.zone->get_zone_conn_map();
        auto ziter = zone_conn_map.find(zid);
        // 未找到连接时迭代器已指向末尾，此分支没有可用的连接条目。
        if (ziter == zone_conn_map.end()) {
          ldpp_dout(dpp, 0) << "WARNING: no connection to zone " << ziter->first << dendl;
          continue;
        }
        ldpp_dout(dpp, 20) << "query bucket from: " << ziter->first << dendl;
        // 复用区域服务管理的远端连接。
        RGWRESTConn *conn = ziter->second;

        // 请求包含版本的无序列表，只需一条记录就能证明非空。
        rgw_http_param_pair pairs[] = { { "versions" , NULL },
					{ "format" , "json" },
					{ "objs-container" , "true" },
          { "max-keys", "1" },
          { "allow-unordered", "true"},
          { "key-marker" , NULL },
					{ "version-id-marker" , NULL },
	                                { NULL, NULL } };
        // 按桶键构造远端资源路径。
        string p = string("/") + bucket.get_key(':', 0);
        // 并发启动读取，响应直接解码到当前槽位。
        spawn(new RGWReadRESTResourceCR<bucket_unordered_list_result>(store->ctx(), &*conn, &*http, p, pairs, &*result), false);
        // 仅为已发出的请求推进输出位置。
        ++result;
      }
    }

    // 等待全部子请求结束，不能把尚未填充的槽位当成空桶。
    while (num_spawned()) {
      // 挂起直到有子协程可以回收。
      yield wait_for_child();
      // 取出子请求返回码，区分请求失败和成功返回空列表。
      collect(&child_ret, nullptr);
      // 遇到错误先排空其他子请求，避免退出后仍写入借用的结果。
      if (child_ret < 0) {
        drain_all();
        return set_cr_error(child_ret);
      }
    }

    // 查询结束后由调用方逐页检查条目是否为空。
    return set_cr_done();
  }
  return 0;
}
