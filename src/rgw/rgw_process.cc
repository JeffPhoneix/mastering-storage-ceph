// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/errno.h"
#include "common/Throttle.h"
#include "common/WorkQueue.h"
#include "include/scope_guard.h"

#include <iomanip>  // for std::quoted
#include <string_view>
#include <utility>
#include "rgw_auth_registry.h"
#include "rgw_dmclock_scheduler.h"
#include "rgw_rest.h"
#include "rgw_frontend.h"
#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_loadgen.h"
#include "rgw_client_io.h"
#include "rgw_opa.h"
#include "rgw_perf_counters.h"
#include "rgw_lua.h"
#include "rgw_lua_request.h"
#include "rgw_tracer.h"
#include "rgw_ratelimit.h"
#include "rgw_bucket_logging.h"

#include "services/svc_zone_utils.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using rgw::dmclock::Scheduler;

void RGWProcess::RGWWQ::_dump_queue()
{
  if (!g_conf()->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    return;
  }
  deque<RGWRequest *>::iterator iter;
  if (process->m_req_queue.empty()) {
    dout(20) << "RGWWQ: empty" << dendl;
    return;
  }
  dout(20) << "RGWWQ:" << dendl;
  for (iter = process->m_req_queue.begin();
       iter != process->m_req_queue.end(); ++iter) {
    dout(20) << "req: " << hex << *iter << dec << dendl;
  }
} /* RGWProcess::RGWWQ::_dump_queue */

// 在认证前按操作类型申请调度，连同结果交回作用域结束时的完成回调。
auto schedule_request(Scheduler *scheduler, req_state *s, RGWOp *op)
{
  using rgw::dmclock::SchedulerCompleter;
  // 前端未提供调度器时直接放行，空回调析构时无需通知。
  if (!scheduler)
    return std::make_pair(0,SchedulerCompleter{});

  // 由操作选择调度类别，此时尚未取得认证身份。
  const auto client = op->dmclock_client();
  // 成本由具体操作估算，默认按一个单位计费。
  const auto cost = op->dmclock_cost();
  if (s->cct->_conf->subsys.should_gather(ceph_subsys_rgw, 10)) {
    ldpp_dout(op,10) << "scheduling with "
		     << s->cct->_conf.get_val<std::string>("rgw_scheduler_type")
		     << " client=" << static_cast<int>(client)
		     << " cost=" << cost << dendl;
  }
  // 将请求起始时间换算成浮点秒并使用默认调度参数，等待时可让出协程。
  return scheduler->schedule_request(client, {},
                                     req_state::Clock::to_double(s->time),
                                     cost,
                                     s->yield);
}

// 提交线程已持有线程池锁，入队与工作线程取队首互斥。
bool RGWProcess::RGWWQ::_enqueue(RGWRequest* req) {
  // 在尾部保留请求指针，交给随后取件的工作线程。
  process->m_req_queue.push_back(req);
  // 只统计尚未被取走的请求，执行中的请求另行计数。
  perfcounter->inc(l_rgw_qlen);
  dout(20) << "enqueued request req=" << hex << req << dec << dendl;
  _dump_queue();
  return true;
}

// 工作线程持池锁取出最早入队的请求。
RGWRequest* RGWProcess::RGWWQ::_dequeue() {
  // 空队列没有可交付的任务，也无需扣减等待计数。
  if (process->m_req_queue.empty())
    return NULL;
  // 先保存队首指针，再移除队列项，留下请求本身供锁外处理。
  RGWRequest *req = process->m_req_queue.front();
  process->m_req_queue.pop_front();
  dout(20) << "dequeued request req=" << hex << req << dec << dendl;
  _dump_queue();
  // 此时请求已脱离等待队列，尚未进入处理回调。
  perfcounter->inc(l_rgw_qlen, -1);
  return req;
}

// 线程池在调用前已经解锁，耗时的请求处理不会阻塞其他线程出入队。
void RGWProcess::RGWWQ::_process(RGWRequest *req, ThreadPool::TPHandle &) {
  // 从实际进入回调开始统计活跃请求。
  perfcounter->inc(l_rgw_qactive);
  // 派生处理器可能在返回前销毁请求，后面只访问进程和计数器。
  process->handle_request(this, req);
  // 归还提交时取得的一个名额，允许等待中的提交者继续排队。
  process->req_throttle.put(1);
  // 处理回调正常返回后结束本次活跃计数。
  perfcounter->inc(l_rgw_qactive, -1);
}
// 按账户、用户、桶逐级检查，返回真时上层统一按限流拒绝请求。
bool rate_limit(rgw::sal::Driver* driver, req_state* s) {
  // we dont want to limit health check or system or admin requests
  // 这里只按健康检查或系统请求标记豁免，不单独检查管理员身份。
  if ((s->op_type ==  RGW_OP_GET_HEALTH_CHECK) || s->system_request)
    return false;
  std::string userfind;
  // 分别保留四类默认配置的本地副本，单个请求的覆盖不会修改驱动配置。
  RGWRateLimitInfo global_user;
  RGWRateLimitInfo global_bucket;
  RGWRateLimitInfo account_ratelimit;
  RGWRateLimitInfo global_anon;
  // 桶与用户的指针始终指向本次请求的配置副本。
  RGWRateLimitInfo* bucket_ratelimit;
  RGWRateLimitInfo* user_ratelimit;
  // 从驱动一次取得桶、用户、账户及匿名用户的限额。
  driver->get_ratelimit(global_bucket, global_user, account_ratelimit, global_anon);
  // 先选用全局桶和用户配置，再按属性决定是否覆盖。
  bucket_ratelimit = &global_bucket;
  user_ratelimit = &global_user;
  // 使用完整用户标识，并加前缀与同表中的桶键区分。
  s->user->get_id().to_str(userfind);
  userfind = "u" + userfind;
  // 保留用户键，后续收发数据按同一个键扣减字节额度。
  s->ratelimit_user_name = userfind;
  // 桶键使用带前缀的桶标记，未定位到桶时保留空键。
  std::string bucketfind = !rgw::sal::Bucket::empty(s->bucket.get()) ? "b" + s->bucket->get_marker() : "";
  // 把本次选择的桶键传给后续数据传输路径。
  s->ratelimit_bucket_marker = bucketfind;
  // 限流器结合 HTTP 方法和查询参数判定操作类别。
  const char *method = s->info.method;

  // 账户归属取自认证身份，独立用户可以没有账户。
  const std::optional<RGWAccountInfo>& account = s->auth.identity->get_account();
  // 仅有关联账户时才按账户编号补读属性。
  if (account) {
    RGWAccountInfo account_info;
    rgw::sal::Attrs account_attrs;
    RGWObjVersionTracker tracker;
    // 随账户信息读取限流属性和版本，等待存储时沿用请求的协程上下文。
    int r = driver->load_account_by_id(s, s->yield, account->id, account_info,
                                account_attrs, tracker);
    // 读取失败即退出，非零错误码在布尔返回值中变成拒绝信号。
    if (r < 0) {
      ldpp_dout(s, 0) << "could not get account info for account=" << account->id << ": " << cpp_strerror(-r) << dendl;
      return -r;
    }
    // 临时配置默认禁用，账户没有限流属性时也会用它覆盖先前配置。
    RGWRateLimitInfo account_ratelimit_info;
    auto iter = account_attrs.find(RGW_ATTR_RATELIMIT);
    // 存在属性才按持久化格式解析账户限额。
    if (iter != account_attrs.end()) {
      try {
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        // 从属性缓冲区起点解码账户的开关和各项上限。
        decode(account_ratelimit_info, biter);
      } catch (buffer::error& err) {
        ldpp_dout(s, 0) << "ERROR: failed to decode rate limit" << dendl;
        // 解码错误也会转成真，调用方收不到原始 I/O 错误码。
        return -EIO;
      }
    }
    // 账户配置无条件替换驱动返回值，包括未启用的情况。
    account_ratelimit = account_ratelimit_info;
  }

  // 以角色身份类型识别需要补读用户属性的会话。
  bool is_sts_user = (s->auth.identity && s->auth.identity->get_identity_type() == TYPE_ROLE);
  if (is_sts_user) {
    ldpp_dout(s, 21) << "STS user detected: uid=" << std::quoted(s->user->get_id().to_str()) << dendl;
    // 在查找用户限额前尝试刷新角色会话对应的用户属性。
    auto op_ret = s->user->read_attrs(s, s->yield);
    // 补读失败仅记录警告，仍检查句柄上已有的属性。
    if (op_ret < 0) {
      ldpp_dout(s, 0) << "checking rate_limit: uid=" << std::quoted(s->user->get_id().to_str()) << " failed to read user attrs" << dendl;
    }
  }
  // 从当前用户属性查找专属限额，缺失时保留全局用户设置。
  auto iter = s->user->get_attrs().find(RGW_ATTR_RATELIMIT);
  if(iter != s->user->get_attrs().end()) {
    try {
      RGWRateLimitInfo user_ratelimit_temp;
      bufferlist& bl = iter->second;
      auto biter = bl.cbegin();
      // 先解码到临时对象，以便检查是否启用覆盖。
      decode(user_ratelimit_temp, biter);
      // override global rate limiting only if local rate limiting is enabled
      // 只有显式启用的用户配置才整份取代默认配置。
      if (user_ratelimit_temp.enabled)
        *user_ratelimit = user_ratelimit_temp;
    } catch (buffer::error& err) {
      ldpp_dout(s, 0) << "ERROR: failed to decode rate limit" << dendl;
      // 属性损坏时提前拒绝，不再尝试匿名或桶级规则。
      return -EIO;
    }
  } else {
    ldpp_dout(s, 21) << "checking rate_limit: uid=" << std::quoted(s->user->get_id().to_str()) << " does not have a rate limit attribute" << dendl;
  }
  // 匿名用户的专用配置若已启用，优先于刚选出的用户配置。
  if (s->user->get_id().id == RGW_USER_ANON_ID && global_anon.enabled) {
    *user_ratelimit = global_anon;
  }

  // Check account-level rate limiting
  // 三个值均为建议等待秒数，零既可能表示放行，也可能表示尚未检查。
  int64_t limit_account = 0;
  int64_t limit_bucket = 0;
  int64_t limit_user = 0;

  // 没有账户时保持零值，直接进入用户级检查。
  if (account) {
    // 用账户编号在活动限流表中检查本次操作，放行时可能扣除操作令牌。
    limit_account = s->ratelimit_data->should_rate_limit(method, account->id, s->time, &account_ratelimit, s->info.request_params);
  }

  // Only check user/bucket limits if account limit allows
  // 账户已拒绝时跳过用户扣费。
  if (!limit_account) {
    // 用同一个请求起始时间检查用户额度，避免各层采用不同时间点。
    limit_user = s->ratelimit_data->should_rate_limit(method, s->ratelimit_user_name, s->time, user_ratelimit, s->info.request_params);
  }

  // 有桶就解析桶配置，即使前面的检查已经拒绝请求。
  if(!rgw::sal::Bucket::empty(s->bucket.get()))
  {
    iter = s->bucket->get_attrs().find(RGW_ATTR_RATELIMIT);
    // 缺少桶属性时沿用驱动提供的桶级默认值。
    if(iter != s->bucket->get_attrs().end()) {
      try {
        RGWRateLimitInfo bucket_ratelimit_temp;
        bufferlist& bl = iter->second;
        auto biter = bl.cbegin();
        // 将桶属性解码到临时配置，保留原有默认值供回退。
        decode(bucket_ratelimit_temp, biter);
        // override global rate limiting only if local rate limiting is enabled
        // 桶级覆盖也要求显式启用。
        if (bucket_ratelimit_temp.enabled)
          *bucket_ratelimit = bucket_ratelimit_temp;
      } catch (buffer::error& err) {
        ldpp_dout(s, 0) << "ERROR: failed to decode rate limit" << dendl;
        // 这里直接退出，绕过下方对已扣操作令牌的补偿。
        return -EIO;
      }
    }
    // 仅当前两层都未拒绝时才向桶限流器申请令牌。
    if (!limit_user && !limit_account) {
      // 同一桶标记下的不同用户共享桶额度。
      limit_bucket = s->ratelimit_data->should_rate_limit(method, s->ratelimit_bucket_marker, s->time, bucket_ratelimit, s->info.request_params);
    }
  }

  // Token giveback logic: if a lower-level limit blocks, give back tokens to higher levels
  // 用户或桶拒绝时尝试退还账户令牌，但账户检查被跳过时等待值也为零。
  if (!limit_account && (limit_bucket || limit_user)) {
    // Give back account tokens
    // 这里直接取可选账户的编号，前面的零等待条件并不能保证账户存在。
    std::string account_key = account->id;
    // 用原方法、参数和配置定位应退回的操作类别。
    s->ratelimit_data->giveback_tokens(method, account_key, s->info.request_params, &account_ratelimit);
  }
  // 只有桶拒绝且用户检查通过时才退还用户令牌。
  if (!limit_account && !limit_user && limit_bucket) {
    // Give back user tokens
    // 按扣费时的用户键归还操作令牌。
    s->ratelimit_data->giveback_tokens(method, s->ratelimit_user_name, s->info.request_params, user_ratelimit);
  }

  // 将最终三层配置复制到请求状态，局部配置离开作用域后仍可访问。
  s->account_ratelimit = account_ratelimit;
  s->user_ratelimit = *user_ratelimit;
  s->bucket_ratelimit = *bucket_ratelimit;

  // 先取桶的等待秒数，有上层拒绝时优先采用账户、其次用户的值。
  int64_t delay = limit_bucket;
  if (limit_account) {
    delay = limit_account;
  } else if (limit_user) {
    delay = limit_user;
  }

  // 只有正等待时间才供错误回包生成 Retry-After 响应头。
  if (delay > 0) {
    s->ratelimit_retry_after = delay;
  }
  // 任一层返回非零等待时间即拒绝，本线程不在这里休眠重试。
  return (limit_account || limit_user || limit_bucket);
}

// 按请求阶段执行租户脚本，只把脚本明确返回的权限拒绝传给调用方。
static int execute_request_lua_script(RGWOp * const op,
                                      req_state * const s,
                                      const rgw::lua::context ctx,
                                      const std::string_view read_error,
                                      const std::string_view execute_error)
{
  // 按当前操作对象判断是否跳过脚本，重定向后对象可能已改变。
  const auto op_type = op->get_type();

  // 健康检查和批量删除在这个公共入口都跳过脚本。
  if (RGW_OP_GET_HEALTH_CHECK == op_type ||
      RGW_OP_DELETE_MULTI_OBJ == op_type) {
    return 0;
  }

  // 按桶租户和阶段查找脚本或字节码，读取时可让出协程。
  const auto [script, rc] = rgw::lua::read_script_or_bytecode(
    s, s->penv.lua.manager.get(), s->bucket_tenant, s->yield, ctx);

  // 没有配置该阶段的脚本时按成功继续。
  if (-ENOENT == rc) {
    return 0;
  }

  // 其他读取错误使用调用方提供的阶段说明记录，仍允许流程继续。
  if (rc < 0) {
    ldpp_dout(op, 5) << read_error << rc << dendl;
    return 0;
  }

  // 分开保存脚本的业务返回值和执行器自身的状态。
  int script_return_code = 0;
  // 把路由器、日志输出端、请求状态和当前操作交给脚本执行器。
  if (const auto execute_rc = rgw::lua::request::execute(
        s->penv.rest, s->penv.olog.get(), s, op, script, script_return_code);
      execute_rc < 0) {
    // 执行器报错只写警告，是否拒绝仍取决于脚本返回值。
    ldpp_dout(op, 5) << execute_error << execute_rc << dendl;
  }

  // 前置和授权后钩子只向分派流程传递脚本明确给出的权限拒绝。
  if (-EPERM == script_return_code) {
    return script_return_code;
  }

  return 0;
}

// 授权与限流通过后运行此钩子，脚本仍可阻止实际执行。
static int execute_post_auth_lua_script(RGWOp * const op, req_state * const s)
{
  constexpr std::string_view error = "WARNING: failed to execute post authorization script. error: ";

  return execute_request_lua_script(
    op, s, rgw::lua::context::postAuth, error, error);
}

// 身份和租户确定后、读取目标权限前运行请求前置脚本。
static int execute_pre_request_lua_script(RGWOp * const op, req_state * const s)
{
  constexpr std::string_view error = "WARNING: failed to execute pre request script. error: ";

  return execute_request_lua_script(
    op, s, rgw::lua::context::preRequest, error, error);
}

// 收尾脚本可读取请求结果，调用方忽略其返回值。
static void execute_post_request_lua_script(RGWOp * const op, req_state * const s)
{
  execute_request_lua_script(
    op, s, rgw::lua::context::postRequest,
    "WARNING: failed to read post request script. error: ",
    "WARNING: failed to execute post request script. error: ");
}

// 从已建立的身份继续检查目标权限，执行前的失败交由调用方生成错误响应。
int rgw_process_authenticated(RGWHandler_REST * const handler,
                              RGWOp *& op,
                              RGWRequest * const req,
                              req_state * const s,
			                        optional_yield y,
                              rgw::sal::Driver* driver,
                              const bool skip_retarget)
{
  ldpp_dout(op, 2) << "init permissions" << dendl;
  // 先让协议处理器准备权限上下文，供后续目标选择使用。
  int ret = handler->init_permissions(op, y);
  // 初始化失败时不能继续按当前目标读取权限。
  if (ret < 0) {
    return ret;
  }

  /**
   * Only some accesses support website mode, and website mode does NOT apply
   * if you are using the REST endpoint either (ergo, no authenticated access)
   */
  // 常规请求允许重新选择目标，Swift 错误页子操作已指定目标并跳过此步。
  if (! skip_retarget) {
    ldpp_dout(op, 2) << "recalculating target" << dendl;
    // 处理器可通过输出指针替换操作，引用参数使调用者也看到新操作。
    ret = handler->retarget(op, &op, y);
    // 重选失败直接返回，跳过后续授权与执行。
    if (ret < 0) {
      return ret;
    }
    // 同步请求保存的操作指针，使它与后续权限检查使用的对象一致。
    req->op = op;
  } else {
    ldpp_dout(op, 2) << "retargeting skipped because of SubOp mode" << dendl;
  }

  /* If necessary extract object ACL and put them into req_state. */
  ldpp_dout(op, 2) << "reading permissions" << dendl;
  // 按最终目标读取操作所需的桶或对象权限信息。
  ret = handler->read_permissions(op, y);
  // 权限资料读取失败不能当作授权通过。
  if (ret < 0) {
    return ret;
  }

  ldpp_dout(op, 2) << "init op" << dendl;
  // 让具体操作准备校验所需的参数和状态。
  ret = op->init_processing(y);
  // 仅对跨域预检初始化返回的无效参数错误放行，此处没有另查全局配置。
  if (op->get_type() == RGW_OP_OPTIONS_CORS && ret == -EINVAL) {
    ldpp_dout(op, 0) << "NOTICE: RGW_OP_OPTIONS_CORS shouldn't return -EINVAL in case we have a global CORS!" << dendl;
    ret = 0;
  }
  // 其余初始化错误原样上交。
  if (ret < 0) {
    return ret;
  }

  ldpp_dout(op, 2) << "verifying op mask" << dendl;
  // 检查用户操作掩码以及只读区域对非系统修改请求的限制。
  ret = op->verify_op_mask();
  // 掩码检查失败就返回，不进入后面的管理员豁免分支。
  if (ret < 0) {
    return ret;
  }

  ldpp_dout(op, 2) << "verifying CORS origin matches" << dendl;
  // 检查适用的跨域来源和方法规则，预检请求由专门路径处理。
  ret = op->verify_cors_match();
  // 跨域检查未通过时跳过后续策略判定。
  if (ret < 0) {
    return ret;
  }

  /* Check if OPA is used to authorize requests */
  // 启用外部策略授权时，须先通过这一关才会继续本地权限检查。
  if (s->cct->_conf->rgw_use_opa_authz) {
    // 将当前操作和请求上下文交给外部策略授权入口。
    ret = rgw_opa_authorize(op, s);
    // 外部授权返回负值时直接终止分派。
    if (ret < 0) {
      return ret;
    }
  }

  ldpp_dout(op, 2) << "verifying op permissions" << dendl;
  {
    auto span = tracing::rgw::tracer.add_span("verify_permission", s->trace);
    std::swap(span, s->trace);
    // 由具体操作结合目标资源和身份检查访问权限。
    ret = op->verify_permission(y);
    std::swap(span, s->trace);
  }
  // 只有本次权限检查的三类拒绝允许继续判断管理员资格。
  if (ret == -EACCES || ret == -EPERM || ret == -ERR_AUTHORIZATION) {
    // system requests may impersonate another user/role for permission checks
    // so only rely on is_admin() to override permissions
    // 按当前身份的管理员标记决定是否越过拒绝，系统请求标记本身不够。
    if (s->auth.identity->is_admin()) {
      dout(2) << "overriding permissions due to admin operation" << dendl;
    } else {
      // 普通身份保留原拒绝原因供协议层回包。
      return ret;
    }
  // 其他负值可能表示输入或存储错误，管理员也必须退出。
  } else if (ret < 0) {
    // other errors are not overridden as they might be invalid input
    return ret;
  }

  ldpp_dout(op, 2) << "verifying op params" << dendl;
  // 在权限检查通过或被豁免后校验操作参数。
  ret = op->verify_params();
  // 参数不合法时不执行准备钩子，也不申请限流令牌。
  if (ret < 0) {
    return ret;
  }

  ldpp_dout(op, 2) << "pre-executing" << dendl;
  // 先运行操作专属的准备钩子，后面的限流检查仍可能拒绝请求。
  op->pre_exec();

  ldpp_dout(op, 2) << "check rate limiting" << dendl;
  // 限流函数只返回布尔值，超额和其中提前返回的非零错误都映射到同一错误码。
  if (rate_limit(driver, s)) {
    return -ERR_RATE_LIMITED;
  }

  // 进入操作前给授权后脚本最后一次拒绝机会。
  ret = execute_post_auth_lua_script(op, s);
  // 脚本拒绝时直接返回，此处没有退还已申请的操作令牌。
  if (ret < 0) {
    return ret;
  }

  ldpp_dout(op, 2) << "executing" << dendl;
  {
    auto span = tracing::rgw::tracer.add_span("execute", s->trace);
    std::swap(span, s->trace);
    // 具体操作通过自身和请求状态保存执行结果，等待后端时可让出协程。
    op->execute(y);
    std::swap(span, s->trace);
  }

  ldpp_dout(op, 2) << "completing" << dendl;
  // 执行返回后调用操作的完成钩子，默认实现调用 send_response。
  op->complete();

  // 零表示已走完分派流程，实际操作结果仍须从操作或请求错误状态取得。
  return 0;
}

// 把一次前端流式请求交给协议操作，并在返回前完成响应收尾和资源回收。
int process_request(const RGWProcessEnv& penv,
                    RGWRequest* const req,
                    const std::string& frontend_prefix,
                    RGWRestfulIO* const client_io,
                    optional_yield yield,
		    rgw::dmclock::Scheduler *scheduler,
                    string* user,
                    ceph::coarse_real_clock::duration* latency,
                    int* http_ret,
                    uint64_t* rdma_bytes)
{
  // 先初始化客户端 I/O，暂存结果以便失败时也能构造错误响应。
  int ret = client_io->init(g_ceph_context);
  // 本次请求使用前端共享的存储驱动。
  rgw::sal::Driver* driver = penv.driver;
  // 用前端分配的编号生成事务标识，供请求全程关联。
  auto trans_id = driver->zone_unique_trans_id(req->id);
  dout(1) << "====== starting new request req=" << hex << req << dec
          << " request_id=" << trans_id << " =====" << dendl;
  // 在检查初始化结果之前计入请求总数。
  perfcounter->inc(l_rgw_req);

  // 借用客户端环境，供请求状态解析方法、路径和请求头。
  RGWEnv& rgw_env = client_io->get_env();

  // 栈上状态记录起始时间并引用共享环境，存活到本次分派返回。
  req_state rstate(g_ceph_context, penv, &rgw_env, req->id);
  req_state *s = &rstate;

  // 持有当前限流表的共享引用，即使活动表轮换也沿用这一份。
  s->ratelimit_data = penv.ratelimiting->get_active();

  // 认证前先创建空用户句柄，供初始化和早期错误路径访问。
  std::unique_ptr<rgw::sal::User> u = driver->get_user(rgw_user());
  // 交换所有权，将用户句柄交给请求状态管理。
  s->set_user(u);

  // 客户端初始化失败时尚无协议处理器，直接回包并跳过公共收尾。
  if (ret < 0) {
    // 手动绑定响应通道，因为尚未进入 REST 预处理。
    s->cio = client_io;
    // 没有操作或处理器可定制错误，交给通用错误路径。
    abort_early(s, nullptr, ret, nullptr, yield);
    // 此处直接返回初始化错误，前端的可选输出保持原值。
    return ret;
  }

  // 补齐请求、事务和主机标识，供协议响应和请求关联使用。
  s->req_id = driver->zone_unique_id(req->id);
  s->trans_id = trans_id;
  s->host_id = driver->get_host_id();
  // 下游通过请求状态复用前端传入的可选协程上下文。
  s->yield = yield;

  // 在路由或方法选择失败时保留空操作，收尾据此跳过操作专属步骤。
  RGWOp* op = nullptr;
  // 处理器初始化错误单独传出，生成响应后由请求错误状态保存结果。
  int init_error = 0;
  // 只有路由成功且管理器启用日志时才记录操作。
  bool should_log = false;
  RGWREST* rest = penv.rest;
  RGWRESTMgr *mgr;
  // 预处理请求后按前缀和解码路径选择管理器，使用认证注册表创建并初始化协议处理器。
  RGWHandler_REST *handler = rest->get_handler(driver, s,
                                               *penv.auth_registry,
                                               frontend_prefix,
                                               client_io, &mgr, &init_error);
  // 持有调度完成回调直到函数退出，未调度时为空。
  rgw::dmclock::SchedulerCompleter c;

  // 预处理、路由或处理器初始化失败时没有可用处理器。
  if (init_error != 0) {
    // 将初始化错误写入响应，再转到统一的 I/O 收尾路径。
    abort_early(s, nullptr, init_error, nullptr, yield);
    goto done;
  }
  ldpp_dout(s, 10) << "handler=" << typeid(*handler).name() << dendl;

  // 从匹配的管理器取得日志开关，使不支持的方法也可进入操作日志路径。
  should_log = mgr->get_logging();

  ldpp_dout(s, 2) << "getting op " << s->op << dendl;
  // 处理器按请求方法选择操作并绑定驱动、请求状态和自身。
  op = handler->get_op();
  // 当前资源没有对应操作时，交由处理器定制方法不允许的响应。
  if (!op) {
    abort_early(s, NULL, -ERR_METHOD_NOT_ALLOWED, handler, yield);
    goto done;
  }
  // 在认证前申请调度，把完成回调移入跨越所有后续退出路径的局部对象。
  std::tie(ret,c) = schedule_request(scheduler, s, op);
  // 调度失败时已有操作可参与错误处理，但尚未验证请求者。
  if (ret < 0) {
    // 将调度器的暂时不可用映射为限流错误，此处没有计算重试秒数。
    if (ret == -EAGAIN) {
      ret = -ERR_RATE_LIMITED;
    }
    ldpp_dout(op,0) << "Scheduling request failed with " << ret << dendl;
    // 允许操作改写调度错误响应，随后跳过认证和执行。
    abort_early(s, op, ret, handler, yield);
    goto done;
  }
  // 通过调度后才向前端请求对象公开操作指针。
  req->op = op;
  ldpp_dout(op, 10) << "op=" << typeid(*op).name() << " " << dendl;
  // 限流按这里记录的操作类型判断健康检查，重选目标后此处不再重新取值。
  s->op_type = op->get_type();
  try {
    ldpp_dout(op, 2) << "verifying requester" << dendl;
    // 默认由协议处理器认证请求者，特定操作也可自行使用注册表选择策略。
    ret = op->verify_requester(*penv.auth_registry, yield);
    // 认证未通过时由当前操作参与错误回包，不进入身份兼容转换。
    if (ret < 0) {
      dout(10) << "failed to authorize request" << dendl;
      abort_early(s, op, ret, handler, yield);
      goto done;
    }

    /* FIXME: remove this after switching all handlers to the new authentication
     * infrastructure. */
    // 旧认证路径可能已填充用户却没有生成统一身份。
    if (nullptr == s->auth.identity) {
      // 从现有用户信息构造后续策略检查所需的身份。
      auto result = rgw::auth::transform_old_authinfo(
          op, yield, driver, s->user.get());
      // 转换失败时使用结果携带的错误回包，不能带着空身份继续。
      if (!result) {
        abort_early(s, op, result.error(), handler, yield);
        goto done;
      }
      // 把转换出的身份移入请求状态，供权限和账户限流检查使用。
      s->auth.identity = std::move(result).value();
    }

    ldpp_dout(op, 2) << "normalizing buckets and tenants" << dendl;
    // 身份确定后由协议处理器规范化租户与桶名。
    ret = handler->postauth_init(yield);
    // 目标解析失败时直接回包，避免对未确定的资源做授权。
    if (ret < 0) {
      dout(10) << "failed to run post-auth init" << dendl;
      abort_early(s, op, ret, handler, yield);
      goto done;
    }

    // 即使认证成功，已停用用户也不能进入前置脚本或操作分派。
    if (s->user->get_info().suspended) {
      dout(10) << "user is suspended, uid=" << s->user->get_id() << dendl;
      abort_early(s, op, -ERR_USER_SUSPENDED, handler, yield);
      goto done;
    }

    s->trace_enabled = tracing::rgw::tracer.is_enabled();
    // 在目标确定后执行前置脚本，此时尚未读取操作所需的权限。
    ret = execute_pre_request_lua_script(op, s);
    // 脚本明确拒绝时复用操作错误处理和公共收尾。
    if (ret < 0) {
      abort_early(s, op, ret, handler, yield);
      goto done;
    }
    s->trace = tracing::rgw::tracer.start_trace(op->name(), s->trace_enabled);
    s->trace->SetAttribute(tracing::rgw::TRANS_ID, s->trans_id);

    // 进入权限检查与执行阶段，操作指针可能被处理器替换。
    ret = rgw_process_authenticated(handler, op, req, s, yield, driver);
    // 执行前检查返回负值时，用当前操作处理错误并跳过正常完成钩子。
    if (ret < 0) {
      abort_early(s, op, ret, handler, yield);
      goto done;
    }
  } catch (const ceph::crypto::DigestException& e) {
    dout(0) << "authentication failed" << e.what() << dendl;
    // 将捕获的摘要异常按无效密钥回包，随后自然进入公共收尾。
    abort_early(s, op, -ERR_INVALID_SECRET_KEY, handler, yield);
  }

done:
  // 只要仍有操作就进入后置脚本路径，包括调度或认证失败的请求。
  if (op) {
    if (s->trace) {
      s->trace->SetAttribute(tracing::rgw::OP_RESULT, op->get_ret());
      s->trace->SetAttribute(tracing::rgw::HOST_ID, driver->get_host_id());

      if (!rgw::sal::User::empty(s->user)) {
        s->trace->SetAttribute(tracing::rgw::USER_ID, s->user->get_id().id);
      }
      if (!rgw::sal::Bucket::empty(s->bucket)) {
        s->trace->SetAttribute(tracing::rgw::BUCKET_NAME, s->bucket->get_name());
      }
      if (!rgw::sal::Object::empty(s->object)) {
        s->trace->SetAttribute(tracing::rgw::OBJECT_NAME, s->object->get_name());
      }
    }
    // 在客户端 I/O 完成之前运行后置脚本，此时仍可访问操作和请求状态。
    execute_post_request_lua_script(op, s);
  }

  try {
    // 结束本次客户端响应，正常操作和提前回包都在这里完成 I/O 收尾。
    client_io->complete_request();
  } catch (rgw::io::Exception& e) {
    // client disconnected early, not an error
    // 断管或连接重置按客户端提前离开记录，其他异常提高日志级别。
    if (e.code() == std::errc::broken_pipe ||
        e.code() == std::errc::connection_reset) {
      dout(4) << "client_io->complete_request() returned "
              << e.what() << dendl;
    } else {
      dout(0) << "ERROR: client_io->complete_request() returned "
              << e.what() << dendl;
    }
    // 异常分支同时扣减等待和活跃计数，随后继续收尾，不在这里重发响应。
    perfcounter->inc(l_rgw_qlen, -1);
    perfcounter->inc(l_rgw_qactive, -1);
  }
  // 根据路由阶段保存的开关决定是否调用操作日志入口。
  if (should_log) {
    // 传入当前状态和可能为空的操作，日志写入发生在释放处理器之前。
    rgw_log_op(rest, s, op, penv.olog.get());
  }

  // 仅有操作且要求统一记录桶日志时进入此路径，未额外检查操作是否成功。
  if (op && op->always_do_bucket_logging()) {
    // 请求异步完成标准桶日志写入，忽略返回值以保留原请求结果。
    std::ignore = rgw::bucketlogging::log_record(driver,
        rgw::bucketlogging::LoggingType::Standard,
        s->object.get(),
        s,
        op->canonical_name(),
        "",
        // 优先使用源对象大小，否则取正的目标对象大小或请求中记录的字节数。
        (s->src_object ? s->src_object->get_size() :
         (s->object && s->object->get_size() > 0 ? s->object->get_size() : s->obj_size)),
        op,
        yield,
        // 允许异步完成，按当前桶记录且不标记桶已删除。
        true,
        false,
        false);
  }

  // 前端可单独获取响应状态码，它与函数返回的内部错误码分开传递。
  if (http_ret != nullptr) {
    *http_ret = s->err.http_ret;
  }
  // 另报 RDMA 传输字节数，供前端与常规收发字节数合计。
  if (rdma_bytes != nullptr) {
    *rdma_bytes = s->rdma_bytes_transferred;
  }
  int op_ret = 0;

  // 仅在用户有效时覆盖前端提供的占位名称。
  if (user && !rgw::sal::User::empty(s->user.get())) {
    *user = s->user->get_id().to_str();
  }

  if (op) {
    // 操作自身的结果供日志使用，不直接作为函数返回值。
    op_ret = op->get_ret();
    ldpp_dout(op, 2) << "op status=" << op_ret << dendl;
    ldpp_dout(op, 2) << "http status=" << s->err.http_ret << dendl;
  } else {
    ldpp_dout(s, 2) << "http status=" << s->err.http_ret << dendl;
  }

  // 从请求状态创建时起计时，包含调度等待和响应收尾，尚未释放操作。
  const auto lat = s->time_elapsed();
  // 按前端需要回填时钟时长，保留原时钟精度。
  if (latency) {
    *latency = lat;
  }
  dout(1) << "====== req done req=" << hex << req << dec
          << " op=" << (op ? op->name() : "unknown")
          << " bucket=" << s->bucket_name
          << " status=" << op_ret
          << " http_status=" << s->err.http_ret
          << " latency=" << lat
          << " request_id=" << s->trans_id
          << " ======"
          << dendl;

  // 先通过处理器归还操作，之后不能再使用请求中保存的操作指针。
  if (handler)
    handler->put_op(op);
  // 最后归还协议处理器，路由失败时传入空指针。
  rest->put_handler(handler);

  // 优先返回流程中保留的负值，否则返回请求错误状态中的内部结果。
  return (ret < 0 ? ret : s->err.ret);
} /* process_request */
