// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <optional>
#include "common/errno.h"
#include "rgw_rest_realm.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_config.h"
#include "rgw_zone.h"
#include "rgw_sal_rados.h"
#include "rgw_sal_config.h"
#include "rgw_process_env.h"

#include "services/svc_zone.h"
#include "services/svc_mdlog.h"

#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// reject 'period push' if we would have to fetch too many intermediate periods
// 跨 period 推送最多允许领先当前 realm 64 代，差值恰好为 64 仍可尝试补链。
static const uint32_t PERIOD_HISTORY_FETCH_MAX = 64;

// base period op, shared between Get and Post
// 读写操作共用请求内的 period 对象和错误响应流程。
class RGWOp_Period_Base : public RGWRESTOp {
 protected:
  // GET 在这里接收查询结果，POST 解码到这里，提交时还会回填正式标识和版本。
  RGWPeriod period;
  // 收集请求校验和提交失败的具体原因，留到生成 HTTP 错误时使用。
  std::ostringstream error_stream;
 public:
  // 基类默认放行，下面两个具体操作各自覆盖此入口检查 zone 能力。
  int verify_permission(optional_yield) override { return 0; }
  // 请求完成时按 op_ret 选择错误响应或序列化本次操作持有的 period。
  void send_response() override;
};

// reply with the period object on success
// 将执行结果转换为 HTTP 响应，供查询和推送共用。
void RGWOp_Period_Base::send_response()
{
  // 把提交过程给出的错误详情和返回码一起交给请求状态。
  set_req_state_err(s, op_ret, error_stream.str());
  // 按映射后的状态码输出响应状态。
  dump_errno(s);

  // 失败时 period 可能仅完成了解码，不能把它作为有效结果发送。
  if (op_ret < 0) {
    if (!s->err.message.empty()) {
      ldpp_dout(this, 4) << "Request failed with " << op_ret
          << ": " << s->err.message << dendl;
    }
    // 由通用错误路径结束响应，跳过成功分支的 JSON 输出。
    end_header(s);
    return;
  }

  // 先编码请求内的对象，重放成功时也不会重新读取存储中的最新版本。
  encode_json("period", period, s->formatter);
  // 用编码后的字节数声明响应长度。
  end_header(s, NULL, "application/json", s->formatter->get_len());
  // 将格式化缓冲区中的内容交给请求输出层。
  flusher.flush();
}

// GET /admin/realm/period
// 为远端补齐历史等请求提供按 period 标识读取配置的入口。
class RGWOp_Period_Get : public RGWOp_Period_Base {
 public:
  // 将读取结果留在基类成员中供完成阶段发送。
  void execute(optional_yield y) override;
  // 读取多站点配置需要 zone 的读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("zone", RGW_CAP_READ);
  }
  // 从当前请求的用户对象取出能力集合进行校验。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }
  // 为框架标识读取单个 period 的操作。
  const char* name() const override { return "get_period"; }
};

// 按请求给出的 period 标识读取配置存储中的最新版本。
void RGWOp_Period_Get::execute(optional_yield y)
{
  // 两个标识缺省均为空，后面只用 period_id 定位对象。
  string realm_id, period_id;
  // 这里的 epoch 是同一 period 内的版本号，缺省为零。
  epoch_t epoch = 0;
  // 接收拉取方附带的 realm_id，本路径没有用它筛选或校验结果。
  RESTArgs::get_string(s, "realm_id", realm_id, &realm_id);
  // 缺少 period_id 时仍传空串，不会先查 realm 的当前指向。
  RESTArgs::get_string(s, "period_id", period_id, &period_id);
  // 此处没有检查参数解析的返回码，也没有将解析出的版本传给读接口。
  RESTArgs::get_uint32(s, "epoch", 0, &epoch);

  // 传入 nullopt 让 RADOS 先查最新版本标记，再按该版本读取对象。
  op_ret = s->penv.cfgstore->read_period(this, y, period_id, std::nullopt, period);
  // 保留配置存储的错误码，由共用响应函数结束请求。
  if (op_ret < 0)
    ldpp_dout(this, 5) << "failed to read period" << dendl;
}

// POST /admin/realm/period
// 接收待提交的草稿或其他站点推来的已定版配置。
class RGWOp_Period_Post : public RGWOp_Period_Base {
  // 仅在需要通知时移入 realm，响应阶段只检查有无值，通知载荷取自 period。
  std::optional<RGWRealm> notify_realm;
 public:
  // 完成存储和历史判断，暂缓可能导致本连接关闭的重载通知。
  void execute(optional_yield y) override;
  // 先输出响应，再按执行阶段留下的标记通知观察者。
  void send_response() override;
  // 提交草稿和推送已有版本都要求 zone 写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("zone", RGW_CAP_WRITE);
  }
  // 使用请求用户的能力集合，覆盖基类默认放行的实现。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }

  // 供框架按名称区分 period 写入与读取。
  const char* name() const override { return "post_period"; }
  // S3 认证按此类型识别支持 AWS4 请求体签名收尾的操作。
  RGWOpType get_type() override { return RGW_OP_PERIOD_POST; }
};

// 根据请求体内有无 period 标识，分别走主站提交或接收推送流程。
void RGWOp_Period_Post::execute(optional_yield y)
{
  // 从当前驱动取得读取请求体所需的配置上下文。
  auto cct = driver->ctx();

  // decode the period from input
  // 以字节为单位限制读入的 JSON 请求体大小。
  const auto max_size = cct->_conf->rgw_max_put_param_size;
  // 解码器通过此标志报告空请求体，下面统一按返回码处理。
  bool empty;
  // 把请求体解码到本次操作的 period 成员，成功后按需完成 AWS4 签名校验。
  op_ret = get_json_input(cct, s, period, max_size, &empty);
  // 空请求体和无效 JSON 均返回错误，不能把它们当作空标识草稿。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to decode period" << dendl;
    return;
  }

  // require period.realm_id to match our realm
  // 用运行中站点所属的 realm 限定写入范围，防止请求指定另一个 realm。
  if (period.get_realm() != static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->get_realm().get_id()) {
    // 将收到的标识和本地标识一并写入错误详情。
    error_stream << "period with realm id " << period.get_realm()
        << " doesn't match current realm " << static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->get_realm().get_id() << std::endl;
    // 在读取或写入目标配置前拒绝跨 realm 请求。
    op_ret = -EINVAL;
    return;
  }

  // load the realm and current period from rados; there may be a more recent
  // period that we haven't restarted with yet. we also don't want to modify
  // the objects in use by RGWRados
  // 借用请求内 period 持有的标识，供接下来的读取使用。
  std::string_view realm_id = period.get_realm();
  // 不提供名称，避免在标识为空时按名称查找。
  constexpr std::string_view realm_name; // empty, look up by id only
  // 单独保存读取的 realm 快照，后续更新只改这份副本。
  RGWRealm realm;
  // 本次操作持有写入器的唯一所有权，RADOS 通过对象版本检测并发更新。
  std::unique_ptr<rgw::sal::RealmWriter> realm_writer;
  // 一次读取取得 realm 内容和配套写入器，后续提交与切换共用它们。
  op_ret = rgw::read_realm(this, y, s->penv.cfgstore, realm_id, realm_name, realm, &realm_writer);
  // 读失败时没有可靠的当前指向，不能继续选择提交基线。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to read current realm: "
        << cpp_strerror(-op_ret) << dendl;
    return;
  }

  // 保留当前配置，与请求中的候选版本分开比较。
  RGWPeriod current_period;
  // 沿刚读出的当前标识取最新版本，避免以进程启动时的配置为准。
  op_ret = s->penv.cfgstore->read_period(this, y, realm.current_period, std::nullopt, current_period);
  // 当前版本不可读时直接返回错误，不用推送内容代替基线。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to read current period: "
        << cpp_strerror(-op_ret) << dendl;
    return;
  }

  // if period id is empty, handle as 'period commit'
  // 空标识表示请求主站为草稿确定正式的 period 标识和版本。
  if (period.get_id().empty()) {
    // 提交会核对主站、前驱和代次，传入 false 禁止在切换主站时强行忽略同步落后。
    op_ret = rgw::commit_period(this, y, s->penv.cfgstore, driver, realm, *realm_writer, current_period, period, error_stream, false, *s->penv.site);
    // 仅将提交函数透出的已存在错误视为重试成功，此处直接返回，不安排通知。
    if (op_ret == -EEXIST) {
      op_ret = 0; // succeed on retries so the op is idempotent
      return;
    }
    // 前驱或版本不匹配等其他错误仍上报，调用方可拉取最新配置后重新应用变更。
    if (op_ret < 0) {
      ldpp_dout(this, -1) << "master zone failed to commit period" << dendl;
      return;
    }
    // 保留提交后的 realm 作为响应后发送通知的标记。
    notify_realm = std::move(realm); // trigger realm reload
    return;
  }

  // if it's not period commit, nobody is allowed to push to the master zone
  // 以推来配置声明的主站为准，本地若是该主站就拒绝接收已有标识的推送。
  if (period.get_master_zone() == static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->get_zone_params().get_id()) {
    ldpp_dout(this, 10) << "master zone rejecting period id="
        << period.get_id() << " epoch=" << period.get_epoch() << dendl;
    // 在写入任何推送对象之前向发送方报告参数错误。
    op_ret = -EINVAL; // XXX: error code
    return;
  }

  // write the period to rados
  // 非独占写入允许覆盖同一标识和版本的对象，此时尚未判断是否为重放。
  op_ret = s->penv.cfgstore->create_period(this, y, false, period);
  // 对象未写成功就不能让最新版本标记指向它。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to store period " << period.get_id() << dendl;
    return;
  }
  // set as latest epoch
  // RADOS 按 period 标识独立推进最新版本，遇到并发写冲突会重读标记再比较。
  op_ret = s->penv.cfgstore->update_latest_epoch(this, y, period.get_id(), period.get_epoch());
  // 已有相同或更高版本时直接确认，不补做上次可能失败的历史拼接、配置更新或通知。
  if (op_ret == -EEXIST) {
    // already have this epoch (or a more recent one)
    ldpp_dout(this, 4) << "already have epoch >= " << period.get_epoch()
        << " for period " << period.get_id() << dendl;
    op_ret = 0;
    return;
  }
  // 更新标记失败不会撤销先前写入的版本对象。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to set latest epoch" << dendl;
    return;
  }

  // 借用元数据日志服务维护的 period 历史，用它判断不同代次能否连成一条链。
  auto period_history = static_cast<rgw::sal::RadosStore*>(driver)->svc()->mdlog->get_period_history();

  // decide whether we can set_current_period() or set_latest_epoch()
  // 标识变化才需要判断是否切换 realm 指向，同一标识只更新其内部版本。
  if (period.get_id() != current_period.get_id()) {
    // 跨标识比较 realm 的代次，不能用各个 period 自己的版本号排序。
    auto current_epoch = current_period.get_realm_epoch();
    // discard periods in the past
    // 更早的代次已经写入存储，确认收到即可，不能让当前指向倒退。
    if (period.get_realm_epoch() < current_epoch) {
      ldpp_dout(this, 10) << "discarding period " << period.get_id()
          << " with realm epoch " << period.get_realm_epoch()
          << " older than current epoch " << current_epoch << dendl;
      // return success to ack that we have this period
      return;
    }
    // discard periods too far in the future
    // 领先超过上限时拒绝补链，前面写入的对象和最新版本标记仍然保留。
    if (period.get_realm_epoch() > current_epoch + PERIOD_HISTORY_FETCH_MAX) {
      ldpp_dout(this, -1) << "discarding period " << period.get_id()
          << " with realm epoch " << period.get_realm_epoch() << " too far in "
          "the future from current epoch " << current_epoch << dendl;
      // 本次以缺失历史报错，发送方重试同一版本时可能在最新版本检查处提前成功。
      op_ret = -ENOENT; // XXX: error code
      return;
    }
    // attach a copy of the period into the period history
    // 交给历史的是副本，内部持锁插入、解锁拉取缺失前驱，再返回指向请求代次的游标。
    auto cursor = period_history->attach(this, RGWPeriod{period}, y, s->penv.cfgstore);
    // 无效游标表示未能接入当前历史，不能据此切换 realm。
    if (!cursor) {
      // we're missing some history between the new period and current_period
      // 原样传递补拉失败或同一代次出现不同标识等错误，此处不再把已存在当作成功。
      op_ret = cursor.get_error();
      ldpp_dout(this, -1) << "failed to collect the periods between current period "
          << current_period.get_id() << " (realm epoch " << current_epoch
          << ") and the new period " << period.get_id()
          << " (realm epoch " << period.get_realm_epoch()
          << "): " << cpp_strerror(-op_ret) << dendl;
      return;
    }
    // 游标在历史锁内检查是否已有后继，这次检查不会锁住后面的 realm 写入。
    if (cursor.has_next()) {
      // don't switch if we have a newer period in our history
      ldpp_dout(this, 4) << "attached period " << period.get_id()
          << " to history, but the history contains newer periods" << dendl;
      // 历史已有更新代次时仅确认收到，不切换当前指向也不通知。
      return;
    }
    // set as current period
    // 再校验 realm 代次并通过写入器更新指向，辅助函数会尝试同步本地配置但忽略该同步的返回码。
    op_ret = rgw::realm_set_current_period(this, y, s->penv.cfgstore, *realm_writer, realm, period);
    // 切换失败时不会回滚已接入的历史，也不会设置通知标记。
    if (op_ret < 0) {
      ldpp_dout(this, -1) << "failed to update realm's current period" << dendl;
      return;
    }
    ldpp_dout(this, 4) << "period " << period.get_id()
        << " is newer than current period " << current_period.get_id()
        << ", updating realm's current period and notifying zone" << dendl;
    // 保存已切换的 realm，让响应阶段触发推送和重载。
    notify_realm = std::move(realm); // trigger realm reload
    return;
  }
  // reflect the period into our local objects
  // 同一标识下直接把新版本的配置和各 zonegroup 写回本地对象。
  op_ret = rgw::reflect_period(this, y, s->penv.cfgstore, period);
  // 这里会向请求方报告写回错误，已推进的最新版本标记和已完成的写入不会回滚。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "failed to update local objects: "
        << cpp_strerror(-op_ret) << dendl;
    return;
  }
  ldpp_dout(this, 4) << "period epoch " << period.get_epoch()
      << " is newer than current epoch " << current_period.get_epoch()
      << ", updating period's latest epoch and notifying zone" << dendl;
  // 本地写回成功才安排通知，实际发送留到响应之后。
  notify_realm = std::move(realm); // trigger realm reload
  // update the period history
  // 只插入副本而不补拉前驱，忽略返回游标，插入结果不改变此次响应。
  period_history->insert(RGWPeriod{period});
}

// 先完成本次 HTTP 输出，再发出可能导致网关重载的通知。
void RGWOp_Period_Post::send_response()
{
  // 复用基类输出状态和响应体，避免重载先关闭正在使用的连接。
  RGWOp_Period_Base::send_response();

  // 只有执行阶段保存了 realm 才通知，单看成功状态无法区分重放和实际更新。
  if (notify_realm) {
    // trigger realm reload after sending the response, because reload may
    // race to close this connection
    // RADOS 依次编码推送请求、period 和重载事件，通知失败不会改写已发送的响应。
    (void) s->penv.cfgstore->realm_notify_new_period(this, s->yield, period);
  }
}

// period 子路径复用 S3 认证机制，具体操作再检查 zone 能力。
class RGWHandler_Period : public RGWHandler_Auth_S3 {
 protected:
  // 继承接收认证策略注册表的构造函数。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;

  // 为每次 GET 分配独立操作，查询结果由该操作持有。
  RGWOp *op_get() override { return new RGWOp_Period_Get; }
  // 为每次 POST 分配独立操作，通知标记不会跨请求复用。
  RGWOp *op_post() override { return new RGWOp_Period_Post; }
};

// 将 period 子资源的请求交由专用处理器按 HTTP 方法分派。
class RGWRESTMgr_Period : public RGWRESTMgr {
 public:
  // 框架选中子资源后调用此工厂，驱动和请求状态由后续初始化传入。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 将认证策略传给新处理器，生命周期交给 REST 框架管理。
    return new RGWHandler_Period(auth_registry);
  }
};


// GET /admin/realm
// 读取一个 realm 的配置，包括其当前 period 指向。
class RGWOp_Realm_Get : public RGWRESTOp {
  // 操作独占查询结果，使对象在执行结束后仍可供响应阶段编码。
  std::unique_ptr<RGWRealm> realm;
public:
  // 查询单个 realm 时检查 zone 读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("zone", RGW_CAP_READ);
  }
  // 以请求用户的能力集合作为本次校验的输入。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }
  // 按请求指定的标识或名称解析目标，均省略时读取默认 realm。
  void execute(optional_yield y) override;
  // 仅在查询成功时输出 realm 内容。
  void send_response() override;
  // 用独立名称区分单项查询和列表查询。
  const char* name() const override { return "get_realm"; }
};

// 将查询条件交给配置层解析，保留结果直到响应完成。
void RGWOp_Realm_Get::execute(optional_yield y)
{
  string id;
  // 未提供标识时保留空串，让读取函数继续考虑名称。
  RESTArgs::get_string(s, "id", id, &id);
  string name;
  // 名称也可以省略，同时指定时由标识优先定位。
  RESTArgs::get_string(s, "name", name, &name);

  // read realm
  // 用请求条件构造结果对象，交由本次操作持有。
  realm.reset(new RGWRealm(id, name));
  // 按标识、名称、默认 realm 的顺序选择一种读取方式，选定后失败不会再换一种。
  op_ret = rgw::read_realm(this, y, s->penv.cfgstore, realm->get_id(), realm->get_name(), *realm);
  // 保留查找错误，避免将仅含请求条件的对象返回给调用方。
  if (op_ret < 0)
    ldpp_dout(this, -1) << "failed to read realm id=" << id
        << " name=" << name << dendl;
}

// 把单个 realm 的读取结果转换成管理接口响应。
void RGWOp_Realm_Get::send_response()
{
  // 将读取返回码映射到请求状态。
  set_req_state_err(s, op_ret);
  // 在发送内容前输出对应的 HTTP 状态。
  dump_errno(s);

  // 查询失败时走通用错误响应，跳过结果对象的解引用。
  if (op_ret < 0) {
    end_header(s);
    return;
  }

  // 将读取到的 realm 编码到请求的格式化缓冲区。
  encode_json("realm", *realm, s->formatter);
  // 编码结束后才能按实际字节数设置 JSON 响应长度。
  end_header(s, NULL, "application/json", s->formatter->get_len());
  // 将已编码的单个 realm 交给输出层。
  flusher.flush();
}

// GET /admin/realm?list
// 列出 realm 名称，并在同一个响应中附带默认 realm 的标识。
class RGWOp_Realm_List : public RGWRESTOp {
  // 默认项保存的是标识，未取得时可保持空串。
  std::string default_id;
  // 名称列表来自 realm 名称索引，供响应阶段整体编码。
  std::list<std::string> realms;
public:
  // 枚举配置名称也要检查 zone 读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("zone", RGW_CAP_READ);
  }
  // 列表查询使用当前请求用户的能力集合。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }
  // 分别读取默认标识和名称列表，以枚举结果决定操作状态。
  void execute(optional_yield y) override;
  // 将默认标识和名称列表封装在同一对象中返回。
  void send_response() override;
  // 为框架标识枚举操作，区别于单个 realm 的读取。
  const char* name() const override { return "list_realms"; }
};

// 从配置存储和站点服务分别取得列表响应的两个字段。
void RGWOp_Realm_List::execute(optional_yield y)
{
  // 忽略默认标识的读取错误，即使没有默认项也继续枚举。
  s->penv.cfgstore->read_default_realm_id(this, y, default_id);
  // 站点服务按名称索引前缀列举对象，只有这次调用的返回码写入 op_ret。
  op_ret = static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->list_realms(this, realms);
  // 枚举失败时保留错误码，不会单独返回已读到的默认标识。
  if (op_ret < 0)
    ldpp_dout(this, -1) << "failed to list realms" << dendl;
}

// 根据枚举结果输出完整列表或通用错误。
void RGWOp_Realm_List::send_response()
{
  // 将枚举调用的结果映射为请求状态。
  set_req_state_err(s, op_ret);
  // 先输出状态码，再决定是否生成列表内容。
  dump_errno(s);

  // 出错时直接结束响应，避免把不完整的枚举结果当作完整列表。
  if (op_ret < 0) {
    end_header(s);
    return;
  }

  // 在同一个 JSON 对象内组织默认标识和名称列表。
  s->formatter->open_object_section("realms_list");
  // 即使默认标识为空，也保留 default_info 字段。
  encode_json("default_info", default_id, s->formatter);
  // 列表元素是名称，不能直接与默认标识比较来判断默认项。
  encode_json("realms", realms, s->formatter);
  // 先结束对象编码，使响应长度包括闭合部分。
  s->formatter->close_section();
  // 按完整 JSON 的字节数结束响应头。
  end_header(s, NULL, "application/json", s->formatter->get_len());
  // 把本次枚举结果交给请求输出层。
  flusher.flush();
}

// realm 根路径复用 S3 认证，并按查询子资源选择读取方式。
class RGWHandler_Realm : public RGWHandler_Auth_S3 {
protected:
  // 沿用认证基类接收策略注册表的构造函数。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 同一路径的两种 GET 请求在创建操作时分流。
  RGWOp *op_get() override {
    // 只检查 list 子资源是否存在，无需为它提供值。
    if (s->info.args.sub_resource_exists("list"))
      // 带 list 时直接枚举，不再按标识或名称查询单项。
      return new RGWOp_Realm_List;
    // 未指定 list 时创建单项查询操作。
    return new RGWOp_Realm_Get;
  }
};

// 在管理接口注册 realm 时同时建立其下的 period 路由。
RGWRESTMgr_Realm::RGWRESTMgr_Realm()
{
  // add the /admin/realm/period resource
  // 子路径由专用管理器接管，避免落入根路径的 GET 分派。
  register_resource("period", new RGWRESTMgr_Period);
}

// 为留在 realm 根资源上的请求创建处理器。
RGWHandler_REST*
RGWRESTMgr_Realm::get_handler(rgw::sal::Driver* driver,
			      req_state*,
                              const rgw::auth::StrategyRegistry& auth_registry,
                              const std::string&)
{
  // 将框架提供的认证策略传入处理器，后续由框架初始化并回收。
  return new RGWHandler_Realm(auth_registry);
}
