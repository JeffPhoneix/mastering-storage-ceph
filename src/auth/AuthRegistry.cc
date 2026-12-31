// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "AuthRegistry.h"

#include "cephx/CephxAuthorizeHandler.h"
#ifdef HAVE_GSSAPI
#include "krb/KrbAuthorizeHandler.hpp"
#endif
#include "none/AuthNoneAuthorizeHandler.h"
#include "common/ceph_context.h"
#include "common/StackStringStream.h"
#include "common/debug.h"
#include "include/container_ios.h"
#include "auth/KeyRing.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "AuthRegistry(" << this << ") "

using std::string;
using namespace std::literals;

// 先订阅配置变化，再为首个握手准备本地策略。
AuthRegistry::AuthRegistry(CephContext *cct)
  : cct(cct)
{
  // 后续变更通过观察者回调进入同一刷新逻辑。
  cct->_conf.add_observer(this);
  // 构造期间直接建立初始列表。
  _refresh_config();
}

// 结束观察并释放注册表拥有的协议验证器。
AuthRegistry::~AuthRegistry()
{
  // 先注销回调，避免拆除缓存时仍接收配置更新。
  cct->_conf.remove_observer(this);
  // 每个方法只缓存一个实例，由注册表统一释放。
  for (auto i : authorize_handlers) {
    delete i.second;
  }
}

// 列出会改变认证候选、传输偏好或密钥可用性的配置项。
std::vector<std::string> AuthRegistry::get_tracked_keys() const noexcept
{
  return {
    "auth_client_required"s,
    "auth_cluster_required"s,
    "auth_service_required"s,
    "ms_mon_cluster_mode"s,
    "ms_mon_service_mode"s,
    "ms_mon_client_mode"s,
    "ms_cluster_mode"s,
    "ms_service_mode"s,
    "ms_client_mode"s,
    "keyring"s
  };
}

// 收到配置通知后重建整组列表，保持各角色选择规则一致。
void AuthRegistry::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string>& changed)
{
  ldout(cct, 20) << __func__ << ": changed: " << changed << dendl;
  // 持锁覆盖解析和密钥检查，握手查询要等本轮过滤结束。
  std::scoped_lock l(lock);
  // 重新读取当前配置，变更集合只用于记录。
  _refresh_config();
}


// 将认证方法名转成按配置顺序排列的协议编号。
void AuthRegistry::_parse_method_list(const string& s,
				      std::vector<uint32_t> *v)
{
  std::list<std::string> sup_list;
  // 按列表语法拆分输入，空配置不隐式启用任何方法。
  get_str_list(s, sup_list);
  if (sup_list.empty()) {
    lderr(cct) << "WARNING: empty auth protocol list" << dendl;
  }
  // 先删除旧候选，避免配置移除的方法在刷新后仍被选中。
  v->clear();
  // 逐项匹配协议名称，保留已识别项的原始次序。
  for (auto& i : sup_list) {
    ldout(cct, 5) << "adding auth protocol: " << i << dendl;
    // 识别配置名只确定编号，实际协议实现还取决于构建选项。
    if (i == "cephx") {
      v->push_back(CEPH_AUTH_CEPHX);
    } else if (i == "none") {
      v->push_back(CEPH_AUTH_NONE);
    } else if (i == "gss") {
      v->push_back(CEPH_AUTH_GSS);
    // 未知名称仅告警，不向候选列表添加占位项。
    } else {
      lderr(cct) << "WARNING: unknown auth protocol defined: " << i << dendl;
    }
  }
  // 全部名称无效时也保留空结果，由发起方处理无可用方法的情况。
  if (v->empty()) {
    lderr(cct) << "WARNING: no auth protocol defined" << dendl;
  }
  ldout(cct,20) << __func__ << " " << s << " -> " << *v << dendl;
}

// 解析传输模式偏好，此时尚未按认证方法过滤。
void AuthRegistry::_parse_mode_list(const string& s,
				    std::vector<uint32_t> *v)
{
  std::list<std::string> sup_list;
  // 把配置拆成有序的模式名称。
  get_str_list(s, sup_list);
  if (sup_list.empty()) {
    lderr(cct) << "WARNING: empty auth protocol list" << dendl;
  }
  // 刷新必须覆盖上次结果，即便新列表为空。
  v->clear();
  // 只收录已知模式，保留发起端排列的优先级。
  for (auto& i : sup_list) {
    ldout(cct, 5) << "adding con mode: " << i << dendl;
    // CRC 与安全模式使用不同的线上编号。
    if (i == "crc") {
      v->push_back(CEPH_CON_MODE_CRC);
    } else if (i == "secure") {
      v->push_back(CEPH_CON_MODE_SECURE);
    // 未识别的模式不会参与交集选择。
    } else {
      lderr(cct) << "WARNING: unknown connection mode " << i << dendl;
    }
  }
  // 没有可识别模式时保持空表，不自动补入 CRC。
  if (v->empty()) {
    lderr(cct) << "WARNING: no connection modes defined" << dendl;
  }
  ldout(cct,20) << __func__ << " " << s << " -> " << *v << dendl;
}

// 从配置重建方法和模式，再根据密钥加载结果调整候选。
void AuthRegistry::_refresh_config()
{
  // 分别读取集群内部、服务端和客户端三类认证策略。
  auto cluster_required = cct->_conf.get_val<std::string>("auth_cluster_required");
  auto service_required = cct->_conf.get_val<std::string>("auth_service_required");
  auto client_required = cct->_conf.get_val<std::string>("auth_client_required");

  ldout(cct,10) << __func__ << ": conf values "
                << " cluster_required=" << cluster_required
                << " service_required=" << service_required
                << " client_required=" << client_required
                << dendl;

  // 集群内部方法用于守护进程间的认证选择。
  _parse_method_list(cluster_required, &cluster_methods);
  // 服务策略控制接入方可提交的方法。
  _parse_method_list(service_required, &service_methods);
  // 客户端列表的首项是 MonConnection 首次尝试的方法。
  _parse_method_list(client_required, &client_methods);

  // 监视器和管理器之间使用专门的集群模式配置。
  _parse_mode_list(cct->_conf.get_val<string>("ms_mon_cluster_mode"),
		   &mon_cluster_modes);
  // 单独读取监视器或管理器作为服务端的模式。
  _parse_mode_list(cct->_conf.get_val<string>("ms_mon_service_mode"),
		   &mon_service_modes);
  // 客户端访问监视器或管理器时使用这组偏好。
  _parse_mode_list(cct->_conf.get_val<string>("ms_mon_client_mode"),
		   &mon_client_modes);
  // 其余集群内部连接使用通用模式列表。
  _parse_mode_list(cct->_conf.get_val<string>("ms_cluster_mode"),
		   &cluster_modes);
  // 普通服务接入时使用服务端允许的模式。
  _parse_mode_list(cct->_conf.get_val<string>("ms_service_mode"),
		   &service_modes);
  // 普通客户端发起连接时使用客户端偏好。
  _parse_mode_list(cct->_conf.get_val<string>("ms_client_mode"),
		   &client_modes);

  ldout(cct,10) << __func__ << " cluster_methods " << cluster_methods
		<< " service_methods " << service_methods
		<< " client_methods " << client_methods
		<< dendl;
  ldout(cct,10) << __func__ << " mon_cluster_modes " << mon_cluster_modes
		<< " mon_service_modes " << mon_service_modes
		<< " mon_client_modes " << mon_client_modes
		<< "; cluster_modes " << cluster_modes
		<< " service_modes " << service_modes
		<< " client_modes " << client_modes
		<< dendl;

  // if we have no keyring, filter out cephx
  // 清除上次刷新留下的移除记录，本轮按实际加载结果重算。
  _no_keyring_disabled_cephx_cluster = false;
  _no_keyring_disabled_cephx_service = false;
  _no_keyring_disabled_cephx_client = false;
  bool any_cephx = false;
  // 三张表共用一次密钥加载检查，找到首个 CephX 条目即可停止搜索。
  for (auto *p : {&cluster_methods, &service_methods, &client_methods}) {
    auto q = std::find(p->begin(), p->end(), CEPH_AUTH_CEPHX);
    // 任一角色配置了 CephX 都需要检查本地密钥来源。
    if (q != p->end()) {
      any_cephx = true;
      break;
    }
  }
  // 未配置 CephX 时跳过密钥环读取。
  if (any_cephx) {
    ldout(cct, 20) << "attempting to load cephx key" << dendl;
    KeyRing k;
    CachedStackStringStream css;
    // 临时密钥环只用于判定能否加载，注册表不保留其中的密钥。
    int r = k.from_ceph_context(cct, css.get());
    // 加载返回负值时逐表撤去相应候选，其他方法仍可参与协商。
    if (r < 0) {
      ldout(cct, 5) << "removing any cephx auth method as loading cephx key failed: " << css->strv() << dendl;
      // 将每张方法表和自身的移除标志配对，便于按角色查询原因。
      for (auto [p, dropped] : {
             std::pair{&cluster_methods, &_no_keyring_disabled_cephx_cluster},
             std::pair{&service_methods, &_no_keyring_disabled_cephx_service},
             std::pair{&client_methods, &_no_keyring_disabled_cephx_client}}) {
	// 每张表只查找第一个匹配项。
	auto q = std::find(p->begin(), p->end(), CEPH_AUTH_CEPHX);
	// 原本就未配置 CephX 的列表不标记为加载失败。
	if (q != p->end()) {
	  // 只删除本次命中的一项，不会遍历清除重复配置。
	  p->erase(q);
          // 记录本轮确实移除了条目，区分配置禁用与加载失败。
          *dropped = true;
	}
      }
    }
  }
}

// 同时按本地模块和对端角色选取方法与模式的副本。
void AuthRegistry::get_supported_methods(
  int peer_type,
  std::vector<uint32_t> *methods,
  std::vector<uint32_t> *modes) const
{
  // 调用方可以只请求模式，未提供的方法输出不写入。
  if (methods) {
    methods->clear();
  }
  // 模式也可独立省略，提供时先清掉旧结果。
  if (modes) {
    modes->clear();
  }
  // 在同一把锁下复制两组结果，函数返回即释放锁。
  std::scoped_lock l(lock);
  // 先区分本机角色，再按对端选择相应配置。
  switch (cct->get_module_type()) {
  case CEPH_ENTITY_TYPE_CLIENT:
    // i am client
    // 本机是客户端时，所有目标都共用客户端方法列表。
    if (methods) {
      *methods = client_methods;
    }
    // 仅请求方法时无需再区分目标的传输模式。
    if (modes) {
      switch (peer_type) {
      // 连接 MON 或 MGR 都使用监视器专用的客户端偏好。
      case CEPH_ENTITY_TYPE_MON:
      case CEPH_ENTITY_TYPE_MGR:
	*modes = mon_client_modes;
	break;
      // 访问其他服务则使用通用客户端偏好。
      default:
	*modes = client_modes;
      }
    }
    return;
  case CEPH_ENTITY_TYPE_MON:
  case CEPH_ENTITY_TYPE_MGR:
    // i am mon/mgr
    // 本机是 MON 或 MGR 时，仅把同组对端归入集群策略。
    switch (peer_type) {
    case CEPH_ENTITY_TYPE_MON:
    case CEPH_ENTITY_TYPE_MGR:
      // they are mon/mgr
      // 同组连接组合使用集群认证方法和监视器集群模式。
      if (methods) {
	*methods = cluster_methods;
      }
      if (modes) {
	*modes = mon_cluster_modes;
      }
      break;
    // 其他对端包含 OSD 和 MDS，走服务方法和监视器服务模式。
    default:
      // they are anything but mons
      if (methods) {
	*methods = service_methods;
      }
      if (modes) {
	*modes = mon_service_modes;
      }
    }
    return;
  default:
    // i am a non-mon daemon
    // 其余守护进程要进一步区分管理服务、数据服务和客户端。
    switch (peer_type) {
    // 访问 MON 或 MGR 使用集群方法及监视器集群模式。
    case CEPH_ENTITY_TYPE_MON:
    case CEPH_ENTITY_TYPE_MGR:
      // they are a mon daemon
      if (methods) {
	*methods = cluster_methods;
      }
      if (modes) {
	*modes = mon_cluster_modes;
      }
      break;
    // 与 MDS 或 OSD 通信使用集群方法及通用集群模式。
    case CEPH_ENTITY_TYPE_MDS:
    case CEPH_ENTITY_TYPE_OSD:
      // they are another daemon
      if (methods) {
	*methods = cluster_methods;
      }
      if (modes) {
	*modes = cluster_modes;
      }
      break;
    // 其余对端按客户端接入，采用普通服务端策略。
    default:
      // they are a client
      if (methods) {
	*methods = service_methods;
      }
      if (modes) {
	*modes = service_modes;
      }
      break;
    }
  }
}

// 针对当前角色组合说明 CephX 缺失是否由加载密钥失败引起。
bool AuthRegistry::no_keyring_disabled_cephx(int peer_type) const
{
  // 与刷新共用锁，确保查询期间移除标志稳定。
  std::scoped_lock l(lock);
  // the same choice of list as get_supported_methods()
  switch (cct->get_module_type()) {
  // 本机是客户端时不区分目标。
  case CEPH_ENTITY_TYPE_CLIENT:
    return _no_keyring_disabled_cephx_client;
  case CEPH_ENTITY_TYPE_MON:
  case CEPH_ENTITY_TYPE_MGR:
    // MON 和 MGR 只对同组对端查询集群列表的移除记录。
    if (peer_type == CEPH_ENTITY_TYPE_MON ||
        peer_type == CEPH_ENTITY_TYPE_MGR) {
      return _no_keyring_disabled_cephx_cluster;
    }
    // 其余对端对应监视器的服务列表。
    return _no_keyring_disabled_cephx_service;
  default:
    // 普通守护进程对四类集群对端都查询集群记录。
    switch (peer_type) {
    case CEPH_ENTITY_TYPE_MON:
    case CEPH_ENTITY_TYPE_MGR:
    case CEPH_ENTITY_TYPE_MDS:
    case CEPH_ENTITY_TYPE_OSD:
      return _no_keyring_disabled_cephx_cluster;
    // 其他接入方对应普通服务记录。
    default:
      return _no_keyring_disabled_cephx_service;
    }
  }
}

// 查询指定方法是否还在按角色过滤后的候选中。
bool AuthRegistry::is_supported_method(int peer_type, int method) const
{
  std::vector<uint32_t> s;
  // 先在锁内取得列表副本，之后的查找不再占用注册表锁。
  get_supported_methods(peer_type, &s);
  // 只判断编号是否存在，不构造协议处理器。
  return std::find(s.begin(), s.end(), method) != s.end();
}

// 判断本次连接是否还有可尝试的认证方法。
bool AuthRegistry::any_supported_methods(int peer_type) const
{
  std::vector<uint32_t> s;
  // 复用角色选择逻辑，忽略传输模式。
  get_supported_methods(peer_type, &s);
  // 列表非空仍需单独协商共同模式。
  return !s.empty();
}

// 在角色允许的传输模式上施加认证方法限制。
void AuthRegistry::get_supported_modes(
  int peer_type,
  uint32_t auth_method,
  std::vector<uint32_t> *modes) const
{
  std::vector<uint32_t> s;
  // 仅取模式副本，不在此处验证方法是否位于允许列表。
  get_supported_methods(peer_type, nullptr, &s);
  // 无认证方法不提供安全模式需要的连接密钥。
  if (auth_method == CEPH_AUTH_NONE) {
    // filter out all but crc for AUTH_NONE
    // 从空结果开始，避免沿用前一次查询的安全模式。
    modes->clear();
    // 保留原列表中出现的 CRC，原来只有安全模式时结果为空。
    for (auto mode : s) {
      if (mode == CEPH_CON_MODE_CRC) {
	modes->push_back(mode);
      }
    }
  // 其余方法直接沿用角色配置的模式顺序。
  } else {
    *modes = s;
  }
}

// 服务端按客户端给出的顺序选择首个共同传输模式。
uint32_t AuthRegistry::pick_mode(
  int peer_type,
  uint32_t auth_method,
  const std::vector<uint32_t>& preferred_modes)
{
  std::vector<uint32_t> allowed_modes;
  // 先排除当前方法无法提供的模式。
  get_supported_modes(peer_type, auth_method, &allowed_modes);
  // 外层遍历客户端偏好，服务端列表只用来判断成员关系。
  for (auto mode : preferred_modes) {
    // 命中即返回，后面的共同模式不再考虑。
    if (std::find(allowed_modes.begin(), allowed_modes.end(), mode)
	!= allowed_modes.end()) {
      return mode;
    }
  }
  ldout(cct,1) << "failed to pick con mode from client's " << preferred_modes
	       << " and our " << allowed_modes << dendl;
  // 无交集时由消息协议发送方法拒绝应答。
  return CEPH_CON_MODE_UNKNOWN;
}

// 先检查本次对端能否使用指定方法，再按编号借出验证器。
AuthAuthorizeHandler *AuthRegistry::get_handler(int peer_type, int method)
{
  // 锁覆盖策略检查、缓存查找和首次创建，防止刷新插入或重复分配。
  std::scoped_lock l{lock};
  ldout(cct,20) << __func__ << " peer_type " << peer_type << " method " << method
		<< " cluster_methods " << cluster_methods
		<< " service_methods " << service_methods
		<< " client_methods " << client_methods
		<< dendl;
  // 本地客户端不提供入站凭据验证器。
  if (cct->get_module_type() == CEPH_ENTITY_TYPE_CLIENT) {
    return nullptr;
  }
  // 此处按对端类型分组，规则与双端角色选择方法列表有所区别。
  switch (peer_type) {
  case CEPH_ENTITY_TYPE_MON:
  case CEPH_ENTITY_TYPE_MGR:
  case CEPH_ENTITY_TYPE_MDS:
  case CEPH_ENTITY_TYPE_OSD:
    // 四类守护进程提交的凭据都按集群方法列表检查。
    if (std::find(cluster_methods.begin(), cluster_methods.end(), method) ==
	cluster_methods.end()) {
      return nullptr;
    }
    break;
  default:
    // 其他对端必须使用服务方法列表中的编号。
    if (std::find(service_methods.begin(), service_methods.end(), method) ==
	service_methods.end()) {
      return nullptr;
    }
    break;
  }

  // 即使已有缓存，只有通过本轮策略检查后才能复用。
  auto iter = authorize_handlers.find(method);
  // 命中时直接借出，连接私有挑战由调用方保管。
  if (iter != authorize_handlers.end()) {
    return iter->second;
  }
  // 缺少对应实现时保持空指针，GSS 取决于编译支持。
  AuthAuthorizeHandler *ah = nullptr;
  switch (method) {
  // 无认证协议使用自己的凭据解码器。
  case CEPH_AUTH_NONE:
    ah = new AuthNoneAuthorizeHandler();
    break;
  // CephX 的验证器从调用方获得本次查询所需的密钥库。
  case CEPH_AUTH_CEPHX:
    ah = new CephxAuthorizeHandler();
    break;
#ifdef HAVE_GSSAPI
  case CEPH_AUTH_GSS:
    ah = new KrbAuthorizeHandler();
    break;
#endif
  }
  // 只缓存成功创建的实例，后续由注册表统一销毁。
  if (ah) {
    authorize_handlers[method] = ah;
  }
  // 空指针由接入方转换为不支持该方法的结果。
  return ah;
}

