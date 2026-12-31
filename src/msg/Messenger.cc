// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <netdb.h>

#include "include/types.h"
#include "include/random.h"

#include "Messenger.h"

#include "msg/async/AsyncMessenger.h"

#define dout_subsys ceph_subsys_ms

// 配置观察者只订阅关闭等待时间，认证和压缩各自维护订阅。
std::vector<std::string> Messenger::get_tracked_keys() const noexcept {
  static constexpr auto as_sv = std::to_array<std::string_view>({
      "ms_shutdown_timeout",
  });
  // 编译时检查键名顺序，新增订阅项时也要保持有序。
  static_assert(std::is_sorted(as_sv.begin(), as_sv.end()),
                "keys are not sorted!");
  return {as_sv.begin(), as_sv.end()};
}

// 配置通知到达时更新连接关闭路径读取的时限。
void Messenger::handle_conf_change(const ConfigProxy& conf, const std::set<std::string>& changed) {
  ldout(cct, 2) << __func__ << ": " << changed << dendl;
  // 只在目标键变动时按毫秒重读，连接定时器另行换算为微秒。
  if (changed.count("ms_shutdown_timeout")) {
    shutdown_timeout = conf.get_val<std::chrono::milliseconds>("ms_shutdown_timeout");
  }
}

// 为客户端选择公共网络传输实现，实体编号留待后续分配。
Messenger *Messenger::create_client_messenger(CephContext *cct, std::string lname)
{
  // 公共网络未指定专用类型时才回退到全局传输类型。
  std::string public_msgr_type = cct->_conf->ms_public_type.empty() ? cct->_conf.get_val<std::string>("ms_type") : cct->_conf->ms_public_type;
  // 每次创建都重新取实例标识，避免重用同一地址时只靠进程号区分。
  auto nonce = get_random_nonce();
  // 将本地名称移交给具体实现，原样返回工厂的指针或空值。
  return Messenger::create(cct, public_msgr_type, entity_name_t::CLIENT(),
			   std::move(lname), nonce);
}

// 生成随机实例标识，写入实体地址时由其三十二位字段承接。
uint64_t Messenger::get_random_nonce()
{
  // in the past the logic here was more complex -- we were trying
  // to use the PID but, in the containerized world, it turned out
  // unreliable. To deal with this, we started guessing whether we
  // run in a container or not, and of course, got manual lever to
  // intervene if guessed wrong (CEPH_USE_RANDOM_NONCE).
  return ceph::util::generate_random_number<uint64_t>();
}

// 根据传输类型创建端点，连接和协议握手由后续调用发起。
Messenger *Messenger::create(CephContext *cct, const std::string &type,
			     entity_name_t name, std::string lname,
			     uint64_t nonce)
{
  // 显式随机模式和名称中含有 async 的类型都走异步实现。
  if (type == "random" || type.find("async") != std::string::npos)
    // 实体名标识通信角色，本地名称和实例标识随对象一起传入。
    return new AsyncMessenger(cct, name, type, std::move(lname), nonce);
  lderr(cct) << "unrecognized ms_type '" << type << "'" << dendl;
  // 无法识别的类型留给调用者处理，不自动改用其他传输。
  return nullptr;
}

/**
 * Get the default crc flags for this messenger.
 * but not yet dispatched.
 */
// 构造时把两项软件校验配置合成消息编码使用的位掩码。
static int get_default_crc_flags(const ConfigProxy&);

// 建立尚未启动的本地端点，先用占位地址初始化跟踪信息。
Messenger::Messenger(CephContext *cct_, entity_name_t w)
  : trace_endpoint("0.0.0.0", 0, "Messenger"),
    my_name(w),
    default_send_priority(CEPH_MSG_PRIO_DEFAULT),
    started(false),
    magic(0),
    socket_priority(-1),
    cct(cct_),
    crcflags(get_default_crc_flags(cct->_conf)),
    auth_registry(cct),
    comp_registry(cct)
{
  // 在首次握手前装入认证方式和压缩协商参数。
  auth_registry.refresh_config();
  comp_registry.refresh_config();
  // 注册后再取关闭时限初值，后续变化由配置通知接续。
  cct->_conf.add_observer(this);
  shutdown_timeout = cct->_conf.get_val<std::chrono::milliseconds>("ms_shutdown_timeout");
}

// 在成员销毁前解除本对象的配置订阅。
Messenger::~Messenger()
{
  cct->_conf.remove_observer(this);
}

// 以地址更新跟踪端点，此处没有使用实体名，也不绑定套接字。
void Messenger::set_endpoint_addr(const entity_addr_t& a,
                                  const entity_name_t &name)
{
  size_t hostlen;
  // 按地址族提供实际结构长度，避免把联合体大小当作有效长度。
  if (a.get_family() == AF_INET)
    hostlen = sizeof(struct sockaddr_in);
  else if (a.get_family() == AF_INET6)
    hostlen = sizeof(struct sockaddr_in6);
  else
    hostlen = 0;

  // 不支持的地址族跳过主机转换，保留原跟踪地址。
  if (hostlen) {
    char buf[NI_MAXHOST] = { 0 };
    // 只请求数字地址，调用结果未单独检查。
    getnameinfo(a.get_sockaddr(), hostlen, buf, sizeof(buf),
                NULL, 0, NI_NUMERICHOST);

    trace_endpoint.copy_ip(buf);
  }
  // 端口独立更新，未知地址族由取值接口返回零。
  trace_endpoint.set_port(a.get_port());
}

/**
 * Get the default crc flags for this messenger.
 * but not yet dispatched.
 *
 * Pre-calculate desired software CRC settings.  CRC computation may
 * be disabled by default for some transports (e.g., those with strong
 * hardware checksum support).
 */
// 从零掩码开始，允许分别开启数据和头部校验。
int get_default_crc_flags(const ConfigProxy& conf)
{
  int r = 0;
  // 数据段按单独开关计入校验范围。
  if (conf->ms_crc_data)
    r |= MSG_CRC_DATA;
  // 头部标志与数据标志可同时保留。
  if (conf->ms_crc_header)
    r |= MSG_CRC_HEADER;
  return r;
}

// 为仅实现单地址绑定的派生类提供兼容入口。
int Messenger::bindv(const entity_addrvec_t& bind_addrs,
                     std::optional<entity_addrvec_t> public_addrs)
{
  // 只取显式旧协议地址，缺失时传空地址，公布地址和错误码直接转交。
  return bind(bind_addrs.legacy_addr(), std::move(public_addrs));
}

