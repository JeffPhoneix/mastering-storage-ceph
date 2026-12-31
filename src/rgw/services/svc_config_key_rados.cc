// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_config_key_rados.h"

#include "driver/rados/rgw_tools.h"

using std::string;

// 服务只借用集群连接，销毁时无需自行关闭。
RGWSI_ConfigKey_RADOS::~RGWSI_ConfigKey_RADOS(){}

// 启动时评估允许使用的认证方法和连接模式。
int RGWSI_ConfigKey_RADOS::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 只要存在非安全选项就记录风险，无法据此判断某次连接实际采用的模式。
  maybe_insecure_mon_conn = !rgw_check_secure_mon_conn(dpp);

  // 风险标记供后续告警使用，不阻止启动。
  return 0;
}

// 同一服务实例对可能泄露敏感配置的连接设置只告警一次。
void RGWSI_ConfigKey_RADOS::warn_if_insecure()
{
  // 安全配置直接短路，不消耗首次告警机会。
  if (!maybe_insecure_mon_conn ||
      // 原子置位并检查旧值，使并发读取中只有首次置位者继续。
      warned_insecure.test_and_set()) {
    return;
  }

  string s = ("rgw is configured to optionally allow insecure connections to "
	      "the monitors (auth_supported, ms_mon_client_mode), ssl "
	      "certificates stored at the monitor configuration could leak");

  // 集群告警只描述配置风险，不包含读取到的值。
  rgw_clog_warn(rados, s);

  lderr(ctx()) << __func__ << "(): WARNING: " << s << dendl;
}

// 通过监视器的配置键接口读取指定值。
int RGWSI_ConfigKey_RADOS::get(const string& key, bool secure,
			       bufferlist *result)
{
  // 将键名放入命令参数，响应内容由调用方的缓冲接收。
  string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" + key + "\""
    "}";

  // 同步取得命令结果，不请求额外的文本状态输出。
  int ret = rados->mon_command(std::move(cmd), {}, result, nullptr);
  // 命令失败时原样返回错误，不触发敏感值读取告警。
  if (ret < 0) {
    return ret;
  }

  // 标为敏感的读取成功后才检查风险，此标志不改变连接模式。
  if (secure) {
    // 告警不会撤回已返回到缓冲区的配置值。
    warn_if_insecure();
  }

  return 0;
}
