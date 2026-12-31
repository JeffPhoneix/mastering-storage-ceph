// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>
#include <vector>
#include <cstring>
#include <map>

#include "common/async/context_pool.h"
#include "common/ceph_context.h"
#include "common/ceph_argparse.h"
#include "common/config.h"
#include "global/global_init.h"

#include "auth/KeyRing.h"
#include "mon/MonClient.h"

#include "mount.ceph.h"

using namespace std;

// 在降权子进程内提取挂载参数，已写入共享区的字段可独立使用。
extern "C" void mount_ceph_get_config_info(const char *config_file,
					   const char *name,
					   bool v2_addrs,
					   struct ceph_config_info *cci)
{
  int err;
  KeyRing keyring;
  CryptoKey secret;
  std::string secret_str;
  std::string monaddrs;
  // 带 client. 前缀的完整实体名同时决定配置节和密钥查找对象。
  vector<const char *> args = { "--name", name };
  bool first = true;

  // 未指定配置路径时让初始化流程按默认规则查找。
  if (config_file) {
    args.push_back("--conf");
    args.push_back(config_file);
  }

  /* Create CephContext */
  // 以客户端工具身份初始化，跳过守护进程动作和从监视器拉取配置。
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DAEMON_ACTIONS|CINIT_FLAG_NO_MON_CONFIG);
  auto& conf = cct->_conf;

  // 在读取挂载字段前应用环境变量覆盖的配置值。
  conf.parse_env(cct->get_module_type()); // environment variables override
  conf.apply_changes(nullptr);

  // 先写出配置中的集群标识，后续地址发现失败也能保留它。
  auto fsid = conf.get_val<uuid_d>("fsid");
  fsid.print(cci->cci_fsid);

  // 为临时 MonClient 提供一个执行上下文池。
  ceph::async::io_context_pool ioc(1);
  MonClient monc = MonClient(cct.get(), ioc);
  // 只构造初始监视器映射，无需建立会话等待集群下发新图。
  err = monc.build_initial_monmap();
  // 无法构图时仍可从本地配置独立取得密钥。
  if (err)
    goto scrape_keyring;

  // 按地址索引遍历，同一监视器的不同协议端点可以分别筛选。
  for (const auto& mon : monc.monmap.addr_mons) {
    auto& eaddr = mon.first;

    /*
     * Filter v1 addrs if we're running in ms_mode=legacy. Filter
     * v2 addrs for any other ms_mode.
     */
    // 父进程要求第二版地址时跳过所有非 msgr2 端点。
    if (v2_addrs) {
      if (!eaddr.is_msgr2())
	continue;
    } else {
      // 旧协议这一轮只接受明确标为 legacy 的端点。
      if (!eaddr.is_legacy())
	continue;
    }

    // 仅保留挂载所需的 IP 和端口，协议已在上一步选定。
    std::string addr = eaddr.ip_n_port_to_str();
    /* If this will overrun cci_mons, stop here */
    // 按字节预留分隔符和结束符，空间不足就停在上一个完整端点。
    if (monaddrs.length() + 1 + addr.length() + 1 > sizeof(cci->cci_mons))
      break;

    // 首个入选地址前不加逗号，被过滤的地址不占位置。
    if (first)
      first = false;
    else
      monaddrs += ",";

    monaddrs += addr;
  }

  // 没有匹配端点时保留共享区的空串，让父进程决定是否换协议。
  if (monaddrs.length())
    strcpy(cci->cci_mons, monaddrs.c_str());
  else
    mount_ceph_debug("Could not discover monitor addresses\n");

scrape_keyring:
  {
    CachedStackStringStream css;
    // 依配置优先选用内联密钥、密钥文件或密钥环来加载凭据。
    int keyload = keyring.from_ceph_context(cct.get(), css.get());
    // 加载失败只结束凭据提取，已写出的地址和集群标识仍有效。
    if (keyload < 0) {
      mount_ceph_debug("loading key failed: %s\n", css->strv().data());
      return;
    }
  }

  // 即使密钥环加载成功，也可能没有本次挂载身份对应的条目。
  if (!keyring.get_secret(conf->name, secret)) {
    mount_ceph_debug("keyring.get_secret failed\n");
    return;
  }

  // 转成与挂载选项一致的 Base64 文本供父进程使用。
  secret.encode_base64(secret_str);

  // 连同结束符放不下就放弃整把密钥，避免交出截断的编码。
  if (secret_str.length() + 1 > sizeof(cci->cci_secret)) {
    mount_ceph_debug("secret is too long\n");
    return;
  }
  // 将编码文本连同结束符写入共享区，供父进程在子进程退出后复制。
  strcpy(cci->cci_secret, secret_str.c_str());
}
