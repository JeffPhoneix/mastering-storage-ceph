// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>

#include "rgw_client_io.h"
#include "rgw_crypt.h"
#include "rgw_crypt_sanitize.h"
#define dout_subsys ceph_subsys_rgw

namespace rgw {
namespace io {

// 从最外层客户端启动一次请求环境初始化。
[[nodiscard]] int BasicClient::init(CephContext *cct) {
  // 经过装饰器逐层转交，由具体前端填充请求环境。
  int init_error = init_env(cct);

  // 保留前端错误码，避免继续读取未成功初始化的环境。
  if (init_error != 0)
    return init_error;

  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    const auto& env_map = get_env().get_map();

    for (const auto& iter: env_map) {
      rgw::crypt_sanitize::env x{iter.first, iter.second};
      ldout(cct, 20) << iter.first << "=" << (x) << dendl;
    }
  }
  // 将初始化结果交回请求分派入口。
  return init_error;
}

} /* namespace io */
} /* namespace rgw */
