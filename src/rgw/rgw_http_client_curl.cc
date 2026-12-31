// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_http_client_curl.h"
#include <mutex>
#include <curl/curl.h>

#include "rgw_common.h"

namespace rgw {
namespace curl {

// 该标记只约束本入口的全局初始化调用，句柄池另有生命周期。
std::once_flag curl_init_flag;

// 准备进程级 curl 环境，当前实现不按传入的前端配置分池。
void setup_curl([[maybe_unused]] boost::optional<const fe_map_t&> m) {
  // 并发进入时仅执行一次初始化，这里没有检查库的返回码。
  std::call_once(curl_init_flag, curl_global_init, CURL_GLOBAL_ALL);
  // 池的创建在一次性调用之外，调用方需协调启动次数。
  rgw_setup_saved_curl_handles();
}

// 出站管理线程停止后才可销毁其依赖的缓存。
void cleanup_curl() {
  // 先唤醒并等待清理线程释放所有空闲句柄。
  rgw_release_all_curl_handles();
  // 最后与本入口的全局初始化配对。
  curl_global_cleanup();
}

} /* namespace curl */
} /* namespace rgw */
