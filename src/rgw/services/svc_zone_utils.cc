// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_zone_utils.h"
#include "svc_zone.h"

#undef FMT_HEADER_ONLY
#define FMT_HEADER_ONLY 1
#include <fmt/format.h>

#include "rgw_zone.h"

using namespace std;

// 在服务启动阶段准备可跨请求复用的事务号部分。
int RGWSI_ZoneUtils::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 此时才从已接入的集群句柄和站点配置取值。
  init_unique_trans_id_deps();

  return 0;
}

// 用客户端实例号、站点名和组名标识当前网关所在位置。
string RGWSI_ZoneUtils::gen_host_id() {
  /* uint64_t needs 16, two '-' separators and a trailing null */
  return fmt::format("{}-{}-{}", rados->get_instance_id(),
		     zone_svc->get_zone().name,
		     zone_svc->get_zonegroup().get_name());
}

// 在站点和客户端实例范围内使用调用方给出的序号。
string RGWSI_ZoneUtils::unique_id(uint64_t unique_num)
{
  // 以点号分隔三个字段，同一实例内的去重依赖调用方分配不同序号。
  return fmt::format("{}.{}.{}",
		     zone_svc->get_zone_params().get_id(),
		     rados->get_instance_id(),
		     unique_num);
}

// 预先构造事务号中跟在时间戳之后的可选部分。
void RGWSI_ZoneUtils::init_unique_trans_id_deps() {
  // 连同前导分隔符一起编码，避免站点名中的特殊字符直接进入事务号。
  url_encode(fmt::format("-{}-{}",
			 rados->get_instance_id(),
			 zone_svc->get_zone().name),
	     trans_id_suffix);
}

/* In order to preserve compatibility with Swift API, transaction ID
 * should contain at least 32 characters satisfying following spec:
 *  - first 21 chars must be in range [0-9a-f]. Swift uses this
 *    space for storing fragment of UUID obtained through a call to
 *    uuid4() function of Python's uuid module;
 *  - char no. 22 must be a hyphen;
 *  - at least 10 next characters constitute hex-formatted timestamp
 *    padded with zeroes if necessary. All bytes must be in [0-9a-f]
 *    range;
 *  - last, optional part of transaction ID is any url-encoded string
 *    without restriction on length. */
// 为本次请求拼出兼容 Swift 的事务号。
string RGWSI_ZoneUtils::unique_trans_id(const uint64_t unique_num) {
  char buf[41]; /* 2 + 21 + 1 + 16 (timestamp can consume up to 16) + 1 */
  // 取当前 Unix 时间的秒数，同一秒内仍靠请求序号区分。
  time_t timestamp = time(NULL);

  // 在 tx 后将序号补足至二十一位十六进制数，时间戳至少占十位。
  snprintf(buf, sizeof(buf), "tx%021llx-%010llx",
           (unsigned long long)unique_num,
           (unsigned long long)timestamp);

  // 追加启动时编码好的后缀，无需逐请求重复查询站点。
  return string(buf) + trans_id_suffix;
}

