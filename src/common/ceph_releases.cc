#include "ceph_releases.h"

#include <ostream>

#include "ceph_ver.h"
#include "include/ceph_features.h"

// 流输出与名称反查共用同一张发行版名称表。
std::ostream& operator<<(std::ostream& os, const ceph_release_t r)
{
  return os << ceph_release_name(static_cast<int>(r));
}

// 本地升级目标取编译期版本，与集群当前要求的版本分开。
ceph_release_t ceph_release()
{
  return ceph_release_t{CEPH_RELEASE};
}

// 监视器用指定发行版的服务端特性掩码检查 OSD 是否具备加入条件。
uint64_t ceph_release_server_feature(ceph_release_t r)
{
  // 每个已映射版本返回对应完整掩码，调用方检查其中所有位。
  switch (r) {
  case ceph_release_t::kraken:
    return CEPH_FEATUREMASK_SERVER_KRAKEN;
  case ceph_release_t::luminous:
    return CEPH_FEATUREMASK_SERVER_LUMINOUS;
  case ceph_release_t::mimic:
    return CEPH_FEATUREMASK_SERVER_MIMIC;
  case ceph_release_t::nautilus:
    return CEPH_FEATUREMASK_SERVER_NAUTILUS;
  case ceph_release_t::octopus:
    return CEPH_FEATUREMASK_SERVER_OCTOPUS;
  case ceph_release_t::pacific:
    return CEPH_FEATUREMASK_SERVER_PACIFIC;
  case ceph_release_t::quincy:
    return CEPH_FEATUREMASK_SERVER_QUINCY;
  case ceph_release_t::reef:
    return CEPH_FEATUREMASK_SERVER_REEF;
  case ceph_release_t::squid:
    return CEPH_FEATUREMASK_SERVER_SQUID;
  case ceph_release_t::tentacle:
    return CEPH_FEATUREMASK_SERVER_TENTACLE;
  case ceph_release_t::umbrella:
    return CEPH_FEATUREMASK_SERVER_UMBRELLA;
  case ceph_release_t::vampire:
    return CEPH_FEATUREMASK_SERVER_VAMPIRE;
  // 较早或未列出的版本不在此处增加服务端特性要求。
  default:
    return 0;
  }
}

// 将配置或命令中的发行版字符串转换为协议枚举。
ceph_release_t ceph_release_from_name(std::string_view s)
{
  // 从上界哨兵开始，先递减再比较以排除哨兵本身。
  ceph_release_t r = ceph_release_t::max;
  // 由新到旧遍历所有已命名的正式版本。
  while (--r != ceph_release_t::unknown) {
    // 按标准名称精确匹配，不转换大小写。
    if (s == to_string(r)) {
      return r;
    }
  }
  // 未命中时交给调用方判断未知版本是否可接受。
  return ceph_release_t::unknown;
}

// 以记录版本为起点限制一次向前升级的跨度。
bool can_upgrade_from(ceph_release_t from_release,
                      std::string_view from_release_name,
                      std::ostream& err)
{
  // 缺少已知起点时直接放行，无法据此确认实际跨度。
  if (from_release == ceph_release_t::unknown) {
    // cannot tell, but i am optimistic
    return true;
  }
  // 起点之后第二个发行版仍在允许范围内。
  const ceph_release_t cutoff{static_cast<uint8_t>(static_cast<uint8_t>(from_release) + 2)};
  // 比较目标为安装的二进制版本。
  const auto to_release = ceph_release();
  // 只有目标严格超过上界才拒绝，未在这里检查降级。
  if (cutoff < to_release) {
    // 错误中保留记录字段名，便于区分监视器和存储守护进程的版本来源。
    err << "recorded " << from_release_name << " "
        << to_integer<int>(from_release) << " (" << from_release << ") "
        << "is more than two releases older than installed "
        << to_integer<int>(to_release) << " (" << to_release << "); "
        << "you can only upgrade 2 releases at a time\n"
        << "you should first upgrade to ";
    auto release = from_release;
    // 逐个列出起点之后可先升级到的两个版本。
    while (++release <= cutoff) {
      err << to_integer<int>(release) << " (" << release << ")";
      if (release < cutoff) {
        err << " or ";
      } else {
        err << "\n";
      }
    }
    // 已给出中间版本建议，由调用方停止本次升级。
    return false;
  } else {
    // 未跨越上界时通过这一项检查。
    return true;
  }
}
