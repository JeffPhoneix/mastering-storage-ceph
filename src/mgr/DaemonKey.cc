#include "DaemonKey.h"

#include <ostream>

// 从调用者传入的守护进程标识中分离服务类型和实例名。
std::pair<DaemonKey, bool> DaemonKey::parse(const std::string& s)
{
  // 只取第一个点号，使实例名中的其余点号原样保留。
  auto p = s.find('.');
  // 缺少分隔符时返回空键和失败标志，调用方可在查询索引前退出。
  if (p == s.npos) {
    return {{}, false};
  } else {
    // 即使某一段为空也返回成功，这一步只检查分隔符。
    return {DaemonKey{s.substr(0, p), s.substr(p + 1)}, true};
  }
}

// 为按守护进程键组织的有序容器提供统一排序。
bool operator<(const DaemonKey& lhs, const DaemonKey& rhs)
{
  // 类型靠前时已能确定顺序，无需比较实例名。
  if (int cmp = lhs.type.compare(rhs.type); cmp < 0) {
    return true;
  // 类型靠后时实例名不会改变比较结果。
  } else if (cmp > 0) {
    return false;
  } else {
    // 同类型按字符串比较，因此编号 10 会排在 2 前面。
    return lhs.name < rhs.name;
  }
}

// 直接向流写入带类型前缀的名称，供告警列出来源。
std::ostream& operator<<(std::ostream& os, const DaemonKey& key)
{
  return os << key.type << '.' << key.name;
}

namespace ceph {
// 生成与流输出一致的键，供 Python 模块区分同名的不同服务。
std::string to_string(const DaemonKey& key)
{
  return key.type + '.' + key.name;
}
}

