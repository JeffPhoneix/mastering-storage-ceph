// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CrushLocation.h"
#include "CrushWrapper.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/SubProcess.h"
#include "include/common_fwd.h"
#include "include/compat.h"
#include "include/container_ios.h"
#include "include/str_list.h"

#include <boost/algorithm/string/trim.hpp>

#include <vector>

namespace ceph::crush {

// 配置变更时只处理显式位置，不重新执行启动时的来源选择。
int CrushLocation::update_from_conf()
{
  // 空字符串跳过解析，因此不会清掉此前从脚本或配置取得的位置。
  if (cct->_conf->crush_location.length())
    return _parse(cct->_conf->crush_location);
  return 0;
}

// 先在局部容器中解析所有层级，避免发布只含前几个字段的位置。
int CrushLocation::_parse(const std::string& s)
{
  std::multimap<std::string,std::string> new_crush_location;
  std::vector<std::string> lvec;
  // 分号、逗号、空格和制表符都能分隔相邻的类型和值对。
  get_str_vec(s, ";, \t", lvec);
  // 按首个等号拆分每一项，同一类型的多个名字都会保留。
  int r = CrushWrapper::parse_loc_multimap(lvec, &new_crush_location);
  // 缺少等号或值为空时丢弃临时结果，失败日志在取锁前读取原位置。
  if (r < 0) {
    lderr(cct) << "warning: crush_location '" << cct->_conf->crush_location
	       << "' does not parse, keeping original crush_location "
	       << loc << dendl;
    return -EINVAL;
  }
  // 与取快照共用同一把锁，让读者只能复制交换前或交换后的完整集合。
  std::lock_guard l(lock);
  // 旧集合转入局部变量，退出作用域时先解锁再销毁旧集合。
  loc.swap(new_crush_location);
  lgeneric_dout(cct, 10) << "crush_location is " << loc << dendl;
  return 0;
}

// 在位置锁外等待脚本，期间读者仍能使用已有位置。
int CrushLocation::update_from_hook()
{
  // 未指定脚本时直接成功，不主动生成默认路径。
  if (cct->_conf->crush_location_hook.length() == 0)
    return 0;
 
  // 这里只预查可读性，脚本能否执行还要看后续启动和退出状态。
  if (0 != access(cct->_conf->crush_location_hook.c_str(), R_OK)) {
    lderr(cct) << "the user define crush location hook: " << cct->_conf->crush_location_hook
               << " may not exist or can not access it" << dendl;
    // 该分支直接返回正的 errno，调用者判断失败时需覆盖非零值。
    return errno;
  }

  // 关闭标准输入，分别接收输出与错误流，超时参数以秒计。
  SubProcessTimed hook(
    cct->_conf->crush_location_hook.c_str(),
    SubProcess::CLOSE, SubProcess::PIPE, SubProcess::PIPE,
    cct->_conf->crush_location_hook_timeout);
  // 把集群名、实体编号和实体类型分开传入，供脚本区分同机进程。
  hook.add_cmd_args(
    "--cluster", cct->_conf->cluster.c_str(),
    "--id", cct->_conf->name.get_id().c_str(),
    "--type", cct->_conf->name.get_type_str(),
    NULL);
  // 启动成功后还要读取输出并回收子进程，位置此时尚未更新。
  int ret = hook.spawn();
  // 启动失败直接传回错误，无需进入管道读取阶段。
  if (ret != 0) {
    lderr(cct) << "error: failed run " << cct->_conf->crush_location_hook << ": "
	       << hook.err() << dendl;
    return ret;
  }

  ceph::buffer::list bl;
  // 只向标准输出管道请求最多 100 KiB 的位置文本。
  ret = bl.read_fd(hook.get_stdout(), 100 * 1024);
  // 读取失败时补取标准错误用于排查，仍要继续等待子进程结束。
  if (ret < 0) {
    lderr(cct) << "error: failed read stdout from "
	       << cct->_conf->crush_location_hook
	       << ": " << cpp_strerror(-ret) << dendl;
    ceph::buffer::list err;
    err.read_fd(hook.get_stderr(), 100 * 1024);
    lderr(cct) << "stderr:\n";
    err.hexdump(*_dout);
    *_dout << dendl;
  }

  // 非零退出统一报参数错误，优先于先前保存的读取错误。
  if (hook.join() != 0) {
    lderr(cct) << "error: failed to join: " << hook.err() << dendl;
    return -EINVAL;
  }

  // 脚本正常结束后仍需排除读取失败，避免解析残缺数据。
  if (ret < 0)
    return ret;

  std::string out;
  // 仅复制实际读到的字节，再去掉脚本输出末尾的换行和空白。
  bl.begin().copy(bl.length(), out);
  boost::algorithm::trim_right_if(out, boost::algorithm::is_any_of(" \n\r\t"));
  // 空输出也会送入解析器，空字段列表可替换掉原位置。
  return _parse(out);
}

// 启动时按来源是否配置选择一条路径，选中后直接返回其结果。
int CrushLocation::init_on_startup()
{
  // 显式位置优先，即便解析失败也不会继续调用脚本。
  if (cct->_conf->crush_location.length()) {
    return update_from_conf();
  }
  // 仅在缺少显式位置时调用脚本，失败不会落入默认路径。
  if (cct->_conf->crush_location_hook.length()) {
    return update_from_hook();
  }

  // start with a sane default
  char hostname[HOST_NAME_MAX + 1];
  // 两种来源都缺省时才查询本机名，查询失败仍给出占位主机。
  int r = gethostname(hostname, sizeof(hostname));
  if (r < 0)
    strcpy(hostname, "unknown_host");
  // use short hostname
  // 遇到首个点就截断域名后缀，使主机层使用短名。
  for (unsigned i=0; hostname[i]; ++i) {
    if (hostname[i] == '.') {
      hostname[i] = '\0';
      break;
    }
  }
  // 在同一临界区清空旧值并补齐两层，避免读者只看到主机层。
  std::lock_guard l(lock);
  loc.clear();
  // 默认位置只声明主机和根，未推测机架等中间层级。
  loc.insert(std::make_pair<std::string,std::string>("host", hostname));
  loc.insert(std::make_pair<std::string,std::string>("root", "default"));
  return 0;
}

// 复制当前位置供调用者缓存，后续刷新不会改动已返回的副本。
std::multimap<std::string,std::string> CrushLocation::get_location() const
{
  // 返回值构造完成后才释放锁，复制期间写方不能交换容器。
  std::lock_guard l(lock);
  return loc;
}

std::ostream& operator<<(std::ostream& os, const CrushLocation& loc)
{
  bool first = true;
  for (auto& [type, pos] : loc.get_location()) {
    if (first) {
      first = false;
    } else {
      os << ", ";
    }
    os << '"' << type << '=' << pos << '"';
  }
  return os;
}

}
