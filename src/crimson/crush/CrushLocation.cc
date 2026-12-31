// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CrushLocation.h"

#include <vector>
#include <boost/algorithm/string/trim.hpp>
#include <seastar/util/process.hh>
#include <seastar/util/later.hh>

#include "crush/CrushWrapper.h"
#include "crimson/common/log.h"
#include "crimson/common/config_proxy.h"

static seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_crush);
}

using namespace crimson::common;

namespace crimson::crush {

// 显式位置可在调用分片上同步解析，无需等待外部进程。
seastar::future<> CrushLocation::update_from_conf()
{
  // 从当前分片的配置代理取出位置文本，空串表示本次不更新。
  auto crush_location = local_conf().get_val<std::string>("crush_location");
  if (crush_location.length()) {
    // 只尝试这一份配置，格式错误也不会转去执行钩子。
    _parse(crush_location);
  }

  // 解析错误只记日志，已就绪的 future 不表示位置一定改变。
  return seastar::now();
}

// 先在临时表中解析所有条目，避免后面的坏条目让前面的部分结果生效。
void CrushLocation::_parse(const std::string& s)
{
  std::multimap<std::string, std::string> new_crush_location;
  std::vector<std::string> lvec;
  // 跳过连续的分号、逗号、空格和制表符，保留等号供下一步拆分。
  get_str_vec(s, ";, \t", lvec);
  // 每项按首个等号拆分，缺等号或值为空会返回负错误码，同名键可重复。
  int r = CrushWrapper::parse_loc_multimap(lvec, &new_crush_location);
  if (r < 0) {
    // 记录当前仍生效的位置，返回时丢弃临时表中已解析的条目。
    logger().error("CrushWrapper::parse_loc_multimap error, keeping original\
      crush_location {}", *this);
    return;
  }

  // 没有任何条目也算解析成功，此时交换会清空旧位置。
  loc.swap(new_crush_location);
  logger().info("{}: crush_location is {}", __func__, *this);
  return;
}

// 把路径检查、启动、读取和等待退出串成一个 future，供启动协程等待。
seastar::future<> CrushLocation::update_from_hook()
{
  auto crush_location_hook = local_conf().get_val<std::string>("crush_location_hook");
  // 单独调用刷新接口时，未配置钩子就原样返回，不生成默认位置。
  if (crush_location_hook.length() == 0)
    return seastar::now();

  // 首次检查使用刚取得的路径，后续回调捕获的是对象指针，路径会从本分片配置重读。
  return seastar::file_exists(
    crush_location_hook
  ).then([this] (bool result) {
    // 已指定的钩子不存在时让启动协程收到异常，跳过后续权限检查和执行。
    if (!result) {
      std::stringstream errmsg;
      errmsg << "the user define crush location hook: "
             << local_conf().get_val<std::string>("crush_location_hook")
             << " is not exists.";
      logger().error("{}", errmsg.str());
      throw std::runtime_error(errmsg.str());
    }

    // 路径存在仍需检查执行权限，检查通过后启动进程本身也可能失败。
    return seastar::file_accessible(
      local_conf().get_val<std::string>("crush_location_hook"),
      seastar::access_flags::execute
    ).then([this] (bool result) {
      // 无执行权限时直接使返回的 future 失败，保留当前位置。
      if (!result) {
        std::stringstream errmsg;
        errmsg << "the user define crush location hook: "
               << local_conf().get_val<std::string>("crush_location_hook")
               << " is not executable.";
        logger().error("{}", errmsg.str());
        throw std::runtime_error(errmsg.str());
      }

      // 以钩子路径为首个参数，再传集群名、守护进程编号和类型，让钩子识别当前实例。
      seastar::experimental::spawn_parameters params = {
        .argv = {
          local_conf().get_val<std::string>("crush_location_hook"),
          "--cluster",
          local_conf()->cluster,
          "--id",
          local_conf()->name.get_id(),
          "--type",
          local_conf()->name.get_type_str()
        }
      };
      // 移交参数并异步创建子进程，创建成功仅表示可以开始读取输出。
      return seastar::experimental::spawn_process(
        local_conf().get_val<std::string>("crush_location_hook"),
        std::move(params)
      ).then([this] (auto process) {
        // 先取得标准输出流，再把进程和流一起移入异步作用域。
        auto stdout = process.cout();
        // 在内部 future 完成前保有这两个对象，使后续回调能按引用等待进程。
        return seastar::do_with(
          std::move(process),
          std::move(stdout),
          [this](auto& process, auto& stdout)
        {
          // 这里只读一次，后续解析只看本次返回的数据块，没有循环读到流末尾。
          return stdout.read().then([] (seastar::temporary_buffer<char> buf) {
            // 按实际字节数复制临时缓冲区，去掉输出两端的空白和换行。
            auto out = std::string(buf.get(), buf.size());
            boost::algorithm::trim_if(out, boost::algorithm::is_any_of(" \n\r\t"));
            // 将独立持有的文本交给下一步，缓冲区可随当前回调销毁。
            return seastar::make_ready_future<std::string>(std::move(out));
          }).then([&process, this] (auto out) {
            // 读到输出尚不能采用，移动捕获文本以跨过退出等待，此处没有设置超时。
            return process.wait(
            ).then([out = std::move(out), this] (auto wstatus) {
              // 先辨别信号终止，避免把信号编号当作正常退出码。
              auto* exit_signal = std::get_if<seastar::experimental::process::wait_signaled>(&wstatus);
              if (exit_signal != nullptr) {
                // 即使已有输出也丢弃，异常携带终止信号并沿回调链上报。
                std::stringstream errmsg;
                errmsg << "the user define crush location hook: "
                       << local_conf().get_val<std::string>("crush_location_hook")
                       << " terminated, terminated signal is "
                       << exit_signal->terminating_signal;
                logger().error("{}", errmsg.str());
                throw std::runtime_error(errmsg.str());
              }

              // 排除信号终止后读取退出码，非零表示钩子自行报告失败。
              auto* exit_status = std::get_if<seastar::experimental::process::wait_exited>(&wstatus);
              if (exit_status->exit_code != 0) {
                std::stringstream errmsg;
                errmsg << "the user define crush location hook: "
                       << local_conf().get_val<std::string>("crush_location_hook")
                       << " execute failed, exit_code is " << exit_status->exit_code;
                logger().error("{}", errmsg.str());
                throw std::runtime_error(errmsg.str());
              } else {
                // 仅在退出码为零时解析，空白输出经裁剪后会得到空位置表。
                _parse(out);
              }
              // 解析拒绝坏条目也会走到这里，调用方仍可用原位置组装命令。
              return seastar::now();
            });
          });
        });
      });
    });
  });
}

// 启动时按配置是否非空选择来源，选定后直接返回该路径的完成结果。
seastar::future<> CrushLocation::init_on_startup()
{
  // 显式位置优先，即便同时配置了钩子也不会调用它。
  if (local_conf().get_val<std::string>("crush_location").length()) {
    return update_from_conf();
  }
  // 把钩子的异步结果交给 OSD 等待，执行异常不会触发默认位置分支。
  if (local_conf().get_val<std::string>("crush_location_hook").length()) {
    return update_from_hook();
  }

  // start with a sane default
  // 两项配置都为空时读取系统主机名，额外留一个字节给字符串结束符。
  char hostname[HOST_NAME_MAX + 1];
  int r = gethostname(hostname, sizeof(hostname));
  // 获取失败仍用固定占位名构造主机层级。
  if (r < 0)
    strcpy(hostname, "unknown_host");
  // use short hostname
  // 只在首个点号处截断，未带域名的主机名保持原样。
  for (unsigned i=0; hostname[i]; ++i) {
    if (hostname[i] == '.') {
      hostname[i] = '\0';
      break;
    }
  }

  // 重建默认位置前清除所有旧层级，避免混入原先的机架等条目。
  loc.clear();
  // 用短主机名指定主机桶，并将根桶固定为 default。
  loc.insert(std::make_pair<std::string, std::string>("host", hostname));
  loc.insert(std::make_pair<std::string, std::string>("root", "default"));
  // 此时本地位置已备好，后续由 OSD 另行向监视器提交命令。
  return seastar::now();
}

// 按值交出所有层级及重复键，调用方无需持有内部容器的引用。
std::multimap<std::string,std::string> CrushLocation::get_location() const
{
  return loc;
}

// OSD 将此输出直接嵌入 create-or-move 命令的 args 数组。
std::ostream& operator<<(std::ostream& os, const CrushLocation& loc)
{
  bool first = true;
  // 按多重映射的键序遍历位置副本，空表不写任何内容，外层数组即为空。
  for (auto& [type, pos] : loc.get_location()) {
    // 从第二项起才在项前写分隔符，末项后不留逗号。
    if (first) {
      first = false;
    } else {
      os << ", ";
    }
    // 每个类型和桶名组成一个带引号的参数，内部字符按原样写出。
    os << '"' << type << '=' << pos << '"';
  }
  return os;
}

}
