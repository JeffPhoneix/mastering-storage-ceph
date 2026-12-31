// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * The parts of rgw::AppMain that use the tcmalloc heap profiler.
 *
 * This file is built into the radosgw executable only, not into librgw.
 * perfglue/heap_profiler links libtcmalloc, and librgw must not make the
 * programs that load it (nfs-ganesha, samba) link it too.
 */

#include <condition_variable>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "common/admin_socket.h"
#include "common/ceph_context.h"
#include "common/cmdparse.h"
#include "common/config.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "perfglue/heap_profiler.h"
#include "rgw_main.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using TOPNSPC::common::cmd_getval;

namespace {

class RGWHeapProfilerHook : public AdminSocketHook {
public:
  int call(std::string_view command,
	   const cmdmap_t& cmdmap,
	   const ceph::buffer::list&,
	   ceph::Formatter*,
	   std::ostream& errss,
	   ceph::buffer::list& out) override {
    if (!ceph_using_tcmalloc()) {
      errss << "not using tcmalloc";
      return -EOPNOTSUPP;
    }
    string heapcmd;
    if (!cmd_getval(cmdmap, "heapcmd", heapcmd)) {
      errss << "unable to get value for command \"heap\"";
      return -EINVAL;
    }
    vector<string> cmd_vec;
    get_str_vec(heapcmd, cmd_vec);
    string value;
    if (cmd_getval(cmdmap, "value", value)) {
      cmd_vec.push_back(value);
    }
    ostringstream ss;
    ceph_heap_profiler_handle_command(cmd_vec, ss);
    out.append(ss.str());
    return 0;
  }
};

} // anonymous namespace

void rgw::AppMain::init_heap_profiler()
{
  ceph_heap_profiler_init();
  unregister_heap_profiler_hook();
  heap_profiler_hook = new RGWHeapProfilerHook();
  int r = g_ceph_context->get_admin_socket()->register_command(
    "heap "
    "name=heapcmd,type=CephChoices,strings="
    "dump|start_profiler|stop_profiler|release|get_release_rate|set_release_rate|stats "
    "name=value,type=CephString,req=false",
    heap_profiler_hook,
    "show heap usage info (available only if compiled with tcmalloc)");
  if (r < 0) {
    delete heap_profiler_hook;
    heap_profiler_hook = nullptr;
  }
}

// 在网关进程内启动后台内存归还线程，独立于管理套接字的堆分析命令。
void rgw::AppMain::init_heap_release()
{
  // 只有使用 tcmalloc 时才需要调用其页堆释放接口。
  if (!ceph_using_tcmalloc()) {
    return;
  }
  // 线程由主程序持有，退出清理时替换线程对象会请求停止并等待其结束。
  heap_releaser = std::jthread([dpp = dpp] (std::stop_token stop) {
    ceph_pthread_setname("rgw_heap_rel");
    // 互斥量和条件变量仅供当前线程可中断等待，不保护分配器内部状态。
    std::mutex mutex;
    std::condition_variable_any cond;
    // 等待期间释放这把局部锁，返回后重新持有。
    std::unique_lock lock{mutex};
    // 每轮边界检查停止请求，正在执行的释放调用会先返回。
    while (!stop.stop_requested()) {
      // re-read every pass so it can be changed at runtime; 0 disables
      // 每次按秒重新取配置，运行时调整在后续轮次生效。
      const auto interval = g_conf().get_val<std::chrono::seconds>(
          "rgw_heap_release_interval");
      // 间隔为零只跳过本轮释放，线程仍定期醒来检查配置。
      if (interval.count()) {
        // 读取本轮目标字节数，零表示请求释放全部可归还内存。
        const uint64_t bytes = g_conf().get_val<Option::size_t>(
            "rgw_heap_release_bytes");
        // memory handed back to the OS has to be faulted in again when it is
        // reused, so only make a pass once a full pass's worth is free
        size_t free_bytes = 0;
        // 仅当目标非零、查询成功且空闲字节不足时跳过本轮。
        if (bytes &&
            ceph_heap_get_numeric_property("tcmalloc.pageheap_free_bytes",
                                           &free_bytes) &&
            free_bytes < bytes) {
          ldpp_dout(dpp, 20) << "not releasing tcmalloc memory: " << free_bytes
                             << " bytes free in page heap, below "
                             << bytes << dendl;
        // 目标为零、空闲量达到目标或属性查询失败都会进入释放分支。
        } else {
          ldpp_dout(dpp, 20) << "releasing free tcmalloc memory, "
                             << free_bytes << " bytes free in page heap"
                             << dendl;
          // 非零目标交给分配器按字节请求归还，未在此核对实际归还量。
          if (bytes) {
            ceph_heap_release_to_system(bytes);
          } else {
            // 零目标调用释放全部空闲内存的接口。
            ceph_heap_release_free_memory();
          }
        }
      }
      // 每轮至少等待一秒以避免禁用时空转，停止令牌可提前结束等待。
      cond.wait_for(lock, stop, std::max(interval, std::chrono::seconds(1)),
                    [] { return false; });
    }
  });
}
