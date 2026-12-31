/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#ifndef CEPH_DPDK_RTE_H_
#define CEPH_DPDK_RTE_H_


#include <condition_variable>
#include <mutex>
#include <thread>

#include <bitset>
#include <rte_config.h>
#include <rte_version.h>
#include <boost/program_options.hpp>

/*********************** Compat section ***************************************/
// We currently support only versions 2.0 and above.
#if (RTE_VERSION < RTE_VERSION_NUM(2,0,0,0))
#error "DPDK version above 2.0.0 is required"
#endif

#if defined(RTE_MBUF_REFCNT_ATOMIC)
#warning "CONFIG_RTE_MBUF_REFCNT_ATOMIC should be disabled in DPDK's " \
         "config/common_linuxapp"
#endif
/******************************************************************************/

namespace dpdk {

// DPDK Environment Abstraction Layer
// 为 DPDK 初始化和要求在主线程执行的调用保留专用线程。
class eal {
 public:
  // 每个逻辑核编号对应一个位，位数受编译期上限约束。
  using cpuset = std::bitset<RTE_MAX_LCORE>;
  // 借用 Ceph 配置以组装环境初始化参数。
  explicit eal(CephContext *cct) : cct(cct) {}
  // 首次成功返回零，本实例已启动返回一，负值表示失败。
  int start();
  // 在工作核回收后通知主线程退出并等待结束。
  void stop();
  // 同步等待主线程执行完传入函数，远程启动函数返回时工作核仍可运行。
  void execute_on_master(std::function<void()> &&f) {
    // 每个提交者单独记录完成状态，多个等待者共用条件变量。
    bool done = false;
    // 与主线程取任务共用互斥锁，防止追加与弹出交错。
    std::unique_lock<std::mutex> l(lock);
    // 队列闭包引用调用栈，必须等函数返回并置位后才能离开。
    funcs.emplace_back([&]() { f(); done = true; });
    // 唤醒主线程，也可能同时唤醒其他提交者。
    cond.notify_all();
    // 等待时释放队列锁，重新持锁后只检查自己的完成位。
    while (!done)
      cond.wait(l);
  }
  /**
   * Returns the amount of memory needed for DPDK
   * @param num_cpus Number of CPUs the application is going to use
   *
   * @return
   */
  // 按每核一个队列对估算内存字节数。
  size_t mem_size(int num_cpus);
  // 跨实例共享的 EAL 初始化标志，实例锁无法串行化不同实例的启动。
  static bool rte_initialized;
 private:
  // 配置上下文需覆盖主线程读取参数的阶段。
  CephContext *cct;
  // 本实例主线程已完成启动，区别于进程级初始化标志。
  bool initialized = false;
  // 主循环的退出条件，stop 写入时未持下方互斥锁。
  bool stopped = false;
  // 持有初始化和消费任务的线程，最终由 stop 回收。
  std::thread t;
  // 协调启动结果、任务队列和提交者完成位。
  std::mutex lock;
  // 启动、任务到达、回调结束和退出共用唤醒通道。
  std::condition_variable cond;
  // 按提交顺序保存尚未执行的闭包。
  std::list<std::function<void()>> funcs;
};

} // namespace dpdk
#endif // CEPH_DPDK_RTE_H_
