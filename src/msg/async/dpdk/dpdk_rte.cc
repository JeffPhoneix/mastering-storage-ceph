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

#include <bitset>

#include <rte_config.h>
#include <rte_common.h>
#include <rte_ethdev.h>
#include <rte_version.h>

#include "include/str_map.h"

#include "DPDK.h"
#include "dpdk_rte.h"

namespace dpdk {

  // 为 EAL 的可写参数数组保留独立字符存储。
  static inline std::vector<char> string2vector(std::string str) {
    auto v = std::vector<char>(str.begin(), str.end());
    // 补齐 C 字符串终止符，避免读取越过参数末端。
    v.push_back('\0');
    return v;
  }

  // 统计掩码中置位的逻辑核数。
  static int bitcount(unsigned long long n)
  {
    return std::bitset<CHAR_BIT * sizeof(n)>{n}.count();
  }

  // 将已验证的单个十六进制字符换算为所选核数。
  static int hex2bitcount(unsigned char c)
  {
    int val;

    // 十进制数字直接减去零字符，字母从十开始计值。
    if (isdigit(c))
      val = c - '0';
    else if (isupper(c))
      val = c - 'A' + 10;
    else
      val = c - 'a' + 10;
    // 每一位十六进制数最多贡献四个核。
    return bitcount(val);
  }

  // 逐字符统计以支持超出单个机器字宽的核掩码。
  static int coremask_bitcount(const char *buf)
  {
    int count = 0;

    // 跳过可选的大小写十六进制前缀。
    if (buf[0] == '0' && 
        ((buf[1] == 'x') || (buf[1] == 'X')))
      buf += 2;

    // 扫到终止符为止，空串或仅有前缀会得到零。
    for (int i = 0; buf[i] != '\0'; i++) {
      char c = buf[i];
      // 遇到非法字符立即拒绝整份配置。
      if (isxdigit(c) == 0)
        return -EINVAL;
      // 各位表示互不重叠的四个核，可直接累加。
      count += hex2bitcount(c);
    }
    return count;
  }

  // 进程首次成功初始化后，其他启动路径可跳过底层初始化。
  bool eal::rte_initialized = false;

  // 先检查配置，再等待专用线程发布启动结果。
  int eal::start()
  {
    // 同一实例后续启动工作核时复用现有线程。
    if (initialized) {
      return 1;
    }

    // 用局部完成位区分尚未返回和初始化失败。
    bool done = false;
    auto coremask = cct->_conf.get_val<std::string>("ms_dpdk_coremask");
    // 按选中核的数量校验，最高核编号不能代表可用数量。
    int coremaskbit = coremask_bitcount(coremask.c_str());

    // 无有效核或少于异步工作线程数时在线程创建前返回参数错误。
    if (coremaskbit <= 0
        || static_cast<uint64_t>(coremaskbit) < cct->_conf->ms_async_op_threads)
      return -EINVAL;

    // 把环境初始化和后续主核操作固定在同一条线程。
    t = std::thread([&]() {
      // TODO: Inherit these from the app parameters - "opts"
      // 组装程序名、核掩码和内存通道数，字符存储由线程局部容器持有。
      std::vector<std::vector<char>> args {
          string2vector("ceph"),
          string2vector("-c"), string2vector(cct->_conf.get_val<std::string>("ms_dpdk_coremask")),
          string2vector("-n"), string2vector(cct->_conf->ms_dpdk_memory_channel),
      };

      std::optional<std::string> hugepages_path;
      // 仅在显式配置目录时使用指定的大页路径。
      if (!cct->_conf->ms_dpdk_hugepages.empty()) {
        hugepages_path.emplace(cct->_conf->ms_dpdk_hugepages);
      }

      // If "hugepages" is not provided and DPDK PMD drivers mode is requested -
      // use the default DPDK huge tables configuration.
      // 指定目录时同时向 EAL 传递预估内存量。
      if (hugepages_path) {
        args.push_back(string2vector("--huge-dir"));
        args.push_back(string2vector(*hugepages_path));

        //
        // We don't know what is going to be our networking configuration so we
        // assume there is going to be a queue per-CPU. Plus we'll give a DPDK
        // 64MB for "other stuff".
        //
        unsigned int x;
        std::stringstream ss;
        // 这里的估算使用固定掩码的置位数，与启动时校验的配置掩码分开。
        ss << std::hex << "fffefffe";
        ss >> x;
        // 从字节右移二十位得到整 MiB。
        size_t size_MB = mem_size(bitcount(x)) >> 20;
        std::stringstream size_MB_str;
        size_MB_str << size_MB;

        args.push_back(string2vector("-m"));
        args.push_back(string2vector(size_MB_str.str()));
      // 未给目录但指定 PMD 时实际追加禁用大页参数。
      } else if (!cct->_conf->ms_dpdk_pmd.empty()) {
        args.push_back(string2vector("--no-huge"));
      }

      // 将设备允许列表拆成命令行参数，依次保留键和非空值。
      for_each_pair(cct->_conf.get_val<std::string>("ms_dpdk_devs_allowlist"), " ",
		    [&args] (std::string_view key, std::string_view val) {
		      args.push_back(string2vector(std::string(key)));
		      // 无值选项只占一个参数位置。
		      if (!val.empty()) {
                        args.push_back(string2vector(std::string(val)));
                      }
		    });

      std::string rte_file_prefix;
      // 用 Ceph 实体名区分 EAL 运行文件的前缀。
      rte_file_prefix = "rte_";
      rte_file_prefix += cct->_conf->name.to_str();
      args.push_back(string2vector("--file-prefix"));
      args.push_back(string2vector(rte_file_prefix));

      std::vector<char*> cargs;

      // 在参数存储组装完成后再收集裸指针供初始化调用。
      for (auto&& a: args) {
        cargs.push_back(a.data());
      }
      // 进程已经初始化时仍需进入本实例的任务循环。
      if (!rte_initialized) {
        /* initialise the EAL for all */
        // 底层返回负值表示初始化失败。
        int ret = rte_eal_init(cargs.size(), cargs.data());
	if (ret < 0) {
          // 持锁发布完成位并唤醒启动者，保留 initialized 为假。
          std::unique_lock locker(lock);
          done = true;
          cond.notify_all();
          // 线程返回值不会透传给 start 的调用者。
          return ret;
	}
        // 仅在底层成功后标记进程已初始化。
        rte_initialized = true;
      }

      // 与启动方共用锁，一起发布可用状态和完成位。
      std::unique_lock locker(lock);
      initialized = true;
      done = true;
      cond.notify_all();
      // 退出条件成立后不再继续轮询，停止前应先完成提交。
      while (!stopped) {
        // 空队列时释放锁休眠，唤醒后在锁内复查队列和退出条件。
        cond.wait(locker, [this] { return !funcs.empty() || stopped; });
        // 即使因停止被唤醒，本轮仍可能取出一个已有任务。
        if (!funcs.empty()) {
          // 先移走队首闭包，再移除队列节点。
          auto f = std::move(funcs.front());
          funcs.pop_front();
          // 回调持锁执行，不能在回调内再次同步提交给本线程。
          f();
          // 回调已置位对应的完成标志，唤醒各提交者自行核对。
          cond.notify_all();
        }
      }
    });
    // 启动方持同一把锁检查结果，等待期间允许新线程发布状态。
    std::unique_lock locker(lock);
    cond.wait(locker, [&] { return done; });
    // 线程内的 EAL 初始化失败返回 -EIO，DPDKStack::spawn_worker 遇到负值会中止进程。
    return initialized ? 0 : -EIO;
  }

  // 估算队列对内存池与额外预留的总字节数。
  size_t eal::mem_size(int num_cpus)
  {
    size_t memsize = 0;
    //
    // PMD mempool memory:
    //
    // We don't know what is going to be our networking configuration so we
    // assume there is going to be a queue per-CPU.
    //
    // 每个假定的核计入一份队列对对象池开销。
    memsize += num_cpus * qp_mempool_obj_size();

    // Plus we'll give a DPDK 64MB for "other stuff".
    // 再为队列以外的用途预留 64 MiB。
    memsize += (64UL << 20);

    return memsize;
  }

  // join_worker 等待编号 i+1 的核返回后，若 i+1 等于工作线程数就调用这里。
  void eal::stop()
  {
    // 只允许已启动且尚未停止的实例进入这里。
    assert(initialized);
    assert(!stopped);
    // 退出标志在锁外写入，与主循环持锁读取之间需留意同步。
    stopped = true;
    // 通知可能正在等待任务的主线程。
    cond.notify_all();
    // 等待主循环实际退出后才返回。
    t.join();
  }

} // namespace dpdk
