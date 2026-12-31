// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "numa.h"

#include <cstring>
#include <dirent.h> // for opendir()
#include <fcntl.h> // for open()
#include <unistd.h> // for close(), getpid()
#include <errno.h>
#include <iostream>

#include "include/stringify.h"
#include "common/safe_io.h"

using namespace std::literals;

using std::set;


// list
#if defined(__linux__)
// 从左到右消费内核风格的列表，每项直接修改调用者的位图。
int parse_cpu_set_list(const char *s,
		       size_t *cpu_set_size,
		       cpu_set_t *cpu_set)
{
  // 清除旧节点的置位，空输入不会进入循环更新上界。
  CPU_ZERO(cpu_set);
  // 每轮从当前项起点开始，末尾的逗号也会使下一轮直接结束。
  while (*s) {
    char *end;
    // 按十进制读首个编号，结束指针同时标出范围符或分隔符。
    int a = strtol(s, &end, 10);
    // 没读到数字时立即失败，先前各项的置位仍在。
    if (end == s) {
      return -EINVAL;
    }
    // 连字符要求再读一个端点，单号则直接置位。
    if (*end == '-') {
      s = end + 1;
      int b = strtol(s, &end, 10);
      // 缺少右端点时不提交本段。
      if (end == s) {
	return -EINVAL;
      }
      // 两端都包含在内，逆序区间会跳过整个循环。
      for (; a <= b; ++a) {
	CPU_SET(a, cpu_set);
      }
      // 正序时循环退出值为右端点加一，每段都覆盖此前的扫描上界。
      *cpu_set_size = a;
    } else {
      // 重复编号只会设置同一位。
      CPU_SET(a, cpu_set);
      // 例如输入 7,1 会保留编号 7 的置位，但最终上界为 2。
      *cpu_set_size = a + 1;
    }
    // 数字后到达串尾就完成，否则必须由逗号引出下一项。
    if (*end == 0) {
      break;
    }
    // 非法分隔符在当前项写入后才报错。
    if (*end != ',') {
      return -EINVAL;
    }
    // 跳过分隔符，让下一次转换从新项开始。
    s = end + 1;
  }
  return 0;
}

// 将位图压缩成 OSD 上报节点 CPU 时使用的列表形式。
std::string cpu_set_to_str_list(size_t cpu_set_size,
				const cpu_set_t *cpu_set)
{
  std::string r;
  unsigned a = 0;
  while (true) {
    // 跳过未选中的编号，直到找到下一段的起点。
    while (a < cpu_set_size && !CPU_ISSET(a, cpu_set)) {
      ++a;
    }
    // 上界之前再无置位时结束，全空位图得到空串。
    if (a >= cpu_set_size) {
      break;
    }
    // 从已知起点的下一位开始寻找首个未置位的位置。
    unsigned b = a + 1;
    while (b < cpu_set_size && CPU_ISSET(b, cpu_set)) {
      ++b;
    }
    // 仅在已有输出时插入段间逗号。
    if (r.size()) {
      r += ",";
    }
    // 多个相邻编号共用一段，排他终点减一才是列表中的末号。
    if (b > a + 1) {
      r += stringify(a) + "-" + stringify(b - 1);
    } else {
      // 孤立的置位只输出一个编号。
      r += stringify(a);
    }
    // 下一轮从刚才的段尾之后找起。
    a = b;
  }
  return r;
}

// 把位图展开成监视器可逐个迭代的 CPU 编号。
std::set<int> cpu_set_to_set(size_t cpu_set_size,
			     const cpu_set_t *cpu_set)
{
  set<int> r;
  unsigned a = 0;
  while (true) {
    // 跳过空洞，避免将节点之外的编号加入集合。
    while (a < cpu_set_size && !CPU_ISSET(a, cpu_set)) {
      ++a;
    }
    // 到达排他上界后不再读取位图。
    if (a >= cpu_set_size) {
      break;
    }
    // 先找出从当前置位开始的连续区间右界。
    unsigned b = a + 1;
    while (b < cpu_set_size && CPU_ISSET(b, cpu_set)) {
      ++b;
    }
    // 逐个插入区间内的编号，结束时游标正好移到下一段搜索位置。
    while (a < b) {
      r.insert(a);
      ++a;
    }
  }
  return r;
}


// 读取指定节点的内核列表文件，沿用公共解析器的上界约定。
int get_numa_node_cpu_set(
  int node,
  size_t *cpu_set_size,
  cpu_set_t *cpu_set)
{
  // 用节点编号定位 sysfs 下该节点的逻辑 CPU 列表。
  std::string fn = "/sys/devices/system/node/node";
  fn += stringify(node);
  fn += "/cpulist";
  // 只读打开失败时还没有需要关闭的描述符。
  int fd = ::open(fn.c_str(), O_RDONLY);
  if (fd < 0) {
    return -errno;
  }
  char buf[1024];
  // 读取遇到中断会重试，返回值是实读字节数或负错误码。
  int r = safe_read(fd, &buf, sizeof(buf));
  // 读取失败时跳过解析，保留错误到统一关闭路径。
  if (r < 0) {
    goto out;
  }
  // 补终止符要求实读长度小于数组容量，读满时这里没有剩余空间。
  buf[r] = 0;
  // 从末尾去掉换行等空白，否则解析器会把它当成非法分隔符。
  while (r > 0 && ::isspace(buf[--r])) {
    buf[r] = 0;
  }
  // 将去尾的文本直接解析到调用者提供的两个输出中。
  r = parse_cpu_set_list(buf, cpu_set_size, cpu_set);
  // 解析失败也要关闭文件，不能把错误改成成功。
  if (r < 0) {
    goto out;
  }
  r = 0;
 out:
  // 打开成功后各路径在此归还描述符，返回值仍取自读取或解析。
  ::close(fd);
  return r;
}

// 收集一轮线程目录中的条目名，供关闭目录后逐一使用。
static int easy_readdir(const std::string& dir, std::set<std::string> *out)
{
  DIR *h = ::opendir(dir.c_str());
  // 目录打不开时将原因传回亲和性设置路径。
  if (!h) {
    return -errno;
  }
  struct dirent *de = nullptr;
  // 空指针结束枚举，此处没有区分目录读完与读取出错。
  while ((de = ::readdir(h))) {
    // 排除当前目录和父目录，它们都不对应线程。
    if (strcmp(de->d_name, ".") == 0 ||
	strcmp(de->d_name, "..") == 0) {
      continue;
    }
    // 在下一次读取可能复用目录项缓冲区前复制名称。
    out->insert(de->d_name);
  }
  // 只保留名称集合，释放本轮的目录句柄。
  closedir(h);
  return 0;
}

#ifdef HAVE_DPDK
// 按线程号读取内核线程名，供后续识别自行管理亲和性的工作线程。
static std::string get_task_comm(pid_t tid)
{
  static const char* comm_fmt = "/proc/self/task/%d/comm";
  char comm_name[strlen(comm_fmt) + 8];
  // 路径指向本进程中指定线程的名称文件。
  snprintf(comm_name, sizeof(comm_name), comm_fmt, tid);
  int fd = open(comm_name, O_CLOEXEC | O_RDONLY);
  // 线程已经退出等情况会得到空名，无法命中后面的前缀判断。
  if (fd == -1) {
    return "";
  }
  // see linux/sched.h
  static constexpr int TASK_COMM_LEN = 16;
  char name[TASK_COMM_LEN];
  // 读完即关闭描述符，后续只访问栈上的副本。
  ssize_t n = safe_read(fd, name, sizeof(name));
  close(fd);
  // 读取失败与打开失败一样回退为空名。
  if (n < 0) {
    return "";
  }
  assert(static_cast<size_t>(n) <= sizeof(name));
  // 访问末字节依赖非空读取，常见的行尾换行可直接替换为终止符。
  if (name[n - 1] == '\n') {
    name[n - 1] = '\0';
  } else {
    // 没有换行时还需要一个空位才能补终止符。
    name[n] = '\0';
  }
  return name;
}
#endif

// 先设置线程组首线程，再尽力覆盖枚举期间并发创建的线程。
int set_cpu_affinity_all_threads(size_t cpu_set_size, cpu_set_t *cpu_set)
{
  // first set my affinity
  // 这里使用进程号定位首线程，内核按字节读取掩码，OSD 传来的值却是编号上界。
  int r = sched_setaffinity(getpid(), cpu_set_size, cpu_set);
  // 首次设置失败就返回，尚未开始逐线程枚举。
  if (r < 0) {
    return -errno;
  }

  // make 2 passes here so that we (hopefully) catch racing threads creating
  // threads.
  // 每轮重新打开目录，第二轮只能捕捉到再次枚举时可见的线程。
  for (unsigned pass = 0; pass < 2; ++pass) {
    // enumerate all child threads from /proc
    std::set<std::string> ls;
    std::string path = "/proc/"s + stringify(getpid()) + "/task";
    // 先取得本轮名称集合，遍历期间线程仍可能退出。
    r = easy_readdir(path, &ls);
    // 枚举失败会中止后续设置，首线程的亲和性已经改变。
    if (r < 0) {
      return r;
    }
    // 每个名称对应一个待设置的线程号，集合也可能包含首线程。
    for (auto& i : ls) {
      pid_t tid = atoll(i.c_str());
      // 零会让系统调用选中调用线程，不能用作枚举得到的目标。
      if (!tid) {
	continue;  // wtf
      }
      #ifdef HAVE_DPDK
      // 启用 DPDK 时先查线程名，再决定是否交由其自身管理。
      std::string thread_name = get_task_comm(tid);
      static const char *dpdk_worker_name = "lcore-worker";
      // 只比较名称前缀，允许工作线程名带编号后缀。
      if (!thread_name.compare(0, strlen(dpdk_worker_name), dpdk_worker_name)) {
	// ignore dpdk reactor thread, as it takes case of numa by itself
        continue;
      }
      #endif
      // 每次仅改变指定线程的允许 CPU 集合。
      r = sched_setaffinity(tid, cpu_set_size, cpu_set);
      // 设置失败就返回负错误码，即便原因只是线程刚退出，不回滚前面成功的线程。
      if (r < 0) {
	return -errno;
      }
    }
  }
  return 0;
}

#else
// 非 Linux 平台不解析列表，输出参数保持原值。
int parse_cpu_set_list(const char *s,
		       size_t *cpu_set_size,
		       cpu_set_t *cpu_set)
{
  return -ENOTSUP;
}

// 缺少平台实现时返回空文本，不能据此判断实际亲和性。
std::string cpu_set_to_str_list(size_t cpu_set_size,
				const cpu_set_t *cpu_set)
{
  return {};
}

// 此平台没有位图展开实现，返回空集合。
std::set<int> cpu_set_to_set(size_t cpu_set_size,
			     const cpu_set_t *cpu_set)
{
  return {};
}

// 不支持节点查询时显式报错，调用方可跳过绑定。
int get_numa_node_cpu_set(int node,
                          size_t *cpu_set_size,
                          cpu_set_t *cpu_set)
{
  return -ENOTSUP;
}

// 此平台不修改任何线程的调度设置。
int set_cpu_affinity_all_threads(size_t cpu_set_size,
				 cpu_set_t *cpu_set)
{
  return -ENOTSUP;
}

#endif
