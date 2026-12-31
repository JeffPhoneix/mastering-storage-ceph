/*
 * CpuTrace: lightweight hardware performance counter profiling
 *
 * Implementation details.
 *
 * See detailed documentation and usage examples in:
 *   doc/dev/cputrace.rst
 *
 * This file contains the low-level implementation of CpuTrace,
 * including perf_event setup, context management, and RAII
 * profiling helpers.
 */

#include "cputrace.h"

#include <linux/perf_event.h>
#include <asm/unistd.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/ioctl.h>
#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <thread>

#define PROFILE_ASSERT(x) if (!(x)) { fprintf(stderr, "Assert failed %s:%d\n", __FILE__, __LINE__); exit(1); }

static int thread_next_id = 0;
static std::mutex thread_id_mtx;
static thread_local int thread_id_local = -1;
static cputrace_profiler g_profiler;
static std::unordered_map<std::string, measurement_t> g_named_measurements;
static std::mutex g_named_measurements_lock;
static std::unordered_map<std::string, int> name_to_id;
static int next_id = 0;
// 组登记和锚点编号共用互斥锁，作用域提交样本另用计数点自己的锁。
static std::mutex name_id_mtx;

int register_anchor(const char* name) {
  std::lock_guard<std::mutex> lock(name_id_mtx);
  auto it = name_to_id.find(name);
  ceph_assert(it == name_to_id.end());
  int id = next_id++;
  name_to_id[name] = id;
  return id;
}

// 首次登记时建立进程内计数组列表，避免依赖其他文件的全局初始化次序。
std::vector<cpucounter_group*>& get_groups() {
  static std::vector<cpucounter_group*> groups;
  return groups;
}

// 将业务组件持有的组地址登记到共享列表。
void cpucounter_group::register_group(cpucounter_group* group)
{
  // 锁覆盖列表追加，不延伸到各组后来登记的计数点。
  std::lock_guard<std::mutex> lck(name_id_mtx); //reuse mutex
  // 只保存指针，组和其中引用的统计对象由调用方维持寿命。
  get_groups().push_back(group);
}

// 按成组读取且附带编号的内核返回布局解释缓冲。
struct read_format {
  // 本次返回的事件项数，某些事件未打开时可能少于请求数。
  uint64_t nr;
  // 每项同时包含累计值和编号，顺序无需与请求位一致。
  struct values {
    // 从计数器启用或重置以来累计的事件数。
    uint64_t value;
    // 与打开描述符后查询到的事件编号匹配。
    uint64_t id;
  } values[];
};

// 通过系统调用为指定线程创建独立事件或加入已有组。
static long perf_event_open(struct perf_event_attr* hw_event, pid_t pid,
                            int cpu, int group_fd, unsigned long flags) {
  return syscall(__NR_perf_event_open, hw_event, pid, cpu, group_fd, flags);
}

inline int get_thread_id() {
  if (thread_id_local == -1) {
    std::lock_guard<std::mutex> lck(thread_id_mtx);
    thread_id_local = thread_next_id++ % CPUTRACE_MAX_THREADS;
  }
  return thread_id_local;
}

// 每次申请事件前从零构造属性，避免沿用上一种事件的选项。
static void setup_perf_event(struct perf_event_attr* pe, uint32_t type, uint64_t config) {
  memset(pe, 0, sizeof(*pe));
  // 传递本地属性结构的大小和本次事件种类。
  pe->size = sizeof(*pe);
  pe->type = type;
  pe->config = config;
  // 打开时先禁用，等成员就绪后统一启动。
  pe->disabled = 1;
  pe->exclude_kernel = 0;
  // 排除虚拟机监控程序执行期间的计数。
  pe->exclude_hv = 1;
  // 组长一次读取全组并返回事件编号，供读取路径分配到各字段。
  pe->read_format = PERF_FORMAT_GROUP | PERF_FORMAT_ID;
  // 硬件事件排除内核态，软件切换事件保留内核态计数。
  if (type != PERF_TYPE_SOFTWARE) {
    pe->exclude_kernel = 1;
  }
}

// 打开线程事件并记录内核分配的编号。
static void open_perf_fd(int& fd, uint64_t& id, struct perf_event_attr* pe, const char* name, int group_fd) {
  // 绑定当前线程而不限处理器，组描述符为负一时创建组长。
  fd = perf_event_open(pe, gettid(), -1, group_fd, 0);
  // 打开成功后查询编号并重置，此处未另行检查控制调用结果。
  if (fd != -1) {
    ioctl(fd, PERF_EVENT_IOC_ID, &id);
    ioctl(fd, PERF_EVENT_IOC_RESET, 0);
  } else {
    fprintf(stderr, "Failed to open perf event for %s: %s\n", name, strerror(errno));
    // 打开失败留下无效描述符和零编号，不向上抛出错误。
    id = 0;
  }
}

// 停止并归还一项打开的事件。
static void close_perf_fd(int& fd) {
  // 未申请或打开失败的成员无需执行关闭操作。
  if (fd != -1) {
    // 先请求停用，再释放描述符。
    ioctl(fd, PERF_EVENT_IOC_DISABLE, 0);
    close(fd);
    // 置回无效值，避免再次清理此成员时重复关闭。
    fd = -1;
  }
}

HW_ctx HW_ctx_empty = {
  -1, -1, -1, -1, -1, -1,
    0,  0,  0,  0,  0
  };

// 先按固定优先顺序选一项作组长，再补齐其他请求项。
void HW_init(HW_ctx* ctx, cputrace_flags flags) {
  struct perf_event_attr pe;
  // 初始没有可读组，未选中任何事件时保持此值。
  int parent_fd = -1;

  // 请求切换计数时优先创建软件事件，失败也不会改选后面的组长。
  if (flags & HW_PROFILE_SWI) {
    setup_perf_event(&pe, PERF_TYPE_SOFTWARE, PERF_COUNT_SW_CONTEXT_SWITCHES);
    // 传入负一使切换事件独立建组。
    open_perf_fd(ctx->fd_swi, ctx->id_swi, &pe, "SWI", -1);
    parent_fd = ctx->fd_swi;
  // 未请求切换时才考虑由周期事件作组长。
  } else if (flags & HW_PROFILE_CYC) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES);
    open_perf_fd(ctx->fd_cyc, ctx->id_cyc, &pe, "CYC", -1);
    parent_fd = ctx->fd_cyc;
  // 前两项均未选中时，指令计数优先于两种未命中事件。
  } else if (flags & HW_PROFILE_INS) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS);
    open_perf_fd(ctx->fd_ins, ctx->id_ins, &pe, "INS", -1);
    parent_fd = ctx->fd_ins;
  // 没有更高优先级事件时才选缓存未命中为组长。
  } else if (flags & HW_PROFILE_CMISS) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_CACHE_MISSES);
    open_perf_fd(ctx->fd_cmiss, ctx->id_cmiss, &pe, "CMISS", -1);
    parent_fd = ctx->fd_cmiss;
  // 仅剩分支预测失败事件时选它作组长。
  } else if (flags & HW_PROFILE_BMISS) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_MISSES);
    open_perf_fd(ctx->fd_bmiss, ctx->id_bmiss, &pe, "BMISS", -1);
    parent_fd = ctx->fd_bmiss;
  }

  // 保存组长的描述符别名，读取整组时复用它。
  ctx->parent_fd = parent_fd;

  // 各成员都要求已请求、尚无描述符且组长有效，组长本身不会重复打开。
  if (flags & HW_PROFILE_SWI && ctx->fd_swi == -1 && parent_fd != -1) {
    setup_perf_event(&pe, PERF_TYPE_SOFTWARE, PERF_COUNT_SW_CONTEXT_SWITCHES);
    open_perf_fd(ctx->fd_swi, ctx->id_swi, &pe, "SWI", parent_fd);
  }
  // 已有其他组长时把周期事件加入同一个读取组。
  if (flags & HW_PROFILE_CYC && ctx->fd_cyc == -1 && parent_fd != -1) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES);
    open_perf_fd(ctx->fd_cyc, ctx->id_cyc, &pe, "CYC", parent_fd);
  }
  // 缓存事件打开失败不会阻断后续成员的申请。
  if (flags & HW_PROFILE_CMISS && ctx->fd_cmiss == -1 && parent_fd != -1) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_CACHE_MISSES);
    open_perf_fd(ctx->fd_cmiss, ctx->id_cmiss, &pe, "CMISS", parent_fd);
  }
  // 分支预测失败次数独立于缓存未命中次数。
  if (flags & HW_PROFILE_BMISS && ctx->fd_bmiss == -1 && parent_fd != -1) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_MISSES);
    open_perf_fd(ctx->fd_bmiss, ctx->id_bmiss, &pe, "BMISS", parent_fd);
  }
  // 指令事件若已是组长便跳过这次追加。
  if (flags & HW_PROFILE_INS && ctx->fd_ins == -1 && parent_fd != -1) {
    setup_perf_event(&pe, PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS);
    open_perf_fd(ctx->fd_ins, ctx->id_ins, &pe, "INS", parent_fd);
  }

  // 只有组长成功打开才能统一控制事件组。
  if (parent_fd != -1) {
    // 请求整组清零并启用，两次控制调用都未检查返回值。
    ioctl(parent_fd, PERF_EVENT_IOC_RESET, PERF_IOC_FLAG_GROUP);
    ioctl(parent_fd, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP);
  }
}

// 组长随对应成员关闭，parent_fd 仍保留旧数值，清理后不能再用它读取。
void HW_clean(HW_ctx* ctx) {
  close_perf_fd(ctx->fd_swi);
  close_perf_fd(ctx->fd_cyc);
  close_perf_fd(ctx->fd_cmiss);
  close_perf_fd(ctx->fd_bmiss);
  close_perf_fd(ctx->fd_ins);
}

// 从组长获取一次累计快照，仅覆盖能够按编号识别的字段。
void HW_read(HW_ctx* ctx, sample_t* measure) {
  // 没有组长时直接返回，不清空调用者提供的结果。
  if (ctx->parent_fd == -1) {
    return;
  }
  // 栈缓冲按一个计数头和最多五对数值及编号预留。
  static constexpr uint64_t MAX_COUNTERS = 5;
  static constexpr size_t BUFFER_SIZE =
    sizeof(read_format) + MAX_COUNTERS * sizeof(struct read_format::values);
  char buf[BUFFER_SIZE];

  struct read_format* rf = (struct read_format*)buf;
  // 读取失败不重试也不改写结果，调用方若用零值作结束读数，减去非零起点会回绕。
  if (read(ctx->parent_fd, buf, sizeof(buf)) > 0) {
    // 循环信任内核返回的项数，按编号分派而非依赖固定位置。
    for (uint64_t i = 0; i < rf->nr; i++) {
      // 软件切换事件与各硬件读数分别保留原始计数单位。
      if (rf->values[i].id == ctx->id_swi) {
        measure->swi = rf->values[i].value;
      // 周期值后续按两次采样差计算，不在这里折算时长。
      } else if (rf->values[i].id == ctx->id_cyc) {
        measure->cyc = rf->values[i].value;
      // 缓存和分支事件各有编号，分别写回对应字段。
      } else if (rf->values[i].id == ctx->id_cmiss) {
        measure->cmiss = rf->values[i].value;
      } else if (rf->values[i].id == ctx->id_bmiss) {
        measure->bmiss = rf->values[i].value;
      // 未匹配任何已知编号的值被忽略。
      } else if (rf->values[i].id == ctx->id_ins) {
        measure->ins = rf->values[i].value;
      }
    }
  }
}

static void collect_samples(sample_t* start, sample_t* end, cputrace_anchor* anchor) {
  sample_t elapsed = *end - *start;
  anchor->global_results.sample(elapsed);
}

HW_profile::HW_profile(const char* function, uint64_t index, cputrace_flags flags)
  : function(function), index(index), flags(flags) {
  if (!g_profiler.profiling.load()) {
    return;
  }
  ceph_assert(index < CPUTRACE_MAX_ANCHORS);
  uint64_t tid = get_thread_id();
  cputrace_anchor& anchor = g_profiler.anchors[index];
  pthread_mutex_lock(&anchor.lock);
  anchor.name = function;
  anchor.flags = flags;

  anchor.global_results.call_count += 1;

  if (anchor.active_contexts[tid] == nullptr) {
    ctx = &anchor.per_thread_ctx[tid];
    *ctx = HW_ctx_empty;
    HW_init(ctx, flags);
    anchor.active_contexts[tid] = ctx;
  } else {
    ctx = anchor.active_contexts[tid];
  }
  anchor.nest_level[tid]++;
  if (anchor.nest_level[tid] == 1) {
    HW_read(ctx, &anchor.start[tid]);
  }
  anchor.is_capturing[tid] = true;
  pthread_mutex_unlock(&anchor.lock);
}

HW_profile::~HW_profile() {
  if (!g_profiler.profiling.load()) {
    return;
  }
  ceph_assert(index < CPUTRACE_MAX_ANCHORS);
  cputrace_anchor& anchor = g_profiler.anchors[index];
  uint64_t tid = get_thread_id();
  pthread_mutex_lock(&anchor.lock);
  anchor.nest_level[tid]--;
  if (anchor.nest_level[tid] == 0) {
    HW_read(ctx, &anchor.end[tid]);
    collect_samples(&anchor.start[tid], &anchor.end[tid], &anchor);
    anchor.start[tid] = anchor.end[tid];
    anchor.is_capturing[tid] = false;
  }
  pthread_mutex_unlock(&anchor.lock);
}

measurement_t* get_named_measurement(const std::string& name) {
  std::lock_guard<std::mutex> g(g_named_measurements_lock);
  return &g_named_measurements[name];
}

HW_named_guard::HW_named_guard(const char* name, HW_ctx* ctx)
  : name(name),
    guard(ctx, get_named_measurement(name))
{
}

HW_named_guard::~HW_named_guard() {
}

void cputrace_start(ceph::Formatter* f) {
  if (g_profiler.profiling.load()) {
    if (f) {
      f->open_object_section("cputrace_start");
      f->dump_format("status", "Profiling already active");
      f->close_section();
    }
    return;
  }
  g_profiler.profiling = true;
  if (f) {
    f->open_object_section("cputrace_start");
    f->dump_format("status", "Profiling started");
    f->close_section();
  }
}

void cputrace_stop(ceph::Formatter* f) {
  if (!g_profiler.profiling.load()) {
    if (f) {
      f->open_object_section("cputrace_stop");
      f->dump_format("status", "Profiling not active");
      f->close_section();
    }
    return;
  }
  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    cputrace_anchor& anchor = g_profiler.anchors[i];
    if (!anchor.name) {
      continue;
    }
    pthread_mutex_lock(&anchor.lock);
    for (int j = 0; j < CPUTRACE_MAX_THREADS; ++j) {
      if (anchor.is_capturing[j]) {
        HW_read(anchor.active_contexts[j], &anchor.end[j]);
        collect_samples(&anchor.start[j], &anchor.end[j], &anchor);
        anchor.start[j] = anchor.end[j];
        anchor.is_capturing[j] = false;
      }
    }
    pthread_mutex_unlock(&anchor.lock);
  }
  g_profiler.profiling = false;
  if (f) {
    f->open_object_section("cputrace_stop");
    f->dump_format("status", "Profiling stopped");
    f->close_section();
  }
}

void cputrace_reset(ceph::Formatter* f) {
  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    if (!g_profiler.anchors[i].name) continue;
    pthread_mutex_lock(&g_profiler.anchors[i].lock);
    g_profiler.anchors[i].global_results.reset();
    pthread_mutex_unlock(&g_profiler.anchors[i].lock);
  }
  {
    std::lock_guard<std::mutex> lck(name_id_mtx);
    for (auto& g : get_groups()) {
      for (auto& e : g->counters) {
        e.second.reset();
      }
    }
  }
   if (f) {
    f->open_object_section("cputrace_reset");
    f->dump_format("status", "Counters reset");
    f->close_section();
  }
}

void cputrace_dump(ceph::Formatter* f, const std::string& logger, const std::string& counter) {
  f->open_object_section("cputrace");
  bool dumped = false;

  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    cputrace_anchor& anchor = g_profiler.anchors[i];
    if (!anchor.name || (!logger.empty() && anchor.name != logger)) {
      continue;
    }
    pthread_mutex_lock(&anchor.lock);
    for (int j = 0; j < CPUTRACE_MAX_THREADS; ++j) {
      if (anchor.is_capturing[j] && g_profiler.profiling.load()) {
        HW_read(anchor.active_contexts[j], &anchor.end[j]);
        collect_samples(&anchor.start[j], &anchor.end[j], &anchor);
        anchor.start[j] = anchor.end[j];
      }
    }
    pthread_mutex_unlock(&anchor.lock);

    f->open_object_section(anchor.name);
    anchor.global_results.dump(f, anchor.flags, counter);
    f->close_section();
    dumped = true;
  }
  {
    std::lock_guard<std::mutex> lck(name_id_mtx);
    for (auto& g : get_groups()) {
      f->open_object_section(g->name);
      for (auto& e : g->counters) {
        f->open_object_section(e.first);
        e.second.dump(f,
          HW_PROFILE_SWI | HW_PROFILE_CYC | HW_PROFILE_CMISS | HW_PROFILE_BMISS | HW_PROFILE_INS,
          "");
        f->close_section();
        dumped = true;
      }
    }
  }
  f->dump_format("status", dumped ? "Profiling data dumped" : "No profiling data available");
  f->close_section();
}

void cputrace_print_to_stringstream(std::stringstream& ss) {
  ss << "cputrace:\n";
  bool dumped = false;

  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    cputrace_anchor& anchor = g_profiler.anchors[i];
    if (!anchor.name) {
      continue;
    }

    pthread_mutex_lock(&anchor.lock);
    for (int j = 0; j < CPUTRACE_MAX_THREADS; ++j) {
      if (anchor.is_capturing[j] && g_profiler.profiling.load()) {
        HW_read(anchor.active_contexts[j], &anchor.end[j]);
        collect_samples(&anchor.start[j], &anchor.end[j], &anchor);
        anchor.start[j] = anchor.end[j];
      }
    }
    pthread_mutex_unlock(&anchor.lock);

    ss << "  " << anchor.name << ":\n";
    anchor.global_results.dump_to_stringstream(ss, anchor.flags);
    dumped = true;
  }

  ss << "status: " << (dumped ? "Profiling data dumped" : "No profiling data available") << "\n";
}

__attribute__((constructor)) static void cputrace_init() {
  g_profiler.anchors = (cputrace_anchor*)calloc(CPUTRACE_MAX_ANCHORS, sizeof(cputrace_anchor));
  if (!g_profiler.anchors) {
    fprintf(stderr, "Failed to allocate memory for profiler anchors: %s\n", strerror(errno));
    exit(1);
  }
  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    if (pthread_mutex_init(&g_profiler.anchors[i].lock, nullptr) != 0) {
      fprintf(stderr, "Failed to initialize mutex for anchor %d: %s\n", i, strerror(errno));
      exit(1);
    }

  }
}

__attribute__((destructor)) static void cputrace_fini() {
  for (int i = 0; i < CPUTRACE_MAX_ANCHORS; ++i) {
    cputrace_anchor& anchor = g_profiler.anchors[i];
    pthread_mutex_lock(&anchor.lock);
    for (int j = 0; j < CPUTRACE_MAX_THREADS; ++j) {
      if (anchor.active_contexts[j] != nullptr) {
        HW_clean(&anchor.per_thread_ctx[j]);
        anchor.active_contexts[j] = nullptr;
        anchor.is_capturing[j] = false;
      }
    }
    pthread_mutex_unlock(&anchor.lock);
    if (pthread_mutex_destroy(&g_profiler.anchors[i].lock) != 0) {
      fprintf(stderr, "Failed to destroy mutex for anchor %d: %s\n", i, strerror(errno));
    }
  }
  free(g_profiler.anchors);
  g_profiler.anchors = nullptr;
}

// 让同一线程的多个业务计数点共用一次初始化和一份排除量。
hw_per_thread_ctx* hw_per_thread_ctx::get_thread_local() {
  // 首次访问构造，线程退出析构，返回的地址仅在该线程寿命内有效。
  thread_local hw_per_thread_ctx thread_ctx;
  return &thread_ctx;
}
