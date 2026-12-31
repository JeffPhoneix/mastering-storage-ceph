// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/spdk_nvme_io.h"

#include <cerrno>
#include <chrono>
#include <map>
#include <mutex>
#include <stdexcept>

#include <cstring>

#include <seastar/core/coroutine.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sleep.hh>

#include <spdk/env.h>
#include <spdk/nvme.h>
#include <spdk/version.h>

#include "include/ceph_assert.h"
#include "include/buffer.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/spdk_dma_buffer.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

namespace {

// SPDK environment is process-wide and must be initialized exactly once.
// 所有端点共用此标记，只有初始化正常返回后才算完成。
std::once_flag env_once;

// 首次连接前建立进程级的 SPDK 内存和设备访问环境。
void ensure_env()
{
  // 并发探测在此等待同一次初始化，抛出异常后仍可重试。
  std::call_once(env_once, [] {
    struct spdk_env_opts opts;
    // 先告知结构体大小，再由当前 SPDK 版本填入默认选项。
    opts.opts_size = sizeof(opts);
    spdk_env_opts_init(&opts);
    // 为进程内共用的环境指定应用名。
    opts.name = "crimson-seastore";
    // IOVA mode. Left empty by default so DPDK auto-detects: virtual-address
    // (VA) when an IOMMU is present (the recommended vfio-pci production setup),
    // physical-address (PA) otherwise. PA needs privileged access to physical
    // addresses; environments without an IOMMU that run unprivileged (e.g. an
    // NVMe-oF/TCP initiator) can force "va" via seastore_spdk_iova_mode.
    // 由执行初始化的分片读取设备访问内存所用的地址模式。
    auto iova_mode = crimson::common::local_conf().get_val<std::string>(
      "seastore_spdk_iova_mode");
    // 空串保留自动选择，显式模式的字符串在初始化调用期间保持有效。
    if (!iova_mode.empty()) {
      opts.iova_mode = iova_mode.c_str();
    }
    // 初始化返回负值时抛出异常，让探测方撤销连接占位。
    if (spdk_env_init(&opts) < 0) {
      throw std::runtime_error("spdk_env_init failed");
    }
  });
}

// spdk_nvme_connect_async() passes the attach callback no user context (cb_ctx
// is the opts pointer), so stash the freshly-attached controller in a per-shard
// slot that the callback fills synchronously from within
// spdk_nvme_probe_poll_async() on the same reactor thread.
// 同一事件循环线程上的探测通过这个槽位取回挂接回调的结果。
thread_local spdk_nvme_ctrlr* tls_attached_ctrlr = nullptr;
// 挂接回调只记录句柄，命名空间检查留给轮询结束后的协程。
void connect_attach_cb(void*, const spdk_nvme_transport_id*,
                       spdk_nvme_ctrlr* ctrlr, const spdk_nvme_ctrlr_opts*)
{
  tls_attached_ctrlr = ctrlr;
}

} // anonymous namespace

// A shard's qpair lives as long as the controller: a freed qpair's queue ID
// would go to the next qpair allocated, possibly on another shard, while the
// target may still be tearing the queue down (the kernel nvmet target rejects
// that). spdk_nvme_detach() frees the qpairs.
// 每个槽位把队列的存续期与轮询器的启停分开。
struct spdk_nvme_io::shard_qpair {
  // 队列分配后保留到控制器拆除，避免目标尚未清理就复用队列号。
  spdk_nvme_qpair* qpair = nullptr;
  // 有用户时在所属分片收割完成项，空闲时撤销轮询。
  std::optional<seastar::reactor::poller> poller;
  // 只统计本分片已启动且尚未停止的实例，由所属分片更新。
  unsigned users = 0;
};

namespace {

// A single NVMe controller is attached once per process, then shared across all
// Seastar shards (each shard owns its own qpair, not its own controller). The
// per-shard spdk_nvme_io driver instances therefore resolve the controller
// through this registry rather than each calling spdk_nvme_probe().
// 每个原始传输标识对应一条记录，连接过程中先占位，成功后供各分片借用。
struct shared_ctrlr {
  // 空指针表示尚无可供其他实例接管的控制器。
  spdk_nvme_ctrlr* ctrlr = nullptr;
  // 所有引用共用首次连接选出的活动命名空间。
  spdk_nvme_ns* ns = nullptr;
  // 缓存原生扇区的字节数，各实例据此换算逻辑块地址。
  uint32_t sector_size = 0;
  // 保存与命名空间句柄对应的非零编号。
  uint32_t nsid = 0;
  // 统计已接管控制器且未解除连接的实例，等待连接者不计入。
  unsigned refcount = 0;
  // Single-flight gate: exactly one shard connects an endpoint; peers wait for
  // the registry entry instead of racing into a second concurrent connect. The
  // vfio-user transport exposes a single controller, and a concurrent
  // spdk_nvme_connect_async() to it deadlocks in the version handshake.
  // 持锁置位后仅占位者发起连接，其他分片释放锁后等待。
  bool connecting = false;
  // indexed by shard, each slot touched only from its shard
  // 按分片编号索引，持有控制器引用期间数组随表项存活。
  std::unique_ptr<spdk_nvme_io::shard_qpair[]> shard_qpairs;
};
// 串行化注册表查找、占位、发布与最后一次移除，防止刚找到的句柄被并发拆除。
std::mutex registry_mutex;
// 以传入的原串为键，裸地址与完整传输描述即使指向同一目标也分属两项。
std::map<std::string, shared_ctrlr> registry;

// 管理命令提交和两处管理轮询共用此锁，数据队列由各分片自行推进。
std::mutex admin_mutex;

} // anonymous namespace

// 驱动关闭路径负责配对释放资源，析构时不再等待设备。
spdk_nvme_io::~spdk_nvme_io()
{
  // qpair/poller must already be released via stop_shard(); the controller via
  // detach(). Nothing async to do here.
}

// 打开设备时复用已有连接，或由本分片负责建立并发布连接。
seastar::future<> spdk_nvme_io::probe(const std::string& trid_str)
{
  LOG_PREFIX(spdk_nvme_io::probe);
  // 保存未经补全的键，启动队列和关闭时必须找到同一项。
  transport_id = trid_str;

  // 在注册表锁内增加引用并复制同一命名空间的参数。
  auto adopt = [this](shared_ctrlr& entry) {
    // 先计入当前实例，其他分片随后关闭时便不能拆掉这次连接。
    ++entry.refcount;
    ctrlr = entry.ctrlr;
    ns = entry.ns;
    // 保留原生扇区大小和编号，避免使用驱动上报的对齐粒度寻址。
    sector_size = entry.sector_size;
    nsid = entry.nsid;
  };

  // Serialize connects per endpoint: the vfio-user transport exposes a single
  // controller and a concurrent spdk_nvme_connect_async() to it deadlocks in
  // the version handshake, so only one shard may connect at a time. Each shard
  // loops: adopt an already-attached controller, become the sole connector, or
  // wait 1ms and re-evaluate. Re-evaluation is essential — at mkfs each shard
  // closes (and the last detach erases the registry entry) right after its
  // work, so a connector can attach, register, AND vanish before a peer ever
  // observes it. A waiter that finds no controller and no connect in flight
  // must therefore become the connector itself rather than wait forever.
  // 每次醒来都重新查表，等待期间其他分片可能已经完成打开并关闭。
  while (true) {
    {
      // 把查找、接管或占位放在同一临界区，避免两个分片同时发起握手。
      std::lock_guard l(registry_mutex);
      // 键已被最后一次关闭删除时，在此重新创建空项。
      auto& entry = registry[trid_str];
      // 已发布的句柄可直接增加引用，无需重复探测。
      if (entry.ctrlr != nullptr) {
        adopt(entry);
        co_return;
      }
      // 没有连接者时由当前分片占位，跳出循环即释放注册表锁。
      if (!entry.connecting) {
        entry.connecting = true;   // claim: this shard is the sole connector
        break;
      }
      // else: another shard is connecting — fall through to wait + re-check.
    }
    // 让出事件循环一毫秒，等待期间不持锁也不保留表项引用。
    co_await seastar::sleep(std::chrono::milliseconds(1));
  }

  // On failure, erase the registry entry entirely rather than leaving a sticky
  // "failed" flag: a waiting peer -- or a later probe() after a transient
  // failure -- then re-evaluates from scratch and may retry, instead of the
  // endpoint being poisoned for the lifetime of the process.
  // 按值保存键，连接失败时删掉占位，让等待者有机会重新连接。
  auto abandon_connect = [trid_str] {
    // 失败清理与等待者的下一次查找互斥。
    std::lock_guard l(registry_mutex);
    registry.erase(trid_str);
  };

  // First shard to reach this controller: initialize env and attach.
  try {
    // 占位成功后再初始化环境，避免持有注册表锁等待进程级初始化。
    ensure_env();
  } catch (...) {
    // 环境异常时先撤销占位，再把原异常传回打开流程。
    abandon_connect();
    throw;
  }

  // 清零传输参数，供解析器填入地址与传输类型。
  struct spdk_nvme_transport_id trid = {};
  // Accept a bare PCI address ("0000:01:00.0") or a full SPDK transport id
  // ("trtype:PCIe traddr:0000:01:00.0").
  std::string parse_str = trid_str;
  // 只在解析副本缺少传输类型时按裸 PCI 地址补全。
  if (parse_str.find("trtype:") == std::string::npos) {
    parse_str = "trtype:PCIe traddr:" + trid_str;
  }
  // 解析失败尚未取得控制器，只需撤销占位并报告打开失败。
  if (spdk_nvme_transport_id_parse(&trid, parse_str.c_str()) < 0) {
    ERROR("failed to parse transport id '{}'", parse_str);
    abandon_connect();
    throw std::runtime_error("spdk_nvme_transport_id_parse failed");
  }

  // Connect asynchronously and drive it from the reactor: spdk_nvme_connect()
  // is a synchronous ~1s call for fabrics (TCP/vfio-user) at mount. Running it
  // off-reactor on a raw std::thread is not safe (the thread is not a DPDK
  // lcore / spdk_thread, so the fabrics connect hangs). Instead kick off the
  // async probe and poll it cooperatively, yielding the reactor between polls.
  // 清除本线程上次留下的句柄，以便识别本次没有挂接回调的情况。
  tls_attached_ctrlr = nullptr;
  // 使用默认选项启动连接，返回的上下文供事件循环继续轮询。
  auto* probe_ctx = spdk_nvme_connect_async(&trid, nullptr, connect_attach_cb);
  // 没有探测上下文就无法推进握手，撤销占位后抛错。
  if (probe_ctx == nullptr) {
    ERROR("spdk_nvme_connect_async failed for '{}'", parse_str);
    abandon_connect();
    throw std::runtime_error("spdk_nvme_connect_async failed");
  }

  // 协程保留探测上下文变量，直到轮询报告终态。
  co_await seastar::repeat([&probe_ctx] {
    // 0 = complete (SPDK frees probe_ctx), <0 = error, -EAGAIN = in progress.
    // 在当前事件循环上推进握手，挂接回调可在此次调用内写入线程槽位。
    int rc = spdk_nvme_probe_poll_async(probe_ctx);
    // 除暂未完成外均停止轮询，后续用回调留下的句柄判断是否挂接。
    if (rc != -EAGAIN) {
      return seastar::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::yes);
    }
    // 握手未完成时延后一毫秒再试，给其他任务运行机会。
    return seastar::sleep(std::chrono::milliseconds(1)).then([] {
      return seastar::stop_iteration::no;
    });
  });

  // 取走回调结果并清空线程槽位，后续共享通过注册表完成。
  spdk_nvme_ctrlr* new_ctrlr = tls_attached_ctrlr;
  tls_attached_ctrlr = nullptr;

  // 重新取锁后查表，直到检查和发布完成才允许等待者接管。
  std::lock_guard l(registry_mutex);
  auto& entry = registry[trid_str];
  // 未收到句柄时直接在锁内删项，避免再次获取同一把锁。
  if (new_ctrlr == nullptr) {
    ERROR("spdk_nvme_connect_async failed for '{}'", parse_str);
    registry.erase(trid_str);   // invalidates `entry`; we throw immediately
    throw std::runtime_error("spdk_nvme_connect failed");
  }
  // 仅使用首个活动命名空间，后续所有分片沿用这次选择。
  uint32_t new_nsid = spdk_nvme_ctrlr_get_first_active_ns(new_ctrlr);
  // 编号为零表示无活动命名空间，此时已经取得控制器。
  if (new_nsid == 0) {
    ERROR("no active namespace on '{}'", parse_str);
    // 先拆除尚未共享的控制器，再删掉占位并向上抛错。
    spdk_nvme_detach(new_ctrlr);
    registry.erase(trid_str);   // invalidates `entry`; we throw immediately
    throw std::runtime_error("no active nvme namespace");
  }
  // 锁内结束连接状态并填充共享字段，其他分片在解锁后才能读取。
  entry.connecting = false;
  entry.ctrlr = new_ctrlr;
  // 用选定编号取得命名空间，再查询每个逻辑块的字节数。
  entry.ns = spdk_nvme_ctrlr_get_ns(new_ctrlr, new_nsid);
  entry.sector_size = spdk_nvme_ns_get_sector_size(entry.ns);
  entry.nsid = new_nsid;
  // 按事件循环分片总数预留槽位，实际队列等各分片首次启动时分配。
  entry.shard_qpairs =
    std::make_unique<shard_qpair[]>(seastar::this_smp_shard_count());
  INFO("attached '{}' nsid={} sector_size={} size={}",
       parse_str, new_nsid, entry.sector_size, spdk_nvme_ns_get_size(entry.ns));
  // 连接者也走同一接管路径，计入首个引用后完成探测。
  adopt(entry);
  co_return;
}

// 分片停止后归还控制器引用，只有最后一个实例拆除连接。
seastar::future<> spdk_nvme_io::detach()
{
  // 未探测成功或已解除连接时直接返回，防止重复减计数。
  if (ctrlr == nullptr) {
    // Never attached, or already detached: do not drop another reference.
    return seastar::make_ready_future<>();
  }
  // 与探测方的接管互斥，避免拆除中的控制器被新实例引用。
  std::lock_guard l(registry_mutex);
  auto it = registry.find(transport_id);
  // 只有找到对应项才减引用，仍有用户时保留所有分片队列。
  if (it != registry.end() && --it->second.refcount == 0) {
    // 最后一次解除连接由 SPDK 释放队列，随后删除保存各槽位的表项。
    spdk_nvme_detach(it->second.ctrlr);
    registry.erase(it);
  }
  // 无论共享连接是否保留，本实例都不再持有可用句柄。
  ctrlr = nullptr;
  ns = nullptr;
  // 此处未检查拆除返回码，返回就绪仅表示本地关闭路径已结束。
  return seastar::make_ready_future<>();
}

// 在调用分片取得队列使用权，并启动该队列所需的完成轮询。
void spdk_nvme_io::start_shard()
{
  // 探测取得的控制器引用使槽位在释放注册表锁后仍然有效。
  ceph_assert(ctrlr);
  // 记录队列归属，后续普通读写须回到这个分片。
  owning_shard = seastar::this_shard_id();
  {
    // 持锁定位共享数组，避免与其他分片增删注册表项并发。
    std::lock_guard l(registry_mutex);
    auto it = registry.find(transport_id);
    // 核对表项仍指向本次探测的控制器，防止借用另一连接的队列。
    ceph_assert(it != registry.end() && it->second.ctrlr == ctrlr);
    // 取出本分片专属槽位，后续槽内操作由本分片串行执行。
    shared = &it->second.shard_qpairs[owning_shard];
  }
  // 首次使用才创建队列，轮询曾停止的槽位可复用原队列。
  if (shared->qpair == nullptr) {
    // 按控制器默认选项分配数据队列，分配失败会触发断言。
    shared->qpair = spdk_nvme_ctrlr_alloc_io_qpair(ctrlr, nullptr, 0);
    ceph_assert(shared->qpair);
  }
  // 递增前为零才安装轮询器，多个实例共用同一完成入口。
  if (shared->users++ == 0) {
    // 捕获队列指针，轮询器无需依赖首个启动它的实例继续存活。
    shared->poller = seastar::reactor::poller::simple([qp = shared->qpair] {
      // 零表示不限制本次收割数量，只有实际处理了完成项才报告有工作。
      return spdk_nvme_qpair_process_completions(qp, 0) > 0;
    });
  }
  // 缓存队列供本实例直接提交，省去逐次查表。
  qpair = shared->qpair;
  // 只有零号分片上的实例额外定期推进共享管理队列。
  if (owning_shard == 0) {
    admin_timer.emplace();
    admin_timer->set_callback([this] {
      // 主动管理命令可能正在提交或轮询，抢不到锁就跳过本轮。
      std::unique_lock l(admin_mutex, std::try_to_lock);
      if (l.owns_lock()) {
        // 持锁派发管理完成回调，避免与其他管理轮询同时进入。
        spdk_nvme_ctrlr_process_admin_completions(ctrlr);
      }
    });
    // 每五百毫秒尝试一次，与数据队列的事件循环轮询分开。
    admin_timer->arm_periodic(std::chrono::milliseconds(500));
  }
}

// 关闭前停止本实例的管理定时器并归还队列使用权，此处不等待在途命令。
void spdk_nvme_io::stop_shard()
{
  // 只对已创建的定时器取消调度，解除捕获当前实例的回调。
  if (admin_timer) {
    admin_timer->cancel();
    admin_timer.reset();
  }
  // 已停止的实例没有队列引用，重复调用不会再次扣减。
  if (qpair) {
    // 最后一个用户离开时撤销轮询，队列本身留给控制器拆除。
    if (--shared->users == 0) {
      shared->poller.reset();
    }
    // 清空本地借用指针，避免解除连接后再访问共享槽位。
    qpair = nullptr;
    shared = nullptr;
  }
}

// 普通读写由收割完成项的一方把设备结果交给等待中的异步调用。
void spdk_nvme_io::io_complete(void* arg, const spdk_nvme_cpl* cpl)
{
  // 取回提交时为这条命令单独分配的 promise。
  auto* pr = static_cast<seastar::promise<>*>(arg);
  // 设备接受命令后仍可能执行失败，完成项报错时以异常唤醒调用方。
  if (spdk_nvme_cpl_is_error(cpl)) {
    pr->set_exception(std::runtime_error("spdk nvme I/O error"));
  } else {
    // 成功完成项到达后才允许调用方使用读出的数据或复用写缓冲区。
    pr->set_value();
  }
  // 结果已交给等待方，回调释放 promise 对象，数据仍归调用方。
  delete pr;
}

// 向当前分片提交连续缓冲区读写，将提交重试与设备完成分开等待。
seastar::future<> spdk_nvme_io::submit_io(
  bool is_write, uint64_t offset, void* buf, size_t len, uint32_t io_flags)
{
  // 分片须已启动，否则没有收割完成项的队列。
  ceph_assert(qpair);
  // 按原生扇区把绝对字节偏移和字节数换算为起始块号和块数，整除依赖调用方对齐。
  uint64_t lba = offset / sector_size;
  uint32_t lba_count = len / sector_size;
  // 为一次逻辑请求建立一对 promise 与结果，所有提交重试沿用这一对。
  auto* pr = new seastar::promise<>();
  auto fut = pr->get_future();
  // 重复的只是未被队列接受的提交，成功入队后不再重发。
  return seastar::repeat(
    [this, is_write, buf, lba, lba_count, io_flags, pr] {
      // 按方向选择读写命令，原样传递保护标志和完成回调参数。
      int rc = is_write
        ? spdk_nvme_ns_cmd_write(ns, qpair, buf, lba, lba_count,
                                 &spdk_nvme_io::io_complete, pr, io_flags)
        : spdk_nvme_ns_cmd_read(ns, qpair, buf, lba, lba_count,
                                &spdk_nvme_io::io_complete, pr, io_flags);
      // 请求池耗尽时本次尚未入队，保留缓冲区和 promise 以便重试。
      if (rc == -ENOMEM) {
        // qpair request pool exhausted — deep cleaner/journal-trim bursts can
        // exceed the queue depth. Queue-full is flow control, not an error:
        // drain completions and resubmit.
        // 先收割同队列已完成的请求，腾出可复用的请求槽。
        spdk_nvme_qpair_process_completions(qpair, 0);
        // 让其他任务运行后再提交同一范围，此处没有重试次数上限。
        return seastar::yield().then([] {
          return seastar::stop_iteration::no;
        });
      }
      // 其他提交错误不会收到设备回调，由提交方设置异常并释放 promise。
      if (rc != 0) {
        pr->set_exception(std::make_exception_ptr(
          std::runtime_error("spdk_nvme_ns_cmd submit failed")));
        delete pr;
      }
      // 已入队或已报告不可重试的错误时结束提交循环。
      return seastar::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::yes);
    }
  ).then([fut = std::move(fut)] () mutable {
    // 串接命令结果，使提交成功的调用仍需等待完成回调。
    return std::move(fut);
  });
}

// 选择直接传输或大页中转，并向驱动返回统一的读写结果。
spdk_nvme_io::io_ertr::future<> spdk_nvme_io::do_io(
  bool is_write, uint64_t offset, char* data, size_t len, uint32_t io_flags)
{
  LOG_PREFIX(spdk_nvme_io::do_io);
  // 禁止跨分片访问所属事件循环独占的队列。
  ceph_assert(seastar::this_shard_id() == owning_shard);

  // 空范围直接成功，不要求数据指针可供设备访问。
  if (len == 0) {
    return io_ertr::now();
  }

  static thread_local uint64_t success_count = 0;
  static thread_local uint64_t fallback_count = 0;

  // 用起始地址能否转换为设备地址来选择直接提交路径。
  if (spdk_vtophys(data, nullptr) != SPDK_VTOPHYS_ERROR) {
    success_count++;
    // Already DMA-safe (e.g. allocated via raw_spdk_dma) — submit directly.
    // 直接借用原缓冲区，调用方须保持其有效直至命令完成。
    return submit_io(is_write, offset, data, len, io_flags
    ).handle_exception([FNAME, offset, len](auto e) -> io_ertr::future<> {
      ERROR("poffset=0x{:x}~0x{:x} spdk io error -- {}", offset, len, e);
      // 将提交异常或设备完成错误统一交给驱动的输入输出错误通道。
      return crimson::ct_error::input_output_error::make();
    }).then([] () -> io_ertr::future<> {
      return io_ertr::now();
    });
  }

  fallback_count++;
  if (fallback_count % 1000 == 1) {
    WARN("do_io: non-DMA-safe buffer detected at offset 0x{:x}~0x{:x}; "
         "falling back to bounce buffer (fallbacks: {}, successes: {})",
         offset, len, fallback_count, success_count);
  }

  // Bounce through a hugepage buffer.
  // 让中转区跨越异步提交和读回时的复制，整个操作结束后再释放。
  return seastar::do_with(
    // 按请求字节数分配设备可访问的大页缓冲区。
    bufferptr(create_spdk_dma(len)),
    [this, is_write, offset, data, len, io_flags, FNAME](bufferptr& bounce)
  {
    // 写请求在提交前复制源数据，读请求留待设备填充。
    if (is_write) {
      std::memcpy(bounce.c_str(), data, len);
    }
    // 只替换内存地址，设备偏移、长度和保护标志保持不变。
    return submit_io(is_write, offset, bounce.c_str(), len, io_flags
    ).handle_exception([FNAME, offset, len](auto e) -> io_ertr::future<> {
      ERROR("poffset=0x{:x}~0x{:x} spdk io error -- {}", offset, len, e);
      // 中转命令失败时返回输入输出错误，不把中转区内容复制给调用方。
      return crimson::ct_error::input_output_error::make();
    }).then([is_write, data, len, &bounce] () -> io_ertr::future<> {
      // 只在读取成功后将全部请求字节复制到调用方缓冲区。
      if (!is_write) {
        std::memcpy(data, bounce.c_str(), len);
      }
      return io_ertr::now();
    });
  });
}

namespace {
// Per-command SGL iteration state for spdk_nvme_ns_cmd_writev. `segs` is one
// command's ordered list of sector-aligned, DMA-safe (ptr,len) segments. Every
// segment length is a sector multiple — NVMe SGL rejects sub-sector segments.
// The buffers the segments point into (the source bufferlist referenced
// zero-copy, plus any coalesced hugepage buffers) are owned by the do_writev
// state that outlives all commands, not by this ctx. Heap-owned; freed in the
// completion callback.
// 每条多段写命令独占遍历游标，允许不同命令交错请求数据段。
struct writev_ctx {
  // 按设备写入顺序保存借用的内存地址和段字节数。
  std::vector<std::pair<char*, uint32_t>> segs;
  // 下一次提供的段下标，等于段数时表示已遍历完。
  size_t idx = 0;
  // 重定位后首段需要跳过的字节数，后续段从零开始。
  uint32_t seg_off = 0;
  // 仅代表本条命令的最终结果，由外层汇总整批写入。
  seastar::promise<> pr;
};

// 按 SPDK 指定的命令内字节偏移重新定位散布聚集表。
void writev_reset_sgl(void* arg, uint32_t offset)
{
  auto* c = static_cast<writev_ctx*>(arg);
  // 每次从表头重算，允许回到先前已经提供过的段。
  c->idx = 0;
  uint32_t rem = offset;
  // 逐段扣除完整长度，恰在边界时从下一段的首字节开始。
  while (c->idx < c->segs.size() && rem >= c->segs[c->idx].second) {
    rem -= c->segs[c->idx].second;
    ++c->idx;
  }
  // 剩余字节数就是下一次取段时的段内偏移。
  c->seg_off = rem;
}

// 向 SPDK 返回游标所在段的剩余地址和字节数。
int writev_next_sge(void* arg, void** address, uint32_t* length)
{
  auto* c = static_cast<writev_ctx*>(arg);
  // 到达表尾时用空地址和零长度表示无更多数据段。
  if (c->idx >= c->segs.size()) {
    *address = nullptr;
    *length = 0;
    return 0;
  }
  auto& s = c->segs[c->idx];
  // 地址和可用长度同时扣除已跳过的前缀。
  *address = s.first + c->seg_off;
  *length = s.second - c->seg_off;
  // 本段余下部分已全部交出，下次从下一段起点继续。
  ++c->idx;
  c->seg_off = 0;
  return 0;
}

// 多段写完成后通知本命令的等待者并回收遍历状态。
void writev_complete(void* arg, const spdk_nvme_cpl* cpl)
{
  auto* c = static_cast<writev_ctx*>(arg);
  // 完成项报错时使本条命令失败，外层再汇总其他命令的结果。
  if (spdk_nvme_cpl_is_error(cpl)) {
    c->pr.set_exception(std::make_exception_ptr(
      std::runtime_error("spdk nvme writev error")));
  } else {
    // 成功只覆盖这条命令所描述的范围。
    c->pr.set_value();
  }
  // 释放命令私有段表，段指向的内存仍由批次持有。
  delete c;
}
}

// 把一条多段写及其遍历回调提交给本分片的队列。
seastar::future<> spdk_nvme_io::submit_writev(
  void* writev_ctx_v, uint64_t lba, uint32_t lba_count, uint32_t io_flags)
{
  // 提交前必须已有可轮询的队列。
  ceph_assert(qpair);
  // 接管外层移交的上下文，提前取出结果以便回调释放上下文。
  auto* ctx = static_cast<writev_ctx*>(writev_ctx_v);
  auto fut = ctx->pr.get_future();
  return seastar::repeat(
    [this, ctx, lba, lba_count, io_flags] {
      // 传入块范围和保护标志，由 SPDK 按需重定位并索取各段。
      int rc = spdk_nvme_ns_cmd_writev(
        ns, qpair, lba, lba_count, &writev_complete, ctx, io_flags,
        &writev_reset_sgl, &writev_next_sge);
      // 请求池暂满时保留整张段表，收割其他命令后让出执行权再试。
      if (rc == -ENOMEM) {
        // qpair request pool exhausted — same flow control as submit_io().
        spdk_nvme_qpair_process_completions(qpair, 0);
        return seastar::yield().then([] {
          return seastar::stop_iteration::no;
        });
      }
      // 其余提交错误没有后续回调，由提交方通知失败并销毁上下文。
      if (rc != 0) {
        ctx->pr.set_exception(std::make_exception_ptr(
          std::runtime_error("spdk_nvme_ns_cmd_writev submit failed")));
        delete ctx;
      }
      // 入队成功后上下文归完成回调，提交循环到此结束。
      return seastar::make_ready_future<seastar::stop_iteration>(
        seastar::stop_iteration::yes);
    }
  ).then([fut = std::move(fut)] () mutable {
    // 将设备结果接到外层批次，避免结束提交循环就释放数据。
    return std::move(fut);
  });
}

// 沿记录的字节顺序组织整扇区数据段，再按传输能力分批提交。
spdk_nvme_io::io_ertr::future<> spdk_nvme_io::do_writev(
  uint64_t offset, ceph::bufferlist&& bl, uint32_t io_flags)
{
  LOG_PREFIX(spdk_nvme_io::do_writev);
  // 组装和提交都在队列所属分片进行，批次状态也只在本分片共享。
  ceph_assert(seastar::this_shard_id() == owning_shard);

  // 以整条记录的字节长度检查对齐，单个源片段可以不足一扇区。
  size_t len = bl.length();
  // 空记录无需查询控制器能力或构造命令。
  if (len == 0) {
    return io_ertr::now();
  }
  // 总长度必须凑成整扇区，起始偏移的对齐仍由调用方保证。
  ceph_assert(len % sector_size == 0);

  // 连接有效时才可查询单条命令的段数上限，低于 24.9 的版本按一段处理。
  ceph_assert(ctrlr != nullptr);
#if SPDK_VERSION >= SPDK_VERSION_NUM(24, 9, 0)
  const uint16_t max_sges = spdk_nvme_ctrlr_get_max_sges(ctrlr);
#else
  // Older SPDK (e.g. the built-in 20.x) has no public max_sges accessor, and
  // the field lives in the private struct spdk_nvme_ctrlr (nvme_internal.h) --
  // reaching into it is UB and breaks across versions/build configs. Default to
  // the safe, deadlock-free value of 1: every contiguous run becomes its own
  // command. That matches what old SPDK reports anyway (its TCP and vfio-user
  // transports both cap at 1); modern TCP reports 16, so this just costs a few
  // extra commands there while staying correct.
  const uint16_t max_sges = 1;
#endif

  // Pack the record's SGL into commands of at most max_sges segments each.
  // Bounding the segment count is what keeps SPDK from splitting a command
  // across more SGL descriptors than the transport supports -- the internal
  // splitting that exhausts the request pool and deadlocks under load. vfio-user
  // reports max_sges==1 (so each contiguous run is its own command -- a 1 MB
  // extent rides one command instead of 256 sector-sized ones); NVMe/TCP reports
  // 1 on older SPDK and 16 on recent; PCIe reports ~250, so a whole record's SGL
  // rides a single multi-segment command.
  // 一条待提交命令覆盖连续设备范围，内存可分散在多个段中。
  struct command_t {
    // 本命令首字节在命名空间中的绝对偏移。
    uint64_t off;
    // 按写入顺序记录每段的内存首地址和字节数。
    std::vector<std::pair<char*, uint32_t>> segs;
    // 累计本命令各段字节数，用于换算逻辑块数量。
    uint32_t bytes = 0;
  };
  // Owns everything the in-flight commands reference: the source bufferlist
  // (zero-copy segments point into it) and the coalesced hugepage buffers
  // (sub-sector / non-DMA runs). Outlives all commands.
  // 整批共享底层数据，避免先完成的命令释放其他命令仍需访问的内存。
  struct state_t {
    // 保留源缓冲链的引用，供直接传输的段借用。
    ceph::bufferlist keep;
    // 持有合并片段所用的大页缓冲区。
    std::vector<ceph::bufferptr> coalesced;
    // 按设备偏移排列待提交命令，完成顺序可以不同。
    std::vector<command_t> cmds;
  };
  // 用分片内共享指针把批次生命周期延长到并行操作结束。
  auto state = seastar::make_lw_shared<state_t>();
  // 复制缓冲链以保留底层引用，后续遍历仍使用传入的链。
  state->keep = bl;

  // 只在整段加入命令后推进设备字节位置，待合并的片段暂不计入。
  uint64_t run_off = offset;   // device offset of the next byte to place
  command_t cur;
  // 首条命令从调用方给定的绝对字节偏移开始。
  cur.off = offset;
  // 封存当前命令供稍后并行提交，此时尚未访问设备。
  auto flush_cmd = [&]() {
    // 没有数据段时跳过，避免生成零长度命令。
    if (cur.segs.empty()) {
      return;
    }
    // 移走已组装的段表，下一条命令紧接已分配的设备范围。
    state->cmds.push_back(std::move(cur));
    cur = command_t{};
    cur.off = run_off;
  };
  // 将一个可直接传输的整扇区段纳入当前批次。
  auto add_seg = [&](char* ptr, uint32_t slen) {
    // 当前命令已用完段数额度时先封存，再接纳新段。
    if (cur.segs.size() == max_sges) {
      flush_cmd();
    }
    // 保存借用地址，同时累计命令长度并推进全局设备位置。
    cur.segs.emplace_back(ptr, slen);
    cur.bytes += slen;
    run_off += slen;
  };

  // seastore lays records out as [block-aligned metadata][block-aligned data],
  // so each data extent already starts on a sector boundary and is referenced
  // in place (zero-copy); the sub-sector encoded-metadata fragments preceding
  // it are coalesced into one sector-aligned hugepage buffer. NVMe SGL rejects
  // sub-sector segments, so coalescing to sector granularity is what makes the
  // submit valid. On-disk bytes are unchanged.
  // 累计已遍历的源字节数，包含尚未加入命令的片段。
  size_t cum = 0;
  // 按原顺序暂存无法直接提交的片段，等待累计到扇区边界。
  std::vector<std::pair<char*, uint32_t>> pending;  // current sub-sector run
  // 只统计当前待合并片段的字节总数。
  size_t pending_len = 0;
  // 把连续的待合并片段复制成一个可供设备读取的段。
  auto flush_pending = [&]() {
    // 没有积压片段时无需分配中转内存。
    if (pending_len == 0) {
      return;
    }
    // 合并只改变内存布局，不能靠补零扩展设备写入范围。
    ceph_assert(pending_len % sector_size == 0);
    // 按实际待写字节数申请一块设备可访问的缓冲区。
    ceph::bufferptr b(create_spdk_dma(pending_len));
    size_t off = 0;
    // 顺次拼接原片段，每次复制后推进目标区内的字节偏移。
    for (auto& [p, l] : pending) {
      std::memcpy(b.c_str() + off, p, l);
      off += l;
    }
    // 整块合并结果只占用一个段描述符。
    add_seg(b.c_str(), (uint32_t)pending_len);
    // 把内存所有权移入批次，局部变量离开作用域后段地址仍有效。
    state->coalesced.push_back(std::move(b));
    // 清空已复制的片段和长度，允许后续对齐数据直接传输。
    pending.clear();
    pending_len = 0;
  };
  // 逐个检查源片段，保持记录内元数据和数据的原始次序。
  for (const auto& frag : bl.buffers()) {
    // 空片段不推进位置，也不消耗段数额度。
    if (frag.length() == 0) {
      continue;
    }
    // 适配段接口要求的可写指针类型，写命令只读取源内容。
    char* a = const_cast<char*>(frag.c_str());
    // 只有无积压、记录内起点与长度均对齐且首地址可转换时才直接引用。
    const bool passthrough =
      pending_len == 0 &&
      (cum % sector_size) == 0 &&
      (frag.length() % sector_size) == 0 &&
      spdk_vtophys(a, nullptr) != SPDK_VTOPHYS_ERROR;
    // 符合条件的片段按原长度加入命令，无需逐扇区复制。
    if (passthrough) {
      add_seg(a, frag.length());
    } else {
      // 否则把整个片段接到待合并区，避免越过尚未凑齐的前缀。
      pending.emplace_back(a, frag.length());
      pending_len += frag.length();
    }
    // 无论是否复制都推进源位置，用它判断何时重新到达扇区边界。
    cum += frag.length();
    // 一旦回到整扇区边界就合并积压片段，给下一片段保留直接传输机会。
    if (pending_len != 0 && (cum % sector_size) == 0) {
      flush_pending();
    }
  }
  // 先收尾待合并数据，再封存未达到段数上限的最后一条命令。
  flush_pending();
  flush_cmd();
  // 核对源链已完整遍历且没有遗留待合并字节。
  ceph_assert(cum == len);
  ceph_assert(pending_len == 0);

  // 各范围并行写入，某条失败时这里不会撤销其他已完成的写入。
  return io_ertr::parallel_for_each(
    state->cmds,
    [this, io_flags, FNAME](const command_t& c) -> io_ertr::future<> {
      // A single-segment command is a plain contiguous write -- skip the SGL
      // callback machinery (this is every command on NVMe/TCP).
      // 实际只有一段时走连续写，沿用同一组保护标志。
      if (c.segs.size() == 1) {
        return submit_io(true, c.off, c.segs[0].first, c.segs[0].second,
                         io_flags
        ).handle_exception([FNAME, off = c.off, bytes = c.bytes](auto e)
                           -> io_ertr::future<> {
          ERROR("poffset=0x{:x}~0x{:x} spdk io error -- {}", off, bytes, e);
          // 单段命令的提交或完成异常按输入输出错误汇入批次。
          return crimson::ct_error::input_output_error::make();
        }).then([] () -> io_ertr::future<> {
          return io_ertr::now();
        });
      }
      // 多段命令各自复制段描述符，底层数据仍由共享状态持有。
      auto ctx = std::make_unique<writev_ctx>();
      ctx->segs = c.segs;
      // 将该命令的绝对字节位置和总长度换算为原生块号和块数。
      uint64_t lba = c.off / sector_size;
      uint32_t lba_count = c.bytes / sector_size;
      // 移交游标所有权，提交失败由提交方释放，入队后由完成回调释放。
      return submit_writev(ctx.release(), lba, lba_count, io_flags
      ).handle_exception([FNAME, off = c.off, bytes = c.bytes](auto e)
                         -> io_ertr::future<> {
        ERROR("poffset=0x{:x}~0x{:x} spdk writev error -- {}", off, bytes, e);
        // 多段命令也转换为同一种错误，调用方无需区分提交方式。
        return crimson::ct_error::input_output_error::make();
      }).then([] () -> io_ertr::future<> {
        return io_ertr::now();
      });
    }
  // 捕获批次使两类缓冲区存活到并行操作结束，全部成功才返回成功。
  ).safe_then([state] {
    return io_ertr::now();
  });
}

namespace {
// Completion callback for raw admin/io commands: stores the status (0 ok, -1 err).
// 透传回调把等待标记改为成功零或失败负一，供等待循环读取。
void raw_complete(void* arg, const struct spdk_nvme_cpl* cpl)
{
  *static_cast<int*>(arg) = spdk_nvme_cpl_is_error(cpl) ? -1 : 0;
}
} // anonymous namespace

// 提交管理命令后主动轮询共享管理队列，直到命令完成或超时。
seastar::future<int> spdk_nvme_io::admin_raw(
  spdk_nvme_cmd& cmd, void* buf, size_t len)
{
  // 用共享对象保留回调写入的整数，初值一表示尚无完成项。
  auto result = seastar::make_lw_shared<int>(1);  // 1 == not-yet-complete
  int rc;
  {
    // 与定时轮询和其他管理提交互斥，仅在调用 SPDK 时持锁。
    std::lock_guard l(admin_mutex);
    // 传入调用方缓冲区及字节长度，回调只借用结果地址。
    rc = spdk_nvme_ctrlr_cmd_admin_raw(ctrlr, &cmd, buf, (uint32_t)len,
                                       raw_complete, result.get());
  }
  // 管理提交的任何非零返回都直接报失败，不进入轮询重试。
  if (rc != 0) {
    return seastar::make_ready_future<int>(-1);
  }
  // Bound the wait: a controller that never completes the command must not hang
  // the operation (and thus mount) forever.
  // 从提交成功后按单调时钟计算三十秒期限。
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(30);
  // 每轮检查回调是否改写结果或期限是否已到。
  return seastar::do_until(
    [result, deadline] {
      return *result != 1 ||
             std::chrono::steady_clock::now() >= deadline;
    },
    [this] {
      {
        // 其他分片可能正在收割管理完成项，尝试加锁失败时不阻塞事件循环。
        std::unique_lock l(admin_mutex, std::try_to_lock);
        // 取得管理锁才推进队列，可能同时派发其他管理命令的回调。
        if (l.owns_lock()) {
          spdk_nvme_ctrlr_process_admin_completions(ctrlr);
        }
      }
      // 先释放管理锁再让出执行权，下一轮重新检查结果。
      return seastar::yield();
    }
  ).then([result] {
    // 退出循环时仍无完成项就终止进程，超时本身不能取消设备对内存的访问。
    if (*result == 1) {
      // The command is still outstanding and may yet DMA into the caller's
      // buffer, which the caller frees once we return. Nothing can be released
      // safely, so treat the unresponsive controller as fatal.
      ceph_abort_msg("spdk nvme admin command timed out");
    }
    // 已有完成结果时将状态原样交给透传驱动。
    return *result;
  });
}

// 在本分片的数据队列透传命令，提交阶段和等待完成阶段分别推进。
seastar::future<int> spdk_nvme_io::io_raw(
  spdk_nvme_cmd& cmd, void* buf, size_t len)
{
  // 依赖已启动的队列及其轮询器派发完成回调。
  ceph_assert(qpair);
  // 提交循环和后续等待共用结果槽，一表示尚未得到终态。
  auto result = seastar::make_lw_shared<int>(1);
  // Keep a copy of cmd in the repeat state: an -ENOMEM retry runs after the
  // caller's (stack-local) command has gone out of scope.
  // 按值保留命令描述符供异步重试，缓冲区内容仍由调用方保持有效。
  return seastar::repeat([this, cmd, buf, len, result]() mutable {
    // 把命令副本、借用的缓冲区及字节数交给当前队列。
    int rc = spdk_nvme_ctrlr_cmd_io_raw(ctrlr, qpair, &cmd, buf, (uint32_t)len,
                                        raw_complete, result.get());
    // 请求池耗尽时先收割已有完成项，再让出事件循环重试同一命令。
    if (rc == -ENOMEM) {
      // Queue-full is flow control, not an error: drain completions and retry.
      spdk_nvme_qpair_process_completions(qpair, 0);
      return seastar::yield().then([] {
        return seastar::stop_iteration::no;
      });
    }
    // 其他提交错误直接写入失败状态，不再等设备回调。
    if (rc != 0) {
      *result = -1;
    }
    // 入队或遇到不可重试的错误后转入结果检查。
    return seastar::make_ready_future<seastar::stop_iteration>(
      seastar::stop_iteration::yes);
  }).then([result] {
    // 已知失败时立即返回，避免等待不会再来的完成通知。
    if (*result == -1) {
      return seastar::make_ready_future<int>(-1);
    }
    // The shard poller drives spdk_nvme_qpair_process_completions(). Bound the
    // wait so a controller that never completes the command cannot hang forever.
    // 三十秒只约束提交后的等待，先前的队列满重试不在期限内。
    const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
    // 循环检查完成状态和单调时钟，让出执行权以便分片轮询器收割命令。
    return seastar::do_until(
      [result, deadline] {
        return *result != 1 ||
               std::chrono::steady_clock::now() >= deadline;
      },
      [] { return seastar::yield(); }
    ).then([result] {
      // 期限已到且仍在途时终止进程，防止调用方提前释放设备仍可访问的内存。
      if (*result == 1) {
        // Outstanding at timeout: same as admin_raw(), the caller's buffer
        // cannot be released while the device may still DMA into it.
        ceph_abort_msg("spdk nvme io command timed out");
      }
      // 将完成回调写入的成功或失败状态返回给驱动。
      return *result;
    });
  });
}

// 从已挂接的命名空间读取字节容量，供打开流程填充设备信息。
uint64_t spdk_nvme_io::size_bytes() const
{
  return spdk_nvme_ns_get_size(ns);
}

// 返回探测时缓存的原生扇区字节数，供上层选择对齐粒度。
uint32_t spdk_nvme_io::block_size() const
{
  return sector_size;
}

}
