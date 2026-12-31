// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
//
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
  *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <unistd.h>
#include <stdlib.h>
#include <strings.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include <chrono>
#include <fstream>
#include <functional>
#include <map>
#include <thread>
#include <boost/intrusive/slist.hpp>

#include <spdk/nvme.h>
#include <spdk/version.h>

#include "include/intarith.h"
#include "include/stringify.h"
#include "include/types.h"
#include "include/compat.h"
#include "common/errno.h"
#include "common/debug.h"
#include "common/perf_counters.h"

#include "NVMEDevice.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "bdev(" << sn << ") "

using namespace std;

// 每个提交线程的队列预分配这么多个 DMA 段。
static constexpr uint16_t data_buffer_default_num = 1024;

// 每段可容纳 8192 字节，与命名空间的逻辑块大小分开计算。
static constexpr uint32_t data_buffer_size = 8192;

// 任务内直接存放最多 32 个段指针，超限时整张表另分配。
static constexpr uint16_t inline_segment_num = 32;

/* Default to 10 seconds for the keep alive value. This value is arbitrary. */
static constexpr uint32_t nvme_ctrlr_keep_alive_timeout_in_ms = 10000;

// SPDK 在轮询完成队列时用提交时传入的任务指针回调。
static void io_complete(void *t, const struct spdk_nvme_cpl *completion);

// 每条命令独立保存 DMA 段表和供 SPDK 遍历的游标。
struct IORequest {
  // 下一次取地址时访问的段下标，从零开始。
  uint16_t cur_seg_idx = 0;
  // 实际借出的段数，归还后清零供析构检查。
  uint16_t nseg;
  // 重定位后首段还可传输的字节数，零表示按常规段长度取数。
  uint32_t cur_seg_left = 0;
  // 短请求把地址表放在任务内，数据本身仍来自队列池。
  void *inline_segs[inline_segment_num];
  // 非空时替代整张内嵌表，下标仍从零开始。
  void **extra_segs = nullptr;
};

namespace bi = boost::intrusive;
// 空闲时借用 DMA 缓冲本身串链，出池后同一内存可承载数据。
struct data_cache_buf : public bi::slist_base_hook<bi::link_mode<bi::normal_link>>
{};

// 队列先声明任务接口，任务定义再反向引用所属队列。
struct Task;

// 管理器按传输标识复用驱动，多个提交线程共享同一个命名空间。
class SharedDriverData {
  // 注册时从一开始编号，与下发命令的块地址无关。
  unsigned id;
  // 保留传输标识副本，后续打开据此判断能否复用。
  spdk_nvme_transport_id trid;
  // 控制器负责管理命令和分配各线程的队列对。
  spdk_nvme_ctrlr *ctrlr;
  // 注册时选定编号为一的命名空间，所有数据命令都发往这里。
  spdk_nvme_ns *ns;
  // 每个扩展扇区的字节数，也是提交时换算逻辑块的除数。
  uint32_t block_size = 0;
  // 缓存命名空间的字节容量，设备打开时再向下对齐。
  uint64_t size = 0;
  // 仅非 PCIe 传输启动管理线程，与数据队列轮询分开。
  std::thread admin_thread;

  public:
  // 登记打开的设备裸指针，增删方法自身没有加锁。
  std::vector<NVMEDevice*> registered_devices;
  // 允许线程队列直接取得控制器、命名空间和块大小。
  friend class SharedDriverQueueData;
  // 在控制器挂接成功后固定设备几何参数并按传输类型启动保活。
  SharedDriverData(unsigned id_, const spdk_nvme_transport_id& trid_,
                   spdk_nvme_ctrlr *c, spdk_nvme_ns *ns_)
      : id(id_),
        trid(trid_),
        ctrlr(c),
        ns(ns_) {
    // 读取扩展扇区大小，保证设备校验和队列换算使用同一单位。
    block_size = spdk_nvme_ns_get_extended_sector_size(ns);
    // 保存容量字节数，避免把它当作扇区个数。
    size = spdk_nvme_ns_get_size(ns);
    // 本地 PCIe 在此结束初始化，不启动下面的管理循环。
    if (trid.trtype == SPDK_NVME_TRANSPORT_PCIE) {
      return;
    }

    // For Non-PCIe transport, we need to send keep-alive periodically.
    // 线程捕获驱动自身，运行期间需要控制器保持有效。
    admin_thread = std::thread(
      [this]() {
	int rc;
        // 循环没有停止条件，设备注销也不会结束保活。
        while (true) {
	  // 推进管理队列以服务保活，数据完成由提交线程另行收割。
	  rc = spdk_nvme_ctrlr_process_admin_completions(ctrlr);
          // 管理轮询出错触发断言，此处没有重连路径。
          ceph_assert(rc >= 0);
          // 两轮管理处理之间休眠一秒。
          sleep(1);
        }
      }
    );
  }

  // 复用判断交给 SPDK 比较传输标识，返回零表示相等。
  bool is_equal(const spdk_nvme_transport_id& trid2) const {
    return spdk_nvme_transport_id_compare(&trid, &trid2) == 0;
  }
  // 析构只等待已启动的管理线程，循环内未见对应的退出信号。
  ~SharedDriverData() {
    // PCIe 路径未创建线程，可直接跳过等待。
    if (admin_thread.joinable()) {
      admin_thread.join();
    }
  }

  // 打开成功后登记设备，登记表不接管对象所有权。
  void register_device(NVMEDevice *device) {
    registered_devices.push_back(device);
  }

  // 关闭只移除匹配实例，保留其他打开者和共享驱动。
  void remove_device(NVMEDevice *device) {
    std::vector<NVMEDevice*> new_devices;
    // 逐项筛出其余设备，同一指针的重复登记也一并去掉。
    for (auto &&it : registered_devices) {
      if (it != device)
        new_devices.push_back(it);
    }
    // 用过滤后的表替换旧表，临时容器只释放指针数组。
    registered_devices.swap(new_devices);
  }

  // 向块设备提供按字节计的对齐粒度。
  uint32_t get_block_size() {
    return block_size;
  }
  // 返回尚未经设备层掩码截断的容量。
  uint64_t get_size() {
    return size;
  }
};

// 每个提交线程独占一个队列对，提交和完成在该线程串行操作空闲链。
class SharedDriverQueueData {
  // 记录首次构造队列的设备，完成回调实际取任务自己的设备。
  NVMEDevice *bdev;
  // 保留首次提交选中的共享驱动，后续提交不会重新绑定。
  SharedDriverData *driver;
  // 向该控制器申请线程专用的队列对。
  spdk_nvme_ctrlr *ctrlr;
  // 当前队列所有命令固定使用的命名空间。
  spdk_nvme_ns *ns;
  // 日志前缀引用此字符串，本构造函数未给它赋设备地址。
  std::string sn;
  // 以字节为单位把任务偏移和长度换算为逻辑块。
  uint32_t block_size;
  // 软件允许的最大在途命令数，预留一个队列槽。
  uint32_t max_queue_depth;
  // 同一队列对既接收命令也供本线程轮询完成。
  struct spdk_nvme_qpair *qpair;
  // 整批借齐一条命令的段，写方向还要预填数据。
  int alloc_buf_from_pool(Task *t, bool write);

  public:
    // 成功提交后递增，完成回调入口递减，不含尚未下发的任务。
    uint32_t current_queue_depth = 0;
    // 这两个序号仅见于日志，批次结束依据上下文的运行计数。
    std::atomic_ulong completed_op_seq, queue_op_seq;
    // 空闲链维护段数，借用前可一次判断是否够用。
    bi::slist<data_cache_buf, bi::constant_time_size<true>> data_buf_list;
    // 从链首开始下发，任务发完后仍要轮询到批次计数归零。
    void _aio_handle(Task *t, IOContext *ioc);

    // 首次提交时从共享驱动取固定参数，并为当前线程准备传输资源。
    SharedDriverQueueData(NVMEDevice *bdev, SharedDriverData *driver)
      : bdev(bdev),
        driver(driver) {
    // 从同一驱动取得建队列的控制器和收发数据的命名空间。
    ctrlr = driver->ctrlr;
    ns = driver->ns;
    // 采用打开设备时使用的扇区大小。
    block_size = driver->block_size;

    struct spdk_nvme_io_qpair_opts opts = {};
    // 先读取该控制器的默认队列参数，再覆盖优先级。
    spdk_nvme_ctrlr_get_default_io_qpair_opts(ctrlr, &opts, sizeof(opts));
    // 将此队列对的请求优先级设为紧急。
    opts.qprio = SPDK_NVME_QPRIO_URGENT;
    // usable queue depth should minus 1 to avoid overflow.
    // 按实际默认队列大小减一限流，不能直接用探测时请求的上限。
    max_queue_depth = opts.io_queue_size - 1;
    // 分配失败直接触发断言，没有降级到其他后端的分支。
    qpair = spdk_nvme_ctrlr_alloc_io_qpair(ctrlr, &opts, sizeof(opts));
    ceph_assert(qpair != NULL);

    // allocate spdk dma memory
    // 每个队列一次备齐 1024 段，合计 8 MiB 数据空间。
    for (uint16_t i = 0; i < data_buffer_default_num; i++) {
      // 按页对齐申请清零的 DMA 内存，供后续命令反复借用。
      void *b = spdk_dma_zmalloc(data_buffer_size, CEPH_PAGE_SIZE, NULL);
      // 任一段申请失败都会触发断言，不能带着缩水的池继续。
      if (!b) {
        derr << __func__ << " failed to create memory pool for nvme data buffer" << dendl;
        ceph_assert(b);
      }
      // 将新段作为空闲链节点，尚未归属任何任务。
      data_buf_list.push_front(*reinterpret_cast<data_cache_buf *>(b));
    }
  }

  // 线程局部队列析构时应已收回所有在途任务的段。
  ~SharedDriverQueueData() {
    // 已分配的队列对先交还控制器。
    if (qpair) {
      spdk_nvme_ctrlr_free_io_qpair(qpair);
    }

    // 逐个释放仍在空闲链上的 DMA 段，借出中的段不在此链。
    data_buf_list.clear_and_dispose(spdk_dma_free);
  }
};

// 一项任务对应一次命令提交，同步大读另用栈上主任务汇总结果。
struct Task {
  // 完成时从发起设备取上层回调及私有参数。
  NVMEDevice *device;
  // 入链前绑定批次，运行计数与借段记账均归该上下文。
  IOContext *ctx = nullptr;
  // 提交和完成两端按同一命令类型分派。
  IOCommand command;
  // 设备内的绝对字节偏移，随机读在建任务前已对齐。
  uint64_t offset;
  // 实际传输字节数，可能包含随机读两端多读的数据。
  uint64_t len;
  // 写任务接收从调用方链头切下的区间，待提交时复制到 DMA 段。
  bufferlist bl;
  // 读完成时执行，闭包保存本片对应的目标地址和有效范围。
  std::function<void()> fill_cb;
  // 串接同一上下文的待提交任务，空指针标识链尾。
  Task *next = nullptr;
  // 读任务初值零走异步回收，初值一表示同步读尚未完成。
  int64_t return_code;
  // 拆分的同步读指回栈上主任务，普通异步读不设此指针。
  Task *primary = nullptr;
  // 零初始化使尚未借段的任务能通过析构检查。
  IORequest io_request = {};
  // 下发前绑定队列，完成时必须向原池还段。
  SharedDriverQueueData *queue = nullptr;
  // reference count by subtasks.
  // 仅计算仍存活的读子任务，最后一个析构后主任务才可置成功。
  int ref = 0;
  // 普通任务沿用传入状态，读子任务从主任务继承同步标记。
  Task(NVMEDevice *dev, IOCommand c, uint64_t off, uint64_t l, int64_t rc = 0,
       Task *p = nullptr)
    : device(dev), command(c), offset(off), len(l),
      return_code(rc), primary(p) {
        // 有主任务时先增加引用，再复制其未完成状态。
        if (primary) {
          primary->ref++;
          return_code = primary->return_code;
        }
     }
  // 子任务析构负责撤销一次引用，主任务本身由同步调用栈持有。
  ~Task() {
    if (primary)
      primary->ref--;
    // 销毁任务前必须已经把借用的段全部归还。
    ceph_assert(!io_request.nseg);
  }
  // 回收的是内存缓冲，文件占用的设备区间仍由上层分配器管理。
  void release_segs(SharedDriverQueueData *queue_data) {
    // 外置表保存全部地址，不能再重复归还内嵌表中的段。
    if (io_request.extra_segs) {
      // 遍历本任务借出的地址，把每段重新挂回所属队列的空闲链。
      for (uint16_t i = 0; i < io_request.nseg; i++) {
        auto buf = reinterpret_cast<data_cache_buf *>(io_request.extra_segs[i]);
        queue_data->data_buf_list.push_front(*buf);
      }
      // 数据段已入池，此处释放的是额外申请的指针表。
      delete io_request.extra_segs;
    // 使用内嵌表时只需归还数据段，零段任务可直接跳过。
    } else if (io_request.nseg) {
      // 按实际借出数遍历，避免把未使用的槽位当作地址。
      for (uint16_t i = 0; i < io_request.nseg; i++) {
        auto buf = reinterpret_cast<data_cache_buf *>(io_request.inline_segs[i]);
        queue_data->data_buf_list.push_front(*buf);
      }
    }
    // 先从批次扣掉原段数，再清零任务记录。
    ctx->total_nseg -= io_request.nseg;
    io_request.nseg = 0;
  }

  // 从首段内的字节偏移开始，连续拷出调用方要求的有效区间。
  void copy_to_buf(char *buf, uint64_t off, uint64_t len) {
    uint64_t copied = 0;
    uint64_t left = len;
    // 按借段时选定的表查地址，两种布局都从第零段开始。
    void **segs = io_request.extra_segs ? io_request.extra_segs : io_request.inline_segs;
    uint16_t i = 0;
    // 每轮消费一段中的有效部分，直到目标字节数全部填满。
    while (left > 0) {
      char *src = static_cast<char*>(segs[i++]);
      // 最多复制当前段剩余空间，也不能越过用户请求的末尾。
      uint64_t need_copy = std::min(left, data_buffer_size-off);
      // 源地址跳过前缀，目标地址接在此前已复制的字节之后。
      memcpy(buf+copied, src+off, need_copy);
      // 只有首段需跳过对齐前缀，后续段从头复制。
      off = 0;
      // 用同一复制量推进目标位置并缩减剩余长度。
      left -= need_copy;
      copied += need_copy;
    }
  }
};

// SPDK 要求从命令内某个字节位置重新遍历散布聚集表时调用。
static void data_buf_reset_sgl(void *cb_arg, uint32_t sgl_offset)
{
  Task *t = static_cast<Task*>(cb_arg);
  // 用固定段容量定位起始下标，并计算该段起点相对命令的偏移。
  uint32_t i = sgl_offset / data_buffer_size;
  uint32_t offset = i * data_buffer_size;
  // 允许游标恰好落在表尾，下一次取段会返回空范围。
  ceph_assert(i <= t->io_request.nseg);

  // 从定位到的段开始计算右端点，找到覆盖指定位置的段即停止。
  for (; i < t->io_request.nseg; i++) {
    offset += data_buffer_size;
    // 右端点不属于当前段，恰在边界的偏移应从下一段取数。
    if (offset > sgl_offset) {
      // 尾段可能未填满，右端点不能超过命令长度。
      if (offset > t->len)
        offset = t->len;
      break;
    }
  }

  // 保存下次取段的下标以及从指定位置到段尾的有效字节数。
  t->io_request.cur_seg_idx = i;
  t->io_request.cur_seg_left = offset - sgl_offset;
  return ;
}

// 向 SPDK 返回下一个可传输的地址和长度，并推进任务自己的游标。
static int data_buf_next_sge(void *cb_arg, void **address, uint32_t *length)
{
  uint32_t size;
  void *addr;
  Task *t = static_cast<Task*>(cb_arg);
  // 已越过最后一段时用空地址和零长度表示结束。
  if (t->io_request.cur_seg_idx >= t->io_request.nseg) {
    *length = 0;
    *address = 0;
    return 0;
  }

  // 外置表与内嵌表互斥，按当前下标取得段首。
  addr = t->io_request.extra_segs ? t->io_request.extra_segs[t->io_request.cur_seg_idx] : t->io_request.inline_segs[t->io_request.cur_seg_idx];

  // 非尾段默认传输整段。
  size = data_buffer_size;
  // 仅最后一段需要检查命令长度是否为段容量的整数倍。
  if (t->io_request.cur_seg_idx == t->io_request.nseg - 1) {
      uint64_t tail = t->len % data_buffer_size;
      // 余数为零仍保留整段长度，不能把最后一整段截掉。
      if (tail) {
        size = (uint32_t) tail;
      }
  }
 
  // 重定位后的第一次取段仅暴露从指定偏移开始的后缀。
  if (t->io_request.cur_seg_left) {
    // 用有效段长减去剩余量得到段内起点，短尾段也按有效长度算。
    *address = (void *)((uint64_t)addr + size - t->io_request.cur_seg_left);
    *length = t->io_request.cur_seg_left;
    // 消耗一次性偏移，后续段恢复从段首读取。
    t->io_request.cur_seg_left = 0;
  } else {
    // 没有待处理的偏移时直接交出整段有效范围。
    *address = addr;
    *length = size;
  }
  
  // 每次成功提供一段后前移，下次调用不会重复该段。
  t->io_request.cur_seg_idx++;
  return 0;
}

// 按命令长度一次借齐 DMA 段，池不足时保持任务和空闲链原状。
int SharedDriverQueueData::alloc_buf_from_pool(Task *t, bool write)
{
  // 以字节长度除以段容量，末尾不足一段也占用一个缓冲。
  uint64_t count = t->len / data_buffer_size;
  if (t->len % data_buffer_size)
    ++count;
  void **segs;
  // 在摘取首段之前检查总量，调用方可保留当前任务等待完成回收。
  if (count > data_buf_list.size())
    return -ENOMEM;
  // 不超过内嵌上限时省去单独分配地址表的开销。
  if (count <= inline_segment_num) {
    segs = t->io_request.inline_segs;
  } else {
    // 超限后整张表改用动态数组，数据缓冲仍从原池借用。
    t->io_request.extra_segs = new void*[count];
    segs = t->io_request.extra_segs;
  }
  // 逐段记录链首地址并摘链，避免后续命令复用在途内存。
  for (uint16_t i = 0; i < count; i++) {
    // 前面已核对总数，同线程取段期间不应提前耗尽。
    ceph_assert(!data_buf_list.empty());
    segs[i] = &data_buf_list.front();
    ceph_assert(segs[i] != nullptr);
    data_buf_list.pop_front();
  }
  // 同时登记任务持有量和批次总量，完成时据此扣回。
  t->io_request.nseg = count;
  t->ctx->total_nseg += count;
  // 读命令由设备填充，只有写命令需要预先复制输入。
  if (write) {
    // 用一个迭代器跨越原链的多个片段，保持字节次序。
    auto blp = t->bl.begin();
    uint32_t len = 0;
    uint16_t i = 0;
    // 先填满除末段外的各段，累计已经复制的字节数。
    for (; i < count - 1; ++i) {
      blp.copy(data_buffer_size, static_cast<char*>(segs[i]));
      len += data_buffer_size;
    }
    // 最后一段只复制剩余数据，恰好整除时仍复制完整一段。
    blp.copy(t->bl.length() - len, static_cast<char*>(segs[i]));
  }

  return 0;
}

// 在提交线程交替处理完成和下发任务，直到该上下文没有运行项。
void SharedDriverQueueData::_aio_handle(Task *t, IOContext *ioc)
{
  dout(20) << __func__ << " start" << dendl;

  int r = 0;
  uint64_t lba_off, lba_count;
  // 单次轮询的完成数上限为零时交由 SPDK 决定。
  uint32_t max_io_completion = (uint32_t)g_conf().get_val<uint64_t>("bluestore_spdk_max_io_completion");
  // 空轮询后的休眠时间以微秒计。
  uint64_t io_sleep_in_us = g_conf().get_val<uint64_t>("bluestore_spdk_io_sleep");

  // 运行计数包括已接管但还在等槽位的任务，链耗尽后仍需收尾。
  while (ioc->num_running) {
 again:
    dout(40) << __func__ << " polling" << dendl;
    // 队列里已有命令才轮询，首次进入可直接下发。
    if (current_queue_depth) {
      // 轮询会同步进入完成回调，释放队列槽位和借出的段。
      r = spdk_nvme_qpair_process_completions(qpair, max_io_completion);
      // 轮询失败直接终止，不能当作暂时没有完成项。
      if (r < 0) {
        ceph_abort();
      } else if (r == 0) {
        // 本轮没有进展才休眠，随后仍会尝试提交剩余任务。
        usleep(io_sleep_in_us);
      }
    }

    // 只有本轮命令成功下发才前移，回跳轮询时保留当前任务。
    for (; t; t = t->next) {
      // 队列已满则先收割完成项，不再向控制器追加命令。
      if (current_queue_depth == max_queue_depth) {
        // no slots
        goto again;
      }

      // 记录归还资源的队列，并将已对齐的字节区间换成起始块和块数。
      t->queue = this;
      lba_off = t->offset / block_size;
      lba_count = t->len / block_size;
      switch (t->command) {
        case IOCommand::WRITE_COMMAND:
        {
          dout(20) << __func__ << " write command issued " << lba_off << "~" << lba_count << dendl;
          // 写入前借段并把任务数据复制进去。
          r = alloc_buf_from_pool(t, true);
          // 段数不足时还没提交当前写，先轮询再从该任务重试。
          if (r < 0) {
            goto again;
          }

          // 传入段表遍历回调和任务指针，提交成功后由完成回调收尾。
          r = spdk_nvme_ns_cmd_writev(
              ns, qpair, lba_off, lba_count, io_complete, t, 0,
              data_buf_reset_sgl, data_buf_next_sge);
          // 写命令被拒时不会等到正常完成，清空上下文链指针并回收当前任务。
          if (r < 0) {
            derr << __func__ << " failed to do write command: " << cpp_strerror(r) << dendl;
            t->ctx->nvme_task_first = t->ctx->nvme_task_last = nullptr;
            // 先还段再销毁任务，随后中止进程，不向上层报告部分成功。
            t->release_segs(this);
            delete t;
            ceph_abort();
          }
          break;
        }
        case IOCommand::READ_COMMAND:
        {
          dout(20) << __func__ << " read command issued " << lba_off << "~" << lba_count << dendl;
          // 读只需借出目标段，设备写入后再由完成回调拷回。
          r = alloc_buf_from_pool(t, false);
          // 暂时借不到足够的段时保留当前读任务，回到轮询处。
          if (r < 0) {
            goto again;
          }

          // 让 SPDK 通过相同的段表接口获取读目标地址。
          r = spdk_nvme_ns_cmd_readv(
              ns, qpair, lba_off, lba_count, io_complete, t, 0,
              data_buf_reset_sgl, data_buf_next_sge);
          // 读提交失败走还段、删除任务和中止路径，没有上层重试通知。
          if (r < 0) {
            derr << __func__ << " failed to read: " << cpp_strerror(r) << dendl;
            t->release_segs(this);
            delete t;
            ceph_abort();
          }
          break;
        }
        // 此分支要求链中已有刷新任务，公开的 flush 并不构造它。
        case IOCommand::FLUSH_COMMAND:
        {
          dout(20) << __func__ << " flush command issueed " << dendl;
          // 刷新针对命名空间，无须数据段和逻辑块区间。
          r = spdk_nvme_ns_cmd_flush(ns, qpair, io_complete, t);
          // 提交失败仍走任务清理并终止，不能将其当作刷新完成。
          if (r < 0) {
            derr << __func__ << " failed to flush: " << cpp_strerror(r) << dendl;
            t->release_segs(this);
            delete t;
            ceph_abort();
          }
          break;
        }
      }
      // 仅成功下发的命令占用槽位，资源不足的回跳不会重复计数。
      current_queue_depth++;
    }
  }

  dout(20) << __func__ << " end" << dendl;
}

#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "bdev "

// 进程内管理器串行查找共享驱动，并把实际探测交给环境线程。
class NVMEManager {
 public:
  // 打开线程在栈上建立探测上下文，等待工作线程写回结果。
  struct ProbeContext {
    // 保存本次请求的目标，供探测回调筛选候选控制器。
    spdk_nvme_transport_id trid;
    // 挂接回调经此指针把控制器登记到发起探测的管理器。
    NVMEManager *manager;
    // 初始为空，只有成功挂接才填入共享驱动。
    SharedDriverData *driver;
    // 等待结束标记与探测成功分开，失败或停机也能结束等待。
    bool done;
  };

 private:
  // 串行化整个查找和探测过程，等待结果期间仍阻止其他打开者进入。
  ceph::mutex lock = ceph::make_mutex("NVMEManager::lock");
  // 由队列锁保护，析构设置后工作线程结束取件。
  bool stopping = false;
  // 保存可复用的驱动指针，设备关闭不会从这里移除驱动。
  std::vector<SharedDriverData*> shared_driver_datas;
  // 首次未命中时才启动，负责初始化 SPDK 环境并执行探测。
  std::thread dpdk_thread;
  // 保护队列、停止标记和结果交接，等待时只释放这把锁。
  ceph::mutex probe_queue_lock = ceph::make_mutex("NVMEManager::probe_queue_lock");
  // 工作线程等请求、打开线程等结果，共用条件变量并各自复查条件。
  ceph::condition_variable probe_queue_cond;
  // 按入队顺序保存借用的上下文指针，调用方等到完成才离开栈帧。
  std::list<ProbeContext*> probe_queue;

 public:
  // 构造阶段不启动线程，未使用此后端时无需初始化环境。
  NVMEManager() {}
  // 通知环境线程停止，释放队列锁后再等它退出。
  ~NVMEManager() {
    // 从未启动过环境线程时没有需要唤醒的等待者。
    if (!dpdk_thread.joinable())
      return;
    {
      // 与工作线程检查停止标记使用同一把锁，避免错过退出条件。
      std::lock_guard guard(probe_queue_lock);
      stopping = true;
      // 唤醒可能正在空队列上等待的线程。
      probe_queue_cond.notify_all();
    }
    // 此时工作线程可以重新取得队列锁并完成退出清理。
    dpdk_thread.join();
  }

  // 命中时直接借出驱动，否则等待一次探测并检查挂接结果。
  int try_get(const spdk_nvme_transport_id& trid, SharedDriverData **driver);
  // 挂接回调在打开者仍持有管理器锁期间登记唯一驱动。
  void register_ctrlr(const spdk_nvme_transport_id& trid, spdk_nvme_ctrlr *c, SharedDriverData **driver) {
    // 检查外层查找仍处于互斥区，回调本身不再获取该锁。
    ceph_assert(ceph_mutex_is_locked(lock));
    spdk_nvme_ns *ns;
    // 至少要有一个命名空间才能为块设备建立映射。
    int num_ns = spdk_nvme_ctrlr_get_num_ns(c);
    ceph_assert(num_ns >= 1);
    // 多个命名空间也只使用第一个，不汇总容量。
    if (num_ns > 1) {
      dout(0) << __func__ << " namespace count larger than 1, currently only use the first namespace" << dendl;
    }
    // 固定按编号一获取命名空间，取不到即中止。
    ns = spdk_nvme_ctrlr_get_ns(c, 1);
    if (!ns) {
      derr << __func__ << " failed to get namespace at 1" << dendl;
      ceph_abort();
    }
    dout(1) << __func__ << " successfully attach nvme device at" << trid.traddr << dendl;

    // only support one device per osd now!
    // 已有驱动时禁止再登记第二个，与线程队列只绑定一次相呼应。
    ceph_assert(shared_driver_datas.empty());
    // index 0 is occurred by master thread
    // 从一开始分配驱动编号，并让共享驱动缓存命名空间参数。
    shared_driver_datas.push_back(new SharedDriverData(shared_driver_datas.size()+1, trid, c, ns));
    // 将新登记的指针写回探测上下文，等待方稍后按它判断成功。
    *driver = shared_driver_datas.back();
  }
};

// 所有设备实例通过同一管理器查找已挂接控制器。
static NVMEManager manager;

// 探测阶段逐个决定是否挂接，并为选中的控制器填写请求参数。
static bool probe_cb(void *cb_ctx, const struct spdk_nvme_transport_id *trid, struct spdk_nvme_ctrlr_opts *opts)
{
  NVMEManager::ProbeContext *ctx = static_cast<NVMEManager::ProbeContext*>(cb_ctx);
  bool do_attach = false;

  // 本地枚举可能返回多个 PCIe 设备，只接受传输标识匹配者。
  if (trid->trtype == SPDK_NVME_TRANSPORT_PCIE) {
    do_attach = spdk_nvme_transport_id_compare(&ctx->trid, trid) == 0;
    // 不匹配只记录并跳过，仍允许继续枚举其他候选。
    if (!do_attach) {
      dout(0) << __func__ << " device traddr (" << ctx->trid.traddr
              << ") not match " << trid->traddr << dendl;
    }
  } else {
    // for non-pcie devices, should always match the specified trid
    // 非 PCIe 探测已指定目标，这里断言回传标识与请求一致。
    assert(!spdk_nvme_transport_id_compare(&ctx->trid, trid));
    do_attach = true;
  }

  // 只改动准备挂接的控制器选项。
  if (do_attach) {
    dout(0) << __func__ << " found device at: "
	    << "trtype=" << spdk_nvme_transport_id_trtype_str(trid->trtype) << ", "
	    << "traddr=" << trid->traddr << dendl;

    // 队列大小和请求数都申请到十六位上限，实际深度在建队列时读取。
    opts->io_queue_size = UINT16_MAX;
    opts->io_queue_requests = UINT16_MAX;
    // 保活超时以毫秒给出，与管理线程每轮休眠秒数分开。
    opts->keep_alive_timeout_ms = nvme_ctrlr_keep_alive_timeout_in_ms;
  }

  // 返回假时 SPDK 不应为该候选执行挂接。
  return do_attach;
}

// 控制器挂接完成后通过探测上下文返回共享驱动。
static void attach_cb(void *cb_ctx, const struct spdk_nvme_transport_id *trid,
                      struct spdk_nvme_ctrlr *ctrlr, const struct spdk_nvme_ctrlr_opts *opts)
{
  auto ctx = static_cast<NVMEManager::ProbeContext*>(cb_ctx);
  // 先登记命名空间，探测调用返回后才由工作线程发布完成标记。
  ctx->manager->register_ctrlr(ctx->trid, ctrlr, &ctx->driver);
}

// 调用方已验证十六进制字符，这里分别换算数字和大小写字母。
static int hex2dec(unsigned char c)
{
  if (isdigit(c))
    return c - '0';
  else if (isupper(c))
    return c - 'A' + 10;
  else
    return c - 'a' + 10;
}

// 从最低有效位查找可用核心，返回从一开始的位号。
static int find_first_bitset(const string& s)
{
  auto e = s.rend();
  // 可选的十六进制前缀不参与反向扫描。
  if (s.compare(0, 2, "0x") == 0 ||
      s.compare(0, 2, "0X") == 0) {
    advance(e, -2);
  }
  auto p = s.rbegin();
  // 从最右字符开始，每跳过一个零就跨过四个二进制位。
  for (int pos = 0; p != e; ++p, pos += 4) {
    // 扫描途中遇到非法字符返回负值，找到置位后不再检查更高位。
    if (!isxdigit(*p)) {
      return -EINVAL;
    }
    // 首个非零字符内用从一计数的最低置位位置补齐总位号。
    if (int val = hex2dec(*p); val != 0) {
      return pos + ffs(val);
    }
  }
  // 没有找到任何置位时返回零，调用方会拒绝该配置。
  return 0;
}

// 在管理器锁内先查已有驱动，未命中才排队并等待探测结果。
int NVMEManager::try_get(const spdk_nvme_transport_id& trid, SharedDriverData **driver)
{
  // 持锁跨越等待，避免并发打开者都在登记前判定未命中。
  std::lock_guard l(lock);
  // 只按传输标识复用，匹配时无须重新读取环境参数。
  for (auto &&it : shared_driver_datas) {
    if (it->is_equal(trid)) {
      // 把已有指针交给打开者，不重复启动管理线程。
      *driver = it;
      return 0;
    }
  }

  // 核心掩码既传给环境，也用于挑选主核心。
  auto coremask_arg = g_conf().get_val<std::string>("bluestore_spdk_coremask");
  // 查找最低置位，空掩码和扫描到的非法字符都不能提供核心。
  int m_core_arg = find_first_bitset(coremask_arg);
  // at least one core is needed for using spdk
  // 两类无效结果在此统一映射为找不到可用核心。
  if (m_core_arg <= 0) {
    derr << __func__ << " invalid bluestore_spdk_coremask, "
	 << "at least one core is needed" << dendl;
    return -ENOENT;
  }
  // 位号从一开始，环境所需的核心编号从零开始。
  m_core_arg -= 1;

  // 配置按 MB 指定每个实例的 DPDK 内存，直接转为三十二位值。
  uint32_t mem_size_arg = (uint32_t)g_conf().get_val<Option::size_t>("bluestore_spdk_mem");

  // 仅首次创建环境线程，后续请求沿用首次捕获的环境和传输标识。
  if (!dpdk_thread.joinable()) {
    dpdk_thread = std::thread(
      // 按值保存配置和目标，使工作线程不依赖此次调用的局部变量。
      [this, coremask_arg, m_core_arg, mem_size_arg, trid]() {
        struct spdk_env_opts opts;
        struct spdk_pci_addr addr;
        int r;

        // 指明选项结构大小后用库默认值初始化，再覆盖本实例配置。
        opts.opts_size = sizeof(opts);
        spdk_env_opts_init(&opts);

        bool local_pci_device = false;
        // 只有本地 PCIe 目标需要尝试解析总线地址。
        if (trid.trtype == SPDK_NVME_TRANSPORT_PCIE) {
          int rc = spdk_pci_addr_parse(&addr, trid.traddr);
          // 地址解析成功才限制枚举范围，两个版本分支使用不同字段名。
          if (!rc) {
            local_pci_device = true;
#if SPDK_VERSION >= SPDK_VERSION_NUM(21, 1, 0)
            opts.pci_allowed = &addr;
#else
            opts.pci_whitelist = &addr;
#endif
            // 限定为一个本地地址，解析失败则保留按标识探测的路径。
            opts.num_pci_addr = 1;
          }
        }

        // 为环境设置实例名、可用核心掩码和前面选出的主核心。
        opts.name = "nvme-device-manager";
        opts.core_mask = coremask_arg.c_str();
#if SPDK_VERSION >= SPDK_VERSION_NUM(21, 1, 0)
        opts.main_core = m_core_arg;
#else
        opts.master_core = m_core_arg;
#endif
        // 把内存额度交给环境初始化，此处没有检查初始化返回值。
        opts.mem_size = mem_size_arg;
        spdk_env_init(&opts);
        // 初始化后解除当前线程的亲和性绑定。
        spdk_unaffinitize_thread();

        // 持队列锁检查停止条件、取件和发布结果，空闲等待时才释放它。
        std::unique_lock l(probe_queue_lock);
        // 停止后不再探测新请求，剩余等待者在循环外统一通知。
        while (!stopping) {
          // 非空时取走最早提交的栈上上下文，持锁完成本次探测。
          if (!probe_queue.empty()) {
            ProbeContext* ctxt = probe_queue.front();
            probe_queue.pop_front();
            // 本地枚举传空目标再由回调筛选，其他情况使用线程启动时捕获的标识。
            r = spdk_nvme_probe(local_pci_device ? NULL : &trid, ctxt, probe_cb, attach_cb, NULL);
            // 探测报错时预期没有挂接结果，仍须执行下方完成通知。
            if (r < 0) {
              ceph_assert(!ctxt->driver);
              derr << __func__ << " device probe nvme failed" << dendl;
            }
            // 先写结束标记再通知，打开者重新取得队列锁后可检查驱动指针。
            ctxt->done = true;
            probe_queue_cond.notify_all();
          } else {
            // 等待会释放队列锁，醒来后重新检查停止标记和队列。
            probe_queue_cond.wait(l);
          }
        }
        // 停机时只标记剩余请求已结束，未挂接的驱动指针仍为空。
        for (auto p : probe_queue)
          p->done = true;
        // 唤醒所有等待者，使其能按各自上下文结束等待。
        probe_queue_cond.notify_all();
      }
    );
  }

  // 局部对象以空结果入队，等待结束前必须一直存活。
  ProbeContext ctx{trid, this, nullptr, false};
  {
    // 在仍持管理器锁时取得队列锁，使入队和检查完成标记连续进行。
    std::unique_lock l(probe_queue_lock);
    // 此处入队后没有通知，若工作线程已在空队列上睡眠就可能一直等待。
    probe_queue.push_back(&ctx);
    // 循环复查本请求的完成标记，等待期间释放队列锁供探测线程取件。
    while (!ctx.done)
      probe_queue_cond.wait(l);
  }
  // 探测出错、没有匹配或停机都可能只有结束标记而没有驱动。
  if (!ctx.driver)
    return -1;
  // 仅在取得有效驱动时才写调用方的输出指针。
  *driver = ctx.driver;

  return 0;
}

// 轮询线程按命令类型回收任务，并按批次决定回调或唤醒等待者。
void io_complete(void *t, const struct spdk_nvme_cpl *completion)
{
  // 从命令私有参数恢复任务、所属批次和实际提交队列。
  Task *task = static_cast<Task*>(t);
  IOContext *ctx = task->ctx;
  SharedDriverQueueData *queue = task->queue;

  // 回调依赖提交前建立的两个关联，缺少任一项都无法正确记账。
  ceph_assert(queue != NULL);
  ceph_assert(ctx != NULL);
  // 先释放一个命令槽，批次运行数另按通知方式扣减。
  --queue->current_queue_depth;
  // 写完成状态异常直接触发断言，不转换为可重试的返回码。
  if (task->command == IOCommand::WRITE_COMMAND) {
    ceph_assert(!spdk_nvme_cpl_is_error(completion));
    dout(20) << __func__ << " write/zero op successfully, left "
             << queue->queue_op_seq - queue->completed_op_seq << dendl;
    // check waiting count before doing callback (which may
    // destroy this ioc).
    // 私有参数非空时走上层回调路径，每条命令只扣一次运行数。
    if (ctx->priv) {
      // 只有运行数减到零的完成者才通知整个批次。
      if (!--ctx->num_running) {
        // 设备私有参数标识回调接收者，上下文私有参数标识此次批次。
        task->device->aio_callback(task->device->aio_callback_priv, ctx->priv);
      }
    } else {
      // 无私有参数时由上下文在自身锁内递减计数，最后一项唤醒等待者。
      ctx->try_aio_wake();
    }
    // 写通知之后还要通过任务访问上下文扣减段数，此时上下文须仍有效。
    task->release_segs(queue);
    // 写任务由拆分函数分配，归还数据段后即可销毁。
    delete task;
  } else if (task->command == IOCommand::READ_COMMAND) {
    // 读完成先验证设备状态，失败时不会把缓冲交给调用方。
    ceph_assert(!spdk_nvme_cpl_is_error(completion));
    dout(20) << __func__ << " read op successfully" << dendl;
    // 在 DMA 段重新入池前将有效范围复制到预定的目标位置。
    task->fill_cb();
    // 读路径在通知上层之前就归还数据段。
    task->release_segs(queue);
    // read submitted by AIO
    // 初值为零标识异步读，不能据此判断设备完成状态。
    if (!task->return_code) {
      // 有批次私有参数时由最后一个完成者回调上层。
      if (ctx->priv) {
	if (!--ctx->num_running) {
          task->device->aio_callback(task->device->aio_callback_priv, ctx->priv);
	}
      } else {
        // 无回调的异步读交给上下文扣减计数并按需唤醒。
        ctx->try_aio_wake();
      }
      // 异步读任务都在堆上创建，填充和通知后由本回调销毁。
      delete task;
    } else {
      // 同步大读只删除堆上的子任务，栈上的主任务留给调用者读取。
      if (Task* primary = task->primary; primary != nullptr) {
        // 析构会递减主任务引用，必须在判断是否最后一片之前执行。
        delete task;
        // 以剩余引用数判断全部完成，无须依赖各片按地址顺序返回。
        if (!primary->ref)
          primary->return_code = 0;
      } else {
	  // 单片同步读直接使用栈上任务，只改完成状态而不删除。
	  task->return_code = 0;
      }
      // 同步读由提交线程轮询运行数，无须另发条件变量通知。
      --ctx->num_running;
    }
  } else {
    // 剩余类型只允许刷新命令，设备报错同样触发断言。
    ceph_assert(task->command == IOCommand::FLUSH_COMMAND);
    ceph_assert(!spdk_nvme_cpl_is_error(completion));
    dout(20) << __func__ << " flush op successfully" << dendl;
    // 这里只改任务状态，未扣减批次运行数，不能按普通读写推断收尾。
    task->return_code = 0;
  }
}

// ----------------
#undef dout_prefix
#define dout_prefix *_dout << "bdev(" << name << ") "

// 先交由基类保存完成回调，驱动指针留到打开时填充。
NVMEDevice::NVMEDevice(CephContext* cct, aio_callback_t cb, void *cbpriv)
  :   BlockDevice(cct, cb, cbpriv),
      driver(nullptr)
{
}

// 自动探测依据链接目标的文件名，尚未读取传输标识或访问控制器。
bool NVMEDevice::support(const std::string& path)
{
  char buf[PATH_MAX + 1];
  // 为手动补终止符预留一字节，普通文件无法通过此链接检查。
  int r = ::readlink(path.c_str(), buf, sizeof(buf) - 1);
  // 只有读到链接目标后才能按路径取最后一段。
  if (r >= 0) {
    buf[r] = '\0';
    char *bname = ::basename(buf);
    // 仅比较文件名开头的 spdk: 标记，文件内容仍需在打开时校验。
    if (strncmp(bname, SPDK_PREFIX, sizeof(SPDK_PREFIX)-1) == 0) {
      return true;
    }
  }
  // 读取链接失败或前缀不符都让设备工厂继续选择其他类型。
  return false;
}

// 打开 BlueStore 准备的传输描述文件，据其首行连接共享驱动。
int NVMEDevice::open(const string& p)
{
  dout(1) << __func__ << " path " << p << dendl;

  // 通过给定路径读取文本，符号链接会指向实际描述文件。
  std::ifstream ifs(p);
  // 文件打不开直接返回负一，尚未登记设备。
  if (!ifs) {
    derr << __func__ << " unable to open " << p << dendl;
    return -1;
  }
  string val;
  // 只取第一行作为 SPDK 的传输标识字符串。
  std::getline(ifs, val);
  spdk_nvme_transport_id trid;
  // 解析失败原样返回库错误码，不继续探测。
  if (int r = spdk_nvme_transport_id_parse(&trid, val.c_str()); r) {
    derr << __func__ << " unable to read " << p << ": " << cpp_strerror(r)
	 << dendl;
    return r;
  }
  // 驱动复用或探测失败时把管理器错误返回给打开者。
  if (int r = manager.try_get(trid, &driver); r < 0) {
    derr << __func__ << " failed to get nvme device with transport address "
                      << trid.traddr << " type " << trid.trtype << dendl;
    return r;
  }

  // 取得驱动后才登记本实例，并同步块大小与容量供范围检查。
  driver->register_device(this);
  block_size = driver->get_block_size();
  size = driver->get_size();
  // 设备名称取自传输地址。
  name = trid.traddr;

  //nvme is non-rotational device.
  // 向上层声明这是非旋转介质。
  rotational = false;

  // round size down to an even block
  // 按二次幂块大小清除容量低位，尾部不足一块的字节不对外开放。
  size &= ~(block_size - 1);

  dout(1) << __func__ << " size " << size << " (" << byte_u_t(size) << ")"
          << " block_size " << block_size << " (" << byte_u_t(block_size)
          << ")" << dendl;


  // 此时仅完成驱动登记，线程队列要到首次实际提交时才建立。
  return 0;
}

// 关闭要求已有有效驱动，既不等待在途命令也不销毁控制器。
void NVMEDevice::close()
{
  dout(1) << __func__ << dendl;

  // 清空实例名称，并从共享驱动的打开者列表中移除此设备。
  name.clear();
  driver->remove_device(this);

  dout(1) << __func__ << " end" << dendl;
}

int NVMEDevice::collect_metadata(const string& prefix, map<string,string> *pm) const
{
  (*pm)[prefix + "rotational"] = "0";
  (*pm)[prefix + "size"] = stringify(get_size());
  (*pm)[prefix + "block_size"] = stringify(get_block_size());
  (*pm)[prefix + "driver"] = "NVMEDevice";
  (*pm)[prefix + "type"] = "nvme";
  (*pm)[prefix + "access_mode"] = "spdk";
  (*pm)[prefix + "nvme_serial_number"] = name;

  return 0;
}

// 公开刷新接口直接返回成功，未向命名空间提交刷新命令。
int NVMEDevice::flush()
{
  return 0;
}

// 批量摘下上下文任务链，在当前线程完成下发和轮询。
void NVMEDevice::aio_submit(IOContext *ioc)
{
  dout(20) << __func__ << " ioc " << ioc << " pending "
           << ioc->num_pending.load() << " running "
           << ioc->num_running.load() << dendl;
  // 取本次待提交数量和链首，两者由追加任务的路径共同维护。
  int pending = ioc->num_pending.load();
  Task *t = static_cast<Task*>(ioc->nvme_task_first);
  // 空批次或缺失链首时直接跳过，不进入轮询。
  if (pending && t) {
    // 先把整批计入运行数，尚未取得队列槽的任务也阻止提前完成。
    ioc->num_running += pending;
    // 扣回已接管数量，断言要求没有其他线程同时向该上下文追加。
    ioc->num_pending -= pending;
    ceph_assert(ioc->num_pending.load() == 0);  // we should be only thread doing this
    // Only need to push the first entry
    // 清空上下文的首尾指针，局部链首仍可沿任务链接遍历全批。
    ioc->nvme_task_first = ioc->nvme_task_last = nullptr;

    // 每个线程只按首次提交的驱动建一次队列，后续沿用同一命名空间。
    thread_local SharedDriverQueueData queue_t = SharedDriverQueueData(this, driver);
    // 调用线程自己推进完成，正常读写要等运行数归零才返回。
    queue_t._aio_handle(t, ioc);
  }
}

// 将一条已绑定上下文的任务追加到待提交链，不触碰硬件队列。
static void ioc_append_task(IOContext *ioc, Task *t)
{
  Task *first, *last;

  // 读取原首尾判断是否需要建立首节点或延长已有链。
  first = static_cast<Task*>(ioc->nvme_task_first);
  last = static_cast<Task*>(ioc->nvme_task_last);
  // 非空时先让旧尾指向新任务，保留提交顺序。
  if (last)
    last->next = t;
  // 空链的第一项同时成为链首和链尾。
  if (!first)
    ioc->nvme_task_first = t;
  // 更新尾指针后按任务数记账，一次上层请求可能增加多项。
  ioc->nvme_task_last = t;
  ++ioc->num_pending;
}

// 将输入链从头切成连续写任务，设备地址随已切出的字节数递增。
static void write_split(
    NVMEDevice *dev,
    uint64_t off,
    bufferlist &bl,
    IOContext *ioc)
{
  // 先保存总长度，后面每次切片都会缩短原链。
  uint64_t remain_len = bl.length(), begin = 0, write_size;
  Task *t;
  // This value may need to be got from configuration later.
  // 每条写命令最多 128 KiB，对应至多十六个 DMA 段。
  uint64_t split_size = 131072; // 128KB.

  // 逐片消耗输入，最后一片只取尚未分配的字节。
  while (remain_len > 0) {
    write_size = std::min(remain_len, split_size);
    // 按原设备偏移加累计进度建任务，不能使用不断缩短的链长定位。
    t = new Task(dev, IOCommand::WRITE_COMMAND, off + begin, write_size);
    // TODO: if upper layer alloc memory with known physical address,
    // we can reduce this copy
    // 从链头移走本片，推迟到真正下发时才拷入队列的 DMA 段。
    bl.splice(0, write_size, &t->bl);
    // 扣除本次已移走的长度，并把任务关联到整个写批次。
    remain_len -= write_size;
    t->ctx = ioc;
    // 每片独立入链计数，下一片紧接当前设备区间。
    ioc_append_task(ioc, t);
    begin += write_size;
  }
}

// 将对齐后的读区间拆成命令，并为每片计算用户实际需要的范围。
static void make_read_tasks(
    NVMEDevice *dev,
    uint64_t aligned_off,
    IOContext *ioc, char *buf, uint64_t aligned_len, Task *primary,
    uint64_t orig_off, uint64_t orig_len)
{
  // This value may need to be got from configuration later.
  // 每次最多读取 128 KiB，末片按对齐区间的剩余量截短。
  uint64_t split_size = 131072; // 128KB.
  // 首片跳过向下对齐多出的字节，目标剩余量只统计原请求。
  uint64_t tmp_off = orig_off - aligned_off, remain_orig_len = orig_len;
  auto begin = aligned_off;
  // 用对齐后的右开边界决定设备实际需要读取多少。
  const auto aligned_end = begin + aligned_len;

  // 按设备位置逐片推进，输出缓冲另按实际有效字节数推进。
  for (; begin < aligned_end; begin += split_size) {
    // 本片设备读取量包含可能多读的首尾字节。
    auto read_size = std::min(aligned_end - begin, split_size);
    // 先排除首部填充，再按用户剩余长度裁掉尾部填充。
    auto tmp_len = std::min(remain_orig_len, read_size - tmp_off);
    Task *t = nullptr;

    // 单片同步读可直接提交栈上主任务，无须另建引用。
    if (primary && (aligned_len <= split_size)) {
      t = primary;
    } else {
      // 多片同步读关联主任务，异步读传空指针并独立回收。
      t = new Task(dev, IOCommand::READ_COMMAND, begin, read_size, 0, primary);
    }

    // 每片都参与本次上下文的运行计数。
    t->ctx = ioc;

    // TODO: if upper layer alloc memory with known physical address,
    // we can reduce this copy
    // 按值捕获本片输出位置和裁剪范围，乱序完成也各自写回对应区间。
    t->fill_cb = [buf, t, tmp_off, tmp_len]  {
      // 设备完成后才执行复制，此时任务仍持有全部数据段。
      t->copy_to_buf(buf, tmp_off, tmp_len);
    };

    // 先登记命令，再按有效长度更新下一片的输出起点和剩余量。
    ioc_append_task(ioc, t);
    remain_orig_len -= tmp_len;
    buf += tmp_len;
    // 只有首片包含请求起点之前的字节。
    tmp_off = 0;
  }
}

// 将整块写加入调用方批次，缓存标记和写寿命提示不改变拆分。
int NVMEDevice::aio_write(
    uint64_t off,
    bufferlist &bl,
    IOContext *ioc,
    bool buffered,
    int write_hint)
{
  // 在切分消耗输入链之前保存原始字节数。
  uint64_t len = bl.length();
  dout(20) << __func__ << " " << off << "~" << len << " ioc " << ioc
           << " buffered " << buffered << dendl;
  // 要求偏移和非零长度都按块对齐，且整个范围位于设备内。
  ceph_assert(is_valid_io(off, len));

  // 拆分后只增加待提交数，返回零尚不代表命令已执行。
  write_split(this, off, bl, ioc);
  dout(5) << __func__ << " " << off << "~" << len << dendl;

  return 0;
}

// 同步写复用异步任务链，使用独立上下文等完整批次结束。
int NVMEDevice::write(uint64_t off, bufferlist &bl, bool buffered, int write_hint)
{
  uint64_t len = bl.length();
  dout(20) << __func__ << " " << off << "~" << len << " buffered "
           << buffered << dendl;
  // 块地址和块数都由整除得到，必须先排除未对齐输入。
  ceph_assert(off % block_size == 0);
  ceph_assert(len % block_size == 0);
  // 禁止空写，并检查起点和右端点未超出可用容量。
  ceph_assert(len > 0);
  ceph_assert(off < size);
  ceph_assert(off + len <= size);

  // 空私有参数让完成者走等待唤醒分支。
  IOContext ioc(cct, NULL);
  // 与异步写相同，切片会消耗调用方提供的输入链。
  write_split(this, off, bl, &ioc);
  dout(5) << __func__ << " " << off << "~" << len << dendl;
  // 提交线程先轮询本批次，随后等待接口再核对运行数。
  aio_submit(&ioc);
  ioc.aio_wait();
  // 写命令已完成，此处没有额外的刷新操作。
  return 0;
}

// 同步整块读独立管理任务和结果，不把请求挂到传入的上下文。
int NVMEDevice::read(uint64_t off, uint64_t len, bufferlist *pbl,
                     IOContext *ioc,
                     bool buffered)
{
  dout(5) << __func__ << " " << off << "~" << len << " ioc " << ioc << dendl;
  // 对齐和边界检查通过后才分配结果空间。
  ceph_assert(is_valid_io(off, len));

  // 栈上主任务用一表示尚未完成，避免被当成异步任务删除。
  Task t(this, IOCommand::READ_COMMAND, off, len, 1);
  // 分配最终输出缓冲，设备传输仍使用队列里的 DMA 段。
  bufferptr p = buffer::create_small_page_aligned(len);
  char *buf = p.c_str();

  // for sync read, need to control IOContext in itself
  // 独立上下文使轮询范围只包含本次同步读。
  IOContext read_ioc(cct, nullptr);
  // 原区间已经对齐，所有传输字节都应拷入输出。
  make_read_tasks(this, off, &read_ioc, buf, len, &t, off, len);
  dout(5) << __func__ << " " << off << "~" << len << dendl;
  // 轮询所有读片完成，期间栈上主任务和输出缓冲持续有效。
  aio_submit(&read_ioc);

  // 完成后才把缓冲所有权移入输出链，并返回主任务状态。
  pbl->push_back(std::move(p));
  return t.return_code;
}

// 异步读先提供结果存储，再把填充动作留给完成回调。
int NVMEDevice::aio_read(
    uint64_t off,
    uint64_t len,
    bufferlist *pbl,
    IOContext *ioc)
{
  dout(20) << __func__ << " " << off << "~" << len << " ioc " << ioc << dendl;
  // 与同步整块读使用相同的对齐、非空和容量约束。
  ceph_assert(is_valid_io(off, len));
  // 先分配目标并让输出链持有缓冲，任务闭包只保存裸地址。
  bufferptr p = buffer::create_small_page_aligned(len);
  pbl->append(p);
  char* buf = p.c_str();

  // 不设主任务，调用方须保持目标内存有效直至批次完成。
  make_read_tasks(this, off, ioc, buf, len, NULL, off, len);
  dout(5) << __func__ << " " << off << "~" << len << dendl;
  // 此时只是排队成功，输出链已有空间并不表示数据可读。
  return 0;
}

// 随机读允许任意字节起点和长度，对齐扩读后只返回请求范围。
int NVMEDevice::read_random(uint64_t off, uint64_t len, char *buf, bool buffered)
{
  // 原区间必须非空且位于设备内，调用方提供可写目标。
  ceph_assert(len > 0);
  ceph_assert(off < size);
  ceph_assert(off + len <= size);

  // 起点向下取整到块边界，右端向上取整后再计算实际传输长度。
  uint64_t aligned_off = p2align(off, block_size);
  uint64_t aligned_len = p2roundup(off+len, block_size) - aligned_off;
  dout(5) << __func__ << " " << off << "~" << len
          << " aligned " << aligned_off << "~" << aligned_len << dendl;
  // 独立批次和栈上任务跟踪扩读命令的整体完成。
  IOContext ioc(g_ceph_context, nullptr);
  Task t(this, IOCommand::READ_COMMAND, aligned_off, aligned_len, 1);

  // 同时传入扩读范围和原范围，使回填跳过多读的首尾字节。
  make_read_tasks(this, aligned_off, &ioc, buf, aligned_len, &t, off, len);
  // 在当前线程完成轮询和复制，返回时调用方缓冲已填好。
  aio_submit(&ioc);

  // 单片由本任务置零，多片由最后一个子任务置零。
  return t.return_code;
}

// 此接口直接成功，不回收 DMA 池，也不释放上层分配的设备区间。
int NVMEDevice::invalidate_cache(uint64_t off, uint64_t len)
{
  dout(5) << __func__ << " " << off << "~" << len << dendl;
  return 0;
}
