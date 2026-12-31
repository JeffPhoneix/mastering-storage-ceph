// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 XSKY <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_INFINIBAND_H
#define CEPH_INFINIBAND_H

#include <boost/pool/pool.hpp>
// need this because boost messes with ceph log/assert definitions
#include "include/ceph_assert.h"

#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

#include <atomic>
#include <functional>
#include <string>
#include <vector>

#include "include/common_fwd.h"
#include "include/int_types.h"
#include "include/page.h"
#include "include/scope_guard.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/ceph_mutex.h"
#include "common/perf_counters.h"
#include "msg/msg_types.h"
#include "msg/async/net_handler.h"

// 大页分配和释放共用两兆字节的对齐及前缀大小。
#define HUGE_PAGE_SIZE_2MB (2 * 1024 * 1024)
#define ALIGN_TO_PAGE_2MB(x) \
    (((x) + (HUGE_PAGE_SIZE_2MB - 1)) & ~(HUGE_PAGE_SIZE_2MB - 1))

// 队列对初始包序号只保留低二十四位。
#define PSN_LEN 24
#define PSN_MSK ((1 << PSN_LEN) - 1)

// 调度器优先识别这个排空请求编号，不能把它解释为发送块地址。
#define BEACON_WRID 0xDEADBEEF

// 双方各保存一份握手参数，普通路径经 TCP 传输的是字段编码后的文本。
struct ib_cm_meta_t {
  // 记录发送方物理端口的本地路由标识。
  uint16_t lid;
  // 发送方自己的队列号，接收方据此设置目的队列。
  uint32_t local_qpn;
  // 发送方的初始包序号，供接收方设置期待的首包。
  uint32_t psn;
  // 回填发送方已获知的对端队列号，首次请求时为零。
  uint32_t peer_qpn;
  // 发送端全局地址，用于构造对端的全局路由头。
  union ibv_gid gid;
} __attribute__((packed));

// 网络栈在设备层之上管理工作线程。
class RDMAStack;

// 一个候选物理端口保存同一次选择所需的状态和地址信息。
class Port {
  // 借用设备上下文查询端口及全局地址表。
  struct ibv_context* ctxt;
  // 设备内从一开始的物理端口编号。
  int port_num;
  // 查询所得属性包含链路状态及全局地址表长度。
  struct ibv_port_attr port_attr;
  // 本端端口标识，随握手参数发出。
  uint16_t lid;
  // 本端全局地址所在的表项索引，供配置源路由使用。
  int gid_idx;
  // 被选中的全局地址，与索引配套使用。
  union ibv_gid gid;

 public:
  // 构造时即查询端口及地址，调用者随后检查是否处于活动状态。
  explicit Port(CephContext *cct, struct ibv_context* ictxt, uint8_t ipn);
  // 取握手记录所需的本地端口标识。
  uint16_t get_lid() { return lid; }
  // 将选定的全局地址按值交给握手记录。
  ibv_gid  get_gid() { return gid; }
  // 返回队列对需要绑定的物理端口号。
  int get_port_num() { return port_num; }
  // 返回对象内部的属性，筛选端口时可据此检查活动状态。
  ibv_port_attr* get_port_attr() { return &port_attr; }
  // 返回源全局地址的索引，不能用远端地址替代。
  int get_gid_idx() { return gid_idx; }
};


// 统一封装直接打开和连接管理器提供的设备上下文。
class Device {
  // 枚举得到的设备对象，名称和能力均由它对应的上下文提供。
  ibv_device *device;
  // 借用设备名供配置筛选。
  const char* name;
  // 绑定时从设备属性取得的物理端口总数。
  uint8_t  port_cnt = 0;
 public:
  // 普通模式从设备对象自行打开上下文。
  explicit Device(CephContext *c, ibv_device* ib_dev);
  // 连接管理器模式直接沿用传入的设备上下文。
  explicit Device(CephContext *c, ibv_context *ib_ctx);
  // 此处仅对已绑定活动端口的设备执行端口释放和上下文关闭。
  ~Device() {
    // 枚举到但未选中的设备不会进入此清理分支。
    if (active_port) {
      delete active_port;
      // 端口依赖上下文，先删除端口再关闭设备。
      ceph_assert(ibv_close_device(ctxt) == 0);
    }
  }
  // 返回枚举名供精确匹配。
  const char* get_name() { return name;}
  // 以下地址查询要求已完成活动端口绑定。
  uint16_t get_lid() { return active_port->get_lid(); }
  // 取本端握手要公布的全局地址。
  ibv_gid get_gid() { return active_port->get_gid(); }
  // 取构造地址向量所需的源表项编号。
  int get_gid_idx() { return active_port->get_gid_idx(); }
  // 绑定指定且活动的端口，找不到时触发断言。
  void binding_port(CephContext *c, int port_num);
  // 创建保护域、完成队列和设备事件监听共用的上下文。
  struct ibv_context *ctxt;
  // 硬件能力快照用于限制队列深度及单次注册长度。
  ibv_device_attr device_attr;
  // 绑定前为空，绑定成功后由设备负责释放该端口。
  Port* active_port;
};


// 持有本轮设备枚举结果和逐设备包装对象。
class DeviceList {
  // libibverbs 返回的设备数组，也是设备数量的来源。
  struct ibv_device ** device_list;
  // 仅连接管理器模式额外取得已打开的上下文数组。
  struct ibv_context ** device_context_list;
  // 构造和销毁包装对象时均按此数量遍历。
  int num;
  // 按枚举次序存放的设备包装对象，由列表统一删除。
  Device** devices;
 public:
  // 先枚举可用设备，再按配置决定如何取得设备上下文。
  explicit DeviceList(CephContext *cct): device_list(nullptr), device_context_list(nullptr),
                                         num(0), devices(nullptr) {
    // 设备枚举失败或没有设备都会触发断言。
    device_list = ibv_get_device_list(&num);
    ceph_assert(device_list);
    ceph_assert(num);
    // 管理器路径按普通枚举所得数量索引另一份上下文数组。
    if (cct->_conf->ms_async_rdma_cm) {
        device_context_list = rdma_get_devices(NULL);
        ceph_assert(device_context_list);
    }
    // 为每个枚举项预留一个包装对象指针。
    devices = new Device*[num];

    // 逐个创建候选设备，实际端口只在选中设备后绑定。
    for (int i = 0;i < num; ++i) {
      // 管理器模式复用上下文，否则由设备构造函数打开设备。
      if (cct->_conf->ms_async_rdma_cm) {
         devices[i] = new Device(cct, device_context_list[i]);
      } else {
         devices[i] = new Device(cct, device_list[i]);
      }
    }
  }
  // 先释放包装对象，再归还两种枚举接口提供的列表。
  ~DeviceList() {
    // 逐个删除设备，让已绑定设备先释放端口。
    for (int i=0; i < num; ++i) {
      delete devices[i];
    }
    delete []devices;
    // 设备数组与上下文数组分别交回各自的提供方。
    ibv_free_device_list(device_list);
    rdma_free_devices(device_context_list);
  }

  // 返回由列表持有的设备指针，未匹配到时返回空。
  Device* get_device(const char* device_name) {
    // 从首项开始查找，名称为空时直接选第一项。
    for (int i = 0; i < num; ++i) {
      // 非空名称要求完整相等，不按前缀选择。
      if (!strlen(device_name) || !strcmp(device_name, devices[i]->get_name())) {
        return devices[i];
      }
    }
    return NULL;
  }
};

// stat counters
enum {
  l_msgr_rdma_dispatcher_first = 94000,

  l_msgr_rdma_polling,
  l_msgr_rdma_inflight_tx_chunks,
  l_msgr_rdma_rx_bufs_in_use,
  l_msgr_rdma_rx_bufs_total,

  l_msgr_rdma_tx_total_wc,
  l_msgr_rdma_tx_total_wc_errors,
  l_msgr_rdma_tx_wc_retry_errors,
  l_msgr_rdma_tx_wc_wr_flush_errors,

  l_msgr_rdma_rx_total_wc,
  l_msgr_rdma_rx_total_wc_errors,
  l_msgr_rdma_rx_fin,

  l_msgr_rdma_handshake_errors,

  l_msgr_rdma_total_async_events,
  l_msgr_rdma_async_last_wqe_events,

  l_msgr_rdma_created_queue_pair,
  l_msgr_rdma_active_queue_pair,

  l_msgr_rdma_dispatcher_last,
};

enum {
  l_msgr_rdma_first = 95000,

  l_msgr_rdma_tx_no_mem,
  l_msgr_rdma_tx_parital_mem,
  l_msgr_rdma_tx_failed,

  l_msgr_rdma_tx_chunks,
  l_msgr_rdma_tx_bytes,
  l_msgr_rdma_rx_chunks,
  l_msgr_rdma_rx_bytes,
  l_msgr_rdma_pending_sent_conns,

  l_msgr_rdma_last,
};

// 调度器在共享完成队列上按本地队列号分发结果。
class RDMADispatcher;

// 封装同一网络栈共享的设备资源，连接各自申请队列对。
class Infiniband {
 public:
  // 保护域将能一起使用的队列对和注册内存关联到同一设备。
  class ProtectionDomain {
   public:
    // 从已选设备分配保护域，失败中止初始化。
    explicit ProtectionDomain(CephContext *cct, Device *device);
    // 在使用该域的队列和注册内存释放后销毁。
    ~ProtectionDomain();

    // 底层句柄在包装对象存续期间固定不变。
    ibv_pd* const pd;
  };

  // 独立接收块需要反向指向持有它的队列对。
  class QueuePair;
  // 管理固定发送池与可扩容接收池，两者都提供设备已注册的内存。
  class MemoryManager {
   public:
    // 描述一块缓冲区以及当前可读或可写的字节区间。
    class Chunk {
     public:
      // 调用者提供所属注册区、容量、载荷地址和初始游标。
      Chunk(ibv_mr* m, uint32_t bytes, char* buffer, uint32_t offset = 0, uint32_t bound = 0, uint32_t lkey = 0, QueuePair* qp = nullptr);
      // 仅结束描述符生命周期，内存注册由池管理。
      ~Chunk();

      // 发送时返回已写字节数，接收时返回已消费字节数。
      uint32_t get_offset();
      // 返回从当前位置到有效上界的剩余字节数。
      uint32_t get_size() const;
      // 以完成记录报告的长度准备从头读取。
      void prepare_read(uint32_t b);
      // 取当前有效区间的尾后位置。
      uint32_t get_bound();
      // 最多复制请求长度的可读字节，并推进读偏移。
      uint32_t read(char* buf, uint32_t len);
      // 将源数据追加到剩余容量内，返回实际写入字节数。
      uint32_t write(char* buf, uint32_t len);
      // 写入偏移等于容量时才需要换发送块。
      bool full();
      // 归还接收块前清空有效区间。
      void reset_read_chunk();
      // 归还发送块时恢复从头可写的全部容量。
      void reset_write_chunk();
      // 给独立接收请求记下需要摘除登记的队列对。
      void set_qp(QueuePair *qp) { this->qp = qp; }
      // 完成移交或退池时清除反向关联。
      void clear_qp() { set_qp(nullptr); }
      // 返回尚未解除的队列关联，共享接收块通常为空。
      QueuePair* get_qp() { return qp; }

     public:
      // 所属注册区域，同批次的块可共用句柄。
      ibv_mr* mr;
      // 独立接收队列登记期间指向对应队列对。
      QueuePair *qp;
      // 设备访问本地注册区时需要的数据段键。
      uint32_t lkey;
      // 载荷容量，单位为字节，不含描述符。
      uint32_t bytes;
      // 从载荷起点算起的读写游标。
      uint32_t offset;
      // 接收时取实际完成长度，发送块复位时取完整容量。
      uint32_t bound;
      // 发送时指向独立数据区，接收时指向紧随描述符的载荷。
      char* buffer; // TODO: remove buffer/refactor TX
      // 接收池按描述符加配置容量分配，尾部从此处开始。
      char  data[0];
    };

    // 固定发送池将连续载荷与等长的描述符数组按索引对应。
    class Cluster {
     public:
      // 保存池所属管理器和单块字节容量。
      Cluster(MemoryManager& m, uint32_t s);
      // 解除整片注册后分开释放描述符与载荷。
      ~Cluster();

      // 一次性分配指定数量的块并加入空闲表。
      int fill(uint32_t num);
      // 批量复位已完成发送的块后开放复用。
      void take_back(std::vector<Chunk*> &ck);
      // 按字节申请并向向量追加，实际获得的块数可能少于需求。
      int get_buffers(std::vector<Chunk*> &chunks, size_t bytes);
      // 调用前应先确认指针落在发送池载荷区。
      Chunk *get_chunk_by_buffer(const char *c) {
        // 按固定步长向下取整，块内地址也映射到同一描述符。
        uint32_t idx = (c - base) / buffer_size;
        Chunk *chunk = chunk_base + idx;
        return chunk;
      }
      // 判断原始载荷地址能否直接走注册发送路径。
      bool is_my_buffer(const char *c) const {
        // 地址上界不属于本池。
        return c >= base && c < end;
      }

      // 完成分发按描述符范围区分数据块指针与关闭请求的队列对指针。
      bool is_valid_chunk(const Chunk* c) const {
        return c >= chunk_base && c < chunk_base + num_chunk;
      }
      // 借用管理器的保护域与底层分配接口。
      MemoryManager& manager;
      // 每块载荷字节数，同时用于地址反查和需求折算。
      uint32_t buffer_size;
      // 池中块的总数，不随借出和归还变化。
      uint32_t num_chunk = 0;
      // 保护空闲表，使工作线程领块和调度器还块互斥。
      ceph::mutex lock = ceph::make_mutex("cluster_lock");
      // 只存当前可借出的块指针，从尾部领取。
      std::vector<Chunk*> free_chunks;
      // 连续发送载荷区首地址。
      char *base = nullptr;
      // 发送载荷区尾后地址。
      char *end = nullptr;
      // 与载荷区分开分配的描述符数组首地址。
      Chunk* chunk_base = nullptr;
    };

    // 保存单个接收池的扩容限制和记账归属。
    class MemPoolContext {
      // 调度器启动前可以为空，分配计数仍然维护。
      PerfCounters *perf_logger;

     public:
      // 通过所属管理器获取池配置、保护域和分配方式。
      MemoryManager *manager;
      // 已分配总块数，包含空闲块和在途块。
      unsigned n_bufs_allocated;
      // true if it is possible to alloc
      // more memory for the pool
      // 初始化时尚未注册任何接收块。
      explicit MemPoolContext(MemoryManager *m) :
        perf_logger(nullptr),
        manager(m),
        n_bufs_allocated(0) {}
      // 判断整批扩容后会不会超过接收池总块数上限。
      bool can_alloc(unsigned nbufs);
      // 以带符号的块数增量记录整片分配或释放。
      void update_stats(int val);
      // 安装统计对象并同步此前的已分配总数。
      void set_stat_logger(PerfCounters *logger);
    };

    // 将底层池的整片分配请求转换为设备内存注册。
    class PoolAllocator {
      // 每片内存前置管理头，释放时从首块地址反推。
      struct mem_info {
        // 覆盖这批块的注册句柄，整片只注销一次。
        ibv_mr   *mr;
        // 保存原池上下文，释放时可独立于当前分配上下文记账。
        MemPoolContext *ctx;
        // 本片包含的完整块数，用于释放时扣减。
        unsigned nbufs;
        // 交给底层池的首块从管理头之后开始。
        Chunk    chunks[0];
      };
     public:
      // 按字节传递底层池申请的整片大小。
      typedef std::size_t size_type;
      // 池接口用于表示地址差的有符号类型。
      typedef std::ptrdiff_t difference_type;

      // 申请、注册并初始化一批接收块，超限或失败返回空。
      static char * malloc(const size_type bytes);
      // 仅用于释放整片内存，单块归还走池的空闲链。
      static void free(char * const block);

      // 静态分配接口不能携带实例参数，调用期间临时绑定当前池。
      template<typename Func>
      static std::invoke_result_t<Func> with_context(MemPoolContext* ctx,
						     Func&& func) {
	// 不同池的慢路径共用此锁，防止上下文被另一线程替换。
	std::lock_guard l{get_lock()};
	// 底层分配器在锁内读取此次调用所属的管理器。
	g_ctx = ctx;
	// 正常返回或异常退出都先清空共享指针，再释放锁。
	scope_guard reset_ctx{[] { g_ctx = nullptr; }};
	// 在绑定仍有效时同步执行底层扩容并转交结果。
	return std::move(func)();
      }
    private:
      // 取得整片分配和释放共用的静态锁。
      static ceph::mutex& get_lock();
      // 仅在受锁保护的扩容调用期间指向当前池。
      static MemPoolContext* g_ctx;
    };

    /**
     * modify boost pool so that it is possible to
     * have a thread safe 'context' when allocating/freeing
     * the memory. It is needed to allow a different pool
     * configurations and bookkeeping per CephContext and
     * also to be able to use same allocator to deal with
     * RX and TX pool.
     * TODO: use boost pool to allocate TX chunks too
     */
    // 接收池优先复用空闲块，需要扩容时才进入全局临界区。
    class mem_pool : public boost::pool<PoolAllocator> {
     private:
      // 本池扩容时要传给静态分配器的上下文。
      MemPoolContext *ctx;
      // 在已持有本池锁的前提下申请更多已注册内存。
      void *slow_malloc();

     public:
      // 保护本池空闲链，领取和归还都须持有。
      ceph::mutex lock = ceph::make_mutex("mem_pool_lock");
      // 依次指定单元素字节数、首次申请块数及单批上限。
      explicit mem_pool(MemPoolContext *ctx, const size_type nrequested_size,
          const size_type nnext_size = 32,
          const size_type nmax_size = 0) :
        pool(nrequested_size, nnext_size, nmax_size),
        ctx(ctx) { }

      // 由外层持锁调用，返回单个可用的接收块或空。
      void *malloc() {
        // 空闲链非空时直接取块，无需切换共享分配上下文。
        if (!store().empty())
          return (store().malloc)();
        // need to alloc more memory...
        // slow path code
        // 只有本池耗尽时才进入可能注册新内存的慢路径。
        return slow_malloc();
      }
    };

    // 按设备注册上限和配置设置接收池增长参数。
    MemoryManager(CephContext *c, Device *d, ProtectionDomain *p);
    // 显式释放发送池，接收池由成员析构回收。
    ~MemoryManager();

    // 两种池都通过此入口选择大页或普通堆。
    void* malloc(size_t size);
    // 释放时须沿用分配时的布局选择。
    void  free(void *ptr);

    // 按单块字节数和块数创建固定发送池。
    void create_tx_pool(uint32_t size, uint32_t tx_num);
    // 发送完成后批量归还可复用的块。
    void return_tx(std::vector<Chunk*> &chunks);
    // 向输出向量追加可用块，以块数报告分配结果。
    int get_send_buffers(std::vector<Chunk*> &c, size_t bytes);
    // 检查载荷地址是否属于本发送池。
    bool is_tx_buffer(const char* c) { return send->is_my_buffer(c); }
    // 检查完成编号是否指向本池描述符。
    bool is_valid_chunk(const Chunk* c) { return send->is_valid_chunk(c); }
    // 用已确认归属的载荷地址取得发送描述符。
    Chunk *get_tx_chunk_by_buffer(const char *c) {
      return send->get_chunk_by_buffer(c);
    }
    // 工作线程用单块容量把领取块数换算成可用字节数。
    uint32_t get_tx_buffer_size() const {
      return send->buffer_size;
    }

    // 领取接收块，池扩容失败时可能返回空。
    Chunk *get_rx_buffer() {
       // 锁住本池直至取块或扩容完成，避免与归还操作交错。
       std::lock_guard l{rxbuf_pool.lock};
       return reinterpret_cast<Chunk *>(rxbuf_pool.malloc());
    }

    // 将已解除在途登记的块放回接收池。
    void release_rx_buffer(Chunk *chunk) {
      // 在同一把池锁下清除旧归属并放回空闲链。
      std::lock_guard l{rxbuf_pool.lock};
      // 避免下次复用时仍指向旧连接的队列对。
      chunk->clear_qp();
      rxbuf_pool.free(chunk);
    }

    // 调度器安装计数器时补录已分配接收块。
    void set_rx_stat_logger(PerfCounters *logger) {
      rxbuf_pool_ctx.set_stat_logger(logger);
    }

    // 提供块大小、池容量及大页策略配置。
    CephContext  *cct;
   private:
    // TODO: Cluster -> TxPool txbuf_pool
    // chunk layout fix
    //  
    // 固定发送池，显式创建前为空。
    Cluster* send = nullptr;// SEND
    // 借用所选设备以查询单区域注册上限。
    Device *device;
    // 收发内存都注册到这个保护域。
    ProtectionDomain *pd;
    // 声明在池之前，保证池析构记账时上下文仍有效。
    MemPoolContext rxbuf_pool_ctx;
    // 按需扩容的接收块池，空闲链由池锁保护。
    mem_pool     rxbuf_pool;


    // 分配含前置页的载荷，映射失败可回退到普通堆。
    void* huge_pages_malloc(size_t size);
    // 读取前置页决定解除映射还是释放堆内存。
    void  huge_pages_free(void *ptr);
  };

 private:
  // 数据发送请求上限，未计入额外的排空标记位置。
  uint32_t tx_queue_len = 0;
  // 共享或独立接收队列的目标请求数。
  uint32_t rx_queue_len = 0;
  // 此成员初值为零，共享队列创建实际传入固定单段上限。
  uint32_t max_sge = 0;
  // 绑定成功后缓存的设备物理端口号。
  uint8_t  ib_physical_port = 0;
  // 所有连接共用的注册缓冲池管理器。
  MemoryManager* memory_manager = nullptr;
  // 启用共享接收时由设备层创建，独立接收模式为空。
  ibv_srq* srq = nullptr;             // shared receive work queue
  // 从设备列表选出的借用指针。
  Device *device = NULL;
  // 队列对和内存注册共用的保护域，由设备层持有。
  ProtectionDomain *pd = NULL;
  // 拥有枚举设备，须晚于相关设备资源释放。
  DeviceList *device_list = nullptr;
  // 初始化时读取设备及队列配置的上下文。
  CephContext *cct;
  // 串行化不同工作线程发起的延迟初始化。
  ceph::mutex lock = ceph::make_mutex("IB lock");
  // 在初始化锁内检查，避免重复分配设备资源。
  bool initialized = false;
  // 引用配置中的设备名称，空字符串选用首项。
  const std::string &device_name;
  // 配置要求绑定的端口号，筛选后才得到实际端口。
  uint8_t port_num;
  // 为真时所有队列对共享预投递的接收请求。
  bool support_srq = false;

 public:
  // 构造阶段核对前置条件，设备枚举推迟到初始化。
  explicit Infiniband(CephContext *c);
  // 在上层停止使用设备后拆除共享资源。
  ~Infiniband();
  // 允许工作线程从监听和主动连接入口重复调用。
  void init();
  // 设置进程级 RDMA 前置条件并检查锁定内存限额。
  static void verify_prereq(CephContext *cct);

  // 将完成队列通知转换成调度器可以等待的文件描述符事件。
  class CompletionChannel {
    // 每累计五千次通道通知批量确认一次。
    static const uint32_t MAX_ACK_EVENT = 5000;
    // 提供通道非阻塞设置所需的网络上下文。
    CephContext *cct;
    // 借用所属设备创建通知通道。
    Infiniband& infiniband;
    // 初始化成功后由本对象销毁的通道句柄。
    ibv_comp_channel *channel;
    // 反向指向绑定的完成队列，停机时用于确认尾批事件。
    ibv_cq *cq;
    // 已取出但尚未确认的事件次数，不等于完成记录数。
    uint32_t cq_events_that_need_ack;

   public:
    // 构造时尚未创建通道或关联队列。
    CompletionChannel(CephContext *c, Infiniband &ib);
    // 关联队列释放后才能销毁其通知通道。
    ~CompletionChannel();
    // 创建非阻塞通道，失败返回负一。
    int init();
    // 取得一条通知返回真，具体结果还需轮询完成队列。
    bool get_cq_event();
    // 调度器空闲时等待此描述符变为可读。
    int get_fd() { return channel->fd; }
    // 为创建关联完成队列提供底层通道。
    ibv_comp_channel* get_channel() { return channel; }
    // 保存与此通道配套的完成队列句柄。
    void bind_cq(ibv_cq *c) { cq = c; }
    // 停止轮询后确认不足一批的本地通知。
    void ack_events();
  };

  // this class encapsulates the creation, use, and destruction of an RC
  // completion queue.
  //
  // You need to call init and it will create a cq and associate to comp channel
  // 一条完成队列汇集多个队列对同一方向的工作结果。
  class CompletionQueue {
   public:
    // 指定队列条目数和已创建的通知通道。
    CompletionQueue(CephContext *c, Infiniband &ib,
                    const uint32_t qd, CompletionChannel *cc)
      : cct(c), infiniband(ib), channel(cc), cq(NULL), queue_depth(qd) {}
    // 销毁前须先确认关联通道的剩余事件。
    ~CompletionQueue();
    // 建立硬件队列并首次订阅完成事件。
    int init();
    // 最多取指定条目数，返回实际数量或负错误码。
    int poll_cq(int num_entries, ibv_wc *ret_wc_array);

    // 创建队列对时将此句柄绑定到发送或接收方向。
    ibv_cq* get_cq() const { return cq; }
    // 重新申请通知，当前实现始终请求全部类型的完成事件。
    int rearm_notify(bool solicited_only=true);
    // 返回关联的通知通道，所有权仍在调度器。
    CompletionChannel* get_cc() const { return channel; }
   private:
    // 记录队列创建和轮询错误所用的上下文。
    CephContext *cct;
    // 完成队列与所服务的队列对属于同一设备。
    Infiniband&  infiniband;     // Infiniband to which this QP belongs
    // 借用通知通道，创建队列时需要有效对象。
    CompletionChannel *channel;
    // 实际进行轮询和订阅的队列句柄。
    ibv_cq *cq;
    // 申请的完成条目数，按记录而非字节计。
    uint32_t queue_depth;
  };

  // this class encapsulates the creation, use, and destruction of an RC
  // queue pair.
  //
  // you need call init and it will create a qp and bring it to the INIT state.
  // after obtaining the lid, qpn, and psn of a remote queue pair, one
  // must call plumb() to bring the queue pair to the RTS state.
  // 每条连接持有独立队列对，收发完成队列由调度器共享。
  class QueuePair {
   public:
    // 独立接收请求通过块指针跟踪在途归属。
    typedef MemoryManager::Chunk Chunk;
    // 汇集硬件类型、队列容量与建连方式，连接管理器标识可为空。
    QueuePair(CephContext *c, Infiniband& infiniband, ibv_qp_type type,
              int ib_physical_port,  ibv_srq *srq,
              Infiniband::CompletionQueue* txcq,
              Infiniband::CompletionQueue* rxcq,
              uint32_t tx_queue_len, uint32_t max_recv_wr, struct rdma_cm_id *cid, uint32_t q_key = 0);
    // 销毁硬件句柄后回收仍登记的独立接收块。
    ~QueuePair();

    // 触发未完成请求清退，状态转换失败返回负一。
    int modify_qp_to_error();
    // 接收就绪后按本地起始序号启用发送。
    int modify_qp_to_rts();
    // 用对端队列号、地址和起始序号启用接收。
    int modify_qp_to_rtr();
    // 普通路径按队列类型设置初始端口和权限。
    int modify_qp_to_init();
    // 创建硬件句柄，填写本端握手记录并按需预投接收块。
    int init();

    /**
     * Get the initial packet sequence number for this QueuePair.
     * This is randomly generated on creation. It should not be confused
     * with the remote side's PSN, which is set in #plumb(). 
     */
    // 返回构造时生成的本端起始序号。
    uint32_t get_initial_psn() const { return initial_psn; };
    /**
     * Get the local queue pair number for this QueuePair.
     * QPNs are analogous to UDP/TCP port numbers.
     */
    // 本地队列号用于调度器登记和完成事件反查。
    uint32_t get_local_qp_number() const { return qp->qp_num; };
    /**
     * Get the remote queue pair number for this QueuePair, as set in #plumb().
     * QPNs are analogous to UDP/TCP port numbers.
     */
    int get_remote_qp_number(uint32_t *rqp) const;
    /**
     * Get the remote infiniband address for this QueuePair, as set in #plumb().
     * LIDs are "local IDs" in infiniband terminology. They are short, locally
     * routable addresses.
     */
    int get_remote_lid(uint16_t *lid) const;
    /**
     * Get the state of a QueuePair.
     */
    int get_state() const;
    /*
     * send/receive connection management meta data
     */
    // 向控制连接写出本端固定长度的参数记录。
    int send_cm_meta(CephContext *cct, int socket_fd);
    // 完整读取返回正长度，断开返回零，短读返回负错误码。
    int recv_cm_meta(CephContext *cct, int socket_fd);
    // 将分组十六进制地址恢复到指定记录。
    void wire_gid_to_gid(const char *wgid, ib_cm_meta_t* cm_meta_data);
    // 将全局地址写成三十二字符及一个结束符。
    void gid_to_wire_gid(const ib_cm_meta_t& cm_meta_data, char wgid[]);
    // 提交收发请求时使用底层队列对句柄。
    ibv_qp* get_qp() const { return qp; }
    // 发送完成及排空标记进入这条队列。
    Infiniband::CompletionQueue* get_tx_cq() const { return txcq; }
    // 接收完成从此队列交给调度器分发。
    Infiniband::CompletionQueue* get_rx_cq() const { return rxcq; }
    // 尝试切入错误态并提交排空标记，成功后仍需等待回收。
    int to_dead();
    // 退役标志用于阻止完成分发再访问原连接。
    bool is_dead() const { return dead; }
    // 读取或更新按对端视角保存的握手记录。
    ib_cm_meta_t& get_peer_cm_meta() { return peer_cm_meta; }
    // 发送握手参数前可以回填已获知的远端队列号。
    ib_cm_meta_t& get_local_cm_meta() { return local_cm_meta; }
    // 在向独立接收队列投递前登记缓冲块。
    void add_rq_wr(Chunk* chunk)
    {
      // 共享请求可被不同连接消费，不能记在单个队列对名下。
      if (srq) return;

      // 与完成端摘除共用锁，避免修改同一在途表时发生冲突。
      std::lock_guard l{lock};
      recv_queue.push_back(chunk);
    }

    // 从独立接收登记中摘除已完成或需归还的块。
    void remove_rq_wr(Chunk* chunk) {
      // 共享模式没有逐连接登记可供删除。
      if (srq) return;

      // 查找和删除必须持同一把锁，避免并发追加使迭代器失效。
      std::lock_guard l{lock};
      auto it = std::find(recv_queue.begin(), recv_queue.end(), chunk);
      // 每个独立块应当恰好登记一次，重复摘除会触发断言。
      ceph_assert(it != recv_queue.end());
      recv_queue.erase(it);
    }
    // 空指针表示接收请求由本队列对独立管理。
    ibv_srq* get_srq() const { return srq; }

   private:
    // 提供建连配置和路由服务等级。
    CephContext  *cct;
    // 借用设备层以申请接收块并在析构时归还。
    Infiniband&  infiniband;     // Infiniband to which this QP belongs
    // 决定初始状态需要设置哪些属性，消息路径使用可靠连接。
    ibv_qp_type  type;           // QP type (IBV_QPT_RC, etc.)
    // 保存所属网卡的设备上下文。
    ibv_context* ctxt;           // device context of the HCA to use
    // 初始化和接收路由均使用这一物理端口。
    int ib_physical_port;
    // 底层保护域必须与收发缓冲区的注册域一致。
    ibv_pd*      pd;             // protection domain
    // 借用设备级共享队列，为空时使用自身接收队列。
    ibv_srq*     srq;            // shared receive queue
    // 创建成功后供状态转换与收发投递使用。
    ibv_qp*      qp;             // infiniband verbs QP handle
    // 连接管理器路径使用的连接标识，普通路径允许为空。
    struct rdma_cm_id *cm_id;
    // 保存对端发送来的参数，本地接收路径据此配置。
    ib_cm_meta_t peer_cm_meta;
    // 保存待发出的本端参数，远端队列号初始为零。
    ib_cm_meta_t local_cm_meta;
    // 多条连接共用的发送完成队列。
    Infiniband::CompletionQueue* txcq;
    // 多条连接共用的接收完成队列。
    Infiniband::CompletionQueue* rxcq;
    // 本端随机生成的二十四位发送起点。
    uint32_t     initial_psn;    // initial packet sequence number
    // 发送请求容量包含一个额外的排空请求。
    uint32_t     max_send_wr;
    // 独立接收队列的最大请求数，共享模式不据此分配。
    uint32_t     max_recv_wr;
    // 仅数据报类型在初始状态启用此队列键。
    uint32_t     q_key;
    // 成功投递排空标记后置位，硬件句柄此时尚未销毁。
    bool dead;
    // 尚未摘除的独立接收块，销毁时负责兜底回收。
    std::vector<Chunk*> recv_queue;
    // 保护在途接收块的登记和摘除，不保护连接的待读字节链。
    ceph::mutex lock = ceph::make_mutex("queue_pair_lock");
  };

 public:
  // 设备层对外沿用发送池类型。
  typedef MemoryManager::Cluster Cluster;
  // 工作线程和调度器以同一种块描述符移交缓冲区。
  typedef MemoryManager::Chunk Chunk;
  // 使用共享的收发完成队列建队，初始化失败返回空指针。
  QueuePair* create_queue_pair(CephContext *c, CompletionQueue*, CompletionQueue*,
      ibv_qp_type type, struct rdma_cm_id *cm_id);
  // 按请求数和每请求最大数据段数创建共享接收队列。
  ibv_srq* create_shared_receive_queue(uint32_t max_wr, uint32_t max_sge);
  // post rx buffers to srq, return number of buffers actually posted
  // 返回实际投递条数，独立模式下必须指定队列对。
  int post_chunks_to_rq(int num, QueuePair *qp = nullptr);
  // 归还接收块前先解除仍存在的独立队列登记。
  void post_chunk_to_pool(Chunk* chunk) {
    // 已经交给连接读取的块可能早已清空反向指针。
    QueuePair *qp = chunk->get_qp();
    // 仅仍有归属时才从队列对的在途表摘除。
    if (qp != nullptr) {
      qp->remove_rq_wr(chunk);
    }
    // 归还池后可被其他连接复用，调用者不能再访问载荷。
    get_memory_manager()->release_rx_buffer(chunk);
  }
  // 按字节申请发送内存，返回取得的块数。
  int get_tx_buffers(std::vector<Chunk*> &c, size_t bytes);
  // 为调度器创建可等待的非阻塞通知通道。
  CompletionChannel *create_comp_channel(CephContext *c);
  // 创建完成队列，当前初始化实现需要传入有效通道。
  CompletionQueue *create_comp_queue(CephContext *c, CompletionChannel *cc=NULL);
  // 返回绑定后实际用于队列对的端口号。
  uint8_t get_ib_physical_port() { return ib_physical_port; }
  // 取得本端物理端口的本地标识。
  uint16_t get_lid() { return device->get_lid(); }
  // 取得握手记录要公布的全局地址。
  ibv_gid get_gid() { return device->get_gid(); }
  // 借用设备级管理器领取或归还注册内存。
  MemoryManager* get_memory_manager() { return memory_manager; }
  // 读取已选设备的属性及活动端口信息。
  Device* get_device() { return device; }
  // 调度器从该描述符获取设备异步事件，与完成通知通道分开。
  int get_async_fd() { return device->ctxt->async_fd; }
  // 发送前判定源数据是否已经位于注册发送池内。
  bool is_tx_buffer(const char* c) { return memory_manager->is_tx_buffer(c);}
  // 对已判定属于发送池的地址反查块描述符。
  Chunk *get_tx_chunk_by_buffer(const char *c) { return memory_manager->get_tx_chunk_by_buffer(c); }
  static const char* wc_status_to_string(int status);
  static const char* qp_state_string(int status);
  // 返回配置与硬件上限共同确定的接收请求深度。
  uint32_t get_rx_queue_len() const { return rx_queue_len; }
};

#endif
