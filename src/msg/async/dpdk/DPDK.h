// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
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
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_DPDK_DEV_H
#define CEPH_DPDK_DEV_H

#include <functional>
#include <memory>
#include <optional>
#include <rte_config.h>
#include <rte_common.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_malloc.h>
#include <rte_version.h>

#include "include/page.h"
#include "common/perf_counters.h"
#include "common/admin_socket.h"
#include "msg/async/Event.h"
#include "const.h"
#include "circular_buffer.h"
#include "ethernet.h"
#include "Packet.h"
#include "stream.h"
#include "net.h"
#include "toeplitz.h"

// 让持有普通堆内存的指针用对应的释放函数回收。
struct free_deleter {
  // 只适用于可交给系统分配器释放的地址。
  void operator()(void* p) { ::free(p); }
};


enum {
  l_dpdk_dev_first = 58800,
  l_dpdk_dev_rx_mcast,
  l_dpdk_dev_rx_total_errors,
  l_dpdk_dev_tx_total_errors,
  l_dpdk_dev_rx_badcrc_errors,
  l_dpdk_dev_rx_dropped_errors,
  l_dpdk_dev_rx_nombuf_errors,
  l_dpdk_dev_last
};

enum {
  l_dpdk_qp_first = 58900,
  l_dpdk_qp_rx_packets,
  l_dpdk_qp_tx_packets,
  l_dpdk_qp_rx_bad_checksum_errors,
  l_dpdk_qp_rx_no_memory_errors,
  l_dpdk_qp_rx_bytes,
  l_dpdk_qp_tx_bytes,
  l_dpdk_qp_rx_last_bunch,
  l_dpdk_qp_tx_last_bunch,
  l_dpdk_qp_rx_fragments,
  l_dpdk_qp_tx_fragments,
  l_dpdk_qp_rx_copy_ops,
  l_dpdk_qp_tx_copy_ops,
  l_dpdk_qp_rx_copy_bytes,
  l_dpdk_qp_tx_copy_bytes,
  l_dpdk_qp_rx_linearize_ops,
  l_dpdk_qp_tx_linearize_ops,
  l_dpdk_qp_tx_queue_length,
  l_dpdk_qp_last
};

class DPDKDevice;
class DPDKWorker;


#ifndef MARKER
typedef void    *MARKER[0];   /**< generic marker for a point in a structure */
#endif

// 每个队列对把一个工作线程的事件轮询接到端口收发环。
class DPDKQueuePair {
  // 发包来源一次至多提供一个包，空值表示本轮无包。
  using packet_provider_type = std::function<std::optional<Packet> ()>;
 public:
  // 仅向自身分发时不建立代理队列的取包回调。
  void configure_proxies(const std::map<unsigned, float>& cpu_weights);
  // build REdirection TAble for cpu_weights map: target cpu -> weight
  // 按目标线程权重分配软件重定向表槽位。
  void build_sw_reta(const std::map<unsigned, float>& cpu_weights);
  // 代理包先排队，待本队列的发送轮询取走。
  void proxy_send(Packet p) {
    _proxy_packetq.push_back(std::move(p));
  }
  // 保存供后续各轮轮询调用的取包函数。
  void register_packet_provider(packet_provider_type func) {
    _pkt_providers.push_back(std::move(func));
  }
  // 补充待发包并尝试提交，返回真只说明尝试了发送。
  bool poll_tx();
  friend class DPDKDevice;

  // 发送段由所属工厂借出并回收。
  class tx_buf_factory;

  // 将驱动可见的描述符与保留原包的私有状态放在同一对象内。
  class tx_buf {
    friend class DPDKQueuePair;
   public:
    // 描述符必须位于对象起点，才能由驱动指针还原包装对象。
    static tx_buf* me(rte_mbuf* mbuf) {
      return reinterpret_cast<tx_buf*>(mbuf);
    }

   private:
    /**
     * Checks if the original packet of a given cluster should be linearized
     * due to HW limitations.
     *
     * @param head head of a cluster to check
     *
     * @return TRUE if a packet should be linearized.
     */
    // 根据是否启用硬件分段检查每个发送段的片段预算。
    static bool i40e_should_linearize(rte_mbuf *head);

    /**
     * Sets the offload info in the head buffer of an rte_mbufs cluster.
     *
     * @param p an original packet the cluster is built for
     * @param qp QP handle
     * @param head a head of an rte_mbufs cluster
     */
    // 将包要求的校验和及分段参数写在链首供驱动读取。
    static void set_cluster_offload_info(const Packet& p, const DPDKQueuePair& qp, rte_mbuf* head);

    /**
     * Creates a tx_buf cluster representing a given packet in a "zero-copy"
     * way.
     *
     * @param p packet to translate
     * @param qp DPDKQueuePair handle
     *
     * @return the HEAD tx_buf of the cluster or nullptr in case of a
     *         failure
     */
    // 按原包片段组链，当前单段转换仍会复制数据。
    static tx_buf* from_packet_zc(
            CephContext *cct, Packet&& p, DPDKQueuePair& qp);

    /**
     * Copy the contents of the "packet" into the given cluster of
     * rte_mbuf's.
     *
     * @note Size of the cluster has to be big enough to accommodate all the
     *       contents of the given packet.
     *
     * @param p packet to copy
     * @param head head of the rte_mbuf's cluster
     */
    // 将源片段连续铺入预先分配好的发送链。
    static void copy_packet_to_cluster(const Packet& p, rte_mbuf* head);

    /**
     * Creates a tx_buf cluster representing a given packet in a "copy" way.
     *
     * @param p packet to translate
     * @param qp DPDKQueuePair handle
     *
     * @return the HEAD tx_buf of the cluster or nullptr in case of a
     *         failure
     */
    // 先取得整条链再复制，分配失败返回空指针。
    static tx_buf* from_packet_copy(Packet&& p, DPDKQueuePair& qp);

    /**
     * Zero-copy handling of a single fragment.
     *
     * @param do_one_buf Functor responsible for a single rte_mbuf
     *                   handling
     * @param qp DPDKQueuePair handle (in)
     * @param frag Fragment to copy (in)
     * @param head Head of the cluster (out)
     * @param last_seg Last segment of the cluster (out)
     * @param nsegs Number of segments in the cluster (out)
     *
     * @return TRUE in case of success
     */
    // 将一个非空源片段分成若干发送段，同时交回链首、链尾和段数。
    template <class DoOneBufFunc>
    static bool do_one_frag(DoOneBufFunc do_one_buf, DPDKQueuePair& qp,
                            fragment& frag, rte_mbuf*& head,
                            rte_mbuf*& last_seg, unsigned& nsegs) {
      // 以字节记录剩余长度和下一个待读地址。
      size_t len, left_to_set = frag.size;
      char* base = frag.base;

      rte_mbuf* m;

      // TODO: ceph_assert() in a fast path! Remove me ASAP!
      // 空片段无法区分正常结束和分配失败。
      ceph_assert(frag.size);

      // Create a HEAD of mbufs' cluster and set the first bytes into it
      // 首次转换负责设置链首，返回本次容纳的字节数。
      len = do_one_buf(qp, head, base, left_to_set);
      // 首段未取得空间时还没有需要撤回的链。
      if (!len) {
        return false;
      }

      // 跳过已装入首段的前缀，从一开始计段。
      left_to_set -= len;
      base += len;
      nsegs = 1;

      //
      // Set the rest of the data into the new mbufs and chain them to
      // the cluster.
      //
      // 保留尾指针，使每次追加只需改动一条链接。
      rte_mbuf* prev_seg = head;
      // 源片段大于单段容量时继续拆分剩余字节。
      while (left_to_set) {
        // 从尚未消费的地址再申请并填充一段。
        len = do_one_buf(qp, m, base, left_to_set);
        // 中途耗尽缓冲时整条局部链都不能提交。
        if (!len) {
          // 归还本片段已取得的全部段，外层另行回收此前片段。
          me(head)->recycle();
          return false;
        }

        // 只按实际装入的字节推进，并累计实际段数。
        left_to_set -= len;
        base += len;
        nsegs++;

        // 把新段接在旧尾之后并更新尾指针。
        prev_seg->next = m;
        prev_seg = m;
      }

      // Return the last mbuf in the cluster
      // 交回末段，外层可直接追加下一片段的链。
      last_seg = prev_seg;

      return true;
    }

    /**
     * Zero-copy handling of a single fragment.
     *
     * @param qp DPDKQueuePair handle (in)
     * @param frag Fragment to copy (in)
     * @param head Head of the cluster (out)
     * @param last_seg Last segment of the cluster (out)
     * @param nsegs Number of segments in the cluster (out)
     *
     * @return TRUE in case of success
     */
    // 走地址转换入口，是否复制由单段实现决定。
    static bool translate_one_frag(DPDKQueuePair& qp, fragment& frag,
                                   rte_mbuf*& head, rte_mbuf*& last_seg,
                                   unsigned& nsegs) {
      return do_one_frag(set_one_data_buf, qp, frag, head,
                         last_seg, nsegs);
    }

    /**
     * Copies one fragment into the cluster of rte_mbuf's.
     *
     * @param qp DPDKQueuePair handle (in)
     * @param frag Fragment to copy (in)
     * @param head Head of the cluster (out)
     * @param last_seg Last segment of the cluster (out)
     * @param nsegs Number of segments in the cluster (out)
     *
     * We return the "last_seg" to avoid traversing the cluster in order to get
     * it.
     *
     * @return TRUE in case of success
     */
    // 强制逐段复制，使用与普通转换相同的拆分和撤回规则。
    static bool copy_one_frag(DPDKQueuePair& qp, fragment& frag,
                              rte_mbuf*& head, rte_mbuf*& last_seg,
                              unsigned& nsegs) {
      return do_one_frag(copy_one_data_buf, qp, frag, head,
                         last_seg, nsegs);
    }

    /**
     * Allocates a single rte_mbuf and sets it to point to a given data
     * buffer.
     *
     * @param qp DPDKQueuePair handle (in)
     * @param m New allocated rte_mbuf (out)
     * @param va virtual address of a data buffer (in)
     * @param buf_len length of the data to copy (in)
     *
     * @return The actual number of bytes that has been set in the mbuf
     */
    // 尝试为一段源数据取得发送描述符，返回可消费的字节数。
    static size_t set_one_data_buf(
        DPDKQueuePair& qp, rte_mbuf*& m, char* va, size_t buf_len) {
      static constexpr size_t max_frag_len = 15 * 1024; // 15K

      // FIXME: current all tx buf is allocated without rte_malloc
      // 当前无条件走复制分支，后面的地址转换和直接引用路径不可达。
      return copy_one_data_buf(qp, m, va, buf_len);
      //
      // Currently we break a buffer on a 15K boundary because 82599
      // devices have a 15.5K limitation on a maximum single fragment
      // size.
      //
      // 下方预留路径需要能把虚拟地址转换为设备可用的地址。
      rte_iova_t pa = rte_malloc_virt2iova(va);
      // 预留路径中地址转换结果为零时也退回复制。
      if (!pa)
        return copy_one_data_buf(qp, m, va, buf_len);

      ceph_assert(buf_len);
      // 若启用直接引用，仍需从队列借出一个描述符。
      tx_buf* buf = qp.get_tx_buf();
      // 无描述符时以零字节通知上层撤销局部链。
      if (!buf) {
        return 0;
      }

      // 预留路径将单次直接引用限制在 15 KiB 以内。
      size_t len = std::min(buf_len, max_frag_len);

      // 将外部地址写入包装对象，再交出驱动可见的指针。
      buf->set_zc_info(va, pa, len);
      m = buf->rte_mbuf_p();

      return len;
    }

    /**
     *  Allocates a single rte_mbuf and copies a given data into it.
     *
     * @param qp DPDKQueuePair handle (in)
     * @param m New allocated rte_mbuf (out)
     * @param data Data to copy from (in)
     * @param buf_len length of the data to copy (in)
     *
     * @return The actual number of bytes that has been copied
     */
    // 每次复制至多一个内联数据区，返回零表示没有可用段。
    static size_t copy_one_data_buf(
        DPDKQueuePair& qp, rte_mbuf*& m, char* data, size_t buf_len);

    /**
     * Checks if the first fragment of the given packet satisfies the
     * zero-copy flow requirement: its first 128 bytes should not cross the
     * 4K page boundary. This is required in order to avoid splitting packet
     * headers.
     *
     * @param p packet to check
     *
     * @return TRUE if packet is ok and FALSE otherwise.
     */
    // 首片筛选实际只检查长度，没有验证物理页边界。
    static bool check_frag0(Packet& p)
    {
      //
      // First frag is special - it has headers that should not be split.
      // If the addressing is such that the first fragment has to be
      // split, then send this packet in a (non-zero) copy flow. We'll
      // check if the first 128 bytes of the first fragment reside in the
      // physically contiguous area. If that's the case - we are good to
      // go.
      //
      // 少于 128 字节时要求调用方显式走复制入口。
      if (p.frag(0).size < 128)
        return false;

      return true;
    }

   public:
    // 在已有描述符上构造包装对象，保存复用时要恢复的原始布局。
    tx_buf(tx_buf_factory& fc) : _fc(fc) {

      // 备份设备地址和数据起点偏移，供解除外部引用时还原。
      _buf_physaddr = _mbuf.buf_iova;
      _data_off     = _mbuf.data_off;
    }

    // 向驱动交出首成员地址，私有状态仍由工厂管理。
    rte_mbuf* rte_mbuf_p() { return &_mbuf; }

    // 将描述符临时指向外部数据，要求该内存在使用期间有效。
    void set_zc_info(void* va, phys_addr_t pa, size_t len) {
      // mbuf_put()
      // 单段初建时有效长度和包长均按本段字节数填写。
      _mbuf.data_len           = len;
      _mbuf.pkt_len            = len;

      // Set the mbuf to point to our data
      // 外部地址已指向数据首字节，不再保留原来的头部偏移。
      _mbuf.buf_addr           = va;
      _mbuf.buf_iova           = pa;
      _mbuf.data_off           = 0;
      // 标记回收时必须恢复原始地址。
      _is_zc                   = true;
    }

    // 发送段重新可用时释放原包引用，并按需还原描述符。
    void reset_zc() {

      //
      // If this mbuf was the last in a cluster and contains an
      // original packet object then call the destructor of the
      // original packet object.
      //
      // 链尾可能额外持有原包，即使数据采用复制路径也要释放。
      if (_p) {
        //
        // Reset the std::optional. This in particular is going
        // to call the "packet"'s destructor and reset the
        // "optional" state to "nonengaged".
        //
        _p.reset();

      // 既无原包又未改用外部地址时无需恢复布局。
      } else if (!_is_zc) {
        return;
      }

      // Restore the rte_mbuf fields we trashed in set_zc_info()
      // 恢复池内数据区、设备地址和偏移，避免下次复用旧指针。
      _mbuf.buf_iova     = _buf_physaddr;
      _mbuf.buf_addr     = rte_mbuf_to_baddr(&_mbuf);
      _mbuf.data_off     = _data_off;

      _is_zc             = false;
    }

    // 构链失败或需要重建时将尚未提交的整条链退回工厂。
    void recycle() {
      struct rte_mbuf *m = &_mbuf, *m_next;

      // 沿每个发送段遍历，直到原链尾。
      while (m != nullptr) {
        // 重置描述符会改动链接，须先保存下一段。
        m_next = m->next;
        rte_pktmbuf_reset(m);
        // 工厂在缓存前还会释放该段可能保留的原包。
        _fc.put(me(m));
        m = m_next;
      }
    }

    // 在链尾保留原包，直至该段被回收。
    void set_packet(Packet&& p) {
      _p = std::move(p);
    }

   private:
    // 驱动直接接收此首成员，构造队列时静态检查偏移为零。
    struct rte_mbuf _mbuf;
    // 标出私有区起点，供检查预留头部空间是否足够。
    MARKER private_start;
    // 只有被指定保留原包的段才持有该引用。
    std::optional<Packet> _p;
    // 保存池内数据区原有的设备地址。
    phys_addr_t _buf_physaddr;
    // 以字节记录池内数据原有的起始偏移。
    uint16_t _data_off;
    // TRUE if underlying mbuf has been used in the zero-copy flow
    // 初始为假，直接改用外部数据时才置位。
    bool _is_zc = false;
    // buffers' factory the buffer came from
    // 指回借出此段的工厂，撤销构链时按原路归还。
    tx_buf_factory& _fc;
    // 与起始标记共同界定发送段附加状态的大小。
    MARKER private_end;
  };

  // 每个发送队列用本地缓存分配段，用驱动归还的池对象识别可复用段。
  class tx_buf_factory {
    //
    // Number of buffers to free in each GC iteration:
    // We want the buffers to be allocated from the mempool as many as
    // possible.
    //
    // On the other hand if there is no Tx for some time we want the
    // completions to be eventually handled. Thus we choose the smallest
    // possible packets count number here.
    //
    // 空闲轮询每次最多取回一个已归还的描述符。
    static constexpr int gc_count = 1;
   public:
    // 按队列号查找或创建发送池并装入本地缓存。
    tx_buf_factory(CephContext *c, DPDKDevice *dev, uint8_t qid);
    // 析构时把当前能取回的段集中交还给池。
    ~tx_buf_factory() {
      // put all mbuf back into mempool in order to make the next factory work
      // 取到池暂时为空即停止，这里不等待所有在途传输完成。
      while (gc());
      // 批量归还本地缓存，供后续工厂重新取得。
      rte_mempool_put_bulk(_pool, (void**)_ring.data(),
                           _ring.size());
    }


    /**
     * @note Should not be called if there are no free tx_buf's
     *
     * @return a free tx_buf object
     */
    // 优先使用驱动已交还的段，池空时再消耗本地缓存。
    tx_buf* get() {
      // Take completed from the HW first
      // 尝试从初始化时已取空的发送池获得归还项。
      tx_buf *pkt = get_one_completed();
      // 重新借出前先解除上一次发送保留的数据引用。
      if (pkt) {
        pkt->reset_zc();
        return pkt;
      }

      //
      // If there are no completed at the moment - take from the
      // factory's cache.
      //
      // 两处都没有可用段时让构链者停止本批转换。
      if (_ring.empty()) {
        return nullptr;
      }

      // 从缓存末尾移走一个段，该槽在归还前不能再次分配。
      pkt = _ring.back();
      _ring.pop_back();

      return pkt;
    }

    // 释放附带的包和外部地址，再放回可分配集合。
    void put(tx_buf* buf) {
      buf->reset_zc();
      _ring.push_back(buf);
    }

    unsigned ring_size() const {
      return _ring.size();
    }

    // 在没有新发送请求时也逐步释放已完成段持有的引用。
    bool gc() {
      // 每轮按固定预算从池取回描述符。
      for (int cnt = 0; cnt < gc_count; ++cnt) {
        auto tx_buf_p = get_one_completed();
        // 池中暂时无归还项，结束本轮回收。
        if (!tx_buf_p) {
          return false;
        }

        // 将可用段转回本队列的本地缓存。
        put(tx_buf_p);
      }

      return true;
    }
   private:
    /**
     * Fill the mbufs circular buffer: after this the _pool will become
     * empty. We will use it to catch the completed buffers:
     *
     * - Underlying PMD drivers will "free" the mbufs once they are
     *   completed.
     * - We will poll the _pktmbuf_pool_tx till it's empty and release
     *   all the buffers from the freed mbufs.
     */
    // 初始化时取尽当前池对象，使后续重新出现的对象可用于回收。
    void init_factory() {
      // 每次分配一个已重置的描述符，直到池空。
      while (rte_mbuf* mbuf = rte_pktmbuf_alloc(_pool)) {
        // 在原存储上构造包装对象，关联到本工厂。
        _ring.push_back(new(tx_buf::me(mbuf)) tx_buf{*this});
      }
    }

    /**
     * PMD puts the completed buffers back into the mempool they have
     * originally come from.
     *
     * @note rte_pktmbuf_alloc() resets the mbuf so there is no need to call
     *       rte_pktmbuf_reset() here again.
     *
     * @return a single tx_buf that has been completed by HW.
     */
    // 从池重新取得一个描述符，空指针表示当前没有可取项。
    tx_buf* get_one_completed() {
      return tx_buf::me(rte_pktmbuf_alloc(_pool));
    }

   private:
    // 创建发送池和报告失败时使用所属上下文。
    CephContext *cct;
    // 本线程持有的空闲段，按末尾取放。
    std::vector<tx_buf*> _ring;
    // 驱动将用完的发送段放回对应队列的池。
    rte_mempool* _pool = nullptr;
  };

 public:
  // 在给定事件中心创建收发资源，接收轮询待订阅后开启。
  explicit DPDKQueuePair(CephContext *c, EventCenter *cen, DPDKDevice* dev, uint8_t qid);
  // 队列退出时撤销定时事件并尝试回收不足阈值的接收段。
  ~DPDKQueuePair() {
    if (device_stat_time_fd) {
      center->delete_time_event(device_stat_time_fd);
    }
    // 强制绕过批量阈值，仍需有可替换的数据区。
    rx_gc(true);
  }

  // 接收流有消费者后才向事件中心登记收包轮询。
  void rx_start() {
    _rx_poller.emplace(this);
  }

  // 返回驱动本次接受的包数，未接受的部分留给下一轮。
  uint32_t send(circular_buffer<Packet>& pb) {
    // Zero-copy send
    // 向批量发送逻辑提供逐包转换函数，链尾会接管原包。
    return _send(pb, [&] (Packet&& p) {
      return tx_buf::from_packet_zc(cct, std::move(p), *this);
    });
  }

  // 取得所属端口，用于核对硬件卸载能力。
  DPDKDevice& port() const { return *_dev; }
  // 借出一个发送段，资源耗尽时可返回空指针。
  tx_buf* get_tx_buf() { return _tx_buf_factory.get(); }

  void handle_stats();

 private:
  // 用批次下标记住短发送位置，避免再次转换已经移走的包。
  template <class Func>
  uint32_t _send(circular_buffer<Packet>& pb, Func &&packet_to_tx_buf_p) {
    // 旧批次全部提交后才能为队列中的新包组链。
    if (_tx_burst.size() == 0) {
      // 按队首顺序构建一段连续可提交的前缀。
      for (auto&& p : pb) {
        // TODO: ceph_assert() in a fast path! Remove me ASAP!
        // 空包不符合首片转换约定。
        ceph_assert(p.len());

        // 转换成功后原包由链尾持有，队列槽留到驱动接收才弹出。
        tx_buf* buf = packet_to_tx_buf_p(std::move(p));
        // 分配失败时保留当前包和后续包，下轮仍可重试。
        if (!buf) {
          break;
        }

        // 每个包只把链首指针加入提交数组。
        _tx_burst.push_back(buf->rte_mbuf_p());
      }
    }

    // 从首个未提交位置向驱动交包，返回值按包计而非字节。
    uint16_t sent = rte_eth_tx_burst(_dev_port_idx, _qid,
                                     _tx_burst.data() + _tx_burst_idx,
                                     _tx_burst.size() - _tx_burst_idx);

    uint64_t nr_frags = 0, bytes = 0;

    // 只为本次被接受的前缀推进软件队列。
    for (int i = 0; i < sent; i++) {
      rte_mbuf* m = _tx_burst[_tx_burst_idx + i];
      bytes    += m->pkt_len;
      nr_frags += m->nb_segs;
      // 弹出已移交包对应的槽位，后缀仍与批次剩余指针对齐。
      pb.pop_front();
    }

    perf_logger->inc(l_dpdk_qp_tx_fragments, nr_frags);
    perf_logger->inc(l_dpdk_qp_tx_bytes, bytes);

    // 短发送时保留数组和新的起始下标，零进度时原位重试。
    _tx_burst_idx += sent;

    // 整批被接受才复位游标并清空指针数组。
    if (_tx_burst_idx == _tx_burst.size()) {
      _tx_burst_idx = 0;
      _tx_burst.clear();
    }

    // 已接受包数不能表明对端 TCP 或消息协议已确认。
    return sent;
  }

  /**
   * Allocate a new data buffer and set the mbuf to point to it.
   *
   * Do some DPDK hacks to work on PMD: it assumes that the buf_addr
   * points to the private data of RTE_PKTMBUF_HEADROOM before the actual
   * data buffer.
   *
   * @param m mbuf to update
   */
  // 为接收描述符换上空闲数据区，使旧数据可继续由上层持有。
  static bool refill_rx_mbuf(rte_mbuf* m, size_t size,
                             std::vector<void*> &datas) {
    // 无替换区时保持原描述符，调用者会保存剩余链。
    if (datas.empty())
      return false;
    // 从本地集合取走一个空闲数据地址。
    void *data = datas.back();
    datas.pop_back();

    //
    // Set the mbuf to point to our data.
    //
    // Do some DPDK hacks to work on PMD: it assumes that the buf_addr
    // points to the private data of RTE_PKTMBUF_HEADROOM before the
    // actual data buffer.
    //
    // 虚拟地址和设备地址都向前留出驱动预期的头部字节。
    m->buf_addr      = (char*)data - RTE_PKTMBUF_HEADROOM;
    m->buf_iova      = rte_mem_virt2iova(data) - RTE_PKTMBUF_HEADROOM;
    return true;
  }

  // 为本接收队列准备描述符池与额外数据区。
  bool init_rx_mbuf_pool();
  // 通常积累到阈值才补充接收池，强制模式跳过阈值判断。
  bool rx_gc(bool force=false);
  // 逐段替换数据区，失败时将未处理的尾链重新排队。
  bool refill_one_cluster(rte_mbuf* head);

  /**
   * Polls for a burst of incoming packets. This function will not block and
   * will immediately return after processing all available packets.
   *
   */
  // 非阻塞地接收一个批次，返回本轮是否取到了包。
  bool poll_rx_once();

  /**
   * Translates an rte_mbuf's into packet and feeds them to _rx_stream.
   *
   * @param bufs An array of received rte_mbuf's
   * @param count Number of buffers in the bufs[]
   */
  // 按实际收到的包数校验并向二层接口移交。
  void process_packets(struct rte_mbuf **bufs, uint16_t count);

  /**
   * Translate rte_mbuf into the "packet".
   * @param m mbuf to translate
   *
   * @return a "optional" object representing the newly received data if in an
   *         "engaged" state or an error if in a "disengaged" state.
   */
  // 分离描述符和数据区的回收时机，返回共享接收数据的包。
  std::optional<Packet> from_mbuf(rte_mbuf* m);

  /**
   * Transform an LRO rte_mbuf cluster into the "packet" object.
   * @param m HEAD of the mbufs' cluster to transform
   *
   * @return a "optional" object representing the newly received LRO packet if
   *         in an "engaged" state or an error if in a "disengaged" state.
   */
  // 将合并接收链的每段映射为一个片段。
  std::optional<Packet> from_mbuf_lro(rte_mbuf* m);

 private:
  // 提供本队列的配置和运行上下文。
  CephContext *cct;
  // 按轮询顺序保存接口与可选代理的取包入口。
  std::vector<packet_provider_type> _pkt_providers;
  // 可选的 128 项软件分流表，未建立时留在当前线程。
  std::optional<std::array<uint8_t, 128>> _sw_reta;
  // 其他线程委托此队列发送的待取包。
  circular_buffer<Packet> _proxy_packetq;
  // 将硬件收到或软件转入的包交给本地接口订阅者。
  stream<Packet> _rx_stream;
  // 按提交顺序保留包槽，只有驱动接受后才移除。
  circular_buffer<Packet> _tx_packetq;
  // 可替换接收数据区的地址，包释放时也会归还到这里。
  std::vector<void*> _alloc_bufs;

  PerfCounters *perf_logger;
  // 借用拥有本队列的共享设备。
  DPDKDevice* _dev;
  // 缓存端口编号，批量收发时与队列号配对。
  uint8_t _dev_port_idx;
  // 注册本队列各轮询器的工作线程事件中心。
  EventCenter *center;
  // 端口内的队列号，当前也用作工作线程下标。
  uint8_t _qid;
  // 驱动接收环使用的描述符池。
  rte_mempool *_pktmbuf_pool_rx;
  // 等待换入新数据区的链首，可能只剩原包的尾链。
  std::vector<rte_mbuf*> _rx_free_pkts;
  // 已换好数据区、等待批量归池的单段描述符。
  std::vector<rte_mbuf*> _rx_free_bufs;
  // 组装多段接收包时临时记录各段视图。
  std::vector<fragment> _frags;
  // 随多段包删除器移交的地址集合。
  std::vector<char*> _bufs;
  // 尚未归池的接收段数，一条接收链可能贡献多段。
  size_t _num_rx_free_segs = 0;
  uint64_t device_stat_time_fd = 0;

#ifdef CEPH_PERF_DEV
  uint64_t rx_cycles = 0;
  uint64_t rx_count = 0;
  uint64_t tx_cycles = 0;
  uint64_t tx_count = 0;
#endif

  // 事件中心本轮无其他事件且未阻塞时，发送轮询器才有机会取包和提交。
  class DPDKTXPoller : public EventCenter::Poller {
    // 借用内嵌此轮询器的队列。
    DPDKQueuePair *qp;

   public:
    // 构造即向所属事件中心登记发送轮询。
    explicit DPDKTXPoller(DPDKQueuePair *qp)
        : EventCenter::Poller(qp->center, "DPDK::DPDKTXPoller"), qp(qp) {}

    // 转交本轮发送尝试的布尔结果。
    virtual int poll() {
      return qp->poll_tx();
    }
  } _tx_poller;

  // 独立的接收回收轮询允许上层释放数据后再补充描述符。
  class DPDKRXGCPoller : public EventCenter::Poller {
    // 指向保存待补链和空闲数据区的队列。
    DPDKQueuePair *qp;

   public:
    // 将回收任务登记在处理这些接收包的事件中心。
    explicit DPDKRXGCPoller(DPDKQueuePair *qp)
        : EventCenter::Poller(qp->center, "DPDK::DPDKRXGCPoller"), qp(qp) {}

    // 返回回收后是否仍有达到阈值的积压。
    virtual int poll() {
      return qp->rx_gc();
    }
  } _rx_gc_poller;
  // 本队列的发送段供应和回收入口。
  tx_buf_factory _tx_buf_factory;
  // 接收轮询器在接口完成订阅后才构造。
  class DPDKRXPoller : public EventCenter::Poller {
    // 指向需要从硬件读取的队列。
    DPDKQueuePair *qp;

   public:
    // 将收包调用绑定到该队列所属的事件循环。
    explicit DPDKRXPoller(DPDKQueuePair *qp)
        : EventCenter::Poller(qp->center, "DPDK::DPDKRXPoller"), qp(qp) {}

    // 一轮最多读取一个批次，是否有包决定返回值。
    virtual int poll() {
      return qp->poll_rx_once();
    }
  };
  // 空值表示尚未调用接收启动入口。
  std::optional<DPDKRXPoller> _rx_poller;
  // 即使没有新包发送，也轮询驱动已经归还的发送段。
  class DPDKTXGCPoller : public EventCenter::Poller {
    // 借用队列以访问其发送段工厂。
    DPDKQueuePair *qp;

   public:
    // 注册在发送工厂所属线程，回收时直接操作本地缓存。
    explicit DPDKTXGCPoller(DPDKQueuePair *qp)
        : EventCenter::Poller(qp->center, "DPDK::DPDKTXGCPoller"), qp(qp) {}

    // 取回一个可复用段时向事件中心报告有进展。
    virtual int poll() {
      return qp->_tx_buf_factory.gc();
    }
  } _tx_gc_poller;
  // 当前批次每包一个链首，部分提交时保留整个数组。
  std::vector<rte_mbuf*> _tx_burst;
  // 首个尚未被驱动接受的包下标，整批提交后清零。
  uint16_t _tx_burst_idx = 0;
};

// 多个工作线程共享同一端口，收发队列按线程分开持有。
class DPDKDevice {
 public:
  // 读取端口配置和卸载开关所用的上下文。
  CephContext *cct;
  PerfCounters *perf_logger;
  // 独占各队列对，槽号对应事件中心编号。
  std::vector<std::unique_ptr<DPDKQueuePair>> _queues;
  // 借用工作线程指针，供跨线程转发和广播学习结果。
  std::vector<DPDKWorker*> workers;
  // 硬件重定向表索引使用的散列低位数。
  size_t _rss_table_bits = 0;
  // 端口编号供所有队列和流规则共用。
  uint8_t _port_idx;
  // 初始为请求队列数，配置后受收发能力共同限制。
  uint16_t _num_queues;
  // 该成员未参与此处建队屏障，实际线程数由工作线程初始化路径维护。
  unsigned cores;
  // 供协议栈选择校验和、分段和接收合并路径的能力集合。
  hw_features _hw_features;
  // 此计数初值为零，实际就绪判断使用工作线程共享的计数器。
  uint8_t _queues_ready = 0;
  // 构造时置零，实际端口启动由事件中心编号零的线程执行。
  unsigned _home_cpu;
  // 请求启用接收合并，还需编译支持和设备能力。
  bool _use_lro;
  // 硬件流控配置在端口启动之前应用。
  bool _enable_fc;
  // 按散列低位索引的队列号数组，单队列时只有零。
  std::vector<uint16_t> _redir_table;
  // 软件计算和硬件规则所用的散列密钥字节。
  rss_key_type _rss_key;
  // 成功创建的入站流规则在设备析构时销毁。
  struct rte_flow *_flow = nullptr;
  // 匹配驱动名后启用分段内片数限制检查。
  bool _is_i40e_device = false;
  // 虚拟网卡按原包片数决定是否合并。
  bool _is_vmxnet3_device = false;
  std::unique_ptr<AdminSocketHook> dfx_hook;

 public:
  // 保存驱动报告的能力以及建队时使用的默认配置。
  rte_eth_dev_info _dev_info = {};

  /**
   * The final stage of a port initialization.
   * @note Must be called *after* all queues from stage (2) have been
   *       initialized.
   */
  // 所有队列已建好后才启动端口并等待链路。
  int init_port_fini();

  void nic_stats_dump(Formatter *f);
  void nic_xstats_dump(Formatter *f);
 private:
  /**
   * Port initialization consists of 3 main stages:
   * 1) General port initialization which ends with a call to
   *    rte_eth_dev_configure() where we request the needed number of Rx and
   *    Tx queues.
   * 2) Individual queues initialization. This is done in the constructor of
   *    DPDKQueuePair class. In particular the memory pools for queues are allocated
   *    in this stage.
   * 3) The final stage of the initialization which starts with the call of
   *    rte_eth_dev_start() after which the port becomes fully functional. We
   *    will also wait for a link to get up in this stage.
   */


  /**
   * First stage of the port initialization.
   *
   * @return 0 in case of success and an appropriate error code in case of an
   *         error.
   */
  // 收窄队列数并配置端口，具体队列由各工作线程建立。
  int init_port_start();

  /**
   * Check the link status of out port in up to 9s, and print them finally.
   */
  // 链路持续未就绪时返回负值，通知启动方停止。
  int check_port_link_status();

  /**
   * Configures the HW Flow Control
   */
  // 不支持硬件流控时允许继续，其他读写错误会终止。
  void set_hw_flow_control();

 public:
  // 构造只完成端口配置，收发须等待队列和端口启动。
  DPDKDevice(CephContext *c, uint8_t port_idx, uint16_t num_queues, bool use_lro, bool enable_fc):
      cct(c), _port_idx(port_idx), _num_queues(num_queues),
      _home_cpu(0), _use_lro(use_lro),
      _enable_fc(enable_fc) {
    // 按请求数预留槽位，实际可用数随后可能下调。
    _queues = std::vector<std::unique_ptr<DPDKQueuePair>>(_num_queues);
    /* now initialise the port we will use */
    // 在任何线程建队前确定可用队列数和卸载能力。
    int ret = init_port_start();
    // 配置失败使设备无法交给工作线程，直接触发断言。
    if (ret != 0) {
      ceph_assert(false && "Cannot initialise port\n");
    }
    std::string name(std::string("port") + std::to_string(port_idx));
    PerfCountersBuilder plb(cct, name, l_dpdk_dev_first, l_dpdk_dev_last);

    plb.add_u64_counter(l_dpdk_dev_rx_mcast, "dpdk_device_receive_multicast_packets", "DPDK received multicast packets");
    plb.add_u64_counter(l_dpdk_dev_rx_badcrc_errors, "dpdk_device_receive_badcrc_errors", "DPDK received bad crc errors");

    plb.add_u64_counter(l_dpdk_dev_rx_total_errors, "dpdk_device_receive_total_errors", "DPDK received total_errors");
    plb.add_u64_counter(l_dpdk_dev_tx_total_errors, "dpdk_device_send_total_errors", "DPDK sendd total_errors");
    plb.add_u64_counter(l_dpdk_dev_rx_dropped_errors, "dpdk_device_receive_dropped_errors", "DPDK received dropped errors");
    plb.add_u64_counter(l_dpdk_dev_rx_nombuf_errors, "dpdk_device_receive_nombuf_errors", "DPDK received RX mbuf allocation errors");

    perf_logger = plb.create_perf_counters();
    cct->get_perfcounters_collection()->add(perf_logger);
  }

  // 最后一个共享引用释放时销毁流规则并停止端口。
  ~DPDKDevice() {
    cct->get_admin_socket()->unregister_commands(dfx_hook.get());
    dfx_hook.reset();
    // 仅对实际创建成功的流规则发起销毁。
    if (_flow)
       rte_flow_destroy(_port_idx, _flow, nullptr);
    // 先移除端口上的规则，再停止设备收发。
    rte_eth_dev_stop(_port_idx);
  }

  // 调用者须保证对应线程已经安装本地队列。
  DPDKQueuePair& queue_for_cpu(unsigned cpu) { return *_queues[cpu]; }
  // 硬件收包与跨线程转入的帧共用指定队列的二层入口。
  void l2receive(int qid, Packet p) {
    // 直接调用订阅者，返回状态在此处未继续传播。
    _queues[qid]->_rx_stream.produce(std::move(p));
  }
  // 先建立本地接口订阅，再开始从硬件收包。
  subscription<Packet> receive(unsigned cpuid, std::function<int (Packet)> next_packet) {
    // 接收流保存消费者关联，返回的订阅须由接口持有。
    auto sub = _queues[cpuid]->_rx_stream.listen(std::move(next_packet));
    // 确认已有接收回调后才注册轮询器。
    _queues[cpuid]->rx_start();
    return sub;
  }
  // 读取端口 MAC，供接口填写以太网源地址。
  ethernet_address hw_address() {
    struct rte_ether_addr mac;
    // 直接使用驱动写入的地址，此处未检查返回状态。
    rte_eth_macaddr_get(_port_idx, &mac);

    return mac.addr_bytes;
  }
  // 向上层交付一份端口卸载能力快照。
  hw_features get_hw_features() {
    return _hw_features;
  }
  // 软件散列时借用与端口配置相同的密钥。
  const rss_key_type& rss_key() const { return _rss_key; }
  // 返回经硬件能力裁剪的队列数。
  uint16_t hw_queues_count() { return _num_queues; }
  // 在指定中心构造队列，传入的大页路径在这里未使用。
  std::unique_ptr<DPDKQueuePair> init_local_queue(CephContext *c,
      EventCenter *center, std::string hugepages, uint16_t qid) {
    std::unique_ptr<DPDKQueuePair> qp;
    // 先由调用方独占新队列，配置好代理后再安装到设备。
    qp = std::unique_ptr<DPDKQueuePair>(new DPDKQueuePair(c, center, this, qid));
    return qp;
  }
  // 用散列低位查表，要求表非空且大小为二的幂。
  unsigned hash2qid(uint32_t hash) {
    // return hash % hw_queues_count();
    return _redir_table[hash & (_redir_table.size() - 1)];
  }
  // 每个工作线程只向自己的空槽移入队列。
  void set_local_queue(unsigned i, std::unique_ptr<DPDKQueuePair> qp) {
    ceph_assert(!_queues[i]);
    _queues[i] = std::move(qp);
  }
  // 线程销毁时清除已安装的队列并触发其析构。
  void unset_local_queue(unsigned i) {
    ceph_assert(_queues[i]);
    _queues[i].reset();
  }
  // 决定接收帧应留在当前线程还是需要软件分流。
  template <typename Func>
  unsigned forward_dst(unsigned src_cpuid, Func&& hashfn) {
    // 先取接收队列，仅在可能分流时才需要计算散列。
    auto& qp = queue_for_cpu(src_cpuid);
    // 未启用软件表时直接返回，传入的散列函数不会执行。
    if (!qp._sw_reta)
      return src_cpuid;

    // 到此处软件表已存在，与断言条件相反，不能假定后续分流可用。
    ceph_assert(!qp._sw_reta);
    // 后续计算意图跳过已用于硬件选队列的散列低位。
    auto hash = hashfn() >> _rss_table_bits;
    auto& reta = *qp._sw_reta;
    // 用剩余散列值选择软件表内的目标线程。
    return reta[hash % reta.size()];
  }
  // 先确定硬件队列，再沿用收包时的线程选择规则。
  unsigned hash2cpu(uint32_t hash) {
    // there is an assumption here that qid == get_id() which will
    // not necessary be true in the future
    return forward_dst(hash2qid(hash), [hash] { return hash; });
  }

  // 接收转换直接查看设备上记录的合并能力。
  hw_features& hw_features_ref() { return _hw_features; }

  // 接收建队时借用驱动默认配置。
  const rte_eth_rxconf* def_rx_conf() const {
    return &_dev_info.default_rxconf;
  }

  // 发送建队时使用已按设备能力筛选卸载项的配置。
  const rte_eth_txconf* def_tx_conf() const {
    return &_dev_info.default_txconf;
  }

  /**
   *  Set the RSS table in the device and store it in the internal vector.
   */
  // 建立本地队列映射并尝试安装入站散列规则。
  void set_rss_table();

  // 建队时取得共享端口号。
  uint8_t port_idx() { return _port_idx; }
  // 指示是否应用八片发送限制的专用检查。
  bool is_i40e_device() const {
    return _is_i40e_device;
  }
  // 指示是否按虚拟网卡的十六片限制合并。
  bool is_vmxnet3_device() const {
    return _is_vmxnet3_device;
  }
};


// 按请求线程数配置共享端口，调用者仍需逐个建立队列。
std::unique_ptr<DPDKDevice> create_dpdk_net_device(
    CephContext *c, unsigned cores, uint8_t port_idx = 0,
    bool use_lro = true, bool enable_fc = true);


/**
 * @return Number of bytes needed for mempool objects of each QP.
 */
// 估算单队列收发池对象分别对齐后合计的字节数。
uint32_t qp_mempool_obj_size();

#endif // CEPH_DPDK_DEV_H
