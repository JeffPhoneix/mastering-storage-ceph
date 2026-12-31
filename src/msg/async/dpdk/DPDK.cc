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

#include <atomic>
#include <vector>
#include <queue>

#include <rte_config.h>
#include <rte_common.h>
#include <rte_eal.h>
#include <rte_pci.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_cycles.h>
#include <rte_memzone.h>

#include "include/page.h"
#include "align.h"
#include "IP.h"
#include "const.h"
#include "dpdk_rte.h"
#include "DPDK.h"
#include "toeplitz.h"

#include "common/Cycles.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "dpdk "


// 将接收池的布局参数地址作为初始化回调的上下文传入。
void* as_cookie(struct rte_pktmbuf_pool_private& p) {
  return &p;
};

/******************* Net device related constatns *****************************/
// 每个硬件收发环默认申请 512 个描述符。
static constexpr uint16_t default_ring_size      = 512;

//
// We need 2 times the ring size of buffers because of the way PMDs
// refill the ring.
//
// 每个接收队列按环容量的两倍准备描述符，便于驱动补环。
static constexpr uint16_t mbufs_per_queue_rx     = 2 * default_ring_size;
// 待归还的段累计到 64 个才触发常规批量回收。
static constexpr uint16_t rx_gc_thresh           = 64;

//
// No need to keep more descriptors in the air than can be sent in a single
// rte_eth_tx_burst() call.
//
// 发送池按每队列两个环的容量分配对象。
static constexpr uint16_t mbufs_per_queue_tx     = 2 * default_ring_size;

// 创建收发内存池时使用的本地缓存对象数。
static constexpr uint16_t mbuf_cache_size        = 512;
//
// Size of the data buffer in the non-inline case.
//
// We may want to change (increase) this value in future, while the
// inline_mbuf_data_size value will unlikely change due to reasons described
// above.
//
// 每个接收数据区提供 4096 字节，另计头部预留空间。
static constexpr size_t mbuf_data_size = 4096;

// 描述符本体和头部预留区都不计入有效负载容量。
static constexpr uint16_t mbuf_overhead          =
                          sizeof(struct rte_mbuf) + RTE_PKTMBUF_HEADROOM;
//
// We'll allocate 2K data buffers for an inline case because this would require
// a single page per mbuf. If we used 4K data buffers here it would require 2
// pages for a single buffer (due to "mbuf_overhead") and this is a much more
// demanding memory constraint.
//
// 每个内联发送段最多复制 2048 字节。
static constexpr size_t inline_mbuf_data_size = 2048;


// (INLINE_MBUF_DATA_SIZE(2K)*32 = 64K = Max TSO/LRO size) + 1 mbuf for headers
// 常规发送链按 32 个数据段加一个头部段限制总段数。
static constexpr uint8_t max_frags = 32 + 1;

//
// Intel's 40G NIC HW limit for a number of fragments in an xmit segment.
//
// See Chapter 8.4.1 "Transmit Packet in System Memory" of the xl710 devices
// spec. for more details.
//
// 检查硬件分段时，重复使用的头部也占用八片预算。
static constexpr uint8_t i40e_max_xmit_segment_frags = 8;

//
// VMWare's virtual NIC limit for a number of fragments in an xmit segment.
//
// see drivers/net/vmxnet3/base/vmxnet3_defs.h VMXNET3_MAX_TXD_PER_PKT
//
// 虚拟网卡的合并判断使用原包片段数。
static constexpr uint8_t vmxnet3_max_xmit_segment_frags = 16;

// 发送池对象大小还包括描述符和头部预留字节。
static constexpr uint16_t inline_mbuf_size = inline_mbuf_data_size + mbuf_overhead;

// 对齐粒度按 512 个系统页计算，单位为字节。
static size_t huge_page_size = 512 * CEPH_PAGE_SIZE;

// 分别估算接收和发送池对象的对齐开销，再以字节求和。
uint32_t qp_mempool_obj_size()
{
  uint32_t mp_size = 0;
  struct rte_mempool_objsz mp_obj_sz = {};

  //
  // We will align each size to huge page size because DPDK allocates
  // physically contiguous memory region for each pool object.
  //

  // Rx
  // 接收侧按描述符开销和池私有区估算，此项未乘队列深度。
  mp_size += align_up(rte_mempool_calc_obj_size(mbuf_overhead, 0, &mp_obj_sz)+
                      sizeof(struct rte_pktmbuf_pool_private),
                      huge_page_size);

  //Tx
  // 清空上一次计算的布局信息，发送侧按含内联数据的对象重算。
  std::memset(&mp_obj_sz, 0, sizeof(mp_obj_sz));
  mp_size += align_up(rte_mempool_calc_obj_size(inline_mbuf_size, 0,
                                                &mp_obj_sz)+
                      sizeof(struct rte_pktmbuf_pool_private),
                      huge_page_size);
  // 返回两个对齐结果之和，不含额外接收数据区的预留量。
  return mp_size;
}

// 收发池名还要拼接队列号和方向，供后续查找复用。
static constexpr const char* pktmbuf_pool_name   = "dpdk_net_pktmbuf_pool";

/*
 * When doing reads from the NIC queues, use this batch size
 */
// 每次非阻塞轮询最多接收 32 个包。
static constexpr uint8_t packet_read_size        = 32;
/******************************************************************************/

// 第一阶段按驱动能力确定收发队列、散列和硬件卸载配置。
int DPDKDevice::init_port_start()
{
  // 先检查配置的端口编号是否落在可用设备计数范围内。
  ceph_assert(_port_idx < rte_eth_dev_count_avail());

  // 读取驱动名、队列上限、散列表规格和默认建队参数。
  rte_eth_dev_info_get(_port_idx, &_dev_info);

  //
  // This is a workaround for a missing handling of a HW limitation in the
  // DPDK i40e driver. This and all related to _is_i40e_device code should be
  // removed once this handling is added.
  //
  // 这两种驱动名都触发后续按发送段检查片数的路径。
  if (std::string("rte_i40evf_pmd") == _dev_info.driver_name ||
      std::string("rte_i40e_pmd") == _dev_info.driver_name) {
    ldout(cct, 1) << __func__ << " Device is an Intel's 40G NIC. Enabling 8 fragments hack!" << dendl;
    _is_i40e_device = true;
  }

  // 虚拟网卡使用另一套按原包片段数判断的限制。
  if (std::string("rte_vmxnet3_pmd") == _dev_info.driver_name) {
    ldout(cct, 1) << __func__ << " Device is a VMWare Virtual NIC. Enabling 16 fragments hack!" << dendl;
    _is_vmxnet3_device = true;
  }

  //
  // Another workaround: this time for a lack of number of RSS bits.
  // ixgbe PF NICs support up to 16 RSS queues.
  // ixgbe VF NICs support up to 4 RSS queues.
  // i40e PF NICs support up to 64 RSS queues.
  // i40e VF NICs support up to 16 RSS queues.
  //
  // 先按驱动可用于分流的队列数下调上限，保留设备报告的更小值。
  if (std::string("rte_ixgbe_pmd") == _dev_info.driver_name) {
    _dev_info.max_rx_queues = std::min(_dev_info.max_rx_queues, (uint16_t)16);
  // 虚拟功能的接收队列上限进一步收窄到四个。
  } else if (std::string("rte_ixgbevf_pmd") == _dev_info.driver_name) {
    _dev_info.max_rx_queues = std::min(_dev_info.max_rx_queues, (uint16_t)4);
  // 该物理功能至多使用六十四个接收队列。
  } else if (std::string("rte_i40e_pmd") == _dev_info.driver_name) {
    _dev_info.max_rx_queues = std::min(_dev_info.max_rx_queues, (uint16_t)64);
  // 对应虚拟功能至多使用十六个接收队列。
  } else if (std::string("rte_i40evf_pmd") == _dev_info.driver_name) {
    _dev_info.max_rx_queues = std::min(_dev_info.max_rx_queues, (uint16_t)16);
  }

  // Hardware offload capabilities
  // https://github.com/DPDK/dpdk/blob/v19.05/lib/librte_ethdev/rte_ethdev.h#L993-L1074
  // We want to support all available offload features
  // TODO: below features are implemented in 17.05, should support new ones
  // 列出本实现打算向端口申请的发送卸载能力。
  const uint64_t tx_offloads_wanted =
    DEV_TX_OFFLOAD_VLAN_INSERT      |
    DEV_TX_OFFLOAD_IPV4_CKSUM       |
    DEV_TX_OFFLOAD_UDP_CKSUM        |
    DEV_TX_OFFLOAD_TCP_CKSUM        |
    DEV_TX_OFFLOAD_SCTP_CKSUM       |
    DEV_TX_OFFLOAD_TCP_TSO          |
    DEV_TX_OFFLOAD_UDP_TSO          |
    DEV_TX_OFFLOAD_OUTER_IPV4_CKSUM |
    DEV_TX_OFFLOAD_QINQ_INSERT      |
    DEV_TX_OFFLOAD_VXLAN_TNL_TSO    |
    DEV_TX_OFFLOAD_GRE_TNL_TSO      |
    DEV_TX_OFFLOAD_IPIP_TNL_TSO     |
    DEV_TX_OFFLOAD_GENEVE_TNL_TSO   |
    DEV_TX_OFFLOAD_MACSEC_INSERT;

  // 只把设备实际支持的交集写入默认发送队列配置。
  _dev_info.default_txconf.offloads =
    _dev_info.tx_offload_capa & tx_offloads_wanted;

  /* for port configuration all features are off by default */
  // 将未显式选择的端口选项留在零初值。
  rte_eth_conf port_conf = { 0 };

  /* setting tx offloads for port */
  // 端口与随后建立的发送队列使用相同的卸载集合。
  port_conf.txmode.offloads = _dev_info.default_txconf.offloads;

  ldout(cct, 5) << __func__ << " Port " << int(_port_idx) << ": max_rx_queues "
                << _dev_info.max_rx_queues << "  max_tx_queues "
                << _dev_info.max_tx_queues << dendl;

  // 每个线程需要成对的收发队列，任一方向的较小上限都会生效。
  _num_queues = std::min({_num_queues, _dev_info.max_rx_queues, _dev_info.max_tx_queues});

  ldout(cct, 5) << __func__ << " Port " << int(_port_idx) << ": using "
                << _num_queues << " queues" << dendl;

  // Set RSS mode: enable RSS if seastar is configured with more than 1 CPU.
  // Even if port has a single queue we still want the RSS feature to be
  // available in order to make HW calculate RSS hash for us.
  // 实际只有多队列分支才选择散列密钥并开启接收分流。
  if (_num_queues > 1) {
    // 按驱动要求的字节数选择对应长度的预置密钥。
    if (_dev_info.hash_key_size == 40) {
      _rss_key = default_rsskey_40bytes;
    // 五十二字节规格使用另一份完整密钥。
    } else if (_dev_info.hash_key_size == 52) {
      _rss_key = default_rsskey_52bytes;
    // 非零且不匹配已知长度时拒绝配置，错误交给设备构造函数。
    } else if (_dev_info.hash_key_size != 0) {
      lderr(cct) << "Port " << int(_port_idx)
	         << ": We support only 40 or 52 bytes RSS hash keys, "
	         << int(_dev_info.hash_key_size) << " bytes key requested"
	         << dendl;
      return -EINVAL;
    } else {
      // 驱动未报告长度时补用四十字节并同步记录长度。
      _rss_key = default_rsskey_40bytes;
      _dev_info.hash_key_size = 40;
    }

    // 多队列端口启用接收侧散列，先采用驱动支持的流类型集合。
    port_conf.rxmode.mq_mode = ETH_MQ_RX_RSS;
    /* enable all supported rss offloads */
    port_conf.rx_adv_conf.rss_conf.rss_hf = _dev_info.flow_type_rss_offloads;
    // 有效长度与密钥存储一起传给驱动，存储由设备持有。
    if (_dev_info.hash_key_size) {
      port_conf.rx_adv_conf.rss_conf.rss_key = const_cast<uint8_t *>(_rss_key.data());
      port_conf.rx_adv_conf.rss_conf.rss_key_len = _dev_info.hash_key_size;
    }
  } else {
    // 单队列明确关闭多队列分流。
    port_conf.rxmode.mq_mode = ETH_MQ_RX_NONE;
  }

  // 为软件预测硬件选队列结果准备查找表。
  if (_num_queues > 1) {
    // 驱动给出表长时优先采用该规格。
    if (_dev_info.reta_size) {
      // RETA size should be a power of 2
      // 后续用表长减一作位掩码，要求长度为二的幂。
      ceph_assert((_dev_info.reta_size & (_dev_info.reta_size - 1)) == 0);

      // Set the RSS table to the correct size
      // 保存表空间及其索引占用的散列低位数。
      _redir_table.resize(_dev_info.reta_size);
      _rss_table_bits = std::lround(std::log2(_dev_info.reta_size));
      ldout(cct, 5) << __func__ << " Port " << int(_port_idx)
                    << ": RSS table size is " << _dev_info.reta_size << dendl;
    } else {
      // FIXME: same with sw_reta
      // 未报告表长时使用 128 个槽，索引占七位。
      _redir_table.resize(128);
      _rss_table_bits = std::lround(std::log2(128));
    }
  } else {
    // 单队列查表固定得到队列零。
    _redir_table.push_back(0);
  }

  // Set Rx VLAN stripping
  // 支持剥离标签时由驱动去掉帧内标签，接收路径再提取元数据。
  if (_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_VLAN_STRIP) {
    port_conf.rxmode.offloads |= DEV_RX_OFFLOAD_VLAN_STRIP;
  }

// 接收合并还受编译条件、配置开关和驱动能力共同约束。
#ifdef RTE_ETHDEV_HAS_LRO_SUPPORT
  // Enable LRO
  if (_use_lro && (_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_TCP_LRO)) {
    ldout(cct, 1) << __func__ << " LRO is on" << dendl;
    port_conf.rxmode.offloads |= DEV_RX_OFFLOAD_TCP_LRO;
    _hw_features.rx_lro = true;
  } else
#endif
    ldout(cct, 1) << __func__ << " LRO is off" << dendl;

  // Check that all CSUM features are either all set all together or not set
  // all together. If this assumption breaks we need to rework the below logic
  // by splitting the csum offload feature bit into separate bits for IPv4,
  // TCP.
  // 上层用同一标志跳过两层校验，设备必须同时支持或同时不支持。
  ceph_assert(((_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_IPV4_CKSUM) &&
          (_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_TCP_CKSUM)) ||
         (!(_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_IPV4_CKSUM) &&
          !(_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_TCP_CKSUM)));

  // Set Rx checksum checking
  // 两项接收校验都可卸载时才让协议栈依赖硬件结果。
  if ((_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_IPV4_CKSUM) &&
      (_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_TCP_CKSUM)) {
    ldout(cct, 1) << __func__ << " RX checksum offload supported" << dendl;
    // 同时更新驱动配置和上层可见的能力标志。
    port_conf.rxmode.offloads |= DEV_RX_OFFLOAD_CHECKSUM;
    _hw_features.rx_csum_offload = 1;
  }

  // 发送侧单独记录能否由网卡计算 IPv4 头校验和。
  if ((_dev_info.tx_offload_capa & DEV_TX_OFFLOAD_IPV4_CKSUM)) {
    ldout(cct, 1) << __func__ << " TX ip checksum offload supported" << dendl;
    _hw_features.tx_csum_ip_offload = 1;
  }

  // TSO is supported starting from DPDK v1.8
  // TSO is abnormal in some DPDK versions (eg.dpdk-20.11-3.e18.aarch64), try
  // disable TSO by ms_dpdk_enable_tso=false
  // 只有硬件支持且配置允许时才向协议栈公布 TCP 分段能力。
  if ((_dev_info.tx_offload_capa & DEV_TX_OFFLOAD_TCP_TSO) &&
       cct->_conf.get_val<bool>("ms_dpdk_enable_tso")) {
    ldout(cct, 1) << __func__ << " TSO is supported" << dendl;
    _hw_features.tx_tso = 1;
  }

  // Check that Tx TCP CSUM features are either all set all together
  // or not set all together. If this assumption breaks we need to rework the
  // below logic by splitting the csum offload feature bit into separate bits
  // for TCP.
  // 这里对同一能力位取正反再相或，实际不会限制配置。
  ceph_assert((_dev_info.tx_offload_capa & DEV_TX_OFFLOAD_TCP_CKSUM) ||
          !(_dev_info.tx_offload_capa & DEV_TX_OFFLOAD_TCP_CKSUM));

  // 以 TCP 校验能力决定是否向上层公布传输层校验卸载。
  if (_dev_info.tx_offload_capa & DEV_TX_OFFLOAD_TCP_CKSUM) {
    ldout(cct, 1) << __func__ << " TX TCP checksum offload supported" << dendl;
    _hw_features.tx_csum_l4_offload = 1;
  }

  int retval;

  ldout(cct, 1) << __func__ << " Port " << int(_port_idx) << " init ... " << dendl;

  /*
   * Standard DPDK port initialisation - config port, then set up
   * rx and tx rings.
   */
  // 先为端口申请等量的收发队列，具体环由各线程随后建立。
  if ((retval = rte_eth_dev_configure(_port_idx, _num_queues, _num_queues,
                                      &port_conf)) != 0) {
    lderr(cct) << __func__ << " failed to configure port " << (int)_port_idx
               << " rx/tx queues " << _num_queues << " error " << cpp_strerror(retval) << dendl;
    // 配置失败时保留驱动的原始返回值。
    return retval;
  }

  //rte_eth_promiscuous_enable(port_num);
  ldout(cct, 1) << __func__ << " done." << dendl;

  // 到此仅完成配置，还需建队和启动端口。
  return 0;
}

// 在保留端口其他流控参数的前提下调整收发暂停模式。
void DPDKDevice::set_hw_flow_control()
{
  // Read the port's current/default flow control settings
  struct rte_eth_fc_conf fc_conf;
  // 先读当前配置，以便只覆盖模式字段。
  auto ret = rte_eth_dev_flow_ctrl_get(_port_idx, &fc_conf);

  // 驱动不支持读取时跳过修改，端口仍可继续启动。
  if (ret == -ENOTSUP) {
    ldout(cct, 1) << __func__ << " port " << int(_port_idx)
                  << ": not support to get hardware flow control settings: " << ret << dendl;
    goto not_supported;
  }

  // 其他读取错误直接终止，避免使用无效配置写回。
  if (ret < 0) {
    lderr(cct) << __func__ << " port " << int(_port_idx)
               << ": failed to get hardware flow control settings: " << ret << dendl;
    ceph_abort();
  }

  // 启用时选择双向流控，关闭时禁用两个方向。
  if (_enable_fc) {
    fc_conf.mode = RTE_FC_FULL;
  } else {
    fc_conf.mode = RTE_FC_NONE;
  }

  // 把修改后的整份配置写回同一端口。
  ret = rte_eth_dev_flow_ctrl_set(_port_idx, &fc_conf);
  // 写入不受支持时也允许继续，不再尝试其他模式。
  if (ret == -ENOTSUP) {
    ldout(cct, 1) << __func__ << " port " << int(_port_idx)
                  << ": not support to set hardware flow control settings: " << ret << dendl;
    goto not_supported;
  }

  // 其余写入错误按致命初始化失败处理。
  if (ret < 0) {
    lderr(cct) << __func__ << " port " << int(_port_idx)
               << ": failed to set hardware flow control settings: " << ret << dendl;
    ceph_abort();
  }

  ldout(cct, 1) << __func__ << " port " << int(_port_idx) << ":  HW FC " << _enable_fc << dendl;
  return;

not_supported:
  ldout(cct, 1) << __func__ << " port " << int(_port_idx) << ": changing HW FC settings is not supported" << dendl;
}

class XstatSocketHook : public AdminSocketHook {
  DPDKDevice *dev;
 public:
  explicit XstatSocketHook(DPDKDevice *dev) : dev(dev) {}
  int call(std::string_view prefix, const cmdmap_t& cmdmap,
           Formatter *f,
           std::ostream& ss,
           bufferlist& out) override {
    if (prefix == "show_pmd_stats") {
      dev->nic_stats_dump(f);
    } else if (prefix == "show_pmd_xstats") {
      dev->nic_xstats_dump(f);
    }
    return 0;
  }
};

// 全部线程完成建队后，由零号线程执行端口启动和链路检查。
int DPDKDevice::init_port_fini()
{
  // Changing FC requires HW reset, so set it before the port is initialized.
  // 流控变更可能触发硬件复位，因此在启动前完成。
  set_hw_flow_control();

  // 驱动未能启动端口时返回失败，调用方不会发布完成阶段。
  if (rte_eth_dev_start(_port_idx) != 0) {
    lderr(cct) << __func__ << " can't start port " << _port_idx << dendl;
    return -1;
  }

  // 多队列才需填充重定向表并尝试安装入站流规则。
  if (_num_queues > 1)
    set_rss_table();

  // Wait for a link
  // 链路检查超时也按启动失败返回，已启动的端口未在此分支回滚。
  if (check_port_link_status() < 0) {
    lderr(cct) << __func__ << " port link up failed " << _port_idx << dendl;
    return -1;
  }

  ldout(cct, 5) << __func__ << " created DPDK device" << dendl;
  AdminSocket *admin_socket = cct->get_admin_socket();
  dfx_hook = std::make_unique<XstatSocketHook>(this);
  int r = admin_socket->register_command("show_pmd_stats", dfx_hook.get(),
                                         "show pmd stats statistics");
  ceph_assert(r == 0);
  r = admin_socket->register_command("show_pmd_xstats", dfx_hook.get(),
                                   "show pmd xstats statistics");
  ceph_assert(r == 0);
  return 0;
}

// 填充本地散列映射并尝试让驱动按同一组队列接收入站流。
void DPDKDevice::set_rss_table()
{
  struct rte_flow_attr attr;
  struct rte_flow_item pattern[1];
  struct rte_flow_action action[2];
  struct rte_flow_action_rss rss_conf;

  /*
   * set the rule attribute.
   * in this case only ingress packets will be checked.
   */
  // 清空属性后只选入站方向，避免规则作用到发送路径。
  memset(&attr, 0, sizeof(struct rte_flow_attr));
  attr.ingress = 1;

  /* the final level must be always type end */
  // 匹配模式只有结束项，不再限定具体地址和端口。
  pattern[0].type = RTE_FLOW_ITEM_TYPE_END;

  /*
   * create the action sequence.
   * one action only,  set rss hash func to toeplitz.
   */
  uint16_t i = 0;
  // 用循环队列号填满本地表，散列低位可据此映射到队列。
  for (auto& r : _redir_table) {
    r = i++ % _num_queues;
  }
  // 选择与软件计算相同的散列算法，指定 IPv4 分片和非分片 TCP 流。
  rss_conf.func = RTE_ETH_HASH_FUNCTION_TOEPLITZ;
  rss_conf.types = ETH_RSS_FRAG_IPV4 | ETH_RSS_NONFRAG_IPV4_TCP;
  // 动作中的队列数使用实际队列数，队列列表从本地表首项开始。
  rss_conf.queue_num = _num_queues;
  rss_conf.queue = const_cast<uint16_t *>(_redir_table.data());
  // 复用端口初始化选定的密钥与字节长度。
  rss_conf.key_len = _dev_info.hash_key_size;
  rss_conf.key = const_cast<uint8_t *>(_rss_key.data());
  rss_conf.level = 0;
  // 将散列动作和终止项组成驱动要求的动作序列。
  action[0].type = RTE_FLOW_ACTION_TYPE_RSS;
  action[0].conf = &rss_conf;
  action[1].type = RTE_FLOW_ACTION_TYPE_END;

  // 先验证规则，验证失败只记录不支持，不阻止后续链路检查。
  if (rte_flow_validate(_port_idx, &attr, pattern, action, nullptr) == 0)
    // 保存创建结果供析构使用，这里没有把空句柄作为启动错误。
    _flow = rte_flow_create(_port_idx, &attr, pattern, action, nullptr);
  else
    ldout(cct, 0) << __func__ << " Port " << _port_idx
                  << ": flow rss func configuration is unsupported"
                  << dendl;
}

// 按目标工作线程集合决定是否需要代理发包和软件重定向。
void DPDKQueuePair::configure_proxies(const std::map<unsigned, float>& cpu_weights) {
  // 至少要有一个目标，才能决定是否只需本地处理。
  ceph_assert(!cpu_weights.empty());
  // 只有当前队列自身时直接退出，后续收包无需调用散列函数。
  if (cpu_weights.size() == 1 && cpu_weights.begin()->first == _qid) {
    // special case queue sending to self only, to avoid requiring a hash value
    return;
  }
  // 代理模式额外提供一个取包入口，参与常规发送轮询。
  register_packet_provider([this] {
    std::optional<Packet> p;
    // 每次至多移动队首一个包，空队列返回空值。
    if (!_proxy_packetq.empty()) {
      p = std::move(_proxy_packetq.front());
      _proxy_packetq.pop_front();
    }
    return p;
  });
  // 根据同一组权重生成收包侧的目标表。
  build_sw_reta(cpu_weights);
}

// 将线程的累计权重映射到连续的 128 个软件表槽。
void DPDKQueuePair::build_sw_reta(const std::map<unsigned, float>& cpu_weights) {
  float total_weight = 0;
  // 先求分母，后续计算依赖总权重非零。
  for (auto&& x : cpu_weights) {
    total_weight += x.second;
  }
  float accum = 0;
  // 下标始终指向下一个尚未分配的槽。
  unsigned idx = 0;
  std::array<uint8_t, 128> reta;
  // 按映射的键顺序逐个计算目标线程的结束边界。
  for (auto&& entry : cpu_weights) {
    auto cpu = entry.first;
    auto weight = entry.second;
    // 累计比例决定边界，避免分别舍入各线程份额。
    accum += weight;
    // 以槽中心是否落在累计范围内决定是否继续填入当前线程号。
    while (idx < (accum / total_weight * reta.size() - 0.5)) {
      reta[idx++] = cpu;
    }
  }
  // 整表填完后才把可选表设为有效。
  _sw_reta = reta;
}


// 为本队列准备接收描述符池、替换数据区和硬件接收环。
bool DPDKQueuePair::init_rx_mbuf_pool()
{
  // 队列号和接收后缀共同决定要查找的池名。
  std::string name = std::string(pktmbuf_pool_name) + std::to_string(_qid) + "_rx";

  // reserve the memory for Rx buffers containers
  // 分别预留待补链首和已补单段的存储空间。
  _rx_free_pkts.reserve(mbufs_per_queue_rx);
  _rx_free_bufs.reserve(mbufs_per_queue_rx);

  // 先查找同名池，命中时跳过下面的额外数据区分配和建环步骤。
  _pktmbuf_pool_rx = rte_mempool_lookup(name.c_str());
  // 只有首次创建池才执行完整的接收资源初始化。
  if (!_pktmbuf_pool_rx) {
    ldout(cct, 1) << __func__ << " Creating Rx mbuf pool '" << name.c_str()
                  << "' [" << mbufs_per_queue_rx << " mbufs] ..."<< dendl;

    //
    // Don't pass single-producer/single-consumer flags to mbuf create as it
    // seems faster to use a cache instead.
    //
    struct rte_pktmbuf_pool_private roomsz = {};
    // 每个接收对象的数据空间还要包含驱动预留头部。
    roomsz.mbuf_data_room_size = mbuf_data_size + RTE_PKTMBUF_HEADROOM;
    // 在当前逻辑核所在节点创建池并指定池级和对象级初始化函数。
    _pktmbuf_pool_rx = rte_mempool_create(
        name.c_str(),
        mbufs_per_queue_rx, mbuf_overhead + mbuf_data_size,
        mbuf_cache_size,
        sizeof(struct rte_pktmbuf_pool_private),
        rte_pktmbuf_pool_init, as_cookie(roomsz),
        rte_pktmbuf_init, nullptr,
        rte_socket_id(), 0);
    // 创建失败返回假，由队列构造函数终止初始化。
    if (!_pktmbuf_pool_rx) {
      lderr(cct) << __func__ << " Failed to create mempool for rx" << dendl;
      return false;
    }

    //
    // allocate more data buffer
    // 每核配置总数减去池内已有段数，差额用作替换区数量。
    int bufs_count =  cct->_conf->ms_dpdk_rx_buffer_count_per_core - mbufs_per_queue_rx;
    // 大页大小只作为分配提示，数据区另按单块大小对齐。
    int mz_flags = RTE_MEMZONE_1GB|RTE_MEMZONE_SIZE_HINT_ONLY;
    std::string mz_name = "rx_buffer_data" + std::to_string(_qid);
    // 在接收池所在节点一次预留全部额外数据区。
    const struct rte_memzone *mz = rte_memzone_reserve_aligned(mz_name.c_str(),
          mbuf_data_size*bufs_count, _pktmbuf_pool_rx->socket_id, mz_flags, mbuf_data_size);
    // 预留失败直接触发断言，无法进入逐块切分。
    ceph_assert(mz);
    void* m = mz->addr;
    // 按每块 4096 字节切分连续区域，把各块首地址放入空闲集合。
    for (int i = 0; i < bufs_count; i++) {
      ceph_assert(m);
      _alloc_bufs.push_back(m);
      m += mbuf_data_size;
    }

    // 使用端口所在节点和默认接收参数，将硬件环绑定到该池。
    if (rte_eth_rx_queue_setup(_dev_port_idx, _qid, default_ring_size,
                               rte_eth_dev_socket_id(_dev_port_idx),
                               _dev->def_rx_conf(), _pktmbuf_pool_rx) < 0) {
      lderr(cct) << __func__ << " cannot initialize rx queue" << dendl;
      // 建环失败即使池已创建也返回失败。
      return false;
    }
  }

  // 复用分支只依据是否取得池指针返回结果。
  return _pktmbuf_pool_rx != nullptr;
}

// 每次立即读取链路状态，持续未就绪时最多休眠九十次。
int DPDKDevice::check_port_link_status()
{
  int count = 0;

  ldout(cct, 20) << __func__ << dendl;
  // 延迟参数单位为微秒，每次等待一百毫秒。
  const int sleep_time = 100 * 1000;
  const int max_check_time = 90;  /* 9s (90 * 100ms) in total */
  // 每次重查都使用新的链路状态快照。
  while (true) {
    struct rte_eth_link link;
    memset(&link, 0, sizeof(link));
    // 非阻塞读取后由外层循环控制等待间隔。
    rte_eth_link_get_nowait(_port_idx, &link);

    if (true) {
      // 一旦观察到链路已通就结束等待。
      if (link.link_status) {
        ldout(cct, 5) << __func__ << " done port "
                      << static_cast<unsigned>(_port_idx)
                      << " link Up - speed " << link.link_speed
                      << " Mbps - "
                      << ((link.link_duplex == ETH_LINK_FULL_DUPLEX) ? ("full-duplex") : ("half-duplex\n"))
                      << dendl;
        break;
      // 前九十次未就绪时递增次数，再休眠后重查。
      } else if (count++ < max_check_time) {
        ldout(cct, 20) << __func__ << " not ready, continue to wait." << dendl;
        usleep(sleep_time);
      } else {
        lderr(cct) << __func__ << " done port " << _port_idx << " link down" << dendl;
        // 最后一次检查仍未就绪，通知端口启动方失败。
        return -1;
      }
    }
  }
  return 0;
}

class C_handle_dev_stats : public EventCallback {
  DPDKQueuePair *_qp;
 public:
  C_handle_dev_stats(DPDKQueuePair *qp): _qp(qp) { }
  void do_request(uint64_t id) {
    _qp->handle_stats();
  }
};

// 为当前工作线程建立发送工厂和轮询器，并准备接收资源。
DPDKQueuePair::DPDKQueuePair(CephContext *c, EventCenter *cen, DPDKDevice* dev, uint8_t qid)
  : cct(c), _dev(dev), _dev_port_idx(dev->port_idx()), center(cen), _qid(qid),
    // 发送和回收轮询随队列构造，实际收包轮询要等接口订阅。
    _tx_poller(this), _rx_gc_poller(this), _tx_buf_factory(c, dev, qid),
    _tx_gc_poller(this)
{
  // 接收池或接收环准备失败时不允许发布该队列。
  if (!init_rx_mbuf_pool()) {
    lderr(cct) << __func__ << " cannot initialize mbuf pools" << dendl;
    ceph_abort();
  }

  // 私有字段必须放得进预留头部，不能覆盖内联负载。
  static_assert(offsetof(tx_buf, private_end) -
                offsetof(tx_buf, private_start) <= RTE_PKTMBUF_HEADROOM,
                "RTE_PKTMBUF_HEADROOM is less than DPDKQueuePair::tx_buf size! "
                "Increase the headroom size in the DPDK configuration");
  // 包装对象和驱动描述符起点必须一致，才能相互转换指针。
  static_assert(offsetof(tx_buf, _mbuf) == 0,
                "There is a pad at the beginning of the tx_buf before _mbuf "
                "field!");
  // 整包复制路径按二的幂向上对齐以计算需要的段数。
  static_assert((inline_mbuf_data_size & (inline_mbuf_data_size - 1)) == 0,
                "inline_mbuf_data_size has to be a power of two!");

  std::string name(std::string("queue") + std::to_string(qid));
  PerfCountersBuilder plb(cct, name, l_dpdk_qp_first, l_dpdk_qp_last);

  plb.add_u64_counter(l_dpdk_qp_rx_packets, "dpdk_receive_packets", "DPDK received packets");
  plb.add_u64_counter(l_dpdk_qp_tx_packets, "dpdk_send_packets", "DPDK sendd packets");
  plb.add_u64_counter(l_dpdk_qp_rx_bad_checksum_errors, "dpdk_receive_bad_checksum_errors", "DPDK received bad checksum packets");
  plb.add_u64_counter(l_dpdk_qp_rx_no_memory_errors, "dpdk_receive_no_memory_errors", "DPDK received no memory packets");
  plb.add_u64_counter(l_dpdk_qp_rx_bytes, "dpdk_receive_bytes", "DPDK received bytes", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_dpdk_qp_tx_bytes, "dpdk_send_bytes", "DPDK sendd bytes", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_dpdk_qp_rx_last_bunch, "dpdk_receive_last_bunch", "DPDK last received bunch");
  plb.add_u64_counter(l_dpdk_qp_tx_last_bunch, "dpdk_send_last_bunch", "DPDK last send bunch");
  plb.add_u64_counter(l_dpdk_qp_rx_fragments, "dpdk_receive_fragments", "DPDK received total fragments");
  plb.add_u64_counter(l_dpdk_qp_tx_fragments, "dpdk_send_fragments", "DPDK sendd total fragments");
  plb.add_u64_counter(l_dpdk_qp_rx_copy_ops, "dpdk_receive_copy_ops", "DPDK received copy operations");
  plb.add_u64_counter(l_dpdk_qp_tx_copy_ops, "dpdk_send_copy_ops", "DPDK sendd copy operations");
  plb.add_u64_counter(l_dpdk_qp_rx_copy_bytes, "dpdk_receive_copy_bytes", "DPDK received copy bytes", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_dpdk_qp_tx_copy_bytes, "dpdk_send_copy_bytes", "DPDK send copy bytes", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_dpdk_qp_rx_linearize_ops, "dpdk_receive_linearize_ops", "DPDK received linearize operations");
  plb.add_u64_counter(l_dpdk_qp_tx_linearize_ops, "dpdk_send_linearize_ops", "DPDK send linearize operations");
  plb.add_u64_counter(l_dpdk_qp_tx_queue_length, "dpdk_send_queue_length", "DPDK send queue length");

  perf_logger = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perf_logger);

  if (!_qid)
    device_stat_time_fd = center->create_time_event(1000*1000, new C_handle_dev_stats(this));
}

void DPDKDevice::nic_stats_dump(Formatter *f)
{
  static uint64_t prev_pkts_rx[RTE_MAX_ETHPORTS];
  static uint64_t prev_pkts_tx[RTE_MAX_ETHPORTS];
  static uint64_t prev_cycles[RTE_MAX_ETHPORTS];
  size_t tx_fragments = 0;
  size_t rx_fragments = 0;
  size_t tx_free_cnt = 0;
  size_t rx_free_cnt = 0;

  for (auto &qp: _queues) {
    tx_fragments += qp->perf_logger->get(l_dpdk_qp_tx_fragments);
    rx_fragments += qp->perf_logger->get(l_dpdk_qp_rx_fragments);
    tx_free_cnt += qp->_tx_buf_factory.ring_size();
    rx_free_cnt += rte_mempool_avail_count(qp->_pktmbuf_pool_rx);
  }
  struct rte_eth_stats stats;
  rte_eth_stats_get(_port_idx, &stats);
  f->open_object_section("RX");
  f->dump_unsigned("in_packets", stats.ipackets);
  f->dump_unsigned("recv_packets", rx_fragments);
  f->dump_unsigned("in_bytes", stats.ibytes);
  f->dump_unsigned("missed", stats.imissed);
  f->dump_unsigned("errors", stats.ierrors);
  f->close_section();

  f->open_object_section("TX");
  f->dump_unsigned("out_packets", stats.opackets);
  f->dump_unsigned("send_packets", tx_fragments);
  f->dump_unsigned("out_bytes", stats.obytes);
  f->dump_unsigned("errors", stats.oerrors);
  f->close_section();

  f->open_object_section("stats");
  f->dump_unsigned("RX_nombuf", stats.rx_nombuf);
  f->dump_unsigned("RX_avail_mbufs", rx_free_cnt);
  f->dump_unsigned("TX_avail_mbufs", tx_free_cnt);

  uint64_t diff_cycles = prev_cycles[_port_idx];
  prev_cycles[_port_idx] = rte_rdtsc();
  if (diff_cycles > 0) {
    diff_cycles = prev_cycles[_port_idx] - diff_cycles;
  }

  uint64_t diff_pkts_rx = (stats.ipackets > prev_pkts_rx[_port_idx]) ?
	         (stats.ipackets - prev_pkts_rx[_port_idx]) : 0;
  uint64_t diff_pkts_tx = (stats.opackets > prev_pkts_tx[_port_idx]) ?
	         (stats.opackets - prev_pkts_tx[_port_idx]) : 0;
  prev_pkts_rx[_port_idx] = stats.ipackets;
  prev_pkts_tx[_port_idx] = stats.opackets;
  uint64_t mpps_rx = diff_cycles > 0 ? diff_pkts_rx * rte_get_tsc_hz() / diff_cycles : 0;
  uint64_t mpps_tx = diff_cycles > 0 ? diff_pkts_tx * rte_get_tsc_hz() / diff_cycles : 0;
  f->dump_unsigned("Rx_pps", mpps_rx);
  f->dump_unsigned("Tx_pps", mpps_tx);
  f->close_section();
}

void DPDKDevice::nic_xstats_dump(Formatter *f)
{
  // Get count
  int cnt_xstats = rte_eth_xstats_get_names(_port_idx, NULL, 0);
  if (cnt_xstats < 0) {
    ldout(cct, 1) << "Error: Cannot get count of xstats" << dendl;
    return;
  }
 
  // Get id-name lookup table
  std::vector<struct rte_eth_xstat_name> xstats_names(cnt_xstats);
  if (cnt_xstats != rte_eth_xstats_get_names(_port_idx, xstats_names.data(), cnt_xstats)) {
    ldout(cct, 1) << "Error: Cannot get xstats lookup" << dendl;
    return;
  }

  // Get stats themselves
  std::vector<struct rte_eth_xstat> xstats(cnt_xstats);
  if (cnt_xstats != rte_eth_xstats_get(_port_idx, xstats.data(), cnt_xstats)) {
    ldout(cct, 1) << "Error: Unable to get xstats" << dendl;
    return;
  }
  f->open_object_section("xstats");
  for (int i = 0; i < cnt_xstats; i++){
    f->dump_unsigned(xstats_names[i].name, xstats[i].value);
  }
  f->close_section();
}

void DPDKQueuePair::handle_stats()
{
  ldout(cct, 20) << __func__ << " started." << dendl;
  rte_eth_stats rte_stats = {};
  int rc = rte_eth_stats_get(_dev_port_idx, &rte_stats);

  if (rc) {
    ldout(cct, 0) << __func__ << " failed to get port statistics: " << cpp_strerror(rc) << dendl;
    return ;
  }

#if RTE_VERSION < RTE_VERSION_NUM(16,7,0,0)
  _dev->perf_logger->set(l_dpdk_dev_rx_mcast, rte_stats.imcasts);
  _dev->perf_logger->set(l_dpdk_dev_rx_badcrc_errors, rte_stats.ibadcrc);
#endif
  _dev->perf_logger->set(l_dpdk_dev_rx_dropped_errors, rte_stats.imissed);
  _dev->perf_logger->set(l_dpdk_dev_rx_nombuf_errors, rte_stats.rx_nombuf);

  _dev->perf_logger->set(l_dpdk_dev_rx_total_errors, rte_stats.ierrors);
  _dev->perf_logger->set(l_dpdk_dev_tx_total_errors, rte_stats.oerrors);
  device_stat_time_fd = center->create_time_event(1000*1000, new C_handle_dev_stats(this));
}

// 先按水位补充待发队列，再尝试向驱动提交当前批次。
bool DPDKQueuePair::poll_tx() {
  bool nonloopback = !cct->_conf->ms_dpdk_debug_allow_loopback;
#ifdef CEPH_PERF_DEV
  uint64_t start = Cycles::rdtsc();
#endif
  uint32_t total_work = 0;
  // 待发不足十六包时才向上层取新包，否则优先消化积压。
  if (_tx_packetq.size() < 16) {
    // refill send queue from upper layers
    uint32_t work;
    // 每轮遍历所有发包来源，整轮无包就停止补充。
    do {
      work = 0;
      // 各来源每次至多交出一个包，避免只从第一个来源连续取包。
      for (auto&& pr : _pkt_providers) {
        // 此处调用接口注册的取包函数，返回的包已经带以太网头。
        auto p = pr();
        // 只有实际取到包才计入本轮工作量。
        if (p) {
          work++;
          // 常规路径把包所有权移入本队列，等待批量转换。
          if (likely(nonloopback)) {
            // ldout(cct, 0) << __func__ << " len: " << p->len() << " frags: " << p->nr_frags() << dendl;
            _tx_packetq.push_back(std::move(*p));
          } else {
            auto th = p->get_header<eth_hdr>(0);
            if (th->dst_mac == th->src_mac) {
              _dev->l2receive(_qid, std::move(*p));
            } else {
              _tx_packetq.push_back(std::move(*p));
            }
          }
          // 达到 128 包时立即结束本轮遍历，避免继续扩充批次。
          if (_tx_packetq.size() == 128) {
            break;
          }
        }
      }
      // 累计取包量供轮次边界判断，单轮内可能跨过总量阈值。
      total_work += work;
    // 仅在本轮有进展、累计不足 256 且队列未满时继续取包。
    } while (work && total_work < 256 && _tx_packetq.size() < 128);
  }
  // 即使本轮没有新包，也要重试之前未提交的后缀。
  if (!_tx_packetq.empty()) {
    // 批量发送只移除被驱动接受的前缀。
    uint64_t c = send(_tx_packetq);
    perf_logger->inc(l_dpdk_qp_tx_packets, c);
    perf_logger->set(l_dpdk_qp_tx_last_bunch, c);
#ifdef CEPH_PERF_DEV
    tx_count += total_work;
    tx_cycles += Cycles::rdtsc() - start;
#endif
    // 尝试过提交就返回真，即使驱动本次接受了零包。
    return true;
  }

  // 待发队列为空时无需调用驱动。
  return false;
}

// 将硬件合并的多段接收链包装成共享原数据的分片包。
inline std::optional<Packet> DPDKQueuePair::from_mbuf_lro(rte_mbuf* m)
{
  // 清空上一个包的临时视图和地址集合。
  _frags.clear();
  _bufs.clear();

  // 沿描述符链接逐段取出数据起点，保留原始顺序。
  for (; m != nullptr; m = m->next) {
    char* data = rte_pktmbuf_mtod(m, char*);

    // 片段使用本段有效字节数，回收清单另存数据地址。
    _frags.emplace_back(fragment{data, rte_pktmbuf_data_len(m)});
    _bufs.push_back(data);
  }

  // 地址集合移交给删除器，后续收包可复用临时容器。
  auto del = std::bind(
          [this](std::vector<char*> &bufs) {
            // 最后一个共享引用释放时逐块归还数据区，要求队列仍然存活。
            for (auto&& b : bufs) { _alloc_bufs.push_back(b); }
          }, std::move(_bufs));
  // 用片段视图构包并绑定统一的归还动作。
  return Packet(
      _frags.begin(), _frags.end(), make_deleter(std::move(del)));
}

// 将描述符排入待补队列，数据区则交给上层包独立持有。
inline std::optional<Packet> DPDKQueuePair::from_mbuf(rte_mbuf* m)
{
  // 每条链只保存一个头指针，回收阈值却按整条链的段数累计。
  _rx_free_pkts.push_back(m);
  _num_rx_free_segs += m->nb_segs;

  // 未开启合并时按单段处理，开启后连续包仍走相同快路径。
  if (!_dev->hw_features_ref().rx_lro || rte_pktmbuf_is_contiguous(m)) {
    // 从描述符偏移后的有效数据起点建立视图。
    char* data = rte_pktmbuf_mtod(m, char*);

    // 把单段长度和地址交给包，释放时才将数据地址放回空闲集合。
    return Packet(fragment{data, rte_pktmbuf_data_len(m)},
                  make_deleter([this, data] { _alloc_bufs.push_back(data); }));
  } else {
    // 非连续的合并包必须逐段保留地址和长度。
    return from_mbuf_lro(m);
  }
}

// 为一条接收链逐段换入空闲数据区，允许仅完成前缀。
inline bool DPDKQueuePair::refill_one_cluster(rte_mbuf* head)
{
  // 每轮处理一个描述符，已补好的段单独记入归池列表。
  for (; head != nullptr; head = head->next) {
    // 空闲数据耗尽时不能让驱动重新覆盖上层仍持有的内存。
    if (!refill_rx_mbuf(head, mbuf_data_size, _alloc_bufs)) {
      //
      // If we failed to allocate a new buffer - push the rest of the
      // cluster back to the free_packets list for a later retry.
      //
      // 从当前失败段起保留尾链，下轮无需重复处理已补前缀。
      _rx_free_pkts.push_back(head);
      return false;
    }
    // 仅将换好数据区的段加入本轮批量归还集合。
    _rx_free_bufs.push_back(head);
  }

  // 遍历到链尾才表示整条链已补齐。
  return true;
}

// 将换好数据区的接收描述符批量归池，并保留未补齐的链。
bool DPDKQueuePair::rx_gc(bool force)
{
  // 常规回收按待补段数触发，析构时可强制尝试小批次。
  if (_num_rx_free_segs >= rx_gc_thresh || force) {
    ldout(cct, 10) << __func__ << " free segs " << _num_rx_free_segs
                   << " thresh " << rx_gc_thresh
                   << " free pkts " << _rx_free_pkts.size()
                   << dendl;

    // 从末尾逐条取链，直到待补集合为空或替换区用尽。
    while (!_rx_free_pkts.empty()) {
      //
      // Use back() + pop_back() semantics to avoid an extra
      // _rx_free_pkts.clear() at the end of the function - clear() has a
      // linear complexity.
      //
      // 先移除旧链首，失败路径会重新放回尚未处理的尾链。
      auto m = _rx_free_pkts.back();
      _rx_free_pkts.pop_back();

      // 缺少替换数据时停止取下一条链，已完成部分仍可归池。
      if (!refill_one_cluster(m)) {
        ldout(cct, 1) << __func__ << " get new mbuf failed " << dendl;
        break;
      }
    }
    // 逐段执行归池前的引用和链接处理，随后统一提交。
    for (auto&& m : _rx_free_bufs) {
      rte_pktmbuf_prefree_seg(m);
    }

    // 只归还成功补齐的段，避免将仍被上层引用的数据区交给驱动。
    if (_rx_free_bufs.size()) {
      // 批量放回本队列接收池，供驱动下次补环使用。
      rte_mempool_put_bulk(_pktmbuf_pool_rx,
                           (void **)_rx_free_bufs.data(),
                           _rx_free_bufs.size());

      // TODO: ceph_assert() in a fast path! Remove me ASAP!
      // 归还的段数不能超过尚未回收的总数。
      ceph_assert(_num_rx_free_segs >= _rx_free_bufs.size());

      // 只扣除实际归还的段数，未补尾链仍计入积压。
      _num_rx_free_segs -= _rx_free_bufs.size();
      _rx_free_bufs.clear();

      // TODO: ceph_assert() in a fast path! Remove me ASAP!
      // 检查待补链是否为空与剩余段数是否为零相符。
      ceph_assert((_rx_free_pkts.empty() && !_num_rx_free_segs) ||
             (!_rx_free_pkts.empty() && _num_rx_free_segs));
    }
  }

  // 返回的是剩余积压是否仍达阈值，并非本次是否回收过段。
  return _num_rx_free_segs >= rx_gc_thresh;
}


// 把驱动交出的每个包转换为协议栈视图，过滤硬件报告的校验错误。
void DPDKQueuePair::process_packets(
    struct rte_mbuf **bufs, uint16_t count)
{
  uint64_t nr_frags = 0, bytes = 0;

  // 只遍历本轮实际收到的链首，单个包失败不影响后续包。
  for (uint16_t i = 0; i < count; i++) {
    struct rte_mbuf *m = bufs[i];
    offload_info oi;

    // 转换时已经登记待回收描述符，上层仅持有数据视图。
    std::optional<Packet> p = from_mbuf(m);

    // Drop the packet if translation above has failed
    // 转换没有产出有效包时跳过本项，不向接口分发。
    if (!p) {
      perf_logger->inc(l_dpdk_qp_rx_no_memory_errors);
      continue;
    }
    // ldout(cct, 0) << __func__ << " len " << p->len() << " " << dendl;

    nr_frags += m->nb_segs;
    bytes    += m->pkt_len;

    // Set stipped VLAN value if available
    // 设备支持剥离且本包标明已剥离时才保留标签控制信息。
    if ((_dev->_dev_info.rx_offload_capa & DEV_RX_OFFLOAD_VLAN_STRIP) &&
        (m->ol_flags & PKT_RX_VLAN_STRIPPED)) {
      oi.vlan_tci = m->vlan_tci;
    }

    // 启用接收校验卸载后，上层依赖这里过滤驱动标记的坏包。
    if (_dev->get_hw_features().rx_csum_offload) {
      // 任一层报告校验失败都丢弃，局部包析构时归还数据引用。
      if (m->ol_flags & (PKT_RX_IP_CKSUM_BAD | PKT_RX_L4_CKSUM_BAD)) {
        // Packet with bad checksum, just drop it.
        perf_logger->inc(l_dpdk_qp_rx_bad_checksum_errors);
        continue;
      }
      // Note that when _hw_features.rx_csum_offload is on, the receive
      // code for ip, tcp and udp will assume they don't need to check
      // the checksum again, because we did this here.
    }

    // 将本次提取的卸载信息附到包上。
    p->set_offload_info(oi);
    // 仅当驱动标示散列有效时才读取对应字段。
    if (m->ol_flags & PKT_RX_RSS_HASH) {
      p->set_rss_hash(m->hash.rss);
    }

    // 通过本队列的订阅流进入以太网分发，尚未解析消息协议。
    _dev->l2receive(_qid, std::move(*p));
  }

  perf_logger->inc(l_dpdk_qp_rx_packets, count);
  perf_logger->set(l_dpdk_qp_rx_last_bunch, count);
  perf_logger->inc(l_dpdk_qp_rx_fragments, nr_frags);
  perf_logger->inc(l_dpdk_qp_rx_bytes, bytes);
}

// 从指定端口的本地队列非阻塞取一批包。
bool DPDKQueuePair::poll_rx_once()
{
  struct rte_mbuf *buf[packet_read_size];

  /* read a port */
#ifdef CEPH_PERF_DEV
  uint64_t start = Cycles::rdtsc();
#endif
  // 数组容量限制本次最多取 32 个包，驱动返回实际数量。
  uint16_t count = rte_eth_rx_burst(_dev_port_idx, _qid,
                                       buf, packet_read_size);

  /* Now process the NIC packets read */
  // 空批次不进入转换流程，有包时只处理已填充的数组前缀。
  if (likely(count > 0)) {
    process_packets(buf, count);
#ifdef CEPH_PERF_DEV
    rx_cycles = Cycles::rdtsc() - start;
    rx_count += count;
#endif
  }
#ifdef CEPH_PERF_DEV
  else {
    if (rx_count > 10000 && tx_count) {
      ldout(cct, 0) << __func__ << " rx count=" << rx_count << " avg rx=" << Cycles::to_nanoseconds(rx_cycles)/rx_count << "ns "
                    << " tx count=" << tx_count << " avg tx=" << Cycles::to_nanoseconds(tx_cycles)/tx_count << "ns"
                    << dendl;
      rx_count = rx_cycles = tx_count = tx_cycles = 0;
    }
  }
#endif

  // 包数在这里转换为布尔值，即使包被校验过滤也表示取到过包。
  return count;
}

// 为每个发送队列准备独立的描述符池和本地空闲缓存。
DPDKQueuePair::tx_buf_factory::tx_buf_factory(CephContext *c,
        DPDKDevice *dev, uint8_t qid): cct(c)
{
  // 发送后缀使同一队列号的收发池使用不同名称。
  std::string name = std::string(pktmbuf_pool_name) + std::to_string(qid) + "_tx";

  // 优先复用已有池，只有未命中才重新建池和配置发送环。
  _pool = rte_mempool_lookup(name.c_str());
  if (!_pool) {
    ldout(cct, 0) << __func__ << " Creating Tx mbuf pool '" << name.c_str()
                  << "' [" << mbufs_per_queue_tx << " mbufs] ..." << dendl;
    //
    // We are going to push the buffers from the mempool into
    // the circular_buffer and then poll them from there anyway, so
    // we prefer to make a mempool non-atomic in this case.
    //
    // 每个对象包含描述符、预留头部以及内联发送空间。
    _pool = rte_mempool_create(name.c_str(),
                               mbufs_per_queue_tx, inline_mbuf_size,
                               mbuf_cache_size,
                               sizeof(struct rte_pktmbuf_pool_private),
                               rte_pktmbuf_pool_init, nullptr,
                               rte_pktmbuf_init, nullptr,
                               rte_socket_id(), 0);

    // 无法取得发送池时直接终止，队列无法向上层提供发送段。
    if (!_pool) {
      lderr(cct) << __func__ << " Failed to create mempool for Tx" << dendl;
      ceph_abort();
    }
    // 在端口所属节点按默认发送配置建立 512 项的环。
    if (rte_eth_tx_queue_setup(dev->port_idx(), qid, default_ring_size,
                               rte_eth_dev_socket_id(dev->port_idx()),
                               dev->def_tx_conf()) < 0) {
      lderr(cct) << __func__ << " cannot initialize tx queue" << dendl;
      // 驱动拒绝建环时终止，不能将该队列计为就绪。
      ceph_abort();
    }
  }

  //
  // Fill the factory with the buffers from the mempool allocated
  // above.
  //
  // 新建和复用路径都把池中可取得的对象转入本地缓存。
  init_factory();
}

// 按网卡对单个发送段的片数限制判断是否需要合并原包。
bool DPDKQueuePair::tx_buf::i40e_should_linearize(rte_mbuf *head)
{
  // 从链首卸载标志判断本包是否由硬件进行 TCP 分段。
  bool is_tso = head->ol_flags & PKT_TX_TCP_SEG;

  // For a non-TSO case: number of fragments should not exceed 8
  // 未分段时整条链共享八片上限，恰好八片仍可发送。
  if (!is_tso){
    return head->nb_segs > i40e_max_xmit_segment_frags;
  }

  //
  // For a TSO case each MSS window should not include more than 8
  // fragments including headers.
  //

  // Calculate the number of frags containing headers.
  //
  // Note: we support neither VLAN nor tunneling thus headers size
  // accounting is super simple.
  //
  // 按字节合计三层头长，确定每个硬件分段都要引用的范围。
  size_t headers_size = head->l2_len + head->l3_len + head->l4_len;
  unsigned hdr_frags = 0;
  size_t cur_payload_len = 0;
  rte_mbuf *cur_seg = head;

  // 逐段累计有效字节，直到覆盖所有头部或链已结束。
  while (cur_seg && cur_payload_len < headers_size) {
    cur_payload_len += cur_seg->data_len;
    cur_seg = cur_seg->next;
    // 部分承载负载的最后一个头部段也占用一个头部名额。
    hdr_frags++;
  }

  //
  // Header fragments will be used for each TSO segment, thus the
  // maximum number of data segments will be 8 minus the number of
  // header fragments.
  //
  // It's unclear from the spec how the first TSO segment is treated
  // if the last fragment with headers contains some data bytes:
  // whether this fragment will be accounted as a single fragment or
  // as two separate fragments. We prefer to play it safe and assume
  // that this fragment will be accounted as two separate fragments.
  //
  // 每个分段先扣除头部片数，剩余名额才可承载数据。
  size_t max_win_size = i40e_max_xmit_segment_frags - hdr_frags;

  // 若整链都能放入剩余预算，就无需逐个窗口检查。
  if (head->nb_segs <= max_win_size) {
    return false;
  }

  // Get the data (without headers) part of the first data fragment
  // 最后一个头部段超出头长的部分作为首个窗口的负载。
  size_t prev_frag_data = cur_payload_len - headers_size;
  // 每个硬件分段的目标负载长度以字节计。
  auto mss = head->tso_segsz;

  // 对尚未遍历完的链逐个模拟负载窗口。
  while (cur_seg) {
    unsigned frags_in_seg = 0;
    size_t cur_seg_size = 0;

    // 前一片跨过窗口边界时，其剩余数据在本窗口再占一片。
    if (prev_frag_data) {
      cur_seg_size = prev_frag_data;
      frags_in_seg++;
      prev_frag_data = 0;
    }

    // 继续累计完整片段，直到达到目标负载或耗尽描述符。
    while (cur_seg_size < mss && cur_seg) {
      cur_seg_size += cur_seg->data_len;
      cur_seg = cur_seg->next;
      frags_in_seg++;

      // 当前窗口超过扣除头部后的片数预算，要求外层合并后重建。
      if (frags_in_seg > max_win_size) {
        return true;
      }
    }

    // 超出本窗口的字节结转到下一轮，不重复读取描述符。
    if (cur_seg_size > mss) {
      prev_frag_data = cur_seg_size - mss;
    }
  }

  // 检查中未发现超出片数预算的窗口。
  return false;
}

// 把上层逐包提出的卸载要求翻译为链首的驱动标志和头长。
void DPDKQueuePair::tx_buf::set_cluster_offload_info(const Packet& p, const DPDKQueuePair& qp, rte_mbuf* head)
{
  // Handle TCP checksum offload
  // 先取协议栈填写的头部长度、校验需求和分段大小。
  auto oi = p.offload_info();
  // 请求硬件计算 IP 校验和时需同时指出网络层头的位置。
  if (oi.needs_ip_csum) {
    head->ol_flags |= PKT_TX_IP_CKSUM;
    // TODO: Take a VLAN header into an account here
    // 二层长度按普通以太网头计算，未额外计入标签字节。
    head->l2_len = sizeof(struct rte_ether_hdr);
    head->l3_len = oi.ip_hdr_len;
  }
  // 只有端口公布传输层校验卸载能力时才继续设置 TCP 参数。
  if (qp.port().get_hw_features().tx_csum_l4_offload) {
    // 该分支仅为 TCP 包填写传输层校验标志。
    if (oi.protocol == ip_protocol_num::tcp) {
      head->ol_flags |= PKT_TX_TCP_CKSUM;
      // TODO: Take a VLAN header into an account here
      // 即使未请求 IP 校验，也要提供定位 TCP 头的前两层长度。
      head->l2_len = sizeof(struct rte_ether_hdr);
      head->l3_len = oi.ip_hdr_len;

      // 非零分段大小表示上层要求硬件分段。
      if (oi.tso_seg_size) {
        // 当前分段路径要求同时启用 IP 校验和卸载。
        ceph_assert(oi.needs_ip_csum);
        // 写入分段标志、TCP 头长和每段目标负载字节数。
        head->ol_flags |= PKT_TX_TCP_SEG;
        head->l4_len = oi.tcp_hdr_len;
        head->tso_segsz = oi.tso_seg_size;
      }
    }
  }
}

// 按片组装发送链，必要时合并原包重建，成功后由尾段持包。
DPDKQueuePair::tx_buf* DPDKQueuePair::tx_buf::from_packet_zc(
        CephContext *cct, Packet&& p, DPDKQueuePair& qp)
{
  // Too fragmented - linearize
  // 原包片数已超过通用上限时先合并，减少首次建链的段数。
  if (p.nr_frags() > max_frags) {
    p.linearize();
    qp.perf_logger->inc(l_dpdk_qp_tx_linearize_ops);
  }

 // 每次重建都重新初始化链首、链尾和段数。
 build_mbuf_cluster:
  rte_mbuf *head = nullptr, *last_seg = nullptr;
  unsigned nsegs = 0;

  //
  // Create a HEAD of the fragmented packet: check if frag0 has to be
  // copied and if yes - send it in a copy way
  //
  // 首片不足 128 字节时明确走复制入口。
  if (!check_frag0(p)) {
    // 首片构链失败时局部链已由内层清理，原包尚未移交。
    if (!copy_one_frag(qp, p.frag(0), head, last_seg, nsegs)) {
      ldout(cct, 1) << __func__ << " no available mbuf for " << p.frag(0).size << dendl;
      return nullptr;
    }
  // 其余首片走转换入口，当前实现同样复制到内联数据区。
  } else if (!translate_one_frag(qp, p.frag(0), head, last_seg, nsegs)) {
    ldout(cct, 1) << __func__ << " no available mbuf for " << p.frag(0).size << dendl;
    return nullptr;
  }

  // 一个源片段可能拆成多段，按实际生成的段数累计。
  unsigned total_nsegs = nsegs;

  // 从第二片开始各建一条局部链，再依次接到包尾。
  for (unsigned i = 1; i < p.nr_frags(); i++) {
    rte_mbuf *h = nullptr, *new_last_seg = nullptr;
    // 当前片转换失败时还需撤销之前已拼好的链。
    if (!translate_one_frag(qp, p.frag(i), h, new_last_seg, nsegs)) {
      ldout(cct, 1) << __func__ << " no available mbuf for " << p.frag(i).size << dendl;
      // 只回收已完成的前缀，失败片段自己的局部链由内层回收。
      me(head)->recycle();
      return nullptr;
    }

    // 累加本片生成的描述符数，供驱动和片数限制检查使用。
    total_nsegs += nsegs;

    // Attach a new buffers' chain to the packet chain
    // 旧尾连接新链首，并保存新尾供下一轮直接追加。
    last_seg->next = h;
    last_seg = new_last_seg;
  }

  // Update the HEAD buffer with the packet info
  // 链首记录整包字节数和实际段数，各段仍保留自己的有效长度。
  head->pkt_len = p.len();
  head->nb_segs = total_nsegs;
  // tx_pkt_burst loops until the next pointer is null, so last_seg->next must
  // be null.
  // 显式截断末段链接，避免驱动沿旧指针继续遍历。
  last_seg->next = nullptr;

  // 先写卸载参数，后续设备检查需要知道是否分段及各层头长。
  set_cluster_offload_info(p, qp, head);

  //
  // If a packet hasn't been linearized already and the resulting
  // cluster requires the linearisation due to HW limitation:
  //
  //    - Recycle the cluster.
  //    - Linearize the packet.
  //    - Build the cluster once again
  //
  // 通用限制看生成段数，另按设备检查分段窗口或原包片数。
  if (head->nb_segs > max_frags ||
      (p.nr_frags() > 1 && qp.port().is_i40e_device() && i40e_should_linearize(head)) ||
      (p.nr_frags() > vmxnet3_max_xmit_segment_frags && qp.port().is_vmxnet3_device())) {
    // 当前链尚未提交，可全部归还后再合并源数据。
    me(head)->recycle();
    // 合并改变原包片段布局，下一轮必须重新取片和计数。
    p.linearize();
    qp.perf_logger->inc(l_dpdk_qp_tx_linearize_ops);

    // 从空链重新转换，依赖合并后能满足段数限制。
    goto build_mbuf_cluster;
  }

  // 所有检查通过才移动原包，尾段回收时解除对源缓冲的引用。
  me(last_seg)->set_packet(std::move(p));

  // 批量提交只需要每条链的首描述符。
  return me(head);
}

// 将分散的源片段连续复制到容量已备足的目标链。
void DPDKQueuePair::tx_buf::copy_packet_to_cluster(const Packet& p, rte_mbuf* head)
{
  // 目标段偏移和源片段偏移分别按字节递增，边界不必重合。
  rte_mbuf* cur_seg = head;
  size_t cur_seg_offset = 0;
  unsigned cur_frag_idx = 0;
  size_t cur_frag_offset = 0;

  // 持续复制直到最后一个源片段耗尽。
  while (true) {
    // 每轮取源片剩余量与目标段剩余容量中的较小值。
    size_t to_copy = std::min(p.frag(cur_frag_idx).size - cur_frag_offset,
                              inline_mbuf_data_size - cur_seg_offset);

    // 从两个当前偏移开始复制，避免覆盖目标段已有前缀。
    memcpy(rte_pktmbuf_mtod_offset(cur_seg, void*, cur_seg_offset),
           p.frag(cur_frag_idx).base + cur_frag_offset, to_copy);

    // 同步推进两端游标，随后分别检查是否需要换片或换段。
    cur_frag_offset += to_copy;
    cur_seg_offset += to_copy;

    // 源片用完先换到下一片，目标段可能尚有空间。
    if (cur_frag_offset >= p.frag(cur_frag_idx).size) {
      ++cur_frag_idx;
      // 最后一片已耗尽时按实际填入量设置尾段长度并结束。
      if (cur_frag_idx >= p.nr_frags()) {
        //
        // We are done - set the data size of the last segment
        // of the cluster.
        //
        cur_seg->data_len = cur_seg_offset;
        break;
      }

      // 新源片从起点继续填入当前目标链。
      cur_frag_offset = 0;
    }

    // 目标段已满且仍有源数据时记录满段长度并换段。
    if (cur_seg_offset >= inline_mbuf_data_size) {
      cur_seg->data_len = inline_mbuf_data_size;
      cur_seg = cur_seg->next;
      cur_seg_offset = 0;

      // FIXME: assert in a fast-path - remove!!!
      // 调用者应已预分配足够段数，不能在此耗尽目标链。
      ceph_assert(cur_seg);
    }
  }
}

// 整包复制的独立入口先分配足量发送段，常规发送入口使用逐片转换。
DPDKQueuePair::tx_buf* DPDKQueuePair::tx_buf::from_packet_copy(Packet&& p, DPDKQueuePair& qp)
{
  // sanity
  // 空包没有可构造的链首，直接报告失败。
  if (!p.len()) {
    return nullptr;
  }

  /*
   * Here we are going to use the fact that the inline data size is a
   * power of two.
   *
   * We will first try to allocate the cluster and only if we are
   * successful - we will go and copy the data.
   */
  // 按每段内联容量向上取整，末段不足一段也需单独分配。
  auto aligned_len = align_up((size_t)p.len(), inline_mbuf_data_size);
  unsigned nsegs = aligned_len / inline_mbuf_data_size;
  rte_mbuf *head = nullptr, *last_seg = nullptr;

  // 先取首段作为链的固定入口。
  tx_buf* buf = qp.get_tx_buf();
  // 连首段也不可用时无需撤销任何分配。
  if (!buf) {
    return nullptr;
  }

  // 单段时首尾指向同一对象。
  head = buf->rte_mbuf_p();
  last_seg = head;
  // 逐个补足剩余段，此时还没有复制原包数据。
  for (unsigned i = 1; i < nsegs; i++) {
    buf = qp.get_tx_buf();
    // 中途分配失败就归还已取得的整条链。
    if (!buf) {
      me(head)->recycle();
      return nullptr;
    }

    // 新段接到旧尾后成为新的链尾。
    last_seg->next = buf->rte_mbuf_p();
    last_seg = last_seg->next;
  }

  //
  // If we've got here means that we have succeeded already!
  // We only need to copy the data and set the head buffer with the
  // relevant info.
  //
  // 链首的包长使用实际字节数，不含对齐产生的余量。
  head->pkt_len = p.len();
  head->nb_segs = nsegs;
  // tx_pkt_burst loops until the next pointer is null, so last_seg->next must
  // be null.
  // 末段之后没有可供驱动继续访问的描述符。
  last_seg->next = nullptr;

  // 整条链分配成功后才复制负载并设置每段长度。
  copy_packet_to_cluster(p, head);
  // 复制路径也要把原包的卸载要求交给驱动。
  set_cluster_offload_info(p, qp, head);

  // 返回填充完毕的链首，此路径无需在尾段持有原包。
  return me(head);
}

// 申请一个内联发送段并复制当前源片段可容纳的前缀。
size_t DPDKQueuePair::tx_buf::copy_one_data_buf(
    DPDKQueuePair& qp, rte_mbuf*& m, char* data, size_t buf_len)
{
  // 从本队列工厂借出一个已经可复用的描述符。
  tx_buf* buf = qp.get_tx_buf();
  // 返回零通知外层停止组链并归还已借出的段。
  if (!buf) {
    return 0;
  }

  // 本次最多复制 2048 字节，剩余部分由上层继续拆段。
  size_t len = std::min(buf_len, inline_mbuf_data_size);

  // 通过输出参数交回驱动描述符，供调用者连接到链尾。
  m = buf->rte_mbuf_p();

  // mbuf_put()
  // 暂以本段有效字节数初始化长度，整包长度在组链后覆盖链首。
  m->data_len = len;
  m->pkt_len  = len;

  qp.perf_logger->inc(l_dpdk_qp_tx_copy_ops);
  qp.perf_logger->inc(l_dpdk_qp_tx_copy_bytes, len);

  // 将源字节写入预留头部之后的内联数据区。
  memcpy(rte_pktmbuf_mtod(m, void*), data, len);

  // 上层按实际复制量推进源地址，避免漏掉过长片段的后缀。
  return len;
}

/******************************** Interface functions *************************/

// 由零号工作线程创建共享设备，先配置端口再交给各线程建队。
std::unique_ptr<DPDKDevice> create_dpdk_net_device(
    CephContext *cct,
    unsigned cores,
    uint8_t port_idx,
    bool use_lro,
    bool enable_fc)
{
  // Check that we have at least one DPDK-able port
  // 没有可用端口时直接触发断言，不会返回一个空设备供重试。
  if (rte_eth_dev_count_avail() == 0) {
    ceph_assert(false && "No Ethernet ports - bye\n");
  } else {
    ldout(cct, 10) << __func__ << " ports number: " << int(rte_eth_dev_count_avail()) << dendl;
  }

  // 将工作线程数作为请求队列数，实际数量在设备构造时裁剪。
  return std::unique_ptr<DPDKDevice>(
      new DPDKDevice(cct, port_idx, cores, use_lro, enable_fc));
}
