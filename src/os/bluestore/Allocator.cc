// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Allocator.h"
#include "AllocatorBase.h"
#include <bit>
#include "StupidAllocator.h"
#include "BitmapAllocator.h"
#include "AvlAllocator.h"
#include "BtreeAllocator.h"
#include "Btree2Allocator.h"
#include "HybridAllocator.h"
#include "common/debug.h"
#include "common/admin_socket.h"

#define dout_subsys ceph_subsys_bluestore
using TOPNSPC::common::cmd_getval;

using std::string;
using std::to_string;

using ceph::bufferlist;
using ceph::Formatter;


// 基类仅保存设备边界和基本粒度，实例名由派生层接收。
Allocator::Allocator(std::string_view name,
                     int64_t _capacity,
                     int64_t _block_size)
 : device_size(_capacity),
   block_size(_block_size)
{}


// 具体索引由各实现清理，基类没有待提交的空间变更。
Allocator::~Allocator()
{}


// 为主设备或 BlueFS 独立设备选择内存分配算法。
Allocator *Allocator::create(
  CephContext* cct,
  std::string_view type,
  int64_t size,
  int64_t block_size,
  std::string_view name)
{
  Allocator* alloc = nullptr;
  // 简单分配器与位图分配器共用末尾的返回路径。
  if (type == "stupid") {
    alloc = new StupidAllocator(cct, size, block_size, name);
  // 位图类型创建内存多级索引，与持久空闲表的类型选择相互独立。
  } else if (type == "bitmap") {
    alloc = new BitmapAllocator(cct, size, block_size, name);
  // 独立 AVL 分配器不设混合模式的节点预算。
  } else if (type == "avl") {
    return new AvlAllocator(cct, size, block_size, name);
  // 直接使用按树组织空闲段的 Btree 实现。
  } else if (type == "btree") {
    return new BtreeAllocator(cct, size, block_size, name);
  // 混合模式按内存预算限制树节点，把溢出区间交给备用位图。
  } else if (type == "hybrid") {
    return new HybridAvlAllocator(cct, size, block_size,
      cct->_conf.get_val<uint64_t>("bluestore_hybrid_alloc_mem_cap"),
      name);
  // 第二版混合树还接收权重参数，预算与权重分别从配置读取。
  }  else if (type == "hybrid_btree2") {
    return new HybridBtree2Allocator(cct, size, block_size,
      cct->_conf.get_val<uint64_t>("bluestore_hybrid_alloc_mem_cap"),
      cct->_conf.get_val<double>("bluestore_btree2_alloc_weight_factor"),
      name);
  }
  // 未匹配时保留空指针，BlueStore 的创建路径据此返回参数错误。
  if (alloc == nullptr) {
    lderr(cct) << "Allocator::" << __func__ << " unknown alloc type "
	     << type << dendl;
  }
  return alloc;
}

// 把物理段向量转换为具体分配器统一接收的区间集合。
void Allocator::release(const PExtentVector& release_vec)
{
  release_set_t release_set;
  // 按起点和字节长度插入，让相邻段在进入实现层前合并。
  for (auto e : release_vec) {
    release_set.insert(e.offset, e.length);
  }
  // 一次虚调用交付整个集合，具体实现可在同一临界区内回收。
  release(release_set);
}

/**
 * Gives fragmentation a numeric value.
 *
 * Following algorithm applies value to each existing free unallocated block.
 * Value of single block is a multiply of size and per-byte-value.
 * Per-byte-value is greater for larger blocks.
 * Assume block size X has value per-byte p; then block size 2*X will have per-byte value 1.1*p.
 *
 * This could be expressed in logarithms, but for speed this is interpolated inside ranges.
 * [1]  [2..3] [4..7] [8..15] ...
 * ^    ^      ^      ^
 * 1.1  1.1^2  1.1^3  1.1^4 ...
 *
 * Final score is obtained by proportion between score that would have been obtained
 * in condition of absolute fragmentation and score in no fragmentation at all.
 */
// 用相同空闲总量下的整段与逐块两种布局衡量当前分散程度。
double Allocator::get_fragmentation_score()
{
  // this value represents how much worth is 2X bytes in one chunk then in X + X bytes
  // 小段每翻倍一级，单位字节权重乘以实际系数 1.2。
  static const double double_size_worth_small = 1.2;
  // chunks larger then 128MB are large enough that should be counted without penalty
  static const double double_size_worth_huge = 1;
  static const size_t small_chunk_p2 = 20; // 1MB
  static const size_t huge_chunk_p2 = 27; // 128MB
  // for chunks 1MB - 128MB penalty coeffs are linearly weighted 1.2 (at small) ... 1 (at huge)
  // 下标是长度的二进制指数，表项跨调用复用并按需增长。
  static std::vector<double> scales{1};
  double score_sum = 0;
  size_t sum = 0;

  // 以正字节数定位相邻的两个二次幂端点。
  auto get_score = [&](size_t v) -> double {
    size_t sc = sizeof(v) * 8 - std::countl_zero(v) - 1; //assign to grade depending on log2(len)
    // 插值还要读上一级，因此需补齐到下标 sc 加一。
    while (scales.size() <= sc + 1) {
      //unlikely expand scales vector
      auto ss = scales.size();
      double scale = double_size_worth_small;
      // 达到大段阈值后，继续翻倍不再增加每字节权重。
      if (ss >= huge_chunk_p2) {
	scale = double_size_worth_huge;
      // 中间各级按指数与两端的距离逐步降低增长倍数。
      } else if (ss > small_chunk_p2) {
	// linear decrease 1.2 ... 1
	scale = (double_size_worth_huge * (ss - small_chunk_p2) + double_size_worth_small * (huge_chunk_p2 - ss)) /
	  (huge_chunk_p2 - small_chunk_p2);
      }
      // 累乘得到新端点的单位权重，计算总分时再乘端点长度。
      scales.push_back(scales[scales.size() - 1] * scale);
    }
    // 用本级下界归一化超出部分，得到靠近上端点的比例。
    size_t sc_shifted = size_t(1) << sc;
    double x = double(v - sc_shifted) / sc_shifted; //x is <0,1) in its scale grade
    // linear extrapolation in its scale grade
    ceph_assert(sc < scales.size());
    ceph_assert(sc + 1 < scales.size());
    // 在两个端点的总分间插值，保留同级内长度差异。
    double score = (sc_shifted    ) * scales[sc]   * (1-x) +
                   (sc_shifted * 2) * scales[sc+1] * x;
    return score;
  };

  // 分别累计各段得分和字节数，位置不影响单段价值。
  auto iterated_allocation = [&](size_t off, size_t len) {
    ceph_assert(len > 0);
    score_sum += get_score(len);
    sum += len;
  };
  // 用同一次分批遍历的总量作基准，避免另读空闲计数引入偏差。
  foreach_interruptible(iterated_allocation);
  // Free space of at most one block cannot be fragmented; report 0.
  // sum == 0: get_score(0) is not defined.
  // sum == block_size: ideal == terrible (one block_size chunk either way),
  // so (ideal - score_sum) / (ideal - terrible) below would be 0/0 = NaN.
  // 空设备余量或仅余一块时没有可比较的拆分方式。
  if (sum <= static_cast<uint64_t>(block_size)) {
    return 0.0;
  }

  // 先假设所有字节连续，再假设每个基础块都独立成段。
  double ideal = get_score(sum);
  double terrible = (sum / block_size) * get_score(block_size);
  // 将实际损失除以两种极端布局的分差，越分散越接近一。
  return (ideal - score_sum) / (ideal - terrible);
}

// 沿设备地址分批取出空闲段，缩短每次连续占锁的时间。
void Allocator::foreach_interruptible(
  std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // Number of free extents fetched per get_free_extents() call. The allocator
  // lock is held only for the duration of one batch, so this bounds the
  // per-batch lock hold
  static constexpr size_t batch_size = 1024;
  // 固定本轮扫描上界，并发扩容新增的范围留给下一轮。
  const uint64_t end = get_capacity();
  uint64_t cursor = 0;
  free_extent_vector_t batch;
  // 终止条件取决于返回游标，不能凭本批条数推断剩余范围。
  while (cursor < end) {
    // 底层只追加结果，清空旧元素但保留向量容量。
    batch.clear();
    // 从上批给出的字节位置续扫，返回时该批的锁已释放。
    cursor = get_free_extents(cursor, end, batch_size, &batch);
    // 逐段同步通知访问者，回调看到的区间此时可能已被分配。
    for (const auto& [offset, length] : batch) {
      notify(offset, length);
    }
  }
}
