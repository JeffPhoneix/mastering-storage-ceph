// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Readahead.h"
#include "common/Cond.h"
#include "common/perf_counters.h"

using std::vector;

// 初始化连续流、预读窗口和在途计数，默认不限制最大窗口。
Readahead::Readahead()
  : m_trigger_requests(10),
    m_readahead_min_bytes(0),
    m_readahead_max_bytes(NO_LIMIT),
    m_alignments(),
    m_nr_consec_read(0),
    m_consec_read_bytes(0),
    m_last_pos(0),
    m_readahead_pos(0),
    m_readahead_trigger_pos(0),
    m_readahead_size(0),
    m_pending(0) {
}

// 这里不排空在途队列，调用者需在销毁前结束回调。
Readahead::~Readahead() {
}

// 同一批读段共同形成一次预读决策。
Readahead::extent_t Readahead::update(const vector<extent_t>& extents, uint64_t limit) {
  // 持锁跨越整批观察和计算，避免另一批读段插入改变连续性。
  m_lock.lock();
  // 按传入顺序逐段更新，后面的跳读可重置前面累计的状态。
  for (vector<extent_t>::const_iterator p = extents.begin(); p != extents.end(); ++p) {
    _observe_read(p->first, p->second);
  }
  // 预测尾或实际读尾已到边界时解锁并返回空区间。
  if (m_readahead_pos >= limit|| m_last_pos >= limit) {
    m_lock.unlock();
    return extent_t(0, 0);
  }
  // 只在整批观察结束后推进一次窗口。
  std::pair<uint64_t, uint64_t> extent = _compute_readahead(limit);
  m_lock.unlock();
  return extent;
}

// 单段入口同样先更新读取历史再检查末端。
Readahead::extent_t Readahead::update(uint64_t offset, uint64_t length, uint64_t limit) {
  // 让本次观察和随后推进预测位置成为一次状态更新。
  m_lock.lock();
  _observe_read(offset, length);
  // 任一位置到达上限都不再预读，但保留刚记录的读尾。
  if (m_readahead_pos >= limit || m_last_pos >= limit) {
    m_lock.unlock();
    return extent_t(0, 0);
  }
  // 在锁内记下预测结果，返回后由调用者决定如何提交。
  extent_t extent = _compute_readahead(limit);
  m_lock.unlock();
  return extent;
}

// 与读取计数器指针的观察路径共用锁，允许切换到空指针。
void Readahead::set_perf_counters(PerfCounters *l) {
  m_lock.lock();
  m_logger = l;
  m_lock.unlock();
}

// 根据新段起点是否紧接读尾决定是否保留当前窗口。
void Readahead::_observe_read(uint64_t offset, uint64_t length) {
  // 启用统计时每个输入段都贡献一次观察。
  if (m_logger) {
    m_logger->inc(l_readahead_observes);
  }
  // 初始读尾是零，从零开始的首段也算相接。
  if (offset == m_last_pos) {
    // 次数用于判断门槛，累计字节用于估计首次窗口。
    m_nr_consec_read++;
    m_consec_read_bytes += length;
    // 单独计入相接次数，尚不表示会发出预读。
    if (m_logger) {
      m_logger->inc(l_readahead_sequential);
    }
  } else {
    // 跳读清空累计量，本段只用于建立新的读尾。
    m_nr_consec_read = 0;
    m_consec_read_bytes = 0;
    // 丢弃旧流的触发点、增长基数和预测尾。
    m_readahead_trigger_pos = 0;
    m_readahead_size = 0;
    m_readahead_pos = 0;
    // 统计一次连续流中断。
    if (m_logger) {
      m_logger->inc(l_readahead_resets);
    }
  }
  // 用末端后一字节作为下一段应当开始的位置。
  m_last_pos = offset + length;
}

// 同时满足连续次数和位置门槛时才给出非空预测。
Readahead::extent_t Readahead::_compute_readahead(uint64_t limit) {
  uint64_t readahead_offset = 0;
  uint64_t readahead_length = 0;
  // 次数不足保留零长度结果，不改变窗口。
  if (m_nr_consec_read >= m_trigger_requests) {
    // currently reading sequentially
    // 已有窗口时等实际读尾推进到上次区间中点。
    if (m_last_pos >= m_readahead_trigger_pos) {
      // need to read ahead
      // 零窗口从本轮连续读量起步，第一次从读尾开始预取。
      if (m_readahead_size == 0) {
	// initial readahead trigger
	m_readahead_size = m_consec_read_bytes;
	m_readahead_pos = m_last_pos;
      } else {
	// continuing readahead trigger
	// 后续按未对齐的基础窗口翻倍。
	m_readahead_size *= 2;
	// 实际读取越过预测尾时跳过已经读过的部分。
	if (m_last_pos > m_readahead_pos) {
	  m_readahead_pos = m_last_pos;
	}
      }
      // 先抬到最小值再压到最大值，保留这个增长基数。
      m_readahead_size = std::max(m_readahead_size, m_readahead_min_bytes);
      m_readahead_size = std::min(m_readahead_size, m_readahead_max_bytes);
      // 单独调整本次返回长度，不把对齐误差带入下轮倍增。
      readahead_offset = m_readahead_pos;
      readahead_length = m_readahead_size;

      // Snap to the first alignment possible
      // 计算候选末端，对齐只改变长度而保留起点。
      uint64_t readahead_end = readahead_offset + readahead_length;
      // 按调用方优先级试探单位，命中后立即停止。
      for (vector<uint64_t>::iterator p = m_alignments.begin(); p != m_alignments.end(); ++p) {
	// Align the readahead, if possible.
	uint64_t alignment = *p;
	// 单位必须非零，向下取整得到左边界，再求下一边界。
	uint64_t align_prev = readahead_end / alignment * alignment;
	uint64_t align_next = align_prev + alignment;
	// 分别计算缩短和延长所需要调整的字节数。
	uint64_t dist_prev = readahead_end - align_prev;
	uint64_t dist_next = align_next - readahead_end;
	// 仅在左边界更近且调整量严格小于整除后的半长时缩短。
	if (dist_prev < readahead_length / 2 && dist_prev < dist_next) {
	  // we can snap to the previous alignment point by a less than 50% reduction in size
	  ceph_assert(align_prev > readahead_offset);
	  readahead_length = align_prev - readahead_offset;
	  break;
	// 距离相等时也可向右扩展，恰好半长则不接受。
	} else if(dist_next < readahead_length / 2) {
	  // we can snap to the next alignment point by a less than 50% increase in size
	  ceph_assert(align_next > readahead_offset);
	  readahead_length = align_next - readahead_offset;
	  break;
	}
	// Note that m_readahead_size should remain unadjusted.
      }

      // 对齐后再次按文件或镜像末端裁剪，结果可能失去对齐。
      if (m_readahead_pos + readahead_length > limit) {
	readahead_length = limit - m_readahead_pos;
      }

      // 按实际返回长度的一半设置下次触发点。
      m_readahead_trigger_pos = m_readahead_pos + readahead_length / 2;
      // 将预测尾推进到本段末端，尚未等待实际读完成。
      m_readahead_pos += readahead_length;
    }
  }
  // 只统计非空预测的次数和字节数，实际对象请求可能拆成多笔。
  if (m_logger && readahead_length > 0) {
    m_logger->inc(l_readahead_issued);
    m_logger->inc(l_readahead_issued_bytes, readahead_length);
  }
  return extent_t(readahead_offset, readahead_length);
}

// 由发起方在请求可能完成之前登记在途数量。
void Readahead::inc_pending(int count) {
  ceph_assert(count > 0);
  // 使用独立计数锁，回调扣减不需取得预测状态锁。
  m_pending_lock.lock();
  m_pending += count;
  m_pending_lock.unlock();
}

// 完成方扣减在途数量，并在归零时接管等待列表。
void Readahead::dec_pending(int count) {
  ceph_assert(count > 0);
  m_pending_lock.lock();
  // 检查本次归还量没有超过已登记数。
  ceph_assert(m_pending >= count);
  m_pending -= count;
  // 只有归零的线程取走当时已经登记的等待者。
  if (m_pending == 0) {
    std::list<Context *> pending_waiting(std::move(m_pending_waiting));
    // 先解锁再执行外部回调，允许回调重入计数接口。
    m_pending_lock.unlock();

    // 逐个通知等待结束，零表示已排空，不传递预读的读错误。
    for (auto ctx : pending_waiting) {
      ctx->complete(0);
    }
  } else {
    // 仍有请求在途，保留等待列表供后续完成者处理。
    m_pending_lock.unlock();
  }
}

// 用栈上条件对象把回调接口转为同步等待。
void Readahead::wait_for_pending() {
  C_SaferCond ctx;
  // 先登记再等待，兼容登记时已经完成的情形。
  wait_for_pending(&ctx);
  ctx.wait();
}

// 按当前在途数量决定立即完成还是延后通知。
void Readahead::wait_for_pending(Context *ctx) {
  // 与扣减方在同一把锁下检查计数。
  m_pending_lock.lock();
  if (m_pending > 0) {
    // 这里先解锁再追加，归零线程可能在两步之间取走原列表。
    m_pending_lock.unlock();
    m_pending_waiting.push_back(ctx);
    return;
  }
  // 没有在途请求时在锁外同步完成，调用方须允许立即回调。
  m_pending_lock.unlock();

  ctx->complete(0);
}
// 在预测锁下替换次数门槛，已累计的连续读次数保持不变。
void Readahead::set_trigger_requests(int trigger_requests) {
  m_lock.lock();
  m_trigger_requests = trigger_requests;
  m_lock.unlock();
}

// 在同一把状态锁下读取基础窗口下限。
uint64_t Readahead::get_min_readahead_size(void) {
  std::lock_guard lock(m_lock);
  return m_readahead_min_bytes;
}

// 取当前配置上限，不包含对齐造成的扩展。
uint64_t Readahead::get_max_readahead_size(void) {
  std::lock_guard lock(m_lock);
  return m_readahead_max_bytes;
}

// 与窗口计算互斥地更新最小字节数。
void Readahead::set_min_readahead_size(uint64_t min_readahead_size) {
  m_lock.lock();
  m_readahead_min_bytes = min_readahead_size;
  m_lock.unlock();
}

// 更新最大字节数，下一次计算时才限制增长。
void Readahead::set_max_readahead_size(uint64_t max_readahead_size) {
  m_lock.lock();
  m_readahead_max_bytes = max_readahead_size;
  m_lock.unlock();
}

// 持锁复制优先级列表，避免对齐遍历时迭代器失效。
void Readahead::set_alignments(const vector<uint64_t> &alignments) {
  m_lock.lock();
  m_alignments = alignments;
  m_lock.unlock();
}
