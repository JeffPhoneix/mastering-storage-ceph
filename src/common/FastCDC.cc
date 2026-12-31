// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <random>

#include "FastCDC.h"


// Unlike FastCDC described in the paper, if we are close to the
// target, use the target mask.  If we are very small or very large,
// use an adjusted mask--like the paper.  This tries to keep more
// cut points using the same mask, and fewer using the small or large
// masks.

// How many more/fewer bits to set in the small/large masks.
//
// This is the "normalization level" or "NC level" in the FastCDC
// paper.
// 两端各调整两个匹配位，改变切点出现的概率。
#define TARGET_WINDOW_MASK_BITS  2

// How big the 'target window' is (in which we use the target mask).
//
// In the FastCDC paper, this is always 0: there is not "target
// window," and either small_mask (maskS) or large_mask (maskL) is
// used--never target_mask (maskA).
// 目标长度的一半到两倍之间使用基准掩码。
#define TARGET_WINDOW_BITS       1

// How many bits larger/smaller than target for hard limits on chunk
// size.
//
// We assume the min and max sizes are always this many bits
// larger/smaller than the target.  (Note that the FastCDC paper 8KB
// example has a min of 2KB (2 bits smaller) and max of 64 KB (3 bits
// larger), although it is not clear why they chose those values.)
// 默认允许块长在目标的四分之一到四倍之间变化，末块可以更短。
#define SIZE_WINDOW_BITS         2

// 用同一伪随机序列构造彼此包含的掩码，使相同配置可重现切点。
void FastCDC::_setup(int target, int size_window_bits)
{
  // 保留目标指数供扫描时划分三个长度区间。
  target_bits = target;

  // 零表示采用默认硬限制，仍允许块长浮动。
  if (!size_window_bits) {
    size_window_bits = SIZE_WINDOW_BITS;
  }
  // 在指数上减、加窗口宽度，分别得到最早和最晚切点。
  min_bits = target - size_window_bits;
  max_bits = target + size_window_bits;

  // 每次从默认种子重新开始，避免不同对象的扫描顺序影响结果。
  std::mt19937_64 engine;

  // prefill table
  // 给每个可能的输入字节分配一个 64 位值。
  for (unsigned i = 0; i < 256; ++i) {
    table[i] = engine();
  }

  // set mask
  // 分别记录已选中的不同位数和这些位组成的掩码。
  int did = 0;
  uint64_t m = 0;
  // 一直选到满足最严格的短块条件，途中保存较宽松的两档。
  while (did < target_bits + TARGET_WINDOW_MASK_BITS) {
    // 取低六位选出一个候选位。
    uint64_t bit = 1ull << (engine() & 63);
    // 已选过的位置不能增加匹配位数，丢弃后重新取样。
    if (m & bit) {
      continue;	// this bit is already set
    }
    // 只在新增一位时推进计数。
    m |= bit;
    ++did;
    // 最先达到长块所需的较少位数。
    if (did == target_bits - TARGET_WINDOW_MASK_BITS) {
      large_mask = m;
    // 再加两位得到目标附近的判据。
    } else if (did == target_bits) {
      target_mask = m;
    // 最后保存包含前两档全部位的短块掩码。
    } else if (did == target_bits + TARGET_WINDOW_MASK_BITS) {
      small_mask = m;
    }
  }
}

// 沿用调用者的游标和指纹，命中返回假以阻止继续扫描下一档。
static inline bool _scan(
  // these are our cursor/postion...
  bufferlist::buffers_t::const_iterator *p,
  const char **pp, const char **pe,
  size_t& pos,
  size_t max,   // how much to read
  uint64_t& fp, // fingerprint
  uint64_t mask, const uint64_t *table)
{
  // 上限是整条链中的排他字节位置，已到上限时不再检查当前掩码。
  while (pos < max) {
    // 段内指针耗尽时切到下一段，逻辑偏移和指纹保持连续。
    if (*pp == *pe) {
      ++(*p);
      *pp = (*p)->c_str();
      *pe = *pp + (*p)->length();
    }
    // 本轮最多读到当前段尾或本档上限。
    const char *te = std::min(*pe, *pp + max - pos);
    // 每消费一个字节，同时推进段内指针和全局偏移。
    for (; *pp < te; ++(*pp), ++pos) {
      // 先检查已消费的前缀，命中时当前位置的字节留给下一块。
      if ((fp & mask) == mask) {
	return false;
      }
      // 移出最高位后混入当前字节，按无符号值查表避免负下标。
      fp = (fp << 1) ^ table[*(unsigned char*)*pp];
    }
    // 走完整档仍未命中，允许调用方换用下一档掩码。
    if (pos >= max) {
      return true;
    }
  }
  // 空区间也视为扫描完毕。
  return true;
}

// 逐块寻找逻辑切点，跨物理段时不拼接整条缓冲链。
void FastCDC::calc_chunks(
  const bufferlist& bl,
  std::vector<std::pair<uint64_t, uint64_t>> *chunks) const
{
  // 空链没有可解引用的首段，也无需追加结果。
  if (bl.length() == 0) {
    return;
  }
  // 段迭代器定位存储，两个指针限定当前段的未读范围。
  auto p = bl.buffers().begin();
  const char *pp = p->c_str();
  const char *pe = pp + p->length();

  // 用从链首起算的字节位置连接各轮扫描。
  size_t pos = 0;
  size_t len = bl.length();
  // 每轮从上次停下的位置起算新块，并丢弃上一块的指纹。
  while (pos < len) {
    size_t cstart = pos;
    uint64_t fp = 0;

    // are we left with a min-sized (or smaller) chunk?
    // 余量不超过最小块长时全部归入尾块，不再预读窗口。
    if (len - pos <= (1ul << min_bits)) {
      chunks->push_back(std::pair<uint64_t,uint64_t>(pos, len - pos));
      break;
    }

    // skip forward to the min chunk size cut point (minus the window, so
    // we can initialize the rolling fingerprint).
    // 最小块长须至少容纳 64 字节窗口，否则无符号跳过量会下溢。
    size_t skip = (1 << min_bits) - window;
    // 先推进逻辑位置，再分段移动实际读指针。
    pos += skip;
    // 每轮扣除当前段能提供的跳过量，直到剩下的正好是预读窗口。
    while (skip) {
      size_t s = std::min<size_t>(pe - pp, skip);
      skip -= s;
      pp += s;
      // 恰好跳到段尾时也要把指针换到下一段。
      if (pp == pe) {
	++p;
	pp = p->c_str();
	pe = pp + p->length();
      }
    }

    // first fill the window
    // 预读终点就是本块首个允许切分的位置。
    size_t max = pos + window;
    // 跨段凑齐窗口，期间不检查掩码。
    while (pos < max) {
      // 当前段用尽后接着读取下一段，保留已混入的字节。
      if (pp == pe) {
	++p;
	pp = p->c_str();
	pe = pp + p->length();
      }
      // 限制本次预读，不能越过最早允许的切点。
      const char *te = std::min(pe, pp + (max - pos));
      // 逐字节更新初始指纹，使首个候选位置包含完整窗口。
      for (; pp < te; ++pp, ++pos) {
	fp = (fp << 1) ^ table[*(unsigned char*)pp];
      }
    }
    // 短尾块已提前结束，此处最小块长之后应仍有输入。
    ceph_assert(pos < len);

    // find an end marker
    // 利用逻辑与短路保留首次命中的位置，三个区间共享游标。
    if (
      // for the first "small" region
      // 目标一半以前用最严格的掩码，并以输入末尾截断范围。
      _scan(&p, &pp, &pe, pos,
	    std::min(len, cstart + (1 << (target_bits - TARGET_WINDOW_BITS))),
	    fp, small_mask, table) &&
      // for the middle range (close to our target)
      // 中间窗口宽度为零时直接跳过，否则沿用指纹扫到目标的两倍。
      (TARGET_WINDOW_BITS == 0 ||
       _scan(&p, &pp, &pe, pos,
	     std::min(len, cstart + (1 << (target_bits + TARGET_WINDOW_BITS))),
	     fp, target_mask, table)) &&
      // we're past target, use large_mask!
      // 最后放宽条件，最多扫到硬上限或输入末尾。
      _scan(&p, &pp, &pe, pos,
	    std::min(len,
		     cstart + (1 << max_bits)),
	    fp, large_mask, table))
      ;

    // 即使三档都未命中，也按最终停点追加区间并从该处继续。
    chunks->push_back(std::pair<uint64_t,uint64_t>(cstart, pos - cstart));
  }
}
