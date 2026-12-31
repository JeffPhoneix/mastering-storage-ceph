// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cmath>

#include <fmt/chrono.h>
#include <seastar/core/metrics.hh>

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"

#include "common/ceph_time_fmt.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/transaction_manager.h"

SET_SUBSYS(seastore_cleaner);

namespace {

}

namespace crimson::os::seastore {

// 为刚从空段池取出的物理段建立本轮写入身份。
void segment_info_t::set_open(
    segment_seq_t _seq, segment_type_t _type,
    data_category_t _category, rewrite_gen_t _generation)
{
  // 序号、用途和数据类别都必须有效，后续滚段和回收按这些字段区分写入流。
  ceph_assert(_seq != NULL_SEG_SEQ);
  ceph_assert(_type != segment_type_t::NULL_SEG);
  ceph_assert(_category != data_category_t::NUM);
  // 进入可追加状态，沿用分配方选定的重写代次。
  state = Segment::segment_state_t::OPEN;
  seq = _seq;
  type = _type;
  category = _category;
  generation = _generation;
  // 段头也要占空间，等分配器报告写入位置后再扣除。
  written_to = 0;
}

// 释放后保留物理段号，清除上一次占用留下的全部属性。
void segment_info_t::set_empty()
{
  state = Segment::segment_state_t::EMPTY;
  // 空段不再属于原日志序列或原来的段外写入流。
  seq = NULL_SEG_SEQ;
  type = segment_type_t::NULL_SEG;
  category = data_category_t::NUM;
  generation = NULL_GENERATION;
  // 清掉年龄样本及其权重，避免影响下一轮回收评分。
  modify_time = NULL_TIME;
  num_extents = 0;
  written_to = 0;
}

// 封段只停止追加，保留写入位置和代次供回收使用。
void segment_info_t::set_closed()
{
  state = Segment::segment_state_t::CLOSED;
  // the rest of information is unchanged
}

// 挂载时从段头恢复非空段，跳过运行时的打开步骤。
void segment_info_t::init_closed(
    segment_seq_t _seq, segment_type_t _type,
    data_category_t _category, rewrite_gen_t _generation,
    segment_off_t seg_size)
{
  // 只有带有效序号、用途和类别的段才能纳入已封段集合。
  ceph_assert(_seq != NULL_SEG_SEQ);
  ceph_assert(_type != segment_type_t::NULL_SEG);
  ceph_assert(_category != data_category_t::NUM);
  state = Segment::segment_state_t::CLOSED;
  seq = _seq;
  type = _type;
  category = _category;
  generation = _generation;
  // 恢复后不续写旧段，即使最后一条记录未到段尾也按整段不可写记账。
  written_to = seg_size;
}

std::ostream& operator<<(std::ostream &out, const segment_info_t &info)
{
  out << "seg_info_t("
      << "state=" << info.state
      << ", " << info.id;
  if (info.is_empty()) {
    // pass
  } else { // open or closed
    out << " " << info.type
        << " " << segment_seq_printer_t{info.seq}
        << " " << info.category
        << " " << rewrite_gen_printer_t{info.generation}
        << ", modify_time=" << sea_time_point_printer_t{info.modify_time}
        << ", num_extents=" << info.num_extents
        << ", written_to=" << info.written_to;
  }
  return out << ")";
}

// 挂载前丢弃旧设备布局及其派生计数。
void segments_info_t::reset()
{
  segments.clear();

  segment_size = 0;

  // 清掉上一次运行的日志写入位置，恢复出的旧日志段不会自动成为新写入段。
  journal_segment_id = NULL_SEG_ID;
  num_in_journal_open = 0;
  num_type_journal = 0;
  num_type_ool = 0;

  // 段状态数量和按用途累计的操作次数分别重新统计。
  num_open = 0;
  num_empty = 0;
  num_closed = 0;

  count_open_journal = 0;
  count_open_ool = 0;
  count_release_journal = 0;
  count_release_ool = 0;
  count_close_journal = 0;
  count_close_ool = 0;

  // 重新汇总设备容量和打开段余量，旧段的时间样本也随之失效。
  total_bytes = 0;
  avail_bytes_in_open = 0;

  modify_times.clear();
}

// 按设备登记段表，随后由挂载扫描修正默认的空段状态。
void segments_info_t::add_segment_manager(
    SegmentManager &segment_manager)
{
  LOG_PREFIX(segments_info_t::add_segment_manager);
  // 设备号决定段表分区，段数决定该分区的条目数。
  device_id_t d_id = segment_manager.get_device_id();
  auto ssize = segment_manager.get_segment_size();
  auto nsegments = segment_manager.get_num_segments();
  auto sm_size = segment_manager.get_available_size();
  INFO("adding segment manager {}, size=0x{:x}, segment size=0x{:x}, segments={}",
       device_id_printer_t{d_id}, sm_size, ssize, nsegments);
  // 空设备或零长度段无法用于后续的容量和利用率计算。
  ceph_assert(ssize > 0);
  ceph_assert(nsegments > 0);
  ceph_assert(sm_size > 0);

  // also validate if the device is duplicated
  // 每个位置先放入空段信息，所有设备加入后统一回填物理段号。
  segments.add_device(d_id, nsegments, segment_info_t{});

  // assume all the segment managers share the same settings as follows.
  // 首台设备确定公共段长，后续设备必须能用同一段长折算容量。
  if (segment_size == 0) {
    ceph_assert(ssize > 0);
    segment_size = ssize;
  } else {
    ceph_assert(segment_size == ssize);
  }

  // NOTE: by default the segments are empty
  // 初始可分配段数按设备累加，总字节数取管理器报告的可用容量。
  num_empty += nsegments;

  total_bytes += sm_size;
}

// 将挂载时识别出的旧段从空段计数直接转入已封段计数。
void segments_info_t::init_closed(
    segment_id_t segment, segment_seq_t seq, segment_type_t type,
    data_category_t category, rewrite_gen_t generation)
{
  LOG_PREFIX(segments_info_t::init_closed);
  auto& segment_info = segments[segment];
  DEBUG("initiating {} {} {} {} {}, {}, "
        "num_segments(empty={}, opened={}, closed={})",
        segment, type, segment_seq_printer_t{seq},
        category, rewrite_gen_printer_t{generation},
        segment_info, num_empty, num_open, num_closed);
  // 防止同一物理段被重复恢复并二次扣减空段数。
  ceph_assert(segment_info.is_empty());
  ceph_assert(num_empty > 0);
  --num_empty;
  ++num_closed;
  // 恢复日志段只计用途，此时分配器还没有打开本次运行的日志段。
  if (type == segment_type_t::JOURNAL) {
    // init_closed won't initialize journal_segment_id
    ceph_assert(get_submitted_journal_head() == JOURNAL_SEQ_NULL);
    ++num_type_journal;
  } else {
    ++num_type_ool;
  }
  // do not increment count_close_*;

  // 只有已知时间才参与最老段时间的计算，缺少时间时也不能有样本权重。
  if (segment_info.modify_time != NULL_TIME) {
    modify_times.insert(segment_info.modify_time);
  } else {
    ceph_assert(segment_info.num_extents == 0);
  }

  // 使用统一段长封住旧段的全部写入空间。
  segment_info.init_closed(
      seq, type, category, generation, get_segment_size());
}

// 运行时分配同步改变段状态、写入流计数和可追加字节归属。
void segments_info_t::mark_open(
    segment_id_t segment, segment_seq_t seq, segment_type_t type,
    data_category_t category, rewrite_gen_t generation)
{
  LOG_PREFIX(segments_info_t::mark_open);
  auto& segment_info = segments[segment];
  INFO("opening {} {} {} {} {}, {}, "
       "num_segments(empty={}, opened={}, closed={})",
       segment, type, segment_seq_printer_t{seq},
       category, rewrite_gen_printer_t{generation},
       segment_info, num_empty, num_open, num_closed);
  // 只允许占用空段，不能覆盖仍待迁移的已封段。
  ceph_assert(segment_info.is_empty());
  ceph_assert(num_empty > 0);
  --num_empty;
  ++num_open;
  // 日志按序滚动，段外写入流无需与上一个日志段连续。
  if (type == segment_type_t::JOURNAL) {
    // 首段没有前驱，之后每次换段都要求旧日志段已关闭且序号相邻。
    if (journal_segment_id != NULL_SEG_ID) {
      auto& last_journal_segment = segments[journal_segment_id];
      ceph_assert(last_journal_segment.is_closed());
      ceph_assert(last_journal_segment.type == segment_type_t::JOURNAL);
      ceph_assert(last_journal_segment.seq + 1 == seq);
    }
    // 记住最新日志段，后续用它的段序号和写入终点构造提交位置。
    journal_segment_id = segment;

    // 分开维护仍打开的日志段、全部日志段和累计打开次数。
    ++num_in_journal_open;
    ++num_type_journal;
    ++count_open_journal;
  } else {
    // 段外分配只改变自身的用途计数。
    ++num_type_ool;
    ++count_open_ool;
  }
  // 整段从空段容量转入打开段余量，此时总可写空间不变。
  avail_bytes_in_open += get_segment_size();

  // 安装新的段身份并从零偏移开始计量。
  segment_info.set_open(seq, type, category, generation);
}

// 底层释放成功后把已封段重新纳入空段池。
void segments_info_t::mark_empty(
    segment_id_t segment)
{
  LOG_PREFIX(segments_info_t::mark_empty);
  auto& segment_info = segments[segment];
  INFO("releasing {}, {}, num_segments(empty={}, opened={}, closed={})",
       segment, segment_info,
       num_empty, num_open, num_closed);
  // 先取出旧用途，清空段信息后将无法区分日志段与段外段。
  ceph_assert(segment_info.is_closed());
  auto type = segment_info.type;
  assert(type != segment_type_t::NULL_SEG);
  ceph_assert(num_closed > 0);
  // 整段重新可分配，可写容量通过空段数自动增加。
  --num_closed;
  ++num_empty;
  // 按原用途减少存量并记录一次释放。
  if (type == segment_type_t::JOURNAL) {
    ceph_assert(num_type_journal > 0);
    --num_type_journal;
    ++count_release_journal;
  } else {
    ceph_assert(num_type_ool > 0);
    --num_type_ool;
    ++count_release_ool;
  }

  // 多个段可能具有相同修改时间，只移除当前段对应的一份样本。
  if (segment_info.modify_time != NULL_TIME) {
    auto to_erase = modify_times.find(segment_info.modify_time);
    ceph_assert(to_erase != modify_times.end());
    modify_times.erase(to_erase);
  } else {
    // 无时间样本的段无需从有序集合中删除条目。
    ceph_assert(segment_info.num_extents == 0);
  }

  // 所有依赖旧属性的账目更新完毕，才清除本轮身份。
  segment_info.set_empty();
}

// 封段时停止计算剩余可写空间，并固定用于评分的时间。
void segments_info_t::mark_closed(
    segment_id_t segment)
{
  LOG_PREFIX(segments_info_t::mark_closed);
  auto& segment_info = segments[segment];
  INFO("closing {}, {}, num_segments(empty={}, opened={}, closed={})",
       segment, segment_info,
       num_empty, num_open, num_closed);
  // 只允许打开段转为已封段，重复关闭会重复扣除余量。
  ceph_assert(segment_info.is_open());
  ceph_assert(num_open > 0);
  --num_open;
  ++num_closed;
  // 日志段关闭后仍可能受日志尾保护，只减少打开数。
  if (segment_info.type == segment_type_t::JOURNAL) {
    ceph_assert(num_in_journal_open > 0);
    --num_in_journal_open;
    ++count_close_journal;
  } else {
    ++count_close_ool;
  }
  // 即使段尾还有空隙，封段后也无法再利用这部分字节。
  ceph_assert(get_segment_size() >= segment_info.written_to);
  auto seg_avail_bytes = get_segment_size() - segment_info.written_to;
  ceph_assert(avail_bytes_in_open >= (std::size_t)seg_avail_bytes);
  avail_bytes_in_open -= seg_avail_bytes;

  // 把最终修改时间加入有序集合，后续释放时按同一值移除。
  if (segment_info.modify_time != NULL_TIME) {
    modify_times.insert(segment_info.modify_time);
  } else {
    ceph_assert(segment_info.num_extents == 0);
  }

  // 保留关闭时分配器上报的真实偏移，避免把舍弃的段尾空隙计入写入进度。
  segment_info.set_closed();
}

// 按分配器报告的绝对地址更新段内写入终点。
void segments_info_t::update_written_to(
    segment_type_t type,
    paddr_t offset)
{
  LOG_PREFIX(segments_info_t::update_written_to);
  // 从分段地址拆出物理段号，偏移只在该段内有效。
  auto& saddr = offset.as_seg_paddr();
  auto& segment_info = segments[saddr.get_segment_id()];
  // 已封段的余量已扣完，迟到的更新会破坏总账，直接终止。
  if (!segment_info.is_open()) {
    ERROR("segment is not open, not updating, type={}, offset={}, {}",
          type, offset, segment_info);
    ceph_abort();
  }

  // 分配器在发起设备写入前就上报终点，允许到达段尾，但不能越界或回退。
  auto new_written_to = saddr.get_segment_off();
  ceph_assert(new_written_to <= get_segment_size());
  if (segment_info.written_to > new_written_to) {
    ERROR("written_to should not decrease! type={}, offset={}, {}",
          type, offset, segment_info);
    ceph_abort();
  }

  DEBUG("type={}, offset={}, {}", type, offset, segment_info);
  // 校验写入流用途后只扣新增的字节，重复上报同一位置不会再扣。
  ceph_assert(type == segment_info.type);
  auto avail_deduction = new_written_to - segment_info.written_to;
  ceph_assert(avail_bytes_in_open >= (std::size_t)avail_deduction);
  avail_bytes_in_open -= avail_deduction;
  // 保存本次终点作为下一次差量计算的起点。
  segment_info.written_to = new_written_to;
}

std::ostream &operator<<(std::ostream &os, const segments_info_t &infos)
{
  return os << "segments("
            << "empty=" << infos.get_num_empty()
            << ", open=" << infos.get_num_open()
            << ", closed=" << infos.get_num_closed()
            << ", type_journal=" << infos.get_num_type_journal()
            << ", type_ool=" << infos.get_num_type_ool()
            << ", total=0x" << std::hex << infos.get_total_bytes() << "B"
            << ", available=0x" << infos.get_available_bytes() << "B"
            << ", unavailable=0x" << infos.get_unavailable_bytes() << "B" << std::dec
            << ", available_ratio=" << infos.get_available_ratio()
            << ", submitted_head=" << infos.get_submitted_journal_head()
            << ", time_bound=" << sea_time_point_printer_t{infos.get_time_bound()}
            << ")";
}

// 校验日志窗口与单轮、单事务预算能否同时成立。
void JournalTrimmerImpl::config_t::validate() const
{
  // 回退距离必须可由设备偏移表示，两个启动阈值都要早于阻塞上限。
  ceph_assert(max_journal_bytes <= DEVICE_OFF_MAX);
  ceph_assert(max_journal_bytes > target_journal_dirty_bytes);
  // 常规裁剪要求脏窗口严格超过启动阈值，即使两个阈值相等也有可裁剪的余量。
  ceph_assert(target_journal_dirty_bytes >= min_journal_dirty_bytes);
  ceph_assert(target_journal_dirty_bytes > rewrite_dirty_bytes_per_cycle);
  ceph_assert(max_journal_bytes > target_journal_alloc_bytes);
  // 至少允许一笔非零重写预算，并给反向映射合并留下空间。
  ceph_assert(rewrite_dirty_bytes_per_trans > 0);
  ceph_assert(rewrite_dirty_bytes_per_cycle >=
    rewrite_dirty_bytes_per_trans);
  ceph_assert(max_backref_bytes_per_cycle > 0);
}

// 按日志所在设备的一次滚动跨度换算默认字节阈值。
JournalTrimmerImpl::config_t
JournalTrimmerImpl::config_t::get_default(
  std::size_t roll_size, backend_type_t type)
{
  assert(roll_size);
  std::size_t target_dirty_bytes = 0;
  std::size_t target_alloc_bytes = 0;
  std::size_t min_dirty_bytes = 0;
  std::size_t max_journal_bytes = 0;
  // 分段日志以段长为单位，脏日志超过十四段时启动，至少保留十二段的目标窗口。
  if (type == backend_type_t::SEGMENTED) {
    min_dirty_bytes = 12 * roll_size;
    target_alloc_bytes = 2 * roll_size;
    target_dirty_bytes = 14 * roll_size;
    max_journal_bytes = 16 * roll_size;
  } else {
    // 环形日志以整个记录区为一圈，最大窗口取半圈。
    assert(type == backend_type_t::RANDOM_BLOCK);
    min_dirty_bytes = roll_size / 4;
    target_alloc_bytes = roll_size / 4;
    target_dirty_bytes = roll_size / 3;
    max_journal_bytes = roll_size / 2;
  }
  // 两种后端共用按字节设置的重写和反向映射预算。
  return config_t{
    target_dirty_bytes,
    target_alloc_bytes,
    min_dirty_bytes,
    max_journal_bytes,
    1<<26,// rewrite_dirty_bytes_per_cycle, 64MB
    1<<17,// rewrite_dirty_bytes_per_trans, 128KB
    1<<24 // max_backref_bytes_per_cycle, 16MB
  };
}

JournalTrimmerImpl::config_t
JournalTrimmerImpl::config_t::get_test(
  std::size_t roll_size, backend_type_t type)
{
  assert(roll_size);
  std::size_t target_dirty_bytes = 0;
  std::size_t target_alloc_bytes = 0;
  std::size_t min_dirty_bytes = 0;
  std::size_t max_journal_bytes = 0;
  if (type == backend_type_t::SEGMENTED) {
    min_dirty_bytes = 2 * roll_size;
    target_alloc_bytes = 2 * roll_size;
    target_dirty_bytes = 3 * roll_size;
    max_journal_bytes = 4 * roll_size;
  } else {
    assert(type == backend_type_t::RANDOM_BLOCK);
    min_dirty_bytes = roll_size / 36;
    target_alloc_bytes = roll_size / 4;
    target_dirty_bytes = roll_size / 24;
    max_journal_bytes = roll_size / 2;
  }
  return config_t{
    target_dirty_bytes,
    target_alloc_bytes,
    min_dirty_bytes,
    max_journal_bytes,
    (target_dirty_bytes > 1<<26)
      ? 1<<25
      : target_dirty_bytes / 2, // rewrite_dirty_bytes_per_cycle
    1<<17,// rewrite_dirty_bytes_per_trans, 128KB
    1<<24 // max_backref_bytes_per_cycle, 16MB
  };
}

// 绑定日志后端和滚动边界，初始没有在途的内联预留。
JournalTrimmerImpl::JournalTrimmerImpl(
  store_index_t store_index,
  BackrefManager &backref_manager,
  config_t config,
  backend_type_t type,
  device_off_t roll_start,
  device_off_t roll_size,
  bool tail_include_alloc)
  : JournalTrimmer(tail_include_alloc),
    backref_manager(backref_manager),
    config(config),
    backend_type(type),
    roll_start(roll_start),
    roll_size(roll_size),
    reserved_usage(0)
{
  // 先校验裁剪预算和地址范围，后续所有跨段或回绕计算都依赖它们。
  config.validate();
  ceph_assert(roll_start >= 0);
  ceph_assert(roll_size > 0);
  register_metrics(store_index);
}

// 打开日志时用起始位置初始化日志头，之后由提交回调用记录起点推进。
void JournalTrimmerImpl::set_journal_head(journal_seq_t head)
{
  LOG_PREFIX(JournalTrimmerImpl::set_journal_head);

  // 已发布的头不能回退，也不能落在任一已知尾之前。
  ceph_assert(head != JOURNAL_SEQ_NULL);
  ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
              head >= journal_head);
  ceph_assert(journal_alloc_tail == JOURNAL_SEQ_NULL ||
              head >= journal_alloc_tail);
  ceph_assert(journal_dirty_tail == JOURNAL_SEQ_NULL ||
              head >= journal_dirty_tail);

  // 交换后成员保存新位置，局部参数保留旧位置供比较。
  std::swap(journal_head, head);
  if (journal_head.segment_seq == head.segment_seq) {
    DEBUG("journal_head {} => {}, {}",
          head, journal_head, stat_printer_t{*this, false});
  } else {
    INFO("journal_head {} => {}, {}",
          head, journal_head, stat_printer_t{*this, false});
  }
  // 头前移可能使日志超过目标窗口，通知后台重新判断。
  background_callback->maybe_wake_background();
}

// 记录刚打开的日志段序号，此时新段可以还没有提交记录。
void JournalTrimmerImpl::set_journal_head_sequence(
  segment_seq_t seq)
{
  // 若已有提交位置，新段必须紧接其所在段。
  if (journal_head != JOURNAL_SEQ_NULL) {
    ceph_assert(seq == journal_head.segment_seq + 1);
  }
  // 同时约束连续两次开段，防止跳号导致受保护段数失真。
  if (journal_head_seq != NULL_SEG_SEQ) {
    ceph_assert(seq == journal_head_seq + 1);
  }
  journal_head_seq = seq;
}

// 分别发布脏区间和反向映射仍需保留的最早日志位置。
void JournalTrimmerImpl::update_journal_tails(
  journal_seq_t dirty_tail,
  journal_seq_t alloc_tail)
{
  LOG_PREFIX(JournalTrimmerImpl::update_journal_tails);

  // 最老脏区间的序号尚未确定时传入空序号，保留原脏尾。
  if (dirty_tail != JOURNAL_SEQ_NULL) {
    ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
                journal_head >= dirty_tail);
    // 尾回退意味着可能重新依赖已允许回收的日志，不能继续运行。
    if (journal_dirty_tail != JOURNAL_SEQ_NULL &&
        journal_dirty_tail > dirty_tail) {
      ERROR("journal_dirty_tail {} => {} is backwards!",
            journal_dirty_tail, dirty_tail);
      ceph_abort();
    }
    // 仅在通过单调性检查后替换脏尾。
    std::swap(journal_dirty_tail, dirty_tail);
    if (journal_dirty_tail.segment_seq == dirty_tail.segment_seq) {
      DEBUG("journal_dirty_tail {} => {}, {}",
            dirty_tail, journal_dirty_tail, stat_printer_t{*this, false});
    } else {
      INFO("journal_dirty_tail {} => {}, {}",
            dirty_tail, journal_dirty_tail, stat_printer_t{*this, false});
    }
  }

  // 只有需要保留分配记录的配置才接受有效的分配尾。
  if (tail_include_alloc && alloc_tail != JOURNAL_SEQ_NULL) {
    ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
                journal_head >= alloc_tail);
    // 分配尾也不能退回到此前已经裁掉的范围。
    if (journal_alloc_tail != JOURNAL_SEQ_NULL &&
        journal_alloc_tail > alloc_tail) {
      ERROR("journal_alloc_tail {} => {} is backwards!",
            journal_alloc_tail, alloc_tail);
      ceph_abort();
    }
    // 独立更新分配尾，实际保留范围仍由较早的有效尾决定。
    std::swap(journal_alloc_tail, alloc_tail);
    if (journal_alloc_tail.segment_seq == alloc_tail.segment_seq) {
      DEBUG("journal_alloc_tail {} => {}, {}",
            alloc_tail, journal_alloc_tail, stat_printer_t{*this, false});
    } else {
      INFO("journal_alloc_tail {} => {}, {}",
            alloc_tail, journal_alloc_tail, stat_printer_t{*this, false});
    }
  }

  // 尾推进可能使旧日志段可回收，也可能解除前台日志空间限制。
  background_callback->maybe_wake_background();
  background_callback->maybe_wake_blocked_io();
}

// 从已提交头回退最大窗口，得到用于判断是否阻塞的尾界限。
journal_seq_t JournalTrimmerImpl::get_tail_limit() const
{
  assert(background_callback->is_ready());
  // 按日志布局回退，若越过最早序号则由偏移运算返回最小日志位置。
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.max_journal_bytes),
      roll_start,
      roll_size);
  return ret;
}

journal_seq_t JournalTrimmerImpl::get_dirty_tail_min_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.min_journal_dirty_bytes),
      roll_start,
      roll_size);
  return ret;
}

// 把本轮可裁剪字节数换成固定的脏尾终点。
journal_seq_t JournalTrimmerImpl::get_dirty_tail_target_per_cycle() const
{
  assert(background_callback->is_ready());
  // 先计算当前脏窗口，裁剪额度不得超过这个跨度。
  auto journal_dirty_bytes = get_journal_dirty_bytes();
  assert(journal_dirty_bytes >= get_dirty_bytes_to_trim());
  // 从头回退裁剪后应保留的长度，等价于从脏尾前进本轮额度。
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(
	journal_dirty_bytes - get_dirty_bytes_to_trim()),
      roll_start,
      roll_size);
  return ret;
}

// 脏尾落在该位置之前才需要启动常规脏数据重写。
journal_seq_t JournalTrimmerImpl::get_dirty_tail_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.target_journal_dirty_bytes),
      roll_start,
      roll_size);
  return ret;
}

// 以分配日志的独立窗口限制本次合并可处理的序号。
journal_seq_t JournalTrimmerImpl::get_alloc_tail_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.target_journal_alloc_bytes),
      roll_start,
      roll_size);
  return ret;
}

std::size_t JournalTrimmerImpl::get_dirty_journal_size() const
{
  if (!background_callback->is_ready()) {
    return 0;
  }
  auto ret = journal_head.relative_to(
      backend_type,
      journal_dirty_tail,
      roll_start,
      roll_size);
  ceph_assert(ret >= 0);
  return static_cast<std::size_t>(ret);
}

std::size_t JournalTrimmerImpl::get_alloc_journal_size() const
{
  if (!background_callback->is_ready() ||
      !tail_include_alloc) {
    return 0;
  }
  auto ret = journal_head.relative_to(
      backend_type,
      journal_alloc_tail,
      roll_start,
      roll_size);
  ceph_assert(ret >= 0);
  return static_cast<std::size_t>(ret);
}

// 两类裁剪可以同时发起，各笔写事务仍共用一个写许可，整轮要等两条路径都结束。
seastar::future<> JournalTrimmerImpl::trim(bool force) {
  return seastar::when_all(
    [this, force] {
      // 强制模式绕过分配尾的启动判断，仍受合并函数内部预算限制。
      if (force || should_trim_alloc()) {
        return trim_alloc(
        ).handle_error(
          // 写事务之外剩余的错误在此按异常终止，不能当作裁剪成功。
          crimson::ct_error::assert_all(
            "encountered invalid error in trim_alloc"
          )
        );
      } else {
        return seastar::now();
      }
    },
    [this, force] {
      // 脏尾单独判断，强制进入也会在达到本轮终点时停止。
      if (force || should_start_trim_dirty()) {
        return trim_dirty(
        ).handle_error(
          crimson::ct_error::assert_all(
            "encountered invalid error in trim_dirty"
          )
        );
      } else {
        return seastar::now();
      }
    }
  ).discard_result();
}

// 用一笔后台写事务把缓存的反向映射变更合入树中。
JournalTrimmerImpl::trim_ertr::future<>
JournalTrimmerImpl::trim_alloc()
{
  LOG_PREFIX(JournalTrimmerImpl::trim_alloc);
  assert(background_callback->is_ready());

  // 按分片登记一次裁剪和一项在途后台工作。
  auto& shard_stats = extent_callback->get_shard_stats();
  ++(shard_stats.trim_alloc_num);
  ++(shard_stats.pending_bg_num);

  // 写者持有独占许可，遇到 EAGAIN 属于契约错误，不会在此重试。
  return run_writer_once([this, FNAME, &shard_stats] {
    ++(shard_stats.repeat_trim_alloc_num);

    // 以分配裁剪来源创建事务，不让批量扫描挤占普通读缓存。
    return extent_callback->with_transaction_intr(
      Transaction::src_t::TRIM_ALLOC,
      "trim_alloc",
      CACHE_HINT_NOCACHE,
      [this, FNAME](auto &t)
    {
      // 获得写许可后再按当前日志头计算合并上界。
      auto target = get_alloc_tail_target();
      DEBUGT("start, alloc_tail={}, target={}",
             t, journal_alloc_tail, target);
      // 合并序号不晚于目标的整组变更，只在组间检查新建节点的字节预算。
      return backref_manager.merge_cached_backrefs(
        t,
        target,
        config.max_backref_bytes_per_cycle
      ).si_then([this, FNAME, &t](auto trim_alloc_to)
        -> ExtentCallbackInterface::submit_transaction_direct_iertr::future<>
      {
        DEBUGT("trim_alloc_to={}", t, trim_alloc_to);
        // 仅提交实际合并到的序号，提交准备阶段据此清除对应缓存记录。
        if (trim_alloc_to != JOURNAL_SEQ_NULL) {
          return extent_callback->submit_transaction_direct(
            t, std::make_optional<journal_seq_t>(trim_alloc_to));
        }
        // 没有可合并的序号时直接完成，省去空提交。
        return seastar::now();
      });
    });
  }).finally([this, FNAME, &shard_stats] {
    DEBUG("finish, alloc_tail={}", journal_alloc_tail);

    // 无论是否提交或返回错误，都要归还本次后台在途计数。
    assert(shard_stats.pending_bg_num);
    --(shard_stats.pending_bg_num);
  });
}

// 分多笔事务重写阻挡脏尾的区间，直到已发布的脏尾达到本轮目标。
JournalTrimmerImpl::trim_ertr::future<>
JournalTrimmerImpl::trim_dirty()
{
  LOG_PREFIX(JournalTrimmerImpl::trim_dirty);
  assert(background_callback->is_ready());

  auto& shard_stats = extent_callback->get_shard_stats();
  ++(shard_stats.trim_dirty_num);

  // 在循环外固定目标，避免重写自身产生的新日志不断拉远终点。
  auto target = get_dirty_tail_target_per_cycle();
  return ::crimson::repeat([this, FNAME, &shard_stats, target] {
    // 每笔事务前重新读取脏尾，其他提交也可能已使它越过目标。
    if (should_stop_trim_dirty(target)) {
      return trim_ertr::make_ready_future<
	seastar::stop_iteration>(seastar::stop_iteration::yes);
    }
    // 在途计数覆盖本笔写许可等待和提交，下一笔重新计数。
    ++(shard_stats.pending_bg_num);
    // 每轮只执行一次写事务，循环推进依赖提交后的尾更新。
    return run_writer_once([this, FNAME, &shard_stats, target] {
      ++(shard_stats.repeat_trim_dirty_num);

      // 以脏数据裁剪来源进入写者队列。
      return extent_callback->with_transaction_intr(
	Transaction::src_t::TRIM_DIRTY,
	"trim_dirty",
	CACHE_HINT_NOCACHE,
	[this, FNAME, target](auto &t)
      {
	DEBUGT("start, dirty_tail={}, target={}",
	       t, journal_dirty_tail, target);
	// 只取首次变脏位置早于目标的完整区间，最后一个区间可能使本批超过预算。
	return extent_callback->get_next_dirty_extents(
	  t,
	  target,
	  config.rewrite_dirty_bytes_per_trans
	).si_then([this, FNAME, &t](auto dirty_list) {
	  DEBUGT("rewrite {} dirty extents", t, dirty_list.size());
	  // 持有候选引用直到整个异步遍历结束。
	  return seastar::do_with(
	    std::move(dirty_list),
	    [this, &t](auto &dirty_list)
	  {
	    // 顺序把每个区间的改动加入同一笔事务。
	    return trans_intr::do_for_each(
	      dirty_list,
	      [this, &t](auto &e) {
              // 先移除可能存在的影子副本，再安排该区间重写。
              return extent_callback->maybe_remove_shadow(t, *e
              ).si_then([this, &t, e] {
	        // 使用初始代次和空时间，交给事务管理器处理脏区间的放置。
	        return extent_callback->rewrite_extent(
		  t, e, INIT_GENERATION, NULL_TIME);
              });
	    });
	  });
	}).si_then([this, &t] {
	  // 直接提交不再申请前台空间，提交回调依据缓存中最老的脏记录更新尾。
	  return extent_callback->submit_transaction_direct(t);
	});
      });
    }).safe_then([] {
      // 成功后回到循环顶端检查进度，错误则沿返回链传播。
      return seastar::stop_iteration::no;
    }).finally([this, FNAME, &shard_stats] {
      DEBUG("finish, dirty_tail={}", journal_dirty_tail);

      // 成功和失败路径都要扣除这一笔在途工作。
      assert(shard_stats.pending_bg_num);
      --(shard_stats.pending_bg_num);
      return seastar::stop_iteration::no;
    });
  });
}

void JournalTrimmerImpl::register_metrics(store_index_t store_index)
{
  namespace sm = seastar::metrics;
  metrics.add_group("journal_trimmer", {
    sm::make_counter("dirty_journal_bytes",
                     [this] { return get_dirty_journal_size(); },
                     sm::description("the size of the journal for dirty extents"),
                     {sm::label_instance("shard_store_index",
                                         std::to_string(store_index))}),
    sm::make_counter("alloc_journal_bytes",
                     [this] { return get_alloc_journal_size(); },
                     sm::description("the size of the journal for alloc info"),
                     {sm::label_instance("shard_store_index",
                                         std::to_string(store_index))}),
  });
}

std::ostream &operator<<(
    std::ostream &os, const JournalTrimmerImpl::stat_printer_t &stats)
{
  os << "JournalTrimmer(";
  if (stats.trimmer.background_callback->is_ready()) {
    os << "should_block_io_on_trim=" << stats.trimmer.should_block_io_on_trim()
       << ", should_(trim_dirty=" << stats.trimmer.should_start_trim_dirty()
       << ", trim_alloc=" << stats.trimmer.should_trim_alloc() << ")";
  } else {
    os << "not-ready";
  }
  if (stats.detailed) {
    os << ", journal_head=" << stats.trimmer.get_journal_head()
       << ", alloc_tail=" << stats.trimmer.get_alloc_tail()
       << ", dirty_tail=" << stats.trimmer.get_dirty_tail();
    if (stats.trimmer.background_callback->is_ready()) {
      os << ", alloc_tail_target=" << stats.trimmer.get_alloc_tail_target()
         << ", dirty_tail_min_target=" << stats.trimmer.get_dirty_tail_min_target()
	 << ", dirty_tail_target=" << stats.trimmer.get_dirty_tail_target()
         << ", tail_limit=" << stats.trimmer.get_tail_limit();
    }
  }
  os << ")";
  return os;
}

bool SpaceTrackerSimple::equals(const SpaceTrackerI &_other) const
{
  LOG_PREFIX(SpaceTrackerSimple::equals);
  const auto &other = static_cast<const SpaceTrackerSimple&>(_other);

  if (other.live_bytes_by_segment.size() != live_bytes_by_segment.size()) {
    ERROR("different segment counts, bug in test");
    assert(0 == "segment counts should match");
    return false;
  }

  bool all_match = true;
  for (auto i = live_bytes_by_segment.begin(), j = other.live_bytes_by_segment.begin();
       i != live_bytes_by_segment.end(); ++i, ++j) {
    if (i->second.live_bytes != j->second.live_bytes) {
      all_match = false;
      DEBUG("segment_id {} live bytes mismatch *this: {}, other: {}",
            i->first, i->second.live_bytes, j->second.live_bytes);
    }
  }
  return all_match;
}

int64_t SpaceTrackerDetailed::SegmentMap::allocate(
  device_segment_id_t segment,
  segment_off_t offset,
  extent_len_t len,
  const extent_len_t block_size)
{
  LOG_PREFIX(SegmentMap::allocate);
  assert(offset % block_size == 0);
  assert(len % block_size == 0);

  const auto b = (offset / block_size);
  const auto e = (offset + len) / block_size;

  bool error = false;
  for (auto i = b; i < e; ++i) {
    if (bitmap[i]) {
      if (!error) {
        ERROR("found allocated in {}, 0x{:x}~0x{:x}", segment, offset, len);
	error = true;
      }
      DEBUG("block 0x{:x}B allocated", i * block_size);
    }
    bitmap[i] = true;
  }
  return update_usage(len);
}

int64_t SpaceTrackerDetailed::SegmentMap::release(
  device_segment_id_t segment,
  segment_off_t offset,
  extent_len_t len,
  const extent_len_t block_size)
{
  LOG_PREFIX(SegmentMap::release);
  assert(offset % block_size == 0);
  assert(len % block_size == 0);

  const auto b = (offset / block_size);
  const auto e = (offset + len) / block_size;

  bool error = false;
  for (auto i = b; i < e; ++i) {
    if (!bitmap[i]) {
      if (!error) {
	ERROR("found unallocated in {}, 0x{:x}~0x{:x}", segment, offset, len);
	error = true;
      }
      DEBUG("block 0x{:x}B unallocated", i * block_size);
    }
    bitmap[i] = false;
  }
  return update_usage(-(int64_t)len);
}

bool SpaceTrackerDetailed::equals(const SpaceTrackerI &_other) const
{
  LOG_PREFIX(SpaceTrackerDetailed::equals);
  const auto &other = static_cast<const SpaceTrackerDetailed&>(_other);

  if (other.segment_usage.size() != segment_usage.size()) {
    ERROR("different segment counts, bug in test");
    assert(0 == "segment counts should match");
    return false;
  }

  bool all_match = true;
  for (auto i = segment_usage.begin(), j = other.segment_usage.begin();
       i != segment_usage.end(); ++i, ++j) {
    if (i->second.get_usage() != j->second.get_usage()) {
      all_match = false;
      ERROR("segment_id {} live bytes mismatch *this: {}, other: {}",
            i->first, i->second.get_usage(), j->second.get_usage());
    }
  }
  return all_match;
}

void SpaceTrackerDetailed::SegmentMap::dump_usage(extent_len_t block_size) const
{
  LOG_PREFIX(SegmentMap::dump_usage);
  INFO("dump start");
  for (unsigned i = 0; i < bitmap.size(); ++i) {
    if (bitmap[i]) {
      LOCAL_LOGGER.info("    0x{:x}B still live", i * block_size);
    }
  }
}

void SpaceTrackerDetailed::dump_usage(segment_id_t id) const
{
  LOG_PREFIX(SpaceTrackerDetailed::dump_usage);
  INFO("{}", id);
  segment_usage[id].dump_usage(
    block_size_by_segment_manager[id.device_id()]);
}

void SpaceTrackerSimple::dump_usage(segment_id_t id) const
{
  LOG_PREFIX(SpaceTrackerSimple::dump_usage);
  INFO("id: {}, live_bytes: 0x{:x}",
       id, live_bytes_by_segment[id].live_bytes);
}

std::ostream &operator<<(
    std::ostream &os, const AsyncCleaner::stat_printer_t &stats)
{
  stats.cleaner.print(os, stats.detailed);
  return os;
}

// 接管本层段管理器组，借用反向映射管理器和段外序号分配器。
SegmentCleaner::SegmentCleaner(
  store_index_t store_index,
  config_t config,
  SegmentManagerGroupRef&& sm_group,
  BackrefManager &backref_manager,
  SegmentSeqAllocator &segment_seq_allocator,
  rewrite_gen_t max_rewrite_generation,
  bool detailed,
  bool is_cold)
  : store_index(store_index),
    detailed(detailed),
    is_cold(is_cold),
    config(config),
    sm_group(std::move(sm_group)),
    backref_manager(backref_manager),
    ool_segment_seq_allocator(segment_seq_allocator),
    max_rewrite_generation(max_rewrite_generation)
{
  LOG_PREFIX(SegmentCleaner::SegmentCleaner);
  // 每个清理器构造时选定评分公式，后续各轮按同一规则比较候选段。
  auto formula = crimson::common::get_conf<std::string>(
    "seastore_segment_cleaner_gc_formula");
  INFO("gc_formula={}, max_rewrite_generation={}",
    formula, max_rewrite_generation);
  // 贪心策略只看空闲比例，另外两种策略还考虑修改时间。
  if (formula == "greedy") {
    gc_formula = gc_formula_t::GREEDY;
  } else if (formula == "cost_benefit") {
    gc_formula = gc_formula_t::COST_BENEFIT;
  } else {
    // 剩余配置应为按相对年龄计算收益的策略。
    assert(formula == "benefit");
    gc_formula = gc_formula_t::BENEFIT;
  }
  // 检查硬限制低于常规回收阈值，并保证每轮能推进扫描位置。
  config.validate();
}

void SegmentCleaner::register_metrics()
{
  namespace sm = seastar::metrics;
  stats.segment_util.buckets.resize(UTIL_BUCKETS);
  std::size_t i;
  for (i = 0; i < UTIL_BUCKETS; ++i) {
    stats.segment_util.buckets[i].upper_bound = ((double)(i + 1)) / 10;
    stats.segment_util.buckets[i].count = 0;
  }
  // NOTE: by default the segments are empty
  i = get_bucket_index(UTIL_STATE_EMPTY);
  stats.segment_util.buckets[i].count = segments.get_num_segments();

  std::string prefix;
  if (is_cold) {
    prefix.append("cold_");
  }
  prefix.append("segment_cleaner");

  metrics.add_group(prefix, {
    sm::make_counter("segments_number",
		     [this] { return segments.get_num_segments(); },
		     sm::description("the number of segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segment_size",
		     [this] { return segments.get_segment_size(); },
		     sm::description("the bytes of a segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_in_journal",
		     [this] { return get_segments_in_journal(); },
		     sm::description("the number of segments in journal"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_type_journal",
		     [this] { return segments.get_num_type_journal(); },
		     sm::description("the number of segments typed journal"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_type_ool",
		     [this] { return segments.get_num_type_ool(); },
		     sm::description("the number of segments typed out-of-line"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_open",
		     [this] { return segments.get_num_open(); },
		     sm::description("the number of open segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_empty",
		     [this] { return segments.get_num_empty(); },
		     sm::description("the number of empty segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_closed",
		     [this] { return segments.get_num_closed(); },
		     sm::description("the number of closed segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("segments_count_open_journal",
		     [this] { return segments.get_count_open_journal(); },
		     sm::description("the count of open journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_open_ool",
		     [this] { return segments.get_count_open_ool(); },
		     sm::description("the count of open ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_release_journal",
		     [this] { return segments.get_count_release_journal(); },
		     sm::description("the count of release journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_release_ool",
		     [this] { return segments.get_count_release_ool(); },
		     sm::description("the count of release ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_close_journal",
		     [this] { return segments.get_count_close_journal(); },
		     sm::description("the count of close journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_close_ool",
		     [this] { return segments.get_count_close_ool(); },
		     sm::description("the count of close ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("total_bytes",
		     [this] { return segments.get_total_bytes(); },
		     sm::description("the size of the space"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("available_bytes",
		     [this] { return segments.get_available_bytes(); },
		     sm::description("the size of the space is available"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_unreclaimable_bytes",
		     [this] { return get_unavailable_unreclaimable_bytes(); },
		     sm::description("the size of the space is unavailable and unreclaimable"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_reclaimable_bytes",
		     [this] { return get_unavailable_reclaimable_bytes(); },
		     sm::description("the size of the space is unavailable and reclaimable"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("used_bytes", stats.used_bytes,
		     sm::description("the size of the space occupied by live extents"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_unused_bytes",
		     [this] { return get_unavailable_unused_bytes(); },
		     sm::description("the size of the space is unavailable and not alive"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("projected_count", stats.projected_count,
		    sm::description("the number of projected usage reservations"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("projected_used_bytes_sum", stats.projected_used_bytes_sum,
		    sm::description("the sum of the projected usage in bytes"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("reclaimed_bytes", stats.reclaimed_bytes,
		     sm::description("rewritten bytes due to reclaim"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("reclaimed_segment_bytes", stats.reclaimed_segment_bytes,
		     sm::description("rewritten bytes due to reclaim"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_journal_used_bytes", stats.closed_journal_used_bytes,
		     sm::description("used bytes when close a journal segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_journal_total_bytes", stats.closed_journal_total_bytes,
		     sm::description("total bytes of closed journal segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_ool_used_bytes", stats.closed_ool_used_bytes,
		     sm::description("used bytes when close a ool segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_ool_total_bytes", stats.closed_ool_total_bytes,
		     sm::description("total bytes of closed ool segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_gauge("available_ratio",
                   [this] { return segments.get_available_ratio(); },
                   sm::description("ratio of available space to total space"),
                   {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_gauge("reclaim_ratio",
                   [this] { return get_reclaim_ratio(); },
                   sm::description("ratio of reclaimable space to unavailable space"),
                   {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_histogram("segment_utilization_distribution",
		       [this]() -> seastar::metrics::histogram& {
		         return stats.segment_util;
		       },
		       sm::description("utilization distribution of all segments"),
           {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

// 给段分配器挑选第一个空段并登记为打开，设备打开由调用方继续执行。
segment_id_t SegmentCleaner::allocate_segment(
    segment_seq_t seq,
    segment_type_t type,
    data_category_t category,
    rewrite_gen_t generation)
{
  LOG_PREFIX(SegmentCleaner::allocate_segment);
  assert(seq != NULL_SEG_SEQ);
  // 只有承载日志的设备层才绑定裁剪器，其他层只能分配段外段。
  ceph_assert(type == segment_type_t::OOL ||
              trimmer != nullptr); // segment_type_t::JOURNAL
  // 遍历本层各设备的物理段，已封段即使存活量为零也不能直接复用。
  for (auto it = segments.begin();
       it != segments.end();
       ++it) {
    auto seg_id = it->first;
    auto& segment_info = it->second;
    if (segment_info.is_empty()) {
      // 先记录空段所属分桶，再检查写入代次是否适用于该层。
      auto old_usage = calc_utilization(seg_id);
      ceph_assert(is_rewrite_generation(generation, max_rewrite_generation));
      // 在返回段号前同步占用该段，避免下一次分配再次选中。
      segments.mark_open(seg_id, seq, type, category, generation);
      // 日志段一经打开就计入保护范围，无需等待首笔记录提交。
      if (type == segment_type_t::JOURNAL) {
        assert(trimmer != nullptr);
        trimmer->set_journal_head_sequence(seq);
      }
      // 通知后台复查空间压力，并把该段从空段桶转入打开段桶。
      background_callback->maybe_wake_background();
      auto new_usage = calc_utilization(seg_id);
      adjust_segment_util(old_usage, new_usage);
      INFO("opened, {}", stat_printer_t{*this, false});
      return seg_id;
    }
  }
  // 遍历后没有可用段会终止进程，此接口不返回可重试的空间不足错误。
  ERROR("out of space with {} {} {} {}",
        type, segment_seq_printer_t{seq}, category,
        rewrite_gen_printer_t{generation});
  ceph_abort_msg("seastore device size setting is too small");
  return NULL_SEG_ID;
}

// 根据近期同时打开的段数和在途预留峰值调整回收及阻塞阈值。
void SegmentCleaner::maybe_adjust_thresholds()
{
  // Sample current open-segment count into the window peak each call.
  // 每次调用都采样，未到重算时间时也保留本窗口的最高值。
  peak_open_segments_window = std::max(
      peak_open_segments_window, segments.get_num_open());

  // Only recompute hard_limit every 30s.
  LOG_PREFIX(SegmentCleaner::maybe_adjust_thresholds);
  auto now = seastar::lowres_clock::now();
  double elapsed_sec = 0.0;
  // 首次调用立即计算，此后按实际经过的秒数限制更新频率。
  if (adaptive_last_time != seastar::lowres_clock::time_point{}) {
    elapsed_sec = std::chrono::duration<double>(
        now - adaptive_last_time).count();
    // 不足三十秒就沿用原阈值，窗口峰值继续积累。
    if (elapsed_sec < 30.0) {
      return;
    }
  }
  adaptive_last_time = now;
  double old_hard_limit = config.available_ratio_hard_limit;
  double old_gc_max = config.available_ratio_gc_max;

  // Architectural floor: named writers (journal + hot/cold gens + metadata).
  // 热层与冷层的代次数再加日志和元数据写入流，作为最低估算。
  auto hot = crimson::common::get_conf<uint64_t>(
      "seastore_cache_device_generations");
  auto cold = crimson::common::get_conf<uint64_t>(
      "seastore_data_device_generations");
  std::size_t named_writers = hot + cold + 2;
  std::size_t seg_size = segments.get_segment_size();
  std::size_t total_bytes = segments.get_total_bytes();
  // 缺少有效容量时无法把一个段折算成空间比例。
  if (total_bytes == 0 || seg_size == 0) {
    return;
  }

  // 后续的安全余量以整段为单位，分母取本层总字节数。
  double segment_ratio =
      static_cast<double>(seg_size) /
      static_cast<double>(total_bytes);

  // hard_limit = (max(peak, named) + 1) * segment_ratio. "+1" is the minimum
  // safety unit: allow one more open segment than ever observed.
  // 在观测峰值和配置估算中取较大者，再为滚段留出一个段。
  std::size_t observed_peak =
      std::max<std::size_t>(peak_open_segments_window, named_writers);
  double new_hard_limit =
      static_cast<double>(observed_peak + 1) * segment_ratio;

  // 硬限制按写入流需求设下限，同时最高限制在总容量的百分之九十五。
  double crash_floor =
      static_cast<double>(named_writers) * segment_ratio;
  crash_floor = std::min(crash_floor, 0.95);
  new_hard_limit = std::min(std::max(new_hard_limit, crash_floor), 0.95);

  // Apply lazy decay covering elapsed time (allows gc_max to gradually fall
  // when workload eases) so peaks fade even when the background process was
  // idle and this hook went uncalled for many cycles.
  // 每经过三十秒将历史峰值乘以 0.995，后台空闲时间也计入衰减。
  if (elapsed_sec > 0.0) {
    peak_projected_used_decayed *= std::pow(0.995, elapsed_sec / 30.0);
  }

  // gc_max decays halfway each window toward (hard_limit + recent peak burst).
  // 把突发预留的字节峰值换成额外的可用空间比例。
  double burst_floor_ratio =
      peak_projected_used_decayed /
      static_cast<double>(total_bytes);
  double target_gc_max = new_hard_limit + burst_floor_ratio;
  double decayed_gc_max =
      (config.available_ratio_gc_max + target_gc_max) / 2.0;
  // 目标上升时立即跟上，下降时只收窄一半差距。
  config.available_ratio_gc_max = std::max(decayed_gc_max, target_gc_max);
  // 仅当回收阈值未高于硬限制时才补一个段的差距，已有的正差可以更小。
  if (config.available_ratio_gc_max <= new_hard_limit) {
    config.available_ratio_gc_max = new_hard_limit + segment_ratio;
  }
  config.available_ratio_hard_limit = new_hard_limit;

  if (old_hard_limit != new_hard_limit || old_gc_max != config.available_ratio_gc_max) {
    INFO("[ADAPTIVE_GC] update: hard_limit {:.4f} -> {:.4f}, gc_max {:.4f} -> {:.4f} "
         "(peak_open={} named={} peak_proj_decayed={:.0f} crash_floor={:.4f})",
         old_hard_limit, new_hard_limit,
         old_gc_max, config.available_ratio_gc_max,
         peak_open_segments_window, named_writers,
         peak_projected_used_decayed, crash_floor);
  } else {
    DEBUG("[ADAPTIVE_GC] no-op: hard_limit {:.4f}, gc_max {:.4f}",
          old_hard_limit, old_gc_max);
  }

  // Reset per-window open-segment peak.
  // 以当前打开数作为下一窗口的起点，避免丢失跨窗口的写入流。
  peak_open_segments_window = segments.get_num_open();
}

// 分配器写完段尾并关闭设备段后，才调用这里完成内存封段。
void SegmentCleaner::close_segment(segment_id_t segment)
{
  LOG_PREFIX(SegmentCleaner::close_segment);
  auto old_usage = calc_utilization(segment);
  // 封段扣除剩余可写字节，段内存活区间仍需单独追踪。
  segments.mark_closed(segment);
  auto &seg_info = segments[segment];
  // 按用途分别累计封段时的存活字节与整段容量。
  if (seg_info.type == segment_type_t::JOURNAL) {
    stats.closed_journal_used_bytes += space_tracker->get_usage(segment);
    stats.closed_journal_total_bytes += segments.get_segment_size();
  } else {
    stats.closed_ool_used_bytes += space_tracker->get_usage(segment);
    stats.closed_ool_total_bytes += segments.get_segment_size();
  }
  // 从打开状态切换为按真实存活比例分桶。
  auto new_usage = calc_utilization(segment);
  adjust_segment_util(old_usage, new_usage);
  INFO("closed, {} -- {}", stat_printer_t{*this, false}, seg_info);
}

// 给已封且脱离日志保护的候选段评分，分数越大越优先回收。
double SegmentCleaner::calc_gc_benefit_cost(
  segment_id_t id,
  const sea_time_point &now_time,
  const sea_time_point &bound_time) const
{
  // 只有已封段返回真实利用率，打开段和空段的特殊值不能代入公式。
  double util = calc_utilization(id);
  ceph_assert(util >= 0 && util < 1);
  // 贪心算法直接最大化可腾出的空间比例。
  if (gc_formula == gc_formula_t::GREEDY) {
    return 1 - util;
  }

  // 成本收益算法用段龄放大收益，并按存活数据的读写成本折减。
  if (gc_formula == gc_formula_t::COST_BENEFIT) {
    // 没有存活数据时无需搬迁，给出最高分并避开零分母。
    if (util == 0) {
      return std::numeric_limits<double>::max();
    }
    auto modify_time = segments[id].modify_time;
    double age_segment = modify_time.time_since_epoch().count();
    double age_now = now_time.time_since_epoch().count();
    // 仅在时钟确实晚于修改时间时使用实际时间差。
    if (likely(age_now > age_segment)) {
      return (1 - util) * (age_now - age_segment) / (2 * util);
    } else {
      // time is wrong
      // 时间未向前推进时保留空间与搬迁成本的比值。
      return (1 - util) / (2 * util);
    }
  }

  assert(gc_formula == gc_formula_t::BENEFIT);
  auto modify_time = segments[id].modify_time;
  // 缺少可靠时间时使用中间值，此时最终公式退化为空闲比例。
  double age_factor = 0.5; // middle value if age is invalid
  // 需要有效的最早时间和正的段龄才能归一化。
  if (likely(bound_time != NULL_TIME &&
             modify_time != NULL_TIME &&
             now_time > modify_time)) {
    assert(modify_time >= bound_time);
    double age_bound = bound_time.time_since_epoch().count();
    double age_now = now_time.time_since_epoch().count();
    double age_segment = modify_time.time_since_epoch().count();
    // 以最老已封段的年龄为分母，让同一轮的候选共享时间尺度。
    age_factor = (age_now - age_segment) / (age_now - age_bound);
  }
  // 利用率相同时，年龄因子越大，评分越高。
  return ((1 - 2 * age_factor) * util * util +
          (2 * age_factor - 2) * util + 1);
}

// 区间迁移向调用者传播基础错误，写事务冲突由单次写入包装器检查。
using do_reclaim_space_ertr = base_ertr;
using do_reclaim_space_ret = do_reclaim_space_ertr::future<>;
// 在写事务内合并树上与缓存中的反向映射，复查存活性后批量迁移。
do_reclaim_space_ret do_reclaim_space(
    const std::vector<CachedExtentRef> &backref_extents,
    backref_mapping_list_t &pin_list,
    std::size_t &reclaimed,
    std::size_t &runs,
    ExtentCallbackInterface &extent_callback,
    bool is_cold,
    BackrefManager &backref_manager,
    sea_time_point modify_time,
    paddr_t start_pos,
    paddr_t end_pos,
    rewrite_gen_t target_generation)
{
  // 主层与冷层分开计数，共用分片的后台在途计数。
  auto& shard_stats = extent_callback.get_shard_stats();
  if (is_cold) {
    ++(shard_stats.cleaner_cold_num);
  } else {
    ++(shard_stats.cleaner_main_num);
  }
  ++(shard_stats.pending_bg_num);

  // Extents satisfying any of the following requirements
  // are considered DEAD:
  // 1. can't find the corresponding mapping in both the
  // 	backref tree and the backref cache;
  // 2. the extent is logical, but its lba mapping doesn't
  // 	exist in the lba tree or the lba mapping in the lba
  // 	tree doesn't match the extent's paddr
  // 3. the extent is physical and doesn't exist in the
  // 	lba tree, backref tree or backref cache;
  // 写阶段只执行一次，若写事务返回 EAGAIN，包装器会触发断言。
  return run_writer_once([&extent_callback, &backref_extents,
			&shard_stats, &pin_list, &reclaimed,
			&runs, is_cold, &backref_manager,
			modify_time, start_pos, end_pos, target_generation] {
    // 统计本次候选的字节数和实际进入写阶段的次数。
    reclaimed = 0;
    runs++;
    transaction_type_t src;
    // 事务来源区分主层和冷层，供后续放置和统计使用。
    if (is_cold) {
      src = Transaction::src_t::CLEANER_COLD;
      ++(shard_stats.repeat_cleaner_cold_num);
    } else {
      src = Transaction::src_t::CLEANER_MAIN;
      ++(shard_stats.repeat_cleaner_main_num);
    }
    // 等待写许可后创建事务，直到直接提交的异步链结束才释放许可。
    return extent_callback.with_transaction_intr(
      src,
      "clean_reclaim_space",
      CACHE_HINT_NOCACHE,
      [&extent_callback, &backref_extents, &pin_list, modify_time,
      &backref_manager, &reclaimed, start_pos, end_pos,
      target_generation](auto &t)
    {
      // 先复制反向映射树节点的引用，再把查到的存活区间追加到同一容器。
      return seastar::do_with(
        std::vector<CachedExtentRef>(backref_extents),
        [&extent_callback, &t, &reclaimed, &pin_list, modify_time,
	&backref_manager, start_pos, end_pos, target_generation](auto &extents)
      {
        LOG_PREFIX(SegmentCleaner::do_reclaim_space);
        // calculate live extents
        // 等待写许可时可能有新提交，按起点补取本轮左闭右开范围内尚未入树的变更。
        auto cached_backref_entries =
          backref_manager.get_cached_backref_entries_in_range(start_pos, end_pos);
        backref_entry_query_set_t backref_entries;
        // 将读阶段取得的游标切换到当前事务，按物理地址组织候选映射。
        for (auto &pin : pin_list) {
	  pin.renew_cursor(t);
          backref_entries.emplace(
            pin.get_key(),
            pin.get_val(),
            pin.get_length(),
            pin.get_type());
        }
        // 逐项应用缓存中的删除和新增，修正树上尚未反映的分配状态。
        for (auto &cached_backref : cached_backref_entries) {
          // 空逻辑地址代表删除，应能找到同起点且等长的旧映射。
          if (cached_backref.laddr == L_ADDR_NULL) {
            auto it = backref_entries.find(cached_backref.paddr);
            assert(it->len == cached_backref.len);
            backref_entries.erase(it);
          } else {
            // 非空逻辑地址把新映射加入待查集合。
            backref_entries.emplace(cached_backref);
          }
        }
        // retrieve live extents
        DEBUGT("start, backref_entries={}, backref_extents={}",
               t, backref_entries.size(), extents.size());
	// 持有合并结果直至并行查询全部完成，回调可以安全引用其中的条目。
	return seastar::do_with(
	  std::move(backref_entries),
	  [&extent_callback, &extents, &t](auto &backref_entries) {
	  // 同一事务中并行核实各候选，所有查询结束后才开始重写。
	  return trans_intr::parallel_for_each(
	    backref_entries,
	    [&extent_callback, &extents, &t](auto &ent)
	  {
	    LOG_PREFIX(SegmentCleaner::do_reclaim_space);
	    TRACET("getting extent of type {} at {}~0x{:x}",
	      t,
	      ent.type,
	      ent.paddr,
	      ent.len);
	    // 由事务管理器结合缓存、类型和当前映射确认哪些区间仍引用这段地址。
	    return extent_callback.get_extents_if_live(
	      t, ent.type, ent.paddr, ent.laddr, ent.len
	    ).si_then([FNAME, &extents, &ent, &t](auto list) {
	      // 旧地址已失效时跳过，避免把已被覆盖的数据重新写回。
	      if (list.empty()) {
		TRACET("addr {} dead, skipping", t, ent.paddr);
	      } else {
		// 一条旧映射可能对应多个仍有效的片段，全部保留引用。
		for (auto &e : list) {
		  extents.emplace_back(std::move(e));
		}
	      }
	    });
	  });
	}).si_then([FNAME, &extents, &extent_callback,
		    &reclaimed, &t, modify_time, target_generation] {
          DEBUGT("reclaim {} extents", t, extents.size());
          // rewrite live extents
	  // 这里累计候选长度，后续重写仍可能跳过已退役区间。
	  for (auto &ext : extents) {
	    reclaimed += ext->get_length();
	  }
	  // 传入源段时间和目标代次，事务管理器会对脏区间另行选择重写方式。
	  return extent_callback.rewrite_extents(
	    t, extents, target_generation, PLACEMENT_HINT_NULL, modify_time);
        });
      }).si_then([&extent_callback, &t] {
        // 整批改动准备成功后才直接提交，失败时不会进入本轮释放逻辑。
        return extent_callback.submit_transaction_direct(t);
      });
    });
  }).finally([&shard_stats] {
    // 即使查询、迁移或提交失败，也要结束这一项后台计数。
    assert(shard_stats.pending_bg_num);
    --(shard_stats.pending_bg_num);
  });
}

// 每次后台调度只推进当前段的一段物理范围，最后一轮才释放整段。
SegmentCleaner::clean_space_ret SegmentCleaner::clean_space()
{
  LOG_PREFIX(SegmentCleaner::clean_space);
  // 空间扫描已结束且确有可回收段，才允许进入选段流程。
  assert(background_callback->is_ready());
  ceph_assert(can_clean_space());
  // 已有进度就继续原段，避免每轮重新评分后跳过尚未处理的尾部。
  if (!reclaim_state) {
    // 从已封且不受日志保护的段中选出本次迁移对象。
    segment_id_t seg_id = get_next_reclaim_segment();
    auto &segment_info = segments[seg_id];
    INFO("reclaim start... {} {}, usage={}, time_bound={}",
         seg_id, segment_info,
         space_tracker->calc_utilization(seg_id),
         sea_time_point_printer_t{segments.get_time_bound()});
    // 源段必须已停止追加，原代次也必须落在本层允许范围内。
    ceph_assert(segment_info.is_closed());
    ceph_assert(is_rewrite_generation(
	segment_info.generation, max_rewrite_generation));
    // 固定段号、长度和重写代次，使后续各轮使用相同放置依据。
    reclaim_state = reclaim_state_t::create(
        seg_id, segment_info.generation, segments.get_segment_size());
    // 目标代次的合法范围与实际写入代次不同，允许向放置层表达继续降层的意图。
    assert(is_target_rewrite_generation(
	reclaim_state->target_generation, max_rewrite_generation));
  }
  // 在读重试循环外划定本轮范围，重试不会再次推进游标。
  reclaim_state->advance(config.reclaim_bytes_per_cycle);

  double pavail_ratio = get_projected_available_ratio();
  DEBUG("reclaiming {} {}~{}, projected_avail_ratio={}",
        rewrite_gen_printer_t{reclaim_state->generation},
        reclaim_state->start_pos,
        reclaim_state->end_pos,
        pavail_ratio);
  sea_time_point start = seastar::lowres_system_clock::now();

  // Backref-tree doesn't support tree-read during tree-updates with parallel
  // transactions.  So, concurrent transactions between trim and reclaim are
  // not allowed right now.
  // 将反向映射树节点和映射游标一起保存到读事务结束之后。
  return seastar::do_with(
    std::pair<std::vector<CachedExtentRef>, backref_mapping_list_t>(),
    [this](auto &weak_read_ret) {
    // 任一查询遇到 EAGAIN 都从新读事务开始重查同一范围，设备错误则退出本轮。
    return repeat_eagain([this, &weak_read_ret] {
      // Note: not tracked by shard_stats_t intentionally.
      // 虽然结果变量名含有弱读，这里实际使用普通可中断读事务。
      return extent_callback->with_transaction_intr(
	  Transaction::src_t::READ,
	  "retrieve_from_backref_tree",
	  CACHE_HINT_NOCACHE,
	  [this, &weak_read_ret](auto &t) {
	// 先按物理范围查反向映射，得到指向数据或元数据的游标。
	return backref_manager.get_mappings(
	  t,
	  reclaim_state->start_pos,
	  reclaim_state->end_pos
	).si_then([this, &t, &weak_read_ret](auto pin_list) {
	  // 查询可能返回与左边界相交的前一条映射。
	  if (!pin_list.empty()) {
	    auto it = pin_list.begin();
	    auto &first_pin = *it;
	    // 按起点归属扫描批次，跨界区间由起点所在的批次负责。
	    if (first_pin.get_key() < reclaim_state->start_pos) {
	      // BackrefManager::get_mappings may include a entry before
	      // reclaim_state->start_pos, which is semantically inconsistent
	      // with the requirements of the cleaner
	      pin_list.erase(it);
	    }
	  }
	  // 另取反向映射树自身的节点，缓存用上界查找终点，可能包含恰在终点的节点。
	  return backref_manager.retrieve_backref_extents_in_range(
	    t,
	    reclaim_state->start_pos,
	    reclaim_state->end_pos
	  ).si_then([pin_list=std::move(pin_list),
		    &weak_read_ret](auto extents) mutable {
	    // 两次查询都成功才把整组结果交给写阶段。
	    weak_read_ret = std::make_pair(std::move(extents), std::move(pin_list));
	  });
	});
      });
    }).safe_then([&weak_read_ret] {
      return std::move(weak_read_ret);
    });
  }).safe_then([this, FNAME, pavail_ratio, start](auto weak_read_ret) {
    // 让候选引用、游标和计数器一直存活到迁移及其完成回调结束。
    return seastar::do_with(
      std::move(weak_read_ret.first),
      std::move(weak_read_ret.second),
      (size_t)0,
      (size_t)0,
      [this, FNAME, pavail_ratio, start](
        auto &backref_extents, auto &pin_list, auto &reclaimed, auto &runs)
    {
      // 把源段时间、当前范围和目标代次交给同一笔回收写事务。
      return do_reclaim_space(
          backref_extents,
          pin_list,
          reclaimed,
          runs,
	  *extent_callback,
	  is_cold,
	  backref_manager,
	  segments[reclaim_state->get_segment_id()].modify_time,
	  reclaim_state->start_pos,
	  reclaim_state->end_pos,
	  reclaim_state->target_generation
      ).safe_then([this, FNAME, pavail_ratio, start, &reclaimed, &runs] {
        // 写事务成功收尾后累计本批候选字节，后续设备释放不再占用写许可。
        stats.reclaiming_bytes += reclaimed;
        auto d = seastar::lowres_system_clock::now() - start;
        DEBUG("duration: {}, pavail_ratio before: {}, repeats: {}",
              d, pavail_ratio, runs);
        // 扫描终点抵达段尾且本轮已提交，才能进入整段释放流程。
        if (reclaim_state->is_complete()) {
          auto segment_to_release = reclaim_state->get_segment_id();
          INFO("reclaim finish {}, reclaimed alive/total={}",
               segment_to_release,
               stats.reclaiming_bytes/(double)segments.get_segment_size());
          // 分别累计重写候选的长度与扫描过的整段容量，前者不代表实际释放的字节数。
          stats.reclaimed_bytes += stats.reclaiming_bytes;
          stats.reclaimed_segment_bytes += segments.get_segment_size();
          stats.reclaiming_bytes = 0;
          // 发起设备释放前就清除扫描进度，此时段表仍保留已封状态。
          reclaim_state.reset();
          // 释放失败不会标空，输入输出错误交给后台调度器断言，其他错误在此断言。
          return sm_group->release_segment(segment_to_release
          ).handle_error(
            clean_space_ertr::pass_further{},
            crimson::ct_error::assert_all(
              "SegmentCleaner::clean_space encountered invalid error in release_segment"
            )
          ).safe_then([this, FNAME, segment_to_release] {
            // 设备释放成功后再核对存活量，仍有引用时终止以免继续复用。
            auto old_usage = calc_utilization(segment_to_release);
            if(unlikely(old_usage != 0)) {
              space_tracker->dump_usage(segment_to_release);
              ERROR("segment {} old_usage {} != 0",
                     segment_to_release, old_usage);
              ceph_abort();
            }
            // 到此才把整段计回可分配空间，并更新利用率分布。
            segments.mark_empty(segment_to_release);
            auto new_usage = calc_utilization(segment_to_release);
            adjust_segment_util(old_usage, new_usage);
            INFO("reclaim released {}, {}",
                 segment_to_release, stat_printer_t{*this, false});
            // 先公布空段，再通知后台检查日志和各层限制，获唤醒的请求仍需重新预留。
            background_callback->maybe_wake_blocked_io();
          });
        } else {
          // 本轮只完成部分范围，保留游标且不向分配器归还任何段。
          return clean_space_ertr::now();
        }
      });
    });
  });
}

// 挂载时先恢复物理段状态，存活区间由后续空间扫描补记。
SegmentCleaner::mount_ret SegmentCleaner::mount()
{
  LOG_PREFIX(SegmentCleaner::mount);
  const auto& sms = sm_group->get_segment_managers();
  INFO("{} segment managers", sms.size());

  // 只能在挂载阶段替换跟踪器，避免清掉运行中的存活账目。
  assert(background_callback->get_state() == state_t::MOUNT);
  
  // 根据详细跟踪开关选择逐块位图或生产默认的逐段字节计数。
  space_tracker.reset(
    detailed ?
    (SpaceTrackerI*)new SpaceTrackerDetailed(
      sms) :
    (SpaceTrackerI*)new SpaceTrackerSimple(
      sms));
  
  // 重建各设备段表，先把全部位置视为空段。
  segments.reset();
  for (auto sm : sms) {
    segments.add_segment_manager(*sm);
  }
  // 设备布局完整后再把组合段号写入对应条目。
  segments.assign_ids();

  // 清除上次挂载的统计，并按新段数初始化分桶。
  stats = {};
  metrics.clear();
  register_metrics();

  INFO("{} segments", segments.get_num_segments());
  // 逐段等待读取结果，按段头是否存在决定是否继续检查段尾。
  for (auto &[segment_id, _] : segments) {
    auto header = co_await sm_group->read_segment_header(segment_id
    ).handle_error(
      // 找不到段头时返回空标记，保留默认空段状态。
      crimson::ct_error::enoent::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_header_t>(NULL_SEGMENT_HEADER);
      }),
      // 段头无有效数据时先尝试释放底层段，再按空段处理。
      crimson::ct_error::enodata::handle([this, segment_id](auto) {
        return sm_group->release_segment(segment_id
        ).handle_error(
          // 仅在这条清理路径容忍无效参数，设备读写错误仍会中止挂载。
          crimson::ct_error::invarg::handle([](auto) {
            return mount_ertr::now();
          }),
          crimson::ct_error::input_output_error::pass_further{},
          crimson::ct_error::assert_all("unexpected error")
        ).safe_then([] {
          return mount_ertr::make_ready_future<
            segment_header_t>(NULL_SEGMENT_HEADER);
        });
      }),
      // 读段头的设备错误不能解释为空段，否则可能覆盖已有数据。
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
    // 空标记不再触发读尾，也不扣减空段计数。
    if (header == NULL_SEGMENT_HEADER) {
      continue;
    }
    DEBUG("segment_id={} -- {}", segment_id, header);
    auto s_type = header.get_type();
    // 已解出的段头必须声明用途，空类型不能参与恢复。
    if (s_type == segment_type_t::NULL_SEG) {
      ERROR("got null segment, segment_id={} -- {}", segment_id, header);
      ceph_abort();
    }
    // 有段头才读固定位置的段尾，缺失或无数据均转换为空尾标记。
    auto tail = co_await sm_group->read_segment_tail(segment_id
    ).handle_error(
      crimson::ct_error::enodata::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_tail_t>(NULL_SEGMENT_TAIL);
      }),
      crimson::ct_error::enoent::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_tail_t>(NULL_SEGMENT_TAIL);
      }),
      crimson::ct_error::pass_further_all{}
    );
    // 用首尾随机标识判断是否属于同一次段分配，防止采用上轮遗留的尾。
    bool tail_valid = (tail.segment_nonce == header.segment_nonce);
    // 只有缺少匹配段尾的日志段才扫描有效记录来重建时间。
    if (!tail_valid && header.type == segment_type_t::JOURNAL) {
      co_await scan_no_tail_segment(header, segment_id
      ).handle_error(
        // 扫描返回不存在或无数据时跳过封段，条目仍为空段，输入输出错误则中止挂载。
        crimson::ct_error::enoent::handle([](auto) {
          return mount_ertr::now();
        }),
        crimson::ct_error::enodata::handle([](auto) {
          return mount_ertr::now();
        }),
        crimson::ct_error::input_output_error::pass_further{},
        crimson::ct_error::assert_all("unexpected error")
      );
    } else {
      // 匹配的段尾还必须与段头用途一致。
      ceph_assert(header.get_type() == tail.get_type() || !tail_valid);

      sea_time_point header_time = mod_to_timepoint(header.modify_time);
      // 有效段尾提供区间数量和修改时间，供恢复评分使用。
      if (tail_valid) {
        sea_time_point tail_time = mod_to_timepoint(tail.modify_time);
        std::size_t num_extents = tail.num_extents;
        DEBUG("updating modify time for segment {}, "
              "mod time {}-{}, num_extents {}",
              segment_id, header_time, tail_time, num_extents);
        // 没有区间就不应有尾部时间样本。
        if (num_extents == 0) {
          ceph_assert(tail_time == NULL_TIME);
        } else {
          // 存在区间时首尾时间都必须有效，先对两个时间等权求平均。
          ceph_assert(header_time != NULL_TIME);
          ceph_assert(tail_time != NULL_TIME);
          sea_time_point avg_time = get_average_time(
            header_time, 1, tail_time, 1);
          // 用段尾记录的区间数作为这个平均时间的权重。
          segments.update_modify_time(segment_id, avg_time, num_extents);
        }
      } else {
        DEBUG("updating modify time for segment {}, mod time {}, without tail",
              segment_id, header_time);
        // 缺尾的段外段只采用段头时间，区间数保持未知。
        segments.init_modify_time(segment_id, header_time);
      }

      // 先恢复时间再登记已封状态，以便同步更新最早修改时间。
      init_mark_segment_closed(
        segment_id,
        header.segment_seq,
        header.type,
        header.category,
        header.generation);
    }
  }
  INFO("done, {}", segments);
}

// 为缺少可信段尾的日志段扫描记录头，恢复按区间数加权的修改时间。
SegmentCleaner::scan_extents_ret SegmentCleaner::scan_no_tail_segment(
  const segment_header_t &segment_header,
  segment_id_t segment_id)
{
  LOG_PREFIX(SegmentCleaner::scan_no_tail_segment);
  INFO("scan {} {}", segment_id, segment_header);
  // 让扫描游标和记录组回调跨异步读取存活，起始地址取本段零偏移。
  return seastar::do_with(
    scan_valid_records_cursor({
      segments[segment_id].seq,
      paddr_t::make_seg_paddr(segment_id, 0)
    }),
    // 每发现一个有效记录组就解析一次元数据，无需在此重放事务。
    SegmentManagerGroup::found_record_handler_t(
      [this, segment_id, segment_header, FNAME](
        record_locator_t locator,
        const record_group_header_t &record_group_header,
        const bufferlist& mdbuf
      ) mutable -> SegmentManagerGroup::scan_valid_records_ertr::future<>
    {
      DEBUG("{} {}, decoding {} records",
            segment_id, segment_header.get_type(), record_group_header.records);

      // 从组元数据解出各记录头，无法解码时返回输入输出错误。
      auto maybe_headers = try_decode_record_headers(
          record_group_header, mdbuf);
      if (!maybe_headers) {
        // This should be impossible, we did check the crc on the mdbuf
        ERROR("unable to decode record headers for record group {}",
          locator.record_block_base);
        return crimson::ct_error::input_output_error::make();
      }

      // 逐条使用记录的区间数作为权重，零区间记录不会增加样本。
      for (auto &record_header : *maybe_headers) {
        auto modify_time = mod_to_timepoint(record_header.modify_time);
        // 有区间的记录必须提供修改时间，否则不能可靠恢复段龄。
        if (record_header.extents == 0 || modify_time != NULL_TIME) {
          segments.update_modify_time(
              segment_id, modify_time, record_header.extents);
        } else {
          ERROR("illegal modify time {}", record_header);
          // 将非法时间作为数据错误传回挂载流程。
          return crimson::ct_error::input_output_error::make();
        }
      }
      return seastar::now();
    }),
    [this, segment_header](auto &cursor, auto &handler)
  {
    // 用本次段头的随机标识筛选记录，扫描预算覆盖整个段。
    return sm_group->scan_valid_records(
      cursor,
      segment_header.segment_nonce,
      segments.get_segment_size(),
      handler);
  }).safe_then([this, segment_id, segment_header] {
    // 仅在扫描成功后以段头中的序号和代次恢复已封状态。
    init_mark_segment_closed(
      segment_id,
      segment_header.segment_seq,
      segment_header.type,
      segment_header.category,
      segment_header.generation);
  });
}

bool SegmentCleaner::check_usage(bool)
{
  SpaceTrackerIRef tracker(space_tracker->make_empty());
  extent_callback->with_transaction_weak(
      "check_usage",
      CACHE_HINT_NOCACHE,
      [this, &tracker](auto &t) {
    return backref_manager.scan_mapped_space(
      t,
      [&tracker](
        paddr_t paddr,
	paddr_t backref_key,
        extent_len_t len,
        extent_types_t type,
        laddr_t laddr)
    {
      if (paddr.is_absolute_segmented()) {
        if (is_backref_node(type)) {
	  assert(laddr == L_ADDR_NULL);
	  assert(backref_key.is_absolute_segmented()
                 || backref_key == P_ADDR_MIN);
          tracker->allocate(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        } else if (laddr == L_ADDR_NULL) {
	  assert(backref_key == P_ADDR_NULL);
          tracker->release(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        } else {
	  assert(backref_key == P_ADDR_NULL);
          tracker->allocate(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        }
      }
    });
  }).unsafe_get();
  return space_tracker->equals(*tracker);
}

// 空间扫描或新分配提交时，增加所属段及本层的存活字节。
void SegmentCleaner::mark_space_used(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(SegmentCleaner::mark_space_used);
  // 至少要进入空间扫描阶段，且每次登记的长度必须非零。
  assert(background_callback->get_state() >= state_t::SCAN_SPACE);
  assert(len);
  // TODO: drop
  // 仅绝对分段地址能定位到本层段表，其他地址不记账。
  if (!addr.is_absolute_segmented()) {
    return;
  }

  auto& seg_addr = addr.as_seg_paddr();
  // 全层总量按字节累计，单段跟踪器另按段号与段内偏移登记。
  stats.used_bytes += len;
  auto old_usage = calc_utilization(seg_addr.get_segment_id());
  // 以更新前后的存活比例调整分桶，打开段仍留在专用桶。
  [[maybe_unused]] auto ret = space_tracker->allocate(
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    len);
  auto new_usage = calc_utilization(seg_addr.get_segment_id());
  adjust_segment_util(old_usage, new_usage);

  // 账目更新后通知后台重新评估空间压力。
  background_callback->maybe_wake_background();
  assert(ret > 0);
  DEBUG("segment {} new len: {}~0x{:x}, live_bytes: 0x{:x}",
        seg_addr.get_segment_id(),
        addr,
        len,
        space_tracker->get_usage(seg_addr.get_segment_id()));
}

// 区间退役只减少存活量，原位置要等整段释放后才能再次分配。
void SegmentCleaner::mark_space_free(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(SegmentCleaner::mark_space_free);
  // 挂载恢复出段表后才能按非零长度撤销空间占用。
  assert(background_callback->get_state() >= state_t::SCAN_SPACE);
  assert(len);
  // TODO: drop
  // 忽略无法映射到物理段的地址。
  if (!addr.is_absolute_segmented()) {
    return;
  }

  // 先防止全层计数下溢，再从对应段扣除区间长度。
  ceph_assert(stats.used_bytes >= len);
  stats.used_bytes -= len;
  auto& seg_addr = addr.as_seg_paddr();

  DEBUG("segment {} free len: {}~0x{:x}",
        seg_addr.get_segment_id(), addr, len);
  auto old_usage = calc_utilization(seg_addr.get_segment_id());
  // 按原段内范围撤销占用，返回值是该段剩余的存活字节数。
  [[maybe_unused]] auto ret = space_tracker->release(
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    len);
  auto new_usage = calc_utilization(seg_addr.get_segment_id());
  // 迁移利用率分桶后通知后台重查阻塞条件，等待者仍需重新预留。
  adjust_segment_util(old_usage, new_usage);
  background_callback->maybe_wake_blocked_io();
  assert(ret >= 0);
  DEBUG("segment {} free len: {}~0x{:x}, live_bytes: 0x{:x}",
        seg_addr.get_segment_id(),
        addr,
        len,
        space_tracker->get_usage(seg_addr.get_segment_id()));
}

// 在同一批合格段中同时寻找公式得分最高者和存活比例最低者。
segment_id_t SegmentCleaner::get_next_reclaim_segment() const
{
  LOG_PREFIX(SegmentCleaner::get_next_reclaim_segment);
  segment_id_t id = NULL_SEG_ID;
  double max_benefit_cost = 0;
  sea_time_point now_time;
  // 两种年龄算法共用一次时钟采样，贪心策略无需读取时间。
  if (gc_formula != gc_formula_t::GREEDY) {
    now_time = seastar::lowres_system_clock::now();
  } else {
    now_time = NULL_TIME;
  }
  sea_time_point bound_time;
  // 相对年龄算法还要取得最早的已知修改时间，缺失时评分使用默认因子。
  if (gc_formula == gc_formula_t::BENEFIT) {
    bound_time = segments.get_time_bound();
    if (bound_time == NULL_TIME) {
      WARN("BENEFIT -- bound_time is NULL_TIME");
    }
  } else {
    bound_time = NULL_TIME;
  }
  // Track the configured formula's best-scoring candidate alongside the
  // greedy choice (lowest utilization / highest free fraction).
  // See doc/dev/crimson/seastore.rst#cleaner-gc-autotune.
  // 单独保存贪心候选，供自动调整策略比较可释放空间。
  segment_id_t greedy_id = NULL_SEG_ID;
  double greedy_min_util = 1.0;
  // 每个物理段只检查一次，两种候选都必须通过相同的安全条件。
  for (auto& [_id, segment_info] : segments) {
    // 封段后仍在日志尾及其之后的日志段必须保留，无裁剪器的层无需此检查。
    if (segment_info.is_closed() &&
        (trimmer == nullptr ||
         !segment_info.is_in_journal(trimmer->get_journal_tail()))) {
      // Track the configured formula's best-scoring reclaim candidate.
      // 使用本轮统一的时间基准评分，严格大于才替换先前候选。
      double benefit_cost = calc_gc_benefit_cost(_id, now_time, bound_time);
      if (benefit_cost > max_benefit_cost) {
        id = _id;
        max_benefit_cost = benefit_cost;
      }
      // Track the greedy candidate (lowest utilization / highest free fraction).
      // 同步记录最小利用率，避免自动调整时再次遍历全表。
      double util = calc_utilization(_id);
      if (util < greedy_min_util) {
        greedy_id = _id;
        greedy_min_util = util;
      }
    }
  }
  // Autotune override: prefer greedy when its pick would free far more.
  // See doc/dev/crimson/seastore.rst#cleaner-gc-autotune.
  // 每轮读取自动调整开关，关闭时完全沿用配置公式的结果。
  const bool autotune_enabled =
      crimson::common::get_conf<bool>(
        "seastore_segment_cleaner_gc_autotune");
  // 只有非贪心公式与贪心策略都选到了段且结果不同时才比较。
  if (autotune_enabled &&
      gc_formula != gc_formula_t::GREEDY &&
      id != NULL_SEG_ID && greedy_id != NULL_SEG_ID && id != greedy_id) {
    // 比较的是可释放比例，不能直接用两个候选的存活比例相除。
    double picked_util = calc_utilization(id);
    double picked_free = 1.0 - picked_util;
    double greedy_free = 1.0 - greedy_min_util;
    const double ratio = crimson::common::get_conf<double>(
      "seastore_segment_cleaner_gc_autotune_ratio");
    // 仅当原候选有足够的可释放空间作为比较基数，且贪心收益达到配置倍数时替换。
    if (should_override_to_greedy(picked_free, greedy_free, ratio)) {
      DEBUG("auto-tune: formula picked seg {} (util {:.3f}, free {:.3f}),"
            " overriding with greedy seg {} (util {:.3f}, free {:.3f})",
            id, picked_util, picked_free,
            greedy_id, greedy_min_util, greedy_free);
      id = greedy_id;
      // Recompute the formula score for the chosen segment so the
      // value logged below stays semantically consistent.
      max_benefit_cost =
          calc_gc_benefit_cost(greedy_id, now_time, bound_time);
    }
  }
  // 返回确定的段号，调用方据此建立跨轮扫描状态。
  if (id != NULL_SEG_ID) {
    DEBUG("segment {}, benefit_cost {}",
          id, max_benefit_cost);
    return id;
  } else {
    // 调用方已经确认存在候选，无段可选意味着计数或选择条件不一致。
    ceph_assert(get_segments_reclaimable() == 0);
    // see should_clean_space()
    ceph_abort_msg("impossible!");
    return NULL_SEG_ID;
  }
}

// 把本次预计写入加入在途总量后再判断是否允许继续。
bool SegmentCleaner::try_reserve_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  stats.projected_used_bytes += projected_usage;
  // Update decayed peak; the slow decay in maybe_adjust_thresholds() lets old
  // peaks fade so gc_max can eventually re-discover lower floors.
  // 即使本次预留被拒绝，也保留这个需求峰值供后续调整阈值。
  peak_projected_used_decayed = std::max(
      peak_projected_used_decayed,
      static_cast<double>(stats.projected_used_bytes));
  // 超过阻塞条件只撤销本次增量，已有事务的预留仍有效。
  if (should_block_io_on_clean()) {
    stats.projected_used_bytes -= projected_usage;
    return false;
  } else {
    // 成功时累计的是每次预留后的在途总量，调用者须配对归还本次增量。
    ++stats.projected_count;
    stats.projected_used_bytes_sum += stats.projected_used_bytes;
    return true;
  }
}

// 提交结束或组合预留失败时退回本层已取得的额度。
void SegmentCleaner::release_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  // 先扣减预留再通知等待者，防止重试仍读到旧的预计占用。
  ceph_assert(stats.projected_used_bytes >= projected_usage);
  stats.projected_used_bytes -= projected_usage;
  background_callback->maybe_wake_blocked_io();
}

void SegmentCleaner::print(std::ostream &os, bool is_detailed) const
{
  os << "SegmentCleaner(";
  if (background_callback->is_ready()) {
    os << "should_block_io_on_clean=" << should_block_io_on_clean()
       << ", should_clean=" << should_clean_space();
  } else {
    os << "not-ready";
  }
  os << ", projected_avail_ratio=" << get_projected_available_ratio()
     << ", reclaim_ratio=" << get_reclaim_ratio()
     << ", alive_ratio=" << get_alive_ratio();
  if (is_detailed) {
    os << ", unavailable_unreclaimable=0x" << std::hex
       << get_unavailable_unreclaimable_bytes() << "B"
       << ", unavailable_reclaimble=0x"
       << get_unavailable_reclaimable_bytes() << "B"
       << ", alive=0x" << stats.used_bytes << "B" << std::dec
       << ", " << segments;
  }
  os << ")";
}

// 随机块后端持有设备组，按设备分配和释放区间，无需选择待清理的段。
RBMCleaner::RBMCleaner(
  store_index_t store_index,
  RBMDeviceGroupRef&& rb_group,
  BackrefManager &backref_manager,
  LBAManager &lba_manager,
  bool detailed,
  bool is_cold)
  : store_index(store_index),
    detailed(detailed),
    is_cold(is_cold),
    rb_group(std::move(rb_group)),
    backref_manager(backref_manager),
    lba_manager(lba_manager)
{}

void RBMCleaner::print(std::ostream &os, bool is_detailed) const
{
  // TODO
  return;
}

// 按绝对块地址恢复数据区占用，跳过管理器起始位置之前的区域。
void RBMCleaner::mark_space_used(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(RBMCleaner::mark_space_used);
  assert(addr.is_absolute_random_block());
  auto rbms = rb_group->get_rb_managers();
  // 逐个匹配设备号，命中后无需再检查其他管理器。
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      // 同设备上的日志等前置空间不计入数据区分配量。
      if (rbm->get_start() <= addr) {
	DEBUG("allocate addr: {} len: 0x{:x}", addr, len);
	// 同步本层字节计数和管理器的分配状态。
	stats.used_bytes += len;
	rbm->mark_space_used(addr, len);
      }
      return;
    }
  }
}

// 将退役的随机块范围直接归还所属设备。
void RBMCleaner::mark_space_free(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(RBMCleaner::mark_space_free);
  assert(addr.is_absolute_random_block());
  auto rbms = rb_group->get_rb_managers();
  // 只让设备号匹配的管理器解释该偏移。
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      // 地址必须落在数据区起点及其之后才撤销占用。
      if (rbm->get_start() <= addr) {
	DEBUG("free addr: {} len: 0x{:x}", addr, len);
	// 先检查计数足够，再归还区间并唤醒可能受空间限制的请求。
	ceph_assert(stats.used_bytes >= len);
	stats.used_bytes -= len;
	rbm->mark_space_free(addr, len);
	background_callback->maybe_wake_blocked_io();
      }
      return;
    }
  }
}

// 完成先前取得的块分配，申请地址时已经统计过长度。
void RBMCleaner::commit_space_used(paddr_t addr, extent_len_t len) 
{
  auto rbms = rb_group->get_rb_managers();
  // 根据地址选择原分配设备，不能在其他设备上确认同一偏移。
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      // 只确认数据区分配，忽略前置区域。
      if (rbm->get_start() <= addr) {
	rbm->complete_allocation(addr, len);
      }
      return;
    }
  }
}

// 依据分配器实际用量和在途需求决定随机块写入是否应等待。
bool RBMCleaner::try_reserve_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());

  // Allocator view, not stats.used_bytes (which drifts on unmetered paths).
  // 1% headroom covers the in-flight surge before alloc_paddr commits; the
  // allocator already accounts for metadata extents.
  assert(get_total_bytes() > get_journal_bytes());
  // 排除专用日志区，并按整数除法预留百分之一的数据区余量。
  auto data_capacity = get_total_bytes() - get_journal_bytes();
  auto headroom = data_capacity / 100;
  // 把本次请求也纳入估算，以免多笔预留分别看到同一片空闲空间。
  auto committed_and_projected = get_allocator_used_bytes()
                               + stats.projected_used_bytes
                               + projected_usage;
  // 侵入安全余量后还要判断是否有其他在途请求能释放额度。
  if (committed_and_projected + headroom > data_capacity) {
    // Block only while something can release space: RBM has no cleaner, so
    // with no in-flight usage a blocked IO would never wake. Otherwise admit
    // and let the allocator fail a genuinely full device with ENOSPC.
    // Zero-usage reservations cannot overcommit (deletes are metadata-only).
    // 仅非零需求且已有预留时拒绝，无人可唤醒时交给分配器报告空间不足。
    if (projected_usage != 0 && stats.projected_used_bytes > 0) {
      return false;
    }
  }
  // 接受预留只增加预测值，真正的块地址仍需另行分配。
  stats.projected_used_bytes += projected_usage;
  return true;
}

// 退还本次随机块预留，实际分配器占用不随预留撤销而改变。
void RBMCleaner::release_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  // 防止重复归还造成下溢，更新后再检查是否能唤醒等待者。
  ceph_assert(stats.projected_used_bytes >= projected_usage);
  stats.projected_used_bytes -= projected_usage;
  background_callback->maybe_wake_blocked_io();
}

// 随机块由分配器直接复用，统一清理接口在此立即完成。
RBMCleaner::clean_space_ret RBMCleaner::clean_space()
{
  // TODO 
  return clean_space_ertr::now();
}

// 重置挂载期账目，依次打开本层全部随机块管理器。
RBMCleaner::mount_ret RBMCleaner::mount()
{
  stats = {};
  register_metrics();
  // 保存管理器列表直到异步遍历结束。
  return seastar::do_with(
    rb_group->get_rb_managers(),
    [](auto &rbs) {
    // 每次等待当前设备打开成功，再处理下一台。
    return crimson::do_for_each(
      rbs.begin(),
      rbs.end(),
      [](auto& it) {
      // 打开失败时向挂载方传播输入输出错误，其他错误触发断言。
      return it->open(
      ).handle_error(
	crimson::ct_error::input_output_error::pass_further(),
	crimson::ct_error::assert_all(
	"Invalid error when opening RBM")
      );
    });
  });
}

bool RBMCleaner::check_usage(bool has_cold_tier)
{
  assert(detailed);
  const auto& rbms = rb_group->get_rb_managers();
  RBMSpaceTracker tracker(rbms);
  extent_callback->with_transaction_weak(
      "check_usage",
      CACHE_HINT_NOCACHE,
      [this, &tracker, &rbms, has_cold_tier](auto &t) {
    if (has_cold_tier) {
      return backref_manager.scan_mapped_space(
        t,
        [&tracker, &rbms](
          paddr_t paddr,
          paddr_t backref_key,
          extent_len_t len,
          extent_types_t type,
          laddr_t laddr)
      {
        for (auto rbm : rbms) {
          if (rbm->get_device_id() == paddr.get_device_id()) {
            if (is_backref_node(type)) {
              assert(laddr == L_ADDR_NULL);
              assert(backref_key.is_absolute_random_block()
                     || backref_key == P_ADDR_MIN);
              tracker.allocate(
                paddr,
                len);
            } else if (laddr == L_ADDR_NULL) {
              assert(backref_key == P_ADDR_NULL);
              tracker.release(
                paddr,
                len);
            } else {
              assert(backref_key == P_ADDR_NULL);
              tracker.allocate(
                paddr,
                len);
            }
          }
        }
      });
    } else {
      return lba_manager.scan_mapped_space(
        t,
        [&tracker, &rbms](
          paddr_t paddr,
          extent_len_t len,
          extent_types_t type,
          laddr_t laddr)
      {
        for (auto rbm : rbms) {
          if (rbm->get_device_id() == paddr.get_device_id()) {
            tracker.allocate(paddr, len);
          }
        }
      });
    }
  }).unsafe_get();
  return equals(tracker);
}

bool RBMCleaner::equals(const RBMSpaceTracker &_other) const
{
  LOG_PREFIX(RBMSpaceTracker::equals);
  const auto &other = static_cast<const RBMSpaceTracker&>(_other);
  auto rbs = rb_group->get_rb_managers();
  //TODO: multiple rbm allocator
  auto rbm = rbs[0];
  assert(rbm);

  if (rbm->get_device()->get_available_size() / rbm->get_block_size()
      != other.block_usage.size()) {
    assert(0 == "block counts should match");
    return false;
  }
  bool all_match = true;
  for (auto i = other.block_usage.begin();
       i != other.block_usage.end(); ++i) {
    if (i->first < rbm->get_start().as_blk_paddr().get_device_off()) {
      continue;
    }
    auto addr = i->first;
    auto state = rbm->get_extent_state(
      convert_abs_addr_to_paddr(addr, rbm->get_device_id()),
      rbm->get_block_size());
    if ((i->second.used && state == rbm_extent_state_t::ALLOCATED) ||
	(!i->second.used && (state == rbm_extent_state_t::FREE ||
                         state == rbm_extent_state_t::RESERVED))) {
      // pass
    } else {
      all_match = false;
      ERROR("block addr {} mismatch other used: {}",
	    addr, i->second.used);
    }
  }
  return all_match;
}

void RBMCleaner::register_metrics()
{
  namespace sm = seastar::metrics;

  std::string prefix;
  if (is_cold) {
    prefix.append("cold_");
  }
  prefix.append("rbm_cleaner");

  metrics.add_group(prefix, {
    sm::make_counter("total_bytes",
		     [this] { return get_total_bytes(); },
		     sm::description("the size of the space"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("available_bytes",
		     [this] { return get_total_bytes() - get_journal_bytes() - get_used_bytes(); },
		     sm::description("the size of the space is available"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("used_bytes",
		     [this] { return get_used_bytes(); },
		     sm::description("the size of the space occupied by live extents"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

}
