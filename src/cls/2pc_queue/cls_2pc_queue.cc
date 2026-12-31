// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include "cls/2pc_queue/cls_2pc_queue_types.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "cls/2pc_queue/cls_2pc_queue_const.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_src.h"
#include "objclass/objclass.h"

#include <numeric> // for std::accumulate()

// 声明对象类版本，队头和请求的编码版本各自独立。
CLS_VER(1,0)
CLS_NAME(2pc_queue)

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 同一队列溢出的预留共用这个扩展属性，值是整张编号表。
constexpr auto CLS_QUEUE_URGENT_DATA_XATTR_NAME = "cls_queue_urgent_data";

// Compute reserved size from a reservations map
// 按申请时的计费规则恢复一张表占用的字节总量。
static uint64_t calc_reservations_size(
    const cls_2pc_reservations& reservations) {
  uint64_t total = 0;
  // 每笔尚未释放的预留都要计入，编号不影响大小。
  for (const auto& [id, res] : reservations) {
    // 每条另计两字节起始标记和八字节长度字段。
    total += res.size + (res.entries * QUEUE_ENTRY_OVERHEAD);
  }
  return total;
}

// For old queues (below v4), recalculate reserved_size from the reservations
// to fix historical drift. Must be called by every method that writes the
// urgent data back, before any reservation is removed.
// 在旧队头首次按第四版写回前，利用尚未删减的两张表校正预留总量。
static int recalc_reserved_size_if_needed(cls_method_context_t hctx,
                                          cls_2pc_urgent_data& urgent_data,
                                          const char* caller)
{
  // 第四版起直接使用已存计数，避免每次写入都读取溢出表。
  if (urgent_data.decoded_struct_v >= 4) {
    return 0;
  }
  // 先统计队头内联记录，暂不覆盖旧值。
  auto reserved_size = calc_reservations_size(urgent_data.reservations);

  // 只有队头标明发生过溢出才查对象属性。
  if (urgent_data.has_xattrs) {
    bufferlist bl_xattrs;
    // 在当前对象操作上下文中读取同一队列的溢出记录。
    const auto ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME,
                                      &bl_xattrs);
    // 缺少属性按空表处理，其他读取错误会使重算结果不可信。
    if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
      CLS_LOG(1, "ERROR: %s: failed to read xattrs with: %d", caller, ret);
      return ret;
    }
    // 读取成功才尝试解析属性中的映射。
    if (ret >= 0) {
      cls_2pc_reservations xattr_reservations;
      auto iter = bl_xattrs.cbegin();
      try {
        // 扩展属性直接存表，不带队头的版本和计数。
        decode(xattr_reservations, iter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: %s: failed to decode xattrs urgent data map", caller);
        // 损坏的溢出表不能按空表忽略，否则后续会超额分配。
        return -EINVAL;
      }
      // 把外置预留也计入同一份容量预算。
      reserved_size += calc_reservations_size(xattr_reservations);
    }
  }
  CLS_LOG(
      1, "INFO: %s: re-calculated reserved_size of v%u urgent data: %lu -> %lu",
      caller, urgent_data.decoded_struct_v, urgent_data.reserved_size,
      reserved_size);
  // 这里只修正内存副本，调用方还须编码并写回队头。
  urgent_data.reserved_size = reserved_size;
  return 0;
}

// 用通用环形队列承载数据，并为两阶段预留建立空索引。
static int cls_2pc_queue_init(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  auto in_iter = in->cbegin();

  cls_queue_init_op op;
  try {
    // 从通用初始化请求中取得调用方指定的数据区容量。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_init: failed to decode entry: %s", err.what());
    // 请求无法解码时不进入队头初始化。
    return -EINVAL;
  }

  // 默认值表示没有待提交预留，也没有已提交条目。
  cls_2pc_urgent_data urgent_data;

  cls_queue_init_op init_op;

  CLS_LOG(20, "INFO: cls_2pc_queue_init: max size is %lu (bytes)", op.queue_size);

  // 仅沿用请求的数据容量，附加区布局由本类指定。
  init_op.queue_size = op.queue_size;
  // 预留区占二十三 KiB，加上通用头共二十四 KiB。
  init_op.max_urgent_data_size = 23552; // overall head is 24KB ~ pending 1K reservations ops
  // 将初始计数和空表编码进通用队头。
  encode(urgent_data, init_op.bl_urgent_data);

  // 底层将首尾都置于数据区起点，已能读出有效队头时返回对象已存在。
  return queue_init(hctx, init_op);
}

// 返回配置的数据区总字节数，不扣除已用或已预留空间。
static int cls_2pc_queue_get_capacity(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cls_queue_get_capacity_ret op_ret;
  // 通用容量查询从对象布局中扣除整个队头。
  auto ret = queue_get_capacity(hctx, op_ret);
  // 读头失败时直接传播错误，不编码默认容量。
  if (ret < 0) {
    return ret;
  }

  // 将容量放入输出缓冲区，方法返回码另行传递。
  encode(op_ret, *out);
  return 0;
}

// 从环形偏移和队头计数生成主题占用统计。
static int cls_2pc_queue_get_topic_stats(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cls_queue_get_stats_ret op_ret;

  // get head
  cls_queue_head head;
  // 从同一队头取得布局边界和两阶段元数据。
  auto ret = queue_read_head(hctx, head);
  // 队头不可读时无法区分空队列和读取失败。
  if (ret < 0) {
    return ret;
  }
  // 尾偏移大于等于首偏移时合计两段空闲区，相等时未按回绕代数区分满与空。
  const auto remaining_size = (head.tail.offset >= head.front.offset) ?
                              (head.queue_size - head.tail.offset) + (head.front.offset - head.max_head_size) :
                              head.front.offset - head.tail.offset;
  // 数据区减去空闲区得到含记录头的占用，待提交预算尚未移动队尾。
  op_ret.queue_size = head.queue_size - head.max_head_size - remaining_size;

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 条数独立保存在附加区，不能由变长数据的字节数推得。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_get_topic_stats: failed to decode header of queue: %s", err.what());
    // 无法恢复条数时不返回只有字节数的统计。
    return -EINVAL;
  }
  // 使用提交和移除维护的计数，不扫描实际记录。
  op_ret.queue_entries = urgent_data.committed_entries;

  // 两项统计共用一次方法回包。
  encode(op_ret, *out);

  return 0;
}

// 先检查环形空间能否容纳全部承诺，再登记本次预留并返回编号。
static int cls_2pc_queue_reserve(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  cls_2pc_queue_reserve_op res_op;
  try {
    auto in_iter = in->cbegin();
    // 读取本批载荷预算和预计条数。
    decode(res_op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: failed to decode entry: %s", err.what());
    // 请求格式错误时尚未访问队列。
    return -EINVAL;
  }

  // 不允许只为记录头申请空间。
  if (res_op.size == 0) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: cannot reserve zero bytes");
    return -EINVAL;
  }
  // 缺少条数就无法为各条记录预留固定开销。
  if (res_op.entries == 0) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: cannot reserve zero entries");
    return -EINVAL;
  }

  // get head
  cls_queue_head head;
  // 读取当前首尾位置和已登记的预留。
  int ret = queue_read_head(hctx, head);
  // 无法确认可用范围时停止分配。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 恢复编号进度、未提交总量和内联表。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: failed to decode entry: %s", err.what());
    // 附加区损坏时不能从零开始分配编号。
    return -EINVAL;
  }

  // 旧版累计值可能漂移，容量判断前必须计入两处预留。
  ret = recalc_reserved_size_if_needed(hctx, urgent_data,
                                       "cls_2pc_queue_reserve");
  // 无法重建已有承诺时拒绝继续申请。
  if (ret < 0) {
    return ret;
  }

  // 按预计条数计算记录头开销，载荷预算另计。
  const auto overhead = res_op.entries*QUEUE_ENTRY_OVERHEAD;
  // 尾偏移较小时空闲区连续，否则合计对象末段与数据区起始段。
  const auto remaining_size = (head.tail.offset >= head.front.offset) ?
    (head.queue_size - head.tail.offset) + (head.front.offset - head.max_head_size) :
    head.front.offset - head.tail.offset;  


  // 已有预留尚未推进队尾，新旧预算加起来超过空闲字节才拒绝。
  if (res_op.size + urgent_data.reserved_size + overhead > remaining_size) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: reservations exceeded maximum capacity");
    CLS_LOG(10, "INFO: cls_2pc_queue_reserve: remaining size: %lu (bytes)", remaining_size);
    CLS_LOG(10, "INFO: cls_2pc_queue_reserve: current reservations: %lu (bytes)", urgent_data.reserved_size);
    CLS_LOG(10, "INFO: cls_2pc_queue_reserve: requested size: %lu (bytes)", res_op.size);
    // RGW 发布路径把空间不足转换为限流错误。
    return -ENOSPC;
  }

  // 先在内存中记入本批全部预算，暂不写入载荷。
  urgent_data.reserved_size += res_op.size + overhead;
  // note that last id is incremented regardless of failures
  // to avoid "old reservation" issues below
  // 候选编号在本地递增，后续失败若未写头则不会保存这次递增。
  ++urgent_data.last_id;
  // 无符号编号回绕到零时跳过未分配标记。
  if (urgent_data.last_id == cls_2pc_reservation::NO_ID) {
    ++urgent_data.last_id;
  }
  bool result;
  cls_2pc_reservations::iterator last_reservation;
  // 先试放入内联表，同时记录服务端创建时间供过期扫描。
  std::tie(last_reservation, result) = urgent_data.reservations.emplace(std::piecewise_construct,
          std::forward_as_tuple(urgent_data.last_id),
          std::forward_as_tuple(res_op.size, ceph::coarse_real_clock::now(), res_op.entries));
  // 内联表已有同号预留时返回可重试错误，不能覆盖旧记录。
  if (!result) {
    // an old reservation that was never committed or aborted is in the map
    // caller should try again assuming other IDs are ok
    CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: reservation id conflict after rollover: %u", urgent_data.last_id);
    return -EAGAIN;
  }

  // write back head
  // 清掉旧编码再试算加入新记录后的完整队头附加区长度。
  head.bl_urgent_data.clear();
  encode(urgent_data, head.bl_urgent_data);

  const uint64_t urgent_data_length = head.bl_urgent_data.length();

  // 超出内联上限才把本次新增的记录转到扩展属性。
  if (head.max_urgent_data_size < urgent_data_length) {
    CLS_LOG(10, "INFO: cls_2pc_queue_reserve: urgent data size: %lu exceeded maximum: %lu using xattrs", urgent_data_length, head.max_urgent_data_size);
    // add the last reservation to xattrs 
    bufferlist bl_xattrs;
    // 先读取已有溢出表，以免回写时丢掉其他未完成申请。
    auto ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 只有属性缺失允许从空表开始，其他错误原样返回。
    if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: failed to read xattrs with: %d", ret);
      return ret;
    }
    cls_2pc_reservations xattr_reservations;
    // 已有属性时先恢复其全部编号。
    if (ret >= 0) {
      // xattrs exist
      auto iter = bl_xattrs.cbegin();
      try {
        // 解析旧映射以便检查新编号在溢出表中是否冲突。
        decode(xattr_reservations, iter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: failed to decode xattrs urgent data map");
        // 解码失败时拒绝覆盖原属性。
        return -EINVAL;
      } //end - catch
    }
    // 在外置表中重新构造本次申请，时间取本次插入时刻。
    std::tie(std::ignore, result) = xattr_reservations.emplace(std::piecewise_construct,
          std::forward_as_tuple(urgent_data.last_id),
          std::forward_as_tuple(res_op.size, ceph::coarse_real_clock::now(), res_op.entries));
    // 溢出表中编号仍被占用时也返回重试错误。
    if (!result) {
      // an old reservation that was never committed or aborted is in the map
      // caller should try again assuming other IDs are ok
      CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: reservation id conflict inside xattrs after rollover: %u", urgent_data.last_id);
      return -EAGAIN;
    }
    // 用更新后的全表替换原编码，避免追加到旧映射之后。
    bl_xattrs.clear();
    encode(xattr_reservations, bl_xattrs);
    // 通过同一操作上下文把扩展属性更新加入对象事务。
    ret = cls_cxx_setxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 属性写入报错时不再写队头或返回编号。
    if (ret < 0) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_reserve: failed to write xattrs with: %d", ret);
      return ret;
    }
    // remove the last reservation from the reservation list
    // and indicate that spillover happened
    // 标记后续查找可能需要访问扩展属性。
    urgent_data.has_xattrs = true;
    // 只删内联副本，刚才增加的总预算仍为这笔申请保留。
    urgent_data.reservations.erase(last_reservation);
    head.bl_urgent_data.clear();
    // 重新编码溢出标记和缩减后的内联表。
    encode(urgent_data, head.bl_urgent_data);
  }

  // 将编号进度、总预算及索引一并写回队头。
  ret = queue_write_head(hctx, head);
  // 写头失败时调用方拿不到可供提交的成功回包。
  if (ret < 0) {
    return ret;
  }
  
  CLS_LOG(20, "INFO: cls_2pc_queue_reserve: remaining size: %lu (bytes)", remaining_size);
  CLS_LOG(20, "INFO: cls_2pc_queue_reserve: current reservations: %lu (bytes)", urgent_data.reserved_size);
  CLS_LOG(20, "INFO: cls_2pc_queue_reserve: requested size: %lu (bytes)", res_op.size);
  CLS_LOG(20, "INFO: cls_2pc_queue_reserve: urgent data size: %lu (bytes)", urgent_data_length);

  cls_2pc_queue_reserve_ret op_ret;
  // 返回本次登记的编号，供同一对象上的提交或撤销引用。
  op_ret.id = urgent_data.last_id;
  // 把编号编码到写子操作输出，客户端需请求返回向量。
  encode(op_ret, *out);

  return 0;
}

// 把已登记的预算兑现为队尾数据，在同一对象操作中注销预留。
static int cls_2pc_queue_commit(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  cls_2pc_queue_commit_op commit_op;
  try {
    auto in_iter = in->cbegin();
    // 从请求恢复预留编号及逐条载荷。
    decode(commit_op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_commit: failed to decode entry: %s", err.what());
    // 批次无法完整解码时不消费预留。
    return -EINVAL;
  }
  
  // get head
  cls_queue_head head;
  // 取得入队所需的首尾边界和预留索引。
  int ret = queue_read_head(hctx, head);
  // 读头失败时不尝试向数据区追加。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 从队头恢复原申请的索引和记账总量。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_commit: failed to decode entry: %s", err.what());
    // 预留元数据损坏时无法确认提交资格。
    return -EINVAL;
  }

  // must run before the committed reservation is removed below
  // 先把即将兑现的记录算入旧版总量，稍后才能完整扣除。
  ret = recalc_reserved_size_if_needed(hctx, urgent_data,
                                       "cls_2pc_queue_commit");
  // 无法校正旧账时不写入任何条目。
  if (ret < 0) {
    return ret;
  }

  // 优先查内联表，命中后无需读取溢出记录。
  auto it = urgent_data.reservations.find(commit_op.id);
  cls_2pc_reservations xattr_reservations;
  bufferlist bl_xattrs;
  // 仅在队头未命中时才可能转入扩展属性。
  if (it == urgent_data.reservations.end()) {
    // 没有溢出标记就没有其他查找位置，重复提交会因编号缺失而失败。
    if (!urgent_data.has_xattrs) {
        CLS_LOG(1, "ERROR: cls_2pc_queue_commit: reservation does not exist: %u", commit_op.id);
        return -ENOENT;
    }
    // try to look for the reservation in xattrs
    // 读取外置表以定位预算并准备稍后从原处删除。
    auto ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    if (ret < 0) {
      // 属性不存在时统一报告找不到预留。
      if (ret == -ENOENT || ret == -ENODATA) {
        // no xattrs, reservation does not exists
        CLS_LOG(1, "ERROR: cls_2pc_queue_commit: reservation does not exist: %u", commit_op.id);
        return -ENOENT;
      }
      CLS_LOG(1, "ERROR: cls_2pc_queue_commit: failed to read xattrs with: %d", ret);
      // 其他读取错误原样上报，不能断言编号已失效。
      return ret;
    }
    auto iter = bl_xattrs.cbegin();
    try {
      // 恢复整张外置表，删除时还要保留其他申请。
      decode(xattr_reservations, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_commit: failed to decode xattrs urgent data map");
      // 表内容损坏与编号不存在分别报错。
      return -EINVAL;
    } //end - catch
    // 改用外置表的迭代器引用目标记录。
    it = xattr_reservations.find(commit_op.id);
    // 两处都未命中时禁止无预留入队。
    if (it == xattr_reservations.end()) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_commit: reservation does not exist: %u", commit_op.id);
      return -ENOENT;
    }
  }

  auto& res = it->second;
  // 累加向量中各条载荷的实际字节数，不含队列记录头。
  const auto actual_size = std::accumulate(commit_op.bl_data_vec.begin(), 
          commit_op.bl_data_vec.end(), 0UL, [] (uint64_t sum, const bufferlist& bl) {
            return sum + bl.length();
          });
   
  // 此处只比较载荷预算，不校验实际条数是否等于申请条数。
  if (res.size < actual_size) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_commit: trying to commit %lu bytes to a %lu bytes reservation", 
            actual_size,
            res.size);
    // 超额时尚未注销编号，RGW 可先撤销再申请更大预算。
    return -EINVAL;
  }

  // commit the data to the queue
  cls_queue_enqueue_op enqueue_op;
  // 将整批缓冲区交给通用队列按原顺序封装。
  enqueue_op.bl_data_vec = std::move(commit_op.bl_data_vec);
  // 底层按实际条目写入记录头和载荷，并推进内存队尾。
  ret = queue_enqueue(hctx, enqueue_op, head);
  // 入队失败直接上报，不继续注销预留或更新统计。
  if (ret < 0) {
    return ret;
  }

  // 归还开销按原申请条数计算，和预留时的口径一致。
  const auto overhead = res.entries * QUEUE_ENTRY_OVERHEAD;
  // 即使实际载荷较小也释放整笔预算。
  urgent_data.reserved_size -= (res.size + overhead);
  // 若预留两条却只提交一条，这里仍给统计增加两条。
  urgent_data.committed_entries += res.entries;

  // 只有从外置表成功定位记录时该局部表才非空。
  if (xattr_reservations.empty()) {
    // remove the reservation from urgent data
    // 内联命中时直接从待写回的队头中移除编号。
    urgent_data.reservations.erase(it);
  } else {
    // remove the reservation from xattrs
    // 外置命中时必须从迭代器所属的表中删除。
    xattr_reservations.erase(it);
    bl_xattrs.clear();
    // 即使最后一笔也被移除，仍编码空表并保留溢出标记。
    encode(xattr_reservations, bl_xattrs);
    // 将外置索引的变更加入写入载荷所用的同一对象事务。
    ret = cls_cxx_setxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 更新属性失败时结束本次方法，不再提交新队头。
    if (ret < 0) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_commit: failed to write xattrs with: %d", ret);
      return ret;
    }
  }
  
  CLS_LOG(20, "INFO: cls_2pc_queue_commit: current reservations: %lu (bytes)", urgent_data.reserved_size);
  CLS_LOG(20, "INFO: cls_2pc_queue_commit: current reservation entries: %lu", 
          urgent_data.reservations.size() + xattr_reservations.size());

  // write back head
  // 以注销后的索引和计数替换旧附加区。
  head.bl_urgent_data.clear();
  encode(urgent_data, head.bl_urgent_data);
  // 最后写回已推进的队尾，方法返回后仍由 OSD 完成事务。
  return queue_write_head(hctx, head);
}

// 取消未兑现的申请，编号已消失时无需重复归还预算。
static int cls_2pc_queue_abort(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  cls_2pc_queue_abort_op abort_op;
  try {
    auto in_iter = in->cbegin();
    // 撤销请求只提供编号，预算从队列记录取得。
    decode(abort_op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_abort: failed to decode entry: %s", err.what());
    // 请求损坏不能当作编号已不存在。
    return -EINVAL;
  }
  
  // get head
  cls_queue_head head;
  // 先确认队头可读，撤销的幂等行为只适用于后续编号查找。
  int ret = queue_read_head(hctx, head);
  // 队列本身的读取错误仍返回调用方。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 还原两处预留共用的预算计数。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_abort: failed to decode entry: %s", err.what());
    // 索引损坏时不猜测应归还的大小。
    return -EINVAL;
  }

  // must run before the aborted reservation is removed below
  // 在删除目标前按完整预留表重建旧版计数。
  ret = recalc_reserved_size_if_needed(hctx, urgent_data, "cls_2pc_queue_abort");
  // 重算失败时保留原始错误。
  if (ret < 0) {
    return ret;
  }

  // 先尝试在队头内完成撤销。
  auto it = urgent_data.reservations.find(abort_op.id);
  uint64_t reservation_size;
  // 内联未命中才考虑外置记录。
  if (it == urgent_data.reservations.end()) {
    // 从未溢出且找不到编号时，撤销目标已经满足。
    if (!urgent_data.has_xattrs) {
      CLS_LOG(20, "INFO: cls_2pc_queue_abort: reservation does not exist: %u", abort_op.id);
      return 0;
    }
    // try to look for the reservation in xattrs
    bufferlist bl_xattrs;
    // 读取可能包含该编号的整张外置表。
    auto ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    if (ret < 0) {
      // 属性已不存在时无需扣减总量，重复撤销仍成功。
      if (ret == -ENOENT || ret == -ENODATA) {
        // no xattrs, reservation does not exists
        CLS_LOG(20, "INFO: cls_2pc_queue_abort: reservation does not exist: %u", abort_op.id);
        return 0;
      }
      CLS_LOG(1, "ERROR: cls_2pc_queue_abort: failed to read xattrs with: %d", ret);
      // 其他读取错误不能按已撤销处理。
      return ret;
    }
    auto iter = bl_xattrs.cbegin();
    cls_2pc_reservations xattr_reservations;
    try {
      // 解码外置表以便按编号取回原始申请。
      decode(xattr_reservations, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_abort: failed to decode xattrs urgent data map");
      // 属性格式错误时不能安全地改写其他预留。
      return -EINVAL;
    } //end - catch
    // 在外置表重新定位后再计算归还量。
    it = xattr_reservations.find(abort_op.id);
    // 未命中的编号不再参与扣减。
    if (it == xattr_reservations.end()) {
      CLS_LOG(20, "INFO: cls_2pc_queue_abort: reservation does not exist: %u", abort_op.id);
      return 0;
    }
    // 删除迭代器前先按原条数取回记录头开销。
    const auto reservation_overhead = it->second.entries *
        QUEUE_ENTRY_OVERHEAD;
    // 本次释放量包括全部载荷预算。
    reservation_size = it->second.size + reservation_overhead;
    // 从外置表移除目标，其他申请仍保留。
    xattr_reservations.erase(it);
    bl_xattrs.clear();
    // 重建属性值，最后一条删除后仍写入空映射。
    encode(xattr_reservations, bl_xattrs);
    // 把属性替换加入本次撤销的对象事务。
    ret = cls_cxx_setxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 外置表更新失败时不继续写回扣减后的队头。
    if (ret < 0) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_abort: failed to write xattrs with: %d", ret);
      return ret;
    }
  } else {
      // 内联记录同样按申请条数释放固定开销。
      const auto reservation_overhead = it->second.entries *
          QUEUE_ENTRY_OVERHEAD;
      // 在擦除内联记录前保存应归还的全部字节。
      reservation_size = it->second.size + reservation_overhead;
      // 内联命中不需要改写扩展属性。
      urgent_data.reservations.erase(it);
  }

  // remove the reservation
  // 两种存放位置共用一次扣减，已提交条数不变。
  urgent_data.reserved_size -= reservation_size;

  CLS_LOG(20, "INFO: cls_2pc_queue_abort: current reservations: %lu (bytes)", urgent_data.reserved_size);

  // write back head
  head.bl_urgent_data.clear();
  // 编码剩余内联索引和归还后的预算。
  encode(urgent_data, head.bl_urgent_data);
  // 写回队头并透传写入结果，队尾保持原位。
  return queue_write_head(hctx, head);
}

// 以编号为键合并两处未提交的申请，供调用方查看预留快照。
static int cls_2pc_queue_list_reservations(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  //get head
  cls_queue_head head;
  // 先取得内联表所在的队头。
  auto ret = queue_read_head(hctx, head);
  // 队头读取失败不能用空清单代替。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 只读枚举使用实际记录，无需修复旧版总量。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_list_reservations: failed to decode entry: %s", err.what());
    // 无法解析索引时拒绝返回部分结果。
    return -EINVAL;
  }
  
  CLS_LOG(20, "INFO: cls_2pc_queue_list_reservations: %lu reservation entries found", urgent_data.reservations.size());
  cls_2pc_queue_reservations_ret op_ret;
  // 直接把内联表移入响应，原队头无需写回。
  op_ret.reservations = std::move(urgent_data.reservations);
  // 溢出标记表示还需探查属性，不保证其中仍有记录。
  if (urgent_data.has_xattrs) {
    // try to look for the reservation in xattrs
    cls_2pc_reservations xattr_reservations;
    bufferlist bl_xattrs;
    // 获取该对象的外置预留映射。
    ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 缺少属性时只返回内联记录，其他读取错误会中止枚举。
    if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_list_reservations: failed to read xattrs with: %d", ret);
      return ret;
    }
    // 有属性值时才需要解码和合并。
    if (ret >= 0) {
      auto iter = bl_xattrs.cbegin();
      try {
        // 按与内联预留相同的记录格式恢复外置表。
        decode(xattr_reservations, iter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: cls_2pc_queue_list_reservations: failed to decode xattrs urgent data map");
        // 属性损坏时不将仅有的内联数据冒充完整清单。
        return -EINVAL;
      } //end - catch
      CLS_LOG(20, "INFO: cls_2pc_queue_list_reservations: %lu reservation entries found in xatts", xattr_reservations.size());
      // 合并只转入未占用的键，同号时保留内联记录。
      op_ret.reservations.merge(xattr_reservations);
    }
  }
  // 统一编码合并后的表，客户端无需区分存放位置。
  encode(op_ret, *out);

  return 0;
}

// 以同一截止时刻扫描内联和外置预留，集中归还过期预算。
static int cls_2pc_queue_expire_reservations(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  cls_2pc_queue_expire_op expire_op;
  try {
    auto in_iter = in->cbegin();
    // 采用调用方给定的绝对时间，扫描过程中不更新阈值。
    decode(expire_op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_expire_reservations: failed to decode entry: %s", err.what());
    // 不能解析截止时间时不执行清理。
    return -EINVAL;
  }

  //get head
  cls_queue_head head;
  // 读取本轮清理要更新的队头。
  auto ret = queue_read_head(hctx, head);
  // 读头失败时无法确定是否还有外置预留。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 恢复内联申请及两处共用的预算。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_expire_reservations: failed to decode entry: %s", err.what());
    // 附加区损坏时不能只清理外置表。
    return -EINVAL;
  }

  // must run before the stale reservations are removed below
  // 趁过期记录仍在两张表中重建旧队头的初始总量。
  ret = recalc_reserved_size_if_needed(hctx, urgent_data,
                                       "cls_2pc_queue_expire_reservations");
  // 重算失败时不进入删除循环。
  if (ret < 0) {
    return ret;
  }

  CLS_LOG(20, "INFO: cls_2pc_queue_expire_reservations: %lu reservation entries found", urgent_data.reservations.size());
  CLS_LOG(20, "INFO: cls_2pc_queue_expire_reservations: current reservations: %lu (bytes)", urgent_data.reserved_size);

  // 跨两次扫描累加要返还的总字节数。
  uint64_t reservation_size = 0U;
  // 分别记录两处是否发生删除，以确定哪些数据需要写回。
  auto stale_found = false;
  auto xattr_stale_found = false;

  // 编号表不按时间排序，必须检查全部内联记录。
  for (auto it = urgent_data.reservations.begin(); it != urgent_data.reservations.end();) {
    // 严格早于截止时刻才回收，相等时仍保留。
    if (it->second.timestamp < expire_op.stale_time) {
      CLS_LOG(5, "WARNING: cls_2pc_queue_expire_reservations: stale reservation %u will be removed", it->first);
      // 过期释放与主动撤销采用相同的逐条开销。
      const auto reservation_overhead = it->second.entries *
          QUEUE_ENTRY_OVERHEAD;
      // 在记录失效前累计载荷预算与开销。
      reservation_size += it->second.size + reservation_overhead;
      // 擦除返回下一个有效位置，不能再额外递增。
      it = urgent_data.reservations.erase(it);
      stale_found = true;
    } else {
      // 存活记录不改变预算，直接检查下一笔。
      ++it;
    }
  }

  // 即使内联表没有过期项，外置表也可能需要清理。
  if (urgent_data.has_xattrs) {
    // try to look for the reservation in xattrs
    cls_2pc_reservations xattr_reservations;
    bufferlist bl_xattrs;
    // 读取溢出表后才能确定本次总释放量。
    ret = cls_cxx_getxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
    // 属性缺失不妨碍内联清理，其他错误中止整个方法。
    if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_expire_reservations: failed to read xattrs with: %d", ret);
      return ret;
    }
    // 只有取到属性值才扫描外置记录。
    if (ret >= 0) {
      auto iter = bl_xattrs.cbegin();
      try {
        // 先解码整张映射，确保能保留未过期的申请。
        decode(xattr_reservations, iter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: cls_2pc_queue_expire_reservations: failed to decode xattrs urgent data map");
        // 解码失败时内联删减仍在内存中，尚未写头。
        return -EINVAL;
      } //end - catch
      CLS_LOG(20, "INFO: cls_2pc_queue_expire_reservations: %lu reservation entries found in xatts", xattr_reservations.size());
      // 单独遍历外置表，不依赖内联扫描的命中情况。
      for (auto it = xattr_reservations.begin(); it != xattr_reservations.end();) {
        // 两处使用同一个严格时间边界。
        if (it->second.timestamp < expire_op.stale_time) {
          CLS_LOG(5, "WARNING: cls_2pc_queue_expire_reservations: stale reservation %u will be removed", it->first);
          // 按外置记录自己的预留条数计算固定开销。
          const auto reservation_overhead = it->second.entries *
              QUEUE_ENTRY_OVERHEAD;
          // 将本笔释放量并入内联扫描的累计值。
          reservation_size += it->second.size + reservation_overhead;
          // 擦除后从返回位置继续，避免漏查相邻记录。
          it = xattr_reservations.erase(it);
          // 标记属性值需要重写，即使删完后表为空。
          xattr_stale_found = true;
        } else {
          // 未过期的外置申请继续占用原有预算。
          ++it;
        }
      }
      // 外置表没有变化时省去整表重写。
      if (xattr_stale_found) {
        // write xattr back without stale reservations
        bl_xattrs.clear();
        // 只编码扫描后存活的映射。
        encode(xattr_reservations, bl_xattrs);
        // 在同一对象操作中替换扩展属性。
        ret = cls_cxx_setxattr(hctx, CLS_QUEUE_URGENT_DATA_XATTR_NAME, &bl_xattrs);
        // 属性写入失败时不再扣减队头总量。
        if (ret < 0) {
          CLS_LOG(1, "ERROR: cls_2pc_queue_expire_reservations: failed to write xattrs with: %d", ret);
          return ret;
        }
      }
    }
  }

  // 任一表有删除都要更新共用预算，即使内联表没有变化。
  if (stale_found || xattr_stale_found) { 
    // 两处累加的释放量只在这里扣除一次。
    urgent_data.reserved_size -= reservation_size;
    CLS_LOG(20, "INFO: cls_2pc_queue_expire_reservations: reservations after cleanup: %lu (bytes)", urgent_data.reserved_size);
    // write back head without stale reservations
    head.bl_urgent_data.clear();
    // 写入存活的内联表和新的总预算。
    encode(urgent_data, head.bl_urgent_data);
    // 将队头更新加入本次清理事务。
    return queue_write_head(hctx, head);
  }

  // 没有过期项就不写头，旧版总量即使重算也只留在内存。
  return 0;
}

// 读取已提交条目的一页，未兑现的预留不在环形数据区内。
static int cls_2pc_queue_list_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_queue_list_op op;
  try {
    // 沿用通用队列的起止游标和数量上限。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_list_entries: failed to decode entry: %s", err.what());
    // 分页请求损坏时无需访问数据区。
    return -EINVAL;
  }

  cls_queue_head head;
  // 取得本次读取的队首、队尾和回绕代数。
  auto ret = queue_read_head(hctx, head);
  // 无法读取边界时不能返回空页表示结束。
  if (ret < 0) {
    return ret;
  }

  cls_queue_list_ret op_ret;
  // 通用枚举负责跨环形边界拼接记录并生成下一游标。
  ret = queue_list_entries(hctx, op, op_ret, head);
  // 游标或数据读取错误直接上报，不交付部分页面。
  if (ret < 0) {
    return ret;
  }

  // 一并返回条目、截断标志和下一位置。
  encode(op_ret, *out);
  return 0;
}

// 为未提供删除条数的请求统计队首到结束游标之前的记录。
static int cls_2pc_queue_count_entries(cls_method_context_t hctx, cls_queue_list_op& op, cls_queue_head& head,
                                       uint32_t& entries_to_remove)
{
  cls_queue_list_ret op_ret;
  // 使用移除前的队头按同一边界枚举，避免推进队首后再计数。
  auto ret = queue_list_entries(hctx, op, op_ret, head);
  // 无法完整枚举时不把部分条数用于扣减。
  if (ret < 0) {
    return ret;
  }

  // 只取枚举结果的条数，条目内容不返回客户端。
  entries_to_remove = op_ret.entries.size();
  return 0;
}

// 按游标移除已消费前缀，并同步调整已提交条数。
static int cls_2pc_queue_remove_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_2pc_queue_remove_op rem_2pc_op;
  try {
    // 按兼容格式读取结束游标和可选的删除条数。
    decode(rem_2pc_op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_remove_entries: failed to decode entry: %s", err.what());
    // 无法解码请求时不改变队首。
    return -EINVAL;
  }

  cls_queue_head head;
  // 计数和删除必须基于同一个起始队首。
  auto ret = queue_read_head(hctx, head);
  // 读头失败时既不枚举也不清除数据。
  if (ret < 0) {
    return ret;
  }

  // Old RGW is running, and it sent cls_queue_remove_op instead of cls_2pc_queue_remove_op
  // 旧请求缺少条数或新请求显式传零时，都需要现场计数。
  if (rem_2pc_op.entries_to_remove == 0) {
    CLS_LOG(10, "INFO: cls_2pc_queue_remove_entries: incompatible RGW with rados, counting entries to remove...");
    cls_queue_list_op list_op;
    // 放宽条数上限，由结束游标或队尾终止枚举。
    list_op.max = std::numeric_limits<uint64_t>::max(); // max length because endmarker is the stopping condition.
    // 不设起始游标，从当前队首数到指定位置之前。
    list_op.end_marker = rem_2pc_op.end_marker;
    // 在实际移除前补齐用于统计的条数。
    ret = cls_2pc_queue_count_entries(hctx, list_op, head, rem_2pc_op.entries_to_remove);
    // 补算失败时保留原队首和计数。
    if (ret < 0) {
      CLS_LOG(1, "ERROR: cls_2pc_queue_remove_entries: returned: %d", ret);
      return ret;
    }
    CLS_LOG(10, "INFO: cls_2pc_queue_remove_entries: counted: %u", rem_2pc_op.entries_to_remove);
  }

  cls_queue_remove_op rem_op;
  // 底层删除只接收游标，条数不会限制实际删除范围。
  rem_op.end_marker = std::move(rem_2pc_op.end_marker);
  // 通用队列按边界清零相应区间并更新内存队首。
  ret = queue_remove_entries(hctx, rem_op, head);
  // 边界非法或清零失败时不继续更新统计。
  if (ret < 0) {
    return ret;
  }

  cls_2pc_urgent_data urgent_data;
  try {
    auto in_iter = head.bl_urgent_data.cbegin();
    // 从保留下来的附加区取出删除前的已提交条数。
    decode(urgent_data, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_2pc_queue_remove_entries: failed to decode header of queue: %s", err.what());
    // 元数据损坏时上报错误，不写入推进后的队头。
    return -EINVAL;
  }
  // 删除虽不消费预留，但写回第四版队头前仍须校正旧版总量。
  ret = recalc_reserved_size_if_needed(hctx, urgent_data,
                                       "cls_2pc_queue_remove_entries");
  // 重算失败时不能把旧计数标为第四版。
  if (ret < 0) {
    return ret;
  }
  // 非零入参未经枚举核对，若大于现有计数则无符号减法会回绕。
  urgent_data.committed_entries -= rem_2pc_op.entries_to_remove;
  // write back head
  head.bl_urgent_data.clear();
  // 将新的条数与校正后的预留总量一起编码。
  encode(urgent_data, head.bl_urgent_data);

  // 在同一对象事务中写回新队首和统计。
  return queue_write_head(hctx, head);
}

// 加载对象类时把客户端使用的方法描述绑定到本文件的实现。
CLS_INIT(2pc_queue)
{
  CLS_LOG(0, "Loaded 2pc queue class!");

  // 类句柄确定注册目标，各方法句柄接收对应的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_2pc_queue_init;
  cls_method_handle_t h_2pc_queue_get_capacity;
  cls_method_handle_t h_2pc_queue_get_topic_stats;
  cls_method_handle_t h_2pc_queue_reserve;
  cls_method_handle_t h_2pc_queue_commit;
  cls_method_handle_t h_2pc_queue_abort;
  cls_method_handle_t h_2pc_queue_list_reservations;
  cls_method_handle_t h_2pc_queue_list_entries;
  cls_method_handle_t h_2pc_queue_remove_entries;
  cls_method_handle_t h_2pc_queue_expire_reservations;

  using namespace cls::tpc_queue;
  // 用客户端发送的类名建立对象类注册项。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述中取得方法名和读写权限。
  ClassRegistrar<ClassId> cls(h_class);

  using namespace method;
  // 初始化绑定到创建通用队头和空预留表的入口。
  cls.register_cxx_method(init,                cls_2pc_queue_init,                &h_2pc_queue_init);
  // 容量和占用分别使用不同的只读响应格式。
  cls.register_cxx_method(get_capacity,        cls_2pc_queue_get_capacity,        &h_2pc_queue_get_capacity);
  cls.register_cxx_method(get_topic_stats,     cls_2pc_queue_get_topic_stats,     &h_2pc_queue_get_topic_stats);
  // 申请、提交和撤销共享同一对象上的预留状态。
  cls.register_cxx_method(reserve,             cls_2pc_queue_reserve,             &h_2pc_queue_reserve);
  cls.register_cxx_method(commit,              cls_2pc_queue_commit,              &h_2pc_queue_commit);
  cls.register_cxx_method(method::abort,       cls_2pc_queue_abort,               &h_2pc_queue_abort);
  // 分别提供待提交索引和已提交数据的只读视图。
  cls.register_cxx_method(list_reservations,   cls_2pc_queue_list_reservations,   &h_2pc_queue_list_reservations);
  cls.register_cxx_method(list_entries,        cls_2pc_queue_list_entries,        &h_2pc_queue_list_entries);
  // 移除消费前缀和清理未提交预留分别更新不同计数。
  cls.register_cxx_method(remove_entries,      cls_2pc_queue_remove_entries,      &h_2pc_queue_remove_entries);
  cls.register_cxx_method(expire_reservations, cls_2pc_queue_expire_reservations, &h_2pc_queue_expire_reservations);

  return;
}

