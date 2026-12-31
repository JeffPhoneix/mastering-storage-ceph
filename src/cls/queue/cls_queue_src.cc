// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include "objclass/objclass.h"
#include "cls/queue/cls_queue_types.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_const.h"
#include "cls/queue/cls_queue_src.h"

using std::string;
using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 首次从对象起点读取 4 KiB，实际队头可能小于或大于这一段。
const uint64_t page_size = 4096;
// 列举每次最多读取 4 MiB，跨块记录由后续读取补齐。
const uint64_t large_chunk_size = 1ul << 22;

// 把队头封装为魔数、正文长度和版本化正文，写入当前对象起点。
int queue_write_head(cls_method_context_t hctx, cls_queue_head& head)
{
  bufferlist bl;
  // 将魔数收窄为协议规定的两字节宽度再编码。
  uint16_t entry_start = QUEUE_HEAD_START;
  encode(entry_start, bl);

  bufferlist bl_head;
  // 单独编码正文，以便在外层写入其准确长度。
  encode(head, bl_head);

  // 长度字段占八字节，数值不含魔数和长度字段本身。
  uint64_t encoded_len = bl_head.length();
  encode(encoded_len, bl);

  // 把正文缓冲区接到前缀之后，形成一次写入的内容。
  bl.claim_append(bl_head);

  // 校验包含前缀的实际总长，越过预留区会覆盖第一条记录。
  if (bl.length() > head.max_head_size) {
    CLS_LOG(0, "ERROR: queue_write_head: invalid head size = %u and urgent data size = %u \n", bl.length(), head.bl_urgent_data.length());
    return -EINVAL;
  }

  // 只写有效头字节并提示近期还会访问，写入沿用本次类调用的事务上下文。
  int ret = cls_cxx_write2(hctx, 0, bl.length(), &bl, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
  // 底层写失败时向外层传递原错误。
  if (ret < 0) {
    CLS_LOG(5, "ERROR: queue_write_head: failed to write head");
    return ret;
  }
  // 此时写子操作已成功返回，事务仍由外层提交。
  return 0;
}

// 读取并校验队头，遇到超出首块的应用数据时再补读。
int queue_read_head(cls_method_context_t hctx, cls_queue_head& head)
{
  // 首块从偏移零开始，预留区长度要等解码后才知道。
  uint64_t chunk_size = page_size, start_offset = 0;

  bufferlist bl_head;
  // 同步读取首块，返回值是实际字节数或负错误码。
  const auto  ret = cls_cxx_read(hctx, start_offset, chunk_size, &bl_head);
  // 对象读取失败时保留底层错误供初始化路径判别。
  if (ret < 0) {
    CLS_LOG(5, "ERROR: queue_read_head: failed to read head");
    return ret;
  }
  // 零字节表示没有可解码的头，与格式错误共用返回码。
  if (ret == 0) {
    CLS_LOG(20, "INFO: queue_read_head: empty head, not initialized yet");
    return -EINVAL;
  }

  //Process the chunk of data read
  auto it = bl_head.cbegin();
  // Queue head start
  uint16_t queue_head_start;
  try {
    // 从首块开头读取两字节标识，迭代器随后指向正文长度。
    decode(queue_head_start, it);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: queue_read_head: failed to decode queue start: %s", err.what());
    // 连魔数都不完整时按无效队头返回。
    return -EINVAL;
  }
  // 拒绝把其他格式的对象内容当作队头继续解释。
  if (queue_head_start != QUEUE_HEAD_START) {
    CLS_LOG(0, "ERROR: queue_read_head: invalid queue start");
    return -EINVAL;
  }

  uint64_t encoded_len;
  try {
    // 读取正文声明的字节数，用于决定是否还要访问下一段。
    decode(encoded_len, it);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: queue_read_head: failed to decode encoded head size: %s", err.what());
    // 长度字段残缺时无法确定补读范围。
    return -EINVAL;
  }

  // 首块中魔数和长度共占十字节，正文超过剩余部分才需补读。
  if (encoded_len > (chunk_size - QUEUE_ENTRY_OVERHEAD)) {
    // 补读紧接首次请求的末端，避免重复拼入前缀。
    start_offset = chunk_size;
    // 只取声明正文中首块容纳不下的字节。
    chunk_size = (encoded_len - (chunk_size - QUEUE_ENTRY_OVERHEAD));
    bufferlist bl_remaining_head;
    // 按顺序访问提示读取队头剩余部分。
    const auto ret = cls_cxx_read2(hctx, start_offset, chunk_size, &bl_remaining_head, CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
    // 补读失败时不尝试解码不完整的应用状态。
    if (ret < 0) {
      CLS_LOG(5, "ERROR: queue_read_head: failed to read remaining part of head");
      return ret;
    }
    // 把后续字节接回原缓冲区，保留前缀之后的解码位置。
    bl_head.claim_append(bl_remaining_head);
  }

  try {
    // 从正文起点恢复布局、首尾游标和应用数据。
    decode(head, it);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: queue_read_head: failed to decode head: %s", err.what());
    // 正文损坏或版本无法解析也归入无效队头。
    return -EINVAL;
  }

  return 0;
}

// 先探测现有对象头，再按请求建立环形区的初始边界。
int queue_init(cls_method_context_t hctx, const cls_queue_init_op& op)
{
  //get head and its size
  cls_queue_head head;
  // 复用读头校验结果决定是否允许初始化。
  int ret = queue_read_head(hctx, head);

  //head is already initialized
  // 已有可解码的队头时拒绝重建，避免重置在用游标。
  if (ret == 0) {
    return -EEXIST;
  }

  // 只有负的 EINVAL 可继续，空头和格式损坏在这里没有区分。
  if (ret < 0 && ret != -EINVAL) {
    return ret;
  }

  // 请求携带应用状态时将其保存在队头正文中。
  if (op.bl_urgent_data.length() > 0) {
    head.bl_urgent_data = op.bl_urgent_data;
  }

  // 基础预留量加应用额外预留量决定数据区起点。
  head.max_head_size = QUEUE_HEAD_SIZE_1K + op.max_urgent_data_size;
  // 将请求的数据区容量换算成对象内的排他末端偏移。
  head.queue_size = op.queue_size + head.max_head_size;
  // 另存额外预留量，供上层与实际附加内容长度区分。
  head.max_urgent_data_size = op.max_urgent_data_size;
  // 首尾从同一代开始，尚未发生回绕。
  head.tail.gen = head.front.gen = 0;
  // 两个游标都落在预留区之后，同代同位置表示队列为空。
  head.tail.offset = head.front.offset = head.max_head_size;
  
  CLS_LOG(20, "INFO: init_queue_op queue actual size %lu", head.queue_size);
  CLS_LOG(20, "INFO: init_queue_op head size %lu", head.max_head_size);
  CLS_LOG(20, "INFO: init_queue_op queue front offset %s", head.front.to_str().c_str());
  CLS_LOG(20, "INFO: init_queue_op queue max urgent data size %lu", head.max_urgent_data_size);

  // 只写初始队头，无需预写整个数据区。
  return queue_write_head(hctx, head);
}

// 从队头取得数据区总容量，不依赖当前对象已写到的长度。
int queue_get_capacity(cls_method_context_t hctx, cls_queue_get_capacity_ret& op_ret)
{
  //get head
  cls_queue_head head;
  // 先恢复逻辑末端和头区预留量。
  int ret = queue_read_head(hctx, head);
  // 读取失败时不使用默认布局填充结果。
  if (ret < 0) {
    return ret;
  }

  // 扣除全部头区，还原建队时请求的字节数。
  op_ret.queue_capacity = head.queue_size - head.max_head_size;

  CLS_LOG(20, "INFO: queue_get_capacity: size of queue is %lu", op_ret.queue_capacity);

  return 0;
}


/*
enqueue of new bufferlist happens in the free spaces of the queue, the queue can be in
one of two states:

(1) split free space
+-------------+--------------------------------------------------------------------+
| object head |                XXXXXXXXXXXXXXXXXXXXXXXXXXX                         |
|             |                ^                         ^                         |
| front  tail |                |                         |                         |
+---+------+--+----------------|-------------------------|-------------------------+
    |      |                   |                         |
    |      +-------------------|-------------------------+
    +--------------------------+

(2) continuous free space
+-------------+--------------------------------------------------------------------+
| object head |XXXXXXXXXXXXXXXXX                         XXXXXXXXXXXXXXXXXXXXXXXXXX|
|             |                ^                         ^                         |
| front  tail |                |                         |                         |
+---+------+--+----------------|-------------------------|-------------------------+
    |      |                   |                         |
    |      +-------------------+                         |
    +----------------------------------------------------+
*/

// 按记录顺序向环形区追加数据，调用方在整批成功后另行保存队头。
int queue_enqueue(cls_method_context_t hctx, cls_queue_enqueue_op& op, cls_queue_head& head)
{
  // 仅在进入批次时检查队尾是否领先队首整整一圈，同偏移同代则为空。
  if ((head.front.offset == head.tail.offset) && (head.tail.gen == head.front.gen + 1)) {
    CLS_LOG(0, "ERROR: No space left in queue");
    return -ENOSPC;
  }

  // 每轮接着上一条的新队尾写入，循环内按偏移判断可用区段。
  for (auto& bl_data : op.bl_data_vec) {
    bufferlist bl;
    // 每条记录先写两字节魔数，供扫描时识别记录起点。
    uint16_t entry_start = QUEUE_ENTRY_START;
    encode(entry_start, bl);
    // 八字节长度只计负载，实际占用还包括十字节前缀。
    uint64_t data_size = bl_data.length();
    encode(data_size, bl);
    // 移入负载后请求中的该缓冲区被消耗，失败重试需重新准备内容。
    bl.claim_append(bl_data);
  
    CLS_LOG(10, "INFO: queue_enqueue(): Total size to be written is %u and data size is %lu", bl.length(), data_size);

    // 队尾在队首右侧或与其重合时，先尝试利用直到逻辑末端的空间。
    if (head.tail.offset >= head.front.offset) {
      // check if data can fit in the remaining space in queue
      // 整条记录含前缀能放下时一次写完，恰好到边界则在轮末回绕。
      if ((head.tail.offset + bl.length()) <= head.queue_size) {
        CLS_LOG(5, "INFO: queue_enqueue: Writing data size and data: offset: %s, size: %u", head.tail.to_str().c_str(), bl.length());
        //write data size and data at tail offset
        // 以顺序访问提示从尾游标写入完整记录。
        auto ret = cls_cxx_write2(hctx, head.tail.offset, bl.length(), &bl, CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
        // 写失败时保留本条开始前的尾位置并终止批次。
        if (ret < 0) {
          return ret;
        }
        // 按实际记录总长推进，下一条紧接当前负载。
        head.tail.offset += bl.length();
      } else {
        // 把末端剩余量与数据区起点到队首的空闲量相加，排除队头。
        uint64_t free_space_available = (head.queue_size - head.tail.offset) + (head.front.offset - head.max_head_size);
        //Split data if there is free space available
        // 只有两段合计够放整条记录才开始拆写。
        if (bl.length() <= free_space_available) {
          // 第一段恰好填满末端，切点也可能落在记录前缀内部。
          uint64_t size_before_wrap = head.queue_size - head.tail.offset;
          bufferlist bl_data_before_wrap;
          // 切出前段后，原缓冲区只留下回绕后要写的字节。
          bl.splice(0, size_before_wrap, &bl_data_before_wrap);
          //write spliced (data size and data) at tail offset
          CLS_LOG(5, "INFO: queue_enqueue: Writing spliced data at offset: %s and data size: %u", head.tail.to_str().c_str(), bl_data_before_wrap.length());
          // 先在旧代的尾位置写完前段。
          auto ret = cls_cxx_write2(hctx, head.tail.offset, bl_data_before_wrap.length(), &bl_data_before_wrap, CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
          // 前段失败就停止，尚未切换到新一代。
          if (ret < 0) {
            return ret;
          }
          // 跳过队头预留区，从数据区起点继续。
          head.tail.offset = head.max_head_size;
          // 跨越逻辑末端后用新代次标识复用的偏移。
          head.tail.gen += 1;
          //write remaining data at tail offset after wrapping around
          CLS_LOG(5, "INFO: queue_enqueue: Writing remaining data at offset: %s and data size: %u", head.tail.to_str().c_str(), bl.length());
          // 后段直接续写剩余字节，不能再加一份记录前缀。
          ret = cls_cxx_write2(hctx, head.tail.offset, bl.length(), &bl, CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
          // 后段失败时内存尾已回绕，调用方应放弃回写本次队头。
          if (ret < 0) {
            return ret;
          }
          // 新一代只累加后段占用，前段已经计入上一代。
          head.tail.offset += bl.length();
        } else {
          CLS_LOG(0, "ERROR: No space left in queue\n");
          // return queue full error
          // 两段合计不足时整批报空间不足，当前记录尚未拆写。
          return -ENOSPC;
        }
      }
    // 队尾已经绕到队首左侧，空闲区只有两者之间这一段。
    } else if (head.front.offset > head.tail.offset) {
      // 允许恰好填到队首，越过它会覆盖未消费的记录。
      if ((head.tail.offset + bl.length()) <= head.front.offset) {
        CLS_LOG(5, "INFO: queue_enqueue: Writing data size and data: offset: %s, size: %u", head.tail.to_str().c_str(), bl.length());
        //write data size and data at tail offset
        // 在连续空闲区一次写入前缀与负载。
        auto ret = cls_cxx_write2(hctx, head.tail.offset, bl.length(), &bl, CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
        // 写操作报错时不继续处理后面的记录。
        if (ret < 0) {
          return ret;
        }
        // 成功后尾游标移到已写记录之后。
        head.tail.offset += bl.length();
      } else {
        CLS_LOG(0, "ERROR: No space left in queue");
        // return queue full error
        // 连续空闲区不足时不能再绕过仍有数据的队首。
        return -ENOSPC;
      }
    }

    // 整条写入恰好抵达逻辑末端时，也要把下一次写入定位到新一代。
    if (head.tail.offset == head.queue_size) {
      // 回绕落点取决于建队时为应用额外保留的空间。
      head.tail.offset = head.max_head_size;
      // 代次递增使绕回队首的满队列区别于空队列。
      head.tail.gen += 1;
    }
    CLS_LOG(20, "INFO: queue_enqueue: New tail offset: %s", head.tail.to_str().c_str());
  } //end - for

  // 记录写入已安排完毕，更新后的队尾仍只在传入的队头里。
  return 0;
}

// 按逻辑顺序分块扫描，跨块时分别保留记录起点和已解析的前缀状态。
int queue_list_entries(cls_method_context_t hctx, const cls_queue_list_op& op, cls_queue_list_ret& op_ret, cls_queue_head& head)
{
  // If queue is empty, return from here
  // 首尾同代同偏移时直接返回空页，连请求起点的格式检查也会跳过。
  if ((head.front.offset == head.tail.offset) && (head.front.gen == head.tail.gen)) {
    CLS_LOG(20, "INFO: queue_list_entries(): Next offset is %s", head.front.to_str().c_str());
    // 空页也返回当前队首，追加新记录后可从这里续读。
    op_ret.next_marker = head.front.to_str();
    // 当前已读尽，调用方无需继续翻页。
    op_ret.is_truncated = false;
    return 0;
  }

  cls_queue_marker start_marker;
  // 空串使用默认游标，非空起点的任何解析错误都统一转为参数错误。
  if (!op.start_marker.empty() && start_marker.from_str(op.start_marker.c_str()) != 0) {
    CLS_LOG(5, "ERROR: queue_list_entries: invalid start marker: %s", op.start_marker.c_str());
    return -EINVAL;
  }
  // 退出扫描时再根据停止原因确定续读游标。
  cls_queue_marker next_marker = {0, 0};

  uint64_t start_offset = 0, gen = 0;
  // 偏移为零也按默认起点处理，忽略传入的代次。
  if (start_marker.offset == 0) {
    // 以本次读头看到的最早未删除记录为起点。
    start_offset = head.front.offset;
    gen = head.front.gen;
  } else {
    // 显式起点沿用调用方的代次，下方区间判断只检查偏移。
    start_offset = start_marker.offset;
    gen = start_marker.gen;
  }

  // 先假定队尾之前仍有数据，确定读尽或续读点等于队尾时再清除。
  op_ret.is_truncated = true;
  // 分别跟踪当前连续区间剩余字节和本轮读取量。
  uint64_t contiguous_data_size = 0, size_to_read = 0;
  // 只有从回绕前的高偏移段开始时才需要切换到低偏移段。
  bool wrap_around = false;

  //Calculate length of contiguous data to be read depending on front, tail and start offset
  //a start offset outside of the data held by the queue would make the size
  //below underflow, and the loop read past the end of the queue forever
  // 队尾在队首右侧时，有效记录只占一个连续区间。
  if (head.tail.offset > head.front.offset) {
    // 允许从队尾读空页，区间之外的偏移直接拒绝。
    if (start_offset < head.front.offset || start_offset > head.tail.offset) {
      CLS_LOG(5, "ERROR: queue_list_entries: start offset %lu is not between the front %lu and the tail %lu",
              start_offset, head.front.offset, head.tail.offset);
      return -EINVAL;
    }
    // 从请求起点算到尾游标，尾游标本身不含数据。
    contiguous_data_size = head.tail.offset - start_offset;
  // 非空且队首不小于队尾时按跨末端布局处理，包括满队列。
  } else if (head.front.offset >= head.tail.offset) {
    // 起点超过逻辑末端时不能做无符号减法。
    if (start_offset > head.queue_size) {
      CLS_LOG(5, "ERROR: queue_list_entries: start offset %lu is past the end of the queue %lu",
              start_offset, head.queue_size);
      return -EINVAL;
    // 起点落在高偏移段时，先读到逻辑末端。
    } else if (start_offset >= head.front.offset) {
      contiguous_data_size = head.queue_size - start_offset;
      // 高段耗尽后还要从头区之后接着读。
      wrap_around = true;
    // 低偏移段只检查队尾上界，此处没有另验队头预留区下界。
    } else if (start_offset <= head.tail.offset) {
      // 起点已在回绕后的一段，无需再次跨越末端。
      contiguous_data_size = head.tail.offset - start_offset;
    } else {
      CLS_LOG(5, "ERROR: queue_list_entries: start offset %lu is between the tail %lu and the front %lu",
              start_offset, head.tail.offset, head.front.offset);
      // 队尾与队首之间的空闲区不能作为扫描起点。
      return -EINVAL;
    }
  }

  CLS_LOG(10, "INFO: queue_list_entries(): front is: %s, tail is %s", head.front.to_str().c_str(), head.tail.to_str().c_str());

  // 起点已保存和前缀已解码是两个独立状态，前缀本身也可能跨块。
  bool offset_populated = false, entry_start_processed = false;
  // 跨块保留当前负载总长，只有完整收录的记录才计入条数。
  uint64_t data_size = 0, num_ops = 0;
  // 按两字节宽度读取记录魔数。
  uint16_t entry_start = 0;
  // 暂存上个块末尾尚未凑齐的前缀或负载。
  bufferlist bl;
  // 保存跨块记录的原始标记，也用于向外层传递命中的终点。
  string last_marker;
  // 每轮取一个连续块，直到达到条数限制、指定终点或队尾。
  do
  {
    CLS_LOG(10, "INFO: queue_list_entries(): start_offset is %lu", start_offset);
  
    bufferlist bl_chunk;
    //Read chunk size at a time, if it is less than contiguous data size, else read contiguous data size
    // 读取量同时受单块上限和当前连续区间约束，避免越过环形边界。
    size_to_read = std::min(contiguous_data_size, large_chunk_size);
    CLS_LOG(10, "INFO: queue_list_entries(): size_to_read is %lu", size_to_read);
    // 本段没有可读字节时直接以队尾结束，避免发出零长度读。
    if (size_to_read == 0) {
      next_marker = head.tail;
      op_ret.is_truncated = false;
      CLS_LOG(20, "INFO: queue_list_entries(): size_to_read is 0, hence breaking out!\n");
      break;
    }

    // 从当前对象偏移同步取块，负返回值表示读取失败。
    auto ret = cls_cxx_read(hctx, start_offset, size_to_read, &bl_chunk);
    // 读失败时终止整页扫描，由外层决定是否编码结果。
    if (ret < 0) {
      return ret;
    }

    //If there is leftover data from previous iteration, append new data to leftover data
    // 按上轮残留长度回推拼接块基址，跨末端记录自身沿用保存的标记。
    uint64_t entry_start_offset = start_offset - bl.length(); //NOLINT(bugprone-use-after-move)
    CLS_LOG(20, "INFO: queue_list_entries(): Entry start offset accounting for leftover data is %lu", entry_start_offset);
    // 把本轮新字节接在残留之后，恢复记录的逻辑顺序。
    bl.claim_append(bl_chunk);
    // 将拼好的数据交给本轮解析器。
    bl_chunk = std::move(bl);
    // 清空移出后的暂存区，准备接收下一段残留。
    bl.clear(); //NOLINT(bugprone-use-after-move)
    CLS_LOG(20, "INFO: queue_list_entries(): size of chunk %u", bl_chunk.length());

    //Process the chunk of data read
    // 块内下标追踪已消费的字节数，包含拼入的上轮残留。
    unsigned index = 0;
    auto it = bl_chunk.cbegin();
    // 剩余量用于判断前缀和负载能否一次取全。
    uint64_t size_to_process = bl_chunk.length();
    // 每轮尝试拼出一条记录，不足时保存进度并退出内层循环。
    do {
      CLS_LOG(10, "INFO: queue_list_entries(): index: %u, size_to_process: %lu", index, size_to_process);
      cls_queue_entry entry;
      // 确保用于计算标记的下标与实际解码位置一致。
      ceph_assert(it.get_off() == index);
      //Use the last marker saved in previous iteration as the marker for this entry
      // 续拼旧记录时沿用魔数所在的代次和偏移，不能取新块起点。
      if (offset_populated) {
        entry.marker = last_marker;
      }
      //Populate offset if not done in previous iteration
      // 开始新记录时才按当前块位置生成标记。
      if (! offset_populated) {
        // 在解码前缀之前定位，续读该标记会再次读到本条。
        cls_queue_marker marker = {entry_start_offset + index, gen};
        CLS_LOG(5, "INFO: queue_list_entries(): offset: %s\n", marker.to_str().c_str());
        entry.marker = marker.to_str();
      }
      // Magic number + Data size - process if not done in previous iteration
      // 若上轮已解析完整前缀，本轮直接使用保留的负载总长。
      if (! entry_start_processed ) {
        // 魔数和长度必须同时可读，否则整个前缀留待下一块。
        if (size_to_process >= QUEUE_ENTRY_OVERHEAD) {
          // Decode magic number at start
          try {
            // 先确认当前位置具有记录标识，再解释后续长度。
            decode(entry_start, it);
          } catch (const ceph::buffer::error& err) {
            CLS_LOG(10, "ERROR: queue_list_entries: failed to decode entry start: %s", err.what());
            // 魔数读取异常时拒绝继续扫描。
            return -EINVAL;
          }
          // 魔数不匹配可能是起点未对齐，不能继续按记录格式前进。
          if (entry_start != QUEUE_ENTRY_START) {
            CLS_LOG(5, "ERROR: queue_list_entries: invalid entry start %u", entry_start);
            return -EINVAL;
          }
          // 从剩余量中扣掉已读魔数，同步推进块内下标。
          index += sizeof(uint16_t);
          size_to_process -= sizeof(uint16_t);
          // Decode data size
          try {
            // 读取完整负载长度，跨块时保持该值不变。
            decode(data_size, it);
          } catch (const ceph::buffer::error& err) {
            CLS_LOG(10, "ERROR: queue_list_entries: failed to decode data size: %s", err.what());
            // 缺少可靠长度就无法定位下一条，直接报告格式错误。
            return -EINVAL;
          }
        } else {
          // Copy unprocessed data to bl
          // 把不足十字节的前缀整体移入暂存区，下轮重新解析。
          bl_chunk.splice(index, size_to_process, &bl);
          // 保存起点但不标记前缀已完成。
          offset_populated = true;
          last_marker = entry.marker;
          CLS_LOG(10, "INFO: queue_list_entries: not enough data to read entry start and data size, breaking out!");
          break;
        }
        CLS_LOG(20, "INFO: queue_list_entries(): data size: %lu", data_size);
        // 长度字段占八字节，扣除后剩余量从负载起点计算。
        index += sizeof(uint64_t);
        size_to_process -= sizeof(uint64_t);
      }
      // Data
      // 拼接后的可用字节够长才生成完整负载。
      if (data_size <= size_to_process) {
        // 只复制本条所需字节，后续内容留给下一条。
        it.copy(data_size, entry.data);
        // 同步更新下标和剩余量，便于计算下一条的起点。
        index += entry.data.length();
        size_to_process -= entry.data.length();
      } else {
        // 负载尚未读全时暂存全部已有部分，不提前返回半条记录。
        it.copy(size_to_process, bl);
        // 下轮复用原起点和已解出的长度，暂存区不含前缀。
        offset_populated = true;
        entry_start_processed = true;
        // 即使后续块已回绕也保留原代次。
        last_marker = entry.marker;
        CLS_LOG(10, "INFO: queue_list_entries(): not enough data to read data, breaking out!");
        break;
      }
      // 在加入结果前比较起点字符串，使结束标记对应的记录被排除。
      if (!op.end_marker.empty() && entry.marker == op.end_marker) {
        // 将命中的标记留给外层，防止继续读取下一块。
        last_marker = entry.marker;
        break;
      }
      // 只有完整且未命中终点的记录才进入本页。
      op_ret.entries.emplace_back(entry);
      // Resetting some values
      // 下一条需要重新定位并解析自己的前缀。
      offset_populated = false;
      entry_start_processed = false;
      data_size = 0;
      entry_start = 0;
      // 按已返回记录数计限，清除上一条的跨块标记。
      num_ops++;
      last_marker.clear();
      // 先计数再比较，因此上限为零并不保证返回空页。
      if (num_ops == op.max) {
        CLS_LOG(10, "INFO: queue_list_entries(): num_ops is same as op.max, hence breaking out from inner loop!");
        break;
      }
    } while(index < bl_chunk.length());

    CLS_LOG(10, "INFO: num_ops: %lu and op.max is %lu, last_marker: %s and op.end_marker is %s\n",
            num_ops, op.max, last_marker.c_str(), op.end_marker.c_str());

    // 达到条数或命中终点就停止取块，残留记录的已保存起点也参与比较。
    if (num_ops == op.max || (!op.end_marker.empty() && op.end_marker == last_marker)) {
      // 同时给出两种限制时，即使先达到条数也优先采用非空终点。
      if (!op.end_marker.empty()) {
        // 将请求终点转回游标，这里没有检查解析返回值。
        next_marker.from_str(op.end_marker.c_str());
      } else {
        // 按条数分页时，已消费字节之后就是下一条的起点。
        next_marker = cls_queue_marker{(entry_start_offset + index), gen};
      }
      CLS_LOG(10, "INFO: queue_list_entries(): either num_ops is same as op.max or last_marker is same as op.end_marker, "
                  "hence breaking out from outer loop with next offset: %lu", next_marker.offset);
      break;
    }

    //Calculate new start_offset and contiguous data size
    // 按请求读取量推进对象位置，拼入的旧字节不重复计入。
    start_offset += size_to_read;
    contiguous_data_size -= size_to_read;
    // 当前连续段读尽后判断是否还有回绕后的数据。
    if (contiguous_data_size == 0) {
      // 高偏移段结束时只能切换一次，仍需保留跨界记录的解析状态。
      if (wrap_around) {
        // 跳过头区，从数据区起点一直读到队尾。
        start_offset = head.max_head_size;
        contiguous_data_size = head.tail.offset - head.max_head_size;
        // 进入低偏移段后，新记录使用下一代标记。
        gen += 1;
        wrap_around = false;
      } else {
        CLS_LOG(10, "INFO: queue_list_entries(): end of queue data is reached, hence breaking out from outer loop!");
        // 最后一段耗尽后直接采用持久化队尾作为续读位置。
        next_marker = head.tail;
        op_ret.is_truncated = false;
        break;
      }
    }
    
  // 只有条数尚未达到上限时才会再取一块。
  } while(num_ops < op.max);

  //Wrap around next offset if it has reached end of queue
  // 分页恰好停在逻辑末端时，把续读点转换为下一代的数据区起点。
  if (next_marker.offset == head.queue_size) {
    next_marker.offset = head.max_head_size;
    next_marker.gen += 1;
  }
  // 即便因条数限制退出，只要与队尾同代同偏移也没有下一页。
  if ((next_marker.offset == head.tail.offset) && (next_marker.gen == head.tail.gen)) {
    op_ret.is_truncated = false;
  }

  CLS_LOG(5, "INFO: queue_list_entries(): next offset: %s", next_marker.to_str().c_str());
  // 最终返回规范化的文本游标，读取过程不改动持久化队首。
  op_ret.next_marker = next_marker.to_str();

  return 0;
}

// 按当前队首与排他终点的相对位置清零一段或两段数据。
int queue_remove_entries(cls_method_context_t hctx, const cls_queue_remove_op& op, cls_queue_head& head)
{
  //Queue is empty
  // 空队列直接成功，不解析终点也不发出清零请求。
  if ((head.front.offset == head.tail.offset) && (head.front.gen == head.tail.gen)) {
    return 0;
  }

  cls_queue_marker end_marker;
  // 这里忽略解析返回值，后续只比较游标，未核实记录边界或是否越过队尾。
  end_marker.from_str(op.end_marker.c_str());

  CLS_LOG(5, "INFO: queue_remove_entries: op.end_marker = %s", end_marker.to_str().c_str());

  //Zero out the entries that have been removed, to reclaim storage space
  // 同一代且终点靠后时，只需清除队首到终点之前的连续区间。
  if (end_marker.offset > head.front.offset && end_marker.gen == head.front.gen) {
    // 按字节差计算长度，不包含终点所指记录。
    uint64_t len = end_marker.offset - head.front.offset;
    // 仅对非空区间发出清零子操作。
    if (len > 0) {
      // 在当前对象事务上下文中清除已消费的连续前缀。
      auto ret = cls_cxx_write_zero(hctx, head.front.offset, len);
      // 清零失败时直接返回，内存队首仍指向原位置。
      if (ret < 0) {
        CLS_LOG(5, "INFO: queue_remove_entries: Failed to zero out entries");
        CLS_LOG(10, "INFO: queue_remove_entries: Start offset = %s", head.front.to_str().c_str());
        return ret;
      }
    }
  // 终点在下一代且偏移不大于队首时跨末端删除，偏移相等代表整圈。
  } else if ((head.front.offset >= end_marker.offset) && (end_marker.gen == head.front.gen + 1)) { //start offset > end offset
    // 先计算旧代队首到逻辑末端的字节数。
    uint64_t len = head.queue_size - head.front.offset;
    // 旧代仍有字节才需要第一段清零。
    if (len > 0) {
      // 清除回绕前的高偏移段。
      auto ret = cls_cxx_write_zero(hctx, head.front.offset, len);
      // 第一段失败就停止，不再安排低偏移段清零。
      if (ret < 0) {
        CLS_LOG(5, "INFO: queue_remove_entries: Failed to zero out entries");
        CLS_LOG(10, "INFO: queue_remove_entries: Start offset = %s", head.front.to_str().c_str());
        return ret;
      }
    }
    // 从数据区起点计算第二段长度，此处依赖终点偏移不小于头区大小。
    len = end_marker.offset - head.max_head_size;
    // 终点正好位于数据区起点时跳过第二次清零。
    if (len > 0) {
      // 从头区之后开始清除新一代的已消费部分。
      auto ret = cls_cxx_write_zero(hctx, head.max_head_size, len);
      // 第二段出错也不推进队首，错误交由外层操作处理。
      if (ret < 0) {
        CLS_LOG(5, "INFO: queue_remove_entries: Failed to zero out entries");
        CLS_LOG(10, "INFO: queue_remove_entries: Start offset = %lu", head.max_head_size);
        return ret;
      }
    }
  // 终点就是当前队首时无需清零，重复确认该位置可成功。
  } else if ((head.front.offset == end_marker.offset) && (head.front.gen == end_marker.gen)) {
    //no-op
  } else {
    CLS_LOG(0, "INFO: queue_remove_entries: Invalid end marker: offset = %s, gen = %lu", end_marker.to_str().c_str(), end_marker.gen);
    // 其余代次与偏移组合不符合向前删除的方向。
    return -EINVAL;
  }

  // 所需清零操作均成功后才改变内存队首，队尾保持不变。
  head.front = end_marker;

  // Check if it is the end, then wrap around
  // 终点恰为逻辑末端时，统一转为下一代第一个数据字节。
  if (head.front.offset == head.queue_size) {
    head.front.offset = head.max_head_size;
    head.front.gen += 1;
  }

  CLS_LOG(20, "INFO: queue_remove_entries: front offset is: %s and tail offset is %s", head.front.to_str().c_str(), head.tail.to_str().c_str());

  // 新队首由上层连同可能变化的应用状态一起写回。
  return 0;
}
