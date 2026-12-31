// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include <errno.h>

#include "objclass/objclass.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/rgw_gc/cls_rgw_gc_types.h"
#include "cls/rgw_gc/cls_rgw_gc_ops.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_const.h"
#include "cls/queue/cls_queue_src.h"

// 列举上限和移除条数传零时都按这一批量处理。
#define GC_LIST_DEFAULT_MAX 128

using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::make_timespan;
using ceph::real_time;

// 声明对象类版本和加载名称，具体方法在文件末尾注册。
CLS_VER(1,0)
CLS_NAME(rgw_gc)

// 在当前分片对象上初始化环形队列和延期元数据。
static int cls_rgw_gc_queue_init(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  // 从本次类调用的输入起点读取初始化消息。
  auto in_iter = in->cbegin();

  cls_rgw_gc_queue_init_op op;
  try {
    // 先解出数据区容量和延期配额，再触及对象。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_rgw_gc_queue_init: failed to decode entry\n");
    // 请求格式不完整时拒绝初始化。
    return -EINVAL;
  }

  // 空映射和两个零计数随新队列头一起保存。
  cls_rgw_gc_urgent_data urgent_data;
  // 请求中的六十四位条数在这里写入三十二位配额字段。
  urgent_data.num_urgent_data_entries = op.num_deferred_entries;

  cls_queue_init_op init_op;

  CLS_LOG(10, "INFO: cls_rgw_gc_queue_init: queue size is %lu\n", op.size);

  // 通用队列会在数据区字节数之外另留头部空间。
  init_op.queue_size = op.size;
  // 不额外预留延期空间，更新时非空编码会超过这个零字节限制。
  init_op.max_urgent_data_size = 0;
  // 即使配额为零也写入可解码的初始元数据。
  encode(urgent_data, init_op.bl_urgent_data);

  // 通用初始化检查已有队列头，已初始化返回 -EEXIST，否则按检查结果建头或报错。
  return queue_init(hctx, init_op);
}

// 将一条待回收对象链连同服务端计算的到期时间追加到分片。
static int cls_rgw_gc_queue_enqueue(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  // 入队沿用 RGW 设置条目的请求结构。
  cls_rgw_gc_set_entry_op op;
  try {
    // 解出等待秒数、标签和待回收对象链。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rgw_gc_queue_enqueue: failed to decode entry\n");
    // 解码失败时尚未向队列写入数据。
    return -EINVAL;
  }

  // 覆盖请求中的时间，以执行方法的服务端时钟为准。
  op.info.time = ceph::real_clock::now();
  // 将相对等待秒数转换为该记录的绝对到期时刻。
  op.info.time += make_timespan(op.expiration_secs);

  //get head
  cls_queue_head head;
  // 从当前对象读取首尾游标，供底层判断剩余空间及是否回绕。
  int ret = queue_read_head(hctx, head);
  // 未取得有效队列头时不能确定写入位置。
  if (ret < 0) {
    return ret;
  }

  cls_queue_enqueue_op enqueue_op;
  bufferlist bl_data;
  // 队列载荷只编码更新后的对象信息，等待秒数已折算到时间字段。
  encode(op.info, bl_data);
  // 一条对象链作为一条记录交给支持批量写入的队列接口。
  enqueue_op.bl_data_vec.emplace_back(bl_data);

  CLS_LOG(20, "INFO: cls_rgw_gc_queue_enqueue: Data size is: %u \n", bl_data.length());

  // 在当前操作上下文中写入记录，通用队列同时推进内存中的尾游标。
  ret = queue_enqueue(hctx, enqueue_op, head);
  // 队满等错误原样返回，跳过队列头回写。
  if (ret < 0) {
    return ret;
  }

  //Write back head
  // 把新尾游标写入同一对象操作，方法返回值只反映本次写头结果。
  return queue_write_head(hctx, head);
}

// 从指定位置列举有效对象链，按需在首个未到期条目处停止。
static int cls_rgw_gc_queue_list_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_rgw_gc_list_op op;
  try {
    // 解出起始游标、返回上限和是否只取到期项。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_rgw_gc_queue_list_entries(): failed to decode input\n");
    // 请求无法解析时不生成分页结果。
    return -EINVAL;
  }

  cls_queue_head head;
  // 读取本次扫描共用的队列边界和延期元数据。
  auto ret = queue_read_head(hctx, head);
  // 读头失败时不能把分片当成空队列。
  if (ret < 0) {
    return ret;
  }

  cls_rgw_gc_urgent_data urgent_data;
  // 没有延期数据块时沿用空映射和零计数。
  if (head.bl_urgent_data.length() > 0) {
    auto iter_urgent_data = head.bl_urgent_data.cbegin();
    try {
      // 恢复头内映射及决定是否查询扩展属性的计数。
      decode(urgent_data, iter_urgent_data);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(5, "ERROR: cls_rgw_gc_queue_list_entries(): failed to decode urgent data\n");
      // 延期元数据损坏时拒绝返回可能已被屏蔽的条目。
      return -EINVAL;
    }
  }

  cls_queue_list_op list_op;
  // 零上限表示使用默认批量，仍会尝试读取记录。
  if (! op.max) {
    op.max = GC_LIST_DEFAULT_MAX;
  }
  
  // 首轮最多读取请求条数，过滤后再按缺口补读。
  list_op.max = op.max;
  // 空游标由通用队列解释为当前队首。
  list_op.start_marker = op.marker;

  // 各轮筛选结果累积在这里，结束时只编码一次。
  cls_rgw_gc_list_ret list_ret;
  // 只累计交付给调用方的条目，跳过的旧记录不占名额。
  uint32_t num_entries = 0; //Entries excluding the deferred ones
  // 每轮由底层分页结果决定是否还有物理记录。
  bool is_truncated = true;
  // 遇到未到期项要同时终止页内遍历和跨页补读。
  bool reached_unexpired = false;
  // 保留最后一次底层读取的续读位置。
  string next_marker;
  // 每轮从上轮结束位置读取一批物理条目。
  do {
    cls_queue_list_ret op_ret;
    // 通用队列负责校验游标并拼接跨回绕边界的记录。
    int ret = queue_list_entries(hctx, list_op, op_ret, head);
    // 读取失败直接返回，已筛出的部分结果不交付。
    if (ret < 0) {
      CLS_LOG(5, "ERROR: queue_list_entries(): returned error %d\n", ret);
      return ret;
    }
    // 先记录物理分页状态，遇到未到期项时还会覆盖该标志。
    is_truncated = op_ret.is_truncated;
    // 下一轮从本批物理记录之后开始，避免重扫被过滤的条目。
    next_marker = op_ret.next_marker;
  
    // 只有读到记录才进入筛选和补页计算。
    if (op_ret.entries.size()) {
      // 按队列顺序逐条判定，便于后台回收流程按返回条数移除队首。
      for (auto it : op_ret.entries) {
        cls_rgw_gc_obj_info info;
        try {
          // 从通用队列载荷还原标签、对象链和到期时间。
          decode(info, it.data);
        } catch (ceph::buffer::error& err) {
          CLS_LOG(5, "ERROR: cls_rgw_gc_queue_list_entries(): failed to decode gc info\n");
          // 损坏的条目不能跳过，否则按条数移除时会错位。
          return -EINVAL;
        }
        // 每条记录独立判断是否已在头内找到标签。
        bool found = false;
        //Check for info tag in urgent data map
        // 先查头内的标签映射，命中后不再查扩展属性。
        auto iter = urgent_data.urgent_data_map.find(info.tag);
        if (iter != urgent_data.urgent_data_map.end()) {
          found = true;
          // 仅严格更晚的延期时间会屏蔽旧记录，相等仍可参与到期判断。
          if (iter->second > info.time) {
            CLS_LOG(10, "INFO: cls_rgw_gc_queue_list_entries(): tag found in urgent data: %s\n", info.tag.c_str());
            continue;
          }
        }
        //Search in xattrs
        // 头内未命中且溢出计数非零时才承担额外读取开销。
        if (! found && urgent_data.num_xattr_urgent_entries > 0) {
          bufferlist bl_xattrs;
          // 扩展属性保存整个溢出映射，查询单个标签也要读出整块。
          int ret = cls_cxx_getxattr(hctx, "cls_queue_urgent_data", &bl_xattrs);
          // 对象或属性缺失按未命中处理，其他错误终止列举。
          if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
            CLS_LOG(0, "ERROR: %s(): cls_cxx_getxattrs() returned %d", __func__, ret);
            return ret;
          }
          // 只有读到属性内容才尝试解析映射。
          if (ret != -ENOENT && ret != -ENODATA) {
            std::unordered_map<string,ceph::real_time> xattr_urgent_data_map;
            auto iter = bl_xattrs.cbegin();
            try {
              // 从属性中恢复各标签对应的延期时刻。
              decode(xattr_urgent_data_map, iter);
            } catch (ceph::buffer::error& err) {
              CLS_LOG(1, "ERROR: cls_rgw_gc_queue_list_entries(): failed to decode xattrs urgent data map\n");
              // 无法可靠判断延期状态时拒绝本页结果。
              return -EINVAL;
            } //end - catch
            // 按当前记录的标签查找溢出项。
            auto xattr_iter = xattr_urgent_data_map.find(info.tag);
            if (xattr_iter != xattr_urgent_data_map.end()) {
              // 与头内筛选使用同一严格比较，旧记录不计入返回条数。
              if (xattr_iter->second > info.time) {
                CLS_LOG(1, "INFO: cls_rgw_gc_queue_list_entries(): tag found in xattrs urgent data map: %s\n", info.tag.c_str());
                continue;
              }
            }
          } // end - ret != ENOENT && ENODATA
        } // end - if not found
        // 仅列到期项时，时间等于当前时刻的记录仍可返回。
        if (op.expired_only && info.time > ceph::real_clock::now()) {
          // Stop here: cls_rgw_gc_queue_remove_entries() removes entries from
          // the head by count, so the result must be a contiguous prefix of
          // the queue. Skipping an unexpired entry would get it removed
          // without its objects being deleted.
          // 记住停止原因，避免外层循环越过该条继续补页。
          reached_unexpired = true;
          break;
        }
        // 通过两层延期筛选和到期检查后才交付整条对象链。
        list_ret.entries.emplace_back(info);
        // 后续补读按有效记录数计算，和链中对象个数无关。
        num_entries++;
      }
      // 首个未到期项划定本轮可消费的队首范围。
      if (reached_unexpired) {
        // 即使后面还有物理记录，也不向调用方提供跨过该项的续读机会。
        is_truncated = false;
        break;
      }
      CLS_LOG(10, "INFO: cls_rgw_gc_queue_list_entries(): num_entries: %u and op.max: %u\n", num_entries, op.max);
      // 过滤旧记录后可能还有名额，只有底层截断时才会再次读取。
      if (num_entries < op.max) {
        // 下一批最多读取尚缺的有效条数。
        list_op.max = (op.max - num_entries);
        // 沿用物理游标，整页都被过滤时也能向后推进。
        list_op.start_marker = op_ret.next_marker;
        // 清理输出缓冲区不影响局部结果中已收集的条目。
        out->clear();
      } else {
        //We've reached the max number of entries needed
        // 名额已满，保留底层返回的截断状态。
        break;
      }
    } else {
      //We dont have data to process
      // 空批次没有可处理的条目，结束扫描。
      break;
    }
  } while(is_truncated);

  // 返回的是本轮能否续读，遇到未到期项也会报告结束。
  list_ret.truncated = is_truncated;
  // 仅截断时携带下一页起点，其他情况保留空串。
  if (list_ret.truncated) {
    list_ret.next_marker = next_marker;
  }
  // 清空输出后写入单个完整响应。
  out->clear();
  // 客户端按同一格式解出列表、游标和截断标志。
  encode(list_ret, *out);
  return 0;
}

// 从当前队首重新扫描，把调用方给出的有效条数换算成清零区间。
static int cls_rgw_gc_queue_remove_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_rgw_gc_queue_remove_entries_op op;
  try {
    // 请求只携带条数，不携带此前列举的游标或标签。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_rgw_gc_queue_remove_entries(): failed to decode input\n");
    // 数量无法解码时拒绝推进队首。
    return -EINVAL;
  }

  cls_queue_head head;
  // 获取本次移除实际使用的队首及延期索引。
  auto ret = queue_read_head(hctx, head);
  // 读头失败时无法确定清零范围。
  if (ret < 0) {
    return ret;
  }

  cls_rgw_gc_urgent_data urgent_data;
  // 没有延期数据块时按空索引扫描。
  if (head.bl_urgent_data.length() > 0) {
    auto iter_urgent_data = head.bl_urgent_data.cbegin();
    try {
      // 恢复列举时使用的两处延期记录计数及头内映射。
      decode(urgent_data, iter_urgent_data);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(5, "ERROR: cls_rgw_gc_queue_remove_entries(): failed to decode urgent data\n");
      // 无法判别哪些记录应跳过时终止移除。
      return -EINVAL;
    }
  }

  // List entries and calculate total number of entries (including invalid entries)
  // 零值会移除默认批量，调用方不能用它表示空操作。
  if (! op.num_entries) {
    op.num_entries = GC_LIST_DEFAULT_MAX;
  }
  // 首轮起始游标为空，通用队列从当前队首读取。
  cls_queue_list_op list_op;
  // 多取一条有效记录，用它的起点标出首个保留字节。
  list_op.max = op.num_entries + 1; // +1 to get the offset of last + 1 entry
  // 底层仍有记录时才继续补足预读数量。
  bool is_truncated = true;
  // 前者累计扫描过的物理条数，后者只累计未被延期屏蔽的条数。
  uint32_t total_num_entries = 0, num_entries = 0;
  // 尚未找到边界时保持空串，避免误发清零请求。
  string end_marker;
  // 跨批保留有效计数，每批重新计算物理下标。
  do {
    cls_queue_list_ret op_ret;
    // 读取下一段候选记录，同时取得各条目的起始位置。
    int ret = queue_list_entries(hctx, list_op, op_ret, head);
    // 扫描失败时不使用尚未确定的边界。
    if (ret < 0) {
      CLS_LOG(5, "ERROR: queue_list_entries(): returned error %d\n", ret);
      return ret;
    }

    // 保存本批之后是否还有可扫描的物理记录。
    is_truncated = op_ret.is_truncated;
    // 本批下标按物理记录递增，包括被延期屏蔽的条目。
    unsigned int index = 0;
    // If data is not empty
    // 非空批次才能从条目或页尾选取移除边界。
    if (op_ret.entries.size()) {
      // 逐条复现延期筛选，这里不再检查到期时间。
      for (auto it : op_ret.entries) {
        cls_rgw_gc_obj_info info;
        try {
          // 解出标签和原到期时间以匹配延期记录。
          decode(info, it.data);
        } catch (ceph::buffer::error& err) {
          CLS_LOG(5, "ERROR: cls_rgw_gc_queue_remove_entries(): failed to decode gc info\n");
          // 无法解码时不把损坏条目计作已完成的回收任务。
          return -EINVAL;
        }
        CLS_LOG(20, "INFO: cls_rgw_gc_queue_remove_entries(): entry: %s\n", info.tag.c_str());
        // 扫描总数包含用于定位边界的额外记录。
        total_num_entries++;
        // 在可能跳过旧记录之前计数，确保能定位本批最后一项。
        index++;
        // 头内命中与是否跳过是两个独立判断。
        bool found = false;
        //Search for tag in urgent data map
        // 优先按标签查找头内延期记录。
        auto iter = urgent_data.urgent_data_map.find(info.tag);
        if (iter != urgent_data.urgent_data_map.end()) {
          found = true;
          // 旧记录占用物理空间，但不消耗调用方指定的有效条数。
          if (iter->second > info.time) {
            CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): tag found in urgent data: %s\n", info.tag.c_str());
            continue;
          // 时间相等时执行索引清理，额外预读的边界记录也会经过这里。
          } else if (iter->second == info.time) {
            CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): erasing tag from urgent data: %s\n", info.tag.c_str());
            // 从待回写的头内映射移除匹配标签。
            urgent_data.urgent_data_map.erase(info.tag); //erase entry from map, as it will be removed later from queue
            // 同步扣减头内用量，释放一个延期名额。
            urgent_data.num_head_urgent_entries -= 1;
          }
        }//end-if map end
        // 只有头内未命中且记有溢出项时才查询扩展属性。
        if (! found && urgent_data.num_xattr_urgent_entries > 0) {
          //Search in xattrs
          bufferlist bl_xattrs;
          // 重新读取对象上的延期映射，供当前标签比较。
          int ret = cls_cxx_getxattr(hctx, "cls_queue_urgent_data", &bl_xattrs);
          // 对象或属性缺失时继续，其他读取错误阻止移除。
          if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
            CLS_LOG(0, "ERROR: %s(): cls_cxx_getxattrs() returned %d", __func__, ret);
            return ret;
          }
          // 属性存在时才能按溢出记录的格式解码。
          if (ret != -ENOENT && ret != -ENODATA) {
            std::unordered_map<string,ceph::real_time> xattr_urgent_data_map;
            auto iter = bl_xattrs.cbegin();
            try {
              // 这里恢复的是本次查询的局部映射。
              decode(xattr_urgent_data_map, iter);
            } catch (ceph::buffer::error& err) {
              CLS_LOG(5, "ERROR: cls_rgw_gc_queue_remove_entries(): failed to decode xattrs urgent data map\n");
              // 解析失败时返回参数错误，不继续推进清理边界。
              return -EINVAL;
            } //end - catch
            // 用当前标签定位可能覆盖原到期时间的记录。
            auto xattr_iter = xattr_urgent_data_map.find(info.tag);
            if (xattr_iter != xattr_urgent_data_map.end()) {
              // 命中更晚的时间时只推进物理下标，保留延期计数。
              if (xattr_iter->second > info.time) {
                CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): tag found in xattrs urgent data map: %s\n", info.tag.c_str());
                continue;
              // 时间相等才进入清理分支，较早的映射不会被擦除。
              } else if (xattr_iter->second == info.time) {
                CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): erasing tag from xattrs urgent data: %s\n", info.tag.c_str());
                // 此处只擦除局部副本，本方法没有将映射写回扩展属性。
                xattr_urgent_data_map.erase(info.tag); //erase entry from map, as it will be removed later
                // 队列头中的溢出计数仍会扣减，后续查询以该计数为门槛。
                urgent_data.num_xattr_urgent_entries -= 1;
              }
            }
          } // end - ret != ENOENT && ENODATA
        }// search in xattrs
        // 未被屏蔽的记录计入目标数量，也包括预读的第一条保留记录。
        num_entries++;
      }//end-for

      // 尚未找到额外的有效记录时，区分到达队尾和需要补读两种情况。
      if (num_entries < (op.num_entries + 1)) {
        // 物理队列已经读完时，移除区间可以延伸到队尾。
        if (! op_ret.is_truncated) {
          // 用尾游标作排他终点，覆盖末尾被跳过的旧记录。
          end_marker = op_ret.next_marker;
          CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): not truncated and end offset is %s\n", end_marker.c_str());
          break;
        } else {
          // 补读量仍包含用于定位边界的那一条。
          list_op.max = ((op.num_entries + 1) - num_entries);
          // 从上一批之后继续，已计数的记录不再参与扫描。
          list_op.start_marker = op_ret.next_marker;
          // 移除不返回列表，清空输出不会丢失累计计数。
          out->clear();
        }
      } else {
        // 用本批最后一条的起始游标作排他终点，保留该条数据。
        end_marker = op_ret.entries[index - 1].marker;
        CLS_LOG(1, "INFO: cls_rgw_gc_queue_remove_entries(): index is %u and end_offset is: %s\n", index, end_marker.c_str());
        break;
      }
    } //end-if
    else {
      // 空批次没有新的移除边界。
      break;
    }
  } while(is_truncated);

  CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): Total number of entries to remove: %d\n", total_num_entries);
  CLS_LOG(10, "INFO: cls_rgw_gc_queue_remove_entries(): End offset is %s\n", end_marker.c_str());

  // 未取得终点时跳过清零，仍会执行下方的头部回写。
  if (! end_marker.empty()) {
    cls_queue_remove_op rem_op;
    // 将扫描所得游标交给通用队列，后者按字节范围处理。
    rem_op.end_marker = end_marker;
    // 在当前对象操作中清零队首到终点之前的数据并推进内存队首。
    int ret = queue_remove_entries(hctx, rem_op, head);
    // 清零失败直接返回，跳过后续写头。
    if (ret < 0) {
      CLS_LOG(5, "ERROR: queue_remove_entries(): returned error %d\n", ret);
      return ret;
    }
  }

  //Update urgent data map
  // 先清除旧编码，避免把新映射追加到旧数据之后。
  head.bl_urgent_data.clear();
  // 重新封装头内标签和两处计数，不含扩展属性映射本身。
  encode(urgent_data, head.bl_urgent_data);
  CLS_LOG(5, "INFO: cls_rgw_gc_queue_remove_entries(): Urgent data size is %u\n", head.bl_urgent_data.length());

  // 将队首位置和延期记账一并写回，向调用方传递写头结果。
  return queue_write_head(hctx, head);
}

// 按标签更新延期索引，本方法不会把对象链重新追加到队尾。
static int cls_rgw_gc_queue_update_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  int ret = 0;
  auto in_iter = in->cbegin();

  cls_rgw_gc_queue_defer_entry_op op;
  try {
    // 从延期请求中取出相对秒数和对象信息。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_rgw_gc_queue_update_entry(): failed to decode input\n");
    // 输入格式错误时尚未改动任何延期记录。
    return -EINVAL;
  }

  // 使用当前服务端时间覆盖请求带来的旧时刻。
  op.info.time = ceph::real_clock::now();
  // 加上等待秒数，得到要写入索引的绝对时间。
  op.info.time += make_timespan(op.expiration_secs);

  // Read head
  cls_queue_head head;
  // 读取头内索引、配额和决定是否溢出的字节限制。
  ret = queue_read_head(hctx, head);
  // 读头失败时无法选择延期记录的存放位置。
  if (ret < 0) {
    return ret;
  }

  // 更新路径要求头内已有可解码的延期数据块。
  auto bl_iter = head.bl_urgent_data.cbegin();
  cls_rgw_gc_urgent_data urgent_data;
  try {
    // 一次恢复标签映射和两处用量。
    decode(urgent_data, bl_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_rgw_gc_queue_update_entry(): failed to decode urgent data\n");
    // 空块或损坏的数据不会在这里重建为空索引。
    return -EINVAL;
  }

  //has_urgent_data signifies whether urgent data in queue has changed
  // 前一标志控制是否重编码头内数据，后一标志控制是否新增标签。
  bool has_urgent_data = false, tag_found = false;
  //search in unordered map in head
  // 先检查头内是否已有该标签，避免重复占用名额。
  auto it = urgent_data.urgent_data_map.find(op.info.tag);
  // 命中已有记录时直接替换时刻，不比较新旧时间大小。
  if (it != urgent_data.urgent_data_map.end()) {
    it->second = op.info.time;
    // 标记已命中，跳过新标签的空间试算。
    tag_found = true;
    // 头内时间已变，返回前需要重新编码。
    has_urgent_data = true;
  } else { //search in xattrs
    bufferlist bl_xattrs;
    // 头内未命中就查询扩展属性，此处不以溢出计数为前提。
    int ret = cls_cxx_getxattr(hctx, "cls_queue_urgent_data", &bl_xattrs);
    // 缺少对象或属性可继续尝试新增，其他错误直接返回。
    if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
      CLS_LOG(0, "ERROR: %s(): cls_cxx_getxattrs() returned %d", __func__, ret);
      return ret;
    }
    // 读到已有属性时先检查是否只需更新时间。
    if (ret != -ENOENT && ret != -ENODATA) {
      std::unordered_map<string,ceph::real_time> xattr_urgent_data_map;
      auto iter = bl_xattrs.cbegin();
      try {
        // 恢复整个映射，以便写回时保留其他标签。
        decode(xattr_urgent_data_map, iter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: cls_rgw_gc_queue_update_entry(): failed to decode xattrs urgent data map\n");
        // 解码失败时不能以空映射覆盖已有数据。
        return -EINVAL;
      } //end - catch
      // 在溢出映射中查找同一标签。
      auto xattr_iter = xattr_urgent_data_map.find(op.info.tag);
      // 命中时复用已有名额，头内计数不变。
      if (xattr_iter != xattr_urgent_data_map.end()) {
        // 按本次请求计算的时刻覆盖旧值。
        xattr_iter->second = op.info.time;
        // 阻止后续把相同标签再插入头内。
        tag_found = true;
        //write the updated map back
        bufferlist bl_map;
        // 扩展属性按整张映射重新编码。
        encode(xattr_urgent_data_map, bl_map);
        // 在本次对象操作中设置属性，此时尚未完成后续配额检查。
        ret = cls_cxx_setxattr(hctx, "cls_queue_urgent_data", &bl_map);
        CLS_LOG(20, "%s(): setting attr: %s", __func__, "cls_queue_urgent_data");
        // 属性更新出错就把底层错误交还调用方。
        if (ret < 0) {
          CLS_LOG(0, "ERROR: %s(): cls_cxx_setxattr (attr=%s) returned %d", __func__, "cls_queue_urgent_data", ret);
          return ret;
        }
      }
    }// end ret != ENOENT ...
  }

  // 两处都没有该标签时才增加延期用量。
  if (! tag_found) {
    //try inserting in queue head
    // 先试插到头内映射，以实际编码长度判断能否容纳。
    urgent_data.urgent_data_map.insert({op.info.tag, op.info.time});
    // 试算时将新标签计入头内用量。
    urgent_data.num_head_urgent_entries += 1;
    // 若无需溢出，结束时要保存新增的头内记录。
    has_urgent_data = true;

    bufferlist bl_urgent_data;
    // 将映射和计数一起编码，字节限制针对整个数据块。
    encode(urgent_data, bl_urgent_data);
    //insert as xattrs
    // 本类初始化时限制为零，非空数据块会走扩展属性分支。
    if (bl_urgent_data.length() > head.max_urgent_data_size) {
      //remove inserted entry from urgent data
      // 撤销试插，避免同一标签同时计入两处。
      urgent_data.urgent_data_map.erase(op.info.tag);
      // 恢复试插前的头内条数。
      urgent_data.num_head_urgent_entries -= 1;
      // 头内映射已恢复，溢出计数变化后再标记需要重编码。
      has_urgent_data = false;

      bufferlist bl_xattrs;
      // 前一次查询的局部映射已离开作用域，这里重新读取已有属性。
      int ret = cls_cxx_getxattr(hctx, "cls_queue_urgent_data", &bl_xattrs);
      // 除对象或属性不存在外，读取失败不能按空表继续。
      if (ret < 0 && (ret != -ENOENT && ret != -ENODATA)) {
        CLS_LOG(0, "ERROR: %s(): cls_cxx_getxattrs() returned %d", __func__, ret);
        return ret;
      }
      // 缺少属性时从空映射开始构造第一个溢出项。
      std::unordered_map<string,ceph::real_time> xattr_urgent_data_map;
      // 属性存在时需保留已登记的其他标签。
      if (ret != -ENOENT && ret != -ENODATA) {
        auto iter = bl_xattrs.cbegin();
        try {
          // 合并新记录前先还原完整溢出映射。
          decode(xattr_urgent_data_map, iter);
        } catch (ceph::buffer::error& err) {
          CLS_LOG(1, "ERROR: cls_rgw_gc_queue_remove_entries(): failed to decode xattrs urgent data map\n");
          // 原映射损坏时停止，避免覆盖无法解释的内容。
          return -EINVAL;
        } //end - catch
      }
      // 添加标签及其新的绝对延期时间。
      xattr_urgent_data_map.insert({op.info.tag, op.info.time});
      // 新增溢出记录也要计入头部保存的总用量。
      urgent_data.num_xattr_urgent_entries += 1;
      // 即使映射放在属性中，计数变化仍要求重编码头内数据。
      has_urgent_data = true;
      bufferlist bl_map;
      // 将合并后的映射封装为单个属性值。
      encode(xattr_urgent_data_map, bl_map);
      // 属性写入与后续写头共用当前对象操作上下文。
      ret = cls_cxx_setxattr(hctx, "cls_queue_urgent_data", &bl_map);
      CLS_LOG(20, "%s(): setting attr: %s", __func__, "cls_queue_urgent_data");
      // 设置属性失败时不再写入更新后的头部计数。
      if (ret < 0) {
        CLS_LOG(0, "ERROR: %s(): cls_cxx_setxattr (attr=%s) returned %d", __func__, "cls_queue_urgent_data", ret);
        return ret;
      }
    }
  }

  // 两处条数合计允许等于配额，超过才拒绝本次更新。
  if ((urgent_data.num_head_urgent_entries + urgent_data.num_xattr_urgent_entries) > urgent_data.num_urgent_data_entries) {
    CLS_LOG(20, "Total num entries %u", urgent_data.num_urgent_data_entries);
    CLS_LOG(20, "Num xattr entries %u", urgent_data.num_xattr_urgent_entries);
    CLS_LOG(20, "Num head entries %u", urgent_data.num_head_urgent_entries);
    CLS_LOG(0, "ERROR: Number of urgent data entries exceeded that requested by user, returning no space!");
    // 零配额下首个新标签就会触发空间不足，方法不会继续写头。
    return -ENOSPC;
  }

  std::string first_chain = "<empty-chain>";
  if (! op.info.chain.objs.empty()) {
    first_chain = op.info.chain.objs.cbegin()->key.name;
  }
  CLS_LOG(0,
	  "INFO: refrained from enqueueing GC entry during GC defer"
	  " tag=%s, first_chain=%s\n",
	  op.info.tag.c_str(), first_chain.c_str());

  // 只替换已有属性中的时间时，头内映射和计数均未变。
  if (has_urgent_data) {
    // 需要更新头内数据时先丢弃旧编码。
    head.bl_urgent_data.clear();
    // 把新的头内映射和用量封装到队列头。
    encode(urgent_data, head.bl_urgent_data);
  }

  // 即便只改了属性也会调用写头，最终状态取决于这次调用。
  return queue_write_head(hctx, head);
}

// 对象类加载时将客户端使用的方法描述符绑定到服务端实现。
CLS_INIT(rgw_gc)
{
  CLS_LOG(0, "Loaded rgw gc class!");

  // 类句柄确定下列五个方法所属的注册表。
  cls_handle_t h_class;
  // 各注册调用分别接收对应方法的句柄。
  cls_method_handle_t h_rgw_gc_queue_init;
  cls_method_handle_t h_rgw_gc_queue_enqueue;
  cls_method_handle_t h_rgw_gc_queue_list_entries;
  cls_method_handle_t h_rgw_gc_queue_remove_entries;
  cls_method_handle_t h_rgw_gc_queue_update_entry;

  using namespace cls::rgw_gc;
  // 按客户端共用的类名向对象类框架注册。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述符取得名称和读写权限。
  ClassRegistrar<ClassId> cls(h_class);

  // 初始化入口检查并建立队列头。
  cls.register_cxx_method(method::init,           cls_rgw_gc_queue_init,           &h_rgw_gc_queue_init);
  // 入队入口在当前对象操作内追加数据并更新尾游标。
  cls.register_cxx_method(method::enqueue,        cls_rgw_gc_queue_enqueue,        &h_rgw_gc_queue_enqueue);
  // 只读入口将筛选后的页面编码到输出缓冲区。
  cls.register_cxx_method(method::list_entries,   cls_rgw_gc_queue_list_entries,   &h_rgw_gc_queue_list_entries);
  // 移除入口按有效条数重新定位队首。
  cls.register_cxx_method(method::remove_entries, cls_rgw_gc_queue_remove_entries, &h_rgw_gc_queue_remove_entries);
  // 客户端延期调用在这里绑定到更新索引的方法。
  cls.register_cxx_method(method::update_entry,   cls_rgw_gc_queue_update_entry,   &h_rgw_gc_queue_update_entry);

  return;
}

