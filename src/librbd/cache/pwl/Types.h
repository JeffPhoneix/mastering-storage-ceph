// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_TYPES_H
#define CEPH_LIBRBD_CACHE_PWL_TYPES_H

#include "acconfig.h"

#include <vector>
#include "librbd/BlockGuard.h"
#include "librbd/io/Types.h"
#include "include/utime.h"

namespace ceph {
class Formatter;
}

class Context;

enum {
  l_librbd_pwl_first = 26500,

  // All read requests
  l_librbd_pwl_rd_req,           // read requests
  l_librbd_pwl_rd_bytes,         // bytes read
  l_librbd_pwl_rd_latency,       // average req completion latency

  // Read requests completed from PWL (no misses)
  l_librbd_pwl_rd_hit_req,       // read requests
  l_librbd_pwl_rd_hit_bytes,     // bytes read
  l_librbd_pwl_rd_hit_latency,   // average req completion latency

  // Reed requests with hit and miss extents
  l_librbd_pwl_rd_part_hit_req,  // read ops

  // Per SyncPoint's LogEntry number and write bytes distribution
  l_librbd_pwl_syncpoint_hist,

  // All write requests
  l_librbd_pwl_wr_req,             // write requests
  l_librbd_pwl_wr_bytes,           // bytes written
  l_librbd_pwl_wr_req_def,         // write requests deferred for resources
  l_librbd_pwl_wr_req_overlap,     // write requests detained for overlap
  l_librbd_pwl_wr_req_queued,      // write requests queued for prior barrier

  // Write log operations (1 .. n per request that appends to the log)
  l_librbd_pwl_log_ops,            // log append ops
  l_librbd_pwl_log_op_bytes,       // average bytes written per log op

  /*

   Req and op average latencies to the beginning of and over various phases:

   +------------------------------+------+-------------------------------+
   | Phase                        | Name | Description                   |
   +------------------------------+------+-------------------------------+
   | Arrive at PWL                | arr  |Arrives as a request           |
   +------------------------------+------+-------------------------------+
   | Allocate resources           | all  |time spent in block guard for  |
   |                              |      |overlap sequencing occurs      |
   |                              |      |before this point              |
   +------------------------------+------+-------------------------------+
   | Dispatch                     | dis  |Op lifetime begins here. time  |
   |                              |      |spent in allocation waiting for|
   |                              |      |resources occurs before this   |
   |                              |      |point                          |
   +------------------------------+------+-------------------------------+
   | Payload buffer persist       | buf  |time spent queued for the      |
   |                              |      |persist occurs before here     |
   +------------------------------+------+-------------------------------+
   | Payload buffer persist       | bufc |bufc - buf is just the persist |
   |complete                      |      |time                           |
   +------------------------------+------+-------------------------------+
   | Log append                   | app  |time spent queued for append   |
   |                              |      |occurs before here             |
   +------------------------------+------+-------------------------------+
   | Append complete              | appc |appc - app is just the time    |
   |                              |      |spent in the append operation  |
   +------------------------------+------+-------------------------------+
   | Complete                     | cmp  |write persisted and globally   |
   |                              |      |visible                        |
   +------------------------------+------+-------------------------------+

  */

  /* Request times */
  l_librbd_pwl_req_arr_to_all_t,   // arrival to allocation elapsed time - same as time deferred in block guard
  l_librbd_pwl_req_arr_to_dis_t,   // arrival to dispatch elapsed time
  l_librbd_pwl_req_all_to_dis_t,   // Time spent allocating or waiting to allocate resources
  l_librbd_pwl_wr_latency,         // average req (persist) completion latency
  l_librbd_pwl_wr_latency_hist,    // Histogram of write req (persist) completion latency vs. bytes written
  l_librbd_pwl_wr_caller_latency,  // average req completion (to caller) latency

  /* Request times for requests that never waited for space*/
  l_librbd_pwl_nowait_req_arr_to_all_t,   // arrival to allocation elapsed time - same as time deferred in block guard
  l_librbd_pwl_nowait_req_arr_to_dis_t,   // arrival to dispatch elapsed time
  l_librbd_pwl_nowait_req_all_to_dis_t,   // Time spent allocating or waiting to allocate resources
  l_librbd_pwl_nowait_wr_latency,         // average req (persist) completion latency
  l_librbd_pwl_nowait_wr_latency_hist,    // Histogram of write req (persist) completion latency vs. bytes written
  l_librbd_pwl_nowait_wr_caller_latency,  // average req completion (to caller) latency

  /* Log operation times */
  l_librbd_pwl_log_op_dis_to_buf_t, // dispatch to buffer persist elapsed time
  l_librbd_pwl_log_op_dis_to_app_t, // dispatch to log append elapsed time
  l_librbd_pwl_log_op_dis_to_cmp_t, // dispatch to persist completion elapsed time
  l_librbd_pwl_log_op_dis_to_cmp_t_hist, // Histogram of dispatch to persist completion elapsed time

  l_librbd_pwl_log_op_buf_to_app_t, // data buf persist + append wait time
  l_librbd_pwl_log_op_buf_to_bufc_t,// data buf persist elapsed time
  l_librbd_pwl_log_op_buf_to_bufc_t_hist,// data buf persist time vs bytes histogram
  l_librbd_pwl_log_op_app_to_cmp_t, // log entry append + completion wait time
  l_librbd_pwl_log_op_app_to_appc_t, // log entry append elapsed time
  l_librbd_pwl_log_op_app_to_appc_t_hist, // log entry append time (vs. op bytes) histogram

  l_librbd_pwl_discard,
  l_librbd_pwl_discard_bytes,
  l_librbd_pwl_discard_latency,

  l_librbd_pwl_aio_flush,
  l_librbd_pwl_aio_flush_def,
  l_librbd_pwl_aio_flush_latency,
  l_librbd_pwl_ws,
  l_librbd_pwl_ws_bytes, // Bytes modified by write same, probably much larger than WS payload bytes
  l_librbd_pwl_ws_latency,

  l_librbd_pwl_cmp,
  l_librbd_pwl_cmp_bytes,
  l_librbd_pwl_cmp_latency,
  l_librbd_pwl_cmp_fails,

  l_librbd_pwl_internal_flush,
  l_librbd_pwl_writeback_latency,
  l_librbd_pwl_invalidate_cache,
  l_librbd_pwl_invalidate_discard_cache,

  l_librbd_pwl_last,
};

// 类型和状态共用一个标志字节，修改单个位时需保留其余信息。
enum {
  // 有效位区分占用记录与空闲位置。
  WRITE_LOG_CACHE_ENTRY_VALID = 1U << 0,      /* if 0, this entry is free */
  // 同步点只标识代边界，不携带写数据。
  WRITE_LOG_CACHE_ENTRY_SYNC_POINT = 1U << 1, /* No data. No write sequence number.
                                                 Marks sync point for this sync gen number */
  // 置位才允许按单条序号判断回写顺序。
  WRITE_LOG_CACHE_ENTRY_SEQUENCED = 1U << 2,  /* write sequence number is valid */
  // 表示记录带有载荷，与镜像修改长度分开判断。
  WRITE_LOG_CACHE_ENTRY_HAS_DATA = 1U << 3,   /* entry has data (else ignore) */
  // 丢弃范围在读命中时生成零数据。
  WRITE_LOG_CACHE_ENTRY_DISCARD = 1U << 4,    /* has_data will be 0 if this is a discard */
  // 重复写按模式长度存储，按逻辑长度覆盖镜像。
  WRITE_LOG_CACHE_ENTRY_WRITESAME = 1U << 5,  /* ws_datalen indicates length of data at write_bytes */
};

namespace librbd {
namespace cache {
namespace pwl {

class ImageExtentBuf;

// 回写调度检查当前在途条数，单轮挑选也受此值限制。
const int IN_FLIGHT_FLUSH_WRITE_LIMIT = 64;
// 按已在途的镜像字节判断能否继续派发，加入新条目后可能超过此值。
const int IN_FLIGHT_FLUSH_BYTES_LIMIT = (1 * 1024 * 1024);

/* Limit work between sync points */
// 写请求入组前检查已有条数，整笔多段写可以跨过阈值。
const uint64_t MAX_WRITES_PER_SYNC_POINT = 256;
// 当前代累计修改量超过八兆字节后，下一次写入检查会换代。
const uint64_t MAX_BYTES_PER_SYNC_POINT = (1024 * 1024 * 8);

// 固态盘数据按四千零九十六字节向上取整分配。
const uint32_t MIN_WRITE_ALLOC_SSD_SIZE = 4096;
const uint32_t LOG_STATS_INTERVAL_SECONDS = 5;

/**** Write log entries ****/
// 关闭、失效或空间压力较高时传给回收器的较大批量。
const unsigned long int MAX_ALLOC_PER_TRANSACTION = 8;
// 常规回收每轮采用较小批量。
const unsigned long int MAX_FREE_PER_TRANSACTION = 1;

// 日志池默认容量为一吉字节。
const uint64_t DEFAULT_POOL_SIZE = 1u<<30;
// 初始化时先将配置容量提升至该下限。
const uint64_t MIN_POOL_SIZE = DEFAULT_POOL_SIZE;
// 池容量再按一兆字节边界向下对齐。
const uint64_t POOL_SIZE_ALIGN = 1 << 20;
// 固态盘根记录使用的布局版本。
const uint8_t SSD_LAYOUT_VERSION = 1;
// 已分配量超过容量上限的这一比例时扩大回收批量。
const double AGGRESSIVE_RETIRE_HIGH_WATER = 0.75;
// 超过此占用比例即可主动尝试回收。
const double RETIRE_HIGH_WATER = 0.50;
// 一个控制块容纳的条目数也用于判断是否启动追加。
const uint64_t CONTROL_BLOCK_MAX_LOG_ENTRIES = 32;
// 累计载荷达到该字节阈值时结束当前追加分组。
const uint64_t SPAN_MAX_DATA_LEN = (16 * 1024 * 1024);

/* offset of ring on SSD */
// 环形日志从设备的这个字节位置起算，回绕时跳过头部。
const uint64_t DATA_RING_BUFFER_OFFSET = 8192;

/* Defer a set of Contexts until destruct/exit. Used for deferring
 * work on a given thread until a required lock is dropped. */
// 由调用者安排作用域，让可能重入缓存的回调在解锁后执行。
class DeferredContexts {
private:
  // 暂存待完成的上下文，析构时统一消费。
  std::vector<Context*> contexts;
public:
  // 退出作用域时用成功状态触发已登记的工作。
  ~DeferredContexts();
  // 交出回调的完成责任，此时不执行回调。
  void add(Context* ctx);
};

// 追加和恢复共用的记录元数据，固态盘编码还保存载荷的设备字节偏移。
struct WriteLogCacheEntry {
  // 同代写与同步点共享代号，恢复时据此重建关联。
  uint64_t sync_gen_number = 0;
  // 单条写的顺序号，零保留给未逐条编号的记录。
  uint64_t write_sequence_number = 0;
  // 目标镜像内的字节偏移，与日志设备位置无关。
  uint64_t image_offset_bytes;
  // 镜像上受影响的字节总数，重复写和丢弃也按此范围建索引。
  uint64_t write_bytes;
  #ifdef WITH_RBD_SSD_CACHE
  uint64_t write_data_pos = 0; /* SSD data offset */
  #endif
  // 新记录初始未置任何状态位，类型和有效性分别设置。
  uint8_t flags = 0;
  // 重复写单个模式的字节数，普通写无需此字段。
  uint32_t ws_datalen = 0;  /* Length of data buffer (writesame only) */
  // 辅助检查条目位置，不能用作镜像地址。
  uint32_t entry_index = 0; /* For debug consistency check. Can be removed if
                             * we need the space */
  // 默认空范围供同步点使用，写类记录传入实际覆盖区域。
  WriteLogCacheEntry(uint64_t image_offset_bytes=0, uint64_t write_bytes=0)
      : image_offset_bytes(image_offset_bytes), write_bytes(write_bytes) {}
  // 生成以字节为单位的左闭右开映射键。
  BlockExtent block_extent();
  // 取镜像起点供条目定位。
  uint64_t get_offset_bytes();
  // 取逻辑覆盖长度，区别于写对象的载荷长度。
  uint64_t get_write_bytes();
  // 恢复前可用此位识别有效记录。
  bool is_entry_valid() const {
    return flags & WRITE_LOG_CACHE_ENTRY_VALID;
  }
  // 检查是否为结束一代的边界记录。
  bool is_sync_point() const {
    return flags & WRITE_LOG_CACHE_ENTRY_SYNC_POINT;
  }
  // 判断写序号是否可以参与排序。
  bool is_sequenced() const {
    return flags & WRITE_LOG_CACHE_ENTRY_SEQUENCED;
  }
  // 检查是否携带数据，不能由此推断数据仍在内存。
  bool has_data() const {
    return flags & WRITE_LOG_CACHE_ENTRY_HAS_DATA;
  }
  // 识别读时补零的丢弃操作。
  bool is_discard() const {
    return flags & WRITE_LOG_CACHE_ENTRY_DISCARD;
  }
  // 识别需要按模式展开的写操作。
  bool is_writesame() const {
    return flags & WRITE_LOG_CACHE_ENTRY_WRITESAME;
  }
  // 仅排除三种特殊类型，不检查有效位，空闲记录也可能返回真。
  bool is_write() const {
    /* Log entry is a basic write */
    return !is_sync_point() && !is_discard() && !is_writesame();
  }
  // 所有改变镜像内容的类型都计入写操作，包括无载荷的丢弃。
  bool is_writer() const {
    /* Log entry is any type that writes data */
    return is_write() || is_discard() || is_writesame();
  }
  // 只切换占用状态，清除有效位不会抹去原范围。
  void set_entry_valid(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_VALID;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_VALID;
    }
  }
  // 设置或撤销同步点身份，不自动清理其他类型位。
  void set_sync_point(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_SYNC_POINT;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_SYNC_POINT;
    }
  }
  // 控制序号是否有效，序号数值由初始化路径另填。
  void set_sequenced(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_SEQUENCED;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_SEQUENCED;
    }
  }
  // 只标明是否存在载荷，不负责分配或释放缓冲。
  void set_has_data(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_HAS_DATA;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_HAS_DATA;
    }
  }
  // 切换丢弃标记，调用者另行维护无载荷约束。
  void set_discard(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_DISCARD;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_DISCARD;
    }
  }
  // 标记模式写时还需在条目中记录模式字节数。
  void set_writesame(bool flag) {
    if (flag) {
      flags |= WRITE_LOG_CACHE_ENTRY_WRITESAME;
    } else {
      flags &= ~WRITE_LOG_CACHE_ENTRY_WRITESAME;
    }
  }
  friend std::ostream& operator<<(std::ostream& os,
                                  const WriteLogCacheEntry &entry);
  #ifdef WITH_RBD_SSD_CACHE
  DENC(WriteLogCacheEntry, v, p) {
    DENC_START(1, 1, p);
    denc(v.sync_gen_number, p);
    denc(v.write_sequence_number, p);
    denc(v.image_offset_bytes, p);
    denc(v.write_bytes, p);
    denc(v.write_data_pos, p);
    denc(v.flags, p);
    denc(v.ws_datalen, p);
    denc(v.entry_index, p);
    DENC_FINISH(p);
  }
  #endif
  void dump(ceph::Formatter *f) const;
  static std::list<WriteLogCacheEntry> generate_test_instances();
};

// 日志池根记录保存恢复扫描边界，固态盘布局还编码版本和当前代字段。
struct WriteLogPoolRoot {
  #ifdef WITH_RBD_SSD_CACHE
  uint64_t layout_version = 0;
  uint64_t cur_sync_gen = 0;    /* TODO: remove it when changing disk format */
  #endif
  // 日志设备容量按字节计，限定环形区域上界。
  uint64_t pool_size;
  // 恢复时不高于此代的写已完成回写，无需重新计脏。
  uint64_t flushed_sync_gen;    /* All writing entries with this or a lower
                                 * sync gen number are flushed. */
  // 记录池的块大小，单位为字节。
  uint32_t block_size;
  // 池中日志条目的容量，区别于当前有效条目数。
  uint32_t num_log_entries;
  // 固态盘上是下一次追加的字节位置，也是恢复扫描的停止位置。
  uint64_t first_free_entry;    /* The free entry following the latest valid
                                 * entry, which is going to be written */
  // 最旧有效记录所在位置，回收从此处推进。
  uint64_t first_valid_entry;   /* The oldest valid entry to be retired */

  #ifdef WITH_RBD_SSD_CACHE
  DENC(WriteLogPoolRoot, v, p) {
    DENC_START(1, 1, p);
    denc(v.layout_version, p);
    denc(v.cur_sync_gen, p);
    denc(v.pool_size, p);
    denc(v.flushed_sync_gen, p);
    denc(v.block_size, p);
    denc(v.num_log_entries, p);
    denc(v.first_free_entry, p);
    denc(v.first_valid_entry, p);
    DENC_FINISH(p);
  }
  #endif

  void dump(ceph::Formatter *f) const;
  static std::list<WriteLogPoolRoot> generate_test_instances();
};

// 把不含右端的映射区间转为镜像接口的起点和长度。
static inline io::Extent image_extent(const BlockExtent& block_extent) {
  return io::Extent(block_extent.block_start,
                    block_extent.block_end - block_extent.block_start);
}

// 同时统计实际分段字节和区间保护所需的外包范围。
template <typename ExtentsType>
class ExtentsSummary {
public:
  // 各段长度直接累加，空洞不计，重叠不去重。
  uint64_t total_bytes;
  // 保护范围的起始字节，空列表时为零。
  uint64_t first_image_byte;
  // 保存最大结束偏移，取长度时不再加一。
  uint64_t last_image_byte;
  // 用首段初始化边界，再扫描各段，无需输入有序。
  explicit ExtentsSummary(const ExtentsType &extents);
  friend std::ostream &operator<<(std::ostream &os,
                                  const ExtentsSummary &s) {
    os << "total_bytes=" << s.total_bytes
       << ", first_image_byte=" << s.first_image_byte
       << ", last_image_byte=" << s.last_image_byte;
    return os;
  }
  // 给区间保护器的连续范围也包含分段之间的空洞。
  BlockExtent block_extent() {
    return BlockExtent(first_image_byte, last_image_byte);
  }
  // 将同一外包范围转换为镜像接口参数。
  io::Extent image_extent() {
    return librbd::cache::pwl::image_extent(block_extent());
  }
};

// 用覆盖全镜像的范围表达刷新屏障。
io::Extent whole_volume_extent();

// 将镜像的偏移与长度转换成映射表使用的两端。
BlockExtent block_extent(const io::Extent& image_extent);

// 已有错误时包装后续完成通知，保留先前的负错误码。
Context * override_ctx(int r, Context *ctx);

// 按原读顺序保存命中数据或缺失位置，供最终拼接。
class ImageExtentBuf : public io::Extent {
public:
  // 日志数据可稍后填入，拼接时仍为空的段从下层结果取数。
  bufferlist m_bl;
  // 指示返回前是否需从较大的载荷中截取本段。
  bool need_to_truncate;
  // 相对原条目数据起点的字节偏移，模式写可按模式长度取余。
  int truncate_offset;
  // 为真时按重复模式生成逻辑读数据。
  bool writesame;
  // 默认构造未指定裁剪状态，使用前需填好各标志。
  ImageExtentBuf() {}
  // 仅登记范围时可先为下层补读保留位置。
  ImageExtentBuf(io::Extent extent,
                 bool need_to_truncate = false, uint64_t truncate_offset = 0,
                 bool writesame = false)
    : io::Extent(extent), need_to_truncate(need_to_truncate),
      truncate_offset(truncate_offset), writesame(writesame) {}
  // 带缓冲构造用于已有数据、待填充的日志读或丢弃补零。
  ImageExtentBuf(io::Extent extent, bufferlist bl,
                 bool need_to_truncate = false, uint64_t truncate_offset = 0,
                 bool writesame = false)
    : io::Extent(extent), m_bl(bl), need_to_truncate(need_to_truncate),
      truncate_offset(truncate_offset), writesame(writesame) {}
};

// 用对象地址区分不同实例中同名的锁。
std::string unique_lock_name(const std::string &name, void *address);

} // namespace pwl
} // namespace cache
} // namespace librbd

#ifdef WITH_RBD_SSD_CACHE
WRITE_CLASS_DENC(librbd::cache::pwl::WriteLogCacheEntry)
WRITE_CLASS_DENC(librbd::cache::pwl::WriteLogPoolRoot)
#endif

#endif // CEPH_LIBRBD_CACHE_PWL_TYPES_H
