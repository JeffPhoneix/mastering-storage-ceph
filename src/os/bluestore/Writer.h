// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef BLUESTORE_WRITER
#define BLUESTORE_WRITER

#include "BlueStore.h"
#include "BlueStore_objects.h"

// 在调用方持有集合写锁期间改动对象映射，把设备写和空间变更交给事务。
class BlueStore::Writer {
public:
  // 以对象映射游标衔接挖洞、两侧查找和最后的合并。
  using exmp_it = bluestore::extent_map_t::iterator;
  using P = bluestore::printer;

  // Data that is to be put to object.
  // 每段同时描述对象覆盖量和待写磁盘流，起点由前面各段推算。
  struct blob_data_t {
    //uint32_t location;        // There is no need for each chunk to have separate location.
    // 压缩时取原文长度，普通写对齐后可能包含尾部填充，引用另受末端限制。
    uint32_t real_length;       // Size of object data covered by this chunk. Same as object_data.length().
    // 零表示普通段，非零值含压缩头但不含分配单位的尾部补零。
    uint32_t compressed_length; // Size of compressed representation. 0 or disk_data.length().
    // 设备实际接收的字节，普通段被邻块接收后会从两端裁短。
    bufferlist disk_data;       // Bitstream to got o disk. Its either same as object_data,
                                // or contains compressed data. Block aligned.
    // 压缩段保留原文供缓存使用，普通段对齐后直接使用磁盘缓冲。
    bufferlist object_data;     // Object data. Needed to put into caches.
    // 由有效压缩长度决定能否走普通段的局部复用路径。
    bool is_compressed() const {return compressed_length != 0;}
    // 试压先建空项，再分别填入原文和编码结果。
    blob_data_t()
      : real_length(0), compressed_length(0) {}
    // 普通切段可让两份缓冲描述同一段原文。
    blob_data_t(
      uint32_t real_length, uint32_t compressed_length,
      const bufferlist& disk_data, const bufferlist& object_data)
      : real_length(real_length), compressed_length(compressed_length),
        disk_data(disk_data), object_data(object_data) {};
  };
  // 按对象位置排列的连续片段，写入过程可消耗首尾元素。
  using blob_vec = std::vector<blob_data_t>;
  struct blob_data_printer {
    const blob_vec& blobs;
    uint32_t base_position;
    blob_data_printer(const blob_vec& blobs, uint32_t base_position)
    : blobs(blobs), base_position(base_position) {}
  };

  struct write_divertor {
    virtual ~write_divertor() = default;
    virtual void write(
      uint64_t disk_offset, const bufferlist& data, bool deferred) = 0;
  };
  struct read_divertor {
    virtual ~read_divertor() = default;
    virtual bufferlist read(uint32_t object_offset, uint32_t object_length) = 0;
  };
  // 每个写区域单独建一个实例，可用调用方已载入的范围初始化脏区间。
  Writer(BlueStore* bstore, TransContext* txc, WriteContext* wctx, OnodeRef o,
    uint32_t left_affected_range = OBJECT_MAX_SIZE, uint32_t right_affected_range = 0)
    :left_shard_bound(0), right_shard_bound(OBJECT_MAX_SIZE)
    , left_affected_range(left_affected_range), right_affected_range(right_affected_range)
    , bstore(bstore), txc(txc), wctx(wctx), onode(o) {
      pp_mode = debug_level_to_pp_mode(bstore->cct);
    }
public:
  // 消耗非空原文，按目标块切段并补齐边缘后进入统一写路径。
  void do_write(
    uint32_t location,
    bufferlist& data
  );

  // 接收已准备的片段，数据尾后位置可超过有效引用的尾后位置。
  void do_write_with_blobs(
    uint32_t location,
    uint32_t data_end,
    uint32_t ref_end,
    blob_vec& blobs
  );

  void debug_iterate_buffers(
    std::function<void(uint32_t offset, const bufferlist& data)> data_callback
  );

  write_divertor* test_write_divertor = nullptr;
  read_divertor* test_read_divertor = nullptr;
  // 挖洞后保留已无磁盘区间的旧块引用，随写入器释放。
  std::vector<BlobRef> pruned_blobs;
  // 汇总本次挖洞和放置产生的净字节变化，结束时并入事务。
  volatile_statfs statfs_delta;
  // 左侧搜索和边界合并受已载入分片的起点约束。
  uint32_t left_shard_bound;  // if sharding is in effect,
  // 右侧搜索和边界合并使用的分片上界。
  uint32_t right_shard_bound; // do not cross this line
  // 被改动映射的最小对象偏移，默认从最大值向左收集。
  uint32_t left_affected_range; // set before: range of transfered data
  // 被改动映射的最大尾后位置，调用方据此标脏和检查分片。
  uint32_t right_affected_range; // get after: range of affected blobs
private:
  // 借用存储实例访问设备、空间分配器及块大小。
  BlueStore* bstore;
  // 事务接管缓存写记录、设备请求、延迟操作和空间账目。
  TransContext* txc;
  // 借用当前写选项确定目标大小、校验方式和缓存策略。
  WriteContext* wctx;
  // 保持目标对象及其映射在本次写入期间有效。
  OnodeRef onode;
  // 挖洞取得的物理区间，延迟写可从头重新占用。
  PExtentVector released;   //filled by punch_hole
  // 分配器新给出的物理区间，完成放置后登记到事务。
  PExtentVector allocated;  //filled by alloc()
  // 只控制剩余数据的整体写法，边缘原地写另看未用位图。
  bool do_deferred = false;
  // note: disk_allocs.it is uninitialized.
  //       it must be initialized in do_write
  // 统一消费新分配区间或刚释放区间，同一字节只取一次。
  struct {
    // 指向下一个仍有空间的物理区间，耗尽时到达所选向量末尾。
    PExtentVector::iterator it;  //iterator
    // 当前区间内已消费的字节数。
    uint32_t                pos; //in-iterator position
  } disk_allocs; //disk locations to use when placing data
  uint16_t pp_mode = 0; //pretty print mode
  uint16_t debug_level_to_pp_mode(CephContext* cct);

  // 裁掉首尾仅占有却无须传输的字节，保留块内完整分配记录。
  inline void _crop_allocs_to_io(
    PExtentVector& disk_extents,
    uint32_t crop_front,
    uint32_t crop_back);

  // 从挖洞位置向前寻找能接收首段且满足校验粒度的可变块。
  inline exmp_it _find_mutable_blob_left(
    exmp_it it,
    uint32_t search_begin, // only interested in blobs that are
    uint32_t search_end,   // within range [begin - end)
    uint32_t mapmust_begin,// for 'unused' case: the area
    uint32_t mapmust_end); // [begin - end) must be mapped 

  // 从挖洞后的首段向后查找能接收尾段的可变块。
  inline exmp_it _find_mutable_blob_right(
    exmp_it it,
    uint32_t search_begin,  // only interested in blobs that are
    uint32_t search_end,    // within range [begin - end)
    uint32_t mapmust_begin, // for 'unused' case: the area
    uint32_t mapmust_end);  // [begin - end) must be mapped 

  // 从最低位开始逐块选择直写或延迟写，置位表示可直写。
  inline void _schedule_io_masked(
    uint64_t disk_offset,
    bufferlist data,
    uint64_t mask,
    uint32_t chunk_size);

  // 将整段交给延迟日志，或按物理区间切成事务的设备请求。
  inline void _schedule_io(
    const PExtentVector& disk_extents,
    bufferlist data);

  //Take `length` space from `this.disk_allocs` and put it to `dst`.
  // 从选定的物理区间序列取足指定字节，跨区间时继续填充输出。
  void _get_disk_space(
    uint32_t length,
    PExtentVector& dst);

  // 读回对齐范围内必须保留的原文，短读部分补零。
  inline bufferlist _read_self(
    uint32_t offset,
    uint32_t length);

  // 仅在现有逻辑长度不足时按原跟踪粒度扩尾。
  inline void _maybe_expand_blob(
    Blob* blob,
    uint32_t new_blob_size);

  // 更新已写范围的校验和与使用标志，引用由上层按有效长度增加。
  inline void _blob_put_data(
    Blob* blob,
    uint32_t in_blob_offset,
    bufferlist disk_data);

  // 按对象中的目标块边界依次移走原文，输出普通片段。
  void _split_data(
    uint32_t location,
    bufferlist& data,
    blob_vec& bd);

  // 修改首尾磁盘缓冲及数据边界，有效引用末端由调用者另算。
  void _align_to_disk_block(
    uint32_t& location,
    uint32_t& ref_end,
    blob_vec& blobs);

  // 把有效引用接到相邻映射，若中间有空洞则单独插入。
  void _place_extent_in_blob(
    Extent* target,
    uint32_t map_begin,
    uint32_t map_end,
    uint32_t in_blob_offset);

  // 仅合并分片范围内对象位置和块内位置都连续的同块映射。
  void _maybe_meld_with_prev_extent(exmp_it after_punch_it);

  // 在已有物理空间上写入完整校验单元，调度由调用方按原位图决定。
  inline void _blob_put_data_subau(
    Blob* blob,
    uint32_t in_blob_offset,
    bufferlist disk_data);

  // 为已有块补入整分配单位的空间并安排写入。
  inline void _blob_put_data_allocate(
    Blob* blob,
    uint32_t in_blob_offset,
    bufferlist disk_data);

  // 为已有块按整单位分配，只传输对齐后的实际数据。
  inline void _blob_put_data_subau_allocate(
    Blob* blob,
    uint32_t in_blob_offset,
    bufferlist disk_data);

  // 创建可局部写入的新块，实际引用长度交给调用方确定。
  BlobRef _blob_create_with_data(
    uint32_t in_blob_offset,
    bufferlist& disk_data);

  // 为完整普通块一次建立全量引用和物理映射。
  BlobRef _blob_create_full(
    bufferlist& disk_data);

  // 用填充后长度分配空间，按原文长度跟踪整块引用。
  BlobRef _blob_create_full_compressed(
    bufferlist& disk_data,
    uint32_t compressed_length,
    bufferlist& object_data);

  // 尝试在左邻已分配空间写入首段前缀，成功时推进对象起点。
  void _try_reuse_allocated_l(
    exmp_it after_punch_it,   // hint, we could have found it ourselves
    uint32_t& logical_offset, // will fix value if something consumed
    uint32_t ref_end_offset,  // useful when data is padded
    blob_data_t& bd);           // modified when consumed

  // 尝试在右邻已分配空间写入末段后缀，成功时回退数据末端。
  void _try_reuse_allocated_r(
    exmp_it after_punch_it,   // hint, we could have found it ourselves
    uint32_t& end_offset,     // will fix value if something consumed
    uint32_t ref_end_offset,  // useful when data is padded
    blob_data_t& bd);           // modified when consumed

  // 先消耗无需新分配的边缘数据，保留原有效引用上限。
  void _try_put_data_on_allocated(
  uint32_t& logical_offset, 
  uint32_t& end_offset,
  uint32_t& ref_end_offset,
  blob_vec& bd,
  exmp_it after_punch_it);

  // 为指定迭代区间创建新块，按处理顺序推进输入游标。
  void _do_put_new_blobs(
    uint32_t logical_offset, 
    uint32_t ref_end_offset,
    blob_vec::iterator& bd_it,
    blob_vec::iterator bd_end);

  // 优先将普通首尾段放进可变邻块，剩余段各自建块。
  void _do_put_blobs(
    uint32_t logical_offset, 
    uint32_t data_end_offset,
    uint32_t ref_end_offset,
    blob_vec& bd,
    exmp_it after_punch_it);

  // 返回左侧能否补零及对齐后的对象起点，假表示须读回。
  std::pair<bool, uint32_t> _write_expand_l(
    uint32_t logical_offset);

  // 返回右侧能否补零及对齐后的尾后位置，假表示须读回。
  std::pair<bool, uint32_t> _write_expand_r(
    uint32_t end_offset);

  // 把净释放区间和新分配区间转交事务，排除原地复用部分。
  void _collect_released_allocated();

  // 依据可回收总量和延迟写阈值选择空间来源并初始化消费游标。
  void _defer_or_allocate(uint32_t need_size);
};

std::ostream& operator<<(std::ostream& out, const BlueStore::Writer::blob_data_printer& printer);

#endif // BLUESTORE_WRITER
