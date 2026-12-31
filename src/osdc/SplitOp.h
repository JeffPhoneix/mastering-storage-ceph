/*
* Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <algorithm>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <utility>
#include <vector>

 #include <boost/system/error_code.hpp>

#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "include/interval_set.h"
#include "include/types.h"

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/error_code.h"
#include "common/mini_flat_map.h"
#include "common/shunique_lock.h"

#include "osd/ECTypes.h"
#include "osd/osd_types.h"

#include "Objecter.h"

/**
 * @class SplitOp
 * @brief Base class for splitting operations across multiple OSDs for improved performance.
 *
 * SplitOp implements a pattern for parallelizing operations by distributing them across
 * multiple OSDs in a pool. This optimization is particularly effective for:
 * - Erasure-coded pools: operations can be distributed across data shards
 * - Replicated pools: large operations can be split across replicas
 *
 * The split operation pattern works as follows:
 * 1. Validation: Check if the operation is eligible for splitting
 * 2. Creation: Create sub-operations targeting different OSDs
 * 3. Execution: Send sub-operations in parallel
 * 4. Assembly: Reconstruct results from sub-operation responses
 * 5. Completion: Return assembled results to the client
 *
 * Key features:
 * - Consistency protection: Ensures all sub-operations see the same object version
 * - Automatic fallback: Falls back to normal operation if splitting is not beneficial
 * - Error handling: Properly handles partial failures and version mismatches
 *
 * Currently optimized for read operations, with potential for future write support.
 *
 * @see ECSplitOp for erasure-coded pool implementation
 * @see ReplicaSplitOp for replicated pool implementation
 */
// 在单个对象内部安排并行读，由派生类决定分片选择和结果还原方式。
class SplitOp {

 protected:
  // 区间以字节起点和长度表示。
  using extent = std::pair<uint64_t, uint64_t>;
  // 稀疏读按对象字节偏移索引各段有效长度。
  using extents_map = std::map<uint64_t, uint64_t>;
  // 汇合各段时用区间集合合并相邻数据范围。
  using extent_set = interval_set<uint64_t, std::map, false>;

  /**
   * @struct ECChunkInfo
   * @brief Information about a single chunk in an erasure-coded stripe iteration.
   *
   * This structure holds the mapping between logical object offsets and physical
   * shard locations for a single chunk within an EC stripe. Used by ECStripeIterator
   * to track position during stripe traversal.
   */
  // 记录一次迭代中逻辑对象与数据分片的对应位置。
  struct ECChunkInfo {
    // 本块起点在原对象内的字节偏移。
    uint64_t ro_offset;
    // 同一位置在所属分片内的字节偏移。
    uint64_t shard_offset;
    // 本次实际覆盖字节数，首尾可小于整块。
    uint64_t length;
    // 条带中的原始数据块编号，尚未映射到 acting 位置。
    raw_shard_id_t raw_shard;

    friend std::ostream & operator<<(std::ostream &os, const ECChunkInfo &chunk_info) {
      return os
          << "ro_offset: " << chunk_info.ro_offset
          << " shard_offset: " << chunk_info.shard_offset
          << " length: " << chunk_info.length
          << " raw_shard: " << (int)chunk_info.raw_shard;
    }
  };

  /**
   * @class ECStripeIterator
   * @brief Iterator for traversing erasure-coded stripes chunk by chunk.
   *
   * ECStripeIterator provides a standard C++ iterator interface for walking through
   * an erasure-coded stripe, yielding information about each chunk's location in both
   * the logical object space and the physical shard space.
   *
   * The iterator handles the complex mapping between:
   * - Logical object offsets (ro_offset)
   * - Physical shard offsets (shard_offset)
   * - Shard identifiers (raw_shard)
   * - Chunk boundaries and lengths
   *
   * Algorithm:
   * - Starts at a given offset and iterates through chunks sequentially
   * - Automatically wraps around shards when reaching the end of a stripe
   * - Handles partial chunks at the beginning and end of the range
   * - Terminates when all requested data has been covered
   *
   * @note Conforms to std::input_iterator concept
   */
  // 沿对象逻辑顺序逐块前进，供两种 EC 读还原交错数据。
  class ECStripeIterator {
   public:
    // 按输入迭代器约定提供顺序遍历。
    using iterator_category = std::input_iterator_tag;
    // 解引用产生当前块的位置快照。
    using value_type = ECChunkInfo;
    // 迭代距离采用带符号类型。
    using difference_type = std::ptrdiff_t;
    // 对应块信息的指针类型。
    using pointer = ECChunkInfo*;
    // 对应块信息的引用类型。
    using reference = ECChunkInfo&;

    // 默认块长度为零，可作结束哨兵。
    ECStripeIterator() = default;

    // Constructor for the "begin" iterator
    // 从请求首字节定位首块，并裁掉块内不在范围中的前缀。
    ECStripeIterator(
      uint64_t start_offset,
      uint64_t total_len,
      uint32_t chunk_s,
      uint32_t data_chunks)
      : chunk_size(chunk_s),
        data_chunk_count(data_chunks) {
      // 用不包含在请求内的右端位置限制末块。
      end_offset = start_offset + total_len;
      // 第一次解引用从请求起点开始。
      current_info.ro_offset = start_offset;
      // 整除得到跨条带连续编号的逻辑块。
      uint64_t chunk = start_offset / chunk_size;
      // 首块只取请求长度和到块末余量中较小者。
      current_info.length = std::min(total_len, (chunk + 1) * chunk_size - start_offset);

      // 余数选择条带内的数据分片，不轮转到校验块。
      current_info.raw_shard = raw_shard_id_t(chunk % data_chunk_count);
      // 整条带数量决定分片内块起点，再加首块内偏移。
      current_info.shard_offset = (chunk / data_chunk_count) * chunk_size +
        start_offset % chunk_size;
    }

    // 返回副本，后续递增不会改写已取得的块。
    value_type operator*() const {
      return current_info;
    }

    // Pre-increment
    // 消耗当前覆盖范围，再定位下一分片或下一条带。
    ECStripeIterator& operator++() {
      // 逻辑游标只越过实际取走的字节。
      current_info.ro_offset += current_info.length;
      // 同一条带的下一分片从块首开始，抵消首块的起始偏移。
      current_info.shard_offset += current_info.length - chunk_size;
      // 到右端时余量为零，下一次比较即结束。
      current_info.length = std::min(chunk_size, end_offset - current_info.ro_offset);
      // 不允许迭代越过请求右端。
      ceph_assert(current_info.ro_offset <= end_offset);
      // 顺序切换到下一个数据分片。
      ++current_info.raw_shard;
      // 数据分片用尽时绕回零号并跨入下一条带。
      if (std::cmp_equal((int)current_info.raw_shard, data_chunk_count)) {
        // 每跨一条带，分片内位置只增加一个块。
        current_info.shard_offset += chunk_size;
        current_info.raw_shard = raw_shard_id_t(0);
      }
      return *this;
    }

    // post-increment
    // 后置递增保留移动前的迭代器副本。
    ECStripeIterator operator++(int) {
      ECStripeIterator tmp = *this;
      // 复用前置递增的跨条带规则。
      ++(*this);
      return tmp;
    }

    // 仅按长度与零长哨兵比较，不能区分两个等长块的位置。
    bool operator!=(const ECStripeIterator& other) const {
      // This is only here to terminate the loop!
      return current_info.length != other.current_info.length;
    }

    // 相等判断沿用相同的终止约定。
    bool operator==(const ECStripeIterator& other) const {
      return !(*this != other);
    }
    // 当前块同时承载下一次递增所需的游标。
    value_type current_info{};

  private:
    // 请求在对象中的右端位置（不含），单位为字节。
    uint64_t end_offset = 0;
    // 单个数据块的字节数。
    uint64_t chunk_size = 0;
    // 一条带内参与轮转的数据块数。
    uint32_t data_chunk_count = 0;
  };

  /**
   * @class ECStripeView
   * @brief Range view for iterating over erasure-coded stripes.
   *
   * ECStripeView provides a range-based interface for traversing an erasure-coded
   * stripe. It encapsulates the stripe geometry (chunk size, data chunk count) and
   * provides begin()/end() iterators for use in range-based for loops.
   *
   * Usage:
   * @code
   * ECStripeView stripe_view(offset, length, pool_info);
   * for (auto chunk_info : stripe_view) {
   *   // Process each chunk
   * }
   * @endcode
   *
   * @param offset Starting offset in the logical object
   * @param length Total length to iterate over
   * @param pi Pool information containing stripe geometry
   */
  // 将一次对象读的范围和池布局封装为可顺序遍历的视图。
  class ECStripeView {
   public:
    // 用数据分片数均分条带宽度，得到每块字节数。
    ECStripeView(
      uint64_t offset,
      uint64_t length,
      const pg_pool_t *pi)
      : start_offset(offset),
        total_length(length),
        data_chunk_count(pi->get_ec_data_shard_count()),
        chunk_size(pi->get_stripe_width() / data_chunk_count) {
    }

    // 起始迭代器按原始请求范围处理非对齐首块。
    ECStripeIterator begin() const {
      return ECStripeIterator(start_offset, total_length, chunk_size, data_chunk_count);
    }

    // 结束迭代器仅通过零长度参与比较。
    ECStripeIterator end() const {
      ECStripeIterator end_iter;
      end_iter.current_info.length = 0;
      return end_iter;
    }

    // 对象级读取的首字节位置。
    uint64_t start_offset;
    // 需要遍历的逻辑字节数。
    uint64_t total_length;
    // 每条带数据块数量，不含校验块。
    uint32_t data_chunk_count;
    // 跨分片轮转时的块大小，单位为字节。
    uint64_t chunk_size;
  };

  // 编译期检查迭代接口满足输入迭代器约束。
  static_assert(std::input_iterator<ECStripeIterator>,
                "ECStripeIterator does not conform to the std::input_iterator concept");

  /**
   * @struct Details
   * @brief Holds response data and metadata for a single operation in a sub-read.
   *
   * Contains the buffer, return value, error code, and optional extent map
   * returned from executing one operation within a SubRead.
   */
  // 按原操作下标保存某个子读中单条指令的输出。
  struct Details {
    // 原始数据或透传指令的编码结果。
    bufferlist bl;
    // 接收稀疏读或透传指令的整数结果。
    int rval;
    // 普通读通过此错误码槽接收操作状态。
    boost::system::error_code ec;
    // 仅稀疏读为有效字节范围分配映射。
    std::optional<extents_map> e;
  };

  /**
   * @struct InternalVersion
   * @brief Holds internal version information for torn read protection.
   *
   * Used to detect version mismatches across parallel sub-operations,
   * ensuring all operations see the same object version.
   */
  // 内部版本查询与数据读取同批发出，独立于用户请求的对象版本。
  struct InternalVersion {
    // 接收附加版本操作的错误码。
    boost::system::error_code ec;
    // 按协商的版本协议解码此缓冲区。
    bufferlist bl;
  };

  /**
   * @struct SubRead
   * @brief Represents a single sub-operation sent to one OSD.
   *
   * Contains the operation descriptor, response details for each operation,
   * return code, and optional version information for consistency checking.
   *
   * @param count Number of operations in this sub-read
   */
  // 每个选中的 acting 位置对应一组发往同一目标的操作。
  struct SubRead {
    // 汇集数据、透传和版本查询指令。
    ::ObjectOperation rd;
    // 使用父请求中的操作序号匹配结果，允许某个目标只参与部分读。
    mini_flat_map<int, Details> details;
    // 未收到完成通知时预置为输入输出错误。
    int rc = -EIO;
    // 确认拆分后再为一致性校验建立存储。
    std::optional<InternalVersion> internal_version;
    // 用绝对位置索引 acting，跨区时已包含区域偏移。
    shard_id_t abs_shard; ///< absolute shard index into the acting set (relative shard + zone_offset)

    // 为操作结果预留容量并固定实际目标位置。
    SubRead(int count, shard_id_t abs_shard) : details(count), abs_shard(abs_shard) {}
  };

  /**
   * @struct Finisher
   * @brief Completion callback for sub-operations.
   *
   * This structure self-destructs on IO completion, using a legacy C++ pattern
   * (no shared_ptr). The finish callback records the return code, while the
   * shared_ptr to the parent SplitOp handles overall completion.
   *
   * @note Self-destructs when called
   */
  // 每个完成上下文持有父对象，最后一个共享引用释放时触发汇合。
  struct Finisher : Context {
    // 保证被引用的子读在回调写回期间仍有效。
    std::shared_ptr<SplitOp> split_read;
    // 只写入当前目标的返回码。
    SubRead &sub_read;

    // 将父对象的生命周期与当前应答绑定。
    Finisher(std::shared_ptr<SplitOp> split_read, SubRead &sub_read) : split_read(split_read), sub_read(sub_read) {}
    // 此处只记结果，完整数据在派生类析构时组装。
    void finish(int r) override {
      sub_read.rc = r;
    }
  };

  // 决定附加版本查询的格式和后续比较方法。
  enum class InternalVersionStrategy {
    // 旧协议下 EC 以主分片保存的版本表为准。
    FromPrimaryShard,
    // 新协议从参与读的分片中选出比较依据。
    FromParticipatingShards,
    // 取得 acting 集合并检查能力前尚未选择协议。
    Unknown
  };

 public:
  /**
   * Which op reads a shard's version with its data: GET_INTERNAL_VERSIONS_V2
   * asks every participating shard, so every OSD of the acting set must know
   * it, which OSDs with the INTERNAL_VERSIONS_V2 feature do. An acting set
   * with an OSD of an earlier release falls back to GET_INTERNAL_VERSIONS.
   */
  // 按整个 acting 集合的能力决定是否可用新版内部版本查询。
  static InternalVersionStrategy internal_version_strategy(
    const OSDMap& osdmap, const std::vector<int>& acting);

 protected:

  // 汇总子请求错误，版本冲突时要求重提父请求。
  int assemble_rc() const;
  // 按原操作序号返回稀疏区间及去除空洞后的数据。
  virtual std::pair<extent_set, bufferlist> assemble_buffer_sparse_read(int ops_index) const = 0;
  // 把普通读结果按对象字节顺序追加到输出。
  virtual void assemble_buffer_read(bufferlist &bl_out, int ops_index) const = 0;
  // 按池类型分配读范围，稀疏标记决定接收结果的格式。
  virtual void init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) = 0;
  // 核对旧版查询返回的各分片版本。
  virtual bool legacy_version_mismatch() const = 0;
  // 核对新版响应中的参与者版本。
  virtual bool version_mismatch_v2() const = 0;
  // 选定接收透传操作的参考目标，失败时放弃拆分。
  virtual void init_reference_sub_read() = 0;
  /// Choose the sub-read that returns the object's version (orig_op->objver)
  // 默认由参考目标返回调用者要求的对象版本。
  virtual void init_version_sub_read() {
    version_sub_read_key = reference_sub_read_key;
  }
  // 按操作码区分可拆分的数据读和仅执行一次的透传指令。
  void init(OSDOp &op, int ops_index, bool single_op);

  // 父请求保留原始操作和输出指针，供完成或重提。
  Objecter::Op *orig_op;
  // 借用原 Objecter 查询映射、提交子读并投递完成通知。
  Objecter &objecter;
  // 按 acting 下标组织子读，键并非 OSD 编号。
  mini_flat_map<int, SubRead> sub_reads;
  // 初始化参考目标后再确定版本协议。
  InternalVersionStrategy strategy = InternalVersionStrategy::Unknown;
  // 沿用发起方的 Ceph 上下文。
  CephContext *cct;

  /**
   * Abort flag pattern for split operation creation:
   *
   * This flag implements a multi-stage validation and creation pattern that
   * minimizes wasted work when a split operation cannot be completed:
   *
   * 1. Cheap validation tests run first in validate() and create() before
   *    creating the split op object (e.g., checking pool flags, operation types)
   *
   * 2. If validation fails, return false immediately without creating split op
   *
   * 3. If validation passes, create the split op and begin initialization
   *
   * 4. During init_read() and init(), set abort=true if problems are detected
   *    that prevent successful operation (e.g., missing OSDs, invalid state)
   *
   * 5. After initialization, check abort flag in create() and discard the
   *    split op if set (return false to fall back to normal operation)
   *
   * 6. The complete() method only runs for successfully sent operations where
   *    abort=false, ensuring cleanup only happens for valid split ops
   *
   * This pattern ensures expensive initialization work is only done when likely
   * to succeed, while still catching edge cases that can only be detected during
   * the creation process itself.
   */
  // 放弃构造时禁止析构路径再完成父请求。
  bool abort = false;
  // 创建子请求时传入的初始标志，随后目标会从父请求复制。
  int flags = 0;
  // 参考目标记录 OSD 编号和分片身份。
  pg_shard_t reference_sub_read;
  // 参考目标在 acting 中的位置，负一表示尚未选出。
  int reference_sub_read_key = -1; ///< acting index of the reference entry; sub_reads is keyed by acting index
  // 仅此位置可写回父请求的对象版本。
  int version_sub_read_key = -1; ///< acting index of the sub-read that returns the object's version
  // 保留的操作偏移映射，当前组装路径未使用。
  std::map<int, std::vector<int>> op_offset_map;

private:
  // 只按发出查询时选定的协议解释结果。
  bool version_mismatch() const;

 public:
 // 副本切片大小向上对齐到四千零九十六字节。
 static inline constexpr uint64_t REPLICA_MIN_SPLIT_SIZE = 4096;

 /**
  * @brief Construct a SplitOp.
  * @param op Original operation to be split
  * @param objecter Objecter instance for OSD communication
  * @param cct CephContext for logging and configuration
  * @param count Number of sub-operations to create
  */
 // 按池大小为目标槽位预留容量，实际参与者稍后确定。
 SplitOp(Objecter::Op *op, Objecter &objecter, CephContext *cct, int count) : 
    orig_op(op), objecter(objecter), sub_reads(count), cct(cct) {}
 
 // 具体类型在自身析构期间完成汇合，以便调用派生类组装逻辑。
 virtual ~SplitOp() = default;

 /**
  * @brief Complete the split operation by assembling results.
  *
  * Called when all sub-operations have completed. Assembles the results
  * from individual sub-operations, handles version mismatches, and invokes
  * the original operation's completion handlers.
  */
 // 汇合完成后交回 Objecter，由它决定通知还是重新提交。
 void complete();

 /**
  * @brief Prepare a single-chunk operation for direct execution.
  *
  * When an operation can be satisfied by reading from a single OSD (e.g.,
  * single chunk in EC pool), this method configures the operation for
  * direct execution without splitting.
  *
  * @param op Operation to prepare
  * @param objecter Objecter instance
  * @param cct CephContext for logging
  * @param has_primary_ops Operation holds ops only the primary may run
  */
 // 单分片可满足时尝试直接修改原请求目标，不创建子请求。
 static void prepare_single_op(Objecter::Op *op, Objecter &objecter,
                               CephContext *cct, bool has_primary_ops);

 /**
  * @brief Add version tracking to sub-operations for consistency.
  *
  * Ensures all sub-operations read the same object version by adding
  * internal version queries. If versions mismatch, the operation is retried.
  */
 // 给每个参与者附加内部版本查询以识别跨版本拼接。
 void protect_torn_reads();

 /**
  * @brief Create and initialize a split operation.
  *
  * Main entry point for split operation creation. Validates the operation,
  * creates appropriate sub-operations, and sends them to target OSDs.
  *
  * Uses a multi-stage abort pattern:
  * 1. Cheap validation (pool checks, operation types)
  * 2. Object creation (may set abort flag)
  * 3. Initialization (may set abort if OSDs missing)
  * 4. Final validation before sending
  *
  * @param op Operation to potentially split
  * @param objecter Objecter instance
  * @param sul Shared lock for OSD map access
  * @param cct CephContext for logging
  * @return true if operation was split and sent, false to use normal path
  */
 // 返回真表示子读接管父请求，返回假仍由调用者提交原请求。
 static bool create(Objecter::Op *op, Objecter &objecter,
   shunique_lock<ceph::shared_mutex>& sul, CephContext *cct);

 /// @brief Test-accessible flag validation for split-op eligibility.
 // 检查读分布标志和池类型是否允许尝试拆分。
 static bool validate_flags(const pg_pool_t *pi, int flags, CephContext *cct);

 /**
  * @brief Identify the nearest zone for the given acting set.
  *
  * Scores each zone by picking one representative OSD and calling
  * get_common_ancestor_distance() against the client crush_location.
  * Returns the zone index with the lowest (nearest) score, or 0 as the
  * safe default when zone information is unavailable.
  *
  * Shared between ECSplitOp and ReplicaSplitOp.
  */
 // 用每区代表 OSD 的拓扑距离选区，无可用距离时取零区。
 static int local_zone_for_acting_set(
     const std::vector<int>& acting,
     int num_zones,
     int zone_size,
     CrushWrapper* crush,
     CephContext* cct,
     const std::multimap<std::string, std::string>& crush_location);
};

/**
 * @class ECSplitOp
 * @brief Split operation implementation for erasure-coded pools.
 *
 * ECSplitOp handles splitting operations across data shards in an erasure-coded
 * pool. It implements the stripe iteration and buffer assembly logic specific to
 * EC pools, where data is distributed across multiple shards according to the
 * erasure coding scheme.
 *
 * Key responsibilities:
 * - Iterate through EC stripes to determine which shards to read
 * - Assemble data from multiple shards in the correct order
 * - Handle sparse reads with extent maps
 * - Verify version consistency across shards
 *
 * @see ECStripeIterator for stripe traversal algorithm
 * @see ECStripeView for range-based stripe iteration
 */
// 纠删码读取按数据块选择分片，返回时恢复逻辑条带顺序。
class ECSplitOp : public SplitOp{
 public:
  // 保留本地化偏好并为数据分片到绝对位置的映射预留空间。
  ECSplitOp(Objecter::Op *op, Objecter &objecter, CephContext *cct, int count,
            bool localize)
    : SplitOp(op, objecter, cct, count), localize(localize), data_shards(count) {}

  /**
   * @brief Initialize reference_sub_read to primary shard.
   *
   * Performs reverse lookup to find which acting index corresponds to the
   * primary shard. Must be called after _calc_target() populates the acting set.
   */
  // 以实际 PG 主分片位置作为参考键。
  void init_reference_sub_read();

  /**
   * @brief Assemble sparse read results from EC shards.
   *
   * Iterates through the EC stripe, collecting extent maps and data buffers
   * from each shard in the correct order to reconstruct the logical object view.
   *
   * @param ops_index Index of the operation in the operation list
   * @return Pair of extent set and assembled buffer
   */
  // 按条带顺序合并有效区间，空洞不消耗数据缓冲区。
  std::pair<extent_set, bufferlist> assemble_buffer_sparse_read(int ops_index) const override;

  /**
   * @brief Assemble dense read results from EC shards.
   *
   * Iterates through the EC stripe, collecting data buffers from each shard
   * in the correct order to reconstruct the contiguous logical object data.
   *
   * @param bl_out Output buffer to append assembled data
   * @param ops_index Index of the operation in the operation list
   */
  // 每个数据分片独立推进源游标，按对象顺序取块。
  void assemble_buffer_read(bufferlist &bl_out, int ops_index) const override;

  /**
   * @brief Initialize read sub-operations for EC pool.
   *
   * Determines which shards need to be read based on the stripe geometry,
   * creates sub-operations for each required shard, and validates that all
   * target OSDs are available.
   *
   * @param op Operation descriptor
   * @param sparse Whether this is a sparse read
   * @param ops_index Index of the operation in the operation list
   * @param single_op True if the whole op will be sent as a single op
   */
  // 为覆盖到的不同数据分片分别登记原范围的直接读。
  void init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) override;

  // 新协议下可另选能返回对象版本的参与者。
  void init_version_sub_read() override;

  /**
   * @brief Choose the absolute shard to read data shard @p shard from.
   *
   * LOCALIZE_READS reads from the nearest zone, which is looked up on first
   * use and kept in @p local_zone. BALANCE_READS picks a zone at random from
   * those with an OSD for the shard.
   *
   * @return the absolute shard, or NO_SHARD if there is no OSD to read from
   */
  // 本地化时限定所选区域，否则在存在目标的区域间选择。
  static shard_id_t choose_read_shard(
      Objecter &objecter,
      CephContext *cct,
      const Objecter::op_target_t &target,
      bool localize,
      shard_id_t shard,
      std::optional<int> &local_zone);

  /**
   * @brief Check for version mismatches across EC shards.
   *
   * Compares the internal versions returned by each shard to ensure all
   * sub-operations read the same object version. Returns true if any
   * mismatch is detected. This is the legacy method that requires the
   * primary shard to be included in the shards queried for an internal version.
   *
   * @return true if versions mismatch, false if consistent
   */
  // 将每个参与分片的自身版本与主分片的记录比较。
  bool legacy_version_mismatch() const override;

  /**
   * @brief Check for version mismatches across EC shards.
   *
   * Compares the internal versions returned by each shard to ensure all
   * sub-operations read the same object version. Returns true if any
   * mismatch is detected. This is the v2 method that does not require the
   * primary shard to be included in the shards queried for an internal version.
   *
   * @return true if versions mismatch, false if consistent
   */
  // 选自身版本最新的参与者作为校验依据。
  bool version_mismatch_v2() const override;
  
  // 最后一个引用释放时仍可使用 EC 专属映射。
  ~ECSplitOp() {
    // 已放弃的方案由公共完成入口直接跳过。
    complete();
  }

  /// Set to true when LOCALIZE_READS was requested; used by init_read() to
  /// mark sub-reads that are dispatched to non-local zones.
  // 请求本地化时只尝试选定区域内的分片。
  const bool localize;

  /// Absolute shard that each relative data shard is read from; sub_reads
  /// is keyed by absolute shard.
  // 从布局映射后的相对分片号查实际读取的绝对位置。
  shard_id_map<shard_id_t> data_shards;
};

/**
 * @class ReplicaSplitOp
 * @brief Split operation implementation for replicated pools.
 *
 * ReplicaSplitOp handles splitting large operations across replicas in a
 * replicated pool. It divides the operation into chunks and distributes them
 * across available replicas for parallel execution.
 *
 * Key responsibilities:
 * - Divide operations into appropriately-sized chunks
 * - Distribute chunks across available replicas
 * - Assemble results in the correct order
 * - Verify version consistency across replicas
 *
 * The chunk size is determined by configuration and the number of available
 * replicas, with a minimum threshold to ensure splitting is beneficial.
 */
// 副本池把连续区间分给不同副本，按目标下标顺序拼回。
class ReplicaSplitOp : public SplitOp {
 public:

  /**
   * @brief Assemble sparse read results from replicas.
   *
   * Collects extent maps and data buffers from each replica sub-operation
   * and combines them into a single result.
   *
   * @param ops_index Index of the operation in the operation list
   * @return Pair of extent set and assembled buffer
   */
  // 合并参与该指令的副本所返回的区间和数据。
  std::pair<extent_set, bufferlist> assemble_buffer_sparse_read(int ops_index) const override;

  /**
   * @brief Assemble dense read results from replicas.
   *
   * Collects data buffers from each replica sub-operation and appends them
   * in order to reconstruct the complete result.
   *
   * @param bl_out Output buffer to append assembled data
   * @param ops_index Index of the operation in the operation list
   */
  // 仅追加实际承担本条读指令的副本结果。
  void assemble_buffer_read(bufferlist &bl_out, int ops_index) const override;

  /**
   * @brief Initialize read sub-operations for replicated pool.
   *
   * Divides the operation into chunks and creates sub-operations targeting
   * different replicas. The chunk size and distribution are determined by
   * configuration and the number of available OSDs.
   *
   * @param op Operation descriptor
   * @param sparse Whether this is a sparse read
   * @param ops_index Index of the operation in the operation list
   * @param single_op True if the whole op will be sent as a single op
   */
  // 根据最小读大小和可用副本数确定连续切片。
  void init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) override;

  /**
   * @brief Check for version mismatches across replicas.
   *
   * Compares the internal versions returned by each replica to ensure all
   * sub-operations read the same object version. Returns true if any
   * mismatch is detected. This is the legacy method that requires uses
   * the old format for returning data.
   *
   * @return true if versions mismatch, false if consistent
   */
  // 从旧版映射的无分片键读取并比较对象版本。
  bool legacy_version_mismatch() const override;

  /**
   * @brief Check for version mismatches across replicas.
   *
   * Compares the internal versions returned by each replica to ensure all
   * sub-operations read the same object version. Returns true if any
   * mismatch is detected. This is the v2 method that uses the new format for
   * returning data.
   *
   * @return true if versions mismatch, false if consistent
   */
  // 从新版响应提取无分片键并要求各副本版本一致。
  bool version_mismatch_v2() const override;
  
  // 筛选可用副本并随机选择切片分配的起点。
  void init_reference_sub_read() override;

  /**
   * Acting indices that map to an existing OSD, in ascending order; for
   * a localized read of a stretch pool, only those in the local zone.
   * Populated by init_reference_sub_read(), consumed by init_read().
   */
  // 保存可用的 acting 下标，本地化伸展池仅保留所选区域。
  std::vector<int> valid_indices;

  // 在候选向量中的位置，需经 valid_indices 才得到 acting 下标。
  size_t reference_valid_index = 0;

  /**
   * @brief Construct a ReplicaSplitOp.
   * @param op Original operation to be split
   * @param objecter Objecter instance
   * @param cct CephContext for logging
   * @param pool_size Number of replicas in the pool
   * @param localize When true, restrict sub-reads to the client's local zone.
   *                 When false (BALANCE_READS), spread across all replicas.
   */
  // 按池大小预留子读空间，候选副本待目标计算后筛选。
  ReplicaSplitOp(Objecter::Op *op, Objecter &objecter, CephContext *cct,
                 int pool_size, bool localize)
    : SplitOp(op, objecter, cct, pool_size), localize(localize) {}

  /// Set to true when LOCALIZE_READS was requested.
  // 决定伸展池是否限制在最近区域内拆分。
  const bool localize;

  // 派生对象销毁前仍可按副本顺序组装数据。
  ~ReplicaSplitOp() {
    // 统一检查放弃标志和各副本结果。
    complete();
  }
};

#ifdef UNIT_TESTS_BUILT
bool test_validate_operations(Objecter::Op *op, const pg_pool_t *pi,
                              bool is_erasure, uint64_t replica_min_read_size,
                              CephContext *cct, bool &has_primary_ops,
                              bool &single_direct_op);
#endif
