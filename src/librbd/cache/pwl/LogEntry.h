// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_LOG_ENTRY_H
#define CEPH_LIBRBD_CACHE_PWL_LOG_ENTRY_H

#include "common/ceph_mutex.h"
#include "librbd/Utils.h"
#include "librbd/cache/pwl/Types.h"
#include <atomic>
#include <memory>

namespace librbd {
namespace cache {
class ImageWritebackInterface;
namespace pwl {

class SyncPointLogEntry;
class GenericWriteLogEntry;
class WriteLogEntry;

// 同一请求的各段先保留共享条目，再按顺序批量发布到读映射。
typedef std::list<std::shared_ptr<GenericWriteLogEntry>> GenericWriteLogEntries;

// 所有日志记录共用内存元数据，具体类型决定可否回写和回收。
class GenericLogEntry {
public:
  // 记录镜像范围、代号和类型，供发布、追加和恢复共用。
  WriteLogCacheEntry ram_entry;
  // 可选的缓存元数据指针，初建条目尚未关联存储位置。
  WriteLogCacheEntry *cache_entry = nullptr;
  // 在固态盘后端记录所属控制块的字节位置，同块条目共享该值。
  uint64_t log_entry_index = 0;
  // 标记日志操作已完成，下层镜像的写回另行跟踪。
  bool completed = false;
  // 后台回写占用的区间凭据，与前台请求持有的凭据分开释放。
  BlockGuardCell* m_cell = nullptr;
  // 同步点可使用空范围，写类条目传入镜像起点和逻辑字节数。
  GenericLogEntry(uint64_t image_offset_bytes = 0, uint64_t write_bytes = 0)
    : ram_entry(image_offset_bytes, write_bytes) {
  };
  // 允许通过基类引用释放不同后端的条目。
  virtual ~GenericLogEntry() { };
  // 条目身份参与映射移除，跨阶段共享同一实例。
  GenericLogEntry(const GenericLogEntry&) = delete;
  GenericLogEntry &operator=(const GenericLogEntry&) = delete;
  // 非写类条目默认不发起镜像回写。
  virtual bool can_writeback() const {
    return false;
  }
  // 子类必须明确给出允许日志空间复用的条件。
  virtual bool can_retire() const {
    return false;
  }
  // 只有能表示回写进度的条目才接受此通知。
  virtual void set_flushed(bool flushed) {
    ceph_assert(false);
  }
  // 返回有效载荷字节数，无数据的记录默认为零。
  virtual unsigned int write_bytes() const {
    return 0;
  };
  // 返回受影响的镜像字节数，用于回写时扣减脏量。
  virtual unsigned int bytes_dirty() const {
    return 0;
  };
  // 写类记录可返回所属代的计数对象。
  virtual std::shared_ptr<SyncPointLogEntry> get_sync_point_entry() {
    return nullptr;
  }
  // 无需外部缓冲的回写由支持该路径的子类实现。
  virtual void writeback(librbd::cache::ImageWritebackInterface &image_writeback,
                         Context *ctx) {
    ceph_assert(false);
  };
  // 后端取回数据后把缓冲和完成回调一起交给具体写类型。
  virtual void writeback_bl(librbd::cache::ImageWritebackInterface &image_writeback,
                 Context *ctx, ceph::bufferlist &&bl) {
    ceph_assert(false);
  }
  // 区分带写数据的条目与丢弃及同步点。
  virtual bool is_write_entry() const {
    return false;
  }
  // 读路径据此判断是否需要重复展开模式。
  virtual bool is_writesame_entry() const {
    return false;
  }
  // 同步点在回写区间保护中使用全镜像范围。
  virtual bool is_sync_point() const {
    return false;
  }
  // 后端按分配粒度折算数据占用，无载荷时默认不占数据空间。
  virtual unsigned int get_aligned_data_size() const {
    return 0;
  }
  // 允许后端在持久化后丢弃内存中的数据视图。
  virtual void remove_cache_bl() {}
  virtual std::ostream& format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const GenericLogEntry &entry);
};

// 同步点自身结束一代，另用计数记录这代写入的进度。
class SyncPointLogEntry : public GenericLogEntry {
public:
  /* Writing entries using this sync gen number */
  // 按日志操作计数，一个多段请求可贡献多次。
  std::atomic<unsigned int> writes = {0};
  /* Total bytes for all writing entries using this sync gen number */
  // 累计镜像修改字节，包含重复写展开范围和丢弃范围。
  std::atomic<uint64_t> bytes = {0};
  /* Writing entries using this sync gen number that have completed */
  // 记录已完成日志追加的写数，逐写持久化模式据此决定是否换代。
  std::atomic<unsigned int> writes_completed = {0};
  /* Writing entries using this sync gen number that have completed flushing to the writeback interface */
  // 下层回写或失效处理完成后才计入本代已清理数量。
  std::atomic<unsigned int> writes_flushed = {0};
  /* All writing entries using all prior sync gen numbers have been flushed */
  // 初始无前代依赖，链接到前代后等待其清理进度传递。
  std::atomic<bool> prior_sync_point_flushed = {true};
  // 后继条目接收前代清理完成信号，独立于同步点操作对象的链接。
  std::shared_ptr<SyncPointLogEntry> next_sync_point_entry = nullptr;
  // 建立只携带代号的边界记录。
  SyncPointLogEntry(uint64_t sync_gen_number) {
    ram_entry.sync_gen_number = sync_gen_number;
    // 显式标记以免被普通写的排除式判断选中。
    ram_entry.set_sync_point(true);
  };
  ~SyncPointLogEntry() override {};
  SyncPointLogEntry(const SyncPointLogEntry&) = delete;
  SyncPointLogEntry &operator=(const SyncPointLogEntry&) = delete;
  // 此处只判断同步点记录自身，推进已回写代号还需检查整代进度。
  bool can_retire() const override {
    return this->completed;
  }
  // 后台调度据此把代边界与普通区间区分开。
  bool is_sync_point() const override {
    return true;
  }
  std::ostream& format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const SyncPointLogEntry &entry);
};

// 普通写、重复写和丢弃共用覆盖关系与回写门槛。
class GenericWriteLogEntry : public GenericLogEntry {
public:
  // 只统计映射表内指向本条目的片段数，由表锁保护增减。
  uint32_t referring_map_entries = 0;
  // 保留本代计数对象，恢复装配期间允许尚未关联。
  std::shared_ptr<SyncPointLogEntry> sync_point_entry;
  // 新写在构造时已选定同步代。
  GenericWriteLogEntry(std::shared_ptr<SyncPointLogEntry> sync_point_entry,
                       uint64_t image_offset_bytes, uint64_t write_bytes)
    : GenericLogEntry(image_offset_bytes, write_bytes), sync_point_entry(sync_point_entry) { }
  // 允许先从持久记录重建范围，再关联同步点。
  GenericWriteLogEntry(uint64_t image_offset_bytes, uint64_t write_bytes)
    : GenericLogEntry(image_offset_bytes, write_bytes), sync_point_entry(nullptr) { }
  ~GenericWriteLogEntry() override {};
  GenericWriteLogEntry(const GenericWriteLogEntry&) = delete;
  GenericWriteLogEntry &operator=(const GenericWriteLogEntry&) = delete;
  // 普通写的载荷与镜像修改长度一致。
  unsigned int write_bytes() const override {
    /* The valid bytes in this ops data buffer. Discard and WS override. */
    return ram_entry.write_bytes;
  };
  // 缺省按载荷计脏，丢弃和重复写另取逻辑长度。
  unsigned int bytes_dirty() const override {
    /* The bytes in the image this op makes dirty. Discard and WS override. */
    return write_bytes();
  };
  // 索引按原写覆盖的镜像范围建键。
  BlockExtent block_extent() {
    return ram_entry.block_extent();
  }
  // 查看尚有几段可通过映射表命中。
  uint32_t get_map_ref() {
    return(referring_map_entries);
  }
  // 发布新节点或拆分旧节点时增加计数。
  void inc_map_ref() { referring_map_entries++; }
  // 删除一个可见片段时减少计数。
  void dec_map_ref() { referring_map_entries--; }
  // 检查自身完成状态以及序号或同步点提供的顺序保证。
  bool can_writeback() const override;
  // 回写完成后通过此引用给所属代记账。
  std::shared_ptr<SyncPointLogEntry> get_sync_point_entry() override {
    return sync_point_entry;
  }
  // 由后端复制当前数据视图，调用者需能处理内存视图已清空的情况。
  virtual void copy_cache_bl(bufferlist *out_bl) = 0;
  // 更新已回写或失效状态，供回收检查使用。
  void set_flushed(bool flushed) override {
    m_flushed = flushed;
  }
  // 查询脏数据是否已无需再写回。
  bool get_flushed() const {
    return m_flushed;
  }
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const GenericWriteLogEntry &entry);

private:
  // 初始仍需清理，日志完成不会自动置位。
  bool m_flushed = false; /* or invalidated */
};

// 带数据的写条目同时维护镜像元数据和后端缓冲视图。
class WriteLogEntry : public GenericWriteLogEntry {
protected:
  // 运行时区分模式与普通数据，决定截取多少输入字节。
  bool is_writesame = false;
  // 供后端持有单块缓存数据的引用。
  buffer::ptr cache_bp;
  // 保存可供读命中使用的缓冲链，清空后可从日志介质读取。
  buffer::list cache_bl;
  // 固态盘后端用该原子计数跟踪仍需访问条目的读者。
  std::atomic<int> bl_refs = {0}; /* The refs held on cache_bp by cache_bl */
  /* Used in WriteLogEntry::get_cache_bl() to synchronize between threads making entries readable */
  // 固态盘后端复制与清空缓冲链时互斥，避免读到修改中的链。
  mutable ceph::mutex m_entry_bl_lock;

  // 预留给需要构造单块缓存引用的后端。
  virtual void init_cache_bp() {}

  // 允许后端从单块数据构建缓冲链。
  virtual void init_bl(buffer::ptr &bp, buffer::list &bl) {}
public:
  // 可选的原始缓存地址，不能据其为空判断日志是否有数据。
  uint8_t *cache_buffer = nullptr;
  // 带同步点创建正常写，并为缓冲链建立条目级锁。
  WriteLogEntry(std::shared_ptr<SyncPointLogEntry> sync_point_entry,
                uint64_t image_offset_bytes, uint64_t write_bytes)
    : GenericWriteLogEntry(sync_point_entry, image_offset_bytes, write_bytes),
      m_entry_bl_lock(ceph::make_mutex(pwl::unique_lock_name(
        "librbd::cache::pwl::WriteLogEntry::m_entry_bl_lock", this)))
  { }
  // 仅有镜像范围时先建立独立的缓冲保护锁。
  WriteLogEntry(uint64_t image_offset_bytes, uint64_t write_bytes)
    : GenericWriteLogEntry(nullptr, image_offset_bytes, write_bytes),
      m_entry_bl_lock(ceph::make_mutex(pwl::unique_lock_name(
        "librbd::cache::pwl::WriteLogEntry::m_entry_bl_lock", this)))
  { }
  // 重复写同时保留展开长度和输入模式长度。
  WriteLogEntry(std::shared_ptr<SyncPointLogEntry> sync_point_entry,
                    uint64_t image_offset_bytes, uint64_t write_bytes,
                    uint32_t data_length)
    : WriteLogEntry(sync_point_entry, image_offset_bytes, write_bytes) {
    // 持久元数据标明模式类型，恢复时据此选择具体条目。
    ram_entry.set_writesame(true);
    // 单次模式占用的字节数决定从输入链截取多少数据。
    ram_entry.ws_datalen = data_length;
    // 让当前内存对象立即按模式长度提供载荷。
    is_writesame = true;
  };
  // 恢复模式写时可在关联同步点之前重建两种长度。
  WriteLogEntry(uint64_t image_offset_bytes, uint64_t write_bytes,
                    uint32_t data_length)
    : WriteLogEntry(nullptr, image_offset_bytes, write_bytes) {
    ram_entry.set_writesame(true);
    ram_entry.ws_datalen = data_length;
    is_writesame = true;
  };
 ~WriteLogEntry() override {};
  WriteLogEntry(const WriteLogEntry&) = delete;
  WriteLogEntry &operator=(const WriteLogEntry&) = delete;
  // 返回本条目在请求缓冲链中实际消耗的字节数。
  unsigned int write_bytes() const override {
    // The valid bytes in this ops data buffer.
    // 重复写仅保存一个模式，不能按覆盖长度切取输入。
    if(is_writesame) {
      return ram_entry.ws_datalen;
    }
    return ram_entry.write_bytes;
  };
  // 脏量始终使用完整覆盖长度，不能按模式大小扣减。
  unsigned int bytes_dirty() const override {
    // The bytes in the image this op makes dirty.
    return ram_entry.write_bytes;
  };
  // 为新写设置持久化策略对应的序号与类型位。
  void init(bool has_data,
            uint64_t current_sync_gen, uint64_t last_op_sequence_num, bool persist_on_flush);
  // 后端从请求缓冲的字节偏移处截取本段载荷。
  virtual void init_cache_bl(bufferlist &src_bl, uint64_t off, uint64_t len) {}
  /* Returns a ref to a bl containing bufferptrs to the entry cache buffer */
  // 返回条目自身的缓冲链，调用者不能假定始终有驻留数据。
  virtual buffer::list &get_cache_bl() = 0;

  // 声明写条目范围接口，映射表通过通用写基类取范围。
  BlockExtent block_extent();
  // 由后端判断还有多少读者依赖该条目的存储。
  virtual unsigned int reader_count() const = 0;
  /* Constructs a new bl containing copies of cache_bp */
  // 日志完成、脏数据清理且读者全部离开后才允许复用空间。
  bool can_retire() const override {
    return (this->completed && this->get_flushed() && (0 == reader_count()));
  }
  // 普通写与模式写都可通过带数据路径读取。
  bool is_write_entry() const override {
    return true;
  }
  // 返回构造时确定的模式标记。
  bool is_writesame_entry() const override {
    return is_writesame;
  }
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const WriteLogEntry &entry);
};

// 丢弃只记录逻辑范围，命中时读路径按所需长度补零。
class DiscardLogEntry : public GenericWriteLogEntry {
public:
  // 新丢弃保存调用方给出的字节粒度，留待回写时传给下层。
  DiscardLogEntry(std::shared_ptr<SyncPointLogEntry> sync_point_entry,
                  uint64_t image_offset_bytes, uint64_t write_bytes,
                  uint32_t discard_granularity_bytes)
    : GenericWriteLogEntry(sync_point_entry, image_offset_bytes, write_bytes),
      m_discard_granularity_bytes(discard_granularity_bytes) {
    // 设置类型以便恢复时识别无数据的丢弃范围。
    ram_entry.set_discard(true);
  };
  // 此重载只设置范围和类型，未给回写粒度赋值。
  DiscardLogEntry(uint64_t image_offset_bytes, uint64_t write_bytes)
    : GenericWriteLogEntry(nullptr, image_offset_bytes, write_bytes) {
    ram_entry.set_discard(true);
  };
  DiscardLogEntry(const DiscardLogEntry&) = delete;
  DiscardLogEntry &operator=(const DiscardLogEntry&) = delete;
  // 丢弃没有可从缓冲链截取的载荷。
  unsigned int write_bytes() const override {
    /* The valid bytes in this ops data buffer. */
    return 0;
  };
  // 被丢弃的整个范围仍计入待清理的镜像字节。
  unsigned int bytes_dirty() const override {
    /* The bytes in the image this op makes dirty. */
    return ram_entry.write_bytes;
  };
  // 该类型的局部回收判断仅检查日志完成标志。
  bool can_retire() const override {
    return this->completed;
  }
  // 读命中应直接生成零数据，不能向丢弃条目索取缓存链。
  void copy_cache_bl(bufferlist *out_bl) override {
    ceph_assert(false);
  }
  // 回写时把范围和粒度连同完成回调交给镜像接口。
  void writeback(librbd::cache::ImageWritebackInterface &image_writeback,
                 Context *ctx) override;
  // 沿用写操作的代号和序号策略，保留构造时的丢弃位。
  void init(uint64_t current_sync_gen, bool persist_on_flush, uint64_t last_op_sequence_num);
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const DiscardLogEntry &entry);
private:
  // 下层丢弃操作使用的字节粒度，独立于丢弃总长度。
  uint32_t m_discard_granularity_bytes;
};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_LOG_ENTRY_H
