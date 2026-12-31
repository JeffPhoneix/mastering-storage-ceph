// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BLUEFS_H
#define CEPH_OS_BLUESTORE_BLUEFS_H

#include <atomic>
#include <mutex>
#include <limits>

#include "bluefs_types.h"
#include "blk/BlockDevice.h"

#include "common/RefCountedObj.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "include/byteorder.h"
#include "include/ceph_hash.h"
#include "include/common_fwd.h"

#include "boost/intrusive/list.hpp"
#include "boost/dynamic_bitset.hpp"
#include "include/hash.h"

// 分配器只以指针接入，具体由 BlueFS 创建或向 BlueStore 借用。
class Allocator;

enum {
  l_bluefs_first = 732600,
  l_bluefs_db_total_bytes,
  l_bluefs_db_used_bytes,
  l_bluefs_wal_total_bytes,
  l_bluefs_wal_used_bytes,
  l_bluefs_slow_total_bytes,
  l_bluefs_slow_used_bytes,
  l_bluefs_meta_ratio,
  l_bluefs_num_files,
  l_bluefs_log_bytes,
  l_bluefs_log_compactions,
  l_bluefs_log_write_count,
  l_bluefs_logged_bytes,
  l_bluefs_files_written_wal,
  l_bluefs_files_written_sst,
  l_bluefs_write_count_wal,
  l_bluefs_write_count_sst,
  l_bluefs_bytes_written_wal,
  l_bluefs_bytes_written_sst,
  l_bluefs_bytes_written_slow,
  l_bluefs_max_bytes_wal,
  l_bluefs_max_bytes_db,
  l_bluefs_max_bytes_slow,
  l_bluefs_slow_alloc_unit,
  l_bluefs_db_alloc_unit,
  l_bluefs_wal_alloc_unit,
  l_bluefs_read_random_lat,
  l_bluefs_read_random_count,
  l_bluefs_read_random_bytes,
  l_bluefs_read_random_disk_count,
  l_bluefs_read_random_disk_bytes,
  l_bluefs_read_random_disk_bytes_wal,
  l_bluefs_read_random_disk_bytes_db,
  l_bluefs_read_random_disk_bytes_slow,
  l_bluefs_read_random_buffer_count,
  l_bluefs_read_random_buffer_bytes,
  l_bluefs_read_lat,
  l_bluefs_read_count,
  l_bluefs_read_bytes,
  l_bluefs_read_disk_count,
  l_bluefs_read_disk_bytes,
  l_bluefs_read_disk_bytes_wal,
  l_bluefs_read_disk_bytes_db,
  l_bluefs_read_disk_bytes_slow,
  l_bluefs_read_prefetch_count,
  l_bluefs_read_prefetch_bytes,
  l_bluefs_write_count,
  l_bluefs_write_disk_count,
  l_bluefs_write_bytes,
  l_bluefs_compaction_lat,
  l_bluefs_compaction_lock_lat,
  l_bluefs_fsync_lat,
  l_bluefs_flush_lat,
  l_bluefs_unlink_lat,
  l_bluefs_truncate_lat,
  l_bluefs_alloc_shared_dev_fallbacks,
  l_bluefs_alloc_shared_size_fallbacks,
  l_bluefs_read_zeros_candidate,
  l_bluefs_read_zeros_errors,
  l_bluefs_wal_alloc_lat,
  l_bluefs_db_alloc_lat,
  l_bluefs_slow_alloc_lat,
  l_bluefs_last,
};

// 卷选择器把目录归类、设备偏好和实际占用联系起来，分配失败时由 BlueFS 决定回退。
class BlueFSVolumeSelector {
public:
  // 每项给出 RocksDB 的数据库路径和目标容量字节数，顺序沿用策略输出。
  typedef std::vector<std::pair<std::string, uint64_t>> paths;

  // BlueFS 通过基类指针拥有策略，替换时也要析构派生对象。
  virtual ~BlueFSVolumeSelector() {
  }

  /**
  *  Update config parameters from the config database.
  *
  */
  // 配置变更时刷新选盘参数，已有区段仍按原设备寻址。
  virtual void update_from_config(CephContext* cct) = 0;

  /**
  *  Method to learn a hint (aka logic level discriminator)  specific for
  *  BlueFS log
  *
  */
  // 内部元数据日志没有普通目录项，需单独取得分配提示。
  virtual void* get_hint_for_log() const = 0;
  /**
  *  Method to learn a hint (aka logic level discriminator) provided directory
  *  bound to.
  *
  */
  // 创建文件或重建目录链接时按目录取得提示，只有对应策略知道如何解释它。
  virtual void* get_hint_by_dir(std::string_view dirname) const = 0;

  /**
  *  Increments stats for a given logical level using provided fnode as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    fnode: fnode metadata to be used as a complex delta value:
  *           (+1 file count, +file size, +all the extents)
  *
  */
  // 将整份文件元数据纳入统计，既记录物理分配也记录文件大小。
  void add_usage(void* hint, const bluefs_fnode_t& fnode) {
    // 同一文件可能跨设备，逐段按实际落点累计预分配在内的空间。
    for (auto& e : fnode.extents) {
      // 将文件的逻辑归属与本段设备号一起交给策略。
      add_usage(hint, e);
    }
    // 全部区段只对应一个文件，空文件也要增加文件数。
    add_usage(hint, fnode.size, true);
  }
  /**
  *  Decrements stats for a given logical level using provided fnode as a delta
  *  Parameters:
  *    hint: logical level discriminator
  *    fnode: fnode metadata to be used as a complex delta value:
  *           (-1 file count, -file size, -all the extents)
  *
  */
  // 移除旧文件状态时按加入时的两个口径对称扣账。
  void sub_usage(void* hint, const bluefs_fnode_t& fnode) {
    // 遍历旧映射，必须在清空或替换区段前取得这些信息。
    for (auto& e : fnode.extents) {
      // 扣减设备用量本身不会把区段还给分配器。
      sub_usage(hint, e);
    }
    // 最后扣一次文件大小和文件数，避免跨设备重复计数。
    sub_usage(hint, fnode.size, true);
  }
  /**
  *  Increments stats for a given logical level using provided extent as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    extent: bluefs extent to be used as a complex delta value:
  *           (.bdev determines physical location, +length)
  *
  */
  // 新区段按实际设备和分配长度入账，可能与首选设备不同。
  virtual void add_usage(void* hint, const bluefs_extent_t& extent) = 0;
  /**
  *  Decrements stats for a given logical level using provided extent as a delta,
  *  Parameters:
  *    hint: logical level discriminator
  *    extent: bluefs extent to be used as a complex delta value:
  *           (.bdev determines physical location, -length)
  *
  */
  // 截断或迁移时按被移走区段的物理字节数扣账。
  virtual void sub_usage(void* hint, const bluefs_extent_t& extent) = 0;
  /**
  *  Increments files count and overall files size for a given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *    fsize: delta value for file size
  *    upd_files: whether or not to increment file count
  *
  */
  // 追加只增加文件大小，新增文件时才显式传入 true。
  virtual void add_usage(void* hint, uint64_t fsize, bool upd_files = false) = 0;
  /**
  *  Decrements files count and overall files size for a given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *    fsize: delta value for file size
  *    upd_files: whether or not to decrement file count
  *
  */
  // 缩短文件默认保留文件数，整份移除才同时减一。
  virtual void sub_usage(void* hint, uint64_t fsize, bool upd_files = false) = 0;

  /**
  *  Determines preferred physical device for the given logical level
  *  Parameters:
  *    hint: logical level discriminator
  *
  */
  // 返回首次尝试分配的设备号，最终映射以分配所得区段为准。
  virtual uint8_t select_prefer_bdev(void* hint) = 0;
  /**
  *  Builds path set for RocksDB to use
  *  Parameters:
  *    base: path's root
  *
  */
  // 以数据库目录为根追加路径，供 BlueStore 组装 RocksDB 的 db_paths。
  virtual void get_paths(const std::string& base, paths& res) const = 0;
  /**
  *  Dumps VSelector's state
  *
  */
  virtual void dump(std::ostream& sout) = 0;

  /**
  *  Reset VSelector's historic state
  *
  */
  virtual void reset_history(std::ostream& sout) = 0;

  /* used for sanity checking of vselector */
  virtual BlueFSVolumeSelector* clone_empty() const { return nullptr; }
  virtual bool compare(BlueFSVolumeSelector* other) { return true; };

  /**
  *  Update device total size after online expansion
  *  Parameters:
  *    dev_id: BlueFS device id (BDEV_WAL, BDEV_DB, BDEV_SLOW)
  *    new_size: new total size of the device
  *
  */
  // 在线扩容传入设备的新总字节数，不能再累加到旧容量上。
  virtual void expand_device(uint8_t dev_id, uint64_t new_size) = 0;
};

// BlueStore 与 BlueFS 共用主设备分配器，通过此上下文区分双方的占用。
struct bluefs_shared_alloc_context_t {
  // 新绑定后挂载需从空闲集合扣除重放得到的共享区段，完成后清除此标记。
  bool need_init = false;
  // 借用 BlueStore 管理的分配器，BlueFS 停用时不能自行销毁它。
  Allocator* a = nullptr;
  // 共享分配器的分配粒度以字节计，BlueFS 自选粒度分配不足时可用它重试。
  uint64_t alloc_unit = 0;

  // 只累计 BlueFS 在共享设备上占用的字节，异步丢弃完成归还时才扣减相应部分。
  std::atomic<uint64_t> bluefs_used = 0;

  // 绑定新分配器时同时重置初始化状态和占用基数。
  void set(Allocator* _a, uint64_t _au) {
    // 保存外部实例和它支持的分配单位。
    a = _a;
    alloc_unit = _au;
    // 下一次初始化需要重新核算共享区段，不能沿用上次的计数。
    need_init = true;
    bluefs_used = 0;
  }
  // 解除绑定只清除指针和粒度，重新绑定时由 set 重置其余状态。
  void reset() {
    a = nullptr;
    alloc_unit = 0;
  }
};

/*
  Class debug_point is a helper intended for inserting debug tracepoints
  in a least intrusive way.
  The intention is to minimize both visual and code footprints.

  In code, it should look like:
  debug_async_compact(1);

  Which should translate to:
  if (debug_async_compact) debug_async_compact(1);

  And in release builds be eliminated completely.
*/
template <class T>
class debug_point_t {
public:
  debug_point_t() : m_func(nullptr) {};
  debug_point_t(T&& func)
  : m_func(func) {}
  template<typename... Arg>
  void operator()(Arg... arg) { if (m_func) m_func(std::forward<Arg...>(arg...)); }
  void operator()() { if (m_func) m_func(); }
  void operator=(T&& func) { m_func = std::move(func);}
  void operator=(T& func) { m_func = func;}
private:
  T m_func;
};



// BlueFS 为 RocksDB 提供目录和文件接口，用自己的元数据日志恢复文件到块设备的映射。
class BlueFS {
public:
  // 从所属 Ceph 上下文读取写回阈值、分配和后台迁移配置。
  CephContext* cct;
  // 数组为三种常规设备及两个迁移槽位留出空间。
  static constexpr unsigned MAX_BDEV = 5;
  // 日志首选槽位，编号顺序也决定分配失败时的后继设备。
  static constexpr unsigned BDEV_WAL = 0;
  // 数据库主槽位，常规建盘时超级块也写到这里。
  static constexpr unsigned BDEV_DB = 1;
  // DB 空间不足时可回退到此槽位，常规跨设备重试到此为止。
  static constexpr unsigned BDEV_SLOW = 2;
  // 更换日志设备时先在独立槽位访问新设备。
  static constexpr unsigned BDEV_NEWWAL = 3;
  // 更换数据库设备时让新旧映射在切换前共存。
  static constexpr unsigned BDEV_NEWDB = 4;

  // 文件名后缀决定写入类别，物理设备另由分配结果决定。
  enum {
    // 尚未识别为日志或排序表的写句柄使用零值。
    WRITER_UNKNOWN,
    // 以 .log 结尾的 RocksDB 文件归入此类。
    WRITER_WAL,
    // 以 .sst 结尾的排序表归入此类。
    WRITER_SST,
  };
  void collect_alerts(osd_alert_list_t& alerts);

  // 目录、索引和打开的句柄共享文件对象，删除目录项后对象仍可能存活。
  struct File : public RefCountedObject {
    MEMPOOL_CLASS_HELPERS();

    /*
     * Envelope mode files in bluefs have a different format from normal ones. In order to not flush metadata 
     * for every write we make to data extents, we create a package/envelope around the real data 
     * that includes length of the data we want to flush and a unique stamp.
     *
     * The format on disk is:
     * legend: l = length of envelope, d = data, s = stamp
     *
     * flush 0 l==24                                     flush 1 l==4             flush 2 l==12
     * v                                                 v                        v
     * llll llll dddd dddd dddd dddd dddd dddd ssss ssss llll llll dddd ssss ssss llll llll dddd dddd dddd ssss ssss
     */
    // 每次封装写回对应一条索引，连接含头尾的文件位置和调用方看到的数据流位置。
    struct envelope_t {
      // 尾标记由文件系统标识和 inode 派生，扫描时用来识别所属文件。
      typedef struct stamp_t {
        // 磁盘上逐字节写入并比较这八个字节。
        uint8_t v[8] = {0};
      } stamp_t;
      // 头部保存本批有效载荷的字节数，不含头尾。
      typedef uint64_t envelope_len_t;
      // 从文件起点到本次长度字段的字节偏移，包含此前各批的封装开销。
      uint64_t file_offset = 0;
      // 从逻辑数据流起点到本批载荷的偏移，只累加此前的有效内容。
      uint64_t content_offset = 0; // offset of start of flush, it should be length offset
      // 从本批文件起点跳过这些字节才是载荷。
      uint32_t head_len = 0;
      // 扫描下一批时还要越过当前尾标记。
      uint32_t tail_len = 0;
      // 本批可返回给读者的字节数，决定跨封装读取的分界。
      uint64_t content_length = 0;

      // 写入预留头部和读取长度字段使用相同宽度。
      static constexpr size_t head_size() {
        return sizeof(envelope_len_t);
      }

      // 追加尾标记和扫描校验共用固定长度。
      static constexpr size_t tail_size() {
        return sizeof(stamp_t);
      }

      // 写入与恢复用相同的 UUID 和 inode 重算标记，标记不校验载荷内容。
      static stamp_t generate_stamp(uuid_d uuid, uint64_t ino) {
        stamp_t m;
        // 取出 UUID 原始字节，供前后两半逐位配对。
        const char* uuid_bytes = uuid.bytes();
        // 先将 inode 的低位混入更高位，再按固定顺序取字节。
        uint64_t hashed_ino = ino;
        hashed_ino ^= hashed_ino << 5;
        hashed_ino ^= hashed_ino << 11;
        hashed_ino ^= hashed_ino << 23;
        // use hashed ino in a endiness-agnostic way
        // U0  U1  U2  U3  U4  U5  U6  U7
        // U8  U9  U10 U11 U12 U13 U14 U15
        // H0  H1  H2  H3  H4  H5  H6  H7
        // ^   ^   ^   ^   ^   ^   ^   ^
        // m0  m1  m2  m3  m4  m5  m6  m7
        // 每轮合并 UUID 两半的同一位置与混合值的一个字节。
        for (int i = 0; i < 8; i++) {
          // 右移后写入单字节，避免依赖主机内存中的整数端序。
          m.v[i] = uuid_bytes[i] ^ uuid_bytes[8 + i] ^ (hashed_ino >> (8 * i));
        }
        // 返回的标记可在该文件的多次写回中复用。
        return m;
      }
    };

    // 日志记录的文件元数据包含编号、长度、编码与有序物理区段。
    bluefs_fnode_t fnode;
    // 目录链接数决定何时移除 inode，打开句柄持有的对象引用另计。
    int refs;
    // 序号大于稳定序号时文件仍待提交，清理后可保留非零的稳定序号。
    uint64_t dirty_seq;
    // 文件锁接口用此标记拒绝重复加锁，与下方元数据互斥锁用途不同。
    bool locked;
    // 最后一个链接移除后置位，使仍持有引用的写回或迁移跳过该文件。
    bool deleted;
    // 文件映射或需持久化的大小已变化，fsync 据此登记日志批次。
    bool is_dirty;
    // 同一挂钩随脏序号迁移，避免一个文件同时排入两条链表。
    boost::intrusive::list_member_hook<> dirty_item;

    // 打开句柄数用于写回前检查读者及后台迁移筛选写者。
    std::atomic_int num_readers, num_writers;
    // 正在执行的读取另计，最后一次解除链接会检查该计数。
    std::atomic_int num_reading;

    // 保存策略返回的逻辑分类，物理区段回退后仍按此分类记账。
    void* vselector_hint = nullptr;
    /* lock protects fnode and other the parts that can be modified during read & write operations.
       Does not protect values that are fixed
       Does not need to be taken when doing one-time operations:
       _replay, device_migrate_to_existing, device_migrate_to_new */
    // 文件锁串行化区段替换和扩展，需与目录锁嵌套时先取目录锁。
    ceph::mutex lock = ceph::make_mutex("BlueFS::File::lock");

    // 已建索引时再次打开可直接复用各批的位置。
    bool envelopes_indexed; // Before reading from enveloped file all envelopes must be located.
                             // The flag indicates whether `envelopes` is initialized.
    // 按扫描顺序保存封装边界，供逻辑读取跳过长度和尾标记。
    std::vector<envelope_t> envelopes; // Reading from enveloped file requires having indexed envelopes.
                                       // Its filled either on _replay() or when file is opened for read.
    // 写回追加此标记，恢复扫描用相同规则生成预期值。
    envelope_t::stamp_t stamp;

  private:
    FRIEND_MAKE_REF(File);
    // 新对象尚无目录链接、脏批次或打开句柄，后续由创建或重放路径登记。
    File()
      :
	refs(0),
	dirty_seq(0),
	locked(false),
	deleted(false),
	is_dirty(false),
	num_readers(0),
	num_writers(0),
	num_reading(0),
        vselector_hint(nullptr),
        envelopes_indexed(false)
      {}
    // 最后一个对象引用释放时检查句柄、在途读取和文件锁都已退出。
    ~File() override {
      // 读写句柄需先各自撤销计数。
      ceph_assert(num_readers.load() == 0);
      ceph_assert(num_writers.load() == 0);
      // 即使没有打开句柄，也不能留下执行中的读取或未解锁状态。
      ceph_assert(num_reading.load() == 0);
      ceph_assert(!locked);
    }

  public:
    // 已完成封装的文件仍含头尾，读取时同样需要转换偏移。
    bool envelope_mode() {
      return (fnode.encoding == ENVELOPE || fnode.encoding == ENVELOPE_FIN);
    }

  };
  // 强引用让文件在目录操作和后台任务之间保持存活。
  using FileRef = ceph::ref_t<File>;

  // 脏批次直接串联文件内的挂钩，链表本身不增加对象引用。
  typedef boost::intrusive::list<
      File,
      boost::intrusive::member_hook<
        File,
	boost::intrusive::list_member_hook<>,
	&File::dirty_item> > dirty_file_list_t;

  // 每个目录维护自己的文件名空间，同一 inode 还可经全局索引查找。
  struct Dir : public RefCountedObject {
    MEMPOOL_CLASS_HELPERS();

    // 透明比较允许调用者用字符串视图查找已有文件名。
    mempool::bluefs::map<std::string, FileRef, std::less<>> file_map;

  private:
    FRIEND_MAKE_REF(Dir);
    Dir() = default;
  };
  // 目录表持有强引用，查找者可在操作期间保留目录对象。
  using DirRef = ceph::ref_t<Dir>;

  // 一个写句柄维护自己的追加缓冲和各设备在途请求，文件映射由 File 共享。
  struct FileWriter {
    MEMPOOL_CLASS_HELPERS();

    // 保留文件引用直到句柄销毁，目录解除链接不会使该指针失效。
    FileRef file;
    // 返回尚未写回部分的起点，尚在缓冲中的新数据不计入此位置。
    uint64_t get_pos() {
      return pos;
    }
    // 重放结束或日志跳转后在新的块边界恢复追加。
    void set_pos(uint64_t new_pos) {
      // 缓冲必须连上次保留的尾部也已清空，否则改变基址会错写旧数据。
      ceph_assert(buffer.length() == 0);
      // 新位置按超级块记录的块大小对齐，后续可从整块起写。
      ceph_assert(p2aligned<uint32_t>(new_pos, super_block_size));
      // 同步推进写回进度与缓冲起点，使已写前缀长度为零。
      pos = new_pos;
      buffer_pos = pos;
    }
  private:
    // 文件内首个未写回字节的位置，推进它不代表设备已持久化。
    uint64_t pos = 0;          ///< offset of unflushed data
    // 连续保存需重写的旧尾部和随后追加的新字节。
    ceph::buffer::list buffer; ///< new data to write (at end of file)
                               ///  includes unaligned tail from last flush
    // 按此字节粒度补零，下一次可覆盖上次未满的末块。
    uint32_t super_block_size;
    // 缓冲首字节的文件偏移，保留旧尾部时它小于 pos。
    uint64_t buffer_pos = 0;   ///< offset of buffer in file
  public:
    // does not take into account part of `buffer` already flushed to disk
    // 计算本轮新积累的字节数，供写回阈值和封装长度判断使用。
    unsigned get_buffer_length() const {
      // 减去上次已经写过的前缀，避免把保留尾部重复计入新增内容。
      return buffer.length() - (pos - buffer_pos);
    }
    // indicates that a part of buffer has already been flushed to disk
    // 两个起点不一致表示缓冲中还有上次写回的内容。
    bool has_flushed_data() {
      return pos != buffer_pos;
    }
    // offset (in file) of `buffer` to flush
    // 实际设备写入要从缓冲首字节对应的文件位置重新映射。
    uint64_t get_flush_offset() {
      return buffer_pos;
    }
    // create bufferlist to write to disk, modify buffer
    // 按目标末端切出对齐写入数据，末块补零时保留有效尾部供下轮重写。
    ceph::bufferlist get_flush_buffer(
      CephContext* cct,
      uint64_t flush_end);
    // 连续追加原始字节时复用页对齐空间，避免反复重建对齐缓冲。
    ceph::buffer::list::page_aligned_appender buffer_appender;  //< for const char* only
    // 开始新封装时先留出连续头部，写回时再填入小端载荷长度。
    bufferlist::contiguous_filler envelope_head_filler;
  public:
    // 由打开时识别的文件类别区分 WAL 和 SST 的写入。
    int writer_type = 0;    ///< WRITER_*
    // 设备写入时传递的数据寿命提示，与卷选择提示相互独立。
    int write_hint = WRITE_LIFE_NOT_SET;

    // 同一写句柄的追加、写回和同步共用此锁，取文件锁前先固定缓冲状态。
    ceph::mutex lock = ceph::make_mutex("BlueFS::FileWriter::lock");
    // 每个已接入设备有独立异步上下文，提交与等待均按区段设备号定位。
    std::array<IOContext*,MAX_BDEV> iocv; ///< for each bdev
    // 记录自上轮刷盘以来写过的设备，跨设备文件可能同时置多个标志。
    std::array<bool, MAX_BDEV> dirty_devs;

    // 接管文件引用并按文件系统块大小设置追加缓冲。
    FileWriter(FileRef f, unsigned super_block_size)
      : file(std::move(f))
      , super_block_size(super_block_size)
      // 预留至少两个块，便于保留末块尾部后继续放下完整封装头。
      , buffer_appender(buffer.get_page_aligned_appender(
        // round up: when CEPH_PAGE_SIZE exceeds the wanted capacity this
        // must not truncate to 0 pages, or refill() allocates nothing and
        // append_hole() falls back to an unaligned buffer
        // 字节容量向上取整为页数，页大于目标容量时也能分到一页。
        p2roundup<uint64_t>(
          std::max<uint64_t>(g_conf()->bluefs_alloc_size, 2 * super_block_size),
          CEPH_PAGE_SIZE) / CEPH_PAGE_SIZE))
      , envelope_head_filler() {
      // 登记打开的写者，让回迁筛选能识别仍在写入的文件。
      ++file->num_writers;
      // 创建设备上下文前各槽为空，尚无需要刷新的设备。
      iocv.fill(nullptr);
      dirty_devs.fill(false);
      // 编号一是 BlueFS 自身的日志，单独指定中等写入寿命。
      if (file->fnode.ino == 1) {
	write_hint = WRITE_LIFE_MEDIUM;
      }
    }
    // NOTE: caller must call BlueFS::close_writer()
    // 析构负责收回异步上下文，正常关闭另由 close_writer 同步剩余数据。
    ~FileWriter() {
      // 仅在仍持有文件时撤销本句柄的写者登记。
      if (file) {
        --file->num_writers;
      }
      // 按槽位逐个回收，防止遗漏回退设备上的请求。
      for (unsigned i = 0; i < MAX_BDEV; ++i) {
        // 未接入设备没有需要等待的上下文。
        if (iocv[i]) {
          // Ensure no in-flight aio completions can still reference this
          // IOContext's aio_t objects before we free them. fsync() only
          // submits aios -- it does not guarantee they have completed --
          // so an abrupt destructor call (e.g. simulating a crash) without
          // a prior close_writer()/_drain_writer() can otherwise race with
          // KernelDevice::_aio_thread() and use-after-free the aio_t list.
          // 等待在途请求完成，避免设备完成线程访问已释放的请求对象。
          iocv[i]->aio_wait();
        }
        // 等待结束后才销毁该设备的上下文，空槽可以直接删除。
        delete iocv[i];
      }
    }

    // note: BlueRocksEnv uses this append exclusively, so it's safe
    // to use buffer_appender exclusively here (e.g., its notion of
    // offset will remain accurate).
    // RocksDB 追加的字节先复制到句柄缓冲，是否写回由外层判断。
    void append(const char *buf, size_t len) {
      // 用较宽的整数计算追加后的未写回长度。
      uint64_t l0 = get_buffer_length();
      // 限制在缓冲长度接口可表示的范围内。
      ceph_assert(l0 + len <= std::numeric_limits<unsigned>::max());
      // 沿用页对齐追加器的当前位置写入本批字节。
      buffer_appender.append(buf, len);
    }

    // 字节指针沿用相同的长度检查和追加路径，不做字符转换。
    void append(const std::byte *buf, size_t len) {
      // allow callers to use byte type instead of char* as we simply pass byte array
      append((const char*)buf, len);
    }

    // note: used internally only, for ino 1 or 0.
    // 内部日志直接接收已编码的缓冲链，调用方交出链中内容。
    void append(ceph::buffer::list& bl) {
      // 合并前按未写回长度检查总量，避免窄整数求和溢出。
      uint64_t l0 = get_buffer_length();
      ceph_assert(l0 + bl.length() <= std::numeric_limits<unsigned>::max());
      // 转移缓冲链节点，省去逐字节复制日志事务。
      buffer.claim_append(bl);
    }

    // 通过同一追加器补零，保持后续追加位置连续。
    void append_zero(size_t len) {
      uint64_t l0 = get_buffer_length();
      // 零填充也要计入未写回长度的上限。
      ceph_assert(l0 + len <= std::numeric_limits<unsigned>::max());
      buffer_appender.append_zero(len);
    }

    // 为稍后才能确定的封装头保留连续空间并返回回填位置。
    bufferlist::contiguous_filler append_hole(uint64_t len) {
      // 当前尾部放不下整个头时，不能把头拆到两个缓冲片段。
      if (buffer.get_append_buffer_unused_tail_length() < len) {
        // 此处约定非空尾部已在上次写回时留足空间。
        ceph_assert(buffer.length() == 0);
        // 从新页开始预留以维持对齐。
        buffer_appender.refill();
      }
      // 调用方持有返回的填充器，直到写回时补上长度。
      return buffer.append_hole(len);
    }

    // 计算包含待写字节的文件末端，评估日志剩余空间时需计入它。
    uint64_t get_effective_write_pos() {
      // 从缓冲起点计算，避免把已写尾部再加到 pos 上。
      return buffer_pos + buffer.length();
    }

  };

  // 顺序读维护游标和预取窗口，随机读也可以复用窗口内的字节。
  struct FileReaderBuffer {
    MEMPOOL_CLASS_HELPERS();

    // 预取首字节在文件中的偏移，目标文件偏移减去它得到缓冲内下标。
    uint64_t bl_off = 0;    ///< prefetch buffer logical offset
    // 保留本次读取及后续可能命中的数据片段。
    ceph::buffer::list bl;          ///< prefetch buffer
    // 顺序读下一次请求使用的字节位置，可独立于预取起点移动。
    uint64_t pos = 0;       ///< current logical offset
    // 补充窗口时取此值与对齐请求长度的较大者，再按区段和读上限裁剪。
    uint64_t max_prefetch;  ///< max allowed prefetch

    // 创建空窗口时指定预取目标字节数，随机打开时初值为 4096。
    explicit FileReaderBuffer(uint64_t mpf)
      : max_prefetch(mpf) {}

    // 返回窗口右侧第一个未缓存的字节位置。
    uint64_t get_buf_end() const {
      return bl_off + bl.length();
    }
    // 计算从指定文件位置起可直接读取的连续缓存长度。
    uint64_t get_buf_remaining(uint64_t p) const {
      // 仅当位置落在左闭右开的窗口中才可相减。
      if (p >= bl_off && p < bl_off + bl.length())
	return bl_off + bl.length() - p;
      // 窗口之前和末端以外都视为未命中。
      return 0;
    }

    // 顺序跳过只移动游标，是否需要重新读盘留给下次读取判断。
    void skip(size_t n) {
      pos += n;
    }

    // For the sake of simplicity, we invalidate completed rather than
    // for the provided extent
    // 这里仅检查失效请求的起点，长度不参与重叠判断。
    void invalidate_cache(uint64_t offset, uint64_t length) {
      // 起点命中就丢弃整个窗口，保留顺序读游标。
      if (offset >= bl_off && offset < get_buf_end()) {
	bl.clear();
	// 清空后不再沿用旧窗口的文件基址。
	bl_off = 0;
      }
    }
  };

  // 打开句柄时明确读边界和设备缓存策略，日志扫描与普通文件取值不同。
  struct FileReaderOpts {
    // 允许恢复扫描越过已记录的文件大小，寻找已分配区内的后续记录。
    bool ignore_eof;
    // 传给块设备的缓冲读选项，独立于句柄自己的预取窗口。
    bool buffered;
  };
  // 每次打开得到独立读状态，同一文件可被多个句柄引用。
  struct FileReader {
    MEMPOOL_CLASS_HELPERS();

    // 固定读取所用的文件对象及其元数据。
    FileRef file;
    // 预取内容和游标属于本句柄，其他打开者不会推进这里的位置。
    FileReaderBuffer buf;
    // 内部日志或封装扫描可不按普通文件大小提前截断。
    bool ignore_eof;        ///< used when reading our log file
    // 封装文件打开时禁用设备缓冲读，普通文件沿用配置。
    bool buffered;
    // 共享锁允许并行命中缓存，未命中换独占锁后须复查窗口。
    ceph::shared_mutex lock {
     ceph::make_shared_mutex(std::string(), false, false, false)
    };


    // 保存本次打开的选项，并用调用方选择的目标长度初始化预取。
    FileReader(FileRef f, uint64_t mpf, const FileReaderOpts opts)
      : file(f),
	buf(mpf),
	ignore_eof(opts.ignore_eof),
        buffered(opts.buffered) {
      // 句柄存活期间计为打开的读者，普通文件写回会检查该值。
      ++file->num_readers;
    }
    // 析构撤销打开计数，单次读取的在途计数由读路径管理。
    ~FileReader() {
      --file->num_readers;
    }
  };

  // 文件锁令牌持有被锁对象，解锁时无需再按可能已变化的路径查找。
  struct FileLock {
    MEMPOOL_CLASS_HELPERS();

    // 此引用保持锁定对象存活，锁定状态本身记录在 File 中。
    FileRef file;
    // 接管加锁路径取得的引用，后续由 unlock_file 释放令牌。
    explicit FileLock(FileRef f) : file(std::move(f)) {}
  };
private:
  PerfCounters *logger = nullptr;

  uint64_t max_bytes[MAX_BDEV] = {0};
  uint64_t max_bytes_pcounters[MAX_BDEV] = {
    l_bluefs_max_bytes_wal,
    l_bluefs_max_bytes_db,
    l_bluefs_max_bytes_slow,
    l_bluefs_max_bytes_wal,
    l_bluefs_max_bytes_db,
  };

  // cache
  // 命名空间同时按路径和 inode 建索引，重放先恢复文件再连接目录项。
  struct {
    // 创建、改名和删除在同一锁内更新两套索引，需要记日志时先取日志锁。
    ceph::mutex lock = ceph::make_mutex("BlueFS::nodes.lock");
    // 目录名定位到目录对象，再从目录内查文件名。
    mempool::bluefs::map<std::string, DirRef, std::less<>> dir_map; ///< dirname -> Dir
    // 文件编号定位到共享对象，重放增量更新时不依赖文件路径。
    mempool::bluefs::unordered_map<uint64_t, FileRef> file_map;     ///< ino -> File
  } nodes;

  // 超级块提供文件系统标识、块大小和开始重放所需的日志映射。
  bluefs_super_t super;        ///< latest superblock (as last written)
  // 记录已分配的最大文件编号，创建新文件时先递增再使用。
  uint64_t ino_last = 0;       ///< last assigned ino (this one is in use)
  // 挂载时固定新 WAL 的编码选择，已有文件仍按各自编码读取。
  bool conf_wal_envelope_mode = false; ///< conf "bluefs_wal_envelope_mode" at mount

  // 内部日志将目录操作和文件映射变化组织成可重放的事务。
  struct {
    // 保护事务组装、日志写入位置和序号分配，避免并发提交打乱重放顺序。
    ceph::mutex lock = ceph::make_mutex("BlueFS::log.lock");
    // 当前待编码事务的序号，与脏文件登记端在两把锁下同步推进。
    uint64_t seq_live = 1;   //seq that log is currently writing to; mirrors dirty.seq_live
    // 指向内部日志的写句柄，压缩切换时需要更新其映射及追加位置。
    FileWriter *writer = nullptr;
    // 暂存尚未写出的操作，提交前再合入当前批次的文件增量。
    bluefs_transaction_t t;
    // 配置启用或仍存在封装文件时，写超级块须选择支持该编码的版本。
    bool uses_envelope_mode = false; // true if any file is in envelope mode
  } log;

  // 将本轮待提交的文件和暂不能复用的区段与下一轮修改分开。
  struct {
    // 串行化文件登记、切换批次和摘取待释放区段，提交时先取日志锁再取此锁。
    ceph::mutex lock = ceph::make_mutex("BlueFS::dirty.lock");
    // 已刷盘的日志序号上界，较早完成者迟到时不能使它回退。
    uint64_t seq_stable = 0; //seq that is now stable on disk
    // 新脏文件登记到此序号，切换时不能让登记落入已经消费的批次。
    uint64_t seq_live = 1;   //seq that is ongoing and dirty files will be written to
    // map of dirty files, files of same dirty_seq are grouped into list.
    // 按序号升序清理已稳定批次，重新变脏的文件移动到新批次。
    std::map<uint64_t, dirty_file_list_t> files;
    // 按设备聚合待释放的字节区间，日志同步前仍须保留旧映射占用的空间。
    std::vector<interval_set<uint64_t>> pending_release; ///< extents to release
    // TODO: it should be examined what makes pending_release immune to
    // eras in a way similar to dirty_files. Hints:
    // 1) we have actually only 2 eras: log_seq and log_seq+1
    // 2) we usually not remove extents from files. And when we do, we force log-syncing.
  } dirty;

  // 切换日志期间需扩展的提交者释放脏表锁并等待，醒后重新检查目标序号和容量。
  ceph::condition_variable log_cond;                             ///< used for state control between log flush / log compaction
  // 异步压缩期间抑制重复发起，完成切换后才清除。
  std::atomic<bool> log_is_compacting{false};                    ///< signals that bluefs log is already ongoing compaction
  // 禁止扩展时仍可提交放得下的事务，必须扩展者在预留序号前等待。
  std::atomic<bool> log_forbidden_to_expand{false};              ///< used to signal that async compaction is in state
                                                                 ///  that prohibits expansion of bluefs log
  /*
   * There are up to 3 block devices:
   *
   *  BDEV_DB   db/      - the primary db device
   *  BDEV_WAL  db.wal/  - a small, fast device, specifically for the WAL
   *  BDEV_SLOW db.slow/ - a big, slow device, to spill over to as BDEV_DB fills
   */
  // 以设备号索引打开的块设备，未配置的槽位为空。
  std::vector<BlockDevice*> bdev;                  ///< block devices we can use
  // 文件系统级读请求等使用这些上下文，写句柄另有自己的数组。
  std::vector<IOContext*> ioc;                     ///< IOContexts for bdevs
  // 每个槽位关联一个空间分配器，共享槽位由外部管理生命周期。
  std::vector<Allocator*> alloc;                   ///< allocators for bdevs
  // 各设备默认按此字节粒度向上取整请求，共享设备另有回退粒度。
  std::vector<uint64_t> alloc_size;                ///< alloc size for each device
  // 专用设备先标出首尾候选保留区，重放排除与已有区段相交的部分后才锁定。
  std::vector<bluefs_locked_extents_t> locked_alloc;  ///< candidate extents
                                                      ///< at both dev's head and tail
                                                      ///< locked for allocations,
                                                      ///< no alloc/release reqs matching
                                                      ///< these space to be issued to allocator.


  //std::vector<interval_set<uint64_t>> block_unused_too_granular;

  // 常规设备分别绑定丢弃完成回调，使释放请求回到原分配器。
  BlockDevice::aio_callback_t discard_cb[3]; //discard callbacks for each dev

  // 独占当前选盘策略，卸载时一并释放其状态。
  std::unique_ptr<BlueFSVolumeSelector> vselector;

  // 未接入共享设备时为空，接入后借用 BlueStore 的分配上下文。
  bluefs_shared_alloc_context_t* shared_alloc = nullptr;
  // 用无效初值区分尚未绑定与合法设备零号。
  unsigned shared_alloc_id = unsigned(-1);
  // 按槽位判断是否走共享记账和外部所有权规则。
  inline bool is_shared_alloc(unsigned id) const {
    return id == shared_alloc_id;
  }
  // 共享分配失败后以实时时钟纪元秒记录冷却截止点，期间直接用共享粒度。
  std::atomic<int64_t> cooldown_deadline = 0;

  class SocketHook;
  SocketHook* asok_hook = nullptr;
  // used to trigger zeros into read (debug / verify)
  std::atomic<uint64_t> inject_read_zeros{0};

  void _init_logger();
  void _shutdown_logger();
  void _update_logger_stats();

  // 为专用设备建立空闲空间并确定各槽位分配粒度，保留外部共享分配器。
  void _init_alloc();
  // 先排空设备丢弃队列，防止回调在专用分配器销毁后仍尝试归还空间。
  void _stop_alloc();

  ///< pad ceph::buffer::list to max(block size, pad_size) w/ zeros
  // 以指定粒度和文件系统块大小中的较大值为单位，将末尾补零对齐。
  void _pad_bl(ceph::buffer::list& bl, uint64_t pad_size = 0);

  // 专用盘取容量与空闲量之差，共享盘只取 BlueFS 单独记账的字节。
  uint64_t _get_used(unsigned id) const;
  // 读取设备总字节数，未接入的槽位按零容量处理。
  uint64_t _get_block_device_size(unsigned id) const;
  // 根据设备角色预留标签或超级块所需字节，慢盘在此不另预留。
  uint64_t _get_minimal_reserved(unsigned id) const;

  // 按 inode 查找重放对象，首次出现时建立并登记空对象。
  FileRef _get_file(uint64_t ino);
  // 已持有日志锁和目录锁时减链接数，归零才撤销脏登记并延迟回收区段。
  void _drop_link_DF(FileRef f);

  // 有独立慢盘时取其槽位，否则以 DB 作为最慢设备。
  unsigned _get_slow_device_id() {
    return bdev[BDEV_SLOW] ? BDEV_SLOW : BDEV_DB;
  }
  const char* get_device_name(unsigned id);

  // 每个成功追加到文件映射的区段都可交给此回调更新选盘统计。
  typedef std::function<void(const bluefs_extent_t)> update_fn_t;
  void _update_allocate_stats(uint8_t id, const ceph::timespan& d);
  // 按字节申请区段，粒度为零时采用设备默认值，失败先撤回本次部分分配。
  // 共享盘可换粒度重试，允许回退且下一槽有分配器时再换盘，耗尽后返回负的 ENOSPC。
  // 尝试次数随递归传递，用于区分跳过缺席设备和实际分配失败后的回退。
  int _allocate(uint8_t bdev, uint64_t len,
                uint64_t alloc_unit,
		bluefs_fnode_t* node,
                update_fn_t cb = nullptr,
                size_t alloc_attempts = 0,
                bool permit_dev_fallback = true);

  /* signal replay log to include h->file in nearest log flush */
  // 持写句柄锁登记当前脏批次，已删除文件跳过，重复登记只在跨批次时移链。
  int _signal_dirty_to_log_D(FileWriter *h);
  // 普通文件按末端字节位置补足映射，分配失败在此路径触发致命错误。
  int _flush_range_F(FileWriter *h, uint64_t end); // flush up to offset 'end'
  // 重写保留尾部前先等上轮异步写完成，避免同一末块的两轮写入乱序覆盖。
  // 按区段提交本轮设备写，返回文件新增字节数，异步提交后另行等待完成。
  uint64_t _flush_data(FileWriter *h, uint64_t end, bool buffered);
  // 非强制写回受最小长度限制，可选输出标记是否进入实际写回分支。
  int _flush_F(FileWriter *h, bool force, bool *flushed = nullptr);
  // 回填载荷长度并追加尾标记后，按包含封装开销的末端写回。
  int _flush_envelope_F(FileWriter *h);
  // Truncates file to 'offset', which must be expressed in on-disk units
  // (that is, envelopes included for envelope mode files) and must not be
  // larger than the amount of data already flushed. Releases the allocations
  // that fall past the new end of file.
  // 先刷新写过的设备，再按日志、脏表、文件的顺序加锁，保留末端所在分配单元。
  int _truncate_LDF(FileWriter *h, uint64_t offset);
  // 强制写回后等待数据设备，再按脏序号同步日志，封装关闭可强制登记元数据。
  int _fsync(FileWriter *h, bool force_dirty);
  // 内部日志只写已有分配区，避免为记录自身长度而递归产生脏日志。
  uint64_t _flush_special(FileWriter *h);

// 使用 libaio 时先移出请求链，再逐设备等待完成，等待期间须保持句柄和请求对象存活。
#ifdef HAVE_LIBAIO
  void _claim_completed_aios(FileWriter *h, std::list<aio_t> *ls);
  void _wait_for_aio(FileWriter *h);  // safe to call without a lock
#endif

  // 事务组装后用编码上界和最小预留量估算扩展字节数，零表示现有空间足够。
  uint64_t _need_extend_log();
  // 用独立序号记录新增日志映射，扩展事务本身必须能写入原有空间。
  void _extend_log(uint64_t seq, uint64_t amount);
  // 同时持有日志和脏表锁时推进两个当前序号，避免新登记漏过提交。
  void _log_advance_seq_live();
  // 将指定批次的文件增量追加到当前事务，文件仍挂链直至日志稳定。
  void _consume_dirty(uint64_t seq);
  // 仅在稳定序号前进时摘除不晚于它的批次，保留后来登记的修改。
  void _clear_dirty_set_stable_D(uint64_t seq_stable);
  // 丢弃未排队时直接归还，成功排队则由设备回调归还并更新共享占用。
  void _release_pending_allocations(std::vector<interval_set<uint64_t>>& to_release);

  // 按预留序号编码并写出事务，调用方随后还需刷新日志设备。
  void _flush_and_sync_log_core(uint64_t seq);
  // 压缩时提交跳转记录并把后续追加位置移到指定字节偏移。
  int _flush_and_sync_log_jump_D(uint64_t jump_to);
  // 非零目标已稳定时直接返回，否则提交当前批次并在刷盘后交出待释放区段。
  int _flush_and_sync_log_LD(uint64_t want_seq = 0);

  // 按常规设备中的最大分配粒度保守估计事务所需空间。
  uint64_t _estimate_transaction_size(bluefs_transaction_t* t);
  // 构造初始化、日志映射和跳转记录，输出为空时仅估算编码空间。
  uint64_t _make_initial_transaction(uint64_t start_seq,
                                     bluefs_fnode_t& fnode,
                                     uint64_t expected_final_size,
                                     bufferlist* out);
  // 在目录锁下按文件和目录数量估算压缩后日志的字节数。
  uint64_t _estimate_log_size_N();
  // 排除正在压缩的情况后，同时检查当前大小和相对估算大小的比值。
  bool _should_start_compact_log_L_N();

  // 迁移时组合这些位标记，把暂用设备号转换为下次挂载使用的布局。
  enum {
    // 旧 DB 槽位退出，新 DB 可接替其编号。
    REMOVE_DB = 1,
    // 移除旧 WAL 映射后允许新 WAL 接替原编号。
    REMOVE_WAL = 2,
    // 撤去独立 DB 后把原慢盘区段改记为 DB。
    RENAME_SLOW2DB = 4,
    // 新增独立 DB 后将原 DB 区段改记为慢盘。
    RENAME_DB2SLOW = 8,
  };
  // 遍历存活文件和目录生成完整快照，按迁移标志改写区段设备号。
  void _compact_log_dump_metadata_NF(bluefs_transaction_t *t,
				     int flags,
				     uint64_t capture_before_seq);

  // 同步压缩沿用布局重写路径，将当前元数据写入替代日志。
  void _compact_log_sync_LNF_LD();
  // 异步压缩用跳转保留并发追加的日志尾部，切换期间暂时禁止扩展。
  void _compact_log_async_LD_LNF_D();

  // 分开指定超级块落点、日志当前写入设备和切换后编号，迁移可禁止分配回退。
  void _rewrite_log_and_layout_sync_LNF_LD(bool permit_dev_fallback,
				    int super_dev,
				    int log_dev,
				    int new_log_dev,
				    int flags,
				    std::optional<bluefs_layout_t> layout);

  //void _aio_finish(void *priv);

  // 取走句柄的脏设备标志，异步模式下先等请求完成再刷新这些设备。
  void _flush_bdev(FileWriter *h, bool check_mutex_locked = true);
  // 元数据同步或布局切换时刷新已接入设备，跳过 BlueFS 用量为零的慢盘。
  void _flush_bdev();  // this is safe to call without a lock
  // 使用已摘出的标志快照逐盘刷新，无需再访问写句柄。
  void _flush_bdev(std::array<bool, MAX_BDEV>& dirty_bdevs);  // this is safe to call without a lock

  // 把逻辑偏移转成各封装的载荷位置，跨批读取时跳过中间的头尾。
  int64_t _read_envmode(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    size_t len,      ///< [in] this many bytes
    ceph::buffer::list *outbl,   ///< [out] optional: reference the result here
    char *out);      ///< [out] optional: or copy it here
  // 扫描已分配区域重建索引和内容长度，已完结文件达到记录大小后停止。
  void _envmode_index_file(
    FileRef file);
  // 返回目标位置在本批内的剩余字节数，恰到内容末端返回零，越过末端返回负一。
  int _envmode_seek_to(
    FileReader *h,         ///< [in] wal-file to read
    uint64_t off,          ///< [in] offset in wal datastream
    File::envelope_t* fl);///< [out] set wal envelope params
  // 读取长度和相应位置的尾标记，标记不匹配时报告该批校验失败。
  bool _read_envelope(
    FileReader *h,         ///< [in] wal-file to read
    uint64_t file_ofs,     ///< [in] offset to expect envelope
    uint64_t env_ofs,      ///< [in] respective offset in wal datastream
    File::envelope_t* fl);///< [out] set wal envelope params
  // 根据预取窗口和区段边界读文件，可返回缓冲链、复制到目标或仅预取。
  int64_t _read(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    size_t len,      ///< [in] this many bytes
    ceph::buffer::list *outbl,   ///< [out] optional: reference the result here
    char *out);      ///< [out] optional: or copy it here
  // 随机读优先复用预取内容，未命中部分按区段交由设备读取。
  int64_t _read_random(
    FileReader *h,   ///< [in] read from here
    uint64_t offset, ///< [in] offset
    uint64_t len,    ///< [in] this many bytes
    char *out);      ///< [out] optional: or copy it here

  // 从 DB 槽位读超级块并核对 CRC，校验不符返回负的 EIO。
  int _open_super();
  // 按封装兼容性选择版本，将超级块及校验值写到指定设备。
  int _write_super(int dev);
  // 重放可按分配或释放方向更新块位图，检查区段占用冲突。
  int _check_allocations(const bluefs_fnode_t& fnode,
    boost::dynamic_bitset<uint64_t>* used_blocks,
    bool is_alloc, //true when allocating, false when deallocating
    const char* op_name);
  // 检查区段偏移和长度是否满足给定分配粒度。
  int _verify_alloc_granularity(
    __u8 id, uint64_t offset, uint64_t length,
    uint64_t alloc_unit,
    const char *op);
  // 挂载时实际应用日志操作，恢复文件映射、目录链接及日志末端。
  int _replay(bool noop, bool to_stdout = false); ///< replay journal

  // 为每个已打开设备创建写句柄私有的异步上下文。
  FileWriter *_create_writer(FileRef f);
  // 逐设备等待写句柄的在途请求完成，保证随后可回收上下文。
  void _drain_writer(FileWriter *h);
  // 内部句柄在调用方完成写回后排空并销毁，此处不再追加事务。
  void _close_writer(FileWriter *h);

  // always put the super in the second 4k block.  FIXME should this be
  // block size independent?
  // 超级块从设备起点后 4096 字节开始，避开首块。
  unsigned get_super_offset() {
    return 4096;
  }
  // 超级块读写固定占用 4096 字节，与普通文件分配粒度分开。
  unsigned get_super_length() {
    return 4096;
  }
  void _maybe_check_vselector_LNF() {
    if (cct->_conf->bluefs_check_volume_selector_often) {
      _check_vselector_LNF();
    }
  }

public:
  // 按最大槽位数准备设备数组和待释放集合，并绑定常规设备丢弃回调。
  BlueFS(CephContext* cct);
  // 等待文件系统级请求后关闭设备，最后回收对应上下文。
  ~BlueFS();

  // the super is always stored on bdev 0
  // 常规建盘将初始日志映射写入 BDEV_DB 的超级块，该槽位编号为一。
  int mkfs(uuid_d osd_uuid, const bluefs_layout_t& layout);
  // 读超级块并重放日志，再从空闲集合扣除已占区段，重放失败时停用分配器。
  int mount();
  // 旧超级块没有布局记录时放行，已有记录与当前布局冲突时返回负的 EIO。
  int maybe_verify_layout(const bluefs_layout_t& layout) const;
  // 卸载先同步元数据，再清理待释放集合和索引，避免下次挂载重复释放。
  void umount(bool avoid_compact = false);
  // 新 DB 或 WAL 先使用临时槽位，重写日志和布局时切换到正式编号。
  int prepare_new_device(int id, const bluefs_layout_t& layout);
  
  int log_dump();
  int super_dump();

  void collect_metadata(std::map<std::string,std::string> *pm, unsigned skip_bdev_id);
  void get_devices(std::set<std::string> *ls);
  // 返回指定槽位默认的分配字节粒度，共享盘实际重试粒度可能更小。
  uint64_t get_alloc_size(int id) {
    return alloc_size[id];
  }
  int fsck();

  // 文件仍有非目标区段时分批改写整份映射，成功同步元数据后才释放旧区段。
  int migrate_file(
    CephContext *cct,
    FileRef file_ref,
    int from_bdev,
    int to_bdev
  );
  // 将来源集合中的区段迁往新增设备，切换时需把临时编号改成正式编号。
  int device_migrate_to_new(
    CephContext *cct,
    const std::set<int>& devs_source,
    int dev_target,
    const bluefs_layout_t& layout);
  // 使用已有设备接收来源区段，并将调整后的布局写入超级块。
  int device_migrate_to_existing(
    CephContext *cct,
    const std::set<int>& devs_source,
    int dev_target,
    const bluefs_layout_t& layout);
  // 将封装 WAL 重写为普通文件，再更新持久化格式。
  int revert_wal_to_plain();

  // 汇总所有槽位中归属于 BlueFS 的已用字节。
  uint64_t get_used();
  // 从共享设备总量减去空闲量和 BlueFS 用量，未接入时返回零。
  int64_t get_used_non_bluefs();
  // 查询槽位对应的设备容量，供构造选盘策略时使用。
  uint64_t get_block_device_size(unsigned id);
  // 查询已初始化分配器的空闲字节，共享设备的空闲池也供 BlueStore 使用。
  uint64_t get_free(unsigned id);
  // 按指定设备返回 BlueFS 占用，缺少分配器时为零。
  uint64_t get_used(unsigned id);
  // 专用设备合计头尾锁定区与最小预留，共享设备在此返回零。
  uint64_t get_full_reserved(unsigned id);
  void dump_perf_counters(ceph::Formatter *f);

  void dump_block_extents(std::ostream& out);

  /// get current extents that we own for given block device
  // 持目录锁遍历文件映射，将匹配设备的物理字节偏移和长度传给回调。
  void foreach_block_extents(
    unsigned id,
    std::function<void(uint64_t, uint32_t)> cb);

  // 目录必须存在，overwrite 为真时复用已有映射且文件须存在，为假时新建或清空旧文件。
  int open_for_write(
    std::string_view dir,
    std::string_view file,
    FileWriter **h,
    bool overwrite);

  // 查找失败返回负的 ENOENT，成功时按随机或顺序模式设置预取并按需构建封装索引。
  int open_for_read(
    std::string_view dir,
    std::string_view file,
    FileReader **h,
    bool random = false);


  // 关闭封装文件时标记完结并强制登记，再同步、排空请求并销毁写句柄。
  void close_writer(FileWriter *h);

  // 两个目录都须存在，目标重名时先移除旧目标链接，再记录新链接和源名删除。
  int rename(std::string_view old_dir, std::string_view old_file,
	     std::string_view new_dir, std::string_view new_file);

  // 根目录列出目录名，指定目录列出文件名，两者均附加当前及上级目录项。
  int readdir(std::string_view dirname, std::vector<std::string> *ls);

  // 锁定文件返回负的 EBUSY，成功解除最后一个链接后区段进入待释放集合。
  int unlink(std::string_view dirname, std::string_view filename);
  // 在日志锁和目录锁内创建目录并记录操作，重名返回负的 EEXIST。
  int mkdir(std::string_view dirname);
  // 仅删除空目录，仍有文件时返回负的 ENOTEMPTY。
  int rmdir(std::string_view dirname);

  // 按 WAL、DB、慢盘的顺序查询首个可用设备是否为旋转介质。
  bool wal_is_rotational();
  // 无 DB 设备时以慢盘的介质属性回答。
  bool db_is_rotational();

  // 在目录锁下检查目录表，结果只反映检查当时的状态。
  bool dir_exists(std::string_view dirname);
  // 可分别请求大小和修改时间，封装文件对外报告不含头尾的内容字节数。
  int stat(std::string_view dirname, std::string_view filename,
	   uint64_t *size, utime_t *mtime);

  // 在已有目录中按需创建锁文件，重复锁定返回负的 ENOLCK。
  int lock_file(std::string_view dirname, std::string_view filename, FileLock **p);
  // 在目录锁下清除文件锁定标记并销毁令牌，文件本身仍保留。
  int unlock_file(FileLock *l);

  // 恢复配置允许压缩时，根据同步压缩开关选择日志重写方式。
  void compact_log();

  /// sync any uncommitted state to disk
  // 有待提交事务或脏文件时先刷设备再同步日志，参数为真仅跳过后续压缩检查。
  void sync_metadata(bool avoid_compact);

  // 接收 BlueStore 构造的策略，后续挂载重放用它重建用量。
  void set_volume_selector(BlueFSVolumeSelector* s) {
    // 转交给独占指针管理，替换时释放此前的策略。
    vselector.reset(s);
  }
  void dump_volume_selector(std::ostream& sout) {
    ceph_assert(vselector);
    vselector->dump(sout);
  }
  void reset_volume_selector(std::ostream& sout) {
    ceph_assert(vselector);
    vselector->reset_history(sout);
  }
  // 在线配置变化时让当前策略重新计算选盘参数。
  void update_volume_selector_from_config() {
    // 更新前必须已有策略实例。
    ceph_assert(vselector);
    // 传入当前文件系统上下文，按最新预留配置计算可借用容量。
    vselector->update_from_config(cct);
  }
  // 为 RocksDB 构造路径及目标容量，具体路径数由策略决定。
  void get_vselector_paths(const std::string& base,
                           BlueFSVolumeSelector::paths& res) const {
    // 只有完成策略安装后才能生成路径。
    ceph_assert(vselector);
    // 将调用方的根路径和结果容器直接交给策略填充。
    return vselector->get_paths(base, res);
  }

  // 打开设备失败即销毁新实例，传共享上下文时取消独占打开，trim 为真会尝试整盘丢弃。
  int add_block_device(unsigned bdev, const std::string& path, bool trim,
                       bluefs_shared_alloc_context_t* _shared_alloc = nullptr);
  // 查询指定设备是否支持 BlueStore 设备标签。
  bool bdev_support_label(unsigned id);
  // 借用已登记设备的指针，越界或槽位未接入时返回空指针。
  BlockDevice* get_block_device(unsigned bdev) const;

  // 仅将新旧容量之间按分配单位完整对齐的区间加入空闲池，再刷新选盘配置。
  void expand_device(unsigned devid, uint64_t new_size, uint64_t old_size);

  // handler for discard event
  // 设备完成丢弃后按原槽位归还区段，共享盘同步扣除 BlueFS 占用。
  void handle_discard(unsigned dev, interval_set<uint64_t>& to_release);

  // 默认可暂存不足阈值的数据，强制写回也不代替 fsync 的设备和日志同步。
  void flush(FileWriter *h, bool force = false);

  // RocksDB 追加入口按批限制缓冲大小，达到阈值时在写句柄锁下提交写回。
  void append_try_flush(FileWriter *h, const char* buf, size_t len);
  // 普通文件写至请求末端，封装文件忽略区间并写出当前整批。
  void flush_range(FileWriter *h, uint64_t offset, uint64_t length);
  // 串行化同一写句柄的同步，数据设备刷新后再等待需要提交的元数据批次。
  int fsync(FileWriter *h);
  // 以调用方可见的字节位置读取，返回实际读取量。
  int64_t read(FileReader *h, uint64_t offset, size_t len,
	   ceph::buffer::list *outbl, char *out) {
    // no need to hold the global lock here; we only touch h and
    // h->file, and read vs write or delete is already protected (via
    // atomics and asserts).
    // 封装文件的逻辑偏移不包含各次写回的头尾。
    if (h->file->envelope_mode()) {
      // 借助索引逐批转换位置，只返回载荷。
      return _read_envmode(h, offset, len, outbl, out);
    }
    // 普通文件可直接按文件偏移查预取窗口和区段映射。
    return _read(h, offset, len, outbl, out);
  }
  // 随机访问文件把指定范围直接读到调用者提供的连续内存中。
  int64_t read_random(FileReader *h, uint64_t offset, size_t len,
		  char *out) {
    // no need to hold the global lock here; we only touch h and
    // h->file, and read vs write or delete is already protected (via
    // atomics and asserts).
    // 此入口直接走随机读路径，不执行上方的封装偏移转换。
    return _read_random(h, offset, len, out);
  }
  // 在文件锁下从文件偏移定位设备缓存，句柄预取窗口另行失效。
  void invalidate_cache(FileRef f, uint64_t offset, uint64_t len);
  // 只为超出现有分配末端的部分补空间，不增加文件大小，失败向上传递分配错误。
  int preallocate(FileRef f, uint64_t offset, uint64_t len);
  // 先写回缓冲再缩短文件，封装模式仅接受零或当前内容末端。
  int truncate(FileWriter *h, uint64_t offset);
  // Releases the space that preallocate() has reserved for the file but that
  // has not been written to. To be called when the file is done growing.
  // 以写回后的磁盘长度为截断点，回收未用预分配尾部且保留末块对齐空间。
  int truncate_unused(FileWriter *h);

  // 遍历空闲区间，仅累加按给定粒度对齐后仍可整块使用的字节数。
  uint64_t probe_alloc_avail(int dev, uint64_t alloc_size);

  /// test purpose methods
  const PerfCounters* get_perf_counters() const {
    return logger;
  }
  uint64_t debug_get_dirty_seq(FileWriter *h);
  bool debug_get_is_dev_dirty(FileWriter *h, uint8_t dev);
  debug_point_t<std::function<void(uint32_t)>> tracepoint_async_compact;
  void trim_free_space(const std::string& type, std::ostream& outss);
  debug_point_t<std::function<void()>> unittest_inject_delay;

private:
  // Wrappers for BlockDevice::read(...) and BlockDevice::read_random(...)
  // They are used for checking if read values are all 0, and reread if so.
  // 顺序读发现可疑零块时重读原区间，采用第二次结果并向上传递设备错误。
  int _read_and_check(uint8_t ndev, uint64_t off, uint64_t len,
	   ceph::buffer::list *pbl, IOContext *ioc, bool buffered);
  // 随机读在调用方缓冲中检查可疑零值，必要时再次向设备读取。
  int _read_random_and_check(uint8_t ndev, uint64_t off, uint64_t len, char *buf, bool buffered);

  // 设备偏移已经过文件映射转换，将读取结果写入缓冲链。
  int _bdev_read(uint8_t ndev, uint64_t off, uint64_t len,
    ceph::buffer::list* pbl, IOContext* ioc, bool buffered);
  // 直接按物理字节偏移调用块设备随机读，结果写入连续内存。
  int _bdev_read_random(uint8_t ndev, uint64_t off, uint64_t len, char* buf, bool buffered);

  /// test and compact log, if necessary
  // 写回或同步后按配置和日志膨胀程度决定是否发起压缩。
  void _maybe_compact_log_LNF_NF_LD_D();
  // 启用恢复且重放短读时，尝试从后续日志区段描述中找回缺失数据。
  int _do_replay_recovery_read(FileReader *log,
			       size_t log_pos,
			       size_t read_offset,
			       size_t read_len,
			       bufferlist* bl);
  void _check_vselector_LNF();
  // 将指定 WAL 的逻辑内容复制到普通编码的临时文件，关闭后改回原名。
  int revert_wal_to_plain(
    const std::string& dir,
    const std::string& name
  );

  // 一轮清理结束后由动作值决定下一轮等待方式或是否退出。
  enum class SpillOverCleanerAction {
    // 按本轮耗时与配置的工作占比计算等待时间，再处理后续候选。
    CONTINUE,
    // 暂无候选时按空闲间隔等待，避免持续扫描目录。
    SLEEP,
    // 策略要求退出时跳出循环，由线程入口清除启动状态。
    DONE
  };

  // 清理线程负责调度，具体策略负责选择文件并推进一次迁移。
  struct SpilloverCleanerLogic {
    // 允许通过策略基类释放派生对象中的候选文件引用。
    virtual ~SpilloverCleanerLogic() = default;
    // 保存供线程识别的策略名称，字符串存储须覆盖策略生命周期。
    const char* const name;
    // 构造时只保存名称指针，默认策略传入字符串常量。
    explicit SpilloverCleanerLogic(const char* n) : name(n) {}
    // 线程在控制锁外调用一次，返回值决定等待多久或结束循环。
    virtual SpillOverCleanerAction advance(
      BlueFS* fs
    ) = 0;
    virtual void dump_history(Formatter* f) = 0;
    virtual void dump_plan(Formatter* f) = 0;
  };

  // BlueFS 持有后台清理线程，关闭文件系统前需停止并等待它退出。
  struct SpilloverCleanerThread : public Thread {
  public:
    // 保存所属实例，供工作循环读取配置和调用文件迁移。
    explicit SpilloverCleanerThread(BlueFS* fs)
      : bluefs(fs) {}
    // 入口先发布启动状态，每轮检查停止请求后再执行策略。
    void* entry() override;
    // 启用清理时创建一个工作线程，重复启用沿用现有线程。
    void init() {
      // 在控制锁内检查并登记创建状态，入口也用此锁发布已启动信号。
      std::lock_guard l(lock);
      // 已发起创建时即使入口尚未运行也不能重复创建。
      if (created) {
        return;
      }
      // 再次启动前撤销上一轮停止请求。
      stop = false;
      // 默认策略扫描慢盘区段并尝试把所在文件迁回 DB。
      logic = std::make_shared<RebalanceToDB>();
      // 启动入口后仍持有控制锁，直到创建状态登记完毕。
      create("bluefs_splctr");
      // 此标记表示已创建，入口真正开始执行另由 start 通知。
      created = true;
    }
    // 请求停止并等待线程收尾，避免它继续访问卸载中的文件系统。
    void shutdown() {
      {
        // 使用可临时释放的锁，以便等待时入口能发布状态。
        std::unique_lock l(lock);
        // 没有已创建的线程时无需发送停止请求或等待退出。
        if (!created) {
          return;
        }
        // 创建和进入工作循环分两步，醒来后仍需复查入口是否已启动。
        while (!start) {
          // 等待期间释放控制锁，入口置位并通知后再重新获得锁。
          cond.wait(l);
        }
        // 工作循环在轮次之间检查停止标志，当前迁移不会被此赋值打断。
        stop = true;
        // 唤醒可能正在等待空闲间隔或限速间隔的线程。
        cond.notify_all();
      }
      // 离开锁作用域再等待退出，入口收尾还需同一把锁清除状态。
      join();
    }

    // 替换后续工作使用的策略并通知等待中的线程。
    void update_logic(std::shared_ptr<SpilloverCleanerLogic> logic_)
    {
      // 控制锁串行化策略替换和启停操作，工作循环调用 advance 时不持此锁。
      std::lock_guard l(lock);
      // 将传入的共享引用移入线程成员。
      logic = std::move(logic_);
      // 提醒正在定时等待的线程重新进入工作循环。
      cond.notify_all();
    }
    void dump(Formatter* f) {
      std::lock_guard l(lock);
      if (logic) {
        logic->dump_history(f);
        logic->dump_plan(f);
      }
    }
  private:
    // 借用所属 BlueFS 实例，线程退出前该实例必须保持有效。
    BlueFS* bluefs;
    // 保护创建、入口启动和请求停止三个状态之间的转换。
    ceph::mutex lock = ceph::make_mutex("SpilloverCleanerThread::lock");
    // 既用于启动握手，也用于可由通知提前结束的定时等待。
    ceph::condition_variable cond;

    // 由关闭方置位，线程在下一轮工作前检查。
    bool stop = false;
    // 入口运行后置位，退出收尾时清除。
    bool start = false;
    // 从发起创建到入口收尾保持为真，防止重复启动。
    bool created = false;

    // 保留当前清理策略及其跨轮次扫描进度。
    std::shared_ptr<SpilloverCleanerLogic> logic;
  } spillover_cleaner_thread;

  // 当前候选耗尽后重新扫描目录，每轮最多取一个含慢盘区段的文件。
  struct RebalanceToDB : public SpilloverCleanerLogic {
    // 保存扫描时的路径与文件强引用，迁移时仍须检查对象是否已删除。
    std::vector<std::pair<std::string, FileRef>> pending;
    // 记录因仍有写者而跳过的路径及当时写者数，下次扫描时清空。
    std::vector<std::pair<std::string, int>> skipped;
    // 记录最近一轮全目录扫描开始的时刻。
    utime_t last_scan_time;
    // 按完成顺序保存迁移记录，超过上限时淘汰最早一条。
    std::deque<std::string> history;
    // 限制长期运行的清理线程最多保留一百条记录。
    static constexpr size_t max_history = 100;
    // 指向下一项候选，取出后即推进，跳过的文件留到后续扫描再考虑。
    size_t idx = 0;
    // 为默认回迁策略提供生命周期固定的名称。
    RebalanceToDB()
      : SpilloverCleanerLogic("RebalanceToDB") {}
    // 无候选时请求空闲等待，有写者时通常跳过，路径以 /MANIFEST 结尾时例外。
    SpillOverCleanerAction advance(
      BlueFS* fs
    ) override;
    void dump_history(Formatter* f) override;
    void dump_plan(Formatter* f) override;
    void append_entry(const std::string& path,
      uint64_t size,
      uint64_t migrated,
      int from_bdev,
      int to_bdev);
  };
public:
  // BlueStore 启用溢出清理时从此处启动后台线程。
  void spillover_cleaner_start()
  {
    // 由线程对象在控制锁下判断是否已经创建。
    spillover_cleaner_thread.init();
  }
  // 禁用清理或关闭存储时等待后台工作退出。
  void spillover_cleaner_stop()
  {
    // 停止并等待完成后，调用方才可继续拆除依赖资源。
    spillover_cleaner_thread.shutdown();
  }
  // 将运行中收到的清理开关变化应用到线程生命周期。
  void update_spillover_cleaner_from_config()
  {
    // 开关启用时确保线程已创建。
    if(cct->_conf->bluefs_spillover_cleaner) {
      spillover_cleaner_start();
    } else {
      // 关闭时唤醒等待者并同步等待退出。
      spillover_cleaner_stop();
    }
  }
  void dump_spillover_cleaner_stats(Formatter* f) {
    f->open_object_section("spillover_cleaner_stats");
    spillover_cleaner_thread.dump(f);
    f->close_section();
  }
};

// 固定策略直接把设备号编码为提示，目录后缀和设备容量决定首次分配位置。
class OriginalVolumeSelector : public BlueFSVolumeSelector {
  // WAL 容量为零时，普通 .wal 目录不选专用日志盘。
  uint64_t wal_total;
  // DB 目标容量以字节计，也用作缺少慢盘时的路径容量占位值。
  uint64_t db_total;
  // 慢盘容量非零时才把 .slow 目录映射到慢盘。
  uint64_t slow_total;

public:
  // 保存上层提供的三个容量预算，路径生成时沿用这些值。
  OriginalVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total)
    : wal_total(_wal_total), db_total(_db_total), slow_total(_slow_total) {}

  // 此策略不根据预留比例动态调整设备偏好。
  void update_from_config(CephContext* cct) override {}
  // 内部日志提示直接编码 WAL 槽位零，因此此策略允许空指针值表示 WAL。
  void* get_hint_for_log() const override;
  // 目录默认使用 DB，对应设备可用时再按 .wal 或 .slow 后缀改选。
  void* get_hint_by_dir(std::string_view dirname) const override;

  // 固定映射不依赖新区段的实际占用。
  void add_usage(void* hint, const bluefs_extent_t& extent) override {
    // do nothing
    return;
  }
  // 释放物理区段也不会改变目录到设备的映射。
  void sub_usage(void* hint, const bluefs_extent_t& extent) override {
    // do nothing
    return;
  }
  // 文件增长和新增文件不会改变固定路径预算。
  void add_usage(void*, uint64_t, bool) override {
    // do nothing
    return;
  }
  // 文件缩短或删除无需维护逻辑层计数。
  void sub_usage(void*, uint64_t, bool) override {
    // do nothing
    return;
  }

  // 将提示还原为设备号，设备不存在时交给分配路径决定能否回退。
  uint8_t select_prefer_bdev(void* hint) override;
  // 输出根路径与慢盘路径，缺少慢盘时仍给第二条路径非零目标值。
  void get_paths(const std::string& base, paths& res) const override;
  void dump(std::ostream& sout) override;

  void reset_history(std::ostream& sout) override {
    // do nothing
    return;
  }

  // 以扩容后的总字节数覆盖对应角色的容量。
  void expand_device(uint8_t dev_id, uint64_t new_size) override {
    // 只更新正式设备槽位，临时迁移编号不参与路径选择。
    switch (dev_id) {
    case BlueFS::BDEV_WAL:
      // 更新后可据此判断是否有独立 WAL 容量。
      wal_total = new_size;
      break;
    case BlueFS::BDEV_DB:
      // 根路径下次生成时使用新 DB 容量。
      db_total = new_size;
      break;
    case BlueFS::BDEV_SLOW:
      // 慢盘路径及后缀选择改用扩容后的值。
      slow_total = new_size;
      break;
    default:
      // 其他编号保持原有预算。
      break;
    }
  }
};

// 沿用固定选盘规则，只改变向 RocksDB 提供的路径集合。
class FitToFastVolumeSelector : public OriginalVolumeSelector {
public:
  // 将设备预算交给基类，目录提示仍由基类解释。
  FitToFastVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total)
    : OriginalVolumeSelector(_wal_total, _db_total, _slow_total) {}

  // 仅给出根路径，唯一末路径的容量占位值不限制实际分配。
  void get_paths(const std::string& base, paths& res) const override;
};

// 将文件的逻辑归属与物理设备分开记账，用历史峰值约束慢层借用 DB 空间。
class RocksDBBlueFSVolumeSelector : public BlueFSVolumeSelector
{
  // 第一维索引设备，第二维索引逻辑类别，两个维度都留有汇总位置。
  template <class T, size_t MaxX, size_t MaxY>
  class matrix_2d {
    // 连续保存固定数量的计数单元，调用方用原子整数分别更新。
    T values[MaxX][MaxY];
  public:
    // 初始化时清空明细和汇总，尚未重放的用量从零开始。
    matrix_2d() {
      clear();
    }
    // 返回可更新的单元引用，供增减当前值或更新峰值。
    T& at(size_t x, size_t y) {
      // 先验证设备行，再验证逻辑类别列，避免越界写入相邻统计。
      ceph_assert(x < MaxX);
      ceph_assert(y < MaxY);

      return values[x][y];
    }
    // 只读选盘计算也按相同坐标取得单元。
    const T& at(size_t x, size_t y) const {
      // 查询同样不能超过包含汇总项在内的两个维度。
      ceph_assert(x < MaxX);
      ceph_assert(y < MaxY);

      return values[x][y];
    }
    // 返回设备维度长度，末行另存按文件大小统计的用量。
    size_t get_max_x() const {
      return MaxX;
    }
    // 返回类别维度长度，末列另存每台设备的合计。
    size_t get_max_y() const {
      return MaxY;
    }
    // 整表清零，重置历史时只对峰值表执行。
    void clear() {
      memset(values, 0, sizeof(values));
    }
  };

  // 这里的层表示文件用途，和 RocksDB 按容量递增的数字层级分别计算。
  enum {
    // use 0/nullptr as unset indication
    // 从一开始编码提示，转成数组下标时统一减去首值。
    LEVEL_FIRST = 1,
    // BlueFS 元数据日志与 RocksDB 的 WAL 各自记账。
    LEVEL_LOG = LEVEL_FIRST, // BlueFS log
    // 记录 .wal 目录的数据，即使实际分配回退到 DB 也保留此分类。
    LEVEL_WAL,
    // 普通目录默认归入数据库层。
    LEVEL_DB,
    // .slow 目录的数据在预算允许时也可以落到 DB。
    LEVEL_SLOW,
    // 此哨兵减去首值即为汇总列下标。
    LEVEL_MAX
  };
  // add +1 row for per-level actual (taken from file size) total
  // add +1 column for corresponding per-device totals
  // 设备行按分配字节计，附加行按文件大小计，两者不能相加当作总占用。
  typedef matrix_2d<std::atomic<uint64_t>, BlueFS::MAX_BDEV + 1, LEVEL_MAX - LEVEL_FIRST + 1> per_level_per_dev_usage_t;

  // 选盘时查看慢层当前已在 DB 占用多少物理空间。
  per_level_per_dev_usage_t per_level_per_dev_usage;
  // file count per level, add +1 to keep total file count
  // 按逻辑类别维护文件数，最后一个元素保存各类别的总数。
  std::atomic<uint64_t> per_level_files[LEVEL_MAX - LEVEL_FIRST + 1] = { 0 };

  // Note: maximum per-device totals below might be smaller than corresponding
  // perf counters by up to a single alloc unit (1M) due to superblock extent.
  // The later is not accounted here.
  // 历史表与当前表坐标一致，释放区段时保留峰值供后续估算。
  per_level_per_dev_usage_t per_level_per_dev_max;

  // 按逻辑类别保存容量预算，内部日志没有独立预算。
  uint64_t l_totals[LEVEL_MAX - LEVEL_FIRST];
  // 允许慢层借用 DB 的静态字节上限，零表示不借用。
  uint64_t db_avail4slow = 0;
  // 用写缓冲大小与数量的乘积估算第零层空间。
  uint64_t level0_size = 0;
  // 从此字节数起算第一个非零层的容量。
  uint64_t level_base = 0;
  // 逐层乘以该系数估算下一层容量。
  uint64_t level_multiplier = 0;
  // 只有启用额外空间策略时才计算慢层可借用额度。
  bool new_pol = false;
  // 按层推算时记录候选层号，显式指定预留量时置零。
  size_t extra_level = 0;
  // 区分保持原有偏好和允许慢层借用部分 DB 容量两种策略。
  enum {
    OLD_POLICY,
    USE_SOME_EXTRA
  };

public:
  // 接收 BlueStore 提供的容量预算及 RocksDB 层级参数，预留额度随后按配置计算。
  RocksDBBlueFSVolumeSelector(
    uint64_t _wal_total,
    uint64_t _db_total,
    uint64_t _slow_total,
    uint64_t _level0_size,
    uint64_t _level_base,
    uint64_t _level_multiplier,
    bool _new_pol) {

    // 内部日志与 WAL 共用首选设备，内部日志预算槽位留零。
    l_totals[LEVEL_LOG - LEVEL_FIRST] = 0; // not used at the moment
    // 将三个设备预算存到各自逻辑类别位置，和物理设备编号分开。
    l_totals[LEVEL_WAL - LEVEL_FIRST] = _wal_total;
    l_totals[LEVEL_DB - LEVEL_FIRST] = _db_total;
    l_totals[LEVEL_SLOW - LEVEL_FIRST] = _slow_total;

    // 保留第零层、基准层及增长倍数，以便扩容或配置变化后重新推算。
    level0_size = _level0_size;
    level_base = _level_base;
    level_multiplier = _level_multiplier;

    // 保存是否允许借用，旧策略无需执行后续层级计算。
    new_pol = _new_pol;
  }

  // 按当前 DB 容量重新计算慢层可用上限，显式预留字节数优先。
  void update_from_config(CephContext* cct) override
  {
    // 旧策略一直使用初始的零额度，跳过预留计算。
    if (!new_pol) {
      return;
    }

    // 清除上一次计算结果，避免切换预留方式后沿用旧层号。
    db_avail4slow = 0;
    extra_level = 0;
    // 自动估算时按此比例为当前层保留容量。
    double reserved_factor =
      cct->_conf->bluestore_volume_selection_reserved_factor;
    // 非零值表示直接指定 DB 需保留的总字节数。
    uint64_t reserved = cct->_conf->bluestore_volume_selection_reserved;

    // 从预算表读取 DB 总量，此处尚未扣除历史占用。
    auto db_total = l_totals[LEVEL_DB - LEVEL_FIRST];
    // Calculating how much extra space is available at DB volume.
    // Depending on the presence of explicit reserved size specification it might be either
    // * DB volume size - reserved
    // or
    // * DB volume size - sum_max_level_size(0, L-1) - max_level_size(L) * reserved_factor
    // 未指定固定字节数时，逐层寻找容量阈值。
    if (!reserved) {
      // 初始已计入第零层，当前层从基准容量开始。
      uint64_t prev_levels = level0_size;
      uint64_t cur_level = level_base;
      // 当前层从第一层起算，循环内推进到待考察的下一层。
      extra_level = 1;
      // 每轮将更高一层也计入需求，直到达到或超过 DB 预算。
      do {
        // 按配置倍数推算下一层的完整容量。
        uint64_t next_level = cur_level * level_multiplier;
        // 阈值包括此前所有层、当前层和下一层。
        uint64_t next_threshold = prev_levels + cur_level + next_level;
        // 在比较前推进层号，因此第一次比较时记录的是第二层。
        ++extra_level;
        // 容量恰等于阈值时也结束搜索。
        if (db_total <= next_threshold) {
          // 较低层全额预留，当前层乘预留系数后按整数截取字节数。
          uint64_t cur_threshold = prev_levels + cur_level * reserved_factor;
          // 只有预算超过预留量才允许借用，避免无符号减法下溢。
          db_avail4slow = cur_threshold < db_total ? db_total - cur_threshold : 0;
          // 找到首个满足条件的阈值后停止增长层级。
          break;
        }
        else {
          // 容量仍有余量，将当前层并入低层合计。
          prev_levels += cur_level;
          // 刚估算的下一层成为下一轮的当前层。
          cur_level = next_level;
        }
      } while (true);
    }
    else {
      // 固定预留模式直接求剩余字节，预留达到或超过总量时额度为零。
      db_avail4slow = reserved < db_total ? db_total - reserved : 0;
      // 没有进行层级推算，清除候选层号。
      extra_level = 0;
    }
  }

  // Returns a static value (based on disk layout and store's settings)
  // of the first RocksDB level which doesn't fully fit into "fast" volume.
  // So with the selector's help data belonging to this level could be 
  // [partially] allocated at that volume if get_*_extra() methods below
  // indicate non-zero values. 
  // 返回容量计算记录的层号，不随每一次文件分配变化。
  uint64_t get_extra_level() const {
    return extra_level;
  }
  // Returns a static value (based on disk layout and store's settings)
  // of the extra space at DB volume which
  // this volume selector permits for using by data from "slow" levels.
  // Takes both maximum historical observations and store's settings
  // into account
  // 此接口只返回静态预算，历史峰值约束在有效额度计算中施加。
  uint64_t get_max_extra() const {
    return db_avail4slow;
  }
  // Calculates the effective amount of extra space at "fast" volume which
  // this volume selector permits for using by data from "slow" levels.
  // Takes both the maximum historical observations and the value from 
  // get_max_extra() into account to get the final result.
  // 将静态上限与扣除日志、WAL、DB 及外溢 DB 峰值后的余量取较小者。
  uint64_t get_effective_extra() const;
  // 为内部日志返回单独的非空分类，避免与 RocksDB WAL 混记。
  void* get_hint_for_log() const override {
    return  reinterpret_cast<void*>(LEVEL_LOG);
  }
  // 按 .slow 和 .wal 后缀分类，实际是否有对应设备留到分配阶段判断。
  void* get_hint_by_dir(std::string_view dirname) const override;

  // intended primarily for UT
  uint64_t get_max_db_total() const {
    return per_level_per_dev_max.at(BlueFS::BDEV_DB, per_level_per_dev_usage.get_max_y() - 1);
  }

  // 新增物理区段时分别更新分类用量和设备合计。
  void add_usage(void* hint, const bluefs_extent_t& extent) override {
    // 未绑定逻辑类别时跳过记账，避免空提示转下标时下溢。
    if (hint == nullptr)
      return;
    // 将提示编码还原成从零起算的类别列。
    size_t pos = (size_t)hint - LEVEL_FIRST;
    // 按区段实际落点取得当前值和历史值，回退空间计到接收设备。
    auto& cur = per_level_per_dev_usage.at(extent.bdev, pos);
    auto& max = per_level_per_dev_max.at(extent.bdev, pos);
    // 原子加返回旧值，补上本段长度才得到这次增加后的用量。
    uint64_t v = cur.fetch_add(extent.length) + extent.length;
    // 观察到新用量超过记录值时尝试写入峰值。
    while (v > max) {
      // 比较与交换分两步进行，单次原子交换不保证并发峰值单调递增。
      max.exchange(v);
    }
    {
      //update per-device totals
      // 最后一列跨类别汇总该设备的分配字节。
      auto& cur = per_level_per_dev_usage.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
      auto& max = per_level_per_dev_max.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
      // 用本次增加后的设备总量独立比较，不能把各类别不同时刻的峰值相加。
      uint64_t v = cur.fetch_add(extent.length) + extent.length;
      // 若本次合计超过记录值，再将它写入设备汇总列。
      while (v > max) {
        max.exchange(v);
      }
    }
  }
  // 区段移除时扣减当前物理用量，历史峰值保留。
  void sub_usage(void* hint, const bluefs_extent_t& extent) override {
    // 与新增路径一致，未分类区段不参与减账。
    if (hint == nullptr)
      return;
    // 按原逻辑类别和实际设备找回同一个单元。
    size_t pos = (size_t)hint - LEVEL_FIRST;
    auto& cur = per_level_per_dev_usage.at(extent.bdev, pos);
    // 扣账前检查当前用量足够，防止重复移除导致无符号回绕。
    ceph_assert(cur >= extent.length);
    cur -= extent.length;

    //update per-device totals
    // 设备合计也要扣除相同长度，不改变文件数。
    auto& cur2 = per_level_per_dev_usage.at(extent.bdev, LEVEL_MAX - LEVEL_FIRST);
    // 汇总值须能覆盖本次移出的全部字节。
    ceph_assert(cur2 >= extent.length);
    cur2 -= extent.length;
  }
  // 文件大小变化单独计入附加行，预分配空间不会直接增加此值。
  void add_usage(void* hint, uint64_t size_more, bool upd_files) override {
    // 没有分类的文件也不计入文件总数。
    if (hint == nullptr)
      return;
    // 通过逻辑提示选列，此处无需查找实际设备。
    size_t pos = (size_t)hint - LEVEL_FIRST;
    //update per-level actual totals
    // 末行保存该类别的文件大小合计和相应峰值。
    auto& cur = per_level_per_dev_usage.at(BlueFS::MAX_BDEV, pos);
    auto& max = per_level_per_dev_max.at(BlueFS::MAX_BDEV, pos);
    // 从原子加的旧值还原本次增长后的文件大小合计。
    uint64_t v = cur.fetch_add(size_more) + size_more;
    // 新合计超过观察到的历史值时更新该类别的峰值。
    while (v > max) {
      max.exchange(v);
    }
    // 只有新增整份文件时才同时修改文件计数。
    if (upd_files) {
      // 先计入所属类别，再计入最后一格的总文件数。
      ++per_level_files[pos];
      ++per_level_files[LEVEL_MAX - LEVEL_FIRST];
    }
  }
  // 缩短文件只扣大小，整份移除时还要撤销文件登记。
  void sub_usage(void* hint, uint64_t size_less, bool upd_files) override {
    // 忽略未曾按逻辑类别登记的对象。
    if (hint == nullptr)
      return;
    // 还原登记时使用的类别列，按文件大小口径减账。
    size_t pos = (size_t)hint - LEVEL_FIRST;
    //update per-level actual totals
    auto& cur = per_level_per_dev_usage.at(BlueFS::MAX_BDEV, pos);
    // 当前合计不足以扣减时说明增减记录不匹配。
    ceph_assert(cur >= size_less);
    cur -= size_less;
    // 删除整份登记时才检查并减少两级文件数。
    if (upd_files) {
      // 类别内必须至少还有一份登记。
      ceph_assert(per_level_files[pos] > 0);
      --per_level_files[pos];
      // 单独核对汇总计数后再减一，避免总数下溢。
      ceph_assert(per_level_files[LEVEL_MAX - LEVEL_FIRST] > 0);
      --per_level_files[LEVEL_MAX - LEVEL_FIRST];
    }
  }

  // 慢层已在 DB 占用的字节严格小于有效额度时可优先选 DB，此处不检查本次请求大小。
  uint8_t select_prefer_bdev(void* h) override;
  // 生成 DB 和慢盘两条目标路径，慢盘预算为零时沿用 DB 预算占位。
  void get_paths(
    const std::string& base,
    BlueFSVolumeSelector::paths& res) const override;

  void reset_history(std::ostream& sout) override;
  void dump(std::ostream& sout) override;
  BlueFSVolumeSelector* clone_empty() const override;
  bool compare(BlueFSVolumeSelector* other) override;

  // 接收对齐后的设备总容量，外层随后重新调用配置更新以计算借用上限。
  void expand_device(uint8_t dev_id, uint64_t new_size) override {
    // 将物理槽位映射到预算表的逻辑下标，内部日志项保持不变。
    switch (dev_id) {
    case BlueFS::BDEV_WAL:
      // WAL 独立预算只替换日志目录对应项。
      l_totals[LEVEL_WAL - LEVEL_FIRST] = new_size;
      break;
    case BlueFS::BDEV_DB:
      // DB 新预算将作为下一次预留计算的基数。
      l_totals[LEVEL_DB - LEVEL_FIRST] = new_size;
      break;
    case BlueFS::BDEV_SLOW:
      // 更新慢盘目标容量，供后续生成路径时读取。
      l_totals[LEVEL_SLOW - LEVEL_FIRST] = new_size;
      break;
    default:
      // 迁移临时槽位没有独立的逻辑层预算。
      break;
    }
  }
};

/**
 * Directional graph of locks.
 * Vertices - Locks. Edges (directed) - locking progression.
 * Edge A->B exist if last taken lock was A and next taken lock is B.
 * 
 * Row represents last lock taken.
 * Column represents next lock taken.
 *
 *     >        | W | L | N | D | F
 * -------------|---|---|---|---|---
 * FileWriter W |   | > | > | > | >
 * log        L |       | > | > | >
 * nodes      N |           | > | >
 * dirty      D |           |   | >
 * File       F |
 * 
 * Claim: Deadlock is possible IFF graph contains cycles.
 */
#endif
