// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef ROCKS_DB_STORE_H
#define ROCKS_DB_STORE_H

#include <sys/types.h>
#include <dirent.h>

#include "include/types.h"
#include "include/buffer_fwd.h"
#include "KeyValueDB.h"
#include <set>
#include <map>
#include <string>
#include <memory>
#include <boost/scoped_ptr.hpp>
#include "rocksdb/write_batch.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/iostats_context.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/db.h"
#include "rocksdb/utilities/backup_engine.h"
#include "kv/rocksdb_cache/BinnedLRUCache.h"
#include <errno.h>
#include "common/errno.h"
#include "common/dout.h"
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "common/Formatter.h"
#include "common/Cond.h"
#include "common/ceph_context.h"
#include "common/PriorityCache.h"
#include "common/pretty_binary.h"

enum {
  l_rocksdb_first = 34300,
  l_rocksdb_get_latency,
  l_rocksdb_submit_latency,
  l_rocksdb_submit_sync_latency,
  l_rocksdb_compact,
  l_rocksdb_compact_running,
  l_rocksdb_compact_completed,
  l_rocksdb_compact_lasted,
  l_rocksdb_compact_queue_merge,
  l_rocksdb_compact_queue_len,
  l_rocksdb_write_wal_time,
  l_rocksdb_write_memtable_time,
  l_rocksdb_write_delay_time,
  l_rocksdb_write_pre_and_post_process_time,
  l_rocksdb_last,
};

namespace rocksdb{
  class DB;
  class Env;
  class Cache;
  class FilterPolicy;
  class Snapshot;
  class Slice;
  class WriteBatch;
  class Iterator;
  class Logger;
  class ColumnFamilyHandle;
  struct Options;
  struct BlockBasedTableOptions;
  struct DBOptions;
  struct ColumnFamilyOptions;
}

extern rocksdb::Logger *create_rocksdb_ceph_logger();

// 可选边界存在时借用字符串字节，调用方须保留原字符串。
inline rocksdb::Slice make_slice(const std::optional<std::string>& bound) {
  // 即使给定空串也属于显式边界，是否传给底层还要检查可选值。
  if (bound) {
    return {*bound};
  } else {
    return {};
  }
}

/**
 * Uses RocksDB to implement the KeyValueDB interface
 */
struct RocksWBHandler;
// 将逻辑前缀和二进制键映射到 RocksDB 列族，统一提供批写和有序读取。
class RocksDBStore : public KeyValueDB {
  // 借用进程上下文读取缓存预算、范围删除阈值等配置。
  CephContext *cct;
  PerfCounters *logger;
  // 数据库目录在选定的文件环境内解释。
  std::string path;
  // 调用方提供的路径选项可指定独立日志目录和多目录容量。
  std::map<std::string,std::string> kv_options;
  // 非空时接管传入的自定义环境，析构时在数据库之后删除。
  void *priv;
  // 打开后持有数据库对象，关闭后清空以便重复清理。
  rocksdb::DB *db;
  // 实际文件环境可能由实例拥有，也可能借自 RocksDB 默认选项。
  rocksdb::Env *env;
  // 按数据库键序比较范围边界并归并分片游标。
  const rocksdb::Comparator* comparator;
  std::shared_ptr<rocksdb::Statistics> dbstats;
  // 默认表配置持有公共块缓存，专用列族可继承或覆盖。
  rocksdb::BlockBasedTableOptions bbt_opts;
  // 初始化时保存的原始选项串，打开和修复时重新应用。
  std::string options_str;

  // 行缓存和块缓存共享的字节预算。
  uint64_t cache_size = 0;
  // 区分调用方显式设置零和未设置容量。
  bool set_cache_flag = false;
  friend class ShardMergeIteratorImpl;
  friend class CFIteratorImpl;
  friend class WholeMergeIteratorImpl;
  friend struct RocksWBHandler;
  /*
   *  See RocksDB's definition of a column family(CF) and how to use it.
   *  The interfaces of KeyValueDB is extended, when a column family is created.
   *  Prefix will be the name of column family to use.
   */
public:
  // 一条逻辑前缀的布局定义，可展开为多个物理列族。
  struct ColumnFamily {
    // 保存不带分片编号的逻辑名称。
    std::string name;      //< name of this individual column family
    // 单片使用原名，多片按从零开始的序号命名。
    size_t shard_cnt; //< count of shards
    // 同一逻辑前缀的各分片使用这份选项覆盖串。
    std::string options;   //< configure option string for this CF
    // 从裸键的这个字节偏移开始计算哈希。
    uint32_t hash_l;  //< first character to take for hash calc.
    // 该偏移本身不参与哈希，超过实际键长时截到键尾。
    uint32_t hash_h;  //< last character to take for hash calc.
    // 复制名称和配置文本，使结果脱离解析输入的生命周期。
    ColumnFamily(const std::string &name, size_t shard_cnt, const std::string &options,
		 uint32_t hash_l, uint32_t hash_h)
      : name(name), shard_cnt(shard_cnt), options(options), hash_l(hash_l), hash_h(hash_h) {}
  };

private:
  friend std::ostream& operator<<(std::ostream& out, const ColumnFamily& cf);

  // 仅多列族打开返回的默认句柄需要在关闭时显式销毁。
  bool must_close_default_cf = false;
  // 没有专用列族的前缀共享此句柄，物理键内另存前缀。
  rocksdb::ColumnFamilyHandle *default_cf = nullptr;
  // 串行化同一实例的备份创建和清理，锁不覆盖一般事务写入。
  ceph::mutex backup_lock = ceph::make_mutex("RocksDBStore::Backup");

  /// column families in use, name->handles
  // 同一逻辑前缀的分片共享一段哈希输入规则。
  struct prefix_shards {
    // 哈希起点为零时才可能通过两端的共同键首缩小扫描范围。
    uint32_t hash_l;  //< first character to take for hash calc.
    // 哈希排他终点，取最大值时实际截到键尾。
    uint32_t hash_h;  //< last character to take for hash calc.
    // 按哈希余数索引物理句柄，正常关闭时逐个释放。
    std::vector<rocksdb::ColumnFamilyHandle *> handles;
  };
  // 仅登记专用前缀，查不到时读写方须使用默认列族编码。
  std::unordered_map<std::string, prefix_shards> cf_handles;
  // 用于将前缀查找结果直接传给边界判定函数。
  typedef decltype(cf_handles)::iterator cf_handles_iterator;
  // 由物理列族编号反查所属逻辑前缀。
  std::unordered_map<uint32_t, std::string> cf_ids_to_prefix;
  // 按无编号的逻辑名称保存单独配置过的表选项。
  std::unordered_map<std::string, rocksdb::BlockBasedTableOptions> cf_bbt_opts;
  
  // 将新建或重开的物理句柄放入指定分片槽。
  void add_column_family(const std::string& cf_name, uint32_t hash_l, uint32_t hash_h,
			 size_t shard_idx, rocksdb::ColumnFamilyHandle *handle);
  // 判断当前前缀是否具有专用路由。
  bool is_column_family(const std::string& prefix);
  // 借用键中实际参与分片哈希的字节区间。
  std::string_view get_key_hash_view(const prefix_shards& shards, const char* key, const size_t keylen);
  // 对哈希片段取模选片，要求句柄表非空且已填齐。
  rocksdb::ColumnFamilyHandle *get_key_cf(const prefix_shards& shards, const char* key, const size_t keylen);
  // 按字符串键查专用句柄，空结果表示回落到共享列族。
  rocksdb::ColumnFamilyHandle *get_cf_handle(const std::string& prefix, const std::string& key);
  // 用显式长度路由二进制键，保留内嵌零字节。
  rocksdb::ColumnFamilyHandle *get_cf_handle(const std::string& prefix, const char* key, size_t keylen);
  // 仅在能证明整个范围同片时返回句柄。
  rocksdb::ColumnFamilyHandle *check_cf_handle_bounds(const cf_handles_iterator& it, const IteratorBounds& bounds);

  // 将本实现的事务交给数据库写入，失败统一返回负一。
  int submit_common(rocksdb::WriteOptions& woptions, KeyValueDB::Transaction t);
  // 以专用前缀的合并算法替换默认路由器。
  int install_cf_mergeop(const std::string &cf_name, rocksdb::ColumnFamilyOptions *cf_opt);
  // 按文件环境准备数据库目录。
  int create_db_dir();
  // 创建与只读互斥，重开以保存的布局为准。
  int do_open(std::ostream &out, bool create_if_missing, bool open_readonly,
	      const std::string& cfs="");
  // 将实例配置和上层提供的环境装入打开选项。
  int load_rocksdb_options(bool create_if_missing, rocksdb::Options& opt);
  // 尝试清除损坏备份，允许省略清理结果输出。
  void remove_corrupted_backups(rocksdb::BackupEngine *engine, KeyValueDB::BackupCleanupStats *result);
public:
  // 解析分片文本，失败时可返回指向输入的错误位置及原因。
  static bool parse_sharding_def(const std::string_view text_def,
				std::vector<ColumnFamily>& sharding_def,
				char const* *error_position = nullptr,
				std::string *error_msg = nullptr);
  // 返回打开时保存的比较器，供外部沿用相同排序规则。
  const rocksdb::Comparator* get_comparator() const {
    return comparator;
  }

private:
  // 把每条逻辑定义展开成单片原名或带编号的多片名称。
  static void sharding_def_to_columns(const std::vector<ColumnFamily>& sharding_def,
				      std::vector<std::string>& columns);
  // 逐个建立物理列族并登记其路由。
  int create_shards(const rocksdb::Options& opt,
		    const std::vector<ColumnFamily>& sharding_def);
  // 建库时应用布局并通过相同环境保存定义。
  int apply_sharding(const rocksdb::Options& opt,
		     const std::string& sharding_text);
  // 将目标列族分为已存在和缺失两组，每组描述符与分片索引逐项对应。
  int verify_sharding(const rocksdb::Options& opt,
		      std::vector<rocksdb::ColumnFamilyDescriptor>& existing_cfs,
		      std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> >& existing_cfs_shard,
		      std::vector<rocksdb::ColumnFamilyDescriptor>& missing_cfs,
		      std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> >& missing_cfs_shard);
  // 按指定字节数建立缓存，分桶实现还接收高优先级比例。
  std::shared_ptr<rocksdb::Cache> create_block_cache(
    const std::string& name,
    const std::string& cache_type, size_t cache_size, double cache_prio_high = 0.0);
  // 分离 Ceph 缓存扩展和 RocksDB 原生列族选项。
  int split_column_family_options(const std::string& opts_str,
				  std::unordered_map<std::string, std::string>* column_opts_map,
				  std::string* block_cache_opt);
  // 根据前缀配置决定共用、另建或关闭块缓存。
  int apply_block_cache_options(const std::string& column_name,
				const std::string& block_cache_opt,
				rocksdb::ColumnFamilyOptions* cf_opt);
  // 将列族覆盖项应用到继承自默认表的选项上。
  int update_column_family_options(const std::string& base_name,
				   const std::string& more_options,
				   rocksdb::ColumnFamilyOptions* cf_opt);
  // manage async compactions
  // 入队方持锁查重并启动线程，消费方持锁取队，关闭方用同一把锁置停止标志。
  ceph::mutex compact_queue_lock =
    ceph::make_mutex("RocksDBStore::compact_thread_lock");
  // 空队列时等待新任务或关闭通知，唤醒后须复查停止标志。
  ceph::condition_variable compact_queue_cond;
  // 每项拥有两个边界字符串，二者均为空表示压实全库。
  std::list<std::pair<std::string,std::string>> compact_queue;
  // 置位后工作线程完成当前调用便可退出，无须排空待处理项。
  bool compact_queue_stop;
  // 首次异步压实时启动的单个消费线程。
  class CompactThread : public Thread {
    // 借用所属存储，关闭数据库前须等待该线程结束。
    RocksDBStore *db;
  public:
    // 创建对象时只记录所属实例，真正启动由入队路径负责。
    explicit CompactThread(RocksDBStore *d) : db(d) {}
    // 线程入口将取队和停止判断交给所属实例。
    void *entry() override {
      db->compact_thread_entry();
      return NULL;
    }
    friend class RocksDBStore;
  } compact_thread;

  // 锁内取出请求，锁外执行可能耗时的压实。
  void compact_thread_entry();

  // 接收物理键边界，同步请求对应列族压实。
  void compact_range(const std::string& start, const std::string& end);
  // 复制边界到待处理队列，允许与已有任务合并。
  void compact_range_async(const std::string& start, const std::string& end);
  // 解释后台线程数、挂载压实和日志开关等扩展项。
  int tryInterpret(const std::string& key, const std::string& val,
		   rocksdb::Options& opt);

public:
  /// compact the underlying rocksdb store
  // 启用时打开流程在返回前调用全库压实。
  bool compact_on_mount;
  // 禁用预写日志时同步提交也不会设置同步位。
  bool disableWAL;
  // 按键数读取点删切换到范围删除的阈值，各路径对零值处理有别。
  uint64_t get_delete_range_threshold() const {
    return cct->_conf.get_val<uint64_t>("rocksdb_delete_range_threshold");
  }

  // 创建带版本元数据的备份，结果包含本轮尝试时间。
  KeyValueDB::BackupStats backup(const std::string &path) override;
  // 合并按数量和时间窗口选出的保留项，始终保留最新有效备份。
  KeyValueDB::BackupCleanupStats backup_cleanup(const std::string &path,
                                                uint64_t keep_last,
                                                uint64_t keep_hourly,
                                                uint64_t keep_daily) override;

  /// Restore a backup into @p path. @p version is the rocksdb backup id, or
  /// nullopt for the most recent. Must be called on a closed store.
  // 恢复前须关闭目标库，未指定编号时选择最近有效备份。
  static bool restore_backup(CephContext *cct, const std::string &path,
                             const std::string &backup_location,
                             const std::optional<uint32_t> &version);

  /// List backups at @p backup_location, newest first.
  /// Returns nullopt if the BackupEngine could not be opened.
  // 返回按新到旧排列的备份信息，打开失败与空列表可区分。
  static std::optional<std::vector<BackupStats>> list_backups(
    CephContext *cct, const std::string &backup_location);

  // 对所有物理列族执行不限边界的压实调用。
  void compact() override;

  // 双空边界请求全库压实，队列已有相同请求就直接返回，不提供完成通知。
  void compact_async() override {
    compact_range_async({}, {});
  }

  // 解析原生选项并把扩展项应用到当前实例。
  int ParseOptionsFromString(const std::string& opt_str, rocksdb::Options& opt);
  // 允许省略实例回调，此时仅跳过已知扩展键。
  static int ParseOptionsFromStringStatic(
    CephContext* cct,
    const std::string& opt_str,
    rocksdb::Options &opt,
    std::function<int(const std::string&, const std::string&, rocksdb::Options&)> interp);
  static int _test_init(const std::string& dir);
  // 保存选项并试解析，数据库要到后续打开时才可使用。
  int init(std::string options_str) override;
  /// compact rocksdb for all keys with a given prefix
  // 用前缀及其后继边界请求同步压实。
  void compact_prefix(const std::string& prefix) override {
    compact_range(prefix, past_prefix(prefix));
  }
  // 将同样的前缀边界交给后台压实队列。
  void compact_prefix_async(const std::string& prefix) override {
    compact_range_async(prefix, past_prefix(prefix));
  }

  // 两端都编码为默认列族物理键，再进入范围处理。
  void compact_range(const std::string& prefix, const std::string& start,
		     const std::string& end) override {
    compact_range(combine_strings(prefix, start), combine_strings(prefix, end));
  }
  // 提交前复制两端的复合键，后台任务不借用调用方字符串。
  void compact_range_async(const std::string& prefix, const std::string& start,
			   const std::string& end) override {
    compact_range_async(combine_strings(prefix, start), combine_strings(prefix, end));
  }

  // 保留目录、路径选项和可选环境，构造时尚未打开数据库。
  RocksDBStore(CephContext *c, const std::string &path, std::map<std::string,std::string> opt, void *p) :
    cct(c),
    logger(NULL),
    path(path),
    kv_options(opt),
    priv(p),
    db(NULL),
    // 自定义环境同时用于建目录和打开数据库。
    env(static_cast<rocksdb::Env*>(p)),
    comparator(nullptr),
    dbstats(NULL),
    // 初始允许消费压实请求，工作线程按需启动。
    compact_queue_stop(false),
    compact_thread(this),
    compact_on_mount(false),
    disableWAL(false)
  {}

  // 先关闭数据库，再释放实例接管的文件环境。
  ~RocksDBStore() override;

  static bool check_omap_dir(std::string &omap_dir);
  /// Opens underlying db
  // 只打开已有库，读写模式下会核对磁盘布局。
  int open(std::ostream &out, const std::string& cfs="") override {
    return do_open(out, false, false, cfs);
  }
  /// Creates underlying db if missing and opens it
  // 允许创建缺失数据库并应用传入的分片定义。
  int create_and_open(std::ostream &out,
		      const std::string& cfs="") override;

  // 通过只读接口打开已有库，不能执行缺列补建。
  int open_read_only(std::ostream &out, const std::string& cfs="") override {
    return do_open(out, false, true, cfs);
  }

  // 调用方须先停止提交新请求，关闭等当前压实结束后释放句柄和数据库，不保证排空队列。
  void close() override;

  // 修复前保存分片定义，修复后通过重开尝试补建缺列。
  int repair(std::ostream &out) override;
  void split_stats(const std::string &s, char delim, std::vector<std::string> &elems);
  void get_statistics(ceph::Formatter *f) override;

  PerfCounters *get_perf_counters() override
  {
    return logger;
  }

  bool get_property(
    const std::string &property,
    uint64_t *out) final;

  // 估算一个逻辑前缀下匹配键前缀的数据字节数。
  int64_t estimate_prefix_size(const std::string& prefix,
			       const std::string& key_prefix) override;
  // 汇总半开键范围在各物理分片上的估算大小。
  int64_t estimate_range_size(const std::string& prefix,
                              const std::string& key_from,
                              const std::string& key_to) override;
  // 每个事务维护一个可跨列族的写批，组批时不直接写设备。
  class RocksDBTransactionImpl : public KeyValueDB::TransactionImpl {
  public:
    // 按调用顺序保存覆盖、删除和合并操作。
    rocksdb::WriteBatch bat;
    // 借用创建该事务的存储，组批和提交都需要其路由仍有效。
    RocksDBStore *db;

    // 新事务从空批开始，绑定目标存储。
    explicit RocksDBTransactionImpl(RocksDBStore *_db);
  private:
    // 把连续或分散的值追加到指定列族的写批中。
    void put_bat(
      rocksdb::WriteBatch& bat,
      rocksdb::ColumnFamilyHandle *cf,
      const std::string &k,
      const ceph::bufferlist &to_set_bl);

  public:
    // 返回批内操作条数，同一键多次修改可计多条。
    size_t get_count() const override {
      return bat.Count();
    }
    // 返回批对象编码后的字节数，不代表最终文件占用。
    size_t get_size_bytes() const override {
      return bat.GetDataSize();
    }
    std::string get_summary_string(bool verbose) const override;
    // 用字符串裸键追加覆盖写，按前缀选择物理编码。
    void set(
      const std::string &prefix,
      const std::string &k,
      const ceph::bufferlist &bl) override;
    // 按给定字节数写入键，允许键内包含零。
    void set(
      const std::string &prefix,
      const char *k,
      size_t keylen,
      const ceph::bufferlist &bl) override;
    // 将单键删除追加到同键写入所用的分片。
    void rmkey(
      const std::string &prefix,
      const std::string &k) override;
    // 删除指定长度的二进制键，调用方无须补终止符。
    void rmkey(
      const std::string &prefix,
      const char *k,
      size_t keylen) override;
    // 仅在写入历史满足单次删除约束时使用。
    void rm_single_key(
      const std::string &prefix,
      const std::string &k) override;
    // 按前缀清除键，专用列族各片分别决定点删或范围删除。
    void rmkeys_by_prefix(
      const std::string &prefix
      ) override;
    // 专用列族按非零阈值试做点删时，排他终点依赖底层迭代器启用边界。
    void rm_range_keys(
      const std::string &prefix,
      const std::string &start,
      const std::string &end) override;
    // 追加合并操作数，实际合并依赖打开前注册的业务算子。
    void merge(
      const std::string& prefix,
      const std::string& k,
      const ceph::bufferlist &bl) override;
  };

  // 返回共享持有的批对象，事务本身不延长存储实例寿命。
  KeyValueDB::Transaction get_transaction() override {
    return std::make_shared<RocksDBTransactionImpl>(this);
  }

  // 等待批写返回，不额外请求 WAL 同步。
  int submit_transaction(KeyValueDB::Transaction t) override;
  // 启用 WAL 时请求同步写，禁用时仍按非同步方式提交。
  int submit_transaction_sync(KeyValueDB::Transaction t) override;
  // 逐键读取并向命中项追加值，缺失项不会单独返回错误。
  int get(
    const std::string &prefix,
    const std::set<std::string> &key,
    std::map<std::string, ceph::bufferlist> *out
    ) override;
  // 单键查询要求空输出，缺键返回不存在错误。
  int get(
    const std::string &prefix,
    const std::string &key,
    ceph::bufferlist *out
    ) override;
  // 按显式字节长度查询，缺键与合法空值用返回码区分。
  int get(
    const std::string &prefix,
    const char *key,
    size_t keylen,
    ceph::bufferlist *out) override;


  // 包装单个物理游标，按默认列族的复合编码解释键。
  class RocksDBWholeSpaceIteratorImpl :
    public KeyValueDB::WholeSpaceIteratorImpl {
  protected:
    // 独占底层游标，返回的键值视图借用其当前位置。
    rocksdb::Iterator *dbiter;
  public:
    // 在调用方指定的物理列族创建游标。
    explicit RocksDBWholeSpaceIteratorImpl(const RocksDBStore* db,
                                           rocksdb::ColumnFamilyHandle* cf,
                                           const KeyValueDB::IteratorOpts opts)
      {
        rocksdb::ReadOptions options = rocksdb::ReadOptions();
        // 大范围扫描可要求读取时不把新块填入缓存。
        if (opts & ITERATOR_NOCACHE)
          options.fill_cache=false;
        // 创建时捕获读取选项，后续移动使用同一个游标。
        dbiter = db->db->NewIterator(options, cf);
    }
    // 销毁底层游标，所有借用视图随之失效。
    ~RocksDBWholeSpaceIteratorImpl() override;

    // 定位首键，返回成功后仍须检查有效性。
    int seek_to_first() override;
    // 定位到不小于给定前缀的位置，可能落到后续前缀。
    int seek_to_first(const std::string &prefix) override;
    // 定位整列最后一个可见键。
    int seek_to_last() override;
    // 从前缀排他上界回退，调用方仍须确认键的归属。
    int seek_to_last(const std::string &prefix) override;
    // 查找严格大于指定前缀和裸键的候选。
    int upper_bound(const std::string &prefix, const std::string &after) override;
    // 查找不小于指定复合键的候选。
    int lower_bound(const std::string &prefix, const std::string &to) override;
    // 判断当前位置是否允许取键和值。
    bool valid() override;
    // 有效时前进，正常到尾不算读取错误。
    int next() override;
    // 有效时退一步，越过首键后位置无效。
    int prev() override;
    // 复制首个零分隔符之后的裸键。
    std::string key() override;
    // 借用裸键字节，移动游标前用完。
    std::string_view key_as_sv() override;
    // 返回独立保存的前缀和键副本。
    std::pair<std::string,std::string> raw_key() override;
    // 返回借用同一物理键的两个视图。
    std::pair<std::string_view,std::string_view> raw_key_as_sv() override;
    // 同时核对前缀字节及紧随其后的零分隔符。
    bool raw_key_is_prefixed(const std::string &prefix) override;
    // 将当前值复制为缓冲链。
    ceph::bufferlist value() override;
    // 返回独立的连续值缓冲区。
    ceph::bufferptr value_as_ptr() override;
    // 借用值数据，不能跨游标移动保存。
    std::string_view value_as_sv() override;
    // 将底层读取状态转换为零或负一。
    int status() override;
    // 返回物理键字节数，包含编码前缀。
    size_t key_size() override;
    // 返回值字节数，避免复制值本身。
    size_t value_size() override;
  };

  // 仅专用列族在启用边界时使用上下界，无法确定唯一分片就归并各片。
  Iterator get_iterator(const std::string& prefix, IteratorOpts opts = 0, IteratorBounds = IteratorBounds()) override;
private:
  /// this iterator spans single cf
  // 在单个物理列族上创建使用复合键解码的游标。
  WholeSpaceIterator new_shard_iterator(rocksdb::ColumnFamilyHandle* cf);
  // 给已知分片建立按裸键遍历的有界游标。
  Iterator new_shard_iterator(rocksdb::ColumnFamilyHandle* cf,
			      const std::string& prefix, IteratorBounds bound);
public:
  /// Utility
  // 默认列族用首个零字节分隔逻辑前缀和裸键，前缀自身不能含零。
  static std::string combine_strings(const std::string &prefix, const std::string &value) {
    std::string out = prefix;
    out.push_back(0);
    // 裸键按字符串长度追加，内部零字节不会再次分割。
    out.append(value);
    return out;
  }
  // 将显式长度的键编码到调用方提供的字符串中。
  static void combine_strings(const std::string &prefix,
			      const char *key, size_t keylen,
			      std::string *out) {
    // 一次预留前缀、分隔符和全部裸键所需的字节。
    out->reserve(prefix.size() + 1 + keylen);
    *out = prefix;
    out->push_back(0);
    // 按传入长度追加，避免二进制键被提前截断。
    out->append(key, keylen);
  }

  // 按需复制前缀或裸键，缺少分隔符返回参数错误。
  static int split_key(rocksdb::Slice in, std::string *prefix, std::string *key);
  // 无复制拆分要求原切片在视图使用期间有效。
  static int split_key(rocksdb::Slice in, std::string_view *prefix, std::string_view *key);

  // 返回越过该前缀全部复合键的排他边界。
  static std::string past_prefix(const std::string &prefix);

  // 默认列族按物理键开头的逻辑前缀选择算子。
  class MergeOperatorRouter;
  // 专用列族直接绑定算子，无须从裸键推断前缀。
  class MergeOperatorLinker;
  friend class MergeOperatorRouter;
  // 必须在打开前注册，算子由共享指针持有。
  int set_merge_operator(
    const std::string& prefix,
    std::shared_ptr<KeyValueDB::MergeOperator> mop) override;
  // 为默认路由器返回的组合名称提供跨调用栈的存储。
  std::string assoc_name; ///< Name of associative operator

  // 直接统计本地目录条目大小，不经过自定义文件环境。
  uint64_t get_estimated_size(std::map<std::string,uint64_t> &extra) override {
    DIR *store_dir = opendir(path.c_str());
    // 无法打开目录时返回零，不能据此断定数据库为空。
    if (!store_dir) {
      lderr(cct) << __func__ << " something happened opening the store: "
                 << cpp_strerror(errno) << dendl;
      return 0;
    }

    uint64_t total_size = 0;
    uint64_t sst_size = 0;
    uint64_t log_size = 0;
    uint64_t misc_size = 0;

    struct dirent *entry = NULL;
    // 逐项读取当前目录，不递归展开子目录。
    while ((entry = readdir(store_dir)) != NULL) {
      std::string n(entry->d_name);

      // 跳过当前目录和父目录的特殊条目。
      if (n == "." || n == "..")
        continue;

      std::string fpath = path + '/' + n;
      struct stat s;
      // 按文件状态中的逻辑长度计量，转换错误码以区分并发删除。
      int err = stat(fpath.c_str(), &s);
      if (err < 0)
	err = -errno;
      // we may race against rocksdb while reading files; this should only
      // happen when those files are being updated, data is being shuffled
      // and files get removed, in which case there's not much of a problem
      // as we'll get to them next time around.
      // 压实期间文件可能已移除，跳过该项继续估算。
      if (err == -ENOENT) {
	continue;
      }
      // 其他错误中止扫描并统一关闭目录，合计仍为初始零值。
      if (err < 0) {
        lderr(cct) << __func__ << " error obtaining stats for " << fpath
                   << ": " << cpp_strerror(err) << dendl;
        goto err;
      }

      // 按最后一个扩展名分类，没有扩展名的条目计入杂项。
      size_t pos = n.find_last_of('.');
      if (pos == std::string::npos) {
        misc_size += s.st_size;
        continue;
      }

      std::string ext = n.substr(pos+1);
      // 表文件和日志分别累计，其余统一归入杂项。
      if (ext == "sst") {
        sst_size += s.st_size;
      } else if (ext == "log") {
        log_size += s.st_size;
      } else {
        misc_size += s.st_size;
      }
    }

    // 完整扫描结束后才写回分类和合计字节数。
    total_size = sst_size + log_size + misc_size;

    extra["sst"] = sst_size;
    extra["log"] = log_size;
    extra["misc"] = misc_size;
    extra["total"] = total_size;

err:
    // 正常完成和中途出错都在这里释放目录句柄。
    closedir(store_dir);
    return total_size;
  }

  // 查询默认块缓存当前用量，单位为字节。
  virtual int64_t get_cache_usage() const override {
    return static_cast<int64_t>(bbt_opts.block_cache->GetUsage());
  }

  // 查询指定前缀记录的缓存，多个前缀可能共享同一个缓存。
  virtual int64_t get_cache_usage(std::string prefix) const override {
    auto it = cf_bbt_opts.find(prefix);
    // 只有保存了表配置且实际启用缓存时才能取用量。
    if (it != cf_bbt_opts.end() && it->second.block_cache) {
      return static_cast<int64_t>(it->second.block_cache->GetUsage());
    }
    // 无专用记录或禁用缓存时返回参数错误。
    return -EINVAL;
  }

  // 记录打开时使用的总字节预算，此处不调整现存缓存。
  int set_cache_size(uint64_t s) override {
    cache_size = s;
    // 显式设置标志让零字节预算也能覆盖默认值。
    set_cache_flag = true;
    return 0;
  }

  // 仅支持优先级接口的默认缓存才能交给上层动态调节。
  virtual std::shared_ptr<PriorityCache::PriCache>
      get_priority_cache() const override {
    return std::dynamic_pointer_cast<PriorityCache::PriCache>(
        bbt_opts.block_cache);
  }

  // 尝试按逻辑前缀取得可调节的优先级缓存。
  virtual std::shared_ptr<PriorityCache::PriCache>
      get_priority_cache(std::string prefix) const override {
    auto it = cf_bbt_opts.find(prefix);
    // 有记录仍须检查实际缓存类型，转换可能返回空指针。
    if (it != cf_bbt_opts.end()) {
      return std::dynamic_pointer_cast<PriorityCache::PriCache>(
          it->second.block_cache);
    }
    // 未单独登记时不自动返回默认缓存。
    return nullptr;
  }

  // 同时遍历默认列族和全部专用前缀的可见键。
  WholeSpaceIterator get_wholespace_iterator(IteratorOpts opts = 0) override;
private:
  // 只打开默认流，作为全库归并的一路输入。
  WholeSpaceIterator get_default_cf_iterator();

  // 迁移时扫描集合销毁非默认句柄，默认句柄留给 close 释放。
  using cf_deleter_t = std::function<void(rocksdb::ColumnFamilyHandle*)>;
  // 按物理列名持有所有待扫描句柄，包含迁移后会废弃的列族。
  using columns_t = std::map<std::string,
			     std::unique_ptr<rocksdb::ColumnFamilyHandle,
					     cf_deleter_t>>;
  // 安装迁移标记、打开源列族并建立新布局的路由表。
  int prepare_for_reshard(const std::string& new_sharding,
			  columns_t& to_process_columns);
  // 移除目标布局不再引用且已经搬空的物理列族。
  int reshard_cleanup(const columns_t& current_columns);
public:
  // 分别约束迁移游标刷新频率和每次同步写的批量。
  struct resharding_ctrl {
    // 已搬移的估算字节数达到此值时刷新游标。
    size_t bytes_per_iterator = 10000000; /// amount of data to process before refreshing iterator
    // 每次刷新前累计的搬移键数，任一预算达到即可刷新。
    size_t keys_per_iterator =  10000;
    // 每批按两倍目标键长加值长累计估算字节。
    size_t bytes_per_batch =    1000000;  /// amount of data before submitting batch
    // 按迁移的逻辑键数限定批量，每键包含删旧和写新两项。
    size_t keys_per_batch =     1000;
    bool   unittest_fail_after_first_batch = false;
    bool   unittest_fail_after_processing_column = false;
    bool   unittest_fail_after_successful_processing = false;
  };
  // 按目标布局重扫并跳过已归位的键，最终定义发布失败也不会撤销已提交的批次。
  int reshard(const std::string& new_sharding, const resharding_ctrl* ctrl = nullptr);
  // 读取持久化的原始定义文本，失败时输出为空。
  bool get_sharding(std::string& sharding);
  // 根据估算字节数划分半开扫描区间，实际段数可少于请求。
  void util_divide_key_range(
    const std::string& prefix,        // Table to operate on.
    const std::string& starting_key,  // Included if exists.
    const std::string& guardrail_key, // Excluded if exists; but "" means up until table end
    uint64_t chunk_count,             // Desired chunk count, can produce fewer when not enough data.
    uint64_t min_chunk_size,          // Do not produce chunk smaller than this bytes.
    float accepted_variance,          // +/- fluctuation of produced chunk size,
                                      // there is a limit to prediction quality, recommended 0.05.
    std::vector<keyrange_t>& chunks) override;
};

class RocksWBHandler : public rocksdb::WriteBatch::Handler
{
  const RocksDBStore& db;
  std::stringstream seen;
  size_t num_seen = 0;
  size_t num_skipped = 0;
  bool verbose = true;
  size_t max = 0;
  std::unordered_map<std::string, size_t> seen_counts;

  void _finalize_seen(bool sorted);
  void _dump(const char* op_name, const char* op_short,
	     uint32_t column_family_id,
	     const rocksdb::Slice& key_in,
	     const rocksdb::Slice* value = nullptr);
public:
  RocksWBHandler(const RocksDBStore& db, bool verbose, size_t _max = 0)
   : db(db), verbose(verbose), max(_max) {
     if (max == 0) {
       max = verbose ? 128 : 64;
     }
   }

  std::string get_seen(bool sorted = false) {
    _finalize_seen(sorted);
    return seen.str();
  }
  void Put(const rocksdb::Slice& key,
	   const rocksdb::Slice& value) override {
    _dump("Put", "P", 0, key, &value);
  }
  rocksdb::Status PutCF(uint32_t column_family_id, const rocksdb::Slice& key,
			const rocksdb::Slice& value) override {
    _dump("PutCF", "PF", column_family_id, key, &value);
    return rocksdb::Status::OK();
  }
  void SingleDelete(const rocksdb::Slice& key) override {
    _dump("SingleDelete", "d", 0, key);
  }
  rocksdb::Status SingleDeleteCF(uint32_t column_family_id, const rocksdb::Slice& key) override {
    _dump("SingleDeleteCF", "df", column_family_id, key);
    return rocksdb::Status::OK();
  }
  void Delete(const rocksdb::Slice& key) override {
    _dump("Delete", "D", 0, key);
  }
  rocksdb::Status DeleteCF(uint32_t column_family_id, const rocksdb::Slice& key) override {
    _dump("DeleteCF", "DF", column_family_id, key);
    return rocksdb::Status::OK();
  }
  void Merge(const rocksdb::Slice& key,
	     const rocksdb::Slice& value) override {
    _dump("Merge", "M", 0, key, &value);
  }
  rocksdb::Status MergeCF(uint32_t column_family_id, const rocksdb::Slice& key,
			  const rocksdb::Slice& value) override {
    _dump("MergeCF", "MF", column_family_id, key, &value);
    return rocksdb::Status::OK();
  }
  bool Continue() override {
    return true;
  }
};

#endif
