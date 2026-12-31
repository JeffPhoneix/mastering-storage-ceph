// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_OBJECTSTORE_H
#define CEPH_OBJECTSTORE_H

#include "include/buffer.h"
#include "include/common_fwd.h"
#include "include/Context.h"
#include "include/interval_set.h"
#include "include/stringify.h"
#include "include/types.h"

#include "osd/osd_types.h"
#include "common/RefCountedObj.h"
#include "common/TrackedOp.h"
#include "common/WorkQueue.h"
#include "os/Transaction.h"

#include <errno.h>
#include <sys/stat.h>
#include <functional>
#include <map>
#include <memory>
#include <vector>

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__sun) || defined(_WIN32)
#include <sys/statvfs.h>
#else
#include <sys/vfs.h>    /* or <sys/statfs.h> */
#endif

namespace ceph {
  class Formatter;
}

/*
 * low-level interface to the local OSD file system
 */

class Logger;
class ContextQueue;

// 将属性表指针解引用后按映射编码，调用者须提供有效地址。
static inline void encode(const std::map<std::string,ceph::buffer::ptr> *attrset, ceph::buffer::list &bl) {
  using ceph::encode;
  encode(*attrset, bl);
}

// Flag bits
// 兼容旧工厂签名的位掩码，当前工厂不把它转给后端。
typedef uint32_t osflagbits_t;
// 旧接口用最低位表示跳过日志重放。
const int SKIP_JOURNAL_REPLAY = 1 << 0;
// 第二位表示跳过对象映射的挂载。
const int SKIP_MOUNT_OMAP = 1 << 1;

// 本地对象存储以集合句柄组织读写，修改先描述为事务再交给具体后端。
class ObjectStore {

public:
  // 事务的操作编码和回调列表定义在 Transaction.h，所有后端共用。
  using Transaction = ceph::os::Transaction;

  // 实例固定的数据路径，也是默认配置文件的根目录。
  const std::string path;

  // 借用进程上下文，供后端和默认实现读取配置。
  CephContext* cct;

  /**
   * create - create an ObjectStore instance.
   *
   * This is invoked once at initialization time.
   *
   * @param type type of store. This is a std::string from the configuration file.
   * @param data path (or other descriptor) for data
   * @param journal path (or other descriptor) for journal (optional)
   * @param flags which filestores should check if applicable
   */
// 保留日志参数的重载会拒绝 FileStore，其余类型转交下方工厂。
#ifndef WITH_CRIMSON
  static std::unique_ptr<ObjectStore> create(
    CephContext *cct,
    const std::string& type,
    const std::string& data,
    const std::string& journal,
    osflagbits_t flags = 0);
#endif
  // 返回尚未挂载的独占实例，调用方应先检查类型是否受支持。
  static std::unique_ptr<ObjectStore> create(
    CephContext *cct,
    const std::string& type,
    const std::string& data);

  /**
   * probe a block device to learn the uuid of the owning OSD
   *
   * @param cct cct
   * @param path path to device
   * @param fsid [out] osd uuid
   */
  // 成功才可使用输出的 OSD 标识，探测失败统一返回负的参数错误。
  static int probe_block_device_fsid(
    CephContext *cct,
    const std::string& path,
    uuid_d *fsid);

  /**
   * Fetch Object Store statistics.
   *
   * Currently only latency of write and apply times are measured.
   *
   * This appears to be called with nothing locked.
   */
  // 提供当前操作延迟统计，供上层汇总存储性能。
  virtual objectstore_perf_stat_t get_cur_stats() = 0;
  /**
   * Propagate Object Store performance counters with the actual values
   *
   *
   * Intended primarily for testing purposes
   */
  virtual void refresh_perf_counters() = 0;

  /**
   * Fetch Object Store performance counters.
   *
   *
   * This appears to be called with nothing locked.
   */
  virtual const PerfCounters* get_perf_counters() const = 0;

  /**
   * a collection also orders transactions
   *
   * Any transactions queued under a given collection will be applied in
   * sequence.  Transactions queued under different collections may run
   * in parallel.
   *
   * ObjectStore users may get collection handles with open_collection() (or,
   * for bootstrapping a new collection, create_new_collection()).
   */
  // 引用计数管理集合句柄的寿命，同一集合内排队的事务按序应用。
  struct CollectionImpl : public RefCountedObject {
    // 句柄绑定的集合标识在构造后固定。
    const coll_t cid;

    /// wait for any queued transactions to apply
    // block until any previous transactions are visible.  specifically,
    // collection_list and collection_empty need to reflect prior operations.
    // 等待先前修改对集合枚举和判空可见，提交完成另由 flush_commit 判断。
    // BlueStore 等到队列为空或队尾至少达到 KV_SUBMITTED，等待一秒超时后继续检查。
    virtual void flush() = 0;

    /**
     * Async flush_commit
     *
     * There are two cases:
     * 1) collection is currently idle: the method returns true.  c is
     *    not touched.
     * 2) collection is not idle: the method returns false and c is
     *    called asynchronously with a value of 0 once all transactions
     *    queued on this collection prior to the call have been applied
     *    and committed.
     */
    // 返回真时调用方仍负责回调，返回假时由后端在先前事务提交后完成它。
    // BlueStore 持锁检查当前队尾，队空或队尾已达 KV_DONE 就返回真，否则将回调追加到队尾事务。
    // MemStore 同步应用事务，这里总返回真，即使先前排入 finisher 的通知还未执行。
    virtual bool flush_commit(Context *c) = 0;

    // 返回借用的标识引用，使用期间须保持集合存活。
    const coll_t &get_cid() {
      return cid;
    }
  protected:
    // 禁止构造未绑定集合标识的句柄。
    CollectionImpl() = delete;
    // 用同一上下文初始化引用计数基类并保存集合标识副本。
    CollectionImpl(CephContext* cct, const coll_t& c) : RefCountedObject(cct), cid(c) {}
    // 通过引用计数释放集合，调用方无需手动析构。
    ~CollectionImpl() = default;
  };
  // 复制句柄可延长集合实例寿命，空句柄不能直接传给 BlueStore 排队。
  using CollectionHandle = ceph::ref_t<CollectionImpl>;


  /*********************************
   *
   * Object Contents and semantics
   *
   * All ObjectStore objects are identified as a named object
   * (ghobject_t and hobject_t) in a named collection (coll_t).
   * ObjectStore operations support the creation, mutation, deletion
   * and enumeration of objects within a collection.  Enumeration is
   * in sorted key order (where keys are sorted by hash). Object names
   * are globally unique.
   *
   * Each object has four distinct parts: byte data, xattrs, omap_header
   * and omap entries.
   *
   * The data portion of an object is conceptually equivalent to a
   * file in a file system. Random and Partial access for both read
   * and write operations is required. The ability to have a sparse
   * implementation of the data portion of an object is beneficial for
   * some workloads, but not required. There is a system-wide limit on
   * the maximum size of an object, which is typically around 100 MB.
   *
   * Xattrs are equivalent to the extended attributes of file
   * systems. Xattrs are a std::set of key/value pairs.  Sub-value access
   * is not required. It is possible to enumerate the std::set of xattrs in
   * key order.  At the implementation level, xattrs are used
   * exclusively internal to Ceph and the implementer can expect the
   * total size of all of the xattrs on an object to be relatively
   * small, i.e., less than 64KB. Much of Ceph assumes that accessing
   * xattrs on temporally adjacent object accesses (recent past or
   * near future) is inexpensive.
   *
   * omap_header is a single blob of data. It can be read or written
   * in total.
   *
   * Omap entries are conceptually the same as xattrs
   * but in a different address space. In other words, you can have
   * the same key as an xattr and an omap entry and they have distinct
   * values. Enumeration of xattrs doesn't include omap entries and
   * vice versa. The size and access characteristics of omap entries
   * are very different from xattrs. In particular, the value portion
   * of an omap entry can be quite large (MBs).  More importantly, the
   * interface must support efficient range queries on omap entries even
   * when there are a large numbers of entries.
   *
   *********************************/

  /*******************************
   *
   * Collections
   *
   * A collection is simply a grouping of objects. Collections have
   * names (coll_t) and can be enumerated in order.  Like an
   * individual object, a collection also has a std::set of xattrs.
   *
   *
   */


  // 将单笔事务交给与批量提交相同的集合排序路径。
  int queue_transaction(CollectionHandle& ch,
			Transaction&& t,
			TrackedOpRef op = TrackedOpRef(),
			ThreadPool::TPHandle *handle = NULL) {
    // 容器只在本次调用中存在，后端须在返回前接管异步所需状态。
    std::vector<Transaction> tls;
    // 移入操作与回调，调用者不能再把原事务当作重试副本。
    tls.push_back(std::move(t));
    // 原样返回后端排队结果，提交完成需看事务注册的通知。
    return queue_transactions(ch, tls, op, handle);
  }

  // 批内事务共用集合的排序上下文，跟踪请求与线程池句柄均可省略。
  // BlueStore 先移走三组回调，整批共用一个事务上下文，等待限流额度时可暂停线程池超时计时。
  // 状态机启动后直接完成同步应用回调，普通应用回调另行排队，此时直接写仍可能在途。
  // BlueStore 完成 KV 提交后才分发提交回调，此时延迟写可能还未到达最终位置。
  // MemStore 持集合排序锁逐笔应用，再就地完成同步应用回调，其余两组交给 finisher。
  virtual int queue_transactions(
    CollectionHandle& ch, std::vector<Transaction>& tls,
    TrackedOpRef op = TrackedOpRef(),
    ThreadPool::TPHandle *handle = NULL) = 0;


 public:
  // 固定实例路径并借用上下文，构造本身不打开设备。
  ObjectStore(CephContext* cct,
	      const std::string& path_) : path(path_), cct(cct) {}
  // 允许工厂返回的基类指针析构实际后端。
  virtual ~ObjectStore() {}

  // no copying
  // 后端持有独立资源，禁止复制构造。
  explicit ObjectStore(const ObjectStore& o) = delete;
  // 禁止用另一实例覆盖当前后端的资源归属。
  const ObjectStore& operator=(const ObjectStore& o) = delete;

  // versioning
  // 无需升级的后端直接报告成功。
  virtual int upgrade() {
    return 0;
  }

  virtual void get_db_statistics(ceph::Formatter *f) { }
  virtual void generate_db_histogram(ceph::Formatter *f) { }
  // 默认不支持主动清缓存，不能用此接口等待事务提交。
  virtual int flush_cache(std::ostream *os = NULL) { return -1; }
  virtual void dump_perf_counters(ceph::Formatter *f) {}
  virtual void dump_cache_stats(ceph::Formatter *f) {}
  virtual void dump_cache_stats(std::ostream& os) {}

  // 返回运行中的后端类型，供上层识别实际实现。
  virtual std::string get_type() = 0;

  // mgmt
  // 在挂载前探测存储是否已被占用。
  virtual bool test_mount_in_use() = 0;
  // 打开本地存储并准备接受集合操作，失败返回负错误码。
  virtual int mount() = 0;
  // 结束读写服务并关闭挂载时取得的资源。
  virtual int umount() = 0;
  // 只读打开需后端明确支持，默认不退回可写挂载。
  virtual int mount_readonly() {
    return -EOPNOTSUPP;
  }
  // 只读会话使用配套关闭入口，默认报告不支持。
  virtual int umount_readonly() {
    return -EOPNOTSUPP;
  }
  virtual int fsck(bool deep) {
    return -EOPNOTSUPP;
  }
  virtual int repair(bool deep) {
    return -EOPNOTSUPP;
  }
  virtual int quick_fix() {
    return -EOPNOTSUPP;
  }

  // 允许后端设置缓存分片数，基类忽略该建议。
  virtual void set_cache_shards(unsigned num) { }

  /**
   * Returns 0 if the hobject is valid, -error otherwise
   *
   * Errors:
   * -ENAMETOOLONG: locator/namespace/name too large
   */
  // 由后端检查对象名、命名空间和定位键是否满足长度限制。
  virtual int validate_hobject_key(const hobject_t &obj) const = 0;

  // 返回扩展属性名的长度上限，供写入前检查。
  virtual unsigned get_max_attr_name_length() = 0;
  // 初始化存储格式，调用方须考虑已有数据被清除的风险。
  virtual int mkfs() = 0;  // wipe
  // 单独准备日志，无需通过该入口创建整个存储。
  virtual int mkjournal() = 0; // journal only
  // 判断缺少日志是否会阻止后端工作。
  virtual bool needs_journal() = 0;  //< requires a journal
  // 表示后端偏好使用日志，供调用方选择配置。
  virtual bool wants_journal() = 0;  //< prefers a journal
  // 判断后端能否接受日志配置。
  virtual bool allows_journal() = 0; //< allows a journal
  // 快速关闭前给后端提前收尾的机会。
  virtual void prepare_for_fast_shutdown() {}
  // 判断空闲空间管理器是否处于空实现模式，BlueStore 在该模式下跳过分配和释放的位图更新。
  virtual bool has_null_manager() const { return false; }
  // return store min allocation size, if applicable
  // 返回最小分配粒度的字节数，零表示未提供该信息。
  virtual uint64_t get_min_alloc_size() const {
    return 0;
  }

  /// enumerate hardware devices (by 'devname', e.g., 'sda' as in /sys/block/sda)
  // 将底层设备名写入集合，默认无法枚举。
  virtual int get_devices(std::set<std::string> *devls) {
    return -EOPNOTSUPP;
  }

  /// true if a txn is readable immediately after it is queued.
  // 判断排队返回时修改是否已可读，不能据此推断设备同步已完成。
  virtual bool is_sync_onreadable() const {
    return true;
  }

  /**
   * is_rotational
   *
   * Check whether store is backed by a rotational (HDD) or non-rotational
   * (SSD) device.
   *
   * This must be usable *before* the store is mounted.
   *
   * @return true for HDD, false for SSD
   */
  // 挂载前即可查询主设备介质类型，默认按旋转介质处理。
  virtual bool is_rotational() {
    return true;
  }

  /**
   * is_journal_rotational
   *
   * Check whether journal is backed by a rotational (HDD) or non-rotational
   * (SSD) device.
   *
   *
   * @return true for HDD, false for SSD
   */
  // 日志设备可与主设备不同，默认也按旋转介质处理。
  virtual bool is_journal_rotational() {
    return true;
  }

  // 未另行指定设备类别时由主设备介质推导。
  virtual std::string get_default_device_class() {
    return is_rotational() ? "hdd" : "ssd";
  }

  // 允许后端报告设备所在节点及探测失败的设备，默认不支持。
  virtual int get_numa_node(
    int *numa_node,
    std::set<int> *nodes,
    std::set<std::string> *failed) {
    return -EOPNOTSUPP;
  }


  // 只有明确支持按半字节排序的实现才覆盖此能力。
  virtual bool can_sort_nibblewise() {
    return false;   // assume a backend cannot, unless it says otherwise
  }

  // 查询整个存储的空间用量，调用方可省略告警输出。
  virtual int statfs(struct store_statfs_t *buf,
		     osd_alert_list_t* alerts = nullptr) = 0;
  // 按池查询用量，同时报告对象映射用量能否按池区分。
  virtual int pool_statfs(uint64_t pool_id, struct store_statfs_t *buf,
			  bool *per_pool_omap) = 0;

  // 后端可向调用方的键值表补充设备和实现信息。
  virtual void collect_metadata(std::map<std::string,std::string> *pm) { }

  /**
   * write_meta - write a simple configuration key out-of-band
   *
   * Write a simple key/value pair for basic store configuration
   * (e.g., a uuid or magic number) to an unopened/unmounted store.
   * The default implementation writes this to a plaintext file in the
   * path.
   *
   * A newline is appended.
   *
   * @param key key name (e.g., "fsid")
   * @param value value (e.g., a uuid rendered as a std::string)
   * @returns 0 for success, or an error code
   */
  // 通过集合事务以外的通道保存配置，默认写入带换行的文本文件。
  virtual int write_meta(const std::string& key,
			 const std::string& value);

  /**
   * read_meta - read a simple configuration key out-of-band
   *
   * Read a simple key value to an unopened/mounted store.
   *
   * Trailing whitespace is stripped off.
   *
   * @param key key name
   * @param value pointer to value std::string
   * @returns 0 for success, or an error code
   */
  // 默认读出文本并去掉尾部空白，读取空文件时输出保持原值。
  virtual int read_meta(const std::string& key,
			std::string *value);

  /**
   * get ideal max value for collection_list()
   */
  // 提供集合枚举的建议批量，单位为对象个数。
  int get_ideal_list_max();


  /**
   * get a collection handle
   *
   * Provide a trivial handle as a default to avoid converting legacy
   * implementations.
   */
  // 打开已有集合，使用者须处理集合不存在时的空句柄。
  virtual CollectionHandle open_collection(const coll_t &cid) = 0;

  /**
   * get a collection handle for a soon-to-be-created collection
   *
   * This handle must be used by queue_transaction that includes a
   * create_collection call in order to become valid.  It will become the
   * reference to the created collection.
   */
  // 新集合先取得待创建句柄，再用它提交包含创建操作的事务。
  virtual CollectionHandle create_new_collection(const coll_t &cid) = 0;

  /**
   * std::set ContextQueue for a collection
   *
   * After that, oncommits of Transaction will queue into commit_queue.
   * And osd ShardThread will call oncommits.
   */
  // BlueStore 为已存在或待创建的集合记录非空队列，传空指针不会撤销先前设置。
  // 普通应用回调和提交回调都可进入该队列，MemStore 忽略此设置。
  virtual void set_collection_commit_queue(const coll_t &cid, ContextQueue *commit_queue) = 0;

  /**
   * Synchronous read operations
   */

  /**
   * exists -- Test for existence of object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @returns true if object exists, false otherwise
   */
  // 在句柄指定的集合内判断对象是否存在，空对象也可存在。
  virtual bool exists(CollectionHandle& c, const ghobject_t& oid) = 0;
  /**
   * set_collection_opts -- std::set pool options for a collectioninformation for an object
   *
   * @param cid collection
   * @param opts new collection options
   * @returns 0 on success, negative error code on failure.
   */
  // 把池级选项应用到该集合，失败由负返回值指示。
  virtual int set_collection_opts(
    CollectionHandle& c,
    const pool_opts_t& opts) = 0;

  /**
   * stat -- get information for an object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param st output information for the object
   * @param allow_eio if false, assert on -EIO operation failure
   * @returns 0 on success, negative error code on failure.
   */
  // 读取对象状态，允许返回输入输出错误时由调用者负责处理。
  virtual int stat(
    CollectionHandle &c,
    const ghobject_t& oid,
    struct stat *st,
    bool allow_eio = false) = 0;
  /**
   * read -- read a byte range of data from an object
   *
   * Note: if reading from an offset past the end of the object, we
   * return 0 (not, say, -EINVAL).
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param offset location offset of first byte to be read
   * @param len number of bytes to be read
   * @param bl output ceph::buffer::list
   * @param op_flags is CEPH_OSD_OP_FLAG_*
   * @returns number of bytes read on success, or negative error code on failure.
   */
   // 按字节偏移和长度读取，越过末尾返回零，BlueStore 和 MemStore 都用双零请求整对象。
   // BlueStore 在拼装结果时遇到校验错误才按配置重读，设备异步读返回的 -EIO 直接上报。
   virtual int read(
     CollectionHandle &c,
     const ghobject_t& oid,
     uint64_t offset,
     size_t len,
     ceph::buffer::list& bl,
     uint32_t op_flags = 0) = 0;

  /**
   * fiemap -- get extent std::map of data of an object
   *
   * Returns an encoded std::map of the extents of an object's data portion
   * (std::map<offset,size>).
   *
   * A non-enlightened implementation is free to return the extent (offset, len)
   * as the sole extent.
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param offset location offset of first byte to be read
   * @param len number of bytes to be read
   * @param bl output ceph::buffer::list for extent std::map information.
   * @returns 0 on success, negative error code on failure.
   */
   // 将逻辑数据区间编码到缓冲，各段由起始字节和长度表示。
   virtual int fiemap(CollectionHandle& c, const ghobject_t& oid,
		      uint64_t offset, size_t len, ceph::buffer::list& bl) = 0;
   // 直接返回偏移到长度的映射，调用方可据此组织分段读。
   virtual int fiemap(CollectionHandle& c, const ghobject_t& oid,
		      uint64_t offset, size_t len, std::map<uint64_t, uint64_t>& destmap) = 0;

  /**
   * readv -- read specfic intervals from an object;
   * caller must call fiemap to fill in the extent-map first.
   *
   * Note: if reading from an offset past the end of the object, we
   * return 0 (not, say, -EINVAL). Also the default version of readv
   * reads each extent separately synchronously, which can become horribly
   * inefficient if the physical layout of the pushing object get massively
   * fragmented and hence should be overridden by any real os that
   * cares about the performance..
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param m intervals to be read
   * @param bl output ceph::buffer::list
   * @param op_flags is CEPH_OSD_OP_FLAG_*
   * @returns number of bytes read on success, or negative error code on failure.
   */
   // 默认按区间顺序同步读取，遇到短读还会就地裁剪调用方的区间集。
   virtual int readv(
     CollectionHandle &c,
     const ghobject_t& oid,
     interval_set<uint64_t>& m,
     ceph::buffer::list& bl,
     uint32_t op_flags = 0) {
     // 只累计实际读到的字节，空区间集返回零。
     int total = 0;
     // 按偏移从小到大访问数据段，跳过段间空洞。
     for (auto p = m.begin(); p != m.end(); p++) {
       // 每段使用独立缓冲，便于判断实际返回长度。
       ceph::buffer::list t;
       // 沿用同一对象和读标志，将当前区间解释为字节范围。
       int r = read(c, oid, p.get_start(), p.get_len(), t, op_flags);
       // 读错立即返回，先前追加到输出的各段仍保留。
       if (r < 0)
         return r;
       // 以本次返回值累计总量，避免按请求长度高估末段。
       total += r;
       // prune fiemap, if necessary
       // 返回长度与区间不符时，将本段视为数据终点。
       if (p.get_len() != t.length()) {
          // 先保存当前项并前移游标，删除时仍能访问下一项。
          auto save = p++;
          // 本段没有数据就连同区间一起丢弃。
          if (t.length() == 0) {
            m.erase(save); // Remove this empty interval
          } else {
            // 短读仍有有效前缀，缩短区间后移交这部分数据。
            save.set_len(t.length()); // fix interval length
            bl.claim_append(t);
          }
          // Remove any other follow-up intervals present too
          // 后续区间均超出本次读到的终点，逐个从映射移除。
          while (p != m.end()) {
            // 先取得后继，避免删除后再推进失效的迭代器。
            save = p++;
            m.erase(save);
          }
          // 裁剪后已无剩余区间可读。
          break;
       }
       // 完整读到的段直接接到输出末尾，不为间隙补零。
       bl.claim_append(t);
     }
     // 返回本次追加的数据量，不计调用前已有内容。
     return total;
   }

  /**
   * dump_onode -- dumps onode metadata in human readable form,
     intended primiarily for debugging
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param section_name section name to create and print under
   * @param f Formatter class instance to print to
   * @returns 0 on success, negative error code on failure.
   */
  virtual int dump_onode(
    CollectionHandle &c,
    const ghobject_t& oid,
    const std::string& section_name,
    ceph::Formatter *f) {
    return -ENOTSUP;
  }

  /**
   * getattr -- get an xattr of an object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param name name of attr to read
   * @param value place to put output result.
   * @returns 0 on success, negative error code on failure.
   */
  // 按名读取单个扩展属性的完整二进制值。
  virtual int getattr(CollectionHandle &c, const ghobject_t& oid,
		      const char *name, ceph::buffer::ptr& value) = 0;

  /**
   * getattr -- get an xattr of an object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param name name of attr to read
   * @param value place to put output result.
   * @returns 0 on success, negative error code on failure.
   */
  // 将指针形式的属性结果适配成缓冲链表。
  int getattr(
    CollectionHandle &c, const ghobject_t& oid,
    const std::string& name, ceph::buffer::list& value) {
    ceph::buffer::ptr bp;
    // 调用后端的单属性读取接口并保留原始返回码。
    int r = getattr(c, oid, name.c_str(), bp);
    // 此处无条件追加缓冲，调用者须检查返回码判断属性是否有效。
    value.push_back(bp);
    return r;
  }

  /**
   * getattrs -- get all of the xattrs of an object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param aset upon success, will contain exactly the object attrs
   * @returns 0 on success, negative error code on failure.
   */
  // 一次读取对象的全部扩展属性，结果不含同名的对象映射项。
  virtual int getattrs(CollectionHandle &c, const ghobject_t& oid,
		       std::map<std::string,ceph::buffer::ptr, std::less<>>& aset) = 0;

  /**
   * getattrs -- get all of the xattrs of an object
   *
   * @param cid collection for object
   * @param oid oid of object
   * @param aset upon success, will contain exactly the object attrs
   * @returns 0 on success, negative error code on failure.
   */
  // 将后端返回的各属性值逐项转换为缓冲链表。
  int getattrs(CollectionHandle &c, const ghobject_t& oid,
	       std::map<std::string,ceph::buffer::list,std::less<>>& aset) {
    std::map<std::string,ceph::buffer::ptr,std::less<>> bmap;
    // 先用指针值映射接收后端结果。
    int r = getattrs(c, oid, bmap);
    // 即使读取失败也会清掉旧输出，不能依赖旧值恢复。
    aset.clear();
    // 以原属性名建立输出项，每项附加自己的二进制值。
    for (auto i = bmap.begin(); i != bmap.end(); ++i) {
      aset[i->first].append(i->second);
    }
    // 转换不改变底层读取的成功或失败状态。
    return r;
  }


  // collections

  /**
   * list_collections -- get all of the collections known to this ObjectStore
   *
   * @param ls std::list of the collections in sorted order.
   * @returns 0 on success, negative error code on failure.
   */
  // 枚举存储已知的集合标识，供根目录等调用方逐项访问。
  virtual int list_collections(std::vector<coll_t>& ls) = 0;

  /**
   * does a collection exist?
   *
   * @param c collection
   * @returns true if it exists, false otherwise
   */
  // 仅查集合是否存在，无需先取得句柄。
  virtual bool collection_exists(const coll_t& c) = 0;

  /**
   * is a collection empty?
   *
   * @param c collection
   * @param empty true if the specified collection is empty, false otherwise
   * @returns 0 on success, negative error code on failure.
   */
  // 返回码描述查询是否成功，成功后才能依据输出布尔值决定是否删除集合。
  virtual int collection_empty(CollectionHandle& c, bool *empty) = 0;

  /**
   * return the number of significant bits of the coll_t::pgid.
   *
   * This should return what the last create_collection or split_collection
   * std::set.  A legacy backend may return -EAGAIN if the value is unavailable
   * (because we upgraded from an older version, e.g., FileStore).
   */
  // 返回集合哈希的有效位数，负值不能用作移位量。
  virtual int collection_bits(CollectionHandle& c) = 0;


  /**
   * std::list contents of a collection that fall in the range [start, end) and no more than a specified many result
   *
   * @param c collection
   * @param start list object that sort >= this value
   * @param end list objects that sort < this value
   * @param max return no more than this many results
   * @param seq return no objects with snap < seq
   * @param ls [out] result
   * @param next [out] next item sorts >= this value
   * @return zero on success, or negative error
   */
  // 按左闭右开范围最多返回指定数量的对象，下一批从输出游标继续。
  virtual int collection_list(CollectionHandle &c,
			      const ghobject_t& start, const ghobject_t& end,
			      int max,
			      std::vector<ghobject_t> *ls, ghobject_t *next) = 0;

  // 保留旧枚举入口，后端可以单独覆盖其排序行为。
  virtual int collection_list_legacy(CollectionHandle &c,
                                     const ghobject_t& start,
                                     const ghobject_t& end, int max,
                                     std::vector<ghobject_t> *ls,
                                     ghobject_t *next) {
    // 默认沿用当前枚举实现的区间、数量限制和续读游标。
    return collection_list(c, start, end, max, ls, next);
  }

  /// OMAP
  /// Get omap contents
  // 同时取得对象映射的头和全部键值，调用方需容纳完整结果。
  virtual int omap_get(
    CollectionHandle &c,     ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value std::map
    ) = 0;

  /// Get omap header
  // 只读独立的映射头，允许输入输出错误时由调用方检查返回码。
  virtual int omap_get_header(
    CollectionHandle &c,     ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    bool allow_eio = false ///< [in] don't assert on eio
    ) = 0;

  /// Get key values
  // 按给定键集合取值，须检查结果是否含键以区分缺失和空值。
  virtual int omap_get_values(
    CollectionHandle &c,         ///< [in] Collection containing oid
    const ghobject_t &oid,       ///< [in] Object containing omap
    const std::set<std::string> &keys,     ///< [in] Keys to get
    std::map<std::string, ceph::buffer::list> *out ///< [out] Returned keys and values
    ) = 0;

  /// Filters keys into out which are defined on oid
  // 仅返回已存在的键子集，避免传回各键对应的值。
  virtual int omap_check_keys(
    CollectionHandle &c,     ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out         ///< [out] Subset of keys defined on oid
    ) = 0;

  // 将起始键和是否包含该键一起传给后端迭代器。
  struct omap_iter_seek_t {
    // 按用户键定位，后端负责补齐对象的内部键前缀。
    std::string seek_position;
    // 默认包含起点，分页续读可选择跳过上一页末键。
    enum {
      // start with provided key (seek_position), if it exists
      // 从首个大于或等于起始键的条目开始。
      LOWER_BOUND,
      // skip provided key (seek_position) even if it exists
      // 从首个严格大于起始键的条目继续。
      UPPER_BOUND
    } seek_type = LOWER_BOUND;
    // 空键配合包含起点的查找覆盖整个键空间。
    static omap_iter_seek_t min_lower_bound() { return {}; }
  };
  // 访问函数逐键决定是否继续扫描。
  enum class omap_iter_ret_t {
    // 提前结束，迭代接口以正值告知调用方。
    STOP,
    // 请求下一项，遍历自然结束时接口返回零。
    NEXT
  };
  /**
   * Iterate over object map with user-provided callable
   *
   * Warning!  The callable is executed under lock on bluestore
   * operations in c.  Do not use bluestore methods on c while
   * iterating. (Filling in a transaction is no problem).
   *
   * @param c collection
   * @param oid object
   * @param start_from where the iterator should point to at
   *                   the beginning
   * @param visitor callable that takes OMAP key and corresponding
   *                value as string_views and controls iteration
   *                by the return. It is executed for every object's
   *                OMAP entry from `start_from` till end of the
   *                object's OMAP or till the iteration is stopped
   *                by `STOP`. Please note that if there is no such
   *                entry, `visitor` will be called 0 times.
   * @return  - error code (negative value) on failure,
   *          - positive value when the iteration has been
   *            stopped (omap_iter_ret_t::STOP) by the callable,
   *          - 0 otherwise.
   */
  // 访问函数只借用本次键值视图，跨调用保存时需要复制。
  // BlueStore 在集合读锁内取得迭代器后解锁再访问，MemStore 在对象的映射读锁内调用访问函数。
  // 遵循接口的重入限制，访问期间可构造事务，避免再次操作同一集合。
  virtual int omap_iterate(
    CollectionHandle &c,
    const ghobject_t &oid,
    omap_iter_seek_t start_from,
    std::function<omap_iter_ret_t(std::string_view,
                                  std::string_view)> visitor
  ) = 0;

  // 默认不提供独立的日志刷写入口。
  virtual int flush_journal() { return -EOPNOTSUPP; }

  virtual int dump_journal(std::ostream& out) { return -EOPNOTSUPP; }

  // 按名创建存储级快照需要具体后端支持。
  virtual int snapshot(const std::string& name) { return -EOPNOTSUPP; }

  /**
   * Set and get internal fsid for this instance. No external data is modified
   */
  // 设置实例内部的存储标识，本接口不改外部记录。
  virtual void set_fsid(uuid_d u) = 0;
  // 读取当前实例保存的标识。
  virtual uuid_d get_fsid() = 0;

  /**
  * Estimates additional disk space used by the specified amount of objects and caused by file allocation granularity and metadata store
  * - num objects - total (including witeouts) object count to measure used space for.
  */
  // 按对象总数估算分配粒度和元数据带来的额外字节数，计数时也包括删除标记对象。
  virtual uint64_t estimate_objects_overhead(uint64_t num_objects) = 0;


  // DEBUG
  virtual void inject_data_error(const ghobject_t &oid) {}
  virtual void inject_mdata_error(const ghobject_t &oid) {}

  // 主动压实需后端提供实现，基类报告不支持。
  virtual int compact() { return -ENOTSUP; }
  // 默认不宣称后端自带数据校验能力。
  virtual bool has_builtin_csum() const {
    return false;
  }
};

#endif
