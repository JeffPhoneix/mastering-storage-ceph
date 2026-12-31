// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013- Sage Weil <sage@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef CEPH_MEMSTORE_H
#define CEPH_MEMSTORE_H

#include <atomic>
#include <mutex>
#include <shared_mutex> // for std::shared_lock
#include <unordered_map>

#include <boost/intrusive_ptr.hpp>

#include "common/Finisher.h"
#include "common/RefCountedObj.h"
#include "os/ObjectStore.h"
#include "PageSet.h"
#include "include/ceph_assert.h"

// 事务直接修改内存对象，指定路径时另在挂载和卸载之间读写集合映像。
class MemStore : public ObjectStore {
public:
  // 两种数据布局共用对象元数据和引用计数，数据访问由派生类实现。
  struct Object : public RefCountedObject {
    // 单独串行化扩展属性表的查询、覆盖与删除。
    ceph::mutex xattr_mutex{ceph::make_mutex("MemStore::Object::xattr_mutex")};
    // 头部和键值共用一把锁，遍历取共享锁，修改取独占锁。
    ceph::shared_mutex omap_mutex{ceph::make_shared_mutex("MemStore::Object::omap_mutex")};
    // 按属性名保存二进制值，查找时可直接使用兼容的字符串键。
    std::map<std::string,ceph::buffer::ptr,std::less<>> xattr;
    // 对象映射头可单独替换，清空映射时一起清除。
    ceph::buffer::list omap_header;
    // 按键排序，支持从指定键起遍历和按半开区间删除。
    std::map<std::string,ceph::buffer::list> omap;

    // 两个集合索引及进行中的操作通过引用共同持有对象。
    using Ref = ceph::ref_t<Object>;

    // interface for object data
    // 返回包含空洞的逻辑字节数，用于读边界和容量记账。
    virtual size_t get_size() const = 0;
    // 调用者先把请求裁到对象末尾，成功返回读取字节数。
    virtual int read(uint64_t offset, uint64_t len, ceph::buffer::list &bl) = 0;
    // 从字节偏移处覆盖输入数据，越过旧末尾时扩展对象。
    virtual int write(uint64_t offset, const ceph::buffer::list &bl) = 0;
    // 从同布局的源对象复制指定字节段，目标起点可不同。
    virtual int clone(Object *src, uint64_t srcoff, uint64_t len,
                      uint64_t dstoff) = 0;
    // 把逻辑长度调整到指定字节数，扩展部分读作零。
    virtual int truncate(uint64_t offset) = 0;
    // 派生类负责保存数据布局及公共元数据。
    virtual void encode(ceph::buffer::list& bl) const = 0;
    // 按集合选择的布局从当前位置恢复对象。
    virtual void decode(ceph::buffer::list::const_iterator& p) = 0;

    // 两种布局都把公共字段放在各自数据之后。
    void encode_base(ceph::buffer::list& bl) const {
      using ceph::encode;
      // 属性表、映射头和键值表按固定次序连续编码。
      encode(xattr, bl);
      encode(omap_header, bl);
      encode(omap, bl);
    }
    // 从派生类读完数据后留下的游标继续恢复元数据。
    void decode_base(ceph::buffer::list::const_iterator& p) {
      using ceph::decode;
      // 读写次序必须一致，头部长度决定后续键值表的起点。
      decode(xattr, p);
      decode(omap_header, p);
      decode(omap, p);
    }

    void dump(ceph::Formatter *f) const {
      f->dump_int("data_len", get_size());
      f->dump_int("omap_header_len", omap_header.length());

      f->open_array_section("xattrs");
      for (auto p = xattr.begin(); p != xattr.end(); ++p) {
	f->open_object_section("xattr");
	f->dump_string("name", p->first);
	f->dump_int("length", p->second.length());
	f->close_section();
      }
      f->close_section();

      f->open_array_section("omap");
      for (auto p = omap.begin(); p != omap.end(); ++p) {
	f->open_object_section("pair");
	f->dump_string("key", p->first);
	f->dump_int("length", p->second.length());
	f->close_section();
      }
      f->close_section();
    }
  protected:
    // 仅允许派生类构造具备实际数据布局的对象。
    Object() = default;
  };
  // 在索引锁外继续访问对象时保留强引用。
  using ObjectRef = Object::Ref;

  // 分页实现留在源文件中，由集合工厂按需实例化。
  struct PageSetObject;
  // 集合同时持有对象目录和用来串行提交事务的锁。
  struct Collection : public CollectionImpl {
    // 保存拆分匹配所用的位数，集合编码未包含此字段。
    int bits = 0;
    // 创建分页对象时通过上下文取得配置的页长。
    CephContext *cct;
    // 新集合从配置选布局，恢复时以集合文件中的标记为准。
    bool use_page_set;
    // 按完整对象标识快速查找，与有序表指向同一对象。
    std::unordered_map<ghobject_t, ObjectRef> object_hash;  ///< for lookup
    // 按对象标识顺序分页列举，拆分和序列化也沿此表扫描。
    std::map<ghobject_t, ObjectRef> object_map;        ///< for iteration
    // 集合自身的属性随集合编码，与各对象的属性分开。
    std::map<std::string,ceph::buffer::ptr> xattr;
    /// for object_{map,hash}
    // 共享读目录，增删时独占更新两张索引，锁不覆盖后续对象数据访问。
    ceph::shared_mutex lock{
      ceph::make_shared_mutex("MemStore::Collection::lock", true, false)};

    // 普通销毁路径置假，让仍持有旧句柄的读者识别集合已删除。
    bool exists = true;
    // 按提交句柄串行执行整批事务，直到同步通知完成且异步通知已入队。
    ceph::mutex sequencer_mutex{
      ceph::make_mutex("MemStore::Collection::sequencer_mutex")};

    // 目录和外部句柄共同持有集合，移出目录后引用仍可存活。
    typedef boost::intrusive_ptr<Collection> Ref;

    // 按当前集合布局创建空对象，恢复与首次写入共用此入口。
    ObjectRef create_object() const;

    // NOTE: The lock only needs to protect the object_map/hash, not the
    // contents of individual objects.  The osd is already sequencing
    // reads and writes, so we will never see them concurrently at this
    // level.

    // 只查找已有对象，未命中返回空引用。
    ObjectRef get_object(ghobject_t oid) {
      // 在共享锁内从哈希表取得强引用，避免取值时目录被改写。
      std::shared_lock l{lock};
      auto o = object_hash.find(oid);
      // 查找失败不向目录插入空条目。
      if (o == object_hash.end())
	return ObjectRef();
      return o->second;
    }

    // 在同一临界区完成查找和首次创建。
    ObjectRef get_or_create_object(ghobject_t oid) {
      // 独占目录直到两张表都可见同一个对象。
      std::lock_guard l{lock};
      // 先尝试占用哈希键，已有对象保留原引用。
      auto result = object_hash.emplace(oid, ObjectRef());
      // 仅新键需要分配对象并补入有序表。
      if (result.second)
        object_map[oid] = result.first->second = create_object();
      return result.first->second;
    }

    // 卸载时编码集合属性、布局和对象序列，目录锁与拆分位数不写入。
    void encode(ceph::buffer::list& bl) const {
      ENCODE_START(1, 1, bl);
      encode(xattr, bl);
      // 布局标记必须先于对象内容，解码端据此选择派生类。
      encode(use_page_set, bl);
      // 对象条目数按三十二位无符号值保存。
      uint32_t s = object_map.size();
      encode(s, bl);
      // 每条先写对象标识，再调用对应布局的编码方法。
      for (auto p = object_map.begin(); p != object_map.end(); ++p) {
	encode(p->first, bl);
	p->second->encode(bl);
      }
      ENCODE_FINISH(bl);
    }
    // 按版本读取集合映像并为每个对象重建两张索引。
    void decode(ceph::buffer::list::const_iterator& p) {
      DECODE_START(1, p);
      decode(xattr, p);
      // 覆盖当前配置，以免用不同布局解释原有数据。
      decode(use_page_set, p);
      uint32_t s;
      decode(s, p);
      // 按已编码的条目数推进同一个游标。
      while (s--) {
	ghobject_t k;
	// 先取对象键，再创建与文件布局一致的空实例。
	decode(k, p);
	auto o = create_object();
	// 解出数据和元数据之后才发布到两张表。
	o->decode(p);
	object_map.insert(std::make_pair(k, o));
	object_hash.insert(std::make_pair(k, o));
      }
      DECODE_FINISH(p);
    }

    // 按有序表累计逻辑字节数，避免同一目录的哈希索引重复计入。
    uint64_t used_bytes() const {
      uint64_t result = 0;
      // 逐对象取逻辑长度，未分配的空洞也占用此统计值。
      for (auto p = object_map.begin(); p != object_map.end(); ++p) {
        result += p->second->get_size();
      }

      return result;
    }

    // 事务在提交线程内执行，此处不等待异步回调或写集合文件。
    void flush() override {
    }
    // 直接返回已完成，按接口约定不接管传入的回调。
    bool flush_commit(Context *c) override {
      return true;
    }

  private:
    FRIEND_MAKE_REF(Collection);
    // 创建时记住集合标识和布局，暂存阶段尚未设置拆分位数。
    explicit Collection(CephContext *cct, coll_t c)
      : CollectionImpl(cct, c),
	cct(cct),
	use_page_set(cct->_conf->memstore_page_set) {}
  };
  // 内部使用具体集合引用访问索引和排序锁。
  typedef Collection::Ref CollectionRef;

private:
  // 正式集合目录供打开、列举和事务查找使用。
  std::unordered_map<coll_t, CollectionRef> coll_map;
  /// rwlock to protect coll_map
  // 共享查找正式目录，独占修改正式目录和待创建目录。
  ceph::shared_mutex coll_lock{
    ceph::make_shared_mutex("MemStore::coll_lock")};
  // 暂存预创建句柄，创建操作执行后才进入正式目录。
  std::map<coll_t,CollectionRef> new_coll_map;

  /// In-memory metadata storage for when path is empty
  // 空路径模式下按键保存本实例的标识和后端类型等文本。
  std::map<std::string, std::string> meta_map;
  // 保护内存元数据查找和赋值，不参与集合事务排序。
  ceph::mutex meta_lock{ceph::make_mutex("MemStore::meta_lock")};

  // 只返回正式目录中的集合，缺失时由调用方决定错误语义。
  CollectionRef get_collection(const coll_t& cid);

  // 挂载后运行的回调线程接收异步应用和提交通知。
  Finisher finisher;

  // 跨集合累计对象逻辑字节变化，初始为零，装载时逐集合累加。
  std::atomic<uint64_t> used_bytes;

  // 顺序解释单个事务，遇到不可忽略的失败时不会撤销前序修改。
  void _do_transaction(Transaction& t);

  // 确保对象存在，已有内容保持不变。
  int _touch(const coll_t& cid, const ghobject_t& oid);
  // 在已有集合内按字节覆盖数据，长度须等于输入缓冲长度。
  int _write(const coll_t& cid, const ghobject_t& oid, uint64_t offset, size_t len,
	      const ceph::buffer::list& bl, uint32_t fadvise_flags = 0);
  // 将指定区间作为等长零数据写入。
  int _zero(const coll_t& cid, const ghobject_t& oid, uint64_t offset, size_t len);
  // 仅调整已有对象的逻辑长度。
  int _truncate(const coll_t& cid, const ghobject_t& oid, uint64_t size);
  // 从两张目录表移除对象并扣减逻辑用量。
  int _remove(const coll_t& cid, const ghobject_t& oid);
  // 按名称合并一批属性，保留未指定的属性。
  int _setattrs(const coll_t& cid, const ghobject_t& oid, std::map<std::string,ceph::buffer::ptr>& aset);
  // 删除单项时区分对象不存在和属性不存在。
  int _rmattr(const coll_t& cid, const ghobject_t& oid, const char *name);
  // 只清空扩展属性，保留数据与对象映射。
  int _rmattrs(const coll_t& cid, const ghobject_t& oid);
  // 从源起点复制全部源数据及元数据。
  int _clone(const coll_t& cid, const ghobject_t& oldoid, const ghobject_t& newoid);
  // 按独立源、目标偏移复制数据，返回裁剪后的长度。
  int _clone_range(const coll_t& cid, const ghobject_t& oldoid,
		   const ghobject_t& newoid,
		   uint64_t srcoff, uint64_t len, uint64_t dstoff);
  // 同时清空映射头和全部键值。
  int _omap_clear(const coll_t& cid, const ghobject_t &oid);
  // 接收事务编码的键值序列并逐项覆盖。
  int _omap_setkeys(const coll_t& cid, const ghobject_t &oid, ceph::buffer::list& aset_bl);
  // 接收编码的键名集合，缺失键可跳过。
  int _omap_rmkeys(const coll_t& cid, const ghobject_t &oid, ceph::buffer::list& keys_bl);
  // 删除从首键开始到末键之前的所有项。
  int _omap_rmkeyrange(const coll_t& cid, const ghobject_t &oid,
		       const std::string& first, const std::string& last);
  // 仅替换对象映射头，保留已有键值。
  int _omap_setheader(const coll_t& cid, const ghobject_t &oid, const ceph::buffer::list &bl);

  // 接受预计对象数提示，当前实现不据此预分配。
  int _collection_hint_expected_num_objs(const coll_t& cid, uint32_t pg_num,
      uint64_t num_objs) const { return 0; }
  // 发布预创建的集合句柄并设置拆分位数。
  int _create_collection(const coll_t& c, int bits);
  // 只有空集合才允许从正式目录移除。
  int _destroy_collection(const coll_t& c);
  // 将原集合中的对象引用加入目标集合，保留原索引。
  int _collection_add(const coll_t& cid, const coll_t& ocid, const ghobject_t& oid);
  // 当前实现要求源和目标指向同一集合。
  int _collection_move_rename(const coll_t& oldcid, const ghobject_t& oldoid,
			      coll_t cid, const ghobject_t& o);
  // 将指定低位匹配的对象迁入已创建的目标集合。
  int _split_collection(const coll_t& cid, uint32_t bits, uint32_t rem, coll_t dest);
  // 把全部对象转到目标集合后移除源目录项。
  int _merge_collection(const coll_t& cid, uint32_t bits, coll_t dest);

  // 先逐个写集合，再覆盖挂载所需的集合清单。
  int _save();
  // 按清单装载集合并重算各集合贡献的字节数。
  int _load();

  void dump(ceph::Formatter *f);
  void dump_all();

public:
  // 构造时只准备回调执行器并将用量置零，线程在挂载时启动。
  MemStore(CephContext *cct, const std::string& path)
    : ObjectStore(cct, path),
      finisher(cct),
      used_bytes(0) {}
  // 析构体不执行卸载，保存依赖显式调用卸载接口。
  ~MemStore() override { }

  // 返回工厂选择该后端所用的类型名。
  std::string get_type() override {
    return "memstore";
  }

  // 此实现不检测其他挂载者。
  bool test_mount_in_use() override {
    return false;
  }

  // 有路径时须成功恢复集合才能启动回调线程。
  int mount() override;
  // 排空并停止回调线程后按路径决定是否保存。
  int umount() override;

  int fsck(bool deep) override {
    return 0;
  }

  // 对象键在本后端没有额外校验限制。
  int validate_hobject_key(const hobject_t &obj) const override {
    return 0;
  }
  // 对外给出属性名长度上限，内存表自身不执行此检查。
  unsigned get_max_attr_name_length() override {
    return 256;  // arbitrary; there is no real limit internally
  }

  // 初始化存储标识、集合清单和后端类型。
  int mkfs() override;
  // 创建日志的接口直接成功，不分配日志文件。
  int mkjournal() override {
    return 0;
  }
  // 后端不请求外部日志。
  bool wants_journal() override {
    return false;
  }
  // 不接受通过日志设备持久化事务的配置。
  bool allows_journal() override {
    return false;
  }
  // 挂载不依赖日志存在。
  bool needs_journal() override {
    return false;
  }

  // 没有要追加到输出集合的设备名。
  int get_devices(std::set<std::string> *ls) override {
    // no devices for us!
    return 0;
  }

  // 返回配置容量与按逻辑用量估算的剩余字节数。
  int statfs(struct store_statfs_t *buf,
             osd_alert_list_t* alerts = nullptr) override;
  // 不提供按存储池拆分的容量统计。
  int pool_statfs(uint64_t pool_id, struct store_statfs_t *buf,
		  bool *per_pool_omap) override;

  // 已销毁集合或缺失对象均返回假。
  bool exists(CollectionHandle &c, const ghobject_t& oid) override;
  // 根据逻辑长度合成对象大小和块计数。
  int stat(CollectionHandle &c, const ghobject_t& oid,
	   struct stat *st, bool allow_eio = false) override;
  // 不支持通过池选项更改集合行为。
  int set_collection_opts(
    CollectionHandle& c,
    const pool_opts_t& opts) override;
  // 从零偏移读零长度表示读取整个对象。
  int read(
    CollectionHandle &c,
    const ghobject_t& oid,
    uint64_t offset,
    size_t len,
    ceph::buffer::list& bl,
    uint32_t op_flags = 0) override;
  // 保留基类其他区间查询重载。
  using ObjectStore::fiemap;
  // 将逻辑区间表编码到调用者的缓冲链。
  int fiemap(CollectionHandle& c, const ghobject_t& oid,
	     uint64_t offset, size_t len, ceph::buffer::list& bl) override;
  // 返回裁到对象末尾的单段映射，不区分稀疏页。
  int fiemap(CollectionHandle& c, const ghobject_t& oid, uint64_t offset,
	     size_t len, std::map<uint64_t, uint64_t>& destmap) override;
  // 查单项属性，属性缺失返回无数据错误。
  int getattr(CollectionHandle &c, const ghobject_t& oid, const char *name,
	      ceph::buffer::ptr& value) override;
  // 以对象当前全部属性替换输出表。
  int getattrs(CollectionHandle &c, const ghobject_t& oid,
	       std::map<std::string,ceph::buffer::ptr,std::less<>>& aset) override;

  // 将正式集合标识追加到调用者的列表。
  int list_collections(std::vector<coll_t>& ls) override;

  // 打开不会隐式创建集合或返回待发布句柄。
  CollectionHandle open_collection(const coll_t& c) override {
    return get_collection(c);
  }
  // 预建供提交使用的句柄，等待事务中的创建操作发布。
  CollectionHandle create_new_collection(const coll_t& c) override;

  // 不保存外部提交队列，异步通知统一交给实例的回调线程。
  void set_collection_commit_queue(const coll_t& cid,
				   ContextQueue *commit_queue) override {
  }

  // 仅检查正式集合目录是否包含此标识。
  bool collection_exists(const coll_t& c) override;
  // 通过句柄查询有序对象表是否为空。
  int collection_empty(CollectionHandle& c, bool *empty) override;
  // 返回集合当前用于匹配的位数。
  int collection_bits(CollectionHandle& c) override;
  // 在左闭右开区间列举对象，可选返回下次起点。
  int collection_list(CollectionHandle& cid,
		      const ghobject_t& start, const ghobject_t& end, int max,
		      std::vector<ghobject_t> *ls, ghobject_t *next) override;

  // 同一次加锁读取映射头和全部键值。
  using ObjectStore::omap_get;
  int omap_get(
    CollectionHandle& c,                ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
    ) override;

  // 仅读取映射头，不复制键值表。
  using ObjectStore::omap_get_header;
  /// Get omap header
  int omap_get_header(
    CollectionHandle& c,                ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    bool allow_eio = false ///< [in] don't assert on eio
    ) override;

  // 将命中的键值插入输出表，缺失键不报错。
  using ObjectStore::omap_get_values;
  /// Get key values
  int omap_get_values(
    CollectionHandle& c,                    ///< [in] Collection containing oid
    const ghobject_t &oid,       ///< [in] Object containing omap
    const std::set<std::string> &keys,     ///< [in] Keys to get
    std::map<std::string, ceph::buffer::list> *out ///< [out] Returned keys and values
    ) override;

  // 只输出命中的键名，省去复制值的开销。
  using ObjectStore::omap_check_keys;
  /// Filters keys into out which are defined on oid
  int omap_check_keys(
    CollectionHandle& c,                ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out         ///< [out] Subset of keys defined on oid
    ) override;

  // 按指定边界有序回调，主动停止返回一，自然结束返回零。
  int omap_iterate(
    CollectionHandle &c,   ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    omap_iter_seek_t start_from, ///< [in] where the iterator should point to at the beginning
    std::function<omap_iter_ret_t(std::string_view, std::string_view)> f
  ) override;

  // 以文本形式保存存储实例标识。
  void set_fsid(uuid_d u) override;
  // 读取标识并要求文本能解析为有效标识。
  uuid_d get_fsid() override;

  // 按路径是否为空选择内存表或基类文件接口。
  int write_meta(const std::string& key, const std::string& value) override;
  // 元数据键不存在时把错误交给调用者判断。
  int read_meta(const std::string& key, std::string *value) override;

  // 此估算接口不另计每个对象的管理开销。
  uint64_t estimate_objects_overhead(uint64_t num_objects) override {
    return 0; //do not care
  }

  objectstore_perf_stat_t get_cur_stats() override;
  void refresh_perf_counters() override {
  }
  const PerfCounters* get_perf_counters() const override {
    return nullptr;
  }


  // 整批同步修改内存后分发回调，成功返回不代表集合文件已写出。
  int queue_transactions(
    CollectionHandle& ch,
    std::vector<Transaction>& tls,
    TrackedOpRef op = TrackedOpRef(),
    ThreadPool::TPHandle *handle = NULL) override;
};




#endif
