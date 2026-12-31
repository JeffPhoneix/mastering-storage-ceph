// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
* Ceph - scalable distributed file system
*
* Copyright (C) 2012 Inktank, Inc.
*
* This is free software; you can redistribute it and/or
* modify it under the terms of the GNU Lesser General Public
* License version 2.1, as published by the Free Software
* Foundation. See file COPYING.
*/
#ifndef CEPH_MONITOR_DB_STORE_H
#define CEPH_MONITOR_DB_STORE_H

#include <algorithm>
#include <filesystem>
#include <set>
#include <map>
#include <string>
#include <boost/scoped_ptr.hpp>
#include <sstream>
#include <fstream>
#include "kv/KeyValueDB.h"

#include "include/buffer.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "include/encoding.h"
#include "include/types.h" // for version_t
#include "common/JSONFormatter.h"
#include "common/Finisher.h"
#include "common/errno.h"
#include "common/Clock.h"
#include "common/debug.h"
#include "common/safe_io.h"
#include "common/strtol.h"
#include "common/blkdev.h"
#include "common/PriorityCache.h"
#include "common/version.h"
#include "global/global_context.h" // for g_conf()

#define dout_context g_ceph_context

// Monitor 的本地存储把可复制的操作序列转换为键值批次，选举和接受票数由上层判断。
class MonitorDBStore
{
  // 保存 Monitor 数据目录，后端标记等独立文件与数据库目录并列。
  std::string path;
  // 独占由后端工厂创建的实例，关闭时释放其资源。
  boost::scoped_ptr<KeyValueDB> db;
  bool do_dump;
  int dump_fd_binary;
  std::ofstream dump_fd_json;
  ceph::JSONFormatter dump_fmt;
  

  // 单个 Finisher 顺序执行排队的写入和完成回调，直接调用 apply_transaction 不经过此队列。
  Finisher io_work;

  // 仅在后端打开且工作线程启动后置位，析构时要求已关闭。
  bool is_open;

 public:

  std::string get_devname() {
    char devname[4096] = {0}, partition[4096];
    get_device_by_path(path.c_str(), partition, devname,
		       sizeof(devname));
    return devname;
  }

  // 返回存放独立元数据文件的根目录。
  std::string get_path() {
    return path;
  }

  // returns the database store path
  // 创建、打开和恢复时都以同一子目录定位数据库。
  static std::string get_store_path(const std::string& path) {
    return (std::filesystem::path(path) / "store.db").string();
  }

  // 将后端的优先级缓存共享给外层缓存管理者。
  std::shared_ptr<PriorityCache::PriCache> get_priority_cache() const {
    return db->get_priority_cache();
  }

  // 一条操作同时携带命名空间和键，供接收提案的节点按原顺序重放。
  struct Op {
    // 单字节操作码决定应用时如何解释值和范围。
    uint8_t type;
    // 用服务前缀隔离不同服务的同名键和版本号。
    std::string prefix;
    // 单键操作只用 key，范围删除从 key 起直到 endkey 之前。
    std::string key, endkey;
    // 写操作保存已编码的值，删除和压缩请求仍保留空值字段。
    ceph::buffer::list bl;

    // 默认操作留给解码填充，零不是可执行的操作码。
    Op()
      : type(0) { }
    // 单键删除和整前缀压缩都无需携带值。
    Op(int t, const std::string& p, const std::string& k)
      : type(t), prefix(p), key(k) { }
    // 把写入内容随操作保留到事务编码或本地应用时。
    Op(int t, const std::string& p, const std::string& k, const ceph::buffer::list& b)
      : type(t), prefix(p), key(k), bl(b) { }
    // 范围删除与范围压缩共用起止键表示。
    Op(int t, const std::string& p, const std::string& start, const std::string& end)
      : type(t), prefix(p), key(start), endkey(end) { }

    // 将一条操作追加到事务编码中，固定字段次序便于跨版本读取。
    void encode(ceph::buffer::list& encode_bl) const {
      // 当前格式为第二版，兼容部分沿用第一版布局。
      ENCODE_START(2, 1, encode_bl);
      // 先写操作码和键的两个组成部分，随后写值。
      encode(type, encode_bl);
      encode(prefix, encode_bl);
      encode(key, encode_bl);
      encode(bl, encode_bl);
      // 第二版把结束键追加在旧字段之后。
      encode(endkey, encode_bl);
      // 回填本条操作的编码长度，供读端定位下一条。
      ENCODE_FINISH(encode_bl);
    }

    // 从共享游标读取一条操作，后续操作接着当前位置解析。
    void decode(ceph::buffer::list::const_iterator& decode_bl) {
      // 检查可读版本并取得本条记录的结束位置。
      DECODE_START(2, decode_bl);
      // 无论操作是否使用值，都要消费第一版的全部字段。
      decode(type, decode_bl);
      decode(prefix, decode_bl);
      decode(key, decode_bl);
      decode(bl, decode_bl);
      // 第一版没有结束键，不能从下一条记录借字节。
      if (struct_v >= 2)
	decode(endkey, decode_bl);
      // 按记录边界越过当前实现未识别的尾部扩展。
      DECODE_FINISH(decode_bl);
    }

    void dump(ceph::Formatter *f) const {
      f->dump_int("type", type);
      f->dump_string("prefix", prefix);
      f->dump_string("key", key);
      if (endkey.length()) {
	f->dump_string("endkey", endkey);
      }
    }

    // 估算编码字节数，计入六字节结构头、操作码和四个变长字段的长度前缀。
    int approx_size() const {
      return 6 + 1 +
	4 + prefix.size() +
	4 + key.size() +
	4 + endkey.size() +
	4 + bl.length();
    }

    static std::list<Op> generate_test_instances() {
      std::list<Op> ls;
      ls.emplace_back();
      // we get coverage here from the Transaction instances
      return ls;
    }
  };

  // 先声明事务，使事务本身也能按引用接收另一批操作。
  struct Transaction;
  // 队列和提案组装方可共享同一事务的生命周期。
  typedef std::shared_ptr<Transaction> TransactionRef;
  // 按加入顺序保存可编码的变更，构造操作时尚未写入数据库。
  struct Transaction {
    // 同键的多次变更也保留顺序，合并时直接移接链表节点。
    std::list<Op> ops;
    // bytes 估算编码字节数，keys 统计写删操作次数，范围删除也只计一次。
    uint64_t bytes, keys;

    // 空事务预留结构头、列表长度和两个八字节计数器的开销。
    Transaction() : bytes(6 + 4 + 8*2), keys(0) {}

    // 操作码会随提案传输，重放时按这些固定数值分派。
    enum {
      // 设置指定键的完整值。
      OP_PUT	= 1,
      // 删除一个前缀内的单键。
      OP_ERASE	= 2,
      // 请求在写批次成功后另行压缩。
      OP_COMPACT = 3,
      // 删除同一前缀内的一段键。
      OP_ERASE_RANGE = 4,
    };

    // 记录一次写入，即使同键已在本批次中出现也不合并。
    void put(const std::string& prefix, const std::string& key, const ceph::buffer::list& bl) {
      ops.push_back(Op(OP_PUT, prefix, key, bl));
      // 同步分块同时参考操作次数和新增操作的编码大小。
      ++keys;
      bytes += ops.back().approx_size();
    }

    // 按版本保存内容时，用十进制版本字符串作键。
    void put(const std::string& prefix, version_t ver, const ceph::buffer::list& bl) {
      std::ostringstream os;
      os << ver;
      put(prefix, os.str(), bl);
    }

    // 保存 last_committed 等标记时，版本号充当二进制值。
    void put(const std::string& prefix, const std::string& key, version_t ver) {
      using ceph::encode;
      ceph::buffer::list bl;
      // 编码方式与返回 version_t 的读取接口配对。
      encode(ver, bl);
      put(prefix, key, bl);
    }

    // 只记录删除意图，组装事务时不查询键是否存在。
    void erase(const std::string& prefix, const std::string& key) {
      ops.push_back(Op(OP_ERASE, prefix, key));
      // 删除也占用分块预算，即使没有值负载。
      ++keys;
      bytes += ops.back().approx_size();
    }

    // 删除历史版本时复用写入所用的十进制键格式。
    void erase(const std::string& prefix, version_t ver) {
      std::ostringstream os;
      os << ver;
      erase(prefix, os.str());
    }

    // 将左闭右开的区间交给后端，避免在这里逐键展开。
    void erase_range(const std::string& prefix, const std::string& begin,
		     const std::string& end) {
      ops.push_back(Op(OP_ERASE_RANGE, prefix, begin, end));
      // 不扫描实际命中数量，按一条范围操作记账。
      ++keys;
      bytes += ops.back().approx_size();
    }

    // 两端都为空表示压缩整个前缀，压缩操作不增加写删计数或估算字节数。
    void compact_prefix(const std::string& prefix) {
      ops.push_back(Op(OP_COMPACT, prefix, {}));
    }

    // 保存待压缩的边界，应用时再交给异步压缩接口。
    void compact_range(const std::string& prefix, const std::string& start,
		       const std::string& end) {
      ops.push_back(Op(OP_COMPACT, prefix, start, end));
    }

    // 把有序操作和预算计数一起封装成可传输的事务。
    void encode(ceph::buffer::list& bl) const {
      ENCODE_START(2, 1, bl);
      // 先写旧版也能读取的操作序列。
      encode(ops, bl);
      // 第二版附带组装阶段的计数，接收方无需遍历重算。
      encode(bytes, bl);
      encode(keys, bl);
      ENCODE_FINISH(bl);
    }

    // 解出整个操作列表，供 Paxos 将已接受的值并入提交批次。
    void decode(ceph::buffer::list::const_iterator& bl) {
      DECODE_START(2, bl);
      decode(ops, bl);
      // 旧格式缺少计数，解码时保留对象原有计数而不从列表推算。
      if (struct_v >= 2) {
	decode(bytes, bl);
	decode(keys, bl);
      }
      DECODE_FINISH(bl);
    }

    static std::list<Transaction> generate_test_instances() {
      std::list<Transaction> ls;
      ls.emplace_back();
      ls.emplace_back();
      ceph::buffer::list bl;
      bl.append("value");
      ls.back().put("prefix", "key", bl);
      ls.back().erase("prefix2", "key2");
      ls.back().erase_range("prefix3", "key3", "key4");
      ls.back().compact_prefix("prefix3");
      ls.back().compact_range("prefix4", "from", "to");
      return ls;
    }

    // 把来源操作移到当前批次尾部，来源链表被清空但计数未重置。
    void append(TransactionRef other) {
      ops.splice(ops.end(), other->ops);
      // 直接累加来源估值，合并多个小事务会重复计入事务头。
      keys += other->keys;
      bytes += other->bytes;
    }

    // 在独立事务中完整解码后再合并，避免半条记录进入目标列表。
    void append_from_encoded(ceph::buffer::list& bl) {
      auto other(std::make_shared<Transaction>());
      auto it = bl.cbegin();
      // 解码异常会在移接操作之前向调用方传播。
      other->decode(it);
      append(other);
    }

    // 根据操作列表判空，只有压缩请求的事务也有工作要做。
    bool empty() {
      return (size() == 0);
    }

    // 返回全部操作的条数，包含不参与 keys 统计的压缩请求。
    size_t size() const {
      return ops.size();
    }
    // 提供同步分块使用的写删操作计数。
    uint64_t get_keys() const {
      return keys;
    }
    // 返回组装时累计的估值，不能据此确定最终编码的精确长度。
    uint64_t get_bytes() const {
      return bytes;
    }

    void dump(ceph::Formatter *f, bool dump_val=false) const {
      f->open_object_section("transaction");
      f->open_array_section("ops");
      int op_num = 0;
      for (auto it = ops.begin(); it != ops.end(); ++it) {
	const Op& op = *it;
	f->open_object_section("op");
	f->dump_int("op_num", op_num++);
	switch (op.type) {
	case OP_PUT:
	  {
	    f->dump_string("type", "PUT");
	    f->dump_string("prefix", op.prefix);
	    f->dump_string("key", op.key);
	    f->dump_unsigned("length", op.bl.length());
	    if (dump_val) {
	      std::ostringstream os;
	      op.bl.hexdump(os);
	      f->dump_string("bl", os.str());
	    }
	  }
	  break;
	case OP_ERASE:
	  {
	    f->dump_string("type", "ERASE");
	    f->dump_string("prefix", op.prefix);
	    f->dump_string("key", op.key);
	  }
	  break;
	case OP_ERASE_RANGE:
	  {
	    f->dump_string("type", "ERASE_RANGE");
	    f->dump_string("prefix", op.prefix);
	    f->dump_string("start", op.key);
	    f->dump_string("end", op.endkey);
	  }
	  break;
	case OP_COMPACT:
	  {
	    f->dump_string("type", "COMPACT");
	    f->dump_string("prefix", op.prefix);
	    f->dump_string("start", op.key);
	    f->dump_string("end", op.endkey);
	  }
	  break;
	default:
	  {
	    f->dump_string("type", "unknown");
	    f->dump_unsigned("op_code", op.type);
	    break;
	  }
	}
	f->close_section();
      }
      f->close_section();
      f->dump_unsigned("num_keys", keys);
      f->dump_unsigned("num_bytes", bytes);
      f->close_section();
    }
  };

  // 在当前线程同步应用一个本地批次，Paxos 接受值与正式提交都可走此入口。
  int apply_transaction(MonitorDBStore::TransactionRef t) {
    // 每次申请独立的后端事务，后面按记录顺序填充。
    KeyValueDB::Transaction dbt = db->get_transaction();

    if (do_dump) {
      if (!g_conf()->mon_debug_dump_json) {
        ceph::buffer::list bl;
        t->encode(bl);
        bl.write_fd(dump_fd_binary);
      } else {
        t->dump(&dump_fmt, true);
        dump_fmt.flush(dump_fd_json);
        dump_fd_json.flush();
      }
    }

    // 单独收集压缩请求，避免在对应写入成功前启动压缩。
    std::list<std::pair<std::string, std::pair<std::string,std::string>>> compact;
    // 顺序翻译所有操作，使同一键的后续修改排在前一次之后。
    for (auto it = t->ops.begin(); it != t->ops.end(); ++it) {
      const Op& op = *it;
      switch (op.type) {
      case Transaction::OP_PUT:
	// 将完整值交给指定前缀下的键。
	dbt->set(op.prefix, op.key, op.bl);
	break;
      case Transaction::OP_ERASE:
	// 仅移除指定键，保留同一服务的其他版本。
	dbt->rmkey(op.prefix, op.key);
	break;
      case Transaction::OP_ERASE_RANGE:
	// 后端负责删除起点到终点之前的键。
	dbt->rm_range_keys(op.prefix, op.key, op.endkey);
	break;
      case Transaction::OP_COMPACT:
	// 保留前缀和两端边界，待同步提交完成后再分派。
	compact.push_back(make_pair(op.prefix, make_pair(op.key, op.endkey)));
	break;
      default:
	derr << __func__ << " unknown op type " << op.type << dendl;
	// 未知操作不能跳过，否则重放同一提案会产生不同状态。
	ceph_abort();
	break;
      }
    }
    // 跟随者在同步写入提案值后才回 ACCEPT，领导者要等当前 quorum 全员接受才提交服务变更。
    int r = db->submit_transaction_sync(dbt);
    // 只有写批次成功才启动积累的压缩任务。
    if (r >= 0) {
      // 按出现顺序派发请求，不等待后台压缩结束。
      while (!compact.empty()) {
	// 两个空边界共同标识整前缀压缩，其余组合走范围接口。
	if (compact.front().second.first == std::string() &&
	    compact.front().second.second == std::string())
	  db->compact_prefix_async(compact.front().first);
	else
	  db->compact_range_async(compact.front().first, compact.front().second.first, compact.front().second.second);
	// 已交给后端的请求从本地待办列表移除。
	compact.pop_front();
      }
    } else {
      // 写失败直接终止进程，不能把未保存的状态当作已接受或已提交。
      ceph_abort_msg("failed to write to db");
    }
    return r;
  }

  // 将事务和完成通知绑定为一个工作项，交由存储线程串行执行。
  struct C_DoTransaction : public Context {
    // 借用存储实例，关闭前须确保工作项不再访问它。
    MonitorDBStore *store;
    // 持有事务引用，使提交者返回后操作列表仍有效。
    MonitorDBStore::TransactionRef t;
    // 工作线程在写入返回后负责完成此回调。
    Context *oncommit;
    // 构造时只保存执行所需的对象，不在入队线程写库。
    C_DoTransaction(MonitorDBStore *s, MonitorDBStore::TransactionRef t,
		    Context *f)
      : store(s), t(t), oncommit(f)
    {}
    // Finisher 执行此项时，以实际写入结果完成调用方的通知。
    void finish(int r) override {
      /* The store serializes writes.  Each transaction is handled
       * sequentially by the io_work Finisher.  If a transaction takes longer
       * to apply its state to permanent storage, then no other transaction
       * will be handled meanwhile.
       *
       * We will now randomly inject random delays.  We can safely sleep prior
       * to applying the transaction as it won't break the model.
       */
      double delay_prob = g_conf()->mon_inject_transaction_delay_probability;
      if (delay_prob && (rand() % 10000 < delay_prob * 10000.0)) {
        utime_t delay;
        double delay_max = g_conf()->mon_inject_transaction_delay_max;
        delay.set_from_double(delay_max * (double)(rand() % 10000) / 10000.0);
        lsubdout(g_ceph_context, mon, 1)
          << "apply_transaction will be delayed for " << delay
          << " seconds" << dendl;
        delay.sleep();
      }
      // 同步应用结束后才能推进当前提案的本地提交状态。
      int ret = store->apply_transaction(t);
      // 此处未持有 Finisher 队列锁，Paxos 回调自行取得 Monitor 锁并检查关闭状态。
      oncommit->complete(ret);
    }
  };

  /**
   * queue transaction
   *
   * Queue a transaction to commit asynchronously.  Trigger a context
   * on completion (without any locks held).
   */
  // 排队返回仅表示已移交，调用方通过 oncommit 获知本地写入结果。
  void queue_transaction(MonitorDBStore::TransactionRef t,
			 Context *oncommit) {
    // 工作项随队列交给 Finisher，后续排队事务要等当前回调返回。
    io_work.queue(new C_DoTransaction(this, t, oncommit));
  }

  /**
   * block and flush all io activity
   */
  // 等待队列和正在执行的回调都结束，Monitor 等待前会释放回调需要的锁。
  void flush() {
    // 此等待只覆盖该 Finisher，不等待后端异步压缩。
    io_work.wait_for_empty();
  }

  // 同步提供方通过此游标把本地键值分批转成可重放事务。
  class StoreIteratorImpl {
  protected:
    // 耗尽底层迭代器时置位，分块预算不足时仍可继续读取。
    bool done;
    // 分块因限额中断时记录尚未纳入的首个前缀和键。
    std::pair<std::string,std::string> last_key;
    ceph::buffer::list crc_bl;

    // 新游标尚未扫完，是否有数据还取决于底层位置。
    StoreIteratorImpl() : done(false) { }
    // 随具体同步实现释放迭代资源。
    virtual ~StoreIteratorImpl() { }

    // 由派生类判断当前位置能否取键。
    virtual bool _is_valid() = 0;

  public:
    __u32 crc() {
      if (g_conf()->mon_sync_debug)
	return crc_bl.crc32c(0);
      return 0;
    }
    // 返回最近一次因限额停下的位置，扫到末尾不会重写它。
    std::pair<std::string,std::string> get_last_key() {
      return last_key;
    }
    // 只检查扫描状态，剩余键可能全部被前缀过滤掉。
    virtual bool has_next_chunk() {
      return !done && _is_valid();
    }
    // 向给定事务追加数据，按估算字节数和写删次数控制分块。
    virtual void get_chunk_tx(TransactionRef tx, uint64_t max_bytes,
			      uint64_t max_keys) = 0;
    // 只消费匹配的键名，不构造包含值的同步事务。
    virtual std::pair<std::string,std::string> get_next_key() = 0;
  };
  // 同步会话跨多轮请求持有同一游标。
  typedef std::shared_ptr<StoreIteratorImpl> Synchronizer;

  // 用全库迭代器扫描多个服务，只导出指定前缀。
  class WholeStoreIteratorImpl : public StoreIteratorImpl {
    // 底层位置跨块保留，下一次读取从未消费的键继续。
    KeyValueDB::WholeSpaceIterator iter;
    // 复制同步目标集合，后续扫描不依赖调用方容器的寿命。
    std::set<std::string> sync_prefixes;

  public:
    // 接管已定位的迭代器引用并固定本次同步的服务范围。
    WholeStoreIteratorImpl(KeyValueDB::WholeSpaceIterator iter,
			   std::set<std::string> &prefixes)
      : StoreIteratorImpl(),
	iter(iter),
	sync_prefixes(prefixes)
    { }

    // 派生对象释放时一并释放前缀集合和迭代器引用。
    ~WholeStoreIteratorImpl() override { }

    /**
     * Obtain a chunk of the store
     *
     * @param bl	    Encoded transaction that will recreate the chunk
     * @param first_key	    Pair containing the first key to obtain, and that
     *			    will contain the first key in the chunk (that may
     *			    differ from the one passed on to the function)
     * @param last_key[out] Last key in the chunk
     */
    // 在现有事务预算内尽量填充本块，允许空事务接收一个超大键值。
    void get_chunk_tx(TransactionRef tx, uint64_t max_bytes,
		      uint64_t max_keys) override {
      using ceph::encode;
      // 调用方须在游标耗尽前通过有效性检查。
      ceph_assert(done == false);
      ceph_assert(iter->valid() == true);

      // 每轮取出前缀和键，过滤掉不参与本次同步的命名空间。
      while (iter->valid()) {
	std::string prefix(iter->raw_key().first);
	std::string key(iter->raw_key().second);
	// 只为目标前缀读取值，跳过的键不消耗事务预算。
	if (sync_prefixes.count(prefix)) {
	  ceph::buffer::list value = iter->value();
	  // 首条无条件放行以保证进度，非空时要求估算总量严格小于字节上限且还有键配额。
	  if (tx->empty() ||
	      (tx->get_bytes() + value.length() + key.size() +
	       prefix.size() < max_bytes &&
	       tx->get_keys() < max_keys)) {
	    // NOTE: putting every key in a separate transaction is
	    // questionable as far as efficiency goes
	    // 将当前键值包装成单独写入，再把操作及估算开销移入输出事务。
	    auto tmp(std::make_shared<Transaction>());
	    tmp->put(prefix, key, value);
	    tx->append(tmp);
	    if (g_conf()->mon_sync_debug) {
	      encode(prefix, crc_bl);
	      encode(key, crc_bl);
	      encode(value, crc_bl);
	    }
	  } else {
	    // 预算不足时保留当前键并直接返回，下一轮仍从这里读取。
	    last_key.first = prefix;
	    last_key.second = key;
	    return;
	  }
	}
	// 已加入或已过滤的键都可越过。
	iter->next();
      }
      ceph_assert(iter->valid() == false);
      // 只有遍历到底才标记结束，最后一块可能没有匹配项。
      done = true;
    }

    // 返回下一个匹配的复合键并把游标移到它之后。
    std::pair<std::string,std::string> get_next_key() override {
      ceph_assert(iter->valid());

      // 连续跳过不在同步集合内的前缀。
      for (; iter->valid(); iter->next()) {
	std::pair<std::string,std::string> r = iter->raw_key();
        if (sync_prefixes.count(r.first) > 0) {
          // 命中后先推进再返回，避免下次重复交付。
          iter->next();
          return r;
        }
      }
      // 后续没有匹配键时返回空字符串对。
      return std::pair<std::string,std::string>();
    }

    // 把底层位置的有效性提供给分块检查。
    bool _is_valid() override {
      return iter->valid();
    }
  };

  // 创建跨前缀的同步游标，可指定需要越过的起始键。
  Synchronizer get_synchronizer(std::pair<std::string,std::string> &key,
				std::set<std::string> &prefixes) {
    KeyValueDB::WholeSpaceIterator iter;
    // 获取全库视图以便在同一次扫描中跨越服务边界。
    iter = db->get_wholespace_iterator();

    // 两部分都非空才严格越过给定键，直接沿用原游标则不会跳过限额处的键。
    if (!key.first.empty() && !key.second.empty())
      iter->upper_bound(key.first, key.second);
    else
      // 不完整的起始位置按全库开头处理。
      iter->seek_to_first();

    // 将已定位的游标与前缀过滤条件一起交给同步会话。
    return std::shared_ptr<StoreIteratorImpl>(
	new WholeStoreIteratorImpl(iter, prefixes)
    );
  }

  // 获取单个服务的迭代器，返回前定位到该前缀的首项。
  KeyValueDB::Iterator get_iterator(const std::string &prefix) {
    // 要求明确指定服务，全库扫描使用无参重载。
    ceph_assert(!prefix.empty());
    KeyValueDB::Iterator iter = db->get_iterator(prefix);
    iter->seek_to_first();
    return iter;
  }

  // 获取从首项开始的全库迭代器，不做同步前缀过滤。
  KeyValueDB::WholeSpaceIterator get_iterator() {
    KeyValueDB::WholeSpaceIterator iter;
    iter = db->get_wholespace_iterator();
    iter->seek_to_first();
    return iter;
  }

  // 读取原始值并原样返回后端状态码，要求输出缓冲区为空。
  int get(const std::string& prefix, const std::string& key, ceph::buffer::list& bl) {
    ceph_assert(bl.length() == 0);
    return db->get(prefix, key, &bl);
  }

  // 读取指定版本的内容，键的十进制表示与写入端一致。
  int get(const std::string& prefix, const version_t ver, ceph::buffer::list& bl) {
    std::ostringstream os;
    os << ver;
    return get(prefix, os.str(), bl);
  }

  // 按版本标记读取数值，未创建的标记按零处理。
  version_t get(const std::string& prefix, const std::string& key) {
    using ceph::decode;
    ceph::buffer::list bl;
    // 先取原始字节，以便区分键缺失和其他读取错误。
    int err = get(prefix, key, bl);
    if (err < 0) {
      // 仅键不存在时允许按尚未提交任何版本处理。
      if (err == -ENOENT) // if key doesn't exist, assume its value is 0
        return 0;
      // we're not expecting any other negative return value, and we can't
      // just return a negative value if we're returning a version_t
      generic_dout(0) << "MonitorDBStore::get() error obtaining"
                      << " (" << prefix << ":" << key << "): "
                      << cpp_strerror(err) << dendl;
      // 返回类型无法携带负错误码，其他错误直接终止以免误判版本。
      ceph_abort_msg("error obtaining key");
    }

    // 已存在的标记必须含有可解码的版本数据。
    ceph_assert(bl.length());
    version_t ver;
    auto p = bl.cbegin();
    // 按写入时的二进制布局还原版本号。
    decode(ver, p);
    return ver;
  }

  // 在指定前缀中探测精确键，不读取对应的值。
  bool exists(const std::string& prefix, const std::string& key) {
    KeyValueDB::Iterator it = db->get_iterator(prefix);
    // 定位到首个不小于目标的键，定位失败也返回未命中。
    int err = it->lower_bound(key);
    if (err < 0)
      return false;

    // 迭代器可能指向后继键，必须再比较一次键名。
    return (it->valid() && it->key() == key);
  }

  // 用相同的十进制版本键检查历史记录是否存在。
  bool exists(const std::string& prefix, version_t ver) {
    std::ostringstream os;
    os << ver;
    return exists(prefix, os.str());
  }

  // 以下划线连接两段文本，得到单个逻辑键名。
  std::string combine_strings(const std::string& prefix, const std::string& value) {
    std::string out = prefix;
    out.push_back('_');
    out.append(value);
    return out;
  }

  // 将版本号转为十进制后拼到键名末尾。
  std::string combine_strings(const std::string& prefix, const version_t ver) {
    std::ostringstream os;
    os << ver;
    return combine_strings(prefix, os.str());
  }

  // 直接同步删除单键，把提交错误交给调用方处理。
  int clear_key(const std::string& prefix, const std::string& key) {
    // 禁止空前缀和空键，明确限定删除目标。
    ceph_assert(!prefix.empty());
    ceph_assert(!key.empty());
    // 单独创建后端批次，不经过异步事务队列。
    KeyValueDB::Transaction dbt = db->get_transaction();
    dbt->rmkey(prefix, key);
    return db->submit_transaction_sync(dbt);
  }

  // 将指定服务的所有键集中到一次同步清理中。
  void clear(std::set<std::string>& prefixes) {
    KeyValueDB::Transaction dbt = db->get_transaction();

    // 逐个加入整前缀删除，未列出的服务保持不变。
    for (auto iter = prefixes.begin(); iter != prefixes.end(); ++iter) {
      dbt->rmkeys_by_prefix((*iter));
    }
    // 清理失败触发断言，后续不能假定旧数据已经清空。
    int r = db->submit_transaction_sync(dbt);
    ceph_assert(r >= 0);
  }

  // 只构造并初始化后端，实际打开由调用方选择创建或复用路径。
  void _open(const std::string& kv_type) {
    // 后端数据放在 Monitor 根目录下的 store.db。
    std::string full_path = get_store_path(path);

    // 根据记录的类型选择后端实现。
    KeyValueDB *db_ptr = KeyValueDB::create(g_ceph_context,
					    kv_type,
					    full_path);
    // 无法构造指定类型时终止，避免用其他后端解释已有数据。
    if (!db_ptr) {
      derr << __func__ << " error initializing "
	   << kv_type << " db back storage in "
	   << full_path << dendl;
      ceph_abort_msg("MonitorDBStore: error initializing keyvaluedb back storage");
    }
    // 将工厂返回的实例交给存储对象独占管理。
    db.reset(db_ptr);

    if (g_conf()->mon_debug_dump_transactions) {
      if (!g_conf()->mon_debug_dump_json) {
        dump_fd_binary = ::open(
          g_conf()->mon_debug_dump_location.c_str(),
          O_CREAT|O_APPEND|O_WRONLY|O_CLOEXEC, 0644);
        if (dump_fd_binary < 0) {
          dump_fd_binary = -errno;
          derr << "Could not open log file, got "
               << cpp_strerror(dump_fd_binary) << dendl;
        }
      } else {
        dump_fmt.reset();
        dump_fmt.open_array_section("dump");
        dump_fd_json.open(g_conf()->mon_debug_dump_location.c_str());
      }
      do_dump = true;
    }
    // RocksDB 使用 Monitor 专用选项，其他类型使用默认初始化参数。
    if (kv_type == "rocksdb")
      db->init(g_conf()->mon_rocksdb_options);
    else
      db->init();


  }

  // 打开已有存储，先从库外文件确定后端。
  int open(std::ostream &out) {
    std::string kv_type;
    int r = read_meta("kv_backend", &kv_type);
    // 标记读取失败或为空时按旧版 RocksDB 目录处理。
    if (r < 0 || kv_type.empty()) {
      // assume old monitors that did not mark the type were RocksDB.
      kv_type = "rocksdb";
      // 补写类型失败就返回错误，此时还未启动工作线程。
      r = write_meta("kv_backend", kv_type);
      if (r < 0)
	return r;
    }
    // 初始化选定后端后仅尝试打开已有数据库。
    _open(kv_type);
    r = db->open(out);
    // 将打开失败交还上层，保持未打开状态。
    if (r < 0)
      return r;

    // Monitors are few in number, so the resource cost of exposing
    // very detailed stats is low: ramp up the priority of all the
    // KV store's perf counters.  Do this after open, because backend may
    // not have constructed PerfCounters earlier.
    if (db->get_perf_counters()) {
      db->get_perf_counters()->set_prio_adjust(
          PerfCountersBuilder::PRIO_USEFUL - PerfCountersBuilder::PRIO_DEBUGONLY);
    }

    // 数据库可用后再启动写队列，最后标记为已打开。
    io_work.start();
    is_open = true;
    return 0;
  }

  // 创建存储时先记录创建环境，再允许后端接收写入。
  int create_and_open(std::ostream &out) {
    // 创建版本写入独立文件，失败时停止创建流程。
    int r = write_meta("ceph_version_when_created", pretty_version_to_str());
    if (r < 0)
      return r;

    std::ostringstream created_at;
    utime_t now = ceph_clock_now();
    // 将创建时间按格林尼治时间写入元数据。
    now.gmtime(created_at);
    r = write_meta("created_at", created_at.str());
    // 时间文件写失败时保留已写的版本文件并返回。
    if (r < 0)
      return r;

    // record the type before open
    std::string kv_type;
    // 复用可读取的类型标记，读取失败时才从配置选取后端。
    r = read_meta("kv_backend", &kv_type);
    if (r < 0) {
      kv_type = g_conf()->mon_keyvaluedb;
      // 在建库前保存选型，确保下次打开能找到对应实现。
      r = write_meta("kv_backend", kv_type);
      if (r < 0)
	return r;
    }
    // 用选定的后端创建或打开数据库。
    _open(kv_type);
    r = db->create_and_open(out);
    // 创建失败时不启动异步工作线程。
    if (r < 0)
      return r;
    // 工作线程启动后再发布打开状态。
    io_work.start();
    is_open = true;
    return 0;
  }

  // 关闭前调用方须停止投递，保证数据库比写入线程活得更久。
  void close() {
    // there should be no work queued!
    // 此断言检查队列，正在执行的回调还需由线程退出流程收尾。
    ceph_assert(io_work.is_empty());
    // 先停工作线程再销毁后端，避免写入访问失效实例。
    io_work.stop();
    is_open = false;
    db.reset(NULL);
  }

  /// @brief Creates a backup of the database under mon_backup_path.
  /// @return stats describing the created backup
  KeyValueDB::BackupStats backup() {
    auto backup_path = g_conf().get_val<std::string>("mon_backup_path");
    auto stats = db->backup(backup_path);
    if (!stats.error) {
      // Stash the mon keyring alongside the rocksdb backup, keyed by
      // backup id, so a restore of an older version is paired with the
      // keyring of that vintage. The [mon.] secret can rotate; using a
      // single fixed filename would break authentication after restore.
      std::error_code ec;
      auto dest = backup_path + "/keyring." + std::to_string(stats.id);
      std::filesystem::copy_file(
        path + "/keyring", dest,
        std::filesystem::copy_options::overwrite_existing, ec);
      if (!ec) {
        std::filesystem::permissions(dest,
          std::filesystem::perms::owner_read | std::filesystem::perms::owner_write,
          std::filesystem::perm_options::replace, ec);
      }
      if (ec) {
        // Best-effort: a rocksdb backup without a stashed keyring is still
        // valid; the operator can supply a keyring out-of-band on restore.
        derr << __func__ << " failed to stash keyring at "
             << dest << ": " << ec.message() << dendl;
      }
    }
    return stats;
  }

  /// @brief Remove old backups in mon_backup_path according to the retention config.
  /// @return stats describing what was kept, deleted, and freed
  KeyValueDB::BackupCleanupStats backup_cleanup() {
    auto backup_path = g_conf().get_val<std::string>("mon_backup_path");
    auto stats = db->backup_cleanup(
      backup_path,
      g_conf().get_val<uint64_t>("mon_backup_keep_last"),
      g_conf().get_val<uint64_t>("mon_backup_keep_hourly"),
      g_conf().get_val<uint64_t>("mon_backup_keep_daily"));
    if (stats.error) {
      return stats;
    }
    // Remove keyring.<id> files for backup ids the kv layer just dropped.
    std::string kv_type;
    if (read_meta("kv_backend", &kv_type) < 0 || kv_type.empty()) {
      kv_type = "rocksdb";
    }
    std::set<uint64_t> surviving;
    auto remaining = KeyValueDB::list_backups(g_ceph_context, kv_type, backup_path);
    if (!remaining) {
      return stats;
    }
    for (const auto& b : *remaining) {
      surviving.insert(b.id);
    }
    std::error_code ec;
    for (auto it = std::filesystem::directory_iterator(backup_path, ec);
         it != std::filesystem::directory_iterator();
         it.increment(ec)) {
      auto name = it->path().filename().string();
      if (name.compare(0, 8, "keyring.") != 0) {
        continue;
      }
      std::string idstr = name.substr(8);
      std::string parse_err;
      long long id = strict_strtoll(idstr.c_str(), 10, &parse_err);
      if (!parse_err.empty() || id < 0) {
        continue;
      }
      if (surviving.count(static_cast<uint64_t>(id))) {
        continue;
      }
      std::error_code rm_ec;
      std::filesystem::remove(it->path(), rm_ec);
    }
    return stats;
  }

  /// @brief List all backup versions at backup_path.
  /// @param cct ceph context
  /// @param path path to the local mon data dir (used to discover the kv backend)
  /// @param backup_path path to the backup location
  /// @return list of BackupStats, one per backup
  static std::optional<std::vector<KeyValueDB::BackupStats>> list_backups(
    CephContext *cct, const std::string &path, const std::string &backup_path) {
    std::string kv_type;
    int r = read_meta_path("kv_backend", &kv_type, path);
    if (r < 0 || kv_type.empty()) {
      // Disaster recovery: mon_data may be empty or absent. We only ship
      // a rocksdb kv backend today, so default to it for enumeration.
      kv_type = "rocksdb";
    }
    return KeyValueDB::list_backups(cct, kv_type, backup_path);
  }


  /// @brief Restore the backup with the given version from backup_path into path.
  /// @param cct ceph context
  /// @param path path to the local mon data dir to restore into
  /// @param backup_path path to the backup location
  /// @param version version of the backup to restore (nullopt for latest)
  /// @return true on success
  static bool restore_backup(CephContext *cct, const std::string &path,
                             const std::string &backup_path,
                             const std::optional<uint32_t> &version) {
    std::string kv_type;
    int r = read_meta_path("kv_backend", &kv_type, path);
    if (r < 0 || kv_type.empty()) {
      // Disaster recovery: mon_data is empty or freshly initialized, so
      // there is no kv_backend marker. Default to rocksdb and stamp the
      // file back so the subsequent open() finds it.
      kv_type = "rocksdb";
      std::error_code ec;
      std::filesystem::create_directories(path, ec);
      if (ec) {
        lderr(cct) << __func__ << " failed to create " << path
                   << ": " << ec.message() << dendl;
        return false;
      }
      std::filesystem::permissions(path,
        std::filesystem::perms::owner_all,
        std::filesystem::perm_options::replace, ec);
      const std::string v = kv_type + "\n";
      if (safe_write_file(path.c_str(), "kv_backend",
                          v.c_str(), v.length(), 0600) < 0) {
        lderr(cct) << __func__ << " failed to write kv_backend in "
                   << path << dendl;
        return false;
      }
    }
    std::string store_path = get_store_path(path);

    // Resolve "latest" up front so we know which versioned keyring to
    // rehydrate alongside the rocksdb restore. Pick by BackupEngine id
    // (monotonic per rocksdb) rather than timestamp, so a clock skew
    // between backups cannot make the default restore pick a stale one.
    uint32_t resolved_version;
    if (version) {
      resolved_version = *version;
    } else {
      auto backups = KeyValueDB::list_backups(cct, kv_type, backup_path);
      if (!backups || backups->empty()) {
        lderr(cct) << __func__ << " no backups found at " << backup_path << dendl;
        return false;
      }
      resolved_version = std::max_element(
        backups->begin(), backups->end(),
        [](const auto& a, const auto& b) { return a.id < b.id; })->id;
    }

    if (!KeyValueDB::restore_backup(cct, kv_type, store_path, backup_path,
                                    resolved_version)) {
      return false;
    }

    // Rehydrate the matching keyring (skipped silently if the operator
    // keeps the keyring out-of-band).
    std::error_code ec;
    auto keyring_src = backup_path + "/keyring." + std::to_string(resolved_version);
    if (std::filesystem::exists(keyring_src, ec)) {
      std::filesystem::copy_file(
        keyring_src,
        path + "/keyring",
        std::filesystem::copy_options::overwrite_existing,
        ec);
      if (ec) {
        lderr(cct) << __func__ << " failed to restore keyring from "
                   << keyring_src << ": " << ec.message() << dendl;
        return false;
      }
    }

    // The mon store holds auth, config-key and dm-crypt secrets;
    // tighten everything we just restored to owner-only.
    std::filesystem::permissions(path,
      std::filesystem::perms::owner_all,
      std::filesystem::perm_options::replace, ec);
    for (auto it = std::filesystem::recursive_directory_iterator(path, ec);
         it != std::filesystem::recursive_directory_iterator();
         it.increment(ec)) {
      std::error_code ec_chmod;
      auto perms = it->is_directory(ec_chmod)
        ? std::filesystem::perms::owner_all
        : (std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
      std::filesystem::permissions(it->path(), perms,
        std::filesystem::perm_options::replace, ec_chmod);
      if (ec_chmod) {
        lderr(cct) << __func__ << " failed to chmod " << it->path()
                   << ": " << ec_chmod.message() << dendl;
      }
    }
    return true;
  }

  // 直接请求后端执行全库压缩。
  void compact() {
    db->compact();
  }

  // 将全库压缩交给后端调度，不进入事务队列。
  void compact_async() {
    db->compact_async();
  }

  // 将压缩范围限定在指定服务前缀。
  void compact_prefix(const std::string& prefix) {
    db->compact_prefix(prefix);
  }

  uint64_t get_estimated_size(std::map<std::string, uint64_t> &extras) {
    return db->get_estimated_size(extras);
  }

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
   * @param value value (e.g., a uuid rendered as a string)
   * @returns 0 for success, or an error code
   */
  // 在数据库之外按键名写入文本，供尚未打开后端的启动流程读取。
  int write_meta(const std::string& key,
		 const std::string& value) const {
    std::string v = value;
    // 补上行尾换行，文件权限参数只允许所有者读写。
    v += "\n";
    int r = safe_write_file(path.c_str(), key.c_str(),
			    v.c_str(), v.length(),
			    0600);
    // 透传文件写入错误，调用方自行决定是否中止启动。
    if (r < 0)
      return r;
    return 0;
  }

  /**
   * read_meta - read a simple configuration key out-of-band
   *
   * Read a simple key value from an unopened/unmounted store.
   *
   * Trailing whitespace is stripped off.
   *
   * @param key key name
   * @param value pointer to value string
   * @returns 0 for success, or an error code
   */
  // 从当前 Monitor 数据目录读取独立配置项。
  int read_meta(const std::string& key,
		std::string *value) const {
    return read_meta_path(key, value, path);
  }

  /**
   * read_meta_path - read a simple configuration key out-of-band
   *
   * Read a simple key value from a specified path store.
   *
   * Trailing whitespace is stripped off.
   *
   * @param key key name
   * @param value pointer to value string
   * @param path path to directory
   * @returns 0 for success, or an error code
   */
  // 允许指定根目录读取元数据，无需先构造数据库实例。
  static int read_meta_path(const std::string& key,
                            std::string *value,
                            const std::string& path) {
    // 一次最多读取 4096 字节，按实际长度构造字符串。
    char buf[4096];
    int r = safe_read_file(path.c_str(), key.c_str(),
			   buf, sizeof(buf));
    // 读取失败或空文件都直接返回，输出字符串保持原值。
    if (r <= 0)
      return r;
    // drop trailing newlines
    // 从末尾逐字节去掉空白，保留值开头的空白。
    while (r && isspace(buf[r-1])) {
      --r;
    }
    *value = std::string(buf, r);
    return 0;
  }

  // 构造时只记录路径并准备工作队列，打开成功后才启动线程。
  explicit MonitorDBStore(const std::string& path)
    : path(path),
      db(0),
      do_dump(false),
      dump_fd_binary(-1),
      dump_fmt(true),
      io_work(g_ceph_context, "monstore", "fn_monstore"),
      is_open(false) {
  }
  // 析构不替代关闭流程，持有者应先停止写入并关闭数据库。
  ~MonitorDBStore() {
    ceph_assert(!is_open);
    if (do_dump) {
      if (!g_conf()->mon_debug_dump_json) {
        ::close(dump_fd_binary);
      } else {
        dump_fmt.close_section();
        dump_fmt.flush(dump_fd_json);
        dump_fd_json.flush();
        dump_fd_json.close();
      }
    }
  }

};

// 为操作列表提供调用单条操作编解码方法的通用入口。
WRITE_CLASS_ENCODER(MonitorDBStore::Op)
// 允许上层把完整事务作为一个值编码或解码。
WRITE_CLASS_ENCODER(MonitorDBStore::Transaction)

#endif /* CEPH_MONITOR_DB_STORE_H */
