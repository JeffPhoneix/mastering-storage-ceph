// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef KEY_VALUE_DB_H
#define KEY_VALUE_DB_H

#include "include/buffer.h"
#include <ostream>
#include <set>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <boost/scoped_ptr.hpp>
#include "include/encoding.h"
#include "include/utime.h"
#include "common/Formatter.h"
#include "common/perf_counters.h"
#include "common/PriorityCache.h"

// 上层按逻辑前缀读写键，后端负责将前缀映射到编码键或独立列族。
/**
 * Defines virtual interface to be implemented by key value store
 *
 * Kyoto Cabinet should implement this
 */
class KeyValueDB {
public:
  // 一轮备份清理的结果，部分删除失败时仍保留其他条目的统计。
  struct BackupCleanupStats {
    // 打开备份目录或删除任一版本失败都会置位，已完成的删除不会回滚。
    bool error{false};
    // 清理开始时先记时，正常结束时更新，供调度方限制重试频率。
    utime_t timestamp;
    // 成功删除的损坏备份数，单独计数。
    uint32_t corrupted{0};
    // 按保留策略淘汰且删除成功的正常版本数。
    uint32_t deleted{0};
    // 各条保留规则选出的不同备份编号总数。
    uint32_t kept{0};
    // 保留版本的逻辑字节数之和，共享文件可能重复计入。
    uint64_t size{0};
    // 成功淘汰的正常版本所含字节数，实际腾出的磁盘空间可能更少。
    uint64_t freed{0};
  };

  // 创建备份和列举已有版本共用这组信息。
  struct BackupStats {
    // 创建后读取元数据也可能失败，此标志不能判断目录中是否已产生新版本。
    bool error{false};
    // 备份引擎分配的编号，Monitor 用它匹配同一版本的密钥环。
    uint64_t id{0};
    // 创建时记录操作时间，列举时取备份元数据中的秒级时间戳。
    utime_t timestamp;
    // 保存后端返回的状态文本，成功时也可能有内容。
    std::string msg;
    // 该版本包含的文件总字节数。
    uint64_t size{0};
    // 该版本引用的文件数，包含可与其他版本共享的文件。
    uint64_t number_files{0};
  };

  // 将同一批修改按调用顺序收集起来，直到交给数据库提交。
  class TransactionImpl {
  public:
    // amount of ops included
    // 返回已加入批次的操作数，同一键可贡献多次操作。
    virtual size_t get_count() const = 0;

    // total encoded data size
    // 返回编码后批次的字节数，不能据此推算设备分配量。
    virtual size_t get_size_bytes() const = 0;

    // returns list of ops within txc,
    //  depending on the param it could be either short(false) or verbose(true)
    virtual std::string get_summary_string(bool) const {return std::string();}

    // 在同一逻辑前缀下批量设置键，复用后端的单键编码规则。
    /// Set Keys
    void set(
      const std::string &prefix,                      ///< [in] Prefix for keys, or CF name
      const std::map<std::string, ceph::buffer::list> &to_set ///< [in] keys/values to set
    ) {
      // 按映射中的键序逐项追加，整个循环不提交事务。
      for (auto it = to_set.cbegin(); it != to_set.cend(); ++it)
        // 每项共用外层前缀，映射的键只包含前缀内的部分。
	set(prefix, it->first, it->second);
    }

    // 从已编码的键值序列构造写批次，输入中的重复键仍按出现顺序追加。
    /// Set Keys (via encoded ceph::buffer::list)
    void set(
      const std::string &prefix,      ///< [in] prefix, or CF name
      ceph::buffer::list& to_set_bl           ///< [in] encoded key/values to set
      ) {
      using ceph::decode;
      // 从缓冲链起点解码，推进的是局部游标。
      auto p = std::cbegin(to_set_bl);
      uint32_t num;
      // 先读条目数，后续循环以此决定消费多少对键值。
      decode(num, p);
      // 每轮必须读完一对，解码抛错时已追加的操作仍留在批次中。
      while (num--) {
	std::string key;
	ceph::buffer::list value;
        // 先读键以确定本次写入的目标。
	decode(key, p);
        // 紧接着按缓冲链格式读取值，空值也要追加。
	decode(value, p);
        // 只在键和值都解码成功后调用后端。
	set(prefix, key, value);
      }
    }

    // 将指定前缀内的一个键设置为给定值，实际写库留到提交时。
    /// Set Key
    virtual void set(
      const std::string &prefix,      ///< [in] Prefix or CF for the key
      const std::string &k,	      ///< [in] Key to set
      const ceph::buffer::list &bl            ///< [in] Value to set
      ) = 0;
    // 接受带显式字节数的键，调用者无需追加字符串结束符。
    virtual void set(
      const std::string &prefix,
      const char *k,
      size_t keylen,
      const ceph::buffer::list& bl) {
      // 按长度保留键中嵌入的零字节，再交给字符串重载。
      set(prefix, std::string(k, keylen), bl);
    }

    // 从编码的键列表追加删除操作，输入中无需携带旧值。
    /// Removes Keys (via encoded ceph::buffer::list)
    void rmkeys(
      const std::string &prefix,     ///< [in] Prefix or CF to search for
      ceph::buffer::list &keys_bl            ///< [in] Keys to remove
    ) {
      using ceph::decode;
      // 用独立游标顺序消费列表，不从原缓冲链移除数据。
      auto p = std::cbegin(keys_bl);
      uint32_t num;
      // 解出键的数量，零表示无需追加删除。
      decode(num, p);
      // 每轮只消费一个键，后续解码失败不会撤销此前的删除操作。
      while (num--) {
	std::string key;
        // 读取完整键名后才能选中前缀下的目标记录。
	decode(key, p);
        // 将删除加入当前批次，保留它与前后写操作的次序。
	rmkey(prefix, key);
      }
    }

    // 对已去重的键集合批量追加删除。
    /// Removes Keys
    void rmkeys(
      const std::string &prefix,        ///< [in] Prefix/CF to search for
      const std::set<std::string> &keys ///< [in] Keys to remove
    ) {
      // 遍历集合中的每个不同键，空集合不改变批次。
      for (auto it = keys.cbegin(); it != keys.cend(); ++it)
        // 由后端按相同前缀定位各键。
	rmkey(prefix, *it);
    }

    // 追加普通删除，调用者无需证明该键只写过一次。
    /// Remove Key
    virtual void rmkey(
      const std::string &prefix,       ///< [in] Prefix/CF to search for
      const std::string &k	       ///< [in] Key to remove
      ) = 0;
    // 删除按地址和长度给出的二进制键。
    virtual void rmkey(
      const std::string &prefix,   ///< [in] Prefix to search for
      const char *k,	      ///< [in] Key to remove
      size_t keylen
      ) {
      // 保留指定长度内的零字节，确保与写入时使用相同的键。
      rmkey(prefix, std::string(k, keylen));
    }

    // BlueStore 清除已稳定的延迟写记录时可用此优化，要求键存在且未被覆盖，默认退回普通删除。
    /// Remove Single Key which exists and was not overwritten.
    /// This API is only related to performance optimization, and should only be
    /// re-implemented by log-insert-merge tree based keyvalue stores(such as RocksDB).
    /// If a key is overwritten (by calling set multiple times), then the result
    /// of calling rm_single_key on this key is undefined.
    virtual void rm_single_key(
      const std::string &prefix,      ///< [in] Prefix/CF to search for
      const std::string &k	      ///< [in] Key to remove
      ) { return rmkey(prefix, k);}

    // 删除整个逻辑前缀下的键，具体范围由后端的列族映射决定。
    /// Removes keys beginning with prefix
    virtual void rmkeys_by_prefix(
      const std::string &prefix       ///< [in] Prefix/CF by which to remove keys
      ) = 0;

    // 在同一前缀内删除从 start 开始且严格小于 end 的键。
    virtual void rm_range_keys(
      const std::string &prefix,    ///< [in] Prefix by which to remove keys
      const std::string &start,     ///< [in] The start bound of remove keys
      const std::string &end        ///< [in] The start bound of remove keys
      ) = 0;

    // 追加交给前缀合并算子的操作数，未实现该能力的后端会直接中止进程。
    /// Merge value into key
    virtual void merge(
      const std::string &prefix,   ///< [in] Prefix/CF ==> MUST match some established merge operator
      const std::string &key,      ///< [in] Key to be merged
      const ceph::buffer::list  &value     ///< [in] value to be merged into key
    ) { ceph_abort_msg("Not implemented"); }

    // 通过基类销毁事务时一并释放后端持有的写批次。
    virtual ~TransactionImpl() {}
  };
  // 事务句柄的副本共享同一批修改，复制句柄不会生成独立快照。
  typedef std::shared_ptr< TransactionImpl > Transaction;

  // 返回尚待初始化的实例，未知类型返回空指针并由调用方保留环境的所有权。
  /// create a new instance
  static KeyValueDB *create(CephContext *cct, const std::string& type,
			    const std::string& dir,
			    std::map<std::string,std::string> options = {},
			    void *p = NULL);

  // 试开可能创建数据库，不能用来无副作用地判断目录是否已有库。
  /// test whether we can successfully initialize; may have side effects (e.g., create)
  static int test_init(const std::string& type, const std::string& dir);
  // 传入后端选项字符串，调用者应在开库前检查初始化结果。
  virtual int init(std::string option_str="") = 0;
  // 打开已有库，错误详情写入输出流，列族布局由后端解释。
  virtual int open(std::ostream &out, const std::string& cfs="") = 0;
  // std::vector cfs contains column families to be created when db is created.
  // 建库时按传入的布局创建列族并打开数据库。
  virtual int create_and_open(std::ostream &out, const std::string& cfs="") = 0;

  // 请求只读打开，默认返回不支持，避免意外转成可写打开。
  virtual int open_read_only(std::ostream &out, const std::string& cfs="") {
    return -ENOTSUP;
  }

  // 结束当前打开状态，具体句柄的释放由后端实现。
  virtual void close() { }

  // RocksDB 修复要求库处于关闭状态，基类默认直接返回成功。
  /// Try to repair K/V database. rocksdb requires that database must be not opened.
  virtual int repair(std::ostream &out) { return 0; }

  // 从目标后端取得匹配的事务实现，提交时须交回对应后端。
  virtual Transaction get_transaction() = 0;
  // 提交写批次，RocksDB 普通写不要求同步日志，返回成功仍需区分持久化时点。
  virtual int submit_transaction(Transaction) = 0;
  // BlueStore 用此接口提交同步批次，RocksDB 仅在启用预写日志时设置同步写标志。
  virtual int submit_transaction_sync(Transaction t) {
    // 基类只转交普通提交，未额外等待设备刷新。
    return submit_transaction(t);
  }

  // RocksDB 只向结果映射追加命中值，传入空映射才能直接据此判断本次命中。
  /// Retrieve Keys
  virtual int get(
    const std::string &prefix,               ///< [in] Prefix/CF for key
    const std::set<std::string> &key,        ///< [in] Key to retrieve
    std::map<std::string, ceph::buffer::list> *out   ///< [out] Key value retrieved
    ) = 0;
  // 默认单键查询借用批量接口，RocksDB 自行实现并要求传入空缓冲链。
  virtual int get(const std::string &prefix, ///< [in] prefix or CF name
		  const std::string &key,    ///< [in] key
		  ceph::buffer::list *value) {       ///< [out] value
    std::set<std::string> ks;
    // 将目标键装入单元素集合以复用批量查询。
    ks.insert(key);
    std::map<std::string,ceph::buffer::list> om;
    // 保存批量读取状态，随后还要核对结果中是否有该键。
    int r = get(prefix, ks, &om);
    // 以键是否存在区分缺失和空值。
    if (om.find(key) != om.end()) {
      // 命中时移交缓冲链，保留批量接口返回的状态。
      *value = std::move(om[key]);
    } else {
      // 未命中时清除调用方可能留下的旧值。
      *value = ceph::buffer::list();
      // 即使批量读取本身报错，只要缺少该键也会覆盖为未找到。
      r = -ENOENT;
    }
    return r;
  }
  // 允许按字节范围查询无需零结尾的键。
  virtual int get(const std::string &prefix,
		  const char *key, size_t keylen,
		  ceph::buffer::list *value) {
    // 按指定长度构造完整键后分派给单键实现。
    return get(prefix, std::string(key, keylen), value);
  }

  // 键值库和对象映射共用的前向游标，定位成功后仍需确认当前位置有效。
  // This superclass is used both by kv iterators *and* by the ObjectMap
  // omap iterator.  The class hierarchies are unfortunately tied together
  // by the legacy DBOjectMap implementation :(.
  class SimplestIteratorImpl {
  public:
    // 定位到遍历范围的首项，空范围没有可读位置。
    virtual int seek_to_first() = 0;
    // 从严格大于给定键的第一项继续，适合跳过已读边界。
    virtual int upper_bound(const std::string &after) = 0;
    // 从首个不小于目标的键开始，目标存在时包含它。
    virtual int lower_bound(const std::string &to) = 0;
    // 判断当前位置能否读键值，失效原因还需查询状态。
    virtual bool valid() = 0;
    // 前进一项，移动后须重新取得借用的视图。
    virtual int next() = 0;
    // 取得当前键的独立字符串，可在移动后继续保留。
    virtual std::string key() = 0;
    // 后端若未提供尾键信息，默认返回空串。
    virtual std::string tail_key() {
      return "";
    }
    // 以缓冲链取得当前值，供调用者继续解码。
    virtual ceph::buffer::list value() = 0;
    // 借用当前值的字节，跨游标移动保留内容时须先复制。
    // When valid() returns true, value returned as string-view
    // is guaranteed to be valid until iterator is moved to another
    // position; that is until call to next() / seek_to_first() / etc.
    virtual std::string_view value_as_sv() = 0;
    // 在结束遍历时检查后端状态，以区分正常走完和读取失败。
    virtual int status() = 0;
    // 通过共享的前向接口释放具体游标。
    virtual ~SimplestIteratorImpl() {}
  };

  // 扩展前向游标，支持反向遍历及同时取出前缀和键。
  class IteratorImpl : public SimplestIteratorImpl {
  public:
    // 销毁派生游标时通过虚析构释放它所持的底层资源。
    virtual ~IteratorImpl() {}
    // 从当前遍历范围的末项开始反向扫描。
    virtual int seek_to_last() = 0;
    // 向较小键移动一项，越过首项后须重新检查有效性。
    virtual int prev() = 0;
    // 直接借用当前键，下一次定位或移动会结束视图的有效期保证。
    // When valid() returns true, key returned as string-view
    // is guaranteed to be valid until iterator is moved to another
    // position; that is until call to next() / seek_to_first() / etc.
    virtual std::string_view key_as_sv() = 0;
    // 按前缀和前缀内键分别返回副本，便于跨位置保存。
    virtual std::pair<std::string, std::string> raw_key() = 0;
    // 两段都借自当前游标，移动后不能依赖旧视图。
    virtual std::pair<std::string_view, std::string_view> raw_key_as_sv() = 0;
    // 默认按值的总字节数选择能否返回单个缓冲指针。
    virtual ceph::buffer::ptr value_as_ptr() {
      // 取出当前值，缓冲链的长度按字节计，与分段数无关。
      ceph::buffer::list bl = value();
      // 只有恰好一个字节才走取首段的路径。
      if (bl.length() == 1) {
        // 复制首段的缓冲指针，使局部缓冲链销毁后仍持有数据。
        return *bl.buffers().begin();
      // 空值没有可取的首段，返回空指针对象。
      } else if (bl.length() == 0) {
        return ceph::buffer::ptr();
      } else {
        // 即使全部位于同一段，超过一字节也会中止，后端需覆盖此实现以支持更长值。
	ceph_abort();
      }
    }
  };
  // 复制句柄只增加引用，各持有者看到的是同一游标位置。
  typedef std::shared_ptr< IteratorImpl > Iterator;

  // 后端提供跨前缀游标，定位到某个前缀后仍可越过它的边界。
  // This is the low-level iterator implemented by the underlying KV store.
  class WholeSpaceIteratorImpl {
  public:
    // 从全库最小键开始扫描。
    virtual int seek_to_first() = 0;
    // 定位到前缀起点附近，前缀不存在时可能落到下一个前缀。
    virtual int seek_to_first(const std::string &prefix) = 0;
    // 从全库最大键开始逆向扫描。
    virtual int seek_to_last() = 0;
    // 查找前缀上界之前的末项，调用方仍需确认所属前缀。
    virtual int seek_to_last(const std::string &prefix) = 0;
    // 按前缀与键组成的顺序跳过等于目标的记录。
    virtual int upper_bound(const std::string &prefix, const std::string &after) = 0;
    // 定位到不小于给定前缀和键的首项。
    virtual int lower_bound(const std::string &prefix, const std::string &to) = 0;
    // 检查底层是否有当前项，不额外限定逻辑前缀。
    virtual bool valid() = 0;
    // 沿全局顺序前进，可能进入下一组前缀。
    virtual int next() = 0;
    // 沿全局顺序后退，可能进入上一组前缀。
    virtual int prev() = 0;
    // 取出当前项的键部分，前缀另由原始键接口提供。
    virtual std::string key() = 0;
    // 借用键部分，游标移动前完成读取。
    virtual std::string_view key_as_sv() = 0;
    // 同时复制逻辑前缀和键，供跨前缀扫描时识别记录。
    virtual std::pair<std::string,std::string> raw_key() = 0;
    // 以两个视图借用当前前缀和键，避免构造字符串副本。
    virtual std::pair<std::string_view, std::string_view> raw_key_as_sv() = 0;
    // 判断当前记录是否属于指定的逻辑前缀，供上层截断扫描。
    virtual bool raw_key_is_prefixed(const std::string &prefix) = 0;
    // 读取当前位置的值并交给缓冲链持有。
    virtual ceph::buffer::list value() = 0;
    // 默认仅返回首个缓冲段，多段值需要通过完整缓冲链读取。
    virtual ceph::buffer::ptr value_as_ptr() {
      // 先取当前值，再决定是否能访问首段。
      ceph::buffer::list bl = value();
      // 非空时只取第一段，不在此拼接后续数据。
      if (bl.length()) {
        return *bl.buffers().begin();
      } else {
        // 空值返回默认构造的缓冲指针。
        return ceph::buffer::ptr();
      }
    }
    // 借用当前值，移动前需要自行保存后续仍要用的字节。
    virtual std::string_view value_as_sv() = 0;
    // 读取后端状态，位置无效时据此判断是否出错。
    virtual int status() = 0;
    // 默认未提供键长，返回零不能证明当前键为空。
    virtual size_t key_size() {
      return 0;
    }
    // 默认未提供值的字节数，不能据此跳过读取。
    virtual size_t value_size() {
      return 0;
    }
    // 允许通过全库接口销毁后端原生迭代器。
    virtual ~WholeSpaceIteratorImpl() { }
  };
  // 包装前缀游标时共享底层位置和生命周期。
  typedef std::shared_ptr< WholeSpaceIteratorImpl > WholeSpaceIterator;

private:
  // 在全库游标上限制可见前缀，空前缀表示不做过滤。
  // This class filters a WholeSpaceIterator by a prefix.
  // Performs as a dummy wrapper over WholeSpaceIterator
  // if prefix is empty
  class PrefixIteratorImpl : public IteratorImpl {
    // 保存前缀副本，调用方传入的字符串无需与游标同寿命。
    const std::string prefix;
    // 持有用于实际定位和取值的全库游标。
    WholeSpaceIterator generic_iter;
  public:
    // 绑定已有游标，构造时不改变它的位置。
    PrefixIteratorImpl(const std::string &prefix, WholeSpaceIterator iter) :
      prefix(prefix), generic_iter(iter) { }
    // 析构时释放底层游标的一份引用。
    ~PrefixIteratorImpl() override { }

    // 从首项开始时，空前缀选择全库起点，非空前缀交给后端定位。
    int seek_to_first() override {
      return prefix.empty() ?
	generic_iter->seek_to_first() :
	generic_iter->seek_to_first(prefix);
    }
    // 反向扫描同样按是否指定前缀选择全库末项或前缀末项。
    int seek_to_last() override {
      return prefix.empty() ?
	generic_iter->seek_to_last() :
	generic_iter->seek_to_last(prefix);
    }
    // 严格上界查询总会传入保存的前缀，包括空串。
    int upper_bound(const std::string &after) override {
      return generic_iter->upper_bound(prefix, after);
    }
    // 下界查询保留等于目标的键，不额外推进游标。
    int lower_bound(const std::string &to) override {
      return generic_iter->lower_bound(prefix, to);
    }
    // 将底层位置有效性与当前记录的前缀归属合并判断。
    bool valid() override {
      // 底层已越界或出错时不能再读取原始键。
      if (!generic_iter->valid())
	return false;
      // 空前缀允许看到任意有效记录。
      if (prefix.empty())
        return true;
      // 走到这里前缀必定非空，跨入相邻前缀时结束本次扫描。
      return prefix.empty() ?
	      true :
	      generic_iter->raw_key_is_prefixed(prefix);
    }
    // 前进只移动底层位置，是否越过前缀由下一次有效性检查决定。
    int next() override {
      return generic_iter->next();
    }
    // 后退也可能越界，返回码只反映底层移动结果。
    int prev() override {
      return generic_iter->prev();
    }
    // 直接返回底层解析出的键，无需再次剥离前缀。
    std::string key() override {
      return generic_iter->key();
    }
    // 键视图仍依赖底层位置，包装层不保存副本。
    std::string_view key_as_sv() override {
      return generic_iter->key_as_sv();
    }
    // 返回实际记录的前缀和键，空前缀扫描时也能识别所属分组。
    std::pair<std::string, std::string> raw_key() override {
      return generic_iter->raw_key();
    }
    // 借用实际记录的两段视图，生命周期由全库游标决定。
    std::pair<std::string_view, std::string_view> raw_key_as_sv() override {
      return generic_iter->raw_key_as_sv();
    }
    // 转交底层值的缓冲链，包装层只负责筛选键。
    ceph::buffer::list value() override {
      return generic_iter->value();
    }
    // 沿用全库游标的取值实现，绕过外层基类的一字节限制。
    ceph::buffer::ptr value_as_ptr() override {
      return generic_iter->value_as_ptr();
    }
    // 透传借用的值，移动底层游标前须完成使用。
    std::string_view value_as_sv() override {
      return generic_iter->value_as_sv();
    }
    // 离开前缀本身不构成读取错误，状态仍取自底层。
    int status() override {
      return generic_iter->status();
    }
  };
protected:
  // 将已有全库游标包装成共享的前缀游标。
  Iterator make_iterator(const std::string &prefix, WholeSpaceIterator w_iter) {
    // 包装对象保留底层引用，返回后可继续在原位置遍历。
    return std::make_shared<PrefixIteratorImpl>(
      prefix,
      w_iter);
  }
public:
  // 迭代选项按位组合，零表示使用后端默认读策略。
  typedef uint32_t IteratorOpts;
  // 支持此选项的 RocksDB 读路径关闭缓存填充，扫描仍可命中已有缓存。
  static const uint32_t ITERATOR_NOCACHE = 1;

  // 可选键界限供后端收窄扫描范围，是否采用取决于迭代器实现。
  struct IteratorBounds {
    // 下界包含该键，未设置与显式指定空键有别。
    std::optional<std::string> lower_bound;
    // 上界排除该键，未设置时不提供截止位置。
    std::optional<std::string> upper_bound;
  };

  // 取得跨前缀游标，具体后端负责合并不同列族的迭代结果。
  virtual WholeSpaceIterator get_wholespace_iterator(IteratorOpts opts = 0) = 0;
  // 默认实现只按前缀过滤，不应用传入的上下界。
  virtual Iterator get_iterator(const std::string &prefix, IteratorOpts opts = 0, IteratorBounds bounds = IteratorBounds()) {
    // 将前缀限制交给包装层，越界后由有效性检查挡住相邻记录。
    return make_iterator(prefix,
      // 读取选项继续传到底层全库游标。
      get_wholespace_iterator(opts));
  }

  // 返回数据库估计占用的字节数，后端可在映射中列出日志和表文件等分项。
  virtual uint64_t get_estimated_size(std::map<std::string,uint64_t> &extra) = 0;
  // 查询存储空间统计，默认返回不支持，调用者不能使用未填充的输出。
  virtual int get_statfs(struct store_statfs_t *buf) {
    return -EOPNOTSUPP;
  }

  // 按字节设置缓存预算，RocksDB 记录配置供后续建缓存时使用。
  virtual int set_cache_size(uint64_t) {
    return -EOPNOTSUPP;
  }

  // 请求调整高优先级缓存池占比，默认不支持动态调整。
  virtual int set_cache_high_pri_pool_ratio(double ratio) {
    return -EOPNOTSUPP;
  }

  // 查询默认缓存已用字节数，负值表示无法提供用量。
  virtual int64_t get_cache_usage() const {
    return -EOPNOTSUPP;
  }

  // 查询前缀对应缓存的用量，RocksDB 找不到该缓存时返回参数错误。
  virtual int64_t get_cache_usage(std::string prefix) const {
    return -EOPNOTSUPP;
  }

  // 获取参与优先级调节的缓存，未接入该机制时返回空指针。
  virtual std::shared_ptr<PriorityCache::PriCache> get_priority_cache() const {
    return nullptr;
  }

  // 查找前缀对应的可调缓存，使用前须确认句柄非空。
  virtual std::shared_ptr<PriorityCache::PriCache> get_priority_cache(std::string prefix) const {
    return nullptr;
  }



  // 允许调用者通过工厂返回的基类指针释放后端及其环境。
  virtual ~KeyValueDB() {}

  // 在逻辑前缀内按键的开头估算字节数，默认的零值不能证明没有数据。
  /// estimate space utilization for a prefix (in bytes)
  virtual int64_t estimate_prefix_size(const std::string& prefix,
				       const std::string& key_prefix) {
    return 0;
  }
  // 估算指定前缀内一段键的占用量，基类不扫描数据，直接给出零值。
  /// estimate space utilization for a specified range (in bytes)
  virtual int64_t estimate_range_size(
    const std::string& prefix,
    const std::string& key_from,
    const std::string& key_to) {
      return 0;
  };

  // 从当前库创建备份，默认通过结果中的错误标志和消息报告不支持。
  /// Create a kv database backup in directory path.
  virtual BackupStats backup(const std::string &path) {
    return {.error = true, .msg = "backup not supported by this backend"};
  }

  // 按最近版本数及小时、天窗口清理，RocksDB 与创建备份共用实例内的互斥锁。
  /// Remove old backups in directory path according to retention.
  virtual BackupCleanupStats backup_cleanup(const std::string &path,
                                            uint64_t keep_last,
                                            uint64_t keep_hourly,
                                            uint64_t keep_daily) {
    // 默认明确报告清理失败，不能将全零计数当成清理成功。
    return {.error = true};
  }

  // 从备份目录恢复到目标路径，探测已有库不会为整个恢复过程持锁。
  /// restore from backup the specified backup version
  static bool restore_backup(CephContext *cct, const std::string &type,
                             const std::string &path,
                             const std::string &backup_location,
                             const std::optional<uint32_t> &version);

  // 列表缺失表示查询失败，空列表表示成功但无可列举的版本。
  static std::optional<std::vector<BackupStats>> list_backups(
    CephContext *cct, const std::string &type,
    const std::string &backup_location);

  // 请求整理全库文件，基类为空实现，调用后不能据此判断空间已回收。
  /// compact the underlying store
  virtual void compact() {}

  // 请求后台整理全库，接口返回不代表后台任务已经完成。
  /// compact the underlying store in async mode
  virtual void compact_async() {}

  // 将整理范围限定到指定逻辑前缀，默认不执行整理。
  /// compact db for all keys with a given prefix
  virtual void compact_prefix(const std::string& prefix) {}
  // 异步请求整理一个前缀，接口不提供完成通知。
  /// compact db for all keys with a given prefix, async
  virtual void compact_prefix_async(const std::string& prefix) {}
  // 按前缀内的起止键请求局部整理，具体边界交由后端转换。
  virtual void compact_range(const std::string& prefix,
			     const std::string& start, const std::string& end) {}
  // 请求后台整理指定键区间，默认实现不会创建任务。
  virtual void compact_range_async(const std::string& prefix,
				   const std::string& start, const std::string& end) {}

  // 按逻辑前缀解释合并操作数，后端依据是否已有旧值选择入口。
  // See RocksDB merge operator definition, we support the basic
  // associative merge only right now.
  class MergeOperator {
    public:
    // 键不存在时只提供右侧操作数及其字节数，由算子生成初值。
    /// Merge into a key that doesn't exist
    virtual void merge_nonexistent(
      const char *rdata, size_t rlen,
      std::string *new_value) = 0;
    // 已有值在左，新操作数在右，两段均按显式字节数读取并写出合并结果。
    /// Merge into a key that does exist
    virtual void merge(
      const char *ldata, size_t llen,
      const char *rdata, size_t rlen,
      std::string *new_value) = 0;
    // 算子名与前缀共同参与开库校验，更换名称会改变后端看到的算子标识。
    /// We use each operator name and each prefix to construct the overall RocksDB operator name for consistency check at open time.
    virtual const char *name() const = 0;

    // 最后一份共享引用释放时按具体类型销毁算子。
    virtual ~MergeOperator() {}
  };

  // 开库前注册前缀与算子的对应关系，RocksDB 会断言数据库尚未打开。
  /// Setup one or more operators, this needs to be done BEFORE the DB is opened.
  virtual int set_merge_operator(const std::string& prefix,
				 std::shared_ptr<MergeOperator> mop) {
    // 不支持注册时返回错误，调用者不能假定后续合并可用。
    return -EOPNOTSUPP;
  }

  virtual void get_statistics(ceph::Formatter *f) {
    return;
  }

  /**
   * Return your perf counters if you have any.  Subclasses are not
   * required to implement this, and callers must respect a null return
   * value.
   */
  virtual PerfCounters *get_perf_counters() {
    return nullptr;
  }

  /**
   * Access implementation specific integral property corresponding
   * to passed property and prefic.
   * Return value is true if property is valid for prefix, populates out.
   */
  virtual bool get_property(
    const std::string &property,
    uint64_t *out) {
    return false;
  }
protected:
  // 持有已注册算子的共享引用，供后端开库时构造合并规则。
  /// List of matching prefixes/ColumnFamilies and merge operators
  std::vector<std::pair<std::string,
			std::shared_ptr<MergeOperator> > > merge_ops;
public:
  // 用左闭右开区间描述一块键空间，相邻块可以共用同一个分界键。
  struct keyrange_t {
    // 扫描从首个不小于该键的记录开始。
    std::string first_key;    // is in the range if exists
    // 到达或越过此键就停止，避免相邻块重复读取。
    std::string upper_bound;  // is not in the range even if exists
  };
  // 按估计字节数划分键区间，RocksDB 要求目标块数和最小块字节数为正，允许偏差比例非负。
  /// splits a key range into multiple chunks of more or less equal size
  virtual void util_divide_key_range(
    const std::string& prefix,        // table to operate on
    const std::string& starting_key,  // included if exists
    const std::string& guardrail_key, // excluded if exists
    uint64_t chunk_count,             // desired chunk count, but fewer can happen
    uint64_t min_chunk_size,          // do not produce chunk smaller than this
    float accepted_variance,          // +/- fluctuation of produced chunk size,
                                      // smaller value requires more work, use 0.1 ?
    std::vector<keyrange_t>& chunks){ // out: chunks
      // 清空上次划分结果，避免旧区间混入本轮输出。
      chunks.clear();
      // 基类不做大小估算，即使请求多块也只返回原始区间。
      chunks.emplace_back(starting_key, guardrail_key);
      return;
    }
};

#endif
