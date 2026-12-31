// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <limits>
#include <map>

#include "include/Context.h"
#include "include/int_types.h"
#include "include/buffer.h"

#include "osd/osd_types.h"

// 操作缓冲尾部不足时一次预留三十二条定长记录，事务操作数不限于此。
#define OPS_PER_PTR 32

// 消费一张带计数的键值表，将原编码追加到输出供后端逐项读取。
void decode_str_str_map_to_bl(ceph::buffer::list::const_iterator& p, ceph::buffer::list *out);
// 消费一组带计数的键，输出保留集合头以便后端识别空集合。
void decode_str_set_to_bl(ceph::buffer::list::const_iterator& p, ceph::buffer::list *out);


/*********************************
 * transaction
 *
 * A Transaction represents a sequence of primitive mutation
 * operations.
 *
 * Three events in the life of a Transaction result in
 * callbacks. Any Transaction can contain any number of callback
 * objects (Context) for any combination of the three classes of
 * callbacks:
 *
 *    on_applied_sync, on_applied, and on_commit.
 *
 * The "on_applied" and "on_applied_sync" callbacks are invoked when
 * the modifications requested by the Transaction are visible to
 * subsequent ObjectStore operations, i.e., the results are
 * readable. The only conceptual difference between on_applied and
 * on_applied_sync is the specific thread and locking environment in
 * which the callbacks operate.  "on_applied_sync" is called
 * directly by an ObjectStore execution thread. It is expected to
 * execute quickly and must not acquire any locks of the calling
 * environment. Conversely, "on_applied" is called from the separate
 * Finisher thread, meaning that it can contend for calling
 * environment locks. NB, on_applied and on_applied_sync are
 * sometimes called on_readable and on_readable_sync.
 *
 * The "on_commit" callback is also called from the Finisher thread
 * and indicates that all of the mutations have been durably
 * committed to stable storage (i.e., are now software/hardware
 * crashproof).
 *
 * At the implementation level, each mutation primitive (and its
 * associated data) can be serialized to a single buffer.  That
 * serialization, however, does not copy any data, but (using the
 * ceph::buffer::list library) will reference the original buffers.  This
 * implies that the buffer that contains the data being submitted
 * must remain stable until the on_commit callback completes.  In
 * practice, ceph::buffer::list handles all of this for you and this
 * subtlety is only relevant if you are referencing an existing
 * buffer via buffer::raw_static.
 *
 * Some implementations of ObjectStore choose to implement their own
 * form of journaling that uses the serialized form of a
 * Transaction. This requires that the encode/decode logic properly
 * version itself and handle version upgrades that might change the
 * format of the encoded Transaction. This has already happened a
 * couple of times and the Transaction object contains some helper
 * variables that aid in this legacy decoding:
 *
 *   sobject_encoding detects an older/simpler version of oid
 *   present in pre-bobtail versions of ceph.  use_pool_override
 *   also detects a situation where the pool of an oid can be
 *   overridden for legacy operations/buffers.  For non-legacy
 *   implementations of ObjectStore, neither of these fields are
 *   relevant.
 *
 *
 * TRANSACTION ISOLATION
 *
 * Except as noted above, isolation is the responsibility of the
 * caller. In other words, if any storage element (storage element
 * == any of the four portions of an object as described above) is
 * altered by a transaction (including deletion), the caller
 * promises not to attempt to read that element while the
 * transaction is pending (here pending means from the time of
 * issuance until the "on_applied_sync" callback has been
 * received). Violations of isolation need not be detected by
 * ObjectStore and there is no corresponding error mechanism for
 * reporting an isolation violation (crashing would be the
 * appropriate way to report an isolation violation if detected).
 *
 * Enumeration operations may violate transaction isolation as
 * described above when a storage element is being created or
 * deleted as part of a transaction. In this case, ObjectStore is
 * allowed to consider the enumeration operation to either precede
 * or follow the violating transaction element. In other words, the
 * presence/absence of the mutated element in the enumeration is
 * entirely at the discretion of ObjectStore. The arbitrary ordering
 * applies independently to each transaction element. For example,
 * if a transaction contains two mutating elements "create A" and
 * "delete B". And an enumeration operation is performed while this
 * transaction is pending. It is permissible for ObjectStore to
 * report any of the four possible combinations of the existence of
 * A and B.
 *
 */
namespace ceph::os {
// 事务只描述有序变更，调用方负责隔离在途访问，后端负责执行并发出通知。
class Transaction {
public:
  // 数值随操作记录序列化，保留旧编号并不代表各后端都支持执行。
  enum {
    // 空操作占一条记录，不引用集合或对象。
    OP_NOP =          0,
    // 创建要求对象尚不存在，允许后端按此前提查找对象。
    OP_CREATE =       7,   // cid, oid
    // 确保对象存在，已有内容应保留。
    OP_TOUCH =        9,   // cid, oid
    // 写入还需按事务格式从载荷流取数据。
    OP_WRITE =        10,  // cid, oid, offset, len, bl
    // 清零仅携带范围，无需传送零填充缓冲。
    OP_ZERO =         11,  // cid, oid, offset, len
    // 当前构造器用 off 保存截断后的字节数。
    OP_TRUNCATE =     12,  // cid, oid, len
    // 删除对象连同附属属性和 OMAP。
    OP_REMOVE =       13,  // cid, oid
    // 单属性操作按名称、值的顺序取参。
    OP_SETATTR =      14,  // cid, oid, attrname, bl
    // 多属性一次读取整张表。
    OP_SETATTRS =     15,  // cid, oid, attrset
    // 删除单个属性只消费名称。
    OP_RMATTR =       16,  // cid, oid, attrname
    // 整对象克隆在同一集合内指定目标。
    OP_CLONE =        17,  // cid, oid, newoid
    // 旧范围克隆编号不表达独立的目标偏移。
    OP_CLONERANGE =   18,  // cid, oid, newoid, offset, len
    // 新范围克隆分别携带源和目标起点。
    OP_CLONERANGE2 =  30,  // cid, oid, newoid, srcoff, len, dstoff

    // 保留旧缓存提示编号，BlueStore 遇到它时跳过。
    OP_TRIMCACHE =    19,  // cid, oid, offset, len  **DEPRECATED**

    // 创建集合时记录划分所用的位数。
    OP_MKCOLL =       20,  // cid
    // 删除前调用方应已清空集合。
    OP_RMCOLL =       21,  // cid
    // 旧式移动的第一步，在目标集合添加对象。
    OP_COLL_ADD =     22,  // cid, oldcid, oid
    // 旧式移动的第二步，移除源集合中的对象。
    OP_COLL_REMOVE =  23,  // cid, oid
    // 集合属性与对象属性分开编号，BlueStore 将此操作标为不支持并进入错误分支。
    OP_COLL_SETATTR = 24,  // cid, attrname, bl
    // 集合属性删除只需属性名。
    OP_COLL_RMATTR =  25,  // cid, attrname
    // 集合批量属性使用表形载荷。
    OP_COLL_SETATTRS = 26,  // cid, attrset
    // 保留早期移动编号，下面的旧移动接口实际发出两条记录。
    OP_COLL_MOVE =    8,   // newcid, oldcid, oid

    // 清空对象的扩展属性，不涉及 OMAP。
    OP_RMATTRS =      28,  // cid, oid
    // 集合本身改名，BlueStore 未实现该编号。
    OP_COLL_RENAME =       29,  // cid, newcid

    // 以下 OMAP 操作同时依赖集合号和对象号。
    OP_OMAP_CLEAR = 31,   // cid
    // 键值表只替换传入的键。
    OP_OMAP_SETKEYS = 32, // cid, attrset
    // 键集合列出逐个删除的目标。
    OP_OMAP_RMKEYS = 33,  // cid, keyset
    // 头部作为独立值编码。
    OP_OMAP_SETHEADER = 34, // cid, header
    // 旧拆分隐含创建目标，BlueStore 拒绝此编号。
    OP_SPLIT_COLLECTION = 35, // cid, bits, destination
    // 新拆分要求目标集合已存在。
    OP_SPLIT_COLLECTION2 = 36, /* cid, bits, destination
				    doesn't create the destination */
    // 删除范围由两个字符串界定，右端不包含在内。
    OP_OMAP_RMKEYRANGE = 37,  // cid, oid, firstkey, lastkey
    // 记录源和目标两组身份，具体后端可限制跨集合操作。
    OP_COLL_MOVE_RENAME = 38,   // oldcid, oldoid, newcid, newoid

    // 对象分配提示包含两种预期大小及标志。
    OP_SETALLOCHINT = 39,  // cid, oid, object_size, write_size
    // 集合提示按类型解释额外的缓冲。
    OP_COLL_HINT = 40, // cid, type, bl

    // 尝试改名时允许源对象缺失。
    OP_TRY_RENAME = 41,   // oldcid, oldoid, newoid

    // 只记录集合位数变更，后端需单独支持该编号。
    OP_COLL_SET_BITS = 42, // cid, bits

    // 合并同时携带目标集合及合并后的位数。
    OP_MERGE_COLLECTION = 43, // cid, destination
    // 临时恢复对象额外引用最终目标的身份。
    OP_TOUCH_TEMP = 44, // cid, temp_oid, target_oid
  };

  // Transaction hint type
  // 集合提示的类型决定变长参数的内部布局。
  enum {
    // BlueStore 读取 PG 数和预期对象数后不据此分配空间。
    COLL_HINT_EXPECTED_NUM_OBJECTS = 1,
  };

  // 定长小端记录可连续存放，只有操作码指定的字段参与解释。
  struct Op {
    // 后端据此选择分支及应消费的变长参数。
    ceph_le32 op;
    // 本事务集合表中的下标，涉及两个集合时指源集合。
    ceph_le32 cid;
    // 对象表中的下标，零也是有效编号。
    ceph_le32 oid;
    // 对象内的字节偏移，截断时复用为新长度。
    ceph_le64 off;
    // 写入、清零或范围克隆覆盖的字节数。
    ceph_le64 len;
    // 双集合操作的目标下标，使用与源相同的集合表。
    ceph_le32 dest_cid;
    // 克隆、改名或临时恢复操作引用的另一对象。
    ceph_le32 dest_oid;               //OP_CLONE, OP_CLONERANGE
    // 范围克隆在目标对象内的字节起点。
    ceph_le64 dest_off;               //OP_CLONERANGE
    // 集合提示用作类型，对象分配提示用作标志位。
    ceph_le32 hint;                   //OP_COLL_HINT,OP_SETALLOCHINT
    // 预计对象总字节数，零表示未提供大小建议。
    ceph_le64 expected_object_size;   //OP_SETALLOCHINT
    // 预计单次写入的字节数，与对象总大小分别传递。
    ceph_le64 expected_write_size;    //OP_SETALLOCHINT
    // 创建、拆分或合并后集合使用的哈希位数。
    ceph_le32 split_bits;             //OP_SPLIT_COLLECTION2,OP_COLL_SET_BITS,
                                      //OP_MKCOLL
    // 记录拆分余数，BlueStore 迁移缓存时从目标 PG 取匹配值。
    ceph_le32 split_rem;              //OP_SPLIT_COLLECTION2
  } __attribute__ ((packed)) ;

  // 事务尾部按固定布局整体编解码，保留字段也占用传输空间。
  struct TransactionData {
    // 定长操作记录总数，迭代器以此判断何时停止。
    ceph_le64 ops;
    // 以下三个四字节保留位维持后续标志的编码偏移。
    ceph_le32 unused1;
    ceph_le32 unused2;
    ceph_le32 unused3;
    // 整个事务共享的访问建议位，各次写入按位累积。
    ceph_le32 fadvise_flags;

    // 空事务从零条操作、无建议开始，保留位也写成零。
    TransactionData() noexcept :
      ops(0),
      unused1(0),
      unused2(0),
      unused3(0),
      fadvise_flags(0) { }

    // override default move operations to reset default values
    // 移动构造只接收有效字段，目标保留位重新清零。
    TransactionData(TransactionData&& other) noexcept :
      ops(other.ops),
      fadvise_flags(other.fadvise_flags) {
      unused1 = unused2 = unused3 = 0;
      // 源事务不再声明有操作，也不保留上次的访问建议。
      other.ops = 0;
      other.fadvise_flags = 0;
    }
    // 移动赋值替换计数和建议，目标现有的保留字段不参与赋值。
    TransactionData& operator=(TransactionData&& other) noexcept {
      ops = other.ops;
      fadvise_flags = other.fadvise_flags;
      // 同步清空源的逻辑状态，避免按旧计数读取移走的记录。
      other.ops = 0;
      other.fadvise_flags = 0;
      return *this;
    }

    // 默认复制按字段保留整个尾部，包括保留位。
    TransactionData(const TransactionData& other) = default;
    // 复制赋值不会清空来源的操作计数。
    TransactionData& operator=(const TransactionData& other) = default;

    // 直接追加紧凑的小端布局，外层事务负责编码版本。
    void encode(ceph::buffer::list& bl) const {
      bl.append((char*)this, sizeof(TransactionData));
    }
    // 从当前游标读取完整尾部，缺少字节时由缓冲迭代器报告异常。
    void decode(ceph::buffer::list::const_iterator &bl) {
      bl.copy(sizeof(TransactionData), (char*)this);
    }
  } __attribute__ ((packed)) ;

private:
  // 将计数和访问建议与下方可变长度的索引、载荷分开存放。
  TransactionData data;

  // 集合身份到事务内编号的映射，同一集合多次出现时复用编号。
  std::map<coll_t, uint32_t> coll_index;
  // 完整对象身份到编号的映射，分片号也是键的一部分。
  std::map<ghobject_t, uint32_t> object_index;

  // 下一新增集合的下标，从零连续分配以便反查。
  uint32_t coll_id = 0;
  // 下一新增对象的下标，与集合编号独立计数。
  uint32_t object_id = 0;
  // 决定写入数据实际布局的特性位，默认采用旧格式。
  uint64_t data_features = 0;

  /* Transactions are encoded/decoded in two formats. The old format
   * (v <= 9) does not page align write data in inter-OSD messages and
   * can degrade performance. New, aligned format (v >= 10) encodes
   * aligned data at the start of the message. Transactions are encoded
   * in the format determined by the replica set's common feature bits.
   * When a message is recevied and decoded the transaction has a fixed
   * format, thereafter there are limitations for encode and append
   * operations
   */
  // 按写入顺序串接完整页，旧格式不向此流写数据。
  ceph::buffer::list data_aligned_bl;
  // 保存非整页片段和变长参数，旧格式还在这里保存全部写入。
  ceph::buffer::list data_misaligned_bl;

  // 用事务自身特性判定是否拆页，外层消息版本不能替代此判断。
  bool is_format_aligned() const {
    return HAVE_FEATURE(data_features, SERVER_TENTACLE);
  }

  // 按构造顺序排列定长操作，载荷由迭代器另行消费。
  ceph::buffer::list op_bl;

  // 异步可读回调留在本地，BlueStore 即使绕过干净缓存也能从在写缓冲读取新数据。
  std::list<Context *> on_applied;
  // BlueStore 在解析操作前就移走提交回调，待 KV 批次同步完成后才将其排队。
  std::list<Context *> on_commit;
  // 可读时由执行线程直接完成，回调应短小且避免重入调用方的锁。
  std::list<Context *> on_applied_sync;

public:
  // 默认构造可直接用单缓冲的旧版编码接口。
  Transaction() = default;
  // 在第一次写入前固定数据布局，后续追加必须使用相同特性。
  explicit Transaction(uint64_t data_features)
    : data_features(data_features) {
  }

  // override default move operations to reset default values
  // 移动时把索引、三条缓冲流和待通知的回调一起交给新事务。
  Transaction(Transaction&& other) noexcept :
    data(std::move(other.data)),
    coll_index(std::move(other.coll_index)),
    object_index(std::move(other.object_index)),
    coll_id(other.coll_id),
    object_id(other.object_id),
    data_features(other.data_features),
    data_aligned_bl(std::move(other.data_aligned_bl)),
    data_misaligned_bl(std::move(other.data_misaligned_bl)),
    op_bl(std::move(other.op_bl)),
    on_applied(std::move(other.on_applied)),
    on_commit(std::move(other.on_commit)),
    on_applied_sync(std::move(other.on_applied_sync)) {
    // 源的操作计数已由尾部移动清零，这里同时重置两个编号分配器。
    other.coll_id = 0;
    other.object_id = 0;
  }

  // 移动赋值覆盖目标原有内容，不会替调用方执行被覆盖的回调。
  Transaction& operator=(Transaction&& other) noexcept {
    data = std::move(other.data);
    coll_index = std::move(other.coll_index);
    object_index = std::move(other.object_index);
    // 连同特性位接收编号状态，后续新增记录才能沿用相同布局。
    data_features = other.data_features;
    coll_id = other.coll_id;
    object_id = other.object_id;
    data_aligned_bl = std::move(other.data_aligned_bl);
    data_misaligned_bl = std::move(other.data_misaligned_bl);
    op_bl = std::move(other.op_bl);
    // 三类回调各自转移，移动本身不表示可读或提交。
    on_applied = std::move(other.on_applied);
    on_commit = std::move(other.on_commit);
    on_applied_sync = std::move(other.on_applied_sync);
    // 源事务重新从零编号，仍保留原数据格式选择。
    other.coll_id = 0;
    other.object_id = 0;
    return *this;
  }

  // 副本持有独立的索引表，但回调指针仍指向原对象，调用方不能让两份事务重复完成同一回调。
  Transaction(const Transaction& other) = default;
  // 默认赋值也只复制指针，不克隆回调对象。
  Transaction& operator=(const Transaction& other) = default;

  // 取走当前事务的全部状态，同时将本对象恢复为默认构造状态。
  Transaction claim_and_reset() {
    auto ret = Transaction();
    // 交换也重置本对象的特性位，区别于仅移动其缓冲。
    std::swap(*this, ret);
    return ret;
  }

  // expose object_index for FileStore::Op's benefit
  // 返回内部索引的只读引用，编号只在本事务内有意义。
  const std::map<ghobject_t, uint32_t>& get_object_index() const {
    return object_index;
  }

  /* Operations on callback contexts */
  // 登记异步可读通知，空指针表示调用方无需该通知。
  void register_on_applied(Context *c) {
    if (!c) return;
    // 按登记顺序排入本地列表，尚未提交给执行线程。
    on_applied.push_back(c);
  }
  // 登记持久提交通知，未提供回调时不占用列表项。
  void register_on_commit(Context *c) {
    if (!c) return;
    // BlueStore 将延迟写记录与元数据一起提交，通知时目标数据块可能仍待写入。
    on_commit.push_back(c);
  }
  // 登记同步可读通知，可选回调为空时直接跳过。
  void register_on_applied_sync(Context *c) {
    if (!c) return;
    // BlueStore 首次驱动状态机返回后就同步通知可读，此时直接写仍可能在等待设备完成。
    on_applied_sync.push_back(c);
  }
  // 让同一回调等待异步可读和提交两个分支都释放引用。
  void register_on_complete(Context *c) {
    // 无回调时无需创建共享对象及两个包装上下文。
    if (!c) return;
    // 最后一个引用析构时以零完成原回调，不汇总两个分支的返回码。
    RunOnDeleteRef _complete (std::make_shared<RunOnDelete>(c));
    // 可读分支持有一份引用，先完成也不会提前触发原回调。
    register_on_applied(new ContainerContext<RunOnDeleteRef>(_complete));
    // 提交分支持有另一份引用，两者没有固定的执行先后要求。
    register_on_commit(new ContainerContext<RunOnDeleteRef>(_complete));
  }
  // 任意通知列表非空即有待移交的回调，和操作数无关。
  bool has_contexts() const {
    return
	!on_commit.empty() ||
	!on_applied.empty() ||
	!on_applied_sync.empty();
  }

  // 每个阶段至多交出一个上下文，MemStore 在执行完这批内存变更后调用此重载。
  static void collect_contexts(
    std::vector<Transaction>& t,
    Context **out_on_applied,
    Context **out_on_commit,
    Context **out_on_applied_sync) {
    // 三个输出槽都必须存在，空阶段通过写入空指针表示。
    ceph_assert(out_on_applied);
    ceph_assert(out_on_commit);
    ceph_assert(out_on_applied_sync);
    std::list<Context *> on_applied, on_commit, on_applied_sync;
    // 按事务顺序摘走各列表，保留同一阶段内的登记次序。
    for (auto& i : t) {
	on_applied.splice(on_applied.end(), i.on_applied);
	on_commit.splice(on_commit.end(), i.on_commit);
	on_applied_sync.splice(on_applied_sync.end(), i.on_applied_sync);
    }
    // 空列表返回空指针，单项直接交出，多项封装成组合回调。
    *out_on_applied = C_Contexts::list_to_context(on_applied);
    *out_on_commit = C_Contexts::list_to_context(on_commit);
    *out_on_applied_sync = C_Contexts::list_to_context(on_applied_sync);
  }
  // BlueStore 入队时用此重载分离可读通知和随事务上下文流转的提交通知。
  static void collect_contexts(
    std::vector<Transaction>& t,
    std::list<Context*> *out_on_applied,
    std::list<Context*> *out_on_commit,
    std::list<Context*> *out_on_applied_sync) {
    // 输出列表由调用方提供，允许已有回调排在本批之前。
    ceph_assert(out_on_applied);
    ceph_assert(out_on_commit);
    ceph_assert(out_on_applied_sync);
    // 逐个事务转移链表节点，原事务不再持有这些待通知项。
    for (auto& i : t) {
	// 异步可读列表留给集合的回调队列或 Finisher。
	out_on_applied->splice(out_on_applied->end(), i.on_applied);
	// 提交列表转入事务上下文，BlueStore 用同一把队列锁保护 flush_commit 追加回调和 KV_DONE 时移交列表。
	out_on_commit->splice(out_on_commit->end(), i.on_commit);
	// 同步列表保留给入队线程直接执行。
	out_on_applied_sync->splice(out_on_applied_sync->end(),
				    i.on_applied_sync);
    }
  }
  // 合并单笔事务所有回调，使用此接口后无法再分阶段触发。
  static Context *collect_all_contexts(
    Transaction& t) {
    std::list<Context*> contexts;
    // 组合顺序固定为异步可读、提交、同步可读，不代表实际事件先后。
    contexts.splice(contexts.end(), t.on_applied);
    contexts.splice(contexts.end(), t.on_commit);
    contexts.splice(contexts.end(), t.on_applied_sync);
    // 取尽三个源列表后交出一个上下文，无回调时返回空指针。
    return C_Contexts::list_to_context(contexts);
  }

  // 取走异步可读回调，重复提取时只会得到新登记的项。
  Context *get_on_applied() {
    return C_Contexts::list_to_context(on_applied);
  }
  // 取走提交回调，由接收者负责在提交条件满足后完成。
  Context *get_on_commit() {
    return C_Contexts::list_to_context(on_commit);
  }
  // 取走同步可读回调，此处不执行回调。
  Context *get_on_applied_sync() {
    return C_Contexts::list_to_context(on_applied_sync);
  }

  // 整体覆盖访问建议，先前写入累积的标志也会被替换。
  void set_fadvise_flags(uint32_t flags) {
    data.fadvise_flags = flags;
  }
  // 在保留已有建议的前提下加入新的标志位。
  void set_fadvise_flag(uint32_t flag) {
    data.fadvise_flags = data.fadvise_flags | flag;
  }
  // 返回当前所有写操作共享的建议位。
  uint32_t get_fadvise_flags() { return data.fadvise_flags; }

  // 暴露实际载荷特性，便于构造可合并的事务。
  uint64_t get_data_features() const { return data_features; }

  // 交换整笔事务，回调跟随其对应的变更一起转移。
  void swap(Transaction& other) noexcept {
    std::swap(data, other.data);
    std::swap(on_applied, other.on_applied);
    std::swap(on_commit, other.on_commit);
    std::swap(on_applied_sync, other.on_applied_sync);

    // 数据格式、编号表及下一个可用编号必须与记录成套交换。
    std::swap(data_features, other.data_features);
    std::swap(coll_index, other.coll_index);
    std::swap(object_index, other.object_index);
    std::swap(coll_id, other.coll_id);
    std::swap(object_id, other.object_id);
    // 操作流和两条载荷流按相同事务顺序配对。
    op_bl.swap(other.op_bl);
    data_aligned_bl.swap(other.data_aligned_bl);
    data_misaligned_bl.swap(other.data_misaligned_bl);
  }

  // 实现通过另建两张表保留编号，调用方须确保改号后各键仍唯一。
  /// Remap all shard identifiers in this transaction's index tables
  /// using extract()/reinsert. The op buffer and data buffers are
  /// unaffected since they store indices, not identities.
  /// Does NOT touch callbacks (on_applied, on_commit, on_applied_sync).
  void remap_shard(shard_id_t new_shard);

  // 拼接事务时按操作码选择需换号的字段，避免误改偏移或未使用的槽位。
  void _update_op(Op* op,
    std::vector<uint32_t> &cm,
    std::vector<uint32_t> &om) {

    switch (op->op) {
    // 空操作没有身份引用，可原样保留。
    case OP_NOP:
      break;

    // 单对象操作只需转换一个集合号和一个对象号。
    case OP_CREATE:
    case OP_TOUCH:
    case OP_REMOVE:
    case OP_SETATTR:
    case OP_SETATTRS:
    case OP_RMATTR:
    case OP_RMATTRS:
    case OP_COLL_REMOVE:
    case OP_OMAP_CLEAR:
    case OP_OMAP_SETKEYS:
    case OP_OMAP_RMKEYS:
    case OP_OMAP_RMKEYRANGE:
    case OP_OMAP_SETHEADER:
    case OP_WRITE:
    case OP_ZERO:
    case OP_TRUNCATE:
    case OP_SETALLOCHINT:
      // 先确认源编号能索引两张映射表，异常编号会触发断言。
      ceph_assert(op->cid < cm.size());
      ceph_assert(op->oid < om.size());
      // 用原事务的编号查出合并后的编号，后端据此反查身份。
      op->cid = cm[op->cid];
      op->oid = om[op->oid];
      break;

    // 临时对象和克隆操作在同一集合内引用两个对象。
    case OP_TOUCH_TEMP:
    case OP_CLONERANGE2:
    case OP_CLONE:
      ceph_assert(op->cid < cm.size());
      ceph_assert(op->oid < om.size());
      // 第二个对象同样来自源对象表，需单独检查。
      ceph_assert(op->dest_oid < om.size());
      op->cid = cm[op->cid];
      op->oid = om[op->oid];
      // 目标对象换号后才与合并后的对象表一致。
      op->dest_oid = om[op->dest_oid];
      break;

    // 纯集合操作不引用对象，不能用默认的零去查可能为空的对象表。
    case OP_MKCOLL:
    case OP_RMCOLL:
    case OP_COLL_SETATTR:
    case OP_COLL_RMATTR:
    case OP_COLL_SETATTRS:
    case OP_COLL_HINT:
    case OP_COLL_SET_BITS:
      // 只验证并替换集合下标，位数和提示内容保持原值。
      ceph_assert(op->cid < cm.size());
      op->cid = cm[op->cid];
      break;

    // 旧式添加涉及两个集合和一个对象。
    case OP_COLL_ADD:
      ceph_assert(op->cid < cm.size());
      ceph_assert(op->oid < om.size());
      // 此处断言比较的是对象表大小，下一步目标集合实际查的是集合表。
      ceph_assert(op->dest_cid < om.size());
      op->cid = cm[op->cid];
      op->dest_cid = cm[op->dest_cid];
      op->oid = om[op->oid];
      break;

    // 移动并改名同时携带两端的集合和对象，四个下标都必须可映射。
    case OP_COLL_MOVE_RENAME:
      ceph_assert(op->cid < cm.size());
      ceph_assert(op->oid < om.size());
      ceph_assert(op->dest_cid < cm.size());
      ceph_assert(op->dest_oid < om.size());
      // 源、目标分别换号，不能假定不同事务给同一身份分配相同编号。
      op->cid = cm[op->cid];
      op->oid = om[op->oid];
      op->dest_cid = cm[op->dest_cid];
      op->dest_oid = om[op->dest_oid];
      break;

    // 尝试改名只转换源集合及两个对象号，未改写目标集合槽。
    case OP_TRY_RENAME:
      ceph_assert(op->cid < cm.size());
      ceph_assert(op->oid < om.size());
      ceph_assert(op->dest_oid < om.size());
      op->cid = cm[op->cid];
      op->oid = om[op->oid];
      op->dest_oid = om[op->dest_oid];
	break;

    // 拆分时两端集合都要换号，哈希位数和余数不随编号变化。
    case OP_SPLIT_COLLECTION2:
      ceph_assert(op->cid < cm.size());
	ceph_assert(op->dest_cid < cm.size());
      op->cid = cm[op->cid];
      op->dest_cid = cm[op->dest_cid];
      break;

    // 合并沿用原来的方向，将源和目标各自映射到新集合表。
    case OP_MERGE_COLLECTION:
      ceph_assert(op->cid < cm.size());
	ceph_assert(op->dest_cid < cm.size());
      op->cid = cm[op->cid];
      op->dest_cid = cm[op->dest_cid];
      break;

    // 未识别的记录无法确定哪些字段是下标，直接终止以免错误引用。
    default:
      ceph_abort_msg("Unknown OP");
    }
  }
  // 在可写的操作副本上逐条改号，不触碰变长数据。
  void _update_op_bl(
    ceph::buffer::list& bl,
    std::vector<uint32_t> &cm,
    std::vector<uint32_t> &om) {
    // 每段必须由完整记录组成，跨段的半条记录不能原地解释。
    for (auto& bp : bl.buffers()) {
      ceph_assert(bp.length() % sizeof(Op) == 0);

      // 取得本段的可写地址，调用方已为操作流制作独立副本。
      char* raw_p = const_cast<char*>(bp.c_str());
      char* raw_end = raw_p + bp.length();
      // 在段末前每次只消费一条定长操作。
      while (raw_p < raw_end) {
        // 用集合映射和对象映射共同修正本条记录。
        _update_op(reinterpret_cast<Op*>(raw_p), cm, om);
        raw_p += sizeof(Op);
      }
    }
  }
  // 实现会移走回调，但操作取自副本，来源的操作计数和载荷仍在。
  /// Append the operations of the parameter to this Transaction. Those operations are removed from the parameter Transaction
  void append(Transaction& other) {
    //appending a transaction in new format with a transaction in old format
    //or versa versa is not supported.
    // 这里要求全部特性位相等，仅仅都能按旧格式解码还不够。
    ceph_assert(data_features == other.data_features);
    // 合并操作数供迭代终止判断，两边的访问建议对合并后的写入共同生效。
    data.ops = data.ops + other.data.ops;
    data.fadvise_flags = data.fadvise_flags | other.data.fadvise_flags;
    // 在各阶段原有回调之后接入来源回调，避免来源再次通知。
    on_applied.splice(on_applied.end(), other.on_applied);
    on_commit.splice(on_commit.end(), other.on_commit);
    on_applied_sync.splice(on_applied_sync.end(), other.on_applied_sync);

    //append coll_index & object_index
    // 集合映射以来源的连续编号为下标，值为本事务分配的编号。
    std::vector<uint32_t> cm(other.coll_index.size());
    std::map<coll_t, uint32_t>::iterator coll_index_p;
    // 表按身份排序，遍历次序未必等于当初分配编号的顺序。
    for (coll_index_p = other.coll_index.begin();
         coll_index_p != other.coll_index.end();
         ++coll_index_p) {
      // 已知集合复用原编号，首次遇到的集合扩充本事务的表。
      cm[coll_index_p->second] = _get_coll_id(coll_index_p->first);
    }

    // 对象与集合独立编号，另建按旧对象号查询的映射。
    std::vector<uint32_t> om(other.object_index.size());
    std::map<ghobject_t, uint32_t>::iterator object_index_p;
    // 遍历来源中不同的对象身份，每个身份只需分配一次。
    for (object_index_p = other.object_index.begin();
         object_index_p != other.object_index.end();
         ++object_index_p) {
      // 保存旧号到新号的对应关系，供源和目标字段共用。
      om[object_index_p->second] = _get_object_id(object_index_p->first);
    }

    //the other.op_bl SHOULD NOT be changes during append operation,
    //we use additional ceph::buffer::list to avoid this problem
    // 缓冲链可能共享底层存储，直接改号会影响仍使用原索引的事务。
    ceph::buffer::list other_op_bl;
    {
      // 按实际操作字节数分配连续空间，跨片段复制出可独立修改的记录。
      ceph::buffer::ptr other_op_bl_ptr(other.op_bl.length());
      other.op_bl.begin().copy(other.op_bl.length(), other_op_bl_ptr.c_str());
      // 将独立存储移入临时链，随后只修改这份副本。
      other_op_bl.append(std::move(other_op_bl_ptr));
    }

    //update other_op_bl with cm & om
    //When the other is appended to current transaction, all coll_index and
    //object_index in other.op_buffer should be updated by new index of the
    //combined transaction
    // 先换号再连接，避免把本事务原有记录也按来源编号重写。
    _update_op_bl(other_op_bl, cm, om);

    //append op_bl
    // 操作顺序先本事务后来源事务，两个参数流必须遵守同一顺序。
    op_bl.append(other_op_bl);
    //append data_bl's
    // 整页数据和其余参数分别追加，保持各自的解码游标连续。
    data_aligned_bl.append(other.data_aligned_bl);
    data_misaligned_bl.append(other.data_misaligned_bl);
  }

  /** Inquires about the Transaction as a whole. */

  // 按本事务自身布局计算编码字节数，BlueStore 用它计入限流成本。
  /// How big is the encoded Transaction buffer? Exact for the layout
  /// encode() emits for this transaction's own data_features (see
  /// _get_encoded_framing_bytes()). BlueStore charges the result as the
  /// transaction's throttle cost, so both payload bufferlists count.
  uint64_t get_encoded_bytes() {
    // framing plus the two index counts; the loops below are the only
    // per-entry work
    // 固定开销之外，每张索引表还各有一个四字节元素计数。
    size_t final_size = _get_encoded_framing_bytes() + sizeof(__u32) * 2;

    // coll_index second and object_index second
    // 每项的编号固定占四字节，身份键的长度需另算。
    final_size += (coll_index.size() + object_index.size()) * sizeof(__u32);

    // coll_index first
    // 逐个累计集合标识的编码长度，不使用内存中节点的大小。
    for (auto p = coll_index.begin(); p != coll_index.end(); ++p) {
	final_size += p->first.encoded_size();
    }

    // object_index first
    // 对象名等字段可变长，需按实际对象身份计费。
    for (auto p = object_index.begin(); p != object_index.end(); ++p) {
	final_size += p->first.encoded_size();
    }

    // 三条流都计入总量，回调和缓冲预留的空闲空间不参与传输。
    return data_aligned_bl.length() +
	data_misaligned_bl.length() +
	op_bl.length() +
	final_size;
  }

  /// Retain old version for regression testing purposes
  uint64_t get_encoded_bytes_test() {
    using ceph::encode;
    // same layouts as get_encoded_bytes(), with coll_index and
    // object_index sized by encoding them
    ceph::buffer::list bl;
    encode(coll_index, bl);
    encode(object_index, bl);

    return data_aligned_bl.length() +
	data_misaligned_bl.length() +
	op_bl.length() +
	bl.length() +
	_get_encoded_framing_bytes();
  }

  // 返回整笔事务的编码开销，包含索引和操作元数据。
  uint64_t get_num_bytes() {
    return get_encoded_bytes();
  }
  // 只按操作数判空，只有回调的事务也会返回真。
  bool empty() {
    return !data.ops;
  }
  // 返回记录数，一次旧式集合移动会占两条。
  /// Number of operations in the transaction
  uint64_t get_num_ops() const {
    return data.ops;
  }

  // 后端用迭代器按记录顺序取参，切换操作前必须消费当前操作的全部载荷。
  /**
   * iterator
   *
   * Helper object to parse Transactions.
   *
   * ObjectStore instances use this object to step down the encoded
   * buffer decoding operation codes and parameters as we go.
   *
   */
  class iterator {
    // 借用原事务读取访问建议，迭代期间原缓冲必须保持有效。
    Transaction *t;

    // 尚未取出的定长记录数，独立于两个数据游标。
    uint64_t ops;
    // 指向下一条操作，按记录大小在连续内存中推进。
    char* op_buffer_p;

    // 仅在新格式写入包含完整页时推进整页游标。
    ceph::buffer::list::const_iterator data_aligned_bl_p;
    // 其余参数共用这一游标，下方的格式开关决定写数据有无长度头。
    ceph::buffer::list::const_iterator data_misaligned_bl_p;
#ifdef WITH_CRIMSON
    bool new_format;
#else
    const bool new_format;
#endif

    // 最近取出的操作，拆页解码要读取其偏移和长度。
    Op *op;

  public:
    // 以集合编号为下标，供后端按同一顺序缓存集合引用。
    std::vector<coll_t> colls;
    // 以对象编号为下标，BlueStore 据此复用本次解析取得的 Onode。
    std::vector<ghobject_t> objects;

  private:
    // 两个参数游标从各自流首开始，按事务特性固定解析规则。
    explicit iterator(Transaction *t)
      : t(t),
        data_aligned_bl_p(t->data_aligned_bl.cbegin()),
        data_misaligned_bl_p(t->data_misaligned_bl.cbegin()),
        new_format(t->is_format_aligned()),
        colls(t->coll_index.size()),
        objects(t->object_index.size()) {

      // 复制剩余计数，并取得可按固定步长读取的连续操作区。
      ops = t->data.ops;
      op_buffer_p = t->op_bl.c_str();

      std::map<coll_t, uint32_t>::iterator coll_index_p;
      // 将按集合身份排序的正向表倒置，编号才是数组位置。
      for (coll_index_p = t->coll_index.begin();
           coll_index_p != t->coll_index.end();
           ++coll_index_p) {
        colls[coll_index_p->second] = coll_index_p->first;
      }

      std::map<ghobject_t, uint32_t>::iterator object_index_p;
      // 同样按记录中的对象号填表，不能直接沿用键的排序。
      for (object_index_p = t->object_index.begin();
           object_index_p != t->object_index.end();
           ++object_index_p) {
        objects[object_index_p->second] = object_index_p->first;
      }
    }

    // 由事务自身创建迭代器，使游标和反查表来自同一笔事务。
    friend class Transaction;

  public:

    // 只检查剩余记录数，不校验参数流是否齐全。
    bool have_op() {
      return ops > 0;
    }
    // 借出下一条定长记录，变长参数仍需调用对应解码接口读取。
    Op* decode_op() {
      // 读完后继续取操作会触发断言。
      ceph_assert(ops > 0);

      // 保存当前操作供载荷解析，再把指针和剩余计数推进一条。
      op = reinterpret_cast<Op*>(op_buffer_p);
      op_buffer_p += sizeof(Op);
      ops--;

      return op;
    }
    // 从普通参数流读取一个带长度的字符串，例如属性名或范围端点。
    std::string decode_string() {
      using ceph::decode;
      std::string s;
      decode(s, data_misaligned_bl_p);
      return s;
    }
    // 还原当前操作的缓冲参数，新格式写入应使用空输出以便顺序追加。
    void decode_bl(ceph::buffer::list& bl) {
      using ceph::decode;
      // 旧布局的写数据也带长度头，解码后无需处理整页流。
      if (!new_format) {
        decode(bl, data_misaligned_bl_p);
	return;
      }
      // 新布局只对写操作拆页，头部值和集合提示仍按普通缓冲解码。
      if (op->op != OP_WRITE) {
        decode(bl, data_misaligned_bl_p);
	return;
      }
      // 由对象内偏移反推到下一页边界的字节数，已对齐时为零。
      uint64_t alignstart = (0 - op->off) & ~CEPH_PAGE_MASK;
      // 扣除前缀后至少有一整页才会在整页流中占用空间。
      if (op->len >= CEPH_PAGE_SIZE + alignstart) {
        // 向下取整得到整页字节数，尾段起点相对本次写入计算。
        uint64_t alignlen = (op->len - alignstart) & CEPH_PAGE_MASK;
        uint64_t suffixstart = alignstart + alignlen;
        // 起点未对齐时先消费普通流中的页内前缀。
        if (alignstart!=0) {
          // Misaligned chunk at start
          bufferlist prefix;
          // 片段没有独立长度头，按推导出的字节数读取。
          decode_nohead(alignstart, prefix, data_misaligned_bl_p);
          bl.append(prefix);
        }
        // Aligned chunk in middle
        bufferlist aligned;
        // 从另一条流取整页并接在前缀之后，恢复对象内的原顺序。
        decode_nohead(alignlen, aligned, data_aligned_bl_p);
        bl.append(aligned);
        // 末尾恰好对齐时不再动普通游标，以免读走后续参数。
        if (suffixstart != op->len) {
          // Misaligned chunk at end
          bufferlist suffix;
          // 只取整页之后的剩余字节，接到本次输出尾部。
          decode_nohead(op->len-suffixstart, suffix, data_misaligned_bl_p);
          bl.append(suffix);
        }
      } else {
        // 没有完整页时 decode_nohead 会先清空输出，再按记录长度读取普通流。
        decode_nohead(op->len, bl, data_misaligned_bl_p);
      }
    }
    // 将属性表解成每个值由单个缓冲指针表示的映射。
    void decode_attrset(std::map<std::string,ceph::buffer::ptr>& aset) {
      using ceph::decode;
      decode(aset, data_misaligned_bl_p);
    }
    // 保留调用方指定的比较器，将每个属性值解为缓冲链。
    template <class CmpT>
    void decode_attrset(std::map<std::string,ceph::buffer::list,CmpT>& aset) {
      using ceph::decode;
      decode(aset, data_misaligned_bl_p);
    }
    // 只圈定键值表的原始编码，BlueStore 在写入 OMAP 时再逐项解析。
    void decode_attrset_bl(ceph::buffer::list *pbl) {
      decode_str_str_map_to_bl(data_misaligned_bl_p, pbl);
    }
    // 将删除参数直接还原为字符串集合供需要容器的后端使用。
    void decode_keyset(std::set<std::string> &keys){
      using ceph::decode;
      decode(keys, data_misaligned_bl_p);
    }
    // BlueStore 对已有但没有 OMAP 的对象跳过逐键删除，缺失对象则在取参前进入错误分支。
    void decode_keyset_bl(ceph::buffer::list *pbl){
      decode_str_set_to_bl(data_misaligned_bl_p, pbl);
    }

    // 按操作内编号借用对象身份，越界时断言失败。
    const ghobject_t &get_oid(uint32_t oid_id) {
      ceph_assert(oid_id < objects.size());
      return objects[oid_id];
    }
    // 通过反查表取得集合身份，引用只在迭代器持有该表时有效。
    const coll_t &get_cid(uint32_t cid_id) {
      ceph_assert(cid_id < colls.size());
      return colls[cid_id];
    }
    // 每条写操作读取原事务当前的汇总建议。
    uint32_t get_fadvise_flags() const {
	return t->get_fadvise_flags();
    }

    // 只读借出按编号排列的对象表，便于批量访问。
    const std::vector<ghobject_t> &get_objects() const {
      return objects;
    }
  };

  // 每次从首条记录和两条载荷流起点重新解析。
  iterator begin() {
     return iterator(this);
  }

private:
  // 保留从表构建操作的私有声明，当前解码路径直接恢复操作流。
  void _build_actions_from_tbl();

  // 以下构造器只追加操作记录和参数，真正的对象变更由后端执行。
  /**
   * Helper functions to encode the various mutation elements of a
   * transaction.  These are 1:1 with the operation codes (see
   * enumeration above).  These routines ensure that the
   * encoder/creator of a transaction gets the right data in the
   * right place. Sadly, there's no corresponding version nor any
   * form of seat belts for the decoder.
   */
  // 为单条操作取得清零的连续空间，操作计数由各构造器维护。
  Op* _get_next_op() {
    // 尾部不足以容纳完整记录时按批预留，避免将一条记录拆到两段。
    if (op_bl.get_append_buffer_unused_tail_length() < sizeof(Op)) {
      op_bl.reserve(sizeof(Op) * OPS_PER_PTR);
    }
    // append_hole ensures bptr merging. Even huge number of ops
    // shouldn't result in overpopulating bl::_buffers.
    // 只把本条记录的空间计入有效长度，后续操作仍可复用余量。
    char* const p = op_bl.append_hole(sizeof(Op)).c_str();
    // 未被操作赋值的字段也会整体传输，先清除原始内存内容。
    memset(p, 0, sizeof(Op));
    return reinterpret_cast<Op*>(p);
  }
  // 把集合身份压缩为本事务内可复用的连续编号。
  uint32_t _get_coll_id(const coll_t& coll) {
    std::map<coll_t, uint32_t>::iterator c = coll_index.find(coll);
    // 命中已有集合时不推进分配计数，保证相同身份始终指向同一项。
    if (c != coll_index.end())
      return c->second;

    // 首次出现才分配下标并保存正向映射，迭代时据此建反查表。
    uint32_t index_id = coll_id++;
    coll_index[coll] = index_id;
    return index_id;
  }
  // 以完整对象身份查找编号，源对象和目标对象共享此表。
  uint32_t _get_object_id(const ghobject_t& oid) {
    std::map<ghobject_t, uint32_t>::iterator o = object_index.find(oid);
    // 再次访问同一对象时复用编号，后端可命中已取得的对象引用。
    if (o != object_index.end())
      return o->second;

    // 新对象取下一个连续下标，编号从零开始且不按键排序。
    uint32_t index_id = object_id++;
    object_index[oid] = index_id;
    return index_id;
  }

  // 单独计算版本头、流长度和事务尾部占用，变长内容由外层累计。
  /// Bytes encode() spends on framing around the streams, for the layout
  /// this transaction's own data_features selects: the ENCODE_START
  /// header, the length word ahead of op_bl, the packed transaction data,
  /// and the payload framing (version 9: data_misaligned_bl's length word;
  /// version 10: data_features plus the length of each payload bufferlist).
  /// The index maps are not included; each size function sizes those its
  /// own way.
  size_t _get_encoded_framing_bytes() const {
    size_t r = 0;
    // 结构版本、最低兼容版本和结构长度共同构成外层头部。
    r += sizeof(__u8);              // ENCODE_START: struct_v
    r += sizeof(__u8);              // ENCODE_START: struct_compat
    r += sizeof(ceph_le32);         // ENCODE_START: struct_len
    // 两版都包含操作流长度及按固定布局追加的事务数据。
    r += sizeof(__u32);             // length word ahead of op_bl
    r += sizeof(data);              // TransactionData, appended verbatim
    // 分流布局还要描述实际数据特性和两个原始片段的长度。
    if (is_format_aligned()) {
      // version 10: the payload bufferlists go out raw, described here
      r += sizeof(data_features);   // data_features
      r += sizeof(__u32);           // data_aligned_bl.length()
      r += sizeof(__u32);           // data_misaligned_bl.length()
    // 旧版只有内联参数流的长度头，无单独的整页流。
    } else {
      // version 9: data_misaligned_bl is encoded inline
      r += sizeof(__u32);           // length word ahead of data_misaligned_bl
    }
    return r;
  }

public:
  // 追加一条不带参数的记录，BlueStore 取出后直接跳过。
  /// noop. 'nuf said
  void nop() {
    Op* _op = _get_next_op();
    _op->op = OP_NOP;
    // 空操作也占用一个迭代位置，必须增加计数。
    data.ops = data.ops + 1;
  }
  // 记录对新对象的创建请求，调用方负责满足对象尚不存在的前提。
  /**
   * create
   *
   * create an object that does not yet exist
   * (behavior is undefined if the object already exists)
   */
  void create(const coll_t& cid, const ghobject_t& oid) {
    // 先分配记录，后端可通过创建操作码区分首次创建和普通触碰。
    Op* _op = _get_next_op();
    _op->op = OP_CREATE;
    // 用集合和对象的局部编号定位新对象，无需附带内容。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 让后端确保集合内已有该对象，已有数据无需重写。
  /**
   * touch
   *
   * Ensure the existance of an object in a collection. Create an
   * empty object if necessary
   */
  void touch(const coll_t& cid, const ghobject_t& oid) {
    // 分配一条触碰记录，允许对象不存在时创建。
    Op* _op = _get_next_op();
    _op->op = OP_TOUCH;
    // 两个编号分别供后端定位集合和复用对象引用。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 为恢复或回填登记临时对象，同时保留最终目标供需要布局信息的后端使用。
  /**
   * touch_temp
   *
   * Ensure the existance of the temp recovering object in a collection.
   * OP_TOUCH_TEMP exists for recovery/backfill objects. Unlike OP_TOUCH,
   * the temp-recovering object must share the **same** laddr object pre-
   * fixes of the target object. See "Multi-push Recovery" in doc/dev/crim-
   * son/seastore_laddr.rst.
   */
  void touch_temp(
    const coll_t& cid,
    const ghobject_t &tmp_oid,
    const ghobject_t &target_oid)
  {
    // BlueStore 将这条记录与普通触碰交给同一执行分支。
    Op* _op = _get_next_op();
    _op->op = OP_TOUCH_TEMP;
    _op->cid = _get_coll_id(cid);
    // 实际触碰的是临时对象，最终对象只占目标编号槽。
    _op->oid = _get_object_id(tmp_oid);
    _op->dest_oid = _get_object_id(target_oid);
    data.ops = data.ops + 1;
  }

  // 描述对象内的一段写入，编码阶段不修改缓存或向设备发起写请求。
  /**
   * Write data to an offset within an object. If the object is too
   * small, it is expanded as needed.  It is possible to specify an
   * offset beyond the current end of an object and it will be
   * expanded as needed. Simple implementations of ObjectStore will
   * just zero the data between the old end of the object and the
   * newly provided data. More sophisticated implementations of
   * ObjectStore will omit the untouched data and store it as a
   * "hole" in the file.
   *
   * Note that a 0-length write does not affect the size of the object.
   */
  void write(const coll_t& cid, const ghobject_t& oid, uint64_t off, uint64_t len,
	       const ceph::buffer::list& write_data, uint32_t flags = 0) {
    using ceph::encode;
    // 载荷可共享输入缓冲，使用 raw_static 的调用方须保持外部数据稳定直到提交回调结束。
    Op* _op = _get_next_op();
    // 计算距下一个页边界的字节数，恰好对齐时前缀为空。
    uint64_t alignstart = (0 - off) & ~CEPH_PAGE_MASK;
    _op->op = OP_WRITE;
    // 集合和对象编号用于 BlueStore 在集合写锁下查找或创建对象。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 记录对象内字节范围，解码器还会用它推导无长度头片段的边界。
    _op->off = off;
    _op->len = len;
    // 声明长度必须与载荷相等，分流格式靠这个长度定位下一条操作的参数。
    ceph_assert(len == write_data.length());
    // 各次写入的建议按位合并，后端看到的是整笔事务的标志。
    data.fadvise_flags = data.fadvise_flags | flags;
    // 不论拆成几段，迭代器只应看到一条写操作。
    data.ops = data.ops + 1;
    // 旧格式把含长度头的完整缓冲放在普通参数流，此后无需拆页。
    if (!is_format_aligned()) {
      encode(write_data, data_misaligned_bl);
      return;
    }
    // 新格式只有在去掉前缀后仍至少剩一整页时才分流。
    if (len >= CEPH_PAGE_SIZE + alignstart) {
      // 向下取整得到连续完整页的总字节数。
      uint64_t alignlen = (len - alignstart) & CEPH_PAGE_MASK;
      // 尾段起点相对于输入缓冲，不能再叠加对象偏移。
      uint64_t suffixstart = alignstart + alignlen;
      // 非对齐起点先留下一个不足整页的前缀。
      if (alignstart != 0) {
        // Misaligned chunk at start
        bufferlist prefix;
        // 引用输入的前缀片段并省略长度头，解码时由偏移还原长度。
        prefix.substr_of(write_data, 0, alignstart);
        encode_nohead(prefix, data_misaligned_bl);
      }
      // Aligned chunk in middle
      bufferlist aligned;
      // 完整页从原缓冲截取后单独串接，避免混入属性等变长字段。
      aligned.substr_of(write_data, alignstart, alignlen);
      encode_nohead(aligned, data_aligned_bl);
      // 写入未停在页边界时才有尾段。
      if (suffixstart != len) {
        // Misaligned chunk at end
        bufferlist suffix;
        // 剩余字节紧随前缀写入普通流，解码时在两者之间插回整页。
        suffix.substr_of(write_data, suffixstart, len-suffixstart);
        encode_nohead(suffix, data_misaligned_bl);
      }
    } else {
      // 即使数据完全落在普通流，新格式仍从操作记录取长度。
      encode_nohead(write_data, data_misaligned_bl);
    }
  }
  // 用范围表示逻辑清零，允许后端自行决定是否释放底层空间。
  /**
   * zero out the indicated byte range within an object. Some
   * ObjectStore instances may optimize this to release the
   * underlying storage space.
   *
   * If the zero range extends beyond the end of the object, the object
   * size is extended, just as if we were writing a buffer full of zeros.
   * EXCEPT if the length is 0, in which case (just like a 0-length write)
   * we do not adjust the object size.
   */
  void zero(const coll_t& cid, const ghobject_t& oid, uint64_t off, uint64_t len) {
    // 清零无需分配等长缓冲，后端按操作码区分零区间与普通写入。
    Op* _op = _get_next_op();
    _op->op = OP_ZERO;
    // 记录清零所属的集合和对象，必要时后端可创建对象。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 偏移和长度以字节计，零长度不要求扩展对象。
    _op->off = off;
    _op->len = len;
    data.ops = data.ops + 1;
  }
  // 指定对象的新字节长度，后端从记录的偏移字段读取。
  /// Discard all data in the object beyond the specified size.
  void truncate(const coll_t& cid, const ghobject_t& oid, uint64_t off) {
    Op* _op = _get_next_op();
    _op->op = OP_TRUNCATE;
    // 定位已有对象，操作本身不携带任何数据片段。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 将新长度写入 off 字段，不能按范围操作去读取 len。
    _op->off = off;
    data.ops = data.ops + 1;
  }
  // 删除指定集合中的对象及其附属数据。
  /// Remove an object. All four parts of the object are removed.
  void remove(const coll_t& cid, const ghobject_t& oid) {
    Op* _op = _get_next_op();
    _op->op = OP_REMOVE;
    // 只记录对象身份，BlueStore 在执行时容许删除目标已不存在。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 将以零结尾的属性名转换为字符串，沿用同一套编码顺序。
  /// Set an xattr of an object
  void setattr(const coll_t& cid, const ghobject_t& oid, const char* name, ceph::buffer::list& val) {
    std::string n(name);
    // 委托字符串重载分配唯一一条操作记录。
    setattr(cid, oid, n, val);
  }
  // 更新单个对象扩展属性，名称和值各自带有长度头。
  /// Set an xattr of an object
  void setattr(const coll_t& cid, const ghobject_t& oid, const std::string& s, ceph::buffer::list& val) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_SETATTR;
    // 先指定属性所属的对象，再把变长参数放入普通流。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 后端先读属性名再读值，调换顺序会把值误当名称。
    encode(s, data_misaligned_bl);
    encode(val, data_misaligned_bl);
    data.ops = data.ops + 1;
  }
  // 一次设置同一对象的多个属性，输入的值各由一个缓冲片段表示。
  /// Set multiple xattrs of an object
  void setattrs(const coll_t& cid,
		const ghobject_t& oid,
		const std::map<std::string,ceph::buffer::ptr,std::less<>>& attrset) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_SETATTRS;
    // 整批属性共用一组集合和对象编号。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 编码条目数及逐项名称和值，后端只消费一张表。
    encode(attrset, data_misaligned_bl);
    data.ops = data.ops + 1;
  }
  // 接受多片段属性值，保持与单片段重载相同的操作码。
  /// Set multiple xattrs of an object
  void setattrs(const coll_t& cid,
		const ghobject_t& oid,
		const std::map<std::string,ceph::buffer::list,std::less<>>& attrset) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_SETATTRS;
    // 用同一对象编号关联整批替换项。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 将缓冲链作为属性值编码，片段数不增加操作数。
    encode(attrset, data_misaligned_bl);
    data.ops = data.ops + 1;
  }
  // 将零结尾属性名交给字符串重载，删除时无需传入旧值。
  /// remove an xattr from an object
  void rmattr(const coll_t& cid, const ghobject_t& oid, const char *name) {
    std::string n(name);
    // 复用单属性删除的编码入口，避免重复登记操作。
    rmattr(cid, oid, n);
  }
  // 按名称删除一个扩展属性，保留其他属性。
  /// remove an xattr from an object
  void rmattr(const coll_t& cid, const ghobject_t& oid, const std::string& s) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_RMATTR;
    // 先用定长字段指定属性所在对象。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 普通流仅追加属性名称，下一参数属于后续操作。
    encode(s, data_misaligned_bl);
    data.ops = data.ops + 1;
  }
  // 删除对象的全部扩展属性，仍保留对象数据与 OMAP。
  /// remove all xattrs from an object
  void rmattrs(const coll_t& cid, const ghobject_t& oid) {
    Op* _op = _get_next_op();
    _op->op = OP_RMATTRS;
    // 目标由两个编号唯一指定，无需枚举现有属性名。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 在同一集合内克隆整个对象，目标已有内容可被替换。
  /**
   * Clone an object into another object.
   *
   * Low-cost (e.g., O(1)) cloning (if supported) is best, but
   * fallback to an O(n) copy is allowed.  All four parts of the
   * object are cloned (data, xattrs, omap header, omap
   * entries).
   *
   * The destination named object may already exist, in
   * which case its previous contents are discarded.
   */
  void clone(const coll_t& cid, const ghobject_t& oid,
	       const ghobject_t& noid) {
    Op* _op = _get_next_op();
    _op->op = OP_CLONE;
    // 两个对象共用集合编号，源与目标在同一张对象表中分别取号。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 将接收克隆内容的对象写入目标槽，克隆数据由后端读取。
    _op->dest_oid = _get_object_id(noid);
    data.ops = data.ops + 1;
  }
  // 仅复制对象数据的一段，源范围应与已有数据相交。
  /**
   * Clone a byte range from one object to another.
   *
   * The data portion of the destination object receives a copy of a
   * portion of the data from the source object. None of the other
   * three parts of an object is copied from the source.
   *
   * The destination object size may be extended to the dstoff + len.
   *
   * The source range *must* overlap with the source object data. If it does
   * not the result is undefined.
   */
  void clone_range(const coll_t& cid, const ghobject_t& oid,
		     const ghobject_t& noid,
		     uint64_t srcoff, uint64_t srclen, uint64_t dstoff) {
    Op* _op = _get_next_op();
    // 选择可表达独立目标偏移的范围克隆编号。
    _op->op = OP_CLONERANGE2;
    // 两端属于同一集合，后端据两个对象号区分读写方向。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    _op->dest_oid = _get_object_id(noid);
    // 源起点和长度界定读取范围，目标起点独立按字节指定。
    _op->off = srcoff;
    _op->len = srclen;
    _op->dest_off = dstoff;
    data.ops = data.ops + 1;
  }

  // 新建集合并传递集合划分所需的哈希位数。
  /// Create the collection
  void create_collection(const coll_t& cid, int bits) {
    Op* _op = _get_next_op();
    _op->op = OP_MKCOLL;
    // 只登记集合编号，创建集合不需要对象表条目。
    _op->cid = _get_coll_id(cid);
    // 后端建集合时直接从记录取得初始位数。
    _op->split_bits = bits;
    data.ops = data.ops + 1;
  }

  // 将类型和载荷一起传给后端，提示是否生效由后端决定。
  /**
   * Give the collection a hint.
   *
   * @param cid  - collection id.
   * @param type - hint type.
   * @param hint - the hint payload, which contains the customized
   *               data along with the hint type.
   */
  void collection_hint(const coll_t& cid, uint32_t type, const ceph::buffer::list& hint) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_COLL_HINT;
    // 集合编号限定提示作用域，类型决定缓冲内字段含义。
    _op->cid = _get_coll_id(cid);
    _op->hint = type;
    // 外层编码带长度，即使后端忽略提示也能完整跳过。
    encode(hint, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 请求移除空集合，调用方应先处理其中的对象。
  /// remove the collection, the collection must be empty
  void remove_collection(const coll_t& cid) {
    Op* _op = _get_next_op();
    _op->op = OP_RMCOLL;
    // 后端通过编号反查集合身份，不从载荷读取对象列表。
    _op->cid = _get_coll_id(cid);
    data.ops = data.ops + 1;
  }
  // 保留旧式两步移动接口，BlueStore 已不接受这种操作组合。
  void collection_move(const coll_t& cid, const coll_t &oldcid, const ghobject_t& oid)
    __attribute__ ((deprecated)) {
	// NOTE: we encode this as a fixed combo of ADD + REMOVE.  they
	// always appear together, so this is effectively a single MOVE.
	// 第一步将原对象加入目标集合，记录同时引用两端集合。
	Op* _op = _get_next_op();
	_op->op = OP_COLL_ADD;
	// 参数中的旧集合是源，首个参数才是目标。
	_op->cid = _get_coll_id(oldcid);
	_op->oid = _get_object_id(oid);
	_op->dest_cid = _get_coll_id(cid);
	data.ops = data.ops + 1;

	// 第二步紧接着从旧集合移除相同对象。
	_op = _get_next_op();
	_op->op = OP_COLL_REMOVE;
	_op->cid = _get_coll_id(oldcid);
	_op->oid = _get_object_id(oid);
	// 两步各占一条记录，计数必须覆盖第二步。
	data.ops = data.ops + 1;
    }
  // 将两端身份放进同一条改名记录，BlueStore 要求两端集合编号相同。
  void collection_move_rename(const coll_t& oldcid, const ghobject_t& oldoid,
				const coll_t &cid, const ghobject_t& oid) {
    Op* _op = _get_next_op();
    _op->op = OP_COLL_MOVE_RENAME;
    // 源集合和旧对象用于定位待改名对象。
    _op->cid = _get_coll_id(oldcid);
    _op->oid = _get_object_id(oldoid);
    // 目标集合与新对象各自取号，避免把新对象当成源。
    _op->dest_cid = _get_coll_id(cid);
    _op->dest_oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 尝试在同一集合内改名，BlueStore 允许源对象已经不存在。
  void try_rename(const coll_t &cid, const ghobject_t& oldoid,
                  const ghobject_t& oid) {
    Op* _op = _get_next_op();
    _op->op = OP_TRY_RENAME;
    // 此处只写源集合，目标集合槽保持为零，BlueStore 找到源对象后会断言两者相等。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oldoid);
    // 新对象号决定改名后的身份，无需传入对象内容。
    _op->dest_oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }

  // 清除指定对象的整个 OMAP，包括头部和各键值项。
  /// Remove omap from oid
  void omap_clear(
    const coll_t &cid,           ///< [in] Collection containing oid
    const ghobject_t &oid  ///< [in] Object from which to remove omap
    ) {
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_CLEAR;
    // 只需定位对象，后端根据对象元数据确定应清理的键空间。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    data.ops = data.ops + 1;
  }
  // 批量设置对象的 OMAP 键值，未列出的键不受影响。
  /// Set keys on oid omap.  Replaces duplicate keys.
  void omap_setkeys(
    const coll_t& cid,                           ///< [in] Collection containing oid
    const ghobject_t &oid,                ///< [in] Object to update
    const std::map<std::string, ceph::buffer::list> &attrset ///< [in] Replacement keys and values
    ) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_SETKEYS;
    // 这组键值共享同一个对象的 OMAP 前缀。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 写入条目计数和每对键值，供迭代器按编码边界截取。
    encode(attrset, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 接收已编码的键值表，调用方须提供计数及各键值的长度字段。
  /// Set keys on an oid omap (ceph::buffer::list variant).
  void omap_setkeys(
    const coll_t &cid,                           ///< [in] Collection containing oid
    const ghobject_t &oid,                ///< [in] Object to update
    const ceph::buffer::list &attrset_bl          ///< [in] Replacement keys and values
    ) {
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_SETKEYS;
    // 与容器重载使用相同的目标和操作码，后端无需区分来源。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 原样追加，额外套一层缓冲长度会被误读为键值对数。
    data_misaligned_bl.append(attrset_bl);
    data.ops = data.ops + 1;
  }

  // 批量移除指定的 OMAP 键，BlueStore 要求对象已存在，但不逐个查询键是否存在。
  /// Remove keys from oid omap
  void omap_rmkeys(
    const coll_t &cid,             ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object from which to remove the omap
    const std::set<std::string> &keys ///< [in] Keys to clear
    ) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_RMKEYS;
    // 用集合及对象下标确定删除范围所属的键空间。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 集合编码先写键数，再写各键的长度与内容。
    encode(keys, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 用单元素集合的编码删除一个键，无需构造临时集合。
  /// Remove key from oid omap
  void omap_rmkey(
    const coll_t &cid,             ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object from which to remove the omap
    const std::string& key ///< [in] Keys to clear
    ) {
    Op* _op = _get_next_op();
    // 复用批量删除编号，后端仍按键集合读取。
    _op->op = OP_OMAP_RMKEYS;
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    using ceph::encode;
    // 四字节常量一代表键的个数，后面的字符串自带字节长度。
    encode((uint32_t)1, data_misaligned_bl);
    encode(key, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 直接接收包含计数的已编码键集合。
  /// Remove keys from oid omap
  void omap_rmkeys(
    const coll_t &cid,             ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object from which to remove the omap
    const ceph::buffer::list &keys_bl ///< [in] Keys to clear
    ) {
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_RMKEYS;
    // 固定记录负责定位对象，键集合不重复携带对象身份。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 不加缓冲长度头，确保后端首先读到键数。
    data_misaligned_bl.append(keys_bl);
    data.ops = data.ops + 1;
  }

  // 按左闭右开区间删除键，右端键即使存在也保留。
  /// Remove key range from oid omap
  void omap_rmkeyrange(
    const coll_t &cid,             ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object from which to remove the omap keys
    const std::string& first,    ///< [in] first key in range
    const std::string& last      ///< [in] first key past range, range is [first,last)
    ) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_RMKEYRANGE;
    // 对象编号将区间限定在本对象的 OMAP 内。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 先编码起点再编码终点，后端连续读取两个字符串。
    encode(first, data_misaligned_bl);
    encode(last, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 接收已依次编码起点和终点的区间参数。
  /// Remove key range from oid omap
  void omap_rmkeyrange(
    const coll_t cid,       ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object from which to remove the omap keys
    const bufferlist &keys_bl ///< [in] range of keys to clear
    ) {
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_RMKEYRANGE;
    // 沿用范围删除操作的集合及对象定位方式。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 直接接入两个字符串的编码，不添加集合计数或外层长度。
    data_misaligned_bl.append(keys_bl);
    data.ops = data.ops + 1;
  }

  // 替换对象的 OMAP 头部，独立于普通键值项。
  /// Set omap header
  void omap_setheader(
    const coll_t &cid,             ///< [in] Collection containing oid
    const ghobject_t &oid,  ///< [in] Object
    const ceph::buffer::list &hdr_bl    ///< [in] Header value
    ) {
    using ceph::encode;
    Op* _op = _get_next_op();
    _op->op = OP_OMAP_SETHEADER;
    // 通过集合和对象编号定位头部所属的键空间。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 头部是单个缓冲值，需要长度头，即使采用分流格式也不拆页。
    encode(hdr_bl, data_misaligned_bl);
    data.ops = data.ops + 1;
  }

  // 将匹配哈希条件的对象划到已创建的目标集合。
  /// Split collection based on given prefixes, objects matching the specified bits/rem are
  /// moved to the new collection
  void split_collection(
    const coll_t &cid,
    uint32_t bits,
    uint32_t rem,
    const coll_t &destination) {
    Op* _op = _get_next_op();
    // 使用不隐含创建目标的第二版拆分操作。
    _op->op = OP_SPLIT_COLLECTION2;
    // 两端分别登记集合编号，后端由编号取得对应的集合引用。
    _op->cid = _get_coll_id(cid);
    _op->dest_cid = _get_coll_id(destination);
    // BlueStore 等待同一序列的前序事务结束，再用目标集合的位数和 PG 编号筛选缓存对象。
    _op->split_bits = bits;
    _op->split_rem = rem;
    data.ops = data.ops + 1;
  }

  // 将源集合并入目标集合并传递合并后的位数。
  /// Merge collection into another.
  void merge_collection(
    coll_t cid,
    coll_t destination,
    uint32_t bits) {
    Op* _op = _get_next_op();
    _op->op = OP_MERGE_COLLECTION;
    // 两个集合编号的顺序决定哪个集合被并入另一个。
    _op->cid = _get_coll_id(cid);
    _op->dest_cid = _get_coll_id(destination);
    // 合并只需新位数，不使用拆分余数字段。
    _op->split_bits = bits;
    data.ops = data.ops + 1;
  }

  // 单独记录集合划分位数的变化，使用前需确认后端支持。
  void collection_set_bits(
    const coll_t &cid,
    int bits) {
    Op* _op = _get_next_op();
    _op->op = OP_COLL_SET_BITS;
    // 只指定一个集合及新位数，不表达对象迁移方向。
    _op->cid = _get_coll_id(cid);
    _op->split_bits = bits;
    data.ops = data.ops + 1;
  }

  // 为对象记录空间分配建议，大小为零时表示没有相应建议。
  /// Set allocation hint for an object
  /// make 0 values(expected_object_size, expected_write_size) noops for all implementations
  void set_alloc_hint(
    const coll_t &cid,
    const ghobject_t &oid,
    uint64_t expected_object_size,
    uint64_t expected_write_size,
    uint32_t flags
  ) {
    Op* _op = _get_next_op();
    _op->op = OP_SETALLOCHINT;
    // 提示仅针对给定对象，区别于事务级访问建议。
    _op->cid = _get_coll_id(cid);
    _op->oid = _get_object_id(oid);
    // 对象总大小和单次写入大小分别以字节表示。
    _op->expected_object_size = expected_object_size;
    _op->expected_write_size = expected_write_size;
    // 分配标志使用本条记录的提示字段，不合并到事务访问建议。
    _op->hint = flags;
    data.ops = data.ops + 1;
  }

  // 单缓冲入口默认选择版本九，不能用于已经按整页分流的事务。
  void encode(ceph::buffer::list& bl) const
  {
    // 两个输出引用同一缓冲，默认特性下所有内容都写入主缓冲。
    encode(bl, bl);
  }

  // 按接收方特性选择外层版本，保留事务构造时确定的内部数据布局。
  void encode(ceph::buffer::list &p_bl,
	      ceph::buffer::list &d_bl,
	      uint64_t features=0) const
  {
    //see also get_encoded_bytes which mirrors both layouts

    //layout version 9:
    // buffer = data_misaligned_bl + op_bl + coll_index + object_index + data
    //layout version 10 (for inter-OSD messages):
    // payload = op_bl + coll_index + object_index + data
    // data = data_aligned_bl + data_misaligned_bl

    // 接收方支持相应特性时选择版本十，即使内部仍是旧布局。
    uint8_t ver = HAVE_FEATURE(features, SERVER_TENTACLE) ? 10 : 9;
    // 已按整页拆开的写数据无法直接放回版本九的单一参数流。
    if (is_format_aligned()) {
      //cannot encode a new format transaction in the old format
      // 不满足传输条件时触发断言，此处没有降级重编码路径。
      ceph_assert(ver >= 10);
    }
    // 版本与最低兼容版本相同，结构长度由主缓冲结束位置回填。
    ENCODE_START(ver, ver, p_bl);
    // 版本九先内联带长度的参数流，随后是两版共有的记录和索引。
    if (ver < 10) {
      encode(data_misaligned_bl, p_bl);
    }
    // 定长记录先整体编码，两个索引表随后提供编号到身份的恢复依据。
    encode(op_bl, p_bl);
    encode(coll_index, p_bl);
    encode(object_index, p_bl);
    // 追加操作计数、保留位及访问建议，本地回调不随消息发送。
    data.encode(p_bl);

    // 版本十把描述信息留在主缓冲，将实际载荷送往独立数据流。
    if (ver >= 10) {
      // 保存真实特性以便接收方区分普通写编码和无头拆页编码。
      encode(data_features, p_bl);
      // 主缓冲记录整页字节数，数据流先放整页，不在页前插入长度头。
      encode(data_aligned_bl.length(), p_bl);
      encode_nohead(data_aligned_bl, d_bl);
      // 再记录普通流长度并追加剩余字节，接收方须按同样顺序切分。
      encode(data_misaligned_bl.length(), p_bl);
      encode_nohead(data_misaligned_bl, d_bl);
    }
    // 回填主缓冲结构长度，独立数据流的长度由前述两个字段描述。
    ENCODE_FINISH(p_bl);
  }

  // 以同一个游标读取单缓冲编码，适合内联载荷的旧版事务。
  void decode(ceph::buffer::list::const_iterator &bl) {
    decode(bl, bl);
  }

  // 从主缓冲恢复操作及索引，需要时再从独立数据流还原两段载荷。
  void decode(ceph::buffer::list::const_iterator &p_bl,
	      ceph::buffer::list::const_iterator &d_bl) {
    // 先校验最低兼容版本与结构边界，再拒绝版本九之前的输入。
    DECODE_START(10, p_bl);
    DECODE_OLDEST(9);

    // 旧版参数位于操作流之前，清零特性以选择带长度头的写入解码。
    if (struct_v < 10) {
      decode(data_misaligned_bl, p_bl);
      data_features = 0;
    }
    // 按发送顺序读出定长记录及两张身份索引，尚未执行任何对象操作。
    decode(op_bl, p_bl);
    decode(coll_index, p_bl);
    decode(object_index, p_bl);
    // 从固定尾部恢复迭代所需的操作数和事务级访问建议。
    data.decode(p_bl);
    // 编号从零连续分配，表大小就是后续新增身份可用的下标。
    coll_id = coll_index.size();
    object_id = object_index.size();

    // 版本十及兼容的后续版本从主缓冲取得两段载荷的描述。
    if (struct_v >= 10) {
      // 以发送方记录的实际特性决定迭代时如何消费写数据。
      decode(data_features, p_bl);
      unsigned length;
      // 主游标读取整页段字节数，数据游标只消费指定字节。
      decode(length, p_bl);
      decode_nohead(length, data_aligned_bl, d_bl);
      // 第二段紧接整页数据，包含零散写片段和其他操作参数。
      decode(length, p_bl);
      decode_nohead(length, data_misaligned_bl, d_bl);
    }

    // 核对主缓冲结构结束位置并越过兼容扩展，数据游标按两次读取独立推进。
    DECODE_FINISH(p_bl);
  }

  /// dump (at most max_ops of) the transaction's operations
  void dump(ceph::Formatter *f,
            uint64_t max_ops = std::numeric_limits<uint64_t>::max());
  static std::list<Transaction> generate_test_instances();
};
WRITE_CLASS_ENCODER(ceph::os::Transaction)
WRITE_CLASS_ENCODER(ceph::os::Transaction::TransactionData)

std::ostream& operator<<(std::ostream& out, const Transaction& tx);

}
