// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/* EC "extent" cache.  This extent cache attempts to improve performance,
 * particularly for small sequential writes, by caching the results of recent
 * reads and writes.
 *
 * The cache has two parts: The main cache which is active while an IO is
 * outstanding to an object and an "LRU" which stashes recent IO according to
 * a least-recently-used scheme.
 *
 * The cache keeps all caches indexed by shard, shard_offset. That is it
 * independently tracks caches for each shard of an EC. It will keep a cache
 * even for shards which are currently offline or missing, since the cache
 * is formed from the result of reads and writes, which are required to always
 * calculate missing shards.
 *
 * The cache allows for a single read to be outstanding per PG at a time. If
 * multiple writes are received while a read is active, the next read will
 * contain all necessary reads, so as to catch up. Early on in development, a
 * more parallel read mechanism was explored but was found to have no benefit.
 *
 * This cache will never re-order IO.
 *
 * The LRU
 *
 * The LRU is a per-OSD-shard (not to be confused with an EC shard). Since the
 * OSD-shard can have multiple threads, the LRU must have a mutex. This should
 * not be required for crimson-based pools, since each osd shard has a single
 * reactor. Some effort has been made to limit the frequency that this mutex is
 * taken.
 *
 * The LRU has a maximum size (defined in the constructor) and will keep its
 * usage below this amount.
 *
 * Cache Lines
 *
 * The LRU tracks extents of recent writes with cache Lines.  These are
 * simple-to-track ranges of offsets across all shards. Each line represents 32K
 * of address space on each shard.
 *
 * A cache line can be owned by:
 * - No-one (i.e. it is not instantiated)
 * - Object - an IO is inflight for this cache line
 * - LRU - A recent IO touched this cache line.
 *
 * This simple ownership model means that the locking required for the LRU does
 * not leak out into the wider extent cache and allows for the entire cache
 * to be built from reference-counters.
 *
 * Client API
 *
 * The client has a number of required interactions:
 * 1. prepare(...). This creates a cache op. All cache ops required for a single
 *                  parent op must be prepared before any are executed.
 * 2. execute(...). Execute an IO. This gives the cache permission to perform
 *                  the IO. This function can (and frequently does) call back
 *                  re-entrantly, so the caller must be aware that this can
 *                  happen.
 *
 * The client must provide a mechanism for the extent cache to read. It does
 * this by extending the ECExtentCache::BackendRead class.
 *
 * Once a read is complete, the client must call cache.read_done(). The client
 * must not call read_done() from inside backend_read(): the read must complete
 * later. The cache issues reads while it iterates its op lists (for example in
 * Object::invalidate()), and read_done() can complete and remove those ops.
 *
 * When the cache is ready, it will call back the lambda passed to execute.
 * The client is expected to populate the write data, including any parity
 * data, by calling the cache.write_done() method.
 *
 * Finally, there is an on_change() and on_change2() methods. The first of these
 * instructs the extent cache to discard any ops it has queued.  The second
 * simply asserts that the cache is now idle, this is to ensure that the calling
 * code has performed the required clean up to clear the extent cache.
 */

#pragma once

#include "ECUtil.h"
#include "include/Context.h"

// 优化路径按分片字节范围缓存读改写数据，活跃行与共享淘汰队列分开管理。
class ECExtentCache {
  // 预留的地址类型声明，实际空闲行以对象和偏移为键。
  class Address;
  // 一行覆盖所有分片上相同的偏移窗口。
  class Line;
  // 同一对象的在途操作共享读计划和活跃行索引。
  class Object;
  // 操作通过强引用把缓存行保留到自身释放。
  typedef std::shared_ptr<Line> LineRef;
  // 迭代位置属于操作持有的缓存行列表。
  typedef std::list<LineRef>::iterator LineIter;

 public:
  // 同一工作分片上的多个组可共享空闲行缓存。
  class LRU;
  // 每个父写按对象拆出缓存操作。
  class Op;
  // 父写与缓存队列分别持有引用，最后释放时才解除固定。
  typedef std::shared_ptr<Op> OpRef;

  // 后端负责异步补齐缓存无法供应的分片区间。
  struct BackendReadListener {
    // 必须在返回后再报告读完成，避免在遍历待办队列时重入删除操作。
    virtual void backend_read(hobject_t oid,
                              ECUtil::shard_extent_set_t const &request,
                              uint64_t object_size) = 0;
    // 允许由具体读监听器释放自身资源。
    virtual ~BackendReadListener() = default;
  };

  // 以条目数和实际数据字节的增减量维护内存池统计。
  static void update_mempool(int items, int64_t bytes) {
    mempool::get_pool(mempool::pool_index_t(mempool::mempool_ec_extent_cache)).
        adjust_count(items, bytes);
  }

  // 只管理无活跃引用的数据，按最近归还顺序淘汰。
  class LRU {
   public:
    // 同一对象同一行的所有分片数据共用一个键。
    struct Key {
      // 分片内按行对齐的起始字节偏移。
      uint64_t offset;
      // 完整对象标识避免跨对象复用相同偏移的数据。
      hobject_t oid;
      // 对象和行起点均相同才是同一缓存项。
      bool operator==(const Key&) const = default;
    };

    // 将行起点与对象哈希混合用于空闲行查找。
    struct KeyHash {
      // 哈希冲突仍由完整键比较区分。
      std::size_t operator()(const Key &obj) const {
        std::size_t seed = 0x625610ED;
        seed ^= (seed << 6) + (seed >> 2) + 0x1E665363 + static_cast<
          std::size_t>(obj.offset);
        seed ^= (seed << 6) + (seed >> 2) + 0x51343C80 + obj.oid.get_hash();
        return seed;
      }
    };

   private:
    friend class Object;
    friend class ECExtentCache;
    // 按键同时定位淘汰链位置和可重新接管的分片数据。
    std::unordered_map<Key, std::pair<
                         std::list<Key>::iterator, std::shared_ptr<
                           ECUtil::shard_extent_map_t>>, KeyHash> map;
    // 链首最早归还，链尾最近归还。
    std::list<Key> lru;
    // 空闲数据字节上限为零时归还即淘汰。
    uint64_t max_size = 0;
    // 仅统计当前仍在淘汰链中的实际数据字节。
    uint64_t size = 0;
    // 同一工作分片的线程共享此锁，保护索引、链表和容量的一致更新。
    ceph::mutex mutex = ceph::make_mutex("ECExtentCache::LRU");

    // 调用者持锁时从链首淘汰至预算以内。
    void free_maybe();
    // 区间清理末期丢弃共享缓存的全部空闲行。
    void discard();
    // 最后一个操作解除固定时归还非空行。
    void add(const Line &line);
    // 声明按完整缓存键移除单行的入口。
    void erase(const Key &k);
    // 持锁移除链节点，转回活跃状态时保留内存池计数。
    std::list<Key>::iterator erase(const std::list<Key>::iterator &it,
                                   bool update_mempool);
    // 命中会从空闲索引摘除数据并把引用交给活跃行。
    std::shared_ptr<ECUtil::shard_extent_map_t> find(
        const hobject_t &oid, uint64_t offset);
    // 对象失效时连同未被固定的行一起清除。
    void remove_object(const hobject_t &oid);

   public:
    // 由外层传入空闲数据的字节预算。
    explicit LRU(uint64_t max_size) : map(), max_size(max_size) {}
  };

  // 单对象缓存操作从准备一直存活到父写和缓存队列都释放引用。
  class Op {
    friend class Object;
    friend class ECExtentCache;

    // 对象以活跃操作计数保证此引用有效。
    Object &object;
    // 可选的旧值需求按分片保存，缺省时无需提取旧值。
    std::optional<ECUtil::shard_extent_set_t> const reads;
    // 将由本次写提供的分片区间，后继请求可据此避免重复读取。
    ECUtil::shard_extent_set_t const writes;
    // 就绪时从活跃行截取的旧值，供父写生成事务。
    ECUtil::shard_extent_map_t result;
    // 在调用就绪回调前标记本次已交付。
    bool complete = false;
    // 为真时到达队首须清空旧缓存并重算依赖。
    bool invalidates_cache = false;
    // 已执行过失效的操作在写分派后负责解除后继读阻塞。
    bool did_invalidate_cache = false;
    // 操作级预留标志，实际后端读互斥由对象级状态控制。
    bool reading = false;
    // 本操作无需另发读或其所属读批次已经返回。
    bool read_done = false;
    // 本次写计划生效后的逻辑对象字节数。
    uint64_t projected_size = 0;
    // 独占一次性就绪通知，取消时只销毁不调用。
    GenContextURef<OpRef&> cache_ready_cb;
    // 强引用覆盖读写及扩展空洞所需的全部缓存行。
    std::list<LineRef> lines;

    // List of callbacks to be executed on write completion (not commit)
    // 写分派并回填后按登记顺序执行的回调。
    std::list<std::function<void(void)>> on_write;

    // 跨分片合并读写偏移并按行边界向外对齐。
    const extent_set get_pin_eset(uint64_t alignment) const;

   public:
    // 保存父写提供的计划并增加对象和组的活跃计数。
    explicit Op(
        GenContextURef<OpRef&> &&cache_ready_cb,
        Object &object,
        std::optional<ECUtil::shard_extent_set_t> const &to_read,
        ECUtil::shard_extent_set_t const &write,
        uint64_t projected_size,
        bool invalidates_cache);

    // 最后引用消失时释放行，必要时移除对象。
    ~Op();
    // 取消时销毁捕获父写的回调，打破双方引用关系。
    void cancel() { delete cache_ready_cb.release(); }
    // 返回计划将覆盖的各分片范围。
    const  ECUtil::shard_extent_set_t &get_writes() const { return writes; }
    // 借用当前活跃对象状态。
    const Object &get_object() const { return object; }
    // 父写据此把就绪结果归入正确对象。
    const hobject_t &get_hoid() const { return object.oid; }
    // 读取就绪时提取的分片数据，生命周期受操作引用约束。
    const ECUtil::shard_extent_map_t &get_result() { return result; }

    // 将需要等待此次写分派的函数附在操作上。
    void add_on_write(std::function<void(void)> &&cb) {
      on_write.emplace_back(std::move(cb));
    }

    // 仅在队首旧值已就绪时提取结果并同步通知父操作。
    bool complete_if_reads_cached(OpRef &op_ref) {
      // 批次尚未返回时保留回调供下次推进。
      if (!read_done) {
        return false;
      }
      // 到队首才取数据，使前序写有机会先发布覆盖值。
      result = object.get_cache(reads);
      // 先标记再回调，父操作可能在回调内分派写。
      complete = true;
      // 交出一次性回调，最后一个对象就绪可触发事务生成。
      cache_ready_cb.release()->complete(op_ref);
      return true;
    }

    // 分片写已分派时发布新值并唤醒有序回调。
    void write_done(ECUtil::shard_extent_map_t const &update) const {
      // 先更新对象大小和失效等待状态，再允许回调访问新状态。
      object.write_done(update, projected_size, did_invalidate_cache);
      // 逐个通知等待分派的调用者，无需等待持久化确认。
      for (auto &cb: on_write) {
        cb();
      }
    }
  };

// 单行在每个分片上至少覆盖 32 KiB。
#define MIN_LINE_SIZE (32UL*1024UL)

private:
  // 汇总一个对象跨操作的缺口、读批次和失效重放状态。
  class Object {
    friend class Op;
    friend class LRU;
    friend class Line;
    friend class ECExtentCache;

    // 所属组提供布局、后端读接口和共享空闲行缓存。
    ECExtentCache &pg;
    // 已合并但尚未送往后端的各分片范围。
    ECUtil::shard_extent_set_t requesting;
    // 已有数据、已安排读取、计划写入或扩展补零的范围均无需重复读。
    ECUtil::shard_extent_set_t do_not_read;
    // 当前在途批次返回时需要标记就绪的操作引用。
    std::list<OpRef> reading_ops;
    // 等待下一批后端读的操作，可因多个分片缺口重复登记。
    std::list<OpRef> requesting_ops;
    // Map of the byte-offset of the start of the line to the line.
    // 以行首偏移弱引用活跃行，避免对象索引阻止最后一次释放。
    std::map<uint64_t, std::weak_ptr<Line>> lines;
    // 仍存活的本对象缓存操作数，包含尚未执行者。
    int active_ios = 0;
    // 已发布写对应的对象字节数，发起后端读时使用。
    uint64_t current_size = 0;
    // 已接收计划的预期逻辑大小，可领先于已发布大小。
    uint64_t projected_size = 0;
    // 每行在单个分片上的跨度，单位为字节。
    uint64_t line_size = 0;
    // 后端读是否在途按对象判断，全组另由等待队列约束交付顺序。
    bool reading = false;
    // 排队操作中已有失效请求，暂缓生成将被丢弃的读计划。
    bool cache_invalidate_expected = false;
    // 失效操作已重放，后续读须等其写分派后再发。
    bool invalidate_write_pending = false;

    // 固定本操作涉及的行并合并未覆盖的旧值需求。
    void request(OpRef &op);
    // 仅在没有在途读和失效写阻塞时派发下一批。
    void send_reads();
    // 解除本次操作的所有强引用并检查对象能否回收。
    void unpin(Op &op) const;
    // 行索引和活跃操作均为空才可销毁对象状态。
    void delete_maybe() const;
    // 行析构时清除该偏移窗口的免读记录和弱引用。
    void erase_line(uint64_t offset);
    // 等旧读结束后清空本对象数据并按队列顺序重新规划。
    void invalidate(const OpRef &invalidating_op);

   public:
    // 同一标识用于组内查找和共享空闲行定位。
    hobject_t oid;

    // 首次准备时以原始对象大小初始化当前和预计大小。
    Object(ECExtentCache &pg, hobject_t const &oid, uint64_t size) :
      pg(pg),
      requesting(pg.sinfo.get_k_plus_m()),
      do_not_read(pg.sinfo.get_k_plus_m()),
      current_size(size),
      projected_size(size),
      oid(oid) {
      // 取 32 KiB 与分片块大小中的较大值作为行跨度。
      line_size = std::max<uint64_t>(MIN_LINE_SIZE, pg.sinfo.get_chunk_size());
    }

    // 将已读或新写数据分割到事先固定的行。
    void insert(ECUtil::shard_extent_map_t const &buffers) const;
    // 发布写结果并按需放行失效后等待的读取。
    void write_done(ECUtil::shard_extent_map_t const &buffers, uint64_t new_size,
                    bool did_invalidate);
    // 完成本对象当前读批次并填充返回的分片数据。
    void read_done(ECUtil::shard_extent_map_t const &result);
    // 为后续计划提供包含在途写的预期大小。
    [[nodiscard]] uint64_t get_projected_size() const { return projected_size; }
    // 只返回指定分片与范围中实际存在的数据。
    ECUtil::shard_extent_map_t get_cache(
        std::optional<ECUtil::shard_extent_set_t> const &set) const;
    // 将分片内字节位置向下对齐到行首。
    uint64_t line_align(uint64_t line) const;
  };


  // 操作共享活跃行，最后一次释放时把数据交还空闲缓存。
  class Line {
   public:
    // 所有分片共用的行首字节位置。
    uint64_t offset;
    // 本行实际占用的数据字节，可能与行跨度不同。
    uint64_t size;
    // 各分片的稀疏数据在活跃行和空闲缓存之间转移。
    std::shared_ptr<ECUtil::shard_extent_map_t> cache;
    // 析构时通过所属对象撤销弱索引。
    Object &object;

    // 首次固定此窗口时尝试接管最近归还的数据。
    Line(Object &object,
         uint64_t offset) :
      offset(offset),
      object(object) {
      // 命中时同步摘除空闲记录，避免同一行同时接受淘汰和更新。
      std::shared_ptr<ECUtil::shard_extent_map_t> c = object.pg.lru.find(
        object.oid, offset);

      // 未命中则按当前布局建立空的分片映射。
      if (c == nullptr) {
        cache = std::make_shared<ECUtil::shard_extent_map_t>(&object.pg.sinfo);
        size = 0;
        /* We are creating an empty cache line */
        // 新行先计一个条目，数据字节待填入时再计。
        update_mempool(1, 0);
      } else {
        // 复用原有内存池记账，只恢复活跃行的大小。
        cache = c;
        size = c->size();
      }
    }

    // 最后一个强引用释放时结束活跃期。
    ~Line() {
      // 先归还数据或注销空行的内存统计。
      object.pg.lru.add(*this);
      // 再撤销对象内对此窗口的免读承诺。
      object.erase_line(offset);
    }

    // 行身份只由偏移和对象决定，与当前内容无关。
    friend bool operator==(const Line &lhs, const Line &rhs) {
      return lhs.offset == rhs.offset
          && lhs.object.oid == rhs.object.oid;
    }

    // 任一定位字段不同都表示不同的行。
    friend bool operator!=(const Line &lhs, const Line &rhs) {
      return !(lhs == rhs);
    }
  };

  // 组内按对象保存仍有缓存操作的状态。
  std::map<hobject_t, Object> objects;
  // 由读改写流水线实现缺口读取。
  BackendReadListener &backend_read;
  // 外部工作分片持有共享淘汰缓存。
  LRU &lru;
  // 分片数量、块大小和对象映射均使用同一布局。
  const ECUtil::stripe_info_t &sinfo;
  // 全组按操作提交顺序交付就绪结果。
  std::list<OpRef> waiting_ops;
  // 从队首持续推进到首次受阻为止。
  void cache_maybe_ready();
  // 全组存活的缓存操作数，进入就绪回调后仍可能非零。
  uint32_t active_ios = 0;
  // 保留所属运行环境的上下文。
  CephContext *cct;

  // 建立对象和操作引用，暂不触发读或就绪通知。
  OpRef prepare(GenContextURef<OpRef&> &&ctx,
                hobject_t const &oid,
                std::optional<ECUtil::shard_extent_set_t> const &to_read,
                ECUtil::shard_extent_set_t const &write,
                uint64_t orig_size,
                uint64_t projected_size,
                bool invalidates_cache);

 public:
  // 以取消队列和验证释放两个阶段结束缓存生命周期。
  ~ECExtentCache() {
    // This should really only be needed in failed tests, as the PG should
    // clear up any IO before it gets destructed. However, here we make sure
    // to clean up any outstanding IO.
    on_change();
    on_change2();
  }

  // 借用后端、空闲缓存和布局，它们需覆盖本缓存的使用期。
  explicit ECExtentCache(BackendReadListener &backend_read,
                         LRU &lru, const ECUtil::stripe_info_t &sinfo,
                         CephContext *cct
    ) :
    backend_read(backend_read),
    lru(lru),
    sinfo(sinfo),
    cct(cct) {}

  // Insert some data into the cache.
  // 后端异步返回时按对象完成当前读批次。
  void read_done(hobject_t const &oid, ECUtil::shard_extent_map_t const &update);
  // 上层分派写后报告实际数据，无数据时也要通知。
  void write_done(OpRef const &op, ECUtil::shard_extent_map_t const &update);
  // 先取消排队回调并解除缓存自身持有的引用。
  void on_change();
  // 外部引用清理后丢弃共享空闲行并核对活跃数归零。
  void on_change2() const;
  // 探测是否已有该对象的在途状态。
  [[nodiscard]] bool contains_object(hobject_t const &oid) const;
  // 只对已登记对象查询预计大小。
  [[nodiscard]] uint64_t get_projected_size(hobject_t const &oid) const;

  // 将调用方函数包装为一次性上下文，整个父写应先准备完再执行。
  template <typename CacheReadyCb>
  OpRef prepare(hobject_t const &oid,
                std::optional<ECUtil::shard_extent_set_t> const &to_read,
                ECUtil::shard_extent_set_t const &write,
                uint64_t orig_size,
                uint64_t projected_size,
                bool invalidates_cache,
                CacheReadyCb &&ready_cb) {
    // 捕获的父写引用由完成或取消路径释放。
    GenContextURef<OpRef&> ctx =
        make_gen_lambda_context<OpRef&, CacheReadyCb>(
          std::forward<CacheReadyCb>(ready_cb));

    // 将原始大小和本次预计大小分别交给对象与操作。
    return prepare(std::move(ctx), oid, to_read, write, orig_size,
                   projected_size, invalidates_cache);
  }

  // 批量启动后可能在返回前调用就绪函数。
  void execute(std::list<OpRef> &op_list);
  // 只有全部操作引用已释放才算空闲。
  [[nodiscard]] bool idle() const;

  // 把顺序回调挂到最后一个等待就绪的操作。
  void add_on_write(std::function<void(void)> &&cb) const {
    // 没有排队操作时直接执行，不以提交确认作为条件。
    if (waiting_ops.empty()) {
      cb();
    } else {
      // 队尾写分派时再执行，避免越过尚未就绪的写。
      waiting_ops.back()->add_on_write(std::move(cb));
    }
  }
}; // ECExtentCaches
