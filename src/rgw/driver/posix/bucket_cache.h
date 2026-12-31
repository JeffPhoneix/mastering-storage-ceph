// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <iostream>
#include <lmdb.h>
#include <memory>
#include <tuple>
#include <vector>
#include <string>
#include <string_view>
#include <mutex>
#include <shared_mutex>
#include <condition_variable>
#include <filesystem>
#include <boost/intrusive/avl_set.hpp>
#include "include/function2.hpp"
#include "common/cohort_lru.h"
#include "include/scope_guard.h"
#include "lmdb-safe.hh"
#include "zpp_bits.h"
#include "notify.h"
#include <stdint.h>
#include <time.h> // struct timespec
#include <xxhash.h>

#include "rgw_common.h"
#include "rgw_sal.h"

#include "fmt/format.h"

#define dout_subsys ceph_subsys_rgw
namespace file::listing {

namespace bi = boost::intrusive;
namespace sf = std::filesystem; 

// 安全链接模式允许析构时检查节点是否已从名字树摘下。
typedef bi::link_mode<bi::safe_link> link_mode; /* XXX normal */
// 每个桶条目内嵌一个节点，树本身不拥有条目。
typedef bi::avl_set_member_hook<link_mode> member_hook_t;

// 驱动负责按事件补查对象，桶负责首次枚举目录。
template <typename D, typename B>
struct BucketCache;

// 同一个桶条目同时参加按名查找和按引用状态回收。
template <typename D, typename B>
struct BucketCacheEntry : public cohort::lru::Object
{
  // 回收时在作用域内独占桶状态。
  using lock_guard = std::lock_guard<std::mutex>;
  // 可移交的锁允许查找方把已加锁的条目交给调用方。
  using unique_lock = std::unique_lock<std::mutex>;

  // 新条目尚未扫描目录，也未进入回收流程。
  static constexpr uint32_t FLAG_NONE     = 0x0000;
  // 此位使后续列举跳过全量扫描，不能据此断定扫描成功。
  static constexpr uint32_t FLAG_FILLED   = 0x0001;
  // 回收方置位后，命中旧节点的查找必须重试。
  static constexpr uint32_t FLAG_DELETED  = 0x0002;
  
  // 固定种子使同名桶每次选择相同分区。
  static constexpr uint64_t seed = 8675309;

  // 借用所属缓存以撤销监听并摘除名字索引。
  BucketCache<D, B>* bc;
  // 保存桶名副本，同时用作环境内的数据库名。
  std::string name;
  // 持有分区环境直到条目销毁，供事务和关闭句柄使用。
  std::shared_ptr<LMDBSafe::MDBEnv> env;
  // 该句柄只定位本桶的列表记录。
  LMDBSafe::MDBDbi dbi;
  // 缓存桶名散列值，供树分区和数据库分区分别取模。
  uint64_t hk;
  // 名字树通过这个成员直接链接条目。
  member_hook_t name_hook;

  // XXX clean this up
  // 桶锁串行化首次填充、失效标记和回收检查，遍历快照时不持有。
  std::mutex mtx; // XXX Adam's preferred shared mtx?
  // 当前路径没有等待或唤醒此条件变量。
  std::condition_variable cv;
  // 填充和删除状态共用位图，更新时保留另一位。
  uint32_t flags;

public:
  // 先确定条目身份，打开命名库后才能使用数据库成员。
  BucketCacheEntry(BucketCache<D, B>* bc, const std::string& name, uint64_t hk)
    : bc(bc), name(name), env{nullptr}, hk(hk), flags(FLAG_NONE) {}

  // 在条目发布给查找者之前装入成对的环境与句柄。
  void set_env(std::shared_ptr<LMDBSafe::MDBEnv>& _env, LMDBSafe::MDBDbi& _dbi) {
    // 复制共享引用，避免条目只持有环境裸指针。
    env = _env;
    // 句柄只在上面选定的环境中解释。
    dbi = _dbi;
  }

  // 兼顾原址复用和整表排空两种析构入口。
  virtual ~BucketCacheEntry()
  {
    /* XXX depends on safe_link -- but I think on balance, built-in safe_link
     * is preferable to a custom mechanism with likely the same cost */
    // 排空时节点已经摘除，重复移除会使用无效的树位置。
    if (name_hook.is_linked()) {
      // 此处未要求树再加分区锁，按旧散列值清理节点和命中槽。
      bc->cache.remove(hk, this, bucket_avl_cache::FLAG_NONE);
    }
    // 这里无条件关闭句柄，回收路径此前也调用过关闭。
    mdb_dbi_close(*env, dbi); // return db handle
  }

  // 检查的是缓存条目的回收状态，与磁盘上的桶是否存在无关。
  inline bool deleted() const {
    return flags & FLAG_DELETED;
  }

  // 将一次查找的建桶参数传给通用队列的分配和复用接口。
  class Factory : public cohort::lru::ObjectFactory
  {
  public:
    // 新条目沿用发起查找的缓存实例。
    BucketCache<D, B>* bc;
    // 只在本次同步分配期间借用调用方的名字。
    const std::string& name;
    // 查找和构造共用同一个散列结果。
    uint64_t hk;
    // 工厂的初始标志不承接队列返回的复用位。
    uint32_t flags;

    // 必须提供所属缓存和桶名才能生成条目。
    Factory() = delete;
    // 在查树前准备好未命中时所需的构造参数。
    Factory(BucketCache<D, B> *bc, const std::string& name)
      : bc(bc), name(name), flags(FLAG_NONE) {
      // 按桶名实际字节数计算散列，名称比较仍会核实完整字符串。
      hk = XXH64(name.c_str(), name.length(), BucketCacheEntry::seed);
    }

    // 队列已选出可复用的旧条目，保留分配的内存。
    void recycle (cohort::lru::Object* o) override {
      /* re-use an existing object */
      // 经虚析构清理旧桶的名字节点和数据库资源。
      o->~Object(); // call lru::Object virtual dtor
      // placement new!
      // 在原地址重建条目，旧桶的填充位不会继承下来。
      new (o) BucketCacheEntry(bc, name, hk);
    }

    // 没有可回收节点时另行分配，返回给队列建立引用。
    cohort::lru::Object* alloc() override {
      return new BucketCacheEntry(bc, name, hk);
    }
  }; /* Factory */

  // 树内排序和外部查找都采用桶名字典序。
  struct BucketCacheEntryLT
  {
    // for internal ordering
    // 两个驻留节点只比较名字，散列冲突不决定顺序。
    bool operator()(const BucketCacheEntry& lhs, const BucketCacheEntry& rhs) const
      { return (lhs.name < rhs.name); }

    // for external search by name
    // 用查找键作左操作数，无需构造临时条目。
    bool operator()(const std::string& k, const BucketCacheEntry& rhs) const
      { return k < rhs.name; }

    // 反向比较使树能判定两个方向都不小于时的等价关系。
    bool operator()(const BucketCacheEntry& lhs, const std::string& k) const
      { return lhs.name < k; }
  };

  // 快速命中槽还需按全名验证，防止同槽异名被误用。
  struct BucketCacheEntryEQ
  {
    // 比较条目身份时忽略环境、状态和节点地址。
    bool operator()(const BucketCacheEntry& lhs, const BucketCacheEntry& rhs) const
      { return (lhs.name == rhs.name); }

    // 支持外部名字在左侧的相等判断。
    bool operator()(const std::string& k, const BucketCacheEntry& rhs) const
      { return k == rhs.name; }

    // 分区命中槽以驻留节点在左侧核对查找键。
    bool operator()(const BucketCacheEntry& lhs, const std::string& k) const
      { return lhs.name == k; }
  };

  // 队列按通道管理活动引用和空闲条目。
  typedef cohort::lru::LRU<std::mutex> bucket_lru;

  // 指定树操作使用的内嵌节点位置。
  typedef bi::member_hook<BucketCacheEntry, member_hook_t, &BucketCacheEntry::name_hook> name_hook_t;
  // 每棵树保存一个分区内按桶名排序的条目。
  typedef bi::avltree<BucketCacheEntry, bi::compare<BucketCacheEntryLT>, name_hook_t> bucket_avl_t;
  // 分区锁覆盖查找和保留插入位置的过程。
  typedef cohort::lru::TreeX<BucketCacheEntry, bucket_avl_t, BucketCacheEntryLT, BucketCacheEntryEQ, std::string,
			     std::mutex> bucket_avl_cache;

  // 队列已暂时增加引用并放开通道锁，此处清理旧桶资源。
  bool reclaim(const cohort::lru::ObjectFactory* newobj_fac) {
    // 先核对请求复用者能否按相同条目类型原址构造。
    auto factory = dynamic_cast<const BucketCacheEntry<D, B>::Factory*>(newobj_fac);
    // 工厂类型不匹配就拒绝移交这块内存。
    if (factory == nullptr) {
        return false;
    }
    { /* anon block */
      /* in this case, we are being called from a context which holds
       * A partition lock, and this may be still in use */
      // 与查找方在桶锁下检查删除位的步骤互斥。
      auto lock = lock_guard{mtx};
      // 已标记的条目跳过重复清库和撤销监听。
      if (! deleted()) {
	// 先阻止后续查找接受这个旧身份。
	flags |= FLAG_DELETED;
	// 只在首次标记时累计一次回收。
	bc->recycle_count++;

	//std::cout << fmt::format("reclaim {}!", name) << std::endl;
	// 撤销按旧桶名登记的监听，已复制出的事件仍可能回调。
	bc->un->remove_watch(name);

	// XXX depends on safe_link
	// 此时预期旧节点仍在树内，违反前提会终止进程。
	if (! name_hook.is_linked()) {
	  // this should not happen!
	  abort();
	}

	/* discard lmdb data associated with this bucket */
	// 在旧桶所属环境开启写事务，保留其他桶的记录。
	auto txn = env->getRWTransaction();
	// 末参数为零只清记录，调用处没有检查清空结果。
	mdb_drop(*txn, dbi, 0);
	// 提交清空操作后才归还句柄。
	txn->commit();
	/* LMDB applications don't "normally" close database handles,
	 * but doing so (atomically) is supported, and we must as
	 * we continually recycle them */
	// 回收阶段显式关闭旧句柄，随后工厂还会调用条目析构。
	mdb_dbi_close(*env, dbi); // return db handle
      } /* ! deleted */
    }
    // 允许队列摘下旧对象并交给工厂复用。
    return true;
} /* reclaim */

}; /* BucketCacheEntry */

// 桶枚举器同步交付可修改的目录项，回调以整数报告结果。
using fill_cache_cb_t =
  const fu2::unique_function<int(const DoutPrefixProvider* dpp,
    rgw_bucket_dir_entry&) const>;

// 每条记录只在回调期间借用，返回假表示停止交付。
using list_bucket_each_t =
  const fu2::unique_function<bool(const rgw_bucket_dir_entry&) const>;

// 把驱动的目录枚举与通知接到按桶隔离的有序列表缓存。
template <typename D, typename B>
struct BucketCache : public Notifiable
{
  // 固定作用域锁用于无需中途解锁的互斥访问。
  using lock_guard = std::lock_guard<std::mutex>;
  // 接管查找留下的桶锁，允许事务前释放和失效时重取。
  using unique_lock = std::unique_lock<std::mutex>;

  // 借用驱动按新增文件名读取对象属性。
  D* driver;
  // 文件系统桶目录的共同父路径，供通知后端定位。
  std::string bucket_root;
  // 桶数配置用于计算队列水位和分区命中槽数。
  uint32_t max_buckets;
  // 不同通道的回收可并发累计，不表示当前驻留桶数。
  std::atomic<uint64_t> recycle_count;
  // 此缓存级互斥量未参与下方的分区查找和桶级同步。
  std::mutex mtx;

  /* the bucket lru cache keeps track of the buckets whose listings are
   * being cached in lmdb databases and updated from notify */
  // 队列负责引用计数和条目复用，名字树只提供定位。
  typename BucketCacheEntry<D, B>::bucket_lru lru;
  // 分区树按完整桶名查找，未命中时可保留插入位置。
  typename BucketCacheEntry<D, B>::bucket_avl_cache cache;
  // 将桶根目录转换为路径以验证目录类型。
  sf::path rp;

  /* the lmdb handle cache maintains a vector of lmdb environments,
   * each supports 1 rw and unlimited ro transactions;  the materialized
   * listing for each bucket is stored as a database in one of these
   * environments, selected by a hash of the bucket name; a bucket's database
   * is dropped/cleared whenever its entry is reclaimed from cache; the entire
   * complex is cleared on restart to preserve consistency */
  // 每个环境可容纳多个桶的命名库，同一环境的写事务互斥。
  class Lmdbs
  {
    // 保留配置的数据库父目录供查询。
    std::string database_root;
    // 环境个数同时是散列取模的除数，必须非零。
    uint8_t lmdb_count;
    // 按分区编号保存环境的共享所有权。
    std::vector<std::shared_ptr<LMDBSafe::MDBEnv>> envs;
    // 从数据库父路径派生专用缓存子目录。
    sf::path dbp;

  public:
    // 每次构造都重建缓存目录，后续列举再从桶目录恢复内容。
    Lmdbs(std::string& database_root, uint8_t lmdb_count)
      : database_root(database_root), lmdb_count(lmdb_count),
        dbp(database_root) {

      /* create a root for lmdb directory partitions (if it doesn't
       * exist already) */
      // 清理范围限定在专用子目录，桶文件位于另一条路径下。
      sf::path safe_root_path{dbp / fmt::format("rgw_posix_lmdbs")};
      // 父目录须已可用，文件系统异常在此处没有捕获。
      sf::create_directory(safe_root_path);

      /* purge cache completely */
      // 遍历专用目录下所有旧项，不按分区名筛选。
      for (const auto& dir_entry : sf::directory_iterator{safe_root_path}) {
	// 递归删除该项，旧列表不会跨初始化复用。
	sf::remove_all(dir_entry);
      }

      /* repopulate cache basis */
      // 为每个从零开始的分区编号建立独立环境。
      for (int ix = 0; ix < lmdb_count; ++ix) {
	// 目录后缀与环境向量下标对应。
	sf::path env_path{safe_root_path / fmt::format("part_{}", ix)};
	// 先准备目录再让数据库打开其中的文件。
	sf::create_directory(env_path);
	// 不另加环境标志，新文件权限参数只给属主读写。
	auto env = LMDBSafe::getMDBEnv(env_path.string().c_str(), 0 /* flags? */, 0600);
	// 保持创建顺序，供桶名散列直接寻址。
	envs.push_back(env);
      }
    }

    // 返回共享指针的引用，条目绑定时再复制一份。
    inline std::shared_ptr<LMDBSafe::MDBEnv>& get_sp_env(BucketCacheEntry<D, B>* bucket)  {
      // 同一环境里的不同桶由各自的命名库区分。
      return envs[(bucket->hk % lmdb_count)];
    }

    // 仅借用环境对象时沿用相同的取模规则。
    inline LMDBSafe::MDBEnv& get_env(BucketCacheEntry<D, B>* bucket) {
      return *(get_sp_env(bucket));
    }

    // 返回配置的父目录，不附加分区后缀。
    const std::string& get_root() const { return database_root; }
  } lmdbs;

  // 缓存独占通知后端，销毁时先停止回调线程。
  std::unique_ptr<Notify> un;

public:
  // 按驱动配置组装队列、名字树、数据库环境和目录监听。
  BucketCache(D* driver, std::string bucket_root, std::string database_root,
	      uint32_t max_buckets=100, uint8_t max_lanes=3,
	      uint8_t max_partitions=3, uint8_t lmdb_count=3)
    : driver(driver), bucket_root(bucket_root), max_buckets(max_buckets),
      // 每通道水位按整数除法分摊，通道数不能为零。
      lru(max_lanes, max_buckets/max_lanes),
      // 树分区数取通道数，分区配置在此仅作计算槽数的除数。
      cache(max_lanes, max_buckets/max_partitions),
      rp(bucket_root),
      // 成员初始化已开始重建环境，早于构造体内的目录检查。
      lmdbs(database_root, lmdb_count),
      // 通知线程持有本对象作为回调目标，单桶监听稍后才登记。
      un(Notify::factory(this, bucket_root))
    {
      // 桶根不存在或不是目录时直接退出进程。
      if (! (sf::exists(rp) && sf::is_directory(rp))) {
	std::cerr << fmt::format("{} bucket root {} invalid", __func__,
				 bucket_root) << std::endl;
	exit(1);
      }

      sf::path dp{database_root};
      // 数据库父路径检查失败同样退出，不向驱动返回错误码。
      if (! (sf::exists(dp) && sf::is_directory(dp))) {
	std::cerr << fmt::format("{} database root {} invalid", __func__,
				 database_root) << std::endl;
	exit(1);
      }
    }

  // 停止通知并回收名字树持有的哨兵引用。
  ~BucketCache() {
    /* Stop the inotify thread first to prevent it from accessing
     * cache entries while we're draining them. This prevents
     * heap-use-after-free errors. */
    // 等待线程退出后，排空期间不会再有该线程发起的查找。
    un.reset();

    /* Clean up all cached bucket entries to prevent memory leaks.
     * Drain the AVL cache and unref each entry to trigger deletion.
     *
     * Entries should have refcount=1 (sentinel state) after normal use
     * because every public method that calls get_bucket() uses a scope_guard
     * to pair lru.unref() with the get_bucket() ref on all paths (including
     * exceptions). When we call unref here, the refcount goes to 0 and the
     * entry is deleted.
     *
     * The drain() method safely removes all entries
     * from the AVL cache partitions and calls the supplied lambda on each,
     * allowing proper cleanup without accessing private members. */
    // 分区逐一加锁摘除节点，再对摘出的条目执行回调。
    cache.drain([this](BucketCacheEntry<D, B>* entry) {
      // 若只剩哨兵引用，此次释放会触发条目析构。
      lru.unref(entry, cohort::lru::FLAG_NONE);
    }, cache.FLAG_LOCK);
  }

  // 默认只查已有桶，返回时不保留桶锁。
  static constexpr uint32_t FLAG_NONE     = 0x0000;
  // 输入允许缺失时创建，输出表示这次确实新建了条目。
  static constexpr uint32_t FLAG_CREATE   = 0x0001;
  // 要求成功返回时将已锁定的桶互斥量交给调用方。
  static constexpr uint32_t FLAG_LOCK     = 0x0002;

  // 空指针表示未取到条目，第二项记录本次创建状态。
  typedef std::tuple<BucketCacheEntry<D, B>*, uint32_t> GetBucketResult;

  // 成功时交出一次队列引用，调用方须负责释放。
  GetBucketResult get_bucket(const DoutPrefixProvider* dpp, const std::string& name, uint32_t flags)
    {
      /* this fn returns a bucket locked appropriately, having atomically
       * found or inserted the required BucketCacheEntry in_avl*/
      BucketCacheEntry<D, B>* b{nullptr};
      // 工厂先计算分区散列，未命中时才实际构造对象。
      typename BucketCacheEntry<D, B>::Factory fac(this, name);
      // 保存分区锁和树查找得到的候选插入位置。
      typename BucketCacheEntry<D, B>::bucket_avl_cache::Latch lat;
      // 初始引用使新条目同时拥有哨兵和本次调用的引用。
      uint32_t iflags{cohort::lru::FLAG_INITIAL};
      // 仅查找且未命中时原样返回空结果。
      GetBucketResult result{nullptr, 0};

    retry:
      // 持有目标分区锁查名字，防止普通插入在检查与发布之间抢先。
      b = cache.find_latch(fac.hk /* partition selector */,
			   name /* key */, lat /* serializer */, BucketCacheEntry<D, B>::bucket_avl_cache::FLAG_LOCK);
      /* LATCHED */
      // 命中后先锁桶再判断能否继续使用这个身份。
      if (b) {
	b->mtx.lock();
	// 删除位已置或取引用失败时放弃当前指针。
	if (b->deleted() ||
	    ! lru.ref(b, cohort::lru::FLAG_INITIAL)) {
	  // lru ref failed
	  // 重试前先后放开分区锁和桶锁，让回收方推进。
	  lat.lock->unlock();
	  b->mtx.unlock();
	  // 重新按名字定位，旧地址可能已被工厂复用。
	  goto retry;
	}
	// 已取得活动引用，放开分区锁后仍持桶锁。
	lat.lock->unlock();
	/* LOCKED */
      } else {
	/* BucketCacheEntry not in cache */
	// 通知和单项更新都不允许因一次未命中而建立部分列表。
	if (! (flags & BucketCache<D, B>::FLAG_CREATE)) {
          /* the caller does not want to instantiate a new cache
	   * entry (i.e., only wants to notify on an existing one) */
        // 空结果没有桶锁或队列引用需要调用方归还。
        lat.lock->unlock();
        return result;
        }
	/* we need to create it */
	// 由队列尝试复用空闲条目，失败时改用新分配。
	b = static_cast<BucketCacheEntry<D, B>*>(
	  lru.insert(&fac, cohort::lru::Edge::MRU, iflags));
	// 只有拿到对象才能绑定数据库并发布名字。
	if (b) [[likely]] {
	  // 新条目在数据库句柄初始化期间保持桶锁。
	  b->mtx.lock();

	  /* attach bucket to an lmdb partition and prepare it for i/o */
	  // 根据新桶名选择环境，与回收前的分区无必然关系。
	  auto& env = lmdbs.get_sp_env(b);
	  // 必要时创建命名库，异常会越过下方手动解锁语句。
	  auto dbi = env->openDB(b->name, MDB_CREATE);
	  // 在树可查之前绑定环境和句柄。
	  b->set_env(env, dbi);

	  // 未复用时原查询保留的插入位置仍可用。
	  if (! (iflags & cohort::lru::FLAG_RECYCLE)) [[likely]] {
	    /* inserts at cached insert iterator, releasing latch */
	    // 提交树插入并由树释放分区锁。
	    cache.insert_latched(b, lat, BucketCacheEntry<D, B>::bucket_avl_cache::FLAG_UNLOCK);
	  } else {
	    /* recycle step invalidates Latch */
	    // 旧节点被摘除后放弃原插入位置并释放分区锁。
	    lat.lock->unlock(); /* !LATCHED */
	    // 重新按散列插入，传入的标志没有请求内部加锁。
	    cache.insert(fac.hk, b, BucketCacheEntry<D, B>::bucket_avl_cache::FLAG_NONE);
	  }
	  // 回告此次新建的是缓存条目，磁盘桶由驱动管理。
	  get<1>(result) |= BucketCache<D, B>::FLAG_CREATE;
	} else {
	  /* XXX lru allocate failed? seems impossible--that would mean that
	   * fallback to the allocator also failed, and maybe we should abend */
	  // 分配返回空指针时先解锁，再重新查找。
	  lat.lock->unlock();
	  goto retry; /* !LATCHED */
	}
      } /* have BucketCacheEntry */

      // 未要求移交桶锁时只把引用交出去。
      if (! (flags & BucketCache<D, B>::FLAG_LOCK)) {
	b->mtx.unlock();
      }
      // 无论命中还是新建，第一项都是本次持有引用的条目。
      get<0>(result) = b;
      return result;
    } /* get_bucket */

  // 直接拼接名字和实例作为排序键，二者之间没有分隔符。
  static inline std::string concat_key(const rgw_obj_index_key& k) {
    std::string k_str;
    // 按两段的字节总数预留空间。
    k_str.reserve(k.name.size() + k.instance.size());
    // 名字排在前面，实例紧随其后，解码时需从值中取回边界。
    k_str += k.name;
    k_str += k.instance;
    return k_str;
  }

  // 调用方持桶锁，全量枚举共用一个写事务，当前未使用额外标志。
  int fill(const DoutPrefixProvider* dpp, BucketCacheEntry<D, B>* bucket,
	    B* sal_bucket, uint32_t flags, optional_yield y) /* assert: LOCKED */
  {
      // 从扫描开始到提交都占用该环境的写事务。
      auto txn = bucket->env->getRWTransaction();

      /* instruct the bucket provider to enumerate all entries,
       * in any order */
      // 由桶实现遍历文件系统，枚举顺序无需与最终列表一致。
      auto rc = sal_bucket->fill_cache(dpp, y,
	[&](const DoutPrefixProvider* dpp, rgw_bucket_dir_entry& bde) -> int {
	  // 每个目录项独立生成排序键，值中另存完整名字和实例。
	  auto concat_k = concat_key(bde.key);
	  std::string ser_data;
	  // 将列表元数据编码到字符串缓冲区，不复制对象正文。
	  zpp::bits::out out(ser_data);
	  // 修改时间拆成秒和纳秒，读取端按相同顺序还原。
	  struct timespec ts{ceph::real_clock::to_timespec(bde.meta.mtime)};
          // 字段顺序与列举解码及两条增量写入路径一致。
          auto errc =
              out(bde.key.name, bde.key.instance, /* XXX bde.key.ns, */
                  bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
                  bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
                  bde.meta.owner_display_name, bde.meta.accounted_size,
                  bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
                  bde.flags);
	  /*std::cout << fmt::format("fill: bde.key.name: {}", bde.key.name)
	    << std::endl;*/
	  // 编码失败直接终止进程，后面的返回语句无法恢复扫描。
	  if (errc.code != std::errc{0}) {
	    abort();
	    return 0; // XXX non-zero return?
	  }
	  // 同键写入会覆盖原值，事务提交前新读者看不到本批更新。
	  txn->put(bucket->dbi, concat_k, ser_data);
	  //std::cout << fmt::format("{} {}", __func__, bde.key.name) << '\n';
	  // 通知枚举器继续处理下一项。
	  return 0;
	});

      // 即使枚举返回错误也会提交此前收集的记录。
      txn->commit();
      // 此位在注册监听前就置上，扫描失败也不会自动重扫。
      bucket->flags |= BucketCacheEntry<D, B>::FLAG_FILLED;
      // 保存条目地址供回调核对，注册失败的返回值未被检查。
      un->add_watch(bucket->name, bucket);
      // 返回的是枚举结果，调用方列举时未据此中止。
      return rc;
    } /* fill */

  // 先按需填充，再在一次只读快照中按键向桶实现交付记录。
  int list_bucket(const DoutPrefixProvider* dpp, optional_yield y, B* sal_bucket,
		  std::string marker, list_bucket_each_t each_func) {

    using namespace LMDBSafe;

    int rc __attribute__((unused)) = 0;
    // 列举允许创建缓存，并要求持锁返回以串行化首次扫描。
    GetBucketResult gbr =
      get_bucket(dpp, sal_bucket->get_name(),
		 BucketCache<D, B>::FLAG_LOCK | BucketCache<D, B>::FLAG_CREATE);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    // 只有拿到条目才建立引用守卫和读取快照。
    if (b /* XXX again, can this fail? */) {
      // 早退和异常展开时也归还查找引用，晚于局部事务析构。
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      // 接管查找时已经取得的桶锁，避免重复加锁。
      unique_lock ulk{b->mtx, std::adopt_lock};
      // 新建条目和失效条目都需要重新枚举。
      if (! (b->flags & BucketCacheEntry<D, B>::FLAG_FILLED)) {
	/* bulk load into lmdb cache */
	// 记录扫描结果但下方仍继续读取已提交内容。
	rc = fill(dpp, b, sal_bucket, FLAG_NONE, y);
      }
      /* display them */
      // 解除桶锁后才开启快照，期间可能有其他更新提交。
      ulk.unlock();
      /*! LOCKED */

      // 本次遍历只观察读事务建立时的数据库视图。
      auto txn = b->env->getROTransaction();
      // 游标限定在本桶的命名库内。
      auto cursor=txn->getCursor(b->dbi);
      // 键和值由游标填入，视图需要在事务有效期内消费。
      MDBOutVal key, data;
      // 首条交付后由回调决定是否还要下一条。
      bool again{true};

      // 将当前游标值恢复为临时目录项并同步交给调用方。
      const auto proc_result = [&]() {
	zpp::bits::errc errc{};
	rgw_bucket_dir_entry bde{};
	/* XXX we may not need to recover the cache key */
	// 拼接键只用于排序，后续不从中拆分对象名。
	std::string_view svk __attribute__((unused)) =
	  key.get<string_view>(); // {name, instance, [ns]}
	// 先取得值的借用视图，再复制到解码缓冲区。
	std::string_view svv = data.get<string_view>();
	std::string ser_v{svv};
	zpp::bits::in in_v(ser_v);
	struct timespec ts;
        // 按写入顺序恢复名字、版本、大小、时间和可见性标志。
        errc = in_v(
            bde.key.name, bde.key.instance, /* bde.key.ns, */
            bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
            bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
            bde.meta.owner_display_name, bde.meta.accounted_size,
            bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
            bde.flags);
	// 数据无法按约定布局解码时终止进程。
	if (errc.code != std::errc{0}) {
	  abort();
	}
	// 将秒和纳秒重新组合成目录项修改时间。
	bde.meta.mtime = ceph::real_clock::from_timespec(ts);
	// 驱动可过滤当前项并继续，也可在页满时停止。
	again = each_func(bde);
      };

      // 非空起点以传入的名字字节定位。
      if (! marker.empty()) {
	MDBInVal k(marker);
	// 范围查找包含等于起点的键，跳过同名项由桶回调负责。
	auto rc = cursor.lower_bound(k, key, data);
	// 没有大于等于起点的键时本页为空，正常结束。
	if (rc == MDB_NOTFOUND) {
	  /* no key sorts after k/marker, so there is nothing to do */
	  return 0;
	}
	// 先消费定位命中的记录，避免下一步前移漏项。
	proc_result();
      } else {
	/* position at start of index */
	// 未指定起点时直接读取最小键。
	auto rc = cursor.get(key, data, MDB_FIRST);
	// 空库按成功返回，局部对象负责关闭快照和释放引用。
	if (rc == MDB_NOTFOUND) {
	  /* no initial key */
	  return 0;
	}
	// 成功定位才将第一条交给回调。
	if (rc == MDB_SUCCESS) {
	  proc_result();
	}
      }
      // 每轮先移动游标，越过末尾时结束遍历。
      while(cursor.get(key, data, MDB_NEXT) == MDB_SUCCESS) {
	// 回调已要求停止时，即使游标前移也不再交付。
	if (!again) {
	  return 0;
	}
	// 解码本轮记录并更新继续标志。
	proc_result();
      }
    } /* b */

    // 正常结束统一返回零，不传播前面的填充返回码。
    return 0;
  } /* list_bucket */

  // 监听线程同步传入桶名、登记时的地址和借用事件序列。
  int notify(const std::string& bname, void* opaque,
	     const std::vector<Notifiable::Event>& evec) override {

    using namespace LMDBSafe;

    int rc{0};
    // 只查已缓存的桶，迟到的通知不会重建被回收的桶。
    GetBucketResult gbr = get_bucket(nullptr, bname, BucketCache<D, B>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    // 未命中时不做数据库修改，保留初始成功值。
    if (b) {
      // 在整个事件批次结束后归还引用，包括校验失败的早退。
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      // 接管桶锁，在同一临界区核对身份和填充状态。
      unique_lock ulk{b->mtx, std::adopt_lock};
      // 名字不符、非空登记地址不符或尚未填充时丢弃整批。
      if ((b->name != bname) ||
	  (opaque && (b != opaque)) ||
	  (! (b->flags & BucketCacheEntry<D, B>::FLAG_FILLED))) {
	/* do nothing */
	return 0;
      }
      // 普通事件写库期间只保留活动引用，失效时再取桶锁。
      ulk.unlock();
      // 同一批增删共用一次写事务。
      auto txn = b->env->getRWTransaction();
      // 依照收到的顺序应用事件，失效会提前结束批次。
      for (const auto& ev : evec) {
	using EventType = Notifiable::EventType;
	/*
	std::string_view nil{""};
	std::cout << fmt::format("notify {} {}!",
				 ev.name ? *ev.name : nil,
				 uint32_t(ev.type))
				 << std::endl; */
	switch (ev.type)
	{
	// 新增和移入事件只给出文件名，需要向驱动补查属性。
	case EventType::ADD:
	{
	  rgw_bucket_dir_entry bde{};
	  // 先用事件里的名字初始化空目录项。
	  bde.key.name = *ev.name;
	  /* XXX will need work (if not straight up magic) to have
	   * side loading support instance and ns */
	  // 键在补查之前已经生成，补查修改实例也不会重算键。
	  auto concat_k = concat_key(bde.key);
	  // 后续没有按返回码跳过写入，失败时仍可能编码不完整的条目。
	  rc = driver->mint_listing_entry(b->name, bde);
	  std::string ser_data;
	  // 增量写入沿用全量填充的值布局。
	  zpp::bits::out out(ser_data);
	  // 将补查得到的修改时间拆为秒和纳秒。
	  struct timespec ts{ceph::real_clock::to_timespec(bde.meta.mtime)};
          auto errc =
              out(bde.key.name, bde.key.instance, /* XXX bde.key.ns, */
                  bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
                  bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
                  bde.meta.owner_display_name, bde.meta.accounted_size,
                  bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
                  bde.flags);
	  // 序列化失败会终止进程，无法继续处理下一事件。
	  if (errc.code != std::errc{0}) {
	    abort();
	  }
	  // 将补查后的值写到先前按通知名确定的键下。
	  txn->put(b->dbi, concat_k, ser_data);
	}
	  break;
	// 删除和移出事件使用通知携带的原始名字。
	case EventType::REMOVE:
	{
	  auto& ev_name = *ev.name;
	  // 不再补查已消失的对象，键不存在的返回码也被忽略。
	  txn->del(b->dbi, ev_name);
	}
	  break;
	// 失效事件缺少可靠的逐项变化，改为丢弃整桶列表。
	[[unlikely]] case EventType::INVALIDATE:
	{
	  /* yikes, cache blown */
	  // 此处已有写事务再取桶锁，与显式失效的获取顺序相反。
	  ulk.lock();
	  // 清空当前命名库并保留句柄，未检查底层返回码。
	  mdb_drop(*txn, b->dbi, 0);
	  // 提交清空后再改变内存中的填充状态。
	  txn->commit();
	  // 下一次列举将重新扫描桶目录。
	  b->flags &= ~BucketCacheEntry<D, B>::FLAG_FILLED;
	  ulk.unlock();
	  // 本批剩余增量不再使用，之前的补查错误也不再返回。
	  return 0; /* don't process any more events in this batch */
	}
	  break;
	// 未识别的事件不改变本批已作出的更新。
	default:
	  /* unknown event */
	  break;
	}
      } /* all events */
      // 批内普通增删在这里一起提交，后续快照才可见。
      txn->commit();
    } /* b */
    // 有新增时返回最后一次补查结果，通知线程未消费该返回值。
    return rc;
  } /* notify */
  
  // 对象链接后尝试更新已有桶列表，冷桶留待首次列举扫描。
  int add_entry(const DoutPrefixProvider* dpp, std::string bname, rgw_bucket_dir_entry bde) {
    using namespace LMDBSafe;

    // 不带创建位，避免把单个对象当成一份完整桶列表。
    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    // 未命中会直接走到成功返回，不发生写库。
    if (b) {
      // 引用覆盖数据库操作，异常离开时也会释放。
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      // 接管后立即释放桶锁，这里不检查填充位。
      unique_lock ulk{b->mtx, std::adopt_lock};
      ulk.unlock();

      // 依靠环境写事务串行化与目录通知的更新。
      auto txn = b->env->getRWTransaction();
      // 此处已有驱动提供的完整键，可将实例拼入排序键。
      auto concat_k = concat_key(bde.key);
      std::string ser_data;
      // 单项写入必须与全量枚举共用解码格式。
      zpp::bits::out out(ser_data);
      // 保留修改时间的秒与纳秒两部分。
      struct timespec ts {
        ceph::real_clock::to_timespec(bde.meta.mtime)
      };
      // 值中分别保存名字与实例，避免从拼接键反推边界。
      auto errc =
          out(bde.key.name, bde.key.instance, /* XXX bde.key.ns, */
              bde.ver.pool, bde.ver.epoch, bde.exists, bde.meta.category,
              bde.meta.size, ts.tv_sec, ts.tv_nsec, bde.meta.owner,
              bde.meta.owner_display_name, bde.meta.accounted_size,
              bde.meta.storage_class, bde.meta.appendable, bde.meta.etag,
              bde.flags);
      // 编码失败直接终止，不能靠返回码降级为冷桶。
      if (errc.code != std::errc{0}) {
        abort();
      }
      // 对相同键覆盖目录元数据，正文已经由文件系统写入。
      txn->put(b->dbi, concat_k, ser_data);

      // 提交仅发布缓存变化，文件链接操作发生在调用之前。
      txn->commit();
    } /* b */

    return 0;
  } /* add_entry */

  // 驱动删除对象后按指定名字和实例移除对应缓存项。
  int remove_entry(const DoutPrefixProvider* dpp, std::string bname, cls_rgw_obj_key key) {
    using namespace LMDBSafe;

    // 删除不会为未缓存的桶创建数据库。
    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    // 仅命中时持有需要释放的活动引用。
    if (b) {
      // 无论删除成功还是抛出异常，都由守卫归还引用。
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      // 桶锁在开始写事务前释放，引用仍保留到退出。
      unique_lock ulk{b->mtx, std::adopt_lock};
      ulk.unlock();

      // 选择该桶所在环境，与同环境的其他写入互斥。
      auto txn = b->env->getRWTransaction();
      // 沿用写入时的拼接规则，限定要移除的版本。
      auto concat_k = concat_key(key);
      // 重复删除遇到缺键时返回值被忽略，其他数据库错误可抛出。
      txn->del(b->dbi, concat_k);
      // 提交后新建的快照才会看到该键消失。
      txn->commit();
    } /* b */

    return 0;
  } /* remove_entry */

  // 桶目录删除成功后使整份已缓存列表失效。
  int invalidate_bucket(const DoutPrefixProvider* dpp, std::string bname) {
    using namespace LMDBSafe;

    // 仅查已有条目，无缓存时无需清空。
    GetBucketResult gbr = get_bucket(dpp, bname, BucketCache<D, B>::FLAG_LOCK);
    auto [b /* BucketCacheEntry */, flags] = gbr;
    // 命中后才需要处理数据库和填充位。
    if (b) {
      // 守卫已安排退出时释放一次查找引用。
      auto unref_guard = make_scope_guard([this, b]{ lru.unref(b, cohort::lru::FLAG_NONE); });
      // 与初次填充一样先持桶锁再获取环境写事务。
      unique_lock ulk{b->mtx, std::adopt_lock};

      // 清空和提交期间保持桶锁，阻止另一列举同时决定重填。
      auto txn = b->env->getRWTransaction();
      // 保留命名库本身，此处没有检查清空返回值。
      mdb_drop(*txn, b->dbi, 0);
      // 先提交数据库变化，再允许后续查找看到未填充状态。
      txn->commit();
      // 仅取消填充标记，不在此处撤销目录监听。
      b->flags &= ~BucketCacheEntry<D, B>::FLAG_FILLED;

      // 放开桶锁后才执行显式引用释放。
      ulk.unlock();
      // 此次释放之外守卫还会再释放一次，可能消耗哨兵引用。
      lru.unref(b, cohort::lru::FLAG_NONE);
    } /* b */

    return 0;
  } /* invalidate_bucket */
}; /* BucketCache */

} // namespace file::listing
