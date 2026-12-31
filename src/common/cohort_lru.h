// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Copyright (C) 2015 CohortFS, LLC.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#ifndef COHORT_LRU_H
#define COHORT_LRU_H

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/slist.hpp>
#include <cstdint>
#include <atomic>
#include <mutex>
#include <algorithm>
#include <functional>
#include <vector>

#ifdef __CEPH__
# include "include/ceph_assert.h"
#else
# include <assert.h>
#endif

#include "common/likely.h"

// 未指定平台缓存行大小时按六十四字节预留隔离空间。
#ifndef CACHE_LINE_SIZE
#define CACHE_LINE_SIZE 64 /* XXX arch-specific define */
#endif
// 在相邻分片的可写状态之间插入填充，减少缓存行争用。
#define CACHE_PAD(_n) char __pad ## _n [CACHE_LINE_SIZE]

namespace cohort {

  namespace lru {

    // 队列直接借用对象内的挂钩，摘链本身不会析构对象。
    namespace bi = boost::intrusive;

    /* public flag values */
    // 普通引用只增加计数，不要求移动队列。
    constexpr uint32_t FLAG_NONE = 0x0000;
    // 首次使用引用要求对象进入活跃队列。
    constexpr uint32_t FLAG_INITIAL = 0x0001;
    // 插入时回报是否复用了旧对象，供上层决定插入位置是否仍有效。
    constexpr uint32_t FLAG_RECYCLE = 0x0002;

    // 接口区分新旧两端，但当前插入实现固定放入活跃队首。
    enum class Edge : std::uint8_t
    {
      // 最近使用端对应候选队列头部。
      MRU = 0,
      // 最久未用端对应淘汰扫描的尾部。
      LRU
    };

    // 安全挂钩要求对象销毁前先从相应链表摘除。
    typedef bi::link_mode<bi::safe_link> link_mode;

    // 回收回调通过工厂类型判断存储能否交给新对象。
    class ObjectFactory; // Forward declaration

    // 给缓存对象嵌入队列节点和独立于索引树的引用状态。
    class Object
    {
    private:
      // 同一挂钩在候选队列和活跃队列之间迁移，不能同时挂入两者。
      bi::list_member_hook<link_mode> lru_hook;
      // 计数包含缓存哨兵、外部引用以及回收时的临时引用。
      std::atomic<uint32_t> lru_refcnt;
      // 首次引用据此决定是否搬移节点，归还到候选队列的路径未显式清除此位。
      std::atomic_flag active;
      // 跨越解锁回调标记回收在途，避免其他扫描重复选中。
      std::atomic_flag evicting;

      // 双向队列支持从尾部选取对象并按挂钩常数时间摘链。
      typedef bi::list<Object,
		       bi::member_hook<
			 Object, bi::list_member_hook< link_mode >,
			 &Object::lru_hook >,
		       bi::constant_time_size<true>> Queue;

      // 排空索引另用单链挂钩，不占用仍在使用的淘汰队列节点。
      bi::slist_member_hook< link_mode > q2_hook;

      // 暂存已从树摘除、等待锁外归还引用的对象。
      typedef bi::slist<Object,
			bi::member_hook<
			  Object, bi::slist_member_hook< link_mode >,
			  &Object::q2_hook >,
			bi::constant_time_size<true>> Queue2;

    public:

      // 新建或原址重建时从零开始，插入时再计入哨兵。
      Object() : lru_refcnt(0) {}

      // 只返回当前计数快照，读取本身不延长对象寿命。
      uint32_t get_refcnt() const { return lru_refcnt; }

      // 派生类同意回收前需解除旧索引关系，拒绝则保留原对象。
      virtual bool reclaim(const ObjectFactory* newobj_fac) = 0;

      // 允许经基类指针析构派生句柄并归还其关联资源。
      virtual ~Object() {}

    private:
      // 允许淘汰器在分道锁下直接操作内嵌挂钩。
      template <typename LK>
      friend class LRU;

      // 索引排空时需要使用第二套挂钩暂存待释放节点。
      template <typename T, typename TTree, typename CLT, typename CEQ,
	      typename K, typename LK>
      friend class TreeX;
    };

    /* allocator & recycler interface (create or re-use LRU objects) */
    // 由业务工厂决定如何构造具体句柄和复用已有内存。
    class ObjectFactory
    {
    public:
      // 没有可回收节点时提供新对象，插入方会直接解引用它。
      virtual Object* alloc(void) = 0;
      // 接管摘链后的对象，在原地址重建并重置引用状态。
      virtual void recycle(Object*) = 0;
      // 允许通过工厂基类释放派生类资源。
      virtual ~ObjectFactory() {};
    };

    // 按对象地址分道维护活跃和候选队列，索引树另行加锁。
    template <typename LK>
    class LRU
    {
    private:

      // 每个分道独立串行化两条链表之间的迁移。
      struct Lane {
	// 保护本分道的链表结构，引用计数可由其他线程在锁外改变。
	LK lock;
        // 候选队首最近归还，队尾优先尝试淘汰。
        Object::Queue q;
        // 活跃节点不参与候选队尾扫描。
        Object::Queue active; /* objects with an initial ref cannot be evicted */
	// 将本分道的频繁写入与下一个分道隔开。
	CACHE_PAD(0);
	// 两个侵入式队列从空状态开始。
	Lane() {}
      };

      // 构造时分配的分道数组由淘汰器自身持有。
      Lane *qlane;
      // 分道数必须为正，供地址定位和轮转扫描取模。
      int n_lanes;
      // 多个插入者共享原子游标，各自领取下一个候选分道。
      std::atomic<uint32_t> evict_lane;
      // 每道候选对象数的高水位，不计活跃队列。
      const uint32_t lane_hiwat;

      // 只剩缓存自身的一份引用时才满足扫描的计数条件。
      static constexpr uint32_t SENTINEL_REFCNT = 1;

      // 通过对象地址定位分道，与文件句柄按键分区的方式不同。
      Lane& lane_of(void* addr) {
	return qlane[(uint64_t)(addr) % n_lanes];
      }

      // 每次尝试推进共享游标，并折回有效下标范围。
      uint32_t next_evict_lane() {
	return (evict_lane++ % n_lanes);
      }

      // 在分道锁内检查哨兵计数和在途标记，尚未取得回收权。
      bool
      can_reclaim(Object* o) { /* XXX called with lane lock held */
        auto evicting = o->evicting.test();
        return ((o->lru_refcnt == SENTINEL_REFCNT) &&
                (! evicting));
      }

      // 为一次插入寻找可原址重建的对象，失败交由工厂另行分配。
      Object* evict_block(const ObjectFactory* newobj_fac) {
	uint32_t lane_ix = next_evict_lane();
	// 最多尝试分道数次，并发扫描也会推进同一游标。
	for (int ix = 0; ix < n_lanes; ++ix,
	       lane_ix = next_evict_lane()) {
	  Lane& lane = qlane[lane_ix];
          // 只锁本轮分道，跳过或返回时由作用域锁释放仍持有的锁。
          std::unique_lock lane_lock{lane.lock};
          /* back() on empty intrusive list is undefined */
          // 空队列没有尾节点，直接换道。
          if (lane.q.empty()) {
            continue;
          }
          // 每次只看最旧的一个节点，不向队首继续搜索。
          Object* o = &(lane.q.back());
	  /* if object at LRU has refcnt==1, it may be reclaimable */
	  // 仅剩哨兵且无人回收时才启动业务回调。
	  if (can_reclaim(o)) {
	    // 临时加引用并标记在途，覆盖下面不持分道锁的窗口。
	    ++(o->lru_refcnt);
	    (void) o->evicting.test_and_set();
	    // 业务回收可能操作索引树，先放开分道锁。
	    lane_lock.unlock();
	    // 派生对象负责判断工厂是否匹配并按需从旧索引摘除。
	    if (o->reclaim(newobj_fac)) {
	      // 回调成功后重新加锁才能改动候选队列。
	      lane_lock.lock();
	      // 先归还临时引用，再核实期间没有留下额外引用。
	      --(o->lru_refcnt);
	      /* assertions that o state has not changed across
	       * relock */
	      // 计数不符会触发断言，此处没有重新选取候选的分支。
	      ceph_assert(o->lru_refcnt == SENTINEL_REFCNT);
	      Object::Queue::iterator it =
		Object::Queue::s_iterator_to(*o);
	      // 仅摘除旧挂钩，把对象存储交给插入方复用。
	      lane.q.erase(it);
	      return o;
	    } else {
              // 回调拒绝时在锁外撤回临时引用并清除标记，节点仍留在队列。
              --(o->lru_refcnt);
              o->evicting.clear();
	      /* unlock in next block */
	    }
	  } /* can_reclaim(o) */
	} /* each lane */
	// 尝试耗尽后以空指针通知插入方走分配路径。
	return nullptr;
      } /* evict_block */

    public:

      // 固定分道数量和每道上限，扫描从零号分道开始。
      LRU(int lanes, uint32_t _hiwat)
	: n_lanes(lanes), evict_lane(0), lane_hiwat(_hiwat)
	  {
	    // 先排除零或负数，后续寻址才可安全取模。
	    ceph_assert(n_lanes > 0);
	    qlane = new Lane[n_lanes];
	  }

      // 释放分道数组，侵入式队列不负责逐个删除业务对象。
      ~LRU() { delete[] qlane; }

      // 调用方须持有有效对象，返回值在当前实现中恒为真。
      bool ref(Object* o, uint32_t flags) {
	// 先增加原子计数，使锁内复查能看到新引用。
	++(o->lru_refcnt);
        // 只有初始引用才需要检查队列归属。
        if (flags & FLAG_INITIAL) {
          Lane& lane = lane_of(o);
          // 将标志检查与摘链、入链置于同一个分道临界区。
          lane.lock.lock();
	  // 未置活跃标记时假定挂钩仍在候选队列。
	  if (! o->active.test()) {
	    Object::Queue::iterator it =
	      Object::Queue::s_iterator_to(*o);
	    // 从旧链摘除后才能复用同一挂钩加入活跃队首。
	    lane.q.erase(it);
            lane.active.push_front(*o);
            // 在解锁前发布活跃标记，避免再次搬移。
            (void) o->active.test_and_set();
          } /* adj */
          lane.lock.unlock();
	} /* initial ref */
	return true;
      } /* ref */

      // 归还一份引用，只有归零或降至哨兵时才检查队列。
      void
      unref(Object* o, uint32_t flags) {
	// 用递减后的值决定是否需要争用分道锁。
	uint32_t refcnt = --(o->lru_refcnt);
	// 暂存待析构对象，它可能是同道的另一项。
	Object* tdo = nullptr;
	// 最后一个引用消失时尝试彻底移除对象。
	if (unlikely(refcnt == 0 /* last ref */)) {
	  Lane& lane = lane_of(o);
	  lane.lock.lock();
	  // 等锁期间可能有新引用进入，必须重新读取计数。
	  refcnt = o->lru_refcnt.load();
	  // 仍为零时按候选队列成员摘链并延迟删除。
	  if (unlikely(refcnt == 0)) {
	    Object::Queue::iterator it =
	      Object::Queue::s_iterator_to(*o);
	    lane.q.erase(it);
	    tdo = o;
	  }
	  lane.lock.unlock();
	// 降到哨兵值时准备把对象放回最近使用端。
	} else if (unlikely(refcnt == SENTINEL_REFCNT)) {
	  Lane& lane = lane_of(o);
	  lane.lock.lock();
	  // 在锁内复查，若已被重新引用则跳过迁移和水位检查。
	  refcnt = o->lru_refcnt.load();
	  if (likely(refcnt == SENTINEL_REFCNT)) {
	    /* move to MRU */
            Object::Queue::iterator it = Object::Queue::s_iterator_to(*o);
            // 根据活跃位选择要摘除的链表，两条链共用同一挂钩。
            auto active = o->active.test();
            if (active) {
              lane.active.erase(it);
            } else {
              // 已在候选队列的对象也需先摘下才能调整顺序。
              lane.q.erase(it);
            }
            // 重新放到候选队首，此处没有同步复位活跃标记。
            lane.q.push_front(*o);
	    /* hiwat check */
            // 只有候选数严格超过上限才立即丢弃一个尾节点。
            if (lane.q.size() > lane_hiwat) {
              /* discard the actual lane LRU immediately */
              // 直接取本分道队尾，这条路径没有调用回收资格检查或回调。
              Object* o2 = &(lane.q.back());
	      Object::Queue::iterator it = Object::Queue::s_iterator_to(*o2);
	      lane.q.erase(it);
	      // 记录真正被淘汰的对象，可能与本次归还的对象不同。
	      tdo = o2;
	    }
	  }
	  lane.lock.unlock();
	}
	/* unref out-of-line && !LOCKED */
	// 锁外析构允许句柄删除旧索引并递归归还父句柄引用。
	if (tdo)
	  delete tdo;
      } /* unref */

      // 优先复用旧存储，通过引用参数同时接收初始标志和返回复用标志。
      Object* insert(ObjectFactory* fac, Edge edge, uint32_t& flags) {
	/* use supplied functor to re-use an evicted object, or
	 * allocate a new one of the descendant type */
	// 在锁定新对象所属分道之前尝试淘汰旧节点。
	Object* o = evict_block(fac);
	// 回收成功时工厂重建对象，旧树的插入位置可能已经失效。
	if (o) {
	  fac->recycle(o); /* recycle existing object */
	  // 保留调用方原标志并附加复用结果。
	  flags |= FLAG_RECYCLE;
	}
	else
	  // 无候选时工厂分配全新对象。
	  o = fac->alloc(); /* get a new one */

	// 对最终对象地址取模，锁住实际接收它的分道。
	Lane& lane = lane_of(o);
        lane.lock.lock();

        /* XXX always insert onto active */
        // 无论请求哪一端，新对象都先挂在活跃队首。
        lane.active.push_front(*o);
        (void) o->active.test_and_set();

        // 请求初始引用时一次计入哨兵和调用方各一份。
        if (flags & FLAG_INITIAL)
	  o->lru_refcnt += 2; /* sentinel ref + initial */
	else
	  // 未请求初始引用时只增加缓存持有的一份。
	  ++(o->lru_refcnt); /* sentinel */

        // 队列和计数就绪后解锁，索引树的插入由调用方完成。
        lane.lock.unlock();
	return o;
      } /* insert */

    };

    // 按散列值分区，以侵入式树保存对象并用可选直达槽加速查询。
    template <typename T, typename TTree, typename CLT, typename CEQ,
	      typename K, typename LK>
    class TreeX
    {
    public:

      // 不在方法内加锁时由调用方负责相应分区的互斥。
      static constexpr uint32_t FLAG_NONE = 0x0000;
      // 请求方法进入时获取目标分区锁。
      static constexpr uint32_t FLAG_LOCK = 0x0001;
      // 带锁查询和提交接口用此位决定是否在返回前解锁。
      static constexpr uint32_t FLAG_UNLOCK = 0x0002;
      // 此位虽有定义，当前带锁查询未单独判断未命中解锁。
      static constexpr uint32_t FLAG_UNLOCK_ON_MISS = 0x0004;

      // 对象自身包含树节点，索引只借用对象。
      typedef T value_type;
      // 由调用方提供支持分步唯一插入的树类型。
      typedef TTree container_type;
      // 迭代器用于从树节点还原对象地址。
      typedef typename TTree::iterator iterator;
      // 检查结果的布尔值表示可插入，为假时迭代器指向已有对象。
      typedef std::pair<iterator, bool> check_result;
      // 暂存唯一性检查确定的插入位置，树变化后不能继续使用。
      typedef typename TTree::insert_commit_data insert_commit_data;
      // 分区数决定散列值落入哪棵树。
      int n_part;
      // 每个分区的指针槽数，零表示禁用直达缓存。
      int csz;

      // 为需要作用域管理分区锁的调用方提供锁类型。
      typedef std::unique_lock<LK> unique_lock;

      // 树和指针槽按分区一起维护，命中缓存仍须核对完整键。
      struct Partition {
	// 同一把锁覆盖树修改和槽位更新。
	LK lock;
	// 树保存该分区内的全部索引项。
	TTree tr;
	// 每槽仅借用一个对象地址，冲突时可被覆盖。
	T** cache;
	// 保存本分区分配的槽数，用于判断析构时是否需要释放。
	int csz;
	// 隔开相邻分区的锁和可变元数据。
	CACHE_PAD(0);

	// 未配置缓存时指针为空且没有槽位。
	Partition() : tr(), cache(nullptr), csz(0) {}

	// 仅释放槽数组，所指对象的引用另行归还。
	~Partition() {
	  if (csz)
	    ::operator delete(cache);
	}
      };

      // 跨查询和提交保存分区、锁地址与预先计算的插入位置。
      struct Latch {
	// 指向本次散列选择的分区。
	Partition* p;
	// 裸指针不自动解锁，未要求自动释放时由调用方配对操作。
	LK* lock;
	// 只在树检查确认键不存在且树未变化时可用于提交。
	insert_commit_data commit_data{};

	// 查询前尚未绑定分区和锁。
	Latch() : p(nullptr), lock(nullptr) {}
      };

      // 同一散列值必须在查找、插入与移除时选中同一分区。
      Partition& partition_of_scalar(uint64_t x) {
	return part[x % n_part];
      }

      // 直接按分区下标访问，调用方负责范围检查。
      Partition& get(uint8_t x) {
	return part[x];
      }

      // 返回底层数组指针的引用，不产生分区副本。
      Partition*& get() {
	return part;
      }

      // 按构造时登记的次序获取全部分区锁。
      void lock() {
	std::for_each(locks.begin(), locks.end(),
		      [](LK* lk){ lk->lock(); });
      }

      // 逐个释放先前获取的全部锁，释放过程并非原子操作。
      void unlock() {
	std::for_each(locks.begin(), locks.end(),
		      [](LK* lk){ lk->unlock(); });
      }

      // 创建固定数量的树，并为每棵树独立分配可选缓存。
      TreeX(int n_part=1, int csz=127) : n_part(n_part), csz(csz) {
	// 分区数必须为正才能作为散列取模的除数。
	ceph_assert(n_part > 0);
	part = new Partition[n_part];
	// 逐分区初始化指针槽并登记锁地址。
	for (int ix = 0; ix < n_part; ++ix) {
	  Partition& p = part[ix];
	  // 槽数为零时跳过分配，查询直接进入树。
	  if (csz) {
	    p.csz = csz;
	    // 按指针个数换算所需字节数，数组本身不构造业务对象。
	    p.cache = (T**) ::operator new(csz * sizeof(T*));
	    // FIPS zeroization audit 20191115: this memset is not security related.
	    // 清空所有槽位，使首次查询回退到树。
	    memset(p.cache, 0, csz * sizeof(T*));
	  }
	  // 保存稳定的锁地址供整表加锁时按序访问。
	  locks.push_back(&p.lock);
	}
      }

      // 销毁分区及其缓存数组，业务对象应由上层安排排空。
      ~TreeX() {
	delete[] part;
      }

      // 普通查询可临时加锁，返回的裸指针没有额外引用。
      T* find(uint64_t hk, const K& k, uint32_t flags) {
	T* v;
	Latch lat;
	uint32_t slot = 0;
	// 用散列选分区，完整键稍后用于排除冲突。
	lat.p = &(partition_of_scalar(hk));
	// 请求内部加锁时同时保护缓存读取和树查询。
	if (flags & FLAG_LOCK) {
	  lat.lock = &lat.p->lock;
	  lat.lock->lock();
	}
	// 启用直达缓存后先按散列计算槽号。
	if (csz) { /* template specialize? */
	  slot = hk % csz;
	  v = lat.p->cache[slot];
	  // 非空槽仍可能属于另一个键。
	  if (v) {
	    // 完整键相等才可跳过树查询。
	    if (CEQ()(*v, k)) {
	      // 快速命中也要归还本方法取得的锁。
	      if (flags & FLAG_LOCK)
		lat.lock->unlock();
	      return v;
	    }
	    // 冲突后清空局部结果，防止树未命中时返回错误对象。
	    v = nullptr;
	  }
	} else {
	  v = nullptr;
	}
	// 用排序比较器在本分区树中定位完整键。
	iterator it = lat.p->tr.find(k, CLT());
	// 树命中时借用节点地址并按需回填缓存。
	if (it != lat.p->tr.end()){
	  v = &(*(it));
	  if (csz) {
	    /* fill cache slot at hk */
	    lat.p->cache[slot] = v;
	  }
	}
	// 普通查询无论命中与否都释放自行获取的分区锁。
	if (flags & FLAG_LOCK)
	  lat.lock->unlock();
	return v;
      } /* find */

      // 查询时把分区状态交给调用方，便于未命中后连续完成插入。
      T* find_latch(uint64_t hk, const K& k, Latch& lat,
		    uint32_t flags) {
	uint32_t slot = 0;
	T* v;
	// 即使不在此加锁也记录锁地址，供后续提交使用。
	lat.p = &(partition_of_scalar(hk));
	lat.lock = &lat.p->lock;
	// 只给加锁标志时，返回后调用方仍持有该锁。
	if (flags & FLAG_LOCK)
	  lat.lock->lock();
	// 非零槽数才允许取模并探测直达缓存。
	if (csz) { /* template specialize? */
	  slot = hk % csz;
	  v = lat.p->cache[slot];
	  if (v) {
	    // 只有完整键匹配才能直接返回已有节点。
	    if (CEQ()(*v, k)) {
	      // 快速路径需同时指定加锁和解锁才在返回前释放。
	      if ((flags & FLAG_LOCK) && (flags & FLAG_UNLOCK))
		lat.lock->unlock();
	      return v;
	    }
	    // 槽冲突只放弃当前命中，不删除树中的旧对象。
	    v = nullptr;
	  }
	} else {
	  v = nullptr;
	}
	// 一次树检查同时寻找已有节点或记录新节点的插入位置。
	check_result r = lat.p->tr.insert_unique_check(
	  k, CLT(), lat.commit_data);
	// 不可插入表示已有等价键，迭代器指向命中项。
	if (! r.second /* !insertable (i.e., !found) */) {
	  v = &(*(r.first));
	  // 仅回填找到的对象，未命中时保留空返回值。
	  if (csz) {
	    /* fill cache slot at hk */
	    lat.p->cache[slot] = v;
	  }
	}
	// 命中与未命中共用同一解锁条件，保留锁才能防止提交前树被改动。
	if ((flags & FLAG_LOCK) && (flags & FLAG_UNLOCK))
	  lat.lock->unlock();
	return v;
      } /* find_latch */
      // 比较两个散列是否共享分区锁，不判断键是否相同。
      bool is_same_partition(uint64_t lhs, uint64_t rhs) {
        return ((lhs % n_part) == (rhs % n_part));
      }
      // 在原分区仍受保护且树未变化时直接提交已检查的节点。
      void insert_latched(T* v, Latch& lat, uint32_t flags) {
	(void) lat.p->tr.insert_unique_commit(*v, lat.commit_data);
	// 按请求释放查询阶段保留的锁。
	if (flags & FLAG_UNLOCK)
	  lat.lock->unlock();
      } /* insert_latched */

      // 原插入位置失效时重新查重插入，不复用先前的检查结果。
      void insert(uint64_t hk, T* v, uint32_t flags) {
	Partition& p = partition_of_scalar(hk);
	// 已在查询阶段持锁的调用方可跳过再次加锁。
	if (flags & FLAG_LOCK)
	  p.lock.lock();
	// 只尝试唯一插入，接口没有向外返回重复键结果。
	p.tr.insert_unique(*v);
	// 仅归还本方法自行取得的锁。
	if (flags & FLAG_LOCK)
	  p.lock.unlock();
      } /* insert */

      // 按已知对象地址摘除树节点并清理可能指向它的槽。
      void remove(uint64_t hk, T* v, uint32_t flags) {
	Partition& p = partition_of_scalar(hk);
	// 从内嵌挂钩直接取得迭代器，要求对象仍属于对应树。
	iterator it = TTree::s_iterator_to(*v);
	// 外部已持有对应分区锁时可省去内部加锁。
	if (flags & FLAG_LOCK)
	  p.lock.lock();
	// 先解除树关系，再在同一保护范围内检查缓存。
	p.tr.erase(it);
	// 禁用缓存时没有额外的指针需要失效。
	if (csz) { /* template specialize? */
	  uint32_t slot = hk % csz;
	  T* v2 = p.cache[slot];
	  /* we are intrusive, just compare addresses */
	  // 只清除仍指向本对象的槽，保留冲突后写入的新对象。
	  if (v == v2)
	    p.cache[slot] = nullptr;
	}
	// 树和缓存都处理完后才释放自行取得的锁。
	if (flags & FLAG_LOCK)
	  p.lock.unlock();
      } /* remove */

      // 关闭时分批摘除索引项，再统一调用归还函数，未清空直达槽。
      void drain(std::function<void(T*)> uref,
		 uint32_t flags = FLAG_NONE) {
	/* clear a table, call supplied function on
	 * each element found (e.g., returns sentinel
	 * references) */
	// 借助第二挂钩暂存对象，允许其继续留在淘汰队列。
	Object::Queue2 drain_q;
	// 依次处理每个分区，不同时持有所有分区锁。
	for (int t_ix = 0; t_ix < n_part; ++t_ix) {
	  Partition& p = part[t_ix];
	  // 按请求锁住本轮分区，调用方仍需阻止已排空分区被重新填入。
	  if (flags & FLAG_LOCK) /* LOCKED */
	    p.lock.lock();
	  // 每轮摘除当前首节点，直至这棵树为空。
	  while (p.tr.size() > 0) {
	    iterator it = p.tr.begin();
	    T* v = &(*it);
	    p.tr.erase(it);
	    // 节点转入临时链，暂不在分区锁内执行可能触发析构的回调。
	    drain_q.push_front(*v);
	  }
	  // 换分区前释放本轮自行取得的锁。
	  if (flags & FLAG_LOCK) /* we locked it, !LOCKED */
	    p.lock.unlock();
	} /* each partition */
	/* unref out-of-line && !LOCKED */
	// 所有分区处理完毕后才按临时链顺序归还引用。
	while (drain_q.size() > 0) {
	  Object::Queue2::iterator it = drain_q.begin();
	  T* v = static_cast<T*>(&(*it));
	  // 回调可能立刻销毁对象，必须先移除安全挂钩。
	  drain_q.erase(it); /* must precede uref(v) in safe_link mode */
	  // 归还后不再访问该节点。
	  uref(v);
	}
      } /* drain */

    private:
      // 独占构造时分配的连续分区数组。
      Partition *part;
      // 锁地址借自分区数组，顺序与分区下标一致。
      std::vector<LK*> locks;
    };

  } /* namespace LRU */
} /* namespace cohort */

#endif /* COHORT_LRU_H */
