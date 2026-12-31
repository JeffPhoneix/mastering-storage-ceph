// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab


#ifndef CEPH_OSDMAPMAPPING_H
#define CEPH_OSDMAPMAPPING_H

#include <vector>
#include <map>

#include "osd/osd_types.h"
#include "common/WorkQueue.h"
#include "common/Clock.h" // for ceph_clock_now()

class OSDMap;

// 为 Monitor 的全图映射、临时映射预处理和 upmap 清理共用线程池。
/// work queue to perform work on batches of pgids on multiple CPUs
class ParallelPGMapper {
public:
  // 一次任务共享一份输入图，由多个批次共同计数并触发收尾。
  struct Job {
    // 构造时记录开始时间，正常归零时在派生类收尾之前记录结束时间。
    utime_t start, finish;
    // 统计已登记且尚未归还的工作批次，与纠删码分片数无关。
    unsigned shards = 0;
    // 借用调用方的图，处理期间调用方须维持其生存期和内容稳定。
    const OSDMap *osdmap;
    // 取消标记供出队时跳过待处理批次，也用于抑制正常收尾。
    bool aborted = false;
    // 只保存一个待通知的回调，成功和取消路径会竞争取走它。
    Context *onfinish = nullptr;

    // 保护批次计数、回调交接及取消时的状态变更，队列另由线程池加锁。
    ceph::mutex lock = ceph::make_mutex("ParallelPGMapper::Job::lock");
    // 等待者以批次计数归零为条件，完成和取消共用这项通知。
    ceph::condition_variable cond;

    // 从创建任务开始计时，包含后续拆批和排队的时间。
    Job(const OSDMap *om) : start(ceph_clock_now()), osdmap(om) {}
    // 队列项只借用任务，销毁前必须等所有已登记批次归还。
    virtual ~Job() {
      ceph_assert(shards == 0);
    }

    // 清单重载接收显式指定的 PG，供按项检查 upmap 的任务实现。
    // child must implement either form of process
    virtual void process(const std::vector<pg_t>& pgs) = 0;
    // 区间重载接收同一池内含起点、不含终点的一段 PG 编号。
    virtual void process(int64_t poolid, unsigned ps_begin, unsigned ps_end) = 0;
    // 正常归零时在任务锁内执行，派生类不能在此重取同一把锁。
    virtual void complete() = 0;

    // 调用方提交各批后登记一次回调，任务已归零时会同步执行。
    void set_finish_event(Context *fin) {
      // 把检查计数和登记回调放在同一临界区，避免错过归零通知。
      lock.lock();
      // 这里只看在途计数，不检查取消状态。
      if (shards == 0) {
	// already done.
	// 先释放任务锁，允许回调中的代码再次查询任务。
	lock.unlock();
	// 当前没有批次会再代为通知，由登记线程直接报告成功。
	fin->complete(0);
      } else {
	// set finisher
	// 有批次在途时交由归零线程或取消方接管。
	onfinish = fin;
	lock.unlock();
      }
    }
    // 查询当前是否还有已登记批次，不能据此判断回调是否执行完毕。
    bool is_done() {
      // 与增减计数共用任务锁，以取得检查时的计数。
      std::lock_guard l(lock);
      return shards == 0;
    }
    // 仅正常收尾后可用两次时钟读数计算耗时。
    utime_t get_duration() {
      return finish - start;
    }
    // 等到已登记批次归零，取消排空也满足这一条件。
    void wait() {
      std::unique_lock l(lock);
      // 等待时释放任务锁，唤醒后重新持锁检查计数。
      cond.wait(l, [this] { return shards == 0; });
    }
    // 从任务创建起按秒计算期限，仅在循环检查时判断是否超时。
    bool wait_for(double duration) {
      // 排队已消耗的时间也计入调用方给出的预算。
      utime_t until = start;
      until += duration;
      // 持锁复查在途批次，避免在检查与等待之间漏掉归零通知。
      std::unique_lock l(lock);
      // 若重新拿锁时已归零，即使超过期限也会返回成功。
      while (shards > 0) {
	// 只有仍有批次且时钟已到期限才报告超时。
	if (ceph_clock_now() >= until) {
	  // 返回失败不会自动取消，调用方仍需排空任务。
	  return false;
	}
	// 这里没有定时唤醒，期限本身不会使等待返回。
	cond.wait(l);
      }
      return true;
    }
    // 请求跳过尚未执行的批次，等待在途工作归还后通知取消。
    void abort() {
      Context *fin = nullptr;
      {
	// 与归零收尾互斥，已经被完成线程取走的回调无法撤回。
	std::unique_lock l(lock);
	// 已经开始的处理不会被中断，也不会回滚已写入的行。
	aborted = true;
	// 接管尚未交付的回调，避免归零线程再报告成功。
	fin = onfinish;
	onfinish = nullptr;
	// 等待时让出任务锁，出队丢弃和执行完毕的批次都能递减计数。
	cond.wait(l, [this] { return shards == 0; });
      }
      // 只有本次取消取到了回调才需要在锁外通知。
      if (fin) {
	// Monitor 收到负值后跳过更新待创建 PG 和检查订阅。
	fin->complete(-ECANCELED);
      }
    }

    // 每次暴露工作项给线程池之前都要先登记一批。
    void start_one() {
      // 生产者加计数与工作线程减计数使用同一把锁。
      std::lock_guard l(lock);
      ++shards;
    }
    // 执行完毕和取消丢弃两条路径都必须为每批调用一次。
    void finish_one();
  };

protected:
  // 借用进程上下文读取线程池超时配置并输出队列日志。
  CephContext *cct;

  // 一个队列项只使用显式清单或单池区间中的一种表示。
  struct Item {
    // 任务归提交者持有，队列只负责释放工作项。
    Job *job;
    // 仅区间形式使用此池号，清单中的 PG 各自携带池号。
    int64_t pool;
    // 区间按池内编号表示，包含 begin，排除 end。
    unsigned begin, end;
    // 非空时优先分派清单重载，不读取区间字段。
    std::vector<pg_t> pgs;

    // 保存独立清单，提交者清空组批缓冲区不会影响已入队的工作。
    Item(Job *j, std::vector<pg_t> pgs) : job(j), pgs(pgs) {}
    // 区间构造保留空清单，出队后按边界生成 PG。
    Item(Job *j, int64_t p, unsigned b, unsigned e)
      : job(j),
	pool(p),
	begin(b),
	end(e) {}
  };
  // 线程池持有自身的锁时才通过队列钩子增删待处理项。
  std::deque<Item*> q;

  // 把批次队列接入线程池，区分出队、锁外执行和回收三个阶段。
  struct WQ : public ThreadPool::WorkQueue<Item> {
    // 回指所属映射器以访问待处理队列和进程上下文。
    ParallelPGMapper *m;

    // 将队列注册到调用方提供的线程池，采用默认的工作超时间隔。
    WQ(ParallelPGMapper *m_, ThreadPool *tp)
      : ThreadPool::WorkQueue<Item>(
	"ParallelPGMapper::WQ",
	ceph::make_timespan(m_->cct->_conf->threadpool_default_timeout),
	ceph::timespan::zero(),
	tp),
        m(m_) {}

    // 入队时按提交顺序追加，返回成功后由线程池唤醒工作线程。
    bool _enqueue(Item *i) override {
      m->q.push_back(i);
      return true;
    }
    // 不支持按指针撤回单项，取消通过任务标记和正常出队完成。
    void _dequeue(Item *i) override {
      ceph_abort();
    }
    // 在池锁内略过已取消项，直到找到可执行项或耗尽队列。
    Item *_dequeue() override {
      while (!m->q.empty()) {
	// 从队首取得工作项并移出队列，下面两条路径分别负责回收。
	Item *i = m->q.front();
	m->q.pop_front();
	// 此处直接读取取消标记，未取得 abort 写入时使用的任务锁。
	if (i->job->aborted) {
	  // 即使跳过处理也要归还计数，否则取消方可能一直等待。
	  i->job->finish_one();
	  // 跳过的项不会进入线程池完成钩子，须在这里释放。
	  delete i;
	} else {
	  // 返回后线程池会解开池锁再执行具体任务。
	  return i;
	}
      }
      // 队列为空或剩余项都已取消，本轮没有可执行工作。
      return nullptr;
    }

    // 按工作项类型调用任务重载，处理结束时归还批次。
    void _process(Item *i, ThreadPool::TPHandle &h) override;
    // 线程池重新持锁后只销毁工作项，不再解引用任务指针。
    void _process_finish(Item *i) override { delete i;}

    // 清理时要求队列已经排空，直接丢弃会遗漏批次计数。
    void _clear() override {
      ceph_assert(_empty());
    }

    // 这里只检查排队项，已取出的工作由线程池另行统计。
    bool _empty() override {
      return m->q.empty();
    }
  } wq;

public:
  // 映射器内嵌的队列随构造注册到外部线程池。
  ParallelPGMapper(CephContext *cct, ThreadPool *tp)
    : cct(cct),
      wq(this, tp) {}

  // 按正数批量异步提交，空清单表示全图，调用方负责保留任务至排空。
  void queue(
    Job *job,
    unsigned pgs_per_item,
    const std::vector<pg_t>& input_pgs);

  // 等到本队列为空且所属线程池没有正在处理的工作。
  void drain() {
    wq.drain();
  }
};


// 缓存各 PG 的目标和实际放置，供 Monitor 反查受影响的 PG 并定位创建目标。
/// a precalculated mapping of every PG for a given OSDMap
class OSDMapMapping {
public:
  MEMPOOL_CLASS_HELPERS();
private:

  // 每个池使用一张定宽表，池内 PG 编号直接对应行号。
  struct PoolMapping {
    MEMPOOL_CLASS_HELPERS();

    // 每段可容纳的 OSD 数，来自池的副本数或纠删码总分片数。
    unsigned size = 0;
    // 当前池的 PG 数，也是合法行号的排他上界。
    unsigned pg_num = 0;
    // 纠删码池需要从 acting 位置恢复主分片编号。
    bool erasure = false;
    // 连续存放行头和两段成员编号，工作线程分段写入时不扩容。
    mempool::osdmap_mapping::vector<int32_t> table;

    // 行宽以 int32_t 个数计，四个头字段后为两段等容量数组。
    size_t row_size() const {
      return
	1 + // acting_primary
	1 + // up_primary
	1 + // num acting
	1 + // num up
	size + // acting
	size;  // up
    }

    // 建表时一次分配全池空间，尚未填充的行不能作为放置结果读取。
    PoolMapping(int s, int p, bool e)
      : size(s),
	pg_num(p),
	erasure(e),
	table(pg_num * row_size()) {
    }

    // 调用方可用空指针省略不需要的输出，行号须已通过上层检查。
    void get(size_t ps,
	     std::vector<int> *up,
	     int *up_primary,
	     std::vector<int> *acting,
	     int *acting_primary) const {
      // 按固定步长定位行首，不依赖前一行实际有多少成员。
      const int32_t *row = &table[row_size() * ps];
      // 单独读取 acting 主，调用方无需同时请求成员数组。
      if (acting_primary) {
	*acting_primary = row[0];
      }
      // up 主与 acting 主独立保存，临时主覆盖可使两者不同。
      if (up_primary) {
	*up_primary = row[1];
      }
      // 仅请求 acting 时也能跳过整段 up 的复制。
      if (acting) {
	// 以记录的长度覆盖输出，清除调用方上次查询留下的多余成员。
	acting->resize(row[2]);
	// 按原顺序复制，包括为分片保留的空位。
	for (int i = 0; i < row[2]; ++i) {
	  (*acting)[i] = row[4 + i];
	}
      }
      // 请求目标放置时按 up 自己的长度恢复向量。
      if (up) {
	up->resize(row[3]);
	// 起点跨过完整的 acting 容量，即使实际 acting 较短也不前移。
	for (int i = 0; i < row[3]; ++i) {
	  (*up)[i] = row[4 + size + i];
	}
      }
    }

    // 覆写一行时分别保存主 OSD 和成员，保留两组各自的顺序。
    void set(size_t ps,
	     const std::vector<int>& up,
	     int up_primary,
	     const std::vector<int>& acting,
	     int acting_primary) {
      // 并行任务依靠互不重叠的行号隔离写入，写入期间不调整表大小。
      int32_t *row = &table[row_size() * ps];
      // 主编号原样保留，包括没有选出主时的负值。
      row[0] = acting_primary;
      row[1] = up_primary;
      // these should always be <= the pool size, but just in case, avoid
      // blowing out the array.  Note that our mapping is not completely
      // accurate in this case--this is just to avoid crashing.
      // 两个长度分别截到池容量，防止异常结果覆盖下一段或下一行。
      row[2] = std::min<int32_t>(acting.size(), size);
      row[3] = std::min<int32_t>(up.size(), size);
      // 只覆盖有效前缀，旧尾部由新长度屏蔽。
      for (int i = 0; i < row[2]; ++i) {
	row[4 + i] = acting[i];
      }
      // up 段始终从第二个固定槽区开始，不能跟随 acting 的实际长度移动。
      for (int i = 0; i < row[3]; ++i) {
	row[4 + size + i] = up[i];
      }
    }
  };

  // 池号定位定宽表，批次运行期间保持池集合和各表维度不变。
  mempool::osdmap_mapping::map<int64_t,PoolMapping> pools;
  // 以 OSD 编号为下标收集所有 acting 成员关系，不含仅出现在 up 中的关系。
  mempool::osdmap_mapping::vector<
    mempool::osdmap_mapping::vector<pg_t>> acting_rmap;  // osd -> pg
  //unused: mempool::osdmap_mapping::vector<std::vector<pg_t>> up_rmap;  // osd -> pg
  // 初值为零，全量收尾时才写入来源版本，开始新一轮时不清零。
  epoch_t epoch = 0;
  // 初始化时累计各池 PG 数，供 Monitor 估算需要检查的比例。
  uint64_t num_pgs = 0;

  // 按输入图增删池并调整表的维度，保留可复用的存储。
  void _init_mappings(const OSDMap& osdmap);
  // 只更新指定池的半开区间，调用方负责排除重叠写入。
  void _update_range(
    const OSDMap& map,
    int64_t pool,
    unsigned pg_begin, unsigned pg_end);

  // 根据已填充的 acting 段重新生成 OSD 到 PG 的索引。
  void _build_rmap(const OSDMap& osdmap);

  // 在分派任何区间之前统一准备各池的存储。
  void _start(const OSDMap& osdmap) {
    _init_mappings(osdmap);
  }
  // 汇总所有行后记录映射版本，取消时跳过此步骤。
  void _finish(const OSDMap& osdmap);

  void _dump();

  friend class ParallelPGMapper;

  // 将通用批次任务接到同一张映射表的准备、写入和汇总三个阶段。
  struct MappingJob : public ParallelPGMapper::Job {
    // 借用目标表，任务排空前调用方须保留该对象。
    OSDMapMapping *mapping;
    // 构造阶段就按借用的图准备目标表，后续批次只填写各自区间。
    MappingJob(const OSDMap *osdmap, OSDMapMapping *m)
      : Job(osdmap), mapping(m) {
      mapping->_start(*osdmap);
    }
    // 本任务只支持区间，传入显式清单不会写入任何行。
    void process(const std::vector<pg_t>& pgs) override {}
    // 同一批只写一个池，按入队时划定的边界计算各行。
    void process(int64_t pool, unsigned ps_begin, unsigned ps_end) override {
      mapping->_update_range(*osdmap, pool, ps_begin, ps_end);
    }
    // 正常归零时汇总正向表，随后才能通知 Monitor。
    void complete() override {
      mapping->_finish(*osdmap);
    }
  };
  friend class OSDMapTest;
  // for testing only
  void update(const OSDMap& map);

public:
  // 从已有映射读取指定 PG，调用方可分别省略四项输出。
  void get(pg_t pgid,
	   std::vector<int> *up,
	   int *up_primary,
	   std::vector<int> *acting,
	   int *acting_primary) const {
    // 先按池号定位表，避免混用不同池的行宽。
    auto p = pools.find(pgid.pool());
    // 缺池或越界属于调用前提被破坏，不会回退到实时计算。
    ceph_assert(p != pools.end());
    ceph_assert(pgid.ps() < p->second.pg_num);
    // 按池内编号解出所需字段，输出向量不借用表内存。
    p->second.get(pgid.ps(), up, up_primary, acting, acting_primary);
  }

  // 返回能否构造主分片标识，主 OSD 编号通过独立输出参数给出。
  bool get_primary_and_shard(pg_t pgid,
			     int *acting_primary,
			     spg_t *spgid) {
    // 调用方须先确认 PG 在本轮映射中存在。
    auto p = pools.find(pgid.pool());
    ceph_assert(p != pools.end());
    ceph_assert(pgid.ps() < p->second.pg_num);
    std::vector<int> acting;
    // 只取 acting 及其主编号，创建目标取决于当前承担职责的成员。
    p->second.get(pgid.ps(), nullptr, nullptr, &acting, acting_primary);
    // 纠删码分片由成员在 acting 中的位置决定。
    if (p->second.erasure) {
      // 保留空位参与下标计数，否则缺位之后的分片号会偏小。
      for (uint8_t i = 0; i < acting.size(); ++i) {
	// 用独立保存的主编号匹配成员，主可能不在首位。
	if (acting[i] == *acting_primary) {
	  // 将匹配位置作为分片号，与原 PG 标识组合。
	  *spgid = spg_t(pgid, shard_id_t(i));
	  return true;
	}
      }
      // 找不到主时保留已读出的主编号，不改写调用方的分片标识。
      return false;
    } else {
      // 副本池无需分片号，即使主编号为负也能构造普通 PG 标识。
      *spgid = spg_t(pgid);
      return true;
    }
  }

  // 返回内部列表的只读引用，下一次重建前需用完。
  const mempool::osdmap_mapping::vector<pg_t>& get_osd_acting_pgs(unsigned osd) { 
    // 下标按建索引时的 OSD 编号上界检查，界内也可能没有关联 PG。
    ceph_assert(osd < acting_rmap.size());
    return acting_rmap[osd];
  }

  // 单行更新要求表已建好，反向索引和版本仍保留原值。
  void update(const OSDMap& map, pg_t pgid);

  // 异步发起全图计算，返回的任务由调用方持有并用于等待或取消。
  std::unique_ptr<MappingJob> start_update(
    const OSDMap& map,
    ParallelPGMapper& mapper,
    unsigned pgs_per_item) {
    // 创建任务时同步完成池表准备，图和目标表仍由调用方持有。
    std::unique_ptr<MappingJob> job(new MappingJob(&map, this));
    // 空清单选择全池区间模式，队列仅借用任务指针。
    mapper.queue(job.get(), pgs_per_item, {});
    // 移交任务所有权，返回时各批次可能仍在执行。
    return job;
  }

  // 读取上次全量收尾记录的版本，使用前还需检查当前任务是否结束。
  epoch_t get_epoch() const {
    return epoch;
  }

  // 返回初始化时统计的 PG 总量，不能用它判断写入进度。
  uint64_t get_num_pgs() const {
    return num_pgs;
  }
};


#endif
