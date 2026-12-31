// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "OSDMapMapping.h"
#include "OSDMap.h"

#define dout_subsys ceph_subsys_mon

#include "common/debug.h"
#include "crush/crush.h" // for CRUSH_ITEM_NONE

using std::vector;

// 将映射对象的分配记入与池表、反向索引相同的内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(OSDMapMapping, osdmapmapping,
			      osdmap_mapping);

// 按池号归并新旧两张有序表，为本轮并行写入固定每个池的行数和行宽。
// ensure that we have a PoolMappings for each pool and that
// the dimensions (pg_num and size) match up.
void OSDMapMapping::_init_mappings(const OSDMap& osdmap)
{
  // 每轮从当前池配置重算总量，已删除池的 PG 不再计入。
  num_pgs = 0;
  // q 指向尚未与新图核对的第一个旧池。
  auto q = pools.begin();
  // 新池号递增，已经越过的旧池不会再匹配后续条目。
  for (auto& p : osdmap.get_pools()) {
    // 按实际 PG 数累加，每个 PG 只算一次，不乘副本数。
    num_pgs += p.second.get_pg_num();
    // drop unneeded pools
    // 旧池号落在当前池之前，说明新图已删除它。
    while (q != pools.end() && q->first < p.first) {
      // 用删除操作返回的后继继续检查，允许连续删除多个池。
      q = pools.erase(q);
    }
    // 同号池只有在原表维度仍适用时才能复用。
    if (q != pools.end() && q->first == p.first) {
      // PG 数决定行数，副本或分片数决定两段成员数组的宽度。
      if (q->second.pg_num != p.second.get_pg_num() ||
	  q->second.size != p.second.get_size()) {
	// pg_num changed
	// 任一维度变化都要丢弃旧布局，稍后按新配置分配。
	q = pools.erase(q);
      } else {
	// keep it
	// 复用存储仍需重算各行，池类型也沿用建表时的值。
	++q;
	// 跳过本轮建表，保留已匹配的池。
	continue;
      }
    }
    // 新增池或维度变化的池在此一次分配所有行，并记下是否按纠删码解释分片。
    pools.emplace(p.first, PoolMapping(p.second.get_size(),
				       p.second.get_pg_num(),
				       p.second.is_erasure()));
  }
  // 新表耗尽后，剩余旧池全部失效，新图无池时也会清空旧表。
  pools.erase(q, pools.end());
  // 在工作线程按池号查表之前核对两边的池数。
  ceph_assert(pools.size() == osdmap.get_pools().size());
}

void OSDMapMapping::update(const OSDMap& osdmap)
{
  _start(osdmap);
  for (auto& p : osdmap.get_pools()) {
    _update_range(osdmap, p.first, 0, p.second.get_pg_num());
  }
  _finish(osdmap);
  //_dump();  // for debugging
}

// 只刷新已有表中的一个 PG，不重建反向索引，也不推进映射版本。
void OSDMapMapping::update(const OSDMap& osdmap, pg_t pgid)
{
  // 以池内编号为起点，右端加一使半开区间恰好覆盖一行。
  _update_range(osdmap, pgid.pool(), pgid.ps(), pgid.ps() + 1);
}

// 从正向表重建每个 OSD 参与的 acting PG 列表，供 Monitor 缩小检查范围。
void OSDMapMapping::_build_rmap(const OSDMap& osdmap)
{
  // 按 OSD 编号上界分配槽位，编号有空缺时也能直接下标访问。
  acting_rmap.resize(osdmap.get_max_osd());
  //up_rmap.resize(osdmap.get_max_osd());
  // 外层调整大小会保留重叠的槽位，逐个清掉上一轮的 PG。
  for (auto& v : acting_rmap) {
    v.resize(0);
  }
  //for (auto& v : up_rmap) {
  //  v.resize(0);
  //}
  // 各池的行号都从零开始，反查时必须带上池号。
  for (auto& p : pools) {
    // 同一池内复用 PG 标识，每次追加到列表时保存其值。
    pg_t pgid(0, p.first);
    // 依次扫描池内全部 PG，不能只记录主 OSD。
    for (unsigned ps = 0; ps < p.second.pg_num; ++ps) {
      // 将当前行号还原为池内 PG 编号。
      pgid.set_ps(ps);
      // 行宽以 int32_t 元素计，行头之后紧接 acting 段。
      int32_t *row = &p.second.table[p.second.row_size() * ps];
      // 只读行头记录的 acting 长度，跳过行尾未使用的容量。
      for (int i = 0; i < row[2]; ++i) {
	// 纠删码缺位要保留分片序号，但占位符不能用作 OSD 下标。
	if (row[4 + i] != CRUSH_ITEM_NONE) {
	  // 每个实际成员都能反查到这个 PG，跨 OSD 汇总时调用方需去重。
	  acting_rmap[row[4 + i]].push_back(pgid);
	}
      }
      //for (int i = 0; i < row[3]; ++i) {
      //up_rmap[row[4 + p.second.size + i]].push_back(pgid);
      //}
    }
  }
}

// 完成本轮正反向映射后再记录来源 OSDMap 的版本。
void OSDMapMapping::_finish(const OSDMap& osdmap)
{
  // 反查需要遍历所有池，必须等本轮各段写入结束。
  _build_rmap(osdmap);
  // Monitor 用此版本识别过期映射，取消路径不会在这里更新版本。
  epoch = osdmap.get_epoch();
}

void OSDMapMapping::_dump()
{
  for (auto& p : pools) {
    std::cout << "pool " << p.first << std::endl;
    for (unsigned i = 0; i < p.second.table.size(); ++i) {
      std::cout << " " << p.second.table[i];
      if (i % p.second.row_size() == p.second.row_size() - 1)
	std::cout << std::endl;
    }
  }
}

// 将指定池内左闭右开的 PG 区间写回预分配表，互不重叠的区间可并行处理。
void OSDMapMapping::_update_range(
  const OSDMap& osdmap,
  int64_t pool,
  unsigned pg_begin,
  unsigned pg_end)
{
  // 从初始化好的池表取行，工作线程不再增删池。
  auto i = pools.find(pool);
  // 池缺失表示任务与预分配布局不匹配，无法就地补行。
  ceph_assert(i != pools.end());
  // 允许空区间，但起点不能超过终点。
  ceph_assert(pg_begin <= pg_end);
  // 右端不参与写入，最多可等于池的 PG 总数。
  ceph_assert(pg_end <= i->second.pg_num);
  // 按池内编号逐行计算，每轮只写当前 PG。
  for (unsigned ps = pg_begin; ps < pg_end; ++ps) {
    // 分开接收目标成员和当前承担职责的成员，临时映射可使两者不同。
    std::vector<int> up, acting;
    // 两个主 OSD 编号均由 OSDMap 给出，不能直接取数组首项。
    int up_primary, acting_primary;
    // 同时请求 up，故即使有 pg_temp 也会计算 CRUSH 放置、应用 upmap、过滤不可用成员并考虑主亲和性。
    // 过滤后的 pg_temp 为空时 acting 沿用 up，若 primary_temp 也未指定主才沿用 up 主。
    osdmap.pg_to_up_acting_osds(
      pg_t(ps, pool),
      &up, &up_primary, &acting, &acting_primary);
    // set 按固定布局复制两组结果，表中不持有本轮局部向量的引用。
    i->second.set(ps, std::move(up), up_primary,
		  std::move(acting), acting_primary);
  }
}

// ---------------------------

// 每个已执行或被跳过的批次都归还一次计数，归零者负责收尾。
void ParallelPGMapper::Job::finish_one()
{
  // 先在锁内接管回调，再到锁外执行可能访问 Monitor 的代码。
  Context *fin = nullptr;
  {
    // 同一把锁串行化计数、取消和回调登记，防止两条路径取走同一回调。
    std::lock_guard l(lock);
    // 只在已登记的批次全部归还时触发收尾，此计数不包含尚未入账的批次。
    if (--shards == 0) {
      // 取消后可能只写了部分行，跳过派生类的完成操作。
      if (!aborted) {
	// 耗时截止于批次归零，不含随后构建反向索引的时间。
	finish = ceph_clock_now();
	// 在释放任务锁前完成派生类收尾，等待者重新拿锁后才能返回。
	complete();
      }
      // 唤醒等待正常结束或取消排空的线程。
      cond.notify_all();
      // 取出仍挂在任务上的回调，取消路径可能已将其取走。
      fin = onfinish;
      // 清空槽位，后续取消不能再向此回调报告失败。
      onfinish = nullptr;
    }
  }
  // 没有预先登记回调时，登记方可在看到零计数后自行完成。
  if (fin) {
    // 成功通知在任务锁外执行，等待计数归零并不保证回调已经返回。
    fin->complete(0);
  }
}

// 工作线程依据批次的表示方式分派任务，处理结束后统一归还计数。
void ParallelPGMapper::WQ::_process(Item *i, ThreadPool::TPHandle &h)
{
  ldout(m->cct, 20) << __func__ << " " << i->job << " pool " << i->pool
                    << " [" << i->begin << "," << i->end << ")"
                    << " pgs " << i->pgs
                    << dendl;
  // 非空清单只处理点名的 PG，例如清理已有的 upmap。
  if (!i->pgs.empty())
    i->job->process(i->pgs);
  // 区间任务不携带清单，按池号及起止编号分派。
  else
    i->job->process(i->pool, i->begin, i->end);
  // 归还计数后不再访问任务，批次对象由线程池的完成钩子释放。
  i->job->finish_one();
}

// 以每批 PG 数为正步长拆分任务，空输入清单约定为遍历全图。
void ParallelPGMapper::queue(
  Job *job,
  unsigned pgs_per_item,
  const vector<pg_t>& input_pgs)
{
  // 记录是否确实交给线程池至少一批，空任务没有工作线程触发收尾。
  bool any = false;
  // 显式清单可以跨池，按输入顺序分批而不扩展为整池。
  if (!input_pgs.empty()) {
    // i 只统计当前尚未提交的 PG 数。
    unsigned i = 0;
    vector<pg_t> item_pgs;
    // 预留一批空间，清空后可继续用于下一批。
    item_pgs.reserve(pgs_per_item);
    // 顺序取出指定 PG，清单路径不做去重。
    for (auto& pg : input_pgs) {
      // 批次未满时将当前 PG 计入本批。
      if (i < pgs_per_item) {
        ++i;
        item_pgs.push_back(pg);
      }
      // 满批立即交给线程池，不等待遍历完整个清单。
      if (i >= pgs_per_item) {
        // 先记账再入队，避免线程先取到批次并归还尚未增加的计数。
        job->start_one();
        // 每个批次自带清单副本，生产者可以马上复用缓冲区。
        wq.queue(new Item(job, item_pgs));
        // 重置计数和暂存清单，从下一个 PG 开始组批。
        i = 0;
        item_pgs.clear();
        any = true;
      }
    }
    // 仅在有余项时补交尾批，空清单会被工作线程解释为区间。
    if (!item_pgs.empty()) {
      // 尾批与满批一样需要参与任务完成计数。
      job->start_one();
      // 交出不足一批的剩余 PG，防止遗漏最后几项。
      wq.queue(new Item(job, item_pgs));
      any = true;
    }
    // 显式输入必须产生工作项，否则不会有完成通知。
    ceph_assert(any);
    // 清单已提交完毕，不能再落入全图扫描。
    return;
  }
  // no input pgs, load all from map
  // 从任务借用的同一版 OSDMap 读取各池边界。
  for (auto& p : job->osdmap->get_pools()) {
    // 每批限定在一个池内，步长为零会使起点无法前进。
    for (unsigned ps = 0; ps < p.second.get_pg_num(); ps += pgs_per_item) {
      // 最后一批的排他终点截在池尾，避免写过预分配表。
      unsigned ps_end = std::min(ps + pgs_per_item, p.second.get_pg_num());
      // 区间也逐批登记，工作线程可与后续批次的提交交错执行。
      job->start_one();
      // 只传池号和区间，工作线程自行还原各个 PG。
      wq.queue(new Item(job, p.first, ps, ps_end));
      ldout(cct, 20) << __func__ << " " << job << " " << p.first << " [" << ps
		     << "," << ps_end << ")" << dendl;
      any = true;
    }
  }
  // 全图路径也要求有可提交的 PG，Monitor 在启动映射前排除空池表。
  ceph_assert(any);
}
