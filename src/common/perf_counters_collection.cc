#include "common/perf_counters_collection.h"
#include "common/ceph_mutex.h"
#include "common/ceph_context.h"

namespace ceph::common {
/* PerfcounterCollection hold the lock for PerfCounterCollectionImp */
// 集合的所有结构访问共用实例内的互斥锁。
PerfCountersCollection::PerfCountersCollection(CephContext *cct)
  : m_cct(cct),
    m_lock(ceph::make_mutex("PerfCountersCollection"))
{
}
// 析构前经加锁入口释放仍登记的对象。
PerfCountersCollection::~PerfCountersCollection()
{
  clear();
}
// 把新组同时发布到名称集合和路径索引。
void PerfCountersCollection::add(PerfCounters *l)
{
  // 锁住两套索引的变更，遍历者不会看到只登记了一部分的组。
  std::lock_guard lck(m_lock);
  // 由实现层解决重名并建立每个槽位的路径。
  perf_impl.add(l);
}
// 从集合撤下指定组，保留对象给原持有者。
void PerfCountersCollection::remove(PerfCounters *l)
{
  // 等持锁读者结束后再删除其借用的路径引用。
  std::lock_guard lck(m_lock);
  // 实现层要求恰好移除一组，重复注销会触发断言。
  perf_impl.remove(l);
}
// 清空集合时连同仍注册的对象一起释放。
void PerfCountersCollection::clear()
{
  // 独占两套索引直到删除完成，阻止回调解引用正在销毁的组。
  std::lock_guard lck(m_lock);
  perf_impl.clear();
}
// 返回是否找到了待重置的组，all 即使集合为空也成功。
bool PerfCountersCollection::reset(const std::string &name)
{
  // 锁使被选中的组不会被移除，直接写原子计数的线程仍可运行。
  std::lock_guard lck(m_lock);
  return perf_impl.reset(name);
}
// 在注册关系稳定期间输出普通计数器或其定义。
void PerfCountersCollection::dump_formatted(ceph::Formatter *f, bool schema,
                      select_labeled_t dump_labeled,
                      const std::string &logger,
                      const std::string &counter)
{
  // 遍历期间禁止注销，单个数值仍可能被业务线程更新。
  std::lock_guard lck(m_lock);
  perf_impl.dump_formatted(f, schema, dump_labeled, logger, counter);
}
// 按组名和指标名筛选直方图。
void PerfCountersCollection::dump_formatted_histograms(ceph::Formatter *f, bool schema,
                                 const std::string &logger,
                                 const std::string &counter)
{
  // 持锁维持桶数组所属组的生命周期，桶值仍可并发递增。
  std::lock_guard lck(m_lock);
  perf_impl.dump_formatted_histograms(f,schema,logger,counter);
}
// 把路径表同步交给上报逻辑读取。
void PerfCountersCollection::with_counters(std::function<void(const PerfCountersCollectionImpl::CounterMap &)> fn) const
{
  // 回调返回才释放集合锁，期间不得再次进入加锁的集合接口。
  std::lock_guard lck(m_lock);
  perf_impl.with_counters(fn);
}
// 独占指针销毁时先按上下文决定是否需要注销。
void PerfCountersDeleter::operator()(PerfCounters* p) noexcept
{
  // 带上下文的删除器须在该上下文仍有效时撤下组。
  if (cct)
    cct->get_perfcounters_collection()->remove(p);
  // 注销本身不释放内存，最后由删除器销毁计数器及桶数组。
  delete p;
}

}
