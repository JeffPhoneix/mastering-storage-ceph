// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/object_context.h"

#include <fmt/ranges.h>

#include "common/Formatter.h"
#include "crimson/common/config_proxy.h"

using namespace std::string_literals;

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 按当前配置初始化本 PG 的对象缓存并监听后续调整。
ObjectContextRegistry::ObjectContextRegistry(crimson::common::ConfigProxy &conf)
{
  // 容量按对象上下文条目数计量。
  obc_lru.set_target_size(conf.get_val<uint64_t>("crimson_osd_obc_lru_size"));
  // 注册观察者以便在运行期间接收容量变更。
  conf.add_observer(this);
}

// 注册表退出时主动收缩缓存。
ObjectContextRegistry::~ObjectContextRegistry()
{
  // purge the cache to avoid leaks and complains from LSan
  // 目标降至零使无外部引用的条目可以全部淘汰。
  obc_lru.set_target_size(0UL);
}

// 指定触发此观察者的唯一配置键。
std::vector<std::string> ObjectContextRegistry::get_tracked_keys() const noexcept
{
  return {"crimson_osd_obc_lru_size"s};
}

// 变化通知到达时从配置代理重读当前目标值。
void ObjectContextRegistry::handle_conf_change(
  const crimson::common::ConfigProxy& conf,
  const std::set <std::string> &changed)
{
  obc_lru.set_target_size(conf.get_val<uint64_t>("crimson_osd_obc_lru_size"));
}

// 根据头对象记录的快照序列和克隆成员表定位实际读取对象。
std::optional<hobject_t> resolve_oid(
  const SnapSet &ss,
  const hobject_t &oid)
{
  logger().debug("{} oid.snap={},head snapset.seq={}",
                 __func__, oid.snap, ss.seq);
  // 比最近记录的序列更新的快照直接读头对象，等于序列时仍要查克隆。
  if (oid.snap > ss.seq) {
    // Because oid.snap > ss.seq, we are trying to read from a snapshot
    // taken after the most recent write to this object. Read from head.
    logger().debug("{} returning head", __func__);
    return oid.get_head();
  } else {
    // which clone would it be?
    // 在有序克隆表中寻找编号不小于请求快照的首个候选。
    auto clone = std::lower_bound(
      begin(ss.clones), end(ss.clones),
      oid.snap);
    // 已无这样的克隆且未命中头对象，所求版本不存在。
    if (clone == end(ss.clones)) {
      // Doesn't exist, > last clone, < ss.seq
      return std::nullopt;
    }
    // 候选编号只给出边界，还要取出它实际覆盖的快照列表。
    auto citer = ss.clone_snaps.find(*clone);
    // TODO: how do we want to handle this kind of logic error?
    // 克隆表和成员表必须一致，缺少整个列表会触发断言。
    ceph_assert(citer != ss.clone_snaps.end());

    // 即使编号落在候选范围内，也可能没有对应的快照成员。
    if (std::find(
      citer->second.begin(),
      citer->second.end(),
      oid.snap) == citer->second.end()) {
       logger().debug("{} {} does not contain {} -- DNE",
                      __func__, ss.clone_snaps, oid.snap);
       // 未列入成员表时不能退回读取头对象。
       return std::nullopt;
    } else {
      auto soid = oid;
      // 保留对象的其他定位信息，只将快照编号换为实际克隆编号。
      soid.snap = *clone;
      return std::optional<hobject_t>(soid);
    }
  }
}

}
