// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_common.h"
#include "rgw_bucket_sync.h"
#include "rgw_zone.h"

#include "include/container_ios.h"
#include "services/svc_zone.h"
#include "services/svc_bucket_sync.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

ostream& operator<<(ostream& os, const rgw_sync_bucket_entity& e) {
  os << "{b=" << rgw_sync_bucket_entities::bucket_key(e.bucket) << ",z=" << e.zone.value_or(rgw_zone_id()) << ",az=" << (int)e.all_zones << "}";
  return os;
}

ostream& operator<<(ostream& os, const rgw_sync_bucket_pipe& pipe) {
  os << "{s=" << pipe.source << ",d=" << pipe.dest << "}";
  return os;
}

ostream& operator<<(ostream& os, const rgw_sync_bucket_entities& e) {
  os << "{b=" << rgw_sync_bucket_entities::bucket_key(e.bucket) << ",z=" << e.zones.value_or(std::set<rgw_zone_id>()) << "}";
  return os;
}

ostream& operator<<(ostream& os, const rgw_sync_bucket_pipes& pipe) {
  os << "{id=" << pipe.id << ",s=" << pipe.source << ",d=" << pipe.dest << "}";
  return os;
}

// 把一组多站点配置展开为当前有向站点对的候选管道。
static std::vector<rgw_sync_bucket_pipe> filter_relevant_pipes(const std::vector<rgw_sync_bucket_pipes>& pipes,
                                                               const rgw_zone_id& source_zone,
                                                               const rgw_zone_id& dest_zone)
{
  std::vector<rgw_sync_bucket_pipe> relevant_pipes;
  // 每条配置可能覆盖多个来源和目标，先检查两个方向的站点约束。
  for (auto& p : pipes) {
    if (p.source.match_zone(source_zone) &&
        p.dest.match_zone(dest_zone)) {
      // 展开后的副本统一绑定本次查询的站点，原配置仍可用于其他站点对。
      for (auto pipe : p.expand()) {
        pipe.source.apply_zone(source_zone);
        pipe.dest.apply_zone(dest_zone);
        // 保留所有候选，桶约束还要交给上层策略过滤。
        relevant_pipes.push_back(pipe);
      }
    }
  }

  return relevant_pipes;
}

// 这里按桶名判断通配，实例编号为空本身不足以触发回退。
static bool is_wildcard_bucket(const rgw_bucket& bucket)
{
  return bucket.name.empty();
}

void rgw_sync_group_pipe_map::dump(ceph::Formatter *f) const
{
  encode_json("zone", zone.id, f);
  encode_json("buckets", rgw_sync_bucket_entities::bucket_key(bucket), f);
  encode_json("sources", sources, f);
  encode_json("dests", dests, f);
}


// 入站和出站共用两轮过滤，由方向回调决定索引哪一端。
template <typename CB1, typename CB2>
void rgw_sync_group_pipe_map::try_add_to_pipe_map(const rgw_zone_id& source_zone,
                                                  const rgw_zone_id& dest_zone,
                                                  const std::vector<rgw_sync_bucket_pipes>& pipes,
                                                  zb_pipe_map_t *pipe_map,
                                                  CB1 filter_cb,
                                                  CB2 call_filter_cb)
{
  // 先省略两端桶检查站点关系，父策略拒绝时整条边都不展开。
  if (!filter_cb(source_zone, nullopt, dest_zone, nullopt)) {
    return;
  }
  // 只展开同时覆盖该来源和目标的配置。
  auto relevant_pipes = filter_relevant_pipes(pipes, source_zone, dest_zone);

  // 同一站点对可以承载多条桶规则，逐条计算对端键。
  for (auto& pipe : relevant_pipes) {
    rgw_sync_bucket_entity zb;
    // 带上具体桶重查父策略，拒绝仅影响当前候选。
    if (!call_filter_cb(pipe, &zb)) {
      continue;
    }
    // 多值索引保留同一对端下不同的对象过滤条件。
    pipe_map->insert(make_pair(zb, pipe));
  }
}
          
// 本站拉取数据时以远端来源为索引。
template <typename CB>
void rgw_sync_group_pipe_map::try_add_source(const rgw_zone_id& source_zone,
                  const rgw_zone_id& dest_zone,
                  const std::vector<rgw_sync_bucket_pipes>& pipes,
                  CB filter_cb)
{
  return try_add_to_pipe_map(source_zone, dest_zone, pipes,
                             &sources,
                             filter_cb,
                             [&](const rgw_sync_bucket_pipe& pipe, rgw_sync_bucket_entity *zb) {
                             // 取展开后的源桶，避免用本地目标桶查找异名复制规则。
                             *zb = rgw_sync_bucket_entity{source_zone, pipe.source.get_bucket()};
                             // 父策略检查仍按源到目标的顺序传参。
                             return filter_cb(source_zone, zb->bucket, dest_zone, pipe.dest.get_bucket());
                             });
}

// 其他站点从本站拉取时按远端目标建索引。
template <typename CB>
void rgw_sync_group_pipe_map::try_add_dest(const rgw_zone_id& source_zone,
                                           const rgw_zone_id& dest_zone,
                                           const std::vector<rgw_sync_bucket_pipes>& pipes,
                                           CB filter_cb)
{
  return try_add_to_pipe_map(source_zone, dest_zone, pipes,
                             &dests,
                             filter_cb,
                             [&](const rgw_sync_bucket_pipe& pipe, rgw_sync_bucket_entity *zb) {
                             // 目标站点和目标桶共同标识对端。
                             *zb = rgw_sync_bucket_entity{dest_zone, pipe.dest.get_bucket()};
                             // 源桶来自本条管道，目标桶取自刚构造的索引键。
                             return filter_cb(source_zone, pipe.source.get_bucket(), dest_zone, zb->bucket);
                             });
}

using zb_pipe_map_t = rgw_sync_group_pipe_map::zb_pipe_map_t;

// 返回一个等价键区间，精确命中时不会再合并通配桶。
pair<zb_pipe_map_t::const_iterator, zb_pipe_map_t::const_iterator> rgw_sync_group_pipe_map::find_pipes(const zb_pipe_map_t& m,
                                                                                                       const rgw_zone_id& zone,
                                                                                                       std::optional<rgw_bucket> b) const
{
  // 未指定桶只查该站点的空桶键，不遍历该站点全部桶。
  if (!b) {
    return m.equal_range(rgw_sync_bucket_entity{zone, rgw_bucket()});
  }

  auto zb = rgw_sync_bucket_entity{zone, *b};

  // 先按调用方给出的完整对端键查找。
  auto range = m.equal_range(zb);
  // 具体桶没有任何候选时才退回空桶键。
  if (range.first == range.second &&
      !is_wildcard_bucket(*b)) {
    /* couldn't find the specific bucket, try to find by wildcard */
    zb.bucket = rgw_bucket();
    // 回退仍限定原站点，结果允许为空。
    range = m.equal_range(zb);
  }

  return range;
}


// 从当前站点视角把组内拓扑拆成入站和出站索引。
template <typename CB>
void rgw_sync_group_pipe_map::init(const DoutPrefixProvider *dpp,
                                   CephContext *cct,
                                   const rgw_zone_id& _zone,
                                   std::optional<rgw_bucket> _bucket,
                                   const rgw_sync_policy_group& group,
                                   rgw_sync_data_flow_group *_default_flow,
                                   std::set<rgw_zone_id> *_pall_zones,
                                   CB filter_cb) {
  // 保存该组的观察位置，桶为空时代表站点组范围。
  zone = _zone;
  bucket = _bucket;
  // 默认拓扑只在本次初始化中借用，所属临时对象随后销毁。
  default_flow = _default_flow;
  // 所有组共同向管理器登记涉及的站点。
  pall_zones = _pall_zones;

  rgw_sync_bucket_entity zb(zone, bucket);

  // 保留组状态，禁止项也需参与后续冲突消解。
  status = group.status;

  std::vector<rgw_sync_bucket_pipes> zone_pipes;

  string bucket_key = (bucket ? bucket->get_key() : "*");

  /* only look at pipes that touch the specific zone and bucket */
  // 先保留本站作为任一端且桶匹配的配置。
  for (auto& pipe : group.pipes) {
    if (pipe.contains_zone_bucket(zone, bucket)) {
      ldpp_dout(dpp, 20) << __func__ << "(): pipe_map (zone=" << zone << " bucket=" << bucket_key << "): adding potential pipe: " << pipe << dendl;
      zone_pipes.push_back(pipe);
    }
  }

  const rgw_sync_data_flow_group *pflow;

  // 显式拓扑优先，即使它只覆盖父级站点的一部分。
  if (!group.data_flow.empty()) {
    pflow = &group.data_flow;
  } else {
    // 缺少显式拓扑和继承拓扑时无法推导任何方向。
    if (!default_flow) {
      return;
    }
    // 桶级组可以沿父级提供的默认拓扑继续展开。
    pflow = default_flow;
  }

  auto& flow = *pflow;

  // 本站也参与下一层构造默认拓扑时的站点集合。
  pall_zones->insert(zone);

  /* symmetrical */
  // 对称组内每个其他成员都可能与本站双向同步。
  for (auto& symmetrical_group : flow.symmetrical) {
    // 本站不在组内时不为远端之间的关系建索引。
    if (symmetrical_group.zones.find(zone) != symmetrical_group.zones.end()) {
      // 枚举同组对端并排除自环。
      for (auto& z : symmetrical_group.zones) {
        if (z != zone) {
          // 先记录拓扑成员，即使随后没有管道通过过滤。
          pall_zones->insert(z);
          // 建立从对端拉取的候选。
          try_add_source(z, zone, zone_pipes, filter_cb);
          // 反向关系独立检查，单向桶规则未必同时通过。
          try_add_dest(zone, z, zone_pipes, filter_cb);
        }
      }
    }
  }

  /* directional */
  // 定向规则只沿配置方向登记，不自动补反向边。
  for (auto& rule : flow.directional) {
    // 本站是源时登记拉取本站数据的目标。
    if (rule.source_zone == zone) {
      pall_zones->insert(rule.dest_zone);
      // 按出站方向应用桶规则。
      try_add_dest(zone, rule.dest_zone, zone_pipes, filter_cb);
    // 本站是目标时只需要来源索引。
    } else if (rule.dest_zone == zone) {
      pall_zones->insert(rule.source_zone);
      // 让远端源桶成为查找键。
      try_add_source(rule.source_zone, zone, zone_pipes, filter_cb);
    }
  }
}

/*
 * find all relevant pipes in our zone that match {dest_bucket} <- {source_zone, source_bucket}
 */
// 由远端来源缩小候选，再检查本地目标桶。
vector<rgw_sync_bucket_pipe> rgw_sync_group_pipe_map::find_source_pipes(const rgw_zone_id& source_zone,
                                                                        std::optional<rgw_bucket> source_bucket,
                                                                        std::optional<rgw_bucket> dest_bucket) const {
  vector<rgw_sync_bucket_pipe> result;

  // 来源索引负责精确键与通配键之间的选择。
  auto range = find_pipes(sources, source_zone, source_bucket);

  // 同一来源可能写往多个目标桶，逐条核对另一端。
  for (auto iter = range.first; iter != range.second; ++iter) {
    auto pipe = iter->second;
    // 未指定目标桶时匹配函数允许任意目标。
    if (pipe.dest.match_bucket(dest_bucket)) {
      result.push_back(pipe);
    }
  }
  return result;
}

/*
 * find all relevant pipes in other zones that pull from a specific
 * source bucket in out zone {source_bucket} -> {dest_zone, dest_bucket}
 */
// 查找从本地源桶出发、由指定目标拉取的规则。
vector<rgw_sync_bucket_pipe> rgw_sync_group_pipe_map::find_dest_pipes(std::optional<rgw_bucket> source_bucket,
                                                                      const rgw_zone_id& dest_zone,
                                                                      std::optional<rgw_bucket> dest_bucket) const {
  vector<rgw_sync_bucket_pipe> result;

  // 先按远端目标定位区间，避免扫描无关站点。
  auto range = find_pipes(dests, dest_zone, dest_bucket);

  // 逐条验证本地源桶是否被该管道覆盖。
  for (auto iter = range.first; iter != range.second; ++iter) {
    auto pipe = iter->second;
    if (pipe.source.match_bucket(source_bucket)) {
      result.push_back(pipe);
    }
  }

  return result;
}

/*
 * find all relevant pipes from {source_zone, source_bucket} -> {dest_zone, dest_bucket}
 */
// 依据本站在有向关系中的位置选择索引。
vector<rgw_sync_bucket_pipe> rgw_sync_group_pipe_map::find_pipes(const rgw_zone_id& source_zone,
                                                                 std::optional<rgw_bucket> source_bucket,
                                                                 const rgw_zone_id& dest_zone,
                                                                 std::optional<rgw_bucket> dest_bucket) const {
  // 优先按本站接收数据的方向查来源。
  if (dest_zone == zone) {
    return find_source_pipes(source_zone, source_bucket, dest_bucket);
  }

  // 本站提供数据时改查对端目标。
  if (source_zone == zone) {
    return find_dest_pipes(source_bucket, dest_zone, dest_bucket);
  }

  // 两端均在其他站点时本组没有可返回的本地路径。
  return vector<rgw_sync_bucket_pipe>();
}

// 拷贝规则并建立指向稳定链表节点的辅助索引。
void RGWBucketSyncFlowManager::pipe_rules::insert(const rgw_sync_bucket_pipe& pipe)
{
  // 后续追加节点不会使已有前缀和标签指针失效。
  pipes.push_back(pipe);

  auto ppipe = &pipes.back();
  // 无前缀限制的规则以空串参与有序查找。
  auto prefix = ppipe->params.source.filter.prefix.value_or(string());

  // 同前缀可以对应不同优先级和标签条件。
  prefix_refs.insert(make_pair(prefix, ppipe));

  // 每个标签按键值拼成单独的查找键。
  for (auto& t : ppipe->params.source.filter.tags) {
    string tag = t.key + "=" + t.value;
    auto titer = tag_refs.find(tag);
    // 已有较低优先级记录时直接替换指针。
    if (titer != tag_refs.end() &&
        ppipe->params.priority > titer->second->params.priority) {
      titer->second = ppipe;
    } else {
      // 此分支也会覆盖同键旧值，标签表不能视为最高优先级表。
      tag_refs[tag] = ppipe;
    }
  }
}

// 在读取远端属性之前判断候选能否给出一致的复制参数。
bool RGWBucketSyncFlowManager::pipe_rules::find_basic_info_without_tags(const rgw_obj_key& key,
                                                                        std::optional<rgw_user> *user,
                                                                        std::optional<rgw_user> *acl_translation_owner,
                                                                        std::optional<string> *storage_class,
                                                                        rgw_sync_pipe_params::Mode *mode,
                                                                        bool *need_more_info) const
{
  std::optional<string> owner;

  // 返回值和补读标志独立，调用方即使拿到参数也要检查此标志。
  *need_more_info = false;

  // 没有前缀候选时无需发起远端属性请求。
  if (prefix_refs.empty()) {
    return false;
  }

  // 取对象名的严格上界，前一个元素是本轮检查的前缀键。
  auto end = prefix_refs.upper_bound(key.name);
  auto iter = end;
  // 上界已经在开头时不能回退，后面的候选区间为空。
  if (iter != prefix_refs.begin()) {
    --iter;
  }
  // 没有可解引用的元素时不给出参数。
  if (iter == prefix_refs.end()) {
    return false;
  }

  // 回到该键的首个等价元素，纳入同前缀的其他规则。
  if (iter != prefix_refs.begin()) {
    iter = prefix_refs.find(iter->first); /* prefix_refs is multimap, find first element
                                             holding that key */
  }

  std::vector<decltype(iter)> iters;

  // 空优先级允许首个匹配项建立比较基准。
  std::optional<int> priority;

  // 只扫描选中前缀键到上界之间的候选，不回溯所有短前缀。
  for (; iter != end; ++iter) {
    auto& prefix = iter->first;
    // 字典序相邻不代表对象名确实以该串开头。
    if (!boost::starts_with(key.name, prefix)) {
      continue;
    }

    auto& rule_params = iter->second->params;
    auto& filter = rule_params.source.filter;

    // 仅遇到严格更高的优先级才追加候选。
    if (rule_params.priority > priority) {
      priority = rule_params.priority;

      // 高优先级规则无需标签即可成立时，旧候选不再可能胜出。
      if (!filter.has_tags()) {
        iters.clear();
      }
      // 带标签的规则可能落选，因此保留此前可用的备选。
      iters.push_back(iter);

      // 当前最高候选依赖标签时还需查源对象，哪怕参数一致。
      *need_more_info = filter.has_tags(); /* if highest priority filter has tags, then
                                              we can't be sure if it would be used.
                                              We need to first read the info from the source object */
    }
  }

  // 无匹配且补读标志仍为假，调用方可按前置条件失败结束。
  if (iters.empty()) {
    return false;
  }

  // 暂存参数，比较完成之前不向调用方发布部分结果。
  std::optional<rgw_user> _user;
  std::optional<rgw_sync_pipe_acl_translation> _acl_translation;
  std::optional<string> _storage_class;
  rgw_sync_pipe_params::Mode _mode{rgw_sync_pipe_params::Mode::MODE_SYSTEM};

  // make sure all params are the same by saving the first one
  // encountered and comparing all subsequent to it
  bool first_iter = true;
  // 逐个比较仍可能生效的候选。
  for (auto& iter : iters) {
    const rgw_sync_pipe_params& rule_params = iter->second->params;
    // 首条候选为执行用户、所有者转换、存储类和模式提供基准。
    if (first_iter) {
      _user = rule_params.user;
      _acl_translation = rule_params.dest.acl_translation;
      _storage_class = rule_params.dest.storage_class;
      _mode = rule_params.mode;
      first_iter = false;
    } else {
      // note: three of these == operators are comparing std::optional
      // against std::optional; as one would expect they are equal a)
      // if both do not contain values or b) if both do and those
      // contained values are the same
      // 任一参数不同都会影响复制时的身份或目标属性。
      const bool conflict =
	!(_user == rule_params.user &&
	  _acl_translation == rule_params.dest.acl_translation &&
	  _storage_class == rule_params.dest.storage_class &&
	  _mode == rule_params.mode);
      // 冲突时返回失败并要求补读，区别于完全没有匹配项。
      if (conflict) {
	*need_more_info = true;
	return false;
      }
    }
  }

  // 仅在候选一致后输出公共参数。
  *user = _user;
  // 未配置所有者转换时保留调用方原有的可选值。
  if (_acl_translation) {
    *acl_translation_owner = _acl_translation->owner;
  }
  *storage_class = _storage_class;
  *mode = _mode;

  return true;
}

// 已有源对象标签时直接筛选完整的管道参数。
bool RGWBucketSyncFlowManager::pipe_rules::find_obj_params(const rgw_obj_key& key,
                                                           const RGWObjTags::tag_map_t& tags,
                                                           rgw_sync_pipe_params *params) const
{
  // 空索引没有可供标签检查的规则。
  if (prefix_refs.empty()) {
    return false;
  }

  // 定位严格上界，有前驱时仅退一项。
  auto iter = prefix_refs.upper_bound(key.name);
  if (iter != prefix_refs.begin()) {
    --iter;
  }
  // 防止解引用尾后位置。
  if (iter == prefix_refs.end()) {
    return false;
  }

  auto end = prefix_refs.upper_bound(key.name);
  // 用上界作尚未命中的哨兵。
  auto max = end;

  std::optional<int> priority;

  // 此处没有退到同键首项，实际最多检查上界前的一条规则。
  for (; iter != end; ++iter) {
    /* NOTE: this is not the most efficient way to do it,
     * a trie data structure would be better
     */
    auto& prefix = iter->first;
    // 前驱键可能只是排序靠前，仍须验证对象名前缀。
    if (!boost::starts_with(key.name, prefix)) {
      continue;
    }

    auto& rule_params = iter->second->params;
    auto& filter = rule_params.source.filter;

    // 标签不满足时该候选不能提供复制参数。
    if (!filter.check_tags(tags)) {
      continue;
    }

    // 记录通过两项过滤的最高优先级候选。
    if (rule_params.priority > priority) {
      priority = rule_params.priority;
      max = iter;
    }
  }

  // 未命中时保持输出参数不变。
  if (max == end) {
    return false;
  }

  // 复制整套参数，供后续复制操作使用。
  *params = max->second->params;
  return true;
}

/*
 * return either the current prefix for s, or the next one if s is not within a prefix
 */

// 为对象列表扫描定位当前前缀或下一个可尝试的前缀。
RGWBucketSyncFlowManager::pipe_rules::prefix_map_t::const_iterator RGWBucketSyncFlowManager::pipe_rules::prefix_search(const std::string& s) const
{
  // 无规则时直接返回扫描终点。
  if (prefix_refs.empty()) {
    return prefix_refs.end();
  }
  // 保存严格上界，前驱不匹配时可直接跳到这里。
  auto next = prefix_refs.upper_bound(s);
  auto iter = next;
  // 有前驱才尝试判断当前对象是否仍在该范围内。
  if (iter != prefix_refs.begin()) {
    --iter;
  }
  // 不匹配时返回下一键，它也可能是尾后位置。
  if (!boost::starts_with(s, iter->first)) {
    return next;
  }

  return iter;
}

// 合并同端点规则，并让此前登记的禁止项继续生效。
void RGWBucketSyncFlowManager::pipe_set::insert(const rgw_sync_bucket_pipe& pipe) {
  /* Ensure this pipe doesn't match with any disabled pipes */ 
  // 禁止按两端实体匹配，管道编号不同也可能被拦截。
  for (auto p: disabled_pipe_map) {
    if (p.second.source.match(pipe.source) && p.second.dest.match(pipe.dest)) {
      return;
    }
  }
  // 保留每条通过检查的原始配置。
  pipe_map.insert(make_pair(pipe.id, pipe));

  // 相同源和目标共用一份对象过滤规则。
  auto& rules_ref = rules[endpoints_pair(pipe)];

  // 首条规则才需要分配共享容器。
  if (!rules_ref) {
    rules_ref = make_shared<RGWBucketSyncFlowManager::pipe_rules>();
  }

  // 先更新规则索引，使已存在的处理器也能看到新候选。
  rules_ref->insert(pipe);

  pipe_handler h(rules_ref, pipe);

  // 集合按端点去重，多条规则只产生一个处理入口。
  handlers.insert(h);
}

// 同时清除允许项、禁止记录和端点索引，外部共享引用仍可存活。
void RGWBucketSyncFlowManager::pipe_set::remove_all() {
  pipe_map.clear();
  disabled_pipe_map.clear();
  rules.clear();
  handlers.clear();
}

// 禁止项既撤销已有匹配，也拦截稍后插入的管道。
void RGWBucketSyncFlowManager::pipe_set::disable(const rgw_sync_bucket_pipe& pipe) {
  /* This pipe is disabled. Add it to disabled pipes & remove any
   * matching pipes already inserted
   */
  // 先保留禁止记录，避免结果依赖策略组遍历顺序。
  disabled_pipe_map.insert(make_pair(pipe.id, pipe));
  // 遍历全部编号，同一端点可能由多条配置产生。
  for (auto iter_p = pipe_map.begin(); iter_p != pipe_map.end(); ) {
    // 删除当前项之前先保存下一位置。
    auto p = iter_p++;
    // 仅当两端同时匹配时撤销整对端点。
    if (p->second.source.match(pipe.source) && p->second.dest.match(pipe.dest)) {
      auto& rules_ref = rules[endpoints_pair(p->second)];
      // 同端点的前一条配置可能已移除了共享规则。
      if (rules_ref) {
        pipe_handler h(rules_ref, p->second);
        // 从可遍历集合撤下处理入口。
        handlers.erase(h);
      }
      // 解除规则索引和这条原始配置各自的引用。
      rules.erase(endpoints_pair(p->second));
      pipe_map.erase(p);
    }
  }
}

void RGWBucketSyncFlowManager::pipe_set::dump(ceph::Formatter *f) const
{
  encode_json("pipes", pipe_map, f);
}

// 汇总父级各组对给定方向的许可，禁止项可以否决先前命中。
bool RGWBucketSyncFlowManager::allowed_data_flow(const rgw_zone_id& source_zone,
                                                 std::optional<rgw_bucket> source_bucket,
                                                 const rgw_zone_id& dest_zone,
                                                 std::optional<rgw_bucket> dest_bucket,
                                                 bool check_activated) const
{
  bool found = false;
  bool found_activated = false;

  // 允许或启用后仍要继续查找其他组的禁止项。
  for (auto m : flow_groups) {
    auto& fm = m.second;
    // 按两端站点与可选桶查本组实际覆盖的路径。
    auto pipes = fm.find_pipes(source_zone, source_bucket,
                               dest_zone, dest_bucket);

    bool is_found = !pipes.empty();

    // 只有覆盖该路径的组才有权影响结果。
    if (is_found) {
      switch (fm.status) {
        // 任一禁止项立即终止查找。
        case rgw_sync_policy_group::Status::FORBIDDEN:
          return false;
        // 启用同时满足许可和激活两种记录。
        case rgw_sync_policy_group::Status::ENABLED:
          found = true;
          found_activated = true;
          break;
        // 仅允许的关系可供桶级策略进一步启用。
        case rgw_sync_policy_group::Status::ALLOWED:
          found = true;
          break;
        default:
          break; /* unknown -- ignore */
      }
    }
  }

  // 该开关只增加成功分支，未激活时仍会返回普通许可结果。
  if (check_activated && found_activated) {
    return true;
  }

  return found;
}

// 为每个策略组建立相对本站的双向索引。
void RGWBucketSyncFlowManager::init(const DoutPrefixProvider *dpp, const rgw_sync_policy_info& sync_policy) {
  std::optional<rgw_sync_data_flow_group> default_flow;
  // 只有桶级管理器能从父级站点集合构造默认拓扑。
  if (parent) {
    default_flow.emplace();
    // 默认拓扑提供候选方向，最终仍逐条检查父级许可。
    default_flow->init_default(parent->all_zones);
  }

  // 按组编号保存各自状态，留到投影时统一消解冲突。
  for (auto& item : sync_policy.groups) {
    auto& group = item.second;
    auto& flow_group_map = flow_groups[group.id];

    // 共享站点集合并传入父级过滤回调。
    flow_group_map.init(dpp, cct, zone_id, bucket, group,
                        (default_flow ? &(*default_flow) : nullptr),
                        &all_zones,
                        [&](const rgw_zone_id& source_zone,
                            std::optional<rgw_bucket> source_bucket,
                            const rgw_zone_id& dest_zone,
                            std::optional<rgw_bucket> dest_bucket) {
                        // 站点组自身没有更上层的许可约束。
                        if (!parent) {
                          return true;
                        }
                        // 桶级只要求父级允许该关系，无需父级已经启用。
                        return parent->allowed_data_flow(source_zone,
                                                         source_bucket,
                                                         dest_zone,
                                                         dest_bucket,
                                                         false); /* just check that it's not disabled */
                        });
  }
}

/*
* These are the semantics to be followed while resolving the policy
* conflicts -
*
* ==================================================
* zonegroup               bucket          Result
* ==================================================
* enabled                 enabled         enabled
*                         allowed         enabled
*                         forbidden       disabled
* allowed                 enabled         enabled
*                         allowed         disabled
*                         forbidden       disabled
* forbidden               enabled         disabled
*                         allowed         disabled
*                         forbidden       disabled
*
* In case multiple group policies are set to reflect for any sync pair
* (<source-zone,source-bucket>, <dest-zone,dest-bucket>), the following
* rules are applied in the order-
* 1) Even if one policy status is FORBIDDEN, the sync will be disabled
* 2) Atleast one policy should be	ENABLED	for the	sync to	be allowed.
*
*/
// 合并父子策略，生成当前桶可使用的双向管道集合。
void RGWBucketSyncFlowManager::reflect(const DoutPrefixProvider *dpp,
                                       std::optional<rgw_bucket> effective_bucket,
                                       RGWBucketSyncFlowManager::pipe_set *source_pipes,
                                       RGWBucketSyncFlowManager::pipe_set *dest_pipes,
                                       bool only_enabled) const

{
  string effective_bucket_key;
  bool is_forbidden = false;
  if (effective_bucket) {
    effective_bucket_key = effective_bucket->get_key();
  }
  // 先填入继承项，桶级禁止规则随后可以撤销它们。
  if (parent) {
    parent->reflect(dpp, effective_bucket, source_pipes, dest_pipes, only_enabled);
  }

  // 各组分别判断状态，禁止记录跨组保留在输出集合中。
  for (auto& item : flow_groups) {
    auto& flow_group_map = item.second;
    is_forbidden = false;

    // 即使只请求启用项，也必须执行禁止项的删除逻辑。
    if (flow_group_map.status == rgw_sync_policy_group::Status::FORBIDDEN) {
      /* FORBIDDEN takes precedence over all the other rules.
       * Remove any other pipes which may allow access.
       */
      is_forbidden = true;
    // 非启用组中仅在放宽查询时纳入允许项，未知状态始终跳过。
    } else if (flow_group_map.status != rgw_sync_policy_group::Status::ENABLED &&
        (only_enabled || flow_group_map.status != rgw_sync_policy_group::Status::ALLOWED)) {
      /* only return enabled groups */
      continue;
    }

    // 入站规则以本站为目标，逐条复制以免改写共享配置。
    for (auto& entry : flow_group_map.sources) {
      rgw_sync_bucket_pipe pipe = entry.second;
      // 本地目标桶不匹配时无需具体化远端。
      if (!pipe.dest.match_bucket(effective_bucket)) {
        continue;
      }

      // 用当前桶补齐两端缺失或空名的桶，保留显式配置的异名桶。
      pipe.source.apply_bucket(effective_bucket);
      pipe.dest.apply_bucket(effective_bucket);

      // 禁止关系同时清除继承的入站规则。
      if (is_forbidden) {
        ldpp_dout(dpp, 20) << __func__ << "(): flow manager (bucket=" << effective_bucket_key << "): removing source pipe: " << pipe << dendl;
        source_pipes->disable(pipe);
      } else {
        ldpp_dout(dpp, 20) << __func__ << "(): flow manager (bucket=" << effective_bucket_key << "): adding source pipe: " << pipe << dendl;
        // 正常入站项仍受集合中已有禁止记录约束。
        source_pipes->insert(pipe);
      }
    }

    // 出站规则改以本站源桶为筛选条件。
    for (auto& entry : flow_group_map.dests) {
      rgw_sync_bucket_pipe pipe = entry.second;

      // 其他源桶的目标不能算作当前桶的下游。
      if (!pipe.source.match_bucket(effective_bucket)) {
        continue;
      }

      // 只在副本上填充通配端点，供后续匹配和去重。
      pipe.source.apply_bucket(effective_bucket);
      pipe.dest.apply_bucket(effective_bucket);

      // 出站禁止只作用于目标集合。
      if (is_forbidden) {
        ldpp_dout(dpp, 20) << __func__ << "(): flow manager (bucket=" << effective_bucket_key << "): removing dest pipe: " << pipe << dendl;
        dest_pipes->disable(pipe);
      } else {
        ldpp_dout(dpp, 20) << __func__ << "(): flow manager (bucket=" << effective_bucket_key << "): adding dest pipe: " << pipe << dendl;
        dest_pipes->insert(pipe);
      // 把允许保留的目标按端点合并。
      }
    }
  }
}


// 记录观察站点和可选桶，父管理器由外层策略持有。
RGWBucketSyncFlowManager::RGWBucketSyncFlowManager(CephContext *_cct,
                                                   const rgw_zone_id& _zone_id,
                                                   std::optional<rgw_bucket> _bucket,
                                                   const RGWBucketSyncFlowManager *_parent) : cct(_cct),
                                                                                              zone_id(_zone_id),
                                                                                              bucket(_bucket),
                                                                                              parent(_parent) {}


// 把旧配置的拉取关系转换成一个启用的定向策略组。
void RGWSyncPolicyCompat::convert_old_sync_config(RGWSI_Zone *zone_svc,
                                                  RGWSI_SyncModules *sync_modules_svc,
                                                  rgw_sync_policy_info *ppolicy)
{
  bool found = false;

  rgw_sync_policy_info policy;

  // 所有兼容规则集中放在默认组中。
  auto& group = policy.groups["default"];
  auto& zonegroup = zone_svc->get_zonegroup();

  // 外层站点是潜在接收方。
  for (const auto& ziter1 : zonegroup.zones) {
    auto& id1 = ziter1.first;
    const RGWZone& z1 = ziter1.second;

    // 内层逐个尝试可供它拉取的来源。
    for (const auto& ziter2 : zonegroup.zones) {
      auto& id2 = ziter2.first;
      const RGWZone& z2 = ziter2.second;

      // 不把本站自身登记为同步来源。
      if (id1 == id2) {
        continue;
      }

      // 旧配置用站点名判断拉取关系。
      if (z1.syncs_from(z2.name)) {
        found = true;
        rgw_sync_directional_rule *rule;
        // 新规则按来源编号在前、目标编号在后的顺序登记。
        group.data_flow.find_or_create_directional(id2,
                                                   id1,
                                                   &rule);
      }
    }
  }

  // 没有跨站关系时保持调用方的策略原样。
  if (!found) { /* nothing syncs */
    return;
  }

  // 用一条两端通配的管道覆盖刚生成的定向拓扑。
  rgw_sync_bucket_pipes pipes;
  pipes.id = "all";
  pipes.source.all_zones = true;
  pipes.dest.all_zones = true;

  group.pipes.emplace_back(std::move(pipes));


  // 兼容关系直接启用，无需额外桶级配置。
  group.status = rgw_sync_policy_group::Status::ENABLED;

  // 收集完成后整体移交策略。
  *ppolicy = std::move(policy);
}

// 构造站点组视角的根策略，可代入远端站点解析提示。
RGWBucketSyncPolicyHandler::RGWBucketSyncPolicyHandler(RGWSI_Zone *_zone_svc,
                                                       RGWSI_SyncModules *sync_modules_svc,
						       RGWSI_Bucket_Sync *_bucket_sync_svc,
                                                       std::optional<rgw_zone_id> effective_zone) : zone_svc(_zone_svc) ,
                                                                                                    bucket_sync_svc(_bucket_sync_svc) {
  // 未指定观察站点时采用当前站点。
  zone_id = effective_zone.value_or(zone_svc->zone_id());
  // 根管理器不绑定具体桶，也没有父级过滤器。
  flow_mgr.reset(new RGWBucketSyncFlowManager(zone_svc->ctx(),
                                              zone_id,
                                              nullopt,
                                              nullptr));
  // 先取站点组声明的同步策略。
  sync_policy = zone_svc->get_zonegroup().sync_policy;

  // 仅在新策略为空时尝试兼容旧的拉取配置。
  if (sync_policy.empty()) {
    RGWSyncPolicyCompat::convert_old_sync_config(zone_svc, sync_modules_svc, &sync_policy);
    // 即使没有转换出任何边，也记录走过兼容路径。
    legacy_config = true;
  }
}

// 保存桶信息副本并接管属性，供需要桶标志的查询使用。
RGWBucketSyncPolicyHandler::RGWBucketSyncPolicyHandler(const RGWBucketSyncPolicyHandler *_parent,
                                                       const RGWBucketInfo& _bucket_info,
                                                       map<string, bufferlist>&& _bucket_attrs) : parent(_parent),
                                                                                                       bucket_info(_bucket_info),
                                                                                                       bucket_attrs(std::move(_bucket_attrs)) {
  // 桶没有独立策略时仍可通过父管理器继承管道。
  if (_bucket_info.sync_policy) {
    sync_policy = *_bucket_info.sync_policy;
  }
  // 继承兼容标志和服务引用，当前桶来自元数据快照。
  legacy_config = parent->legacy_config;
  bucket = _bucket_info.bucket;
  zone_svc = parent->zone_svc;
  bucket_sync_svc = parent->bucket_sync_svc;
  // 子管理器沿用父站点视角并借用父管理器。
  flow_mgr.reset(new RGWBucketSyncFlowManager(zone_svc->ctx(),
                                              parent->zone_id,
                                              _bucket_info.bucket,
                                              parent->flow_mgr.get()));
}

// 仅凭桶标识和可选策略构造子级，此路径没有桶信息快照。
RGWBucketSyncPolicyHandler::RGWBucketSyncPolicyHandler(const RGWBucketSyncPolicyHandler *_parent,
                                                       const rgw_bucket& _bucket,
                                                       std::optional<rgw_sync_policy_info> _sync_policy) : parent(_parent) {
  // 显式传入的策略只影响当前桶。
  if (_sync_policy) {
    sync_policy = *_sync_policy;
  }
  // 服务与兼容模式仍由根策略决定。
  legacy_config = parent->legacy_config;
  bucket = _bucket;
  zone_svc = parent->zone_svc;
  bucket_sync_svc = parent->bucket_sync_svc;
  // 通过父管理器约束此桶能声明的同步方向。
  flow_mgr.reset(new RGWBucketSyncFlowManager(zone_svc->ctx(),
                                              parent->zone_id,
                                              _bucket,
                                              parent->flow_mgr.get()));
}

// 返回由调用方接管的子处理器，属性随构造移入。
RGWBucketSyncPolicyHandler *RGWBucketSyncPolicyHandler::alloc_child(const RGWBucketInfo& bucket_info,
                                                                    map<string, bufferlist>&& bucket_attrs) const
{
  return new RGWBucketSyncPolicyHandler(this, bucket_info, std::move(bucket_attrs));
}

// 创建轻量子处理器，调用方仍须维持父级寿命。
RGWBucketSyncPolicyHandler *RGWBucketSyncPolicyHandler::alloc_child(const rgw_bucket& bucket,
                                                                    std::optional<rgw_sync_policy_info> sync_policy) const
{
  return new RGWBucketSyncPolicyHandler(this, bucket, sync_policy);
}

// 先取得关联桶提示，再建立本站直接声明的启用规则。
int RGWBucketSyncPolicyHandler::init(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 根级用空桶查询，桶级按当前桶读取两侧提示。
  int r = bucket_sync_svc->get_bucket_sync_hints(dpp, bucket.value_or(rgw_bucket()),
						 &source_hints,
						 &target_hints,
						 y);
  // 提示读取失败直接上报，避免发布不完整的索引。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize bucket sync policy handler: get_bucket_sync_hints() on bucket="
      << bucket << " returned r=" << r << dendl;
    return r;
  }

  // 展开本层组并应用父级许可。
  flow_mgr->init(dpp, sync_policy);

  // 最后的真值限定为启用关系，提示解析结果由服务稍后补入。
  reflect(dpp, &source_pipes,
          &target_pipes,
          &sources,
          &targets,
          &source_zones,
          &target_zones,
          true);

  return 0;
}

// 在局部集合内算完双向关系，再按需移交各个视图。
void RGWBucketSyncPolicyHandler::reflect(const DoutPrefixProvider *dpp, RGWBucketSyncFlowManager::pipe_set *psource_pipes,
                                         RGWBucketSyncFlowManager::pipe_set *ptarget_pipes,
                                         map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> *psources,
                                         map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> *ptargets,
                                         std::set<rgw_zone_id> *psource_zones,
                                         std::set<rgw_zone_id> *ptarget_zones,
                                         bool only_enabled) const
{
  RGWBucketSyncFlowManager::pipe_set _source_pipes;
  RGWBucketSyncFlowManager::pipe_set _target_pipes;
  map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> _sources;
  map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> _targets;
  std::set<rgw_zone_id> _source_zones;
  std::set<rgw_zone_id> _target_zones;

  // 先处理继承和禁止项，再按站点拆分最终结果。
  flow_mgr->reflect(dpp, bucket, &_source_pipes, &_target_pipes, only_enabled);

  // 逐条按远端源站点归并入站管道。
  for (auto& entry : _source_pipes.pipe_map) {
    auto& pipe = entry.second;
    // 没有明确来源站点的项只保留在原始集合。
    if (!pipe.source.zone) {
      continue;
    }
    // 站点集合去重，分站点索引保留该站点的多条规则。
    _source_zones.insert(*pipe.source.zone);
    _sources[*pipe.source.zone].insert(pipe);
  }

  // 出站管道按远端目标归组。
  for (auto& entry : _target_pipes.pipe_map) {
    auto& pipe = entry.second;
    // 缺少目标站点时无法建立分站点入口。
    if (!pipe.dest.zone) {
      continue;
    }
    // 同步维护目标站点清单及其管道集合。
    _target_zones.insert(*pipe.dest.zone);
    _targets[*pipe.dest.zone].insert(pipe);
  }

  // 输出指针可独立省略，原始入站集合包含完整规则索引。
  if (psource_pipes) {
    *psource_pipes = std::move(_source_pipes);
  }
  // 移交未按站点拆分的出站集合。
  if (ptarget_pipes) {
    *ptarget_pipes = std::move(_target_pipes);
  }
  // 需要按来源查找时交出入站分组。
  if (psources) {
    *psources = std::move(_sources);
  }
  // 需要按目标查找时交出出站分组。
  if (ptargets) {
    *ptargets = std::move(_targets);
  }
  // 只关心来源范围的调用方可单独取站点集合。
  if (psource_zones) {
    *psource_zones = std::move(_source_zones);
  }
  // 目标清单也只包含已明确站点的关系。
  if (ptarget_zones) {
    *ptarget_zones = std::move(_target_zones);
  }
}

// 合并直接来源与对端策略解析出的来源，允许同站点多条记录。
multimap<rgw_zone_id, rgw_sync_bucket_pipe> RGWBucketSyncPolicyHandler::get_all_sources() const
{
  multimap<rgw_zone_id, rgw_sync_bucket_pipe> m;

  // 遍历直接来源分组，逐条保留各自管道。
  for (auto& source_entry : sources) {
    auto& zone_id = source_entry.first;

    auto& pipes = source_entry.second.pipe_map;

    for (auto& entry : pipes) {
      auto& pipe = entry.second;
      m.insert(make_pair(zone_id, pipe));
    }
  }

  // 解析出的来源另行追加，不与直接来源去重。
  for (auto& pipe : resolved_sources) {
    // 无来源编号的提示不能作为站点索引键。
    if (!pipe.source.zone) {
      continue;
    }

    m.insert(make_pair(*pipe.source.zone, pipe));
  }

  return m;
}

// 汇集所有直接或经提示发现的目的地。
multimap<rgw_zone_id, rgw_sync_bucket_pipe> RGWBucketSyncPolicyHandler::get_all_dests() const
{
  multimap<rgw_zone_id, rgw_sync_bucket_pipe> m;

  // 从每个目标站点复制其所有管道。
  for (auto& dest_entry : targets) {
    auto& zone_id = dest_entry.first;

    auto& pipes = dest_entry.second.pipe_map;

    for (auto& entry : pipes) {
      auto& pipe = entry.second;
      m.insert(make_pair(zone_id, pipe));
    }
  }

  // 对端反查得到的出站关系也计入结果。
  for (auto& pipe : resolved_dests) {
    // 跳过尚未绑定目标站点的提示。
    if (!pipe.dest.zone) {
      continue;
    }

    m.insert(make_pair(*pipe.dest.zone, pipe));
  }

  return m;
}

// 仅返回拉取本桶数据的指定站点所对应的管道。
multimap<rgw_zone_id, rgw_sync_bucket_pipe> RGWBucketSyncPolicyHandler::get_all_dests_in_zone(const rgw_zone_id& zone_id) const
{
  multimap<rgw_zone_id, rgw_sync_bucket_pipe> m;

  // 直接配置可以按站点定位，无需遍历全部目标。
  auto iter = targets.find(zone_id);
  if (iter != targets.end()) {
    auto& pipes = iter->second.pipe_map;

    // 同站点下的多条管道分别保留。
    for (auto& entry : pipes) {
      auto& pipe = entry.second;
      m.insert(make_pair(zone_id, pipe));
    }
  }

  // 即使直接索引未命中，也要检查对端提示。
  for (auto& pipe : resolved_dests) {
    // 忽略缺少站点或指向其他站点的解析结果。
    if (!pipe.dest.zone ||
        *pipe.dest.zone != zone_id) {
      continue;
    }

    m.insert(make_pair(*pipe.dest.zone, pipe));
  }

  return m;
}

// 从直接配置中选取对端匹配的管道，避免递归展开提示。
void RGWBucketSyncPolicyHandler::get_pipes(std::set<rgw_sync_bucket_pipe> *_sources, std::set<rgw_sync_bucket_pipe> *_targets,
                                           std::optional<rgw_sync_bucket_entity> filter_peer) { /* return raw pipes */
  // 入站管道的远端是来源。
  for (auto& entry : source_pipes.pipe_map) {
    auto& source_pipe = entry.second;
    // 无对端约束时把全部直接来源追加到调用方集合。
    if (!filter_peer ||
        source_pipe.source.match(*filter_peer)) {
      _sources->insert(source_pipe);
    }
  }

  // 出站管道则按目标实体匹配。
  for (auto& entry : target_pipes.pipe_map) {
    auto& target_pipe = entry.second;
    // 只把指定对端能接收的关系加入目标集合。
    if (!filter_peer ||
        target_pipe.dest.match(*filter_peer)) {
      _targets->insert(target_pipe);
    }
  }
}

// 在桶具备导出资格后，再检查具体对象能否命中直接目标规则。
bool RGWBucketSyncPolicyHandler::bucket_exports_object(const std::string& obj_name, const RGWObjTags& tags) const {
  // 桶级拒绝时无需检查对象属性。
  if (bucket_exports_data()) {
    // 此处只遍历直接目标，不单独遍历已解析的提示。
    for (auto& entry : target_pipes.pipe_map) {
      auto& filter = entry.second.params.source.filter;
      // 同一条规则的前缀与标签都通过即可导出该对象。
      if (filter.check_prefix(obj_name) && filter.check_tags(tags.get_tags())) {
	return true;
      }
    }
  }

  return false;
}

// 判断桶是否可向外同步，并保留按数据日志标志判断的路径。
bool RGWBucketSyncPolicyHandler::bucket_exports_data() const
{
  // 根策略没有具体桶，不能直接充当导出源。
  if (!bucket) {
    return false;
  }

  // 站点模块不支持导出时，桶策略无法单独开启导出。
  if (!zone_svc->sync_module_exports_data()) {
    return false;
  }

  // 直接目标或已解析目标存在时即可确认源角色。
  if (bucket_is_sync_source()) {
    return true;
  }

  // 只有需要记数据日志才解引用桶信息，此路径要求已有桶元数据。
  return (zone_svc->need_to_log_data() &&
          bucket_info->datasync_flag_enabled());
}

// 存在直接来源或反查来源即具备接收角色。
bool RGWBucketSyncPolicyHandler::bucket_imports_data() const
{
  return bucket_is_sync_target();
}

